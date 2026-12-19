# -*- coding: utf-8 -*-
"""Wave 2 方案 2.1（反应式收件箱 + 主动休眠）与方案 2.3（真 DAG 计划、去上限委派、产物直通、分档路由与批处理）测试。"""

from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from pydantic_ai import ModelRetry
from pydantic_ai.exceptions import CallDeferred
from pydantic_ai_harness.planning import PlanItem, TaskStatus
import pytest
from sqlalchemy import func, select, update

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelKind, ModelThinkingMode
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunState,
    RunTriggerSource,
)
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.project import Project
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.run import RunOut
from app.schemas.task_list import TaskListSnapshotOut, prepare_inherited_task_list
from app.services.runtime.interrupts import (
    interrupt_output,
    persist_interrupt,
    resolve_due_timer_interrupts,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run, attempt_from_run
from app.services.tools.definitions import ToolArgumentsError
from app.services.sessions.delegation import (
    DELEGATE_TO_AGENT_TOOL,
    MAP_SUBAGENTS_TOOL,
    format_delegation_resume_result,
    guard_mentioned_agents_delegated,
    make_delegation_tool,
    make_map_subagents_tool,
    make_send_message_to_subagent_tool,
    on_delegation_run_state_changed,
    register_delegation_plugins,
)
from app.services.sessions.inbox import (
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_SOURCE_WORKSPACE_TASK_TERMINAL,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_DISPATCHED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    consume_running_inbox_events,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
)
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    create_space_topic_session,
    get_space_topic_sessions_by_ids,
    list_space_topic_sessions,
    update_session_reply_digest,
)
from app.services.sessions.workspace_tasks import (
    _make_dispatch_workspace_task_tool,
    register_workspace_task_plugins,
)
from app.services.tools.execution import (
    PLANNING_TOOL_DESCRIPTIONS,
    RunPlanStore,
    make_sleep_execution_tool,
)
from app.services.tools.bindings import ToolContext, format_deferred_resume_result
from tests.sessions._helpers import session_test_env
from tests.support.models import invoke_tool
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="dag-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="dag-owner", role=UserRole.USER),
    TestUserSpec(id=3, username="dag-other", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_reactive_inbox_coalesce_wakeup_and_running_direct_delivery(tmp_path: Path) -> None:
    """验证：1) 多后台子代理完成防抖合并唤醒自动派生 reactive_wakeup 主运行；2) 主运行 RUNNING 时直接原子消费零排队。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("dag-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "收件箱合并唤醒测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        r1 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "派发两个后台调研子代理"},
        )
        assert r1.status_code == 201
        main_id = r1.json()["id"]

        async with env.sessions.begin() as db:
            main_run = await claim_run(db, main_id)
            assert main_run.lease_token is not None
            main_lease = main_run.lease_token
            main_thread_id = main_run.thread_id

        ctx = ToolContext(sessions=env.sessions, run_id=main_id, owner_id=2, lease_token=main_lease)
        del_tool = make_delegation_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        dispatched = json.loads(
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [
                        {"role": "子代理A", "task": "调研A", "instruction": "分析A"},
                        {"role": "子代理B", "task": "调研B", "instruction": "分析B"},
                    ],
                },
            )
        )
        child_a_id = dispatched["dispatched"][0]["run_id"]
        child_b_id = dispatched["dispatched"][1]["run_id"]

        # 主运行先收尾，线程恢复空闲
        async with env.sessions.begin() as db:
            main_row = await db.get(AgentRun, main_id)
            assert main_row is not None
            await complete_run(db, main_id, attempt_from_run(main_row), final_text="已派发后台任务。")

        # 两个后台子代理先后完成，触发收件箱入队与防抖窗口合并
        async with env.sessions.begin() as db:
            ca = await claim_run(db, child_a_id)
            assert ca.lease_token is not None
            await complete_run(db, child_a_id, attempt_from_run(ca), final_text="A 调研完成：结论 Alpha")
        async with env.sessions.begin() as db:
            cb = await claim_run(db, child_b_id)
            assert cb.lease_token is not None
            await complete_run(db, child_b_id, attempt_from_run(cb), final_text="B 调研完成：结论 Beta")

        async with env.sessions() as db:
            ev_rows = list(
                (
                    await db.scalars(select(SessionInboxEvent).where(SessionInboxEvent.session_id == session_id).order_by(SessionInboxEvent.create_time.asc()))
                ).all()
            )
            assert len(ev_rows) == 2
            assert all(e.state == INBOX_STATE_PENDING for e in ev_rows)
            assert all(e.source_kind == INBOX_SOURCE_SUBAGENT_TERMINAL for e in ev_rows)
            # 防抖窗对齐：较早事件的 due_at 已被推齐至最新事件防抖窗末尾
            assert ev_rows[0].due_at == ev_rows[1].due_at
            due_time = ev_rows[1].due_at

        # 未到期时不认领
        too_early = await claim_due_session_inbox_batch(
            "worker-test",
            sessions=env.sessions,
            now=due_time - timedelta(seconds=1),
        )
        assert too_early is None

        # 到期后一次合并认领整批 2 条事件
        batch = await claim_due_session_inbox_batch(
            "worker-test",
            sessions=env.sessions,
            now=due_time + timedelta(seconds=1),
        )
        assert batch is not None
        assert len(batch.event_ids) == 2
        assert batch.thread_id == main_thread_id

        wakeup_run = await execute_session_inbox_wakeup(batch, "worker-test", sessions=env.sessions)
        assert wakeup_run is not None
        assert wakeup_run.trigger_source == RunTriggerSource.REACTIVE_WAKEUP.value
        assert wakeup_run.session_id == session_id
        assert wakeup_run.thread_id == main_thread_id

        async with env.sessions() as db:
            ev_after = list((await db.scalars(select(SessionInboxEvent).where(SessionInboxEvent.session_id == session_id))).all())
            assert all(e.state == INBOX_STATE_DISPATCHED and e.consumed_by_run_id == wakeup_run.id for e in ev_after)
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == wakeup_run.id))
            assert msg is not None
            assert "Alpha" in msg.content and "Beta" in msg.content

        # 运行中主控直投消费测试：当 wakeup_run 处于 RUNNING 时，新到的到期事件不被空闲 Worker 抢跑，而是步间直投消费
        async with env.sessions.begin() as db:
            running_main = await claim_run(db, wakeup_run.id)
            now = shanghai_now(naive=True)
            await enqueue_session_inbox_event(
                db,
                session_id=session_id,
                thread_id=main_thread_id,
                owner_id=2,
                source_kind="external_signal",
                source_run_id="ext-1",
                payload={"name": "价格异动", "summary": "原油上涨 5%"},
                coalesce_seconds=0.0,
                now=now - timedelta(seconds=1),
            )

        # 线程处于 RUNNING 忙态时，Worker 空闲认领返回 None
        assert await claim_due_session_inbox_batch("worker-test", sessions=env.sessions) is None

        # RunInboxDeliveryProvider 在主运行步间原子消费并直投
        async with env.sessions.begin() as db:
            live_run = await db.get(AgentRun, running_main.id)
            assert live_run is not None
            delivered = await consume_running_inbox_events(db, live_run)
            assert len(delivered) == 1
            assert delivered[0]["source_kind"] == "external_signal"
            assert "原油上涨 5%" in delivered[0]["summary"]
            # 二次调用零重复消费
            assert await consume_running_inbox_events(db, live_run) == []


@pytest.mark.anyio
async def test_sleep_execution_timer_external_event_and_stagnation_alert(tmp_path: Path) -> None:
    """验证 sleep_execution 的 TIMER 到期唤醒、POST /runs/events/{correlation_key} 外部回调唤醒与 STAGNATION_ALERT 处置。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("dag-owner")
        other_headers = env.auth("dag-other")

        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "主动休眠测试"})
        session_id = created.json()["id"]

        # 1) sleep_execution 参数校验与 TIMER 到期唤醒
        r_timer = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "休眠等待定时窗口"},
        )
        run_timer_id = r_timer.json()["id"]
        async with env.sessions.begin() as db:
            run_timer = await claim_run(db, run_timer_id)
            assert run_timer.lease_token is not None
            lease_timer = run_timer.lease_token
            attempt_timer = attempt_from_run(run_timer)

        sleep_ctx = ToolContext(sessions=env.sessions, run_id=run_timer_id, owner_id=2, lease_token=lease_timer)
        sleep_tool = make_sleep_execution_tool(sleep_ctx)

        with pytest.raises(ModelRetry, match="必须至少提供"):
            await invoke_tool(sleep_tool, sleep_ctx, {"reason": "无条件休眠"})

        with pytest.raises(CallDeferred) as timer_exc:
            await invoke_tool(sleep_tool, sleep_ctx, {"duration_seconds": 60, "reason": "等待行情开盘"})
        assert timer_exc.value.metadata is not None
        assert timer_exc.value.metadata["interrupt_kind"] == InterruptKind.TIMER.value
        timer_payload = timer_exc.value.metadata["payload"]
        assert timer_payload["resume_at"] is not None

        async with env.sessions.begin() as db:
            intr_timer = await persist_interrupt(
                db,
                run_timer_id,
                attempt_timer,
                "cp-timer-1",
                InterruptKind.TIMER,
                timer_payload,
            )
            assert intr_timer.resume_at is not None
            assert await resolve_due_timer_interrupts(db) == 0
            intr_timer.resume_at = shanghai_now(naive=True) - timedelta(seconds=5)
            await db.flush()
            resolved_cnt = await resolve_due_timer_interrupts(db)
            assert resolved_cnt == 1
            await db.refresh(intr_timer)
            assert intr_timer.state == InterruptState.RESOLVED
            formatted = json.loads(format_deferred_resume_result(InterruptKind.TIMER, intr_timer.payload, intr_timer.resolution or {}))
            assert formatted["resumed"] is True
            assert formatted["trigger"] == "timer_due"

        # 2) sleep_execution EXTERNAL_EVENT 与 POST /api/v2/runs/events/{correlation_key}
        created2 = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "外部事件回调测试"})
        session2_id = created2.json()["id"]
        r_ext = await env.client.post(
            f"/api/v2/sessions/{session2_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "等待外部审批单回调"},
        )
        run_ext_id = r_ext.json()["id"]
        async with env.sessions.begin() as db:
            run_ext = await claim_run(db, run_ext_id)
            assert run_ext.lease_token is not None
            lease_ext = run_ext.lease_token
            attempt_ext = attempt_from_run(run_ext)

        ext_ctx = ToolContext(sessions=env.sessions, run_id=run_ext_id, owner_id=2, lease_token=lease_ext)
        ext_tool = make_sleep_execution_tool(ext_ctx)
        with pytest.raises(CallDeferred) as ext_exc:
            await invoke_tool(ext_tool, ext_ctx, {"wait_event_key": "erp-po-9981", "reason": "等待采购单审批回调"})
        assert ext_exc.value.metadata is not None
        assert ext_exc.value.metadata["interrupt_kind"] == InterruptKind.EXTERNAL_EVENT.value

        async with env.sessions.begin() as db:
            intr_ext = await persist_interrupt(
                db,
                run_ext_id,
                attempt_ext,
                "cp-ext-1",
                InterruptKind.EXTERNAL_EVENT,
                ext_exc.value.metadata["payload"],
            )
            assert intr_ext.correlation_key == "erp-po-9981"

        # 同租户其他用户越权触发应被拒绝（403）
        denied_resp = await env.client.post(
            "/api/v2/runs/events/erp-po-9981",
            headers=other_headers,
            json={"payload": {"approved": True}},
        )
        assert denied_resp.status_code == 403

        # 合法所有者触发外部回调并验证幂等重放
        idem_key = f"evt-{uuid4().hex[:8]}"
        ok_resp = await env.client.post(
            "/api/v2/runs/events/erp-po-9981",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"payload": {"approved": True, "po_no": "PO-9981"}},
        )
        assert ok_resp.status_code == 200
        ok_body = ok_resp.json()
        assert ok_body["resolved_count"] == 1
        assert ok_body["run_ids"] == [run_ext_id]

        replay_resp = await env.client.post(
            "/api/v2/runs/events/erp-po-9981",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"payload": {"approved": True, "po_no": "PO-9981"}},
        )
        assert replay_resp.status_code == 200
        assert replay_resp.json()["resolved_count"] == 1

        async with env.sessions() as db:
            refreshed_ext = await db.get(RunInterrupt, intr_ext.id)
            assert refreshed_ext is not None
            assert refreshed_ext.state == InterruptState.RESOLVED
            ext_res = json.loads(format_deferred_resume_result(InterruptKind.EXTERNAL_EVENT, refreshed_ext.payload, refreshed_ext.resolution or {}))
            assert ext_res["event_payload"]["po_no"] == "PO-9981"

        # 3) STAGNATION_ALERT 中断展示与人工决议
        created3 = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "停滞告警中断测试"})
        session3_id = created3.json()["id"]
        r_stag = await env.client.post(
            f"/api/v2/sessions/{session3_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "复杂排查"},
        )
        run_stag_id = r_stag.json()["id"]
        async with env.sessions.begin() as db:
            run_stag = await claim_run(db, run_stag_id)
            assert run_stag.lease_token is not None
            intr_stag = await persist_interrupt(
                db,
                run_stag_id,
                attempt_from_run(run_stag),
                "cp-stag-1",
                InterruptKind.STAGNATION_ALERT,
                {"reason": "连续 4 步重复调用相同查询且零增量进展", "diagnostics": {"window_steps": 4}},
            )
            out_dict = await interrupt_output(db, intr_stag, 2)
            assert "停滞告警：" in out_dict["payload"]["display_summary"]

        resolve_stag = await env.client.post(
            f"/api/v2/runs/{run_stag_id}/interrupts/{intr_stag.id}/resolve",
            headers=owner_headers,
            json={"kind": "stagnation_alert", "decision": "approve", "answer": {"guidance": "改查离线日志表"}},
        )
        assert resolve_stag.status_code == 200
        assert resolve_stag.json()["state"] == InterruptState.RESOLVED.value
        assert resolve_stag.json()["resolution"]["guidance"] == "改查离线日志表"


@pytest.mark.anyio
async def test_delegation_no_hard_cap_artifact_passthrough_model_tier_and_escalation(tmp_path: Path) -> None:
    """验证：>8 子任务无硬上限、input_artifact_ids 跨子代理直通、model_tier 路由、waiting_human 冒泡唤醒。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("dag-owner")

        # 注册 fast(SUMMARY 槽位) 与 reasoning 模型
        async with env.sessions.begin() as db:
            provider = await db.scalar(select(ProviderConnection).limit(1))
            assert provider is not None
            fast_model = ModelCatalog(
                provider_id=provider.id,
                external_id="gpt-4o-mini",
                display_name="GPT-4o Mini Fast",
                model_kind=ModelKind.CHAT,
                capability_overrides={ModelCapability.TEXT.value: True, ModelCapability.TOOLS.value: True},
                context_window=128_000,
                creator_id=1,
                published_version=1,
                status=1,
                is_deleted=0,
            )
            reasoning_model = ModelCatalog(
                provider_id=provider.id,
                external_id="o3-reasoner-pro",
                display_name="O3 Reasoner Pro",
                model_kind=ModelKind.CHAT,
                capability_overrides={
                    ModelCapability.TEXT.value: True,
                    ModelCapability.TOOLS.value: True,
                    ModelCapability.REASONING.value: True,
                },
                context_window=128_000,
                creator_id=1,
                published_version=1,
                status=1,
                is_deleted=0,
            )
            db.add_all([fast_model, reasoning_model])
            await db.flush()
            fast_model_id = fast_model.id
            reasoning_model_id = reasoning_model.id
            db.add(ModelDefaultSlotBinding(tenant_id=1, slot=ModelDefaultSlot.SUMMARY.value, model_id=fast_model_id, updated_by=1))
            await db.flush()

        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "DAG 委派增强测试"})
        session_id = created.json()["id"]
        r_main = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "并发拆解 10 个子任务"},
        )
        main_id = r_main.json()["id"]

        async with env.sessions.begin() as db:
            main_run = await claim_run(db, main_id)
            assert main_run.lease_token is not None
            main_lease = main_run.lease_token
            # 造一个上游子代理产出的 READY 交付物 & 一个跨用户私有产物
            own_art = Artifact(
                id=str(uuid4()),
                owner_id=2,
                run_id=main_id,
                filename="upstream_summary.json",
                media_type="application/json",
                byte_size=128,
                sha256="a" * 64,
                storage_key="k1",
                source=ArtifactOrigin.GENERATED,
                visibility=ArtifactVisibility.DELIVERABLE.value,
                state=ArtifactState.READY,
                status=1,
                is_deleted=0,
            )
            other_art = Artifact(
                id=str(uuid4()),
                owner_id=3,
                run_id=None,
                filename="secret.txt",
                media_type="text/plain",
                byte_size=16,
                sha256="b" * 64,
                storage_key="k2",
                source=ArtifactOrigin.UPLOAD,
                visibility=ArtifactVisibility.INTERNAL.value,
                state=ArtifactState.READY,
                status=1,
                is_deleted=0,
            )
            db.add_all([own_art, other_art])
            await db.flush()
            own_art_id = own_art.id
            other_art_id = other_art.id

        ctx = ToolContext(sessions=env.sessions, run_id=main_id, owner_id=2, lease_token=main_lease)
        del_tool = make_delegation_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)

        # 1) 跨用户产物直通被拒绝
        with pytest.raises(ModelRetry):
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "tasks": [
                        {
                            "role": "越权探测",
                            "task": "读取他人产物",
                            "instruction": "尝试挂载",
                            "input_artifact_ids": [other_art_id],
                        }
                    ]
                },
            )

        # 2) 单波次超 4 个子任务被硬上限拦截；单波次 <=4 (4 个) 支持 wait="any" + model_tier + input_artifact_ids 跨子代理直通
        ten_tasks = [
            {
                "role": f"worker-{i}",
                "task": f"子任务 {i}",
                "instruction": f"处理分片 {i}",
                "model_tier": "fast" if i == 0 else ("reasoning" if i == 1 else "inherit"),
                "input_artifact_ids": [own_art_id] if i == 0 else None,
            }
            for i in range(10)
        ]
        with pytest.raises(ToolArgumentsError) as over_exc:
            await invoke_tool(del_tool, ctx, {"tasks": ten_tasks, "wait": "any"})
        over_payload = json.loads(str(over_exc.value))
        assert over_payload["error"] == "invalid_tool_arguments"
        assert over_payload["retryable"] is True
        assert any(issue["path"] == "/tasks" and issue["rule"] == "too_long" for issue in over_payload["issues"])
        async with env.sessions() as db:
            rejected_children = await db.scalar(select(func.count()).select_from(AgentRun).where(AgentRun.parent_run_id == main_id))
            assert rejected_children == 0

        wave_tasks = ten_tasks[:4]
        with pytest.raises(CallDeferred) as del_exc:
            await invoke_tool(del_tool, ctx, {"tasks": wave_tasks, "wait": "any"})
        assert del_exc.value.metadata is not None
        payload_wave = del_exc.value.metadata["payload"]
        child_ids = payload_wave["child_run_ids"]
        assert len(child_ids) == 4
        assert payload_wave["wait_mode"] == "any"

        async with env.sessions() as db:
            c0 = await db.get(AgentRun, child_ids[0])
            c1 = await db.get(AgentRun, child_ids[1])
            assert c0 is not None and c1 is not None
            assert c0.model_id == fast_model_id
            assert c0.agent_thinking_mode == ModelThinkingMode.DISABLED.value
            assert c1.model_id == reasoning_model_id
            assert c1.agent_thinking_mode == ModelThinkingMode.HIGH.value
            # 验证 input_artifact_ids 已挂载进子代理附件
            c0_msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == c0.id))
            assert c0_msg is not None
            assert "upstream_summary.json" in c0_msg.content
            att = await db.scalar(
                select(AgentMessageAttachment).where(
                    AgentMessageAttachment.message_id == c0_msg.id,
                    AgentMessageAttachment.artifact_id == own_art_id,
                )
            )
            assert att is not None

        # 3) send_message_to_subagent 也支持 input_artifact_ids 挂载
        async with env.sessions.begin() as db:
            c0_claimed = await claim_run(db, child_ids[0])
            assert c0_claimed.lease_token is not None
            await complete_run(db, child_ids[0], attempt_from_run(c0_claimed), final_text="首轮完成")

        send_tool = make_send_message_to_subagent_tool(ctx)
        with pytest.raises(CallDeferred) as send_exc:
            await invoke_tool(
                send_tool,
                ctx,
                {
                    "run_id": child_ids[0],
                    "message": "请基于新附件复核",
                    "input_artifact_ids": [own_art_id],
                },
            )
        followup_id = send_exc.value.metadata["payload"]["child_run_ids"][0]
        async with env.sessions() as db:
            f_msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == followup_id))
            assert f_msg is not None
            f_att = await db.scalar(
                select(AgentMessageAttachment).where(
                    AgentMessageAttachment.message_id == f_msg.id,
                    AgentMessageAttachment.artifact_id == own_art_id,
                )
            )
            assert f_att is not None

        # 4) wait="all" 时一子代理完成、其余卡 waiting_human（tool_approval），自动冒泡唤醒父运行
        created_esc = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "人工审批冒泡测试"})
        esc_session_id = created_esc.json()["id"]
        r_esc = await env.client.post(
            f"/api/v2/sessions/{esc_session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "并行双分支"},
        )
        esc_parent_id = r_esc.json()["id"]
        async with env.sessions.begin() as db:
            esc_parent = await claim_run(db, esc_parent_id)
            assert esc_parent.lease_token is not None
            esc_lease = esc_parent.lease_token

        esc_ctx = ToolContext(sessions=env.sessions, run_id=esc_parent_id, owner_id=2, lease_token=esc_lease)
        esc_tool = make_delegation_tool(esc_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        with pytest.raises(CallDeferred) as esc_defer:
            await invoke_tool(
                esc_tool,
                esc_ctx,
                {
                    "wait": "all",
                    "tasks": [
                        {"role": "分支1", "task": "只读查询", "instruction": "查数据"},
                        {"role": "分支2", "task": "敏感写入", "instruction": "需人工审批"},
                    ],
                },
            )
        esc_c1, esc_c2 = esc_defer.value.metadata["payload"]["child_run_ids"]
        async with env.sessions.begin() as db:
            esc_parent_row = await db.get(AgentRun, esc_parent_id)
            assert esc_parent_row is not None
            parent_intr = await persist_interrupt(
                db,
                esc_parent_id,
                attempt_from_run(esc_parent_row),
                "cp-esc-parent",
                InterruptKind.DELEGATION,
                esc_defer.value.metadata["payload"],
            )
            # 分支 1 完成
            r_c1 = await claim_run(db, esc_c1)
            assert r_c1.lease_token is not None
            await complete_run(db, esc_c1, attempt_from_run(r_c1), final_text="分支1已完成交付")
            # 此时分支 2 还在排队，父运行仍为 pending
            await db.refresh(parent_intr)
            assert parent_intr.state == InterruptState.PENDING

            # 分支 2 进入 tool_approval 人工审批中断 -> 触发父运行冒泡唤醒
            r_c2 = await claim_run(db, esc_c2)
            assert r_c2.lease_token is not None
            c2_intr = await persist_interrupt(
                db,
                esc_c2,
                attempt_from_run(r_c2),
                "cp-esc-c2",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "write_erp", "call_id": "call_1"}]},
            )
            await db.refresh(parent_intr)
            assert parent_intr.state == InterruptState.RESOLVED
            assert parent_intr.resolution is not None
            assert parent_intr.resolution["escalated_for_human_approval"] is True
            assert len(parent_intr.resolution["results"]) == 1
            assert parent_intr.resolution["results"][0]["answer"] == "分支1已完成交付"
            assert len(parent_intr.resolution["waiting_human_subagents"]) == 1
            assert parent_intr.resolution["waiting_human_subagents"][0]["interrupt_id"] == c2_intr.id
            formatted_esc = json.loads(format_delegation_resume_result(parent_intr.payload, parent_intr.resolution))
            assert formatted_esc["escalated_for_human_approval"] is True
            assert "人工审批" in formatted_esc["notice"]
            # 完成守卫放行父运行汇报人工审批清单，不死锁
            esc_parent_latest = await db.get(AgentRun, esc_parent_id)
            assert esc_parent_latest is not None
            assert await guard_mentioned_agents_delegated(db, esc_parent_latest) is None


@pytest.mark.anyio
async def test_map_subagents_batch_schema_validation_and_jsonl_deliverable(tmp_path: Path) -> None:
    """验证 map_subagents 确定性批处理派发、JSON Schema 校验与结构化 JSONL 交付物汇总。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("dag-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "map_subagents 批处理测试"})
        session_id = created.json()["id"]
        r_main = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "批量评估 3 座城市"},
        )
        parent_id = r_main.json()["id"]

        async with env.sessions.begin() as db:
            parent_run = await claim_run(db, parent_id)
            assert parent_run.lease_token is not None
            parent_lease = parent_run.lease_token
            parent_attempt = attempt_from_run(parent_run)

        ctx = ToolContext(sessions=env.sessions, run_id=parent_id, owner_id=2, lease_token=parent_lease)
        map_tool = make_map_subagents_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        schema = {
            "type": "object",
            "properties": {"city": {"type": "string"}, "score": {"type": "integer"}},
            "required": ["city", "score"],
        }

        with pytest.raises(CallDeferred) as map_defer:
            await invoke_tool(
                map_tool,
                ctx,
                {
                    "items": [{"city": "上海"}, {"city": "深圳"}, {"city": "杭州"}],
                    "instruction_template": "请评估城市 {city}（序号 {index}）并输出评分 JSON",
                    "role": "城市评估员",
                    "model_tier": "fast",
                    "output_schema": schema,
                },
            )
        assert map_defer.value.metadata is not None
        map_payload = map_defer.value.metadata["payload"]
        assert map_payload["tool_name"] == MAP_SUBAGENTS_TOOL
        child_ids = map_payload["child_run_ids"]
        assert len(child_ids) == 3

        async with env.sessions.begin() as db:
            p_intr = await persist_interrupt(
                db,
                parent_id,
                parent_attempt,
                "cp-map-1",
                InterruptKind.DELEGATION,
                map_payload,
            )
            answers = [
                '```json\n{"city": "上海", "score": 95}\n```',
                '{"city": "深圳", "score": 92}',
                '{"city": "杭州", "score": "not-an-int"}',
            ]
            for cid, ans in zip(child_ids, answers, strict=True):
                child = await claim_run(db, cid)
                assert child.lease_token is not None
                await complete_run(db, cid, attempt_from_run(child), final_text=ans)

            await db.refresh(p_intr)
            assert p_intr.state == InterruptState.RESOLVED
            assert p_intr.resolution is not None
            summary = p_intr.resolution["map_summary"]
            assert summary["total"] == 3
            assert summary["succeeded"] == 3
            assert summary["valid_count"] == 2
            assert summary["invalid_count"] == 1
            assert summary["jsonl_artifact_id"] is not None
            assert str(summary["jsonl_filename"]).endswith(".jsonl")
            formatted = json.loads(format_delegation_resume_result(p_intr.payload, p_intr.resolution))
            assert formatted["tool"] == MAP_SUBAGENTS_TOOL
            assert formatted["valid_count"] == 2
            assert formatted["records"][2]["valid"] is False


@pytest.mark.anyio
async def test_dag_plan_store_workspace_notify_and_session_digest_contract(tmp_path: Path) -> None:
    """验证 RunPlanStore 真 DAG 字段往返持久化、workspace_tasks notify_on_complete 唤醒与 SpaceTopicSessionSummary 契约。"""
    register_workspace_task_plugins()
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("dag-owner")
        # 1) RunPlanStore DAG 字段持久化与往返恢复
        assert "同一时刻仅 1 个步骤" not in PLANNING_TOOL_DESCRIPTIONS["write_plan"]
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "DAG 计划测试"})
        session_id = created.json()["id"]
        r_plan = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "执行 DAG 计划"},
        )
        run_id = r_plan.json()["id"]
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None
            plan_attempt = attempt_from_run(claimed)

        store = RunPlanStore(env.sessions, run_id, plan_attempt)
        await store.set_items(
            [
                PlanItem(id="root", content="总览调研", status=TaskStatus.in_progress),
                PlanItem(id="b1", content="财务分支", status=TaskStatus.in_progress, parent_id="root", depends_on=[]),
                PlanItem(id="b2", content="法务分支", status=TaskStatus.in_progress, parent_id="root", depends_on=[]),
                PlanItem(id="merge", content="交叉汇总", status=TaskStatus.pending, parent_id="root", depends_on=["b1", "b2"]),
            ]
        )
        linked = await store.link_item_metadata("b1", assigned_run_ids=["run-child-1"], deliverable_artifact_ids=["art-1"])
        assert linked is True

        async with env.sessions() as db:
            saved_run = await db.get(AgentRun, run_id)
            assert saved_run is not None
            assert isinstance(saved_run.task_list, dict)
            snapshot = saved_run.task_list

        rehydrated = RunPlanStore(env.sessions, run_id, plan_attempt, initial_snapshot=snapshot)
        items_by_id = {item.id: item for item in await rehydrated.get_items()}
        assert items_by_id["b1"].parent_id == "root"
        assert items_by_id["merge"].depends_on == ["b1", "b2"]
        assert items_by_id["b1"].status == TaskStatus.in_progress
        assert items_by_id["b2"].status == TaskStatus.in_progress
        assert rehydrated.get_item_metadata("b1") == {
            "assigned_run_ids": ["run-child-1"],
            "deliverable_artifact_ids": ["art-1"],
        }

        # 2) workspace_tasks notify_on_complete=True 完成触发发起会话 SessionInboxEvent
        async with env.sessions.begin() as db:
            project = Project(
                id=str(uuid4()),
                owner_id=2,
                name="测试项目",
                archived=False,
                version=1,
                status=1,
                is_deleted=0,
            )
            db.add(project)
            await db.flush()
            origin_sess = AgentSession(
                id=str(uuid4()),
                owner_id=2,
                project_id=project.id,
                thread_id=str(uuid4()),
                title="发起会话",
                archived=False,
                version=1,
                status=1,
                is_deleted=0,
            )
            db.add(origin_sess)
            await db.flush()
            model = await db.scalar(select(ModelCatalog).limit(1))
            assert model is not None
            origin_run = await create_run(
                db,
                2,
                session_id=origin_sess.id,
                thread_id=origin_sess.thread_id,
                model_id=model.id,
                input_text="派发项目后台任务",
                agent_system_prompt="你是项目助手",
                agent_max_output_tokens=1024,
                project_id=project.id,
            )
            origin_claimed = await claim_run(db, origin_run.id)
            assert origin_claimed.lease_token is not None
            origin_lease = origin_claimed.lease_token
            origin_session_id = origin_sess.id

        ws_ctx = ToolContext(sessions=env.sessions, run_id=origin_run.id, owner_id=2, lease_token=origin_lease)
        ws_tool = _make_dispatch_workspace_task_tool(ws_ctx)
        ws_resp = json.loads(
            await invoke_tool(
                ws_tool,
                ws_ctx,
                {
                    "prompt": "后台整理季度数据",
                    "topic_title": "季度数据整理",
                    "notify_on_complete": True,
                },
            )
        )
        assert ws_resp["notify_on_complete"] is True
        dispatched_ws_run_id = ws_resp["run_id"]

        async with env.sessions.begin() as db:
            ws_claimed = await claim_run(db, dispatched_ws_run_id)
            assert ws_claimed.lease_token is not None
            await complete_run(db, dispatched_ws_run_id, attempt_from_run(ws_claimed), final_text="季度数据整理完成")

        async with env.sessions() as db:
            ws_inbox = await db.scalar(
                select(SessionInboxEvent).where(
                    SessionInboxEvent.session_id == origin_session_id,
                    SessionInboxEvent.source_kind == INBOX_SOURCE_WORKSPACE_TASK_TERMINAL,
                    SessionInboxEvent.source_run_id == dispatched_ws_run_id,
                )
            )
            assert ws_inbox is not None
            assert ws_inbox.payload["answer"] == "季度数据整理完成"
            assert ws_inbox.payload["truncated"] is False

        # 3) sessions/service.py SpaceTopicSessionSummary + update_session_reply_digest 契约
        space_id = str(uuid4())
        async with env.sessions.begin() as db:
            s1 = await create_space_topic_session(db, space_id=space_id, creator_id=2, agent_id=None, model_id=None, title="话题1")
            s2 = await create_space_topic_session(db, space_id=space_id, creator_id=2, agent_id=None, model_id=None, title="话题2")
            await update_session_reply_digest(
                db,
                s1.id,
                reply_seq=10,
                reply_preview="第 10 条最新结论",
                topic_digest={"goal": "核对预算", "latest_conclusion": "已核对完毕"},
            )
            # 回退的 reply_seq 不得覆盖 last_reply_seq / last_reply_preview
            await update_session_reply_digest(
                db,
                s1.id,
                reply_seq=5,
                reply_preview="旧的第 5 条消息",
            )
            listed = await list_space_topic_sessions(db, space_id, limit=None)
            by_ids = await get_space_topic_sessions_by_ids(db, space_id, [s1.id, s2.id])
            assert len(listed) == 2
            assert isinstance(by_ids[s1.id], SpaceTopicSessionSummary)
            assert by_ids[s1.id].last_reply_seq == 10
            assert by_ids[s1.id].last_reply_preview == "第 10 条最新结论"
            assert by_ids[s1.id].topic_digest_json == {"goal": "核对预算", "latest_conclusion": "已核对完毕"}
            assert DELEGATE_TO_AGENT_TOOL == "delegate_to_agent"


@pytest.mark.anyio
async def test_task_list_dag_fields_inheritance_and_delegation_binding(tmp_path: Path) -> None:
    """验证 TaskListItemOut DAG 字段透传、跨轮继承保留与 delegate_to_agent/子运行交付物回流绑定。"""
    register_delegation_plugins()

    # 1. 纯函数验证 DAG 字段校验与跨轮继承保留
    raw_snapshot = {
        "version": 1,
        "revision": 3,
        "items": [
            {
                "id": "1",
                "title": "收集资料",
                "status": "completed",
                "parent_id": None,
                "depends_on": [],
                "assigned_run_ids": ["run-a"],
                "deliverable_artifact_ids": ["art-a"],
            },
            {
                "id": "2",
                "title": "合同违约金审查",
                "status": "in_progress",
                "parent_id": "1",
                "depends_on": ["1"],
                "assigned_run_ids": ["run-b"],
                "deliverable_artifact_ids": ["art-b"],
            },
        ],
    }
    dto = TaskListSnapshotOut.model_validate(raw_snapshot)
    assert dto.items[1].parent_id == "1"
    assert dto.items[1].depends_on == ["1"]
    assert dto.items[1].assigned_run_ids == ["run-b"]
    assert dto.items[1].deliverable_artifact_ids == ["art-b"]

    inherited = prepare_inherited_task_list(raw_snapshot, RunState.FAILED)
    assert inherited is not None
    assert inherited["items"][1]["parent_id"] == "1"
    assert inherited["items"][1]["depends_on"] == ["1"]
    assert inherited["items"][1]["assigned_run_ids"] == ["run-b"]
    assert inherited["items"][1]["deliverable_artifact_ids"] == ["art-b"]

    # 2. 真实 delegate_to_agent 绑定 assigned_run_ids + 子运行终态回流绑定 deliverable_artifact_ids
    async with v2_test_env(tmp_path, db_name="dag_bind.db", seed_default_model=True, seed_default_agent=True) as env:
        sess = (await env.client.post("/api/v2/sessions", json={"title": "DAG 委派绑定"}, headers=env.auth("admin"))).json()
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                parent = await create_run(
                    db,
                    1,
                    session_id=sess["id"],
                    thread_id=sess["thread_id"],
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="请分步核查合同条款",
                    request_key="dag-parent-1",
                )
                parent = await claim_run(db, parent.id)
                parent_id = parent.id
                parent_lease = parent.lease_token or ""
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == parent_id)
                    .values(
                        task_list={
                            "version": 1,
                            "revision": 1,
                            "items": [
                                {"id": "1", "title": "合同违约金审查", "status": "in_progress", "parent_id": None, "depends_on": []},
                                {"id": "2", "title": "汇总审查结论", "status": "pending", "parent_id": None, "depends_on": ["1"]},
                            ],
                        }
                    )
                )

        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=parent_id,
            owner_id=1,
            lease_token=parent_lease,
            settings=AppSettings(),
        )
        deleg_tool = make_delegation_tool(tool_ctx, allowed_agent_ids=None, allow_ad_hoc=True)
        with tenant_scope(1):
            raw_result = await deleg_tool.function(
                SimpleNamespace(deps=tool_ctx, tool_call_id="call-dag-1"),
                tasks=[
                    {
                        "agent_id": None,
                        "role": "法务助理",
                        "task": "合同违约金审查",
                        "instruction": "请核查合同第 8 条违约金比例上限。",
                    }
                ],
                background=True,
                wait="all",
            )
        parsed = json.loads(raw_result)
        child_run_id = parsed["dispatched"][0]["run_id"]

        # 检查父运行通过 HTTP 返回的 task_list 已写入 assigned_run_ids
        parent_out = (await env.client.get(f"/api/v2/runs/{parent_id}", headers=env.auth("admin"))).json()
        step1 = parent_out["task_list"]["items"][0]
        assert child_run_id in step1["assigned_run_ids"]

        # 子运行完成并产出交付物，触发 on_delegation_run_state_changed 回流 deliverable_artifact_ids
        child_art_id = str(uuid4())
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                child = await claim_run(db, child_run_id)
                db.add(
                    Artifact(
                        id=child_art_id,
                        tenant_id=1,
                        owner_id=1,
                        run_id=child.id,
                        publication_key="child-pub-1",
                        filename="违约金核查报告.md",
                        media_type="text/markdown",
                        byte_size=1024,
                        sha256="c" * 64,
                        storage_key=f"gen/{child_art_id}",
                        source=ArtifactOrigin.GENERATED.value,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        state=ArtifactState.READY.value,
                        status=1,
                        is_deleted=0,
                    )
                )
                await db.flush()
                done_child = await complete_run(db, child.id, attempt_from_run(child), final_text="违约金核查已完成。")
                await on_delegation_run_state_changed(db, done_child, RunState.COMPLETED, shanghai_now(naive=True))

        parent_out_after = (await env.client.get(f"/api/v2/runs/{parent_id}", headers=env.auth("admin"))).json()
        step1_after = parent_out_after["task_list"]["items"][0]
        assert child_run_id in step1_after["assigned_run_ids"]
        assert child_art_id in step1_after["deliverable_artifact_ids"]

        # RunOut.from_run 对缺少分项 Token 属性的对象安全回退 0
        stub = type(
            "StubRun",
            (),
            {
                "id": "r-stub",
                "model_id": 1,
                "agent_id": 1,
                "session_id": None,
                "space_id": None,
                "triggered_by_user_id": None,
                "credential_actor_id": None,
                "trigger_message_seq": None,
                "handoff_from_run_id": None,
                "handoff_reason": None,
                "parent_run_id": None,
                "display_name": None,
                "trigger_source": "user",
                "execution_mode": "sync",
                "agent_config_version": 1,
                "agent_thinking_mode": "auto",
                "agent_builtin_capabilities": [],
                "workspace_mode": "shared",
                "model_timeout_seconds": 60,
                "tool_timeout_seconds": 30,
                "max_queue_wait_seconds": 300,
                "queue_expires_at": None,
                "model_call_count": 1,
                "reported_total_tokens": 100,
                "require_mcp_approval": False,
                "tool_call_count": 0,
                "thread_id": "t-stub",
                "state": RunState.COMPLETED,
                "execution_phase": "terminal",
                "active_interrupt_kind": None,
                "version": 1,
                "task_list": None,
                "failure_code": None,
                "create_time": shanghai_now(naive=True),
                "update_time": shanghai_now(naive=True),
            },
        )()
        stub_out = RunOut.from_run(stub, 0)
        assert (
            stub_out.reported_input_tokens,
            stub_out.reported_cached_input_tokens,
            stub_out.reported_output_tokens,
            stub_out.reported_reasoning_tokens,
        ) == (0, 0, 0, 0)
