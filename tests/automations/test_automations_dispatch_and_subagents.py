# -*- coding: utf-8 -*-
"""自动化调度派发器、熔断保护、子代理并发与审批收件箱集成测试。"""

from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import func, select

from app.core.config import get_config
from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchState,
    AutomationPauseReason,
    AutomationState,
)
from app.core.enums.run import InterruptKind, RunExecutionMode, RunState, RunTriggerSource
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, AutomationSettings
from app.models.session import AgentSession
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.auth.approvals import build_action_binding_payload
from app.services.automations.dispatcher import (
    _count_active_runs_for_automation,
    dispatch_due_automations,
)
from app.services.automations.service import AutomationApprovalPolicyStore
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.lifecycle import (
    request_cancel,
    transition_run_state,
    attempt_from_run,
)
from app.services.sessions.delegation import _spawn_child_run
from app.services.tools.execution import _NativeAskUserToolSource
from app.services.tools.bindings import ToolSourceContext
from tests.support.v2 import v2_test_env


async def _spawn_test_adhoc_child(
    db,
    *,
    parent: AgentRun,
    actor_id: int,
    role: str,
    system_prompt: str,
    text: str,
    request_key: str,
    workspace_mode: str = "readonly",
) -> AgentRun:
    return await _spawn_child_run(
        db,
        parent=parent,
        actor_id=actor_id,
        text_input=text,
        request_key=request_key,
        display_name=role,
        workspace_mode=workspace_mode,
        trigger_source=RunTriggerSource.DELEGATION.value,
        execution_mode=RunExecutionMode.SYNC.value,
        thread_id=None,
        artifacts=[],
        context_ids=set(),
        require_mcp_approval=None,
        mcp_settings=None,
        run_settings=None,
        source_run=parent,
        adhoc_prompt=system_prompt,
        adhoc_caps=[],
    )



@pytest.mark.anyio
async def test_due_dispatch_overlap_skip_circuit_breaker_and_agent_delete_pause(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")

        # 创建专职 Agent
        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=headers,
            json={"name": "巡检专员", "system_prompt": "你是巡检专员", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201, agent_resp.text
        agent_id = agent_resp.json()["id"]
        agent_etag = agent_resp.headers["ETag"]

        # 创建绑定该专职 Agent 的周期自动化
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "每小时巡检",
                "prompt": "执行巡检",
                "agent_id": agent_id,
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        # 将 next_run_at 拨回过去 30 秒触发到期扫描
        async with env.sessions.begin() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=30)

        dispatched = await dispatch_due_automations(env.sessions)
        assert dispatched == 1

        # 再次将 next_run_at 拨回过去 10 秒：因上一个 Run 仍在 QUEUED，本次应被 skip
        async with env.sessions.begin() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=10)

        dispatched_second = await dispatch_due_automations(env.sessions)
        assert dispatched_second == 0
        async with env.sessions() as db:
            skipped = await db.scalar(
                select(AutomationDispatch).where(
                    AutomationDispatch.automation_id == auto_id,
                    AutomationDispatch.dispatch_state == AutomationDispatchState.SKIPPED.value,
                )
            )
            assert skipped is not None
            assert skipped.reason_code == "previous_run_active"

        # 删除绑定 Agent -> 关联自动化必须立即自动暂停且 reason=agent_deleted
        del_resp = await env.client.post(
            f"/api/v2/agents/{agent_id}/delete",
            headers={**headers, "If-Match": agent_etag},
        )
        assert del_resp.status_code == 204
        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.state == AutomationState.PAUSED.value
            assert auto.pause_reason == AutomationPauseReason.AGENT_DELETED.value
            assert auto.next_run_at is None



@pytest.mark.anyio
async def test_consecutive_failure_circuit_breaker_standing_grants_and_session_promotion(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")

        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "熔断与授权测试",
                "prompt": "执行测试",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        # 1. 手动试跑失败不计入定时熔断；定时调度连续 5 次失败才触发自动熔断暂停
        manual_trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "manual-fail-0"},
        )
        assert manual_trig.status_code == 202
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, manual_trig.json()["run_id"])
            assert claimed is not None and claimed.lease_token
            await fail_run(db, claimed.id, attempt_from_run(claimed), "model_error")
        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.consecutive_failures == 0
            assert auto.state == AutomationState.ACTIVE.value

        last_session_id: str | None = None
        for idx in range(5):
            async with env.sessions.begin() as db:
                auto = await db.get(Automation, auto_id)
                assert auto is not None
                auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=30 + idx * 10)
            assert await dispatch_due_automations(env.sessions) == 1
            async with env.sessions() as db:
                latest_dispatch = await db.scalar(
                    select(AutomationDispatch)
                    .where(AutomationDispatch.automation_id == auto_id)
                    .order_by(AutomationDispatch.triggered_at.desc(), AutomationDispatch.id.desc())
                    .limit(1)
                )
                assert latest_dispatch is not None and latest_dispatch.run_id is not None
                run_id = latest_dispatch.run_id
                last_session_id = latest_dispatch.session_id
            async with env.sessions.begin() as db:
                claimed = await claim_run(db, run_id)
                assert claimed is not None and claimed.lease_token
                await fail_run(db, run_id, attempt_from_run(claimed), "model_error")

        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.consecutive_failures == 5
            assert auto.state == AutomationState.PAUSED.value
            assert auto.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value

        # 2. 人类向自动化隐藏会话发送追问 -> hidden_in_chat 自动翻转为 False 并出现在 /chat 列表
        assert last_session_id is not None
        follow_resp = await env.client.post(
            f"/api/v2/sessions/{last_session_id}/runs",
            headers={**headers, "Idempotency-Key": "human-follow-1"},
            json={"input_text": "继续分析一下原因"},
        )
        assert follow_resp.status_code == 201, follow_resp.text
        follow_run_id = follow_resp.json()["id"]
        async with env.sessions.begin() as db:
            await request_cancel(db, follow_run_id, 2)
        sessions_resp = await env.client.get("/api/v2/sessions", headers=headers)
        assert any(item["id"] == last_session_id for item in sessions_resp.json()["items"])

        # 3. Standing Grants 通过 AutomationApprovalPolicyStore 写入、读取并通过 API 撤销
        store = AutomationApprovalPolicyStore()
        fake_run = AgentRun(id="r-grant", owner_id=2, automation_id=auto_id, thread_id="t-grant", state=RunState.RUNNING)
        async with env.sessions.begin() as db:
            read_before = await store.read(db, fake_run)
            assert read_before is not None
            scope_id, _policy, ver = read_before
            ok = await store.write(
                db,
                fake_run,
                scope_id,
                ver,
                {"mode": "allow_tools", "tools": [{"tool_id": 99, "connection_id": 1, "remote_name": "notify", "name": "推送"}]},
            )
            assert ok is True

        detail = (await env.client.get(f"/api/v2/automations/{auto_id}", headers=headers)).json()
        assert len(detail["standing_grants"]["tools"]) == 1
        grants_ver = detail["standing_grants"]["version"]

        revoke_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/standing-grants/revoke",
            headers={**headers, "If-Match": f'"{grants_ver}"'},
            json={"tool_id": 99},
        )
        assert revoke_resp.status_code == 200, revoke_resp.text
        assert revoke_resp.json()["standing_grants"]["tools"] == []
        assert revoke_resp.headers["ETag"] == f'"v{revoke_resp.json()["standing_grants"]["version"]}"'



@pytest.mark.anyio
async def test_once_manual_run_preserves_schedule_delegation_governance_and_dedup_badge(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        future_iso = (shanghai_now(naive=True) + timedelta(hours=2)).isoformat(timespec="seconds")

        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "一次性测试",
                "prompt": "汇报状态",
                "trigger_type": "once",
                "trigger_config": {"run_at": future_iso},
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        auto_id = create_resp.json()["id"]

        # 1. 手动试跑完成后，一次性自动化必须仍保持 active 且保留原定 next_run_at
        trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "once-manual-1"},
        )
        assert trig.status_code == 202
        manual_run_id = trig.json()["run_id"]
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, manual_run_id)
            assert claimed is not None and claimed.lease_token
            # 1a. 委派子代理必须继承 automation_id 与 automation_approval_policy，且裁剪 ask_user
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            child_run = await _spawn_test_adhoc_child(
                db,
                parent=claimed,
                actor_id=2,
                role="调研助手",
                system_prompt="只读调研",
                text="调研资料",
                request_key="child-auto-1",
                workspace_mode="readonly",
            )
            assert child_run.automation_id == auto_id
            assert child_run.automation_approval_policy == AutomationApprovalPolicy.WAIT_APPROVAL.value
            assert len(await _NativeAskUserToolSource().specs(db, child_run, context=ToolSourceContext(sessions=env.sessions, model=model))) == 0

            # 1b. DELEGATION 中断不误标为 WAITING_APPROVAL
            await persist_interrupt(
                db,
                claimed.id,
                attempt_from_run(claimed),
                "cp-del-1",
                InterruptKind.DELEGATION,
                {"child_run_ids": [child_run.id], "wait_mode": "all"},
            )

        async with env.sessions() as db:
            dispatch_after_del = await db.scalar(select(AutomationDispatch).where(AutomationDispatch.run_id == manual_run_id))
            assert dispatch_after_del is not None
            assert dispatch_after_del.dispatch_state != AutomationDispatchState.WAITING_APPROVAL.value

        # 1c. TOOL_APPROVAL 中断标为 WAITING_APPROVAL，且 attention_count 去重（不把同一条未读待审批算两次）
        async with env.sessions.begin() as db:
            run_obj = await db.get(AgentRun, manual_run_id)
            assert run_obj is not None
            run_obj.state = RunState.RUNNING.value
            run_obj.lease_token = "lease-approval"
            run_obj.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            await db.flush()
            await persist_interrupt(
                db,
                run_obj.id,
                attempt_from_run(run_obj),
                "cp-app-1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"call_id": "call-send-email-1", "name": "send_email"}]},
            )
        summary_resp = await env.client.get("/api/v2/automations/inbox/summary", headers=headers)
        assert summary_resp.status_code == 200
        summary = summary_resp.json()
        assert summary["unread_count"] == 1
        assert summary["waiting_approval_count"] == 1
        assert summary["attention_count"] == 1

        # 1d. 手动试跑完成 -> 规则仍是 active 且 next_run_at 仍在
        async with env.sessions.begin() as db:
            run_obj = await db.get(AgentRun, manual_run_id)
            assert run_obj is not None
            run_obj.state = RunState.RUNNING.value
            run_obj.lease_token = "lease-done"
            run_obj.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            await db.flush()
            await complete_run(db, run_obj.id, attempt_from_run(run_obj), final_text="试跑成功")

        detail_after_manual = (await env.client.get(f"/api/v2/automations/{auto_id}", headers=headers)).json()
        assert detail_after_manual["state"] == "active"
        assert detail_after_manual["next_run_at"] is not None

        # 2. 定时调度完成后进入 completed；编辑为新未来时间后自动重新激活
        async with env.sessions.begin() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=15)
        assert await dispatch_due_automations(env.sessions) == 1
        async with env.sessions() as db:
            sched_dispatch = await db.scalar(
                select(AutomationDispatch).where(
                    AutomationDispatch.automation_id == auto_id,
                    AutomationDispatch.trigger_source == "schedule",
                )
            )
            assert sched_dispatch is not None and sched_dispatch.run_id is not None
            sched_run_id = sched_dispatch.run_id
        async with env.sessions.begin() as db:
            claimed_sched = await claim_run(db, sched_run_id)
            assert claimed_sched is not None and claimed_sched.lease_token
            await complete_run(db, claimed_sched.id, attempt_from_run(claimed_sched), final_text="正式完成")

        completed_detail = await env.client.get(f"/api/v2/automations/{auto_id}", headers=headers)
        assert completed_detail.json()["state"] == "completed"
        new_future = (shanghai_now(naive=True) + timedelta(hours=5)).isoformat(timespec="seconds")
        reactivated = await env.client.post(
            f"/api/v2/automations/{auto_id}/update",
            headers={**headers, "If-Match": completed_detail.headers["ETag"]},
            json={"trigger_type": "once", "trigger_config": {"run_at": new_future}, "timezone": "Asia/Shanghai"},
        )
        assert reactivated.status_code == 200, reactivated.text
        assert reactivated.json()["state"] == "active"
        assert reactivated.json()["next_run_at"] is not None



@pytest.mark.anyio
async def test_subagent_runs_do_not_consume_automation_concurrency_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """委派子代理运行不计入自动化并发上限，只有根运行计入 max_concurrent_runs。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        monkeypatch.setattr(get_config(), "AUTOMATION_MAX_CONCURRENT_RUNS", 2)

        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "并发上限测试",
                "prompt": "分析事件",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
                "session_mode": "fresh",
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]
        callback_path = create_resp.json()["webhook"]["callback_path"]
        secret = create_resp.json()["webhook_secret"]

        first = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "conc-1"},
            json={"n": 1},
        )
        assert first.status_code == 202
        root_run_id = first.json()["run_id"]

        # 为第一个根运行创建 3 个活跃委派子代理（均继承 automation_id）
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, root_run_id)
            assert claimed is not None
            for idx in range(3):
                await _spawn_test_adhoc_child(
                    db,
                    parent=claimed,
                    actor_id=2,
                    role=f"子代理-{idx}",
                    system_prompt="子任务",
                    text=f"调研-{idx}",
                    request_key=f"conc-child-{idx}",
                    workspace_mode="readonly",
                )

        async with env.sessions() as db:
            assert await _count_active_runs_for_automation(db, auto_id) == 1

        # 第 2 次 Webhook 应正常受理（总根运行=2 <= 上限 2），第 3 次应返回 429
        second = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "conc-2"},
            json={"n": 2},
        )
        assert second.status_code == 202, second.text

        third = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "conc-3"},
            json={"n": 3},
        )
        assert third.status_code == 429
        assert third.json()["code"] == "AUTOMATION_CONCURRENCY_LIMIT"



@pytest.mark.anyio
async def test_subagent_approval_inbox_targeting_and_immediate_reconcile(tmp_path: Path) -> None:
    """子代理触发审批时，收件箱与历史返回子运行 pending_interrupt_run_id；双子代理逐个批准后立即收敛状态。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "子代理审批回归",
                "prompt": "委派执行",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "sub-app-1"},
        )
        assert trig.status_code == 202
        root_run_id = trig.json()["run_id"]

        async with env.sessions.begin() as db:
            root = await claim_run(db, root_run_id)
            assert root is not None and root.lease_token
            child1 = await _spawn_test_adhoc_child(
                db,
                parent=root,
                actor_id=2,
                role="执行员1",
                system_prompt="子任务1",
                text="任务1",
                request_key="sub-app-child-1",
                workspace_mode="readonly",
            )
            child2 = await _spawn_test_adhoc_child(
                db,
                parent=root,
                actor_id=2,
                role="执行员2",
                system_prompt="子任务2",
                text="任务2",
                request_key="sub-app-child-2",
                workspace_mode="readonly",
            )
            await persist_interrupt(
                db,
                root.id,
                attempt_from_run(root),
                "cp-root-del",
                InterruptKind.DELEGATION,
                {"child_run_ids": [child1.id, child2.id], "wait_mode": "all"},
            )
            c1 = await claim_run(db, child1.id)
            c2 = await claim_run(db, child2.id)
            assert c1 is not None and c1.lease_token and c2 is not None and c2.lease_token
            int1 = await persist_interrupt(
                db,
                c1.id,
                attempt_from_run(c1),
                "cp-c1",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "call_id": "call-a1",
                            "name": "send_email",
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(c1),
                                args={},
                                tool_name="send_email",
                            ),
                        }
                    ]
                },
            )
            int2 = await persist_interrupt(
                db,
                c2.id,
                attempt_from_run(c2),
                "cp-c2",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "call_id": "call-a2",
                            "name": "post_slack",
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(c2),
                                args={},
                                tool_name="post_slack",
                            ),
                        }
                    ]
                },
            )
            child1_id, child2_id = c1.id, c2.id
            int1_id, int2_id = int1.id, int2.id

        # 1. 收件箱与规则历史均应准确暴露 child1 的待审批目标，而非根运行的 delegation 中断
        inbox_resp = await env.client.get("/api/v2/automations/inbox?filter=waiting_approval", headers=headers)
        assert inbox_resp.status_code == 200
        item = inbox_resp.json()["items"][0]
        assert item["dispatch_state"] == "waiting_approval"
        assert item["pending_interrupt_run_id"] == child1_id
        assert item["pending_interrupt_kind"] == "tool_approval"

        history_resp = await env.client.get(f"/api/v2/automations/{auto_id}/dispatches", headers=headers)
        assert history_resp.status_code == 200
        assert history_resp.json()["items"][0]["pending_interrupt_run_id"] == child1_id

        # 2. 按 call_id 批准 child1 -> 因 child2 仍待批，dispatch 维持 waiting_approval 且目标自动切到 child2
        res1 = await env.client.post(
            f"/api/v2/runs/{child1_id}/interrupts/{int1_id}/resolve",
            headers=headers,
            json={
                "kind": "tool_approval",
                "decision": "resolve",
                "decisions": [{"call_id": "call-a1", "decision": "approve"}],
                "scope": "once",
            },
        )
        assert res1.status_code == 200, res1.text

        inbox_mid = (await env.client.get("/api/v2/automations/inbox?filter=waiting_approval", headers=headers)).json()
        assert len(inbox_mid["items"]) == 1
        assert inbox_mid["items"][0]["pending_interrupt_run_id"] == child2_id

        # 2b. wait_mode="any" 场景：即使根运行提前恢复 RUNNING，只要 child2 仍待审批，dispatch 必须保持 waiting_approval
        async with env.sessions.begin() as db:
            root_obj = await db.get(AgentRun, root_run_id)
            assert root_obj is not None
            await transition_run_state(
                db,
                root_obj,
                RunState.RUNNING,
                now=shanghai_now(naive=True),
                lease_token="lease-root-any",
                lease_seconds=60,
            )
        inbox_any = (await env.client.get("/api/v2/automations/inbox?filter=waiting_approval", headers=headers)).json()
        assert len(inbox_any["items"]) == 1
        assert inbox_any["items"][0]["dispatch_state"] == "waiting_approval"
        assert inbox_any["items"][0]["pending_interrupt_run_id"] == child2_id

        # 3. 批准 child2 -> 即使 Worker 尚未 claim，dispatch 也已在同事务内立即恢复为 running
        res2 = await env.client.post(
            f"/api/v2/runs/{child2_id}/interrupts/{int2_id}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert res2.status_code == 200, res2.text

        history_after = (await env.client.get(f"/api/v2/automations/{auto_id}/dispatches", headers=headers)).json()
        assert history_after["items"][0]["dispatch_state"] == "running"
        assert history_after["items"][0]["pending_interrupt_run_id"] is None
        assert history_after["items"][0]["pending_interrupt_kind"] is None



@pytest.mark.anyio
async def test_dispatch_due_failure_savepoint_preserves_circuit_breaker_and_no_orphan_session(
    tmp_path: Path,
) -> None:
    """定时派发建 Run 抛 CustomException 时，Savepoint 回滚不留孤儿会话、不自撞 slot_key，连续失败正确熔断。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "失败熔断测试",
                "prompt": "执行汇报",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 10},
                "model_id": 1,
                "session_mode": "fresh",
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        # 软删除绑定模型，使 create_session_run 抛出 CustomException
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            model.is_deleted = 1

        settings = AppSettings(automation=AutomationSettings(max_consecutive_failures=2))
        for attempt in range(2):
            async with env.sessions.begin() as db:
                auto = await db.get(Automation, auto_id)
                assert auto is not None
                auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=30 + attempt * 10)
            assert await dispatch_due_automations(env.sessions, settings=settings) == 0

        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.consecutive_failures == 2
            assert auto.state == AutomationState.PAUSED.value
            assert auto.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value
            assert auto.next_run_at is None
            failed_count = await db.scalar(
                select(func.count(AutomationDispatch.id)).where(
                    AutomationDispatch.automation_id == auto_id,
                    AutomationDispatch.dispatch_state == AutomationDispatchState.FAILED.value,
                )
            )
            assert int(failed_count or 0) == 2
            orphan_sessions = await db.scalar(
                select(func.count(AgentSession.id)).where(AgentSession.automation_id == auto_id)
            )
            assert int(orphan_sessions or 0) == 0

        # 2. 一次性任务首派失败（即使 max_consecutive_failures=3）也立即转为 paused，避免残留 active 且 next_run_at=None 的僵尸规则
        once_future = (shanghai_now(naive=True) + timedelta(hours=1)).isoformat(timespec="seconds")
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            model.is_deleted = 0
        once_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "一次性失败暂停测试",
                "prompt": "单次执行",
                "trigger_type": "once",
                "trigger_config": {"run_at": once_future},
                "model_id": 1,
            },
        )
        assert once_resp.status_code == 201, once_resp.text
        once_id = once_resp.json()["id"]
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            model.is_deleted = 1
            once_auto = await db.get(Automation, once_id)
            assert once_auto is not None
            once_auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=10)
        assert await dispatch_due_automations(
            env.sessions,
            settings=AppSettings(automation=AutomationSettings(max_consecutive_failures=3)),
        ) == 0
        async with env.sessions() as db:
            once_auto = await db.get(Automation, once_id)
            assert once_auto is not None
            assert once_auto.state == AutomationState.PAUSED.value
            assert once_auto.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value
            assert once_auto.next_run_at is None
