# -*- coding: utf-8 -*-
"""支柱三：子代理波次硬预算、累计配额、默认 shared 工作区、队列统一容器槽位与基础设施故障熔断测试。"""

from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

from pydantic import ValidationError
from pydantic_ai import ModelRetry
import pytest
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import UserRole
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunExecutionMode,
    RunRuntimeFailureReason,
    RunState,
    RunTriggerSource,
)
from app.core.enums.tool import BuiltinCapability
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import SessionRunCreateIn
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    RunConflictError,
    create_run,
    request_cancel_by_system,
    transition_run_state,
)
from app.services.sessions import delegation as delegation_mod
from app.services.sessions.delegation import (
    INFRASTRUCTURE_FAILURE_CODES,
    SUBAGENT_SLOT_ACTIVE_STATES,
    _enqueue_background_subagent_inbox,
    _resolve_child_workspace_mode,
    build_delegation_prompt_fragment,
    evaluate_delegation_circuit_breaker,
    format_delegation_resume_result,
    get_max_parallel_subagents,
    guard_mentioned_agents_delegated,
    guard_subagent_claim_slot,
    make_cancel_subagent_tool,
    make_delegation_tool,
    make_map_subagents_tool,
    make_send_message_to_subagent_tool,
    on_delegation_run_state_changed,
    set_max_parallel_subagents,
    subagent_dispatch_blocked_predicate,
    subagent_slot_key,
)
from app.services.sessions.execution import create_session_run
from app.services.sessions.inbox import (
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_EXPIRED,
    INBOX_STATE_PENDING,
    enqueue_session_inbox_event,
)
from app.services.sessions.subagent_tools import (
    DelegateToAgentIn,
    MapSubagentsIn,
)
from app.services.tools.bindings import ToolContext
from app.services.worker.admission import (
    DatabaseRunQueue,
    claim_next_run,
    subagent_slot_container_key,
)
from tests.sessions._helpers import session_test_env
from tests.support.models import invoke_tool
from tests.support.v2 import TestUserSpec

_USERS = (
    TestUserSpec(id=1, username="wave-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="wave-owner", role=UserRole.USER),
)


def test_schema_caps_and_prompt_wave_guidance() -> None:
    # DelegateToAgentIn 封顶 16，超 16 触发 Schema 校验失败
    with pytest.raises(ValidationError):
        DelegateToAgentIn(
            tasks=[
                {"role": f"w{i}", "task": f"t{i}", "instruction": f"do {i}"}
                for i in range(17)
            ]
        )

    # MapSubagentsIn 封顶 64，且默认 readonly + enable_code_execution=False
    map_in = MapSubagentsIn(items=["a", "b"], instruction_template="analyze {item}")
    assert map_in.enable_code_execution is False
    assert map_in.workspace_mode == AgentWorkspaceMode.READONLY
    with pytest.raises(ValidationError):
        MapSubagentsIn(items=[f"i{i}" for i in range(65)], instruction_template="analyze {item}")

    # Prompt 协议包含波次门控与专职/临时双模板，不再出现“不设硬上限”诱导文案
    frag = build_delegation_prompt_fragment([], allow_ad_hoc=True, max_wave_size=4)
    assert "最多派发 4 个子任务" in frag
    assert "不设" not in frag
    assert '"agent_id": 12' in frag
    assert '"role": "chapter_writer"' in frag
    assert '"enable_code_execution": false' in frag

    # 槽位容器键在 delegation.py 与 worker/queue.py 之间 100% 字符对齐
    assert subagent_slot_key("sess-1", "sp-1", "p-1") == f"subagent_slot:{subagent_slot_container_key('sess-1', 'sp-1', 'p-1')}"
    assert subagent_slot_key(None, "sp-1", "p-1") == f"subagent_slot:{subagent_slot_container_key(None, 'sp-1', 'p-1')}"
    assert subagent_slot_key(None, None, "p-1") == f"subagent_slot:{subagent_slot_container_key(None, None, 'p-1')}"
    # 防死锁不变量：INTERRUPTED（等待子任务或人工审批）必须释放执行槽位
    assert RunState.INTERRUPTED not in SUBAGENT_SLOT_ACTIVE_STATES
    assert SUBAGENT_SLOT_ACTIVE_STATES == (RunState.RUNNING, RunState.CANCEL_REQUESTED)


def test_default_workspace_mode_personal_shared_vs_space_isolated() -> None:
    # 个人/项目会话默认安全隔离：写任务（enable_code_execution=True）默认 isolated，分析型默认 readonly，仅显式请求才 shared
    assert _resolve_child_workspace_mode(is_specialist=False, enable_code_execution=True) == AgentWorkspaceMode.ISOLATED.value
    assert _resolve_child_workspace_mode(is_specialist=False, enable_code_execution=False) == AgentWorkspaceMode.READONLY.value
    assert (
        _resolve_child_workspace_mode(is_specialist=False, requested_mode=AgentWorkspaceMode.SHARED)
        == AgentWorkspaceMode.SHARED.value
    )
    assert (
        _resolve_child_workspace_mode(is_specialist=False, requested_mode=AgentWorkspaceMode.READONLY)
        == AgentWorkspaceMode.READONLY.value
    )
    assert (
        _resolve_child_workspace_mode(is_specialist=False, requested_mode=AgentWorkspaceMode.ISOLATED)
        == AgentWorkspaceMode.ISOLATED.value
    )
    # 专职子代理：缺省名片模式默认 isolated，显式名片 shared 在非空间允许，readonly 禁止提权
    assert (
        _resolve_child_workspace_mode(is_specialist=True, card_workspace_mode=None)
        == AgentWorkspaceMode.ISOLATED.value
    )
    assert (
        _resolve_child_workspace_mode(is_specialist=True, card_workspace_mode=AgentWorkspaceMode.SHARED.value)
        == AgentWorkspaceMode.SHARED.value
    )
    assert (
        _resolve_child_workspace_mode(is_specialist=True, card_workspace_mode=AgentWorkspaceMode.ISOLATED.value)
        == AgentWorkspaceMode.ISOLATED.value
    )
    with pytest.raises(ModelRetry, match="禁止提权"):
        _resolve_child_workspace_mode(
            is_specialist=True,
            card_workspace_mode=AgentWorkspaceMode.READONLY.value,
            specialist_name="只读顾问",
            requested_mode=AgentWorkspaceMode.SHARED,
        )
    # 协作空间维持安全隔离：不允许 shared
    assert (
        _resolve_child_workspace_mode(is_specialist=False, enable_code_execution=True, is_space=True)
        == AgentWorkspaceMode.ISOLATED.value
    )
    assert (
        _resolve_child_workspace_mode(is_specialist=False, enable_code_execution=False, is_space=True)
        == AgentWorkspaceMode.READONLY.value
    )
    assert (
        _resolve_child_workspace_mode(
            is_specialist=True,
            card_workspace_mode=AgentWorkspaceMode.SHARED.value,
            is_space=True,
        )
        == AgentWorkspaceMode.ISOLATED.value
    )


def test_format_delegation_resume_result_circuit_breaker_annotations() -> None:
    # 正常完成保持原列表结构
    ok_json = format_delegation_resume_result(
        {"wait_mode": "all"},
        {"wait_mode": "all", "results": [{"run_id": "c1", "state": RunState.COMPLETED, "answer": "done"}], "pending_run_ids": []},
    )
    assert isinstance(json.loads(ok_json), list)

    # 全部基础设施失败时顶层注入 is_error=True 与 circuit_breaker_tripped=True
    fail_json = format_delegation_resume_result(
        {"wait_mode": "all"},
        {
            "wait_mode": "all",
            "results": [
                {"run_id": "c1", "state": RunState.FAILED, "failure_code": "lease_expired", "answer": ""},
                {"run_id": "c2", "state": RunState.CANCELLED, "failure_code": None, "answer": ""},
            ],
            "pending_run_ids": [],
        },
    )
    parsed = json.loads(fail_json)
    assert parsed["is_error"] is True
    assert parsed["circuit_breaker_tripped"] is True
    assert "熔断" in parsed["directive"]


@pytest.mark.anyio
async def test_wave_hard_gate_quotas_and_lightweight_map_subagents(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        headers = env.auth("wave-owner")
        sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "波次预算测试"})).json()["id"]
        main_id = (
            await env.client.post(
                f"/api/v2/sessions/{sess_id}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "写一本 16 章长篇技术书"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            main = await claim_run(db, main_id)
            assert main.lease_token is not None
            lease = main.lease_token

        ctx = ToolContext(sessions=env.sessions, run_id=main_id, owner_id=2, lease_token=lease)
        del_tool = make_delegation_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        map_tool = make_map_subagents_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)

        # 0. 动态 JSON Schema 的 maxItems 严格对齐运行时配置（避免模型按旧上限白跑一轮 ModelRetry）
        del_schema = del_tool.tool_def.parameters_json_schema
        map_schema = map_tool.tool_def.parameters_json_schema
        assert del_schema["properties"]["tasks"]["maxItems"] == 4
        assert map_schema["properties"]["items"]["maxItems"] == 24

        # 1. 一次性派发 16 个子任务被动态 Schema 上限（maxItems=4）在入口直接拦截，0 条入库
        with pytest.raises(ModelRetry, match="at most 4 items"):
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [
                        {"role": f"writer_{i}", "task": f"ch{i}", "instruction": f"write chapter {i}"}
                        for i in range(16)
                    ],
                },
            )
        async with env.sessions() as db:
            children = list((await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == main_id))).all())
            assert children == []

        # 2. 分 6 波（每波 4 个，background=True + 默认 shared）达到单主轮上限 24
        for wave in range(6):
            res_raw = await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [
                        {
                            "role": f"writer_{wave}_{i}",
                            "task": f"ch_{wave}_{i}",
                            "instruction": f"write chapter {wave}-{i}",
                            "enable_code_execution": False,
                        }
                        for i in range(4)
                    ],
                },
            )
            res = json.loads(res_raw)
            assert res["background"] is True
            assert len(res["dispatched"]) == 4
            assert all(item["workspace_mode"] == AgentWorkspaceMode.READONLY.value for item in res["dispatched"])

        # 3. 第 7 波（第 25 个子代理）命中单主轮上限 24
        with pytest.raises(ModelRetry, match="本轮主运行累计派生子代理数量已达上限"):
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [{"role": "extra", "task": "ch25", "instruction": "overflow"}],
                },
            )

        # 4. 完成 main1，创建同一人类轮次窗口内的 reactive_wakeup 主运行 2 和 3，验证会话窗口上限 48
        async with env.sessions.begin() as db:
            sess = await db.get(AgentSession, sess_id)
            assert sess is not None
            sess_thread_id = sess.thread_id
            main_row = await db.get(AgentRun, main_id)
            assert main_row is not None
            await complete_run(db, main_id, attempt_from_run(main_row), final_text="第 1 阶段完成")
            wakeup_run = await create_run(
                db,
                2,
                session_id=sess_id,
                thread_id=sess_thread_id,
                trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                model_id=1,
                input_text="唤醒推进第 2 阶段",
                request_key=f"wk-{uuid4().hex[:8]}",
                agent_system_prompt="主控系统提示",
                agent_max_output_tokens=None,
                agent_builtin_capabilities=[
                    BuiltinCapability.CODE_EXECUTION.value,
                    BuiltinCapability.SUBAGENT_DELEGATION.value,
                ],
            )
            wk_claimed = await claim_run(db, wakeup_run.id)
            assert wk_claimed.lease_token is not None
            wk_id, wk_lease = wk_claimed.id, wk_claimed.lease_token

        wk_ctx = ToolContext(sessions=env.sessions, run_id=wk_id, owner_id=2, lease_token=wk_lease)
        wk_map_tool = make_map_subagents_tool(wk_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        wk_del_tool = make_delegation_tool(wk_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)

        # map_subagents 单次超 24 条目被动态 Schema 上限（maxItems=24）在入口直接拦截
        with pytest.raises(ModelRetry, match="at most 24 items"):
            await invoke_tool(
                wk_map_tool,
                wk_ctx,
                {"items": [f"item-{i}" for i in range(25)], "instruction_template": "处理 {item}"},
            )

        # map_subagents 单次提交 16 条（无需手工翻页），默认 readonly + 剥离 CODE_EXECUTION（24 + 16 = 40 <= 48）
        with pytest.raises(Exception) as deferred_exc:
            await invoke_tool(
                wk_map_tool,
                wk_ctx,
                {"items": [f"item-{i}" for i in range(16)], "instruction_template": "处理 {item}"},
            )
        assert deferred_exc.typename == "CallDeferred"
        async with env.sessions() as db:
            map_children = list((await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == wk_id))).all())
            assert len(map_children) == 16
            assert all(c.workspace_mode == AgentWorkspaceMode.READONLY.value for c in map_children)
            assert all(BuiltinCapability.CODE_EXECUTION.value not in (c.agent_builtin_capabilities or ()) for c in map_children)

        # 模拟 map_subagents 16 个同步子代理正常完成，随后再派 2 波 4 个（24 + 16 + 8 = 48），刚好打满会话窗口 48
        async with env.sessions.begin() as db:
            for mc in (await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == wk_id))).all():
                mc_c = await claim_run(db, mc.id)
                assert mc_c.lease_token is not None
                await complete_run(db, mc.id, attempt_from_run(mc_c), final_text='{"ok": true}')
        for w in range(2):
            await invoke_tool(
                wk_del_tool,
                wk_ctx,
                {
                    "background": True,
                    "tasks": [{"role": f"w2_{w}_{i}", "task": f"t_{w}_{i}", "instruction": "go"} for i in range(4)],
                },
            )

        # 同窗口内再创建第 3 个 reactive_wakeup 试图派 1 个 -> 触发窗口上限 48（即使该新主轮自身为 0）
        async with env.sessions.begin() as db:
            wk_row = await db.get(AgentRun, wk_id)
            assert wk_row is not None
            await complete_run(db, wk_id, attempt_from_run(wk_row), final_text="第 2 阶段完成")
            wk2 = await create_run(
                db,
                2,
                session_id=sess_id,
                thread_id=sess_thread_id,
                trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                model_id=1,
                input_text="再次唤醒",
                request_key=f"wk2-{uuid4().hex[:8]}",
                agent_system_prompt="主控系统提示",
                agent_max_output_tokens=None,
                agent_builtin_capabilities=[BuiltinCapability.SUBAGENT_DELEGATION.value],
            )
            wk2_c = await claim_run(db, wk2.id)
            assert wk2_c.lease_token is not None
            wk2_id, wk2_lease = wk2_c.id, wk2_c.lease_token
        wk2_ctx = ToolContext(sessions=env.sessions, run_id=wk2_id, owner_id=2, lease_token=wk2_lease)
        wk2_del_tool = make_delegation_tool(wk2_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        with pytest.raises(ModelRetry, match="同会话累计派生子代理数量已达上限"):
            await invoke_tool(
                wk2_del_tool,
                wk2_ctx,
                {"background": True, "tasks": [{"role": "over", "task": "over", "instruction": "over"}]},
            )

        # 5. 发起新的人类轮次（trigger_source="user"）后，会话窗口配额自动重置
        async with env.sessions.begin() as db:
            wk2_row = await db.get(AgentRun, wk2_id)
            assert wk2_row is not None
            await complete_run(db, wk2_id, attempt_from_run(wk2_row), final_text="窗口已满汇报")
        new_user_id = (
            await env.client.post(
                f"/api/v2/sessions/{sess_id}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "开始新一轮写作"},
            )
        ).json()["id"]
        async with env.sessions.begin() as db:
            nu = await claim_run(db, new_user_id)
            assert nu.lease_token is not None
            nu_lease = nu.lease_token
        nu_ctx = ToolContext(sessions=env.sessions, run_id=new_user_id, owner_id=2, lease_token=nu_lease)
        nu_del_tool = make_delegation_tool(nu_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        nu_res = json.loads(
            await invoke_tool(
                nu_del_tool,
                nu_ctx,
                {"background": True, "tasks": [{"role": "fresh", "task": "fresh", "instruction": "fresh"}]},
            )
        )
        assert len(nu_res["dispatched"]) == 1
        del map_tool


@pytest.mark.anyio
async def test_per_wave_tier_model_cache_reduces_catalog_queries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        headers = env.auth("wave-owner")
        sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "波次缓存测试"})).json()["id"]
        main_id = (
            await env.client.post(
                f"/api/v2/sessions/{sess_id}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "并发快模型"},
            )
        ).json()["id"]
        async with env.sessions.begin() as db:
            main = await claim_run(db, main_id)
            assert main.lease_token is not None
            lease = main.lease_token

        resolve_spy = AsyncMock(wraps=delegation_mod.resolve_default_model)
        list_spy = AsyncMock(wraps=delegation_mod.list_eligible_text_models)
        monkeypatch.setattr(delegation_mod, "resolve_default_model", resolve_spy)
        monkeypatch.setattr(delegation_mod, "list_eligible_text_models", list_spy)

        ctx = ToolContext(sessions=env.sessions, run_id=main_id, owner_id=2, lease_token=lease)
        del_tool = make_delegation_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        await invoke_tool(
            del_tool,
            ctx,
            {
                "background": True,
                "tasks": [
                    {"role": f"fast_{i}", "task": f"t{i}", "instruction": f"do {i}", "model_tier": "fast"}
                    for i in range(4)
                ],
            },
        )
        # 4 个同档子代理在单波次内只查 1 次模型目录
        assert resolve_spy.await_count == 1
        assert list_spy.await_count <= 1


@pytest.mark.anyio
async def test_unified_container_slot_and_interrupted_accounting(tmp_path: Path) -> None:
    prev_limit = get_max_parallel_subagents()
    set_max_parallel_subagents(2)
    try:
        async with session_test_env(tmp_path, _USERS) as env:
            headers = env.auth("wave-owner")
            sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "统一槽位测试"})).json()["id"]
            async with env.sessions.begin() as db:
                sess = await db.get(AgentSession, sess_id)
                assert sess is not None
                # 同一会话下两个不同父运行（模拟跨轮次存量后台子代理）
                p1 = await create_run(
                    db,
                    2,
                    session_id=sess_id,
                    thread_id=sess.thread_id,
                    model_id=1,
                    input_text="p1",
                    request_key="p1",
                    agent_system_prompt="sys",
                    agent_max_output_tokens=None,
                )
                p1_c = await claim_run(db, p1.id)
                assert p1_c.lease_token is not None
                await complete_run(db, p1.id, attempt_from_run(p1_c), final_text="p1 done")
                p2 = await create_run(
                    db,
                    2,
                    session_id=sess_id,
                    thread_id=sess.thread_id,
                    model_id=1,
                    input_text="p2",
                    request_key="p2",
                    agent_system_prompt="sys",
                    agent_max_output_tokens=None,
                )
                p2_c = await claim_run(db, p2.id)
                assert p2_c.lease_token is not None
                await complete_run(db, p2.id, attempt_from_run(p2_c), final_text="p2 done")

                # p1 有 1 个 RUNNING + 1 个 INTERRUPTED（待人工审批）：INTERRUPTED 释放执行槽，仅占 1/2 槽位，避免饥饿死锁
                c1 = await create_run(db, 2, session_id=sess_id, parent_run_id=p1.id, model_id=1, input_text="c1", request_key="c1")
                await claim_run(db, c1.id)
                c2 = await create_run(db, 2, session_id=sess_id, parent_run_id=p1.id, model_id=1, input_text="c2", request_key="c2")
                c2_c = await claim_run(db, c2.id)
                assert c2_c.lease_token is not None
                await persist_interrupt(
                    db,
                    c2.id,
                    attempt_from_run(c2_c),
                    "ckpt-c2",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"call_id": "tc-c2", "name": "execute_python"}]},
                )

                # p2 新排队 2 个子代理：由于 c2 已进入 INTERRUPTED 释放槽位，c3 必须可立即认领占满第 2 槽，而 c4 应被阻塞
                c3 = await create_run(db, 2, session_id=sess_id, parent_run_id=p2.id, model_id=1, input_text="c3", request_key="c3")
                c4 = await create_run(db, 2, session_id=sess_id, parent_run_id=p2.id, model_id=1, input_text="c4", request_key="c4")
                c2_id, c3_id, c4_id = c2.id, c3.id, c4.id

            queue = DatabaseRunQueue(env.sessions, max_parallel_subagents=2)
            # 第 1 批应认领 c3（1 RUNNING + 1 INTERRUPTED -> 1 空槽 -> c3 补位），绝不因 c2 挂起而死锁
            claimed_batch = await queue.claim_batch(4, include_approved=False, worker_id="worker-test-1")
            assert [(item.run.id, item.resumed) for item in claimed_batch] == [(c3_id, False)]
            claimed_c3 = claimed_batch[0].run
            assert claimed_c3.worker_id == "worker-test-1"
            assert claimed_c3.lease_expires_at is None
            assert claimed_c3.lease_epoch >= 1
            assert claimed_c3.lease_token is not None and claimed_c3.lease_token.startswith(f"{claimed_c3.lease_epoch}:")

            # 此时已有 2 个 RUNNING（c1 + c3），c4 必须被统一槽位守卫与调度过滤器拦截
            async with env.sessions.begin() as db:
                c4_row = await db.get(AgentRun, c4_id)
                assert c4_row is not None
                with pytest.raises(RunConflictError, match="执行槽位已满"):
                    await guard_subagent_claim_slot(db, c4_row)
                blocked_ids = set(
                    (await db.scalars(select(AgentRun.id).where(AgentRun.id == c4_id, subagent_dispatch_blocked_predicate()))).all()
                )
                assert c4_id in blocked_ids

                # 批准 c2 的中断，但在 c1 + c3 均 RUNNING（满 2 槽）时，c2/c4 均须等待空槽
                intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == c2_id))
                assert intr is not None
                intr.state = InterruptState.RESOLVED
                intr.resolved_at = shanghai_now(naive=True)

            assert await claim_next_run(env.sessions, include_approved=True, max_parallel_subagents=2, worker_id="w1") is None

            # 完成 c3 释放 1 槽后，已批准的 c2 立即恢复认领
            async with env.sessions.begin() as db:
                await complete_run(db, c3_id, attempt_from_run(claimed_c3), final_text="c3 done")

            resumed_batch = await queue.claim_batch(4, include_approved=True, worker_id="worker-test-1")
            assert [(item.run.id, item.resumed) for item in resumed_batch] == [(c2_id, True)]
            assert await claim_next_run(env.sessions, include_approved=True, max_parallel_subagents=2, worker_id="w1") is None
    finally:
        set_max_parallel_subagents(prev_limit)


@pytest.mark.anyio
async def test_circuit_breaker_infra_failure_parent_prune_and_tombstone(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        headers = env.auth("wave-owner")
        sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "熔断器测试"})).json()["id"]
        main_id = (
            await env.client.post(
                f"/api/v2/sessions/{sess_id}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "测试熔断"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            main = await claim_run(db, main_id)
            assert main.lease_token is not None
            lease = main.lease_token
            main.mentioned_agent_ids = [999]
            await db.flush()

        ctx = ToolContext(sessions=env.sessions, run_id=main_id, owner_id=2, lease_token=lease)
        del_tool = make_delegation_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        cancel_tool = make_cancel_subagent_tool(ctx)
        map_tool = make_map_subagents_tool(ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        send_tool = make_send_message_to_subagent_tool(ctx)

        # 1. 派发 3 个后台 shared 子代理：
        #    - 第 1 个用 cancel_subagent（parent_tool）裁剪 -> 不触发熔断；
        #    - 第 2 个由用户单独手动取消（未写 session.cancelled_at 墓碑）-> 也不触发整轮全局熔断，但在交付条目上标注 user_cancelled + 禁原样重试提示！
        d1 = json.loads(
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [
                        {"role": "r1", "task": "t1", "instruction": "i1"},
                        {"role": "r1_user_cancel", "task": "t1_uc", "instruction": "i1_uc"},
                        {"role": "r2", "task": "t2", "instruction": "i2"},
                    ],
                },
            )
        )
        c1_id = d1["dispatched"][0]["run_id"]
        c_uc_id = d1["dispatched"][1]["run_id"]
        c2_id = d1["dispatched"][2]["run_id"]
        cancel_res = json.loads(await invoke_tool(cancel_tool, ctx, {"run_id": c1_id}))
        assert cancel_res["cancelled"] is True

        # 用户单独手动取消 c_uc_id（不触发会话墓碑）
        async with env.sessions.begin() as db:
            uc_cancelled = await request_cancel_by_system(db, c_uc_id)
            assert uc_cancelled.state == RunState.CANCELLED

        # 第 3 个子代理正常完成后，熔断器仍保持关闭，且 _build_child_deliveries 对 c_uc_id 标注 user_cancelled=True
        async with env.sessions.begin() as db:
            c2_claimed = await claim_run(db, c2_id)
            assert c2_claimed.lease_token is not None
            await complete_run(db, c2_id, attempt_from_run(c2_claimed), final_text="ok")
            main_row = await db.get(AgentRun, main_id)
            assert main_row is not None
            assert await evaluate_delegation_circuit_breaker(db, main_row) is None
            c1_row = await db.get(AgentRun, c1_id)
            c_uc_row = await db.get(AgentRun, c_uc_id)
            assert c1_row is not None and c_uc_row is not None
            from app.services.sessions.delegation import _build_child_deliveries

            deliveries = await _build_child_deliveries(db, [c1_id, c_uc_id], {c1_id: c1_row, c_uc_id: c_uc_row})
            by_deliv = {item["run_id"]: item for item in deliveries}
            assert "user_cancelled" not in by_deliv[c1_id]
            assert by_deliv[c_uc_id]["user_cancelled"] is True
            assert "切勿原样重试" in by_deliv[c_uc_id]["hint"]

        followup_res = json.loads(
            await invoke_tool(
                send_tool,
                ctx,
                {"run_id": c2_id, "message": "继续深入", "background": True},
            )
        )
        assert followup_res["background"] is True
        assert followup_res["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
        followup_id = followup_res["run_id"]

        # 2. 单波次 1/2 基础设施失败 + 1/2 正常完成时不触发熔断；累计 >=2 或整波 100% 基础设施失败触发熔断
        d2 = json.loads(
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [
                        {"role": "f1", "task": "tf1", "instruction": "if1"},
                        {"role": "f2", "task": "tf2", "instruction": "if2"},
                    ],
                },
            )
        )
        f1_id, f2_id = d2["dispatched"][0]["run_id"], d2["dispatched"][1]["run_id"]
        assert "lease_expired" in INFRASTRUCTURE_FAILURE_CODES
        assert RunRuntimeFailureReason.WORKER_RESTARTED.value in INFRASTRUCTURE_FAILURE_CODES
        async with env.sessions.begin() as db:
            r1 = await claim_run(db, f1_id)
            assert r1.lease_token is not None
            await transition_run_state(
                db,
                r1,
                RunState.FAILED,
                now=shanghai_now(naive=True),
                attempt=attempt_from_run(r1),
                require_lease=True,
                failure_code="lease_expired",
            )
            r2 = await claim_run(db, f2_id)
            assert r2.lease_token is not None
            await complete_run(db, f2_id, attempt_from_run(r2), final_text="partial ok")
            main_row = await db.get(AgentRun, main_id)
            assert main_row is not None
            assert await evaluate_delegation_circuit_breaker(db, main_row) is None

        # 下一波次 1/1 基础设施失败 -> 累计 2 次且最新波次 100% 基础设施失败，立即触发熔断
        d3 = json.loads(
            await invoke_tool(
                del_tool,
                ctx,
                {
                    "background": True,
                    "tasks": [{"role": "f3", "task": "tf3", "instruction": "if3"}],
                },
            )
        )
        f3_id = d3["dispatched"][0]["run_id"]
        async with env.sessions.begin() as db:
            r3 = await claim_run(db, f3_id)
            assert r3.lease_token is not None
            await transition_run_state(
                db,
                r3,
                RunState.FAILED,
                now=shanghai_now(naive=True),
                attempt=attempt_from_run(r3),
                require_lease=True,
                failure_code=RunRuntimeFailureReason.WORKER_RESTARTED.value,
            )

        # 三类委派入口均被熔断拦截，返回结构化 JSON 且不创建任何新子代理
        for tool_obj, args in (
            (del_tool, {"background": True, "tasks": [{"role": "retry", "task": "retry", "instruction": "retry"}]}),
            (map_tool, {"items": ["a"], "instruction_template": "do {item}"}),
            (send_tool, {"run_id": followup_id, "message": "retry", "background": True}),
        ):
            blocked = json.loads(await invoke_tool(tool_obj, ctx, args))
            assert blocked["ok"] is False
            assert blocked["is_error"] is True
            assert blocked["circuit_open"] is True
            assert "熔断" in blocked["directive"]

        # 熔断开启时，guard_mentioned_agents_delegated 放行主运行结束，不阻拦汇报
        async with env.sessions() as db:
            main_row = await db.get(AgentRun, main_id)
            assert main_row is not None
            assert await guard_mentioned_agents_delegated(db, main_row) is None


@pytest.mark.anyio
async def test_parent_cancelled_cascades_background_and_silences_inbox(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        headers = env.auth("wave-owner")
        sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "级联取消与收件箱静默"})).json()["id"]
        now = shanghai_now(naive=True)

        async with env.sessions.begin() as db:
            sess = await db.get(AgentSession, sess_id)
            assert sess is not None
            parent = await create_run(
                db,
                2,
                session_id=sess_id,
                thread_id=sess.thread_id,
                model_id=1,
                input_text="主任务",
                request_key="p-cancel",
                agent_system_prompt="sys",
                agent_max_output_tokens=None,
            )
            bg_child = await create_run(
                db,
                2,
                session_id=sess_id,
                parent_run_id=parent.id,
                model_id=1,
                input_text="后台子代理",
                request_key="bg-c1",
                execution_mode=RunExecutionMode.BACKGROUND.value,
                workspace_mode=AgentWorkspaceMode.SHARED.value,
            )
            # 先写一条待消费的收件箱事件
            await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=sess.owner_id,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id="prev-child",
                payload={"state": RunState.COMPLETED},
                now=now,
            )
            parent_id, bg_child_id = parent.id, bg_child.id

        # 1. 父运行进入 CANCELLED -> on_delegation_run_state_changed 级联取消后台子代理并作废待消费收件箱
        async with env.sessions.begin() as db:
            p_row = await db.get(AgentRun, parent_id)
            assert p_row is not None
            p_cancelled = await request_cancel_by_system(db, p_row.id)
            assert p_cancelled.state == RunState.CANCELLED
            await on_delegation_run_state_changed(db, p_cancelled, RunState.CANCELLED, now)

        async with env.sessions() as db:
            bg_now = await db.get(AgentRun, bg_child_id)
            assert bg_now is not None
            assert bg_now.state == RunState.CANCELLED
            inbox_rows = list((await db.scalars(select(SessionInboxEvent).where(SessionInboxEvent.session_id == sess_id))).all())
            assert len(inbox_rows) == 1
            assert inbox_rows[0].state == INBOX_STATE_EXPIRED

        # 2. CANCELLED 终态子代理禁止写入收件箱
        async with env.sessions.begin() as db:
            bg_now = await db.get(AgentRun, bg_child_id)
            assert bg_now is not None
            await _enqueue_background_subagent_inbox(
                db,
                bg_now,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                now=now,
            )
        async with env.sessions() as db:
            pending_cnt = len(
                list(
                    (
                        await db.scalars(
                            select(SessionInboxEvent).where(
                                SessionInboxEvent.session_id == sess_id,
                                SessionInboxEvent.state == INBOX_STATE_PENDING,
                            )
                        )
                    ).all()
                )
            )
            assert pending_cnt == 0

        # 3. 主运行处于 INTERRUPTED(delegation) 时，用户发送新消息统一按 FIFO 排队（不再静默拆后台）
        async with env.sessions.begin() as db:
            sess = await db.get(AgentSession, sess_id)
            assert sess is not None
            m_wait = await create_run(
                db,
                2,
                session_id=sess_id,
                thread_id=sess.thread_id,
                model_id=1,
                input_text="等待共享子代理",
                request_key="m-wait",
                agent_system_prompt="sys",
                agent_max_output_tokens=None,
            )
            m_wait_c = await claim_run(db, m_wait.id)
            assert m_wait_c.lease_token is not None
            shared_c = await create_run(
                db,
                2,
                session_id=sess_id,
                parent_run_id=m_wait.id,
                model_id=1,
                input_text="共享子代理",
                request_key="shared-detach-c",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                execution_mode=RunExecutionMode.SYNC.value,
            )
            await persist_interrupt(
                db,
                m_wait.id,
                attempt_from_run(m_wait_c),
                "ckpt-detach",
                InterruptKind.DELEGATION,
                {"child_run_ids": [shared_c.id], "wait_mode": "all"},
            )
            actor_row = await db.get(Admin, 2)
            assert actor_row is not None
            queued_followup = await create_session_run(
                sess_id,
                SessionRunCreateIn(input_text="排队追问", request_key="queued-after-deleg-intr"),
                actor_row,
                db,
                commit=False,
            )
            assert queued_followup.state == RunState.QUEUED
            assert queued_followup.active_thread_id is None
            m_wait_after = await db.get(AgentRun, m_wait.id)
            assert m_wait_after is not None and m_wait_after.state == RunState.INTERRUPTED
            sc_after = await db.get(AgentRun, shared_c.id)
            assert sc_after is not None
            assert sc_after.execution_mode == RunExecutionMode.SYNC.value

            # 4. 会话取消墓碑（cancel_epoch 递增 + cancelled_at）同时触发熔断器与静默旧世代后台子代理收件箱入队
            sess.cancel_epoch = int(sess.cancel_epoch or 0) + 1
            setattr(sess, "cancelled_at", now + timedelta(seconds=5))
            assert await evaluate_delegation_circuit_breaker(db, m_wait) is not None
            sc_after.state = RunState.COMPLETED
            sc_after.create_time = now
            await _enqueue_background_subagent_inbox(
                db,
                sc_after,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                now=now + timedelta(seconds=6),
            )
            still_pending = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == sess_id,
                            SessionInboxEvent.state == INBOX_STATE_PENDING,
                        )
                    )
                ).all()
            )
            assert still_pending == []
