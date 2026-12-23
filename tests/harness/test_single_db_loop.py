# -*- coding: utf-8 -*-
"""单库事务 RunStepSnapshot、步骤分叉、原生 AskUser 挂起恢复、审批拒绝阻断 held_call_ids 与原生 ToolSearch 测试。"""

from pathlib import Path
from typing import Any, cast

from pydantic import BaseModel
from pydantic_ai import ToolApproved, ToolDenied
from pydantic_ai.usage import RequestUsage
from pydantic_ai_harness import AskUser
from pydantic_ai_harness.ask_user import TOOL_NAME as ASK_USER_TOOL_NAME
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolAuthOutcome, ToolAuthReason, ToolEffect
from app.core.security import ExecutionPrincipal, PrincipalResourceScope
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession
from app.services.runtime.steps import HarnessState, RuntimeRunConfig
from app.services.runtime.execution import execute_text_run
from app.services.runtime.steps import (
    HarnessDeps,
    _build_deferred_tool_results,
    fork_checkpoint_state,
    load_latest_thread_snapshot,
    load_snapshot_messages,
    load_step_snapshot,
)
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.lifecycle import AttemptRef, create_run
from app.services.tools.bindings import finalize_resolved_toolset
from app.services.auth.authorization import ToolAuthorizationDecision, ToolDefinition
from app.services.tools.bindings import build_tool_spec, make_native_tool
from tests.support.models import (
    ScriptedChatModel,
    TestModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    extract_tool_returns,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine


async def _make_sessions(tmp_path: Path, name: str):
    engine = create_test_sqlite_engine(tmp_path / name)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="loop-user", password="unused", role=UserRole.USER))
    return engine, sessions


@pytest.mark.anyio
async def test_single_db_snapshot_atomic_persistence_and_step_fork(tmp_path: Path) -> None:
    """验证单库 RunStepSnapshot 逐步落盘、step 级 fork_checkpoint_state 与分叉线程续跑。"""
    engine, sessions = await _make_sessions(tmp_path, "single-db-fork.db")
    try:

        async def lookup_fact() -> str:
            return "FACT_42"

        tool = make_test_tool("lookup_fact", lookup_fact)

        async def resolve_tools(_db, _run):
            return resolved_toolset([tool])

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="请查询核心指标")

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"name": "lookup_fact", "args": {}, "id": "call-fact-1"}]),
                ai_text("核心指标为 FACT_42（原始主线回答）。"),
            ]
        )
        finished = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools)
        assert finished.state == RunState.COMPLETED, finished.failure_code
        assert finished.checkpoint_id is not None

        async with sessions() as db:
            snaps = list(
                (
                    await db.scalars(
                        select(RunStepSnapshot)
                        .where(RunStepSnapshot.thread_id == run.thread_id)
                        .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.id.asc())
                    )
                ).all()
            )
            node_names = [snap.node_name for snap in snaps]
            assert "model" in node_names
            assert "action" in node_names
            assert node_names[-1] == "completed"
            action_snap = next(snap for snap in snaps if snap.node_name == "action")
            latest_snap = await load_latest_thread_snapshot(db, run.thread_id)
            assert latest_snap is not None and latest_snap.id == finished.checkpoint_id

        async with sessions.begin() as db:
            for seq, checkpoint, title in [(1, action_snap, "分叉时任务"), (2, latest_snap, "后续主线任务")]:
                db.add(
                    AgentRunEvent(
                        run_id=run.id,
                        sequence=1000 + seq,
                        event_type=RunEventType.TASK_LIST_UPDATED,
                        state=RunState.RUNNING,
                        create_time=checkpoint.create_time,
                        details={"task_id": "task-fork", "revision": seq, "items": [{"id": "1", "title": title, "status": "pending"}]},
                    )
                )
            await db.flush()
            forked_cp_id, forked_msgs = await fork_checkpoint_state(
                db,
                source_thread_id=run.thread_id,
                source_checkpoint_id=action_snap.id,
                new_thread_id="forked-step-thread",
                owner_id=1,
                allow_intermediate=True,
            )
        assert forked_cp_id
        forked_text = extract_all_text(forked_msgs)
        assert "FACT_42" in forked_text and "原始主线回答" not in forked_text

        async with sessions.begin() as db:
            db.add(AgentSession(id="s-fork", owner_id=1, thread_id="forked-step-thread", title="forked"))
            followup = await create_run(
                db,
                1,
                session_id="s-fork",
                thread_id="forked-step-thread",
                input_text="基于 FACT_42 给出替代建议",
                agent_system_prompt="",
                agent_max_output_tokens=None,
            )

        followup_model = ScriptedChatModel(responses=[ai_text("分叉线替代建议已完成。")])
        resumed = await execute_text_run(sessions, followup.id, followup_model, resolve_tools=resolve_tools)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        assert resumed.task_list and resumed.task_list["items"][0]["title"] == "分叉时任务"
        seen_text = extract_all_text(followup_model.seen_messages[0])
        assert "FACT_42" in seen_text and "原始主线回答" not in seen_text
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_native_ask_user_deferred_zero_replay_resume(tmp_path: Path) -> None:
    """验证原生 pydantic_ai_harness.AskUser(answerer=None) 的 ask_user_question 单库挂起与零重放恢复。"""
    engine, sessions = await _make_sessions(tmp_path, "deferred-ask-user.db")
    try:
        ask_spec = build_tool_spec(
            ToolDefinition(
                name=ASK_USER_TOOL_NAME,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                exclusive_scope="turn",
                uses_execution_slot=False,
                action_domain=ToolActionDomain.CONTROL_PLANE,
            ),
            factory=None,
            enabled=lambda _run: True,
            require_active_on_resolve=False,
        )

        async def resolve_tools(_db, active_run: AgentRun):
            finalized = finalize_resolved_toolset(
                tools=[],
                interrupt_on={},
                settings=AppSettings(),
                tool_specs={ASK_USER_TOOL_NAME: ask_spec},
                capabilities=(AskUser(answerer=None),),
            )
            assert not isinstance(finalized, str)
            return finalized

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="帮我选定部署架构")

        pause_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "name": ASK_USER_TOOL_NAME,
                            "args": {
                                "questions": [
                                    {
                                        "header": "部署方案",
                                        "question": "请选择优先方案",
                                        "options": [
                                            {"label": "方案 A", "description": "高可用优先"},
                                            {"label": "方案 B", "description": "低延迟优先"},
                                        ],
                                        "multi_select": False,
                                    }
                                ]
                            },
                            "id": "call-ask-1",
                        }
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run.id, pause_model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code

        async with sessions() as db:
            snap = await load_step_snapshot(db, paused.checkpoint_id or "")
            assert snap is not None and snap.pending_interrupt_json is not None
            assert snap.pending_interrupt_json["kind"] == InterruptKind.USER_QUESTION.value
            interrupt = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id))
            assert interrupt is not None
            assert interrupt.state == InterruptState.PENDING
            assert interrupt.checkpoint_id == snap.id
            assert interrupt.payload is not None and interrupt.payload["question"]["question"] == "请选择优先方案"

        async with sessions.begin() as db:
            resolved = await resolve_interrupt(
                db,
                run.id,
                1,
                InterruptDecision.ANSWER.value,
                answer={"selected": ["方案 B"], "custom_text": "优先低延迟"},
            )
            assert resolved.state == InterruptState.RESOLVED

        resume_model = ScriptedChatModel(responses=[ai_text("已按方案 B（优先低延迟）完成部署规划。")])
        resumed = await execute_text_run(sessions, run.id, resume_model, resolve_tools=resolve_tools, resume=True)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code

        tool_returns = extract_tool_returns(resume_model.seen_messages[0])
        matched = [part for part in tool_returns if part.tool_call_id == "call-ask-1"]
        assert len(matched) == 1
        assert matched[0].content == {"部署方案": ["方案 B"]}
        assert "优先低延迟" in extract_all_text(resume_model.seen_messages[0])

        async with sessions() as db:
            final_snap = await load_latest_thread_snapshot(db, run.thread_id)
            assert final_snap is not None
            assert final_snap.node_name == "completed"
            assert final_snap.pending_interrupt_json is None
    finally:
        await engine.dispose()


class _ControlArgs(BaseModel):
    note: str


class _RiskyArgs(BaseModel):
    target: str


@pytest.mark.anyio
async def test_tool_approval_mixed_control_and_action_zero_replay_resume(tmp_path: Path) -> None:
    """单轮混合控制面 + 审批动作 + 同拍非审批动作：批准后控制面零重放，动作与 held_call_ids 均执行一次。"""
    engine, sessions = await _make_sessions(tmp_path, "mixed-control-approval.db")
    try:
        control_calls: list[str] = []
        risky_calls: list[str] = []
        sibling_calls: list[str] = []

        async def run_control(_ctx, args: dict[str, Any]) -> str:
            parsed = _ControlArgs.model_validate(args)
            control_calls.append(parsed.note)
            return f"CONTROL_OK:{parsed.note}"

        async def run_risky(_ctx, args: dict[str, Any]) -> str:
            parsed = _RiskyArgs.model_validate(args)
            risky_calls.append(parsed.target)
            return f"DEPLOYED:{parsed.target}"

        async def run_sibling(target: str) -> str:
            sibling_calls.append(target)
            return f"READ_CHECK:{target}"

        control_spec = build_tool_spec(
            ToolDefinition(
                name="record_control_plan",
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                control_plane=True,
                action_domain=ToolActionDomain.CONTROL_PLANE,
            ),
            factory=lambda ctx: make_native_tool(
                name="record_control_plan",
                description="记录控制面计划",
                handler=run_control,
                args_model=_ControlArgs,
                sequential=True,
                base_context=ctx,
            ),
            enabled=lambda _run: True,
        )
        risky_spec = build_tool_spec(
            ToolDefinition(
                name="deploy_release",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=True,
            ),
            factory=lambda ctx: make_native_tool(
                name="deploy_release",
                description="执行高风险发布",
                handler=run_risky,
                args_model=_RiskyArgs,
                base_context=ctx,
            ),
            enabled=lambda _run: True,
            decision=ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                reason=ToolAuthReason.APPROVAL_REQUIRED,
                source="test",
            ),
        )
        sibling_tool = make_test_tool("check_release_health", run_sibling, args_model=_RiskyArgs)

        async def resolve_tools(_db, _run: AgentRun):
            assert control_spec.factory is not None and risky_spec.factory is not None
            c_tool = control_spec.factory(cast(Any, None))
            r_tool = risky_spec.factory(cast(Any, None))
            return resolved_toolset(
                [c_tool, r_tool, sibling_tool],
                tool_specs={"record_control_plan": control_spec, "deploy_release": risky_spec},
                interrupt_on={"deploy_release": True},
            )

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="记录计划并发布到 prod")

        pause_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {"name": "record_control_plan", "args": {"note": "phase-1"}, "id": "call-ctrl-1"},
                        {"name": "deploy_release", "args": {"target": "prod"}, "id": "call-risky-1"},
                        {"name": "check_release_health", "args": {"target": "prod"}, "id": "call-sib-1"},
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run.id, pause_model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        assert control_calls == ["phase-1"] and risky_calls == [] and sibling_calls == []

        async with sessions() as db:
            snap = await load_step_snapshot(db, paused.checkpoint_id or "")
            assert snap is not None and snap.pending_interrupt_json is not None
            assert snap.pending_interrupt_json["kind"] == InterruptKind.TOOL_APPROVAL.value
            assert snap.pending_interrupt_json["held_call_ids"] == ["call-sib-1"]
            saved_messages = await load_snapshot_messages(db, snap)
            assert any(part.tool_call_id == "call-ctrl-1" for part in extract_tool_returns(saved_messages))

        async with sessions.begin() as db:
            resolved = await resolve_interrupt(db, run.id, 1, InterruptDecision.APPROVE.value)
            assert resolved.state == InterruptState.RESOLVED

        resume_model = ScriptedChatModel(responses=[ai_text("已记录 phase-1 并完成 prod 发布。")])
        resumed = await execute_text_run(sessions, run.id, resume_model, resolve_tools=resolve_tools, resume=True)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        assert control_calls == ["phase-1"] and risky_calls == ["prod"] and sibling_calls == ["prod"]

        returns = {part.tool_call_id: str(part.content) for part in extract_tool_returns(resume_model.seen_messages[0])}
        assert returns["call-ctrl-1"] == "CONTROL_OK:phase-1"
        assert returns["call-risky-1"] == "DEPLOYED:prod"
        assert returns["call-sib-1"] == "READ_CHECK:prod"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_approval_reject_or_stop_blocks_held_call_ids_with_tool_denied(tmp_path: Path) -> None:
    """审计 P0 #1：审批决定含 reject/stop 时，同拍挂起的 held_call_ids 一律返回 ToolDenied，绝不偷跑执行。"""
    engine, sessions = await _make_sessions(tmp_path, "approval-reject-held.db")
    try:
        # 1) 单元测试 _build_deferred_tool_results 对 approve / reject / stop / per-call reject 的映射
        dummy_deps = HarnessDeps(
            run_config=RuntimeRunConfig(run_id="r1", owner_id=1, thread_id="t1", model_id=1, tool_names=()),
            sessions=sessions,
            attempt=AttemptRef(tenant_id=1, run_id="r1", worker_id=None, epoch=1, token="lease"),
            resolved_toolset=resolved_toolset([]),
            session_allowed_names=frozenset(),
            state=HarnessState(),
            settings=AppSettings(),
            tool_timeout_seconds=30,
            principal=ExecutionPrincipal(
                tenant_id=1,
                initiator_user_id=1,
                effective_principal_id=1,
                run_owner_id=1,
                delegated_agent_id=None,
                delegation_chain=("user:1",),
                trigger_source="user",
                resource_scope=PrincipalResourceScope(scope_kind="personal"),
            ),
        )
        from app.services.auth.approvals import build_action_binding_payload

        pending = {"kind": InterruptKind.TOOL_APPROVAL.value, "held_call_ids": ["call-held-1"]}
        assert dummy_deps.principal is not None
        risky_binding = build_action_binding_payload(None, principal=dummy_deps.principal, args={}, tool_name="deploy_release")
        payload = {"actions": [{"name": "deploy_release", "call_id": "call-risky-1", "binding": risky_binding}]}

        for decision, raw_decisions, expect_denied in (
            ("approve", ["approve"], False),
            ("reject", ["reject"], True),
            ("stop", ["stop"], True),
            ("resolve", ["reject"], True),
        ):
            intr = RunInterrupt(
                id="i-1",
                run_id="r1",
                owner_id=1,
                checkpoint_id="cp-1",
                kind=InterruptKind.TOOL_APPROVAL,
                state=InterruptState.RESOLVED,
                payload=payload,
                resolution={"decision": decision, "decisions": raw_decisions},
            )
            deferred = await _build_deferred_tool_results(intr, pending, dummy_deps)
            assert deferred is not None
            if expect_denied:
                assert isinstance(deferred.approvals["call-held-1"], ToolDenied)
            else:
                assert isinstance(deferred.approvals["call-held-1"], ToolApproved)

        # 2) 端到端恢复验证：resolve 拒绝 deploy_release 时，同拍 held 的 check_release_health 也不执行
        risky_calls: list[str] = []
        sibling_calls: list[str] = []

        async def run_risky(target: str) -> str:
            risky_calls.append(target)
            return f"DEPLOYED:{target}"

        async def run_sibling(target: str) -> str:
            sibling_calls.append(target)
            return f"CHECKED:{target}"

        risky_tool = make_test_tool(
            "deploy_release",
            run_risky,
            args_model=_RiskyArgs,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )
        sibling_tool = make_test_tool("check_release_health", run_sibling, args_model=_RiskyArgs)

        async def resolve_tools(_db, _run: AgentRun):
            return resolved_toolset([risky_tool, sibling_tool], interrupt_on={"deploy_release": True})

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="发布并检查 prod")

        pause_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {"name": "deploy_release", "args": {"target": "prod"}, "id": "call-risky-1"},
                        {"name": "check_release_health", "args": {"target": "prod"}, "id": "call-sib-1"},
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run.id, pause_model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED

        async with sessions.begin() as db:
            resolved = await resolve_interrupt(
                db,
                run.id,
                1,
                InterruptDecision.RESOLVE.value,
                decisions=[{"call_id": "call-risky-1", "decision": "reject"}],
            )
            assert resolved.state == InterruptState.RESOLVED

        resume_model = ScriptedChatModel(responses=[ai_text("用户已拒绝发布，已中止相关操作。")])
        resumed = await execute_text_run(sessions, run.id, resume_model, resolve_tools=resolve_tools, resume=True)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        assert risky_calls == []
        assert sibling_calls == []

        returns = {part.tool_call_id: part for part in extract_tool_returns(resume_model.seen_messages[0])}
        assert returns["call-risky-1"].outcome == "denied"
        assert returns["call-sib-1"].outcome == "denied"
        assert "拒绝" in str(returns["call-sib-1"].content)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_native_tool_search_cjk_discovery_usage_counters_and_test_model_smoke(tmp_path: Path) -> None:
    """验证原生 ToolSearch(search_tools) CJK 按需发现、只读用量计数落库及 TestModel 冒烟执行。"""
    engine, sessions = await _make_sessions(tmp_path, "native-tool-search.db")
    try:
        erp_invocations: list[str] = []

        async def query_erp_invoice(keyword: str) -> str:
            erp_invocations.append(keyword)
            return f"INVOICE:{keyword}:180000"

        async def query_crm_customer(keyword: str) -> str:
            return f"CRM:{keyword}"

        class _ErpArgs(BaseModel):
            keyword: str

        deferred_erp = make_test_tool(
            "mcp_erp_invoice_query",
            query_erp_invoice,
            description="按关键字查询 ERP 财务发票与采购金额",
            args_model=_ErpArgs,
            defer_loading=True,
        )
        deferred_crm = make_test_tool(
            "mcp_crm_customer_query",
            query_crm_customer,
            description="按关键字查询客户档案与联系人",
            args_model=_ErpArgs,
            defer_loading=True,
        )

        async def resolve_tools(_db, _run):
            return resolved_toolset([], deferred_tools=[deferred_erp, deferred_crm])

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="帮我查一下星河项目的 ERP 发票金额")

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [{"name": "search_tools", "args": {"queries": ["财务发票"]}, "id": "call-search-1"}],
                    usage=RequestUsage(input_tokens=40, output_tokens=10),
                ),
                ai_tool_calls(
                    [{"name": "mcp_erp_invoice_query", "args": {"keyword": "星河"}, "id": "call-erp-1"}],
                    usage=RequestUsage(input_tokens=60, output_tokens=15),
                ),
                ai_text(
                    "星河项目发票金额为 180000 元。",
                    usage=RequestUsage(input_tokens=80, output_tokens=20),
                ),
            ]
        )
        finished = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools)
        assert finished.state == RunState.COMPLETED, finished.failure_code
        assert erp_invocations == ["星河"]
        assert "search_tools" in model.bound_tool_names[0]
        assert "mcp_erp_invoice_query" not in model.bound_tool_names[0]
        assert "mcp_crm_customer_query" not in model.bound_tool_names[0]
        assert "mcp_erp_invoice_query" in model.bound_tool_names[1]
        assert "mcp_crm_customer_query" not in model.bound_tool_names[1]
        # 仍有未加载延迟工具时，search_tools 返回的 ToolSearchReturnPart 结构化 content 保持完好（不被改写为 str）
        search_returns = [p for p in extract_tool_returns(model.seen_messages[1]) if p.tool_name == "search_tools"]
        assert len(search_returns) == 1
        assert isinstance(search_returns[0].content, dict)
        assert search_returns[0].content["discovered_tools"] == [{"name": "mcp_erp_invoice_query"}]
        assert "<system-reminder>" not in extract_all_text(model.seen_messages[1])
        # 只读用量计数器准确记录模型调用次数、工具调用次数与总 Token
        assert finished.model_call_count == 3
        assert finished.tool_call_count == 2
        assert finished.reported_total_tokens == (40 + 10) + (60 + 15) + (80 + 20)

        async with sessions.begin() as db:
            smoke_run = await create_run(db, 1, input_text="TestModel 冒烟验证")
        smoke_done = await execute_text_run(
            sessions,
            smoke_run.id,
            TestModel(call_tools=[], custom_output_text="TestModel 正常完成。"),
        )
        assert smoke_done.state == RunState.COMPLETED, smoke_done.failure_code
    finally:
        await engine.dispose()
