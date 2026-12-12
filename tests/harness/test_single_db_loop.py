# -*- coding: utf-8 -*-
"""单库事务 RunStepSnapshot、步骤级分叉与零重放中断恢复（DeferredToolCallSignal / TOOL_APPROVAL）快速集成测试。"""

from pathlib import Path
from typing import Any

from pydantic import BaseModel
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.auth import Admin
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession
from app.schemas.ask_user import ASK_USER_TOOL_NAME, AskUserQuestionIn
from app.services.harness.engine import execute_text_run
from app.services.harness.loop import (
    deserialize_messages,
    fork_checkpoint_state,
    load_latest_thread_snapshot,
)
from app.services.runs.events import replay_events
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import create_run
from app.services.tools.execution import DeferredToolCallSignal
from app.services.tools.registry import ResolvedToolset, ToolSpec, make_bound_tool
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    extract_tool_returns,
    make_test_bound_tool,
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

        tool = make_test_bound_tool("lookup_fact", lookup_fact)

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

        # 在中间 action 步骤快照处分叉到新线程，不得包含后续主线的最终回答
        async with sessions.begin() as db:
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
        assert "FACT_42" in forked_text
        assert "原始主线回答" not in forked_text

        # 在分叉线程上继续新轮次，验证无缝加载步骤快照上下文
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
        seen_text = extract_all_text(followup_model.seen_messages[0])
        assert "FACT_42" in seen_text
        assert "原始主线回答" not in seen_text
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_deferred_ask_user_signal_zero_replay_resume(tmp_path: Path) -> None:
    """验证 DeferredToolCallSignal(USER_QUESTION) 单库原子挂起与零重放恢复（不重执行工具、补发 TOOL_COMPLETED）。"""
    engine, sessions = await _make_sessions(tmp_path, "deferred-ask-user.db")
    try:
        ask_invocations: list[dict[str, Any]] = []

        async def counting_ask_user(_ctx, args: dict[str, Any]) -> str:
            parsed = AskUserQuestionIn.model_validate(args)
            ask_invocations.append(parsed.model_dump(mode="json"))
            raise DeferredToolCallSignal(
                kind=InterruptKind.USER_QUESTION,
                payload=parsed.model_dump(mode="json"),
            )

        bound_ask = make_bound_tool(
            name=ASK_USER_TOOL_NAME,
            description="向用户确认关键方案",
            handler=counting_ask_user,
            args_model=AskUserQuestionIn,
        )

        async def resolve_tools(_db, _run):
            return resolved_toolset([bound_ask])

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="帮我选定部署架构")

        pause_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "name": ASK_USER_TOOL_NAME,
                            "args": {
                                "question": "请选择优先方案",
                                "options": [{"label": "方案 A"}, {"label": "方案 B"}],
                                "allow_custom": True,
                            },
                            "id": "call-ask-1",
                        }
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run.id, pause_model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        assert len(ask_invocations) == 1

        async with sessions() as db:
            snap = await load_latest_thread_snapshot(db, run.thread_id)
            assert snap is not None
            assert snap.pending_interrupt_json is not None
            assert snap.pending_interrupt_json["kind"] == InterruptKind.USER_QUESTION.value
            interrupt = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id))
            assert interrupt is not None
            assert interrupt.state == InterruptState.PENDING
            assert interrupt.checkpoint_id == snap.id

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
        # 核心断言：恢复时绝不重放 ask_user 工具
        assert len(ask_invocations) == 1

        tool_returns = extract_tool_returns(resume_model.seen_messages[0])
        matched = [part for part in tool_returns if part.tool_call_id == "call-ask-1"]
        assert len(matched) == 1
        assert "方案 B" in str(matched[0].content)
        assert "优先低延迟" in str(matched[0].content)

        async with sessions() as db:
            events = await replay_events(db, run.id, 1)
            assert any(ev.event_type == RunEventType.TOOL_COMPLETED and ev.tool_name == ASK_USER_TOOL_NAME for ev in events)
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
    """验证单轮混合控制面工具 + 需审批动作工具时：控制面先落库、审批挂起、恢复零重放控制面且执行动作一次。"""
    engine, sessions = await _make_sessions(tmp_path, "mixed-control-approval.db")
    try:
        control_calls: list[str] = []
        risky_calls: list[str] = []

        async def run_control(_ctx, args: dict[str, Any]) -> str:
            parsed = _ControlArgs.model_validate(args)
            control_calls.append(parsed.note)
            return f"CONTROL_OK:{parsed.note}"

        async def run_risky(_ctx, args: dict[str, Any]) -> str:
            parsed = _RiskyArgs.model_validate(args)
            risky_calls.append(parsed.target)
            return f"DEPLOYED:{parsed.target}"

        control_spec = ToolSpec(
            name="record_control_plan",
            factory=lambda ctx: make_bound_tool(
                name="record_control_plan",
                description="记录控制面计划",
                handler=run_control,
                args_model=_ControlArgs,
                base_context=ctx,
            ),
            enabled=lambda _run: True,
            requires_approval=False,
            effect=ToolEffect.READ,
            recovery=RecoveryPolicy.SAFE,
            control_plane=True,
        )
        risky_spec = ToolSpec(
            name="deploy_release",
            factory=lambda ctx: make_bound_tool(
                name="deploy_release",
                description="执行高风险发布",
                handler=run_risky,
                args_model=_RiskyArgs,
                base_context=ctx,
            ),
            enabled=lambda _run: True,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        async def resolve_tools(_db, _run: AgentRun):
            c_tool = control_spec.factory(None)  # type: ignore[arg-type]
            r_tool = risky_spec.factory(None)  # type: ignore[arg-type]
            return ResolvedToolset(
                tools=[c_tool, r_tool],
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
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run.id, pause_model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        # 控制面在审批挂起前已执行并持久化，高风险动作尚未执行
        assert control_calls == ["phase-1"]
        assert risky_calls == []

        async with sessions() as db:
            snap = await load_latest_thread_snapshot(db, run.thread_id)
            assert snap is not None
            assert snap.pending_interrupt_json is not None
            assert snap.pending_interrupt_json["kind"] == InterruptKind.TOOL_APPROVAL.value
            saved_messages = deserialize_messages(snap.messages_json)
            assert any(part.tool_call_id == "call-ctrl-1" for part in extract_tool_returns(saved_messages))
            assert not any(part.tool_call_id == "call-risky-1" for part in extract_tool_returns(saved_messages))

        async with sessions.begin() as db:
            resolved = await resolve_interrupt(db, run.id, 1, InterruptDecision.APPROVE.value)
            assert resolved.state == InterruptState.RESOLVED

        resume_model = ScriptedChatModel(responses=[ai_text("已记录 phase-1 并完成 prod 发布。")])
        resumed = await execute_text_run(sessions, run.id, resume_model, resolve_tools=resolve_tools, resume=True)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        # 零重放验证：控制面仍仅执行 1 次，审批通过的动作工具执行 1 次
        assert control_calls == ["phase-1"]
        assert risky_calls == ["prod"]

        returns = {part.tool_call_id: str(part.content) for part in extract_tool_returns(resume_model.seen_messages[0])}
        assert returns["call-ctrl-1"] == "CONTROL_OK:phase-1"
        assert returns["call-risky-1"] == "DEPLOYED:prod"
    finally:
        await engine.dispose()
