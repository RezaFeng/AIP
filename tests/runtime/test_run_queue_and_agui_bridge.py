# -*- coding: utf-8 -*-
"""验证运行队列索引调度、生命周期钩子、委派槽位拦截与 AG-UI 1.0 事件桥接。"""

from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import (
    FunctionToolCallEvent,
    FunctionToolResultEvent,
    PartDeltaEvent,
    PartEndEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
    ToolCallPart,
    ToolReturnPart,
)
import pytest
from sqlalchemy import event, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunState
from app.core.security import build_execution_principal_from_run
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.services.auth.approvals import build_action_binding_payload
from app.services.runtime import contracts as run_hooks
from app.services.runtime.contracts import (
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
)
from app.services.runtime.interrupts import persist_interrupt, resolve_interrupt
from app.services.runtime.attempts import claim_run, replay_ag_ui_frames
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    RunConflictError,
    create_run,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runtime.streaming.ag_ui import (
    AGUIEventBridge,
    register_ag_ui_delivery_hook,
)
from app.services.sessions.delegation import get_max_parallel_subagents, register_delegation_plugins, set_max_parallel_subagents
from app.services.sessions.execution import create_session_run
from app.services.worker.admission import DatabaseRunQueue, claim_next_run
from tests.support.ag_ui import validate_frames
from tests.support.v2 import create_test_sqlite_engine


# ── test_run_queue ──


@pytest.mark.slow
@pytest.mark.anyio
async def test_run_queue_queries_use_state_created_id_index(tmp_path: Path) -> None:
    engine = create_test_sqlite_engine(tmp_path / "plan.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    captured: list[tuple[str, dict]] = []

    def _before_exec(_conn, _cursor, statement, parameters, _context, _executemany):
        upper = statement.lstrip().upper()
        if upper.startswith("SELECT") and "FROM loom_agent_run" in statement and "EXPLAIN" not in upper:
            captured.append((statement, parameters))

    try:
        event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
        try:
            queue = DatabaseRunQueue(sessions)
            await queue.claim_batch(5, include_approved=True)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)

        assert len(captured) >= 1
        async with engine.connect() as connection:
            for sql, params in captured:
                if "COUNT(" in sql.upper() or "GROUP BY" in sql.upper():
                    continue
                plan_rows = (await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {sql}", params)).all()
                details = " | ".join(str(row[-1]) for row in plan_rows)
                assert "ix_loom_agent_run_state_created_id" in details, details
                assert "USE TEMP B-TREE FOR ORDER BY" not in details, details
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_database_run_queue_batch_order_affinity_and_policy(tmp_path: Path) -> None:
    """DatabaseRunQueue 批量按 (create_time, id) 原子领取并遵守排重、过期过滤与调度钩子。"""
    engine = create_test_sqlite_engine(tmp_path / "queue.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base_time = shanghai_now(naive=True)
        async with sessions.begin() as db:
            db.add_all(
                [
                    Admin(id=1, username="u1", password="x"),
                    Admin(id=2, username="u2", password="x"),
                ],
            )
            db.add_all(
                [
                    AgentRun(
                        id="run-1-approved",
                        owner_id=1,
                        thread_id="t1",
                        state=RunState.INTERRUPTED,
                        checkpoint_id="cp-1",
                        create_time=base_time + timedelta(seconds=1),
                    ),
                    RunInterrupt(
                        id=str(uuid4()),
                        run_id="run-1-approved",
                        owner_id=1,
                        kind=InterruptKind.TOOL_APPROVAL,
                        payload={"actions": []},
                        checkpoint_id="cp-1",
                        state=InterruptState.RESOLVED,
                    ),
                    AgentRun(
                        id="run-2-queued",
                        owner_id=1,
                        thread_id="t2",
                        state=RunState.QUEUED,
                        create_time=base_time + timedelta(seconds=2),
                    ),
                    AgentRun(
                        id="run-3-blocked-owner",
                        owner_id=2,
                        thread_id="t3",
                        state=RunState.QUEUED,
                        create_time=base_time + timedelta(seconds=3),
                    ),
                    AgentRun(
                        id="run-5-expired",
                        owner_id=1,
                        thread_id="t5",
                        state=RunState.QUEUED,
                        queue_expires_at=base_time - timedelta(seconds=10),
                        create_time=base_time + timedelta(seconds=5),
                    ),
                    AgentRun(
                        id="run-6-next",
                        owner_id=1,
                        thread_id="t6",
                        state=RunState.QUEUED,
                        create_time=base_time + timedelta(seconds=6),
                    ),
                ],
            )

        filter_snap = run_hooks._RUN_DISPATCH_FILTERS.snapshot()
        register_run_dispatch_filter("test_block_owner_2", lambda: AgentRun.owner_id == 2)
        try:
            queue = DatabaseRunQueue(sessions)
            claimed = await queue.claim_batch(2, include_approved=True, exclude_ids={"run-2-queued"})
            assert [(item.run.id, item.resumed, item.run.state) for item in claimed] == [
                ("run-1-approved", True, RunState.RUNNING),
                ("run-6-next", False, RunState.RUNNING),
            ]
            claimed_again = await queue.claim_batch(2, include_approved=True)
            assert [(item.run.id, item.resumed, item.run.state) for item in claimed_again] == [
                ("run-2-queued", False, RunState.RUNNING),
            ]
            assert await queue.claim_batch(2, include_approved=True) == []
        finally:
            run_hooks._RUN_DISPATCH_FILTERS.restore(filter_snap)
    finally:
        await engine.dispose()


# ── test_run_hooks ──


async def _setup_db(tmp_path: Path, name: str):
    """创建包含测试用户、供应商、模型和 Agent 的隔离 SQLite 会话工厂。"""
    engine = create_test_sqlite_engine(tmp_path / name)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="hook-user", password="x", role="user", status=1, is_deleted=0))
        db.add(
            ProviderConnection(
                id=1,
                name="p",
                name_key="p",
                kind="openai_chat",
                base_url="http://127.0.0.1:8000/v1",
                creator_id=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(
            ModelCatalog(
                id=1,
                provider_id=1,
                external_id="m",
                display_name="m",
                capability_overrides={"text": True, "tools": True},
                context_window=8192,
                creator_id=1,
                published_version=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(AgentConfig(id=1, owner_id=1, name="助手", default_model_id=1, system_prompt=""))
    return engine, sessions


@pytest.mark.slow
@pytest.mark.anyio
async def test_custom_run_hooks_intercept_lifecycle_and_dispatch(tmp_path: Path) -> None:
    """自定义钩子可以独立挂载到领取、状态变更和调度过滤扩展点。"""
    engine, sessions = await _setup_db(tmp_path, "custom_hooks.db")
    seen_states: list[tuple[str, str]] = []
    block_claim = False

    async def test_claim_guard(_db, _run: AgentRun) -> None:
        if block_claim:
            raise RunConflictError("自定义领取槽位拒绝")

    async def test_state_listener(_db, run: AgentRun, state: str, _now) -> None:
        seen_states.append((run.id, state))

    def exclude_flagged():
        return AgentRun.request_key == "skip-me"

    claim_snap = run_hooks._RUN_CLAIM_GUARDS.snapshot()
    state_snap = run_hooks._RUN_STATE_LISTENERS.snapshot()
    filter_snap = run_hooks._RUN_DISPATCH_FILTERS.snapshot()
    register_run_claim_guard("test_custom", test_claim_guard)
    register_run_state_listener("test_custom", test_state_listener)
    register_run_dispatch_filter("test_custom", exclude_flagged)
    try:
        async with sessions.begin() as db:
            skipped = await create_run(db, 1, model_id=1, agent_id=1, input_text="skip", request_key="skip-me")
            kept = await create_run(db, 1, model_id=1, agent_id=1, input_text="keep", request_key="keep-me")

        candidate = await claim_next_run(sessions, include_approved=False)
        assert candidate is not None and candidate.run.id == kept.id and candidate.run.state == RunState.RUNNING
        async with sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.id == kept.id).values(state=RunState.QUEUED, lease_token=None, lease_expires_at=None, version=0))

        block_claim = True
        with pytest.raises(RunConflictError, match="自定义领取槽位拒绝"):
            async with sessions.begin() as db:
                await claim_run(db, kept.id)

        block_claim = False
        async with sessions.begin() as db:
            claimed = await claim_run(db, kept.id)

        async with sessions.begin() as db:
            await persist_interrupt(
                db,
                claimed.id,
                attempt_from_run(claimed),
                "cp-1",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "name": "t",
                            "call_id": "call-t-1",
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed),
                                args={},
                                tool_name="t",
                            ),
                        }
                    ]
                },
            )
            await resolve_interrupt(db, claimed.id, 1, InterruptDecision.APPROVE)

        block_claim = True
        with pytest.raises(RunConflictError, match="自定义领取槽位拒绝"):
            async with sessions.begin() as db:
                await resume_interrupted_run(db, claimed.id)

        assert (kept.id, RunState.RUNNING) in seen_states
        assert (kept.id, RunState.INTERRUPTED) in seen_states
        assert skipped.id != kept.id
    finally:
        run_hooks._RUN_CLAIM_GUARDS.restore(claim_snap)
        run_hooks._RUN_STATE_LISTENERS.restore(state_snap)
        run_hooks._RUN_DISPATCH_FILTERS.restore(filter_snap)
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_delegation_hooks_handle_slots_and_dispatch(tmp_path: Path) -> None:
    """注册委派钩子后，同一父运行的并行子代理槽位上限与调度筛选保持完整。"""
    register_delegation_plugins()
    register_delegation_plugins()
    previous = get_max_parallel_subagents()

    engine, sessions = await _setup_db(tmp_path, "delegation_hooks.db")
    set_max_parallel_subagents(2)
    try:
        lead_id = str(uuid4())
        async with sessions.begin() as db:
            p_runs = [
                await create_run(
                    db,
                    1,
                    input_text="task",
                    thread_id=None,
                    parent_run_id=lead_id,
                    model_id=1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=None,
                )
                for _ in range(3)
            ]
        async with sessions.begin() as db:
            await claim_run(db, p_runs[0].id)
            await claim_run(db, p_runs[1].id)
            with pytest.raises(RunConflictError, match="当前会话并行子代理执行槽位已满"):
                await claim_run(db, p_runs[2].id)
        assert await claim_next_run(sessions, include_approved=False) is None
    finally:
        set_max_parallel_subagents(previous)
        await engine.dispose()


def test_session_runs_is_reusable_without_api_layer() -> None:
    """服务层模块可直接导入 create_session_run 而不加载 FastAPI 接口模块。"""
    assert callable(create_session_run)


# ── AGUIEventBridge & emit_terminal_ag_ui_events ──


@pytest.mark.anyio
async def test_ag_ui_event_bridge_streams_native_events_and_links_terminal_message(tmp_path: Path) -> None:
    """AGUIEventBridge 经原生 AGUIEventStream 实时落库标准 AG-UI 1.0 事件，终态事务零重复绑定消息 ID。"""
    register_ag_ui_delivery_hook()
    engine = create_test_sqlite_engine(tmp_path / "bridge.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u", password="x", role="user", status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="hello")
            run.session_id = "bridge-session"
            await db.flush()
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            run_id, attempt = run.id, attempt_from_run(claimed)

        bridge = AGUIEventBridge(
            sessions=sessions,
            run_id=run_id,
            thread_id="bridge-session",
            protocol_run_id=run_id,
            attempt=attempt,
            flush_interval_ms=10,
            flush_max_chars=128,
        )
        await bridge.start()
        await bridge.push(PartStartEvent(index=0, part=ThinkingPart(content="先")))
        await bridge.push(PartDeltaEvent(index=0, delta=ThinkingPartDelta(content_delta="分析问题")))
        await bridge.push(PartEndEvent(index=0, part=ThinkingPart(content="先分析问题")))
        await bridge.push(PartStartEvent(index=1, part=TextPart(content="最终")))
        await bridge.push(PartDeltaEvent(index=1, delta=TextPartDelta(content_delta="回答")))
        await bridge.push(PartEndEvent(index=1, part=TextPart(content="最终回答")))
        tool_call_part = ToolCallPart(tool_name="read_file", args={"path": "/workspace/a.txt"}, tool_call_id="tc-1")
        await bridge.push(PartStartEvent(index=2, part=tool_call_part))
        await bridge.push(PartEndEvent(index=2, part=tool_call_part))
        await bridge.push(FunctionToolCallEvent(part=tool_call_part))
        await bridge.push(FunctionToolResultEvent(part=ToolReturnPart(tool_name="read_file", content="ok", tool_call_id="tc-1")))
        assert bridge.current_step_text == "最终回答"
        await bridge.close()

        async with sessions.begin() as db:
            await complete_run(db, run_id, attempt, final_text="最终回答")

        async with sessions() as db:
            frames = await replay_ag_ui_frames(db, run_id)
            events = validate_frames(frames)
            event_types = [ev["type"] for ev in events]
            assert event_types[0] == "RUN_STARTED"
            assert "REASONING_MESSAGE_CONTENT" in event_types
            assert "TEXT_MESSAGE_CONTENT" in event_types
            assert "TOOL_CALL_START" in event_types
            assert "TOOL_CALL_RESULT" in event_types
            assert event_types[-1] == "RUN_FINISHED"
            assert events[-1]["outcome"] == {"type": "success"}

            # 文本未重复生成第二条 TEXT_MESSAGE_START，且 AgentRunMessage.ag_ui_message_id 与流消息 ID 对齐
            text_starts = [ev for ev in events if ev["type"] == "TEXT_MESSAGE_START"]
            assert len(text_starts) == 1
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.ASSISTANT))
            assert msg is not None
            assert msg.ag_ui_message_id == text_starts[0]["messageId"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_emit_terminal_ag_ui_events_for_failed_and_cancelled_runs(tmp_path: Path) -> None:
    """验证 FAILED 发出 RUN_ERROR，CANCELLED 发出 RUN_FINISHED(cancelled) 且均通过官方 Schema 校验。"""
    register_ag_ui_delivery_hook()
    engine = create_test_sqlite_engine(tmp_path / "terminal.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            r_fail = await create_run(db, 1, input_text="will fail")
            c_fail = await claim_run(db, r_fail.id)
            assert c_fail.lease_token is not None
            await fail_run(db, r_fail.id, attempt_from_run(c_fail), "model_error")

            r_cancel = await create_run(db, 1, input_text="will cancel")
            await request_cancel(db, r_cancel.id, 1)

        async with sessions() as db:
            fail_events = validate_frames(await replay_ag_ui_frames(db, r_fail.id))
            assert fail_events[0]["type"] == "RUN_STARTED"
            assert fail_events[-1]["type"] == "RUN_ERROR"
            assert fail_events[-1]["code"] == "model_error"

            cancel_events = validate_frames(await replay_ag_ui_frames(db, r_cancel.id))
            assert cancel_events[0]["type"] == "RUN_STARTED"
            assert cancel_events[-1]["type"] == "RUN_FINISHED"
            assert cancel_events[-1]["outcome"] == {"type": "cancelled"}
    finally:
        await engine.dispose()
