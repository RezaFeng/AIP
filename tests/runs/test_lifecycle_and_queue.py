# -*- coding: utf-8 -*-
"""验证运行状态机、租约、队列索引调度、生命周期钩子、使用量计数与 AG-UI 1.0 事件桥接。"""

import asyncio
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from ag_ui.core import EventType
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
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, RunInterrupt
from app.services.runs import hooks as run_hooks
from app.services.runs.events import (
    append_ag_ui_events,
    replay_ag_ui_events,
)
from app.services.runs.hooks import (
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
)
from app.services.runs.interrupts import persist_interrupt, resolve_interrupt
import app.services.runs.lifecycle as run_manager_module
from app.services.runs.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    acknowledge_cancel,
    claim_run,
    complete_run,
    create_run,
    expire_interrupts,
    expire_queued_runs,
    fail_run,
    get_event_seq,
    get_owned_run,
    heartbeat_run,
    record_run_usage,
    recover_expired_runs,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runs.streaming.ag_ui import (
    AGUIEventBridge,
    load_ag_ui_frames,
    register_ag_ui_delivery_hook,
)
from app.services.sessions.delegation import register_delegation_plugins, set_max_parallel_subagents
from app.services.sessions.execution import create_session_run
from app.services.worker.queue import DatabaseRunQueue, claim_next_run
from tests.support.ag_ui import validate_frames


async def _all_run_events(db, run_id: str) -> list[AgentRunEvent]:
    return list((await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id).order_by(AgentRunEvent.sequence))).all())


async def _state_events(db, run_id: str) -> list[AgentRunEvent]:
    return [ev for ev in await _all_run_events(db, run_id) if ev.event_type == RunEventType.STATE]


# ── test_run_manager ──


async def exercise_run_manager(database_path: Path) -> None:
    """在独立数据库中验证状态转换、隔离、call_id 审批与标准 AG-UI 1.0 事件回放。"""
    register_ag_ui_delivery_hook()
    engine = create_async_engine(f"sqlite+aiosqlite:///{database_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            first = await create_run(db, 1, request_key="submit-1", model_id=7)
            duplicate = await create_run(db, 1, request_key="submit-1", model_id=7)
            assert duplicate.id == first.id and duplicate.model_id == 7
            with pytest.raises(RunConflictError):
                await create_run(db, 1, request_key="submit-1", model_id=99)
            with pytest.raises(RunConflictError):
                await create_run(db, 1, request_key="submit-1", model_id=7, model_timeout_seconds=60)
            with pytest.raises(RunConflictError):
                await create_run(db, 1, thread_id=first.thread_id, model_id=7)
            run_id = first.id
        async with sessions.begin() as db:
            with pytest.raises(RunNotFoundError):
                await get_owned_run(db, run_id, 2)
            claimed = await claim_run(db, run_id)
            token = claimed.lease_token
            assert token and claimed.state == "running"
            with pytest.raises(RunConflictError):
                await claim_run(db, run_id)
            with pytest.raises(RunConflictError):
                await complete_run(db, run_id, "wrong-token")
            with pytest.raises(RunConflictError):
                await append_ag_ui_events(
                    db,
                    run_id,
                    "wrong-token",
                    [{"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "private"}],
                )
            heartbeat = await heartbeat_run(db, run_id, token)
            assert heartbeat.version == claimed.version
            assert heartbeat.heartbeat_at is not None
            await persist_interrupt(
                db,
                run_id,
                token,
                "checkpoint-1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "search", "call_id": "call-search-1"}]},
            )
            paused = await get_owned_run(db, run_id, 1)
            assert paused.state == "interrupted" and paused.lease_token is None
            with pytest.raises(RunConflictError):
                await complete_run(db, run_id, token)
        async with sessions.begin() as db:
            with pytest.raises(RunConflictError):
                await resume_interrupted_run(db, run_id)
            assert (await resolve_interrupt(db, run_id, 1, "approve")).state == InterruptState.RESOLVED
            resumed = await resume_interrupted_run(db, run_id)
            assert resumed.thread_id == first.thread_id and resumed.lease_token != token
            completed = await complete_run(db, run_id, resumed.lease_token, checkpoint_id="checkpoint-2", final_text="完成")
            assert completed.state == "completed" and completed.checkpoint_id == "checkpoint-2"
            assert completed.active_thread_id is None
        async with sessions.begin() as db:
            state_evs = await _state_events(db, run_id)
            assert [ev.state for ev in state_evs] == ["queued", "running", "interrupted", "running", "completed"]
            frames = await load_ag_ui_frames(db, run_id)
            validated = validate_frames(frames)
            assert any(
                ev["type"] == "RUN_FINISHED" and ev.get("outcome", {}).get("type") == "interrupt"
                for ev in validated
            )
            assert validated[-1]["type"] == "RUN_FINISHED"
            assert validated[-1]["outcome"] == {"type": "success"}
            last_seq = frames[-1]["sequence"]
            assert await load_ag_ui_frames(db, run_id, after=last_seq) == []
            assert (await request_cancel(db, run_id, 1)).state == "completed"
            next_run = await create_run(db, 1, thread_id=first.thread_id, model_id=7)
            assert next_run.id != first.id and next_run.thread_id == first.thread_id
            assert next_run.active_thread_id == first.thread_id
            with pytest.raises(RunConflictError):
                await create_run(db, 2, thread_id=first.thread_id)
    finally:
        await engine.dispose()


@pytest.mark.slow
def test_heartbeat_survives_concurrent_ag_ui_event(tmp_path: Path) -> None:
    """AG-UI 流式事件推进序号后，有效租约仍应能够无冲突续期且不递增 AgentRun.version。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'heartbeat-race.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="race")
            async with sessions.begin() as db:
                claimed = await claim_run(db, run.id)
                token = claimed.lease_token
            async with sessions() as watcher_db:
                stale = await watcher_db.get(AgentRun, run.id)
                assert stale is not None and stale.version == 1
                async with sessions.begin() as stream_db:
                    await append_ag_ui_events(
                        stream_db,
                        run.id,
                        token,
                        [{"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "hello"}],
                    )
                renewed = await heartbeat_run(watcher_db, run.id, token)
                assert renewed.version == stale.version
                assert renewed.lease_token == token
                assert renewed.heartbeat_at is not None
                assert await get_event_seq(watcher_db, run.id) == 3
                await watcher_db.commit()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


async def exercise_cancel_and_recovery(database_path: Path) -> None:
    """验证取消确认、租约过期回收和旧执行器失效。"""
    register_ag_ui_delivery_hook()
    engine = create_async_engine(f"sqlite+aiosqlite:///{database_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            queued = await create_run(db, 1)
            active = await create_run(db, 1)
            lost = await create_run(db, 1)
            assert (await request_cancel(db, queued.id, 1)).state == "cancelled"
            active_token = (await claim_run(db, active.id)).lease_token
            lost_token = (await claim_run(db, lost.id)).lease_token
            assert active_token and lost_token
            assert (await request_cancel(db, active.id, 1)).state == "cancel_requested"
            assert (await acknowledge_cancel(db, active.id, active_token)).state == "cancelled"
        async with sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.id == lost.id).values(lease_expires_at=shanghai_now(naive=True) - timedelta(seconds=1)))
        async with sessions.begin() as db:
            assert await recover_expired_runs(db) == 1
            assert (await get_owned_run(db, lost.id, 1)).failure_code == "lease_expired"
            with pytest.raises(RunConflictError):
                await complete_run(db, lost.id, lost_token)
            state_evs = await _state_events(db, lost.id)
            assert [ev.state for ev in state_evs] == ["queued", "running", "failed"]
            assert state_evs[-1].failure_code == "lease_expired"
            frames = await load_ag_ui_frames(db, lost.id)
            validated = validate_frames(frames)
            assert validated[-1]["type"] == "RUN_ERROR"
            assert validated[-1]["code"] == "lease_expired"
            assert await recover_expired_runs(db) == 0
    finally:
        await engine.dispose()


async def exercise_atomic_submit_and_claim(database_path: Path) -> None:
    """验证未提交的调度意图不会留下记录，竞争领取只成功一次。"""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{database_path}",
        connect_args={"timeout": 10},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions() as db:
            rolled_back = await create_run(db, 1, request_key="rollback")
            await db.rollback()
        async with sessions.begin() as db:
            assert await db.get(AgentRun, rolled_back.id) is None
            assert (await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == rolled_back.id))).all() == []
            run = await create_run(db, 1, request_key="claim-once")

        async def try_claim() -> str:
            async with sessions.begin() as db:
                try:
                    await claim_run(db, run.id)
                    return "claimed"
                except RunConflictError:
                    return "conflict"

        outcomes = await asyncio.gather(try_claim(), try_claim())
        assert sorted(outcomes) == ["claimed", "conflict"]
        async with sessions.begin() as db:
            assert [ev.state for ev in await _state_events(db, run.id)] == ["queued", "running"]
    finally:
        await engine.dispose()


async def exercise_concurrent_ag_ui_tool_events(database_path: Path) -> None:
    """验证并发 AG-UI 工具事件共享运行内连续游标且受租约约束。"""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{database_path}",
        connect_args={"timeout": 10},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            run = await create_run(db, 1)
            token = (await claim_run(db, run.id)).lease_token
            assert token

        async def publish(idx: int) -> None:
            async with sessions.begin() as db:
                await append_ag_ui_events(
                    db,
                    run.id,
                    token,
                    [
                        {
                            "type": EventType.TOOL_CALL_START.value,
                            "toolCallId": f"call-{idx}-{uuid4().hex[:8]}",
                            "toolCallName": "echo_approved",
                        }
                    ],
                )

        await asyncio.gather(*(publish(i) for i in range(5)))
        async with sessions.begin() as db:
            with pytest.raises(RunConflictError):
                await append_ag_ui_events(
                    db,
                    run.id,
                    "wrong-token",
                    [{"type": EventType.TOOL_CALL_END.value, "toolCallId": "call-bad"}],
                )
            await complete_run(db, run.id, token)
        async with sessions() as db:
            ag_rows = await replay_ag_ui_events(db, run.id)
            tool_starts = [row for row in ag_rows if row.event_type == EventType.TOOL_CALL_START.value]
            assert len(tool_starts) == 5
            assert [row.sequence for row in tool_starts] == [3, 4, 5, 6, 7]
            assert len({row.tool_call_id for row in tool_starts}) == 5
    finally:
        await engine.dispose()


@pytest.mark.slow
def test_run_lifecycle_and_replay(tmp_path: Path) -> None:
    """验证运行生命周期与标准 AG-UI 1.0 断线游标回放。"""
    asyncio.run(exercise_run_manager(tmp_path / "lifecycle.db"))


@pytest.mark.slow
def test_active_thread_unique_constraint(tmp_path: Path) -> None:
    """并发请求越过预检查后，数据库仍只允许一个活动运行占用线程。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'active-thread.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                first = await create_run(db, 1)
                thread_id = first.thread_id
                first_id = first.id
            async with sessions() as db:
                db.add(AgentRun(id=str(uuid4()), owner_id=1, thread_id=thread_id, active_thread_id=thread_id, state="queued", version=0))
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()
            async with sessions.begin() as db:
                assert (await get_owned_run(db, first_id, 1)).active_thread_id == thread_id
                assert (await request_cancel(db, first_id, 1)).active_thread_id is None
                second = await create_run(db, 1, thread_id=thread_id)
                assert second.active_thread_id == thread_id
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.slow
def test_run_cancel_and_expired_lease(tmp_path: Path) -> None:
    """验证取消流程和进程遗留租约回收。"""
    asyncio.run(exercise_cancel_and_recovery(tmp_path / "recovery.db"))


@pytest.mark.slow
def test_cancel_retries_heartbeat_version(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证心跳先推进版本号时取消仍能形成单个状态事件。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cancel-race.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        original_change_state = run_manager_module.transition_run_state
        attempts = 0

        async def racing_change_state(db, run, state, **kwargs):
            nonlocal attempts
            if state == "cancel_requested" and attempts == 0:
                attempts += 1
                await db.execute(
                    update(AgentRun).where(AgentRun.id == run.id).values(version=AgentRun.version + 1).execution_options(synchronize_session=False),
                )
            return await original_change_state(db, run, state, **kwargs)

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1)
                await claim_run(db, run.id)
            monkeypatch.setattr(run_manager_module, "transition_run_state", racing_change_state)
            async with sessions.begin() as db:
                cancelled = await request_cancel(db, run.id, 1)
                assert cancelled.state == "cancel_requested" and attempts == 1
            async with sessions() as db:
                assert [ev.state for ev in await _state_events(db, run.id)] == ["queued", "running", "cancel_requested"]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.slow
def test_run_atomic_submit_and_claim(tmp_path: Path) -> None:
    """验证提交回滚和并发领取不会产生重复执行意图。"""
    asyncio.run(exercise_atomic_submit_and_claim(tmp_path / "atomic.db"))


@pytest.mark.slow
def test_concurrent_ag_ui_tool_events(tmp_path: Path) -> None:
    """验证并发 AG-UI 工具事件不会丢失或复用运行内序号。"""
    asyncio.run(exercise_concurrent_ag_ui_tool_events(tmp_path / "tool-events.db"))


@pytest.mark.slow
def test_streaming_events_and_record_run_usage_do_not_conflict(tmp_path: Path) -> None:
    """验证批量 AG-UI 事件与 record_run_usage 统计累加不修改 AgentRun.version 且不与心跳冲突。"""

    async def exercise() -> None:
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'stream-seq-race.db'}",
            connect_args={"timeout": 10},
        )
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1)
                token = (await claim_run(db, run.id)).lease_token
                assert token
                start_version = (await db.get(AgentRun, run.id)).version

            async def emit_batch(index: int) -> None:
                async with sessions.begin() as db:
                    await append_ag_ui_events(
                        db,
                        run.id,
                        token,
                        [
                            {"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": f"p{index}-1"},
                            {"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": f"p{index}-2"},
                            {"type": EventType.REASONING_MESSAGE_CONTENT.value, "messageId": "r-1", "delta": f"r{index}"},
                        ],
                    )

            async def bump_heartbeat() -> None:
                async with sessions.begin() as db:
                    await heartbeat_run(db, run.id, token)

            async def accumulate_usage() -> None:
                async with sessions.begin() as db:
                    await record_run_usage(
                        db,
                        run.id,
                        token,
                        model_calls_delta=1,
                        tool_calls_delta=2,
                        total_tokens_delta=150,
                    )

            await asyncio.gather(
                *(emit_batch(i) for i in range(4)),
                *(bump_heartbeat() for _ in range(2)),
                *(accumulate_usage() for _ in range(3)),
            )
            async with sessions() as db:
                current = await db.get(AgentRun, run.id)
                seq_row = await db.get(AgentRunEventSequence, run.id)
                ag_rows = await replay_ag_ui_events(db, run.id, limit=50)
                assert current is not None
                assert current.version == start_version
                assert current.heartbeat_at is not None
                assert current.model_call_count == 3
                assert current.tool_call_count == 6
                assert current.reported_total_tokens == 450
                assert seq_row is not None and seq_row.latest_seq == 14
                assert [row.sequence for row in ag_rows] == list(range(3, 15))
                assert await get_event_seq(db, run.id) == 14
        finally:
            await engine.dispose()

    asyncio.run(exercise())


async def exercise_approval_expiry(database_path: Path) -> None:
    """验证显式限期审批到期与运行终态在同一事务中更新。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{database_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            run = await create_run(db, 1)
            token = (await claim_run(db, run.id)).lease_token
            interrupt = await persist_interrupt(
                db,
                run.id,
                token,
                "checkpoint-1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "search", "call_id": "call-exp-1"}]},
            )
            interrupt_id = interrupt.id
            with pytest.raises(RunConflictError):
                await resume_interrupted_run(db, run.id)
        async with sessions.begin() as db:
            await db.execute(update(RunInterrupt).where(RunInterrupt.id == interrupt_id).values(expires_at=shanghai_now(naive=True) - timedelta(seconds=1)))
            assert await expire_interrupts(db) == 1
        async with sessions.begin() as db:
            assert (await db.get(RunInterrupt, interrupt_id)).state == InterruptState.EXPIRED
            timed_out = await get_owned_run(db, run.id, 1)
            assert timed_out.state == "timed_out" and timed_out.failure_code == "interrupt_expired"
            assert await expire_interrupts(db) == 0
    finally:
        await engine.dispose()


@pytest.mark.slow
def test_approval_expiry(tmp_path: Path) -> None:
    """运行审批到期与运行终态一致性测试。"""
    asyncio.run(exercise_approval_expiry(tmp_path / "approval-expiry.db"))


@pytest.mark.slow
def test_approval_wait_has_no_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """用户长时间未决定时保持待审批，且之后仍可批准并恢复。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'approval-no-deadline.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, require_mcp_approval=True)
                token = (await claim_run(db, run.id)).lease_token
                interrupt = await persist_interrupt(
                    db,
                    run.id,
                    token,
                    "checkpoint-no-deadline",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": "mcp:search", "call_id": "call-nodl-1"}]},
                )
                run_id, interrupt_id = run.id, interrupt.id
            future = shanghai_now(naive=True) + timedelta(days=365)
            monkeypatch.setattr(run_manager_module, "shanghai_now", lambda **kwargs: future)
            async with sessions.begin() as db:
                assert await expire_interrupts(db) == 0
                waiting = await db.get(AgentRun, run_id)
                pending = await db.get(RunInterrupt, interrupt_id)
                assert waiting is not None and waiting.state == RunState.INTERRUPTED
                assert pending is not None and pending.state == InterruptState.PENDING and pending.expires_at is None
                await resolve_interrupt(db, run_id, 1, "approve")
                resumed = await resume_interrupted_run(db, run_id)
                assert resumed.state == RunState.RUNNING
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.slow
def test_queue_wait_timeout(tmp_path: Path) -> None:
    """排队期限只约束尚未领取的运行，并生成可回放的单一终态。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'queue-timeout.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                due = await create_run(db, 1, request_key="due", max_queue_wait_seconds=30)
                active = await create_run(db, 1, max_queue_wait_seconds=30)
                cancelled = await create_run(db, 1, max_queue_wait_seconds=30)
                unlimited = await create_run(db, 1)
                assert due.queue_expires_at == due.create_time + timedelta(seconds=30)
                assert (await create_run(db, 1, request_key="due", max_queue_wait_seconds=30)).id == due.id
                with pytest.raises(RunConflictError):
                    await create_run(db, 1, request_key="due", max_queue_wait_seconds=60)
                for invalid in (0, 86401):
                    with pytest.raises(ValueError):
                        await create_run(db, 1, max_queue_wait_seconds=invalid)
                await claim_run(db, active.id)
                await request_cancel(db, cancelled.id, 1)
                ids = (due.id, active.id, cancelled.id)
            async with sessions.begin() as db:
                await db.execute(update(AgentRun).where(AgentRun.id.in_(ids)).values(queue_expires_at=shanghai_now(naive=True) - timedelta(seconds=1)))
            async with sessions.begin() as db:
                with pytest.raises(RunConflictError):
                    await claim_run(db, due.id)
                assert await expire_queued_runs(db) == 1
                assert await expire_queued_runs(db) == 0
            async with sessions.begin() as db:
                expired = await get_owned_run(db, due.id, 1)
                assert expired.state == "timed_out" and expired.failure_code == "queue_timeout"
                assert [(ev.state, ev.failure_code) for ev in await _state_events(db, due.id)] == [
                    ("queued", None),
                    ("timed_out", "queue_timeout"),
                ]
                assert (await get_owned_run(db, active.id, 1)).state == "running"
                assert (await get_owned_run(db, cancelled.id, 1)).state == "cancelled"
                assert (await get_owned_run(db, unlimited.id, 1)).state == "queued"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_run_queue ──


@pytest.mark.slow
def test_run_queue_queries_use_state_created_id_index(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'plan.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        captured: list[tuple[str, dict]] = []

        def _before_exec(_conn, _cursor, statement, parameters, _context, _executemany):
            upper = statement.lstrip().upper()
            if upper.startswith("SELECT") and "FROM yp_agent_run" in statement and "EXPLAIN" not in upper:
                captured.append((statement, parameters))

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
            try:
                queue = DatabaseRunQueue(sessions)
                await queue.claim_batch(5, include_approved=True)
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)

            assert len(captured) == 2
            async with engine.connect() as connection:
                for sql, params in captured:
                    plan_rows = (await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {sql}", params)).all()
                    details = " | ".join(str(row[-1]) for row in plan_rows)
                    assert "ix_yp_agent_run_state_created_id" in details, details
                    assert "USE TEMP B-TREE FOR ORDER BY" not in details, details
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.slow
def test_database_run_queue_batch_order_affinity_and_policy(tmp_path: Path) -> None:
    """DatabaseRunQueue 批量按 (create_time, id) 原子领取并遵守排重、过期过滤与调度钩子。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'queue.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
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
                        *(
                            AgentRunEventSequence(run_id=rid, latest_seq=1)
                            for rid in ("run-1-approved", "run-2-queued", "run-3-blocked-owner", "run-5-expired", "run-6-next")
                        ),
                    ],
                )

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
                run_hooks._RUN_DISPATCH_FILTERS.pop("test_block_owner_2", None)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_run_hooks ──


async def _setup_db(tmp_path: Path, name: str):
    """创建包含测试用户、供应商、模型和 Agent 的隔离 SQLite 会话工厂。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / name}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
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
                verified_capabilities=["text", "tools"],
                context_window=8192,
                creator_id=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(AgentConfig(id=1, owner_id=1, name="助手", default_model_id=1, system_prompt=""))
    return engine, sessions


@pytest.mark.slow
def test_custom_run_hooks_intercept_lifecycle_and_dispatch(tmp_path: Path) -> None:
    """自定义钩子可以独立挂载到领取、状态变更和调度过滤扩展点。"""

    async def exercise() -> None:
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
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == kept.id)
                    .values(state=RunState.QUEUED, lease_token=None, lease_expires_at=None, version=0)
                )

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
                    claimed.lease_token,
                    "cp-1",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": "t", "call_id": "call-t-1"}]},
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
            run_hooks._RUN_CLAIM_GUARDS.pop("test_custom", None)
            run_hooks._RUN_STATE_LISTENERS.pop("test_custom", None)
            run_hooks._RUN_DISPATCH_FILTERS.pop("test_custom", None)
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.slow
def test_delegation_hooks_handle_slots_and_dispatch(tmp_path: Path) -> None:
    """注册委派钩子后，同一父运行的并行子代理槽位上限与调度筛选保持完整。"""
    register_delegation_plugins()
    register_delegation_plugins()
    set_max_parallel_subagents(2)

    async def exercise() -> None:
        engine, sessions = await _setup_db(tmp_path, "delegation_hooks.db")
        try:
            lead_id = str(uuid4())
            async with sessions.begin() as db:
                common = dict(
                    model_id=1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                )
                p_runs = [
                    await create_run(
                        db,
                        1,
                        input_text="task",
                        thread_id=None,
                        parent_run_id=lead_id,
                        **common,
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
            set_max_parallel_subagents(4)
            await engine.dispose()

    asyncio.run(exercise())


def test_session_runs_is_reusable_without_api_layer() -> None:
    """服务层模块可直接导入 create_session_run 而不加载 FastAPI 接口模块。"""
    assert callable(create_session_run)


# ── AGUIEventBridge & emit_terminal_ag_ui_events ──


@pytest.mark.anyio
async def test_ag_ui_event_bridge_streams_native_events_and_links_terminal_message(tmp_path: Path) -> None:
    """AGUIEventBridge 经原生 AGUIEventStream 实时落库标准 AG-UI 1.0 事件，终态事务零重复绑定消息 ID。"""
    register_ag_ui_delivery_hook()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'bridge.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u", password="x", role="user", status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="hello")
            run.session_id = "bridge-session"
            await db.flush()
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            run_id, lease = run.id, claimed.lease_token

        bridge = AGUIEventBridge(
            sessions=sessions,
            run_id=run_id,
            thread_id="bridge-session",
            protocol_run_id=run_id,
            lease_token=lease,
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
        await bridge.push(
            FunctionToolResultEvent(part=ToolReturnPart(tool_name="read_file", content="ok", tool_call_id="tc-1"))
        )
        assert bridge.current_step_text == "最终回答"
        await bridge.close()

        async with sessions.begin() as db:
            await complete_run(db, run_id, lease, final_text="最终回答")

        async with sessions() as db:
            frames = await load_ag_ui_frames(db, run_id)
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
            msg = await db.scalar(
                select(AgentRunMessage).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.ASSISTANT)
            )
            assert msg is not None
            assert msg.ag_ui_message_id == text_starts[0]["messageId"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_emit_terminal_ag_ui_events_for_failed_and_cancelled_runs(tmp_path: Path) -> None:
    """验证 FAILED 发出 RUN_ERROR，CANCELLED 发出 RUN_FINISHED(cancelled) 且均通过官方 Schema 校验。"""
    register_ag_ui_delivery_hook()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'terminal.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            r_fail = await create_run(db, 1, input_text="will fail")
            c_fail = await claim_run(db, r_fail.id)
            assert c_fail.lease_token is not None
            await fail_run(db, r_fail.id, c_fail.lease_token, "model_error")

            r_cancel = await create_run(db, 1, input_text="will cancel")
            await request_cancel(db, r_cancel.id, 1)

        async with sessions() as db:
            fail_events = validate_frames(await load_ag_ui_frames(db, r_fail.id))
            assert fail_events[0]["type"] == "RUN_STARTED"
            assert fail_events[-1]["type"] == "RUN_ERROR"
            assert fail_events[-1]["code"] == "model_error"

            cancel_events = validate_frames(await load_ag_ui_frames(db, r_cancel.id))
            assert cancel_events[0]["type"] == "RUN_STARTED"
            assert cancel_events[-1]["type"] == "RUN_FINISHED"
            assert cancel_events[-1]["outcome"] == {"type": "cancelled"}
    finally:
        await engine.dispose()
