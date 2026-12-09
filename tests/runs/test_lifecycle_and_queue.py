# -*- coding: utf-8 -*-
"""验证运行状态机、租约、队列索引调度、生命周期钩子与域解耦。"""

import app.services.runs.lifecycle as run_manager_module
import asyncio
import os
import pytest
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from sqlalchemy import event, inspect, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallKind, RunEventType, RunRuntimeFailureReason, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.db.session import check_mapped_schema
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, AgentRunPublicHistory, RunInterrupt
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch, WorkspaceThread
from app.services.runs.events import RunningEventDraft, append_running_events, append_text_delta, append_tool_event, replay_events
from app.services.runs.hooks import (
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
    unregister_run_claim_guard,
    unregister_run_dispatch_filter,
    unregister_run_state_listener,
)
from app.services.runs.interrupts import persist_interrupt, resolve_interrupt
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
    recover_expired_runs,
    request_cancel,
    reserve_tool_call,
    resume_interrupted_run,
)
from app.services.runs.queries import load_run_calls
from app.services.runs.streaming import ag_ui as ag_ui_module
from app.services.runs.streaming.ag_ui import RunProjection, register_ag_ui_delivery_hook
from app.services.sessions.submission import create_session_run
from app.services.worker.dispatcher import DatabaseRunQueue, find_next_run
from app.services.workspace.hooks import register_workspace_run_hooks
from tests.support.paths import REPO_ROOT


# ── test_run_manager ──

async def exercise_run_manager(database_path: Path) -> None:
    """在独立数据库中验证状态转换、隔离和事件补发。"""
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
            with pytest.raises(RunNotFoundError):
                await replay_events(db, run_id, 2)
            claimed = await claim_run(db, run_id)
            token = claimed.lease_token
            assert token and claimed.state == "running"
            with pytest.raises(RunConflictError):
                await claim_run(db, run_id)
            with pytest.raises(RunConflictError):
                await complete_run(db, run_id, "wrong-token")
            with pytest.raises(RunConflictError):
                await append_text_delta(db, run_id, "wrong-token", "private")
            heartbeat = await heartbeat_run(db, run_id, token)
            assert heartbeat.version == 2
            await persist_interrupt(
                db,
                run_id,
                token,
                "checkpoint-1",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "name": "search",
                            "arguments_hash": "a" * 64,
                        },
                    ],
                },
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
            completed = await complete_run(db, run_id, resumed.lease_token, checkpoint_id="checkpoint-2")
            assert completed.state == "completed" and completed.checkpoint_id == "checkpoint-2"
            assert completed.active_thread_id is None
        async with sessions.begin() as db:
            events = await replay_events(db, run_id, 1, after=2, limit=20)
            assert [event.state for event in events] == ["interrupted", "running", "completed", "completed"]
            assert [event.sequence for event in events] == [3, 4, 5, 6]
            assert events[-1].event_type == "delivery_completed"
            assert await replay_events(db, run_id, 1, after=6) == []
            assert (await request_cancel(db, run_id, 1)).state == "completed"
            assert len((await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id))).all()) == 6
            next_run = await create_run(db, 1, thread_id=first.thread_id, model_id=7)
            assert next_run.id != first.id and next_run.thread_id == first.thread_id
            assert next_run.active_thread_id == first.thread_id
            with pytest.raises(RunConflictError):
                await create_run(db, 2, thread_id=first.thread_id)
    finally:
        await engine.dispose()


def test_heartbeat_survives_concurrent_text_event(tmp_path: Path) -> None:
    """文本事件推进版本后，有效租约仍应能够续期。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：文本事件推进版本后，有效租约仍应能够续期。"""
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
                assert stale.version == 1
                async with sessions.begin() as stream_db:
                    await append_text_delta(stream_db, run.id, token, "hello")
                renewed = await heartbeat_run(watcher_db, run.id, token)
                assert renewed.version == 2
                assert renewed.lease_token == token
                assert await get_event_seq(watcher_db, run.id) == 3
                await watcher_db.commit()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


async def exercise_cancel_and_recovery(database_path: Path) -> None:
    """验证取消确认、租约过期回收和旧执行器失效。"""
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
            events = await replay_events(db, lost.id, 1)
            assert [event.state for event in events] == ["queued", "running", "failed"]
            assert events[-1].failure_code == "lease_expired"
            assert await recover_expired_runs(db) == 0
    finally:
        await engine.dispose()


async def exercise_atomic_submit_and_claim(database_path: Path) -> None:
    """验证未提交的调度意图不会留下记录，竞争领取只成功一次。"""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{database_path}",
        connect_args={
            "timeout": 10,
        },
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
            """使用独立会话模拟一个执行器争抢任务。"""
            async with sessions.begin() as db:
                try:
                    await claim_run(db, run.id)
                    return "claimed"
                except RunConflictError:
                    return "conflict"

        outcomes = await asyncio.gather(try_claim(), try_claim())
        assert sorted(outcomes) == ["claimed", "conflict"]
        async with sessions.begin() as db:
            assert [event.state for event in await replay_events(db, run.id, 1)] == ["queued", "running"]
    finally:
        await engine.dispose()


async def exercise_concurrent_tool_events(database_path: Path) -> None:
    """验证并发工具事件共享运行内连续游标且受租约约束。"""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{database_path}",
        connect_args={
            "timeout": 10,
        },
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            run = await create_run(db, 1)
            token = (await claim_run(db, run.id)).lease_token

        async def publish() -> None:
            """使用独立事务追加一个脱敏工具开始事件。"""
            async with sessions.begin() as db:
                await append_tool_event(db, run.id, token, "tool_started", str(uuid4()), "echo_approved")

        await asyncio.gather(*(publish() for _ in range(5)))
        async with sessions.begin() as db:
            with pytest.raises(RunConflictError):
                await append_tool_event(db, run.id, "wrong-token", "tool_completed", str(uuid4()), "echo_approved")
            await complete_run(db, run.id, token)
        async with sessions() as db:
            events = await replay_events(db, run.id, 1)
            assert [event.sequence for event in events] == list(range(1, 10))
            assert [event.event_type for event in events[2:7]] == ["tool_started"] * 5
            assert len({event.tool_call_id for event in events[2:7]}) == 5
    finally:
        await engine.dispose()


def test_run_lifecycle_and_replay(tmp_path: Path) -> None:
    """验证运行生命周期与断线游标回放。"""
    asyncio.run(exercise_run_manager(tmp_path / "lifecycle.db"))


def test_active_thread_unique_constraint(tmp_path: Path) -> None:
    """并发请求越过预检查后，数据库仍只允许一个活动运行占用线程。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：并发请求越过预检查后，数据库仍只允许一个活动运行占用线程。"""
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


def test_run_cancel_and_expired_lease(tmp_path: Path) -> None:
    """验证取消流程和进程遗留租约回收。"""
    asyncio.run(exercise_cancel_and_recovery(tmp_path / "recovery.db"))


def test_cancel_retries_heartbeat_version(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证心跳先推进版本号时取消仍能形成单个状态事件。"""

    async def exercise() -> None:
        """在独立事务中模拟取消与租约心跳竞争。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cancel-race.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        original_change_state = run_manager_module.transition_run_state
        attempts = 0

        async def racing_change_state(db, run, state, **kwargs):
            """第一次取消写入前模拟已有心跳推进版本号。"""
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
                events = await replay_events(db, run.id, 1)
                assert [event.state for event in events] == ["queued", "running", "cancel_requested"]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_run_atomic_submit_and_claim(tmp_path: Path) -> None:
    """验证提交回滚和并发领取不会产生重复执行意图。"""
    asyncio.run(exercise_atomic_submit_and_claim(tmp_path / "atomic.db"))


def test_concurrent_tool_events(tmp_path: Path) -> None:
    """验证并发工具事件不会丢失或复用运行内序号。"""
    asyncio.run(exercise_concurrent_tool_events(tmp_path / "tool-events.db"))


def test_streaming_events_do_not_conflict_with_agent_run_updates(tmp_path: Path) -> None:
    """验证批量流式事件仅推进独立序列表，不修改 AgentRun 版本号且不与心跳/工具计数冲突。"""

    async def exercise() -> None:
        """在并发事务中交叉写入批量文本事件、心跳和工具计数。"""
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'stream-seq-race.db'}",
            connect_args={
                "timeout": 10,
            },
        )
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1)
                token = (await claim_run(db, run.id)).lease_token
                start_version = (await db.get(AgentRun, run.id)).version

            async def emit_batch(index: int) -> None:
                """使用独立事务批量写入三条运行中文本增量。"""
                async with sessions.begin() as db:
                    await append_running_events(
                        db,
                        run.id,
                        token,
                        [
                            RunningEventDraft(event_type="text_delta", content=f"p{index}-1"),
                            RunningEventDraft(event_type="text_delta", content=f"p{index}-2"),
                            RunningEventDraft(event_type="reasoning_delta", content=f"r{index}"),
                        ],
                    )

            async def bump_heartbeat() -> None:
                """使用独立事务执行心跳续租。"""
                async with sessions.begin() as db:
                    await heartbeat_run(db, run.id, token)

            async def count_tool() -> None:
                """使用独立事务递增工具调用计数。"""
                async with sessions.begin() as db:
                    await reserve_tool_call(db, run.id, token)

            await asyncio.gather(
                *(emit_batch(i) for i in range(4)),
                *(bump_heartbeat() for _ in range(2)),
                *(count_tool() for _ in range(3)),
            )
            async with sessions() as db:
                current = await db.get(AgentRun, run.id)
                seq_row = await db.get(AgentRunEventSequence, run.id)
                events = await replay_events(db, run.id, 1, limit=50)
                assert current.version == start_version + 2
                assert current.tool_call_count == 3
                assert seq_row is not None and seq_row.latest_seq == 14
                assert [event.sequence for event in events] == list(range(1, 15))
                assert await get_event_seq(db, run.id) == 14
        finally:
            await engine.dispose()

    asyncio.run(exercise())


async def exercise_approval_expiry(database_path: Path) -> None:
    """验证显式限期的兼容审批到期与运行终态在同一事务中更新。"""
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
                {
                    "actions": [
                        {
                            "name": "search",
                            "arguments_hash": "a" * 64,
                        },
                    ],
                },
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


def test_approval_expiry(tmp_path: Path) -> None:
    """运行审批到期与运行终态一致性测试。"""
    asyncio.run(exercise_approval_expiry(tmp_path / "approval-expiry.db"))


def test_approval_wait_has_no_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """用户长时间未决定时保持待审批，且之后仍可批准并恢复。"""
    async def exercise() -> None:
        """模拟等待一年后回收巡检与用户批准，覆盖真实审批状态转换。"""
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
                    {
                        "actions": [
                            {
                                "name": "mcp:search",
                                "arguments_hash": "a" * 64,
                            },
                        ],
                    },
                )
                run_id, interrupt_id = run.id, interrupt.id
            future = shanghai_now(naive=True) + timedelta(days=365)
            monkeypatch.setattr(run_manager_module, "shanghai_now", lambda **kwargs: future)
            async with sessions.begin() as db:
                assert await expire_interrupts(db) == 0
                waiting = await db.get(AgentRun, run_id)
                pending = await db.get(RunInterrupt, interrupt_id)
                assert waiting.state == RunState.INTERRUPTED
                assert pending.state == InterruptState.PENDING and pending.expires_at is None
                await resolve_interrupt(db, run_id, 1, "approve")
                resumed = await resume_interrupted_run(db, run_id)
                assert resumed.state == RunState.RUNNING
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_queue_wait_timeout(tmp_path: Path) -> None:
    """排队期限只约束尚未领取的运行，并生成可回放的单一终态。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：排队期限只约束尚未领取的运行，并生成可回放的单一终态。"""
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
                assert [(event.state, event.failure_code) for event in await replay_events(db, due.id, 1)] == [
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

"""Run 队列复合索引、EXPLAIN 计划、批量领取与 SchedulingPolicy 回归测试。"""





class _OwnerBlockPolicy:
    """屏蔽指定用户的测试调度策略。"""

    def __init__(self, blocked_owner_id: int) -> None:
        self._owner_id = blocked_owner_id

    def blocked_predicate(self):
        return AgentRun.owner_id == self._owner_id


def test_run_queue_queries_use_state_created_id_index(tmp_path: Path) -> None:

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'plan.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        captured: list[tuple[str, dict]] = []

        def _before_exec(_conn, _cursor, statement, parameters, _context, _executemany):
            if "FROM yp_agent_run" in statement and "EXPLAIN" not in statement:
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


def test_database_run_queue_batch_order_affinity_and_policy(tmp_path: Path) -> None:
    """DatabaseRunQueue 批量按 (create_time, id) 领取并遵守排重、租期、前置、Worker 亲和与调度策略。"""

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
                        AgentRun(
                            id="run-7-waiting-pred",
                            owner_id=1,
                            thread_id="t7",
                            state=RunState.QUEUED,
                            workspace_predecessor_id="run-2-queued",
                            create_time=base_time + timedelta(seconds=7),
                        ),
                    ],
                )

            queue = DatabaseRunQueue(sessions, policies=[_OwnerBlockPolicy(2)])
            batch = await queue.claim_batch(10, include_approved=True)
            assert batch == [
                ("run-1-approved", RunState.INTERRUPTED),
                ("run-2-queued", RunState.QUEUED),
                ("run-6-next", RunState.QUEUED),
            ]
            limited = await queue.claim_batch(
                2,
                include_approved=False,
                exclude_ids={"run-2-queued"},
            )
            assert limited == [("run-6-next", RunState.QUEUED)]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_alembic_migration_086_adds_and_drops_queue_index(tmp_path: Path) -> None:
    """迁移 086 能干净往返创建与删除 ix_yp_agent_run_state_created_id 并通过模型一致性检查。"""
    database = tmp_path / "migration-086.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(database)})
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def index_names() -> set[str]:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                return await connection.run_sync(
                    lambda sync_conn: {item["name"] for item in inspect(sync_conn).get_indexes("yp_agent_run")},
                )
        finally:
            await engine.dispose()

    async def verify_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    migrate("upgrade", "head")
    assert "ix_yp_agent_run_state_created_id" in asyncio.run(index_names())
    migrate("check")
    asyncio.run(verify_schema())
    migrate("downgrade", "085")
    assert "ix_yp_agent_run_state_created_id" not in asyncio.run(index_names())
    migrate("upgrade", "head")
    assert "ix_yp_agent_run_state_created_id" in asyncio.run(index_names())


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
                kind="ollama",
                base_url="http://127.0.0.1:11434/v1",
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
                capabilities=["text", "tools"],
                verified_capabilities=["text", "tools"],
                context_window=8192,
                creator_id=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(AgentConfig(id=1, owner_id=1, name="助手", default_model_id=1, system_prompt=""))
    return engine, sessions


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

            candidate = await find_next_run(sessions, include_approved=False)
            assert candidate == (kept.id, RunState.QUEUED)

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
                    {"actions": [{"name": "t", "arguments_hash": "a" * 64}]},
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
            unregister_run_claim_guard("test_custom")
            unregister_run_state_listener("test_custom")
            unregister_run_dispatch_filter("test_custom")
            await engine.dispose()

    asyncio.run(exercise())


def test_workspace_hooks_handle_slots_dispatch_and_cascade(tmp_path: Path) -> None:
    """注册工作区钩子后，并发上限、调度筛选和串行失败级联行为保持完整。"""
    register_workspace_run_hooks()
    register_workspace_run_hooks()

    async def exercise() -> None:
        engine, sessions = await _setup_db(tmp_path, "workspace_hooks.db")
        try:
            thread_id = str(uuid4())
            s1, s2, s3 = str(uuid4()), str(uuid4()), str(uuid4())
            t1, t2, t3 = str(uuid4()), str(uuid4()), str(uuid4())
            async with sessions.begin() as db:
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="主对话", version=1))
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp",
                        mode="collaborate",
                        message="问题",
                        coordination=WorkspaceCoordination.PENDING,
                    ),
                )
                for sid, ckpt_thread in ((s1, t1), (s2, t2), (s3, t3)):
                    db.add(
                        AgentSession(
                            id=sid,
                            workspace_thread_id=thread_id,
                            workspace_turn=1,
                            owner_id=1,
                            agent_id=1,
                            thread_id=ckpt_thread,
                            title="成员",
                            model_id=1,
                        ),
                    )
                await db.flush()
                common = dict(
                    model_id=1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                )
                r1 = await create_run(db, 1, session_id=s1, input_text="t1", thread_id=t1, **common)
                r2 = await create_run(db, 1, session_id=s2, input_text="t2", thread_id=t2, **common)
                r3 = await create_run(db, 1, session_id=s3, input_text="t3", thread_id=t3, **common)
                r1.workspace_step = 1
                r2.workspace_step = 2
                r3.workspace_step = 3
                r2.workspace_predecessor_id = r1.id
                r3.workspace_predecessor_id = r2.id

            async with sessions.begin() as db:
                claimed_1 = await claim_run(db, r1.id)

            with pytest.raises(RunConflictError, match="前置任务尚未完成"):
                async with sessions.begin() as db:
                    await claim_run(db, r2.id)

            async with sessions.begin() as db:
                await fail_run(db, r1.id, claimed_1.lease_token, failure_code="model_error")

            async with sessions() as db:
                rows = (await db.scalars(select(AgentRun).where(AgentRun.id.in_((r1.id, r2.id, r3.id))))).all()
                by_id = {item.id: item for item in rows}
                assert by_id[r1.id].state == RunState.FAILED
                assert by_id[r2.id].state == RunState.CANCELLED
                assert by_id[r2.id].failure_code == RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED
                assert by_id[r3.id].state == RunState.CANCELLED
                assert by_id[r3.id].failure_code == RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED

            assert await find_next_run(sessions, include_approved=False) is None

            thread_b = str(uuid4())
            p_sessions = [(str(uuid4()), str(uuid4())) for _ in range(3)]
            async with sessions.begin() as db:
                db.add(WorkspaceThread(id=thread_b, owner_id=1, title="并发轮次", version=1))
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_b,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp-b",
                        mode="collaborate",
                        message="并发问题",
                        coordination=WorkspaceCoordination.PENDING,
                    ),
                )
                for sid, ckpt_thread in p_sessions:
                    db.add(
                        AgentSession(
                            id=sid,
                            workspace_thread_id=thread_b,
                            workspace_turn=1,
                            owner_id=1,
                            agent_id=1,
                            thread_id=ckpt_thread,
                            title="并发成员",
                            model_id=1,
                        ),
                    )
                await db.flush()
                p_runs = [
                    await create_run(db, 1, session_id=sid, input_text="task", thread_id=ckpt_thread, **common)
                    for sid, ckpt_thread in p_sessions
                ]
            async with sessions.begin() as db:
                await claim_run(db, p_runs[0].id)
                await claim_run(db, p_runs[1].id)
                with pytest.raises(RunConflictError, match="工作区协作执行槽已满"):
                    await claim_run(db, p_runs[2].id)
            assert await find_next_run(sessions, include_approved=False) is None
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_session_runs_is_reusable_without_api_layer() -> None:
    """服务层模块可直接导入 create_session_run 而不加载 FastAPI 接口模块。"""
    assert callable(create_session_run)


# ── test_runs_domain_decoupling ──

def test_complete_run_projects_terminal_history_in_single_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.runs.events import append_text_delta

    register_ag_ui_delivery_hook()
    projection_calls = 0
    original_load = ag_ui_module.load_projection

    async def counted_load(*args, **kwargs):
        nonlocal projection_calls
        projection_calls += 1
        return await original_load(*args, **kwargs)

    monkeypatch.setattr(ag_ui_module, "load_projection", counted_load)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'single_pass.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="x", role="user", status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="hello")
                claimed = await claim_run(db, run.id)
                await append_text_delta(db, run.id, claimed.lease_token, "final answer")
                await complete_run(db, run.id, claimed.lease_token, final_text="final answer")
            assert projection_calls == 1
            async with sessions() as db:
                msg = await db.scalar(
                    select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT)
                )
                cached = await db.get(AgentRunPublicHistory, run.id)
                assert msg is not None and msg.ag_ui_message_id
                assert cached is not None
                assistant_ids = [item["id"] for item in cached.messages if item.get("role") == "assistant"]
                assert msg.ag_ui_message_id in assistant_ids
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_ag_ui_projection_normalizes_naive_and_utc_timestamps() -> None:
    run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), state=RunState.RUNNING, version=1)
    naive_shanghai = datetime(2026, 12, 9, 10, 0, 0)
    aware_utc = datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc)
    proj_naive = RunProjection(run)
    proj_utc = RunProjection(run)
    ev_naive = AgentRunEvent(run_id=run.id, sequence=1, protocol_version=1, event_type=RunEventType.STATE, state=RunState.QUEUED, create_time=naive_shanghai)
    ev_utc = AgentRunEvent(run_id=run.id, sequence=1, protocol_version=1, event_type=RunEventType.STATE, state=RunState.QUEUED, create_time=aware_utc)
    frames_naive = proj_naive.feed(ev_naive)
    frames_utc = proj_utc.feed(ev_utc)
    assert frames_naive[0]["event"]["timestamp"] == frames_utc[0]["event"]["timestamp"]


def test_public_call_identity_reads_recorded_metadata_without_name_guessing(tmp_path: Path) -> None:
    from app.services.runs.events import append_tool_event, resolve_public_call_identity

    assert resolve_public_call_identity("read_workspace_file", {"call_kind": "tool", "display_name": "读取工作区文件"}) == (
        RunCallKind.TOOL,
        "读取工作区文件",
    )
    assert resolve_public_call_identity("mcp_4_list_tickets", None) == (RunCallKind.TOOL, "mcp_4_list_tickets")
    assert resolve_public_call_identity("user_tool_8_calc", None) == (RunCallKind.TOOL, "user_tool_8_calc")
    assert resolve_public_call_identity("mcp_4_list_tickets", {"call_kind": "mcp", "display_name": "工单列表"}) == (
        RunCallKind.MCP,
        "工单列表",
    )

    run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), state=RunState.RUNNING, version=1)
    proj = RunProjection(run)
    proj.start()
    proj.activity(str(uuid4()), "mcp_4_list_tickets", "running", call_kind="mcp", display_name="工单列表")
    activity_frame = next(frame for frame in proj.output if frame["event"]["type"] == "ACTIVITY_SNAPSHOT")
    assert activity_frame["event"]["content"]["kind"] == "mcp"
    assert activity_frame["event"]["content"]["name"] == "工单列表"

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'calls_ssot.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="x", role="user", status=1, is_deleted=0))
                created = await create_run(db, 1, input_text="hi")
                claimed = await claim_run(db, created.id)
                call_id = str(uuid4())
                await append_tool_event(
                    db,
                    created.id,
                    claimed.lease_token,
                    RunEventType.TOOL_STARTED,
                    call_id,
                    "mcp_4_list_tickets",
                    call_kind=RunCallKind.MCP,
                    display_name="工单列表",
                )
            async with sessions() as db:
                calls = await load_run_calls(db, 1, [created.id])
                assert calls[created.id][0].name == "工单列表"
                assert calls[created.id][0].kind == RunCallKind.MCP
        finally:
            await engine.dispose()

    asyncio.run(exercise())
