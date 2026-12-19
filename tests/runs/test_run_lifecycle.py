# -*- coding: utf-8 -*-
"""验证运行状态机、租约、取消与恢复、并发事件序号、审批到期与排队超时。"""

import asyncio
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from ag_ui.core import EventType
import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.security import build_execution_principal_from_run
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, RunInterrupt, RunStepSnapshot
from app.services.auth.approvals import build_action_binding_payload
from app.services.runtime.attempts import append_ag_ui_events, replay_ag_ui_events
from app.services.runtime.interrupts import persist_interrupt, resolve_interrupt
import app.services.runtime.lifecycle as run_manager_module
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    AttemptRef,
    RunConflictError,
    RunNotFoundError,
    acknowledge_cancel,
    attempt_from_run,
    create_run,
    expire_interrupts,
    expire_queued_runs,
    get_event_seq,
    get_owned_run,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runtime.recovery import recover_expired_runs
from app.services.runtime.steps import commit_run_step, record_run_usage
from app.services.runtime.streaming.ag_ui import load_ag_ui_frames, register_ag_ui_delivery_hook
from tests.support.ag_ui import validate_frames
from tests.support.v2 import create_test_sqlite_engine


async def _all_run_events(db, run_id: str) -> list[AgentRunEvent]:
    return list((await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id).order_by(AgentRunEvent.sequence))).all())


async def _state_events(db, run_id: str) -> list[AgentRunEvent]:
    return [ev for ev in await _all_run_events(db, run_id) if ev.event_type == RunEventType.STATE]


@pytest.mark.slow
@pytest.mark.anyio
async def test_run_lifecycle_and_replay(tmp_path: Path) -> None:
    """验证运行生命周期与标准 AG-UI 1.0 断线游标回放。"""
    register_ag_ui_delivery_hook()
    engine = create_test_sqlite_engine(tmp_path / "lifecycle.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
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
            attempt = attempt_from_run(claimed)
            wrong_attempt = AttemptRef(tenant_id=attempt.tenant_id, run_id=run_id, worker_id=attempt.worker_id, epoch=attempt.epoch, token="wrong-token")
            assert token and claimed.state == "running"
            with pytest.raises(RunConflictError):
                await claim_run(db, run_id)
            with pytest.raises(RunConflictError):
                await complete_run(db, run_id, wrong_attempt)
            with pytest.raises(RunConflictError):
                await append_ag_ui_events(
                    db,
                    run_id,
                    wrong_attempt,
                    [{"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "private"}],
                )
            await persist_interrupt(
                db,
                run_id,
                attempt,
                "checkpoint-1",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "name": "search",
                            "call_id": "call-search-1",
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed),
                                args={},
                                tool_name="search",
                            ),
                        }
                    ]
                },
            )
            paused = await get_owned_run(db, run_id, 1)
            assert paused.state == "interrupted" and paused.lease_token is None
            with pytest.raises(RunConflictError):
                await complete_run(db, run_id, attempt)
        async with sessions.begin() as db:
            with pytest.raises(RunConflictError):
                await resume_interrupted_run(db, run_id)
            assert (await resolve_interrupt(db, run_id, 1, "approve")).state == InterruptState.RESOLVED
            resumed = await resume_interrupted_run(db, run_id)
            assert resumed.thread_id == first.thread_id and resumed.lease_token != token
            resumed_attempt = attempt_from_run(resumed)
            db.add(
                RunStepSnapshot(
                    id="checkpoint-2",
                    tenant_id=resumed_attempt.tenant_id,
                    thread_id=resumed.thread_id,
                    run_id=run_id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    messages_json="[]",
                    message_refs_json=[],
                    state_json={},
                )
            )
            await commit_run_step(db, resumed_attempt, snapshot_id="checkpoint-2", expected_prev_checkpoint_id="checkpoint-1")
            await db.refresh(resumed)
            completed = await complete_run(db, run_id, resumed_attempt, checkpoint_id="checkpoint-2", final_text="完成")
            assert completed.state == "completed" and completed.checkpoint_id == "checkpoint-2"
            assert completed.active_thread_id is None
        async with sessions.begin() as db:
            state_evs = await _state_events(db, run_id)
            assert [ev.state for ev in state_evs] == ["queued", "running", "interrupted", "running", "completed"]
            frames = await load_ag_ui_frames(db, run_id)
            validated = validate_frames(frames)
            assert any(ev["type"] == "RUN_FINISHED" and ev.get("outcome", {}).get("type") == "interrupt" for ev in validated)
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
@pytest.mark.anyio
async def test_active_thread_unique_constraint(tmp_path: Path) -> None:
    """并发请求越过预检查后，数据库仍只允许一个活动运行占用线程。"""
    engine = create_test_sqlite_engine(tmp_path / "active-thread.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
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


@pytest.mark.slow
@pytest.mark.anyio
async def test_run_cancel_and_expired_lease(tmp_path: Path) -> None:
    """验证取消流程和进程遗留租约回收。"""
    register_ag_ui_delivery_hook()
    engine = create_test_sqlite_engine(tmp_path / "recovery.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            queued = await create_run(db, 1)
            active = await create_run(db, 1)
            lost = await create_run(db, 1)
            assert (await request_cancel(db, queued.id, 1)).state == "cancelled"
            active_attempt = attempt_from_run(await claim_run(db, active.id))
            lost_attempt = attempt_from_run(await claim_run(db, lost.id))
            assert (await request_cancel(db, active.id, 1)).state == "cancel_requested"
            assert (await acknowledge_cancel(db, active.id, active_attempt)).state == "cancelled"
        async with sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.id == lost.id).values(lease_expires_at=shanghai_now(naive=True) - timedelta(seconds=1)))
        async with sessions.begin() as db:
            assert await recover_expired_runs(db, max_recovery_attempts=0) == 1
            assert (await get_owned_run(db, lost.id, 1)).failure_code == "lease_expired"
            with pytest.raises(RunConflictError):
                await complete_run(db, lost.id, lost_attempt)
            state_evs = await _state_events(db, lost.id)
            assert [ev.state for ev in state_evs] == ["queued", "running", "failed"]
            assert state_evs[-1].failure_code == "lease_expired"
            frames = await load_ag_ui_frames(db, lost.id)
            validated = validate_frames(frames)
            assert validated[-1]["type"] == "RUN_ERROR"
            assert validated[-1]["code"] == "lease_expired"
            assert await recover_expired_runs(db, max_recovery_attempts=0) == 0
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_cancel_retries_heartbeat_version(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证心跳先推进版本号时取消仍能形成单个状态事件。"""
    engine = create_test_sqlite_engine(tmp_path / "cancel-race.db")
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


@pytest.mark.slow
@pytest.mark.anyio
async def test_run_atomic_submit_and_claim(tmp_path: Path) -> None:
    """验证提交回滚和并发领取不会产生重复执行意图。"""
    engine = create_test_sqlite_engine(tmp_path / "atomic.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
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


@pytest.mark.slow
@pytest.mark.anyio
async def test_concurrent_ag_ui_tool_events(tmp_path: Path) -> None:
    """验证并发 AG-UI 工具事件不会丢失或复用运行内序号。"""
    engine = create_test_sqlite_engine(tmp_path / "tool-events.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1)
            attempt = attempt_from_run(await claim_run(db, run.id))

        async def publish(idx: int) -> None:
            async with sessions.begin() as db:
                await append_ag_ui_events(
                    db,
                    run.id,
                    attempt,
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
            wrong_attempt = AttemptRef(tenant_id=attempt.tenant_id, run_id=run.id, worker_id=attempt.worker_id, epoch=attempt.epoch, token="wrong-token")
            with pytest.raises(RunConflictError):
                await append_ag_ui_events(
                    db,
                    run.id,
                    wrong_attempt,
                    [{"type": EventType.TOOL_CALL_END.value, "toolCallId": "call-bad"}],
                )
            await complete_run(db, run.id, attempt)
        async with sessions() as db:
            ag_rows = await replay_ag_ui_events(db, run.id)
            tool_starts = [row for row in ag_rows if row.event_type == EventType.TOOL_CALL_START.value]
            assert len(tool_starts) == 5
            assert [row.sequence for row in tool_starts] == [3, 4, 5, 6, 7]
            assert len({row.tool_call_id for row in tool_starts}) == 5
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_streaming_events_and_record_run_usage_do_not_conflict(tmp_path: Path) -> None:
    """验证批量 AG-UI 事件与 record_run_usage 统计累加不修改 AgentRun.version 且不与心跳冲突。"""
    engine = create_test_sqlite_engine(tmp_path / "stream-seq-race.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1)
            attempt = attempt_from_run(await claim_run(db, run.id))
            start_version = (await db.get(AgentRun, run.id)).version

        async def emit_batch(index: int) -> None:
            async with sessions.begin() as db:
                await append_ag_ui_events(
                    db,
                    run.id,
                    attempt,
                    [
                        {"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": f"p{index}-1"},
                        {"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": f"p{index}-2"},
                        {"type": EventType.REASONING_MESSAGE_CONTENT.value, "messageId": "r-1", "delta": f"r{index}"},
                    ],
                )

        async def accumulate_usage() -> None:
            async with sessions.begin() as db:
                await record_run_usage(
                    db,
                    run.id,
                    attempt,
                    model_calls_delta=1,
                    tool_calls_delta=2,
                    total_tokens_delta=150,
                )

        await asyncio.gather(
            *(emit_batch(i) for i in range(4)),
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


@pytest.mark.slow
@pytest.mark.anyio
async def test_approval_expiry(tmp_path: Path) -> None:
    """运行审批到期与运行终态一致性测试。"""
    engine = create_test_sqlite_engine(tmp_path / "approval-expiry.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1)
            attempt = attempt_from_run(await claim_run(db, run.id))
            interrupt = await persist_interrupt(
                db,
                run.id,
                attempt,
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
@pytest.mark.anyio
async def test_approval_wait_has_no_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """提问中断无默认超时上限（长时间未决仍可回答并恢复），工具审批中断同步绑定有效期并在有效期内可批准恢复。"""
    engine = create_test_sqlite_engine(tmp_path / "approval-no-deadline.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1, require_mcp_approval=True)
            claimed = await claim_run(db, run.id)
            attempt = attempt_from_run(claimed)
            interrupt = await persist_interrupt(
                db,
                run.id,
                attempt,
                "checkpoint-no-deadline",
                InterruptKind.USER_QUESTION,
                {"question": "请确认执行方案", "options": [{"label": "同意"}, {"label": "拒绝"}]},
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
            await resolve_interrupt(db, run_id, 1, "answer", answer={"selected": ["同意"]})
            resumed = await resume_interrupted_run(db, run_id)
            assert resumed.state == RunState.RUNNING
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_queue_wait_timeout(tmp_path: Path) -> None:
    """排队期限只约束尚未领取的运行，并生成可回放的单一终态。"""
    engine = create_test_sqlite_engine(tmp_path / "queue-timeout.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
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
