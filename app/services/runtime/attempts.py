# -*- coding: utf-8 -*-
"""Attempt 执行权五元组 CAS 围栏、认领/排空/失联接管、根任务累计预算账本、PostCommitSignals 与事件落盘。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
from types import EllipsisType
from typing import Any
from uuid import uuid4

from ag_ui.core import EventType
from sqlalchemy import and_, case, event, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement, Select

from app.core.concurrency import RootBudgetSnapshot
from app.core.enums.run import (
    InterruptKind,
    RunEventType,
    RunExecutionPhase,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.execution import (
    TERMINAL_STATES as TERMINAL_STATES,
    AttemptRef as AttemptRef,
    attempt_fencing_predicates,
    attempt_from_run as attempt_from_run,
)
from app.core.settings import RunRuntimeSettings, WorkerSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
from app.models.auth import AuditEvent
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import (
    AgentRun,
    AgentRunEvent,
    AgentRunEventSequence,
    RunStepSnapshot,
    RunToolAction,
    RunWorkerHeartbeat,
)
from app.schemas.task_list import reconcile_task_list_for_terminal_state
from app.services.runtime.contracts import (
    STEP_CURSOR_VERSION as STEP_CURSOR_VERSION,
    CursorPhase as CursorPhase,
    LeaseMonitorError as LeaseMonitorError,
    RootBudgetExceededError as RootBudgetExceededError,
    RunConflictError as RunConflictError,
    RunNotFoundError as RunNotFoundError,
    StepCursor as StepCursor,
    UnsupportedCursorVersionError as UnsupportedCursorVersionError,
    decode_step_cursor_payload as decode_step_cursor_payload,
    iter_run_claim_guards,
    iter_run_state_listeners,
)
from app.services.runtime.streaming.bus import (
    bump_blackboard_scopes,
    notify_run_cancel,
    notify_run_event as notify_run_event,
    notify_worker_wakeup,
)

MAX_DRAIN_REQUEUE_COUNT = 3
DRAIN_REQUEUE_REASON = "worker_drain"
FAILOVER_REQUEUE_REASON = "worker_failover"


ALLOWED_TRANSITIONS = {
    RunState.QUEUED: frozenset({RunState.RUNNING, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.RUNNING: frozenset({RunState.QUEUED, RunState.INTERRUPTED, RunState.COMPLETED, RunState.FAILED, RunState.CANCEL_REQUESTED, RunState.TIMED_OUT}),
    RunState.INTERRUPTED: frozenset({RunState.RUNNING, RunState.COMPLETED, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.CANCEL_REQUESTED: frozenset({RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT}),
}




async def get_event_seq(db: AsyncSession, run_id: str) -> int:
    latest = await db.scalar(select(AgentRunEventSequence.latest_seq).where(AgentRunEventSequence.run_id == run_id))
    return int(latest) if latest is not None else 0


async def get_event_seqs(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEventSequence.run_id, AgentRunEventSequence.latest_seq).where(AgentRunEventSequence.run_id.in_(unique_ids)),
        )
    ).all()
    return {run_id: int(latest_seq) for run_id, latest_seq in rows}


async def allocate_event_sequences(db: AsyncSession, run_id: str, count: int = 1) -> int:
    if count < 1:
        raise ValueError("事件序号分配数量必须大于零")
    end_seq = await db.scalar(
        update(AgentRunEventSequence)
        .where(AgentRunEventSequence.run_id == run_id)
        .values(latest_seq=AgentRunEventSequence.latest_seq + count)
        .returning(AgentRunEventSequence.latest_seq)
        .execution_options(synchronize_session=False),
    )
    if end_seq is None:
        raise RunConflictError("运行事件序列不存在")
    return int(end_seq) - count + 1


def mint_lease_token(lease_epoch: int) -> str:
    """生成内嵌单调 lease_epoch 前缀的 36 字符以内执行令牌，作为统一 CAS 写围栏。"""
    prefix = f"{max(0, int(lease_epoch))}:"
    hex_len = min(28, max(1, 36 - len(prefix)))
    return f"{prefix}{uuid4().hex[:hex_len]}"


def decode_step_cursor(snapshot: RunStepSnapshot) -> StepCursor:
    """单一游标解码器：存在 cursor 时严格校验版本（未知版本失败关闭）；缺失 cursor 时按节点名映射。"""
    return decode_step_cursor_payload(
        snapshot.state_json if isinstance(snapshot.state_json, Mapping) else None,
        node_name=snapshot.node_name,
        pending_interrupt_json=snapshot.pending_interrupt_json if isinstance(snapshot.pending_interrupt_json, Mapping) else None,
    )


def attempt_where_clauses(attempt: AttemptRef) -> tuple[ColumnElement[bool], ...]:
    return attempt_fencing_predicates(AgentRun, attempt)


async def db_shanghai_now(db: AsyncSession) -> datetime:
    """PostgreSQL 方言下读取服务端事务时钟并按 ShanghaiDateTime 归一化，消除多容器宿主机 NTP 墙钟漂移。"""
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        server_ts = await db.scalar(select(func.now()))
        if isinstance(server_ts, datetime):
            normalized = shanghai_datetime(server_ts, naive=True)
            if normalized is not None:
                return normalized
    return shanghai_now(naive=True)


def build_orphaned_run_candidates_query(
    *,
    now: datetime,
    stale_seconds: int,
    limit: int,
    states: Sequence[str] = (RunState.RUNNING, RunState.CANCEL_REQUESTED),
) -> Select[Any]:
    """构造失联/超限运行候选查询（条件 A Worker 失联或退出 / 条件 B 取消宽限超期 / 条件 C 无 worker_id 兜底租约超期）。"""
    stale_cutoff = now - timedelta(seconds=max(1, int(stale_seconds)))
    cond_worker_lost = and_(
        AgentRun.worker_id.is_not(None),
        or_(
            RunWorkerHeartbeat.id.is_(None),
            RunWorkerHeartbeat.stopped_at.is_not(None),
            RunWorkerHeartbeat.last_seen_at <= stale_cutoff,
        ),
    )
    cond_cancel_grace_expired = and_(
        AgentRun.state == RunState.CANCEL_REQUESTED,
        AgentRun.cancel_deadline_at.is_not(None),
        AgentRun.cancel_deadline_at <= now,
    )
    cond_fallback_lease_expired = and_(
        AgentRun.worker_id.is_(None),
        AgentRun.lease_expires_at.is_not(None),
        AgentRun.lease_expires_at <= now,
    )
    return (
        select(AgentRun)
        .outerjoin(RunWorkerHeartbeat, RunWorkerHeartbeat.id == AgentRun.worker_id)
        .where(
            AgentRun.is_deleted == 0,
            AgentRun.state.in_(tuple(states)),
            or_(cond_worker_lost, cond_cancel_grace_expired, cond_fallback_lease_expired),
        )
        .order_by(AgentRun.heartbeat_at.asc(), AgentRun.id.asc())
        .limit(limit)
    )


def interrupt_kind_to_execution_phase(interrupt_kind: InterruptKind | str | None) -> str:
    kind_str = str(interrupt_kind) if interrupt_kind is not None else ""
    if kind_str == InterruptKind.DELEGATION.value:
        return RunExecutionPhase.WAITING_SUBAGENTS.value
    if kind_str in ("timer", "external_event"):
        return RunExecutionPhase.SLEEPING.value
    return RunExecutionPhase.WAITING_HUMAN.value


@dataclass(frozen=True, slots=True)
class PostCommitSignals:
    """事务提交后需异步推送的强类型信号集合（流事件通知、Worker 唤醒、实时取消、黑板修订号）。"""

    notifications: dict[str, bool] = field(default_factory=dict)
    wakeups: tuple[str, ...] = ()
    cancels: tuple[str, ...] = ()
    blackboard_scopes: tuple[tuple[str | None, str | None], ...] = ()

    def __bool__(self) -> bool:
        return bool(self.notifications or self.wakeups or self.cancels or self.blackboard_scopes)


@dataclass(slots=True)
class _PendingSignalFrame:
    notifications: dict[str, bool] = field(default_factory=dict)
    wakeups: list[str] = field(default_factory=list)
    cancels: list[str] = field(default_factory=list)
    blackboard_scopes: list[tuple[str | None, str | None]] = field(default_factory=list)

    def merge_from(self, other: "_PendingSignalFrame") -> None:
        for rid, is_terminal in other.notifications.items():
            self.notifications[rid] = self.notifications.get(rid, False) or is_terminal
        for reason in other.wakeups:
            if reason and reason not in self.wakeups:
                self.wakeups.append(reason)
        for rid in other.cancels:
            if rid and rid not in self.cancels:
                self.cancels.append(rid)
        for scope in other.blackboard_scopes:
            if scope not in self.blackboard_scopes:
                self.blackboard_scopes.append(scope)


def _ensure_post_commit_signal_hooks(db: AsyncSession) -> None:
    if db.info.get("_run_signals_hooked"):
        return
    sync_session = getattr(db, "sync_session", None)
    if sync_session is None:
        return
    db.info["_run_signals_hooked"] = True

    def _on_after_commit(session: Any) -> None:
        session.info["_run_signals_last_tx_committed"] = True

    def _on_after_rollback(session: Any) -> None:
        session.info["_run_signals_last_tx_committed"] = False

    def _on_after_transaction_end(session: Any, transaction: Any) -> None:
        frames: dict[int, _PendingSignalFrame] = session.info.setdefault("_post_commit_signal_frames", {})
        budget_frames: dict[int, _PendingBudgetOpFrame] = session.info.setdefault("_pending_budget_op_frames", {})
        committed = bool(session.info.pop("_run_signals_last_tx_committed", False))
        tx_id = id(transaction)
        if not committed:
            frames.pop(tx_id, None)
            budget_frames.pop(tx_id, None)
            if not getattr(transaction, "nested", False) and getattr(transaction, "parent", None) is None:
                frames.clear()
                budget_frames.clear()
            return
        frame = frames.pop(tx_id, None)
        b_frame = budget_frames.pop(tx_id, None)
        is_nested = bool(getattr(transaction, "nested", False))
        parent = getattr(transaction, "parent", None) if is_nested else None
        target_key = id(parent) if parent is not None else 0
        if frame is not None:
            frames.setdefault(target_key, _PendingSignalFrame()).merge_from(frame)
        if b_frame is not None:
            if is_nested:
                budget_frames.setdefault(target_key, _PendingBudgetOpFrame()).merge_from(b_frame)
            else:
                _commit_budget_op_frame(b_frame)

    event.listen(sync_session, "after_commit", _on_after_commit)
    event.listen(sync_session, "after_rollback", _on_after_rollback)
    event.listen(sync_session, "after_transaction_end", _on_after_transaction_end)


def _current_signal_frame(db: AsyncSession) -> _PendingSignalFrame:
    _ensure_post_commit_signal_hooks(db)
    sync_session = getattr(db, "sync_session", None)
    tx = (
        (sync_session.get_nested_transaction() or sync_session.get_transaction())
        if sync_session is not None
        else None
    )
    frame_key = id(tx) if tx is not None else 0
    frames: dict[int, _PendingSignalFrame] = db.info.setdefault("_post_commit_signal_frames", {})
    return frames.setdefault(frame_key, _PendingSignalFrame())


def queue_run_notification(db: AsyncSession, run_id: str, *, terminal: bool = False) -> None:
    if not run_id:
        return
    frame = _current_signal_frame(db)
    frame.notifications[run_id] = frame.notifications.get(run_id, False) or bool(terminal)


def queue_worker_wakeup(db: AsyncSession, reason: str = "run_ready") -> None:
    """记录事务提交后需唤醒空闲 Worker 的可认领事件原因（回滚自动丢弃）。"""
    if not reason:
        return
    frame = _current_signal_frame(db)
    if reason not in frame.wakeups:
        frame.wakeups.append(reason)


def queue_run_cancel_signal(db: AsyncSession, run_id: str) -> None:
    """记录事务提交后需向持有租约的 Worker 广播的实时取消信号（回滚自动丢弃）。"""
    if not run_id:
        return
    frame = _current_signal_frame(db)
    if run_id not in frame.cancels:
        frame.cancels.append(run_id)


def queue_blackboard_revision(
    db: AsyncSession,
    *,
    session_id: str | None = None,
    project_id: str | None = None,
) -> None:
    """记录事务提交后需递增的黑板修订号作用域（回滚自动丢弃，避免未提交态提前推进修订号）。"""
    cleaned_sid = (session_id or "").strip() or None
    cleaned_pid = (project_id or "").strip() or None
    if cleaned_sid is None and cleaned_pid is None:
        return
    scope = (cleaned_sid, cleaned_pid)
    frame = _current_signal_frame(db)
    if scope not in frame.blackboard_scopes:
        frame.blackboard_scopes.append(scope)


def clear_post_commit_signals(db: AsyncSession) -> None:
    """显式清空当前会话上所有未提交或未刷出的后置信号。"""
    db.info.pop("_post_commit_signal_frames", None)


def pop_post_commit_signals(db: AsyncSession) -> PostCommitSignals:
    """提取并清空当前会话已登记的后置信号（提交前回滚的事务帧已被钩子自动清除）。"""
    frames: dict[int, _PendingSignalFrame] = db.info.pop("_post_commit_signal_frames", {})
    if not frames:
        return PostCommitSignals()
    merged = _PendingSignalFrame()
    for frame in frames.values():
        merged.merge_from(frame)
    return PostCommitSignals(
        notifications=dict(merged.notifications),
        wakeups=tuple(merged.wakeups),
        cancels=tuple(merged.cancels),
        blackboard_scopes=tuple(merged.blackboard_scopes),
    )


async def _dispatch_control_signals(signals: PostCommitSignals) -> None:
    for session_id, project_id in signals.blackboard_scopes:
        await bump_blackboard_scopes(
            session_id=session_id,
            project_id=project_id,
        )
    for rid in signals.cancels:
        await notify_run_cancel(rid)
    for reason in signals.wakeups:
        await notify_worker_wakeup(reason)


async def flush_post_commit_signals(
    sessions: async_sessionmaker[AsyncSession],
    signals: PostCommitSignals
) -> None:
    """在事务提交后推送运行通知、黑板修订号、实时取消信号与按需 Worker 唤醒。"""
    if not signals:
        return
    if signals.notifications:
        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with system_cross_tenant_scope("flush_post_commit_signals"):
                async with sessions() as db:
                    seqs = await get_event_seqs(db, list(signals.notifications))
        else:
            async with sessions() as db:
                seqs = await get_event_seqs(db, list(signals.notifications))
        for rid, is_terminal in signals.notifications.items():
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_terminal)
    await _dispatch_control_signals(signals)


async def drain_run_notifications(db: AsyncSession) -> None:
    signals = pop_post_commit_signals(db)
    if not signals:
        return
    if signals.notifications:
        seqs = await get_event_seqs(db, list(signals.notifications))
        for rid, is_terminal in signals.notifications.items():
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_terminal)
    await _dispatch_control_signals(signals)


async def transition_run_state(
    db: AsyncSession,
    run: AgentRun,
    state: str,
    *,
    now: datetime,
    worker_id: str | None = None,
    lease_token: str | None = None,
    attempt: AttemptRef | None = None,
    lease_seconds: int | None = None,
    cancel_grace_seconds: int | None = None,
    checkpoint_id: str | None = None,
    failure_code: str | None = None,
    require_lease: bool = False,
    require_expired_lease: bool = False,
    require_cancel_deadline_expired: bool = False,
    expected_worker_id: str | None | EllipsisType = ...,
    expected_lease_epoch: int | None = None,
    expected_checkpoint_id: str | None | EllipsisType = ...,
    bump_lease_epoch: bool = False,
    increment_recovery_attempt: bool = False,
    notify_listeners: bool = True,
    queue_expires_at: datetime | None | EllipsisType = ...,
    event_details: dict[str, Any] | None = None,
    execution_phase: RunExecutionPhase | str | None = None,
    active_interrupt_kind: InterruptKind | str | None | EllipsisType = ...,
) -> AgentRun:
    if state not in ALLOWED_TRANSITIONS.get(run.state, ()):
        raise RunConflictError("不允许的运行状态转换")
    if attempt is not None:
        if (
            int(run.tenant_id) != attempt.tenant_id
            or run.id != attempt.run_id
            or run.worker_id != attempt.worker_id
            or int(run.lease_epoch or 0) != attempt.epoch
            or not attempt.token
            or run.lease_token != attempt.token
        ):
            raise RunConflictError("执行器租约已失效")
    elif require_lease and (not lease_token or run.lease_token != lease_token):
        raise RunConflictError("执行器租约已失效")
    if not isinstance(expected_checkpoint_id, EllipsisType) and run.checkpoint_id != expected_checkpoint_id:
        raise RunConflictError("运行检查点指针已推进，拒绝过期覆盖")
    if require_expired_lease and (run.state != RunState.RUNNING or run.lease_expires_at is None or run.lease_expires_at > now):
        raise RunConflictError("运行租约尚未过期")
    if require_cancel_deadline_expired and (run.state != RunState.CANCEL_REQUESTED or run.cancel_deadline_at is None or run.cancel_deadline_at > now):
        raise RunConflictError("取消宽限尚未到期")
    if lease_seconds is not None and lease_seconds <= 0:
        raise ValueError("租约时长必须大于零")
    if cancel_grace_seconds is not None and cancel_grace_seconds <= 0:
        raise ValueError("取消清理宽限时长必须大于零")
    if state == RunState.INTERRUPTED:
        resolved_interrupt_kind: str | None = (
            (str(active_interrupt_kind) if active_interrupt_kind is not None else None) if not isinstance(active_interrupt_kind, EllipsisType) else None
        )
        resolved_phase = (
            RunExecutionPhase(execution_phase).value if execution_phase is not None else interrupt_kind_to_execution_phase(resolved_interrupt_kind)
        )
    elif state == RunState.RUNNING:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.PREPARING.value
    elif state == RunState.QUEUED:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.QUEUED.value
    elif state == RunState.CANCEL_REQUESTED:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.FINISHING.value
    else:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.TERMINAL.value

    current_epoch = int(run.lease_epoch or 0)
    if state == RunState.RUNNING:
        next_epoch = current_epoch + 1
        next_worker_id = worker_id
        next_lease_token: str | None = lease_token or mint_lease_token(next_epoch)
        effective_fallback = lease_seconds if lease_seconds is not None else WorkerSettings().fallback_lease_seconds
        next_lease_expires_at: datetime | None = (now + timedelta(seconds=effective_fallback)) if worker_id is None else None
        next_cancel_deadline_at: datetime | None = None
    elif state == RunState.CANCEL_REQUESTED:
        next_epoch = current_epoch
        next_worker_id = run.worker_id
        next_lease_token = run.lease_token
        next_lease_expires_at = run.lease_expires_at
        effective_grace = cancel_grace_seconds if cancel_grace_seconds is not None else WorkerSettings().cancel_grace_seconds
        next_cancel_deadline_at = now + timedelta(seconds=effective_grace)
    else:
        next_epoch = current_epoch + 1 if bump_lease_epoch else current_epoch
        next_worker_id = None
        next_lease_token = None
        next_lease_expires_at = None
        next_cancel_deadline_at = None

    values: dict[str, Any] = {
        "state": state,
        "execution_phase": resolved_phase,
        "active_interrupt_kind": resolved_interrupt_kind,
        "version": run.version + 1,
        "worker_id": next_worker_id,
        "lease_epoch": next_epoch,
        "lease_token": next_lease_token,
        "lease_expires_at": next_lease_expires_at,
        "cancel_deadline_at": next_cancel_deadline_at,
        "heartbeat_at": now if state == RunState.RUNNING else run.heartbeat_at,
        "checkpoint_id": checkpoint_id if checkpoint_id is not None else run.checkpoint_id,
        "failure_code": failure_code,
        "active_thread_id": None if state in TERMINAL_STATES else (run.active_thread_id or run.thread_id),
        "started_at": (run.started_at or now) if state == RunState.RUNNING else run.started_at,
        "finished_at": (run.finished_at or now) if state in TERMINAL_STATES else run.finished_at,
    }
    if increment_recovery_attempt:
        values["recovery_attempt"] = int(run.recovery_attempt or 0) + 1
    if not isinstance(queue_expires_at, EllipsisType):
        values["queue_expires_at"] = queue_expires_at
    if state in TERMINAL_STATES and run.task_list is not None:
        reconciled, changed = reconcile_task_list_for_terminal_state(run.task_list, state)
        if changed:
            values["task_list"] = reconciled
    statement = update(AgentRun).where(
        AgentRun.tenant_id == int(run.tenant_id),
        AgentRun.id == run.id,
        AgentRun.version == run.version,
        AgentRun.state == run.state,
    )
    if attempt is not None:
        statement = statement.where(*attempt_where_clauses(attempt))
    elif require_lease:
        statement = statement.where(
            AgentRun.lease_epoch == current_epoch,
            AgentRun.lease_token == lease_token,
        )
    if not isinstance(expected_worker_id, EllipsisType):
        statement = statement.where(AgentRun.worker_id.is_(None) if expected_worker_id is None else AgentRun.worker_id == expected_worker_id)
    if expected_lease_epoch is not None:
        statement = statement.where(AgentRun.lease_epoch == expected_lease_epoch)
    if not isinstance(expected_checkpoint_id, EllipsisType):
        statement = statement.where(AgentRun.checkpoint_id.is_(None) if expected_checkpoint_id is None else AgentRun.checkpoint_id == expected_checkpoint_id)
    if require_expired_lease:
        statement = statement.where(AgentRun.lease_expires_at <= now)
    if require_cancel_deadline_expired:
        statement = statement.where(AgentRun.cancel_deadline_at <= now)
    if run.state == RunState.QUEUED and state == RunState.RUNNING:
        statement = statement.where(or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now))
    if run.state == RunState.QUEUED and state == RunState.TIMED_OUT:
        statement = statement.where(AgentRun.queue_expires_at <= now)
    result = await db.execute(statement.values(**values).execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("运行状态已被其他执行器更新")
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.STATE,
            state=state,
            failure_code=failure_code,
            details=event_details,
        ),
    )
    await db.flush()
    await db.refresh(run)
    if state in (RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT):
        await _cleanup_run_in_flight_budget_reservations(db, run, now=now, terminal_non_completed=True)
    if state in TERMINAL_STATES:
        has_queued_sibling = await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.thread_id == run.thread_id,
                AgentRun.id != run.id,
                AgentRun.state == RunState.QUEUED,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        if has_queued_sibling is None and run.parent_run_id is not None and run.session_id is not None:
            has_queued_sibling = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.session_id == run.session_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != run.id,
                    AgentRun.state == RunState.QUEUED,
                    AgentRun.is_deleted == 0,
                )
                .limit(1)
            )
        if has_queued_sibling is not None:
            queue_worker_wakeup(db, "thread_next_ready")
    if notify_listeners:
        for listener in iter_run_state_listeners():
            await listener(db, run, state, now)
    return run


async def claim_run(
    db: AsyncSession,
    run_id: str,
    *,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
) -> AgentRun:
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if run.active_thread_id is None:
        busy = await db.scalar(select(AgentRun.id).where(AgentRun.active_thread_id == run.thread_id, AgentRun.id != run.id).limit(1))
        if busy is not None:
            raise RunConflictError("同一检查点线程已有运行中的任务")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    now = await db_shanghai_now(db)
    return await transition_run_state(
        db,
        run,
        RunState.RUNNING,
        now=now,
        worker_id=worker_id,
        lease_seconds=lease_seconds,
    )


async def count_drain_requeues(db: AsyncSession, run_id: str) -> int:
    """统计该运行因 Worker 优雅排空协作让出而被重新入队的次数（基于 STATE 事件明细，零额外表结构）。"""
    rows = (
        await db.scalars(
            select(AgentRunEvent.details).where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type == RunEventType.STATE,
                AgentRunEvent.state == RunState.QUEUED,
            )
        )
    ).all()
    return sum(1 for item in rows if isinstance(item, dict) and item.get("requeue_reason") == DRAIN_REQUEUE_REASON)


async def requeue_run_for_drain(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    *,
    checkpoint_id: str | None,
) -> AgentRun | None:
    """Worker 优雅排空时在闭合步边界将运行原子退回 QUEUED，保留 active_thread_id 与检查点供新 Worker 无感续跑。

    并发边界：通过 transition_run_state 的 tenant_id + version + worker_id + lease_epoch + lease_token + state='running' CAS 与用户取消/租约回收互斥；
    达到最大重排次数上限时返回 None，交由上层按 worker_restarted 清晰收口，避免重启死循环。
    """
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if await count_drain_requeues(db, run_id) >= MAX_DRAIN_REQUEUE_COUNT:
        return None
    now = shanghai_now(naive=True)
    refreshed_queue_expires_at = now + timedelta(seconds=max(300, int(run.max_queue_wait_seconds))) if run.max_queue_wait_seconds else None
    updated = await transition_run_state(
        db,
        run,
        RunState.QUEUED,
        now=now,
        attempt=attempt,
        checkpoint_id=checkpoint_id,
        failure_code=None,
        queue_expires_at=refreshed_queue_expires_at,
        event_details={"requeue_reason": DRAIN_REQUEUE_REASON},
    )
    queue_worker_wakeup(db, "drain_requeue")
    return updated


async def verify_orphan_takeover_authority(
    db: AsyncSession,
    run: AgentRun,
    *,
    now: datetime,
    stale_seconds: int,
    allow_cancel_deadline_override: bool = False,
) -> tuple[AgentRun, bool, bool]:
    """接管前在短事务内按固定锁序 RunWorkerHeartbeat -> AgentRun (FOR UPDATE) 核验失联与最新行状态，
    杜绝交错场景下接管把并发新提交的 checkpoint_id 回退覆盖。
    返回 (locked_run, require_expired_lease, require_cancel_deadline_expired)。
    """
    observed_worker_id = run.worker_id
    if observed_worker_id is not None:
        hb = await db.scalar(
            select(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == observed_worker_id).with_for_update().execution_options(populate_existing=True)
        )
    else:
        hb = None
    locked_run = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == run.id, AgentRun.is_deleted == 0)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if locked_run is None or locked_run.state not in (RunState.RUNNING, RunState.CANCEL_REQUESTED):
        raise RunConflictError("运行状态已变更，无需失联接管")
    if locked_run.worker_id != observed_worker_id:
        raise RunConflictError("运行执行者已变更，拒绝过期接管")
    if (
        allow_cancel_deadline_override
        and locked_run.state == RunState.CANCEL_REQUESTED
        and locked_run.cancel_deadline_at is not None
        and locked_run.cancel_deadline_at <= now
    ):
        return locked_run, False, True
    if locked_run.worker_id is not None:
        stale_cutoff = now - timedelta(seconds=max(1, int(stale_seconds)))
        if hb is not None and hb.stopped_at is None and hb.last_seen_at > stale_cutoff:
            raise RunConflictError("持有执行权的 Worker 仍处于存活状态")
        return locked_run, False, False
    if locked_run.lease_expires_at is None or locked_run.lease_expires_at > now:
        raise RunConflictError("运行租约尚未过期")
    return locked_run, True, False


async def requeue_orphaned_run_for_failover(
    db: AsyncSession,
    run: AgentRun,
    *,
    checkpoint_id: str | None = None,
    max_recovery_attempts: int | None = None,
    stale_seconds: int | None = None,
    now: datetime | None = None,
) -> AgentRun | None:
    """持有者 Worker 失联时经短事务锁核验后原子递增 lease_epoch 与 recovery_attempt 并将运行回退 QUEUED，且严格校验 expected_checkpoint_id 防回退。"""
    limit_attempts = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    if int(run.recovery_attempt or 0) >= limit_attempts:
        return None
    caller_expected_checkpoint = checkpoint_id if checkpoint_id is not None else run.checkpoint_id
    caller_expected_worker = run.worker_id
    caller_expected_epoch = int(run.lease_epoch or 0)
    ts = now or await db_shanghai_now(db)
    effective_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    locked_run, require_expired_lease, _ = await verify_orphan_takeover_authority(
        db,
        run,
        now=ts,
        stale_seconds=effective_stale,
    )
    if int(locked_run.recovery_attempt or 0) >= limit_attempts:
        return None
    if locked_run.checkpoint_id != caller_expected_checkpoint:
        raise RunConflictError("运行检查点指针已在接管前推进，拒绝旧指针回退覆盖")
    next_epoch = caller_expected_epoch + 1
    next_attempt = int(locked_run.recovery_attempt or 0) + 1
    refreshed_queue_expires_at = ts + timedelta(seconds=max(300, int(locked_run.max_queue_wait_seconds))) if locked_run.max_queue_wait_seconds else None
    updated = await transition_run_state(
        db,
        locked_run,
        RunState.QUEUED,
        now=ts,
        checkpoint_id=caller_expected_checkpoint,
        expected_checkpoint_id=caller_expected_checkpoint,
        failure_code=None,
        require_expired_lease=require_expired_lease,
        expected_worker_id=caller_expected_worker,
        expected_lease_epoch=caller_expected_epoch,
        bump_lease_epoch=True,
        increment_recovery_attempt=True,
        queue_expires_at=refreshed_queue_expires_at,
        execution_phase=RunExecutionPhase.QUEUED,
        event_details={
            "requeue_reason": FAILOVER_REQUEUE_REASON,
            "recovery_attempt": next_attempt,
            "lease_epoch": next_epoch,
        },
    )
    await _cleanup_run_in_flight_budget_reservations(db, updated, now=ts, terminal_non_completed=False)
    queue_worker_wakeup(db, "worker_failover_requeue")
    queue_run_notification(db, updated.id)
    return updated


ROOT_BUDGET_OP_AUDIT_ACTION = "root_budget_op_settled"
ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION = "root_budget_op_unknown"
ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE = "root_budget_op"
_MAX_BUDGET_ROOTS = 2048
_MAX_SETTLED_OPS = 4096

_BUDGET_COLS: tuple[str, ...] = (
    "root_max_total_actions", "root_max_model_calls", "root_max_total_tokens", "root_max_pending_unknown_model_ops",
    "root_settled_actions", "root_settled_subagent_spawns", "root_settled_model_calls", "root_settled_total_tokens",
    "root_settled_steps", "root_reserved_actions", "root_reserved_model_calls", "root_reserved_tokens",
    "root_unknown_actions", "root_unknown_model_calls", "root_unknown_tokens", "root_unknown_model_ops_count",
    "root_written_off_model_calls", "root_written_off_tokens",
)
_BUDGET_RETURN_COLS = (
    AgentRun.id, AgentRun.tenant_id, AgentRun.owner_id, AgentRun.agent_max_output_tokens, AgentRun.root_budget_version,
    *(getattr(AgentRun, name) for name in _BUDGET_COLS),
)
_BUDGET_CAP_EXPRS = {
    "actions": (
        AgentRun.root_max_total_actions,
        AgentRun.root_settled_actions + AgentRun.root_reserved_actions + AgentRun.root_unknown_actions,
    ),
    "calls": (
        AgentRun.root_max_model_calls,
        AgentRun.root_settled_model_calls + AgentRun.root_reserved_model_calls + AgentRun.root_unknown_model_calls + AgentRun.root_written_off_model_calls,
    ),
    "tokens": (
        AgentRun.root_max_total_tokens,
        AgentRun.root_settled_total_tokens + AgentRun.root_reserved_tokens + AgentRun.root_unknown_tokens + AgentRun.root_written_off_tokens,
    ),
}


def _root_budget_op_audit_keys(root_id: str, op_key: str) -> tuple[str, str]:
    sha = hashlib.sha256(op_key.encode("utf-8")).hexdigest()
    return f"{root_id}:{sha[:36]}", sha


def _action_key(action_id: str) -> str:
    return f"action:{action_id}"


def _step_key(step_op_id: str) -> str:
    return f"step:{step_op_id}"


def _validate_positive_int_opt(value: int | None, name: str) -> None:
    if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
        raise ValueError(f"{name} 必须为 None 或正整数")


def _action_belongs_to_runs(action_id: str, owner: str | None, run_ids: set[str], extra_ids: set[str]) -> str | None:
    if owner and owner in run_ids:
        return owner
    if action_id.startswith("subagent:") and (cand := action_id[9:].strip()) in run_ids:
        return cand
    return owner if action_id in extra_ids else None


def _model_op_belongs_to_runs(op_id: str, owner: str | None, run_ids: set[str]) -> str | None:
    if owner and owner in run_ids:
        return owner
    if op_id.startswith("model:"):
        return next((seg for seg in op_id.split(":")[1:3] if seg in run_ids), None)
    return None


@dataclass(slots=True)
class _BudgetOp:
    kind: str  # "action" | "model" | "step"
    op_id: str
    status: str  # "reserved" | "unknown" | "settled" | "released" | "written_off" | "transferred"
    units: int = 0
    calls: int = 0
    reserved_tokens: int = 0
    role: str = "primary"
    run_id: str | None = None
    disposition: str = "stream_interrupted_unknown"
    updated_at: str | None = None
    settled_domains: frozenset[str] = frozenset()

    def to_unknown_dict(self) -> dict[str, Any]:
        return {
            "op_id": self.op_id, "units": max(0, int(self.units)), "calls": max(0, int(self.calls)),
            "reserved_tokens": max(0, int(self.reserved_tokens)), "role": self.role or "primary",
            "disposition": self.disposition or "stream_interrupted_unknown",
            "run_id": self.run_id, "updated_at": self.updated_at,
        }


@dataclass(slots=True)
class _RootOps:
    ops: dict[str, _BudgetOp] = field(default_factory=dict)
    role_calls: dict[str, int] = field(default_factory=dict)
    role_tokens: dict[str, int] = field(default_factory=dict)


@dataclass(slots=True)
class _PendingBudgetOpFrame:
    ops: dict[tuple[int, str, str], _BudgetOp] = field(default_factory=dict)
    holders: dict[tuple[int, str], str | None] = field(default_factory=dict)
    roles: dict[tuple[int, str, str], tuple[int, int]] = field(default_factory=dict)

    def merge_from(self, other: "_PendingBudgetOpFrame") -> None:
        self.ops.update(other.ops)
        self.holders.update(other.holders)
        for key, (dc, dt) in other.roles.items():
            prev_c, prev_t = self.roles.get(key, (0, 0))
            self.roles[key] = (prev_c + dc, prev_t + dt)


# 进程内轻量运行态操作跟踪（活跃预留/UNKNOWN/近期已结算键；持久化工具动作以 yp_run_tool_action 为 SSOT）。
_BUDGET_STATE: dict[tuple[int, str], _RootOps] = {}
_BUDGET_HOLDERS: dict[tuple[int, str], str] = {}


def _commit_budget_op_frame(frame: _PendingBudgetOpFrame) -> None:
    touched: set[tuple[int, str]] = set()
    for (tid, root_id, key), entry in frame.ops.items():
        reg = _BUDGET_STATE.setdefault((tid, root_id), _RootOps())
        reg.ops.pop(key, None) if entry.status == "transferred" else reg.ops.__setitem__(key, entry)
        touched.add((tid, root_id))
    for hkey, target in frame.holders.items():
        _BUDGET_HOLDERS.pop(hkey, None) if target is None else _BUDGET_HOLDERS.__setitem__(hkey, target)
    for (tid, root_id, role), (dc, dt) in frame.roles.items():
        reg = _BUDGET_STATE.setdefault((tid, root_id), _RootOps())
        if dc > 0:
            reg.role_calls[role] = reg.role_calls.get(role, 0) + dc
        if dt > 0:
            reg.role_tokens[role] = reg.role_tokens.get(role, 0) + dt
    for tid, root_id in touched:
        reg = _BUDGET_STATE.get((tid, root_id))
        if reg is not None and len(reg.ops) > _MAX_SETTLED_OPS + 512:
            for rk in [k for k, v in reg.ops.items() if v.status not in ("reserved", "unknown")][: len(reg.ops) - _MAX_SETTLED_OPS]:
                reg.ops.pop(rk, None)
                if _BUDGET_HOLDERS.get((tid, rk)) == root_id:
                    _BUDGET_HOLDERS.pop((tid, rk), None)
    if len(_BUDGET_STATE) > _MAX_BUDGET_ROOTS:
        for old_key in list(_BUDGET_STATE):
            if old_key in touched:
                continue
            if not any(v.status in ("reserved", "unknown") for v in _BUDGET_STATE[old_key].ops.values()):
                for ok in _BUDGET_STATE[old_key].ops:
                    if _BUDGET_HOLDERS.get((old_key[0], ok)) == old_key[1]:
                        _BUDGET_HOLDERS.pop((old_key[0], ok), None)
                _BUDGET_STATE.pop(old_key, None)
                if len(_BUDGET_STATE) <= _MAX_BUDGET_ROOTS:
                    break


def _budget_frames(db: AsyncSession) -> list[_PendingBudgetOpFrame]:
    return list((db.info.get("_pending_budget_op_frames") or {}).values())


def _stage_op(
    db: AsyncSession, tid: int, root_id: str, key: str, entry: _BudgetOp,
    *, set_holder: bool = True, role_delta: tuple[int, int] = (0, 0),
) -> None:
    _ensure_post_commit_signal_hooks(db)
    sync = getattr(db, "sync_session", None)
    tx = (sync.get_nested_transaction() or sync.get_transaction()) if sync is not None else None
    frame = db.info.setdefault("_pending_budget_op_frames", {}).setdefault(id(tx) if tx is not None else 0, _PendingBudgetOpFrame())
    frame.ops[(tid, root_id, key)] = entry
    if set_holder:
        frame.holders[(tid, key)] = None if entry.status == "transferred" else root_id
    if role_delta[0] > 0 or role_delta[1] > 0:
        rkey = (tid, root_id, entry.role)
        pc, pt = frame.roles.get(rkey, (0, 0))
        frame.roles[rkey] = (pc + role_delta[0], pt + role_delta[1])


def _get_op(db: AsyncSession, tid: int, root_id: str, key: str) -> _BudgetOp | None:
    entry = reg.ops.get(key) if (reg := _BUDGET_STATE.get((tid, root_id))) is not None else None
    for frame in _budget_frames(db):
        if (tid, root_id, key) in frame.ops:
            entry = frame.ops[(tid, root_id, key)]
    return None if (entry is not None and entry.status == "transferred") else entry


def _get_root_view(db: AsyncSession, tid: int, root_id: str) -> tuple[dict[str, _BudgetOp], dict[str, int], dict[str, int]]:
    reg = _BUDGET_STATE.get((tid, root_id))
    ops = dict(reg.ops) if reg is not None else {}
    calls = dict(reg.role_calls) if reg is not None else {}
    tokens = dict(reg.role_tokens) if reg is not None else {}
    for frame in _budget_frames(db):
        for (ft, fr, k), e in frame.ops.items():
            if ft == tid and fr == root_id:
                ops.pop(k, None) if e.status == "transferred" else ops.__setitem__(k, e)
        for (ft, fr, role), (dc, dt) in frame.roles.items():
            if ft == tid and fr == root_id:
                if dc > 0:
                    calls[role] = calls.get(role, 0) + dc
                if dt > 0:
                    tokens[role] = tokens.get(role, 0) + dt
    return ops, calls, tokens


def _find_holder(db: AsyncSession, tid: int, key: str, exclude_root: str) -> tuple[str, _BudgetOp] | None:
    holder = _BUDGET_HOLDERS.get((tid, key))
    for frame in _budget_frames(db):
        if (tid, key) in frame.holders:
            holder = frame.holders[(tid, key)]
    if not holder or holder == exclude_root:
        return None
    entry = _get_op(db, tid, holder, key)
    return (holder, entry) if (entry is not None and entry.status in ("reserved", "unknown")) else None


def _snap_from_row(
    row: Mapping[str, Any],
    ops: Mapping[str, _BudgetOp] | None = None,
    role_calls: dict[str, int] | None = None,
    role_tokens: dict[str, int] | None = None,
) -> RootBudgetSnapshot:
    res_act: dict[str, int] = {}
    unk_act: dict[str, int] = {}
    res_calls: dict[str, int] = {}
    res_toks: dict[str, int] = {}
    unk_mod: dict[str, dict[str, Any]] = {}
    for e in (ops or {}).values():
        if e.kind == "action":
            if e.status == "reserved" and e.units > 0:
                res_act[e.op_id] = int(e.units)
            elif e.status == "unknown" and e.units > 0:
                unk_act[e.op_id] = int(e.units)
        elif e.kind == "model":
            if e.status == "reserved":
                if e.calls > 0:
                    res_calls[e.op_id] = int(e.calls)
                if e.reserved_tokens > 0:
                    res_toks[e.op_id] = int(e.reserved_tokens)
            elif e.status == "unknown":
                unk_mod[e.op_id] = e.to_unknown_dict()
    opt = lambda k: int(row[k]) if row[k] is not None else None  # noqa: E731
    nn = lambda k: max(0, int(row[k] or 0))  # noqa: E731
    return RootBudgetSnapshot(
        max_total_actions=opt("root_max_total_actions"), settled_actions=nn("root_settled_actions"),
        settled_subagent_spawns=nn("root_settled_subagent_spawns"), reserved_actions=nn("root_reserved_actions"),
        unknown_actions=nn("root_unknown_actions"), max_model_calls=opt("root_max_model_calls"),
        settled_model_calls=nn("root_settled_model_calls"), reserved_model_calls=nn("root_reserved_model_calls"),
        unknown_model_calls=nn("root_unknown_model_calls"), unknown_model_ops_count=nn("root_unknown_model_ops_count"),
        written_off_model_calls=nn("root_written_off_model_calls"), max_total_tokens=opt("root_max_total_tokens"),
        settled_total_tokens=nn("root_settled_total_tokens"), reserved_tokens=nn("root_reserved_tokens"),
        unknown_tokens=nn("root_unknown_tokens"), written_off_tokens=nn("root_written_off_tokens"),
        max_pending_unknown_model_ops=opt("root_max_pending_unknown_model_ops"), settled_steps=nn("root_settled_steps"),
        reserved_by_action=res_act, unknown_pending_by_action=unk_act,
        reserved_model_calls_by_op=res_calls, reserved_tokens_by_op=res_toks, unknown_model_ops=unk_mod,
        settled_model_calls_by_role=dict(role_calls or {}), settled_tokens_by_role=dict(role_tokens or {}),
    )


def _row_from_root(root: AgentRun) -> dict[str, Any]:
    return {c.key: getattr(root, c.key) for c in _BUDGET_RETURN_COLS}


async def _fetch_root_row(db: AsyncSession, root_id: str, *, for_update: bool = False) -> dict[str, Any] | None:
    stmt = select(*_BUDGET_RETURN_COLS).where(AgentRun.id == root_id)
    if for_update:
        stmt = stmt.with_for_update()
    row = (await db.execute(stmt)).mappings().first()
    return dict(row) if row is not None else None


def _get_pending_op(db: AsyncSession, tid: int, root_id: str, key: str) -> _BudgetOp | None:
    for frame in reversed(_budget_frames(db)):
        if (tid, root_id, key) in frame.ops:
            return frame.ops[(tid, root_id, key)]
    return None


async def _fetch_latest_unknown_audit_op(
    db: AsyncSession, *, tenant_id: int, root_id: str, op_id: str,
) -> _BudgetOp | None:
    """精确键查询单笔 UNKNOWN 审计最新状态（零 LIKE 扫描，支持跨进程/重启后核销与防并发双扣）。"""
    res_id, sha = _root_budget_op_audit_keys(root_id, op_id)
    row = (
        await db.execute(
            select(AuditEvent.details)
            .where(
                AuditEvent.tenant_id == int(tenant_id),
                AuditEvent.action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.resource_id == res_id,
                AuditEvent.subject_hash == sha,
                AuditEvent.is_deleted == 0,
            )
            .order_by(AuditEvent.id.desc())
            .limit(1)
        )
    ).first()
    if row is None or not isinstance(row[0], Mapping):
        return None
    details = row[0]
    if details.get("active") is True:
        return _BudgetOp(
            "model",
            op_id,
            "unknown",
            calls=max(0, int(details.get("calls") or 0)),
            reserved_tokens=max(0, int(details.get("reserved_tokens") or 0)),
            role=str(details.get("role") or "primary").strip() or "primary",
            run_id=str(details["run_id"]) if details.get("run_id") else None,
            disposition=str(details.get("disposition") or "stream_interrupted_unknown"),
            updated_at=str(details["updated_at"]) if details.get("updated_at") else None,
        )
    if details.get("transferred_to_root_id"):
        return _BudgetOp("model", op_id, "transferred")
    return _BudgetOp("model", op_id, "settled", settled_domains=frozenset({"mc", "mt"}))


async def _snapshot_with_ops(db: AsyncSession, row: Mapping[str, Any]) -> RootBudgetSnapshot:
    ops, rc, rt = _get_root_view(db, int(row["tenant_id"]), str(row["id"]))
    return _snap_from_row(row, ops, rc, rt)


def _budget_cap_guards(
    *, add_actions: int = 0, add_calls: int = 0, add_tokens: int = 0,
    add_unk_ops: int = 0, max_unk_ops: int | None = None, check_token_room: bool = False,
) -> list[ColumnElement[bool]]:
    guards: list[ColumnElement[bool]] = []
    if add_actions > 0:
        cap, used = _BUDGET_CAP_EXPRS["actions"]
        guards.append(or_(cap.is_(None), used + add_actions <= cap))
    if max_unk_ops is not None:
        guards.append(
            AgentRun.root_unknown_model_ops_count + add_unk_ops <= max_unk_ops
            if add_unk_ops > 0
            else AgentRun.root_unknown_model_ops_count < max_unk_ops
        )
    if add_calls > 0:
        cap, used = _BUDGET_CAP_EXPRS["calls"]
        guards.append(or_(cap.is_(None), used + add_calls <= cap))
    if add_tokens > 0:
        cap, used = _BUDGET_CAP_EXPRS["tokens"]
        guards.append(or_(cap.is_(None), used + add_tokens <= cap))
    elif check_token_room:
        cap, used = _BUDGET_CAP_EXPRS["tokens"]
        guards.append(or_(cap.is_(None), used < cap))
    return guards


async def _atomic_budget_update(
    db: AsyncSession, root_id: str, deltas: Mapping[str, int], *,
    guards: Sequence[ColumnElement[bool]] = (), locked_root: AgentRun | None = None,
) -> dict[str, Any] | None:
    """PG/SQLite 通用单语句原子预算列 UPDATE ... RETURNING，彻底消除双轨 CAS 与审计重放。"""
    values: dict[str, Any] = {AgentRun.root_budget_version.key: AgentRun.root_budget_version + 1}
    for name, raw in deltas.items():
        if delta := int(raw):
            expr = getattr(AgentRun, name) + delta
            values[name] = case((expr < 0, 0), else_=expr) if delta < 0 else expr
    row = (
        (
            await db.execute(
                update(AgentRun).where(AgentRun.id == root_id, *guards).values(**values)
                .returning(*_BUDGET_RETURN_COLS).execution_options(synchronize_session=False)
            )
        ).mappings().first()
    )
    if row is None:
        return None
    result = dict(row)
    target = locked_root or (db.sync_session.identity_map.get((AgentRun, (root_id,), None)) if getattr(db, "sync_session", None) else None)
    if target is not None:
        for name in _BUDGET_COLS:
            setattr(target, name, result[name])
        target.root_budget_version = result["root_budget_version"]
    return result


async def load_active_unknown_model_ops(db: AsyncSession, *, tenant_id: int, root_id: str) -> list[dict[str, Any]]:
    """只读检索指定根运行当前全部活跃 UNKNOWN 模型调用明细（精确键匹配，零 LIKE 扫描）。"""
    ops, _, _ = _get_root_view(db, int(tenant_id), root_id)
    return [e.to_unknown_dict() for e in ops.values() if e.kind == "model" and e.status == "unknown"]


def _add_budget_audit(
    db: AsyncSession, root_row: Mapping[str, Any], op_id: str, action: str, details: dict[str, Any],
    *, actor_id: int | None = None,
) -> None:
    root_id = str(root_row["id"])
    res_id, sha = _root_budget_op_audit_keys(root_id, op_id)
    db.add(
        AuditEvent(
            tenant_id=int(root_row["tenant_id"]),
            actor_id=actor_id if actor_id is not None else int(root_row["owner_id"]),
            target_id=None, action=action, subject_hash=sha,
            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE, resource_id=res_id,
            details={"kind": "model", "op_id": op_id, "root_run_id": root_id, **details},
            is_deleted=0, status=1,
        )
    )


def _record_unknown_model_audit(
    db: AsyncSession, root_row: Mapping[str, Any], op_id: str, *, run_id: str | None, active: bool,
    calls: int = 0, reserved_tokens: int = 0, role: str = "primary",
    disposition: str = "stream_interrupted_unknown", updated_at: str | None = None,
    transferred_from_root_id: str | None = None, transferred_to_root_id: str | None = None,
) -> None:
    """仅对罕见需人工核销的 UNKNOWN 模型流中断及其关闭/转移写合规审计（不做运行态重放）。"""
    details: dict[str, Any] = {
        "active": bool(active), "calls": max(0, int(calls)), "reserved_tokens": max(0, int(reserved_tokens)),
        "role": str(role or "primary").strip()[:64] or "primary",
        "disposition": str(disposition or "stream_interrupted_unknown").strip()[:64] or "stream_interrupted_unknown",
    }
    for k, v in (
        ("run_id", run_id), ("updated_at", updated_at),
        ("transferred_from_root_id", transferred_from_root_id), ("transferred_to_root_id", transferred_to_root_id),
    ):
        if v:
            details[k] = str(v)
    _add_budget_audit(db, root_row, op_id, ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION, details)


def _run_matches_active_attempt(run: AgentRun | None, attempt: AttemptRef) -> bool:
    if run is None or not attempt.token:
        return False
    return (
        int(run.tenant_id) == attempt.tenant_id and run.id == attempt.run_id and run.worker_id == attempt.worker_id
        and int(run.lease_epoch or 0) == attempt.epoch and run.lease_token == attempt.token
        and run.state in (RunState.RUNNING, RunState.CANCEL_REQUESTED)
    )


async def _is_tool_action_settled_in_db(db: AsyncSession, *, tenant_id: int, action_id: str) -> bool:
    raw_id = action_id.removeprefix("tool_action:") if action_id and not action_id.startswith("subagent:") else ""
    if not raw_id:
        return False
    row = (
        await db.execute(
            select(RunToolAction.state, RunToolAction.finished_at).where(
                RunToolAction.id == raw_id, RunToolAction.tenant_id == int(tenant_id), RunToolAction.is_deleted == 0,
            )
        )
    ).first()
    return row is not None and (
        row[1] is not None or row[0] in (ToolActionState.SUCCEEDED.value, ToolActionState.FAILED.value, ToolActionState.REJECTED.value)
    )


def _compute_effective_token_reservation(
    snapshot: RootBudgetSnapshot, *, reserve_tokens: int | None, agent_max_output_tokens: int | None,
    estimated_input_tokens: int = 0, requested_max_output_tokens: int | None = None,
) -> tuple[int, int | None, bool]:
    """计算本次模型调用应预留的总 Token（输入估算 + 封顶输出）与出站 max_tokens 封顶值。"""
    if reserve_tokens is not None:
        return max(0, int(reserve_tokens)), None, False
    if snapshot.max_total_tokens is None:
        return 0, None, False
    rem, est_in = snapshot.remaining_tokens or 0, max(0, int(estimated_input_tokens))
    if rem <= 0 or (est_in > 0 and rem <= est_in):
        return max(1, est_in + 1), None, True
    avail = rem - est_in
    req_out = next((int(v) for v in (requested_max_output_tokens, agent_max_output_tokens) if v is not None and int(v) > 0), None)
    if req_out is not None:
        capped = min(req_out, snapshot.max_total_tokens)
        if snapshot.reserved_tokens > 0 and est_in + capped > rem:
            return est_in + capped, None, True
        clamped = capped if snapshot.reserved_tokens > 0 else min(capped, avail)
    else:
        clamped = avail
    return (max(1, est_in + 1), None, True) if clamped <= 0 else (est_in + clamped, clamped, False)


def _resolve_effective_max_pending_unknown_model_ops(
    root_row: Mapping[str, Any], *, max_pending_unknown_model_ops: int | None = None, run_settings: RunRuntimeSettings | None = None,
) -> int:
    if max_pending_unknown_model_ops is not None:
        return max(1, int(max_pending_unknown_model_ops))
    raw_stored = root_row.get("root_max_pending_unknown_model_ops")
    stored = int(raw_stored) if raw_stored is not None else None
    if run_settings is not None:
        limit = max(1, int(run_settings.max_pending_unknown_model_ops))
        return min(max(1, stored), limit) if stored is not None else limit
    return max(1, stored) if stored is not None else max(1, int(RunRuntimeSettings().max_pending_unknown_model_ops))


async def resolve_root_run_id(db: AsyncSession, run_id: str) -> str:
    """沿 parent_run_id 链向上定位根运行 ID（防环上限 16 跳）。"""
    current_id, visited = run_id, set()
    for _ in range(16):
        if current_id in visited:
            break
        visited.add(current_id)
        parent_id = await db.scalar(select(AgentRun.parent_run_id).where(AgentRun.id == current_id))
        if not parent_id:
            return current_id
        current_id = str(parent_id)
    return current_id


async def _locate_root_op(
    db: AsyncSession, run_id: str, op_key: str, *,
    locked_root: AgentRun | None = None, load_run: bool = False,
    follow_holder: bool = True, require_statuses: tuple[str, ...] = (),
    for_update: bool = False, sync_unknown_audit: bool = False,
) -> tuple[dict[str, Any] | None, AgentRun | None, _BudgetOp | None]:
    if locked_root is not None:
        root_row = _row_from_root(locked_root)
        cur_run = (locked_root if locked_root.id == run_id else await db.get(AgentRun, run_id)) if load_run else None
    else:
        root_row = await _fetch_root_row(db, await resolve_root_run_id(db, run_id), for_update=for_update)
        cur_run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id).execution_options(populate_existing=True)) if (load_run and root_row) else None
    if root_row is None:
        return None, None, None
    tid, root_id = int(root_row["tenant_id"]), str(root_row["id"])
    entry = _get_op(db, tid, root_id, op_key)
    needs_holder = follow_holder and (
        (entry is None)
        or (require_statuses and entry.status not in require_statuses)
        or (not require_statuses and entry.status not in ("reserved", "unknown") and not entry.settled_domains)
    )
    if needs_holder and (found := _find_holder(db, tid, op_key, root_id)) is not None:
        if (holder_row := await _fetch_root_row(db, found[0], for_update=for_update)) is not None:
            root_row, root_id, entry = holder_row, found[0], found[1]
    if sync_unknown_audit and _get_pending_op(db, tid, root_id, op_key) is None:
        unk_count = int(root_row.get("root_unknown_model_ops_count") or 0)
        if entry is None or entry.status == "unknown":
            audit_op = await _fetch_latest_unknown_audit_op(db, tenant_id=tid, root_id=root_id, op_id=op_key)
            if unk_count == 0 and entry is not None and entry.status == "unknown":
                # DB 计数已归零说明另一进程已结清或核销该 UNKNOWN，优先查精确审计或视作已结清防双扣
                entry = audit_op if audit_op is not None else _BudgetOp("model", op_key, "settled", settled_domains=frozenset({"mc", "mt"}))
            elif audit_op is not None and audit_op.status != "transferred":
                entry = audit_op
    return root_row, cur_run, entry


async def _cleanup_run_in_flight_budget_reservations(
    db: AsyncSession, run: AgentRun, *, now: datetime, terminal_non_completed: bool,
) -> None:
    """在取消/失败/超时终态或孤儿接管重排队边界清理当前 Run 残留的在途预算预留，杜绝配额永久泄漏。"""
    root_id = run.id if run.parent_run_id is None else await resolve_root_run_id(db, run.id)
    root_row = _row_from_root(run) if run.parent_run_id is None else await _fetch_root_row(db, root_id)
    if root_row is None or max(
        int(root_row["root_reserved_actions"] or 0),
        int(root_row["root_reserved_model_calls"] or 0),
        int(root_row["root_reserved_tokens"] or 0),
    ) <= 0:
        return
    ops, _, _ = _get_root_view(db, int(root_row["tenant_id"]), root_id)
    res_actions = [e for e in ops.values() if e.kind == "action" and e.status == "reserved"]
    res_models = [e for e in ops.values() if e.kind == "model" and e.status == "reserved"]
    if not res_actions and not res_models:
        return
    run_actions = {
        f"tool_action:{a.id}": a
        for a in (await db.scalars(select(RunToolAction).where(
            RunToolAction.tenant_id == int(run.tenant_id), RunToolAction.run_id == run.id, RunToolAction.is_deleted == 0,
        ))).all()
    }
    deltas: dict[str, int] = {}
    staged: list[tuple[str, _BudgetOp]] = []
    now_iso = now.isoformat()
    for e in res_actions:
        if e.op_id.startswith("subagent:") or (e.run_id != run.id and e.op_id not in run_actions and not e.op_id.startswith(f"safe_tool:{run.id}:")):
            continue
        units = max(0, int(e.units or 0))
        if not terminal_non_completed and not e.op_id.startswith(f"safe_tool:{run.id}:"):
            continue
        act = run_actions.get(e.op_id) if terminal_non_completed else None
        if act is not None and act.state == ToolActionState.DISPATCHING.value and (
            act.effect == ToolEffect.WRITE.value or act.recovery != RecoveryPolicy.SAFE.value
        ):
            receipt = {**(act.external_receipt or {})}
            receipt.setdefault("recovery_note", "run_terminated_while_dispatching")
            receipt.setdefault("marked_unknown_at", now_iso)
            res = await db.execute(
                update(RunToolAction).where(
                    RunToolAction.id == act.id, RunToolAction.tenant_id == int(run.tenant_id),
                    RunToolAction.state == ToolActionState.DISPATCHING.value, RunToolAction.version == act.version,
                ).values(
                    state=ToolActionState.UNKNOWN.value, failure_disposition=ToolFailureDisposition.UNCERTAIN.value,
                    external_receipt=receipt, version=act.version + 1, update_time=now,
                ).execution_options(synchronize_session=False)
            )
            if res.rowcount == 1:
                act.state, act.failure_disposition, act.external_receipt, act.version = (
                    ToolActionState.UNKNOWN.value, ToolFailureDisposition.UNCERTAIN.value, receipt, act.version + 1,
                )
            unk_units = max(units, 1)
            deltas["root_reserved_actions"] = deltas.get("root_reserved_actions", 0) - units
            deltas["root_unknown_actions"] = deltas.get("root_unknown_actions", 0) + unk_units
            staged.append((
                _action_key(e.op_id),
                _BudgetOp(
                    "action", e.op_id, "unknown", units=unk_units,
                    run_id=e.run_id or run.id, disposition="run_terminated_while_dispatching", updated_at=now_iso,
                ),
            ))
            continue
        deltas["root_reserved_actions"] = deltas.get("root_reserved_actions", 0) - units
        staged.append((_action_key(e.op_id), _BudgetOp("action", e.op_id, "released", run_id=e.run_id or run.id)))

    disp = "run_terminated_while_reserved" if terminal_non_completed else "worker_orphan_requeued"
    for e in res_models:
        if e.run_id != run.id and f":{run.id}:" not in e.op_id:
            continue
        calls, tokens, unk_calls = max(0, int(e.calls or 0)), max(0, int(e.reserved_tokens or 0)), max(max(0, int(e.calls or 0)), 1)
        deltas["root_reserved_model_calls"] = deltas.get("root_reserved_model_calls", 0) - calls
        deltas["root_reserved_tokens"] = deltas.get("root_reserved_tokens", 0) - tokens
        deltas["root_unknown_model_ops_count"] = deltas.get("root_unknown_model_ops_count", 0) + 1
        deltas["root_unknown_model_calls"] = deltas.get("root_unknown_model_calls", 0) + unk_calls
        deltas["root_unknown_tokens"] = deltas.get("root_unknown_tokens", 0) + tokens
        staged.append((
            e.op_id,
            _BudgetOp(
                "model", e.op_id, "unknown", calls=unk_calls, reserved_tokens=tokens,
                role=e.role, run_id=e.run_id or run.id, disposition=disp, updated_at=now_iso,
            ),
        ))

    if not staged or (updated := await _atomic_budget_update(db, root_id, deltas, locked_root=run if run.parent_run_id is None else None)) is None:
        return
    tid = int(updated["tenant_id"])
    for key, entry in staged:
        _stage_op(db, tid, root_id, key, entry)
        if entry.kind == "model" and entry.status == "unknown":
            _record_unknown_model_audit(
                db, updated, entry.op_id, run_id=entry.run_id, active=True,
                calls=entry.calls, reserved_tokens=entry.reserved_tokens, role=entry.role,
                disposition=entry.disposition, updated_at=entry.updated_at,
            )


async def initialize_root_budget(
    db: AsyncSession, root_run_id: str, *, max_total_actions: int | None = None,
    max_model_calls: int | None = None, max_total_tokens: int | None = None, max_pending_unknown_model_ops: int | None = None,
) -> RootBudgetSnapshot:
    """显式初始化或调整根任务的持久化配额上限（保留已有累计结算、预留与 UNKNOWN 待核对占用）。"""
    for val, name in (
        (max_total_actions, "max_total_actions"), (max_model_calls, "max_model_calls"),
        (max_total_tokens, "max_total_tokens"), (max_pending_unknown_model_ops, "max_pending_unknown_model_ops"),
    ):
        _validate_positive_int_opt(val, name)
    values: dict[str, Any] = {AgentRun.root_budget_version.key: AgentRun.root_budget_version + 1}
    for col, val in (
        ("root_max_total_actions", max_total_actions), ("root_max_model_calls", max_model_calls),
        ("root_max_total_tokens", max_total_tokens), ("root_max_pending_unknown_model_ops", max_pending_unknown_model_ops),
    ):
        if val is not None:
            values[col] = int(val)
    row = (
        await db.execute(
            update(AgentRun).where(AgentRun.id == root_run_id).values(**values)
            .returning(*_BUDGET_RETURN_COLS).execution_options(synchronize_session=False)
        )
    ).mappings().first()
    if row is None:
        raise RunNotFoundError("根运行不存在")
    result = dict(row)
    target = db.sync_session.identity_map.get((AgentRun, (root_run_id,), None)) if getattr(db, "sync_session", None) else None
    if target is not None:
        for name in _BUDGET_COLS:
            setattr(target, name, result[name])
        target.root_budget_version = result["root_budget_version"]
    return await _snapshot_with_ops(db, result)


async def load_root_budget_tracker(db: AsyncSession, *, run_id: str) -> RootBudgetSnapshot | None:
    """只读加载所属根任务的累计预算四桶快照（合并整型列与轻量运行态操作跟踪）。"""
    row = await _fetch_root_row(db, await resolve_root_run_id(db, run_id))
    return await _snapshot_with_ops(db, row) if row is not None else None


async def reserve_root_budget_action(
    db: AsyncSession, *, run_id: str, action_id: str, units: int = 1,
    max_total_actions: int | None = None, locked_root: AgentRun | None = None,
) -> tuple[bool, RootBudgetSnapshot]:
    """通过 PG/SQLite 通用原子条件 UPDATE 校验并预留根任务操作配额。"""
    _validate_positive_int_opt(max_total_actions, "max_total_actions")
    req_units, op_key = int(units), _action_key(action_id)
    root_row, _, op_state = await _locate_root_op(db, run_id, op_key, locked_root=locked_root, follow_holder=False)
    if root_row is None:
        raise RunNotFoundError("根运行不存在")
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    if req_units <= 0 or (op_state is not None and op_state.status in ("reserved", "unknown", "settled")):
        return True, await _snapshot_with_ops(db, root_row)
    updated = await _atomic_budget_update(
        db, root_id, {"root_reserved_actions": req_units},
        guards=_budget_cap_guards(add_actions=req_units), locked_root=locked_root,
    )
    if updated is None:
        fresh = await _fetch_root_row(db, root_id)
        if fresh is None:
            raise RunNotFoundError("根运行不存在")
        return False, await _snapshot_with_ops(db, fresh)
    _stage_op(db, tid, root_id, op_key, _BudgetOp("action", action_id, "reserved", units=req_units, run_id=run_id))
    return True, await _snapshot_with_ops(db, updated)


async def settle_root_budget_action(
    db: AsyncSession, *, run_id: str, action_id: str, actual_units: int = 1, unknown: bool = False,
) -> RootBudgetSnapshot | None:
    """按 action_id 幂等结算实际用量；迟到结算精确路由至持有根并回查 yp_run_tool_action 防重计。"""
    op_key = _action_key(action_id)
    root_row, _, op_state = await _locate_root_op(db, run_id, op_key)
    if root_row is None:
        return None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    if op_state is not None and op_state.status == "settled":
        return await _snapshot_with_ops(db, root_row)
    if op_state is None and not unknown and await _is_tool_action_settled_in_db(db, tenant_id=tid, action_id=action_id):
        return await _snapshot_with_ops(db, root_row)
    prev_status, prev_units = (op_state.status, int(op_state.units)) if op_state is not None else ("none", 0)
    deltas: dict[str, int] = (
        {"root_reserved_actions": -prev_units}
        if prev_status == "reserved"
        else ({"root_unknown_actions": -prev_units} if prev_status == "unknown" else {})
    )
    if unknown:
        unk_units = max(prev_units, max(1, int(actual_units)))
        deltas["root_unknown_actions"] = deltas.get("root_unknown_actions", 0) + unk_units
        entry = _BudgetOp("action", action_id, "unknown", units=unk_units, run_id=run_id, disposition="action_unknown")
    else:
        final_units = max(0, int(actual_units))
        deltas["root_settled_actions"] = final_units
        if action_id.startswith("subagent:") and final_units > 0:
            deltas["root_settled_subagent_spawns"] = final_units
        entry = _BudgetOp("action", action_id, "settled", run_id=run_id, settled_domains=frozenset({"ac"}))
    updated = await _atomic_budget_update(db, root_id, deltas)
    if updated is None:
        return None
    _stage_op(db, tid, root_id, op_key, entry)
    return await _snapshot_with_ops(db, updated)


async def release_root_budget_action(
    db: AsyncSession, *, run_id: str, action_id: str, locked_root: AgentRun | None = None,
) -> RootBudgetSnapshot | None:
    """释放未实际发出的动作预留配额。"""
    op_key = _action_key(action_id)
    root_row, _, op_state = await _locate_root_op(db, run_id, op_key, locked_root=locked_root, require_statuses=("reserved", "unknown"))
    if root_row is None:
        return None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    if op_state is None or op_state.status not in ("reserved", "unknown"):
        return await _snapshot_with_ops(db, root_row)
    col = "root_reserved_actions" if op_state.status == "reserved" else "root_unknown_actions"
    eff_locked = locked_root if (locked_root is not None and locked_root.id == root_id) else None
    updated = await _atomic_budget_update(db, root_id, {col: -op_state.units}, locked_root=eff_locked)
    if updated is None:
        return None
    _stage_op(db, tid, root_id, op_key, _BudgetOp("action", action_id, "released", run_id=run_id))
    return await _snapshot_with_ops(db, updated)


async def reserve_root_model_call(
    db: AsyncSession, *, run_id: str, op_id: str, calls: int = 1, reserve_tokens: int | None = None,
    estimated_input_tokens: int = 0, requested_max_output_tokens: int | None = None, role: str = "primary",
    locked_root: AgentRun | None = None, attempt: AttemptRef | None = None,
    max_pending_unknown_model_ops: int | None = None, run_settings: RunRuntimeSettings | None = None,
) -> tuple[bool, str | None, RootBudgetSnapshot | None]:
    """通过 PG/SQLite 通用原子条件 UPDATE 预留模型调用次数与 input+output Token 配额。"""
    units, clean_role = max(0, int(calls)), (str(role or "primary").strip() or "primary")
    root_row, current_run, op_state = await _locate_root_op(db, run_id, op_id, locked_root=locked_root, load_run=True, follow_holder=False)
    if root_row is None:
        return True, None, None
    if attempt is not None and not _run_matches_active_attempt(current_run, attempt):
        raise RunConflictError("执行器租约已失效，拒绝过期尝试预留模型预算")
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    if op_state is not None and (op_state.status in ("reserved", "unknown", "settled", "written_off") or "mc" in op_state.settled_domains):
        return True, None, await _snapshot_with_ops(db, root_row)

    snap = _snap_from_row(root_row)
    eff_max_unk = _resolve_effective_max_pending_unknown_model_ops(
        root_row, max_pending_unknown_model_ops=max_pending_unknown_model_ops, run_settings=run_settings,
    )
    if snap.unknown_model_ops_count >= eff_max_unk:
        return False, "root_unknown_model_ops_backpressure_exceeded", await _snapshot_with_ops(db, root_row)
    eff_max_out = (
        current_run.agent_max_output_tokens
        if (current_run is not None and current_run.agent_max_output_tokens is not None)
        else root_row["agent_max_output_tokens"]
    )
    eff_res, _clamped, exhausted = _compute_effective_token_reservation(
        snap, reserve_tokens=reserve_tokens, agent_max_output_tokens=eff_max_out,
        estimated_input_tokens=estimated_input_tokens, requested_max_output_tokens=requested_max_output_tokens,
    )
    tok_over = snap.max_total_tokens is not None and (
        snap.committed_and_reserved_tokens >= snap.max_total_tokens
        or (eff_res > 0 and snap.committed_and_reserved_tokens + eff_res > snap.max_total_tokens)
    )
    if exhausted or tok_over:
        return False, "root_tokens_budget_exceeded", await _snapshot_with_ops(db, root_row)
    if units > 0 and snap.max_model_calls is not None and snap.committed_and_reserved_model_calls + units > snap.max_model_calls:
        return False, "root_model_calls_budget_exceeded", await _snapshot_with_ops(db, root_row)
    if units == 0 and eff_res == 0:
        return True, None, await _snapshot_with_ops(db, root_row)

    deltas = {k: v for k, v in (("root_reserved_model_calls", units), ("root_reserved_tokens", eff_res)) if v > 0}
    updated = await _atomic_budget_update(
        db, root_id, deltas,
        guards=_budget_cap_guards(add_calls=units, add_tokens=eff_res, max_unk_ops=eff_max_unk),
        locked_root=locked_root,
    )
    if updated is None:
        fresh = await _fetch_root_row(db, root_id)
        if fresh is None:
            return True, None, None
        fs = await _snapshot_with_ops(db, fresh)
        if fs.unknown_model_ops_count >= eff_max_unk:
            return False, "root_unknown_model_ops_backpressure_exceeded", fs
        tok_hit = fs.max_total_tokens is not None and (
            fs.committed_and_reserved_tokens >= fs.max_total_tokens
            or (eff_res > 0 and fs.committed_and_reserved_tokens + eff_res > fs.max_total_tokens)
        )
        return False, ("root_tokens_budget_exceeded" if tok_hit else "root_model_calls_budget_exceeded"), fs
    _stage_op(db, tid, root_id, op_id, _BudgetOp("model", op_id, "reserved", calls=units, reserved_tokens=eff_res, role=clean_role, run_id=run_id))
    return True, None, await _snapshot_with_ops(db, updated)


async def settle_root_model_usage(
    db: AsyncSession, *, run_id: str, op_id: str, model_calls: int = 0, total_tokens: int = 0,
    steps: int = 0, role: str | None = None, locked_root: AgentRun | None = None, attempt: AttemptRef | None = None,
) -> RootBudgetSnapshot | None:
    """按 op_id 幂等结算模型调用次数、Token 消耗与步骤数；仅在关闭既有 UNKNOWN 记录时补写审计销账行。"""
    root_row, current_run, op_state = await _locate_root_op(
        db, run_id, op_id, locked_root=locked_root, load_run=(attempt is not None), follow_holder=(locked_root is None),
        for_update=True, sync_unknown_audit=True,
    )
    if root_row is None:
        return None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    had_res = op_state is not None and op_state.status == "reserved"
    had_unk = op_state is not None and op_state.status == "unknown"
    domains = set(op_state.settled_domains) if op_state is not None else set()
    if (
        (attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not had_res and not had_unk)
        or (op_state is not None and op_state.status == "written_off")
    ):
        return await _snapshot_with_ops(db, root_row)

    eff_role = str(role or (op_state.role if op_state else "") or "primary").strip() or "primary"
    calls, tokens, step_inc = max(0, int(model_calls)), max(0, int(total_tokens)), max(0, int(steps))
    deltas: dict[str, int] = {}
    if had_res and op_state is not None:
        if op_state.calls > 0:
            deltas["root_reserved_model_calls"] = -op_state.calls
        if op_state.reserved_tokens > 0:
            deltas["root_reserved_tokens"] = -op_state.reserved_tokens
    elif had_unk and op_state is not None:
        deltas["root_unknown_model_ops_count"] = -1
        if op_state.calls > 0:
            deltas["root_unknown_model_calls"] = -op_state.calls
        if op_state.reserved_tokens > 0:
            deltas["root_unknown_tokens"] = -op_state.reserved_tokens
    sc, st = 0, 0
    if calls > 0 and (had_unk or "mc" not in domains):
        deltas["root_settled_model_calls"], sc = calls, calls
        domains.add("mc")
        if tokens == 0:
            domains.add("mt")
    if tokens > 0 and (had_unk or "mt" not in domains):
        deltas["root_settled_total_tokens"], st = tokens, tokens
        domains.add("mt")
    if had_unk and calls == 0 and tokens == 0:
        domains.update(("mc", "mt"))
    if step_inc > 0 and "st" not in domains:
        deltas["root_settled_steps"] = step_inc
        domains.add("st")
    if not had_res and not had_unk and not deltas:
        return await _snapshot_with_ops(db, root_row)
    unk_guards: list[ColumnElement[bool]] = []
    if had_unk and op_state is not None:
        unk_guards.append(AgentRun.root_unknown_model_ops_count >= 1)
        if op_state.calls > 0:
            unk_guards.append(AgentRun.root_unknown_model_calls >= op_state.calls)
        if op_state.reserved_tokens > 0:
            unk_guards.append(AgentRun.root_unknown_tokens >= op_state.reserved_tokens)
    updated = await _atomic_budget_update(
        db, root_id, deltas,
        guards=tuple(unk_guards),
        locked_root=locked_root if (locked_root and locked_root.id == root_id) else None,
    )
    if updated is None:
        fresh = await _fetch_root_row(db, root_id)
        return (await _snapshot_with_ops(db, fresh)) if fresh is not None else None
    _stage_op(
        db, tid, root_id, op_id,
        _BudgetOp("model", op_id, "settled", role=eff_role, run_id=run_id, settled_domains=frozenset(domains)),
        role_delta=(sc, st),
    )
    if had_unk:
        _record_unknown_model_audit(db, updated, op_id, run_id=run_id, active=False, role=eff_role)
    return await _snapshot_with_ops(db, updated)


async def mark_root_model_call_unknown(
    db: AsyncSession, *, run_id: str, op_id: str, calls: int = 1, estimated_tokens: int | None = None,
    role: str | None = None, disposition: str = "stream_interrupted_unknown", attempt: AttemptRef | None = None,
) -> RootBudgetSnapshot | None:
    """将中断/取消且缺最终回执的模型调用转为保守 UNKNOWN 占用并写单条人工核销审计事件。"""
    root_row, current_run, op_state = await _locate_root_op(
        db, run_id, op_id, load_run=(attempt is not None), for_update=True, sync_unknown_audit=True,
    )
    if root_row is None:
        return None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    had_res = op_state is not None and op_state.status == "reserved"
    had_unk = op_state is not None and op_state.status == "unknown"
    domains = op_state.settled_domains if op_state is not None else frozenset()
    if (
        (attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not had_res and not had_unk)
        or (op_state is not None and op_state.status in ("settled", "written_off"))
        or "mc" in domains or "mt" in domains
    ):
        return await _snapshot_with_ops(db, root_row)

    prev_c, prev_t = (op_state.calls, op_state.reserved_tokens) if op_state is not None else (0, 0)
    cand_t = int(estimated_tokens) if (estimated_tokens is not None and int(estimated_tokens) > 0) else prev_t
    new_c = max(prev_c, max(1, int(calls)))
    new_t = max(prev_t, max(0, cand_t)) if had_unk else max(0, cand_t)
    eff_role = str(role or (op_state.role if op_state else "") or "primary").strip() or "primary"
    eff_run_id, now_iso = run_id or (op_state.run_id if op_state else None), datetime.now(timezone.utc).isoformat(timespec="seconds")
    if had_res:
        deltas = {
            "root_reserved_model_calls": -prev_c, "root_reserved_tokens": -prev_t,
            "root_unknown_model_ops_count": 1, "root_unknown_model_calls": new_c, "root_unknown_tokens": new_t,
        }
    elif had_unk:
        deltas = {"root_unknown_model_calls": new_c - prev_c, "root_unknown_tokens": new_t - prev_t}
    else:
        deltas = {"root_unknown_model_ops_count": 1, "root_unknown_model_calls": new_c, "root_unknown_tokens": new_t}
    updated = await _atomic_budget_update(db, root_id, deltas)
    if updated is None:
        return None
    _stage_op(
        db, tid, root_id, op_id,
        _BudgetOp(
            "model", op_id, "unknown", calls=new_c, reserved_tokens=new_t,
            role=eff_role, run_id=eff_run_id, disposition=disposition, updated_at=now_iso,
        ),
    )
    _record_unknown_model_audit(
        db, updated, op_id, run_id=eff_run_id, active=True,
        calls=new_c, reserved_tokens=new_t, role=eff_role, disposition=disposition, updated_at=now_iso,
    )
    return await _snapshot_with_ops(db, updated)


async def write_off_root_unknown_model_call(
    db: AsyncSession, *, run_id: str, op_id: str, calls: int | None = None, tokens: int | None = None,
    reason: str = "operator_write_off", actor_id: int | None = None,
) -> tuple[bool, RootBudgetSnapshot | None]:
    """显式核销单笔 UNKNOWN 模型调用至 written_off_*（严禁混入 settled_*）并写合规审计记录。"""
    root_row, _, op_state = await _locate_root_op(
        db, run_id, op_id, require_statuses=("unknown",), for_update=True, sync_unknown_audit=True,
    )
    if root_row is None:
        return False, None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    if op_state is None or op_state.status != "unknown":
        return False, await _snapshot_with_ops(db, root_row)
    prev_c, prev_t = max(0, int(op_state.calls)), max(0, int(op_state.reserved_tokens))
    eff_c = prev_c if calls is None else max(0, int(calls))
    eff_t = prev_t if tokens is None else max(0, int(tokens))
    eff_role = str(op_state.role or "primary").strip() or "primary"
    write_off_guards: list[ColumnElement[bool]] = [AgentRun.root_unknown_model_ops_count >= 1]
    if prev_c > 0:
        write_off_guards.append(AgentRun.root_unknown_model_calls >= prev_c)
    if prev_t > 0:
        write_off_guards.append(AgentRun.root_unknown_tokens >= prev_t)
    updated = await _atomic_budget_update(
        db, root_id,
        {
            "root_unknown_model_ops_count": -1, "root_unknown_model_calls": -prev_c, "root_unknown_tokens": -prev_t,
            "root_written_off_model_calls": eff_c, "root_written_off_tokens": eff_t,
        },
        guards=tuple(write_off_guards),
    )
    if updated is None:
        fresh = await _fetch_root_row(db, root_id)
        return False, (await _snapshot_with_ops(db, fresh) if fresh is not None else None)
    _stage_op(db, tid, root_id, op_id, _BudgetOp("model", op_id, "written_off", role=eff_role, run_id=run_id, settled_domains=frozenset({"mc", "mt"})))
    _record_unknown_model_audit(db, updated, op_id, run_id=run_id, active=False, role=eff_role)
    _add_budget_audit(
        db, updated, op_id, ROOT_BUDGET_OP_AUDIT_ACTION,
        {"outcome": "written_off", "run_id": run_id, "domains": ["mc", "mt"], "model_calls": 0, "total_tokens": 0,
         "role": eff_role[:64], "written_off_calls": eff_c, "written_off_tokens": eff_t, "reason": str(reason).strip()[:64]},
        actor_id=actor_id,
    )
    return True, await _snapshot_with_ops(db, updated)


async def settle_root_step(
    db: AsyncSession, *, run_id: str, step_op_id: str, steps: int = 1, locked_root: AgentRun | None = None,
) -> RootBudgetSnapshot | None:
    """在步骤检查点落盘事务内按 step_op_id 独立幂等结算 Agent 推理步数。"""
    step_inc = max(0, int(steps))
    if step_inc <= 0:
        return None
    op_key = _step_key(step_op_id)
    root_row, _, op_state = await _locate_root_op(db, run_id, op_key, locked_root=locked_root, follow_holder=False)
    if root_row is None:
        return None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    if op_state is not None and (op_state.status == "settled" or "st" in op_state.settled_domains):
        return await _snapshot_with_ops(db, root_row)
    updated = await _atomic_budget_update(db, root_id, {"root_settled_steps": step_inc}, locked_root=locked_root)
    if updated is None:
        return None
    _stage_op(db, tid, root_id, op_key, _BudgetOp("step", step_op_id, "settled", run_id=run_id, settled_domains=frozenset({"st"})))
    return await _snapshot_with_ops(db, updated)


async def release_root_model_call(
    db: AsyncSession, *, run_id: str, op_id: str, attempt: AttemptRef | None = None,
) -> RootBudgetSnapshot | None:
    """释放发包前中止（not_sent）的模型调用与 Token 预留额度。"""
    root_row, current_run, op_state = await _locate_root_op(db, run_id, op_id, load_run=(attempt is not None), require_statuses=("reserved",))
    if root_row is None:
        return None
    root_id, tid = str(root_row["id"]), int(root_row["tenant_id"])
    is_res = op_state is not None and op_state.status == "reserved"
    if not is_res or op_state is None or (attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not is_res):
        return await _snapshot_with_ops(db, root_row)
    updated = await _atomic_budget_update(db, root_id, {"root_reserved_model_calls": -op_state.calls, "root_reserved_tokens": -op_state.reserved_tokens})
    if updated is None:
        return None
    _stage_op(db, tid, root_id, op_id, _BudgetOp("model", op_id, "released", role=op_state.role, run_id=run_id, settled_domains=frozenset({"mc", "mt"})))
    return await _snapshot_with_ops(db, updated)


async def transfer_root_budget_reservations(
    db: AsyncSession, *, old_root_id: str, new_root_id: str | None,
    transferred_run_ids: Sequence[str], ensure_subagent_run_ids: Sequence[str] = (),
) -> dict[str, Any]:
    """受控转交时原子迁移旧根上的在途动作/模型/Token/UNKNOWN 预留至新根，目标根额度不足即抛 RootBudgetExceededError。"""
    unique_runs = list(dict.fromkeys(str(r).strip() for r in transferred_run_ids if str(r).strip()))
    ensure_subs = list(dict.fromkeys(str(r).strip() for r in ensure_subagent_run_ids if str(r).strip()))
    if (not unique_runs and not ensure_subs) or new_root_id == old_root_id or (old_row := await _fetch_root_row(db, old_root_id)) is None:
        return {}
    new_row = await _fetch_root_row(db, new_root_id) if new_root_id else None
    old_tid, scan_ids = int(old_row["tenant_id"]), list(dict.fromkeys([*unique_runs, *ensure_subs]))
    run_set = set(scan_ids)
    raw_aids = (await db.scalars(select(RunToolAction.id).where(RunToolAction.run_id.in_(scan_ids)))).all()
    extra_ids = {s for aid in raw_aids if (c := str(aid).strip()) for s in (c, f"tool_action:{c}")}
    old_ops, _, _ = _get_root_view(db, old_tid, old_root_id)

    res_act: dict[str, int] = {}
    unk_act: dict[str, int] = {}
    act_owners: dict[str, str] = {}
    res_calls: dict[str, int] = {}
    res_toks: dict[str, int] = {}
    mod_owners: dict[str, str] = {}
    mod_roles: dict[str, str] = {}
    unk_mod: dict[str, dict[str, Any]] = {}
    settled_act = {e.op_id for e in old_ops.values() if e.kind == "action" and e.status == "settled"}
    old_res_act_keys: set[str] = set()
    for e in old_ops.values():
        if e.status not in ("reserved", "unknown"):
            continue
        if e.kind == "action":
            owner = _action_belongs_to_runs(e.op_id, e.run_id, run_set, extra_ids)
            if owner is not None or e.op_id in extra_ids:
                (res_act if e.status == "reserved" else unk_act)[e.op_id] = max(0, int(e.units or 0))
                if e.status == "reserved":
                    old_res_act_keys.add(e.op_id)
                if owner:
                    act_owners[e.op_id] = owner
        elif e.kind == "model" and (owner := _model_op_belongs_to_runs(e.op_id, e.run_id, run_set)) is not None:
            if e.status == "reserved":
                if e.calls > 0:
                    res_calls[e.op_id] = int(e.calls)
                if e.reserved_tokens > 0:
                    res_toks[e.op_id] = int(e.reserved_tokens)
                mod_owners[e.op_id], mod_roles[e.op_id] = owner, e.role or "primary"
            else:
                unk_mod[e.op_id] = {**e.to_unknown_dict(), "run_id": owner}
    for rid in ensure_subs:
        sk = f"subagent:{rid}"
        if sk not in res_act and sk not in unk_act and sk not in settled_act:
            res_act[sk], act_owners[sk] = 1, rid

    updated_new: dict[str, Any] | None = None
    if new_row is not None and new_root_id is not None:
        new_tid = int(new_row["tenant_id"])
        new_ops, _, _ = _get_root_view(db, new_tid, new_root_id)
        ex_act = {e.op_id for e in new_ops.values() if e.kind == "action" and e.status in ("reserved", "unknown", "settled")}
        ex_mod = {e.op_id for e in new_ops.values() if e.kind == "model" and e.status in ("reserved", "unknown")}
        new_unk_mod = {k: v for k, v in unk_mod.items() if k not in ex_mod}
        add_ra = sum(v for k, v in res_act.items() if k not in ex_act and v > 0)
        add_ua = sum(v for k, v in unk_act.items() if k not in ex_act and v > 0)
        add_uo = len(new_unk_mod)
        add_rc = sum(v for k, v in res_calls.items() if k not in ex_mod and v > 0)
        add_uc = sum(max(0, int(v.get("calls") or 0)) for v in new_unk_mod.values())
        add_rt = sum(v for k, v in res_toks.items() if k not in ex_mod and v > 0)
        add_ut = sum(max(0, int(v.get("reserved_tokens") or 0)) for v in new_unk_mod.values())
        eff_max_unk = _resolve_effective_max_pending_unknown_model_ops(new_row)
        guards = _budget_cap_guards(
            add_actions=add_ra + add_ua, add_calls=add_rc + add_uc, add_tokens=add_rt + add_ut,
            add_unk_ops=add_uo, max_unk_ops=eff_max_unk if add_uo > 0 else None,
            check_token_room=(add_rc + add_uc > 0 and add_rt + add_ut == 0),
        )
        updated_new = await _atomic_budget_update(
            db, new_root_id,
            {"root_reserved_actions": add_ra, "root_unknown_actions": add_ua, "root_reserved_model_calls": add_rc,
             "root_reserved_tokens": add_rt, "root_unknown_model_ops_count": add_uo, "root_unknown_model_calls": add_uc, "root_unknown_tokens": add_ut},
            guards=guards,
        )
        if updated_new is None:
            fresh = await _fetch_root_row(db, new_root_id)
            sn = _snap_from_row(fresh) if fresh is not None else RootBudgetSnapshot()
            if sn.max_total_actions is not None and sn.committed_and_reserved + add_ra + add_ua > sn.max_total_actions:
                reason = "root_actions_budget_exceeded"
            elif add_uo > 0 and sn.unknown_model_ops_count + add_uo > eff_max_unk:
                reason = "root_unknown_model_ops_backpressure_exceeded"
            elif (add_rc + add_uc) > 0 and sn.max_model_calls is not None and sn.committed_and_reserved_model_calls + add_rc + add_uc > sn.max_model_calls:
                reason = "root_model_calls_budget_exceeded"
            else:
                reason = "root_tokens_budget_exceeded"
            raise RootBudgetExceededError(f"目标根运行 {new_root_id} 预算不足（{reason}），拒绝转交在途任务")
        for aid, u in (*res_act.items(), *unk_act.items()):
            if aid not in ex_act and u > 0:
                is_unk = aid in unk_act
                _stage_op(
                    db, new_tid, new_root_id, _action_key(aid),
                    _BudgetOp("action", aid, "unknown" if is_unk else "reserved", units=u, run_id=act_owners.get(aid), disposition="action_unknown"),
                )
        for oid in set(res_calls) | set(res_toks):
            if oid not in ex_mod:
                _stage_op(
                    db, new_tid, new_root_id, oid,
                    _BudgetOp(
                        "model", oid, "reserved", calls=res_calls.get(oid, 0),
                        reserved_tokens=res_toks.get(oid, 0), role=mod_roles.get(oid, "primary"), run_id=mod_owners.get(oid),
                    ),
                )
        for oid, item in new_unk_mod.items():
            u_calls, u_tok = int(item.get("calls") or 0), int(item.get("reserved_tokens") or 0)
            u_role, u_disp = str(item.get("role") or "primary"), str(item.get("disposition") or "stream_interrupted_unknown")
            _stage_op(
                db, new_tid, new_root_id, oid,
                _BudgetOp(
                    "model", oid, "unknown", calls=u_calls, reserved_tokens=u_tok,
                    role=u_role, run_id=item.get("run_id"), disposition=u_disp, updated_at=item.get("updated_at"),
                ),
            )
            _record_unknown_model_audit(
                db, updated_new, oid, run_id=item.get("run_id"), active=True, calls=u_calls,
                reserved_tokens=u_tok, role=u_role, disposition=u_disp,
                updated_at=item.get("updated_at"), transferred_from_root_id=old_root_id,
            )

    updated_old = await _atomic_budget_update(
        db, old_root_id,
        {"root_reserved_actions": -sum(res_act[k] for k in old_res_act_keys), "root_unknown_actions": -sum(unk_act.values()),
         "root_reserved_model_calls": -sum(res_calls.values()), "root_reserved_tokens": -sum(res_toks.values()),
         "root_unknown_model_ops_count": -len(unk_mod),
         "root_unknown_model_calls": -sum(max(0, int(v.get("calls") or 0)) for v in unk_mod.values()),
         "root_unknown_tokens": -sum(max(0, int(v.get("reserved_tokens") or 0)) for v in unk_mod.values())},
    )
    moved = updated_new is not None and new_root_id is not None
    for aid in (*old_res_act_keys, *unk_act):
        _stage_op(db, old_tid, old_root_id, _action_key(aid), _BudgetOp("action", aid, "transferred"), set_holder=not moved)
    for oid in (*set(res_calls) | set(res_toks), *unk_mod):
        _stage_op(db, old_tid, old_root_id, oid, _BudgetOp("model", oid, "transferred"), set_holder=not moved)
    if updated_old is not None:
        to_root = new_root_id if moved else None
        for oid, item in unk_mod.items():
            _record_unknown_model_audit(
                db, updated_old, oid, run_id=item.get("run_id"), active=False,
                calls=int(item.get("calls") or 0), reserved_tokens=int(item.get("reserved_tokens") or 0),
                role=str(item.get("role") or "primary"),
                disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
                updated_at=item.get("updated_at"), transferred_to_root_id=to_root,
            )
    return {
        "reserved_actions": res_act, "unknown_actions": unk_act, "action_owners": act_owners,
        "reserved_model_calls": res_calls, "reserved_tokens": res_toks,
        "unknown_model_ops": unk_mod, "model_owners": mod_owners, "model_roles": mod_roles,
    }


# ---------------------------------------------------------------------------
# 运行期事件写入、AG-UI 帧回放与任务清单持久化（原 runs/events.py）
# ---------------------------------------------------------------------------

STANDARD_AG_UI_EVENT_TYPES: frozenset[str] = frozenset(item.value for item in EventType)


@dataclass(frozen=True, slots=True)
class RunningEventDraft:
    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None
    ag_ui_seq: int | None = None
    ag_ui_chunks: dict | None = None


def _expand_ag_ui_row(
    details: Mapping[str, Any] | None,
    ag_ui_seq: int | None,
    ag_ui_chunks: Mapping[str, Any] | None,
    *,
    after: int,
    through: int | None,
    max_frames: int | None,
    out: list[dict[str, Any]],
) -> None:
    """将单条已规范化的 AG-UI 事件行（普通行或折叠块）展开为纯值帧字典，不修改 ORM 状态。"""
    if ag_ui_seq is None or not isinstance(details, Mapping):
        return
    if (
        isinstance(ag_ui_chunks, Mapping)
        and ag_ui_chunks.get("start") is not None
        and isinstance(ag_ui_chunks.get("lens"), list)
        and len(ag_ui_chunks["lens"]) > 0
    ):
        start_seq = int(ag_ui_chunks["start"])
        lens = [max(0, int(item)) for item in ag_ui_chunks["lens"]]
        end_seq = start_seq + len(lens) - 1
        if end_seq <= after or (through is not None and start_seq > through):
            return
        full_delta = str(details.get("delta") or "")
        first_idx = max(0, after + 1 - start_seq)
        offset = sum(lens[:first_idx])
        for idx in range(first_idx, len(lens)):
            seq = start_seq + idx
            if through is not None and seq > through:
                break
            if max_frames is not None and len(out) >= max_frames:
                break
            chunk_len = lens[idx]
            slice_text = full_delta[offset : offset + chunk_len]
            offset += chunk_len
            frame_event = dict(details)
            frame_event["delta"] = slice_text
            out.append({"sequence": seq, "event": frame_event})
        return

    seq = int(ag_ui_seq)
    if seq > after and (through is None or seq <= through) and (max_frames is None or len(out) < max_frames):
        out.append({"sequence": seq, "event": dict(details)})


async def max_ag_ui_seq(db: AsyncSession, run_id: str) -> int:
    """查询指定运行已持久化 AG-UI 协议帧的最大连续序号（单条纯索引聚合）。"""
    max_seq = await db.scalar(
        select(func.max(AgentRunEvent.ag_ui_seq)).where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
        )
    )
    return int(max_seq or 0)


async def max_ag_ui_seqs_batch(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    """批量查询多个运行已持久化 AG-UI 协议帧的最大连续序号（单条 GROUP BY 索引聚合）。"""
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEvent.run_id, func.max(AgentRunEvent.ag_ui_seq))
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .group_by(AgentRunEvent.run_id)
        )
    ).all()
    return {rid: int(max_seq or 0) for rid, max_seq in rows}


async def replay_ag_ui_frames(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
    limit: int = 200,
    through: int | None = None,
) -> list[dict[str, Any]]:
    """从持久化事件表中通过单条纯索引查询按游标展开连续 AG-UI 纯值帧。"""
    if after < 0 or not 1 <= limit <= 500 or (through is not None and through < 0):
        raise ValueError("无效的 AG-UI 事件游标或数量")
    if through is not None:
        if through <= after:
            return []
        effective_limit = min(limit, through - after)
    else:
        effective_limit = limit

    stmt = (
        select(AgentRunEvent.details, AgentRunEvent.ag_ui_seq, AgentRunEvent.ag_ui_chunks)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            AgentRunEvent.ag_ui_seq > after,
        )
        .order_by(AgentRunEvent.ag_ui_seq.asc(), AgentRunEvent.sequence.asc())
        .limit(effective_limit)
    )
    frames: list[dict[str, Any]] = []
    for details, ag_ui_seq, ag_ui_chunks in (await db.execute(stmt)).all():
        _expand_ag_ui_row(
            details,
            ag_ui_seq,
            ag_ui_chunks,
            after=after,
            through=through,
            max_frames=effective_limit,
            out=frames,
        )
        if len(frames) >= effective_limit:
            break
    return frames


async def load_ag_ui_frames_by_runs(
    db: AsyncSession,
    run_ids: Sequence[str],
) -> dict[str, list[dict[str, Any]]]:
    """批量加载多个运行的标准 AG-UI 1.0 事件帧并展开折叠块为连续 1-based 纯值帧。"""
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(
                AgentRunEvent.run_id,
                AgentRunEvent.details,
                AgentRunEvent.ag_ui_seq,
                AgentRunEvent.ag_ui_chunks,
            )
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                AgentRunEvent.ag_ui_seq.is_not(None),
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.ag_ui_seq, AgentRunEvent.sequence)
        )
    ).all()
    frames_by_run: dict[str, list[dict[str, Any]]] = {rid: [] for rid in unique_ids}
    for rid, details, ag_ui_seq, ag_ui_chunks in rows:
        _expand_ag_ui_row(
            details,
            ag_ui_seq,
            ag_ui_chunks,
            after=0,
            through=None,
            max_frames=None,
            out=frames_by_run[rid],
        )
    return frames_by_run


async def count_ag_ui_events(db: AsyncSession, run_id: str) -> int:
    total = await db.scalar(
        select(func.count())
        .select_from(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
        )
    )
    return int(total or 0)


async def count_ag_ui_events_batch(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEvent.run_id, func.count())
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .group_by(AgentRunEvent.run_id)
        )
    ).all()
    return {rid: int(cnt) for rid, cnt in rows}


async def replay_ag_ui_events(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
    limit: int = 200,
    through: int | None = None,
) -> list[AgentRunEvent]:
    if after < 0 or not 1 <= limit <= 500 or (through is not None and through < 0):
        raise ValueError("无效的 AG-UI 事件游标或数量")
    if through is not None:
        if through <= after:
            return []
        limit = min(limit, through - after)
    statement = (
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
        )
        .order_by(AgentRunEvent.sequence)
        .offset(after)
        .limit(limit)
    )
    return list((await db.scalars(statement)).all())


async def replay_published_artifact_events(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
) -> list[AgentRunEvent]:
    """查询指定运行在游标之后已发布的交付产物事件（驱动 SSE y-point.resource / y-point.subagent-resource）。"""
    statement = (
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.sequence > after,
            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
        )
        .order_by(AgentRunEvent.sequence)
    )
    return list((await db.scalars(statement)).all())


async def append_running_events(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    items: Sequence[RunningEventDraft],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    if not items:
        return []
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if allow_cancel_requested else (RunState.RUNNING,)
    # 并发边界：先按完整 5 列执行权围栏对 AgentRun 行加写锁，再分配序号；
    # 锁序固定为 AgentRun -> AgentRunEventSequence，与 transition_run_state 一致且杜绝接管后旧世代写事件或浪费序号。
    lock_result = await db.execute(
        update(AgentRun)
        .where(
            *attempt_where_clauses(attempt),
            AgentRun.state.in_(states),
        )
        .values(heartbeat_at=AgentRun.heartbeat_at)
        .execution_options(synchronize_session=False)
    )
    if lock_result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    start_seq = await allocate_event_sequences(db, attempt.run_id, len(items))
    events = [
        AgentRunEvent(
            run_id=attempt.run_id,
            sequence=start_seq + offset,
            protocol_version=1,
            event_type=item.event_type,
            state=RunState.RUNNING,
            content=item.content,
            details=item.details,
            tool_call_id=item.tool_call_id,
            tool_name=item.tool_name,
            failure_code=item.failure_code,
            ag_ui_seq=item.ag_ui_seq,
            ag_ui_chunks=item.ag_ui_chunks,
        )
        for offset, item in enumerate(items)
    ]
    db.add_all(events)
    await db.flush()
    return events


async def append_running_event(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    event_type: str,
    *,
    content: str | None = None,
    tool_call_id: str | None = None,
    tool_name: str | None = None,
    failure_code: str | None = None,
    details: dict | None = None,
    allow_cancel_requested: bool = False,
) -> AgentRunEvent:
    events = await append_running_events(
        db,
        run_id,
        attempt,
        [
            RunningEventDraft(
                event_type=event_type,
                content=content,
                tool_call_id=tool_call_id,
                tool_name=tool_name,
                failure_code=failure_code,
                details=details,
            ),
        ],
        allow_cancel_requested=allow_cancel_requested,
    )
    return events[0]


def build_ag_ui_draft(
    event: Mapping[str, Any],
    *,
    ag_ui_seq: int | None = None,
    ag_ui_chunks: dict | None = None,
) -> RunningEventDraft:
    ev_dict = dict(event)
    ev_type = str(ev_dict.get("type") or "")
    delta = ev_dict.get("delta") if isinstance(ev_dict.get("delta"), str) else None
    raw_call_id = ev_dict.get("toolCallId")
    tool_call_id = raw_call_id[:36] if isinstance(raw_call_id, str) and raw_call_id else None
    raw_name = ev_dict.get("toolCallName")
    tool_name = raw_name[:128] if isinstance(raw_name, str) and raw_name else None
    raw_code = ev_dict.get("code")
    failure_code = raw_code[:32] if isinstance(raw_code, str) and raw_code else None
    return RunningEventDraft(
        event_type=ev_type,
        content=delta,
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        failure_code=failure_code,
        details=ev_dict,
        ag_ui_seq=ag_ui_seq,
        ag_ui_chunks=ag_ui_chunks,
    )


async def append_ag_ui_events(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    events: Sequence[Mapping[str, Any]],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    """在持有有效执行租约时批量持久化标准 AG-UI 1.0 事件行。"""
    if not events:
        return []
    base_ag_ui_seq = await max_ag_ui_seq(db, run_id)
    return await append_running_events(
        db,
        run_id,
        attempt,
        [build_ag_ui_draft(ev, ag_ui_seq=base_ag_ui_seq + offset + 1) for offset, ev in enumerate(events)],
        allow_cancel_requested=allow_cancel_requested,
    )


async def append_system_ag_ui_events(
    db: AsyncSession,
    run: AgentRun,
    events: Sequence[Mapping[str, Any]],
) -> list[AgentRunEvent]:
    """在状态迁移事务内无租约限制地持久化标准 AG-UI 1.0 生命周期事件（如 INTERRUPTED/COMPLETED/CANCELLED/ERROR）。"""
    if not events:
        return []
    start_seq = await allocate_event_sequences(db, run.id, len(events))
    base_ag_ui_seq = await max_ag_ui_seq(db, run.id)
    rows: list[AgentRunEvent] = []
    for offset, ev in enumerate(events):
        draft = build_ag_ui_draft(ev, ag_ui_seq=base_ag_ui_seq + offset + 1)
        rows.append(
            AgentRunEvent(
                run_id=run.id,
                sequence=start_seq + offset,
                protocol_version=1,
                event_type=draft.event_type,
                state=run.state,
                content=draft.content,
                details=draft.details,
                tool_call_id=draft.tool_call_id,
                tool_name=draft.tool_name,
                failure_code=draft.failure_code or run.failure_code,
                ag_ui_seq=draft.ag_ui_seq,
                ag_ui_chunks=draft.ag_ui_chunks,
            )
        )
    db.add_all(rows)
    await db.flush()
    return rows


async def persist_run_task_list(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    snapshot: dict,
    *,
    tool_call_id: str | None = None,
) -> AgentRunEvent:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    result = await db.execute(
        update(AgentRun)
        .where(
            *attempt_where_clauses(attempt),
            AgentRun.state == RunState.RUNNING,
            AgentRun.is_deleted == 0,
        )
        .values(task_list=snapshot)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    return await append_running_event(
        db,
        attempt.run_id,
        attempt,
        RunEventType.TASK_LIST_UPDATED,
        tool_call_id=tool_call_id,
        tool_name="write_plan",
        details=snapshot,
    )
