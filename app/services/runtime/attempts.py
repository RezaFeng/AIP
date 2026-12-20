# -*- coding: utf-8 -*-
"""Attempt 执行权五元组 CAS 围栏、认领/排空/失联接管、根任务累计预算账本、PostCommitSignals 与事件落盘。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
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
        committed = bool(session.info.pop("_run_signals_last_tx_committed", False))
        tx_id = id(transaction)
        if not committed:
            frames.pop(tx_id, None)
            if not getattr(transaction, "nested", False) and getattr(transaction, "parent", None) is None:
                frames.clear()
            return
        frame = frames.pop(tx_id, None)
        if frame is None:
            return
        if getattr(transaction, "nested", False):
            parent = getattr(transaction, "parent", None)
            target_key = id(parent) if parent is not None else 0
        else:
            target_key = 0
        target = frames.setdefault(target_key, _PendingSignalFrame())
        target.merge_from(frame)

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


async def _dispatch_control_signals(signals: PostCommitSignals, *, redis_enabled: bool = False) -> None:
    for session_id, project_id in signals.blackboard_scopes:
        await bump_blackboard_scopes(
            session_id=session_id,
            project_id=project_id,
            redis_enabled=redis_enabled,
        )
    for rid in signals.cancels:
        await notify_run_cancel(rid, redis_enabled=redis_enabled)
    for reason in signals.wakeups:
        await notify_worker_wakeup(reason, redis_enabled=redis_enabled)


async def flush_post_commit_signals(
    sessions: async_sessionmaker[AsyncSession],
    signals: PostCommitSignals,
    *,
    redis_enabled: bool = False,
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
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_terminal, redis_enabled=redis_enabled)
    await _dispatch_control_signals(signals, redis_enabled=redis_enabled)


async def drain_run_notifications(db: AsyncSession, *, redis_enabled: bool = False) -> None:
    signals = pop_post_commit_signals(db)
    if not signals:
        return
    if signals.notifications:
        seqs = await get_event_seqs(db, list(signals.notifications))
        for rid, is_terminal in signals.notifications.items():
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_terminal, redis_enabled=redis_enabled)
    await _dispatch_control_signals(signals, redis_enabled=redis_enabled)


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


ROOT_BUDGET_OP_RESERVED_AUDIT_ACTION = "root_budget_op_reserved"
ROOT_BUDGET_OP_AUDIT_ACTION = "root_budget_op_settled"
ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION = "root_budget_op_unknown"
ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE = "root_budget_op"


def _root_budget_op_audit_keys(root_id: str, op_key: str) -> tuple[str, str]:
    op_sha256 = hashlib.sha256(op_key.encode("utf-8")).hexdigest()
    return f"{root_id}:{op_sha256[:36]}", op_sha256


def _action_audit_key(action_id: str) -> str:
    return f"action:{action_id}"


def _step_audit_key(step_op_id: str) -> str:
    return f"step:{step_op_id}"


def _escape_like_prefix(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _is_sqlite_session(db: AsyncSession) -> bool:
    bind = db.get_bind()
    return bind is not None and bind.dialect.name == "sqlite"


def _validate_positive_int_opt(value: int | None, name: str) -> None:
    if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
        raise ValueError(f"{name} 必须为 None 或正整数")


def _snapshot_from_root(
    root: AgentRun,
    *,
    reserved_by_action: dict[str, int] | None = None,
    unknown_pending_by_action: dict[str, int] | None = None,
    reserved_model_calls_by_op: dict[str, int] | None = None,
    reserved_tokens_by_op: dict[str, int] | None = None,
    unknown_model_ops: dict[str, dict[str, Any]] | None = None,
    settled_model_calls_by_role: dict[str, int] | None = None,
    settled_tokens_by_role: dict[str, int] | None = None,
) -> RootBudgetSnapshot:
    return RootBudgetSnapshot(
        max_total_actions=int(root.root_max_total_actions) if root.root_max_total_actions is not None else None,
        settled_actions=max(0, int(root.root_settled_actions or 0)),
        settled_subagent_spawns=max(0, int(root.root_settled_subagent_spawns or 0)),
        reserved_actions=max(0, int(root.root_reserved_actions or 0)),
        unknown_actions=max(0, int(root.root_unknown_actions or 0)),
        max_model_calls=int(root.root_max_model_calls) if root.root_max_model_calls is not None else None,
        settled_model_calls=max(0, int(root.root_settled_model_calls or 0)),
        reserved_model_calls=max(0, int(root.root_reserved_model_calls or 0)),
        unknown_model_calls=max(0, int(root.root_unknown_model_calls or 0)),
        unknown_model_ops_count=max(0, int(root.root_unknown_model_ops_count or 0)),
        written_off_model_calls=max(0, int(root.root_written_off_model_calls or 0)),
        max_total_tokens=int(root.root_max_total_tokens) if root.root_max_total_tokens is not None else None,
        settled_total_tokens=max(0, int(root.root_settled_total_tokens or 0)),
        reserved_tokens=max(0, int(root.root_reserved_tokens or 0)),
        unknown_tokens=max(0, int(root.root_unknown_tokens or 0)),
        written_off_tokens=max(0, int(root.root_written_off_tokens or 0)),
        max_pending_unknown_model_ops=(
            int(root.root_max_pending_unknown_model_ops) if root.root_max_pending_unknown_model_ops is not None else None
        ),
        settled_steps=max(0, int(root.root_settled_steps or 0)),
        reserved_by_action=dict(reserved_by_action) if reserved_by_action else {},
        unknown_pending_by_action=dict(unknown_pending_by_action) if unknown_pending_by_action else {},
        reserved_model_calls_by_op=dict(reserved_model_calls_by_op) if reserved_model_calls_by_op else {},
        reserved_tokens_by_op=dict(reserved_tokens_by_op) if reserved_tokens_by_op else {},
        unknown_model_ops=dict(unknown_model_ops) if unknown_model_ops else {},
        settled_model_calls_by_role=dict(settled_model_calls_by_role) if settled_model_calls_by_role else {},
        settled_tokens_by_role=dict(settled_tokens_by_role) if settled_tokens_by_role else {},
    )


def _action_belongs_to_runs(action_id: str, owner_run_id: str | None, run_id_set: set[str], extra_action_ids: set[str]) -> str | None:
    if owner_run_id and owner_run_id in run_id_set:
        return owner_run_id
    if action_id.startswith("subagent:") and (candidate := action_id[len("subagent:") :].strip()) in run_id_set:
        return candidate
    return owner_run_id if action_id in extra_action_ids else None


def _model_op_belongs_to_runs(op_id: str, owner_run_id: str | None, run_id_set: set[str]) -> str | None:
    if owner_run_id and owner_run_id in run_id_set:
        return owner_run_id
    if op_id.startswith("model:"):
        for seg in op_id.split(":")[1:3]:
            if seg in run_id_set:
                return seg
    return None


@dataclass(slots=True)
class _OpState:
    status: str = "none"  # none | reserved | unknown | settled | released | written_off
    units: int = 0
    calls: int = 0
    reserved_tokens: int = 0
    role: str = "primary"
    run_id: str | None = None
    disposition: str = "stream_interrupted_unknown"
    updated_at: str | None = None
    settled_domains: set[str] = field(default_factory=set)


@dataclass(slots=True)
class _ActiveRootOps:
    reserved_actions: dict[str, dict[str, Any]] = field(default_factory=dict)
    unknown_actions: dict[str, dict[str, Any]] = field(default_factory=dict)
    reserved_models: dict[str, dict[str, Any]] = field(default_factory=dict)
    unknown_models: dict[str, dict[str, Any]] = field(default_factory=dict)
    settled_action_ids: set[str] = field(default_factory=set)
    settled_model_calls_by_role: dict[str, int] = field(default_factory=dict)
    settled_tokens_by_role: dict[str, int] = field(default_factory=dict)


def _apply_op_audit_event(state: _OpState, action: str, details: Mapping[str, Any]) -> None:
    raw_role = details.get("role")
    if isinstance(raw_role, str) and raw_role.strip():
        state.role = raw_role.strip()
    raw_run = details.get("run_id")
    if isinstance(raw_run, str) and raw_run.strip():
        state.run_id = raw_run.strip()
    if isinstance(details.get("updated_at"), str) and details["updated_at"]:
        state.updated_at = str(details["updated_at"])
    if isinstance(details.get("disposition"), str) and details["disposition"]:
        state.disposition = str(details["disposition"])

    if action == ROOT_BUDGET_OP_RESERVED_AUDIT_ACTION:
        if details.get("active") is False:
            if state.status == "reserved":
                state.status = "none"
                state.units = 0
                state.calls = 0
                state.reserved_tokens = 0
        elif state.status in ("none", "reserved"):
            state.status = "reserved"
            state.units = max(0, int(details.get("units") or 0))
            state.calls = max(0, int(details.get("calls") or 0))
            state.reserved_tokens = max(0, int(details.get("reserved_tokens") or 0))
    elif action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION:
        if details.get("active") is False:
            if state.status == "unknown":
                state.status = "none"
                state.units = 0
                state.calls = 0
                state.reserved_tokens = 0
        elif state.status not in ("settled", "written_off"):
            state.status = "unknown"
            state.units = max(0, int(details.get("units") or 0))
            state.calls = max(0, int(details.get("calls") or 0))
            state.reserved_tokens = max(0, int(details.get("reserved_tokens") or 0))
    elif action == ROOT_BUDGET_OP_AUDIT_ACTION:
        outcome = str(details.get("outcome") or "settled")
        raw_domains = details.get("domains")
        if isinstance(raw_domains, list) and raw_domains:
            state.settled_domains.update(str(d) for d in raw_domains if isinstance(d, str) and d)
        elif details.get("kind") == "model" or not details.get("kind"):
            state.settled_domains.update(("mc", "mt"))
        if outcome == "written_off":
            state.status = "written_off"
            state.settled_domains.update(("mc", "mt"))
            state.units = 0
            state.calls = 0
            state.reserved_tokens = 0
        elif outcome == "released":
            if state.status not in ("settled", "written_off", "unknown"):
                state.status = "released"
                state.units = 0
                state.calls = 0
                state.reserved_tokens = 0
        else:
            state.status = "settled"
            state.units = 0
            state.calls = 0
            state.reserved_tokens = 0


async def _load_op_state(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
    audit_key: str,
) -> _OpState:
    resource_id, op_sha256 = _root_budget_op_audit_keys(root_id, audit_key)
    rows = (
        await db.execute(
            select(AuditEvent.action, AuditEvent.subject_hash, AuditEvent.details)
            .where(
                AuditEvent.tenant_id == int(tenant_id),
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.resource_id == resource_id,
                AuditEvent.is_deleted == 0,
            )
            .order_by(AuditEvent.id.asc())
        )
    ).all()
    state = _OpState()
    for action, subject_hash, details in rows:
        if subject_hash and subject_hash != op_sha256:
            continue
        if not isinstance(details, Mapping):
            continue
        stored_root = details.get("root_run_id")
        if isinstance(stored_root, str) and stored_root and stored_root != root_id:
            continue
        _apply_op_audit_event(state, str(action), details)
    return state


async def _load_root_active_ops(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
    actions: Sequence[str] | None = None,
) -> _ActiveRootOps:
    expected_prefix = f"{root_id}:"
    escaped_prefix = _escape_like_prefix(expected_prefix)
    conds = [
        AuditEvent.tenant_id == int(tenant_id),
        AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
        AuditEvent.resource_id.like(f"{escaped_prefix}%", escape="\\"),
        AuditEvent.is_deleted == 0,
    ]
    if actions:
        conds.append(AuditEvent.action.in_(tuple(actions)))
    rows = (
        await db.execute(
            select(AuditEvent.action, AuditEvent.resource_id, AuditEvent.details)
            .where(*conds)
            .order_by(AuditEvent.id.asc())
        )
    ).all()
    result = _ActiveRootOps()
    for action, resource_id, details in rows:
        if not isinstance(resource_id, str) or not resource_id.startswith(expected_prefix):
            continue
        if not isinstance(details, Mapping):
            continue
        stored_root = details.get("root_run_id")
        if isinstance(stored_root, str) and stored_root and stored_root != root_id:
            continue
        kind = str(details.get("kind") or "model")
        op_id = details.get("op_id")
        if action == ROOT_BUDGET_OP_AUDIT_ACTION:
            outcome = str(details.get("outcome") or "settled")
            if kind == "action" and outcome == "settled" and isinstance(op_id, str) and op_id:
                result.settled_action_ids.add(op_id)
                result.reserved_actions.pop(op_id, None)
                result.unknown_actions.pop(op_id, None)
            elif kind == "action" and outcome == "released" and isinstance(op_id, str) and op_id:
                result.reserved_actions.pop(op_id, None)
            elif kind != "step" and isinstance(op_id, str) and op_id:
                result.reserved_models.pop(op_id, None)
                if outcome in ("settled", "written_off"):
                    result.unknown_models.pop(op_id, None)
            if kind != "action" and kind != "step" and outcome == "settled":
                role = str(details.get("role") or "primary").strip() or "primary"
                mc = max(0, int(details.get("model_calls") or 0))
                tok = max(0, int(details.get("total_tokens") or 0))
                if mc > 0:
                    result.settled_model_calls_by_role[role] = result.settled_model_calls_by_role.get(role, 0) + mc
                if tok > 0:
                    result.settled_tokens_by_role[role] = result.settled_tokens_by_role.get(role, 0) + tok
            continue
        if not isinstance(op_id, str) or not op_id:
            continue
        if action == ROOT_BUDGET_OP_RESERVED_AUDIT_ACTION:
            target = result.reserved_actions if kind == "action" else result.reserved_models
            if details.get("active") is False:
                target.pop(op_id, None)
            else:
                target[op_id] = dict(details)
        elif action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION:
            target = result.unknown_actions if kind == "action" else result.unknown_models
            if details.get("active") is False:
                target.pop(op_id, None)
            else:
                entry = {
                    "op_id": op_id,
                    "units": max(0, int(details.get("units") or 0)),
                    "calls": max(0, int(details.get("calls") or 0)),
                    "reserved_tokens": max(0, int(details.get("reserved_tokens") or 0)),
                    "role": str(details.get("role") or "primary").strip() or "primary",
                    "disposition": str(details.get("disposition") or "stream_interrupted_unknown").strip() or "stream_interrupted_unknown",
                    "run_id": str(details["run_id"]) if isinstance(details.get("run_id"), str) and details["run_id"] else None,
                    "updated_at": str(details["updated_at"]) if isinstance(details.get("updated_at"), str) and details["updated_at"] else None,
                }
                if kind == "action":
                    result.reserved_actions.pop(op_id, None)
                else:
                    result.reserved_models.pop(op_id, None)
                target[op_id] = entry
    return result


async def load_active_unknown_model_ops(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
) -> list[dict[str, Any]]:
    """只读检索指定根运行当前全部活跃 UNKNOWN 模型调用明细（单一来源 yp_audit_event）。"""
    active = await _load_root_active_ops(db, tenant_id=tenant_id, root_id=root_id)
    return [
        {
            "op_id": op_id,
            "calls": max(0, int(item.get("calls") or 0)),
            "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
            "role": str(item.get("role") or "primary"),
            "disposition": str(item.get("disposition") or "stream_interrupted_unknown"),
            "run_id": item.get("run_id"),
            "updated_at": item.get("updated_at"),
        }
        for op_id, item in active.unknown_models.items()
    ]


def _add_budget_audit(
    db: AsyncSession,
    *,
    root: AgentRun,
    audit_key: str,
    op_id: str,
    kind: str,
    action: str,
    details: dict[str, Any],
    actor_id: int | None = None,
) -> None:
    resource_id, op_sha256 = _root_budget_op_audit_keys(root.id, audit_key)
    payload: dict[str, Any] = {
        "kind": kind,
        "op_id": op_id,
        "root_run_id": root.id,
        **details,
    }
    db.add(
        AuditEvent(
            tenant_id=int(root.tenant_id),
            actor_id=actor_id if actor_id is not None else int(root.owner_id),
            target_id=None,
            action=action,
            subject_hash=op_sha256,
            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
            resource_id=resource_id,
            details=payload,
            is_deleted=0,
            status=1,
        )
    )


def _record_reserved_audit(
    db: AsyncSession,
    *,
    root: AgentRun,
    audit_key: str,
    op_id: str,
    kind: str,
    run_id: str | None,
    active: bool,
    units: int = 0,
    calls: int = 0,
    reserved_tokens: int = 0,
    role: str = "primary",
) -> None:
    details: dict[str, Any] = {"active": bool(active)}
    if run_id:
        details["run_id"] = str(run_id)
    if kind == "action":
        details["units"] = max(0, int(units))
    else:
        details["calls"] = max(0, int(calls))
        details["reserved_tokens"] = max(0, int(reserved_tokens))
        details["role"] = str(role or "primary").strip()[:64] or "primary"
    _add_budget_audit(
        db,
        root=root,
        audit_key=audit_key,
        op_id=op_id,
        kind=kind,
        action=ROOT_BUDGET_OP_RESERVED_AUDIT_ACTION,
        details=details,
    )


def _record_root_budget_op_unknown_audit(
    db: AsyncSession,
    *,
    root: AgentRun,
    run_id: str | None,
    op_id: str,
    calls: int = 0,
    reserved_tokens: int = 0,
    units: int = 0,
    kind: str = "model",
    audit_key: str | None = None,
    role: str | None = None,
    disposition: str = "stream_interrupted_unknown",
    updated_at: str | None = None,
    active: bool = True,
    transferred_from_root_id: str | None = None,
    transferred_to_root_id: str | None = None,
    actor_id: int | None = None,
) -> None:
    details: dict[str, Any] = {
        "active": bool(active),
        "disposition": (str(disposition or "stream_interrupted_unknown").strip()[:64] or "stream_interrupted_unknown"),
    }
    if kind == "action":
        details["units"] = max(0, int(units))
    else:
        details["calls"] = max(0, int(calls))
        details["reserved_tokens"] = max(0, int(reserved_tokens))
        details["role"] = str(role or "primary").strip()[:64] or "primary"
    if run_id:
        details["run_id"] = str(run_id)
    if updated_at:
        details["updated_at"] = str(updated_at)
    if transferred_from_root_id:
        details["transferred_from_root_id"] = str(transferred_from_root_id)
    if transferred_to_root_id:
        details["transferred_to_root_id"] = str(transferred_to_root_id)
    _add_budget_audit(
        db,
        root=root,
        audit_key=audit_key or op_id,
        op_id=op_id,
        kind=kind,
        action=ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
        details=details,
        actor_id=actor_id,
    )


def _record_root_budget_op_audit(
    db: AsyncSession,
    *,
    root: AgentRun,
    run_id: str,
    op_id: str,
    outcome: str,
    domains: Sequence[str],
    kind: str = "model",
    audit_key: str | None = None,
    units: int = 0,
    role: str | None = None,
    model_calls: int = 0,
    total_tokens: int = 0,
    written_off_calls: int = 0,
    written_off_tokens: int = 0,
    reason: str | None = None,
    actor_id: int | None = None,
) -> None:
    details: dict[str, Any] = {
        "outcome": str(outcome),
        "run_id": run_id,
        "domains": sorted({str(d) for d in domains if d}),
        "model_calls": max(0, int(model_calls)),
        "total_tokens": max(0, int(total_tokens)),
    }
    if kind == "action":
        details["units"] = max(0, int(units))
    if role:
        details["role"] = str(role).strip()[:64]
    if written_off_calls > 0 or written_off_tokens > 0 or outcome == "written_off":
        details["written_off_calls"] = max(0, int(written_off_calls))
        details["written_off_tokens"] = max(0, int(written_off_tokens))
    if reason:
        details["reason"] = str(reason).strip()[:64]
    _add_budget_audit(
        db,
        root=root,
        audit_key=audit_key or op_id,
        op_id=op_id,
        kind=kind,
        action=ROOT_BUDGET_OP_AUDIT_ACTION,
        details=details,
        actor_id=actor_id,
    )


def _compute_updated_budget_values(root: AgentRun, deltas: Mapping[str, int]) -> dict[str, int]:
    values: dict[str, int] = {}
    for col, delta in deltas.items():
        if not delta:
            continue
        cur = int(getattr(root, col) or 0)
        values[col] = max(0, cur + int(delta))
    return values


async def _commit_root_budget_deltas(
    db: AsyncSession,
    root: AgentRun,
    *,
    deltas: Mapping[str, int],
    is_sqlite_cas: bool,
    on_committed: Callable[[AgentRun], None] | None = None,
) -> bool:
    updated = _compute_updated_budget_values(root, deltas)
    old_version = int(root.root_budget_version or 0)
    next_version = old_version + 1
    if is_sqlite_cas:
        res = await db.execute(
            update(AgentRun)
            .where(AgentRun.id == root.id, AgentRun.root_budget_version == old_version)
            .values(**updated, root_budget_version=next_version)
            .execution_options(synchronize_session=False)
        )
        if int(res.rowcount or 0) != 1:
            return False
    for col, val in updated.items():
        setattr(root, col, val)
    root.root_budget_version = next_version
    if on_committed is not None:
        on_committed(root)
    await db.flush()
    return True


def _run_matches_active_attempt(run: AgentRun | None, attempt: AttemptRef) -> bool:
    """校验当前 AgentRun 仍归属指定活跃 AttemptRef（用于根预算预留与迟到回执的世代围栏）。"""
    if run is None or not attempt.token:
        return False
    return (
        int(run.tenant_id) == attempt.tenant_id
        and run.id == attempt.run_id
        and run.worker_id == attempt.worker_id
        and int(run.lease_epoch or 0) == attempt.epoch
        and run.lease_token == attempt.token
        and run.state in (RunState.RUNNING, RunState.CANCEL_REQUESTED)
    )


async def _is_tool_action_settled_in_db(
    db: AsyncSession,
    *,
    tenant_id: int,
    action_id: str,
) -> bool:
    if not action_id or action_id.startswith("subagent:"):
        return False
    raw_id = action_id[len("tool_action:") :] if action_id.startswith("tool_action:") else action_id
    if not raw_id:
        return False
    row = (
        await db.execute(
            select(RunToolAction.state, RunToolAction.finished_at).where(
                RunToolAction.id == raw_id,
                RunToolAction.tenant_id == int(tenant_id),
                RunToolAction.is_deleted == 0,
            )
        )
    ).first()
    if row is None:
        return False
    state, finished_at = row[0], row[1]
    return finished_at is not None or state in (
        ToolActionState.SUCCEEDED.value,
        ToolActionState.FAILED.value,
        ToolActionState.REJECTED.value,
    )


def _compute_effective_token_reservation(
    snapshot: RootBudgetSnapshot,
    *,
    reserve_tokens: int | None,
    agent_max_output_tokens: int | None,
    estimated_input_tokens: int = 0,
    requested_max_output_tokens: int | None = None,
) -> tuple[int, int | None, bool]:
    """计算本次模型调用应预留的总 Token（输入估算 + 封顶输出）与出站 max_tokens 封顶值。"""
    if reserve_tokens is not None:
        return max(0, int(reserve_tokens)), None, False
    if snapshot.max_total_tokens is None:
        return 0, None, False
    rem = snapshot.remaining_tokens or 0
    est_in = max(0, int(estimated_input_tokens))
    if rem <= 0 or (est_in > 0 and rem <= est_in):
        return max(1, est_in + 1), None, True
    avail_for_output = rem - est_in
    req_out = (
        int(requested_max_output_tokens)
        if requested_max_output_tokens is not None and int(requested_max_output_tokens) > 0
        else (
            int(agent_max_output_tokens)
            if agent_max_output_tokens is not None and int(agent_max_output_tokens) > 0
            else None
        )
    )
    if req_out is not None:
        capped_out = min(req_out, snapshot.max_total_tokens)
        if snapshot.reserved_tokens > 0:
            if est_in + capped_out > rem:
                return est_in + capped_out, None, True
            clamped_out = capped_out
        else:
            clamped_out = min(capped_out, avail_for_output)
    else:
        clamped_out = avail_for_output
    if clamped_out <= 0:
        return max(1, est_in + 1), None, True
    return est_in + clamped_out, clamped_out, False


def _resolve_effective_max_pending_unknown_model_ops(
    root: AgentRun,
    *,
    max_pending_unknown_model_ops: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> int:
    if max_pending_unknown_model_ops is not None:
        return max(1, int(max_pending_unknown_model_ops))
    stored = int(root.root_max_pending_unknown_model_ops) if root.root_max_pending_unknown_model_ops is not None else None
    if run_settings is not None:
        limit = max(1, int(run_settings.max_pending_unknown_model_ops))
        return min(max(1, stored), limit) if stored is not None else limit
    if stored is not None:
        return max(1, stored)
    return max(1, int(RunRuntimeSettings().max_pending_unknown_model_ops))


async def resolve_root_run_id(db: AsyncSession, run_id: str) -> str:
    """沿 parent_run_id 链向上定位根运行 ID（防环上限 16 跳）。"""
    current_id = run_id
    visited: set[str] = set()
    for _ in range(16):
        if current_id in visited:
            break
        visited.add(current_id)
        parent_id = await db.scalar(select(AgentRun.parent_run_id).where(AgentRun.id == current_id))
        if not parent_id:
            return current_id
        current_id = str(parent_id)
    return current_id


async def _lock_run_and_verified_root(
    db: AsyncSession,
    *,
    run_id: str,
) -> tuple[AgentRun | None, AgentRun | None]:
    """按固定 ID 升序同时锁定 (root_id, run_id)，并在持锁后复核监督根未因并发转交漂移。"""
    for _ in range(4):
        root_id = await resolve_root_run_id(db, run_id)
        lock_ids = sorted({root_id, run_id})
        locked: dict[str, AgentRun] = {}
        for lid in lock_ids:
            row = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == lid)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if row is not None:
                locked[lid] = row
        actual_root_id = await resolve_root_run_id(db, run_id)
        if actual_root_id == root_id:
            return locked.get(root_id), locked.get(run_id)
    root_id = await resolve_root_run_id(db, run_id)
    root_row = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    run_row = root_row if root_id == run_id else await db.get(AgentRun, run_id)
    return root_row, run_row


async def _find_and_lock_holding_root(
    db: AsyncSession,
    *,
    tenant_id: int,
    exclude_root_id: str,
    audit_key: str,
) -> tuple[AgentRun, _OpState] | None:
    """当迟到结算/释放/核销到达且当前根不含该预留键时，经审计台账精确查找实际持有根并加行锁。"""
    op_sha256 = hashlib.sha256(audit_key.encode("utf-8")).hexdigest()
    rows = (
        await db.execute(
            select(AuditEvent.details)
            .where(
                AuditEvent.tenant_id == int(tenant_id),
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.subject_hash == op_sha256,
                AuditEvent.is_deleted == 0,
            )
            .order_by(AuditEvent.id.desc())
        )
    ).all()
    seen_roots: set[str] = {exclude_root_id}
    for (details,) in rows:
        if not isinstance(details, Mapping):
            continue
        cand_root_id = details.get("root_run_id")
        if not isinstance(cand_root_id, str) or not cand_root_id or cand_root_id in seen_roots:
            continue
        seen_roots.add(cand_root_id)
        op_state = await _load_op_state(db, tenant_id=tenant_id, root_id=cand_root_id, audit_key=audit_key)
        if op_state.status in ("reserved", "unknown"):
            locked = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == cand_root_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if locked is not None:
                return locked, op_state
    return None


@dataclass(slots=True)
class _RootBudgetTxState:
    root: AgentRun
    current_run: AgentRun | None
    is_sqlite_cas: bool = False


async def _with_root_budget_tx(
    db: AsyncSession,
    *,
    run_id: str,
    conflict_message: str,
    mutate: Callable[
        [_RootBudgetTxState],
        Awaitable[tuple[dict[str, int] | None, Any, Callable[[AgentRun], None] | None]],
    ],
    locked_root: AgentRun | None = None,
    load_current_run: bool = False,
    missing_factory: Callable[[], Any] = lambda: None,
) -> Any:
    """统一执行根预算整型列的 PostgreSQL FOR UPDATE 行锁与 SQLite 版本号 CAS 重试。"""
    if locked_root is None and _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            root = await db.scalar(
                select(AgentRun).where(AgentRun.id == root_id).execution_options(populate_existing=True)
            )
            if root is None:
                return missing_factory()
            current_run = (
                (root if root.id == run_id else await db.scalar(select(AgentRun).where(AgentRun.id == run_id).execution_options(populate_existing=True)))
                if load_current_run
                else None
            )
            state = _RootBudgetTxState(root=root, current_run=current_run, is_sqlite_cas=True)
            deltas, result, on_committed = await mutate(state)
            if deltas is None:
                return result
            if await _commit_root_budget_deltas(
                db,
                state.root,
                deltas=deltas,
                is_sqlite_cas=True,
                on_committed=on_committed,
            ):
                return result
        raise RunConflictError(conflict_message)

    if locked_root is not None:
        root = locked_root
        current_run = (locked_root if locked_root.id == run_id else await db.get(AgentRun, run_id)) if load_current_run else None
    else:
        root, current_run = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return missing_factory()
    state = _RootBudgetTxState(root=root, current_run=current_run, is_sqlite_cas=False)
    deltas, result, on_committed = await mutate(state)
    if deltas is None:
        return result
    await _commit_root_budget_deltas(
        db,
        state.root,
        deltas=deltas,
        is_sqlite_cas=False,
        on_committed=on_committed,
    )
    return result


async def _cleanup_run_in_flight_budget_reservations(
    db: AsyncSession,
    run: AgentRun,
    *,
    now: datetime,
    terminal_non_completed: bool,
) -> None:
    """在取消/失败/超时终态或孤儿接管重排队边界清理当前 Run 残留的在途预算预留，杜绝配额永久泄漏。"""
    root_id = run.id if run.parent_run_id is None else await resolve_root_run_id(db, run.id)
    root_preview = run if run.parent_run_id is None else await db.get(AgentRun, root_id)
    if root_preview is None:
        return
    if (
        int(root_preview.root_reserved_actions or 0) <= 0
        and int(root_preview.root_reserved_model_calls or 0) <= 0
        and int(root_preview.root_reserved_tokens or 0) <= 0
    ):
        return

    root = run if run.parent_run_id is None else (await _lock_run_and_verified_root(db, run_id=run.id))[0]
    if root is None:
        return
    active = await _load_root_active_ops(db, tenant_id=int(root.tenant_id), root_id=root.id)
    if not active.reserved_actions and not active.reserved_models:
        return

    run_actions = list(
        (
            await db.scalars(
                select(RunToolAction).where(
                    RunToolAction.tenant_id == int(run.tenant_id),
                    RunToolAction.run_id == run.id,
                    RunToolAction.is_deleted == 0,
                )
            )
        ).all()
    )
    actions_by_key = {f"tool_action:{act.id}": act for act in run_actions}
    deltas: dict[str, int] = {}
    audit_actions: list[tuple[str, dict[str, Any], str]] = []

    for act_key, item in active.reserved_actions.items():
        if act_key.startswith("subagent:"):
            continue
        owner_rid = item.get("run_id") if isinstance(item.get("run_id"), str) else None
        if owner_rid != run.id and act_key not in actions_by_key and not act_key.startswith(f"safe_tool:{run.id}:"):
            continue
        units = max(0, int(item.get("units") or 0))
        if not terminal_non_completed:
            if act_key.startswith(f"safe_tool:{run.id}:"):
                deltas["root_reserved_actions"] = deltas.get("root_reserved_actions", 0) - units
                audit_actions.append(("release_action", item, act_key))
            continue

        act_row = actions_by_key.get(act_key)
        if act_row is not None and act_row.state == ToolActionState.DISPATCHING.value:
            is_uncertain_side_effect = (
                act_row.effect == ToolEffect.WRITE.value
                or act_row.recovery != RecoveryPolicy.SAFE.value
            )
            if is_uncertain_side_effect:
                merged_receipt = dict(act_row.external_receipt or {})
                merged_receipt.setdefault("recovery_note", "run_terminated_while_dispatching")
                merged_receipt.setdefault("marked_unknown_at", now.isoformat())
                res = await db.execute(
                    update(RunToolAction)
                    .where(
                        RunToolAction.id == act_row.id,
                        RunToolAction.tenant_id == int(run.tenant_id),
                        RunToolAction.state == ToolActionState.DISPATCHING.value,
                        RunToolAction.version == act_row.version,
                    )
                    .values(
                        state=ToolActionState.UNKNOWN.value,
                        failure_disposition=ToolFailureDisposition.UNCERTAIN.value,
                        external_receipt=merged_receipt,
                        version=act_row.version + 1,
                        update_time=now,
                    )
                    .execution_options(synchronize_session=False)
                )
                if res.rowcount == 1:
                    act_row.state = ToolActionState.UNKNOWN.value
                    act_row.failure_disposition = ToolFailureDisposition.UNCERTAIN.value
                    act_row.external_receipt = merged_receipt
                    act_row.version += 1
                unk_units = max(units, 1)
                deltas["root_reserved_actions"] = deltas.get("root_reserved_actions", 0) - units
                deltas["root_unknown_actions"] = deltas.get("root_unknown_actions", 0) + unk_units
                audit_actions.append(("unknown_action", {**item, "units": unk_units}, act_key))
                continue
        deltas["root_reserved_actions"] = deltas.get("root_reserved_actions", 0) - units
        audit_actions.append(("release_action", item, act_key))

    disposition = "run_terminated_while_reserved" if terminal_non_completed else "worker_orphan_requeued"
    for op_id, item in active.reserved_models.items():
        owner_rid = item.get("run_id") if isinstance(item.get("run_id"), str) else None
        if owner_rid != run.id and f":{run.id}:" not in op_id:
            continue
        calls = max(0, int(item.get("calls") or 0))
        tokens = max(0, int(item.get("reserved_tokens") or 0))
        unk_calls = max(calls, 1)
        deltas["root_reserved_model_calls"] = deltas.get("root_reserved_model_calls", 0) - calls
        deltas["root_reserved_tokens"] = deltas.get("root_reserved_tokens", 0) - tokens
        deltas["root_unknown_model_ops_count"] = deltas.get("root_unknown_model_ops_count", 0) + 1
        deltas["root_unknown_model_calls"] = deltas.get("root_unknown_model_calls", 0) + unk_calls
        deltas["root_unknown_tokens"] = deltas.get("root_unknown_tokens", 0) + tokens
        audit_actions.append(("unknown_model", {**item, "calls": unk_calls, "reserved_tokens": tokens, "disposition": disposition}, op_id))

    if not audit_actions:
        return

    def _emit_cleanup(target_root: AgentRun) -> None:
        for mode, item, key in audit_actions:
            if mode == "release_action":
                _record_reserved_audit(
                    db, root=target_root, audit_key=_action_audit_key(key), op_id=key, kind="action",
                    run_id=item.get("run_id") or run.id, active=False,
                )
            elif mode == "unknown_action":
                _record_reserved_audit(
                    db, root=target_root, audit_key=_action_audit_key(key), op_id=key, kind="action",
                    run_id=item.get("run_id") or run.id, active=False,
                )
                _record_root_budget_op_unknown_audit(
                    db, root=target_root, audit_key=_action_audit_key(key), op_id=key, kind="action",
                    run_id=item.get("run_id") or run.id, units=int(item.get("units") or 1),
                    disposition="run_terminated_while_dispatching", updated_at=now.isoformat(), active=True,
                )
            else:
                _record_reserved_audit(
                    db, root=target_root, audit_key=key, op_id=key, kind="model",
                    run_id=item.get("run_id") or run.id, active=False,
                )
                _record_root_budget_op_unknown_audit(
                    db, root=target_root, op_id=key, kind="model",
                    run_id=item.get("run_id") or run.id, calls=int(item.get("calls") or 1),
                    reserved_tokens=int(item.get("reserved_tokens") or 0),
                    role=item.get("role"), disposition=str(item.get("disposition") or disposition),
                    updated_at=now.isoformat(), active=True,
                )

    await _commit_root_budget_deltas(
        db,
        root,
        deltas=deltas,
        is_sqlite_cas=False,
        on_committed=_emit_cleanup,
    )


async def initialize_root_budget(
    db: AsyncSession,
    root_run_id: str,
    *,
    max_total_actions: int | None = None,
    max_model_calls: int | None = None,
    max_total_tokens: int | None = None,
    max_pending_unknown_model_ops: int | None = None,
) -> RootBudgetSnapshot:
    """显式初始化或调整根任务的持久化配额上限（保留已有累计结算、预留与 UNKNOWN 待核对占用）。"""
    _validate_positive_int_opt(max_total_actions, "max_total_actions")
    _validate_positive_int_opt(max_model_calls, "max_model_calls")
    _validate_positive_int_opt(max_total_tokens, "max_total_tokens")
    _validate_positive_int_opt(max_pending_unknown_model_ops, "max_pending_unknown_model_ops")
    root = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if root is None:
        raise RunNotFoundError("根运行不存在")
    if max_total_actions is not None:
        root.root_max_total_actions = int(max_total_actions)
    if max_model_calls is not None:
        root.root_max_model_calls = int(max_model_calls)
    if max_total_tokens is not None:
        root.root_max_total_tokens = int(max_total_tokens)
    if max_pending_unknown_model_ops is not None:
        root.root_max_pending_unknown_model_ops = int(max_pending_unknown_model_ops)
    root.root_budget_version = int(root.root_budget_version or 0) + 1
    await db.flush()
    return _snapshot_from_root(root)


async def load_root_budget_tracker(db: AsyncSession, *, run_id: str) -> RootBudgetSnapshot | None:
    """只读加载所属根任务的累计预算四桶快照（合并整型列与活跃台账投影）。"""
    root_id = await resolve_root_run_id(db, run_id)
    root = await db.scalar(select(AgentRun).where(AgentRun.id == root_id).execution_options(populate_existing=True))
    if root is None:
        return None
    active = await _load_root_active_ops(db, tenant_id=int(root.tenant_id), root_id=root.id)
    return _snapshot_from_root(
        root,
        reserved_by_action={k: max(0, int(v.get("units") or 0)) for k, v in active.reserved_actions.items()},
        unknown_pending_by_action={k: max(0, int(v.get("units") or 0)) for k, v in active.unknown_actions.items()},
        reserved_model_calls_by_op={
            k: max(0, int(v.get("calls") or 0)) for k, v in active.reserved_models.items() if int(v.get("calls") or 0) > 0
        },
        reserved_tokens_by_op={
            k: max(0, int(v.get("reserved_tokens") or 0))
            for k, v in active.reserved_models.items()
            if int(v.get("reserved_tokens") or 0) > 0
        },
        unknown_model_ops=active.unknown_models,
        settled_model_calls_by_role=active.settled_model_calls_by_role,
        settled_tokens_by_role=active.settled_tokens_by_role,
    )


async def reserve_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    units: int = 1,
    max_total_actions: int | None = None,
    locked_root: AgentRun | None = None,
) -> tuple[bool, RootBudgetSnapshot]:
    """在根运行行锁（PG FOR UPDATE / SQLite CAS）下原子校验并预留根任务操作配额。"""
    _validate_positive_int_opt(max_total_actions, "max_total_actions")
    req_units = int(units)
    audit_key = _action_audit_key(action_id)

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, tuple[bool, RootBudgetSnapshot], Callable[[AgentRun], None] | None]:
        snap = _snapshot_from_root(state.root)
        if req_units <= 0:
            return None, (True, snap), None
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=audit_key)
        if op_state.status in ("reserved", "unknown", "settled"):
            return None, (True, snap), None
        if snap.max_total_actions is not None and snap.committed_and_reserved + req_units > snap.max_total_actions:
            return None, (False, snap), None
        updated_snap = _snapshot_from_root(state.root, reserved_by_action={action_id: req_units})
        updated_snap.reserved_actions += req_units

        def _audit(target_root: AgentRun) -> None:
            _record_reserved_audit(
                db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action",
                run_id=run_id, active=True, units=req_units,
            )

        return {"root_reserved_actions": req_units}, (True, updated_snap), _audit

    def _on_missing() -> tuple[bool, RootBudgetSnapshot]:
        raise RunNotFoundError("根运行不存在")

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务预算并发竞争冲突，请重试",
        locked_root=locked_root,
        missing_factory=_on_missing,
        mutate=_mutate,
    )


async def settle_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    actual_units: int = 1,
    unknown: bool = False,
) -> RootBudgetSnapshot | None:
    """在根运行行锁/CAS 下按 action_id 幂等结算实际用量，迟到结算精准清理持有根并回查 RunToolAction 防重计。"""
    audit_key = _action_audit_key(action_id)

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, RootBudgetSnapshot | None, Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=audit_key)
        if op_state.status == "none":
            found = await _find_and_lock_holding_root(
                db, tenant_id=int(state.root.tenant_id), exclude_root_id=state.root.id, audit_key=audit_key
            )
            if found is not None:
                state.root, op_state = found
        if op_state.status == "settled":
            return None, _snapshot_from_root(state.root), None
        if op_state.status == "none" and not unknown:
            if await _is_tool_action_settled_in_db(db, tenant_id=int(state.root.tenant_id), action_id=action_id):
                return None, _snapshot_from_root(state.root), None

        deltas: dict[str, int] = {}
        prev_status = op_state.status
        prev_units = op_state.units
        if prev_status == "reserved":
            deltas["root_reserved_actions"] = deltas.get("root_reserved_actions", 0) - prev_units
        elif prev_status == "unknown":
            deltas["root_unknown_actions"] = deltas.get("root_unknown_actions", 0) - prev_units

        if unknown:
            unk_units = max(prev_units, max(1, int(actual_units)))
            deltas["root_unknown_actions"] = deltas.get("root_unknown_actions", 0) + unk_units
            snap = _snapshot_from_root(state.root)
            snap.reserved_actions = max(0, snap.reserved_actions + deltas.get("root_reserved_actions", 0))
            snap.unknown_actions = max(0, snap.unknown_actions + deltas.get("root_unknown_actions", 0))

            def _audit_unk(target_root: AgentRun) -> None:
                if prev_status == "reserved":
                    _record_reserved_audit(
                        db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action", run_id=run_id, active=False
                    )
                _record_root_budget_op_unknown_audit(
                    db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action",
                    run_id=run_id, units=unk_units, disposition="action_unknown", active=True,
                )

            return deltas, snap, _audit_unk

        final_units = max(0, int(actual_units))
        deltas["root_settled_actions"] = final_units
        if action_id.startswith("subagent:") and final_units > 0:
            deltas["root_settled_subagent_spawns"] = final_units
        snap = _snapshot_from_root(state.root)
        snap.reserved_actions = max(0, snap.reserved_actions + deltas.get("root_reserved_actions", 0))
        snap.unknown_actions = max(0, snap.unknown_actions + deltas.get("root_unknown_actions", 0))
        snap.settled_actions += final_units
        if action_id.startswith("subagent:"):
            snap.settled_subagent_spawns += final_units

        def _audit_settle(target_root: AgentRun) -> None:
            if prev_status == "reserved":
                _record_reserved_audit(
                    db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action", run_id=run_id, active=False
                )
            elif prev_status == "unknown":
                _record_root_budget_op_unknown_audit(
                    db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action", run_id=run_id, active=False
                )
            _record_root_budget_op_audit(
                db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action",
                run_id=run_id, outcome="settled", domains=("ac",), units=final_units,
            )

        return deltas, snap, _audit_settle

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务动作预算结算并发竞争冲突，请重试",
        mutate=_mutate,
    )


async def release_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    locked_root: AgentRun | None = None,
) -> RootBudgetSnapshot | None:
    """在根运行行锁/CAS 下释放未实际发出的预留配额。"""
    audit_key = _action_audit_key(action_id)

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, RootBudgetSnapshot | None, Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=audit_key)
        if op_state.status not in ("reserved", "unknown"):
            found = await _find_and_lock_holding_root(
                db, tenant_id=int(state.root.tenant_id), exclude_root_id=state.root.id, audit_key=audit_key
            )
            if found is not None:
                state.root, op_state = found
        if op_state.status not in ("reserved", "unknown"):
            return None, _snapshot_from_root(state.root), None
        prev_status, prev_units = op_state.status, op_state.units
        deltas = {"root_reserved_actions": -prev_units} if prev_status == "reserved" else {"root_unknown_actions": -prev_units}
        snap = _snapshot_from_root(state.root)
        if prev_status == "reserved":
            snap.reserved_actions = max(0, snap.reserved_actions - prev_units)
        else:
            snap.unknown_actions = max(0, snap.unknown_actions - prev_units)

        def _audit(target_root: AgentRun) -> None:
            if prev_status == "reserved":
                _record_reserved_audit(
                    db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action", run_id=run_id, active=False
                )
            else:
                _record_root_budget_op_unknown_audit(
                    db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action", run_id=run_id, active=False
                )
            _record_root_budget_op_audit(
                db, root=target_root, audit_key=audit_key, op_id=action_id, kind="action",
                run_id=run_id, outcome="released", domains=("ac",),
            )

        return deltas, snap, _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务动作预留释放并发竞争冲突，请重试",
        locked_root=locked_root,
        mutate=_mutate,
    )


async def reserve_root_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    calls: int = 1,
    reserve_tokens: int | None = None,
    estimated_input_tokens: int = 0,
    requested_max_output_tokens: int | None = None,
    role: str = "primary",
    locked_root: AgentRun | None = None,
    attempt: AttemptRef | None = None,
    max_pending_unknown_model_ops: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[bool, str | None, RootBudgetSnapshot | None]:
    """在根运行行锁（PG FOR UPDATE / SQLite CAS）下原子预留模型调用次数与 input+output Token 配额。"""
    units = max(0, int(calls))
    clean_role = str(role or "primary").strip() or "primary"

    async def _mutate(
        state: _RootBudgetTxState,
    ) -> tuple[dict[str, int] | None, tuple[bool, str | None, RootBudgetSnapshot | None], Callable[[AgentRun], None] | None]:
        if attempt is not None and not _run_matches_active_attempt(state.current_run, attempt):
            raise RunConflictError("执行器租约已失效，拒绝过期尝试预留模型预算")
        snap = _snapshot_from_root(state.root)
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=op_id)
        if op_state.status in ("reserved", "unknown", "settled", "written_off") or "mc" in op_state.settled_domains:
            res_tok = {op_id: op_state.reserved_tokens} if op_state.status == "reserved" and op_state.reserved_tokens > 0 else {}
            return None, (True, None, _snapshot_from_root(state.root, reserved_tokens_by_op=res_tok)), None

        eff_max_pending_unknown = _resolve_effective_max_pending_unknown_model_ops(
            state.root,
            max_pending_unknown_model_ops=max_pending_unknown_model_ops,
            run_settings=run_settings,
        )
        if snap.unknown_model_ops_count >= eff_max_pending_unknown:
            return None, (False, "root_unknown_model_ops_backpressure_exceeded", snap), None

        effective_max_output = (
            state.current_run.agent_max_output_tokens
            if state.current_run is not None and state.current_run.agent_max_output_tokens is not None
            else state.root.agent_max_output_tokens
        )
        eff_reserve, _clamped_out, exhausted = _compute_effective_token_reservation(
            snap,
            reserve_tokens=reserve_tokens,
            agent_max_output_tokens=effective_max_output,
            estimated_input_tokens=estimated_input_tokens,
            requested_max_output_tokens=requested_max_output_tokens,
        )
        if exhausted or (
            snap.max_total_tokens is not None
            and (
                snap.committed_and_reserved_tokens >= snap.max_total_tokens
                or (eff_reserve > 0 and snap.committed_and_reserved_tokens + eff_reserve > snap.max_total_tokens)
            )
        ):
            return None, (False, "root_tokens_budget_exceeded", snap), None
        if units > 0 and snap.max_model_calls is not None and snap.committed_and_reserved_model_calls + units > snap.max_model_calls:
            return None, (False, "root_model_calls_budget_exceeded", snap), None
        if units == 0 and eff_reserve == 0:
            return None, (True, None, snap), None

        deltas: dict[str, int] = {}
        if units > 0:
            deltas["root_reserved_model_calls"] = units
        if eff_reserve > 0:
            deltas["root_reserved_tokens"] = eff_reserve
        updated_snap = _snapshot_from_root(
            state.root,
            reserved_model_calls_by_op=({op_id: units} if units > 0 else None),
            reserved_tokens_by_op=({op_id: eff_reserve} if eff_reserve > 0 else None),
        )
        updated_snap.reserved_model_calls += units
        updated_snap.reserved_tokens += eff_reserve

        def _audit(target_root: AgentRun) -> None:
            _record_reserved_audit(
                db, root=target_root, audit_key=op_id, op_id=op_id, kind="model",
                run_id=run_id, active=True, calls=units, reserved_tokens=eff_reserve, role=clean_role,
            )

        return deltas, (True, None, updated_snap), _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务模型预算并发竞争冲突，请重试",
        locked_root=locked_root,
        load_current_run=True,
        missing_factory=lambda: (True, None, None),
        mutate=_mutate,
    )


async def settle_root_model_usage(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    model_calls: int = 0,
    total_tokens: int = 0,
    steps: int = 0,
    role: str | None = None,
    locked_root: AgentRun | None = None,
    attempt: AttemptRef | None = None,
) -> RootBudgetSnapshot | None:
    """在根运行行锁/CAS 下按 op_id 幂等结算模型调用次数、Token 消耗与步骤数，同事务写入脱敏审计回执。"""

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, RootBudgetSnapshot | None, Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=op_id)
        if locked_root is None and op_state.status not in ("reserved", "unknown") and not op_state.settled_domains:
            found = await _find_and_lock_holding_root(
                db, tenant_id=int(state.root.tenant_id), exclude_root_id=state.root.id, audit_key=op_id
            )
            if found is not None:
                state.root, op_state = found
        if attempt is not None and not _run_matches_active_attempt(state.current_run, attempt) and op_state.status not in ("reserved", "unknown"):
            return None, _snapshot_from_root(state.root), None
        if op_state.status == "written_off":
            return None, _snapshot_from_root(state.root), None

        had_reserved = op_state.status == "reserved"
        had_unknown = op_state.status == "unknown"
        eff_role = str(role or op_state.role or "primary").strip() or "primary"
        calls, tokens, step_inc = max(0, int(model_calls)), max(0, int(total_tokens)), max(0, int(steps))
        deltas: dict[str, int] = {}
        closed_domains: list[str] = []
        settled_calls_delta = 0
        settled_tokens_delta = 0

        if had_reserved:
            if op_state.calls > 0:
                deltas["root_reserved_model_calls"] = deltas.get("root_reserved_model_calls", 0) - op_state.calls
            if op_state.reserved_tokens > 0:
                deltas["root_reserved_tokens"] = deltas.get("root_reserved_tokens", 0) - op_state.reserved_tokens
        elif had_unknown:
            deltas["root_unknown_model_ops_count"] = -1
            if op_state.calls > 0:
                deltas["root_unknown_model_calls"] = deltas.get("root_unknown_model_calls", 0) - op_state.calls
            if op_state.reserved_tokens > 0:
                deltas["root_unknown_tokens"] = deltas.get("root_unknown_tokens", 0) - op_state.reserved_tokens

        if calls > 0 and (had_unknown or "mc" not in op_state.settled_domains):
            deltas["root_settled_model_calls"] = calls
            settled_calls_delta = calls
            closed_domains.append("mc")
            if tokens == 0 and "mt" not in op_state.settled_domains:
                closed_domains.append("mt")
        if tokens > 0 and (had_unknown or "mt" not in op_state.settled_domains):
            deltas["root_settled_total_tokens"] = tokens
            settled_tokens_delta = tokens
            if "mt" not in closed_domains:
                closed_domains.append("mt")
        if had_unknown and calls == 0 and tokens == 0:
            closed_domains = ["mc", "mt"]
        if step_inc > 0 and "st" not in op_state.settled_domains:
            deltas["root_settled_steps"] = step_inc
            if "st" not in closed_domains:
                closed_domains.append("st")

        if not had_reserved and not had_unknown and not closed_domains:
            return None, _snapshot_from_root(state.root), None

        snap = _snapshot_from_root(state.root)
        for col, delta in deltas.items():
            attr = col.removeprefix("root_")
            if hasattr(snap, attr):
                setattr(snap, attr, max(0, int(getattr(snap, attr)) + delta))

        def _audit(target_root: AgentRun) -> None:
            if had_reserved:
                _record_reserved_audit(
                    db, root=target_root, audit_key=op_id, op_id=op_id, kind="model", run_id=run_id, active=False
                )
            elif had_unknown:
                _record_root_budget_op_unknown_audit(
                    db, root=target_root, op_id=op_id, kind="model", run_id=run_id, role=eff_role, active=False
                )
            if closed_domains:
                _record_root_budget_op_audit(
                    db, root=target_root, run_id=run_id, op_id=op_id, kind="model",
                    outcome="settled", domains=closed_domains, role=eff_role,
                    model_calls=settled_calls_delta, total_tokens=settled_tokens_delta,
                )

        return deltas, snap, _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务模型预算结算并发竞争冲突，请重试",
        locked_root=locked_root,
        load_current_run=(attempt is not None),
        mutate=_mutate,
    )


async def mark_root_model_call_unknown(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    calls: int = 1,
    estimated_tokens: int | None = None,
    role: str | None = None,
    disposition: str = "stream_interrupted_unknown",
    attempt: AttemptRef | None = None,
) -> RootBudgetSnapshot | None:
    """在根运行行锁/CAS 下将中断/取消且缺最终回执的模型调用转为保守 UNKNOWN 占用（永不静默转为 settled）。"""

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, RootBudgetSnapshot | None, Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=op_id)
        if op_state.status not in ("reserved", "unknown") and not op_state.settled_domains:
            found = await _find_and_lock_holding_root(
                db, tenant_id=int(state.root.tenant_id), exclude_root_id=state.root.id, audit_key=op_id
            )
            if found is not None:
                state.root, op_state = found
        if attempt is not None and not _run_matches_active_attempt(state.current_run, attempt) and op_state.status not in ("reserved", "unknown"):
            return None, _snapshot_from_root(state.root), None
        if op_state.status in ("settled", "written_off") or "mc" in op_state.settled_domains or "mt" in op_state.settled_domains:
            return None, _snapshot_from_root(state.root), None

        had_reserved = op_state.status == "reserved"
        had_unknown = op_state.status == "unknown"
        cand_tokens = int(estimated_tokens) if estimated_tokens is not None and int(estimated_tokens) > 0 else op_state.reserved_tokens
        new_calls = max(op_state.calls, max(1, int(calls)))
        new_tokens = max(op_state.reserved_tokens, max(0, cand_tokens)) if had_unknown else max(0, cand_tokens)
        eff_role = str(role or op_state.role or "primary").strip() or "primary"
        eff_run_id = run_id or op_state.run_id
        now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")

        deltas: dict[str, int] = {}
        if had_reserved:
            deltas["root_reserved_model_calls"] = -op_state.calls
            deltas["root_reserved_tokens"] = -op_state.reserved_tokens
            deltas["root_unknown_model_ops_count"] = 1
            deltas["root_unknown_model_calls"] = new_calls
            deltas["root_unknown_tokens"] = new_tokens
        elif had_unknown:
            deltas["root_unknown_model_calls"] = new_calls - op_state.calls
            deltas["root_unknown_tokens"] = new_tokens - op_state.reserved_tokens
        else:
            deltas["root_unknown_model_ops_count"] = 1
            deltas["root_unknown_model_calls"] = new_calls
            deltas["root_unknown_tokens"] = new_tokens

        snap = _snapshot_from_root(state.root)
        for col, delta in deltas.items():
            attr = col.removeprefix("root_")
            if hasattr(snap, attr):
                setattr(snap, attr, max(0, int(getattr(snap, attr)) + delta))
        snap.unknown_model_ops[op_id] = {
            "calls": new_calls,
            "reserved_tokens": new_tokens,
            "role": eff_role,
            "disposition": disposition,
            "run_id": eff_run_id,
            "updated_at": now_iso,
        }

        def _audit(target_root: AgentRun) -> None:
            if had_reserved:
                _record_reserved_audit(
                    db, root=target_root, audit_key=op_id, op_id=op_id, kind="model", run_id=eff_run_id, active=False
                )
            _record_root_budget_op_unknown_audit(
                db, root=target_root, op_id=op_id, kind="model", run_id=eff_run_id,
                calls=new_calls, reserved_tokens=new_tokens, role=eff_role,
                disposition=disposition, updated_at=now_iso, active=True,
            )

        return deltas, snap, _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务模型未知态落盘并发竞争冲突，请重试",
        load_current_run=(attempt is not None),
        mutate=_mutate,
    )


async def write_off_root_unknown_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    calls: int | None = None,
    tokens: int | None = None,
    reason: str = "operator_write_off",
    actor_id: int | None = None,
) -> tuple[bool, RootBudgetSnapshot | None]:
    """在根运行行锁/CAS 保护下显式核销单笔 UNKNOWN 模型调用至 written_off_*（严禁混入 settled_*）。"""

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, tuple[bool, RootBudgetSnapshot | None], Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=op_id)
        if op_state.status != "unknown":
            found = await _find_and_lock_holding_root(
                db, tenant_id=int(state.root.tenant_id), exclude_root_id=state.root.id, audit_key=op_id
            )
            if found is not None and found[1].status == "unknown":
                state.root, op_state = found
        if op_state.status != "unknown":
            return None, (False, _snapshot_from_root(state.root)), None

        prev_calls = max(0, int(op_state.calls))
        prev_tokens = max(0, int(op_state.reserved_tokens))
        eff_calls = prev_calls if calls is None else max(0, int(calls))
        eff_tokens = prev_tokens if tokens is None else max(0, int(tokens))
        eff_role = str(op_state.role or "primary").strip() or "primary"
        deltas = {
            "root_unknown_model_ops_count": -1,
            "root_unknown_model_calls": -prev_calls,
            "root_unknown_tokens": -prev_tokens,
            "root_written_off_model_calls": eff_calls,
            "root_written_off_tokens": eff_tokens,
        }
        snap = _snapshot_from_root(state.root)
        for col, delta in deltas.items():
            attr = col.removeprefix("root_")
            if hasattr(snap, attr):
                setattr(snap, attr, max(0, int(getattr(snap, attr)) + delta))

        def _audit(target_root: AgentRun) -> None:
            _record_root_budget_op_unknown_audit(
                db, root=target_root, op_id=op_id, kind="model", run_id=run_id, role=eff_role, active=False
            )
            _record_root_budget_op_audit(
                db, root=target_root, run_id=run_id, op_id=op_id, kind="model",
                outcome="written_off", domains=("mc", "mt"), role=eff_role,
                written_off_calls=eff_calls, written_off_tokens=eff_tokens, reason=reason, actor_id=actor_id,
            )

        return deltas, (True, snap), _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务未知模型调用核销并发竞争冲突，请重试",
        missing_factory=lambda: (False, None),
        mutate=_mutate,
    )


async def settle_root_step(
    db: AsyncSession,
    *,
    run_id: str,
    step_op_id: str,
    steps: int = 1,
    locked_root: AgentRun | None = None,
) -> RootBudgetSnapshot | None:
    """在步骤检查点落盘事务内按 step_op_id 独立幂等结算 Agent 推理步数。"""
    step_inc = max(0, int(steps))
    if step_inc <= 0:
        return None
    audit_key = _step_audit_key(step_op_id)

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, RootBudgetSnapshot | None, Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=audit_key)
        if op_state.status == "settled" or "st" in op_state.settled_domains:
            return None, _snapshot_from_root(state.root), None
        snap = _snapshot_from_root(state.root)
        snap.settled_steps += step_inc

        def _audit(target_root: AgentRun) -> None:
            _record_root_budget_op_audit(
                db, root=target_root, audit_key=audit_key, op_id=step_op_id, kind="step",
                run_id=run_id, outcome="settled", domains=("st",),
            )

        return {"root_settled_steps": step_inc}, snap, _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务推理步数结算并发竞争冲突，请重试",
        locked_root=locked_root,
        mutate=_mutate,
    )


async def release_root_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    attempt: AttemptRef | None = None,
) -> RootBudgetSnapshot | None:
    """在根运行行锁/CAS 下释放发包前中止（not_sent）的模型调用与 Token 预留额度。"""

    async def _mutate(state: _RootBudgetTxState) -> tuple[dict[str, int] | None, RootBudgetSnapshot | None, Callable[[AgentRun], None] | None]:
        op_state = await _load_op_state(db, tenant_id=int(state.root.tenant_id), root_id=state.root.id, audit_key=op_id)
        if op_state.status != "reserved" and not op_state.settled_domains:
            found = await _find_and_lock_holding_root(
                db, tenant_id=int(state.root.tenant_id), exclude_root_id=state.root.id, audit_key=op_id
            )
            if found is not None:
                state.root, op_state = found
        if attempt is not None and not _run_matches_active_attempt(state.current_run, attempt) and op_state.status != "reserved":
            return None, _snapshot_from_root(state.root), None
        if op_state.status != "reserved":
            return None, _snapshot_from_root(state.root), None
        deltas = {
            "root_reserved_model_calls": -op_state.calls,
            "root_reserved_tokens": -op_state.reserved_tokens,
        }
        snap = _snapshot_from_root(state.root)
        snap.reserved_model_calls = max(0, snap.reserved_model_calls - op_state.calls)
        snap.reserved_tokens = max(0, snap.reserved_tokens - op_state.reserved_tokens)

        def _audit(target_root: AgentRun) -> None:
            _record_reserved_audit(
                db, root=target_root, audit_key=op_id, op_id=op_id, kind="model", run_id=run_id, active=False
            )
            _record_root_budget_op_audit(
                db, root=target_root, run_id=run_id, op_id=op_id, kind="model",
                outcome="released", domains=("mc", "mt"), role=op_state.role,
            )

        return deltas, snap, _audit

    return await _with_root_budget_tx(
        db,
        run_id=run_id,
        conflict_message="根任务模型预留释放并发竞争冲突，请重试",
        load_current_run=(attempt is not None),
        mutate=_mutate,
    )


async def transfer_root_budget_reservations(
    db: AsyncSession,
    *,
    old_root_id: str,
    new_root_id: str | None,
    transferred_run_ids: Sequence[str],
    ensure_subagent_run_ids: Sequence[str] = (),
) -> dict[str, Any]:
    """受控转交时按稳定升序同时锁定旧根、新根与被转交运行行，原子迁入全部在途动作/模型/Token 预留。

    若目标根任一项额度不足，立即抛出 RootBudgetExceededError 且绝不修改旧根或新根状态。
    """
    unique_runs = list(dict.fromkeys(str(rid).strip() for rid in transferred_run_ids if str(rid).strip()))
    ensure_subs = list(dict.fromkeys(str(rid).strip() for rid in ensure_subagent_run_ids if str(rid).strip()))
    if (not unique_runs and not ensure_subs) or new_root_id == old_root_id:
        return {}

    lock_ids = sorted({old_root_id, *([new_root_id] if new_root_id else []), *unique_runs, *ensure_subs})
    locked_rows: dict[str, AgentRun] = {}
    for rid in lock_ids:
        row = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == rid)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if row is not None:
            locked_rows[rid] = row

    old_root = locked_rows.get(old_root_id)
    new_root = locked_rows.get(new_root_id) if new_root_id else None
    if old_root is None:
        return {}

    scan_run_ids = list(dict.fromkeys([*unique_runs, *ensure_subs]))
    run_id_set = set(scan_run_ids)
    extra_action_ids: set[str] = set()
    if scan_run_ids:
        for aid in (await db.scalars(select(RunToolAction.id).where(RunToolAction.run_id.in_(scan_run_ids)))).all():
            cleaned = str(aid).strip()
            if cleaned:
                extra_action_ids.add(cleaned)
                extra_action_ids.add(f"tool_action:{cleaned}")

    old_active = await _load_root_active_ops(db, tenant_id=int(old_root.tenant_id), root_id=old_root.id)
    res_actions: dict[str, int] = {}
    unk_actions: dict[str, int] = {}
    action_owners: dict[str, str] = {}
    for src, dst in ((old_active.reserved_actions, res_actions), (old_active.unknown_actions, unk_actions)):
        for act_id, item in src.items():
            owner = _action_belongs_to_runs(act_id, item.get("run_id"), run_id_set, extra_action_ids)
            if owner is not None or act_id in extra_action_ids:
                dst[act_id] = max(0, int(item.get("units") or 0))
                if owner:
                    action_owners[act_id] = owner
    for rid in ensure_subs:
        sub_key = f"subagent:{rid}"
        if sub_key not in res_actions and sub_key not in unk_actions and sub_key not in old_active.settled_action_ids:
            res_actions[sub_key] = 1
            action_owners[sub_key] = rid

    res_calls: dict[str, int] = {}
    res_tokens: dict[str, int] = {}
    model_owners: dict[str, str] = {}
    model_roles: dict[str, str] = {}
    for op_id, item in old_active.reserved_models.items():
        owner = _model_op_belongs_to_runs(op_id, item.get("run_id"), run_id_set)
        if owner is not None:
            if int(item.get("calls") or 0) > 0:
                res_calls[op_id] = int(item["calls"])
            if int(item.get("reserved_tokens") or 0) > 0:
                res_tokens[op_id] = int(item["reserved_tokens"])
            model_owners[op_id] = owner
            if item.get("role"):
                model_roles[op_id] = str(item["role"])

    unk_models: dict[str, dict[str, Any]] = {}
    for op_id, item in old_active.unknown_models.items():
        owner = _model_op_belongs_to_runs(op_id, item.get("run_id"), run_id_set)
        if owner is not None:
            unk_models[op_id] = {**item, "run_id": owner}

    old_res_actions_sum = sum(v for k, v in res_actions.items() if k in old_active.reserved_actions)
    old_unk_actions_sum = sum(unk_actions.values())
    old_res_calls_sum = sum(res_calls.values())
    old_res_tokens_sum = sum(res_tokens.values())
    old_unk_ops_sum = len(unk_models)
    old_unk_calls_sum = sum(max(0, int(v.get("calls") or 0)) for v in unk_models.values())
    old_unk_tokens_sum = sum(max(0, int(v.get("reserved_tokens") or 0)) for v in unk_models.values())

    if new_root is not None:
        new_active = await _load_root_active_ops(db, tenant_id=int(new_root.tenant_id), root_id=new_root.id)
        new_snap = _snapshot_from_root(new_root)
        existing_new_actions = set(new_active.reserved_actions) | set(new_active.unknown_actions) | new_active.settled_action_ids
        add_res_actions = sum(v for k, v in res_actions.items() if k not in existing_new_actions and v > 0)
        add_unk_actions = sum(v for k, v in unk_actions.items() if k not in existing_new_actions and v > 0)
        if new_snap.max_total_actions is not None and (add_res_actions + add_unk_actions) > 0:
            if new_snap.committed_and_reserved + add_res_actions + add_unk_actions > new_snap.max_total_actions:
                raise RootBudgetExceededError(
                    f"目标根运行 {new_root.id} 预算不足（root_actions_budget_exceeded），拒绝转交在途任务"
                )
        new_unk_models = {k: v for k, v in unk_models.items() if k not in new_active.unknown_models}
        add_unk_ops = len(new_unk_models)
        eff_max_unk = _resolve_effective_max_pending_unknown_model_ops(new_root)
        if add_unk_ops > 0 and new_snap.unknown_model_ops_count + add_unk_ops > eff_max_unk:
            raise RootBudgetExceededError(
                f"目标根运行 {new_root.id} 预算不足（root_unknown_model_ops_backpressure_exceeded），拒绝转交在途任务"
            )
        add_res_calls = sum(v for k, v in res_calls.items() if k not in new_active.reserved_models and k not in new_active.unknown_models and v > 0)
        add_unk_calls = sum(max(0, int(v.get("calls") or 0)) for v in new_unk_models.values())
        if (add_res_calls + add_unk_calls) > 0 and new_snap.max_model_calls is not None:
            if new_snap.committed_and_reserved_model_calls + add_res_calls + add_unk_calls > new_snap.max_model_calls:
                raise RootBudgetExceededError(
                    f"目标根运行 {new_root.id} 预算不足（root_model_calls_budget_exceeded），拒绝转交在途任务"
                )
        add_res_tokens = sum(v for k, v in res_tokens.items() if k not in new_active.reserved_models and k not in new_active.unknown_models and v > 0)
        add_unk_tokens = sum(max(0, int(v.get("reserved_tokens") or 0)) for v in new_unk_models.values())
        if new_snap.max_total_tokens is not None and (
            (
                (add_res_tokens + add_unk_tokens) > 0
                and new_snap.committed_and_reserved_tokens + add_res_tokens + add_unk_tokens > new_snap.max_total_tokens
            )
            or (
                ((add_res_calls + add_unk_calls) > 0 or (add_res_tokens + add_unk_tokens) > 0)
                and new_snap.committed_and_reserved_tokens >= new_snap.max_total_tokens
            )
        ):
            raise RootBudgetExceededError(
                f"目标根运行 {new_root.id} 预算不足（root_tokens_budget_exceeded），拒绝转交在途任务"
            )

        new_deltas = {
            "root_reserved_actions": add_res_actions,
            "root_unknown_actions": add_unk_actions,
            "root_reserved_model_calls": add_res_calls,
            "root_reserved_tokens": add_res_tokens,
            "root_unknown_model_ops_count": add_unk_ops,
            "root_unknown_model_calls": add_unk_calls,
            "root_unknown_tokens": add_unk_tokens,
        }
        for col, val in _compute_updated_budget_values(new_root, new_deltas).items():
            setattr(new_root, col, val)
        new_root.root_budget_version = int(new_root.root_budget_version or 0) + 1
        for act_id, units in res_actions.items():
            if act_id not in existing_new_actions and units > 0:
                _record_reserved_audit(
                    db, root=new_root, audit_key=_action_audit_key(act_id), op_id=act_id, kind="action",
                    run_id=action_owners.get(act_id), active=True, units=units,
                )
        for act_id, units in unk_actions.items():
            if act_id not in existing_new_actions and units > 0:
                _record_root_budget_op_unknown_audit(
                    db, root=new_root, audit_key=_action_audit_key(act_id), op_id=act_id, kind="action",
                    run_id=action_owners.get(act_id), units=units, disposition="action_unknown", active=True,
                    transferred_from_root_id=old_root.id,
                )
        for op_id in set(res_calls) | set(res_tokens):
            if op_id not in new_active.reserved_models and op_id not in new_active.unknown_models:
                _record_reserved_audit(
                    db, root=new_root, audit_key=op_id, op_id=op_id, kind="model",
                    run_id=model_owners.get(op_id), active=True,
                    calls=res_calls.get(op_id, 0), reserved_tokens=res_tokens.get(op_id, 0),
                    role=model_roles.get(op_id, "primary"),
                )
        for op_id, item in new_unk_models.items():
            _record_root_budget_op_unknown_audit(
                db, root=new_root, op_id=op_id, kind="model", run_id=item.get("run_id"),
                calls=int(item.get("calls") or 0), reserved_tokens=int(item.get("reserved_tokens") or 0),
                role=item.get("role"), disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
                updated_at=item.get("updated_at"), active=True, transferred_from_root_id=old_root.id,
            )

    old_deltas = {
        "root_reserved_actions": -old_res_actions_sum,
        "root_unknown_actions": -old_unk_actions_sum,
        "root_reserved_model_calls": -old_res_calls_sum,
        "root_reserved_tokens": -old_res_tokens_sum,
        "root_unknown_model_ops_count": -old_unk_ops_sum,
        "root_unknown_model_calls": -old_unk_calls_sum,
        "root_unknown_tokens": -old_unk_tokens_sum,
    }
    for col, val in _compute_updated_budget_values(old_root, old_deltas).items():
        setattr(old_root, col, val)
    old_root.root_budget_version = int(old_root.root_budget_version or 0) + 1
    to_root_id = new_root.id if new_root is not None else None
    for act_id in res_actions:
        if act_id in old_active.reserved_actions:
            _record_reserved_audit(
                db, root=old_root, audit_key=_action_audit_key(act_id), op_id=act_id, kind="action",
                run_id=action_owners.get(act_id), active=False,
            )
    for act_id, units in unk_actions.items():
        _record_root_budget_op_unknown_audit(
            db, root=old_root, audit_key=_action_audit_key(act_id), op_id=act_id, kind="action",
            run_id=action_owners.get(act_id), units=units, disposition="action_unknown", active=False,
            transferred_to_root_id=to_root_id,
        )
    for op_id in set(res_calls) | set(res_tokens):
        _record_reserved_audit(
            db, root=old_root, audit_key=op_id, op_id=op_id, kind="model",
            run_id=model_owners.get(op_id), active=False,
        )
    for op_id, item in unk_models.items():
        _record_root_budget_op_unknown_audit(
            db, root=old_root, op_id=op_id, kind="model", run_id=item.get("run_id"),
            calls=int(item.get("calls") or 0), reserved_tokens=int(item.get("reserved_tokens") or 0),
            role=item.get("role"), disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
            updated_at=item.get("updated_at"), active=False, transferred_to_root_id=to_root_id,
        )

    await db.flush()
    return {
        "reserved_actions": res_actions,
        "unknown_actions": unk_actions,
        "action_owners": action_owners,
        "reserved_model_calls": res_calls,
        "reserved_tokens": res_tokens,
        "unknown_model_ops": unk_models,
        "model_owners": model_owners,
        "model_roles": model_roles,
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
    running_cursor: int,
    after: int,
    through: int | None,
    max_frames: int | None,
    out: list[dict[str, Any]],
) -> int:
    """将单条持久化 AG-UI 事件行（普通行、折叠块或历史 NULL 行）展开为纯值帧字典，不修改 ORM 状态。"""
    if (
        isinstance(ag_ui_chunks, Mapping)
        and ag_ui_chunks.get("start") is not None
        and isinstance(ag_ui_chunks.get("lens"), list)
        and len(ag_ui_chunks["lens"]) > 0
    ):
        start_seq = int(ag_ui_chunks["start"])
        lens = [max(0, int(item)) for item in ag_ui_chunks["lens"]]
        end_seq = start_seq + len(lens) - 1
        next_cursor = max(running_cursor, int(ag_ui_seq) if ag_ui_seq is not None else end_seq)
        if end_seq <= after or (through is not None and start_seq > through):
            return next_cursor
        if not isinstance(details, Mapping):
            return next_cursor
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
        return next_cursor

    if ag_ui_seq is not None:
        seq = int(ag_ui_seq)
        if seq > after and (through is None or seq <= through) and (max_frames is None or len(out) < max_frames):
            if isinstance(details, Mapping):
                out.append({"sequence": seq, "event": dict(details)})
        return max(running_cursor, seq)

    seq = running_cursor + 1
    if seq > after and (through is None or seq <= through) and (max_frames is None or len(out) < max_frames):
        if isinstance(details, Mapping):
            out.append({"sequence": seq, "event": dict(details)})
    return seq


async def max_ag_ui_seq(db: AsyncSession, run_id: str) -> int:
    """查询指定运行已持久化 AG-UI 协议帧的最大连续序号（兼容 ag_ui_seq IS NULL 历史行）。"""
    max_seq, total_count, null_count = (
        await db.execute(
            select(
                func.max(AgentRunEvent.ag_ui_seq),
                func.count(),
                func.sum(case((AgentRunEvent.ag_ui_seq.is_(None), 1), else_=0)),
            ).where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
        )
    ).one()
    total = int(total_count or 0)
    if total == 0:
        return 0
    if max_seq is None:
        return total
    if not null_count:
        return int(max_seq)
    last_non_null_sequence = await db.scalar(
        select(func.max(AgentRunEvent.sequence)).where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            AgentRunEvent.ag_ui_seq.is_not(None),
        )
    )
    if last_non_null_sequence is None:
        return total
    trailing_nulls = await db.scalar(
        select(func.count())
        .select_from(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            AgentRunEvent.ag_ui_seq.is_(None),
            AgentRunEvent.sequence > last_non_null_sequence,
        )
    )
    return int(max_seq) + int(trailing_nulls or 0)


async def max_ag_ui_seqs_batch(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    """批量查询多个运行已持久化 AG-UI 协议帧的最大连续序号（兼容历史行）。"""
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(
                AgentRunEvent.run_id,
                func.max(AgentRunEvent.ag_ui_seq),
                func.count(),
                func.sum(case((AgentRunEvent.ag_ui_seq.is_(None), 1), else_=0)),
            )
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .group_by(AgentRunEvent.run_id)
        )
    ).all()
    result: dict[str, int] = {}
    mixed_ids: list[str] = []
    for rid, max_seq, total_count, null_count in rows:
        total = int(total_count or 0)
        if total == 0:
            result[rid] = 0
        elif max_seq is None:
            result[rid] = total
        elif not null_count:
            result[rid] = int(max_seq)
        else:
            mixed_ids.append(rid)
    for rid in mixed_ids:
        result[rid] = await max_ag_ui_seq(db, rid)
    return result


async def replay_ag_ui_frames(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
    limit: int = 200,
    through: int | None = None,
) -> list[dict[str, Any]]:
    """从持久化事件表中按游标展开严格连续（after+1, after+2, ...）的 AG-UI 纯值帧。"""
    if after < 0 or not 1 <= limit <= 500 or (through is not None and through < 0):
        raise ValueError("无效的 AG-UI 事件游标或数量")
    if through is not None:
        if through <= after:
            return []
        effective_limit = min(limit, through - after)
    else:
        effective_limit = limit

    has_legacy = (
        await db.scalar(
            select(AgentRunEvent.id)
            .where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                AgentRunEvent.ag_ui_seq.is_(None),
            )
            .limit(1)
        )
    ) is not None

    base_stmt = select(AgentRunEvent.details, AgentRunEvent.ag_ui_seq, AgentRunEvent.ag_ui_chunks).where(
        AgentRunEvent.run_id == run_id,
        AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
    )
    if not has_legacy:
        stmt = base_stmt.where(AgentRunEvent.ag_ui_seq > after).order_by(AgentRunEvent.ag_ui_seq.asc(), AgentRunEvent.sequence.asc()).limit(effective_limit)
        cursor = after
    else:
        has_modern = (
            await db.scalar(
                select(AgentRunEvent.id)
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                    AgentRunEvent.ag_ui_seq.is_not(None),
                )
                .limit(1)
            )
        ) is not None
        if not has_modern:
            stmt = base_stmt.order_by(AgentRunEvent.sequence.asc()).offset(after).limit(effective_limit)
            cursor = after
        else:
            stmt = base_stmt.order_by(AgentRunEvent.sequence.asc())
            cursor = 0

    frames: list[dict[str, Any]] = []
    for details, ag_ui_seq, ag_ui_chunks in (await db.execute(stmt)).all():
        cursor = _expand_ag_ui_row(
            details,
            ag_ui_seq,
            ag_ui_chunks,
            running_cursor=cursor,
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
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.sequence)
        )
    ).all()
    frames_by_run: dict[str, list[dict[str, Any]]] = {rid: [] for rid in unique_ids}
    cursors: dict[str, int] = {}
    for rid, details, ag_ui_seq, ag_ui_chunks in rows:
        cursors[rid] = _expand_ag_ui_row(
            details,
            ag_ui_seq,
            ag_ui_chunks,
            running_cursor=cursors.get(rid, 0),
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
