# -*- coding: utf-8 -*-
"""Attempt 执行权五元组 CAS 围栏、认领/排空/失联接管、根任务累计预算账本、PostCommitSignals 与事件落盘。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import hashlib
import json
from types import EllipsisType
from typing import Any
from uuid import uuid4

from ag_ui.core import EventType
from sqlalchemy import Text, and_, case, cast, event, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement, Select

from app.core.concurrency import (
    ACTION_LIMIT_SOURCE_EXPLICIT,
    ACTION_LIMIT_SOURCE_LEGACY_DEFAULT,
    ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN,
    ACTION_LIMIT_SOURCE_UNLIMITED,
    UNKNOWN_OPS_STORAGE_TIERED_V1,
    RootUsageBudgetTracker,
)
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
    iter_task_ledger_sync_hooks,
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


def decode_step_cursor(
    snapshot: RunStepSnapshot,
    *,
    legacy_has_trailing_tool_calls: bool = False,
) -> StepCursor:
    """单一游标解码器：存在 cursor 时严格校验版本（未知版本失败关闭）；
    缺失 cursor 时仅保留单向历史读取（退出判据：`SELECT count(*) FROM yp_run_step_snapshot WHERE state_json->>'cursor' IS NULL` 归零后移除）。
    """
    return decode_step_cursor_payload(
        snapshot.state_json if isinstance(snapshot.state_json, Mapping) else None,
        node_name=snapshot.node_name,
        pending_interrupt_json=snapshot.pending_interrupt_json if isinstance(snapshot.pending_interrupt_json, Mapping) else None,
        legacy_has_trailing_tool_calls=legacy_has_trailing_tool_calls,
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
    if state in TERMINAL_STATES and isinstance(run.task_list, dict):
        for sync_hook in iter_task_ledger_sync_hooks():
            await sync_hook(db, run.id, run.task_list)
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


async def _cleanup_run_in_flight_budget_reservations(
    db: AsyncSession,
    run: AgentRun,
    *,
    now: datetime,
    terminal_non_completed: bool,
) -> None:
    """在取消/失败/超时终态或孤儿接管重排队边界清理当前 Run 残留的在途预算预留，杜绝配额永久泄漏。"""
    if run.parent_run_id is None:
        root_preview: AgentRun | None = run
    else:
        root_id = await resolve_root_run_id(db, run.id)
        root_preview = await db.get(AgentRun, root_id)
    if root_preview is None or not isinstance(root_preview.root_budget_state, dict):
        return
    preview_tracker = RootUsageBudgetTracker.from_dict(
        root_preview.root_budget_state,
    )
    if (
        not preview_tracker.reserved_by_action
        and not preview_tracker.reserved_model_calls_by_op
        and not preview_tracker.reserved_tokens_by_op
    ):
        return

    if run.parent_run_id is None:
        root = run
    else:
        root, _current = await _lock_run_and_verified_root(db, run_id=run.id)
    if root is None or not isinstance(root.root_budget_state, dict):
        return

    tracker = RootUsageBudgetTracker.from_dict(
        root.root_budget_state,
    )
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
    changed = False

    for act_key in list(tracker.reserved_by_action):
        if act_key.startswith("subagent:"):
            continue
        owner_rid = tracker.action_run_ids.get(act_key)
        belongs_to_run = (
            owner_rid == run.id
            or act_key in actions_by_key
            or act_key.startswith(f"safe_tool:{run.id}:")
        )
        if not belongs_to_run:
            continue
        if not terminal_non_completed:
            # 孤儿重排队：仅释放无台账记录的 safe_tool 预留；有台账的 tool_action 交由下次认领 reconcile_checkpoint 判定
            if act_key.startswith(f"safe_tool:{run.id}:"):
                tracker.release(act_key)
                changed = True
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
                tracker.settle(act_key, actual_units=1, unknown=True)
                changed = True
            else:
                tracker.release(act_key)
                changed = True
        else:
            tracker.release(act_key)
            changed = True

    unknown_audit_entries: list[tuple[str, dict[str, Any]]] = []
    for op_id in list(set(tracker.reserved_model_calls_by_op) | set(tracker.reserved_tokens_by_op)):
        owner_rid = tracker.model_op_run_ids.get(op_id)
        if owner_rid == run.id or f":{run.id}:" in op_id:
            tracker.mark_model_call_unknown(
                op_id,
                disposition="run_terminated_while_reserved" if terminal_non_completed else "worker_orphan_requeued",
            )
            entry = tracker.unknown_model_ops.get(op_id)
            if isinstance(entry, dict):
                unknown_audit_entries.append((op_id, dict(entry)))
            changed = True

    if changed:
        root.root_budget_state = tracker.to_dict()
        for op_id, entry in unknown_audit_entries:
            _record_root_budget_op_unknown_audit(
                db,
                root=root,
                run_id=entry.get("run_id") or run.id,
                op_id=op_id,
                calls=int(entry.get("calls") or 0),
                reserved_tokens=int(entry.get("reserved_tokens") or 0),
                role=entry.get("role"),
                disposition=str(entry.get("disposition") or "run_terminated_while_reserved"),
                updated_at=entry.get("updated_at"),
            )
        await db.flush()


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


async def initialize_root_budget(
    db: AsyncSession,
    root_run_id: str,
    *,
    max_total_actions: int | None = None,
    max_model_calls: int | None = None,
    max_total_tokens: int | None = None,
    max_pending_unknown_model_ops: int | None = None,
) -> RootUsageBudgetTracker:
    """显式初始化或调整根任务的持久化配额上限（保留已有累计结算、预留与 UNKNOWN 待核对占用）。"""
    root = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if root is None:
        raise RunNotFoundError("根运行不存在")
    if max_total_actions is not None and (
        isinstance(max_total_actions, bool)
        or not isinstance(max_total_actions, int)
        or max_total_actions < 1
    ):
        raise ValueError("max_total_actions 必须为 None 或正整数")
    tracker = RootUsageBudgetTracker.from_dict(
        root.root_budget_state,
        default_max_total_actions=max_total_actions,
    )
    if max_total_actions is not None:
        tracker.max_total_actions = int(max_total_actions)
        tracker.max_total_actions_source = ACTION_LIMIT_SOURCE_EXPLICIT
    if max_model_calls is not None:
        tracker.max_model_calls = max(1, int(max_model_calls))
    if max_total_tokens is not None:
        tracker.max_total_tokens = max(1, int(max_total_tokens))
    if max_pending_unknown_model_ops is not None:
        tracker.max_pending_unknown_model_ops = max(1, int(max_pending_unknown_model_ops))
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def load_root_budget_tracker(db: AsyncSession, *, run_id: str) -> RootUsageBudgetTracker | None:
    """只读加载所属根任务的累计预算核算器快照。"""
    root_id = await resolve_root_run_id(db, run_id)
    raw = await db.scalar(select(AgentRun.root_budget_state).where(AgentRun.id == root_id))
    if raw is None:
        exists = await db.scalar(select(AgentRun.id).where(AgentRun.id == root_id))
        if exists is None:
            return None
    return RootUsageBudgetTracker.from_dict(raw)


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
    run_id: str,
    exclude_root_id: str,
    action_id: str | None = None,
    op_id: str | None = None,
) -> AgentRun | None:
    """当迟到结算/释放到达且当前根不含该预留键时，按同租户同所有者定位实际持有该预留的根运行并加行锁。"""
    run_meta = (
        await db.execute(
            select(AgentRun.tenant_id, AgentRun.owner_id, AgentRun.handoff_from_run_id).where(AgentRun.id == run_id)
        )
    ).first()
    if run_meta is None:
        return None
    tenant_id, owner_id, handoff_src = int(run_meta[0]), int(run_meta[1]), run_meta[2]
    candidates = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.tenant_id == tenant_id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != exclude_root_id,
                    AgentRun.root_budget_state.is_not(None),
                    AgentRun.is_deleted == 0,
                )
                .order_by(
                    case((AgentRun.id == handoff_src, 0), else_=1) if handoff_src else AgentRun.create_time.desc(),
                    AgentRun.create_time.desc(),
                )
                .limit(32)
            )
        ).all()
    )
    for cand in candidates:
        cand_tracker = RootUsageBudgetTracker.from_dict(cand.root_budget_state)
        matched = (action_id is not None and cand_tracker.holds_action(action_id)) or (
            op_id is not None and cand_tracker.holds_model_op(op_id)
        )
        if not matched and op_id is not None and cand_tracker.spilled_unknown_model_ops_count > 0:
            if not (cand_tracker.is_model_calls_settled(op_id) and cand_tracker.is_model_tokens_settled(op_id)):
                db_settled = await _load_settled_budget_op_domains_from_db(
                    db, tenant_id=int(cand.tenant_id), root_id=cand.id, op_id=op_id
                )
                if "mc" not in db_settled and "mt" not in db_settled:
                    cold = await _load_spilled_unknown_budget_op_from_db(
                        db, tenant_id=int(cand.tenant_id), root_id=cand.id, op_id=op_id
                    )
                    matched = cold is not None
        if not matched:
            continue
        locked = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == cand.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if locked is not None:
            return locked
    return None


def _is_sqlite_session(db: AsyncSession) -> bool:
    bind = db.get_bind()
    return bind is not None and bind.dialect.name == "sqlite"


async def _cas_update_sqlite_root_budget(
    db: AsyncSession,
    root: AgentRun,
    *,
    prev_text: str | None,
    new_state: dict[str, Any],
) -> bool:
    """SQLite 无行级 FOR UPDATE 锁，使用 root_budget_state 文本 CAS 防止同进程并发事务发生丢失更新。"""
    cond = (
        AgentRun.root_budget_state.is_(None)
        if prev_text is None
        else cast(AgentRun.root_budget_state, Text) == prev_text
    )
    res = await db.execute(
        update(AgentRun)
        .where(AgentRun.id == root.id, cond)
        .values(root_budget_state=new_state)
        .execution_options(synchronize_session=False)
    )
    if int(res.rowcount or 0) == 1:
        root.root_budget_state = new_state
        return True
    return False


async def reserve_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    units: int = 1,
    max_total_actions: int | None = None,
    locked_root: AgentRun | None = None,
) -> tuple[bool, RootUsageBudgetTracker]:
    """在根运行行锁（PG FOR UPDATE / SQLite CAS）下原子校验并预留根任务操作配额，锁内复核监督根并记录所属 run_id。"""
    if max_total_actions is not None and (
        isinstance(max_total_actions, bool)
        or not isinstance(max_total_actions, int)
        or max_total_actions < 1
    ):
        raise ValueError("max_total_actions 必须为 None 或正整数")
    default_max = int(max_total_actions) if max_total_actions is not None else None
    if locked_root is None and _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            row = (
                await db.execute(
                    select(
                        AgentRun,
                        cast(AgentRun.root_budget_state, Text).label("raw_budget_text"),
                    ).where(AgentRun.id == root_id)
                )
            ).first()
            if row is None:
                raise RunNotFoundError("根运行不存在")
            root, prev_text = row[0], row[1]
            raw_dict = json.loads(prev_text) if isinstance(prev_text, str) and prev_text else None
            tracker = RootUsageBudgetTracker.from_dict(raw_dict, default_max_total_actions=default_max)
            ok = tracker.reserve(action_id, units=units, run_id=run_id)
            if not ok:
                return False, tracker
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                return True, tracker
        raise RunConflictError("根任务预算并发竞争冲突，请重试")

    if locked_root is not None:
        root = locked_root
    else:
        root, _current = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        raise RunNotFoundError("根运行不存在")
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=default_max)
    ok = tracker.reserve(action_id, units=units, run_id=run_id)
    if ok:
        root.root_budget_state = tracker.to_dict()
        await db.flush()
    return ok, tracker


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
    """当 action_id 已不在根预算近期环缓冲与在途预留内时，回查 RunToolAction 终态以保持迟到结算幂等。"""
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


async def settle_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    actual_units: int = 1,
    unknown: bool = False,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁下按 action_id 幂等结算实际用量；若发生迟到结算则精准清理实际持有该预留的根并回查 RunToolAction 防重复计费。"""
    root, _current = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if not tracker.holds_action(action_id) and not tracker.is_action_settled(action_id):
        holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, action_id=action_id)
        if holding_root is not None:
            root = holding_root
            tracker = RootUsageBudgetTracker.from_dict(
                root.root_budget_state,
            )
    if not tracker.holds_action(action_id) and not tracker.is_action_settled(action_id):
        if await _is_tool_action_settled_in_db(db, tenant_id=int(root.tenant_id), action_id=action_id):
            return tracker
    tracker.settle(action_id, actual_units=actual_units, unknown=unknown)
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def release_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    locked_root: AgentRun | None = None,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁下释放未实际发出的预留配额（如 NOT_SENT 失败或取消前回收）。"""
    if locked_root is not None:
        root: AgentRun | None = locked_root
    else:
        root, _current = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if not tracker.holds_action(action_id):
        holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, action_id=action_id)
        if holding_root is not None:
            root = holding_root
            tracker = RootUsageBudgetTracker.from_dict(
                root.root_budget_state,
            )
    tracker.release(action_id)
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


def _compute_effective_token_reservation(
    tracker: RootUsageBudgetTracker,
    *,
    reserve_tokens: int | None,
    agent_max_output_tokens: int | None,
    estimated_input_tokens: int = 0,
    requested_max_output_tokens: int | None = None,
) -> tuple[int, int | None, bool]:
    """计算本次模型调用应预留的总 Token（输入估算 + 封顶输出）与出站 `max_tokens` 封顶值。

    返回 `(reserve_total_tokens, clamped_max_output_tokens, budget_exhausted)`：
    - 当配置了 `max_total_tokens` 且剩余额度不足以容纳 `estimated_input_tokens + >=1` 输出 Token 时，
      直接返回 `budget_exhausted=True` 在发包前阻断，彻底防止输入+输出组合超发。
    """
    if reserve_tokens is not None:
        return max(0, int(reserve_tokens)), None, False
    if tracker.max_total_tokens is None:
        return 0, None, False
    rem = tracker.remaining_tokens or 0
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
        capped_out = min(req_out, tracker.max_total_tokens)
        if tracker.in_flight_reserved_tokens > 0:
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


ROOT_BUDGET_OP_AUDIT_ACTION = "root_budget_op_settled"
ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION = "root_budget_op_unknown"
ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE = "root_budget_op"


def _root_budget_op_audit_keys(root_id: str, op_id: str) -> tuple[str, str]:
    op_sha256 = hashlib.sha256(op_id.encode("utf-8")).hexdigest()
    return f"{root_id}:{op_sha256[:36]}", op_sha256


def _resolve_effective_max_pending_unknown_model_ops(
    tracker: RootUsageBudgetTracker,
    *,
    max_pending_unknown_model_ops: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> int:
    """解析生产预留/转交生效的待结清 UNKNOWN 数量背压阈值（尊重显式根初始化配置，未配置时回退 RunRuntimeSettings）。"""
    if max_pending_unknown_model_ops is not None:
        return max(1, int(max_pending_unknown_model_ops))
    if run_settings is not None:
        limit = max(1, int(run_settings.max_pending_unknown_model_ops))
        if tracker.max_pending_unknown_model_ops is not None:
            return min(max(1, int(tracker.max_pending_unknown_model_ops)), limit)
        return limit
    if tracker.max_pending_unknown_model_ops is not None:
        return max(1, int(tracker.max_pending_unknown_model_ops))
    return max(1, int(RunRuntimeSettings().max_pending_unknown_model_ops))


async def _load_settled_budget_op_domains_from_db(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
    op_id: str,
) -> set[str]:
    """当热缓存发生过淘汰（或旧账本缺明细）且未命中热状态时，回查 yp_audit_event 精确核验是否已结清。"""
    resource_id, op_sha256 = _root_budget_op_audit_keys(root_id, op_id)
    rows = (
        await db.execute(
            select(AuditEvent.subject_hash, AuditEvent.details).where(
                AuditEvent.tenant_id == int(tenant_id),
                AuditEvent.action == ROOT_BUDGET_OP_AUDIT_ACTION,
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.resource_id == resource_id,
                AuditEvent.is_deleted == 0,
            )
        )
    ).all()
    settled_domains: set[str] = set()
    for subject_hash, details in rows:
        if subject_hash and subject_hash != op_sha256:
            continue
        if isinstance(details, Mapping):
            raw_domains = details.get("domains")
            if isinstance(raw_domains, list) and raw_domains:
                for dom in raw_domains:
                    if isinstance(dom, str) and dom:
                        settled_domains.add(dom)
                continue
        settled_domains.update(("mc", "mt"))
    return settled_domains


async def _load_spilled_unknown_budget_op_from_db(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
    op_id: str,
) -> dict[str, Any] | None:
    """回查 yp_audit_event 冷明细表，获取单笔已溢出 UNKNOWN 模型调用的权威元数据。"""
    resource_id, op_sha256 = _root_budget_op_audit_keys(root_id, op_id)
    rows = (
        await db.execute(
            select(AuditEvent.subject_hash, AuditEvent.details)
            .where(
                AuditEvent.tenant_id == int(tenant_id),
                AuditEvent.action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.resource_id == resource_id,
                AuditEvent.is_deleted == 0,
            )
            .order_by(AuditEvent.id.desc())
        )
    ).all()
    for subject_hash, details in rows:
        if subject_hash and subject_hash != op_sha256:
            continue
        if not isinstance(details, Mapping):
            continue
        stored_op_id = details.get("op_id")
        if isinstance(stored_op_id, str) and stored_op_id and stored_op_id != op_id:
            continue
        if details.get("active") is False:
            return None
        return {
            "calls": max(0, int(details.get("calls") or 0)),
            "reserved_tokens": max(0, int(details.get("reserved_tokens") or 0)),
            "role": str(details.get("role") or "primary").strip() or "primary",
            "run_id": str(details["run_id"]) if isinstance(details.get("run_id"), str) and details["run_id"] else None,
            "disposition": str(details.get("disposition") or "stream_interrupted_unknown").strip()
            or "stream_interrupted_unknown",
            "updated_at": (
                str(details["updated_at"])
                if isinstance(details.get("updated_at"), str) and details["updated_at"]
                else None
            ),
        }
    return None


async def _try_rehydrate_spilled_unknown_op(
    db: AsyncSession,
    *,
    root: AgentRun,
    tracker: RootUsageBudgetTracker,
    op_id: str,
) -> bool:
    """若 op_id 已溢出热 unknown_model_ops 且尚未在热状态或审计表中结清/核销，从冷审计表无损还原回热状态。"""
    if op_id in tracker.unknown_model_ops or tracker.spilled_unknown_model_ops_count <= 0:
        return False
    if tracker.is_model_calls_settled(op_id) and tracker.is_model_tokens_settled(op_id):
        return False
    db_settled = await _load_settled_budget_op_domains_from_db(
        db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
    )
    if "mc" in db_settled or "mt" in db_settled:
        return False
    cold = await _load_spilled_unknown_budget_op_from_db(
        db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
    )
    if cold is None:
        return False
    return tracker.rehydrate_spilled_unknown_model_op(
        op_id,
        calls=cold["calls"],
        reserved_tokens=cold["reserved_tokens"],
        role=cold["role"],
        run_id=cold["run_id"],
        disposition=cold["disposition"],
        updated_at=cold["updated_at"],
    )


def _escape_like_prefix(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


async def _collect_missing_cold_unknown_ops(
    db: AsyncSession,
    *,
    root: AgentRun,
    tracker: RootUsageBudgetTracker,
    exclude_op_ids: Sequence[str] = (),
) -> list[tuple[str, dict[str, Any]]]:
    """收集遗留扁平账本中尚未持久化至冷审计表（yp_audit_event）的 UNKNOWN 模型调用明细（只读，幂等）。"""
    if not tracker.needs_unknown_cold_backfill or not tracker.unknown_model_ops:
        return []
    excluded = set(exclude_op_ids)
    expected_prefix = f"{root.id}:"
    escaped_prefix = _escape_like_prefix(expected_prefix)
    rows = (
        await db.execute(
            select(AuditEvent.resource_id, AuditEvent.details)
            .where(
                AuditEvent.tenant_id == int(root.tenant_id),
                AuditEvent.action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.resource_id.like(f"{escaped_prefix}%", escape="\\"),
                AuditEvent.is_deleted == 0,
            )
            .order_by(AuditEvent.id.asc())
        )
    ).all()
    active_cold_ops: set[str] = set()
    for resource_id, details in rows:
        if not isinstance(resource_id, str) or not resource_id.startswith(expected_prefix):
            continue
        if not isinstance(details, Mapping):
            continue
        stored_root_id = details.get("root_run_id")
        if isinstance(stored_root_id, str) and stored_root_id and stored_root_id != root.id:
            continue
        raw_op = details.get("op_id")
        if not isinstance(raw_op, str) or not raw_op:
            continue
        if details.get("active") is False:
            active_cold_ops.discard(raw_op)
        else:
            active_cold_ops.add(raw_op)
    missing: list[tuple[str, dict[str, Any]]] = []
    for op_id, item in tracker.unknown_model_ops.items():
        if op_id in excluded or op_id in active_cold_ops or not isinstance(item, dict):
            continue
        missing.append((op_id, dict(item)))
    return missing


def _emit_cold_unknown_backfill_audits(
    db: AsyncSession,
    *,
    root: AgentRun,
    missing_ops: Sequence[tuple[str, dict[str, Any]]],
) -> None:
    """在根账本权威写事务内补写缺失的冷 UNKNOWN 审计明细。"""
    for op_id, item in missing_ops:
        _record_root_budget_op_unknown_audit(
            db,
            root=root,
            run_id=item.get("run_id"),
            op_id=op_id,
            calls=int(item.get("calls") or 0),
            reserved_tokens=int(item.get("reserved_tokens") or 0),
            role=item.get("role"),
            disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
            updated_at=item.get("updated_at"),
            active=True,
        )


async def load_active_spilled_unknown_model_ops(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
    tracker: RootUsageBudgetTracker,
    exclude_hot_op_ids: set[str] | None = None,
    filter_run_ids: set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """统一冷明细查询入口（SSOT）：从 yp_audit_event 检索尚未结清/核销的活跃冷 UNKNOWN 模型调用明细。"""
    if tracker.spilled_unknown_model_ops_count <= 0:
        return {}
    if filter_run_ids is not None and not filter_run_ids:
        return {}
    excluded_hot = exclude_hot_op_ids if exclude_hot_op_ids is not None else set(tracker.unknown_model_ops)
    expected_prefix = f"{root_id}:"
    escaped_prefix = _escape_like_prefix(expected_prefix)
    rows = (
        await db.execute(
            select(AuditEvent.id, AuditEvent.resource_id, AuditEvent.subject_hash, AuditEvent.details)
            .where(
                AuditEvent.tenant_id == int(tenant_id),
                AuditEvent.action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                AuditEvent.resource_id.like(f"{escaped_prefix}%", escape="\\"),
                AuditEvent.is_deleted == 0,
            )
            .order_by(AuditEvent.id.asc())
        )
    ).all()
    latest_by_op: dict[str, tuple[str, str | None, dict[str, Any]]] = {}
    for _ev_id, resource_id, subject_hash, details in rows:
        if not isinstance(resource_id, str) or not resource_id.startswith(expected_prefix):
            continue
        if not isinstance(details, Mapping):
            continue
        stored_root_id = details.get("root_run_id")
        if isinstance(stored_root_id, str) and stored_root_id and stored_root_id != root_id:
            continue
        raw_op = details.get("op_id")
        if not isinstance(raw_op, str) or not raw_op:
            continue
        if details.get("active") is False:
            latest_by_op.pop(raw_op, None)
            continue
        raw_owner = details.get("run_id")
        owner_str = str(raw_owner) if isinstance(raw_owner, str) and raw_owner else None
        if filter_run_ids is not None:
            owner_str = RootUsageBudgetTracker._model_op_belongs_to_runs(raw_op, owner_str, filter_run_ids)
            if owner_str is None:
                continue
        entry: dict[str, Any] = {
            "calls": max(0, int(details.get("calls") or 0)),
            "reserved_tokens": max(0, int(details.get("reserved_tokens") or 0)),
            "run_id": owner_str,
            "role": str(details.get("role") or "primary").strip() or "primary",
            "disposition": str(details.get("disposition") or "stream_interrupted_unknown").strip()
            or "stream_interrupted_unknown",
        }
        if isinstance(details.get("updated_at"), str) and details["updated_at"]:
            entry["updated_at"] = str(details["updated_at"])
        latest_by_op[raw_op] = (str(resource_id or ""), subject_hash, entry)

    candidates: dict[str, tuple[str, str | None, dict[str, Any]]] = {
        op_id: item
        for op_id, item in latest_by_op.items()
        if op_id not in excluded_hot
        and not (tracker.is_model_calls_settled(op_id) and tracker.is_model_tokens_settled(op_id))
    }
    if not candidates:
        return {}
    cand_res_ids = list({item[0] for item in candidates.values() if item[0]})
    settled_domains_by_hash: dict[str, set[str]] = {}
    settled_domains_by_res: dict[str, set[str]] = {}
    for start in range(0, len(cand_res_ids), 200):
        batch = cand_res_ids[start : start + 200]
        settled_rows = (
            await db.execute(
                select(AuditEvent.resource_id, AuditEvent.subject_hash, AuditEvent.details).where(
                    AuditEvent.tenant_id == int(tenant_id),
                    AuditEvent.action == ROOT_BUDGET_OP_AUDIT_ACTION,
                    AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                    AuditEvent.resource_id.in_(batch),
                    AuditEvent.is_deleted == 0,
                )
            )
        ).all()
        for res_id, subj_hash, details in settled_rows:
            row_domains: set[str] = set()
            if isinstance(details, Mapping):
                raw_domains = details.get("domains")
                if isinstance(raw_domains, list) and raw_domains:
                    row_domains.update(str(dom) for dom in raw_domains if isinstance(dom, str) and dom)
            if not row_domains:
                row_domains.update(("mc", "mt"))
            if subj_hash:
                settled_domains_by_hash.setdefault(str(subj_hash), set()).update(row_domains)
            elif res_id:
                settled_domains_by_res.setdefault(str(res_id), set()).update(row_domains)
    active_spilled: dict[str, dict[str, Any]] = {}
    for op_id, (res_id, subj_hash, entry) in candidates.items():
        op_sha = subj_hash or hashlib.sha256(op_id.encode("utf-8")).hexdigest()
        closed = settled_domains_by_hash.get(op_sha, set()) | settled_domains_by_res.get(res_id, set())
        if "mc" in closed and "mt" in closed:
            continue
        active_spilled[op_id] = entry
    return active_spilled


async def _load_spilled_unknown_ops_for_runs(
    db: AsyncSession,
    *,
    tenant_id: int,
    root_id: str,
    run_ids: Sequence[str],
    exclude_hot_op_ids: set[str],
    tracker: RootUsageBudgetTracker,
) -> dict[str, dict[str, Any]]:
    """子树转交时从 yp_audit_event 检索归属被转交运行集合的活跃冷 UNKNOWN 模型调用明细。"""
    run_id_set = {str(rid).strip() for rid in run_ids if str(rid).strip()}
    return await load_active_spilled_unknown_model_ops(
        db,
        tenant_id=tenant_id,
        root_id=root_id,
        tracker=tracker,
        exclude_hot_op_ids=exclude_hot_op_ids,
        filter_run_ids=run_id_set,
    )


def _record_root_budget_op_unknown_audit(
    db: AsyncSession,
    *,
    root: AgentRun,
    run_id: str | None,
    op_id: str,
    calls: int,
    reserved_tokens: int,
    role: str | None = None,
    disposition: str = "stream_interrupted_unknown",
    updated_at: str | None = None,
    active: bool = True,
    transferred_from_root_id: str | None = None,
    transferred_to_root_id: str | None = None,
    actor_id: int | None = None,
) -> None:
    """在根预算 UNKNOWN 转换同事务内写入不可变冷明细审计记录（严格脱敏，不含提示词/输出/凭据）。"""
    resource_id, op_sha256 = _root_budget_op_audit_keys(root.id, op_id)
    details: dict[str, Any] = {
        "op_id": str(op_id),
        "root_run_id": root.id,
        "calls": max(0, int(calls)),
        "reserved_tokens": max(0, int(reserved_tokens)),
        "role": (str(role or "primary").strip()[:64] or "primary"),
        "disposition": (str(disposition or "stream_interrupted_unknown").strip()[:64] or "stream_interrupted_unknown"),
        "active": bool(active),
    }
    if run_id:
        details["run_id"] = str(run_id)
    if updated_at:
        details["updated_at"] = str(updated_at)
    if transferred_from_root_id:
        details["transferred_from_root_id"] = str(transferred_from_root_id)
    if transferred_to_root_id:
        details["transferred_to_root_id"] = str(transferred_to_root_id)
    db.add(
        AuditEvent(
            tenant_id=int(root.tenant_id),
            actor_id=actor_id if actor_id is not None else int(root.owner_id),
            target_id=None,
            action=ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
            subject_hash=op_sha256,
            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
            resource_id=resource_id,
            details=details,
            is_deleted=0,
            status=1,
        )
    )


def _record_root_budget_op_audit(
    db: AsyncSession,
    *,
    root: AgentRun,
    run_id: str,
    op_id: str,
    outcome: str,
    domains: Sequence[str],
    role: str | None = None,
    model_calls: int = 0,
    total_tokens: int = 0,
    written_off_calls: int = 0,
    written_off_tokens: int = 0,
    reason: str | None = None,
    actor_id: int | None = None,
) -> None:
    """在根预算变更同事务内写入脱敏精确回执（绝不落盘提示词、输出文本或凭据载荷）。"""
    resource_id, op_sha256 = _root_budget_op_audit_keys(root.id, op_id)
    details: dict[str, Any] = {
        "outcome": str(outcome),
        "root_run_id": root.id,
        "run_id": run_id,
        "domains": sorted({str(d) for d in domains if d}),
        "model_calls": max(0, int(model_calls)),
        "total_tokens": max(0, int(total_tokens)),
    }
    if role:
        details["role"] = str(role).strip()[:64]
    if written_off_calls > 0 or written_off_tokens > 0 or outcome == "written_off":
        details["written_off_calls"] = max(0, int(written_off_calls))
        details["written_off_tokens"] = max(0, int(written_off_tokens))
    if reason:
        details["reason"] = str(reason).strip()[:64]
    db.add(
        AuditEvent(
            tenant_id=int(root.tenant_id),
            actor_id=actor_id if actor_id is not None else int(root.owner_id),
            target_id=None,
            action=ROOT_BUDGET_OP_AUDIT_ACTION,
            subject_hash=op_sha256,
            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
            resource_id=resource_id,
            details=details,
            is_deleted=0,
            status=1,
        )
    )


async def _load_sqlite_root_with_text(
    db: AsyncSession,
    root_id: str,
) -> tuple[AgentRun, str | None, dict[str, Any] | None] | None:
    row = (
        await db.execute(
            select(
                AgentRun,
                cast(AgentRun.root_budget_state, Text).label("raw_budget_text"),
            ).where(AgentRun.id == root_id)
        )
    ).first()
    if row is None:
        return None
    root, prev_text = row[0], row[1]
    raw_dict = json.loads(prev_text) if isinstance(prev_text, str) and prev_text else None
    return root, prev_text, raw_dict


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
) -> tuple[bool, str | None, RootUsageBudgetTracker | None]:
    """在根运行行锁（PG FOR UPDATE / SQLite CAS）下原子检查根任务累计模型调用、UNKNOWN 背压与在途 input+output Token 预算并按 op_id 预留本次调用额度。"""
    if locked_root is None and _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            loaded = await _load_sqlite_root_with_text(db, root_id)
            if loaded is None:
                return True, None, None
            root, prev_text, raw_dict = loaded
            current_run = root if root.id == run_id else await db.get(AgentRun, run_id)
            if attempt is not None and not _run_matches_active_attempt(current_run, attempt):
                raise RunConflictError("执行器租约已失效，拒绝过期尝试预留模型预算")
            tracker = RootUsageBudgetTracker.from_dict(raw_dict)
            eff_max_pending_unknown = _resolve_effective_max_pending_unknown_model_ops(
                tracker,
                max_pending_unknown_model_ops=max_pending_unknown_model_ops,
                run_settings=run_settings,
            )
            if (
                op_id not in tracker.reserved_model_calls_by_op
                and op_id not in tracker.reserved_tokens_by_op
                and op_id not in tracker.unknown_model_ops
                and not tracker.is_model_calls_settled(op_id)
            ):
                if tracker.needs_db_dedup_fallback:
                    db_settled = await _load_settled_budget_op_domains_from_db(
                        db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                    )
                    if "mc" in db_settled:
                        return True, None, tracker
                if tracker.spilled_unknown_model_ops_count > 0:
                    cold_unk = await _load_spilled_unknown_budget_op_from_db(
                        db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                    )
                    if cold_unk is not None:
                        db_settled_unk = await _load_settled_budget_op_domains_from_db(
                            db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                        )
                        if "mc" not in db_settled_unk and "mt" not in db_settled_unk:
                            return True, None, tracker
                if tracker.unknown_model_ops_count >= eff_max_pending_unknown:
                    return False, "root_unknown_model_ops_backpressure_exceeded", tracker
                effective_max_output = (
                    current_run.agent_max_output_tokens
                    if current_run is not None and current_run.agent_max_output_tokens is not None
                    else root.agent_max_output_tokens
                )
                eff_reserve, _clamped_out, exhausted = _compute_effective_token_reservation(
                    tracker,
                    reserve_tokens=reserve_tokens,
                    agent_max_output_tokens=effective_max_output,
                    estimated_input_tokens=estimated_input_tokens,
                    requested_max_output_tokens=requested_max_output_tokens,
                )
                if exhausted:
                    return False, "root_tokens_budget_exceeded", tracker
            else:
                eff_reserve = 0
            ok, reason = tracker.reserve_model_call(
                op_id,
                calls=calls,
                reserve_tokens=eff_reserve,
                run_id=run_id,
                role=role,
                max_pending_unknown_model_ops=eff_max_pending_unknown,
            )
            if not ok:
                return False, reason, tracker
            missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
            if tracker.needs_unknown_cold_backfill:
                tracker.mark_unknown_ops_storage_tiered()
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                if missing_cold:
                    _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
                    await db.flush()
                return True, None, tracker
        raise RunConflictError("根任务模型预算并发竞争冲突，请重试")

    current_run = None
    if locked_root is not None:
        root = locked_root
        current_run = locked_root if locked_root.id == run_id else await db.get(AgentRun, run_id)
    else:
        root, current_run = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return True, None, None
    if attempt is not None and not _run_matches_active_attempt(current_run, attempt):
        raise RunConflictError("执行器租约已失效，拒绝过期尝试预留模型预算")
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    eff_max_pending_unknown = _resolve_effective_max_pending_unknown_model_ops(
        tracker,
        max_pending_unknown_model_ops=max_pending_unknown_model_ops,
        run_settings=run_settings,
    )
    if (
        op_id not in tracker.reserved_model_calls_by_op
        and op_id not in tracker.reserved_tokens_by_op
        and op_id not in tracker.unknown_model_ops
        and not tracker.is_model_calls_settled(op_id)
    ):
        if tracker.needs_db_dedup_fallback:
            db_settled = await _load_settled_budget_op_domains_from_db(
                db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
            )
            if "mc" in db_settled:
                return True, None, tracker
        if tracker.spilled_unknown_model_ops_count > 0:
            cold_unk = await _load_spilled_unknown_budget_op_from_db(
                db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
            )
            if cold_unk is not None:
                db_settled_unk = await _load_settled_budget_op_domains_from_db(
                    db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                )
                if "mc" not in db_settled_unk and "mt" not in db_settled_unk:
                    return True, None, tracker
        if tracker.unknown_model_ops_count >= eff_max_pending_unknown:
            return False, "root_unknown_model_ops_backpressure_exceeded", tracker
        effective_max_output = (
            current_run.agent_max_output_tokens
            if current_run is not None and current_run.agent_max_output_tokens is not None
            else root.agent_max_output_tokens
        )
        eff_reserve, _clamped_out, exhausted = _compute_effective_token_reservation(
            tracker,
            reserve_tokens=reserve_tokens,
            agent_max_output_tokens=effective_max_output,
            estimated_input_tokens=estimated_input_tokens,
            requested_max_output_tokens=requested_max_output_tokens,
        )
        if exhausted:
            return False, "root_tokens_budget_exceeded", tracker
    else:
        eff_reserve = 0
    ok, reason = tracker.reserve_model_call(
        op_id,
        calls=calls,
        reserve_tokens=eff_reserve,
        run_id=run_id,
        role=role,
        max_pending_unknown_model_ops=eff_max_pending_unknown,
    )
    if ok:
        if tracker.needs_unknown_cold_backfill:
            missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
            _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
            tracker.mark_unknown_ops_storage_tiered()
        root.root_budget_state = tracker.to_dict()
        await db.flush()
    return ok, reason, tracker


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
) -> RootUsageBudgetTracker | None:
    """在根运行行锁/CAS 下按 op_id 幂等汇总父/子运行与摘要压缩的模型调用次数、Token 消耗与步骤数；
    允许旧 Worker/跨 Attempt/子树转交后的迟到真实回执对当前仍在 reserved_* 或 unknown_model_ops 中的既有 op_id 精确结清一次，
    同事务写入脱敏 yp_audit_event 精确回执并在热缓存发生淘汰后回表核验以实现任意深度 100% 去重。
    """
    if locked_root is None and _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            loaded = await _load_sqlite_root_with_text(db, root_id)
            if loaded is None:
                return None
            root, prev_text, raw_dict = loaded
            current_run = (
                (root if root.id == run_id else await db.get(AgentRun, run_id))
                if attempt is not None
                else None
            )
            tracker = RootUsageBudgetTracker.from_dict(raw_dict)
            if not tracker.holds_model_op(op_id):
                await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
            if (
                not tracker.holds_model_op(op_id)
                and not tracker.is_model_calls_settled(op_id)
                and not tracker.is_model_tokens_settled(op_id)
            ):
                holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
                if holding_root is not None:
                    loaded_holding = await _load_sqlite_root_with_text(db, holding_root.id)
                    if loaded_holding is not None:
                        root, prev_text, raw_dict = loaded_holding
                        tracker = RootUsageBudgetTracker.from_dict(
                            raw_dict,
                        )
                        if not tracker.holds_model_op(op_id):
                            await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
            if attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not tracker.holds_model_op(op_id):
                return tracker
            eff_calls = max(0, int(model_calls))
            eff_tokens = max(0, int(total_tokens))
            eff_steps = max(0, int(steps))
            if not tracker.holds_model_op(op_id) and tracker.needs_db_dedup_fallback:
                need_mc = eff_calls > 0 and not tracker.is_model_calls_settled(op_id)
                need_mt = eff_tokens > 0 and not tracker.is_model_tokens_settled(op_id)
                need_st = eff_steps > 0 and not tracker.is_step_settled(op_id)
                if need_mc or need_mt or need_st:
                    db_settled = await _load_settled_budget_op_domains_from_db(
                        db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                    )
                    if "mc" in db_settled:
                        eff_calls = 0
                    if "mt" in db_settled:
                        eff_tokens = 0
                    if "st" in db_settled:
                        eff_steps = 0
            receipt = tracker._settle_model_usage_with_receipt(
                op_id,
                model_calls=eff_calls,
                total_tokens=eff_tokens,
                steps=eff_steps,
                role=role,
            )
            if not receipt["changed"]:
                return tracker
            missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
            if tracker.needs_unknown_cold_backfill:
                tracker.mark_unknown_ops_storage_tiered()
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                if missing_cold:
                    _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
                if receipt["closed_domains"]:
                    _record_root_budget_op_audit(
                        db,
                        root=root,
                        run_id=run_id,
                        op_id=op_id,
                        outcome="settled",
                        domains=receipt["closed_domains"],
                        role=receipt["role"],
                        model_calls=receipt["settled_calls_delta"],
                        total_tokens=receipt["settled_tokens_delta"],
                    )
                if missing_cold or receipt["closed_domains"]:
                    await db.flush()
                return tracker
        raise RunConflictError("根任务模型预算结算并发竞争冲突，请重试")

    current_run: AgentRun | None = None
    if locked_root is not None:
        root = locked_root
        if attempt is not None:
            current_run = locked_root if locked_root.id == run_id else await db.get(AgentRun, run_id)
    else:
        root, current_run = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if not tracker.holds_model_op(op_id):
        await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
    if (
        locked_root is None
        and not tracker.holds_model_op(op_id)
        and not tracker.is_model_calls_settled(op_id)
        and not tracker.is_model_tokens_settled(op_id)
    ):
        holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
        if holding_root is not None:
            root = holding_root
            tracker = RootUsageBudgetTracker.from_dict(
                root.root_budget_state,
            )
            if not tracker.holds_model_op(op_id):
                await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
    if attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not tracker.holds_model_op(op_id):
        return tracker
    eff_calls = max(0, int(model_calls))
    eff_tokens = max(0, int(total_tokens))
    eff_steps = max(0, int(steps))
    if not tracker.holds_model_op(op_id) and tracker.needs_db_dedup_fallback:
        need_mc = eff_calls > 0 and not tracker.is_model_calls_settled(op_id)
        need_mt = eff_tokens > 0 and not tracker.is_model_tokens_settled(op_id)
        need_st = eff_steps > 0 and not tracker.is_step_settled(op_id)
        if need_mc or need_mt or need_st:
            db_settled = await _load_settled_budget_op_domains_from_db(
                db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
            )
            if "mc" in db_settled:
                eff_calls = 0
            if "mt" in db_settled:
                eff_tokens = 0
            if "st" in db_settled:
                eff_steps = 0
    receipt = tracker._settle_model_usage_with_receipt(
        op_id,
        model_calls=eff_calls,
        total_tokens=eff_tokens,
        steps=eff_steps,
        role=role,
    )
    if not receipt["changed"]:
        return tracker
    if tracker.needs_unknown_cold_backfill:
        missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
        _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
        tracker.mark_unknown_ops_storage_tiered()
    root.root_budget_state = tracker.to_dict()
    if receipt["closed_domains"]:
        _record_root_budget_op_audit(
            db,
            root=root,
            run_id=run_id,
            op_id=op_id,
            outcome="settled",
            domains=receipt["closed_domains"],
            role=receipt["role"],
            model_calls=receipt["settled_calls_delta"],
            total_tokens=receipt["settled_tokens_delta"],
        )
    await db.flush()
    return tracker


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
) -> RootUsageBudgetTracker | None:
    """在根运行行锁/CAS 下将流已打开后中断/取消且缺最终回执的模型调用转为保守 UNKNOWN 占用（永不静默转为 settled）。"""
    if _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            loaded = await _load_sqlite_root_with_text(db, root_id)
            if loaded is None:
                return None
            root, prev_text, raw_dict = loaded
            current_run = (
                (root if root.id == run_id else await db.get(AgentRun, run_id))
                if attempt is not None
                else None
            )
            tracker = RootUsageBudgetTracker.from_dict(raw_dict)
            if not tracker.holds_model_op(op_id):
                await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
            if (
                not tracker.holds_model_op(op_id)
                and not tracker.is_model_calls_settled(op_id)
                and not tracker.is_model_tokens_settled(op_id)
            ):
                holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
                if holding_root is not None:
                    loaded_holding = await _load_sqlite_root_with_text(db, holding_root.id)
                    if loaded_holding is not None:
                        root, prev_text, raw_dict = loaded_holding
                        tracker = RootUsageBudgetTracker.from_dict(
                            raw_dict,
                        )
                        if not tracker.holds_model_op(op_id):
                            await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
            if attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not tracker.holds_model_op(op_id):
                return tracker
            if not tracker.holds_model_op(op_id) and tracker.needs_db_dedup_fallback:
                db_settled = await _load_settled_budget_op_domains_from_db(
                    db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                )
                if db_settled:
                    return tracker
            tracker.mark_model_call_unknown(
                op_id,
                calls=calls,
                estimated_tokens=estimated_tokens,
                run_id=run_id,
                role=role,
                disposition=disposition,
            )
            raw_final = tracker.unknown_model_ops.get(op_id)
            final_entry = dict(raw_final) if isinstance(raw_final, dict) else None
            missing_cold = await _collect_missing_cold_unknown_ops(
                db,
                root=root,
                tracker=tracker,
                exclude_op_ids=(op_id,),
            )
            if tracker.needs_unknown_cold_backfill:
                tracker.mark_unknown_ops_storage_tiered()
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                if missing_cold:
                    _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
                if final_entry is not None:
                    _record_root_budget_op_unknown_audit(
                        db,
                        root=root,
                        run_id=final_entry.get("run_id") or run_id,
                        op_id=op_id,
                        calls=int(final_entry.get("calls") or 0),
                        reserved_tokens=int(final_entry.get("reserved_tokens") or 0),
                        role=final_entry.get("role"),
                        disposition=str(final_entry.get("disposition") or disposition),
                        updated_at=final_entry.get("updated_at"),
                    )
                if missing_cold or final_entry is not None:
                    await db.flush()
                return tracker
        raise RunConflictError("根任务模型未知态落盘并发竞争冲突，请重试")

    root, current_run = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if not tracker.holds_model_op(op_id):
        await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
    if (
        not tracker.holds_model_op(op_id)
        and not tracker.is_model_calls_settled(op_id)
        and not tracker.is_model_tokens_settled(op_id)
    ):
        holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
        if holding_root is not None:
            root = holding_root
            tracker = RootUsageBudgetTracker.from_dict(
                root.root_budget_state,
            )
            if not tracker.holds_model_op(op_id):
                await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
    if attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not tracker.holds_model_op(op_id):
        return tracker
    if not tracker.holds_model_op(op_id) and tracker.needs_db_dedup_fallback:
        db_settled = await _load_settled_budget_op_domains_from_db(
            db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
        )
        if db_settled:
            return tracker
    tracker.mark_model_call_unknown(
        op_id,
        calls=calls,
        estimated_tokens=estimated_tokens,
        run_id=run_id,
        role=role,
        disposition=disposition,
    )
    raw_final = tracker.unknown_model_ops.get(op_id)
    final_entry = dict(raw_final) if isinstance(raw_final, dict) else None
    if tracker.needs_unknown_cold_backfill:
        missing_cold = await _collect_missing_cold_unknown_ops(
            db,
            root=root,
            tracker=tracker,
            exclude_op_ids=(op_id,),
        )
        _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
        tracker.mark_unknown_ops_storage_tiered()
    root.root_budget_state = tracker.to_dict()
    if final_entry is not None:
        _record_root_budget_op_unknown_audit(
            db,
            root=root,
            run_id=final_entry.get("run_id") or run_id,
            op_id=op_id,
            calls=int(final_entry.get("calls") or 0),
            reserved_tokens=int(final_entry.get("reserved_tokens") or 0),
            role=final_entry.get("role"),
            disposition=str(final_entry.get("disposition") or disposition),
            updated_at=final_entry.get("updated_at"),
        )
    await db.flush()
    return tracker


async def write_off_root_unknown_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    calls: int | None = None,
    tokens: int | None = None,
    reason: str = "operator_write_off",
    actor_id: int | None = None,
) -> tuple[bool, RootUsageBudgetTracker | None]:
    """在根运行行锁/CAS 保护下显式核销单笔 UNKNOWN 模型调用至 written_off_*（严禁混入 settled_*），
    并在同事务写入脱敏 yp_audit_event 精确回执。
    """
    if _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            loaded = await _load_sqlite_root_with_text(db, root_id)
            if loaded is None:
                return False, None
            root, prev_text, raw_dict = loaded
            tracker = RootUsageBudgetTracker.from_dict(raw_dict)
            if op_id not in tracker.unknown_model_ops:
                await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
            if op_id not in tracker.unknown_model_ops:
                holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
                if holding_root is not None:
                    loaded_holding = await _load_sqlite_root_with_text(db, holding_root.id)
                    if loaded_holding is not None:
                        root, prev_text, raw_dict = loaded_holding
                        tracker = RootUsageBudgetTracker.from_dict(
                            raw_dict,
                        )
                        if op_id not in tracker.unknown_model_ops:
                            await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
            receipt = tracker.write_off_unknown_model_call(
                op_id,
                calls=calls,
                tokens=tokens,
                reason=reason,
            )
            if receipt is None:
                return False, tracker
            missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
            if tracker.needs_unknown_cold_backfill:
                tracker.mark_unknown_ops_storage_tiered()
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                if missing_cold:
                    _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
                _record_root_budget_op_audit(
                    db,
                    root=root,
                    run_id=run_id,
                    op_id=op_id,
                    outcome="written_off",
                    domains=("mc", "mt"),
                    role=receipt["role"],
                    written_off_calls=receipt["written_off_calls"],
                    written_off_tokens=receipt["written_off_tokens"],
                    reason=receipt["reason"],
                    actor_id=actor_id,
                )
                await db.flush()
                return True, tracker
        raise RunConflictError("根任务未知模型调用核销并发竞争冲突，请重试")

    root, _current = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return False, None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if op_id not in tracker.unknown_model_ops:
        await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
    if op_id not in tracker.unknown_model_ops:
        holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
        if holding_root is not None:
            root = holding_root
            tracker = RootUsageBudgetTracker.from_dict(
                root.root_budget_state,
            )
            if op_id not in tracker.unknown_model_ops:
                await _try_rehydrate_spilled_unknown_op(db, root=root, tracker=tracker, op_id=op_id)
    receipt = tracker.write_off_unknown_model_call(
        op_id,
        calls=calls,
        tokens=tokens,
        reason=reason,
    )
    if receipt is None:
        return False, tracker
    if tracker.needs_unknown_cold_backfill:
        missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
        _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
        tracker.mark_unknown_ops_storage_tiered()
    root.root_budget_state = tracker.to_dict()
    _record_root_budget_op_audit(
        db,
        root=root,
        run_id=run_id,
        op_id=op_id,
        outcome="written_off",
        domains=("mc", "mt"),
        role=receipt["role"],
        written_off_calls=receipt["written_off_calls"],
        written_off_tokens=receipt["written_off_tokens"],
        reason=receipt["reason"],
        actor_id=actor_id,
    )
    await db.flush()
    return True, tracker


async def settle_root_step(
    db: AsyncSession,
    *,
    run_id: str,
    step_op_id: str,
    steps: int = 1,
    locked_root: AgentRun | None = None,
) -> RootUsageBudgetTracker | None:
    """在步骤检查点落盘事务内按 step_op_id 独立幂等结算 Agent 推理步数（与模型请求/Token 提前结算正交解耦）。"""
    if steps <= 0:
        return None
    if locked_root is not None:
        root = locked_root
    else:
        root, _current = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    tracker.settle_step(step_op_id, steps=steps)
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def release_root_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    attempt: AttemptRef | None = None,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁/CAS 下释放发包前中止（not_sent）的模型调用与 Token 预留额度，并在同事务写入脱敏 yp_audit_event 精确回执。"""
    if _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            loaded = await _load_sqlite_root_with_text(db, root_id)
            if loaded is None:
                return None
            root, prev_text, raw_dict = loaded
            current_run = (
                (root if root.id == run_id else await db.get(AgentRun, run_id))
                if attempt is not None
                else None
            )
            tracker = RootUsageBudgetTracker.from_dict(raw_dict)
            if not tracker.holds_model_op(op_id):
                holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
                if holding_root is not None:
                    loaded_holding = await _load_sqlite_root_with_text(db, holding_root.id)
                    if loaded_holding is not None:
                        root, prev_text, raw_dict = loaded_holding
                        tracker = RootUsageBudgetTracker.from_dict(
                            raw_dict,
                        )
            if attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not tracker.holds_model_op(op_id):
                return tracker
            is_unknown = op_id in tracker.unknown_model_ops
            if (
                not is_unknown
                and op_id not in tracker.reserved_model_calls_by_op
                and op_id not in tracker.reserved_tokens_by_op
                and tracker.spilled_unknown_model_ops_count > 0
            ):
                cold_unk = await _load_spilled_unknown_budget_op_from_db(
                    db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                )
                if cold_unk is not None:
                    db_settled_unk = await _load_settled_budget_op_domains_from_db(
                        db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
                    )
                    if "mc" not in db_settled_unk and "mt" not in db_settled_unk:
                        return tracker
            was_reserved = (
                op_id in tracker.reserved_model_calls_by_op or op_id in tracker.reserved_tokens_by_op
            )
            stored_role = tracker.model_op_roles.get(op_id)
            was_settled_before = tracker.is_model_calls_settled(op_id) and tracker.is_model_tokens_settled(op_id)
            tracker.release_model_call(op_id)
            closed_now = (not is_unknown) and (
                was_reserved or (not was_settled_before and tracker.is_model_calls_settled(op_id))
            )
            if not was_reserved and not closed_now:
                return tracker
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                if closed_now:
                    _record_root_budget_op_audit(
                        db,
                        root=root,
                        run_id=run_id,
                        op_id=op_id,
                        outcome="released",
                        domains=("mc", "mt"),
                        role=stored_role,
                    )
                    await db.flush()
                return tracker
        raise RunConflictError("根任务模型预留释放并发竞争冲突，请重试")

    root, current_run = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if not tracker.holds_model_op(op_id):
        holding_root = await _find_and_lock_holding_root(db, run_id=run_id, exclude_root_id=root.id, op_id=op_id)
        if holding_root is not None:
            root = holding_root
            tracker = RootUsageBudgetTracker.from_dict(
                root.root_budget_state,
            )
    if attempt is not None and not _run_matches_active_attempt(current_run, attempt) and not tracker.holds_model_op(op_id):
        return tracker
    is_unknown = op_id in tracker.unknown_model_ops
    if (
        not is_unknown
        and op_id not in tracker.reserved_model_calls_by_op
        and op_id not in tracker.reserved_tokens_by_op
        and tracker.spilled_unknown_model_ops_count > 0
    ):
        cold_unk = await _load_spilled_unknown_budget_op_from_db(
            db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
        )
        if cold_unk is not None:
            db_settled_unk = await _load_settled_budget_op_domains_from_db(
                db, tenant_id=int(root.tenant_id), root_id=root.id, op_id=op_id
            )
            if "mc" not in db_settled_unk and "mt" not in db_settled_unk:
                return tracker
    was_reserved = (
        op_id in tracker.reserved_model_calls_by_op or op_id in tracker.reserved_tokens_by_op
    )
    stored_role = tracker.model_op_roles.get(op_id)
    was_settled_before = tracker.is_model_calls_settled(op_id) and tracker.is_model_tokens_settled(op_id)
    tracker.release_model_call(op_id)
    closed_now = (not is_unknown) and (
        was_reserved or (not was_settled_before and tracker.is_model_calls_settled(op_id))
    )
    if not was_reserved and not closed_now:
        return tracker
    root.root_budget_state = tracker.to_dict()
    if closed_now:
        _record_root_budget_op_audit(
            db,
            root=root,
            run_id=run_id,
            op_id=op_id,
            outcome="released",
            domains=("mc", "mt"),
            role=stored_role,
        )
    await db.flush()
    return tracker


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
    extra_action_ids: list[str] = []
    if scan_run_ids:
        act_ids = list(
            (
                await db.scalars(
                    select(RunToolAction.id).where(RunToolAction.run_id.in_(scan_run_ids))
                )
            ).all()
        )
        for aid in act_ids:
            cleaned = str(aid).strip()
            if cleaned:
                extra_action_ids.append(cleaned)
                extra_action_ids.append(f"tool_action:{cleaned}")

    old_tracker = RootUsageBudgetTracker.from_dict(
        old_root.root_budget_state,
    )
    bundle = old_tracker.collect_run_reservations(
        scan_run_ids,
        extra_action_ids=extra_action_ids,
        ensure_subagent_run_ids=ensure_subs,
    )
    if old_tracker.spilled_unknown_model_ops_count > 0 and scan_run_ids:
        bundle["spilled_unknown_model_ops"] = await _load_spilled_unknown_ops_for_runs(
            db,
            tenant_id=int(old_root.tenant_id),
            root_id=old_root.id,
            run_ids=scan_run_ids,
            exclude_hot_op_ids=set(bundle.get("unknown_model_ops") or ()),
            tracker=old_tracker,
        )

    all_transferred_unknown: dict[str, dict[str, Any]] = {
        **(bundle.get("spilled_unknown_model_ops") or {}),
        **(bundle.get("unknown_model_ops") or {}),
    }

    if new_root is not None:
        new_tracker = RootUsageBudgetTracker.from_dict(
            new_root.root_budget_state,
        )
        ok, reason = new_tracker.can_accept_transferred_reservations(
            bundle,
            max_pending_unknown_model_ops=_resolve_effective_max_pending_unknown_model_ops(new_tracker),
        )
        if not ok:
            raise RootBudgetExceededError(
                f"目标根运行 {new_root.id} 预算不足（{reason}），拒绝转交在途任务"
            )
        old_tracker.remove_transferred_reservations(bundle)
        new_tracker.apply_transferred_reservations(bundle)
        if old_tracker.needs_unknown_cold_backfill:
            missing_old = await _collect_missing_cold_unknown_ops(db, root=old_root, tracker=old_tracker)
            _emit_cold_unknown_backfill_audits(db, root=old_root, missing_ops=missing_old)
            old_tracker.mark_unknown_ops_storage_tiered()
        if new_tracker.needs_unknown_cold_backfill:
            missing_new = await _collect_missing_cold_unknown_ops(
                db,
                root=new_root,
                tracker=new_tracker,
                exclude_op_ids=tuple(all_transferred_unknown),
            )
            _emit_cold_unknown_backfill_audits(db, root=new_root, missing_ops=missing_new)
            new_tracker.mark_unknown_ops_storage_tiered()
        old_root.root_budget_state = old_tracker.to_dict()
        new_root.root_budget_state = new_tracker.to_dict()
        for op_id, item in all_transferred_unknown.items():
            if not isinstance(item, dict):
                continue
            _record_root_budget_op_unknown_audit(
                db,
                root=old_root,
                run_id=item.get("run_id"),
                op_id=op_id,
                calls=int(item.get("calls") or 0),
                reserved_tokens=int(item.get("reserved_tokens") or 0),
                role=item.get("role"),
                disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
                updated_at=item.get("updated_at"),
                active=False,
                transferred_to_root_id=new_root.id,
            )
            _record_root_budget_op_unknown_audit(
                db,
                root=new_root,
                run_id=item.get("run_id"),
                op_id=op_id,
                calls=int(item.get("calls") or 0),
                reserved_tokens=int(item.get("reserved_tokens") or 0),
                role=item.get("role"),
                disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
                updated_at=item.get("updated_at"),
                active=True,
                transferred_from_root_id=old_root.id,
            )
        await db.flush()
        return bundle

    old_tracker.remove_transferred_reservations(bundle)
    if old_tracker.needs_unknown_cold_backfill:
        missing_old = await _collect_missing_cold_unknown_ops(db, root=old_root, tracker=old_tracker)
        _emit_cold_unknown_backfill_audits(db, root=old_root, missing_ops=missing_old)
        old_tracker.mark_unknown_ops_storage_tiered()
    old_root.root_budget_state = old_tracker.to_dict()
    for op_id, item in all_transferred_unknown.items():
        if not isinstance(item, dict):
            continue
        _record_root_budget_op_unknown_audit(
            db,
            root=old_root,
            run_id=item.get("run_id"),
            op_id=op_id,
            calls=int(item.get("calls") or 0),
            reserved_tokens=int(item.get("reserved_tokens") or 0),
            role=item.get("role"),
            disposition=str(item.get("disposition") or "stream_interrupted_unknown"),
            updated_at=item.get("updated_at"),
            active=False,
        )
    await db.flush()
    return bundle


async def migrate_legacy_root_budget_unknown_ops(
    db: AsyncSession,
    *,
    run_id: str,
) -> int:
    """将遗留扁平账本（含早期无 unknown_ops_storage 标记的 v4 账本）幂等回填至冷审计表并切入 tiered_v1。"""
    if _is_sqlite_session(db):
        for _ in range(8):
            root_id = await resolve_root_run_id(db, run_id)
            loaded = await _load_sqlite_root_with_text(db, root_id)
            if loaded is None:
                return 0
            root, prev_text, raw_dict = loaded
            tracker = RootUsageBudgetTracker.from_dict(raw_dict)
            if not tracker.needs_unknown_cold_backfill:
                return 0
            missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
            tracker.mark_unknown_ops_storage_tiered()
            if await _cas_update_sqlite_root_budget(db, root, prev_text=prev_text, new_state=tracker.to_dict()):
                if missing_cold:
                    _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
                    await db.flush()
                return len(missing_cold)
        raise RunConflictError("根任务历史账本冷明细迁移并发竞争冲突，请重试")

    root, _current = await _lock_run_and_verified_root(db, run_id=run_id)
    if root is None:
        return 0
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    if not tracker.needs_unknown_cold_backfill:
        return 0
    missing_cold = await _collect_missing_cold_unknown_ops(db, root=root, tracker=tracker)
    _emit_cold_unknown_backfill_audits(db, root=root, missing_ops=missing_cold)
    tracker.mark_unknown_ops_storage_tiered()
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return len(missing_cold)


async def inspect_root_budget_ledger_migration_status(
    db: AsyncSession,
    *,
    tenant_id: int | None = None,
) -> dict[str, Any]:
    """只读盘点存量非终态根运行账本的升级与回退安全性（阻断 v3/v4 混写与不安全回滚）。"""
    conds = [
        AgentRun.is_deleted == 0,
        AgentRun.root_budget_state.is_not(None),
        AgentRun.state.not_in(TERMINAL_STATES),
    ]
    if tenant_id is not None:
        conds.append(AgentRun.tenant_id == int(tenant_id))
    rows = (await db.execute(select(AgentRun.id, AgentRun.root_budget_state).where(*conds))).all()
    legacy_v_lt_4_ids: list[str] = []
    legacy_inline_unknown_ids: list[str] = []
    active_gap_range_ids: list[str] = []
    legacy_action_limit_unknown_ids: list[str] = []
    explicit_action_limit_count = 0
    unlimited_action_limit_count = 0
    for run_id, raw in rows:
        if not isinstance(raw, Mapping):
            continue
        ver = int(raw.get("v") or 1)
        if ver < 4:
            legacy_v_lt_4_ids.append(str(run_id))
        raw_unk = raw.get("unknown_model_ops")
        if raw.get("unknown_ops_storage") != UNKNOWN_OPS_STORAGE_TIERED_V1 and isinstance(raw_unk, Mapping) and raw_unk:
            legacy_inline_unknown_ids.append(str(run_id))
        raw_gaps = raw.get("settled_stream_gap_ranges")
        if isinstance(raw_gaps, Mapping) and raw_gaps:
            active_gap_range_ids.append(str(run_id))
        raw_max_act = raw.get("max_total_actions")
        raw_act_src = raw.get("max_total_actions_source")
        if raw_max_act is None:
            unlimited_action_limit_count += 1
        elif raw_act_src == ACTION_LIMIT_SOURCE_EXPLICIT:
            explicit_action_limit_count += 1
        else:
            legacy_action_limit_unknown_ids.append(str(run_id))
    return {
        "scanned_active_runs": len(rows),
        "legacy_v_lt_4_count": len(legacy_v_lt_4_ids),
        "legacy_v_lt_4_run_ids": legacy_v_lt_4_ids,
        "legacy_inline_unknown_count": len(legacy_inline_unknown_ids),
        "legacy_inline_unknown_run_ids": legacy_inline_unknown_ids,
        "legacy_action_limit_unknown_count": len(legacy_action_limit_unknown_ids),
        "legacy_action_limit_unknown_run_ids": legacy_action_limit_unknown_ids,
        "explicit_action_limit_count": explicit_action_limit_count,
        "unlimited_action_limit_count": unlimited_action_limit_count,
        "active_gap_range_count": len(active_gap_range_ids),
        "active_gap_range_run_ids": active_gap_range_ids,
        "concurrent_v3_v4_writers_allowed": False,
        "cutover_migration_complete": (not legacy_v_lt_4_ids and not legacy_inline_unknown_ids),
        "rollback_to_v3_safe": not active_gap_range_ids,
    }


ROOT_BUDGET_ACTION_LIMIT_RECONCILED_ACTION = "root_budget_action_limit_reconciled"


async def reconcile_legacy_action_budget_limit(
    db: AsyncSession,
    *,
    root_run_id: str,
    classification: str,
    reason: str,
    actor_id: int,
    tenant_id: int | None = None,
) -> RootUsageBudgetTracker:
    """管理员显式核对存量根任务动作配额来源（严禁清空历史用量或擅自放宽来源不明记录）。

    - `confirmed_legacy_default`：经核实确为旧默认 200 且未显式限额，解除硬上限（设为 None / unlimited）并保留全部用量；
    - `confirmed_explicit`：确认系显式配置限额，保留当前 max_total_actions 并标为 explicit；
    - `legacy_unknown`：来源不明，保留当前限额不变并标为 legacy_unknown。
    """
    if classification not in ("confirmed_legacy_default", "confirmed_explicit", "legacy_unknown"):
        raise ValueError(f"非法的动作配额来源核对分类: {classification}")
    conds = [AgentRun.id == root_run_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0]
    if tenant_id is not None:
        conds.append(AgentRun.tenant_id == int(tenant_id))
    root = await db.scalar(select(AgentRun).where(*conds).with_for_update().execution_options(populate_existing=True))
    if root is None:
        raise RunNotFoundError("根运行不存在")
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state)
    prev_limit = tracker.max_total_actions
    prev_source = tracker.max_total_actions_source
    if classification == "confirmed_legacy_default":
        if prev_source not in (ACTION_LIMIT_SOURCE_LEGACY_DEFAULT, ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN):
            raise RunConflictError("仅允许对历史默认或来源不明的旧动作配额执行解除上限")
        tracker.max_total_actions = None
        tracker.max_total_actions_source = ACTION_LIMIT_SOURCE_UNLIMITED
    elif classification == "confirmed_explicit":
        if tracker.max_total_actions is None:
            raise RunConflictError("当前运行未设动作上限，无法标记为显式限额")
        tracker.max_total_actions_source = ACTION_LIMIT_SOURCE_EXPLICIT
    else:
        if tracker.max_total_actions is None:
            raise RunConflictError("当前运行未设动作上限，无需标记为来源不明")
        tracker.max_total_actions_source = ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN
    root.root_budget_state = tracker.to_dict()
    db.add(
        AuditEvent(
            tenant_id=int(root.tenant_id),
            actor_id=int(actor_id),
            target_id=None,
            action=ROOT_BUDGET_ACTION_LIMIT_RECONCILED_ACTION,
            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
            resource_id=root.id,
            details={
                "classification": classification,
                "previous_max_total_actions": prev_limit,
                "previous_source": prev_source,
                "new_max_total_actions": tracker.max_total_actions,
                "new_source": tracker.max_total_actions_source,
                "settled_actions": int(tracker.settled_actions),
                "reason": str(reason or "").strip()[:256],
            },
            is_deleted=0,
            status=1,
        )
    )
    await db.flush()
    return tracker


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

    frames: list[dict[str, Any]] = []
    if not has_legacy:
        rows = (
            await db.execute(
                select(
                    AgentRunEvent.details,
                    AgentRunEvent.ag_ui_seq,
                    AgentRunEvent.ag_ui_chunks,
                )
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                    AgentRunEvent.ag_ui_seq > after,
                )
                .order_by(AgentRunEvent.ag_ui_seq.asc(), AgentRunEvent.sequence.asc())
                .limit(effective_limit)
            )
        ).all()
        cursor = after
        for details, ag_ui_seq, ag_ui_chunks in rows:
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
        rows = (
            await db.execute(
                select(
                    AgentRunEvent.details,
                    AgentRunEvent.ag_ui_seq,
                    AgentRunEvent.ag_ui_chunks,
                )
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                )
                .order_by(AgentRunEvent.sequence.asc())
                .offset(after)
                .limit(effective_limit)
            )
        ).all()
        cursor = after
        for details, ag_ui_seq, ag_ui_chunks in rows:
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

    rows = (
        await db.execute(
            select(
                AgentRunEvent.details,
                AgentRunEvent.ag_ui_seq,
                AgentRunEvent.ag_ui_chunks,
            )
            .where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .order_by(AgentRunEvent.sequence.asc())
        )
    ).all()
    cursor = 0
    for details, ag_ui_seq, ag_ui_chunks in rows:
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
    for sync_hook in iter_task_ledger_sync_hooks():
        await sync_hook(db, run_id, snapshot)
    return await append_running_event(
        db,
        attempt.run_id,
        attempt,
        RunEventType.TASK_LIST_UPDATED,
        tool_call_id=tool_call_id,
        tool_name="write_plan",
        details=snapshot,
    )
