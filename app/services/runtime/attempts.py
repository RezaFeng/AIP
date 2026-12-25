# -*- coding: utf-8 -*-
"""Attempt 五元组 CAS 围栏、认领/排空/失联接管、原子 DB 根预算计数、PostCommitSignals 与事件持久化。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import EllipsisType
from typing import Any
from uuid import uuid4

from ag_ui.core import EventType
from sqlalchemy import and_, case, event, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement, Select

from app.core.concurrency import RootBudgetSnapshot
from app.core.enums.run import InterruptKind, RunEventType, RunExecutionPhase, RunState, RunTriggerSource, ToolActionState, ToolFailureDisposition
from app.core.execution import TERMINAL_STATES, AttemptRef, attempt_fencing_predicates, attempt_from_run as attempt_from_run
from app.core.settings import WorkerSettings
from app.core.tenant import system_cross_tenant_scope
from app.db.session import is_postgres_session, tx_advisory_lock
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunStepSnapshot, RunToolAction, RunWorkerHeartbeat
from app.schemas.agent_session import CanonicalTaskIntent
from app.schemas.task_list import prepare_inherited_task_list, prepare_resumed_task_list, reconcile_task_list_for_terminal_state
from app.services.runtime.contracts import (
    RootBudgetExceededError,
    RunConflictError,
    RunNotFoundError,
    StepCursor,
    decode_step_cursor_payload,
    iter_run_claim_guards,
    iter_run_state_listeners,
)
from app.services.runtime.streaming.bus import bump_blackboard_scopes, notify_run_cancel, notify_run_event, notify_worker_wakeup

MAX_DRAIN_REQUEUE_COUNT, DRAIN_REQUEUE_REASON, FAILOVER_REQUEUE_REASON = 3, "worker_drain", "worker_failover"
ALLOWED_TRANSITIONS = {
    RunState.QUEUED: frozenset({RunState.RUNNING, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.RUNNING: frozenset({RunState.QUEUED, RunState.INTERRUPTED, RunState.COMPLETED, RunState.FAILED, RunState.CANCEL_REQUESTED, RunState.TIMED_OUT}),
    RunState.INTERRUPTED: frozenset({RunState.RUNNING, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.CANCEL_REQUESTED: frozenset({RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT}),
}
STANDARD_AG_UI_EVENT_TYPES = frozenset(et.value for et in EventType)


async def get_event_seq(db: AsyncSession, run_id: str) -> int:
    return int(await db.scalar(select(func.max(AgentRunEvent.sequence)).where(AgentRunEvent.run_id == run_id)) or 0)


async def get_event_seqs(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    unique = list(dict.fromkeys(run_ids))
    if not unique:
        return {}
    return {
        str(rid): int(seq or 0)
        for rid, seq in (
            await db.execute(
                select(AgentRunEvent.run_id, func.max(AgentRunEvent.sequence)).where(AgentRunEvent.run_id.in_(unique)).group_by(AgentRunEvent.run_id)
            )
        ).all()
    }


async def allocate_event_sequences(db: AsyncSession, run_id: str, count: int = 1) -> int:
    if count < 1:
        raise ValueError("事件序号分配数量必须大于零")
    await tx_advisory_lock(db, f"run_event_seq:{run_id}")
    return int(await db.scalar(select(func.coalesce(func.max(AgentRunEvent.sequence), 0)).where(AgentRunEvent.run_id == run_id)) or 0) + 1


def mint_lease_token(lease_epoch: int) -> str:
    prefix = f"{max(0, int(lease_epoch))}:"
    return f"{prefix}{uuid4().hex[: min(28, max(1, 36 - len(prefix)))]}"


def decode_step_cursor(snapshot: RunStepSnapshot) -> StepCursor:
    return decode_step_cursor_payload(
        snapshot.state_json if isinstance(snapshot.state_json, Mapping) else None,
        node_name=snapshot.node_name,
        pending_interrupt_json=snapshot.pending_interrupt_json if isinstance(snapshot.pending_interrupt_json, Mapping) else None,
    )


def attempt_where_clauses(attempt: AttemptRef) -> tuple[ColumnElement[bool], ...]:
    return attempt_fencing_predicates(AgentRun, attempt)


async def db_shanghai_now(db: AsyncSession) -> datetime:
    if is_postgres_session(db) and isinstance(ts := await db.scalar(select(func.now())), datetime) and (norm := shanghai_datetime(ts, naive=True)) is not None:
        return norm
    return shanghai_now(naive=True)


def build_orphaned_run_candidates_query(
    *, now: datetime, stale_seconds: int, limit: int, states: Sequence[str] = (RunState.RUNNING, RunState.CANCEL_REQUESTED)
) -> Select[Any]:
    stale_cutoff = now - timedelta(seconds=max(1, int(stale_seconds)))
    worker_lost = and_(
        AgentRun.worker_id.is_not(None),
        or_(RunWorkerHeartbeat.id.is_(None), RunWorkerHeartbeat.stopped_at.is_not(None), RunWorkerHeartbeat.last_seen_at <= stale_cutoff),
    )
    cancel_exp = and_(AgentRun.state == RunState.CANCEL_REQUESTED, AgentRun.cancel_deadline_at.is_not(None), AgentRun.cancel_deadline_at <= now)
    fallback_exp = and_(AgentRun.worker_id.is_(None), AgentRun.lease_expires_at.is_not(None), AgentRun.lease_expires_at <= now)
    return (
        select(AgentRun)
        .outerjoin(RunWorkerHeartbeat, RunWorkerHeartbeat.id == AgentRun.worker_id)
        .where(AgentRun.is_deleted == 0, AgentRun.state.in_(tuple(states)), or_(worker_lost, cancel_exp, fallback_exp))
        .order_by(AgentRun.heartbeat_at.asc(), AgentRun.id.asc())
        .limit(limit)
    )


def interrupt_kind_to_execution_phase(interrupt_kind: InterruptKind | str | None) -> str:
    ks = str(interrupt_kind) if interrupt_kind is not None else ""
    return (
        RunExecutionPhase.WAITING_SUBAGENTS.value
        if ks == InterruptKind.DELEGATION.value
        else (
            RunExecutionPhase.SLEEPING.value if ks in (InterruptKind.TIMER.value, InterruptKind.EXTERNAL_EVENT.value) else RunExecutionPhase.WAITING_HUMAN.value
        )
    )


@dataclass(slots=True)
class PostCommitSignals:
    notifications: dict[str, bool] = field(default_factory=dict)
    wakeup_reasons: list[str] = field(default_factory=list)
    cancel_run_ids: list[str] = field(default_factory=list)
    blackboard_scopes: list[tuple[str | None, str | None]] = field(default_factory=list)

    def __bool__(self) -> bool:
        return bool(self.notifications or self.wakeup_reasons or self.cancel_run_ids or self.blackboard_scopes)


def _signal_bag(db: AsyncSession) -> PostCommitSignals:
    if not db.info.get("_pcs_hooked"):
        db.info["_pcs_hooked"], snaps = True, {}

        @event.listens_for(db.sync_session, "after_transaction_create")
        def _on_tx_create(_s: Any, tx: Any) -> None:
            if getattr(tx, "nested", False) and isinstance(b := db.info.get("_post_commit_signals"), PostCommitSignals):
                snaps[id(tx)] = PostCommitSignals(dict(b.notifications), list(b.wakeup_reasons), list(b.cancel_run_ids), list(b.blackboard_scopes))
            elif getattr(tx, "nested", False):
                snaps[id(tx)] = None

        @event.listens_for(db.sync_session, "after_commit")
        def _on_commit(_s: Any) -> None:
            snaps.clear()

        @event.listens_for(db.sync_session, "after_soft_rollback")
        def _on_rollback(_s: Any, prev_tx: Any) -> None:
            if getattr(prev_tx, "nested", False):
                if id(prev_tx) in snaps:
                    db.info.pop("_post_commit_signals", None) if (s := snaps.pop(id(prev_tx))) is None else db.info.__setitem__("_post_commit_signals", s)
                return
            snaps.clear()
            db.info.pop("_post_commit_signals", None)

    if not isinstance(bag := db.info.get("_post_commit_signals"), PostCommitSignals):
        bag = db.info["_post_commit_signals"] = PostCommitSignals()
    return bag


def queue_run_notification(db: AsyncSession, run_id: str, *, terminal: bool = False) -> None:
    if run_id:
        bag = _signal_bag(db)
        bag.notifications[run_id] = bool(bag.notifications.get(run_id, False) or terminal)


def queue_worker_wakeup(db: AsyncSession, reason: str = "run_ready") -> None:
    if reason and reason not in (bag := _signal_bag(db)).wakeup_reasons:
        bag.wakeup_reasons.append(reason)


def queue_run_cancel_signal(db: AsyncSession, run_id: str) -> None:
    if run_id and run_id not in (bag := _signal_bag(db)).cancel_run_ids:
        bag.cancel_run_ids.append(run_id)


def queue_blackboard_revision(db: AsyncSession, *, session_id: str | None = None, project_id: str | None = None) -> None:
    if (session_id or project_id) and (pair := (session_id, project_id)) not in (bag := _signal_bag(db)).blackboard_scopes:
        bag.blackboard_scopes.append(pair)


def pop_post_commit_signals(db: AsyncSession) -> PostCommitSignals:
    return bag if isinstance(bag := db.info.pop("_post_commit_signals", None), PostCommitSignals) else PostCommitSignals()


async def _emit_signals(signals: PostCommitSignals, seqs: Mapping[str, int]) -> None:
    for rid, is_term in signals.notifications.items():
        try:
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_term)
        except Exception:
            pass
    for rid in signals.cancel_run_ids:
        try:
            await notify_run_cancel(rid)
        except Exception:
            pass
    for reason in signals.wakeup_reasons:
        try:
            await notify_worker_wakeup(reason)
        except Exception:
            pass
    for sid, pid in signals.blackboard_scopes:
        try:
            await bump_blackboard_scopes(session_id=sid, project_id=pid)
        except Exception:
            pass


async def flush_post_commit_signals(sessions: async_sessionmaker[AsyncSession], signals: PostCommitSignals) -> None:
    if not signals:
        return
    seqs: dict[str, int] = {}
    if signals.notifications:
        with system_cross_tenant_scope("flush_post_commit_signals"):
            async with sessions() as db:
                seqs = await get_event_seqs(db, list(signals.notifications))
    await _emit_signals(signals, seqs)


async def drain_run_notifications(db: AsyncSession) -> None:
    if not (signals := pop_post_commit_signals(db)):
        return
    await _emit_signals(signals, await get_event_seqs(db, list(signals.notifications)) if signals.notifications else {})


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
    if (lease_seconds is not None and lease_seconds <= 0) or (cancel_grace_seconds is not None and cancel_grace_seconds <= 0):
        raise ValueError("租约时长必须大于零")
    cur_epoch, resolved_ik = int(run.lease_epoch or 0), None
    if state == RunState.INTERRUPTED:
        resolved_ik = str(active_interrupt_kind) if (not isinstance(active_interrupt_kind, EllipsisType) and active_interrupt_kind is not None) else None
        if not checkpoint_id or resolved_ik not in InterruptKind:
            raise RunConflictError("等待中的运行必须绑定检查点和有效的中断类型")
        resolved_phase = interrupt_kind_to_execution_phase(resolved_ik)
    else:
        default_phases = {
            RunState.RUNNING: RunExecutionPhase.PREPARING,
            RunState.QUEUED: RunExecutionPhase.QUEUED,
            RunState.CANCEL_REQUESTED: RunExecutionPhase.FINISHING,
        }
        resolved_phase = (
            RunExecutionPhase(execution_phase).value if execution_phase is not None else default_phases.get(state, RunExecutionPhase.TERMINAL).value
        )
    if state == RunState.RUNNING:
        next_epoch, next_worker, next_tok = cur_epoch + 1, worker_id, lease_token or mint_lease_token(cur_epoch + 1)
        next_exp = (
            (now + timedelta(seconds=lease_seconds if lease_seconds is not None else WorkerSettings().fallback_lease_seconds)) if worker_id is None else None
        )
        next_cancel_dl = None
    elif state == RunState.CANCEL_REQUESTED:
        next_epoch, next_worker, next_tok, next_exp = cur_epoch, run.worker_id, run.lease_token, run.lease_expires_at
        next_cancel_dl = now + timedelta(seconds=cancel_grace_seconds if cancel_grace_seconds is not None else WorkerSettings().cancel_grace_seconds)
    else:
        next_epoch, next_worker, next_tok, next_exp, next_cancel_dl = cur_epoch + int(bump_lease_epoch), None, None, None, None
    values: dict[str, Any] = {
        "state": state,
        "execution_phase": resolved_phase,
        "active_interrupt_kind": resolved_ik,
        "version": run.version + 1,
        "worker_id": next_worker,
        "lease_epoch": next_epoch,
        "lease_token": next_tok,
        "lease_expires_at": next_exp,
        "cancel_deadline_at": next_cancel_dl,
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
    # 与首次认领共用版本围栏，排队期间读取前轮最终计划，重领时保留本轮修改。
    if state == RunState.RUNNING and run.state == RunState.QUEUED and run.started_at is None and run.checkpoint_id is None:
        if (plan := await _previous_task(db, run)) is not None:
            values["task_list"] = plan
    if state in TERMINAL_STATES and run.task_list is not None:
        reconciled, changed = reconcile_task_list_for_terminal_state(run.task_list, state)
        if changed:
            values["task_list"] = reconciled
    stmt = update(AgentRun).where(AgentRun.tenant_id == int(run.tenant_id), AgentRun.id == run.id, AgentRun.version == run.version, AgentRun.state == run.state)
    if attempt is not None:
        stmt = stmt.where(*attempt_where_clauses(attempt))
    elif require_lease:
        stmt = stmt.where(AgentRun.lease_epoch == cur_epoch, AgentRun.lease_token == lease_token)
    if not isinstance(expected_worker_id, EllipsisType):
        stmt = stmt.where(AgentRun.worker_id.is_(None) if expected_worker_id is None else AgentRun.worker_id == expected_worker_id)
    if expected_lease_epoch is not None:
        stmt = stmt.where(AgentRun.lease_epoch == expected_lease_epoch)
    if not isinstance(expected_checkpoint_id, EllipsisType):
        stmt = stmt.where(AgentRun.checkpoint_id.is_(None) if expected_checkpoint_id is None else AgentRun.checkpoint_id == expected_checkpoint_id)
    if require_expired_lease:
        stmt = stmt.where(AgentRun.lease_expires_at <= now)
    if require_cancel_deadline_expired:
        stmt = stmt.where(AgentRun.cancel_deadline_at <= now)
    if run.state == RunState.QUEUED and state == RunState.RUNNING:
        stmt = stmt.where(or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now))
    if run.state == RunState.QUEUED and state == RunState.TIMED_OUT:
        stmt = stmt.where(AgentRun.queue_expires_at <= now)
    if (await db.execute(stmt.values(**values).execution_options(synchronize_session=False))).rowcount != 1:
        raise RunConflictError("运行状态已被其他执行器更新")
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            tenant_id=int(run.tenant_id),
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.STATE,
            state=state,
            failure_code=failure_code,
            details=event_details,
        )
    )
    await db.flush()
    await db.refresh(run)
    if state in TERMINAL_STATES:
        unk_res = await db.execute(
            update(RunToolAction)
            .where(
                RunToolAction.tenant_id == int(run.tenant_id),
                RunToolAction.run_id == run.id,
                RunToolAction.state == ToolActionState.DISPATCHING.value,
                RunToolAction.is_deleted == 0,
            )
            .values(state=ToolActionState.UNKNOWN.value, failure_disposition=ToolFailureDisposition.UNCERTAIN.value, version=RunToolAction.version + 1)
            .execution_options(synchronize_session=False)
        )
        if unk_cnt := int(unk_res.rowcount or 0):
            await settle_root_budget_action(db, run_id=run.id, action_id=f"terminal:{run.id}", actual_units=unk_cnt, unknown=True)
        sib = await db.scalar(
            select(AgentRun.id)
            .where(AgentRun.thread_id == run.thread_id, AgentRun.id != run.id, AgentRun.state == RunState.QUEUED, AgentRun.is_deleted == 0)
            .limit(1)
        )
        if sib is None and run.parent_run_id is not None and run.session_id is not None:
            sib = await db.scalar(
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
        if sib is not None:
            queue_worker_wakeup(db, "thread_next_ready")
    if notify_listeners:
        for listener in iter_run_state_listeners():
            await listener(db, run, state, now)
    return run


async def _previous_task(db: AsyncSession, run: AgentRun) -> dict[str, Any] | None:
    if not run.session_id or run.parent_run_id or run.space_id or run.automation_id or run.trigger_source != RunTriggerSource.USER:
        return None
    resume_id = None
    if run.task_list is not None:
        if run.active_thread_id is not None:
            return None
        details = await db.scalar(select(AgentRunEvent.details).where(AgentRunEvent.run_id == run.id, AgentRunEvent.sequence == 1))
        intent = CanonicalTaskIntent.from_event_dict((details or {}).get("submitted_task_intent"))
        if intent is None or not intent.resume_task_id:
            return None
        resume_id = intent.resume_task_id
    stmt = (
        select(AgentRun.id, AgentRun.task_list, AgentRun.state)
        .where(
            AgentRun.tenant_id == run.tenant_id,
            AgentRun.owner_id == run.owner_id,
            AgentRun.session_id == run.session_id,
            AgentRun.thread_id == run.thread_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.space_id.is_(None),
            AgentRun.automation_id.is_(None),
            AgentRun.trigger_source == RunTriggerSource.USER,
            AgentRun.is_deleted == 0,
            AgentRun.started_at.is_not(None),
            AgentRun.state.in_(TERMINAL_STATES),
        )
        .order_by(AgentRun.finished_at.desc(), AgentRun.started_at.desc(), AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(1)
    )
    if resume_id:
        stmt = stmt.where(AgentRun.task_list["task_id"].as_string() == resume_id)
    previous = (await db.execute(stmt)).first()
    if resume_id:
        return prepare_resumed_task_list(previous.task_list) if previous else None
    if previous is None:
        seed = (
            await db.execute(
                select(RunStepSnapshot.run_id, RunStepSnapshot.metadata_json)
                .where(
                    RunStepSnapshot.thread_id == run.thread_id,
                    RunStepSnapshot.tenant_id == run.tenant_id,
                    RunStepSnapshot.owner_id == run.owner_id,
                    RunStepSnapshot.node_name == "seed",
                    RunStepSnapshot.is_deleted == 0,
                )
                .order_by(RunStepSnapshot.create_time.desc())
                .limit(1)
            )
        ).first()
        if seed is None:
            return None
        source_id = seed.run_id
        plan = prepare_inherited_task_list((seed.metadata_json or {}).get("task_list"))
    else:
        source_id = previous.id
        plan = prepare_inherited_task_list(previous.task_list, previous.state)
    if plan is None:
        return None
    plan.setdefault("task_id", f"task-{source_id}")
    plan["inherited_from_run_id"] = source_id
    return plan


async def claim_run(db: AsyncSession, run_id: str, *, worker_id: str | None = None, lease_seconds: int | None = None) -> AgentRun:
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    if run.active_thread_id is None and await db.scalar(select(AgentRun.id).where(AgentRun.active_thread_id == run.thread_id, AgentRun.id != run.id).limit(1)):
        raise RunConflictError("同一检查点线程已有运行中的任务")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    return await transition_run_state(db, run, RunState.RUNNING, now=await db_shanghai_now(db), worker_id=worker_id, lease_seconds=lease_seconds)


async def count_drain_requeues(db: AsyncSession, run_id: str) -> int:
    rows = (
        await db.scalars(
            select(AgentRunEvent.details).where(
                AgentRunEvent.run_id == run_id, AgentRunEvent.event_type == RunEventType.STATE, AgentRunEvent.state == RunState.QUEUED
            )
        )
    ).all()
    return sum(1 for item in rows if isinstance(item, dict) and item.get("requeue_reason") == DRAIN_REQUEUE_REASON)


async def requeue_run_for_drain(db: AsyncSession, run_id: str, attempt: AttemptRef, *, checkpoint_id: str | None) -> AgentRun | None:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    if await count_drain_requeues(db, run_id) >= MAX_DRAIN_REQUEUE_COUNT:
        return None
    now = shanghai_now(naive=True)
    updated = await transition_run_state(
        db,
        run,
        RunState.QUEUED,
        now=now,
        attempt=attempt,
        checkpoint_id=checkpoint_id,
        failure_code=None,
        queue_expires_at=(now + timedelta(seconds=max(300, int(run.max_queue_wait_seconds)))) if run.max_queue_wait_seconds else None,
        event_details={"requeue_reason": DRAIN_REQUEUE_REASON},
    )
    queue_worker_wakeup(db, "drain_requeue")
    return updated


async def verify_orphan_takeover_authority(
    db: AsyncSession, run: AgentRun, *, now: datetime, stale_seconds: int, allow_cancel_deadline_override: bool = False
) -> tuple[AgentRun, bool, bool]:
    obs_wid = run.worker_id
    hb = (
        await db.scalar(select(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == obs_wid).with_for_update().execution_options(populate_existing=True))
        if obs_wid
        else None
    )
    locked = await db.scalar(
        select(AgentRun).where(AgentRun.id == run.id, AgentRun.is_deleted == 0).with_for_update().execution_options(populate_existing=True)
    )
    if locked is None or locked.state not in (RunState.RUNNING, RunState.CANCEL_REQUESTED):
        raise RunConflictError("运行状态已变更，无需失联接管")
    if locked.worker_id != obs_wid:
        raise RunConflictError("运行执行者已变更，拒绝过期接管")
    if (
        allow_cancel_deadline_override
        and locked.state == RunState.CANCEL_REQUESTED
        and locked.cancel_deadline_at is not None
        and locked.cancel_deadline_at <= now
    ):
        return locked, False, True
    if locked.worker_id is not None:
        if hb is not None and hb.stopped_at is None and hb.last_seen_at > now - timedelta(seconds=max(1, int(stale_seconds))):
            raise RunConflictError("持有执行权的 Worker 仍处于存活状态")
        return locked, False, False
    if locked.lease_expires_at is None or locked.lease_expires_at > now:
        raise RunConflictError("运行租约尚未过期")
    return locked, True, False


async def requeue_orphaned_run_for_failover(
    db: AsyncSession,
    run: AgentRun,
    *,
    checkpoint_id: str | None = None,
    max_recovery_attempts: int | None = None,
    stale_seconds: int | None = None,
    now: datetime | None = None,
) -> AgentRun | None:
    limit_att = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    if int(run.recovery_attempt or 0) >= limit_att:
        return None
    exp_cp, exp_wid, exp_epoch, ts = (
        checkpoint_id if checkpoint_id is not None else run.checkpoint_id,
        run.worker_id,
        int(run.lease_epoch or 0),
        now or await db_shanghai_now(db),
    )
    locked, req_exp, _ = await verify_orphan_takeover_authority(
        db, run, now=ts, stale_seconds=WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    )
    if int(locked.recovery_attempt or 0) >= limit_att:
        return None
    if locked.checkpoint_id != exp_cp:
        raise RunConflictError("运行检查点指针已在接管前推进，拒绝旧指针回退覆盖")
    updated = await transition_run_state(
        db,
        locked,
        RunState.QUEUED,
        now=ts,
        checkpoint_id=exp_cp,
        expected_checkpoint_id=exp_cp,
        failure_code=None,
        require_expired_lease=req_exp,
        expected_worker_id=exp_wid,
        expected_lease_epoch=exp_epoch,
        bump_lease_epoch=True,
        increment_recovery_attempt=True,
        queue_expires_at=(ts + timedelta(seconds=max(300, int(locked.max_queue_wait_seconds)))) if locked.max_queue_wait_seconds else None,
        execution_phase=RunExecutionPhase.QUEUED,
        event_details={"requeue_reason": FAILOVER_REQUEUE_REASON, "recovery_attempt": int(locked.recovery_attempt or 0) + 1, "lease_epoch": exp_epoch + 1},
    )
    queue_worker_wakeup(db, "worker_failover_requeue")
    queue_run_notification(db, updated.id)
    return updated


async def resolve_root_run_id(db: AsyncSession, run_id: str) -> str:
    cur_id, seen = run_id, {run_id}
    for _ in range(16):
        if not (parent_id := await db.scalar(select(AgentRun.parent_run_id).where(AgentRun.id == cur_id))) or parent_id in seen:
            return cur_id
        seen.add(parent_id)
        cur_id = str(parent_id)
    return cur_id


async def _collect_subtree_run_ids(db: AsyncSession, root_id: str) -> list[str]:
    seen, frontier = [root_id], [root_id]
    seen_set = {root_id}
    for _ in range(16):
        if not frontier:
            break
        children = list((await db.scalars(select(AgentRun.id).where(AgentRun.parent_run_id.in_(frontier), AgentRun.is_deleted == 0))).all())
        next_frontier = [str(cid) for cid in children if str(cid) not in seen_set]
        seen.extend(next_frontier)
        seen_set.update(next_frontier)
        frontier = next_frontier
    return seen


async def _build_root_budget_snapshot(db: AsyncSession, row: AgentRun) -> RootBudgetSnapshot:
    subtree_ids = await _collect_subtree_run_ids(db, row.id)
    acts = (
        await db.execute(
            select(RunToolAction.id, RunToolAction.state).where(
                RunToolAction.run_id.in_(subtree_ids),
                RunToolAction.is_deleted == 0,
                RunToolAction.state.in_((ToolActionState.DISPATCHING.value, ToolActionState.UNKNOWN.value)),
            )
        )
    ).all()
    unknown_by_action = {f"tool_action:{aid}": 1 for aid, st in acts if st == ToolActionState.UNKNOWN.value}
    reserved_by_action = {f"tool_action:{aid}": 1 for aid, st in acts if st == ToolActionState.DISPATCHING.value}
    raw_reserved = int(row.root_reserved_actions or 0)
    if raw_reserved > 0 and len(subtree_ids) > 1:
        active_children = list(
            (
                await db.scalars(
                    select(AgentRun.id).where(
                        AgentRun.id.in_(subtree_ids[1:]),
                        AgentRun.is_deleted == 0,
                        AgentRun.state.not_in(TERMINAL_STATES),
                    )
                )
            ).all()
        )
        for cid in active_children:
            reserved_by_action.setdefault(f"subagent:{cid}", 1)
    effective_unknown = min(len(unknown_by_action), raw_reserved)
    effective_reserved = max(0, raw_reserved - effective_unknown)
    return RootBudgetSnapshot(
        max_total_actions=row.root_max_total_actions,
        settled_actions=int(row.root_settled_actions or 0),
        settled_subagent_spawns=int(row.root_settled_subagent_spawns or 0),
        reserved_actions=effective_reserved,
        unknown_actions=effective_unknown,
        max_model_calls=row.root_max_model_calls,
        settled_model_calls=int(row.root_settled_model_calls or 0),
        max_total_tokens=row.root_max_total_tokens,
        settled_total_tokens=int(row.root_settled_total_tokens or 0),
        settled_steps=int(row.root_settled_steps or 0),
        reserved_by_action=reserved_by_action,
        unknown_pending_by_action=unknown_by_action,
    )


async def load_root_budget_tracker(db: AsyncSession, *, run_id: str) -> RootBudgetSnapshot | None:
    row = await db.get(AgentRun, await resolve_root_run_id(db, run_id))
    return await _build_root_budget_snapshot(db, row) if row is not None else None


async def reserve_root_budget_action(
    db: AsyncSession, *, run_id: str, action_id: str, units: int = 1, max_total_actions: int | None = None, locked_root: AgentRun | None = None
) -> tuple[bool, RootBudgetSnapshot]:
    del action_id
    req, root_id = max(0, int(units)), str(locked_root.id) if locked_root is not None else await resolve_root_run_id(db, run_id)
    if req == 0:
        if (row := locked_root or await db.get(AgentRun, root_id)) is None:
            raise RunNotFoundError("根运行不存在")
        return True, await _build_root_budget_snapshot(db, row)
    cap_cond = (
        ((AgentRun.root_settled_actions + AgentRun.root_reserved_actions + req) <= int(max_total_actions))
        if max_total_actions is not None
        else or_(
            AgentRun.root_max_total_actions.is_(None), (AgentRun.root_settled_actions + AgentRun.root_reserved_actions + req) <= AgentRun.root_max_total_actions
        )
    )
    res = await db.execute(
        update(AgentRun)
        .where(AgentRun.id == root_id, cap_cond)
        .values(root_reserved_actions=AgentRun.root_reserved_actions + req, root_budget_version=AgentRun.root_budget_version + 1)
        .execution_options(synchronize_session=False)
    )
    if (row := await db.scalar(select(AgentRun).where(AgentRun.id == root_id).execution_options(populate_existing=True))) is None:
        raise RunNotFoundError("根运行不存在")
    return res.rowcount == 1, await _build_root_budget_snapshot(db, row)


def _remaining_reserved_actions(units: int) -> ColumnElement[int]:
    reserved = AgentRun.root_reserved_actions
    return case((reserved >= units, reserved - units), else_=0)


async def settle_root_budget_action(
    db: AsyncSession, *, run_id: str, action_id: str, actual_units: int = 1, unknown: bool = False
) -> RootBudgetSnapshot | None:
    root_id, n = await resolve_root_run_id(db, run_id), max(0, int(actual_units))
    if not unknown:
        vals: dict[str, Any] = {
            "root_reserved_actions": _remaining_reserved_actions(n),
            "root_settled_actions": AgentRun.root_settled_actions + n,
            "root_budget_version": AgentRun.root_budget_version + 1,
        }
        if action_id.startswith("subagent:") and n > 0:
            vals["root_settled_subagent_spawns"] = AgentRun.root_settled_subagent_spawns + n
        await db.execute(update(AgentRun).where(AgentRun.id == root_id).values(**vals).execution_options(synchronize_session=False))
    row = await db.scalar(select(AgentRun).where(AgentRun.id == root_id).execution_options(populate_existing=True))
    return await _build_root_budget_snapshot(db, row) if row is not None else None


async def release_root_budget_action(db: AsyncSession, *, run_id: str, action_id: str, locked_root: AgentRun | None = None) -> RootBudgetSnapshot | None:
    del action_id
    root_id = str(locked_root.id) if locked_root is not None else await resolve_root_run_id(db, run_id)
    await db.execute(
        update(AgentRun)
        .where(AgentRun.id == root_id)
        .values(root_reserved_actions=_remaining_reserved_actions(1), root_budget_version=AgentRun.root_budget_version + 1)
        .execution_options(synchronize_session=False)
    )
    row = await db.scalar(select(AgentRun).where(AgentRun.id == root_id).execution_options(populate_existing=True))
    return await _build_root_budget_snapshot(db, row) if row is not None else None


async def settle_root_step_budget(db: AsyncSession, *, run_id: str, model_calls: int = 0, total_tokens: int = 0) -> None:
    root_id = await resolve_root_run_id(db, run_id)
    await db.execute(
        update(AgentRun)
        .where(AgentRun.id == root_id)
        .values(
            root_settled_model_calls=AgentRun.root_settled_model_calls + max(0, int(model_calls)),
            root_settled_total_tokens=AgentRun.root_settled_total_tokens + max(0, int(total_tokens)),
            root_settled_steps=AgentRun.root_settled_steps + 1,
            root_budget_version=AgentRun.root_budget_version + 1,
        )
        .execution_options(synchronize_session=False)
    )


async def transfer_root_budget_reservations(
    db: AsyncSession, *, old_root_id: str | None, new_root_id: str | None, transferred_run_ids: Sequence[str], ensure_subagent_run_ids: Sequence[str] = ()
) -> None:
    scan_ids = list(dict.fromkeys([*transferred_run_ids, *ensure_subagent_run_ids]))
    ensure_ids = list(dict.fromkeys(ensure_subagent_run_ids))
    if not old_root_id or old_root_id == new_root_id or not scan_ids:
        return
    # 按 ID 字典序加锁，避免反向并发转交死锁
    lock_ids = sorted({old_root_id, *([new_root_id] if new_root_id else [])})
    locked = {r.id: r for r in (await db.scalars(select(AgentRun).where(AgentRun.id.in_(lock_ids)).order_by(AgentRun.id.asc()).with_for_update())).all()}
    if (old_root := locked.get(old_root_id)) is None:
        return
    new_root = locked.get(new_root_id) if new_root_id else None
    inflight_acts = int(
        await db.scalar(
            select(func.count(RunToolAction.id)).where(
                RunToolAction.run_id.in_(scan_ids),
                RunToolAction.is_deleted == 0,
                RunToolAction.state.in_((ToolActionState.DISPATCHING.value, ToolActionState.UNKNOWN.value)),
            )
        )
        or 0
    )
    move_units = min(inflight_acts + len(ensure_ids), int(old_root.root_reserved_actions or 0))
    if move_units <= 0:
        return
    if new_root is not None:
        if new_root.root_max_total_actions is not None and (
            int(new_root.root_settled_actions or 0) + int(new_root.root_reserved_actions or 0) + move_units
        ) > int(new_root.root_max_total_actions):
            raise RootBudgetExceededError("目标根任务动作配额不足，拒绝接收转交子任务预留")
        new_root.root_reserved_actions = int(new_root.root_reserved_actions or 0) + move_units
        new_root.root_budget_version = int(new_root.root_budget_version or 0) + 1
    old_root.root_reserved_actions = max(0, int(old_root.root_reserved_actions or 0) - move_units)
    old_root.root_budget_version = int(old_root.root_budget_version or 0) + 1
    await db.flush()


@dataclass(frozen=True, slots=True)
class RunningEventDraft:
    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None
    ag_ui_seq: int | None = None


async def max_ag_ui_seq(db: AsyncSession, run_id: str) -> int:
    return int(
        await db.scalar(
            select(func.max(AgentRunEvent.ag_ui_seq)).where(AgentRunEvent.run_id == run_id, AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES))
        )
        or 0
    )


async def max_ag_ui_seqs_batch(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    unique = list(dict.fromkeys(run_ids))
    if not unique:
        return {}
    return {
        str(rid): int(s or 0)
        for rid, s in (
            await db.execute(
                select(AgentRunEvent.run_id, func.max(AgentRunEvent.ag_ui_seq))
                .where(AgentRunEvent.run_id.in_(unique), AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES))
                .group_by(AgentRunEvent.run_id)
            )
        ).all()
    }


async def replay_ag_ui_frames(db: AsyncSession, run_id: str, *, after: int = 0, limit: int = 200, through: int | None = None) -> list[dict[str, Any]]:
    if after < 0 or not 1 <= limit <= 500 or (through is not None and through < 0):
        raise ValueError("无效的 AG-UI 事件游标或数量")
    if through is not None and through <= after:
        return []
    conds = [AgentRunEvent.run_id == run_id, AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES), AgentRunEvent.ag_ui_seq > after]
    if through is not None:
        conds.append(AgentRunEvent.ag_ui_seq <= through)
    rows = (
        await db.execute(
            select(AgentRunEvent.details, AgentRunEvent.ag_ui_seq)
            .where(*conds)
            .order_by(AgentRunEvent.ag_ui_seq.asc(), AgentRunEvent.sequence.asc())
            .limit(limit)
        )
    ).all()
    return [{"sequence": int(seq), "event": dict(det)} for det, seq in rows if seq is not None and isinstance(det, Mapping)]


async def load_ag_ui_frames_by_runs(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, list[dict[str, Any]]]:
    unique = list(dict.fromkeys(run_ids))
    if not unique:
        return {}
    out: dict[str, list[dict[str, Any]]] = {rid: [] for rid in unique}
    for rid, det, seq in (
        await db.execute(
            select(AgentRunEvent.run_id, AgentRunEvent.details, AgentRunEvent.ag_ui_seq)
            .where(AgentRunEvent.run_id.in_(unique), AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES), AgentRunEvent.ag_ui_seq.is_not(None))
            .order_by(AgentRunEvent.run_id, AgentRunEvent.ag_ui_seq, AgentRunEvent.sequence)
        )
    ).all():
        if seq is not None and isinstance(det, Mapping):
            out[rid].append({"sequence": int(seq), "event": dict(det)})
    return out


async def replay_published_artifact_events(db: AsyncSession, run_id: str, *, after: int = 0) -> list[AgentRunEvent]:
    return list(
        (
            await db.scalars(
                select(AgentRunEvent)
                .where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence > after, AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED)
                .order_by(AgentRunEvent.sequence)
            )
        ).all()
    )


async def append_running_events(
    db: AsyncSession, run_id: str, attempt: AttemptRef, items: Sequence[RunningEventDraft], *, allow_cancel_requested: bool = False
) -> list[AgentRunEvent]:
    if not items:
        return []
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if allow_cancel_requested else (RunState.RUNNING,)
    if (
        await db.execute(
            update(AgentRun)
            .where(*attempt_where_clauses(attempt), AgentRun.state.in_(states))
            .values(heartbeat_at=AgentRun.heartbeat_at)
            .execution_options(synchronize_session=False)
        )
    ).rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    start_seq = await allocate_event_sequences(db, attempt.run_id, len(items))
    events = [
        AgentRunEvent(
            tenant_id=int(attempt.tenant_id),
            run_id=attempt.run_id,
            sequence=start_seq + i,
            protocol_version=1,
            event_type=it.event_type,
            state=RunState.RUNNING,
            content=it.content,
            details=it.details,
            tool_call_id=it.tool_call_id,
            tool_name=it.tool_name,
            failure_code=it.failure_code,
            ag_ui_seq=it.ag_ui_seq,
        )
        for i, it in enumerate(items)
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
    return (
        await append_running_events(
            db,
            run_id,
            attempt,
            [RunningEventDraft(event_type, content, tool_call_id, tool_name, failure_code, details)],
            allow_cancel_requested=allow_cancel_requested,
        )
    )[0]


def build_ag_ui_draft(event: Mapping[str, Any], *, ag_ui_seq: int | None = None) -> RunningEventDraft:
    ev = dict(event)
    ev_type = str(ev.get("type") or "")
    cid, name, code = ev.get("toolCallId"), ev.get("toolCallName"), ev.get("code")
    # TOOL_CALL_ARGS 的增量仅存于 details 供 AG-UI 回放，避免在 content 列双写冗余大文本
    content = ev.get("delta") if ev_type != EventType.TOOL_CALL_ARGS.value and isinstance(ev.get("delta"), str) else None
    return RunningEventDraft(
        ev_type,
        content,
        cid[:36] if isinstance(cid, str) and cid else None,
        name[:128] if isinstance(name, str) and name else None,
        code[:32] if isinstance(code, str) and code else None,
        ev,
        ag_ui_seq,
    )


async def append_system_ag_ui_events(db: AsyncSession, run: AgentRun, events: Sequence[Mapping[str, Any]]) -> list[AgentRunEvent]:
    if not events:
        return []
    start_seq, base_ag = await allocate_event_sequences(db, run.id, len(events)), await max_ag_ui_seq(db, run.id)
    rows = [
        AgentRunEvent(
            tenant_id=int(run.tenant_id),
            run_id=run.id,
            sequence=start_seq + i,
            protocol_version=1,
            event_type=d.event_type,
            state=run.state,
            content=d.content,
            details=d.details,
            tool_call_id=d.tool_call_id,
            tool_name=d.tool_name,
            failure_code=d.failure_code or run.failure_code,
            ag_ui_seq=d.ag_ui_seq,
        )
        for i, ev in enumerate(events)
        for d in (build_ag_ui_draft(ev, ag_ui_seq=base_ag + i + 1),)
    ]
    db.add_all(rows)
    await db.flush()
    return rows


async def persist_run_task_list(db: AsyncSession, run_id: str, attempt: AttemptRef, snapshot: dict, *, tool_call_id: str | None = None) -> AgentRunEvent:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if (
        await db.execute(
            update(AgentRun)
            .where(*attempt_where_clauses(attempt), AgentRun.state == RunState.RUNNING, AgentRun.is_deleted == 0)
            .values(task_list=snapshot)
            .execution_options(synchronize_session=False)
        )
    ).rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    return await append_running_event(
        db, attempt.run_id, attempt, RunEventType.TASK_LIST_UPDATED, tool_call_id=tool_call_id, tool_name="write_plan", details=snapshot
    )
