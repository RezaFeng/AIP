"""原子批量认领队列（单 SQL 优先级扫描 + SKIP LOCKED + 并发上限）与批量取消观察器。"""

import asyncio
from collections.abc import Callable, Collection
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from loguru import logger
from sqlalchemy import and_, func, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from sqlalchemy.sql import ColumnElement

from app.core.concurrency import (
    SUBAGENT_SLOT_ACTIVE_STATES as SUBAGENT_SLOT_ACTIVE_STATES,
    QoSLane,
    qos_lane_for_run,
    sort_capacity_lock_keys,
    subagent_capacity_lock_key,
    subagent_slot_scope_key,
)
from app.core.enums.run import InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.settings import WorkerSettings
from app.core.tenant import system_cross_tenant_scope
from app.db.session import is_postgres_session, tx_advisory_lock
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.runtime.attempts import TERMINAL_STATES, claim_run
from app.services.runtime.contracts import iter_run_dispatch_filters
from app.services.runtime.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    flush_post_commit_signals,
    pop_post_commit_signals,
    resume_interrupted_run,
    thread_queue_dispatch_filter,
)

_BG = (RunTriggerSource.AMBIENT.value, "background", "memory", "memory_distill", "memory_extract")
_LOW = (*_BG, RunTriggerSource.DELEGATION.value, RunTriggerSource.REACTIVE_WAKEUP.value)


@dataclass(frozen=True, slots=True)
class FairSchedulingPolicy:
    max_in_flight_per_tenant: int | None = None
    max_in_flight_per_owner: int | None = None
    aging_step_seconds: float = 180.0
    scan_multiplier: int = 4
    min_scan_window: int = 32
    max_scan_window: int = 256

    def resolve_scan_limit(self, target_limit: int) -> int:
        return min(max(int(target_limit) * self.scan_multiplier, self.min_scan_window), self.max_scan_window)


@dataclass(frozen=True, slots=True)
class _Candidate:
    row: object
    run_id: str
    tid: int
    oid: int
    state: str
    ckey: str
    effective_tier: int
    eligible_since: datetime
    create_time: datetime


def _priority_tier(row: object) -> int:
    """优先级层：handoff (0) > P0_INTERACTIVE (1) > P1_SYNC_SUBAGENT (2) > P2_BACKGROUND (3)。"""
    if getattr(row, "handoff_from_run_id", None) is not None:
        return 0
    if str(getattr(row, "trigger_source", "") or "").strip().lower() == RunTriggerSource.HANDOFF.value:
        return 0
    lane = qos_lane_for_run(row)
    if lane == QoSLane.P0_INTERACTIVE:
        return 1
    if lane == QoSLane.P1_SYNC_SUBAGENT:
        return 2
    return 3


def _high_priority_predicate() -> ColumnElement[bool]:
    """与 _priority_tier <= 1（handoff / P0_INTERACTIVE）保持 SSOT 对齐的 SQL 过滤谓词。"""
    return or_(
        AgentRun.handoff_from_run_id.is_not(None),
        AgentRun.trigger_source == RunTriggerSource.HANDOFF.value,
        and_(
            AgentRun.automation_id.is_(None),
            AgentRun.execution_mode != RunExecutionMode.BACKGROUND.value,
            AgentRun.trigger_source.not_in(_LOW),
            or_(
                AgentRun.parent_run_id.is_(None),
                AgentRun.trigger_source == RunTriggerSource.USER_DIRECT.value,
            ),
        ),
    )


def _score_candidate(row: object, *, now: datetime, policy: FairSchedulingPolicy) -> _Candidate:
    state = str(getattr(row, "state", ""))
    raw_create = shanghai_datetime(getattr(row, "create_time", None), naive=True) or now
    raw_update = shanghai_datetime(getattr(row, "update_time", None), naive=True)
    eligible = (raw_update or raw_create) if state == RunState.INTERRUPTED else raw_create
    wait_seconds = max(0.0, (now - eligible).total_seconds())
    promotions = int(wait_seconds // policy.aging_step_seconds) if policy.aging_step_seconds > 0 else 0
    effective_tier = max(0, _priority_tier(row) - promotions)
    parent_id = getattr(row, "parent_run_id", None)
    ckey = subagent_slot_scope_key(getattr(row, "session_id", None), getattr(row, "space_id", None), parent_id) if parent_id is not None else ""
    return _Candidate(
        row=row,
        run_id=str(getattr(row, "id")),
        tid=int(getattr(row, "tenant_id", None) or 1),
        oid=int(getattr(row, "owner_id", None) or 0),
        state=state,
        ckey=ckey,
        effective_tier=effective_tier,
        eligible_since=eligible,
        create_time=raw_create,
    )


def _pick_next_fair_candidate(
    remaining: list[_Candidate],
    *,
    by_t: dict[int, int],
    by_o: dict[tuple[int, int], int],
    by_c: dict[str, int],
    t_cap: int | None,
    o_cap: int | None,
    max_parallel: int | None,
) -> _Candidate | None:
    """按老化有效优先级层 -> tenant 负载 -> owner 负载 -> container 负载 -> FIFO 选择下一条候选。"""
    eligible = [
        c
        for c in remaining
        if (t_cap is None or by_t.get(c.tid, 0) < t_cap)
        and (o_cap is None or by_o.get((c.tid, c.oid), 0) < o_cap)
        and not (max_parallel is not None and c.ckey and c.state == RunState.QUEUED and by_c.get(c.ckey, 0) >= max_parallel)
    ]
    if not eligible:
        return None
    best_tier = min(c.effective_tier for c in eligible)
    tier_cands = [c for c in eligible if c.effective_tier == best_tier]
    min_by_t: dict[int, tuple[datetime, datetime, str]] = {}
    min_by_o: dict[tuple[int, int], tuple[datetime, datetime, str]] = {}
    for c in tier_cands:
        stamp = (c.eligible_since, c.create_time, c.run_id)
        if c.tid not in min_by_t or stamp < min_by_t[c.tid]:
            min_by_t[c.tid] = stamp
        okey = (c.tid, c.oid)
        if okey not in min_by_o or stamp < min_by_o[okey]:
            min_by_o[okey] = stamp
    return min(
        tier_cands,
        key=lambda c: (
            by_t.get(c.tid, 0),
            min_by_t[c.tid],
            by_o.get((c.tid, c.oid), 0),
            min_by_o[(c.tid, c.oid)],
            by_c.get(c.ckey, 0) if c.ckey else 0,
            c.eligible_since,
            c.create_time,
            c.run_id,
        ),
    )


@dataclass(frozen=True, slots=True)
class ClaimedRun:
    run: AgentRun
    resumed: bool


class RunQueue(Protocol):
    async def claim_batch(
        self, limit: int, *, include_approved: bool, exclude_ids: Collection[str] = (), worker_id: str | None = None, lease_seconds: int | None = None
    ) -> list[ClaimedRun]: ...


class DatabaseRunQueue:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        max_parallel_subagents: int | None = None,
        policy: FairSchedulingPolicy | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._sessions, self._max_parallel, self._policy = sessions, max_parallel_subagents, policy or FairSchedulingPolicy()
        self._clock: Callable[[], datetime] = clock or (lambda: shanghai_now(naive=True))

    policy = property(lambda self: self._policy)

    async def claim_batch(
        self, limit: int, *, include_approved: bool, exclude_ids: Collection[str] = (), worker_id: str | None = None, lease_seconds: int | None = None
    ) -> list[ClaimedRun]:
        if limit <= 0:
            return []
        now = shanghai_datetime(self._clock(), naive=True) or shanghai_now(naive=True)
        blocked = (thread_queue_dispatch_filter(), *(f() for f in iter_run_dispatch_filters()))
        scan_limit = self._policy.resolve_scan_limit(limit)
        eff_lease = lease_seconds if lease_seconds is not None else (WorkerSettings().fallback_lease_seconds if worker_id is None else None)
        claimed: list[ClaimedRun] = []
        with system_cross_tenant_scope("worker_claim_batch"):
            async with self._sessions.begin() as db:
                is_pg = is_postgres_session(db)
                cand_cols = (
                    AgentRun.id,
                    AgentRun.tenant_id,
                    AgentRun.owner_id,
                    AgentRun.state,
                    AgentRun.session_id,
                    AgentRun.space_id,
                    AgentRun.parent_run_id,
                    AgentRun.create_time,
                    AgentRun.update_time,
                    AgentRun.handoff_from_run_id,
                    AgentRun.execution_mode,
                    AgentRun.trigger_source,
                    AgentRun.automation_id,
                )

                def _build_scan(state_predicate: ColumnElement[bool]) -> Any:
                    stmt = select(*cand_cols).where(state_predicate, AgentRun.is_deleted == 0, *(~p for p in blocked))
                    if exclude_ids:
                        stmt = stmt.where(AgentRun.id.not_in(exclude_ids))
                    stmt = stmt.order_by(AgentRun.create_time.asc(), AgentRun.id.asc()).limit(scan_limit)
                    return stmt.with_for_update(skip_locked=True) if is_pg else stmt

                queued_pred = and_(AgentRun.state == RunState.QUEUED, or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now))
                base_rows = list((await db.execute(_build_scan(queued_pred))).all())
                seen_ids = {str(r.id) for r in base_rows}
                cands = list(base_rows)

                # 首轮扫描满额时补扫高优（handoff/P0）队列，防止单租户后台洪峰遮蔽其他租户与交互任务；
                # 所有扫描均以 state 为等值前导列并按 (create_time, id) 升序，确保命中 ix_loom_agent_run_state_created_id。
                if len(base_rows) >= scan_limit:
                    for row in (await db.execute(_build_scan(and_(queued_pred, _high_priority_predicate())))).all():
                        rid = str(row.id)
                        if rid not in seen_ids:
                            seen_ids.add(rid)
                            cands.append(row)
                    seen_tids = {int(r.tenant_id or 1) for r in cands}
                    if seen_tids:
                        for row in (await db.execute(_build_scan(and_(queued_pred, AgentRun.tenant_id.not_in(seen_tids))))).all():
                            rid = str(row.id)
                            if rid not in seen_ids:
                                seen_ids.add(rid)
                                cands.append(row)

                    # 同租户的长批次也可能填满首屏，让较晚入队的用户参与本次公平选择。
                    owners = {(r.tenant_id, r.owner_id) for r in cands}
                    for row in (await db.execute(_build_scan(and_(queued_pred, tuple_(AgentRun.tenant_id, AgentRun.owner_id).not_in(owners))))).all():
                        cands.append(row)
                        seen_ids.add(str(row.id))

                if include_approved:
                    ok_int = (
                        select(RunInterrupt.id)
                        .where(
                            RunInterrupt.run_id == AgentRun.id,
                            RunInterrupt.checkpoint_id == AgentRun.checkpoint_id,
                            RunInterrupt.state == InterruptState.RESOLVED,
                        )
                        .exists()
                    )
                    for row in (await db.execute(_build_scan(and_(AgentRun.state == RunState.INTERRUPTED, ok_int)))).all():
                        rid = str(row.id)
                        if rid not in seen_ids:
                            seen_ids.add(rid)
                            cands.append(row)

                if not cands:
                    return []
                ckeys = [subagent_slot_scope_key(r.session_id, r.space_id, r.parent_run_id) for r in cands if r.parent_run_id is not None]
                # 跨 Worker 对显式上限的检查和领取共享同一事务锁。无管理上限时依赖行锁与 SKIP LOCKED。
                if is_pg and (self._policy.max_in_flight_per_tenant is not None or self._policy.max_in_flight_per_owner is not None):
                    for tenant_id in sorted({r.tenant_id for r in cands}):
                        await tx_advisory_lock(db, f"worker_admission:tenant:{tenant_id}")
                if self._max_parallel is not None and ckeys and is_pg:
                    for lk in sort_capacity_lock_keys([subagent_capacity_lock_key(k) for k in ckeys]):
                        await tx_advisory_lock(db, lk.advisory_name)
                cnt_stmt = (
                    select(
                        AgentRun.tenant_id,
                        AgentRun.owner_id,
                        AgentRun.session_id,
                        AgentRun.space_id,
                        AgentRun.parent_run_id,
                        AgentRun.state,
                        func.count(AgentRun.id),
                    )
                    .where(AgentRun.is_deleted == 0, AgentRun.state.in_(SUBAGENT_SLOT_ACTIVE_STATES))
                    .group_by(AgentRun.tenant_id, AgentRun.owner_id, AgentRun.session_id, AgentRun.space_id, AgentRun.parent_run_id, AgentRun.state)
                )
                by_t: dict[int, int] = {}
                by_o: dict[tuple[int, int], int] = {}
                by_c: dict[str, int] = {}
                for tid, oid, sid, spid, pid, st, cnt in (await db.execute(cnt_stmt)).all():
                    n, t, o = int(cnt or 0), int(tid or 1), int(oid or 0)
                    if st == RunState.RUNNING:
                        by_t[t], by_o[(t, o)] = by_t.get(t, 0) + n, by_o.get((t, o), 0) + n
                    if pid is not None:
                        ck = subagent_slot_scope_key(sid, spid, pid)
                        by_c[ck] = by_c.get(ck, 0) + n
                t_cap, o_cap = self._policy.max_in_flight_per_tenant, self._policy.max_in_flight_per_owner
                remaining = [_score_candidate(r, now=now, policy=self._policy) for r in cands]
                while len(claimed) < limit and remaining:
                    chosen = _pick_next_fair_candidate(
                        remaining,
                        by_t=by_t,
                        by_o=by_o,
                        by_c=by_c,
                        t_cap=t_cap,
                        o_cap=o_cap,
                        max_parallel=self._max_parallel,
                    )
                    if chosen is None:
                        break
                    remaining.remove(chosen)
                    is_res = chosen.state == RunState.INTERRUPTED
                    try:
                        async with db.begin_nested():
                            run = await (resume_interrupted_run if is_res else claim_run)(db, chosen.run_id, worker_id=worker_id, lease_seconds=eff_lease)
                    except (RunConflictError, RunNotFoundError, IntegrityError):
                        continue
                    claimed.append(ClaimedRun(run=run, resumed=is_res))
                    by_t[chosen.tid] = by_t.get(chosen.tid, 0) + 1
                    by_o[(chosen.tid, chosen.oid)] = by_o.get((chosen.tid, chosen.oid), 0) + 1
                    if chosen.ckey and chosen.state == RunState.QUEUED:
                        by_c[chosen.ckey] = by_c.get(chosen.ckey, 0) + 1
                signals = pop_post_commit_signals(db)
            if signals:
                await flush_post_commit_signals(self._sessions, signals)
        return claimed


async def claim_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    include_approved: bool,
    exclude_ids: Collection[str] = (),
    max_parallel_subagents: int | None = None,
    policy: FairSchedulingPolicy | None = None,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
) -> ClaimedRun | None:
    b = await DatabaseRunQueue(sessions, max_parallel_subagents=max_parallel_subagents, policy=policy).claim_batch(
        1, include_approved=include_approved, exclude_ids=exclude_ids, worker_id=worker_id, lease_seconds=lease_seconds
    )
    return b[0] if b else None


@dataclass(slots=True)
class TrackedRun:
    run_id: str
    lease_token: str
    task: asyncio.Task
    lease_epoch: int = 0
    cancel_signaled: bool = False


class BatchLeaseManager:
    def __init__(self, sessions: async_sessionmaker[AsyncSession], *, cancel_poll_seconds: float | None = None) -> None:
        poll = WorkerSettings().cancel_poll_seconds if cancel_poll_seconds is None else float(cancel_poll_seconds)
        if poll <= 0:
            raise ValueError("无效的只读取消轮询周期")
        self._sessions, self._poll, self._tracked, self._stop, self._closed, self._loop_task = sessions, poll, {}, asyncio.Event(), False, None

    is_closed = property(lambda self: self._closed)
    active_count = property(lambda self: len(self._tracked))

    def register(self, *, run_id: str, lease_token: str, task: asyncio.Task, lease_epoch: int = 0, **_: object) -> None:
        if not self._closed:
            self._tracked[run_id] = TrackedRun(run_id, lease_token, task, lease_epoch)

    def unregister(self, run_id: str) -> None:
        self._tracked.pop(run_id, None)

    def cancel_run(self, run_id: str) -> bool:
        if self._closed or (e := self._tracked.get(run_id)) is None or e.task.done() or e.cancel_signaled:
            return False
        e.cancel_signaled, _ = True, e.task.cancel()
        return True

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._closed = False
            self._stop.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name="worker-batch-lease-manager")

    async def stop(self) -> None:
        self._closed = True
        self._stop.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None
        self._tracked.clear()

    async def _run_loop(self) -> None:
        while not self._stop.is_set() and not self._closed:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self._poll)
            if not self._stop.is_set() and not self._closed:
                await self.tick()

    async def tick(self) -> tuple[set[str], set[str]]:
        snap = [e for e in self._tracked.values() if not e.task.done()]
        if self._closed or not snap:
            return set(), set()
        try:
            with system_cross_tenant_scope("worker_batch_lease"):
                async with self._sessions() as db:
                    rows = (
                        await db.execute(
                            select(AgentRun.id, AgentRun.state, AgentRun.lease_token, AgentRun.lease_epoch).where(AgentRun.id.in_([e.run_id for e in snap]))
                        )
                    ).all()
        except Exception as exc:
            logger.error("只读取消状态轮询失败 error_type={} active={}", type(exc).__name__, len(snap))
            return {e.run_id for e in snap}, set()
        by_id = {str(rid): (str(st), tok, int(ep or 0)) for rid, st, tok, ep in rows}
        alive, cancelled = set(), set()
        for e in snap:
            row = by_id.get(e.run_id)
            if row is None or row[0] in TERMINAL_STATES or row[0] == RunState.CANCEL_REQUESTED or row[1] != e.lease_token or (0 < e.lease_epoch != row[2]):
                self.cancel_run(e.run_id)
                cancelled.add(e.run_id)
            else:
                alive.add(e.run_id)
        return alive, cancelled


async def make_single_run_cancel_watcher(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    task: asyncio.Task,
    *,
    poll_seconds: float | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    poll = WorkerSettings().cancel_poll_seconds if poll_seconds is None else float(poll_seconds)
    if poll <= 0:
        raise ValueError("无效的只读取消轮询周期")
    with system_cross_tenant_scope("worker_batch_lease"):
        async with sessions() as db:
            row = (await db.execute(select(AgentRun.state, AgentRun.lease_token, AgentRun.lease_epoch).where(AgentRun.id == run_id))).first()
            if row is None or row[0] != RunState.RUNNING or row[1] != lease_token:
                if not task.done():
                    task.cancel()
                return
            epoch = int(row[2] or 0)
    mgr = BatchLeaseManager(sessions, cancel_poll_seconds=poll)
    mgr.register(run_id=run_id, lease_token=lease_token, task=task, lease_epoch=epoch)
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        with suppress(TimeoutError):
            await (asyncio.wait_for(stop_event.wait(), timeout=poll) if stop_event is not None else asyncio.sleep(poll))
        if task.done() or (stop_event is not None and stop_event.is_set()) or run_id in (await mgr.tick())[1]:
            return
