"""原子批量认领队列、优先级老化防饥饿调度与批量租约取消观察器。"""

import asyncio
from collections.abc import Callable, Collection, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from loguru import logger
from sqlalchemy import and_, func, or_, select, text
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
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.runtime.attempts import TERMINAL_STATES, claim_run
from app.services.runtime.contracts import iter_run_dispatch_filters
from app.services.runtime.lifecycle import (
    PostCommitSignals,
    RunConflictError,
    RunNotFoundError,
    flush_post_commit_signals,
    pop_post_commit_signals,
    resume_interrupted_run,
    thread_queue_dispatch_filter,
)

_MAX_TRACKED_TENANT_METRICS = 256
_BG_TRIGGERS = (RunTriggerSource.AMBIENT.value, "background", "memory", "memory_distill", "memory_extract")
_LOWER_TRIGGERS = (*_BG_TRIGGERS, RunTriggerSource.DELEGATION.value, RunTriggerSource.REACTIVE_WAKEUP.value)
subagent_slot_container_key = subagent_slot_scope_key


@dataclass(frozen=True, slots=True)
class FairSchedulingPolicy:
    """运行队列老化防饥饿、扫描窗口与可选在途并发上限策略。"""

    aging_step_seconds: float = 180.0
    background_min_share_interval: int = 8
    max_in_flight_per_tenant: int | None = None
    max_in_flight_per_owner: int | None = None
    max_tenant_backlog_probes: int = 4
    scan_multiplier: int = 4
    min_scan_window: int = 32
    max_scan_window: int = 256

    def __post_init__(self) -> None:
        if self.aging_step_seconds <= 0:
            raise ValueError("aging_step_seconds 必须为正数")
        if self.background_min_share_interval < 2:
            raise ValueError("background_min_share_interval 必须不小于 2")
        if self.max_in_flight_per_tenant is not None and self.max_in_flight_per_tenant < 1:
            raise ValueError("max_in_flight_per_tenant 必须为正整数或 None")
        if self.max_in_flight_per_owner is not None and self.max_in_flight_per_owner < 1:
            raise ValueError("max_in_flight_per_owner 必须为正整数或 None")
        if self.max_tenant_backlog_probes < 1:
            raise ValueError("max_tenant_backlog_probes 必须不小于 1")
        if self.scan_multiplier < 1 or self.min_scan_window < 1 or self.max_scan_window < self.min_scan_window:
            raise ValueError("scan_multiplier/min_scan_window/max_scan_window 范围无效")

    def resolve_scan_limit(self, target_limit: int) -> int:
        return min(max(int(target_limit) * self.scan_multiplier, self.min_scan_window), self.max_scan_window)


@dataclass(frozen=True, slots=True)
class ClaimedRun:
    run: AgentRun
    resumed: bool


@dataclass(frozen=True, slots=True)
class RunningLoadSnapshot:
    by_tenant: dict[int, int] = field(default_factory=dict)
    by_owner: dict[tuple[int, int], int] = field(default_factory=dict)
    by_container: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class FairSchedulingMetricsSnapshot:
    """只读调度统计快照（仅在 Phase 2 事务成功提交后累加）。"""

    batches_attempted: int
    candidates_scanned_total: int
    claimed_total: int
    conflict_skips_total: int
    tx_rollbacks_total: int
    claimed_by_effective_tier: dict[int, int]
    claimed_by_base_tier: dict[int, int]
    claimed_by_tenant: dict[int, int]
    low_prio_wait_streak: int


@dataclass(frozen=True, slots=True)
class _ScoredCandidate:
    row: Any
    effective_tier: int
    base_tier: int
    eligible_since: datetime
    tid: int
    oid: int
    ckey: str


class RunQueue(Protocol):
    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
        worker_id: str | None = None,
        lease_seconds: int | None = None,
        redis_enabled: bool = False,
    ) -> list[ClaimedRun]: ...


def _priority_tier(row: object) -> int:
    """handoff (0) > P0_INTERACTIVE (1) > P1_SYNC_SUBAGENT (2) > P2_BACKGROUND (3)。"""
    if getattr(row, "handoff_from_run_id", None) is not None:
        return 0
    if str(getattr(row, "trigger_source", "") or "").strip().lower() == RunTriggerSource.HANDOFF.value:
        return 0
    lane = qos_lane_for_run(row)
    return 1 if lane == QoSLane.P0_INTERACTIVE else (2 if lane == QoSLane.P1_SYNC_SUBAGENT else 3)


def _normalize_naive_shanghai(value: datetime | None, fallback: datetime) -> datetime:
    normalized = shanghai_datetime(value, naive=True) if value is not None else None
    return normalized if normalized is not None else fallback


def _effective_priority_tier(row: object, *, now: datetime, policy: FairSchedulingPolicy) -> tuple[int, int, datetime]:
    base_tier = _priority_tier(row)
    state = getattr(row, "state", None)
    raw_ts = (getattr(row, "update_time", None) or getattr(row, "create_time", None)) if state == RunState.INTERRUPTED else getattr(row, "create_time", None)
    eligible = _normalize_naive_shanghai(raw_ts, now)
    promotions = int(max(0.0, (now - eligible).total_seconds()) // policy.aging_step_seconds)
    return max(0, base_tier - promotions), base_tier, eligible


def _high_priority_predicate() -> ColumnElement[bool]:
    return or_(
        AgentRun.handoff_from_run_id.is_not(None),
        AgentRun.trigger_source == RunTriggerSource.HANDOFF.value,
        and_(
            AgentRun.automation_id.is_(None),
            AgentRun.execution_mode != RunExecutionMode.BACKGROUND.value,
            AgentRun.trigger_source.not_in(_LOWER_TRIGGERS),
            or_(AgentRun.parent_run_id.is_(None), AgentRun.trigger_source == RunTriggerSource.USER_DIRECT.value),
        ),
    )


def _lower_priority_predicate(*, background_only: bool = False) -> ColumnElement[bool]:
    clauses: list[ColumnElement[bool]] = [
        AgentRun.automation_id.is_not(None),
        AgentRun.execution_mode == RunExecutionMode.BACKGROUND.value,
        AgentRun.trigger_source.in_(_BG_TRIGGERS if background_only else _LOWER_TRIGGERS),
    ]
    if not background_only:
        clauses.append(and_(AgentRun.parent_run_id.is_not(None), AgentRun.trigger_source != RunTriggerSource.USER_DIRECT.value))
    return and_(AgentRun.handoff_from_run_id.is_(None), AgentRun.trigger_source != RunTriggerSource.HANDOFF.value, or_(*clauses))


class DatabaseRunQueue:
    """两阶段原子认领队列：无锁扫描与负载快照 -> 自顶向下容器锁序 + 优先级老化排序 + 上限过滤 + SKIP LOCKED 认领。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        max_parallel_subagents: int = 4,
        policy: FairSchedulingPolicy | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._sessions = sessions
        self._max_parallel_subagents = max(1, int(max_parallel_subagents))
        self._policy = policy or FairSchedulingPolicy()
        self._clock: Callable[[], datetime] = clock or (lambda: shanghai_now(naive=True))
        self._tier_wait_streak: dict[int, int] = {2: 0, 3: 0}
        self._batches_attempted = 0
        self._candidates_scanned_total = 0
        self._claimed_total = 0
        self._conflict_skips_total = 0
        self._tx_rollbacks_total = 0
        self._claimed_by_effective_tier: dict[int, int] = {0: 0, 1: 0, 2: 0, 3: 0}
        self._claimed_by_base_tier: dict[int, int] = {0: 0, 1: 0, 2: 0, 3: 0}
        self._claimed_by_tenant: dict[int, int] = {}

    @property
    def policy(self) -> FairSchedulingPolicy:
        return self._policy

    def metrics_snapshot(self) -> FairSchedulingMetricsSnapshot:
        return FairSchedulingMetricsSnapshot(
            batches_attempted=self._batches_attempted,
            candidates_scanned_total=self._candidates_scanned_total,
            claimed_total=self._claimed_total,
            conflict_skips_total=self._conflict_skips_total,
            tx_rollbacks_total=self._tx_rollbacks_total,
            claimed_by_effective_tier=dict(self._claimed_by_effective_tier),
            claimed_by_base_tier=dict(self._claimed_by_base_tier),
            claimed_by_tenant=dict(self._claimed_by_tenant),
            low_prio_wait_streak=max(self._tier_wait_streak.values(), default=0),
        )

    def _now(self) -> datetime:
        return _normalize_naive_shanghai(self._clock(), shanghai_now(naive=True))

    def _blocked_predicates(self) -> tuple[ColumnElement[bool], ...]:
        return (thread_queue_dispatch_filter(), *(f() for f in iter_run_dispatch_filters()))

    @staticmethod
    def _supports_skip_locked(db: AsyncSession) -> bool:
        bind = db.get_bind()
        return bind is not None and bind.dialect.name == "postgresql"

    @staticmethod
    async def _acquire_pg_subagent_locks(db: AsyncSession, container_keys: Sequence[str]) -> None:
        """按全局自顶向下锁序（SPACE -> SESSION -> DELEGATION）预取 PG 容器锁。"""
        bind = db.get_bind()
        if bind is None or bind.dialect.name != "postgresql":
            return
        for lock_key in sort_capacity_lock_keys([subagent_capacity_lock_key(key) for key in container_keys]):
            await db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"), {"lock_key": lock_key.advisory_name})

    def _build_state_query(
        self,
        db: AsyncSession,
        state_predicate: ColumnElement[bool],
        *,
        limit: int,
        exclude_ids: Collection[str],
        blocked_predicates: tuple[ColumnElement[bool], ...],
        for_update: bool,
        extra_predicates: Sequence[ColumnElement[bool]] = (),
    ):
        stmt = select(
            AgentRun.id, AgentRun.tenant_id, AgentRun.state, AgentRun.create_time, AgentRun.update_time,
            AgentRun.session_id, AgentRun.space_id, AgentRun.parent_run_id, AgentRun.owner_id,
            AgentRun.handoff_from_run_id, AgentRun.execution_mode, AgentRun.trigger_source, AgentRun.automation_id,
        ).where(state_predicate, *extra_predicates, *(~p for p in blocked_predicates))
        if exclude_ids:
            stmt = stmt.where(AgentRun.id.not_in(exclude_ids))
        # 严格保持 (create_time, id) 排序以命中 ix_yp_agent_run_state_created_id 无临时排序。
        stmt = stmt.order_by(AgentRun.create_time, AgentRun.id).limit(limit)
        return stmt.with_for_update(skip_locked=True) if (for_update and self._supports_skip_locked(db)) else stmt

    async def _scan_state_candidates(
        self,
        db: AsyncSession,
        state_predicate: ColumnElement[bool],
        *,
        scan_limit: int,
        target_limit: int,
        exclude_ids: Collection[str],
        blocked_predicates: tuple[ColumnElement[bool], ...],
    ) -> list[Any]:
        primary_stmt = self._build_state_query(
            db, state_predicate, limit=scan_limit, exclude_ids=exclude_ids, blocked_predicates=blocked_predicates, for_update=False,
        )
        primary = list((await db.execute(primary_stmt)).all())
        if len(primary) < scan_limit:
            return primary
        seen_ids = {row.id for row in primary}
        merged = list(primary)
        combined_exclude = set(exclude_ids) | seen_ids
        probe_limit = self._policy.resolve_scan_limit(target_limit)
        share_threshold = self._policy.background_min_share_interval - 1
        lower_target = (
            probe_limit
            if max(self._tier_wait_streak.values(), default=0) + target_limit - 1 >= share_threshold
            else target_limit
        )

        async def _probe(extra: ColumnElement[bool]) -> list[Any]:
            probe_stmt = self._build_state_query(
                db, state_predicate, limit=probe_limit, exclude_ids=combined_exclude,
                blocked_predicates=blocked_predicates, for_update=False, extra_predicates=(extra,),
            )
            rows = list((await db.execute(probe_stmt)).all())
            for r in rows:
                if r.id not in seen_ids:
                    seen_ids.add(r.id)
                    combined_exclude.add(r.id)
                    merged.append(r)
            return rows

        if sum(1 for r in merged if _priority_tier(r) <= 1) < target_limit:
            await _probe(_high_priority_predicate())
        if sum(1 for r in merged if _priority_tier(r) >= 2) < lower_target:
            await _probe(_lower_priority_predicate())
        if sum(1 for r in merged if _priority_tier(r) == 3) < lower_target:
            await _probe(_lower_priority_predicate(background_only=True))
        seen_tenants = {int(getattr(r, "tenant_id", 1) or 1) for r in merged}
        for _ in range(self._policy.max_tenant_backlog_probes):
            extra_rows = await _probe(AgentRun.tenant_id.not_in(sorted(seen_tenants)))
            if not extra_rows:
                break
            seen_tenants.update(int(getattr(r, "tenant_id", 1) or 1) for r in extra_rows)
            if len(extra_rows) < probe_limit:
                break
        return merged

    @staticmethod
    async def _load_running_load(db: AsyncSession) -> RunningLoadSnapshot:
        rows = (
            await db.execute(
                select(
                    AgentRun.tenant_id, AgentRun.owner_id, AgentRun.session_id,
                    AgentRun.space_id, AgentRun.parent_run_id, AgentRun.state, func.count(AgentRun.id),
                )
                .where(AgentRun.is_deleted == 0, AgentRun.state.in_(SUBAGENT_SLOT_ACTIVE_STATES))
                .group_by(AgentRun.tenant_id, AgentRun.owner_id, AgentRun.session_id, AgentRun.space_id, AgentRun.parent_run_id, AgentRun.state)
            )
        ).all()
        by_tenant: dict[int, int] = {}
        by_owner: dict[tuple[int, int], int] = {}
        by_container: dict[str, int] = {}
        for tenant_id, owner_id, session_id, space_id, parent_run_id, state, count in rows:
            cnt = int(count or 0)
            if cnt <= 0:
                continue
            tid, oid = int(tenant_id or 1), int(owner_id or 0)
            if state == RunState.RUNNING:
                by_tenant[tid] = by_tenant.get(tid, 0) + cnt
                by_owner[(tid, oid)] = by_owner.get((tid, oid), 0) + cnt
            if parent_run_id is not None:
                ckey = subagent_slot_container_key(session_id, space_id, parent_run_id)
                by_container[ckey] = by_container.get(ckey, 0) + cnt
        return RunningLoadSnapshot(by_tenant=by_tenant, by_owner=by_owner, by_container=by_container)

    def _is_within_caps(
        self, cand: _ScoredCandidate, *, tenant_load: dict[int, int], owner_load: dict[tuple[int, int], int], container_queued_used: dict[str, int],
    ) -> bool:
        t_cap, o_cap = self._policy.max_in_flight_per_tenant, self._policy.max_in_flight_per_owner
        if t_cap is not None and tenant_load.get(cand.tid, 0) >= t_cap:
            return False
        if o_cap is not None and owner_load.get((cand.tid, cand.oid), 0) >= o_cap:
            return False
        return not (cand.ckey and cand.row.state == RunState.QUEUED and container_queued_used.get(cand.ckey, 0) >= self._max_parallel_subagents)

    def _score_candidates(self, rows: Sequence[Any], *, running_load: RunningLoadSnapshot, now_dt: datetime) -> list[_ScoredCandidate]:
        scored: list[_ScoredCandidate] = []
        seen_ids: set[str] = set()
        for row in rows:
            rid = str(row.id)
            if rid in seen_ids:
                continue
            seen_ids.add(rid)
            pid = getattr(row, "parent_run_id", None)
            ckey = subagent_slot_container_key(getattr(row, "session_id", None), getattr(row, "space_id", None), pid) if pid is not None else ""
            eff_tier, base_tier, eligible_since = _effective_priority_tier(row, now=now_dt, policy=self._policy)
            cand = _ScoredCandidate(
                row=row, effective_tier=eff_tier, base_tier=base_tier, eligible_since=eligible_since,
                tid=int(getattr(row, "tenant_id", 1) or 1), oid=int(getattr(row, "owner_id", 0) or 0), ckey=ckey,
            )
            if self._is_within_caps(
                cand, tenant_load=running_load.by_tenant, owner_load=running_load.by_owner, container_queued_used=running_load.by_container,
            ):
                scored.append(cand)
        return scored

    def _commit_claim_outcome(self, claimed_candidates: Sequence[_ScoredCandidate], *, live_streak: dict[int, int]) -> None:
        self._tier_wait_streak = dict(live_streak)
        for picked in claimed_candidates:
            self._claimed_total += 1
            self._claimed_by_effective_tier[picked.effective_tier] = self._claimed_by_effective_tier.get(picked.effective_tier, 0) + 1
            self._claimed_by_base_tier[picked.base_tier] = self._claimed_by_base_tier.get(picked.base_tier, 0) + 1
            self._claimed_by_tenant[picked.tid] = self._claimed_by_tenant.pop(picked.tid, 0) + 1
            while len(self._claimed_by_tenant) > _MAX_TRACKED_TENANT_METRICS:
                del self._claimed_by_tenant[next(iter(self._claimed_by_tenant))]

    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
        worker_id: str | None = None,
        lease_seconds: int | None = None,
        redis_enabled: bool = False,
    ) -> list[ClaimedRun]:
        if limit <= 0:
            return []
        now = self._now()
        blocked = self._blocked_predicates()
        scan_limit = self._policy.resolve_scan_limit(limit)
        queued_pred = and_(AgentRun.state == RunState.QUEUED, or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now))
        self._batches_attempted += 1
        signals = PostCommitSignals()
        with system_cross_tenant_scope("worker_claim_batch"):
            async with self._sessions() as ro_db:
                pool = await self._scan_state_candidates(
                    ro_db, queued_pred, scan_limit=scan_limit, target_limit=limit, exclude_ids=exclude_ids, blocked_predicates=blocked,
                )
                if include_approved:
                    approved = select(RunInterrupt.id).where(
                        RunInterrupt.run_id == AgentRun.id,
                        RunInterrupt.checkpoint_id == AgentRun.checkpoint_id,
                        RunInterrupt.state == InterruptState.RESOLVED,
                    ).exists()
                    pool.extend(await self._scan_state_candidates(
                        ro_db, and_(AgentRun.state == RunState.INTERRUPTED, approved),
                        scan_limit=scan_limit, target_limit=limit, exclude_ids=exclude_ids, blocked_predicates=blocked,
                    ))
                self._candidates_scanned_total += len(pool)
                if not pool:
                    return []
                running_load = await self._load_running_load(ro_db)
                remaining = self._score_candidates(pool, running_load=running_load, now_dt=now)
            if not remaining:
                return []

            container_keys = [c.ckey for c in remaining if c.ckey]
            tenant_load, owner_load = dict(running_load.by_tenant), dict(running_load.by_owner)
            container_load, container_queued_used = dict(running_load.by_container), dict(running_load.by_container)
            live_streak = dict(self._tier_wait_streak)
            share_threshold = self._policy.background_min_share_interval - 1
            claimed_pairs: list[tuple[ClaimedRun, _ScoredCandidate]] = []
            conflict_skips = 0
            try:
                async with self._sessions.begin() as db:
                    if container_keys:
                        await self._acquire_pg_subagent_locks(db, container_keys)
                    eff_lease = lease_seconds if lease_seconds is not None else (WorkerSettings().fallback_lease_seconds if worker_id is None else None)
                    while len(claimed_pairs) < limit and remaining:
                        remaining = [
                            c for c in remaining
                            if self._is_within_caps(c, tenant_load=tenant_load, owner_load=owner_load, container_queued_used=container_queued_used)
                        ]
                        if not remaining:
                            break
                        present_tiers = {c.effective_tier for c in remaining}
                        for t in (2, 3):
                            if t not in present_tiers:
                                live_streak[t] = 0
                        starving_tiers = [t for t in (2, 3) if t in present_tiers and live_streak.get(t, 0) >= share_threshold]
                        if starving_tiers:
                            target_tier = max(starving_tiers, key=lambda t: (live_streak[t], t))
                            pool_for_slot = [c for c in remaining if c.effective_tier == target_tier]
                            starving = True
                        else:
                            pool_for_slot = remaining
                            starving = False
                        eligible = sorted(
                            pool_for_slot,
                            key=lambda c: (
                                c.effective_tier, tenant_load.get(c.tid, 0), owner_load.get((c.tid, c.oid), 0),
                                container_load.get(c.ckey, 0) if c.ckey else 0, c.eligible_since, c.row.create_time, c.row.id,
                            ),
                        )
                        slot_claimed = False
                        for cand in eligible:
                            remaining.remove(cand)
                            rid, is_resume = str(cand.row.id), cand.row.state == RunState.INTERRUPTED
                            try:
                                async with db.begin_nested():
                                    if self._supports_skip_locked(db):
                                        if await db.scalar(select(AgentRun.id).where(AgentRun.id == rid).with_for_update(skip_locked=True)) is None:
                                            raise RunConflictError("运行行锁已被并发 Worker 占用")
                                    run = await (resume_interrupted_run if is_resume else claim_run)(db, rid, worker_id=worker_id, lease_seconds=eff_lease)
                            except (RunConflictError, RunNotFoundError, IntegrityError):
                                conflict_skips += 1
                                continue
                            claimed_pairs.append((ClaimedRun(run=run, resumed=is_resume), cand))
                            tenant_load[cand.tid] = tenant_load.get(cand.tid, 0) + 1
                            owner_load[(cand.tid, cand.oid)] = owner_load.get((cand.tid, cand.oid), 0) + 1
                            if cand.ckey:
                                container_load[cand.ckey] = container_load.get(cand.ckey, 0) + 1
                                if cand.row.state == RunState.QUEUED:
                                    container_queued_used[cand.ckey] = container_queued_used.get(cand.ckey, 0) + 1
                            remaining_tiers = {c.effective_tier for c in remaining}
                            for t in (2, 3):
                                if t == cand.effective_tier or t not in remaining_tiers:
                                    live_streak[t] = 0
                                elif t > cand.effective_tier:
                                    live_streak[t] = min(self._policy.background_min_share_interval, live_streak.get(t, 0) + 1)
                            slot_claimed = True
                            break
                        if not slot_claimed and starving:
                            break
                    signals = pop_post_commit_signals(db)
            except BaseException:
                self._tx_rollbacks_total += 1
                self._conflict_skips_total += conflict_skips
                raise

            self._conflict_skips_total += conflict_skips
            if claimed_pairs:
                self._commit_claim_outcome([pair[1] for pair in claimed_pairs], live_streak=live_streak)
            if signals:
                await flush_post_commit_signals(self._sessions, signals, redis_enabled=redis_enabled)
        return [pair[0] for pair in claimed_pairs]


async def claim_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    include_approved: bool,
    exclude_ids: Collection[str] = (),
    max_parallel_subagents: int = 4,
    policy: FairSchedulingPolicy | None = None,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
    redis_enabled: bool = False,
) -> ClaimedRun | None:
    batch = await DatabaseRunQueue(sessions, max_parallel_subagents=max_parallel_subagents, policy=policy).claim_batch(
        1, include_approved=include_approved, exclude_ids=exclude_ids, worker_id=worker_id, lease_seconds=lease_seconds, redis_enabled=redis_enabled
    )
    return batch[0] if batch else None


# ---------------------------------------------------------------------------
# 批量租约取消观察器与单运行取消哨兵（原 worker/lease.py）
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class TrackedRun:
    run_id: str
    lease_token: str
    owner_id: int
    model_id: int | None
    agent_id: int | None
    task: asyncio.Task
    space_id: str | None = None
    tenant_id: int = 1
    lease_epoch: int = 0
    cancel_signaled: bool = False


class BatchLeaseManager:
    """本进程活跃 Run 的轻量只读监督注册表：严禁墙钟自杀，仅在确认取消或世代被抢占时单次中断本地协程。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        cancel_poll_seconds: float | None = None,
        redis_enabled: bool = False,
    ) -> None:
        resolved_poll = WorkerSettings().cancel_poll_seconds if cancel_poll_seconds is None else float(cancel_poll_seconds)
        if resolved_poll <= 0:
            raise ValueError("无效的只读取消轮询周期")
        self._sessions = sessions
        self._cancel_poll_seconds = resolved_poll
        self._redis_enabled = redis_enabled
        self._tracked: dict[str, TrackedRun] = {}
        self._stop_event = asyncio.Event()
        self._closed = False
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def active_count(self) -> int:
        return len(self._tracked)

    def register(
        self,
        *,
        run_id: str,
        lease_token: str,
        owner_id: int,
        model_id: int | None,
        agent_id: int | None,
        task: asyncio.Task,
        space_id: str | None = None,
        tenant_id: int = 1,
        lease_epoch: int = 0,
    ) -> None:
        if self._closed:
            return
        self._tracked[run_id] = TrackedRun(
            run_id=run_id,
            lease_token=lease_token,
            owner_id=owner_id,
            model_id=model_id,
            agent_id=agent_id,
            task=task,
            space_id=space_id,
            tenant_id=tenant_id,
            lease_epoch=lease_epoch,
            cancel_signaled=False,
        )

    def unregister(self, run_id: str) -> None:
        self._tracked.pop(run_id, None)

    def cancel_run(self, run_id: str) -> bool:
        """收到控制流取消信号时单次中断本地正在飞行的 Run 任务（防二次 task.cancel 打断收尾）。"""
        if self._closed:
            return False
        entry = self._tracked.get(run_id)
        if entry is None or entry.task.done() or entry.cancel_signaled:
            return False
        entry.cancel_signaled = True
        entry.task.cancel()
        return True

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._closed = False
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name="worker-batch-lease-manager")

    async def stop(self) -> None:
        self._closed = True
        self._stop_event.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None
        self._tracked.clear()

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set() and not self._closed:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._cancel_poll_seconds)
            if self._stop_event.is_set() or self._closed:
                return
            await self.tick()

    async def tick(self) -> tuple[set[str], set[str]]:
        """纯只读无锁批量检测本进程在跑任务的取消状态与世代归属，返回 (仍合法集合, 已触发取消集合)。"""
        if self._closed:
            return set(), set()
        snapshot = [entry for entry in list(self._tracked.values()) if not entry.task.done()]
        if not snapshot:
            return set(), set()

        tracked_ids = [entry.run_id for entry in snapshot]
        try:
            with system_cross_tenant_scope("worker_batch_lease"):
                async with self._sessions() as db:
                    rows = (
                        await db.execute(select(AgentRun.id, AgentRun.state, AgentRun.lease_token, AgentRun.lease_epoch).where(AgentRun.id.in_(tracked_ids)))
                    ).all()
        except Exception as exc:
            logger.error("只读取消状态轮询失败 error_type={} active_runs={}", type(exc).__name__, len(snapshot))
            return {entry.run_id for entry in snapshot}, set()

        by_id = {str(rid): (str(state), tok, int(epoch or 0)) for rid, state, tok, epoch in rows}
        alive: set[str] = set()
        cancelled: set[str] = set()
        for entry in snapshot:
            row = by_id.get(entry.run_id)
            should_cancel = (
                row is None
                or row[0] in TERMINAL_STATES
                or row[0] == RunState.CANCEL_REQUESTED
                or row[1] != entry.lease_token
                or (entry.lease_epoch > 0 and row[2] != entry.lease_epoch)
            )
            if should_cancel:
                if not entry.cancel_signaled and not entry.task.done():
                    entry.cancel_signaled = True
                    entry.task.cancel()
                cancelled.add(entry.run_id)
            else:
                alive.add(entry.run_id)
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
    """基于 BatchLeaseManager 的单 Run 只读取消与世代抢占监护器（绝不执行墙钟自杀）。"""
    effective_poll = WorkerSettings().cancel_poll_seconds if poll_seconds is None else float(poll_seconds)
    if effective_poll <= 0:
        raise ValueError("无效的只读取消轮询周期")
    with system_cross_tenant_scope("worker_batch_lease"):
        async with sessions() as db:
            run = await db.get(AgentRun, run_id)
            if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
                if not task.done():
                    task.cancel()
                return
            owner_id, model_id, agent_id, space_id, tenant_id, lease_epoch = (
                run.owner_id,
                run.model_id,
                run.agent_id,
                run.space_id,
                run.tenant_id,
                int(run.lease_epoch or 0),
            )
    manager = BatchLeaseManager(
        sessions,
        cancel_poll_seconds=effective_poll,
    )
    manager.register(
        run_id=run_id,
        lease_token=lease_token,
        owner_id=owner_id,
        model_id=model_id,
        agent_id=agent_id,
        space_id=space_id,
        tenant_id=tenant_id,
        lease_epoch=lease_epoch,
        task=task,
    )
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        if stop_event is None:
            await asyncio.sleep(effective_poll)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=effective_poll)
        if task.done() or (stop_event is not None and stop_event.is_set()):
            return
        _, cancelled = await manager.tick()
        if run_id in cancelled:
            return
