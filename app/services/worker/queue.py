"""原子批量认领队列与多租户三车道层次公平调度策略。"""

from collections import deque
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
import inspect
from typing import Any, Protocol

from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement

from app.core.concurrency import QoSLane, qos_lane_for_run
from app.core.enums.run import InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.settings import WorkerSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.runs.hooks import iter_run_dispatch_filters
from app.services.runs.lifecycle import (
    PostCommitSignals,
    RunConflictError,
    claim_run,
    flush_post_commit_signals,
    pop_post_commit_signals,
    resume_interrupted_run,
    thread_queue_dispatch_filter,
)

_MAX_TENANT_BACKLOG_PROBES = 4
SUBAGENT_SLOT_ACTIVE_STATES: tuple[RunState, ...] = (
    RunState.RUNNING,
    RunState.CANCEL_REQUESTED,
    RunState.INTERRUPTED,
)


def _default_fallback_lease_seconds() -> int:
    raw = getattr(WorkerSettings(), "fallback_lease_seconds", 300)
    return max(1, int(raw if raw is not None else 300))


def subagent_slot_container_key(
    session_id: str | None,
    space_id: str | None,
    parent_run_id: str | None,
) -> str:
    """统一子代理并发槽位容器键（与 delegation.subagent_slot_key 保持 100% 同一口径）。"""
    if session_id is not None:
        return f"session:{session_id}"
    if space_id is not None:
        return f"space:{space_id}"
    return f"parent:{parent_run_id or ''}"


async def _invoke_claim_fn(
    claim_fn: Any,
    db: AsyncSession,
    run_id: str,
    *,
    worker_id: str | None,
    lease_seconds: int | None,
) -> AgentRun:
    params = inspect.signature(claim_fn).parameters
    kwargs: dict[str, Any] = {}
    if "worker_id" in params:
        kwargs["worker_id"] = worker_id
        if lease_seconds is not None:
            kwargs["lease_seconds"] = lease_seconds
        elif worker_id is None:
            kwargs["lease_seconds"] = _default_fallback_lease_seconds()
    else:
        kwargs["lease_seconds"] = lease_seconds if lease_seconds is not None else _default_fallback_lease_seconds()
    return await claim_fn(db, run_id, **kwargs)


@dataclass(frozen=True, slots=True)
class ClaimedRun:
    run: AgentRun
    resumed: bool


@dataclass(frozen=True, slots=True)
class RunningLoadSnapshot:
    """当前数据库内活跃运行的租户/用户/子代理容器负载快照，用于防跨批饥饿与统一槽位限流。"""

    by_tenant: dict[int, int] = field(default_factory=dict)
    by_owner: dict[tuple[int, int], int] = field(default_factory=dict)
    by_container: dict[str, int] = field(default_factory=dict)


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
    """优先级层：handoff (0) > P0_INTERACTIVE (1) > P1_SYNC_SUBAGENT (2) > P2_BACKGROUND (3)。"""
    if getattr(row, "handoff_from_run_id", None) is not None:
        return 0
    trigger = str(getattr(row, "trigger_source", "") or "").strip().lower()
    if trigger == RunTriggerSource.HANDOFF.value:
        return 0
    lane = qos_lane_for_run(row)
    if lane == QoSLane.P0_INTERACTIVE:
        return 1
    if lane == QoSLane.P1_SYNC_SUBAGENT:
        return 2
    return 3


class DatabaseRunQueue:
    """基于索引 (state, create_time, id) 与 FOR UPDATE SKIP LOCKED 的单事务原子批量认领队列。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        max_parallel_subagents: int = 4,
    ) -> None:
        self._sessions = sessions
        self._max_parallel_subagents = max(1, int(max_parallel_subagents))

    def _blocked_predicates(self) -> tuple[ColumnElement[bool], ...]:
        return (
            thread_queue_dispatch_filter(),
            *(blocked_filter() for blocked_filter in iter_run_dispatch_filters()),
        )

    @staticmethod
    def _supports_skip_locked(db: AsyncSession) -> bool:
        bind = db.get_bind()
        dialect = bind.dialect.name if bind is not None else ""
        return dialect == "postgresql"

    @staticmethod
    async def _acquire_pg_subagent_locks(db: AsyncSession, container_keys: Sequence[str]) -> None:
        """按字典序统一获取 PG 事务级咨询锁，保证多 Worker 并发批量认领子代理零 AB-BA 死锁。"""
        bind = db.get_bind()
        if bind is None or bind.dialect.name != "postgresql":
            return
        for container_key in sorted(set(container_keys)):
            await db.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                {"lock_key": f"subagent_slot:{container_key}"},
            )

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
        statement = select(
            AgentRun.id,
            AgentRun.tenant_id,
            AgentRun.state,
            AgentRun.create_time,
            AgentRun.session_id,
            AgentRun.space_id,
            AgentRun.parent_run_id,
            AgentRun.owner_id,
            AgentRun.handoff_from_run_id,
            AgentRun.execution_mode,
            AgentRun.trigger_source,
            AgentRun.automation_id,
        ).where(
            state_predicate,
            *extra_predicates,
            *(~predicate for predicate in blocked_predicates),
        )
        if exclude_ids:
            statement = statement.where(AgentRun.id.not_in(exclude_ids))
        # 严格保持 (create_time, id) 排序，确保 SQLite 与 PostgreSQL 均走 ix_yp_agent_run_state_created_id 无临时排序。
        statement = statement.order_by(
            AgentRun.create_time,
            AgentRun.id,
        ).limit(limit)
        if for_update and self._supports_skip_locked(db):
            statement = statement.with_for_update(skip_locked=True)
        return statement

    async def _scan_state_candidates(
        self,
        db: AsyncSession,
        state_predicate: ColumnElement[bool],
        *,
        scan_limit: int,
        target_limit: int,
        exclude_ids: Collection[str],
        blocked_predicates: tuple[ColumnElement[bool], ...],
    ) -> list:
        """按索引扫描候选行；仅当首轮扫描打满 scan_limit 时触发有界跨租户/高优补扫，避免洪峰遮蔽。"""
        primary_rows = list(
            (
                await db.execute(
                    self._build_state_query(
                        db,
                        state_predicate,
                        limit=scan_limit,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                        for_update=True,
                    ),
                )
            ).all()
        )
        if len(primary_rows) < scan_limit:
            return primary_rows

        seen_ids = {row.id for row in primary_rows}
        merged = list(primary_rows)
        combined_exclude = set(exclude_ids) | seen_ids

        # 1. 若首轮被低优任务（P1/P2）填满，补扫 handoff / P0 交互任务，防止后台洪峰遮蔽交互请求。
        high_prio_count = sum(1 for row in merged if _priority_tier(row) <= 1)
        if high_prio_count < target_limit:
            interactive_predicate = or_(
                AgentRun.handoff_from_run_id.is_not(None),
                and_(
                    AgentRun.automation_id.is_(None),
                    AgentRun.execution_mode != RunExecutionMode.BACKGROUND.value,
                    AgentRun.trigger_source.not_in(
                        (
                            RunTriggerSource.AMBIENT.value,
                            RunTriggerSource.REACTIVE_WAKEUP.value,
                        )
                    ),
                    or_(
                        AgentRun.parent_run_id.is_(None),
                        AgentRun.trigger_source == RunTriggerSource.USER_DIRECT.value,
                    ),
                ),
            )
            extra_hp = (
                await db.execute(
                    self._build_state_query(
                        db,
                        state_predicate,
                        limit=max(target_limit * 2, 16),
                        exclude_ids=combined_exclude,
                        blocked_predicates=blocked_predicates,
                        for_update=True,
                        extra_predicates=(interactive_predicate,),
                    ),
                )
            ).all()
            for row in extra_hp:
                if row.id not in seen_ids:
                    seen_ids.add(row.id)
                    combined_exclude.add(row.id)
                    merged.append(row)

        # 2. 若首轮被单一或少数租户洪峰填满，按 tenant_id NOT IN 补扫其他租户的队头任务。
        seen_tenants = {int(getattr(row, "tenant_id", 1) or 1) for row in merged}
        probe_limit = max(target_limit * 2, 16)
        for _ in range(_MAX_TENANT_BACKLOG_PROBES):
            extra_tenant_rows = (
                await db.execute(
                    self._build_state_query(
                        db,
                        state_predicate,
                        limit=probe_limit,
                        exclude_ids=combined_exclude,
                        blocked_predicates=blocked_predicates,
                        for_update=True,
                        extra_predicates=(AgentRun.tenant_id.not_in(sorted(seen_tenants)),),
                    ),
                )
            ).all()
            if not extra_tenant_rows:
                break
            for row in extra_tenant_rows:
                if row.id not in seen_ids:
                    seen_ids.add(row.id)
                    combined_exclude.add(row.id)
                    merged.append(row)
                seen_tenants.add(int(getattr(row, "tenant_id", 1) or 1))
            if len(extra_tenant_rows) < probe_limit:
                break

        return merged

    @staticmethod
    async def _load_running_load(db: AsyncSession) -> RunningLoadSnapshot:
        """统计当前 RUNNING 在途租户/用户负载，以及处于 (RUNNING, CANCEL_REQUESTED, INTERRUPTED) 的子代理容器占槽数。"""
        rows = (
            await db.execute(
                select(
                    AgentRun.tenant_id,
                    AgentRun.owner_id,
                    AgentRun.session_id,
                    AgentRun.space_id,
                    AgentRun.parent_run_id,
                    AgentRun.state,
                    func.count(AgentRun.id),
                )
                .where(
                    AgentRun.is_deleted == 0,
                    AgentRun.state.in_(SUBAGENT_SLOT_ACTIVE_STATES),
                )
                .group_by(
                    AgentRun.tenant_id,
                    AgentRun.owner_id,
                    AgentRun.session_id,
                    AgentRun.space_id,
                    AgentRun.parent_run_id,
                    AgentRun.state,
                )
            )
        ).all()
        by_tenant: dict[int, int] = {}
        by_owner: dict[tuple[int, int], int] = {}
        by_container: dict[str, int] = {}
        for tenant_id, owner_id, session_id, space_id, parent_run_id, state, count in rows:
            cnt = int(count or 0)
            if cnt <= 0:
                continue
            tid = int(tenant_id or 1)
            oid = int(owner_id or 0)
            if state == RunState.RUNNING:
                by_tenant[tid] = by_tenant.get(tid, 0) + cnt
                by_owner[(tid, oid)] = by_owner.get((tid, oid), 0) + cnt
            if parent_run_id is not None:
                ckey = subagent_slot_container_key(session_id, space_id, parent_run_id)
                by_container[ckey] = by_container.get(ckey, 0) + cnt
        return RunningLoadSnapshot(by_tenant=by_tenant, by_owner=by_owner, by_container=by_container)

    def _fair_select_candidates(
        self,
        rows: Sequence,
        limit: int,
        *,
        running_load: RunningLoadSnapshot | None = None,
    ) -> list:
        """优先级层（handoff > P0 > P1 > P2）+ 同层内 tenant_id -> owner_id -> container_key 层次公平轮转（结合在途负载与统一容器槽位上限）。"""
        if not rows or limit <= 0:
            return []

        base_load = running_load or RunningLoadSnapshot()
        tenant_load: dict[int, int] = dict(base_load.by_tenant)
        owner_load: dict[tuple[int, int], int] = dict(base_load.by_owner)
        container_load: dict[str, int] = dict(base_load.by_container)
        container_queued_cap_used: dict[str, int] = dict(base_load.by_container)
        cap_per_container = self._max_parallel_subagents

        tiers: dict[int, list] = {0: [], 1: [], 2: [], 3: []}
        for row in rows:
            tiers[_priority_tier(row)].append(row)

        selected: list = []
        for tier in (0, 1, 2, 3):
            if len(selected) >= limit:
                break
            group = tiers[tier]
            if not group:
                continue
            group.sort(key=lambda r: (r.create_time, r.id))

            # 构建三级层次桶：tenant_id -> owner_id -> container_key -> deque[row]
            hierarchy: dict[int, dict[int, dict[str, deque]]] = {}
            for row in group:
                pid = getattr(row, "parent_run_id", None)
                ckey = (
                    subagent_slot_container_key(
                        getattr(row, "session_id", None),
                        getattr(row, "space_id", None),
                        pid,
                    )
                    if pid is not None
                    else ""
                )
                if ckey and row.state == RunState.QUEUED and container_queued_cap_used.get(ckey, 0) >= cap_per_container:
                    continue
                tid = int(getattr(row, "tenant_id", 1) or 1)
                oid = int(getattr(row, "owner_id", 0) or 0)
                hierarchy.setdefault(tid, {}).setdefault(oid, {}).setdefault(ckey, deque()).append(row)

            def _prune_capped_container(tid: int, oid: int, ckey: str) -> None:
                if not ckey or container_queued_cap_used.get(ckey, 0) < cap_per_container:
                    return
                owners = hierarchy.get(tid)
                if not owners:
                    return
                containers = owners.get(oid)
                if not containers:
                    return
                q = containers.get(ckey)
                if not q:
                    return
                kept = deque(item for item in q if item.state != RunState.QUEUED)
                if kept:
                    containers[ckey] = kept
                else:
                    del containers[ckey]
                    if not containers:
                        del owners[oid]
                    if not owners:
                        del hierarchy[tid]

            while len(selected) < limit and hierarchy:
                best_tid = min(
                    hierarchy,
                    key=lambda tid: (
                        tenant_load.get(tid, 0),
                        min(
                            (q[0].create_time, q[0].id)
                            for owners in hierarchy[tid].values()
                            for q in owners.values()
                        ),
                    ),
                )
                owners_map = hierarchy[best_tid]
                best_oid = min(
                    owners_map,
                    key=lambda oid: (
                        owner_load.get((best_tid, oid), 0),
                        min((q[0].create_time, q[0].id) for q in owners_map[oid].values()),
                    ),
                )
                containers_map = owners_map[best_oid]
                best_ckey = min(
                    containers_map,
                    key=lambda ckey: (
                        container_load.get(ckey, 0) if ckey else 0,
                        containers_map[ckey][0].create_time,
                        containers_map[ckey][0].id,
                    ),
                )
                queue = containers_map[best_ckey]
                row = queue.popleft()
                if not queue:
                    del containers_map[best_ckey]
                    if not containers_map:
                        del owners_map[best_oid]
                    if not owners_map:
                        del hierarchy[best_tid]

                selected.append(row)
                tenant_load[best_tid] = tenant_load.get(best_tid, 0) + 1
                owner_load[(best_tid, best_oid)] = owner_load.get((best_tid, best_oid), 0) + 1
                if best_ckey:
                    container_load[best_ckey] = container_load.get(best_ckey, 0) + 1
                    if row.state == RunState.QUEUED:
                        container_queued_cap_used[best_ckey] = container_queued_cap_used.get(best_ckey, 0) + 1
                        _prune_capped_container(best_tid, best_oid, best_ckey)

        return selected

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
        """在单个短事务内完成 SKIP LOCKED 锁定、层次公平选槽与原子状态认领，杜绝多 Worker 雷群争抢与跨批饥饿。"""
        if limit <= 0:
            return []
        blocked_predicates = self._blocked_predicates()
        scan_limit = min(max(limit * 3, limit + 8), 200)
        queued_predicate = and_(
            AgentRun.state == RunState.QUEUED,
            or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > shanghai_now(naive=True)),
        )
        claimed: list[ClaimedRun] = []
        signals = PostCommitSignals()
        with system_cross_tenant_scope("worker_claim_batch"):
            async with self._sessions.begin() as db:
                queued_rows = await self._scan_state_candidates(
                    db,
                    queued_predicate,
                    scan_limit=scan_limit,
                    target_limit=limit,
                    exclude_ids=exclude_ids,
                    blocked_predicates=blocked_predicates,
                )
                approved_rows = []
                if include_approved:
                    approved = (
                        select(RunInterrupt.id)
                        .where(
                            RunInterrupt.run_id == AgentRun.id,
                            RunInterrupt.checkpoint_id == AgentRun.checkpoint_id,
                            RunInterrupt.state == InterruptState.RESOLVED,
                        )
                        .exists()
                    )
                    approved_predicate = and_(AgentRun.state == RunState.INTERRUPTED, approved)
                    approved_rows = await self._scan_state_candidates(
                        db,
                        approved_predicate,
                        scan_limit=scan_limit,
                        target_limit=limit,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                    )
                pool = [*queued_rows, *approved_rows]
                if not pool:
                    return []
                running_load = await self._load_running_load(db)
                candidates = self._fair_select_candidates(pool, limit, running_load=running_load)
                container_keys = [
                    subagent_slot_container_key(
                        getattr(row, "session_id", None),
                        getattr(row, "space_id", None),
                        row.parent_run_id,
                    )
                    for row in candidates
                    if row.parent_run_id is not None
                ]
                if container_keys:
                    await self._acquire_pg_subagent_locks(db, container_keys)
                for row in candidates:
                    is_resume = row.state == RunState.INTERRUPTED
                    try:
                        async with db.begin_nested():
                            run = await _invoke_claim_fn(
                                resume_interrupted_run if is_resume else claim_run,
                                db,
                                row.id,
                                worker_id=worker_id,
                                lease_seconds=lease_seconds,
                            )
                        claimed.append(ClaimedRun(run=run, resumed=is_resume))
                    except (RunConflictError, IntegrityError):
                        continue
                signals = pop_post_commit_signals(db)
            if signals:
                await flush_post_commit_signals(
                    self._sessions,
                    signals,
                    redis_enabled=redis_enabled,
                )
        return claimed


async def claim_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    include_approved: bool,
    exclude_ids: Collection[str] = (),
    max_parallel_subagents: int = 4,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
    redis_enabled: bool = False,
) -> ClaimedRun | None:
    batch = await DatabaseRunQueue(sessions, max_parallel_subagents=max_parallel_subagents).claim_batch(
        1,
        include_approved=include_approved,
        exclude_ids=exclude_ids,
        worker_id=worker_id,
        lease_seconds=lease_seconds,
        redis_enabled=redis_enabled,
    )
    return batch[0] if batch else None
