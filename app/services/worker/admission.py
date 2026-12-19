"""原子批量认领队列、多租户三车道层次公平调度策略与批量租约取消观察器。"""

import asyncio
from collections import deque
from collections.abc import Collection, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Protocol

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
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.runtime.attempts import TERMINAL_STATES, claim_run
from app.services.runtime.contracts import iter_run_dispatch_filters
from app.services.runtime.lifecycle import (
    PostCommitSignals,
    RunConflictError,
    flush_post_commit_signals,
    pop_post_commit_signals,
    resume_interrupted_run,
    thread_queue_dispatch_filter,
)

_MAX_TENANT_BACKLOG_PROBES = 4
# 向后复用统一 SSOT 口径（定义收口至 app.core.concurrency.subagent_slot_scope_key）
subagent_slot_container_key = subagent_slot_scope_key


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
        """按全局自顶向下锁序（SPACE -> SESSION -> DELEGATION，同层按稳定 ID）统一获取 PG 容器锁，严禁先锁 Run 再反向锁容器。"""
        bind = db.get_bind()
        if bind is None or bind.dialect.name != "postgresql":
            return
        ordered_keys = sort_capacity_lock_keys([subagent_capacity_lock_key(key) for key in container_keys])
        for lock_key in ordered_keys:
            await db.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                {"lock_key": lock_key.advisory_name},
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
                        for_update=False,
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
                        for_update=False,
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
                        for_update=False,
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
            # Phase 1（无锁近似快照）：候选扫描与层次公平排序均不持有 yp_agent_run 行锁，避免先锁 Run 再反向锁容器
            async with self._sessions() as ro_db:
                queued_rows = await self._scan_state_candidates(
                    ro_db,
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
                        ro_db,
                        approved_predicate,
                        scan_limit=scan_limit,
                        target_limit=limit,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                    )
                pool = [*queued_rows, *approved_rows]
                if not pool:
                    return []
                running_load = await self._load_running_load(ro_db)
                candidates = self._fair_select_candidates(pool, limit, running_load=running_load)

            if not candidates:
                return []

            # Phase 2（1B 权威认领短事务）：严格按容器锁（大作用域 -> 小作用域 -> 稳定 ID）-> Run 行锁顺序认领并重读槽位
            container_keys = [
                subagent_slot_scope_key(
                    getattr(row, "session_id", None),
                    getattr(row, "space_id", None),
                    row.parent_run_id,
                )
                for row in candidates
                if row.parent_run_id is not None
            ]
            async with self._sessions.begin() as db:
                if container_keys:
                    await self._acquire_pg_subagent_locks(db, container_keys)
                effective_lease_seconds = (
                    lease_seconds
                    if lease_seconds is not None
                    else (WorkerSettings().fallback_lease_seconds if worker_id is None else None)
                )
                for row in candidates:
                    is_resume = row.state == RunState.INTERRUPTED
                    try:
                        async with db.begin_nested():
                            claim_fn = resume_interrupted_run if is_resume else claim_run
                            run = await claim_fn(
                                db,
                                row.id,
                                worker_id=worker_id,
                                lease_seconds=effective_lease_seconds,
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
