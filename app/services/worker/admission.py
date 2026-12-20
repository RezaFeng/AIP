"""原子批量认领队列、多租户三车道层次公平调度策略与批量租约取消观察器。"""

import asyncio
from collections import deque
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

_MAX_TENANT_BACKLOG_PROBES = 4
_BACKGROUND_SQL_TRIGGER_SOURCES = (
    RunTriggerSource.AMBIENT.value,
    "background",
    "memory",
    "memory_distill",
    "memory_extract",
)
_LOWER_SQL_TRIGGER_SOURCES = (
    *_BACKGROUND_SQL_TRIGGER_SOURCES,
    RunTriggerSource.DELEGATION.value,
    RunTriggerSource.REACTIVE_WAKEUP.value,
)
# 向后复用统一 SSOT 口径（定义收口至 app.core.concurrency.subagent_slot_scope_key）
subagent_slot_container_key = subagent_slot_scope_key


@dataclass(frozen=True, slots=True)
class FairSchedulingPolicy:
    """多租户防饥饿公平调度与等待老化策略参数（零外部配置耦合，由队列构造注入）。

    默认参数依据与边界语义：
    - aging_step_seconds=180.0：每等待 3 分钟有效优先级提升 1 档，P2 后台任务至多 540 秒（9 分钟）
      即可晋升至最高有效层级 Tier 0，使等待 1 小时的任务必然得到及时认领，同时短突发场景下保持
      handoff > P0 > P1 > P2 的交互响应优势；老化完全依据数据库权威时间戳（QUEUED 用 create_time，
      INTERRUPTED 审批恢复用 update_time），天然跨进程、跨 Worker 重启生效。
    - background_min_share_interval=8：存在待执行低优积压时，每 8 个**实际成功提交**的调度槽位至少
      保障 1 个低优槽位（12.5% 保底吞吐），在到达老化阈值前即消除持续交互洪峰对后台/唤醒任务的绝对饿死；
      任何 Phase 2 冲突/取消/过期/事务回滚均绝不消耗承诺的低优份额。
    - max_service_credit=16：跨批次虚拟服务计数差值上限，防止长期空载租户/用户回归时长时间垄断。
    - max_tracked_tenants=256 / max_tracked_owners=512：单进程虚拟服务追踪状态严格有界，超出容量时
      优先淘汰非活跃且服务量最小的条目，防止内存无限增长且不丢弃高负载活跃租户的欠账记录。
    - max_tenant_backlog_probes=4：首轮扫描满额时的跨租户补扫轮次上限，兼顾公平覆盖与 DB 查询开销。
    - Worker 重启冷启动边界：本进程公平计数与指标随进程重启归零（零额外 ORM 表），重启后首轮立即通过
      数据库权威等待老化时间戳 + 全局 RUNNING 在途负载快照收敛，并在至多 background_min_share_interval - 1
      次实际高优认领后完整重建低优保底配额。
    """

    aging_step_seconds: float = 180.0
    background_min_share_interval: int = 8
    max_service_credit: int = 16
    max_tracked_tenants: int = 256
    max_tracked_owners: int = 512
    max_tenant_backlog_probes: int = _MAX_TENANT_BACKLOG_PROBES

    def __post_init__(self) -> None:
        if self.aging_step_seconds <= 0:
            raise ValueError("aging_step_seconds 必须为正数")
        if self.background_min_share_interval < 2:
            raise ValueError("background_min_share_interval 必须不小于 2")
        if self.max_service_credit < 1:
            raise ValueError("max_service_credit 必须不小于 1")
        if self.max_tracked_tenants < 1:
            raise ValueError("max_tracked_tenants 必须不小于 1")
        if self.max_tracked_owners < 1:
            raise ValueError("max_tracked_owners 必须不小于 1")
        if self.max_tenant_backlog_probes < 1:
            raise ValueError("max_tenant_backlog_probes 必须不小于 1")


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


@dataclass(frozen=True, slots=True)
class FairSchedulingMetricsSnapshot:
    """DatabaseRunQueue 进程内公平调度可观测统计快照。

    统计口径与边界语义：
    - 仅在 Phase 2 认领短事务成功提交后，才依据实际认领成功的 `claimed` 列表累计 `claimed_*` 与
      公平服务计数；任何候选冲突（已被抢占/取消/过期/容量满）、跳过或事务回滚仅计入
      `conflict_skips_total` / `tx_rollbacks_total`，严禁消耗低优保底份额或给租户记虚假服务量。
    - `claimed_by_base_tier` 与 `claimed_by_effective_tier` 分离统计，可区分刚入队低优任务通过保底份额
      获得服务 vs 长期等待低优任务通过 180s/档等待老化晋升获得服务。
    - `claimed_by_tenant` 与虚拟服务映射同受 `max_tracked_tenants` 有界保护，防止多租户长尾导致内存膨胀。
    """

    batches_attempted: int
    candidates_scanned_total: int
    candidates_planned_total: int
    claimed_total: int
    conflict_skips_total: int
    tx_rollbacks_total: int
    claimed_by_effective_tier: dict[int, int]
    claimed_by_base_tier: dict[int, int]
    claimed_by_tenant: dict[int, int]
    tier_wait_streak: dict[int, int]
    tracked_tenant_vservice: dict[int, int]
    tracked_owner_vservice_count: int
    vservice_tenant_evictions_total: int
    vservice_owner_evictions_total: int


@dataclass(frozen=True, slots=True)
class _ScoredCandidate:
    row: Any
    effective_tier: int
    base_tier: int
    eligible_since: datetime
    tid: int
    oid: int
    ckey: str


@dataclass(frozen=True, slots=True)
class _PlannedSlot:
    """单个目标调度槽位的纯规划产物：目标有效层、是否属于低优保底饥饿槽及同层主/备候选序列。"""

    chosen_tier: int
    is_starving: bool
    candidates: tuple[_ScoredCandidate, ...]


@dataclass(frozen=True, slots=True)
class _ClaimCandidatePlan:
    """Phase 1 纯规划结果：不修改队列实例的任何公平计数与在途记账。"""

    slots: tuple[_PlannedSlot, ...]
    overflow_candidates: tuple[_ScoredCandidate, ...]
    scored_pool: tuple[_ScoredCandidate, ...]


def _advance_vservice(
    tenant_vservice: dict[int, int],
    owner_vservice: dict[tuple[int, int], int],
    *,
    tid: int,
    oid: int,
    active_tids: set[int],
    active_oids_for_tid: set[int],
    policy: FairSchedulingPolicy,
) -> tuple[int, int]:
    """有界跨批次虚拟服务计数递推（SSOT，供纯规划局部仿真与提交后权威记账复用）。

    返回 `(evicted_tenants, evicted_owners)`：
    - 无竞争（单租户/单用户）时清零，防止空载租户囤积历史额度；
    - 多方竞争时按活跃集合最小值归零防漂移，并受 `max_service_credit` 上限约束；
    - 超过 `max_tracked_tenants` / `max_tracked_owners` 时，优先淘汰非活跃且服务量最小的
      最久未使用条目，其次淘汰活跃集中非当前项的服务量最小条目，避免高负载租户欠账被误清。
    """
    max_credit = policy.max_service_credit
    evicted_tenants = 0
    if len(active_tids) <= 1:
        tenant_vservice.pop(tid, None)
    else:
        prev_val = tenant_vservice.pop(tid, 0)
        tenant_vservice[tid] = min(max_credit, prev_val + 1)
        min_tenant_val = min(tenant_vservice.get(active_tid, 0) for active_tid in active_tids)
        if min_tenant_val > 0:
            for key in list(tenant_vservice.keys()):
                updated = tenant_vservice[key] - min_tenant_val
                if updated > 0:
                    tenant_vservice[key] = updated
                else:
                    del tenant_vservice[key]
        overflow_t = len(tenant_vservice) - policy.max_tracked_tenants
        if overflow_t > 0:
            order_idx = {key: idx for idx, key in enumerate(tenant_vservice.keys())}
            inactive_t = sorted(
                (k for k in tenant_vservice if k not in active_tids),
                key=lambda k: (tenant_vservice[k], order_idx[k]),
            )
            victims_t = list(inactive_t)
            if len(victims_t) < overflow_t:
                active_other_t = sorted(
                    (k for k in tenant_vservice if k in active_tids and k != tid),
                    key=lambda k: (tenant_vservice[k], order_idx[k]),
                )
                victims_t.extend(active_other_t)
            for key in victims_t[:overflow_t]:
                if tenant_vservice.pop(key, None) is not None:
                    evicted_tenants += 1

    owner_key = (tid, oid)
    evicted_owners = 0
    if len(active_oids_for_tid) <= 1:
        owner_vservice.pop(owner_key, None)
    else:
        prev_owner_val = owner_vservice.pop(owner_key, 0)
        owner_vservice[owner_key] = min(max_credit, prev_owner_val + 1)
        min_owner_val = min(owner_vservice.get((tid, active_oid), 0) for active_oid in active_oids_for_tid)
        if min_owner_val > 0:
            for key in [k for k in owner_vservice if k[0] == tid]:
                updated = owner_vservice[key] - min_owner_val
                if updated > 0:
                    owner_vservice[key] = updated
                else:
                    del owner_vservice[key]
        overflow_o = len(owner_vservice) - policy.max_tracked_owners
        if overflow_o > 0:
            order_idx_o = {key: idx for idx, key in enumerate(owner_vservice.keys())}
            active_owner_keys = {(tid, active_oid) for active_oid in active_oids_for_tid}
            inactive_o = sorted(
                (k for k in owner_vservice if k not in active_owner_keys),
                key=lambda k: (owner_vservice[k], order_idx_o[k]),
            )
            victims_o = list(inactive_o)
            if len(victims_o) < overflow_o:
                active_other_o = sorted(
                    (k for k in owner_vservice if k in active_owner_keys and k != owner_key),
                    key=lambda k: (owner_vservice[k], order_idx_o[k]),
                )
                victims_o.extend(active_other_o)
            for key in victims_o[:overflow_o]:
                if owner_vservice.pop(key, None) is not None:
                    evicted_owners += 1

    return evicted_tenants, evicted_owners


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


def _normalize_naive_shanghai(value: datetime | None, fallback: datetime) -> datetime:
    if value is None:
        return fallback
    normalized = shanghai_datetime(value, naive=True)
    return normalized if normalized is not None else fallback


def _eligible_since(row: object, *, fallback: datetime) -> datetime:
    """提取候选任务开始具备调度资格的时间戳（INTERRUPTED 审批恢复使用 update_time，QUEUED 使用 create_time）。"""
    state = getattr(row, "state", None)
    if state == RunState.INTERRUPTED:
        ts = getattr(row, "update_time", None) or getattr(row, "create_time", None)
    else:
        ts = getattr(row, "create_time", None)
    return _normalize_naive_shanghai(ts, fallback)


def _effective_priority_tier(
    row: object,
    *,
    now: datetime,
    policy: FairSchedulingPolicy,
) -> tuple[int, int, datetime]:
    """基于等待时长动态计算老化后的有效优先级层，返回 (effective_tier, base_tier, eligible_since)。"""
    base_tier = _priority_tier(row)
    eligible = _eligible_since(row, fallback=now)
    wait_seconds = max(0.0, (now - eligible).total_seconds())
    promotions = int(wait_seconds // policy.aging_step_seconds)
    effective_tier = max(0, base_tier - promotions)
    return effective_tier, base_tier, eligible


def _high_priority_predicate() -> ColumnElement[bool]:
    """与 _priority_tier <= 1（handoff / P0_INTERACTIVE）保持 SSOT 对齐的 SQL 过滤谓词。"""
    return or_(
        AgentRun.handoff_from_run_id.is_not(None),
        AgentRun.trigger_source == RunTriggerSource.HANDOFF.value,
        and_(
            AgentRun.automation_id.is_(None),
            AgentRun.execution_mode != RunExecutionMode.BACKGROUND.value,
            AgentRun.trigger_source.not_in(_LOWER_SQL_TRIGGER_SOURCES),
            or_(
                AgentRun.parent_run_id.is_(None),
                AgentRun.trigger_source == RunTriggerSource.USER_DIRECT.value,
            ),
        ),
    )


def _lower_priority_predicate() -> ColumnElement[bool]:
    """与 _priority_tier >= 2（P1_SYNC_SUBAGENT / P2_BACKGROUND）保持 SSOT 对齐的 SQL 过滤谓词。"""
    return and_(
        AgentRun.handoff_from_run_id.is_(None),
        AgentRun.trigger_source != RunTriggerSource.HANDOFF.value,
        or_(
            AgentRun.automation_id.is_not(None),
            AgentRun.execution_mode == RunExecutionMode.BACKGROUND.value,
            AgentRun.trigger_source.in_(_LOWER_SQL_TRIGGER_SOURCES),
            and_(
                AgentRun.parent_run_id.is_not(None),
                AgentRun.trigger_source != RunTriggerSource.USER_DIRECT.value,
            ),
        ),
    )


def _background_priority_predicate() -> ColumnElement[bool]:
    """与 _priority_tier == 3（P2_BACKGROUND）保持 SSOT 对齐的 SQL 过滤谓词。"""
    return and_(
        AgentRun.handoff_from_run_id.is_(None),
        AgentRun.trigger_source != RunTriggerSource.HANDOFF.value,
        or_(
            AgentRun.automation_id.is_not(None),
            AgentRun.execution_mode == RunExecutionMode.BACKGROUND.value,
            AgentRun.trigger_source.in_(_BACKGROUND_SQL_TRIGGER_SOURCES),
        ),
    )


class DatabaseRunQueue:
    """基于索引 (state, create_time, id) 与 FOR UPDATE SKIP LOCKED 的单事务原子批量认领队列。

    并发、规划/记账分离与锁序边界：
    1. **规划与记账彻底分离**：
       - Phase 1（`_plan_claim_candidates` / `_fair_select_candidates`）是 100% 无副作用纯规划函数，
         运行在只读无锁会话中，仅在局部副本上模拟批内多槽 `tier_wait_streak` 与 `vservice` 递推，
         绝不修改 `self._tier_wait_streak`、`self._tenant_vservice`、`self._owner_vservice`，
         并同时为每个目标槽位带出按公平序排列的同层备选候选序列。
       - Phase 2（权威认领短事务）在开始任何 `AgentRun` 行锁前，按全局自顶向下锁序
         （SPACE -> SESSION -> DELEGATION，同层按稳定 ID 排序）统一预取主/备候选涉及的全部容器锁，
         杜绝锁序反转死锁；随后按槽位顺序在 `SAVEPOINT` 内逐一尝试主选与同层备选（保底低优饥饿槽
         严禁被非饥饿高优任务同批抢占），直至填满 `limit` 或备选耗尽。
       - **仅在 Phase 2 数据库事务成功提交后**，才通过 `_apply_committed_claim_accounting` 依据
         `claimed` 列表中的实际成功认领结果同步更新 `self._tier_wait_streak`、`self._record_vservice`
         与实际服务指标；任何候选锁冲突、取消、过期、容量满或事务回滚只计入冲突/回滚统计，
         绝不消耗承诺的低优份额、绝不给租户记入虚假服务量。
    2. **单进程有界状态与跨进程/重启冷启动收敛**：
       - 进程内调度状态（`_tier_wait_streak`、`_tenant_vservice`、`_owner_vservice`、指标）均严格有界
         （受 `max_tracked_tenants` / `max_tracked_owners` / `max_service_credit` 约束），仅在同步
         提交后方法内原地更新（无 `await` 挂起点），在单事件循环下天然原子。
       - 跨多 Worker 进程及 Worker 重启冷启动场景下，依靠数据库权威时间戳（180s/档等待老化，P2 至多 540s
         晋升 Tier 0）与全局 `RUNNING` 在途负载快照实现无中心公平收敛。
    """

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
        self._tier_wait_streak: dict[int, int] = {1: 0, 2: 0, 3: 0}
        self._tenant_vservice: dict[int, int] = {}
        self._owner_vservice: dict[tuple[int, int], int] = {}
        self._metrics_batches_attempted: int = 0
        self._metrics_candidates_scanned_total: int = 0
        self._metrics_candidates_planned_total: int = 0
        self._metrics_claimed_total: int = 0
        self._metrics_conflict_skips_total: int = 0
        self._metrics_tx_rollbacks_total: int = 0
        self._metrics_claimed_by_effective_tier: dict[int, int] = {0: 0, 1: 0, 2: 0, 3: 0}
        self._metrics_claimed_by_base_tier: dict[int, int] = {0: 0, 1: 0, 2: 0, 3: 0}
        self._metrics_claimed_by_tenant: dict[int, int] = {}
        self._metrics_vservice_tenant_evictions_total: int = 0
        self._metrics_vservice_owner_evictions_total: int = 0

    @property
    def policy(self) -> FairSchedulingPolicy:
        return self._policy

    def metrics_snapshot(self) -> FairSchedulingMetricsSnapshot:
        """返回当前队列的只读可观测统计快照（防外部意外修改内部状态）。"""
        return FairSchedulingMetricsSnapshot(
            batches_attempted=self._metrics_batches_attempted,
            candidates_scanned_total=self._metrics_candidates_scanned_total,
            candidates_planned_total=self._metrics_candidates_planned_total,
            claimed_total=self._metrics_claimed_total,
            conflict_skips_total=self._metrics_conflict_skips_total,
            tx_rollbacks_total=self._metrics_tx_rollbacks_total,
            claimed_by_effective_tier=dict(self._metrics_claimed_by_effective_tier),
            claimed_by_base_tier=dict(self._metrics_claimed_by_base_tier),
            claimed_by_tenant=dict(self._metrics_claimed_by_tenant),
            tier_wait_streak=dict(self._tier_wait_streak),
            tracked_tenant_vservice=dict(self._tenant_vservice),
            tracked_owner_vservice_count=len(self._owner_vservice),
            vservice_tenant_evictions_total=self._metrics_vservice_tenant_evictions_total,
            vservice_owner_evictions_total=self._metrics_vservice_owner_evictions_total,
        )

    def _now(self) -> datetime:
        fallback = shanghai_now(naive=True)
        return _normalize_naive_shanghai(self._clock(), fallback)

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
            AgentRun.update_time,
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
        """按索引扫描候选行；仅当首轮扫描打满 scan_limit 时触发有界高优/低优/跨租户补扫，杜绝任何方向洪峰遮蔽。"""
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
        probe_limit = max(target_limit * 2, 16)

        async def _probe_extra(extra_predicate: ColumnElement[bool]) -> list:
            rows = list(
                (
                    await db.execute(
                        self._build_state_query(
                            db,
                            state_predicate,
                            limit=probe_limit,
                            exclude_ids=combined_exclude,
                            blocked_predicates=blocked_predicates,
                            for_update=False,
                            extra_predicates=(extra_predicate,),
                        ),
                    )
                ).all()
            )
            for row in rows:
                if row.id not in seen_ids:
                    seen_ids.add(row.id)
                    combined_exclude.add(row.id)
                    merged.append(row)
            return rows

        # 1. 若首轮被低优任务（P1/P2）填满，补扫 handoff / P0 交互任务，防止后台洪峰遮蔽交互请求。
        if sum(1 for row in merged if _priority_tier(row) <= 1) < target_limit:
            await _probe_extra(_high_priority_predicate())

        # 2. 若首轮被高优交互/转交洪峰填满，补扫最老的低优候选（P1/P2）与 P2 后台候选，确保老化晋升与保底配额可见。
        if sum(1 for row in merged if _priority_tier(row) >= 2) < target_limit:
            await _probe_extra(_lower_priority_predicate())
        if sum(1 for row in merged if _priority_tier(row) == 3) < target_limit:
            await _probe_extra(_background_priority_predicate())

        # 3. 若首轮被单一或少数租户洪峰填满，按 tenant_id NOT IN 补扫其他租户的最老队头任务。
        seen_tenants = {int(getattr(row, "tenant_id", 1) or 1) for row in merged}
        for _ in range(self._policy.max_tenant_backlog_probes):
            extra_tenant_rows = await _probe_extra(AgentRun.tenant_id.not_in(sorted(seen_tenants)))
            if not extra_tenant_rows:
                break
            for row in extra_tenant_rows:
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

    def _record_vservice(
        self,
        tid: int,
        oid: int,
        *,
        active_tids: set[int],
        active_oids_for_tid: set[int],
    ) -> None:
        """在事务成功提交后更新有界跨批次虚拟服务计数，并统计超容量淘汰次数。"""
        evicted_t, evicted_o = _advance_vservice(
            self._tenant_vservice,
            self._owner_vservice,
            tid=tid,
            oid=oid,
            active_tids=active_tids,
            active_oids_for_tid=active_oids_for_tid,
            policy=self._policy,
        )
        self._metrics_vservice_tenant_evictions_total += evicted_t
        self._metrics_vservice_owner_evictions_total += evicted_o

    def _score_row(self, row: Any, *, now_dt: datetime) -> _ScoredCandidate:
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
        effective_tier, base_tier, eligible_since = _effective_priority_tier(
            row,
            now=now_dt,
            policy=self._policy,
        )
        tid = int(getattr(row, "tenant_id", 1) or 1)
        oid = int(getattr(row, "owner_id", 0) or 0)
        return _ScoredCandidate(
            row=row,
            effective_tier=effective_tier,
            base_tier=base_tier,
            eligible_since=eligible_since,
            tid=tid,
            oid=oid,
            ckey=ckey,
        )

    def _apply_committed_claim_accounting(
        self,
        claimed_candidates: Sequence[_ScoredCandidate],
        *,
        pool_candidates: Sequence[_ScoredCandidate],
    ) -> None:
        """严格基于 Phase 2 事务已提交的实际认领结果更新保底连续计数、虚拟服务账本与可观测指标。"""
        if not claimed_candidates:
            return

        tier_counts: dict[int, int] = {}
        tenant_counts: dict[int, int] = {}
        owner_counts: dict[tuple[int, int], int] = {}
        remaining_pool_ids: set[str] = set()
        for cand in pool_candidates:
            rid = str(cand.row.id)
            if rid in remaining_pool_ids:
                continue
            remaining_pool_ids.add(rid)
            tier_counts[cand.effective_tier] = tier_counts.get(cand.effective_tier, 0) + 1
            tenant_counts[cand.tid] = tenant_counts.get(cand.tid, 0) + 1
            owner_key = (cand.tid, cand.oid)
            owner_counts[owner_key] = owner_counts.get(owner_key, 0) + 1

        for picked in claimed_candidates:
            active_tiers = {t for t, cnt in tier_counts.items() if cnt > 0}
            active_tiers.add(picked.effective_tier)
            for tier_idx in (1, 2, 3):
                if tier_idx not in active_tiers:
                    self._tier_wait_streak[tier_idx] = 0

            active_tids = {tid for tid, cnt in tenant_counts.items() if cnt > 0}
            active_tids.add(picked.tid)
            active_oids_for_tid = {
                oid for (t, oid), cnt in owner_counts.items() if t == picked.tid and cnt > 0
            }
            active_oids_for_tid.add(picked.oid)

            picked_id = str(picked.row.id)
            if picked_id in remaining_pool_ids:
                remaining_pool_ids.remove(picked_id)
                tier_counts[picked.effective_tier] = max(0, tier_counts.get(picked.effective_tier, 0) - 1)
                tenant_counts[picked.tid] = max(0, tenant_counts.get(picked.tid, 0) - 1)
                owner_key = (picked.tid, picked.oid)
                owner_counts[owner_key] = max(0, owner_counts.get(owner_key, 0) - 1)

            remaining_tiers = {t for t, cnt in tier_counts.items() if cnt > 0}
            chosen_tier = picked.effective_tier
            for tier_idx in (1, 2, 3):
                if tier_idx == chosen_tier:
                    self._tier_wait_streak[tier_idx] = 0
                elif tier_idx > chosen_tier and tier_idx in remaining_tiers:
                    self._tier_wait_streak[tier_idx] = min(
                        self._policy.background_min_share_interval,
                        self._tier_wait_streak.get(tier_idx, 0) + 1,
                    )
                elif tier_idx not in remaining_tiers:
                    self._tier_wait_streak[tier_idx] = 0

            self._record_vservice(
                picked.tid,
                picked.oid,
                active_tids=active_tids,
                active_oids_for_tid=active_oids_for_tid,
            )

            self._metrics_claimed_total += 1
            self._metrics_claimed_by_effective_tier[chosen_tier] = (
                self._metrics_claimed_by_effective_tier.get(chosen_tier, 0) + 1
            )
            self._metrics_claimed_by_base_tier[picked.base_tier] = (
                self._metrics_claimed_by_base_tier.get(picked.base_tier, 0) + 1
            )
            prev_tenant_claimed = self._metrics_claimed_by_tenant.pop(picked.tid, 0)
            self._metrics_claimed_by_tenant[picked.tid] = prev_tenant_claimed + 1
            while len(self._metrics_claimed_by_tenant) > self._policy.max_tracked_tenants:
                oldest_tid = next(iter(self._metrics_claimed_by_tenant))
                del self._metrics_claimed_by_tenant[oldest_tid]

    def record_committed_claims(
        self,
        claimed_rows: Sequence[Any],
        *,
        pool_rows: Sequence[Any],
        now: datetime | None = None,
    ) -> None:
        """基于已提交的真实认领行更新公平调度状态（供白盒验证或自定义事务外显式记账复用同一 SSOT）。"""
        if not claimed_rows:
            return
        now_dt = _normalize_naive_shanghai(now, self._now()) if now is not None else self._now()
        scored_pool = [
            row if isinstance(row, _ScoredCandidate) else self._score_row(row, now_dt=now_dt)
            for row in pool_rows
        ]
        by_id = {str(item.row.id): item for item in scored_pool}
        scored_claimed = [
            row
            if isinstance(row, _ScoredCandidate)
            else by_id.get(str(row.id), self._score_row(row, now_dt=now_dt))
            for row in claimed_rows
        ]
        self._apply_committed_claim_accounting(scored_claimed, pool_candidates=scored_pool)

    def _plan_claim_candidates(
        self,
        rows: Sequence,
        limit: int,
        *,
        running_load: RunningLoadSnapshot | None = None,
        now: datetime | None = None,
    ) -> _ClaimCandidatePlan:
        """100% 无副作用纯规划函数：在局部副本上模拟批内多槽递推，为每个目标槽位生成同层主/备公平候选序列。"""
        if not rows or limit <= 0:
            return _ClaimCandidatePlan(slots=(), overflow_candidates=(), scored_pool=())

        now_dt = _normalize_naive_shanghai(now, self._now()) if now is not None else self._now()
        base_load = running_load or RunningLoadSnapshot()
        tenant_load: dict[int, int] = dict(base_load.by_tenant)
        owner_load: dict[tuple[int, int], int] = dict(base_load.by_owner)
        container_load: dict[str, int] = dict(base_load.by_container)
        container_queued_cap_used: dict[str, int] = dict(base_load.by_container)
        cap_per_container = self._max_parallel_subagents

        # 严格在局部副本上模拟批内多槽 streak 与 vservice 递推，绝不触碰 self.* 状态
        sim_tier_wait_streak: dict[int, int] = dict(self._tier_wait_streak)
        sim_tenant_vservice: dict[int, int] = dict(self._tenant_vservice)
        sim_owner_vservice: dict[tuple[int, int], int] = dict(self._owner_vservice)

        scored_pool: list[_ScoredCandidate] = []
        scored_by_tier: dict[int, list[_ScoredCandidate]] = {0: [], 1: [], 2: [], 3: []}
        for row in rows:
            cand = self._score_row(row, now_dt=now_dt)
            if cand.ckey and row.state == RunState.QUEUED and container_queued_cap_used.get(cand.ckey, 0) >= cap_per_container:
                continue
            scored_pool.append(cand)
            scored_by_tier[cand.effective_tier].append(cand)

        # 构建四级有效优先级层次桶：effective_tier -> tenant_id -> owner_id -> container_key -> deque[_ScoredCandidate]
        hierarchies: dict[int, dict[int, dict[int, dict[str, deque[_ScoredCandidate]]]]] = {}
        for tier in (0, 1, 2, 3):
            group = scored_by_tier[tier]
            if not group:
                continue
            group.sort(key=lambda c: (c.eligible_since, c.row.create_time, c.row.id))
            tier_map: dict[int, dict[int, dict[str, deque[_ScoredCandidate]]]] = {}
            for cand in group:
                tier_map.setdefault(cand.tid, {}).setdefault(cand.oid, {}).setdefault(cand.ckey, deque()).append(cand)
            hierarchies[tier] = tier_map

        def _prune_capped_container(ckey: str) -> None:
            if not ckey or container_queued_cap_used.get(ckey, 0) < cap_per_container:
                return
            for tier_key in list(hierarchies.keys()):
                tier_map = hierarchies[tier_key]
                for tid_key in list(tier_map.keys()):
                    owners = tier_map[tid_key]
                    for oid_key in list(owners.keys()):
                        containers = owners[oid_key]
                        q = containers.get(ckey)
                        if not q:
                            continue
                        kept = deque(item for item in q if item.row.state != RunState.QUEUED)
                        if kept:
                            containers[ckey] = kept
                        else:
                            del containers[ckey]
                            if not containers:
                                del owners[oid_key]
                            if not owners:
                                del tier_map[tid_key]
                if not tier_map:
                    del hierarchies[tier_key]

        def _rank_tier_candidates(tier: int, *, max_items: int) -> list[_ScoredCandidate]:
            """按当前局部负载/虚拟服务排定同层公平序（不修改任何负载计数，保证主选失败时顺延仍优先欠账更低的租户）。"""
            tier_map = hierarchies.get(tier)
            if not tier_map or max_items <= 0:
                return []

            per_tenant_queues: dict[int, deque[_ScoredCandidate]] = {}
            tenant_keys: dict[int, tuple[int, int, tuple[Any, ...]]] = {}
            for tid, owners_map in tier_map.items():
                ordered_oids = sorted(
                    owners_map,
                    key=lambda oid: (
                        owner_load.get((tid, oid), 0),
                        sim_owner_vservice.get((tid, oid), 0),
                        min((q[0].eligible_since, q[0].row.create_time, q[0].row.id) for q in owners_map[oid].values()),
                    ),
                )
                tenant_items: deque[_ScoredCandidate] = deque()
                for oid in ordered_oids:
                    containers_map = owners_map[oid]
                    ordered_ckeys = sorted(
                        containers_map,
                        key=lambda ckey: (
                            container_load.get(ckey, 0) if ckey else 0,
                            containers_map[ckey][0].eligible_since,
                            containers_map[ckey][0].row.create_time,
                            containers_map[ckey][0].row.id,
                        ),
                    )
                    for ckey in ordered_ckeys:
                        tenant_items.extend(containers_map[ckey])
                if tenant_items:
                    per_tenant_queues[tid] = tenant_items
                    tenant_keys[tid] = (
                        tenant_load.get(tid, 0),
                        sim_tenant_vservice.get(tid, 0),
                        min(
                            (q[0].eligible_since, q[0].row.create_time, q[0].row.id)
                            for owners in owners_map.values()
                            for q in owners.values()
                        ),
                    )

            ordered_tids = sorted(per_tenant_queues, key=lambda tid: tenant_keys[tid])
            ranked: list[_ScoredCandidate] = []
            # 第一轮：按 (tenant_load, vservice) 升序分组，同组内跨租户轮转，每租户先取至多 2 条备选，
            # 既保证同租户 BG-1 冲突时紧邻顺延 BG-2，又防止单租户受并发上限拦截时霸占全部备选席位遮蔽其他租户。
            idx = 0
            while idx < len(ordered_tids) and len(ranked) < max_items:
                grp_key = (tenant_keys[ordered_tids[idx]][0], tenant_keys[ordered_tids[idx]][1])
                grp_tids: list[int] = []
                while idx < len(ordered_tids) and (tenant_keys[ordered_tids[idx]][0], tenant_keys[ordered_tids[idx]][1]) == grp_key:
                    grp_tids.append(ordered_tids[idx])
                    idx += 1
                for _ in range(2):
                    for tid in grp_tids:
                        q = per_tenant_queues[tid]
                        if q:
                            ranked.append(q.popleft())
                            if len(ranked) >= max_items:
                                return ranked

            # 第二轮：按相同公平序补齐剩余同层备选直至达到 max_items
            for tid in ordered_tids:
                q = per_tenant_queues[tid]
                while q and len(ranked) < max_items:
                    ranked.append(q.popleft())
            return ranked

        def _pop_from_tier(tier: int) -> _ScoredCandidate:
            tier_map = hierarchies[tier]
            best_tid = min(
                tier_map,
                key=lambda tid: (
                    tenant_load.get(tid, 0),
                    sim_tenant_vservice.get(tid, 0),
                    min(
                        (q[0].eligible_since, q[0].row.create_time, q[0].row.id)
                        for owners in tier_map[tid].values()
                        for q in owners.values()
                    ),
                ),
            )
            owners_map = tier_map[best_tid]
            best_oid = min(
                owners_map,
                key=lambda oid: (
                    owner_load.get((best_tid, oid), 0),
                    sim_owner_vservice.get((best_tid, oid), 0),
                    min((q[0].eligible_since, q[0].row.create_time, q[0].row.id) for q in owners_map[oid].values()),
                ),
            )
            containers_map = owners_map[best_oid]
            best_ckey = min(
                containers_map,
                key=lambda ckey: (
                    container_load.get(ckey, 0) if ckey else 0,
                    containers_map[ckey][0].eligible_since,
                    containers_map[ckey][0].row.create_time,
                    containers_map[ckey][0].row.id,
                ),
            )
            queue = containers_map[best_ckey]
            picked = queue.popleft()
            if not queue:
                del containers_map[best_ckey]
                if not containers_map:
                    del owners_map[best_oid]
                if not owners_map:
                    del tier_map[best_tid]
                if not tier_map:
                    del hierarchies[tier]
            return picked

        planned_slots: list[_PlannedSlot] = []
        max_slot_candidates = max(limit * 4, 16)
        share_threshold = self._policy.background_min_share_interval - 1

        while len(planned_slots) < limit and hierarchies:
            active_tiers = set(hierarchies.keys())
            for tier_idx in (1, 2, 3):
                if tier_idx not in active_tiers:
                    sim_tier_wait_streak[tier_idx] = 0

            active_tids = {tid for tier_map in hierarchies.values() for tid in tier_map}
            starving_tiers = [
                tier_idx
                for tier_idx in active_tiers
                if tier_idx > 0 and sim_tier_wait_streak.get(tier_idx, 0) >= share_threshold
            ]
            if starving_tiers:
                ordered_starving = sorted(starving_tiers, key=lambda t: (sim_tier_wait_streak[t], -t), reverse=True)
                chosen_tier = ordered_starving[0]
                is_starving = True
            else:
                ordered_starving = []
                chosen_tier = min(active_tiers)
                is_starving = False

            # 先从当前 hierarchies 快照提取该槽位完整同层主/备序列（包含被容器配额剪枝前的同容器备选，
            # 以便主选若因取消失败时同容器内后续合格子代理仍可顺延认领）
            slot_ranked = _rank_tier_candidates(chosen_tier, max_items=max_slot_candidates)
            if is_starving and len(ordered_starving) > 1 and len(slot_ranked) < max_slot_candidates:
                for extra_starving_tier in ordered_starving[1:]:
                    remaining_cap = max_slot_candidates - len(slot_ranked)
                    if remaining_cap <= 0:
                        break
                    slot_ranked.extend(_rank_tier_candidates(extra_starving_tier, max_items=remaining_cap))

            picked = _pop_from_tier(chosen_tier)
            # 确保首项与 _pop_from_tier 绝对一致，其余同层备选去重顺延
            dedup_slot_candidates: list[_ScoredCandidate] = [picked]
            seen_slot_ids: set[str] = {str(picked.row.id)}
            for cand in slot_ranked:
                cid = str(cand.row.id)
                if cid not in seen_slot_ids:
                    seen_slot_ids.add(cid)
                    dedup_slot_candidates.append(cand)

            planned_slots.append(
                _PlannedSlot(
                    chosen_tier=chosen_tier,
                    is_starving=is_starving,
                    candidates=tuple(dedup_slot_candidates),
                )
            )

            active_oids_for_tid = {
                oid
                for tier_map in hierarchies.values()
                if picked.tid in tier_map
                for oid in tier_map[picked.tid]
            }
            active_oids_for_tid.add(picked.oid)

            tenant_load[picked.tid] = tenant_load.get(picked.tid, 0) + 1
            owner_load[(picked.tid, picked.oid)] = owner_load.get((picked.tid, picked.oid), 0) + 1
            if picked.ckey:
                container_load[picked.ckey] = container_load.get(picked.ckey, 0) + 1
                if picked.row.state == RunState.QUEUED:
                    container_queued_cap_used[picked.ckey] = container_queued_cap_used.get(picked.ckey, 0) + 1
                    _prune_capped_container(picked.ckey)

            for tier_idx in (1, 2, 3):
                if tier_idx == chosen_tier:
                    sim_tier_wait_streak[tier_idx] = 0
                elif tier_idx > chosen_tier and tier_idx in hierarchies:
                    sim_tier_wait_streak[tier_idx] = min(
                        self._policy.background_min_share_interval,
                        sim_tier_wait_streak.get(tier_idx, 0) + 1,
                    )
                elif tier_idx not in hierarchies:
                    sim_tier_wait_streak[tier_idx] = 0

            _advance_vservice(
                sim_tenant_vservice,
                sim_owner_vservice,
                tid=picked.tid,
                oid=picked.oid,
                active_tids=active_tids,
                active_oids_for_tid=active_oids_for_tid,
                policy=self._policy,
            )

        # 为非饥饿槽位构造跨层溢出备选序列（按有效优先级层由高到低 + 同层公平序），用于主层全部冲突时填满吞吐
        overflow: list[_ScoredCandidate] = []
        overflow_seen: set[str] = set()
        max_overflow = max(limit * 4, 16)
        for tier in sorted(hierarchies.keys()):
            if len(overflow) >= max_overflow:
                break
            for cand in _rank_tier_candidates(tier, max_items=max_overflow - len(overflow)):
                cid = str(cand.row.id)
                if cid not in overflow_seen:
                    overflow_seen.add(cid)
                    overflow.append(cand)

        return _ClaimCandidatePlan(
            slots=tuple(planned_slots),
            overflow_candidates=tuple(overflow),
            scored_pool=tuple(scored_pool),
        )

    def _fair_select_candidates(
        self,
        rows: Sequence,
        limit: int,
        *,
        running_load: RunningLoadSnapshot | None = None,
        now: datetime | None = None,
    ) -> list:
        """等待老化动态晋升 + 低优保底配额 + 跨层级统一公平调度的 100% 无副作用纯规划入口。"""
        plan = self._plan_claim_candidates(rows, limit, running_load=running_load, now=now)
        return [slot.candidates[0].row for slot in plan.slots]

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
        """两阶段原子批量认领：Phase 1 无锁纯规划主/备槽位；Phase 2 短事务按锁序预取容器锁并 SAVEPOINT 顺延；提交后按实际结果记账。"""
        if limit <= 0:
            return []
        now = self._now()
        blocked_predicates = self._blocked_predicates()
        scan_limit = min(max(limit * 3, limit + 8), 200)
        queued_predicate = and_(
            AgentRun.state == RunState.QUEUED,
            or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now),
        )
        self._metrics_batches_attempted += 1
        claimed: list[ClaimedRun] = []
        signals = PostCommitSignals()
        with system_cross_tenant_scope("worker_claim_batch"):
            # Phase 1（无锁只读纯规划）：扫描候选与公平排序均不持有 yp_agent_run 行锁，也绝不修改队列公平计数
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
                self._metrics_candidates_scanned_total += len(pool)
                if not pool:
                    return []
                running_load = await self._load_running_load(ro_db)
                plan = self._plan_claim_candidates(pool, limit, running_load=running_load, now=now)

            self._metrics_candidates_planned_total += len(plan.slots)
            if not plan.slots:
                return []

            # Phase 2（1B 权威认领短事务）：收集全部主/备候选容器锁，按全局自顶向下锁序预取后再逐槽 SAVEPOINT 顺延尝试
            lock_candidates: dict[str, _ScoredCandidate] = {}
            for slot in plan.slots:
                for cand in slot.candidates:
                    lock_candidates.setdefault(str(cand.row.id), cand)
            for cand in plan.overflow_candidates:
                lock_candidates.setdefault(str(cand.row.id), cand)
            container_keys = [cand.ckey for cand in lock_candidates.values() if cand.ckey]

            claimed_pairs: list[tuple[ClaimedRun, _ScoredCandidate]] = []
            conflict_skips = 0
            try:
                async with self._sessions.begin() as db:
                    if container_keys:
                        await self._acquire_pg_subagent_locks(db, container_keys)
                    effective_lease_seconds = (
                        lease_seconds
                        if lease_seconds is not None
                        else (WorkerSettings().fallback_lease_seconds if worker_id is None else None)
                    )
                    attempted_ids: set[str] = set()
                    actual_container_queued_used = dict(running_load.by_container)
                    cap_per_container = self._max_parallel_subagents

                    async def _try_claim(cand: _ScoredCandidate) -> bool:
                        nonlocal conflict_skips
                        rid = str(cand.row.id)
                        if rid in attempted_ids:
                            return False
                        if cand.ckey and cand.row.state == RunState.QUEUED:
                            if actual_container_queued_used.get(cand.ckey, 0) >= cap_per_container:
                                return False
                        attempted_ids.add(rid)
                        is_resume = cand.row.state == RunState.INTERRUPTED
                        try:
                            async with db.begin_nested():
                                claim_fn = resume_interrupted_run if is_resume else claim_run
                                run = await claim_fn(
                                    db,
                                    rid,
                                    worker_id=worker_id,
                                    lease_seconds=effective_lease_seconds,
                                )
                        except (RunConflictError, RunNotFoundError, IntegrityError):
                            conflict_skips += 1
                            return False
                        claimed_pairs.append((ClaimedRun(run=run, resumed=is_resume), cand))
                        if cand.ckey and cand.row.state == RunState.QUEUED:
                            actual_container_queued_used[cand.ckey] = actual_container_queued_used.get(cand.ckey, 0) + 1
                        return True

                    non_starving_unfilled = 0
                    for slot in plan.slots:
                        if len(claimed_pairs) >= limit:
                            break
                        slot_filled = False
                        for cand in slot.candidates:
                            if await _try_claim(cand):
                                slot_filled = True
                                break
                        if not slot_filled and not slot.is_starving:
                            non_starving_unfilled += 1

                    # 仅非饥饿槽位允许跨层溢出顺延，保底低优饥饿槽若本批同层备选全数冲突则留空交由下批重扫兑现，绝不被高优同批抢占
                    if non_starving_unfilled > 0 and len(claimed_pairs) < limit:
                        for cand in plan.overflow_candidates:
                            if non_starving_unfilled <= 0 or len(claimed_pairs) >= limit:
                                break
                            if await _try_claim(cand):
                                non_starving_unfilled -= 1

                    signals = pop_post_commit_signals(db)
            except BaseException:
                self._metrics_tx_rollbacks_total += 1
                self._metrics_conflict_skips_total += conflict_skips
                raise

            # 仅在 Phase 2 数据库事务成功提交后，依据实际成功认领的 claimed 列表更新公平状态与实际服务指标
            self._metrics_conflict_skips_total += conflict_skips
            claimed = [pair[0] for pair in claimed_pairs]
            committed_candidates = [pair[1] for pair in claimed_pairs]
            if committed_candidates:
                self._apply_committed_claim_accounting(
                    committed_candidates,
                    pool_candidates=plan.scored_pool,
                )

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
    policy: FairSchedulingPolicy | None = None,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
    redis_enabled: bool = False,
) -> ClaimedRun | None:
    batch = await DatabaseRunQueue(
        sessions,
        max_parallel_subagents=max_parallel_subagents,
        policy=policy,
    ).claim_batch(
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
