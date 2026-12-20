"""原子批量认领队列、多租户三车道层次公平调度策略与批量租约取消观察器。"""

import asyncio
from collections import deque
from collections.abc import Callable, Collection, Mapping, Sequence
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
    - per_tenant_interleave_burst=2：同优先级同负载组内跨租户轮转时单租户单轮连续尝试上限，
      既保证同租户首个冲突紧邻顺延，又防止单租户受并发上限拦截时遮蔽其他租户。
    - scan_multiplier=4 / min_scan_window=32 / max_scan_window=256：Phase 1 无锁扫描与补扫窗口治理参数，
      保证多槽认领及饥饿低优层在并发冲突下仍具备充足同层候选。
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
    per_tenant_interleave_burst: int = 2
    scan_multiplier: int = 4
    min_scan_window: int = 32
    max_scan_window: int = 256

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
        if self.per_tenant_interleave_burst < 1:
            raise ValueError("per_tenant_interleave_burst 必须不小于 1")
        if self.scan_multiplier < 1:
            raise ValueError("scan_multiplier 必须不小于 1")
        if self.min_scan_window < 1:
            raise ValueError("min_scan_window 必须不小于 1")
        if self.max_scan_window < self.min_scan_window:
            raise ValueError("max_scan_window 必须不小于 min_scan_window")

    def resolve_scan_limit(self, target_limit: int) -> int:
        """按策略倍率与窗口上下界计算候选扫描行数上限。"""
        raw = max(int(target_limit) * self.scan_multiplier, self.min_scan_window)
        return min(raw, self.max_scan_window)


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


class _LiveFairScheduler:
    """Phase 2 事务内动态结果驱动的多槽公平调度状态机（仅操作局部工作副本，绝不修改队列实例状态）。"""

    def __init__(
        self,
        scored_pool: Sequence[_ScoredCandidate],
        *,
        running_load: RunningLoadSnapshot,
        tier_wait_streak: Mapping[int, int],
        tenant_vservice: Mapping[int, int],
        owner_vservice: Mapping[tuple[int, int], int],
        max_parallel_subagents: int,
        policy: FairSchedulingPolicy,
    ) -> None:
        self._policy = policy
        self._cap_per_container = max_parallel_subagents
        self.live_streak: dict[int, int] = dict(tier_wait_streak)
        self.live_tenant_vservice: dict[int, int] = dict(tenant_vservice)
        self.live_owner_vservice: dict[tuple[int, int], int] = dict(owner_vservice)
        self.tenant_load: dict[int, int] = dict(running_load.by_tenant)
        self.owner_load: dict[tuple[int, int], int] = dict(running_load.by_owner)
        self.container_load: dict[str, int] = dict(running_load.by_container)
        self.container_queued_cap_used: dict[str, int] = dict(running_load.by_container)
        self.evicted_tenants: int = 0
        self.evicted_owners: int = 0

        scored_by_tier: dict[int, list[_ScoredCandidate]] = {0: [], 1: [], 2: [], 3: []}
        for cand in scored_pool:
            if (
                cand.ckey
                and cand.row.state == RunState.QUEUED
                and self.container_queued_cap_used.get(cand.ckey, 0) >= self._cap_per_container
            ):
                continue
            scored_by_tier[cand.effective_tier].append(cand)

        self.hierarchies: dict[int, dict[int, dict[int, dict[str, deque[_ScoredCandidate]]]]] = {}
        for tier in (0, 1, 2, 3):
            group = scored_by_tier[tier]
            if not group:
                continue
            group.sort(key=lambda c: (c.eligible_since, c.row.create_time, c.row.id))
            tier_map: dict[int, dict[int, dict[str, deque[_ScoredCandidate]]]] = {}
            for cand in group:
                tier_map.setdefault(cand.tid, {}).setdefault(cand.oid, {}).setdefault(cand.ckey, deque()).append(cand)
            self.hierarchies[tier] = tier_map

    def next_target_tier(self) -> tuple[int, bool] | None:
        """基于实时 live_streak 选择下一个目标有效层级，返回 (chosen_tier, is_starving)。"""
        if not self.hierarchies:
            return None
        active_tiers = set(self.hierarchies.keys())
        for tier_idx in (1, 2, 3):
            if tier_idx not in active_tiers:
                self.live_streak[tier_idx] = 0

        share_threshold = self._policy.background_min_share_interval - 1
        starving_tiers = [
            tier_idx
            for tier_idx in active_tiers
            if tier_idx > 0 and self.live_streak.get(tier_idx, 0) >= share_threshold
        ]
        if starving_tiers:
            ordered_starving = sorted(starving_tiers, key=lambda t: (self.live_streak[t], -t), reverse=True)
            return ordered_starving[0], True
        return min(active_tiers), False

    def rank_tier_candidates(self, tier: int) -> list[_ScoredCandidate]:
        """按当前实时负载与虚拟服务排定指定层的全部剩余候选（不截断、不修改计数）。"""
        tier_map = self.hierarchies.get(tier)
        if not tier_map:
            return []

        per_tenant_queues: dict[int, deque[_ScoredCandidate]] = {}
        tenant_keys: dict[int, tuple[int, int, tuple[Any, ...]]] = {}
        for tid, owners_map in tier_map.items():
            ordered_oids = sorted(
                owners_map,
                key=lambda oid: (
                    self.owner_load.get((tid, oid), 0),
                    self.live_owner_vservice.get((tid, oid), 0),
                    min((q[0].eligible_since, q[0].row.create_time, q[0].row.id) for q in owners_map[oid].values()),
                ),
            )
            tenant_items: deque[_ScoredCandidate] = deque()
            for oid in ordered_oids:
                containers_map = owners_map[oid]
                ordered_ckeys = sorted(
                    containers_map,
                    key=lambda ckey: (
                        self.container_load.get(ckey, 0) if ckey else 0,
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
                    self.tenant_load.get(tid, 0),
                    self.live_tenant_vservice.get(tid, 0),
                    min(
                        (q[0].eligible_since, q[0].row.create_time, q[0].row.id)
                        for owners in owners_map.values()
                        for q in owners.values()
                    ),
                )

        ordered_tids = sorted(per_tenant_queues, key=lambda tid: tenant_keys[tid])
        ranked: list[_ScoredCandidate] = []
        interleave_burst = self._policy.per_tenant_interleave_burst

        # 第一轮：按 (tenant_load, vservice) 升序分组，同组内跨租户轮转，每租户先取至多 per_tenant_interleave_burst 条，
        # 既保证同租户首个冲突时紧邻顺延，又防止单租户受并发上限拦截时遮蔽其他租户。
        idx = 0
        while idx < len(ordered_tids):
            grp_key = (tenant_keys[ordered_tids[idx]][0], tenant_keys[ordered_tids[idx]][1])
            grp_tids: list[int] = []
            while idx < len(ordered_tids) and (tenant_keys[ordered_tids[idx]][0], tenant_keys[ordered_tids[idx]][1]) == grp_key:
                grp_tids.append(ordered_tids[idx])
                idx += 1
            for _ in range(interleave_burst):
                for tid in grp_tids:
                    q = per_tenant_queues[tid]
                    if q:
                        ranked.append(q.popleft())

        # 第二轮：按相同公平序补齐该层剩余全部候选（不截断）
        for tid in ordered_tids:
            q = per_tenant_queues[tid]
            while q:
                ranked.append(q.popleft())
        return ranked

    def remove_candidate(self, cand: _ScoredCandidate) -> None:
        """从实时候选桶移除已尝试的候选（无论成功还是冲突）。"""
        tier_map = self.hierarchies.get(cand.effective_tier)
        if not tier_map:
            return
        owners_map = tier_map.get(cand.tid)
        if not owners_map:
            return
        containers_map = owners_map.get(cand.oid)
        if not containers_map:
            return
        q = containers_map.get(cand.ckey)
        if not q:
            return
        target_id = str(cand.row.id)
        kept = deque(item for item in q if str(item.row.id) != target_id)
        if kept:
            containers_map[cand.ckey] = kept
        else:
            del containers_map[cand.ckey]
            if not containers_map:
                del owners_map[cand.oid]
            if not owners_map:
                del tier_map[cand.tid]
            if not tier_map:
                del self.hierarchies[cand.effective_tier]

    def _prune_capped_container(self, ckey: str) -> None:
        if not ckey or self.container_queued_cap_used.get(ckey, 0) < self._cap_per_container:
            return
        for tier_key in list(self.hierarchies.keys()):
            tier_map = self.hierarchies[tier_key]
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
                del self.hierarchies[tier_key]

    def record_claimed(self, picked: _ScoredCandidate) -> None:
        """仅在真实认领成功后推进实时负载、保底连续计数与虚拟服务账本。"""
        active_tids = {tid for tier_map in self.hierarchies.values() for tid in tier_map}
        active_tids.add(picked.tid)
        active_oids_for_tid = {
            oid
            for tier_map in self.hierarchies.values()
            if picked.tid in tier_map
            for oid in tier_map[picked.tid]
        }
        active_oids_for_tid.add(picked.oid)

        self.tenant_load[picked.tid] = self.tenant_load.get(picked.tid, 0) + 1
        self.owner_load[(picked.tid, picked.oid)] = self.owner_load.get((picked.tid, picked.oid), 0) + 1
        if picked.ckey:
            self.container_load[picked.ckey] = self.container_load.get(picked.ckey, 0) + 1
            if picked.row.state == RunState.QUEUED:
                self.container_queued_cap_used[picked.ckey] = self.container_queued_cap_used.get(picked.ckey, 0) + 1
                self._prune_capped_container(picked.ckey)

        chosen_tier = picked.effective_tier
        for tier_idx in (1, 2, 3):
            if tier_idx == chosen_tier:
                self.live_streak[tier_idx] = 0
            elif tier_idx > chosen_tier and tier_idx in self.hierarchies:
                self.live_streak[tier_idx] = min(
                    self._policy.background_min_share_interval,
                    self.live_streak.get(tier_idx, 0) + 1,
                )
            elif tier_idx not in self.hierarchies:
                self.live_streak[tier_idx] = 0

        evicted_t, evicted_o = _advance_vservice(
            self.live_tenant_vservice,
            self.live_owner_vservice,
            tid=picked.tid,
            oid=picked.oid,
            active_tids=active_tids,
            active_oids_for_tid=active_oids_for_tid,
            policy=self._policy,
        )
        self.evicted_tenants += evicted_t
        self.evicted_owners += evicted_o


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

    并发、动态结果驱动调度与锁序边界：
    1. **扫描与动态结果驱动记账分离**：
       - Phase 1（无锁只读扫描与评分）按 `FairSchedulingPolicy` 窗口扫描候选、读取在途负载快照并评分生成
         `scored_pool`，100% 无副作用，绝不修改 `self._tier_wait_streak`、`self._tenant_vservice`、
         `self._owner_vservice`。
       - Phase 2（权威认领短事务）在开始任何 `AgentRun` 行锁前，按全局自顶向下锁序
         （SPACE -> SESSION -> DELEGATION，同层按稳定 ID 排序）统一预取 `scored_pool` 涉及的全部容器锁，
         杜绝锁序反转死锁；随后基于 `_LiveFairScheduler` 工作副本逐槽动态判定 `starving_tiers`，
         对饥饿层遍历该层全部已扫描候选直至真实认领成功或本层耗尽，仅在 `_try_claim` 实际成功后推进
         `live_streak` / `live_vservice` / `live_loads`；若饥饿层本批已扫描候选全部冲突，立即中止本批后续
         槽位，严禁更高优层（如 P0）同批抢占。
       - **仅在 Phase 2 数据库事务成功提交后**，才通过 `_commit_claim_outcome` 将真实认领结果驱动出的
         公平状态与实际服务指标原子落入队列实例；任何候选锁冲突、取消、过期、容量满或事务回滚只计入冲突/
         回滚统计，绝不消耗承诺的低优份额、绝不给租户记入虚假服务量。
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
        probe_limit = self._policy.resolve_scan_limit(target_limit)
        share_threshold = self._policy.background_min_share_interval - 1
        lower_target = (
            probe_limit
            if self._tier_wait_streak.get(2, 0) + target_limit - 1 >= share_threshold
            else target_limit
        )
        bg_target = (
            probe_limit
            if self._tier_wait_streak.get(3, 0) + target_limit - 1 >= share_threshold
            else target_limit
        )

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
        if sum(1 for row in merged if _priority_tier(row) >= 2) < lower_target:
            await _probe_extra(_lower_priority_predicate())
        if sum(1 for row in merged if _priority_tier(row) == 3) < bg_target:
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

    def _score_candidates(
        self,
        rows: Sequence[Any],
        *,
        running_load: RunningLoadSnapshot,
        now_dt: datetime,
    ) -> list[_ScoredCandidate]:
        """无副作用纯评分：将 Phase 1 扫描候选转换为可调度评分池（跳过已满容器的 QUEUED 子代理）。"""
        scored_pool: list[_ScoredCandidate] = []
        seen_ids: set[str] = set()
        cap_per_container = self._max_parallel_subagents
        for row in rows:
            rid = str(row.id)
            if rid in seen_ids:
                continue
            seen_ids.add(rid)
            cand = self._score_row(row, now_dt=now_dt)
            if cand.ckey and row.state == RunState.QUEUED and running_load.by_container.get(cand.ckey, 0) >= cap_per_container:
                continue
            scored_pool.append(cand)
        return scored_pool

    def _commit_claim_outcome(
        self,
        claimed_candidates: Sequence[_ScoredCandidate],
        scheduler: _LiveFairScheduler,
    ) -> None:
        """严格在 Phase 2 事务成功提交后，将真实认领结果驱动的实时公平状态与指标原子落入队列实例。"""
        if not claimed_candidates:
            return
        self._tier_wait_streak = dict(scheduler.live_streak)
        self._tenant_vservice = dict(scheduler.live_tenant_vservice)
        self._owner_vservice = dict(scheduler.live_owner_vservice)
        self._metrics_vservice_tenant_evictions_total += scheduler.evicted_tenants
        self._metrics_vservice_owner_evictions_total += scheduler.evicted_owners

        for picked in claimed_candidates:
            self._metrics_claimed_total += 1
            self._metrics_claimed_by_effective_tier[picked.effective_tier] = (
                self._metrics_claimed_by_effective_tier.get(picked.effective_tier, 0) + 1
            )
            self._metrics_claimed_by_base_tier[picked.base_tier] = (
                self._metrics_claimed_by_base_tier.get(picked.base_tier, 0) + 1
            )
            prev_tenant_claimed = self._metrics_claimed_by_tenant.pop(picked.tid, 0)
            self._metrics_claimed_by_tenant[picked.tid] = prev_tenant_claimed + 1
            while len(self._metrics_claimed_by_tenant) > self._policy.max_tracked_tenants:
                oldest_tid = next(iter(self._metrics_claimed_by_tenant))
                del self._metrics_claimed_by_tenant[oldest_tid]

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
        """两阶段原子批量认领：Phase 1 无锁扫描与评分；Phase 2 短事务按锁序预取容器锁并按实时结果动态调度；提交后落账。"""
        if limit <= 0:
            return []
        now = self._now()
        blocked_predicates = self._blocked_predicates()
        scan_limit = self._policy.resolve_scan_limit(limit)
        queued_predicate = and_(
            AgentRun.state == RunState.QUEUED,
            or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now),
        )
        self._metrics_batches_attempted += 1
        claimed: list[ClaimedRun] = []
        signals = PostCommitSignals()
        with system_cross_tenant_scope("worker_claim_batch"):
            # Phase 1（无锁只读扫描与评分）：不持有 yp_agent_run 行锁，也绝不修改队列公平计数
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
                scored_pool = self._score_candidates(pool, running_load=running_load, now_dt=now)

            self._metrics_candidates_planned_total += min(limit, len(scored_pool))
            if not scored_pool:
                return []

            # Phase 2（1B 权威认领短事务）：预取 scored_pool 全部容器锁后，基于实时认领结果动态驱动每槽调度
            container_keys = [cand.ckey for cand in scored_pool if cand.ckey]
            scheduler = _LiveFairScheduler(
                scored_pool,
                running_load=running_load,
                tier_wait_streak=self._tier_wait_streak,
                tenant_vservice=self._tenant_vservice,
                owner_vservice=self._owner_vservice,
                max_parallel_subagents=self._max_parallel_subagents,
                policy=self._policy,
            )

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
                    cap_per_container = self._max_parallel_subagents

                    async def _try_claim(cand: _ScoredCandidate) -> bool:
                        nonlocal conflict_skips
                        rid = str(cand.row.id)
                        if rid in attempted_ids:
                            return False
                        if cand.ckey and cand.row.state == RunState.QUEUED:
                            if scheduler.container_queued_cap_used.get(cand.ckey, 0) >= cap_per_container:
                                return False
                        attempted_ids.add(rid)
                        is_resume = cand.row.state == RunState.INTERRUPTED
                        try:
                            async with db.begin_nested():
                                if self._supports_skip_locked(db):
                                    locked_id = await db.scalar(
                                        select(AgentRun.id)
                                        .where(AgentRun.id == rid)
                                        .with_for_update(skip_locked=True)
                                    )
                                    if locked_id is None:
                                        raise RunConflictError("运行行锁已被并发 Worker 占用")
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
                        return True

                    while len(claimed_pairs) < limit:
                        target = scheduler.next_target_tier()
                        if target is None:
                            break
                        chosen_tier, is_starving = target
                        tier_candidates = scheduler.rank_tier_candidates(chosen_tier)
                        slot_claimed = False
                        for cand in tier_candidates:
                            scheduler.remove_candidate(cand)
                            if await _try_claim(cand):
                                scheduler.record_claimed(cand)
                                slot_claimed = True
                                break
                        if not slot_claimed and is_starving:
                            # 饥饿保底层本批全部已扫描候选均冲突时立即中止本批后续槽位，
                            # 严禁更高优层（如 P0）同批抢占，交由下一批重扫新鲜候选兑现保底份额。
                            break

                    signals = pop_post_commit_signals(db)
            except BaseException:
                self._metrics_tx_rollbacks_total += 1
                self._metrics_conflict_skips_total += conflict_skips
                raise

            # 仅在 Phase 2 数据库事务成功提交后，将真实认领结果驱动的公平状态与实际服务指标落入队列实例
            self._metrics_conflict_skips_total += conflict_skips
            claimed = [pair[0] for pair in claimed_pairs]
            committed_candidates = [pair[1] for pair in claimed_pairs]
            if committed_candidates:
                self._commit_claim_outcome(committed_candidates, scheduler)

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
