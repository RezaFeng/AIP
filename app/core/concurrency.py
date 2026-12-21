# -*- coding: utf-8 -*-
"""分布式并发限流（纯 Redis Lua ZSET）、三车道 QoS 分类与容量/预算原语。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from enum import IntEnum, StrEnum
from random import uniform
import time
from typing import Any, Literal
from uuid import uuid4
import weakref

from redis.exceptions import RedisError

from app.core.enums.run import RunExecutionMode, RunState, RunTriggerSource
from app.db.redis_client import get_redis_pool

_POLL_MIN_SECONDS = 0.05
_POLL_MAX_SECONDS = 0.4
_REDIS_OP_TIMEOUT_SECONDS = 0.5
_REDIS_RELEASE_TIMEOUT_SECONDS = 1.5
_UNSET: Any = object()
_BACKGROUND_TRIGGER_SOURCES = frozenset(
    {RunTriggerSource.AMBIENT.value, "background", "memory", "memory_distill", "memory_extract"}
)


class QoSLane(StrEnum):
    """推理网关与 Worker 队列共享的三车道 QoS 优先级。"""

    P0_INTERACTIVE = "p0_interactive"
    P1_SYNC_SUBAGENT = "p1_sync_subagent"
    P2_BACKGROUND = "p2_background"


def qos_lane_priority(lane: QoSLane) -> int:
    """将 QoS 车道映射为可比较的数值优先级（越小越优先）。"""
    return 0 if lane == QoSLane.P0_INTERACTIVE else (1 if lane == QoSLane.P1_SYNC_SUBAGENT else 2)


def qos_lane_for_run(
    run: Any = None,
    *,
    parent_run_id: Any = _UNSET,
    execution_mode: Any = _UNSET,
    trigger_source: Any = _UNSET,
    automation_id: Any = _UNSET,
) -> QoSLane:
    """SSOT 映射：依据运行编排模式、发起源、自动化标识与父运行关系归类三车道 QoS。"""
    resolved_parent = getattr(run, "parent_run_id", None) if parent_run_id is _UNSET else parent_run_id
    resolved_mode = getattr(run, "execution_mode", None) if execution_mode is _UNSET else execution_mode
    resolved_trigger = getattr(run, "trigger_source", None) if trigger_source is _UNSET else trigger_source
    resolved_automation = getattr(run, "automation_id", None) if automation_id is _UNSET else automation_id
    if resolved_automation:
        return QoSLane.P2_BACKGROUND
    trigger_text = str(resolved_trigger or "").strip().lower()
    if trigger_text in _BACKGROUND_TRIGGER_SOURCES or str(resolved_mode or "").strip().lower() == RunExecutionMode.BACKGROUND.value:
        return QoSLane.P2_BACKGROUND
    if trigger_text == RunTriggerSource.USER_DIRECT.value:
        return QoSLane.P0_INTERACTIVE
    if resolved_parent is not None or trigger_text in (RunTriggerSource.DELEGATION.value, RunTriggerSource.REACTIVE_WAKEUP.value):
        return QoSLane.P1_SYNC_SUBAGENT
    return QoSLane.P0_INTERACTIVE


_LUA_ACQUIRE_SINGLE = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local token = ARGV[4]
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
if redis.call('ZCARD', key) < limit then
    redis.call('ZADD', key, now + ttl, token)
    redis.call('PEXPIRE', key, math.ceil((ttl + 60) * 1000))
    return 1
end
return 0
"""

_LUA_ACQUIRE_MULTI = """
local now = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local token = ARGV[3]
for i = 1, #KEYS do
    redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', now)
    if redis.call('ZCARD', KEYS[i]) >= tonumber(ARGV[3 + i]) then
        return 0
    end
end
local expire_at = now + ttl
local pexpire_ms = math.ceil((ttl + 60) * 1000)
for i = 1, #KEYS do
    redis.call('ZADD', KEYS[i], expire_at, token)
    redis.call('PEXPIRE', KEYS[i], pexpire_ms)
end
return 1
"""


class ConcurrencyLimitExceeded(Exception):
    """并发槽位已满或等待超时。"""


@dataclass(frozen=True, slots=True)
class ConcurrencyLease:
    """已持有的 Redis ZSET 并发租约句柄。"""

    token: str
    keys: tuple[str, ...]
    backend: Literal["redis"] = "redis"


class DistributedConcurrencyLimiter:
    """基于 Redis Lua ZSET 的跨实例原子多桶并发租约限流器。"""

    def __init__(self, *, redis_factory: Callable[[], Awaitable[Any]] | None = None) -> None:
        self._redis_factory = redis_factory
        self._cached_scripts: weakref.WeakKeyDictionary[Any, dict[str, Any]] = weakref.WeakKeyDictionary()

    def reset(self) -> None:
        """清空脚本缓存（主要用于测试隔离）。"""
        self._cached_scripts.clear()

    def _resolve_factory(self, redis_factory: Callable[[], Awaitable[Any]] | None) -> Callable[[], Awaitable[Any]]:
        return redis_factory or self._redis_factory or get_redis_pool

    async def _eval_script(
        self,
        redis: Any,
        *,
        script_name: str,
        script_source: str,
        keys: Sequence[str],
        args: Sequence[str],
    ) -> Any:
        register_fn = getattr(redis, "register_script", None)
        if callable(register_fn):
            per_client: dict[str, Any] | None = None
            with suppress(TypeError):
                per_client = self._cached_scripts.get(redis)
            script = per_client.get(script_name) if per_client is not None else None
            if script is None:
                script = register_fn(script_source)
                with suppress(TypeError):
                    self._cached_scripts.setdefault(redis, {})[script_name] = script
            return await script(keys=list(keys), args=list(args))
        return await redis.eval(script_source, len(keys), *keys, *args)

    async def acquire_many(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = True,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> ConcurrencyLease | None:
        """原子获取一个或多个 Redis ZSET 并发桶租约；满额超时抛 ConcurrencyLimitExceeded。"""
        del redis_enabled, priority  # 待 integrator-p3 统一全仓清理
        deduped: dict[str, int] = {}
        for key, limit in buckets:
            if limit is None or limit <= 0:
                continue
            existing = deduped.get(key)
            deduped[key] = limit if existing is None else min(existing, limit)
        if not deduped:
            return None

        ordered = list(deduped.items())
        keys = tuple(key for key, _ in ordered)
        limits = [str(limit) for _, limit in ordered]
        ttl_str = f"{max(1.0, float(lease_ttl_seconds)):.3f}"
        wait_budget = max(0.0, float(wait_timeout_seconds))
        token = f"redis:{uuid4().hex}"
        factory = self._resolve_factory(redis_factory)
        deadline = time.monotonic() + wait_budget
        backoff = _POLL_MIN_SECONDS

        while True:
            now_str = f"{time.time():.3f}"
            redis = await factory()
            script_name = "single" if len(keys) == 1 else "multi"
            script_src = _LUA_ACQUIRE_SINGLE if len(keys) == 1 else _LUA_ACQUIRE_MULTI
            script_args = (now_str, limits[0], ttl_str, token) if len(keys) == 1 else (now_str, ttl_str, token, *limits)
            acquired = await asyncio.wait_for(
                self._eval_script(redis, script_name=script_name, script_source=script_src, keys=keys, args=script_args),
                timeout=_REDIS_OP_TIMEOUT_SECONDS,
            )
            if int(acquired or 0) == 1:
                return ConcurrencyLease(token=token, keys=keys, backend="redis")
            if wait_budget <= 0:
                raise ConcurrencyLimitExceeded("并发槽位已满")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ConcurrencyLimitExceeded("并发排队等待超时")
            await asyncio.sleep(min(remaining, backoff * uniform(0.85, 1.15)))
            backoff = min(_POLL_MAX_SECONDS, backoff * 2.0)

    async def acquire(
        self,
        key: str,
        limit: int | None,
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = True,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> ConcurrencyLease | None:
        """获取单桶 Redis 并发租约；`limit` 为空或非正数时直接放行并返回 None。"""
        if limit is None or limit <= 0:
            return None
        return await self.acquire_many(
            ((key, limit),),
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
            priority=priority,
        )

    async def release(
        self,
        lease: ConcurrencyLease | None,
        *,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        """幂等归还 Redis 并发租约；异常依赖 TTL 自愈以免覆盖业务主异常。"""
        if lease is None:
            return
        factory = self._resolve_factory(redis_factory)
        try:
            redis = await factory()
            pipeline_fn = getattr(redis, "pipeline", None)
            if callable(pipeline_fn):
                try:
                    pipe = pipeline_fn(transaction=False)
                except TypeError:
                    pipe = pipeline_fn()
                for key in lease.keys:
                    pipe.zrem(key, lease.token)
                await asyncio.wait_for(pipe.execute(), timeout=_REDIS_RELEASE_TIMEOUT_SECONDS)
            else:
                await asyncio.gather(
                    *(
                        asyncio.wait_for(redis.zrem(key, lease.token), timeout=_REDIS_RELEASE_TIMEOUT_SECONDS)
                        for key in lease.keys
                    ),
                    return_exceptions=True,
                )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return

    @asynccontextmanager
    async def slots(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = True,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> AsyncGenerator[ConcurrencyLease | None, None]:
        lease = await self.acquire_many(
            buckets,
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
            priority=priority,
        )
        try:
            yield lease
        finally:
            if lease is not None:
                task = asyncio.create_task(self.release(lease, redis_factory=redis_factory))
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    await task
                    raise

    @asynccontextmanager
    async def slot(
        self,
        key: str,
        limit: int | None,
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = True,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> AsyncGenerator[ConcurrencyLease | None, None]:
        async with self.slots(
            () if limit is None or limit <= 0 else ((key, limit),),
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
            priority=priority,
        ) as lease:
            yield lease


# ---------------------------------------------------------------------------
# 统一容量槽位口径、严格自顶向下锁序与根任务累计配额核算（SSOT）
# ---------------------------------------------------------------------------

SUBAGENT_SLOT_ACTIVE_STATES: tuple[RunState, ...] = (RunState.RUNNING, RunState.CANCEL_REQUESTED)


def subagent_slot_scope_key(session_id: str | None, space_id: str | None, parent_run_id: str | None) -> str:
    """子代理并发槽位容器作用域键唯一真相源。"""
    if session_id is not None:
        return f"session:{session_id}"
    if space_id is not None:
        return f"space:{space_id}"
    return f"parent:{parent_run_id or ''}"


class CapacityScopeLevel(IntEnum):
    """全局锁获取顺序层级（严禁先锁 Run 再反向锁容器）。"""

    TENANT = 10
    SPACE = 20
    PROJECT = 30
    SESSION = 40
    AUTOMATION = 50
    DELEGATION = 60
    RUN = 70


@dataclass(frozen=True, slots=True)
class CapacityLockKey:
    level: CapacityScopeLevel
    stable_id: str

    @property
    def advisory_name(self) -> str:
        return self.stable_id


def subagent_capacity_lock_key(scope_key: str) -> CapacityLockKey:
    advisory = scope_key if scope_key.startswith("subagent_slot:") else f"subagent_slot:{scope_key}"
    raw = scope_key.removeprefix("subagent_slot:")
    if raw.startswith("space:"):
        return CapacityLockKey(CapacityScopeLevel.SPACE, advisory)
    if raw.startswith("session:"):
        return CapacityLockKey(CapacityScopeLevel.SESSION, advisory)
    return CapacityLockKey(CapacityScopeLevel.DELEGATION, advisory)


def sort_capacity_lock_keys(keys: Sequence[CapacityLockKey]) -> list[CapacityLockKey]:
    return sorted(dict.fromkeys(keys), key=lambda item: (int(item.level), item.stable_id))


CAPACITY_LOCK_ORDER_SPEC: dict[str, dict[str, str]] = {
    "subagent_claim_slot": {
        "scope": "cluster_db (PG pg_advisory_xact_lock + authoritative 1B claim tx)",
        "lock_order": "SPACE/SESSION/DELEGATION (subagent_slot:*) -> RUN (yp_agent_run)",
    },
    "delegation_wakeup": {
        "scope": "cluster_db (PG pg_advisory_xact_lock)",
        "lock_order": "DELEGATION (delegation:{parent_run_id}) -> RUN_INTERRUPT -> RUN",
    },
    "automation_dispatch_admission": {
        "scope": "cluster_db (PG pg_advisory_xact_lock + SELECT FOR UPDATE yp_automation)",
        "lock_order": "AUTOMATION (automation:{automation_id}) -> SESSION -> RUN",
    },
    "model_provider_concurrency": {
        "scope": "cluster_redis (DistributedConcurrencyLimiter)",
        "lock_order": "external_call_boundary_no_db_tx",
    },
    "tool_call_concurrency": {
        "scope": "cluster_redis (DistributedConcurrencyLimiter)",
        "lock_order": "external_call_boundary_no_db_tx",
    },
}


class RootBudgetExceededError(RuntimeError):
    """根任务累计动作或模型调用预算耗尽。"""

    def __init__(self, message: str, *, budget_status: str = "exhausted") -> None:
        super().__init__(message)
        self.budget_status = budget_status


@dataclass(slots=True)
class RootBudgetSnapshot:
    """根任务累计预算四桶只读快照。"""

    max_total_actions: int | None = None
    settled_actions: int = 0
    settled_subagent_spawns: int = 0
    reserved_actions: int = 0
    unknown_actions: int = 0
    max_model_calls: int | None = None
    settled_model_calls: int = 0
    reserved_model_calls: int = 0
    unknown_model_calls: int = 0
    unknown_model_ops_count: int = 0
    written_off_model_calls: int = 0
    max_total_tokens: int | None = None
    settled_total_tokens: int = 0
    reserved_tokens: int = 0
    unknown_tokens: int = 0
    written_off_tokens: int = 0
    max_pending_unknown_model_ops: int | None = None
    settled_steps: int = 0
    reserved_by_action: dict[str, int] = field(default_factory=dict)
    unknown_pending_by_action: dict[str, int] = field(default_factory=dict)
    reserved_model_calls_by_op: dict[str, int] = field(default_factory=dict)
    reserved_tokens_by_op: dict[str, int] = field(default_factory=dict)
    unknown_model_ops: dict[str, dict[str, Any]] = field(default_factory=dict)
    settled_model_calls_by_role: dict[str, int] = field(default_factory=dict)
    settled_tokens_by_role: dict[str, int] = field(default_factory=dict)

    @property
    def max_total_actions_source(self) -> str:
        return "unlimited" if self.max_total_actions is None else "explicit"

    @property
    def settled_tool_actions(self) -> int:
        return max(0, int(self.settled_actions) - int(self.settled_subagent_spawns))

    @property
    def committed_and_reserved(self) -> int:
        return int(self.settled_actions) + int(self.reserved_actions) + int(self.unknown_actions)

    @property
    def remaining(self) -> int | None:
        return None if self.max_total_actions is None else max(0, int(self.max_total_actions) - self.committed_and_reserved)

    @property
    def action_budget_status(self) -> str:
        if self.max_total_actions is None:
            return "unlimited"
        if self.committed_and_reserved < self.max_total_actions:
            return "available"
        return "temporarily_reserved" if self.settled_actions < self.max_total_actions else "exhausted"

    def format_action_budget_rejection(self, action_label: str = "工具操作") -> dict[str, Any]:
        status = self.action_budget_status
        retryable = status == "temporarily_reserved"
        message = (
            f"根任务累计操作配额暂被在途预留或待核对动作占满"
            f"（已结算 {self.settled_actions}/预留 {self.reserved_actions}/待核对 {self.unknown_actions}/上限 {self.max_total_actions}），"
            f"暂缓派发{action_label}，待预留释放后可重试"
            if retryable
            else f"根任务累计操作配额已耗尽（已用/预留/待核对 {self.committed_and_reserved}/{self.max_total_actions}），拒绝继续派发{action_label}"
        )
        return {
            "error": "root_budget_exceeded",
            "budget_status": status,
            "settled_actions": int(self.settled_actions),
            "reserved_actions": int(self.reserved_actions),
            "unknown_actions": int(self.unknown_actions),
            "max_total_actions": int(self.max_total_actions) if self.max_total_actions is not None else None,
            "retryable": retryable,
            "message": message,
        }

    @property
    def in_flight_reserved_model_calls(self) -> int:
        return int(self.reserved_model_calls)

    @property
    def in_flight_reserved_tokens(self) -> int:
        return int(self.reserved_tokens)

    @property
    def unknown_model_tokens(self) -> int:
        return int(self.unknown_tokens)

    @property
    def written_off_total_tokens(self) -> int:
        return int(self.written_off_tokens)

    @property
    def spilled_unknown_model_ops_count(self) -> int:
        return 0

    @property
    def committed_and_reserved_model_calls(self) -> int:
        return int(self.settled_model_calls) + int(self.reserved_model_calls) + int(self.unknown_model_calls) + int(self.written_off_model_calls)

    @property
    def remaining_model_calls(self) -> int | None:
        return None if self.max_model_calls is None else max(0, int(self.max_model_calls) - self.committed_and_reserved_model_calls)

    @property
    def committed_and_reserved_tokens(self) -> int:
        return int(self.settled_total_tokens) + int(self.reserved_tokens) + int(self.unknown_tokens) + int(self.written_off_tokens)

    @property
    def remaining_tokens(self) -> int | None:
        return None if self.max_total_tokens is None else max(0, int(self.max_total_tokens) - self.committed_and_reserved_tokens)

    @property
    def budget_buckets(self) -> dict[str, dict[str, int]]:
        return {
            "settled": {"calls": int(self.settled_model_calls), "tokens": int(self.settled_total_tokens)},
            "in_flight_reserved": {"calls": int(self.reserved_model_calls), "tokens": int(self.reserved_tokens)},
            "unknown": {"calls": int(self.unknown_model_calls), "tokens": int(self.unknown_tokens)},
            "written_off": {"calls": int(self.written_off_model_calls), "tokens": int(self.written_off_tokens)},
        }

    @property
    def unknown_model_ops_audit_view(self) -> list[dict[str, Any]]:
        return [
            {
                "op_id": str(op_id),
                "calls": max(0, int(item.get("calls") or 0)),
                "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
                "role": str(item.get("role") or "primary"),
                "disposition": str(item.get("disposition") or "stream_interrupted_unknown"),
                "run_id": str(item["run_id"]) if isinstance(item.get("run_id"), str) and item["run_id"] else None,
                "updated_at": str(item["updated_at"]) if isinstance(item.get("updated_at"), str) and item["updated_at"] else None,
            }
            for op_id, item in self.unknown_model_ops.items()
            if isinstance(item, dict)
        ]
