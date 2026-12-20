# -*- coding: utf-8 -*-
"""分布式并发限流、三车道 QoS 分类与自适应速率治理原语（Redis Lua + 本地优雅降级）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from enum import IntEnum, StrEnum
import math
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
    {
        RunTriggerSource.AMBIENT.value,
        "background",
        "memory",
        "memory_distill",
        "memory_extract",
    }
)


class QoSLane(StrEnum):
    """推理网关与 Worker 队列共享的三车道 QoS 优先级。"""

    P0_INTERACTIVE = "p0_interactive"
    P1_SYNC_SUBAGENT = "p1_sync_subagent"
    P2_BACKGROUND = "p2_background"


def qos_lane_priority(lane: QoSLane) -> int:
    """将 QoS 车道映射为可比较的数值优先级（越小越优先）。"""
    if lane == QoSLane.P0_INTERACTIVE:
        return 0
    if lane == QoSLane.P1_SYNC_SUBAGENT:
        return 1
    return 2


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
    if trigger_text in _BACKGROUND_TRIGGER_SOURCES:
        return QoSLane.P2_BACKGROUND
    mode_text = str(resolved_mode or "").strip().lower()
    if mode_text == RunExecutionMode.BACKGROUND.value:
        return QoSLane.P2_BACKGROUND
    if trigger_text == RunTriggerSource.USER_DIRECT.value:
        return QoSLane.P0_INTERACTIVE
    if resolved_parent is not None or trigger_text in (
        RunTriggerSource.DELEGATION.value,
        RunTriggerSource.REACTIVE_WAKEUP.value,
    ):
        return QoSLane.P1_SYNC_SUBAGENT
    return QoSLane.P0_INTERACTIVE


# 单桶原子并发租约 Lua：先按 score <= now 回收崩溃 worker 遗留租约，再判定 ZCARD < limit。
_LUA_ACQUIRE_SINGLE = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local token = ARGV[4]
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
local current = redis.call('ZCARD', key)
if current < limit then
    redis.call('ZADD', key, now + ttl, token)
    redis.call('PEXPIRE', key, math.ceil((ttl + 60) * 1000))
    return 1
end
return 0
"""

# 多桶原子并发租约 Lua（如工具调用 global + owner + run 三级限流）：全部达标才同时写入租约，避免部分占槽泄露。
_LUA_ACQUIRE_MULTI = """
local now = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local token = ARGV[3]
local count = #KEYS
for i = 1, count do
    local key = KEYS[i]
    local limit = tonumber(ARGV[3 + i])
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
    if redis.call('ZCARD', key) >= limit then
        return 0
    end
end
local expire_at = now + ttl
local pexpire_ms = math.ceil((ttl + 60) * 1000)
for i = 1, count do
    redis.call('ZADD', KEYS[i], expire_at, token)
    redis.call('PEXPIRE', KEYS[i], pexpire_ms)
end
return 1
"""

# 多桶原子令牌桶 Lua（支持 RPM + TPM 联合准入、AIMD 动态容量与 P0 保底预留水位）。
# ARGV[1] = now_ms；每个 key 占用 4 个参数：capacity, refill_per_ms, cost, min_remaining_after, window_ms -> 5 个参数。
_LUA_RATE_CONSUME_MULTI = """
local now_ms = tonumber(ARGV[1])
local count = #KEYS
local updated_tokens = {}
local max_wait_ms = 0
local min_remaining = -1

for i = 1, count do
    local key = KEYS[i]
    local offset = 1 + (i - 1) * 5
    local capacity = tonumber(ARGV[offset + 1])
    local refill_per_ms = tonumber(ARGV[offset + 2])
    local cost = tonumber(ARGV[offset + 3])
    local min_after = tonumber(ARGV[offset + 4])

    local data = redis.call('HMGET', key, 'tokens', 'ts')
    local tokens = tonumber(data[1])
    local ts = tonumber(data[2])
    if tokens == nil or ts == nil then
        tokens = capacity
        ts = now_ms
    else
        if tokens > capacity then
            tokens = capacity
        end
        local elapsed = math.max(0, now_ms - ts)
        tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
    end
    updated_tokens[i] = tokens

    local effective_cost = cost
    if min_after <= 0 and cost > capacity and tokens >= capacity - 0.0001 then
        effective_cost = tokens
    end

    if tokens - effective_cost < min_after - 0.0001 then
        local deficit = (effective_cost + min_after) - tokens
        local wait_ms = 1000
        if refill_per_ms > 0 then
            wait_ms = math.ceil(deficit / refill_per_ms)
        end
        if wait_ms > max_wait_ms then
            max_wait_ms = wait_ms
        end
    end
end

if max_wait_ms > 0 then
    local rem = updated_tokens[1] or 0
    return {0, tostring(rem), max_wait_ms}
end

for i = 1, count do
    local key = KEYS[i]
    local offset = 1 + (i - 1) * 5
    local capacity = tonumber(ARGV[offset + 1])
    local cost = tonumber(ARGV[offset + 3])
    local min_after = tonumber(ARGV[offset + 4])
    local window_ms = tonumber(ARGV[offset + 5])
    local tokens = updated_tokens[i]
    local effective_cost = cost
    if min_after <= 0 and cost > capacity and tokens >= capacity - 0.0001 then
        effective_cost = tokens
    end
    local remaining = math.max(0, tokens - effective_cost)
    redis.call('HSET', key, 'tokens', tostring(remaining), 'ts', tostring(now_ms))
    redis.call('PEXPIRE', key, math.max(2000, math.ceil(window_ms * 2)))
    if min_remaining < 0 or remaining < min_remaining then
        min_remaining = remaining
    end
end

return {1, tostring(min_remaining), 0}
"""


class ConcurrencyLimitExceeded(Exception):
    """并发槽位已满或等待超时。"""


@dataclass(frozen=True, slots=True)
class ConcurrencyLease:
    """已持有的并发租约句柄，用于精确归还 Redis ZSET 或本地并发槽位。"""

    token: str
    keys: tuple[str, ...]
    backend: Literal["redis", "local"]


@dataclass(slots=True)
class _LocalWaiter:
    priority: int
    seq: int
    buckets: tuple[tuple[str, int], ...]
    event: asyncio.Event


@dataclass(slots=True)
class _LocalLoopState:
    counts: dict[str, int]
    waiters: list[_LocalWaiter]
    seq: int = 0


class DistributedConcurrencyLimiter:
    """统一并发准入限流器：优先 Redis Lua ZSET 跨实例限流，Redis 不可用或未启用时降级为按车道优先级唤醒的本地槽位池。"""

    def __init__(self, *, redis_factory: Callable[[], Awaitable[Any]] = get_redis_pool) -> None:
        self._redis_factory = redis_factory
        self._local_states: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _LocalLoopState] = (
            weakref.WeakKeyDictionary()
        )
        self._held_local_leases: dict[str, tuple[asyncio.AbstractEventLoop, tuple[str, ...]]] = {}
        self._cached_scripts: weakref.WeakKeyDictionary[Any, dict[str, Any]] = weakref.WeakKeyDictionary()

    def reset(self) -> None:
        """清空本地槽位计数与脚本缓存（主要用于测试隔离）。"""
        self._local_states.clear()
        self._held_local_leases.clear()
        self._cached_scripts.clear()

    def _loop_state(self, loop: asyncio.AbstractEventLoop | None = None) -> _LocalLoopState:
        active_loop = loop or asyncio.get_running_loop()
        state = self._local_states.get(active_loop)
        if state is None:
            state = _LocalLoopState(counts={}, waiters=[])
            self._local_states[active_loop] = state
        return state

    def local_in_flight(self, key: str) -> int:
        """查询当前事件循环内指定桶的在途并发占用数（0ms 只读）。"""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return 0
        state = self._local_states.get(loop)
        return state.counts.get(key, 0) if state is not None else 0

    @staticmethod
    def _can_acquire_local(state: _LocalLoopState, buckets: Sequence[tuple[str, int]]) -> bool:
        return all(state.counts.get(key, 0) < limit for key, limit in buckets)

    @staticmethod
    def _claim_local(state: _LocalLoopState, buckets: Sequence[tuple[str, int]]) -> None:
        for key, _limit in buckets:
            state.counts[key] = state.counts.get(key, 0) + 1

    @staticmethod
    def _wake_eligible_waiters(state: _LocalLoopState) -> None:
        if not state.waiters:
            return
        state.waiters.sort(key=lambda w: (w.priority, w.seq))
        for waiter in state.waiters:
            if not waiter.event.is_set() and DistributedConcurrencyLimiter._can_acquire_local(state, waiter.buckets):
                waiter.event.set()
                break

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

    async def _acquire_redis(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float,
        lease_ttl_seconds: float,
        redis_factory: Callable[[], Awaitable[Any]],
    ) -> ConcurrencyLease | None:
        """尝试通过 Redis Lua ZSET 获取租约；Redis 通信失败返回 None 以触发本地降级，满额超时抛出 ConcurrencyLimitExceeded。"""
        token = f"redis:{uuid4().hex}"
        keys = tuple(key for key, _ in buckets)
        limits = [str(limit) for _, limit in buckets]
        ttl_str = f"{lease_ttl_seconds:.3f}"
        deadline = time.monotonic() + wait_timeout_seconds
        backoff = _POLL_MIN_SECONDS

        while True:
            now_str = f"{time.time():.3f}"
            try:
                redis = await redis_factory()
                if len(keys) == 1:
                    acquired = await asyncio.wait_for(
                        self._eval_script(
                            redis,
                            script_name="single",
                            script_source=_LUA_ACQUIRE_SINGLE,
                            keys=keys,
                            args=(now_str, limits[0], ttl_str, token),
                        ),
                        timeout=_REDIS_OP_TIMEOUT_SECONDS,
                    )
                else:
                    acquired = await asyncio.wait_for(
                        self._eval_script(
                            redis,
                            script_name="multi",
                            script_source=_LUA_ACQUIRE_MULTI,
                            keys=keys,
                            args=(now_str, ttl_str, token, *limits),
                        ),
                        timeout=_REDIS_OP_TIMEOUT_SECONDS,
                    )
                if int(acquired or 0) == 1:
                    return ConcurrencyLease(token=token, keys=keys, backend="redis")
            except (RedisError, RuntimeError, TimeoutError, OSError):
                return None

            if wait_timeout_seconds <= 0:
                raise ConcurrencyLimitExceeded("并发槽位已满")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ConcurrencyLimitExceeded("并发排队等待超时")
            await asyncio.sleep(min(remaining, backoff * uniform(0.85, 1.15)))
            backoff = min(_POLL_MAX_SECONDS, backoff * 2.0)

    async def _acquire_local(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float,
        priority: int = 0,
    ) -> ConcurrencyLease:
        """进程内事件循环原子多桶准入：同一桶支持按 QoS 车道传入不同动态上限并按优先级唤醒等待者。"""
        loop = asyncio.get_running_loop()
        state = self._loop_state(loop)
        ordered = tuple(sorted(buckets, key=lambda item: item[0]))
        keys = tuple(key for key, _ in ordered)

        if self._can_acquire_local(state, ordered):
            self._claim_local(state, ordered)
        elif wait_timeout_seconds <= 0:
            raise ConcurrencyLimitExceeded("并发槽位已满")
        else:
            deadline = time.monotonic() + wait_timeout_seconds
            state.seq += 1
            waiter = _LocalWaiter(priority=priority, seq=state.seq, buckets=ordered, event=asyncio.Event())
            state.waiters.append(waiter)
            try:
                while True:
                    if self._can_acquire_local(state, ordered):
                        self._claim_local(state, ordered)
                        break
                    waiter.event.clear()
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ConcurrencyLimitExceeded("并发排队等待超时")
                    try:
                        await asyncio.wait_for(waiter.event.wait(), timeout=remaining)
                    except TimeoutError as exc:
                        raise ConcurrencyLimitExceeded("并发排队等待超时") from exc
            finally:
                with suppress(ValueError):
                    state.waiters.remove(waiter)
                self._wake_eligible_waiters(state)

        token = f"local:{uuid4().hex}"
        self._held_local_leases[token] = (loop, keys)
        return ConcurrencyLease(token=token, keys=keys, backend="local")

    async def acquire_many(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> ConcurrencyLease | None:
        """原子获取一个或多个并发桶租约；`wait_timeout_seconds=0` 时满额即抛 ConcurrencyLimitExceeded。"""
        deduped: dict[str, int] = {}
        for key, limit in buckets:
            if limit is None or limit <= 0:
                continue
            existing = deduped.get(key)
            deduped[key] = limit if existing is None else min(existing, limit)
        if not deduped:
            return None

        normalized = list(deduped.items())
        wait_budget = max(0.0, float(wait_timeout_seconds))
        ttl = max(1.0, float(lease_ttl_seconds))

        if redis_enabled:
            lease = await self._acquire_redis(
                normalized,
                wait_timeout_seconds=wait_budget,
                lease_ttl_seconds=ttl,
                redis_factory=redis_factory or self._redis_factory,
            )
            if lease is not None:
                return lease

        return await self._acquire_local(normalized, wait_timeout_seconds=wait_budget, priority=priority)

    async def acquire(
        self,
        key: str,
        limit: int | None,
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> ConcurrencyLease | None:
        """获取单桶并发租约；`limit` 为空或非正数时直接放行并返回 None。"""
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
        """归还并发租约；对重复释放幂等，Redis 异常静默吞掉依赖 TTL 自愈。"""
        if lease is None:
            return
        if lease.backend == "local":
            held = self._held_local_leases.pop(lease.token, None)
            if held is not None:
                loop, keys = held
                state = self._local_states.get(loop)
                if state is not None:
                    for key in keys:
                        remaining = state.counts.get(key, 0) - 1
                        if remaining > 0:
                            state.counts[key] = remaining
                        else:
                            state.counts.pop(key, None)
                    self._wake_eligible_waiters(state)
            return
        factory = redis_factory or self._redis_factory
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
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> AsyncGenerator[ConcurrencyLease | None, None]:
        """受保护的多桶并发槽位上下文管理器，取消时仍确保归还租约。"""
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
                if lease.backend == "local":
                    await self.release(lease, redis_factory=redis_factory)
                else:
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
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> AsyncGenerator[ConcurrencyLease | None, None]:
        """受保护的单桶并发槽位上下文管理器。"""
        async with self.slots(
            () if limit is None or limit <= 0 else ((key, limit),),
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
            priority=priority,
        ) as lease:
            yield lease


@dataclass(frozen=True, slots=True)
class RateBucketSpec:
    """单个速率令牌桶配置（支持 RPM 请求桶或 TPM Token 桶）。"""

    key: str
    limit: int
    window_seconds: float = 60.0
    cost: float = 1.0
    reserve_ratio: float = 0.0


@dataclass(frozen=True, slots=True)
class RateLimitDecision:
    """分布式速率治理准入结果。"""

    allowed: bool
    retry_after_seconds: float = 0.0
    remaining: float | None = None
    aimd_scale: float = 1.0
    backend: Literal["redis", "local"] = "local"


@dataclass(slots=True)
class _AimdScopeState:
    scale: float = 1.0
    congested_until: float = 0.0
    last_touched_mono: float = 0.0


@dataclass(slots=True)
class _LocalTokenBucket:
    tokens: float
    last_refill_mono: float


_DEFAULT_GOVERNOR_IDLE_TTL_SECONDS = 3600.0
_DEFAULT_GOVERNOR_MAX_SCOPES = 2048
_DEFAULT_GOVERNOR_MAX_LOCAL_BUCKETS = 4096


class DistributedRateGovernor:
    """基于 Redis Lua 令牌桶（带本地单调时钟优雅降级）的 RPM/TPM 速率与 AIMD 动态容量缩放治理器。"""

    def __init__(
        self,
        *,
        redis_factory: Callable[[], Awaitable[Any]] = get_redis_pool,
        min_scale: float = 0.25,
        max_scale: float = 1.0,
        additive_increase: float = 0.05,
        multiplicative_decrease: float = 0.5,
        idle_ttl_seconds: float = _DEFAULT_GOVERNOR_IDLE_TTL_SECONDS,
        max_scopes: int = _DEFAULT_GOVERNOR_MAX_SCOPES,
        max_local_buckets: int = _DEFAULT_GOVERNOR_MAX_LOCAL_BUCKETS,
    ) -> None:
        self._redis_factory = redis_factory
        self._min_scale = max(0.05, min(1.0, float(min_scale)))
        self._max_scale = max(self._min_scale, float(max_scale))
        self._additive_increase = max(0.01, float(additive_increase))
        self._multiplicative_decrease = max(0.1, min(0.95, float(multiplicative_decrease)))
        self._idle_ttl_seconds = max(0.01, float(idle_ttl_seconds))
        self._max_scopes = max(1, int(max_scopes))
        self._max_local_buckets = max(1, int(max_local_buckets))
        self._aimd_states: dict[str, _AimdScopeState] = {}
        self._local_buckets: dict[str, _LocalTokenBucket] = {}
        self._cached_scripts: weakref.WeakKeyDictionary[Any, Any] = weakref.WeakKeyDictionary()
        self._last_scope_evict_mono: float = 0.0
        self._last_bucket_evict_mono: float = 0.0

    def reset(self) -> None:
        """清空 AIMD 缩放状态、本地令牌桶与脚本缓存。"""
        self._aimd_states.clear()
        self._local_buckets.clear()
        self._cached_scripts.clear()
        self._last_scope_evict_mono = 0.0
        self._last_bucket_evict_mono = 0.0

    def _evict_aimd_states(self, now: float, *, force: bool = False) -> None:
        evict_interval = min(60.0, self._idle_ttl_seconds)
        if not force and len(self._aimd_states) <= self._max_scopes and (now - self._last_scope_evict_mono) < evict_interval:
            return
        self._last_scope_evict_mono = now
        expired = [
            key
            for key, st in self._aimd_states.items()
            if st.congested_until <= now and (now - st.last_touched_mono) >= self._idle_ttl_seconds
        ]
        for key in expired:
            self._aimd_states.pop(key, None)
        overflow = len(self._aimd_states) - self._max_scopes
        if overflow > 0:
            victims = sorted(
                self._aimd_states.items(),
                key=lambda item: (item[1].congested_until > now, item[1].last_touched_mono),
            )[:overflow]
            for key, _ in victims:
                self._aimd_states.pop(key, None)

    def _evict_local_buckets(self, now: float, *, force: bool = False) -> None:
        evict_interval = min(60.0, self._idle_ttl_seconds)
        if not force and len(self._local_buckets) <= self._max_local_buckets and (now - self._last_bucket_evict_mono) < evict_interval:
            return
        self._last_bucket_evict_mono = now
        expired = [
            key
            for key, bkt in self._local_buckets.items()
            if (now - bkt.last_refill_mono) >= self._idle_ttl_seconds
        ]
        for key in expired:
            self._local_buckets.pop(key, None)
        overflow = len(self._local_buckets) - self._max_local_buckets
        if overflow > 0:
            victims = sorted(self._local_buckets.items(), key=lambda item: item[1].last_refill_mono)[:overflow]
            for key, _ in victims:
                self._local_buckets.pop(key, None)

    def _scope(self, scope_key: str) -> _AimdScopeState:
        now = time.monotonic()
        state = self._aimd_states.get(scope_key)
        if state is None:
            self._evict_aimd_states(now, force=len(self._aimd_states) >= self._max_scopes)
            state = _AimdScopeState(scale=self._max_scale, last_touched_mono=now)
            self._aimd_states[scope_key] = state
            if len(self._aimd_states) > self._max_scopes:
                self._evict_aimd_states(now, force=True)
        else:
            state.last_touched_mono = now
        return state

    def aimd_scale(self, scope_key: str) -> float:
        """返回指定作用域当前的 AIMD 动态容量缩放因子。"""
        now = time.monotonic()
        state = self._aimd_states.get(scope_key)
        if state is None:
            return self._max_scale
        if state.congested_until <= now and (now - state.last_touched_mono) >= self._idle_ttl_seconds:
            self._aimd_states.pop(scope_key, None)
            return self._max_scale
        return state.scale

    def effective_limit(self, scope_key: str, base_limit: int) -> int:
        """将基础容量配额按当前 AIMD 缩放因子折算为有效配额（至少保留 1）。"""
        if base_limit <= 0:
            return 0
        return max(1, int(math.floor(base_limit * self.aimd_scale(scope_key))))

    def congestion_remaining(self, scope_key: str) -> float:
        """返回指定作用域当前拥塞/低水位恢复期的剩余秒数。"""
        state = self._aimd_states.get(scope_key)
        if state is None:
            return 0.0
        now = time.monotonic()
        remaining = state.congested_until - now
        if remaining > 0:
            return remaining
        if (now - state.last_touched_mono) >= self._idle_ttl_seconds:
            self._aimd_states.pop(scope_key, None)
        return 0.0

    def is_congested(self, scope_key: str) -> bool:
        return self.congestion_remaining(scope_key) > 0.0

    def clear_congestion(self, scope_key: str) -> None:
        """在上游限流头确认配额已充裕恢复时清除拥塞窗口。"""
        state = self._aimd_states.get(scope_key)
        if state is not None:
            state.congested_until = 0.0

    def record_success(self, scope_key: str) -> float:
        """AIMD 加性恢复：成功响应逐步抬升容量缩放因子，直至 max_scale。"""
        state = self._scope(scope_key)
        state.scale = min(self._max_scale, round(state.scale + self._additive_increase, 6))
        return state.scale

    def record_congestion(
        self,
        scope_key: str,
        *,
        factor: float | None = None,
        retry_after_seconds: float = 0.0,
    ) -> float:
        """AIMD 乘性收缩：发生 429/拥塞时快速压降缩放因子并登记恢复期窗口。"""
        state = self._scope(scope_key)
        mult = self._multiplicative_decrease if factor is None else max(0.1, min(0.95, float(factor)))
        state.scale = max(self._min_scale, round(state.scale * mult, 6))
        if retry_after_seconds > 0:
            target = time.monotonic() + float(retry_after_seconds)
            if target > state.congested_until:
                state.congested_until = target
        return state.scale

    def observe_rate_limit(
        self,
        scope_key: str,
        *,
        remaining: int | None = None,
        limit: int | None = None,
        reset_seconds: float | None = None,
        low_watermark_ratio: float = 0.25,
    ) -> float:
        """根据上游限流头水位动态调整 AIMD 容量因子与恢复期。"""
        state = self._scope(scope_key)
        if remaining is None or limit is None or limit <= 0:
            return state.scale
        ratio = max(0.0, min(1.0, float(remaining) / float(limit)))
        if ratio <= low_watermark_ratio:
            target_scale = max(self._min_scale, min(state.scale, max(self._min_scale, ratio * 2.0)))
            state.scale = round(target_scale, 6)
            window = float(reset_seconds) if (reset_seconds is not None and reset_seconds > 0) else 5.0
            until = time.monotonic() + min(120.0, max(1.0, window))
            if until > state.congested_until:
                state.congested_until = until
        elif ratio >= 0.5:
            state.scale = min(self._max_scale, round(state.scale + self._additive_increase, 6))
        return state.scale

    async def _eval_rate_script(
        self,
        redis: Any,
        *,
        keys: Sequence[str],
        args: Sequence[str],
    ) -> Any:
        register_fn = getattr(redis, "register_script", None)
        if callable(register_fn):
            script = None
            with suppress(TypeError):
                script = self._cached_scripts.get(redis)
            if script is None:
                script = register_fn(_LUA_RATE_CONSUME_MULTI)
                with suppress(TypeError):
                    self._cached_scripts[redis] = script
            return await script(keys=list(keys), args=list(args))
        return await redis.eval(_LUA_RATE_CONSUME_MULTI, len(keys), *keys, *args)

    def _consume_local(
        self,
        normalized: Sequence[tuple[str, float, float, float, float, float]],
        *,
        scale: float,
    ) -> RateLimitDecision:
        now = time.monotonic()
        updated: list[tuple[str, float, float, float]] = []
        max_wait = 0.0

        for key, capacity, refill_per_sec, cost, min_after, _window_sec in normalized:
            bucket = self._local_buckets.get(key)
            if bucket is None:
                tokens = capacity
            else:
                elapsed = max(0.0, now - bucket.last_refill_mono)
                tokens = min(capacity, min(bucket.tokens, capacity) + elapsed * refill_per_sec)

            effective_cost = tokens if (min_after <= 0.0 and cost > capacity and tokens >= capacity - 1e-4) else cost
            if tokens - effective_cost < min_after - 1e-4:
                deficit = (effective_cost + min_after) - tokens
                wait = (deficit / refill_per_sec) if refill_per_sec > 0 else 1.0
                if wait > max_wait:
                    max_wait = wait
            updated.append((key, tokens, effective_cost, capacity))

        if max_wait > 0.0:
            rem = updated[0][1] if updated else 0.0
            return RateLimitDecision(
                allowed=False,
                retry_after_seconds=max_wait,
                remaining=max(0.0, rem),
                aimd_scale=scale,
                backend="local",
            )

        min_rem: float | None = None
        for key, tokens, effective_cost, _capacity in updated:
            remaining = max(0.0, tokens - effective_cost)
            self._local_buckets[key] = _LocalTokenBucket(tokens=remaining, last_refill_mono=now)
            min_rem = remaining if min_rem is None else min(min_rem, remaining)
        self._evict_local_buckets(now, force=len(self._local_buckets) > self._max_local_buckets)

        return RateLimitDecision(
            allowed=True,
            retry_after_seconds=0.0,
            remaining=min_rem,
            aimd_scale=scale,
            backend="local",
        )

    async def consume_many(
        self,
        buckets: Sequence[RateBucketSpec],
        *,
        scope_key: str | None = None,
        lane: QoSLane = QoSLane.P0_INTERACTIVE,
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
    ) -> RateLimitDecision:
        """原子校验并扣减一个或多个速率桶（如 RPM + TPM），按 AIMD 缩放容量并为 P0 预留低优先级保护水位。"""
        scale = self.aimd_scale(scope_key) if scope_key else self._max_scale
        normalized: list[tuple[str, float, float, float, float, float]] = []
        for spec in buckets:
            if spec.limit <= 0 or spec.cost <= 0:
                continue
            window_sec = max(0.1, float(spec.window_seconds))
            scaled_cap = max(1.0, float(math.floor(spec.limit * scale)))
            refill_per_sec = scaled_cap / window_sec
            reserve = max(0.0, min(0.9, float(spec.reserve_ratio))) if lane != QoSLane.P0_INTERACTIVE else 0.0
            min_after = scaled_cap * reserve
            normalized.append((spec.key, scaled_cap, refill_per_sec, float(spec.cost), min_after, window_sec))

        if not normalized:
            return RateLimitDecision(allowed=True, retry_after_seconds=0.0, remaining=None, aimd_scale=scale, backend="local")

        if redis_enabled:
            factory = redis_factory or self._redis_factory
            now_ms = f"{time.time() * 1000.0:.3f}"
            keys = [item[0] for item in normalized]
            args: list[str] = [now_ms]
            for _key, cap, refill_per_sec, cost, min_after, window_sec in normalized:
                args.extend(
                    (
                        f"{cap:.6f}",
                        f"{refill_per_sec / 1000.0:.9f}",
                        f"{cost:.6f}",
                        f"{min_after:.6f}",
                        f"{window_sec * 1000.0:.3f}",
                    )
                )
            try:
                redis = await factory()
                raw = await asyncio.wait_for(
                    self._eval_rate_script(redis, keys=keys, args=args),
                    timeout=_REDIS_OP_TIMEOUT_SECONDS,
                )
                if isinstance(raw, (list, tuple)) and len(raw) >= 3:
                    allowed = int(raw[0] or 0) == 1
                    remaining = float(raw[1])
                    wait_ms = max(0.0, float(raw[2] or 0.0))
                    return RateLimitDecision(
                        allowed=allowed,
                        retry_after_seconds=wait_ms / 1000.0,
                        remaining=max(0.0, remaining),
                        aimd_scale=scale,
                        backend="redis",
                    )
            except (RedisError, RuntimeError, TimeoutError, OSError, ValueError, TypeError):
                pass

        return self._consume_local(normalized, scale=scale)

    async def check_rpm_tpm(
        self,
        scope_key: str,
        *,
        rpm_limit: int | None = None,
        tpm_limit: int | None = None,
        estimated_tokens: int = 0,
        window_seconds: float = 60.0,
        lane: QoSLane = QoSLane.P0_INTERACTIVE,
        p0_reserve_ratio: float = 0.25,
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
    ) -> RateLimitDecision:
        """联合执行 RPM 与 TPM 令牌桶准入：P2_BACKGROUND 默认留出 >=25% P0 缓冲余量。"""
        reserve = float(p0_reserve_ratio) if lane == QoSLane.P2_BACKGROUND else 0.0
        specs: list[RateBucketSpec] = []
        if rpm_limit is not None and rpm_limit > 0:
            specs.append(
                RateBucketSpec(
                    key=f"ypoint:rate:rpm:{scope_key}",
                    limit=int(rpm_limit),
                    window_seconds=window_seconds,
                    cost=1.0,
                    reserve_ratio=reserve,
                )
            )
        if tpm_limit is not None and tpm_limit > 0 and estimated_tokens > 0:
            specs.append(
                RateBucketSpec(
                    key=f"ypoint:rate:tpm:{scope_key}",
                    limit=int(tpm_limit),
                    window_seconds=window_seconds,
                    cost=float(estimated_tokens),
                    reserve_ratio=reserve,
                )
            )
        return await self.consume_many(
            specs,
            scope_key=scope_key,
            lane=lane,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
        )


# ---------------------------------------------------------------------------
# Stage 4D: 统一容量槽位口径、严格自顶向下锁序与根任务累计配额核算（SSOT）
# ---------------------------------------------------------------------------

# 处于 INTERRUPTED（等待下级子任务、人工审批或定时休眠）的子代理必须释放并发执行槽，
# 防止父级/兄弟子代理占死槽位导致多级监督树或同会话兄弟子任务饥饿死锁（建议 9.4 & 10.1）。
SUBAGENT_SLOT_ACTIVE_STATES: tuple[RunState, ...] = (
    RunState.RUNNING,
    RunState.CANCEL_REQUESTED,
)


def subagent_slot_scope_key(
    session_id: str | None,
    space_id: str | None,
    parent_run_id: str | None,
) -> str:
    """子代理并发槽位容器作用域键唯一真相源（worker/queue 与 sessions/delegation 共同复用）。"""
    if session_id is not None:
        return f"session:{session_id}"
    if space_id is not None:
        return f"space:{space_id}"
    return f"parent:{parent_run_id or ''}"


class CapacityScopeLevel(IntEnum):
    """全局锁获取顺序层级（从大作用域到小作用域，严禁先锁 Run 再反向锁容器）。"""

    TENANT = 10
    SPACE = 20
    PROJECT = 30
    SESSION = 40
    AUTOMATION = 50
    DELEGATION = 60
    RUN = 70


@dataclass(frozen=True, slots=True)
class CapacityLockKey:
    """带作用域层级与稳定 ID 的规范锁键，支持全局全序排序以彻底消除 AB-BA 死锁。"""

    level: CapacityScopeLevel
    stable_id: str

    @property
    def advisory_name(self) -> str:
        return self.stable_id


def subagent_capacity_lock_key(scope_key: str) -> CapacityLockKey:
    """将 subagent_slot_scope_key 映射至统一自顶向下锁层级（space -> session -> parent）。"""
    advisory = scope_key if scope_key.startswith("subagent_slot:") else f"subagent_slot:{scope_key}"
    raw = scope_key.removeprefix("subagent_slot:")
    if raw.startswith("space:"):
        return CapacityLockKey(CapacityScopeLevel.SPACE, advisory)
    if raw.startswith("session:"):
        return CapacityLockKey(CapacityScopeLevel.SESSION, advisory)
    return CapacityLockKey(CapacityScopeLevel.DELEGATION, advisory)


def sort_capacity_lock_keys(keys: Sequence[CapacityLockKey]) -> list[CapacityLockKey]:
    """按 (作用域层级升序, 稳定 ID 字典序) 去重并全序排列锁键。"""
    deduped = dict.fromkeys(keys)
    return sorted(deduped, key=lambda item: (int(item.level), item.stable_id))


CAPACITY_LOCK_ORDER_SPEC: dict[str, dict[str, str]] = {
    "subagent_claim_slot": {
        "scope": "cluster_db (PG pg_advisory_xact_lock + authoritative 1B claim tx)",
        "lock_order": "SPACE/SESSION/DELEGATION (subagent_slot:*) -> RUN (yp_agent_run)",
        "sqlite_semantics": "single-writer serialized tx with authoritative re-read",
    },
    "delegation_wakeup": {
        "scope": "cluster_db (PG pg_advisory_xact_lock)",
        "lock_order": "DELEGATION (delegation:{parent_run_id}) -> RUN_INTERRUPT -> RUN",
        "sqlite_semantics": "single-writer serialized tx",
    },
    "automation_dispatch_admission": {
        "scope": "cluster_db (PG pg_advisory_xact_lock + SELECT FOR UPDATE yp_automation)",
        "lock_order": "AUTOMATION (automation:{automation_id}) -> SESSION -> RUN",
        "sqlite_semantics": "single-writer serialized tx",
    },
    "model_provider_concurrency": {
        "scope": "cluster_redis_or_process_local (DistributedConcurrencyLimiter / AdaptiveRateLimiter)",
        "lock_order": "external_call_boundary_no_db_tx",
        "sqlite_semantics": "process-local fallback when redis_enabled=False",
    },
    "tool_call_concurrency": {
        "scope": "process_local_semaphore + cluster_redis_or_process_local_tool_slot",
        "lock_order": "external_call_boundary_no_db_tx",
        "sqlite_semantics": "process-local semaphore per run + tool execution slot",
    },
}


# ---------------------------------------------------------------------------
# 根任务预算快照与异常（SSOT 为 yp_agent_run 整型列 + yp_audit_event 操作台账）
# ---------------------------------------------------------------------------


class RootBudgetExceededError(RuntimeError):
    """根任务累计动作或模型调用预算耗尽（跨子代理与重试不可重置）。"""

    def __init__(self, message: str, *, budget_status: str = "exhausted") -> None:
        super().__init__(message)
        self.budget_status = budget_status


@dataclass(slots=True)
class RootBudgetSnapshot:
    """根任务累计预算四桶只读快照（由 yp_agent_run 整型列与活跃操作台账投影而成）。"""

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
        """区分未设限、可用、临时预留/待核对占满与永久耗尽四种动作配额状态。"""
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
