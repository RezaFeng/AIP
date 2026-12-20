# -*- coding: utf-8 -*-
"""分布式并发限流、三车道 QoS 分类与自适应速率治理原语（Redis Lua + 本地优雅降级）。"""

import asyncio
import base64
from bisect import bisect_right
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import IntEnum, StrEnum
import hashlib
import math
from random import uniform
import struct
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
# 根任务预算账本 v3 -> v4 滚动升级兼容契约与退出判据
# ---------------------------------------------------------------------------
# 1. 前向兼容（v4 写入 -> 未升级 v3 Worker `4c0f5b42` 读取）：
#    - `settled_stream_watermarks` 严格只序列化 `dict[str, int]`（仅表达连续前缀 `[1, W]`，
#      且仅在 `W >= 1` 时输出该键），确保旧版 v3 `int(v)` 解析永不抛出 `TypeError`；
#    - 严格高于 `W` 的离散已结算区间写入独立 v4 字段 `settled_stream_gap_ranges: dict[str, list[list[int]]]`，
#      旧版 v3 忽略未知键且不会误把空洞序号标为已结算；空洞补齐后自动并入整型水位线并删除 gap 键。
# 2. 后向兼容（v1/v2/v3 写入 -> v4 Worker 读取）：
#    - `from_dict()` 统一兼容 v1/v2 历史明细字典（缺明细生成可审计标记）、v3 单值水位线（自动挖空仍处于
#      unknown/in-flight 的序号）、过渡期 list 编码水位线，以及 v4 `settled_stream_watermarks` +
#      `settled_stream_gap_ranges` 双字段。
# 3. 热/冷 UNKNOWN 分层守恒：
#    - 序列化热状态 `unknown_model_ops` 严格封顶 `MAX_HOT_UNKNOWN_MODEL_OPS = 64`，超限条目按 FIFO
#      溢入 O(1) 标量 `spilled_unknown_*`（绝不转为 `settled_*`），全量明细同事务持久化至
#      `yp_audit_event(action="root_budget_op_unknown")`，迟到回执或核销经 `rehydrate_spilled_unknown_model_op`
#      无损还原结清。
# 4. 兼容退出判据：
#    - 集群全量 Worker 升级至 v4，且存量活跃任务中 `v < 4` 账本归零
#      (`SELECT count(*) FROM yp_agent_run WHERE is_deleted = 0 AND root_budget_state IS NOT NULL
#        AND COALESCE((root_budget_state->>'v')::int, 1) < 4
#        AND state NOT IN ('completed','failed','cancelled','timed_out')` 为 `0`) 后，
#      可退出过渡期 list 编码水位线与 v1/v2/v3 兼容读取分支。
ROOT_BUDGET_LEDGER_VERSION = 4
UNKNOWN_OPS_STORAGE_LEGACY_INLINE = "legacy_inline"
UNKNOWN_OPS_STORAGE_TIERED_V1 = "tiered_v1"
ACTION_LIMIT_SOURCE_EXPLICIT = "explicit"
ACTION_LIMIT_SOURCE_UNLIMITED = "unlimited"
ACTION_LIMIT_SOURCE_LEGACY_DEFAULT = "legacy_default"
ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN = "legacy_unknown"
_VALID_ACTION_LIMIT_SOURCES: frozenset[str] = frozenset(
    {
        ACTION_LIMIT_SOURCE_EXPLICIT,
        ACTION_LIMIT_SOURCE_UNLIMITED,
        ACTION_LIMIT_SOURCE_LEGACY_DEFAULT,
        ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN,
    }
)
MAX_RECENT_SETTLED_OPS = 512
MAX_SETTLED_STREAM_WATERMARKS = 64
MAX_ARCHIVED_STREAM_SUMMARIES = 128
MAX_INTERVALS_PER_STREAM = 32
MAX_TOTAL_HOT_INTERVALS = 128
MAX_HOT_UNKNOWN_MODEL_OPS = 64

_ARCHIVED_STREAM_ENTRY_STRUCT = struct.Struct(">8sI")

_KNOWN_MODEL_OP_ROLES: frozenset[str] = frozenset(
    {
        "primary",
        "compaction_summary",
        "subagent",
        "auxiliary",
        "retry",
        "summary",
        "compaction",
        "space_router",
        "memory_extraction",
        "admin_probe",
    }
)

_SEQUENTIAL_OP_PREFIXES: dict[str, tuple[str, ...]] = {
    "mc": ("model:", "step_usage:"),
    "mt": ("model:", "step_usage:"),
    "st": ("step:",),
    "ac": ("action:",),
}


def _normalize_model_prefix(prefix: str) -> str:
    """将已知角色前缀 `model:{role}:{run_id}:{attempt_token}` 规范化为角色无关流 `model:{run_id}:{attempt_token}`。"""
    if prefix.startswith("model:"):
        parts = prefix.split(":")
        # op_id 含尾段 :seq 时总段数 >= 5，等价于去掉 :seq 后的 prefix 段数 >= 4
        if len(parts) >= 4 and parts[1] in _KNOWN_MODEL_OP_ROLES:
            return f"model:{':'.join(parts[2:])}"
    return prefix


def _normalize_stream_key(stream_key: str) -> str:
    """将顺序流键规范化为角色无关的尝试级流键（兼容历史带 role 的水位键查找与反序列化）。"""
    domain, sep, rest = stream_key.partition(":")
    if sep and domain in ("mc", "mt"):
        return f"{domain}:{_normalize_model_prefix(rest)}"
    return stream_key


def _parse_sequential_op(domain: str, op_id: str) -> tuple[str, str, int] | None:
    """解析顺序流操作键，返回 (watermark_key, canonical_prefix, seq)；非顺序键返回 None。

    对 `model:{role}:{run_id}:{attempt_token}:{seq}`（识别已知角色且段数 >= 5）自动映射至
    角色无关的尝试级顺序流 `model:{run_id}:{attempt_token}` + `seq`，彻底消除跨角色序号空洞。
    """
    allowed = _SEQUENTIAL_OP_PREFIXES.get(domain)
    if not allowed or not op_id.startswith(allowed):
        return None
    prefix, sep, tail = op_id.rpartition(":")
    if not sep or not prefix or not tail or not tail.isascii() or not tail.isdigit():
        return None
    if tail[0] == "0":
        return None
    seq = int(tail)
    if seq < 1:
        return None
    canonical_prefix = _normalize_model_prefix(prefix) if domain in ("mc", "mt") else prefix
    return f"{domain}:{canonical_prefix}", canonical_prefix, seq


def _intervals_contains(intervals: Sequence[tuple[int, int]], seq: int) -> bool:
    if not intervals or seq < 1:
        return False
    idx = bisect_right(intervals, (seq, 1 << 62)) - 1
    if idx < 0:
        return False
    lo, hi = intervals[idx]
    return lo <= seq <= hi


def _intervals_add(
    intervals: Sequence[tuple[int, int]],
    lo: int,
    hi: int | None = None,
) -> tuple[list[tuple[int, int]], bool]:
    """向有序不相交合并区间集插入闭区间 [lo, hi]，自动合并重叠与相邻区间；返回 (新区间集, 是否存在新增整数)。"""
    add_lo = int(lo)
    add_hi = add_lo if hi is None else int(hi)
    if add_lo < 1 or add_hi < add_lo:
        return list(intervals), False
    if not intervals:
        return [(add_lo, add_hi)], True

    # 快速检查是否已完全被某个既有区间覆盖
    probe = bisect_right(intervals, (add_lo, 1 << 62)) - 1
    if probe >= 0 and intervals[probe][0] <= add_lo and intervals[probe][1] >= add_hi:
        return list(intervals), False

    merged: list[tuple[int, int]] = []
    cur_lo, cur_hi = add_lo, add_hi
    inserted = False
    for existing_lo, existing_hi in intervals:
        if existing_hi + 1 < cur_lo:
            merged.append((existing_lo, existing_hi))
        elif cur_hi + 1 < existing_lo:
            if not inserted:
                merged.append((cur_lo, cur_hi))
                inserted = True
            merged.append((existing_lo, existing_hi))
        else:
            cur_lo = min(cur_lo, existing_lo)
            cur_hi = max(cur_hi, existing_hi)
    if not inserted:
        merged.append((cur_lo, cur_hi))
    return merged, True


def _intervals_remove(intervals: Sequence[tuple[int, int]], seq: int) -> list[tuple[int, int]]:
    """从有序不相交区间集中扣减单点 seq（用于兼容旧版 v3 跨越 UNKNOWN 的单值水位线迁入）。"""
    if not intervals or seq < 1 or not _intervals_contains(intervals, seq):
        return list(intervals)
    out: list[tuple[int, int]] = []
    for lo, hi in intervals:
        if seq < lo or seq > hi:
            out.append((lo, hi))
        else:
            if lo < seq:
                out.append((lo, seq - 1))
            if seq < hi:
                out.append((seq + 1, hi))
    return out


def _intervals_max(intervals: Sequence[tuple[int, int]]) -> int:
    return intervals[-1][1] if intervals else 0


def _intervals_count(intervals: Sequence[tuple[int, int]]) -> int:
    return sum(hi - lo + 1 for lo, hi in intervals)


def _split_stream_intervals_for_v4(
    intervals: Sequence[tuple[int, int]],
) -> tuple[int, list[list[int]]]:
    """将有序不相交区间集拆分为 (连续 [1, W] 前缀高水位 W, 严格高于 W 的离散已结算空洞区间列表)。

    v4 序列化时 `settled_stream_watermarks` 仅输出 `W >= 1` 的整型值，保证旧版 v3 Worker (`4c0f5b42`)
    调用 `int(v)` 永不触发 `TypeError`；空洞之后的已结算区间独立存放于 `settled_stream_gap_ranges`。
    """
    if not intervals:
        return 0, []
    if intervals[0][0] == 1:
        prefix_w = int(intervals[0][1])
        gaps = [[int(lo), int(hi)] for lo, hi in intervals[1:]]
        return prefix_w, gaps
    return 0, [[int(lo), int(hi)] for lo, hi in intervals]


def _decode_stream_intervals(raw_val: Any) -> list[tuple[int, int]]:
    intervals: list[tuple[int, int]] = []
    if isinstance(raw_val, int) and not isinstance(raw_val, bool):
        if raw_val >= 1:
            return [(1, int(raw_val))]
        return []
    if isinstance(raw_val, (list, tuple)):
        for item in raw_val:
            if isinstance(item, int) and not isinstance(item, bool) and item >= 1:
                intervals, _ = _intervals_add(intervals, item, item)
            elif (
                isinstance(item, (list, tuple))
                and len(item) == 2
                and isinstance(item[0], int)
                and not isinstance(item[0], bool)
                and isinstance(item[1], int)
                and not isinstance(item[1], bool)
                and 1 <= item[0] <= item[1]
            ):
                intervals, _ = _intervals_add(intervals, int(item[0]), int(item[1]))
    return intervals


def _stream_archive_digest(stream_key: str) -> bytes:
    return hashlib.sha256(stream_key.encode("utf-8")).digest()[:8]


def _encode_archived_streams_b64(archived: dict[bytes, int]) -> str:
    if not archived:
        return ""
    buf = bytearray()
    for digest, hi in archived.items():
        if len(digest) == 8 and hi >= 1:
            buf.extend(_ARCHIVED_STREAM_ENTRY_STRUCT.pack(digest, min(int(hi), 0xFFFFFFFF)))
    if not buf:
        return ""
    return base64.b64encode(bytes(buf)).decode("ascii")


def _decode_archived_streams_b64(raw_b64: Any) -> dict[bytes, int]:
    if not isinstance(raw_b64, str) or not raw_b64.strip():
        return {}
    try:
        raw = base64.b64decode(raw_b64.encode("ascii"), validate=True)
    except Exception:
        return {}
    entry_size = _ARCHIVED_STREAM_ENTRY_STRUCT.size
    if len(raw) % entry_size != 0:
        return {}
    out: dict[bytes, int] = {}
    for offset in range(0, len(raw), entry_size):
        digest, hi = _ARCHIVED_STREAM_ENTRY_STRUCT.unpack_from(raw, offset)
        if hi >= 1:
            prev = out.get(digest, 0)
            if hi > prev:
                out[digest] = int(hi)
    return out


class _StreamWatermarkMap(dict[str, int]):
    """兼容映射视图：内部以规范化流键存储最高已结算序号，同时支持按历史带角色流键透明索引。"""

    def __getitem__(self, key: str) -> int:
        if super().__contains__(key):
            return super().__getitem__(key)
        norm = _normalize_stream_key(key)
        return super().__getitem__(norm)

    def get(self, key: Any, default: Any = None) -> Any:
        if super().__contains__(key):
            return super().__getitem__(key)
        if isinstance(key, str):
            norm = _normalize_stream_key(key)
            if super().__contains__(norm):
                return super().__getitem__(norm)
        return default

    def __contains__(self, key: object) -> bool:
        if super().__contains__(key):
            return True
        if isinstance(key, str):
            return super().__contains__(_normalize_stream_key(key))
        return False


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _recent_settled_token(domain: str, op_id: str) -> str:
    """生成固定长度上限的近期已结算去重键（短键直存、长键 80-bit SHA-256 指纹，保证 512 项 < 15 KiB）。"""
    raw = f"{domain}:{op_id}"
    if len(raw) <= 24:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:20]
    return f"{domain}#h:{digest}"


@dataclass(slots=True)
class RootUsageBudgetTracker:
    """根任务累计用量与并行子动作/模型调用/Token 预留结算核算器（v4 有界序列化状态，四桶独立守恒）。

    - 四桶独立核算：`settled_*`（仅真实回执确认消耗）、`in_flight_reserved_*`（在途预留）、
      `unknown_*`（保守未知占用，热 map 封顶 `MAX_HOT_UNKNOWN_MODEL_OPS=64` + O(1) 溢出标量，永不因容量溢出静默转入 settled）、
      `written_off_*`（显式核销估算）；
    - 顺序操作流（`model:{role}:{run_id}:{attempt}:{seq}` 规范化为角色无关尝试级流）以不相交合并整数区间集精确追踪，
      v4 序列化始终将连续前缀 `[1, W]` 以严格 `int` 写入 `settled_stream_watermarks`（滚动升级前向兼容 v3），
      严格高于 `W` 的离散区间写入 `settled_stream_gap_ranges`，空洞补齐后自动合并；
    - 超 64 条独立流经紧凑 base64 归档摘要封存，超 512 项非顺序缓冲或归档溢出时标记淘汰以便 DB 层回表精确去重；
    - 受控转交时支持将指定运行及其活跃后代的全部在途/热+冷 UNKNOWN 预留原子迁移至新根。
    """

    max_total_actions: int | None = None
    max_total_actions_source: str | None = None
    settled_actions: int = 0
    settled_subagent_spawns_count: int = 0
    reserved_by_action: dict[str, int] = field(default_factory=dict)
    unknown_pending_by_action: dict[str, int] = field(default_factory=dict)
    action_run_ids: dict[str, str] = field(default_factory=dict)
    max_model_calls: int | None = None
    settled_model_calls: int = 0
    reserved_model_calls_by_op: dict[str, int] = field(default_factory=dict)
    max_total_tokens: int | None = None
    settled_total_tokens: int = 0
    reserved_tokens_by_op: dict[str, int] = field(default_factory=dict)
    max_pending_unknown_model_ops: int | None = None
    unknown_model_ops: dict[str, dict[str, Any]] = field(default_factory=dict)
    unknown_ops_storage: str = UNKNOWN_OPS_STORAGE_TIERED_V1
    spilled_unknown_model_ops_count: int = 0
    spilled_unknown_model_calls: int = 0
    spilled_unknown_model_tokens: int = 0
    spilled_unknown_calls_by_role: dict[str, int] = field(default_factory=dict)
    spilled_unknown_tokens_by_role: dict[str, int] = field(default_factory=dict)
    written_off_model_calls: int = 0
    written_off_total_tokens: int = 0
    written_off_model_calls_by_role: dict[str, int] = field(default_factory=dict)
    written_off_tokens_by_role: dict[str, int] = field(default_factory=dict)
    model_op_run_ids: dict[str, str] = field(default_factory=dict)
    model_op_roles: dict[str, str] = field(default_factory=dict)
    settled_model_calls_by_role: dict[str, int] = field(default_factory=dict)
    settled_tokens_by_role: dict[str, int] = field(default_factory=dict)
    settled_steps: int = 0
    settled_stream_watermarks: dict[str, int] = field(default_factory=_StreamWatermarkMap)
    settled_stream_intervals: dict[str, list[tuple[int, int]]] = field(default_factory=dict)
    recent_settled_ops: list[str] = field(default_factory=list)
    compacted_settled_ops_count: int = 0
    evicted_settled_ops_count: int = 0
    legacy_missing_op_details: bool = False
    legacy_ledger_version: int | None = None
    legacy_audit_markers: list[str] = field(default_factory=list)
    _recent_settled_set: set[str] = field(default_factory=set, init=False, repr=False, compare=False)
    _archived_stream_watermarks: dict[bytes, int] = field(default_factory=dict, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.max_total_actions is not None and (
            isinstance(self.max_total_actions, bool)
            or not isinstance(self.max_total_actions, int)
            or self.max_total_actions < 1
        ):
            raise ValueError("max_total_actions 必须为 None 或正整数")
        if self.max_total_actions_source is None:
            self.max_total_actions_source = (
                ACTION_LIMIT_SOURCE_UNLIMITED
                if self.max_total_actions is None
                else ACTION_LIMIT_SOURCE_EXPLICIT
            )
        elif self.max_total_actions_source not in _VALID_ACTION_LIMIT_SOURCES:
            raise ValueError(f"非法的 max_total_actions_source: {self.max_total_actions_source}")

        deduped: list[str] = []
        seen: set[str] = set()
        for token in self.recent_settled_ops:
            if isinstance(token, str) and token and token not in seen:
                seen.add(token)
                deduped.append(token)
        if len(deduped) > MAX_RECENT_SETTLED_OPS:
            overflow = len(deduped) - MAX_RECENT_SETTLED_OPS
            deduped = deduped[overflow:]
            seen = set(deduped)
            self.compacted_settled_ops_count += overflow
            self.evicted_settled_ops_count += overflow
        self.recent_settled_ops = deduped
        self._recent_settled_set = seen

        normalized_intervals: dict[str, list[tuple[int, int]]] = {}
        for raw_key, raw_ivs in self.settled_stream_intervals.items():
            if not isinstance(raw_key, str) or not raw_key:
                continue
            norm_key = _normalize_stream_key(raw_key)
            cur = normalized_intervals.get(norm_key, [])
            for lo, hi in raw_ivs:
                cur, _ = _intervals_add(cur, lo, hi)
            if cur:
                normalized_intervals[norm_key] = cur
        for raw_key, raw_wm in self.settled_stream_watermarks.items():
            if not isinstance(raw_key, str) or not raw_key:
                continue
            norm_key = _normalize_stream_key(raw_key)
            decoded = _decode_stream_intervals(raw_wm)
            if decoded:
                cur = normalized_intervals.get(norm_key, [])
                for lo, hi in decoded:
                    cur, _ = _intervals_add(cur, lo, hi)
                if cur:
                    normalized_intervals[norm_key] = cur
        self.settled_stream_intervals = normalized_intervals
        self._sync_stream_watermarks_view()

    def _sync_stream_watermarks_view(self) -> None:
        wm_map = _StreamWatermarkMap()
        for key, intervals in self.settled_stream_intervals.items():
            hi = _intervals_max(intervals)
            if hi > 0:
                wm_map[key] = hi
        self.settled_stream_watermarks = wm_map

    def _set_stream_intervals(self, stream_key: str, intervals: list[tuple[int, int]]) -> None:
        self.settled_stream_intervals.pop(stream_key, None)
        if intervals:
            self.settled_stream_intervals[stream_key] = intervals
            self.settled_stream_watermarks.pop(stream_key, None)
            self.settled_stream_watermarks[stream_key] = _intervals_max(intervals)
        else:
            self.settled_stream_watermarks.pop(stream_key, None)

    @property
    def settled_subagent_spawns(self) -> int:
        """根任务树已结算的子代理派生次数（五维计量独立视图）。"""
        return max(0, int(self.settled_subagent_spawns_count))

    @property
    def settled_tool_actions(self) -> int:
        """根任务树已结算的副作用/工具动作次数（五维计量独立视图，不含子代理派生）。"""
        return max(0, self.settled_actions - self.settled_subagent_spawns)

    @property
    def committed_and_reserved(self) -> int:
        return self.settled_actions + sum(self.reserved_by_action.values()) + sum(self.unknown_pending_by_action.values())

    @property
    def remaining(self) -> int | None:
        if self.max_total_actions is None:
            return None
        return max(0, self.max_total_actions - self.committed_and_reserved)

    @property
    def action_budget_status(self) -> str:
        """区分未设限、可用、临时预留/待核对占满与永久耗尽四种动作配额状态。"""
        if self.max_total_actions is None:
            return "unlimited"
        if self.committed_and_reserved < self.max_total_actions:
            return "available"
        if self.settled_actions < self.max_total_actions:
            return "temporarily_reserved"
        return "exhausted"

    def format_action_budget_rejection(self, action_label: str = "工具操作") -> dict[str, Any]:
        """构建统一的动作配额拒绝载荷，明确区分临时在途预留与永久耗尽。"""
        status = self.action_budget_status
        reserved_count = sum(self.reserved_by_action.values())
        unknown_count = sum(self.unknown_pending_by_action.values())
        if status == "temporarily_reserved":
            message = (
                f"根任务累计操作配额暂被在途预留或待核对动作占满"
                f"（已结算 {self.settled_actions}/预留 {reserved_count}/待核对 {unknown_count}/上限 {self.max_total_actions}），"
                f"暂缓派发{action_label}，待预留释放后可重试"
            )
            retryable = True
        else:
            message = (
                f"根任务累计操作配额已耗尽"
                f"（已用/预留/待核对 {self.committed_and_reserved}/{self.max_total_actions}），"
                f"拒绝继续派发{action_label}"
            )
            retryable = False
        return {
            "error": "root_budget_exceeded",
            "budget_status": status,
            "settled_actions": int(self.settled_actions),
            "reserved_actions": int(reserved_count),
            "unknown_actions": int(unknown_count),
            "max_total_actions": int(self.max_total_actions) if self.max_total_actions is not None else None,
            "retryable": retryable,
            "message": message,
        }

    @property
    def in_flight_reserved_model_calls(self) -> int:
        return sum(self.reserved_model_calls_by_op.values())

    @property
    def unknown_model_ops_count(self) -> int:
        """总待结清 UNKNOWN 模型调用笔数（热状态 + 冷溢出 O(1) 精确守恒）。"""
        return len(self.unknown_model_ops) + max(0, int(self.spilled_unknown_model_ops_count))

    @property
    def unknown_model_calls(self) -> int:
        hot_calls = sum(
            max(0, int(item.get("calls") or 0))
            for item in self.unknown_model_ops.values()
            if isinstance(item, dict)
        )
        return hot_calls + max(0, int(self.spilled_unknown_model_calls))

    @property
    def unknown_model_tokens(self) -> int:
        hot_tokens = sum(
            max(0, int(item.get("reserved_tokens") or 0))
            for item in self.unknown_model_ops.values()
            if isinstance(item, dict)
        )
        return hot_tokens + max(0, int(self.spilled_unknown_model_tokens))

    @property
    def written_off_tokens(self) -> int:
        return max(0, int(self.written_off_total_tokens))

    @property
    def committed_and_reserved_model_calls(self) -> int:
        return (
            self.settled_model_calls
            + self.in_flight_reserved_model_calls
            + self.unknown_model_calls
            + self.written_off_model_calls
        )

    @property
    def remaining_model_calls(self) -> int | None:
        if self.max_model_calls is None:
            return None
        return max(0, self.max_model_calls - self.committed_and_reserved_model_calls)

    @property
    def in_flight_reserved_tokens(self) -> int:
        return sum(self.reserved_tokens_by_op.values())

    @property
    def committed_and_reserved_tokens(self) -> int:
        return (
            self.settled_total_tokens
            + self.in_flight_reserved_tokens
            + self.unknown_model_tokens
            + self.written_off_total_tokens
        )

    @property
    def remaining_tokens(self) -> int | None:
        if self.max_total_tokens is None:
            return None
        return max(0, self.max_total_tokens - self.committed_and_reserved_tokens)

    @property
    def needs_db_dedup_fallback(self) -> bool:
        """热缓存发生过淘汰或来源为缺明细旧账本时，指示 DB 层对未命中热状态的 op 回查 yp_audit_event。"""
        return self.evicted_settled_ops_count > 0 or self.legacy_missing_op_details

    @property
    def budget_buckets(self) -> dict[str, dict[str, int]]:
        """返回四桶独立核算与守恒视图：settled / in_flight_reserved / unknown / written_off。"""
        return {
            "settled": {
                "calls": int(self.settled_model_calls),
                "tokens": int(self.settled_total_tokens),
            },
            "in_flight_reserved": {
                "calls": int(self.in_flight_reserved_model_calls),
                "tokens": int(self.in_flight_reserved_tokens),
            },
            "unknown": {
                "calls": int(self.unknown_model_calls),
                "tokens": int(self.unknown_model_tokens),
            },
            "written_off": {
                "calls": int(self.written_off_model_calls),
                "tokens": int(self.written_off_total_tokens),
            },
        }

    @property
    def unknown_model_ops_audit_view(self) -> list[dict[str, Any]]:
        """返回全部待结清 UNKNOWN 模型调用的脱敏审计视图（不含提示词或响应载荷）。"""
        view: list[dict[str, Any]] = []
        for op_id, item in self.unknown_model_ops.items():
            if not isinstance(item, dict):
                continue
            view.append(
                {
                    "op_id": str(op_id),
                    "calls": max(0, int(item.get("calls") or 0)),
                    "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
                    "role": str(item.get("role") or "primary"),
                    "disposition": str(item.get("disposition") or "stream_interrupted_unknown"),
                    "run_id": str(item["run_id"]) if isinstance(item.get("run_id"), str) and item["run_id"] else None,
                    "updated_at": str(item["updated_at"]) if isinstance(item.get("updated_at"), str) and item["updated_at"] else None,
                }
            )
        return view

    @property
    def in_flight_model_ops(self) -> dict[str, dict[str, Any]]:
        """返回当前全部在途模型调用预留的结构化视图（严格 3 键：calls、reserved_tokens 与 run_id）。"""
        op_ids = set(self.reserved_model_calls_by_op) | set(self.reserved_tokens_by_op)
        return {
            op_id: {
                "calls": int(self.reserved_model_calls_by_op.get(op_id, 0)),
                "reserved_tokens": int(self.reserved_tokens_by_op.get(op_id, 0)),
                "run_id": self.model_op_run_ids.get(op_id),
            }
            for op_id in sorted(op_ids)
        }

    def _archived_stream_hi(self, stream_key: str) -> int:
        if not self._archived_stream_watermarks:
            return 0
        return int(self._archived_stream_watermarks.get(_stream_archive_digest(stream_key), 0))

    def _archive_sealed_stream(self, stream_key: str, intervals: Sequence[tuple[int, int]]) -> None:
        if not intervals:
            return
        if intervals[0][0] == 1:
            sealed_hi = int(intervals[0][1])
            digest = _stream_archive_digest(stream_key)
            prev = self._archived_stream_watermarks.pop(digest, 0)
            self._archived_stream_watermarks[digest] = max(prev, sealed_hi)
            while len(self._archived_stream_watermarks) > MAX_ARCHIVED_STREAM_SUMMARIES:
                # 优先淘汰已封存计数最小且最旧的轻量流，保护高调用量主流长期留在紧凑归档摘要中
                victim_digest = min(
                    self._archived_stream_watermarks,
                    key=lambda d: self._archived_stream_watermarks[d],
                )
                evicted_hi = self._archived_stream_watermarks.pop(victim_digest)
                self.evicted_settled_ops_count += max(1, int(evicted_hi))
            if len(intervals) > 1:
                self.evicted_settled_ops_count += _intervals_count(intervals[1:])
        else:
            self.evicted_settled_ops_count += _intervals_count(intervals)

    def _is_settled(self, domain: str, op_id: str) -> bool:
        if domain in ("mc", "mt") and op_id in self.unknown_model_ops:
            return False
        parsed = _parse_sequential_op(domain, op_id)
        if parsed is not None:
            watermark_key, _prefix, seq = parsed
            intervals = self.settled_stream_intervals.get(watermark_key)
            if intervals is not None and _intervals_contains(intervals, seq):
                return True
            archived_hi = self._archived_stream_hi(watermark_key)
            if archived_hi > 0 and seq <= archived_hi:
                return True
        return _recent_settled_token(domain, op_id) in self._recent_settled_set

    def _push_recent_settled(self, token: str) -> None:
        if token in self._recent_settled_set:
            return
        self.recent_settled_ops.append(token)
        self._recent_settled_set.add(token)
        while len(self.recent_settled_ops) > MAX_RECENT_SETTLED_OPS:
            evicted = self.recent_settled_ops.pop(0)
            self._recent_settled_set.discard(evicted)
            self.compacted_settled_ops_count += 1
            self.evicted_settled_ops_count += 1

    def _remove_recent_settled(self, token: str) -> bool:
        if token not in self._recent_settled_set:
            return False
        self._recent_settled_set.discard(token)
        with suppress(ValueError):
            self.recent_settled_ops.remove(token)
        return True

    def _active_stream_keys(self) -> set[str]:
        active: set[str] = set()
        for op_id in (
            *self.reserved_model_calls_by_op,
            *self.reserved_tokens_by_op,
            *self.unknown_model_ops,
        ):
            for dom in ("mc", "mt"):
                parsed = _parse_sequential_op(dom, op_id)
                if parsed is not None:
                    active.add(parsed[0])
        for action_id in (*self.reserved_by_action, *self.unknown_pending_by_action):
            parsed = _parse_sequential_op("ac", action_id)
            if parsed is not None:
                active.add(parsed[0])
        return active

    def _prune_stream_watermarks(self) -> None:
        # 1) 单流区间过多保护：裁剪最旧孤立段并标记淘汰以触发 DB 兜底，绝不跨越空洞误标已结算
        for key, intervals in list(self.settled_stream_intervals.items()):
            if len(intervals) <= MAX_INTERVALS_PER_STREAM:
                continue
            excess = len(intervals) - MAX_INTERVALS_PER_STREAM
            dropped = intervals[:excess]
            kept = intervals[excess:]
            if dropped and dropped[0][0] == 1:
                self._archive_sealed_stream(key, dropped)
            else:
                self.evicted_settled_ops_count += _intervals_count(dropped)
            self._set_stream_intervals(key, kept)

        # 2) 超 MAX_SETTLED_STREAM_WATERMARKS(64) 流数保护：优先淘汰非活跃旧流到紧凑 base64 归档摘要
        if len(self.settled_stream_intervals) > MAX_SETTLED_STREAM_WATERMARKS:
            active_keys = self._active_stream_keys()
            for key in list(self.settled_stream_intervals):
                if len(self.settled_stream_intervals) <= MAX_SETTLED_STREAM_WATERMARKS:
                    break
                if key in active_keys:
                    continue
                evicted_intervals = self.settled_stream_intervals.pop(key, [])
                self.settled_stream_watermarks.pop(key, None)
                self._archive_sealed_stream(key, evicted_intervals)

        # 3) 总热区间数保护：防止 64 条均带大量空洞的流撑破 24 KiB 热状态预算
        total_intervals = sum(len(ivs) for ivs in self.settled_stream_intervals.values())
        if total_intervals > MAX_TOTAL_HOT_INTERVALS:
            active_keys = self._active_stream_keys()
            for key in list(self.settled_stream_intervals):
                if total_intervals <= MAX_TOTAL_HOT_INTERVALS:
                    break
                if key in active_keys:
                    continue
                ivs = self.settled_stream_intervals[key]
                if len(ivs) <= 1:
                    continue
                self.settled_stream_intervals.pop(key, None)
                self.settled_stream_watermarks.pop(key, None)
                total_intervals -= len(ivs)
                self._archive_sealed_stream(key, ivs)

    def _record_settled(self, domain: str, op_id: str) -> bool:
        """登记已结算 op_id；若已存在于区间集、归档摘要或近期缓存则返回 False。"""
        parsed = _parse_sequential_op(domain, op_id)
        if parsed is not None:
            watermark_key, _prefix, seq = parsed
            intervals = self.settled_stream_intervals.get(watermark_key)
            if intervals is None:
                archived_hi = self._archived_stream_hi(watermark_key)
                if archived_hi > 0:
                    if seq <= archived_hi:
                        return False
                    self._archived_stream_watermarks.pop(_stream_archive_digest(watermark_key), None)
                    intervals = [(1, archived_hi)]
                else:
                    intervals = []
            merged, changed = _intervals_add(intervals, seq, seq)
            if not changed:
                return False
            self.compacted_settled_ops_count += 1
            self._set_stream_intervals(watermark_key, merged)
            self._prune_stream_watermarks()
            return True
        token = _recent_settled_token(domain, op_id)
        if token in self._recent_settled_set:
            return False
        self._push_recent_settled(token)
        return True

    def is_action_settled(self, action_id: str) -> bool:
        return self._is_settled("ac", action_id)

    def is_model_calls_settled(self, op_id: str) -> bool:
        return self._is_settled("mc", op_id)

    def is_model_tokens_settled(self, op_id: str) -> bool:
        return self._is_settled("mt", op_id)

    def is_step_settled(self, step_op_id: str) -> bool:
        return self._is_settled("st", step_op_id)

    def reserve(self, action_id: str, units: int = 1, *, run_id: str | None = None) -> bool:
        """按 action_id 幂等预留动作配额并登记所属 run_id；超限时返回 False。"""
        if units <= 0:
            return True
        if action_id in self.reserved_by_action or action_id in self.unknown_pending_by_action or self.is_action_settled(action_id):
            if run_id and not self.is_action_settled(action_id):
                self.action_run_ids.setdefault(action_id, str(run_id))
            return True
        if self.max_total_actions is not None and self.committed_and_reserved + units > self.max_total_actions:
            return False
        self.reserved_by_action[action_id] = int(units)
        if run_id:
            self.action_run_ids[action_id] = str(run_id)
        return True

    def settle(self, action_id: str, *, actual_units: int, unknown: bool = False) -> None:
        """按 action_id 幂等结算实际动作消耗；若动作进入 UNKNOWN 则保留待核对额度直至核对结束。"""
        if self.is_action_settled(action_id):
            return
        reserved = self.reserved_by_action.pop(action_id, 0)
        if unknown:
            self.unknown_pending_by_action[action_id] = max(reserved, max(1, int(actual_units)))
            return
        self.unknown_pending_by_action.pop(action_id, None)
        self.action_run_ids.pop(action_id, None)
        final_units = max(0, int(actual_units))
        self._record_settled("ac", action_id)
        self.settled_actions += final_units
        if action_id.startswith("subagent:"):
            self.settled_subagent_spawns_count += final_units

    def release(self, action_id: str) -> None:
        """释放未实际发生或启动前取消的预留动作配额（不计入已结算消费，允许后续新动作重新申请）。"""
        self.reserved_by_action.pop(action_id, None)
        self.unknown_pending_by_action.pop(action_id, None)
        self.action_run_ids.pop(action_id, None)

    @property
    def needs_unknown_cold_backfill(self) -> bool:
        """历史扁平账本（含早期无 unknown_ops_storage 标记的 v4 账本）在冷明细回填完成前严禁溢出丢弃身份。"""
        return self.unknown_ops_storage != UNKNOWN_OPS_STORAGE_TIERED_V1

    def mark_unknown_ops_storage_tiered(self) -> int:
        """仅在权威写事务已完成冷明细表幂等回填后调用，切入 tiered_v1 并执行热集合封顶溢出。"""
        self.unknown_ops_storage = UNKNOWN_OPS_STORAGE_TIERED_V1
        return self._spill_overflow_unknown_model_ops()

    def _spill_overflow_unknown_model_ops(self) -> int:
        """将超出 MAX_HOT_UNKNOWN_MODEL_OPS(64) 的最旧热 UNKNOWN 条目溢入 O(1) 冷标量聚合（绝不转为 settled）。"""
        if self.unknown_ops_storage != UNKNOWN_OPS_STORAGE_TIERED_V1:
            return 0
        spilled = 0
        while len(self.unknown_model_ops) > MAX_HOT_UNKNOWN_MODEL_OPS:
            oldest_op_id = next(iter(self.unknown_model_ops))
            entry = self.unknown_model_ops.pop(oldest_op_id)
            if not isinstance(entry, dict):
                continue
            calls = max(0, int(entry.get("calls") or 0))
            tokens = max(0, int(entry.get("reserved_tokens") or 0))
            role = str(entry.get("role") or "primary").strip() or "primary"
            self.spilled_unknown_model_ops_count += 1
            self.spilled_unknown_model_calls += calls
            self.spilled_unknown_model_tokens += tokens
            if calls > 0:
                self.spilled_unknown_calls_by_role[role] = (
                    int(self.spilled_unknown_calls_by_role.get(role, 0)) + calls
                )
            if tokens > 0:
                self.spilled_unknown_tokens_by_role[role] = (
                    int(self.spilled_unknown_tokens_by_role.get(role, 0)) + tokens
                )
            spilled += 1
        return spilled

    def _decrement_spilled_unknown_totals(self, *, calls: int, reserved_tokens: int, role: str) -> None:
        if self.spilled_unknown_model_ops_count <= 0:
            return
        eff_calls = max(0, int(calls))
        eff_tokens = max(0, int(reserved_tokens))
        eff_role = str(role or "primary").strip() or "primary"
        self.spilled_unknown_model_ops_count = max(0, int(self.spilled_unknown_model_ops_count) - 1)
        dec_calls = min(eff_calls, max(0, int(self.spilled_unknown_model_calls)))
        dec_tokens = min(eff_tokens, max(0, int(self.spilled_unknown_model_tokens)))
        self.spilled_unknown_model_calls = max(0, int(self.spilled_unknown_model_calls) - dec_calls)
        self.spilled_unknown_model_tokens = max(0, int(self.spilled_unknown_model_tokens) - dec_tokens)
        if dec_calls > 0:
            rem_calls = max(0, int(self.spilled_unknown_calls_by_role.get(eff_role, 0)) - dec_calls)
            if rem_calls > 0:
                self.spilled_unknown_calls_by_role[eff_role] = rem_calls
            else:
                self.spilled_unknown_calls_by_role.pop(eff_role, None)
        if dec_tokens > 0:
            rem_tokens = max(0, int(self.spilled_unknown_tokens_by_role.get(eff_role, 0)) - dec_tokens)
            if rem_tokens > 0:
                self.spilled_unknown_tokens_by_role[eff_role] = rem_tokens
            else:
                self.spilled_unknown_tokens_by_role.pop(eff_role, None)

    def rehydrate_spilled_unknown_model_op(
        self,
        op_id: str,
        *,
        calls: int,
        reserved_tokens: int,
        role: str = "primary",
        run_id: str | None = None,
        disposition: str = "stream_interrupted_unknown",
        updated_at: str | None = None,
    ) -> bool:
        """从冷明细存储（yp_audit_event）将单笔已溢出的 UNKNOWN 模型调用无损还原回热 map 并扣减冷标量。"""
        if op_id in self.unknown_model_ops or self.spilled_unknown_model_ops_count <= 0:
            return False
        if self.is_model_calls_settled(op_id) or self.is_model_tokens_settled(op_id):
            return False
        eff_calls = max(0, int(calls))
        eff_tokens = max(0, int(reserved_tokens))
        eff_role = str(role or "primary").strip() or "primary"
        eff_disposition = str(disposition or "stream_interrupted_unknown").strip() or "stream_interrupted_unknown"
        self._decrement_spilled_unknown_totals(calls=eff_calls, reserved_tokens=eff_tokens, role=eff_role)
        entry: dict[str, Any] = {
            "calls": eff_calls,
            "reserved_tokens": eff_tokens,
            "role": eff_role,
            "disposition": eff_disposition,
        }
        if isinstance(updated_at, str) and updated_at.strip():
            entry["updated_at"] = updated_at.strip()
        if isinstance(run_id, str) and run_id.strip():
            entry["run_id"] = run_id.strip()
        self.unknown_model_ops[op_id] = entry
        return True

    def reserve_model_call(
        self,
        op_id: str,
        calls: int = 1,
        *,
        reserve_tokens: int = 0,
        run_id: str | None = None,
        role: str = "primary",
        max_pending_unknown_model_ops: int | None = None,
    ) -> tuple[bool, str | None]:
        """按 op_id 幂等预留根任务模型调用与在途 Token 额度（含主模型、摘要压缩、子代理与重试），防止并发请求超发。"""
        units = max(0, int(calls))
        eff_reserve_tokens = max(0, int(reserve_tokens))
        clean_role = str(role or "primary").strip() or "primary"
        already_settled = self.is_model_calls_settled(op_id)
        if (
            op_id in self.reserved_model_calls_by_op
            or op_id in self.reserved_tokens_by_op
            or op_id in self.unknown_model_ops
            or already_settled
        ):
            if run_id and not already_settled and op_id not in self.unknown_model_ops:
                self.model_op_run_ids.setdefault(op_id, str(run_id))
            if not already_settled and op_id not in self.unknown_model_ops:
                self.model_op_roles.setdefault(op_id, clean_role)
            return True, None
        eff_max_pending_unknown = (
            max(1, int(max_pending_unknown_model_ops))
            if max_pending_unknown_model_ops is not None
            else (
                max(1, int(self.max_pending_unknown_model_ops))
                if self.max_pending_unknown_model_ops is not None
                else None
            )
        )
        if eff_max_pending_unknown is not None and self.unknown_model_ops_count >= eff_max_pending_unknown:
            return False, "root_unknown_model_ops_backpressure_exceeded"
        if self.max_total_tokens is not None:
            if self.committed_and_reserved_tokens >= self.max_total_tokens:
                return False, "root_tokens_budget_exceeded"
            if eff_reserve_tokens > 0 and self.committed_and_reserved_tokens + eff_reserve_tokens > self.max_total_tokens:
                return False, "root_tokens_budget_exceeded"
        if units > 0 and self.max_model_calls is not None:
            if self.committed_and_reserved_model_calls + units > self.max_model_calls:
                return False, "root_model_calls_budget_exceeded"
        if units > 0:
            self.reserved_model_calls_by_op[op_id] = units
        if eff_reserve_tokens > 0:
            self.reserved_tokens_by_op[op_id] = eff_reserve_tokens
        if units > 0 or eff_reserve_tokens > 0:
            self.model_op_roles[op_id] = clean_role
            if run_id:
                self.model_op_run_ids[op_id] = str(run_id)
        return True, None

    def mark_model_call_unknown(
        self,
        op_id: str,
        *,
        calls: int = 1,
        estimated_tokens: int | None = None,
        run_id: str | None = None,
        role: str | None = None,
        disposition: str = "stream_interrupted_unknown",
        updated_at: str | None = None,
    ) -> None:
        """流式请求在流已打开后异常中断/取消且无最终用量回执时，保留保守 UNKNOWN 占用（永不静默自动转入 settled）。"""
        reserved_calls = self.reserved_model_calls_by_op.pop(op_id, 0)
        reserved_tokens = self.reserved_tokens_by_op.pop(op_id, 0)
        stored_run_id = self.model_op_run_ids.pop(op_id, None)
        stored_role = self.model_op_roles.pop(op_id, None)
        if self.is_model_calls_settled(op_id) or self.is_model_tokens_settled(op_id):
            return
        existing = self.unknown_model_ops.get(op_id)
        existing_calls = int(existing.get("calls") or 0) if isinstance(existing, dict) else 0
        existing_tokens = int(existing.get("reserved_tokens") or 0) if isinstance(existing, dict) else 0
        eff_calls = max(existing_calls, reserved_calls, max(1, int(calls)))
        candidate_tokens = (
            int(estimated_tokens)
            if estimated_tokens is not None and int(estimated_tokens) > 0
            else reserved_tokens
        )
        eff_tokens = max(existing_tokens, max(0, candidate_tokens))
        eff_run_id = (
            str(run_id or stored_run_id or (existing.get("run_id") if isinstance(existing, dict) else "") or "")
            or None
        )
        eff_role = (
            str(role or stored_role or (existing.get("role") if isinstance(existing, dict) else "") or "primary").strip()
            or "primary"
        )
        eff_disposition = str(disposition or "stream_interrupted_unknown").strip() or "stream_interrupted_unknown"
        eff_updated_at = (
            str(updated_at).strip()
            if isinstance(updated_at, str) and updated_at.strip()
            else _utc_now_iso()
        )
        entry: dict[str, Any] = {
            "calls": eff_calls,
            "reserved_tokens": eff_tokens,
            "role": eff_role,
            "disposition": eff_disposition,
            "updated_at": eff_updated_at,
        }
        if eff_run_id:
            entry["run_id"] = eff_run_id
        self.unknown_model_ops.pop(op_id, None)
        self.unknown_model_ops[op_id] = entry
        self._spill_overflow_unknown_model_ops()

    def write_off_unknown_model_call(
        self,
        op_id: str,
        *,
        calls: int | None = None,
        tokens: int | None = None,
        reason: str = "operator_write_off",
    ) -> dict[str, Any] | None:
        """显式核销处于 UNKNOWN 状态的模型调用：仅迁入 written_off_* 桶，严禁混入已确认消耗 settled_*。

        若 op_id 不在 unknown_model_ops 中（已结算、已核销或不存在），幂等返回 None。
        """
        entry = self.unknown_model_ops.pop(op_id, None)
        if not isinstance(entry, dict):
            return None
        prev_calls = max(0, int(entry.get("calls") or 0))
        prev_tokens = max(0, int(entry.get("reserved_tokens") or 0))
        eff_calls = prev_calls if calls is None else max(0, int(calls))
        eff_tokens = prev_tokens if tokens is None else max(0, int(tokens))
        eff_role = str(entry.get("role") or "primary").strip() or "primary"
        clean_reason = str(reason or "operator_write_off").strip()[:64] or "operator_write_off"

        self._record_settled("mc", op_id)
        self._record_settled("mt", op_id)

        if eff_calls > 0:
            self.written_off_model_calls += eff_calls
            self.written_off_model_calls_by_role[eff_role] = (
                int(self.written_off_model_calls_by_role.get(eff_role, 0)) + eff_calls
            )
        if eff_tokens > 0:
            self.written_off_total_tokens += eff_tokens
            self.written_off_tokens_by_role[eff_role] = (
                int(self.written_off_tokens_by_role.get(eff_role, 0)) + eff_tokens
            )
        return {
            "op_id": op_id,
            "role": eff_role,
            "written_off_calls": eff_calls,
            "written_off_tokens": eff_tokens,
            "previous_unknown_calls": prev_calls,
            "previous_unknown_tokens": prev_tokens,
            "reason": clean_reason,
        }

    def _settle_model_usage_with_receipt(
        self,
        op_id: str,
        *,
        model_calls: int = 0,
        total_tokens: int = 0,
        steps: int = 0,
        role: str | None = None,
    ) -> dict[str, Any]:
        """执行模型用量幂等结算并返回结构化变更摘要（供持久化层写入脱敏审计回执）。"""
        had_reserved = (
            op_id in self.reserved_model_calls_by_op or op_id in self.reserved_tokens_by_op
        )
        self.reserved_model_calls_by_op.pop(op_id, None)
        self.reserved_tokens_by_op.pop(op_id, None)
        self.model_op_run_ids.pop(op_id, None)
        stored_role = self.model_op_roles.pop(op_id, None)
        unknown_entry = self.unknown_model_ops.pop(op_id, None)
        unknown_role = unknown_entry.get("role") if isinstance(unknown_entry, dict) else None
        eff_role = str(role or stored_role or unknown_role or "primary").strip() or "primary"
        calls = max(0, int(model_calls))
        tokens = max(0, int(total_tokens))
        step_inc = max(0, int(steps))
        settled_calls_delta = 0
        settled_tokens_delta = 0
        closed_domains: list[str] = []

        if calls > 0 and (unknown_entry is not None or not self.is_model_calls_settled(op_id)):
            if not self._record_settled("mc", op_id) and unknown_entry is not None:
                self.compacted_settled_ops_count += 1
            closed_domains.append("mc")
            self.settled_model_calls += calls
            settled_calls_delta = calls
            self.settled_model_calls_by_role[eff_role] = int(self.settled_model_calls_by_role.get(eff_role, 0)) + calls
            if (
                tokens == 0
                and _parse_sequential_op("mt", op_id) is not None
                and (unknown_entry is not None or not self.is_model_tokens_settled(op_id))
            ):
                if not self._record_settled("mt", op_id) and unknown_entry is not None:
                    self.compacted_settled_ops_count += 1
                closed_domains.append("mt")
        if tokens > 0 and (unknown_entry is not None or not self.is_model_tokens_settled(op_id)):
            if not self._record_settled("mt", op_id) and unknown_entry is not None:
                self.compacted_settled_ops_count += 1
            if "mt" not in closed_domains:
                closed_domains.append("mt")
            self.settled_total_tokens += tokens
            settled_tokens_delta = tokens
            self.settled_tokens_by_role[eff_role] = int(self.settled_tokens_by_role.get(eff_role, 0)) + tokens
        if unknown_entry is not None and calls == 0 and tokens == 0:
            self._record_settled("mc", op_id)
            self._record_settled("mt", op_id)
            closed_domains = ["mc", "mt"]

        step_delta = 0
        if step_inc > 0:
            before_steps = self.settled_steps
            self.settle_step(op_id, steps=step_inc)
            step_delta = self.settled_steps - before_steps
            if step_delta > 0 and "st" not in closed_domains:
                closed_domains.append("st")

        changed = had_reserved or unknown_entry is not None or bool(closed_domains) or step_delta > 0
        return {
            "changed": changed,
            "had_reserved": had_reserved,
            "had_unknown": unknown_entry is not None,
            "settled_calls_delta": settled_calls_delta,
            "settled_tokens_delta": settled_tokens_delta,
            "step_delta": step_delta,
            "closed_domains": closed_domains,
            "role": eff_role,
        }

    def settle_model_usage(
        self,
        op_id: str,
        *,
        model_calls: int = 0,
        total_tokens: int = 0,
        steps: int = 0,
        role: str | None = None,
    ) -> None:
        """按 op_id 幂等结算根任务累计模型调用次数与 Token 消耗（按角色分列明细），并释放对应在途/UNKNOWN 预留额度。"""
        self._settle_model_usage_with_receipt(
            op_id,
            model_calls=model_calls,
            total_tokens=total_tokens,
            steps=steps,
            role=role,
        )

    def settle_step(self, step_op_id: str, *, steps: int = 1) -> None:
        """按步骤检查点业务身份 step_op_id 独立幂等结算 Agent 推理步数（与模型请求提前结算完全正交）。"""
        step_inc = max(0, int(steps))
        if step_inc > 0 and not self.is_step_settled(step_op_id):
            self._record_settled("st", step_op_id)
            self.settled_steps += step_inc

    def release_model_call(self, op_id: str) -> None:
        """释放发包前中止（not_sent）的模型调用与 Token 预留额度（不清除已确认的 unknown_model_ops）；
        对单调顺序 model:* 流以 0 消耗闭合区间空洞，防止后续 seq 区间碎片化。
        """
        self.reserved_model_calls_by_op.pop(op_id, None)
        self.reserved_tokens_by_op.pop(op_id, None)
        self.model_op_run_ids.pop(op_id, None)
        self.model_op_roles.pop(op_id, None)
        if op_id not in self.unknown_model_ops and _parse_sequential_op("mc", op_id) is not None:
            self._record_settled("mc", op_id)
            self._record_settled("mt", op_id)

    def holds_model_op(self, op_id: str) -> bool:
        return (
            op_id in self.reserved_model_calls_by_op
            or op_id in self.reserved_tokens_by_op
            or op_id in self.unknown_model_ops
        )

    def holds_action(self, action_id: str) -> bool:
        return action_id in self.reserved_by_action or action_id in self.unknown_pending_by_action

    @staticmethod
    def _action_belongs_to_runs(
        action_id: str,
        owner_run_id: str | None,
        run_id_set: set[str],
        extra_action_ids: set[str],
    ) -> str | None:
        if owner_run_id and owner_run_id in run_id_set:
            return owner_run_id
        if action_id.startswith("subagent:"):
            candidate = action_id[len("subagent:") :].strip()
            if candidate in run_id_set:
                return candidate
        if action_id in extra_action_ids:
            return owner_run_id
        return None

    @staticmethod
    def _model_op_belongs_to_runs(
        op_id: str,
        owner_run_id: str | None,
        run_id_set: set[str],
    ) -> str | None:
        if owner_run_id and owner_run_id in run_id_set:
            return owner_run_id
        if op_id.startswith("model:"):
            parts = op_id.split(":")
            for seg in parts[1:3]:
                if seg in run_id_set:
                    return seg
        return None

    def collect_run_reservations(
        self,
        run_ids: Sequence[str],
        *,
        extra_action_ids: Sequence[str] = (),
        ensure_subagent_run_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """收集指定运行集合在当前根上的全部在途动作（含 UNKNOWN）与模型调用/Token 预留（含 unknown_model_ops，纯只读）。"""
        run_id_set = {str(rid).strip() for rid in run_ids if str(rid).strip()}
        extra_set = {str(aid).strip() for aid in extra_action_ids if str(aid).strip()}

        reserved_actions: dict[str, int] = {}
        unknown_actions: dict[str, int] = {}
        action_owners: dict[str, str] = {}
        for act_id, units in self.reserved_by_action.items():
            owner = self._action_belongs_to_runs(act_id, self.action_run_ids.get(act_id), run_id_set, extra_set)
            if owner is not None or act_id in extra_set:
                reserved_actions[act_id] = int(units)
                if owner:
                    action_owners[act_id] = owner
        for act_id, units in self.unknown_pending_by_action.items():
            owner = self._action_belongs_to_runs(act_id, self.action_run_ids.get(act_id), run_id_set, extra_set)
            if owner is not None or act_id in extra_set:
                unknown_actions[act_id] = int(units)
                if owner:
                    action_owners[act_id] = owner
        for rid in ensure_subagent_run_ids:
            cleaned_rid = str(rid).strip()
            if not cleaned_rid:
                continue
            sub_key = f"subagent:{cleaned_rid}"
            if sub_key not in reserved_actions and sub_key not in unknown_actions and not self.is_action_settled(sub_key):
                reserved_actions[sub_key] = 1
                action_owners[sub_key] = cleaned_rid

        reserved_model_calls: dict[str, int] = {}
        reserved_tokens: dict[str, int] = {}
        model_owners: dict[str, str] = {}
        model_roles: dict[str, str] = {}
        for op_id in set(self.reserved_model_calls_by_op) | set(self.reserved_tokens_by_op):
            owner = self._model_op_belongs_to_runs(op_id, self.model_op_run_ids.get(op_id), run_id_set)
            if owner is not None:
                if op_id in self.reserved_model_calls_by_op:
                    reserved_model_calls[op_id] = int(self.reserved_model_calls_by_op[op_id])
                if op_id in self.reserved_tokens_by_op:
                    reserved_tokens[op_id] = int(self.reserved_tokens_by_op[op_id])
                model_owners[op_id] = owner
                if op_id in self.model_op_roles:
                    model_roles[op_id] = self.model_op_roles[op_id]

        unknown_model_ops_bundle: dict[str, dict[str, Any]] = {}
        for op_id, item in self.unknown_model_ops.items():
            if not isinstance(item, dict):
                continue
            raw_owner = item.get("run_id")
            owner = self._model_op_belongs_to_runs(
                op_id,
                str(raw_owner) if isinstance(raw_owner, str) and raw_owner else None,
                run_id_set,
            )
            if owner is not None:
                bundled: dict[str, Any] = {
                    "calls": max(0, int(item.get("calls") or 0)),
                    "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
                    "run_id": owner,
                    "role": str(item.get("role") or "primary"),
                    "disposition": str(item.get("disposition") or "stream_interrupted_unknown"),
                }
                if isinstance(item.get("updated_at"), str) and item["updated_at"]:
                    bundled["updated_at"] = str(item["updated_at"])
                unknown_model_ops_bundle[op_id] = bundled

        return {
            "reserved_actions": reserved_actions,
            "unknown_actions": unknown_actions,
            "action_owners": action_owners,
            "reserved_model_calls": reserved_model_calls,
            "reserved_tokens": reserved_tokens,
            "unknown_model_ops": unknown_model_ops_bundle,
            "spilled_unknown_model_ops": {},
            "model_owners": model_owners,
            "model_roles": model_roles,
        }

    def can_accept_transferred_reservations(
        self,
        bundle: dict[str, Any],
        *,
        max_pending_unknown_model_ops: int | None = None,
    ) -> tuple[bool, str | None]:
        """原子预检目标根能否完整承接迁入的全部在途动作、模型调用、热/冷 UNKNOWN 与 Token 预留（不修改状态）。"""
        reserved_actions: dict[str, int] = bundle.get("reserved_actions") or {}
        unknown_actions: dict[str, int] = bundle.get("unknown_actions") or {}
        reserved_model_calls: dict[str, int] = bundle.get("reserved_model_calls") or {}
        reserved_tokens: dict[str, int] = bundle.get("reserved_tokens") or {}
        unknown_model_ops_in: dict[str, dict[str, Any]] = {
            **(bundle.get("spilled_unknown_model_ops") or {}),
            **(bundle.get("unknown_model_ops") or {}),
        }

        existing_actions = set(self.reserved_by_action) | set(self.unknown_pending_by_action)
        add_actions = sum(
            int(v)
            for k, v in reserved_actions.items()
            if k not in existing_actions and not self.is_action_settled(k) and int(v) > 0
        )
        add_actions += sum(
            int(v)
            for k, v in unknown_actions.items()
            if k not in existing_actions and not self.is_action_settled(k) and int(v) > 0
        )
        if (
            self.max_total_actions is not None
            and add_actions > 0
            and self.committed_and_reserved + add_actions > self.max_total_actions
        ):
            return False, "root_actions_budget_exceeded"

        new_unknown_ops_count = sum(
            1
            for k, item in unknown_model_ops_in.items()
            if isinstance(item, dict)
            and k not in self.unknown_model_ops
            and not self.is_model_calls_settled(k)
            and not self.is_model_tokens_settled(k)
        )
        eff_max_pending_unknown = (
            max(1, int(max_pending_unknown_model_ops))
            if max_pending_unknown_model_ops is not None
            else (
                max(1, int(self.max_pending_unknown_model_ops))
                if self.max_pending_unknown_model_ops is not None
                else None
            )
        )
        if (
            eff_max_pending_unknown is not None
            and new_unknown_ops_count > 0
            and self.unknown_model_ops_count + new_unknown_ops_count > eff_max_pending_unknown
        ):
            return False, "root_unknown_model_ops_backpressure_exceeded"

        add_model_calls = sum(
            int(v)
            for k, v in reserved_model_calls.items()
            if k not in self.reserved_model_calls_by_op
            and k not in self.unknown_model_ops
            and not self.is_model_calls_settled(k)
            and int(v) > 0
        )
        add_model_calls += sum(
            max(0, int(item.get("calls") or 0))
            for k, item in unknown_model_ops_in.items()
            if isinstance(item, dict)
            and k not in self.unknown_model_ops
            and not self.is_model_calls_settled(k)
        )
        if add_model_calls > 0 and self.max_model_calls is not None:
            if self.committed_and_reserved_model_calls + add_model_calls > self.max_model_calls:
                return False, "root_model_calls_budget_exceeded"

        add_tokens = sum(
            int(v)
            for k, v in reserved_tokens.items()
            if k not in self.reserved_tokens_by_op
            and k not in self.unknown_model_ops
            and not self.is_model_tokens_settled(k)
            and int(v) > 0
        )
        add_tokens += sum(
            max(0, int(item.get("reserved_tokens") or 0))
            for k, item in unknown_model_ops_in.items()
            if isinstance(item, dict)
            and k not in self.unknown_model_ops
            and not self.is_model_tokens_settled(k)
        )
        if self.max_total_tokens is not None:
            if add_tokens > 0 and self.committed_and_reserved_tokens + add_tokens > self.max_total_tokens:
                return False, "root_tokens_budget_exceeded"
            if (add_model_calls > 0 or add_tokens > 0) and self.committed_and_reserved_tokens >= self.max_total_tokens:
                return False, "root_tokens_budget_exceeded"

        return True, None

    def remove_transferred_reservations(self, bundle: dict[str, Any]) -> None:
        """从旧根干净移除已成功迁出的全部在途/UNKNOWN 预留。"""
        for act_id in bundle.get("reserved_actions") or ():
            self.reserved_by_action.pop(act_id, None)
            self.action_run_ids.pop(act_id, None)
        for act_id in bundle.get("unknown_actions") or ():
            self.unknown_pending_by_action.pop(act_id, None)
            self.action_run_ids.pop(act_id, None)
        for op_id in set(bundle.get("reserved_model_calls") or ()) | set(bundle.get("reserved_tokens") or ()):
            self.reserved_model_calls_by_op.pop(op_id, None)
            self.reserved_tokens_by_op.pop(op_id, None)
            self.model_op_run_ids.pop(op_id, None)
            self.model_op_roles.pop(op_id, None)
        for op_id in bundle.get("unknown_model_ops") or ():
            self.unknown_model_ops.pop(op_id, None)
        for op_id, item in (bundle.get("spilled_unknown_model_ops") or {}).items():
            if op_id in self.unknown_model_ops:
                self.unknown_model_ops.pop(op_id, None)
            elif isinstance(item, dict) and self.spilled_unknown_model_ops_count > 0:
                self._decrement_spilled_unknown_totals(
                    calls=max(0, int(item.get("calls") or 0)),
                    reserved_tokens=max(0, int(item.get("reserved_tokens") or 0)),
                    role=str(item.get("role") or "primary"),
                )

    def apply_transferred_reservations(self, bundle: dict[str, Any]) -> None:
        """在目标根登记已通过容量预检的迁入在途/UNKNOWN 预留（幂等，不重复累计已存在键）。"""
        action_owners: dict[str, str] = bundle.get("action_owners") or {}
        model_owners: dict[str, str] = bundle.get("model_owners") or {}
        model_roles: dict[str, str] = bundle.get("model_roles") or {}
        for act_id, units in (bundle.get("reserved_actions") or {}).items():
            if int(units) <= 0:
                continue
            if (
                act_id not in self.reserved_by_action
                and act_id not in self.unknown_pending_by_action
                and not self.is_action_settled(act_id)
            ):
                self.reserved_by_action[act_id] = int(units)
                if act_id in action_owners:
                    self.action_run_ids[act_id] = action_owners[act_id]
        for act_id, units in (bundle.get("unknown_actions") or {}).items():
            if int(units) <= 0:
                continue
            if act_id not in self.unknown_pending_by_action and not self.is_action_settled(act_id):
                self.reserved_by_action.pop(act_id, None)
                self.unknown_pending_by_action[act_id] = int(units)
                if act_id in action_owners:
                    self.action_run_ids[act_id] = action_owners[act_id]
        for op_id, calls in (bundle.get("reserved_model_calls") or {}).items():
            if int(calls) <= 0:
                continue
            if (
                op_id not in self.reserved_model_calls_by_op
                and op_id not in self.unknown_model_ops
                and not self.is_model_calls_settled(op_id)
            ):
                self.reserved_model_calls_by_op[op_id] = int(calls)
                if op_id in model_owners:
                    self.model_op_run_ids[op_id] = model_owners[op_id]
                if op_id in model_roles:
                    self.model_op_roles[op_id] = model_roles[op_id]
        for op_id, tokens in (bundle.get("reserved_tokens") or {}).items():
            if int(tokens) <= 0:
                continue
            if (
                op_id not in self.reserved_tokens_by_op
                and op_id not in self.unknown_model_ops
                and not self.is_model_tokens_settled(op_id)
            ):
                self.reserved_tokens_by_op[op_id] = int(tokens)
                if op_id in model_owners:
                    self.model_op_run_ids[op_id] = model_owners[op_id]
                if op_id in model_roles:
                    self.model_op_roles[op_id] = model_roles[op_id]
        combined_unknown_in: dict[str, dict[str, Any]] = {
            **(bundle.get("spilled_unknown_model_ops") or {}),
            **(bundle.get("unknown_model_ops") or {}),
        }
        for op_id, item in combined_unknown_in.items():
            if not isinstance(item, dict):
                continue
            if (
                op_id not in self.unknown_model_ops
                and not self.is_model_calls_settled(op_id)
                and not self.is_model_tokens_settled(op_id)
            ):
                self.reserved_model_calls_by_op.pop(op_id, None)
                self.reserved_tokens_by_op.pop(op_id, None)
                self.model_op_run_ids.pop(op_id, None)
                self.model_op_roles.pop(op_id, None)
                entry: dict[str, Any] = {
                    "calls": max(0, int(item.get("calls") or 0)),
                    "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
                    "role": str(item.get("role") or "primary"),
                    "disposition": str(item.get("disposition") or "stream_interrupted_unknown"),
                    "updated_at": (
                        str(item["updated_at"])
                        if isinstance(item.get("updated_at"), str) and item["updated_at"]
                        else _utc_now_iso()
                    ),
                }
                if isinstance(item.get("run_id"), str) and item["run_id"]:
                    entry["run_id"] = str(item["run_id"])
                self.unknown_model_ops[op_id] = entry
        self._spill_overflow_unknown_model_ops()

    def to_dict(self) -> dict[str, Any]:
        if len(self.unknown_model_ops) > MAX_HOT_UNKNOWN_MODEL_OPS:
            self._spill_overflow_unknown_model_ops()
        stream_watermarks: dict[str, int] = {}
        stream_gap_ranges: dict[str, list[list[int]]] = {}
        for k, ivs in self.settled_stream_intervals.items():
            if not ivs:
                continue
            prefix_w, gaps = _split_stream_intervals_for_v4(ivs)
            if prefix_w >= 1:
                stream_watermarks[str(k)] = prefix_w
            if gaps:
                stream_gap_ranges[str(k)] = gaps
        payload: dict[str, Any] = {
            "v": ROOT_BUDGET_LEDGER_VERSION,
            "max_total_actions": int(self.max_total_actions) if self.max_total_actions is not None else None,
            "max_total_actions_source": self.max_total_actions_source,
            "settled_actions": int(self.settled_actions),
            "settled_tool_actions": int(self.settled_tool_actions),
            "settled_subagent_spawns": int(self.settled_subagent_spawns),
            "settled_subagent_spawns_count": int(self.settled_subagent_spawns_count),
            "reserved_by_action": {str(k): int(v) for k, v in self.reserved_by_action.items() if int(v) > 0},
            "unknown_pending_by_action": {str(k): int(v) for k, v in self.unknown_pending_by_action.items() if int(v) > 0},
            "action_run_ids": {
                str(k): str(v)
                for k, v in self.action_run_ids.items()
                if (k in self.reserved_by_action or k in self.unknown_pending_by_action) and str(v)
            },
            "max_model_calls": int(self.max_model_calls) if self.max_model_calls is not None else None,
            "settled_model_calls": int(self.settled_model_calls),
            "settled_model_calls_by_role": {str(k): int(v) for k, v in self.settled_model_calls_by_role.items() if int(v) > 0},
            "reserved_model_calls_by_op": {str(k): int(v) for k, v in self.reserved_model_calls_by_op.items() if int(v) > 0},
            "max_total_tokens": int(self.max_total_tokens) if self.max_total_tokens is not None else None,
            "settled_total_tokens": int(self.settled_total_tokens),
            "settled_tokens_by_role": {str(k): int(v) for k, v in self.settled_tokens_by_role.items() if int(v) > 0},
            "reserved_tokens_by_op": {str(k): int(v) for k, v in self.reserved_tokens_by_op.items() if int(v) > 0},
            "unknown_model_ops": {
                str(k): {
                    "calls": max(0, int(v.get("calls") or 0)),
                    "reserved_tokens": max(0, int(v.get("reserved_tokens") or 0)),
                    "role": str(v.get("role") or "primary"),
                    "disposition": str(v.get("disposition") or "stream_interrupted_unknown"),
                    **(
                        {"updated_at": str(v["updated_at"])}
                        if isinstance(v.get("updated_at"), str) and v["updated_at"]
                        else {}
                    ),
                    **({"run_id": str(v["run_id"])} if isinstance(v.get("run_id"), str) and v["run_id"] else {}),
                }
                for k, v in self.unknown_model_ops.items()
                if isinstance(v, dict)
            },
            "written_off_model_calls": int(self.written_off_model_calls),
            "written_off_total_tokens": int(self.written_off_total_tokens),
            "model_op_run_ids": {
                str(k): str(v)
                for k, v in self.model_op_run_ids.items()
                if (k in self.reserved_model_calls_by_op or k in self.reserved_tokens_by_op) and str(v)
            },
            "model_op_roles": {
                str(k): str(v)
                for k, v in self.model_op_roles.items()
                if (k in self.reserved_model_calls_by_op or k in self.reserved_tokens_by_op) and str(v)
            },
            "in_flight_model_ops": self.in_flight_model_ops,
            "settled_steps": int(self.settled_steps),
            "settled_stream_watermarks": stream_watermarks,
            "recent_settled_ops": list(self.recent_settled_ops[-MAX_RECENT_SETTLED_OPS:]),
            "compacted_settled_ops_count": int(self.compacted_settled_ops_count),
            "evicted_settled_ops_count": int(self.evicted_settled_ops_count),
        }
        if self.unknown_ops_storage == UNKNOWN_OPS_STORAGE_TIERED_V1:
            payload["unknown_ops_storage"] = UNKNOWN_OPS_STORAGE_TIERED_V1
        if stream_gap_ranges:
            payload["settled_stream_gap_ranges"] = stream_gap_ranges
        if self.spilled_unknown_model_ops_count > 0:
            payload["spilled_unknown_model_ops_count"] = int(self.spilled_unknown_model_ops_count)
            payload["spilled_unknown_model_calls"] = int(self.spilled_unknown_model_calls)
            payload["spilled_unknown_model_tokens"] = int(self.spilled_unknown_model_tokens)
            if self.spilled_unknown_calls_by_role:
                payload["spilled_unknown_calls_by_role"] = {
                    str(k): int(v) for k, v in self.spilled_unknown_calls_by_role.items() if int(v) > 0
                }
            if self.spilled_unknown_tokens_by_role:
                payload["spilled_unknown_tokens_by_role"] = {
                    str(k): int(v) for k, v in self.spilled_unknown_tokens_by_role.items() if int(v) > 0
                }
        if self.max_pending_unknown_model_ops is not None:
            payload["max_pending_unknown_model_ops"] = int(self.max_pending_unknown_model_ops)
        if self.written_off_model_calls_by_role:
            payload["written_off_model_calls_by_role"] = {
                str(k): int(v) for k, v in self.written_off_model_calls_by_role.items() if int(v) > 0
            }
        if self.written_off_tokens_by_role:
            payload["written_off_tokens_by_role"] = {
                str(k): int(v) for k, v in self.written_off_tokens_by_role.items() if int(v) > 0
            }
        archived_b64 = _encode_archived_streams_b64(self._archived_stream_watermarks)
        if archived_b64:
            payload["archived_stream_watermarks_b64"] = archived_b64
        if self.legacy_missing_op_details:
            payload["legacy_missing_op_details"] = True
            if self.legacy_ledger_version is not None:
                payload["legacy_ledger_version"] = int(self.legacy_ledger_version)
            if self.legacy_audit_markers:
                payload["legacy_audit_markers"] = list(self.legacy_audit_markers)
        return payload

    def _ingest_legacy_settled_keys(self, domain: str, keys: Sequence[str]) -> None:
        seq_items: list[tuple[str, int, str]] = []
        non_seq_items: list[str] = []
        for op_id in keys:
            parsed = _parse_sequential_op(domain, op_id)
            if parsed is not None:
                seq_items.append((parsed[0], parsed[2], op_id))
            else:
                non_seq_items.append(op_id)
        seq_items.sort(key=lambda item: (item[0], item[1]))
        for _wm_key, _seq, op_id in seq_items:
            self._record_settled(domain, op_id)
        for op_id in non_seq_items:
            self._record_settled(domain, op_id)

    def _subtract_pending_ops_from_intervals(self) -> None:
        """兼容迁入旧版 v3 单值水位线：若某 seq 仍在 unknown 或 in-flight 中，将其从已结算区间中精确挖空。"""
        for op_id in (
            *self.unknown_model_ops,
            *self.reserved_model_calls_by_op,
            *self.reserved_tokens_by_op,
        ):
            for dom in ("mc", "mt"):
                parsed = _parse_sequential_op(dom, op_id)
                if parsed is None:
                    continue
                stream_key, _prefix, seq = parsed
                existing = self.settled_stream_intervals.get(stream_key)
                if existing and _intervals_contains(existing, seq):
                    self._set_stream_intervals(stream_key, _intervals_remove(existing, seq))
        for action_id in (*self.reserved_by_action, *self.unknown_pending_by_action):
            parsed = _parse_sequential_op("ac", action_id)
            if parsed is None:
                continue
            stream_key, _prefix, seq = parsed
            existing = self.settled_stream_intervals.get(stream_key)
            if existing and _intervals_contains(existing, seq):
                self._set_stream_intervals(stream_key, _intervals_remove(existing, seq))

    @classmethod
    def from_dict(
        cls,
        raw: dict[str, Any] | None,
        *,
        default_max_total_actions: int | None = None,
    ) -> "RootUsageBudgetTracker":
        if default_max_total_actions is not None and (
            isinstance(default_max_total_actions, bool)
            or not isinstance(default_max_total_actions, int)
            or default_max_total_actions < 1
        ):
            raise ValueError("default_max_total_actions 必须为 None 或正整数")
        if not isinstance(raw, dict):
            return cls(
                max_total_actions=default_max_total_actions,
                max_total_actions_source=(
                    ACTION_LIMIT_SOURCE_EXPLICIT
                    if default_max_total_actions is not None
                    else ACTION_LIMIT_SOURCE_UNLIMITED
                ),
            )
        raw_version_val = raw.get("v")
        raw_version = (
            int(raw_version_val)
            if isinstance(raw_version_val, int) and not isinstance(raw_version_val, bool)
            else 1
        )
        raw_source = raw.get("max_total_actions_source")
        if "max_total_actions" not in raw:
            if default_max_total_actions is None:
                raise ValueError("root_budget_state 缺少 max_total_actions 字段，拒绝静默放宽为不设限")
            max_total: int | None = int(default_max_total_actions)
            max_total_source = ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN
        else:
            raw_max = raw["max_total_actions"]
            if raw_max is None:
                if isinstance(raw_source, str) and raw_source not in (ACTION_LIMIT_SOURCE_UNLIMITED,):
                    raise ValueError(
                        f"root_budget_state max_total_actions 为空但来源标记为 {raw_source}，拒绝静默放宽"
                    )
                max_total = None
                max_total_source = ACTION_LIMIT_SOURCE_UNLIMITED
            elif isinstance(raw_max, bool) or not isinstance(raw_max, int) or raw_max < 1:
                raise ValueError(f"root_budget_state 非法的 max_total_actions: {raw_max!r}")
            else:
                max_total = int(raw_max)
                if raw_source in (
                    ACTION_LIMIT_SOURCE_EXPLICIT,
                    ACTION_LIMIT_SOURCE_LEGACY_DEFAULT,
                    ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN,
                ):
                    max_total_source = str(raw_source)
                else:
                    # 历史记录未显式记录来源时绝不假设为旧默认值，保留限额并标记来源不明
                    max_total_source = ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN
        reserved_raw = raw.get("reserved_by_action")
        unknown_raw = raw.get("unknown_pending_by_action")
        settled_map_raw = raw.get("settled_by_action")
        action_runs_raw = raw.get("action_run_ids")
        reserved = (
            {str(k): max(0, int(v)) for k, v in reserved_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(reserved_raw, dict)
            else {}
        )
        unknown_pending = (
            {str(k): max(0, int(v)) for k, v in unknown_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(unknown_raw, dict)
            else {}
        )
        settled_map = (
            {str(k): max(0, int(v)) for k, v in settled_map_raw.items() if isinstance(k, str)}
            if isinstance(settled_map_raw, dict)
            else {}
        )
        action_run_ids = (
            {str(k): str(v) for k, v in action_runs_raw.items() if isinstance(k, str) and isinstance(v, str) and v}
            if isinstance(action_runs_raw, dict)
            else {}
        )
        settled_total = max(
            max(0, int(raw.get("settled_actions") or 0)),
            sum(max(0, v) for v in settled_map.values()),
        )
        legacy_subagent_spawns = sum(max(0, v) for k, v in settled_map.items() if k.startswith("subagent:"))
        settled_subagent_spawns_count = max(
            max(0, int(raw.get("settled_subagent_spawns_count") or 0)),
            max(0, int(raw.get("settled_subagent_spawns") or 0)),
            legacy_subagent_spawns,
        )
        raw_max_calls = raw.get("max_model_calls")
        max_model_calls = max(1, int(raw_max_calls)) if raw_max_calls is not None else None
        raw_max_tokens = raw.get("max_total_tokens")
        max_total_tokens = max(1, int(raw_max_tokens)) if raw_max_tokens is not None else None
        raw_max_pending_unk = raw.get("max_pending_unknown_model_ops")
        max_pending_unknown_model_ops = (
            max(1, int(raw_max_pending_unk)) if raw_max_pending_unk is not None else None
        )
        res_calls_raw = raw.get("reserved_model_calls_by_op")
        res_calls = (
            {str(k): max(0, int(v)) for k, v in res_calls_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(res_calls_raw, dict)
            else {}
        )
        res_tokens_raw = raw.get("reserved_tokens_by_op")
        res_tokens = (
            {str(k): max(0, int(v)) for k, v in res_tokens_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(res_tokens_raw, dict)
            else {}
        )
        unknown_model_ops_raw = raw.get("unknown_model_ops")
        unknown_model_ops: dict[str, dict[str, Any]] = {}
        if isinstance(unknown_model_ops_raw, dict):
            for op_id, item in unknown_model_ops_raw.items():
                if not isinstance(op_id, str) or not isinstance(item, dict):
                    continue
                entry: dict[str, Any] = {
                    "calls": max(0, int(item.get("calls") or 0)),
                    "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
                    "role": str(item.get("role") or "primary").strip() or "primary",
                    "disposition": str(item.get("disposition") or "stream_interrupted_unknown").strip()
                    or "stream_interrupted_unknown",
                }
                if isinstance(item.get("updated_at"), str) and item["updated_at"]:
                    entry["updated_at"] = str(item["updated_at"])
                if isinstance(item.get("run_id"), str) and item["run_id"]:
                    entry["run_id"] = str(item["run_id"])
                unknown_model_ops[op_id] = entry
        raw_storage = raw.get("unknown_ops_storage")
        if raw_storage == UNKNOWN_OPS_STORAGE_TIERED_V1 or not unknown_model_ops:
            unknown_ops_storage = UNKNOWN_OPS_STORAGE_TIERED_V1
        else:
            unknown_ops_storage = UNKNOWN_OPS_STORAGE_LEGACY_INLINE
        spilled_unknown_ops_count = max(0, int(raw.get("spilled_unknown_model_ops_count") or 0))
        spilled_unknown_calls = max(0, int(raw.get("spilled_unknown_model_calls") or 0))
        spilled_unknown_tokens = max(0, int(raw.get("spilled_unknown_model_tokens") or 0))
        spilled_calls_role_raw = raw.get("spilled_unknown_calls_by_role")
        spilled_unknown_calls_by_role = (
            {str(k): max(0, int(v)) for k, v in spilled_calls_role_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(spilled_calls_role_raw, dict)
            else {}
        )
        spilled_tokens_role_raw = raw.get("spilled_unknown_tokens_by_role")
        spilled_unknown_tokens_by_role = (
            {str(k): max(0, int(v)) for k, v in spilled_tokens_role_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(spilled_tokens_role_raw, dict)
            else {}
        )
        written_off_calls = max(0, int(raw.get("written_off_model_calls") or 0))
        written_off_tokens = max(0, int(raw.get("written_off_total_tokens") or 0))
        wo_calls_by_role_raw = raw.get("written_off_model_calls_by_role")
        written_off_model_calls_by_role = (
            {str(k): max(0, int(v)) for k, v in wo_calls_by_role_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(wo_calls_by_role_raw, dict)
            else {}
        )
        wo_tokens_by_role_raw = raw.get("written_off_tokens_by_role")
        written_off_tokens_by_role = (
            {str(k): max(0, int(v)) for k, v in wo_tokens_by_role_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(wo_tokens_by_role_raw, dict)
            else {}
        )
        model_runs_raw = raw.get("model_op_run_ids")
        model_op_run_ids = (
            {str(k): str(v) for k, v in model_runs_raw.items() if isinstance(k, str) and isinstance(v, str) and v}
            if isinstance(model_runs_raw, dict)
            else {}
        )
        model_roles_raw = raw.get("model_op_roles")
        model_op_roles = (
            {str(k): str(v) for k, v in model_roles_raw.items() if isinstance(k, str) and isinstance(v, str) and v}
            if isinstance(model_roles_raw, dict)
            else {}
        )
        in_flight_raw = raw.get("in_flight_model_ops")
        if isinstance(in_flight_raw, dict):
            for op_id, item in in_flight_raw.items():
                if not isinstance(op_id, str) or not isinstance(item, dict):
                    continue
                if op_id not in res_calls and int(item.get("calls") or 0) > 0:
                    res_calls[op_id] = int(item["calls"])
                if op_id not in res_tokens and int(item.get("reserved_tokens") or 0) > 0:
                    res_tokens[op_id] = int(item["reserved_tokens"])
                if op_id not in model_op_run_ids and isinstance(item.get("run_id"), str) and item["run_id"]:
                    model_op_run_ids[op_id] = str(item["run_id"])
                if op_id not in model_op_roles and isinstance(item.get("role"), str) and item["role"]:
                    model_op_roles[op_id] = str(item["role"])
        set_calls_raw = raw.get("settled_model_calls_by_op")
        set_calls = (
            {str(k): max(0, int(v)) for k, v in set_calls_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(set_calls_raw, dict)
            else {}
        )
        settled_model_calls = max(
            max(0, int(raw.get("settled_model_calls") or 0)),
            sum(set_calls.values()),
        )
        calls_by_role_raw = raw.get("settled_model_calls_by_role")
        settled_model_calls_by_role = (
            {str(k): max(0, int(v)) for k, v in calls_by_role_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(calls_by_role_raw, dict)
            else {}
        )
        set_tokens_raw = raw.get("settled_tokens_by_op")
        set_tokens = (
            {str(k): max(0, int(v)) for k, v in set_tokens_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(set_tokens_raw, dict)
            else {}
        )
        settled_total_tokens = max(
            max(0, int(raw.get("settled_total_tokens") or 0)),
            sum(set_tokens.values()),
        )
        tokens_by_role_raw = raw.get("settled_tokens_by_role")
        settled_tokens_by_role = (
            {str(k): max(0, int(v)) for k, v in tokens_by_role_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(tokens_by_role_raw, dict)
            else {}
        )
        set_steps_raw = raw.get("settled_steps_by_op")
        set_steps = (
            {str(k): max(0, int(v)) for k, v in set_steps_raw.items() if isinstance(k, str) and int(v) > 0}
            if isinstance(set_steps_raw, dict)
            else {}
        )
        settled_steps = max(
            max(0, int(raw.get("settled_steps") or 0)),
            sum(set_steps.values()),
        )
        watermarks_raw = raw.get("settled_stream_watermarks")
        gap_ranges_raw = raw.get("settled_stream_gap_ranges")
        decoded_intervals: dict[str, list[tuple[int, int]]] = {}
        for source_map in (watermarks_raw, gap_ranges_raw):
            if not isinstance(source_map, dict):
                continue
            for k, v in source_map.items():
                if not isinstance(k, str) or not k:
                    continue
                ivs = _decode_stream_intervals(v)
                if not ivs:
                    continue
                norm_k = _normalize_stream_key(k)
                cur = decoded_intervals.get(norm_k, [])
                for lo, hi in ivs:
                    cur, _ = _intervals_add(cur, lo, hi)
                if cur:
                    decoded_intervals[norm_k] = cur
        recent_raw = raw.get("recent_settled_ops")
        recent_list = (
            [str(item) for item in recent_raw if isinstance(item, str) and item]
            if isinstance(recent_raw, list)
            else []
        )
        compacted_count = max(0, int(raw.get("compacted_settled_ops_count") or 0))
        evicted_count = max(0, int(raw.get("evicted_settled_ops_count") or 0))

        # 可审计标记：检测历史 v1/v2 缺操作明细旧账本（或沿袭已有审计标记）
        legacy_missing = bool(raw.get("legacy_missing_op_details"))
        raw_legacy_ver = raw.get("legacy_ledger_version")
        legacy_ver: int | None = (
            int(raw_legacy_ver)
            if isinstance(raw_legacy_ver, int) and not isinstance(raw_legacy_ver, bool)
            else None
        )
        markers_raw = raw.get("legacy_audit_markers")
        legacy_markers: list[str] = (
            [str(m) for m in markers_raw if isinstance(m, str) and m]
            if isinstance(markers_raw, list)
            else []
        )
        if raw_version < 3 and not decoded_intervals and not recent_list:
            ver_tag = f"legacy_v{raw_version}"
            if settled_total > sum(max(0, v) for v in settled_map.values()):
                legacy_missing = True
                marker = f"{ver_tag}_missing_action_details"
                if marker not in legacy_markers:
                    legacy_markers.append(marker)
            if settled_model_calls > sum(set_calls.values()):
                legacy_missing = True
                marker = f"{ver_tag}_missing_model_call_details"
                if marker not in legacy_markers:
                    legacy_markers.append(marker)
            if settled_total_tokens > sum(set_tokens.values()):
                legacy_missing = True
                marker = f"{ver_tag}_missing_token_details"
                if marker not in legacy_markers:
                    legacy_markers.append(marker)
            if settled_steps > sum(set_steps.values()):
                legacy_missing = True
                marker = f"{ver_tag}_missing_step_details"
                if marker not in legacy_markers:
                    legacy_markers.append(marker)
            if legacy_missing and legacy_ver is None:
                legacy_ver = raw_version

        tracker = cls(
            max_total_actions=max_total,
            max_total_actions_source=max_total_source,
            settled_actions=settled_total,
            settled_subagent_spawns_count=settled_subagent_spawns_count,
            reserved_by_action=reserved,
            unknown_pending_by_action=unknown_pending,
            action_run_ids=action_run_ids,
            max_model_calls=max_model_calls,
            settled_model_calls=settled_model_calls,
            reserved_model_calls_by_op=res_calls,
            max_total_tokens=max_total_tokens,
            settled_total_tokens=settled_total_tokens,
            reserved_tokens_by_op=res_tokens,
            max_pending_unknown_model_ops=max_pending_unknown_model_ops,
            unknown_model_ops=unknown_model_ops,
            unknown_ops_storage=unknown_ops_storage,
            spilled_unknown_model_ops_count=spilled_unknown_ops_count,
            spilled_unknown_model_calls=spilled_unknown_calls,
            spilled_unknown_model_tokens=spilled_unknown_tokens,
            spilled_unknown_calls_by_role=spilled_unknown_calls_by_role,
            spilled_unknown_tokens_by_role=spilled_unknown_tokens_by_role,
            written_off_model_calls=written_off_calls,
            written_off_total_tokens=written_off_tokens,
            written_off_model_calls_by_role=written_off_model_calls_by_role,
            written_off_tokens_by_role=written_off_tokens_by_role,
            model_op_run_ids=model_op_run_ids,
            model_op_roles=model_op_roles,
            settled_model_calls_by_role=settled_model_calls_by_role,
            settled_tokens_by_role=settled_tokens_by_role,
            settled_steps=settled_steps,
            settled_stream_intervals=decoded_intervals,
            recent_settled_ops=recent_list,
            compacted_settled_ops_count=compacted_count,
            evicted_settled_ops_count=evicted_count,
            legacy_missing_op_details=legacy_missing,
            legacy_ledger_version=legacy_ver,
            legacy_audit_markers=legacy_markers,
        )
        tracker._archived_stream_watermarks = _decode_archived_streams_b64(
            raw.get("archived_stream_watermarks_b64")
        )
        if settled_map:
            tracker._ingest_legacy_settled_keys("ac", list(settled_map))
        if set_calls:
            tracker._ingest_legacy_settled_keys("mc", list(set_calls))
        if set_tokens:
            tracker._ingest_legacy_settled_keys("mt", list(set_tokens))
        if set_steps:
            tracker._ingest_legacy_settled_keys("st", list(set_steps))
        tracker._subtract_pending_ops_from_intervals()
        tracker._prune_stream_watermarks()
        tracker._spill_overflow_unknown_model_ops()
        return tracker
