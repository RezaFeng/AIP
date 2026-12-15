# -*- coding: utf-8 -*-
"""分布式并发限流原语：Redis Lua ZSET（带崩溃自愈 TTL）+ 按事件循环隔离的本地 Semaphore 优雅降级。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from random import uniform
import time
from typing import Any, Literal
from uuid import uuid4
import weakref

from redis.exceptions import RedisError

from app.db.redis_client import get_redis_pool

_POLL_MIN_SECONDS = 0.05
_POLL_MAX_SECONDS = 0.4
_REDIS_OP_TIMEOUT_SECONDS = 0.5
_REDIS_RELEASE_TIMEOUT_SECONDS = 1.5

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


class ConcurrencyLimitExceeded(Exception):
    """并发槽位已满或等待超时。"""


@dataclass(frozen=True, slots=True)
class ConcurrencyLease:
    """已持有的并发租约句柄，用于精确归还 Redis ZSET 或本地 Semaphore 槽位。"""

    token: str
    keys: tuple[str, ...]
    backend: Literal["redis", "local"]


class DistributedConcurrencyLimiter:
    """统一并发准入限流器：优先 Redis Lua ZSET 跨实例限流，Redis 不可用或未启用时降级为本地 Semaphore。"""

    def __init__(self, *, redis_factory: Callable[[], Awaitable[Any]] = get_redis_pool) -> None:
        self._redis_factory = redis_factory
        self._local_semaphores: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, dict[str, tuple[int, asyncio.Semaphore]]
        ] = weakref.WeakKeyDictionary()
        self._held_local_semaphores: dict[str, tuple[asyncio.Semaphore, ...]] = {}
        self._cached_scripts: weakref.WeakKeyDictionary[Any, dict[str, Any]] = weakref.WeakKeyDictionary()

    def reset(self) -> None:
        """清空本地信号量与脚本缓存（主要用于测试隔离）。"""
        self._local_semaphores.clear()
        self._held_local_semaphores.clear()
        self._cached_scripts.clear()

    def _semaphore_for(self, key: str, limit: int) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        bucket = self._local_semaphores.get(loop)
        if bucket is None:
            bucket = {}
            self._local_semaphores[loop] = bucket
        existing = bucket.get(key)
        if existing is not None and existing[0] == limit:
            return existing[1]
        semaphore = asyncio.Semaphore(limit)
        bucket[key] = (limit, semaphore)
        return semaphore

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
    ) -> ConcurrencyLease:
        """进程内事件循环 Semaphore 准入；多桶按 key 排序避免死锁并在中途失败时完整回滚。"""
        ordered = sorted(buckets, key=lambda item: item[0])
        semaphores = tuple(self._semaphore_for(key, limit) for key, limit in ordered)
        keys = tuple(key for key, _ in ordered)

        if wait_timeout_seconds <= 0:
            if any(sem.locked() for sem in semaphores):
                raise ConcurrencyLimitExceeded("并发槽位已满")
            for sem in semaphores:
                await sem.acquire()
        else:
            deadline = time.monotonic() + wait_timeout_seconds
            acquired: list[asyncio.Semaphore] = []
            try:
                for sem in semaphores:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ConcurrencyLimitExceeded("并发排队等待超时")
                    try:
                        await asyncio.wait_for(sem.acquire(), timeout=remaining)
                    except TimeoutError as exc:
                        raise ConcurrencyLimitExceeded("并发排队等待超时") from exc
                    acquired.append(sem)
            except BaseException:
                for sem in reversed(acquired):
                    sem.release()
                raise

        token = f"local:{uuid4().hex}"
        self._held_local_semaphores[token] = semaphores
        return ConcurrencyLease(token=token, keys=keys, backend="local")

    async def acquire_many(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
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

        return await self._acquire_local(normalized, wait_timeout_seconds=wait_budget)

    async def acquire(
        self,
        key: str,
        limit: int | None,
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_enabled: bool = False,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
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
            semaphores = self._held_local_semaphores.pop(lease.token, None)
            if semaphores is not None:
                for sem in reversed(semaphores):
                    sem.release()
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
    ) -> AsyncGenerator[ConcurrencyLease | None, None]:
        """受保护的多桶并发槽位上下文管理器，取消时仍确保归还租约。"""
        lease = await self.acquire_many(
            buckets,
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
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
    ) -> AsyncGenerator[ConcurrencyLease | None, None]:
        """受保护的单桶并发槽位上下文管理器。"""
        async with self.slots(
            () if limit is None or limit <= 0 else ((key, limit),),
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
            redis_enabled=redis_enabled,
            redis_factory=redis_factory,
        ) as lease:
            yield lease
