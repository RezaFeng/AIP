# -*- coding: utf-8 -*-
"""B2B 有界并发排队准入（按 provider_id）与模型级半开熔断/AIMD 背压状态机（按 model_id）（providers 域私有模块）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import math
from random import uniform
import time
from typing import Any, TypeVar
from uuid import uuid4
import weakref

import httpx
from loguru import logger
from pydantic_ai.exceptions import (
    ModelAPIError,
    ModelAuthenticationError,
    ModelConnectionError,
    ModelContextWindowExceededError,
    ModelHTTPError,
    ModelNotFoundError,
    ModelOverloadedError,
    ModelQuotaExceededError,
    ModelRateLimitError,
    ModelRequestRejectedError,
    ModelRequestTimeout,
    ModelServerError,
    ModelTimeoutError,
    ModelUnavailableError,
)
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import ConcurrencyLease, ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
from app.core.enums.model import UpstreamRetryOperation
from app.db.redis_client import get_redis_pool
from app.services.providers.dialects import (
    ModelCircuitOpenError,
    ModelRetryWindowExpired,
    ProviderConnectionError,
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    is_model_context_overflow,
)

ResultT = TypeVar("ResultT")
MODEL_RETRY_WINDOW_SECONDS = 30.0
RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504, 529})
FAILOVER_EXCEPTIONS = (
    ModelHTTPError,
    ModelContextWindowExceededError,
    ModelConnectionError,
    ModelTimeoutError,
    ModelRequestTimeout,
    ModelAPIError,
    ProviderStatusError,
    ProviderConnectionError,
    ProviderTimeoutError,
    ProviderContextOverflowError,
    TimeoutError,
)
COOLDOWN_LIMIT_SECONDS = 120.0
CONNECTION_TIMEOUT_COOLDOWN_SECONDS = 30.0
CONNECTION_TIMEOUT_FAILURE_THRESHOLD = 3
RECOVERY_PROBE_SECONDS = 20.0
PROBE_RACE_BACKOFF_SECONDS = 2.0
DEFAULT_CONCURRENCY_LEASE_SECONDS = 300.0
DEFAULT_CONCURRENCY_WAIT_SECONDS = 30.0
_EWMA_ALPHA = 0.25

# 原子比对令牌后删除半开探活锁，防止已过期探活误删新 Worker 持有的锁。
_LUA_RELEASE_PROBE = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""


def retry_after_seconds(headers: Mapping[str, str]) -> float:
    """识别秒数、HTTP 日期与毫秒提示，忽略非法值。"""
    delays = [0.0]
    lowered = {str(k).lower(): str(v) for k, v in headers.items()}
    for name, multiplier in (("retry-after-ms", 0.001), ("retry-after", 1.0)):
        value = lowered.get(name)
        if not value:
            continue
        try:
            delay = float(value) * multiplier
        except ValueError:
            if name != "retry-after":
                continue
            try:
                date = parsedate_to_datetime(value)
                delay = (date.replace(tzinfo=date.tzinfo or UTC) - datetime.now(UTC)).total_seconds()
            except (ValueError, OverflowError, TypeError):
                continue
        if math.isfinite(delay):
            delays.append(delay)
    return max(delays)


def backoff_delay_seconds(attempt: int, base: float) -> float:
    """等抖动指数退避，单次最多等待 30 秒。"""
    ceiling = min(30.0, base * 2 ** max(0, attempt - 1))
    return uniform(ceiling / 2, ceiling)


@dataclass(slots=True)
class ModelHealthState:
    ewma_ttft_ms: float = 0.0
    blocked_until: float = 0.0
    pre_probe_blocked_until: float = 0.0
    last_status: int | None = None
    consecutive_failures: int = 0
    probe_in_flight: bool = False
    probe_token: str | None = None


class ModelResilienceRegistry:
    """按 provider_id 管理有界并发排队准入，按 model_id 管理 AIMD/Retry-After 冷却与半开熔断。"""

    def __init__(self) -> None:
        self._states: dict[int, ModelHealthState] = {}
        self._limiter = DistributedConcurrencyLimiter(redis_factory=lambda: get_redis_pool())
        self._held_leases: dict[str, ConcurrencyLease] = {}
        self._release_probe_scripts: weakref.WeakKeyDictionary[Any, Any] = weakref.WeakKeyDictionary()

    def _state(self, model_id: int) -> ModelHealthState:
        state = self._states.get(model_id)
        if state is None:
            state = ModelHealthState()
            self._states[model_id] = state
        return state

    def reset(self) -> None:
        self._states.clear()
        self._held_leases.clear()
        self._limiter.reset()
        self._release_probe_scripts.clear()

    def get_state(self, model_id: int) -> ModelHealthState:
        return self._state(model_id)

    async def acquire_concurrency_slot(
        self,
        provider_id: int,
        *,
        max_concurrency: int | None = None,
        wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        redis_enabled: bool = False,
        lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS,
    ) -> str | None:
        """进入供应商并发槽位；超出上限时优先有界排队等待而非直接报错，超时后抛出 ModelCircuitOpenError(429)。"""
        if max_concurrency is None or max_concurrency <= 0:
            return None

        wait_budget = max(0.05, float(wait_timeout_seconds))
        ttl = max(30.0, float(lease_ttl_seconds))
        try:
            lease = await self._limiter.acquire(
                f"ypoint:provider:conc:{provider_id}",
                max_concurrency,
                wait_timeout_seconds=wait_budget,
                lease_ttl_seconds=ttl,
                redis_enabled=redis_enabled,
                redis_factory=lambda: get_redis_pool(),
            )
        except ConcurrencyLimitExceeded as exc:
            raise ModelCircuitOpenError(429, 1.0) from exc
        if lease is None:
            return None
        self._held_leases[lease.token] = lease
        return lease.token

    async def release_concurrency_slot(
        self,
        provider_id: int,
        slot_token: str | None = None,
        *,
        redis_enabled: bool = False,
    ) -> None:
        """释放已占用的供应商并发槽位。"""
        del redis_enabled
        if not slot_token:
            return
        lease = self._held_leases.pop(slot_token, None)
        if lease is None and slot_token.startswith("redis:"):
            lease = ConcurrencyLease(token=slot_token, keys=(f"ypoint:provider:conc:{provider_id}",), backend="redis")
        if lease is not None:
            await self._limiter.release(lease, redis_factory=lambda: get_redis_pool())

    async def acquire_tenant_concurrency_slot(
        self,
        tenant_id: int | None,
        *,
        max_concurrency: int | None = None,
        wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        redis_enabled: bool = False,
        lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS,
    ) -> str | None:
        """进入租户级模型并发槽位（ypoint:tenant:{tid}:conc），先于共享供应商槽位执行配额门控。"""
        if tenant_id is None or max_concurrency is None or max_concurrency <= 0:
            return None
        wait_budget = max(0.05, float(wait_timeout_seconds))
        ttl = max(30.0, float(lease_ttl_seconds))
        key = f"ypoint:tenant:{int(tenant_id)}:conc"
        try:
            lease = await self._limiter.acquire(
                key,
                int(max_concurrency),
                wait_timeout_seconds=wait_budget,
                lease_ttl_seconds=ttl,
                redis_enabled=redis_enabled,
                redis_factory=lambda: get_redis_pool(),
            )
        except ConcurrencyLimitExceeded as exc:
            raise ModelCircuitOpenError(429, 1.0) from exc
        if lease is None:
            return None
        self._held_leases[lease.token] = lease
        return lease.token

    async def release_tenant_concurrency_slot(
        self,
        tenant_id: int | None,
        slot_token: str | None = None,
        *,
        redis_enabled: bool = False,
    ) -> None:
        """释放已占用的租户级模型并发槽位。"""
        del redis_enabled
        if tenant_id is None or not slot_token:
            return
        lease = self._held_leases.pop(slot_token, None)
        if lease is None and slot_token.startswith("redis:"):
            lease = ConcurrencyLease(token=slot_token, keys=(f"ypoint:tenant:{int(tenant_id)}:conc",), backend="redis")
        if lease is not None:
            await self._limiter.release(lease, redis_factory=lambda: get_redis_pool())

    def _apply_redis_cooldown(self, model_id: int, raw: Any, *, now_epoch: float, now_mono: float) -> None:
        if not raw:
            return
        try:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            status_str, until_epoch_str = text.split(":", 1)
            remaining = float(until_epoch_str) - now_epoch
            if remaining > 0:
                state = self._state(model_id)
                target = now_mono + min(COOLDOWN_LIMIT_SECONDS, remaining)
                if target > state.blocked_until:
                    state.blocked_until = target
                    state.last_status = int(status_str)
        except (ValueError, TypeError):
            return

    async def sync_cooldowns_from_redis(self, model_ids: Sequence[int], *, redis_enabled: bool = False) -> None:
        """通过单次 Redis MGET 批量同步候选模型冷却时间，消除多候选遍历下的 N 次串行 GET 往返。"""
        if not redis_enabled:
            return
        unique_ids = list(dict.fromkeys(int(mid) for mid in model_ids if int(mid) > 0))
        if not unique_ids:
            return
        keys = [f"ypoint:model:cooldown:{mid}" for mid in unique_ids]
        try:
            redis = await get_redis_pool()
            values = await asyncio.wait_for(redis.mget(keys), timeout=0.3)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return
        now_epoch = time.time()
        now_mono = time.monotonic()
        for mid, raw in zip(unique_ids, values or ()):
            self._apply_redis_cooldown(mid, raw, now_epoch=now_epoch, now_mono=now_mono)

    async def _publish_cooldown_to_redis(
        self,
        model_id: int,
        status_code: int,
        delay_seconds: float,
        *,
        redis_enabled: bool,
    ) -> None:
        if not redis_enabled:
            return
        ttl = max(1, int(math.ceil(min(COOLDOWN_LIMIT_SECONDS, delay_seconds))))
        until_epoch = time.time() + ttl
        try:
            redis = await get_redis_pool()
            await asyncio.wait_for(
                redis.setex(f"ypoint:model:cooldown:{model_id}", ttl, f"{status_code}:{until_epoch:.3f}"),
                timeout=0.3,
            )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return

    async def _clear_cooldown_in_redis(self, model_id: int, *, redis_enabled: bool) -> None:
        if not redis_enabled:
            return
        try:
            redis = await get_redis_pool()
            await asyncio.wait_for(redis.delete(f"ypoint:model:cooldown:{model_id}"), timeout=0.3)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return

    async def _acquire_probe_in_redis(self, model_id: int, *, redis_enabled: bool) -> tuple[bool, str | None]:
        """在多 Worker 模式下通过 Redis SET NX EX 互斥仅放行单个半开恢复探活请求；Redis 异常时降级本地单飞锁。"""
        if not redis_enabled:
            return True, None
        token = uuid4().hex
        probe_ttl = max(1, int(math.ceil(RECOVERY_PROBE_SECONDS)))
        try:
            redis = await get_redis_pool()
            acquired = await asyncio.wait_for(
                redis.set(f"ypoint:model:probe:{model_id}", token, nx=True, ex=probe_ttl),
                timeout=0.3,
            )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return True, None
        return bool(acquired), (token if acquired else None)

    async def _eval_release_probe(self, redis: Any, *, key: str, token: str) -> Any:
        register_fn = getattr(redis, "register_script", None)
        if callable(register_fn):
            script = None
            with suppress(TypeError):
                script = self._release_probe_scripts.get(redis)
            if script is None:
                script = register_fn(_LUA_RELEASE_PROBE)
                with suppress(TypeError):
                    self._release_probe_scripts[redis] = script
            return await script(keys=[key], args=[token])
        return await redis.eval(_LUA_RELEASE_PROBE, 1, key, token)

    async def _clear_probe_in_redis(
        self,
        model_id: int,
        state: ModelHealthState,
        *,
        redis_enabled: bool,
    ) -> None:
        token = state.probe_token
        state.probe_token = None
        if not redis_enabled or not token:
            return
        try:
            redis = await get_redis_pool()
            await asyncio.wait_for(
                self._eval_release_probe(redis, key=f"ypoint:model:probe:{model_id}", token=token),
                timeout=0.3,
            )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return

    def is_cooling(self, model_id: int) -> bool:
        """0ms 本地只读判定模型是否正处于冷却或半开探测占用中。"""
        state = self._state(model_id)
        now = time.monotonic()
        if state.blocked_until > now:
            return True
        return state.blocked_until > 0 and state.probe_in_flight

    def cooldown_remaining(self, model_id: int) -> float:
        state = self._state(model_id)
        now = time.monotonic()
        if state.blocked_until > now:
            return state.blocked_until - now
        if state.blocked_until > 0 and state.probe_in_flight:
            return RECOVERY_PROBE_SECONDS
        return 0.0

    async def check_circuit(
        self,
        model_id: int,
        *,
        redis_enabled: bool = False,
        sync_redis: bool = True,
    ) -> bool:
        """校验模型熔断器状态；冷却中抛出 ModelCircuitOpenError，到期仅放行单个半开恢复探测请求。"""
        if sync_redis:
            await self.sync_cooldowns_from_redis([model_id], redis_enabled=redis_enabled)
        state = self._state(model_id)
        now = time.monotonic()
        if state.blocked_until > now:
            raise ModelCircuitOpenError(state.last_status or 503, state.blocked_until - now)
        if state.blocked_until > 0 and state.blocked_until <= now:
            if state.probe_in_flight:
                raise ModelCircuitOpenError(state.last_status or 503, RECOVERY_PROBE_SECONDS)
            # 跨 Worker 半开互斥：先占位本地标志防同进程并发穿透 await 点，再申请 Redis SET NX EX 互斥锁
            pre_probe_until = state.blocked_until
            state.pre_probe_blocked_until = pre_probe_until
            state.probe_in_flight = True
            state.blocked_until = now + RECOVERY_PROBE_SECONDS
            try:
                acquired, probe_token = await self._acquire_probe_in_redis(model_id, redis_enabled=redis_enabled)
            except BaseException:
                state.probe_in_flight = False
                state.blocked_until = pre_probe_until
                state.pre_probe_blocked_until = 0.0
                raise
            if not acquired:
                state.probe_in_flight = False
                state.blocked_until = time.monotonic() + PROBE_RACE_BACKOFF_SECONDS
                state.pre_probe_blocked_until = 0.0
                raise ModelCircuitOpenError(state.last_status or 503, PROBE_RACE_BACKOFF_SECONDS)
            state.probe_token = probe_token
            return True
        return False

    async def release_probe(self, model_id: int, *, redis_enabled: bool = False) -> None:
        """当半开探活因取消、本地排队超时或客户端 400 未触发上游判决时归还探活锁，恢复进入前窗口避免误锁 20s。"""
        state = self._state(model_id)
        if state.probe_in_flight:
            state.probe_in_flight = False
            state.blocked_until = state.pre_probe_blocked_until
        state.pre_probe_blocked_until = 0.0
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)

    async def record_success(
        self,
        model_id: int,
        *,
        is_probe: bool = False,
        ttft_ms: float | None = None,
        redis_enabled: bool = False,
    ) -> None:
        del is_probe
        state = self._state(model_id)
        had_cooldown = state.blocked_until > 0 or state.consecutive_failures > 0
        state.blocked_until = 0.0
        state.pre_probe_blocked_until = 0.0
        state.last_status = None
        state.consecutive_failures = 0
        state.probe_in_flight = False
        if ttft_ms is not None and ttft_ms >= 0:
            state.ewma_ttft_ms = ttft_ms if state.ewma_ttft_ms <= 0 else (
                _EWMA_ALPHA * ttft_ms + (1.0 - _EWMA_ALPHA) * state.ewma_ttft_ms
            )
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)
        if had_cooldown:
            await self._clear_cooldown_in_redis(model_id, redis_enabled=redis_enabled)

    async def record_failure(
        self,
        model_id: int,
        *,
        status_code: int | None = None,
        retry_after: float = 0.0,
        is_connection_or_timeout: bool = False,
        is_probe: bool = False,
        redis_enabled: bool = False,
    ) -> None:
        state = self._state(model_id)
        state.probe_in_flight = False
        state.pre_probe_blocked_until = 0.0
        state.consecutive_failures += 1
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)

        if status_code is not None and status_code in RETRYABLE_HTTP_STATUSES:
            aimd = 4.0 * (2 ** min(state.consecutive_failures - 1, 4))
            delay = min(COOLDOWN_LIMIT_SECONDS, max(aimd, retry_after))
            if is_probe:
                delay = max(CONNECTION_TIMEOUT_COOLDOWN_SECONDS, delay)
            await self.open_cooldown(model_id, status_code, delay, redis_enabled=redis_enabled)
            return

        if is_connection_or_timeout:
            if is_probe or state.consecutive_failures >= CONNECTION_TIMEOUT_FAILURE_THRESHOLD:
                exponent = max(0, state.consecutive_failures - CONNECTION_TIMEOUT_FAILURE_THRESHOLD)
                delay = min(COOLDOWN_LIMIT_SECONDS, CONNECTION_TIMEOUT_COOLDOWN_SECONDS * (2 ** min(exponent, 2)))
                await self.open_cooldown(
                    model_id,
                    status_code or 503,
                    delay,
                    redis_enabled=redis_enabled,
                )

    async def open_cooldown(
        self,
        model_id: int,
        status_code: int,
        delay_seconds: float,
        *,
        redis_enabled: bool = False,
    ) -> None:
        state = self._state(model_id)
        bounded = max(1.0, min(COOLDOWN_LIMIT_SECONDS, float(delay_seconds)))
        target = time.monotonic() + bounded
        state.probe_in_flight = False
        state.pre_probe_blocked_until = 0.0
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)
        if target > state.blocked_until:
            state.blocked_until = target
            state.last_status = int(status_code)
        await self._publish_cooldown_to_redis(model_id, int(status_code), bounded, redis_enabled=redis_enabled)


_REGISTRY = ModelResilienceRegistry()


def get_resilience_registry() -> ModelResilienceRegistry:
    return _REGISTRY


def reset_resilience_state() -> None:
    _REGISTRY.reset()


@dataclass(slots=True)
class TargetSlotGuard:
    is_probe: bool
    slot_token: str | None
    tenant_slot_token: str | None = None
    succeeded: bool = False


@asynccontextmanager
async def guarded_target_slot(
    model_id: int,
    provider_id: int,
    *,
    max_concurrency: int | None,
    wait_timeout_seconds: float,
    lease_ttl_seconds: float,
    redis_enabled: bool,
    sync_redis: bool = True,
    tenant_id: int | None = None,
    tenant_max_concurrency: int | None = None,
) -> AsyncGenerator[TargetSlotGuard, None]:
    """统一执行模型半开熔断校验、租户并发配额准入与供应商有界并发槽位准入，并在退出时逆序归还资源。"""
    registry = get_resilience_registry()
    is_probe = await registry.check_circuit(model_id, redis_enabled=redis_enabled, sync_redis=sync_redis)
    tenant_slot_token: str | None = None
    try:
        tenant_slot_token = await registry.acquire_tenant_concurrency_slot(
            tenant_id,
            max_concurrency=tenant_max_concurrency,
            wait_timeout_seconds=wait_timeout_seconds,
            redis_enabled=redis_enabled,
            lease_ttl_seconds=lease_ttl_seconds,
        )
        slot_token = await registry.acquire_concurrency_slot(
            provider_id,
            max_concurrency=max_concurrency,
            wait_timeout_seconds=wait_timeout_seconds,
            redis_enabled=redis_enabled,
            lease_ttl_seconds=lease_ttl_seconds,
        )
    except BaseException:
        if tenant_slot_token is not None:
            await registry.release_tenant_concurrency_slot(tenant_id, tenant_slot_token, redis_enabled=redis_enabled)
        if is_probe:
            await registry.release_probe(model_id, redis_enabled=redis_enabled)
        raise

    guard = TargetSlotGuard(is_probe=is_probe, slot_token=slot_token, tenant_slot_token=tenant_slot_token)
    try:
        yield guard
    finally:
        if not guard.succeeded and guard.is_probe:
            await registry.release_probe(model_id, redis_enabled=redis_enabled)
        await registry.release_concurrency_slot(provider_id, guard.slot_token, redis_enabled=redis_enabled)
        await registry.release_tenant_concurrency_slot(tenant_id, guard.tenant_slot_token, redis_enabled=redis_enabled)


async def handle_target_failure(
    exc: Exception,
    *,
    model_id: int,
    current_context_window: int | None,
    remaining_context_windows: Sequence[int | None],
    is_probe: bool,
    redis_enabled: bool,
    emitted_to_caller: bool = False,
) -> bool:
    """记录上游失败冷却并判定是否允许切换备选模型；半流故障仍记录熔断冷却，仅禁止切换。"""
    registry = get_resilience_registry()
    can_failover = (not emitted_to_caller) and bool(remaining_context_windows)

    if is_model_context_overflow(exc):
        if emitted_to_caller:
            return False
        return any(
            win is not None and (current_context_window is None or win > current_context_window)
            for win in remaining_context_windows
        )

    # 超时与网络错误置于通用 ModelHTTPError 之前，确保 HTTP 408 (_HTTPModelTimeoutError) 按超时分类
    if isinstance(
        exc,
        (
            ProviderTimeoutError,
            ModelTimeoutError,
            ModelRequestTimeout,
            TimeoutError,
            ProviderConnectionError,
            ModelConnectionError,
        ),
    ) or (isinstance(exc, ProviderStatusError) and int(exc.status_code) == 408):
        status = getattr(exc, "status_code", None)
        await registry.record_failure(
            model_id,
            status_code=int(status) if isinstance(status, int) else None,
            is_connection_or_timeout=True,
            is_probe=is_probe,
            redis_enabled=redis_enabled,
        )
        return can_failover

    # 额度耗尽 (HTTP 402 或 429 insufficient_quota) 置于通用 ModelHTTPError 之前，直接施加冷却并允许切换备选
    if isinstance(exc, ModelQuotaExceededError) or (
        isinstance(exc, (ProviderStatusError, ModelHTTPError)) and int(exc.status_code) == 402
    ):
        status = int(getattr(exc, "status_code", None) or 402)
        headers = getattr(exc, "headers", None) or {}
        explicit_ra = getattr(exc, "retry_after", None)
        ra = float(explicit_ra) if isinstance(explicit_ra, (int, float)) else retry_after_seconds(headers)
        await registry.open_cooldown(model_id, status, max(30.0, ra), redis_enabled=redis_enabled)
        return can_failover

    if isinstance(exc, (ProviderStatusError, ModelHTTPError)):
        status = int(exc.status_code)
        headers = getattr(exc, "headers", None) or {}
        explicit_ra = getattr(exc, "retry_after", None)
        ra = float(explicit_ra) if isinstance(explicit_ra, (int, float)) else retry_after_seconds(headers)
        if status in RETRYABLE_HTTP_STATUSES:
            await registry.record_failure(
                model_id, status_code=status, retry_after=ra, is_probe=is_probe, redis_enabled=redis_enabled
            )
            return can_failover
        if status in {401, 403, 404}:
            if remaining_context_windows or emitted_to_caller:
                await registry.open_cooldown(model_id, status, 30.0, redis_enabled=redis_enabled)
            return can_failover
        return False

    # 无 HTTP 状态码的 ModelAPIError 子类（如流内错误包或协议层异常）
    if isinstance(exc, (ModelAuthenticationError, ModelNotFoundError)):
        status = 404 if isinstance(exc, ModelNotFoundError) else 401
        if remaining_context_windows or emitted_to_caller:
            await registry.open_cooldown(model_id, status, 30.0, redis_enabled=redis_enabled)
        return can_failover
    if isinstance(exc, ModelRequestRejectedError):
        return False
    if isinstance(exc, (ModelRateLimitError, ModelOverloadedError, ModelUnavailableError, ModelServerError)):
        inferred = 429 if isinstance(exc, ModelRateLimitError) else (503 if isinstance(exc, ModelUnavailableError) else 500)
        explicit_ra = getattr(exc, "retry_after", None)
        ra = float(explicit_ra) if isinstance(explicit_ra, (int, float)) else 0.0
        await registry.record_failure(
            model_id, status_code=inferred, retry_after=ra, is_probe=is_probe, redis_enabled=redis_enabled
        )
        return can_failover
    if isinstance(exc, ModelAPIError):
        await registry.record_failure(
            model_id, is_connection_or_timeout=True, is_probe=is_probe, redis_enabled=redis_enabled
        )
        return can_failover
    return False


@asynccontextmanager
async def _retry_deadline(deadline: float | None):
    timeout = asyncio.timeout_at(deadline)
    try:
        async with timeout:
            yield
    except TimeoutError as exc:
        if timeout.expired():
            raise ModelRetryWindowExpired("模型重试窗口已到期") from exc
        raise


def model_retry_hint(exc: Exception) -> tuple[float, int | None] | None:
    """判断异常是否可在首包前安全重试，返回 (retry_after_seconds, status_code)。"""
    if getattr(exc, "_gateway_failed_over", False) or getattr(exc, "_gateway_emitted_data", False):
        return None
    current: BaseException | None = exc
    for _ in range(8):
        if isinstance(
            current,
            (ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, httpx.TimeoutException, TimeoutError),
        ):
            return None
        if isinstance(current, ModelQuotaExceededError):
            return None
        if isinstance(
            current,
            (ProviderConnectionError, ModelConnectionError, httpx.ConnectError, httpx.RemoteProtocolError),
        ):
            return 0.0, None
        if isinstance(current, (ProviderStatusError, ModelHTTPError)):
            status = int(current.status_code)
            lowered = {str(k).lower(): str(v) for k, v in (getattr(current, "headers", None) or {}).items()}
            if status not in RETRYABLE_HTTP_STATUSES or lowered.get("x-should-retry", "").lower() == "false":
                return None
            explicit_ra = getattr(current, "retry_after", None)
            delay = float(explicit_ra) if isinstance(explicit_ra, (int, float)) else retry_after_seconds(lowered)
            return delay, status
        if isinstance(current, (ModelRateLimitError, ModelOverloadedError, ModelUnavailableError, ModelServerError)):
            inferred = 429 if isinstance(current, ModelRateLimitError) else (503 if isinstance(current, ModelUnavailableError) else 500)
            explicit_ra = getattr(current, "retry_after", None)
            delay = float(explicit_ra) if isinstance(explicit_ra, (int, float)) else 0.0
            return delay, inferred
        status_code = getattr(current, "status_code", None)
        response = getattr(current, "response", None)
        if type(status_code) is int and response is not None:
            headers = getattr(response, "headers", None) or {}
            if status_code not in RETRYABLE_HTTP_STATUSES or str(headers.get("x-should-retry", "")).lower() == "false":
                return None
            return retry_after_seconds(headers), status_code
        if type(current).__name__ == "APIConnectionError":
            return 0.0, None
        if current is None or current.__cause__ is None:
            break
        current = current.__cause__
    return None


async def invoke_with_provider_retry(
    invoke: Callable[[Callable[[], None]], Awaitable[ResultT]],
    sessions: async_sessionmaker[AsyncSession],
    *,
    deadline: float | None = None,
    operation: UpstreamRetryOperation = UpstreamRetryOperation.CHAT,
    max_retries: int = 1,
    retry_delay_seconds: float = 1.0,
    log_context: str = "",
    on_attempt_start: Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[None]] | None = None,
) -> ResultT:
    """无 DB 冷却热锁的通用首包前重试包装器：通过 mark_data_received 回调显式封禁半流重试。"""
    attempt = 1
    loop = asyncio.get_running_loop()
    retry_until = loop.time() + MODEL_RETRY_WINDOW_SECONDS

    while True:
        async with _retry_deadline(retry_until if attempt > 1 else None):
            if on_attempt_start is not None:
                async with sessions.begin() as db:
                    await on_attempt_start(db, operation)

            received_data = False

            def mark_data_received() -> None:
                nonlocal received_data
                received_data = True

            try:
                return await invoke(mark_data_received)
            except Exception as exc:
                fault = None if received_data else model_retry_hint(exc)
                if fault is None:
                    raise
                hint, _status = fault
                delay = max(hint, backoff_delay_seconds(attempt, retry_delay_seconds))
                now = loop.time()
                retry_allowed = (
                    attempt <= max_retries
                    and now + delay < retry_until
                    and (deadline is None or hint == 0 or now + delay < deadline)
                )
                if not retry_allowed:
                    raise
                last_failure = exc
                logger.warning(
                    "模型响应前发生短暂故障 {} retry={} delay_seconds={:.3f} error_type={}",
                    log_context,
                    attempt,
                    delay,
                    type(exc).__name__,
                )

        if loop.time() + delay >= retry_until:
            raise last_failure
        await asyncio.sleep(delay)
        if loop.time() >= retry_until:
            raise last_failure
        attempt += 1
