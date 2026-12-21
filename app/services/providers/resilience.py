# -*- coding: utf-8 -*-
"""精简弹性层：Provider/Tenant 分布式并发限制（Redis ZSET）、Retry-After / 429 & 5xx 冷却熔断与备用模型故障转移。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import math
from random import uniform
import time
from typing import Any, TypeVar

import httpx
from loguru import logger
from pydantic_ai.exceptions import (
    ModelAPIError, ModelAuthenticationError, ModelConnectionError, ModelContextWindowExceededError,
    ModelHTTPError, ModelNotFoundError, ModelOverloadedError, ModelQuotaExceededError, ModelRateLimitError,
    ModelRequestRejectedError, ModelRequestTimeout, ModelServerError, ModelTimeoutError, ModelUnavailableError,
)
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import ConcurrencyLease, ConcurrencyLimitExceeded, DistributedConcurrencyLimiter, QoSLane
from app.core.enums.model import UpstreamRetryOperation
from app.db.redis_client import get_redis_pool
from app.services.providers.dialects import (
    ModelCircuitOpenError, ModelRetryWindowExpired, ProviderConnectionError,
    ProviderContextOverflowError, ProviderStatusError, ProviderTimeoutError, is_model_context_overflow,
)

ResultT = TypeVar("ResultT")
MODEL_RETRY_WINDOW_SECONDS = 30.0
RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504, 529})
FAILOVER_EXCEPTIONS = (
    ModelHTTPError, ModelContextWindowExceededError, ModelConnectionError, ModelTimeoutError, ModelRequestTimeout,
    ModelAPIError, ProviderStatusError, ProviderConnectionError, ProviderTimeoutError, ProviderContextOverflowError, TimeoutError,
)
COOLDOWN_LIMIT_SECONDS = 120.0
CONNECTION_TIMEOUT_COOLDOWN_SECONDS = 30.0
CONNECTION_TIMEOUT_FAILURE_THRESHOLD = 3
RECOVERY_PROBE_SECONDS = 20.0
DEFAULT_CONCURRENCY_LEASE_SECONDS = 300.0
DEFAULT_CONCURRENCY_WAIT_SECONDS = 30.0
_TIMEOUT_CONN_TYPES = (ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, TimeoutError, ProviderConnectionError, ModelConnectionError)
_API_TRANSIENT_TYPES = (ModelRateLimitError, ModelOverloadedError, ModelUnavailableError, ModelServerError)


def _http_date_delta(raw: str) -> float | None:
    try:
        dt = parsedate_to_datetime(raw)
        delta = (dt.replace(tzinfo=dt.tzinfo or UTC) - datetime.now(UTC)).total_seconds()
        return delta if math.isfinite(delta) else None
    except (ValueError, OverflowError, TypeError):
        return None


def retry_after_seconds(headers: Mapping[str, str]) -> float:
    """解析标准 Retry-After / retry-after-ms 响应头（秒数或 HTTP-date）。"""
    delays = [0.0]
    lowered = {str(k).lower(): str(v) for k, v in headers.items()}
    for name, mult in (("retry-after-ms", 0.001), ("retry-after", 1.0)):
        if not (val := lowered.get(name)):
            continue
        try:
            delay = float(val) * mult
        except ValueError:
            if name != "retry-after" or (delta := _http_date_delta(val)) is None:
                continue
            delay = delta
        if math.isfinite(delay):
            delays.append(delay)
    return max(delays)


def backoff_delay_seconds(attempt: int, base: float) -> float:
    ceiling = min(30.0, base * 2 ** max(0, attempt - 1))
    return uniform(ceiling / 2, ceiling)


def _api_error_status_and_retry_after(exc: Exception) -> tuple[int, float]:
    status = 429 if isinstance(exc, ModelRateLimitError) else (503 if isinstance(exc, ModelUnavailableError) else 500)
    explicit_ra = getattr(exc, "retry_after", None)
    return status, float(explicit_ra) if isinstance(explicit_ra, (int, float)) else 0.0


def _explicit_or_header_retry_after(exc: Exception) -> float:
    explicit_ra = getattr(exc, "retry_after", None)
    return float(explicit_ra) if isinstance(explicit_ra, (int, float)) else retry_after_seconds(getattr(exc, "headers", None) or {})


@dataclass(slots=True)
class ModelHealthState:
    blocked_until: float = 0.0
    pre_probe_blocked_until: float = 0.0
    last_status: int | None = None
    consecutive_failures: int = 0
    probe_in_flight: bool = False
    last_touched_mono: float = 0.0


class ModelResilienceRegistry:
    """管理 Provider/Tenant 分布式并发限制（Redis ZSET）与模型冷却熔断状态机。"""

    def __init__(self, *, idle_ttl_seconds: float = 3600.0, max_models: int = 2048) -> None:
        self._idle_ttl_seconds = max(0.01, float(idle_ttl_seconds))
        self._max_models = max(1, int(max_models))
        self._states: dict[int, ModelHealthState] = {}
        self._limiter = DistributedConcurrencyLimiter(redis_factory=lambda: get_redis_pool())
        self._held_leases: dict[str, ConcurrencyLease] = {}
        self._last_evict_mono = 0.0

    def _evict(self, now: float) -> None:
        def _active(st: ModelHealthState) -> bool:
            return st.blocked_until > now

        for k in [k for k, st in self._states.items() if not st.probe_in_flight and not _active(st) and (now - st.last_touched_mono) >= self._idle_ttl_seconds]:
            self._states.pop(k, None)
        if (overflow := len(self._states) - self._max_models) > 0:
            victims = sorted(
                ((k, st) for k, st in self._states.items() if not st.probe_in_flight),
                key=lambda item: (_active(item[1]), item[1].last_touched_mono),
            )[:overflow]
            for k, _ in victims:
                self._states.pop(k, None)

    def _state(self, model_id: int) -> ModelHealthState:
        now = time.monotonic()
        if (state := self._states.get(model_id)) is not None:
            state.last_touched_mono = now
            return state
        if len(self._states) >= self._max_models or (now - self._last_evict_mono) >= min(60.0, self._idle_ttl_seconds):
            self._last_evict_mono = now
            self._evict(now)
        state = ModelHealthState(last_touched_mono=now)
        self._states[model_id] = state
        if len(self._states) > self._max_models:
            self._evict(now)
        return state

    def reset(self) -> None:
        self._states.clear()
        self._held_leases.clear()
        self._limiter.reset()
        self._last_evict_mono = 0.0

    def get_state(self, model_id: int) -> ModelHealthState:
        return self._state(model_id)

    async def _acquire_slot(self, key: str, limit: int, *, wait_timeout_seconds: float, lease_ttl_seconds: float) -> str | None:
        try:
            lease = await self._limiter.acquire(
                key, int(limit), wait_timeout_seconds=max(0.05, float(wait_timeout_seconds)),
                lease_ttl_seconds=max(30.0, float(lease_ttl_seconds)), redis_factory=lambda: get_redis_pool(),
            )
        except ConcurrencyLimitExceeded as exc:
            raise ModelCircuitOpenError(429, 1.0) from exc
        if lease is None:
            return None
        self._held_leases[lease.token] = lease
        return lease.token

    async def _release_slot(self, key: str, slot_token: str | None) -> None:
        if not slot_token:
            return
        lease = self._held_leases.pop(slot_token, None) or ConcurrencyLease(token=slot_token, keys=(key,), backend="redis")
        await self._limiter.release(lease, redis_factory=lambda: get_redis_pool())

    async def acquire_concurrency_slot(
        self, provider_id: int, *, max_concurrency: int | None = None,
        wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        redis_enabled: bool = True, lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS,
        qos_lane: QoSLane = QoSLane.P0_INTERACTIVE, model_id: int | None = None,
    ) -> str | None:
        del redis_enabled, qos_lane, model_id
        if max_concurrency is None or max_concurrency <= 0:
            return None
        return await self._acquire_slot(
            f"ypoint:provider:conc:{provider_id}",
            max_concurrency,
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
        )

    async def release_concurrency_slot(self, provider_id: int, slot_token: str | None = None, *, redis_enabled: bool = True) -> None:
        del redis_enabled
        await self._release_slot(f"ypoint:provider:conc:{provider_id}", slot_token)

    async def acquire_tenant_concurrency_slot(
        self, tenant_id: int | None, *, max_concurrency: int | None = None,
        wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        redis_enabled: bool = True, lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS,
        qos_lane: QoSLane = QoSLane.P0_INTERACTIVE,
    ) -> str | None:
        del redis_enabled, qos_lane
        if tenant_id is None or max_concurrency is None or max_concurrency <= 0:
            return None
        return await self._acquire_slot(
            f"ypoint:tenant:{int(tenant_id)}:conc",
            max_concurrency,
            wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds,
        )

    async def release_tenant_concurrency_slot(self, tenant_id: int | None, slot_token: str | None = None, *, redis_enabled: bool = True) -> None:
        del redis_enabled
        if tenant_id is not None:
            await self._release_slot(f"ypoint:tenant:{int(tenant_id)}:conc", slot_token)

    async def _redis_exec(self, fn: Callable[[Any], Awaitable[Any]], default: Any = None) -> Any:
        try:
            return await asyncio.wait_for(fn(await get_redis_pool()), timeout=0.3)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return default

    async def sync_cooldowns_from_redis(self, model_ids: Sequence[int], *, redis_enabled: bool = True) -> None:
        del redis_enabled
        unique_ids = list(dict.fromkeys(int(mid) for mid in model_ids if int(mid) > 0))
        if not unique_ids:
            return
        values = await self._redis_exec(lambda r: r.mget([f"ypoint:model:cooldown:{mid}" for mid in unique_ids]))
        now_epoch, now_mono = time.time(), time.monotonic()
        for mid, raw in zip(unique_ids, values or ()):
            if not raw:
                continue
            try:
                status_str, until_str = (raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)).split(":", 1)
                remaining = float(until_str) - now_epoch
                if remaining > 0 and (target := now_mono + min(COOLDOWN_LIMIT_SECONDS, remaining)) > (state := self._state(mid)).blocked_until:
                    state.blocked_until, state.last_status = target, int(status_str)
            except (ValueError, TypeError):
                continue

    def is_cooling(self, model_id: int) -> bool:
        state, now = self._state(model_id), time.monotonic()
        return state.blocked_until > now or (state.blocked_until > 0 and state.probe_in_flight)

    def cooldown_remaining(self, model_id: int) -> float:
        state, now = self._state(model_id), time.monotonic()
        if state.blocked_until > now:
            return state.blocked_until - now
        return RECOVERY_PROBE_SECONDS if (state.blocked_until > 0 and state.probe_in_flight) else 0.0

    async def check_circuit(self, model_id: int, *, redis_enabled: bool = True, sync_redis: bool = True) -> bool:
        del redis_enabled
        if sync_redis:
            await self.sync_cooldowns_from_redis([model_id])
        state, now = self._state(model_id), time.monotonic()
        if state.blocked_until > now:
            raise ModelCircuitOpenError(state.last_status or 503, state.blocked_until - now)
        if state.blocked_until <= 0:
            return False
        if state.probe_in_flight:
            raise ModelCircuitOpenError(state.last_status or 503, RECOVERY_PROBE_SECONDS)
        state.pre_probe_blocked_until, state.probe_in_flight, state.blocked_until = state.blocked_until, True, now + RECOVERY_PROBE_SECONDS
        return True

    async def release_probe(self, model_id: int, *, redis_enabled: bool = True) -> None:
        del redis_enabled
        state = self._state(model_id)
        if state.probe_in_flight:
            state.probe_in_flight, state.blocked_until = False, state.pre_probe_blocked_until
        state.pre_probe_blocked_until = 0.0

    async def record_success(self, model_id: int, *, redis_enabled: bool = True) -> None:
        del redis_enabled
        state = self._state(model_id)
        had_cooldown = state.blocked_until > 0 or state.consecutive_failures > 0
        state.blocked_until = state.pre_probe_blocked_until = 0.0
        state.last_status, state.consecutive_failures, state.probe_in_flight = None, 0, False
        if had_cooldown:
            await self._redis_exec(lambda r: r.delete(f"ypoint:model:cooldown:{model_id}"))

    async def record_failure(
        self, model_id: int, *, status_code: int | None = None, retry_after: float = 0.0,
        is_connection_or_timeout: bool = False, is_probe: bool = False, redis_enabled: bool = True,
    ) -> None:
        del redis_enabled
        state = self._state(model_id)
        state.probe_in_flight, state.pre_probe_blocked_until = False, 0.0
        state.consecutive_failures += 1
        if status_code is not None and status_code in RETRYABLE_HTTP_STATUSES:
            delay = min(COOLDOWN_LIMIT_SECONDS, max(4.0 * (2 ** min(state.consecutive_failures - 1, 4)), retry_after))
            await self.open_cooldown(model_id, status_code, max(CONNECTION_TIMEOUT_COOLDOWN_SECONDS, delay) if is_probe else delay)
        elif is_connection_or_timeout and (is_probe or state.consecutive_failures >= CONNECTION_TIMEOUT_FAILURE_THRESHOLD):
            exponent = max(0, state.consecutive_failures - CONNECTION_TIMEOUT_FAILURE_THRESHOLD)
            await self.open_cooldown(model_id, status_code or 503, min(COOLDOWN_LIMIT_SECONDS, CONNECTION_TIMEOUT_COOLDOWN_SECONDS * (2 ** min(exponent, 2))))

    async def open_cooldown(self, model_id: int, status_code: int, delay_seconds: float, *, redis_enabled: bool = True) -> None:
        del redis_enabled
        state = self._state(model_id)
        bounded = max(1.0, min(COOLDOWN_LIMIT_SECONDS, float(delay_seconds)))
        target = time.monotonic() + bounded
        state.probe_in_flight, state.pre_probe_blocked_until = False, 0.0
        if target > state.blocked_until:
            state.blocked_until, state.last_status = target, int(status_code)
        ttl = max(1, int(math.ceil(bounded)))
        await self._redis_exec(lambda r: r.setex(f"ypoint:model:cooldown:{model_id}", ttl, f"{int(status_code)}:{time.time() + ttl:.3f}"))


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
    model_id: int, provider_id: int, *, max_concurrency: int | None, wait_timeout_seconds: float,
    lease_ttl_seconds: float, redis_enabled: bool = True, sync_redis: bool = True,
    tenant_id: int | None = None, tenant_max_concurrency: int | None = None, qos_lane: QoSLane = QoSLane.P0_INTERACTIVE,
) -> AsyncGenerator[TargetSlotGuard, None]:
    """统一执行模型冷却校验与租户/供应商分布式并发槽位准入。"""
    del redis_enabled, qos_lane
    registry = get_resilience_registry()
    is_probe = await registry.check_circuit(model_id, sync_redis=sync_redis)
    tenant_token: str | None = None
    try:
        tenant_token = await registry.acquire_tenant_concurrency_slot(
            tenant_id, max_concurrency=tenant_max_concurrency, wait_timeout_seconds=wait_timeout_seconds, lease_ttl_seconds=lease_ttl_seconds,
        )
        slot_token = await registry.acquire_concurrency_slot(
            provider_id, max_concurrency=max_concurrency, wait_timeout_seconds=wait_timeout_seconds, lease_ttl_seconds=lease_ttl_seconds,
        )
    except BaseException:
        if tenant_token is not None:
            await registry.release_tenant_concurrency_slot(tenant_id, tenant_token)
        if is_probe:
            await registry.release_probe(model_id)
        raise
    guard = TargetSlotGuard(is_probe=is_probe, slot_token=slot_token, tenant_slot_token=tenant_token)
    try:
        yield guard
    finally:
        if not guard.succeeded and guard.is_probe:
            await registry.release_probe(model_id)
        await registry.release_concurrency_slot(provider_id, guard.slot_token)
        await registry.release_tenant_concurrency_slot(tenant_id, guard.tenant_slot_token)


async def handle_target_failure(
    exc: Exception, *, model_id: int, current_context_window: int | None, remaining_context_windows: Sequence[int | None],
    is_probe: bool, redis_enabled: bool = True, emitted_to_caller: bool = False,
) -> bool:
    """记录上游失败冷却并判定是否允许切换备选模型；半流故障仍记录冷却，仅禁止切换。"""
    del redis_enabled
    registry = get_resilience_registry()
    can_failover = (not emitted_to_caller) and bool(remaining_context_windows)
    if is_model_context_overflow(exc):
        return False if emitted_to_caller else any(
            win is not None and (current_context_window is None or win > current_context_window) for win in remaining_context_windows
        )
    if isinstance(exc, _TIMEOUT_CONN_TYPES) or (isinstance(exc, ProviderStatusError) and int(exc.status_code) == 408):
        status = getattr(exc, "status_code", None)
        await registry.record_failure(model_id, status_code=int(status) if isinstance(status, int) else None, is_connection_or_timeout=True, is_probe=is_probe)
        return can_failover
    if isinstance(exc, ModelQuotaExceededError) or (isinstance(exc, (ProviderStatusError, ModelHTTPError)) and int(exc.status_code) == 402):
        await registry.open_cooldown(model_id, int(getattr(exc, "status_code", None) or 402), max(30.0, _explicit_or_header_retry_after(exc)))
        return can_failover
    if isinstance(exc, (ProviderStatusError, ModelHTTPError)):
        status = int(exc.status_code)
        if status in RETRYABLE_HTTP_STATUSES:
            await registry.record_failure(model_id, status_code=status, retry_after=_explicit_or_header_retry_after(exc), is_probe=is_probe)
            return can_failover
        if status in {401, 403, 404}:
            if remaining_context_windows or emitted_to_caller:
                await registry.open_cooldown(model_id, status, 30.0)
            return can_failover
        return False
    if isinstance(exc, (ModelAuthenticationError, ModelNotFoundError)):
        if remaining_context_windows or emitted_to_caller:
            await registry.open_cooldown(model_id, 404 if isinstance(exc, ModelNotFoundError) else 401, 30.0)
        return can_failover
    if isinstance(exc, ModelRequestRejectedError):
        return False
    if isinstance(exc, _API_TRANSIENT_TYPES):
        status, ra = _api_error_status_and_retry_after(exc)
        await registry.record_failure(model_id, status_code=status, retry_after=ra, is_probe=is_probe)
        return can_failover
    if isinstance(exc, ModelAPIError):
        await registry.record_failure(model_id, is_connection_or_timeout=True, is_probe=is_probe)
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
        if current is None or isinstance(
            current, (ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, httpx.TimeoutException, TimeoutError, ModelQuotaExceededError),
        ):
            return None
        if isinstance(current, (ProviderConnectionError, ModelConnectionError, httpx.ConnectError, httpx.RemoteProtocolError)):
            return 0.0, None
        if isinstance(current, (ProviderStatusError, ModelHTTPError)):
            status = int(current.status_code)
            lowered = {str(k).lower(): str(v) for k, v in (getattr(current, "headers", None) or {}).items()}
            if status not in RETRYABLE_HTTP_STATUSES or lowered.get("x-should-retry", "").lower() == "false":
                return None
            return _explicit_or_header_retry_after(current), status
        if isinstance(current, _API_TRANSIENT_TYPES):
            status, ra = _api_error_status_and_retry_after(current)
            return ra, status
        status_code, response = getattr(current, "status_code", None), getattr(current, "response", None)
        if type(status_code) is int and response is not None:
            headers = getattr(response, "headers", None) or {}
            if status_code not in RETRYABLE_HTTP_STATUSES or str(headers.get("x-should-retry", "")).lower() == "false":
                return None
            return retry_after_seconds(headers), status_code
        if type(current).__name__ == "APIConnectionError":
            return 0.0, None
        current = current.__cause__
    return None


async def invoke_with_provider_retry(
    invoke: Callable[[Callable[[], None]], Awaitable[ResultT]], sessions: async_sessionmaker[AsyncSession], *,
    deadline: float | None = None, operation: UpstreamRetryOperation = UpstreamRetryOperation.CHAT,
    max_retries: int = 1, retry_delay_seconds: float = 1.0, log_context: str = "",
    on_attempt_start: Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[None]] | None = None,
) -> ResultT:
    """首包前通用重试包装器：通过 mark_data_received 显式封禁半流重试。"""
    attempt, loop = 1, asyncio.get_running_loop()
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
                if not (attempt <= max_retries and now + delay < retry_until and (deadline is None or hint == 0 or now + delay < deadline)):
                    raise
                last_failure = exc
                logger.warning("模型响应前发生短暂故障 {} retry={} delay_seconds={:.3f} error_type={}", log_context, attempt, delay, type(exc).__name__)
        if loop.time() + delay >= retry_until:
            raise last_failure
        await asyncio.sleep(delay)
        if loop.time() >= retry_until:
            raise last_failure
        attempt += 1
