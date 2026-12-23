# -*- coding: utf-8 -*-
"""弹性层：Provider/Tenant 统一分布式并发槽位（Redis ZSET）、半开熔断与首包前重试。"""

import asyncio
from collections import OrderedDict
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
import math
from random import uniform
import time
from typing import Any, TypeVar
from loguru import logger
import pydantic_ai.exceptions as pe
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from app.core.concurrency import ConcurrencyLease, ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
from app.core.enums.model import UpstreamRetryOperation
from app.core.telemetry import harness_span, harness_tracer
from app.db.redis_client import get_redis_pool
import app.services.providers.dialects as D
from app.services.providers.dialects import RETRYABLE_HTTP_STATUSES as RETRYABLE_HTTP_STATUSES, retry_after_seconds as retry_after_seconds

ResultT = TypeVar("ResultT")
MODEL_RETRY_WINDOW_SECONDS, COOLDOWN_LIMIT_SECONDS, CONNECTION_TIMEOUT_COOLDOWN_SECONDS, CONNECTION_TIMEOUT_FAILURE_THRESHOLD = 30.0, 120.0, 30.0, 3
RECOVERY_PROBE_SECONDS, DEFAULT_CONCURRENCY_LEASE_SECONDS, DEFAULT_CONCURRENCY_WAIT_SECONDS = 20.0, 300.0, 30.0
FAILOVER_EXCEPTIONS = (pe.ModelAPIError, D.ProviderStatusError, D.ProviderConnectionError, D.ProviderTimeoutError, D.ProviderContextOverflowError, TimeoutError)


@dataclass(slots=True)
class ModelHealthState:
    blocked_until: float = 0.0
    pre_probe_blocked_until: float = 0.0
    last_status: int | None = None
    consecutive_failures: int = 0
    probe_in_flight: bool = False


class ModelResilienceRegistry:
    def __init__(self, *, max_models: int = 2048) -> None:
        self._max_models, self._states, self._held = max(1, int(max_models)), OrderedDict[int, ModelHealthState](), dict[str, ConcurrencyLease]()
        self._limiter = DistributedConcurrencyLimiter(redis_factory=lambda: get_redis_pool())

    def _state(self, model_id: int) -> ModelHealthState:
        if (st := self._states.get(model_id)) is not None:
            self._states.move_to_end(model_id)
            return st
        self._states[model_id] = st = ModelHealthState()
        while len(self._states) > self._max_models and (v := next((k for k, s in self._states.items() if not s.probe_in_flight), None)) is not None:
            self._states.pop(v, None)
        return st

    def reset(self) -> None:
        self._states, self._held = OrderedDict(), {}
        self._limiter.reset()

    async def acquire_slot(
        self,
        key: str,
        max_c: int | None,
        *,
        wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS,
    ) -> str | None:
        if not max_c or max_c <= 0:
            return None
        try:
            wt, lt = max(0.05, float(wait_timeout_seconds)), max(30.0, float(lease_ttl_seconds))
            lease = await self._limiter.acquire(key, int(max_c), wait_timeout_seconds=wt, lease_ttl_seconds=lt, redis_factory=lambda: get_redis_pool())
        except ConcurrencyLimitExceeded as exc:
            raise D.ModelCircuitOpenError(429, 1.0) from exc
        if lease:
            self._held[lease.token] = lease
        return lease.token if lease else None

    async def release_slot(self, key: str, tok: str | None) -> None:
        if tok:
            lease = self._held.pop(tok, None) or ConcurrencyLease(token=tok, keys=(key,), backend="redis")
            await self._limiter.release(lease, redis_factory=lambda: get_redis_pool())

    async def acquire_concurrency_slot(self, provider_id: int, *, max_concurrency: int | None = None, **kw: Any) -> str | None:
        return await self.acquire_slot(f"loom:provider:conc:{provider_id}", max_concurrency, **kw)

    async def release_concurrency_slot(self, provider_id: int, slot_token: str | None = None) -> None:
        await self.release_slot(f"loom:provider:conc:{provider_id}", slot_token)

    async def _redis(self, fn: Callable[[Any], Awaitable[Any]]) -> Any:
        try:
            return await asyncio.wait_for(fn(await get_redis_pool()), timeout=0.3)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return None

    async def sync_cooldowns_from_redis(self, model_ids: Sequence[int]) -> None:
        if not (uids := list(dict.fromkeys(int(m) for m in model_ids if int(m) > 0))):
            return
        vals, now_ep, now_mo = await self._redis(lambda r: r.mget([f"loom:model:cooldown:{m}" for m in uids])), time.time(), time.monotonic()
        for mid, raw in zip(uids, vals or ()):
            with suppress(ValueError, TypeError):
                s_str, u_str = (raw.decode() if isinstance(raw, bytes) else str(raw)).split(":", 1) if raw else ("", "")
                if s_str and (rem := float(u_str) - now_ep) > 0 and (tgt := now_mo + min(COOLDOWN_LIMIT_SECONDS, rem)) > (st := self._state(mid)).blocked_until:
                    st.blocked_until, st.last_status = tgt, int(s_str)

    def cooldown_remaining(self, model_id: int) -> float:
        st, now = self._state(model_id), time.monotonic()
        return (st.blocked_until - now) if st.blocked_until > now else (RECOVERY_PROBE_SECONDS if st.blocked_until > 0 and st.probe_in_flight else 0.0)

    def is_cooling(self, model_id: int) -> bool:
        return self.cooldown_remaining(model_id) > 0.0

    async def check_circuit(self, model_id: int, *, sync_redis: bool = True) -> bool:
        if sync_redis:
            await self.sync_cooldowns_from_redis([model_id])
        st, now = self._state(model_id), time.monotonic()
        if st.blocked_until > now or (st.blocked_until > 0 and st.probe_in_flight):
            raise D.ModelCircuitOpenError(st.last_status or 503, (st.blocked_until - now) if st.blocked_until > now else RECOVERY_PROBE_SECONDS)
        if st.blocked_until <= 0:
            return False
        st.pre_probe_blocked_until, st.probe_in_flight, st.blocked_until = st.blocked_until, True, now + RECOVERY_PROBE_SECONDS
        return True

    async def release_probe(self, model_id: int) -> None:
        st = self._state(model_id)
        st.blocked_until, st.probe_in_flight, st.pre_probe_blocked_until = (st.pre_probe_blocked_until if st.probe_in_flight else st.blocked_until), False, 0.0

    async def record_success(self, model_id: int) -> None:
        st = self._state(model_id)
        had = st.blocked_until > 0 or st.consecutive_failures > 0
        st.blocked_until, st.pre_probe_blocked_until, st.last_status, st.consecutive_failures, st.probe_in_flight = 0.0, 0.0, None, 0, False
        if had:
            await self._redis(lambda r: r.delete(f"loom:model:cooldown:{model_id}"))

    async def record_failure(
        self, model_id: int, *, status_code: int | None = None, retry_after: float = 0.0, is_connection_or_timeout: bool = False, is_probe: bool = False
    ) -> None:
        st = self._state(model_id)
        st.probe_in_flight, st.pre_probe_blocked_until, st.consecutive_failures = False, 0.0, st.consecutive_failures + 1
        if status_code in RETRYABLE_HTTP_STATUSES and status_code is not None:
            d = min(COOLDOWN_LIMIT_SECONDS, max(4.0 * (2 ** min(st.consecutive_failures - 1, 4)), retry_after))
            await self.open_cooldown(model_id, status_code, max(CONNECTION_TIMEOUT_COOLDOWN_SECONDS, d) if is_probe else d)
        elif is_connection_or_timeout and (is_probe or st.consecutive_failures >= CONNECTION_TIMEOUT_FAILURE_THRESHOLD):
            d = CONNECTION_TIMEOUT_COOLDOWN_SECONDS * (2 ** min(max(0, st.consecutive_failures - CONNECTION_TIMEOUT_FAILURE_THRESHOLD), 2))
            await self.open_cooldown(model_id, status_code or 503, min(COOLDOWN_LIMIT_SECONDS, d))

    async def open_cooldown(self, model_id: int, status_code: int, delay_seconds: float) -> None:
        st, bnd = self._state(model_id), max(1.0, min(COOLDOWN_LIMIT_SECONDS, float(delay_seconds)))
        st.probe_in_flight, st.pre_probe_blocked_until = False, 0.0
        if (tgt := time.monotonic() + bnd) > st.blocked_until:
            st.blocked_until, st.last_status = tgt, int(status_code)
        ttl = max(1, int(math.ceil(bnd)))
        await self._redis(lambda r: r.setex(f"loom:model:cooldown:{model_id}", ttl, f"{int(status_code)}:{time.time() + ttl:.3f}"))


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
    sync_redis: bool = True,
    tenant_id: int | None = None,
    tenant_max_concurrency: int | None = None,
) -> AsyncGenerator[TargetSlotGuard, None]:
    is_probe = await _REGISTRY.check_circuit(model_id, sync_redis=sync_redis)
    tk, pk = (f"loom:tenant:{int(tenant_id)}:conc" if tenant_id is not None else ""), f"loom:provider:conc:{provider_id}"
    kw, guard = {"wait_timeout_seconds": wait_timeout_seconds, "lease_ttl_seconds": lease_ttl_seconds}, TargetSlotGuard(is_probe, None)
    try:
        with harness_span("loom.model.capacity", attributes={"loom.provider.id": provider_id, "loom.model.id": model_id}) as span:
            started = time.perf_counter()
            try:
                guard.tenant_slot_token = await _REGISTRY.acquire_slot(tk, tenant_max_concurrency, **kw) if tk else None
                guard.slot_token = await _REGISTRY.acquire_slot(pk, max_concurrency, **kw)
            finally:
                span.set_attribute("loom.model.capacity_wait_ms", round((time.perf_counter() - started) * 1000))
        yield guard
    finally:
        if not guard.succeeded and guard.is_probe:
            await _REGISTRY.release_probe(model_id)
        await _REGISTRY.release_slot(pk, guard.slot_token)
        if tk:
            await _REGISTRY.release_slot(tk, guard.tenant_slot_token)


async def handle_target_failure(
    exc: Exception,
    *,
    model_id: int,
    current_context_window: int | None,
    remaining_context_windows: Sequence[int | None],
    is_probe: bool,
    emitted_to_caller: bool = False,
) -> bool:
    info, can_failover = D.classify_upstream_error(exc), (not emitted_to_caller) and bool(remaining_context_windows)
    if info.category == "context_overflow":
        return (
            False
            if emitted_to_caller
            else any(w is not None and (current_context_window is None or w > current_context_window) for w in remaining_context_windows)
        )
    if info.category in ("timeout", "connection") or (info.category == "invalid_response" and isinstance(exc, pe.ModelAPIError)):
        await _REGISTRY.record_failure(model_id, status_code=info.status_code, is_connection_or_timeout=True, is_probe=is_probe)
    elif info.category == "quota":
        await _REGISTRY.open_cooldown(model_id, info.status_code or 402, max(30.0, info.retry_after))
    elif info.category in ("rate_limit", "upstream") and (info.status_code is None or info.status_code in RETRYABLE_HTTP_STATUSES):
        await _REGISTRY.record_failure(model_id, status_code=info.status_code or 500, retry_after=info.retry_after, is_probe=is_probe)
    elif info.category in ("auth", "access_denied", "not_found"):
        if remaining_context_windows or emitted_to_caller:
            await _REGISTRY.open_cooldown(model_id, info.status_code or (404 if info.category == "not_found" else 401), 30.0)
    else:
        return False
    return can_failover


def model_retry_hint(exc: Exception) -> tuple[float, int | None] | None:
    if getattr(exc, "_gateway_failed_over", False) or getattr(exc, "_gateway_emitted_data", False):
        return None
    info = D.classify_upstream_error(exc)
    if info.should_retry_disabled or info.category in ("timeout", "quota"):
        return None
    if info.category == "connection":
        return 0.0, None
    return (
        (info.retry_after, info.status_code)
        if info.category in ("rate_limit", "upstream") and (info.status_code is None or info.status_code in RETRYABLE_HTTP_STATUSES)
        else None
    )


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
    attempt, loop, retry_until = 1, asyncio.get_running_loop(), asyncio.get_running_loop().time() + MODEL_RETRY_WINDOW_SECONDS
    while True:
        to, received = asyncio.timeout_at(retry_until if attempt > 1 else None), list[bool]()
        span = harness_tracer().start_span("loom.model.attempt", attributes={"loom.model.operation": str(operation), "loom.model.attempt": attempt})
        span_ended = False
        try:
            async with to:
                if on_attempt_start is not None:
                    async with sessions.begin() as db:
                        await on_attempt_start(db, operation)
                res = await invoke(lambda: received.append(True))
                span.set_attribute("loom.outcome", "ok")
                return res
        except Exception as exc:
            span.set_attribute("loom.outcome", "error")
            span.set_attribute("loom.error.type", type(exc).__name__)
            if isinstance(exc, TimeoutError) and to.expired():
                raise D.ModelRetryWindowExpired("模型重试窗口已到期") from exc
            if (fault := None if received else model_retry_hint(exc)) is None:
                raise
            cap = min(30.0, retry_delay_seconds * 2 ** max(0, attempt - 1))
            delay, now = max(fault[0], uniform(cap / 2, cap)), loop.time()
            if not (attempt <= max_retries and now + delay < retry_until and (deadline is None or fault[0] == 0 or now + delay < deadline)):
                raise
            span.set_attribute("loom.model.backoff_s", round(delay, 3))
            span.set_attribute("loom.model.retrying", True)
            span.end()
            span_ended = True
            logger.warning("模型响应前发生短暂故障 {} retry={} delay={:.3f} err={}", log_context, attempt, delay, type(exc).__name__)
            await asyncio.sleep(delay)
            if loop.time() >= retry_until:
                raise
            attempt += 1
        finally:
            if not span_ended:
                span.end()
