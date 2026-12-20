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
import re
import time
from typing import Any, TypeVar
from uuid import uuid4
import weakref

import httpx
from loguru import logger
from pydantic_ai.exceptions import (
    ModelAPIError, ModelAuthenticationError, ModelConnectionError, ModelContextWindowExceededError,
    ModelHTTPError, ModelNotFoundError, ModelOverloadedError, ModelQuotaExceededError, ModelRateLimitError,
    ModelRequestRejectedError, ModelRequestTimeout, ModelServerError, ModelTimeoutError, ModelUnavailableError,
)
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import (
    ConcurrencyLease, ConcurrencyLimitExceeded, DistributedConcurrencyLimiter, DistributedRateGovernor,
    QoSLane, qos_lane_priority,
)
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
PROBE_RACE_BACKOFF_SECONDS = 2.0
DEFAULT_CONCURRENCY_LEASE_SECONDS = 300.0
DEFAULT_CONCURRENCY_WAIT_SECONDS = 30.0
P0_RESERVED_RATIO = 0.25
P2_UTILIZATION_THRESHOLD = 0.75
LOW_WATERMARK_RATIO = 0.25
DEFAULT_LOW_WATERMARK_RECOVERY_SECONDS = 5.0
_EWMA_ALPHA = 0.25
_DURATION_PART_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(ms|s|m|h)", re.IGNORECASE)
_DURATION_UNITS = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}
_LUA_RELEASE_PROBE = """
if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end
"""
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


def p0_reserved_slots(max_concurrency: int) -> int:
    return max(1, math.ceil(max_concurrency * P0_RESERVED_RATIO)) if max_concurrency > 0 else 0


def effective_lane_concurrency_limit(max_concurrency: int, qos_lane: QoSLane, *, aimd_scale: float = 1.0) -> int:
    """计算 QoS 车道有效并发上限，确保 P0 >=25% 预留与背压让路语义。"""
    if max_concurrency <= 0:
        return 0
    if qos_lane == QoSLane.P0_INTERACTIVE:
        return max_concurrency
    budget = max(0, max_concurrency - p0_reserved_slots(max_concurrency))
    scale = max(0.0, min(1.0, float(aimd_scale)))
    if qos_lane == QoSLane.P1_SYNC_SUBAGENT:
        return 1 if max_concurrency == 1 else max(1, min(budget, math.floor(budget * max(0.25, scale))))
    return max(1, min(budget, math.floor(budget * scale))) if budget > 0 else 0


def _parse_non_negative_int(raw: str | None) -> int | None:
    if not raw or not (text := raw.strip()):
        return None
    try:
        val = int(float(text))
    except ValueError:
        return None
    return val if val >= 0 else None


def parse_reset_seconds(raw: str | None) -> float | None:
    """解析上游 x-ratelimit-reset-* 头（1m30s / 250ms / 秒数 / Unix 时间戳 / HTTP 日期）。"""
    if not raw or not (text := raw.strip()):
        return None
    try:
        numeric = float(text)
    except ValueError:
        matches = list(_DURATION_PART_RE.finditer(text))
        if matches and "".join(m.group(0) for m in matches).replace(" ", "") == text.replace(" ", ""):
            total = sum(float(m.group(1)) * _DURATION_UNITS[m.group(2).lower()] for m in matches)
            return total if math.isfinite(total) and total >= 0 else None
        return max(0.0, delta) if (delta := _http_date_delta(text)) is not None else None
    if not math.isfinite(numeric):
        return None
    return max(0.0, numeric - time.time()) if numeric > 1_000_000_000 else max(0.0, numeric)


@dataclass(frozen=True, slots=True)
class RateLimitSnapshot:
    requests_limit: int | None = None
    requests_remaining: int | None = None
    requests_reset_seconds: float | None = None
    tokens_limit: int | None = None
    tokens_remaining: int | None = None
    tokens_reset_seconds: float | None = None
    retry_after_seconds: float = 0.0


def parse_rate_limit_headers(headers: Mapping[str, str]) -> RateLimitSnapshot:
    lowered = {str(k).lower(): str(v) for k, v in headers.items()}

    def _first(names: tuple[str, ...]) -> str | None:
        return next((lowered[n] for n in names if n in lowered and lowered[n].strip()), None)

    return RateLimitSnapshot(
        requests_limit=_parse_non_negative_int(_first(("x-ratelimit-limit-requests", "x-ratelimit-limit", "ratelimit-limit"))),
        requests_remaining=_parse_non_negative_int(_first(("x-ratelimit-remaining-requests", "x-ratelimit-remaining", "ratelimit-remaining"))),
        requests_reset_seconds=parse_reset_seconds(_first(("x-ratelimit-reset-requests", "x-ratelimit-reset", "ratelimit-reset"))),
        tokens_limit=_parse_non_negative_int(_first(("x-ratelimit-limit-tokens",))),
        tokens_remaining=_parse_non_negative_int(_first(("x-ratelimit-remaining-tokens",))),
        tokens_reset_seconds=parse_reset_seconds(_first(("x-ratelimit-reset-tokens",))),
        retry_after_seconds=retry_after_seconds(lowered),
    )


@dataclass(slots=True)
class ProviderRateLimitState:
    requests_limit: int | None = None
    requests_remaining: int | None = None
    requests_reset_at: float = 0.0
    tokens_limit: int | None = None
    tokens_remaining: int | None = None
    tokens_reset_at: float = 0.0
    recovery_until: float = 0.0
    last_status_code: int | None = None
    last_observed_at: float = 0.0
    last_touched_mono: float = 0.0


@dataclass(slots=True)
class ModelHealthState:
    ewma_ttft_ms: float = 0.0
    blocked_until: float = 0.0
    pre_probe_blocked_until: float = 0.0
    recovery_until: float = 0.0
    last_status: int | None = None
    consecutive_failures: int = 0
    probe_in_flight: bool = False
    probe_token: str | None = None
    last_touched_mono: float = 0.0


def _api_error_status_and_retry_after(exc: Exception) -> tuple[int, float]:
    status = 429 if isinstance(exc, ModelRateLimitError) else (503 if isinstance(exc, ModelUnavailableError) else 500)
    explicit_ra = getattr(exc, "retry_after", None)
    return status, float(explicit_ra) if isinstance(explicit_ra, (int, float)) else 0.0


def _explicit_or_header_retry_after(exc: Exception) -> float:
    explicit_ra = getattr(exc, "retry_after", None)
    return float(explicit_ra) if isinstance(explicit_ra, (int, float)) else retry_after_seconds(getattr(exc, "headers", None) or {})


def _evict_map(
    store: dict[int, Any], now: float, *, max_size: int, idle_ttl: float,
    is_protected: Callable[[Any], bool], is_active: Callable[[Any], bool],
) -> None:
    for key in [k for k, st in store.items() if not is_protected(st) and not is_active(st) and (now - st.last_touched_mono) >= idle_ttl]:
        store.pop(key, None)
    if (overflow := len(store) - max_size) > 0:
        victims = sorted(
            ((k, st) for k, st in store.items() if not is_protected(st)),
            key=lambda item: (is_active(item[1]), item[1].last_touched_mono),
        )[:overflow]
        for key, _ in victims:
            store.pop(key, None)


class ModelResilienceRegistry:
    """按 provider_id 管理三车道 QoS 并发排队与限流观测，按 model_id 管理 AIMD 冷却与半开熔断。"""

    def __init__(self, *, idle_ttl_seconds: float = 3600.0, max_models: int = 2048, max_providers: int = 512) -> None:
        self._idle_ttl_seconds = max(0.01, float(idle_ttl_seconds))
        self._max_models, self._max_providers = max(1, int(max_models)), max(1, int(max_providers))
        self._states: dict[int, ModelHealthState] = {}
        self._provider_states: dict[int, ProviderRateLimitState] = {}
        self._limiter = DistributedConcurrencyLimiter(redis_factory=lambda: get_redis_pool())
        self._rate_governor = DistributedRateGovernor(redis_factory=lambda: get_redis_pool())
        self._held_leases: dict[str, ConcurrencyLease] = {}
        self._release_probe_scripts: weakref.WeakKeyDictionary[Any, Any] = weakref.WeakKeyDictionary()
        self._last_evict_mono = {"model": 0.0, "provider": 0.0}

    @property
    def rate_governor(self) -> DistributedRateGovernor:
        return self._rate_governor

    def _get_or_create(
        self, store: dict[int, Any], key: int, factory: Callable[[float], Any], *, bucket: str, max_size: int,
        is_protected: Callable[[Any], bool], is_active: Callable[[Any], bool],
    ) -> Any:
        now = time.monotonic()
        if (state := store.get(key)) is not None:
            state.last_touched_mono = now
            return state
        interval = min(60.0, self._idle_ttl_seconds)
        if len(store) >= max_size or (now - self._last_evict_mono[bucket]) >= interval:
            self._last_evict_mono[bucket] = now
            _evict_map(store, now, max_size=max_size, idle_ttl=self._idle_ttl_seconds, is_protected=is_protected, is_active=is_active)
        state = factory(now)
        store[key] = state
        if len(store) > max_size:
            _evict_map(store, now, max_size=max_size, idle_ttl=self._idle_ttl_seconds, is_protected=is_protected, is_active=is_active)
        return state

    def _state(self, model_id: int) -> ModelHealthState:
        return self._get_or_create(
            self._states, model_id, lambda now: ModelHealthState(last_touched_mono=now),
            bucket="model", max_size=self._max_models,
            is_protected=lambda st: st.probe_in_flight,
            is_active=lambda st: st.blocked_until > time.monotonic() or st.recovery_until > time.monotonic(),
        )

    def _provider_state(self, provider_id: int) -> ProviderRateLimitState:
        return self._get_or_create(
            self._provider_states, provider_id, lambda now: ProviderRateLimitState(last_touched_mono=now),
            bucket="provider", max_size=self._max_providers,
            is_protected=lambda _st: False,
            is_active=lambda st: st.recovery_until > time.monotonic(),
        )

    def reset(self) -> None:
        self._states.clear()
        self._provider_states.clear()
        self._held_leases.clear()
        self._limiter.reset()
        self._rate_governor.reset()
        self._release_probe_scripts.clear()
        self._last_evict_mono = {"model": 0.0, "provider": 0.0}

    def get_state(self, model_id: int) -> ModelHealthState:
        return self._state(model_id)

    def get_provider_state(self, provider_id: int) -> ProviderRateLimitState:
        return self._provider_state(provider_id)

    @staticmethod
    def _provider_scope(provider_id: int) -> str:
        return f"provider:{int(provider_id)}"

    def _bump_recovery(self, provider_id: int, delay: float, *, model_id: int | None = None) -> float:
        bounded = max(1.0, min(COOLDOWN_LIMIT_SECONDS, delay))
        until = time.monotonic() + bounded
        pstate = self._provider_state(provider_id)
        pstate.recovery_until = max(pstate.recovery_until, until)
        if model_id is not None:
            mstate = self._state(model_id)
            mstate.recovery_until = max(mstate.recovery_until, until)
        return bounded

    def provider_utilization(self, provider_id: int, max_concurrency: int | None) -> float:
        if max_concurrency is None or max_concurrency <= 0:
            return 0.0
        return float(self._limiter.local_in_flight(f"ypoint:provider:conc:{provider_id}")) / float(max_concurrency)

    def observe_response_headers(
        self, provider_id: int, status_code: int, headers: Mapping[str, str], *, model_id: int | None = None,
    ) -> ProviderRateLimitState:
        pstate, snap, now, scope = self._provider_state(provider_id), parse_rate_limit_headers(headers), time.monotonic(), self._provider_scope(provider_id)
        pstate.last_status_code, pstate.last_observed_at = int(status_code), now
        for attr in ("requests_limit", "requests_remaining", "tokens_limit", "tokens_remaining"):
            if (val := getattr(snap, attr)) is not None:
                setattr(pstate, attr, val)
        if snap.requests_reset_seconds is not None:
            pstate.requests_reset_at = now + snap.requests_reset_seconds
        if snap.tokens_reset_seconds is not None:
            pstate.tokens_reset_at = now + snap.tokens_reset_seconds

        if int(status_code) == 429:
            delay = max(snap.retry_after_seconds, snap.requests_reset_seconds or 0.0, snap.tokens_reset_seconds or 0.0, 4.0)
            bounded = self._bump_recovery(provider_id, delay, model_id=model_id)
            self._rate_governor.record_congestion(scope, retry_after_seconds=bounded)
            return pstate

        ratios: list[tuple[float, int, int, float | None]] = []
        for rem, lim, reset in (
            (snap.requests_remaining, snap.requests_limit or pstate.requests_limit, snap.requests_reset_seconds),
            (snap.tokens_remaining, snap.tokens_limit or pstate.tokens_limit, snap.tokens_reset_seconds),
        ):
            if rem is not None:
                if lim and lim > 0:
                    ratios.append((rem / lim, rem, lim, reset))
                elif rem <= 0:
                    ratios.append((0.0, 0, 1, reset))
        if ratios:
            worst_ratio, worst_rem, worst_lim, worst_reset = min(ratios, key=lambda item: item[0])
            if worst_ratio <= LOW_WATERMARK_RATIO:
                fallback_win = worst_reset if (worst_reset and worst_reset > 0) else DEFAULT_LOW_WATERMARK_RECOVERY_SECONDS
                window = self._bump_recovery(provider_id, fallback_win, model_id=model_id)
                self._rate_governor.observe_rate_limit(
                    scope, remaining=worst_rem, limit=worst_lim, reset_seconds=window, low_watermark_ratio=LOW_WATERMARK_RATIO,
                )
                return pstate
            if int(status_code) < 400:
                self._rate_governor.observe_rate_limit(
                    scope, remaining=worst_rem, limit=worst_lim, reset_seconds=worst_reset, low_watermark_ratio=LOW_WATERMARK_RATIO,
                )
                if worst_ratio >= 0.5:
                    pstate.recovery_until = 0.0
                    self._rate_governor.clear_congestion(scope)
                return pstate
        if int(status_code) < 400:
            self._rate_governor.record_success(scope)
        return pstate

    def recovery_remaining(self, provider_id: int, *, model_id: int | None = None) -> float:
        now = time.monotonic()
        rem = self._rate_governor.congestion_remaining(self._provider_scope(provider_id))
        if (pstate := self._provider_states.get(provider_id)) is not None and pstate.recovery_until > now:
            rem = max(rem, pstate.recovery_until - now)
        if model_id is not None and (mstate := self._states.get(model_id)) is not None and mstate.recovery_until > now:
            rem = max(rem, mstate.recovery_until - now)
        return rem

    def is_in_recovery(self, provider_id: int, *, model_id: int | None = None) -> bool:
        return self.recovery_remaining(provider_id, model_id=model_id) > 0.0

    async def _acquire_slot(
        self, key: str, effective_limit: int, *, wait_timeout_seconds: float, lease_ttl_seconds: float,
        redis_enabled: bool, qos_lane: QoSLane, retry_after: float = 1.0,
    ) -> str | None:
        if effective_limit <= 0:
            raise ModelCircuitOpenError(429, max(1.0, retry_after))
        try:
            lease = await self._limiter.acquire(
                key, effective_limit, wait_timeout_seconds=max(0.05, float(wait_timeout_seconds)),
                lease_ttl_seconds=max(30.0, float(lease_ttl_seconds)), redis_enabled=redis_enabled,
                redis_factory=lambda: get_redis_pool(), priority=qos_lane_priority(qos_lane),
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
        lease = self._held_leases.pop(slot_token, None)
        if lease is None and slot_token.startswith("redis:"):
            lease = ConcurrencyLease(token=slot_token, keys=(key,), backend="redis")
        if lease is not None:
            await self._limiter.release(lease, redis_factory=lambda: get_redis_pool())

    async def acquire_concurrency_slot(
        self, provider_id: int, *, max_concurrency: int | None = None, wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        redis_enabled: bool = False, lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS,
        qos_lane: QoSLane = QoSLane.P0_INTERACTIVE, model_id: int | None = None,
    ) -> str | None:
        if qos_lane == QoSLane.P2_BACKGROUND and (rem := self.recovery_remaining(provider_id, model_id=model_id)) > 0.0:
            raise ModelCircuitOpenError(429, max(1.0, rem))
        if max_concurrency is None or max_concurrency <= 0:
            return None
        limit = effective_lane_concurrency_limit(max_concurrency, qos_lane, aimd_scale=self._rate_governor.aimd_scale(self._provider_scope(provider_id)))
        return await self._acquire_slot(
            f"ypoint:provider:conc:{provider_id}", limit, wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds, redis_enabled=redis_enabled, qos_lane=qos_lane,
            retry_after=self.recovery_remaining(provider_id, model_id=model_id),
        )

    async def release_concurrency_slot(self, provider_id: int, slot_token: str | None = None, *, redis_enabled: bool = False) -> None:
        del redis_enabled
        await self._release_slot(f"ypoint:provider:conc:{provider_id}", slot_token)

    async def acquire_tenant_concurrency_slot(
        self, tenant_id: int | None, *, max_concurrency: int | None = None, wait_timeout_seconds: float = DEFAULT_CONCURRENCY_WAIT_SECONDS,
        redis_enabled: bool = False, lease_ttl_seconds: float = DEFAULT_CONCURRENCY_LEASE_SECONDS, qos_lane: QoSLane = QoSLane.P0_INTERACTIVE,
    ) -> str | None:
        if tenant_id is None or max_concurrency is None or max_concurrency <= 0:
            return None
        limit = effective_lane_concurrency_limit(int(max_concurrency), qos_lane)
        return await self._acquire_slot(
            f"ypoint:tenant:{int(tenant_id)}:conc", limit, wait_timeout_seconds=wait_timeout_seconds,
            lease_ttl_seconds=lease_ttl_seconds, redis_enabled=redis_enabled, qos_lane=qos_lane,
        )

    async def release_tenant_concurrency_slot(self, tenant_id: int | None, slot_token: str | None = None, *, redis_enabled: bool = False) -> None:
        del redis_enabled
        if tenant_id is not None:
            await self._release_slot(f"ypoint:tenant:{int(tenant_id)}:conc", slot_token)

    async def _redis_exec(self, redis_enabled: bool, fn: Callable[[Any], Awaitable[Any]], default: Any = None) -> Any:
        if not redis_enabled:
            return default
        try:
            return await asyncio.wait_for(fn(await get_redis_pool()), timeout=0.3)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return default

    async def sync_cooldowns_from_redis(self, model_ids: Sequence[int], *, redis_enabled: bool = False) -> None:
        unique_ids = list(dict.fromkeys(int(mid) for mid in model_ids if int(mid) > 0))
        if not redis_enabled or not unique_ids:
            return
        values = await self._redis_exec(True, lambda r: r.mget([f"ypoint:model:cooldown:{mid}" for mid in unique_ids]))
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

    async def _eval_release_probe(self, redis: Any, *, key: str, token: str) -> Any:
        if callable(register_fn := getattr(redis, "register_script", None)):
            script = None
            with suppress(TypeError):
                script = self._release_probe_scripts.get(redis)
            if script is None:
                script = register_fn(_LUA_RELEASE_PROBE)
                with suppress(TypeError):
                    self._release_probe_scripts[redis] = script
            return await script(keys=[key], args=[token])
        return await redis.eval(_LUA_RELEASE_PROBE, 1, key, token)

    async def _clear_probe_in_redis(self, model_id: int, state: ModelHealthState, *, redis_enabled: bool) -> None:
        token, state.probe_token = state.probe_token, None
        if token:
            await self._redis_exec(redis_enabled, lambda r: self._eval_release_probe(r, key=f"ypoint:model:probe:{model_id}", token=token))

    def is_cooling(self, model_id: int) -> bool:
        state, now = self._state(model_id), time.monotonic()
        return state.blocked_until > now or (state.blocked_until > 0 and state.probe_in_flight)

    def cooldown_remaining(self, model_id: int) -> float:
        state, now = self._state(model_id), time.monotonic()
        if state.blocked_until > now:
            return state.blocked_until - now
        return RECOVERY_PROBE_SECONDS if (state.blocked_until > 0 and state.probe_in_flight) else 0.0

    async def check_circuit(self, model_id: int, *, redis_enabled: bool = False, sync_redis: bool = True) -> bool:
        if sync_redis:
            await self.sync_cooldowns_from_redis([model_id], redis_enabled=redis_enabled)
        state, now = self._state(model_id), time.monotonic()
        if state.blocked_until > now:
            raise ModelCircuitOpenError(state.last_status or 503, state.blocked_until - now)
        if state.blocked_until <= 0:
            return False
        if state.probe_in_flight:
            raise ModelCircuitOpenError(state.last_status or 503, RECOVERY_PROBE_SECONDS)
        pre_probe_until = state.blocked_until
        state.pre_probe_blocked_until, state.probe_in_flight, state.blocked_until = pre_probe_until, True, now + RECOVERY_PROBE_SECONDS
        token, probe_ttl = uuid4().hex, max(1, int(math.ceil(RECOVERY_PROBE_SECONDS)))
        try:
            acquired = await self._redis_exec(
                redis_enabled, lambda r: r.set(f"ypoint:model:probe:{model_id}", token, nx=True, ex=probe_ttl), default=True,
            )
        except BaseException:
            state.probe_in_flight, state.blocked_until, state.pre_probe_blocked_until = False, pre_probe_until, 0.0
            raise
        if not acquired:
            state.probe_in_flight, state.blocked_until, state.pre_probe_blocked_until = False, time.monotonic() + PROBE_RACE_BACKOFF_SECONDS, 0.0
            raise ModelCircuitOpenError(state.last_status or 503, PROBE_RACE_BACKOFF_SECONDS)
        state.probe_token = token if redis_enabled else None
        return True

    async def release_probe(self, model_id: int, *, redis_enabled: bool = False) -> None:
        state = self._state(model_id)
        if state.probe_in_flight:
            state.probe_in_flight, state.blocked_until = False, state.pre_probe_blocked_until
        state.pre_probe_blocked_until = 0.0
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)

    async def record_success(
        self, model_id: int, *, is_probe: bool = False, ttft_ms: float | None = None,
        redis_enabled: bool = False, provider_id: int | None = None,
    ) -> None:
        del is_probe
        state = self._state(model_id)
        had_cooldown = state.blocked_until > 0 or state.consecutive_failures > 0
        state.blocked_until = state.pre_probe_blocked_until = 0.0
        state.last_status, state.consecutive_failures, state.probe_in_flight = None, 0, False
        if ttft_ms is not None and ttft_ms >= 0:
            state.ewma_ttft_ms = ttft_ms if state.ewma_ttft_ms <= 0 else (_EWMA_ALPHA * ttft_ms + (1.0 - _EWMA_ALPHA) * state.ewma_ttft_ms)
        if provider_id is not None:
            self._rate_governor.record_success(self._provider_scope(provider_id))
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)
        if had_cooldown:
            await self._redis_exec(redis_enabled, lambda r: r.delete(f"ypoint:model:cooldown:{model_id}"))

    async def record_failure(
        self, model_id: int, *, status_code: int | None = None, retry_after: float = 0.0,
        is_connection_or_timeout: bool = False, is_probe: bool = False, redis_enabled: bool = False, provider_id: int | None = None,
    ) -> None:
        state = self._state(model_id)
        state.probe_in_flight, state.pre_probe_blocked_until = False, 0.0
        state.consecutive_failures += 1
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)
        if status_code is not None and status_code in RETRYABLE_HTTP_STATUSES:
            delay = min(COOLDOWN_LIMIT_SECONDS, max(4.0 * (2 ** min(state.consecutive_failures - 1, 4)), retry_after))
            if is_probe:
                delay = max(CONNECTION_TIMEOUT_COOLDOWN_SECONDS, delay)
            if int(status_code) == 429:
                if provider_id is not None:
                    self._bump_recovery(provider_id, delay, model_id=model_id)
                    self._rate_governor.record_congestion(self._provider_scope(provider_id), retry_after_seconds=delay)
                else:
                    state.recovery_until = max(state.recovery_until, time.monotonic() + delay)
            await self.open_cooldown(model_id, status_code, delay, redis_enabled=redis_enabled)
        elif is_connection_or_timeout and (is_probe or state.consecutive_failures >= CONNECTION_TIMEOUT_FAILURE_THRESHOLD):
            exponent = max(0, state.consecutive_failures - CONNECTION_TIMEOUT_FAILURE_THRESHOLD)
            delay = min(COOLDOWN_LIMIT_SECONDS, CONNECTION_TIMEOUT_COOLDOWN_SECONDS * (2 ** min(exponent, 2)))
            await self.open_cooldown(model_id, status_code or 503, delay, redis_enabled=redis_enabled)

    async def open_cooldown(self, model_id: int, status_code: int, delay_seconds: float, *, redis_enabled: bool = False) -> None:
        state = self._state(model_id)
        bounded = max(1.0, min(COOLDOWN_LIMIT_SECONDS, float(delay_seconds)))
        target = time.monotonic() + bounded
        state.probe_in_flight, state.pre_probe_blocked_until = False, 0.0
        await self._clear_probe_in_redis(model_id, state, redis_enabled=redis_enabled)
        if target > state.blocked_until:
            state.blocked_until, state.last_status = target, int(status_code)
        ttl = max(1, int(math.ceil(bounded)))
        await self._redis_exec(redis_enabled, lambda r: r.setex(f"ypoint:model:cooldown:{model_id}", ttl, f"{int(status_code)}:{time.time() + ttl:.3f}"))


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
    lease_ttl_seconds: float, redis_enabled: bool, sync_redis: bool = True,
    tenant_id: int | None = None, tenant_max_concurrency: int | None = None, qos_lane: QoSLane = QoSLane.P0_INTERACTIVE,
) -> AsyncGenerator[TargetSlotGuard, None]:
    """统一执行模型半开熔断校验、租户并发配额准入与供应商三车道 QoS 并发槽位准入。"""
    registry = get_resilience_registry()
    is_probe = await registry.check_circuit(model_id, redis_enabled=redis_enabled, sync_redis=sync_redis)
    tenant_token: str | None = None
    try:
        tenant_token = await registry.acquire_tenant_concurrency_slot(
            tenant_id, max_concurrency=tenant_max_concurrency, wait_timeout_seconds=wait_timeout_seconds,
            redis_enabled=redis_enabled, lease_ttl_seconds=lease_ttl_seconds, qos_lane=qos_lane,
        )
        slot_token = await registry.acquire_concurrency_slot(
            provider_id, max_concurrency=max_concurrency, wait_timeout_seconds=wait_timeout_seconds,
            redis_enabled=redis_enabled, lease_ttl_seconds=lease_ttl_seconds, qos_lane=qos_lane, model_id=model_id,
        )
    except BaseException:
        if tenant_token is not None:
            await registry.release_tenant_concurrency_slot(tenant_id, tenant_token, redis_enabled=redis_enabled)
        if is_probe:
            await registry.release_probe(model_id, redis_enabled=redis_enabled)
        raise

    guard = TargetSlotGuard(is_probe=is_probe, slot_token=slot_token, tenant_slot_token=tenant_token)
    try:
        yield guard
    finally:
        if not guard.succeeded and guard.is_probe:
            await registry.release_probe(model_id, redis_enabled=redis_enabled)
        await registry.release_concurrency_slot(provider_id, guard.slot_token, redis_enabled=redis_enabled)
        await registry.release_tenant_concurrency_slot(tenant_id, guard.tenant_slot_token, redis_enabled=redis_enabled)


async def handle_target_failure(
    exc: Exception, *, model_id: int, current_context_window: int | None, remaining_context_windows: Sequence[int | None],
    is_probe: bool, redis_enabled: bool, emitted_to_caller: bool = False, provider_id: int | None = None,
) -> bool:
    """记录上游失败冷却并判定是否允许切换备选模型；半流故障仍记录熔断冷却，仅禁止切换。"""
    registry = get_resilience_registry()
    can_failover = (not emitted_to_caller) and bool(remaining_context_windows)
    if is_model_context_overflow(exc):
        return False if emitted_to_caller else any(
            win is not None and (current_context_window is None or win > current_context_window) for win in remaining_context_windows
        )
    if isinstance(exc, _TIMEOUT_CONN_TYPES) or (isinstance(exc, ProviderStatusError) and int(exc.status_code) == 408):
        status = getattr(exc, "status_code", None)
        await registry.record_failure(
            model_id, status_code=int(status) if isinstance(status, int) else None,
            is_connection_or_timeout=True, is_probe=is_probe, redis_enabled=redis_enabled,
        )
        return can_failover
    if isinstance(exc, ModelQuotaExceededError) or (isinstance(exc, (ProviderStatusError, ModelHTTPError)) and int(exc.status_code) == 402):
        await registry.open_cooldown(
            model_id, int(getattr(exc, "status_code", None) or 402),
            max(30.0, _explicit_or_header_retry_after(exc)), redis_enabled=redis_enabled,
        )
        return can_failover
    if isinstance(exc, (ProviderStatusError, ModelHTTPError)):
        status = int(exc.status_code)
        if provider_id is not None:
            registry.observe_response_headers(provider_id, status, getattr(exc, "headers", None) or {}, model_id=model_id)
        if status in RETRYABLE_HTTP_STATUSES:
            await registry.record_failure(
                model_id, status_code=status, retry_after=_explicit_or_header_retry_after(exc),
                is_probe=is_probe, redis_enabled=redis_enabled, provider_id=provider_id,
            )
            return can_failover
        if status in {401, 403, 404}:
            if remaining_context_windows or emitted_to_caller:
                await registry.open_cooldown(model_id, status, 30.0, redis_enabled=redis_enabled)
            return can_failover
        return False
    if isinstance(exc, (ModelAuthenticationError, ModelNotFoundError)):
        if remaining_context_windows or emitted_to_caller:
            await registry.open_cooldown(model_id, 404 if isinstance(exc, ModelNotFoundError) else 401, 30.0, redis_enabled=redis_enabled)
        return can_failover
    if isinstance(exc, ModelRequestRejectedError):
        return False
    if isinstance(exc, _API_TRANSIENT_TYPES):
        status, ra = _api_error_status_and_retry_after(exc)
        await registry.record_failure(model_id, status_code=status, retry_after=ra, is_probe=is_probe, redis_enabled=redis_enabled, provider_id=provider_id)
        return can_failover
    if isinstance(exc, ModelAPIError):
        await registry.record_failure(model_id, is_connection_or_timeout=True, is_probe=is_probe, redis_enabled=redis_enabled)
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
            current,
            (ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, httpx.TimeoutException, TimeoutError, ModelQuotaExceededError),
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
