# -*- coding: utf-8 -*-
"""进程内无锁 + 可选 Redis 同步的 Endpoint 级熔断、有界并发与 Session KV-Cache 亲和路由器（providers 域私有模块）。"""

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import blake2b
import math
from random import uniform
import time
from typing import TypeVar

from redis.exceptions import RedisError

from app.db.redis_client import get_redis_pool
from app.services.providers.dialects import EndpointCircuitOpenError

RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504, 529})
COOLDOWN_LIMIT_SECONDS = 120.0
RECOVERY_PROBE_SECONDS = 20.0
_EWMA_ALPHA = 0.25

EndpointT = TypeVar("EndpointT")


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


def retry_delay_seconds(attempt: int, base: float) -> float:
    """等抖动指数退避，单次最多等待 30 秒。"""
    ceiling = min(30.0, base * 2 ** max(0, attempt - 1))
    return uniform(ceiling / 2, ceiling)


@dataclass(slots=True)
class EndpointHealthState:
    in_flight: int = 0
    ewma_ttft_ms: float = 0.0
    blocked_until: float = 0.0
    last_status: int | None = None
    consecutive_failures: int = 0
    probe_in_flight: bool = False


class EndpointResilienceRegistry:
    """管理每个物理推理节点的并发数、EWMA TTFT、熔断冷却与 Session 一致性哈希排序。"""

    def __init__(self) -> None:
        self._states: dict[int, EndpointHealthState] = {}

    def _state(self, endpoint_id: int) -> EndpointHealthState:
        state = self._states.get(endpoint_id)
        if state is None:
            state = EndpointHealthState()
            self._states[endpoint_id] = state
        return state

    def reset(self) -> None:
        self._states.clear()

    def get_state(self, endpoint_id: int) -> EndpointHealthState:
        return self._state(endpoint_id)

    async def _sync_cooldown_from_redis(self, endpoint_id: int, *, redis_enabled: bool) -> None:
        if not redis_enabled:
            return
        state = self._state(endpoint_id)
        try:
            redis = await get_redis_pool()
            raw = await asyncio.wait_for(redis.get(f"ypoint:provider:cooldown:{endpoint_id}"), timeout=0.3)
            if not raw:
                return
            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            status_str, until_epoch_str = text.split(":", 1)
            remaining = float(until_epoch_str) - time.time()
            if remaining > 0:
                target = time.monotonic() + min(COOLDOWN_LIMIT_SECONDS, remaining)
                if target > state.blocked_until:
                    state.blocked_until = target
                    state.last_status = int(status_str)
        except (RedisError, RuntimeError, TimeoutError, OSError, ValueError):
            return

    async def _publish_cooldown_to_redis(
        self,
        endpoint_id: int,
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
                redis.setex(f"ypoint:provider:cooldown:{endpoint_id}", ttl, f"{status_code}:{until_epoch:.3f}"),
                timeout=0.3,
            )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return

    async def acquire_slot(
        self,
        endpoint_id: int,
        *,
        max_concurrency: int | None = None,
        redis_enabled: bool = False,
    ) -> bool:
        """进入节点执行槽位；冷却中抛出 EndpointCircuitOpenError，到期放行单探测请求。返回是否为恢复探测。"""
        await self._sync_cooldown_from_redis(endpoint_id, redis_enabled=redis_enabled)
        state = self._state(endpoint_id)
        now = time.monotonic()
        is_probe = False
        if state.blocked_until > now:
            raise EndpointCircuitOpenError(state.last_status or 503, state.blocked_until - now)
        if state.blocked_until > 0 and state.blocked_until <= now:
            if state.probe_in_flight:
                raise EndpointCircuitOpenError(state.last_status or 503, RECOVERY_PROBE_SECONDS)
            state.probe_in_flight = True
            state.blocked_until = now + RECOVERY_PROBE_SECONDS
            is_probe = True
        if max_concurrency is not None and max_concurrency > 0 and state.in_flight >= max_concurrency:
            if is_probe:
                state.probe_in_flight = False
            raise EndpointCircuitOpenError(429, 1.0)
        state.in_flight += 1
        return is_probe

    def release_slot(
        self,
        endpoint_id: int,
        *,
        succeeded: bool,
        is_probe: bool = False,
        ttft_ms: float | None = None,
    ) -> None:
        state = self._state(endpoint_id)
        state.in_flight = max(0, state.in_flight - 1)
        if is_probe:
            state.probe_in_flight = False
        if succeeded:
            state.blocked_until = 0.0
            state.last_status = None
            state.consecutive_failures = 0
            if ttft_ms is not None and ttft_ms >= 0:
                state.ewma_ttft_ms = ttft_ms if state.ewma_ttft_ms <= 0 else (
                    _EWMA_ALPHA * ttft_ms + (1.0 - _EWMA_ALPHA) * state.ewma_ttft_ms
                )
        else:
            state.consecutive_failures += 1

    async def open_cooldown(
        self,
        endpoint_id: int,
        status_code: int,
        delay_seconds: float,
        *,
        redis_enabled: bool = False,
    ) -> None:
        state = self._state(endpoint_id)
        bounded = max(1.0, min(COOLDOWN_LIMIT_SECONDS, float(delay_seconds)))
        target = time.monotonic() + bounded
        if target > state.blocked_until:
            state.blocked_until = target
            state.last_status = int(status_code)
        await self._publish_cooldown_to_redis(endpoint_id, int(status_code), bounded, redis_enabled=redis_enabled)

    def _hrw_score(self, affinity_key: str, endpoint_id: int, weight: int) -> float:
        digest = blake2b(f"{affinity_key}:{endpoint_id}".encode("utf-8"), digest_size=8).digest()
        # 映射到 (0, 1]，加权 Rendezvous 哈希：-w / ln(u)
        unit = (int.from_bytes(digest, "big") + 1) / (1 << 64)
        return -max(1, weight) / math.log(unit)

    def order_endpoints(
        self,
        endpoints: Sequence[EndpointT],
        *,
        affinity_key: str | None = None,
    ) -> list[EndpointT]:
        """按 priority 分层 + 同层 Session 一致性哈希（带负载与冷却溢出）排序候选推理节点。"""
        if len(endpoints) <= 1:
            return list(endpoints)
        now = time.monotonic()
        tiers: dict[int, list[EndpointT]] = {}
        for ep in endpoints:
            priority = int(getattr(ep, "priority", 0))
            tiers.setdefault(priority, []).append(ep)

        ordered: list[EndpointT] = []
        for priority in sorted(tiers):
            group = tiers[priority]
            healthy: list[EndpointT] = []
            saturated_or_cooling: list[EndpointT] = []
            for ep in group:
                ep_id = int(getattr(ep, "endpoint_id", 0))
                max_conc = getattr(ep, "max_concurrency", None)
                state = self._state(ep_id)
                cooling = state.blocked_until > now
                saturated = max_conc is not None and max_conc > 0 and state.in_flight >= max_conc
                if cooling or saturated:
                    saturated_or_cooling.append(ep)
                else:
                    healthy.append(ep)

            if affinity_key:
                healthy.sort(
                    key=lambda ep: self._hrw_score(
                        affinity_key,
                        int(getattr(ep, "endpoint_id", 0)),
                        int(getattr(ep, "weight", 100)),
                    ),
                    reverse=True,
                )
            else:
                healthy.sort(
                    key=lambda ep: (
                        self._state(int(getattr(ep, "endpoint_id", 0))).in_flight,
                        self._state(int(getattr(ep, "endpoint_id", 0))).ewma_ttft_ms,
                        -int(getattr(ep, "weight", 100)),
                    )
                )
            saturated_or_cooling.sort(
                key=lambda ep: (
                    self._state(int(getattr(ep, "endpoint_id", 0))).blocked_until,
                    self._state(int(getattr(ep, "endpoint_id", 0))).in_flight,
                )
            )
            ordered.extend(healthy)
            ordered.extend(saturated_or_cooling)
        return ordered


_REGISTRY = EndpointResilienceRegistry()


def get_resilience_registry() -> EndpointResilienceRegistry:
    return _REGISTRY


def reset_resilience_state() -> None:
    _REGISTRY.reset()
