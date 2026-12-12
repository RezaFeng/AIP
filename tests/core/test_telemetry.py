# -*- coding: utf-8 -*-
"""原生 Pydantic AI OTLP 遥测与统一分布式并发限流原语单元测试。"""

import asyncio
from typing import Any

from opentelemetry import trace
import pytest
from pydantic_ai import Agent
from redis.exceptions import RedisError

from app.core.concurrency import ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
from app.core.settings import TelemetrySettings
from app.core.telemetry import (
    SPAN_METADATA_KEYS,
    configure_telemetry,
    parse_otlp_headers,
    run_trace_context,
    shutdown_telemetry,
)


def test_parse_otlp_headers_handles_whitespace_and_invalid_entries() -> None:
    assert parse_otlp_headers("") == {}
    assert parse_otlp_headers("  api_key = secret-123 , x-tenant=acme=prod , bad-entry , =noval ") == {
        "api_key": "secret-123",
        "x-tenant": "acme=prod",
    }


def test_configure_telemetry_noop_when_endpoint_empty() -> None:
    try:
        enabled = configure_telemetry(TelemetrySettings(otlp_endpoint=""))
        assert enabled is False
        assert Agent._instrument_default is False
    finally:
        shutdown_telemetry()


def test_configure_telemetry_enables_native_pydantic_ai_instrumentation_and_shuts_down() -> None:
    try:
        enabled = configure_telemetry(
            TelemetrySettings(
                otlp_endpoint="http://127.0.0.1:6006/v1/traces",
                otlp_headers="x-api-key=test-token",
                service_name="y-point-test",
                timeout_seconds=5,
            )
        )
        assert enabled is True
        inst = Agent._instrument_default
        assert inst is not False
        assert inst.version == 5
        assert inst.include_content is True
        assert inst.include_binary_content is False
        assert inst.use_aggregated_usage_attribute_names is True
        assert tuple(inst.span_metadata_keys) == SPAN_METADATA_KEYS
    finally:
        shutdown_telemetry()
    assert Agent._instrument_default is False


def test_run_trace_context_attaches_shared_w3c_trace_id_for_parent_and_child() -> None:
    trace_hex = "0123456789abcdef0123456789abcdef"
    expected_int = int(trace_hex, 16)

    with run_trace_context(trace_hex, parent_run_id=None):
        parent_ctx = trace.get_current_span().get_span_context()
        assert parent_ctx.trace_id == expected_int
        assert parent_ctx.is_remote is True
        assert parent_ctx.trace_flags.sampled is True

    with run_trace_context(trace_hex, parent_run_id="run-parent-1"):
        child_ctx = trace.get_current_span().get_span_context()
        assert child_ctx.trace_id == expected_int
        assert child_ctx.span_id != parent_ctx.span_id
        assert child_ctx.is_remote is True

    # 非法或空 trace_id 静默透传不抛错
    with run_trace_context("not-a-trace-id"):
        assert trace.get_current_span().get_span_context().trace_id != expected_int
    with run_trace_context(None):
        assert trace.get_current_span().get_span_context().trace_id != expected_int


@pytest.mark.anyio
async def test_distributed_concurrency_limiter_local_atomic_multi_bucket_and_fail_fast() -> None:
    limiter = DistributedConcurrencyLimiter()
    try:
        lease1 = await limiter.acquire_many([("b:global", 2), ("b:owner", 1)], wait_timeout_seconds=0.0)
        assert lease1 is not None and lease1.backend == "local"

        # 第二个桶已满时应立即失败且不泄露第一个桶的槽位
        with pytest.raises(ConcurrencyLimitExceeded):
            await limiter.acquire_many([("b:global", 2), ("b:owner", 1)], wait_timeout_seconds=0.0)

        # 验证 b:global 仍保有 1 个剩余名额（未因失败泄漏）
        lease_other = await limiter.acquire("b:global", 2, wait_timeout_seconds=0.0)
        assert lease_other is not None
        await limiter.release(lease_other)
        await limiter.release(lease1)

        # 释放后可重新获取
        async with limiter.slot("b:owner", 1, wait_timeout_seconds=0.0) as reacquired:
            assert reacquired is not None
    finally:
        limiter.reset()


@pytest.mark.anyio
async def test_distributed_concurrency_limiter_redis_lua_and_error_fallback() -> None:
    zsets: dict[str, dict[str, float]] = {}

    class _FakeRedis:
        def __init__(self, *, fail: bool = False) -> None:
            self.fail = fail
            self.zrem_calls: list[tuple[str, str]] = []

        async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
            if self.fail:
                raise RedisError("redis down")
            keys = list(keys_and_args[:numkeys])
            args = list(keys_and_args[numkeys:])
            now = float(args[0])
            if numkeys == 1:
                limit, ttl, token = int(args[1]), float(args[2]), str(args[3])
                bucket = zsets.setdefault(keys[0], {})
                for k in [m for m, score in bucket.items() if score <= now]:
                    del bucket[k]
                if len(bucket) < limit:
                    bucket[token] = now + ttl
                    return 1
                return 0
            ttl, token = float(args[1]), str(args[2])
            limits = [int(v) for v in args[3 : 3 + numkeys]]
            for key, lim in zip(keys, limits, strict=True):
                bucket = zsets.setdefault(key, {})
                for k in [m for m, score in bucket.items() if score <= now]:
                    del bucket[k]
                if len(bucket) >= lim:
                    return 0
            for key in keys:
                zsets.setdefault(key, {})[token] = now + ttl
            return 1

        async def zrem(self, key: str, token: str) -> int:
            self.zrem_calls.append((key, token))
            return 1 if zsets.get(key, {}).pop(token, None) is not None else 0

    fake = _FakeRedis()
    limiter = DistributedConcurrencyLimiter(redis_factory=lambda: asyncio.sleep(0, result=fake))
    try:
        async with limiter.slots([("r:g", 1), ("r:o", 1)], redis_enabled=True, wait_timeout_seconds=0.0) as lease:
            assert lease is not None and lease.backend == "redis"
            with pytest.raises(ConcurrencyLimitExceeded):
                await limiter.acquire("r:g", 1, redis_enabled=True, wait_timeout_seconds=0.0)
        assert len(fake.zrem_calls) == 2

        # Redis 异常时优雅降级到本地 Semaphore，不中断业务
        broken = _FakeRedis(fail=True)
        async with limiter.slot(
            "r:fallback",
            1,
            redis_enabled=True,
            redis_factory=lambda: asyncio.sleep(0, result=broken),
        ) as local_lease:
            assert local_lease is not None and local_lease.backend == "local"
    finally:
        limiter.reset()
