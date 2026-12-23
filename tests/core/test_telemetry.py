# -*- coding: utf-8 -*-
"""原生 Pydantic AI OTLP 遥测与统一分布式并发限流原语单元测试。"""

import asyncio
from collections.abc import Iterator
from typing import Any, cast

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
import pytest
from pydantic_ai import Agent
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.concurrency import ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
from app.core.settings import TelemetrySettings
import app.core.telemetry as telemetry_mod
from app.core.telemetry import (
    SPAN_METADATA_KEYS,
    configure_telemetry,
    harness_span,
    parse_otlp_headers,
    record_span,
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
                service_name="loom-test",
                timeout_seconds=5,
            )
        )
        assert enabled is True
        inst = Agent._instrument_default
        assert inst is not False and inst is not True
        assert inst.version == 5
        assert inst.include_content is False
        assert inst.include_binary_content is False
        assert inst.include_model_request_parameters is False
        assert inst.include_message_history is False
        settings = TelemetrySettings(content_run_ids="r1, r2")
        diagnostic = telemetry_mod.diagnostic_instrumentation(settings, "r2")
        assert diagnostic is not None and diagnostic.settings.include_content
        assert telemetry_mod.diagnostic_instrumentation(settings, "r3") is None
        assert inst.use_aggregated_usage_attribute_names is True
        assert tuple(inst.span_metadata_keys) == SPAN_METADATA_KEYS
    finally:
        shutdown_telemetry()
    assert Agent._instrument_default is False


def test_run_trace_context_attaches_shared_w3c_trace_id_for_parent_and_child(span_exporter: InMemorySpanExporter) -> None:
    trace_hex = "0123456789abcdef0123456789abcdef"
    with run_trace_context(trace_hex), harness_span("parent") as parent:
        assert parent.get_span_context().trace_id == int(trace_hex, 16)
        carrier = telemetry_mod.current_traceparent()
        assert carrier
    with run_trace_context(trace_hex, carrier), harness_span("child"):
        pass
    with run_trace_context("b" * 32, carrier), harness_span("unrelated"):
        pass
    root, child, unrelated = span_exporter.get_finished_spans()
    assert root.parent is None and unrelated.parent is None
    assert child.parent and child.parent.span_id == root.context.span_id and child.parent.is_remote
    assert child.context.trace_id == root.context.trace_id != unrelated.context.trace_id
    assert telemetry_mod.current_traceparent() is None


@pytest.mark.anyio
async def test_distributed_concurrency_limiter_atomic_multi_bucket_and_fail_fast() -> None:
    limiter = DistributedConcurrencyLimiter()
    try:
        lease1 = await limiter.acquire_many([("b:global", 2), ("b:owner", 1)], wait_timeout_seconds=0.0)
        assert lease1 is not None and lease1.backend == "redis"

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
        async with limiter.slots([("r:g", 1), ("r:o", 1)], wait_timeout_seconds=0.0) as lease:
            assert lease is not None and lease.backend == "redis"
            with pytest.raises(ConcurrencyLimitExceeded):
                await limiter.acquire("r:g", 1, wait_timeout_seconds=0.0)
        assert len(fake.zrem_calls) == 2

        # Redis 异常时 fail-closed 直接抛错（纯 Redis 单轨，无本地 Semaphore 降级）
        broken = _FakeRedis(fail=True)
        with pytest.raises(RedisError):
            await limiter.acquire(
                "r:fallback",
                1,
                redis_factory=lambda: asyncio.sleep(0, result=broken),
            )
    finally:
        limiter.reset()


def test_settings_config_ssot_and_context_visibility_scope() -> None:
    from app.core.config import BaseConfig
    from app.core.context_budget import ContextVisibilityScope
    from app.core.settings import AppSettings

    assert BaseConfig(_env_file=()).to_app_settings() == AppSettings()
    assert BaseConfig(_env_file=(), RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS=150).to_run_runtime_settings().root_max_total_actions == 150
    cfg_both = BaseConfig(_env_file=(), RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS=150, RUN_ROOT_MAX_TOTAL_ACTIONS=300)
    assert cfg_both.to_run_runtime_settings().root_max_total_actions == 300

    scope = ContextVisibilityScope(
        tenant_id=1,
        user_id=7,
        project_id="p1",
        space_id="s1",
        allowed_scopes=frozenset({"custom:a"}),
        revoked_scopes=frozenset({"revoked:1"}),
    )
    assert scope.allows(visibility_scope="global") is True
    assert scope.allows(visibility_scope="tenant:1") is True
    assert scope.allows(visibility_scope="tenant:2") is False
    assert scope.allows(visibility_scope="user:7") is True
    assert scope.allows(visibility_scope="project:p1") is True
    assert scope.allows(visibility_scope="space:s2") is False
    assert scope.allows(visibility_scope="custom:a") is True
    assert scope.allows(visibility_scope="custom:b") is False
    assert scope.allows(visibility_scope="revoked:1") is False


@pytest.mark.anyio
async def test_db_dialect_helpers_and_domain_exception_handlers() -> None:
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient
    from sqlalchemy import select
    from app.core.exception_handlers import register_exception_handlers
    from app.core.execution import RunConflictError, RunNotFoundError
    from app.db.session import is_postgres_session, tx_advisory_lock, with_skip_locked

    class _FakeDialect:
        def __init__(self, name: str) -> None:
            self.name = name

    class _FakeDb:
        def __init__(self, dialect_name: str) -> None:
            self.bind = type("_B", (), {"dialect": _FakeDialect(dialect_name)})()
            self.executed: list[tuple[str, dict[str, Any] | None]] = []

        async def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> None:
            self.executed.append((str(stmt), params))

    pg_db, sq_db = _FakeDb("postgresql"), _FakeDb("sqlite")
    assert is_postgres_session(cast(AsyncSession, pg_db)) is True
    assert is_postgres_session(cast(AsyncSession, sq_db)) is False
    await tx_advisory_lock(cast(AsyncSession, pg_db), "k1")
    await tx_advisory_lock(cast(AsyncSession, sq_db), "k1")
    assert len(pg_db.executed) == 1 and pg_db.executed[0][1] == {"lock_key": "k1"}
    assert sq_db.executed == []
    stmt = select(1)
    assert with_skip_locked(stmt, cast(AsyncSession, sq_db)) is stmt
    assert with_skip_locked(stmt, cast(AsyncSession, pg_db)) is not stmt

    app = FastAPI()
    register_exception_handlers(app, debug=False)

    @app.get("/perm")
    async def _perm():
        raise PermissionError("denied")

    @app.get("/nf")
    async def _nf():
        raise RunNotFoundError("missing")

    @app.get("/cf")
    async def _cf():
        raise RunConflictError("stale")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/perm")).status_code == 403
        assert (await client.get("/nf")).status_code == 404
        assert (await client.get("/cf")).status_code == 409


@pytest.fixture
def span_exporter(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(id_generator=telemetry_mod.RunIdGenerator())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(telemetry_mod, "_active_tracer_provider", provider)
    try:
        yield exporter
    finally:
        provider.shutdown()


def test_harness_span_noop_when_provider_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(telemetry_mod, "_active_tracer_provider", None)
    with harness_span("loom.run.execute", attributes={"loom.run_id": "r1"}) as span:
        assert isinstance(span, trace.NonRecordingSpan)
    ended = record_span("loom.run.prepare", 1_000, 2_000, attributes={"loom.dropped": None})
    assert isinstance(ended, trace.NonRecordingSpan)


def test_harness_span_nesting_and_none_filtering(span_exporter: InMemorySpanExporter) -> None:
    with harness_span("loom.run.execute", attributes={"loom.run_id": "r1", "loom.parent_run_id": None}):
        with harness_span("loom.step.model", attributes={"loom.step.index": 1}):
            pass
    spans = {s.name: s for s in span_exporter.get_finished_spans()}
    root = spans["loom.run.execute"]
    child = spans["loom.step.model"]
    assert child.parent is not None and child.parent.span_id == root.context.span_id
    assert child.context.trace_id == root.context.trace_id
    assert root.attributes is not None and root.attributes["loom.run_id"] == "r1"
    assert "loom.parent_run_id" not in root.attributes


def test_record_span_explicit_timestamps_and_parent_context(span_exporter: InMemorySpanExporter) -> None:
    with harness_span("loom.run.prepare", start_time=100_000) as parent:
        parent_ctx = trace.set_span_in_context(parent)
        record_span("loom.run.prepare.toolset", 120_000, 180_000, context=parent_ctx, attributes={"loom.run_id": "r2", "loom.skip": None})
    spans = {s.name: s for s in span_exporter.get_finished_spans()}
    prep = spans["loom.run.prepare"]
    mark = spans["loom.run.prepare.toolset"]
    assert mark.start_time == 120_000
    assert mark.end_time == 180_000
    assert mark.parent is not None and mark.parent.span_id == prep.context.span_id
    assert mark.attributes is not None and "loom.skip" not in mark.attributes


def test_run_trace_context_shared_by_execute_root_span(span_exporter: InMemorySpanExporter) -> None:
    trace_hex = "abcdef0123456789abcdef0123456789"
    with run_trace_context(trace_hex, traceparent="invalid"), harness_span("loom.run.execute", attributes={"loom.run_id": "c-1"}):
        pass
    finished = span_exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].context.trace_id == int(trace_hex, 16)
