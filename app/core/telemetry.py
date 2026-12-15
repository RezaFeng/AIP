# -*- coding: utf-8 -*-
"""原生 Pydantic AI OpenTelemetry 遥测配置与跨 Worker W3C TraceContext 传递。"""

from collections.abc import Generator
from contextlib import contextmanager
import hashlib
from typing import Any

from loguru import logger
from opentelemetry import context as otel_context
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, set_span_in_context
from pydantic_ai import Agent
from pydantic_ai.models.instrumented import InstrumentationSettings

from app.core.settings import TelemetrySettings

SPAN_METADATA_KEYS: tuple[str, ...] = (
    "run_id",
    "session_id",
    "owner_id",
    "agent_id",
    "parent_run_id",
    "automation_id",
)

_active_tracer_provider: Any = None


def parse_otlp_headers(raw: str) -> dict[str, str]:
    """解析逗号分隔的 `key=value` OTLP 请求头字符串。"""
    headers: dict[str, str] = {}
    for entry in (raw or "").split(","):
        item = entry.strip()
        if not item or "=" not in item:
            continue
        key, value = item.split("=", 1)
        clean_key = key.strip()
        if clean_key:
            headers[clean_key] = value.strip()
    return headers


def configure_telemetry(settings: TelemetrySettings) -> bool:
    """按配置初始化 Pydantic AI 原生 OTLP/HTTP 遥测；端点留空时零开销关闭。"""
    global _active_tracer_provider
    shutdown_telemetry()

    endpoint = (settings.otlp_endpoint or "").strip()
    if not endpoint:
        Agent.instrument_all(False)
        return False

    try:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        logger.warning("已配置 OTEL_EXPORTER_OTLP_ENDPOINT 但未安装 observability 依赖组，跳过遥测初始化")
        Agent.instrument_all(False)
        return False

    service_name = (settings.service_name or "").strip() or "y-point"
    headers = parse_otlp_headers(settings.otlp_headers) or None
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    exporter = OTLPSpanExporter(
        endpoint=endpoint,
        headers=headers,
        timeout=settings.timeout_seconds,
    )
    provider.add_span_processor(BatchSpanProcessor(exporter))
    _active_tracer_provider = provider
    Agent.instrument_all(
        InstrumentationSettings(
            tracer_provider=provider,
            include_content=True,
            include_binary_content=False,
            version=5,
            use_aggregated_usage_attribute_names=True,
            span_metadata_keys=SPAN_METADATA_KEYS,
        )
    )
    logger.info("已启用原生 Pydantic AI OTLP 遥测 service={} endpoint={}", service_name, endpoint)
    return True


def shutdown_telemetry() -> None:
    """排空并关闭当前活跃的 TracerProvider，恢复零开销无采集状态。"""
    global _active_tracer_provider
    provider = _active_tracer_provider
    _active_tracer_provider = None
    if provider is not None:
        try:
            provider.force_flush()
            provider.shutdown()
        except Exception as exc:
            logger.warning("关闭 OTLP TracerProvider 异常（已忽略）err={}", type(exc).__name__)
    Agent.instrument_all(False)


@contextmanager
def run_trace_context(trace_id: str | None, parent_run_id: str | None = None) -> Generator[None, None, None]:
    """为当前运行附加远程 W3C SpanContext，使主运行与跨 Worker 委派子代理共享同一 Trace 树。"""
    raw = (trace_id or "").strip()
    if len(raw) != 32:
        yield
        return
    try:
        trace_int = int(raw, 16)
    except ValueError:
        yield
        return
    if trace_int <= 0:
        yield
        return

    seed = f"yp-parent:{parent_run_id}" if parent_run_id else f"yp-trace:{raw}"
    span_int = int.from_bytes(hashlib.sha256(seed.encode("utf-8")).digest()[:8], "big") or 1
    span_ctx = SpanContext(
        trace_id=trace_int,
        span_id=span_int,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    token = otel_context.attach(set_span_in_context(NonRecordingSpan(span_ctx)))
    try:
        yield
    finally:
        otel_context.detach(token)
