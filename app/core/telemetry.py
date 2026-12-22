"""原生 Pydantic AI OpenTelemetry 遥测配置与跨 Worker W3C TraceContext 传递。"""

from collections.abc import Generator, Mapping
from contextlib import contextmanager
import hashlib
from typing import Any

from loguru import logger
from opentelemetry import context as otel_context, trace
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, set_span_in_context
from pydantic_ai import Agent
from pydantic_ai.models.instrumented import InstrumentationSettings

from app.core.settings import TelemetrySettings

SPAN_METADATA_KEYS: tuple[str, ...] = ("run_id", "session_id", "owner_id", "agent_id", "parent_run_id", "automation_id")
HARNESS_TRACER = "y-point.harness"
_active_tracer_provider: Any = None


def parse_otlp_headers(raw: str) -> dict[str, str]:
    headers: dict[str, str] = {}
    for entry in (raw or "").split(","):
        if "=" not in (item := entry.strip()):
            continue
        key, value = item.split("=", 1)
        if clean_key := key.strip():
            headers[clean_key] = value.strip()
    return headers


def configure_telemetry(settings: TelemetrySettings) -> bool:
    global _active_tracer_provider
    shutdown_telemetry()
    if not (endpoint := (settings.otlp_endpoint or "").strip()):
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
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, headers=parse_otlp_headers(settings.otlp_headers) or None, timeout=settings.timeout_seconds))
    )  # noqa: E501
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
    global _active_tracer_provider
    provider, _active_tracer_provider = _active_tracer_provider, None
    if provider is not None:
        try:
            provider.force_flush()
            provider.shutdown()
        except Exception as exc:
            logger.warning("关闭 OTLP TracerProvider 异常（已忽略）err={}", type(exc).__name__)
    Agent.instrument_all(False)


@contextmanager
def run_trace_context(trace_id: str | None, parent_run_id: str | None = None) -> Generator[None, None, None]:
    raw = (trace_id or "").strip()
    try:
        trace_int = int(raw, 16) if len(raw) == 32 else 0
    except ValueError:
        trace_int = 0
    if trace_int <= 0:
        yield
        return
    seed = f"yp-parent:{parent_run_id}" if parent_run_id else f"yp-trace:{raw}"
    span_int = int.from_bytes(hashlib.sha256(seed.encode("utf-8")).digest()[:8], "big") or 1
    ctx = SpanContext(trace_id=trace_int, span_id=span_int, is_remote=True, trace_flags=TraceFlags(TraceFlags.SAMPLED))
    token = otel_context.attach(set_span_in_context(NonRecordingSpan(ctx)))
    try:
        yield
    finally:
        otel_context.detach(token)


def harness_tracer() -> trace.Tracer:
    return _active_tracer_provider.get_tracer(HARNESS_TRACER) if _active_tracer_provider is not None else trace.NoOpTracer()


def _clean_attrs(attributes: Mapping[str, Any] | None) -> dict[str, Any]:
    return {k: v for k, v in attributes.items() if v is not None} if attributes else {}


@contextmanager
def harness_span(
    name: str,
    *,
    start_time: int | None = None,
    attributes: Mapping[str, Any] | None = None,
    record_exception: bool = True,
    set_status_on_exception: bool = True,
) -> Generator[trace.Span, None, None]:
    with harness_tracer().start_as_current_span(
        name,
        start_time=start_time,
        attributes=_clean_attrs(attributes),
        record_exception=record_exception,
        set_status_on_exception=set_status_on_exception,
    ) as span:
        yield span


def record_span(
    name: str,
    start_ns: int,
    end_ns: int,
    *,
    context: otel_context.Context | None = None,
    attributes: Mapping[str, Any] | None = None,
) -> trace.Span:
    span = harness_tracer().start_span(name, context=context, start_time=start_ns, attributes=_clean_attrs(attributes))
    span.end(end_time=end_ns)
    return span
