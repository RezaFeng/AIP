"""原生 Pydantic AI OpenTelemetry 遥测配置与跨 Worker W3C TraceContext 传递。"""

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from loguru import logger
from opentelemetry import context as otel_context, trace
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic_ai import Agent
from pydantic_ai.capabilities import Instrumentation
from pydantic_ai.models.instrumented import InstrumentationSettings

from app.core.settings import TelemetrySettings

SPAN_METADATA_KEYS: tuple[str, ...] = ("run_id", "session_id", "owner_id", "agent_id", "parent_run_id", "automation_id")
HARNESS_TRACER = "loom.harness"
_active_tracer_provider: Any = None
_trace_context = TraceContextTextMapPropagator()
_root_trace_id = ContextVar[int]("loom_root_trace_id", default=0)


class RunIdGenerator(RandomIdGenerator):
    """根 Span 沿用入队时分配的 Trace ID，Span ID 由 SDK 生成。"""

    def generate_trace_id(self) -> int:
        return _root_trace_id.get() or super().generate_trace_id()


def _instrumentation(include_content: bool) -> InstrumentationSettings:
    return InstrumentationSettings(
        tracer_provider=_active_tracer_provider,
        include_content=include_content,
        include_binary_content=False,
        include_model_request_parameters=False,
        include_message_history=False,
        version=5,
        use_aggregated_usage_attribute_names=True,
        span_metadata_keys=SPAN_METADATA_KEYS,
    )


def diagnostic_instrumentation(settings: TelemetrySettings, run_id: str) -> Instrumentation | None:
    if _active_tracer_provider and run_id in {item.strip() for item in settings.content_run_ids.split(",") if item.strip()}:
        return Instrumentation(_instrumentation(True))
    return None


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
    service_name = (settings.service_name or "").strip() or "loom"
    provider = TracerProvider(
        resource=Resource.create({"service.name": service_name, "openinference.project.name": service_name}), id_generator=RunIdGenerator()
    )
    export_timeout_ms = max(1000, min(int(settings.timeout_seconds * 1000), 5000))
    provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(endpoint=endpoint, headers=parse_otlp_headers(settings.otlp_headers) or None, timeout=min(settings.timeout_seconds, 5)),
            max_queue_size=1024,
            max_export_batch_size=128,
            schedule_delay_millis=5000,
            export_timeout_millis=export_timeout_ms,
        )
    )
    _active_tracer_provider = provider
    Agent.instrument_all(_instrumentation(False))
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


def current_traceparent() -> str | None:
    carrier: dict[str, str] = {}
    _trace_context.inject(carrier)
    return carrier.get("traceparent")


@contextmanager
def run_trace_context(trace_id: str | None, traceparent: str | None = None) -> Generator[None, None, None]:
    try:
        trace_int = int(trace_id, 16) if trace_id and len(trace_id) == 32 else 0
    except ValueError:
        trace_int = 0
    parent = _trace_context.extract({"traceparent": traceparent or ""}, context=otel_context.Context())
    if trace.get_current_span(parent).get_span_context().trace_id != trace_int:
        parent = otel_context.Context()
    # Worker 并发执行时，只在当前异步任务内绑定恢复出的上下文。
    token = otel_context.attach(parent)
    root_token = _root_trace_id.set(trace_int if trace_int > 0 else 0)
    try:
        yield
    finally:
        _root_trace_id.reset(root_token)
        otel_context.detach(token)


def harness_tracer() -> trace.Tracer:
    return _active_tracer_provider.get_tracer(HARNESS_TRACER) if _active_tracer_provider is not None else trace.NoOpTracer()


def _clean_attrs(attributes: Mapping[str, Any] | None) -> dict[str, Any]:
    return {"openinference.span.kind": "CHAIN", **{k: v for k, v in (attributes or {}).items() if v is not None}}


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
