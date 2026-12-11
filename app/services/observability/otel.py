# -*- coding: utf-8 -*-
"""可选 OpenTelemetry OTLP/HTTP Span 导出器（未安装依赖或未配置端点时自动降级为 Noop）。"""

from typing import Any

from loguru import logger

from app.core.enums.observability import SpanStatus
from app.core.settings import ObservabilitySettings
from app.services.observability.spec import build_otel_span_attributes
from app.services.runs.hooks import TraceSpanEnd, TraceSpanStart


def _parse_otlp_headers(raw: str) -> dict[str, str]:
    headers: dict[str, str] = {}
    for part in (raw or "").split(","):
        piece = part.strip()
        if not piece or "=" not in piece:
            continue
        key, value = piece.split("=", 1)
        k = key.strip()
        v = value.strip()
        if k:
            headers[k] = v
    return headers


class OtelRunTraceObserver:
    """Fail-open OTLP/HTTP 追踪观察器，将运行 Span 映射为标准 OTel Span 批量上报。"""

    def __init__(self, settings: ObservabilitySettings) -> None:
        self._settings = settings
        self._enabled = False
        self._provider: Any = None
        self._tracer: Any = None
        self._status_cls: Any = None
        self._status_code_cls: Any = None
        self._active_spans: dict[str, tuple[TraceSpanStart, Any]] = {}

        endpoint = (settings.otlp_endpoint or "").strip()
        if not settings.enabled or not endpoint:
            return
        try:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            from opentelemetry.sdk.resources import Resource
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import BatchSpanProcessor
            from opentelemetry.trace import Status, StatusCode
        except ImportError:
            logger.info("未安装 opentelemetry 可选依赖，OTLP 导出器自动降级为 Noop")
            return

        try:
            resource = Resource.create({"service.name": settings.otlp_service_name or "y-point"})
            provider = TracerProvider(resource=resource)
            exporter = OTLPSpanExporter(
                endpoint=endpoint,
                headers=_parse_otlp_headers(settings.otlp_headers),
                timeout=settings.otlp_timeout_seconds,
            )
            provider.add_span_processor(BatchSpanProcessor(exporter))
            self._provider = provider
            self._tracer = provider.get_tracer("y-point.observability")
            self._status_cls = Status
            self._status_code_cls = StatusCode
            self._enabled = True
        except Exception as exc:
            logger.warning("初始化 OTLP 导出器失败，已自动降级为 Noop: {}", type(exc).__name__)
            self._enabled = False

    @property
    def is_enabled(self) -> bool:
        return self._enabled

    async def on_span_start(self, span: TraceSpanStart) -> None:
        if not self._enabled or self._tracer is None:
            return
        try:
            otel_span = self._tracer.start_span(
                name=span.name,
                start_time=span.started_at_ms * 1_000_000,
            )
            self._active_spans[span.id] = (span, otel_span)
        except Exception as exc:
            logger.warning("OTLP on_span_start 异常（已忽略）span_id={} err={}", span.span_id, type(exc).__name__)

    async def on_span_end(self, span: TraceSpanEnd) -> None:
        if not self._enabled:
            return
        entry = self._active_spans.pop(span.id, None)
        if entry is None:
            return
        started, otel_span = entry
        try:
            merged_attrs = dict(started.attributes or {})
            if span.attributes:
                merged_attrs.update(span.attributes)
            payload = {
                "span_kind": started.span_kind,
                "name": started.name,
                "run_id": started.run_id,
                "parent_run_id": started.parent_run_id,
                "session_id": started.session_id,
                "owner_id": started.owner_id,
                "agent_id": started.agent_id,
                "automation_id": started.automation_id,
                "step_index": started.step_index,
                "tool_call_id": started.tool_call_id,
                "call_kind": started.call_kind,
                "checkpoint_id": span.checkpoint_id if span.checkpoint_id is not None else started.checkpoint_id,
                "forkable": span.forkable if span.forkable is not None else started.forkable,
                "failure_code": span.failure_code,
                "ttft_ms": span.ttft_ms,
                "model_id": span.model_id if span.model_id is not None else started.model_id,
                "provider_id": span.provider_id if span.provider_id is not None else started.provider_id,
                "model_name": span.model_name if span.model_name is not None else started.model_name,
                "input_tokens": span.input_tokens,
                "output_tokens": span.output_tokens,
                "cached_input_tokens": span.cached_input_tokens,
                "reasoning_tokens": span.reasoning_tokens,
                "total_tokens": span.total_tokens,
                "attributes": merged_attrs,
            }
            otel_attrs = build_otel_span_attributes(
                payload,
                capture_content=self._settings.otlp_capture_content,
            )
            for key, val in otel_attrs.items():
                otel_span.set_attribute(key, val)
            if self._status_cls is not None and self._status_code_cls is not None:
                if span.status == SpanStatus.ERROR.value:
                    otel_span.set_status(self._status_cls(self._status_code_cls.ERROR, span.failure_code or "error"))
                elif span.status == SpanStatus.OK.value:
                    otel_span.set_status(self._status_cls(self._status_code_cls.OK))
            if span.ended_at_ms is not None:
                otel_span.end(end_time=span.ended_at_ms * 1_000_000)
            else:
                otel_span.end()
        except Exception as exc:
            logger.warning("OTLP on_span_end 异常（已忽略）span_record_id={} err={}", span.id, type(exc).__name__)

    async def flush(self) -> None:
        if not self._enabled or self._provider is None:
            return
        try:
            self._provider.force_flush()
        except Exception as exc:
            logger.warning("OTLP flush 异常（已忽略）err={}", type(exc).__name__)
