# -*- coding: utf-8 -*-
"""可选 OpenTelemetry OTLP/HTTP Span 导出器（未安装依赖或未配置端点时自动降级为 Noop）。"""

import asyncio
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any

from loguru import logger

from app.core.enums.observability import SpanStatus
from app.core.settings import ObservabilitySettings
from app.services.observability.spec import build_otel_span_attributes
from app.services.runs.hooks import TraceSpanBatchCheckpoint, TraceSpanEnd, TraceSpanStart

_MAX_ACTIVE_STARTS = 4096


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


def _parse_hex_id(value: str | None, *, max_bits: int = 128) -> int:
    if not value:
        return 0
    try:
        parsed = int(value, 16)
        return parsed if 0 < parsed < (1 << max_bits) else 0
    except ValueError:
        return 0


class OtelRunTraceObserver:
    """Fail-open OTLP/HTTP 追踪观察器，基于显式 W3C SpanContext 构造 ReadableSpan 并批量导出。"""

    def __init__(self, settings: ObservabilitySettings) -> None:
        self._settings = settings
        self._processor: Any = None
        self._resource: Any = None
        self._scope: Any = None
        self._readable_span_cls: Any = None
        self._span_context_cls: Any = None
        self._trace_flags_cls: Any = None
        self._span_kind_internal: Any = None
        self._status_cls: Any = None
        self._status_code_cls: Any = None
        self._active_starts: OrderedDict[str, TraceSpanStart] = OrderedDict()

        endpoint = (settings.otlp_endpoint or "").strip()
        if not settings.enabled or not endpoint:
            return
        try:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            from opentelemetry.sdk.resources import Resource
            from opentelemetry.sdk.trace import ReadableSpan
            from opentelemetry.sdk.trace.export import BatchSpanProcessor
            from opentelemetry.sdk.util.instrumentation import InstrumentationScope
            from opentelemetry.trace import SpanContext, SpanKind as OtelSpanKind, Status, StatusCode, TraceFlags
        except ImportError:
            logger.info("未安装 opentelemetry 可选依赖，OTLP 导出器自动降级为 Noop")
            return

        try:
            resource = Resource.create({"service.name": settings.otlp_service_name or "y-point"})
            exporter = OTLPSpanExporter(
                endpoint=endpoint,
                headers=_parse_otlp_headers(settings.otlp_headers),
                timeout=settings.otlp_timeout_seconds,
            )
            self._processor = BatchSpanProcessor(exporter)
            self._resource = resource
            self._scope = InstrumentationScope("y-point.observability")
            self._readable_span_cls = ReadableSpan
            self._span_context_cls = SpanContext
            self._trace_flags_cls = TraceFlags
            self._span_kind_internal = OtelSpanKind.INTERNAL
            self._status_cls = Status
            self._status_code_cls = StatusCode
        except Exception as exc:
            logger.warning("初始化 OTLP 导出器失败，已自动降级为 Noop: {}", type(exc).__name__)
            self._processor = None

    @property
    def is_enabled(self) -> bool:
        return self._processor is not None

    def _export_readable_span(
        self,
        *,
        name: str,
        trace_id: str | None,
        span_id: str | None,
        parent_span_id: str | None,
        start_ms: int,
        end_ms: int,
        status: str | None,
        failure_code: str | None,
        payload: Mapping[str, Any],
    ) -> None:
        if self._processor is None or self._readable_span_cls is None or self._span_context_cls is None:
            return
        trace_id_int = _parse_hex_id(trace_id, max_bits=128)
        span_id_int = _parse_hex_id(span_id, max_bits=64)
        if trace_id_int <= 0 or span_id_int <= 0:
            return
        sampled = self._trace_flags_cls(self._trace_flags_cls.SAMPLED)
        span_ctx = self._span_context_cls(
            trace_id=trace_id_int,
            span_id=span_id_int,
            is_remote=False,
            trace_flags=sampled,
        )
        parent_id_int = _parse_hex_id(parent_span_id, max_bits=64)
        parent_ctx = (
            self._span_context_cls(
                trace_id=trace_id_int,
                span_id=parent_id_int,
                is_remote=True,
                trace_flags=sampled,
            )
            if parent_id_int > 0
            else None
        )
        otel_attrs = build_otel_span_attributes(payload)
        if status == SpanStatus.ERROR.value:
            otel_status = self._status_cls(self._status_code_cls.ERROR, failure_code or "error")
        elif status == SpanStatus.OK.value:
            otel_status = self._status_cls(self._status_code_cls.OK)
        else:
            otel_status = self._status_cls(self._status_code_cls.UNSET)
        readable = self._readable_span_cls(
            name=name,
            context=span_ctx,
            parent=parent_ctx,
            resource=self._resource,
            attributes=otel_attrs,
            kind=self._span_kind_internal,
            instrumentation_scope=self._scope,
            status=otel_status,
            start_time=int(start_ms) * 1_000_000,
            end_time=max(int(start_ms), int(end_ms)) * 1_000_000,
        )
        self._processor.on_end(readable)

    async def on_span_start(self, span: TraceSpanStart) -> None:
        if self._processor is None:
            return
        self._active_starts[span.id] = span
        self._active_starts.move_to_end(span.id)
        while len(self._active_starts) > _MAX_ACTIVE_STARTS:
            self._active_starts.popitem(last=False)

    async def on_span_end(self, span: TraceSpanEnd) -> None:
        if self._processor is None:
            return
        started = self._active_starts.pop(span.id, None)
        try:
            trace_id = (started.trace_id or span.trace_id) if started is not None else span.trace_id
            span_id = (started.span_id or span.span_id) if started is not None else span.span_id
            if not trace_id or not span_id:
                return
            parent_span_id = (started.parent_span_id or span.parent_span_id) if started is not None else span.parent_span_id
            span_kind = started.span_kind if started is not None else (span.span_kind or "")
            name = started.name if started is not None else (span.name or span_kind or "span")
            start_ms = started.started_at_ms if started is not None else (span.started_at_ms or span.ended_at_ms or 0)
            end_ms = span.ended_at_ms if span.ended_at_ms is not None else start_ms
            merged_attrs = dict(started.attributes or {}) if started is not None else {}
            if span.attributes:
                merged_attrs.update(span.attributes)
            payload = {
                "trace_id": trace_id,
                "span_kind": span_kind,
                "name": name,
                "run_id": started.run_id if started is not None else span.run_id,
                "parent_run_id": started.parent_run_id if started is not None else span.parent_run_id,
                "session_id": started.session_id if started is not None else span.session_id,
                "owner_id": started.owner_id if started is not None else span.owner_id,
                "agent_id": started.agent_id if started is not None else span.agent_id,
                "automation_id": started.automation_id if started is not None else span.automation_id,
                "step_index": started.step_index if started is not None else None,
                "tool_call_id": started.tool_call_id if started is not None else None,
                "call_kind": started.call_kind if started is not None else None,
                "checkpoint_id": span.checkpoint_id if span.checkpoint_id is not None else (started.checkpoint_id if started is not None else None),
                "forkable": span.forkable if span.forkable is not None else (started.forkable if started is not None else False),
                "failure_code": span.failure_code,
                "ttft_ms": span.ttft_ms,
                "model_id": span.model_id if span.model_id is not None else (started.model_id if started is not None else None),
                "provider_id": span.provider_id if span.provider_id is not None else (started.provider_id if started is not None else None),
                "model_name": span.model_name if span.model_name is not None else (started.model_name if started is not None else None),
                "input_tokens": span.input_tokens,
                "output_tokens": span.output_tokens,
                "cached_input_tokens": span.cached_input_tokens,
                "reasoning_tokens": span.reasoning_tokens,
                "total_tokens": span.total_tokens,
                "attributes": merged_attrs,
            }
            self._export_readable_span(
                name=name,
                trace_id=trace_id,
                span_id=span_id,
                parent_span_id=parent_span_id,
                start_ms=start_ms,
                end_ms=end_ms,
                status=span.status,
                failure_code=span.failure_code,
                payload=payload,
            )
        except Exception as exc:
            logger.warning("OTLP on_span_end 异常（已忽略）span_record_id={} err={}", span.id, type(exc).__name__)

    async def on_instant_span(
        self,
        span: TraceSpanStart,
        *,
        status: str,
        failure_code: str | None = None,
    ) -> None:
        if self._processor is None:
            return
        try:
            payload = {
                "trace_id": span.trace_id,
                "span_kind": span.span_kind,
                "name": span.name,
                "run_id": span.run_id,
                "parent_run_id": span.parent_run_id,
                "session_id": span.session_id,
                "owner_id": span.owner_id,
                "agent_id": span.agent_id,
                "automation_id": span.automation_id,
                "step_index": span.step_index,
                "tool_call_id": span.tool_call_id,
                "call_kind": span.call_kind,
                "checkpoint_id": span.checkpoint_id,
                "forkable": span.forkable,
                "failure_code": failure_code,
                "attributes": dict(span.attributes or {}),
            }
            self._export_readable_span(
                name=span.name,
                trace_id=span.trace_id,
                span_id=span.span_id,
                parent_span_id=span.parent_span_id,
                start_ms=span.started_at_ms,
                end_ms=span.started_at_ms,
                status=status,
                failure_code=failure_code,
                payload=payload,
            )
        except Exception as exc:
            logger.warning("OTLP on_instant_span 异常（已忽略）span_id={} err={}", span.span_id, type(exc).__name__)

    async def on_spans_checkpointed(self, batch: TraceSpanBatchCheckpoint) -> None:
        del batch
        return None

    async def flush(self) -> None:
        if self._processor is None:
            return
        try:
            await asyncio.to_thread(self._processor.force_flush)
        except Exception as exc:
            logger.warning("OTLP flush 异常（已忽略）err={}", type(exc).__name__)

    async def shutdown(self) -> None:
        if self._processor is None:
            return
        processor = self._processor
        self._processor = None
        self._active_starts.clear()
        try:
            await asyncio.to_thread(processor.shutdown)
        except Exception as exc:
            logger.warning("OTLP shutdown 异常（已忽略）err={}", type(exc).__name__)

    def shutdown_sync(self) -> None:
        if self._processor is None:
            return
        processor = self._processor
        self._processor = None
        self._active_starts.clear()
        try:
            processor.shutdown()
        except Exception as exc:
            logger.warning("OTLP shutdown_sync 异常（已忽略）err={}", type(exc).__name__)
