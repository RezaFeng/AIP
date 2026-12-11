# -*- coding: utf-8 -*-
"""智能体运行追踪 Span 持久化观察器、留存清理与插件注册入口。"""

import time

from loguru import logger
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.observability import SpanStatus
from app.core.settings import ObservabilitySettings
from app.models.observability import AgentRunSpan
from app.services.observability.otel import OtelRunTraceObserver
from app.services.observability.spec import redact_observability_value
from app.services.runs.hooks import (
    TraceSpanEnd,
    TraceSpanStart,
    register_run_trace_observer,
    unregister_run_trace_observer,
)

OBSERVABILITY_DB_OBSERVER_NAME = "observability_db"
OBSERVABILITY_OTEL_OBSERVER_NAME = "observability_otel"


class DbRunTraceObserver:
    """Fail-open 数据库 Span 观察器，将运行追踪 Span 持久化到 yp_agent_run_span。"""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], *, enabled: bool = True) -> None:
        self._sessions = sessions
        self.enabled = enabled

    async def on_span_start(self, span: TraceSpanStart) -> None:
        if not self.enabled:
            return
        try:
            sanitized_attrs = (
                redact_observability_value(span.attributes)
                if span.attributes is not None
                else None
            )
            async with self._sessions.begin() as db:
                existing = await db.get(AgentRunSpan, span.id)
                if existing is not None:
                    return
                db.add(
                    AgentRunSpan(
                        id=span.id[:36],
                        trace_id=span.trace_id[:32],
                        span_id=span.span_id[:16],
                        parent_span_id=span.parent_span_id[:16] if span.parent_span_id else None,
                        run_id=span.run_id[:36],
                        parent_run_id=span.parent_run_id[:36] if span.parent_run_id else None,
                        session_id=span.session_id[:36] if span.session_id else None,
                        owner_id=int(span.owner_id),
                        agent_id=span.agent_id,
                        automation_id=span.automation_id[:36] if span.automation_id else None,
                        span_kind=str(span.span_kind)[:24],
                        name=span.name[:128],
                        step_index=span.step_index,
                        status=SpanStatus.RUNNING.value,
                        started_at_ms=int(span.started_at_ms),
                        model_id=span.model_id,
                        provider_id=span.provider_id,
                        model_name=span.model_name[:128] if span.model_name else None,
                        tool_call_id=span.tool_call_id[:36] if span.tool_call_id else None,
                        call_kind=span.call_kind[:16] if span.call_kind else None,
                        checkpoint_id=span.checkpoint_id[:128] if span.checkpoint_id else None,
                        forkable=bool(span.forkable),
                        start_event_seq=span.start_event_seq,
                        attributes=sanitized_attrs if isinstance(sanitized_attrs, dict) else None,
                    )
                )
        except Exception as exc:
            logger.warning(
                "持久化追踪 Span 开始失败（已降级放行）run_id={} span_id={} err={}",
                span.run_id,
                span.span_id,
                type(exc).__name__,
            )

    async def on_span_end(self, span: TraceSpanEnd) -> None:
        if not self.enabled:
            return
        try:
            async with self._sessions.begin() as db:
                row = await db.get(AgentRunSpan, span.id)
                if row is None:
                    return
                if span.status is not None:
                    row.status = str(span.status)[:16]
                if span.ended_at_ms is not None:
                    row.ended_at_ms = int(span.ended_at_ms)
                if span.duration_ms is not None:
                    row.duration_ms = max(0, int(span.duration_ms))
                elif row.ended_at_ms is not None and row.duration_ms is None:
                    row.duration_ms = max(0, int(row.ended_at_ms) - int(row.started_at_ms))
                if span.failure_code is not None:
                    row.failure_code = span.failure_code[:64]
                if span.ttft_ms is not None:
                    row.ttft_ms = int(span.ttft_ms)
                if span.model_id is not None:
                    row.model_id = span.model_id
                if span.provider_id is not None:
                    row.provider_id = span.provider_id
                if span.model_name is not None:
                    row.model_name = span.model_name[:128]
                if span.input_tokens is not None:
                    row.input_tokens = int(span.input_tokens)
                if span.output_tokens is not None:
                    row.output_tokens = int(span.output_tokens)
                if span.cached_input_tokens is not None:
                    row.cached_input_tokens = int(span.cached_input_tokens)
                if span.reasoning_tokens is not None:
                    row.reasoning_tokens = int(span.reasoning_tokens)
                if span.total_tokens is not None:
                    row.total_tokens = int(span.total_tokens)
                if span.checkpoint_id is not None:
                    row.checkpoint_id = span.checkpoint_id[:128]
                if span.forkable is not None:
                    row.forkable = bool(span.forkable)
                if span.end_event_seq is not None:
                    row.end_event_seq = int(span.end_event_seq)
                if span.attributes:
                    merged = dict(row.attributes or {})
                    sanitized = redact_observability_value(span.attributes)
                    if isinstance(sanitized, dict):
                        merged.update(sanitized)
                    row.attributes = merged
        except Exception as exc:
            logger.warning(
                "持久化追踪 Span 结束失败（已降级放行）run_id={} span_record_id={} err={}",
                span.run_id,
                span.id,
                type(exc).__name__,
            )

    async def flush(self) -> None:
        return None


async def prune_observability_spans(
    sessions: async_sessionmaker[AsyncSession],
    *,
    retention_days: int = 90,
) -> int:
    """按留存天数批量清理超期的智能体运行追踪 Span 记录。"""
    days = max(1, int(retention_days))
    cutoff_ms = int((time.time() - days * 86400) * 1000)
    async with sessions.begin() as db:
        result = await db.execute(
            delete(AgentRunSpan).where(AgentRunSpan.started_at_ms < cutoff_ms)
        )
        return int(result.rowcount or 0)


def register_observability_plugins(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: ObservabilitySettings | None = None,
) -> None:
    """向 runs/hooks 注册可观测性追踪观察器插件（数据库落库 + 可选 OTLP 导出）。"""
    active = settings or ObservabilitySettings()
    if active.enabled:
        register_run_trace_observer(
            OBSERVABILITY_DB_OBSERVER_NAME,
            DbRunTraceObserver(sessions, enabled=True),
        )
    else:
        unregister_run_trace_observer(OBSERVABILITY_DB_OBSERVER_NAME)

    if active.enabled and (active.otlp_endpoint or "").strip():
        register_run_trace_observer(
            OBSERVABILITY_OTEL_OBSERVER_NAME,
            OtelRunTraceObserver(active),
        )
    else:
        unregister_run_trace_observer(OBSERVABILITY_OTEL_OBSERVER_NAME)
