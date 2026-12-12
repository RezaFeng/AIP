# -*- coding: utf-8 -*-
"""智能体运行追踪 Span 持久化观察器、留存清理与插件注册入口。"""

import time

from loguru import logger
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.observability import SpanKind, SpanStatus
from app.core.settings import ObservabilitySettings
from app.models.observability import AgentRunSpan
from app.services.observability.otel import OtelRunTraceObserver
from app.services.observability.spec import redact_observability_value
from app.services.runs.hooks import (
    TraceSpanBatchCheckpoint,
    TraceSpanEnd,
    TraceSpanStart,
    flush_trace_observers,
    register_run_trace_observer,
    unregister_run_trace_observer,
)

OBSERVABILITY_DB_OBSERVER_NAME = "observability_db"
OBSERVABILITY_OTEL_OBSERVER_NAME = "observability_otel"

_RESUMABLE_ROOT_KINDS = frozenset({SpanKind.RUN.value, SpanKind.SUBAGENT.value})
_ACTIVE_OTEL_OBSERVER: OtelRunTraceObserver | None = None


def _build_span_row(
    span: TraceSpanStart,
    *,
    status: str = SpanStatus.RUNNING.value,
    ended_at_ms: int | None = None,
    duration_ms: int | None = None,
    failure_code: str | None = None,
) -> AgentRunSpan:
    sanitized_attrs = (
        redact_observability_value(span.attributes)
        if span.attributes is not None
        else None
    )
    return AgentRunSpan(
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
        status=str(status)[:16],
        failure_code=failure_code[:64] if failure_code else None,
        started_at_ms=int(span.started_at_ms),
        ended_at_ms=int(ended_at_ms) if ended_at_ms is not None else None,
        duration_ms=max(0, int(duration_ms)) if duration_ms is not None else None,
        model_id=span.model_id,
        provider_id=span.provider_id,
        model_name=span.model_name[:128] if span.model_name else None,
        tool_call_id=span.tool_call_id[:36] if span.tool_call_id else None,
        call_kind=span.call_kind[:16] if span.call_kind else None,
        checkpoint_id=span.checkpoint_id[:128] if span.checkpoint_id else None,
        forkable=bool(span.forkable),
        attributes=sanitized_attrs if isinstance(sanitized_attrs, dict) else None,
    )


class DbRunTraceObserver:
    """Fail-open 数据库 Span 观察器，将运行追踪 Span 持久化到 yp_agent_run_span。"""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def on_span_start(self, span: TraceSpanStart) -> None:
        try:
            rec_id = span.id[:36]
            async with self._sessions.begin() as db:
                if span.span_kind in _RESUMABLE_ROOT_KINDS:
                    existing = await db.get(AgentRunSpan, rec_id)
                    if existing is not None:
                        existing.status = SpanStatus.RUNNING.value
                        existing.ended_at_ms = None
                        existing.duration_ms = None
                        existing.failure_code = None
                        if span.attributes:
                            merged = dict(existing.attributes or {})
                            sanitized = redact_observability_value(span.attributes)
                            if isinstance(sanitized, dict):
                                merged.update(sanitized)
                            existing.attributes = merged
                        return
                db.add(_build_span_row(span))
        except Exception as exc:
            logger.warning(
                "持久化追踪 Span 开始失败（已降级放行）run_id={} span_id={} err={}",
                span.run_id,
                span.span_id,
                type(exc).__name__,
            )

    async def on_span_end(self, span: TraceSpanEnd) -> None:
        try:
            async with self._sessions.begin() as db:
                row = await db.get(AgentRunSpan, span.id)
                if row is None:
                    return
                if span.status is not None:
                    row.status = str(span.status)[:16]
                if span.ended_at_ms is not None:
                    row.ended_at_ms = int(span.ended_at_ms)
                if row.ended_at_ms is not None:
                    row.duration_ms = max(0, int(row.ended_at_ms) - int(row.started_at_ms))
                elif span.duration_ms is not None:
                    row.duration_ms = max(0, int(span.duration_ms))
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

    async def on_instant_span(
        self,
        span: TraceSpanStart,
        *,
        status: str,
        failure_code: str | None = None,
    ) -> None:
        try:
            async with self._sessions.begin() as db:
                db.add(
                    _build_span_row(
                        span,
                        status=status,
                        ended_at_ms=span.started_at_ms,
                        duration_ms=0,
                        failure_code=failure_code,
                    )
                )
        except Exception as exc:
            logger.warning(
                "持久化瞬时追踪 Span 失败（已降级放行）run_id={} span_id={} err={}",
                span.run_id,
                span.span_id,
                type(exc).__name__,
            )

    async def on_spans_checkpointed(self, batch: TraceSpanBatchCheckpoint) -> None:
        if not batch.span_record_ids:
            return
        try:
            cp_id = batch.checkpoint_id[:128]
            async with self._sessions.begin() as db:
                if batch.forkable_ids:
                    await db.execute(
                        update(AgentRunSpan)
                        .where(
                            AgentRunSpan.run_id == batch.run_id,
                            AgentRunSpan.id.in_(tuple(batch.forkable_ids)),
                        )
                        .values(checkpoint_id=cp_id, forkable=True)
                        .execution_options(synchronize_session=False)
                    )
                if batch.non_forkable_ids:
                    await db.execute(
                        update(AgentRunSpan)
                        .where(
                            AgentRunSpan.run_id == batch.run_id,
                            AgentRunSpan.id.in_(tuple(batch.non_forkable_ids)),
                        )
                        .values(checkpoint_id=cp_id, forkable=False)
                        .execution_options(synchronize_session=False)
                    )
                untouched = [
                    sid
                    for sid in batch.span_record_ids
                    if sid not in batch.forkable_ids and sid not in batch.non_forkable_ids
                ]
                if untouched:
                    await db.execute(
                        update(AgentRunSpan)
                        .where(
                            AgentRunSpan.run_id == batch.run_id,
                            AgentRunSpan.id.in_(tuple(untouched)),
                        )
                        .values(checkpoint_id=cp_id)
                        .execution_options(synchronize_session=False)
                    )
        except Exception as exc:
            logger.warning(
                "批量回填追踪 Span 检查点失败（已降级放行）run_id={} count={} err={}",
                batch.run_id,
                len(batch.span_record_ids),
                type(exc).__name__,
            )

    async def flush(self) -> None:
        return None


async def prune_observability_spans(
    sessions: async_sessionmaker[AsyncSession],
    *,
    retention_days: int = 90,
    batch_size: int = 5000,
) -> int:
    """按留存天数分批清理超期的智能体运行追踪 Span 记录，避免长事务锁表。"""
    days = max(1, int(retention_days))
    size = max(100, int(batch_size))
    cutoff_ms = int((time.time() - days * 86400) * 1000)
    total_deleted = 0
    while True:
        async with sessions.begin() as db:
            ids = list(
                (
                    await db.scalars(
                        select(AgentRunSpan.id)
                        .where(AgentRunSpan.started_at_ms < cutoff_ms)
                        .limit(size)
                    )
                ).all()
            )
            if not ids:
                break
            result = await db.execute(delete(AgentRunSpan).where(AgentRunSpan.id.in_(ids)))
            deleted = int(result.rowcount or 0)
            total_deleted += deleted
            if len(ids) < size:
                break
    return total_deleted


def register_observability_plugins(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: ObservabilitySettings | None = None,
) -> None:
    """向 runs/hooks 注册可观测性追踪观察器插件（数据库落库 + 可选 OTLP 导出）。"""
    global _ACTIVE_OTEL_OBSERVER
    active = settings or ObservabilitySettings()
    if active.enabled:
        register_run_trace_observer(
            OBSERVABILITY_DB_OBSERVER_NAME,
            DbRunTraceObserver(sessions),
        )
    else:
        unregister_run_trace_observer(OBSERVABILITY_DB_OBSERVER_NAME)

    if _ACTIVE_OTEL_OBSERVER is not None:
        _ACTIVE_OTEL_OBSERVER.shutdown_sync()
        _ACTIVE_OTEL_OBSERVER = None

    if active.enabled and (active.otlp_endpoint or "").strip():
        otel_observer = OtelRunTraceObserver(active)
        _ACTIVE_OTEL_OBSERVER = otel_observer
        register_run_trace_observer(OBSERVABILITY_OTEL_OBSERVER_NAME, otel_observer)
    else:
        unregister_run_trace_observer(OBSERVABILITY_OTEL_OBSERVER_NAME)


async def shutdown_observability_plugins() -> None:
    """应用关闭时刷新所有追踪观察器并优雅停止 OTLP 后台批量导出线程。"""
    global _ACTIVE_OTEL_OBSERVER
    await flush_trace_observers()
    if _ACTIVE_OTEL_OBSERVER is not None:
        observer = _ACTIVE_OTEL_OBSERVER
        _ACTIVE_OTEL_OBSERVER = None
        await observer.shutdown()
