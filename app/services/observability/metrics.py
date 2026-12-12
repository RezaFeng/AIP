# -*- coding: utf-8 -*-
"""可观测性追踪分页检索与个人/全局匿名化聚合指标服务。"""

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal
from zoneinfo import ZoneInfo

from sqlalchemy import and_, case, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import RunState, RunTriggerSource
from app.models.agent import AgentConfig
from app.models.base import shanghai_datetime, shanghai_now
from app.models.observability import AgentRunSpan
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.schemas.observability import (
    DailyMetricPointOut,
    FailureCountOut,
    ModelMetricRowOut,
    ObservabilityOverviewOut,
    ToolMetricRowOut,
    TraceListPageOut,
    TraceSummaryOut,
)
from app.services.observability.spec import anonymize_global_tool_name, percentile_ms, safe_rate
from app.services.sessions.service import get_visible_session_titles, session_title_matches_clause

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


@dataclass(slots=True)
class _RunSpanAgg:
    start_ms: int | None = None
    duration_ms: int | None = None
    ttft_ms: int | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cached_input_tokens: int = 0
    reasoning_tokens: int = 0
    total_tokens: int = 0
    has_token_spans: bool = False


@dataclass(slots=True)
class _ModelBucket:
    call_count: int = 0
    input_tokens: int = 0
    total_tokens: int = 0
    cached_input_tokens: int = 0
    ttft_sum: float = 0.0
    ttft_count: int = 0
    duration_sum: float = 0.0
    duration_count: int = 0
    error_count: int = 0


@dataclass(slots=True)
class _ToolBucket:
    total_calls: int = 0
    failed_calls: int = 0
    duration_sum: float = 0.0
    duration_count: int = 0


def _ms_to_shanghai_naive(ts_ms: int | None) -> datetime | None:
    if ts_ms is None or ts_ms <= 0:
        return None
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone(_SHANGHAI_TZ)
    return dt.replace(tzinfo=None)


def _run_duration_ms_fallback(create_time: datetime | None, finished_at: datetime | None) -> int | None:
    if finished_at is None or create_time is None:
        return None
    start_dt = shanghai_datetime(create_time)
    end_dt = shanghai_datetime(finished_at)
    if start_dt is None or end_dt is None:
        return None
    delta_ms = int((end_dt - start_dt).total_seconds() * 1000)
    return max(0, delta_ms)


def _avg_ms(values: Sequence[int | float]) -> float | None:
    if not values:
        return None
    return round(sum(float(v) for v in values) / len(values), 2)


def _ratio_avg(total: float, count: int) -> float | None:
    if count <= 0:
        return None
    return round(total / count, 2)


def _day_expr(column, dialect: str):
    if dialect == "postgresql":
        return func.to_char(column, "YYYY-MM-DD")
    return func.substr(column, 1, 10)


def _aggregate_preloaded_spans(spans: Sequence[AgentRunSpan]) -> dict[str, _RunSpanAgg]:
    by_run: dict[str, _RunSpanAgg] = {}
    for span in spans:
        rid = span.run_id
        agg = by_run.get(rid)
        if agg is None:
            agg = _RunSpanAgg()
            by_run[rid] = agg
        if span.span_kind in (SpanKind.RUN.value, SpanKind.SUBAGENT.value):
            if agg.start_ms is None or int(span.started_at_ms) < agg.start_ms:
                agg.start_ms = int(span.started_at_ms)
            if span.duration_ms is not None:
                dur = int(span.duration_ms)
                if agg.duration_ms is None or dur > agg.duration_ms:
                    agg.duration_ms = dur
        elif span.span_kind == SpanKind.MODEL.value:
            if span.ttft_ms is not None:
                ttft = int(span.ttft_ms)
                if agg.ttft_ms is None or ttft < agg.ttft_ms:
                    agg.ttft_ms = ttft
            if any(
                val is not None
                for val in (
                    span.input_tokens,
                    span.output_tokens,
                    span.cached_input_tokens,
                    span.reasoning_tokens,
                    span.total_tokens,
                )
            ):
                agg.has_token_spans = True
                agg.input_tokens += int(span.input_tokens or 0)
                agg.output_tokens += int(span.output_tokens or 0)
                agg.cached_input_tokens += int(span.cached_input_tokens or 0)
                agg.reasoning_tokens += int(span.reasoning_tokens or 0)
                agg.total_tokens += int(
                    span.total_tokens
                    if span.total_tokens is not None
                    else int(span.input_tokens or 0) + int(span.output_tokens or 0)
                )
    return by_run


async def _query_run_span_aggs(
    db: AsyncSession,
    run_ids: Sequence[str],
    actor_id: int,
) -> dict[str, _RunSpanAgg]:
    is_root = AgentRunSpan.span_kind.in_((SpanKind.RUN.value, SpanKind.SUBAGENT.value))
    is_model = AgentRunSpan.span_kind == SpanKind.MODEL.value
    has_tokens = and_(
        is_model,
        or_(
            AgentRunSpan.input_tokens.is_not(None),
            AgentRunSpan.output_tokens.is_not(None),
            AgentRunSpan.cached_input_tokens.is_not(None),
            AgentRunSpan.reasoning_tokens.is_not(None),
            AgentRunSpan.total_tokens.is_not(None),
        ),
    )
    rows = (
        await db.execute(
            select(
                AgentRunSpan.run_id.label("run_id"),
                func.min(case((is_root, AgentRunSpan.started_at_ms))).label("start_ms"),
                func.max(case((is_root, AgentRunSpan.duration_ms))).label("duration_ms"),
                func.min(case((is_model, AgentRunSpan.ttft_ms))).label("ttft_ms"),
                func.sum(case((is_model, func.coalesce(AgentRunSpan.input_tokens, 0)), else_=0)).label("input_tokens"),
                func.sum(case((is_model, func.coalesce(AgentRunSpan.output_tokens, 0)), else_=0)).label("output_tokens"),
                func.sum(case((is_model, func.coalesce(AgentRunSpan.cached_input_tokens, 0)), else_=0)).label("cached_input_tokens"),
                func.sum(case((is_model, func.coalesce(AgentRunSpan.reasoning_tokens, 0)), else_=0)).label("reasoning_tokens"),
                func.sum(
                    case(
                        (
                            is_model,
                            func.coalesce(
                                AgentRunSpan.total_tokens,
                                func.coalesce(AgentRunSpan.input_tokens, 0) + func.coalesce(AgentRunSpan.output_tokens, 0),
                            ),
                        ),
                        else_=0,
                    )
                ).label("total_tokens"),
                func.sum(case((has_tokens, 1), else_=0)).label("token_span_count"),
            )
            .where(
                AgentRunSpan.run_id.in_(run_ids),
                AgentRunSpan.owner_id == actor_id,
            )
            .group_by(AgentRunSpan.run_id)
        )
    ).all()
    by_run: dict[str, _RunSpanAgg] = {}
    for row in rows:
        by_run[str(row.run_id)] = _RunSpanAgg(
            start_ms=int(row.start_ms) if row.start_ms is not None else None,
            duration_ms=int(row.duration_ms) if row.duration_ms is not None else None,
            ttft_ms=int(row.ttft_ms) if row.ttft_ms is not None else None,
            input_tokens=int(row.input_tokens or 0),
            output_tokens=int(row.output_tokens or 0),
            cached_input_tokens=int(row.cached_input_tokens or 0),
            reasoning_tokens=int(row.reasoning_tokens or 0),
            total_tokens=int(row.total_tokens or 0),
            has_token_spans=int(row.token_span_count or 0) > 0,
        )
    return by_run


async def build_trace_summaries(
    db: AsyncSession,
    runs: Sequence[AgentRun],
    *,
    actor_id: int,
    preloaded_spans: Sequence[AgentRunSpan] | None = None,
    preloaded_interrupt_run_ids: set[str] | None = None,
    preloaded_subagent_counts: dict[str, int] | None = None,
    preloaded_model_names: dict[int, str] | None = None,
) -> list[TraceSummaryOut]:
    """零 N+1 批量组装运行追踪概要（SQL GROUP BY 聚合 Span、批量会话标题与 RunInterrupt 真相源）。"""
    if not runs:
        return []

    run_ids = [r.id for r in runs]

    agent_ids = sorted({r.agent_id for r in runs if r.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        rows = (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()
        agent_names = {int(row.id): str(row.name) for row in rows}

    if preloaded_model_names is not None:
        model_names = preloaded_model_names
    else:
        model_ids = sorted({r.model_id for r in runs if r.model_id is not None})
        model_names = {}
        if model_ids:
            rows = (
                await db.execute(select(ModelCatalog.id, ModelCatalog.display_name).where(ModelCatalog.id.in_(model_ids)))
            ).all()
            model_names = {int(row.id): str(row.display_name) for row in rows}

    session_ids = sorted({r.session_id for r in runs if r.session_id is not None})
    session_titles = await get_visible_session_titles(db, session_ids, actor_id)

    if preloaded_subagent_counts is not None:
        subagent_counts = preloaded_subagent_counts
    else:
        subagent_counts = {}
        child_rows = (
            await db.execute(
                select(AgentRun.parent_run_id, func.count(AgentRun.id))
                .where(
                    AgentRun.parent_run_id.in_(run_ids),
                    AgentRun.owner_id == actor_id,
                    AgentRun.is_deleted == 0,
                )
                .group_by(AgentRun.parent_run_id)
            )
        ).all()
        for parent_id, cnt in child_rows:
            if parent_id is not None:
                subagent_counts[str(parent_id)] = int(cnt or 0)

    if preloaded_interrupt_run_ids is not None:
        interrupt_run_ids = preloaded_interrupt_run_ids
    else:
        interrupt_run_ids = set(
            (
                await db.scalars(
                    select(RunInterrupt.run_id)
                    .where(
                        RunInterrupt.run_id.in_(run_ids),
                        RunInterrupt.owner_id == actor_id,
                    )
                    .distinct()
                )
            ).all()
        )

    span_aggs = (
        _aggregate_preloaded_spans(preloaded_spans)
        if preloaded_spans is not None
        else await _query_run_span_aggs(db, run_ids, actor_id)
    )

    summaries: list[TraceSummaryOut] = []
    for run in runs:
        rid = run.id
        agg = span_aggs.get(rid)
        started_at = (_ms_to_shanghai_naive(agg.start_ms) if agg is not None else None) or run.create_time
        duration_ms = agg.duration_ms if agg is not None and agg.duration_ms is not None else _run_duration_ms_fallback(run.create_time, run.finished_at)

        if agg is not None and agg.has_token_spans:
            input_tokens: int | None = agg.input_tokens
            output_tokens: int | None = agg.output_tokens
            cached_input_tokens: int | None = agg.cached_input_tokens
            reasoning_tokens: int | None = agg.reasoning_tokens
            total_tokens: int | None = agg.total_tokens
        else:
            input_tokens = None
            output_tokens = None
            cached_input_tokens = None
            reasoning_tokens = None
            total_tokens = int(run.reported_total_tokens) if (run.reported_total_tokens or 0) > 0 else None

        summaries.append(
            TraceSummaryOut(
                run_id=rid,
                trace_id=run.trace_id,
                session_id=run.session_id,
                session_title=session_titles.get(run.session_id) if run.session_id is not None else None,
                agent_id=run.agent_id,
                agent_name=agent_names.get(run.agent_id) if run.agent_id is not None else None,
                display_name=run.display_name,
                parent_run_id=run.parent_run_id,
                automation_id=run.automation_id,
                trigger_source=RunTriggerSource(run.trigger_source),
                state=RunState(run.state),
                failure_code=run.failure_code,
                model_id=run.model_id,
                model_name=model_names.get(run.model_id) if run.model_id is not None else None,
                started_at=started_at,
                finished_at=run.finished_at,
                duration_ms=duration_ms,
                ttft_ms=agg.ttft_ms if agg is not None else None,
                model_call_count=int(run.model_call_count or 0),
                tool_call_count=int(run.tool_call_count or 0),
                subagent_count=subagent_counts.get(rid, 0),
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cached_input_tokens=cached_input_tokens,
                reasoning_tokens=reasoning_tokens,
                total_tokens=total_tokens,
                has_interrupts=(rid in interrupt_run_ids),
                create_time=run.create_time,
            )
        )
    return summaries


async def list_user_traces(
    db: AsyncSession,
    actor_id: int,
    *,
    session_id: str | None = None,
    agent_id: int | None = None,
    model_id: int | None = None,
    automation_id: str | None = None,
    is_automation: bool | None = None,
    state: RunState | str | None = None,
    trigger_source: RunTriggerSource | str | None = None,
    failure_code: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    min_duration_ms: int | None = None,
    include_subagents: bool = False,
    search: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> TraceListPageOut:
    """分页检索当前登录用户的运行追踪列表（严格按 owner_id 隔离，管理员亦不可越权）。"""
    conditions = [
        AgentRun.owner_id == actor_id,
        AgentRun.is_deleted == 0,
    ]
    if not include_subagents:
        conditions.append(AgentRun.parent_run_id.is_(None))
    if session_id:
        conditions.append(AgentRun.session_id == session_id)
    if agent_id is not None:
        conditions.append(AgentRun.agent_id == agent_id)
    if model_id is not None:
        conditions.append(AgentRun.model_id == model_id)
    if automation_id:
        conditions.append(AgentRun.automation_id == automation_id)
    if is_automation is True:
        conditions.append(AgentRun.automation_id.is_not(None))
    elif is_automation is False:
        conditions.append(AgentRun.automation_id.is_(None))
    if state is not None:
        conditions.append(AgentRun.state == (state.value if isinstance(state, RunState) else str(state)))
    if trigger_source is not None:
        conditions.append(
            AgentRun.trigger_source
            == (trigger_source.value if isinstance(trigger_source, RunTriggerSource) else str(trigger_source))
        )
    if failure_code:
        conditions.append(AgentRun.failure_code == failure_code)
    if since is not None:
        since_local = shanghai_datetime(since, naive=True)
        if since_local is not None:
            conditions.append(AgentRun.create_time >= since_local)
    if until is not None:
        until_local = shanghai_datetime(until, naive=True)
        if until_local is not None:
            conditions.append(AgentRun.create_time <= until_local)
    if min_duration_ms is not None and min_duration_ms > 0:
        conditions.append(
            exists(
                select(1).where(
                    AgentRunSpan.run_id == AgentRun.id,
                    AgentRunSpan.owner_id == actor_id,
                    AgentRunSpan.span_kind.in_((SpanKind.RUN.value, SpanKind.SUBAGENT.value)),
                    AgentRunSpan.duration_ms >= min_duration_ms,
                )
            )
        )
    if search and search.strip():
        q = search.strip()
        conditions.append(
            or_(
                AgentRun.id.contains(q, autoescape=True),
                AgentRun.trace_id.contains(q, autoescape=True),
                AgentRun.display_name.contains(q, autoescape=True),
                AgentRun.failure_code.contains(q, autoescape=True),
                exists(
                    select(1).where(
                        AgentRunMessage.run_id == AgentRun.id,
                        AgentRunMessage.owner_id == actor_id,
                        AgentRunMessage.is_deleted == 0,
                        AgentRunMessage.content.contains(q, autoescape=True),
                    )
                ),
                session_title_matches_clause(AgentRun.session_id, actor_id, q),
                exists(
                    select(1).where(
                        AgentConfig.id == AgentRun.agent_id,
                        AgentConfig.name.contains(q, autoescape=True),
                    )
                ),
                exists(
                    select(1).where(
                        ModelCatalog.id == AgentRun.model_id,
                        ModelCatalog.display_name.contains(q, autoescape=True),
                    )
                ),
            )
        )

    total = int(await db.scalar(select(func.count()).select_from(AgentRun).where(*conditions)) or 0)
    runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(*conditions)
                .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    items = await build_trace_summaries(db, runs, actor_id=actor_id)
    return TraceListPageOut(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
    )


async def get_observability_overview(
    db: AsyncSession,
    *,
    actor_id: int,
    actor_role: str,
    scope: Literal["personal", "global"] = "personal",
    window_days: int = 7,
    agent_id: int | None = None,
    model_id: int | None = None,
    otlp_enabled: bool = False,
) -> ObservabilityOverviewOut:
    """聚合个人或管理员全局匿名化可观测性统计指标（纯 SQL 分组聚合）。

    隐私红线：当 scope == "global" 时强制校验管理员角色，忽略私有 agent_id 筛选，
    非内置工具名经匿名分类后聚合，绝不输出 owner_id、username、run_id、session_id、私有 agent_name 或正文内容。
    """
    if scope not in ("personal", "global"):
        raise CustomException(status_code=422, custom_code=10006, detail="无效的统计范围，仅支持 personal 或 global")

    if scope == "global":
        if actor_role != UserRole.ADMIN.value:
            raise CustomException(status_code=403, custom_code=403, detail="仅管理员可查看全局可观测性概览")
        effective_owner_id: int | None = None
        effective_agent_id: int | None = None
    else:
        effective_owner_id = actor_id
        effective_agent_id = agent_id

    clamped_days = max(1, min(int(window_days), 90))
    now_local = shanghai_now(naive=True)
    start_date = (now_local - timedelta(days=clamped_days - 1)).date()
    since_dt = datetime(start_date.year, start_date.month, start_date.day, 0, 0, 0)
    date_keys = [(start_date + timedelta(days=offset)).isoformat() for offset in range(clamped_days)]
    dialect = db.get_bind().dialect.name
    day_col = _day_expr(AgentRun.create_time, dialect)

    run_conditions = [
        AgentRun.is_deleted == 0,
        AgentRun.parent_run_id.is_(None),
        AgentRun.create_time >= since_dt,
    ]
    if effective_owner_id is not None:
        run_conditions.append(AgentRun.owner_id == effective_owner_id)
    if effective_agent_id is not None:
        run_conditions.append(AgentRun.agent_id == effective_agent_id)
    if model_id is not None:
        run_conditions.append(AgentRun.model_id == model_id)

    # 1. 按运行状态聚合
    state_rows = (
        await db.execute(
            select(AgentRun.state, func.count(AgentRun.id))
            .where(*run_conditions)
            .group_by(AgentRun.state)
        )
    ).all()
    state_counts = {str(st): int(cnt or 0) for st, cnt in state_rows}
    total_runs = sum(state_counts.values())
    completed_runs = state_counts.get(RunState.COMPLETED.value, 0)
    failed_runs = state_counts.get(RunState.FAILED.value, 0)
    cancelled_runs = state_counts.get(RunState.CANCELLED.value, 0)
    timed_out_runs = state_counts.get(RunState.TIMED_OUT.value, 0)

    # 2. 故障码分布
    failure_rows = (
        await db.execute(
            select(AgentRun.failure_code, func.count(AgentRun.id).label("cnt"))
            .where(*run_conditions, AgentRun.failure_code.is_not(None))
            .group_by(AgentRun.failure_code)
            .order_by(func.count(AgentRun.id).desc(), AgentRun.failure_code.asc())
        )
    ).all()
    failure_breakdown = [
        FailureCountOut(failure_code=str(code), count=int(cnt or 0))
        for code, cnt in failure_rows
        if code
    ]

    # 3. 按日运行量与失败量
    daily_total_runs: dict[str, int] = {d: 0 for d in date_keys}
    daily_failed_runs: dict[str, int] = {d: 0 for d in date_keys}
    daily_tokens: dict[str, int] = {d: 0 for d in date_keys}
    daily_dur_sum: dict[str, float] = {d: 0.0 for d in date_keys}
    daily_dur_cnt: dict[str, int] = {d: 0 for d in date_keys}

    daily_run_rows = (
        await db.execute(
            select(
                day_col.label("day"),
                func.count(AgentRun.id).label("total_runs"),
                func.sum(
                    case(
                        (AgentRun.state.in_((RunState.FAILED.value, RunState.TIMED_OUT.value)), 1),
                        else_=0,
                    )
                ).label("failed_runs"),
            )
            .where(*run_conditions)
            .group_by(day_col)
        )
    ).all()
    for row in daily_run_rows:
        dk = str(row.day)
        if dk in daily_total_runs:
            daily_total_runs[dk] = int(row.total_runs or 0)
            daily_failed_runs[dk] = int(row.failed_runs or 0)

    # 4. 按模型维度聚合 MODEL Span（始终 JOIN AgentRun 以排除软删除运行与子代理）
    model_span_rows = (
        await db.execute(
            select(
                AgentRunSpan.model_id.label("model_id"),
                AgentRunSpan.model_name.label("model_name"),
                func.count(AgentRunSpan.id).label("call_count"),
                func.sum(func.coalesce(AgentRunSpan.input_tokens, 0)).label("input_tokens"),
                func.sum(func.coalesce(AgentRunSpan.output_tokens, 0)).label("output_tokens"),
                func.sum(func.coalesce(AgentRunSpan.cached_input_tokens, 0)).label("cached_input_tokens"),
                func.sum(func.coalesce(AgentRunSpan.reasoning_tokens, 0)).label("reasoning_tokens"),
                func.sum(
                    func.coalesce(
                        AgentRunSpan.total_tokens,
                        func.coalesce(AgentRunSpan.input_tokens, 0) + func.coalesce(AgentRunSpan.output_tokens, 0),
                    )
                ).label("total_tokens"),
                func.sum(case((AgentRunSpan.ttft_ms.is_not(None), AgentRunSpan.ttft_ms), else_=0)).label("ttft_sum"),
                func.count(AgentRunSpan.ttft_ms).label("ttft_count"),
                func.sum(case((AgentRunSpan.duration_ms.is_not(None), AgentRunSpan.duration_ms), else_=0)).label("dur_sum"),
                func.count(AgentRunSpan.duration_ms).label("dur_count"),
                func.sum(
                    case(
                        (or_(AgentRunSpan.status == SpanStatus.ERROR.value, AgentRunSpan.failure_code.is_not(None)), 1),
                        else_=0,
                    )
                ).label("error_count"),
            )
            .select_from(AgentRunSpan)
            .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
            .where(*run_conditions, AgentRunSpan.span_kind == SpanKind.MODEL.value)
            .group_by(AgentRunSpan.model_id, AgentRunSpan.model_name)
        )
    ).all()

    referenced_model_ids = sorted({int(r.model_id) for r in model_span_rows if r.model_id is not None})
    catalog_model_names: dict[int, str] = {}
    if referenced_model_ids:
        mrows = (
            await db.execute(
                select(ModelCatalog.id, ModelCatalog.display_name).where(ModelCatalog.id.in_(referenced_model_ids))
            )
        ).all()
        catalog_model_names = {int(r.id): str(r.display_name) for r in mrows}

    total_input_tokens = 0
    total_output_tokens = 0
    total_cached_input_tokens = 0
    total_reasoning_tokens = 0
    total_tokens = 0
    model_buckets: dict[tuple[int | None, str], _ModelBucket] = {}

    for row in model_span_rows:
        in_tok = int(row.input_tokens or 0)
        out_tok = int(row.output_tokens or 0)
        cached_tok = int(row.cached_input_tokens or 0)
        reason_tok = int(row.reasoning_tokens or 0)
        tot_tok = int(row.total_tokens or 0)
        total_input_tokens += in_tok
        total_output_tokens += out_tok
        total_cached_input_tokens += cached_tok
        total_reasoning_tokens += reason_tok
        total_tokens += tot_tok

        m_id = int(row.model_id) if row.model_id is not None else None
        resolved_name = (
            catalog_model_names.get(m_id)
            if m_id is not None and m_id in catalog_model_names
            else (str(row.model_name) if row.model_name else "unknown")
        )
        mkey = (m_id, resolved_name)
        mb = model_buckets.get(mkey)
        if mb is None:
            mb = _ModelBucket()
            model_buckets[mkey] = mb
        mb.call_count += int(row.call_count or 0)
        mb.input_tokens += in_tok
        mb.total_tokens += tot_tok
        mb.cached_input_tokens += cached_tok
        mb.ttft_sum += float(row.ttft_sum or 0)
        mb.ttft_count += int(row.ttft_count or 0)
        mb.duration_sum += float(row.dur_sum or 0)
        mb.duration_count += int(row.dur_count or 0)
        mb.error_count += int(row.error_count or 0)

    # 5. 按日 MODEL Token + 无 MODEL Span 历史运行兜底 Token
    daily_model_tok_rows = (
        await db.execute(
            select(
                day_col.label("day"),
                func.sum(
                    func.coalesce(
                        AgentRunSpan.total_tokens,
                        func.coalesce(AgentRunSpan.input_tokens, 0) + func.coalesce(AgentRunSpan.output_tokens, 0),
                    )
                ).label("tokens"),
            )
            .select_from(AgentRunSpan)
            .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
            .where(*run_conditions, AgentRunSpan.span_kind == SpanKind.MODEL.value)
            .group_by(day_col)
        )
    ).all()
    for row in daily_model_tok_rows:
        dk = str(row.day)
        if dk in daily_tokens:
            daily_tokens[dk] += int(row.tokens or 0)

    has_model_token_span = exists(
        select(1).where(
            AgentRunSpan.run_id == AgentRun.id,
            AgentRunSpan.span_kind == SpanKind.MODEL.value,
            or_(
                AgentRunSpan.input_tokens.is_not(None),
                AgentRunSpan.output_tokens.is_not(None),
                AgentRunSpan.total_tokens.is_not(None),
            ),
        )
    )
    fallback_tok_rows = (
        await db.execute(
            select(
                day_col.label("day"),
                func.sum(AgentRun.reported_total_tokens).label("tokens"),
            )
            .where(*run_conditions, AgentRun.reported_total_tokens > 0, ~has_model_token_span)
            .group_by(day_col)
        )
    ).all()
    for row in fallback_tok_rows:
        tok = int(row.tokens or 0)
        total_tokens += tok
        dk = str(row.day)
        if dk in daily_tokens:
            daily_tokens[dk] += tok

    # 6. 按工具维度聚合 TOOL Span（全局视图匿名化非内置私域工具名）
    tool_span_rows = (
        await db.execute(
            select(
                AgentRunSpan.name.label("name"),
                AgentRunSpan.call_kind.label("call_kind"),
                func.count(AgentRunSpan.id).label("total_calls"),
                func.sum(
                    case(
                        (or_(AgentRunSpan.status == SpanStatus.ERROR.value, AgentRunSpan.failure_code.is_not(None)), 1),
                        else_=0,
                    )
                ).label("failed_calls"),
                func.sum(case((AgentRunSpan.duration_ms.is_not(None), AgentRunSpan.duration_ms), else_=0)).label("dur_sum"),
                func.count(AgentRunSpan.duration_ms).label("dur_count"),
            )
            .select_from(AgentRunSpan)
            .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
            .where(*run_conditions, AgentRunSpan.span_kind == SpanKind.TOOL.value)
            .group_by(AgentRunSpan.name, AgentRunSpan.call_kind)
        )
    ).all()

    total_tool_calls = 0
    failed_tool_calls = 0
    tool_buckets: dict[tuple[str, str | None], _ToolBucket] = {}
    for row in tool_span_rows:
        calls = int(row.total_calls or 0)
        failed = int(row.failed_calls or 0)
        total_tool_calls += calls
        failed_tool_calls += failed
        raw_name = str(row.name or "unknown")
        call_kind = str(row.call_kind) if row.call_kind is not None else None
        effective_name = anonymize_global_tool_name(raw_name, call_kind) if scope == "global" else raw_name
        tkey = (effective_name, call_kind)
        tb = tool_buckets.get(tkey)
        if tb is None:
            tb = _ToolBucket()
            tool_buckets[tkey] = tb
        tb.total_calls += calls
        tb.failed_calls += failed
        tb.duration_sum += float(row.dur_sum or 0)
        tb.duration_count += int(row.dur_count or 0)

    # 7. 上下文压缩 & 死循环护栏计数
    guard_row = (
        await db.execute(
            select(
                func.sum(case((AgentRunSpan.span_kind == SpanKind.COMPACTION.value, 1), else_=0)).label("compaction_count"),
                func.sum(
                    case(
                        (
                            and_(
                                AgentRunSpan.span_kind == SpanKind.GUARD.value,
                                or_(
                                    func.lower(AgentRunSpan.name).contains("doom_loop"),
                                    AgentRunSpan.failure_code == "doom_loop_detected",
                                ),
                            ),
                            1,
                        ),
                        else_=0,
                    )
                ).label("doom_loop_count"),
            )
            .select_from(AgentRunSpan)
            .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
            .where(
                *run_conditions,
                AgentRunSpan.span_kind.in_((SpanKind.COMPACTION.value, SpanKind.GUARD.value)),
            )
        )
    ).one()
    compaction_count = int(guard_row.compaction_count or 0)
    doom_loop_count = int(guard_row.doom_loop_count or 0)

    # 8. 中断次数（以 RunInterrupt JOIN AgentRun 为单一真相源）
    interrupt_count = int(
        await db.scalar(
            select(func.count(RunInterrupt.id))
            .select_from(RunInterrupt)
            .join(AgentRun, AgentRun.id == RunInterrupt.run_id)
            .where(*run_conditions)
        )
        or 0
    )

    # 9. 按日平均耗时 + 运行耗时/TTFT 分位统计
    daily_span_dur_rows = (
        await db.execute(
            select(
                day_col.label("day"),
                func.sum(AgentRunSpan.duration_ms).label("dur_sum"),
                func.count(AgentRunSpan.duration_ms).label("dur_count"),
            )
            .select_from(AgentRunSpan)
            .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
            .where(
                *run_conditions,
                AgentRunSpan.span_kind == SpanKind.RUN.value,
                AgentRunSpan.duration_ms.is_not(None),
            )
            .group_by(day_col)
        )
    ).all()
    for row in daily_span_dur_rows:
        dk = str(row.day)
        if dk in daily_dur_sum:
            daily_dur_sum[dk] += float(row.dur_sum or 0)
            daily_dur_cnt[dk] += int(row.dur_count or 0)

    has_run_dur_span = exists(
        select(1).where(
            AgentRunSpan.run_id == AgentRun.id,
            AgentRunSpan.span_kind == SpanKind.RUN.value,
            AgentRunSpan.duration_ms.is_not(None),
        )
    )
    fallback_dur_rows = (
        await db.execute(
            select(AgentRun.create_time, AgentRun.finished_at)
            .where(*run_conditions, AgentRun.finished_at.is_not(None), ~has_run_dur_span)
        )
    ).all()
    fallback_durations: list[int] = []
    for create_t, finished_t in fallback_dur_rows:
        dur = _run_duration_ms_fallback(create_t, finished_t)
        if dur is not None:
            fallback_durations.append(dur)
            dk = create_t.strftime("%Y-%m-%d") if create_t is not None else date_keys[-1]
            if dk in daily_dur_sum:
                daily_dur_sum[dk] += float(dur)
                daily_dur_cnt[dk] += 1

    if dialect == "postgresql" and not fallback_durations:
        dur_stats = (
            await db.execute(
                select(
                    func.avg(AgentRunSpan.duration_ms),
                    func.percentile_cont(0.5).within_group(AgentRunSpan.duration_ms),
                    func.percentile_cont(0.95).within_group(AgentRunSpan.duration_ms),
                )
                .select_from(AgentRunSpan)
                .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
                .where(
                    *run_conditions,
                    AgentRunSpan.span_kind == SpanKind.RUN.value,
                    AgentRunSpan.duration_ms.is_not(None),
                )
            )
        ).one()
        avg_duration_ms = round(float(dur_stats[0]), 2) if dur_stats[0] is not None else None
        p50_duration_ms = round(float(dur_stats[1]), 2) if dur_stats[1] is not None else None
        p95_duration_ms = round(float(dur_stats[2]), 2) if dur_stats[2] is not None else None
    else:
        span_durations = [
            max(0, int(v))
            for v in (
                await db.scalars(
                    select(AgentRunSpan.duration_ms)
                    .select_from(AgentRunSpan)
                    .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
                    .where(
                        *run_conditions,
                        AgentRunSpan.span_kind == SpanKind.RUN.value,
                        AgentRunSpan.duration_ms.is_not(None),
                    )
                )
            ).all()
            if v is not None
        ]
        all_durations = [*span_durations, *fallback_durations]
        avg_duration_ms = _avg_ms(all_durations)
        p50_duration_ms = percentile_ms(all_durations, 50)
        p95_duration_ms = percentile_ms(all_durations, 95)

    if dialect == "postgresql":
        ttft_stats = (
            await db.execute(
                select(
                    func.avg(AgentRunSpan.ttft_ms),
                    func.percentile_cont(0.95).within_group(AgentRunSpan.ttft_ms),
                )
                .select_from(AgentRunSpan)
                .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
                .where(
                    *run_conditions,
                    AgentRunSpan.span_kind == SpanKind.MODEL.value,
                    AgentRunSpan.ttft_ms.is_not(None),
                )
            )
        ).one()
        avg_ttft_ms = round(float(ttft_stats[0]), 2) if ttft_stats[0] is not None else None
        p95_ttft_ms = round(float(ttft_stats[1]), 2) if ttft_stats[1] is not None else None
    else:
        ttft_values = [
            max(0, int(v))
            for v in (
                await db.scalars(
                    select(AgentRunSpan.ttft_ms)
                    .select_from(AgentRunSpan)
                    .join(AgentRun, AgentRun.id == AgentRunSpan.run_id)
                    .where(
                        *run_conditions,
                        AgentRunSpan.span_kind == SpanKind.MODEL.value,
                        AgentRunSpan.ttft_ms.is_not(None),
                    )
                )
            ).all()
            if v is not None
        ]
        avg_ttft_ms = _avg_ms(ttft_values)
        p95_ttft_ms = percentile_ms(ttft_values, 95)

    daily_series = [
        DailyMetricPointOut(
            date=dk,
            total_runs=daily_total_runs[dk],
            failed_runs=daily_failed_runs[dk],
            total_tokens=daily_tokens[dk],
            avg_duration_ms=_ratio_avg(daily_dur_sum[dk], daily_dur_cnt[dk]),
        )
        for dk in date_keys
    ]

    by_model = sorted(
        [
            ModelMetricRowOut(
                model_id=m_id,
                model_name=m_name,
                call_count=b.call_count,
                input_tokens=b.input_tokens,
                total_tokens=b.total_tokens,
                cached_input_tokens=b.cached_input_tokens,
                avg_ttft_ms=_ratio_avg(b.ttft_sum, b.ttft_count),
                avg_duration_ms=_ratio_avg(b.duration_sum, b.duration_count),
                error_count=b.error_count,
            )
            for (m_id, m_name), b in model_buckets.items()
        ],
        key=lambda item: (item.total_tokens, item.call_count),
        reverse=True,
    )

    top_failing_tools = sorted(
        [
            ToolMetricRowOut(
                tool_name=t_name,
                call_kind=c_kind,
                total_calls=b.total_calls,
                failed_calls=b.failed_calls,
                error_rate=safe_rate(b.failed_calls, b.total_calls),
                avg_duration_ms=_ratio_avg(b.duration_sum, b.duration_count),
            )
            for (t_name, c_kind), b in tool_buckets.items()
            if b.failed_calls > 0
        ],
        key=lambda item: (item.failed_calls, item.error_rate, item.total_calls),
        reverse=True,
    )[:10]

    return ObservabilityOverviewOut(
        scope=scope,
        window_days=clamped_days,
        total_runs=total_runs,
        completed_runs=completed_runs,
        failed_runs=failed_runs,
        cancelled_runs=cancelled_runs,
        timed_out_runs=timed_out_runs,
        success_rate=safe_rate(completed_runs, total_runs),
        avg_duration_ms=avg_duration_ms,
        p50_duration_ms=p50_duration_ms,
        p95_duration_ms=p95_duration_ms,
        avg_ttft_ms=avg_ttft_ms,
        p95_ttft_ms=p95_ttft_ms,
        total_input_tokens=total_input_tokens,
        total_output_tokens=total_output_tokens,
        total_cached_input_tokens=total_cached_input_tokens,
        total_reasoning_tokens=total_reasoning_tokens,
        total_tokens=total_tokens,
        cache_hit_rate=min(1.0, safe_rate(total_cached_input_tokens, total_input_tokens)),
        total_tool_calls=total_tool_calls,
        failed_tool_calls=failed_tool_calls,
        tool_error_rate=safe_rate(failed_tool_calls, total_tool_calls),
        compaction_count=compaction_count,
        doom_loop_count=doom_loop_count,
        interrupt_count=interrupt_count,
        daily_series=daily_series,
        by_model=by_model,
        top_failing_tools=top_failing_tools,
        failure_breakdown=failure_breakdown,
        otlp_enabled=bool(otlp_enabled),
    )
