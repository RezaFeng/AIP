# -*- coding: utf-8 -*-
"""可观测性追踪分页检索与个人/全局匿名化聚合指标服务。"""

from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import RunState
from app.models.agent import AgentConfig
from app.models.auth import Admin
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
from app.services.observability.spec import percentile_ms, safe_rate
from app.services.runs.lifecycle import get_event_seqs
from app.services.sessions.service import get_visible_session

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _ms_to_shanghai_naive(ts_ms: int | None) -> datetime | None:
    if ts_ms is None or ts_ms <= 0:
        return None
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone(_SHANGHAI_TZ)
    return dt.replace(tzinfo=None)


def _run_duration_ms_fallback(run: AgentRun) -> int | None:
    if run.finished_at is None or run.create_time is None:
        return None
    start_dt = shanghai_datetime(run.create_time)
    end_dt = shanghai_datetime(run.finished_at)
    if start_dt is None or end_dt is None:
        return None
    delta_ms = int((end_dt - start_dt).total_seconds() * 1000)
    return max(0, delta_ms)


def _avg_ms(values: Sequence[int | float]) -> float | None:
    if not values:
        return None
    return round(sum(float(v) for v in values) / len(values), 2)


async def build_trace_summaries(
    db: AsyncSession,
    runs: Sequence[AgentRun],
    *,
    actor_id: int,
) -> list[TraceSummaryOut]:
    """零 N+1 批量组装运行追踪概要（聚合 Span 耗时/首字/Token、子代理数与中断状态）。"""
    if not runs:
        return []

    run_ids = [r.id for r in runs]
    event_seqs = await get_event_seqs(db, run_ids)

    agent_ids = sorted({r.agent_id for r in runs if r.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        rows = (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()
        agent_names = {int(row.id): str(row.name) for row in rows}

    model_ids = sorted({r.model_id for r in runs if r.model_id is not None})
    model_names: dict[int, str] = {}
    if model_ids:
        rows = (await db.execute(select(ModelCatalog.id, ModelCatalog.display_name).where(ModelCatalog.id.in_(model_ids)))).all()
        model_names = {int(row.id): str(row.display_name) for row in rows}

    session_ids = sorted({r.session_id for r in runs if r.session_id is not None})
    session_titles: dict[str, str | None] = {}
    for sid in session_ids:
        try:
            sess = await get_visible_session(db, sid, actor_id)
            session_titles[sid] = sess.title
        except CustomException:
            session_titles[sid] = None

    subagent_counts: dict[str, int] = {}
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

    span_rows = (
        await db.scalars(
            select(AgentRunSpan).where(
                AgentRunSpan.run_id.in_(run_ids),
                AgentRunSpan.owner_id == actor_id,
            )
        )
    ).all()

    run_span_start_ms: dict[str, int] = {}
    run_span_duration_ms: dict[str, int] = {}
    ttft_by_run: dict[str, int] = {}
    in_tok_by_run: dict[str, int] = defaultdict(int)
    out_tok_by_run: dict[str, int] = defaultdict(int)
    cached_tok_by_run: dict[str, int] = defaultdict(int)
    reasoning_tok_by_run: dict[str, int] = defaultdict(int)
    total_tok_by_run: dict[str, int] = defaultdict(int)
    has_token_spans: set[str] = set()
    has_interrupt_spans: set[str] = set()

    for span in span_rows:
        rid = span.run_id
        if span.span_kind in (SpanKind.RUN.value, SpanKind.SUBAGENT.value):
            prev_start = run_span_start_ms.get(rid)
            if prev_start is None or span.started_at_ms < prev_start:
                run_span_start_ms[rid] = int(span.started_at_ms)
            if span.duration_ms is not None:
                prev_dur = run_span_duration_ms.get(rid)
                if prev_dur is None or int(span.duration_ms) > prev_dur:
                    run_span_duration_ms[rid] = int(span.duration_ms)
        elif span.span_kind == SpanKind.MODEL.value:
            if span.ttft_ms is not None:
                prev_ttft = ttft_by_run.get(rid)
                if prev_ttft is None or int(span.ttft_ms) < prev_ttft:
                    ttft_by_run[rid] = int(span.ttft_ms)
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
                has_token_spans.add(rid)
                in_tok_by_run[rid] += int(span.input_tokens or 0)
                out_tok_by_run[rid] += int(span.output_tokens or 0)
                cached_tok_by_run[rid] += int(span.cached_input_tokens or 0)
                reasoning_tok_by_run[rid] += int(span.reasoning_tokens or 0)
                total_tok_by_run[rid] += int(
                    span.total_tokens
                    if span.total_tokens is not None
                    else int(span.input_tokens or 0) + int(span.output_tokens or 0)
                )
        elif span.span_kind == SpanKind.INTERRUPT.value:
            has_interrupt_spans.add(rid)

    summaries: list[TraceSummaryOut] = []
    for run in runs:
        rid = run.id
        started_at = _ms_to_shanghai_naive(run_span_start_ms.get(rid)) or run.create_time
        duration_ms = run_span_duration_ms.get(rid)
        if duration_ms is None:
            duration_ms = _run_duration_ms_fallback(run)

        if rid in has_token_spans:
            input_tokens: int | None = in_tok_by_run[rid]
            output_tokens: int | None = out_tok_by_run[rid]
            cached_input_tokens: int | None = cached_tok_by_run[rid]
            reasoning_tokens: int | None = reasoning_tok_by_run[rid]
            total_tokens: int | None = total_tok_by_run[rid]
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
                trigger_source=str(run.trigger_source),
                state=str(run.state),
                failure_code=run.failure_code,
                model_id=run.model_id,
                model_name=model_names.get(run.model_id) if run.model_id is not None else None,
                started_at=started_at,
                finished_at=run.finished_at,
                duration_ms=duration_ms,
                ttft_ms=ttft_by_run.get(rid),
                model_call_count=int(run.model_call_count or 0),
                tool_call_count=int(run.tool_call_count or 0),
                subagent_count=subagent_counts.get(rid, 0),
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cached_input_tokens=cached_input_tokens,
                reasoning_tokens=reasoning_tokens,
                total_tokens=total_tokens,
                has_interrupts=(rid in interrupt_run_ids or rid in has_interrupt_spans),
                event_seq=int(event_seqs.get(rid, 0)),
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
    state: str | None = None,
    trigger_source: str | None = None,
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
    if state:
        conditions.append(AgentRun.state == state)
    if trigger_source:
        conditions.append(AgentRun.trigger_source == trigger_source)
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
                AgentRun.id.contains(q),
                AgentRun.trace_id.contains(q),
                AgentRun.display_name.contains(q),
                AgentRun.failure_code.contains(q),
                exists(
                    select(1).where(
                        AgentRunMessage.run_id == AgentRun.id,
                        AgentRunMessage.owner_id == actor_id,
                        AgentRunMessage.content.contains(q),
                    )
                ),
                exists(
                    select(1).where(
                        AgentConfig.id == AgentRun.agent_id,
                        AgentConfig.name.contains(q),
                    )
                ),
                exists(
                    select(1).where(
                        ModelCatalog.id == AgentRun.model_id,
                        ModelCatalog.display_name.contains(q),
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
    actor: Admin,
    *,
    scope: str = "personal",
    window_days: int = 7,
    agent_id: int | None = None,
    model_id: int | None = None,
    otlp_enabled: bool = False,
) -> ObservabilityOverviewOut:
    """聚合个人或管理员全局匿名化可观测性统计指标。

    隐私红线：当 scope == "global" 时强制校验管理员角色，忽略私有 agent_id 筛选，
    仅返回跨用户匿名汇总统计，绝不输出 owner_id、username、run_id、session_id、私有 agent_name 或正文内容。
    """
    if scope not in ("personal", "global"):
        raise CustomException(status_code=422, custom_code=10006, detail="无效的统计范围，仅支持 personal 或 global")

    if scope == "global":
        if str(actor.role) != UserRole.ADMIN.value:
            raise CustomException(status_code=403, custom_code=403, detail="仅管理员可查看全局可观测性概览")
        effective_owner_id: int | None = None
        # 全局视图严禁按私有智能体下钻，防止推断特定用户行为
        effective_agent_id: int | None = None
    else:
        effective_owner_id = actor.id
        effective_agent_id = agent_id

    clamped_days = max(1, min(int(window_days), 90))
    now_local = shanghai_now(naive=True)
    start_date = (now_local - timedelta(days=clamped_days - 1)).date()
    since_dt = datetime(start_date.year, start_date.month, start_date.day, 0, 0, 0)
    since_aware = shanghai_datetime(since_dt)
    since_ms = int(since_aware.timestamp() * 1000) if since_aware is not None else 0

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

    run_rows = (
        await db.execute(
            select(
                AgentRun.id,
                AgentRun.state,
                AgentRun.failure_code,
                AgentRun.create_time,
                AgentRun.finished_at,
                AgentRun.reported_total_tokens,
            ).where(*run_conditions)
        )
    ).all()

    total_runs = len(run_rows)
    completed_runs = 0
    failed_runs = 0
    cancelled_runs = 0
    timed_out_runs = 0
    failure_counts: dict[str, int] = defaultdict(int)

    date_keys = [(start_date + timedelta(days=offset)).isoformat() for offset in range(clamped_days)]
    daily_total_runs: dict[str, int] = {d: 0 for d in date_keys}
    daily_failed_runs: dict[str, int] = {d: 0 for d in date_keys}
    daily_tokens: dict[str, int] = {d: 0 for d in date_keys}
    daily_durations: dict[str, list[int]] = {d: [] for d in date_keys}

    run_fallback_duration: dict[str, tuple[str, int]] = {}
    run_fallback_tokens: dict[str, tuple[str, int]] = {}
    run_date_map: dict[str, str] = {}

    for row in run_rows:
        state_val = str(row.state)
        day_key = row.create_time.strftime("%Y-%m-%d") if row.create_time is not None else date_keys[-1]
        run_date_map[row.id] = day_key
        if day_key in daily_total_runs:
            daily_total_runs[day_key] += 1
        if state_val == RunState.COMPLETED.value:
            completed_runs += 1
        elif state_val == RunState.FAILED.value:
            failed_runs += 1
            if day_key in daily_failed_runs:
                daily_failed_runs[day_key] += 1
        elif state_val == RunState.CANCELLED.value:
            cancelled_runs += 1
        elif state_val == RunState.TIMED_OUT.value:
            timed_out_runs += 1
            if day_key in daily_failed_runs:
                daily_failed_runs[day_key] += 1

        if row.failure_code:
            failure_counts[str(row.failure_code)] += 1

        if row.finished_at is not None and row.create_time is not None:
            s_dt = shanghai_datetime(row.create_time)
            e_dt = shanghai_datetime(row.finished_at)
            if s_dt is not None and e_dt is not None:
                run_fallback_duration[row.id] = (day_key, max(0, int((e_dt - s_dt).total_seconds() * 1000)))
        if (row.reported_total_tokens or 0) > 0:
            run_fallback_tokens[row.id] = (day_key, int(row.reported_total_tokens))

    span_conditions = [AgentRunSpan.started_at_ms >= since_ms]
    if effective_owner_id is not None:
        span_conditions.append(AgentRunSpan.owner_id == effective_owner_id)
    if effective_agent_id is not None:
        span_conditions.append(AgentRunSpan.agent_id == effective_agent_id)
    if model_id is not None:
        matched_run_ids = [row.id for row in run_rows]
        if matched_run_ids:
            span_conditions.append(or_(AgentRunSpan.model_id == model_id, AgentRunSpan.run_id.in_(matched_run_ids)))
        else:
            span_conditions.append(AgentRunSpan.model_id == model_id)

    spans = (
        await db.execute(
            select(
                AgentRunSpan.run_id,
                AgentRunSpan.span_kind,
                AgentRunSpan.name,
                AgentRunSpan.status,
                AgentRunSpan.failure_code,
                AgentRunSpan.started_at_ms,
                AgentRunSpan.duration_ms,
                AgentRunSpan.ttft_ms,
                AgentRunSpan.model_id,
                AgentRunSpan.model_name,
                AgentRunSpan.input_tokens,
                AgentRunSpan.output_tokens,
                AgentRunSpan.cached_input_tokens,
                AgentRunSpan.reasoning_tokens,
                AgentRunSpan.total_tokens,
                AgentRunSpan.call_kind,
            ).where(*span_conditions)
        )
    ).all()

    run_durations: list[int] = []
    runs_with_duration_span: set[str] = set()
    runs_with_token_span: set[str] = set()
    ttft_values: list[int] = []

    total_input_tokens = 0
    total_output_tokens = 0
    total_cached_input_tokens = 0
    total_reasoning_tokens = 0
    total_tokens = 0

    total_tool_calls = 0
    failed_tool_calls = 0
    compaction_count = 0
    doom_loop_count = 0
    interrupt_span_count = 0

    model_buckets: dict[tuple[int | None, str], dict[str, object]] = {}
    tool_buckets: dict[tuple[str, str | None], dict[str, object]] = {}

    referenced_model_ids = sorted({int(s.model_id) for s in spans if s.model_id is not None})
    catalog_model_names: dict[int, str] = {}
    if referenced_model_ids:
        mrows = (
            await db.execute(select(ModelCatalog.id, ModelCatalog.display_name).where(ModelCatalog.id.in_(referenced_model_ids)))
        ).all()
        catalog_model_names = {int(r.id): str(r.display_name) for r in mrows}

    for span in spans:
        kind = str(span.span_kind)
        span_dt = _ms_to_shanghai_naive(int(span.started_at_ms))
        day_key = span_dt.strftime("%Y-%m-%d") if span_dt is not None else run_date_map.get(span.run_id, date_keys[-1])

        if kind == SpanKind.RUN.value:
            if span.duration_ms is not None:
                dur = max(0, int(span.duration_ms))
                run_durations.append(dur)
                runs_with_duration_span.add(span.run_id)
                if day_key in daily_durations:
                    daily_durations[day_key].append(dur)

        elif kind == SpanKind.MODEL.value:
            in_tok = int(span.input_tokens or 0)
            out_tok = int(span.output_tokens or 0)
            cached_tok = int(span.cached_input_tokens or 0)
            reason_tok = int(span.reasoning_tokens or 0)
            tot_tok = int(span.total_tokens) if span.total_tokens is not None else (in_tok + out_tok)

            if any(v is not None for v in (span.input_tokens, span.output_tokens, span.total_tokens)):
                runs_with_token_span.add(span.run_id)

            total_input_tokens += in_tok
            total_output_tokens += out_tok
            total_cached_input_tokens += cached_tok
            total_reasoning_tokens += reason_tok
            total_tokens += tot_tok
            if day_key in daily_tokens:
                daily_tokens[day_key] += tot_tok

            if span.ttft_ms is not None:
                ttft_values.append(max(0, int(span.ttft_ms)))

            resolved_model_name = (
                catalog_model_names.get(int(span.model_id))
                if span.model_id is not None and int(span.model_id) in catalog_model_names
                else (span.model_name or "unknown")
            )
            mkey = (int(span.model_id) if span.model_id is not None else None, str(resolved_model_name))
            bucket = model_buckets.get(mkey)
            if bucket is None:
                bucket = {
                    "call_count": 0,
                    "total_tokens": 0,
                    "cached_input_tokens": 0,
                    "ttfts": [],
                    "durations": [],
                    "error_count": 0,
                }
                model_buckets[mkey] = bucket
            bucket["call_count"] = int(bucket["call_count"]) + 1
            bucket["total_tokens"] = int(bucket["total_tokens"]) + tot_tok
            bucket["cached_input_tokens"] = int(bucket["cached_input_tokens"]) + cached_tok
            if span.ttft_ms is not None:
                bucket["ttfts"].append(max(0, int(span.ttft_ms)))  # type: ignore[union-attr]
            if span.duration_ms is not None:
                bucket["durations"].append(max(0, int(span.duration_ms)))  # type: ignore[union-attr]
            if str(span.status) == SpanStatus.ERROR.value or span.failure_code:
                bucket["error_count"] = int(bucket["error_count"]) + 1

        elif kind == SpanKind.TOOL.value:
            total_tool_calls += 1
            is_failed = str(span.status) == SpanStatus.ERROR.value or bool(span.failure_code)
            if is_failed:
                failed_tool_calls += 1
            tkey = (str(span.name or "unknown"), span.call_kind)
            tbucket = tool_buckets.get(tkey)
            if tbucket is None:
                tbucket = {"total_calls": 0, "failed_calls": 0, "durations": []}
                tool_buckets[tkey] = tbucket
            tbucket["total_calls"] = int(tbucket["total_calls"]) + 1
            if is_failed:
                tbucket["failed_calls"] = int(tbucket["failed_calls"]) + 1
            if span.duration_ms is not None:
                tbucket["durations"].append(max(0, int(span.duration_ms)))  # type: ignore[union-attr]

        elif kind == SpanKind.COMPACTION.value:
            compaction_count += 1

        elif kind == SpanKind.GUARD.value:
            name_lower = (span.name or "").lower()
            if "doom_loop" in name_lower or span.failure_code == "doom_loop_detected":
                doom_loop_count += 1

        elif kind == SpanKind.INTERRUPT.value:
            interrupt_span_count += 1

    # 对没有 Run Span 的历史运行补充兜底耗时与 Token 计数
    for rid, (day_key, dur) in run_fallback_duration.items():
        if rid not in runs_with_duration_span:
            run_durations.append(dur)
            if day_key in daily_durations:
                daily_durations[day_key].append(dur)
    for rid, (day_key, tok) in run_fallback_tokens.items():
        if rid not in runs_with_token_span:
            total_tokens += tok
            if day_key in daily_tokens:
                daily_tokens[day_key] += tok

    interrupt_conditions = [RunInterrupt.create_time >= since_dt]
    if effective_owner_id is not None:
        interrupt_conditions.append(RunInterrupt.owner_id == effective_owner_id)
    if effective_agent_id is not None or model_id is not None:
        matched_run_ids = [row.id for row in run_rows]
        if matched_run_ids:
            interrupt_conditions.append(RunInterrupt.run_id.in_(matched_run_ids))
        else:
            interrupt_row_count = 0
            interrupt_conditions = []
    else:
        interrupt_row_count = 0

    if interrupt_conditions:
        interrupt_row_count = int(
            await db.scalar(select(func.count()).select_from(RunInterrupt).where(*interrupt_conditions)) or 0
        )
    interrupt_count = max(interrupt_span_count, interrupt_row_count)

    daily_series = [
        DailyMetricPointOut(
            date=day_key,
            total_runs=daily_total_runs[day_key],
            failed_runs=daily_failed_runs[day_key],
            total_tokens=daily_tokens[day_key],
            avg_duration_ms=_avg_ms(daily_durations[day_key]),
        )
        for day_key in date_keys
    ]

    by_model = sorted(
        [
            ModelMetricRowOut(
                model_id=m_id,
                model_name=m_name,
                call_count=int(b["call_count"]),
                total_tokens=int(b["total_tokens"]),
                cached_input_tokens=int(b["cached_input_tokens"]),
                avg_ttft_ms=_avg_ms(b["ttfts"]),  # type: ignore[arg-type]
                avg_duration_ms=_avg_ms(b["durations"]),  # type: ignore[arg-type]
                error_count=int(b["error_count"]),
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
                total_calls=int(b["total_calls"]),
                failed_calls=int(b["failed_calls"]),
                error_rate=safe_rate(int(b["failed_calls"]), int(b["total_calls"])),
                avg_duration_ms=_avg_ms(b["durations"]),  # type: ignore[arg-type]
            )
            for (t_name, c_kind), b in tool_buckets.items()
            if int(b["failed_calls"]) > 0
        ],
        key=lambda item: (item.failed_calls, item.error_rate, item.total_calls),
        reverse=True,
    )[:10]

    failure_breakdown = [
        FailureCountOut(failure_code=code, count=cnt)
        for code, cnt in sorted(failure_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ]

    return ObservabilityOverviewOut(
        scope=scope,  # type: ignore[arg-type]
        window_days=clamped_days,
        total_runs=total_runs,
        completed_runs=completed_runs,
        failed_runs=failed_runs,
        cancelled_runs=cancelled_runs,
        timed_out_runs=timed_out_runs,
        success_rate=safe_rate(completed_runs, total_runs),
        avg_duration_ms=_avg_ms(run_durations),
        p50_duration_ms=percentile_ms(run_durations, 50),
        p95_duration_ms=percentile_ms(run_durations, 95),
        avg_ttft_ms=_avg_ms(ttft_values),
        p95_ttft_ms=percentile_ms(ttft_values, 95),
        total_input_tokens=total_input_tokens,
        total_output_tokens=total_output_tokens,
        total_cached_input_tokens=total_cached_input_tokens,
        total_reasoning_tokens=total_reasoning_tokens,
        total_tokens=total_tokens,
        cache_hit_rate=safe_rate(total_cached_input_tokens, total_input_tokens),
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
