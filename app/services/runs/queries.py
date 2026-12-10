from datetime import datetime, timedelta

from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import (
    FAILURE_MESSAGES,
    PlatformRunWindow,
    RunCallFailure,
    RunCallStatus,
    RunDiagnosticPhase,
    RunDiagnosticReason,
    RunEventType,
    RunModelAttemptStatus,
    RunState,
    call_failure_message,
)
from app.models.base import TZ, shanghai_datetime, shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.schemas.run import (
    PlatformRunOut,
    PlatformRunPage,
    PlatformRunTotals,
    RunCallOut,
    RunDetailOut,
    RunDiagnosticsOut,
    RunEventOut,
    RunEventPageOut,
    RunMetricsOut,
    RunModelCallOut,
    RunModelCallPage,
    RunOut,
    RunPageOut,
    RunSnapshotOut,
    RunSpanOut,
    RunSpanPageOut,
)
from app.services.runs.events import resolve_public_call_identity
from app.services.runs.lifecycle import TERMINAL_STATES, get_event_seq, get_event_seqs, list_child_runs


TOOL_EVENTS = (RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED)


async def load_run_calls(db: AsyncSession, owner_id: int, run_ids: list[str]) -> dict[str, list[RunCallOut]]:
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEvent, AgentRun.state)
            .join(
                AgentRun,
                AgentRun.id == AgentRunEvent.run_id,
            )
            .where(
                AgentRun.owner_id == owner_id,
                AgentRun.id.in_(run_ids),
                AgentRunEvent.event_type.in_(TOOL_EVENTS),
                AgentRunEvent.tool_call_id.is_not(None),
            )
            .order_by(
                AgentRunEvent.run_id,
                AgentRunEvent.sequence,
            ),
        )
    ).all()
    grouped: dict[str, dict[str, RunCallOut]] = {}
    for event, run_state in rows:
        calls = grouped.setdefault(event.run_id, {})
        call = calls.get(event.tool_call_id)
        details = event.details or {}
        event_task_id = details.get("task_id") if isinstance(details.get("task_id"), str) and details.get("task_id") else None
        if call is None:
            kind, name = resolve_public_call_identity(event.tool_name, details)
            call = RunCallOut(
                call_id=event.tool_call_id,
                kind=kind,
                name=name,
                status=RunCallStatus.INTERRUPTED if run_state in TERMINAL_STATES else RunCallStatus.RUNNING,
                sequence=event.sequence,
                task_id=event_task_id,
                started_at=event.create_time if event.event_type == RunEventType.TOOL_STARTED else None,
            )
            calls[event.tool_call_id] = call
        if call.task_id is None and event_task_id is not None:
            call.task_id = event_task_id
        if event.event_type == RunEventType.TOOL_STARTED and call.started_at is None:
            call.started_at = event.create_time
        if event.event_type in {RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED}:
            call.finished_at = event.create_time
            if call.started_at is not None:
                call.elapsed_ms = max(0, int((call.finished_at - call.started_at).total_seconds() * 1000))
        if event.event_type == RunEventType.TOOL_COMPLETED:
            call.status = RunCallStatus.SUCCEEDED
        elif event.event_type == RunEventType.TOOL_FAILED:
            call.status = RunCallStatus.INTERRUPTED if event.failure_code == RunCallFailure.RESULT_UNKNOWN else RunCallStatus.FAILED
            call.failure_code = RunCallFailure(event.failure_code) if event.failure_code in FAILURE_MESSAGES else None
            call.failure_reason = call_failure_message(event.failure_code)
    return {run_id: list(calls.values()) for run_id, calls in grouped.items()}


async def list_run_model_calls(db: AsyncSession, run: AgentRun, after: int, limit: int) -> RunModelCallPage:
    event = AgentRunEvent
    latest_seq = await get_event_seq(db, run.id)
    scoped = select(event.sequence, event.create_time, event.details).where(event.run_id == run.id, event.sequence > after, event.sequence <= latest_seq)
    starts_query = scoped.where(event.event_type == RunEventType.MODEL_ATTEMPT_STARTED).order_by(event.sequence).limit(limit + 1)
    starts = (await db.execute(starts_query)).all()
    if not starts:
        return RunModelCallPage(items=[], model_call_count=run.model_call_count, next_after=None)
    has_more = len(starts) > limit
    end = starts[-1].sequence - 1 if has_more else latest_seq
    ends_query = scoped.where(event.event_type == RunEventType.MODEL_ATTEMPT_FINISHED, event.sequence > starts[0].sequence, event.sequence <= end)
    ends = (await db.execute(ends_query)).all()
    finished = {(row.details or {}).get("attempt_sequence"): row for row in ends}
    claim_sequence = None
    if run.state == RunState.RUNNING and run.lease_expires_at and run.lease_expires_at > shanghai_now(naive=True):
        lease_scope = (event.run_id == run.id, event.event_type == RunEventType.STATE, event.state == RunState.RUNNING, event.sequence <= latest_seq)
        claim_sequence = await db.scalar(select(event.sequence).where(*lease_scope).order_by(event.sequence.desc()).limit(1))
    items = []
    for start in starts[:limit]:
        finish = finished.get(start.sequence)
        trace = (finish.details or {}).get("trace", {}) if finish else {}
        running = not finish and not has_more and start == starts[-1] and claim_sequence is not None and claim_sequence < start.sequence
        fallback_status = RunModelAttemptStatus.RUNNING if running else RunModelAttemptStatus.UNKNOWN
        item = RunModelCallOut(
            sequence=start.sequence,
            model_id=run.model_id,
            operation=(start.details or {}).get("trace", {}).get("operation"),
            started_at=start.create_time,
            finished_at=finish.create_time if finish else None,
            status=trace.get("status", fallback_status),
            elapsed_ms=trace.get("elapsed_ms"),
            total_tokens=trace.get("total_tokens"),
            input_tokens=trace.get("input_tokens"),
            output_tokens=trace.get("output_tokens"),
            failure_code=trace.get("failure_code"),
            upstream_status_code=trace.get("upstream_status_code"),
        )
        items.append(item)
    return RunModelCallPage(items=items, model_call_count=run.model_call_count, next_after=items[-1].sequence if has_more else None)


ACTIVE_EVENT_LIMIT = 256
ACTIVITY_EVENTS = (
    RunEventType.MODEL_ATTEMPT_STARTED,
    RunEventType.MODEL_ATTEMPT_RESPONDING,
    RunEventType.MODEL_ATTEMPT_FINISHED,
    RunEventType.TOOL_STARTED,
    RunEventType.TOOL_COMPLETED,
    RunEventType.TOOL_FAILED,
)


async def _active_phase(db: AsyncSession, run: AgentRun, since_sequence: int, through_sequence: int) -> tuple[RunDiagnosticPhase, datetime | None]:
    event = AgentRunEvent
    rows = (
        await db.execute(
            select(event.sequence, event.event_type, event.create_time, event.tool_call_id, event.details)
            .where(event.run_id == run.id, event.sequence > since_sequence, event.sequence <= through_sequence, event.event_type.in_(ACTIVITY_EVENTS))
            .order_by(event.sequence.desc())
            .limit(ACTIVE_EVENT_LIMIT + 1),
        )
    ).all()
    if len(rows) > ACTIVE_EVENT_LIMIT:
        return RunDiagnosticPhase.UNKNOWN, None

    model: dict[int, tuple[RunDiagnosticPhase, datetime]] = {}
    tools: dict[str, datetime] = {}
    for sequence, event_type, created, call_id, details in reversed(rows):
        if event_type == RunEventType.MODEL_ATTEMPT_STARTED:
            model[sequence] = (RunDiagnosticPhase.WAITING_FOR_MODEL, created)
        elif event_type in (RunEventType.MODEL_ATTEMPT_RESPONDING, RunEventType.MODEL_ATTEMPT_FINISHED):
            attempt = (details or {}).get("attempt_sequence")
            if type(attempt) is not int or attempt not in model:
                continue
            if event_type == RunEventType.MODEL_ATTEMPT_FINISHED:
                del model[attempt]
            else:
                model[attempt] = (RunDiagnosticPhase.MODEL_RESPONDING, created)
        elif call_id:
            if event_type == RunEventType.TOOL_STARTED:
                tools.setdefault(call_id, created)
            else:
                tools.pop(call_id, None)

    if len(model) == 1 and not tools:
        return next(iter(model.values()))
    if tools and not model:
        return RunDiagnosticPhase.EXECUTING_TOOL, min(tools.values())
    return RunDiagnosticPhase.UNKNOWN, None


async def read_run_diagnostics(
    db: AsyncSession,
    run: AgentRun,
    *,
    now: datetime | None = None,
    through_sequence: int | None = None,
) -> RunDiagnosticsOut:
    observed = shanghai_datetime(now) if now is not None else shanghai_now()
    latest_seq = await get_event_seq(db, run.id) if through_sequence is None else through_sequence
    event = AgentRunEvent
    state_events = select(event.sequence, event.state, event.create_time).where(
        event.run_id == run.id,
        event.event_type == RunEventType.STATE,
        event.sequence <= latest_seq,
    )
    latest_states = (await db.execute(state_events.order_by(event.sequence.desc()).limit(2))).all()
    latest = latest_states[0] if latest_states and latest_states[0].state == run.state else None
    first_claim = await db.scalar(state_events.with_only_columns(event.create_time).where(event.state == RunState.RUNNING).order_by(event.sequence).limit(1))
    expires = shanghai_datetime(run.lease_expires_at)
    expired_lease = expires is not None and expires <= observed
    reason = None
    started = latest.create_time if latest else None
    wait_ended = first_claim

    if run.state in TERMINAL_STATES:
        phase = RunDiagnosticPhase.TERMINAL
        if wait_ended is None and latest and len(latest_states) == 2 and latest_states[1].state == RunState.QUEUED:
            wait_ended = started
    elif run.state == RunState.CANCEL_REQUESTED:
        phase = RunDiagnosticPhase.CANCELLING
        reason = RunDiagnosticReason.LEASE_EXPIRED if expired_lease else None
    elif run.state == RunState.INTERRUPTED:
        phase = RunDiagnosticPhase.INTERRUPTED
    elif run.state == RunState.QUEUED:
        phase = RunDiagnosticPhase.QUEUED
        started = run.create_time
        wait_ended = observed
        if run.queue_expires_at is not None and shanghai_datetime(run.queue_expires_at) <= observed:
            reason = RunDiagnosticReason.QUEUE_DEADLINE_REACHED
    elif run.state == RunState.RUNNING and expired_lease:
        phase = RunDiagnosticPhase.EXECUTOR_LEASE_EXPIRED
        reason = RunDiagnosticReason.LEASE_EXPIRED
        started = expires
    elif run.state == RunState.RUNNING and expires is not None and latest:
        phase, started = await _active_phase(db, run, latest.sequence, latest_seq)
    else:
        phase, started = RunDiagnosticPhase.UNKNOWN, None

    if phase == RunDiagnosticPhase.UNKNOWN:
        reason = RunDiagnosticReason.INSUFFICIENT_EVIDENCE
    waited = None
    if wait_ended is not None:
        waited = max(0, (shanghai_datetime(wait_ended) - shanghai_datetime(run.create_time)) // timedelta(milliseconds=1))
    return RunDiagnosticsOut(phase=phase, reason_code=reason, observed_at=observed, phase_started_at=shanghai_datetime(started), queue_wait_ms=waited)


async def list_platform_runs(
    db: AsyncSession,
    actor_id: int,
    window: PlatformRunWindow,
    state: RunState | None,
    page: int,
    size: int,
    through: int | None,
) -> PlatformRunPage:
    run = AgentRun
    now_ms = int(shanghai_now().timestamp() * 1000)
    through = min(through, now_ms) if through is not None else now_ms
    observed = datetime.fromtimestamp(through / 1000, TZ)
    started = observed - timedelta(days=1 if window == PlatformRunWindow.DAY else 7)
    scope = (run.is_deleted == 0, run.create_time >= started, run.create_time <= observed)
    complete = run.state == RunState.COMPLETED
    eligible = run.state.in_((RunState.COMPLETED, RunState.FAILED, RunState.TIMED_OUT))
    selected = run.state == state if state else True
    totals_query = select(
        func.count(),
        func.coalesce(func.sum(case((complete, 1), else_=0)), 0),
        func.coalesce(func.sum(case((eligible, 1), else_=0)), 0),
        func.sum(case((run.reported_total_tokens > 0, run.reported_total_tokens))),
        func.coalesce(func.sum(case((selected, 1), else_=0)), 0),
    ).where(*scope)
    count, successes, sample, tokens, total = (await db.execute(totals_query)).one()
    query = select(run.id, run.state, run.create_time, run.owner_id).where(*scope)
    if state is not None:
        query = query.where(run.state == state)
    rows = (await db.execute(query.order_by(run.create_time.desc(), run.id.desc()).offset((page - 1) * size).limit(size))).all()
    return PlatformRunPage(
        window_started_at=started,
        window_ended_at=observed,
        through=through,
        page=page,
        page_size=size,
        total=total,
        totals=PlatformRunTotals(runs=count, successes=successes, eligible=sample, reported_tokens=tokens),
        items=[PlatformRunOut(id=row.id, state=row.state, create_time=row.create_time, owned=row.owner_id == actor_id) for row in rows],
    )


async def load_run_presentation(db: AsyncSession, owner_id: int, run_ids: list[str]) -> dict:
    if not run_ids:
        return {}
    runs = (await db.scalars(select(AgentRun).where(AgentRun.owner_id == owner_id, AgentRun.id.in_(run_ids)))).all()
    result = {}
    parts = {run.id: [] for run in runs}
    completed = {}
    text_parts = {run.id: [] for run in runs if run.state in {RunState.FAILED, RunState.TIMED_OUT, RunState.CANCELLED}}
    if not runs:
        return result
    events = (
        await db.execute(
            select(AgentRunEvent.run_id, AgentRunEvent.event_type, AgentRunEvent.state, AgentRunEvent.content, AgentRunEvent.create_time)
            .where(
                AgentRunEvent.run_id.in_(parts),
                or_(
                    AgentRunEvent.event_type.in_([RunEventType.STATE, RunEventType.REASONING_DELTA]),
                    and_(
                        AgentRunEvent.run_id.in_(text_parts),
                        AgentRunEvent.event_type.in_([RunEventType.TEXT_DELTA, RunEventType.MODEL_STARTED, RunEventType.TOOL_STARTED]),
                    ),
                ),
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.sequence),
        )
    ).all()
    for event in events:
        if event.event_type == RunEventType.REASONING_DELTA:
            parts[event.run_id].append(event.content or "")
        elif event.event_type in (RunEventType.MODEL_STARTED, RunEventType.TOOL_STARTED):
            if event.run_id in text_parts:
                text_parts[event.run_id].clear()
        elif event.event_type == RunEventType.TEXT_DELTA:
            if event.run_id in text_parts:
                text_parts[event.run_id].append(event.content or "")
        elif event.state in TERMINAL_STATES:
            completed.setdefault(event.run_id, event.create_time)
    for run in runs:
        finished = completed.get(run.id)
        elapsed = max(0, int((finished - run.create_time).total_seconds() * 1000)) if finished is not None else None
        result[run.id] = {
            "reasoning_content": "".join(parts[run.id]) if run.agent_thinking_mode != ModelThinkingMode.DISABLED else "",
            "partial_content": "".join(text_parts.get(run.id, [])),
            "run_state": run.state,
            "failure_code": run.failure_code,
            "metrics": RunMetricsOut(
                elapsed_ms=elapsed,
                total_tokens=run.reported_total_tokens or None,
                context_budget=run.context_budget,
                prompt_version=run.prompt_version,
            ).model_dump(mode="json", exclude_none=False, exclude={key for key in ("prompt_version", "context_budget") if getattr(run, key) is None}),
        }
    return result


async def list_user_runs(
    db: AsyncSession,
    owner_id: int,
    *,
    session_id: str | None = None,
    state: RunState | None = None,
    include_subagents: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> RunPageOut:
    """分页列出当前用户的全局运行记录。"""
    conditions = [AgentRun.owner_id == owner_id, AgentRun.is_deleted == 0]
    if session_id:
        conditions.append(AgentRun.session_id == session_id)
    if state is not None:
        conditions.append(AgentRun.state == state)
    if not include_subagents:
        conditions.append(AgentRun.parent_run_id.is_(None))
    total = await db.scalar(select(func.count()).select_from(AgentRun).where(*conditions))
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
    run_ids = [item.id for item in runs]
    seqs = await get_event_seqs(db, run_ids)
    pending: dict[str, tuple[str, str]] = {}
    if run_ids:
        rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == "pending")
                .order_by(RunInterrupt.create_time.desc())
            )
        ).all()
        for rid, iid, kind in rows:
            pending.setdefault(rid, (iid, kind))
    return RunPageOut(
        items=[
            RunOut.from_run(
                item,
                seqs.get(item.id, 0),
                interrupt_kind=pending[item.id][1] if item.id in pending else None,
                pending_interrupt_id=pending[item.id][0] if item.id in pending else None,
            )
            for item in runs
        ],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def read_run_detail(db: AsyncSession, run: AgentRun) -> RunDetailOut:
    """组装运行详情、挂起中断概要与实时诊断快照（零路由层 SQL）。"""
    event_seq = await get_event_seq(db, run.id)
    interrupt_kind = None
    pending_interrupt_id = None
    if run.state == RunState.INTERRUPTED:
        row = (
            await db.execute(
                select(RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id == run.id, RunInterrupt.state == "pending")
                .order_by(RunInterrupt.create_time.desc())
                .limit(1)
            )
        ).first()
        if row is not None:
            pending_interrupt_id, interrupt_kind = row[0], row[1]
    base = RunOut.from_run(
        run,
        event_seq,
        interrupt_kind=interrupt_kind,
        pending_interrupt_id=pending_interrupt_id,
    )
    diagnostics = await read_run_diagnostics(db, run, through_sequence=event_seq)
    return RunDetailOut(**base.model_dump(), diagnostics=diagnostics)


def read_run_snapshot(run: AgentRun) -> RunSnapshotOut:
    """读取本次运行冻结的不可变配置与系统指令快照。"""
    return RunSnapshotOut(
        run_id=run.id,
        agent_id=run.agent_id,
        agent_config_version=run.agent_config_version,
        prompt_version=run.prompt_version,
        system_prompt=run.agent_system_prompt,
        model_id=run.model_id,
        thinking_mode=ModelThinkingMode(run.agent_thinking_mode),
        builtin_capabilities=list(run.agent_builtin_capabilities or ()),
        created_at=run.create_time,
    )


async def list_run_children_with_interrupts(db: AsyncSession, run: AgentRun, owner_id: int) -> list[RunOut]:
    """查询主运行委派的子代理运行列表及各自挂起中断状态。"""
    children = await list_child_runs(db, run.id, owner_id)
    child_ids = [item.id for item in children]
    seqs = await get_event_seqs(db, child_ids)
    pending: dict[str, tuple[str, str]] = {}
    if child_ids:
        rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(child_ids), RunInterrupt.state == "pending")
                .order_by(RunInterrupt.create_time.desc())
            )
        ).all()
        for rid, iid, kind in rows:
            pending.setdefault(rid, (iid, kind))
    return [
        RunOut.from_run(
            item,
            seqs.get(item.id, 0),
            interrupt_kind=pending[item.id][1] if item.id in pending else None,
            pending_interrupt_id=pending[item.id][0] if item.id in pending else None,
        )
        for item in children
    ]


async def list_run_spans(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    *,
    kind: str | None = None,
    cursor: int = 0,
    limit: int = 50,
) -> RunSpanPageOut:
    """聚合本轮模型调用、工具/MCP/技能调用与委派子代理为统一执行追踪 Span 时间线。"""
    spans: list[RunSpanOut] = []
    if kind in (None, "model"):
        model_page = await list_run_model_calls(db, run, 0, 500)
        for attempt in model_page.items:
            spans.append(
                RunSpanOut(
                    span_id=f"model:{attempt.sequence}",
                    kind="model",
                    name=str(attempt.operation or "chat"),
                    status=str(attempt.status),
                    sequence=attempt.sequence,
                    started_at=attempt.started_at,
                    finished_at=attempt.finished_at,
                    elapsed_ms=attempt.elapsed_ms,
                    model_id=attempt.model_id,
                    operation=attempt.operation,
                    input_tokens=attempt.input_tokens,
                    output_tokens=attempt.output_tokens,
                    total_tokens=attempt.total_tokens,
                    upstream_status_code=attempt.upstream_status_code,
                    failure_code=attempt.failure_code,
                )
            )
    if kind in (None, "tool", "mcp", "skill", "plan"):
        calls_by_run = await load_run_calls(db, owner_id, [run.id])
        for call in calls_by_run.get(run.id, []):
            call_kind = str(call.kind)
            if kind is not None and call_kind != kind:
                continue
            spans.append(
                RunSpanOut(
                    span_id=f"call:{call.call_id}",
                    kind=call_kind,  # type: ignore[arg-type]
                    name=call.name,
                    status=str(call.status),
                    sequence=call.sequence,
                    started_at=call.started_at,
                    finished_at=call.finished_at,
                    elapsed_ms=call.elapsed_ms,
                    task_id=call.task_id,
                    failure_code=str(call.failure_code) if call.failure_code else None,
                    failure_reason=call.failure_reason,
                )
            )
    if kind in (None, "subagent"):
        children = await list_child_runs(db, run.id, owner_id)
        for idx, child in enumerate(children, start=1):
            elapsed = (
                max(0, int((child.finished_at - child.create_time).total_seconds() * 1000))
                if child.finished_at is not None
                else None
            )
            spans.append(
                RunSpanOut(
                    span_id=f"subagent:{child.id}",
                    kind="subagent",
                    name=child.display_name or f"subagent-{idx}",
                    status=str(child.state),
                    sequence=10_000_000 + idx,
                    started_at=child.create_time,
                    finished_at=child.finished_at,
                    elapsed_ms=elapsed,
                    model_id=child.model_id,
                    total_tokens=child.reported_total_tokens or None,
                    child_run_id=child.id,
                    failure_code=child.failure_code,
                )
            )
    spans.sort(key=lambda item: (item.sequence, item.span_id))
    filtered = [item for item in spans if item.sequence > cursor]
    has_more = len(filtered) > limit
    page_items = filtered[:limit]
    next_cursor = str(page_items[-1].sequence) if has_more and page_items else None
    return RunSpanPageOut(
        items=page_items,
        next_cursor=next_cursor,
        has_more=has_more,
        model_call_count=run.model_call_count,
    )


async def list_run_interrupts(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    state: str | None = None,
) -> list[RunInterrupt]:
    """按创建时间正序列出指定 Run 的全部或按状态筛选的中断记录。"""
    statement = select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.owner_id == owner_id)
    if state is not None:
        statement = statement.where(RunInterrupt.state == state)
    return list((await db.scalars(statement.order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc()))).all())


async def get_run_interrupt_by_id(
    db: AsyncSession,
    run_id: str,
    interrupt_id: str,
    owner_id: int,
) -> RunInterrupt | None:
    return await db.scalar(
        select(RunInterrupt).where(
            RunInterrupt.id == interrupt_id,
            RunInterrupt.run_id == run_id,
            RunInterrupt.owner_id == owner_id,
        )
    )


async def list_run_events_page(
    db: AsyncSession,
    run: AgentRun,
    *,
    cursor: int = 0,
    limit: int = 200,
    through: int | None = None,
) -> RunEventPageOut:
    """游标分页读取指定 Run 的持久化事件快照。"""
    latest_seq = await get_event_seq(db, run.id)
    high_water = latest_seq if through is None else min(through, latest_seq)
    rows = list(
        (
            await db.scalars(
                select(AgentRunEvent)
                .where(
                    AgentRunEvent.run_id == run.id,
                    AgentRunEvent.sequence > cursor,
                    AgentRunEvent.sequence <= high_water,
                )
                .order_by(AgentRunEvent.sequence.asc())
                .limit(limit + 1)
            )
        ).all()
    )
    has_more = len(rows) > limit
    selected = rows[:limit]
    next_cursor = str(selected[-1].sequence) if has_more and selected else None
    return RunEventPageOut(
        items=[
            RunEventOut(
                sequence=ev.sequence,
                event_type=ev.event_type,
                state=ev.state,
                content=ev.content,
                tool_name=ev.tool_name,
                tool_call_id=ev.tool_call_id,
                artifact_id=ev.artifact_id,
                failure_code=ev.failure_code,
                details=ev.details,
                created_at=ev.create_time,
            )
            for ev in selected
        ],
        next_cursor=next_cursor,
        has_more=has_more,
        latest_sequence=latest_seq,
        through=high_water,
    )
