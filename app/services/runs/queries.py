import re
from datetime import datetime, timedelta
from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import (
    PlatformRunWindow,
    RunCallFailure,
    RunCallKind,
    RunCallStatus,
    RunDiagnosticPhase,
    RunDiagnosticReason,
    RunEventType,
    RunModelAttemptStatus,
    RunState,
)
from app.models.base import TZ, shanghai_datetime, shanghai_now
from app.models.mcp import RunMcpTool
from app.models.run import AgentRun, AgentRunEvent
from app.models.skill import RunSkill, Skill, SkillScript
from app.models.tool import RunTool, UserTool
from app.schemas.agent_session import SessionMetricsOut
from app.schemas.ask_user import ASK_USER_TOOL_NAME
from app.schemas.run import (
    PlatformRunOut,
    PlatformRunPage,
    PlatformRunTotals,
    RunCallOut,
    RunDiagnosticsOut,
    RunMetricsOut,
    RunModelCallOut,
    RunModelCallPage,
)
from app.schemas.task_list import TASK_LIST_TOOL_NAME
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.runs.lifecycle import TERMINAL_STATES, get_event_seq
from app.services.tools.definitions import model_tool_name, tool_display_name
from app.services.tools.failures import FAILURE_MESSAGES, call_failure_message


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
    script_names = {}
    managed = (
        await db.execute(
            select(RunTool, UserTool, SkillScript, Skill, RunSkill.skill_version)
            .join(
                UserTool,
                UserTool.id == RunTool.tool_id,
            )
            .join(
                SkillScript,
                and_(SkillScript.tool_id == RunTool.tool_id, SkillScript.package_hash == RunTool.content_hash),
            )
            .join(
                Skill,
                Skill.id == SkillScript.skill_id,
            )
            .join(
                RunSkill,
                and_(RunSkill.run_id == RunTool.run_id, RunSkill.skill_id == Skill.id),
            )
            .where(RunTool.run_id.in_(run_ids)),
        )
    ).all()
    for fixed, tool, binding, skill, version in managed:
        visible = not skill.is_deleted and skill.enabled and (skill.owner_id == owner_id or skill.visibility == Visibility.PUBLIC)
        script_names[(fixed.run_id, model_tool_name(tool))] = f"{skill.name}@v{version} / {binding.path}" if visible else "Skill 脚本（已不可用）"
    user_tools = (await db.execute(select(RunTool.run_id, UserTool).join(UserTool, UserTool.id == RunTool.tool_id).where(RunTool.run_id.in_(run_ids)))).all()
    mcp_rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id.in_(run_ids)))).all())
    mcp_names = {(row.run_id, mcp_model_tool_name(row.connection_id, row.remote_name)) for row in mcp_rows}
    tool_names = {(run_id, model_tool_name(tool)): tool_display_name(tool) for run_id, tool in user_tools}
    for row in mcp_rows:
        tool_names[(row.run_id, mcp_model_tool_name(row.connection_id, row.remote_name))] = row.display_name
    grouped: dict[str, dict[str, RunCallOut]] = {}
    for event, run_state in rows:
        calls = grouped.setdefault(event.run_id, {})
        call = calls.get(event.tool_call_id)
        details = event.details or {}
        event_task_id = details.get("task_id") if isinstance(details.get("task_id"), str) and details.get("task_id") else None
        if call is None:
            tool_name = event.tool_name or "未命名工具"
            if tool_name.startswith("skill:"):
                kind, name = RunCallKind.SKILL, tool_name.removeprefix("skill:")
            elif tool_name == TASK_LIST_TOOL_NAME or details.get("call_kind") == RunCallKind.PLAN:
                kind, name = RunCallKind.PLAN, details.get("display_name") or "任务规划"
            elif tool_name == ASK_USER_TOOL_NAME:
                kind, name = RunCallKind.TOOL, details.get("display_name") or "向用户确认"
            elif tool_name == "execute_python":
                kind, name = RunCallKind.TOOL, details.get("display_name") or "Python 代码执行"
            else:
                kind, name = (
                    RunCallKind.TOOL,
                    script_names.get((event.run_id, tool_name), tool_names.get((event.run_id, tool_name), re.sub(r"^user_tool_\d+_", "", tool_name))),
                )
            recorded_name = details.get("display_name")
            recorded_kind = details.get("call_kind")
            if (
                recorded_kind in (RunCallKind.TOOL, RunCallKind.MCP)
                and (tool_name.startswith("user_tool_") or tool_name.startswith("mcp_"))
                and (event.run_id, tool_name) not in script_names
                and isinstance(recorded_name, str)
                and recorded_name
            ):
                name = recorded_name
                kind = RunCallKind(recorded_kind)
            if (event.run_id, tool_name) in mcp_names:
                kind = RunCallKind.MCP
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
        size=size,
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


async def load_session_metrics(db: AsyncSession, owner_id: int, agent_id: int, session_id: str) -> SessionMetricsOut:
    finished = (
        select(AgentRunEvent.run_id, func.min(AgentRunEvent.create_time).label("finished_at"))
        .join(AgentRun, AgentRun.id == AgentRunEvent.run_id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.agent_id == agent_id,
            AgentRun.session_id == session_id,
            AgentRunEvent.event_type == RunEventType.STATE,
            AgentRunEvent.state.in_(TERMINAL_STATES),
        )
        .group_by(AgentRunEvent.run_id)
        .subquery()
    )
    rows = (
        await db.execute(
            select(AgentRun.state, AgentRun.create_time, AgentRun.reported_total_tokens, finished.c.finished_at)
            .outerjoin(finished, finished.c.run_id == AgentRun.id)
            .where(AgentRun.owner_id == owner_id, AgentRun.agent_id == agent_id, AgentRun.session_id == session_id),
        )
    ).all()
    now = shanghai_now()
    elapsed = tokens = active = missing = 0
    for row in rows:
        tokens += row.reported_total_tokens or 0
        if row.state not in TERMINAL_STATES:
            active += 1
            end = now.replace(tzinfo=None)
        elif row.finished_at is not None:
            end = row.finished_at
        else:
            missing += 1
            continue
        elapsed += max(0, int((end - row.create_time).total_seconds() * 1000))
    return SessionMetricsOut(
        run_count=len(rows),
        active_run_count=active,
        elapsed_ms=elapsed,
        total_tokens=tokens if tokens or not rows else None,
        missing_duration_runs=missing,
        calculated_at=now,
    )
