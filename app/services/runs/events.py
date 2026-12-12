from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ag_ui.core import EventType
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunEventType, RunState
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences

STANDARD_AG_UI_EVENT_TYPES: frozenset[str] = frozenset(item.value for item in EventType)


@dataclass(frozen=True, slots=True)
class RunningEventDraft:
    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None


async def count_ag_ui_events(db: AsyncSession, run_id: str) -> int:
    total = await db.scalar(
        select(func.count())
        .select_from(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
        )
    )
    return int(total or 0)


async def count_ag_ui_events_batch(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEvent.run_id, func.count())
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .group_by(AgentRunEvent.run_id)
        )
    ).all()
    return {rid: int(cnt) for rid, cnt in rows}


async def replay_ag_ui_events(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
    limit: int = 200,
    through: int | None = None,
) -> list[AgentRunEvent]:
    if after < 0 or not 1 <= limit <= 500 or (through is not None and through < 0):
        raise ValueError("无效的 AG-UI 事件游标或数量")
    if through is not None:
        if through <= after:
            return []
        limit = min(limit, through - after)
    statement = (
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
        )
        .order_by(AgentRunEvent.sequence)
        .offset(after)
        .limit(limit)
    )
    return list((await db.scalars(statement)).all())


async def replay_published_artifact_events(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
) -> list[AgentRunEvent]:
    """查询指定运行在游标之后已发布的交付产物事件（驱动 SSE y-point.resource / y-point.subagent-resource）。"""
    statement = (
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.sequence > after,
            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
        )
        .order_by(AgentRunEvent.sequence)
    )
    return list((await db.scalars(statement)).all())


async def append_running_events(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    items: Sequence[RunningEventDraft],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    if not items:
        return []
    now = shanghai_now(naive=True)
    states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if allow_cancel_requested else (RunState.RUNNING,)
    active_run_id = await db.scalar(
        select(AgentRun.id).where(
            AgentRun.id == run_id,
            AgentRun.state.in_(states),
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
        ),
    )
    if active_run_id is None:
        raise RunConflictError("执行器租约已失效")
    start_seq = await allocate_event_sequences(db, run_id, len(items))
    events = [
        AgentRunEvent(
            run_id=run_id,
            sequence=start_seq + offset,
            protocol_version=1,
            event_type=item.event_type,
            state=RunState.RUNNING,
            content=item.content,
            details=item.details,
            tool_call_id=item.tool_call_id,
            tool_name=item.tool_name,
            failure_code=item.failure_code,
        )
        for offset, item in enumerate(items)
    ]
    db.add_all(events)
    await db.flush()
    return events


async def append_running_event(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    event_type: str,
    *,
    content: str | None = None,
    tool_call_id: str | None = None,
    tool_name: str | None = None,
    failure_code: str | None = None,
    details: dict | None = None,
    allow_cancel_requested: bool = False,
) -> AgentRunEvent:
    events = await append_running_events(
        db,
        run_id,
        lease_token,
        [
            RunningEventDraft(
                event_type=event_type,
                content=content,
                tool_call_id=tool_call_id,
                tool_name=tool_name,
                failure_code=failure_code,
                details=details,
            ),
        ],
        allow_cancel_requested=allow_cancel_requested,
    )
    return events[0]


def _ag_ui_draft(event: Mapping[str, Any]) -> RunningEventDraft:
    ev_dict = dict(event)
    ev_type = str(ev_dict.get("type") or "")
    delta = ev_dict.get("delta") if isinstance(ev_dict.get("delta"), str) else None
    raw_call_id = ev_dict.get("toolCallId")
    tool_call_id = raw_call_id[:36] if isinstance(raw_call_id, str) and raw_call_id else None
    raw_name = ev_dict.get("toolCallName")
    tool_name = raw_name[:128] if isinstance(raw_name, str) and raw_name else None
    raw_code = ev_dict.get("code")
    failure_code = raw_code[:32] if isinstance(raw_code, str) and raw_code else None
    return RunningEventDraft(
        event_type=ev_type,
        content=delta,
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        failure_code=failure_code,
        details=ev_dict,
    )


async def append_ag_ui_events(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    events: Sequence[Mapping[str, Any]],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    """在持有有效执行租约时批量持久化标准 AG-UI 1.0 事件行。"""
    if not events:
        return []
    return await append_running_events(
        db,
        run_id,
        lease_token,
        [_ag_ui_draft(ev) for ev in events],
        allow_cancel_requested=allow_cancel_requested,
    )


async def append_system_ag_ui_events(
    db: AsyncSession,
    run: AgentRun,
    events: Sequence[Mapping[str, Any]],
) -> list[AgentRunEvent]:
    """在状态迁移事务内无租约限制地持久化标准 AG-UI 1.0 生命周期事件（如 INTERRUPTED/COMPLETED/CANCELLED/ERROR）。"""
    if not events:
        return []
    start_seq = await allocate_event_sequences(db, run.id, len(events))
    rows: list[AgentRunEvent] = []
    for offset, ev in enumerate(events):
        draft = _ag_ui_draft(ev)
        rows.append(
            AgentRunEvent(
                run_id=run.id,
                sequence=start_seq + offset,
                protocol_version=1,
                event_type=draft.event_type,
                state=run.state,
                content=draft.content,
                details=draft.details,
                tool_call_id=draft.tool_call_id,
                tool_name=draft.tool_name,
                failure_code=draft.failure_code or run.failure_code,
            )
        )
    db.add_all(rows)
    await db.flush()
    return rows


async def persist_run_task_list(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    snapshot: dict,
    *,
    tool_call_id: str | None = None,
) -> AgentRunEvent:
    now = shanghai_now(naive=True)
    result = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == run_id,
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
        )
        .values(task_list=snapshot)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    return await append_running_event(
        db,
        run_id,
        lease_token,
        RunEventType.TASK_LIST_UPDATED,
        tool_call_id=tool_call_id,
        tool_name="write_plan",
        details=snapshot,
    )
