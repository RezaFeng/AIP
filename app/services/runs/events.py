from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ag_ui.core import EventType
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunCallFailure, RunCallKind, RunEventType, RunState
from app.core.enums.skill import SkillActivityPhase
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.schemas.task_list import TASK_LIST_TOOL_NAME
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences, get_owned_run

STANDARD_AG_UI_EVENT_TYPES: frozenset[str] = frozenset(item.value for item in EventType)


@dataclass(frozen=True, slots=True)
class RunningEventDraft:
    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None


def resolve_public_call_identity(tool_name: str | None, details: dict | None = None) -> tuple[RunCallKind, str]:
    meta = details or {}
    recorded_kind = meta.get("call_kind")
    kind = RunCallKind(recorded_kind) if recorded_kind in set(RunCallKind) else RunCallKind.TOOL
    recorded_name = meta.get("display_name")
    name = recorded_name if isinstance(recorded_name, str) and recorded_name else (tool_name or "未命名工具")
    return kind, name


async def replay_events(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    after: int = 0,
    limit: int = 100,
    through: int | None = None,
) -> list[AgentRunEvent]:
    if after < 0 or not 1 <= limit <= 200 or (through is not None and through < 0):
        raise ValueError("无效的事件游标或数量")
    await get_owned_run(db, run_id, owner_id)
    statement = select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence > after)
    if through is not None:
        statement = statement.where(AgentRunEvent.sequence <= through)
    return list((await db.scalars(statement.order_by(AgentRunEvent.sequence).limit(limit))).all())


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
    statement = select(AgentRunEvent).where(
        AgentRunEvent.run_id == run_id,
        AgentRunEvent.sequence > after,
        AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
    )
    if through is not None:
        statement = statement.where(AgentRunEvent.sequence <= through)
    return list((await db.scalars(statement.order_by(AgentRunEvent.sequence).limit(limit))).all())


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


async def append_text_delta(db: AsyncSession, run_id: str, lease_token: str, content: str) -> AgentRunEvent:
    if not content or len(content) > 2048:
        raise ValueError("文本片段为空或超过长度限制")
    return await append_running_event(db, run_id, lease_token, RunEventType.TEXT_DELTA, content=content)


async def append_reasoning_delta(db: AsyncSession, run_id: str, lease_token: str, content: str) -> AgentRunEvent:
    if not content or len(content) > 2048:
        raise ValueError("思考片段为空或超过长度限制")
    return await append_running_event(db, run_id, lease_token, RunEventType.REASONING_DELTA, content=content)


async def append_tool_event(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    event_type: str,
    tool_call_id: str,
    tool_name: str,
    *,
    failure_code: RunCallFailure | None = None,
    skill_phase: SkillActivityPhase | None = None,
    call_kind: RunCallKind | None = None,
    display_name: str | None = None,
    task_id: str | None = None,
    action_summary: str | None = None,
    input_preview: str | None = None,
    input_truncated: bool = False,
    output_preview: str | None = None,
    output_truncated: bool = False,
    result_artifact_id: str | None = None,
    ts_ms: int | None = None,
) -> AgentRunEvent:
    if event_type not in {RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED}:
        raise ValueError("不允许的工具事件类型")
    if len(tool_call_id) != 36 or not tool_name or len(tool_name) > 128:
        raise ValueError("无效的工具调用关联 ID 或工具名称")
    if failure_code is not None and (event_type != RunEventType.TOOL_FAILED or failure_code not in set(RunCallFailure)):
        raise ValueError("不允许的工具失败原因")
    if skill_phase is not None and skill_phase not in set(SkillActivityPhase):
        raise ValueError("无效的技能公开阶段")
    if call_kind is not None and call_kind not in set(RunCallKind) or display_name is not None and not 1 <= len(display_name) <= 512:
        raise ValueError("无效的工具公开类型或名称")
    if task_id is not None and not 1 <= len(task_id) <= 32:
        raise ValueError("无效的工具步骤标识")
    if result_artifact_id is not None and not 1 <= len(result_artifact_id) <= 36:
        raise ValueError("无效的工具结果产物标识")
    details: dict | None = None
    if any(
        val is not None and val != ""
        for val in (skill_phase, call_kind, display_name, task_id, action_summary, input_preview, output_preview, result_artifact_id, ts_ms)
    ):
        details = {"version": 1, "skill_phase": skill_phase, "call_kind": call_kind, "display_name": display_name}
        if task_id is not None:
            details["task_id"] = task_id
        if action_summary:
            details["action_summary"] = action_summary[:256]
        if input_preview:
            details["input_preview"] = input_preview[:4096]
            if input_truncated:
                details["input_truncated"] = True
        if output_preview:
            details["output_preview"] = output_preview[:4096]
            if output_truncated:
                details["output_truncated"] = True
        if result_artifact_id:
            details["result_artifact_id"] = result_artifact_id
        if ts_ms is not None:
            details["ts_ms"] = ts_ms
    return await append_running_event(
        db,
        run_id,
        lease_token,
        event_type,
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        failure_code=failure_code,
        details=details,
    )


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
        tool_name=TASK_LIST_TOOL_NAME,
        details=snapshot,
    )
