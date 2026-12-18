from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ag_ui.core import EventType
from sqlalchemy import case, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunEventType, RunState
from app.models.run import AgentRun, AgentRunEvent
from app.services.runs.lifecycle import AttemptRef, RunConflictError, attempt_where_clauses, allocate_event_sequences

STANDARD_AG_UI_EVENT_TYPES: frozenset[str] = frozenset(item.value for item in EventType)


@dataclass(frozen=True, slots=True)
class RunningEventDraft:
    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None
    ag_ui_seq: int | None = None
    ag_ui_chunks: dict | None = None


def _expand_ag_ui_row(
    details: Mapping[str, Any] | None,
    ag_ui_seq: int | None,
    ag_ui_chunks: Mapping[str, Any] | None,
    *,
    running_cursor: int,
    after: int,
    through: int | None,
    max_frames: int | None,
    out: list[dict[str, Any]],
) -> int:
    """将单条持久化 AG-UI 事件行（普通行、折叠块或历史 NULL 行）展开为纯值帧字典，不修改 ORM 状态。"""
    if (
        isinstance(ag_ui_chunks, Mapping)
        and ag_ui_chunks.get("start") is not None
        and isinstance(ag_ui_chunks.get("lens"), list)
        and len(ag_ui_chunks["lens"]) > 0
    ):
        start_seq = int(ag_ui_chunks["start"])
        lens = [max(0, int(item)) for item in ag_ui_chunks["lens"]]
        end_seq = start_seq + len(lens) - 1
        next_cursor = max(running_cursor, int(ag_ui_seq) if ag_ui_seq is not None else end_seq)
        if end_seq <= after or (through is not None and start_seq > through):
            return next_cursor
        if not isinstance(details, Mapping):
            return next_cursor
        full_delta = str(details.get("delta") or "")
        first_idx = max(0, after + 1 - start_seq)
        offset = sum(lens[:first_idx])
        for idx in range(first_idx, len(lens)):
            seq = start_seq + idx
            if through is not None and seq > through:
                break
            if max_frames is not None and len(out) >= max_frames:
                break
            chunk_len = lens[idx]
            slice_text = full_delta[offset : offset + chunk_len]
            offset += chunk_len
            frame_event = dict(details)
            frame_event["delta"] = slice_text
            out.append({"sequence": seq, "event": frame_event})
        return next_cursor

    if ag_ui_seq is not None:
        seq = int(ag_ui_seq)
        if seq > after and (through is None or seq <= through) and (max_frames is None or len(out) < max_frames):
            if isinstance(details, Mapping):
                out.append({"sequence": seq, "event": dict(details)})
        return max(running_cursor, seq)

    seq = running_cursor + 1
    if seq > after and (through is None or seq <= through) and (max_frames is None or len(out) < max_frames):
        if isinstance(details, Mapping):
            out.append({"sequence": seq, "event": dict(details)})
    return seq


async def max_ag_ui_seq(db: AsyncSession, run_id: str) -> int:
    """查询指定运行已持久化 AG-UI 协议帧的最大连续序号（兼容 ag_ui_seq IS NULL 历史行）。"""
    max_seq, total_count, null_count = (
        await db.execute(
            select(
                func.max(AgentRunEvent.ag_ui_seq),
                func.count(),
                func.sum(case((AgentRunEvent.ag_ui_seq.is_(None), 1), else_=0)),
            ).where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
        )
    ).one()
    total = int(total_count or 0)
    if total == 0:
        return 0
    if max_seq is None:
        return total
    if not null_count:
        return int(max_seq)
    last_non_null_sequence = await db.scalar(
        select(func.max(AgentRunEvent.sequence)).where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            AgentRunEvent.ag_ui_seq.is_not(None),
        )
    )
    if last_non_null_sequence is None:
        return total
    trailing_nulls = await db.scalar(
        select(func.count())
        .select_from(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            AgentRunEvent.ag_ui_seq.is_(None),
            AgentRunEvent.sequence > last_non_null_sequence,
        )
    )
    return int(max_seq) + int(trailing_nulls or 0)


async def max_ag_ui_seqs_batch(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    """批量查询多个运行已持久化 AG-UI 协议帧的最大连续序号（兼容历史行）。"""
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(
                AgentRunEvent.run_id,
                func.max(AgentRunEvent.ag_ui_seq),
                func.count(),
                func.sum(case((AgentRunEvent.ag_ui_seq.is_(None), 1), else_=0)),
            )
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .group_by(AgentRunEvent.run_id)
        )
    ).all()
    result: dict[str, int] = {}
    mixed_ids: list[str] = []
    for rid, max_seq, total_count, null_count in rows:
        total = int(total_count or 0)
        if total == 0:
            result[rid] = 0
        elif max_seq is None:
            result[rid] = total
        elif not null_count:
            result[rid] = int(max_seq)
        else:
            mixed_ids.append(rid)
    for rid in mixed_ids:
        result[rid] = await max_ag_ui_seq(db, rid)
    return result


async def replay_ag_ui_frames(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
    limit: int = 200,
    through: int | None = None,
) -> list[dict[str, Any]]:
    """从持久化事件表中按游标展开严格连续（after+1, after+2, ...）的 AG-UI 纯值帧。"""
    if after < 0 or not 1 <= limit <= 500 or (through is not None and through < 0):
        raise ValueError("无效的 AG-UI 事件游标或数量")
    if through is not None:
        if through <= after:
            return []
        effective_limit = min(limit, through - after)
    else:
        effective_limit = limit

    has_legacy = (
        await db.scalar(
            select(AgentRunEvent.id)
            .where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                AgentRunEvent.ag_ui_seq.is_(None),
            )
            .limit(1)
        )
    ) is not None

    frames: list[dict[str, Any]] = []
    if not has_legacy:
        rows = (
            await db.execute(
                select(
                    AgentRunEvent.details,
                    AgentRunEvent.ag_ui_seq,
                    AgentRunEvent.ag_ui_chunks,
                )
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                    AgentRunEvent.ag_ui_seq > after,
                )
                .order_by(AgentRunEvent.ag_ui_seq.asc(), AgentRunEvent.sequence.asc())
                .limit(effective_limit)
            )
        ).all()
        cursor = after
        for details, ag_ui_seq, ag_ui_chunks in rows:
            cursor = _expand_ag_ui_row(
                details,
                ag_ui_seq,
                ag_ui_chunks,
                running_cursor=cursor,
                after=after,
                through=through,
                max_frames=effective_limit,
                out=frames,
            )
            if len(frames) >= effective_limit:
                break
        return frames

    has_modern = (
        await db.scalar(
            select(AgentRunEvent.id)
            .where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                AgentRunEvent.ag_ui_seq.is_not(None),
            )
            .limit(1)
        )
    ) is not None
    if not has_modern:
        rows = (
            await db.execute(
                select(
                    AgentRunEvent.details,
                    AgentRunEvent.ag_ui_seq,
                    AgentRunEvent.ag_ui_chunks,
                )
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                )
                .order_by(AgentRunEvent.sequence.asc())
                .offset(after)
                .limit(effective_limit)
            )
        ).all()
        cursor = after
        for details, ag_ui_seq, ag_ui_chunks in rows:
            cursor = _expand_ag_ui_row(
                details,
                ag_ui_seq,
                ag_ui_chunks,
                running_cursor=cursor,
                after=after,
                through=through,
                max_frames=effective_limit,
                out=frames,
            )
            if len(frames) >= effective_limit:
                break
        return frames

    rows = (
        await db.execute(
            select(
                AgentRunEvent.details,
                AgentRunEvent.ag_ui_seq,
                AgentRunEvent.ag_ui_chunks,
            )
            .where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .order_by(AgentRunEvent.sequence.asc())
        )
    ).all()
    cursor = 0
    for details, ag_ui_seq, ag_ui_chunks in rows:
        cursor = _expand_ag_ui_row(
            details,
            ag_ui_seq,
            ag_ui_chunks,
            running_cursor=cursor,
            after=after,
            through=through,
            max_frames=effective_limit,
            out=frames,
        )
        if len(frames) >= effective_limit:
            break
    return frames


async def load_ag_ui_frames_by_runs(
    db: AsyncSession,
    run_ids: Sequence[str],
) -> dict[str, list[dict[str, Any]]]:
    """批量加载多个运行的标准 AG-UI 1.0 事件帧并展开折叠块为连续 1-based 纯值帧。"""
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(
                AgentRunEvent.run_id,
                AgentRunEvent.details,
                AgentRunEvent.ag_ui_seq,
                AgentRunEvent.ag_ui_chunks,
            )
            .where(
                AgentRunEvent.run_id.in_(unique_ids),
                AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.sequence)
        )
    ).all()
    frames_by_run: dict[str, list[dict[str, Any]]] = {rid: [] for rid in unique_ids}
    cursors: dict[str, int] = {}
    for rid, details, ag_ui_seq, ag_ui_chunks in rows:
        cursors[rid] = _expand_ag_ui_row(
            details,
            ag_ui_seq,
            ag_ui_chunks,
            running_cursor=cursors.get(rid, 0),
            after=0,
            through=None,
            max_frames=None,
            out=frames_by_run[rid],
        )
    return frames_by_run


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
    attempt: AttemptRef,
    items: Sequence[RunningEventDraft],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    if not items:
        return []
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if allow_cancel_requested else (RunState.RUNNING,)
    # 并发边界：先按完整 5 列执行权围栏对 AgentRun 行加写锁，再分配序号；
    # 锁序固定为 AgentRun -> AgentRunEventSequence，与 transition_run_state 一致且杜绝接管后旧世代写事件或浪费序号。
    lock_result = await db.execute(
        update(AgentRun)
        .where(
            *attempt_where_clauses(attempt),
            AgentRun.state.in_(states),
        )
        .values(heartbeat_at=AgentRun.heartbeat_at)
        .execution_options(synchronize_session=False)
    )
    if lock_result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    start_seq = await allocate_event_sequences(db, attempt.run_id, len(items))
    events = [
        AgentRunEvent(
            run_id=attempt.run_id,
            sequence=start_seq + offset,
            protocol_version=1,
            event_type=item.event_type,
            state=RunState.RUNNING,
            content=item.content,
            details=item.details,
            tool_call_id=item.tool_call_id,
            tool_name=item.tool_name,
            failure_code=item.failure_code,
            ag_ui_seq=item.ag_ui_seq,
            ag_ui_chunks=item.ag_ui_chunks,
        )
        for offset, item in enumerate(items)
    ]
    db.add_all(events)
    await db.flush()
    return events


async def append_running_event(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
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
        attempt,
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


def build_ag_ui_draft(
    event: Mapping[str, Any],
    *,
    ag_ui_seq: int | None = None,
    ag_ui_chunks: dict | None = None,
) -> RunningEventDraft:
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
        ag_ui_seq=ag_ui_seq,
        ag_ui_chunks=ag_ui_chunks,
    )


async def append_ag_ui_events(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    events: Sequence[Mapping[str, Any]],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    """在持有有效执行租约时批量持久化标准 AG-UI 1.0 事件行。"""
    if not events:
        return []
    base_ag_ui_seq = await max_ag_ui_seq(db, run_id)
    return await append_running_events(
        db,
        run_id,
        attempt,
        [build_ag_ui_draft(ev, ag_ui_seq=base_ag_ui_seq + offset + 1) for offset, ev in enumerate(events)],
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
    base_ag_ui_seq = await max_ag_ui_seq(db, run.id)
    rows: list[AgentRunEvent] = []
    for offset, ev in enumerate(events):
        draft = build_ag_ui_draft(ev, ag_ui_seq=base_ag_ui_seq + offset + 1)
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
                ag_ui_seq=draft.ag_ui_seq,
                ag_ui_chunks=draft.ag_ui_chunks,
            )
        )
    db.add_all(rows)
    await db.flush()
    return rows


async def persist_run_task_list(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    snapshot: dict,
    *,
    tool_call_id: str | None = None,
) -> AgentRunEvent:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    result = await db.execute(
        update(AgentRun)
        .where(
            *attempt_where_clauses(attempt),
            AgentRun.state == RunState.RUNNING,
        )
        .values(task_list=snapshot)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    return await append_running_event(
        db,
        attempt.run_id,
        attempt,
        RunEventType.TASK_LIST_UPDATED,
        tool_call_id=tool_call_id,
        tool_name="write_plan",
        details=snapshot,
    )
