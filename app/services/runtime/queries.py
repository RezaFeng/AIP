# -*- coding: utf-8 -*-
"""运行域只读查询（详情、子运行、展示摘要与用户消息）。"""

from collections.abc import Sequence
from typing import Any

from ag_ui.core import EventType
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import RunState
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.schemas.run import RunOut
from app.services.runtime.contracts import evaluate_run_access
from app.services.runtime.lifecycle import get_event_seq, get_event_seqs
from app.services.runtime.supervision import list_child_runs


async def _filter_readable_runs(db: AsyncSession, runs: Sequence[AgentRun], actor_id: int) -> list[AgentRun]:
    allowed: list[AgentRun] = []
    space_cache: dict[str, bool | None] = {}
    for run in runs:
        if run.space_id is not None:
            if run.space_id not in space_cache:
                decision = await evaluate_run_access(db, run, actor_id)
                space_cache[run.space_id] = decision.can_read if decision is not None else None
            cached = space_cache[run.space_id]
            if (cached is False) or (cached is None and run.owner_id != actor_id):
                continue
        elif run.owner_id != actor_id:
            continue
        allowed.append(run)
    return allowed


async def _load_pending_interrupts_map(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, tuple[str, str]]:
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == "pending")
            .order_by(RunInterrupt.create_time.desc())
        )
    ).all()
    pending: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in rows:
        pending.setdefault(rid, (iid, kind))
    return pending


async def load_run_presentation(
    db: AsyncSession,
    actor_id: int,
    run_ids: list[str],
    *,
    preloaded_runs: Sequence[AgentRun] | None = None,
) -> dict[str, dict[str, Any]]:
    if not run_ids and not preloaded_runs:
        return {}
    if preloaded_runs is not None:
        run_id_set = set(run_ids) if run_ids else None
        raw_runs = [r for r in preloaded_runs if r.is_deleted == 0 and (run_id_set is None or r.id in run_id_set)]
    else:
        raw_runs = list((await db.scalars(select(AgentRun).where(AgentRun.id.in_(run_ids), AgentRun.is_deleted == 0))).all())
    runs = await _filter_readable_runs(db, raw_runs, actor_id)
    if not runs:
        return {}
    parts: dict[str, list[str]] = {r.id: [] for r in runs}
    cur_text: dict[str, list[str]] = {r.id: [] for r in runs if r.state in {RunState.FAILED, RunState.TIMED_OUT, RunState.CANCELLED}}
    last_nonempty: dict[str, str] = {}
    events = (
        await db.execute(
            select(AgentRunEvent.run_id, AgentRunEvent.event_type, AgentRunEvent.content)
            .where(
                AgentRunEvent.run_id.in_(parts),
                or_(
                    AgentRunEvent.event_type == EventType.REASONING_MESSAGE_CONTENT.value,
                    and_(
                        AgentRunEvent.run_id.in_(cur_text),
                        AgentRunEvent.event_type.in_((EventType.TEXT_MESSAGE_START.value, EventType.TEXT_MESSAGE_CONTENT.value)),
                    ),
                ),
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.sequence)
        )
    ).all()
    for rid, ev_type, content in events:
        if ev_type == EventType.REASONING_MESSAGE_CONTENT.value:
            parts[rid].append(content or "")
        elif ev_type == EventType.TEXT_MESSAGE_START.value and rid in cur_text:
            if (prev := "".join(cur_text[rid])).strip():
                last_nonempty[rid] = prev
            cur_text[rid].clear()
        elif ev_type == EventType.TEXT_MESSAGE_CONTENT.value and rid in cur_text:
            cur_text[rid].append(content or "")
    return {
        r.id: {
            "reasoning_content": "".join(parts[r.id]) if r.agent_thinking_mode != ModelThinkingMode.DISABLED else "",
            "partial_content": c if (c := "".join(cur_text.get(r.id, ()))).strip() else last_nonempty.get(r.id, ""),
            "run_state": r.state,
            "failure_code": r.failure_code,
        }
        for r in runs
    }


async def read_run_detail(db: AsyncSession, run: AgentRun) -> RunOut:
    event_seq = await get_event_seq(db, run.id)
    iid, ikind = (await _load_pending_interrupts_map(db, [run.id])).get(run.id, (None, None)) if run.state == RunState.INTERRUPTED else (None, None)
    handoff_name = await db.scalar(select(AgentRun.display_name).where(AgentRun.id == run.handoff_from_run_id)) if run.handoff_from_run_id else None
    return RunOut.from_run(run, event_seq, interrupt_kind=ikind, pending_interrupt_id=iid, handoff_from_agent_name=handoff_name)


async def list_run_children_with_interrupts(db: AsyncSession, run: AgentRun, owner_id: int) -> list[RunOut]:
    children = await _filter_readable_runs(db, await list_child_runs(db, run.id), owner_id)
    child_ids, seqs = [c.id for c in children], await get_event_seqs(db, [c.id for c in children])
    src_ids = list(dict.fromkeys(r.handoff_from_run_id for r in children if r.handoff_from_run_id))
    handoff_names = (
        {str(rid): name for rid, name in (await db.execute(select(AgentRun.id, AgentRun.display_name).where(AgentRun.id.in_(src_ids)))).all()}
        if src_ids
        else {}
    )
    pending = await _load_pending_interrupts_map(db, child_ids)
    return [
        RunOut.from_run(
            c,
            seqs.get(c.id, 0),
            interrupt_kind=pending[c.id][1] if c.id in pending else None,
            pending_interrupt_id=pending[c.id][0] if c.id in pending else None,
            handoff_from_agent_name=handoff_names.get(c.handoff_from_run_id) if c.handoff_from_run_id else None,
        )
        for c in children
    ]


async def load_run_user_message_and_attachments(db: AsyncSession, run_id: str) -> tuple[AgentRunMessage | None, list[AgentMessageAttachment]]:
    msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.USER))
    if msg is None:
        return None, []
    return msg, list(
        (await db.scalars(select(AgentMessageAttachment).where(AgentMessageAttachment.message_id == msg.id).order_by(AgentMessageAttachment.position))).all()
    )
