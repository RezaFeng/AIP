from collections.abc import Sequence

from ag_ui.core import EventType
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import RunState
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt, RunStepSnapshot
from app.schemas.run import RunEvalSampleOut, RunOut, RunPageOut, RunStepListOut, RunStepOut
from app.services.runtime.contracts import evaluate_run_access
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    get_event_seq,
    get_event_seqs,
)
from app.services.runtime.supervision import list_child_runs
from app.services.runtime.streaming.sse import get_authorized_run


async def _load_handoff_source_names(db: AsyncSession, runs: Sequence[AgentRun]) -> dict[str, str | None]:
    source_ids = list(dict.fromkeys(item.handoff_from_run_id for item in runs if item.handoff_from_run_id))
    if not source_ids:
        return {}
    rows = (await db.execute(select(AgentRun.id, AgentRun.display_name).where(AgentRun.id.in_(source_ids)))).all()
    return {str(rid): name for rid, name in rows}


async def load_run_presentation(db: AsyncSession, actor_id: int, run_ids: list[str]) -> dict:
    if not run_ids:
        return {}
    candidates = (await db.scalars(select(AgentRun).where(AgentRun.id.in_(run_ids), AgentRun.is_deleted == 0))).all()
    runs: list[AgentRun] = []
    space_read_cache: dict[str, bool | None] = {}
    for run in candidates:
        if run.space_id is not None:
            if run.space_id not in space_read_cache:
                decision = await evaluate_run_access(db, run, actor_id)
                space_read_cache[run.space_id] = decision.can_read if decision is not None else None
            cached_read = space_read_cache[run.space_id]
            if cached_read is not None:
                if not cached_read:
                    continue
            elif run.owner_id != actor_id:
                continue
        elif run.owner_id != actor_id:
            continue
        runs.append(run)
    if not runs:
        return {}
    parts = {run.id: [] for run in runs}
    current_text: dict[str, list[str]] = {
        run.id: [] for run in runs if run.state in {RunState.FAILED, RunState.TIMED_OUT, RunState.CANCELLED}
    }
    last_nonempty_text: dict[str, str] = {}
    events = (
        await db.execute(
            select(AgentRunEvent.run_id, AgentRunEvent.event_type, AgentRunEvent.content)
            .where(
                AgentRunEvent.run_id.in_(parts),
                or_(
                    AgentRunEvent.event_type == EventType.REASONING_MESSAGE_CONTENT.value,
                    and_(
                        AgentRunEvent.run_id.in_(current_text),
                        AgentRunEvent.event_type.in_((EventType.TEXT_MESSAGE_START.value, EventType.TEXT_MESSAGE_CONTENT.value)),
                    ),
                ),
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.sequence),
        )
    ).all()
    for event in events:
        if event.event_type == EventType.REASONING_MESSAGE_CONTENT.value:
            parts[event.run_id].append(event.content or "")
        elif event.event_type == EventType.TEXT_MESSAGE_START.value:
            if event.run_id in current_text:
                previous = "".join(current_text[event.run_id])
                if previous.strip():
                    last_nonempty_text[event.run_id] = previous
                current_text[event.run_id].clear()
        elif event.event_type == EventType.TEXT_MESSAGE_CONTENT.value:
            if event.run_id in current_text:
                current_text[event.run_id].append(event.content or "")
    result: dict[str, dict] = {}
    for run in runs:
        current = "".join(current_text.get(run.id, []))
        result[run.id] = {
            "reasoning_content": "".join(parts[run.id]) if run.agent_thinking_mode != ModelThinkingMode.DISABLED else "",
            "partial_content": current if current.strip() else last_nonempty_text.get(run.id, ""),
            "run_state": run.state,
            "failure_code": run.failure_code,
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
    """分页列出当前用户的运行记录。"""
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
                select(AgentRun).where(*conditions).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).offset((page - 1) * page_size).limit(page_size)
            )
        ).all()
    )
    run_ids = [item.id for item in runs]
    seqs = await get_event_seqs(db, run_ids)
    handoff_names = await _load_handoff_source_names(db, runs)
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
                handoff_from_agent_name=handoff_names.get(item.handoff_from_run_id) if item.handoff_from_run_id else None,
            )
            for item in runs
        ],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def read_run_detail(db: AsyncSession, run: AgentRun) -> RunOut:
    """组装运行详情与挂起中断概要（零路由层 SQL）。"""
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
    handoff_from_agent_name: str | None = None
    if run.handoff_from_run_id:
        handoff_from_agent_name = await db.scalar(select(AgentRun.display_name).where(AgentRun.id == run.handoff_from_run_id))
    return RunOut.from_run(
        run,
        event_seq,
        interrupt_kind=interrupt_kind,
        pending_interrupt_id=pending_interrupt_id,
        handoff_from_agent_name=handoff_from_agent_name,
    )


async def list_run_children_with_interrupts(db: AsyncSession, run: AgentRun, owner_id: int) -> list[RunOut]:
    """查询主运行委派的子代理运行列表及各自挂起中断状态。"""
    raw_children = await list_child_runs(db, run.id)
    children: list[AgentRun] = []
    space_read_cache: dict[str, bool | None] = {}
    for child in raw_children:
        if child.space_id is not None:
            if child.space_id not in space_read_cache:
                decision = await evaluate_run_access(db, child, owner_id)
                space_read_cache[child.space_id] = decision.can_read if decision is not None else None
            cached_read = space_read_cache[child.space_id]
            if cached_read is not None:
                if not cached_read:
                    continue
            elif child.owner_id != owner_id:
                continue
        elif child.owner_id != owner_id:
            continue
        children.append(child)
    child_ids = [item.id for item in children]
    seqs = await get_event_seqs(db, child_ids)
    handoff_names = await _load_handoff_source_names(db, children)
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
            handoff_from_agent_name=handoff_names.get(item.handoff_from_run_id) if item.handoff_from_run_id else None,
        )
        for item in children
    ]


async def load_run_user_message_and_attachments(
    db: AsyncSession,
    run_id: str,
) -> tuple[AgentRunMessage | None, list[AgentMessageAttachment]]:
    """查询指定运行的用户输入消息及其按顺序排列的附件列表。"""
    msg = await db.scalar(
        select(AgentRunMessage).where(
            AgentRunMessage.run_id == run_id,
            AgentRunMessage.role == MessageRole.USER,
        )
    )
    if msg is None:
        return None, []
    rows = (
        await db.scalars(
            select(AgentMessageAttachment)
            .where(AgentMessageAttachment.message_id == msg.id)
            .order_by(AgentMessageAttachment.position)
        )
    ).all()
    return msg, list(rows)


async def list_run_interrupts(
    db: AsyncSession,
    run_id: str,
    *,
    state: str | None = None,
) -> list[RunInterrupt]:
    """按创建时间正序列出指定 Run 的全部或按状态筛选的中断记录（调用方已通过 get_authorized_run 鉴权）。"""
    statement = select(RunInterrupt).where(RunInterrupt.run_id == run_id)
    if state is not None:
        statement = statement.where(RunInterrupt.state == state)
    return list((await db.scalars(statement.order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc()))).all())


async def get_run_interrupt_by_id(
    db: AsyncSession,
    run_id: str,
    interrupt_id: str,
) -> RunInterrupt | None:
    return await db.scalar(
        select(RunInterrupt).where(
            RunInterrupt.id == interrupt_id,
            RunInterrupt.run_id == run_id,
        )
    )


def _suggest_expected_contains(reference_answer: str | None) -> str | None:
    if not reference_answer:
        return None
    for line in reference_answer.splitlines():
        cleaned = line.strip().lstrip("#*-•> ").strip()
        if cleaned:
            return cleaned[:80]
    cleaned_all = reference_answer.strip()
    return cleaned_all[:80] if cleaned_all else None


async def list_run_steps(db: AsyncSession, run_id: str, actor_id: int) -> RunStepListOut:
    """列出单次运行已持久化的全部步骤快照及可分叉状态（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    if run.owner_id != actor_id:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    rows = (
        await db.scalars(
            select(RunStepSnapshot)
            .where(
                RunStepSnapshot.run_id == run.id,
                RunStepSnapshot.owner_id == actor_id,
                RunStepSnapshot.is_deleted == 0,
            )
            .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.create_time.asc(), RunStepSnapshot.id.asc())
        )
    ).all()
    can_fork_run = run.parent_run_id is None and bool(run.session_id) and run.state in TERMINAL_STATES
    steps = [
        RunStepOut(
            id=row.id,
            run_id=row.run_id,
            step_index=int(row.step_index),
            node_name=row.node_name,
            parent_checkpoint_id=row.parent_checkpoint_id,
            has_pending_interrupt=row.pending_interrupt_json is not None,
            forkable=can_fork_run and row.pending_interrupt_json is None,
            created_at=row.create_time,
        )
        for row in rows
    ]
    return RunStepListOut(run_id=run.id, steps=steps)


async def extract_evaluation_sample(db: AsyncSession, run_id: str, actor_id: int) -> RunEvalSampleOut:
    """从单次运行直接提取原始用户输入与助手回答，生成提示词评测样本（零脱敏，严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    if run.owner_id != actor_id:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    messages = (
        await db.scalars(
            select(AgentRunMessage)
            .where(
                AgentRunMessage.run_id == run.id,
                AgentRunMessage.owner_id == actor_id,
                AgentRunMessage.is_deleted == 0,
            )
            .order_by(AgentRunMessage.id.asc())
        )
    ).all()

    user_content: str | None = None
    assistant_content: str | None = None
    for msg in messages:
        if msg.role == MessageRole.USER.value:
            user_content = msg.content
        elif msg.role == MessageRole.ASSISTANT.value:
            assistant_content = msg.content

    question = (user_content or "").strip()
    if not question:
        raise CustomException(status_code=409, custom_code=10005, detail="该运行缺少用户输入内容，无法提取评测样本")

    reference_answer = assistant_content.strip() if assistant_content and assistant_content.strip() else None
    return RunEvalSampleOut(
        agent_id=run.agent_id,
        source_run_id=run.id,
        question=question,
        reference_answer=reference_answer,
        expected_contains=_suggest_expected_contains(reference_answer),
    )
