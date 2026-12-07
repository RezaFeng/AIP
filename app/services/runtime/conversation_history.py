from langchain_core.messages import AIMessage, BaseMessage, HumanMessage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.run import RunEventType, RunState
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.services.runtime.manager import get_event_seq

MAX_CANCELLED_CONTEXT_TURNS = 100
MAX_CANCELLED_CONTEXT_CHARACTERS = 262144
CANCELLED_CONTEXT_NOTE = (
    "[本轮由用户主动取消，以上仅为已向用户公开的未完成正文，不代表最终回答或任务已完成。"
    "尚未闭合的中间工具调用已从上下文移除，不得自动续跑旧调用。"
    "取消不撤销已发生的操作；涉及外部写入时先核实结果，结果未确认时不得重做。"
    "用户随后要求继续或追问时，结合原提问与上述正文衔接；没有生成文件不等于没有对话上下文。]"
)


async def cancelled_run_messages(
    db: AsyncSession,
    run: AgentRun,
    user_message: AgentRunMessage,
    *,
    max_characters: int = MAX_CANCELLED_CONTEXT_CHARACTERS,
) -> list[BaseMessage]:
    if (
        run.state != RunState.CANCELLED
        or user_message.run_id != run.id
        or user_message.owner_id != run.owner_id
        or user_message.role != MessageRole.USER
    ):
        return []
    truncated_note = "[较长的已公开正文因上下文容量限制截断。]"
    remaining = max_characters - len(user_message.content) - len(CANCELLED_CONTEXT_NOTE) - len(truncated_note) - 2
    if remaining < 0:
        return []
    parts = []
    size = 0
    separated = False
    latest_seq = await get_event_seq(db, run.id)
    events = await db.stream_scalars(
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run.id,
            AgentRunEvent.sequence <= latest_seq,
            AgentRunEvent.event_type.in_((RunEventType.TEXT_DELTA, RunEventType.MODEL_STARTED)),
        )
        .order_by(AgentRunEvent.sequence),
    )
    try:
        async for event in events:
            if event.event_type == RunEventType.MODEL_STARTED:
                separated = bool(parts)
                continue
            if not event.content:
                continue
            content = ("\n\n" if separated else "") + event.content
            separated = False
            if size + len(content) > remaining:
                parts.append(content[: remaining - size])
                parts.append(truncated_note)
                break
            parts.append(content)
            size += len(content)
    finally:
        await events.close()
    public_text = "".join(parts)
    return [
        HumanMessage(content=user_message.content, id=f"cancelled:{run.id}:user"),
        AIMessage(content=(public_text + "\n\n" if public_text else "") + CANCELLED_CONTEXT_NOTE, id=f"cancelled:{run.id}:assistant"),
    ]


async def cancelled_messages_since(db: AsyncSession, run: AgentRun, previous_run: AgentRun | None) -> list[BaseMessage]:
    current_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
    if current_id is None:
        return []
    statement = (
        select(AgentRun, AgentRunMessage)
        .join(AgentRunMessage, AgentRunMessage.run_id == AgentRun.id)
        .where(
            AgentRun.owner_id == run.owner_id,
            AgentRun.agent_id == run.agent_id,
            AgentRun.session_id == run.session_id,
            AgentRun.thread_id == run.thread_id,
            AgentRun.state == RunState.CANCELLED,
            AgentRunMessage.owner_id == run.owner_id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.id < current_id,
        )
    )
    if previous_run is not None:
        previous_id = await db.scalar(
            select(AgentRunMessage.id).where(AgentRunMessage.run_id == previous_run.id, AgentRunMessage.role == MessageRole.USER),
        )
        if previous_id is None:
            return []
        statement = statement.where(AgentRunMessage.id > previous_id)
    rows = (await db.execute(statement.order_by(AgentRunMessage.id.desc()).limit(MAX_CANCELLED_CONTEXT_TURNS + 1))).all()
    omitted_note = "上下文容量限制：部分较早的取消轮次未携带，需要时请用户补充。"
    available_characters = MAX_CANCELLED_CONTEXT_CHARACTERS - len(omitted_note)
    selected = []
    size = 0
    for cancelled, message in rows[:MAX_CANCELLED_CONTEXT_TURNS]:
        messages = await cancelled_run_messages(db, cancelled, message, max_characters=available_characters - size)
        if not messages:
            break
        selected.append(messages)
        size += sum(len(item.content) for item in messages)
    result = []
    if len(selected) < len(rows):
        result.append(HumanMessage(content=omitted_note))
    for messages in reversed(selected):
        result.extend(messages)
    return result
