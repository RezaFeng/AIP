from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, RemoveMessage, ToolMessage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.run import RunEventType, RunState
from app.models.artifact import Artifact
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.services.runtime.manager import get_event_seq

MAX_CANCELLED_CONTEXT_TURNS = 100
MAX_CANCELLED_CONTEXT_CHARACTERS = 262144
INCOMPLETE_RUN_STATES = (RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT)
CANCELLED_CONTEXT_NOTE = (
    "[本轮由用户主动取消，以上仅为已向用户公开的未完成正文，不代表最终回答或任务已完成。"
    "尚未闭合的中间工具调用已从上下文移除，不得自动续跑旧调用。"
    "取消不撤销已发生的操作；涉及外部写入时先核实结果，结果未确认时不得重做。"
    "用户随后要求继续或追问时，结合原提问与上述正文衔接；没有生成文件不等于没有对话上下文。]"
)


@dataclass(frozen=True, slots=True)
class IncompleteRunRecord:
    run: AgentRun
    user_message: AgentRunMessage
    public_text: str
    pending_filenames: tuple[str, ...]


async def _collect_streamed_public_text(db: AsyncSession, run_id: str, remaining: int) -> str:
    if remaining <= 0:
        return ""
    truncated_note = "[较长的已公开正文因上下文容量限制截断。]"
    budget = remaining - len(truncated_note)
    if budget <= 0:
        return ""
    parts: list[str] = []
    size = 0
    separated = False
    latest_seq = await get_event_seq(db, run_id)
    events = await db.stream_scalars(
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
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
            if size + len(content) > budget:
                parts.append(content[: budget - size])
                parts.append(truncated_note)
                break
            parts.append(content)
            size += len(content)
    finally:
        await events.close()
    return "".join(parts)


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
    remaining = max_characters - len(user_message.content) - len(CANCELLED_CONTEXT_NOTE) - 2
    if remaining < 0:
        return []
    public_text = await _collect_streamed_public_text(db, run.id, remaining)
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


async def load_incomplete_runs_since(
    db: AsyncSession,
    run: AgentRun,
    previous_completed: AgentRun | None,
) -> list[IncompleteRunRecord]:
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
            AgentRun.state.in_(INCOMPLETE_RUN_STATES),
            AgentRunMessage.owner_id == run.owner_id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.id < current_id,
        )
    )
    if previous_completed is not None:
        previous_id = await db.scalar(
            select(AgentRunMessage.id).where(
                AgentRunMessage.run_id == previous_completed.id,
                AgentRunMessage.role == MessageRole.USER,
            ),
        )
        if previous_id is None:
            return []
        statement = statement.where(AgentRunMessage.id > previous_id)
    rows = list((await db.execute(statement.order_by(AgentRunMessage.id.desc()).limit(MAX_CANCELLED_CONTEXT_TURNS))).all())
    if not rows:
        return []
    rows.reverse()
    run_ids = [inc_run.id for inc_run, _ in rows]
    pending_rows = (
        await db.execute(
            select(Artifact.run_id, Artifact.filename)
            .where(
                Artifact.run_id.in_(run_ids),
                Artifact.owner_id == run.owner_id,
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.state == ArtifactState.PENDING,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
            )
            .order_by(Artifact.create_time, Artifact.id),
        )
    ).all()
    pending_by_run: dict[str, list[str]] = {}
    for art_run_id, filename in pending_rows:
        bucket = pending_by_run.setdefault(art_run_id, [])
        if filename not in bucket:
            bucket.append(filename)
    remaining_chars = MAX_CANCELLED_CONTEXT_CHARACTERS
    records: list[IncompleteRunRecord] = []
    for inc_run, user_msg in rows:
        per_run_budget = max(0, min(32768, remaining_chars - len(user_msg.content) - 512))
        public_text = await _collect_streamed_public_text(db, inc_run.id, per_run_budget)
        remaining_chars = max(0, remaining_chars - len(user_msg.content) - len(public_text) - 512)
        records.append(
            IncompleteRunRecord(
                run=inc_run,
                user_message=user_msg,
                public_text=public_text,
                pending_filenames=tuple(pending_by_run.get(inc_run.id, ())),
            )
        )
    return records


def build_incomplete_status_note(record: IncompleteRunRecord) -> str:
    if record.run.state == RunState.CANCELLED:
        reason_label = "用户主动停止"
    else:
        state_label = record.run.state.value if isinstance(record.run.state, RunState) else str(record.run.state)
        reason_label = f"状态={state_label}，原因={record.run.failure_code or 'interrupted'}"
    pending_clause = ""
    if record.pending_filenames:
        joined = ", ".join(record.pending_filenames)
        pending_clause = (
            f"；该轮已生成但尚未正式发布的文件（{joined}）仍保留在沙箱 /output/ 或 /workspace/ 中，"
            "无需重跑脚本即可核验或通过 publish_files 重新提交交付"
        )
    return (
        f"[上一轮运行未正常结束（{reason_label}）{pending_clause}。"
        "此前已执行的工具调用结果与沙箱 /workspace、/output 文件现场均完整保留；"
        "请先核实当前状态并直接衔接继续，勿盲目重复已完成的写入。]"
    )


def _extract_ai_text(content: Any) -> str:
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        chunks: list[str] = []
        for item in content:
            if isinstance(item, str):
                chunks.append(item)
            elif isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
                chunks.append(item["text"])
        return "".join(chunks).strip()
    return ""


def build_tape_healing_updates(
    snapshot_messages: Sequence[BaseMessage],
    incomplete_runs: Sequence[IncompleteRunRecord],
    *,
    latest_checkpoint_run_id: str | None,
) -> tuple[list[BaseMessage], list[BaseMessage]]:
    if not incomplete_runs:
        return [], []
    in_tape: list[IncompleteRunRecord] = []
    not_in_tape: list[IncompleteRunRecord] = list(incomplete_runs)
    if snapshot_messages:
        run_ids = [rec.run.id for rec in incomplete_runs]
        if latest_checkpoint_run_id in run_ids:
            split_idx = run_ids.index(latest_checkpoint_run_id)
            in_tape = list(incomplete_runs[: split_idx + 1])
            not_in_tape = list(incomplete_runs[split_idx + 1 :])
        else:
            human_contents = [str(m.content) for m in snapshot_messages if isinstance(m, HumanMessage)]
            matched_idx = -1
            for idx, rec in enumerate(incomplete_runs):
                if rec.user_message.content in human_contents:
                    matched_idx = idx
            if matched_idx >= 0:
                in_tape = list(incomplete_runs[: matched_idx + 1])
                not_in_tape = list(incomplete_runs[matched_idx + 1 :])

    checkpoint_updates: list[BaseMessage] = []
    if in_tape and snapshot_messages:
        last_human_idx = 0
        for idx in range(len(snapshot_messages) - 1, -1, -1):
            if isinstance(snapshot_messages[idx], HumanMessage):
                last_human_idx = idx
                break
        last_tc_ai_idx: int | None = None
        for idx in range(len(snapshot_messages) - 1, last_human_idx - 1, -1):
            msg = snapshot_messages[idx]
            if isinstance(msg, AIMessage) and msg.tool_calls:
                last_tc_ai_idx = idx
                break
        if last_tc_ai_idx is not None:
            ai_with_calls = snapshot_messages[last_tc_ai_idx]
            assert isinstance(ai_with_calls, AIMessage)
            closed_ids = {
                m.tool_call_id
                for m in snapshot_messages[last_tc_ai_idx + 1 :]
                if isinstance(m, ToolMessage)
            }
            for tc in ai_with_calls.tool_calls:
                tc_id = tc.get("id")
                if tc_id and tc_id not in closed_ids:
                    checkpoint_updates.append(
                        ToolMessage(
                            content="[该工具调用因上一轮运行中止未完成执行；请先核实沙箱或外部状态后再决定后续操作。]",
                            tool_call_id=tc_id,
                            name=str(tc.get("name") or "unknown"),
                            status="error",
                        )
                    )
        tail_record = in_tape[-1]
        note = build_incomplete_status_note(tail_record)
        streamed = tail_record.public_text.strip()
        last_msg = snapshot_messages[-1]
        healed_ai_id = f"healed:{tail_record.run.id}:assistant"
        if checkpoint_updates or isinstance(last_msg, (ToolMessage, HumanMessage)):
            closing_text = f"{streamed}\n\n{note}" if streamed else note
            checkpoint_updates.append(AIMessage(content=closing_text, id=healed_ai_id))
        elif isinstance(last_msg, AIMessage):
            existing_text = _extract_ai_text(last_msg.content)
            body = existing_text or streamed
            merged_text = f"{body}\n\n{note}" if body else note
            if getattr(last_msg, "id", None):
                checkpoint_updates.append(RemoveMessage(id=str(last_msg.id)))
            checkpoint_updates.append(AIMessage(content=merged_text, id=healed_ai_id))
        else:
            closing_text = f"{streamed}\n\n{note}" if streamed else note
            checkpoint_updates.append(AIMessage(content=closing_text, id=healed_ai_id))

    extra_seed: list[BaseMessage] = []
    for rec in not_in_tape:
        note = build_incomplete_status_note(rec)
        streamed = rec.public_text.strip()
        extra_seed.append(HumanMessage(content=rec.user_message.content, id=f"incomplete:{rec.run.id}:user"))
        extra_seed.append(
            AIMessage(
                content=(f"{streamed}\n\n{note}" if streamed else note),
                id=f"incomplete:{rec.run.id}:assistant",
            )
        )
    return checkpoint_updates, extra_seed
