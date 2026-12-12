import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import suppress
from datetime import datetime
import time
from typing import Any
from uuid import uuid4

from ag_ui.core import (
    BaseEvent,
    Event,
    EventType,
    Interrupt,
    Message,
    RunAgentInput,
    RunErrorEvent,
    RunFinishedCancelledOutcome,
    RunFinishedEvent,
    RunFinishedInterruptOutcome,
    RunFinishedSuccessOutcome,
    RunStartedEvent,
    TextMessageContentEvent,
    TextMessageEndEvent,
    TextMessageStartEvent,
)
from pydantic import TypeAdapter
from pydantic_ai.exceptions import RunCancelled
from pydantic_ai.messages import (
    PartDeltaEvent,
    PartEndEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
)
from pydantic_ai.ui import NativeEvent
from pydantic_ai.ui.ag_ui import AGUIEventStream
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.services.providers.availability import MODEL_AVAILABILITY_MESSAGES
from app.services.runs.events import (
    STANDARD_AG_UI_EVENT_TYPES,
    append_ag_ui_events,
    append_system_ag_ui_events,
    replay_ag_ui_events,
)
from app.services.runs.hooks import register_run_state_listener
from app.services.runs.lifecycle import TERMINAL_STATES, RunConflictError, queue_run_notification
from app.services.runs.streaming.bus import publish_ag_ui_frame

EVENT_ADAPTER = TypeAdapter(Event)
MESSAGE_ADAPTER = TypeAdapter(Message)
_COALESCE_EVENT_TYPES = frozenset(
    {
        EventType.TEXT_MESSAGE_CONTENT.value,
        EventType.REASONING_MESSAGE_CONTENT.value,
        EventType.TOOL_CALL_ARGS.value,
    }
)
_STREAM_END = object()


def _now_ms() -> int:
    return int(time.time() * 1000)


def serialize_ag_ui_event(event: BaseEvent) -> dict[str, Any]:
    return event.model_dump(mode="json", by_alias=True, exclude_none=True)


def build_ag_ui_interrupt(interrupt: RunInterrupt) -> Interrupt:
    """将数据库持久化 RunInterrupt 映射为标准 AG-UI 1.0 Interrupt 对象。"""
    payload = interrupt.payload or {}
    expires_at = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
    kind = InterruptKind(str(interrupt.kind or InterruptKind.TOOL_APPROVAL.value))
    if kind == InterruptKind.USER_QUESTION:
        question = payload.get("question")
        return Interrupt(
            id=interrupt.id,
            reason=InterruptKind.USER_QUESTION.value,
            message=(question or {}).get("question") or "请回答以下问题以继续",
            expires_at=expires_at,
            metadata={"kind": InterruptKind.USER_QUESTION.value, "question": question},
        )
    if kind == InterruptKind.DELEGATION:
        return Interrupt(
            id=interrupt.id,
            reason=InterruptKind.DELEGATION.value,
            message="正在等待协作成员完成交付",
            expires_at=expires_at,
            metadata={"kind": InterruptKind.DELEGATION.value, "childRunIds": payload.get("child_run_ids", [])},
        )
    actions = list(payload.get("actions") or ())
    first_call_id = actions[0].get("call_id") if len(actions) == 1 and isinstance(actions[0], Mapping) else None
    return Interrupt(
        id=interrupt.id,
        reason=InterruptKind.TOOL_APPROVAL.value,
        message="工具调用需要你的确认",
        tool_call_id=first_call_id if isinstance(first_call_id, str) and first_call_id else None,
        expires_at=expires_at,
        metadata={"kind": InterruptKind.TOOL_APPROVAL.value, "actions": actions},
    )


class _ManagedAGUIEventStream(AGUIEventStream[Any, Any]):
    """基于原生 AGUIEventStream 的流式转换器；终态 RUN_FINISHED/RUN_ERROR 交由单库 ACID 状态事务原子落盘。"""

    async def after_stream(self) -> AsyncIterator[BaseEvent]:
        return
        yield

    async def on_error(self, error: Exception) -> AsyncIterator[BaseEvent]:
        self._error = True
        return
        yield


class AGUIEventBridge:
    """将 Pydantic AI 原生流事件经 AGUIEventStream.transform_stream() 实时落库并推送至 Redis Streams。"""

    def __init__(
        self,
        *,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        thread_id: str,
        protocol_run_id: str,
        lease_token: str,
        publish_text: bool = True,
        publish_reasoning: bool = True,
        flush_interval_ms: int = 50,
        flush_max_chars: int = 1024,
        redis_enabled: bool = False,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._lease_token = lease_token
        self._publish_text = publish_text
        self._publish_reasoning = publish_reasoning
        self._flush_interval = max(0.005, flush_interval_ms / 1000.0)
        self._flush_max_chars = max(64, int(flush_max_chars))
        self._redis_enabled = redis_enabled
        run_input = RunAgentInput(
            thread_id=thread_id,
            run_id=protocol_run_id,
            state={},
            messages=[],
            tools=[],
            context=[],
            forwarded_props={},
            protocol_version="1.0",
        )
        self._stream = _ManagedAGUIEventStream(run_input=run_input, ag_ui_version="1.0.0", include_usage=True)
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._consumer_task: asyncio.Task[None] | None = None
        self._buffer: list[dict[str, Any]] = []
        self._buffered_chars = 0
        self._last_flush = time.monotonic()
        self._prev_seq = 0
        self._closed = False
        self.last_text_message_id: str | None = None
        self._step_text_chunks: list[str] = []

    @property
    def current_step_text(self) -> str:
        return "".join(self._step_text_chunks)

    def reset_step_text(self) -> None:
        self._step_text_chunks.clear()

    async def start(self) -> None:
        if self._consumer_task is not None:
            return
        async with self._sessions() as db:
            last_row = await db.scalar(
                select(AgentRunEvent.sequence)
                .where(AgentRunEvent.run_id == self._run_id, AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES))
                .order_by(AgentRunEvent.sequence.desc())
                .limit(1)
            )
            self._prev_seq = int(last_row) if last_row is not None else 0
        self._consumer_task = asyncio.create_task(self._consume())

    def _should_forward(self, event: NativeEvent) -> bool:
        if isinstance(event, (PartStartEvent, PartEndEvent)):
            if isinstance(event.part, ThinkingPart) and not self._publish_reasoning:
                return False
            if isinstance(event.part, TextPart) and not self._publish_text:
                return False
        elif isinstance(event, PartDeltaEvent):
            if isinstance(event.delta, ThinkingPartDelta) and not self._publish_reasoning:
                return False
            if isinstance(event.delta, TextPartDelta) and not self._publish_text:
                return False
        return True

    async def push(self, event: NativeEvent) -> None:
        if self._closed or not self._should_forward(event):
            return
        if isinstance(event, PartStartEvent) and isinstance(event.part, TextPart) and event.part.content:
            self._step_text_chunks.append(event.part.content)
        elif isinstance(event, PartDeltaEvent) and isinstance(event.delta, TextPartDelta) and event.delta.content_delta:
            self._step_text_chunks.append(event.delta.content_delta)
        await self._queue.put(event)

    async def _iter_native(self) -> AsyncIterator[NativeEvent]:
        while True:
            item = await self._queue.get()
            if item is _STREAM_END:
                return
            if isinstance(item, BaseException):
                raise item
            yield item

    def _enqueue_event(self, payload: dict[str, Any]) -> bool:
        ev_type = payload.get("type")
        if ev_type == EventType.TEXT_MESSAGE_START.value and isinstance(payload.get("messageId"), str):
            self.last_text_message_id = payload["messageId"]
        if ev_type in _COALESCE_EVENT_TYPES:
            key_field = "toolCallId" if ev_type == EventType.TOOL_CALL_ARGS.value else "messageId"
            delta = payload.get("delta") if isinstance(payload.get("delta"), str) else ""
            if self._buffer and self._buffer[-1].get("type") == ev_type and self._buffer[-1].get(key_field) == payload.get(key_field):
                self._buffer[-1]["delta"] = f"{self._buffer[-1].get('delta', '')}{delta}"
            else:
                self._buffer.append(payload)
            self._buffered_chars += len(delta)
            return self._buffered_chars >= self._flush_max_chars or (time.monotonic() - self._last_flush) >= self._flush_interval
        self._buffer.append(payload)
        return True

    async def _flush(self, *, allow_cancel_requested: bool = False) -> None:
        if not self._buffer:
            return
        batch = self._buffer
        self._buffer = []
        self._buffered_chars = 0
        self._last_flush = time.monotonic()
        try:
            async with self._sessions.begin() as db:
                rows = await append_ag_ui_events(
                    db,
                    self._run_id,
                    self._lease_token,
                    batch,
                    allow_cancel_requested=allow_cancel_requested,
                )
        except RunConflictError:
            return
        for row, ev_dict in zip(rows, batch, strict=True):
            await publish_ag_ui_frame(
                self._run_id,
                row.sequence,
                self._prev_seq,
                ev_dict,
                redis_enabled=self._redis_enabled,
            )
            self._prev_seq = row.sequence

    async def _consume(self) -> None:
        async for ev in self._stream.transform_stream(self._iter_native()):
            if self._enqueue_event(serialize_ag_ui_event(ev)):
                await self._flush()
        await self._flush(allow_cancel_requested=True)

    async def close(self, *, error: Exception | None = None, cancelled: bool = False) -> None:
        if self._closed:
            return
        self._closed = True
        if self._consumer_task is None:
            return
        sentinel: Any = RunCancelled("运行已取消") if cancelled else (error if error is not None else _STREAM_END)
        await self._queue.put(sentinel)
        with suppress(asyncio.CancelledError, RunConflictError):
            await asyncio.shield(self._consumer_task)
        self._consumer_task = None


async def load_ag_ui_frames(
    db: AsyncSession,
    run_id: str,
    *,
    after: int = 0,
    through: int | None = None,
) -> list[dict[str, Any]]:
    """直接从 AgentRunEvent 读取已持久化的标准 AG-UI 1.0 事件帧（零二次投影）。"""
    rows = await replay_ag_ui_events(db, run_id, after=after, limit=500, through=through)
    frames: list[dict[str, Any]] = []
    cursor = after
    while rows:
        for row in rows:
            cursor = row.sequence
            if isinstance(row.details, dict):
                frames.append({"sequence": row.sequence, "event": row.details})
        if len(rows) < 500:
            break
        rows = await replay_ag_ui_events(db, run_id, after=cursor, limit=500, through=through)
    return frames


def ag_ui_messages_from_frames(frames: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """从标准 AG-UI 1.0 事件帧还原标准 Message 列表（assistant / reasoning / tool）。"""
    messages: dict[str, dict[str, Any]] = {}
    calls: dict[str, dict[str, Any]] = {}
    for frame in frames:
        ev = frame.get("event") if isinstance(frame, Mapping) else None
        if not isinstance(ev, Mapping):
            continue
        kind = ev.get("type")
        msg_id = ev.get("messageId")
        if kind in (EventType.TEXT_MESSAGE_START.value, EventType.REASONING_MESSAGE_START.value) and isinstance(msg_id, str):
            messages[msg_id] = {
                "id": msg_id,
                "role": "reasoning" if kind == EventType.REASONING_MESSAGE_START.value else "assistant",
                "content": "",
            }
        elif kind in (EventType.TEXT_MESSAGE_CONTENT.value, EventType.REASONING_MESSAGE_CONTENT.value) and isinstance(msg_id, str):
            if msg_id in messages:
                messages[msg_id]["content"] += str(ev.get("delta") or "")
        elif kind == EventType.TOOL_CALL_START.value:
            call_id = str(ev.get("toolCallId") or "")
            parent_id = str(ev.get("parentMessageId") or "")
            if call_id:
                call = {"id": call_id, "type": "function", "function": {"name": str(ev.get("toolCallName") or ""), "arguments": ""}}
                calls[call_id] = call
                if parent_id:
                    messages.setdefault(parent_id, {"id": parent_id, "role": "assistant", "content": ""}).setdefault("toolCalls", []).append(call)
        elif kind == EventType.TOOL_CALL_ARGS.value:
            call_id = str(ev.get("toolCallId") or "")
            if call_id in calls:
                calls[call_id]["function"]["arguments"] += str(ev.get("delta") or "")
        elif kind == EventType.TOOL_CALL_RESULT.value and isinstance(msg_id, str):
            messages[msg_id] = {
                "id": msg_id,
                "role": "tool",
                "toolCallId": str(ev.get("toolCallId") or ""),
                "content": str(ev.get("content") or ""),
            }
    return [MESSAGE_ADAPTER.validate_python(m).model_dump(mode="json", by_alias=True, exclude_none=True) for m in messages.values()]


async def _latest_ag_ui_context(db: AsyncSession, run: AgentRun) -> tuple[str, bool, str | None, str]:
    rows = list(
        (
            await db.scalars(
                select(AgentRunEvent)
                .where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES))
                .order_by(AgentRunEvent.sequence)
            )
        ).all()
    )
    proto_run_id = run.ag_ui_run_id or run.id
    open_run = False
    last_text_id: str | None = None
    last_text_chunks: list[str] = []
    for row in rows:
        ev = row.details if isinstance(row.details, dict) else {}
        ev_type = row.event_type
        if ev_type == EventType.RUN_STARTED.value:
            if isinstance(ev.get("runId"), str) and ev["runId"]:
                proto_run_id = ev["runId"]
            open_run = True
        elif ev_type in (EventType.RUN_FINISHED.value, EventType.RUN_ERROR.value):
            open_run = False
        elif ev_type == EventType.TEXT_MESSAGE_START.value and isinstance(ev.get("messageId"), str):
            last_text_id = ev["messageId"]
            last_text_chunks = []
        elif ev_type == EventType.TEXT_MESSAGE_CONTENT.value and ev.get("messageId") == last_text_id:
            last_text_chunks.append(str(ev.get("delta") or ""))
    return proto_run_id, open_run, last_text_id, "".join(last_text_chunks)


async def emit_terminal_ag_ui_events(db: AsyncSession, run: AgentRun, state: str, _now: datetime) -> None:
    """在运行进入中断或终态的同一数据库事务内原子落盘标准 AG-UI 1.0 终结帧（RUN_FINISHED / RUN_ERROR）。"""
    if state not in TERMINAL_STATES and state != RunState.INTERRUPTED:
        return
    thread_id = run.session_id or run.id
    proto_run_id, open_run, last_text_id, last_text = await _latest_ag_ui_context(db, run)
    ts = _now_ms()
    out: list[BaseEvent] = []

    if state == RunState.INTERRUPTED:
        interrupt = await db.scalar(
            select(RunInterrupt)
            .where(RunInterrupt.run_id == run.id, RunInterrupt.checkpoint_id == run.checkpoint_id)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            .limit(1)
        )
        if interrupt is None:
            return
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(
            RunFinishedEvent(
                thread_id=thread_id,
                run_id=proto_run_id,
                timestamp=ts,
                outcome=RunFinishedInterruptOutcome(interrupts=[build_ag_ui_interrupt(interrupt)]),
            )
        )
    elif state == RunState.COMPLETED:
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        final_msg = await db.scalar(
            select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT)
        )
        if final_msg is not None:
            if final_msg.content and final_msg.content != last_text:
                msg_id = str(uuid4())
                out.append(TextMessageStartEvent(message_id=msg_id, role="assistant", timestamp=ts))
                out.append(TextMessageContentEvent(message_id=msg_id, delta=final_msg.content, timestamp=ts))
                out.append(TextMessageEndEvent(message_id=msg_id, timestamp=ts))
                final_msg.ag_ui_message_id = msg_id
            elif last_text_id:
                final_msg.ag_ui_message_id = last_text_id
        out.append(
            RunFinishedEvent(
                thread_id=thread_id,
                run_id=proto_run_id,
                timestamp=ts,
                outcome=RunFinishedSuccessOutcome(),
            )
        )
    elif state == RunState.CANCELLED:
        latest_interrupt = await db.scalar(
            select(RunInterrupt)
            .where(RunInterrupt.run_id == run.id, RunInterrupt.state == InterruptState.CANCELLED)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            .limit(1)
        )
        if not open_run and latest_interrupt is not None and latest_interrupt.ag_ui_run_id:
            proto_run_id = latest_interrupt.ag_ui_run_id
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(
            RunFinishedEvent(
                thread_id=thread_id,
                run_id=proto_run_id,
                timestamp=ts,
                outcome=RunFinishedCancelledOutcome(),
            )
        )
    elif state in (RunState.FAILED, RunState.TIMED_OUT):
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(
            RunErrorEvent(
                message=MODEL_AVAILABILITY_MESSAGES.get(run.failure_code, "本轮运行未完成"),
                code=run.failure_code or str(state),
                timestamp=ts,
            )
        )

    if out:
        await append_system_ag_ui_events(db, run, [serialize_ag_ui_event(ev) for ev in out])
        queue_run_notification(db, run.id, terminal=(state in TERMINAL_STATES))


def register_ag_ui_delivery_hook() -> None:
    register_run_state_listener("ag_ui_terminal_events", emit_terminal_ag_ui_events)


register_ag_ui_delivery_hook()
