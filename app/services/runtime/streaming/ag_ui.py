# -*- coding: utf-8 -*-
"""AG-UI 1.0 流式桥接器：实时 token 经 Redis Stream 推送，PG 仅持久化结构边界事件（零 ag_ui_chunks 切片）。"""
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
from app.core.enums.run import InterruptKind, InterruptState, RunState, describe_run_failure
from app.core.enums.tool import SessionApprovalScope
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.services.providers.availability import MODEL_AVAILABILITY_MESSAGES
from app.services.runtime.attempts import (
    AttemptRef,
    RunConflictError,
    RunNotFoundError,
    RunningEventDraft,
    TERMINAL_STATES,
    append_running_events,
    append_system_ag_ui_events,
    build_ag_ui_draft,
    max_ag_ui_seq,
    queue_run_notification,
)
from app.services.runtime.contracts import register_run_state_listener
from app.services.runtime.interrupts import interrupt_output
from app.services.runtime.streaming.bus import buffered_tail_seq, publish_ag_ui_frame
EVENT_ADAPTER = TypeAdapter(Event)
_COALESCE_EVENT_TYPES = frozenset({
    EventType.TEXT_MESSAGE_CONTENT.value,
    EventType.REASONING_MESSAGE_CONTENT.value,
    EventType.TOOL_CALL_ARGS.value,
})
_STREAM_END = object()
def _now_ms() -> int:
    return int(time.time() * 1000)
def serialize_ag_ui_event(event: BaseEvent) -> dict[str, Any]:
    return event.model_dump(mode="json", by_alias=True, exclude_none=True)
def build_ag_ui_interrupt(interrupt: RunInterrupt, *, allowed_scopes: Sequence[str] | None = None) -> Interrupt:
    """将持久化 RunInterrupt 映射为标准 AG-UI 1.0 Interrupt（覆盖 5 类活跃中断）。"""
    payload = interrupt.payload or {}
    expires_at = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
    kind = InterruptKind(str(interrupt.kind or InterruptKind.TOOL_APPROVAL.value))
    if kind == InterruptKind.USER_QUESTION:
        q = payload.get("question")
        meta: dict[str, Any] = {"kind": kind.value, "question": q}
        if isinstance(payload.get("questions"), list):
            meta["questions"] = payload["questions"]
        return Interrupt(id=interrupt.id, reason=kind.value, message=(q or {}).get("question") or "请回答以下问题以继续", expires_at=expires_at, metadata=meta)
    if kind == InterruptKind.DELEGATION:
        return Interrupt(id=interrupt.id, reason=kind.value, message="正在等待协作成员完成交付", expires_at=expires_at, metadata={"kind": kind.value,
            "childRunIds": payload.get("child_run_ids", [])})
    if kind in (InterruptKind.TIMER, InterruptKind.EXTERNAL_EVENT):
        return Interrupt(id=interrupt.id, reason=kind.value, message=str(payload.get("reason") or "正在等待外部事件或定时唤醒"), expires_at=expires_at,
            metadata={"kind": kind.value, **payload})
    actions = list(payload.get("actions") or ())
    first_call_id = actions[0].get("call_id") if len(actions) == 1 and isinstance(actions[0], Mapping) else None
    raw_scopes = allowed_scopes if allowed_scopes is not None else payload.get("allowed_scopes")
    scopes = [str(s) for s in raw_scopes if s] if isinstance(raw_scopes, (list, tuple)) else []
    return Interrupt(
        id=interrupt.id, reason=InterruptKind.TOOL_APPROVAL.value, message="工具调用需要你的确认",
        tool_call_id=first_call_id if isinstance(first_call_id, str) and first_call_id else None,
        expires_at=expires_at,
        metadata={"kind": InterruptKind.TOOL_APPROVAL.value, "actions": actions, "allowed_scopes": scopes or [SessionApprovalScope.ONCE.value]},
    )
class _ManagedAGUIEventStream(AGUIEventStream[Any, Any]):
    def __init__(self, *args: Any, suppress_run_started: bool = False, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._suppress_run_started = suppress_run_started
    async def before_stream(self) -> AsyncIterator[BaseEvent]:
        if self._suppress_run_started:
            return
        async for ev in super().before_stream():
            yield ev
    async def after_stream(self) -> AsyncIterator[BaseEvent]:
        return
        yield
    async def on_error(self, error: Exception) -> AsyncIterator[BaseEvent]:
        self._error = True
        return
        yield
class AGUIEventBridge:
    """将 Pydantic AI 流事件经 AGUIEventStream 实时推入 Redis Stream，PG 仅落盘结构边界与闭合增量。"""
    def __init__(
        self, *, sessions: async_sessionmaker[AsyncSession], run_id: str, thread_id: str,
        protocol_run_id: str, attempt: AttemptRef, publish_text: bool = True,
        publish_reasoning: bool = True, flush_interval_ms: int = 150, flush_max_chars: int = 1024,
        suppress_run_started: bool = False,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._attempt = attempt
        self._publish_text = publish_text
        self._publish_reasoning = publish_reasoning
        self._flush_interval = max(0.0, flush_interval_ms / 1000.0)
        self._flush_max_chars = max(64, int(flush_max_chars))
        self._stream = _ManagedAGUIEventStream(
            run_input=RunAgentInput(thread_id=thread_id, run_id=protocol_run_id, state={}, messages=[], tools=[], context=[], forwarded_props={},
                protocol_version="1.0"),
            ag_ui_version="1.0.0", include_usage=True, suppress_run_started=suppress_run_started,
        )
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._consumer_task: asyncio.Task[None] | None = None
        self._pending_live: dict[str, Any] | None = None
        self._pending_pg: dict[str, Any] | None = None
        self._pending_chars = 0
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
            pg_seq = await max_ag_ui_seq(db, self._run_id)
        self._prev_seq = max(pg_seq, await buffered_tail_seq(self._run_id))
        self._consumer_task = asyncio.create_task(self._consume())
    def _should_forward(self, event: NativeEvent) -> bool:
        if isinstance(event, (PartStartEvent, PartEndEvent)):
            return not ((isinstance(event.part, ThinkingPart) and not self._publish_reasoning) or (isinstance(event.part,
                TextPart) and not self._publish_text))
        if isinstance(event, PartDeltaEvent):
            return not ((isinstance(event.delta, ThinkingPartDelta) and not self._publish_reasoning) or (isinstance(event.delta,
                TextPartDelta) and not self._publish_text))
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
            if self._pending_live is not None:
                timeout = max(0.005, self._flush_interval - (time.monotonic() - self._last_flush))
                try:
                    item = await asyncio.wait_for(self._queue.get(), timeout=timeout)
                except TimeoutError:
                    await self._flush_live()
                    continue
            else:
                item = await self._queue.get()
            if item is _STREAM_END:
                return
            if isinstance(item, BaseException):
                raise item
            yield item
    async def _persist_drafts(self, drafts: Sequence[RunningEventDraft], *, allow_cancel_requested: bool = False) -> bool:
        if not drafts:
            return True
        try:
            async with self._sessions.begin() as db:
                await append_running_events(db, self._run_id, self._attempt, drafts, allow_cancel_requested=allow_cancel_requested)
        except RunConflictError:
            return False
        return True
    async def _flush_live(self) -> None:
        ev = self._pending_live
        if ev is None:
            return
        self._pending_live, self._pending_chars, self._last_flush = None, 0, time.monotonic()
        prev_seq = self._prev_seq
        frame_seq = prev_seq + 1
        self._prev_seq = frame_seq
        await publish_ag_ui_frame(self._run_id, frame_seq, prev_seq, ev)
    async def _handle_event(self, payload: dict[str, Any]) -> None:
        ev_type = payload.get("type")
        if ev_type == EventType.TEXT_MESSAGE_START.value and isinstance(payload.get("messageId"), str):
            self.last_text_message_id = payload["messageId"]
        if ev_type in _COALESCE_EVENT_TYPES:
            key_field = "toolCallId" if ev_type == EventType.TOOL_CALL_ARGS.value else "messageId"
            raw_delta = payload.get("delta")
            delta = raw_delta if isinstance(raw_delta, str) else ""
            if self._pending_pg is not None and self._pending_pg.get("type") == ev_type and self._pending_pg.get(key_field) == payload.get(key_field):
                self._pending_pg["delta"] = f"{self._pending_pg.get('delta', '')}{delta}"
            else:
                self._pending_pg = dict(payload)
            if self._pending_live is not None and self._pending_live.get("type") == ev_type and self._pending_live.get(key_field) == payload.get(key_field):
                self._pending_live["delta"] = f"{self._pending_live.get('delta', '')}{delta}"
                self._pending_chars += len(delta)
            else:
                if self._pending_live is not None:
                    await self._flush_live()
                self._pending_live, self._pending_chars, self._last_flush = dict(payload), len(delta), time.monotonic()
            if self._pending_chars >= self._flush_max_chars or (time.monotonic() - self._last_flush) >= self._flush_interval:
                await self._flush_live()
            return
        if self._pending_live is not None:
            await self._flush_live()
        drafts: list[RunningEventDraft] = []
        if self._pending_pg is not None:
            pg_ev, self._pending_pg = self._pending_pg, None
            if pg_ev.get("delta"):
                pg_seq = self._prev_seq + 1
                self._prev_seq = pg_seq
                drafts.append(build_ag_ui_draft(pg_ev, ag_ui_seq=pg_seq))
        prev_seq = self._prev_seq
        seq = prev_seq + 1
        self._prev_seq = seq
        drafts.append(build_ag_ui_draft(payload, ag_ui_seq=seq))
        if await self._persist_drafts(drafts):
            await publish_ag_ui_frame(self._run_id, seq, prev_seq, payload)
    async def _consume(self) -> None:
        try:
            async for ev in self._stream.transform_stream(self._iter_native()):
                await self._handle_event(serialize_ag_ui_event(ev))
        finally:
            if self._pending_live is not None:
                await self._flush_live()
            if self._pending_pg is not None:
                pg_ev, self._pending_pg = self._pending_pg, None
                if pg_ev.get("delta"):
                    pg_seq = self._prev_seq + 1
                    self._prev_seq = pg_seq
                    await self._persist_drafts([build_ag_ui_draft(pg_ev, ag_ui_seq=pg_seq)])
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
async def _latest_ag_ui_context(db: AsyncSession, run: AgentRun) -> tuple[str, bool, str | None, str]:
    """仅查最新生命周期事件与末条 TEXT_MESSAGE_START 之后的文本（避免全表扫描）。"""
    lifecycle = await db.scalar(
        select(AgentRunEvent)
        .where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type.in_((EventType.RUN_STARTED.value, EventType.RUN_FINISHED.value,
            EventType.RUN_ERROR.value)))
        .order_by(AgentRunEvent.sequence.desc()).limit(1)
    )
    proto_run_id = run.ag_ui_run_id or run.id
    open_run = False
    if lifecycle is not None:
        ev = lifecycle.details if isinstance(lifecycle.details, dict) else {}
        if lifecycle.event_type == EventType.RUN_STARTED.value:
            open_run = True
            if isinstance(ev.get("runId"), str) and ev["runId"]:
                proto_run_id = ev["runId"]
    last_start = await db.scalar(
        select(AgentRunEvent).where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type == EventType.TEXT_MESSAGE_START.value)
        .order_by(AgentRunEvent.sequence.desc()).limit(1)
    )
    if last_start is None:
        return proto_run_id, open_run, None, ""
    start_ev = last_start.details if isinstance(last_start.details, dict) else {}
    last_text_id = start_ev.get("messageId") if isinstance(start_ev.get("messageId"), str) else None
    chunks = (await db.execute(
        select(AgentRunEvent.content, AgentRunEvent.details)
        .where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type == EventType.TEXT_MESSAGE_CONTENT.value, AgentRunEvent.sequence > last_start.sequence)
        .order_by(AgentRunEvent.sequence.asc())
    )).all()
    parts = [
        str(det.get("delta")) if isinstance(det, dict) and isinstance(det.get("delta"), str) else str(c or "")
        for c, det in chunks
        if not isinstance(det, dict) or det.get("messageId") == last_text_id
    ]
    return proto_run_id, open_run, last_text_id, "".join(parts)
async def emit_terminal_ag_ui_events(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    del now
    if state not in TERMINAL_STATES and state != RunState.INTERRUPTED:
        return
    thread_id = run.session_id or run.id
    proto_run_id, open_run, last_text_id, last_text = await _latest_ag_ui_context(db, run)
    ts = _now_ms()
    out: list[BaseEvent] = []
    if state == RunState.INTERRUPTED:
        intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id,
            RunInterrupt.checkpoint_id == run.checkpoint_id).order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc()).limit(1))
        if intr is None:
            return
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        scopes: list[str] | None = None
        if intr.kind == InterruptKind.TOOL_APPROVAL:
            with suppress(ValueError, RunNotFoundError):
                enriched = await interrupt_output(db, intr, run.owner_id, run_settings=db.info.get("_interrupt_run_settings"))
                if isinstance(raw := (enriched.get("allowed_scopes") if isinstance(enriched, Mapping) else None), list):
                    scopes = [str(s) for s in raw if s]
        out.append(RunFinishedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts,
            outcome=RunFinishedInterruptOutcome(interrupts=[build_ag_ui_interrupt(intr, allowed_scopes=scopes)])))
    elif state == RunState.COMPLETED:
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        final_msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))
        if final_msg is not None:
            if final_msg.content and final_msg.content != last_text:
                delta = final_msg.content[len(last_text):].lstrip("\n") if (last_text and final_msg.content.startswith(last_text)) else final_msg.content
                if delta:
                    mid = str(uuid4())
                    out.extend((TextMessageStartEvent(message_id=mid, role="assistant", timestamp=ts), TextMessageContentEvent(message_id=mid, delta=delta,
                        timestamp=ts), TextMessageEndEvent(message_id=mid, timestamp=ts)))
                    final_msg.ag_ui_message_id = last_text_id if (last_text and final_msg.content.startswith(last_text) and last_text_id) else mid
            elif last_text_id:
                final_msg.ag_ui_message_id = last_text_id
        out.append(RunFinishedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, outcome=RunFinishedSuccessOutcome()))
    elif state == RunState.CANCELLED:
        latest_intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id,
            RunInterrupt.state == InterruptState.CANCELLED).order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc()).limit(1))
        if not open_run and latest_intr is not None and latest_intr.ag_ui_run_id:
            proto_run_id = latest_intr.ag_ui_run_id
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(RunFinishedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, outcome=RunFinishedCancelledOutcome()))
    elif state in (RunState.FAILED, RunState.TIMED_OUT):
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(RunErrorEvent(message=MODEL_AVAILABILITY_MESSAGES.get(run.failure_code or "") or describe_run_failure(run.failure_code),
            code=run.failure_code or str(state), timestamp=ts))
    if out:
        await append_system_ag_ui_events(db, run, [serialize_ag_ui_event(ev) for ev in out])
        queue_run_notification(db, run.id, terminal=(state in TERMINAL_STATES))
def register_ag_ui_delivery_hook() -> None:
    register_run_state_listener("ag_ui_terminal_events", emit_terminal_ag_ui_events)
