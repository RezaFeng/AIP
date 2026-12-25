# -*- coding: utf-8 -*-
"""AG-UI 1.0 流式桥接器：实时 token 经 Redis Stream 推送，PG 仅持久化结构边界事件。"""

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
from opentelemetry import context as otel_context
from pydantic import TypeAdapter
from pydantic_ai.exceptions import RunCancelled
from pydantic_ai.messages import (
    CapabilityEvent,
    PartDeltaEvent,
    PartEndEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
    ToolCallPart,
)
from pydantic_ai.ui import NativeEvent
from pydantic_ai.ui.ag_ui import AGUIEventStream
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, InterruptState, RunState, describe_run_failure
from app.core.enums.tool import SessionApprovalScope
from app.core.telemetry import record_span
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.services.providers.availability import MODEL_AVAILABILITY_MESSAGES
from app.services.runtime.attempts import (
    TERMINAL_STATES,
    AttemptRef,
    RunConflictError,
    RunNotFoundError,
    RunningEventDraft,
    append_running_events,
    append_system_ag_ui_events,
    build_ag_ui_draft,
    max_ag_ui_seq,
    queue_run_notification,
)
from app.services.runtime.contracts import register_run_state_listener
from app.services.runtime.interrupts import interrupt_output
from app.services.runtime.streaming.bus import buffered_tail_seq, publish_ag_ui_frame
from app.services.runtime.streaming.tool_activity import ToolActivityTracker

EVENT_ADAPTER = TypeAdapter(Event)
_COALESCE_EVENT_TYPES = frozenset({EventType.TEXT_MESSAGE_CONTENT.value, EventType.REASONING_MESSAGE_CONTENT.value, EventType.TOOL_CALL_ARGS.value})
_STREAM_END = object()


def serialize_ag_ui_event(event: BaseEvent) -> dict[str, Any]:
    return event.model_dump(mode="json", by_alias=True, exclude_none=True)


def build_ag_ui_interrupt(interrupt: RunInterrupt, *, allowed_scopes: Sequence[str] | None = None) -> Interrupt:
    payload = interrupt.payload or {}
    expires_at = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
    kind = InterruptKind(str(interrupt.kind or InterruptKind.TOOL_APPROVAL.value))
    if kind == InterruptKind.USER_QUESTION:
        q = payload.get("question")
        meta: dict[str, Any] = {
            "kind": kind.value,
            "question": q,
            **({"questions": payload["questions"]} if isinstance(payload.get("questions"), list) else {}),
        }
        return Interrupt(id=interrupt.id, reason=kind.value, message=(q or {}).get("question") or "请回答以下问题以继续", expires_at=expires_at, metadata=meta)
    if kind == InterruptKind.DELEGATION:
        return Interrupt(
            id=interrupt.id,
            reason=kind.value,
            message="正在等待协作成员完成交付",
            expires_at=expires_at,
            metadata={"kind": kind.value, "childRunIds": payload.get("child_run_ids", [])},
        )
    if kind in (InterruptKind.TIMER, InterruptKind.EXTERNAL_EVENT):
        return Interrupt(
            id=interrupt.id,
            reason=kind.value,
            message=str(payload.get("reason") or "正在等待外部事件或定时唤醒"),
            expires_at=expires_at,
            metadata={"kind": kind.value, **payload},
        )
    actions = list(payload.get("actions") or ())
    first_cid = actions[0].get("call_id") if len(actions) == 1 and isinstance(actions[0], Mapping) else None
    raw_scopes = allowed_scopes if allowed_scopes is not None else payload.get("allowed_scopes")
    scopes = [str(s) for s in raw_scopes if s] if isinstance(raw_scopes, (list, tuple)) else []
    return Interrupt(
        id=interrupt.id,
        reason=InterruptKind.TOOL_APPROVAL.value,
        message="工具调用需要你的确认",
        tool_call_id=first_cid if isinstance(first_cid, str) and first_cid else None,
        expires_at=expires_at,
        metadata={"kind": InterruptKind.TOOL_APPROVAL.value, "actions": actions, "allowed_scopes": scopes or [SessionApprovalScope.ONCE.value]},
    )


class _ManagedAGUIEventStream(AGUIEventStream[Any, Any]):
    def __init__(self, *args: Any, suppress_run_started: bool = False, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._suppress_run_started = suppress_run_started
        self._activity = ToolActivityTracker()

    async def before_stream(self) -> AsyncIterator[BaseEvent]:
        if not self._suppress_run_started:
            async for ev in super().before_stream():
                yield ev

    async def after_stream(self) -> AsyncIterator[BaseEvent]:
        return
        yield

    async def on_error(self, error: Exception) -> AsyncIterator[BaseEvent]:
        self._error = True
        return
        yield

    async def handle_tool_call_end(self, part: ToolCallPart) -> AsyncIterator[BaseEvent]:
        async for ev in super().handle_tool_call_end(part):
            yield ev
        if (snapshot := self._activity.on_call_end(part)) is not None:
            yield snapshot

    async def handle_capability_event(self, event: CapabilityEvent) -> AsyncIterator[BaseEvent]:
        if (snapshot := self._activity.on_capability(event)) is not None:
            yield snapshot


class AGUIEventBridge:
    def __init__(
        self,
        *,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        thread_id: str,
        protocol_run_id: str,
        attempt: AttemptRef,
        publish_text: bool = True,
        publish_reasoning: bool = True,
        flush_interval_ms: int = 150,
        flush_max_chars: int = 1024,
        suppress_run_started: bool = False,
    ) -> None:
        self._sessions, self._run_id, self._attempt = sessions, run_id, attempt
        self._publish_text, self._publish_reasoning = publish_text, publish_reasoning
        self._flush_interval, self._flush_max_chars = max(0.0, flush_interval_ms / 1000.0), max(64, int(flush_max_chars))
        self._stream = _ManagedAGUIEventStream(
            run_input=RunAgentInput(
                thread_id=thread_id, run_id=protocol_run_id, state={}, messages=[], tools=[], context=[], forwarded_props={}, protocol_version="1.0"
            ),
            ag_ui_version="1.0.0",
            include_usage=True,
            suppress_run_started=suppress_run_started,
        )
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._consumer_task: asyncio.Task[None] | None = None
        self._pending_live: dict[str, Any] | None = None
        self._pending_pg: dict[str, Any] | None = None
        self._pending_chars, self._last_flush, self._prev_seq, self._closed = 0, time.monotonic(), 0, False
        self._first_delta_flushed: set[tuple[str, Any]] = set()
        self.last_text_message_id: str | None = None
        self._step_text_chunks: list[str] = []
        self._otel_ctx: otel_context.Context | None = None
        self._t_start_ns: int = 0
        self._events_total = 0
        self._live_frames = 0
        self._pg_batches = 0
        self._pg_persist_ms_total = 0.0
        self._pg_persist_ms_max = 0.0
        self._queue_wait_ms_total = 0.0
        self._queue_wait_ms_max = 0.0

    current_step_text = property(lambda self: "".join(self._step_text_chunks))

    def reset_step_text(self) -> None:
        self._step_text_chunks.clear()

    async def start(self) -> None:
        if self._consumer_task is not None:
            return
        self._otel_ctx = otel_context.get_current()
        self._t_start_ns = time.time_ns()
        async with self._sessions() as db:
            pg_seq = await max_ag_ui_seq(db, self._run_id)
        self._prev_seq = max(pg_seq, await buffered_tail_seq(self._run_id))
        self._consumer_task = asyncio.create_task(self._consume())

    def _should_forward(self, event: NativeEvent) -> bool:
        if isinstance(event, (PartStartEvent, PartEndEvent)):
            return not ((isinstance(event.part, ThinkingPart) and not self._publish_reasoning) or (isinstance(event.part, TextPart) and not self._publish_text))
        if isinstance(event, PartDeltaEvent):
            return not (
                (isinstance(event.delta, ThinkingPartDelta) and not self._publish_reasoning)
                or (isinstance(event.delta, TextPartDelta) and not self._publish_text)
            )
        return True

    async def push(self, event: NativeEvent) -> None:
        if self._closed or not self._should_forward(event):
            return
        if isinstance(event, PartStartEvent) and isinstance(event.part, TextPart) and event.part.content:
            self._step_text_chunks.append(event.part.content)
        elif isinstance(event, PartDeltaEvent) and isinstance(event.delta, TextPartDelta) and event.delta.content_delta:
            self._step_text_chunks.append(event.delta.content_delta)
        await self._queue.put((time.perf_counter(), event))

    async def _iter_native(self) -> AsyncIterator[NativeEvent]:
        while True:
            if self._pending_live is not None:
                try:
                    enqueued_at, item = await asyncio.wait_for(
                        self._queue.get(), timeout=max(0.005, self._flush_interval - (time.monotonic() - self._last_flush))
                    )
                except TimeoutError:
                    await self._flush_live()
                    continue
            else:
                enqueued_at, item = await self._queue.get()
            if item is _STREAM_END:
                return
            if isinstance(item, BaseException):
                raise item
            wait_ms = max(0.0, (time.perf_counter() - enqueued_at) * 1000.0)
            self._queue_wait_ms_total += wait_ms
            if wait_ms > self._queue_wait_ms_max:
                self._queue_wait_ms_max = wait_ms
            yield item

    async def _persist_drafts(self, drafts: Sequence[RunningEventDraft], *, allow_cancel_requested: bool = False) -> bool:
        if not drafts:
            return True
        t0 = time.perf_counter()
        try:
            async with self._sessions.begin() as db:
                await append_running_events(db, self._run_id, self._attempt, drafts, allow_cancel_requested=allow_cancel_requested)
        except RunConflictError:
            return False
        finally:
            self._pg_batches += 1
            ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
            self._pg_persist_ms_total += ms
            if ms > self._pg_persist_ms_max:
                self._pg_persist_ms_max = ms
        return True

    async def _flush_live(self) -> None:
        if (ev := self._pending_live) is None:
            return
        self._pending_live, self._pending_chars, self._last_flush = None, 0, time.monotonic()
        prev_seq = self._prev_seq
        next_seq = prev_seq + 1
        if await publish_ag_ui_frame(self._run_id, next_seq, prev_seq, ev):
            self._prev_seq = next_seq
            self._live_frames += 1

    async def _handle_event(self, payload: dict[str, Any]) -> None:
        self._events_total += 1
        ev_type = payload.get("type")
        if ev_type == EventType.TEXT_MESSAGE_START.value and isinstance(payload.get("messageId"), str):
            self.last_text_message_id = payload["messageId"]
        if ev_type in _COALESCE_EVENT_TYPES:
            key_field = "toolCallId" if ev_type == EventType.TOOL_CALL_ARGS.value else "messageId"
            delta = raw_delta if isinstance(raw_delta := payload.get("delta"), str) else ""
            if self._pending_pg is not None and self._pending_pg.get("type") == ev_type and self._pending_pg.get(key_field) == payload.get(key_field):
                self._pending_pg["delta"] = f"{self._pending_pg.get('delta', '')}{delta}"
            else:
                if self._pending_live is not None:
                    await self._flush_live()
                if self._pending_pg is not None:
                    prev_pg, self._pending_pg = self._pending_pg, None
                    if prev_pg.get("delta") and self._prev_seq > 0:
                        await self._persist_drafts([build_ag_ui_draft(prev_pg, ag_ui_seq=self._prev_seq)])
                self._pending_pg = dict(payload)
            if self._pending_live is not None and self._pending_live.get("type") == ev_type and self._pending_live.get(key_field) == payload.get(key_field):
                self._pending_live["delta"] = f"{self._pending_live.get('delta', '')}{delta}"
                self._pending_chars += len(delta)
            else:
                if self._pending_live is not None:
                    await self._flush_live()
                self._pending_live, self._pending_chars, self._last_flush = dict(payload), len(delta), time.monotonic()
            flush_key = (str(ev_type), payload.get(key_field))
            is_first_visible = (
                bool(delta.strip())
                and ev_type in (EventType.TEXT_MESSAGE_CONTENT.value, EventType.REASONING_MESSAGE_CONTENT.value)
                and flush_key not in self._first_delta_flushed
            )
            if is_first_visible:
                self._first_delta_flushed.add(flush_key)
                await self._flush_live()
            elif self._pending_chars >= self._flush_max_chars or (time.monotonic() - self._last_flush) >= self._flush_interval:
                await self._flush_live()
            return
        if self._pending_live is not None:
            await self._flush_live()
        drafts: list[RunningEventDraft] = []
        if self._pending_pg is not None:
            pg_ev, self._pending_pg = self._pending_pg, None
            if pg_ev.get("delta") and self._prev_seq > 0:
                drafts.append(build_ag_ui_draft(pg_ev, ag_ui_seq=self._prev_seq))
        prev_seq = self._prev_seq
        self._prev_seq = seq = prev_seq + 1
        drafts.append(build_ag_ui_draft(payload, ag_ui_seq=seq))
        if await self._persist_drafts(drafts):
            self._live_frames += 1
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
                if pg_ev.get("delta") and self._prev_seq > 0:
                    await self._persist_drafts([build_ag_ui_draft(pg_ev, ag_ui_seq=self._prev_seq)])

    async def close(self, *, error: Exception | None = None, cancelled: bool = False) -> None:
        if self._closed:
            return
        self._closed = True
        if self._consumer_task is None:
            return
        sentinel = RunCancelled("运行已取消") if cancelled else (error if error is not None else _STREAM_END)
        await self._queue.put((time.perf_counter(), sentinel))
        with suppress(asyncio.CancelledError, RunConflictError):
            await asyncio.shield(self._consumer_task)
        self._consumer_task = None
        if self._t_start_ns > 0:
            record_span(
                "loom.stream.bridge",
                self._t_start_ns,
                time.time_ns(),
                context=self._otel_ctx,
                attributes={
                    "loom.run_id": self._run_id,
                    "loom.stream.events_total": self._events_total,
                    "loom.stream.live_frames": self._live_frames,
                    "loom.stream.pg_batches": self._pg_batches,
                    "loom.stream.pg_persist_ms_total": round(self._pg_persist_ms_total, 3),
                    "loom.stream.pg_persist_ms_max": round(self._pg_persist_ms_max, 3),
                    "loom.stream.queue_wait_ms_total": round(self._queue_wait_ms_total, 3),
                    "loom.stream.queue_wait_ms_max": round(self._queue_wait_ms_max, 3),
                    "loom.stream.error": type(error).__name__ if error is not None else None,
                    "loom.stream.cancelled": cancelled,
                },
            )


async def emit_terminal_ag_ui_events(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    del now
    if state not in TERMINAL_STATES and state != RunState.INTERRUPTED:
        return
    thread_id, proto_run_id, open_run = run.session_id or run.id, run.ag_ui_run_id or run.id, False
    lifecycle = await db.scalar(
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run.id, AgentRunEvent.event_type.in_((EventType.RUN_STARTED.value, EventType.RUN_FINISHED.value, EventType.RUN_ERROR.value))
        )
        .order_by(AgentRunEvent.sequence.desc())
        .limit(1)
    )
    if lifecycle is not None and lifecycle.event_type == EventType.RUN_STARTED.value:
        open_run = True
        if isinstance(ev := lifecycle.details, dict) and isinstance(ev.get("runId"), str) and ev["runId"]:
            proto_run_id = ev["runId"]
    last_start = await db.scalar(
        select(AgentRunEvent)
        .where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type == EventType.TEXT_MESSAGE_START.value)
        .order_by(AgentRunEvent.sequence.desc())
        .limit(1)
    )
    last_text_id, last_text = None, ""
    if last_start is not None:
        last_text_id = (
            (last_start.details or {}).get("messageId")
            if isinstance(last_start.details, dict) and isinstance(last_start.details.get("messageId"), str)
            else None
        )
        chunks = (
            await db.execute(
                select(AgentRunEvent.content, AgentRunEvent.details)
                .where(
                    AgentRunEvent.run_id == run.id,
                    AgentRunEvent.event_type == EventType.TEXT_MESSAGE_CONTENT.value,
                    AgentRunEvent.sequence > last_start.sequence,
                )
                .order_by(AgentRunEvent.sequence.asc())
            )
        ).all()
        last_text = "".join(
            str(det["delta"]) if isinstance(det, dict) and isinstance(det.get("delta"), str) else str(c or "")
            for c, det in chunks
            if not isinstance(det, dict) or det.get("messageId") == last_text_id
        )
    ts, out = int(time.time() * 1000), []
    if state == RunState.INTERRUPTED:
        if (
            intr := await db.scalar(
                select(RunInterrupt)
                .where(RunInterrupt.run_id == run.id, RunInterrupt.checkpoint_id == run.checkpoint_id)
                .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
                .limit(1)
            )
        ) is None:
            return
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        scopes: list[str] | None = None
        if intr.kind == InterruptKind.TOOL_APPROVAL:
            with suppress(ValueError, RunNotFoundError):
                enriched = await interrupt_output(db, intr, run.owner_id, run_settings=db.info.get("_interrupt_run_settings"))
                if isinstance(raw := (enriched.get("allowed_scopes") if isinstance(enriched, Mapping) else None), list):
                    scopes = [str(s) for s in raw if s]
        out.append(
            RunFinishedEvent(
                thread_id=thread_id,
                run_id=proto_run_id,
                timestamp=ts,
                outcome=RunFinishedInterruptOutcome(interrupts=[build_ag_ui_interrupt(intr, allowed_scopes=scopes)]),
            )
        )
    elif state == RunState.COMPLETED:
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        if (
            final_msg := await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))
        ) is not None:
            if final_msg.content and final_msg.content != last_text:
                if delta := (
                    final_msg.content[len(last_text) :].lstrip("\n") if (last_text and final_msg.content.startswith(last_text)) else final_msg.content
                ):
                    mid = str(uuid4())
                    out.extend(
                        (
                            TextMessageStartEvent(message_id=mid, role="assistant", timestamp=ts),
                            TextMessageContentEvent(message_id=mid, delta=delta, timestamp=ts),
                            TextMessageEndEvent(message_id=mid, timestamp=ts),
                        )
                    )
                    final_msg.ag_ui_message_id = last_text_id if (last_text and final_msg.content.startswith(last_text) and last_text_id) else mid
            elif last_text_id:
                final_msg.ag_ui_message_id = last_text_id
        out.append(RunFinishedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, outcome=RunFinishedSuccessOutcome()))
    elif state == RunState.CANCELLED:
        latest_intr = await db.scalar(
            select(RunInterrupt)
            .where(RunInterrupt.run_id == run.id, RunInterrupt.state == InterruptState.CANCELLED)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            .limit(1)
        )
        if not open_run and latest_intr is not None and latest_intr.ag_ui_run_id:
            proto_run_id = latest_intr.ag_ui_run_id
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(RunFinishedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, outcome=RunFinishedCancelledOutcome()))
    elif state in (RunState.FAILED, RunState.TIMED_OUT):
        if not open_run:
            out.append(RunStartedEvent(thread_id=thread_id, run_id=proto_run_id, timestamp=ts, protocol_version="1.0"))
        out.append(
            RunErrorEvent(
                message=MODEL_AVAILABILITY_MESSAGES.get(run.failure_code or "") or describe_run_failure(run.failure_code),
                code=run.failure_code or str(state),
                timestamp=ts,
            )
        )
    if out:
        await append_system_ag_ui_events(db, run, [serialize_ag_ui_event(ev) for ev in out])
        queue_run_notification(db, run.id, terminal=(state in TERMINAL_STATES))


def register_ag_ui_delivery_hook() -> None:
    register_run_state_listener("ag_ui_terminal_events", emit_terminal_ag_ui_events)
