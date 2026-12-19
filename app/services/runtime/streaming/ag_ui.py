import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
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
    RunningEventDraft,
    STANDARD_AG_UI_EVENT_TYPES,
    append_running_events,
    append_system_ag_ui_events,
    build_ag_ui_draft,
    max_ag_ui_seq,
    replay_ag_ui_frames,
)
from app.services.runtime.contracts import register_run_state_listener
from app.services.runtime.interrupts import interrupt_output
from app.services.runtime.attempts import TERMINAL_STATES, AttemptRef, RunConflictError, RunNotFoundError, queue_run_notification
from app.services.runtime.streaming.bus import buffered_tail_seq, publish_ag_ui_frame

EVENT_ADAPTER = TypeAdapter(Event)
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


def build_ag_ui_interrupt(
    interrupt: RunInterrupt,
    *,
    allowed_scopes: Sequence[str] | None = None,
) -> Interrupt:
    """将数据库持久化 RunInterrupt 映射为标准 AG-UI 1.0 Interrupt 对象。"""
    payload = interrupt.payload or {}
    expires_at = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
    kind = InterruptKind(str(interrupt.kind or InterruptKind.TOOL_APPROVAL.value))
    if kind == InterruptKind.USER_QUESTION:
        question = payload.get("question")
        meta: dict[str, Any] = {"kind": InterruptKind.USER_QUESTION.value, "question": question}
        if isinstance(payload.get("questions"), list):
            meta["questions"] = payload["questions"]
        return Interrupt(
            id=interrupt.id,
            reason=InterruptKind.USER_QUESTION.value,
            message=(question or {}).get("question") or "请回答以下问题以继续",
            expires_at=expires_at,
            metadata=meta,
        )
    if kind == InterruptKind.DELEGATION:
        return Interrupt(
            id=interrupt.id,
            reason=InterruptKind.DELEGATION.value,
            message="正在等待协作成员完成交付",
            expires_at=expires_at,
            metadata={"kind": InterruptKind.DELEGATION.value, "childRunIds": payload.get("child_run_ids", [])},
        )
    if kind in (InterruptKind.TIMER, InterruptKind.EXTERNAL_EVENT):
        return Interrupt(
            id=interrupt.id,
            reason=kind.value,
            message=str(payload.get("reason") or "正在等待外部事件或定时唤醒"),
            expires_at=expires_at,
            metadata={"kind": kind.value, **payload},
        )
    if kind == InterruptKind.STAGNATION_ALERT:
        return Interrupt(
            id=interrupt.id,
            reason=InterruptKind.STAGNATION_ALERT.value,
            message=str(payload.get("reason") or "检测到语义停滞，请确认后续方向"),
            expires_at=expires_at,
            metadata={
                "kind": InterruptKind.STAGNATION_ALERT.value,
                "code": payload.get("code"),
                "reason": payload.get("reason"),
                "diagnostics": payload.get("diagnostics") or {},
                "suggested_prompts": payload.get("suggested_prompts") or [],
                "allowed_scopes": [SessionApprovalScope.ONCE.value],
            },
        )
    if kind == InterruptKind.TOOL_RECONCILIATION:
        raw_actions = list(payload.get("actions") or ())
        allowed_outcomes = list(
            payload.get("reconciliation_options")
            or ("confirm_succeeded", "confirm_not_executed", "close_unresolved")
        )
        safe_actions: list[dict[str, Any]] = []
        for item in raw_actions:
            if not isinstance(item, Mapping):
                continue
            tool_name = str(item.get("name") or item.get("tool_name") or "").strip()
            call_id = str(item.get("call_id") or "").strip()
            args_digest = str(item.get("args_digest") or "").strip()
            raw_summary = item.get("args_summary")
            args_summary = (
                raw_summary.strip()
                if isinstance(raw_summary, str) and raw_summary.strip()
                else (f"args_sha256:{args_digest[:12]}" if args_digest else "")
            )
            item_outcomes = item.get("allowed_outcomes")
            safe_actions.append(
                {
                    "action_id": item.get("action_id"),
                    "call_id": call_id,
                    "name": tool_name,
                    "tool_name": tool_name,
                    "args": {"digest": args_digest or None, "summary": args_summary},
                    "args_digest": args_digest or None,
                    "args_summary": args_summary,
                    "recovery": item.get("recovery"),
                    "dispatched_at": item.get("dispatched_at"),
                    "allowed_outcomes": (
                        list(item_outcomes)
                        if isinstance(item_outcomes, (list, tuple)) and item_outcomes
                        else list(allowed_outcomes)
                    ),
                }
            )
        first_call_id = safe_actions[0].get("call_id") if len(safe_actions) == 1 else None
        return Interrupt(
            id=interrupt.id,
            reason=InterruptKind.TOOL_RECONCILIATION.value,
            message="存在结果未确认的外部写操作，请核对后提交明确结论",
            tool_call_id=first_call_id if isinstance(first_call_id, str) and first_call_id else None,
            expires_at=expires_at,
            metadata={
                "kind": InterruptKind.TOOL_RECONCILIATION.value,
                "committed_step_id": payload.get("committed_step_id"),
                "actions": safe_actions,
                "allowed_outcomes": list(allowed_outcomes),
                "reconciliation_options": list(allowed_outcomes),
                "allowed_scopes": [SessionApprovalScope.ONCE.value],
            },
        )
    actions = list(payload.get("actions") or ())
    first_call_id = actions[0].get("call_id") if len(actions) == 1 and isinstance(actions[0], Mapping) else None
    raw_scopes = allowed_scopes if allowed_scopes is not None else payload.get("allowed_scopes")
    resolved_scopes = [str(scope) for scope in raw_scopes if scope] if isinstance(raw_scopes, (list, tuple)) else []
    if not resolved_scopes:
        resolved_scopes = [SessionApprovalScope.ONCE.value]
    return Interrupt(
        id=interrupt.id,
        reason=InterruptKind.TOOL_APPROVAL.value,
        message="工具调用需要你的确认",
        tool_call_id=first_call_id if isinstance(first_call_id, str) and first_call_id else None,
        expires_at=expires_at,
        metadata={
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "actions": actions,
            "allowed_scopes": resolved_scopes,
        },
    )


class _ManagedAGUIEventStream(AGUIEventStream[Any, Any]):
    """基于原生 AGUIEventStream 的流式转换器；终态 RUN_FINISHED/RUN_ERROR 交由单库 ACID 状态事务原子落盘。"""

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


@dataclass(slots=True)
class _FoldedBlock:
    """流式增量块内存折叠态：记录首帧序号与每帧字符长度，边界事件到来时单行落库。"""

    event_type: str
    key_field: str
    key_value: Any
    template: dict[str, Any]
    start_seq: int
    end_seq: int
    parts: list[str]
    lens: list[int]


class AGUIEventBridge:
    """将 Pydantic AI 原生流事件经 AGUIEventStream.transform_stream() 实时推送至流缓冲，仅在结构边界折叠落库。"""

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
        redis_enabled: bool = False,
        suppress_run_started: bool = False,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._attempt = attempt
        self._publish_text = publish_text
        self._publish_reasoning = publish_reasoning
        self._flush_interval = max(0.0, flush_interval_ms / 1000.0)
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
        self._stream = _ManagedAGUIEventStream(
            run_input=run_input,
            ag_ui_version="1.0.0",
            include_usage=True,
            suppress_run_started=suppress_run_started,
        )
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._consumer_task: asyncio.Task[None] | None = None
        self._pending_live_event: dict[str, Any] | None = None
        self._pending_live_chars = 0
        self._last_live_flush = time.monotonic()
        self._active_block: _FoldedBlock | None = None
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
        buf_seq = await buffered_tail_seq(self._run_id, redis_enabled=self._redis_enabled)
        self._prev_seq = max(pg_seq, buf_seq)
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
            if self._pending_live_event is not None:
                elapsed = time.monotonic() - self._last_live_flush
                timeout = max(0.005, self._flush_interval - elapsed)
                try:
                    item = await asyncio.wait_for(self._queue.get(), timeout=timeout)
                except TimeoutError:
                    await self._emit_pending_live_chunk()
                    continue
            else:
                item = await self._queue.get()
            if item is _STREAM_END:
                return
            if isinstance(item, BaseException):
                raise item
            yield item

    def _pop_active_block_draft(self) -> RunningEventDraft | None:
        block = self._active_block
        if block is None:
            return None
        self._active_block = None
        full_delta = "".join(block.parts)
        details = dict(block.template)
        details["delta"] = full_delta
        return build_ag_ui_draft(
            details,
            ag_ui_seq=block.end_seq,
            ag_ui_chunks={"start": block.start_seq, "lens": list(block.lens)},
        )

    async def _persist_drafts(
        self,
        drafts: Sequence[RunningEventDraft],
        *,
        allow_cancel_requested: bool = False,
    ) -> bool:
        if not drafts:
            return True
        try:
            async with self._sessions.begin() as db:
                await append_running_events(
                    db,
                    self._run_id,
                    self._attempt,
                    drafts,
                    allow_cancel_requested=allow_cancel_requested,
                )
        except RunConflictError:
            return False
        return True

    async def _emit_pending_live_chunk(self) -> None:
        ev = self._pending_live_event
        if ev is None:
            return
        self._pending_live_event = None
        self._pending_live_chars = 0
        self._last_live_flush = time.monotonic()

        ev_type = str(ev.get("type") or "")
        key_field = "toolCallId" if ev_type == EventType.TOOL_CALL_ARGS.value else "messageId"
        key_val = ev.get(key_field)
        raw_delta = ev.get("delta")
        delta_text = raw_delta if isinstance(raw_delta, str) else ""

        if self._active_block is not None and (
            self._active_block.event_type != ev_type or self._active_block.key_value != key_val
        ):
            prev_draft = self._pop_active_block_draft()
            if prev_draft is not None:
                await self._persist_drafts([prev_draft])

        prev_seq = self._prev_seq
        frame_seq = prev_seq + 1
        self._prev_seq = frame_seq

        if self._active_block is None:
            self._active_block = _FoldedBlock(
                event_type=ev_type,
                key_field=key_field,
                key_value=key_val,
                template=dict(ev),
                start_seq=frame_seq,
                end_seq=frame_seq,
                parts=[delta_text],
                lens=[len(delta_text)],
            )
        else:
            self._active_block.end_seq = frame_seq
            self._active_block.parts.append(delta_text)
            self._active_block.lens.append(len(delta_text))

        await publish_ag_ui_frame(
            self._run_id,
            frame_seq,
            prev_seq,
            ev,
            redis_enabled=self._redis_enabled,
        )

    async def _handle_event(self, payload: dict[str, Any]) -> None:
        ev_type = payload.get("type")
        if ev_type == EventType.TEXT_MESSAGE_START.value and isinstance(payload.get("messageId"), str):
            self.last_text_message_id = payload["messageId"]
        if ev_type in _COALESCE_EVENT_TYPES:
            key_field = "toolCallId" if ev_type == EventType.TOOL_CALL_ARGS.value else "messageId"
            raw_delta = payload.get("delta")
            delta = raw_delta if isinstance(raw_delta, str) else ""
            if self._pending_live_event is not None:
                if (
                    self._pending_live_event.get("type") == ev_type
                    and self._pending_live_event.get(key_field) == payload.get(key_field)
                ):
                    self._pending_live_event["delta"] = f"{self._pending_live_event.get('delta', '')}{delta}"
                    self._pending_live_chars += len(delta)
                else:
                    await self._emit_pending_live_chunk()
                    self._pending_live_event = dict(payload)
                    self._pending_live_chars = len(delta)
                    self._last_live_flush = time.monotonic()
            else:
                self._pending_live_event = dict(payload)
                self._pending_live_chars = len(delta)
                self._last_live_flush = time.monotonic()
            if (
                self._pending_live_chars >= self._flush_max_chars
                or (time.monotonic() - self._last_live_flush) >= self._flush_interval
            ):
                await self._emit_pending_live_chunk()
            return

        if self._pending_live_event is not None:
            await self._emit_pending_live_chunk()
        prev_seq = self._prev_seq
        boundary_seq = prev_seq + 1
        self._prev_seq = boundary_seq
        drafts: list[RunningEventDraft] = []
        folded = self._pop_active_block_draft()
        if folded is not None:
            drafts.append(folded)
        drafts.append(build_ag_ui_draft(payload, ag_ui_seq=boundary_seq))
        committed = await self._persist_drafts(drafts)
        if committed:
            await publish_ag_ui_frame(
                self._run_id,
                boundary_seq,
                prev_seq,
                payload,
                redis_enabled=self._redis_enabled,
            )

    async def _consume(self) -> None:
        try:
            async for ev in self._stream.transform_stream(self._iter_native()):
                await self._handle_event(serialize_ag_ui_event(ev))
        finally:
            if self._pending_live_event is not None:
                await self._emit_pending_live_chunk()
            folded = self._pop_active_block_draft()
            if folded is not None:
                await self._persist_drafts([folded], allow_cancel_requested=True)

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
    """直接从 AgentRunEvent 读取已持久化的标准 AG-UI 1.0 事件帧并展开折叠块为严格连续 1-based 协议序号帧。"""
    frames: list[dict[str, Any]] = []
    cursor = after
    while True:
        batch = await replay_ag_ui_frames(db, run_id, after=cursor, limit=500, through=through)
        if not batch:
            break
        frames.extend(batch)
        cursor = int(batch[-1]["sequence"])
        if len(batch) < 500:
            break
    return frames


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
            delta_val = ev.get("delta") if isinstance(ev.get("delta"), str) else (row.content or "")
            last_text_chunks.append(str(delta_val))
    return proto_run_id, open_run, last_text_id, "".join(last_text_chunks)


async def emit_terminal_ag_ui_events(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    del now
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
        allowed_scopes: list[str] | None = None
        if interrupt.kind == InterruptKind.TOOL_APPROVAL:
            with suppress(ValueError, RunNotFoundError):
                enriched = await interrupt_output(
                    db,
                    interrupt,
                    run.owner_id,
                    run_settings=db.info.get("_interrupt_run_settings"),
                )
                raw_scopes = enriched.get("allowed_scopes") if isinstance(enriched, Mapping) else None
                if isinstance(raw_scopes, list):
                    allowed_scopes = [str(item) for item in raw_scopes if item]
        out.append(
            RunFinishedEvent(
                thread_id=thread_id,
                run_id=proto_run_id,
                timestamp=ts,
                outcome=RunFinishedInterruptOutcome(
                    interrupts=[build_ag_ui_interrupt(interrupt, allowed_scopes=allowed_scopes)]
                ),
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
                if last_text and final_msg.content.startswith(last_text):
                    delta_text = final_msg.content[len(last_text) :].lstrip("\n")
                else:
                    delta_text = final_msg.content
                if delta_text:
                    msg_id = str(uuid4())
                    out.append(TextMessageStartEvent(message_id=msg_id, role="assistant", timestamp=ts))
                    out.append(TextMessageContentEvent(message_id=msg_id, delta=delta_text, timestamp=ts))
                    out.append(TextMessageEndEvent(message_id=msg_id, timestamp=ts))
                    final_msg.ag_ui_message_id = last_text_id if (last_text and final_msg.content.startswith(last_text) and last_text_id) else msg_id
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
