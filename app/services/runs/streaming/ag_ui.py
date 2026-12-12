import json
from datetime import datetime
from uuid import NAMESPACE_URL, uuid5

from ag_ui.core import Event, Message
from pydantic import TypeAdapter
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, RunCallFailure, RunCallKind, RunEventType, RunState, call_failure_message
from app.models.base import shanghai_datetime
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, AgentRunPublicHistory
from app.schemas.task_list import TASK_LIST_TOOL_NAME, reconcile_task_list_for_terminal_state
from app.services.providers.availability import MODEL_AVAILABILITY_MESSAGES
from app.services.runs.events import resolve_public_call_identity
from app.services.runs.hooks import register_run_state_listener
from app.services.runs.lifecycle import TERMINAL_STATES, get_event_seq
from app.services.runs.streaming.bus import read_uncommitted_live_deltas


EVENT_ADAPTER = TypeAdapter(Event)
MESSAGE_ADAPTER = TypeAdapter(Message)
PUBLIC_HISTORY_PROJECTION_VERSION = 4


def project_interrupt_event(interrupt_id: str, details: dict) -> dict:
    kind = InterruptKind(details.get("kind", InterruptKind.TOOL_APPROVAL.value))
    if kind == InterruptKind.USER_QUESTION:
        question = details.get("question")
        return {
            "id": interrupt_id,
            "reason": InterruptKind.USER_QUESTION.value,
            "message": (question or {}).get("question") or "请回答以下问题以继续",
            "metadata": {
                "kind": InterruptKind.USER_QUESTION.value,
                "question": question,
                "expiresAt": details.get("expires_at"),
            },
        }
    if kind == InterruptKind.DELEGATION:
        return {
            "id": interrupt_id,
            "reason": InterruptKind.DELEGATION.value,
            "message": "正在等待协作成员完成交付",
            "metadata": {
                "kind": InterruptKind.DELEGATION.value,
                "childRunIds": details.get("child_run_ids", []),
            },
        }
    return {
        "id": interrupt_id,
        "reason": InterruptKind.TOOL_APPROVAL.value,
        "message": "工具调用需要你的确认",
        "metadata": {
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "actions": details.get("actions", []),
            "expiresAt": details.get("expires_at"),
        },
    }


def _slice_delta_chunks(content: str, details: dict) -> list[str]:
    lengths = details.get("chunk_lengths")
    if not isinstance(lengths, list) or not lengths:
        return [content]
    slices: list[str] = []
    offset = 0
    for item in lengths:
        if type(item) is not int or item <= 0:
            return [content]
        slices.append(content[offset : offset + item])
        offset += item
    if offset != len(content):
        return [content]
    return slices


class RunProjection:
    def __init__(self, run: AgentRun, *, first_run_id: str | None = None) -> None:
        self.business_id = run.id
        self.thread_id = run.session_id or run.id
        self.first_run_id = first_run_id or run.ag_ui_run_id or run.id
        self.attempt = 0
        self.run_id = self.first_run_id
        self.open = False
        self.started = False
        self.sequence = 0
        self.source_sequence = 0
        self.segment = "initial"
        self.text_id: str | None = None
        self.reasoning_id: str | None = None
        self.last_text_id: str | None = None
        self.last_text = ""
        self.tools: dict[str, dict] = {}
        self.hidden_call_ids: set[str] = set()
        self.pending_steerings: list[dict] = []
        self.task_list: dict | None = None
        self.timestamp = 0
        self.output: list[dict] = []

    def identity(self, name: str) -> str:
        return str(uuid5(NAMESPACE_URL, f"y-point:ag-ui:1:{self.business_id}:{name}"))

    def emit(self, event_type: str, **fields) -> None:
        event = EVENT_ADAPTER.validate_python(
            {
                "type": event_type,
                "timestamp": self.timestamp,
                **fields,
            },
        ).model_dump(mode="json", by_alias=True, exclude_none=True)
        self.sequence += 1
        self.output.append(
            {
                "sequence": self.sequence,
                "event": event,
            },
        )

    def start(self, protocol_run_id: str | None = None) -> None:
        if self.open:
            return
        self.run_id = protocol_run_id or (self.first_run_id if not self.started else self.identity(f"attempt:{self.attempt}"))
        self.attempt += 1
        self.open = self.started = True
        self.emit(
            "RUN_STARTED",
            threadId=self.thread_id,
            runId=self.run_id,
            protocolVersion="1.0",
            metadata={
                "yPoint": {
                    "businessRunId": self.business_id,
                    "attempt": self.attempt,
                },
            },
        )
        if self.pending_steerings:
            queued = self.pending_steerings
            self.pending_steerings = []
            for item in queued:
                self._emit_steering(item)

    def _emit_steering(self, payload: dict) -> None:
        steering_id = str(payload.get("steeringId") or "")
        self.emit(
            "ACTIVITY_SNAPSHOT",
            messageId=self.identity(f"steering:{steering_id}"),
            activityType="y-point.steering",
            content=payload,
        )

    def close_messages(self) -> None:
        if self.reasoning_id:
            self.emit("REASONING_MESSAGE_END", messageId=self.reasoning_id)
            self.emit("REASONING_END", messageId=self.reasoning_id)
            self.reasoning_id = None
        if self.text_id:
            self.emit("TEXT_MESSAGE_END", messageId=self.text_id)
            self.text_id = None

    def activity(
        self,
        call_id: str,
        name: str,
        status: str,
        *,
        failure_code: str | None = None,
        skill_phase: str | None = None,
        call_kind: str | None = None,
        display_name: str | None = None,
        task_id: str | None = None,
        action_summary: str | None = None,
        input_preview: str | None = None,
        input_truncated: bool = False,
        output_preview: str | None = None,
        output_truncated: bool = False,
        result_artifact_id: str | None = None,
    ) -> None:
        inferred_kind, inferred_name = resolve_public_call_identity(
            name,
            {"call_kind": call_kind, "display_name": display_name},
        )
        previous = self.tools.get(call_id, {})
        kind = call_kind or previous.get("kind") or inferred_kind.value
        resolved_name = display_name or previous.get("name") or inferred_name
        resolved_task_id = task_id or previous.get("taskId")
        resolved_action_summary = action_summary or previous.get("actionSummary")
        resolved_input_preview = input_preview if input_preview is not None else previous.get("inputPreview")
        resolved_input_truncated = input_truncated or bool(previous.get("inputTruncated"))
        resolved_output_preview = output_preview if output_preview is not None else previous.get("outputPreview")
        resolved_output_truncated = output_truncated or bool(previous.get("outputTruncated"))
        resolved_result_artifact_id = result_artifact_id or previous.get("resultArtifactId")
        content = {
            "version": 1,
            "toolCallId": call_id,
            "name": resolved_name,
            "kind": kind,
            "status": status,
            "startedAt": previous.get("startedAt", self.timestamp),
            "summary": "",
            "skillPhase": skill_phase or previous.get("skillPhase"),
        }
        if isinstance(resolved_task_id, str) and resolved_task_id:
            content["taskId"] = resolved_task_id
        if isinstance(resolved_action_summary, str) and resolved_action_summary:
            content["actionSummary"] = resolved_action_summary
        if isinstance(resolved_input_preview, str) and resolved_input_preview:
            content["inputPreview"] = resolved_input_preview
            if resolved_input_truncated:
                content["inputTruncated"] = True
        if isinstance(resolved_output_preview, str) and resolved_output_preview:
            content["outputPreview"] = resolved_output_preview
            if resolved_output_truncated:
                content["outputTruncated"] = True
        if isinstance(resolved_result_artifact_id, str) and resolved_result_artifact_id:
            content["resultArtifactId"] = resolved_result_artifact_id
        if kind == "skill" and status == "succeeded":
            content["summary"] = (
                "已加载技能说明" if content["skillPhase"] == "instructions" else "技能脚本已完成" if content["skillPhase"] == "script" else "已读取技能资料"
            )
        if status != "running":
            content["finishedAt"] = self.timestamp
        if failure_code:
            content["failureCode"] = failure_code
            content["failureReason"] = call_failure_message(failure_code)
        self.tools[call_id] = content
        self.emit("ACTIVITY_SNAPSHOT", messageId=self.identity(f"activity:{call_id}"), activityType="y-point.call", content=content)

    def _emit_task_list(self, snapshot: dict) -> None:
        self.task_list = snapshot
        self.emit(
            "ACTIVITY_SNAPSHOT",
            messageId=self.identity("task-list"),
            activityType="y-point.tasks",
            content=snapshot,
        )

    def _reconcile_task_list(self, terminal_state: RunState) -> None:
        reconciled, changed = reconcile_task_list_for_terminal_state(self.task_list, terminal_state)
        if changed and reconciled is not None:
            self._emit_task_list(reconciled)

    def finish(self, outcome: dict) -> None:
        self.close_messages()
        if outcome["type"] != "interrupt":
            for call_id, tool in list(self.tools.items()):
                if tool["status"] == "running":
                    self.activity(call_id, tool["name"], "interrupted")
        if outcome["type"] == "success":
            self._reconcile_task_list(RunState.COMPLETED)
        elif outcome["type"] == "cancelled":
            self._reconcile_task_list(RunState.CANCELLED)
        self.emit(
            "ACTIVITY_SNAPSHOT",
            messageId=self.identity("run-state"),
            activityType="y-point.run",
            content={
                "version": 1,
                "state": "interrupted" if outcome["type"] == "interrupt" else "cancelled" if outcome["type"] == "cancelled" else "completed",
            },
        )
        self.emit("RUN_FINISHED", threadId=self.thread_id, runId=self.run_id, outcome=outcome)
        self.open = False

    def _emit_reasoning_chunks(self, chunks: list[str], *, message_id: str, skip_chunks: int = 0) -> None:
        if skip_chunks >= len(chunks):
            return
        if not self.reasoning_id or self.reasoning_id != message_id:
            if self.reasoning_id:
                self.emit("REASONING_MESSAGE_END", messageId=self.reasoning_id)
                self.emit("REASONING_END", messageId=self.reasoning_id)
            self.reasoning_id = message_id
            self.emit("REASONING_START", messageId=self.reasoning_id)
            self.emit("REASONING_MESSAGE_START", messageId=self.reasoning_id, role="reasoning")
        for chunk in chunks[skip_chunks:]:
            self.emit("REASONING_MESSAGE_CONTENT", messageId=self.reasoning_id, delta=chunk)

    def _emit_text_chunks(self, chunks: list[str], *, message_id: str, skip_chunks: int = 0) -> None:
        if skip_chunks >= len(chunks):
            return
        if not self.text_id or self.text_id != message_id:
            if self.text_id:
                self.emit("TEXT_MESSAGE_END", messageId=self.text_id)
            self.text_id = message_id
            self.last_text_id = self.text_id
            if skip_chunks == 0:
                self.last_text = ""
            self.emit("TEXT_MESSAGE_START", messageId=self.text_id, role="assistant")
        for chunk in chunks[skip_chunks:]:
            self.last_text += chunk
            self.emit("TEXT_MESSAGE_CONTENT", messageId=self.text_id, delta=chunk)

    def feed_live_delta(self, entry: dict) -> list[dict]:
        self.output = []
        if not self.open:
            return []
        content = entry.get("content")
        if not isinstance(content, str) or not content:
            return []
        ts_ms = entry.get("timestamp_ms")
        if isinstance(ts_ms, int) and ts_ms > 0:
            self.timestamp = ts_ms
        kind = entry.get("event_type")
        msg_key = entry.get("message_key")
        if not isinstance(msg_key, str) or not msg_key:
            return []
        message_id = self.identity(msg_key)
        if kind == RunEventType.REASONING_DELTA:
            self._emit_reasoning_chunks([content], message_id=message_id, skip_chunks=0)
        elif kind == RunEventType.TEXT_DELTA:
            self._emit_text_chunks([content], message_id=message_id, skip_chunks=0)
        return self.output

    def feed(self, source: AgentRunEvent, *, skip_chunks: int = 0) -> list[dict]:
        self.output = []
        self.source_sequence = source.sequence
        details = source.details or {}
        ts_ms = details.get("ts_ms")
        if isinstance(ts_ms, int) and ts_ms > 0:
            self.timestamp = ts_ms
        else:
            localized = shanghai_datetime(source.create_time)
            self.timestamp = int(localized.timestamp() * 1000) if localized is not None else 0
        kind = source.event_type
        if kind == RunEventType.STATE:
            if source.state in (RunState.QUEUED, RunState.RUNNING):
                self.start(details.get("protocol_run_id"))
                self.emit(
                    "ACTIVITY_SNAPSHOT",
                    messageId=self.identity("run-state"),
                    activityType="y-point.run",
                    content={
                        "version": 1,
                        "state": source.state,
                    },
                )
            elif self.open and source.state == RunState.INTERRUPTED:
                self.finish(
                    {
                        "type": "interrupt",
                        "interrupts": [
                            project_interrupt_event(
                                details.get("interrupt_id", self.identity(f"interrupt:{source.sequence}")),
                                details,
                            ),
                        ],
                    },
                )
            elif source.state == RunState.CANCELLED and (self.open or self.started or details.get("protocol_run_id")):
                self.start(details.get("protocol_run_id"))
                self.finish(
                    {
                        "type": "cancelled",
                    },
                )
            elif self.started and source.state in (RunState.FAILED, RunState.TIMED_OUT):
                self.close_messages()
                for call_id, tool in list(self.tools.items()):
                    if tool["status"] == "running":
                        self.activity(call_id, tool["name"], "interrupted")
                self._reconcile_task_list(RunState(source.state))
                self.emit("RUN_ERROR", message=MODEL_AVAILABILITY_MESSAGES.get(source.failure_code, "本轮运行未完成"), code=source.failure_code or source.state)
                self.open = False
            return self.output
        if kind == RunEventType.USER_STEERING:
            steering_payload = {
                "version": 1,
                "steeringId": str(details.get("steering_id") or source.sequence),
                "content": source.content or "",
                "createdAt": details.get("created_at"),
            }
            if self.open:
                self._emit_steering(steering_payload)
            else:
                self.pending_steerings.append(steering_payload)
            return self.output
        if kind == RunEventType.DELIVERY_COMPLETED and not self.open and self.started:
            self.start()
            for call_id, tool in list(self.tools.items()):
                if tool["status"] == "running":
                    self.activity(call_id, tool["name"], "succeeded")
        if not self.open:
            return []
        if kind == RunEventType.MODEL_STARTED:
            self.close_messages()
            self.segment = details["segment_id"]
            self.last_text = ""
            self.last_text_id = None
        elif kind == RunEventType.MODEL_FINISHED:
            self.close_messages()
        elif kind == RunEventType.REASONING_DELTA and source.content:
            msg_key = details.get("message_key")
            message_id = (
                self.identity(msg_key)
                if isinstance(msg_key, str) and msg_key
                else (self.reasoning_id or self.identity(f"reasoning:{self.attempt}:{self.segment}:{source.sequence}"))
            )
            chunks = _slice_delta_chunks(source.content, details)
            self._emit_reasoning_chunks(chunks, message_id=message_id, skip_chunks=skip_chunks)
        elif kind == RunEventType.TEXT_DELTA and source.content:
            msg_key = details.get("message_key")
            message_id = (
                self.identity(msg_key)
                if isinstance(msg_key, str) and msg_key
                else (self.text_id or self.identity(f"text:{self.attempt}:{self.segment}:{source.sequence}"))
            )
            chunks = _slice_delta_chunks(source.content, details)
            self._emit_text_chunks(chunks, message_id=message_id, skip_chunks=skip_chunks)
        elif kind == RunEventType.TOOL_STARTED:
            self.close_messages()
            call_id = source.tool_call_id
            parent_id = self.identity(f"tool-parent:{call_id}")
            self.emit("TEXT_MESSAGE_START", messageId=parent_id, role="assistant")
            self.emit("TOOL_CALL_START", toolCallId=call_id, toolCallName=source.tool_name, parentMessageId=parent_id)
            self.emit("TOOL_CALL_ARGS", toolCallId=call_id, delta='{"displayOnly":true,"arguments":"redacted"}')
            self.emit("TOOL_CALL_END", toolCallId=call_id)
            self.emit("TEXT_MESSAGE_END", messageId=parent_id)
            if details.get("call_kind") == RunCallKind.PLAN or source.tool_name == TASK_LIST_TOOL_NAME:
                self.hidden_call_ids.add(call_id)
            else:
                self.activity(
                    call_id,
                    source.tool_name,
                    "running",
                    skill_phase=details.get("skill_phase"),
                    call_kind=details.get("call_kind"),
                    display_name=details.get("display_name"),
                    task_id=details.get("task_id") if isinstance(details.get("task_id"), str) else None,
                    action_summary=details.get("action_summary") if isinstance(details.get("action_summary"), str) else None,
                    input_preview=details.get("input_preview") if isinstance(details.get("input_preview"), str) else None,
                    input_truncated=bool(details.get("input_truncated")),
                )
        elif kind == RunEventType.TASK_LIST_UPDATED:
            if isinstance(details, dict) and isinstance(details.get("items"), list):
                self._emit_task_list(details)
        elif kind == RunEventType.TOOL_PROGRESS:
            self.emit(
                "CUSTOM",
                name="y-point.tool.progress",
                value={
                    "version": 1,
                    "toolCallId": source.tool_call_id,
                    "toolName": source.tool_name,
                    "progress": details.get("progress"),
                    "total": details.get("total"),
                    "message": details.get("message"),
                },
            )
        elif kind in (RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED):
            status = "succeeded" if kind == RunEventType.TOOL_COMPLETED else "interrupted" if source.failure_code == RunCallFailure.RESULT_UNKNOWN else "failed"
            result = {
                "displayOnly": True,
                "status": status,
                "failureCode": source.failure_code,
            }
            self.emit(
                "TOOL_CALL_RESULT",
                messageId=self.identity(f"result:{source.tool_call_id}"),
                toolCallId=source.tool_call_id,
                content=json.dumps(result, ensure_ascii=False),
            )
            if source.tool_call_id not in self.hidden_call_ids:
                self.activity(
                    source.tool_call_id,
                    source.tool_name,
                    status,
                    failure_code=source.failure_code,
                    skill_phase=details.get("skill_phase"),
                    call_kind=details.get("call_kind"),
                    display_name=details.get("display_name"),
                    task_id=details.get("task_id") if isinstance(details.get("task_id"), str) else None,
                    action_summary=details.get("action_summary") if isinstance(details.get("action_summary"), str) else None,
                    output_preview=details.get("output_preview") if isinstance(details.get("output_preview"), str) else None,
                    output_truncated=bool(details.get("output_truncated")),
                    result_artifact_id=details.get("result_artifact_id") if isinstance(details.get("result_artifact_id"), str) else None,
                )
        elif kind == RunEventType.ARTIFACT_PUBLISHED:
            self.emit(
                "CUSTOM",
                name="y-point.artifact.available",
                value={
                    "version": 1,
                    "artifactId": source.artifact_id,
                },
            )
        elif kind == RunEventType.DELIVERY_COMPLETED:
            self.close_messages()
            final_text = details.get("final_text")
            if final_text and final_text != self.last_text:
                self.last_text_id = self.identity("final-answer")
                self.emit("TEXT_MESSAGE_START", messageId=self.last_text_id, role="assistant")
                self.emit("TEXT_MESSAGE_CONTENT", messageId=self.last_text_id, delta=final_text)
                self.emit("TEXT_MESSAGE_END", messageId=self.last_text_id)
            self.emit(
                "CUSTOM",
                name="y-point.answer",
                value={
                    "version": 1,
                    "messageId": self.last_text_id,
                },
            )
            self.finish(
                {
                    "type": "success",
                },
            )
        return self.output


async def load_projection(db: AsyncSession, run: AgentRun, *, first_run_id: str | None = None, through: int | None = None) -> tuple[RunProjection, list[dict]]:
    projection = RunProjection(run, first_run_id=first_run_id)
    high_water = await get_event_seq(db, run.id) if through is None else through
    events = await db.scalars(
        select(AgentRunEvent)
        .where(AgentRunEvent.run_id == run.id, AgentRunEvent.sequence <= high_water)
        .order_by(AgentRunEvent.sequence),
    )
    frames = []
    for source in events:
        frames.extend(projection.feed(source))
    return projection, frames


async def replay_live_deltas_into_projection(
    projection: RunProjection,
    run_id: str,
    *,
    redis_enabled: bool = False,
) -> tuple[list[dict], dict[tuple[int, str], int], str]:
    deltas, tail_id = await read_uncommitted_live_deltas(
        run_id,
        anchor_seq=projection.source_sequence,
        redis_enabled=redis_enabled,
    )
    frames: list[dict] = []
    live_seen: dict[tuple[int, str], int] = {}
    for entry in deltas:
        anchor = int(entry.get("anchor_seq", -1))
        msg_key = entry.get("message_key")
        chunk_index = int(entry.get("chunk_index", -1))
        if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
            continue
        seen_key = (anchor, msg_key)
        expected = live_seen.get(seen_key, 0)
        if chunk_index < expected:
            continue
        frames.extend(projection.feed_live_delta(entry))
        live_seen[seen_key] = chunk_index + 1
    return frames, live_seen, tail_id


def projection_messages(frames: list[dict]) -> list[dict]:
    messages: dict[str, dict] = {}
    calls: dict[str, dict] = {}
    for frame in frames:
        event = frame["event"]
        kind = event["type"]
        message_id = event.get("messageId")
        if kind in ("TEXT_MESSAGE_START", "REASONING_MESSAGE_START"):
            messages[message_id] = {
                "id": message_id,
                "role": "reasoning" if kind == "REASONING_MESSAGE_START" else "assistant",
                "content": "",
            }
        elif kind in ("TEXT_MESSAGE_CONTENT", "REASONING_MESSAGE_CONTENT"):
            messages[message_id]["content"] += event["delta"]
        elif kind == "TOOL_CALL_START":
            call = {
                "id": event["toolCallId"],
                "type": "function",
                "function": {
                    "name": event["toolCallName"],
                    "arguments": "",
                },
            }
            calls[event["toolCallId"]] = call
            messages[event["parentMessageId"]].setdefault("toolCalls", []).append(call)
        elif kind == "TOOL_CALL_ARGS":
            calls[event["toolCallId"]]["function"]["arguments"] += event["delta"]
        elif kind == "TOOL_CALL_RESULT":
            messages[message_id] = {
                "id": message_id,
                "role": "tool",
                "toolCallId": event["toolCallId"],
                "content": event["content"],
            }
        elif kind == "ACTIVITY_SNAPSHOT":
            messages[message_id] = {
                "id": message_id,
                "role": "activity",
                "activityType": event["activityType"],
                "content": event["content"],
            }
    return [MESSAGE_ADAPTER.validate_python(message).model_dump(mode="json", by_alias=True, exclude_none=True) for message in messages.values()]


async def cache_public_history_messages(db: AsyncSession, run: AgentRun, event_seq: int, messages: list[dict]) -> None:
    values = {
        "event_seq": event_seq,
        "projection_version": PUBLIC_HISTORY_PROJECTION_VERSION,
        "messages": messages,
    }
    condition = AgentRunPublicHistory.run_id == run.id
    writable = or_(
        AgentRunPublicHistory.event_seq <= event_seq,
        AgentRunPublicHistory.projection_version != PUBLIC_HISTORY_PROJECTION_VERSION,
    )
    result = await db.execute(update(AgentRunPublicHistory).where(condition, writable).values(**values).execution_options(synchronize_session=False))
    if result.rowcount:
        return
    if await db.scalar(select(AgentRunPublicHistory.run_id).where(condition)) is not None:
        return
    try:
        async with db.begin_nested():
            db.add(AgentRunPublicHistory(run_id=run.id, **values))
            await db.flush()
    except IntegrityError:
        await db.execute(update(AgentRunPublicHistory).where(condition, writable).values(**values).execution_options(synchronize_session=False))


async def cache_terminal_run_public_history(db: AsyncSession, run: AgentRun, state: str, _now: datetime) -> None:
    if state not in TERMINAL_STATES or run.session_id is None or run.parent_run_id is not None:
        return
    event_seq = await get_event_seq(db, run.id)
    projection, frames = await load_projection(db, run, through=event_seq)
    if state == RunState.COMPLETED:
        final_message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))
        if final_message is not None:
            final_message.ag_ui_message_id = projection.last_text_id or projection.identity("final-answer")
    messages = projection_messages(frames)
    await cache_public_history_messages(db, run, event_seq, messages)


def register_ag_ui_delivery_hook() -> None:
    register_run_state_listener("ag_ui_public_history_cache", cache_terminal_run_public_history)


register_ag_ui_delivery_hook()
