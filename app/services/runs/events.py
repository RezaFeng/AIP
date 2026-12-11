import time
from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallFailure, RunCallKind, RunEventType, RunState
from app.core.enums.skill import SkillActivityPhase
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.schemas.task_list import TASK_LIST_TOOL_NAME
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences, get_owned_run
from app.services.runs.streaming.bus import notify_run_event, publish_stream_entry, run_stream_key


@dataclass(frozen=True, slots=True)
class RunningEventDraft:
    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None


def resolve_public_call_identity(tool_name: str | None, details: dict | None = None) -> tuple[RunCallKind, str]:
    meta = details or {}
    recorded_kind = meta.get("call_kind")
    kind = RunCallKind(recorded_kind) if recorded_kind in set(RunCallKind) else RunCallKind.TOOL
    recorded_name = meta.get("display_name")
    name = recorded_name if isinstance(recorded_name, str) and recorded_name else (tool_name or "未命名工具")
    return kind, name


async def replay_events(db: AsyncSession, run_id: str, owner_id: int, *, after: int = 0, limit: int = 100, through: int | None = None) -> list[AgentRunEvent]:
    if after < 0 or not 1 <= limit <= 200 or through is not None and through < 0:
        raise ValueError("无效的事件游标或数量")
    await get_owned_run(db, run_id, owner_id)
    statement = select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence > after)
    if through is not None:
        statement = statement.where(AgentRunEvent.sequence <= through)
    return list((await db.scalars(statement.order_by(AgentRunEvent.sequence).limit(limit))).all())


async def append_running_events(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    items: Sequence[RunningEventDraft],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    if not items:
        return []
    now = shanghai_now(naive=True)
    states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if allow_cancel_requested else (RunState.RUNNING,)
    active_run_id = await db.scalar(
        select(AgentRun.id).where(
            AgentRun.id == run_id,
            AgentRun.state.in_(states),
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
        ),
    )
    if active_run_id is None:
        raise RunConflictError("执行器租约已失效")
    start_seq = await allocate_event_sequences(db, run_id, len(items))
    events: list[AgentRunEvent] = []
    for offset, item in enumerate(items):
        events.append(
            AgentRunEvent(
                run_id=run_id,
                sequence=start_seq + offset,
                protocol_version=1,
                event_type=item.event_type,
                state=RunState.RUNNING,
                content=item.content,
                details=item.details,
                tool_call_id=item.tool_call_id,
                tool_name=item.tool_name,
                failure_code=item.failure_code,
            ),
        )
    db.add_all(events)
    await db.flush()
    return events


async def append_running_event(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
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
        lease_token,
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


async def append_text_delta(db: AsyncSession, run_id: str, lease_token: str, content: str) -> AgentRunEvent:
    if not content or len(content) > 2048:
        raise ValueError("文本片段为空或超过长度限制")
    return await append_running_event(db, run_id, lease_token, RunEventType.TEXT_DELTA, content=content)


async def append_reasoning_delta(db: AsyncSession, run_id: str, lease_token: str, content: str) -> AgentRunEvent:
    if not content or len(content) > 2048:
        raise ValueError("思考片段为空或超过长度限制")
    return await append_running_event(db, run_id, lease_token, RunEventType.REASONING_DELTA, content=content)


async def append_tool_event(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    event_type: str,
    tool_call_id: str,
    tool_name: str,
    *,
    failure_code: RunCallFailure | None = None,
    skill_phase: SkillActivityPhase | None = None,
    call_kind: RunCallKind | None = None,
    display_name: str | None = None,
    task_id: str | None = None,
    action_summary: str | None = None,
    input_preview: str | None = None,
    input_truncated: bool = False,
    output_preview: str | None = None,
    output_truncated: bool = False,
    result_artifact_id: str | None = None,
    ts_ms: int | None = None,
    duration_ms: int | None = None,
    checkpoint_id: str | None = None,
) -> AgentRunEvent:
    if event_type not in {RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED}:
        raise ValueError("不允许的工具事件类型")
    if len(tool_call_id) != 36 or not tool_name or len(tool_name) > 128:
        raise ValueError("无效的工具调用关联 ID 或工具名称")
    if failure_code is not None and (event_type != RunEventType.TOOL_FAILED or failure_code not in set(RunCallFailure)):
        raise ValueError("不允许的工具失败原因")
    if skill_phase is not None and skill_phase not in set(SkillActivityPhase):
        raise ValueError("无效的技能公开阶段")
    if call_kind is not None and call_kind not in set(RunCallKind) or display_name is not None and not 1 <= len(display_name) <= 512:
        raise ValueError("无效的工具公开类型或名称")
    if task_id is not None and not 1 <= len(task_id) <= 32:
        raise ValueError("无效的工具步骤标识")
    if result_artifact_id is not None and not 1 <= len(result_artifact_id) <= 36:
        raise ValueError("无效的工具结果产物标识")
    details: dict | None = None
    if (
        skill_phase
        or call_kind
        or display_name
        or task_id
        or action_summary
        or input_preview
        or output_preview
        or result_artifact_id
        or ts_ms is not None
        or duration_ms is not None
        or checkpoint_id is not None
    ):
        details = {
            "version": 1,
            "skill_phase": skill_phase,
            "call_kind": call_kind,
            "display_name": display_name,
        }
        if task_id is not None:
            details["task_id"] = task_id
        if action_summary:
            details["action_summary"] = action_summary[:256]
        if input_preview:
            details["input_preview"] = input_preview[:4096]
            if input_truncated:
                details["input_truncated"] = True
        if output_preview:
            details["output_preview"] = output_preview[:4096]
            if output_truncated:
                details["output_truncated"] = True
        if result_artifact_id:
            details["result_artifact_id"] = result_artifact_id
        if ts_ms is not None:
            details["ts_ms"] = ts_ms
        if duration_ms is not None:
            details["duration_ms"] = duration_ms
        if checkpoint_id is not None:
            details["checkpoint_id"] = checkpoint_id
    return await append_running_event(
        db,
        run_id,
        lease_token,
        event_type,
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        failure_code=failure_code,
        details=details,
    )


async def persist_run_task_list(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    snapshot: dict,
    *,
    tool_call_id: str | None = None,
) -> AgentRunEvent:
    now = shanghai_now(naive=True)
    result = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == run_id,
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
        )
        .values(task_list=snapshot)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    return await append_running_event(
        db,
        run_id,
        lease_token,
        RunEventType.TASK_LIST_UPDATED,
        tool_call_id=tool_call_id,
        tool_name=TASK_LIST_TOOL_NAME,
        details=snapshot,
    )


async def append_model_boundary(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    segment_id: str,
    *,
    finished: bool = False,
    ts_ms: int | None = None,
    duration_ms: int | None = None,
    usage: dict | None = None,
    checkpoint_id: str | None = None,
) -> AgentRunEvent:
    details: dict = {
        "version": 1,
        "segment_id": segment_id,
    }
    if ts_ms is not None:
        details["ts_ms"] = ts_ms
    if duration_ms is not None:
        details["duration_ms"] = duration_ms
    if usage is not None:
        details["usage"] = usage
    if checkpoint_id is not None:
        details["checkpoint_id"] = checkpoint_id
    return await append_running_event(
        db,
        run_id,
        lease_token,
        RunEventType.MODEL_FINISHED if finished else RunEventType.MODEL_STARTED,
        details=details,
    )


class RunEventBuffer:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        lease_token: str,
        *,
        flush_interval_ms: int = 50,
        flush_max_chars: int = 1024,
        redis_enabled: bool = False,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._lease_token = lease_token
        self._flush_interval_seconds = flush_interval_ms / 1000.0
        self._flush_max_chars = flush_max_chars
        self._redis_enabled = redis_enabled
        self._segment_id = "initial"
        self._anchor_seq = 0
        self._reasoning_ordinal = 0
        self._text_ordinal = 0
        self._current_reasoning_key: str | None = None
        self._current_text_key: str | None = None
        self._pending: list[list[str]] = []
        self._buffered_chars = 0
        self._first_buffered_at: float | None = None
        self._segment_order: list[tuple[str, str]] = []
        self._segment_chunks: dict[tuple[str, str], list[str]] = {}

    def start_segment(self, segment_id: str, *, anchor_seq: int) -> None:
        self._segment_id = segment_id
        self._anchor_seq = anchor_seq
        self._current_reasoning_key = None
        self._current_text_key = None

    @property
    def has_pending(self) -> bool:
        return bool(self._pending)

    @property
    def has_uncommitted(self) -> bool:
        return bool(self._pending or self._segment_order)

    def time_until_flush(self) -> float | None:
        if self._first_buffered_at is None:
            return None
        return max(0.0, self._flush_interval_seconds - (time.monotonic() - self._first_buffered_at))

    def _message_key_for(self, event_type: str) -> str:
        if event_type == RunEventType.REASONING_DELTA:
            if self._current_reasoning_key is None:
                self._current_reasoning_key = f"reasoning:{self._anchor_seq}:{self._segment_id}:{self._reasoning_ordinal}"
                self._reasoning_ordinal += 1
            return self._current_reasoning_key
        if self._current_text_key is None:
            self._current_text_key = f"text:{self._anchor_seq}:{self._segment_id}:{self._text_ordinal}"
            self._text_ordinal += 1
        return self._current_text_key

    async def add_reasoning(self, content: str) -> None:
        await self._append(RunEventType.REASONING_DELTA, content)

    async def add_text(self, content: str) -> None:
        await self._append(RunEventType.TEXT_DELTA, content)

    async def _append(self, event_type: str, content: str) -> None:
        if not content:
            return
        if self._pending and self._pending[-1][0] == event_type:
            self._pending[-1][1] += content
        else:
            self._pending.append([event_type, content])
        self._buffered_chars += len(content)
        if self._first_buffered_at is None:
            self._first_buffered_at = time.monotonic()
        if self._buffered_chars >= self._flush_max_chars or time.monotonic() - self._first_buffered_at >= self._flush_interval_seconds:
            await self.flush_live()

    async def flush_live(self) -> None:
        if not self._pending:
            return
        pending = self._pending
        self._pending = []
        self._buffered_chars = 0
        self._first_buffered_at = None
        ts_ms = int(time.time() * 1000)
        stream_key = run_stream_key(self._run_id)
        for event_type, text in pending:
            msg_key = self._message_key_for(event_type)
            bucket_key = (event_type, msg_key)
            if bucket_key not in self._segment_chunks:
                self._segment_order.append(bucket_key)
                self._segment_chunks[bucket_key] = []
            chunks = self._segment_chunks[bucket_key]
            for offset in range(0, len(text), 2048):
                piece = text[offset : offset + 2048]
                chunk_index = len(chunks)
                chunks.append(piece)
                await publish_stream_entry(
                    stream_key,
                    {
                        "kind": "delta",
                        "anchor_seq": self._anchor_seq,
                        "event_type": event_type,
                        "message_key": msg_key,
                        "chunk_index": chunk_index,
                        "content": piece,
                        "timestamp_ms": ts_ms,
                    },
                    redis_enabled=self._redis_enabled,
                )

    async def commit_segment(
        self,
        *,
        finish_segment_id: str | None = None,
        allow_cancel_requested: bool = False,
        ts_ms: int | None = None,
        duration_ms: int | None = None,
        usage: dict | None = None,
        checkpoint_id: str | None = None,
    ) -> int | None:
        await self.flush_live()
        drafts: list[RunningEventDraft] = []
        if self._segment_order:
            order = self._segment_order
            chunks_map = self._segment_chunks
            self._segment_order = []
            self._segment_chunks = {}
            for event_type, msg_key in order:
                chunks = chunks_map.get((event_type, msg_key)) or []
                if not chunks:
                    continue
                batch: list[str] = []
                batch_len = 0
                batch_start = 0
                for idx, chunk in enumerate(chunks):
                    if batch and batch_len + len(chunk) > 2048:
                        drafts.append(
                            RunningEventDraft(
                                event_type=event_type,
                                content="".join(batch),
                                details={
                                    "version": 1,
                                    "anchor_seq": self._anchor_seq,
                                    "message_key": msg_key,
                                    "chunk_start": batch_start,
                                    "chunk_lengths": [len(c) for c in batch],
                                },
                            )
                        )
                        batch = []
                        batch_len = 0
                        batch_start = idx
                    batch.append(chunk)
                    batch_len += len(chunk)
                if batch:
                    drafts.append(
                        RunningEventDraft(
                            event_type=event_type,
                            content="".join(batch),
                            details={
                                "version": 1,
                                "anchor_seq": self._anchor_seq,
                                "message_key": msg_key,
                                "chunk_start": batch_start,
                                "chunk_lengths": [len(c) for c in batch],
                            },
                        )
                    )
        if finish_segment_id is not None:
            finish_details: dict = {
                "version": 1,
                "segment_id": finish_segment_id,
            }
            if ts_ms is not None:
                finish_details["ts_ms"] = ts_ms
            if duration_ms is not None:
                finish_details["duration_ms"] = duration_ms
            if usage is not None:
                finish_details["usage"] = usage
            if checkpoint_id is not None:
                finish_details["checkpoint_id"] = checkpoint_id
            drafts.append(
                RunningEventDraft(
                    event_type=RunEventType.MODEL_FINISHED,
                    details=finish_details,
                )
            )
        self._current_reasoning_key = None
        self._current_text_key = None
        if not drafts:
            return None
        last_sequence: int | None = None
        async with self._sessions.begin() as db:
            events = await append_running_events(
                db,
                self._run_id,
                self._lease_token,
                drafts,
                allow_cancel_requested=allow_cancel_requested,
            )
            last_sequence = events[-1].sequence
        if last_sequence is not None:
            await notify_run_event(self._run_id, last_sequence, redis_enabled=self._redis_enabled)
        return last_sequence

    async def flush(self) -> None:
        await self.commit_segment(allow_cancel_requested=True)
