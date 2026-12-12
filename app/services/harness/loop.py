import asyncio
import hashlib
import hmac
import json
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from loguru import logger
from pydantic_ai.messages import (
    ModelMessage,
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    ModelResponseStreamEvent,
    PartDeltaEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestParameters
from pydantic_ai.models.function import FunctionModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.model import ModelOutputLimitReason, UpstreamRetryOperation
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import InterruptKind, RunCallKind, RunEventType, RunRuntimeFailureReason, RunTimeoutReason
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS, AppSettings
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot
from app.schemas.ask_user import AskUserQuestionIn
from app.schemas.task_list import active_task_id
from app.services.harness.context import (
    DEFAULT_COMPACTION_INPUT_BUDGET,
    ModelExecutionTimeout,
    ModelProviderTimeout,
    PreparedModelInput,
    count_context_tokens,
    prepare_step_context,
)
from app.services.harness.prompts import build_system_prompt
from app.services.providers.dialects import (
    ModelRetryWindowExpired,
    classify_model_failure,
    public_reasoning_text,
)
from app.services.providers.gateway import (
    invoke_with_provider_retry,
    reported_detailed_usage,
    reported_model_usage,
)
from app.services.runs.events import RunEventBuffer, append_model_boundary, append_tool_event
from app.services.runs.hooks import (
    RunTraceScope,
    SpanHandle,
    TraceSpanBatchCheckpoint,
    TraceSpanStart,
    emit_instant_span,
    emit_spans_checkpointed,
    new_span_id,
    now_ms,
    trace_span,
)
from app.services.runs.lifecycle import (
    RunConflictError,
    TokenBudgetExceeded,
    ack_run_steering,
    peek_run_steering,
    record_model_tokens,
    reserve_model_call,
)
from app.services.runs.streaming.bus import notify_run_event
from app.services.tools.approval import (
    allowed_session_tools,
    approval_preview,
    denied_tool_names,
    is_automation_auto_approved,
)
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.execution import DeferredToolCallSignal, build_tool_event_preview
from app.services.tools.registry import (
    BoundTool,
    ControlStateContext,
    ToolSpec,
    format_deferred_resume_result,
    merge_deferred_tool_selection,
)


class TokenUsageUnavailableError(Exception):
    pass


class ModelOutputLimitExceeded(Exception):
    pass


class DoomLoopDetectedError(Exception):
    pass


class StepLimitExceededError(Exception):
    pass


_DOOM_LOOP_REPEAT_THRESHOLD = 3
_DOOM_LOOP_FAILING_THRESHOLD = 4
_DOOM_LOOP_HISTORY_LIMIT = 16


def serialize_messages(messages: Sequence[ModelMessage]) -> str:
    return ModelMessagesTypeAdapter.dump_json(list(messages)).decode("utf-8")


def deserialize_messages(raw: str | None) -> list[ModelMessage]:
    if not raw:
        return []
    return list(ModelMessagesTypeAdapter.validate_json(raw))


def is_tool_return_error(part: ToolReturnPart) -> bool:
    if part.outcome != "success":
        return True
    return isinstance(part.metadata, dict) and bool(part.metadata.get("is_error"))


@dataclass(slots=True)
class HarnessState:
    messages: list[ModelMessage] = field(default_factory=list)
    summary: str = ""
    deferred_tool_selection: dict[str, Any] = field(default_factory=dict)
    active_skill_state: dict[str, Any] = field(default_factory=dict)
    task_list: dict[str, Any] | None = None
    steps_since_task_update: int = 0
    recent_tool_signatures: list[dict[str, Any]] = field(default_factory=list)
    stall_strikes: int = 0
    completion_guard_retries: int = 0

    def to_state_json(self) -> dict[str, Any]:
        return {
            "summary": self.summary,
            "deferred_tool_selection": dict(self.deferred_tool_selection),
            "active_skill_state": dict(self.active_skill_state),
            "task_list": self.task_list,
            "steps_since_task_update": self.steps_since_task_update,
            "recent_tool_signatures": list(self.recent_tool_signatures),
            "stall_strikes": self.stall_strikes,
            "completion_guard_retries": self.completion_guard_retries,
        }

    def as_mapping(self) -> dict[str, Any]:
        return {
            "messages": self.messages,
            **self.to_state_json(),
        }

    def apply_control_updates(self, updates: Mapping[str, Any]) -> None:
        if "deferred_tool_selection" in updates:
            self.deferred_tool_selection = merge_deferred_tool_selection(
                self.deferred_tool_selection,
                updates["deferred_tool_selection"],
            )
        if "active_skill_state" in updates and isinstance(updates["active_skill_state"], dict):
            self.active_skill_state = dict(updates["active_skill_state"])
        if "task_list" in updates:
            self.task_list = updates["task_list"]
        if "steps_since_task_update" in updates:
            self.steps_since_task_update = int(updates["steps_since_task_update"] or 0)

    @classmethod
    def from_snapshot(cls, snapshot: RunStepSnapshot) -> "HarnessState":
        raw = snapshot.state_json if isinstance(snapshot.state_json, dict) else {}
        return cls(
            messages=deserialize_messages(snapshot.messages_json),
            summary=str(raw.get("summary") or ""),
            deferred_tool_selection=dict(raw.get("deferred_tool_selection") or {}),
            active_skill_state=dict(raw.get("active_skill_state") or {}),
            task_list=raw.get("task_list"),
            steps_since_task_update=int(raw.get("steps_since_task_update") or 0),
            recent_tool_signatures=list(raw.get("recent_tool_signatures") or ()),
            stall_strikes=int(raw.get("stall_strikes") or 0),
            completion_guard_retries=int(raw.get("completion_guard_retries") or 0),
        )


@dataclass(frozen=True, slots=True)
class PendingInterrupt:
    kind: InterruptKind
    raw_payload: dict[str, Any]
    interrupt_id: str | None = None
    pending_calls: tuple[dict[str, Any], ...] = ()
    deferred_call: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "interrupt_id": self.interrupt_id,
            "raw_payload": dict(self.raw_payload),
            "pending_calls": [dict(item) for item in self.pending_calls],
            "deferred_call": dict(self.deferred_call) if self.deferred_call is not None else None,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "PendingInterrupt":
        raw_kind = data.get("kind")
        if not isinstance(raw_kind, str):
            raise ValueError("缺少中断类型")
        kind = InterruptKind(raw_kind)
        raw_payload = data.get("raw_payload")
        if not isinstance(raw_payload, Mapping):
            raise ValueError("缺少中断载荷")
        raw_calls = data.get("pending_calls")
        pending_calls = (
            tuple(dict(item) for item in raw_calls if isinstance(item, Mapping))
            if isinstance(raw_calls, list)
            else ()
        )
        raw_deferred = data.get("deferred_call")
        deferred_call = dict(raw_deferred) if isinstance(raw_deferred, Mapping) else None
        raw_id = data.get("interrupt_id")
        return cls(
            kind=kind,
            interrupt_id=str(raw_id) if isinstance(raw_id, str) and raw_id else None,
            raw_payload=dict(raw_payload),
            pending_calls=pending_calls,
            deferred_call=deferred_call,
        )


@dataclass(frozen=True, slots=True)
class ResumeDirective:
    interrupt: RunInterrupt
    pending: PendingInterrupt


@dataclass(slots=True)
class ActionStepResult:
    tool_return_parts: list[ToolReturnPart] = field(default_factory=list)
    doom_loop_warning: ModelRequest | None = None
    recent_tool_signatures: list[dict[str, Any]] = field(default_factory=list)
    stall_strikes: int = 0
    pending_interrupt: PendingInterrupt | None = None


@dataclass(slots=True)
class LoopOutcome:
    checkpoint_id: str | None
    messages: list[ModelMessage]
    state: HarnessState
    step_index: int
    paused_interrupt: PendingInterrupt | None = None


def _same_tool_outcome_signature(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return (
        a.get("tool") == b.get("tool")
        and a.get("args_hash") == b.get("args_hash")
        and a.get("output_hash") is not None
        and a.get("output_hash") == b.get("output_hash")
    )


def _tool_call_signature(call: ToolCallPart, *, is_error: bool, output_text: Any = "") -> dict[str, Any]:
    raw_args = call.args_as_dict()
    canonical_args = json.dumps(raw_args, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    if isinstance(output_text, str):
        canonical_output = output_text.strip()
    else:
        canonical_output = json.dumps(
            output_text, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str
        ).strip()
    return {
        "tool": str(call.tool_name or ""),
        "args_hash": hashlib.sha256(canonical_args.encode("utf-8")).hexdigest(),
        "output_hash": hashlib.sha256(canonical_output.encode("utf-8")).hexdigest(),
        "is_error": bool(is_error),
    }


def _detect_doom_loop_streak(history: Sequence[dict[str, Any]]) -> str | None:
    if not history:
        return None
    last = history[-1]
    same_call_streak = 0
    for entry in reversed(history):
        if _same_tool_outcome_signature(entry, last):
            same_call_streak += 1
        else:
            break
    if same_call_streak >= _DOOM_LOOP_REPEAT_THRESHOLD:
        return f"连续 {same_call_streak} 次以完全相同参数与相同结果重复调用 {last.get('tool')}"

    if len(history) >= 6:
        window = history[-6:]
        first, second = window[0], window[1]
        if (
            not _same_tool_outcome_signature(first, second)
            and _same_tool_outcome_signature(window[2], first)
            and _same_tool_outcome_signature(window[4], first)
            and _same_tool_outcome_signature(window[3], second)
            and _same_tool_outcome_signature(window[5], second)
        ):
            return f"检测到 {first.get('tool')} 与 {second.get('tool')} 连续 3 个周期零进展往复空转"

    if last.get("is_error"):
        same_failing_streak = 0
        for entry in reversed(history):
            if entry.get("is_error") and entry.get("tool") == last.get("tool"):
                same_failing_streak += 1
            else:
                break
        if same_failing_streak >= _DOOM_LOOP_FAILING_THRESHOLD:
            return f"工具 {last.get('tool')} 连续 {same_failing_streak} 次调用均以错误失败"
    return None


@dataclass(frozen=True)
class RuntimeRunConfig:
    run_id: str
    owner_id: int
    thread_id: str
    model_id: int | None
    tool_names: tuple[str, ...]
    lease_token: str | None = None
    system_prompt: str | None = None
    context_window: int | None = None
    max_output_tokens: int | None = None
    model_name: str | None = None
    model_external_id: str | None = None
    tool_prompt_groups: tuple[str, ...] = ()
    tool_prompt_fragments: tuple[str, ...] = ()
    recursion_limit: int = 9999

    @classmethod
    def from_run(
        cls,
        run: AgentRun,
        tools: Sequence[BoundTool],
        *,
        tool_specs: Mapping[str, ToolSpec] | None = None,
        context_window: int | None = None,
        model_name: str | None = None,
        model_external_id: str | None = None,
        recursion_limit: int = 9999,
    ) -> "RuntimeRunConfig":
        groups: list[str] = []
        fragments: list[str] = []
        for tool in tools:
            spec = (tool_specs.get(tool.name) if tool_specs is not None else None) or tool.spec
            if spec is None:
                continue
            if spec.prompt_group and spec.prompt_group not in groups:
                groups.append(spec.prompt_group)
            if spec.prompt_fragment and spec.prompt_fragment not in fragments:
                fragments.append(spec.prompt_fragment)
        return cls(
            run_id=run.id,
            owner_id=run.owner_id,
            thread_id=run.thread_id,
            model_id=run.model_id,
            tool_names=tuple(tool.name for tool in tools),
            lease_token=run.lease_token,
            system_prompt=run.agent_system_prompt,
            context_window=context_window,
            max_output_tokens=run.agent_max_output_tokens,
            model_name=model_name,
            model_external_id=model_external_id,
            tool_prompt_groups=tuple(groups),
            tool_prompt_fragments=tuple(fragments),
            recursion_limit=recursion_limit,
        )

    def input_budget(self) -> int | None:
        if self.context_window is None:
            return None
        output_reserve = self.max_output_tokens if self.max_output_tokens is not None else self.context_window // 4
        budget = self.context_window - output_reserve - CONTEXT_OVERHEAD_TOKENS
        if budget < MIN_CONTEXT_INPUT_TOKENS:
            raise ValueError("模型上下文窗口无法容纳输出上限和最低输入空间")
        return budget

    def request_input_budget(self) -> int | None:
        budget = self.input_budget()
        if budget is None:
            return None
        return max(MIN_CONTEXT_INPUT_TOKENS, int(budget * 0.9))

    def summarization_limits(self) -> tuple[int, int] | None:
        budget = self.input_budget()
        if budget is None:
            return None
        trigger = max(MIN_CONTEXT_INPUT_TOKENS, int(budget * 0.85))
        keep = max(256, min(int(budget * 0.3), trigger - 128))
        return trigger, keep

    def compaction_input_budget(self) -> int:
        explicit = self.request_input_budget()
        if explicit is not None:
            return explicit
        return DEFAULT_COMPACTION_INPUT_BUDGET

    def compaction_summarization_limits(self) -> tuple[int, int]:
        explicit = self.summarization_limits()
        if explicit is not None:
            return explicit
        trigger = max(MIN_CONTEXT_INPUT_TOKENS, int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.85))
        keep = max(256, min(int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.3), trigger - 128))
        return trigger, keep

    def snapshot_metadata(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "owner_id": self.owner_id,
            "model_id": self.model_id,
            "tool_count": len(self.tool_names),
        }


@dataclass(frozen=True, slots=True)
class RunBudgets:
    tool_timeout_seconds: int
    model_timeout_seconds: int | None = None
    max_total_tokens: int | None = None
    recursion_limit: int = 9999
    tool_call_concurrency: int = 2
    lease_seconds: int = 30
    poll_seconds: float = 5.0
    execution_timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class RunAuthorizationSnapshot:
    allowed_names: frozenset[str] = frozenset()
    tool_specs: Mapping[str, ToolSpec] = field(default_factory=dict)
    tool_aliases: Mapping[str, str] = field(default_factory=dict)
    deferred_tools: Mapping[str, BoundTool] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RunContext:
    run_id: str
    owner_id: int | None
    lease_token: str
    thread_id: str
    provider_id: int | None = None
    model_id: int | None = None
    model_name: str | None = None
    trace_scope: RunTraceScope | None = None
    budgets: RunBudgets = field(default_factory=lambda: RunBudgets(tool_timeout_seconds=120))
    authorization: RunAuthorizationSnapshot = field(default_factory=RunAuthorizationSnapshot)
    settings: AppSettings = field(default_factory=AppSettings)


async def save_step_snapshot(
    db: AsyncSession,
    *,
    thread_id: str,
    run_id: str,
    owner_id: int,
    node_name: str,
    step_index: int,
    state: HarnessState,
    parent_checkpoint_id: str | None = None,
    pending_interrupt: dict[str, Any] | None = None,
    metadata: dict[str, Any] | None = None,
    snapshot_id: str | None = None,
) -> RunStepSnapshot:
    snapshot = RunStepSnapshot(
        id=snapshot_id or str(uuid4()),
        thread_id=thread_id,
        run_id=run_id,
        owner_id=owner_id,
        parent_checkpoint_id=parent_checkpoint_id,
        node_name=node_name,
        step_index=step_index,
        messages_json=serialize_messages(state.messages),
        state_json=state.to_state_json(),
        pending_interrupt_json=pending_interrupt,
        metadata_json=metadata,
    )
    db.add(snapshot)
    await db.flush()
    return snapshot


async def load_step_snapshot(
    db: AsyncSession,
    checkpoint_id: str,
    *,
    thread_id: str | None = None,
) -> RunStepSnapshot | None:
    snapshot = await db.get(RunStepSnapshot, checkpoint_id)
    if snapshot is None or snapshot.is_deleted != 0:
        return None
    if thread_id is not None and snapshot.thread_id != thread_id:
        return None
    return snapshot


async def load_latest_thread_snapshot(
    db: AsyncSession,
    thread_id: str,
    *,
    run_ids: Sequence[str] | None = None,
) -> RunStepSnapshot | None:
    statement = select(RunStepSnapshot).where(
        RunStepSnapshot.thread_id == thread_id,
        RunStepSnapshot.is_deleted == 0,
    )
    if run_ids is not None:
        if not run_ids:
            return None
        statement = statement.where(RunStepSnapshot.run_id.in_(list(run_ids)))
    return await db.scalar(
        statement.order_by(
            RunStepSnapshot.create_time.desc(),
            RunStepSnapshot.step_index.desc(),
            RunStepSnapshot.id.desc(),
        ).limit(1)
    )


def _strip_unclosed_trailing_tool_calls(messages: list[ModelMessage]) -> list[ModelMessage]:
    """剥离尾部未完整闭合的 (ModelResponse(tool_calls) + 部分 ToolReturnPart) 组，防止混合 control+action 断点破坏消息序列。"""
    items = list(messages)
    while items:
        last = items[-1]
        if isinstance(last, ModelResponse) and last.tool_calls:
            items.pop()
            continue
        if isinstance(last, ModelRequest) and any(isinstance(part, ToolReturnPart) for part in last.parts):
            idx = len(items) - 1
            answered_ids: set[str] = set()
            while (
                idx >= 0
                and isinstance(items[idx], ModelRequest)
                and any(isinstance(part, ToolReturnPart) for part in items[idx].parts)
            ):
                for part in items[idx].parts:
                    if isinstance(part, ToolReturnPart) and part.tool_call_id:
                        answered_ids.add(part.tool_call_id)
                idx -= 1
            if idx >= 0 and isinstance(items[idx], ModelResponse) and items[idx].tool_calls:
                expected_ids = {tc.tool_call_id for tc in items[idx].tool_calls if tc.tool_call_id}
                if expected_ids and not expected_ids.issubset(answered_ids):
                    del items[idx:]
                    continue
        break
    return items


async def fork_checkpoint_state(
    db: AsyncSession,
    source_thread_id: str,
    source_checkpoint_id: str,
    new_thread_id: str,
    *,
    owner_id: int | None = None,
    expected_run_id: str | None = None,
    allow_intermediate: bool = False,
) -> tuple[str, list[ModelMessage]]:
    """在同一数据库事务内从源步骤快照克隆完整消息、摘要、技能激活状态、延迟工具选择与任务清单到新线程。"""
    snapshot = await load_step_snapshot(db, source_checkpoint_id, thread_id=source_thread_id)
    if (
        snapshot is None
        or snapshot.pending_interrupt_json is not None
        or (expected_run_id is not None and snapshot.run_id != expected_run_id)
    ):
        raise ValueError("来源终态检查点不可用或状态不完整")
    messages = deserialize_messages(snapshot.messages_json)
    is_terminal_snapshot = snapshot.node_name in ("completed", "seed") or (
        snapshot.node_name in ("model", "guard")
        and bool(messages)
        and isinstance(messages[-1], ModelResponse)
        and not messages[-1].tool_calls
    )
    if not allow_intermediate and not is_terminal_snapshot:
        raise ValueError("来源终态检查点不可用或状态不完整")
    if allow_intermediate:
        messages = _strip_unclosed_trailing_tool_calls(messages)

    source_state = snapshot.state_json if isinstance(snapshot.state_json, dict) else {}
    cloned_state = HarnessState(
        messages=messages,
        summary=str(source_state.get("summary") or ""),
        deferred_tool_selection=dict(source_state.get("deferred_tool_selection") or {}),
        active_skill_state=dict(source_state.get("active_skill_state") or {}),
        task_list=source_state.get("task_list"),
        steps_since_task_update=int(source_state.get("steps_since_task_update") or 0),
        recent_tool_signatures=[],
        stall_strikes=0,
        completion_guard_retries=0,
    )
    seeded = await save_step_snapshot(
        db,
        thread_id=new_thread_id,
        run_id=snapshot.run_id,
        owner_id=owner_id if owner_id is not None else snapshot.owner_id,
        node_name="seed",
        step_index=0,
        state=cloned_state,
        parent_checkpoint_id=source_checkpoint_id,
        pending_interrupt=None,
        metadata={
            "forked_from_thread_id": source_thread_id,
            "forked_from_checkpoint_id": source_checkpoint_id,
            "source_run_id": snapshot.run_id,
        },
    )
    return seeded.id, messages


def latest_tool_calling_message(messages: Sequence[ModelMessage]) -> ModelResponse | None:
    for msg in reversed(messages):
        if isinstance(msg, ModelResponse) and msg.tool_calls:
            return msg
        if not (isinstance(msg, ModelRequest) and any(isinstance(part, ToolReturnPart) for part in msg.parts)):
            return None
    return None


def _exception_cause_types(error: BaseException) -> list[str]:
    names = []
    seen = {id(error)}
    current = error.__cause__ or error.__context__
    while current is not None and id(current) not in seen and len(names) < 5:
        seen.add(id(current))
        names.append(type(current).__name__[:80])
        current = current.__cause__ or current.__context__
    return names


def build_model_call_reserver(
    run_id: str,
    lease_token: str,
) -> Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[None]]:
    async def on_attempt_start(db: AsyncSession, _operation: UpstreamRetryOperation) -> None:
        await reserve_model_call(db, run_id, lease_token)

    return on_attempt_start


async def account_model_response(
    response: ModelResponse,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    max_total_tokens: int | None,
) -> None:
    tokens, _, _ = reported_model_usage(response)
    token_exceeded = False
    if tokens is not None:
        async with sessions.begin() as db:
            token_exceeded = await record_model_tokens(db, run_id, lease_token, tokens)
    if tokens is None and max_total_tokens is not None:
        raise TokenUsageUnavailableError("上游未报告完整 Token 用量")
    if token_exceeded:
        raise TokenBudgetExceeded("总 Token 用量已超过上限")


def check_model_output(response: ModelResponse) -> None:
    details = response.provider_details or {}
    reason = (
        details.get("finish_reason")
        or details.get("stop_reason")
        or details.get("stopReason")
        or response.finish_reason
    )
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")


def _map_model_span_error(exc: Exception, handle: SpanHandle) -> None:
    if isinstance(exc, ModelProviderTimeout):
        handle.failure_code = RunTimeoutReason.PROVIDER.value
    elif isinstance(exc, ModelExecutionTimeout):
        handle.failure_code = RunTimeoutReason.MODEL.value
    elif isinstance(exc, TokenBudgetExceeded):
        handle.failure_code = "token_budget_exceeded"
    elif isinstance(exc, TokenUsageUnavailableError):
        handle.failure_code = "token_usage_unavailable"
    elif isinstance(exc, ModelOutputLimitExceeded):
        handle.failure_code = "output_limit"
    else:
        reason, _ = classify_model_failure(exc)
        handle.failure_code = reason.value if hasattr(reason, "value") else str(reason or RunRuntimeFailureReason.TOOL.value)


async def invoke_step_model(
    *,
    model: Model,
    context: RunContext,
    sessions: async_sessionmaker[AsyncSession],
    prepared: PreparedModelInput,
    buffer: RunEventBuffer | None = None,
    publish_text: bool = True,
    publish_reasoning: bool = True,
    step_index: int | None = None,
    on_span_recorded: Callable[[str], None] | None = None,
) -> ModelResponse:
    input_messages: list[ModelMessage] = (
        ([prepared.system_message] if prepared.system_message is not None else []) + list(prepared.messages)
    )
    request_parameters = ModelRequestParameters(
        function_tools=[tool.definition for tool in prepared.tools],
    )
    context_tokens = prepared.estimated_input_tokens or count_context_tokens(input_messages, tools=prepared.tools)
    redis_enabled = context.settings.run.redis_enabled

    async def invoke(mark_data_received: Callable[[], None]) -> ModelResponse:
        model_settings, mrp = model.prepare_request(None, request_parameters)
        segment_id = f"step:{step_index or 0}:{uuid4().hex[:8]}"
        segment_started = False
        segment_committed = False

        async def ensure_segment_started() -> None:
            nonlocal segment_started
            if buffer is None or segment_started:
                return
            async with sessions.begin() as db:
                event = await append_model_boundary(
                    db,
                    context.run_id,
                    context.lease_token,
                    segment_id,
                    ts_ms=now_ms(),
                )
            await notify_run_event(context.run_id, event.sequence, redis_enabled=redis_enabled)
            buffer.start_segment(segment_id, anchor_seq=event.sequence)
            segment_started = True

        try:
            if isinstance(model, FunctionModel) and model.stream_function is None:
                response = await model.request(input_messages, model_settings, mrp)
                mark_data_received()
                if buffer is not None:
                    for part in response.parts:
                        if isinstance(part, ThinkingPart) and publish_reasoning:
                            reasoning = public_reasoning_text(part)
                            if reasoning:
                                await ensure_segment_started()
                                await buffer.add_reasoning(reasoning)
                        elif isinstance(part, TextPart) and publish_text and part.content:
                            await ensure_segment_started()
                            await buffer.add_text(part.content)
            else:
                async with model.request_stream(input_messages, model_settings, mrp) as stream:
                    iterator = aiter(stream)
                    next_task: asyncio.Task[ModelResponseStreamEvent] | None = None
                    try:
                        while True:
                            if next_task is None:
                                next_task = asyncio.ensure_future(anext(iterator))
                            timeout = buffer.time_until_flush() if buffer is not None else None
                            if timeout is not None:
                                done, _ = await asyncio.wait({next_task}, timeout=timeout)
                                if not done:
                                    assert buffer is not None
                                    await buffer.flush_live()
                                    continue
                            else:
                                await asyncio.wait({next_task})
                            try:
                                event = next_task.result()
                            except StopAsyncIteration:
                                next_task = None
                                break
                            next_task = None
                            mark_data_received()
                            if buffer is None:
                                continue
                            if isinstance(event, PartStartEvent):
                                if isinstance(event.part, ThinkingPart) and publish_reasoning:
                                    reasoning = public_reasoning_text(event.part)
                                    if reasoning:
                                        await ensure_segment_started()
                                        await buffer.add_reasoning(reasoning)
                                elif isinstance(event.part, TextPart) and publish_text and event.part.content:
                                    await ensure_segment_started()
                                    await buffer.add_text(event.part.content)
                            elif isinstance(event, PartDeltaEvent):
                                if isinstance(event.delta, ThinkingPartDelta) and publish_reasoning:
                                    reasoning = public_reasoning_text(event.delta)
                                    if reasoning:
                                        await ensure_segment_started()
                                        await buffer.add_reasoning(reasoning)
                                elif isinstance(event.delta, TextPartDelta) and publish_text and event.delta.content_delta:
                                    await ensure_segment_started()
                                    await buffer.add_text(event.delta.content_delta)
                    finally:
                        if next_task is not None and not next_task.done():
                            next_task.cancel()
                            with suppress(asyncio.CancelledError, StopAsyncIteration):
                                await next_task
                        elif next_task is not None and next_task.done() and not next_task.cancelled():
                            with suppress(StopAsyncIteration):
                                next_task.exception()
                    response = stream.get()

            if buffer is not None and segment_started:
                await buffer.commit_segment(finish_segment_id=segment_id, ts_ms=now_ms())
                segment_committed = True
            return response
        finally:
            if buffer is not None and segment_started and not segment_committed:
                commit_task = asyncio.create_task(buffer.commit_segment(allow_cancel_requested=True))
                commit_task.add_done_callback(lambda done_task: None if done_task.cancelled() else done_task.exception())
                with suppress(RunConflictError):
                    await asyncio.shield(commit_task)

    on_start = build_model_call_reserver(context.run_id, context.lease_token)
    started = time.perf_counter()
    timeout_seconds = context.budgets.model_timeout_seconds
    async with trace_span(
        context.trace_scope,
        kind=SpanKind.MODEL.value,
        name=f"model.step.{step_index}" if step_index is not None else "model.invoke",
        step_index=step_index,
        model_id=context.model_id,
        provider_id=context.provider_id,
        model_name=context.model_name,
        attributes={"context_tokens": context_tokens},
        error_mapper=_map_model_span_error,
    ) as model_span:
        logger.info("模型调用开始 run_id={} timeout_seconds={}", context.run_id, timeout_seconds)
        model_deadline = asyncio.timeout(timeout_seconds)
        try:
            async with model_deadline:
                response = await invoke_with_provider_retry(
                    invoke,
                    sessions,
                    deadline=model_deadline.when(),
                    max_retries=context.settings.run.model_retry_max_attempts,
                    retry_delay_seconds=context.settings.run.model_retry_delay_seconds,
                    log_context=f"run_id={context.run_id}",
                    on_attempt_start=on_start,
                )
            logger.info(
                "模型调用完成 run_id={} timeout_seconds={} elapsed_ms={}",
                context.run_id,
                timeout_seconds,
                round((time.perf_counter() - started) * 1000),
            )
        except TimeoutError as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000)
            if not model_deadline.expired() and not isinstance(exc, ModelRetryWindowExpired):
                logger.warning(
                    "模型上游读取超时 run_id={} timeout_seconds={} elapsed_ms={} cause_types={}",
                    context.run_id,
                    timeout_seconds,
                    elapsed_ms,
                    _exception_cause_types(exc),
                )
                raise ModelProviderTimeout("模型上游读取超时") from exc
            logger.warning(
                "模型调用超时 run_id={} timeout_seconds={} elapsed_ms={}",
                context.run_id,
                timeout_seconds,
                elapsed_ms,
            )
            raise ModelExecutionTimeout("单次模型调用超过时限") from exc
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000)
            logger.warning(
                "模型调用失败 run_id={} timeout_seconds={} elapsed_ms={} error_type={} cause_types={}",
                context.run_id,
                timeout_seconds,
                elapsed_ms,
                type(exc).__name__,
                _exception_cause_types(exc),
            )
            raise

        aliases = {
            name: target
            for name, target in context.authorization.tool_aliases.items()
            if target in context.authorization.allowed_names and name not in context.authorization.allowed_names
        }
        if response.tool_calls and aliases:
            normalized_parts = [
                replace(part, tool_name=aliases.get(part.tool_name, part.tool_name))
                if isinstance(part, ToolCallPart)
                else part
                for part in response.parts
            ]
            response = replace(response, parts=normalized_parts)

        detailed = reported_detailed_usage(response)
        resp_details = response.provider_details or {}
        finish_reason = (
            resp_details.get("finish_reason")
            or resp_details.get("stop_reason")
            or resp_details.get("stopReason")
            or response.finish_reason
        )
        model_span.ttft_ms = detailed["ttft_ms"]
        model_span.model_id = detailed["served_model_id"] if detailed["served_model_id"] is not None else context.model_id
        model_span.provider_id = detailed["served_provider_id"] if detailed["served_provider_id"] is not None else context.provider_id
        model_span.model_name = detailed["model_name"] or context.model_name
        model_span.input_tokens = detailed["input_tokens"]
        model_span.output_tokens = detailed["output_tokens"]
        model_span.cached_input_tokens = detailed["cached_input_tokens"]
        model_span.reasoning_tokens = detailed["reasoning_tokens"]
        model_span.total_tokens = detailed["total_tokens"]
        model_span.attributes = {
            "finish_reason": str(finish_reason) if finish_reason is not None else None,
            "context_tokens": context_tokens,
            "tool_call_count": len(response.tool_calls),
        }
        await account_model_response(response, sessions, context.run_id, context.lease_token, context.budgets.max_total_tokens)
        check_model_output(response)
        if on_span_recorded is not None:
            on_span_recorded(model_span.record_id)
        return response


def _build_approval_actions(calls: Sequence[ToolCallPart], *, secret_key: str) -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []
    for call in calls:
        args = call.args_as_dict()
        arguments = json.dumps(args, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        digest = hmac.new(secret_key.encode(), arguments.encode(), hashlib.sha256).hexdigest()
        approved_action: dict[str, Any] = {
            "name": call.tool_name,
            "arguments_hash": digest,
            "call_id": call.tool_call_id,
        }
        preview = approval_preview(args, tool_name=call.tool_name)
        if preview:
            approved_action["preview"] = preview
        actions.append(approved_action)
    if not actions:
        raise ValueError("审批中断没有待审核动作")
    return actions


def _resolve_approval_decisions(
    interrupt: RunInterrupt,
    pending_calls: Sequence[Mapping[str, Any]],
) -> dict[str, str]:
    saved_actions = list((interrupt.payload or {}).get("actions") or [])
    raw_decisions = list((interrupt.resolution or {}).get("decisions") or (["approve"] * len(saved_actions)))
    by_call_id: dict[str, str] = {}
    approval_pending_ids = [
        str(item["tool_call_id"])
        for item in pending_calls
        if item.get("requires_approval") and item.get("tool_call_id")
    ]
    for idx, (action, decision) in enumerate(zip(saved_actions, raw_decisions, strict=False)):
        call_id = action.get("call_id") if isinstance(action, Mapping) else None
        if isinstance(call_id, str) and call_id:
            by_call_id[call_id] = str(decision)
        elif idx < len(approval_pending_ids):
            by_call_id[approval_pending_ids[idx]] = str(decision)
    return by_call_id


class HarnessToolScheduler:
    def __init__(
        self,
        context: RunContext,
        *,
        sessions: async_sessionmaker[AsyncSession],
        tools: Sequence[BoundTool],
        interrupt_on: Mapping[str, bool],
        session_allowed_names: Iterable[str],
        on_tool_span: Callable[[str], None] | None = None,
    ) -> None:
        self.context = context
        self.sessions = sessions
        self.run_id = context.run_id
        self.lease_token = context.lease_token
        self.owner_id = context.owner_id
        self.on_tool_span = on_tool_span
        self.tool_call_semaphore = asyncio.Semaphore(context.budgets.tool_call_concurrency)
        self.tool_timeout_seconds = context.budgets.tool_timeout_seconds
        self.allowed_names = context.authorization.allowed_names
        self.deferred_tools = dict(context.authorization.deferred_tools)
        self.tool_specs = dict(context.authorization.tool_specs)
        self.control_state_context = ControlStateContext(
            run_id=self.run_id,
            allowed_names=self.allowed_names,
            tool_aliases=dict(context.authorization.tool_aliases),
            tool_specs=self.tool_specs,
        )
        self.managed_tool_names = frozenset(name for name, spec in self.tool_specs.items() if spec.tool_id is not None)
        self.interrupt_on = dict(interrupt_on)
        self.session_allowed_names: frozenset[str] = frozenset(session_allowed_names)
        self.approved_call_ids: set[str] = set()
        self.tools_by_name: dict[str, BoundTool] = {item.name: item for item in tools}

    def is_control_tool(self, name: str) -> bool:
        spec = self.tool_specs.get(name)
        return bool(spec is not None and spec.control_plane)

    def _state_skill_allowed_tools(self, state_mapping: Mapping[str, Any]) -> set[str] | None:
        raw = state_mapping.get("active_skill_state")
        if isinstance(raw, dict) and raw.get("run_id") == self.run_id and isinstance(raw.get("allowed_tools"), list):
            return {name for name in raw["allowed_tools"] if isinstance(name, str)}
        return None

    async def execute_control_calls(
        self,
        state: HarnessState,
        calls: Sequence[ToolCallPart],
        *,
        batch_size: int,
        step_index: int | None = None,
    ) -> tuple[list[ToolReturnPart], dict[str, Any]]:
        if not calls:
            return [], {}
        out_parts: list[ToolReturnPart] = []
        state_updates: dict[str, Any] = {}
        working_state = state.as_mapping()
        for call in calls:
            active_skill_allowed = self._state_skill_allowed_tools(working_state)
            part = await execute_governed_tool_call(
                sessions=self.sessions,
                run_id=self.run_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                settings=self.context.settings,
                state=working_state,
                call=call,
                tools_by_name=self.tools_by_name,
                tool_specs=self.tool_specs,
                allowed_names=self.allowed_names,
                deferred_tools=self.deferred_tools,
                managed_tool_names=self.managed_tool_names,
                active_skill_allowed=active_skill_allowed,
                session_allowed_names=self.session_allowed_names,
                approved_call_ids=self.approved_call_ids,
                tool_call_semaphore=self.tool_call_semaphore,
                tool_timeout_seconds=self.tool_timeout_seconds,
                batch_size=batch_size,
                action_batch_size=0,
                control_plane=True,
                task_id=None,
                trace_scope=self.context.trace_scope,
                step_index=step_index,
                on_tool_span=self.on_tool_span,
            )
            out_parts.append(part)
            if not is_tool_return_error(part):
                tool_obj = self.tools_by_name.get(call.tool_name)
                spec = self.tool_specs.get(call.tool_name) or (tool_obj.spec if tool_obj is not None else None)
                if spec is not None and spec.extract_control_state is not None:
                    extracted = spec.extract_control_state(
                        self.control_state_context,
                        part,
                        working_state,
                    )
                    if extracted:
                        if "deferred_tool_selection" in extracted:
                            merged = merge_deferred_tool_selection(
                                working_state.get("deferred_tool_selection"),
                                extracted["deferred_tool_selection"],
                            )
                            extracted = {**extracted, "deferred_tool_selection": merged}
                        state_updates.update(extracted)
                        working_state.update(extracted)
        return out_parts, state_updates

    async def execute_action_calls(
        self,
        state: HarnessState,
        calls: Sequence[ToolCallPart],
        *,
        batch_size: int,
        step_index: int | None = None,
        resumed_decisions: Mapping[str, str] | None = None,
    ) -> ActionStepResult:
        if not calls:
            return ActionStepResult(
                recent_tool_signatures=list(state.recent_tool_signatures),
                stall_strikes=state.stall_strikes,
            )

        async with self.sessions() as db:
            current_run = await db.get(AgentRun, self.run_id)
            denied_names = await denied_tool_names(db, self.run_id, self.allowed_names)
            allowed = await allowed_session_tools(db, current_run, run_settings=self.context.settings.run) if current_run else {}
            self.session_allowed_names = frozenset(allowed)

        auto_approve_automation = is_automation_auto_approved(current_run, run_settings=self.context.settings.run)
        deny_unapproved_automation = (
            current_run is not None
            and current_run.automation_id is not None
            and current_run.automation_approval_policy == AutomationApprovalPolicy.DENY_UNAPPROVED.value
        )

        rejected_ids: set[str] = set()
        policy_denied_ids: set[str] = set()

        if resumed_decisions is not None:
            for call in calls:
                decision = resumed_decisions.get(call.tool_call_id)
                if decision == "approve":
                    self.approved_call_ids.add(call.tool_call_id)
                elif decision is not None:
                    rejected_ids.add(call.tool_call_id)
        else:
            approval_calls: list[ToolCallPart] = []
            for call in calls:
                name = call.tool_name
                if (
                    self.interrupt_on.get(name)
                    and call.tool_call_id not in self.approved_call_ids
                    and name not in self.session_allowed_names
                    and name not in denied_names
                ):
                    if auto_approve_automation:
                        self.approved_call_ids.add(call.tool_call_id)
                    else:
                        approval_calls.append(call)

            if approval_calls:
                if deny_unapproved_automation:
                    for call in approval_calls:
                        policy_denied_ids.add(call.tool_call_id)
                else:
                    approval_ids = {call.tool_call_id for call in approval_calls}
                    actions = _build_approval_actions(approval_calls, secret_key=self.context.settings.run.secret_key)
                    pending_calls = tuple(
                        {
                            "tool_call_id": call.tool_call_id,
                            "tool_name": call.tool_name,
                            "args": call.args_as_dict(),
                            "requires_approval": call.tool_call_id in approval_ids,
                        }
                        for call in calls
                    )
                    return ActionStepResult(
                        pending_interrupt=PendingInterrupt(
                            kind=InterruptKind.TOOL_APPROVAL,
                            raw_payload={"actions": actions},
                            interrupt_id=None,
                            pending_calls=pending_calls,
                            deferred_call=None,
                        ),
                        recent_tool_signatures=list(state.recent_tool_signatures),
                        stall_strikes=state.stall_strikes,
                    )

        indexed_results: dict[int, ToolReturnPart] = {}
        runnable: list[tuple[int, ToolCallPart]] = []
        for idx, call in enumerate(calls):
            if call.tool_call_id in policy_denied_ids:
                indexed_results[idx] = ToolReturnPart(
                    tool_name=call.tool_name,
                    content="当前自动化配置为严格无人工审批模式（deny_unapproved），未预先授予常驻放行权限的写操作已自动拦截；请勿重试该写操作，直接基于已有只读信息汇总结果。",
                    tool_call_id=call.tool_call_id,
                    outcome="denied",
                    metadata={"is_error": True},
                )
            elif call.tool_call_id in rejected_ids:
                indexed_results[idx] = ToolReturnPart(
                    tool_name=call.tool_name,
                    content="用户已拒绝该操作；该工具未执行，请根据已完成的结果继续或向用户说明。",
                    tool_call_id=call.tool_call_id,
                    outcome="denied",
                    metadata={"is_error": True},
                )
            else:
                runnable.append((idx, call))

        state_mapping = state.as_mapping()
        active_skill_allowed = self._state_skill_allowed_tools(state_mapping)
        current_task_id = active_task_id(state.task_list)

        async def dispatch_one(call: ToolCallPart) -> ToolReturnPart:
            return await execute_governed_tool_call(
                sessions=self.sessions,
                run_id=self.run_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                settings=self.context.settings,
                state=state_mapping,
                call=call,
                tools_by_name=self.tools_by_name,
                tool_specs=self.tool_specs,
                allowed_names=self.allowed_names,
                deferred_tools=self.deferred_tools,
                managed_tool_names=self.managed_tool_names,
                active_skill_allowed=active_skill_allowed,
                session_allowed_names=self.session_allowed_names,
                approved_call_ids=self.approved_call_ids,
                tool_call_semaphore=self.tool_call_semaphore,
                tool_timeout_seconds=self.tool_timeout_seconds,
                batch_size=batch_size,
                action_batch_size=len(calls),
                control_plane=False,
                task_id=current_task_id,
                trace_scope=self.context.trace_scope,
                step_index=step_index,
                on_tool_span=self.on_tool_span,
            )

        try:
            if len(runnable) == 1:
                idx, call = runnable[0]
                indexed_results[idx] = await dispatch_one(call)
            elif runnable:
                gathered = await asyncio.gather(*(dispatch_one(call) for _, call in runnable))
                for (idx, _), outcome in zip(runnable, gathered, strict=True):
                    indexed_results[idx] = outcome
        except DeferredToolCallSignal as signal:
            raw_payload = {k: v for k, v in (signal.payload or {}).items() if k != "kind"}
            if signal.kind == InterruptKind.USER_QUESTION:
                raw_payload = AskUserQuestionIn.model_validate(raw_payload).model_dump(mode="json")
            fallback_call = runnable[0][1] if len(runnable) == 1 else calls[0]
            deferred_call = {
                "tool_call_id": signal.tool_call_id or fallback_call.tool_call_id,
                "tool_name": signal.tool_name or fallback_call.tool_name,
            }
            return ActionStepResult(
                pending_interrupt=PendingInterrupt(
                    kind=signal.kind,
                    raw_payload=raw_payload,
                    interrupt_id=signal.interrupt_id,
                    pending_calls=(),
                    deferred_call=deferred_call,
                ),
                recent_tool_signatures=list(state.recent_tool_signatures),
                stall_strikes=state.stall_strikes,
            )

        out_parts = [indexed_results[idx] for idx in range(len(calls))]
        batch_sigs = [
            _tool_call_signature(
                calls[idx],
                is_error=is_tool_return_error(indexed_results[idx]),
                output_text=indexed_results[idx].content,
            )
            for idx in range(len(calls))
        ]
        recent_sigs = [*state.recent_tool_signatures, *batch_sigs][-_DOOM_LOOP_HISTORY_LIMIT:]
        strikes = state.stall_strikes
        loop_reason = _detect_doom_loop_streak(recent_sigs)
        doom_warning: ModelRequest | None = None
        if loop_reason is not None:
            terminated = strikes >= 1
            if self.context.trace_scope is not None:
                scope = self.context.trace_scope
                await emit_instant_span(
                    TraceSpanStart(
                        id=str(uuid4()),
                        trace_id=scope.trace_id,
                        span_id=new_span_id(),
                        parent_span_id=scope.parent_span_id,
                        run_id=scope.run_id,
                        parent_run_id=scope.parent_run_id,
                        session_id=scope.session_id,
                        owner_id=scope.owner_id,
                        agent_id=scope.agent_id,
                        automation_id=scope.automation_id,
                        span_kind=SpanKind.GUARD.value,
                        name="guard.doom_loop",
                        started_at_ms=now_ms(),
                        attributes={"reason": loop_reason, "strikes": strikes + 1, "terminated": terminated},
                    ),
                    status=SpanStatus.ERROR.value if terminated else SpanStatus.OK.value,
                    failure_code="doom_loop_detected" if terminated else None,
                )
            if terminated:
                raise DoomLoopDetectedError(f"检测到死循环停滞，已终止执行：{loop_reason}")
            strikes += 1
            doom_warning = ModelRequest(
                parts=[
                    UserPromptPart(
                        content=(
                            f"[系统防死循环提醒] {loop_reason}，当前方向未产生有效推进。"
                            "请立即停止重复相同调用，更换工具、排查路径/参数，或直接汇总已确认事实与受阻原因。"
                        )
                    )
                ],
                metadata={
                    "msg_id": f"doom-loop-strike-{strikes}-{self.run_id}-{len(recent_sigs)}",
                    "is_system_guard": True,
                    "is_doom_loop_warning": True,
                },
            )
        return ActionStepResult(
            tool_return_parts=out_parts,
            doom_loop_warning=doom_warning,
            recent_tool_signatures=recent_sigs,
            stall_strikes=strikes,
        )


async def run_harness_loop(
    *,
    run_config: RuntimeRunConfig,
    context: RunContext,
    sessions: async_sessionmaker[AsyncSession],
    model: Model,
    tools: Sequence[BoundTool],
    scheduler: HarnessToolScheduler,
    state: HarnessState,
    parent_checkpoint_id: str | None,
    initial_step_index: int = 0,
    resume_directive: ResumeDirective | None = None,
    summarizer: Callable[[list[ModelMessage]], Awaitable[str]] | None = None,
    completion_guard: Callable[[], Awaitable[str | None]] | None = None,
    publish_text: bool = True,
    publish_reasoning: bool = True,
    is_forkable_run: bool = False,
    on_model_step: Callable[[], int] | None = None,
    pending_tool_span_ids: list[str] | None = None,
) -> LoopOutcome:
    """显式单库事务异步 Harness 循环：model -> control -> action -> guard，支持非重放挂起与恢复。"""
    all_tools = list(tools)
    static_system_prompt = build_system_prompt(
        agent_instructions=run_config.system_prompt,
        tool_names=run_config.tool_names,
        tool_prompt_groups=run_config.tool_prompt_groups,
        tool_prompt_fragments=run_config.tool_prompt_fragments,
        model_id=run_config.model_id,
        model_name=run_config.model_name,
        model_external_id=run_config.model_external_id,
    )
    request_input_budget = run_config.request_input_budget()
    compaction_input_budget = run_config.compaction_input_budget()
    compaction_trigger_tokens, _ = run_config.compaction_summarization_limits()
    snapshot_meta = run_config.snapshot_metadata()
    redis_enabled = context.settings.run.redis_enabled
    tool_span_sink = pending_tool_span_ids if pending_tool_span_ids is not None else []

    buffer = RunEventBuffer(
        sessions,
        context.run_id,
        context.lease_token,
        flush_interval_ms=context.settings.run.stream_flush_interval_ms,
        flush_max_chars=context.settings.run.stream_flush_max_chars,
        redis_enabled=redis_enabled,
    )

    last_cp_id = parent_checkpoint_id
    step_index = initial_step_index
    loop_iterations = 0
    max_iterations = max(1, int(run_config.recursion_limit))

    async def _emit_span_checkpoint(
        span_ids: Sequence[str],
        checkpoint_id: str,
        *,
        forkable: bool,
    ) -> None:
        if not span_ids:
            return
        ids_tuple = tuple(span_ids)
        await emit_spans_checkpointed(
            TraceSpanBatchCheckpoint(
                run_id=context.run_id,
                span_record_ids=ids_tuple,
                checkpoint_id=checkpoint_id,
                forkable_ids=frozenset(ids_tuple) if forkable else frozenset(),
                non_forkable_ids=frozenset() if forkable else frozenset(ids_tuple),
            )
        )

    async def _commit_action_result(action_result: ActionStepResult, *, step_idx: int) -> LoopOutcome | None:
        nonlocal last_cp_id
        if action_result.pending_interrupt is not None:
            return LoopOutcome(
                checkpoint_id=last_cp_id,
                messages=list(state.messages),
                state=state,
                step_index=step_idx,
                paused_interrupt=action_result.pending_interrupt,
            )
        if action_result.tool_return_parts:
            state.messages.append(ModelRequest(parts=action_result.tool_return_parts))
        if action_result.doom_loop_warning is not None:
            state.messages.append(action_result.doom_loop_warning)
        state.steps_since_task_update += 1
        state.recent_tool_signatures = action_result.recent_tool_signatures
        state.stall_strikes = action_result.stall_strikes

        async with sessions.begin() as db:
            snap = await save_step_snapshot(
                db,
                thread_id=run_config.thread_id,
                run_id=run_config.run_id,
                owner_id=run_config.owner_id,
                node_name="action",
                step_index=step_idx,
                state=state,
                parent_checkpoint_id=last_cp_id,
                pending_interrupt=None,
                metadata=snapshot_meta,
            )
            last_cp_id = snap.id
        if tool_span_sink:
            recorded = list(tool_span_sink)
            tool_span_sink.clear()
            await _emit_span_checkpoint(recorded, last_cp_id, forkable=is_forkable_run)
        return None

    # ── 恢复阶段：零重放续接挂起的中断步骤 ──
    if resume_directive is not None:
        pending = resume_directive.pending
        interrupt = resume_directive.interrupt
        step_index += 1
        if pending.kind in (InterruptKind.USER_QUESTION, InterruptKind.DELEGATION):
            if pending.deferred_call is None:
                raise ValueError("延迟恢复中断缺少工具调用标识")
            deferred_call_id = str(pending.deferred_call["tool_call_id"])
            deferred_tool_name = str(pending.deferred_call["tool_name"])
            result_text = format_deferred_resume_result(
                pending.kind,
                interrupt.payload or {},
                interrupt.resolution or {},
            )
            part = ToolReturnPart(
                tool_name=deferred_tool_name,
                content=result_text,
                tool_call_id=deferred_call_id,
                outcome="success",
            )
            state.messages.append(ModelRequest(parts=[part]))
            state.steps_since_task_update += 1
            spec = scheduler.tool_specs.get(deferred_tool_name)
            call_kind = spec.call_kind if spec is not None else RunCallKind.TOOL
            display_name = (spec.display_name or deferred_tool_name) if spec is not None else deferred_tool_name
            public_call_id = str(uuid5(NAMESPACE_URL, f"{run_config.run_id}:{deferred_call_id}"))
            output_preview, output_truncated = build_tool_event_preview(result_text)
            async with sessions.begin() as db:
                await append_tool_event(
                    db,
                    run_config.run_id,
                    context.lease_token,
                    RunEventType.TOOL_COMPLETED,
                    public_call_id,
                    deferred_tool_name,
                    call_kind=call_kind,
                    display_name=display_name,
                    task_id=active_task_id(state.task_list),
                    output_preview=output_preview,
                    output_truncated=output_truncated,
                    ts_ms=now_ms(),
                )
                snap = await save_step_snapshot(
                    db,
                    thread_id=run_config.thread_id,
                    run_id=run_config.run_id,
                    owner_id=run_config.owner_id,
                    node_name="action",
                    step_index=step_index,
                    state=state,
                    parent_checkpoint_id=last_cp_id,
                    pending_interrupt=None,
                    metadata=snapshot_meta,
                )
                last_cp_id = snap.id
            await notify_run_event(run_config.run_id, redis_enabled=redis_enabled)
        elif pending.kind == InterruptKind.TOOL_APPROVAL:
            pending_calls = [
                ToolCallPart(
                    tool_name=str(item["tool_name"]),
                    args=item.get("args") or {},
                    tool_call_id=str(item["tool_call_id"]),
                )
                for item in pending.pending_calls
            ]
            resumed_decisions = _resolve_approval_decisions(interrupt, pending.pending_calls)
            parent_ai = latest_tool_calling_message(state.messages)
            original_batch_size = len(parent_ai.tool_calls) if parent_ai is not None else len(pending_calls)
            action_result = await scheduler.execute_action_calls(
                state,
                pending_calls,
                batch_size=original_batch_size,
                step_index=step_index,
                resumed_decisions=resumed_decisions,
            )
            paused = await _commit_action_result(action_result, step_idx=step_index)
            if paused is not None:
                return paused
        else:
            raise ValueError(f"不支持的中断恢复类型：{pending.kind}")

    # ── 主循环：model -> control -> action -> guard ──
    while True:
        loop_iterations += 1
        if loop_iterations > max_iterations:
            raise StepLimitExceededError("达到单次运行最大步数上限")

        # 1. 中途 /steer DB 轮询与去重注入
        pending_steers: list[dict] = []
        if run_config.lease_token:
            async with sessions() as db:
                pending_steers = await peek_run_steering(db, run_config.run_id, run_config.lease_token)
        existing_steer_ids = {
            str(msg.metadata["msg_id"])
            for msg in state.messages
            if isinstance(msg, ModelRequest)
            and isinstance(msg.metadata, dict)
            and isinstance(msg.metadata.get("msg_id"), str)
        }
        seen_steer_ids: list[str] = []
        steering_messages: list[ModelRequest] = []
        for item in pending_steers:
            steer_id = item["id"]
            seen_steer_ids.append(steer_id)
            msg_id = f"steer:{steer_id}"
            if msg_id not in existing_steer_ids:
                steering_messages.append(
                    ModelRequest(
                        parts=[UserPromptPart(content=f"[用户中途补充引导]\n{item['content']}")],
                        metadata={"is_steering": True, "msg_id": msg_id},
                    )
                )

        effective_mapping = state.as_mapping()
        if steering_messages:
            effective_mapping["messages"] = [*state.messages, *steering_messages]

        model_step = on_model_step() if on_model_step is not None else (step_index + 1)
        prepared, compacted_prefix_count, updated_summary = await prepare_step_context(
            effective_mapping,
            system_prompt_text=static_system_prompt,
            context_window=run_config.context_window,
            max_output_tokens=run_config.max_output_tokens,
            request_input_budget=request_input_budget,
            compaction_input_budget=compaction_input_budget,
            compaction_trigger_tokens=compaction_trigger_tokens,
            sessions=sessions,
            run_id=run_config.run_id,
            all_tools=all_tools,
            deferred_tools=context.authorization.deferred_tools,
            tool_specs=context.authorization.tool_specs,
            allowed_names=context.authorization.allowed_names,
            summarizer=summarizer,
            trace_scope=context.trace_scope,
            step_index=model_step,
        )

        recorded_model_span_id: str | None = None

        def _capture_model_span(span_record_id: str) -> None:
            nonlocal recorded_model_span_id
            recorded_model_span_id = span_record_id

        response = await invoke_step_model(
            model=model,
            context=context,
            sessions=sessions,
            prepared=prepared,
            buffer=buffer,
            publish_text=publish_text,
            publish_reasoning=publish_reasoning,
            step_index=model_step,
            on_span_recorded=_capture_model_span,
        )

        # 应用本轮模型步状态并落盘单库步骤快照 + ack steering
        if steering_messages:
            state.messages.extend(steering_messages)
        if updated_summary is not None:
            if compacted_prefix_count > 0:
                state.messages = state.messages[compacted_prefix_count:]
            state.summary = updated_summary
        state.messages.append(response)

        step_index += 1
        async with sessions.begin() as db:
            if seen_steer_ids and run_config.lease_token:
                await ack_run_steering(db, run_config.run_id, run_config.lease_token, seen_steer_ids)
            snap = await save_step_snapshot(
                db,
                thread_id=run_config.thread_id,
                run_id=run_config.run_id,
                owner_id=run_config.owner_id,
                node_name="model",
                step_index=step_index,
                state=state,
                parent_checkpoint_id=last_cp_id,
                pending_interrupt=None,
                metadata=snapshot_meta,
            )
            last_cp_id = snap.id

        if recorded_model_span_id is not None:
            await _emit_span_checkpoint((recorded_model_span_id,), last_cp_id, forkable=is_forkable_run)

        tool_calls = response.tool_calls
        if not tool_calls:
            # 4. Completion guard（最多重试 1 次）
            if completion_guard is not None and state.completion_guard_retries < 1:
                state.completion_guard_retries += 1
                async with trace_span(
                    context.trace_scope,
                    kind=SpanKind.GUARD.value,
                    name="guard.completion",
                    attributes={"retries": state.completion_guard_retries},
                ) as guard_span:
                    correction = await completion_guard()
                    triggered = bool(correction and correction.strip())
                    guard_span.attributes = {
                        "retries": state.completion_guard_retries,
                        "triggered": triggered,
                    }
                if triggered:
                    assert correction is not None
                    state.messages.append(
                        ModelRequest(
                            parts=[UserPromptPart(content=correction.strip())],
                            metadata={"is_system_guard": True},
                        )
                    )
                    step_index += 1
                    async with sessions.begin() as db:
                        snap = await save_step_snapshot(
                            db,
                            thread_id=run_config.thread_id,
                            run_id=run_config.run_id,
                            owner_id=run_config.owner_id,
                            node_name="guard",
                            step_index=step_index,
                            state=state,
                            parent_checkpoint_id=last_cp_id,
                            pending_interrupt=None,
                            metadata=snapshot_meta,
                        )
                        last_cp_id = snap.id
                    continue
            return LoopOutcome(
                checkpoint_id=last_cp_id,
                messages=list(state.messages),
                state=state,
                step_index=step_index,
            )

        control_calls = [call for call in tool_calls if scheduler.is_control_tool(call.tool_name)]
        action_calls = [call for call in tool_calls if not scheduler.is_control_tool(call.tool_name)]

        # 2. Control-plane tools 先于 action 审批门控执行并落盘快照
        if control_calls:
            loop_iterations += 1
            if loop_iterations > max_iterations:
                raise StepLimitExceededError("达到单次运行最大步数上限")
            control_parts, state_updates = await scheduler.execute_control_calls(
                state,
                control_calls,
                batch_size=len(tool_calls),
                step_index=model_step,
            )
            if control_parts:
                state.messages.append(ModelRequest(parts=control_parts))
            if state_updates:
                state.apply_control_updates(state_updates)
            step_index += 1
            async with sessions.begin() as db:
                snap = await save_step_snapshot(
                    db,
                    thread_id=run_config.thread_id,
                    run_id=run_config.run_id,
                    owner_id=run_config.owner_id,
                    node_name="control",
                    step_index=step_index,
                    state=state,
                    parent_checkpoint_id=last_cp_id,
                    pending_interrupt=None,
                    metadata=snapshot_meta,
                )
                last_cp_id = snap.id
            if tool_span_sink:
                recorded = list(tool_span_sink)
                tool_span_sink.clear()
                # 混合 control+action 轮次中，action 尚未闭合时控制面快照不可直接分叉
                await _emit_span_checkpoint(
                    recorded,
                    last_cp_id,
                    forkable=is_forkable_run and not bool(action_calls),
                )

        # 3. Action tools（含审批门控、非重放延迟信号与防死循环检测）
        if action_calls:
            loop_iterations += 1
            if loop_iterations > max_iterations:
                raise StepLimitExceededError("达到单次运行最大步数上限")
            action_result = await scheduler.execute_action_calls(
                state,
                action_calls,
                batch_size=len(tool_calls),
                step_index=model_step,
            )
            step_index += 1
            paused = await _commit_action_result(action_result, step_idx=step_index)
            if paused is not None:
                return paused
