import asyncio
import hashlib
import hmac
import json
import random
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import uuid4

from loguru import logger
from pydantic_ai import (
    Agent,
    AgentRetries,
    DeferredToolRequests,
    DeferredToolResults,
    ModelRetry,
    RunContext as AgentRunContext,
    ToolApproved,
    ToolDenied,
    UsageLimits,
)
from pydantic_ai.capabilities import AbstractCapability, OutputContext, ToolSearch, WrapOutputProcessHandler, WrapToolExecuteHandler
from pydantic_ai.exceptions import ApprovalRequired, ModelRequestTimeout, ModelTimeoutError, RetryModelRequest
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    PartDeltaEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
    ToolCallPart,
    ToolReturn,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestContext
from pydantic_ai.tools import ToolDefinition
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.model import ModelOutputLimitReason, UpstreamRetryOperation
from app.core.enums.observability import SpanKind
from app.core.enums.run import InterruptKind, RunRuntimeFailureReason, RunTimeoutReason
from app.core.settings import AppSettings
from app.models.run import AgentRun, RunInterrupt
from app.schemas.ask_user import AskUserQuestionIn
from app.schemas.task_list import active_task_id
from app.services.harness.context import (
    HarnessState as HarnessState,
    ModelExecutionTimeout,
    ModelProviderTimeout,
    RuntimeRunConfig as RuntimeRunConfig,
    deserialize_messages as deserialize_messages,
    fork_checkpoint_state as fork_checkpoint_state,
    load_latest_thread_snapshot as load_latest_thread_snapshot,
    load_step_snapshot as load_step_snapshot,
    prepare_step_context,
    save_step_snapshot as save_step_snapshot,
    serialize_messages as serialize_messages,
)
from app.services.harness.prompts import build_system_prompt
from app.services.providers.dialects import ModelRetryWindowExpired, ProviderTimeoutError, classify_model_failure, public_reasoning_text
from app.services.providers.gateway import MODEL_RETRY_WINDOW_SECONDS, model_retry_hint, reported_detailed_usage, reported_model_usage
from app.services.runs.events import RunEventBuffer, append_model_boundary
from app.services.runs.hooks import RunTraceScope, SpanHandle, TraceSpanBatchCheckpoint, emit_spans_checkpointed, now_ms, trace_span
from app.services.runs.lifecycle import RunConflictError, TokenBudgetExceeded, ack_run_steering, peek_run_steering, record_model_tokens, reserve_model_call
from app.services.runs.streaming.bus import notify_run_event
from app.services.tools.approval import allowed_session_tools, approval_preview, denied_tool_names, is_automation_auto_approved
from app.services.tools.assembly import make_cjk_tool_search
from app.services.tools.call_runner import record_deferred_tool_completed, run_governed_tool_call
from app.services.tools.registry import ControlStateContext, ResolvedToolset, format_deferred_resume_result

_DOOM_REPEAT, _DOOM_FAILING, _DOOM_LIMIT = 3, 4, 16
_REJECTED_TOOL_MESSAGE = "用户已拒绝该操作；该工具未执行，请根据已完成的结果继续或向用户说明。"
_DENY_UNAPPROVED_MESSAGE = (
    "当前自动化配置为严格无人工审批模式（deny_unapproved），未预先授予常驻放行权限的写操作已自动拦截；"
    "请勿重试该写操作，直接基于已有只读信息汇总结果。"
)


class TokenUsageUnavailableError(Exception):
    pass


class ModelOutputLimitExceeded(Exception):
    pass


class DoomLoopDetectedError(Exception):
    pass


class StepLimitExceededError(Exception):
    pass


@dataclass(slots=True)
class LoopOutcome:
    checkpoint_id: str | None
    messages: list[ModelMessage]
    state: HarnessState
    step_index: int
    paused_interrupt: dict[str, Any] | None = None


def is_tool_return_error(part: ToolReturnPart) -> bool:
    return part.outcome != "success" or (isinstance(part.metadata, dict) and bool(part.metadata.get("is_error")))


def build_model_call_reserver(run_id: str, lease_token: str) -> Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[None]]:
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
    exceeded = False
    if tokens is not None:
        async with sessions.begin() as db:
            exceeded = await record_model_tokens(db, run_id, lease_token, tokens)
    if tokens is None and max_total_tokens is not None:
        raise TokenUsageUnavailableError("上游未报告完整 Token 用量")
    if exceeded:
        raise TokenBudgetExceeded("总 Token 用量已超过上限")


def check_model_output(response: ModelResponse) -> None:
    details = response.provider_details or {}
    reason = details.get("finish_reason") or details.get("stop_reason") or details.get("stopReason") or response.finish_reason
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")


def _same_sig(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return a.get("output_hash") is not None and (a.get("tool"), a.get("args_hash"), a.get("output_hash")) == (
        b.get("tool"),
        b.get("args_hash"),
        b.get("output_hash"),
    )


def _tool_sig(call: ToolCallPart, *, is_error: bool, output_text: Any = "") -> dict[str, Any]:
    raw_args = json.dumps(call.args_as_dict(), sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    raw_out = output_text if isinstance(output_text, str) else json.dumps(output_text, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    return {
        "tool": str(call.tool_name or ""),
        "args_hash": hashlib.sha256(raw_args.encode("utf-8")).hexdigest(),
        "output_hash": hashlib.sha256(raw_out.strip().encode("utf-8")).hexdigest(),
        "is_error": bool(is_error),
    }


def _detect_doom_loop_streak(history: Sequence[dict[str, Any]]) -> str | None:
    if not history:
        return None
    last = history[-1]
    same = 0
    for entry in reversed(history):
        if not _same_sig(entry, last):
            break
        same += 1
    if same >= _DOOM_REPEAT:
        return f"连续 {same} 次以完全相同参数与相同结果重复调用 {last.get('tool')}"
    if len(history) >= 6:
        w = history[-6:]
        if not _same_sig(w[0], w[1]) and _same_sig(w[2], w[0]) and _same_sig(w[4], w[0]) and _same_sig(w[3], w[1]) and _same_sig(w[5], w[1]):
            return f"检测到 {w[0].get('tool')} 与 {w[1].get('tool')} 连续 3 个周期零进展往复空转"
    if last.get("is_error"):
        failing = 0
        for entry in reversed(history):
            if not (entry.get("is_error") and entry.get("tool") == last.get("tool")):
                break
            failing += 1
        if failing >= _DOOM_FAILING:
            return f"工具 {last.get('tool')} 连续 {failing} 次调用均以错误失败"
    return None


def _cause_types(error: BaseException) -> list[str]:
    names, seen, cur = [], {id(error)}, error.__cause__ or error.__context__
    while cur is not None and id(cur) not in seen and len(names) < 5:
        seen.add(id(cur))
        names.append(type(cur).__name__[:80])
        cur = cur.__cause__ or cur.__context__
    return names


def _map_model_span_error(exc: Exception, handle: SpanHandle) -> None:
    for exc_types, code in (
        ((ModelProviderTimeout, ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout), RunTimeoutReason.PROVIDER.value),
        (ModelExecutionTimeout, RunTimeoutReason.MODEL.value),
        (TokenBudgetExceeded, "token_budget_exceeded"),
        (TokenUsageUnavailableError, "token_usage_unavailable"),
        (ModelOutputLimitExceeded, "output_limit"),
    ):
        if isinstance(exc, exc_types):
            handle.failure_code = code
            return
    reason, _ = classify_model_failure(exc)
    handle.failure_code = reason.value if hasattr(reason, "value") else str(reason or RunRuntimeFailureReason.TOOL.value)


def _coalesce_request_metadata(messages: Sequence[ModelMessage]) -> list[ModelMessage]:
    merged: list[ModelMessage] = []
    for msg in messages:
        if isinstance(msg, ModelRequest) and merged and isinstance(merged[-1], ModelRequest):
            prev = merged[-1]
            combined = {**(prev.metadata if isinstance(prev.metadata, dict) else {}), **(msg.metadata if isinstance(msg.metadata, dict) else {})}
            merged[-1] = replace(prev, parts=[*prev.parts, *msg.parts], metadata=combined or None)
        else:
            merged.append(msg)
    return merged


def _build_approval_actions(calls: Sequence[ToolCallPart], *, secret_key: str) -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []
    for call in calls:
        args = call.args_as_dict()
        payload = json.dumps(args, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
        action: dict[str, Any] = {
            "name": call.tool_name,
            "arguments_hash": hmac.new(secret_key.encode(), payload, hashlib.sha256).hexdigest(),
            "call_id": call.tool_call_id,
        }
        if preview := approval_preview(args, tool_name=call.tool_name):
            action["preview"] = preview
        actions.append(action)
    if not actions:
        raise ValueError("审批中断没有待审核动作")
    return actions


@dataclass(slots=True)
class HarnessDeps:
    run_config: RuntimeRunConfig
    sessions: async_sessionmaker[AsyncSession]
    lease_token: str
    resolved_toolset: ResolvedToolset
    session_allowed_names: frozenset[str]
    state: HarnessState
    settings: AppSettings
    tool_timeout_seconds: int
    model_timeout_seconds: int | None = None
    max_total_tokens: int | None = None
    provider_id: int | None = None
    trace_scope: RunTraceScope | None = None
    summarizer: Callable[[list[ModelMessage]], Awaitable[str]] | None = None
    completion_guard: Callable[[], Awaitable[str | None]] | None = None
    on_tool_span: Callable[[str], None] | None = None
    allowed_names: frozenset[str] = field(init=False)
    managed_tool_names: frozenset[str] = field(init=False)
    static_system_prompt: str = field(init=False)
    tool_call_semaphore: asyncio.Semaphore = field(init=False)
    control_state_context: ControlStateContext = field(init=False)
    approved_call_ids: set[str] = field(default_factory=set)
    current_model_step: int = 0
    current_model_span: SpanHandle | None = None
    current_context_tokens: int = 0
    current_step_retry_until: float = 0.0
    current_step_deadline: float | None = None
    pending_steering_messages: list[ModelRequest] = field(default_factory=list)
    pending_steer_ids: list[str] = field(default_factory=list)
    pending_compaction: tuple[int, str] | None = None
    pending_doom_loop_warning: ModelRequest | None = None
    last_denied_tools: set[str] = field(default_factory=set)
    _approval_batch: tuple[int, frozenset[str], frozenset[str]] | None = None
    _approval_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def __post_init__(self) -> None:
        cfg, tb = self.run_config, self.resolved_toolset
        self.allowed_names = frozenset(t.name for t in tb.tools)
        self.managed_tool_names = frozenset(n for n, s in tb.tool_specs.items() if s.tool_id is not None)
        self.tool_call_semaphore = asyncio.Semaphore(self.settings.run.tool_call_concurrency)
        self.static_system_prompt = build_system_prompt(
            agent_instructions=cfg.system_prompt,
            tool_names=cfg.tool_names,
            tool_prompt_groups=cfg.tool_prompt_groups,
            tool_prompt_fragments=cfg.tool_prompt_fragments,
            model_id=cfg.model_id,
            model_name=cfg.model_name,
            model_external_id=cfg.model_external_id,
        )
        self.control_state_context = ControlStateContext(
            run_id=cfg.run_id, allowed_names=self.allowed_names, tool_aliases=dict(tb.aliases), tool_specs=dict(tb.tool_specs)
        )

    def is_control_tool(self, name: str) -> bool:
        return name == ToolSearch.function_tool_name or bool((s := self.resolved_toolset.tool_specs.get(name)) is not None and s.control_plane)

    def active_skill_allowed(self) -> set[str] | None:
        raw = self.state.active_skill_state
        if isinstance(raw, dict) and raw.get("run_id") == self.run_config.run_id and isinstance(raw.get("allowed_tools"), list):
            return {n for n in raw["allowed_tools"] if isinstance(n, str)}
        return None


class ContextAndSteeringCapability(AbstractCapability[HarnessDeps]):
    """工具可见性过滤、/steer 注入、上下文压缩预算、首包前重试与模型记账能力。"""

    async def prepare_tools(self, ctx: AgentRunContext[HarnessDeps], tool_defs: list[ToolDefinition]) -> list[ToolDefinition]:
        deps, specs = ctx.deps, ctx.deps.resolved_toolset.tool_specs
        checks = [(n, s.is_available) for n, s in specs.items() if n in deps.allowed_names and s.is_available is not None]
        async with deps.sessions() as db:
            denied = await denied_tool_names(db, deps.run_config.run_id, deps.allowed_names)
            if checks and (current_run := await db.get(AgentRun, deps.run_config.run_id)) is not None:
                for name, check_available in checks:
                    if not await check_available(db, current_run):
                        denied.add(name)
        deps.last_denied_tools = denied
        skill_allowed = deps.active_skill_allowed()
        return [
            td
            for td in tool_defs
            if td.name not in denied and (skill_allowed is None or td.name not in deps.managed_tool_names or td.name in skill_allowed)
        ]

    async def before_model_request(self, ctx: AgentRunContext[HarnessDeps], request_context: ModelRequestContext) -> ModelRequestContext:
        deps, cfg, tb = ctx.deps, ctx.deps.run_config, ctx.deps.resolved_toolset
        pending_steers: list[dict[str, Any]] = []
        if cfg.lease_token:
            async with deps.sessions() as db:
                pending_steers = await peek_run_steering(db, cfg.run_id, cfg.lease_token)
        existing_ids = {
            str(m.metadata["msg_id"])
            for m in (*deps.state.messages, *request_context.messages)
            if isinstance(m, ModelRequest) and isinstance(m.metadata, dict) and isinstance(m.metadata.get("msg_id"), str)
        }
        deps.pending_steer_ids = [item["id"] for item in pending_steers]
        deps.pending_steering_messages = [
            ModelRequest(
                parts=[UserPromptPart(content=f"[用户中途补充引导]\n{item['content']}")],
                metadata={"is_steering": True, "msg_id": f"steer:{item['id']}"},
            )
            for item in pending_steers
            if f"steer:{item['id']}" not in existing_ids
        ]
        effective = [
            *request_context.messages,
            *([deps.pending_doom_loop_warning] if deps.pending_doom_loop_warning is not None else []),
            *deps.pending_steering_messages,
        ]
        unloaded = tuple(
            n for n in sorted(tb.deferred_tool_names) if n not in ctx.discovered_tool_names and n not in deps.last_denied_tools and n in deps.allowed_names
        )
        prepared, compacted_prefix, updated_summary = await prepare_step_context(
            {**deps.state.to_state_json(), "messages": effective},
            system_prompt_text=deps.static_system_prompt,
            context_window=cfg.context_window,
            max_output_tokens=cfg.max_output_tokens,
            request_input_budget=cfg.request_input_budget(),
            compaction_input_budget=cfg.compaction_input_budget(),
            compaction_trigger_tokens=cfg.compaction_summarization_limits()[0],
            visible_tools=request_context.model_request_parameters.function_tools,
            unloaded_deferred_tools=unloaded,
            summarizer=deps.summarizer,
            trace_scope=deps.trace_scope,
            step_index=deps.current_model_step,
        )
        deps.current_context_tokens = prepared.estimated_input_tokens
        deps.pending_compaction = (compacted_prefix, updated_summary) if updated_summary is not None else None
        if deps.current_model_span is not None:
            deps.current_model_span.attributes = {"context_tokens": prepared.estimated_input_tokens}
        deps.current_step_retry_until = asyncio.get_running_loop().time() + MODEL_RETRY_WINDOW_SECONDS
        wire: list[ModelMessage] = ([prepared.system_message] if prepared.system_message is not None else []) + list(prepared.messages)
        return replace(request_context, messages=_coalesce_request_metadata(wire))

    async def prepare_model_request(self, ctx: AgentRunContext[HarnessDeps], request_context: ModelRequestContext) -> ModelRequestContext:
        deps = ctx.deps
        if request_context.attempt > 1 and asyncio.get_running_loop().time() >= deps.current_step_retry_until:
            raise ModelRetryWindowExpired("模型重试窗口已过期")
        async with deps.sessions.begin() as db:
            await reserve_model_call(db, deps.run_config.run_id, deps.lease_token)
        return request_context

    async def on_model_request_error(
        self, ctx: AgentRunContext[HarnessDeps], *, request_context: ModelRequestContext, error: Exception
    ) -> ModelResponse:
        deps = ctx.deps
        if (fault := model_retry_hint(error)) is None:
            raise error
        hint, run_cfg = fault[0], deps.settings.run
        ceiling = min(30.0, run_cfg.model_retry_delay_seconds * (2 ** max(0, request_context.attempt - 1)))
        delay, loop = max(hint, random.uniform(ceiling / 2, ceiling)), asyncio.get_running_loop()
        allowed = (
            request_context.attempt <= run_cfg.model_retry_max_attempts
            and loop.time() + delay < deps.current_step_retry_until
            and (deps.current_step_deadline is None or hint == 0 or loop.time() + delay < deps.current_step_deadline)
        )
        if not allowed:
            raise error
        logger.warning(
            "模型响应前发生短暂故障 run_id={} retry={} delay_seconds={:.3f} error_type={}",
            deps.run_config.run_id,
            request_context.attempt,
            delay,
            type(error).__name__,
        )
        await asyncio.sleep(delay)
        if loop.time() >= deps.current_step_retry_until:
            raise error
        raise RetryModelRequest()

    async def after_model_request(
        self, ctx: AgentRunContext[HarnessDeps], *, request_context: ModelRequestContext, response: ModelResponse
    ) -> ModelResponse:
        deps = ctx.deps
        aliases = {k: v for k, v in deps.resolved_toolset.aliases.items() if v in deps.allowed_names and k not in deps.allowed_names}
        if response.tool_calls and aliases:
            response = replace(
                response,
                parts=[replace(p, tool_name=aliases.get(p.tool_name, p.tool_name)) if isinstance(p, ToolCallPart) else p for p in response.parts],
            )
        if (span := deps.current_model_span) is not None:
            d, details = reported_detailed_usage(response), response.provider_details or {}
            finish = details.get("finish_reason") or details.get("stop_reason") or details.get("stopReason") or response.finish_reason
            span.ttft_ms = d["ttft_ms"]
            span.model_id = d["served_model_id"] if d["served_model_id"] is not None else deps.run_config.model_id
            span.provider_id = d["served_provider_id"] if d["served_provider_id"] is not None else deps.provider_id
            span.model_name = d["model_name"] or deps.run_config.model_name
            span.input_tokens, span.output_tokens = d["input_tokens"], d["output_tokens"]
            span.cached_input_tokens, span.reasoning_tokens, span.total_tokens = d["cached_input_tokens"], d["reasoning_tokens"], d["total_tokens"]
            span.attributes = {
                "finish_reason": str(finish) if finish is not None else None,
                "context_tokens": deps.current_context_tokens,
                "tool_call_count": len(response.tool_calls),
            }
        await account_model_response(response, deps.sessions, deps.run_config.run_id, deps.lease_token, deps.max_total_tokens)
        check_model_output(response)
        return response


async def _evaluate_action_batch_approval(
    deps: HarnessDeps, response: ModelResponse | None, action_calls: Sequence[ToolCallPart]
) -> tuple[frozenset[str], frozenset[str]]:
    batch_key = id(response) if response is not None else 0
    async with deps._approval_lock:
        if deps._approval_batch is not None and deps._approval_batch[0] == batch_key:
            return deps._approval_batch[1], deps._approval_batch[2]
        async with deps.sessions() as db:
            current_run = await db.get(AgentRun, deps.run_config.run_id)
            denied_names = await denied_tool_names(db, deps.run_config.run_id, deps.allowed_names)
            deps.session_allowed_names = frozenset(
                await allowed_session_tools(db, current_run, run_settings=deps.settings.run) if current_run is not None else {}
            )
        auto_approve = is_automation_auto_approved(current_run, run_settings=deps.settings.run)
        deny_unapproved = (
            current_run is not None
            and current_run.automation_id is not None
            and current_run.automation_approval_policy == AutomationApprovalPolicy.DENY_UNAPPROVED.value
        )
        interrupt_on = deps.resolved_toolset.interrupt_on
        approval_ids: set[str] = set()
        for tc in action_calls:
            if (
                interrupt_on.get(tc.tool_name)
                and tc.tool_call_id not in deps.approved_call_ids
                and tc.tool_name not in deps.session_allowed_names
                and tc.tool_name not in denied_names
            ):
                (deps.approved_call_ids if auto_approve else approval_ids).add(tc.tool_call_id)
        frozen = frozenset(approval_ids)
        result = (frozenset(), frozen) if approval_ids and deny_unapproved else (frozen, frozenset())
        deps._approval_batch = (batch_key, result[0], result[1])
        return result


class ToolGovernanceCapability(AbstractCapability[HarnessDeps]):
    """工具审批门控、受控执行治理、控制面状态抽取与完成守卫能力。"""

    async def wrap_tool_execute(
        self, ctx: AgentRunContext[HarnessDeps], *, call: ToolCallPart, tool_def: ToolDefinition, args: dict[str, Any], handler: WrapToolExecuteHandler
    ) -> Any:
        deps = ctx.deps
        spec, is_control = deps.resolved_toolset.tool_specs.get(call.tool_name), deps.is_control_tool(call.tool_name)
        last_resp = next((m for m in reversed(ctx.messages) if isinstance(m, ModelResponse)), None)
        all_calls = last_resp.tool_calls if last_resp is not None else [call]
        action_calls = [tc for tc in all_calls if not deps.is_control_tool(tc.tool_name)]
        if ctx.tool_call_approved:
            deps.approved_call_ids.add(call.tool_call_id)
        if not is_control:
            approval_ids, policy_denied = await _evaluate_action_batch_approval(deps, last_resp, action_calls)
            if not ctx.tool_call_approved:
                if call.tool_call_id in policy_denied:
                    return ToolDenied(_DENY_UNAPPROVED_MESSAGE)
                if approval_ids:
                    raise ApprovalRequired(metadata={"needs_user_approval": call.tool_call_id in approval_ids})

        result = await run_governed_tool_call(
            sessions=deps.sessions, run_id=deps.run_config.run_id, owner_id=deps.run_config.owner_id,
            lease_token=deps.lease_token, settings=deps.settings, call=call, args=args, handler=handler, spec=spec,
            active_skill_allowed=deps.active_skill_allowed(), managed_tool_names=deps.managed_tool_names,
            session_allowed_names=deps.session_allowed_names, approved_call_ids=deps.approved_call_ids,
            tool_call_semaphore=deps.tool_call_semaphore, tool_timeout_seconds=deps.tool_timeout_seconds,
            batch_size=len(all_calls), action_batch_size=0 if is_control else len(action_calls), control_plane=is_control,
            task_id=None if is_control else active_task_id(deps.state.task_list), trace_scope=deps.trace_scope,
            step_index=deps.current_model_step, on_tool_span=deps.on_tool_span,
        )
        if is_control and spec is not None and spec.extract_control_state is not None and not isinstance(result, ToolDenied):
            part = (
                result
                if isinstance(result, (ToolReturn, ToolReturnPart))
                else ToolReturnPart(tool_name=call.tool_name, content=result, tool_call_id=call.tool_call_id)
            )
            if extracted := spec.extract_control_state(deps.control_state_context, part, deps.state.as_mapping()):
                deps.state.apply_control_updates(extracted)
        return result

    async def wrap_output_process(
        self, ctx: AgentRunContext[HarnessDeps], *, output_context: OutputContext, output: Any, handler: WrapOutputProcessHandler
    ) -> Any:
        deps = ctx.deps
        if isinstance(output, str) and output.strip() and deps.completion_guard is not None and deps.state.completion_guard_retries < 1:
            deps.state.completion_guard_retries += 1
            async with trace_span(
                deps.trace_scope, kind=SpanKind.GUARD.value, name="guard.completion", attributes={"retries": deps.state.completion_guard_retries}
            ) as span:
                correction = await deps.completion_guard()
                triggered = bool(correction and correction.strip())
                span.attributes = {"retries": deps.state.completion_guard_retries, "triggered": triggered}
            if triggered:
                assert correction is not None
                raise ModelRetry(correction.strip())
        return await handler(output)


async def _stream_model_node(
    node: Any, graph_ctx: Any, *, buffer: RunEventBuffer, deps: HarnessDeps, step_index: int, publish_text: bool, publish_reasoning: bool
) -> None:
    segment_id, started, committed = f"step:{step_index}:{uuid4().hex[:8]}", False, False

    async def emit_chunk(*, reasoning: str | None = None, text: str | None = None) -> None:
        nonlocal started
        if not reasoning and not text:
            return
        if not started:
            async with deps.sessions.begin() as db:
                event = await append_model_boundary(db, deps.run_config.run_id, deps.lease_token, segment_id, ts_ms=now_ms())
            await notify_run_event(deps.run_config.run_id, event.sequence, redis_enabled=deps.settings.run.redis_enabled)
            buffer.start_segment(segment_id, anchor_seq=event.sequence)
            started = True
        if reasoning:
            await buffer.add_reasoning(reasoning)
        if text:
            await buffer.add_text(text)

    try:
        async with node.stream(graph_ctx) as request_stream:
            iterator, next_task = aiter(request_stream), None
            try:
                while True:
                    next_task = next_task or asyncio.ensure_future(anext(iterator))
                    done, _ = await asyncio.wait({next_task}, timeout=buffer.time_until_flush())
                    if not done:
                        await buffer.flush_live()
                        continue
                    try:
                        ev, next_task = next_task.result(), None
                    except StopAsyncIteration:
                        next_task = None
                        break
                    if isinstance(ev, PartStartEvent):
                        if isinstance(ev.part, ThinkingPart) and publish_reasoning:
                            await emit_chunk(reasoning=public_reasoning_text(ev.part))
                        elif isinstance(ev.part, TextPart) and publish_text:
                            await emit_chunk(text=ev.part.content)
                    elif isinstance(ev, PartDeltaEvent):
                        if isinstance(ev.delta, ThinkingPartDelta) and publish_reasoning:
                            await emit_chunk(reasoning=public_reasoning_text(ev.delta))
                        elif isinstance(ev.delta, TextPartDelta) and publish_text:
                            await emit_chunk(text=ev.delta.content_delta)
            finally:
                if next_task is not None:
                    if not next_task.done():
                        next_task.cancel()
                        with suppress(asyncio.CancelledError, StopAsyncIteration):
                            await next_task
                    elif not next_task.cancelled():
                        with suppress(StopAsyncIteration):
                            next_task.exception()
            if started:
                await buffer.commit_segment(finish_segment_id=segment_id, ts_ms=now_ms())
                committed = True
    finally:
        if started and not committed:
            commit_task = asyncio.create_task(buffer.commit_segment(allow_cancel_requested=True))
            commit_task.add_done_callback(lambda t: None if t.cancelled() else t.exception())
            with suppress(RunConflictError):
                await asyncio.shield(commit_task)


async def _build_deferred_tool_results(interrupt: RunInterrupt, pending_json: Mapping[str, Any], deps: HarnessDeps) -> DeferredToolResults:
    kind = InterruptKind(str(pending_json.get("kind") or ""))
    if kind == InterruptKind.TOOL_APPROVAL:
        saved_actions = list((interrupt.payload or {}).get("actions") or [])
        raw_decisions = list((interrupt.resolution or {}).get("decisions") or (["approve"] * len(saved_actions)))
        approvals: dict[str, ToolApproved | ToolDenied] = {}
        for action, decision in zip(saved_actions, raw_decisions, strict=False):
            call_id = action.get("call_id") if isinstance(action, Mapping) else None
            if not isinstance(call_id, str) or not call_id:
                continue
            if str(decision) == "approve":
                deps.approved_call_ids.add(call_id)
                approvals[call_id] = ToolApproved()
            else:
                approvals[call_id] = ToolDenied(_REJECTED_TOOL_MESSAGE)
        for held_id in pending_json.get("held_call_ids") or ():
            if isinstance(held_id, str) and held_id and held_id not in approvals:
                approvals[held_id] = ToolApproved()
        return DeferredToolResults(approvals=approvals)
    if kind in (InterruptKind.USER_QUESTION, InterruptKind.DELEGATION):
        dc = pending_json.get("deferred_call")
        if not isinstance(dc, Mapping) or not dc.get("tool_call_id"):
            raise ValueError("延迟恢复中断缺少工具调用标识")
        call_id, tool_name = str(dc["tool_call_id"]), str(dc.get("tool_name") or "")
        result_text = format_deferred_resume_result(kind, interrupt.payload or {}, interrupt.resolution or {})
        await record_deferred_tool_completed(
            sessions=deps.sessions, run_id=deps.run_config.run_id, lease_token=deps.lease_token,
            call_id=call_id, tool_name=tool_name, content=result_text,
            spec=deps.resolved_toolset.tool_specs.get(tool_name),
            task_id=active_task_id(deps.state.task_list), settings=deps.settings,
        )
        return DeferredToolResults(calls={call_id: result_text})
    raise ValueError(f"不支持的中断恢复类型：{kind}")


def _build_paused_interrupt(requests: DeferredToolRequests, *, secret_key: str) -> dict[str, Any]:
    if requests.approvals:
        approval_calls = [tc for tc in requests.approvals if (requests.metadata.get(tc.tool_call_id) or {}).get("needs_user_approval")]
        held_ids = [tc.tool_call_id for tc in requests.approvals if not (requests.metadata.get(tc.tool_call_id) or {}).get("needs_user_approval")]
        return {
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "raw_payload": {"actions": _build_approval_actions(approval_calls or requests.approvals, secret_key=secret_key)},
            "held_call_ids": held_ids,
        }
    if requests.calls:
        tc = requests.calls[0]
        meta = requests.metadata.get(tc.tool_call_id) or {}
        kind = InterruptKind(str(meta.get("interrupt_kind") or ""))
        raw_payload = {k: v for k, v in (meta.get("payload") or {}).items() if k != "kind"}
        if kind == InterruptKind.USER_QUESTION:
            raw_payload = AskUserQuestionIn.model_validate(raw_payload).model_dump(mode="json")
        return {"kind": kind.value, "raw_payload": raw_payload, "deferred_call": {"tool_call_id": tc.tool_call_id, "tool_name": tc.tool_name}}
    raise ValueError("延迟工具请求不包含待审批或待外部响应的调用")


async def _check_doom_loop(deps: HarnessDeps, call_by_id: Mapping[str, ToolCallPart], action_returns: Sequence[ToolReturnPart]) -> ModelRequest | None:
    state = deps.state
    batch_sigs = [
        _tool_sig(call_by_id[p.tool_call_id], is_error=is_tool_return_error(p), output_text=p.content)
        for p in action_returns
        if p.tool_call_id in call_by_id
    ]
    state.recent_tool_signatures = [*state.recent_tool_signatures, *batch_sigs][-_DOOM_LIMIT:]
    if (loop_reason := _detect_doom_loop_streak(state.recent_tool_signatures)) is None:
        return None
    terminated = state.stall_strikes >= 1
    async with trace_span(
        deps.trace_scope, kind=SpanKind.GUARD.value, name="guard.doom_loop",
        attributes={"reason": loop_reason, "strikes": state.stall_strikes + 1, "terminated": terminated},
    ) as guard_span:
        if terminated:
            guard_span.failure_code = "doom_loop_detected"
            raise DoomLoopDetectedError(f"检测到死循环停滞，已终止执行：{loop_reason}")
    state.stall_strikes += 1
    msg_id = f"doom-loop-strike-{state.stall_strikes}-{deps.run_config.run_id}-{len(state.recent_tool_signatures)}"
    return ModelRequest(
        parts=[
            UserPromptPart(
                content=(
                    f"[系统防死循环提醒] {loop_reason}，当前方向未产生有效推进。"
                    "请立即停止重复相同调用，更换工具、排查路径/参数，或直接汇总已确认事实与受阻原因。"
                )
            )
        ],
        metadata={"msg_id": msg_id, "is_system_guard": True, "is_doom_loop_warning": True},
    )


async def run_harness_loop(
    *,
    deps: HarnessDeps,
    model: Model,
    parent_checkpoint_id: str | None,
    initial_step_index: int = 0,
    resume_interrupt: tuple[RunInterrupt, Mapping[str, Any]] | None = None,
    publish_text: bool = True,
    publish_reasoning: bool = True,
    is_forkable_run: bool = False,
    on_model_step: Callable[[], int] | None = None,
    pending_tool_span_ids: list[str] | None = None,
) -> LoopOutcome:
    """基于 pydantic_ai.Agent.iter() + AbstractCapability 的单库事务 Harness 主循环。"""
    cfg, state, tb = deps.run_config, deps.state, deps.resolved_toolset
    tool_span_sink = pending_tool_span_ids if pending_tool_span_ids is not None else []
    deps.on_tool_span = tool_span_sink.append
    capabilities: list[AbstractCapability[HarnessDeps]] = [ContextAndSteeringCapability(), ToolGovernanceCapability()]
    if tb.deferred_tool_names:
        capabilities.append(ToolSearch(strategy=make_cjk_tool_search(tb.tool_specs), max_results=10))
    agent = Agent(
        model, deps_type=HarnessDeps, output_type=[str, DeferredToolRequests, None], toolsets=[tb.toolset],
        capabilities=capabilities, retries=AgentRetries(tools=max(10, cfg.recursion_limit), output=1), end_strategy="graceful",
    )
    buffer = RunEventBuffer(
        deps.sessions, cfg.run_id, deps.lease_token,
        flush_interval_ms=deps.settings.run.stream_flush_interval_ms,
        flush_max_chars=deps.settings.run.stream_flush_max_chars,
        redis_enabled=deps.settings.run.redis_enabled,
    )
    last_cp_id, step_index, loop_iterations, snapshot_meta = parent_checkpoint_id, initial_step_index, 0, cfg.snapshot_metadata()
    max_iterations = max(1, int(cfg.recursion_limit))

    async def _commit_snapshot(node_name: str, *, ack_steer_ids: Sequence[str] = ()) -> str:
        nonlocal last_cp_id, step_index
        step_index += 1
        async with deps.sessions.begin() as db:
            if ack_steer_ids and cfg.lease_token:
                await ack_run_steering(db, cfg.run_id, cfg.lease_token, ack_steer_ids)
            snap = await save_step_snapshot(
                db, thread_id=cfg.thread_id, run_id=cfg.run_id, owner_id=cfg.owner_id,
                node_name=node_name, step_index=step_index, state=state,
                parent_checkpoint_id=last_cp_id, metadata=snapshot_meta,
            )
            last_cp_id = snap.id
        return last_cp_id

    async def _emit_span_cp(span_ids: Sequence[str], checkpoint_id: str, *, forkable: bool) -> None:
        if not span_ids:
            return
        ids = tuple(span_ids)
        await emit_spans_checkpointed(
            TraceSpanBatchCheckpoint(
                run_id=cfg.run_id, span_record_ids=ids, checkpoint_id=checkpoint_id,
                forkable_ids=frozenset(ids) if forkable else frozenset(),
                non_forkable_ids=frozenset() if forkable else frozenset(ids),
            )
        )

    deferred_results = await _build_deferred_tool_results(*resume_interrupt, deps=deps) if resume_interrupt is not None else None
    async with agent.iter(
        None, deps=deps, message_history=list(state.messages), deferred_tool_results=deferred_results, usage_limits=UsageLimits(request_limit=None)
    ) as agent_run:
        async for node in agent_run:
            if Agent.is_model_request_node(node):
                loop_iterations += 1
                if loop_iterations > max_iterations:
                    raise StepLimitExceededError("达到单次运行最大步数上限")
                deps.current_model_step = on_model_step() if on_model_step is not None else (step_index + 1)
                started, timeout_s = time.perf_counter(), deps.model_timeout_seconds
                async with trace_span(
                    deps.trace_scope, kind=SpanKind.MODEL.value, name=f"model.step.{deps.current_model_step}",
                    step_index=deps.current_model_step, model_id=cfg.model_id, provider_id=deps.provider_id,
                    model_name=cfg.model_name, attributes={"context_tokens": 0}, error_mapper=_map_model_span_error,
                ) as model_span:
                    deps.current_model_span = model_span
                    logger.info("模型调用开始 run_id={} timeout_seconds={}", cfg.run_id, timeout_s)
                    model_deadline = asyncio.timeout(timeout_s)
                    try:
                        async with model_deadline:
                            deps.current_step_deadline = model_deadline.when()
                            await _stream_model_node(
                                node, agent_run.ctx, buffer=buffer, deps=deps, step_index=deps.current_model_step,
                                publish_text=publish_text, publish_reasoning=publish_reasoning,
                            )
                        logger.info("模型调用完成 run_id={} timeout={} elapsed_ms={}", cfg.run_id, timeout_s, round((time.perf_counter() - started) * 1000))
                    except TimeoutError as exc:
                        elapsed = round((time.perf_counter() - started) * 1000)
                        if not model_deadline.expired() and not isinstance(exc, ModelRetryWindowExpired):
                            logger.warning("模型上游读取超时 run_id={} timeout={} elapsed_ms={} causes={}", cfg.run_id, timeout_s, elapsed, _cause_types(exc))
                            raise ModelProviderTimeout("模型上游读取超时") from exc
                        logger.warning("模型调用超时 run_id={} timeout={} elapsed_ms={}", cfg.run_id, timeout_s, elapsed)
                        raise ModelExecutionTimeout("单次模型调用超过时限") from exc
                    except Exception as exc:
                        elapsed = round((time.perf_counter() - started) * 1000)
                        logger.warning("模型调用失败 run_id={} elapsed_ms={} err={} causes={}", cfg.run_id, elapsed, type(exc).__name__, _cause_types(exc))
                        raise
                    finally:
                        deps.current_model_span, deps.current_step_deadline = None, None

                history = agent_run.ctx.state.message_history
                injected = [*([deps.pending_doom_loop_warning] if deps.pending_doom_loop_warning is not None else []), *deps.pending_steering_messages]
                deps.pending_doom_loop_warning, deps.pending_steering_messages = None, []
                if injected and history:
                    history[-1:-1] = injected
                if deps.pending_compaction is not None:
                    compacted_prefix, updated_summary = deps.pending_compaction
                    deps.pending_compaction = None
                    if compacted_prefix > 0:
                        del history[:compacted_prefix]
                    state.summary = updated_summary
                state.messages = list(history)
                seen_steer_ids, deps.pending_steer_ids = list(deps.pending_steer_ids), []
                cp_id = await _commit_snapshot("model", ack_steer_ids=seen_steer_ids)
                await _emit_span_cp((model_span.record_id,), cp_id, forkable=is_forkable_run)

            elif Agent.is_call_tools_node(node):
                async with node.stream(agent_run.ctx) as tool_stream:
                    async for _event in tool_stream:
                        pass
                next_node = node._next_node
                if not Agent.is_model_request_node(next_node):
                    continue
                if not node.model_response.tool_calls:
                    state.messages = [*agent_run.ctx.state.message_history, next_node.request]
                    await _commit_snapshot("guard")
                    continue
                loop_iterations += 1
                if loop_iterations > max_iterations:
                    raise StepLimitExceededError("达到单次运行最大步数上限")
                call_by_id = {tc.tool_call_id: tc for tc in node.model_response.tool_calls}
                action_returns = [p for p in next_node.request.parts if isinstance(p, ToolReturnPart) and not deps.is_control_tool(p.tool_name)]
                doom_warning: ModelRequest | None = None
                if action_returns:
                    state.steps_since_task_update += 1
                    doom_warning = await _check_doom_loop(deps, call_by_id, action_returns)
                    deps.pending_doom_loop_warning = doom_warning
                state.messages = [*agent_run.ctx.state.message_history, next_node.request, *([doom_warning] if doom_warning is not None else [])]
                cp_id = await _commit_snapshot("action" if action_returns else "control")
                if tool_span_sink:
                    recorded = list(tool_span_sink)
                    tool_span_sink.clear()
                    await _emit_span_cp(recorded, cp_id, forkable=is_forkable_run)

            elif Agent.is_end_node(node):
                state.messages = list(agent_run.all_messages())
                if isinstance(node.data.output, DeferredToolRequests):
                    return LoopOutcome(
                        checkpoint_id=last_cp_id, messages=list(state.messages), state=state, step_index=step_index + 1,
                        paused_interrupt=_build_paused_interrupt(node.data.output, secret_key=deps.settings.run.secret_key),
                    )
                return LoopOutcome(checkpoint_id=last_cp_id, messages=list(state.messages), state=state, step_index=step_index)

    return LoopOutcome(checkpoint_id=last_cp_id, messages=list(state.messages), state=state, step_index=step_index)
