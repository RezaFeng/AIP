# -*- coding: utf-8 -*-
"""Harness 纯 SDK 推理适配边界（AgentDriver / RecordedAgentDriver / WireBudgetEnforcingModel）。

将 pydantic_ai 图节点迭代、流式预览事件泵与工具返回排序完全收口于本模块，
保持严格零数据库、零 ORM、零 Redis、零沙箱/业务域耦合。
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import replace
import time
from typing import Any, cast

from loguru import logger
from pydantic_ai import (
    Agent,
    CallToolsNode,
    DeferredToolRequests,
    DeferredToolResults,
    ModelRequestNode,
    UsageLimits,
)
from pydantic_ai.messages import (
    EnqueuedMessagesEvent,
    ModelMessage,
    ModelRequest,
    ModelResponse,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestParameters, StreamedResponse
from pydantic_ai.models.wrapper import WrapperModel
from pydantic_ai.run import AgentRun as PydanticAIAgentRun
from pydantic_ai.settings import ModelSettings

from app.core.enums.run import InterruptKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.telemetry import run_trace_context
from app.services.harness.decisions import (
    DriverStepInput,
    PreviewToolExecutionBlockedError,
    SDKAdapterContractError,
    StagnationAlertPause,
    StepBudget,
    StepDecision,
    StepDecisionKind,
    cause_types,
    is_tracked_side_effect_tool,
)
from app.services.harness.state import ModelExecutionTimeout, ModelProviderTimeout
from app.core.enums.run import CursorPhase


def verify_pydantic_ai_driver_contract() -> None:
    """校验当前固定版本 pydantic_ai 的公开图节点驱动契约，缺失即返回可诊断错误。"""
    missing: list[str] = []
    for owner, attr in (
        (Agent, "iter"),
        (Agent, "is_model_request_node"),
        (Agent, "is_call_tools_node"),
        (Agent, "is_end_node"),
        (PydanticAIAgentRun, "next"),
        (PydanticAIAgentRun, "next_node"),
        (PydanticAIAgentRun, "enqueue"),
        (PydanticAIAgentRun, "dequeue"),
        (PydanticAIAgentRun, "set_enqueue_priority"),
        (ModelRequestNode, "stream"),
        (CallToolsNode, "stream"),
    ):
        if not hasattr(owner, attr):
            missing.append(f"{owner.__name__}.{attr}")
    if missing:
        raise SDKAdapterContractError(f"pydantic_ai SDK 驱动契约缺失必要公开成员: {', '.join(missing)}")


async def resolve_sdk_next_node(agent_run: Any, node: Any) -> Any:
    """SDK 节点推进唯一适配入口：使用公开 AgentRun.next(node)，缺失即返回可诊断错误，禁止从拼接文本猜测下一步。"""
    next_fn = getattr(agent_run, "next", None)
    if callable(next_fn):
        return await next_fn(node)
    raise SDKAdapterContractError(
        f"pydantic_ai SDK 适配器缺少公开推进接口 AgentRun.next (agent_run={type(agent_run).__name__}, node={type(node).__name__})"
    )


def order_tool_return_parts(request: ModelRequest, planned_calls: Sequence[ToolCallPart]) -> ModelRequest:
    """确保混合工具批次的 ToolReturnPart 严格保持原模型计划次序，保留非 ToolReturnPart 相对顺序。"""
    if len(planned_calls) <= 1:
        return request
    order_index = {tc.tool_call_id: idx for idx, tc in enumerate(planned_calls)}
    tool_return_slots: list[tuple[int, ToolReturnPart]] = []
    other_parts: list[Any] = []
    for part in request.parts:
        if isinstance(part, ToolReturnPart) and part.tool_call_id in order_index:
            tool_return_slots.append((order_index[part.tool_call_id], part))
        else:
            other_parts.append(part)
    if len(tool_return_slots) <= 1:
        return request
    sorted_returns = [part for _, part in sorted(tool_return_slots, key=lambda item: item[0])]
    if [p for p in request.parts if isinstance(p, ToolReturnPart) and p.tool_call_id in order_index] == sorted_returns:
        return request
    return replace(request, parts=[*sorted_returns, *other_parts])


def coalesce_request_metadata(messages: Sequence[ModelMessage]) -> list[ModelMessage]:
    merged: list[ModelMessage] = []
    for msg in messages:
        if isinstance(msg, ModelRequest) and merged and isinstance(merged[-1], ModelRequest):
            prev = merged[-1]
            combined = {**(prev.metadata if isinstance(prev.metadata, dict) else {}), **(msg.metadata if isinstance(msg.metadata, dict) else {})}
            merged[-1] = replace(prev, parts=[*prev.parts, *msg.parts], metadata=combined or None)
        else:
            merged.append(msg)
    return merged


def extract_response_total_tokens(usage_obj: Any) -> int:
    if usage_obj is None:
        return 0
    total = int(getattr(usage_obj, "total_tokens", 0) or 0)
    if total > 0:
        return total
    return int(getattr(usage_obj, "input_tokens", 0) or 0) + int(getattr(usage_obj, "output_tokens", 0) or 0)


async def _run_cancellation_safe(coro: Coroutine[Any, Any, Any]) -> None:
    """在 CancelledError/超时清理路径上使用独立受保护任务提交预算留痕，防止二次取消导致预留泄漏。"""
    task = asyncio.create_task(coro)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        with suppress(Exception):
            await task


class WireBudgetEnforcingModel(WrapperModel):
    """在所有内置能力（含压缩）执行完毕后的真实发包边界，执行 L0-L5 装配、预算预留、max_tokens 封顶与三态计费。"""

    def __init__(
        self,
        wrapped: Model,
        *,
        assemble_wire: Callable[[list[ModelMessage]], Awaitable[list[ModelMessage]]],
        estimate_input_tokens: Callable[[list[ModelMessage], ModelRequestParameters], int] | None = None,
        on_before_request: Callable[[int, int | None], Awaitable[tuple[str | None, int | None]]] | None = None,
        on_after_request: Callable[[str, int], Awaitable[None]] | None = None,
        on_request_failed: Callable[[str], Awaitable[None]] | None = None,
        on_stream_interrupted_unknown: Callable[[str, int, int], Awaitable[None]] | None = None,
        estimate_partial_output_tokens: Callable[[StreamedResponse | None], int] | None = None,
    ) -> None:
        super().__init__(wrapped)
        self._assemble_wire = assemble_wire
        self._estimate_input_tokens = estimate_input_tokens
        self._on_before_request = on_before_request
        self._on_after_request = on_after_request
        self._on_request_failed = on_request_failed
        self._on_stream_interrupted_unknown = on_stream_interrupted_unknown
        self._estimate_partial_output_tokens = estimate_partial_output_tokens

    @staticmethod
    def _extract_stream_usage_tokens(stream_ref: StreamedResponse | None) -> int:
        if stream_ref is None:
            return 0
        usage_obj: Any = None
        get_fn = getattr(stream_ref, "get", None)
        if callable(get_fn):
            with suppress(Exception):
                final_resp = get_fn()
                usage_obj = getattr(final_resp, "usage", None)
        if usage_obj is None:
            usage_fn = getattr(stream_ref, "usage", None)
            with suppress(Exception):
                usage_obj = usage_fn() if callable(usage_fn) else usage_fn
        return extract_response_total_tokens(usage_obj)

    async def _enforce(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> tuple[list[ModelMessage], ModelSettings | None, str | None, int]:
        wire_messages = await self._assemble_wire(messages)
        estimated_input = (
            max(0, int(self._estimate_input_tokens(wire_messages, model_request_parameters)))
            if self._estimate_input_tokens is not None
            else 0
        )
        raw_req_max = model_settings.get("max_tokens") if isinstance(model_settings, Mapping) else None
        requested_max_output = (
            int(raw_req_max) if isinstance(raw_req_max, int) and not isinstance(raw_req_max, bool) and raw_req_max > 0 else None
        )
        op_id: str | None = None
        clamped_max_output: int | None = None
        if self._on_before_request is not None:
            op_id, clamped_max_output = await self._on_before_request(estimated_input, requested_max_output)
        effective_settings: ModelSettings | None = model_settings
        if clamped_max_output is not None and clamped_max_output > 0:
            merged: dict[str, Any] = dict(model_settings) if isinstance(model_settings, Mapping) else {}
            merged["max_tokens"] = (
                min(requested_max_output, clamped_max_output) if requested_max_output is not None else clamped_max_output
            )
            effective_settings = cast(ModelSettings, merged)
        return wire_messages, effective_settings, op_id, estimated_input

    async def _invoke_stream_unknown(self, op_id: str, estimated_input: int, conservative_tokens: int) -> None:
        if self._on_stream_interrupted_unknown is not None:
            await self._on_stream_interrupted_unknown(op_id, estimated_input, conservative_tokens)

    async def _invoke_request_failed(self, op_id: str) -> None:
        if self._on_request_failed is not None:
            await self._on_request_failed(op_id)

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        wire_messages, effective_settings, op_id, estimated_input = await self._enforce(
            messages, model_settings, model_request_parameters
        )
        try:
            response = await self.wrapped.request(wire_messages, effective_settings, model_request_parameters)
        except (TimeoutError, asyncio.CancelledError):
            if op_id is not None:
                if self._on_stream_interrupted_unknown is not None:
                    await _run_cancellation_safe(self._invoke_stream_unknown(op_id, estimated_input, estimated_input))
                elif self._on_request_failed is not None:
                    await _run_cancellation_safe(self._invoke_request_failed(op_id))
            raise
        except BaseException:
            if op_id is not None and self._on_request_failed is not None:
                await _run_cancellation_safe(self._invoke_request_failed(op_id))
            raise
        if op_id is not None and self._on_after_request is not None:
            await self._on_after_request(op_id, extract_response_total_tokens(getattr(response, "usage", None)))
        return response

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: Any = None,
    ) -> AsyncGenerator[StreamedResponse, None]:
        wire_messages, effective_settings, op_id, estimated_input = await self._enforce(
            messages, model_settings, model_request_parameters
        )
        stream_ref: StreamedResponse | None = None
        stream_opened = False
        failed = False
        try:
            async with self.wrapped.request_stream(
                wire_messages, effective_settings, model_request_parameters, run_context
            ) as stream:
                stream_ref = stream
                stream_opened = True
                yield stream
        except BaseException:
            failed = True
            if op_id is not None:
                if stream_opened and self._on_stream_interrupted_unknown is not None:
                    reported_tokens = self._extract_stream_usage_tokens(stream_ref)
                    partial_out = (
                        self._estimate_partial_output_tokens(stream_ref)
                        if self._estimate_partial_output_tokens is not None
                        else 0
                    )
                    conservative_tokens = max(reported_tokens, estimated_input + partial_out)
                    await _run_cancellation_safe(
                        self._invoke_stream_unknown(op_id, estimated_input, conservative_tokens)
                    )
                elif self._on_request_failed is not None:
                    await _run_cancellation_safe(self._invoke_request_failed(op_id))
            raise
        finally:
            if not failed and op_id is not None and self._on_after_request is not None:
                await self._on_after_request(op_id, self._extract_stream_usage_tokens(stream_ref))


class AgentDriver:
    """将 pydantic_ai 图节点迭代收口于单一纯适配器内，对外仅产出强类型 StepDecision。"""

    def __init__(
        self,
        *,
        agent: Agent[Any, Any],
        deps: Any,
        bridge: Any,
        step_input: DriverStepInput,
        deferred_results: DeferredToolResults | None,
        run_timeout_seconds: float | None,
        trace_metadata: dict[str, Any],
        on_model_step: Callable[[], int] | None,
        drain_event: asyncio.Event | None,
        can_yield_for_drain: Callable[[], bool] | None,
        has_committed_checkpoint: Callable[[], bool],
        current_step_index: Callable[[], int],
        canonicalize_args: Callable[[Mapping[str, Any]], tuple[dict[str, Any], str, Any]],
        build_paused_interrupt: Callable[[DeferredToolRequests], dict[str, Any]],
        make_planned_action: Callable[..., Any],
        on_tool_executing: Callable[[], Awaitable[None]] | None = None,
        poll_steering: Callable[[], Awaitable[list[dict[str, Any]]]] | None = None,
        make_fenced_error: Callable[[str], Exception] | None = None,
        retry_window_expired_types: tuple[type[BaseException], ...] = (),
        classify_failure: Callable[[BaseException], tuple[str, int | None]] | None = None,
        workspace: Any = None,
    ) -> None:
        verify_pydantic_ai_driver_contract()
        self._agent = agent
        self._deps = deps
        self._bridge = bridge
        self._step_input = step_input
        self._deferred_results = deferred_results
        self._run_timeout_seconds = run_timeout_seconds
        self._trace_metadata = trace_metadata
        self._on_model_step = on_model_step
        self._drain_event = drain_event
        self._can_yield_for_drain = can_yield_for_drain
        self._has_committed_checkpoint = has_committed_checkpoint
        self._current_step_index = current_step_index
        self._canonicalize_args = canonicalize_args
        self._build_paused_interrupt = build_paused_interrupt
        self._make_planned_action = make_planned_action
        self._on_tool_executing = on_tool_executing
        self._poll_steering = poll_steering
        self._make_fenced_error = make_fenced_error or RuntimeError
        self._retry_window_expired_types = retry_window_expired_types
        self._classify_failure = classify_failure
        self._workspace = workspace
        self._stack = AsyncExitStack()
        self._agent_run: Any = None
        self._node: Any = None
        self._done = False
        self._run_deadline_mono: float | None = (
            (time.monotonic() + float(run_timeout_seconds))
            if run_timeout_seconds is not None and float(run_timeout_seconds) > 0
            else None
        )
        # {steer_id: (pai_enqueue_id, content, priority)}
        self._enqueued_steers: dict[str, tuple[str, str, str]] = {}
        self._pai_to_steer_id: dict[str, str] = {}
        self._steer_items_by_id: dict[str, dict[str, Any]] = {}
        self._delivered_steer_set: set[str] = set()
        self._pending_ack_steer_ids: list[str] = []
        self.active_usage: Any = None

    async def __aenter__(self) -> "AgentDriver":
        cfg = self._deps.run_config
        self._stack.enter_context(run_trace_context(cfg.trace_id, cfg.parent_run_id))
        iter_kwargs: dict[str, Any] = {
            "deps": self._deps,
            "message_history": list(self._step_input.messages),
            "deferred_tool_results": self._deferred_results,
            "usage_limits": UsageLimits(request_limit=self._step_input.budget.remaining_requests),
            "timeout": self._run_timeout_seconds,
            "metadata": self._trace_metadata,
        }
        if self._workspace is not None:
            iter_kwargs["workspace"] = self._workspace
        self._agent_run = await self._stack.enter_async_context(
            self._agent.iter(None, **iter_kwargs)
        )
        self._node = self._agent_run.next_node
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._done = True
        await self._stack.aclose()

    def _remaining_timeout_seconds(self) -> float | None:
        if self._run_deadline_mono is None:
            return None
        return max(0.001, self._run_deadline_mono - time.monotonic())

    @staticmethod
    def _format_steering_request(steer_id: str, item: Mapping[str, Any]) -> ModelRequest:
        sender_name = item.get("sender_name")
        prefix = f"[用户中途补充引导（来自 {sender_name}）]\n" if isinstance(sender_name, str) and sender_name else "[用户中途补充引导]\n"
        return ModelRequest(
            parts=[UserPromptPart(content=f"{prefix}{item.get('content') or ''}")],
            metadata={"is_steering": True, "msg_id": f"steer:{steer_id}", "context_layer": "l1"},
        )

    @staticmethod
    def _normalize_priority(raw: Any) -> str:
        return "when_idle" if raw == "when_idle" else "asap"

    def _enqueue_steer_item(self, steer_id: str, item: Mapping[str, Any], content: str, priority: str) -> None:
        req = self._format_steering_request(steer_id, item)
        pai_id = self._agent_run.enqueue(req, priority=priority)
        if not isinstance(pai_id, str) or not pai_id:
            return
        self._enqueued_steers[steer_id] = (pai_id, content, priority)
        self._pai_to_steer_id[pai_id] = steer_id
        self._steer_items_by_id[steer_id] = dict(item)

    async def _sync_steering(self) -> None:
        """与数据库 pending_steering_messages 双向对齐到 pydantic_ai 原生 enqueue/set_enqueue_priority/dequeue。"""
        if self._poll_steering is None or self._agent_run is None or self._deps.preview_only:
            return
        latest_items = await self._poll_steering()
        latest_by_id: dict[str, dict[str, Any]] = {}
        for raw in latest_items:
            steer_id = raw.get("id")
            content = raw.get("content")
            if isinstance(steer_id, str) and steer_id and isinstance(content, str) and content:
                latest_by_id[steer_id] = dict(raw)

        for steer_id in list(self._enqueued_steers):
            if steer_id in self._delivered_steer_set:
                continue
            pai_id, old_content, old_priority = self._enqueued_steers[steer_id]
            incoming = latest_by_id.get(steer_id)
            if incoming is None:
                if self._agent_run.dequeue(pai_id):
                    self._enqueued_steers.pop(steer_id, None)
                    self._pai_to_steer_id.pop(pai_id, None)
                    self._steer_items_by_id.pop(steer_id, None)
                continue
            new_content = str(incoming["content"])
            new_priority = self._normalize_priority(incoming.get("priority"))
            if new_content != old_content:
                if self._agent_run.dequeue(pai_id):
                    self._enqueued_steers.pop(steer_id, None)
                    self._pai_to_steer_id.pop(pai_id, None)
                    self._enqueue_steer_item(steer_id, incoming, new_content, new_priority)
            elif new_priority != old_priority:
                if self._agent_run.set_enqueue_priority(pai_id, new_priority):
                    self._enqueued_steers[steer_id] = (pai_id, old_content, new_priority)
                    self._steer_items_by_id[steer_id] = incoming

        for steer_id, incoming in latest_by_id.items():
            if steer_id in self._enqueued_steers or steer_id in self._delivered_steer_set:
                continue
            self._enqueue_steer_item(
                steer_id,
                incoming,
                str(incoming["content"]),
                self._normalize_priority(incoming.get("priority")),
            )

    def _record_enqueued_event(self, event: EnqueuedMessagesEvent) -> None:
        enqueue_id = getattr(event, "enqueue_id", None)
        if not isinstance(enqueue_id, str):
            return
        steer_id = self._pai_to_steer_id.get(enqueue_id)
        if steer_id is None or steer_id in self._delivered_steer_set:
            return
        self._delivered_steer_set.add(steer_id)
        self._pending_ack_steer_ids.append(steer_id)

    def _drain_buffered_enqueued_events(self) -> None:
        run_ctx = getattr(self._agent_run, "ctx", None)
        state = getattr(run_ctx, "state", None)
        buf = getattr(state, "event_stream_buffer", None)
        if not buf:
            return
        for ev in buf:
            if isinstance(ev, EnqueuedMessagesEvent):
                self._record_enqueued_event(ev)

    def _pop_acked_steers(self) -> tuple[list[str], list[dict[str, Any]]]:
        if not self._pending_ack_steer_ids:
            return [], []
        acked_ids = list(self._pending_ack_steer_ids)
        self._pending_ack_steer_ids.clear()
        acked_items = [dict(self._steer_items_by_id[sid]) for sid in acked_ids if sid in self._steer_items_by_id]
        for sid in acked_ids:
            entry = self._enqueued_steers.pop(sid, None)
            if entry is not None:
                self._pai_to_steer_id.pop(entry[0], None)
        return acked_ids, acked_items

    def _build_model_decision(self, history: list[ModelMessage]) -> StepDecision:
        deps = self._deps
        injected = [
            *deps.pending_resume_context_messages,
            *deps.pending_inbox_messages,
        ]
        deps.pending_resume_context_messages = []
        deps.pending_inbox_messages = []
        if injected and history:
            history[-1:-1] = injected
        messages = list(history)
        seen_steer_ids, seen_steer_items = self._pop_acked_steers()
        seen_inbox_ids, deps.pending_inbox_ids = list(deps.pending_inbox_ids), []
        last_resp = messages[-1] if messages and isinstance(messages[-1], ModelResponse) else None
        invalid_calls = (last_resp.provider_details or {}).get("invalid_tool_calls") if last_resp is not None else None
        if last_resp is not None and (last_resp.tool_calls or invalid_calls):
            tool_aliases = deps.resolved_toolset.aliases
            tool_specs = deps.resolved_toolset.tool_specs
            planned_calls: list[dict[str, Any]] = []
            planned_action_inputs: list[Any] = []
            for idx, tc in enumerate(last_resp.tool_calls):
                resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
                spec = tool_specs.get(resolved_name) or tool_specs.get(tc.tool_name)
                is_ctrl = deps.is_control_tool(resolved_name)
                norm_args, args_digest, _ = self._canonicalize_args(tc.args_as_dict())
                unsafe_write = not is_ctrl and (
                    spec is None or spec.effect == ToolEffect.WRITE or spec.recovery == RecoveryPolicy.MANUAL
                )
                effect_val = spec.effect.value if spec is not None else ToolEffect.WRITE.value
                recovery_val = spec.recovery.value if spec is not None else RecoveryPolicy.MANUAL.value
                tool_version = spec.binding.binding_version if spec is not None else None
                planned_calls.append(
                    {
                        "step_seq": idx,
                        "call_id": tc.tool_call_id,
                        "name": resolved_name,
                        "args": norm_args,
                        "args_digest": args_digest,
                        "effect": effect_val,
                        "recovery": recovery_val,
                        "unsafe_write": unsafe_write,
                    }
                )
                if is_tracked_side_effect_tool(resolved_name, spec, is_control=is_ctrl):
                    planned_action_inputs.append(
                        self._make_planned_action(
                            step_seq=idx,
                            tool_call_id=tc.tool_call_id,
                            tool_name=resolved_name,
                            tool_version=tool_version,
                            args_digest=args_digest,
                            effect=effect_val,
                            recovery=recovery_val,
                        )
                    )
            return StepDecision(
                kind=StepDecisionKind.TOOL_REQUEST,
                messages=messages,
                cursor_phase=CursorPhase.TOOL_PLANNED,
                commit_node_name="model",
                model_response=last_resp,
                tool_call_ids=tuple(tc.tool_call_id for tc in last_resp.tool_calls),
                planned_calls=planned_calls,
                planned_actions=planned_action_inputs,
                acked_steer_ids=seen_steer_ids,
                acked_steer_items=seen_steer_items,
                acked_inbox_ids=seen_inbox_ids,
                usage=self.active_usage,
                reset_stream_preview=True,
            )
        return StepDecision(
            kind=StepDecisionKind.PROPOSE_COMPLETE,
            messages=messages,
            cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
            commit_node_name="model",
            model_response=last_resp,
            final_text=(last_resp.text if last_resp is not None else "") or "",
            guard_checked=False,
            acked_steer_ids=seen_steer_ids,
            acked_steer_items=seen_steer_items,
            acked_inbox_ids=seen_inbox_ids,
            usage=self.active_usage,
            reset_stream_preview=True,
        )

    def _build_end_decision(self, end_node: Any) -> StepDecision:
        self._done = True
        self._drain_buffered_enqueued_events()
        seen_steer_ids, seen_steer_items = self._pop_acked_steers()
        self.active_usage = self._agent_run.usage
        all_messages = list(self._agent_run.all_messages())
        output = end_node.data.output
        if isinstance(output, DeferredToolRequests):
            return StepDecision(
                kind=StepDecisionKind.WAIT,
                messages=all_messages,
                cursor_phase=CursorPhase.WAITING,
                paused_interrupt=self._build_paused_interrupt(output),
                acked_steer_ids=seen_steer_ids,
                acked_steer_items=seen_steer_items,
                usage=self.active_usage,
            )
        return StepDecision(
            kind=StepDecisionKind.PROPOSE_COMPLETE,
            messages=all_messages,
            cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
            guard_checked=True,
            final_text=(output if isinstance(output, str) else ""),
            acked_steer_ids=seen_steer_ids,
            acked_steer_items=seen_steer_items,
            usage=self.active_usage,
        )

    async def step(self) -> StepDecision | None:
        if self._done or self._agent_run is None or self._node is None:
            return None
        deps, cfg, agent_run = self._deps, self._deps.run_config, self._agent_run
        try:
            while not self._done:
                if deps.fenced:
                    raise self._make_fenced_error("运行已失去执行权，停止推进后续步骤")
                node = self._node
                self.active_usage = agent_run.usage

                if Agent.is_end_node(node):
                    return self._build_end_decision(node)

                if Agent.is_model_request_node(node):
                    if (
                        self._drain_event is not None
                        and self._drain_event.is_set()
                        and self._has_committed_checkpoint()
                        and (self._can_yield_for_drain is None or self._can_yield_for_drain())
                    ):
                        self._done = True
                        return StepDecision(
                            kind=StepDecisionKind.TERMINAL,
                            messages=list(deps.state.messages),
                            yielded_for_drain=True,
                            usage=self.active_usage,
                        )
                    deps.current_model_step = (
                        self._on_model_step() if self._on_model_step is not None else (self._current_step_index() + 1)
                    )
                    step_budget = StepBudget(
                        remaining_requests=self._step_input.budget.remaining_requests,
                        remaining_timeout_seconds=self._remaining_timeout_seconds(),
                        model_timeout_seconds=deps.model_timeout_seconds,
                    )
                    started, timeout_s = time.perf_counter(), step_budget.effective_model_timeout()
                    logger.info("模型调用开始 run_id={} timeout_seconds={}", cfg.run_id, timeout_s)
                    await self._sync_steering()
                    model_deadline = asyncio.timeout(timeout_s)
                    try:
                        async with model_deadline:
                            deps.current_step_deadline = model_deadline.when()
                            async with node.stream(agent_run.ctx) as request_stream:
                                async for ev in request_stream:
                                    if isinstance(ev, EnqueuedMessagesEvent):
                                        self._record_enqueued_event(ev)
                                        continue
                                    await self._bridge.push(ev)
                        logger.info(
                            "模型调用完成 run_id={} timeout={} elapsed_ms={}",
                            cfg.run_id,
                            timeout_s,
                            round((time.perf_counter() - started) * 1000),
                        )
                    except TimeoutError as exc:
                        elapsed = round((time.perf_counter() - started) * 1000)
                        is_retry_expired = (
                            bool(self._retry_window_expired_types and isinstance(exc, self._retry_window_expired_types))
                            or type(exc).__name__ == "ModelRetryWindowExpired"
                        )
                        if not model_deadline.expired() and not is_retry_expired:
                            logger.warning(
                                "模型上游读取超时 run_id={} timeout={} elapsed_ms={} causes={}",
                                cfg.run_id,
                                timeout_s,
                                elapsed,
                                cause_types(exc),
                            )
                            raise ModelProviderTimeout("模型上游读取超时") from exc
                        logger.warning("模型调用超时 run_id={} timeout={} elapsed_ms={}", cfg.run_id, timeout_s, elapsed)
                        raise ModelExecutionTimeout("单次模型调用超过时限") from exc
                    except StagnationAlertPause:
                        raise
                    except Exception as exc:
                        elapsed = round((time.perf_counter() - started) * 1000)
                        reason, _ = self._classify_failure(exc) if self._classify_failure is not None else ("unknown", None)
                        if reason == "runtime_error":
                            logger.opt(exception=exc).error(
                                "模型调用阶段发生内部异常 run_id={} elapsed_ms={} err={} causes={}",
                                cfg.run_id,
                                elapsed,
                                type(exc).__name__,
                                cause_types(exc),
                            )
                        else:
                            logger.warning(
                                "模型调用失败 run_id={} elapsed_ms={} err={} causes={}",
                                cfg.run_id,
                                elapsed,
                                type(exc).__name__,
                                cause_types(exc),
                            )
                        raise
                    finally:
                        deps.current_step_deadline = None

                    history = agent_run.ctx.state.message_history
                    self.active_usage = agent_run.usage
                    decision = self._build_model_decision(history)
                    self._node = await resolve_sdk_next_node(agent_run, node)
                    self.active_usage = agent_run.usage
                    decision.usage = self.active_usage
                    return decision

                if Agent.is_call_tools_node(node):
                    if deps.preview_only and node.model_response.tool_calls:
                        raise PreviewToolExecutionBlockedError("预览或回放模式禁止进入工具执行节点")
                    if node.model_response.tool_calls and self._on_tool_executing is not None:
                        await self._on_tool_executing()
                    async with node.stream(agent_run.ctx) as tool_stream:
                        async for ev in tool_stream:
                            if isinstance(ev, EnqueuedMessagesEvent):
                                self._record_enqueued_event(ev)
                                continue
                            await self._bridge.push(ev)
                    await self._sync_steering()
                    next_node = await resolve_sdk_next_node(agent_run, node)
                    self._node = next_node
                    self.active_usage = agent_run.usage
                    if Agent.is_end_node(next_node):
                        return self._build_end_decision(next_node)
                    if not Agent.is_model_request_node(next_node):
                        continue
                    next_req = getattr(next_node, "request", None)
                    if next_req is None:
                        raise SDKAdapterContractError("pydantic_ai ModelRequestNode 缺少公开 request 属性")
                    if not node.model_response.tool_calls:
                        return StepDecision(
                            kind=StepDecisionKind.MODEL_REQUEST,
                            messages=[*agent_run.ctx.state.message_history, next_req],
                            cursor_phase=CursorPhase.BEFORE_MODEL,
                            commit_node_name="guard",
                            usage=self.active_usage,
                        )
                    ordered_req = order_tool_return_parts(next_req, node.model_response.tool_calls)
                    if ordered_req is not next_req:
                        with suppress(AttributeError, TypeError):
                            next_node.request = ordered_req
                    action_returns = [p for p in ordered_req.parts if isinstance(p, ToolReturnPart) and not deps.is_control_tool(p.tool_name)]
                    return StepDecision(
                        kind=StepDecisionKind.MODEL_REQUEST,
                        messages=[*agent_run.ctx.state.message_history, ordered_req],
                        cursor_phase=CursorPhase.BEFORE_MODEL,
                        commit_node_name="action" if action_returns else "control",
                        tool_call_ids=tuple(tc.tool_call_id for tc in node.model_response.tool_calls),
                        usage=self.active_usage,
                    )

                self._node = await resolve_sdk_next_node(agent_run, node)
        except StagnationAlertPause as pause_exc:
            self._done = True
            return StepDecision(
                kind=StepDecisionKind.WAIT,
                messages=list(deps.state.messages),
                cursor_phase=CursorPhase.WAITING,
                paused_interrupt={
                    "kind": InterruptKind.STAGNATION_ALERT.value,
                    "raw_payload": dict(pause_exc.payload),
                },
                usage=self.active_usage,
            )
        return None


class RecordedAgentDriver:
    """脱敏录制序列回放驱动：复用同一外层提交循环且严禁触发任何真实工具执行。"""

    def __init__(self, decisions: Sequence[StepDecision]) -> None:
        self._decisions = list(decisions)
        self._index = 0
        self.active_usage: Any = None

    async def __aenter__(self) -> "RecordedAgentDriver":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    async def step(self) -> StepDecision | None:
        if self._index >= len(self._decisions):
            return None
        decision = self._decisions[self._index]
        self._index += 1
        self.active_usage = decision.usage
        return decision
