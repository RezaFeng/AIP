# -*- coding: utf-8 -*-
"""Harness 纯 SDK 推理驱动边界（AgentDriver，零 DB / 零 Redis / 零业务域依赖）。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, suppress
from dataclasses import replace
import time
from typing import Any, Literal

from loguru import logger
from pydantic_ai import Agent, CallToolsNode, DeferredToolRequests, DeferredToolResults, ModelRequestNode, UsageLimits
from pydantic_ai.messages import EnqueuedMessagesEvent, ModelMessage, ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart, UserPromptPart
from pydantic_ai.run import AgentRun as PydanticAIAgentRun

from app.core.enums.run import CursorPhase
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.telemetry import harness_span
from app.services.harness.decisions import (
    DriverStepInput,
    SDKAdapterContractError,
    StepBudget,
    StepDecision,
    StepDecisionKind,
    cause_types,
    is_tracked_side_effect_tool,
)
from app.services.harness.state import ModelExecutionTimeout, ModelProviderTimeout


def verify_pydantic_ai_driver_contract() -> None:
    required = (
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
    )
    if missing := [f"{o.__name__}.{a}" for o, a in required if not hasattr(o, a)]:
        raise SDKAdapterContractError(f"pydantic_ai SDK 驱动契约缺失必要公开成员: {', '.join(missing)}")


async def resolve_sdk_next_node(agent_run: Any, node: Any) -> Any:
    if callable(next_fn := getattr(agent_run, "next", None)):
        return await next_fn(node)
    raise SDKAdapterContractError(f"pydantic_ai 缺少公开推进接口 AgentRun.next ({type(agent_run).__name__})")


def order_tool_return_parts(request: ModelRequest, planned_calls: Sequence[ToolCallPart]) -> ModelRequest:
    if len(planned_calls) <= 1:
        return request
    order = {tc.tool_call_id: i for i, tc in enumerate(planned_calls)}
    slots = [(order[p.tool_call_id], p) for p in request.parts if isinstance(p, ToolReturnPart) and p.tool_call_id in order]
    if len(slots) <= 1:
        return request
    sorted_rets = [p for _, p in sorted(slots, key=lambda x: x[0])]
    if [p for _, p in slots] == sorted_rets:
        return request
    return replace(request, parts=[*sorted_rets, *(p for p in request.parts if not (isinstance(p, ToolReturnPart) and p.tool_call_id in order))])


def extract_response_total_tokens(usage_obj: Any) -> int:
    if usage_obj is None:
        return 0
    total = int(getattr(usage_obj, "total_tokens", 0) or 0)
    return total if total > 0 else int(getattr(usage_obj, "input_tokens", 0) or 0) + int(getattr(usage_obj, "output_tokens", 0) or 0)


class AgentDriver:
    """将 pydantic_ai 图节点迭代收口于单一纯适配器，仅产出强类型 StepDecision。"""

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
        classify_failure: Callable[[BaseException], tuple[str, int | None]] | None = None,
        workspace: Any = None,
        token_limit: int | None = None,
    ) -> None:
        verify_pydantic_ai_driver_contract()
        self._agent, self._deps, self._bridge, self._step_input = agent, deps, bridge, step_input
        self._deferred_results, self._run_timeout_seconds, self._trace_metadata = deferred_results, run_timeout_seconds, trace_metadata
        self._on_model_step, self._drain_event, self._can_yield_for_drain = on_model_step, drain_event, can_yield_for_drain
        self._has_committed_checkpoint, self._current_step_index = has_committed_checkpoint, current_step_index
        self._canonicalize_args, self._build_paused_interrupt, self._make_planned_action = canonicalize_args, build_paused_interrupt, make_planned_action
        self._on_tool_executing, self._poll_steering = on_tool_executing, poll_steering
        self._make_fenced_error, self._classify_failure = make_fenced_error or RuntimeError, classify_failure
        self._workspace, self._token_limit = workspace, token_limit
        self._stack, self._agent_run, self._node, self._done = AsyncExitStack(), None, None, False
        self._agent_run: Any = None
        self._node: Any = None
        self._deadline = (time.monotonic() + float(run_timeout_seconds)) if (run_timeout_seconds and float(run_timeout_seconds) > 0) else None
        self._enqueued_steers: dict[str, tuple[str, str, str]] = {}
        self._pai_to_steer_id: dict[str, str] = {}
        self._steer_items: dict[str, dict[str, Any]] = {}
        self._delivered_steers: set[str] = set()
        self._pending_acks: list[str] = []
        self.active_usage: Any = None

    def record_enqueued_event(self, event: EnqueuedMessagesEvent) -> None:
        eid = getattr(event, "enqueue_id", None)
        if isinstance(eid, str) and (sid := self._pai_to_steer_id.get(eid)) and sid not in self._delivered_steers:
            self._delivered_steers.add(sid)
            self._pending_acks.append(sid)

    async def __aenter__(self) -> "AgentDriver":
        if hasattr(self._deps, "on_enqueued_event"):
            self._deps.on_enqueued_event = self.record_enqueued_event
        kw: dict[str, Any] = {
            "deps": self._deps,
            "message_history": list(self._step_input.messages),
            "deferred_tool_results": self._deferred_results,
            "usage_limits": UsageLimits(request_limit=self._step_input.budget.remaining_requests, total_tokens_limit=self._token_limit),
            "timeout": self._run_timeout_seconds,
            "metadata": self._trace_metadata,
        }
        if session_id := self._deps.run_config.session_id:
            kw["conversation_id"] = session_id
        if self._workspace is not None:
            kw["workspace"] = self._workspace
        self._agent_run = await self._stack.enter_async_context(self._agent.iter(None, **kw))
        self._node = self._agent_run.next_node
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._done = True
        await self._stack.aclose()

    def _enqueue_steer(self, sid: str, item: Mapping[str, Any], content: str, prio: Literal["asap", "when_idle"]) -> None:
        sender = item.get("sender_name")
        prefix = f"[用户中途补充引导（来自 {sender}）]\n" if isinstance(sender, str) and sender else "[用户中途补充引导]\n"
        req = ModelRequest(
            parts=[UserPromptPart(content=f"{prefix}{content}")], metadata={"is_steering": True, "msg_id": f"steer:{sid}", "context_layer": "L1"}
        )
        if isinstance(pai_id := self._agent_run.enqueue(req, priority=prio), str) and pai_id:
            self._enqueued_steers[sid], self._pai_to_steer_id[pai_id], self._steer_items[sid] = (pai_id, content, prio), sid, dict(item)

    async def _sync_steering(self) -> None:
        if self._poll_steering is None or self._agent_run is None:
            return
        with harness_span("loom.steering.sync") as span:
            latest = {
                r["id"]: dict(r)
                for r in await self._poll_steering()
                if isinstance(r.get("id"), str) and r["id"] and isinstance(r.get("content"), str) and r["content"]
            }
            for sid in list(self._enqueued_steers):
                if sid in self._delivered_steers:
                    continue
                pai_id, old_c, old_p = self._enqueued_steers[sid]
                inc = latest.get(sid)
                if inc is None or str(inc["content"]) != old_c:
                    if self._agent_run.dequeue(pai_id):
                        self._enqueued_steers.pop(sid, None)
                        self._pai_to_steer_id.pop(pai_id, None)
                        if inc is not None:
                            self._enqueue_steer(sid, inc, str(inc["content"]), "when_idle" if inc.get("priority") == "when_idle" else "asap")
                        else:
                            self._steer_items.pop(sid, None)
                elif (np := "when_idle" if inc.get("priority") == "when_idle" else "asap") != old_p and self._agent_run.set_enqueue_priority(pai_id, np):
                    self._enqueued_steers[sid], self._steer_items[sid] = (pai_id, old_c, np), inc
            for sid, inc in latest.items():
                if sid not in self._enqueued_steers and sid not in self._delivered_steers:
                    self._enqueue_steer(sid, inc, str(inc["content"]), "when_idle" if inc.get("priority") == "when_idle" else "asap")
            span.set_attribute("loom.steering.acked_count", len(self._pending_acks))
            span.set_attribute("loom.steering.incoming_count", len(latest))

    def _pop_acks(self) -> tuple[list[str], list[dict[str, Any]]]:
        ids, self._pending_acks = list(self._pending_acks), []
        items = [dict(self._steer_items[s]) for s in ids if s in self._steer_items]
        for s in ids:
            if (e := self._enqueued_steers.pop(s, None)) is not None:
                self._pai_to_steer_id.pop(e[0], None)
        return ids, items

    def _build_model_decision(self, history: list[ModelMessage]) -> StepDecision:
        deps = self._deps
        injected = [*deps.pending_resume_context_messages, *deps.pending_inbox_messages]
        deps.pending_resume_context_messages, deps.pending_inbox_messages = [], []
        if injected and history:
            history[-1:-1] = injected
        msgs, (steer_ids, steer_items) = list(history), self._pop_acks()
        inbox_ids, deps.pending_inbox_ids = list(deps.pending_inbox_ids), []
        last = msgs[-1] if msgs and isinstance(msgs[-1], ModelResponse) else None
        if last is not None and (last.tool_calls or (last.provider_details or {}).get("invalid_tool_calls")):
            aliases, specs = deps.resolved_toolset.aliases, deps.resolved_toolset.tool_specs
            planned_calls, planned_actions = [], []
            for idx, tc in enumerate(last.tool_calls):
                # SDK 会直接拒绝未知工具名，这类调用不会产生派发回执。
                if self._agent_run.ctx.deps.tool_manager.get_tool_def(tc.tool_name) is None:
                    continue
                name = aliases.get(tc.tool_name, tc.tool_name)
                spec, is_ctrl = specs.get(name) or specs.get(tc.tool_name), deps.is_control_tool(name)
                norm_args, digest, _ = self._canonicalize_args(tc.args_as_dict())
                eff, rec = spec.effect.value if spec else ToolEffect.WRITE.value, spec.recovery.value if spec else RecoveryPolicy.MANUAL.value
                planned_calls.append(
                    {
                        "step_seq": idx,
                        "call_id": tc.tool_call_id,
                        "name": name,
                        "args": norm_args,
                        "args_digest": digest,
                        "effect": eff,
                        "recovery": rec,
                        "unsafe_write": not is_ctrl and (spec is None or spec.effect == ToolEffect.WRITE or spec.recovery == RecoveryPolicy.MANUAL),
                    }
                )
                if is_tracked_side_effect_tool(name, spec, is_control=is_ctrl):
                    planned_actions.append(
                        self._make_planned_action(
                            step_seq=idx,
                            tool_call_id=tc.tool_call_id,
                            tool_name=name,
                            tool_version=spec.binding.binding_version if spec else None,
                            args_digest=digest,
                            effect=eff,
                            recovery=rec,
                        )
                    )
            return StepDecision(
                StepDecisionKind.TOOL_REQUEST,
                msgs,
                CursorPhase.TOOL_PLANNED,
                "model",
                last,
                tool_call_ids=tuple(tc.tool_call_id for tc in last.tool_calls),
                planned_calls=planned_calls,
                planned_actions=planned_actions,
                acked_steer_ids=steer_ids,
                acked_steer_items=steer_items,
                acked_inbox_ids=inbox_ids,
                usage=self.active_usage,
                reset_stream_preview=True,
            )
        return StepDecision(
            StepDecisionKind.PROPOSE_COMPLETE,
            msgs,
            CursorPhase.CANDIDATE_OUTPUT,
            "model",
            last,
            final_text=(last.text if last else "") or "",
            acked_steer_ids=steer_ids,
            acked_steer_items=steer_items,
            acked_inbox_ids=inbox_ids,
            usage=self.active_usage,
            reset_stream_preview=True,
        )

    def _build_end_decision(self, end_node: Any) -> StepDecision:
        self._done = True
        steer_ids, steer_items = self._pop_acks()
        self.active_usage = self._agent_run.usage
        msgs, out = list(self._agent_run.all_messages()), end_node.data.output
        if isinstance(out, DeferredToolRequests):
            return StepDecision(
                StepDecisionKind.WAIT,
                msgs,
                CursorPhase.WAITING,
                paused_interrupt=self._build_paused_interrupt(out),
                acked_steer_ids=steer_ids,
                acked_steer_items=steer_items,
                usage=self.active_usage,
            )
        return StepDecision(
            StepDecisionKind.PROPOSE_COMPLETE,
            msgs,
            CursorPhase.FINALIZING,
            guard_checked=True,
            final_text=out if isinstance(out, str) else "",
            acked_steer_ids=steer_ids,
            acked_steer_items=steer_items,
            usage=self.active_usage,
        )

    async def _pump_stream(self, node: Any) -> None:
        async with node.stream(self._agent_run.ctx) as stream:
            async for ev in stream:
                self.record_enqueued_event(ev) if isinstance(ev, EnqueuedMessagesEvent) else await self._bridge.push(ev)

    async def step(self) -> StepDecision | None:
        if self._done or self._agent_run is None or self._node is None:
            return None
        deps, cfg, ar = self._deps, self._deps.run_config, self._agent_run
        while not self._done:
            if deps.fenced:
                raise self._make_fenced_error("运行已失去执行权，停止推进后续步骤")
            node, self.active_usage = self._node, ar.usage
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
                    return StepDecision(StepDecisionKind.TERMINAL, list(deps.state.messages), yielded_for_drain=True, usage=self.active_usage)
                deps.current_model_step = self._on_model_step() if self._on_model_step else (self._current_step_index() + 1)
                rem_s = max(0.001, self._deadline - time.monotonic()) if self._deadline is not None else None
                timeout_s = StepBudget(self._step_input.budget.remaining_requests, rem_s, deps.model_timeout_seconds).effective_model_timeout()
                t0 = time.perf_counter()
                deadline = asyncio.timeout(timeout_s)
                with harness_span(
                    "loom.step.model", attributes={"loom.run_id": cfg.run_id, "loom.step.index": deps.current_model_step, "loom.step.timeout_s": timeout_s}
                ):
                    await self._sync_steering()
                    try:
                        async with deadline:
                            deps.current_step_deadline = deadline.when()
                            await self._pump_stream(node)
                        logger.info("模型调用完成 run_id={} timeout={} elapsed_ms={}", cfg.run_id, timeout_s, round((time.perf_counter() - t0) * 1000))
                    except TimeoutError as exc:
                        raise (ModelExecutionTimeout("单次模型调用超过时限") if deadline.expired() else ModelProviderTimeout("模型上游读取超时")) from exc
                    except Exception as exc:
                        reason, _ = self._classify_failure(exc) if self._classify_failure else ("unknown", None)
                        (logger.opt(exception=exc).error if reason == "runtime_error" else logger.warning)(
                            "模型调用失败 run_id={} err={} causes={}", cfg.run_id, type(exc).__name__, cause_types(exc)
                        )
                        raise
                    finally:
                        deps.current_step_deadline = None
                decision = self._build_model_decision(ar.ctx.state.message_history)
                self._node = await resolve_sdk_next_node(ar, node)
                self.active_usage = decision.usage = ar.usage
                return decision
            if Agent.is_call_tools_node(node):
                with harness_span("loom.step.tools", attributes={"loom.run_id": cfg.run_id, "loom.tool_call_count": len(node.model_response.tool_calls)}):
                    if node.model_response.tool_calls and self._on_tool_executing is not None:
                        await self._on_tool_executing()
                    await self._pump_stream(node)
                    await self._sync_steering()
                next_node = self._node = await resolve_sdk_next_node(ar, node)
                self.active_usage = ar.usage
                if Agent.is_end_node(next_node):
                    return self._build_end_decision(next_node)
                if not Agent.is_model_request_node(next_node):
                    continue
                if (next_req := getattr(next_node, "request", None)) is None:
                    raise SDKAdapterContractError("pydantic_ai ModelRequestNode 缺少公开 request 属性")
                if not node.model_response.tool_calls:
                    return StepDecision(
                        StepDecisionKind.MODEL_REQUEST, [*ar.ctx.state.message_history, next_req], CursorPhase.BEFORE_MODEL, "guard", usage=self.active_usage
                    )
                ordered = order_tool_return_parts(next_req, node.model_response.tool_calls)
                if ordered is not next_req:
                    with suppress(AttributeError, TypeError):
                        next_node.request = ordered
                has_action = any(isinstance(p, ToolReturnPart) and not deps.is_control_tool(p.tool_name) for p in ordered.parts)
                return StepDecision(
                    StepDecisionKind.MODEL_REQUEST,
                    [*ar.ctx.state.message_history, ordered],
                    CursorPhase.BEFORE_MODEL,
                    "action" if has_action else "control",
                    tool_call_ids=tuple(tc.tool_call_id for tc in node.model_response.tool_calls),
                    usage=self.active_usage,
                )
            self._node = await resolve_sdk_next_node(ar, node)
        return None
