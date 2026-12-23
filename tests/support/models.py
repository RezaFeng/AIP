# -*- coding: utf-8 -*-
"""基于原生 Pydantic AI FunctionModel（双通 request/request_stream）与 TestModel 的轻量测试辅助。"""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
import inspect
import json
from typing import Any

from pydantic import BaseModel
from pydantic_ai import RunContext
from pydantic_ai.messages import FinishReason, ModelMessage, ModelRequest, ModelResponse, TextPart, ThinkingPart, ToolCallPart, ToolReturnPart, UserPromptPart
from pydantic_ai.models import ModelRequestParameters, StreamedResponse
from pydantic_ai.models.function import AgentInfo, DeltaThinkingPart, DeltaToolCall, FunctionModel, StreamFunctionDef
from pydantic_ai.models.test import TestModel as TestModel
from pydantic_ai.settings import ModelSettings
from pydantic_ai.tools import Tool
from pydantic_ai.toolsets import FunctionToolset
from pydantic_ai.usage import RequestUsage, RunUsage

from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolAuthOutcome, ToolAuthReason, ToolEffect
from app.services.providers.dialects import ProviderConnectionError
from app.services.auth.authorization import ToolAuthorizationDecision, ToolDefinition
from app.services.tools.bindings import (
    ResolvedToolset,
    ToolSpec,
    bind_tool_context,
    build_tool_spec,
    make_native_tool,
)

ReplyHandler = Callable[[list[ModelMessage], ModelSettings | None, ModelRequestParameters], ModelResponse | Awaitable[ModelResponse]]
ScriptedReply = ModelResponse | BaseException | ReplyHandler


def _resp(parts: list[Any], usage: RequestUsage | None, provider_details: dict[str, Any] | None, finish_reason: FinishReason, model_name: str) -> ModelResponse:
    details = dict(provider_details) if provider_details is not None else None
    return ModelResponse(parts=parts, usage=usage or RequestUsage(), model_name=model_name, finish_reason=finish_reason, provider_details=details)


def ai_text(
    text: str,
    *,
    thinking: str | None = None,
    thinking_signature: str | None = None,
    usage: RequestUsage | None = None,
    provider_details: dict[str, Any] | None = None,
    finish_reason: FinishReason = "stop",
    model_name: str = "scripted-model",
) -> ModelResponse:
    parts: list[Any] = [ThinkingPart(content=thinking, signature=thinking_signature)] if thinking is not None else []
    if text or not parts:
        parts.append(TextPart(content=text))
    return _resp(parts, usage, provider_details, finish_reason, model_name)


def ai_tool_calls(
    calls: Sequence[ToolCallPart | Mapping[str, Any]],
    *,
    text: str = "",
    thinking: str | None = None,
    thinking_signature: str | None = None,
    usage: RequestUsage | None = None,
    provider_details: dict[str, Any] | None = None,
    finish_reason: FinishReason = "tool_call",
    model_name: str = "scripted-model",
) -> ModelResponse:
    parts: list[Any] = [ThinkingPart(content=thinking, signature=thinking_signature)] if thinking is not None else []
    if text:
        parts.append(TextPart(content=text))
    for i, c in enumerate(calls):
        parts.append(c if isinstance(c, ToolCallPart) else ToolCallPart(str(c["name"]), c.get("args", {}), str(c.get("id", f"call-{i + 1}"))))
    return _resp(parts, usage, provider_details, finish_reason, model_name)


def user_msg(content: str | Sequence[Any], *, instructions: str | None = None, metadata: dict[str, Any] | None = None) -> ModelRequest:
    return ModelRequest(parts=[UserPromptPart(content=content)], instructions=instructions, metadata=metadata)


def extract_user_texts(messages: Sequence[ModelMessage]) -> list[str]:
    return [
        p.content if isinstance(p.content, str) else " ".join(str(x) for x in p.content)
        for m in messages
        if isinstance(m, ModelRequest)
        for p in m.parts
        if isinstance(p, UserPromptPart)
    ]


def extract_tool_returns(messages: Sequence[ModelMessage]) -> list[ToolReturnPart]:
    return [p for m in messages if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]


def extract_all_text(messages: Sequence[ModelMessage]) -> str:
    chunks: list[str] = []
    for msg in messages:
        if isinstance(msg, ModelRequest):
            if msg.instructions:
                chunks.append(msg.instructions)
            chunks.extend(
                (p.content if isinstance(p.content, str) else " ".join(str(x) for x in p.content)) if isinstance(p, UserPromptPart) else str(p.content)
                for p in msg.parts
                if isinstance(p, (UserPromptPart, ToolReturnPart)) or hasattr(p, "content")
            )
        elif isinstance(msg, ModelResponse):
            chunks.extend(p.content for p in msg.parts if isinstance(p, TextPart))
    return "\n".join(chunks)


def _response_deltas(resp: ModelResponse) -> list[Any]:
    def _one(i: int, p: Any) -> Any:
        if isinstance(p, ThinkingPart):
            return {i: DeltaThinkingPart(content=p.content, signature=p.signature)}
        if isinstance(p, TextPart):
            return p.content
        args = p.args if isinstance(p.args, str) else json.dumps(p.args or {}, ensure_ascii=False)
        return {i: DeltaToolCall(name=p.tool_name, json_args=args, tool_call_id=p.tool_call_id)}

    return [_one(i, p) for i, p in enumerate(resp.parts) if isinstance(p, (ThinkingPart, TextPart, ToolCallPart))] or [""]


def _patch_stream_meta(stream: StreamedResponse, meta: ModelResponse) -> None:
    orig_get = stream.get

    def _get() -> ModelResponse:
        r = orig_get()
        r.usage = meta.usage if meta.usage.has_values() else (RequestUsage() if meta.provider_details is None else r.usage)
        r.provider_details = dict(meta.provider_details) if meta.provider_details is not None else r.provider_details
        r.finish_reason = meta.finish_reason if meta.finish_reason is not None else r.finish_reason
        return r

    stream.get = _get  # type: ignore[method-assign]


class ScriptedChatModel(FunctionModel):
    """封装原生 FunctionModel（同时实现 function 与 stream_function），支持脚本队列、观测与故障注入。"""

    def __init__(
        self,
        responses: Sequence[ScriptedReply] = (),
        *,
        handler: ReplyHandler | None = None,
        stream_factory: StreamFunctionDef | None = None,
        fail_on_call: int | None = None,
        fail_exc: BaseException | None = None,
        model_name: str = "scripted-model",
    ) -> None:
        self._responses, self._cursor, self._handler, self._stream_factory = list(responses), 0, handler, stream_factory
        self.fail_on_call, self.fail_exc, self._pending_meta = fail_on_call, fail_exc, None
        self.seen_messages: list[list[ModelMessage]] = []
        self.seen_params: list[ModelRequestParameters] = []
        self.seen_settings: list[ModelSettings | None] = []
        self.bound_tool_names: list[list[str]] = []
        super().__init__(function=self._fn, stream_function=self._stream_fn, model_name=model_name)

    def _record_call(self, messages: list[ModelMessage], info: AgentInfo) -> None:
        self.seen_messages.append(list(messages))
        self.seen_settings.append(info.model_settings)
        self.seen_params.append(info.model_request_parameters)
        self.bound_tool_names.append([t.name for t in info.function_tools])

    async def _next_response(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        if self.fail_on_call is not None and len(self.seen_messages) == self.fail_on_call:
            raise self.fail_exc or ProviderConnectionError("upstream stream dropped")
        if self._handler is not None:
            item: Any = self._handler
        elif self._responses:
            item, self._cursor = self._responses[min(self._cursor, len(self._responses) - 1)], self._cursor + 1
        else:
            return ai_text("")
        if isinstance(item, BaseException):
            raise item
        res: Any = item(messages, model_settings, model_request_parameters) if callable(item) else item
        return await res if inspect.isawaitable(res) else res

    async def _fn(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self._record_call(messages, info)
        return await self._next_response(messages, info.model_settings, info.model_request_parameters)

    async def _stream_fn(self, messages: list[ModelMessage], info: AgentInfo) -> AsyncIterator[Any]:
        self._record_call(messages, info)
        if self._stream_factory is not None:
            if self.fail_on_call is not None and len(self.seen_messages) == self.fail_on_call:
                raise self.fail_exc or ProviderConnectionError("upstream stream dropped")
            async for item in self._stream_factory(messages, info):
                yield item
            return
        self._pending_meta = await self._next_response(messages, info.model_settings, info.model_request_parameters)
        for item in _response_deltas(self._pending_meta):
            yield item

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: Any = None,
    ) -> AsyncGenerator[StreamedResponse, None]:
        self._pending_meta = None
        async with super().request_stream(messages, model_settings, model_request_parameters, run_context) as stream:
            if self._pending_meta is not None:
                _patch_stream_meta(stream, self._pending_meta)
            yield stream


class StepBarrier:
    """确定性步骤屏障：以 asyncio.Event 精确暂停指定步骤并等待外部变更后放行，避免 sleep 竞态。"""

    def __init__(self) -> None:
        self._reached = asyncio.Event()
        self._release = asyncio.Event()

    async def pause(self) -> None:
        self._reached.set()
        await self._release.wait()

    async def wait_reached(self, timeout: float = 5.0) -> None:
        await asyncio.wait_for(self._reached.wait(), timeout=timeout)

    def release(self) -> None:
        self._release.set()


async def invoke_tool(tool: Tool[Any], ctx: Any, args: Mapping[str, Any] | None = None) -> Any:
    run_ctx = RunContext(deps=ctx, model=TestModel(), usage=RunUsage(), tool_call_id=getattr(ctx, "active_call_id", None))
    with bind_tool_context(ctx):
        return await tool.function(run_ctx, **(args or {}))


def make_test_tool(
    name: str,
    handler: Callable[..., Awaitable[Any]],
    *,
    description: str = "测试工具",
    args_model: type[BaseModel] | None = None,
    parameters_json_schema: dict[str, Any] | None = None,
    requires_approval: bool = False,
    effect: ToolEffect = ToolEffect.READ,
    recovery: RecoveryPolicy = RecoveryPolicy.SAFE,
    control_plane: bool = False,
    defer_loading: bool = False,
) -> Tool[Any]:
    async def _wrapped(ctx, args: dict[str, Any]):
        return await (handler(ctx, **args) if "ctx" in inspect.signature(handler).parameters else handler(**args))

    meta = {"requires_approval": requires_approval, "effect": effect.value, "recovery": recovery.value}
    meta.update({"control_plane": control_plane})
    return make_native_tool(
        name=name,
        description=description,
        handler=_wrapped,
        args_model=args_model,
        parameters_json_schema=parameters_json_schema,
        sequential=control_plane,
        defer_loading=defer_loading,
        metadata=meta,
    )


def resolved_toolset(
    tools: Sequence[Tool[Any]],
    *,
    tool_specs: Mapping[str, ToolSpec] | None = None,
    interrupt_on: Mapping[str, bool] | None = None,
    deferred_tools: Sequence[Tool[Any]] | Mapping[str, Tool[Any]] | None = None,
    aliases: Mapping[str, str] | None = None,
) -> ResolvedToolset:
    deferred = list(deferred_tools.values()) if isinstance(deferred_tools, Mapping) else list(deferred_tools or ())
    all_tools = [replace(t, requires_approval=False) for t in tools] + [replace(t, defer_loading=True, requires_approval=False) for t in deferred]
    specs = dict(tool_specs or {})
    for t in all_tools:
        if t.name not in specs:
            m = t.metadata if isinstance(t.metadata, Mapping) else {}
            needs_approval = bool(m.get("requires_approval") or (interrupt_on and interrupt_on.get(t.name)))
            is_ctrl = bool(m.get("control_plane", False))
            defn = ToolDefinition(
                name=t.name,
                effect=ToolEffect(m["effect"]) if "effect" in m else ToolEffect.READ,
                recovery=RecoveryPolicy(m["recovery"]) if "recovery" in m else RecoveryPolicy.SAFE,
                control_plane=is_ctrl,
                defer_schema=bool(t.defer_loading),
                action_domain=ToolActionDomain.CONTROL_PLANE if is_ctrl else ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=needs_approval,
            )
            dec = ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL if needs_approval else ToolAuthOutcome.ALLOW,
                reason=ToolAuthReason.APPROVAL_REQUIRED if needs_approval else ToolAuthReason.ALLOWED,
                source="test",
            )
            specs[t.name] = build_tool_spec(
                defn,
                factory=lambda _ctx, _t=t: _t,
                enabled=lambda _run: True,
                decision=dec,
            )
    final = [replace(t, sequential=specs[t.name].control_plane or t.sequential) for t in all_tools]
    approval_map = dict(interrupt_on) if interrupt_on is not None else {t.name: True for t in final if specs[t.name].requires_approval}
    return ResolvedToolset(
        toolset=FunctionToolset(tools=final, max_retries=100),
        tools=final,
        tool_specs=specs,
        interrupt_on=approval_map,
        deferred_tool_names=frozenset(t.name for t in final if t.defer_loading),
        aliases=dict(aliases or {}),
    )
