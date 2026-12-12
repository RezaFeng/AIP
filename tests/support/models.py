# -*- coding: utf-8 -*-
"""跨测试复用的 Pydantic AI 脚本化假模型、消息构造器与单轮会话辅助函数。"""

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import inspect
from typing import Any, ClassVar, Literal

from pydantic import BaseModel
from pydantic_ai.messages import (
    FinishReason,
    ModelMessage,
    ModelRequest,
    ModelResponse,
    ModelResponseStreamEvent,
    TextPart,
    ThinkingPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestParameters, StreamedResponse
from pydantic_ai.settings import ModelSettings
from pydantic_ai.usage import RequestUsage

from app.models.provider import ModelCatalog, ProviderConnection


def seed_model(
    db,
    *,
    model_id: int = 1,
    provider_id: int = 1,
    provider_name: str = "test-provider",
    external_id: str = "test-model",
    display_name: str = "测试模型",
    verified_capabilities: list[str] | tuple[str, ...] = ("text", "tools"),
    capability_overrides: dict[str, bool] | None = None,
    context_window: int | None = 32768,
    creator_id: int = 1,
    add_provider: bool = True,
) -> ModelCatalog:
    """在测试库中快速写入 ProviderConnection + ModelCatalog。"""
    if add_provider:
        db.add(
            ProviderConnection(
                id=provider_id,
                name=provider_name,
                name_key=provider_name.lower(),
                kind="openai_chat",
                base_url="http://127.0.0.1:8000/v1",
                creator_id=creator_id,
                status=1,
                is_deleted=0,
            )
        )
    vcaps = list(verified_capabilities)
    model = ModelCatalog(
        id=model_id,
        provider_id=provider_id,
        external_id=external_id,
        display_name=display_name,
        verified_capabilities=vcaps,
        capability_overrides=dict(capability_overrides or {}),
        probe_status="verified" if vcaps else "idle",
        context_window=context_window,
        creator_id=creator_id,
        status=1,
        is_deleted=0,
    )
    db.add(model)
    return model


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
    """构造仅包含文本（及可选思考）的 Pydantic AI ModelResponse。"""
    parts: list[Any] = []
    if thinking is not None:
        parts.append(ThinkingPart(content=thinking, signature=thinking_signature))
    if text or not parts:
        parts.append(TextPart(content=text))
    return ModelResponse(
        parts=parts,
        usage=usage or RequestUsage(),
        model_name=model_name,
        finish_reason=finish_reason,
        provider_details=dict(provider_details) if provider_details is not None else None,
    )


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
    """构造携带一个或多个 ToolCallPart 的 ModelResponse。"""
    parts: list[Any] = []
    if thinking is not None:
        parts.append(ThinkingPart(content=thinking, signature=thinking_signature))
    if text:
        parts.append(TextPart(content=text))
    for idx, call in enumerate(calls):
        if isinstance(call, ToolCallPart):
            parts.append(call)
        else:
            parts.append(
                ToolCallPart(
                    tool_name=str(call["name"]),
                    args=call.get("args", {}),
                    tool_call_id=str(call.get("id", f"call-{idx + 1}")),
                )
            )
    return ModelResponse(
        parts=parts,
        usage=usage or RequestUsage(),
        model_name=model_name,
        finish_reason=finish_reason,
        provider_details=dict(provider_details) if provider_details is not None else None,
    )


def user_msg(content: str | Sequence[Any], *, instructions: str | None = None, metadata: dict[str, Any] | None = None) -> ModelRequest:
    """构造用户请求消息。"""
    return ModelRequest(parts=[UserPromptPart(content=content)], instructions=instructions, metadata=metadata)


def tool_return_msg(
    tool_call_id: str,
    tool_name: str,
    content: Any,
    *,
    outcome: Literal["success", "failed", "denied", "interrupted", "retried", "skipped"] = "success",
    metadata: dict[str, Any] | None = None,
) -> ModelRequest:
    """构造单条工具返回消息。"""
    return ModelRequest(
        parts=[
            ToolReturnPart(
                tool_name=tool_name,
                content=content,
                tool_call_id=tool_call_id,
                outcome=outcome,
                metadata=metadata,
            )
        ]
    )


def extract_user_texts(messages: Sequence[ModelMessage]) -> list[str]:
    """提取消息历史中所有 UserPromptPart 的文本内容。"""
    texts: list[str] = []
    for msg in messages:
        if isinstance(msg, ModelRequest):
            for part in msg.parts:
                if isinstance(part, UserPromptPart):
                    if isinstance(part.content, str):
                        texts.append(part.content)
                    else:
                        texts.append(" ".join(str(item) for item in part.content))
    return texts


def extract_tool_returns(messages: Sequence[ModelMessage]) -> list[ToolReturnPart]:
    """按顺序提取消息历史中所有 ToolReturnPart。"""
    returns: list[ToolReturnPart] = []
    for msg in messages:
        if isinstance(msg, ModelRequest):
            for part in msg.parts:
                if isinstance(part, ToolReturnPart):
                    returns.append(part)
    return returns


def extract_all_text(messages: Sequence[ModelMessage]) -> str:
    """将消息列表中的所有可读文本（含 instructions、用户、助手文本、工具返回）拼接为字符串便于断言。"""
    chunks: list[str] = []
    for msg in messages:
        if isinstance(msg, ModelRequest):
            if msg.instructions:
                chunks.append(msg.instructions)
            for part in msg.parts:
                if isinstance(part, UserPromptPart):
                    chunks.append(part.content if isinstance(part.content, str) else " ".join(str(x) for x in part.content))
                elif isinstance(part, ToolReturnPart):
                    chunks.append(str(part.content))
                elif hasattr(part, "content"):
                    chunks.append(str(part.content))
        elif isinstance(msg, ModelResponse):
            for part in msg.parts:
                if isinstance(part, TextPart):
                    chunks.append(part.content)
    return "\n".join(chunks)


@dataclass(frozen=True, slots=True)
class StreamEventChunk:
    """用于在自定义流式脚本中按分片输出文本、思考、工具调用、用量或触发异常。"""

    text: str | None = None
    thinking: str | None = None
    thinking_signature: str | None = None
    tool_call: ToolCallPart | None = None
    usage: RequestUsage | None = None
    provider_details: dict[str, Any] | None = None
    finish_reason: FinishReason | None = None
    error: BaseException | None = None


ScriptedReply = (
    ModelResponse
    | BaseException
    | Callable[[list[ModelMessage], ModelSettings | None, ModelRequestParameters], ModelResponse | Awaitable[ModelResponse]]
)
StreamFactory = Callable[
    [list[ModelMessage], ModelSettings | None, ModelRequestParameters],
    AsyncIterator[StreamEventChunk],
]


@dataclass
class _ScriptedResponseStream(StreamedResponse):
    """基于预置 ModelResponse 发出标准 Pydantic AI 流式事件。"""

    _response: ModelResponse
    _model_name: str
    _timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def __post_init__(self) -> None:
        self._usage = self._response.usage
        self.provider_details = dict(self._response.provider_details) if self._response.provider_details is not None else None
        self.provider_response_id = self._response.provider_response_id
        self.finish_reason = self._response.finish_reason

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        for idx, part in enumerate(self._response.parts):
            if isinstance(part, ThinkingPart):
                for event in self._parts_manager.handle_thinking_delta(
                    vendor_part_id=f"thinking-{idx}",
                    content=part.content,
                    signature=part.signature,
                ):
                    yield event
            elif isinstance(part, TextPart):
                if part.content:
                    for event in self._parts_manager.handle_text_delta(
                        vendor_part_id=f"text-{idx}",
                        content=part.content,
                    ):
                        yield event
                elif len(self._response.parts) == 1:
                    yield self._parts_manager.handle_part(vendor_part_id=f"text-{idx}", part=part)
            else:
                yield self._parts_manager.handle_part(vendor_part_id=f"part-{idx}", part=part)

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def provider_name(self) -> str | None:
        return "scripted"

    @property
    def provider_url(self) -> str | None:
        return None

    @property
    def timestamp(self) -> datetime:
        return self._timestamp


@dataclass
class _CustomChunkStream(StreamedResponse):
    """基于异步分片生成器发出增量事件，支持中途抛错与挂起模拟。"""

    _chunks: AsyncIterator[StreamEventChunk]
    _model_name: str
    _timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        tool_idx = 0
        async for chunk in self._chunks:
            if chunk.thinking is not None:
                for event in self._parts_manager.handle_thinking_delta(
                    vendor_part_id="thinking",
                    content=chunk.thinking,
                    signature=chunk.thinking_signature,
                ):
                    yield event
            if chunk.text is not None:
                for event in self._parts_manager.handle_text_delta(
                    vendor_part_id="text",
                    content=chunk.text,
                ):
                    yield event
            if chunk.tool_call is not None:
                tool_idx += 1
                yield self._parts_manager.handle_part(vendor_part_id=f"tool-{tool_idx}", part=chunk.tool_call)
            if chunk.usage is not None:
                self._usage = chunk.usage
            if chunk.provider_details is not None:
                self.provider_details = dict(chunk.provider_details)
            if chunk.finish_reason is not None:
                self.finish_reason = chunk.finish_reason
            if chunk.error is not None:
                raise chunk.error

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def provider_name(self) -> str | None:
        return "scripted"

    @property
    def provider_url(self) -> str | None:
        return None

    @property
    def timestamp(self) -> datetime:
        return self._timestamp


class ScriptedChatModel(Model):
    """原生 Pydantic AI 脚本化测试模型，支持非流式、流式、工具观测与故障注入。"""

    def __init__(
        self,
        responses: Sequence[ScriptedReply] = (),
        *,
        handler: Callable[[list[ModelMessage], ModelSettings | None, ModelRequestParameters], ModelResponse | Awaitable[ModelResponse]]
        | None = None,
        stream_factory: StreamFactory | None = None,
        fail_on_call: int | None = None,
        fail_exc: BaseException | None = None,
        model_name: str = "scripted-model",
    ) -> None:
        super().__init__()
        self._responses = list(responses)
        self._cursor = 0
        self._handler = handler
        self._stream_factory = stream_factory
        self._model_name = model_name
        self.fail_on_call = fail_on_call
        self.fail_exc = fail_exc
        self.seen_messages: list[list[ModelMessage]] = []
        self.seen_params: list[ModelRequestParameters] = []
        self.seen_settings: list[ModelSettings | None] = []
        self.bound_tool_names: list[list[str]] = []

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def system(self) -> str:
        return "scripted"

    def _record_call(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> None:
        self.seen_messages.append(list(messages))
        self.seen_settings.append(model_settings)
        self.seen_params.append(model_request_parameters)
        self.bound_tool_names.append([tool.name for tool in model_request_parameters.function_tools])

    async def _next_response(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        call_no = len(self.seen_messages)
        if self.fail_on_call is not None and call_no == self.fail_on_call:
            raise self.fail_exc or RuntimeError("upstream stream dropped")
        if self._handler is not None:
            result = self._handler(messages, model_settings, model_request_parameters)
            if inspect.isawaitable(result):
                return await result
            return result
        if not self._responses:
            return ai_text("")
        idx = min(self._cursor, len(self._responses) - 1)
        self._cursor += 1
        item = self._responses[idx]
        if isinstance(item, BaseException):
            raise item
        if callable(item):
            result = item(messages, model_settings, model_request_parameters)
            if inspect.isawaitable(result):
                return await result
            return result
        return item

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        self._record_call(messages, model_settings, model_request_parameters)
        return await self._next_response(messages, model_settings, model_request_parameters)

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: Any = None,
    ) -> AsyncIterator[StreamedResponse]:
        del run_context
        self._record_call(messages, model_settings, model_request_parameters)
        if self._stream_factory is not None:
            call_no = len(self.seen_messages)
            if self.fail_on_call is not None and call_no == self.fail_on_call:
                raise self.fail_exc or RuntimeError("upstream stream dropped")
            yield _CustomChunkStream(
                model_request_parameters=model_request_parameters,
                _chunks=self._stream_factory(messages, model_settings, model_request_parameters),
                _model_name=self._model_name,
            )
            return
        response = await self._next_response(messages, model_settings, model_request_parameters)
        yield _ScriptedResponseStream(
            model_request_parameters=model_request_parameters,
            _response=response,
            _model_name=response.model_name or self._model_name,
        )


ResilientScriptedChatModel = ScriptedChatModel


class SessionModel(ScriptedChatModel):
    """记录输入文本与工具返回内容的会话测试模型。"""

    seen_inputs: ClassVar[list[str]] = []
    seen_tool_results: ClassVar[list[str]] = []

    def _record_call(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> None:
        super()._record_call(messages, model_settings, model_request_parameters)
        self.seen_inputs.extend(extract_user_texts(messages))
        self.seen_tool_results.extend(str(part.content) for part in extract_tool_returns(messages))


class FailingSessionModel(SessionModel):
    """模拟模型在执行阶段抛出上游不可用异常。"""

    async def _next_response(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        del messages, model_settings, model_request_parameters
        raise RuntimeError("model unavailable")


def make_test_bound_tool(
    name: str,
    handler: Callable[..., Awaitable[Any]],
    *,
    description: str = "测试工具",
    args_model: type[BaseModel] | None = None,
    parameters_json_schema: dict[str, Any] | None = None,
    requires_approval: bool = False,
    effect: Any = None,
    recovery: Any = None,
    policy_verified: bool = True,
    control_plane: bool = False,
):
    """构造领域原生 BoundTool 供测试注入，零第三方工具适配器依赖。"""
    from app.core.enums.tool import RecoveryPolicy, ToolEffect
    from app.services.tools.registry import ToolSpec, make_bound_tool

    tool_effect = effect if effect is not None else ToolEffect.READ
    tool_recovery = recovery if recovery is not None else RecoveryPolicy.SAFE

    async def _wrapped(ctx, args: dict[str, Any]):
        sig = inspect.signature(handler)
        if "ctx" in sig.parameters:
            return await handler(ctx, **args)
        return await handler(**args)

    schema = parameters_json_schema
    if schema is None:
        schema = args_model.model_json_schema() if args_model is not None else {"type": "object", "properties": {}}

    bound_holder: list[Any] = []
    spec = ToolSpec(
        name=name,
        factory=lambda _ctx: bound_holder[0],
        enabled=lambda _run: True,
        requires_approval=requires_approval,
        effect=tool_effect,
        recovery=tool_recovery,
        policy_verified=policy_verified,
        control_plane=control_plane,
    )
    bound = make_bound_tool(
        name=name,
        description=description,
        handler=_wrapped,
        spec=spec,
        args_model=args_model,
        parameters_json_schema=schema,
    )
    bound_holder.append(bound)
    return bound


def resolved_toolset(
    tools: Sequence[Any],
    *,
    interrupt_on: Mapping[str, bool] | None = None,
    deferred_tools: Mapping[str, Any] | None = None,
    aliases: Mapping[str, str] | None = None,
):
    """将一组 BoundTool 组装为标准 ResolvedToolset 供测试 resolve_tools 返回。"""
    from app.services.tools.registry import ResolvedToolset

    tool_list = list(tools)
    specs = {t.name: t.spec for t in tool_list}
    if deferred_tools:
        for name, dt in deferred_tools.items():
            specs.setdefault(name, dt.spec)
    approval_map = dict(interrupt_on) if interrupt_on is not None else {
        t.name: True for t in tool_list if getattr(t.spec, "requires_approval", False)
    }
    return ResolvedToolset(
        tools=tool_list,
        tool_specs=specs,
        interrupt_on=approval_map,
        deferred_tools=dict(deferred_tools or {}),
        aliases=dict(aliases or {}),
    )


async def complete_turn(client, headers, sessions, path, text, model=None, **options) -> str:
    """提交一轮会话消息并驱动 Harness 运行完成。"""
    from app.services.harness.engine import execute_text_run
    from tests.support.ag_ui import submit_agent_run

    response = await submit_agent_run(client, path, headers=headers, json=dict(input_text=text))
    assert response.status_code == 201
    run_id = response.json()["id"]
    run = await execute_text_run(
        sessions,
        run_id,
        model or ScriptedChatModel(responses=[ai_text("收到。")]),
        **options,
    )
    assert run.state == "completed", run.failure_code
    return run_id
