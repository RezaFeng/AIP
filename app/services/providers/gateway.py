# -*- coding: utf-8 -*-
"""基于官方 OpenAI AsyncOpenAI SDK 与 Pydantic AI Model 契约的极薄协议执行平面：Chat / Responses、Embedding、Rerank 与运行时 Fallback 链。"""

import asyncio
import base64
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
import json
import time
from types import EllipsisType
from typing import Any, TypeVar

import httpx
from loguru import logger
import openai
from pydantic import BaseModel
from pydantic_ai.direct import model_request
from pydantic_ai.messages import (
    BinaryContent,
    FinishReason,
    ImageUrl,
    ModelMessage,
    ModelRequest,
    ModelResponse,
    ModelResponsePart,
    ModelResponseStreamEvent,
    RetryFeedbackPart,
    RetryPromptPart,
    SystemPromptPart,
    TextPart,
    ThinkingPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestParameters, StreamedResponse
from pydantic_ai.output import OutputObjectDefinition
from pydantic_ai.profiles import ModelProfile
from pydantic_ai.settings import ModelSettings
from pydantic_ai.tools import RunContext, ToolDefinition
from pydantic_ai.usage import RequestUsage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelKind, ModelThinkingMode, ProviderKind, UpstreamRetryOperation
from app.core.lifespan import register_shutdown_hook, register_startup_hook
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.auth import ProviderHttpxAuth, RequestContext as RequestContext
from app.services.providers.client_pool import (
    TransportProfile,
    close_all_provider_clients,
    get_provider_client_pool,
)
from app.services.providers.dialects import (
    DialectProfile,
    ModelCircuitOpenError,
    ModelRetryWindowExpired,
    ProviderConnectionError,
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    StreamingThinkParser,
    apply_reasoning_history_policy,
    build_thinking_payload,
    is_model_context_overflow,
    resolve_dialect,
    split_inline_think_tags,
)
from app.services.providers.resilience import (
    RETRYABLE_HTTP_STATUSES,
    get_resilience_registry,
    retry_after_seconds,
    retry_delay_seconds as calculate_retry_delay_seconds,
)

ResultT = TypeVar("ResultT")
MODEL_RETRY_WINDOW_SECONDS = 30.0
_GATEWAY_STARTUP_HOOKS: dict[str, Callable[[], Awaitable[None]]] = {}
_GATEWAY_SHUTDOWN_HOOKS: dict[str, Callable[[], Awaitable[None]]] = {}

_FINISH_REASON_MAP: dict[str, FinishReason] = {
    "stop": "stop",
    "length": "length",
    "max_tokens": "length",
    "max_output_tokens": "length",
    "content_filter": "content_filter",
    "tool_calls": "tool_call",
    "function_call": "tool_call",
    "error": "error",
}


def register_gateway_startup_hook(name: str, hook: Callable[[], Awaitable[None]]) -> None:
    """注册网关启动恢复钩子（如重启后复位遗留探测状态），保持模块单向无环依赖。"""
    _GATEWAY_STARTUP_HOOKS[name] = hook


def register_gateway_shutdown_hook(name: str, hook: Callable[[], Awaitable[None]]) -> None:
    """注册网关附加清理钩子（如后台探测队列），保持模块单向无环依赖。"""
    _GATEWAY_SHUTDOWN_HOOKS[name] = hook


@dataclass(frozen=True, slots=True)
class ModelTarget:
    """单一可执行逻辑模型与上游协议通道绑定快照。"""

    model_id: int
    provider_id: int
    provider_kind: str
    base_url: str
    external_id: str
    auth_type: str
    model_kind: str = ModelKind.CHAT
    auth_config: Mapping[str, Any] = field(default_factory=dict)
    encrypted_credentials: str | None = None
    connect_timeout_seconds: int = 5
    first_token_timeout_seconds: int = 120
    stream_idle_timeout_seconds: int = 30
    max_concurrency: int | None = None
    context_window: int | None = None
    max_output_tokens: int | None = None
    embedding_dimensions: int | None = None
    dialect: DialectProfile = field(default_factory=DialectProfile)

    def transport_profile(self) -> TransportProfile:
        return TransportProfile(
            provider_id=self.provider_id,
            base_url=self.base_url,
            connect_timeout_seconds=self.connect_timeout_seconds,
            first_token_timeout_seconds=self.first_token_timeout_seconds,
            stream_idle_timeout_seconds=self.stream_idle_timeout_seconds,
        )

    def endpoint_url(self, path: str) -> str:
        base = self.base_url.rstrip("/")
        suffix = path if path.startswith("/") else f"/{path}"
        return f"{base}{suffix}"


@dataclass(frozen=True, slots=True)
class EmbeddingResult:
    embeddings: list[list[float]]
    dimensions: int | None
    input_tokens: int | None
    model_id: int
    provider_id: int
    latency_ms: int


@dataclass(frozen=True, slots=True)
class RerankItem:
    index: int
    score: float
    document: str | None = None


@dataclass(frozen=True, slots=True)
class RerankResult:
    results: list[RerankItem]
    input_tokens: int | None
    model_id: int
    provider_id: int
    latency_ms: int


@dataclass(frozen=True, slots=True)
class StructuredOutputResult:
    """统一结构化输出请求与校验结果。"""

    raw: ModelResponse
    parsed: Any
    parsing_error: Exception | None = None


def build_model_target(model: ModelCatalog, provider: ProviderConnection) -> ModelTarget:
    """将 ModelCatalog 与 ProviderConnection 组装为不可变执行目标。"""
    return ModelTarget(
        model_id=int(model.id or 0),
        provider_id=int(provider.id or 0),
        provider_kind=provider.kind or ProviderKind.OPENAI_CHAT,
        base_url=provider.base_url,
        external_id=model.external_id,
        auth_type=getattr(provider, "auth_type", "bearer"),
        model_kind=str(getattr(model, "model_kind", ModelKind.CHAT) or ModelKind.CHAT),
        auth_config=dict(getattr(provider, "auth_config", None) or {}),
        encrypted_credentials=provider.encrypted_credentials,
        connect_timeout_seconds=int(getattr(provider, "connect_timeout_seconds", 5) or 5),
        first_token_timeout_seconds=int(getattr(provider, "first_token_timeout_seconds", 120) or 120),
        stream_idle_timeout_seconds=int(getattr(provider, "stream_idle_timeout_seconds", 30) or 30),
        max_concurrency=getattr(provider, "max_concurrency", None),
        context_window=getattr(model, "context_window", None),
        max_output_tokens=getattr(model, "max_output_tokens", None),
        embedding_dimensions=getattr(model, "embedding_dimensions", None),
        dialect=resolve_dialect(getattr(model, "dialect_config", None)),
    )


async def resolve_model_targets(
    db: AsyncSession,
    primary_model_id: int,
    fallback_model_ids: Sequence[int] | None = None,
) -> list[ModelTarget]:
    """按 [primary, *fallback_model_ids] 顺序批量加载可用模型与通道目标，消除运行时 N+1 查询。"""
    ordered_ids: list[int] = []
    for raw_id in (primary_model_id, *(fallback_model_ids or ())):
        if isinstance(raw_id, int) and raw_id > 0 and raw_id not in ordered_ids:
            ordered_ids.append(raw_id)
    if not ordered_ids:
        return []
    rows = (
        await db.execute(
            select(ModelCatalog, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(
                ModelCatalog.id.in_(ordered_ids),
                ModelCatalog.is_deleted == 0,
                ModelCatalog.status == 1,
                ModelCatalog.model_kind == ModelKind.CHAT,
                ProviderConnection.is_deleted == 0,
                ProviderConnection.status == 1,
            )
        )
    ).all()
    by_id = {int(model.id): build_model_target(model, provider) for model, provider in rows}
    return [by_id[mid] for mid in ordered_ids if mid in by_id]


def _normalize_image_url_block(block: Mapping[str, Any]) -> dict[str, Any] | None:
    block_type = block.get("type")
    if block_type == "image_url" and isinstance(block.get("image_url"), Mapping):
        url = block["image_url"].get("url")
        if isinstance(url, str) and url:
            out: dict[str, Any] = {"url": url}
            detail = block["image_url"].get("detail")
            if isinstance(detail, str) and detail:
                out["detail"] = detail
            return {"type": "image_url", "image_url": out}
    if block_type == "image":
        url = block.get("url")
        if isinstance(url, str) and url:
            return {"type": "image_url", "image_url": {"url": url}}
        b64 = block.get("base64") or block.get("data")
        mime = block.get("mime_type") or "image/png"
        if isinstance(b64, str) and b64:
            return {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{b64}"}}
    return None


def _binary_content_to_chat_block(item: BinaryContent) -> tuple[dict[str, Any], bool]:
    media_type = str(item.media_type or "application/octet-stream")
    if media_type.startswith("image/"):
        encoded = base64.b64encode(item.data).decode("ascii")
        return {"type": "image_url", "image_url": {"url": f"data:{media_type};base64,{encoded}"}}, True
    if media_type.startswith("text/") or media_type in {"application/json", "application/xml"}:
        return {"type": "text", "text": item.data.decode("utf-8", errors="replace")}, False
    return {"type": "text", "text": f"[binary:{media_type}:{len(item.data)}B]"}, False


def _serialize_multimodal_content(content: Any) -> str | list[dict[str, Any]]:
    """无损序列化 UserPromptPart / ToolReturnPart 内容：保留 BinaryContent 与 ImageUrl 多模态图片块。"""
    if isinstance(content, str):
        return content
    if isinstance(content, BinaryContent):
        block, is_image = _binary_content_to_chat_block(content)
        return [block] if is_image else str(block.get("text", ""))
    if isinstance(content, ImageUrl):
        return [{"type": "image_url", "image_url": {"url": content.url}}]
    if isinstance(content, Sequence) and not isinstance(content, (bytes, bytearray)):
        parts: list[dict[str, Any]] = []
        has_image = False
        for item in content:
            if isinstance(item, str):
                parts.append({"type": "text", "text": item})
            elif isinstance(item, BinaryContent):
                block, is_image = _binary_content_to_chat_block(item)
                parts.append(block)
                has_image = has_image or is_image
            elif isinstance(item, ImageUrl):
                parts.append({"type": "image_url", "image_url": {"url": item.url}})
                has_image = True
            elif isinstance(item, Mapping):
                img = _normalize_image_url_block(item)
                if img is not None:
                    parts.append(img)
                    has_image = True
                elif item.get("type") == "text":
                    parts.append({"type": "text", "text": str(item.get("text", ""))})
                else:
                    parts.append({"type": "text", "text": json.dumps(dict(item), ensure_ascii=False, default=str)})
            else:
                parts.append({"type": "text", "text": str(item)})
        if has_image:
            return parts
        return "\n".join(part["text"] for part in parts if part.get("text"))
    if content is None:
        return ""
    if isinstance(content, Mapping):
        return json.dumps(dict(content), ensure_ascii=False, default=str)
    return json.dumps(content, ensure_ascii=False, default=str)


def _resolve_instructions_text(
    messages: Sequence[ModelMessage],
    model_request_parameters: ModelRequestParameters,
) -> str | None:
    """按 Pydantic AI 约定提取系统指令：优先读取 instruction_parts，回退到最新 ModelRequest.instructions。"""
    chunks: list[str] = []
    if model_request_parameters.instruction_parts:
        for part in model_request_parameters.instruction_parts:
            if part.content:
                chunks.append(part.content)
    else:
        for message in reversed(messages):
            if isinstance(message, ModelRequest) and message.instructions:
                chunks.append(message.instructions)
                break
        if model_request_parameters.prompted_output_instructions:
            chunks.append(model_request_parameters.prompted_output_instructions)
    return "\n\n".join(chunks) if chunks else None


def _serialize_chat_messages(
    messages: Sequence[ModelMessage],
    model_request_parameters: ModelRequestParameters,
) -> list[dict[str, Any]]:
    """将 Pydantic AI ModelMessage 序列映射为 OpenAI Chat Completions messages。"""
    output: list[dict[str, Any]] = []
    instructions = _resolve_instructions_text(messages, model_request_parameters)
    if instructions:
        output.append({"role": "system", "content": instructions})

    for message in messages:
        if isinstance(message, ModelRequest):
            for part in message.parts:
                if isinstance(part, SystemPromptPart):
                    output.append({"role": "system", "content": part.content})
                elif isinstance(part, UserPromptPart):
                    output.append({"role": "user", "content": _serialize_multimodal_content(part.content)})
                elif isinstance(part, ToolReturnPart):
                    output.append(
                        {
                            "role": "tool",
                            "tool_call_id": part.tool_call_id,
                            "content": _serialize_multimodal_content(part.content),
                        }
                    )
                elif isinstance(part, RetryPromptPart):
                    if part.tool_name and part.tool_call_id:
                        output.append(
                            {
                                "role": "tool",
                                "tool_call_id": part.tool_call_id,
                                "content": part.model_response(),
                            }
                        )
                    else:
                        output.append({"role": "user", "content": part.model_response()})
                elif isinstance(part, RetryFeedbackPart):
                    output.append({"role": "user", "content": part.model_response()})
        elif isinstance(message, ModelResponse):
            text_parts: list[str] = []
            reasoning_parts: list[str] = []
            tool_calls: list[dict[str, Any]] = []
            for idx, part in enumerate(message.parts):
                if isinstance(part, TextPart) and part.content:
                    text_parts.append(part.content)
                elif isinstance(part, ThinkingPart) and part.content:
                    reasoning_parts.append(part.content)
                elif isinstance(part, ToolCallPart):
                    tool_calls.append(
                        {
                            "id": str(part.tool_call_id or f"call_{idx}"),
                            "type": "function",
                            "function": {
                                "name": part.tool_name,
                                "arguments": part.args_as_json_str(),
                            },
                        }
                    )
            payload: dict[str, Any] = {"role": "assistant", "content": "".join(text_parts)}
            if reasoning_parts:
                payload["reasoning_content"] = "".join(reasoning_parts)
            if tool_calls:
                payload["tool_calls"] = tool_calls
                if not payload["content"]:
                    payload["content"] = None
            output.append(payload)
    return output


def _to_responses_parts(content: Any) -> str | list[dict[str, Any]]:
    normalized = _serialize_multimodal_content(content)
    if isinstance(normalized, str):
        return normalized
    converted: list[dict[str, Any]] = []
    for part in normalized:
        if part.get("type") == "image_url" and isinstance(part.get("image_url"), Mapping):
            item: dict[str, Any] = {"type": "input_image", "image_url": part["image_url"]["url"]}
            if part["image_url"].get("detail"):
                item["detail"] = part["image_url"]["detail"]
            converted.append(item)
        else:
            converted.append({"type": "input_text", "text": str(part.get("text", ""))})
    return converted


def _serialize_responses_input(
    messages: Sequence[ModelMessage],
    model_request_parameters: ModelRequestParameters,
) -> tuple[str | None, list[dict[str, Any]]]:
    """将 Pydantic AI ModelMessage 序列映射为 OpenAI Responses API 的 (instructions, input)。"""
    instruction_parts: list[str] = []
    top_instructions = _resolve_instructions_text(messages, model_request_parameters)
    if top_instructions:
        instruction_parts.append(top_instructions)

    input_items: list[dict[str, Any]] = []
    saw_non_system = False
    for message in messages:
        if isinstance(message, ModelRequest):
            for part in message.parts:
                if isinstance(part, SystemPromptPart):
                    if not saw_non_system:
                        if part.content:
                            instruction_parts.append(part.content)
                    else:
                        input_items.append({"role": "developer", "content": part.content})
                    continue
                saw_non_system = True
                if isinstance(part, UserPromptPart):
                    input_items.append({"role": "user", "content": _to_responses_parts(part.content)})
                elif isinstance(part, ToolReturnPart):
                    input_items.append(
                        {
                            "type": "function_call_output",
                            "call_id": part.tool_call_id,
                            "output": _to_responses_parts(part.content),
                        }
                    )
                elif isinstance(part, RetryPromptPart):
                    if part.tool_name and part.tool_call_id:
                        input_items.append(
                            {
                                "type": "function_call_output",
                                "call_id": part.tool_call_id,
                                "output": part.model_response(),
                            }
                        )
                    else:
                        input_items.append({"role": "user", "content": part.model_response()})
                elif isinstance(part, RetryFeedbackPart):
                    input_items.append({"role": "user", "content": part.model_response()})
        elif isinstance(message, ModelResponse):
            saw_non_system = True
            text_val = "".join(part.content for part in message.parts if isinstance(part, TextPart) and part.content)
            if text_val:
                input_items.append({"role": "assistant", "content": text_val})
            for idx, part in enumerate(message.tool_calls):
                input_items.append(
                    {
                        "type": "function_call",
                        "call_id": str(part.tool_call_id or f"call_{idx}"),
                        "name": part.tool_name,
                        "arguments": part.args_as_json_str(),
                    }
                )
    instructions = "\n\n".join(instruction_parts) if instruction_parts else None
    return instructions, input_items


def _map_finish_reason(raw_reason: str | None) -> FinishReason | None:
    if not raw_reason:
        return None
    return _FINISH_REASON_MAP.get(raw_reason.lower())


def _extract_usage(usage_raw: Any) -> tuple[RequestUsage, bool, bool, bool]:
    """解析上游 usage 字段，返回 (RequestUsage, usage_reported, cached_reported, reasoning_reported)。"""
    if usage_raw is None:
        return RequestUsage(), False, False, False
    if isinstance(usage_raw, BaseModel):
        usage_dict = usage_raw.model_dump()
    elif isinstance(usage_raw, Mapping):
        usage_dict = dict(usage_raw)
    else:
        return RequestUsage(), False, False, False

    prompt_tokens = usage_dict.get("prompt_tokens")
    if prompt_tokens is None:
        prompt_tokens = usage_dict.get("input_tokens")
    completion_tokens = usage_dict.get("completion_tokens")
    if completion_tokens is None:
        completion_tokens = usage_dict.get("output_tokens")
    total_tokens = usage_dict.get("total_tokens")
    if not (isinstance(prompt_tokens, int) and prompt_tokens >= 0):
        prompt_tokens = 0
    if not (isinstance(completion_tokens, int) and completion_tokens >= 0):
        completion_tokens = 0
    if not (isinstance(total_tokens, int) and total_tokens >= 0):
        total_tokens = prompt_tokens + completion_tokens

    prompt_details = usage_dict.get("prompt_tokens_details") or usage_dict.get("input_tokens_details") or {}
    cached_tokens = prompt_details.get("cached_tokens") if isinstance(prompt_details, Mapping) else None
    if cached_tokens is None:
        cached_tokens = usage_dict.get("prompt_cache_hit_tokens")
    completion_details = usage_dict.get("completion_tokens_details") or usage_dict.get("output_tokens_details") or {}
    reasoning_tokens = completion_details.get("reasoning_tokens") if isinstance(completion_details, Mapping) else None

    cached_reported = isinstance(cached_tokens, int) and cached_tokens >= 0
    reasoning_reported = isinstance(reasoning_tokens, int) and reasoning_tokens >= 0
    details: dict[str, int] = {}
    if total_tokens > prompt_tokens + completion_tokens:
        details["reported_total_tokens"] = total_tokens

    return (
        RequestUsage(
            input_tokens=prompt_tokens,
            output_tokens=completion_tokens,
            cache_read_tokens=int(cached_tokens) if cached_reported else 0,
            output_reasoning_tokens=int(reasoning_tokens) if reasoning_reported else 0,
            details=details,
        ),
        True,
        cached_reported,
        reasoning_reported,
    )


def reported_model_usage(response: ModelResponse) -> tuple[int | None, int | None, int | None]:
    """提取模型响应总 Token 与输入/输出 Token；上游省略 usage 时严格返回 (None, None, None)。"""
    usage = getattr(response, "usage", None)
    if not isinstance(usage, RequestUsage):
        return None, None, None
    meta = getattr(response, "provider_details", None) or {}
    usage_reported = meta.get("usage_reported")
    if usage_reported is False:
        return None, None, None
    reported_total = usage.details.get("reported_total_tokens") if isinstance(usage.details, Mapping) else None
    if usage_reported is None:
        has_nonzero = (
            usage.input_tokens > 0
            or usage.output_tokens > 0
            or (isinstance(reported_total, int) and reported_total > 0)
        )
        if not has_nonzero:
            return None, None, None
    combined = usage.input_tokens + usage.output_tokens
    total = max(reported_total, combined) if isinstance(reported_total, int) and reported_total >= 0 else combined
    return total, usage.input_tokens, usage.output_tokens


def reported_detailed_usage(response: ModelResponse) -> dict[str, Any]:
    """提取细粒度计量：total / input / output / cached_input / reasoning / ttft_ms / served_model_id / served_provider_id。"""
    total, input_tokens, output_tokens = reported_model_usage(response)
    usage = getattr(response, "usage", None)
    meta = getattr(response, "provider_details", None) or {}
    cached: int | None = None
    reasoning: int | None = None
    if isinstance(usage, RequestUsage):
        if usage.cache_read_tokens > 0 or meta.get("cached_input_tokens_reported"):
            cached = usage.cache_read_tokens
        if usage.output_reasoning_tokens > 0 or meta.get("reasoning_tokens_reported"):
            reasoning = usage.output_reasoning_tokens
    model_name = meta.get("model_name") if isinstance(meta.get("model_name"), str) else None
    if model_name is None and isinstance(getattr(response, "model_name", None), str):
        model_name = response.model_name
    return {
        "total_tokens": total,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cached_input_tokens": cached,
        "reasoning_tokens": reasoning,
        "ttft_ms": meta.get("ttft_ms") if type(meta.get("ttft_ms")) is int else None,
        "served_model_id": meta.get("served_model_id") if type(meta.get("served_model_id")) is int else None,
        "served_provider_id": meta.get("served_provider_id") if type(meta.get("served_provider_id")) is int else None,
        "model_name": model_name,
    }


def _convert_openai_error(exc: Exception, *, phase: str = "first_token") -> Exception:
    if isinstance(
        exc,
        (
            ProviderTimeoutError,
            ProviderConnectionError,
            ProviderStatusError,
            ProviderContextOverflowError,
            ModelCircuitOpenError,
        ),
    ):
        return exc
    if isinstance(exc, (openai.APITimeoutError, httpx.TimeoutException, TimeoutError)):
        return ProviderTimeoutError("模型上游响应超时", phase=phase)
    if isinstance(exc, (openai.APIConnectionError, httpx.RequestError)):
        return ProviderConnectionError("模型上游连接失败")
    if isinstance(exc, openai.APIStatusError):
        headers = dict(exc.response.headers) if exc.response is not None else {}
        err = ProviderStatusError(exc.status_code, body=exc.body, headers=headers)
        if is_model_context_overflow(err):
            overflow = ProviderContextOverflowError("模型上下文窗口已满")
            overflow.__cause__ = err
            return overflow
        return err
    if isinstance(exc, openai.APIError):
        body = getattr(exc, "body", None)
        status = getattr(exc, "status_code", None) or 502
        err = ProviderStatusError(int(status), body=body, message=str(exc) or "上游推理服务返回错误")
        if is_model_context_overflow(err):
            overflow = ProviderContextOverflowError("模型上下文窗口已满")
            overflow.__cause__ = err
            return overflow
        return err
    return exc


def _parse_error_response(response: httpx.Response) -> ProviderStatusError:
    body: Any = None
    try:
        body = response.json()
    except ValueError:
        body = response.text[:1024]
    err = ProviderStatusError(response.status_code, body=body, headers=dict(response.headers))
    if is_model_context_overflow(err):
        raise ProviderContextOverflowError("模型上下文窗口已满") from err
    return err


def _tool_def_to_openai_chat(tool_def: ToolDefinition) -> dict[str, Any]:
    fn: dict[str, Any] = {
        "name": tool_def.name,
        "parameters": dict(tool_def.parameters_json_schema or {"type": "object", "properties": {}}),
    }
    if tool_def.description:
        fn["description"] = tool_def.description
    if tool_def.strict is not None:
        fn["strict"] = tool_def.strict
    return {"type": "function", "function": fn}


def _to_responses_tool_spec(tool_def: dict[str, Any]) -> dict[str, Any]:
    if tool_def.get("type") == "function" and isinstance(tool_def.get("function"), Mapping):
        fn = tool_def["function"]
        out: dict[str, Any] = {
            "type": "function",
            "name": str(fn.get("name") or ""),
            "parameters": dict(fn.get("parameters") or {"type": "object", "properties": {}}),
        }
        if fn.get("description"):
            out["description"] = str(fn["description"])
        if "strict" in fn:
            out["strict"] = fn["strict"]
        return out
    return tool_def


def _to_responses_tool_choice(choice: Any) -> Any:
    if isinstance(choice, Mapping) and choice.get("type") == "function" and isinstance(choice.get("function"), Mapping):
        return {"type": "function", "name": str(choice["function"].get("name") or "")}
    return choice


def _parse_tool_calls_from_items(raw_calls: Sequence[tuple[str, str, Any]]) -> tuple[list[ToolCallPart], list[dict[str, Any]]]:
    valid: list[ToolCallPart] = []
    invalid: list[dict[str, Any]] = []
    for idx, (call_id, name, raw_args) in enumerate(raw_calls):
        cid = call_id or f"call_{idx}"
        if isinstance(raw_args, dict):
            valid.append(ToolCallPart(tool_name=name, args=raw_args, tool_call_id=cid))
            continue
        args_str = raw_args if isinstance(raw_args, str) else "{}"
        if not args_str.strip():
            valid.append(ToolCallPart(tool_name=name, args={}, tool_call_id=cid))
            continue
        try:
            parsed = json.loads(args_str)
            if isinstance(parsed, dict):
                valid.append(ToolCallPart(tool_name=name, args=parsed, tool_call_id=cid))
            else:
                invalid.append({"name": name, "args": args_str, "id": cid, "error": "工具参数必须为 JSON 对象"})
        except ValueError as exc:
            invalid.append({"name": name, "args": args_str, "id": cid, "error": str(exc)})
    return valid, invalid


def _collect_invalid_streamed_tool_calls(parts: Sequence[ModelResponsePart]) -> list[dict[str, Any]]:
    invalid: list[dict[str, Any]] = []
    for part in parts:
        if not isinstance(part, ToolCallPart):
            continue
        if isinstance(part.args, dict) or part.args is None:
            continue
        raw_str = str(part.args)
        if not raw_str.strip():
            continue
        try:
            parsed = json.loads(raw_str)
            if not isinstance(parsed, dict):
                invalid.append(
                    {"name": part.tool_name, "args": raw_str, "id": part.tool_call_id, "error": "工具参数必须为 JSON 对象"}
                )
        except ValueError as exc:
            invalid.append({"name": part.tool_name, "args": raw_str, "id": part.tool_call_id, "error": str(exc)})
    return invalid


def _attr_or_extra(obj: Any, name: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    val = getattr(obj, name, None)
    if val is not None:
        return val
    extra = getattr(obj, "model_extra", None)
    if isinstance(extra, Mapping):
        return extra.get(name, default)
    return default


def _has_larger_context_fallback(current: ModelTarget, remaining: Sequence[ModelTarget]) -> bool:
    return any(
        cand.context_window is not None
        and (current.context_window is None or cand.context_window > current.context_window)
        for cand in remaining
    )


def _safe_header_text(value: str | None) -> str | None:
    if not value:
        return None
    text = value.strip()
    if not text or len(text) > 512 or any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        return None
    return text


def _resolve_request_tools_and_choice(
    model_settings: Mapping[str, Any],
    model_request_parameters: ModelRequestParameters,
) -> tuple[list[dict[str, Any]], Any]:
    tool_defs = [*model_request_parameters.declared_function_tools, *model_request_parameters.output_tools]
    tools = [_tool_def_to_openai_chat(tool_def) for tool_def in tool_defs]
    tool_choice = model_settings.get("tool_choice")
    if tool_choice is None and tools and not model_request_parameters.allow_text_output:
        if len(tools) == 1 and model_request_parameters.output_tools:
            tool_choice = {"type": "function", "function": {"name": tools[0]["function"]["name"]}}
        else:
            tool_choice = "required"
    return tools, tool_choice


@dataclass(slots=True)
class _TargetSlotGuard:
    is_probe: bool
    slot_token: str | None
    succeeded: bool = False


@asynccontextmanager
async def _guarded_target_slot(
    target: ModelTarget,
    *,
    redis_enabled: bool,
    sync_redis: bool = True,
    lease_ttl_seconds: float | None = None,
) -> AsyncIterator[_TargetSlotGuard]:
    """统一执行模型半开熔断校验与供应商有界并发槽位准入，并在退出时归还资源。"""
    registry = get_resilience_registry()
    is_probe = await registry.check_circuit(
        target.model_id,
        redis_enabled=redis_enabled,
        sync_redis=sync_redis,
    )
    ttl = lease_ttl_seconds if lease_ttl_seconds is not None else float(
        target.first_token_timeout_seconds + target.stream_idle_timeout_seconds + 60
    )
    try:
        slot_token = await registry.acquire_concurrency_slot(
            target.provider_id,
            max_concurrency=target.max_concurrency,
            wait_timeout_seconds=min(float(target.first_token_timeout_seconds), 30.0),
            redis_enabled=redis_enabled,
            lease_ttl_seconds=ttl,
        )
    except BaseException:
        if is_probe:
            await registry.release_probe(target.model_id, redis_enabled=redis_enabled)
        raise

    guard = _TargetSlotGuard(is_probe=is_probe, slot_token=slot_token)
    try:
        yield guard
    finally:
        if not guard.succeeded and guard.is_probe:
            await registry.release_probe(target.model_id, redis_enabled=redis_enabled)
        await registry.release_concurrency_slot(
            target.provider_id,
            guard.slot_token,
            redis_enabled=redis_enabled,
        )


async def _handle_target_failure(
    exc: Exception,
    target: ModelTarget,
    remaining_targets: Sequence[ModelTarget],
    *,
    is_probe: bool,
    redis_enabled: bool,
    emitted_to_caller: bool = False,
) -> bool:
    """记录上游失败冷却并判定是否允许切换备选模型；400/422 等客户端请求错误立即抛出。"""
    if emitted_to_caller:
        return False
    registry = get_resilience_registry()
    if isinstance(exc, ProviderContextOverflowError):
        return _has_larger_context_fallback(target, remaining_targets)
    if isinstance(exc, ProviderStatusError):
        status = exc.status_code
        if status in RETRYABLE_HTTP_STATUSES:
            await registry.record_failure(
                target.model_id,
                status_code=status,
                retry_after=retry_after_seconds(exc.headers),
                is_probe=is_probe,
                redis_enabled=redis_enabled,
            )
            return bool(remaining_targets)
        if status in {401, 403, 404} and remaining_targets:
            await registry.open_cooldown(target.model_id, status, 30.0, redis_enabled=redis_enabled)
            return True
        return False
    if isinstance(exc, (ProviderConnectionError, ProviderTimeoutError)):
        await registry.record_failure(
            target.model_id,
            is_connection_or_timeout=True,
            is_probe=is_probe,
            redis_enabled=redis_enabled,
        )
        return bool(remaining_targets)
    return False


@dataclass
class GatewayStreamedResponse(StreamedResponse):
    """Pydantic AI StreamedResponse 实现：内置首包前备选链切换、双阶段超时与流式 <think> 解析。"""

    _gateway: "GatewayModel"
    _messages: list[ModelMessage]
    _model_settings: Mapping[str, Any]
    _candidates: list[ModelTarget]
    _model_name: str = field(init=False)
    _provider_url: str = field(init=False)
    _provider_name: str = field(init=False)
    _timestamp: datetime = field(default_factory=lambda: datetime.now(UTC), init=False)

    def __post_init__(self) -> None:
        primary = self._candidates[0]
        self._model_name = primary.external_id
        self._provider_url = primary.base_url
        self._provider_name = primary.provider_kind

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def provider_name(self) -> str:
        return self._provider_name

    @property
    def provider_url(self) -> str:
        return self._provider_url

    @property
    def timestamp(self) -> datetime:
        return self._timestamp

    async def aclose(self) -> None:
        if self._event_iterator is not None:
            close_fn = getattr(self._event_iterator, "aclose", None)
            if callable(close_fn):
                with suppress(Exception):
                    await close_fn()

    async def _stream_target(
        self,
        target: ModelTarget,
    ) -> AsyncIterator[tuple[bool, ModelResponseStreamEvent]]:
        """向单个目标发起流式请求，按事件逐片产出并更新 StreamedResponse 元数据。"""
        client = self._gateway.client_for_target(target)
        timeout = target.transport_profile().build_timeout()
        started = time.perf_counter()
        loop = asyncio.get_running_loop()
        first_token_deadline = loop.time() + float(target.first_token_timeout_seconds)
        received_any = False
        emitted_any = False
        ttft_ms: int | None = None
        think_parser = (
            StreamingThinkParser(
                target.dialect.think_open_tag,
                target.dialect.think_close_tag,
                initial_in_think=target.dialect.initial_in_think,
            )
            if target.dialect.parse_inline_think_tags
            else None
        )
        final_usage = RequestUsage()
        usage_reported = False
        cached_reported = False
        reasoning_reported = False
        final_raw_finish_reason: str | None = None
        served_model_name = target.external_id
        upstream_id = ""
        self._model_name = target.external_id
        self._provider_url = target.base_url
        self._provider_name = target.provider_kind

        if target.provider_kind == ProviderKind.OPENAI_RESPONSES:
            req_kwargs = self._gateway.build_responses_kwargs(
                target,
                self._messages,
                self._model_settings,
                self.model_request_parameters,
                stream=True,
            )
            try:
                stream = await client.responses.create(**req_kwargs, timeout=timeout)
            except Exception as exc:
                raise _convert_openai_error(exc, phase="first_token") from exc

            item_id_to_tool_idx: dict[str, int] = {}
            next_tool_idx = 0
            saw_tool_calls = False
            async with stream:
                stream_iter = stream.__aiter__()
                try:
                    async with asyncio.timeout(float(target.first_token_timeout_seconds)) as timeout_cm:
                        while True:
                            timeout_cm.reschedule(
                                loop.time() + float(target.stream_idle_timeout_seconds)
                                if received_any
                                else first_token_deadline
                            )
                            try:
                                event = await anext(stream_iter)
                            except StopAsyncIteration:
                                break
                            timeout_cm.reschedule(None)

                            ev_type = _attr_or_extra(event, "type", "")
                            content_delta = ""
                            reasoning_delta = ""
                            emitted_events: list[ModelResponseStreamEvent] = []

                            if ev_type == "response.output_text.delta":
                                raw_delta = _attr_or_extra(event, "delta") or ""
                                if isinstance(raw_delta, str) and raw_delta:
                                    if think_parser is not None:
                                        content_delta, reasoning_delta = think_parser.feed(raw_delta)
                                    else:
                                        content_delta = raw_delta
                            elif ev_type in {"response.reasoning_text.delta", "response.reasoning_summary_text.delta"}:
                                raw_r = _attr_or_extra(event, "delta") or ""
                                if isinstance(raw_r, str) and raw_r:
                                    reasoning_delta = raw_r
                            elif ev_type == "response.output_item.added":
                                item = _attr_or_extra(event, "item")
                                if _attr_or_extra(item, "type") == "function_call":
                                    saw_tool_calls = True
                                    item_id = str(_attr_or_extra(item, "id") or "")
                                    tool_idx = item_id_to_tool_idx.setdefault(item_id, next_tool_idx)
                                    if tool_idx == next_tool_idx:
                                        next_tool_idx += 1
                                    emitted_events.extend(
                                        self._parts_manager.handle_tool_call_delta_events(
                                            vendor_part_id=("tool", tool_idx),
                                            tool_name=str(_attr_or_extra(item, "name") or ""),
                                            args="",
                                            tool_call_id=str(_attr_or_extra(item, "call_id") or item_id),
                                        )
                                    )
                            elif ev_type == "response.function_call_arguments.delta":
                                item_id = str(_attr_or_extra(event, "item_id") or "")
                                tool_idx = item_id_to_tool_idx.get(item_id, 0)
                                arg_delta = _attr_or_extra(event, "delta") or ""
                                if isinstance(arg_delta, str) and arg_delta:
                                    emitted_events.extend(
                                        self._parts_manager.handle_tool_call_delta_events(
                                            vendor_part_id=("tool", tool_idx),
                                            tool_name=None,
                                            args=arg_delta,
                                            tool_call_id=None,
                                        )
                                    )
                            elif ev_type in {"response.completed", "response.incomplete"}:
                                resp_obj = _attr_or_extra(event, "response")
                                if resp_obj is not None:
                                    if _attr_or_extra(resp_obj, "model"):
                                        served_model_name = str(_attr_or_extra(resp_obj, "model"))
                                    if _attr_or_extra(resp_obj, "id"):
                                        upstream_id = str(_attr_or_extra(resp_obj, "id"))
                                    parsed_u, u_rep, c_rep, r_rep = _extract_usage(_attr_or_extra(resp_obj, "usage"))
                                    if u_rep:
                                        final_usage = parsed_u
                                        usage_reported = True
                                        cached_reported = c_rep
                                        reasoning_reported = r_rep
                                    inc = _attr_or_extra(resp_obj, "incomplete_details")
                                    inc_reason = _attr_or_extra(inc, "reason") if inc is not None else None
                                    if ev_type == "response.incomplete" and inc_reason == "max_output_tokens":
                                        final_raw_finish_reason = "length"
                                    else:
                                        final_raw_finish_reason = "tool_calls" if saw_tool_calls else "stop"
                                continue
                            elif ev_type == "response.failed":
                                resp_obj = _attr_or_extra(event, "response")
                                err_obj = _attr_or_extra(resp_obj, "error") if resp_obj is not None else None
                                err = ProviderStatusError(502, body={"error": err_obj}, message="Responses 流式执行失败")
                                if is_model_context_overflow(err):
                                    raise ProviderContextOverflowError("模型上下文窗口已满") from err
                                raise err
                            elif ev_type == "error":
                                err_body = {
                                    "error": {
                                        "code": _attr_or_extra(event, "code"),
                                        "message": _attr_or_extra(event, "message"),
                                    }
                                }
                                err = ProviderStatusError(
                                    502,
                                    body=err_body,
                                    message=str(_attr_or_extra(event, "message") or "Responses 流错误"),
                                )
                                if is_model_context_overflow(err):
                                    raise ProviderContextOverflowError("模型上下文窗口已满") from err
                                raise err
                            else:
                                continue

                            if reasoning_delta:
                                emitted_events.extend(
                                    self._parts_manager.handle_thinking_delta(
                                        vendor_part_id="reasoning",
                                        content=reasoning_delta,
                                    )
                                )
                            if content_delta:
                                emitted_events.extend(
                                    self._parts_manager.handle_text_delta(
                                        vendor_part_id="content",
                                        content=content_delta,
                                    )
                                )
                            if not emitted_events:
                                continue
                            if not received_any:
                                received_any = True
                                ttft_ms = round((time.perf_counter() - started) * 1000)
                            for part_ev in emitted_events:
                                emitted_any = True
                                yield emitted_any, part_ev
                except Exception as exc:
                    converted = _convert_openai_error(exc, phase="stream_idle" if received_any else "first_token")
                    if emitted_any:
                        with suppress(Exception):
                            setattr(converted, "_gateway_emitted_data", True)
                    raise converted from exc
        else:
            req_kwargs = self._gateway.build_chat_kwargs(
                target,
                self._messages,
                self._model_settings,
                self.model_request_parameters,
                stream=True,
            )
            try:
                stream = await client.chat.completions.create(**req_kwargs, timeout=timeout)
            except Exception as exc:
                raise _convert_openai_error(exc, phase="first_token") from exc

            async with stream:
                stream_iter = stream.__aiter__()
                try:
                    async with asyncio.timeout(float(target.first_token_timeout_seconds)) as timeout_cm:
                        while True:
                            timeout_cm.reschedule(
                                loop.time() + float(target.stream_idle_timeout_seconds)
                                if received_any
                                else first_token_deadline
                            )
                            try:
                                packet = await anext(stream_iter)
                            except StopAsyncIteration:
                                break
                            timeout_cm.reschedule(None)

                            pkt_error = _attr_or_extra(packet, "error")
                            if pkt_error is not None:
                                err = ProviderStatusError(502, body={"error": pkt_error}, message="上游推理流返回错误")
                                if is_model_context_overflow(err):
                                    raise ProviderContextOverflowError("模型上下文窗口已满") from err
                                raise err

                            pkt_model = _attr_or_extra(packet, "model")
                            if isinstance(pkt_model, str) and pkt_model:
                                served_model_name = pkt_model
                            pkt_id = _attr_or_extra(packet, "id")
                            if isinstance(pkt_id, str) and pkt_id:
                                upstream_id = pkt_id

                            parsed_u, u_rep, c_rep, r_rep = _extract_usage(_attr_or_extra(packet, "usage"))
                            if u_rep:
                                final_usage = parsed_u
                                usage_reported = True
                                cached_reported = c_rep
                                reasoning_reported = r_rep

                            choices = _attr_or_extra(packet, "choices") or ()
                            choice = choices[0] if choices else None
                            delta = _attr_or_extra(choice, "delta")
                            finish_reason = _attr_or_extra(choice, "finish_reason")
                            if isinstance(finish_reason, str) and finish_reason:
                                final_raw_finish_reason = finish_reason

                            raw_content = _attr_or_extra(delta, "content") or ""
                            raw_reasoning = (
                                _attr_or_extra(delta, "reasoning_content")
                                or _attr_or_extra(delta, "reasoning")
                                or ""
                            )
                            content_delta = ""
                            reasoning_delta = raw_reasoning if isinstance(raw_reasoning, str) else ""
                            if isinstance(raw_content, str) and raw_content:
                                if think_parser is not None and not reasoning_delta:
                                    content_delta, reasoning_delta = think_parser.feed(raw_content)
                                else:
                                    content_delta = raw_content

                            emitted_events = []
                            if reasoning_delta:
                                emitted_events.extend(
                                    self._parts_manager.handle_thinking_delta(
                                        vendor_part_id="reasoning",
                                        content=reasoning_delta,
                                    )
                                )
                            if content_delta:
                                emitted_events.extend(
                                    self._parts_manager.handle_text_delta(
                                        vendor_part_id="content",
                                        content=content_delta,
                                    )
                                )
                            for tc in _attr_or_extra(delta, "tool_calls") or ():
                                fn = _attr_or_extra(tc, "function")
                                tc_idx = _attr_or_extra(tc, "index")
                                emitted_events.extend(
                                    self._parts_manager.handle_tool_call_delta_events(
                                        vendor_part_id=("tool", tc_idx if tc_idx is not None else 0),
                                        tool_name=_attr_or_extra(fn, "name"),
                                        args=_attr_or_extra(fn, "arguments"),
                                        tool_call_id=_attr_or_extra(tc, "id"),
                                    )
                                )

                            if not received_any and (
                                emitted_events or u_rep or (isinstance(finish_reason, str) and finish_reason)
                            ):
                                received_any = True
                                ttft_ms = round((time.perf_counter() - started) * 1000)

                            for part_ev in emitted_events:
                                emitted_any = True
                                yield emitted_any, part_ev
                except Exception as exc:
                    converted = _convert_openai_error(exc, phase="stream_idle" if received_any else "first_token")
                    if emitted_any:
                        with suppress(Exception):
                            setattr(converted, "_gateway_emitted_data", True)
                    raise converted from exc

        rem_c, rem_r = think_parser.flush() if think_parser is not None else ("", "")
        if not received_any and (rem_c or rem_r or usage_reported or final_raw_finish_reason):
            received_any = True
            ttft_ms = round((time.perf_counter() - started) * 1000)
        if rem_r:
            for part_ev in self._parts_manager.handle_thinking_delta(vendor_part_id="reasoning", content=rem_r):
                emitted_any = True
                yield emitted_any, part_ev
        if rem_c:
            for part_ev in self._parts_manager.handle_text_delta(vendor_part_id="content", content=rem_c):
                emitted_any = True
                yield emitted_any, part_ev

        invalid_calls = _collect_invalid_streamed_tool_calls(self._parts_manager.get_parts())
        self._model_name = served_model_name
        self.provider_response_id = upstream_id or None
        self._usage = final_usage
        self.finish_reason = _map_finish_reason(final_raw_finish_reason)
        details: dict[str, Any] = {
            "model_name": served_model_name,
            "served_model_id": target.model_id,
            "served_provider_id": target.provider_id,
            "provider_id": target.provider_id,
            "usage_reported": usage_reported,
            "cached_input_tokens_reported": cached_reported,
            "reasoning_tokens_reported": reasoning_reported,
            "invalid_tool_calls": invalid_calls,
        }
        if ttft_ms is not None:
            details["ttft_ms"] = ttft_ms
        if final_raw_finish_reason:
            details["finish_reason"] = final_raw_finish_reason
        if upstream_id:
            details["upstream_id"] = upstream_id
        self.provider_details = details

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        registry = get_resilience_registry()
        last_error: Exception | None = None
        for idx, target in enumerate(self._candidates):
            remaining_targets = self._candidates[idx + 1 :]
            emitted_to_caller = False
            try:
                async with _guarded_target_slot(
                    target,
                    redis_enabled=self._gateway.redis_enabled,
                    sync_redis=False,
                ) as slot:
                    try:
                        async for emitted_flag, event in self._stream_target(target):
                            emitted_to_caller = emitted_to_caller or emitted_flag
                            yield event
                    except (
                        ProviderContextOverflowError,
                        ProviderStatusError,
                        ProviderConnectionError,
                        ProviderTimeoutError,
                    ) as exc:
                        last_error = exc
                        if await _handle_target_failure(
                            exc,
                            target,
                            remaining_targets,
                            is_probe=slot.is_probe,
                            redis_enabled=self._gateway.redis_enabled,
                            emitted_to_caller=emitted_to_caller,
                        ):
                            continue
                        if idx > 0:
                            with suppress(Exception):
                                setattr(exc, "_gateway_failed_over", True)
                        raise

                    slot.succeeded = True
                    ttft_val = (self.provider_details or {}).get("ttft_ms")
                    await registry.record_success(
                        target.model_id,
                        is_probe=slot.is_probe,
                        ttft_ms=float(ttft_val) if isinstance(ttft_val, (int, float)) else None,
                        redis_enabled=self._gateway.redis_enabled,
                    )
                    self._gateway.record_served_target(target)
                    return
            except ModelCircuitOpenError as exc:
                last_error = exc
                if remaining_targets and not emitted_to_caller:
                    continue
                if idx > 0:
                    with suppress(Exception):
                        setattr(exc, "_gateway_failed_over", True)
                raise

        if last_error is not None:
            if len(self._candidates) > 1:
                with suppress(Exception):
                    setattr(last_error, "_gateway_failed_over", True)
            raise last_error


class GatewayModel(Model):
    """基于官方 OpenAI AsyncOpenAI SDK 的 Pydantic AI Model：支持 Chat/Responses、有界并发排队、半开熔断与 Fallback 链。"""

    def __init__(
        self,
        *,
        model_name: str,
        targets: Sequence[ModelTarget],
        temperature: float | None = None,
        max_tokens: int | None = None,
        thinking_mode: str = ModelThinkingMode.AUTO,
        session_id: str | None = None,
        request_context: RequestContext | None = None,
        redis_enabled: bool = False,
        extra_body: Mapping[str, Any] | None = None,
    ) -> None:
        self._model_name = model_name
        self._targets = tuple(targets)
        self._temperature = temperature
        self._max_tokens = max_tokens
        self._thinking_mode = thinking_mode or ModelThinkingMode.AUTO
        self._session_id = session_id
        self._request_context = request_context
        self._redis_enabled = redis_enabled
        self._extra_body = dict(extra_body or {})
        self._last_served_model_id: int | None = None
        self._last_served_provider_id: int | None = None

        primary = self._targets[0] if self._targets else None
        dialect = primary.dialect if primary is not None else DialectProfile()
        default_mode = "native" if dialect.structured_output_mode == "json_schema" else "tool"
        profile = ModelProfile(
            supports_tools=True,
            supports_text_output=True,
            supports_json_schema_output=True,
            supports_json_object_output=True,
            supports_image_input=True,
            default_structured_output_mode=default_mode,
            thinking_tags=(dialect.think_open_tag, dialect.think_close_tag),
            context_window=primary.context_window if primary is not None else None,
        )
        default_settings: ModelSettings = {}
        if temperature is not None:
            default_settings["temperature"] = float(temperature)
        if max_tokens is not None:
            default_settings["max_tokens"] = int(max_tokens)
        super().__init__(settings=default_settings or None, profile=profile)

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def system(self) -> str:
        return "openai"

    @property
    def targets(self) -> tuple[ModelTarget, ...]:
        return self._targets

    @property
    def redis_enabled(self) -> bool:
        return self._redis_enabled

    @property
    def last_served_model_id(self) -> int | None:
        return self._last_served_model_id

    @property
    def last_served_provider_id(self) -> int | None:
        return self._last_served_provider_id

    def record_served_target(self, target: ModelTarget) -> None:
        self._last_served_model_id = target.model_id
        self._last_served_provider_id = target.provider_id

    def client_for_target(self, target: ModelTarget) -> openai.AsyncOpenAI:
        pool = get_provider_client_pool()
        signer = pool.get_signer(
            target.provider_id,
            target.auth_type,
            target.auth_config,
            target.encrypted_credentials,
        )
        return pool.get_openai_client(target.transport_profile(), signer, request_context=self._request_context)

    def build_chat_kwargs(
        self,
        target: ModelTarget,
        messages: Sequence[ModelMessage],
        model_settings: Mapping[str, Any],
        model_request_parameters: ModelRequestParameters,
        *,
        stream: bool,
    ) -> dict[str, Any]:
        raw_messages = _serialize_chat_messages(messages, model_request_parameters)
        cleaned_messages = apply_reasoning_history_policy(raw_messages, target.dialect.reasoning_history_policy)
        params: dict[str, Any] = {
            "model": target.external_id,
            "messages": cleaned_messages,
            "stream": stream,
        }
        extra_headers: dict[str, str] = {}
        if isinstance(model_settings.get("extra_headers"), Mapping):
            extra_headers.update({str(k): str(v) for k, v in model_settings["extra_headers"].items()})
        if stream:
            extra_headers["Accept"] = "text/event-stream"
            if target.dialect.supports_stream_usage:
                params["stream_options"] = {"include_usage": True}

        temperature = model_settings.get("temperature", self._temperature)
        if temperature is not None:
            params["temperature"] = float(temperature)
        max_tokens = model_settings.get("max_tokens", self._max_tokens)
        if max_tokens is not None:
            params["max_tokens"] = int(max_tokens)
        stop_sequences = model_settings.get("stop_sequences")
        if stop_sequences:
            params["stop"] = list(stop_sequences)

        tools, tool_choice = _resolve_request_tools_and_choice(model_settings, model_request_parameters)
        if tools:
            params["tools"] = tools
            if tool_choice is not None:
                params["tool_choice"] = tool_choice
            parallel = model_settings.get("parallel_tool_calls")
            if parallel is not None:
                params["parallel_tool_calls"] = bool(parallel)
            elif target.dialect.supports_parallel_tool_calls:
                params["parallel_tool_calls"] = True

        if model_request_parameters.output_mode == "native" and model_request_parameters.output_object is not None:
            obj = model_request_parameters.output_object
            params["response_format"] = {
                "type": "json_schema",
                "json_schema": {
                    "name": obj.name or "StructuredResponse",
                    "strict": True if obj.strict is None else bool(obj.strict),
                    "schema": dict(obj.json_schema),
                },
            }

        if self._session_id:
            params["user"] = self._session_id
            safe_sid = _safe_header_text(self._session_id)
            if safe_sid is not None:
                extra_headers["X-Session-Id"] = safe_sid
            if target.dialect.send_prompt_cache_key:
                params["prompt_cache_key"] = self._session_id
        if extra_headers:
            params["extra_headers"] = extra_headers

        extra: dict[str, Any] = {}
        thinking_patch = build_thinking_payload(target.dialect, self._thinking_mode)
        if "reasoning_effort" in thinking_patch:
            params["reasoning_effort"] = thinking_patch["reasoning_effort"]
        elif thinking_patch:
            extra.update(thinking_patch)
        if self._extra_body:
            extra.update(self._extra_body)
        if isinstance(model_settings.get("extra_body"), Mapping):
            extra.update(dict(model_settings["extra_body"]))
        if extra:
            params["extra_body"] = extra
        return params

    def build_responses_kwargs(
        self,
        target: ModelTarget,
        messages: Sequence[ModelMessage],
        model_settings: Mapping[str, Any],
        model_request_parameters: ModelRequestParameters,
        *,
        stream: bool,
    ) -> dict[str, Any]:
        instructions, input_items = _serialize_responses_input(messages, model_request_parameters)
        params: dict[str, Any] = {
            "model": target.external_id,
            "input": input_items,
            "stream": stream,
        }
        if instructions:
            params["instructions"] = instructions
        extra_headers: dict[str, str] = {}
        if isinstance(model_settings.get("extra_headers"), Mapping):
            extra_headers.update({str(k): str(v) for k, v in model_settings["extra_headers"].items()})
        if stream:
            extra_headers["Accept"] = "text/event-stream"

        temperature = model_settings.get("temperature", self._temperature)
        if temperature is not None:
            params["temperature"] = float(temperature)
        max_tokens = model_settings.get("max_tokens", self._max_tokens)
        if max_tokens is not None:
            params["max_output_tokens"] = int(max_tokens)

        tools, tool_choice = _resolve_request_tools_and_choice(model_settings, model_request_parameters)
        if tools:
            params["tools"] = [_to_responses_tool_spec(tool) for tool in tools]
            if tool_choice is not None:
                params["tool_choice"] = _to_responses_tool_choice(tool_choice)
            parallel = model_settings.get("parallel_tool_calls")
            if parallel is not None:
                params["parallel_tool_calls"] = bool(parallel)
            elif target.dialect.supports_parallel_tool_calls:
                params["parallel_tool_calls"] = True

        if model_request_parameters.output_mode == "native" and model_request_parameters.output_object is not None:
            obj = model_request_parameters.output_object
            params["text"] = {
                "format": {
                    "type": "json_schema",
                    "name": obj.name or "StructuredResponse",
                    "strict": True if obj.strict is None else bool(obj.strict),
                    "schema": dict(obj.json_schema),
                }
            }

        if self._session_id:
            params["user"] = self._session_id
            params["prompt_cache_key"] = self._session_id
            safe_sid = _safe_header_text(self._session_id)
            if safe_sid is not None:
                extra_headers["X-Session-Id"] = safe_sid
        if extra_headers:
            params["extra_headers"] = extra_headers

        thinking_patch = build_thinking_payload(target.dialect, self._thinking_mode)
        extra = dict(self._extra_body)
        if isinstance(model_settings.get("extra_body"), Mapping):
            extra.update(dict(model_settings["extra_body"]))
        if "reasoning_effort" in thinking_patch:
            params["reasoning"] = {"effort": thinking_patch["reasoning_effort"]}
        elif thinking_patch:
            extra.update(thinking_patch)
        if extra:
            params["extra_body"] = extra
        return params

    async def _ordered_candidates(self) -> list[ModelTarget]:
        if not self._targets:
            return []
        registry = get_resilience_registry()
        await registry.sync_cooldowns_from_redis(
            [target.model_id for target in self._targets],
            redis_enabled=self._redis_enabled,
        )
        if len(self._targets) <= 1:
            return list(self._targets)
        healthy: list[ModelTarget] = []
        cooling: list[ModelTarget] = []
        for target in self._targets:
            if registry.is_cooling(target.model_id):
                cooling.append(target)
            else:
                healthy.append(target)
        if healthy:
            return healthy
        cooling.sort(key=lambda t: registry.cooldown_remaining(t.model_id))
        return cooling

    async def _invoke_target_once(
        self,
        target: ModelTarget,
        messages: Sequence[ModelMessage],
        model_settings: Mapping[str, Any],
        model_request_parameters: ModelRequestParameters,
    ) -> tuple[ModelResponse, int]:
        client = self.client_for_target(target)
        timeout = target.transport_profile().build_timeout(read_seconds=float(target.first_token_timeout_seconds))
        started = time.perf_counter()

        if target.provider_kind == ProviderKind.OPENAI_RESPONSES:
            req_kwargs = self.build_responses_kwargs(
                target,
                messages,
                model_settings,
                model_request_parameters,
                stream=False,
            )
            try:
                resp = await client.responses.create(**req_kwargs, timeout=timeout)
            except Exception as exc:
                raise _convert_openai_error(exc, phase="first_token") from exc
            ttft_ms = round((time.perf_counter() - started) * 1000)

            text_parts: list[str] = []
            reasoning_parts: list[str] = []
            raw_calls: list[tuple[str, str, Any]] = []
            for item in getattr(resp, "output", None) or ():
                item_type = _attr_or_extra(item, "type")
                if item_type == "message":
                    for part in _attr_or_extra(item, "content", ()) or ():
                        if _attr_or_extra(part, "type") == "output_text":
                            txt = _attr_or_extra(part, "text", "")
                            if isinstance(txt, str) and txt:
                                text_parts.append(txt)
                elif item_type == "reasoning":
                    for part in _attr_or_extra(item, "content", ()) or ():
                        txt = _attr_or_extra(part, "text", "")
                        if isinstance(txt, str) and txt:
                            reasoning_parts.append(txt)
                    if not reasoning_parts:
                        for part in _attr_or_extra(item, "summary", ()) or ():
                            txt = _attr_or_extra(part, "text", "")
                            if isinstance(txt, str) and txt:
                                reasoning_parts.append(txt)
                elif item_type == "function_call":
                    raw_calls.append(
                        (
                            str(_attr_or_extra(item, "call_id") or _attr_or_extra(item, "id") or ""),
                            str(_attr_or_extra(item, "name") or ""),
                            _attr_or_extra(item, "arguments", "{}"),
                        )
                    )
            raw_content = "".join(text_parts)
            reasoning = "".join(reasoning_parts)
            if not reasoning and target.dialect.parse_inline_think_tags and raw_content:
                raw_content, reasoning = split_inline_think_tags(
                    raw_content,
                    open_tag=target.dialect.think_open_tag,
                    close_tag=target.dialect.think_close_tag,
                )
            tool_calls, invalid_tool_calls = _parse_tool_calls_from_items(raw_calls)
            status_val = _attr_or_extra(resp, "status")
            inc = _attr_or_extra(resp, "incomplete_details")
            inc_reason = _attr_or_extra(inc, "reason") if inc is not None else None
            raw_finish_reason = (
                "length"
                if (status_val == "incomplete" and inc_reason == "max_output_tokens")
                else ("tool_calls" if tool_calls else "stop")
            )
            usage, usage_reported, cached_reported, reasoning_reported = _extract_usage(_attr_or_extra(resp, "usage"))
            served_model_name = str(_attr_or_extra(resp, "model") or target.external_id)
            upstream_id = str(_attr_or_extra(resp, "id") or "")
            parts: list[ModelResponsePart] = []
            if reasoning:
                parts.append(ThinkingPart(content=reasoning))
            if raw_content:
                parts.append(TextPart(content=raw_content))
            parts.extend(tool_calls)
            response = ModelResponse(
                parts=parts,
                usage=usage,
                model_name=served_model_name,
                provider_name=target.provider_kind,
                provider_url=target.base_url,
                provider_response_id=upstream_id or None,
                finish_reason=_map_finish_reason(raw_finish_reason),
                provider_details={
                    "finish_reason": raw_finish_reason,
                    "model_name": served_model_name,
                    "served_model_id": target.model_id,
                    "served_provider_id": target.provider_id,
                    "provider_id": target.provider_id,
                    "ttft_ms": ttft_ms,
                    "upstream_id": upstream_id,
                    "usage_reported": usage_reported,
                    "cached_input_tokens_reported": cached_reported,
                    "reasoning_tokens_reported": reasoning_reported,
                    "invalid_tool_calls": invalid_tool_calls,
                },
            )
            return response, ttft_ms

        req_kwargs = self.build_chat_kwargs(
            target,
            messages,
            model_settings,
            model_request_parameters,
            stream=False,
        )
        try:
            completion = await client.chat.completions.create(**req_kwargs, timeout=timeout)
        except Exception as exc:
            raise _convert_openai_error(exc, phase="first_token") from exc
        ttft_ms = round((time.perf_counter() - started) * 1000)

        choices = getattr(completion, "choices", None) or ()
        if not choices:
            raise ValueError("模型响应缺少 choices")
        choice = choices[0]
        msg_obj = _attr_or_extra(choice, "message")
        raw_content = _attr_or_extra(msg_obj, "content") or ""
        reasoning = _attr_or_extra(msg_obj, "reasoning_content") or _attr_or_extra(msg_obj, "reasoning") or ""
        if not reasoning and target.dialect.parse_inline_think_tags and isinstance(raw_content, str):
            raw_content, reasoning = split_inline_think_tags(
                raw_content,
                open_tag=target.dialect.think_open_tag,
                close_tag=target.dialect.think_close_tag,
            )
        raw_calls_list: list[tuple[str, str, Any]] = []
        for idx, tc in enumerate(_attr_or_extra(msg_obj, "tool_calls") or ()):
            fn = _attr_or_extra(tc, "function")
            raw_calls_list.append(
                (
                    str(_attr_or_extra(tc, "id") or f"call_{idx}"),
                    str(_attr_or_extra(fn, "name") or ""),
                    _attr_or_extra(fn, "arguments", "{}"),
                )
            )
        tool_calls, invalid_tool_calls = _parse_tool_calls_from_items(raw_calls_list)
        raw_finish_reason = _attr_or_extra(choice, "finish_reason")
        usage, usage_reported, cached_reported, reasoning_reported = _extract_usage(_attr_or_extra(completion, "usage"))
        served_model_name = str(_attr_or_extra(completion, "model") or target.external_id)
        upstream_id = str(_attr_or_extra(completion, "id") or "")
        parts = []
        if reasoning:
            parts.append(ThinkingPart(content=reasoning))
        if isinstance(raw_content, str) and raw_content:
            parts.append(TextPart(content=raw_content))
        parts.extend(tool_calls)
        response = ModelResponse(
            parts=parts,
            usage=usage,
            model_name=served_model_name,
            provider_name=target.provider_kind,
            provider_url=target.base_url,
            provider_response_id=upstream_id or None,
            finish_reason=_map_finish_reason(raw_finish_reason if isinstance(raw_finish_reason, str) else None),
            provider_details={
                "finish_reason": raw_finish_reason,
                "model_name": served_model_name,
                "served_model_id": target.model_id,
                "served_provider_id": target.provider_id,
                "provider_id": target.provider_id,
                "ttft_ms": ttft_ms,
                "upstream_id": upstream_id,
                "usage_reported": usage_reported,
                "cached_input_tokens_reported": cached_reported,
                "reasoning_tokens_reported": reasoning_reported,
                "invalid_tool_calls": invalid_tool_calls,
            },
        )
        return response, ttft_ms

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        prepared_settings, prepared_params = self.prepare_request(model_settings, model_request_parameters)
        settings_map: Mapping[str, Any] = prepared_settings or {}
        registry = get_resilience_registry()
        candidates = await self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")

        last_error: Exception | None = None
        for idx, target in enumerate(candidates):
            remaining_targets = candidates[idx + 1 :]
            try:
                async with _guarded_target_slot(target, redis_enabled=self._redis_enabled, sync_redis=False) as slot:
                    try:
                        response, ttft_ms = await self._invoke_target_once(
                            target,
                            messages,
                            settings_map,
                            prepared_params,
                        )
                    except (
                        ProviderContextOverflowError,
                        ProviderStatusError,
                        ProviderConnectionError,
                        ProviderTimeoutError,
                    ) as exc:
                        last_error = exc
                        if await _handle_target_failure(
                            exc,
                            target,
                            remaining_targets,
                            is_probe=slot.is_probe,
                            redis_enabled=self._redis_enabled,
                        ):
                            continue
                        if idx > 0:
                            with suppress(Exception):
                                setattr(exc, "_gateway_failed_over", True)
                        raise

                    slot.succeeded = True
                    await registry.record_success(
                        target.model_id,
                        is_probe=slot.is_probe,
                        ttft_ms=float(ttft_ms),
                        redis_enabled=self._redis_enabled,
                    )
                    self.record_served_target(target)
                    return response
            except ModelCircuitOpenError as exc:
                last_error = exc
                if remaining_targets:
                    continue
                if idx > 0:
                    with suppress(Exception):
                        setattr(exc, "_gateway_failed_over", True)
                raise

        assert last_error is not None
        if len(candidates) > 1:
            with suppress(Exception):
                setattr(last_error, "_gateway_failed_over", True)
        raise last_error

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: RunContext[Any] | None = None,
    ) -> AsyncIterator[StreamedResponse]:
        del run_context
        prepared_settings, prepared_params = self.prepare_request(model_settings, model_request_parameters)
        settings_map: Mapping[str, Any] = prepared_settings or {}
        candidates = await self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")

        streamed = GatewayStreamedResponse(
            model_request_parameters=prepared_params,
            _gateway=self,
            _messages=list(messages),
            _model_settings=settings_map,
            _candidates=candidates,
        )
        try:
            yield streamed
        finally:
            await streamed.aclose()


async def request_structured_output(
    model: Model,
    messages: Sequence[ModelMessage],
    schema: type[BaseModel] | dict[str, Any],
    *,
    model_settings: ModelSettings | None = None,
    method: str | None = None,
) -> StructuredOutputResult:
    """统一执行结构化输出请求与 Pydantic / JSON Schema 校验，兼容 json_schema 与 tool_calling 双模式。"""
    if isinstance(schema, type) and issubclass(schema, BaseModel):
        json_schema = schema.model_json_schema()
        schema_name = schema.__name__
        schema_desc = json_schema.get("description")
        validator_cls: type[BaseModel] | None = schema
    else:
        json_schema = dict(schema)
        schema_name = str(json_schema.get("title") or "StructuredResponse")
        schema_desc = json_schema.get("description")
        validator_cls = None

    if method is not None:
        resolved_method = method
    elif isinstance(model, GatewayModel) and model.targets:
        resolved_method = model.targets[0].dialect.structured_output_mode
    else:
        default_mode = model.profile.get("default_structured_output_mode", "tool")
        resolved_method = "json_schema" if default_mode == "native" else "tool_calling"

    use_native = resolved_method in {"json_schema", "native"}
    if use_native:
        request_params = ModelRequestParameters(
            output_mode="native",
            allow_text_output=True,
            output_object=OutputObjectDefinition(
                json_schema=json_schema,
                name=schema_name,
                description=str(schema_desc) if schema_desc else None,
                strict=True,
            ),
        )
    else:
        request_params = ModelRequestParameters(
            output_mode="tool",
            allow_text_output=False,
            output_tools=[
                ToolDefinition(
                    name=schema_name,
                    description=str(schema_desc or "按结构化模式返回结果"),
                    parameters_json_schema=json_schema,
                )
            ],
        )

    raw = await model_request(
        model,
        list(messages),
        model_settings=model_settings,
        model_request_parameters=request_params,
    )
    parsed: Any = None
    parsing_error: Exception | None = None
    try:
        if not use_native:
            matched = next((tc for tc in raw.tool_calls if tc.tool_name == schema_name), None)
            if matched is None and len(raw.tool_calls) == 1:
                matched = raw.tool_calls[0]
            if matched is None:
                raise ValueError("模型未返回结构化工具调用")
            data = matched.args_as_dict(raise_if_invalid=True)
        else:
            text = str(raw.text or "").strip()
            if not text:
                raise ValueError("模型未返回结构化 JSON 文本")
            if text.startswith("```"):
                lines = text.splitlines()
                text = "\n".join(lines[1:-1] if lines[-1].strip() == "```" else lines[1:]).strip()
            data = json.loads(text)
        parsed = validator_cls.model_validate(data) if validator_cls is not None else data
    except Exception as exc:
        parsing_error = exc
    return StructuredOutputResult(raw=raw, parsed=parsed, parsing_error=parsing_error)


def build_chat_model(
    model: ModelCatalog | None = None,
    provider: ProviderConnection | None = None,
    *,
    targets: Sequence[ModelTarget] | None = None,
    temperature: Decimal | float | None = None,
    max_output_tokens: int | None | EllipsisType = ...,
    thinking_mode: str | None = ModelThinkingMode.AUTO,
    session_id: str | None = None,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> Model:
    """构造基于官方 OpenAI SDK、有界并发排队、半开熔断与 Fallback 链的 Pydantic AI GatewayModel。"""
    if targets:
        resolved_targets = tuple(targets)
    elif (
        model is not None
        and provider is not None
        and model.provider_id == provider.id
        and model.status == 1
        and provider.status == 1
        and model.is_deleted == 0
        and provider.is_deleted == 0
    ):
        resolved_targets = (build_model_target(model, provider),)
    else:
        raise CustomException(status_code=409, custom_code=10005, detail="模型或推理通道不可用")
    if max_output_tokens is ...:
        max_output_tokens = None
    return GatewayModel(
        model_name=resolved_targets[0].external_id,
        targets=resolved_targets,
        temperature=float(temperature) if temperature is not None else None,
        max_tokens=max_output_tokens,
        thinking_mode=thinking_mode or ModelThinkingMode.AUTO,
        session_id=session_id,
        request_context=request_context,
        redis_enabled=redis_enabled,
    )


async def embed_texts(
    target: ModelTarget,
    texts: Sequence[str],
    *,
    dimensions: int | None = None,
    batch_size: int = 32,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> EmbeddingResult:
    """委托官方 OpenAI SDK 调用 /embeddings，自动分批并接入供应商并发排队与模型熔断。"""
    if not texts:
        return EmbeddingResult(
            embeddings=[],
            dimensions=dimensions,
            input_tokens=0,
            model_id=target.model_id,
            provider_id=target.provider_id,
            latency_ms=0,
        )
    registry = get_resilience_registry()
    started = time.perf_counter()
    resolved_dim = dimensions or target.embedding_dimensions
    batches = [list(texts[i : i + batch_size]) for i in range(0, len(texts), max(1, batch_size))]

    async with _guarded_target_slot(
        target,
        redis_enabled=redis_enabled,
        lease_ttl_seconds=float(target.first_token_timeout_seconds + 60),
    ) as slot:
        try:
            pool = get_provider_client_pool()
            signer = pool.get_signer(
                target.provider_id,
                target.auth_type,
                target.auth_config,
                target.encrypted_credentials,
            )
            client = pool.get_openai_client(target.transport_profile(), signer, request_context=request_context)
            all_vectors: list[list[float]] = []
            total_input = 0
            saw_usage = False
            for batch in batches:
                req_kwargs: dict[str, Any] = {"model": target.external_id, "input": batch}
                if resolved_dim is not None:
                    req_kwargs["dimensions"] = int(resolved_dim)
                try:
                    response = await client.embeddings.create(**req_kwargs)
                except Exception as exc:
                    raise _convert_openai_error(exc, phase="first_token") from exc
                items = getattr(response, "data", None)
                if not isinstance(items, list) or len(items) != len(batch):
                    raise ValueError("Embedding 响应向量数量不匹配")
                items_sorted = sorted(items, key=lambda item: int(_attr_or_extra(item, "index", 0)))
                for item in items_sorted:
                    vec = _attr_or_extra(item, "embedding")
                    if not isinstance(vec, list) or not vec:
                        raise ValueError("Embedding 向量格式无效")
                    all_vectors.append([float(v) for v in vec])
                usage, usage_reported, _, _ = _extract_usage(_attr_or_extra(response, "usage"))
                if usage_reported:
                    total_input += int(usage.input_tokens)
                    saw_usage = True
            slot.succeeded = True
            await registry.record_success(target.model_id, is_probe=slot.is_probe, redis_enabled=redis_enabled)
            actual_dim = len(all_vectors[0]) if all_vectors else resolved_dim
            return EmbeddingResult(
                embeddings=all_vectors,
                dimensions=actual_dim,
                input_tokens=total_input if saw_usage else None,
                model_id=target.model_id,
                provider_id=target.provider_id,
                latency_ms=round((time.perf_counter() - started) * 1000),
            )
        except (ProviderStatusError, ProviderConnectionError, ProviderTimeoutError) as exc:
            await _handle_target_failure(exc, target, (), is_probe=slot.is_probe, redis_enabled=redis_enabled)
            raise


async def rerank_documents(
    target: ModelTarget,
    query: str,
    documents: Sequence[str],
    *,
    top_n: int | None = None,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> RerankResult:
    """通过共享长连接池与 ProviderHttpxAuth 调用 /rerank 接口（兼容 vLLM / SGLang / TEI / Cohere）。"""
    if not documents:
        return RerankResult(
            results=[],
            input_tokens=0,
            model_id=target.model_id,
            provider_id=target.provider_id,
            latency_ms=0,
        )
    registry = get_resilience_registry()
    started = time.perf_counter()

    async with _guarded_target_slot(
        target,
        redis_enabled=redis_enabled,
        lease_ttl_seconds=float(target.first_token_timeout_seconds + 60),
    ) as slot:
        try:
            pool = get_provider_client_pool()
            client = pool.get_client(target.transport_profile())
            signer = pool.get_signer(
                target.provider_id,
                target.auth_type,
                target.auth_config,
                target.encrypted_credentials,
            )
            httpx_auth = ProviderHttpxAuth(signer, http_client=client, context=request_context)
            url = target.endpoint_url(target.dialect.rerank_path)
            payload: dict[str, Any] = {
                "model": target.external_id,
                "query": query,
                "documents": list(documents),
            }
            if top_n is not None:
                payload["top_n"] = int(top_n)
            try:
                response = await client.post(
                    url,
                    json=payload,
                    headers={"Accept": "application/json"},
                    auth=httpx_auth,
                )
            except httpx.TimeoutException as exc:
                raise ProviderTimeoutError("Rerank 请求超时", phase="first_token") from exc
            except httpx.RequestError as exc:
                raise ProviderConnectionError("Rerank 连接失败") from exc
            if response.status_code != 200:
                raise _parse_error_response(response)
            data = response.json()
            raw_list = data.get("results") if isinstance(data, dict) else data if isinstance(data, list) else None
            if not isinstance(raw_list, list):
                raise ValueError("Rerank 响应格式无效")
            parsed_items: list[RerankItem] = []
            for entry in raw_list:
                if not isinstance(entry, dict):
                    continue
                item_idx = int(entry.get("index", 0))
                score = float(entry.get("relevance_score", entry.get("score", 0.0)))
                doc_field = entry.get("document")
                doc_text = (
                    doc_field.get("text")
                    if isinstance(doc_field, dict)
                    else (doc_field if isinstance(doc_field, str) else None)
                )
                parsed_items.append(RerankItem(index=item_idx, score=score, document=doc_text))
            parsed_items.sort(key=lambda it: it.score, reverse=True)
            usage = data.get("usage") if isinstance(data, dict) else None
            in_tokens = (
                usage.get("total_tokens")
                if isinstance(usage, dict) and isinstance(usage.get("total_tokens"), int)
                else None
            )
            slot.succeeded = True
            await registry.record_success(target.model_id, is_probe=slot.is_probe, redis_enabled=redis_enabled)
            return RerankResult(
                results=parsed_items[:top_n] if top_n is not None else parsed_items,
                input_tokens=in_tokens,
                model_id=target.model_id,
                provider_id=target.provider_id,
                latency_ms=round((time.perf_counter() - started) * 1000),
            )
        except (ProviderStatusError, ProviderConnectionError, ProviderTimeoutError) as exc:
            await _handle_target_failure(exc, target, (), is_probe=slot.is_probe, redis_enabled=redis_enabled)
            raise


@asynccontextmanager
async def _retry_deadline(deadline: float | None):
    timeout = asyncio.timeout_at(deadline)
    try:
        async with timeout:
            yield
    except TimeoutError as exc:
        if timeout.expired():
            raise ModelRetryWindowExpired("模型重试窗口已到期") from exc
        raise


def model_retry_hint(exc: Exception) -> tuple[float, int | None] | None:
    """判断异常是否可在首包前安全重试，返回 (retry_after_seconds, status_code)。"""
    if getattr(exc, "_gateway_failed_over", False) or getattr(exc, "_gateway_emitted_data", False):
        return None
    current: BaseException | None = exc
    for _ in range(8):
        if isinstance(current, (ProviderTimeoutError, httpx.TimeoutException)):
            return None
        if isinstance(current, (ProviderConnectionError, httpx.ConnectError, httpx.RemoteProtocolError)):
            return 0.0, None
        if isinstance(current, ProviderStatusError):
            if (
                current.status_code not in RETRYABLE_HTTP_STATUSES
                or current.headers.get("x-should-retry", "").lower() == "false"
            ):
                return None
            return retry_after_seconds(current.headers), current.status_code
        status_code = getattr(current, "status_code", None)
        response = getattr(current, "response", None)
        if type(status_code) is int and response is not None:
            headers = getattr(response, "headers", None) or {}
            if status_code not in RETRYABLE_HTTP_STATUSES or str(headers.get("x-should-retry", "")).lower() == "false":
                return None
            return retry_after_seconds(headers), status_code
        if type(current).__name__ in {"APIConnectionError"}:
            return 0.0, None
        if current is None or current.__cause__ is None:
            break
        current = current.__cause__
    return None


async def invoke_with_provider_retry(
    invoke: Callable[[Callable[[], None]], Awaitable[ResultT]],
    sessions: async_sessionmaker[AsyncSession],
    *,
    deadline: float | None = None,
    operation: UpstreamRetryOperation = UpstreamRetryOperation.CHAT,
    max_retries: int = 1,
    retry_delay_seconds: float = 1.0,
    log_context: str = "",
    on_attempt_start: Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[None]] | None = None,
) -> ResultT:
    """无 DB 冷却热锁的通用首包前重试包装器：通过 mark_data_received 回调显式封禁半流重试。"""
    attempt = 1
    loop = asyncio.get_running_loop()
    retry_until = loop.time() + MODEL_RETRY_WINDOW_SECONDS

    while True:
        async with _retry_deadline(retry_until if attempt > 1 else None):
            if on_attempt_start is not None:
                async with sessions.begin() as db:
                    await on_attempt_start(db, operation)

            received_data = False

            def mark_data_received() -> None:
                nonlocal received_data
                received_data = True

            try:
                return await invoke(mark_data_received)
            except Exception as exc:
                fault = None if received_data else model_retry_hint(exc)
                if fault is None:
                    raise
                hint, _status = fault
                delay = max(hint, calculate_retry_delay_seconds(attempt, retry_delay_seconds))
                now = loop.time()
                retry_allowed = (
                    attempt <= max_retries
                    and now + delay < retry_until
                    and (deadline is None or hint == 0 or now + delay < deadline)
                )
                if not retry_allowed:
                    raise
                last_failure = exc
                logger.warning(
                    "模型响应前发生短暂故障 {} retry={} delay_seconds={:.3f} error_type={}",
                    log_context,
                    attempt,
                    delay,
                    type(exc).__name__,
                )

        if loop.time() + delay >= retry_until:
            raise last_failure
        await asyncio.sleep(delay)
        if loop.time() >= retry_until:
            raise last_failure
        attempt += 1


def register_provider_lifecycle() -> None:
    """向 FastAPI lifespan 注册网关启动恢复与优雅关闭钩子。"""
    register_startup_hook("provider_gateway", startup_provider_gateway)
    register_shutdown_hook("provider_gateway", shutdown_provider_gateway)


async def startup_provider_gateway() -> None:
    """应用启动完成后执行网关恢复钩子（如复位重启前遗留的排队/探测状态）。"""
    for hook in list(_GATEWAY_STARTUP_HOOKS.values()):
        with suppress(Exception):
            await hook()


async def shutdown_provider_gateway() -> None:
    """供 FastAPI 或独立 Worker 进程退出时停止后台探测队列并关闭全部推理连接池。"""
    for hook in list(_GATEWAY_SHUTDOWN_HOOKS.values()):
        with suppress(Exception):
            await hook()
    await close_all_provider_clients()
