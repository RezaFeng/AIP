# -*- coding: utf-8 -*-
"""基于官方 OpenAI AsyncOpenAI SDK 的极薄协议执行平面：Chat / Responses、Embedding、Rerank 与运行时 Fallback 链。"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from decimal import Decimal
import json
import time
from types import EllipsisType
from typing import Any, TypeVar
from uuid import uuid4

import httpx
from langchain_core.callbacks import AsyncCallbackHandler, AsyncCallbackManagerForLLMRun, CallbackManagerForLLMRun
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain_core.messages.tool import ToolCall, ToolCallChunk
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from langchain_core.runnables import Runnable, RunnableConfig
from langchain_core.runnables.config import (
    ensure_config,
    get_async_callback_manager_for_config,
    patch_config,
    set_config_context,
)
from langchain_core.tools import BaseTool
from langchain_core.utils.function_calling import convert_to_openai_tool
from loguru import logger
import openai
from pydantic import BaseModel, ConfigDict, PrivateAttr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelKind, ModelThinkingMode, ProviderKind, UpstreamRetryOperation
from app.core.enums.run import RunModelAttemptStatus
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
    classify_model_failure,
    is_model_context_overflow,
    public_reasoning_text,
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
    verify_ssl: bool = True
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
            verify_ssl=self.verify_ssl,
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
        verify_ssl=bool(getattr(provider, "verify_ssl", True)),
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


def _serialize_multimodal_tool_content(content: Any) -> str | list[dict[str, Any]]:
    """无损序列化 ToolMessage 内容：保留图片多模态块，不将 base64 image_url 序列化为纯文本 JSON 字符串。"""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[dict[str, Any]] = []
        has_image = False
        for item in content:
            if isinstance(item, str):
                parts.append({"type": "text", "text": item})
            elif isinstance(item, Mapping):
                img = _normalize_image_url_block(item)
                if img is not None:
                    parts.append(img)
                    has_image = True
                elif item.get("type") == "text":
                    parts.append({"type": "text", "text": str(item.get("text", ""))})
                else:
                    parts.append({"type": "text", "text": json.dumps(dict(item), ensure_ascii=False)})
            else:
                parts.append({"type": "text", "text": str(item)})
        if has_image:
            return parts
        return "\n".join(part["text"] for part in parts if part.get("text"))
    if content is None:
        return ""
    return json.dumps(content, ensure_ascii=False)


def _serialize_chat_message(message: BaseMessage) -> dict[str, Any]:
    if isinstance(message, SystemMessage):
        return {"role": "system", "content": message.content}
    if isinstance(message, HumanMessage):
        if isinstance(message.content, list):
            return {"role": "user", "content": _serialize_multimodal_tool_content(message.content)}
        return {"role": "user", "content": message.content}
    if isinstance(message, ToolMessage):
        return {
            "role": "tool",
            "tool_call_id": message.tool_call_id,
            "content": _serialize_multimodal_tool_content(message.content),
        }
    if isinstance(message, AIMessage):
        payload: dict[str, Any] = {"role": "assistant"}
        if isinstance(message.content, list):
            text_parts = [
                str(block.get("text", ""))
                for block in message.content
                if isinstance(block, dict) and block.get("type") == "text"
            ]
            payload["content"] = "".join(text_parts)
        else:
            payload["content"] = message.content if message.content is not None else ""
        reasoning = public_reasoning_text(message)
        if reasoning:
            payload["reasoning_content"] = reasoning
        if message.tool_calls:
            payload["tool_calls"] = [
                {
                    "id": str(tc.get("id") or f"call_{idx}"),
                    "type": "function",
                    "function": {
                        "name": str(tc.get("name") or ""),
                        "arguments": (
                            tc.get("args")
                            if isinstance(tc.get("args"), str)
                            else json.dumps(tc.get("args") or {}, ensure_ascii=False, sort_keys=True)
                        ),
                    },
                }
                for idx, tc in enumerate(message.tool_calls)
            ]
            if not payload["content"]:
                payload["content"] = None
        return payload
    return {"role": "user", "content": str(message.content)}


def _to_responses_parts(content: Any) -> str | list[dict[str, Any]]:
    normalized = _serialize_multimodal_tool_content(content)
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


def _serialize_responses_input(messages: Sequence[BaseMessage]) -> tuple[str | None, list[dict[str, Any]]]:
    """将 LangChain 消息序列映射为 OpenAI Responses API 的 (instructions, input)。"""
    instruction_parts: list[str] = []
    input_items: list[dict[str, Any]] = []
    saw_non_system = False
    for message in messages:
        if isinstance(message, SystemMessage):
            text = message.content if isinstance(message.content, str) else json.dumps(message.content, ensure_ascii=False)
            if not saw_non_system:
                if text:
                    instruction_parts.append(text)
            else:
                input_items.append({"role": "developer", "content": text})
            continue
        saw_non_system = True
        if isinstance(message, HumanMessage):
            input_items.append({"role": "user", "content": _to_responses_parts(message.content)})
        elif isinstance(message, ToolMessage):
            input_items.append(
                {
                    "type": "function_call_output",
                    "call_id": message.tool_call_id,
                    "output": _to_responses_parts(message.content),
                }
            )
        elif isinstance(message, AIMessage):
            if isinstance(message.content, list):
                text_val = "".join(
                    str(b.get("text", ""))
                    for b in message.content
                    if isinstance(b, dict) and b.get("type") == "text"
                )
            else:
                text_val = str(message.content or "")
            if text_val:
                input_items.append({"role": "assistant", "content": text_val})
            for idx, tc in enumerate(message.tool_calls or ()):
                input_items.append(
                    {
                        "type": "function_call",
                        "call_id": str(tc.get("id") or f"call_{idx}"),
                        "name": str(tc.get("name") or ""),
                        "arguments": (
                            tc.get("args")
                            if isinstance(tc.get("args"), str)
                            else json.dumps(tc.get("args") or {}, ensure_ascii=False, sort_keys=True)
                        ),
                    }
                )
        else:
            input_items.append({"role": "user", "content": str(message.content)})
    instructions = "\n\n".join(instruction_parts) if instruction_parts else None
    return instructions, input_items


def _extract_usage(usage_raw: Any) -> dict[str, Any] | None:
    if usage_raw is None:
        return None
    if isinstance(usage_raw, BaseModel):
        usage_dict = usage_raw.model_dump()
    elif isinstance(usage_raw, Mapping):
        usage_dict = dict(usage_raw)
    else:
        return None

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

    result: dict[str, Any] = {
        "input_tokens": prompt_tokens,
        "output_tokens": completion_tokens,
        "total_tokens": max(total_tokens, prompt_tokens + completion_tokens),
    }
    if isinstance(cached_tokens, int) and cached_tokens >= 0:
        result["input_token_details"] = {"cache_read": cached_tokens}
    if isinstance(reasoning_tokens, int) and reasoning_tokens >= 0:
        result["output_token_details"] = {"reasoning": reasoning_tokens}
    return result


def reported_model_usage(message: Any) -> tuple[int | None, int | None, int | None]:
    usage = getattr(message, "usage_metadata", None)
    if not isinstance(usage, dict):
        return None, None, None
    reported = usage.get("total_tokens")
    input_tokens = usage.get("input_tokens")
    output_tokens = usage.get("output_tokens")
    combined = (
        input_tokens + output_tokens
        if type(input_tokens) is int and input_tokens >= 0 and type(output_tokens) is int and output_tokens >= 0
        else None
    )
    total = None
    if type(reported) is int and reported >= 0:
        total = max(reported, combined) if combined is not None and combined >= 0 else reported
    elif combined is not None and combined >= 0:
        total = combined
    return total, input_tokens if combined is not None else None, output_tokens if combined is not None else None


def reported_detailed_usage(message: Any) -> dict[str, Any]:
    """提取细粒度计量：total / input / output / cached_input / reasoning / ttft_ms / served_model_id / served_provider_id。"""
    total, input_tokens, output_tokens = reported_model_usage(message)
    usage = getattr(message, "usage_metadata", None) or {}
    meta = getattr(message, "response_metadata", None) or {}
    in_details = usage.get("input_token_details") if isinstance(usage, dict) else None
    out_details = usage.get("output_token_details") if isinstance(usage, dict) else None
    cached = in_details.get("cache_read") if isinstance(in_details, dict) else None
    reasoning = out_details.get("reasoning") if isinstance(out_details, dict) else None
    return {
        "total_tokens": total,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cached_input_tokens": cached if type(cached) is int and cached >= 0 else None,
        "reasoning_tokens": reasoning if type(reasoning) is int and reasoning >= 0 else None,
        "ttft_ms": meta.get("ttft_ms") if type(meta.get("ttft_ms")) is int else None,
        "served_model_id": meta.get("served_model_id") if type(meta.get("served_model_id")) is int else None,
        "served_provider_id": meta.get("served_provider_id") if type(meta.get("served_provider_id")) is int else None,
        "model_name": meta.get("model_name") if isinstance(meta.get("model_name"), str) else None,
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


def _convert_tool_spec(tool: BaseTool | dict[str, Any]) -> dict[str, Any]:
    if isinstance(tool, dict) and tool.get("type") == "function" and isinstance(tool.get("function"), dict):
        return tool
    return convert_to_openai_tool(tool)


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


def _parse_tool_calls_from_items(raw_calls: Sequence[tuple[str, str, Any]]) -> tuple[list[ToolCall], list[dict[str, Any]]]:
    valid: list[ToolCall] = []
    invalid: list[dict[str, Any]] = []
    for idx, (call_id, name, raw_args) in enumerate(raw_calls):
        cid = call_id or f"call_{idx}"
        if isinstance(raw_args, dict):
            valid.append(ToolCall(name=name, args=raw_args, id=cid))
            continue
        args_str = raw_args if isinstance(raw_args, str) else "{}"
        if not args_str.strip():
            valid.append(ToolCall(name=name, args={}, id=cid))
            continue
        try:
            parsed = json.loads(args_str)
            if isinstance(parsed, dict):
                valid.append(ToolCall(name=name, args=parsed, id=cid))
            else:
                invalid.append({"name": name, "args": args_str, "id": cid, "error": "工具参数必须为 JSON 对象"})
        except ValueError as exc:
            invalid.append({"name": name, "args": args_str, "id": cid, "error": str(exc)})
    return valid, invalid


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
            registry.release_probe(target.model_id)
        raise

    guard = _TargetSlotGuard(is_probe=is_probe, slot_token=slot_token)
    try:
        yield guard
    finally:
        if not guard.succeeded and guard.is_probe:
            registry.release_probe(target.model_id)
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


class GatewayChatModel(BaseChatModel):
    """基于官方 OpenAI AsyncOpenAI SDK 的极薄 ChatModel 适配器，支持 Chat/Responses、有界并发排队、半开熔断与 Fallback 链。"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    model_name: str
    targets: tuple[ModelTarget, ...]
    temperature: float | None = None
    max_tokens: int | None = None
    thinking_mode: str = ModelThinkingMode.AUTO
    session_id: str | None = None
    request_context: RequestContext | None = None
    redis_enabled: bool = False
    bound_tools: tuple[dict[str, Any], ...] = ()
    tool_choice: Any = None
    response_format: dict[str, Any] | None = None
    extra_body: dict[str, Any] = field(default_factory=dict)

    _last_served_model_id: int | None = PrivateAttr(default=None)
    _last_served_provider_id: int | None = PrivateAttr(default=None)

    @property
    def _llm_type(self) -> str:
        return "ypoint-openai-gateway"

    def bind_tools(
        self,
        tools: Sequence[dict[str, Any] | type | Callable | BaseTool],
        *,
        tool_choice: Any = None,
        **kwargs: Any,
    ) -> Runnable:
        del kwargs
        formatted = tuple(_convert_tool_spec(tool) for tool in tools)
        return self.model_copy(update={"bound_tools": formatted, "tool_choice": tool_choice})

    def with_structured_output(
        self,
        schema: dict[str, Any] | type[BaseModel],
        *,
        method: str | None = None,
        include_raw: bool = False,
        **kwargs: Any,
    ) -> Runnable:
        del kwargs
        dialect = self.targets[0].dialect if self.targets else DialectProfile()
        resolved_method = method or dialect.structured_output_mode
        if isinstance(schema, type) and issubclass(schema, BaseModel):
            json_schema = schema.model_json_schema()
            schema_name = schema.__name__
            validator_cls: type[BaseModel] | None = schema
        else:
            json_schema = dict(schema)
            schema_name = str(json_schema.get("title") or "StructuredResponse")
            validator_cls = None

        if resolved_method == "json_schema":
            configured = self.model_copy(
                update={
                    "response_format": {
                        "type": "json_schema",
                        "json_schema": {
                            "name": schema_name,
                            "strict": True,
                            "schema": json_schema,
                        },
                    }
                }
            )
            return _StructuredOutputRunnable(configured, schema_name=schema_name, validator_cls=validator_cls, include_raw=include_raw, tool_mode=False)

        tool_def = {
            "type": "function",
            "function": {
                "name": schema_name,
                "description": str(json_schema.get("description") or "按结构化模式返回结果"),
                "parameters": json_schema,
            },
        }
        configured = self.model_copy(
            update={
                "bound_tools": (tool_def,),
                "tool_choice": {"type": "function", "function": {"name": schema_name}},
            }
        )
        return _StructuredOutputRunnable(configured, schema_name=schema_name, validator_cls=validator_cls, include_raw=include_raw, tool_mode=True)

    def _build_chat_kwargs(
        self,
        target: ModelTarget,
        messages: list[BaseMessage],
        *,
        stream: bool,
        stop: list[str] | None = None,
        kwargs: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        kw = dict(kwargs or {})
        raw_messages = [_serialize_chat_message(m) for m in messages]
        cleaned_messages = apply_reasoning_history_policy(raw_messages, target.dialect.reasoning_history_policy)
        params: dict[str, Any] = {
            "model": target.external_id,
            "messages": cleaned_messages,
            "stream": stream,
        }
        extra_headers: dict[str, str] = {}
        if stream:
            extra_headers["Accept"] = "text/event-stream"
            if target.dialect.supports_stream_usage:
                params["stream_options"] = {"include_usage": True}
        if self.temperature is not None:
            params["temperature"] = float(self.temperature)
        max_tokens = kw.get("max_tokens", self.max_tokens)
        if max_tokens is not None:
            params["max_tokens"] = int(max_tokens)
        if stop:
            params["stop"] = stop
        if self.bound_tools:
            params["tools"] = list(self.bound_tools)
            if self.tool_choice is not None:
                params["tool_choice"] = self.tool_choice
            if target.dialect.supports_parallel_tool_calls:
                params["parallel_tool_calls"] = True
        if self.response_format is not None:
            params["response_format"] = self.response_format
        if self.session_id:
            params["user"] = self.session_id
            safe_sid = _safe_header_text(self.session_id)
            if safe_sid is not None:
                extra_headers["X-Session-Id"] = safe_sid
            if target.dialect.send_prompt_cache_key:
                params["prompt_cache_key"] = self.session_id
        if extra_headers:
            params["extra_headers"] = extra_headers

        extra: dict[str, Any] = {}
        thinking_patch = build_thinking_payload(target.dialect, self.thinking_mode)
        if "reasoning_effort" in thinking_patch:
            params["reasoning_effort"] = thinking_patch["reasoning_effort"]
        elif thinking_patch:
            extra.update(thinking_patch)
        if self.extra_body:
            extra.update(self.extra_body)
        if extra:
            params["extra_body"] = extra
        return params

    def _build_responses_kwargs(
        self,
        target: ModelTarget,
        messages: list[BaseMessage],
        *,
        stream: bool,
        kwargs: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        kw = dict(kwargs or {})
        instructions, input_items = _serialize_responses_input(messages)
        params: dict[str, Any] = {
            "model": target.external_id,
            "input": input_items,
            "stream": stream,
        }
        if instructions:
            params["instructions"] = instructions
        extra_headers: dict[str, str] = {}
        if stream:
            extra_headers["Accept"] = "text/event-stream"
        if self.temperature is not None:
            params["temperature"] = float(self.temperature)
        max_tokens = kw.get("max_tokens", self.max_tokens)
        if max_tokens is not None:
            params["max_output_tokens"] = int(max_tokens)
        if self.bound_tools:
            params["tools"] = [_to_responses_tool_spec(tool) for tool in self.bound_tools]
            if self.tool_choice is not None:
                params["tool_choice"] = _to_responses_tool_choice(self.tool_choice)
            if target.dialect.supports_parallel_tool_calls:
                params["parallel_tool_calls"] = True
        if self.response_format is not None and self.response_format.get("type") == "json_schema":
            js = self.response_format.get("json_schema") or {}
            params["text"] = {
                "format": {
                    "type": "json_schema",
                    "name": str(js.get("name") or "StructuredResponse"),
                    "strict": bool(js.get("strict", True)),
                    "schema": dict(js.get("schema") or {}),
                }
            }
        if self.session_id:
            params["user"] = self.session_id
            params["prompt_cache_key"] = self.session_id
            safe_sid = _safe_header_text(self.session_id)
            if safe_sid is not None:
                extra_headers["X-Session-Id"] = safe_sid
        if extra_headers:
            params["extra_headers"] = extra_headers
        thinking_patch = build_thinking_payload(target.dialect, self.thinking_mode)
        if "reasoning_effort" in thinking_patch:
            params["reasoning"] = {"effort": thinking_patch["reasoning_effort"]}
        elif thinking_patch or self.extra_body:
            extra = dict(self.extra_body)
            if thinking_patch and "reasoning_effort" not in thinking_patch:
                extra.update(thinking_patch)
            if extra:
                params["extra_body"] = extra
        return params

    async def _ordered_candidates(self) -> list[ModelTarget]:
        if not self.targets:
            return []
        registry = get_resilience_registry()
        await registry.sync_cooldowns_from_redis(
            [target.model_id for target in self.targets],
            redis_enabled=self.redis_enabled,
        )
        if len(self.targets) <= 1:
            return list(self.targets)
        healthy: list[ModelTarget] = []
        cooling: list[ModelTarget] = []
        for target in self.targets:
            if registry.is_cooling(target.model_id):
                cooling.append(target)
            else:
                healthy.append(target)
        if healthy:
            return healthy
        cooling.sort(key=lambda t: registry.cooldown_remaining(t.model_id))
        return cooling

    def _client_for_target(self, target: ModelTarget) -> openai.AsyncOpenAI:
        pool = get_provider_client_pool()
        signer = pool.get_signer(
            target.provider_id,
            target.auth_type,
            target.auth_config,
            target.encrypted_credentials,
        )
        return pool.get_openai_client(target.transport_profile(), signer, request_context=self.request_context)

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        del messages, stop, run_manager, kwargs
        raise NotImplementedError("GatewayChatModel 仅支持异步调用（ainvoke / astream）")

    async def _invoke_target_once(
        self,
        target: ModelTarget,
        messages: list[BaseMessage],
        *,
        stop: list[str] | None = None,
        kwargs: Mapping[str, Any] | None = None,
    ) -> tuple[AIMessage, int, str | None]:
        client = self._client_for_target(target)
        timeout = target.transport_profile().build_timeout(read_seconds=float(target.first_token_timeout_seconds))
        started = time.perf_counter()

        if target.provider_kind == ProviderKind.OPENAI_RESPONSES:
            req_kwargs = self._build_responses_kwargs(target, messages, stream=False, kwargs=kwargs)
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
            finish_reason = "length" if (status_val == "incomplete" and inc_reason == "max_output_tokens") else ("tool_calls" if tool_calls else "stop")
            usage_meta = _extract_usage(_attr_or_extra(resp, "usage"))
            response_meta = {
                "finish_reason": finish_reason,
                "model_name": _attr_or_extra(resp, "model") or target.external_id,
                "served_model_id": target.model_id,
                "served_provider_id": target.provider_id,
                "provider_id": target.provider_id,
                "ttft_ms": ttft_ms,
                "upstream_id": str(_attr_or_extra(resp, "id") or ""),
            }
            ai_msg = AIMessage(
                content=raw_content,
                additional_kwargs={"reasoning_content": reasoning} if reasoning else {},
                response_metadata=response_meta,
                usage_metadata=usage_meta,
                tool_calls=tool_calls,
                invalid_tool_calls=invalid_tool_calls,
                id=f"lc_run--{uuid4()}",
            )
            return ai_msg, ttft_ms, finish_reason

        req_kwargs = self._build_chat_kwargs(target, messages, stream=False, stop=stop, kwargs=kwargs)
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
        finish_reason = _attr_or_extra(choice, "finish_reason")
        usage_meta = _extract_usage(_attr_or_extra(completion, "usage"))
        response_meta = {
            "finish_reason": finish_reason,
            "model_name": _attr_or_extra(completion, "model") or target.external_id,
            "served_model_id": target.model_id,
            "served_provider_id": target.provider_id,
            "provider_id": target.provider_id,
            "ttft_ms": ttft_ms,
            "upstream_id": str(_attr_or_extra(completion, "id") or ""),
        }
        ai_msg = AIMessage(
            content=raw_content,
            additional_kwargs={"reasoning_content": reasoning} if reasoning else {},
            response_metadata=response_meta,
            usage_metadata=usage_meta,
            tool_calls=tool_calls,
            invalid_tool_calls=invalid_tool_calls,
            id=f"lc_run--{uuid4()}",
        )
        return ai_msg, ttft_ms, finish_reason

    async def _agenerate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: AsyncCallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        registry = get_resilience_registry()
        candidates = await self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")

        last_error: Exception | None = None
        for idx, target in enumerate(candidates):
            remaining_targets = candidates[idx + 1 :]
            try:
                async with _guarded_target_slot(target, redis_enabled=self.redis_enabled, sync_redis=False) as slot:
                    try:
                        ai_message, ttft_ms, finish_reason = await self._invoke_target_once(
                            target,
                            messages,
                            stop=stop,
                            kwargs=kwargs,
                        )
                    except (ProviderContextOverflowError, ProviderStatusError, ProviderConnectionError, ProviderTimeoutError) as exc:
                        last_error = exc
                        if await _handle_target_failure(
                            exc,
                            target,
                            remaining_targets,
                            is_probe=slot.is_probe,
                            redis_enabled=self.redis_enabled,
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
                        redis_enabled=self.redis_enabled,
                    )
                    self._last_served_model_id = target.model_id
                    self._last_served_provider_id = target.provider_id
                    if run_manager is not None and ai_message.content:
                        await run_manager.on_llm_new_token(str(ai_message.content))
                    return ChatResult(
                        generations=[
                            ChatGeneration(
                                message=ai_message,
                                generation_info={"finish_reason": finish_reason} if finish_reason else None,
                            )
                        ]
                    )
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

    async def _stream_target_once(
        self,
        target: ModelTarget,
        messages: list[BaseMessage],
        *,
        stop: list[str] | None = None,
        run_manager: AsyncCallbackManagerForLLMRun | None = None,
        kwargs: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[tuple[bool, ChatGenerationChunk, int | None]]:
        """向单个目标发起流式请求并逐片产chunk：(received_any, chunk, ttft_ms)。仅末片携带元信息与 usage。"""
        client = self._client_for_target(target)
        timeout = target.transport_profile().build_timeout()
        started = time.perf_counter()
        loop = asyncio.get_running_loop()
        first_token_deadline = loop.time() + float(target.first_token_timeout_seconds)
        received_any = False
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
        stream_msg_id = f"lc_run--{uuid4()}"
        final_usage_meta: dict[str, Any] | None = None
        final_finish_reason: str | None = None
        served_model_name = target.external_id
        upstream_id = ""

        if target.provider_kind == ProviderKind.OPENAI_RESPONSES:
            req_kwargs = self._build_responses_kwargs(target, messages, stream=True, kwargs=kwargs)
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
                            tc_chunks: list[ToolCallChunk] = []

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
                                    tc_chunks.append(
                                        ToolCallChunk(
                                            name=str(_attr_or_extra(item, "name") or ""),
                                            args="",
                                            id=str(_attr_or_extra(item, "call_id") or item_id),
                                            index=tool_idx,
                                        )
                                    )
                            elif ev_type == "response.function_call_arguments.delta":
                                item_id = str(_attr_or_extra(event, "item_id") or "")
                                tool_idx = item_id_to_tool_idx.get(item_id, 0)
                                arg_delta = _attr_or_extra(event, "delta") or ""
                                if isinstance(arg_delta, str) and arg_delta:
                                    tc_chunks.append(ToolCallChunk(name=None, args=arg_delta, id=None, index=tool_idx))
                            elif ev_type in {"response.completed", "response.incomplete"}:
                                resp_obj = _attr_or_extra(event, "response")
                                if resp_obj is not None:
                                    if _attr_or_extra(resp_obj, "model"):
                                        served_model_name = str(_attr_or_extra(resp_obj, "model"))
                                    if _attr_or_extra(resp_obj, "id"):
                                        upstream_id = str(_attr_or_extra(resp_obj, "id"))
                                    parsed_usage = _extract_usage(_attr_or_extra(resp_obj, "usage"))
                                    if parsed_usage is not None:
                                        final_usage_meta = parsed_usage
                                    inc = _attr_or_extra(resp_obj, "incomplete_details")
                                    inc_reason = _attr_or_extra(inc, "reason") if inc is not None else None
                                    if ev_type == "response.incomplete" and inc_reason == "max_output_tokens":
                                        final_finish_reason = "length"
                                    else:
                                        final_finish_reason = "tool_calls" if saw_tool_calls else "stop"
                                continue
                            elif ev_type == "response.failed":
                                resp_obj = _attr_or_extra(event, "response")
                                err_obj = _attr_or_extra(resp_obj, "error") if resp_obj is not None else None
                                err = ProviderStatusError(502, body={"error": err_obj}, message="Responses 流式执行失败")
                                if is_model_context_overflow(err):
                                    raise ProviderContextOverflowError("模型上下文窗口已满") from err
                                raise err
                            elif ev_type == "error":
                                err_body = {"error": {"code": _attr_or_extra(event, "code"), "message": _attr_or_extra(event, "message")}}
                                err = ProviderStatusError(502, body=err_body, message=str(_attr_or_extra(event, "message") or "Responses 流错误"))
                                if is_model_context_overflow(err):
                                    raise ProviderContextOverflowError("模型上下文窗口已满") from err
                                raise err
                            else:
                                continue

                            if not (content_delta or reasoning_delta or tc_chunks):
                                continue
                            if not received_any:
                                received_any = True
                                ttft_ms = round((time.perf_counter() - started) * 1000)

                            gen_chunk = ChatGenerationChunk(
                                message=AIMessageChunk(
                                    content=content_delta,
                                    additional_kwargs={"reasoning_content": reasoning_delta} if reasoning_delta else {},
                                    tool_call_chunks=tc_chunks,
                                    response_metadata={},
                                    usage_metadata=None,
                                    id=stream_msg_id,
                                )
                            )
                            if run_manager is not None:
                                await run_manager.on_llm_new_token(content_delta, chunk=gen_chunk)
                            yield received_any, gen_chunk, ttft_ms
                except Exception as exc:
                    raise _convert_openai_error(exc, phase="stream_idle" if received_any else "first_token") from exc
        else:
            req_kwargs = self._build_chat_kwargs(target, messages, stream=True, stop=stop, kwargs=kwargs)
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

                            pkt_model = _attr_or_extra(packet, "model")
                            if isinstance(pkt_model, str) and pkt_model:
                                served_model_name = pkt_model
                            pkt_id = _attr_or_extra(packet, "id")
                            if isinstance(pkt_id, str) and pkt_id:
                                upstream_id = pkt_id

                            parsed_usage = _extract_usage(_attr_or_extra(packet, "usage"))
                            if parsed_usage is not None:
                                final_usage_meta = parsed_usage

                            choices = _attr_or_extra(packet, "choices") or ()
                            choice = choices[0] if choices else None
                            delta = _attr_or_extra(choice, "delta")
                            finish_reason = _attr_or_extra(choice, "finish_reason")
                            if isinstance(finish_reason, str) and finish_reason:
                                final_finish_reason = finish_reason

                            raw_content = _attr_or_extra(delta, "content") or ""
                            raw_reasoning = _attr_or_extra(delta, "reasoning_content") or _attr_or_extra(delta, "reasoning") or ""
                            content_delta = ""
                            reasoning_delta = raw_reasoning if isinstance(raw_reasoning, str) else ""
                            if isinstance(raw_content, str) and raw_content:
                                if think_parser is not None and not reasoning_delta:
                                    c_part, r_part = think_parser.feed(raw_content)
                                    content_delta = c_part
                                    reasoning_delta = r_part
                                else:
                                    content_delta = raw_content

                            tc_chunks = []
                            for tc in _attr_or_extra(delta, "tool_calls") or ():
                                fn = _attr_or_extra(tc, "function")
                                tc_chunks.append(
                                    ToolCallChunk(
                                        name=_attr_or_extra(fn, "name"),
                                        args=_attr_or_extra(fn, "arguments"),
                                        id=_attr_or_extra(tc, "id"),
                                        index=_attr_or_extra(tc, "index"),
                                    )
                                )

                            if not received_any and (content_delta or reasoning_delta or tc_chunks or parsed_usage or finish_reason):
                                received_any = True
                                ttft_ms = round((time.perf_counter() - started) * 1000)

                            if not (content_delta or reasoning_delta or tc_chunks):
                                continue

                            gen_chunk = ChatGenerationChunk(
                                message=AIMessageChunk(
                                    content=content_delta,
                                    additional_kwargs={"reasoning_content": reasoning_delta} if reasoning_delta else {},
                                    tool_call_chunks=tc_chunks,
                                    response_metadata={},
                                    usage_metadata=None,
                                    id=stream_msg_id,
                                )
                            )
                            if run_manager is not None:
                                await run_manager.on_llm_new_token(content_delta, chunk=gen_chunk)
                            yield received_any, gen_chunk, ttft_ms
                except Exception as exc:
                    raise _convert_openai_error(exc, phase="stream_idle" if received_any else "first_token") from exc

        rem_c, rem_r = think_parser.flush() if think_parser is not None else ("", "")
        if not received_any and (rem_c or rem_r or final_usage_meta or final_finish_reason):
            received_any = True
            ttft_ms = round((time.perf_counter() - started) * 1000)

        final_meta: dict[str, Any] = {
            "model_name": served_model_name,
            "served_model_id": target.model_id,
            "served_provider_id": target.provider_id,
            "provider_id": target.provider_id,
        }
        if ttft_ms is not None:
            final_meta["ttft_ms"] = ttft_ms
        if final_finish_reason:
            final_meta["finish_reason"] = final_finish_reason
        if upstream_id:
            final_meta["upstream_id"] = upstream_id

        final_chunk = ChatGenerationChunk(
            message=AIMessageChunk(
                content=rem_c,
                additional_kwargs={"reasoning_content": rem_r} if rem_r else {},
                response_metadata=final_meta,
                usage_metadata=final_usage_meta,
                id=stream_msg_id,
            ),
            generation_info={"finish_reason": final_finish_reason} if final_finish_reason else None,
        )
        if run_manager is not None and (rem_c or rem_r or final_usage_meta or final_finish_reason):
            await run_manager.on_llm_new_token(rem_c, chunk=final_chunk)
        yield received_any, final_chunk, ttft_ms

    async def _astream(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: AsyncCallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[ChatGenerationChunk]:
        registry = get_resilience_registry()
        candidates = await self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")

        last_error: Exception | None = None
        for idx, target in enumerate(candidates):
            remaining_targets = candidates[idx + 1 :]
            emitted_to_caller = False
            ttft_ms: int | None = None
            try:
                async with _guarded_target_slot(target, redis_enabled=self.redis_enabled, sync_redis=False) as slot:
                    try:
                        async for _recv, gen_chunk, chunk_ttft in self._stream_target_once(
                            target,
                            messages,
                            stop=stop,
                            run_manager=run_manager,
                            kwargs=kwargs,
                        ):
                            emitted_to_caller = True
                            if chunk_ttft is not None and ttft_ms is None:
                                ttft_ms = chunk_ttft
                            yield gen_chunk
                    except (ProviderContextOverflowError, ProviderStatusError, ProviderConnectionError, ProviderTimeoutError) as exc:
                        last_error = exc
                        if await _handle_target_failure(
                            exc,
                            target,
                            remaining_targets,
                            is_probe=slot.is_probe,
                            redis_enabled=self.redis_enabled,
                            emitted_to_caller=emitted_to_caller,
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
                        ttft_ms=float(ttft_ms) if ttft_ms is not None else None,
                        redis_enabled=self.redis_enabled,
                    )
                    self._last_served_model_id = target.model_id
                    self._last_served_provider_id = target.provider_id
                    return
            except ModelCircuitOpenError as exc:
                last_error = exc
                if remaining_targets:
                    continue
                if idx > 0:
                    with suppress(Exception):
                        setattr(exc, "_gateway_failed_over", True)
                raise

        if last_error is not None:
            if len(candidates) > 1:
                with suppress(Exception):
                    setattr(last_error, "_gateway_failed_over", True)
            raise last_error


class _StructuredOutputRunnable(Runnable):
    """兼容 LangChain with_structured_output(include_raw=True) 契约的轻量封装。"""

    def __init__(
        self,
        model: GatewayChatModel,
        *,
        schema_name: str,
        validator_cls: type[BaseModel] | None,
        include_raw: bool,
        tool_mode: bool,
    ) -> None:
        self._model = model
        self._schema_name = schema_name
        self._validator_cls = validator_cls
        self._include_raw = include_raw
        self._tool_mode = tool_mode

    def invoke(self, input: Any, config: RunnableConfig | None = None, **kwargs: Any) -> Any:
        del input, config, kwargs
        raise NotImplementedError("仅支持异步 ainvoke")

    async def ainvoke(self, input: Any, config: RunnableConfig | None = None, **kwargs: Any) -> Any:
        raw: AIMessage = await self._model.ainvoke(input, config=config, **kwargs)
        parsed: Any = None
        parsing_error: Exception | None = None
        try:
            if self._tool_mode:
                matched = next((tc for tc in raw.tool_calls if tc.get("name") == self._schema_name), None)
                if matched is None:
                    raise ValueError("模型未返回结构化工具调用")
                data = matched.get("args")
            else:
                text = str(raw.text).strip()
                if text.startswith("```"):
                    lines = text.splitlines()
                    text = "\n".join(lines[1:-1] if lines[-1].strip() == "```" else lines[1:]).strip()
                data = json.loads(text)
            parsed = self._validator_cls.model_validate(data) if self._validator_cls is not None else data
        except Exception as exc:
            parsing_error = exc
        if self._include_raw:
            return {"raw": raw, "parsed": parsed, "parsing_error": parsing_error}
        if parsing_error is not None:
            raise parsing_error
        return parsed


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
) -> BaseChatModel:
    """构造基于官方 OpenAI SDK、有界并发排队、半开熔断与 Fallback 链的 GatewayChatModel。"""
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
    return GatewayChatModel(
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
                usage = _extract_usage(_attr_or_extra(response, "usage"))
                if usage is not None:
                    total_input += int(usage["input_tokens"])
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
                doc_text = doc_field.get("text") if isinstance(doc_field, dict) else (doc_field if isinstance(doc_field, str) else None)
                parsed_items.append(RerankItem(index=item_idx, score=score, document=doc_text))
            parsed_items.sort(key=lambda it: it.score, reverse=True)
            usage = data.get("usage") if isinstance(data, dict) else None
            in_tokens = usage.get("total_tokens") if isinstance(usage, dict) and isinstance(usage.get("total_tokens"), int) else None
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
    if getattr(exc, "_gateway_failed_over", False):
        return None
    current: BaseException | None = exc
    for _ in range(8):
        if isinstance(current, (ProviderTimeoutError, httpx.TimeoutException)):
            return None
        if isinstance(current, (ProviderConnectionError, httpx.ConnectError, httpx.RemoteProtocolError)):
            return 0.0, None
        if isinstance(current, ProviderStatusError):
            if current.status_code not in RETRYABLE_HTTP_STATUSES or current.headers.get("x-should-retry", "").lower() == "false":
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


class ModelDataObserver(AsyncCallbackHandler):
    run_inline = True

    def __init__(self, record_response: Callable[[], Awaitable[None]]) -> None:
        self.received_data = False
        self.first_data_at: float | None = None
        self.record_response = record_response

    async def _received(self) -> None:
        if self.received_data:
            return
        self.received_data = True
        self.first_data_at = asyncio.get_running_loop().time()
        await self.record_response()

    async def on_llm_new_token(self, token: str, **kwargs: Any) -> None:
        del token, kwargs
        await self._received()

    async def on_stream_event(self, event: Any, **kwargs: Any) -> None:
        del event, kwargs
        await self._received()

    async def on_llm_end(self, response: Any, **kwargs: Any) -> None:
        del response, kwargs
        await self._received()


async def invoke_with_provider_retry(
    invoke: Callable[[], Awaitable[ResultT]],
    sessions: async_sessionmaker[AsyncSession],
    *,
    deadline: float | None = None,
    operation: UpstreamRetryOperation = UpstreamRetryOperation.CHAT,
    reported_usage: Callable[[ResultT], tuple[int | None, int | None, int | None]] | None = None,
    max_retries: int = 1,
    retry_delay_seconds: float = 1.0,
    log_context: str = "",
    on_attempt_start: Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[int]] | None = None,
    on_first_data: Callable[[int], Awaitable[None]] | None = None,
    on_attempt_finish: Callable[[int, dict[str, int | str | None]], Awaitable[None]] | None = None,
    config: RunnableConfig | None = None,
) -> ResultT:
    """无 DB 冷却热锁的通用首包前重试包装器，完整采集单步 TTFT、缓存命中与推理 Token 指标。"""
    attempt = 1
    loop = asyncio.get_running_loop()
    retry_until = loop.time() + MODEL_RETRY_WINDOW_SECONDS

    while True:
        async with _retry_deadline(retry_until if attempt > 1 else None):
            if on_attempt_start is not None:
                async with sessions.begin() as db:
                    attempt_sequence = await on_attempt_start(db, operation)
            else:
                attempt_sequence = attempt

            async def record_response(sequence: int = attempt_sequence) -> None:
                if on_first_data is not None:
                    await on_first_data(sequence)

            observer = ModelDataObserver(record_response)
            inherited = ensure_config(config)
            callbacks = get_async_callback_manager_for_config(inherited).copy()
            callbacks.add_handler(observer, inherit=True)
            outcome: dict[str, int | str | None] = {"status": RunModelAttemptStatus.UNKNOWN}
            started = loop.time()
            try:
                with set_config_context(patch_config(inherited, callbacks=callbacks)) as context:
                    result = await asyncio.create_task(invoke(), context=context)
                details = reported_detailed_usage(result)
                total, input_tokens, output_tokens = (
                    reported_usage(result)
                    if reported_usage is not None
                    else (details["total_tokens"], details["input_tokens"], details["output_tokens"])
                )
                ttft_ms = details["ttft_ms"]
                if ttft_ms is None and observer.first_data_at is not None:
                    ttft_ms = round((observer.first_data_at - started) * 1000)
                outcome = {
                    "status": RunModelAttemptStatus.SUCCEEDED,
                    "total_tokens": total,
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "cached_input_tokens": details["cached_input_tokens"],
                    "reasoning_tokens": details["reasoning_tokens"],
                    "ttft_ms": ttft_ms,
                    "served_model_id": details["served_model_id"],
                    "served_provider_id": details["served_provider_id"],
                }
                return result
            except asyncio.CancelledError:
                now = loop.time()
                timed_out = (deadline is not None and now >= deadline) or (attempt > 1 and now >= retry_until)
                outcome = {"status": RunModelAttemptStatus.TIMED_OUT if timed_out else RunModelAttemptStatus.CANCELLED}
                raise
            except Exception as exc:
                failure, status_code = classify_model_failure(exc)
                if isinstance(exc, (TimeoutError, httpx.TimeoutException, ProviderTimeoutError, openai.APITimeoutError)):
                    outcome = {
                        "status": RunModelAttemptStatus.TIMED_OUT,
                        "upstream_status_code": status_code,
                    }
                else:
                    outcome = {
                        "status": RunModelAttemptStatus.FAILED,
                        "failure_code": failure,
                        "upstream_status_code": status_code,
                    }
                fault = None if observer.received_data else model_retry_hint(exc)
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
            finally:
                outcome["elapsed_ms"] = round((loop.time() - started) * 1000)
                if on_attempt_finish is not None:
                    await on_attempt_finish(attempt_sequence, outcome)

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
