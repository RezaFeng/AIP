# -*- coding: utf-8 -*-
"""内网多模态推理网关执行平面：Chat/VLM 流式与非流式、Embedding、Rerank、OCR、KV-Cache 亲和路由与首包前 Failover。"""

import asyncio
import base64
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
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
from pydantic import BaseModel, ConfigDict, PrivateAttr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelFamily, ModelThinkingMode, UpstreamRetryOperation
from app.core.enums.run import RunModelAttemptStatus
from app.core.lifespan import register_shutdown_hook
from app.models.provider import ModelCatalog, ModelEndpoint, ProviderConnection
from app.services.providers.auth import RequestContext as RequestContext
from app.services.providers.client_pool import TransportProfile, close_all_provider_clients, get_provider_client_pool
from app.services.providers.dialects import (
    DialectProfile,
    EndpointCircuitOpenError,
    InlineThinkStreamParser,
    ModelRetryWindowExpired,
    ProviderConnectionError,
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    apply_reasoning_history_policy,
    build_thinking_payload,
    classify_model_failure,
    is_model_context_overflow,
    parse_completion_json,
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


@dataclass(frozen=True, slots=True)
class ResolvedEndpoint:
    """单条可执行的物理推理节点快照。"""

    endpoint_id: int
    provider_id: int
    provider_kind: str
    base_url: str
    external_id: str
    auth_type: str
    auth_config: Mapping[str, Any] = field(default_factory=dict)
    encrypted_credentials: str | None = None
    connect_timeout_seconds: int = 5
    first_token_timeout_seconds: int = 120
    stream_idle_timeout_seconds: int = 30
    verify_ssl: bool = True
    ca_bundle_path: str | None = None
    max_concurrency: int | None = None
    weight: int = 100
    priority: int = 0
    dialect: DialectProfile = field(default_factory=DialectProfile)

    def transport_profile(self) -> TransportProfile:
        return TransportProfile(
            provider_id=self.provider_id,
            base_url=self.base_url,
            connect_timeout_seconds=self.connect_timeout_seconds,
            first_token_timeout_seconds=self.first_token_timeout_seconds,
            stream_idle_timeout_seconds=self.stream_idle_timeout_seconds,
            verify_ssl=self.verify_ssl,
            ca_bundle_path=self.ca_bundle_path,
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
    endpoint_id: int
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
    endpoint_id: int
    latency_ms: int


@dataclass(frozen=True, slots=True)
class OcrResult:
    text: str
    raw_blocks: list[dict[str, Any]]
    input_tokens: int | None
    output_tokens: int | None
    endpoint_id: int
    latency_ms: int


def resolve_single_endpoint(
    model: ModelCatalog,
    provider: ProviderConnection,
    *,
    external_id: str | None = None,
    endpoint_id: int | None = None,
) -> ResolvedEndpoint:
    dialect = resolve_dialect(
        provider.kind,
        getattr(model, "model_family", ModelFamily.GENERAL),
        getattr(model, "dialect_config", None),
    )
    return ResolvedEndpoint(
        endpoint_id=endpoint_id if endpoint_id is not None else -(int(model.id or 0) * 1000 + int(provider.id or 0)),
        provider_id=provider.id,
        provider_kind=provider.kind,
        base_url=provider.base_url,
        external_id=external_id or getattr(model, "external_id", None) or model.display_name,
        auth_type=getattr(provider, "auth_type", "bearer"),
        auth_config=dict(getattr(provider, "auth_config", None) or {}),
        encrypted_credentials=provider.encrypted_credentials,
        connect_timeout_seconds=int(getattr(provider, "connect_timeout_seconds", 5) or 5),
        first_token_timeout_seconds=int(getattr(provider, "first_token_timeout_seconds", 120) or 120),
        stream_idle_timeout_seconds=int(getattr(provider, "stream_idle_timeout_seconds", 30) or 30),
        verify_ssl=bool(getattr(provider, "verify_ssl", True)),
        ca_bundle_path=getattr(provider, "ca_bundle_path", None),
        max_concurrency=getattr(provider, "max_concurrency", None),
        weight=100,
        priority=0,
        dialect=dialect,
    )


async def load_model_endpoints(
    db: AsyncSession,
    model: ModelCatalog,
    primary_provider: ProviderConnection | None = None,
) -> list[ResolvedEndpoint]:
    """加载逻辑模型下全部已启用且通道有效的物理推理副本。"""
    del primary_provider
    rows = (
        await db.execute(
            select(ModelEndpoint, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelEndpoint.provider_id)
            .where(
                ModelEndpoint.model_id == model.id,
                ModelEndpoint.is_deleted == 0,
                ModelEndpoint.enabled.is_(True),
                ProviderConnection.is_deleted == 0,
                ProviderConnection.status == 1,
            )
            .order_by(ModelEndpoint.priority.asc(), ModelEndpoint.weight.desc(), ModelEndpoint.id.asc())
        )
    ).all()
    resolved: list[ResolvedEndpoint] = []
    for ep, prov in rows:
        dialect = resolve_dialect(
            prov.kind,
            getattr(model, "model_family", ModelFamily.GENERAL),
            getattr(model, "dialect_config", None),
        )
        max_conc = ep.max_concurrency if ep.max_concurrency is not None else prov.max_concurrency
        resolved.append(
            ResolvedEndpoint(
                endpoint_id=ep.id,
                provider_id=prov.id,
                provider_kind=prov.kind,
                base_url=prov.base_url,
                external_id=ep.external_id,
                auth_type=prov.auth_type,
                auth_config=dict(prov.auth_config or {}),
                encrypted_credentials=prov.encrypted_credentials,
                connect_timeout_seconds=prov.connect_timeout_seconds,
                first_token_timeout_seconds=prov.first_token_timeout_seconds,
                stream_idle_timeout_seconds=prov.stream_idle_timeout_seconds,
                verify_ssl=prov.verify_ssl,
                ca_bundle_path=prov.ca_bundle_path,
                max_concurrency=max_conc,
                weight=ep.weight,
                priority=ep.priority,
                dialect=dialect,
            )
        )
    return resolved


def _serialize_message(message: BaseMessage) -> dict[str, Any]:
    if isinstance(message, SystemMessage):
        return {"role": "system", "content": message.content}
    if isinstance(message, HumanMessage):
        return {"role": "user", "content": message.content}
    if isinstance(message, ToolMessage):
        content = message.content if isinstance(message.content, str) else json.dumps(message.content, ensure_ascii=False)
        return {
            "role": "tool",
            "tool_call_id": message.tool_call_id,
            "content": content,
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


def _extract_usage(usage_raw: Any) -> dict[str, Any] | None:
    if not isinstance(usage_raw, dict):
        return None
    prompt_tokens = usage_raw.get("prompt_tokens")
    if prompt_tokens is None:
        prompt_tokens = usage_raw.get("input_tokens")
    completion_tokens = usage_raw.get("completion_tokens")
    if completion_tokens is None:
        completion_tokens = usage_raw.get("output_tokens")
    total_tokens = usage_raw.get("total_tokens")
    if not (isinstance(prompt_tokens, int) and prompt_tokens >= 0):
        prompt_tokens = 0
    if not (isinstance(completion_tokens, int) and completion_tokens >= 0):
        completion_tokens = 0
    if not (isinstance(total_tokens, int) and total_tokens >= 0):
        total_tokens = prompt_tokens + completion_tokens

    prompt_details = usage_raw.get("prompt_tokens_details") or {}
    cached_tokens = prompt_details.get("cached_tokens") if isinstance(prompt_details, dict) else None
    if cached_tokens is None:
        cached_tokens = usage_raw.get("prompt_cache_hit_tokens")
    completion_details = usage_raw.get("completion_tokens_details") or {}
    reasoning_tokens = completion_details.get("reasoning_tokens") if isinstance(completion_details, dict) else None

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


def reported_detailed_usage(message: Any) -> dict[str, int | None]:
    """提取完整细粒度计量：total / input / output / cached_input / reasoning / ttft_ms / endpoint_id。"""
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
        "endpoint_id": meta.get("endpoint_id") if type(meta.get("endpoint_id")) is int else None,
    }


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
    converted = convert_to_openai_tool(tool)
    return converted


def _parse_tool_calls_from_message(raw_calls: Any) -> tuple[list[ToolCall], list[dict[str, Any]]]:
    valid: list[ToolCall] = []
    invalid: list[dict[str, Any]] = []
    if not isinstance(raw_calls, list):
        return valid, invalid
    for idx, item in enumerate(raw_calls):
        if not isinstance(item, dict):
            continue
        func = item.get("function") or {}
        name = str(func.get("name") or "")
        call_id = str(item.get("id") or f"call_{idx}")
        raw_args = func.get("arguments")
        if isinstance(raw_args, dict):
            valid.append(ToolCall(name=name, args=raw_args, id=call_id))
            continue
        args_str = raw_args if isinstance(raw_args, str) else "{}"
        if not args_str.strip():
            valid.append(ToolCall(name=name, args={}, id=call_id))
            continue
        try:
            parsed = json.loads(args_str)
            if isinstance(parsed, dict):
                valid.append(ToolCall(name=name, args=parsed, id=call_id))
            else:
                invalid.append({"name": name, "args": args_str, "id": call_id, "error": "工具参数必须为 JSON 对象"})
        except ValueError as exc:
            invalid.append({"name": name, "args": args_str, "id": call_id, "error": str(exc)})
    return valid, invalid


async def _prepare_signed_request(
    endpoint: ResolvedEndpoint,
    method: str,
    url: str,
    payload: dict[str, Any] | None,
    *,
    extra_headers: dict[str, str] | None = None,
    context: RequestContext | None = None,
) -> tuple[httpx.AsyncClient, dict[str, str], bytes]:
    pool = get_provider_client_pool()
    client = pool.get_client(endpoint.transport_profile())
    signer = pool.get_signer(
        endpoint.provider_id,
        endpoint.auth_type,
        endpoint.auth_config,
        endpoint.encrypted_credentials,
    )
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8") if payload is not None else b""
    base_headers: dict[str, str] = {"Accept": "application/json"}
    if payload is not None:
        base_headers["Content-Type"] = "application/json"
    if context is not None:
        if context.session_id:
            base_headers["X-Session-Id"] = context.session_id
        if context.thread_id:
            base_headers["X-Thread-Id"] = context.thread_id
        if context.run_id:
            base_headers["X-Run-Id"] = context.run_id
    if extra_headers:
        base_headers.update(extra_headers)
    signed = await signer.sign(method, url, base_headers, body, client=client, context=context)
    return client, signed, body


class GatewayChatModel(BaseChatModel):
    """基于内网连接池、方言矩阵、KV-Cache 亲和路由与首包前 Failover 的极薄 LangChain ChatModel 适配器。"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    model_name: str
    endpoints: tuple[ResolvedEndpoint, ...]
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

    _last_endpoint_id: int | None = PrivateAttr(default=None)

    @property
    def _llm_type(self) -> str:
        return "ypoint-intranet-gateway"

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
        dialect = self.endpoints[0].dialect if self.endpoints else DialectProfile()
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

    def _build_payload(
        self,
        endpoint: ResolvedEndpoint,
        messages: list[BaseMessage],
        *,
        stream: bool,
        stop: list[str] | None = None,
        kwargs: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        kw = dict(kwargs or {})
        raw_messages = [_serialize_message(m) for m in messages]
        cleaned_messages = apply_reasoning_history_policy(raw_messages, endpoint.dialect.reasoning_history_policy)
        payload: dict[str, Any] = {
            "model": endpoint.external_id,
            "messages": cleaned_messages,
            "stream": stream,
        }
        if stream and endpoint.dialect.supports_stream_usage:
            payload["stream_options"] = {"include_usage": True}

        # 模型族默认采样参数打底，再由显式参数覆盖
        for s_key, s_val in endpoint.dialect.default_sampling.items():
            if s_val is not None:
                payload[s_key] = s_val
        if self.temperature is not None:
            payload["temperature"] = float(self.temperature)
        max_tokens = kw.get("max_tokens", self.max_tokens)
        if max_tokens is not None:
            payload["max_tokens"] = int(max_tokens)
        if stop:
            payload["stop"] = stop
        if self.bound_tools:
            payload["tools"] = list(self.bound_tools)
            if self.tool_choice is not None:
                payload["tool_choice"] = self.tool_choice
            if endpoint.dialect.supports_parallel_tool_calls:
                payload.setdefault("parallel_tool_calls", True)
        if self.response_format is not None:
            payload["response_format"] = self.response_format
        thinking_patch = build_thinking_payload(endpoint.dialect, self.thinking_mode)
        if thinking_patch:
            payload.update(thinking_patch)
        if self.extra_body:
            payload.update(self.extra_body)
        if self.session_id:
            payload.setdefault("user", self.session_id)
        return payload

    def _ordered_candidates(self) -> list[ResolvedEndpoint]:
        affinity = self.session_id or (self.request_context.session_id if self.request_context else None)
        return get_resilience_registry().order_endpoints(self.endpoints, affinity_key=affinity)

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        del messages, stop, run_manager, kwargs
        raise NotImplementedError("GatewayChatModel 仅支持异步调用（ainvoke / astream）")

    async def _agenerate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: AsyncCallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        registry = get_resilience_registry()
        candidates = self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理节点")

        last_error: Exception | None = None
        for idx, endpoint in enumerate(candidates):
            is_probe = False
            try:
                is_probe = await registry.acquire_slot(
                    endpoint.endpoint_id,
                    max_concurrency=endpoint.max_concurrency,
                    redis_enabled=self.redis_enabled,
                )
            except EndpointCircuitOpenError as exc:
                last_error = exc
                if idx + 1 < len(candidates):
                    continue
                raise

            started = time.perf_counter()
            succeeded = False
            ttft_ms: int | None = None
            try:
                payload = self._build_payload(endpoint, messages, stream=False, stop=stop, kwargs=kwargs)
                url = endpoint.endpoint_url("/chat/completions")
                client, headers, body = await _prepare_signed_request(
                    endpoint,
                    "POST",
                    url,
                    payload,
                    context=self.request_context,
                )
                timeout = httpx.Timeout(
                    connect=float(endpoint.connect_timeout_seconds),
                    read=float(endpoint.first_token_timeout_seconds),
                    write=30.0,
                    pool=10.0,
                )
                try:
                    response = await client.post(url, content=body, headers=headers, timeout=timeout)
                except httpx.TimeoutException as exc:
                    raise ProviderTimeoutError("模型上游响应超时", phase="first_token") from exc
                except httpx.RequestError as exc:
                    raise ProviderConnectionError("模型上游连接失败") from exc

                ttft_ms = round((time.perf_counter() - started) * 1000)
                if response.status_code != 200:
                    err = _parse_error_response(response)
                    if err.status_code in RETRYABLE_HTTP_STATUSES:
                        delay = max(4.0, retry_after_seconds(err.headers))
                        await registry.open_cooldown(endpoint.endpoint_id, err.status_code, delay, redis_enabled=self.redis_enabled)
                        last_error = err
                        if idx + 1 < len(candidates):
                            continue
                    raise err

                data = parse_completion_json(response.text)
                choices = data.get("choices") or []
                if not isinstance(choices, list) or not choices:
                    raise ValueError("模型响应缺少 choices")
                choice = choices[0]
                msg_dict = choice.get("message") or {}
                raw_content = msg_dict.get("content") or ""
                reasoning = msg_dict.get("reasoning_content") or msg_dict.get("reasoning") or ""
                if not reasoning and endpoint.dialect.parse_inline_think_tags and isinstance(raw_content, str):
                    raw_content, reasoning = split_inline_think_tags(
                        raw_content,
                        open_tag=endpoint.dialect.think_open_tag,
                        close_tag=endpoint.dialect.think_close_tag,
                    )
                tool_calls, invalid_tool_calls = _parse_tool_calls_from_message(msg_dict.get("tool_calls"))
                additional_kwargs: dict[str, Any] = {}
                if reasoning:
                    additional_kwargs["reasoning_content"] = reasoning
                usage_meta = _extract_usage(data.get("usage"))
                response_meta = {
                    "finish_reason": choice.get("finish_reason"),
                    "model_name": data.get("model") or endpoint.external_id,
                    "endpoint_id": endpoint.endpoint_id,
                    "provider_id": endpoint.provider_id,
                    "ttft_ms": ttft_ms,
                    "upstream_id": str(data.get("id") or ""),
                }
                ai_message = AIMessage(
                    content=raw_content,
                    additional_kwargs=additional_kwargs,
                    response_metadata=response_meta,
                    usage_metadata=usage_meta,
                    tool_calls=tool_calls,
                    invalid_tool_calls=invalid_tool_calls,
                    id=f"lc_run--{uuid4()}",
                )
                succeeded = True
                self._last_endpoint_id = endpoint.endpoint_id
                if run_manager is not None and raw_content:
                    await run_manager.on_llm_new_token(raw_content)
                return ChatResult(generations=[ChatGeneration(message=ai_message, generation_info={"finish_reason": choice.get("finish_reason")})])
            except (ProviderConnectionError, ProviderTimeoutError) as exc:
                last_error = exc
                if idx + 1 < len(candidates):
                    continue
                raise
            finally:
                registry.release_slot(
                    endpoint.endpoint_id,
                    succeeded=succeeded,
                    is_probe=is_probe,
                    ttft_ms=float(ttft_ms) if ttft_ms is not None and succeeded else None,
                )

        assert last_error is not None
        raise last_error

    async def _astream(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: AsyncCallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[ChatGenerationChunk]:
        registry = get_resilience_registry()
        candidates = self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理节点")

        last_error: Exception | None = None
        for idx, endpoint in enumerate(candidates):
            is_probe = False
            try:
                is_probe = await registry.acquire_slot(
                    endpoint.endpoint_id,
                    max_concurrency=endpoint.max_concurrency,
                    redis_enabled=self.redis_enabled,
                )
            except EndpointCircuitOpenError as exc:
                last_error = exc
                if idx + 1 < len(candidates):
                    continue
                raise

            started = time.perf_counter()
            succeeded = False
            received_any = False
            ttft_ms: int | None = None
            think_parser = (
                InlineThinkStreamParser(endpoint.dialect.think_open_tag, endpoint.dialect.think_close_tag)
                if endpoint.dialect.parse_inline_think_tags
                else None
            )
            try:
                payload = self._build_payload(endpoint, messages, stream=True, stop=stop, kwargs=kwargs)
                url = endpoint.endpoint_url("/chat/completions")
                client, headers, body = await _prepare_signed_request(
                    endpoint,
                    "POST",
                    url,
                    payload,
                    extra_headers={"Accept": "text/event-stream"},
                    context=self.request_context,
                )
                timeout = httpx.Timeout(
                    connect=float(endpoint.connect_timeout_seconds),
                    read=float(max(endpoint.first_token_timeout_seconds, endpoint.stream_idle_timeout_seconds)),
                    write=30.0,
                    pool=10.0,
                )
                try:
                    async with client.stream("POST", url, content=body, headers=headers, timeout=timeout) as response:
                        if response.status_code != 200:
                            await response.aread()
                            err = _parse_error_response(response)
                            if err.status_code in RETRYABLE_HTTP_STATUSES and not received_any:
                                delay = max(4.0, retry_after_seconds(err.headers))
                                await registry.open_cooldown(endpoint.endpoint_id, err.status_code, delay, redis_enabled=self.redis_enabled)
                                last_error = err
                                if idx + 1 < len(candidates):
                                    continue
                            raise err

                        line_iter = response.aiter_lines()
                        stream_msg_id = f"lc_run--{uuid4()}"
                        while True:
                            step_timeout = (
                                float(endpoint.stream_idle_timeout_seconds)
                                if received_any
                                else float(endpoint.first_token_timeout_seconds)
                            )
                            try:
                                raw_line = await asyncio.wait_for(anext(line_iter), timeout=step_timeout)
                            except StopAsyncIteration:
                                break
                            except TimeoutError as exc:
                                phase = "stream_idle" if received_any else "first_token"
                                raise ProviderTimeoutError("模型流式读取超时", phase=phase) from exc

                            line = raw_line.strip()
                            if not line or line.startswith(":"):
                                continue
                            if not line.startswith("data:"):
                                continue
                            data_str = line[5:].strip()
                            if data_str == "[DONE]":
                                break
                            try:
                                packet = json.loads(data_str)
                            except ValueError:
                                continue
                            if not isinstance(packet, dict):
                                continue

                            usage_meta = _extract_usage(packet.get("usage"))
                            choices = packet.get("choices") or []
                            choice = choices[0] if isinstance(choices, list) and choices else {}
                            delta = choice.get("delta") if isinstance(choice, dict) else {}
                            if not isinstance(delta, dict):
                                delta = {}

                            raw_content = delta.get("content") or ""
                            raw_reasoning = delta.get("reasoning_content") or delta.get("reasoning") or ""
                            content_delta = ""
                            reasoning_delta = raw_reasoning if isinstance(raw_reasoning, str) else ""
                            if isinstance(raw_content, str) and raw_content:
                                if think_parser is not None and not reasoning_delta:
                                    c_part, r_part = think_parser.feed(raw_content)
                                    content_delta = c_part
                                    reasoning_delta = r_part
                                else:
                                    content_delta = raw_content

                            tc_chunks: list[ToolCallChunk] = []
                            raw_tcs = delta.get("tool_calls")
                            if isinstance(raw_tcs, list):
                                for tc in raw_tcs:
                                    if not isinstance(tc, dict):
                                        continue
                                    fn = tc.get("function") or {}
                                    tc_chunks.append(
                                        ToolCallChunk(
                                            name=fn.get("name"),
                                            args=fn.get("arguments"),
                                            id=tc.get("id"),
                                            index=tc.get("index"),
                                        )
                                    )

                            finish_reason = choice.get("finish_reason") if isinstance(choice, dict) else None
                            if not received_any and (content_delta or reasoning_delta or tc_chunks or usage_meta or finish_reason):
                                received_any = True
                                ttft_ms = round((time.perf_counter() - started) * 1000)

                            additional_kwargs: dict[str, Any] = {}
                            if reasoning_delta:
                                additional_kwargs["reasoning_content"] = reasoning_delta
                            response_meta: dict[str, Any] = {
                                "endpoint_id": endpoint.endpoint_id,
                                "provider_id": endpoint.provider_id,
                            }
                            if ttft_ms is not None:
                                response_meta["ttft_ms"] = ttft_ms
                            if finish_reason:
                                response_meta["finish_reason"] = finish_reason
                            if packet.get("model"):
                                response_meta["model_name"] = packet["model"]

                            msg_chunk = AIMessageChunk(
                                content=content_delta,
                                additional_kwargs=additional_kwargs,
                                tool_call_chunks=tc_chunks,
                                response_metadata=response_meta,
                                usage_metadata=usage_meta,
                                id=stream_msg_id,
                            )
                            gen_chunk = ChatGenerationChunk(
                                message=msg_chunk,
                                generation_info={"finish_reason": finish_reason} if finish_reason else None,
                            )
                            if run_manager is not None:
                                await run_manager.on_llm_new_token(content_delta, chunk=gen_chunk)
                            yield gen_chunk

                        if think_parser is not None:
                            rem_c, rem_r = think_parser.flush()
                            if rem_c or rem_r:
                                flush_chunk = ChatGenerationChunk(
                                    message=AIMessageChunk(
                                        content=rem_c,
                                        additional_kwargs={"reasoning_content": rem_r} if rem_r else {},
                                        id=stream_msg_id,
                                    )
                                )
                                if run_manager is not None:
                                    await run_manager.on_llm_new_token(rem_c, chunk=flush_chunk)
                                yield flush_chunk
                except httpx.TimeoutException as exc:
                    phase = "stream_idle" if received_any else "first_token"
                    raise ProviderTimeoutError("模型流式连接超时", phase=phase) from exc
                except httpx.RequestError as exc:
                    raise ProviderConnectionError("模型上游连接失败") from exc

                succeeded = True
                self._last_endpoint_id = endpoint.endpoint_id
                return
            except (ProviderConnectionError, ProviderTimeoutError) as exc:
                if received_any:
                    raise
                last_error = exc
                if idx + 1 < len(candidates):
                    continue
                raise
            finally:
                registry.release_slot(
                    endpoint.endpoint_id,
                    succeeded=succeeded,
                    is_probe=is_probe,
                    ttft_ms=float(ttft_ms) if ttft_ms is not None and succeeded else None,
                )

        if last_error is not None:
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
    model: ModelCatalog,
    provider: ProviderConnection | None = None,
    *,
    endpoints: Sequence[ResolvedEndpoint] | None = None,
    temperature: Decimal | float | None = None,
    max_output_tokens: int | None | EllipsisType = ...,
    thinking_mode: str | None = ModelThinkingMode.AUTO,
    session_id: str | None = None,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> BaseChatModel:
    """构造基于内网连接池与方言矩阵的 GatewayChatModel。"""
    if model.status != 1 or model.is_deleted != 0:
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="模型不可用")
    if provider is not None and (provider.status != 1 or provider.is_deleted != 0):
        raise CustomException(status_code=409, error_code="PROVIDER_UNAVAILABLE", detail="推理通道不可用")
    if max_output_tokens is ...:
        max_output_tokens = None
    if endpoints:
        resolved_endpoints = tuple(endpoints)
    elif provider is not None:
        resolved_endpoints = (resolve_single_endpoint(model, provider),)
    else:
        raise CustomException(status_code=409, error_code="NO_ACTIVE_ENDPOINTS", detail="模型缺少可用的物理推理节点")
    return GatewayChatModel(
        model_name=resolved_endpoints[0].external_id,
        endpoints=resolved_endpoints,
        temperature=float(temperature) if temperature is not None else None,
        max_tokens=max_output_tokens,
        thinking_mode=thinking_mode or ModelThinkingMode.AUTO,
        session_id=session_id,
        request_context=request_context,
        redis_enabled=redis_enabled,
    )


async def embed_texts(
    model: ModelCatalog,
    endpoints: Sequence[ResolvedEndpoint],
    texts: Sequence[str],
    *,
    dimensions: int | None = None,
    batch_size: int = 32,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> EmbeddingResult:
    """调用内网 Embedding 服务（/embeddings），自动分批并发聚合。"""
    if not texts:
        return EmbeddingResult(embeddings=[], dimensions=dimensions, input_tokens=0, endpoint_id=0, latency_ms=0)
    registry = get_resilience_registry()
    candidates = registry.order_endpoints(endpoints)
    if not candidates:
        raise CustomException(status_code=409, custom_code=10005, detail="向量模型无可用推理节点")
    started = time.perf_counter()
    resolved_dim = dimensions or model.embedding_dimensions
    batches = [list(texts[i : i + batch_size]) for i in range(0, len(texts), max(1, batch_size))]

    last_error: Exception | None = None
    for idx, endpoint in enumerate(candidates):
        is_probe = False
        try:
            is_probe = await registry.acquire_slot(
                endpoint.endpoint_id,
                max_concurrency=endpoint.max_concurrency,
                redis_enabled=redis_enabled,
            )
        except EndpointCircuitOpenError as exc:
            last_error = exc
            if idx + 1 < len(candidates):
                continue
            raise

        succeeded = False
        try:
            url = endpoint.endpoint_url("/embeddings")
            all_vectors: list[list[float]] = []
            total_input = 0
            saw_usage = False
            for batch in batches:
                payload: dict[str, Any] = {"model": endpoint.external_id, "input": batch}
                if resolved_dim is not None:
                    payload["dimensions"] = resolved_dim
                client, headers, body = await _prepare_signed_request(endpoint, "POST", url, payload, context=request_context)
                try:
                    response = await client.post(url, content=body, headers=headers)
                except httpx.TimeoutException as exc:
                    raise ProviderTimeoutError("Embedding 请求超时", phase="first_token") from exc
                except httpx.RequestError as exc:
                    raise ProviderConnectionError("Embedding 连接失败") from exc
                if response.status_code != 200:
                    err = _parse_error_response(response)
                    if err.status_code in RETRYABLE_HTTP_STATUSES:
                        delay = max(4.0, retry_after_seconds(err.headers))
                        await registry.open_cooldown(
                            endpoint.endpoint_id,
                            err.status_code,
                            delay,
                            redis_enabled=redis_enabled,
                        )
                    raise err
                data = response.json()
                items = data.get("data") if isinstance(data, dict) else None
                if not isinstance(items, list) or len(items) != len(batch):
                    raise ValueError("Embedding 响应向量数量不匹配")
                items_sorted = sorted(items, key=lambda x: int(x.get("index", 0)))
                for item in items_sorted:
                    vec = item.get("embedding")
                    if not isinstance(vec, list) or not vec:
                        raise ValueError("Embedding 向量格式无效")
                    all_vectors.append([float(v) for v in vec])
                usage = data.get("usage") if isinstance(data, dict) else None
                if isinstance(usage, dict) and isinstance(usage.get("prompt_tokens"), int):
                    total_input += usage["prompt_tokens"]
                    saw_usage = True
            succeeded = True
            actual_dim = len(all_vectors[0]) if all_vectors else resolved_dim
            return EmbeddingResult(
                embeddings=all_vectors,
                dimensions=actual_dim,
                input_tokens=total_input if saw_usage else None,
                endpoint_id=endpoint.endpoint_id,
                latency_ms=round((time.perf_counter() - started) * 1000),
            )
        except (ProviderConnectionError, ProviderTimeoutError, ProviderStatusError) as exc:
            last_error = exc
            if idx + 1 < len(candidates) and (not isinstance(exc, ProviderStatusError) or exc.status_code in RETRYABLE_HTTP_STATUSES):
                continue
            raise
        finally:
            registry.release_slot(endpoint.endpoint_id, succeeded=succeeded, is_probe=is_probe)

    assert last_error is not None
    raise last_error


async def rerank_documents(
    model: ModelCatalog,
    endpoints: Sequence[ResolvedEndpoint],
    query: str,
    documents: Sequence[str],
    *,
    top_n: int | None = None,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> RerankResult:
    """调用内网 Rerank 服务，兼容 vLLM / SGLang / TEI / Cohere / MindIE 协议。"""
    del model
    if not documents:
        return RerankResult(results=[], input_tokens=0, endpoint_id=0, latency_ms=0)
    registry = get_resilience_registry()
    candidates = registry.order_endpoints(endpoints)
    if not candidates:
        raise CustomException(status_code=409, custom_code=10005, detail="重排模型无可用推理节点")
    started = time.perf_counter()

    last_error: Exception | None = None
    for idx, endpoint in enumerate(candidates):
        is_probe = False
        try:
            is_probe = await registry.acquire_slot(
                endpoint.endpoint_id,
                max_concurrency=endpoint.max_concurrency,
                redis_enabled=redis_enabled,
            )
        except EndpointCircuitOpenError as exc:
            last_error = exc
            if idx + 1 < len(candidates):
                continue
            raise

        succeeded = False
        try:
            url = endpoint.endpoint_url(endpoint.dialect.rerank_path)
            payload: dict[str, Any] = {
                "model": endpoint.external_id,
                "query": query,
                "documents": list(documents),
            }
            if top_n is not None:
                payload["top_n"] = int(top_n)
            client, headers, body = await _prepare_signed_request(endpoint, "POST", url, payload, context=request_context)
            try:
                response = await client.post(url, content=body, headers=headers)
            except httpx.TimeoutException as exc:
                raise ProviderTimeoutError("Rerank 请求超时", phase="first_token") from exc
            except httpx.RequestError as exc:
                raise ProviderConnectionError("Rerank 连接失败") from exc
            if response.status_code != 200:
                err = _parse_error_response(response)
                if err.status_code in RETRYABLE_HTTP_STATUSES:
                    await registry.open_cooldown(endpoint.endpoint_id, err.status_code, max(4.0, retry_after_seconds(err.headers)), redis_enabled=redis_enabled)
                raise err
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
            succeeded = True
            return RerankResult(
                results=parsed_items[:top_n] if top_n is not None else parsed_items,
                input_tokens=in_tokens,
                endpoint_id=endpoint.endpoint_id,
                latency_ms=round((time.perf_counter() - started) * 1000),
            )
        except (ProviderConnectionError, ProviderTimeoutError, ProviderStatusError) as exc:
            last_error = exc
            if idx + 1 < len(candidates) and (not isinstance(exc, ProviderStatusError) or exc.status_code in RETRYABLE_HTTP_STATUSES):
                continue
            raise
        finally:
            registry.release_slot(endpoint.endpoint_id, succeeded=succeeded, is_probe=is_probe)

    assert last_error is not None
    raise last_error


async def parse_ocr(
    model: ModelCatalog,
    endpoints: Sequence[ResolvedEndpoint],
    image_bytes: bytes,
    *,
    media_type: str = "image/png",
    prompt: str | None = None,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
) -> OcrResult:
    """调用内网 OCR 服务：支持 PaddleOCR-VL（OpenAI Vision 兼容）与 PaddleOCR 原生 REST 协议。"""
    del model
    registry = get_resilience_registry()
    candidates = registry.order_endpoints(endpoints)
    if not candidates:
        raise CustomException(status_code=409, custom_code=10005, detail="OCR 模型无可用推理节点")
    started = time.perf_counter()
    b64 = base64.b64encode(image_bytes).decode("ascii")

    last_error: Exception | None = None
    for idx, endpoint in enumerate(candidates):
        is_probe = False
        try:
            is_probe = await registry.acquire_slot(
                endpoint.endpoint_id,
                max_concurrency=endpoint.max_concurrency,
                redis_enabled=redis_enabled,
            )
        except EndpointCircuitOpenError as exc:
            last_error = exc
            if idx + 1 < len(candidates):
                continue
            raise

        succeeded = False
        try:
            if endpoint.dialect.ocr_mode == "paddle_rest":
                url = endpoint.endpoint_url(endpoint.dialect.ocr_path)
                payload: dict[str, Any] = {"file": b64, "image": b64, "model": endpoint.external_id}
                client, headers, body = await _prepare_signed_request(endpoint, "POST", url, payload, context=request_context)
                try:
                    response = await client.post(url, content=body, headers=headers)
                except httpx.TimeoutException as exc:
                    raise ProviderTimeoutError("OCR 请求超时", phase="first_token") from exc
                except httpx.RequestError as exc:
                    raise ProviderConnectionError("OCR 连接失败") from exc
                if response.status_code != 200:
                    raise _parse_error_response(response)
                data = response.json()
                text = ""
                blocks: list[dict[str, Any]] = []
                if isinstance(data, dict):
                    if isinstance(data.get("text"), str):
                        text = data["text"]
                    elif isinstance(data.get("markdown"), str):
                        text = data["markdown"]
                    elif isinstance(data.get("result"), dict):
                        res = data["result"]
                        if isinstance(res.get("text"), str):
                            text = res["text"]
                        elif isinstance(res.get("ocrResults"), list):
                            lines: list[str] = []
                            for item in res["ocrResults"]:
                                if isinstance(item, dict):
                                    blocks.append(item)
                                    t = item.get("text") or item.get("prunedResult", {}).get("rec_texts")
                                    if isinstance(t, str):
                                        lines.append(t)
                                    elif isinstance(t, list):
                                        lines.extend(str(x) for x in t if x)
                            text = "\n".join(lines)
                    elif isinstance(data.get("results"), list):
                        lines = []
                        for item in data["results"]:
                            if isinstance(item, dict):
                                blocks.append(item)
                                if isinstance(item.get("text"), str):
                                    lines.append(item["text"])
                        text = "\n".join(lines)
                succeeded = True
                return OcrResult(
                    text=text.strip(),
                    raw_blocks=blocks,
                    input_tokens=None,
                    output_tokens=None,
                    endpoint_id=endpoint.endpoint_id,
                    latency_ms=round((time.perf_counter() - started) * 1000),
                )

            # OpenAI Vision 兼容协议（PaddleOCR-VL / Qwen-VL-OCR 等）
            url = endpoint.endpoint_url("/chat/completions")
            ocr_prompt = prompt or "请准确识别图片中的全部文字与表格，按阅读顺序输出为清晰的 Markdown。"
            payload = {
                "model": endpoint.external_id,
                "stream": False,
                "max_tokens": 2048,
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": ocr_prompt},
                            {"type": "image_url", "image_url": {"url": f"data:{media_type};base64,{b64}"}},
                        ],
                    }
                ],
            }
            client, headers, body = await _prepare_signed_request(endpoint, "POST", url, payload, context=request_context)
            try:
                response = await client.post(url, content=body, headers=headers)
            except httpx.TimeoutException as exc:
                raise ProviderTimeoutError("OCR 视觉请求超时", phase="first_token") from exc
            except httpx.RequestError as exc:
                raise ProviderConnectionError("OCR 视觉连接失败") from exc
            if response.status_code != 200:
                raise _parse_error_response(response)
            data = parse_completion_json(response.text)
            choices = data.get("choices") or []
            text = str((choices[0].get("message") or {}).get("content") or "") if choices else ""
            usage = _extract_usage(data.get("usage")) or {}
            succeeded = True
            return OcrResult(
                text=text.strip(),
                raw_blocks=[],
                input_tokens=usage.get("input_tokens"),
                output_tokens=usage.get("output_tokens"),
                endpoint_id=endpoint.endpoint_id,
                latency_ms=round((time.perf_counter() - started) * 1000),
            )
        except (ProviderConnectionError, ProviderTimeoutError, ProviderStatusError) as exc:
            last_error = exc
            if idx + 1 < len(candidates) and (not isinstance(exc, ProviderStatusError) or exc.status_code in RETRYABLE_HTTP_STATUSES):
                continue
            raise
        finally:
            registry.release_slot(endpoint.endpoint_id, succeeded=succeeded, is_probe=is_probe)

    assert last_error is not None
    raise last_error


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
        # 兼容外部单测直接抛出的带 status_code / response 的异常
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
    provider_id: int | None = None,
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
    del provider_id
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
                    "endpoint_id": details["endpoint_id"],
                }
                return result
            except asyncio.CancelledError:
                now = loop.time()
                timed_out = (deadline is not None and now >= deadline) or (attempt > 1 and now >= retry_until)
                outcome = {"status": RunModelAttemptStatus.TIMED_OUT if timed_out else RunModelAttemptStatus.CANCELLED}
                raise
            except Exception as exc:
                failure, status_code = classify_model_failure(exc)
                if isinstance(exc, (TimeoutError, httpx.TimeoutException, ProviderTimeoutError)):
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
    """向 FastAPI lifespan 注册推理连接池优雅关闭钩子。"""
    register_shutdown_hook("provider_client_pool", close_all_provider_clients)


async def shutdown_provider_gateway() -> None:
    """供独立 Worker 进程退出时显式关闭全部推理连接池。"""
    await close_all_provider_clients()
