# -*- coding: utf-8 -*-
"""基于 Pydantic AI 原生 OpenAIChatModel / OpenAIResponsesModel 的薄 B2B 弹性装饰层：并发准入、半开熔断、Fallback 链与 Embedding/Rerank。"""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
import time
from types import EllipsisType
from typing import Any, ClassVar, Literal, cast

import httpx
import openai
from openai.types import chat
from pydantic_ai.embeddings.openai import OpenAIEmbeddingModel, OpenAIEmbeddingSettings
from pydantic_ai.exceptions import ModelContextWindowExceededError, ModelRequestTimeout, ModelTimeoutError
from pydantic_ai.messages import ModelMessage, ModelResponse, ModelResponseStreamEvent
from pydantic_ai.models import Model, ModelRequestParameters, StreamedResponse
from pydantic_ai.models.openai import (
    OMIT,
    LenientChatCompletion,
    OpenAIChatModel,
    OpenAIChatModelSettings,
    OpenAIResponsesModel,
    OpenAIResponsesModelSettings,
    OpenAIStreamedResponse,
)
from pydantic_ai.profiles import merge_profile
from pydantic_ai.profiles.openai import OpenAIModelProfile
from pydantic_ai.providers.openai import OpenAIProvider
from pydantic_ai.settings import ModelSettings, merge_model_settings
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RequestUsage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import QoSLane as QoSLane
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCallRole, ModelCapability, ModelKind, ModelThinkingMode, ProviderKind
from app.core.lifespan import register_shutdown_hook
from app.core.registry import PluginSlot
from app.core.security import RequestActorContext
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.auth.grants import (
    GrantPrincipalContext,
    principal_context_from_actor,
    resolve_principal_context,
)
from app.services.auth.tenants import get_tenant_max_model_concurrency
from app.services.providers.auth import ProviderHttpxAuth, RequestContext as RequestContext
from app.services.providers.availability import effective_capabilities, filter_authorized_model_ids
from app.services.providers.client_pool import (
    ClientRevokedError,
    TransportProfile,
    close_all_provider_clients,
    credential_fingerprint,
    get_provider_client_pool,
)
from app.services.providers.dialects import (
    DialectProfile, ModelCircuitOpenError, ProviderConnectionError, ProviderContextOverflowError,
    ProviderStatusError, ProviderTimeoutError, allows_sampling_params, build_thinking_payload, is_model_context_overflow,
    resolve_dialect, resolve_effective_context_window, resolve_native_model_profile, strip_thinking_for_policy,
    supports_max_completion_tokens,
)
from app.services.providers.resilience import (
    FAILOVER_EXCEPTIONS, MODEL_RETRY_WINDOW_SECONDS as MODEL_RETRY_WINDOW_SECONDS, TargetSlotGuard,
    get_resilience_registry, guarded_target_slot, handle_target_failure,
    invoke_with_provider_retry as invoke_with_provider_retry, model_retry_hint as model_retry_hint,
)

_NO_THINK_TAGS: tuple[str, str] = ("\x00__ypoint_no_think_open__\x00", "\x00__ypoint_no_think_close__\x00")
_DEFAULT_PROFILE = OpenAIModelProfile(
    supports_tools=True, supports_text_output=True, supports_json_schema_output=True,
    supports_json_object_output=True, supports_image_input=True, default_structured_output_mode="native",
)

_GATEWAY_ROLE_USAGE: dict[str, dict[str, int]] = {}


def record_gateway_role_usage(
    role: str | None,
    *,
    calls: int = 1,
    failed: bool = False,
    total_tokens: int = 0,
) -> None:
    """按模型调用业务角色记录网关层真实发包计数、失败次数与消耗 Token（统一可观测台账）。"""
    key = str(role or ModelCallRole.PRIMARY.value).strip() or ModelCallRole.PRIMARY.value
    bucket = _GATEWAY_ROLE_USAGE.setdefault(
        key,
        {"calls": 0, "failed_calls": 0, "total_tokens": 0},
    )
    bucket["calls"] += max(0, int(calls))
    if failed:
        bucket["failed_calls"] += max(0, int(calls))
    bucket["total_tokens"] += max(0, int(total_tokens))


def get_gateway_role_usage_snapshot() -> dict[str, dict[str, int]]:
    """返回网关按调用角色累计的物理请求与 Token 快照副本。"""
    return {k: dict(v) for k, v in _GATEWAY_ROLE_USAGE.items()}


def reset_gateway_role_usage_snapshot() -> None:
    """清空进程内网关角色计量快照（供隔离测试断言使用）。"""
    _GATEWAY_ROLE_USAGE.clear()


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
    standard_model: str | None = None
    max_output_tokens: int | None = None
    embedding_dimensions: int | None = None
    dialect: DialectProfile = field(default_factory=DialectProfile)
    has_reasoning: bool | None = None
    capabilities: frozenset[str] | None = None
    tenant_max_concurrency: int | None = None
    provider_version: int = 0

    def transport_profile(self) -> TransportProfile:
        return TransportProfile(
            self.provider_id,
            self.base_url,
            self.connect_timeout_seconds,
            self.first_token_timeout_seconds,
            self.stream_idle_timeout_seconds,
            self.provider_version,
        )

    def endpoint_url(self, path: str) -> str:
        return f"{self.base_url.rstrip('/')}{path if path.startswith('/') else f'/{path}'}"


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
    provider_kind = provider.kind or ProviderKind.OPENAI_CHAT
    caps = frozenset(effective_capabilities(model, provider_kind=provider_kind))
    return ModelTarget(
        model_id=int(model.id or 0),
        provider_id=int(provider.id or 0),
        provider_kind=provider_kind,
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
        context_window=resolve_effective_context_window(
            explicit_context_window=getattr(model, "context_window", None),
            probed_context_window=getattr(model, "probed_context_window", None),
            standard_model=getattr(model, "standard_model", None),
            external_id=model.external_id,
        ),
        standard_model=getattr(model, "standard_model", None),
        max_output_tokens=getattr(model, "max_output_tokens", None),
        embedding_dimensions=getattr(model, "embedding_dimensions", None),
        dialect=resolve_dialect(getattr(model, "dialect_config", None)),
        has_reasoning=(ModelCapability.REASONING.value in caps),
        capabilities=caps or None,
        provider_version=int(getattr(provider, "version", 0) or 0),
    )


async def resolve_model_targets(
    db: AsyncSession,
    primary_model_id: int,
    fallback_model_ids: Sequence[int] | None = None,
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
) -> list[ModelTarget]:
    """按 [primary, *fallback_model_ids] 顺序批量加载已发布且具备有效两层 ResourceGrant 授权的模型与通道目标（含租户并发配额）。"""
    ordered_ids = list(dict.fromkeys(mid for mid in (primary_model_id, *(fallback_model_ids or ())) if isinstance(mid, int) and mid > 0))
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
                ModelCatalog.published_version.is_not(None),
                ModelCatalog.model_kind == ModelKind.CHAT,
                ProviderConnection.is_deleted == 0,
                ProviderConnection.status == 1,
            )
        )
    ).all()
    if not rows:
        return []
    scope = get_tenant_scope()
    resolved_tid = (
        principal_ctx.tenant_id
        if principal_ctx is not None
        else actor.tenant_id
        if actor is not None
        else (scope.tenant_id if scope.mode == TenantScopeMode.TENANT else None)
    )
    authorized_ids: set[int] | None = None
    if principal_ctx is not None:
        ctx: GrantPrincipalContext | None = principal_ctx
    elif actor is not None:
        ctx = principal_context_from_actor(actor)
    elif resolved_tid is not None and actor_id is not None:
        ctx = await resolve_principal_context(db, tenant_id=resolved_tid, user_id=actor_id)
    elif resolved_tid is not None:
        ctx = GrantPrincipalContext(tenant_id=resolved_tid, user_id=0)
    else:
        ctx = None
    if ctx is not None:
        authorized_ids = await filter_authorized_model_ids(db, ctx, [model for model, _prov in rows])
    tenant_max_conc: int | None = None
    if resolved_tid is not None:
        tenant_max_conc = await get_tenant_max_model_concurrency(db, resolved_tid)
    by_id: dict[int, ModelTarget] = {}
    for model, provider in rows:
        if authorized_ids is not None and int(model.id) not in authorized_ids:
            continue
        target = build_model_target(model, provider)
        if tenant_max_conc is not None:
            target = replace(target, tenant_max_concurrency=tenant_max_conc)
        by_id[int(model.id)] = target
    return [by_id[mid] for mid in ordered_ids if mid in by_id]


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
    if usage_reported is None and (
        (usage.unmeasured_requests > 0 and not usage.has_values())
        or not (usage.input_tokens > 0 or usage.output_tokens > 0 or (isinstance(reported_total, int) and reported_total > 0))
    ):
        return None, None, None
    combined = usage.input_tokens + usage.output_tokens
    return (max(reported_total, combined) if isinstance(reported_total, int) and reported_total >= 0 else combined), usage.input_tokens, usage.output_tokens


@dataclass(frozen=True, slots=True)
class DetailedModelUsage(Mapping[str, Any]):
    """稳定的分项 Token 用量与实际服务模型/通道快照（支持强类型属性访问与只读 Mapping 索引）。"""

    total_tokens: int | None = None
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_tokens: int | None = None
    ttft_ms: int | None = None
    served_model_id: int | None = None
    served_provider_id: int | None = None
    model_name: str | None = None

    _KEYS: ClassVar[tuple[str, ...]] = (
        "total_tokens",
        "input_tokens",
        "cached_input_tokens",
        "output_tokens",
        "reasoning_tokens",
        "ttft_ms",
        "served_model_id",
        "served_provider_id",
        "model_name",
    )

    def __getitem__(self, key: str) -> Any:
        if key in self._KEYS:
            return getattr(self, key)
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        return iter(self._KEYS)

    def __len__(self) -> int:
        return len(self._KEYS)

    def to_dict(self) -> dict[str, Any]:
        return {key: getattr(self, key) for key in self._KEYS}


def _extract_optional_usage_detail(
    usage: RequestUsage,
    primary_value: int,
    *,
    detail_keys: tuple[str, ...],
    reported_flag: bool,
) -> int | None:
    if primary_value > 0:
        return int(primary_value)
    details = usage.details if isinstance(usage.details, Mapping) else {}
    for key in detail_keys:
        raw = details.get(key)
        if type(raw) is int and raw >= 0:
            return raw
    return int(primary_value) if reported_flag else None


def reported_detailed_usage(response: ModelResponse) -> DetailedModelUsage:
    """提取细粒度计量：total / input / cached_input / output / reasoning / ttft_ms / served_model_id / served_provider_id。"""
    total, input_tokens, output_tokens = reported_model_usage(response)
    usage, meta = getattr(response, "usage", None), getattr(response, "provider_details", None) or {}
    has_u = isinstance(usage, RequestUsage)
    usage_present = total is not None or input_tokens is not None or output_tokens is not None
    raw_name = meta.get("model_name")
    cached_tokens = (
        _extract_optional_usage_detail(
            usage,
            usage.cache_read_tokens,
            detail_keys=("cached_tokens", "cache_read_tokens", "prompt_cache_hit_tokens", "cache_read_input_tokens"),
            reported_flag=bool(meta.get("cached_input_tokens_reported")),
        )
        if has_u and usage_present
        else None
    )
    reasoning_tokens = (
        _extract_optional_usage_detail(
            usage,
            usage.output_reasoning_tokens,
            detail_keys=("reasoning_tokens", "output_reasoning_tokens"),
            reported_flag=bool(meta.get("reasoning_tokens_reported")),
        )
        if has_u and usage_present
        else None
    )
    served_provider_raw = meta.get("served_provider_id")
    if type(served_provider_raw) is not int:
        served_provider_raw = meta.get("provider_id")
    return DetailedModelUsage(
        total_tokens=total,
        input_tokens=input_tokens,
        cached_input_tokens=cached_tokens,
        output_tokens=output_tokens,
        reasoning_tokens=reasoning_tokens,
        ttft_ms=meta.get("ttft_ms") if type(meta.get("ttft_ms")) is int else None,
        served_model_id=meta.get("served_model_id") if type(meta.get("served_model_id")) is int else None,
        served_provider_id=served_provider_raw if type(served_provider_raw) is int else None,
        model_name=raw_name if isinstance(raw_name, str) else (response.model_name if isinstance(response.model_name, str) else None),
    )


def _safe_header_text(value: str | None) -> str | None:
    text = value.strip() if value else ""
    return None if (not text or len(text) > 512 or any(ord(ch) < 32 or ord(ch) == 127 for ch in text)) else text


def _build_target_profile(target: ModelTarget) -> OpenAIModelProfile:
    d = target.dialect
    native = resolve_native_model_profile(
        target.external_id,
        standard_model=target.standard_model,
        provider_kind=target.provider_kind,
        model_kind=target.model_kind,
    )
    if target.capabilities is not None:
        has_tools = ModelCapability.TOOLS.value in target.capabilities
        has_vision = ModelCapability.VISION.value in target.capabilities
        has_structured = ModelCapability.STRUCTURED_OUTPUT.value in target.capabilities
        has_reasoning = ModelCapability.REASONING.value in target.capabilities
    else:
        has_tools = bool(native.get("supports_tools", True))
        has_vision = bool(native.get("supports_image_input", True))
        has_structured = bool(native.get("supports_json_schema_output", True))
        if target.has_reasoning is not None:
            has_reasoning = bool(target.has_reasoning)
        else:
            has_reasoning = bool(native.get("supports_thinking", False) or native.get("openai_supports_reasoning", False))

    if d.structured_output_mode == "prompted":
        structured_mode: Literal["native", "tool", "prompted"] = "prompted"
        supports_json_schema = False
    elif d.structured_output_mode in {"json_schema", "native"}:
        structured_mode = "native" if has_structured else ("tool" if has_tools else "prompted")
        supports_json_schema = bool(has_structured)
    else:
        structured_mode = "tool" if has_tools else "prompted"
        supports_json_schema = False

    if not d.parse_inline_think_tags:
        thinking_tags = _NO_THINK_TAGS
    elif (d.think_open_tag, d.think_close_tag) != ("<think>", "</think>") or "thinking_tags" not in native:
        thinking_tags = (d.think_open_tag, d.think_close_tag)
    else:
        thinking_tags = native["thinking_tags"]

    overlay: OpenAIModelProfile = {
        "supports_tools": has_tools,
        "supports_image_input": has_vision,
        "supports_json_schema_output": supports_json_schema,
        "default_structured_output_mode": structured_mode,
        "supports_thinking": has_reasoning,
        "openai_supports_reasoning": has_reasoning,
        "thinking_tags": thinking_tags,
        "context_window": target.context_window if target.context_window is not None else native.get("context_window"),
        "openai_chat_thinking_field": native.get("openai_chat_thinking_field") or "reasoning_content",
        "openai_chat_send_back_thinking_parts": "field" if d.reasoning_history_policy == "keep_in_turn_strip_cross_turn" else False,
        "openai_supports_strict_tool_definition": False,
        "openai_chat_supports_max_completion_tokens": supports_max_completion_tokens(target.external_id),
        "openai_chat_function_tools_require_reasoning_off": False,
        "openai_chat_supports_allowed_tools": False,
    }
    if not has_reasoning:
        overlay["thinking_always_enabled"] = False
        overlay["thinking_enabled_by_default"] = False
    return cast(OpenAIModelProfile, merge_profile(native, overlay))


def _stamp_details(
    existing: Mapping[str, Any] | None,
    *,
    target: ModelTarget,
    model_name: str | None,
    usage: RequestUsage,
    usage_reported: bool,
    ttft_ms: int | None,
    upstream_id: str | None,
) -> dict[str, Any]:
    details, u_det = dict(existing or {}), usage.details if isinstance(usage.details, Mapping) else {}
    details.update(
        {
            "model_name": model_name or target.external_id,
            "served_model_id": target.model_id,
            "served_provider_id": target.provider_id,
            "provider_id": target.provider_id,
            "usage_reported": usage_reported,
            "cached_input_tokens_reported": bool(
                usage_reported
                and (
                    usage.cache_read_tokens > 0
                    or any(k in u_det for k in ("cached_tokens", "cache_read_tokens", "prompt_cache_hit_tokens", "cache_read_input_tokens"))
                )
            ),
            "reasoning_tokens_reported": bool(
                usage_reported
                and (
                    usage.output_reasoning_tokens > 0
                    or any(k in u_det for k in ("reasoning_tokens", "output_reasoning_tokens"))
                )
            ),
        }
    )
    if ttft_ms is not None:
        details["ttft_ms"] = ttft_ms
    if upstream_id:
        details.setdefault("upstream_id", upstream_id)
    return details


def _has_dedicated_reasoning(obj: Any, custom_field: str | None = None) -> bool:
    for field_name in (custom_field, "reasoning", "reasoning_content"):
        if not field_name:
            continue
        val = obj.get(field_name) if isinstance(obj, Mapping) else getattr(obj, field_name, None)
        if isinstance(val, str) and val:
            return True
    return False


def _attach_content_to_last_delta(chunks: list[chat.ChatCompletionChunk], text: str) -> None:
    for item in reversed(chunks):
        if item.choices and item.choices[0].delta is not None:
            item.choices[0].delta.content = text
            return


class _PrefillThinkStreamedResponse(OpenAIStreamedResponse):
    """仅用于 initial_in_think=True：短缓冲前缀并在非专用推理流首片正文前补齐开标签，交给原生 TextTagScanner 解析。"""

    async def validate_chunks(self) -> AsyncIterator[chat.ChatCompletionChunk]:
        open_tag = self._model_profile.get("thinking_tags", ("<think>", "</think>"))[0]
        custom_field = self._model_profile.get("openai_chat_thinking_field")
        decided = not isinstance(open_tag, str) or not open_tag
        prefix_buf = ""
        pending: list[chat.ChatCompletionChunk] = []

        def _drain_pending(attach_text: str | None = None) -> list[chat.ChatCompletionChunk]:
            nonlocal prefix_buf
            if attach_text:
                _attach_content_to_last_delta(pending, attach_text)
            prefix_buf = ""
            drained = list(pending)
            pending.clear()
            return drained

        async for chunk in super().validate_chunks():
            if decided:
                yield chunk
                continue

            choice = chunk.choices[0] if chunk.choices else None
            delta = choice.delta if choice is not None else None

            if delta is not None and _has_dedicated_reasoning(delta, custom_field):
                decided = True
                for buffered in _drain_pending(prefix_buf or None):
                    yield buffered
                yield chunk
                continue

            content = delta.content if delta is not None else None
            terminating = bool(
                choice is None or choice.finish_reason or (delta is not None and (delta.tool_calls or delta.refusal))
            )

            if isinstance(content, str) and content and delta is not None:
                combined = prefix_buf + content
                if len(combined) < len(open_tag) and open_tag.startswith(combined) and not terminating:
                    prefix_buf = combined
                    delta.content = None
                    pending.append(chunk)
                    continue
                decided = True
                resolved = combined if combined.startswith(open_tag) else (open_tag + combined)
                for buffered in _drain_pending():
                    yield buffered
                delta.content = resolved
                yield chunk
                continue

            if content is not None and not isinstance(content, str):
                decided = True
                for buffered in _drain_pending((open_tag + prefix_buf) if prefix_buf else None):
                    yield buffered
                yield chunk
                continue

            if pending:
                if terminating:
                    decided = True
                    for buffered in _drain_pending((open_tag + prefix_buf) if prefix_buf else None):
                        yield buffered
                    yield chunk
                else:
                    if delta is not None and content == "":
                        delta.content = None
                    pending.append(chunk)
            else:
                yield chunk

        if pending:
            attach = (
                (prefix_buf if (decided or prefix_buf.startswith(open_tag)) else (open_tag + prefix_buf))
                if prefix_buf
                else None
            )
            for buffered in _drain_pending(attach):
                yield buffered


class _GatewayOpenAIChatModel(OpenAIChatModel):
    """薄包装原生 OpenAIChatModel：处理 stream_options、initial_in_think 预填与最小兼容字段补全。"""

    def __init__(self, *args: Any, supports_stream_usage: bool = True, initial_in_think: bool = False, **kwargs: Any) -> None:
        self._supports_stream_usage, self._initial_in_think = supports_stream_usage, initial_in_think
        super().__init__(*args, **kwargs)

    @property
    def streamed_response_cls(self) -> type[OpenAIStreamedResponse]:
        return _PrefillThinkStreamedResponse if self._initial_in_think else OpenAIStreamedResponse

    def _get_stream_options(self, model_settings: OpenAIChatModelSettings) -> Any:
        return OMIT if not self._supports_stream_usage else super()._get_stream_options(model_settings)

    def validate_completion(self, response: chat.ChatCompletion) -> LenientChatCompletion:
        payload = response.model_dump(warnings=False)
        payload["object"] = payload.get("object") or "chat.completion"
        payload["created"] = 0 if payload.get("created") is None else payload["created"]
        payload["model"] = payload.get("model") or self.model_name
        open_tag = self.profile.get("thinking_tags", ("<think>", "</think>"))[0]
        custom_field = self.profile.get("openai_chat_thinking_field")
        for idx, choice in enumerate(payload.get("choices") or ()):
            if not isinstance(choice, dict):
                continue
            choice["index"] = idx if choice.get("index") is None else choice["index"]
            choice["finish_reason"] = choice.get("finish_reason") or "stop"
            msg = choice.get("message")
            if (
                self._initial_in_think
                and isinstance(open_tag, str)
                and open_tag
                and isinstance(msg, dict)
                and not _has_dedicated_reasoning(msg, custom_field)
                and isinstance(msg.get("content"), str)
                and msg["content"]
                and not msg["content"].startswith(open_tag)
            ):
                msg["content"] = open_tag + msg["content"]
        return LenientChatCompletion.model_validate(payload)


def _normalize_error(exc: Exception, *, phase: str = "first_token") -> Exception:
    if isinstance(exc, (ProviderContextOverflowError, ModelContextWindowExceededError)):
        return exc
    if is_model_context_overflow(exc):
        overflow = ProviderContextOverflowError("模型上下文窗口已满")
        overflow.__cause__ = exc
        return overflow
    if isinstance(exc, (ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout)):
        return exc
    if isinstance(exc, (TimeoutError, httpx.TimeoutException, openai.APITimeoutError)):
        return ProviderTimeoutError("模型上游响应超时", phase=phase)
    return exc


def _parse_error_response(response: httpx.Response) -> ProviderStatusError:
    try:
        body: Any = response.json()
    except ValueError:
        body = response.text[:1024]
    err = ProviderStatusError(response.status_code, body=body, headers=dict(response.headers))
    if is_model_context_overflow(err):
        raise ProviderContextOverflowError("模型上下文窗口已满") from err
    return err


def _resolve_qos_context(
    qos_lane: QoSLane | None,
    request_context: RequestContext | None,
) -> tuple[QoSLane, RequestContext | None]:
    resolved_lane = (
        qos_lane
        if qos_lane is not None
        else (request_context.qos_lane if request_context is not None else QoSLane.P0_INTERACTIVE)
    )
    effective_context = (
        replace(request_context, qos_lane=resolved_lane)
        if request_context is not None and request_context.qos_lane != resolved_lane
        else request_context
    )
    return resolved_lane, effective_context


def _target_slot(
    target: ModelTarget,
    *,
    redis_enabled: bool,
    sync_redis: bool = True,
    lease_ttl_seconds: float | None = None,
    tenant_id: int | None = None,
    tenant_max_concurrency: int | None = None,
    qos_lane: QoSLane = QoSLane.P0_INTERACTIVE,
):
    ttl = lease_ttl_seconds if lease_ttl_seconds is not None else float(target.first_token_timeout_seconds + target.stream_idle_timeout_seconds + 60)
    resolved_tenant_conc = tenant_max_concurrency if tenant_max_concurrency is not None else target.tenant_max_concurrency
    wait_cap = 5.0 if qos_lane == QoSLane.P2_BACKGROUND else 30.0
    return guarded_target_slot(
        target.model_id,
        target.provider_id,
        max_concurrency=target.max_concurrency,
        wait_timeout_seconds=min(float(target.first_token_timeout_seconds), wait_cap),
        lease_ttl_seconds=ttl,
        redis_enabled=redis_enabled,
        sync_redis=sync_redis,
        tenant_id=tenant_id,
        tenant_max_concurrency=resolved_tenant_conc,
        qos_lane=qos_lane,
    )


async def _failover_or_cooldown(
    exc: Exception, target: ModelTarget, remaining: Sequence[ModelTarget], slot: TargetSlotGuard, *, redis_enabled: bool, emitted: bool = False
) -> bool:
    return await handle_target_failure(
        exc, model_id=target.model_id, current_context_window=target.context_window,
        remaining_context_windows=[c.context_window for c in remaining],
        is_probe=slot.is_probe, redis_enabled=redis_enabled, emitted_to_caller=emitted,
        provider_id=target.provider_id,
    )


def _mark_flag(exc: BaseException, attr: str) -> None:
    with suppress(Exception):
        setattr(exc, attr, True)


def _reraise_normalized(exc: Exception, *, phase: str = "first_token", emitted: bool = False) -> None:
    norm = _normalize_error(exc, phase=phase)
    if emitted:
        _mark_flag(norm, "_gateway_emitted_data")
    if norm is not exc:
        raise norm from exc
    raise exc


@dataclass
class GatewayStreamedResponse(StreamedResponse):
    """原生 OpenAIStreamedResponse / OpenAIResponsesStreamedResponse 的薄 B2B 弹性装饰流。"""

    _gateway: "GatewayModel"
    _messages: list[ModelMessage]
    _model_settings: Mapping[str, Any]
    _candidates: list[ModelTarget]
    _model_name: str = field(init=False)
    _provider_url: str = field(init=False)
    _provider_name: str = field(init=False)
    _timestamp: datetime = field(default_factory=lambda: datetime.now(UTC), init=False)
    _active_inner: StreamedResponse | None = field(default=None, init=False, repr=False)
    _raw_model_request_parameters: ModelRequestParameters = field(init=False, repr=False)

    def __post_init__(self) -> None:
        p = self._candidates[0]
        self._model_name, self._provider_url, self._provider_name = p.external_id, p.base_url, p.provider_kind
        self._raw_model_request_parameters = self.model_request_parameters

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

    async def close_stream(self) -> None:
        if self._active_inner is not None:
            with suppress(Exception):
                await self._active_inner.cancel()

    async def aclose(self) -> None:
        if self._event_iterator is not None and callable(close_fn := getattr(self._event_iterator, "aclose", None)):
            with suppress(Exception):
                await close_fn()
        await self.close_stream()

    def _reset_for_next_candidate(self) -> None:
        self.__dict__.pop("_parts_manager", None)
        self.model_request_parameters = self._raw_model_request_parameters
        self._usage, self._usage_received, self.state = RequestUsage(), None, "complete"
        self.provider_response_id = self.provider_details = self.finish_reason = self._active_inner = None

    def _sync_from_inner(self, inner: StreamedResponse, target: ModelTarget, *, ttft_ms: int) -> None:
        self._model_name = inner.model_name or target.external_id
        self._provider_url, self._provider_name = inner.provider_url or target.base_url, target.provider_kind
        self.provider_response_id, self.finish_reason, self.state = inner.provider_response_id, inner.finish_reason, inner.state
        self.canonical_system, self.pricing_provider = inner.canonical_system, inner.pricing_provider
        self._usage, self._usage_received = inner._usage, inner._usage_received
        inner_details = inner.provider_details
        if self.finish_reason is None and not self._parts_manager.get_parts():
            fb = inner.get()
            self.finish_reason, inner_details = fb.finish_reason, fb.provider_details or inner_details
        usage_reported = inner._usage_received is True or (
            inner._usage_received is None and inner._usage.has_values() and inner._usage.unmeasured_requests == 0
        )
        self.provider_details = _stamp_details(
            inner_details, target=target, model_name=self._model_name, usage=inner._usage,
            usage_reported=usage_reported, ttft_ms=ttft_ms, upstream_id=self.provider_response_id,
        )

    async def _stream_target_once(self, target: ModelTarget) -> AsyncIterator[ModelResponseStreamEvent]:
        pool = get_provider_client_pool()
        messages = strip_thinking_for_policy(self._messages, target.dialect.reasoning_history_policy)
        settings = self._gateway.build_target_settings(target, self._model_settings, stream=True)
        started, loop = time.perf_counter(), asyncio.get_running_loop()
        first_deadline, received_any, ttft_ms = loop.time() + float(target.first_token_timeout_seconds), False, None
        self._model_name, self._provider_url, self._provider_name = target.external_id, target.base_url, target.provider_kind

        await verify_provider_target_fresh(target.provider_id, target.provider_version)
        async with pool.borrow_openai_client(
            target.transport_profile(),
            auth_type=target.auth_type,
            auth_config=target.auth_config,
            encrypted_credentials=target.encrypted_credentials,
            request_context=self._gateway._request_context,
        ) as lease:
            assert lease.openai_client is not None
            delegate = (
                self._gateway.build_delegate_model(target)
                if "build_delegate_model" in self._gateway.__dict__
                else self._gateway.build_delegate_model(target, openai_client=lease.openai_client)
            )
            abort_event = asyncio.Event()
            aborted_reason: list[str] = []

            def _on_abort(reason: str) -> None:
                aborted_reason.append(reason)
                abort_event.set()

            lease.register_abort_callback(_on_abort)
            if abort_event.is_set():
                raise ClientRevokedError(target.provider_id, aborted_reason[0] if aborted_reason else "revoked")

            stream_cm = delegate.request_stream(messages, settings, self._raw_model_request_parameters)
            try:
                inner = await asyncio.wait_for(stream_cm.__aenter__(), timeout=max(0.01, first_deadline - loop.time()))
            except Exception as exc:
                if abort_event.is_set():
                    raise ClientRevokedError(target.provider_id, aborted_reason[0] if aborted_reason else "revoked") from exc
                _reraise_normalized(exc, phase="first_token")

            self._active_inner = inner
            self.model_request_parameters = inner.model_request_parameters
            self.__dict__["_parts_manager"] = inner._parts_manager
            exit_exc: tuple[Any, Any, Any] = (None, None, None)
            try:
                if self.cancelled:
                    with suppress(Exception):
                        await inner.cancel()
                    return
                it = inner._get_event_iterator()
                while True:
                    if abort_event.is_set():
                        with suppress(Exception):
                            await inner.cancel()
                        raise ClientRevokedError(target.provider_id, aborted_reason[0] if aborted_reason else "revoked")
                    step_timeout = float(target.stream_idle_timeout_seconds) if received_any else max(0.01, first_deadline - loop.time())
                    try:
                        event = await asyncio.wait_for(anext(it), timeout=step_timeout)
                    except StopAsyncIteration:
                        break
                    except TimeoutError as exc:
                        err = ProviderTimeoutError("模型上游响应超时", phase="stream_idle" if received_any else "first_token")
                        if received_any:
                            _mark_flag(err, "_gateway_emitted_data")
                        raise err from exc
                    if abort_event.is_set():
                        with suppress(Exception):
                            await inner.cancel()
                        raise ClientRevokedError(target.provider_id, aborted_reason[0] if aborted_reason else "revoked")
                    if not received_any:
                        received_any, ttft_ms = True, round((time.perf_counter() - started) * 1000)
                    yield event
                self._sync_from_inner(inner, target, ttft_ms=ttft_ms if ttft_ms is not None else round((time.perf_counter() - started) * 1000))
            except ClientRevokedError as exc:
                exit_exc = (type(exc), exc, exc.__traceback__)
                raise
            except BaseException as exc:
                exit_exc = (type(exc), exc, exc.__traceback__)
                if abort_event.is_set():
                    raise ClientRevokedError(target.provider_id, aborted_reason[0] if aborted_reason else "revoked") from exc
                if isinstance(exc, Exception):
                    _reraise_normalized(exc, phase="stream_idle" if received_any else "first_token", emitted=received_any)
                raise
            finally:
                self._active_inner = None
                with suppress(Exception):
                    await stream_cm.__aexit__(*exit_exc)

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        registry, last_error = get_resilience_registry(), None
        for idx, target in enumerate(self._candidates):
            if self.cancelled:
                return
            remaining, emitted = self._candidates[idx + 1 :], False
            try:
                async with _target_slot(
                    target,
                    redis_enabled=self._gateway.redis_enabled,
                    sync_redis=False,
                    tenant_id=self._gateway.tenant_id,
                    tenant_max_concurrency=self._gateway.tenant_max_concurrency,
                    qos_lane=self._gateway.qos_lane,
                ) as slot:
                    try:
                        async for event in self._stream_target_once(target):
                            emitted = True
                            yield event
                    except FAILOVER_EXCEPTIONS as exc:
                        if self.cancelled:
                            raise
                        last_error = exc
                        if await _failover_or_cooldown(exc, target, remaining, slot, redis_enabled=self._gateway.redis_enabled, emitted=emitted):
                            self._reset_for_next_candidate()
                            continue
                        if idx > 0:
                            _mark_flag(exc, "_gateway_failed_over")
                        raise
                    if self.cancelled:
                        return
                    slot.succeeded = True
                    ttft_val = (self.provider_details or {}).get("ttft_ms")
                    await registry.record_success(
                        target.model_id,
                        is_probe=slot.is_probe,
                        ttft_ms=float(ttft_val) if isinstance(ttft_val, (int, float)) else None,
                        redis_enabled=self._gateway.redis_enabled,
                        provider_id=target.provider_id,
                    )
                    self._gateway.record_served_target(target)
                    return
            except ModelCircuitOpenError as exc:
                if self.cancelled:
                    raise
                last_error = exc
                if remaining and not emitted:
                    self._reset_for_next_candidate()
                    continue
                if idx > 0:
                    _mark_flag(exc, "_gateway_failed_over")
                raise
        if last_error is not None:
            if len(self._candidates) > 1:
                _mark_flag(last_error, "_gateway_failed_over")
            raise last_error


class GatewayModel(Model):
    """委托原生 OpenAIChatModel / OpenAIResponsesModel 的薄 B2B 弹性装饰器：有界并发、半开熔断与多目标 Fallback。"""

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
        tenant_max_concurrency: int | None = None,
        qos_lane: QoSLane | None = None,
    ) -> None:
        self._model_name, self.targets = model_name, tuple(targets)
        self._temperature, self._max_tokens = temperature, max_tokens
        self._thinking_mode = thinking_mode or ModelThinkingMode.AUTO
        self.qos_lane, effective_context = _resolve_qos_context(qos_lane, request_context)
        self._session_id, self._request_context = session_id, effective_context
        self.redis_enabled, self._extra_body = redis_enabled, dict(extra_body or {})
        self.tenant_id: int | None = effective_context.tenant_id if effective_context is not None else None
        self.tenant_max_concurrency: int | None = tenant_max_concurrency
        self.last_served_model_id: int | None = None
        self.last_served_provider_id: int | None = None
        default_settings: ModelSettings = {}
        primary_allows_sampling = (
            not self.targets
            or allows_sampling_params(
                self.targets[0].dialect,
                self._thinking_mode,
                provider_kind=self.targets[0].provider_kind,
                external_id=self.targets[0].external_id,
                has_reasoning=self.targets[0].has_reasoning,
            )
        )
        if temperature is not None and primary_allows_sampling:
            default_settings["temperature"] = float(temperature)
        if max_tokens is not None:
            default_settings["max_tokens"] = int(max_tokens)
        super().__init__(settings=default_settings or None, profile=_build_target_profile(self.targets[0]) if self.targets else _DEFAULT_PROFILE)

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def system(self) -> str:
        return "openai"

    def prepare_request(
        self,
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> tuple[ModelSettings | None, ModelRequestParameters]:
        # 延迟到每个候选目标的原生 delegate.prepare_request 按各自 OpenAIModelProfile 独立装配，避免主目标配置污染备选目标。
        return model_settings, model_request_parameters

    def customize_request_parameters(self, model_request_parameters: ModelRequestParameters) -> ModelRequestParameters:
        return model_request_parameters

    def record_served_target(self, target: ModelTarget) -> None:
        self.last_served_model_id, self.last_served_provider_id = target.model_id, target.provider_id

    def client_for_target(self, target: ModelTarget) -> openai.AsyncOpenAI:
        pool = get_provider_client_pool()
        signer = pool.get_signer(
            target.provider_id,
            target.auth_type,
            target.auth_config,
            target.encrypted_credentials,
            provider_version=target.provider_version,
        )
        return pool.get_openai_client(target.transport_profile(), signer, request_context=self._request_context)

    def build_delegate_model(
        self,
        target: ModelTarget,
        *,
        openai_client: openai.AsyncOpenAI | None = None,
    ) -> OpenAIChatModel | OpenAIResponsesModel:
        client = openai_client if openai_client is not None else self.client_for_target(target)
        provider, profile = OpenAIProvider(openai_client=client), _build_target_profile(target)
        if target.provider_kind == ProviderKind.OPENAI_RESPONSES:
            return OpenAIResponsesModel(target.external_id, provider=provider, profile=profile)
        return _GatewayOpenAIChatModel(
            target.external_id,
            provider=provider,
            profile=profile,
            supports_stream_usage=target.dialect.supports_stream_usage,
            initial_in_think=target.dialect.parse_inline_think_tags and target.dialect.initial_in_think,
        )

    def build_target_settings(
        self, target: ModelTarget, model_settings: Mapping[str, Any], *, stream: bool
    ) -> OpenAIChatModelSettings | OpenAIResponsesModelSettings:
        settings: dict[str, Any] = dict(model_settings)
        sampling_allowed = allows_sampling_params(
            target.dialect,
            self._thinking_mode,
            provider_kind=target.provider_kind,
            external_id=target.external_id,
            has_reasoning=target.has_reasoning,
        )
        if sampling_allowed:
            if (temperature := settings.get("temperature", self._temperature)) is not None:
                settings["temperature"] = float(temperature)
        else:
            settings.pop("temperature", None)
            settings.pop("top_p", None)
        if (max_tokens := settings.get("max_tokens", self._max_tokens)) is not None:
            settings["max_tokens"] = int(max_tokens)
        if settings.get("parallel_tool_calls") is not None:
            settings["parallel_tool_calls"] = bool(settings["parallel_tool_calls"])
        elif target.dialect.supports_parallel_tool_calls:
            settings["parallel_tool_calls"] = True

        extra_headers = {str(k): str(v) for k, v in settings["extra_headers"].items()} if isinstance(settings.get("extra_headers"), Mapping) else {}
        if self._session_id:
            settings.setdefault("openai_user", self._session_id)
            if (safe_sid := _safe_header_text(self._session_id)) is not None:
                extra_headers.setdefault("X-Session-Id", safe_sid)
            if target.provider_kind == ProviderKind.OPENAI_RESPONSES or target.dialect.send_prompt_cache_key:
                settings.setdefault("openai_prompt_cache_key", self._session_id)
        if extra_headers:
            settings["extra_headers"] = extra_headers

        extra_body: dict[str, Any] = {}
        thinking_patch = dict(
            build_thinking_payload(
                target.dialect,
                self._thinking_mode,
                provider_kind=target.provider_kind,
                external_id=target.external_id,
                has_reasoning=target.has_reasoning,
            )
        )
        if "reasoning_effort" in thinking_patch:
            settings.setdefault("openai_reasoning_effort", thinking_patch.pop("reasoning_effort"))
        if thinking_patch:
            extra_body.update(thinking_patch)
        extra_body.update(self._extra_body)
        if isinstance(settings.get("extra_body"), Mapping):
            extra_body.update(dict(settings["extra_body"]))
        if extra_body:
            settings["extra_body"] = extra_body

        if stream:
            settings["timeout"] = target.transport_profile().build_timeout()
            settings["first_event_timeout"] = float(target.first_token_timeout_seconds)
        else:
            settings["timeout"] = target.transport_profile().build_timeout(read_seconds=float(target.first_token_timeout_seconds))
        return cast(OpenAIResponsesModelSettings if target.provider_kind == ProviderKind.OPENAI_RESPONSES else OpenAIChatModelSettings, settings)

    async def _ordered_candidates(self) -> list[ModelTarget]:
        if not self.targets:
            return []
        registry = get_resilience_registry()
        await registry.sync_cooldowns_from_redis([t.model_id for t in self.targets], redis_enabled=self.redis_enabled)
        if len(self.targets) <= 1:
            return list(self.targets)
        healthy = [t for t in self.targets if not registry.is_cooling(t.model_id)]
        return healthy if healthy else sorted(self.targets, key=lambda t: registry.cooldown_remaining(t.model_id))

    async def _invoke_target_once(
        self, target: ModelTarget, messages: Sequence[ModelMessage], model_settings: Mapping[str, Any], params: ModelRequestParameters
    ) -> tuple[ModelResponse, int]:
        pool = get_provider_client_pool()
        delegated = strip_thinking_for_policy(messages, target.dialect.reasoning_history_policy)
        settings, started = self.build_target_settings(target, model_settings, stream=False), time.perf_counter()
        await verify_provider_target_fresh(target.provider_id, target.provider_version)
        async with pool.borrow_openai_client(
            target.transport_profile(),
            auth_type=target.auth_type,
            auth_config=target.auth_config,
            encrypted_credentials=target.encrypted_credentials,
            request_context=self._request_context,
        ) as lease:
            assert lease.openai_client is not None
            delegate = (
                self.build_delegate_model(target)
                if "build_delegate_model" in self.__dict__
                else self.build_delegate_model(target, openai_client=lease.openai_client)
            )
            try:
                response = await asyncio.wait_for(delegate.request(delegated, settings, params), timeout=float(target.first_token_timeout_seconds))
            except Exception as exc:
                if lease.is_aborted:
                    raise ClientRevokedError(target.provider_id, lease.abort_reason or "revoked") from exc
                _reraise_normalized(exc, phase="first_token")
        ttft_ms = round((time.perf_counter() - started) * 1000)
        stamped = _stamp_details(
            response.provider_details, target=target, model_name=response.model_name or target.external_id, usage=response.usage,
            usage_reported=bool(response.usage.has_values() and response.usage.unmeasured_requests == 0), ttft_ms=ttft_ms,
            upstream_id=response.provider_response_id,
        )
        return (
            replace(response, model_name=response.model_name or target.external_id, provider_name=target.provider_kind,
                    provider_url=response.provider_url or target.base_url, provider_details=stamped),
            ttft_ms,
        )

    async def request(
        self, messages: list[ModelMessage], model_settings: ModelSettings | None, model_request_parameters: ModelRequestParameters
    ) -> ModelResponse:
        settings_map = dict(merge_model_settings(self.settings, model_settings) or {})
        registry, candidates = get_resilience_registry(), await self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")
        last_error: Exception | None = None
        for idx, target in enumerate(candidates):
            remaining = candidates[idx + 1 :]
            try:
                async with _target_slot(
                    target,
                    redis_enabled=self.redis_enabled,
                    sync_redis=False,
                    tenant_id=self.tenant_id,
                    tenant_max_concurrency=self.tenant_max_concurrency,
                    qos_lane=self.qos_lane,
                ) as slot:
                    try:
                        response, ttft_ms = await self._invoke_target_once(target, messages, settings_map, model_request_parameters)
                    except FAILOVER_EXCEPTIONS as exc:
                        record_gateway_role_usage(
                            self._request_context.call_role if self._request_context is not None else ModelCallRole.PRIMARY.value,
                            calls=1,
                            failed=True,
                        )
                        last_error = exc
                        if await _failover_or_cooldown(exc, target, remaining, slot, redis_enabled=self.redis_enabled):
                            continue
                        if idx > 0:
                            _mark_flag(exc, "_gateway_failed_over")
                        raise
                    except BaseException:
                        record_gateway_role_usage(
                            self._request_context.call_role if self._request_context is not None else ModelCallRole.PRIMARY.value,
                            calls=1,
                            failed=True,
                        )
                        raise
                    req_tokens = int(getattr(response.usage, "total_tokens", 0) or 0) or (
                        int(getattr(response.usage, "input_tokens", 0) or 0) + int(getattr(response.usage, "output_tokens", 0) or 0)
                    )
                    record_gateway_role_usage(
                        self._request_context.call_role if self._request_context is not None else ModelCallRole.PRIMARY.value,
                        calls=1,
                        failed=False,
                        total_tokens=req_tokens,
                    )
                    slot.succeeded = True
                    await registry.record_success(
                        target.model_id,
                        is_probe=slot.is_probe,
                        ttft_ms=float(ttft_ms),
                        redis_enabled=self.redis_enabled,
                        provider_id=target.provider_id,
                    )
                    self.record_served_target(target)
                    return response
            except ModelCircuitOpenError as exc:
                last_error = exc
                if remaining:
                    continue
                if idx > 0:
                    _mark_flag(exc, "_gateway_failed_over")
                raise
        assert last_error is not None
        if len(candidates) > 1:
            _mark_flag(last_error, "_gateway_failed_over")
        raise last_error

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: RunContext[Any] | None = None,
    ) -> AsyncGenerator[StreamedResponse, None]:
        del run_context
        settings_map = dict(merge_model_settings(self.settings, model_settings) or {})
        candidates = await self._ordered_candidates()
        if not candidates:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")
        streamed = GatewayStreamedResponse(model_request_parameters, self, list(messages), settings_map, candidates)
        role_label = self._request_context.call_role if self._request_context is not None else ModelCallRole.PRIMARY.value
        stream_failed = False
        try:
            yield streamed
        except BaseException:
            stream_failed = True
            raise
        finally:
            stream_tokens = 0
            with suppress(Exception):
                u = streamed.usage
                stream_tokens = int(getattr(u, "total_tokens", 0) or 0) or (
                    int(getattr(u, "input_tokens", 0) or 0) + int(getattr(u, "output_tokens", 0) or 0)
                )
            record_gateway_role_usage(role_label, calls=1, failed=stream_failed, total_tokens=stream_tokens)
            await streamed.aclose()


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
    tenant_max_concurrency: int | None = None,
    qos_lane: QoSLane | None = None,
) -> Model:
    """构造委托原生 OpenAIChatModel / OpenAIResponsesModel 的 B2B GatewayModel。"""
    if targets:
        resolved = tuple(targets)
    elif (
        model is not None and provider is not None and model.provider_id == provider.id
        and model.status == provider.status == 1 and model.is_deleted == provider.is_deleted == 0
    ):
        resolved = (build_model_target(model, provider),)
    else:
        raise CustomException(status_code=409, custom_code=10005, detail="模型或推理通道不可用")
    return GatewayModel(
        model_name=resolved[0].external_id, targets=resolved,
        temperature=float(temperature) if temperature is not None else None,
        max_tokens=None if max_output_tokens is ... else max_output_tokens,
        thinking_mode=thinking_mode or ModelThinkingMode.AUTO, session_id=session_id,
        request_context=request_context, redis_enabled=redis_enabled,
        tenant_max_concurrency=tenant_max_concurrency,
        qos_lane=qos_lane,
    )


async def embed_texts(
    target: ModelTarget,
    texts: Sequence[str],
    *,
    dimensions: int | None = None,
    batch_size: int = 32,
    input_type: Literal["query", "document"] = "document",
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
    qos_lane: QoSLane | None = None,
) -> EmbeddingResult:
    """基于 Pydantic AI 原生 OpenAIEmbeddingModel 调用 /embeddings，自动分批并接入供应商三车道并发排队与模型熔断。"""
    if not texts:
        return EmbeddingResult([], dimensions, 0, target.model_id, target.provider_id, 0)
    resolved_lane, effective_context = _resolve_qos_context(qos_lane, request_context)
    registry, started, resolved_dim = get_resilience_registry(), time.perf_counter(), dimensions or target.embedding_dimensions
    batches = [list(texts[i : i + batch_size]) for i in range(0, len(texts), max(1, batch_size))]
    embed_settings: OpenAIEmbeddingSettings | None = (
        OpenAIEmbeddingSettings(dimensions=int(resolved_dim)) if resolved_dim is not None else None
    )
    async with _target_slot(
        target,
        redis_enabled=redis_enabled,
        lease_ttl_seconds=float(target.first_token_timeout_seconds + 60),
        tenant_id=effective_context.tenant_id if effective_context is not None else None,
        qos_lane=resolved_lane,
    ) as slot:
        try:
            pool = get_provider_client_pool()
            await verify_provider_target_fresh(target.provider_id, target.provider_version)
            async with pool.borrow_openai_client(
                target.transport_profile(),
                auth_type=target.auth_type,
                auth_config=target.auth_config,
                encrypted_credentials=target.encrypted_credentials,
                request_context=effective_context,
            ) as lease:
                assert lease.openai_client is not None
                embed_model = OpenAIEmbeddingModel(target.external_id, provider=OpenAIProvider(openai_client=lease.openai_client))
                all_vectors: list[list[float]] = []
                total_input, saw_usage = 0, False
                for batch in batches:
                    if lease.is_aborted:
                        raise ClientRevokedError(target.provider_id, lease.abort_reason or "revoked")
                    try:
                        res = await asyncio.wait_for(
                            embed_model.embed(batch, input_type=input_type, settings=embed_settings),
                            timeout=float(target.first_token_timeout_seconds),
                        )
                    except Exception as exc:
                        if lease.is_aborted:
                            raise ClientRevokedError(target.provider_id, lease.abort_reason or "revoked") from exc
                        _reraise_normalized(exc, phase="first_token")
                    if len(res.embeddings) != len(batch):
                        raise ValueError("Embedding 响应向量数量不匹配")
                    for vec in res.embeddings:
                        if not vec:
                            raise ValueError("Embedding 向量格式无效")
                        all_vectors.append([float(v) for v in vec])
                    if res.usage.has_values() and res.usage.unmeasured_requests == 0:
                        total_input += res.usage.input_tokens
                        saw_usage = True
            slot.succeeded = True
            await registry.record_success(
                target.model_id,
                is_probe=slot.is_probe,
                redis_enabled=redis_enabled,
                provider_id=target.provider_id,
            )
            dim = len(all_vectors[0]) if all_vectors else resolved_dim
            latency_ms = round((time.perf_counter() - started) * 1000)
            return EmbeddingResult(all_vectors, dim, total_input if saw_usage else None, target.model_id, target.provider_id, latency_ms)
        except FAILOVER_EXCEPTIONS as exc:
            await _failover_or_cooldown(exc, target, (), slot, redis_enabled=redis_enabled)
            raise


async def rerank_documents(
    target: ModelTarget,
    query: str,
    documents: Sequence[str],
    *,
    top_n: int | None = None,
    request_context: RequestContext | None = None,
    redis_enabled: bool = False,
    qos_lane: QoSLane | None = None,
) -> RerankResult:
    """通过共享长连接池与 ProviderHttpxAuth 调用 /rerank 接口（兼容 vLLM / SGLang / TEI / Cohere）。"""
    if not documents:
        return RerankResult([], 0, target.model_id, target.provider_id, 0)
    resolved_lane, effective_context = _resolve_qos_context(qos_lane, request_context)
    registry, started = get_resilience_registry(), time.perf_counter()
    async with _target_slot(
        target,
        redis_enabled=redis_enabled,
        lease_ttl_seconds=float(target.first_token_timeout_seconds + 60),
        tenant_id=effective_context.tenant_id if effective_context is not None else None,
        qos_lane=resolved_lane,
    ) as slot:
        try:
            pool = get_provider_client_pool()
            payload: dict[str, Any] = {"model": target.external_id, "query": query, "documents": list(documents)}
            if top_n is not None:
                payload["top_n"] = int(top_n)
            await verify_provider_target_fresh(target.provider_id, target.provider_version)
            async with pool.borrow(
                target.transport_profile(),
                auth_type=target.auth_type,
                auth_config=target.auth_config,
                encrypted_credentials=target.encrypted_credentials,
            ) as lease:
                assert lease.signer is not None
                try:
                    response = await lease.client.post(
                        target.endpoint_url(target.dialect.rerank_path),
                        json=payload,
                        headers={"Accept": "application/json"},
                        auth=ProviderHttpxAuth(lease.signer, http_client=lease.client, context=effective_context),
                    )
                except httpx.TimeoutException as exc:
                    raise ProviderTimeoutError("Rerank 请求超时", phase="first_token") from exc
                except httpx.RequestError as exc:
                    if lease.is_aborted:
                        raise ClientRevokedError(target.provider_id, lease.abort_reason or "revoked") from exc
                    raise ProviderConnectionError("Rerank 连接失败") from exc
            if response.status_code != 200:
                raise _parse_error_response(response)
            data = response.json()
            raw_list = data.get("results") if isinstance(data, dict) else data if isinstance(data, list) else None
            if not isinstance(raw_list, list):
                raise ValueError("Rerank 响应格式无效")
            parsed_items = sorted(
                (
                    RerankItem(
                        int(e.get("index", 0)),
                        float(e.get("relevance_score", e.get("score", 0.0))),
                        e["document"].get("text") if isinstance(e.get("document"), dict) else (
                            e.get("document") if isinstance(e.get("document"), str) else None
                        ),
                    )
                    for e in raw_list
                    if isinstance(e, dict)
                ),
                key=lambda it: it.score,
                reverse=True,
            )
            usage = data.get("usage") if isinstance(data, dict) else None
            in_tokens = usage.get("total_tokens") if isinstance(usage, dict) and isinstance(usage.get("total_tokens"), int) else None
            slot.succeeded = True
            await registry.record_success(
                target.model_id,
                is_probe=slot.is_probe,
                redis_enabled=redis_enabled,
                provider_id=target.provider_id,
            )
            latency_ms = round((time.perf_counter() - started) * 1000)
            return RerankResult(parsed_items[:top_n] if top_n is not None else parsed_items, in_tokens, target.model_id, target.provider_id, latency_ms)
        except (ProviderStatusError, ProviderConnectionError, ProviderTimeoutError) as exc:
            await _failover_or_cooldown(exc, target, (), slot, redis_enabled=redis_enabled)
            raise


def register_provider_lifecycle() -> None:
    register_shutdown_hook("provider_gateway", shutdown_provider_gateway)


def invalidate_provider_client_sync(
    provider_id: int,
    *,
    abort_active: bool = False,
    reason: str = "config_changed",
    revoked_version: int | None = None,
) -> int:
    """同步立即推进本进程供应商连接池撤销水位并退役旧客户端（供跨进程控制流回调零延迟生效）。"""
    return get_provider_client_pool().invalidate(
        provider_id,
        abort_active=abort_active,
        reason=reason,
        revoked_version=revoked_version,
    )


async def invalidate_provider_client(
    provider_id: int,
    *,
    abort_active: bool = False,
    reason: str = "config_changed",
    revoked_version: int | None = None,
    drain_timeout_seconds: float | None = None,
) -> list[Exception]:
    """异步失效并按需中止/排空本进程指定供应商连接池客户端（对外统一门面，不暴露 client_pool 私有实现）。"""
    return await get_provider_client_pool().invalidate_async(
        provider_id,
        abort_active=abort_active,
        reason=reason,
        revoked_version=revoked_version,
        drain_timeout_seconds=drain_timeout_seconds,
    )


_PROVIDER_AUTHORITY_SESSIONS: PluginSlot[async_sessionmaker[AsyncSession]] = PluginSlot(
    "providers.gateway.authority_sessions"
)


def register_provider_authority_sessions(
    sessions: async_sessionmaker[AsyncSession] | None,
) -> None:
    """注册用于供应商版本权威校验的异步会话工厂（由装配入口注册）。"""
    _PROVIDER_AUTHORITY_SESSIONS.set(sessions)


async def verify_provider_target_fresh(
    provider_id: int,
    provider_version: int,
    *,
    sessions: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    """借用连接前对照数据库权威版本/状态与凭据指纹对账：
    - 缺失/停用/删除或凭据已变更：立即中止受影响的旧版本在途流；
    - 普通配置变更（凭据未变）：立即封禁旧版本新借并推进连接池水位，但允许已在途旧流优雅排空。
    """
    session_factory = sessions if sessions is not None else _PROVIDER_AUTHORITY_SESSIONS.get()
    if session_factory is None or int(provider_id) <= 0:
        return
    with system_cross_tenant_scope("verify_provider_target_fresh"):
        async with session_factory() as db:
            row = (
                await db.execute(
                    select(
                        ProviderConnection.version,
                        ProviderConnection.status,
                        ProviderConnection.is_deleted,
                        ProviderConnection.auth_type,
                        ProviderConnection.encrypted_credentials,
                    ).where(ProviderConnection.id == int(provider_id))
                )
            ).one_or_none()
    pool = get_provider_client_pool()
    if row is None:
        await pool.invalidate_async(
            int(provider_id),
            abort_active=True,
            reason="provider_missing",
            revoked_version=max(0, int(provider_version)),
        )
        raise ClientRevokedError(int(provider_id), "provider_missing")
    db_version = int(row[0] or 0)
    db_status = int(row[1] or 0)
    db_deleted = int(row[2] or 0)
    db_auth_type = row[3]
    db_encrypted_creds = row[4]
    if db_deleted != 0 or db_status != 1:
        reason = "provider_deleted" if db_deleted != 0 else "provider_disabled"
        await pool.invalidate_async(
            int(provider_id),
            abort_active=True,
            reason=reason,
            revoked_version=max(db_version, int(provider_version)),
        )
        raise ClientRevokedError(int(provider_id), reason)
    db_fp = credential_fingerprint(db_auth_type, db_encrypted_creds)
    await pool.reconcile_provider_version_async(
        int(provider_id),
        db_version=db_version,
        db_cred_fingerprint=db_fp,
        default_abort_reason="provider_version_stale",
    )
    if db_version > int(provider_version):
        pool.invalidate(
            int(provider_id),
            abort_active=False,
            reason="provider_version_stale",
            revoked_version=max(0, db_version - 1),
        )
        raise ClientRevokedError(int(provider_id), "provider_version_stale")


async def sync_provider_pool_versions_from_db(
    sessions: async_sessionmaker[AsyncSession],
) -> int:
    """将进程连接池内已缓存/跟踪的所有供应商与数据库权威版本/状态与凭据指纹对账，弥补 Redis 断连、超窗或禁用的漏播。"""
    pool = get_provider_client_pool()
    tracked_ids = sorted(pid for pid in pool.tracked_provider_ids() if int(pid) > 0)
    if not tracked_ids:
        return 0
    with system_cross_tenant_scope("sync_provider_pool_versions_from_db"):
        async with sessions() as db:
            rows = (
                await db.execute(
                    select(
                        ProviderConnection.id,
                        ProviderConnection.version,
                        ProviderConnection.status,
                        ProviderConnection.is_deleted,
                        ProviderConnection.auth_type,
                        ProviderConnection.encrypted_credentials,
                    ).where(ProviderConnection.id.in_(tracked_ids))
                )
            ).all()
    by_id: dict[int, tuple[int, int, int, str | None, str | None]] = {
        int(row[0]): (int(row[1] or 0), int(row[2] or 0), int(row[3] or 0), row[4], row[5])
        for row in rows
    }
    invalidated = 0
    for pid in tracked_ids:
        known_ver = pool.highest_known_version(pid)
        rec = by_id.get(pid)
        if rec is None:
            await pool.invalidate_async(
                pid,
                abort_active=True,
                reason="provider_missing_db_sync",
                revoked_version=max(0, known_ver if known_ver is not None else 0),
            )
            invalidated += 1
            continue
        db_version, db_status, db_deleted, db_auth_type, db_encrypted_creds = rec
        if db_deleted != 0 or db_status != 1:
            reason = "provider_deleted_db_sync" if db_deleted != 0 else "provider_disabled_db_sync"
            await pool.invalidate_async(
                pid,
                abort_active=True,
                reason=reason,
                revoked_version=max(db_version, known_ver if known_ver is not None else 0),
            )
            invalidated += 1
            continue
        db_fp = credential_fingerprint(db_auth_type, db_encrypted_creds)
        reconciled = await pool.reconcile_provider_version_async(
            pid,
            db_version=db_version,
            db_cred_fingerprint=db_fp,
            default_abort_reason="provider_version_db_sync",
        )
        if reconciled > 0:
            invalidated += 1
    return invalidated


async def shutdown_provider_gateway() -> None:
    await close_all_provider_clients()
