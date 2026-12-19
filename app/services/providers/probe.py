# -*- coding: utf-8 -*-
"""内网与云端供应商及逻辑模型轻量连通性探测（零后台队列、零能力矩阵探测）。"""

import asyncio
import time

import httpx
from pydantic_ai.direct import model_request
from pydantic_ai.exceptions import (
    ModelAPIError, ModelConnectionError, ModelHTTPError, ModelQuotaExceededError,
    ModelRequestTimeout, ModelTimeoutError, OutputTokenLimitExceeded, UnexpectedModelBehavior,
)
from pydantic_ai.messages import ModelRequest
from pydantic_ai.models import Model
from pydantic_ai.settings import ModelSettings

from app.core.enums.model import ModelCallRole, ModelKind, ModelProbeFailure
from app.models.provider import ModelCatalog, ProviderConnection
from app.schemas.provider import ConnectionTestOut, ModelTestOut
from app.services.providers.auth import AuthSigner, RequestContext
from app.services.providers.client_pool import TransportProfile, get_provider_client_pool
from app.services.providers.dialects import (
    ModelCircuitOpenError, ProviderConnectionError, ProviderStatusError, ProviderTimeoutError, public_reasoning_text,
)
from app.services.providers.gateway import (
    ModelTarget, build_chat_model, build_model_target, embed_texts, reported_detailed_usage, rerank_documents,
)

_CHAT_PING_MAX_TOKENS = 64


def _failure_for_status(status: int) -> ModelProbeFailure:
    if status in {401, 403}:
        return ModelProbeFailure.AUTHENTICATION
    if status == 404:
        return ModelProbeFailure.MODEL_NOT_FOUND
    if status == 408:
        return ModelProbeFailure.TIMEOUT
    if status in {400, 422}:
        return ModelProbeFailure.INVALID_REQUEST
    if status in {402, 429}:
        return ModelProbeFailure.RATE_LIMIT
    return ModelProbeFailure.UPSTREAM if status >= 500 else ModelProbeFailure.INVALID_RESPONSE


def _classify_probe_exception(exc: Exception) -> tuple[ModelProbeFailure, int | None]:
    if isinstance(exc, (TimeoutError, ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, httpx.TimeoutException)):
        status = getattr(exc, "status_code", None)
        return ModelProbeFailure.TIMEOUT, int(status) if isinstance(status, int) else None
    if isinstance(exc, (ProviderConnectionError, ModelConnectionError, httpx.RequestError)):
        return ModelProbeFailure.NETWORK, None
    if isinstance(exc, ModelQuotaExceededError):
        status = getattr(exc, "status_code", None)
        return ModelProbeFailure.RATE_LIMIT, int(status) if isinstance(status, int) else None
    if isinstance(exc, (ModelCircuitOpenError, ProviderStatusError, ModelHTTPError)):
        status = int(exc.status_code)
        return _failure_for_status(status), status
    if isinstance(exc, OutputTokenLimitExceeded):
        return ModelProbeFailure.OUTPUT_LIMIT, None
    if isinstance(exc, (UnexpectedModelBehavior, ModelAPIError, NotImplementedError, ValueError, TypeError, KeyError, AttributeError)):
        return ModelProbeFailure.INVALID_RESPONSE, None
    raise exc


def _resolve_target(model: ModelCatalog | None, provider: ProviderConnection | None, target: ModelTarget | None) -> ModelTarget:
    if target is not None:
        return target
    if model is not None and provider is not None:
        return build_model_target(model, provider)
    raise ValueError("缺少有效的模型目标配置")


async def probe_provider(provider: ProviderConnection, client: httpx.AsyncClient | None = None) -> ConnectionTestOut:
    """请求上游模型列表（GET /models），校验鉴权、端点可达性并返回脱敏模型清单。"""
    started = time.perf_counter()
    pool = get_provider_client_pool()
    connect_timeout = int(provider.connect_timeout_seconds or 5)
    first_token_timeout = int(provider.first_token_timeout_seconds or 120)
    stream_idle_timeout = int(provider.stream_idle_timeout_seconds or 30)
    profile = TransportProfile(
        provider_id=int(provider.id or 0),
        base_url=provider.base_url,
        connect_timeout_seconds=connect_timeout,
        first_token_timeout_seconds=first_token_timeout,
        stream_idle_timeout_seconds=stream_idle_timeout,
        provider_version=int(getattr(provider, "version", 0) or 0),
    )
    url = f"{provider.base_url.rstrip('/')}/models"

    def _fail(reason: str, status: int | None = None) -> ConnectionTestOut:
        return ConnectionTestOut(
            available=False, latency_ms=round((time.perf_counter() - started) * 1000), upstream_status_code=status, failure=reason  # ty: ignore[invalid-argument-type]
        )

    async def _run_probe(active_client: httpx.AsyncClient, signer: AuthSigner) -> ConnectionTestOut:
        headers = await signer.sign("GET", url, {"Accept": "application/json"}, b"", client=active_client)
        response = await active_client.get(url, headers=headers, timeout=float(min(first_token_timeout, 30)))
        status = response.status_code
        if status in {401, 403}:
            return _fail("authentication", status)
        if status == 429:
            return _fail("rate_limit", status)
        if status in {404, 405, 501}:
            return _fail("model_list_unavailable", status)
        if status >= 500:
            return _fail("upstream", status)
        if status != 200:
            return _fail("invalid_response", status)

        data = response.json()
        models_raw = data.get("data") if isinstance(data, dict) else None
        if not isinstance(models_raw, list):
            return _fail("invalid_response", status)

        model_ids: list[str] = []
        model_names: dict[str, str] = {}
        model_context_windows: dict[str, int] = {}
        for item in models_raw:
            raw_id = item.get("id") if isinstance(item, dict) else None
            if not isinstance(raw_id, str) or not raw_id.strip():
                continue
            cleaned = raw_id.strip()
            model_ids.append(cleaned)
            display = item.get("display_name") or item.get("name")
            if isinstance(display, str) and display.strip() and display.isprintable():
                model_names[cleaned] = display.strip()
            for cw_key in ("max_model_len", "context_length", "context_window", "max_context_length", "input_token_limit"):
                raw_cw = item.get(cw_key)
                if isinstance(raw_cw, int) and not isinstance(raw_cw, bool) and 512 <= raw_cw <= 10_000_000:
                    model_context_windows[cleaned] = int(raw_cw)
                    break

        return ConnectionTestOut(
            available=True,
            latency_ms=round((time.perf_counter() - started) * 1000),
            upstream_status_code=status,
            model_count=len(model_ids),
            models=model_ids,
            model_names=model_names,
            model_context_windows=model_context_windows,
        )

    try:
        if client is not None:
            signer = pool.get_signer(
                int(provider.id or 0),
                provider.auth_type,
                provider.auth_config,
                provider.encrypted_credentials,
                provider_version=profile.provider_version,
            )
            return await _run_probe(client, signer)
        async with pool.borrow(
            profile,
            auth_type=provider.auth_type,
            auth_config=provider.auth_config,
            encrypted_credentials=provider.encrypted_credentials,
        ) as lease:
            assert lease.signer is not None
            return await _run_probe(lease.client, lease.signer)
    except httpx.TimeoutException:
        return _fail("timeout")
    except httpx.RequestError:
        return _fail("network")
    except (ValueError, KeyError, TypeError):
        return _fail("invalid_response")


async def probe_model(
    model: ModelCatalog | None = None,
    provider: ProviderConnection | None = None,
    *,
    target: ModelTarget | None = None,
    chat_model: Model | None = None,
) -> ModelTestOut:
    """按模型模态执行单次轻量连通性 Ping（chat 发 'Hi'、embedding 单条文本、rerank 单条文档）。"""
    active_target = _resolve_target(model, provider, target)
    kind = ModelKind(active_target.model_kind)
    started = time.perf_counter()
    status: int | None = None
    failure: ModelProbeFailure | None = None
    in_tok = out_tok = cached_tok = reason_tok = ttft_ms = emb_dim = None
    reasoning_detected = False

    try:
        if kind == ModelKind.EMBEDDING:
            emb = await embed_texts(active_target, ["hello world"])
            in_tok, emb_dim = emb.input_tokens, emb.dimensions
            if not emb.embeddings or not emb.dimensions:
                failure = ModelProbeFailure.INVALID_RESPONSE
        elif kind == ModelKind.RERANK:
            rr = await rerank_documents(active_target, "ping", ["ping"], top_n=1)
            in_tok = rr.input_tokens
            if not rr.results:
                failure = ModelProbeFailure.INVALID_RESPONSE
        else:
            active_chat = chat_model or build_chat_model(
                targets=[active_target],
                max_output_tokens=_CHAT_PING_MAX_TOKENS,
                request_context=RequestContext(call_role=ModelCallRole.ADMIN_PROBE.value),
            )
            async with asyncio.timeout(float(max(active_target.first_token_timeout_seconds, 30) + 5)):
                response = await model_request(
                    active_chat,
                    [ModelRequest.user_text_prompt("Hi")],
                    model_settings=ModelSettings(max_tokens=_CHAT_PING_MAX_TOKENS),
                )
            details = reported_detailed_usage(response)
            in_tok, out_tok = details["input_tokens"], details["output_tokens"]
            cached_tok, reason_tok, ttft_ms = details["cached_input_tokens"], details["reasoning_tokens"], details["ttft_ms"]
            reasoning_text = public_reasoning_text(response).strip()
            reasoning_detected = bool(reasoning_text or (reason_tok is not None and reason_tok > 0))
            if not ((response.text or "").strip() or reasoning_text):
                failure = ModelProbeFailure.OUTPUT_LIMIT if response.finish_reason == "length" else ModelProbeFailure.INVALID_RESPONSE
    except Exception as exc:
        failure, status = _classify_probe_exception(exc)

    return ModelTestOut(
        model_id=active_target.model_id,
        external_id=active_target.external_id,
        available=failure is None,
        latency_ms=round((time.perf_counter() - started) * 1000),
        ttft_ms=ttft_ms,
        upstream_status_code=status,
        input_tokens=in_tok,
        output_tokens=out_tok,
        cached_input_tokens=cached_tok,
        reasoning_tokens=reason_tok,
        reasoning_detected=reasoning_detected,
        embedding_dimensions=emb_dim,
        failure=failure,
    )
