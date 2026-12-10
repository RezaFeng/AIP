# -*- coding: utf-8 -*-
"""内网多模态模型统一连通性与能力探测（复用 gateway 执行平面，支持并发一键验证）。"""

import asyncio
from collections.abc import Sequence
import base64
import re
import time

import httpx
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage

from app.core.enums.model import ModelCapability, ModelKind, ModelProbeFailure, ProviderKind
from app.models.provider import ModelCatalog, ProviderConnection
from app.schemas.provider import ConnectionTestOut, ModelTestOut, ProbeCapability
from app.services.providers.client_pool import TransportProfile, get_provider_client_pool
from app.services.providers.dialects import (
    EndpointCircuitOpenError,
    ProviderConnectionError,
    ProviderStatusError,
    ProviderTimeoutError,
    public_reasoning_text,
)
from app.services.providers.gateway import (
    ResolvedEndpoint,
    build_chat_model,
    embed_texts,
    parse_ocr,
    reported_detailed_usage,
    rerank_documents,
    resolve_single_endpoint,
)

CAPABILITY_PROBE_MAX_OUTPUT_TOKENS = 512
_PROBE_CONCURRENCY = 4

VERIFY_TOOL = {
    "type": "function",
    "function": {
        "name": "verify_capability",
        "description": "验证模型是否可以调用工具",
        "parameters": {
            "type": "object",
            "properties": {
                "value": {
                    "type": "string",
                    "description": "固定验证值",
                },
            },
            "required": ["value"],
        },
    },
}

STRUCTURED_SCHEMA = {
    "title": "VerifyStructuredOutput",
    "description": "返回固定验证值",
    "type": "object",
    "properties": {
        "value": {
            "type": "string",
            "enum": ["ping"],
            "description": "固定验证值",
        },
    },
    "required": ["value"],
    "additionalProperties": False,
}

# 固定的 64x64 红、绿、蓝、黄四象限 PNG（零外部依赖）
VISION_IMAGE_BASE64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAIAAAAlC+aJAAAAVElEQVR42u3PsQkAMADDsPz/dHpDhwwtAu9GaTItfTwAAAAAAAAAAAAAAAAAAAAAAAAAAACADwHrQ5tp"
    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAADXHfsF7R5fMRs4AAAAAElFTkSuQmCC"
)
VISION_IMAGE_URL = f"data:image/png;base64,{VISION_IMAGE_BASE64}"
VISION_IMAGE_BYTES = base64.b64decode(VISION_IMAGE_BASE64)


def _failure_for_status(status: int) -> ModelProbeFailure:
    if status in {401, 403}:
        return ModelProbeFailure.AUTHENTICATION
    if status == 404:
        return ModelProbeFailure.MODEL_NOT_FOUND
    if status in {400, 422}:
        return ModelProbeFailure.INVALID_REQUEST
    if status == 429:
        return ModelProbeFailure.RATE_LIMIT
    return ModelProbeFailure.UPSTREAM if status >= 500 else ModelProbeFailure.INVALID_RESPONSE


def _output_limited(message: AIMessage) -> bool:
    metadata = message.response_metadata or {}
    return metadata.get("finish_reason") in {"length", "max_tokens", "MAX_TOKENS"} or metadata.get("stop_reason") == "max_tokens"


async def probe_provider(provider: ProviderConnection, client: httpx.AsyncClient | None = None) -> ConnectionTestOut:
    """请求内网推理通道模型列表（GET /models），返回模型清单与脱敏诊断结果。"""
    started = time.perf_counter()
    pool = get_provider_client_pool()
    profile = TransportProfile(
        provider_id=provider.id,
        base_url=provider.base_url,
        connect_timeout_seconds=provider.connect_timeout_seconds,
        first_token_timeout_seconds=provider.first_token_timeout_seconds,
        stream_idle_timeout_seconds=provider.stream_idle_timeout_seconds,
        verify_ssl=provider.verify_ssl,
        ca_bundle_path=provider.ca_bundle_path,
    )
    active_client = client or pool.get_client(profile)
    signer = pool.get_signer(
        provider.id,
        provider.auth_type,
        provider.auth_config,
        provider.encrypted_credentials,
    )
    url = f"{provider.base_url.rstrip('/')}/models"
    try:
        headers = await signer.sign("GET", url, {"Accept": "application/json"}, b"", client=active_client)
        response = await active_client.get(url, headers=headers, timeout=float(min(provider.first_token_timeout_seconds, 30)))
        latency_ms = round((time.perf_counter() - started) * 1000)
        status = response.status_code

        # PaddleOCR / TEI 等专用服务可能未实现 /models，尝试 /health 兜底连通性判定
        if status in {404, 405, 501} and provider.kind in {ProviderKind.PADDLEOCR, ProviderKind.TEI}:
            health_url = f"{provider.base_url.rstrip('/')}/health"
            h_headers = await signer.sign("GET", health_url, {"Accept": "application/json"}, b"", client=active_client)
            h_resp = await active_client.get(health_url, headers=h_headers, timeout=float(min(provider.connect_timeout_seconds * 2, 15)))
            if h_resp.status_code == 200:
                return ConnectionTestOut(
                    available=True,
                    latency_ms=round((time.perf_counter() - started) * 1000),
                    upstream_status_code=200,
                    model_count=0,
                    models=[],
                    model_names={},
                )

        if status in {401, 403}:
            return ConnectionTestOut(available=False, latency_ms=latency_ms, upstream_status_code=status, failure="authentication")
        if status == 429:
            return ConnectionTestOut(available=False, latency_ms=latency_ms, upstream_status_code=status, failure="rate_limit")
        if status in {404, 405, 501}:
            return ConnectionTestOut(available=False, latency_ms=latency_ms, upstream_status_code=status, failure="model_list_unavailable")
        if status >= 500:
            return ConnectionTestOut(available=False, latency_ms=latency_ms, upstream_status_code=status, failure="upstream")
        if status != 200:
            return ConnectionTestOut(available=False, latency_ms=latency_ms, upstream_status_code=status, failure="invalid_response")

        data = response.json()
        models_raw = data.get("data") if isinstance(data, dict) else None
        if not isinstance(models_raw, list):
            return ConnectionTestOut(available=False, latency_ms=latency_ms, upstream_status_code=status, failure="invalid_response")

        model_ids: list[str] = []
        model_names: dict[str, str] = {}
        for item in models_raw:
            if not isinstance(item, dict):
                continue
            raw_id = item.get("id")
            if not isinstance(raw_id, str) or not raw_id.strip():
                continue
            model_ids.append(raw_id.strip())
            display = item.get("display_name") or item.get("name")
            if isinstance(display, str) and display.strip() and display.isprintable():
                model_names[raw_id.strip()] = display.strip()

        return ConnectionTestOut(
            available=True,
            latency_ms=round((time.perf_counter() - started) * 1000),
            upstream_status_code=status,
            model_count=len(model_ids),
            models=model_ids,
            model_names=model_names,
        )
    except httpx.TimeoutException:
        return ConnectionTestOut(available=False, latency_ms=round((time.perf_counter() - started) * 1000), failure="timeout")
    except httpx.RequestError:
        return ConnectionTestOut(available=False, latency_ms=round((time.perf_counter() - started) * 1000), failure="network")
    except (ValueError, KeyError, TypeError):
        return ConnectionTestOut(available=False, latency_ms=round((time.perf_counter() - started) * 1000), failure="invalid_response")


async def probe_model(
    model: ModelCatalog,
    provider: ProviderConnection,
    *,
    endpoints: Sequence[ResolvedEndpoint] | None = None,
) -> ModelTestOut:
    """按模型模态执行最小真实推理探测（修复推理模型 max_tokens=1 误杀）。"""
    kind = ModelKind(getattr(model, "model_kind", ModelKind.CHAT))
    if kind == ModelKind.EMBEDDING:
        return await probe_capability(model, provider, ModelCapability.EMBEDDING, endpoints=endpoints)
    if kind == ModelKind.RERANK:
        return await probe_capability(model, provider, ModelCapability.RERANK, endpoints=endpoints)
    if kind == ModelKind.OCR:
        return await probe_capability(model, provider, ModelCapability.OCR, endpoints=endpoints)
    return await probe_capability(model, provider, ModelCapability.TEXT, endpoints=endpoints)


async def probe_capability(
    model: ModelCatalog,
    provider: ProviderConnection,
    capability: ProbeCapability,
    *,
    endpoints: Sequence[ResolvedEndpoint] | None = None,
    chat_model: BaseChatModel | None = None,
) -> ModelTestOut:
    """通过统一 gateway 通道验证单项能力，返回脱敏结果与 TTFT / KV-Cache 诊断信息。"""
    resolved_endpoints = tuple(endpoints) if endpoints else (resolve_single_endpoint(model, provider),)
    started = time.perf_counter()
    status: int | None = None
    failure: ModelProbeFailure | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_tokens: int | None = None
    reasoning_tokens: int | None = None
    ttft_ms: int | None = None
    endpoint_id: int | None = resolved_endpoints[0].endpoint_id if resolved_endpoints else None
    embedding_dim: int | None = None

    try:
        if capability == ModelCapability.EMBEDDING:
            emb = await embed_texts(model, resolved_endpoints, ["hello world"])
            endpoint_id = emb.endpoint_id
            input_tokens = emb.input_tokens
            embedding_dim = emb.dimensions
            if not emb.embeddings or not emb.dimensions:
                failure = ModelProbeFailure.INVALID_RESPONSE
        elif capability == ModelCapability.RERANK:
            rr = await rerank_documents(model, resolved_endpoints, "北京", ["北京是中国的首都", "今天天气不错"], top_n=2)
            endpoint_id = rr.endpoint_id
            input_tokens = rr.input_tokens
            if not rr.results:
                failure = ModelProbeFailure.INVALID_RESPONSE
        elif capability == ModelCapability.OCR:
            ocr = await parse_ocr(model, resolved_endpoints, VISION_IMAGE_BYTES, media_type="image/png", prompt="描述图片颜色或文字。")
            endpoint_id = ocr.endpoint_id
            input_tokens = ocr.input_tokens
            output_tokens = ocr.output_tokens
            if not ocr.text and not ocr.raw_blocks:
                failure = ModelProbeFailure.INVALID_RESPONSE
        else:
            active_chat = chat_model or build_chat_model(
                model,
                provider,
                endpoints=resolved_endpoints,
                max_output_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
            )
            timeout_limit = float(max(provider.first_token_timeout_seconds, 30) + 5)
            async with asyncio.timeout(timeout_limit):
                if capability == ModelCapability.STREAMING:
                    saw_text = False
                    output_limited = False
                    last_chunk: AIMessage | None = None
                    async for chunk in active_chat.astream([HumanMessage(content="Reply with OK.")], max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS):
                        last_chunk = chunk
                        output_limited = output_limited or _output_limited(chunk)
                        if chunk.text.strip() or public_reasoning_text(chunk).strip():
                            saw_text = True
                        details = reported_detailed_usage(chunk)
                        if details["input_tokens"] is not None:
                            input_tokens = details["input_tokens"]
                        if details["output_tokens"] is not None:
                            output_tokens = details["output_tokens"]
                        if details["cached_input_tokens"] is not None:
                            cached_tokens = details["cached_input_tokens"]
                        if details["reasoning_tokens"] is not None:
                            reasoning_tokens = details["reasoning_tokens"]
                        if details["ttft_ms"] is not None and ttft_ms is None:
                            ttft_ms = details["ttft_ms"]
                        if details["endpoint_id"] is not None:
                            endpoint_id = details["endpoint_id"]
                    if output_limited and not saw_text:
                        failure = ModelProbeFailure.OUTPUT_LIMIT
                    elif not saw_text:
                        failure = ModelProbeFailure.INVALID_RESPONSE
                    del last_chunk
                elif capability == ModelCapability.TOOLS:
                    bound = active_chat.bind_tools([VERIFY_TOOL])
                    message = await bound.ainvoke(
                        [HumanMessage(content="Call verify_capability with value ping. Do not answer in plain text.")],
                        max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
                    )
                    details = reported_detailed_usage(message)
                    input_tokens, output_tokens = details["input_tokens"], details["output_tokens"]
                    cached_tokens, reasoning_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
                    ttft_ms, endpoint_id = details["ttft_ms"], details["endpoint_id"] or endpoint_id
                    if _output_limited(message) and not message.tool_calls:
                        failure = ModelProbeFailure.OUTPUT_LIMIT
                    elif not any(call["name"] == "verify_capability" and call["args"].get("value") == "ping" for call in message.tool_calls):
                        failure = ModelProbeFailure.INVALID_RESPONSE
                elif capability == ModelCapability.STRUCTURED_OUTPUT:
                    structured = active_chat.with_structured_output(STRUCTURED_SCHEMA, include_raw=True)
                    response = await structured.ainvoke([HumanMessage(content="Return value ping in the requested JSON structure.")])
                    raw = response.get("raw") if isinstance(response, dict) else None
                    parsed = response.get("parsed") if isinstance(response, dict) else None
                    if isinstance(raw, AIMessage):
                        details = reported_detailed_usage(raw)
                        input_tokens, output_tokens = details["input_tokens"], details["output_tokens"]
                        cached_tokens, reasoning_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
                        ttft_ms, endpoint_id = details["ttft_ms"], details["endpoint_id"] or endpoint_id
                        if _output_limited(raw) and parsed != {"value": "ping"}:
                            failure = ModelProbeFailure.OUTPUT_LIMIT
                    if failure is None and (not isinstance(raw, AIMessage) or parsed != {"value": "ping"} or response.get("parsing_error") is not None):
                        failure = ModelProbeFailure.INVALID_RESPONSE
                elif capability == ModelCapability.VISION:
                    prompt = "Name the colors you see in this image in English (for example: red, green, blue, yellow)."
                    message = await active_chat.ainvoke(
                        [
                            HumanMessage(
                                content=[
                                    {"type": "text", "text": prompt},
                                    {"type": "image_url", "image_url": {"url": VISION_IMAGE_URL}},
                                ]
                            )
                        ],
                        max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
                    )
                    details = reported_detailed_usage(message)
                    input_tokens, output_tokens = details["input_tokens"], details["output_tokens"]
                    cached_tokens, reasoning_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
                    ttft_ms, endpoint_id = details["ttft_ms"], details["endpoint_id"] or endpoint_id
                    colors = set(re.findall(r"\b(red|green|blue|yellow)\b", message.text.lower()))
                    if _output_limited(message) and len(colors) < 3:
                        failure = ModelProbeFailure.OUTPUT_LIMIT
                    elif len(colors) < 3:
                        failure = ModelProbeFailure.INVALID_RESPONSE
                elif capability == ModelCapability.REASONING:
                    message = await active_chat.ainvoke(
                        [HumanMessage(content="Think step by step: what is 17 * 23? Reply with the number.")],
                        max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
                    )
                    details = reported_detailed_usage(message)
                    input_tokens, output_tokens = details["input_tokens"], details["output_tokens"]
                    cached_tokens, reasoning_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
                    ttft_ms, endpoint_id = details["ttft_ms"], details["endpoint_id"] or endpoint_id
                    has_reasoning = bool(public_reasoning_text(message).strip()) or (reasoning_tokens or 0) > 0
                    if not has_reasoning:
                        failure = ModelProbeFailure.UNSUPPORTED_CAPABILITY
                else:
                    # ModelCapability.TEXT：给推理模型留足输出空间，避免 max_tokens=1 误杀
                    message = await active_chat.ainvoke(
                        [HumanMessage(content="Reply with OK.")],
                        max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
                    )
                    details = reported_detailed_usage(message)
                    input_tokens, output_tokens = details["input_tokens"], details["output_tokens"]
                    cached_tokens, reasoning_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
                    ttft_ms, endpoint_id = details["ttft_ms"], details["endpoint_id"] or endpoint_id
                    if _output_limited(message) and not message.text.strip():
                        failure = ModelProbeFailure.OUTPUT_LIMIT
                    elif not message.text.strip():
                        failure = ModelProbeFailure.INVALID_RESPONSE
    except (TimeoutError, ProviderTimeoutError, httpx.TimeoutException):
        failure = ModelProbeFailure.TIMEOUT
    except (ProviderConnectionError, httpx.RequestError):
        failure = ModelProbeFailure.NETWORK
    except EndpointCircuitOpenError as exc:
        status = exc.status_code
        failure = _failure_for_status(exc.status_code)
    except ProviderStatusError as exc:
        status = exc.status_code
        failure = _failure_for_status(exc.status_code)
    except (NotImplementedError, ValueError, TypeError, KeyError, AttributeError):
        failure = ModelProbeFailure.INVALID_RESPONSE

    primary_external_id = resolved_endpoints[0].external_id if resolved_endpoints else model.display_name
    return ModelTestOut(
        model_id=model.id,
        endpoint_id=endpoint_id,
        external_id=primary_external_id,
        available=failure is None,
        latency_ms=round((time.perf_counter() - started) * 1000),
        ttft_ms=ttft_ms,
        upstream_status_code=status,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_tokens,
        reasoning_tokens=reasoning_tokens,
        embedding_dimensions=embedding_dim,
        failure=failure,
    )


async def probe_capabilities_batch(
    model: ModelCatalog,
    provider: ProviderConnection,
    capabilities: Sequence[ProbeCapability],
    *,
    endpoints: Sequence[ResolvedEndpoint] | None = None,
) -> list[tuple[ProbeCapability, ModelTestOut]]:
    """以有界并发一键探测多项模型能力。"""
    semaphore = asyncio.Semaphore(_PROBE_CONCURRENCY)

    async def _run_one(cap: ProbeCapability) -> tuple[ProbeCapability, ModelTestOut]:
        async with semaphore:
            return cap, await probe_capability(model, provider, cap, endpoints=endpoints)

    return list(await asyncio.gather(*(_run_one(cap) for cap in capabilities)))
