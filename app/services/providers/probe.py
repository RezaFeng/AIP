# -*- coding: utf-8 -*-
"""内网与云端多模态模型统一连通性、单请求合并能力探测与按通道串行后台探测队列。"""

import asyncio
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
import re
import time
import weakref

import httpx
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage
from loguru import logger
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import (
    ModelCapability,
    ModelKind,
    ModelProbeFailure,
    ModelProbeStatus,
)
import app.db.session as db_session
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import ModelCallRecord
from app.schemas.provider import ConnectionTestOut, ModelTestOut, ProbeCapability
from app.services.providers.availability import record_model_availability
from app.services.providers.client_pool import TransportProfile, get_provider_client_pool
from app.services.providers.dialects import (
    ModelCircuitOpenError,
    ProviderConnectionError,
    ProviderStatusError,
    ProviderTimeoutError,
    public_reasoning_text,
)
from app.services.providers.gateway import (
    ModelTarget,
    build_chat_model,
    build_model_target,
    embed_texts,
    register_gateway_shutdown_hook,
    register_gateway_startup_hook,
    reported_detailed_usage,
    rerank_documents,
)

BASIC_STREAM_PROBE_MAX_TOKENS = 256
CAPABILITY_PROBE_MAX_OUTPUT_TOKENS = 512
_PROBE_CONCURRENCY = 3
_DEFAULT_SERIAL_PACING_SECONDS = 0.2

_FATAL_PROBE_FAILURES = frozenset(
    {
        ModelProbeFailure.AUTHENTICATION,
        ModelProbeFailure.MODEL_NOT_FOUND,
        ModelProbeFailure.NETWORK,
        ModelProbeFailure.TIMEOUT,
        ModelProbeFailure.RATE_LIMIT,
        ModelProbeFailure.UPSTREAM,
    }
)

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


def _resolve_target(
    model: ModelCatalog | None,
    provider: ProviderConnection | None,
    target: ModelTarget | None,
) -> ModelTarget:
    if target is not None:
        return target
    if model is not None and provider is not None:
        return build_model_target(model, provider)
    raise ValueError("缺少有效的模型目标配置")


def base_probe_capability_for_kind(model_kind: ModelKind | str) -> ProbeCapability:
    """按模型模态返回基础连通性验证对应的能力标识。"""
    kind = ModelKind(model_kind)
    if kind == ModelKind.EMBEDDING:
        return ModelCapability.EMBEDDING
    if kind == ModelKind.RERANK:
        return ModelCapability.RERANK
    return ModelCapability.TEXT


def default_probe_capabilities_for_kind(model_kind: ModelKind | str) -> list[ProbeCapability]:
    """按模型模态返回自动探测默认覆盖的能力列表。"""
    kind = ModelKind(model_kind)
    if kind == ModelKind.EMBEDDING:
        return [ModelCapability.EMBEDDING]
    if kind == ModelKind.RERANK:
        return [ModelCapability.RERANK]
    return [
        ModelCapability.TEXT,
        ModelCapability.STREAMING,
        ModelCapability.REASONING,
        ModelCapability.TOOLS,
        ModelCapability.VISION,
        ModelCapability.STRUCTURED_OUTPUT,
    ]


def record_probe_call(
    db: AsyncSession,
    *,
    actor_id: int,
    provider_id: int,
    model: ModelCatalog,
    call_type: str,
    result: ModelTestOut,
) -> ModelCallRecord:
    """将单次探测结果持久化为 ModelCallRecord 诊断记录。"""
    record = ModelCallRecord(
        actor_id=actor_id,
        provider_id=provider_id,
        model_id=model.id,
        external_id=model.external_id,
        call_type=call_type,
        available=result.available,
        latency_ms=result.latency_ms,
        ttft_ms=result.ttft_ms,
        upstream_status_code=result.upstream_status_code,
        failure=result.failure,
        input_tokens=result.input_tokens,
        output_tokens=result.output_tokens,
        cached_input_tokens=result.cached_input_tokens,
        reasoning_tokens=result.reasoning_tokens,
    )
    db.add(record)
    return record


async def probe_provider(provider: ProviderConnection, client: httpx.AsyncClient | None = None) -> ConnectionTestOut:
    """请求上游模型列表（GET /models），返回模型清单与脱敏诊断结果。"""
    started = time.perf_counter()
    pool = get_provider_client_pool()
    profile = TransportProfile(
        provider_id=provider.id,
        base_url=provider.base_url,
        connect_timeout_seconds=provider.connect_timeout_seconds,
        first_token_timeout_seconds=provider.first_token_timeout_seconds,
        stream_idle_timeout_seconds=provider.stream_idle_timeout_seconds,
        verify_ssl=provider.verify_ssl,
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
    model: ModelCatalog | None = None,
    provider: ProviderConnection | None = None,
    *,
    target: ModelTarget | None = None,
) -> ModelTestOut:
    """按模型模态执行最小真实推理探测。"""
    active_target = _resolve_target(model, provider, target)
    base_cap = base_probe_capability_for_kind(active_target.model_kind)
    return await probe_capability(model, provider, base_cap, target=active_target)


async def probe_capability(
    model: ModelCatalog | None,
    provider: ProviderConnection | None,
    capability: ProbeCapability,
    *,
    target: ModelTarget | None = None,
    chat_model: BaseChatModel | None = None,
) -> ModelTestOut:
    """通过统一 gateway 通道验证单项能力，返回脱敏结果与 TTFT / KV-Cache 诊断信息。"""
    active_target = _resolve_target(model, provider, target)
    started = time.perf_counter()
    status: int | None = None
    failure: ModelProbeFailure | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_tokens: int | None = None
    reasoning_tokens: int | None = None
    ttft_ms: int | None = None
    embedding_dim: int | None = None

    try:
        if capability == ModelCapability.EMBEDDING:
            emb = await embed_texts(active_target, ["hello world"])
            input_tokens = emb.input_tokens
            embedding_dim = emb.dimensions
            if not emb.embeddings or not emb.dimensions:
                failure = ModelProbeFailure.INVALID_RESPONSE
        elif capability == ModelCapability.RERANK:
            rr = await rerank_documents(active_target, "北京", ["北京是中国的首都", "今天天气不错"], top_n=2)
            input_tokens = rr.input_tokens
            if not rr.results:
                failure = ModelProbeFailure.INVALID_RESPONSE
        else:
            active_chat = chat_model or build_chat_model(
                targets=[active_target],
                max_output_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
            )
            timeout_limit = float(max(active_target.first_token_timeout_seconds, 30) + 5)
            async with asyncio.timeout(timeout_limit):
                if capability == ModelCapability.STREAMING:
                    saw_text = False
                    output_limited = False
                    async for chunk in active_chat.astream(
                        [HumanMessage(content="Reply with OK.")],
                        max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
                    ):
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
                    if output_limited and not saw_text:
                        failure = ModelProbeFailure.OUTPUT_LIMIT
                    elif not saw_text:
                        failure = ModelProbeFailure.INVALID_RESPONSE
                elif capability == ModelCapability.TOOLS:
                    bound = active_chat.bind_tools([VERIFY_TOOL])
                    message = await bound.ainvoke(
                        [HumanMessage(content="Call verify_capability with value ping. Do not answer in plain text.")],
                        max_tokens=CAPABILITY_PROBE_MAX_OUTPUT_TOKENS,
                    )
                    details = reported_detailed_usage(message)
                    input_tokens, output_tokens = details["input_tokens"], details["output_tokens"]
                    cached_tokens, reasoning_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
                    ttft_ms = details["ttft_ms"]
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
                        ttft_ms = details["ttft_ms"]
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
                    ttft_ms = details["ttft_ms"]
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
                    ttft_ms = details["ttft_ms"]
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
                    ttft_ms = details["ttft_ms"]
                    if _output_limited(message) and not message.text.strip():
                        failure = ModelProbeFailure.OUTPUT_LIMIT
                    elif not message.text.strip():
                        failure = ModelProbeFailure.INVALID_RESPONSE
    except (TimeoutError, ProviderTimeoutError, httpx.TimeoutException):
        failure = ModelProbeFailure.TIMEOUT
    except (ProviderConnectionError, httpx.RequestError):
        failure = ModelProbeFailure.NETWORK
    except ModelCircuitOpenError as exc:
        status = exc.status_code
        failure = _failure_for_status(exc.status_code)
    except ProviderStatusError as exc:
        status = exc.status_code
        failure = _failure_for_status(exc.status_code)
    except (NotImplementedError, ValueError, TypeError, KeyError, AttributeError):
        failure = ModelProbeFailure.INVALID_RESPONSE

    return ModelTestOut(
        model_id=active_target.model_id,
        external_id=active_target.external_id,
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


async def _probe_basic_chat_stream(
    target: ModelTarget,
    *,
    requested_basics: Sequence[ProbeCapability],
) -> dict[ProbeCapability, tuple[ModelTestOut, bool]]:
    """将 TEXT + STREAMING + REASONING 合并为单次流式请求（max_tokens=256），降级非流式仅在流式被拒绝时触发。"""
    active_chat = build_chat_model(
        targets=[target],
        max_output_tokens=BASIC_STREAM_PROBE_MAX_TOKENS,
    )
    timeout_limit = float(max(target.first_token_timeout_seconds, 30) + 5)
    prompt = "Think briefly step by step: what is 17 * 23? Reply concisely."
    started = time.perf_counter()
    status: int | None = None
    failure: ModelProbeFailure | None = None
    saw_visible_text = False
    saw_reasoning = False
    saw_any_chunk = False
    output_limited = False
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_tokens: int | None = None
    reasoning_tokens: int | None = None
    ttft_ms: int | None = None

    try:
        async with asyncio.timeout(timeout_limit):
            async for chunk in active_chat.astream([HumanMessage(content=prompt)], max_tokens=BASIC_STREAM_PROBE_MAX_TOKENS):
                saw_any_chunk = True
                output_limited = output_limited or _output_limited(chunk)
                if chunk.text.strip():
                    saw_visible_text = True
                if public_reasoning_text(chunk).strip():
                    saw_reasoning = True
                details = reported_detailed_usage(chunk)
                if details["input_tokens"] is not None:
                    input_tokens = details["input_tokens"]
                if details["output_tokens"] is not None:
                    output_tokens = details["output_tokens"]
                if details["cached_input_tokens"] is not None:
                    cached_tokens = details["cached_input_tokens"]
                if details["reasoning_tokens"] is not None:
                    reasoning_tokens = details["reasoning_tokens"]
                    if details["reasoning_tokens"] > 0:
                        saw_reasoning = True
                if details["ttft_ms"] is not None and ttft_ms is None:
                    ttft_ms = details["ttft_ms"]
    except (TimeoutError, ProviderTimeoutError, httpx.TimeoutException):
        failure = ModelProbeFailure.TIMEOUT
    except (ProviderConnectionError, httpx.RequestError):
        failure = ModelProbeFailure.NETWORK
    except ModelCircuitOpenError as exc:
        status = exc.status_code
        failure = _failure_for_status(exc.status_code)
    except ProviderStatusError as exc:
        status = exc.status_code
        failure = _failure_for_status(exc.status_code)
    except (NotImplementedError, ValueError, TypeError, KeyError, AttributeError):
        failure = ModelProbeFailure.INVALID_RESPONSE

    latency_ms = round((time.perf_counter() - started) * 1000)

    # 仅当流式本身因 400/422 被上游拒绝时，退化执行单次非流式探测（用于核实 TEXT/REASONING）
    if failure == ModelProbeFailure.INVALID_REQUEST and any(
        cap in {ModelCapability.TEXT, ModelCapability.REASONING} for cap in requested_basics
    ):
        results: dict[ProbeCapability, tuple[ModelTestOut, bool]] = {}
        if ModelCapability.STREAMING in requested_basics:
            results[ModelCapability.STREAMING] = (
                ModelTestOut(
                    model_id=target.model_id,
                    external_id=target.external_id,
                    available=False,
                    latency_ms=latency_ms,
                    upstream_status_code=status,
                    failure=failure,
                ),
                True,
            )
        fallback_started = time.perf_counter()
        fb_status: int | None = None
        fb_failure: ModelProbeFailure | None = None
        fb_text = False
        fb_reasoning = False
        fb_limited = False
        fb_in: int | None = None
        fb_out: int | None = None
        fb_cached: int | None = None
        fb_reason_tokens: int | None = None
        fb_ttft: int | None = None
        try:
            async with asyncio.timeout(timeout_limit):
                msg = await active_chat.ainvoke([HumanMessage(content=prompt)], max_tokens=BASIC_STREAM_PROBE_MAX_TOKENS)
            fb_limited = _output_limited(msg)
            fb_text = bool(msg.text.strip())
            details = reported_detailed_usage(msg)
            fb_in, fb_out = details["input_tokens"], details["output_tokens"]
            fb_cached, fb_reason_tokens = details["cached_input_tokens"], details["reasoning_tokens"]
            fb_ttft = details["ttft_ms"]
            fb_reasoning = bool(public_reasoning_text(msg).strip()) or (fb_reason_tokens or 0) > 0
        except (TimeoutError, ProviderTimeoutError, httpx.TimeoutException):
            fb_failure = ModelProbeFailure.TIMEOUT
        except (ProviderConnectionError, httpx.RequestError):
            fb_failure = ModelProbeFailure.NETWORK
        except ModelCircuitOpenError as exc:
            fb_status = exc.status_code
            fb_failure = _failure_for_status(exc.status_code)
        except ProviderStatusError as exc:
            fb_status = exc.status_code
            fb_failure = _failure_for_status(exc.status_code)
        except (NotImplementedError, ValueError, TypeError, KeyError, AttributeError):
            fb_failure = ModelProbeFailure.INVALID_RESPONSE

        fb_latency = round((time.perf_counter() - fallback_started) * 1000)
        recorded_fb = False
        for cap in requested_basics:
            if cap == ModelCapability.STREAMING:
                continue
            cap_fail = fb_failure
            if cap_fail is None:
                if cap == ModelCapability.TEXT:
                    if not fb_text:
                        cap_fail = ModelProbeFailure.OUTPUT_LIMIT if fb_limited else ModelProbeFailure.INVALID_RESPONSE
                elif cap == ModelCapability.REASONING and not fb_reasoning:
                    cap_fail = ModelProbeFailure.UNSUPPORTED_CAPABILITY
            results[cap] = (
                ModelTestOut(
                    model_id=target.model_id,
                    external_id=target.external_id,
                    available=cap_fail is None,
                    latency_ms=fb_latency,
                    ttft_ms=fb_ttft,
                    upstream_status_code=fb_status,
                    input_tokens=fb_in,
                    output_tokens=fb_out,
                    cached_input_tokens=fb_cached,
                    reasoning_tokens=fb_reason_tokens,
                    failure=cap_fail,
                ),
                not recorded_fb,
            )
            recorded_fb = True
        return results

    results = {}
    for index, cap in enumerate(requested_basics):
        cap_fail = failure
        if cap_fail is None:
            if cap == ModelCapability.STREAMING:
                if not saw_any_chunk or (not saw_visible_text and not saw_reasoning):
                    cap_fail = ModelProbeFailure.OUTPUT_LIMIT if output_limited else ModelProbeFailure.INVALID_RESPONSE
            elif cap == ModelCapability.TEXT:
                if not saw_visible_text:
                    cap_fail = ModelProbeFailure.OUTPUT_LIMIT if output_limited else (
                        ModelProbeFailure.INVALID_RESPONSE if not saw_reasoning else ModelProbeFailure.OUTPUT_LIMIT
                    )
            elif cap == ModelCapability.REASONING and not saw_reasoning:
                cap_fail = ModelProbeFailure.UNSUPPORTED_CAPABILITY
        results[cap] = (
            ModelTestOut(
                model_id=target.model_id,
                external_id=target.external_id,
                available=cap_fail is None,
                latency_ms=latency_ms,
                ttft_ms=ttft_ms,
                upstream_status_code=status,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cached_input_tokens=cached_tokens,
                reasoning_tokens=reasoning_tokens,
                failure=cap_fail,
            ),
            index == 0,
        )
    return results


async def probe_model_capabilities_auto(
    model: ModelCatalog | None = None,
    provider: ProviderConnection | None = None,
    *,
    target: ModelTarget | None = None,
    capabilities: Sequence[ProbeCapability] | None = None,
) -> list[tuple[ProbeCapability, ModelTestOut, bool]]:
    """自动合并基础能力（TEXT+STREAMING+REASONING 单次流式调用）并探测模态剩余能力。

    返回 `(capability, ModelTestOut, should_record_call)` 列表；合并调用仅标记 1 次真实调用记录。
    """
    active_target = _resolve_target(model, provider, target)
    kind = ModelKind(active_target.model_kind)
    requested = list(dict.fromkeys(capabilities)) if capabilities else default_probe_capabilities_for_kind(kind)

    if kind in {ModelKind.EMBEDDING, ModelKind.RERANK}:
        results: list[tuple[ProbeCapability, ModelTestOut, bool]] = []
        for cap in requested:
            res = await probe_capability(model, provider, cap, target=active_target)
            results.append((cap, res, True))
        return results

    basic_set = {ModelCapability.TEXT, ModelCapability.STREAMING, ModelCapability.REASONING}
    basic_caps = [cap for cap in requested if cap in basic_set]
    advanced_caps = [cap for cap in requested if cap not in basic_set]

    by_cap: dict[ProbeCapability, tuple[ModelTestOut, bool]] = {}
    fatal_failure: ModelTestOut | None = None
    if basic_caps:
        basic_results = await _probe_basic_chat_stream(active_target, requested_basics=basic_caps)
        by_cap.update(basic_results)
        for cap in basic_caps:
            res, _ = basic_results[cap]
            if res.failure in _FATAL_PROBE_FAILURES:
                fatal_failure = res
                break

    if fatal_failure is not None:
        for cap in advanced_caps:
            by_cap[cap] = (
                ModelTestOut(
                    model_id=active_target.model_id,
                    external_id=active_target.external_id,
                    available=False,
                    latency_ms=0,
                    upstream_status_code=fatal_failure.upstream_status_code,
                    failure=fatal_failure.failure,
                ),
                False,
            )
    elif advanced_caps:
        semaphore = asyncio.Semaphore(_PROBE_CONCURRENCY)

        async def _run_advanced(cap: ProbeCapability) -> tuple[ProbeCapability, ModelTestOut]:
            async with semaphore:
                return cap, await probe_capability(model, provider, cap, target=active_target)

        adv_pairs = await asyncio.gather(*(_run_advanced(cap) for cap in advanced_caps))
        for cap, res in adv_pairs:
            by_cap[cap] = (res, True)

    return [(cap, by_cap[cap][0], by_cap[cap][1]) for cap in requested if cap in by_cap]


async def apply_probe_results_to_model(
    db: AsyncSession,
    *,
    provider_id: int,
    model_id: int,
    actor_id: int,
    items: Sequence[tuple[ProbeCapability, ModelTestOut, bool]],
    external_id: str,
    model_kind: str,
    provider_fingerprint: tuple[str, str],
    call_type_suffix: str = "_probe",
    call_type_override: str | None = None,
    availability_snapshot: tuple | None = None,
    reset_verified: bool = False,
    probe_error: bool = False,
) -> ModelCatalog | None:
    """短写事务内校验配置指纹未漂移后，统一写入调用记录、可用性状态、实测维度与 probe_status。"""
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, provider_id)
    if (
        model is None
        or provider is None
        or model.provider_id != provider_id
        or model.is_deleted != 0
        or provider.is_deleted != 0
        or model.status != 1
        or provider.status != 1
        or model.external_id != external_id
        or model.model_kind != model_kind
        or (provider.base_url, provider.kind) != provider_fingerprint
    ):
        return None

    if probe_error:
        model.probe_status = ModelProbeStatus.FAILED.value
        model.availability_checked_at = shanghai_now(naive=True)
        return model

    verified = set() if reset_verified else set(model.verified_capabilities or ())
    any_available = False
    first_failure_res: ModelTestOut | None = None
    discovered_dimensions: int | None = None
    pending_records: list[tuple[int, ModelCallRecord]] = []

    for idx, (cap, res, should_record) in enumerate(items):
        if should_record:
            rec = record_probe_call(
                db,
                actor_id=actor_id,
                provider_id=provider_id,
                model=model,
                call_type=call_type_override or f"{cap}{call_type_suffix}",
                result=res,
            )
            pending_records.append((idx, rec))
        if res.available:
            any_available = True
            verified.add(str(cap))
            if res.embedding_dimensions and discovered_dimensions is None:
                discovered_dimensions = res.embedding_dimensions
        elif res.failure != ModelProbeFailure.OUTPUT_LIMIT:
            verified.discard(str(cap))
        if not res.available and first_failure_res is None:
            first_failure_res = res

    if pending_records:
        await db.flush()
        idx_to_rec = {idx: rec for idx, rec in pending_records}
        last_recorded_id: int | None = None
        for idx, (_cap, res, should_record) in enumerate(items):
            if should_record and idx in idx_to_rec:
                rec_id = idx_to_rec[idx].id
                res.record_id = rec_id
                last_recorded_id = rec_id
            elif last_recorded_id is not None and res.record_id is None and res.latency_ms > 0:
                res.record_id = last_recorded_id

    snapshot = availability_snapshot or (model.id, model.version)
    if any_available:
        await record_model_availability(db, model, failure=None, available=True, snapshot=snapshot)
    elif first_failure_res is not None:
        await record_model_availability(
            db,
            model,
            failure=first_failure_res.failure,
            available=False,
            upstream_status_code=first_failure_res.upstream_status_code,
            snapshot=snapshot,
        )

    await db.refresh(model)
    model.verified_capabilities = sorted(verified)
    if discovered_dimensions and model.embedding_dimensions is None:
        model.embedding_dimensions = discovered_dimensions
    model.probe_status = ModelProbeStatus.VERIFIED.value if verified else ModelProbeStatus.FAILED.value
    if model.availability_checked_at is None:
        model.availability_checked_at = shanghai_now(naive=True)
    return model


@dataclass(slots=True)
class _ProbeJob:
    model_id: int
    actor_id: int


@dataclass
class _ProviderProbeQueue:
    provider_id: int
    sessions: async_sessionmaker[AsyncSession]
    pacing_seconds: float = _DEFAULT_SERIAL_PACING_SECONDS
    pending_model_ids: set[int] = field(default_factory=set)
    queue: asyncio.Queue[_ProbeJob] = field(default_factory=asyncio.Queue)
    task: asyncio.Task[None] | None = None
    idle_event: asyncio.Event = field(default_factory=asyncio.Event)


_LOOP_PROBE_QUEUES: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, _ProviderProbeQueue]] = (
    weakref.WeakKeyDictionary()
)


def _get_loop_queues(loop: asyncio.AbstractEventLoop) -> dict[int, _ProviderProbeQueue]:
    queues = _LOOP_PROBE_QUEUES.get(loop)
    if queues is None:
        queues = {}
        _LOOP_PROBE_QUEUES[loop] = queues
    return queues


async def _probe_single_model_in_db(
    sessions: async_sessionmaker[AsyncSession],
    *,
    provider_id: int,
    model_id: int,
    actor_id: int,
) -> None:
    """在独立 DB 会话间执行单个模型的后台能力探测（不在 HTTP 调用期间持有数据库事务）。"""
    async with sessions() as db:
        model = await db.get(ModelCatalog, model_id)
        provider = await db.get(ProviderConnection, provider_id)
        if (
            model is None
            or provider is None
            or model.provider_id != provider_id
            or model.is_deleted != 0
            or provider.is_deleted != 0
            or model.status != 1
            or provider.status != 1
        ):
            return
        model.probe_status = ModelProbeStatus.PROBING.value
        await db.commit()
        await db.refresh(model)
        external_id = model.external_id
        model_kind = model.model_kind
        provider_fingerprint = (provider.base_url, provider.kind)
        target = build_model_target(model, provider)

    probe_items: list[tuple[ProbeCapability, ModelTestOut, bool]] = []
    probe_error = False
    try:
        probe_items = await probe_model_capabilities_auto(target=target)
    except Exception as exc:  # pragma: no cover - 防御意外异常阻断后续队列
        probe_error = True
        logger.warning("后台串行探测模型失败 provider_id={} model_id={} err={}", provider_id, model_id, exc)

    async with sessions() as db:
        persisted = await apply_probe_results_to_model(
            db,
            provider_id=provider_id,
            model_id=model_id,
            actor_id=actor_id,
            items=probe_items,
            external_id=external_id,
            model_kind=model_kind,
            provider_fingerprint=provider_fingerprint,
            call_type_suffix="_auto_probe",
            reset_verified=True,
            probe_error=probe_error,
        )
        if persisted is not None:
            await db.commit()


async def _run_provider_probe_worker(queue_state: _ProviderProbeQueue) -> None:
    """每个供应商独占一条后台串行协程，按顺序柔和探测新导入或创建的模型。"""
    processed = 0
    cancelled = False
    try:
        while not queue_state.queue.empty():
            job = queue_state.queue.get_nowait()
            queue_state.pending_model_ids.discard(job.model_id)
            if processed > 0 and queue_state.pacing_seconds > 0:
                await asyncio.sleep(queue_state.pacing_seconds)
            processed += 1
            try:
                await _probe_single_model_in_db(
                    queue_state.sessions,
                    provider_id=queue_state.provider_id,
                    model_id=job.model_id,
                    actor_id=job.actor_id,
                )
            finally:
                queue_state.queue.task_done()
    except asyncio.CancelledError:
        cancelled = True
        while not queue_state.queue.empty():
            with suppress(Exception):
                drained = queue_state.queue.get_nowait()
                queue_state.pending_model_ids.discard(drained.model_id)
                queue_state.queue.task_done()
        raise
    finally:
        # 退出前清除 task 句柄；若退出间隙仍有新任务入队则立即续起新 worker，杜绝任务搁浅竞态
        current_task = asyncio.current_task()
        if queue_state.task is current_task:
            queue_state.task = None
        if not cancelled and not queue_state.queue.empty():
            loop = asyncio.get_running_loop()
            queue_state.idle_event.clear()
            queue_state.task = loop.create_task(
                _run_provider_probe_worker(queue_state),
                name=f"provider-probe-{queue_state.provider_id}",
            )
        else:
            queue_state.idle_event.set()


def enqueue_provider_model_probes(
    provider_id: int,
    model_ids: Sequence[int],
    *,
    actor_id: int,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    pacing_seconds: float = _DEFAULT_SERIAL_PACING_SECONDS,
) -> list[int]:
    """将同一供应商下的模型入队至后台串行自动探测队列，立即返回实际新入队的模型 ID。"""
    if not model_ids:
        return []
    loop = asyncio.get_running_loop()
    queues = _get_loop_queues(loop)
    active_sessions = sessions or db_session.AsyncSessionLocal
    q = queues.get(provider_id)
    if q is None:
        q = _ProviderProbeQueue(provider_id=provider_id, sessions=active_sessions, pacing_seconds=pacing_seconds)
        q.idle_event.set()
        queues[provider_id] = q
    else:
        q.sessions = active_sessions
        q.pacing_seconds = pacing_seconds

    enqueued: list[int] = []
    for mid in model_ids:
        if mid in q.pending_model_ids:
            continue
        q.pending_model_ids.add(mid)
        q.queue.put_nowait(_ProbeJob(model_id=int(mid), actor_id=actor_id))
        enqueued.append(int(mid))

    if enqueued:
        q.idle_event.clear()
        if q.task is None or q.task.done():
            q.task = loop.create_task(_run_provider_probe_worker(q), name=f"provider-probe-{provider_id}")
    return enqueued


async def wait_provider_probes(provider_id: int | None = None, *, timeout: float = 10.0) -> None:
    """等待当前事件循环内指定或全部供应商后台探测队列排空（供测试使用）。"""
    loop = asyncio.get_running_loop()
    queues = _LOOP_PROBE_QUEUES.get(loop) or {}
    targets = [queues[provider_id]] if (provider_id is not None and provider_id in queues) else list(queues.values())
    if not targets:
        return
    async with asyncio.timeout(timeout):
        for q in targets:
            await q.idle_event.wait()


async def recover_stuck_probes(sessions: async_sessionmaker[AsyncSession] | None = None) -> int:
    """应用重启或异常恢复时，将遗留的 queued/probing 探测状态复位为 idle，避免前端永久轮询。"""
    active_sessions = sessions or async_sessionmaker(
        db_session.engine,
        expire_on_commit=False,
        class_=AsyncSession,
    )
    async with active_sessions() as db:
        result = await db.execute(
            update(ModelCatalog)
            .where(ModelCatalog.probe_status.in_((ModelProbeStatus.QUEUED.value, ModelProbeStatus.PROBING.value)))
            .values(probe_status=ModelProbeStatus.IDLE.value)
        )
        await db.commit()
        return int(result.rowcount or 0)


async def _recover_stuck_probes_on_startup() -> None:
    await recover_stuck_probes()


async def shutdown_probe_queue() -> None:
    """取消并等待当前事件循环内所有后台探测任务退出。"""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    queues = _LOOP_PROBE_QUEUES.pop(loop, None)
    if not queues:
        return
    tasks = [q.task for q in queues.values() if q.task is not None and not q.task.done()]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


register_gateway_startup_hook("provider_recover_stuck_probes", _recover_stuck_probes_on_startup)
register_gateway_shutdown_hook("provider_probe_queue", shutdown_probe_queue)
