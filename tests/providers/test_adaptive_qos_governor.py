# -*- coding: utf-8 -*-
"""验证三车道 QoS 映射、ModelResilienceRegistry 有界 TTL 淘汰、Gateway QoS 透传与强类型用量提取。"""

import asyncio
from types import SimpleNamespace

import httpx
import pytest
from pydantic_ai.direct import model_request, model_request_stream
from pydantic_ai.messages import ModelResponse, TextPart
from pydantic_ai.usage import RequestUsage

from app.core.concurrency import QoSLane, qos_lane_for_run
from app.core.enums.model import ProviderKind
from app.core.enums.run import RunExecutionMode, RunTriggerSource
from app.services.providers.auth import RequestContext, apply_passthrough_headers
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.gateway import (
    DetailedModelUsage,
    ModelTarget,
    build_chat_model,
    embed_texts,
    reported_detailed_usage,
    rerank_documents,
)
from app.services.providers.resilience import ModelResilienceRegistry, reset_resilience_state
from tests.support.models import user_msg


def _target(
    model_id: int,
    provider_id: int,
    base_url: str = "http://10.10.0.1/v1",
    *,
    max_concurrency: int | None = None,
) -> ModelTarget:
    return ModelTarget(
        model_id=model_id,
        provider_id=provider_id,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url=base_url,
        external_id=f"model-{model_id}",
        auth_type="none",
        max_concurrency=max_concurrency,
    )


def test_qos_lane_for_run_ssot_classification() -> None:
    """验证三车道 SSOT 映射覆盖交互主对话、显式空间路由、同步子代理、后台子代理、ambient、自动化与记忆提炼。"""
    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.USER.value,
            automation_id=None,
        )
    ) == QoSLane.P0_INTERACTIVE

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.HANDOFF.value,
            automation_id=None,
        )
    ) == QoSLane.P0_INTERACTIVE

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id="parent-1",
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.USER_DIRECT.value,
            automation_id=None,
        )
    ) == QoSLane.P0_INTERACTIVE

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id="parent-1",
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            automation_id=None,
        )
    ) == QoSLane.P1_SYNC_SUBAGENT

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
            automation_id=None,
        )
    ) == QoSLane.P1_SYNC_SUBAGENT

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id="parent-1",
            execution_mode=RunExecutionMode.BACKGROUND.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            automation_id=None,
        )
    ) == QoSLane.P2_BACKGROUND

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.AMBIENT.value,
            automation_id=None,
        )
    ) == QoSLane.P2_BACKGROUND

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.USER.value,
            automation_id="auto-001",
        )
    ) == QoSLane.P2_BACKGROUND

    assert qos_lane_for_run(trigger_source="memory_distill") == QoSLane.P2_BACKGROUND

    headers = apply_passthrough_headers(
        {},
        {"passthrough_headers": {"X-QoS-Lane": "qos_lane", "X-Tenant-Id": "tenant_id"}},
        RequestContext(tenant_id=42, qos_lane=QoSLane.P2_BACKGROUND),
    )
    assert headers == {"X-QoS-Lane": "p2_background", "X-Tenant-Id": "42"}


@pytest.mark.anyio
async def test_resilience_registry_bounded_ttl_eviction() -> None:
    """验证 ModelResilienceRegistry 具备空闲 TTL 与容量上限惰性淘汰，根除内存泄漏。"""
    reg = ModelResilienceRegistry(idle_ttl_seconds=0.05, max_models=3)
    for mid in range(1, 7):
        reg.get_state(mid)
    assert len(reg._states) <= 3

    await asyncio.sleep(0.06)
    reg.get_state(999)
    assert list(reg._states.keys()) == [999]


@pytest.mark.anyio
async def test_gateway_embed_rerank_qos_lane_passthrough_and_detailed_usage_typing(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 GatewayModel / embed_texts / rerank_documents 透传 qos_lane，且 reported_detailed_usage 返回强类型结构。"""
    reset_resilience_state()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/embeddings"):
            return httpx.Response(
                200,
                json={"data": [{"index": 0, "embedding": [0.1, 0.2]}], "usage": {"prompt_tokens": 5, "total_tokens": 5}},
            )
        if request.url.path.endswith("/rerank"):
            return httpx.Response(
                200,
                json={"results": [{"index": 0, "relevance_score": 0.95}], "usage": {"total_tokens": 8}},
            )
        if b'"stream":true' in request.content or b'"stream": true' in request.content:
            sse = (
                'data: {"id":"s1","choices":[{"delta":{"content":"流式答复"},"finish_reason":null}]}\n\n'
                'data: {"id":"s1","choices":[{"delta":{},"finish_reason":"stop"}],'
                '"usage":{"prompt_tokens":50,"completion_tokens":15,"total_tokens":65,'
                '"prompt_tokens_details":{"cached_tokens":20},"completion_tokens_details":{"reasoning_tokens":7}}}\n\n'
                "data: [DONE]\n\n"
            )
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))
        return httpx.Response(
            200,
            json={
                "id": "c1",
                "model": "qwen-max",
                "choices": [{"message": {"role": "assistant", "content": "同步答复"}, "finish_reason": "stop"}],
                "usage": {
                    "prompt_tokens": 100,
                    "completion_tokens": 25,
                    "total_tokens": 125,
                    "prompt_tokens_details": {"cached_tokens": 40},
                    "completion_tokens_details": {"reasoning_tokens": 10},
                },
            },
        )

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)
    try:
        target = _target(701, 71, max_concurrency=4)
        p0_model = build_chat_model(targets=[target], request_context=RequestContext(tenant_id=1, qos_lane=QoSLane.P0_INTERACTIVE))
        reply = await model_request(p0_model, [user_msg("interactive chat")])
        usage = reported_detailed_usage(reply)
        assert isinstance(usage, DetailedModelUsage)
        assert usage.total_tokens == 125 and usage["total_tokens"] == 125
        assert usage.input_tokens == 100 and usage["input_tokens"] == 100
        assert usage.cached_input_tokens == 40 and usage["cached_input_tokens"] == 40
        assert usage.output_tokens == 25 and usage["output_tokens"] == 25
        assert usage.reasoning_tokens == 10 and usage["reasoning_tokens"] == 10
        assert usage.served_model_id == 701 and usage["served_model_id"] == 701
        assert usage.served_provider_id == 71 and usage["served_provider_id"] == 71
        assert usage.model_name == "qwen-max"

        async with model_request_stream(p0_model, [user_msg("stream chat")]) as stream:
            _ = [ev async for ev in stream]
            stream_reply = stream.get()
        stream_usage = reported_detailed_usage(stream_reply)
        assert isinstance(stream_usage, DetailedModelUsage)
        assert stream_usage.total_tokens == 65
        assert stream_usage.cached_input_tokens == 20
        assert stream_usage.reasoning_tokens == 7
        assert stream_usage.served_model_id == 701
        assert stream_usage.served_provider_id == 71

        emb = await embed_texts(target, ["hello"], qos_lane=QoSLane.P0_INTERACTIVE)
        assert emb.embeddings == [[0.1, 0.2]]
        rr = await rerank_documents(target, "q", ["doc"], qos_lane=QoSLane.P0_INTERACTIVE)
        assert len(rr.results) == 1

        custom_resp = ModelResponse(
            parts=[TextPart(content="ok")],
            model_name="deepseek-r1",
            usage=RequestUsage(
                input_tokens=80,
                output_tokens=20,
                details={"prompt_cache_hit_tokens": 32, "output_reasoning_tokens": 11},
            ),
            provider_details={"served_model_id": 901, "provider_id": 91, "usage_reported": True},
        )
        custom_usage = reported_detailed_usage(custom_resp)
        assert custom_usage.cached_input_tokens == 32
        assert custom_usage.reasoning_tokens == 11
        assert custom_usage.served_model_id == 901
        assert custom_usage.served_provider_id == 91

        unreported = ModelResponse(
            parts=[TextPart(content="no-usage")],
            usage=RequestUsage(),
            provider_details={"served_model_id": 902, "served_provider_id": 92, "usage_reported": False},
        )
        unreported_usage = reported_detailed_usage(unreported)
        assert unreported_usage.total_tokens is None
        assert unreported_usage.input_tokens is None
        assert unreported_usage.cached_input_tokens is None
        assert unreported_usage.output_tokens is None
        assert unreported_usage.reasoning_tokens is None
        assert unreported_usage.served_model_id == 902
        assert unreported_usage.served_provider_id == 92
    finally:
        await mock_client.aclose()
