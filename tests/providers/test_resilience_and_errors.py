# -*- coding: utf-8 -*-
"""验证 Session 一致性哈希、有界并发、首包前 Failover、重试诊断与失败分类。"""

import asyncio
import json

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.model import ProviderKind
from app.core.enums.run import RunModelFailureReason
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    EndpointCircuitOpenError,
    ProviderConnectionError,
    ProviderStatusError,
    ProviderTimeoutError,
    classify_model_failure,
)
from app.services.providers.gateway import (
    ResolvedEndpoint,
    build_chat_model,
    invoke_with_provider_retry,
    model_retry_hint,
    reported_detailed_usage,
)
from app.services.providers.resilience import get_resilience_registry, reset_resilience_state


def _ep(endpoint_id: int, base_url: str, *, priority: int = 0, weight: int = 100, max_concurrency: int | None = None) -> ResolvedEndpoint:
    return ResolvedEndpoint(
        endpoint_id=endpoint_id,
        provider_id=1,
        provider_kind=ProviderKind.VLLM,
        base_url=base_url,
        external_id="Qwen3-32B",
        auth_type="none",
        priority=priority,
        weight=weight,
        max_concurrency=max_concurrency,
    )


def test_session_consistent_hashing_and_bounded_concurrency_overflow() -> None:
    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()
        eps = [_ep(1, "http://10.0.0.1/v1", max_concurrency=1), _ep(2, "http://10.0.0.2/v1", max_concurrency=1)]

        first_order = registry.order_endpoints(eps, affinity_key="session-kv-sticky")
        second_order = registry.order_endpoints(eps, affinity_key="session-kv-sticky")
        assert [e.endpoint_id for e in first_order] == [e.endpoint_id for e in second_order]

        primary_id = first_order[0].endpoint_id
        secondary_id = first_order[1].endpoint_id

        await registry.acquire_slot(primary_id, max_concurrency=1)
        with pytest.raises(EndpointCircuitOpenError):
            await registry.acquire_slot(primary_id, max_concurrency=1)

        overflow_order = registry.order_endpoints(eps, affinity_key="session-kv-sticky")
        assert overflow_order[0].endpoint_id == secondary_id

        registry.release_slot(primary_id, succeeded=True, ttft_ms=42.0)
        recovered_order = registry.order_endpoints(eps, affinity_key="session-kv-sticky")
        assert recovered_order[0].endpoint_id == primary_id

    asyncio.run(scenario())


def test_pre_first_token_failover_switches_to_healthy_replica(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        calls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(str(request.url))
            if "10.0.0.1" in str(request.url):
                return httpx.Response(503, json={"error": {"message": "gpu overloaded"}})
            return httpx.Response(
                200,
                json={
                    "id": "ok-2",
                    "choices": [{"message": {"role": "assistant", "content": "来自备节点"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                },
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        provider = ProviderConnection(
            id=31, name="p", name_key="p", kind=ProviderKind.VLLM, base_url="http://10.0.0.1/v1", auth_type="none", status=1, is_deleted=0
        )
        model = ModelCatalog(id=301, provider_id=31, external_id="Qwen3-32B", display_name="Qwen3", status=1, is_deleted=0)
        endpoints = [
            _ep(10, "http://10.0.0.1/v1", priority=0),
            _ep(20, "http://10.0.0.2/v1", priority=1),
        ]
        chat = build_chat_model(model, provider, endpoints=endpoints)
        reply = await chat.ainvoke([HumanMessage(content="hello")])
        await mock_client.aclose()

        assert reply.content == "来自备节点"
        assert len(calls) == 2
        assert "10.0.0.1" in calls[0] and "10.0.0.2" in calls[1]
        details = reported_detailed_usage(reply)
        assert details["endpoint_id"] == 20
        assert details["ttft_ms"] is not None
        assert get_resilience_registry().get_state(10).last_status == 503

    asyncio.run(scenario())


def test_no_failover_after_first_stream_chunk_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        calls: list[str] = []

        class _MidStreamFailStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'data: {"id":"s1","choices":[{"delta":{"content":"partial"}}]}\n\n'
                raise httpx.ReadTimeout("stream stalled mid-way")

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(str(request.url))
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, stream=_MidStreamFailStream())

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        provider = ProviderConnection(
            id=32, name="p2", name_key="p2", kind=ProviderKind.VLLM, base_url="http://10.0.0.1/v1", auth_type="none", status=1, is_deleted=0
        )
        model = ModelCatalog(id=302, provider_id=32, external_id="Qwen3-32B", display_name="Qwen3", status=1, is_deleted=0)
        chat = build_chat_model(
            model,
            provider,
            endpoints=[_ep(11, "http://10.0.0.1/v1", priority=0), _ep(22, "http://10.0.0.2/v1", priority=1)],
        )

        chunks = []
        with pytest.raises(ProviderTimeoutError):
            async for chunk in chat.astream([HumanMessage(content="hi")]):
                chunks.append(chunk.content)
        await mock_client.aclose()

        assert "".join(chunks) == "partial"
        assert len(calls) == 1

    asyncio.run(scenario())


def test_invoke_with_provider_retry_and_detailed_usage(tmp_path) -> None:
    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'retry.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        attempts = 0
        finished_outcomes: list[dict] = []

        async def flaky_invoke() -> AIMessage:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ProviderStatusError(503, headers={"Retry-After": "0.01"})
            return AIMessage(
                content="done",
                usage_metadata={
                    "input_tokens": 200,
                    "output_tokens": 50,
                    "total_tokens": 250,
                    "input_token_details": {"cache_read": 150},
                    "output_token_details": {"reasoning": 20},
                },
                response_metadata={"ttft_ms": 88, "endpoint_id": 77},
            )

        async def on_finish(_seq: int, outcome: dict) -> None:
            finished_outcomes.append(outcome)

        result = await invoke_with_provider_retry(
            flaky_invoke,
            sessions,
            max_retries=2,
            retry_delay_seconds=0.01,
            on_attempt_finish=on_finish,
        )
        await engine.dispose()

        assert result.content == "done"
        assert attempts == 2
        assert finished_outcomes[-1]["ttft_ms"] == 88
        assert finished_outcomes[-1]["cached_input_tokens"] == 150
        assert finished_outcomes[-1]["reasoning_tokens"] == 20
        assert finished_outcomes[-1]["endpoint_id"] == 77

    asyncio.run(scenario())


def test_classify_model_failure_and_retry_hint() -> None:
    assert classify_model_failure(ProviderStatusError(401)) == (RunModelFailureReason.AUTHENTICATION, 401)
    assert classify_model_failure(ProviderStatusError(403)) == (RunModelFailureReason.ACCESS_DENIED, 403)
    assert classify_model_failure(ProviderStatusError(404)) == (RunModelFailureReason.NOT_FOUND, 404)
    assert classify_model_failure(ProviderStatusError(500)) == (RunModelFailureReason.UPSTREAM, 500)

    assert model_retry_hint(ProviderTimeoutError("timeout")) is None
    assert model_retry_hint(ProviderConnectionError("conn")) == (0.0, None)
    assert model_retry_hint(ProviderStatusError(429, headers={"retry-after": "2"})) == (2.0, 429)
    assert model_retry_hint(ProviderStatusError(429, headers={"x-should-retry": "false"})) is None
    assert model_retry_hint(ProviderStatusError(400)) is None
    assert json.dumps({"ok": True}) == '{"ok": true}'
