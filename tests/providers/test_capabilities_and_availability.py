# -*- coding: utf-8 -*-
"""验证连通性探测、并发一键能力验证、选模资格判定、被动自愈与调用诊断记录。"""

import asyncio
import json

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.model import ModelCapability, ModelFamily, ModelKind, ProviderKind
from app.core.enums.run import RunModelFailureReason, SessionModelReason
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.availability import check_model_eligibility, record_model_availability
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.probe import probe_provider
from app.services.providers.resilience import reset_resilience_state

PASSWORD = "StrongPassword123"


async def _login(client: httpx.AsyncClient, username: str) -> dict[str, str]:
    resp = await client.post("/api/v1/auth/login", json={"identifier": username, "password": PASSWORD})
    assert resp.status_code == 200
    return {"Authorization": f"Bearer {resp.json()['data']['access_token']}"}


def test_probe_provider_models_and_health_fallback() -> None:
    async def scenario() -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == "10.0.0.51":
                return httpx.Response(200, json={"data": [{"id": "Qwen3-32B", "name": "Qwen3 32B"}]})
            if request.url.path.endswith("/models"):
                return httpx.Response(404, json={"detail": "not found"})
            if request.url.path.endswith("/health"):
                return httpx.Response(200, json={"status": "ok"})
            return httpx.Response(500)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as mock_client:
            vllm = ProviderConnection(
                id=51,
                name="vllm",
                name_key="vllm",
                kind=ProviderKind.VLLM,
                base_url="http://10.0.0.51:8000/v1",
                auth_type="none",
                connect_timeout_seconds=5,
                first_token_timeout_seconds=120,
                stream_idle_timeout_seconds=30,
                verify_ssl=True,
                status=1,
                is_deleted=0,
            )
            res_vllm = await probe_provider(vllm, client=mock_client)
            assert res_vllm.available is True
            assert res_vllm.models == ["Qwen3-32B"]

            paddle = ProviderConnection(
                id=52,
                name="paddle",
                name_key="paddle",
                kind=ProviderKind.PADDLEOCR,
                base_url="http://10.0.0.52:8090",
                auth_type="none",
                connect_timeout_seconds=5,
                first_token_timeout_seconds=120,
                stream_idle_timeout_seconds=30,
                verify_ssl=True,
                status=1,
                is_deleted=0,
            )
            res_paddle = await probe_provider(paddle, client=mock_client)
            assert res_paddle.available is True
            assert res_paddle.upstream_status_code == 200

    asyncio.run(scenario())


def test_concurrent_batch_capability_probe_and_call_records(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'probe_batch.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions() as db:
            db.add(Admin(username="root", password=hash_password(PASSWORD), role="admin", status=1, is_deleted=0))
            await db.commit()

        def upstream_handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            if body.get("stream"):
                sse = (
                    'data: {"id":"s-1","choices":[{"delta":{"content":"pong"},"finish_reason":"stop"}]}\n\n'
                    'data: {"id":"s-1","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}\n\n'
                    "data: [DONE]\n\n"
                )
                return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))
            if body.get("tools"):
                return httpx.Response(
                    200,
                    json={
                        "id": "t-1",
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": None,
                                    "tool_calls": [
                                        {
                                            "id": "call_verify",
                                            "type": "function",
                                            "function": {"name": "verify_capability", "arguments": '{"value":"ping"}'},
                                        }
                                    ],
                                },
                                "finish_reason": "tool_calls",
                            }
                        ],
                        "usage": {"prompt_tokens": 20, "completion_tokens": 8, "total_tokens": 28},
                    },
                )
            if body.get("response_format"):
                return httpx.Response(
                    200,
                    json={
                        "id": "j-1",
                        "choices": [{"message": {"role": "assistant", "content": '{"value":"ping"}'}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 15, "completion_tokens": 5, "total_tokens": 20},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "id": "c-1",
                    "choices": [{"message": {"role": "assistant", "content": "pong", "reasoning_content": "先想一下"}, "finish_reason": "stop"}],
                    "usage": {
                        "prompt_tokens": 12,
                        "completion_tokens": 6,
                        "total_tokens": 18,
                        "prompt_tokens_details": {"cached_tokens": 4},
                        "completion_tokens_details": {"reasoning_tokens": 3},
                    },
                },
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(upstream_handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                headers = await _login(client, "root")
                p_resp = await client.post(
                    "/api/v1/providers",
                    headers=headers,
                    json={"name": "vllm-probe", "kind": "vllm", "base_url": "http://10.0.0.60:8000/v1", "auth_type": "none"},
                )
                provider_id = p_resp.json()["data"]["id"]
                m_resp = await client.post(
                    "/api/v1/models",
                    headers=headers,
                    json={
                        "provider_id": provider_id,
                        "external_id": "Qwen3-32B",
                        "display_name": "Qwen3 32B",
                        "model_kind": "chat",
                        "model_family": "qwen",
                        "capabilities": ["text", "streaming", "tools", "structured_output", "reasoning"],
                        "context_window": 131072,
                    },
                )
                model_id = m_resp.json()["data"]["id"]

                batch_resp = await client.post(
                    f"/api/v1/models/{model_id}/capabilities/test-batch",
                    headers=headers,
                    json={"capabilities": ["text", "streaming", "tools", "structured_output", "reasoning"]},
                )
                assert batch_resp.status_code == 200
                batch_data = batch_resp.json()["data"]
                assert len(batch_data["results"]) == 5
                assert all(item["result"]["available"] is True for item in batch_data["results"])
                assert set(batch_data["verified_capabilities"]) == {"text", "streaming", "tools", "structured_output", "reasoning"}

                calls_resp = await client.get(f"/api/v1/models/{model_id}/calls", headers=headers)
                assert calls_resp.status_code == 200
                call_items = calls_resp.json()["data"]["records"]
                assert len(call_items) >= 5
                assert any(item["ttft_ms"] is not None for item in call_items)
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await mock_client.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_model_eligibility_and_passive_self_healing(tmp_path) -> None:
    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'heal.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        async with sessions.begin() as db:
            prov = ProviderConnection(
                id=1, name="p", name_key="p", kind=ProviderKind.VLLM, base_url="http://10.0.0.1/v1", auth_type="none", creator_id=1, status=1, is_deleted=0
            )
            chat_model = ModelCatalog(
                id=1,
                provider_id=1,
                external_id="Qwen3-32B",
                display_name="Qwen3",
                model_kind=ModelKind.CHAT,
                model_family=ModelFamily.QWEN,
                verified_capabilities=[ModelCapability.TEXT],
                context_window=65536,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            emb_model = ModelCatalog(
                id=2,
                provider_id=1,
                external_id="bge-m3",
                display_name="BGE",
                model_kind=ModelKind.EMBEDDING,
                verified_capabilities=[ModelCapability.EMBEDDING],
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            db.add_all([prov, chat_model, emb_model])

        async with sessions() as db:
            prov = await db.get(ProviderConnection, 1)
            chat_model = await db.get(ModelCatalog, 1)
            emb_model = await db.get(ModelCatalog, 2)

            ineligible_emb = check_model_eligibility(emb_model, prov)
            assert ineligible_emb is not None and ineligible_emb[0] == SessionModelReason.CAPABILITY

            await record_model_availability(db, chat_model, failure=RunModelFailureReason.AUTHENTICATION, available=False)
            await db.commit()
            await db.refresh(chat_model)
            assert chat_model.availability_failure == RunModelFailureReason.AUTHENTICATION
            blocked = check_model_eligibility(chat_model, prov)
            assert blocked is not None and blocked[0] == SessionModelReason.UNAVAILABLE

            await record_model_availability(db, chat_model, failure=None, available=True)
            await db.commit()
            await db.refresh(chat_model)
            assert chat_model.availability_failure is None
            assert check_model_eligibility(chat_model, prov) is None

        await engine.dispose()

    asyncio.run(scenario())
