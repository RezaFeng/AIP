# -*- coding: utf-8 -*-
"""验证内网供应商目录 CRUD、凭据在线热轮换、多副本 Endpoint CRUD、默认槽位及 Embedding/Rerank/OCR 通道。"""

import asyncio
import json

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.model import ModelDefaultSlot, ModelFamily, ModelKind, ProviderKind
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import infer_model_metadata
from app.services.providers.gateway import (
    embed_texts,
    load_model_endpoints,
    parse_ocr,
    rerank_documents,
    resolve_single_endpoint,
)
from app.services.providers.resilience import reset_resilience_state

PASSWORD = "StrongPassword123"


async def _login(client: httpx.AsyncClient, username: str) -> dict[str, str]:
    resp = await client.post("/api/v1/auth/login", json={"identifier": username, "password": PASSWORD})
    assert resp.status_code == 200
    token = resp.json()["data"]["access_token"]
    return {"Authorization": f"Bearer {token}"}


def test_provider_catalog_hot_rotation_endpoints_and_default_slots(tmp_path) -> None:
    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'catalog.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions() as db:
            db.add_all(
                [
                    Admin(username="root", password=hash_password(PASSWORD), role="admin", status=1, is_deleted=0),
                    Admin(username="member", password=hash_password(PASSWORD), role="user", status=1, is_deleted=0),
                ]
            )
            await db.commit()

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                admin_headers = await _login(client, "root")
                user_headers = await _login(client, "member")

                kinds_resp = await client.get("/api/v1/providers/kinds", headers=admin_headers)
                assert kinds_resp.status_code == 200
                kind_names = {item["kind"] for item in kinds_resp.json()["data"]}
                assert kind_names == {"vllm", "sglang", "mindie", "tei", "paddleocr", "openai_compatible"}

                assert (await client.get("/api/v1/providers", headers=user_headers)).status_code == 403

                bad_url = await client.post(
                    "/api/v1/providers",
                    headers=admin_headers,
                    json={"name": "bad-meta", "kind": "vllm", "base_url": "http://169.254.169.254/latest"},
                )
                assert bad_url.status_code == 400

                p1_resp = await client.post(
                    "/api/v1/providers",
                    headers=admin_headers,
                    json={
                        "name": "内网 vLLM 节点 A",
                        "kind": "vllm",
                        "base_url": "http://192.168.7.153:8000/v1",
                        "auth_type": "bearer",
                        "api_key": "sk-initial-key",
                        "connect_timeout_seconds": 5,
                        "first_token_timeout_seconds": 120,
                        "stream_idle_timeout_seconds": 30,
                        "max_concurrency": 16,
                    },
                )
                assert p1_resp.status_code == 201
                p1 = p1_resp.json()["data"]
                assert p1["has_api_key"] is True
                assert "sk-initial-key" not in p1_resp.text

                p2_resp = await client.post(
                    "/api/v1/providers",
                    headers=admin_headers,
                    json={
                        "name": "内网 vLLM 节点 B",
                        "kind": "vllm",
                        "base_url": "http://192.168.7.154:8000/v1",
                        "auth_type": "none",
                    },
                )
                assert p2_resp.status_code == 201
                p2 = p2_resp.json()["data"]

                m_resp = await client.post(
                    "/api/v1/models",
                    headers=admin_headers,
                    json={
                        "provider_id": p1["id"],
                        "external_id": "Qwen3-32B",
                        "display_name": "Qwen3 32B",
                        "model_kind": "chat",
                        "model_family": "qwen",
                        "capabilities": ["text", "streaming", "tools"],
                        "context_window": 131072,
                        "max_output_tokens": 8192,
                    },
                )
                assert m_resp.status_code == 201
                model_data = m_resp.json()["data"]
                assert model_data["endpoint_count"] == 1

                async with sessions() as db:
                    admin_row = await db.scalar(select(Admin).where(Admin.username == "root"))
                    db.add(
                        AgentRun(
                            id="run-active-1",
                            owner_id=admin_row.id,
                            thread_id="thread-active-1",
                            model_id=model_data["id"],
                            state="running",
                        )
                    )
                    await db.commit()

                rotate_resp = await client.put(
                    f"/api/v1/providers/{p1['id']}",
                    headers=admin_headers,
                    json={
                        "api_key": "sk-rotated-key",
                        "first_token_timeout_seconds": 180,
                        "max_concurrency": 32,
                    },
                )
                assert rotate_resp.status_code == 200
                rotated = rotate_resp.json()["data"]
                assert rotated["first_token_timeout_seconds"] == 180
                assert rotated["max_concurrency"] == 32
                assert "sk-rotated-key" not in rotate_resp.text

                ep_create = await client.post(
                    f"/api/v1/models/{model_data['id']}/endpoints",
                    headers=admin_headers,
                    json={
                        "provider_id": p2["id"],
                        "external_id": "Qwen3-32B-replica",
                        "weight": 200,
                        "priority": 1,
                        "max_concurrency": 8,
                        "remark": "备节点",
                    },
                )
                assert ep_create.status_code == 201
                ep_data = ep_create.json()["data"]

                ep_list = await client.get(f"/api/v1/models/{model_data['id']}/endpoints", headers=admin_headers)
                assert ep_list.status_code == 200
                assert len(ep_list.json()["data"]) == 2

                async with sessions() as db:
                    catalog_model = await db.get(ModelCatalog, model_data["id"])
                    loaded = await load_model_endpoints(db, catalog_model)
                    assert len(loaded) == 2
                    assert [ep.priority for ep in loaded] == [0, 1]

                ep_update = await client.put(
                    f"/api/v1/models/{model_data['id']}/endpoints/{ep_data['id']}",
                    headers=admin_headers,
                    json={"weight": 150, "enabled": False},
                )
                assert ep_update.status_code == 200
                assert ep_update.json()["data"]["weight"] == 150
                assert ep_update.json()["data"]["enabled"] is False

                ep_del = await client.delete(f"/api/v1/models/{model_data['id']}/endpoints/{ep_data['id']}", headers=admin_headers)
                assert ep_del.status_code == 200

                summary_slot = await client.post(
                    f"/api/v1/models/{model_data['id']}/default",
                    headers=admin_headers,
                    json={"slot": ModelDefaultSlot.SUMMARY.value},
                )
                assert summary_slot.status_code == 200
                assert summary_slot.json()["data"]["default_slot"] == ModelDefaultSlot.SUMMARY.value

                emb_resp = await client.post(
                    "/api/v1/models",
                    headers=admin_headers,
                    json={
                        "provider_id": p2["id"],
                        "external_id": "bge-m3",
                        "display_name": "BGE M3",
                        "model_kind": "embedding",
                        "embedding_dimensions": 1024,
                    },
                )
                assert emb_resp.status_code == 201
                emb_id = emb_resp.json()["data"]["id"]
                emb_slot = await client.post(
                    f"/api/v1/models/{emb_id}/default",
                    headers=admin_headers,
                    json={"slot": ModelDefaultSlot.EMBEDDING.value},
                )
                assert emb_slot.status_code == 200
                assert emb_slot.json()["data"]["default_slot"] == ModelDefaultSlot.EMBEDDING.value
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(scenario())


def test_infer_model_metadata() -> None:
    assert infer_model_metadata("Qwen3-235B-A22B", ProviderKind.VLLM) == (ModelKind.CHAT, ModelFamily.QWEN)
    assert infer_model_metadata("DeepSeek-R1", ProviderKind.SGLANG) == (ModelKind.CHAT, ModelFamily.DEEPSEEK)
    assert infer_model_metadata("MiniMax-M1", ProviderKind.VLLM) == (ModelKind.CHAT, ModelFamily.MINIMAX)
    assert infer_model_metadata("bge-m3", ProviderKind.TEI) == (ModelKind.EMBEDDING, ModelFamily.GENERAL)
    assert infer_model_metadata("bge-reranker-v2-m3", ProviderKind.TEI) == (ModelKind.RERANK, ModelFamily.GENERAL)
    assert infer_model_metadata("PaddleOCR-VL", ProviderKind.PADDLEOCR) == (ModelKind.OCR, ModelFamily.PADDLEOCR)


def test_embedding_rerank_and_ocr_gateway_channels(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        seen_paths: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_paths.append(request.url.path)
            body = json.loads(request.content.decode("utf-8"))
            if request.url.path.endswith("/embeddings"):
                inputs = body["input"]
                return httpx.Response(
                    200,
                    json={
                        "data": [{"index": i, "embedding": [0.1 * (i + 1), 0.2, 0.3]} for i in range(len(inputs))],
                        "usage": {"prompt_tokens": len(inputs) * 4},
                    },
                )
            if request.url.path.endswith("/rerank"):
                return httpx.Response(
                    200,
                    json={
                        "results": [
                            {"index": 1, "relevance_score": 0.92, "document": {"text": "doc-b"}},
                            {"index": 0, "relevance_score": 0.41, "document": {"text": "doc-a"}},
                        ],
                        "usage": {"total_tokens": 25},
                    },
                )
            if request.url.path.endswith("/ocr"):
                return httpx.Response(
                    200,
                    json={"result": {"ocrResults": [{"text": "第一行文字"}, {"text": "第二行表格"}]}},
                )
            return httpx.Response(
                200,
                json={
                    "id": "ocr-vl-1",
                    "choices": [{"message": {"role": "assistant", "content": "# 发票标题\n金额 100"}}],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 15, "total_tokens": 135},
                },
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        tei_prov = ProviderConnection(
            id=41, name="tei", name_key="tei", kind=ProviderKind.TEI, base_url="http://10.0.0.41:8080/v1", auth_type="none", status=1, is_deleted=0
        )
        emb_model = ModelCatalog(
            id=401, provider_id=41, external_id="bge-m3", display_name="BGE", model_kind=ModelKind.EMBEDDING, embedding_dimensions=3, status=1, is_deleted=0
        )
        emb_res = await embed_texts(emb_model, [resolve_single_endpoint(emb_model, tei_prov, endpoint_id=4001)], ["a", "b", "c"], batch_size=2)
        assert len(emb_res.embeddings) == 3
        assert emb_res.dimensions == 3
        assert emb_res.input_tokens == 12
        assert emb_res.endpoint_id == 4001

        rr_model = ModelCatalog(id=402, provider_id=41, external_id="bge-reranker", display_name="RR", model_kind=ModelKind.RERANK, status=1, is_deleted=0)
        rr_res = await rerank_documents(rr_model, [resolve_single_endpoint(rr_model, tei_prov, endpoint_id=4002)], "查询", ["doc-a", "doc-b"], top_n=1)
        assert len(rr_res.results) == 1
        assert rr_res.results[0].index == 1
        assert rr_res.results[0].score == pytest.approx(0.92)
        assert rr_res.input_tokens == 25

        paddle_prov = ProviderConnection(
            id=42, name="paddle", name_key="paddle", kind=ProviderKind.PADDLEOCR, base_url="http://10.0.0.42:8090", auth_type="none", status=1, is_deleted=0
        )
        paddle_model = ModelCatalog(
            id=403,
            provider_id=42,
            external_id="PaddleOCR-v4",
            display_name="Paddle",
            model_kind=ModelKind.OCR,
            model_family=ModelFamily.PADDLEOCR,
            status=1,
            is_deleted=0,
        )
        ocr_rest = await parse_ocr(paddle_model, [resolve_single_endpoint(paddle_model, paddle_prov, endpoint_id=4003)], b"\x89PNG\r\n")
        assert ocr_rest.text == "第一行文字\n第二行表格"
        assert len(ocr_rest.raw_blocks) == 2

        vllm_prov = ProviderConnection(
            id=43, name="vllm-ocr", name_key="vllm-ocr", kind=ProviderKind.VLLM, base_url="http://10.0.0.43:8000/v1", auth_type="none", status=1, is_deleted=0
        )
        vl_model = ModelCatalog(
            id=404,
            provider_id=43,
            external_id="PaddleOCR-VL",
            display_name="PaddleVL",
            model_kind=ModelKind.OCR,
            model_family=ModelFamily.PADDLEOCR,
            status=1,
            is_deleted=0,
        )
        ocr_vl = await parse_ocr(vl_model, [resolve_single_endpoint(vl_model, vllm_prov, endpoint_id=4004)], b"\x89PNG\r\n")
        assert "发票标题" in ocr_vl.text
        assert ocr_vl.input_tokens == 120
        assert ocr_vl.output_tokens == 15

        await mock_client.aclose()

    asyncio.run(scenario())
