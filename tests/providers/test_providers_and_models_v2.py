# -*- coding: utf-8 -*-
"""供应商与模型目录 v2 测试：Provider/Model/Endpoint CRUD、If-Match、批量导入、多槽位默认绑定、能力探活与权限隔离。"""

from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.schemas.provider import ModelTestOut


@asynccontextmanager
async def _providers_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'providers-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="p-admin", password=hash_password("StrongPass123!"), role=UserRole.ADMIN, status=1, is_deleted=0))
        db.add(Admin(id=2, username="p-user", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            a_tok = (await client.post("/api/v2/auth/tokens", json={"identifier": "p-admin", "password": "StrongPass123!"})).json()["access_token"]
            u_tok = (await client.post("/api/v2/auth/tokens", json={"identifier": "p-user", "password": "StrongPass123!"})).json()["access_token"]
            yield client, {"Authorization": f"Bearer {a_tok}"}, {"Authorization": f"Bearer {u_tok}"}
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_provider_model_endpoint_crud_defaults_and_probes(tmp_path: Path):
    async with _providers_env(tmp_path) as (client, admin_h, user_h):
        # 供应商类型与权限控制
        kinds = await client.get("/api/v2/providers/kinds", headers=admin_h)
        assert kinds.status_code == 200
        assert len(kinds.json()) >= 1
        assert (await client.get("/api/v2/providers/kinds", headers=user_h)).status_code == 403

        # 创建供应商
        p_resp = await client.post(
            "/api/v2/providers",
            headers=admin_h,
            json={
                "name": "vLLM-Prod",
                "kind": "openai_compatible",
                "base_url": "http://127.0.0.1:8001/v1",
                "auth_type": "bearer",
                "api_key": "sk-secret-1",
            },
        )
        assert p_resp.status_code == 201, p_resp.text
        provider = p_resp.json()
        assert provider["has_api_key"] is True
        p_etag = p_resp.headers["etag"]

        # Merge Patch 更新：省略 api_key 保留原密钥，传 null 清空密钥
        p_upd1 = await client.post(
            f"/api/v2/providers/{provider['id']}/update",
            headers={**admin_h, "If-Match": p_etag},
            json={"remark": "主力集群"},
        )
        assert p_upd1.status_code == 200
        assert p_upd1.json()["has_api_key"] is True

        p_upd2 = await client.post(
            f"/api/v2/providers/{provider['id']}/update",
            headers={**admin_h, "If-Match": p_upd1.headers["etag"]},
            json={"api_key": None, "auth_type": "none"},
        )
        assert p_upd2.status_code == 200
        assert p_upd2.json()["has_api_key"] is False

        # 创建逻辑模型（显式绑定主 Endpoint）并新增备用 Endpoint
        m_resp = await client.post(
            "/api/v2/models",
            headers=admin_h,
            json={
                "display_name": "Qwen3 32B",
                "capabilities": ["text", "tools"],
                "context_window": 32768,
                "endpoints": [{"provider_id": provider["id"], "external_id": "Qwen3-32B"}],
            },
        )
        assert m_resp.status_code == 201, m_resp.text
        model = m_resp.json()
        assert model["endpoint_count"] == 1

        ep_resp = await client.post(
            f"/api/v2/models/{model['id']}/endpoints",
            headers=admin_h,
            json={"provider_id": provider["id"], "external_id": "Qwen3-32B-Backup", "priority": 10, "weight": 50},
        )
        assert ep_resp.status_code == 201
        ep = ep_resp.json()

        ep_upd = await client.post(
            f"/api/v2/models/{model['id']}/endpoints/{ep['id']}/update",
            headers={**admin_h, "If-Match": ep_resp.headers["etag"]},
            json={"weight": 80, "enabled": False},
        )
        assert ep_upd.status_code == 200
        assert ep_upd.json()["weight"] == 80

        # 批量导入（重复项自动跳过）
        imp = await client.post(
            "/api/v2/models/batch-import",
            headers=admin_h,
            json={
                "provider_id": provider["id"],
                "models": [
                    {"external_id": "Qwen3-32B", "display_name": "dup"},
                    {"external_id": "Qwen3-8B", "display_name": "Qwen3 8B", "capabilities": ["text"]},
                ],
            },
        )
        assert imp.status_code == 201
        assert len(imp.json()["created"]) == 1
        assert imp.json()["skipped_existing"] == ["Qwen3-32B"]

        # 统一能力探活 -> 标记 verified_capabilities，普通用户仅可见已验证可用模型
        async def _fake_batch(_model, _provider, caps, **_kw):
            return [
                (
                    cap,
                    ModelTestOut(
                        model_id=_model.id,
                        endpoint_id=None,
                        external_id="Qwen3-32B",
                        available=True,
                        latency_ms=42,
                        upstream_status_code=200,
                        failure=None,
                    ),
                )
                for cap in caps
            ]

        with patch("app.services.providers.catalog.probe_capabilities_batch", new=_fake_batch):
            probe = await client.post(
                f"/api/v2/models/{model['id']}/probes",
                headers=admin_h,
                json={"capabilities": ["text", "tools"]},
            )
        assert probe.status_code == 200, probe.text
        assert set(probe.json()["verified_capabilities"]) == {"text", "tools"}

        avail_for_user = await client.get("/api/v2/models?available_only=true", headers=user_h)
        assert avail_for_user.status_code == 200
        assert [m["id"] for m in avail_for_user.json()["items"]] == [model["id"]]

        # 网关调用记录分页
        calls = await client.get(f"/api/v2/models/{model['id']}/gateway-calls?page=1&page_size=10", headers=admin_h)
        assert calls.status_code == 200
        assert calls.json()["total"] >= 2

        # 多槽位默认绑定与清空
        set_def = await client.post(
            "/api/v2/models/defaults/update",
            headers=admin_h,
            json={"chat_default": model["id"], "summary_default": model["id"]},
        )
        assert set_def.status_code == 200
        assert set_def.json()["chat_default"] == model["id"]
        assert set_def.json()["summary_default"] == model["id"]

        # 删除备用 Endpoint
        ep_del = await client.post(
            f"/api/v2/models/{model['id']}/endpoints/{ep['id']}/delete",
            headers={**admin_h, "If-Match": ep_upd.headers["etag"]},
        )
        assert ep_del.status_code == 204
