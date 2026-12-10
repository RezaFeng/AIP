# -*- coding: utf-8 -*-
"""智能体域 v2 测试：CRUD、If-Match 乐观锁、所有权隔离、不可变修订版发布/回滚、绑定健康度与系统默认助手。"""

from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.services.agents.service import ensure_system_default_agent
from tests.support.models import seed_model_with_endpoint


@asynccontextmanager
async def _agents_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'agents-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="ag-admin", password=hash_password("StrongPass123!"), role=UserRole.ADMIN, status=1, is_deleted=0))
        db.add(Admin(id=2, username="ag-owner", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        db.add(Admin(id=3, username="ag-other", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        seed_model_with_endpoint(db, model_id=1, provider_id=1, external_id="qwen3", display_name="Qwen3", creator_id=1)
    async with sessions() as db:
        await ensure_system_default_agent(db, fallback_owner_id=1)

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            tokens = {}
            for name in ("ag-admin", "ag-owner", "ag-other"):
                tok = (await client.post("/api/v2/auth/tokens", json={"identifier": name, "password": "StrongPass123!"})).json()["access_token"]
                tokens[name] = {"Authorization": f"Bearer {tok}"}
            yield client, tokens["ag-admin"], tokens["ag-owner"], tokens["ag-other"]
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_agent_crud_revisions_rollback_and_isolation(tmp_path: Path):
    async with _agents_env(tmp_path) as (client, admin_h, owner_h, other_h):
        # 创建智能体（自动发布 v1 修订版）
        created = await client.post(
            "/api/v2/agents",
            headers=owner_h,
            json={
                "name": "合同审查专员",
                "category": "法务",
                "system_prompt": "你是严谨的合同审查助手 v1",
                "default_model_id": 1,
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        agent = created.json()
        aid = agent["id"]
        assert agent["published_revision"] == 1
        assert created.headers["etag"] == '"v1"'

        # 跨用户隔离：非所有者不可读写
        assert (await client.get(f"/api/v2/agents/{aid}", headers=other_h)).status_code == 404
        assert (
            await client.post(
                f"/api/v2/agents/{aid}/update",
                headers={**other_h, "If-Match": '"v1"'},
                json={"name": "窃取"},
            )
        ).status_code == 404

        # 筛选检索
        filtered = await client.get("/api/v2/agents?q=合同&category=法务&enabled=true", headers=owner_h)
        assert filtered.status_code == 200
        assert filtered.json()["total"] == 1

        # 草稿更新不自动发布修订版；显式 POST /revisions 发布 v2
        upd = await client.post(
            f"/api/v2/agents/{aid}/update",
            headers={**owner_h, "If-Match": '"v1"'},
            json={"system_prompt": "你是严谨的合同审查助手 v2"},
        )
        assert upd.status_code == 200
        assert upd.json()["published_revision"] == 1

        pub = await client.post(
            f"/api/v2/agents/{aid}/revisions",
            headers={**owner_h, "If-Match": upd.headers["etag"]},
            json={"change_note": "升级提示词至 v2"},
        )
        assert pub.status_code == 201, pub.text
        assert pub.json()["published_revision"] == 2

        revs = await client.get(f"/api/v2/agents/{aid}/revisions", headers=owner_h)
        assert revs.status_code == 200
        assert revs.json()["total"] == 2

        rev2_detail = await client.get(f"/api/v2/agents/{aid}/revisions/2", headers=owner_h)
        assert rev2_detail.status_code == 200
        assert "v2" in rev2_detail.json()["prompt_content"]

        # 回滚当前发布修订版到 v1
        rb = await client.post(
            f"/api/v2/agents/{aid}/published-revision/set",
            headers={**owner_h, "If-Match": pub.headers["etag"]},
            json={"revision": 1, "change_note": "回滚 v1"},
        )
        assert rb.status_code == 200, rb.text
        assert rb.json()["published_revision"] == 1

        # 绑定健康检查
        health = await client.get(f"/api/v2/agents/{aid}/bindings/health", headers=owner_h)
        assert health.status_code == 200
        assert health.json()["outdated_count"] == 0

        # 平台默认助手：普通用户只读摘要，管理员可编辑
        u_def = await client.get("/api/v2/platform/default-agent", headers=owner_h)
        assert u_def.status_code == 200
        assert u_def.json()["can_edit"] is False
        assert u_def.json()["config"] is None

        a_def = await client.get("/api/v2/platform/default-agent", headers=admin_h)
        assert a_def.status_code == 200
        assert a_def.json()["can_edit"] is True
        a_def_upd = await client.post(
            "/api/v2/platform/default-agent/update",
            headers={**admin_h, "If-Match": a_def.headers["etag"]},
            json={"welcome_message": "欢迎使用 Y-Point v2"},
        )
        assert a_def_upd.status_code == 200
        assert a_def_upd.json()["welcome_message"] == "欢迎使用 Y-Point v2"

        # 软删除智能体（需 If-Match）
        deleted = await client.post(
            f"/api/v2/agents/{aid}/delete",
            headers={**owner_h, "If-Match": rb.headers["etag"]},
        )
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/agents/{aid}", headers=owner_h)).status_code == 404
