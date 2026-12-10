# -*- coding: utf-8 -*-
"""Worker 监控与健康探针 v2 测试：心跳注册/停机、/health/ready 503->200 切换与 /api/v2/platform/workers 指标。"""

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
from app.services.worker.monitor import register_worker, stop_worker, touch_worker


@asynccontextmanager
async def _worker_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'worker-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="wk-admin", password=hash_password("StrongPass123!"), role=UserRole.ADMIN, status=1, is_deleted=0))
        db.add(Admin(id=2, username="wk-user", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            a_h = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'wk-admin', 'password': 'StrongPass123!'})).json()['access_token']}"}
            u_h = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'wk-user', 'password': 'StrongPass123!'})).json()['access_token']}"}
            yield sessions, client, a_h, u_h
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_worker_heartbeat_ready_probe_and_platform_status(tmp_path: Path):
    async with _worker_env(tmp_path) as (sessions, client, admin_h, user_h):
        # 初始无执行器：/health/ready 返回 503
        r0 = await client.get("/health/ready")
        assert r0.status_code == 503
        assert r0.json()["worker_available"] is False

        # 注册心跳后：/health/ready 返回 200
        async with sessions.begin() as db:
            await register_worker(db, "worker-node-1")
            await touch_worker(db, "worker-node-1")

        r1 = await client.get("/health/ready")
        assert r1.status_code == 200
        assert r1.json() == {"status": "ok", "database": True, "worker_available": True}

        # /api/v2/platform/workers 仅管理员可访问
        assert (await client.get("/api/v2/platform/workers", headers=user_h)).status_code == 403
        ws = await client.get("/api/v2/platform/workers", headers=admin_h)
        assert ws.status_code == 200
        assert ws.json()["worker_available"] is True
        assert ws.json()["active_workers"] == 1

        # 停止执行器后 /health/ready 恢复 503
        async with sessions.begin() as db:
            await stop_worker(db, "worker-node-1")
        r2 = await client.get("/health/ready")
        assert r2.status_code == 503
        assert r2.json()["worker_available"] is False
