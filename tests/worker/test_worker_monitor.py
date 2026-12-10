# -*- coding: utf-8 -*-
"""Worker 监控与健康探针 v2 测试：心跳注册/停机、/health/ready 503->200 切换与 /api/v2/platform/workers 指标。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from app.services.worker.monitor import register_worker, stop_worker, touch_worker
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_worker_heartbeat_ready_probe_and_platform_status(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="worker-v2.db",
        users=(
            TestUserSpec(id=1, username="wk-admin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="wk-user", role=UserRole.USER),
        ),
    ) as env:
        sessions = env.sessions
        client = env.client
        admin_h = env.auth("wk-admin")
        user_h = env.auth("wk-user")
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
