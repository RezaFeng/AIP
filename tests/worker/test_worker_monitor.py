# -*- coding: utf-8 -*-
"""Worker 心跳与健康探针 v2 测试：心跳注册/排空/停机与 /health/ready 切换。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from app.services.worker.monitor import count_active_workers, register_worker, stop_worker, touch_worker
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_worker_heartbeat_ready_probe_and_draining(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="worker-v2.db",
        users=(TestUserSpec(id=1, username="wk-admin", role=UserRole.ADMIN),),
    ) as env:
        sessions = env.sessions
        client = env.client

        # 初始无执行器：/health/ready 返回 503
        r0 = await client.get("/health/ready")
        assert r0.status_code == 503
        assert r0.json()["worker_available"] is False

        # 注册两个执行器：1 正常（并发 8、活跃 2），1 排空（并发 4、活跃 1）
        async with sessions.begin() as db:
            await register_worker(db, "worker-node-1", hostname="node-1", max_concurrency=8)
            await touch_worker(db, "worker-node-1", active_runs=2, draining=False)
            await register_worker(db, "worker-node-2", hostname="node-2", max_concurrency=4)
            await touch_worker(db, "worker-node-2", active_runs=1, draining=True)

        async with sessions() as db:
            assert await count_active_workers(db) == 1

        r1 = await client.get("/health/ready")
        assert r1.status_code == 200
        assert r1.json() == {"status": "ok", "database": True, "worker_available": True}

        # 停止可接新执行器后，仅剩排空执行器 -> /health/ready 恢复 503
        async with sessions.begin() as db:
            await stop_worker(db, "worker-node-1")
        r2 = await client.get("/health/ready")
        assert r2.status_code == 503
        assert r2.json()["worker_available"] is False
