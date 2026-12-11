# -*- coding: utf-8 -*-
"""Worker 监控与健康探针 v2 测试：心跳注册/排空/停机、/health/ready 切换、负载水位与 O(N) 工具耗时聚合。"""

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import RunEventType, RunState
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.services.worker.monitor import register_worker, stop_worker, touch_worker
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_worker_heartbeat_ready_probe_draining_and_metrics(tmp_path: Path):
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

        # 注册两个执行器：1 正常（并发 8、活跃 2），1 排空（并发 4、活跃 1）
        async with sessions.begin() as db:
            await register_worker(db, "worker-node-1", hostname="node-1", max_concurrency=8)
            await touch_worker(db, "worker-node-1", active_runs=2, draining=False)
            await register_worker(db, "worker-node-2", hostname="node-2", max_concurrency=4)
            await touch_worker(db, "worker-node-2", active_runs=1, draining=True)

            # 写入一条完成运行与一组工具事件验证 O(N) 窗口聚合
            now = shanghai_now(naive=True)
            rid = str(uuid4())
            call_id = str(uuid4())
            db.add(AgentRun(id=rid, owner_id=1, thread_id=str(uuid4()), state=RunState.COMPLETED, version=1))
            db.add_all(
                [
                    AgentRunEvent(
                        run_id=rid,
                        sequence=1,
                        event_type=RunEventType.TOOL_STARTED,
                        state=RunState.RUNNING,
                        tool_call_id=call_id,
                        tool_name="demo",
                        create_time=now - timedelta(seconds=5),
                    ),
                    AgentRunEvent(
                        run_id=rid,
                        sequence=2,
                        event_type=RunEventType.TOOL_COMPLETED,
                        state=RunState.RUNNING,
                        tool_call_id=call_id,
                        tool_name="demo",
                        create_time=now - timedelta(seconds=3),
                    ),
                    AgentRunEvent(
                        run_id=rid,
                        sequence=3,
                        event_type=RunEventType.STATE,
                        state=RunState.COMPLETED,
                        create_time=now - timedelta(seconds=2),
                    ),
                ]
            )

        r1 = await client.get("/health/ready")
        assert r1.status_code == 200
        assert r1.json() == {"status": "ok", "database": True, "worker_available": True}

        # /api/v2/platform/workers 仅管理员可访问，并准确返回排空与水位统计
        assert (await client.get("/api/v2/platform/workers", headers=user_h)).status_code == 403
        ws = await client.get("/api/v2/platform/workers", headers=admin_h)
        assert ws.status_code == 200
        body = ws.json()
        assert body["worker_available"] is True
        assert body["active_workers"] == 1
        assert body["draining_workers"] == 1
        assert body["active_runs"] == 3
        assert body["total_concurrency"] == 8
        assert body["run_sample_count"] == 1
        assert body["run_failure_rate"] == 0.0
        assert body["tool_sample_count"] == 1
        assert 1900 <= body["avg_tool_duration_ms"] <= 2100

        # 停止可接新执行器后，仅剩排空执行器 -> /health/ready 恢复 503，但 latest_heartbeat_at 仍可 O(1) 命中
        async with sessions.begin() as db:
            await stop_worker(db, "worker-node-1")
        r2 = await client.get("/health/ready")
        assert r2.status_code == 503
        assert r2.json()["worker_available"] is False
        ws2 = await client.get("/api/v2/platform/workers", headers=admin_h)
        assert ws2.status_code == 200
        assert ws2.json()["latest_heartbeat_at"] is not None

