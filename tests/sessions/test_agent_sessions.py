# -*- coding: utf-8 -*-
"""会话域 v2 测试：会话 CRUD、If-Match、原生提交（201 + SSE + Idempotency-Key）、游标消息、指标、授权撤回与检查点分叉。"""

from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from langchain_core.messages import AIMessage
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.services.agents.service import ensure_system_default_agent
from app.services.harness.engine import execute_text_run
from app.services.sessions import protocol as session_protocol
from tests.support.ag_ui import _submission_stream
from tests.support.models import ScriptedChatModel, seed_model_with_endpoint


@asynccontextmanager
async def _sessions_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'sessions-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="s-owner", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        db.add(Admin(id=2, username="s-other", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        seed_model_with_endpoint(db, model_id=1, provider_id=1, external_id="qwen3", display_name="Qwen3", creator_id=1)
    async with sessions() as db:
        await ensure_system_default_agent(db, fallback_owner_id=1)

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            h1 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 's-owner', 'password': 'StrongPass123!'})).json()['access_token']}"}
            h2 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 's-other', 'password': 'StrongPass123!'})).json()['access_token']}"}
            yield sessions, client, h1, h2
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_session_lifecycle_messages_metrics_fork_and_grants(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    checkpoint_path = tmp_path / "checkpoint.db"
    monkeypatch.setattr(get_config(), "CHECKPOINT_SQLITE_PATH", checkpoint_path)
    async with _sessions_env(tmp_path) as (sessions, client, h1, h2):
        # 创建与分页查询
        created = await client.post("/api/v2/sessions", headers=h1, json={"title": "季度复盘"})
        assert created.status_code == 201, created.text
        sess = created.json()
        sid = sess["id"]
        assert created.headers["etag"] == '"v1"'

        # 跨用户隔离
        assert (await client.get(f"/api/v2/sessions/{sid}", headers=h2)).status_code == 404

        # 更新标题与归档（If-Match）
        upd = await client.post(
            f"/api/v2/sessions/{sid}/update",
            headers={**h1, "If-Match": '"v1"'},
            json={"title": "Q4 复盘", "archived": False},
        )
        assert upd.status_code == 200
        assert upd.json()["title"] == "Q4 复盘"

        # 1) 原生 JSON 201 提交 + 真实 Harness 执行完成
        r1 = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "第一轮提问"},
        )
        assert r1.status_code == 201, r1.text
        run1_id = r1.json()["id"]

        run1 = await execute_text_run(
            sessions,
            run1_id,
            ScriptedChatModel(responses=[AIMessage(content="第一轮回答。")]),
            checkpoint_path,
        )
        assert run1.state == "completed"

        # 2) 原生 SSE 提交（Accept: text/event-stream）
        with patch.object(session_protocol, "build_run_stream", _submission_stream):
            sse_resp = await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**h1, "Idempotency-Key": str(uuid4()), "Accept": "text/event-stream"},
                json={"input_text": "第二轮提问"},
            )
        assert sse_resp.status_code == 200
        assert sse_resp.headers["X-Y-Point-Run-ID"]

        # 游标分页读取会话消息（limit=2 向前翻页）
        page1 = (await client.get(f"/api/v2/sessions/{sid}/messages?limit=2", headers=h1)).json()
        assert len(page1["items"]) == 2
        assert page1["has_more"] is True
        page2 = (await client.get(f"/api/v2/sessions/{sid}/messages?limit=2&before={page1['next_cursor']}", headers=h1)).json()
        assert len(page2["items"]) == 1
        assert page2["items"][0]["content"] == "第一轮提问"

        # 会话指标 & 审批授权查询/撤回
        metrics = await client.get(f"/api/v2/sessions/{sid}/metrics", headers=h1)
        assert metrics.status_code == 200
        assert metrics.json()["run_count"] == 2

        grants = await client.get(f"/api/v2/sessions/{sid}/approval-grants", headers=h1)
        assert grants.status_code == 200
        policy_ver = grants.json()["version"]
        revoked = await client.post(
            f"/api/v2/sessions/{sid}/approval-grants/revoke",
            headers={**h1, "If-Match": f'"v{policy_ver}"'},
        )
        assert revoked.status_code == 204

        # 从 run1 检查点分叉新会话（Idempotency-Key 幂等）
        fork_key = str(uuid4())
        fork1 = await client.post(
            f"/api/v2/runs/{run1_id}/fork",
            headers={**h1, "Idempotency-Key": fork_key},
        )
        assert fork1.status_code == 201, fork1.text
        fork2 = await client.post(
            f"/api/v2/runs/{run1_id}/fork",
            headers={**h1, "Idempotency-Key": fork_key},
        )
        assert fork2.status_code == 200
        assert fork2.json()["id"] == fork1.json()["id"]

        # 软删除分叉会话
        fork_del = await client.post(
            f"/api/v2/sessions/{fork1.json()['id']}/delete",
            headers={**h1, "If-Match": fork1.headers["etag"]},
        )
        assert fork_del.status_code == 204
        assert (await client.get(f"/api/v2/sessions/{fork1.json()['id']}", headers=h1)).status_code == 404
