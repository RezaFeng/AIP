# -*- coding: utf-8 -*-
"""API v2 全域核心契约测试：RFC 9457、ETag/If-Match、Idempotency-Key、纯 GET/POST、多槽位默认模型、异步评测与原生会话流。"""

from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from langchain_core.messages import AIMessage
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ModelEndpoint, ProviderConnection
from app.services.agents.prompt_history import claim_and_execute_next_evaluation
from app.services.agents.service import ensure_system_default_agent
from tests.support.models import ScriptedChatModel


@asynccontextmanager
async def _v2_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'v2-contract.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="v2-admin", password=hash_password("StrongPass123!"), role=UserRole.ADMIN, status=1, is_deleted=0))
        db.add(Admin(id=2, username="v2-user", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        db.add(
            ProviderConnection(
                id=1,
                name="ollama-local",
                name_key="ollama-local",
                kind="ollama",
                base_url="http://127.0.0.1:11434/v1",
                creator_id=1,
                status=1,
                is_deleted=0,
            )
        )
        db.add(
            ModelCatalog(
                id=1,
                display_name="Primary Chat",
                capabilities=["text", "tools"],
                verified_capabilities=["text", "tools"],
                context_window=32768,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
        )
        db.add(
            ModelEndpoint(
                model_id=1,
                provider_id=1,
                external_id="qwen3:8b",
                weight=100,
                priority=0,
                enabled=True,
                status=1,
                is_deleted=0,
            )
        )
    async with sessions() as db:
        await ensure_system_default_agent(db, fallback_owner_id=1)

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            admin_login = await client.post("/api/v2/auth/tokens", json={"identifier": "v2-admin", "password": "StrongPass123!"})
            assert admin_login.status_code == 201
            admin_headers = {"Authorization": f"Bearer {admin_login.json()['access_token']}"}

            user_login = await client.post("/api/v2/auth/tokens", json={"identifier": "v2-user", "password": "StrongPass123!"})
            assert user_login.status_code == 201
            user_headers = {"Authorization": f"Bearer {user_login.json()['access_token']}"}

            yield sessions, client, admin_headers, user_headers
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_health_probes_and_rfc9457_problem_detail(tmp_path: Path):
    async with _v2_env(tmp_path) as (_sessions, client, admin_headers, _user_headers):
        live = await client.get("/health/live")
        assert live.status_code == 200
        assert live.json() == {"status": "ok"}

        ready = await client.get("/health/ready")
        # 无 worker 心跳时返回 503 degraded（数据库连通但 worker_available=False）
        assert ready.status_code == 503
        body = ready.json()
        assert body["database"] is True
        assert body["worker_available"] is False

        # 422 校验错误返回 RFC 9457 application/problem+json 且携带字段级 errors[]
        bad = await client.post("/api/v2/providers", headers=admin_headers, json={"name": ""})
        assert bad.status_code == 422
        assert bad.headers["content-type"].startswith("application/problem+json")
        problem = bad.json()
        assert problem["status"] == 422
        assert problem["code"] == "VALIDATION_ERROR"
        assert problem["request_id"]
        assert isinstance(problem["errors"], list) and len(problem["errors"]) >= 1

        # 404 未命中返回 RFC 9457
        missing = await client.get("/api/v2/providers/99999", headers=admin_headers)
        assert missing.status_code == 404
        assert missing.headers["content-type"].startswith("application/problem+json")
        assert missing.json()["status"] == 404


@pytest.mark.anyio
async def test_etag_optimistic_locking_and_multi_slot_defaults(tmp_path: Path):
    async with _v2_env(tmp_path) as (_sessions, client, admin_headers, _user_headers):
        # 读取模型返回 ETag: "v1"
        got = await client.get("/api/v2/models/1", headers=admin_headers)
        assert got.status_code == 200
        assert got.headers["etag"] == '"v1"'
        assert got.json()["version"] == 1

        # 缺少 If-Match -> 428 ETAG_REQUIRED
        no_etag = await client.post("/api/v2/models/1/update", headers=admin_headers, json={"display_name": "Renamed"})
        assert no_etag.status_code == 428
        assert no_etag.json()["code"] == "ETAG_REQUIRED"

        # 过期 If-Match -> 412 ETAG_MISMATCH
        stale = await client.post(
            "/api/v2/models/1/update",
            headers={**admin_headers, "If-Match": '"v99"'},
            json={"display_name": "Renamed"},
        )
        assert stale.status_code == 412
        assert stale.json()["code"] == "ETAG_MISMATCH"

        # 正确 If-Match -> 200 且 ETag 递增为 "v2"
        ok = await client.post(
            "/api/v2/models/1/update",
            headers={**admin_headers, "If-Match": '"v1"'},
            json={"display_name": "Primary Chat v2"},
        )
        assert ok.status_code == 200
        assert ok.headers["etag"] == '"v2"'
        assert ok.json()["display_name"] == "Primary Chat v2"

        # 多槽位默认模型绑定：同一模型可同时绑定 chat_default 与 summary_default
        defaults_set = await client.post(
            "/api/v2/models/defaults/update",
            headers=admin_headers,
            json={"chat_default": 1, "summary_default": 1},
        )
        assert defaults_set.status_code == 200
        slots = defaults_set.json()
        assert slots["chat_default"] == 1
        assert slots["summary_default"] == 1

        # 读取 /models/defaults 与 /models/1 均反映多槽位
        defaults_get = await client.get("/api/v2/models/defaults", headers=admin_headers)
        assert defaults_get.status_code == 200
        assert defaults_get.json()["chat_default"] == 1
        assert defaults_get.json()["summary_default"] == 1

        model_after = await client.get("/api/v2/models/1", headers=admin_headers)
        assert set(model_after.json()["default_slots"]) == {"chat_default", "summary_default"}


@pytest.mark.anyio
async def test_native_session_submit_idempotency_and_cursor_messages(tmp_path: Path):
    async with _v2_env(tmp_path) as (_sessions, client, _admin_headers, user_headers):
        # 系统默认助手只读查询（无写副作用）
        default_agent = await client.get("/api/v2/platform/default-agent", headers=user_headers)
        assert default_agent.status_code == 200
        assert default_agent.json()["is_system_default"] is True

        # 创建会话
        created = await client.post("/api/v2/sessions", headers=user_headers, json={"title": "v2 会话"})
        assert created.status_code == 201
        assert created.headers["etag"] == '"v1"'
        session_id = created.json()["id"]

        # 缺少 Idempotency-Key -> 400
        missing_key = await client.post(f"/api/v2/sessions/{session_id}/runs", headers=user_headers, json={"input_text": "hello"})
        assert missing_key.status_code == 400

        # 携带 Idempotency-Key 提交原生运行 -> 201 RunOut，重放返回同一 run_id
        idem = str(uuid4())
        r1 = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**user_headers, "Idempotency-Key": idem, "If-Match": '"v1"'},
            json={"input_text": "你好 v2"},
        )
        assert r1.status_code == 201, r1.text
        run_id = r1.json()["id"]

        r2 = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**user_headers, "Idempotency-Key": idem},
            json={"input_text": "你好 v2"},
        )
        assert r2.status_code == 201
        assert r2.json()["id"] == run_id

        # 游标分页读取会话消息
        msgs = await client.get(f"/api/v2/sessions/{session_id}/messages?limit=10", headers=user_headers)
        assert msgs.status_code == 200
        page = msgs.json()
        assert page["has_more"] is False
        assert len(page["items"]) == 1
        assert page["items"][0]["content"] == "你好 v2"
        assert page["items"][0]["role"] == "user"


@pytest.mark.anyio
async def test_async_worker_prompt_evaluation_lifecycle(tmp_path: Path):
    async with _v2_env(tmp_path) as (sessions, client, _admin_headers, user_headers):
        # 创建智能体并发布两个修订版
        created = await client.post(
            "/api/v2/agents",
            headers=user_headers,
            json={
                "name": "评测助手",
                "system_prompt": "v1 prompt",
                "default_model_id": 1,
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        agent = created.json()
        agent_id = agent["id"]

        upd = await client.post(
            f"/api/v2/agents/{agent_id}/update",
            headers={**user_headers, "If-Match": f'"v{agent["version"]}"'},
            json={"system_prompt": "v2 prompt"},
        )
        assert upd.status_code == 200, upd.text
        rev2 = await client.post(
            f"/api/v2/agents/{agent_id}/revisions",
            headers={**user_headers, "If-Match": f'"v{upd.json()["version"]}"'},
            json={"change_note": "发布 v2"},
        )
        assert rev2.status_code == 201, rev2.text

        # 提交异步评测任务 -> 202 queued（幂等重放返回 200 同 ID）
        idem = str(uuid4())
        enq1 = await client.post(
            f"/api/v2/agents/{agent_id}/evaluations",
            headers={**user_headers, "Idempotency-Key": idem},
            json={
                "base_revision": 1,
                "candidate_revision": 2,
                "samples": [{"question": "请输出 OK", "expected_contains": "OK"}],
            },
        )
        assert enq1.status_code == 202, enq1.text
        eval_id = enq1.json()["id"]
        assert enq1.json()["state"] == "queued"

        enq2 = await client.post(
            f"/api/v2/agents/{agent_id}/evaluations",
            headers={**user_headers, "Idempotency-Key": idem},
            json={
                "base_revision": 1,
                "candidate_revision": 2,
                "samples": [{"question": "请输出 OK", "expected_contains": "OK"}],
            },
        )
        assert enq2.status_code == 200
        assert enq2.json()["id"] == eval_id

        # Worker 认领并异步执行评测
        fake_model = ScriptedChatModel(responses=[AIMessage(content="OK from v1"), AIMessage(content="OK from v2")])
        worked = await claim_and_execute_next_evaluation(sessions, worker_id="test-worker", model_factory=lambda: fake_model)
        assert worked is not None

        # 查询评测结果 -> completed，并执行人工评审（If-Match）
        got = await client.get(f"/api/v2/agents/{agent_id}/evaluations/{eval_id}", headers=user_headers)
        assert got.status_code == 200
        data = got.json()
        assert data["state"] == "completed"
        assert len(data["report"]["samples"]) == 1

        reviewed = await client.post(
            f"/api/v2/agents/{agent_id}/evaluations/{eval_id}/samples/0/review",
            headers={**user_headers, "If-Match": got.headers["etag"]},
            json={"revision": 2, "passed": True},
        )
        assert reviewed.status_code == 200, reviewed.text
        v2_answer = next(a for a in reviewed.json()["report"]["samples"][0]["answers"] if a["version"] == 2)
        assert v2_answer["manual_pass"] is True


@pytest.mark.anyio
async def test_browser_cookie_auth_bearer_sse_and_openapi_v2(tmp_path: Path):
    async with _v2_env(tmp_path) as (sessions, client, _admin_headers, user_headers):
        # 1. 浏览器 Cookie 登录必须携带同源 Origin（无需旧 X-YP-Browser 头）
        no_origin = await client.post(
            "/api/v2/auth/sessions",
            json={"identifier": "v2-user", "password": "StrongPass123!"},
        )
        assert no_origin.status_code == 403

        login = await client.post(
            "/api/v2/auth/sessions",
            headers={"Origin": "http://testserver"},
            json={"identifier": "v2-user", "password": "StrongPass123!"},
        )
        assert login.status_code == 201, login.text
        assert "yp_browser_refresh=" in login.headers.get("set-cookie", "")
        assert "Path=/api/v2/auth/sessions" in login.headers.get("set-cookie", "")

        refreshed = await client.post(
            "/api/v2/auth/sessions/current/refresh",
            headers={"Origin": "http://testserver"},
        )
        assert refreshed.status_code == 200, refreshed.text
        assert refreshed.json()["access_token"]

        logged_out = await client.post(
            "/api/v2/auth/sessions/current/logout",
            headers={"Origin": "http://testserver"},
        )
        assert logged_out.status_code == 204

        # 2. Bearer 鉴权 SSE 订阅（无 Bearer 返回 401；有效 Bearer 在终态 Run 上正常返回 text/event-stream）
        created = await client.post("/api/v2/sessions", headers=user_headers, json={"title": "SSE 测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]
        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**user_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "hello sse"},
        )
        assert run_resp.status_code == 201
        run_id = run_resp.json()["id"]

        unauth_sse = await client.get(f"/api/v2/runs/{run_id}/stream")
        assert unauth_sse.status_code == 401

        # 将运行置为终态以测试完整 SSE 重放并正常关闭
        from app.core.enums.run import RunState
        from app.models.run import AgentRun

        async with sessions.begin() as db:
            run_row = await db.get(AgentRun, run_id)
            assert run_row is not None
            run_row.state = RunState.COMPLETED
        sse = await client.get(f"/api/v2/runs/{run_id}/stream?after=0", headers=user_headers)
        assert sse.status_code == 200
        assert sse.headers["content-type"].startswith("text/event-stream")

        # 3. OpenAPI v2 仅含 GET/POST
        spec_resp = await client.get("/api/v2/openapi.json")
        assert spec_resp.status_code == 200
        spec = spec_resp.json()
        assert spec["info"]["version"] == "2.0.0"
        methods = {m.upper() for ops in spec["paths"].values() for m in ops}
        assert methods == {"GET", "POST"}
