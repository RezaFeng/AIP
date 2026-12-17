# -*- coding: utf-8 -*-
"""API v2 全域核心契约测试：RFC 9457、ETag/If-Match、Idempotency-Key、纯 GET/POST、多槽位默认模型、异步评测与原生会话流。"""

import re
from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env

_V2_CONTRACT_USERS = (
    TestUserSpec(id=1, username="v2-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="v2-user", role=UserRole.USER),
)


def _seed_v2_contract_model(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="openai-local",
        external_id="qwen3:8b",
        display_name="Primary Chat",
        creator_id=1,
    )


def _v2_env(tmp_path: Path):
    return v2_test_env(
        tmp_path,
        db_name="v2-contract.db",
        users=_V2_CONTRACT_USERS,
        seed=_seed_v2_contract_model,
        seed_default_agent=True,
    )


@pytest.mark.anyio
async def test_swagger_ui_serves_assets_without_internet(tmp_path: Path):
    async with _v2_env(tmp_path) as env:
        page = await env.client.get("/docs")
        assert page.status_code == 200
        assert "/api/v2/openapi.json" in page.text
        assets = re.findall(r'''(?:src|href)=["']([^"']+)["']''', page.text)
        assert any(path.endswith(".js") for path in assets)
        assert any(path.endswith(".css") for path in assets)
        for path in assets:
            assert path.startswith("/static/"), path
            response = await env.client.get(path)
            assert response.status_code == 200 and response.content, path


@pytest.mark.anyio
async def test_health_probes_and_rfc9457_problem_detail(tmp_path: Path):
    async with _v2_env(tmp_path) as env:
        client = env.client
        admin_headers = env.auth("v2-admin")
        live = await client.get("/health/live")
        assert live.status_code == 200
        assert live.json() == {"status": "ok"}

        ready = await client.get("/health/ready")
        # 无 worker 心跳时返回 503 degraded（数据库连通但 worker_available=False）
        assert ready.status_code == 503
        body = ready.json()
        assert body["database"] is True
        assert body["worker_available"] is False

        # 平台运行限额端点可正常返回（回归：RUNTIME_RECURSION_LIMIT 与 S3 预签名配额字段映射）
        limits = await client.get("/api/v2/platform/runtime-limits", headers=admin_headers)
        assert limits.status_code == 200, limits.text
        limits_body = limits.json()
        assert limits_body["recursion_limit"] > 0
        assert limits_body["max_files"] == 20
        assert limits_body["upload_max_bytes"] == 104857600
        assert limits_body["image_upload_max_bytes"] == 20971520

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
    async with _v2_env(tmp_path) as env:
        client = env.client
        admin_headers = env.auth("v2-admin")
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
    async with _v2_env(tmp_path) as env:
        client = env.client
        user_headers = env.auth("v2-user")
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
async def test_browser_cookie_auth_bearer_sse_and_openapi_v2(tmp_path: Path):
    async with _v2_env(tmp_path) as env:
        sessions = env.sessions
        client = env.client
        user_headers = env.auth("v2-user")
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

        # 3. OpenAPI v2 仅含 GET/POST，满足新前端 nashu-aip 完整路由契约且已清理退役路由
        spec_resp = await client.get("/api/v2/openapi.json")
        assert spec_resp.status_code == 200
        spec = spec_resp.json()
        assert spec["info"]["version"] == "2.0.0"
        methods = {m.upper() for ops in spec["paths"].values() for m in ops}
        assert methods == {"GET", "POST"}

        paths = set(spec["paths"])
        required_live_paths = {
            "/api/v2/auth/tokens",
            "/api/v2/auth/sessions",
            "/api/v2/providers",
            "/api/v2/providers/{provider_id}/test",
            "/api/v2/providers/{provider_id}/discover-models",
            "/api/v2/models",
            "/api/v2/models/batch-import",
            "/api/v2/models/defaults",
            "/api/v2/models/defaults/update",
            "/api/v2/models/{model_id}/probes",
            "/api/v2/agents",
            "/api/v2/agents/{agent_id}/bindings/health",
            "/api/v2/agents/{agent_id}/bindings/upgrade",
            "/api/v2/platform/default-agent",
            "/api/v2/platform/runtime-limits",
            "/api/v2/builtin-capabilities",
            "/api/v2/skills",
            "/api/v2/mcp-connections",
            "/api/v2/sessions",
            "/api/v2/sessions/{session_id}/messages",
            "/api/v2/sessions/{session_id}/runs",
            "/api/v2/sessions/{session_id}/files",
            "/api/v2/sessions/{session_id}/subagents",
            "/api/v2/sessions/{session_id}/approval-grants",
            "/api/v2/runs/{run_id}",
            "/api/v2/runs/{run_id}/cancel",
            "/api/v2/runs/{run_id}/steer",
            "/api/v2/runs/{run_id}/interrupts",
            "/api/v2/runs/{run_id}/children",
            "/api/v2/runs/{run_id}/stream",
            "/api/v2/runs/{run_id}/steps",
            "/api/v2/runs/{run_id}/steps/{step_id}/fork",
            "/api/v2/runs/{run_id}/to-evaluation-sample",
            "/api/v2/artifacts",
            "/api/v2/artifacts/uploads/init",
            "/api/v2/artifacts/uploads/{artifact_id}/complete",
            "/api/v2/artifacts/{artifact_id}/content",
            "/api/v2/projects/{project_id}/files",
            "/api/v2/spaces/{space_id}/files",
            "/api/v2/automations",
        }
        missing_paths = sorted(required_live_paths - paths)
        assert not missing_paths, f"缺少前端必需 OpenAPI 路由: {missing_paths}"

        deleted_paths = {
            "/api/v2/ag-ui/capabilities",
            "/api/v2/runs/{run_id}/fork",
            "/api/v2/sessions/{session_id}/attachments/validate",
            "/api/v2/artifacts/{artifact_id}/preview",
            "/api/v2/projects/{project_id}/files/upload",
            "/api/v2/spaces/{space_id}/files/upload",
            "/api/v2/script-tools",
        }
        assert not (deleted_paths & paths), f"退役路由不应继续暴露: {deleted_paths & paths}"
        assert not any(p.startswith(("/api/v2/ag-ui", "/api/v2/observability", "/api/v2/script-tools")) for p in paths)
