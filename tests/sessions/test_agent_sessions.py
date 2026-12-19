# -*- coding: utf-8 -*-
"""会话域 v2 测试：会话 CRUD、If-Match、原生提交（201 + SSE + Idempotency-Key）、游标消息、授权撤回与步骤快照分叉。"""

from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from app.core.enums.tool import SessionApprovalMode
from app.core.tenant import tenant_scope
from app.models.session import AgentSession
from app.services.runtime.execution import execute_text_run
from app.services.sessions import protocol as session_protocol
from tests.support.ag_ui import _submission_stream
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_personal_session_list_with_mcp_grant_and_new_session(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        created = await env.client.post("/api/v2/sessions", headers=headers, json={"title": "已授权对话"})
        assert created.status_code == 201
        session_id = created.json()["id"]
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                session = await db.get(AgentSession, session_id)
                assert session is not None
                session.approval_policy = {
                    "mode": SessionApprovalMode.ALLOW_ALL,
                    "tools": [{"connection_id": 3, "connection_tool_id": 42, "connection_version": 7, "remote_name": "search", "name": "搜索"}],
                }

        fresh = await env.client.post("/api/v2/sessions", headers=headers, json={"title": "新对话"})
        assert fresh.status_code == 201
        page = await env.client.get("/api/v2/sessions?archived=false&unassigned=true&page_size=100", headers=headers)
        assert page.status_code == 200, page.text
        policies = {item["id"]: item["approval_policy"] for item in page.json()["items"]}
        assert policies[fresh.json()["id"]]["tools"] == []
        assert policies[session_id]["tools"] == [{"tool_id": 42, "tool_version": 7, "name": "搜索"}]


@pytest.mark.anyio
async def test_session_lifecycle_messages_step_fork_and_grants(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="sessions-v2.db",
        users=(
            TestUserSpec(id=1, username="s-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="s-other", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        h1 = env.auth("s-owner")
        h2 = env.auth("s-other")
        # 创建与分页查询
        created = await client.post("/api/v2/sessions", headers=h1, json={"title": "季度复盘"})
        assert created.status_code == 201, created.text
        sess = created.json()
        sid = sess["id"]
        assert created.headers["etag"] == '"v1"'

        # 跨用户隔离；已删除的 /attachments/validate 端点不再存在
        assert (await client.get(f"/api/v2/sessions/{sid}", headers=h2)).status_code == 404
        assert (await client.post(f"/api/v2/sessions/{sid}/attachments/validate", headers=h1, json={})).status_code == 404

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
            ScriptedChatModel(responses=[ai_text("第一轮回答。")]),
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

        # 审批授权查询/撤回
        grants = await client.get(f"/api/v2/sessions/{sid}/approval-grants", headers=h1)
        assert grants.status_code == 200
        policy_ver = grants.json()["version"]
        revoked = await client.post(
            f"/api/v2/sessions/{sid}/approval-grants/revoke",
            headers={**h1, "If-Match": f'"v{policy_ver}"'},
        )
        assert revoked.status_code == 204

        # 旧 /runs/{id}/fork 已删除；统一通过 GET /runs/{id}/steps + POST /runs/{id}/steps/{step_id}/fork 分叉
        assert (
            await client.post(f"/api/v2/runs/{run1_id}/fork", headers={**h1, "Idempotency-Key": str(uuid4())})
        ).status_code == 404

        steps_resp = await client.get(f"/api/v2/runs/{run1_id}/steps", headers=h1)
        assert steps_resp.status_code == 200, steps_resp.text
        steps = steps_resp.json()["steps"]
        assert steps and steps[-1]["forkable"] is True
        step_id = steps[-1]["id"]

        fork_key = str(uuid4())
        fork1 = await client.post(
            f"/api/v2/runs/{run1_id}/steps/{step_id}/fork",
            headers={**h1, "Idempotency-Key": fork_key},
        )
        assert fork1.status_code == 201, fork1.text
        fork2 = await client.post(
            f"/api/v2/runs/{run1_id}/steps/{step_id}/fork",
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
