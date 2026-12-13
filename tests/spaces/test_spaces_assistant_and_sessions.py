# -*- coding: utf-8 -*-
"""协作空间内置群助手（agent_id=None）、多话题 AgentSession 路由、SpaceTaskToolSource 与排队改单测试。"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.harness.engine import execute_text_run
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.queue import DatabaseRunQueue
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.anyio
async def test_builtin_space_assistant_multi_topic_sessions_and_personal_isolation(tmp_path: Path):
    """验证内置群助手零个人凭据、拒绝个人 Leader Agent 入群、多话题会话并行隔离及个人 /sessions 零泄漏。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-assistant-sessions.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        alice_leader_id = (await client.get("/api/v2/platform/default-agent", headers=alice_h)).json()["id"]
        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "群内专职审核员", "system_prompt": "你是审核员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "内置群助手协作群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 禁止将个人 Leader Agent 拉入群 -> 409
        bad_attach = await client.post(f"/api/v2/spaces/{space_id}/agents", headers=alice_h, json={"agent_id": alice_leader_id})
        assert bad_attach.status_code == 409

        # 两位成员看到完全一致的内置群助手（agent_id=None, is_space_assistant=True）
        alice_agents = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=alice_h)).json()
        bob_agents = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=bob_h)).json()
        assert alice_agents[0]["is_space_assistant"] is True
        assert alice_agents[0]["agent_id"] is None
        assert bob_agents[0]["is_space_assistant"] is True
        assert bob_agents[0]["agent_id"] is None

        # 1) Alice @群助手 发起话题 1
        m1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请梳理今日华东负荷报告", "mention_space_assistant": True},
        )
        assert m1.status_code == 201, m1.text
        r1 = m1.json()["runs"][0]
        assert r1["agent_id"] is None
        assert r1["is_space_assistant"] is True
        assert r1["session_id"] is not None

        # 2) 完成话题 1 后，Bob 显式传 session_id 续接同一话题会话
        done1 = await execute_text_run(env.sessions, r1["run_id"], ScriptedChatModel(responses=[ai_text("华东负荷报告初稿已完成")]))
        assert done1.state == RunState.COMPLETED, done1.failure_code

        m2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "补充一下晚高峰预测", "mention_space_assistant": True, "session_id": r1["session_id"]},
        )
        assert m2.status_code == 201, m2.text
        r2 = m2.json()["runs"][0]
        assert r2["session_id"] == r1["session_id"]
        assert r2["thread_id"] == r1["thread_id"]

        # 3) GET /spaces/{id}/sessions 返回该话题会话；个人 /api/v2/sessions 必须零泄漏
        space_sessions = (await client.get(f"/api/v2/spaces/{space_id}/sessions?agent_id=0", headers=bob_h)).json()
        assert len(space_sessions) == 1
        assert space_sessions[0]["id"] == r1["session_id"]
        assert space_sessions[0]["is_space_assistant"] is True

        alice_personal = (await client.get("/api/v2/sessions", headers=alice_h)).json()
        bob_personal = (await client.get("/api/v2/sessions", headers=bob_h)).json()
        assert alice_personal["total"] == 0
        assert bob_personal["total"] == 0

        # 完成 r2 后，执行 reset-thread（agent_id=0）归档旧话题并开启全新话题会话
        done2 = await execute_text_run(env.sessions, r2["run_id"], ScriptedChatModel(responses=[ai_text("晚高峰预测已补充")]))
        assert done2.state == RunState.COMPLETED, done2.failure_code

        reset = await client.post(f"/api/v2/spaces/{space_id}/agents/0/reset-thread", headers=alice_h)
        assert reset.status_code == 200, reset.text
        assert reset.json()["agent_id"] is None
        assert reset.json()["new_session_id"] != r1["session_id"]
        assert reset.json()["archived_session_count"] >= 1


@pytest.mark.anyio
async def test_space_assistant_task_tool_source_and_update_queued_route(tmp_path: Path):
    """验证群助手 SpaceTaskToolSource 四件套（list/dispatch/update-queued/cancel）与 HTTP 排队改单接口。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-task-tools.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "报表专员", "system_prompt": "你是报表专员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "群助手调度工具测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 先给报表专员建 1 个运行中任务 + 1 个排队中任务，验证 HTTP POST /runs/{rid}/update-queued
        s1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "先算第一版报表", "mention_agent_ids": [spec_id]},
        )
        r1 = s1.json()["runs"][0]
        queue = DatabaseRunQueue(env.sessions)
        claimed = await queue.claim_batch(4, include_approved=True)
        assert [c.run.id for c in claimed] == [r1["run_id"]]

        s2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "排队中的旧指令", "mention_agent_ids": [spec_id], "session_id": r1["session_id"]},
        )
        r2 = s2.json()["runs"][0]
        assert r2["state"] == "queued"

        upd = await client.post(
            f"/api/v2/spaces/{space_id}/runs/{r2['run_id']}/update-queued",
            headers={**alice_h, "If-Match": f'"{r2["version"]}"'},
            json={"input_text": "修改后的排队指令：请补充华东分省数据"},
        )
        assert upd.status_code == 200, upd.text
        assert upd.json()["version"] == r2["version"] + 1

        # 由内置群助手通过 SpaceTaskToolSource 执行 list -> update_queued -> dispatch -> cancel
        m_assist = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我查看任务、调整排队任务、再派发一个新任务给报表专员", "mention_space_assistant": True},
        )
        assert m_assist.status_code == 201, m_assist.text
        assist_run_id = m_assist.json()["runs"][0]["run_id"]

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"name": "list_space_tasks", "args": {"active_only": True}, "id": "c1"}]),
                ai_tool_calls(
                    [
                        {
                            "name": "update_queued_space_task",
                            "args": {"run_id": r2["run_id"], "input_text": "群助手改单：优先输出华东和华中两区"},
                            "id": "c2",
                        }
                    ]
                ),
                ai_tool_calls(
                    [
                        {
                            "name": "dispatch_space_task",
                            "args": {"agent_id": spec_id, "prompt": "独立新话题：整理本周故障台账", "topic_title": "本周故障台账"},
                            "id": "c3",
                        }
                    ]
                ),
                ai_tool_calls([{"name": "cancel_space_task", "args": {"run_id": r2["run_id"]}, "id": "c4"}]),
                ai_text("已完成任务巡检、改单、新话题派发并取消冗余排队任务。"),
            ]
        )
        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())
        done = await execute_text_run(env.sessions, assist_run_id, model, resolve_tools=resolver)
        assert done.state == RunState.COMPLETED, done.failure_code

        async with env.sessions() as db:
            r2_after = await db.get(AgentRun, r2["run_id"])
            assert r2_after is not None
            assert r2_after.state == RunState.CANCELLED
            assert r2_after.version >= r2["version"] + 2

        # 确认新话题派发的任务已落库（报表专员有 3 条运行：r1, r2, 新话题 r3）
        spec_runs = (await client.get(f"/api/v2/spaces/{space_id}/runs?agent_id={spec_id}", headers=alice_h)).json()
        assert len(spec_runs) == 3
        assert len({r["session_id"] for r in spec_runs}) == 2
