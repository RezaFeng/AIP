# -*- coding: utf-8 -*-
"""协作空间内置动态跟随 @Leader Agent 隔离、独立主线程并发与群内委派边界测试。"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.run import AgentRun
from app.services.harness.engine import execute_text_run
from app.services.spaces.hooks import _space_delegation_roster_provider
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, v2_test_env

_LEADER_USERS = (
    TestUserSpec(id=1, username="leader-alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="leader-bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.anyio
async def test_space_dynamic_leader_agent_follows_trigger_user_and_scopes_delegation(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="spaces-dynamic-leader.db",
        users=_LEADER_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("leader-alice")
        bob_h = env.auth("leader-bob")

        # 1) Alice 与 Bob 分别自定义自己的个人 Leader Agent 系统指令
        alice_def = await client.get("/api/v2/platform/default-agent", headers=alice_h)
        bob_def = await client.get("/api/v2/platform/default-agent", headers=bob_h)
        alice_leader_id = alice_def.json()["id"]
        bob_leader_id = bob_def.json()["id"]
        assert alice_leader_id != bob_leader_id

        await client.post(
            "/api/v2/platform/default-agent/update",
            headers={**alice_h, "If-Match": alice_def.headers["etag"]},
            json={"system_prompt": "ALICE_PRIVATE_LEADER_PROMPT"},
        )
        await client.post(
            "/api/v2/platform/default-agent/update",
            headers={**bob_h, "If-Match": bob_def.headers["etag"]},
            json={"system_prompt": "BOB_PRIVATE_LEADER_PROMPT"},
        )

        # 创建 1 个群内专职 Agent 和 1 个 Alice 个人未入群专职 Agent
        space_spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "群内专职审核员", "system_prompt": "你是审核员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        personal_only_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "个人未入群助手", "system_prompt": "仅限个人使用", "default_model_id": 1, "visibility": "private"},
            )
        ).json()["id"]

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "动态主控协作群",
                    "default_model_id": 1,
                    "member_user_ids": [2],
                    "agents": [{"agent_id": space_spec_id, "credential_mode": "shared_delegated"}],
                },
            )
        ).json()["id"]

        # 禁止手动将 Leader Agent 拉入群
        bad_attach = await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={"agent_id": alice_leader_id},
        )
        assert bad_attach.status_code == 409

        # 2) GET /spaces/{id}/agents 对不同成员动态前置各自专属的 Leader Agent（is_space_leader=True）
        alice_agents = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=alice_h)).json()
        bob_agents = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=bob_h)).json()
        assert alice_agents[0]["is_space_leader"] is True
        assert alice_agents[0]["agent_id"] == alice_leader_id
        assert bob_agents[0]["is_space_leader"] is True
        assert bob_agents[0]["agent_id"] == bob_leader_id
        assert alice_agents[0]["primary_thread_id"] != bob_agents[0]["primary_thread_id"]

        # 3) Alice @Leader Agent -> 走 Alice 专属 Leader Agent 与提示词
        a_send = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@Leader Agent 请整理今日议程", "mention_agent_ids": [alice_leader_id]},
        )
        assert a_send.status_code == 201, a_send.text
        a_run_info = a_send.json()["runs"][0]
        assert a_run_info["agent_id"] == alice_leader_id
        assert a_run_info["is_space_leader"] is True

        # 4) Bob 即使传入 Alice 的 leader_id（如引用回复 Alice 的 Leader 消息），也会自动跟随路由到 Bob 自己的 Leader Agent 且不与 Alice 线程冲突
        b_send = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@Leader Agent 补充一下测试风险",
                "mention_agent_ids": [alice_leader_id],
                "reply_to_seq": a_send.json()["message"]["seq"],
            },
        )
        assert b_send.status_code == 201, b_send.text
        b_run_info = b_send.json()["runs"][0]
        assert b_run_info["agent_id"] == bob_leader_id
        assert b_run_info["is_space_leader"] is True
        assert b_run_info["thread_id"] != a_run_info["thread_id"]

        async with env.sessions() as db:
            a_run = await db.get(AgentRun, a_run_info["run_id"])
            b_run = await db.get(AgentRun, b_run_info["run_id"])
            assert a_run is not None and b_run is not None
            assert a_run.agent_system_prompt == "ALICE_PRIVATE_LEADER_PROMPT"
            assert b_run.agent_system_prompt == "BOB_PRIVATE_LEADER_PROMPT"
            # 群内委派名册严格仅含本群专职员工，不含个人未入群 Agent 也不含 Leader Agent
            roster = await _space_delegation_roster_provider(db, a_run)
            assert roster is not None
            roster_ids = {item["id"] for item in roster}
            assert space_spec_id in roster_ids
            assert personal_only_id not in roster_ids
            assert alice_leader_id not in roster_ids
            assert bob_leader_id not in roster_ids

        # 5) 两个 Leader Run 均可正常执行完成，且 GET /runs?agent_id={leader_id} 聚合展示双方公开 Leader 记录
        done_a = await execute_text_run(env.sessions, a_run_info["run_id"], ScriptedChatModel(responses=[ai_text("Alice Leader 完成")]))
        done_b = await execute_text_run(env.sessions, b_run_info["run_id"], ScriptedChatModel(responses=[ai_text("Bob Leader 完成")]))
        assert done_a.state == RunState.COMPLETED
        assert done_b.state == RunState.COMPLETED

        leader_runs = (await client.get(f"/api/v2/spaces/{space_id}/runs?agent_id={bob_leader_id}", headers=bob_h)).json()
        assert {item["run_id"] for item in leader_runs} == {a_run_info["run_id"], b_run_info["run_id"]}
        assert all(item["is_space_leader"] is True for item in leader_runs)

        # 6) Bob 重置 Leader 新话题仅重置 Bob 自己的 Leader 线程，不影响 Alice 的 Leader 线程
        alice_tid_before = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=alice_h)).json()[0]["primary_thread_id"]
        reset_bob = await client.post(f"/api/v2/spaces/{space_id}/agents/{bob_leader_id}/reset-thread", headers=bob_h)
        assert reset_bob.status_code == 200, reset_bob.text
        assert reset_bob.json()["agent_id"] == bob_leader_id
        assert reset_bob.json()["new_thread_id"] != b_run_info["thread_id"]
        alice_tid_after = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=alice_h)).json()[0]["primary_thread_id"]
        assert alice_tid_after == alice_tid_before
