# -*- coding: utf-8 -*-
"""协作空间内置群助手（agent_id=None）、多话题 AgentSession 路由、SpaceTaskToolSource 与排队改单测试。"""

from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from app.core.enums.common import UserRole
from app.core.enums.run import RunState, RunTriggerSource
from app.core.settings import AppSettings
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabSpace
from app.services.automations.tool_source import AutomationToolSource
from app.services.harness.engine import execute_text_run
from app.services.sessions.workspace_tasks import WorkspaceTaskToolSource
from app.services.spaces.router import flush_pending_space_routing_tasks
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolSourceContext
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
            f"/api/v2/runs/{r2['run_id']}/update-queued",
            headers={**alice_h, "If-Match": f'"{r2["version"]}"'},
            json={"input_text": "修改后的排队指令：请补充华东分省数据"},
        )
        assert upd.status_code == 200, upd.text
        assert upd.json()["version"] == r2["version"] + 1

        # 由内置群助手通过 WorkspaceTaskToolSource 执行 list -> update_queued -> dispatch -> cancel
        m_assist = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我查看任务、调整排队任务、再派发一个新任务给报表专员", "mention_space_assistant": True},
        )
        assert m_assist.status_code == 201, m_assist.text
        assist_run_id = m_assist.json()["runs"][0]["run_id"]

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"name": "list_workspace_tasks", "args": {"active_only": True}, "id": "c1"}]),
                ai_tool_calls(
                    [
                        {
                            "name": "update_queued_workspace_task",
                            "args": {"run_id": r2["run_id"], "input_text": "群助手改单：优先输出华东和华中两区"},
                            "id": "c2",
                        }
                    ]
                ),
                ai_tool_calls(
                    [
                        {
                            "name": "dispatch_workspace_task",
                            "args": {"agent_id": spec_id, "prompt": "独立新话题：整理本周故障台账", "topic_title": "本周故障台账"},
                            "id": "c3",
                        }
                    ]
                ),
                ai_tool_calls([{"name": "cancel_workspace_task", "args": {"run_id": r2["run_id"]}, "id": "c4"}]),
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


async def _seed_skill_and_mcp(
    env,
    *,
    owner_id: int,
    skill_name: str,
    skill_visibility: str,
    mcp_name: str | None = None,
    mcp_visibility: str = "private",
    share_credentials: bool = False,
) -> tuple[int, int | None]:
    """在测试库中快速植入已发布 Skill 与可选 Streamable HTTP MCP（含 read + write 两个工具）。"""
    from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
    from app.models.governance import ResourceGrant
    from app.models.mcp import McpConnection, McpConnectionTool
    from app.models.skill import Skill, SkillVersion

    async with env.sessions() as db:
        skill = Skill(
            owner_id=owner_id,
            name=skill_name,
            description=f"{skill_name} 描述",
            enabled=True,
            current_version=1,
            version=1,
            is_deleted=0,
            status=1,
        )
        db.add(skill)
        await db.flush()
        if skill_visibility == "public":
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.SKILL.value,
                    resource_id=skill.id,
                    grantee_type=GranteeType.TENANT.value,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE.value,
                    policy_payload={},
                    granted_by_user_id=owner_id,
                    is_deleted=0,
                    status=1,
                )
            )
        db.add(
            SkillVersion(
                skill_id=skill.id,
                version=1,
                content_hash="a" * 64,
                package_artifact_id=str(uuid4()),
                manifest=[{"path": "SKILL.md", "sha256": "a" * 64, "bytes": 32}],
                allowed_tools=[],
                has_scripts=False,
                frontmatter_meta={},
                file_count=1,
                total_bytes=128,
                is_deleted=0,
                status=1,
            )
        )
        conn_id: int | None = None
        if mcp_name is not None:
            conn = McpConnection(
                owner_id=owner_id,
                name=mcp_name,
                share_credentials=share_credentials,
                config={"transport": "streamable_http", "url": f"https://mcp.example.local/{mcp_name}"},
                enabled=True,
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(conn)
            await db.flush()
            conn_id = conn.id
            if mcp_visibility == "public":
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=conn.id,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        access_level=GrantAccessLevel.USE.value,
                        policy_payload={"selection_mode": "all"},
                        granted_by_user_id=owner_id,
                        is_deleted=0,
                        status=1,
                    )
                )
            db.add_all(
                [
                    McpConnectionTool(
                        connection_id=conn.id,
                        remote_name="search_kb",
                        description="查询知识库",
                        input_schema={"type": "object", "properties": {"q": {"type": "string"}}},
                        input_schema_hash="h_read",
                        effect="read",
                        enabled=True,
                        is_deleted=0,
                        status=1,
                    ),
                    McpConnectionTool(
                        connection_id=conn.id,
                        remote_name="create_ticket",
                        description="创建外部工单",
                        input_schema={"type": "object", "properties": {"title": {"type": "string"}}},
                        input_schema_hash="h_write",
                        effect="write",
                        enabled=True,
                        is_deleted=0,
                        status=1,
                    ),
                ]
            )
        await db.commit()
        return int(skill.id), conn_id


@pytest.mark.anyio
async def test_space_assistant_entity_config_isolation_skills_mcp_ambient_and_graceful_degradation(tmp_path: Path):
    """验证空间专属实体群助手：配置 API/RBAC/个人列表隔离、技能与 `/` 透传、AMBIENT 只读 MCP 锁及授权人退群优雅降级。"""
    from sqlalchemy import select

    from app.models.mcp import RunMcpTool
    from app.models.skill import RunSkill
    from app.models.space import CollabMessage, CollabSpace
    from app.services.spaces.router import AmbientTargetDecision
    from app.services.spaces.timeline import dispatch_ambient_space_targets

    users = (
        TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
        TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
        TestUserSpec(id=3, username="carol", role=UserRole.USER, nickname="Carol"),
    )
    async with v2_test_env(
        tmp_path,
        db_name="spaces-assistant-entity.db",
        users=users,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")
        carol_h = env.auth("carol")

        # 植入：1) 公开 Skill + 私有 Skill（归 Bob） + Carol 自有 Skill；2) Bob 私有 MCP（含 read + write 工具）
        pub_skill_id, _ = await _seed_skill_and_mcp(
            env, owner_id=1, skill_name="public-report-skill", skill_visibility="public"
        )
        bob_priv_skill_id, bob_mcp_id = await _seed_skill_and_mcp(
            env,
            owner_id=2,
            skill_name="bob-private-skill",
            skill_visibility="private",
            mcp_name="bob_private_mcp",
            mcp_visibility="private",
            share_credentials=False,
        )
        carol_skill_id, _ = await _seed_skill_and_mcp(
            env, owner_id=3, skill_name="carol-extra-skill", skill_visibility="private"
        )
        assert bob_mcp_id is not None

        # 创建两个空间：space_a（Alice 群主，Bob 管理员，Carol 普通成员）与 space_b（用于跨空间隔离断言）
        space_a = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "实体群助手测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "smart_assist",
                    "member_user_ids": [2, 3],
                },
            )
        ).json()["id"]
        space_b = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "对照隔离群", "default_model_id": 1, "auto_respond_mode": "mention_only"},
            )
        ).json()["id"]
        promote_bob = await client.post(
            f"/api/v2/spaces/{space_a}/members/2/update",
            headers=alice_h,
            json={"role": "admin"},
        )
        assert promote_bob.status_code == 200, promote_bob.text

        # 1) GET /assistant：普通成员 Carol 可读但 can_edit=False，更新返回 403；空间群助手绝不泄漏至个人 /api/v2/agents
        carol_asst_resp = await client.get(f"/api/v2/spaces/{space_a}/assistant", headers=carol_h)
        assert carol_asst_resp.status_code == 200, carol_asst_resp.text
        asst_cfg = carol_asst_resp.json()
        assert asst_cfg["name"] == "群助手"
        assert asst_cfg["can_edit"] is False
        assert asst_cfg["skill_ids"] == []
        assert asst_cfg["mcp_connections"] == []
        internal_agent_id = asst_cfg["agent_id"]

        for scope in ("mine", "public", "usable"):
            items = (await client.get(f"/api/v2/agents?scope={scope}", headers=alice_h)).json()["items"]
            assert all(item["id"] != internal_agent_id for item in items)
        assert (await client.get(f"/api/v2/agents/{internal_agent_id}", headers=alice_h)).status_code == 404
        assert (
            await client.post(
                f"/api/v2/spaces/{space_b}/agents",
                headers=alice_h,
                json={"agent_id": internal_agent_id},
            )
        ).status_code == 404

        carol_forbid = await client.post(
            f"/api/v2/spaces/{space_a}/assistant/update",
            headers={**carol_h, "If-Match": carol_asst_resp.headers["etag"]},
            json={"description": "越权修改"},
        )
        assert carol_forbid.status_code == 403

        # 2) 管理员 Bob 为群助手挂载：公开 Skill + Bob 私有 Skill + Bob 私有 MCP（controlled_write）
        bob_asst = await client.get(f"/api/v2/spaces/{space_a}/assistant", headers=bob_h)
        assert bob_asst.status_code == 200 and bob_asst.json()["can_edit"] is True
        upd_resp = await client.post(
            f"/api/v2/spaces/{space_a}/assistant/update",
            headers={**bob_h, "If-Match": bob_asst.headers["etag"]},
            json={
                "description": "负责华东项目群检索与工单协助",
                "system_prompt": "你是华东项目群的专属群助手，优先查知识库再回复。",
                "access_tier": "controlled_write",
                "approval_policy": "space_admin",
                "thinking_mode": "disabled",
                "skill_ids": [pub_skill_id, bob_priv_skill_id],
                "mcp_connections": [{"connection_id": bob_mcp_id, "selection_mode": "all"}],
            },
        )
        assert upd_resp.status_code == 200, upd_resp.text
        upd_data = upd_resp.json()
        assert upd_data["delegated_by_user_id"] == 2
        assert upd_data["credential_healthy"] is True
        assert set(upd_data["skill_ids"]) == {pub_skill_id, bob_priv_skill_id}
        assert len(upd_data["mcp_connections"]) == 1

        agents_list = (await client.get(f"/api/v2/spaces/{space_a}/agents", headers=carol_h)).json()
        assert agents_list[0]["is_space_assistant"] is True
        assert agents_list[0]["skill_count"] == 2
        assert agents_list[0]["mcp_connection_count"] == 1
        assert agents_list[0]["credential_healthy"] is True

        # 3) Carol 显式 @群助手 并附带自己的 `/` 临时技能（carol_skill_id）：应完整挂载 3 个 Skill 与 read+write 2 个 MCP 工具
        m_explicit = await client.post(
            f"/api/v2/spaces/{space_a}/messages",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "请查下知识库并建单",
                "mention_space_assistant": True,
                "skill_ids": [carol_skill_id],
            },
        )
        assert m_explicit.status_code == 201, m_explicit.text
        explicit_run_id = m_explicit.json()["runs"][0]["run_id"]
        async with env.sessions() as db:
            run_obj = await db.get(AgentRun, explicit_run_id)
            assert run_obj is not None
            assert run_obj.agent_id is None
            assert run_obj.credential_actor_id == 2
            assert run_obj.agent_thinking_mode == "disabled"
            run_skill_ids = set(
                (await db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == explicit_run_id))).all()
            )
            assert run_skill_ids == {pub_skill_id, bob_priv_skill_id, carol_skill_id}
            mcp_rows = list(
                (await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == explicit_run_id))).all()
            )
            assert {r.remote_name for r in mcp_rows} == {"search_kb", "create_ticket"}

        # 4) 无 `@` 智能感知（AMBIENT）派发群助手：收紧为 read_only 时按 V1 不隐藏工具，写工具标记 write_blocked=True
        m_ambient = await client.post(
            f"/api/v2/spaces/{space_a}/messages",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
            json={"content": "大家知道华东接口文档在哪里查吗？"},
        )
        assert m_ambient.status_code == 201, m_ambient.text
        ambient_seq = m_ambient.json()["message"]["seq"]
        async with env.sessions() as db:
            sp = await db.get(CollabSpace, space_a)
            tmsg = await db.scalar(
                select(CollabMessage).where(CollabMessage.space_id == space_a, CollabMessage.seq == ambient_seq)
            )
            assert sp is not None and tmsg is not None
            sp.ambient_access_tier = "read_only"
            ambient_runs = await dispatch_ambient_space_targets(
                db,
                sp,
                tmsg,
                [AmbientTargetDecision(kind="space_assistant", topic_title="查接口文档")],
            )
            assert len(ambient_runs) == 1
            amb_mcp_rows = list(
                (await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == ambient_runs[0].id))).all()
            )
            amb_by_name = {r.remote_name: r for r in amb_mcp_rows}
            assert set(amb_by_name) == {"search_kb", "create_ticket"}
            assert (amb_by_name["search_kb"].approval_policy or {}).get("write_blocked") is False
            assert (amb_by_name["create_ticket"].approval_policy or {}).get("write_blocked") is True
            assert amb_by_name["create_ticket"].requires_approval is False

        # 5) 授权管理员 Bob 退群后：群助手永不停用，标黄提示 credential_healthy=False，Carol 再次 @群助手 优雅降级保留公开 Skill、跳过 Bob 私有 Skill 与私有 MCP
        rm_bob = await client.post(f"/api/v2/spaces/{space_a}/members/2/remove", headers=alice_h)
        assert rm_bob.status_code == 204, rm_bob.text

        degraded_asst = (await client.get(f"/api/v2/spaces/{space_a}/assistant", headers=alice_h)).json()
        assert degraded_asst["credential_healthy"] is False
        assert degraded_asst["credential_notice"] is not None

        from app.services.spaces.router import flush_pending_space_routing_tasks

        m_degraded = await client.post(
            f"/api/v2/spaces/{space_a}/messages",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
            json={"content": "继续帮我用公开模板整理纪要", "mention_space_assistant": True},
        )
        assert m_degraded.status_code == 201, m_degraded.text
        await flush_pending_space_routing_tasks()
        degraded_seq = m_degraded.json()["message"]["seq"]
        degraded_runs = (await client.get(f"/api/v2/spaces/{space_a}/runs", headers=carol_h)).json()
        degraded_run_id = next(r["run_id"] for r in degraded_runs if r["trigger_message_seq"] == degraded_seq)
        async with env.sessions() as db:
            deg_run = await db.get(AgentRun, degraded_run_id)
            assert deg_run is not None
            assert deg_run.credential_actor_id is None
            deg_skills = set(
                (await db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == degraded_run_id))).all()
            )
            assert deg_skills == {pub_skill_id}
            deg_mcps = list(
                (await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == degraded_run_id))).all()
            )
            assert deg_mcps == []

        # 6) 群主 Alice 重新保存群助手配置（仅保留公开 Skill，清空失效私有绑定）-> 健康态恢复为 True
        alice_asst = await client.get(f"/api/v2/spaces/{space_a}/assistant", headers=alice_h)
        recover = await client.post(
            f"/api/v2/spaces/{space_a}/assistant/update",
            headers={**alice_h, "If-Match": alice_asst.headers["etag"]},
            json={"skill_ids": [pub_skill_id], "mcp_connections": []},
        )
        assert recover.status_code == 200, recover.text
        assert recover.json()["credential_healthy"] is True
        assert recover.json()["credential_notice"] is None
        assert recover.json()["delegated_by_user_id"] == 1


@pytest.mark.anyio
async def test_space_task_tool_rbac_and_ambient_trigger_guards(tmp_path: Path):
    """验证 SpaceTaskToolSource 成员 RBAC 越权拦截，以及 AMBIENT 触发源对任务写工具与自动化写工具的屏蔽。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-tool-rbac-ambient.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "分析专员", "system_prompt": "你是分析专员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "工具权限与AMBIENT测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # Alice 发起两个同会话任务：r1 占位，r2 处于 queued 状态
        m1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "Alice 第一项分析", "mention_agent_ids": [spec_id]},
        )
        assert m1.status_code == 201, m1.text
        r1 = m1.json()["runs"][0]

        m2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "Alice 排队任务原文", "mention_agent_ids": [spec_id], "session_id": r1["session_id"]},
        )
        assert m2.status_code == 201, m2.text
        alice_queued_id = m2.json()["runs"][0]["run_id"]

        # 普通成员 Bob @群助手 尝试修改并取消 Alice 的排队任务 -> 工具层必须拒绝，任务状态与正文不受影响
        bob_msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我改一下并取消刚才的排队任务", "mention_space_assistant": True},
        )
        assert bob_msg.status_code == 201, bob_msg.text
        bob_assistant_run_id = bob_msg.json()["runs"][0]["run_id"]

        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())
        bob_done = await execute_text_run(
            env.sessions,
            bob_assistant_run_id,
            ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
                            {"name": "update_queued_workspace_task", "args": {"run_id": alice_queued_id, "input_text": "被越权篡改"}, "id": "b1"},
                            {"name": "cancel_workspace_task", "args": {"run_id": alice_queued_id}, "id": "b2"},
                        ]
                    ),
                    ai_text("无权操作他人任务"),
                ]
            ),
            resolve_tools=resolver,
        )
        assert bob_done.state == RunState.COMPLETED, bob_done.failure_code

        async with env.sessions() as db:
            alice_run = await db.get(AgentRun, alice_queued_id)
            assert alice_run is not None
            assert alice_run.state == RunState.QUEUED
            alice_input = await db.scalar(
                select(AgentRunMessage.content).where(AgentRunMessage.run_id == alice_queued_id)
            )
            assert alice_input == "Alice 排队任务原文"

        # Alice 本人 @群助手 可以修改并取消自己的排队任务
        alice_ctl = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "修改并取消我自己的排队任务", "mention_space_assistant": True},
        )
        assert alice_ctl.status_code == 201, alice_ctl.text
        await flush_pending_space_routing_tasks()
        alice_ctl_seq = alice_ctl.json()["message"]["seq"]
        alice_runs = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=alice_h)).json()
        alice_ctl_run_id = next(r["run_id"] for r in alice_runs if r["trigger_message_seq"] == alice_ctl_seq)
        alice_done = await execute_text_run(
            env.sessions,
            alice_ctl_run_id,
            ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [{"name": "update_queued_workspace_task", "args": {"run_id": alice_queued_id, "input_text": "Alice 更新后的正文"}, "id": "a1"}]
                    ),
                    ai_tool_calls([{"name": "cancel_workspace_task", "args": {"run_id": alice_queued_id}, "id": "a2"}]),
                    ai_text("已处理"),
                ]
            ),
            resolve_tools=resolver,
        )
        assert alice_done.state == RunState.COMPLETED, alice_done.failure_code
        async with env.sessions() as db:
            alice_run_after = await db.get(AgentRun, alice_queued_id)
            assert alice_run_after is not None
            assert alice_run_after.state == RunState.CANCELLED

        # Bob 自己发起的排队任务，Bob 自己 @群助手 可以修改并取消
        b1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "Bob 自己的排队任务", "mention_agent_ids": [spec_id], "session_id": r1["session_id"]},
        )
        assert b1.status_code == 201, b1.text
        bob_own_queued_id = b1.json()["runs"][0]["run_id"]

        b_ctl = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "修改并取消我自己的任务", "mention_space_assistant": True},
        )
        assert b_ctl.status_code == 201, b_ctl.text
        await flush_pending_space_routing_tasks()
        b_ctl_seq = b_ctl.json()["message"]["seq"]
        bob_runs = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=bob_h)).json()
        b_ctl_run_id = next(r["run_id"] for r in bob_runs if r["trigger_message_seq"] == b_ctl_seq)
        b_ctl_done = await execute_text_run(
            env.sessions,
            b_ctl_run_id,
            ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [{"name": "update_queued_workspace_task", "args": {"run_id": bob_own_queued_id, "input_text": "Bob 新正文"}, "id": "bo1"}]
                    ),
                    ai_tool_calls([{"name": "cancel_workspace_task", "args": {"run_id": bob_own_queued_id}, "id": "bo2"}]),
                    ai_text("已处理 Bob 任务"),
                ]
            ),
            resolve_tools=resolver,
        )
        assert b_ctl_done.state == RunState.COMPLETED, b_ctl_done.failure_code
        async with env.sessions() as db:
            bob_own_after = await db.get(AgentRun, bob_own_queued_id)
            assert bob_own_after is not None
            assert bob_own_after.state == RunState.CANCELLED

        # AMBIENT 触发源校验：默认 inherit 跟随群权限暴露全部工具；收紧为 read_only 时 V1 保留可见且写工具 write_blocked=True
        async with env.sessions() as db:
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == alice_ctl_run_id)
                .values(trigger_source=RunTriggerSource.AMBIENT.value)
            )
            await db.commit()
            ambient_run = await db.get(AgentRun, alice_ctl_run_id)
            model = await db.get(ModelCatalog, ambient_run.model_id)
            assert ambient_run is not None and model is not None

            ctx_src = ToolSourceContext(sessions=env.sessions, model=model, settings=AppSettings())
            space_specs = await WorkspaceTaskToolSource().specs(db, ambient_run, context=ctx_src)
            assert [s.name for s in space_specs] == [
                "list_workspace_tasks",
                "dispatch_workspace_task",
                "update_queued_workspace_task",
                "cancel_workspace_task",
            ]
            assert all(not s.write_blocked for s in space_specs)

            auto_specs = await AutomationToolSource().specs(db, ambient_run, context=ctx_src)
            assert [s.name for s in auto_specs] == [
                "list_automations",
                "create_automation",
                "update_automation",
                "toggle_automation",
                "delete_automation",
            ]
            assert all(s.requires_approval and not s.write_blocked for s in auto_specs if s.name != "list_automations")

            # 将空间智能感知档位收紧为 read_only 后：V1 保留全部工具，写工具标记 write_blocked=True，直接调用返回拒绝 JSON
            sp = await db.get(CollabSpace, space_id)
            assert sp is not None
            sp.ambient_access_tier = "read_only"
            await db.commit()

            ro_space_specs = await WorkspaceTaskToolSource().specs(db, ambient_run, context=ctx_src)
            ro_space_by_name = {s.name: s for s in ro_space_specs}
            assert ro_space_by_name["dispatch_workspace_task"].write_blocked is False
            assert ro_space_by_name["update_queued_workspace_task"].write_blocked is True
            assert ro_space_by_name["cancel_workspace_task"].write_blocked is True

            ro_auto_specs = await AutomationToolSource().specs(db, ambient_run, context=ctx_src)
            assert all(
                s.write_blocked and not s.requires_approval for s in ro_auto_specs if s.name != "list_automations"
            )

            # 通过真实 WorkerToolResolver 装配后调用只读拦截写工具，返回 read_only_permission JSON
            ambient_run.state = RunState.RUNNING
            ambient_run.lease_token = "test-lease"
            ambient_run.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            await db.commit()

            ro_resolver = make_worker_tool_resolver(
                env.sessions,
                sources=(WorkspaceTaskToolSource(),),
                settings=AppSettings(),
            )
            ro_resolved = await ro_resolver(db, ambient_run)
            ro_tools = {t.name: t for t in ro_resolved.tools}
            upd_res = json.loads(
                await ro_tools["update_queued_workspace_task"].function(None, run_id=r1["run_id"], input_text="不应生效")
            )
            assert upd_res["blocked"] is True and upd_res["reason"] == "read_only_permission"

            cancel_res = json.loads(await ro_tools["cancel_workspace_task"].function(None, run_id=r1["run_id"]))
            assert cancel_res["blocked"] is True and cancel_res["reason"] == "read_only_permission"
