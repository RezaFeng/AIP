# -*- coding: utf-8 -*-
"""协作空间多智能体协同重构回归测试：群助手去委派、工具 RBAC/AMBIENT 防护、引用回复边界、附件复水与水位线安全。"""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai.exceptions import ModelRetry
import pytest
from sqlalchemy import select, update

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.run import RunState, RunTriggerSource
from app.core.enums.space import SpaceSenderType
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.provider import ModelCatalog
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.space import CollabMessage, CollabSpace
from app.services.automations.tool_source import AutomationToolSource
from app.services.harness.engine import execute_text_run
from app.services.sessions.service import create_space_topic_session
from app.services.spaces.automations import _validate_space_automation_agent
from app.services.spaces.hooks import _space_run_context_provider
from app.services.spaces.router import AmbientTargetDecision, flush_pending_space_routing_tasks
from app.services.spaces.service import SPACE_ASSISTANT_BUILTIN_CAPABILITIES
from app.services.spaces.timeline import dispatch_ambient_space_targets
from app.services.sessions.workspace_tasks import (
    WorkspaceTaskToolSource,
    _make_dispatch_workspace_task_tool,
)
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolContext, ToolSourceContext
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.anyio
async def test_space_assistant_enables_subagent_delegation_and_workspace_tasks(tmp_path: Path):
    """验证内置群助手默认启用 subagent_delegation 能力，运行时同时挂载 delegate_to_agent 与 dispatch_workspace_task。"""
    assert BuiltinCapability.SUBAGENT_DELEGATION.value in SPACE_ASSISTANT_BUILTIN_CAPABILITIES

    async with v2_test_env(
        tmp_path,
        db_name="spaces-with-delegation.db",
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
                json={"name": "研发助手", "system_prompt": "你是研发助手", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "群助手双模编排测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请盘点当前任务", "mention_space_assistant": True},
        )
        assert msg.status_code == 201, msg.text
        run_id = msg.json()["runs"][0]["run_id"]

        from app.services.runs.lifecycle import claim_run

        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())
        async with env.sessions() as db:
            run = await claim_run(db, run_id)
            assert run is not None
            assert BuiltinCapability.SUBAGENT_DELEGATION.value in (run.agent_builtin_capabilities or [])
            toolset = await resolver(db, run)
            tool_names = {t.name for t in toolset.tools}
            assert "delegate_to_agent" in tool_names
            assert "dispatch_workspace_task" in tool_names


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
            from datetime import timedelta
            from app.models.base import shanghai_now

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


@pytest.mark.anyio
async def test_quote_reply_mention_only_smart_assist_automation_and_disabled_specialist(tmp_path: Path):
    """验证 mention_only 引用静默、smart_assist 引用 AGENT 续接、不自动续接 AUTOMATION 及停用专职 suppress_ambient。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-quote-reply-boundary.db",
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
                json={"name": "法务专家", "system_prompt": "你是法务专家", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "引用回复边界测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 1) 先让群助手与法务专家各产出一条真实 AGENT 回复
        m_assist = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "群助手先总结一下", "mention_space_assistant": True},
        )
        assert m_assist.status_code == 201
        r_assist = m_assist.json()["runs"][0]
        done_assist = await execute_text_run(env.sessions, r_assist["run_id"], ScriptedChatModel(responses=[ai_text("群助手回复内容")]))
        assert done_assist.state == RunState.COMPLETED

        m_spec = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "法务专家看下条款", "mention_agent_ids": [spec_id]},
        )
        assert m_spec.status_code == 201
        r_spec = m_spec.json()["runs"][0]
        done_spec = await execute_text_run(env.sessions, r_spec["run_id"], ScriptedChatModel(responses=[ai_text("法务专家审核意见")]))
        assert done_spec.state == RunState.COMPLETED

        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        assist_reply = next(m for m in msgs if m["sender_type"] == "agent" and m["sender_agent_id"] is None)
        spec_reply = next(m for m in msgs if m["sender_type"] == "agent" and m["sender_agent_id"] == spec_id)

        # 2) mention_only 模式下，未 @ 直接引用 AI 消息 -> 严格静默（0 runs）
        q_silent = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "再展开说说", "reply_to_seq": assist_reply["seq"]},
        )
        assert q_silent.status_code == 201
        assert q_silent.json()["runs"] == []

        # 3) 切换为 smart_assist 模式：未 @ 引用 AGENT 消息 -> 确定性续接原话题会话
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="smart_assist"))
            await db.commit()

        q_continue = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "补充第二点风险", "reply_to_seq": assist_reply["seq"]},
        )
        assert q_continue.status_code == 201
        assert len(q_continue.json()["runs"]) == 1
        assert q_continue.json()["runs"][0]["session_id"] == r_assist["session_id"]
        assert q_continue.json()["runs"][0]["agent_id"] is None

        # 4) 写入一条 AUTOMATION 卡片消息：smart_assist 下引用 AUTOMATION 卡片不会确定性自动续接（runs == []）
        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            assert space is not None
            auto_seq = int(space.last_seq) + 1
            space.last_seq = auto_seq
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=space_id,
                    seq=auto_seq,
                    sender_type=SpaceSenderType.AUTOMATION.value,
                    sender_agent_id=None,
                    content="[自动任务完成] 每日巡检已完成",
                    mentions=[],
                    artifact_ids=[],
                    payload={"kind": "automation_dispatch", "automation_name": "每日巡检"},
                    is_deleted=0,
                    status=1,
                )
            )
            await db.commit()

        q_auto = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "这个巡检结果不错", "reply_to_seq": auto_seq},
        )
        assert q_auto.status_code == 201
        assert q_auto.json()["runs"] == []

        # 5) 停用法务专家后，在 smart_assist 下引用法务专家消息 -> 0 runs 且 suppress_ambient=True，拦截后台误路由
        from app.models.space import CollabSpaceAgent

        async with env.sessions() as db:
            await db.execute(
                update(CollabSpaceAgent)
                .where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == spec_id)
                .values(enabled=False)
            )
            await db.commit()

        q_disabled = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "法务专家能再确认下违约金吗", "reply_to_seq": spec_reply["seq"]},
        )
        assert q_disabled.status_code == 201
        assert q_disabled.json()["runs"] == []
        q_disabled_msg_id = q_disabled.json()["message"]["id"]

        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            msg_row = await db.get(CollabMessage, q_disabled_msg_id)
            assert space is not None and msg_row is not None
            assert (msg_row.payload or {}).get("suppress_ambient") is True
            # 即使手动调用 dispatch_ambient_space_targets，也会因 suppress_ambient=True 拦截
            blocked = await dispatch_ambient_space_targets(
                db,
                space,
                msg_row,
                [AmbientTargetDecision(kind="space_assistant", session_action="new", topic_title="不应创建")],
            )
            assert blocked == []


@pytest.mark.anyio
async def test_dispatch_ambient_preserves_artifacts_speaker_context_and_toctou_abort(tmp_path: Path):
    """验证 dispatch_ambient_space_targets 复水附件、写入 ambient 触发源与低打扰上下文，且在更新人类发言时 TOCTOU 中止。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-ambient-attachments-toctou.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "智能感知附件与TOCTOU测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "smart_assist",
                    "member_user_ids": [2],
                    "agents": [],
                },
            )
        ).json()["id"]

        # 上传一份文本文件获取 artifact_id
        up = await client.post(
            f"/api/v2/spaces/{space_id}/files/upload",
            headers=alice_h,
            files=[("files", ("notes.md", b"# Meeting Notes\nAction items here", "text/markdown"))],
        )
        assert up.status_code == 201, up.text
        artifact_id = up.json()[0]["artifact_id"]

        # 发送携带附件且不 @ 的消息（使用纯标点/短消息无所谓，这里直接测试 dispatch_ambient_space_targets）
        # 为避免后台调度抢先派发，先在 mention_only 下发送，再切换回 smart_assist 测试 dispatch_ambient_space_targets
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="mention_only"))
            await db.commit()
        m_art = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "大家看看这份会议纪要里有哪些待办",
                "artifact_ids": [artifact_id],
                "context_artifact_ids": [artifact_id],
            },
        )
        assert m_art.status_code == 201, m_art.text
        msg_art_id = m_art.json()["message"]["id"]
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="smart_assist"))
            await db.commit()

        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            trigger_msg = await db.get(CollabMessage, msg_art_id)
            assert space is not None and trigger_msg is not None
            spawned = await dispatch_ambient_space_targets(
                db,
                space,
                trigger_msg,
                [AmbientTargetDecision(kind="space_assistant", session_action="new", topic_title="会议纪要待办")],
            )
            assert len(spawned) == 1
            amb_run = spawned[0]
            assert amb_run.trigger_source == RunTriggerSource.AMBIENT.value

            # 验证 AgentMessageAttachment 已落库
            att = await db.scalar(
                select(AgentMessageAttachment)
                .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                .where(AgentRunMessage.run_id == amb_run.id)
            )
            assert att is not None
            assert att.artifact_id == artifact_id

            # 验证 _space_run_context_provider 注入低打扰 AMBIENT 发言人提示（区分群助手与专职智能体）
            contribs = await _space_run_context_provider(db, amb_run, catalog_model=None, resume=False)
            assert contribs
            speaker_doc = next(d for d in contribs[0].documents if d.source == "collab_trigger_speaker")
            assert "未显式 @" in speaker_doc.content
            assert "低打扰" in speaker_doc.content
            assert "write_plan" in speaker_doc.content

            # 验证专职智能体在 AMBIENT 模式下不被压制规划能力，明确要求多步任务调用 write_plan
            spec_amb_run = AgentRun(
                id=amb_run.id,
                owner_id=amb_run.owner_id,
                agent_id=999,
                thread_id=amb_run.thread_id,
                space_id=amb_run.space_id,
                triggered_by_user_id=amb_run.triggered_by_user_id,
                trigger_message_seq=amb_run.trigger_message_seq,
                trigger_source=RunTriggerSource.AMBIENT.value,
            )
            spec_contribs = await _space_run_context_provider(db, spec_amb_run, catalog_model=None, resume=False)
            assert spec_contribs
            spec_doc = next(d for d in spec_contribs[0].documents if d.source == "collab_trigger_speaker")
            assert "未显式 @" in spec_doc.content
            assert "低打扰" in spec_doc.content
            assert "write_plan" in spec_doc.content

            # 验证 SpaceRunSummaryOut 透出 task_list 快照
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == amb_run.id)
                .values(
                    task_list={
                        "revision": 2,
                        "items": [
                            {"id": "step-1", "title": "整理会议纪要", "status": "completed"},
                            {"id": "step-2", "title": "提炼待办清单", "status": "in_progress"},
                        ],
                    }
                )
            )
            await db.commit()

        runs_resp = await client.get(f"/api/v2/spaces/{space_id}/runs", headers=alice_h)
        assert runs_resp.status_code == 200, runs_resp.text
        matched_run = next(item for item in runs_resp.json() if item["run_id"] == amb_run.id)
        assert matched_run["task_list"] is not None
        assert matched_run["task_list"]["revision"] == 2
        assert [i["status"] for i in matched_run["task_list"]["items"]] == ["completed", "in_progress"]

        # Post-LLM TOCTOU 检查：若在派发前已有更新的人类发言，dispatch_ambient_space_targets 必须中止返回 []
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="mention_only"))
            await db.commit()
        m_old = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "旧问题：先帮我看下方案A"},
        )
        m_new = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "等下，改成方案B再看"},
        )
        assert m_old.status_code == 201 and m_new.status_code == 201
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="smart_assist"))
            await db.commit()

        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            old_msg = await db.get(CollabMessage, m_old.json()["message"]["id"])
            assert space is not None and old_msg is not None
            aborted = await dispatch_ambient_space_targets(
                db,
                space,
                old_msg,
                [AmbientTargetDecision(kind="space_assistant", session_action="new", topic_title="旧问题")],
            )
            assert aborted == []


@pytest.mark.anyio
async def test_hooks_watermark_seq_ignores_failed_and_cancelled_runs(tmp_path: Path):
    """验证 hooks._space_run_context_provider 的 watermark_seq 仅锚定 COMPLETED 运行，FAILED/CANCELLED 不跳过群消息。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-watermark-safety.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "水位线安全测试群", "default_model_id": 1, "auto_respond_mode": "mention_only"},
            )
        ).json()["id"]

        # 1) 发起第一轮运行并成功完成（带 checkpoint_id）
        m1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第一轮需求说明", "mention_space_assistant": True},
        )
        assert m1.status_code == 201
        r1 = m1.json()["runs"][0]
        done1 = await execute_text_run(env.sessions, r1["run_id"], ScriptedChatModel(responses=[ai_text("第一轮完成")]))
        assert done1.state == RunState.COMPLETED

        # 2) 期间群内新增一条普通讨论消息
        m_mid = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "关键补充条件：交付日期提前到周五"},
        )
        assert m_mid.status_code == 201

        # 3) 同一会话发起第二轮运行，模拟其带有 checkpoint_id 但最终 FAILED（以及 CANCELLED）
        m2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第二轮触发", "mention_space_assistant": True, "session_id": r1["session_id"]},
        )
        assert m2.status_code == 201
        r2_id = m2.json()["runs"][0]["run_id"]
        async with env.sessions() as db:
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == r2_id)
                .values(state=RunState.FAILED, checkpoint_id="cp-failed-turn", active_thread_id=None)
            )
            await db.commit()

        # 4) 同一会话发起第三轮运行，验证上下文窗口仍包含“关键补充条件：交付日期提前到周五”
        m3 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第三轮重试", "mention_space_assistant": True, "session_id": r1["session_id"]},
        )
        assert m3.status_code == 201
        r3_id = m3.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            r3 = await db.get(AgentRun, r3_id)
            assert r3 is not None
            contribs = await _space_run_context_provider(db, r3, catalog_model=None, resume=False)
            assert contribs
            timeline_doc = next(d for d in contribs[0].documents if d.source == "collab_space_timeline")
            assert "关键补充条件：交付日期提前到周五" in timeline_doc.content
            assert timeline_doc.title == "自你上一轮回复后群内新增的讨论记录"

            # 再验证 CANCELLED 同样不会推进水位线
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == r2_id)
                .values(state=RunState.CANCELLED)
            )
            await db.commit()
            contribs_cancel = await _space_run_context_provider(db, r3, catalog_model=None, resume=False)
            timeline_cancel = next(d for d in contribs_cancel[0].documents if d.source == "collab_space_timeline")
            assert "关键补充条件：交付日期提前到周五" in timeline_cancel.content


@pytest.mark.anyio
async def test_automation_session_isolation_and_disabled_delegator_validation(tmp_path: Path):
    """验证自动任务专属会话禁止人工 POST /messages（409）与 dispatch_space_task（ModelRetry），以及委托人账号停用校验。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-automation-isolation.db",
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
                json={"name": "巡检专员", "system_prompt": "你是巡检专员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "自动任务会话隔离测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 创建一个自动任务专属会话
        async with env.sessions() as db:
            auto_session = await create_space_topic_session(
                db,
                space_id=space_id,
                creator_id=1,
                agent_id=None,
                model_id=1,
                title="[自动任务] 每日巡检",
                automation_id=str(uuid4()),
            )
            await db.commit()

        # 1) POST /messages 显式指定自动任务专属会话 -> 409
        bad_post = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "试图混入自动任务会话",
                "mention_space_assistant": True,
                "session_id": auto_session.id,
            },
        )
        assert bad_post.status_code == 409, bad_post.text

        # 2) dispatch_space_task 显式指定自动任务专属会话 -> ModelRetry
        m_ok = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "正常消息", "mention_space_assistant": True},
        )
        assert m_ok.status_code == 201
        run_id = m_ok.json()["runs"][0]["run_id"]
        tool_ctx = ToolContext(
            run_id=run_id,
            owner_id=1,
            lease_token="test-lease",
            sessions=env.sessions,
            settings=AppSettings(),
        )
        dispatch_tool = _make_dispatch_workspace_task_tool(tool_ctx)
        with pytest.raises(ModelRetry, match="自动任务专属会话"):
            await dispatch_tool.function(
                None,
                prompt="不要派发到自动任务会话",
                agent_id=None,
                session_id=auto_session.id,
                topic_title=None,
            )

        # 3) _validate_space_automation_agent：委托人账号停用 -> 409 SPACE_CREDENTIAL_DELEGATOR_DISABLED
        async with env.sessions() as db:
            await db.execute(update(Admin).where(Admin.id == 1).values(status=0))
            await db.commit()
            with pytest.raises(CustomException) as exc_info:
                await _validate_space_automation_agent(db, space_id, spec_id)
            assert exc_info.value.status_code == 409
            assert exc_info.value.error_code == "SPACE_CREDENTIAL_DELEGATOR_DISABLED"
