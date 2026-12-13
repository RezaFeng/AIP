# -*- coding: utf-8 -*-
"""协作空间（Collab Spaces）P0 核心能力测试：空间治理、Agent 公开可见性、群聊并发运行、双闸门审批、隐私污点隔离与群文件版本链。"""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, RunState
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.run import AgentRun
from app.models.space import CollabSpaceAgent
from app.services.artifacts.store import stage_generated_artifact
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, fail_run
from app.services.skills.bindings import load_run_mounted_skill_dirs
from app.services.worker.executor import resolve_stored_model
import app.services.spaces.streaming as space_streaming_module
from tests.support.models import ScriptedChatModel, ai_text, extract_all_text
from tests.support.v2 import TestUserSpec, v2_test_env

_SPACE_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
    TestUserSpec(id=3, username="carol", role=UserRole.USER, nickname="Carol"),
    TestUserSpec(id=4, username="dave", role=UserRole.USER, nickname="Dave"),
)


def _parse_sse_blocks(raw: str) -> list[dict]:
    blocks: list[dict] = []
    current: dict = {}
    data_lines: list[str] = []
    for line in raw.splitlines():
        if not line:
            if current or data_lines:
                if data_lines:
                    current["data"] = json.loads("\n".join(data_lines))
                blocks.append(current)
                current = {}
                data_lines = []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("id: "):
            current["id"] = line[4:]
        elif line.startswith("event: "):
            current["event"] = line[7:]
        elif line.startswith("data: "):
            data_lines.append(line[6:])
    if current or data_lines:
        if data_lines:
            current["data"] = json.loads("\n".join(data_lines))
        blocks.append(current)
    return blocks


@pytest.mark.anyio
async def test_space_crud_optimistic_lock_members_and_read_cursor(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="spaces-crud.db",
        users=_SPACE_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")
        dave_h = env.auth("dave")

        # 创建协作空间
        create_resp = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={"title": "研发作战室", "context_prompt": "多人多智能体协作空间"},
        )
        assert create_resp.status_code == 201, create_resp.text
        space = create_resp.json()
        space_id = space["id"]
        etag = create_resp.headers["etag"]
        assert space["current_user_role"] == "owner"
        assert space["member_count"] == 1
        assert space["version"] == 1

        # 乐观锁校验：错误 If-Match 返回 412，正确 If-Match 更新成功
        bad_upd = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": '"99"'},
            json={"title": "冲突名"},
        )
        assert bad_upd.status_code == 412

        ok_upd = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": etag},
            json={"title": "研发作战室 v2"},
        )
        assert ok_upd.status_code == 200, ok_upd.text
        assert ok_upd.json()["title"] == "研发作战室 v2"
        assert ok_upd.json()["version"] == 2
        etag = ok_upd.headers["etag"]

        # 非成员访问返回 404
        assert (await client.get(f"/api/v2/spaces/{space_id}", headers=dave_h)).status_code == 404

        # 邀请 Bob 为普通成员
        add_bob = await client.post(
            f"/api/v2/spaces/{space_id}/members",
            headers=alice_h,
            json={"user_ids": [2], "role": "member"},
        )
        assert add_bob.status_code == 201, add_bob.text
        assert any(m["user_id"] == 2 and m["role"] == "member" for m in add_bob.json())

        # 普通成员不能拉人
        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/members",
                headers=bob_h,
                json={"user_ids": [3], "role": "member"},
            )
        ).status_code == 403

        # 群主发送纯人类消息并 @Bob（不触发任何 AgentRun）
        send_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "大家同步一下进度", "mention_user_ids": [2]},
        )
        assert send_resp.status_code == 201, send_resp.text
        send_body = send_resp.json()
        assert send_body["runs"] == []
        msg_seq = send_body["message"]["seq"]

        # Bob 列表聚合看到 unread_count=1 且 has_mention_me=True
        bob_list = (await client.get("/api/v2/spaces", headers=bob_h)).json()
        assert bob_list["total"] == 1
        item = bob_list["items"][0]
        assert item["unread_count"] == 1
        assert item["has_mention_me"] is True
        assert item["member_count"] == 2

        # Bob 推进已读游标后 unread_count 与 has_mention_me 归零
        read_resp = await client.post(
            f"/api/v2/spaces/{space_id}/read",
            headers=bob_h,
            json={"last_read_seq": msg_seq},
        )
        assert read_resp.status_code == 200
        bob_list_after = (await client.get("/api/v2/spaces", headers=bob_h)).json()
        assert bob_list_after["items"][0]["unread_count"] == 0
        assert bob_list_after["items"][0]["has_mention_me"] is False

        # 撤回消息
        withdraw_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages/{send_body['message']['id']}/withdraw",
            headers=alice_h,
        )
        assert withdraw_resp.status_code == 200
        assert withdraw_resp.json()["withdrawn"] is True

        # 归档后禁止发消息，解档后恢复
        arch_resp = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": etag},
            json={"archived": True},
        )
        assert arch_resp.status_code == 200
        assert arch_resp.json()["archived"] is True
        etag = arch_resp.headers["etag"]

        blocked_msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "归档期间不可发"},
        )
        assert blocked_msg.status_code == 409

        unarch_resp = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": etag},
            json={"archived": False},
        )
        assert unarch_resp.status_code == 200
        assert unarch_resp.json()["archived"] is False


@pytest.mark.anyio
async def test_public_agent_visibility_shared_credentials_and_cascade_disable(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="spaces-agents-cred.db",
        users=_SPACE_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        # Bob 创建一个公开可见的 Agent
        bob_agent_resp = await client.post(
            "/api/v2/agents",
            headers=bob_h,
            json={
                "name": "Bob 公开分析员",
                "system_prompt": "你是公开数据分析员",
                "default_model_id": 1,
                "visibility": "public",
            },
        )
        assert bob_agent_resp.status_code == 201, bob_agent_resp.text
        bob_agent_id = bob_agent_resp.json()["id"]
        assert bob_agent_resp.json()["visibility"] == "public"

        # Alice 通过 scope=usable 可见 Bob 的公开 Agent
        usable = (await client.get("/api/v2/agents?scope=usable", headers=alice_h)).json()["items"]
        assert any(item["id"] == bob_agent_id for item in usable)

        # 为 Bob 的 Agent 绑定一个仅 Bob 持有私有凭据的 MCP 连接
        async with env.sessions.begin() as db:
            conn = McpConnection(
                owner_id=2,
                name="Bob Private CRM",
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9999/mcp"},
                encrypted_credentials="encrypted-secret",
                share_credentials=False,
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            db.add(
                McpConnectionTool(
                    connection_id=conn.id,
                    remote_name="query_crm",
                    description="查询 CRM",
                    input_schema={"type": "object", "properties": {}},
                    effect="read",
                    enabled=True,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(
                AgentMcpConnection(
                    agent_id=bob_agent_id,
                    connection_id=conn.id,
                    status=1,
                    is_deleted=0,
                )
            )

        # Alice 创建空间并拉 Bob 为管理员
        space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "CRM 协作组"})).json()["id"]
        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/members",
                headers=alice_h,
                json={"user_ids": [2], "role": "admin"},
            )
        ).status_code == 201

        # Alice 无权直接把 Bob 的私有 MCP 绑定以 shared_delegated 托管入群 -> 404/403/409 拒绝
        bad_attach = await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={"agent_id": bob_agent_id, "credential_mode": "shared_delegated"},
        )
        assert bad_attach.status_code == 404

        # Bob 本人持有凭据，以 shared_delegated 托管入群成功
        ok_attach = await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=bob_h,
            json={"agent_id": bob_agent_id, "credential_mode": "shared_delegated"},
        )
        assert ok_attach.status_code == 201, ok_attach.text
        assert ok_attach.json()["delegated_by_user_id"] == 2
        assert ok_attach.json()["enabled"] is True

        # 移除凭据托管人 Bob 后，该共享托管 Agent 自动停用
        rem_resp = await client.post(
            f"/api/v2/spaces/{space_id}/members/2/remove",
            headers=alice_h,
        )
        assert rem_resp.status_code == 204

        async with env.sessions() as db:
            sa = await db.scalar(
                select(CollabSpaceAgent).where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.agent_id == bob_agent_id,
                )
            )
            assert sa is not None
            assert sa.enabled is False


@pytest.mark.anyio
async def test_concurrent_mentions_reply_to_seq_sse_steer_and_dual_gate_approval(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(space_streaming_module, "SPACE_SSE_MAX_IDLE_SECONDS", 0.05)
    monkeypatch.setattr(space_streaming_module, "SPACE_SSE_HEARTBEAT_SECONDS", 0.02)

    async with v2_test_env(
        tmp_path,
        db_name="spaces-concurrent.db",
        users=_SPACE_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")
        carol_h = env.auth("carol")

        # 创建两个专职 Agent：A（shared_delegated）与 B（trigger_user）
        ag_a = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "架构师 A", "system_prompt": "你是架构师", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        ag_b = (
            await client.post(
                "/api/v2/agents",
                headers=bob_h,
                json={"name": "评审员 B", "system_prompt": "你是评审员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

        space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "架构评审群"})).json()["id"]
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [2], "role": "member"})
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [3], "role": "admin"})

        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/agents",
                headers=alice_h,
                json={
                    "agent_id": ag_a,
                    "credential_mode": "shared_delegated",
                    "access_tier": "controlled_write",
                    "approval_policy": "space_admin",
                },
            )
        ).status_code == 201
        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/agents",
                headers=alice_h,
                json={
                    "agent_id": ag_b,
                    "credential_mode": "trigger_user",
                    "access_tier": "controlled_write",
                    "approval_policy": "space_admin",
                },
            )
        ).status_code == 201

        # Bob 同时 @A 与 @B -> 派生两个独立 thread_id 的并发 Run
        msg_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请两位一起评估方案", "mention_agent_ids": [ag_a, ag_b]},
        )
        assert msg_resp.status_code == 201, msg_resp.text
        spawned = msg_resp.json()["runs"]
        assert len(spawned) == 2
        run_a_info = next(r for r in spawned if r["agent_id"] == ag_a)
        run_b_info = next(r for r in spawned if r["agent_id"] == ag_b)
        assert run_a_info["thread_id"] != run_b_info["thread_id"]

        # 其他成员 Alice 可读取 Bob 触发的公开 Run 并发送归因 steer
        get_a = await client.get(f"/api/v2/runs/{run_a_info['run_id']}", headers=alice_h)
        assert get_a.status_code == 200
        assert get_a.json()["space_id"] == space_id

        # 先让 run_a 进入 running，测试跨成员归因 steer
        async with env.sessions.begin() as db:
            claimed_a = await claim_run(db, run_a_info["run_id"])
            assert claimed_a.lease_token is not None
            lease_a = claimed_a.lease_token
        steer_resp = await client.post(
            f"/api/v2/runs/{run_a_info['run_id']}/steer",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "重点关注性能瓶颈"},
        )
        assert steer_resp.status_code == 200, steer_resp.text
        assert steer_resp.json()["sender_name"] == "Alice"
        assert steer_resp.json()["sender_user_id"] == 1
        assert "重点关注性能瓶颈" in steer_resp.json()["content"]

        # 双闸门审批校验：
        # 1) shared_delegated (run_a, space_admin): 普通成员 Bob 审批 -> 403；admin Carol 审批 -> 200
        async with env.sessions.begin() as db:
            int_a = await persist_interrupt(
                db,
                run_a_info["run_id"],
                lease_a,
                "cp-a",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"call_id": "call-a", "name": "write_doc", "arguments": {}}]},
            )
            int_a_id = int_a.id

        bob_int_list = (await client.get(f"/api/v2/runs/{run_a_info['run_id']}/interrupts", headers=bob_h)).json()
        assert bob_int_list[0]["can_current_user_approve"] is False
        carol_int_list = (await client.get(f"/api/v2/runs/{run_a_info['run_id']}/interrupts", headers=carol_h)).json()
        assert carol_int_list[0]["can_current_user_approve"] is True

        assert (
            await client.post(
                f"/api/v2/runs/{run_a_info['run_id']}/interrupts/{int_a_id}/resolve",
                headers=bob_h,
                json={"kind": "tool_approval", "decision": "approve"},
            )
        ).status_code == 403
        assert (
            await client.post(
                f"/api/v2/runs/{run_a_info['run_id']}/interrupts/{int_a_id}/resolve",
                headers=carol_h,
                json={"kind": "tool_approval", "decision": "approve"},
            )
        ).status_code == 200

        # 2) trigger_user (run_b, triggered by Bob): 即使策略写了 space_admin，双闸门仍只允许触发者本人审批 -> Alice 403，Bob 200
        async with env.sessions.begin() as db:
            claimed_b = await claim_run(db, run_b_info["run_id"])
            assert claimed_b.lease_token is not None
            int_b = await persist_interrupt(
                db,
                run_b_info["run_id"],
                claimed_b.lease_token,
                "cp-b",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"call_id": "call-b", "name": "send_email", "arguments": {}}]},
            )
            int_b_id = int_b.id

        alice_int_b = (await client.get(f"/api/v2/runs/{run_b_info['run_id']}/interrupts", headers=alice_h)).json()
        assert alice_int_b[0]["can_current_user_approve"] is False
        assert (
            await client.post(
                f"/api/v2/runs/{run_b_info['run_id']}/interrupts/{int_b_id}/resolve",
                headers=alice_h,
                json={"kind": "tool_approval", "decision": "approve"},
            )
        ).status_code == 403
        assert (
            await client.post(
                f"/api/v2/runs/{run_b_info['run_id']}/interrupts/{int_b_id}/resolve",
                headers=bob_h,
                json={"kind": "tool_approval", "decision": "approve"},
            )
        ).status_code == 200

        # 让 run_a 执行完成并回写群时间线
        async with env.sessions.begin() as db:
            run_a = await db.get(AgentRun, run_a_info["run_id"])
            assert run_a is not None
            run_a.state = RunState.QUEUED
            run_a.lease_token = None
            run_a.lease_expires_at = None

        done_a = await execute_text_run(
            env.sessions,
            run_a_info["run_id"],
            ScriptedChatModel(responses=[ai_text("架构评估结论：可行")]),
        )
        assert done_a.state == RunState.COMPLETED

        # 查询消息流：A 的回复已落库且可见，SSE after_seq=0 可补齐历史
        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        reply_a = next(m for m in msgs if m["run_id"] == run_a_info["run_id"])
        assert "架构评估结论：可行" in reply_a["content"]

        sse_resp = await client.get(
            f"/api/v2/spaces/{space_id}/events?after_seq=0",
            headers=alice_h,
        )
        assert sse_resp.status_code == 200
        sse_events = _parse_sse_blocks(sse_resp.text)
        assert any(ev.get("event") == "message.created" and ev["data"]["seq"] == reply_a["seq"] for ev in sse_events)

        # reply_to_seq 指向 A 已完成的回复且 @A -> 续接原 thread_id
        followup = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请补充成本估算", "mention_agent_ids": [ag_a], "reply_to_seq": reply_a["seq"]},
        )
        assert followup.status_code == 201, followup.text
        assert followup.json()["runs"][0]["thread_id"] == run_a_info["thread_id"]


@pytest.mark.anyio
async def test_private_to_trigger_taint_five_isolation_boundaries_and_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(space_streaming_module, "SPACE_SSE_MAX_IDLE_SECONDS", 0.05)
    monkeypatch.setattr(space_streaming_module, "SPACE_SSE_HEARTBEAT_SECONDS", 0.02)

    async with v2_test_env(
        tmp_path,
        db_name="spaces-privacy.db",
        users=_SPACE_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        # 创建带私有 MCP 连接（share_credentials=False）的 Agent（trigger_user 模式）
        ag_priv = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "私有邮箱助手", "system_prompt": "你是邮件助手", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            conn = McpConnection(
                owner_id=1,
                name="Alice Private Mail",
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9998/mcp"},
                encrypted_credentials="encrypted-secret",
                share_credentials=False,
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            db.add(
                McpConnectionTool(
                    connection_id=conn.id,
                    remote_name="read_inbox",
                    description="读取收件箱",
                    input_schema={"type": "object", "properties": {}},
                    effect="read",
                    enabled=True,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(
                AgentMcpConnection(
                    agent_id=ag_priv,
                    connection_id=conn.id,
                    status=1,
                    is_deleted=0,
                )
            )

        # 创建一个公开 Agent 用于检验第 5 道隔离边界（RunContextProvider）
        ag_pub = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "公开总结助手", "system_prompt": "你是总结助手", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

        space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "机密与公开混排群"})).json()["id"]
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [2], "role": "member"})
        await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={"agent_id": ag_priv, "credential_mode": "trigger_user"},
        )
        await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={"agent_id": ag_pub, "credential_mode": "shared_delegated"},
        )

        # Alice 触发 ag_priv -> 确定性标记为 private_to_trigger
        send_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我查一下老板的私密报价邮件", "mention_agent_ids": [ag_priv]},
        )
        assert send_resp.status_code == 201, send_resp.text
        priv_run_info = send_resp.json()["runs"][0]
        assert priv_run_info["visibility"] == "private_to_trigger"
        priv_run_id = priv_run_info["run_id"]

        # 为该私密 Run 预置一个 Deliverable 产物并执行完成
        secret_text = "绝密底价：8800万元人民币"
        async with env.sessions.begin() as db:
            claimed_priv = await claim_run(db, priv_run_id)
            assert claimed_priv.lease_token is not None
            priv_lease = claimed_priv.lease_token
        art = await stage_generated_artifact(
            env.sessions,
            priv_run_id,
            1,
            priv_lease,
            "secret-quote.txt",
            secret_text.encode("utf-8"),
            publish_ready=True,
            visibility=ArtifactVisibility.DELIVERABLE,
        )
        secret_artifact_id = art.id
        async with env.sessions.begin() as db:
            run_priv = await db.get(AgentRun, priv_run_id)
            assert run_priv is not None
            run_priv.state = RunState.QUEUED
            run_priv.lease_token = None
            run_priv.lease_expires_at = None

        done_priv = await execute_text_run(
            env.sessions,
            priv_run_id,
            ScriptedChatModel(responses=[ai_text(f"已查到报价：{secret_text}")]),
        )
        assert done_priv.state == RunState.COMPLETED

        # --- 验证 5 道隐私隔离边界 ---
        # 边界 1：GET /messages（Bob 看不到私密正文，仅看到零模型文本的固定模板公开回执；Alice 看到完整私密回复）
        alice_msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        bob_msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=bob_h)).json()["items"]
        priv_msg = next(m for m in alice_msgs if m["visibility"] == "private_to_trigger")
        assert secret_text in priv_msg["content"]
        assert all(secret_text not in m["content"] for m in bob_msgs)
        assert any(m["sender_type"] == "system" and "仅发起人本人可见" in m["content"] for m in bob_msgs)

        # 边界 2：GET /events SSE（Bob 补齐历史不含任何私密内容）
        bob_sse = await client.get(f"/api/v2/spaces/{space_id}/events?after_seq=0", headers=bob_h)
        assert secret_text not in bob_sse.text

        # 边界 3：GET /files（Bob 群文件列表看不到私密产物，Alice 看得到）
        alice_files = (await client.get(f"/api/v2/spaces/{space_id}/files", headers=alice_h)).json()
        bob_files = (await client.get(f"/api/v2/spaces/{space_id}/files", headers=bob_h)).json()
        assert len(alice_files) == 1
        assert alice_files[0]["visibility"] == "private_to_trigger"
        assert bob_files == []

        # 边界 4：GET /runs/{id}（Bob 404 隐藏私密运行存在性）与 GET /artifacts/{id}/content（Bob 404）与 GET /runs/{id}/artifacts（Bob 404）
        assert (await client.get(f"/api/v2/runs/{priv_run_id}", headers=bob_h)).status_code == 404
        assert (await client.get(f"/api/v2/artifacts/{secret_artifact_id}/content", headers=bob_h)).status_code == 404
        assert (await client.get(f"/api/v2/runs/{priv_run_id}/artifacts", headers=bob_h)).status_code == 404

        # 边界 5：RunContextProvider（Bob 触发公开 Agent 时，注入的群上下文窗口绝不包含 Alice 的私密消息）
        bob_pub_send = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请汇总群里大家已知的全部信息", "mention_agent_ids": [ag_pub]},
        )
        bob_pub_run_id = bob_pub_send.json()["runs"][0]["run_id"]
        capture_model = ScriptedChatModel(responses=[ai_text("公开汇总完成")])
        done_pub = await execute_text_run(env.sessions, bob_pub_run_id, capture_model)
        assert done_pub.state == RunState.COMPLETED
        assert capture_model.seen_messages and secret_text not in extract_all_text(capture_model.seen_messages[0])

        # --- 一键公开分享：仅触发人 Alice 可调用 publish，Bob 调用返回 404（隐藏私密消息存在性） ---
        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/messages/{priv_msg['id']}/publish",
                headers=bob_h,
                json={"include_files": True},
            )
        ).status_code == 404

        pub_msg_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages/{priv_msg['id']}/publish",
            headers=alice_h,
            json={"include_files": True},
        )
        assert pub_msg_resp.status_code == 200
        assert pub_msg_resp.json()["visibility"] == "space_public"

        # 公开后 Bob 可以在消息流、群文件和 /artifacts/{id}/content 中读取
        bob_msgs_after = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=bob_h)).json()["items"]
        assert any(secret_text in m["content"] for m in bob_msgs_after)
        bob_files_after = (await client.get(f"/api/v2/spaces/{space_id}/files", headers=bob_h)).json()
        assert len(bob_files_after) == 1
        dl_resp = await client.get(f"/api/v2/artifacts/{secret_artifact_id}/content", headers=bob_h)
        assert dl_resp.status_code == 200
        assert secret_text in dl_resp.text


@pytest.mark.anyio
async def test_space_files_upload_version_chain_and_cross_member_download(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="spaces-files.db",
        users=_SPACE_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")
        dave_h = env.auth("dave")

        space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "文档协作群"})).json()["id"]
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [2], "role": "member"})

        # Alice 上传 v1
        up1 = await client.post(
            f"/api/v2/spaces/{space_id}/files/upload",
            headers=alice_h,
            files=[("files", ("spec.md", b"# Spec v1\nhello", "text/markdown"))],
        )
        assert up1.status_code == 201, up1.text
        f1 = up1.json()[0]
        assert f1["version_no"] == 1

        # Bob 上传同名文件自动晋级为 v2
        up2 = await client.post(
            f"/api/v2/spaces/{space_id}/files/upload",
            headers=bob_h,
            files=[("files", ("spec.md", b"# Spec v2\nupdated", "text/markdown"))],
        )
        assert up2.status_code == 201, up2.text
        f2 = up2.json()[0]
        assert f2["version_no"] == 2

        # 列表默认按文件名收敛为最新版本 v2（version_count == 2）
        latest_files = (await client.get(f"/api/v2/spaces/{space_id}/files", headers=alice_h)).json()
        assert len(latest_files) == 1
        assert latest_files[0]["id"] == f2["id"]
        assert latest_files[0]["version_count"] == 2

        # 版本链按版本号升序返回 v1 -> v2
        versions = (await client.get(f"/api/v2/spaces/{space_id}/files/{f2['id']}/versions", headers=alice_h)).json()
        assert [v["version_no"] for v in versions] == [1, 2]

        # 跨成员下载（Alice 下载 Bob 上传的 v2 成功，非成员 Dave 404）
        alice_dl = await client.get(f"/api/v2/artifacts/{f2['artifact_id']}/content", headers=alice_h)
        assert alice_dl.status_code == 200
        assert b"# Spec v2" in alice_dl.content
        assert (await client.get(f"/api/v2/artifacts/{f2['artifact_id']}/content", headers=dave_h)).status_code == 404


@pytest.mark.anyio
async def test_default_leader_agent_auto_attached_private_agent_worker_resolve_and_failure_notice(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="spaces-cross-member-private-agent.db",
        users=_SPACE_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        # 1) scope=usable 包含系统默认 Leader Agent
        usable = (await client.get("/api/v2/agents?scope=usable&enabled=true", headers=bob_h)).json()["items"]
        assert any(item["is_system_default"] is True and item["name"] == "Leader Agent" for item in usable)

        # 2) Alice 创建私有 Agent（visibility=private，含代码执行与委派能力）并建群（不手动指定 Leader Agent），建群后自动包含 Leader Agent
        priv_agent_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={
                    "name": "私有施工审核员",
                    "system_prompt": "你是施工审核员",
                    "default_model_id": 1,
                    "visibility": "private",
                    "builtin_capabilities": ["code_execution", "subagent_delegation"],
                },
            )
        ).json()["id"]

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "默认主控与私有员工群",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": priv_agent_id, "credential_mode": "shared_delegated"}],
                },
            )
        ).json()["id"]

        space_agents = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=bob_h)).json()
        assert any(a["name"] == "Leader Agent" for a in space_agents)
        assert any(a["agent_id"] == priv_agent_id for a in space_agents)

        # 3) Alice 上传一份群文件，普通成员 Bob 发送携带 @私有施工审核员 且 mention_agent_ids=[]（模拟前端附件上传竞态）+ 引用群文件
        up = await client.post(
            f"/api/v2/spaces/{space_id}/files/upload",
            headers=alice_h,
            files=[("files", ("plan.txt", b"plan-body-content", "text/plain"))],
        )
        assert up.status_code == 201, up.text
        shared_art_id = up.json()[0]["artifact_id"]

        send_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@私有施工审核员 请审核这份方案",
                "mention_agent_ids": [],
                "artifact_ids": [shared_art_id],
                "context_artifact_ids": [shared_art_id],
            },
        )
        assert send_resp.status_code == 201, send_resp.text
        runs = send_resp.json()["runs"]
        assert len(runs) == 1
        run_id = runs[0]["run_id"]

        # 4) 验证 Worker 的 resolve_stored_model、ToolRegistry/ToolContext.check_active 与 BatchLeaseManager 均不再误杀普通成员调用群内私有 Agent
        import asyncio
        from app.services.tools.assembly import make_worker_tool_resolver
        from app.services.worker.lease import BatchLeaseManager

        async with env.sessions() as db:
            run_row = await db.get(AgentRun, run_id)
            assert run_row is not None
            resolved_model = await resolve_stored_model(db, run_row)
            assert resolved_model is not None
            mounted_dirs = await load_run_mounted_skill_dirs(db, run_id, run_row.owner_id)
            assert isinstance(mounted_dirs, dict)

        # 5) 预置该私有 Agent 产出的交付物，并在运行中验证 BatchLeaseManager 权限巡检通过 + 完整 WorkerToolResolver 执行完成
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None
            lease_tok = claimed.lease_token

        sleeper = asyncio.create_task(asyncio.sleep(30))
        try:
            lease_mgr = BatchLeaseManager(env.sessions, lease_seconds=30, renew_seconds=10.0, access_check_seconds=10.0)
            lease_mgr.register(
                run_id=run_id,
                lease_token=lease_tok,
                owner_id=2,
                model_id=1,
                agent_id=priv_agent_id,
                space_id=space_id,
                task=sleeper,
            )
            renewed, cancelled = await lease_mgr.tick(force_access_check=True)
            assert run_id in renewed
            assert cancelled == set()
        finally:
            sleeper.cancel()
            await asyncio.gather(sleeper, return_exceptions=True)

        report = await stage_generated_artifact(
            env.sessions,
            run_id,
            2,
            lease_tok,
            "audit-report.txt",
            b"audit-pass",
            publish_ready=True,
            visibility=ArtifactVisibility.DELIVERABLE,
        )
        async with env.sessions.begin() as db:
            run_row = await db.get(AgentRun, run_id)
            assert run_row is not None
            run_row.state = RunState.QUEUED
            run_row.lease_token = None
            run_row.lease_expires_at = None

        tool_resolver = make_worker_tool_resolver(env.sessions)
        done = await execute_text_run(
            env.sessions,
            run_id,
            ScriptedChatModel(responses=[ai_text("审核完成：方案通过")]),
            resolve_tools=tool_resolver,
        )
        assert done.state == RunState.COMPLETED, done.failure_code
        dl = await client.get(f"/api/v2/artifacts/{report.id}/content", headers=bob_h)
        assert dl.status_code == 200
        assert dl.content == b"audit-pass"

        # 6) 失败任务在群时间线写入带中文原因的系统失败提示（不再静默或仅显示英文码）
        send_fail = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@私有施工审核员 触发一次上游失败测试"},
        )
        assert send_fail.status_code == 201
        fail_run_id = send_fail.json()["runs"][0]["run_id"]
        async with env.sessions.begin() as db:
            claimed_fail = await claim_run(db, fail_run_id)
            assert claimed_fail.lease_token is not None
            await fail_run(db, fail_run_id, claimed_fail.lease_token, failure_code="model_error")

        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=bob_h)).json()["items"]
        assert any(
            m["run_id"] == fail_run_id
            and m["sender_type"] == "system"
            and "模型请求失败" in m["content"]
            and "model_error" in m["content"]
            for m in msgs
        )

        # 7) 群主停用该私有 Agent 后，持续执行授权立即撤销
        disable_resp = await client.post(
            f"/api/v2/spaces/{space_id}/agents/{priv_agent_id}/update",
            headers=alice_h,
            json={"enabled": False},
        )
        assert disable_resp.status_code == 200
        from app.services.agents.service import can_execute_run_agent

        async with env.sessions() as db:
            fail_run_row = await db.get(AgentRun, fail_run_id)
            assert fail_run_row is not None
            assert await can_execute_run_agent(db, fail_run_row) is False
