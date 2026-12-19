# -*- coding: utf-8 -*-
"""协作空间核心生命周期、O(1) 摘要、around_seq 分页、成员/凭据治理、幂等与多 @ 哈希防撞测试。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.run import AgentRun
from app.services.runtime.attempts import claim_run
from app.services.worker.admission import BatchLeaseManager
from tests.spaces._helpers import publish_to_tenant
from tests.support.artifacts import presigned_upload_file
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
    TestUserSpec(id=3, username="carol", role=UserRole.USER, nickname="Carol"),
    TestUserSpec(id=4, username="dave", role=UserRole.USER, nickname="Dave"),
)


@pytest.mark.anyio
async def test_space_o1_list_summary_around_seq_and_monotonic_read(tmp_path: Path):
    """验证 O(1) 空间摘要、last_mention_seq、SQL 单调已读、around_seq 定位与零自由文本 @ 扫描。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-o1-summary.db",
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
                json={"name": "审核", "system_prompt": "你是审核助手", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", spec_id)

        create = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "一年规模协同群",
                "default_model_id": 1,
                "auto_respond_mode": "mention_only",
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id}],
            },
        )
        assert create.status_code == 201, create.text
        space_id = create.json()["id"]
        assert create.json()["agent_count"] == 2  # 内置群助手 + 1 个专职 Agent
        assert create.json()["member_count"] == 2

        # 发送 12 条消息，第 5 条 @Bob，第 8 条正文含 "@审核" 但未传 mention_agent_ids（严禁自由文本误触发）
        for idx in range(1, 13):
            payload: dict[str, object] = {"content": f"讨论消息 #{idx}"}
            if idx == 5:
                payload["mention_user_ids"] = [2]
                payload["content"] = "@Bob 请核对第 5 条数据"
            elif idx == 8:
                payload["content"] = "邮件 test@审核.example.com 不应触发 @审核"
            resp = await client.post(
                f"/api/v2/spaces/{space_id}/messages",
                headers={**alice_h, "Idempotency-Key": str(uuid4())},
                json=payload,
            )
            assert resp.status_code == 201, resp.text
            assert resp.json()["runs"] == []

        # O(1) 列表摘要：Bob 未读 12 条、has_mention_me=True、最新摘要为 #12
        bob_list = (await client.get("/api/v2/spaces", headers=bob_h)).json()
        assert bob_list["total"] == 1
        item = bob_list["items"][0]
        assert item["unread_count"] == 12
        assert item["has_mention_me"] is True
        assert "讨论消息 #12" in (item["last_message_preview"] or "")
        assert item["last_message_at"] is not None

        # 单调已读：先推进到 6（清掉 seq=5 的 @我 标记），再尝试回退到 3 必须被 SQL 单调保持在 6
        read1 = await client.post(f"/api/v2/spaces/{space_id}/read", headers=bob_h, json={"last_read_seq": 6})
        assert read1.status_code == 200
        assert read1.json()["last_read_seq"] == 6

        read2 = await client.post(f"/api/v2/spaces/{space_id}/read", headers=bob_h, json={"last_read_seq": 3})
        assert read2.status_code == 200
        assert read2.json()["last_read_seq"] == 6

        bob_after_read = (await client.get(f"/api/v2/spaces/{space_id}", headers=bob_h)).json()
        assert bob_after_read["unread_count"] == 6
        assert bob_after_read["has_mention_me"] is False

        # around_seq=6, limit=5 -> 围绕第 6 条返回连续窗口
        around = await client.get(f"/api/v2/spaces/{space_id}/messages?around_seq=6&limit=5", headers=bob_h)
        assert around.status_code == 200, around.text
        around_seqs = [m["seq"] for m in around.json()["items"]]
        assert 6 in around_seqs
        assert around_seqs == sorted(around_seqs)
        assert len(around_seqs) <= 5


@pytest.mark.anyio
async def test_space_idempotency_conflict_and_multi_mention_long_key_hash(tmp_path: Path):
    """验证消息幂等重放、同键不同载荷 409 冲突，以及 120 字符长幂等键多 @ SHA-256 防截断碰撞。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-idempotency.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        ag1 = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "分析员A", "system_prompt": "A", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", ag1)
        ag2 = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "分析员B", "system_prompt": "B", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", ag2)

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "幂等与并发测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "agents": [{"agent_id": ag1}, {"agent_id": ag2}],
                },
            )
        ).json()["id"]

        # 120 字符超长 Idempotency-Key 同时 @ 两位专职 Agent + 群助手，验证 SHA-256 request_key 零碰撞
        long_key = "k" * 120
        body = {
            "content": "请三位并行分析",
            "mention_agent_ids": [ag1, ag2],
            "mention_space_assistant": True,
        }
        first = await client.post(f"/api/v2/spaces/{space_id}/messages", headers={**alice_h, "Idempotency-Key": long_key}, json=body)
        assert first.status_code == 201, first.text
        assert len(first.json()["runs"]) == 3

        # 同键同载荷重放 -> 返回同一条消息与同一批 Run
        replay = await client.post(f"/api/v2/spaces/{space_id}/messages", headers={**alice_h, "Idempotency-Key": long_key}, json=body)
        assert replay.status_code == 201, replay.text
        assert replay.json()["message"]["id"] == first.json()["message"]["id"]
        assert {r["run_id"] for r in replay.json()["runs"]} == {r["run_id"] for r in first.json()["runs"]}

        # 同键不同载荷 -> 409 冲突
        conflict = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": long_key},
            json={"content": "篡改后的正文"},
        )
        assert conflict.status_code == 409


@pytest.mark.anyio
async def test_space_member_governance_owner_transfer_delegator_cascade_and_lease_cancel(tmp_path: Path):
    """验证成员权限、群主转让、共享凭据 Agent 委托人退群级联停用，以及 BatchLeaseManager 系统取消不崩。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-governance.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")
        carol_h = env.auth("carol")

        # Bob 创建公开 Agent 并绑定个人私有 MCP 连接（仅 Bob 持有凭据）
        bob_ag = (
            await client.post(
                "/api/v2/agents",
                headers=bob_h,
                json={"name": "Bob调度员", "system_prompt": "调度", "default_model_id": 1},
            )
        ).json()["id"]
        async with env.sessions.begin() as db:
            conn = McpConnection(
                owner_id=2,
                name="Bob Private Dispatch",
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9991/mcp"},
                encrypted_credentials=None,
                share_credentials=False,
                approval_mode="controlled_write",
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            db.add(
                McpConnectionTool(
                    connection_id=conn.id,
                    remote_name="ping",
                    description="ping",
                    input_schema={"type": "object", "properties": {}},
                    effect="read",
                    enabled=True,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(AgentMcpConnection(agent_id=bob_ag, connection_id=conn.id, status=1, is_deleted=0))
        await publish_to_tenant(client, alice_h, "agent", bob_ag)

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "治理测试群", "default_model_id": 1, "auto_respond_mode": "mention_only", "member_user_ids": [2, 3]},
            )
        ).json()["id"]
        # 提拔 Bob 为管理员，由 Bob 委托拉入 bob_ag（Alice 无 Bob 私有连接凭据，拉入会被拒）
        assert (await client.post(f"/api/v2/spaces/{space_id}/agents", headers=alice_h, json={"agent_id": bob_ag})).status_code in (403, 404)

        await client.post(f"/api/v2/spaces/{space_id}/members/2/update", headers=alice_h, json={"role": "admin"})
        attached = await client.post(f"/api/v2/spaces/{space_id}/agents", headers=bob_h, json={"agent_id": bob_ag})
        assert attached.status_code == 201, attached.text
        assert attached.json()["delegated_by_user_id"] == 2

        # Carol 发起一个群助手运行并由 Worker 认领，再把 Carol 移出群，验证 BatchLeaseManager 触发撤权取消
        send = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我看一下任务", "mention_space_assistant": True},
        )
        assert send.status_code == 201, send.text
        carol_run_id = send.json()["runs"][0]["run_id"]
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, carol_run_id)
            assert claimed.lease_token is not None
            lease_token = claimed.lease_token
            carol_tenant_id = claimed.tenant_id
            carol_lease_epoch = int(claimed.lease_epoch or 0)

        # 移出 Carol 后服务端同步触发系统取消，BatchLeaseManager 只读轮询应识别并中断本地任务
        lease_mgr = BatchLeaseManager(env.sessions, cancel_poll_seconds=0.05)
        dummy_task = asyncio.create_task(asyncio.sleep(10))
        lease_mgr.register(
            run_id=carol_run_id,
            lease_token=lease_token,
            owner_id=3,
            model_id=1,
            agent_id=None,
            task=dummy_task,
            space_id=space_id,
            tenant_id=carol_tenant_id,
            lease_epoch=carol_lease_epoch,
        )
        try:
            assert (await client.post(f"/api/v2/spaces/{space_id}/members/3/remove", headers=alice_h)).status_code == 204
            alive, cancelled = await lease_mgr.tick()
            assert carol_run_id in cancelled
            assert carol_run_id not in alive
            with pytest.raises(asyncio.CancelledError):
                await dummy_task
            assert dummy_task.cancelled() is True
        finally:
            if not dummy_task.done():
                dummy_task.cancel()
        async with env.sessions() as db:
            row = (await db.execute(select(AgentRun).where(AgentRun.id == carol_run_id))).scalar_one()
            assert row.state in (RunState.CANCELLED, RunState.CANCEL_REQUESTED)

        # 移出委托人 Bob 后，bob_ag 自动停用并标记不健康
        assert (await client.post(f"/api/v2/spaces/{space_id}/members/2/remove", headers=alice_h)).status_code == 204
        agents_after = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=alice_h)).json()
        bob_ag_row = next(a for a in agents_after if a["agent_id"] == bob_ag)
        assert bob_ag_row["enabled"] is False
        assert bob_ag_row["credential_healthy"] is False

        # 邀请 Dave 并转让群主，验证原群主降为 admin、新群主为 owner
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [4], "role": "member"})
        xfer = await client.post(f"/api/v2/spaces/{space_id}/members/4/update", headers=alice_h, json={"role": "owner"})
        assert xfer.status_code == 200, xfer.text
        assert xfer.json()["role"] == "owner"
        members = {m["user_id"]: m["role"] for m in (await client.get(f"/api/v2/spaces/{space_id}/members", headers=alice_h)).json()}
        assert members[4] == "owner"
        assert members[1] == "admin"


@pytest.mark.anyio
async def test_space_files_attach_permissions_archived_and_legacy_upload_removed(tmp_path: Path):
    """验证 POST /api/v2/spaces/{space_id}/files 绑定 artifact_ids 正常归档、越权/归档拦截与旧 /files/upload 下线。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-files-attach.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")
        carol_h = env.auth("carol")

        created = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "群文件归档测试群",
                "default_model_id": 1,
                "auto_respond_mode": "mention_only",
                "member_user_ids": [2],
                "agents": [],
            },
        )
        assert created.status_code == 201, created.text
        space_id = created.json()["id"]
        space_etag = created.headers["etag"]

        # 旧 multipart 直传接口 /files/upload 已下线
        legacy_upload = await client.post(
            f"/api/v2/spaces/{space_id}/files/upload",
            headers=alice_h,
            files=[("files", ("legacy.txt", b"old-way", "text/plain"))],
        )
        assert legacy_upload.status_code in {404, 405}

        # Alice 预签名上传后通过 POST /files 归档 v1；Bob 上传同名文件归档 v2
        alice_art = await presigned_upload_file(client, alice_h, "brief.md", b"# Brief v1\nInitial draft")
        attach_1 = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=alice_h,
            json={"artifact_ids": [alice_art["id"]]},
        )
        assert attach_1.status_code == 201, attach_1.text
        file_v1 = attach_1.json()[0]
        assert file_v1["artifact_id"] == alice_art["id"]
        assert file_v1["filename"] == "brief.md"
        assert file_v1["version_no"] == 1
        assert file_v1["version_count"] == 1

        bob_art = await presigned_upload_file(client, bob_h, "brief.md", b"# Brief v2\nUpdated draft")
        attach_2 = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=bob_h,
            json={"artifact_ids": [bob_art["id"]]},
        )
        assert attach_2.status_code == 201, attach_2.text
        file_v2 = attach_2.json()[0]
        assert file_v2["version_no"] == 2
        assert file_v2["version_count"] == 2

        listed = await client.get(f"/api/v2/spaces/{space_id}/files", headers=bob_h)
        assert listed.status_code == 200
        assert len(listed.json()) == 1
        assert listed.json()[0]["artifact_id"] == bob_art["id"]

        # 越权拦截：Bob 不能归档属于 Alice 的私有文件；非群成员 Carol 不能向该空间归档自己的文件
        bob_steal = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=bob_h,
            json={"artifact_ids": [alice_art["id"]]},
        )
        assert bob_steal.status_code == 404

        carol_art = await presigned_upload_file(client, carol_h, "outsider.txt", b"not a member")
        carol_attach = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=carol_h,
            json={"artifact_ids": [carol_art["id"]]},
        )
        assert carol_attach.status_code in {403, 404}

        # 归档空间拦截：空间归档后不可继续归档新文件
        archived_resp = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": space_etag},
            json={"archived": True},
        )
        assert archived_resp.status_code == 200, archived_resp.text

        alice_extra = await presigned_upload_file(client, alice_h, "after_archive.txt", b"blocked")
        blocked_attach = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=alice_h,
            json={"artifact_ids": [alice_extra["id"]]},
        )
        assert blocked_attach.status_code == 409
