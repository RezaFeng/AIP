# -*- coding: utf-8 -*-
"""记忆管理薄路由契约：ETag/If-Match 412、幂等、跨用户隔离、群待审可见性与召回预览。"""

from __future__ import annotations

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemoryKind, MemorySourceType
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.memory import MemoryItem
from app.services.memory.policy import write_memory
from app.services.memory.store_pg import EvidenceRef, MemoryWriteCommand, ScopeKey, get_or_create_scope
from tests.memory.support import PROJECT_1, SPACE_1, memory_api_client, memory_test_env
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_memory_api_crud_etag_and_isolation(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m, memory_api_client(m) as client:
        owner, peer, member = m.env.auth("owner"), m.env.auth("peer"), m.env.auth("member")
        body = {"scope": {"kind": "personal"}, "kind": "preference", "subject": "周报", "content": "周报先列风险", "operation_key": "k1"}
        created = await client.post("/api/v2/memories", json=body, headers=owner)
        assert created.status_code == 201, created.text
        item = created.json()
        assert created.headers["ETag"] == '"v1"' and item["state"] == "active" and item["recallable"] is True
        replay = await client.post("/api/v2/memories", json=body, headers=owner)
        assert replay.status_code == 201 and replay.json()["id"] == item["id"]
        reused = await client.post("/api/v2/memories", json={**body, "content": "不同内容"}, headers=owner)
        assert reused.status_code == 409

        assert (await client.get(f"/api/v2/memories/{item['id']}", headers=peer)).status_code == 404
        listed = await client.get("/api/v2/memories", params={"scope_kind": "personal"}, headers=peer)
        assert listed.status_code == 200 and listed.json()["items"] == []

        missing_etag = await client.post(f"/api/v2/memories/{item['id']}/revise", json={"content": "x"}, headers=owner)
        assert missing_etag.status_code == 428
        revised = await client.post(f"/api/v2/memories/{item['id']}/revise", json={"content": "周报先列风险与阻塞"}, headers={**owner, "If-Match": '"v1"'})
        assert revised.status_code == 200 and revised.headers["ETag"] == '"v2"'
        stale = await client.post(f"/api/v2/memories/{item['id']}/revise", json={"content": "旧"}, headers={**owner, "If-Match": '"v1"'})
        assert stale.status_code == 412 and stale.json()["code"] == "ETAG_MISMATCH"

        search = await client.get("/api/v2/memories/search", params={"scope_kind": "personal", "q": "周报阻塞", "context_window": 32768}, headers=owner)
        assert search.status_code == 200, search.text
        assert search.json()["budget_tokens"] == int(32768 * 0.05)
        assert [row["item"]["id"] for row in search.json()["items"]] == [item["id"]]

        forgotten = await client.post(f"/api/v2/memories/{item['id']}/forget", json={}, headers={**owner, "If-Match": '"v2"'})
        assert forgotten.status_code == 200 and forgotten.json()["state"] == "forgotten" and forgotten.json()["content"] == ""

        other_project = await client.get("/api/v2/memories", params={"scope_kind": "project", "project_id": PROJECT_1}, headers=peer)
        assert other_project.status_code == 404
        settings = await client.post(
            "/api/v2/memories/settings",
            json={"scope": {"kind": "project", "project_id": PROJECT_1}, "project_mode": "project_isolated"},
            headers=owner,
        )
        assert settings.status_code == 200 and settings.json()["project_mode"] == "project_isolated"
        bad_mode = await client.post("/api/v2/memories/settings", json={"scope": {"kind": "personal"}, "project_mode": "project_isolated"}, headers=owner)
        assert bad_mode.status_code == 422

        space_create = await client.post(
            "/api/v2/memories",
            json={"scope": {"kind": "space", "space_id": SPACE_1}, "kind": "decision", "subject": "验收", "content": "周五验收"},
            headers=member,
        )
        assert space_create.status_code == 403
        space_admin = await client.post(
            "/api/v2/memories",
            json={"scope": {"kind": "space", "space_id": SPACE_1}, "kind": "decision", "subject": "验收", "content": "周五验收"},
            headers=peer,
        )
        assert space_admin.status_code == 201
        member_view = await client.get("/api/v2/memories", params={"scope_kind": "space", "space_id": SPACE_1, "state": "active"}, headers=member)
        assert member_view.status_code == 200 and len(member_view.json()["items"]) == 1
        member_pending = await client.get("/api/v2/memories", params={"scope_kind": "space", "space_id": SPACE_1}, headers=member)
        assert member_pending.status_code == 403


@pytest.mark.anyio
async def test_memory_api_server_side_kind_and_q_filtering_pagination(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m, memory_api_client(m) as client:
        owner = m.env.auth("owner")
        entries = [
            ("preference", "周报格式", "周报先列风险再列进展", "撰写周报时"),
            ("fact", "华东验收", "华东一期 12 月 18 日验收", "华东交付"),
            ("decision", "合同口径", "华东区统一按含税金额结算", None),
            ("experience", "发布检查", "上线前必须执行数据库迁移演练", "发布窗口"),
        ]
        for kind, subject, content, applies_when in entries:
            res = await client.post(
                "/api/v2/memories",
                json={
                    "scope": {"kind": "personal"},
                    "kind": kind,
                    "subject": subject,
                    "content": content,
                    "applies_when": applies_when,
                },
                headers=owner,
            )
            assert res.status_code == 201, res.text

        by_kind = await client.get("/api/v2/memories", params={"scope_kind": "personal", "kind": "decision"}, headers=owner)
        assert by_kind.status_code == 200
        assert by_kind.json()["total"] == 1
        assert [i["subject"] for i in by_kind.json()["items"]] == ["合同口径"]

        by_q = await client.get("/api/v2/memories", params={"scope_kind": "personal", "q": "华东"}, headers=owner)
        assert by_q.status_code == 200
        assert by_q.json()["total"] == 2
        assert {i["subject"] for i in by_q.json()["items"]} == {"华东验收", "合同口径"}

        by_applies = await client.get("/api/v2/memories", params={"scope_kind": "personal", "q": "发布窗口"}, headers=owner)
        assert by_applies.status_code == 200
        assert by_applies.json()["total"] == 1
        assert by_applies.json()["items"][0]["subject"] == "发布检查"

        combined = await client.get(
            "/api/v2/memories",
            params={"scope_kind": "personal", "kind": "fact", "q": "华东", "page": 1, "page_size": 1},
            headers=owner,
        )
        assert combined.status_code == 200
        assert combined.json()["total"] == 1
        assert len(combined.json()["items"]) == 1
        assert combined.json()["items"][0]["subject"] == "华东验收"


@pytest.mark.anyio
async def test_memory_overview_four_dimensions_sorting_and_space_permissions(tmp_path: Path) -> None:
    """验证 GET /api/v2/memories/overview 跨四维聚合、非零项排前、隐藏归档与空间非管理员不暴露待审计数。"""
    users = (
        TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="member", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mem_overview.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        # 创建两个未归档项目和一个归档项目
        p_busy = (await env.client.post("/api/v2/projects", json={"name": "重点研发项目"}, headers=env.auth("owner"))).json()
        p_empty = (await env.client.post("/api/v2/projects", json={"name": "AA空项目"}, headers=env.auth("owner"))).json()
        p_arch = (await env.client.post("/api/v2/projects", json={"name": "已归档项目"}, headers=env.auth("owner"))).json()
        arch_resp = await env.client.post(
            f"/api/v2/projects/{p_arch['id']}/update",
            json={"archived": True},
            headers={**env.auth("owner"), "If-Match": str(p_arch["version"])},
        )
        assert arch_resp.status_code == 200

        # 创建一个未归档空间并邀请 member，再创建一个归档空间
        sp_active = (await env.client.post("/api/v2/spaces", json={"title": "跨部门协作群"}, headers=env.auth("owner"))).json()
        add_m = await env.client.post(
            f"/api/v2/spaces/{sp_active['id']}/members",
            json={"user_ids": [2]},
            headers=env.auth("owner"),
        )
        assert add_m.status_code == 201

        sp_arch = (await env.client.post("/api/v2/spaces", json={"title": "历史归档群"}, headers=env.auth("owner"))).json()
        sp_arch_upd = await env.client.post(
            f"/api/v2/spaces/{sp_arch['id']}/update",
            json={"archived": True},
            headers={**env.auth("owner"), "If-Match": str(sp_arch["version"])},
        )
        assert sp_arch_upd.status_code == 200

        # 建一个专职 Agent，并向四个维度写入 active / pending_review / pinned 记忆
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                specialist = AgentConfig(
                    owner_id=1,
                    name="法务专家",
                    description="合同风控",
                    default_model_id=1,
                    enabled=True,
                    is_system_default=False,
                    status=1,
                    is_deleted=0,
                )
                db.add(specialist)
                await db.flush()
                specialist_id = int(specialist.id)

                personal_scope = await get_or_create_scope(db, 1, ScopeKey.personal(1), owner_user_id=1)
                agent_scope = await get_or_create_scope(db, 1, ScopeKey.agent(1, specialist_id), owner_user_id=1)
                proj_scope = await get_or_create_scope(db, 1, ScopeKey.project(p_busy["id"]), owner_user_id=1)
                proj_agent_scope = await get_or_create_scope(db, 1, ScopeKey.project_agent(p_busy["id"], specialist_id), owner_user_id=1)
                space_scope = await get_or_create_scope(db, 1, ScopeKey.space(sp_active["id"]), owner_user_id=None)

                await write_memory(
                    db,
                    personal_scope,
                    MemoryWriteCommand(kind=MemoryKind.PREFERENCE.value, subject="周报", content="先列风险再列进展", pinned=True),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    agent_scope,
                    MemoryWriteCommand(kind=MemoryKind.EXPERIENCE.value, subject="条款", content="优先核查违约金上限"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=specialist_id,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    proj_scope,
                    MemoryWriteCommand(kind=MemoryKind.DECISION.value, subject="排期", content="Q4 锁定 12 月 20 日封板", pinned=True),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    proj_agent_scope,
                    MemoryWriteCommand(kind=MemoryKind.FACT.value, subject="法务联系人", content="华东法务对接人为陈律"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=specialist_id,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    space_scope,
                    MemoryWriteCommand(kind=MemoryKind.FACT.value, subject="例会时间", content="每周三上午 10 点同步进展"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                # 在群里新增一条待审建议
                db.add(
                    MemoryItem(
                        tenant_id=1,
                        scope_id=space_scope.id,
                        kind=MemoryKind.DECISION.value,
                        subject="发布策略",
                        content="采用灰度发布 10%",
                        revision=1,
                        state=MemoryItemState.PENDING_REVIEW.value,
                        pinned=False,
                        origin=MemoryItemOrigin.EXTRACTOR.value,
                        created_by_user_id=2,
                        status=1,
                        is_deleted=0,
                    )
                )

        # 1. 群主/项目所有者视角
        owner_resp = await env.client.get("/api/v2/memories/overview", headers=env.auth("owner"))
        assert owner_resp.status_code == 200
        ov = owner_resp.json()
        assert ov["total_active"] == 5
        assert ov["total_pending_review"] == 1
        assert ov["total_pinned"] == 2
        assert ov["totals_by_kind"] == {"preference": 1, "fact": 2, "decision": 1, "experience": 1}

        assert ov["personal"]["scope_kind"] == "personal"
        assert ov["personal"]["active_count"] == 1
        assert ov["personal"]["pinned_count"] == 1
        assert len(ov["agents"]) == 1
        assert ov["agents"][0]["label"] == "法务专家"
        assert ov["agents"][0]["active_count"] == 1

        # 项目列表仅含未归档项目，且非零项排在空项目之前（即使空项目按字母序靠前）
        proj_ids = [item["project_id"] for item in ov["projects"]]
        assert p_arch["id"] not in proj_ids
        assert p_busy["id"] in proj_ids and p_empty["id"] in proj_ids
        assert ov["projects"][0]["active_count"] > 0
        assert ov["projects"][-1]["project_id"] == p_empty["id"]
        assert ov["projects"][-1]["active_count"] == 0

        # 空间列表仅含未归档空间，群主可见待审数
        assert [s["space_id"] for s in ov["spaces"]] == [sp_active["id"]]
        assert ov["spaces"][0]["can_manage"] is True
        assert ov["spaces"][0]["active_count"] == 1
        assert ov["spaces"][0]["pending_review_count"] == 1

        # 2. 普通成员视角：不暴露空间 pending_review_count，也不计入 total_pending_review
        member_resp = await env.client.get("/api/v2/memories/overview", headers=env.auth("member"))
        assert member_resp.status_code == 200
        mov = member_resp.json()
        assert mov["personal"]["active_count"] == 0
        assert mov["total_active"] == 1
        assert mov["total_pending_review"] == 0
        assert len(mov["spaces"]) == 1
        assert mov["spaces"][0]["space_id"] == sp_active["id"]
        assert mov["spaces"][0]["can_manage"] is False
        assert mov["spaces"][0]["active_count"] == 1
        assert mov["spaces"][0]["pending_review_count"] == 0
