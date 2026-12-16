# -*- coding: utf-8 -*-
"""记忆管理薄路由契约：ETag/If-Match 412、幂等、跨用户隔离、群待审可见性与召回预览。"""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.memory.support import PROJECT_1, SPACE_1, memory_api_client, memory_test_env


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
        assert search.json()["budget_tokens"] == int(32768 * 0.05) and search.json()["items"] == []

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
