# -*- coding: utf-8 -*-
"""MCP 连接域 v2 测试：CRUD、If-Match、Merge Patch 密钥清除、dry_run/落库同步、范围筛选与细粒度共享授权。"""

from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_mcp_connection_crud_sync_and_sharing(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="mcp-v2.db",
        users=(
            TestUserSpec(id=1, username="mcp-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="mcp-guest", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h1 = env.auth("mcp-owner")
        h2 = env.auth("mcp-guest")
        # 创建带 Bearer 密钥与敏感头的 MCP 连接
        created = await client.post(
            "/api/v2/mcp-connections",
            headers=h1,
            json={
                "name": "internal-docs",
                "url": "https://mcp.internal.example/mcp",
                "auth_type": "bearer",
                "secret": "tok-secret-1",
                "sensitive_headers": {"X-Custom-Token": "abc"},
                "share_credentials": True,
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        conn = created.json()
        cid = conn["id"]
        assert conn["has_auth_key"] is True
        assert conn["sensitive_header_names"] == ["x-custom-token"]
        assert created.headers["etag"] == '"v1"'

        # 非所有者在未共享前不可见
        assert (await client.get(f"/api/v2/mcp-connections/{cid}", headers=h2)).status_code == 404

        # Merge Patch 更新：省略 secret 保留，显式传 null 清除主密钥与敏感头
        upd1 = await client.post(
            f"/api/v2/mcp-connections/{cid}/update",
            headers={**h1, "If-Match": '"v1"'},
            json={"stateful": True},
        )
        assert upd1.status_code == 200
        assert upd1.json()["has_auth_key"] is True

        upd2 = await client.post(
            f"/api/v2/mcp-connections/{cid}/update",
            headers={**h1, "If-Match": upd1.headers["etag"]},
            json={"secret": None, "sensitive_headers": None},
        )
        assert upd2.status_code == 200
        assert upd2.json()["has_auth_key"] is False
        assert upd2.json()["sensitive_header_names"] == []

        # 探测（dry_run=True 不落库）与正式同步（dry_run=False 写入目录）
        discovered = [
            {"name": "search_docs", "description": "搜索文档", "input_schema": {"type": "object"}, "read_only": True},
            {"name": "edit_doc", "description": "编辑文档", "input_schema": {"type": "object"}, "read_only": False},
        ]
        with patch("app.services.mcp.connections.discover_mcp_tools", new=AsyncMock(return_value=discovered)):
            dry = await client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h1, json={"dry_run": True})
            assert dry.status_code == 200 and dry.json()["dry_run"] is True and dry.json()["total"] == 2
            assert (await client.get(f"/api/v2/mcp-connections/{cid}", headers=h1)).json()["tools"] == []

            synced = await client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h1, json={"dry_run": False})
            assert synced.status_code == 200 and synced.json()["added"] == 2 and synced.json()["total"] == 2

        # 细粒度共享授权（初始 If-Match: "v0"）
        shared = await client.post(
            f"/api/v2/mcp-connections/{cid}/shares/2/set",
            headers={**h1, "If-Match": '"v0"'},
            json={"selection_mode": "selected", "allowed_tool_names": ["search_docs"], "allow_credentials": False},
        )
        assert shared.status_code == 200, shared.text
        share_etag = shared.headers["etag"]

        # 获共享用户通过 scope=shared 仅可见白名单工具，且不可见 URL 与密钥
        guest_list = await client.get("/api/v2/mcp-connections?scope=shared&include_tools=true", headers=h2)
        assert guest_list.status_code == 200 and guest_list.json()["total"] == 1
        guest_item = guest_list.json()["items"][0]
        assert guest_item["can_edit"] is False
        assert guest_item["url"] is None
        assert [t["remote_name"] for t in guest_item["tools"]] == ["search_docs"]

        # 撤销共享（If-Match）与删除连接（If-Match）
        revoked = await client.post(
            f"/api/v2/mcp-connections/{cid}/shares/2/delete",
            headers={**h1, "If-Match": share_etag},
        )
        assert revoked.status_code == 204
        assert (await client.get(f"/api/v2/mcp-connections/{cid}", headers=h2)).status_code == 404

        deleted = await client.post(
            f"/api/v2/mcp-connections/{cid}/delete",
            headers={**h1, "If-Match": upd2.headers["etag"]},
        )
        assert deleted.status_code == 204
