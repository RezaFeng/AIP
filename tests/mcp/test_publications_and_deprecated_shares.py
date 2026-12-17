# -*- coding: utf-8 -*-
"""模块 5（MCP 域）：RBAC 创建门控、dual 平台创建、草稿/发布配置与凭据分离投影、两层授权、发布适配器与废弃旧 shares 路由测试。"""

from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select, update

from app.core.enums.common import UserRole
from app.core.enums.governance import (
    AssetOwnerScope,
    AssetPublishStatus,
    BuiltinRoleCode,
    GranteeType,
    ResourceType,
)
from app.core.tenant import system_cross_tenant_scope
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.mcp import McpConnection
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.mcp.client import decrypt_credentials
from app.services.mcp.policy import project_mcp_connection_for_consumer
from tests.support.v2 import TestUserSpec, v2_test_env


async def _strip_builder_role(db, user_id: int) -> None:
    builder_role = await db.scalar(
        select(Role).where(Role.code == BuiltinRoleCode.BUILDER.value, Role.is_deleted == 0)
    )
    assert builder_role is not None
    await db.execute(
        update(RoleBinding)
        .where(
            RoleBinding.subject_id == str(user_id),
            RoleBinding.role_id == builder_role.id,
            RoleBinding.is_deleted == 0,
        )
        .values(is_deleted=1)
    )
    await db.flush()


@pytest.mark.anyio
async def test_mcp_rbac_platform_scope_draft_published_credentials_and_deprecated_shares(tmp_path: Path):
    """验证 MCP RBAC、dual 平台创建、草稿/发布配置与凭据分离、两层授权、发布适配器与旧 /shares 404。"""

    async def _seed(db):
        await _strip_builder_role(db, user_id=4)

    async with v2_test_env(
        tmp_path,
        db_name="mcp-module5.db",
        users=(
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="alice", role=UserRole.USER),
            TestUserSpec(id=3, username="bob", role=UserRole.USER),
            TestUserSpec(id=4, username="member_only", role=UserRole.USER),
        ),
        seed=_seed,
    ) as env:
        h_admin = env.auth("padmin")
        h_alice = env.auth("alice")
        h_bob = env.auth("bob")
        h_member_only = env.auth("member_only")

        # 1. RBAC 门控：纯 MEMBER 无 MCP_CREATE 返回 403
        no_perm = await env.client.post(
            "/api/v2/mcp-connections",
            headers=h_member_only,
            json={"name": "no-perm-mcp", "url": "https://mcp.example.com/mcp"},
        )
        assert no_perm.status_code == 403, no_perm.text

        # 2. scope="platform" 非平台管理员 403；平台管理员 201 且 tenant_id=None
        non_admin_plat = await env.client.post(
            "/api/v2/mcp-connections",
            headers=h_alice,
            json={"name": "plat-denied", "url": "https://mcp.example.com/mcp", "scope": "platform"},
        )
        assert non_admin_plat.status_code == 403, non_admin_plat.text

        plat_resp = await env.client.post(
            "/api/v2/mcp-connections",
            headers=h_admin,
            json={
                "name": "平台 CRM v1",
                "url": "https://crm-v1.example.com/mcp",
                "auth_type": "bearer",
                "secret": "published-secret-v1",
                "share_credentials": True,
                "approval_mode": "controlled_write",
                "scope": "platform",
            },
        )
        assert plat_resp.status_code == 201, plat_resp.text
        plat_json = plat_resp.json()
        cid = plat_json["id"]
        etag_v1 = plat_resp.headers["etag"]
        assert plat_json["owner_scope"] == AssetOwnerScope.PLATFORM.value
        assert plat_json["publish_status"] == AssetPublishStatus.DRAFT.value
        assert plat_json["published_version"] is None
        assert plat_json["can_edit"] is True
        assert plat_json["can_publish"] is True

        async with env.sessions() as db:
            row = await db.get(McpConnection, cid)
            assert row is not None and row.tenant_id is None

        # 3. 平台连接工具同步（需在 system_cross_tenant_scope 下安全写入）
        discovered = [
            {"name": "query_crm", "description": "查询客户", "input_schema": {"type": "object"}, "read_only": True},
        ]
        with patch("app.services.mcp.connections.discover_mcp_tools", new=AsyncMock(return_value=discovered)):
            synced = await env.client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h_admin, json={"dry_run": False})
            assert synced.status_code == 200 and synced.json()["added"] == 1

        # 4. 废弃旧 /shares 路由全部返回 404
        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}/shares", headers=h_admin)).status_code == 404
        assert (
            await env.client.post(
                f"/api/v2/mcp-connections/{cid}/shares/2/set",
                headers={**h_admin, "If-Match": '"v0"'},
                json={"selection_mode": "all"},
            )
        ).status_code == 404
        assert (
            await env.client.post(
                f"/api/v2/mcp-connections/{cid}/shares/2/delete",
                headers={**h_admin, "If-Match": '"v0"'},
            )
        ).status_code == 404

        # 5. 授予平台授权但尚未发布 -> 非所有者不可见（404）
        with system_cross_tenant_scope("test_plat_mcp_grant"):
            async with env.sessions.begin() as db:
                db.add(
                    ResourceGrant(
                        tenant_id=None,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=cid,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                        policy_payload={"selection_mode": "all"},
                    )
                )
        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_alice)).status_code == 404

        # 6. 发布 v1 后，alice & bob 均可见，且凭据已固化到 published_encrypted_credentials
        with system_cross_tenant_scope("test_plat_mcp_publish"):
            async with env.sessions.begin() as db:
                adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
                assert adapter is not None
                ver, snap, sha = await adapter.capture_publish_snapshot(db, cid)
                await adapter.commit_publication(db, cid, target_version=ver, snapshot=snap, snapshot_sha256=sha)

        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_alice)).status_code == 200
        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_bob)).status_code == 200

        # 7. 所有者修改草稿（改名、改审批档位、轮换密钥、关闭 share_credentials）而不重新发布：
        #    - 所有者看到草稿态（has_unpublished_changes=True）
        #    - 非所有者通过 API 与 project_mcp_connection_for_consumer 仍严格读取 v1 发布快照配置与 v1 发布凭据！
        upd = await env.client.post(
            f"/api/v2/mcp-connections/{cid}/update",
            headers={**h_admin, "If-Match": etag_v1},
            json={
                "name": "平台 CRM v2 草稿",
                "approval_mode": "read_only",
                "secret": "draft-secret-v2",
                "share_credentials": False,
            },
        )
        assert upd.status_code == 200, upd.text
        assert upd.json()["name"] == "平台 CRM v2 草稿"
        assert upd.json()["has_unpublished_changes"] is True

        alice_detail = await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_alice)
        assert alice_detail.status_code == 200, alice_detail.text
        ad = alice_detail.json()
        assert ad["name"] == "平台 CRM v1"
        assert ad["approval_mode"] == "controlled_write"
        assert ad["share_credentials"] is True
        assert ad["url"] is None
        assert ad["can_edit"] is False

        async with env.sessions() as db:
            raw_conn = await db.get(McpConnection, cid)
            assert raw_conn is not None
            owner_key, _ = decrypt_credentials(raw_conn.encrypted_credentials)
            assert owner_key == "draft-secret-v2"

            projected = project_mcp_connection_for_consumer(raw_conn, is_owner=False)
            assert projected.name == "平台 CRM v1"
            assert projected.approval_mode == "controlled_write"
            assert projected.share_credentials is True
            pub_key, _ = decrypt_credentials(projected.encrypted_credentials)
            assert pub_key == "published-secret-v1"

            # inspect_publish_dependencies 检测到静态凭据但 share_credentials=False 返回告警
            adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
            assert adapter is not None
            warnings = await adapter.inspect_publish_dependencies(db, cid, target_tenant_id=1, grants=[])
            assert any(w["code"] == "MCP_CREDENTIALS_NOT_SHARED" for w in warnings)

        # 8. 添加租户层收窄授权（仅授权给 alice）：alice 仍可见，bob 立即 404
        async with env.sessions.begin() as db:
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.MCP_CONNECTION.value,
                    resource_id=cid,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="2",
                    granted_by_user_id=1,
                    policy_payload={"selection_mode": "all"},
                )
            )
        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_alice)).status_code == 200
        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_bob)).status_code == 404

        # 9. 平台 user_secret 连接允许租户成员保存个人凭据（写入所属租户 McpUserCredential）
        plat_us = await env.client.post(
            "/api/v2/mcp-connections",
            headers=h_admin,
            json={
                "name": "平台个人密钥MCP",
                "url": "https://user-secret.example.com/mcp",
                "auth_type": "bearer",
                "user_binding_mode": "user_secret",
                "scope": "platform",
            },
        )
        assert plat_us.status_code == 201, plat_us.text
        us_id = plat_us.json()["id"]
        with system_cross_tenant_scope("test_plat_us_publish"):
            async with env.sessions.begin() as db:
                adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
                assert adapter is not None
                v, s, sh = await adapter.capture_publish_snapshot(db, us_id)
                await adapter.commit_publication(db, us_id, target_version=v, snapshot=s, snapshot_sha256=sh)
                db.add(
                    ResourceGrant(
                        tenant_id=None,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=us_id,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                        policy_payload={"selection_mode": "all"},
                    )
                )
        saved_sec = await env.client.post(
            f"/api/v2/mcp-connections/{us_id}/binding/secret",
            headers=h_alice,
            json={"secret": "alice-personal-token"},
        )
        assert saved_sec.status_code == 200, saved_sec.text
        assert saved_sec.json()["bound"] is True
        assert saved_sec.json()["has_user_credentials"] is True

        # 10. clear_publication 后非所有者立即不可见
        with system_cross_tenant_scope("test_plat_mcp_clear"):
            async with env.sessions.begin() as db:
                adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
                assert adapter is not None
                await adapter.clear_publication(db, cid)
        assert (await env.client.get(f"/api/v2/mcp-connections/{cid}", headers=h_alice)).status_code == 404
