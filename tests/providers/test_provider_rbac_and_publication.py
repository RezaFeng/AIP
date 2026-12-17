# -*- coding: utf-8 -*-
"""模块 5（模型域）测试：RBAC 权限门控、dual 平台/租户双层作用域、两层授权消费过滤与 ModelPublicationAdapter。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from app.core.enums.governance import (
    AssetOwnerScope,
    AssetPublishStatus,
    BuiltinRoleCode,
    GrantAccessLevel,
    GranteeType,
    ResourceType,
)
from app.core.enums.model import ModelDefaultSlot
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.provider import ModelDefaultSlotBinding
from app.services.auth.grants import GrantPrincipalContext, upsert_resource_grant
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.auth.rbac import ensure_builtin_roles, ensure_user_role_binding
from app.services.providers.availability import resolve_default_model
from app.services.providers.gateway import resolve_model_targets
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_rbac_dual_scope_two_layer_consumption_and_publication_adapter(tmp_path: Path) -> None:
    """全面验证：租户管理员 RBAC 放行、平台级创建/修改隔离、两层消费过滤与 ModelPublicationAdapter 生命周期。"""
    async with v2_test_env(
        tmp_path,
        db_name="provider-rbac-pub.db",
        users=(
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="tadmin", role=UserRole.USER),
            TestUserSpec(id=3, username="secadmin", role=UserRole.USER),
            TestUserSpec(id=4, username="member", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        padmin_h = env.auth("padmin")
        tadmin_h = env.auth("tadmin")
        secadmin_h = env.auth("secadmin")
        member_h = env.auth("member")

        # 授予 tadmin -> TENANT_ADMIN（含 provider:manage + model:grant）
        # 授予 secadmin -> TENANT_SEC_ADMIN（含 model:grant，无 provider:manage）
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                roles = await ensure_builtin_roles(db)
                await ensure_user_role_binding(
                    db,
                    tenant_id=1,
                    user_id=2,
                    role_id=roles[BuiltinRoleCode.TENANT_ADMIN.value].id,
                )
                await ensure_user_role_binding(
                    db,
                    tenant_id=1,
                    user_id=3,
                    role_id=roles[BuiltinRoleCode.TENANT_SEC_ADMIN.value].id,
                )

        # 1) 非平台管理员的租户管理员（role=USER）凭借 PROVIDER_MANAGE 可创建租户级通道和模型
        tp_resp = await client.post(
            "/api/v2/providers",
            headers=tadmin_h,
            json={
                "name": "Tenant-Local",
                "kind": "openai_chat",
                "base_url": "http://127.0.0.1:8101/v1",
                "scope": "tenant",
            },
        )
        assert tp_resp.status_code == 201, tp_resp.text
        tp = tp_resp.json()
        assert tp["owner_scope"] == AssetOwnerScope.TENANT.value
        assert tp["can_edit"] is True

        # 租户管理员尝试创建 scope=platform -> 403
        forbid_plat = await client.post(
            "/api/v2/providers",
            headers=tadmin_h,
            json={
                "name": "Illegal-Plat",
                "kind": "openai_chat",
                "base_url": "http://127.0.0.1:8102/v1",
                "scope": "platform",
            },
        )
        assert forbid_plat.status_code == 403

        # 仅持 MODEL_GRANT 的 secadmin 无权创建通道 -> 403
        forbid_sec = await client.post(
            "/api/v2/providers",
            headers=secadmin_h,
            json={
                "name": "Sec-Blocked",
                "kind": "openai_chat",
                "base_url": "http://127.0.0.1:8103/v1",
            },
        )
        assert forbid_sec.status_code == 403

        # 租户管理员在租户通道下创建草稿模型
        tm_resp = await client.post(
            "/api/v2/models",
            headers=tadmin_h,
            json={
                "provider_id": tp["id"],
                "external_id": "Qwen3-32B",
                "display_name": "Tenant Qwen3",
            },
        )
        assert tm_resp.status_code == 201, tm_resp.text
        tm = tm_resp.json()
        assert tm["owner_scope"] == "tenant"
        assert tm["publish_status"] == AssetPublishStatus.DRAFT.value
        assert tm["can_edit"] is True
        assert tm["can_publish"] is True
        assert tm["can_grant"] is True

        # 2) 平台管理员创建 scope=platform 通道与平台模型（tenant_id = None）
        pp_resp = await client.post(
            "/api/v2/providers",
            headers=padmin_h,
            json={
                "name": "Platform-Global",
                "kind": "openai_chat",
                "base_url": "http://127.0.0.1:8201/v1",
                "scope": "platform",
            },
        )
        assert pp_resp.status_code == 201, pp_resp.text
        pp = pp_resp.json()
        assert pp["owner_scope"] == AssetOwnerScope.PLATFORM.value
        assert pp["can_edit"] is True

        pm_resp = await client.post(
            "/api/v2/models",
            headers=padmin_h,
            json={
                "provider_id": pp["id"],
                "external_id": "gpt-5",
                "display_name": "Platform GPT-5",
                "scope": "platform",
            },
        )
        assert pm_resp.status_code == 201, pm_resp.text
        pm = pm_resp.json()
        assert pm["owner_scope"] == AssetOwnerScope.PLATFORM.value
        assert pm["publish_status"] == AssetPublishStatus.DRAFT.value

        # 租户管理员试图修改或删除平台通道/模型 -> 403
        assert (
            await client.post(
                f"/api/v2/providers/{pp['id']}/update",
                headers={**tadmin_h, "If-Match": pp_resp.headers["etag"]},
                json={"remark": "hijack"},
            )
        ).status_code == 403
        assert (
            await client.post(
                f"/api/v2/models/{pm['id']}/update",
                headers={**tadmin_h, "If-Match": pm_resp.headers["etag"]},
                json={"display_name": "hijack"},
            )
        ).status_code == 403

        # 未发布平台草稿：平台管理员在管理目录可见；租户管理员与 secadmin 均不可见平台草稿（仅见租户草稿）
        padmin_list = (await client.get("/api/v2/models", headers=padmin_h)).json()["items"]
        assert {m["id"] for m in padmin_list} == {tm["id"], pm["id"]}
        tadmin_list = (await client.get("/api/v2/models", headers=tadmin_h)).json()["items"]
        assert [m["id"] for m in tadmin_list] == [tm["id"]]
        sec_list = (await client.get("/api/v2/models", headers=secadmin_h)).json()["items"]
        assert [m["id"] for m in sec_list] == [tm["id"]]

        # 普通成员调用 GET /models 自动切为消费态（草稿全部不可见）
        member_list = (await client.get("/api/v2/models", headers=member_h)).json()["items"]
        assert member_list == []

        # 3) 通过注册的 ModelPublicationAdapter 发布平台模型与租户模型
        adapter = get_asset_publication_adapter(ResourceType.MODEL.value)
        assert adapter is not None

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                meta = await adapter.inspect_asset(db, pm["id"])
                assert meta is not None
                assert meta.tenant_id is None
                assert meta.is_publishable is True
                deps = await adapter.inspect_publish_dependencies(db, pm["id"], target_tenant_id=None, grants=[])
                assert any(w["code"] == "MODEL_NOT_PROBED" for w in deps)

                p_ver, p_snap, p_sha = await adapter.capture_publish_snapshot(db, pm["id"])
                # 错误摘要触发 409 SNAPSHOT_MISMATCH
                from app.core.custom_exception import CustomException

                with pytest.raises(CustomException) as exc_sha:
                    await adapter.commit_publication(
                        db, pm["id"], target_version=p_ver, snapshot=p_snap, snapshot_sha256="bad-digest"
                    )
                assert exc_sha.value.error_code == "SNAPSHOT_MISMATCH"

                committed_ver = await adapter.commit_publication(
                    db, pm["id"], target_version=p_ver, snapshot=p_snap, snapshot_sha256=p_sha
                )
                assert committed_ver == 1

                # 平台层授权 pm 给租户 1
                await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.MODEL,
                    resource_id=pm["id"],
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE,
                    granted_by_user_id=1,
                    skip_validators=True,
                )

        # 此时租户管理员在管理目录可见已获平台授权的平台模型（只读 can_edit=False）
        tadmin_after_plat = {m["id"]: m for m in (await client.get("/api/v2/models", headers=tadmin_h)).json()["items"]}
        assert set(tadmin_after_plat) == {tm["id"], pm["id"]}
        assert tadmin_after_plat[pm["id"]]["can_edit"] is False
        assert tadmin_after_plat[pm["id"]]["publish_status"] == AssetPublishStatus.PUBLISHED.value
        assert tadmin_after_plat[pm["id"]]["share_scope"] == "tenant"

        # 平台模型未配置租户层二次白名单 -> 租户内所有成员（包括 member 与 secadmin）均可消费
        assert [m["id"] for m in (await client.get("/api/v2/models?available_only=true", headers=member_h)).json()["items"]] == [
            pm["id"]
        ]

        # 配置租户层二次授权白名单（仅授权给 secadmin user_id=3）-> 收敛！secadmin 可消费，member 被拒绝！
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.MODEL,
                    resource_id=pm["id"],
                    grantee_type=GranteeType.USER,
                    grantee_id="3",
                    access_level=GrantAccessLevel.USE,
                    granted_by_user_id=2,
                    skip_validators=True,
                )
                # 绑定 chat_default = pm["id"] 验证 resolve_default_model 与 resolve_model_targets 两层收敛
                db.add(ModelDefaultSlotBinding(tenant_id=1, slot=ModelDefaultSlot.CHAT.value, model_id=pm["id"], updated_by=2))

        assert [m["id"] for m in (await client.get("/api/v2/models?available_only=true", headers=secadmin_h)).json()["items"]] == [
            pm["id"]
        ]
        assert (await client.get("/api/v2/models?available_only=true", headers=member_h)).json()["items"] == []

        with tenant_scope(1):
            async with env.sessions() as db:
                sec_ctx = GrantPrincipalContext(tenant_id=1, user_id=3)
                mem_ctx = GrantPrincipalContext(tenant_id=1, user_id=4)
                assert [t.model_id for t in await resolve_model_targets(db, pm["id"], principal_ctx=sec_ctx)] == [pm["id"]]
                assert await resolve_model_targets(db, pm["id"], principal_ctx=mem_ctx) == []
                assert (await resolve_default_model(db, ModelDefaultSlot.CHAT, principal_ctx=sec_ctx)) is not None
                assert (await resolve_default_model(db, ModelDefaultSlot.CHAT, principal_ctx=mem_ctx)) is None

        # 4) 修改已发布平台模型后，状态变为 published_with_draft（has_unpublished_changes=True）；下架后恢复 draft
        pm_cur = await client.get(f"/api/v2/models/{pm['id']}", headers=padmin_h)
        pm_upd = await client.post(
            f"/api/v2/models/{pm['id']}/update",
            headers={**padmin_h, "If-Match": pm_cur.headers["etag"]},
            json={"display_name": "Platform GPT-5 v2"},
        )
        assert pm_upd.status_code == 200
        assert pm_upd.json()["publish_status"] == AssetPublishStatus.PUBLISHED_WITH_DRAFT.value
        assert pm_upd.json()["has_unpublished_changes"] is True

        with system_cross_tenant_scope("clear_pub_test"):
            async with env.sessions.begin() as db:
                await adapter.clear_publication(db, pm["id"])
        pm_cleared = (await client.get(f"/api/v2/models/{pm['id']}", headers=padmin_h)).json()
        assert pm_cleared["publish_status"] == AssetPublishStatus.DRAFT.value
        assert pm_cleared["published_version"] is None
