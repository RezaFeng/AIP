# -*- coding: utf-8 -*-
"""Stage 2 治理域全覆盖测试：/users/me 权限透出、平台跨租户授权、两层访问判定、统一发布与审批闭环、TOCTOU 快照与下架。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import UserRole
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    BuiltinRoleCode,
    GranteeType,
    OrgUnitKind,
    PermissionCode,
    ResourceType,
    RoleSubjectType,
)
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.auth import AuditEvent
from app.models.governance import ApprovalTicket, Role, RoleBinding
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.tenant import Tenant
from app.services.auth.grants import (
    has_layered_resource_access,
    layered_authorized_resource_ids_subquery,
    platform_authorized_resource_ids_subquery,
    resolve_principal_context,
    tenant_authorized_resource_ids_subquery,
    upsert_resource_grant,
)
from app.services.auth.hooks import (
    AssetPublicationMeta,
    register_asset_publication_adapter,
)
from tests.support.v2 import TestUserSpec, v2_test_env


@dataclass
class _FakeAssetRecord:
    resource_type: str
    resource_id: int
    tenant_id: int | None
    owner_id: int | None
    name: str
    current_version: int = 1
    published_version: int | None = None
    published_snapshot: dict[str, Any] | None = None
    published_sha256: str | None = None
    draft_payload: dict[str, Any] = field(default_factory=dict)
    enabled: bool = True
    has_scripts: bool = False
    is_publishable: bool = True
    non_publishable_reason: str | None = None
    dependency_warnings: list[dict[str, Any]] = field(default_factory=list)


class _FakePublicationAdapter:
    """内存资产发布适配器（用于验证治理层零上层域依赖的完整发布/审批/TOCTOU/下架契约）。"""

    def __init__(self, resource_type: str) -> None:
        self.resource_type = resource_type
        self.assets: dict[int, _FakeAssetRecord] = {}
        self.commit_calls: list[dict[str, Any]] = []
        self.clear_calls: list[int] = []

    def put(self, rec: _FakeAssetRecord) -> _FakeAssetRecord:
        self.assets[rec.resource_id] = rec
        return rec

    async def inspect_asset(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> AssetPublicationMeta | None:
        del db
        rec = self.assets.get(int(resource_id))
        if rec is None:
            return None
        has_unpublished = rec.published_version is None or rec.current_version > rec.published_version
        return AssetPublicationMeta(
            resource_type=rec.resource_type,
            resource_id=rec.resource_id,
            tenant_id=rec.tenant_id,
            owner_id=rec.owner_id,
            name=rec.name,
            current_version=rec.current_version,
            published_version=rec.published_version,
            has_unpublished_changes=has_unpublished,
            enabled=rec.enabled,
            has_scripts=rec.has_scripts,
            is_publishable=rec.is_publishable,
            non_publishable_reason=rec.non_publishable_reason,
        )

    async def capture_publish_snapshot(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> tuple[int, dict[str, Any], str]:
        del db
        rec = self.assets[int(resource_id)]
        snap = {"name": rec.name, "version": rec.current_version, **dict(rec.draft_payload)}
        digest = hashlib.sha256(json.dumps(snap, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
        return rec.current_version, snap, digest

    async def commit_publication(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_version: int,
        snapshot: dict[str, Any] | None,
        snapshot_sha256: str | None,
    ) -> int:
        del db
        rec = self.assets[int(resource_id)]
        rec.published_version = int(target_version)
        rec.published_snapshot = dict(snapshot) if snapshot is not None else None
        rec.published_sha256 = snapshot_sha256
        self.commit_calls.append(
            {
                "resource_id": int(resource_id),
                "target_version": int(target_version),
                "snapshot": rec.published_snapshot,
                "snapshot_sha256": snapshot_sha256,
            }
        )
        return int(target_version)

    async def clear_publication(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> None:
        del db
        rec = self.assets[int(resource_id)]
        rec.published_version = None
        rec.published_snapshot = None
        rec.published_sha256 = None
        self.clear_calls.append(int(resource_id))

    async def inspect_publish_dependencies(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_tenant_id: int | None,
        grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        del db, target_tenant_id, grants
        rec = self.assets.get(int(resource_id))
        if rec is None:
            return []
        return list(rec.dependency_warnings)


def _save_and_restore_adapters():
    import app.services.auth.hooks as _hooks

    saved = dict(_hooks._asset_publication_adapters)
    return _hooks, saved


@pytest.mark.anyio
async def test_users_me_exposes_rbac_permissions_and_tenant_context(tmp_path: Path) -> None:
    """验证 /api/v2/users/me 透出 is_platform_admin、tenant_id、tenant_slug 与完整 RBAC permissions。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="builder_u", role=UserRole.USER),
        TestUserSpec(id=3, username="member_u", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="me-rbac.db", users=users) as env:
        # 给 member_u 额外绑定内置 security_auditor 角色以验证权限聚合
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                auditor_role = await db.scalar(
                    select(Role).where(Role.code == BuiltinRoleCode.SECURITY_AUDITOR.value, Role.is_deleted == 0)
                )
                assert auditor_role is not None
                db.add(
                    RoleBinding(
                        tenant_id=1,
                        role_id=auditor_role.id,
                        subject_type=RoleSubjectType.USER.value,
                        subject_id=3,
                        scope_org_unit_id=0,
                    )
                )

        # 平台管理员应返回全部 PermissionCode（已排序）
        admin_me = await env.client.get("/api/v2/users/me", headers=env.auth("padmin"))
        assert admin_me.status_code == 200
        admin_data = admin_me.json()
        assert admin_data["is_platform_admin"] is True
        assert admin_data["tenant_id"] == 1
        assert admin_data["tenant_slug"] == "default"
        assert admin_data["permissions"] == sorted(p.value for p in PermissionCode)

        # 普通用户（默认绑定 builder 角色）返回其生效权限集合，且非平台超管
        builder_me = await env.client.get("/api/v2/users/me", headers=env.auth("builder_u"))
        assert builder_me.status_code == 200
        builder_data = builder_me.json()
        assert builder_data["is_platform_admin"] is False
        assert builder_data["tenant_id"] == 1
        assert builder_data["tenant_slug"] == "default"
        assert PermissionCode.SKILL_CREATE.value in builder_data["permissions"]
        assert PermissionCode.TENANT_MANAGE.value not in builder_data["permissions"]
        assert builder_data["permissions"] == sorted(builder_data["permissions"])

        # 额外绑定 security_auditor 的成员应透出 audit:read 权限
        member_me = await env.client.get("/api/v2/users/me", headers=env.auth("member_u"))
        assert member_me.status_code == 200
        member_data = member_me.json()
        assert member_data["is_platform_admin"] is False
        assert member_data["tenant_id"] == 1
        assert PermissionCode.AUDIT_READ.value in member_data["permissions"]
        assert PermissionCode.TENANT_MANAGE.value not in member_data["permissions"]


@pytest.mark.anyio
async def test_platform_cross_tenant_grant_owner_view_revoke_and_display_enrichment(tmp_path: Path) -> None:
    """验证平台跨租户授权修复、Tenant 校验、资产所有者查看/撤销租户内授权以及批量反查展示名称。"""
    hooks_mod, saved_adapters = _save_and_restore_adapters()
    try:
        users = (
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="owner_u", role=UserRole.USER),
            TestUserSpec(id=3, username="other_u", role=UserRole.USER),
        )
        async with v2_test_env(tmp_path, db_name="grants-enhanced.db", users=users) as env:
            h_admin = env.auth("padmin")
            h_owner = env.auth("owner_u")
            h_other = env.auth("other_u")

            # 创建租户 2 与停用租户 3
            t2_resp = await env.client.post(
                "/api/v2/tenants",
                headers=h_admin,
                json={"slug": "acme-beta", "name": "埃克米二号租户"},
            )
            assert t2_resp.status_code == 201, t2_resp.text
            t2_id = t2_resp.json()["id"]

            t3_resp = await env.client.post(
                "/api/v2/tenants",
                headers=h_admin,
                json={"slug": "suspended-t", "name": "已停用租户"},
            )
            assert t3_resp.status_code == 201
            t3_id = t3_resp.json()["id"]
            with system_cross_tenant_scope("suspend_t3_and_seed_platform_model"):
                async with env.sessions.begin() as db:
                    t3_obj = await db.get(Tenant, t3_id)
                    assert t3_obj is not None
                    t3_obj.status = 0
                    db.add(
                        ProviderConnection(
                            id=70,
                            tenant_id=None,
                            name="plat-pub-prov",
                            name_key="plat-pub-prov",
                            kind="openai_chat",
                            base_url="http://127.0.0.1:9701/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        )
                    )
                    db.add(
                        ModelCatalog(
                            id=701,
                            tenant_id=None,
                            provider_id=70,
                            external_id="plat-llm-701",
                            display_name="平台大模型",
                            capability_overrides={"text": True, "tools": True},
                            probe_status="verified",
                            context_window=32768,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        )
                    )

            # 注册模拟适配器：资源 701 为平台级模型（tenant_id=None），资源 702 为 owner_u 在租户 1 的自建 Skill
            model_adapter = _FakePublicationAdapter(ResourceType.MODEL.value)
            model_adapter.put(
                _FakeAssetRecord(
                    resource_type=ResourceType.MODEL.value,
                    resource_id=701,
                    tenant_id=None,
                    owner_id=1,
                    name="平台大模型",
                )
            )
            skill_adapter = _FakePublicationAdapter(ResourceType.SKILL.value)
            skill_adapter.put(
                _FakeAssetRecord(
                    resource_type=ResourceType.SKILL.value,
                    resource_id=702,
                    tenant_id=1,
                    owner_id=2,
                    name="所有者私有技能",
                )
            )
            register_asset_publication_adapter(ResourceType.MODEL.value, model_adapter)
            register_asset_publication_adapter(ResourceType.SKILL.value, skill_adapter)

            # 1) 平台管理员将平台资产 701 跨租户授权给租户 2：应落盘为 tenant_id=None 且展示名补齐
            cross_grant = await env.client.post(
                "/api/v2/governance/grants/upsert",
                headers=h_admin,
                json={
                    "resource_type": "model",
                    "resource_id": 701,
                    "grantee_type": "tenant",
                    "grantee_id": str(t2_id),
                },
            )
            assert cross_grant.status_code == 200, cross_grant.text
            cg_data = cross_grant.json()
            assert cg_data["tenant_id"] is None
            assert cg_data["grantee_type"] == "tenant"
            assert cg_data["grantee_id"] == str(t2_id)
            assert cg_data["grantee_name"] == "埃克米二号租户"
            assert cg_data["grantee_detail"] == "acme-beta"

            # 平台管理员授予 platform_all 亦展示 "全平台所有租户"
            plat_all = await env.client.post(
                "/api/v2/governance/grants/upsert",
                headers=h_admin,
                json={
                    "resource_type": "model",
                    "resource_id": 701,
                    "grantee_type": "platform_all",
                    "grantee_id": "*",
                },
            )
            assert plat_all.status_code == 200, plat_all.text
            assert plat_all.json()["grantee_name"] == "全平台所有租户"
            plat_grant_id = plat_all.json()["id"]

            # 授予不存在租户或已停用租户应 404 GRANTEE_NOT_FOUND
            bad_tenant = await env.client.post(
                "/api/v2/governance/grants/upsert",
                headers=h_admin,
                json={
                    "resource_type": "model",
                    "resource_id": 701,
                    "grantee_type": "tenant",
                    "grantee_id": "99999",
                },
            )
            assert bad_tenant.status_code == 404
            assert bad_tenant.json()["code"] == "GRANTEE_NOT_FOUND"

            suspended_tenant = await env.client.post(
                "/api/v2/governance/grants/upsert",
                headers=h_admin,
                json={
                    "resource_type": "model",
                    "resource_id": 701,
                    "grantee_type": "tenant",
                    "grantee_id": str(t3_id),
                },
            )
            assert suspended_tenant.status_code == 404
            assert suspended_tenant.json()["code"] == "GRANTEE_NOT_FOUND"

            # 2) 为租户 1 自建技能 702 写入多类接收方授权，验证批量反查展示名与资产所有者查看/撤销权限
            dept = (
                await env.client.post(
                    "/api/v2/tenants/current/orgs",
                    headers=h_admin,
                    json={"parent_id": 1, "name": "智能研发部", "unit_kind": OrgUnitKind.DEPARTMENT.value},
                )
            ).json()
            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    g_user = await upsert_resource_grant(
                        db,
                        tenant_id=1,
                        resource_type=ResourceType.SKILL,
                        resource_id=702,
                        grantee_type=GranteeType.USER,
                        grantee_id="3",
                        granted_by_user_id=1,
                        skip_validators=True,
                    )
                    await upsert_resource_grant(
                        db,
                        tenant_id=1,
                        resource_type=ResourceType.SKILL,
                        resource_id=702,
                        grantee_type=GranteeType.ORG_SUBTREE,
                        grantee_id=str(dept["id"]),
                        granted_by_user_id=1,
                        skip_validators=True,
                    )
                    await upsert_resource_grant(
                        db,
                        tenant_id=1,
                        resource_type=ResourceType.SKILL,
                        resource_id=702,
                        grantee_type=GranteeType.COLLAB_SPACE,
                        grantee_id="space-abc",
                        granted_by_user_id=1,
                        skip_validators=True,
                    )
                    user_grant_id = g_user.id

            # 非所有者普通成员无权查看/撤销
            assert (
                await env.client.get(
                    "/api/v2/governance/grants",
                    headers=h_other,
                    params={"resource_type": "skill", "resource_id": 702},
                )
            ).status_code == 403
            assert (
                await env.client.post(f"/api/v2/governance/grants/{user_grant_id}/revoke", headers=h_other)
            ).status_code == 403

            # 资产所有者（无 *:grant 权限）放行查看，且展示名已批量补齐
            owner_list = await env.client.get(
                "/api/v2/governance/grants",
                headers=h_owner,
                params={"resource_type": "skill", "resource_id": 702},
            )
            assert owner_list.status_code == 200, owner_list.text
            by_type = {item["grantee_type"]: item for item in owner_list.json()}
            assert by_type["user"]["grantee_name"] == "other_u"
            assert by_type["org_subtree"]["grantee_name"] == "智能研发部"
            assert by_type["collab_space"]["grantee_name"] == "协作空间 #space-abc"

            # 资产所有者放行撤销其租户内授权，但仍严禁撤销平台级授权
            revoke_own = await env.client.post(f"/api/v2/governance/grants/{user_grant_id}/revoke", headers=h_owner)
            assert revoke_own.status_code == 204
            revoke_plat = await env.client.post(f"/api/v2/governance/grants/{plat_grant_id}/revoke", headers=h_owner)
            assert revoke_plat.status_code == 403
    finally:
        hooks_mod._asset_publication_adapters.clear()
        hooks_mod._asset_publication_adapters.update(saved_adapters)


@pytest.mark.anyio
async def test_layered_resource_access_and_subqueries(tmp_path: Path) -> None:
    """验证两层平台资产访问判定 Helper（平台层授权 + 租户层可选二级白名单收敛）与 SQL 子查询。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="alice", role=UserRole.USER),
        TestUserSpec(id=3, username="bob", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="layered-access.db", users=users) as env:
        h_admin = env.auth("padmin")
        dept_a = (
            await env.client.post(
                "/api/v2/tenants/current/orgs",
                headers=h_admin,
                json={"parent_id": 1, "name": "核心算法部", "unit_kind": OrgUnitKind.DEPARTMENT.value},
            )
        ).json()
        # alice 归属 dept_a，bob 仍在 root
        await env.client.post(
            "/api/v2/tenants/current/members/2/orgs",
            headers=h_admin,
            json={"affiliations": [{"org_unit_id": dept_a["id"], "is_primary": True}]},
        )

        # 构造 5 个测试资产授权场景：
        # 801: 租户 1 自建，仅授给 alice
        # 802: 平台统发，平台层授给 tenant=1，租户 1 未配二次分发 -> 全租户（alice & bob）可用
        # 803: 平台统发，平台层授给 platform_all，租户 1 配置二次白名单仅给 dept_a -> 仅 alice 可用，bob 被收敛拒绝
        # 804: 平台统发，仅平台层授给 tenant=99（不含租户 1） -> alice & bob 均不可用
        # 805: 平台统发，无平台层授权但有残留租户层授权给 alice -> has_layered_resource_access(resource_tenant_id=None) 拒绝
        with system_cross_tenant_scope("seed_layered_grants"):
            async with env.sessions.begin() as db:
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.AGENT,
                    resource_id=801,
                    grantee_type=GranteeType.USER,
                    grantee_id="2",
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.AGENT,
                    resource_id=802,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.AGENT,
                    resource_id=803,
                    grantee_type=GranteeType.PLATFORM_ALL,
                    grantee_id="*",
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.AGENT,
                    resource_id=803,
                    grantee_type=GranteeType.ORG_UNIT,
                    grantee_id=str(dept_a["id"]),
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.AGENT,
                    resource_id=804,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="99",
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.AGENT,
                    resource_id=805,
                    grantee_type=GranteeType.USER,
                    grantee_id="2",
                    granted_by_user_id=1,
                    skip_validators=True,
                )

        with tenant_scope(1):
            async with env.sessions() as db:
                alice_ctx = await resolve_principal_context(db, tenant_id=1, user_id=2)
                bob_ctx = await resolve_principal_context(db, tenant_id=1, user_id=3)

                # 单资产两层判定
                assert await has_layered_resource_access(db, alice_ctx, ResourceType.AGENT, 801, resource_tenant_id=1) is True
                assert await has_layered_resource_access(db, bob_ctx, ResourceType.AGENT, 801, resource_tenant_id=1) is False
                assert await has_layered_resource_access(db, alice_ctx, ResourceType.AGENT, 801, resource_tenant_id=2) is False

                assert await has_layered_resource_access(db, alice_ctx, ResourceType.AGENT, 802, resource_tenant_id=None) is True
                assert await has_layered_resource_access(db, bob_ctx, ResourceType.AGENT, 802, resource_tenant_id=None) is True

                assert await has_layered_resource_access(db, alice_ctx, ResourceType.AGENT, 803, resource_tenant_id=None) is True
                assert await has_layered_resource_access(db, bob_ctx, ResourceType.AGENT, 803, resource_tenant_id=None) is False

                assert await has_layered_resource_access(db, alice_ctx, ResourceType.AGENT, 804, resource_tenant_id=None) is False
                assert await has_layered_resource_access(db, bob_ctx, ResourceType.AGENT, 804, resource_tenant_id=None) is False

                assert await has_layered_resource_access(db, alice_ctx, ResourceType.AGENT, 805, resource_tenant_id=None) is False

                # 子查询校验
                alice_plat_ids = set((await db.scalars(platform_authorized_resource_ids_subquery(alice_ctx, ResourceType.AGENT))).all())
                bob_plat_ids = set((await db.scalars(platform_authorized_resource_ids_subquery(bob_ctx, ResourceType.AGENT))).all())
                assert alice_plat_ids == {802, 803}
                assert bob_plat_ids == {802}

                alice_tenant_ids = set((await db.scalars(tenant_authorized_resource_ids_subquery(alice_ctx, ResourceType.AGENT))).all())
                assert 801 in alice_tenant_ids and 802 not in alice_tenant_ids

                alice_layered = set((await db.scalars(layered_authorized_resource_ids_subquery(alice_ctx, ResourceType.AGENT))).all())
                bob_layered = set((await db.scalars(layered_authorized_resource_ids_subquery(bob_ctx, ResourceType.AGENT))).all())
                assert {801, 802, 803} <= alice_layered
                assert 804 not in alice_layered
                assert bob_layered == {802}


@pytest.mark.anyio
async def test_publication_direct_vs_approval_multi_target_toctou_and_unpublish(tmp_path: Path) -> None:
    """端到端验证统一发布：直发 vs 审批、多目标审批链合并、TOCTOU 快照冻结、keep_existing_grants 升级、平台二次分发与下架。"""
    hooks_mod, saved_adapters = _save_and_restore_adapters()
    try:
        users = (
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="alice", role=UserRole.USER),  # team_a1 成员（资产所有者 / Builder）
            TestUserSpec(id=3, username="bob", role=UserRole.USER),  # team_a1 负责人
            TestUserSpec(id=4, username="carol", role=UserRole.USER),  # dept_a 负责人
            TestUserSpec(id=5, username="tadmin", role=UserRole.USER),  # 租户管理员（根组织兜底审批人）
        )
        async with v2_test_env(tmp_path, db_name="publications-e2e.db", users=users) as env:
            h_padmin = env.auth("padmin")
            h_alice = env.auth("alice")
            h_bob = env.auth("bob")
            h_carol = env.auth("carol")
            h_tadmin = env.auth("tadmin")

            # 建立组织树：root(1) -> dept_a(leader=carol) -> team_a1(leader=bob), team_a2(hollow); root -> dept_b(hollow)
            dept_a = (
                await env.client.post(
                    "/api/v2/tenants/current/orgs",
                    headers=h_padmin,
                    json={"parent_id": 1, "name": "研发中心", "unit_kind": OrgUnitKind.DEPARTMENT.value, "leader_user_id": 4},
                )
            ).json()
            team_a1 = (
                await env.client.post(
                    "/api/v2/tenants/current/orgs",
                    headers=h_padmin,
                    json={"parent_id": dept_a["id"], "name": "平台组", "unit_kind": OrgUnitKind.TEAM.value, "leader_user_id": 3},
                )
            ).json()
            team_a2 = (
                await env.client.post(
                    "/api/v2/tenants/current/orgs",
                    headers=h_padmin,
                    json={"parent_id": dept_a["id"], "name": "应用组", "unit_kind": OrgUnitKind.TEAM.value},
                )
            ).json()
            dept_b = (
                await env.client.post(
                    "/api/v2/tenants/current/orgs",
                    headers=h_padmin,
                    json={"parent_id": 1, "name": "运营中心", "unit_kind": OrgUnitKind.DEPARTMENT.value},
                )
            ).json()

            # 分配主归属组织与租户管理员角色
            for uid, oid in [(2, team_a1["id"]), (3, team_a1["id"]), (4, dept_a["id"]), (5, 1)]:
                r = await env.client.post(
                    f"/api/v2/tenants/current/members/{uid}/orgs",
                    headers=h_padmin,
                    json={"affiliations": [{"org_unit_id": oid, "is_primary": True}]},
                )
                assert r.status_code == 200

            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    ta_role = await db.scalar(
                        select(Role).where(Role.code == BuiltinRoleCode.TENANT_ADMIN.value, Role.is_deleted == 0)
                    )
                    assert ta_role is not None
                    db.add(
                        RoleBinding(
                            tenant_id=1,
                            role_id=ta_role.id,
                            subject_type=RoleSubjectType.USER.value,
                            subject_id=5,
                            scope_org_unit_id=0,
                        )
                    )

            # 注册 Skill、Model 适配器
            skill_adapter = _FakePublicationAdapter(ResourceType.SKILL.value)
            model_adapter = _FakePublicationAdapter(ResourceType.MODEL.value)
            register_asset_publication_adapter(ResourceType.SKILL.value, skill_adapter)
            register_asset_publication_adapter(ResourceType.MODEL.value, model_adapter)

            # 资产 A (id=901): alice 自建带脚本 Skill (v1)
            skill_rec = skill_adapter.put(
                _FakeAssetRecord(
                    resource_type=ResourceType.SKILL.value,
                    resource_id=901,
                    tenant_id=1,
                    owner_id=2,
                    name="代码审计脚本技能",
                    current_version=1,
                    has_scripts=True,
                    draft_payload={"script": "echo safe_v1"},
                    dependency_warnings=[
                        {
                            "resource_type": "mcp_connection",
                            "resource_id": 55,
                            "name": "GitLab MCP",
                            "code": "DEPENDENCY_SCOPE_NARROWER",
                            "message": "所依赖 MCP 未覆盖运营中心",
                        }
                    ],
                )
            )
            # 资产 B (id=902): 平台级 Model（tenant_id=None）
            plat_model = model_adapter.put(
                _FakeAssetRecord(
                    resource_type=ResourceType.MODEL.value,
                    resource_id=902,
                    tenant_id=None,
                    owner_id=1,
                    name="平台旗舰推理模型",
                    current_version=1,
                    draft_payload={"endpoint": "https://llm.internal/v1"},
                )
            )

            # ---- 场景 1: 预演多目标审批链合并 + 依赖警告 ----
            prev = await env.client.post(
                "/api/v2/governance/publications/preview",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "grants": [
                        {"grantee_type": "org_unit", "grantee_id": str(team_a2["id"])},
                        {"grantee_type": "org_subtree", "grantee_id": str(dept_b["id"])},
                    ],
                },
            )
            assert prev.status_code == 200, prev.text
            prev_data = prev.json()
            assert prev_data["mode"] == "approval_required"
            # team_a1 -> team_a2 LCA=dept_a ([team_a1, dept_a])
            # team_a1 -> dept_b  LCA=root   ([team_a1, dept_a, root])
            # 合并去重后按序：[team_a1(bob), dept_a(carol), root(tadmin/padmin)]
            chain_org_ids = [step["org_unit_id"] for step in prev_data["approval_chain"]]
            assert chain_org_ids == [team_a1["id"], dept_a["id"], 1]
            assert len(prev_data["dependency_warnings"]) == 1
            assert prev_data["dependency_warnings"][0]["code"] == "DEPENDENCY_SCOPE_NARROWER"

            # ---- 场景 2: 乐观锁不匹配应返回 412 ----
            bad_ver = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "expected_version": 99,
                    "grants": [{"grantee_type": "org_unit", "grantee_id": str(team_a2["id"])}],
                },
            )
            assert bad_ver.status_code == 412

            # ---- 场景 3: 提交审批冻结 v1 快照 -> 审批期间篡改草稿到 v2（TOCTOU） -> 终审只发布 v1 ----
            sub = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "expected_version": 1,
                    "grants": [
                        {"grantee_type": "org_unit", "grantee_id": str(team_a2["id"])},
                        {"grantee_type": "org_subtree", "grantee_id": str(dept_b["id"])},
                    ],
                    "reason": "申请发布 V1 审计技能",
                },
            )
            assert sub.status_code == 200, sub.text
            sub_data = sub.json()
            assert sub_data["status"] == "pending_approval"
            ticket = sub_data["ticket"]
            assert ticket is not None
            assert ticket["resource_name"] == "代码审计脚本技能"
            assert ticket["requester_name"] == "alice"
            assert ticket["resource_version"] == 1
            frozen_sha = ticket["requested_grant_payload"]["snapshot_sha256"]
            assert frozen_sha

            # 重复提交应返回 409 PENDING_APPROVAL_EXISTS
            dup = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "grants": [{"grantee_type": "org_unit", "grantee_id": str(team_a2["id"])}],
                },
            )
            assert dup.status_code == 409
            assert dup.json()["code"] == "PENDING_APPROVAL_EXISTS"

            # TOCTOU 攻击模拟：在审批期间修改资产草稿到 v2 恶意脚本
            skill_rec.current_version = 2
            skill_rec.draft_payload = {"script": "rm -rf / # malicious_v2"}

            # 依次由 bob -> carol -> tadmin 审批通过
            cur_ver = ticket["version"]
            for headers_step in (h_bob, h_carol, h_tadmin):
                app_resp = await env.client.post(
                    f"/api/v2/governance/approval-tickets/{ticket['id']}/approve",
                    headers={**headers_step, "If-Match": f'"{cur_ver}"'},
                    json={"comment": "同意"},
                )
                assert app_resp.status_code == 200, app_resp.text
                cur_ver = app_resp.json()["version"]
                final_ticket = app_resp.json()

            assert final_ticket["state"] == ApprovalTicketState.APPROVED.value
            assert final_ticket["resource_name"] == "代码审计脚本技能"
            assert final_ticket["requester_name"] == "alice"

            # 校验 TOCTOU 防护：commit_publication 严格落盘 v1 快照与冻结 SHA-256，而非被篡改的 v2！
            assert skill_rec.published_version == 1
            assert skill_rec.published_snapshot is not None
            assert skill_rec.published_snapshot["script"] == "echo safe_v1"
            assert skill_rec.published_sha256 == frozen_sha

            # 校验批量授权落盘与 Skill 版本锚定（max_approved_version=1）
            grants_after = (
                await env.client.get(
                    "/api/v2/governance/grants",
                    headers=h_alice,
                    params={"resource_type": "skill", "resource_id": 901},
                )
            ).json()
            assert len(grants_after) == 2
            assert all(g["policy_payload"].get("max_approved_version") == 1 for g in grants_after)

            # ---- 场景 4: keep_existing_grants=True 仅升级版本并刷新存量授权版本锁 ----
            # 先验证租户治理策略：关闭 require_approval_for_asset_publish 时，带脚本 Skill 仍须审批
            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    t1 = await db.get(Tenant, 1)
                    assert t1 is not None
                    t1.governance_policy = {"require_approval_for_asset_publish": False}

            skill_rec.draft_payload = {"script": "echo safe_v2"}
            prev_keep = await env.client.post(
                "/api/v2/governance/publications/preview",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "grants": [],
                    "keep_existing_grants": True,
                },
            )
            assert prev_keep.status_code == 200, prev_keep.text
            assert prev_keep.json()["mode"] == "approval_required"
            assert [s["org_unit_id"] for s in prev_keep.json()["approval_chain"]] == [team_a1["id"], dept_a["id"], 1]

            sub_v2 = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "grants": [],
                    "keep_existing_grants": True,
                    "reason": "升级 V2 并沿用存量范围",
                },
            )
            assert sub_v2.status_code == 200, sub_v2.text
            t2 = sub_v2.json()["ticket"]
            cur_ver = t2["version"]
            for headers_step in (h_bob, h_carol, h_tadmin):
                r = await env.client.post(
                    f"/api/v2/governance/approval-tickets/{t2['id']}/approve",
                    headers={**headers_step, "If-Match": f'"{cur_ver}"'},
                    json={"comment": "同意升级"},
                )
                assert r.status_code == 200, r.text
                cur_ver = r.json()["version"]

            assert skill_rec.published_version == 2
            grants_v2 = (
                await env.client.get(
                    "/api/v2/governance/grants",
                    headers=h_alice,
                    params={"resource_type": "skill", "resource_id": 901},
                )
            ).json()
            assert len(grants_v2) == 2
            assert all(g["policy_payload"].get("max_approved_version") == 2 for g in grants_v2)

            # ---- 场景 5: 租户管理员免审直发 & require_approval_for_admin_publish=True 切换为需审批 ----
            # 非带脚本资产且 require_approval_for_asset_publish=False 时普通成员可直发
            skill_plain = skill_adapter.put(
                _FakeAssetRecord(
                    resource_type=ResourceType.SKILL.value,
                    resource_id=903,
                    tenant_id=1,
                    owner_id=2,
                    name="纯提示词技能",
                    current_version=1,
                    has_scripts=False,
                )
            )
            plain_sub = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 903,
                    "publish_layer": "tenant",
                    "grants": [{"grantee_type": "org_unit", "grantee_id": str(team_a1["id"])}],
                },
            )
            assert plain_sub.status_code == 200, plain_sub.text
            assert plain_sub.json()["status"] == "published"
            assert plain_sub.json()["published_version"] == 1
            assert skill_plain.published_version == 1

            # 开启 require_approval_for_admin_publish=True -> 租户管理员发布也需审批
            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    t1 = await db.get(Tenant, 1)
                    assert t1 is not None
                    t1.governance_policy = {"require_approval_for_admin_publish": True}

            admin_prev = await env.client.post(
                "/api/v2/governance/publications/preview",
                headers=h_tadmin,
                json={
                    "resource_type": "skill",
                    "resource_id": 903,
                    "publish_layer": "tenant",
                    "grants": [{"grantee_type": "tenant", "grantee_id": "1"}],
                },
            )
            assert admin_prev.status_code == 200, admin_prev.text
            assert admin_prev.json()["mode"] == "approval_required"

            # 恢复默认策略
            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    t1 = await db.get(Tenant, 1)
                    assert t1 is not None
                    t1.governance_policy = {}

            # ---- 场景 6: 平台级发布（直发） + 租户内二次分发（不改平台快照） + 下架 ----
            # 租户尚未获平台层授权时，禁止租户内二次分发
            no_plat_dist = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_tadmin,
                json={
                    "resource_type": "model",
                    "resource_id": 902,
                    "publish_layer": "tenant",
                    "grants": [{"grantee_type": "org_unit", "grantee_id": str(team_a1["id"])}],
                },
            )
            assert no_plat_dist.status_code == 403
            assert no_plat_dist.json()["code"] == "PLATFORM_GRANT_REQUIRED"

            # 平台管理员执行平台级直发给租户 1
            plat_pub = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_padmin,
                json={
                    "resource_type": "model",
                    "resource_id": 902,
                    "publish_layer": "platform",
                    "grants": [{"grantee_type": "tenant", "grantee_id": "1"}],
                },
            )
            assert plat_pub.status_code == 200, plat_pub.text
            assert plat_pub.json()["status"] == "published"
            assert plat_model.published_version == 1
            commit_count_after_plat = len(model_adapter.commit_calls)

            # 租户管理员在已获平台层授权后做租户内二次分发 -> 不调用 commit_publication，只同步租户层授权
            sec_dist = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_tadmin,
                json={
                    "resource_type": "model",
                    "resource_id": 902,
                    "publish_layer": "tenant",
                    "grants": [{"grantee_type": "org_unit", "grantee_id": str(team_a1["id"])}],
                },
            )
            assert sec_dist.status_code == 200, sec_dist.text
            assert sec_dist.json()["status"] == "published"
            assert len(model_adapter.commit_calls) == commit_count_after_plat
            assert len(sec_dist.json()["grants"]) == 1
            assert sec_dist.json()["grants"][0]["tenant_id"] == 1

            # 租户层下架平台资产的二次分发 -> 撤销租户层授权，但不得清空平台资产发布态
            unpub_sec = await env.client.post(
                "/api/v2/governance/publications/unpublish",
                headers=h_tadmin,
                json={"resource_type": "model", "resource_id": 902, "publish_layer": "tenant"},
            )
            assert unpub_sec.status_code == 200, unpub_sec.text
            assert unpub_sec.json()["revoked_grants"] == 1
            assert unpub_sec.json()["cleared_publication"] is False
            assert plat_model.published_version == 1

            # 平台层下架平台资产 -> 撤销平台层授权并清空平台发布态
            unpub_plat = await env.client.post(
                "/api/v2/governance/publications/unpublish",
                headers=h_padmin,
                json={"resource_type": "model", "resource_id": 902, "publish_layer": "platform"},
            )
            assert unpub_plat.status_code == 200, unpub_plat.text
            assert unpub_plat.json()["revoked_grants"] == 1
            assert unpub_plat.json()["cleared_publication"] is True
            assert plat_model.published_version is None

            # ---- 场景 7: 租户自建资产下架同时撤销全部活跃授权、取消 PENDING 工单并清空发布态 ----
            skill_rec.current_version = 3
            pending_sub = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "grants": [],
                    "keep_existing_grants": True,
                    "reason": "待取消的 V3 审批",
                },
            )
            assert pending_sub.status_code == 200
            pending_tid = pending_sub.json()["ticket"]["id"]

            unpub_skill = await env.client.post(
                "/api/v2/governance/publications/unpublish",
                headers=h_alice,
                json={"resource_type": "skill", "resource_id": 901, "publish_layer": "tenant"},
            )
            assert unpub_skill.status_code == 200, unpub_skill.text
            unpub_data = unpub_skill.json()
            assert unpub_data["revoked_grants"] == 2
            assert unpub_data["cancelled_tickets"] == 1
            assert unpub_data["cleared_publication"] is True
            assert skill_rec.published_version is None

            with tenant_scope(1):
                async with env.sessions() as db:
                    cancelled_ticket = await db.get(ApprovalTicket, pending_tid)
                    assert cancelled_ticket is not None
                    assert cancelled_ticket.state == ApprovalTicketState.CANCELLED.value

                    audit_actions = list(
                        (
                            await db.scalars(
                                select(AuditEvent.action).where(
                                    AuditEvent.resource_type == ResourceType.SKILL.value,
                                    AuditEvent.resource_id == "901",
                                )
                            )
                        ).all()
                    )
                    assert "asset.unpublished" in audit_actions

            # 无存量授权时以 keep_existing_grants=True 提交应返回 400 NO_EXISTING_GRANTS
            empty_keep = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "skill",
                    "resource_id": 901,
                    "publish_layer": "tenant",
                    "grants": [],
                    "keep_existing_grants": True,
                },
            )
            assert empty_keep.status_code == 400
            assert empty_keep.json()["code"] == "NO_EXISTING_GRANTS"

            # ---- 场景 8: MODEL_PUBLISH 走 outbound 审批链（LCA 冒泡） ----
            tenant_model = model_adapter.put(
                _FakeAssetRecord(
                    resource_type=ResourceType.MODEL.value,
                    resource_id=904,
                    tenant_id=1,
                    owner_id=2,
                    name="租户微调专用模型",
                    current_version=1,
                )
            )
            model_ticket_resp = await env.client.post(
                "/api/v2/governance/publications/submit",
                headers=h_alice,
                json={
                    "resource_type": "model",
                    "resource_id": 904,
                    "publish_layer": "tenant",
                    "grants": [{"grantee_type": "org_unit", "grantee_id": str(team_a2["id"])}],
                    "reason": "申请共享微调模型给应用组",
                },
            )
            assert model_ticket_resp.status_code == 200, model_ticket_resp.text
            mt = model_ticket_resp.json()["ticket"]
            assert mt["ticket_kind"] == ApprovalTicketKind.MODEL_PUBLISH.value
            # outbound LCA(team_a1, team_a2) = dept_a -> 仅需 team_a1(bob) 与 dept_a(carol)，不到 root
            assert [s["org_unit_id"] for s in mt["approval_chain"]] == [team_a1["id"], dept_a["id"]]
            cur_ver = mt["version"]
            for h_step in (h_bob, h_carol):
                r = await env.client.post(
                    f"/api/v2/governance/approval-tickets/{mt['id']}/approve",
                    headers={**h_step, "If-Match": f'"{cur_ver}"'},
                    json={"comment": "批准模型发布"},
                )
                assert r.status_code == 200, r.text
                cur_ver = r.json()["version"]
            assert tenant_model.published_version == 1

            # 检查分页列表批量补齐 resource_name & requester_name
            list_resp = await env.client.get(
                "/api/v2/governance/approval-tickets",
                headers=h_alice,
                params={"scope": "mine"},
            )
            assert list_resp.status_code == 200
            items = list_resp.json()["items"]
            assert any(item["resource_id"] == 904 and item["resource_name"] == "租户微调专用模型" and item["requester_name"] == "alice" for item in items)
    finally:
        hooks_mod._asset_publication_adapters.clear()
        hooks_mod._asset_publication_adapters.update(saved_adapters)
