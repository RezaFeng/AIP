# -*- coding: utf-8 -*-
"""Wave 2 Slice A 单元测试：统一 ResourceGrant 引擎、LCA 组织冒泡审批状态机与 Governance v2 API。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    GrantAccessLevel,
    GranteeType,
    OrgUnitKind,
    ResourceType,
)
from app.core.security import build_actor_context
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import get_db_session
from app.main import app as fastapi_app
from app.models import governance as _gov_models  # noqa: F401
from app.models import tenant as _tenant_models  # noqa: F401
from app.models.auth import Admin, AuditEvent
from app.models.base import Base, shanghai_now
from app.models.governance import ResourceGrant
from app.schemas.auth import SetupAdminIn, UserCreateIn
from app.schemas.tenant import (
    MemberOrgAffiliationItemIn,
    MemberOrgAffiliationsSetIn,
    OrgUnitCreateIn,
    TenantUpdateIn,
)
from app.services.auth.approvals import (
    approve_ticket,
    cancel_ticket,
    compute_lca_org_path,
    create_approval_ticket,
    list_approval_tickets,
    register_approval_webhook_listener,
    reject_ticket,
)
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    build_principal_tuples,
    compute_share_scopes,
    evaluate_mcp_grant_access,
    has_resource_grant,
    list_resource_grants,
    load_effective_grants,
    principal_context_from_actor,
    resolve_principal_context,
    resolve_skill_max_approved_version,
    revoke_all_grants_for_resource,
    revoke_resource_grant,
    sync_tenant_visibility_grant,
    upsert_resource_grant,
)
from app.services.auth.hooks import (
    clear_auth_hooks,
    register_grant_revoked_listener,
    register_grant_target_validator,
    register_grantee_validator,
)
from app.services.auth.identity import bootstrap_first_admin, create_managed_user, login_token_pair
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import (
    create_org_unit,
    ensure_default_tenant,
    set_member_org_affiliations,
    update_tenant,
)


@asynccontextmanager
async def _unit_db(tmp_path: Path, name: str = "grants-approvals.db") -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    import app.services.auth.hooks as _auth_hooks

    saved_events = dict(_auth_hooks._member_event_listeners)
    saved_deact = dict(_auth_hooks._member_deactivated_callbacks)
    saved_org = dict(_auth_hooks._member_org_changed_callbacks)
    saved_target = dict(_auth_hooks._grant_target_validators)
    saved_grantee = dict(_auth_hooks._grantee_validators)
    saved_revoked = dict(_auth_hooks._grant_revoked_listeners)
    saved_webhook = dict(_auth_hooks._approval_webhook_listeners)
    clear_auth_hooks()

    db_path = tmp_path / name
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        yield session_factory
    finally:
        clear_auth_hooks()
        _auth_hooks._member_event_listeners.update(saved_events)
        _auth_hooks._member_deactivated_callbacks.update(saved_deact)
        _auth_hooks._member_org_changed_callbacks.update(saved_org)
        _auth_hooks._grant_target_validators.update(saved_target)
        _auth_hooks._grantee_validators.update(saved_grantee)
        _auth_hooks._grant_revoked_listeners.update(saved_revoked)
        _auth_hooks._approval_webhook_listeners.update(saved_webhook)
        await engine.dispose()


@asynccontextmanager
async def _unit_client(session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[httpx.AsyncClient]:
    async def _override_db() -> AsyncIterator[AsyncSession]:
        async with session_factory() as session:
            yield session

    fastapi_app.dependency_overrides[get_db_session] = _override_db
    transport = httpx.ASGITransport(app=fastapi_app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client
    finally:
        fastapi_app.dependency_overrides.pop(get_db_session, None)


async def _seed_org_and_users(db: AsyncSession) -> dict[str, Any]:
    """构建测试租户、组织树（root -> dept_a -> team_a1/team_a2, root -> dept_b）与典型成员。"""
    with system_cross_tenant_scope("seed_unit"):
        tenant, root_org = await ensure_default_tenant(db)
        roles = await ensure_builtin_roles(db)
        admin_out = await bootstrap_first_admin(
            db,
            SetupAdminIn(
                username="admin",
                password="AdminPassword123",
                nickname="平台超管",
                mail="admin@example.com",
            ),
        )
        admin = await db.get(Admin, admin_out.id)
        assert admin is not None

        alice_out = await create_managed_user(
            db,
            actor=admin,
            body=UserCreateIn(
                username="alice",
                password="AlicePassword123",
                nickname="爱丽丝",
                mail="alice@example.com",
            ),
        )
        alice = await db.get(Admin, alice_out.id)
        assert alice is not None

        bob_out = await create_managed_user(
            db,
            actor=admin,
            body=UserCreateIn(
                username="bob",
                password="BobPassword12345",
                nickname="鲍勃",
                mail="bob@example.com",
            ),
        )
        bob = await db.get(Admin, bob_out.id)
        assert bob is not None

        carol_out = await create_managed_user(
            db,
            actor=admin,
            body=UserCreateIn(
                username="carol",
                password="CarolPassword123",
                nickname="卡罗尔",
                mail="carol@example.com",
            ),
        )
        carol = await db.get(Admin, carol_out.id)
        assert carol is not None

        dave_out = await create_managed_user(
            db,
            actor=admin,
            body=UserCreateIn(
                username="dave",
                password="DavePassword1234",
                nickname="戴夫",
                mail="dave@example.com",
            ),
        )
        dave = await db.get(Admin, dave_out.id)
        assert dave is not None

    with tenant_scope(tenant.id):
        dept_a = await create_org_unit(
            db,
            tenant_id=tenant.id,
            actor_id=admin.id,
            body=OrgUnitCreateIn(
                parent_id=root_org.id,
                code="dept-a",
                name="研发中心",
                unit_kind=OrgUnitKind.DEPARTMENT,
                leader_user_id=carol.id,
            ),
        )
        team_a1 = await create_org_unit(
            db,
            tenant_id=tenant.id,
            actor_id=admin.id,
            body=OrgUnitCreateIn(
                parent_id=dept_a.id,
                code="team-a1",
                name="基础架构组",
                unit_kind=OrgUnitKind.TEAM,
                leader_user_id=bob.id,
            ),
        )
        team_a2 = await create_org_unit(
            db,
            tenant_id=tenant.id,
            actor_id=admin.id,
            body=OrgUnitCreateIn(
                parent_id=dept_a.id,
                code="team-a2",
                name="前端体验组",
                unit_kind=OrgUnitKind.TEAM,
            ),
        )
        dept_b = await create_org_unit(
            db,
            tenant_id=tenant.id,
            actor_id=admin.id,
            body=OrgUnitCreateIn(
                parent_id=root_org.id,
                code="dept-b",
                name="安全合规部",
                unit_kind=OrgUnitKind.DEPARTMENT,
                leader_user_id=dave.id,
            ),
        )

        # 设置各成员主归属组织
        await set_member_org_affiliations(
            db,
            tenant_id=tenant.id,
            user_id=alice.id,
            actor_id=admin.id,
            body=MemberOrgAffiliationsSetIn(
                affiliations=[MemberOrgAffiliationItemIn(org_unit_id=team_a1.id, is_primary=True)]
            ),
        )
        await set_member_org_affiliations(
            db,
            tenant_id=tenant.id,
            user_id=bob.id,
            actor_id=admin.id,
            body=MemberOrgAffiliationsSetIn(
                affiliations=[MemberOrgAffiliationItemIn(org_unit_id=team_a1.id, is_primary=True)]
            ),
        )
        await set_member_org_affiliations(
            db,
            tenant_id=tenant.id,
            user_id=carol.id,
            actor_id=admin.id,
            body=MemberOrgAffiliationsSetIn(
                affiliations=[MemberOrgAffiliationItemIn(org_unit_id=dept_a.id, is_primary=True)]
            ),
        )
        await set_member_org_affiliations(
            db,
            tenant_id=tenant.id,
            user_id=dave.id,
            actor_id=admin.id,
            body=MemberOrgAffiliationsSetIn(
                affiliations=[MemberOrgAffiliationItemIn(org_unit_id=dept_b.id, is_primary=True)]
            ),
        )

    return {
        "tenant": tenant,
        "root_org": root_org,
        "dept_a": dept_a,
        "team_a1": team_a1,
        "team_a2": team_a2,
        "dept_b": dept_b,
        "roles": roles,
        "admin": admin,
        "alice": alice,
        "bob": bob,
        "carol": carol,
        "dave": dave,
    }


def test_lca_org_path_computation() -> None:
    lca, chain = compute_lca_org_path("/1/14/89/", "/1/14/92/")
    assert lca == 14
    assert chain == [89, 14]

    lca2, chain2 = compute_lca_org_path("/1/14/89/", "/1/14/89/")
    assert lca2 == 89
    assert chain2 == [89]

    lca3, chain3 = compute_lca_org_path("/1/14/89/", "/1/20/30/")
    assert lca3 == 1
    assert chain3 == [89, 14, 1]


def test_evaluate_mcp_grant_access_union_algebra() -> None:
    tenant_readonly = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.MCP_CONNECTION.value,
        resource_id=10,
        grantee_type=GranteeType.TENANT.value,
        grantee_id="1",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={
            "selection_mode": "all",
            "allow_credentials": False,
            "access_tier": "read_only",
        },
        granted_by_user_id=1,
    )
    dept_high_priv = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.MCP_CONNECTION.value,
        resource_id=10,
        grantee_type=GranteeType.ORG_SUBTREE.value,
        grantee_id="14",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={
            "selection_mode": "selected",
            "allowed_tool_names": ["query_orders", "create_order"],
            "allow_credentials": True,
            "access_tier": "inherit",
        },
        granted_by_user_id=1,
    )

    # 高权部门授权不应被低权全租户只读授权降级
    res = evaluate_mcp_grant_access(
        [tenant_readonly, dept_high_priv],
        tool_name="query_orders",
        connection_share_credentials=False,
        has_user_secret=False,
        connection_has_credentials=True,
    )
    assert res == {
        "allowed": True,
        "allow_credentials": True,
        "grant_access_tier": "inherit",
    }

    # 未在部门白名单的工具，仅命中租户只读授权 -> 无凭据借用且 grant_access_tier=read_only
    res2 = evaluate_mcp_grant_access(
        [tenant_readonly, dept_high_priv],
        tool_name="delete_order",
        connection_share_credentials=False,
        has_user_secret=False,
        connection_has_credentials=True,
    )
    assert res2 == {
        "allowed": True,
        "allow_credentials": False,
        "grant_access_tier": "read_only",
    }

    # 无凭据授权的 auto_approve 模式不得污染需要借用凭据时的 controlled_write 权限上限
    no_cred_auto = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.MCP_CONNECTION.value,
        resource_id=10,
        grantee_type=GranteeType.TENANT.value,
        grantee_id="1",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={"selection_mode": "all", "allow_credentials": False, "access_tier": "auto_approve"},
        granted_by_user_id=1,
    )
    cred_controlled = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.MCP_CONNECTION.value,
        resource_id=10,
        grantee_type=GranteeType.USER.value,
        grantee_id="5",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={"selection_mode": "all", "allow_credentials": True, "access_tier": "controlled_write"},
        granted_by_user_id=1,
    )
    res3 = evaluate_mcp_grant_access(
        [no_cred_auto, cred_controlled],
        tool_name="query_orders",
        connection_share_credentials=False,
        has_user_secret=False,
        connection_has_credentials=True,
    )
    assert res3 == {
        "allowed": True,
        "allow_credentials": True,
        "grant_access_tier": "controlled_write",
    }

    # 无匹配授权 -> denied
    res4 = evaluate_mcp_grant_access(
        [dept_high_priv],
        tool_name="unlisted_tool",
        connection_share_credentials=True,
        has_user_secret=False,
        connection_has_credentials=False,
    )
    assert res4 == {
        "allowed": False,
        "allow_credentials": False,
        "grant_access_tier": "read_only",
    }


def test_resolve_skill_max_approved_version() -> None:
    unpinned = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.SKILL.value,
        resource_id=1,
        grantee_type=GranteeType.TENANT.value,
        grantee_id="1",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={},
        granted_by_user_id=1,
    )
    pinned_v2 = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.SKILL.value,
        resource_id=1,
        grantee_type=GranteeType.ORG_UNIT.value,
        grantee_id="14",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={"max_approved_version": 2},
        granted_by_user_id=1,
    )
    pinned_v5 = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.SKILL.value,
        resource_id=1,
        grantee_type=GranteeType.USER.value,
        grantee_id="5",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={"max_approved_version": 5},
        granted_by_user_id=1,
    )

    # 含脚本技能若无显式版本锚定返回 None
    assert resolve_skill_max_approved_version([unpinned], current_version=4, has_scripts=True) is None
    # 无脚本技能未锚定则放行至当前版本
    assert resolve_skill_max_approved_version([unpinned], current_version=4, has_scripts=False) == 4
    # 多授权取最大版本号且不超过 current_version
    assert resolve_skill_max_approved_version([unpinned, pinned_v2, pinned_v5], current_version=4, has_scripts=True) == 4
    assert resolve_skill_max_approved_version([pinned_v2], current_version=4, has_scripts=True) == 2


@pytest.mark.anyio
async def test_resource_grant_crud_resolution_and_hooks(tmp_path: Path) -> None:
    async with _unit_db(tmp_path, "grants-crud.db") as session_factory:
        async with session_factory() as db:
            env = await _seed_org_and_users(db)
            tenant = env["tenant"]
            dept_a = env["dept_a"]
            team_a1 = env["team_a1"]
            admin = env["admin"]
            alice = env["alice"]
            dave = env["dave"]

            revoked_events: list[tuple[Any, ...]] = []

            async def _on_revoked(_db, tid, rtype, rid, gtype, gid) -> None:
                revoked_events.append((tid, rtype, rid, gtype, gid))

            async def _validate_skill(_db, _tid, rid: str) -> bool:
                return rid in ("101", "102", "103")

            async def _validate_space(_db, _tid, gid: str) -> bool:
                return gid == "space-uuid-1"

            register_grant_revoked_listener("test_capture", _on_revoked)
            register_grant_target_validator(ResourceType.SKILL.value, _validate_skill)
            register_grantee_validator(GranteeType.COLLAB_SPACE.value, _validate_space)

            with tenant_scope(tenant.id):
                # 1. 目标校验失败 -> 404
                with pytest.raises(CustomException) as exc:
                    await upsert_resource_grant(
                        db,
                        tenant_id=tenant.id,
                        resource_type=ResourceType.SKILL,
                        resource_id=999,
                        grantee_type=GranteeType.USER,
                        grantee_id=str(alice.id),
                        granted_by_user_id=admin.id,
                    )
                assert exc.value.status_code == 404

                # 2. 正常写入 org_subtree 授权 & platform_all 授权 & 过期授权
                g1 = await upsert_resource_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=101,
                    grantee_type=GranteeType.ORG_SUBTREE,
                    grantee_id=str(dept_a.id),
                    access_level=GrantAccessLevel.USE,
                    policy_payload={"max_approved_version": 2},
                    granted_by_user_id=admin.id,
                )
                assert g1.version == 1

                # 同四元组幂等更新，版本号递增
                g1_upd = await upsert_resource_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=101,
                    grantee_type=GranteeType.ORG_SUBTREE,
                    grantee_id=str(dept_a.id),
                    access_level=GrantAccessLevel.MANAGE,
                    policy_payload={"max_approved_version": 3},
                    granted_by_user_id=admin.id,
                    expected_version=1,
                )
                assert g1_upd.id == g1.id
                assert g1_upd.version == 2
                assert g1_upd.access_level == GrantAccessLevel.MANAGE.value

                # 乐观锁冲突 -> 412
                with pytest.raises(CustomException) as exc_ver:
                    await upsert_resource_grant(
                        db,
                        tenant_id=tenant.id,
                        resource_type=ResourceType.SKILL,
                        resource_id=101,
                        grantee_type=GranteeType.ORG_SUBTREE,
                        grantee_id=str(dept_a.id),
                        granted_by_user_id=admin.id,
                        expected_version=1,
                    )
                assert exc_ver.value.status_code == 412

                # 平台公共授权（tenant_id=None）
                g_plat = await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.SKILL,
                    resource_id=102,
                    grantee_type=GranteeType.PLATFORM_ALL,
                    grantee_id="*",
                    granted_by_user_id=admin.id,
                )
                assert g_plat.tenant_id is None

                # 已过期授权（不应生效）
                await upsert_resource_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=103,
                    grantee_type=GranteeType.USER,
                    grantee_id=str(alice.id),
                    expires_at=shanghai_now(naive=True) - timedelta(minutes=5),
                    granted_by_user_id=admin.id,
                )

                # 协作空间授权
                await upsert_resource_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=103,
                    grantee_type=GranteeType.COLLAB_SPACE,
                    grantee_id="space-uuid-1",
                    granted_by_user_id=admin.id,
                )
                await db.commit()

                # 3. 验证主体解析与子查询
                alice_ctx = await resolve_principal_context(db, tenant_id=tenant.id, user_id=alice.id)
                alice_actor = await build_actor_context(db, alice, tenant.id, "sid-alice-ctx")
                assert principal_context_from_actor(alice_actor) == alice_ctx
                assert team_a1.id in alice_ctx.direct_org_ids
                assert dept_a.id in alice_ctx.ancestor_org_ids
                tuples = build_principal_tuples(alice_ctx)
                assert (GranteeType.ORG_SUBTREE.value, str(dept_a.id)) in tuples

                # Alice 通过 org_subtree 拥有 101 (manage)，通过 platform_all 拥有 102 (use)，未带 space_id 不拥有 103
                auth_ids = set((await db.scalars(authorized_resource_ids_subquery(alice_ctx, ResourceType.SKILL))).all())
                assert auth_ids == {101, 102}
                assert await has_resource_grant(db, alice_ctx, ResourceType.SKILL, 101, min_access_level=GrantAccessLevel.MANAGE)
                assert not await has_resource_grant(db, alice_ctx, ResourceType.SKILL, 102, min_access_level=GrantAccessLevel.MANAGE)

                # 带上 space_id 后可访问 103
                alice_space_ctx = GrantPrincipalContext(
                    tenant_id=alice_ctx.tenant_id,
                    user_id=alice_ctx.user_id,
                    direct_org_ids=alice_ctx.direct_org_ids,
                    ancestor_org_ids=alice_ctx.ancestor_org_ids,
                    role_ids=alice_ctx.role_ids,
                    space_id="space-uuid-1",
                )
                effective_103 = await load_effective_grants(db, alice_space_ctx, ResourceType.SKILL, [103])
                assert len(effective_103) == 1
                assert effective_103[0].grantee_type == GranteeType.COLLAB_SPACE.value

                # Dave 不在 dept_a 子树下，只能看到 102
                dave_ctx = await resolve_principal_context(db, tenant_id=tenant.id, user_id=dave.id)
                dave_ids = set((await db.scalars(authorized_resource_ids_subquery(dave_ctx, ResourceType.SKILL))).all())
                assert dave_ids == {102}

                # 4. compute_share_scopes
                scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=[101, 102, 103, 104])
                assert scopes[101] == ("private", "org")
                assert scopes[102] == ("public", "platform")
                assert scopes[103] == ("private", "space")
                assert scopes[104] == ("private", "private")

                # 5. revoke_resource_grant & revoke_all_grants_for_resource
                assert await revoke_resource_grant(db, grant_id=g1.id, actor_id=admin.id) is True
                assert len(revoked_events) == 1
                assert revoked_events[0] == (tenant.id, "skill", "101", "org_subtree", str(dept_a.id))
                assert await list_resource_grants(db, resource_type=ResourceType.SKILL, resource_id=101) == []

                count = await revoke_all_grants_for_resource(db, resource_type=ResourceType.SKILL, resource_id=102)
                assert count == 1
                await db.commit()


@pytest.mark.anyio
async def test_sync_tenant_visibility_grant_policy_gate(tmp_path: Path) -> None:
    async with _unit_db(tmp_path, "visibility-gate.db") as session_factory:
        async with session_factory() as db:
            env = await _seed_org_and_users(db)
            tenant = env["tenant"]
            admin = env["admin"]
            alice = env["alice"]

            with system_cross_tenant_scope("update_policy"):
                await update_tenant(
                    db,
                    tenant_id=tenant.id,
                    actor_id=admin.id,
                    body=TenantUpdateIn(
                        governance_policy={
                            "require_approval_for_tenant_publish": False,
                            "require_approval_for_script_skills": True,
                        }
                    ),
                    expected_version=tenant.version,
                )

            with tenant_scope(tenant.id):
                alice_actor = await build_actor_context(db, alice, tenant.id, "sid-alice")
                admin_actor = await build_actor_context(db, admin, tenant.id, "sid-admin")

                # 普通用户发布含脚本技能 -> 403 APPROVAL_REQUIRED
                with pytest.raises(CustomException) as exc:
                    await sync_tenant_visibility_grant(
                        db,
                        tenant_id=tenant.id,
                        resource_type=ResourceType.SKILL,
                        resource_id=50,
                        visibility=Visibility.PUBLIC,
                        actor=alice_actor,
                        has_scripts=True,
                    )
                assert exc.value.status_code == 403
                assert exc.value.error_code == "APPROVAL_REQUIRED"

                # 无脚本技能允许直接发布至租户
                await sync_tenant_visibility_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=50,
                    visibility=Visibility.PUBLIC,
                    actor=alice_actor,
                    has_scripts=False,
                )
                grants = await list_resource_grants(db, resource_type=ResourceType.SKILL, resource_id=50)
                assert len(grants) == 1
                assert grants[0].grantee_type == GranteeType.TENANT.value

                # 平台/租户管理员可直发含脚本技能
                await sync_tenant_visibility_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=51,
                    visibility=Visibility.PUBLIC,
                    actor=admin_actor,
                    has_scripts=True,
                )
                assert len(await list_resource_grants(db, resource_type=ResourceType.SKILL, resource_id=51)) == 1

                # 切回 private -> 自动撤销租户级授权
                await sync_tenant_visibility_grant(
                    db,
                    tenant_id=tenant.id,
                    resource_type=ResourceType.SKILL,
                    resource_id=50,
                    visibility=Visibility.PRIVATE,
                    actor=alice_actor,
                )
                assert await list_resource_grants(db, resource_type=ResourceType.SKILL, resource_id=50) == []


@pytest.mark.anyio
async def test_approval_ticket_lca_bubbling_hollow_org_and_sod(tmp_path: Path) -> None:
    async with _unit_db(tmp_path, "approvals-lca.db") as session_factory:
        async with session_factory() as db:
            env = await _seed_org_and_users(db)
            tenant = env["tenant"]
            root_org = env["root_org"]
            dept_a = env["dept_a"]
            team_a1 = env["team_a1"]
            team_a2 = env["team_a2"]
            dept_b = env["dept_b"]
            admin = env["admin"]
            alice = env["alice"]
            bob = env["bob"]
            carol = env["carol"]
            dave = env["dave"]

            webhook_events: list[tuple[str, dict[str, Any]]] = []

            async def _webhook(event_type: str, payload: dict[str, Any]) -> None:
                webhook_events.append((event_type, payload))

            register_approval_webhook_listener("test_oa", _webhook)

            with tenant_scope(tenant.id):
                alice_actor = await build_actor_context(db, alice, tenant.id, "sid-a")
                bob_actor = await build_actor_context(db, bob, tenant.id, "sid-b")
                carol_actor = await build_actor_context(db, carol, tenant.id, "sid-c")
                dave_actor = await build_actor_context(db, dave, tenant.id, "sid-d")
                admin_actor = await build_actor_context(db, admin, tenant.id, "sid-adm")

                # 场景 1：Alice(team_a1) 发布 Skill(v3) 给同部门兄弟组 team_a2 -> LCA=dept_a -> 链 [team_a1(bob), dept_a(carol)]
                t1 = await create_approval_ticket(
                    db,
                    actor=alice_actor,
                    ticket_kind=ApprovalTicketKind.SKILL_PUBLISH,
                    resource_type=ResourceType.SKILL,
                    resource_id=201,
                    resource_version=3,
                    requested_grant_payload={
                        "grantee_type": GranteeType.ORG_UNIT.value,
                        "grantee_id": str(team_a2.id),
                        "access_level": GrantAccessLevel.USE.value,
                    },
                    reason="分享给前端体验组",
                    external_oa_ref="OA-1001",
                )
                assert [s["org_unit_id"] for s in t1.approval_chain] == [team_a1.id, dept_a.id]
                assert t1.current_step_index == 0
                assert t1.current_approver_org_id == team_a1.id

                # 申请人自审 -> 409 SELF_APPROVAL_FORBIDDEN
                with pytest.raises(CustomException) as exc_self:
                    await approve_ticket(db, actor=alice_actor, ticket_id=t1.id, expected_version=t1.version)
                assert exc_self.value.status_code == 409
                assert exc_self.value.error_code == "SELF_APPROVAL_FORBIDDEN"

                # 无关部门 Dave 无权审批 -> 403
                with pytest.raises(CustomException) as exc_forb:
                    await approve_ticket(db, actor=dave_actor, ticket_id=t1.id, expected_version=t1.version)
                assert exc_forb.value.status_code == 403

                # Bob 审批第一步 -> 流转到 dept_a(carol)
                t1_step1 = await approve_ticket(
                    db, actor=bob_actor, ticket_id=t1.id, expected_version=t1.version, comment="组内通过"
                )
                assert t1_step1.state == ApprovalTicketState.PENDING.value
                assert t1_step1.current_step_index == 1
                assert t1_step1.current_approver_org_id == dept_a.id

                # 乐观锁冲突 -> 412
                with pytest.raises(CustomException) as exc_etag:
                    await approve_ticket(db, actor=carol_actor, ticket_id=t1.id, expected_version=1)
                assert exc_etag.value.status_code == 412

                # Carol 终审通过 -> 自动写入 ResourceGrant 且锚定 max_approved_version=3 + 触发 OA Webhook
                t1_done = await approve_ticket(
                    db, actor=carol_actor, ticket_id=t1.id, expected_version=t1_step1.version, comment="部门通过"
                )
                assert t1_done.state == ApprovalTicketState.APPROVED.value
                assert t1_done.decided_at is not None

                grants_201 = await list_resource_grants(db, resource_type=ResourceType.SKILL, resource_id=201)
                assert len(grants_201) == 1
                assert grants_201[0].source_ticket_id == t1.id
                assert grants_201[0].policy_payload.get("max_approved_version") == 3
                assert any(evt == "approval_ticket.approved" and pl["ticket_id"] == t1.id for evt, pl in webhook_events)

                # 场景 2：SoD 反自审跳过：Bob 是 team_a1 唯一审批人，发起发布至 dept_a -> team_a1 标 skipped_self 并上浮至 dept_a(carol)
                t2 = await create_approval_ticket(
                    db,
                    actor=bob_actor,
                    ticket_kind=ApprovalTicketKind.AGENT_PUBLISH,
                    resource_type=ResourceType.AGENT,
                    resource_id=301,
                    requested_grant_payload={
                        "grantee_type": GranteeType.ORG_SUBTREE.value,
                        "grantee_id": str(dept_a.id),
                    },
                )
                assert t2.approval_chain[0]["org_unit_id"] == team_a1.id
                assert t2.approval_chain[0]["status"] == "skipped_self"
                assert t2.approval_chain[1]["org_unit_id"] == dept_a.id
                assert t2.approval_chain[1]["status"] == "pending"
                assert t2.current_step_index == 1
                assert t2.current_approver_org_id == dept_a.id

                # 场景 3：空心组织上浮：team_a2 无审批人，建一个成员在 team_a2 发起 tenant 发布 -> 跳过空心 team_a2，上浮至 dept_a -> root_org
                await set_member_org_affiliations(
                    db,
                    tenant_id=tenant.id,
                    user_id=alice.id,
                    actor_id=admin.id,
                    body=MemberOrgAffiliationsSetIn(
                        affiliations=[MemberOrgAffiliationItemIn(org_unit_id=team_a2.id, is_primary=True)]
                    ),
                )
                alice_a2_actor = await build_actor_context(db, alice, tenant.id, "sid-a2")
                t3 = await create_approval_ticket(
                    db,
                    actor=alice_a2_actor,
                    ticket_kind=ApprovalTicketKind.MCP_PUBLISH,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=401,
                    requested_grant_payload={
                        "grantee_type": GranteeType.TENANT.value,
                        "grantee_id": str(tenant.id),
                    },
                )
                assert [s["org_unit_id"] for s in t3.approval_chain] == [dept_a.id, root_org.id]
                assert t3.approval_chain[0]["escalated_from_org_id"] == team_a2.id

                # 场景 4：入站访问申请（mcp_access_request）两步链 [requester_org(上浮到 dept_a), target_org(dept_b)]
                t4 = await create_approval_ticket(
                    db,
                    actor=alice_a2_actor,
                    ticket_kind=ApprovalTicketKind.MCP_ACCESS_REQUEST,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=402,
                    target_org_id=dept_b.id,
                    requested_grant_payload={
                        "grantee_type": GranteeType.USER.value,
                        "grantee_id": str(alice.id),
                    },
                )
                assert [s["org_unit_id"] for s in t4.approval_chain] == [dept_a.id, dept_b.id]

                # 驳回 t4
                t4_rej = await reject_ticket(db, actor=carol_actor, ticket_id=t4.id, expected_version=t4.version, comment="暂不批准")
                assert t4_rej.state == ApprovalTicketState.REJECTED.value

                # 撤回 t3
                t3_can = await cancel_ticket(db, actor=alice_a2_actor, ticket_id=t3.id, expected_version=t3.version)
                assert t3_can.state == ApprovalTicketState.CANCELLED.value

                # 场景 5：根组织唯一审批人就是申请人本人 -> 409 NO_APPROVER_AVAILABLE
                with pytest.raises(CustomException) as exc_no_approver:
                    await create_approval_ticket(
                        db,
                        actor=admin_actor,
                        ticket_kind=ApprovalTicketKind.SKILL_PUBLISH,
                        resource_type=ResourceType.SKILL,
                        resource_id=209,
                        requested_grant_payload={
                            "grantee_type": GranteeType.TENANT.value,
                            "grantee_id": str(tenant.id),
                        },
                    )
                assert exc_no_approver.value.status_code == 409
                assert exc_no_approver.value.error_code == "NO_APPROVER_AVAILABLE"

                # 核对 pending_my_review 列表（Carol 应看到 t2）
                pending_for_carol, total_carol = await list_approval_tickets(
                    db, actor=carol_actor, scope="pending_my_review"
                )
                assert total_carol == 1
                assert pending_for_carol[0].id == t2.id

                # 核对审计日志已落盘
                audit_actions = set(
                    (
                        await db.scalars(
                            select(AuditEvent.action).where(AuditEvent.resource_type == "approval_ticket")
                        )
                    ).all()
                )
                expected_actions = {
                    "approval_ticket.created",
                    "approval_ticket.step_approved",
                    "approval_ticket.approved",
                    "approval_ticket.rejected",
                    "approval_ticket.cancelled",
                }
                assert expected_actions.issubset(audit_actions)


@pytest.mark.anyio
async def test_governance_v2_api_end_to_end(tmp_path: Path) -> None:
    async with _unit_db(tmp_path, "governance-api.db") as session_factory:
        async with session_factory() as db:
            env = await _seed_org_and_users(db)
            tenant = env["tenant"]
            team_a1 = env["team_a1"]
            team_a2 = env["team_a2"]
            dept_a = env["dept_a"]

            with system_cross_tenant_scope("login_unit"):
                admin_tok = (await login_token_pair(db, identifier="admin", password="AdminPassword123", client_ip="127.0.0.1")).access_token
                alice_tok = (await login_token_pair(db, identifier="alice", password="AlicePassword123", client_ip="127.0.0.1")).access_token
                bob_tok = (await login_token_pair(db, identifier="bob", password="BobPassword12345", client_ip="127.0.0.1")).access_token
                carol_tok = (await login_token_pair(db, identifier="carol", password="CarolPassword123", client_ip="127.0.0.1")).access_token

        admin_headers = {"Authorization": f"Bearer {admin_tok}"}
        alice_headers = {"Authorization": f"Bearer {alice_tok}"}
        bob_headers = {"Authorization": f"Bearer {bob_tok}"}
        carol_headers = {"Authorization": f"Bearer {carol_tok}"}

        async with _unit_client(session_factory) as client:
            # 1. Admin upsert grant
            r_up = await client.post(
                "/api/v2/governance/grants/upsert",
                headers=admin_headers,
                json={
                    "resource_type": "skill",
                    "resource_id": 77,
                    "grantee_type": "org_subtree",
                    "grantee_id": str(dept_a.id),
                    "access_level": "use",
                    "policy_payload": {"max_approved_version": 2},
                },
            )
            assert r_up.status_code == 200, r_up.text
            grant_data = r_up.json()
            assert grant_data["resource_id"] == 77
            assert r_up.headers.get("ETag") == '"v1"'

            # 2. List grants
            r_list = await client.get(
                "/api/v2/governance/grants",
                headers=admin_headers,
                params={"resource_type": "skill", "resource_id": 77},
            )
            assert r_list.status_code == 200
            assert len(r_list.json()) == 1

            # 3. Revoke grant
            r_rev = await client.post(
                f"/api/v2/governance/grants/{grant_data['id']}/revoke",
                headers={**admin_headers, "If-Match": '"v1"'},
            )
            assert r_rev.status_code == 204

            # 4. Alice creates approval ticket via HTTP API
            r_create = await client.post(
                "/api/v2/governance/approval-tickets",
                headers=alice_headers,
                json={
                    "ticket_kind": "skill_publish",
                    "resource_type": "skill",
                    "resource_id": 88,
                    "resource_version": 4,
                    "requested_grant_payload": {
                        "grantee_type": "org_unit",
                        "grantee_id": str(team_a2.id),
                        "access_level": "use",
                    },
                    "reason": "API 端到端测试发布",
                },
            )
            assert r_create.status_code == 201, r_create.text
            ticket = r_create.json()
            ticket_id = ticket["id"]
            assert ticket["current_approver_org_id"] == team_a1.id
            assert r_create.headers.get("ETag") == '"v1"'

            # 5. Alice queries scope=mine; Bob queries scope=pending_my_review
            r_mine = await client.get(
                "/api/v2/governance/approval-tickets",
                headers=alice_headers,
                params={"scope": "mine"},
            )
            assert r_mine.status_code == 200
            assert r_mine.json()["total"] == 1

            r_bob_pending = await client.get(
                "/api/v2/governance/approval-tickets",
                headers=bob_headers,
                params={"scope": "pending_my_review"},
            )
            assert r_bob_pending.status_code == 200
            assert r_bob_pending.json()["total"] == 1
            assert r_bob_pending.json()["items"][0]["id"] == ticket_id

            # 6. Bob approves step 0 -> Carol approves step 1 -> grant created
            r_app1 = await client.post(
                f"/api/v2/governance/approval-tickets/{ticket_id}/approve",
                headers={**bob_headers, "If-Match": '"v1"'},
                json={"comment": "Bob 同意"},
            )
            assert r_app1.status_code == 200, r_app1.text
            assert r_app1.json()["state"] == "pending"
            assert r_app1.headers.get("ETag") == '"v2"'

            r_app2 = await client.post(
                f"/api/v2/governance/approval-tickets/{ticket_id}/approve",
                headers={**carol_headers, "If-Match": '"v2"'},
                json={"comment": "Carol 终审同意"},
            )
            assert r_app2.status_code == 200, r_app2.text
            assert r_app2.json()["state"] == "approved"

            # 7. Get ticket detail
            r_detail = await client.get(
                f"/api/v2/governance/approval-tickets/{ticket_id}",
                headers=alice_headers,
            )
            assert r_detail.status_code == 200
            assert r_detail.json()["state"] == "approved"

            # 8. Verify grant landed with max_approved_version=4 and source_ticket_id
            r_grants_88 = await client.get(
                "/api/v2/governance/grants",
                headers=admin_headers,
                params={"resource_type": "skill", "resource_id": 88},
            )
            assert r_grants_88.status_code == 200
            items_88 = r_grants_88.json()
            assert len(items_88) == 1
            assert items_88[0]["source_ticket_id"] == ticket_id
            assert items_88[0]["policy_payload"]["max_approved_version"] == 4
            assert items_88[0]["tenant_id"] == tenant.id
