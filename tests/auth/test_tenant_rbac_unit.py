# -*- coding: utf-8 -*-
"""Wave 1 Slice A 单元测试：多租户作用域、组织树边界、RBAC 子树权限与成员停用钩子。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import jwt
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import (
    BuiltinRoleCode,
    OrgSyncMode,
    OrgUnitKind,
    PermissionCode,
    RoleSubjectType,
    TenantMemberStatus,
)
from app.core.security import (
    build_actor_context,
    is_active_tenant_member,
)
from app.core.tenant import (
    TenantScopeMode,
    TenantScopeRequiredError,
    get_tenant_scope,
    require_current_tenant_id,
    system_cross_tenant_scope,
    tenant_scope,
    unset_tenant_scope,
)
from app.models.auth import Admin, AuthSession
from app.models.governance import Role
from app.models.tenant import OrgUnit, Tenant, TenantMember
from app.schemas.auth import SetupAdminIn, UserCreateIn
from app.schemas.tenant import (
    MemberOrgAffiliationItemIn,
    MemberOrgAffiliationsSetIn,
    OrgUnitCreateIn,
    OrgUnitUpdateIn,
    RoleBindingCreateIn,
    RoleCreateIn,
    TenantCreateIn,
    TenantMemberUpdateIn,
    TenantUpdateIn,
)
from app.services.auth.hooks import (
    clear_auth_hooks,
    register_member_lifecycle_listener,
)
from app.services.auth.identity import (
    bootstrap_first_admin,
    create_managed_user,
    login_token_pair,
)
from app.services.auth.rbac import (
    create_role,
    create_role_binding,
    delete_role,
    ensure_builtin_roles,
)
from app.services.auth.tenants import (
    _allocate_auto_org_code,
    _lock_org_tree,
    create_org_unit,
    create_tenant,
    ensure_default_tenant,
    set_member_org_affiliations,
    update_org_unit,
    update_tenant,
    update_tenant_member,
)
from tests.support.v2 import create_test_sqlite_engine


@asynccontextmanager
async def _unit_db(tmp_path: Path, name: str = "tenant-rbac.db") -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_test_sqlite_engine(tmp_path / name)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        yield session_factory
    finally:
        await engine.dispose()


def test_tenant_scope_context_manager_and_validation() -> None:
    with unset_tenant_scope():
        assert get_tenant_scope().mode == TenantScopeMode.UNSET
        with pytest.raises(TenantScopeRequiredError):
            require_current_tenant_id()

        with pytest.raises(ValueError):
            with tenant_scope(0):
                pass
        with pytest.raises(ValueError):
            with tenant_scope(-3):
                pass
        with pytest.raises(ValueError):
            with tenant_scope(True):  # type: ignore[arg-type]
                pass
        with pytest.raises(ValueError):
            with system_cross_tenant_scope("   "):
                pass

        with tenant_scope(7) as st:
            assert st.mode == TenantScopeMode.TENANT
            assert require_current_tenant_id() == 7
            with system_cross_tenant_scope("worker_poll") as cross:
                assert cross.mode == TenantScopeMode.SYSTEM_CROSS_TENANT
                assert cross.reason == "worker_poll"
                with pytest.raises(TenantScopeRequiredError):
                    require_current_tenant_id()
                with unset_tenant_scope() as cleared:
                    assert cleared.mode == TenantScopeMode.UNSET
            assert require_current_tenant_id() == 7

        assert get_tenant_scope().mode == TenantScopeMode.UNSET


@pytest.mark.anyio
async def test_bootstrap_idempotency_and_default_enrollment(tmp_path: Path) -> None:
    async with _unit_db(tmp_path, "bootstrap.db") as sf:
        async with sf() as db:
            t1, r1 = await ensure_default_tenant(db)
            t2, r2 = await ensure_default_tenant(db)
            assert t1.id == 1 and t2.id == 1 and t1.slug == "default"
            assert r1.id == 1 and r2.id == 1 and r1.path == "/1/" and r1.depth == 1

            roles_a = await ensure_builtin_roles(db)
            roles_b = await ensure_builtin_roles(db)
            assert set(roles_a.keys()) == {c.value for c in BuiltinRoleCode}
            assert {k: v.id for k, v in roles_a.items()} == {k: v.id for k, v in roles_b.items()}
            assert all(r.tenant_id is None and r.is_builtin for r in roles_a.values())
            await db.commit()

        async with sf() as db:
            admin_out = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="rootadmin", password="RootPassword123!", mail="root@example.com", nickname="超管"),
            )
            admin = await db.get(Admin, admin_out.id)
            assert admin is not None and admin.is_platform_admin

            user_out = await create_managed_user(
                db,
                actor=admin,
                body=UserCreateIn(username="alice", password="AlicePassword123!", nickname="爱丽丝", role=UserRole.USER),
            )
            assert await is_active_tenant_member(db, 1, admin_out.id)
            assert await is_active_tenant_member(db, 1, user_out.id)

            alice = await db.get(Admin, user_out.id)
            assert alice is not None
            ctx = await build_actor_context(db, alice, 1, "sess-1")
            assert ctx.tenant_id == 1
            assert ctx.primary_org_id == 1
            assert ctx.primary_org_code == "root"
            assert PermissionCode.AGENT_CREATE.value in ctx.permissions
            assert PermissionCode.ORG_MANAGE.value not in ctx.permissions


@pytest.mark.anyio
async def test_org_tree_depth_limit_and_external_readonly_guard(tmp_path: Path) -> None:
    async with _unit_db(tmp_path, "org-tree.db") as sf:
        async with sf() as db:
            admin_out = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="orgadmin", password="OrgPassword123!", nickname="组织管理员"),
            )
            admin_id = admin_out.id

            # Max depth 12 enforcement (root is depth 1)
            parent_id = 1
            for idx in range(2, 13):
                node = await create_org_unit(
                    db,
                    tenant_id=1,
                    actor_id=admin_id,
                    body=OrgUnitCreateIn(parent_id=parent_id, name=f"层级{idx}"),
                )
                assert node.code == f"ORG-{node.id:06d}"
                assert node.depth == idx
                parent_id = node.id

            with pytest.raises(CustomException) as exc_depth:
                await create_org_unit(
                    db,
                    tenant_id=1,
                    actor_id=admin_id,
                    body=OrgUnitCreateIn(parent_id=parent_id, name="超深层"),
                )
            assert exc_depth.value.error_code == "ORG_DEPTH_LIMIT_EXCEEDED"

            # external_readonly blocks local org creation
            t_row = await db.get(Tenant, 1)
            assert t_row is not None
            await update_tenant(
                db,
                tenant_id=1,
                actor_id=admin_id,
                body=TenantUpdateIn(org_sync_mode=OrgSyncMode.EXTERNAL_READONLY),
                expected_version=t_row.version,
            )
            with pytest.raises(CustomException) as exc_ro:
                await create_org_unit(
                    db,
                    tenant_id=1,
                    actor_id=admin_id,
                    body=OrgUnitCreateIn(parent_id=1, name="只读拦截"),
                )
            assert exc_ro.value.error_code == "ORG_EXTERNAL_READONLY"


@pytest.mark.anyio
async def test_rbac_subtree_scoped_permissions_and_member_deactivation_hooks(tmp_path: Path) -> None:
    import app.services.auth.hooks as _auth_hooks

    saved_events = dict(_auth_hooks._member_event_listeners)
    saved_deact = dict(_auth_hooks._member_deactivated_callbacks)
    saved_org = dict(_auth_hooks._member_org_changed_callbacks)
    clear_auth_hooks()
    events: list[tuple[str, int, int]] = []
    deactivated_3arg: list[tuple[int, int]] = []

    async def _on_event(db: AsyncSession, tenant_id: int, user_id: int, event: str) -> None:
        events.append((event, tenant_id, user_id))

    async def _on_deactivated_3arg(db: AsyncSession, tenant_id: int, user_id: int) -> None:
        deactivated_3arg.append((tenant_id, user_id))

    register_member_lifecycle_listener("test_observer", _on_event)
    register_member_lifecycle_listener("test_3arg", _on_deactivated_3arg)
    try:
        async with _unit_db(tmp_path, "rbac-hooks.db") as sf:
            async with sf() as db:
                admin_out = await bootstrap_first_admin(
                    db,
                    SetupAdminIn(username="secadmin", password="SecPassword123!", nickname="超管"),
                )
                admin = await db.get(Admin, admin_out.id)
                assert admin is not None
                bob_out = await create_managed_user(
                    db,
                    actor=admin,
                    body=UserCreateIn(username="bob", password="BobPassword123!", nickname="鲍勃", role=UserRole.USER),
                )

                dept = await create_org_unit(
                    db,
                    tenant_id=1,
                    actor_id=admin.id,
                    body=OrgUnitCreateIn(parent_id=1, name="安全部"),
                )
                team = await create_org_unit(
                    db,
                    tenant_id=1,
                    actor_id=admin.id,
                    body=OrgUnitCreateIn(parent_id=dept.id, name="安全一组"),
                )
                other = await create_org_unit(
                    db,
                    tenant_id=1,
                    actor_id=admin.id,
                    body=OrgUnitCreateIn(parent_id=1, name="市场部"),
                )

                # Reject 0 or 2 primary orgs
                with pytest.raises(CustomException) as exc_prim:
                    await set_member_org_affiliations(
                        db,
                        tenant_id=1,
                        user_id=bob_out.id,
                        actor_id=admin.id,
                        body=MemberOrgAffiliationsSetIn(
                            affiliations=[
                                MemberOrgAffiliationItemIn(org_unit_id=dept.id, is_primary=True),
                                MemberOrgAffiliationItemIn(org_unit_id=team.id, is_primary=True),
                            ]
                        ),
                    )
                assert exc_prim.value.status_code == 422

                # Assign bob to team (primary)
                await set_member_org_affiliations(
                    db,
                    tenant_id=1,
                    user_id=bob_out.id,
                    actor_id=admin.id,
                    body=MemberOrgAffiliationsSetIn(
                        affiliations=[MemberOrgAffiliationItemIn(org_unit_id=team.id, is_primary=True)]
                    ),
                )
                assert ("org_changed", 1, bob_out.id) in events

                # Create custom role with approval:review & bind to org_subtree(dept) scoped to dept
                custom_role = await create_role(
                    db,
                    tenant_id=1,
                    actor_id=admin.id,
                    body=RoleCreateIn(
                        code="dept_reviewer",
                        name="部门审批人",
                        permissions=[PermissionCode.APPROVAL_REVIEW],
                    ),
                )
                await create_role_binding(
                    db,
                    tenant_id=1,
                    actor_id=admin.id,
                    body=RoleBindingCreateIn(
                        role_id=custom_role.id,
                        subject_type=RoleSubjectType.ORG_SUBTREE,
                        subject_id=dept.id,
                        scope_org_unit_id=dept.id,
                    ),
                )

                # Builtin role cannot be deleted
                builtin_role = await db.scalar(select(Role).where(Role.code == BuiltinRoleCode.MEMBER.value))
                assert builtin_role is not None
                with pytest.raises(CustomException) as exc_bi:
                    await delete_role(
                        db,
                        tenant_id=1,
                        role_id=builtin_role.id,
                        actor_id=admin.id,
                        expected_version=builtin_role.version,
                    )
                assert exc_bi.value.error_code == "BUILTIN_ROLE_IMMUTABLE"

                bob = await db.get(Admin, bob_out.id)
                assert bob is not None
                ctx = await build_actor_context(db, bob, 1, "sess-bob")
                assert team.id in ctx.direct_org_ids
                assert dept.id in ctx.ancestor_org_ids
                assert not ctx.has_permission(PermissionCode.APPROVAL_REVIEW)  # not tenant-wide
                assert ctx.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=team.path)
                assert not ctx.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=other.path)

                # Login bob -> suspend bob in tenant 1 -> session revoked & hook called
                tok = await login_token_pair(db, identifier="bob", password="BobPassword123!", client_ip="127.0.0.1")
                payload = jwt.decode(tok.access_token, get_config().SECRET_KEY, algorithms=["HS256"])
                sid = payload["sid"]

                bob_member = await db.scalar(
                    select(TenantMember).where(TenantMember.tenant_id == 1, TenantMember.user_id == bob.id)
                )
                assert bob_member is not None
                await update_tenant_member(
                    db,
                    tenant_id=1,
                    user_id=bob.id,
                    actor_id=admin.id,
                    body=TenantMemberUpdateIn(member_status=TenantMemberStatus.SUSPENDED),
                    expected_version=bob_member.version,
                )
                assert ("deactivated", 1, bob.id) in events
                assert deactivated_3arg == [(1, bob.id)]
                assert not await is_active_tenant_member(db, 1, bob.id)

                sess = await db.get(AuthSession, sid)
                assert sess is not None and sess.revoked_at is not None
    finally:
        clear_auth_hooks()
        _auth_hooks._member_event_listeners.update(saved_events)
        _auth_hooks._member_deactivated_callbacks.update(saved_deact)
        _auth_hooks._member_org_changed_callbacks.update(saved_org)


@pytest.mark.anyio
async def test_lock_org_tree_postgresql_passes_string_lock_key_for_asyncpg(tmp_path: Path) -> None:
    """回归：PostgreSQL + asyncpg 下 _lock_org_tree 必须使用 get_bind() 并传入 str 参数，避免 expected str, got int。"""
    executed: list[tuple[str, dict[str, Any]]] = []

    class _FakePgSession:
        bind = None  # 模拟连接级绑定场景，确保使用 get_bind() 而非 db.bind

        def get_bind(self) -> Any:
            return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

        async def execute(self, clause: Any, params: dict[str, Any]) -> None:
            executed.append((str(clause), params))

    await _lock_org_tree(cast(AsyncSession, _FakePgSession()), 1)
    assert len(executed) == 1
    sql_text, params = executed[0]
    assert "pg_advisory_xact_lock(hashtext(:lock_key))" in sql_text
    assert "CAST(" not in sql_text
    assert params == {"lock_key": "org_tree:1"}
    assert all(isinstance(v, str) for v in params.values())

    async with _unit_db(tmp_path, "org-update-unit.db") as sf:
        async with sf() as db:
            admin = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="orgupd", password="OrgUpdPassword123!", nickname="组织管理员"),
            )
            created = await create_org_unit(
                db,
                tenant_id=1,
                actor_id=admin.id,
                body=OrgUnitCreateIn(parent_id=1, name="运维部", unit_kind=OrgUnitKind.DEPARTMENT),
            )
            assert created.code == f"ORG-{created.id:06d}"
            updated = await update_org_unit(
                db,
                tenant_id=1,
                org_unit_id=created.id,
                actor_id=admin.id,
                body=OrgUnitUpdateIn(name="平台运维中心", unit_kind=OrgUnitKind.TEAM),
                expected_version=created.version,
            )
            assert updated.code == created.code
            assert updated.name == "平台运维中心"
            assert updated.unit_kind == OrgUnitKind.TEAM
            assert updated.version == created.version + 1

            # 碰撞回退：若同租户已存在占用 ORG-{id:06d} 的外部组织，自动追加短后缀避让
            with tenant_scope(1):
                fallback_code = await _allocate_auto_org_code(db, tenant_id=1, org_id=created.id + 999)
                assert fallback_code == f"ORG-{created.id + 999:06d}"
                collided = await _allocate_auto_org_code(db, tenant_id=1, org_id=created.id)
                assert collided == f"ORG-{created.id:06d}"
                occupier = OrgUnit(
                    tenant_id=1,
                    parent_id=1,
                    code=f"ORG-{created.id + 500:06d}",
                    name="外部占用组织",
                    unit_kind=OrgUnitKind.DEPARTMENT.value,
                    path="/1/999/",
                    depth=2,
                    sort_order=0,
                    version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(occupier)
                await db.flush()
                resolved = await _allocate_auto_org_code(db, tenant_id=1, org_id=created.id + 500)
                assert resolved.startswith(f"ORG-{created.id + 500:06d}-")
                assert resolved != occupier.code

            # 新建租户时默认根组织也自动生成 ORG-xxxxxx 编码
            new_tenant = await create_tenant(
                db,
                actor_id=admin.id,
                body=TenantCreateIn(slug="auto-root-org", name="自动编码集团", root_org_name="自动总部"),
            )
            with tenant_scope(new_tenant.id):
                new_root = await db.scalar(
                    select(OrgUnit).where(
                        OrgUnit.tenant_id == new_tenant.id,
                        OrgUnit.parent_id.is_(None),
                        OrgUnit.is_deleted == 0,
                    )
                )
                assert new_root is not None
                assert new_root.code == f"ORG-{new_root.id:06d}"
