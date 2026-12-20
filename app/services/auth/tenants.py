# -*- coding: utf-8 -*-
"""多租户管理、组织架构树、租户成员与组织归属领域服务。"""

from collections.abc import Sequence
from uuid import uuid4

from sqlalchemy import func, or_, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import (
    BuiltinRoleCode,
    OrgSyncMode,
    OrgUnitKind,
    PermissionCode,
    RoleSubjectType,
    TenantKind,
    TenantMemberStatus,
)
from app.core.security import RequestActorContext, utc_now
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.auth import Admin, AuditEvent, AuthSession
from app.models.base import shanghai_now
from app.models.governance import Role, RoleBinding
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember
from app.schemas.tenant import (
    ExternalOrgSyncIn,
    ExternalOrgSyncOut,
    ExternalOrgSyncUnitIn,
    MemberOrgAffiliationOut,
    MemberOrgAffiliationsSetIn,
    OrgUnitCreateIn,
    OrgUnitOut,
    OrgUnitUpdateIn,
    TenantCreateIn,
    TenantMemberAddIn,
    TenantMemberOut,
    TenantMemberPageOut,
    TenantMemberUpdateIn,
    TenantOut,
    TenantPageOut,
    TenantUpdateIn,
)
from app.services.auth.hooks import notify_member_deactivated, notify_member_org_changed
from app.services.auth.rbac import ensure_builtin_roles, ensure_user_role_binding

MAX_ORG_DEPTH = 12


def _record_tenant_audit(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    actor_id: int | None,
    target_id: int | None = None,
    action: str,
    resource_type: str,
    resource_id: str,
    details: dict | None = None,
) -> None:
    db.add(
        AuditEvent(
            tenant_id=tenant_id,
            actor_id=actor_id,
            target_id=target_id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            details=details,
        )
    )


async def _lock_org_tree(db: AsyncSession, tenant_id: int) -> None:
    """在 PostgreSQL 下通过事务级 advisory lock 串行化同一租户的组织树写操作。"""
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
            {"lock_key": f"org_tree:{int(tenant_id)}"},
        )


def _pending_org_code() -> str:
    """落库 flush 分配主键前的临时占位编码，避免唯一索引冲突。"""
    return f"__pending_{uuid4().hex[:16]}"


async def _allocate_auto_org_code(db: AsyncSession, *, tenant_id: int, org_id: int) -> str:
    """生成租户内唯一且与层级解耦的稳定组织编码（默认 ORG-000001；若被外部同步占用则追加短后缀）。"""
    candidate = f"ORG-{org_id:06d}"
    for _ in range(8):
        conflict = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.code == candidate,
                OrgUnit.id != org_id,
                OrgUnit.is_deleted == 0,
            )
        )
        if conflict is None:
            return candidate
        candidate = f"ORG-{org_id:06d}-{uuid4().hex[:4].upper()}"
    return f"ORG-{org_id:06d}-{uuid4().hex[:8].upper()}"


async def _require_local_org_mode(db: AsyncSession, tenant_id: int) -> Tenant:
    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if tenant is None:
        raise CustomException(status_code=404, error_code="TENANT_NOT_FOUND", detail="租户不存在")
    if tenant.org_sync_mode == OrgSyncMode.EXTERNAL_READONLY.value:
        raise CustomException(
            status_code=409,
            error_code="ORG_EXTERNAL_READONLY",
            detail="当前租户组织架构由外部目录只读同步，禁止本地手工修改",
        )
    return tenant


async def ensure_default_tenant(db: AsyncSession) -> tuple[Tenant, OrgUnit]:
    """幂等确保默认租户（id=1, slug='default'）及根组织单元（id=1, code='root', path='/1/'）存在。"""
    tenant = await db.get(Tenant, 1)
    if tenant is None:
        tenant = Tenant(
            id=1,
            slug="default",
            name="默认租户",
            kind=TenantKind.ENTERPRISE.value,
            org_sync_mode=OrgSyncMode.LOCAL.value,
            idp_config={},
            quota_policy={},
            governance_policy={},
            version=1,
            status=1,
            is_deleted=0,
        )
        db.add(tenant)
        await db.flush()

    root_org = await db.scalar(
        select(OrgUnit)
        .where(OrgUnit.tenant_id == tenant.id, OrgUnit.parent_id.is_(None), OrgUnit.is_deleted == 0)
        .order_by(OrgUnit.id.asc())
        .limit(1)
    )
    if root_org is None:
        root_org = OrgUnit(
            id=1,
            tenant_id=tenant.id,
            parent_id=None,
            code="root",
            name="总部",
            unit_kind=OrgUnitKind.COMPANY.value,
            path="/1/",
            depth=1,
            sort_order=0,
            version=1,
            status=1,
            is_deleted=0,
        )
        db.add(root_org)
        await db.flush()
    return tenant, root_org


async def enroll_tenant_member(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    employee_no: str | None = None,
    primary_org_unit_id: int | None = None,
    position_title: str | None = None,
    role_codes: Sequence[str] = (),
) -> TenantMember:
    """幂等将用户加入指定租户、绑定主组织与初始内置角色（不自动提交事务）。"""
    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user_id,
            TenantMember.is_deleted == 0,
        )
    )
    if member is None:
        member = TenantMember(
            tenant_id=tenant_id,
            user_id=user_id,
            employee_no=employee_no,
            member_status=TenantMemberStatus.ACTIVE.value,
            joined_at=shanghai_now(naive=True),
            version=1,
            status=1,
            is_deleted=0,
        )
        db.add(member)
        await db.flush()

    target_org_id = primary_org_unit_id
    if target_org_id is None:
        target_org_id = await db.scalar(
            select(OrgUnit.id)
            .where(OrgUnit.tenant_id == tenant_id, OrgUnit.parent_id.is_(None), OrgUnit.is_deleted == 0)
            .order_by(OrgUnit.id.asc())
            .limit(1)
        )
    if target_org_id is not None:
        has_primary = await db.scalar(
            select(MemberOrgAffiliation.id).where(
                MemberOrgAffiliation.tenant_id == tenant_id,
                MemberOrgAffiliation.user_id == user_id,
                MemberOrgAffiliation.is_primary.is_(True),
                MemberOrgAffiliation.is_deleted == 0,
            )
        )
        if has_primary is None:
            db.add(
                MemberOrgAffiliation(
                    tenant_id=tenant_id,
                    user_id=user_id,
                    org_unit_id=target_org_id,
                    is_primary=True,
                    position_title=position_title,
                    status=1,
                    is_deleted=0,
                )
            )
            await db.flush()

    if role_codes:
        builtin_map = await ensure_builtin_roles(db)
        for code in role_codes:
            role = builtin_map.get(code)
            if role is not None:
                await ensure_user_role_binding(db, tenant_id=tenant_id, user_id=user_id, role_id=role.id)

    return member


async def _handle_member_deactivated(db: AsyncSession, *, tenant_id: int, user_id: int) -> None:
    """成员停用或移出租户时，撤销或重指向该租户的活动会话并触发向下生命周期钩子。"""
    now = utc_now()
    with system_cross_tenant_scope("member_deactivation_fallback_tenant"):
        fallback_tid = await db.scalar(
            select(TenantMember.tenant_id)
            .join(Tenant, Tenant.id == TenantMember.tenant_id)
            .where(
                TenantMember.user_id == user_id,
                TenantMember.tenant_id != tenant_id,
                TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                TenantMember.is_deleted == 0,
                Tenant.is_deleted == 0,
                Tenant.status == 1,
            )
            .order_by(TenantMember.tenant_id.asc())
            .limit(1)
        )

    sessions = (
        await db.scalars(
            select(AuthSession).where(
                AuthSession.admin_id == user_id,
                AuthSession.active_tenant_id == tenant_id,
                AuthSession.revoked_at.is_(None),
            )
        )
    ).all()

    for session in sessions:
        if fallback_tid is None or session.locked_tenant_id == tenant_id:
            session.revoked_at = now
        else:
            session.active_tenant_id = int(fallback_tid)

    await notify_member_deactivated(db, tenant_id, user_id)


async def list_tenants(
    db: AsyncSession,
    *,
    page: int = 1,
    page_size: int = 20,
    q: str | None = None,
    status: int | None = None,
) -> TenantPageOut:
    """平台管理员分页查询租户列表。"""
    conds = [Tenant.is_deleted == 0]
    if q and q.strip():
        pattern = f"%{q.strip().lower()}%"
        conds.append(or_(func.lower(Tenant.slug).like(pattern), func.lower(Tenant.name).like(pattern)))
    if status is not None:
        conds.append(Tenant.status == status)
    total = await db.scalar(select(func.count()).select_from(Tenant).where(*conds))
    rows = (
        await db.scalars(
            select(Tenant).where(*conds).order_by(Tenant.id.asc()).offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    return TenantPageOut(
        items=[TenantOut.model_validate(item) for item in rows],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def get_tenant(db: AsyncSession, tenant_id: int) -> TenantOut:
    """获取单个租户详情。"""
    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if tenant is None:
        raise CustomException(status_code=404, error_code="TENANT_NOT_FOUND", detail="租户不存在")
    return TenantOut.model_validate(tenant)


async def get_live_tenant_row(db: AsyncSession, tenant_id: int) -> Tenant | None:
    """在当前数据库事务内绕过 Session 身份缓存读取租户实时记录（含已软删或已停用状态，供授权域 fail-closed 终审）。"""
    with system_cross_tenant_scope("live_tenant_policy_lookup"):
        return await db.scalar(
            select(Tenant)
            .where(Tenant.id == int(tenant_id))
            .execution_options(populate_existing=True)
        )


async def has_any_tenant_record(db: AsyncSession) -> bool:
    """绕过 Session 缓存检查数据库中是否已初始化任意租户记录。"""
    with system_cross_tenant_scope("live_tenant_table_probe"):
        row = await db.scalar(select(Tenant.id).limit(1).execution_options(populate_existing=True))
    return row is not None


async def has_any_tenant_member_record(db: AsyncSession) -> bool:
    """绕过 Session 缓存检查数据库中是否存在任意租户成员记录。"""
    with system_cross_tenant_scope("live_tenant_member_table_probe"):
        row = await db.scalar(select(TenantMember.id).limit(1).execution_options(populate_existing=True))
    return row is not None


async def create_tenant(db: AsyncSession, *, actor_id: int, body: TenantCreateIn) -> TenantOut:
    """平台管理员创建新租户，同步初始化根组织并将创建者加入租户管理员。"""
    slug = body.slug.strip().lower()
    dup = await db.scalar(select(Tenant.id).where(Tenant.slug == slug, Tenant.is_deleted == 0))
    if dup is not None:
        raise CustomException(status_code=409, error_code="TENANT_SLUG_CONFLICT", detail="租户标识已被占用")

    tenant = Tenant(
        slug=slug,
        name=body.name.strip(),
        kind=body.kind.value,
        org_sync_mode=body.org_sync_mode.value,
        idp_config=dict(body.idp_config),
        quota_policy=dict(body.quota_policy),
        governance_policy=dict(body.governance_policy),
        version=1,
        status=1,
        is_deleted=0,
    )
    db.add(tenant)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="TENANT_SLUG_CONFLICT", detail="租户标识已被占用") from None

    with tenant_scope(tenant.id):
        root_org = OrgUnit(
            tenant_id=tenant.id,
            parent_id=None,
            code=_pending_org_code(),
            name=body.root_org_name.strip(),
            unit_kind=OrgUnitKind.COMPANY.value,
            path="/",
            depth=1,
            sort_order=0,
            version=1,
            status=1,
            is_deleted=0,
        )
        db.add(root_org)
        await db.flush()
        root_org.code = f"ORG-{root_org.id:06d}"
        root_org.path = f"/{root_org.id}/"

        await enroll_tenant_member(
            db,
            tenant_id=tenant.id,
            user_id=actor_id,
            primary_org_unit_id=root_org.id,
            role_codes=(BuiltinRoleCode.TENANT_ADMIN.value,),
        )
        _record_tenant_audit(
            db,
            tenant_id=tenant.id,
            actor_id=actor_id,
            action="tenant.created",
            resource_type="tenant",
            resource_id=str(tenant.id),
            details={"slug": tenant.slug, "name": tenant.name},
        )
        await db.commit()
    await db.refresh(tenant)
    return TenantOut.model_validate(tenant)


async def update_tenant(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int,
    body: TenantUpdateIn,
    expected_version: int,
) -> TenantOut:
    """更新租户基础配置与启停状态。"""
    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if tenant is None:
        raise CustomException(status_code=404, error_code="TENANT_NOT_FOUND", detail="租户不存在")
    if tenant.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="租户版本已变化，请刷新后重试")

    fields = body.model_fields_set
    if "status" in fields and body.status == 0 and tenant.id == 1:
        raise CustomException(status_code=409, error_code="DEFAULT_TENANT_PROTECTED", detail="默认租户不允许停用")

    if "name" in fields and body.name is not None:
        tenant.name = body.name.strip()
    if "org_sync_mode" in fields and body.org_sync_mode is not None:
        tenant.org_sync_mode = body.org_sync_mode.value
    if "idp_config" in fields and body.idp_config is not None:
        tenant.idp_config = dict(body.idp_config)
    if "quota_policy" in fields and body.quota_policy is not None:
        tenant.quota_policy = dict(body.quota_policy)
    if "governance_policy" in fields and body.governance_policy is not None:
        tenant.governance_policy = dict(body.governance_policy)
    if "status" in fields and body.status is not None:
        tenant.status = body.status

    tenant.version += 1
    with tenant_scope(tenant.id):
        _record_tenant_audit(
            db,
            tenant_id=tenant.id,
            actor_id=actor_id,
            action="tenant.updated",
            resource_type="tenant",
            resource_id=str(tenant.id),
            details={"fields": sorted(fields)},
        )
        await db.commit()
    await db.refresh(tenant)
    return TenantOut.model_validate(tenant)


async def list_org_units(db: AsyncSession, *, tenant_id: int) -> list[OrgUnitOut]:
    """查询当前租户的完整组织架构树节点列表。"""
    rows = (
        await db.scalars(
            select(OrgUnit)
            .where(OrgUnit.tenant_id == tenant_id, OrgUnit.is_deleted == 0)
            .order_by(OrgUnit.depth.asc(), OrgUnit.sort_order.asc(), OrgUnit.id.asc())
        )
    ).all()
    return [OrgUnitOut.model_validate(row) for row in rows]


async def create_org_unit(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int,
    body: OrgUnitCreateIn,
) -> OrgUnitOut:
    """在当前租户下创建组织单元并自动维护物化路径与深度约束（<= 12）。"""
    await _lock_org_tree(db, tenant_id)
    await _require_local_org_mode(db, tenant_id)

    parent: OrgUnit | None = None
    if body.parent_id is not None:
        parent = await db.scalar(
            select(OrgUnit).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.id == body.parent_id,
                OrgUnit.is_deleted == 0,
            )
        )
        if parent is None:
            raise CustomException(status_code=404, error_code="PARENT_ORG_NOT_FOUND", detail="上级组织单元不存在")
        new_depth = parent.depth + 1
        if new_depth > MAX_ORG_DEPTH:
            raise CustomException(
                status_code=422,
                error_code="ORG_DEPTH_LIMIT_EXCEEDED",
                detail=f"组织架构层级不能超过 {MAX_ORG_DEPTH} 层",
            )
    else:
        existing_root = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.parent_id.is_(None),
                OrgUnit.is_deleted == 0,
            )
        )
        if existing_root is not None:
            raise CustomException(
                status_code=409,
                error_code="ROOT_ORG_ALREADY_EXISTS",
                detail="租户已存在根组织，请指定上级组织 parent_id",
            )
        new_depth = 1

    if body.external_id:
        dup_ext = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.external_id == body.external_id,
                OrgUnit.is_deleted == 0,
            )
        )
        if dup_ext is not None:
            raise CustomException(status_code=409, error_code="ORG_EXTERNAL_ID_CONFLICT", detail="外部组织映射 ID 已存在")

    org = OrgUnit(
        tenant_id=tenant_id,
        parent_id=parent.id if parent is not None else None,
        code=_pending_org_code(),
        name=body.name.strip(),
        unit_kind=body.unit_kind.value,
        path="/",
        depth=new_depth,
        sort_order=body.sort_order,
        leader_user_id=body.leader_user_id,
        external_id=body.external_id,
        version=1,
        status=1,
        is_deleted=0,
    )
    db.add(org)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="ORG_CONFLICT", detail="组织编码或外部 ID 冲突") from None

    org.code = await _allocate_auto_org_code(db, tenant_id=tenant_id, org_id=org.id)
    org.path = f"{parent.path}{org.id}/" if parent is not None else f"/{org.id}/"
    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="org_unit.created",
        resource_type="org_unit",
        resource_id=str(org.id),
        details={"code": org.code, "parent_id": org.parent_id, "path": org.path},
    )
    await db.commit()
    await db.refresh(org)
    return OrgUnitOut.model_validate(org)


async def update_org_unit(
    db: AsyncSession,
    *,
    tenant_id: int,
    org_unit_id: int,
    actor_id: int,
    body: OrgUnitUpdateIn,
    expected_version: int,
) -> OrgUnitOut:
    """更新组织单元名称、类型、排序与负责人。"""
    await _lock_org_tree(db, tenant_id)
    await _require_local_org_mode(db, tenant_id)

    org = await db.scalar(
        select(OrgUnit).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == org_unit_id, OrgUnit.is_deleted == 0)
    )
    if org is None:
        raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="组织单元不存在")
    if org.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="组织单元版本已变化，请刷新后重试")

    fields = body.model_fields_set
    if "name" in fields and body.name is not None:
        org.name = body.name.strip()
    if "unit_kind" in fields and body.unit_kind is not None:
        org.unit_kind = body.unit_kind.value
    if "sort_order" in fields and body.sort_order is not None:
        org.sort_order = body.sort_order
    if "leader_user_id" in fields:
        org.leader_user_id = body.leader_user_id
    if "external_id" in fields:
        if body.external_id:
            dup_ext = await db.scalar(
                select(OrgUnit.id).where(
                    OrgUnit.tenant_id == tenant_id,
                    OrgUnit.external_id == body.external_id,
                    OrgUnit.id != org.id,
                    OrgUnit.is_deleted == 0,
                )
            )
            if dup_ext is not None:
                raise CustomException(status_code=409, error_code="ORG_EXTERNAL_ID_CONFLICT", detail="外部组织映射 ID 已存在")
        org.external_id = body.external_id

    org.version += 1
    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="org_unit.updated",
        resource_type="org_unit",
        resource_id=str(org.id),
        details={"fields": sorted(fields)},
    )
    await db.commit()
    await db.refresh(org)
    return OrgUnitOut.model_validate(org)


async def move_org_unit(
    db: AsyncSession,
    *,
    tenant_id: int,
    org_unit_id: int,
    actor_id: int,
    new_parent_id: int,
    expected_version: int,
) -> OrgUnitOut:
    """将组织单元及其整棵子树移动到新上级组织下，执行防环与深度校验并按左前缀重写路径。"""
    await _lock_org_tree(db, tenant_id)
    await _require_local_org_mode(db, tenant_id)

    node = await db.scalar(
        select(OrgUnit).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == org_unit_id, OrgUnit.is_deleted == 0)
    )
    if node is None:
        raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="组织单元不存在")
    if node.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="组织单元版本已变化，请刷新后重试")
    if node.parent_id is None:
        raise CustomException(status_code=409, error_code="ROOT_ORG_CANNOT_MOVE", detail="根组织单元不允许移动")

    new_parent = await db.scalar(
        select(OrgUnit).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == new_parent_id, OrgUnit.is_deleted == 0)
    )
    if new_parent is None:
        raise CustomException(status_code=404, error_code="PARENT_ORG_NOT_FOUND", detail="目标上级组织单元不存在")

    if new_parent.id == node.id or new_parent.path.startswith(node.path):
        raise CustomException(
            status_code=409,
            error_code="ORG_CYCLE_DETECTED",
            detail="不能将组织移动到自身或其下级子组织下",
        )

    subtree_rows = list(
        (
            await db.scalars(
                select(OrgUnit).where(
                    OrgUnit.tenant_id == tenant_id,
                    OrgUnit.is_deleted == 0,
                    OrgUnit.path.like(f"{node.path}%"),
                )
            )
        ).all()
    )

    max_rel_depth = max((row.depth - node.depth for row in subtree_rows), default=0)
    if new_parent.depth + 1 + max_rel_depth > MAX_ORG_DEPTH:
        raise CustomException(
            status_code=422,
            error_code="ORG_DEPTH_LIMIT_EXCEEDED",
            detail=f"移动后子树最大深度超过限制（{MAX_ORG_DEPTH} 层）",
        )

    old_prefix = node.path
    new_prefix = f"{new_parent.path}{node.id}/"
    depth_delta = (new_parent.depth + 1) - node.depth

    for row in subtree_rows:
        row.path = new_prefix + row.path[len(old_prefix) :]
        row.depth = row.depth + depth_delta
        row.version += 1
    node.parent_id = new_parent.id

    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="org_unit.moved",
        resource_type="org_unit",
        resource_id=str(node.id),
        details={"old_path": old_prefix, "new_path": new_prefix, "new_parent_id": new_parent.id},
    )
    await db.commit()
    await db.refresh(node)
    return OrgUnitOut.model_validate(node)


async def delete_org_unit(
    db: AsyncSession,
    *,
    tenant_id: int,
    org_unit_id: int,
    actor_id: int,
    expected_version: int,
) -> None:
    """软删除组织单元（要求非根组织、无下级子组织且无活跃成员归属）。"""
    await _lock_org_tree(db, tenant_id)
    await _require_local_org_mode(db, tenant_id)

    node = await db.scalar(
        select(OrgUnit).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == org_unit_id, OrgUnit.is_deleted == 0)
    )
    if node is None:
        raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="组织单元不存在")
    if node.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="组织单元版本已变化，请刷新后重试")
    if node.parent_id is None:
        raise CustomException(status_code=409, error_code="ROOT_ORG_PROTECTED", detail="根组织单元不允许删除")

    child_id = await db.scalar(
        select(OrgUnit.id)
        .where(OrgUnit.tenant_id == tenant_id, OrgUnit.parent_id == node.id, OrgUnit.is_deleted == 0)
        .limit(1)
    )
    if child_id is not None:
        raise CustomException(status_code=409, error_code="ORG_HAS_CHILDREN", detail="该组织下仍存在子组织，请先迁移或删除子组织")

    member_aff = await db.scalar(
        select(MemberOrgAffiliation.id)
        .join(
            TenantMember,
            (TenantMember.tenant_id == MemberOrgAffiliation.tenant_id)
            & (TenantMember.user_id == MemberOrgAffiliation.user_id),
        )
        .where(
            MemberOrgAffiliation.tenant_id == tenant_id,
            MemberOrgAffiliation.org_unit_id == node.id,
            MemberOrgAffiliation.is_deleted == 0,
            TenantMember.is_deleted == 0,
            TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
        )
        .limit(1)
    )
    if member_aff is not None:
        raise CustomException(status_code=409, error_code="ORG_HAS_MEMBERS", detail="该组织下仍存在活跃成员，请先调整成员组织归属")

    node.is_deleted = node.id
    node.version += 1
    await db.execute(
        update(RoleBinding)
        .where(
            RoleBinding.tenant_id == tenant_id,
            RoleBinding.is_deleted == 0,
            or_(
                (RoleBinding.subject_type.in_((RoleSubjectType.ORG_UNIT.value, RoleSubjectType.ORG_SUBTREE.value)))
                & (RoleBinding.subject_id == node.id),
                RoleBinding.scope_org_unit_id == node.id,
            ),
        )
        .values(is_deleted=RoleBinding.id)
    )
    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="org_unit.deleted",
        resource_type="org_unit",
        resource_id=str(node.id),
        details={"code": node.code, "path": node.path},
    )
    await db.commit()


async def _load_member_out(db: AsyncSession, member: TenantMember, user: Admin | None = None) -> TenantMemberOut:
    admin = user if user is not None else await db.get(Admin, member.user_id)
    aff_rows = (
        await db.execute(
            select(MemberOrgAffiliation, OrgUnit)
            .join(OrgUnit, OrgUnit.id == MemberOrgAffiliation.org_unit_id)
            .where(
                MemberOrgAffiliation.tenant_id == member.tenant_id,
                MemberOrgAffiliation.user_id == member.user_id,
                MemberOrgAffiliation.is_deleted == 0,
                OrgUnit.tenant_id == member.tenant_id,
                OrgUnit.is_deleted == 0,
            )
            .order_by(MemberOrgAffiliation.is_primary.desc(), OrgUnit.id.asc())
        )
    ).all()
    affiliations = [
        MemberOrgAffiliationOut(
            id=aff.id,
            org_unit_id=org.id,
            org_code=org.code,
            org_name=org.name,
            org_path=org.path,
            is_primary=aff.is_primary,
            position_title=aff.position_title,
        )
        for aff, org in aff_rows
    ]
    return TenantMemberOut(
        id=member.id,
        tenant_id=member.tenant_id,
        user_id=member.user_id,
        username=admin.username if admin else None,
        nickname=admin.nickname if admin else None,
        mail=admin.mail if admin else None,
        employee_no=member.employee_no,
        member_status=TenantMemberStatus(member.member_status),
        joined_at=member.joined_at,
        version=member.version,
        affiliations=affiliations,
    )


async def list_tenant_members(
    db: AsyncSession,
    *,
    tenant_id: int,
    page: int = 1,
    page_size: int = 20,
    q: str | None = None,
    org_unit_id: int | None = None,
    member_status: TenantMemberStatus | None = None,
) -> TenantMemberPageOut:
    """分页查询当前租户成员列表（支持按关键字、组织子树与状态筛选）。"""
    conds = [
        TenantMember.tenant_id == tenant_id,
        TenantMember.is_deleted == 0,
        Admin.is_deleted == 0,
    ]
    if q and q.strip():
        pattern = f"%{q.strip().lower()}%"
        conds.append(
            or_(
                func.lower(Admin.username).like(pattern),
                func.lower(Admin.nickname).like(pattern),
                func.lower(Admin.mail).like(pattern),
                func.lower(TenantMember.employee_no).like(pattern),
            )
        )
    if member_status is not None:
        conds.append(TenantMember.member_status == member_status.value)
    if org_unit_id is not None:
        target_org = await db.scalar(
            select(OrgUnit).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == org_unit_id, OrgUnit.is_deleted == 0)
        )
        if target_org is None:
            return TenantMemberPageOut(items=[], total=0, page=page, page_size=page_size)
        sub_user_ids = select(MemberOrgAffiliation.user_id).join(
            OrgUnit, OrgUnit.id == MemberOrgAffiliation.org_unit_id
        ).where(
            MemberOrgAffiliation.tenant_id == tenant_id,
            MemberOrgAffiliation.is_deleted == 0,
            OrgUnit.tenant_id == tenant_id,
            OrgUnit.is_deleted == 0,
            OrgUnit.path.like(f"{target_org.path}%"),
        )
        conds.append(TenantMember.user_id.in_(sub_user_ids))

    total = await db.scalar(
        select(func.count())
        .select_from(TenantMember)
        .join(Admin, Admin.id == TenantMember.user_id)
        .where(*conds)
    )
    rows = (
        await db.execute(
            select(TenantMember, Admin)
            .join(Admin, Admin.id == TenantMember.user_id)
            .where(*conds)
            .order_by(TenantMember.id.asc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()

    items = [await _load_member_out(db, member, user) for member, user in rows]
    return TenantMemberPageOut(items=items, total=int(total or 0), page=page, page_size=page_size)


async def add_tenant_member(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int,
    body: TenantMemberAddIn,
) -> TenantMemberOut:
    """将已有平台账号加入当前租户并配置主组织与初始角色。"""
    user = await db.get(Admin, body.user_id)
    if user is None or user.is_deleted != 0:
        raise CustomException(status_code=404, error_code="USER_NOT_FOUND", detail="用户不存在")

    existing = await db.scalar(
        select(TenantMember.id).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == body.user_id,
            TenantMember.is_deleted == 0,
        )
    )
    if existing is not None:
        raise CustomException(status_code=409, error_code="MEMBER_ALREADY_EXISTS", detail="该用户已是当前租户成员")

    if body.employee_no:
        dup_emp = await db.scalar(
            select(TenantMember.id).where(
                TenantMember.tenant_id == tenant_id,
                TenantMember.employee_no == body.employee_no,
                TenantMember.is_deleted == 0,
            )
        )
        if dup_emp is not None:
            raise CustomException(status_code=409, error_code="EMPLOYEE_NO_CONFLICT", detail="租户内工号已被占用")

    if body.primary_org_unit_id is not None:
        org_ok = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.id == body.primary_org_unit_id,
                OrgUnit.is_deleted == 0,
            )
        )
        if org_ok is None:
            raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="主归属组织单元不存在")

    member = await enroll_tenant_member(
        db,
        tenant_id=tenant_id,
        user_id=body.user_id,
        employee_no=body.employee_no,
        primary_org_unit_id=body.primary_org_unit_id,
        position_title=body.position_title,
    )

    for rid in dict.fromkeys(body.role_ids):
        role = await db.scalar(
            select(Role).where(
                Role.id == rid,
                Role.is_deleted == 0,
                or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
            )
        )
        if role is None:
            raise CustomException(status_code=404, error_code="ROLE_NOT_FOUND", detail=f"角色 #{rid} 不存在")
        await ensure_user_role_binding(db, tenant_id=tenant_id, user_id=body.user_id, role_id=role.id)

    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        target_id=body.user_id,
        action="tenant_member.added",
        resource_type="tenant_member",
        resource_id=str(member.id),
        details={"employee_no": member.employee_no, "role_ids": list(body.role_ids)},
    )
    await db.commit()
    await db.refresh(member)
    return await _load_member_out(db, member, user)


async def update_tenant_member(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    actor_id: int,
    body: TenantMemberUpdateIn,
    expected_version: int,
) -> TenantMemberOut:
    """更新租户成员工号或启停状态；停用成员时撤销/重指向会话并触发向下钩子。"""
    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user_id,
            TenantMember.is_deleted == 0,
        )
    )
    if member is None:
        raise CustomException(status_code=404, error_code="MEMBER_NOT_FOUND", detail="租户成员不存在")
    if member.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="成员版本已变化，请刷新后重试")

    fields = body.model_fields_set
    if "employee_no" in fields:
        if body.employee_no:
            dup_emp = await db.scalar(
                select(TenantMember.id).where(
                    TenantMember.tenant_id == tenant_id,
                    TenantMember.employee_no == body.employee_no,
                    TenantMember.id != member.id,
                    TenantMember.is_deleted == 0,
                )
            )
            if dup_emp is not None:
                raise CustomException(status_code=409, error_code="EMPLOYEE_NO_CONFLICT", detail="租户内工号已被占用")
        member.employee_no = body.employee_no

    was_active = member.member_status == TenantMemberStatus.ACTIVE.value
    if "member_status" in fields and body.member_status is not None:
        member.member_status = body.member_status.value

    member.version += 1
    if was_active and member.member_status == TenantMemberStatus.SUSPENDED.value:
        await _handle_member_deactivated(db, tenant_id=tenant_id, user_id=user_id)

    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        target_id=user_id,
        action="tenant_member.updated",
        resource_type="tenant_member",
        resource_id=str(member.id),
        details={"member_status": member.member_status, "employee_no": member.employee_no},
    )
    await db.commit()
    await db.refresh(member)
    return await _load_member_out(db, member)


async def remove_tenant_member(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    actor_id: int,
    expected_version: int,
) -> None:
    """将成员从当前租户软删除移出，清理组织归属与角色绑定并触发会话撤销与向下钩子。"""
    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user_id,
            TenantMember.is_deleted == 0,
        )
    )
    if member is None:
        raise CustomException(status_code=404, error_code="MEMBER_NOT_FOUND", detail="租户成员不存在")
    if member.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="成员版本已变化，请刷新后重试")
    if user_id == actor_id:
        raise CustomException(status_code=409, error_code="SELF_REMOVE_FORBIDDEN", detail="不能将当前操作人自身移出租户")

    member.is_deleted = member.id
    member.member_status = TenantMemberStatus.SUSPENDED.value
    member.version += 1

    await db.execute(
        update(MemberOrgAffiliation)
        .where(
            MemberOrgAffiliation.tenant_id == tenant_id,
            MemberOrgAffiliation.user_id == user_id,
            MemberOrgAffiliation.is_deleted == 0,
        )
        .values(is_deleted=MemberOrgAffiliation.id)
    )
    await db.execute(
        update(RoleBinding)
        .where(
            RoleBinding.tenant_id == tenant_id,
            RoleBinding.subject_type == RoleSubjectType.USER.value,
            RoleBinding.subject_id == user_id,
            RoleBinding.is_deleted == 0,
        )
        .values(is_deleted=RoleBinding.id)
    )
    await _handle_member_deactivated(db, tenant_id=tenant_id, user_id=user_id)

    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        target_id=user_id,
        action="tenant_member.removed",
        resource_type="tenant_member",
        resource_id=str(member.id),
    )
    await db.commit()


async def set_member_org_affiliations(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    actor_id: int,
    body: MemberOrgAffiliationsSetIn,
) -> TenantMemberOut:
    """全量替换成员在当前租户内的组织归属关系（强制有且仅有一个主归属组织）。"""
    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user_id,
            TenantMember.is_deleted == 0,
        )
    )
    if member is None:
        raise CustomException(status_code=404, error_code="MEMBER_NOT_FOUND", detail="租户成员不存在")

    primary_count = sum(1 for item in body.affiliations if item.is_primary)
    if primary_count != 1:
        raise CustomException(
            status_code=422,
            error_code="INVALID_PRIMARY_ORG",
            detail="成员在租户内必须有且仅有一个主归属组织（is_primary=true）",
        )

    org_ids = [item.org_unit_id for item in body.affiliations]
    if len(set(org_ids)) != len(org_ids):
        raise CustomException(
            status_code=422,
            error_code="DUPLICATE_ORG_AFFILIATION",
            detail="组织归属列表中存在重复的 org_unit_id",
        )

    valid_orgs = set(
        (
            await db.scalars(
                select(OrgUnit.id).where(
                    OrgUnit.tenant_id == tenant_id,
                    OrgUnit.id.in_(org_ids),
                    OrgUnit.is_deleted == 0,
                )
            )
        ).all()
    )
    missing = set(org_ids) - valid_orgs
    if missing:
        raise CustomException(
            status_code=404,
            error_code="ORG_UNIT_NOT_FOUND",
            detail=f"组织单元不存在: {sorted(missing)}",
        )

    await db.execute(
        update(MemberOrgAffiliation)
        .where(
            MemberOrgAffiliation.tenant_id == tenant_id,
            MemberOrgAffiliation.user_id == user_id,
            MemberOrgAffiliation.is_deleted == 0,
        )
        .values(is_deleted=MemberOrgAffiliation.id)
    )
    await db.flush()

    for item in body.affiliations:
        db.add(
            MemberOrgAffiliation(
                tenant_id=tenant_id,
                user_id=user_id,
                org_unit_id=item.org_unit_id,
                is_primary=item.is_primary,
                position_title=item.position_title,
                status=1,
                is_deleted=0,
            )
        )

    member.version += 1
    await notify_member_org_changed(db, tenant_id, user_id)

    _record_tenant_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        target_id=user_id,
        action="tenant_member.orgs_updated",
        resource_type="tenant_member",
        resource_id=str(member.id),
        details={"org_unit_ids": org_ids},
    )
    await db.commit()
    await db.refresh(member)
    return await _load_member_out(db, member)


async def get_tenant_caller_identity(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
) -> tuple[str, str, str]:
    """查询用户在指定租户下的透传身份三元组：(tenant_slug, employee_no, primary_org_code)。"""
    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    tenant_slug = (tenant.slug or "") if tenant is not None else ""
    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user_id,
            TenantMember.is_deleted == 0,
        )
    )
    employee_no = (member.employee_no or "") if member is not None else ""
    primary_org_code = await db.scalar(
        select(OrgUnit.code)
        .join(MemberOrgAffiliation, MemberOrgAffiliation.org_unit_id == OrgUnit.id)
        .where(
            MemberOrgAffiliation.tenant_id == tenant_id,
            MemberOrgAffiliation.user_id == user_id,
            MemberOrgAffiliation.is_primary.is_(True),
            MemberOrgAffiliation.is_deleted == 0,
            OrgUnit.is_deleted == 0,
        )
        .limit(1)
    )
    org_code = str(primary_org_code) if primary_org_code else ""
    return tenant_slug, employee_no, org_code


async def get_tenant_max_model_concurrency(db: AsyncSession, tenant_id: int) -> int | None:
    """读取租户配额策略中的单租户最大模型并发数（未配置或非法值返回 None）。"""
    quota_policy = await db.scalar(select(Tenant.quota_policy).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if isinstance(quota_policy, dict):
        raw_conc = quota_policy.get("max_model_concurrency")
        if isinstance(raw_conc, int) and not isinstance(raw_conc, bool) and raw_conc > 0:
            return raw_conc
    return None


async def get_tenant_trusted_4a_passthrough_hosts(db: AsyncSession, tenant_id: int) -> list[str]:
    """读取租户治理策略中的 4A 上游令牌透传可信主机白名单（默认空列表，表示全部拒绝）。"""
    gov_policy = await db.scalar(select(Tenant.governance_policy).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if isinstance(gov_policy, dict):
        raw = gov_policy.get("trusted_4a_passthrough_hosts")
        if isinstance(raw, list):
            return [str(item).strip().lower() for item in raw if isinstance(item, str) and item.strip()]
    return []


def _topo_sort_external_orgs(
    items: Sequence[ExternalOrgSyncUnitIn],
    existing_by_ext: dict[str, OrgUnit],
) -> list[ExternalOrgSyncUnitIn]:
    """按 parent_external_id 拓扑排序外部组织列表，并检测重复标识、悬空父节点或环。"""
    by_ext: dict[str, ExternalOrgSyncUnitIn] = {}
    seen_codes: set[str] = set()
    for item in items:
        ext_id = item.external_id.strip()
        if ext_id in by_ext:
            raise CustomException(status_code=422, error_code="ORG_SYNC_DUPLICATE_EXTERNAL_ID", detail=f"同步数据包含重复的 external_id: {ext_id}")
        if item.code is not None:
            code = item.code.strip()
            if code in seen_codes:
                raise CustomException(status_code=422, error_code="ORG_SYNC_DUPLICATE_CODE", detail=f"同步数据包含重复的组织编码: {code}")
            seen_codes.add(code)
        by_ext[ext_id] = item

    ordered: list[ExternalOrgSyncUnitIn] = []
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(ext_id: str) -> None:
        if ext_id in visited:
            return
        if ext_id in visiting:
            raise CustomException(status_code=422, error_code="ORG_CYCLE_DETECTED", detail=f"外部组织树存在循环引用: {ext_id}")
        visiting.add(ext_id)
        item = by_ext[ext_id]
        parent_ext = item.parent_external_id.strip() if item.parent_external_id else None
        if parent_ext is not None:
            if parent_ext in by_ext:
                visit(parent_ext)
            elif parent_ext not in existing_by_ext:
                raise CustomException(
                    status_code=422,
                    error_code="PARENT_ORG_NOT_FOUND",
                    detail=f"组织 {ext_id} 引用的上级外部组织不存在: {parent_ext}",
                )
        visiting.remove(ext_id)
        visited.add(ext_id)
        ordered.append(item)

    for ext_id in by_ext:
        visit(ext_id)
    return ordered


async def sync_external_org_tree(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor: RequestActorContext,
    body: ExternalOrgSyncIn,
) -> ExternalOrgSyncOut:
    """从外部 4A/HR 目录批量同步组织树与成员归属状态（支持 PG 事务级锁、物化路径重算与离职/调岗级联钩子）。"""
    if not actor.is_platform_admin:
        if actor.tenant_id != tenant_id or not actor.has_permission(PermissionCode.ORG_MANAGE):
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="缺少目标租户的组织架构同步管理权限")

    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if tenant is None:
        raise CustomException(status_code=404, error_code="TENANT_NOT_FOUND", detail="租户不存在")

    orgs_created = 0
    orgs_updated = 0
    orgs_deleted = 0
    members_synced = 0
    members_deactivated = 0
    members_org_changed = 0

    with tenant_scope(tenant_id):
        await _lock_org_tree(db, tenant_id)

        existing_orgs = list(
            (
                await db.scalars(
                    select(OrgUnit).where(OrgUnit.tenant_id == tenant_id, OrgUnit.is_deleted == 0).order_by(OrgUnit.depth.asc(), OrgUnit.id.asc())
                )
            ).all()
        )
        existing_by_ext: dict[str, OrgUnit] = {o.external_id: o for o in existing_orgs if o.external_id}
        existing_root = next((o for o in existing_orgs if o.parent_id is None), None)

        ordered_units = _topo_sort_external_orgs(body.org_units, existing_by_ext)
        synced_ext_ids: set[str] = set()

        for unit in ordered_units:
            ext_id = unit.external_id.strip()
            parent_ext = unit.parent_external_id.strip() if unit.parent_external_id else None
            provided_code = unit.code.strip() if unit.code is not None else None
            name = unit.name.strip()
            synced_ext_ids.add(ext_id)

            parent_node: OrgUnit | None = None
            if parent_ext is not None:
                parent_node = existing_by_ext.get(parent_ext)
                if parent_node is None:
                    raise CustomException(status_code=422, error_code="PARENT_ORG_NOT_FOUND", detail=f"上级外部组织不存在: {parent_ext}")
                new_depth = parent_node.depth + 1
                if new_depth > MAX_ORG_DEPTH:
                    raise CustomException(
                        status_code=422,
                        error_code="ORG_DEPTH_LIMIT_EXCEEDED",
                        detail=f"组织架构层级不能超过 {MAX_ORG_DEPTH} 层",
                    )
            else:
                new_depth = 1

            node = existing_by_ext.get(ext_id)
            if node is None and parent_node is None and existing_root is not None and existing_root.external_id is None:
                # 接管建租户时自动生成的未绑定 external_id 根组织
                node = existing_root
                node.external_id = ext_id

            if node is None:
                node = OrgUnit(
                    tenant_id=tenant_id,
                    parent_id=parent_node.id if parent_node is not None else None,
                    code=provided_code if provided_code is not None else _pending_org_code(),
                    name=name,
                    unit_kind=unit.unit_kind.value,
                    path="/",
                    depth=new_depth,
                    sort_order=unit.sort_order,
                    external_id=ext_id,
                    version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(node)
                await db.flush()
                if provided_code is None:
                    node.code = await _allocate_auto_org_code(db, tenant_id=tenant_id, org_id=node.id)
                node.path = f"{parent_node.path}{node.id}/" if parent_node is not None else f"/{node.id}/"
                existing_by_ext[ext_id] = node
                if parent_node is None:
                    existing_root = node
                orgs_created += 1
            else:
                expected_parent_id = parent_node.id if parent_node is not None else None
                expected_path = f"{parent_node.path}{node.id}/" if parent_node is not None else f"/{node.id}/"
                target_code = provided_code if provided_code is not None else node.code
                changed = (
                    node.parent_id != expected_parent_id
                    or node.code != target_code
                    or node.name != name
                    or node.unit_kind != unit.unit_kind.value
                    or node.sort_order != unit.sort_order
                    or node.path != expected_path
                    or node.depth != new_depth
                )
                node.parent_id = expected_parent_id
                node.code = target_code
                node.name = name
                node.unit_kind = unit.unit_kind.value
                node.sort_order = unit.sort_order
                node.path = expected_path
                node.depth = new_depth
                if changed:
                    node.version += 1
                    orgs_updated += 1
                existing_by_ext[ext_id] = node

        # 成员与组织归属对账
        for item in body.members:
            target_user: Admin | None = None
            if item.user_id is not None:
                target_user = await db.get(Admin, item.user_id)
            elif item.employee_no:
                existing_member_uid = await db.scalar(
                    select(TenantMember.user_id).where(
                        TenantMember.tenant_id == tenant_id,
                        TenantMember.employee_no == item.employee_no,
                        TenantMember.is_deleted == 0,
                    )
                )
                if existing_member_uid is not None:
                    target_user = await db.get(Admin, existing_member_uid)
            if target_user is None and item.username:
                ident = item.username.strip().lower()
                target_user = await db.scalar(
                    select(Admin).where(
                        or_(func.lower(Admin.username) == ident, func.lower(Admin.mail) == ident),
                        Admin.is_deleted == 0,
                    )
                )
            if target_user is None or target_user.is_deleted != 0:
                raise CustomException(status_code=404, error_code="USER_NOT_FOUND", detail="待同步的外部成员在平台中不存在")

            member = await db.scalar(
                select(TenantMember).where(
                    TenantMember.tenant_id == tenant_id,
                    TenantMember.user_id == target_user.id,
                    TenantMember.is_deleted == 0,
                )
            )
            was_active = bool(member is not None and member.member_status == TenantMemberStatus.ACTIVE.value)
            if member is None:
                member = await enroll_tenant_member(
                    db,
                    tenant_id=tenant_id,
                    user_id=target_user.id,
                    employee_no=item.employee_no,
                    role_codes=(BuiltinRoleCode.MEMBER.value,),
                )
            else:
                if item.employee_no is not None and member.employee_no != item.employee_no:
                    member.employee_no = item.employee_no
                    member.version += 1

            new_status = item.member_status.value
            if member.member_status != new_status:
                member.member_status = new_status
                member.version += 1

            if item.primary_org_external_id is not None:
                primary_org = existing_by_ext.get(item.primary_org_external_id.strip())
                if primary_org is None:
                    raise CustomException(
                        status_code=404,
                        error_code="ORG_UNIT_NOT_FOUND",
                        detail=f"成员主归属外部组织不存在: {item.primary_org_external_id}",
                    )
                desired_affs: list[tuple[int, bool, str | None]] = [(primary_org.id, True, item.position_title)]
                seen_org_ids = {primary_org.id}
                for sec_ext in item.secondary_org_external_ids:
                    sec_org = existing_by_ext.get(sec_ext.strip())
                    if sec_org is None:
                        raise CustomException(
                            status_code=404,
                            error_code="ORG_UNIT_NOT_FOUND",
                            detail=f"成员副归属外部组织不存在: {sec_ext}",
                        )
                    if sec_org.id not in seen_org_ids:
                        desired_affs.append((sec_org.id, False, None))
                        seen_org_ids.add(sec_org.id)

                current_aff_rows = list(
                    (
                        await db.scalars(
                            select(MemberOrgAffiliation).where(
                                MemberOrgAffiliation.tenant_id == tenant_id,
                                MemberOrgAffiliation.user_id == target_user.id,
                                MemberOrgAffiliation.is_deleted == 0,
                            )
                        )
                    ).all()
                )
                current_sig = {(row.org_unit_id, bool(row.is_primary)) for row in current_aff_rows}
                desired_sig = {(oid, is_prim) for oid, is_prim, _ in desired_affs}
                if current_sig != desired_sig:
                    await db.execute(
                        update(MemberOrgAffiliation)
                        .where(
                            MemberOrgAffiliation.tenant_id == tenant_id,
                            MemberOrgAffiliation.user_id == target_user.id,
                            MemberOrgAffiliation.is_deleted == 0,
                        )
                        .values(is_deleted=MemberOrgAffiliation.id)
                    )
                    await db.flush()
                    for oid, is_prim, pos_title in desired_affs:
                        db.add(
                            MemberOrgAffiliation(
                                tenant_id=tenant_id,
                                user_id=target_user.id,
                                org_unit_id=oid,
                                is_primary=is_prim,
                                position_title=pos_title,
                                status=1,
                                is_deleted=0,
                            )
                        )
                    await db.flush()
                    member.version += 1
                    await notify_member_org_changed(db, tenant_id, target_user.id)
                    members_org_changed += 1

            if was_active and member.member_status == TenantMemberStatus.SUSPENDED.value:
                await _handle_member_deactivated(db, tenant_id=tenant_id, user_id=target_user.id)
                members_deactivated += 1

            members_synced += 1

        # 安全软删除已从外部快照移除的外部组织节点（自底向上，跳过仍有活跃子组织或活跃成员的节点）
        if body.prune_missing_orgs and body.org_units:
            removable = [
                node
                for ext_id, node in existing_by_ext.items()
                if ext_id not in synced_ext_ids and node.parent_id is not None and node.is_deleted == 0
            ]
            removable.sort(key=lambda o: o.depth, reverse=True)
            for node in removable:
                has_child = await db.scalar(
                    select(OrgUnit.id)
                    .where(OrgUnit.tenant_id == tenant_id, OrgUnit.parent_id == node.id, OrgUnit.is_deleted == 0)
                    .limit(1)
                )
                if has_child is not None:
                    continue
                has_member = await db.scalar(
                    select(MemberOrgAffiliation.id)
                    .join(
                        TenantMember,
                        (TenantMember.tenant_id == MemberOrgAffiliation.tenant_id)
                        & (TenantMember.user_id == MemberOrgAffiliation.user_id),
                    )
                    .where(
                        MemberOrgAffiliation.tenant_id == tenant_id,
                        MemberOrgAffiliation.org_unit_id == node.id,
                        MemberOrgAffiliation.is_deleted == 0,
                        TenantMember.is_deleted == 0,
                        TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                    )
                    .limit(1)
                )
                if has_member is not None:
                    continue
                node.is_deleted = node.id
                node.version += 1
                await db.execute(
                    update(RoleBinding)
                    .where(
                        RoleBinding.tenant_id == tenant_id,
                        RoleBinding.is_deleted == 0,
                        or_(
                            (RoleBinding.subject_type.in_((RoleSubjectType.ORG_UNIT.value, RoleSubjectType.ORG_SUBTREE.value)))
                            & (RoleBinding.subject_id == node.id),
                            RoleBinding.scope_org_unit_id == node.id,
                        ),
                    )
                    .values(is_deleted=RoleBinding.id)
                )
                orgs_deleted += 1

        _record_tenant_audit(
            db,
            tenant_id=tenant_id,
            actor_id=actor.user_id,
            action="org_unit.external_synced",
            resource_type="tenant",
            resource_id=str(tenant_id),
            details={
                "orgs_created": orgs_created,
                "orgs_updated": orgs_updated,
                "orgs_deleted": orgs_deleted,
                "members_synced": members_synced,
                "members_deactivated": members_deactivated,
                "members_org_changed": members_org_changed,
            },
        )
        await db.commit()

    return ExternalOrgSyncOut(
        tenant_id=tenant_id,
        orgs_created=orgs_created,
        orgs_updated=orgs_updated,
        orgs_deleted=orgs_deleted,
        members_synced=members_synced,
        members_deactivated=members_deactivated,
        members_org_changed=members_org_changed,
    )
