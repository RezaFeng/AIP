# -*- coding: utf-8 -*-
"""企业治理 RBAC 角色与角色绑定领域服务。"""

from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import BuiltinRoleCode, PermissionCode, RoleSubjectType
from app.core.tenant import system_cross_tenant_scope
from app.models.auth import AuditEvent
from app.models.governance import Role, RoleBinding
from app.models.tenant import OrgUnit, TenantMember
from app.schemas.tenant import RoleBindingCreateIn, RoleBindingOut, RoleCreateIn, RoleOut, RoleUpdateIn

_ALL_PERMISSIONS: tuple[str, ...] = tuple(p.value for p in PermissionCode)

BUILTIN_ROLE_SPECS: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    (
        BuiltinRoleCode.TENANT_ADMIN.value,
        "租户管理员",
        "拥有当前租户内的全部组织、成员、角色、模型与资产治理权限",
        _ALL_PERMISSIONS,
    ),
    (
        BuiltinRoleCode.TENANT_SEC_ADMIN.value,
        "租户安全管理员",
        "负责租户角色安全策略、敏感 MCP 透传配置、资产授权与安全审计",
        (
            PermissionCode.TENANT_READ.value,
            PermissionCode.ORG_READ.value,
            PermissionCode.MEMBER_READ.value,
            PermissionCode.ROLE_READ.value,
            PermissionCode.ROLE_MANAGE.value,
            PermissionCode.AUDIT_READ.value,
            PermissionCode.AGENT_GRANT.value,
            PermissionCode.SKILL_GRANT.value,
            PermissionCode.MCP_GRANT.value,
            PermissionCode.MCP_CONFIGURE_IDENTITY_PASSTHROUGH.value,
            PermissionCode.MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH.value,
            PermissionCode.MODEL_GRANT.value,
            PermissionCode.APPROVAL_REVIEW.value,
        ),
    ),
    (
        BuiltinRoleCode.ORG_APPROVER.value,
        "组织审批员",
        "负责所属组织范围或租户内的资产发布与访问申请审批",
        (
            PermissionCode.ORG_READ.value,
            PermissionCode.MEMBER_READ.value,
            PermissionCode.APPROVAL_REVIEW.value,
        ),
    ),
    (
        BuiltinRoleCode.SECURITY_AUDITOR.value,
        "安全审计员",
        "只读查看租户组织架构、成员、角色配置与安全审计日志",
        (
            PermissionCode.TENANT_READ.value,
            PermissionCode.ORG_READ.value,
            PermissionCode.MEMBER_READ.value,
            PermissionCode.ROLE_READ.value,
            PermissionCode.AUDIT_READ.value,
        ),
    ),
    (
        BuiltinRoleCode.BUILDER.value,
        "应用构建者",
        "可创建智能体、技能、MCP 连接、协作空间与自动化任务",
        (
            PermissionCode.ORG_READ.value,
            PermissionCode.AGENT_CREATE.value,
            PermissionCode.SKILL_CREATE.value,
            PermissionCode.MCP_CREATE.value,
            PermissionCode.SPACE_CREATE.value,
            PermissionCode.AUTOMATION_CREATE.value,
        ),
    ),
    (
        BuiltinRoleCode.MEMBER.value,
        "普通成员",
        "可使用已授权的智能体、技能与模型，并创建协作空间",
        (
            PermissionCode.ORG_READ.value,
            PermissionCode.SPACE_CREATE.value,
        ),
    ),
)

_BUILTIN_ROLE_CODES: frozenset[str] = frozenset(spec[0] for spec in BUILTIN_ROLE_SPECS)


def _record_rbac_audit(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int | None,
    action: str,
    resource_type: str,
    resource_id: str,
    details: dict | None = None,
) -> None:
    db.add(
        AuditEvent(
            tenant_id=tenant_id,
            actor_id=actor_id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            details=details,
        )
    )


async def ensure_builtin_roles(db: AsyncSession) -> dict[str, Role]:
    """幂等初始化或同步 6 个平台全局内置角色（tenant_id=None）。"""
    with system_cross_tenant_scope("ensure_builtin_roles"):
        existing_rows = (
            await db.scalars(
                select(Role).where(Role.tenant_id.is_(None), Role.is_deleted == 0)
            )
        ).all()
        by_code: dict[str, Role] = {row.code: row for row in existing_rows}

        for code, name, description, perms in BUILTIN_ROLE_SPECS:
            perm_list = list(perms)
            role = by_code.get(code)
            if role is None:
                role = Role(
                    tenant_id=None,
                    code=code,
                    name=name,
                    description=description,
                    permissions=perm_list,
                    is_builtin=True,
                    version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(role)
                by_code[code] = role
            else:
                changed = False
                if role.name != name:
                    role.name = name
                    changed = True
                if role.description != description:
                    role.description = description
                    changed = True
                if list(role.permissions or []) != perm_list:
                    role.permissions = perm_list
                    changed = True
                if not role.is_builtin:
                    role.is_builtin = True
                    changed = True
                if changed:
                    role.version += 1

        await db.flush()
    return by_code


async def ensure_user_role_binding(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    role_id: int,
    scope_org_unit_id: int = 0,
) -> RoleBinding:
    """幂等确保指定用户在指定租户内持有某角色绑定（不自动提交事务）。"""
    existing = await db.scalar(
        select(RoleBinding).where(
            RoleBinding.tenant_id == tenant_id,
            RoleBinding.role_id == role_id,
            RoleBinding.subject_type == RoleSubjectType.USER.value,
            RoleBinding.subject_id == user_id,
            RoleBinding.scope_org_unit_id == scope_org_unit_id,
            RoleBinding.is_deleted == 0,
        )
    )
    if existing is not None:
        return existing
    binding = RoleBinding(
        tenant_id=tenant_id,
        role_id=role_id,
        subject_type=RoleSubjectType.USER.value,
        subject_id=user_id,
        scope_org_unit_id=scope_org_unit_id,
        status=1,
        is_deleted=0,
    )
    db.add(binding)
    await db.flush()
    return binding


async def list_roles(db: AsyncSession, *, tenant_id: int) -> list[RoleOut]:
    """列出当前租户可用的全部角色（平台内置角色 + 当前租户自定义角色）。"""
    rows = (
        await db.scalars(
            select(Role)
            .where(
                Role.is_deleted == 0,
                or_(Role.tenant_id.is_(None), Role.tenant_id == tenant_id),
            )
            .order_by(Role.is_builtin.desc(), Role.id.asc())
        )
    ).all()
    return [RoleOut.model_validate(row) for row in rows]


async def create_role(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int,
    body: RoleCreateIn,
) -> RoleOut:
    """在当前租户下创建自定义 RBAC 角色。"""
    code = body.code.strip().lower()
    if code in _BUILTIN_ROLE_CODES:
        raise CustomException(
            status_code=409,
            error_code="ROLE_CODE_CONFLICT",
            detail="角色编码与平台内置角色冲突",
        )
    dup = await db.scalar(
        select(Role.id).where(Role.tenant_id == tenant_id, Role.code == code, Role.is_deleted == 0)
    )
    if dup is not None:
        raise CustomException(status_code=409, error_code="ROLE_CODE_CONFLICT", detail="租户内已存在相同编码的角色")

    perms = sorted({p.value for p in body.permissions})
    role = Role(
        tenant_id=tenant_id,
        code=code,
        name=body.name.strip(),
        description=body.description.strip() if body.description else None,
        permissions=perms,
        is_builtin=False,
        version=1,
        status=1,
        is_deleted=0,
    )
    db.add(role)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="ROLE_CODE_CONFLICT", detail="租户内已存在相同编码的角色") from None

    _record_rbac_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="role.created",
        resource_type="role",
        resource_id=str(role.id),
        details={"code": role.code, "permissions": perms},
    )
    await db.commit()
    await db.refresh(role)
    return RoleOut.model_validate(role)


async def update_role(
    db: AsyncSession,
    *,
    tenant_id: int,
    role_id: int,
    actor_id: int,
    body: RoleUpdateIn,
    expected_version: int,
) -> RoleOut:
    """更新当前租户自定义角色的名称、描述与权限列表（内置角色不可修改）。"""
    role = await db.scalar(
        select(Role).where(
            Role.id == role_id,
            Role.is_deleted == 0,
            or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
        )
    )
    if role is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="角色不存在")
    if role.is_builtin or role.tenant_id is None:
        raise CustomException(status_code=403, error_code="BUILTIN_ROLE_IMMUTABLE", detail="平台内置角色不可修改")
    if role.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="角色版本已变化，请刷新后重试")

    fields = body.model_fields_set
    if "name" in fields and body.name is not None:
        role.name = body.name.strip()
    if "description" in fields:
        role.description = body.description.strip() if body.description else None
    if "permissions" in fields and body.permissions is not None:
        role.permissions = sorted({p.value for p in body.permissions})
    role.version += 1

    _record_rbac_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="role.updated",
        resource_type="role",
        resource_id=str(role.id),
        details={"code": role.code, "permissions": role.permissions},
    )
    await db.commit()
    await db.refresh(role)
    return RoleOut.model_validate(role)


async def delete_role(
    db: AsyncSession,
    *,
    tenant_id: int,
    role_id: int,
    actor_id: int,
    expected_version: int,
) -> None:
    """软删除当前租户自定义角色并同步软删其关联绑定。"""
    role = await db.scalar(
        select(Role).where(
            Role.id == role_id,
            Role.is_deleted == 0,
            or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
        )
    )
    if role is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="角色不存在")
    if role.is_builtin or role.tenant_id is None:
        raise CustomException(status_code=403, error_code="BUILTIN_ROLE_IMMUTABLE", detail="平台内置角色不可删除")
    if role.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="角色版本已变化，请刷新后重试")

    role.is_deleted = role.id
    role.version += 1
    await db.execute(
        update(RoleBinding)
        .where(
            RoleBinding.tenant_id == tenant_id,
            RoleBinding.role_id == role.id,
            RoleBinding.is_deleted == 0,
        )
        .values(is_deleted=RoleBinding.id)
    )
    _record_rbac_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="role.deleted",
        resource_type="role",
        resource_id=str(role.id),
        details={"code": role.code},
    )
    await db.commit()


async def list_role_bindings(
    db: AsyncSession,
    *,
    tenant_id: int,
    role_id: int | None = None,
    subject_type: RoleSubjectType | None = None,
    subject_id: int | None = None,
) -> list[RoleBindingOut]:
    """查询当前租户内的角色绑定列表。"""
    conds = [
        RoleBinding.tenant_id == tenant_id,
        RoleBinding.is_deleted == 0,
        Role.is_deleted == 0,
    ]
    if role_id is not None:
        conds.append(RoleBinding.role_id == role_id)
    if subject_type is not None:
        conds.append(RoleBinding.subject_type == subject_type.value)
    if subject_id is not None:
        conds.append(RoleBinding.subject_id == subject_id)

    rows = (
        await db.execute(
            select(RoleBinding, Role)
            .join(Role, Role.id == RoleBinding.role_id)
            .where(*conds)
            .order_by(RoleBinding.id.asc())
        )
    ).all()
    return [
        RoleBindingOut(
            id=binding.id,
            tenant_id=binding.tenant_id,
            role_id=binding.role_id,
            role_code=role.code,
            role_name=role.name,
            subject_type=RoleSubjectType(binding.subject_type),
            subject_id=binding.subject_id,
            scope_org_unit_id=binding.scope_org_unit_id,
            created_at=binding.create_time,
        )
        for binding, role in rows
    ]


async def create_role_binding(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int,
    body: RoleBindingCreateIn,
) -> RoleBindingOut:
    """在当前租户内创建角色绑定（支持 user / org_unit / org_subtree 及组织作用域）。"""
    role = await db.scalar(
        select(Role).where(
            Role.id == body.role_id,
            Role.is_deleted == 0,
            or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
        )
    )
    if role is None:
        raise CustomException(status_code=404, error_code="ROLE_NOT_FOUND", detail="目标角色不存在")

    if body.subject_type == RoleSubjectType.USER:
        member_id = await db.scalar(
            select(TenantMember.id).where(
                TenantMember.tenant_id == tenant_id,
                TenantMember.user_id == body.subject_id,
                TenantMember.is_deleted == 0,
            )
        )
        if member_id is None:
            raise CustomException(status_code=404, error_code="MEMBER_NOT_FOUND", detail="目标用户不是当前租户成员")
    else:
        org_id = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.id == body.subject_id,
                OrgUnit.is_deleted == 0,
            )
        )
        if org_id is None:
            raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="目标组织单元不存在")

    if body.scope_org_unit_id > 0:
        scope_org = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.id == body.scope_org_unit_id,
                OrgUnit.is_deleted == 0,
            )
        )
        if scope_org is None:
            raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="作用域组织单元不存在")

    existing = await db.scalar(
        select(RoleBinding.id).where(
            RoleBinding.tenant_id == tenant_id,
            RoleBinding.role_id == body.role_id,
            RoleBinding.subject_type == body.subject_type.value,
            RoleBinding.subject_id == body.subject_id,
            RoleBinding.scope_org_unit_id == body.scope_org_unit_id,
            RoleBinding.is_deleted == 0,
        )
    )
    if existing is not None:
        raise CustomException(status_code=409, error_code="ROLE_BINDING_CONFLICT", detail="相同的角色绑定已存在")

    binding = RoleBinding(
        tenant_id=tenant_id,
        role_id=body.role_id,
        subject_type=body.subject_type.value,
        subject_id=body.subject_id,
        scope_org_unit_id=body.scope_org_unit_id,
        status=1,
        is_deleted=0,
    )
    db.add(binding)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="ROLE_BINDING_CONFLICT", detail="相同的角色绑定已存在") from None

    _record_rbac_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="role_binding.created",
        resource_type="role_binding",
        resource_id=str(binding.id),
        details={
            "role_id": binding.role_id,
            "subject_type": binding.subject_type,
            "subject_id": binding.subject_id,
            "scope_org_unit_id": binding.scope_org_unit_id,
        },
    )
    await db.commit()
    await db.refresh(binding)
    return RoleBindingOut(
        id=binding.id,
        tenant_id=binding.tenant_id,
        role_id=binding.role_id,
        role_code=role.code,
        role_name=role.name,
        subject_type=RoleSubjectType(binding.subject_type),
        subject_id=binding.subject_id,
        scope_org_unit_id=binding.scope_org_unit_id,
        created_at=binding.create_time,
    )


async def delete_role_binding(
    db: AsyncSession,
    *,
    tenant_id: int,
    binding_id: int,
    actor_id: int,
) -> None:
    """软删除当前租户内的角色绑定。"""
    binding = await db.scalar(
        select(RoleBinding).where(
            RoleBinding.id == binding_id,
            RoleBinding.tenant_id == tenant_id,
            RoleBinding.is_deleted == 0,
        )
    )
    if binding is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="角色绑定不存在")

    binding.is_deleted = binding.id
    _record_rbac_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor_id,
        action="role_binding.deleted",
        resource_type="role_binding",
        resource_id=str(binding.id),
        details={
            "role_id": binding.role_id,
            "subject_type": binding.subject_type,
            "subject_id": binding.subject_id,
        },
    )
    await db.commit()
