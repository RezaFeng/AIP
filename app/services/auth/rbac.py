# -*- coding: utf-8 -*-
"""企业治理 RBAC 角色与角色绑定领域服务。"""

from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import BuiltinRoleCode, PermissionCode, RoleSubjectType
from app.core.tenant import system_cross_tenant_scope
from app.models.governance import Role, RoleBinding
from app.models.tenant import OrgUnit, TenantMember
from app.schemas.tenant import RoleBindingCreateIn, RoleBindingOut, RoleCreateIn, RoleOut, RoleUpdateIn
from app.services.auth.hooks import audit

_P, _RB = PermissionCode, RoleBinding
BUILTIN_ROLE_SPECS: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    (BuiltinRoleCode.TENANT_ADMIN.value, "租户管理员", "拥有当前租户内的全部组织、成员、角色、模型与资产治理权限", tuple(p.value for p in _P)),
    (
        BuiltinRoleCode.TENANT_SEC_ADMIN.value, "租户安全管理员", "负责租户角色安全策略、敏感 MCP 透传配置、资产授权与安全审计",
        (
            _P.TENANT_READ.value, _P.ORG_READ.value, _P.MEMBER_READ.value, _P.ROLE_READ.value, _P.ROLE_MANAGE.value,
            _P.AUDIT_READ.value, _P.AGENT_GRANT.value, _P.SKILL_GRANT.value, _P.MCP_GRANT.value,
            _P.MCP_CONFIGURE_IDENTITY_PASSTHROUGH.value, _P.MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH.value,
            _P.MODEL_GRANT.value, _P.APPROVAL_REVIEW.value,
        ),
    ),
    (BuiltinRoleCode.ORG_APPROVER.value, "组织审批员", "负责所属组织范围或租户内的资产发布与访问申请审批",
     (_P.ORG_READ.value, _P.MEMBER_READ.value, _P.APPROVAL_REVIEW.value)),
    (BuiltinRoleCode.SECURITY_AUDITOR.value, "安全审计员", "只读查看租户组织架构、成员、角色配置与安全审计日志",
     (_P.TENANT_READ.value, _P.ORG_READ.value, _P.MEMBER_READ.value, _P.ROLE_READ.value, _P.AUDIT_READ.value)),
    (BuiltinRoleCode.BUILDER.value, "应用构建者", "可创建智能体、技能、MCP 连接、协作空间与自动化任务",
     (_P.ORG_READ.value, _P.AGENT_CREATE.value, _P.SKILL_CREATE.value, _P.MCP_CREATE.value, _P.SPACE_CREATE.value, _P.AUTOMATION_CREATE.value)),
    (BuiltinRoleCode.MEMBER.value, "普通成员", "可使用已授权的智能体、技能与模型，并创建协作空间", (_P.ORG_READ.value, _P.SPACE_CREATE.value)),
)
_BUILTIN_ROLE_CODES: frozenset[str] = frozenset(spec[0] for spec in BUILTIN_ROLE_SPECS)

def _err(status: int, code: str, detail: str) -> CustomException:
    return CustomException(status_code=status, error_code=code, detail=detail)

def _binding_to_out(b: RoleBinding, r: Role) -> RoleBindingOut:
    return RoleBindingOut(
        id=b.id, tenant_id=b.tenant_id, role_id=b.role_id, role_code=r.code, role_name=r.name,
        subject_type=RoleSubjectType(b.subject_type), subject_id=b.subject_id, scope_org_unit_id=b.scope_org_unit_id, created_at=b.create_time,
    )

async def _load_mutable_role(db: AsyncSession, tenant_id: int, role_id: int, expected_version: int, immutable_detail: str) -> Role:
    role = await db.scalar(select(Role).where(Role.id == role_id, Role.is_deleted == 0, or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None))))
    if role is None:
        raise _err(404, "NOT_FOUND", "角色不存在")
    if role.is_builtin or role.tenant_id is None:
        raise _err(403, "BUILTIN_ROLE_IMMUTABLE", immutable_detail)
    if role.version != expected_version:
        raise _err(412, "ETAG_MISMATCH", "角色版本已变化，请刷新后重试")
    return role

async def ensure_builtin_roles(db: AsyncSession) -> dict[str, Role]:
    """幂等初始化或同步 6 个平台全局内置角色（tenant_id=None）。"""
    with system_cross_tenant_scope("ensure_builtin_roles"):
        by_code = {r.code: r for r in (await db.scalars(select(Role).where(Role.tenant_id.is_(None), Role.is_deleted == 0))).all()}
        for code, name, desc, perms in BUILTIN_ROLE_SPECS:
            plist, role = list(perms), by_code.get(code)
            if role is None:
                role = Role(tenant_id=None, code=code, name=name, description=desc, permissions=plist, is_builtin=True, version=1, status=1, is_deleted=0)
                db.add(role)
                by_code[code] = role
            elif (role.name, role.description, list(role.permissions or []), role.is_builtin) != (name, desc, plist, True):
                role.name, role.description, role.permissions, role.is_builtin, role.version = name, desc, plist, True, role.version + 1
        await db.flush()
    return by_code

async def ensure_user_role_binding(db: AsyncSession, *, tenant_id: int, user_id: int, role_id: int, scope_org_unit_id: int = 0) -> RoleBinding:
    existing = await db.scalar(
        select(_RB).where(
            _RB.tenant_id == tenant_id, _RB.role_id == role_id, _RB.subject_type == RoleSubjectType.USER.value,
            _RB.subject_id == user_id, _RB.scope_org_unit_id == scope_org_unit_id, _RB.is_deleted == 0,
        )
    )
    if existing is not None:
        return existing
    binding = RoleBinding(
        tenant_id=tenant_id, role_id=role_id, subject_type=RoleSubjectType.USER.value,
        subject_id=user_id, scope_org_unit_id=scope_org_unit_id, status=1, is_deleted=0,
    )
    db.add(binding)
    await db.flush()
    return binding

async def list_roles(db: AsyncSession, *, tenant_id: int) -> list[RoleOut]:
    q = select(Role).where(Role.is_deleted == 0, or_(Role.tenant_id.is_(None), Role.tenant_id == tenant_id)).order_by(Role.is_builtin.desc(), Role.id.asc())
    return [RoleOut.model_validate(r) for r in (await db.scalars(q)).all()]

async def create_role(db: AsyncSession, *, tenant_id: int, actor_id: int, body: RoleCreateIn) -> RoleOut:
    code = body.code.strip().lower()
    if code in _BUILTIN_ROLE_CODES:
        raise _err(409, "ROLE_CODE_CONFLICT", "角色编码与平台内置角色冲突")
    if await db.scalar(select(Role.id).where(Role.tenant_id == tenant_id, Role.code == code, Role.is_deleted == 0)) is not None:
        raise _err(409, "ROLE_CODE_CONFLICT", "租户内已存在相同编码的角色")
    perms = sorted({p.value for p in body.permissions})
    role = Role(
        tenant_id=tenant_id, code=code, name=body.name.strip(), description=body.description.strip() if body.description else None,
        permissions=perms, is_builtin=False, version=1, status=1, is_deleted=0,
    )
    db.add(role)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "ROLE_CODE_CONFLICT", "租户内已存在相同编码的角色") from None
    audit(
        db, "role.created", actor_id=actor_id, tenant_id=tenant_id, resource_type="role",
        resource_id=str(role.id), details={"code": role.code, "permissions": perms},
    )
    await db.commit()
    await db.refresh(role)
    return RoleOut.model_validate(role)

async def update_role(db: AsyncSession, *, tenant_id: int, role_id: int, actor_id: int, body: RoleUpdateIn, expected_version: int) -> RoleOut:
    role = await _load_mutable_role(db, tenant_id, role_id, expected_version, "平台内置角色不可修改")
    fields = body.model_fields_set
    if "name" in fields and body.name is not None:
        role.name = body.name.strip()
    if "description" in fields:
        role.description = body.description.strip() if body.description else None
    if "permissions" in fields and body.permissions is not None:
        role.permissions = sorted({p.value for p in body.permissions})
    role.version += 1
    audit(
        db, "role.updated", actor_id=actor_id, tenant_id=tenant_id, resource_type="role",
        resource_id=str(role.id), details={"code": role.code, "permissions": role.permissions},
    )
    await db.commit()
    await db.refresh(role)
    return RoleOut.model_validate(role)

async def delete_role(db: AsyncSession, *, tenant_id: int, role_id: int, actor_id: int, expected_version: int) -> None:
    role = await _load_mutable_role(db, tenant_id, role_id, expected_version, "平台内置角色不可删除")
    role.is_deleted, role.version = role.id, role.version + 1
    await db.execute(update(_RB).where(_RB.tenant_id == tenant_id, _RB.role_id == role.id, _RB.is_deleted == 0).values(is_deleted=_RB.id))
    audit(db, "role.deleted", actor_id=actor_id, tenant_id=tenant_id, resource_type="role", resource_id=str(role.id), details={"code": role.code})
    await db.commit()

async def list_role_bindings(
    db: AsyncSession, *, tenant_id: int, role_id: int | None = None, subject_type: RoleSubjectType | None = None, subject_id: int | None = None
) -> list[RoleBindingOut]:
    conds = [_RB.tenant_id == tenant_id, _RB.is_deleted == 0, Role.is_deleted == 0]
    if role_id is not None:
        conds.append(_RB.role_id == role_id)
    if subject_type is not None:
        conds.append(_RB.subject_type == subject_type.value)
    if subject_id is not None:
        conds.append(_RB.subject_id == subject_id)
    rows = (await db.execute(select(_RB, Role).join(Role, Role.id == _RB.role_id).where(*conds).order_by(_RB.id.asc()))).all()
    return [_binding_to_out(b, r) for b, r in rows]

async def create_role_binding(db: AsyncSession, *, tenant_id: int, actor_id: int, body: RoleBindingCreateIn) -> RoleBindingOut:
    role = await db.scalar(select(Role).where(Role.id == body.role_id, Role.is_deleted == 0, or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None))))
    if role is None:
        raise _err(404, "ROLE_NOT_FOUND", "目标角色不存在")
    if body.subject_type == RoleSubjectType.USER:
        q_m = select(TenantMember.id).where(TenantMember.tenant_id == tenant_id, TenantMember.user_id == body.subject_id, TenantMember.is_deleted == 0)
        if await db.scalar(q_m) is None:
            raise _err(404, "MEMBER_NOT_FOUND", "目标用户不是当前租户成员")
    elif await db.scalar(select(OrgUnit.id).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == body.subject_id, OrgUnit.is_deleted == 0)) is None:
        raise _err(404, "ORG_UNIT_NOT_FOUND", "目标组织单元不存在")
    if body.scope_org_unit_id > 0:
        if await db.scalar(select(OrgUnit.id).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == body.scope_org_unit_id, OrgUnit.is_deleted == 0)) is None:
            raise _err(404, "ORG_UNIT_NOT_FOUND", "作用域组织单元不存在")
    dup = await db.scalar(
        select(_RB.id).where(
            _RB.tenant_id == tenant_id, _RB.role_id == body.role_id, _RB.subject_type == body.subject_type.value,
            _RB.subject_id == body.subject_id, _RB.scope_org_unit_id == body.scope_org_unit_id, _RB.is_deleted == 0,
        )
    )
    if dup is not None:
        raise _err(409, "ROLE_BINDING_CONFLICT", "相同的角色绑定已存在")
    b = RoleBinding(
        tenant_id=tenant_id, role_id=body.role_id, subject_type=body.subject_type.value,
        subject_id=body.subject_id, scope_org_unit_id=body.scope_org_unit_id, status=1, is_deleted=0,
    )
    db.add(b)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "ROLE_BINDING_CONFLICT", "相同的角色绑定已存在") from None
    audit(
        db, "role_binding.created", actor_id=actor_id, tenant_id=tenant_id, resource_type="role_binding", resource_id=str(b.id),
        details={"role_id": b.role_id, "subject_type": b.subject_type, "subject_id": b.subject_id, "scope_org_unit_id": b.scope_org_unit_id},
    )
    await db.commit()
    await db.refresh(b)
    return _binding_to_out(b, role)

async def delete_role_binding(db: AsyncSession, *, tenant_id: int, binding_id: int, actor_id: int) -> None:
    b = await db.scalar(select(_RB).where(_RB.id == binding_id, _RB.tenant_id == tenant_id, _RB.is_deleted == 0))
    if b is None:
        raise _err(404, "NOT_FOUND", "角色绑定不存在")
    b.is_deleted = b.id
    audit(
        db, "role_binding.deleted", actor_id=actor_id, tenant_id=tenant_id, resource_type="role_binding", resource_id=str(b.id),
        details={"role_id": b.role_id, "subject_type": b.subject_type, "subject_id": b.subject_id},
    )
    await db.commit()
