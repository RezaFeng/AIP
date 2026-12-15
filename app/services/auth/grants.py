# -*- coding: utf-8 -*-
"""统一资产授权引擎（ResourceGrant）：主体解析、授权判定、CRUD、可见性同步与多授权策略聚合。"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import Select, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.tool import ToolApprovalMode
from app.core.enums.governance import (
    BuiltinRoleCode,
    GrantAccessLevel,
    GranteeType,
    ResourceType,
    RoleSubjectType,
    TenantMemberStatus,
)
from app.core.security import RequestActorContext, parse_org_path_ids
from app.core.tenant import system_cross_tenant_scope
from app.models.auth import AuditEvent
from app.models.base import shanghai_datetime, shanghai_now
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember
from app.services.auth.hooks import notify_grant_revoked, validate_grant_target, validate_grantee

_ACCESS_LEVEL_RANK: dict[str, int] = {
    GrantAccessLevel.USE.value: 1,
    GrantAccessLevel.MANAGE.value: 2,
}

_GRANT_ACCESS_TIER_RANK: dict[str, int] = {
    ToolApprovalMode.READ_ONLY.value: 0,
    ToolApprovalMode.CONTROLLED_WRITE.value: 1,
    ToolApprovalMode.AUTO_APPROVE.value: 2,
    ToolApprovalMode.INHERIT.value: 3,
}

_SHARE_SCOPE_RANK: dict[str, int] = {
    "private": 0,
    "shared": 1,
    "role": 2,
    "space": 3,
    "org": 4,
    "tenant": 5,
    "platform": 6,
}


@dataclass(frozen=True, slots=True)
class GrantPrincipalContext:
    """资产授权求值所需的主体身份快照（租户、用户、组织、角色与协作空间）。"""

    tenant_id: int
    user_id: int
    is_platform_admin: bool = False
    direct_org_ids: frozenset[int] = frozenset()
    ancestor_org_ids: frozenset[int] = frozenset()
    role_ids: frozenset[int] = frozenset()
    space_id: str | None = None


def _norm_resource_type(value: ResourceType | str) -> str:
    if isinstance(value, ResourceType):
        return value.value
    try:
        return ResourceType(str(value)).value
    except ValueError:
        raise CustomException(
            status_code=400,
            error_code="INVALID_RESOURCE_TYPE",
            detail=f"不支持的资产类型：{value}",
        ) from None


def _norm_grantee_type(value: GranteeType | str) -> str:
    if isinstance(value, GranteeType):
        return value.value
    try:
        return GranteeType(str(value)).value
    except ValueError:
        raise CustomException(
            status_code=400,
            error_code="INVALID_GRANTEE_TYPE",
            detail=f"不支持的授权主体类型：{value}",
        ) from None


def _norm_access_level(value: GrantAccessLevel | str) -> str:
    if isinstance(value, GrantAccessLevel):
        return value.value
    try:
        return GrantAccessLevel(str(value)).value
    except ValueError:
        raise CustomException(
            status_code=400,
            error_code="INVALID_ACCESS_LEVEL",
            detail=f"不支持的授权访问级别：{value}",
        ) from None


def principal_context_from_actor(
    actor: RequestActorContext,
    *,
    space_id: str | None = None,
) -> GrantPrincipalContext:
    """直接从请求级 RequestActorContext 构造授权主体上下文，避免重复查库。"""
    return GrantPrincipalContext(
        tenant_id=actor.tenant_id,
        user_id=actor.user_id,
        is_platform_admin=actor.is_platform_admin,
        direct_org_ids=actor.direct_org_ids,
        ancestor_org_ids=actor.ancestor_org_ids,
        role_ids=actor.role_ids,
        space_id=space_id,
    )


async def resolve_principal_context(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    is_platform_admin: bool = False,
    space_id: str | None = None,
) -> GrantPrincipalContext:
    """从数据库解析指定用户在租户内的组织归属与角色集合，构造 GrantPrincipalContext。"""
    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user_id,
            TenantMember.is_deleted == 0,
        )
    )
    if member is not None and member.member_status != TenantMemberStatus.ACTIVE.value:
        return GrantPrincipalContext(
            tenant_id=tenant_id,
            user_id=user_id,
            is_platform_admin=is_platform_admin,
            space_id=space_id,
        )

    aff_rows = (
        await db.execute(
            select(OrgUnit.id, OrgUnit.path)
            .join(MemberOrgAffiliation, MemberOrgAffiliation.org_unit_id == OrgUnit.id)
            .where(
                MemberOrgAffiliation.tenant_id == tenant_id,
                MemberOrgAffiliation.user_id == user_id,
                MemberOrgAffiliation.is_deleted == 0,
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.is_deleted == 0,
            )
        )
    ).all()

    direct_org_ids: set[int] = set()
    ancestor_org_ids: set[int] = set()
    for org_id, org_path in aff_rows:
        direct_org_ids.add(int(org_id))
        ancestor_org_ids.update(parse_org_path_ids(str(org_path)))

    subject_filters = [
        (RoleBinding.subject_type == RoleSubjectType.USER.value) & (RoleBinding.subject_id == user_id),
    ]
    if direct_org_ids:
        subject_filters.append(
            (RoleBinding.subject_type == RoleSubjectType.ORG_UNIT.value) & (RoleBinding.subject_id.in_(direct_org_ids))
        )
    if ancestor_org_ids:
        subject_filters.append(
            (RoleBinding.subject_type == RoleSubjectType.ORG_SUBTREE.value) & (RoleBinding.subject_id.in_(ancestor_org_ids))
        )

    role_id_rows = (
        await db.scalars(
            select(RoleBinding.role_id)
            .join(Role, Role.id == RoleBinding.role_id)
            .where(
                RoleBinding.tenant_id == tenant_id,
                RoleBinding.is_deleted == 0,
                Role.is_deleted == 0,
                or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
                or_(*subject_filters),
            )
        )
    ).all()

    return GrantPrincipalContext(
        tenant_id=tenant_id,
        user_id=user_id,
        is_platform_admin=is_platform_admin,
        direct_org_ids=frozenset(direct_org_ids),
        ancestor_org_ids=frozenset(ancestor_org_ids),
        role_ids=frozenset(int(rid) for rid in role_id_rows),
        space_id=space_id,
    )


def build_principal_tuples(ctx: GrantPrincipalContext) -> list[tuple[str, str]]:
    """将 GrantPrincipalContext 展开为可匹配 ResourceGrant 的 (grantee_type, grantee_id) 列表。"""
    tuples: list[tuple[str, str]] = [
        (GranteeType.PLATFORM_ALL.value, "*"),
        (GranteeType.TENANT.value, str(ctx.tenant_id)),
        (GranteeType.USER.value, str(ctx.user_id)),
    ]
    for oid in sorted(ctx.direct_org_ids):
        tuples.append((GranteeType.ORG_UNIT.value, str(oid)))
    for oid in sorted(ctx.ancestor_org_ids):
        tuples.append((GranteeType.ORG_SUBTREE.value, str(oid)))
    for rid in sorted(ctx.role_ids):
        tuples.append((GranteeType.ROLE.value, str(rid)))
    if ctx.space_id:
        tuples.append((GranteeType.COLLAB_SPACE.value, str(ctx.space_id)))
    return tuples


def authorized_resource_ids_subquery(
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    *,
    now: datetime | None = None,
) -> Select[Any]:
    """构造返回当前主体有权访问的资产 ID 子查询（自动排除已过期与软删除授权）。"""
    rtype = _norm_resource_type(resource_type)
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    principals = build_principal_tuples(ctx)
    return (
        select(ResourceGrant.resource_id)
        .distinct()
        .where(
            ResourceGrant.resource_type == rtype,
            ResourceGrant.is_deleted == 0,
            or_(ResourceGrant.tenant_id == ctx.tenant_id, ResourceGrant.tenant_id.is_(None)),
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
        )
    )


async def load_effective_grants(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    resource_ids: Sequence[int] | None = None,
    *,
    now: datetime | None = None,
) -> list[ResourceGrant]:
    """批量加载当前主体对指定资产（或全部同类资产）生效的全部未过期授权记录。"""
    if resource_ids is not None and len(resource_ids) == 0:
        return []
    rtype = _norm_resource_type(resource_type)
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    principals = build_principal_tuples(ctx)

    stmt = select(ResourceGrant).where(
        ResourceGrant.resource_type == rtype,
        ResourceGrant.is_deleted == 0,
        or_(ResourceGrant.tenant_id == ctx.tenant_id, ResourceGrant.tenant_id.is_(None)),
        or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
        tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
    )
    if resource_ids is not None:
        stmt = stmt.where(ResourceGrant.resource_id.in_([int(rid) for rid in resource_ids]))
    stmt = stmt.order_by(ResourceGrant.id.asc())
    return list((await db.scalars(stmt)).all())


async def has_resource_grant(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    resource_id: int,
    *,
    min_access_level: GrantAccessLevel = GrantAccessLevel.USE,
) -> bool:
    """判定当前主体是否对指定资产持有至少 min_access_level 级别的有效授权。"""
    min_rank = _ACCESS_LEVEL_RANK[_norm_access_level(min_access_level)]
    grants = await load_effective_grants(db, ctx, resource_type, [resource_id])
    return any(_ACCESS_LEVEL_RANK.get(g.access_level, 0) >= min_rank for g in grants)


async def list_resource_grants(
    db: AsyncSession,
    *,
    resource_type: ResourceType | str,
    resource_id: int,
    grantee_type: GranteeType | str | None = None,
) -> list[ResourceGrant]:
    """查询指定资产下的全部活跃授权记录（可按接收方类型过滤）。"""
    rtype = _norm_resource_type(resource_type)
    conds = [
        ResourceGrant.resource_type == rtype,
        ResourceGrant.resource_id == int(resource_id),
        ResourceGrant.is_deleted == 0,
    ]
    if grantee_type is not None:
        conds.append(ResourceGrant.grantee_type == _norm_grantee_type(grantee_type))
    stmt = select(ResourceGrant).where(*conds).order_by(ResourceGrant.id.asc())
    return list((await db.scalars(stmt)).all())


async def validate_grantee_in_tenant(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    grantee_type: str,
    grantee_id: str,
) -> None:
    if grantee_type == GranteeType.PLATFORM_ALL.value:
        if grantee_id != "*":
            raise CustomException(
                status_code=400,
                error_code="INVALID_GRANTEE",
                detail="平台全员授权的 grantee_id 必须为 '*'",
            )
        return

    if grantee_type == GranteeType.TENANT.value and tenant_id is None:
        if not grantee_id.isdecimal() or int(grantee_id) <= 0:
            raise CustomException(status_code=400, error_code="INVALID_GRANTEE", detail="租户型 grantee_id 必须为正整数")
        return

    if tenant_id is None:
        raise CustomException(
            status_code=400,
            error_code="TENANT_REQUIRED",
            detail="非平台级授权必须归属有效租户",
        )

    if grantee_type == GranteeType.TENANT.value:
        if grantee_id != str(tenant_id):
            raise CustomException(
                status_code=400,
                error_code="INVALID_GRANTEE",
                detail="租户级授权的 grantee_id 必须与当前租户 ID 一致",
            )
        return

    if grantee_type == GranteeType.USER.value:
        if not grantee_id.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_GRANTEE", detail="用户型 grantee_id 必须为正整数")
        uid = int(grantee_id)
        found = await db.scalar(
            select(TenantMember.id).where(
                TenantMember.tenant_id == tenant_id,
                TenantMember.user_id == uid,
                TenantMember.is_deleted == 0,
            )
        )
        if found is None:
            raise CustomException(status_code=404, error_code="GRANTEE_NOT_FOUND", detail="目标用户不是当前租户成员")
        return

    if grantee_type in (GranteeType.ORG_UNIT.value, GranteeType.ORG_SUBTREE.value):
        if not grantee_id.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_GRANTEE", detail="组织型 grantee_id 必须为正整数")
        oid = int(grantee_id)
        found = await db.scalar(
            select(OrgUnit.id).where(
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.id == oid,
                OrgUnit.is_deleted == 0,
            )
        )
        if found is None:
            raise CustomException(status_code=404, error_code="GRANTEE_NOT_FOUND", detail="目标组织单元不存在")
        return

    if grantee_type == GranteeType.ROLE.value:
        if not grantee_id.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_GRANTEE", detail="角色型 grantee_id 必须为正整数")
        rid = int(grantee_id)
        found = await db.scalar(
            select(Role.id).where(
                Role.id == rid,
                Role.is_deleted == 0,
                or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
            )
        )
        if found is None:
            raise CustomException(status_code=404, error_code="GRANTEE_NOT_FOUND", detail="目标角色不存在")
        return

    ok = await validate_grantee(db, tenant_id, grantee_type, grantee_id)
    if not ok:
        raise CustomException(status_code=404, error_code="GRANTEE_NOT_FOUND", detail="目标授权接收方不存在或无效")


async def upsert_resource_grant(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    resource_type: ResourceType | str,
    resource_id: int,
    grantee_type: GranteeType | str,
    grantee_id: str | int,
    access_level: GrantAccessLevel | str = GrantAccessLevel.USE,
    policy_payload: dict[str, Any] | None = None,
    granted_by_user_id: int,
    source_ticket_id: str | None = None,
    expires_at: datetime | None = None,
    expected_version: int | None = None,
    skip_validators: bool = False,
) -> ResourceGrant:
    """幂等新增或更新一条资产授权记录（仅 flush，不自动 commit，便于事务原子编排）。"""
    rtype = _norm_resource_type(resource_type)
    gtype = _norm_grantee_type(grantee_type)
    alevel = _norm_access_level(access_level)
    gid = str(grantee_id).strip()
    rid = int(resource_id)

    effective_tenant_id: int | None = tenant_id
    if gtype == GranteeType.PLATFORM_ALL.value:
        effective_tenant_id = None
        if not gid:
            gid = "*"
    elif gtype == GranteeType.TENANT.value and not gid and effective_tenant_id is not None:
        gid = str(effective_tenant_id)

    if not gid:
        raise CustomException(status_code=400, error_code="INVALID_GRANTEE", detail="grantee_id 不能为空")

    if not skip_validators:
        await validate_grantee_in_tenant(
            db,
            tenant_id=effective_tenant_id,
            grantee_type=gtype,
            grantee_id=gid,
        )
        target_ok = await validate_grant_target(db, effective_tenant_id, rtype, str(rid))
        if not target_ok:
            raise CustomException(status_code=404, error_code="RESOURCE_NOT_FOUND", detail="目标资产不存在或不属于当前租户")

    norm_expires_at = shanghai_datetime(expires_at, naive=True)

    async def _do_upsert() -> ResourceGrant:
        tenant_cond = (
            ResourceGrant.tenant_id.is_(None)
            if effective_tenant_id is None
            else ResourceGrant.tenant_id == effective_tenant_id
        )
        existing = await db.scalar(
            select(ResourceGrant).where(
                tenant_cond,
                ResourceGrant.resource_type == rtype,
                ResourceGrant.resource_id == rid,
                ResourceGrant.grantee_type == gtype,
                ResourceGrant.grantee_id == gid,
                ResourceGrant.is_deleted == 0,
            )
        )
        if existing is not None:
            if expected_version is not None and existing.version != expected_version:
                raise CustomException(
                    status_code=412,
                    error_code="ETAG_MISMATCH",
                    detail="授权记录版本已变化，请刷新后重试",
                )
            existing.access_level = alevel
            if policy_payload is not None:
                existing.policy_payload = dict(policy_payload)
            existing.granted_by_user_id = int(granted_by_user_id)
            if source_ticket_id is not None:
                existing.source_ticket_id = source_ticket_id
            existing.expires_at = norm_expires_at
            existing.version += 1
            grant = existing
        else:
            if expected_version is not None and expected_version > 0:
                raise CustomException(
                    status_code=412,
                    error_code="ETAG_MISMATCH",
                    detail="授权记录不存在或版本号不匹配",
                )
            grant = ResourceGrant(
                tenant_id=effective_tenant_id,
                resource_type=rtype,
                resource_id=rid,
                grantee_type=gtype,
                grantee_id=gid,
                access_level=alevel,
                policy_payload=dict(policy_payload or {}),
                granted_by_user_id=int(granted_by_user_id),
                source_ticket_id=source_ticket_id,
                expires_at=norm_expires_at,
                version=1,
                status=1,
                is_deleted=0,
            )
            db.add(grant)

        try:
            await db.flush()
        except IntegrityError:
            raise CustomException(
                status_code=409,
                error_code="GRANT_CONFLICT",
                detail="相同主体的资产授权已存在",
            ) from None
        return grant

    if effective_tenant_id is None:
        with system_cross_tenant_scope("upsert_platform_resource_grant"):
            return await _do_upsert()
    return await _do_upsert()


async def get_resource_grant(db: AsyncSession, grant_id: int) -> ResourceGrant | None:
    """按主键查询当前作用域可见的有效授权记录。"""
    return await db.scalar(select(ResourceGrant).where(ResourceGrant.id == int(grant_id), ResourceGrant.is_deleted == 0))


async def revoke_resource_grant(
    db: AsyncSession,
    *,
    grant_id: int | None = None,
    resource_type: ResourceType | str | None = None,
    resource_id: int | None = None,
    grantee_type: GranteeType | str | None = None,
    grantee_id: str | int | None = None,
    expected_version: int | None = None,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
) -> bool:
    """软删除指定授权记录并触发撤销联动钩子（仅 flush，不自动 commit）。"""
    if grant_id is not None:
        stmt = select(ResourceGrant).where(ResourceGrant.id == int(grant_id), ResourceGrant.is_deleted == 0)
    elif (
        resource_type is not None
        and resource_id is not None
        and grantee_type is not None
        and grantee_id is not None
    ):
        stmt = select(ResourceGrant).where(
            ResourceGrant.resource_type == _norm_resource_type(resource_type),
            ResourceGrant.resource_id == int(resource_id),
            ResourceGrant.grantee_type == _norm_grantee_type(grantee_type),
            ResourceGrant.grantee_id == str(grantee_id).strip(),
            ResourceGrant.is_deleted == 0,
        )
    else:
        raise CustomException(
            status_code=400,
            error_code="INVALID_GRANT_LOOKUP",
            detail="必须提供 grant_id 或完整的授权四元组（resource_type/resource_id/grantee_type/grantee_id）",
        )

    grant = await db.scalar(stmt)
    if grant is None:
        return False

    if (grant.tenant_id is None or grant.grantee_type == GranteeType.PLATFORM_ALL.value) and (
        actor is not None and not actor.is_platform_admin
    ):
        raise CustomException(
            status_code=403,
            error_code="FORBIDDEN",
            detail="仅平台管理员可撤销平台级公共授权",
        )

    if expected_version is not None and grant.version != expected_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="授权记录版本已变化，请刷新后重试",
        )

    grant.is_deleted = grant.id
    grant.version += 1
    if grant.tenant_id is None:
        with system_cross_tenant_scope("revoke_platform_resource_grant"):
            await db.flush()
    else:
        await db.flush()

    if actor_id is not None and grant.tenant_id is not None:
        db.add(
            AuditEvent(
                tenant_id=grant.tenant_id,
                actor_id=actor_id,
                action="resource_grant.revoked",
                resource_type=grant.resource_type,
                resource_id=str(grant.resource_id),
                details={
                    "grant_id": grant.id,
                    "grantee_type": grant.grantee_type,
                    "grantee_id": grant.grantee_id,
                },
            )
        )
        await db.flush()

    await notify_grant_revoked(
        db,
        grant.tenant_id,
        grant.resource_type,
        str(grant.resource_id),
        grant.grantee_type,
        grant.grantee_id,
    )
    return True


async def revoke_all_grants_for_resource(
    db: AsyncSession,
    *,
    resource_type: ResourceType | str,
    resource_id: int,
) -> int:
    """软删除指定资产下的全部活跃授权并逐条通知撤销钩子。"""
    grants = await list_resource_grants(db, resource_type=resource_type, resource_id=resource_id)
    if not grants:
        return 0

    has_platform = any(g.tenant_id is None for g in grants)
    for grant in grants:
        grant.is_deleted = grant.id
        grant.version += 1

    if has_platform:
        with system_cross_tenant_scope("revoke_all_platform_resource_grants"):
            await db.flush()
    else:
        await db.flush()

    for grant in grants:
        await notify_grant_revoked(
            db,
            grant.tenant_id,
            grant.resource_type,
            str(grant.resource_id),
            grant.grantee_type,
            grant.grantee_id,
        )
    return len(grants)


def _grantee_type_to_scope(grantee_type: str) -> str:
    if grantee_type == GranteeType.PLATFORM_ALL.value:
        return "platform"
    if grantee_type == GranteeType.TENANT.value:
        return "tenant"
    if grantee_type in (GranteeType.ORG_SUBTREE.value, GranteeType.ORG_UNIT.value):
        return "org"
    if grantee_type == GranteeType.COLLAB_SPACE.value:
        return "space"
    if grantee_type == GranteeType.ROLE.value:
        return "role"
    return "shared"


async def compute_share_scopes(
    db: AsyncSession,
    *,
    resource_type: ResourceType | str,
    resource_ids: Sequence[int],
) -> dict[int, tuple[str, str]]:
    """批量推导每个资产的兼容字段 (visibility, share_scope)。"""
    unique_ids = [int(rid) for rid in dict.fromkeys(resource_ids)]
    if not unique_ids:
        return {}
    rtype = _norm_resource_type(resource_type)
    now = shanghai_now(naive=True)

    rows = (
        await db.execute(
            select(ResourceGrant.resource_id, ResourceGrant.grantee_type).where(
                ResourceGrant.resource_type == rtype,
                ResourceGrant.resource_id.in_(unique_ids),
                ResourceGrant.is_deleted == 0,
                or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > now),
            )
        )
    ).all()

    broadest: dict[int, str] = {rid: "private" for rid in unique_ids}
    for rid, gtype in rows:
        scope = _grantee_type_to_scope(str(gtype))
        cur = broadest.get(int(rid), "private")
        if _SHARE_SCOPE_RANK[scope] > _SHARE_SCOPE_RANK[cur]:
            broadest[int(rid)] = scope

    result: dict[int, tuple[str, str]] = {}
    for rid, scope in broadest.items():
        vis = Visibility.PUBLIC.value if scope in ("platform", "tenant") else Visibility.PRIVATE.value
        result[rid] = (vis, scope)
    return result


async def _is_tenant_governance_admin(db: AsyncSession, actor: RequestActorContext) -> bool:
    if actor.is_platform_admin:
        return True
    if not actor.role_ids:
        return False
    code = await db.scalar(
        select(Role.code)
        .where(
            Role.id.in_(actor.role_ids),
            Role.is_deleted == 0,
            Role.code.in_((BuiltinRoleCode.TENANT_ADMIN.value, BuiltinRoleCode.TENANT_SEC_ADMIN.value)),
        )
        .limit(1)
    )
    return code is not None


async def sync_tenant_visibility_grant(
    db: AsyncSession,
    *,
    tenant_id: int,
    resource_type: ResourceType | str,
    resource_id: int,
    visibility: Visibility | str,
    actor: RequestActorContext,
    policy_payload: dict[str, Any] | None = None,
    has_scripts: bool = False,
) -> None:
    """根据资产 visibility 变更同步租户级授权，并按 Tenant.governance_policy 强制审批门禁。"""
    vis = visibility.value if isinstance(visibility, Visibility) else str(visibility).strip().lower()
    rtype = _norm_resource_type(resource_type)

    if vis == Visibility.PRIVATE.value:
        await revoke_resource_grant(
            db,
            resource_type=rtype,
            resource_id=resource_id,
            grantee_type=GranteeType.TENANT,
            grantee_id=str(tenant_id),
            actor_id=actor.user_id,
        )
        return

    if vis != Visibility.PUBLIC.value:
        raise CustomException(
            status_code=400,
            error_code="INVALID_VISIBILITY",
            detail=f"不支持的可见性取值：{visibility}",
        )

    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    gov_policy = dict(tenant.governance_policy or {}) if tenant is not None else {}

    require_tenant_publish = bool(gov_policy.get("require_approval_for_tenant_publish", False))
    require_script_skill = (
        bool(gov_policy.get("require_approval_for_script_skills", False))
        and rtype == ResourceType.SKILL.value
        and bool(has_scripts)
    )
    if (require_tenant_publish or require_script_skill) and not await _is_tenant_governance_admin(db, actor):
        raise CustomException(
            status_code=403,
            error_code="APPROVAL_REQUIRED",
            detail="当前租户治理策略要求先通过审批工单方可发布至全租户",
        )

    await upsert_resource_grant(
        db,
        tenant_id=tenant_id,
        resource_type=rtype,
        resource_id=resource_id,
        grantee_type=GranteeType.TENANT,
        grantee_id=str(tenant_id),
        access_level=GrantAccessLevel.USE,
        policy_payload=policy_payload,
        granted_by_user_id=actor.user_id,
        skip_validators=True,
    )


def evaluate_mcp_grant_access(
    grants: Sequence[ResourceGrant],
    *,
    tool_name: str,
    connection_share_credentials: bool,
    has_user_secret: bool,
    connection_has_credentials: bool,
) -> dict[str, Any]:
    """多授权确定性并集代数求值：判定 MCP 工具可见性、凭据借用权限与最宽松授权权限档位上限。"""
    tool_matching: list[tuple[bool, str]] = []
    for grant in grants:
        payload = grant.policy_payload or {}
        selection_mode = str(payload.get("selection_mode") or "all")
        if selection_mode == "selected":
            allowed_tools = payload.get("allowed_tool_names") or []
            if tool_name not in allowed_tools:
                continue

        if "allow_credentials" in payload:
            grant_allows_creds = bool(payload["allow_credentials"])
        else:
            grant_allows_creds = bool(connection_share_credentials)

        raw_tier = payload.get("access_tier")
        if raw_tier is None:
            tier = ToolApprovalMode.INHERIT.value
        else:
            tier_str = str(raw_tier)
            tier = tier_str if tier_str in _GRANT_ACCESS_TIER_RANK else ToolApprovalMode.READ_ONLY.value
        tool_matching.append((grant_allows_creds, tier))

    if not tool_matching:
        return {
            "allowed": False,
            "allow_credentials": False,
            "grant_access_tier": ToolApprovalMode.READ_ONLY.value,
        }

    needs_borrowed_creds = bool(connection_has_credentials) and not bool(has_user_secret)
    if needs_borrowed_creds:
        cred_qualified = [tier for allow_creds, tier in tool_matching if allow_creds]
        if cred_qualified:
            best_tier = max(cred_qualified, key=lambda t: _GRANT_ACCESS_TIER_RANK[t])
            return {
                "allowed": True,
                "allow_credentials": True,
                "grant_access_tier": best_tier,
            }
        best_tier = max((tier for _, tier in tool_matching), key=lambda t: _GRANT_ACCESS_TIER_RANK[t])
        return {
            "allowed": True,
            "allow_credentials": False,
            "grant_access_tier": best_tier,
        }

    best_tier = max((tier for _, tier in tool_matching), key=lambda t: _GRANT_ACCESS_TIER_RANK[t])
    return {
        "allowed": True,
        "allow_credentials": True,
        "grant_access_tier": best_tier,
    }


def resolve_skill_max_approved_version(
    grants: Sequence[ResourceGrant],
    *,
    current_version: int,
    has_scripts: bool,
) -> int | None:
    """多授权求取 Skill 最高已审批版本号；含脚本 Skill 必须具备显式整数版本锚定。"""
    if not grants or current_version <= 0:
        return None

    best: int | None = None
    for grant in grants:
        payload = grant.policy_payload or {}
        raw_max = payload.get("max_approved_version")
        if isinstance(raw_max, int) and not isinstance(raw_max, bool) and raw_max >= 1:
            candidate = raw_max
        elif raw_max is None and not has_scripts:
            candidate = current_version
        else:
            continue
        if best is None or candidate > best:
            best = candidate

    if best is None:
        return None
    return min(current_version, best)
