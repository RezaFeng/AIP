# -*- coding: utf-8 -*-
"""统一资产授权引擎（ResourceGrant）：主体解析、授权判定、CRUD、可见性同步与多授权策略聚合。"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import Integer, Select, and_, case, cast, exists, func, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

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
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_datetime, shanghai_now
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember
from app.schemas.governance import ResourceGrantOut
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


def build_platform_principal_tuples(tenant_id: int) -> list[tuple[str, str]]:
    """构造租户匹配平台层授权（tenant_id IS NULL）的 (grantee_type, grantee_id) 列表。"""
    return [
        (GranteeType.PLATFORM_ALL.value, "*"),
        (GranteeType.TENANT.value, str(tenant_id)),
    ]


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


def parse_optional_expires_at(raw: Any) -> datetime | None:
    """解析授权过期时间（兼容 None、空串、datetime 与 ISO 字符串）。"""
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        return shanghai_datetime(raw, naive=True)
    if isinstance(raw, str):
        cleaned = raw.strip()
        if not cleaned:
            return None
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        try:
            return shanghai_datetime(datetime.fromisoformat(cleaned), naive=True)
        except ValueError:
            raise CustomException(
                status_code=400,
                error_code="INVALID_EXPIRES_AT",
                detail="授权过期时间格式无效",
            ) from None
    raise CustomException(status_code=400, error_code="INVALID_EXPIRES_AT", detail="授权过期时间格式无效")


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


def tenant_authorized_resource_ids_subquery(
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    *,
    now: datetime | None = None,
) -> Select[Any]:
    """构造当前租户自建资产的有权访问 ID 子查询（仅匹配当前租户层有效授权）。"""
    rtype = _norm_resource_type(resource_type)
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    principals = build_principal_tuples(ctx)
    return (
        select(ResourceGrant.resource_id)
        .distinct()
        .where(
            ResourceGrant.resource_type == rtype,
            ResourceGrant.is_deleted == 0,
            ResourceGrant.tenant_id == ctx.tenant_id,
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
        )
    )


def platform_authorized_resource_ids_subquery(
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    *,
    now: datetime | None = None,
) -> Select[Any]:
    """构造平台统发资产的两层授权判定 ID 子查询（平台层授权 + 租户层可选二级白名单收敛）。"""
    rtype = _norm_resource_type(resource_type)
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    platform_principals = build_platform_principal_tuples(ctx.tenant_id)
    principals = build_principal_tuples(ctx)

    g_any_t = aliased(ResourceGrant)
    g_match_t = aliased(ResourceGrant)
    has_any_tenant_grant = exists(
        select(1).where(
            g_any_t.resource_type == rtype,
            g_any_t.resource_id == ResourceGrant.resource_id,
            g_any_t.tenant_id == ctx.tenant_id,
            g_any_t.is_deleted == 0,
            or_(g_any_t.expires_at.is_(None), g_any_t.expires_at > effective_now),
        )
    )
    has_matching_tenant_grant = exists(
        select(1).where(
            g_match_t.resource_type == rtype,
            g_match_t.resource_id == ResourceGrant.resource_id,
            g_match_t.tenant_id == ctx.tenant_id,
            g_match_t.is_deleted == 0,
            or_(g_match_t.expires_at.is_(None), g_match_t.expires_at > effective_now),
            tuple_(g_match_t.grantee_type, g_match_t.grantee_id).in_(principals),
        )
    )
    return (
        select(ResourceGrant.resource_id)
        .distinct()
        .where(
            ResourceGrant.resource_type == rtype,
            ResourceGrant.is_deleted == 0,
            ResourceGrant.tenant_id.is_(None),
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(platform_principals),
            or_(~has_any_tenant_grant, has_matching_tenant_grant),
        )
    )


def layered_authorized_resource_ids_subquery(
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    *,
    now: datetime | None = None,
) -> Select[Any]:
    """构造融合租户自建与平台统发两层授权语义的资产 ID 子查询。"""
    rtype = _norm_resource_type(resource_type)
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    platform_principals = build_platform_principal_tuples(ctx.tenant_id)
    principals = build_principal_tuples(ctx)

    g_any_t = aliased(ResourceGrant)
    g_match_t = aliased(ResourceGrant)
    g_any_plat = aliased(ResourceGrant)

    has_any_tenant_grant = exists(
        select(1).where(
            g_any_t.resource_type == rtype,
            g_any_t.resource_id == ResourceGrant.resource_id,
            g_any_t.tenant_id == ctx.tenant_id,
            g_any_t.is_deleted == 0,
            or_(g_any_t.expires_at.is_(None), g_any_t.expires_at > effective_now),
        )
    )
    has_matching_tenant_grant = exists(
        select(1).where(
            g_match_t.resource_type == rtype,
            g_match_t.resource_id == ResourceGrant.resource_id,
            g_match_t.tenant_id == ctx.tenant_id,
            g_match_t.is_deleted == 0,
            or_(g_match_t.expires_at.is_(None), g_match_t.expires_at > effective_now),
            tuple_(g_match_t.grantee_type, g_match_t.grantee_id).in_(principals),
        )
    )
    has_any_platform_grant = exists(
        select(1).where(
            g_any_plat.resource_type == rtype,
            g_any_plat.resource_id == ResourceGrant.resource_id,
            g_any_plat.tenant_id.is_(None),
            g_any_plat.is_deleted == 0,
            or_(g_any_plat.expires_at.is_(None), g_any_plat.expires_at > effective_now),
        )
    )

    platform_branch = and_(
        ResourceGrant.tenant_id.is_(None),
        tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(platform_principals),
        or_(~has_any_tenant_grant, has_matching_tenant_grant),
    )
    tenant_branch = and_(
        ResourceGrant.tenant_id == ctx.tenant_id,
        tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
        ~has_any_platform_grant,
    )
    return (
        select(ResourceGrant.resource_id)
        .distinct()
        .where(
            ResourceGrant.resource_type == rtype,
            ResourceGrant.is_deleted == 0,
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            or_(platform_branch, tenant_branch),
        )
    )


def public_visibility_filter(
    resource_type: ResourceType | str,
    id_col: Any,
    *,
    is_public: bool,
    now: datetime | None = None,
) -> Any:
    """构造资产公开/私有兼容可见性的 SQL EXISTS 谓词（与 compute_share_scopes 口径严格一致）。"""
    rtype = _norm_resource_type(resource_type)
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    pub_exists = exists(
        select(1).where(
            ResourceGrant.resource_type == rtype,
            ResourceGrant.resource_id == id_col,
            ResourceGrant.is_deleted == 0,
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            ResourceGrant.grantee_type.in_((GranteeType.PLATFORM_ALL.value, GranteeType.TENANT.value)),
        )
    )
    return pub_exists if is_public else ~pub_exists


def _grant_max_approved_version_expr(dialect_name: str) -> Any:
    raw_txt = ResourceGrant.policy_payload["max_approved_version"].as_string()
    if dialect_name == "postgresql":
        return case(
            (raw_txt.op("~")("^[1-9][0-9]*$"), cast(raw_txt, Integer)),
            else_=None,
        )
    return case(
        (
            and_(
                func.json_type(ResourceGrant.policy_payload, "$.max_approved_version") == "integer",
                cast(raw_txt, Integer) >= 1,
            ),
            cast(raw_txt, Integer),
        ),
        else_=None,
    )


def _grant_max_approved_is_unbounded_expr(dialect_name: str) -> Any:
    if dialect_name == "postgresql":
        return ResourceGrant.policy_payload["max_approved_version"].as_string().is_(None)
    jtype = func.json_type(ResourceGrant.policy_payload, "$.max_approved_version")
    return or_(jtype.is_(None), jtype == "null")


def skill_grant_caps_subquery(
    ctx: GrantPrincipalContext,
    *,
    dialect_name: str,
    now: datetime | None = None,
) -> Any:
    """按 Skill ID 聚合当前主体的两层授权与最高核准版本上限（多份授权在 SQL 内按资源消重）。"""
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    platform_principals = build_platform_principal_tuples(ctx.tenant_id)
    principals = build_principal_tuples(ctx)

    is_tenant_layer = ResourceGrant.tenant_id == ctx.tenant_id
    is_platform_layer = ResourceGrant.tenant_id.is_(None)

    def _matches_tenant_principal() -> Any:
        return and_(
            is_tenant_layer,
            tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
        )

    def _matches_platform_principal() -> Any:
        return and_(
            is_platform_layer,
            tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(platform_principals),
        )

    return (
        select(
            ResourceGrant.resource_id.label("resource_id"),
            func.max(case((is_tenant_layer, 1), else_=0)).label("has_any_tenant_layer_config"),
            func.max(case((_matches_tenant_principal(), 1), else_=0)).label("has_tenant_grant"),
            func.max(
                case((and_(_matches_tenant_principal(), _grant_max_approved_is_unbounded_expr(dialect_name)), 1), else_=0)
            ).label("tenant_unbounded"),
            func.max(
                case((_matches_tenant_principal(), _grant_max_approved_version_expr(dialect_name)), else_=None)
            ).label("tenant_max_ver"),
            func.max(case((_matches_platform_principal(), 1), else_=0)).label("has_platform_grant"),
            func.max(
                case((and_(_matches_platform_principal(), _grant_max_approved_is_unbounded_expr(dialect_name)), 1), else_=0)
            ).label("platform_unbounded"),
            func.max(
                case((_matches_platform_principal(), _grant_max_approved_version_expr(dialect_name)), else_=None)
            ).label("platform_max_ver"),
        )
        .where(
            ResourceGrant.resource_type == ResourceType.SKILL.value,
            ResourceGrant.is_deleted == 0,
            or_(ResourceGrant.tenant_id == ctx.tenant_id, ResourceGrant.tenant_id.is_(None)),
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
        )
        .group_by(ResourceGrant.resource_id)
        .subquery()
    )


def layered_resource_access_filter(
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    id_col: Any,
    tenant_id_col: Any,
    *,
    now: datetime | None = None,
) -> Any:
    """构造结合资产表 `id` 与 `tenant_id` 列的两层授权 SQLAlchemy 过滤条件。"""
    return or_(
        and_(
            tenant_id_col == ctx.tenant_id,
            id_col.in_(tenant_authorized_resource_ids_subquery(ctx, resource_type, now=now)),
        ),
        and_(
            tenant_id_col.is_(None),
            id_col.in_(platform_authorized_resource_ids_subquery(ctx, resource_type, now=now)),
        ),
    )


async def has_platform_grant_for_tenant(
    db: AsyncSession,
    tenant_id: int,
    resource_type: ResourceType | str,
    resource_id: int,
    *,
    min_access_level: GrantAccessLevel = GrantAccessLevel.USE,
    now: datetime | None = None,
) -> bool:
    """判定指定租户是否已获得平台资产的平台层有效授权（platform_all 或指定 tenant）。"""
    rtype = _norm_resource_type(resource_type)
    min_rank = _ACCESS_LEVEL_RANK[_norm_access_level(min_access_level)]
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    platform_principals = build_platform_principal_tuples(tenant_id)
    rows = (
        await db.scalars(
            select(ResourceGrant).where(
                ResourceGrant.tenant_id.is_(None),
                ResourceGrant.resource_type == rtype,
                ResourceGrant.resource_id == int(resource_id),
                ResourceGrant.is_deleted == 0,
                or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
                tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(platform_principals),
            )
        )
    ).all()
    return any(_ACCESS_LEVEL_RANK.get(g.access_level, 0) >= min_rank for g in rows)


async def has_layered_resource_access(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    resource_type: ResourceType | str,
    resource_id: int,
    resource_tenant_id: int | None,
    *,
    min_access_level: GrantAccessLevel = GrantAccessLevel.USE,
    now: datetime | None = None,
) -> bool:
    """两层资产访问判定公共 Helper（租户自建按租户层匹配；平台统发按平台层 + 可选租户二级白名单收敛）。"""
    rtype = _norm_resource_type(resource_type)
    min_rank = _ACCESS_LEVEL_RANK[_norm_access_level(min_access_level)]
    effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    principals = build_principal_tuples(ctx)
    principal_set = set(principals)

    if resource_tenant_id is not None:
        if int(resource_tenant_id) != ctx.tenant_id:
            return False
        tenant_grants = (
            await db.scalars(
                select(ResourceGrant).where(
                    ResourceGrant.tenant_id == ctx.tenant_id,
                    ResourceGrant.resource_type == rtype,
                    ResourceGrant.resource_id == int(resource_id),
                    ResourceGrant.is_deleted == 0,
                    or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
                    tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
                )
            )
        ).all()
        return any(_ACCESS_LEVEL_RANK.get(g.access_level, 0) >= min_rank for g in tenant_grants)

    # 平台统发资产：① 必须具备平台层有效授权
    platform_principals = build_platform_principal_tuples(ctx.tenant_id)
    platform_grants = (
        await db.scalars(
            select(ResourceGrant).where(
                ResourceGrant.tenant_id.is_(None),
                ResourceGrant.resource_type == rtype,
                ResourceGrant.resource_id == int(resource_id),
                ResourceGrant.is_deleted == 0,
                or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
                tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(platform_principals),
            )
        )
    ).all()
    if not platform_grants:
        return False

    # ② 检查当前租户是否配置了任意活跃的租户层授权（二级白名单收敛）
    tenant_layer_grants = (
        await db.scalars(
            select(ResourceGrant).where(
                ResourceGrant.tenant_id == ctx.tenant_id,
                ResourceGrant.resource_type == rtype,
                ResourceGrant.resource_id == int(resource_id),
                ResourceGrant.is_deleted == 0,
                or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            )
        )
    ).all()
    if tenant_layer_grants:
        return any(
            (g.grantee_type, g.grantee_id) in principal_set
            and _ACCESS_LEVEL_RANK.get(g.access_level, 0) >= min_rank
            for g in tenant_layer_grants
        )
    return any(_ACCESS_LEVEL_RANK.get(g.access_level, 0) >= min_rank for g in platform_grants)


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
        target_tid = int(grantee_id)
        found = await db.scalar(
            select(Tenant.id).where(
                Tenant.id == target_tid,
                Tenant.is_deleted == 0,
                Tenant.status == 1,
            )
        )
        if found is None:
            raise CustomException(status_code=404, error_code="GRANTEE_NOT_FOUND", detail="目标租户不存在或已停用")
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


async def list_layer_resource_grants(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    resource_type: ResourceType | str,
    resource_id: int,
    active_only: bool = False,
    now: datetime | None = None,
) -> list[ResourceGrant]:
    """查询指定资产在单个授权层（平台层 tenant_id IS NULL 或租户层 tenant_id == X）的授权记录。"""
    rtype = _norm_resource_type(resource_type)
    layer_cond = ResourceGrant.tenant_id.is_(None) if tenant_id is None else ResourceGrant.tenant_id == int(tenant_id)
    conds = [
        layer_cond,
        ResourceGrant.resource_type == rtype,
        ResourceGrant.resource_id == int(resource_id),
        ResourceGrant.is_deleted == 0,
    ]
    if active_only:
        effective_now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
        conds.append(or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now))
    stmt = select(ResourceGrant).where(*conds).order_by(ResourceGrant.id.asc())
    if tenant_id is None:
        with system_cross_tenant_scope("list_platform_layer_resource_grants"):
            return list((await db.scalars(stmt)).all())
    return list((await db.scalars(stmt)).all())


async def sync_layer_grants(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    resource_type: ResourceType | str,
    resource_id: int,
    grants_spec: Sequence[dict[str, Any]],
    keep_existing_grants: bool,
    granted_by_user_id: int,
    source_ticket_id: str | None = None,
    skill_published_version: int | None = None,
    actor: RequestActorContext | None = None,
    skip_validators: bool = False,
) -> list[ResourceGrant]:
    """在单事务内按目标层同步 ResourceGrant（支持全量对齐与保留存量并刷新 Skill 版本锚定）。"""
    rtype = _norm_resource_type(resource_type)
    rid = int(resource_id)
    existing_grants = await list_layer_resource_grants(
        db,
        tenant_id=tenant_id,
        resource_type=rtype,
        resource_id=rid,
    )

    if keep_existing_grants:
        existing_map: dict[tuple[str, str], ResourceGrant] = {
            (g.grantee_type, g.grantee_id): g for g in existing_grants
        }
        if rtype == ResourceType.SKILL.value and skill_published_version is not None and existing_grants:
            for g in existing_grants:
                payload = dict(g.policy_payload or {})
                payload["max_approved_version"] = int(skill_published_version)
                g.policy_payload = payload
                g.granted_by_user_id = int(granted_by_user_id)
                if source_ticket_id is not None:
                    g.source_ticket_id = source_ticket_id
                g.version += 1
            if tenant_id is None:
                with system_cross_tenant_scope("refresh_platform_layer_skill_grants"):
                    await db.flush()
            else:
                await db.flush()

        for item in grants_spec:
            gtype = _norm_grantee_type(item["grantee_type"])
            gid = str(item.get("grantee_id") or "").strip()
            if gtype == GranteeType.PLATFORM_ALL.value and not gid:
                gid = "*"
            elif gtype == GranteeType.TENANT.value and not gid and tenant_id is not None:
                gid = str(tenant_id)
            payload = dict(item.get("policy_payload") or {})
            if rtype == ResourceType.SKILL.value and skill_published_version is not None:
                payload["max_approved_version"] = int(skill_published_version)
            expires_at = parse_optional_expires_at(item.get("expires_at"))
            grant = await upsert_resource_grant(
                db,
                tenant_id=tenant_id,
                resource_type=rtype,
                resource_id=rid,
                grantee_type=gtype,
                grantee_id=gid,
                access_level=item.get("access_level") or GrantAccessLevel.USE.value,
                policy_payload=payload,
                granted_by_user_id=granted_by_user_id,
                source_ticket_id=source_ticket_id,
                expires_at=expires_at,
                skip_validators=skip_validators,
            )
            existing_map[(grant.grantee_type, grant.grantee_id)] = grant
        return sorted(existing_map.values(), key=lambda g: g.id)

    desired_keys: set[tuple[str, str]] = set()
    synced_by_key: dict[tuple[str, str], ResourceGrant] = {}
    for item in grants_spec:
        gtype = _norm_grantee_type(item["grantee_type"])
        gid = str(item.get("grantee_id") or "").strip()
        if gtype == GranteeType.PLATFORM_ALL.value and not gid:
            gid = "*"
        elif gtype == GranteeType.TENANT.value and not gid and tenant_id is not None:
            gid = str(tenant_id)
        payload = dict(item.get("policy_payload") or {})
        if rtype == ResourceType.SKILL.value and skill_published_version is not None:
            payload["max_approved_version"] = int(skill_published_version)
        expires_at = parse_optional_expires_at(item.get("expires_at"))
        grant = await upsert_resource_grant(
            db,
            tenant_id=tenant_id,
            resource_type=rtype,
            resource_id=rid,
            grantee_type=gtype,
            grantee_id=gid,
            access_level=item.get("access_level") or GrantAccessLevel.USE.value,
            policy_payload=payload,
            granted_by_user_id=granted_by_user_id,
            source_ticket_id=source_ticket_id,
            expires_at=expires_at,
            skip_validators=skip_validators,
        )
        key = (grant.grantee_type, grant.grantee_id)
        desired_keys.add(key)
        synced_by_key[key] = grant

    for old_grant in existing_grants:
        if (old_grant.grantee_type, old_grant.grantee_id) not in desired_keys:
            await revoke_resource_grant(
                db,
                grant_id=old_grant.id,
                actor_id=granted_by_user_id,
                actor=actor,
            )
    return sorted(synced_by_key.values(), key=lambda g: g.id)


async def enrich_grants_display(
    db: AsyncSession,
    grants: Sequence[ResourceGrant],
) -> list[ResourceGrantOut]:
    """按 grantee_type 批量反查展示名称与补充标识（消除 N+1，零上层业务域依赖）。"""
    if not grants:
        return []

    tenant_ids: set[int] = set()
    org_ids: set[int] = set()
    role_ids: set[int] = set()
    user_ids: set[int] = set()

    for grant in grants:
        gid = str(grant.grantee_id or "").strip()
        if not gid.isdecimal():
            continue
        numeric_id = int(gid)
        if grant.grantee_type == GranteeType.TENANT.value:
            tenant_ids.add(numeric_id)
        elif grant.grantee_type in (GranteeType.ORG_UNIT.value, GranteeType.ORG_SUBTREE.value):
            org_ids.add(numeric_id)
        elif grant.grantee_type == GranteeType.ROLE.value:
            role_ids.add(numeric_id)
        elif grant.grantee_type == GranteeType.USER.value:
            user_ids.add(numeric_id)

    tenant_map: dict[int, tuple[str, str | None]] = {}
    if tenant_ids:
        rows = (
            await db.execute(select(Tenant.id, Tenant.name, Tenant.slug).where(Tenant.id.in_(tenant_ids)))
        ).all()
        tenant_map = {int(tid): (str(name), str(slug) if slug is not None else None) for tid, name, slug in rows}

    org_map: dict[int, tuple[str, str | None]] = {}
    if org_ids:
        rows = (
            await db.execute(select(OrgUnit.id, OrgUnit.name, OrgUnit.code).where(OrgUnit.id.in_(org_ids)))
        ).all()
        org_map = {int(oid): (str(name), str(code) if code is not None else None) for oid, name, code in rows}

    role_map: dict[int, tuple[str, str | None]] = {}
    if role_ids:
        rows = (
            await db.execute(select(Role.id, Role.name, Role.code).where(Role.id.in_(role_ids)))
        ).all()
        role_map = {int(rid): (str(name), str(code) if code is not None else None) for rid, name, code in rows}

    user_map: dict[int, tuple[str | None, str | None]] = {}
    if user_ids:
        rows = (
            await db.execute(select(Admin.id, Admin.nickname, Admin.username, Admin.mail).where(Admin.id.in_(user_ids)))
        ).all()
        user_map = {
            int(uid): (nick or uname, uname or mail)
            for uid, nick, uname, mail in rows
        }

    result: list[ResourceGrantOut] = []
    for grant in grants:
        gid = str(grant.grantee_id or "").strip()
        gname: str | None = None
        gdetail: str | None = None
        if grant.grantee_type == GranteeType.PLATFORM_ALL.value:
            gname = "全平台所有租户"
            gdetail = "*"
        elif grant.grantee_type == GranteeType.TENANT.value:
            if gid.isdecimal() and int(gid) in tenant_map:
                gname, gdetail = tenant_map[int(gid)]
            else:
                gname = f"租户 #{gid}"
        elif grant.grantee_type in (GranteeType.ORG_UNIT.value, GranteeType.ORG_SUBTREE.value):
            if gid.isdecimal() and int(gid) in org_map:
                gname, gdetail = org_map[int(gid)]
            else:
                gname = f"组织 #{gid}"
        elif grant.grantee_type == GranteeType.ROLE.value:
            if gid.isdecimal() and int(gid) in role_map:
                gname, gdetail = role_map[int(gid)]
            else:
                gname = f"角色 #{gid}"
        elif grant.grantee_type == GranteeType.USER.value:
            if gid.isdecimal() and int(gid) in user_map:
                gname, gdetail = user_map[int(gid)]
            else:
                gname = f"用户 #{gid}"
        elif grant.grantee_type == GranteeType.COLLAB_SPACE.value:
            gname = f"协作空间 #{gid}"
            gdetail = gid

        result.append(
            ResourceGrantOut.model_validate(grant).model_copy(
                update={
                    "grantee_name": gname,
                    "grantee_detail": gdetail,
                }
            )
        )
    return result


async def is_tenant_governance_admin(db: AsyncSession, actor: RequestActorContext) -> bool:
    """判定当前主体是否为平台超管或当前租户治理管理员（tenant_admin / tenant_sec_admin）。"""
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


async def _is_tenant_governance_admin(db: AsyncSession, actor: RequestActorContext) -> bool:
    return await is_tenant_governance_admin(db, actor)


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
