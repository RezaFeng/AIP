# -*- coding: utf-8 -*-
"""统一资产授权引擎（ResourceGrant）：主体解析、两层授权判定、CRUD 与多授权策略聚合。"""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from functools import partial
from typing import Any

from sqlalchemy import Integer, Select, and_, case, cast, exists, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.governance import BuiltinRoleCode, GrantAccessLevel, GranteeType, ResourceType, RoleSubjectType, TenantMemberStatus
from app.core.enums.tool import ToolApprovalMode
from app.core.security import RequestActorContext, parse_org_path_ids
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.models.auth import Admin
from app.models.base import shanghai_datetime, shanghai_now
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember
from app.schemas.governance import ResourceGrantOut
from app.services.auth.hooks import audit, notify_grant_revoked, validate_grant_target, validate_grantee

_RG, _GT, _TM, _MA, _RB, _TAM = ResourceGrant, GranteeType, TenantMember, MemberOrgAffiliation, RoleBinding, ToolApprovalMode
_RTA = ResourceType | str
_ACCESS_RANK = {GrantAccessLevel.USE.value: 1, GrantAccessLevel.MANAGE.value: 2}
_TIER_RANK = {m.value: i for i, m in enumerate((_TAM.READ_ONLY, _TAM.CONTROLLED_WRITE, _TAM.AUTO_APPROVE, _TAM.INHERIT))}
_SCOPE_RANK = {"private": 0, "shared": 1, "role": 2, "space": 3, "org": 4, "tenant": 5, "platform": 6}
_GT_TO_SCOPE = {_GT.PLATFORM_ALL.value: "platform", _GT.TENANT.value: "tenant", _GT.ORG_SUBTREE.value: "org", _GT.ORG_UNIT.value: "org"}
_GT_TO_SCOPE |= {_GT.COLLAB_SPACE.value: "space", _GT.ROLE.value: "role"}


@dataclass(frozen=True, slots=True)
class GrantPrincipalContext:
    tenant_id: int
    user_id: int
    is_platform_admin: bool = False
    direct_org_ids: frozenset[int] = frozenset()
    ancestor_org_ids: frozenset[int] = frozenset()
    role_ids: frozenset[int] = frozenset()
    space_id: str | None = None


def _err(status: int, code: str, detail: str) -> CustomException:
    return CustomException(status_code=status, error_code=code, detail=detail)


def _norm_enum(enum_cls: type[Enum], value: Enum | str, code: str, label: str) -> str:
    if isinstance(value, enum_cls):
        return str(value.value)
    try:
        return str(enum_cls(str(value)).value)
    except ValueError:
        raise _err(400, code, f"不支持的{label}：{value}") from None


_rtype = partial(_norm_enum, ResourceType, code="INVALID_RESOURCE_TYPE", label="资产类型")
_gtype = partial(_norm_enum, GranteeType, code="INVALID_GRANTEE_TYPE", label="授权主体类型")
_alevel = partial(_norm_enum, GrantAccessLevel, code="INVALID_ACCESS_LEVEL", label="授权访问级别")


def _now(now: datetime | None) -> datetime:
    return (shanghai_datetime(now, naive=True) if now is not None else None) or shanghai_now(naive=True)


def _live(stmt: Any, live: bool) -> Any:
    return stmt.execution_options(populate_existing=True) if live else stmt


def _not_exp(eff_now: datetime, m: Any = _RG) -> Any:
    return or_(m.expires_at.is_(None), m.expires_at > eff_now)


def _gt_in(tuples: Sequence[tuple[str, str]], m: Any = _RG) -> Any:
    return or_(*(and_(m.grantee_type == gt, m.grantee_id == gid) for gt, gid in tuples)) if tuples else False


def _tenant_ctx(tid: int) -> Any:
    return tenant_scope(tid) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext()


def _cross_ctx(platform: bool, reason: str) -> Any:
    return system_cross_tenant_scope(reason) if platform else nullcontext()


def _t_cond(tenant_id: int | None) -> Any:
    return _RG.tenant_id.is_(None) if tenant_id is None else _RG.tenant_id == int(tenant_id)


def _active(stmt: Any, rt: str, eff_now: datetime, *conds: Any) -> Any:
    return stmt.where(_RG.resource_type == rt, _RG.is_deleted == 0, _not_exp(eff_now), *conds)


def _has_level(grants: Sequence[ResourceGrant], min_access_level: GrantAccessLevel) -> bool:
    min_r = _ACCESS_RANK[_alevel(min_access_level)]
    return any(_ACCESS_RANK.get(g.access_level, 0) >= min_r for g in grants)


def principal_context_from_actor(actor: RequestActorContext, *, space_id: str | None = None) -> GrantPrincipalContext:
    a = actor
    return GrantPrincipalContext(a.tenant_id, a.user_id, a.is_platform_admin, a.direct_org_ids, a.ancestor_org_ids, a.role_ids, space_id)


async def resolve_principal_context(
    db: AsyncSession, *, tenant_id: int, user_id: int, is_platform_admin: bool = False, space_id: str | None = None, live: bool = False
) -> GrantPrincipalContext:
    tid, uid = int(tenant_id), int(user_id)
    m = await db.scalar(_live(select(_TM).where(_TM.tenant_id == tid, _TM.user_id == uid, _TM.is_deleted == 0), live))
    if m is not None and (m.member_status != TenantMemberStatus.ACTIVE.value or (live and m.status != 1)):
        return GrantPrincipalContext(tenant_id=tid, user_id=uid, is_platform_admin=is_platform_admin, space_id=space_id)
    q_aff = (
        select(OrgUnit.id, OrgUnit.path)
        .join(_MA, _MA.org_unit_id == OrgUnit.id)
        .where(_MA.tenant_id == tid, _MA.user_id == uid, _MA.is_deleted == 0, OrgUnit.tenant_id == tid, OrgUnit.is_deleted == 0)
    )
    direct, anc = set(), set()
    for oid, path in (await db.execute(_live(q_aff, live))).all():
        direct.add(int(oid))
        anc.update(parse_org_path_ids(str(path)))
    sfilters = [(_RB.subject_type == RoleSubjectType.USER.value) & (_RB.subject_id == uid)]
    if direct:
        sfilters.append((_RB.subject_type == RoleSubjectType.ORG_UNIT.value) & (_RB.subject_id.in_(direct)))
    if anc:
        sfilters.append((_RB.subject_type == RoleSubjectType.ORG_SUBTREE.value) & (_RB.subject_id.in_(anc)))
    q_r = (
        select(_RB.role_id)
        .join(Role, Role.id == _RB.role_id)
        .where(_RB.tenant_id == tid, _RB.is_deleted == 0, Role.is_deleted == 0, or_(Role.tenant_id == tid, Role.tenant_id.is_(None)), or_(*sfilters))
    )
    rids = frozenset(int(r) for r in (await db.scalars(_live(q_r, live))).all())
    return GrantPrincipalContext(tid, uid, is_platform_admin, frozenset(direct), frozenset(anc), rids, space_id)


def build_platform_principal_tuples(tenant_id: int) -> list[tuple[str, str]]:
    return [(_GT.PLATFORM_ALL.value, "*"), (_GT.TENANT.value, str(tenant_id))]


def build_principal_tuples(ctx: GrantPrincipalContext) -> list[tuple[str, str]]:
    res = [*build_platform_principal_tuples(ctx.tenant_id), (_GT.USER.value, str(ctx.user_id))]
    for gt, vals in ((_GT.ORG_UNIT, ctx.direct_org_ids), (_GT.ORG_SUBTREE, ctx.ancestor_org_ids), (_GT.ROLE, ctx.role_ids)):
        res.extend((gt.value, str(v)) for v in sorted(vals))
    return [*res, (_GT.COLLAB_SPACE.value, str(ctx.space_id))] if ctx.space_id else res


def parse_optional_expires_at(raw: Any) -> datetime | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        return shanghai_datetime(raw, naive=True)
    if isinstance(raw, str):
        if not (s := raw.strip()):
            return None
        try:
            return shanghai_datetime(datetime.fromisoformat(s[:-1] + "+00:00" if s.endswith("Z") else s), naive=True)
        except ValueError:
            pass
    raise _err(400, "INVALID_EXPIRES_AT", "授权过期时间格式无效")


def _grant_exists(rtype: str, eff_now: datetime, t_fn: Any, extra: Any = None) -> Any:
    g = aliased(_RG)
    conds = [g.resource_type == rtype, g.resource_id == _RG.resource_id, t_fn(g), g.is_deleted == 0, _not_exp(eff_now, g)]
    if extra is not None:
        conds.append(extra(g))
    return exists(select(1).where(*conds))


def _ids(rt: str, eff_now: datetime, *conds: Any) -> Select[Any]:
    return _active(select(_RG.resource_id).distinct(), rt, eff_now, *conds)


def _plat_branch(ctx: GrantPrincipalContext, rt: str, en: datetime, ps: Sequence[tuple[str, str]]) -> Any:
    has_t = _grant_exists(rt, en, lambda g: g.tenant_id == ctx.tenant_id)
    match_t = _grant_exists(rt, en, lambda g: g.tenant_id == ctx.tenant_id, lambda g: _gt_in(ps, g))
    return and_(_RG.tenant_id.is_(None), _gt_in(build_platform_principal_tuples(ctx.tenant_id)), or_(~has_t, match_t))


def authorized_resource_ids_subquery(ctx: GrantPrincipalContext, resource_type: _RTA, *, now: datetime | None = None) -> Select[Any]:
    t_c = or_(_RG.tenant_id == ctx.tenant_id, _RG.tenant_id.is_(None))
    return _ids(_rtype(resource_type), _now(now), t_c, _gt_in(build_principal_tuples(ctx)))


def tenant_authorized_resource_ids_subquery(ctx: GrantPrincipalContext, resource_type: _RTA, *, now: datetime | None = None) -> Select[Any]:
    return _ids(_rtype(resource_type), _now(now), _RG.tenant_id == ctx.tenant_id, _gt_in(build_principal_tuples(ctx)))


def platform_authorized_resource_ids_subquery(ctx: GrantPrincipalContext, resource_type: _RTA, *, now: datetime | None = None) -> Select[Any]:
    rt, en = _rtype(resource_type), _now(now)
    return _ids(rt, en, _plat_branch(ctx, rt, en, build_principal_tuples(ctx)))


def layered_authorized_resource_ids_subquery(ctx: GrantPrincipalContext, resource_type: _RTA, *, now: datetime | None = None) -> Select[Any]:
    rt, en, ps = _rtype(resource_type), _now(now), build_principal_tuples(ctx)
    ten_b = and_(_RG.tenant_id == ctx.tenant_id, _gt_in(ps), ~_grant_exists(rt, en, lambda g: g.tenant_id.is_(None)))
    return _ids(rt, en, or_(_plat_branch(ctx, rt, en, ps), ten_b))


def public_visibility_filter(resource_type: _RTA, id_col: Any, *, is_public: bool, now: datetime | None = None) -> Any:
    pub_gts = _RG.grantee_type.in_((_GT.PLATFORM_ALL.value, _GT.TENANT.value))
    pub = exists(_active(select(1), _rtype(resource_type), _now(now), _RG.resource_id == id_col, pub_gts))
    return pub if is_public else ~pub


def skill_grant_caps_subquery(ctx: GrantPrincipalContext, *, dialect_name: str, now: datetime | None = None) -> Any:
    en = _now(now)
    is_t, is_p = _RG.tenant_id == ctx.tenant_id, _RG.tenant_id.is_(None)
    m_t, m_p = and_(is_t, _gt_in(build_principal_tuples(ctx))), and_(is_p, _gt_in(build_platform_principal_tuples(ctx.tenant_id)))
    raw_txt = _RG.policy_payload["max_approved_version"].as_string()
    if dialect_name == "postgresql":
        mver, unb = case((raw_txt.op("~")("^[1-9][0-9]*$"), cast(raw_txt, Integer)), else_=None), raw_txt.is_(None)
    else:
        jt = func.json_type(_RG.policy_payload, "$.max_approved_version")
        mver, unb = case((and_(jt == "integer", cast(raw_txt, Integer) >= 1), cast(raw_txt, Integer)), else_=None), or_(jt.is_(None), jt == "null")
    t_flags = (("has_any_tenant_layer_config", is_t), ("has_tenant_grant", m_t), ("tenant_unbounded", and_(m_t, unb)))
    p_flags = (("has_platform_grant", m_p), ("platform_unbounded", and_(m_p, unb)))
    return (
        select(
            _RG.resource_id.label("resource_id"),
            *(func.max(case((c, 1), else_=0)).label(n) for n, c in t_flags),
            func.max(case((m_t, mver), else_=None)).label("tenant_max_ver"),
            *(func.max(case((c, 1), else_=0)).label(n) for n, c in p_flags),
            func.max(case((m_p, mver), else_=None)).label("platform_max_ver"),
        )
        .where(_RG.resource_type == ResourceType.SKILL.value, _RG.is_deleted == 0, or_(is_t, is_p), _not_exp(en))
        .group_by(_RG.resource_id)
        .subquery()
    )


def layered_resource_access_filter(ctx: GrantPrincipalContext, resource_type: _RTA, id_col: Any, tenant_id_col: Any, *, now: datetime | None = None) -> Any:
    return or_(
        and_(tenant_id_col == ctx.tenant_id, id_col.in_(tenant_authorized_resource_ids_subquery(ctx, resource_type, now=now))),
        and_(tenant_id_col.is_(None), id_col.in_(platform_authorized_resource_ids_subquery(ctx, resource_type, now=now))),
    )


async def has_platform_grant_for_tenant(
    db: AsyncSession,
    tenant_id: int,
    resource_type: _RTA,
    resource_id: int,
    *,
    min_access_level: GrantAccessLevel = GrantAccessLevel.USE,
    now: datetime | None = None,
) -> bool:
    q = _active(select(_RG), _rtype(resource_type), _now(now), _RG.tenant_id.is_(None), _RG.resource_id == int(resource_id))
    return _has_level((await db.scalars(q.where(_gt_in(build_platform_principal_tuples(tenant_id))))).all(), min_access_level)


async def load_effective_grants(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    resource_type: _RTA,
    resource_ids: Sequence[int] | None = None,
    *,
    now: datetime | None = None,
    live: bool = False,
) -> list[ResourceGrant]:
    if resource_ids is not None and len(resource_ids) == 0:
        return []
    t_c = or_(_RG.tenant_id == ctx.tenant_id, _RG.tenant_id.is_(None))
    stmt = _active(select(_RG), _rtype(resource_type), _now(now), t_c, _gt_in(build_principal_tuples(ctx)))
    if resource_ids is not None:
        stmt = stmt.where(_RG.resource_id.in_([int(r) for r in resource_ids]))
    return list((await db.scalars(_live(stmt.order_by(_RG.id.asc()), live))).all())


async def resolve_effective_layered_grants(
    db: AsyncSession,
    *,
    tenant_id: int,
    ctx: GrantPrincipalContext,
    resource_type: _RTA,
    resource_ids: Sequence[int],
    asset_tenant_ids: Mapping[int, int | None],
    now: datetime | None = None,
    live: bool = False,
) -> dict[int, list[ResourceGrant]]:
    uids = [int(r) for r in dict.fromkeys(resource_ids)]
    if not uids:
        return {}
    tid, rt, en, plat_set = int(tenant_id), _rtype(resource_type), _now(now), set(build_platform_principal_tuples(int(tenant_id)))
    with _tenant_ctx(tid):
        by_rid: dict[int, list[ResourceGrant]] = defaultdict(list)
        for g in await load_effective_grants(db, ctx, rt, uids, now=en, live=live):
            by_rid[int(g.resource_id)].append(g)
        plat = {r: [g for g in by_rid.get(r, ()) if g.tenant_id is None and (g.grantee_type, g.grantee_id) in plat_set] for r in uids}
        wl: set[int] = set()
        if cands := [r for r in uids if asset_tenant_ids.get(r) is None and plat[r]]:
            wl_q = _ids(rt, en, _RG.tenant_id == tid, _RG.resource_id.in_(cands))
            wl = {int(r) for r in (await db.scalars(_live(wl_q, live))).all()}
        out: dict[int, list[ResourceGrant]] = {}
        for rid in uids:
            a_tid, ten = asset_tenant_ids.get(rid), [g for g in by_rid.get(rid, []) if g.tenant_id == tid]
            out[rid] = (ten if int(a_tid) == tid else []) if a_tid is not None else ([] if not plat[rid] else (ten if rid in wl else plat[rid]))
        return out


async def has_layered_resource_access(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    resource_type: _RTA,
    resource_id: int,
    resource_tenant_id: int | None,
    *,
    min_access_level: GrantAccessLevel = GrantAccessLevel.USE,
    now: datetime | None = None,
) -> bool:
    rid = int(resource_id)
    layered = await resolve_effective_layered_grants(
        db, tenant_id=ctx.tenant_id, ctx=ctx, resource_type=resource_type, resource_ids=[rid], asset_tenant_ids={rid: resource_tenant_id}, now=now
    )
    return _has_level(layered.get(rid, ()), min_access_level)


async def has_resource_grant(
    db: AsyncSession, ctx: GrantPrincipalContext, resource_type: _RTA, resource_id: int, *, min_access_level: GrantAccessLevel = GrantAccessLevel.USE
) -> bool:
    return _has_level(await load_effective_grants(db, ctx, resource_type, [resource_id]), min_access_level)


async def list_resource_grants(
    db: AsyncSession, *, resource_type: _RTA, resource_id: int, grantee_type: GranteeType | str | None = None
) -> list[ResourceGrant]:
    conds = [_RG.resource_type == _rtype(resource_type), _RG.resource_id == int(resource_id), _RG.is_deleted == 0]
    if grantee_type is not None:
        conds.append(_RG.grantee_type == _gtype(grantee_type))
    return list((await db.scalars(select(_RG).where(*conds).order_by(_RG.id.asc()))).all())


def _pos_id(gid: str, label: str) -> int:
    if not gid.isdecimal() or int(gid) <= 0:
        raise _err(400, "INVALID_GRANTEE", f"{label}型 grantee_id 必须为正整数")
    return int(gid)


async def validate_grantee_in_tenant(db: AsyncSession, *, tenant_id: int | None, grantee_type: str, grantee_id: str) -> None:
    if grantee_type == _GT.PLATFORM_ALL.value:
        if grantee_id != "*":
            raise _err(400, "INVALID_GRANTEE", "平台全员授权的 grantee_id 必须为 '*'")
        return
    if grantee_type == _GT.TENANT.value and tenant_id is None:
        stmt, msg = select(Tenant.id).where(Tenant.id == _pos_id(grantee_id, "租户"), Tenant.is_deleted == 0, Tenant.status == 1), "目标租户不存在或已停用"
    elif tenant_id is None:
        raise _err(400, "TENANT_REQUIRED", "非平台级授权必须归属有效租户")
    elif grantee_type == _GT.TENANT.value:
        if grantee_id != str(tenant_id):
            raise _err(400, "INVALID_GRANTEE", "租户级授权的 grantee_id 必须与当前租户 ID 一致")
        return
    elif grantee_type == _GT.USER.value:
        uid = _pos_id(grantee_id, "用户")
        stmt, msg = select(_TM.id).where(_TM.tenant_id == tenant_id, _TM.user_id == uid, _TM.is_deleted == 0), "目标用户不是当前租户成员"
    elif grantee_type in (_GT.ORG_UNIT.value, _GT.ORG_SUBTREE.value):
        oid = _pos_id(grantee_id, "组织")
        stmt, msg = select(OrgUnit.id).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id == oid, OrgUnit.is_deleted == 0), "目标组织单元不存在"
    elif grantee_type == _GT.ROLE.value:
        rid = _pos_id(grantee_id, "角色")
        stmt, msg = select(Role.id).where(Role.id == rid, Role.is_deleted == 0, or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None))), "目标角色不存在"
    elif not await validate_grantee(db, tenant_id, grantee_type, grantee_id):
        raise _err(404, "GRANTEE_NOT_FOUND", "目标授权接收方不存在或无效")
    else:
        return
    if await db.scalar(stmt) is None:
        raise _err(404, "GRANTEE_NOT_FOUND", msg)


async def upsert_resource_grant(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    resource_type: _RTA,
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
    rt, gt, al, gid, rid = _rtype(resource_type), _gtype(grantee_type), _alevel(access_level), str(grantee_id).strip(), int(resource_id)
    eff_tid: int | None = None if gt == _GT.PLATFORM_ALL.value else tenant_id
    if gt == _GT.PLATFORM_ALL.value and not gid:
        gid = "*"
    elif gt == _GT.TENANT.value and not gid and eff_tid is not None:
        gid = str(eff_tid)
    if not gid:
        raise _err(400, "INVALID_GRANTEE", "grantee_id 不能为空")
    if not skip_validators:
        await validate_grantee_in_tenant(db, tenant_id=eff_tid, grantee_type=gt, grantee_id=gid)
        if not await validate_grant_target(db, eff_tid, rt, str(rid)):
            raise _err(404, "RESOURCE_NOT_FOUND", "目标资产不存在或不属于当前租户")
    norm_exp = shanghai_datetime(expires_at, naive=True)
    key = {"resource_type": rt, "resource_id": rid, "grantee_type": gt, "grantee_id": gid}
    with _cross_ctx(eff_tid is None, "upsert_platform_resource_grant"):
        g = await db.scalar(select(_RG).filter_by(**key, is_deleted=0).where(_t_cond(eff_tid)))
        if g is None:
            if expected_version is not None and expected_version > 0:
                raise _err(412, "ETAG_MISMATCH", "授权记录不存在或版本号不匹配")
            g = _RG(tenant_id=eff_tid, **key, policy_payload={}, version=0, status=1, is_deleted=0)
            db.add(g)
        elif expected_version is not None and g.version != expected_version:
            raise _err(412, "ETAG_MISMATCH", "授权记录版本已变化，请刷新后重试")
        g.access_level, g.granted_by_user_id, g.expires_at, g.version = al, int(granted_by_user_id), norm_exp, g.version + 1
        if policy_payload is not None:
            g.policy_payload = dict(policy_payload)
        if source_ticket_id is not None:
            g.source_ticket_id = source_ticket_id
        try:
            await db.flush()
        except IntegrityError:
            raise _err(409, "GRANT_CONFLICT", "相同主体的资产授权已存在") from None
        return g


async def get_resource_grant(db: AsyncSession, grant_id: int) -> ResourceGrant | None:
    return await db.scalar(select(_RG).where(_RG.id == int(grant_id), _RG.is_deleted == 0))


async def revoke_resource_grant(
    db: AsyncSession,
    *,
    grant_id: int | None = None,
    resource_type: _RTA | None = None,
    resource_id: int | None = None,
    grantee_type: GranteeType | str | None = None,
    grantee_id: str | int | None = None,
    expected_version: int | None = None,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
) -> bool:
    if grant_id is not None:
        filt: dict[str, Any] = {"id": int(grant_id)}
    elif resource_type is not None and resource_id is not None and grantee_type is not None and grantee_id is not None:
        filt = {
            "resource_type": _rtype(resource_type),
            "resource_id": int(resource_id),
            "grantee_type": _gtype(grantee_type),
            "grantee_id": str(grantee_id).strip(),
        }
    else:
        raise _err(400, "INVALID_GRANT_LOOKUP", "必须提供 grant_id 或完整的授权四元组（resource_type/resource_id/grantee_type/grantee_id）")
    g = await db.scalar(select(_RG).filter_by(**filt, is_deleted=0))
    if g is None:
        return False
    if (g.tenant_id is None or g.grantee_type == _GT.PLATFORM_ALL.value) and actor is not None and not actor.is_platform_admin:
        raise _err(403, "FORBIDDEN", "仅平台管理员可撤销平台级公共授权")
    if expected_version is not None and g.version != expected_version:
        raise _err(412, "ETAG_MISMATCH", "授权记录版本已变化，请刷新后重试")
    g.is_deleted, g.version = g.id, g.version + 1
    with _cross_ctx(g.tenant_id is None, "revoke_platform_resource_grant"):
        await db.flush()
    if actor_id is not None and g.tenant_id is not None:
        det = {"grant_id": g.id, "grantee_type": g.grantee_type, "grantee_id": g.grantee_id}
        audit(
            db, "resource_grant.revoked", actor_id=actor_id, tenant_id=g.tenant_id, resource_type=g.resource_type, resource_id=str(g.resource_id), details=det
        )
        await db.flush()
    await notify_grant_revoked(db, g.tenant_id, g.resource_type, str(g.resource_id), g.grantee_type, g.grantee_id)
    return True


async def revoke_all_grants_for_resource(db: AsyncSession, *, resource_type: _RTA, resource_id: int) -> int:
    grants = await list_resource_grants(db, resource_type=resource_type, resource_id=resource_id)
    if not grants:
        return 0
    for g in grants:
        g.is_deleted, g.version = g.id, g.version + 1
    with _cross_ctx(any(g.tenant_id is None for g in grants), "revoke_all_platform_resource_grants"):
        await db.flush()
    for g in grants:
        await notify_grant_revoked(db, g.tenant_id, g.resource_type, str(g.resource_id), g.grantee_type, g.grantee_id)
    return len(grants)


async def compute_share_scopes(db: AsyncSession, *, resource_type: _RTA, resource_ids: Sequence[int]) -> dict[int, tuple[str, str]]:
    uids = [int(r) for r in dict.fromkeys(resource_ids)]
    if not uids:
        return {}
    q = _active(select(_RG.resource_id, _RG.grantee_type), _rtype(resource_type), shanghai_now(naive=True), _RG.resource_id.in_(uids))
    broadest = {rid: "private" for rid in uids}
    for rid, gt in (await db.execute(q)).all():
        sc = _GT_TO_SCOPE.get(str(gt), "shared")
        if _SCOPE_RANK[sc] > _SCOPE_RANK[broadest[int(rid)]]:
            broadest[int(rid)] = sc
    return {rid: (Visibility.PUBLIC.value if sc in ("platform", "tenant") else Visibility.PRIVATE.value, sc) for rid, sc in broadest.items()}


async def list_layer_resource_grants(
    db: AsyncSession, *, tenant_id: int | None, resource_type: _RTA, resource_id: int, active_only: bool = False, now: datetime | None = None
) -> list[ResourceGrant]:
    conds = [_t_cond(tenant_id), _RG.resource_type == _rtype(resource_type), _RG.resource_id == int(resource_id), _RG.is_deleted == 0]
    if active_only:
        conds.append(_not_exp(_now(now)))
    with _cross_ctx(tenant_id is None, "list_platform_layer_resource_grants"):
        return list((await db.scalars(select(_RG).where(*conds).order_by(_RG.id.asc()))).all())


async def sync_layer_grants(
    db: AsyncSession,
    *,
    tenant_id: int | None,
    resource_type: _RTA,
    resource_id: int,
    grants_spec: Sequence[dict[str, Any]],
    keep_existing_grants: bool,
    granted_by_user_id: int,
    source_ticket_id: str | None = None,
    skill_published_version: int | None = None,
    actor: RequestActorContext | None = None,
    skip_validators: bool = False,
) -> list[ResourceGrant]:
    rt, rid = _rtype(resource_type), int(resource_id)
    skill_ver = int(skill_published_version) if rt == ResourceType.SKILL.value and skill_published_version is not None else None
    existing = await list_layer_resource_grants(db, tenant_id=tenant_id, resource_type=rt, resource_id=rid)
    res_map = {(g.grantee_type, g.grantee_id): g for g in existing} if keep_existing_grants else {}
    if keep_existing_grants and skill_ver is not None and existing:
        for g in existing:
            g.policy_payload = {**dict(g.policy_payload or {}), "max_approved_version": skill_ver}
            g.granted_by_user_id, g.version = int(granted_by_user_id), g.version + 1
            if source_ticket_id is not None:
                g.source_ticket_id = source_ticket_id
        with _cross_ctx(tenant_id is None, "refresh_platform_layer_skill_grants"):
            await db.flush()
    common: dict[str, Any] = {"tenant_id": tenant_id, "resource_type": rt, "resource_id": rid, "granted_by_user_id": granted_by_user_id}
    desired_keys: set[tuple[str, str]] = set()
    for item in grants_spec:
        payload = dict(item.get("policy_payload") or {})
        if skill_ver is not None:
            payload["max_approved_version"] = skill_ver
        g = await upsert_resource_grant(
            db,
            **common,
            grantee_type=_gtype(item["grantee_type"]),
            grantee_id=str(item.get("grantee_id") or "").strip(),
            access_level=item.get("access_level") or GrantAccessLevel.USE.value,
            policy_payload=payload,
            source_ticket_id=source_ticket_id,
            expires_at=parse_optional_expires_at(item.get("expires_at")),
            skip_validators=skip_validators,
        )
        desired_keys.add((g.grantee_type, g.grantee_id))
        res_map[(g.grantee_type, g.grantee_id)] = g
    if not keep_existing_grants:
        for old_g in existing:
            if (old_g.grantee_type, old_g.grantee_id) not in desired_keys:
                await revoke_resource_grant(db, grant_id=old_g.id, actor_id=granted_by_user_id, actor=actor)
    return sorted(res_map.values(), key=lambda g: g.id)


async def enrich_grants_display(db: AsyncSession, grants: Sequence[ResourceGrant]) -> list[ResourceGrantOut]:
    if not grants:
        return []
    org = ("org", "组织")
    kcfg = {_GT.TENANT.value: ("tenant", "租户"), _GT.ORG_UNIT.value: org, _GT.ORG_SUBTREE.value: org, _GT.ROLE.value: ("role", "角色")}
    kcfg[_GT.USER.value] = ("user", "用户")
    ids: dict[str, set[int]] = {k: set() for k in ("tenant", "org", "role", "user")}
    for g in grants:
        if (gid := str(g.grantee_id or "").strip()).isdecimal() and g.grantee_type in kcfg:
            ids[kcfg[g.grantee_type][0]].add(int(gid))
    maps: dict[str, dict[int, tuple[str | None, str | None]]] = {}
    for k, stmt in (
        ("tenant", select(Tenant.id, Tenant.name, Tenant.slug).where(Tenant.id.in_(ids["tenant"]))),
        ("org", select(OrgUnit.id, OrgUnit.name, OrgUnit.code).where(OrgUnit.id.in_(ids["org"]))),
        ("role", select(Role.id, Role.name, Role.code).where(Role.id.in_(ids["role"]))),
    ):
        maps[k] = {int(i): (str(n), str(d) if d is not None else None) for i, n, d in (await db.execute(stmt)).all()} if ids[k] else {}
    q_u = select(Admin.id, Admin.nickname, Admin.username, Admin.mail).where(Admin.id.in_(ids["user"]))
    maps["user"] = {int(i): (n or u, u or m) for i, n, u, m in (await db.execute(q_u)).all()} if ids["user"] else {}
    out: list[ResourceGrantOut] = []
    for g in grants:
        gid = str(g.grantee_id or "").strip()
        if g.grantee_type == _GT.PLATFORM_ALL.value:
            gn, gd = "全平台所有租户", "*"
        elif g.grantee_type == _GT.COLLAB_SPACE.value:
            gn, gd = f"协作空间 #{gid}", gid
        elif g.grantee_type in kcfg:
            k, lbl = kcfg[g.grantee_type]
            gn, gd = maps[k][int(gid)] if gid.isdecimal() and int(gid) in maps[k] else (f"{lbl} #{gid}", None)
        else:
            gn, gd = None, None
        out.append(ResourceGrantOut.model_validate(g).model_copy(update={"grantee_name": gn, "grantee_detail": gd}))
    return out


async def is_tenant_governance_admin(db: AsyncSession, actor: RequestActorContext) -> bool:
    if actor.is_platform_admin:
        return True
    if not actor.role_ids:
        return False
    admin_codes = (BuiltinRoleCode.TENANT_ADMIN.value, BuiltinRoleCode.TENANT_SEC_ADMIN.value)
    return (await db.scalar(select(Role.code).where(Role.id.in_(actor.role_ids), Role.is_deleted == 0, Role.code.in_(admin_codes)).limit(1))) is not None


def evaluate_mcp_grant_access(
    grants: Sequence[ResourceGrant], *, tool_name: str, connection_share_credentials: bool, has_user_secret: bool, connection_has_credentials: bool
) -> dict[str, Any]:
    matching: list[tuple[bool, str]] = []
    for g in grants:
        p = g.policy_payload or {}
        if str(p.get("selection_mode") or "all") == "selected" and tool_name not in (p.get("allowed_tool_names") or []):
            continue
        allows = bool(p["allow_credentials"]) if "allow_credentials" in p else bool(connection_share_credentials)
        rt = p.get("access_tier")
        tier = _TAM.INHERIT.value if rt is None else (str(rt) if str(rt) in _TIER_RANK else _TAM.READ_ONLY.value)
        matching.append((allows, tier))
    if not matching:
        return {"allowed": False, "allow_credentials": False, "grant_access_tier": _TAM.READ_ONLY.value}
    ct = [t for a, t in matching if a] if bool(connection_has_credentials) and not bool(has_user_secret) else None
    best = max(ct or (t for _, t in matching), key=_TIER_RANK.__getitem__)
    return {"allowed": True, "allow_credentials": ct != [], "grant_access_tier": best}


def resolve_skill_max_approved_version(grants: Sequence[ResourceGrant], *, current_version: int, has_scripts: bool) -> int | None:
    if not grants or current_version <= 0:
        return None
    best: int | None = None
    for g in grants:
        raw = (g.policy_payload or {}).get("max_approved_version")
        cand = raw if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 1 else (current_version if raw is None and not has_scripts else None)
        if cand is not None and (best is None or cand > best):
            best = cand
    return None if best is None else min(current_version, best)
