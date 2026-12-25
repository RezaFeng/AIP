# -*- coding: utf-8 -*-
"""多租户管理、组织架构树、租户成员与组织归属领域服务。"""

from collections import defaultdict
from collections.abc import Sequence
from typing import Any
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import BuiltinRoleCode, OrgSyncMode, OrgUnitKind, PermissionCode, RoleSubjectType, TenantKind, TenantMemberStatus
from app.core.security import RequestActorContext, utc_now
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import session_read_cache, tx_advisory_lock
from app.models.auth import Admin, AuthSession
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
from app.services.auth.hooks import audit, notify_member_deactivated, notify_member_org_changed
from app.services.auth.rbac import ensure_builtin_roles, ensure_user_role_binding

MAX_ORG_DEPTH = 12
_OU, _TM, _MA, _RB = OrgUnit, TenantMember, MemberOrgAffiliation, RoleBinding
_LIVE: dict[str, Any] = {"version": 1, "status": 1, "is_deleted": 0}


def _err(status: int, code: str, detail: str) -> CustomException:
    return CustomException(status_code=status, error_code=code, detail=detail)


def _audit(db: AsyncSession, action: str, actor_id: int, tid: int, rtype: str, rid: int, det: dict[str, Any] | None = None, tgt: int | None = None) -> None:
    audit(db, action, actor_id=actor_id, target_id=tgt, tenant_id=tid, resource_type=rtype, resource_id=str(rid), details=det)


async def _lock_org_tree(db: AsyncSession, tenant_id: int) -> None:
    await tx_advisory_lock(db, f"org_tree:{int(tenant_id)}")


def _pending_org_code() -> str:
    return f"__pending_{uuid4().hex[:16]}"


async def _allocate_auto_org_code(db: AsyncSession, *, tenant_id: int, org_id: int) -> str:
    cand = f"ORG-{org_id:06d}"
    for _ in range(8):
        if await db.scalar(select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.code == cand, _OU.id != org_id, _OU.is_deleted == 0)) is None:
            return cand
        cand = f"ORG-{org_id:06d}-{uuid4().hex[:4].upper()}"
    return f"ORG-{org_id:06d}-{uuid4().hex[:8].upper()}"


async def _lock_local_tree(db: AsyncSession, tenant_id: int) -> None:
    await _lock_org_tree(db, tenant_id)
    await _get_tenant(db, tenant_id, require_local=True)


async def _get_tenant(db: AsyncSession, tenant_id: int, *, require_local: bool = False) -> Tenant:
    t = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if t is None:
        raise _err(404, "TENANT_NOT_FOUND", "租户不存在")
    if require_local and t.org_sync_mode == OrgSyncMode.EXTERNAL_READONLY.value:
        raise _err(409, "ORG_EXTERNAL_READONLY", "当前租户组织架构由外部目录只读同步，禁止本地手工修改")
    return t


async def _get_org(db: AsyncSession, tenant_id: int, org_unit_id: int, *, expected_version: int | None = None) -> OrgUnit:
    org = await db.scalar(select(_OU).where(_OU.tenant_id == tenant_id, _OU.id == org_unit_id, _OU.is_deleted == 0))
    if org is None:
        raise _err(404, "ORG_UNIT_NOT_FOUND", "组织单元不存在")
    if expected_version is not None and org.version != expected_version:
        raise _err(412, "ETAG_MISMATCH", "组织单元版本已变化，请刷新后重试")
    return org


async def _get_member(db: AsyncSession, tenant_id: int, user_id: int, *, expected_version: int | None = None) -> TenantMember:
    m = await db.scalar(select(_TM).where(_TM.tenant_id == tenant_id, _TM.user_id == user_id, _TM.is_deleted == 0))
    if m is None:
        raise _err(404, "MEMBER_NOT_FOUND", "租户成员不存在")
    if expected_version is not None and m.version != expected_version:
        raise _err(412, "ETAG_MISMATCH", "成员版本已变化，请刷新后重试")
    return m


async def _check_unique(db: AsyncSession, stmt: Any, code: str, detail: str) -> None:
    if await db.scalar(stmt) is not None:
        raise _err(409, code, detail)


async def _soft_delete_org_if_empty(db: AsyncSession, tenant_id: int, node: OrgUnit, *, raise_on_busy: bool) -> bool:
    if await db.scalar(select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.parent_id == node.id, _OU.is_deleted == 0).limit(1)) is not None:
        if raise_on_busy:
            raise _err(409, "ORG_HAS_CHILDREN", "该组织下仍存在子组织，请先迁移或删除子组织")
        return False
    on = (_TM.tenant_id == _MA.tenant_id) & (_TM.user_id == _MA.user_id)
    conds = (
        _MA.tenant_id == tenant_id,
        _MA.org_unit_id == node.id,
        _MA.is_deleted == 0,
        _TM.is_deleted == 0,
        _TM.member_status == TenantMemberStatus.ACTIVE.value,
    )
    if await db.scalar(select(_MA.id).join(_TM, on).where(*conds).limit(1)) is not None:
        if raise_on_busy:
            raise _err(409, "ORG_HAS_MEMBERS", "该组织下仍存在活跃成员，请先调整成员组织归属")
        return False
    node.is_deleted, node.version = node.id, node.version + 1
    org_subj = _RB.subject_type.in_((RoleSubjectType.ORG_UNIT.value, RoleSubjectType.ORG_SUBTREE.value))
    await db.execute(
        update(_RB)
        .where(_RB.tenant_id == tenant_id, _RB.is_deleted == 0, or_(org_subj & (_RB.subject_id == node.id), _RB.scope_org_unit_id == node.id))
        .values(is_deleted=_RB.id)
    )
    return True


async def _replace_affs(db: AsyncSession, tenant_id: int, user_id: int, desired: Sequence[tuple[int, bool, str | None]]) -> None:
    await db.execute(update(_MA).where(_MA.tenant_id == tenant_id, _MA.user_id == user_id, _MA.is_deleted == 0).values(is_deleted=_MA.id))
    await db.flush()
    for oid, is_prim, pos in desired:
        db.add(_MA(tenant_id=tenant_id, user_id=user_id, org_unit_id=oid, is_primary=is_prim, position_title=pos, status=1, is_deleted=0))


async def ensure_default_tenant(db: AsyncSession) -> tuple[Tenant, OrgUnit]:
    t = await db.get(Tenant, 1)
    if t is None:
        kind, mode = TenantKind.ENTERPRISE.value, OrgSyncMode.LOCAL.value
        t = Tenant(id=1, slug="default", name="默认租户", kind=kind, org_sync_mode=mode, idp_config={}, quota_policy={}, governance_policy={}, **_LIVE)
        db.add(t)
        await db.flush()
    root = await db.scalar(select(_OU).where(_OU.tenant_id == t.id, _OU.parent_id.is_(None), _OU.is_deleted == 0).order_by(_OU.id.asc()).limit(1))
    if root is None:
        kind = OrgUnitKind.COMPANY.value
        root = _OU(id=1, tenant_id=t.id, parent_id=None, code="root", name="总部", unit_kind=kind, path="/1/", depth=1, sort_order=0, **_LIVE)
        db.add(root)
        await db.flush()
    return t, root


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
    m = await db.scalar(select(_TM).where(_TM.tenant_id == tenant_id, _TM.user_id == user_id, _TM.is_deleted == 0))
    if m is None:
        now, active = shanghai_now(naive=True), TenantMemberStatus.ACTIVE.value
        m = _TM(tenant_id=tenant_id, user_id=user_id, employee_no=employee_no, member_status=active, joined_at=now, **_LIVE)
        db.add(m)
        await db.flush()
    q_root = select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.parent_id.is_(None), _OU.is_deleted == 0).order_by(_OU.id.asc()).limit(1)
    oid = primary_org_unit_id or await db.scalar(q_root)
    if oid is not None:
        if await db.scalar(select(_MA.id).where(_MA.tenant_id == tenant_id, _MA.user_id == user_id, _MA.is_primary.is_(True), _MA.is_deleted == 0)) is None:
            db.add(_MA(tenant_id=tenant_id, user_id=user_id, org_unit_id=oid, is_primary=True, position_title=position_title, status=1, is_deleted=0))
            await db.flush()
    if role_codes:
        bmap = await ensure_builtin_roles(db)
        for code in role_codes:
            if (role := bmap.get(code)) is not None:
                await ensure_user_role_binding(db, tenant_id=tenant_id, user_id=user_id, role_id=role.id)
    return m


async def _handle_deactivated(db: AsyncSession, *, tenant_id: int, user_id: int) -> None:
    now = utc_now()
    with system_cross_tenant_scope("member_deactivation_fallback_tenant"):
        active = _TM.member_status == TenantMemberStatus.ACTIVE.value
        conds = (_TM.user_id == user_id, _TM.tenant_id != tenant_id, active, _TM.is_deleted == 0, Tenant.is_deleted == 0, Tenant.status == 1)
        fb_tid = await db.scalar(select(_TM.tenant_id).join(Tenant, Tenant.id == _TM.tenant_id).where(*conds).order_by(_TM.tenant_id.asc()).limit(1))
    q_s = select(AuthSession).where(AuthSession.admin_id == user_id, AuthSession.active_tenant_id == tenant_id, AuthSession.revoked_at.is_(None))
    for s in (await db.scalars(q_s)).all():
        if fb_tid is None or s.locked_tenant_id == tenant_id:
            s.revoked_at = now
        else:
            s.active_tenant_id = int(fb_tid)
    await notify_member_deactivated(db, tenant_id, user_id)


async def list_tenants(db: AsyncSession, *, page: int = 1, page_size: int = 20, q: str | None = None, status: int | None = None) -> TenantPageOut:
    conds = [Tenant.is_deleted == 0]
    if q and q.strip():
        pat = f"%{q.strip().lower()}%"
        conds.append(or_(func.lower(Tenant.slug).like(pat), func.lower(Tenant.name).like(pat)))
    if status is not None:
        conds.append(Tenant.status == status)
    total = await db.scalar(select(func.count()).select_from(Tenant).where(*conds))
    rows = (await db.scalars(select(Tenant).where(*conds).order_by(Tenant.id.asc()).offset((page - 1) * page_size).limit(page_size))).all()
    return TenantPageOut(items=[TenantOut.model_validate(i) for i in rows], total=int(total or 0), page=page, page_size=page_size)


async def get_tenant(db: AsyncSession, tenant_id: int) -> TenantOut:
    return TenantOut.model_validate(await _get_tenant(db, tenant_id))


async def get_live_tenant_row(db: AsyncSession, tenant_id: int) -> Tenant | None:
    with system_cross_tenant_scope("live_tenant_policy_lookup"):
        return await db.scalar(select(Tenant).where(Tenant.id == int(tenant_id)).execution_options(populate_existing=True))


async def _get_tenant_policy_snapshot(db: AsyncSession, tenant_id: int) -> tuple[str, dict[str, Any] | None, dict[str, Any] | None]:
    """按列投影读取租户不可变策略快照并接入事务级只读复用，不触发 populate_existing 覆盖未刷盘实体。"""
    tid = int(tenant_id)
    cache = session_read_cache(db)
    cache_key = ("tenant_policy_snap", tid)
    if (cached := cache.get(cache_key)) is not None:
        return cached
    row = (
        await db.execute(select(Tenant.slug, Tenant.quota_policy, Tenant.governance_policy).where(Tenant.id == tid, Tenant.is_deleted == 0).limit(1))
    ).first()
    snap = (
        (str(row[0] or ""), row[1] if isinstance(row[1], dict) else None, row[2] if isinstance(row[2], dict) else None) if row is not None else ("", None, None)
    )
    cache[cache_key] = snap
    return snap


async def has_any_tenant_member_record(db: AsyncSession) -> bool:
    with system_cross_tenant_scope("live_tenant_member_table_probe"):
        return (await db.scalar(select(_TM.id).limit(1).execution_options(populate_existing=True))) is not None


async def create_tenant(db: AsyncSession, *, actor_id: int, body: TenantCreateIn) -> TenantOut:
    slug = body.slug.strip().lower()
    await _check_unique(db, select(Tenant.id).where(Tenant.slug == slug, Tenant.is_deleted == 0), "TENANT_SLUG_CONFLICT", "租户标识已被占用")
    policies = {k: dict(getattr(body, k)) for k in ("idp_config", "quota_policy", "governance_policy")}
    t = Tenant(slug=slug, name=body.name.strip(), kind=body.kind.value, org_sync_mode=body.org_sync_mode.value, **policies, **_LIVE)
    db.add(t)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "TENANT_SLUG_CONFLICT", "租户标识已被占用") from None
    with tenant_scope(t.id):
        rname, kind = body.root_org_name.strip(), OrgUnitKind.COMPANY.value
        root = _OU(tenant_id=t.id, parent_id=None, code=_pending_org_code(), name=rname, unit_kind=kind, path="/", depth=1, sort_order=0, **_LIVE)
        db.add(root)
        await db.flush()
        root.code, root.path = f"ORG-{root.id:06d}", f"/{root.id}/"
        await enroll_tenant_member(db, tenant_id=t.id, user_id=actor_id, primary_org_unit_id=root.id, role_codes=(BuiltinRoleCode.TENANT_ADMIN.value,))
        _audit(db, "tenant.created", actor_id, t.id, "tenant", t.id, {"slug": t.slug, "name": t.name})
        await db.commit()
    await db.refresh(t)
    return TenantOut.model_validate(t)


async def update_tenant(db: AsyncSession, *, tenant_id: int, actor_id: int, body: TenantUpdateIn, expected_version: int) -> TenantOut:
    t = await _get_tenant(db, tenant_id)
    if t.version != expected_version:
        raise _err(412, "ETAG_MISMATCH", "租户版本已变化，请刷新后重试")
    fields = body.model_fields_set
    if "status" in fields and body.status == 0 and t.id == 1:
        raise _err(409, "DEFAULT_TENANT_PROTECTED", "默认租户不允许停用")
    if "name" in fields and body.name is not None:
        t.name = body.name.strip()
    if "org_sync_mode" in fields and body.org_sync_mode is not None:
        t.org_sync_mode = body.org_sync_mode.value
    for k in ("idp_config", "quota_policy", "governance_policy"):
        if k in fields and (val := getattr(body, k)) is not None:
            setattr(t, k, dict(val))
    if "status" in fields and body.status is not None:
        t.status = body.status
    t.version += 1
    with tenant_scope(t.id):
        _audit(db, "tenant.updated", actor_id, t.id, "tenant", t.id, {"fields": sorted(fields)})
        await db.commit()
    await db.refresh(t)
    return TenantOut.model_validate(t)


async def list_org_units(db: AsyncSession, *, tenant_id: int) -> list[OrgUnitOut]:
    q = select(_OU).where(_OU.tenant_id == tenant_id, _OU.is_deleted == 0).order_by(_OU.depth.asc(), _OU.sort_order.asc(), _OU.id.asc())
    return [OrgUnitOut.model_validate(r) for r in (await db.scalars(q)).all()]


async def create_org_unit(db: AsyncSession, *, tenant_id: int, actor_id: int, body: OrgUnitCreateIn) -> OrgUnitOut:
    await _lock_local_tree(db, tenant_id)
    parent: OrgUnit | None = None
    if body.parent_id is not None:
        parent = await db.scalar(select(_OU).where(_OU.tenant_id == tenant_id, _OU.id == body.parent_id, _OU.is_deleted == 0))
        if parent is None:
            raise _err(404, "PARENT_ORG_NOT_FOUND", "上级组织单元不存在")
        if (new_depth := parent.depth + 1) > MAX_ORG_DEPTH:
            raise _err(422, "ORG_DEPTH_LIMIT_EXCEEDED", f"组织架构层级不能超过 {MAX_ORG_DEPTH} 层")
    else:
        q_root = select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.parent_id.is_(None), _OU.is_deleted == 0)
        await _check_unique(db, q_root, "ROOT_ORG_ALREADY_EXISTS", "租户已存在根组织，请指定上级组织 parent_id")
        new_depth = 1
    if body.external_id:
        q_ext = select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.external_id == body.external_id, _OU.is_deleted == 0)
        await _check_unique(db, q_ext, "ORG_EXTERNAL_ID_CONFLICT", "外部组织映射 ID 已存在")
    pid, name, kind = parent.id if parent else None, body.name.strip(), body.unit_kind.value
    extra = {"sort_order": body.sort_order, "leader_user_id": body.leader_user_id, "external_id": body.external_id}
    org = _OU(tenant_id=tenant_id, parent_id=pid, code=_pending_org_code(), name=name, unit_kind=kind, path="/", depth=new_depth, **extra, **_LIVE)
    db.add(org)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "ORG_CONFLICT", "组织编码或外部 ID 冲突") from None
    org.code = await _allocate_auto_org_code(db, tenant_id=tenant_id, org_id=org.id)
    org.path = f"{parent.path}{org.id}/" if parent else f"/{org.id}/"
    _audit(db, "org_unit.created", actor_id, tenant_id, "org_unit", org.id, {"code": org.code, "parent_id": org.parent_id, "path": org.path})
    await db.commit()
    await db.refresh(org)
    return OrgUnitOut.model_validate(org)


async def update_org_unit(db: AsyncSession, *, tenant_id: int, org_unit_id: int, actor_id: int, body: OrgUnitUpdateIn, expected_version: int) -> OrgUnitOut:
    await _lock_local_tree(db, tenant_id)
    org = await _get_org(db, tenant_id, org_unit_id, expected_version=expected_version)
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
            q_ext = select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.external_id == body.external_id, _OU.id != org.id, _OU.is_deleted == 0)
            await _check_unique(db, q_ext, "ORG_EXTERNAL_ID_CONFLICT", "外部组织映射 ID 已存在")
        org.external_id = body.external_id
    org.version += 1
    _audit(db, "org_unit.updated", actor_id, tenant_id, "org_unit", org.id, {"fields": sorted(fields)})
    await db.commit()
    await db.refresh(org)
    return OrgUnitOut.model_validate(org)


async def move_org_unit(db: AsyncSession, *, tenant_id: int, org_unit_id: int, actor_id: int, new_parent_id: int, expected_version: int) -> OrgUnitOut:
    await _lock_local_tree(db, tenant_id)
    node = await _get_org(db, tenant_id, org_unit_id, expected_version=expected_version)
    if node.parent_id is None:
        raise _err(409, "ROOT_ORG_CANNOT_MOVE", "根组织单元不允许移动")
    np = await db.scalar(select(_OU).where(_OU.tenant_id == tenant_id, _OU.id == new_parent_id, _OU.is_deleted == 0))
    if np is None:
        raise _err(404, "PARENT_ORG_NOT_FOUND", "目标上级组织单元不存在")
    if np.id == node.id or np.path.startswith(node.path):
        raise _err(409, "ORG_CYCLE_DETECTED", "不能将组织移动到自身或其下级子组织下")
    subtree = list((await db.scalars(select(_OU).where(_OU.tenant_id == tenant_id, _OU.is_deleted == 0, _OU.path.like(f"{node.path}%")))).all())
    if np.depth + 1 + max((r.depth - node.depth for r in subtree), default=0) > MAX_ORG_DEPTH:
        raise _err(422, "ORG_DEPTH_LIMIT_EXCEEDED", f"移动后子树最大深度超过限制（{MAX_ORG_DEPTH} 层）")
    old_p, new_p, delta = node.path, f"{np.path}{node.id}/", (np.depth + 1) - node.depth
    for row in subtree:
        row.path, row.depth, row.version = new_p + row.path[len(old_p) :], row.depth + delta, row.version + 1
    node.parent_id = np.id
    _audit(db, "org_unit.moved", actor_id, tenant_id, "org_unit", node.id, {"old_path": old_p, "new_path": new_p, "new_parent_id": np.id})
    await db.commit()
    await db.refresh(node)
    return OrgUnitOut.model_validate(node)


async def delete_org_unit(db: AsyncSession, *, tenant_id: int, org_unit_id: int, actor_id: int, expected_version: int) -> None:
    await _lock_local_tree(db, tenant_id)
    node = await _get_org(db, tenant_id, org_unit_id, expected_version=expected_version)
    if node.parent_id is None:
        raise _err(409, "ROOT_ORG_PROTECTED", "根组织单元不允许删除")
    await _soft_delete_org_if_empty(db, tenant_id, node, raise_on_busy=True)
    _audit(db, "org_unit.deleted", actor_id, tenant_id, "org_unit", node.id, {"code": node.code, "path": node.path})
    await db.commit()


async def _build_members_out(db: AsyncSession, tenant_id: int, pairs: Sequence[tuple[TenantMember, Admin | None]]) -> list[TenantMemberOut]:
    if not pairs:
        return []
    uids = [int(m.user_id) for m, _ in pairs]
    missing = [int(m.user_id) for m, u in pairs if u is None]
    admins = {a.id: a for a in (await db.scalars(select(Admin).where(Admin.id.in_(missing)))).all()} if missing else {}
    q_aff = (
        select(_MA, _OU)
        .join(_OU, _OU.id == _MA.org_unit_id)
        .where(_MA.tenant_id == tenant_id, _MA.user_id.in_(uids), _MA.is_deleted == 0, _OU.tenant_id == tenant_id, _OU.is_deleted == 0)
        .order_by(_MA.is_primary.desc(), _OU.id.asc())
    )
    affs_by_uid: dict[int, list[MemberOrgAffiliationOut]] = defaultdict(list)
    for aff, o in (await db.execute(q_aff)).all():
        out = MemberOrgAffiliationOut(
            id=aff.id, org_unit_id=o.id, org_code=o.code, org_name=o.name, org_path=o.path, is_primary=aff.is_primary, position_title=aff.position_title
        )
        affs_by_uid[int(aff.user_id)].append(out)
    return [
        TenantMemberOut(
            id=m.id,
            tenant_id=m.tenant_id,
            user_id=m.user_id,
            username=(a.username if a else None),
            nickname=(a.nickname if a else None),
            mail=(a.mail if a else None),
            employee_no=m.employee_no,
            member_status=TenantMemberStatus(m.member_status),
            joined_at=m.joined_at,
            version=m.version,
            affiliations=affs_by_uid.get(int(m.user_id), []),
        )
        for m, u in pairs
        for a in (u if u is not None else admins.get(int(m.user_id)),)
    ]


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
    conds = [_TM.tenant_id == tenant_id, _TM.is_deleted == 0, Admin.is_deleted == 0]
    if q and q.strip():
        pat = f"%{q.strip().lower()}%"
        conds.append(or_(*(func.lower(c).like(pat) for c in (Admin.username, Admin.nickname, Admin.mail, _TM.employee_no))))
    if member_status is not None:
        conds.append(_TM.member_status == member_status.value)
    if org_unit_id is not None:
        target = await db.scalar(select(_OU).where(_OU.tenant_id == tenant_id, _OU.id == org_unit_id, _OU.is_deleted == 0))
        if target is None:
            return TenantMemberPageOut(items=[], total=0, page=page, page_size=page_size)
        sub_uids = (
            select(_MA.user_id)
            .join(_OU, _OU.id == _MA.org_unit_id)
            .where(_MA.tenant_id == tenant_id, _MA.is_deleted == 0, _OU.tenant_id == tenant_id, _OU.is_deleted == 0, _OU.path.like(f"{target.path}%"))
        )
        conds.append(_TM.user_id.in_(sub_uids))
    total = await db.scalar(select(func.count()).select_from(_TM).join(Admin, Admin.id == _TM.user_id).where(*conds))
    q_rows = select(_TM, Admin).join(Admin, Admin.id == _TM.user_id).where(*conds).order_by(_TM.id.asc()).offset((page - 1) * page_size).limit(page_size)
    rows = (await db.execute(q_rows)).all()
    return TenantMemberPageOut(items=await _build_members_out(db, tenant_id, [(m, u) for m, u in rows]), total=int(total or 0), page=page, page_size=page_size)


async def add_tenant_member(db: AsyncSession, *, tenant_id: int, actor_id: int, body: TenantMemberAddIn) -> TenantMemberOut:
    user = await db.get(Admin, body.user_id)
    if user is None or user.is_deleted != 0:
        raise _err(404, "USER_NOT_FOUND", "用户不存在")
    q_mem = select(_TM.id).where(_TM.tenant_id == tenant_id, _TM.user_id == body.user_id, _TM.is_deleted == 0)
    await _check_unique(db, q_mem, "MEMBER_ALREADY_EXISTS", "该用户已是当前租户成员")
    if body.employee_no:
        q_no = select(_TM.id).where(_TM.tenant_id == tenant_id, _TM.employee_no == body.employee_no, _TM.is_deleted == 0)
        await _check_unique(db, q_no, "EMPLOYEE_NO_CONFLICT", "租户内工号已被占用")
    if (poid := body.primary_org_unit_id) is not None:
        await _get_org(db, tenant_id, poid)
    m = await enroll_tenant_member(
        db, tenant_id=tenant_id, user_id=body.user_id, employee_no=body.employee_no, primary_org_unit_id=poid, position_title=body.position_title
    )
    for rid in dict.fromkeys(body.role_ids):
        role = await db.scalar(select(Role).where(Role.id == rid, Role.is_deleted == 0, or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None))))
        if role is None:
            raise _err(404, "ROLE_NOT_FOUND", f"角色 #{rid} 不存在")
        await ensure_user_role_binding(db, tenant_id=tenant_id, user_id=body.user_id, role_id=role.id)
    det = {"employee_no": m.employee_no, "role_ids": list(body.role_ids)}
    _audit(db, "tenant_member.added", actor_id, tenant_id, "tenant_member", m.id, det, tgt=body.user_id)
    await db.commit()
    await db.refresh(m)
    return (await _build_members_out(db, tenant_id, [(m, user)]))[0]


async def update_tenant_member(
    db: AsyncSession, *, tenant_id: int, user_id: int, actor_id: int, body: TenantMemberUpdateIn, expected_version: int
) -> TenantMemberOut:
    m = await _get_member(db, tenant_id, user_id, expected_version=expected_version)
    fields = body.model_fields_set
    if "employee_no" in fields:
        if body.employee_no:
            q_no = select(_TM.id).where(_TM.tenant_id == tenant_id, _TM.employee_no == body.employee_no, _TM.id != m.id, _TM.is_deleted == 0)
            await _check_unique(db, q_no, "EMPLOYEE_NO_CONFLICT", "租户内工号已被占用")
        m.employee_no = body.employee_no
    was_active = m.member_status == TenantMemberStatus.ACTIVE.value
    if "member_status" in fields and body.member_status is not None:
        m.member_status = body.member_status.value
    m.version += 1
    if was_active and m.member_status == TenantMemberStatus.SUSPENDED.value:
        await _handle_deactivated(db, tenant_id=tenant_id, user_id=user_id)
    det = {"member_status": m.member_status, "employee_no": m.employee_no}
    _audit(db, "tenant_member.updated", actor_id, tenant_id, "tenant_member", m.id, det, tgt=user_id)
    await db.commit()
    await db.refresh(m)
    return (await _build_members_out(db, tenant_id, [(m, None)]))[0]


async def remove_tenant_member(db: AsyncSession, *, tenant_id: int, user_id: int, actor_id: int, expected_version: int) -> None:
    m = await _get_member(db, tenant_id, user_id, expected_version=expected_version)
    if user_id == actor_id:
        raise _err(409, "SELF_REMOVE_FORBIDDEN", "不能将当前操作人自身移出租户")
    m.is_deleted, m.member_status, m.version = m.id, TenantMemberStatus.SUSPENDED.value, m.version + 1
    await db.execute(update(_MA).where(_MA.tenant_id == tenant_id, _MA.user_id == user_id, _MA.is_deleted == 0).values(is_deleted=_MA.id))
    await db.execute(
        update(_RB)
        .where(_RB.tenant_id == tenant_id, _RB.subject_type == RoleSubjectType.USER.value, _RB.subject_id == user_id, _RB.is_deleted == 0)
        .values(is_deleted=_RB.id)
    )
    await _handle_deactivated(db, tenant_id=tenant_id, user_id=user_id)
    _audit(db, "tenant_member.removed", actor_id, tenant_id, "tenant_member", m.id, tgt=user_id)
    await db.commit()


async def set_member_org_affiliations(db: AsyncSession, *, tenant_id: int, user_id: int, actor_id: int, body: MemberOrgAffiliationsSetIn) -> TenantMemberOut:
    m = await _get_member(db, tenant_id, user_id)
    if sum(1 for i in body.affiliations if i.is_primary) != 1:
        raise _err(422, "INVALID_PRIMARY_ORG", "成员在租户内必须有且仅有一个主归属组织（is_primary=true）")
    org_ids = [i.org_unit_id for i in body.affiliations]
    if len(set(org_ids)) != len(org_ids):
        raise _err(422, "DUPLICATE_ORG_AFFILIATION", "组织归属列表中存在重复的 org_unit_id")
    valid = set((await db.scalars(select(_OU.id).where(_OU.tenant_id == tenant_id, _OU.id.in_(org_ids), _OU.is_deleted == 0))).all())
    if missing := set(org_ids) - valid:
        raise _err(404, "ORG_UNIT_NOT_FOUND", f"组织单元不存在: {sorted(missing)}")
    await _replace_affs(db, tenant_id, user_id, [(i.org_unit_id, i.is_primary, i.position_title) for i in body.affiliations])
    m.version += 1
    await notify_member_org_changed(db, tenant_id, user_id)
    _audit(db, "tenant_member.orgs_updated", actor_id, tenant_id, "tenant_member", m.id, {"org_unit_ids": org_ids}, tgt=user_id)
    await db.commit()
    await db.refresh(m)
    return (await _build_members_out(db, tenant_id, [(m, None)]))[0]


async def get_tenant_caller_identity(db: AsyncSession, *, tenant_id: int, user_id: int) -> tuple[str, str, str]:
    tid, uid = int(tenant_id), int(user_id)
    cache = session_read_cache(db)
    cache_key = ("tenant_caller_identity", tid, uid)
    if (cached := cache.get(cache_key)) is not None:
        return cached
    slug, _, _ = await _get_tenant_policy_snapshot(db, tid)
    with tenant_scope(tid):
        emp_subq = select(_TM.employee_no).where(_TM.tenant_id == tid, _TM.user_id == uid, _TM.is_deleted == 0).limit(1).scalar_subquery()
        org_subq = (
            select(_OU.code)
            .join(_MA, _MA.org_unit_id == _OU.id)
            .where(_MA.tenant_id == tid, _MA.user_id == uid, _MA.is_primary.is_(True), _MA.is_deleted == 0, _OU.is_deleted == 0)
            .limit(1)
            .scalar_subquery()
        )
        row = (await db.execute(select(emp_subq, org_subq))).first()
    res = (slug, str(row[0] or "") if row else "", str(row[1] or "") if row else "")
    cache[cache_key] = res
    return res


async def get_tenant_max_model_concurrency(db: AsyncSession, tenant_id: int) -> int | None:
    _, p, _ = await _get_tenant_policy_snapshot(db, tenant_id)
    raw = p.get("max_model_concurrency") if isinstance(p, dict) else None
    return raw if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0 else None


async def get_tenant_trusted_4a_passthrough_hosts(db: AsyncSession, tenant_id: int) -> list[str]:
    _, _, p = await _get_tenant_policy_snapshot(db, tenant_id)
    raw = p.get("trusted_4a_passthrough_hosts") if isinstance(p, dict) else None
    return [str(i).strip().lower() for i in raw if isinstance(i, str) and i.strip()] if isinstance(raw, list) else []


def _topo_sort_orgs(items: Sequence[ExternalOrgSyncUnitIn], existing_by_ext: dict[str, OrgUnit]) -> list[ExternalOrgSyncUnitIn]:
    by_ext, seen_codes = {}, set()
    for item in items:
        eid = item.external_id.strip()
        if eid in by_ext:
            raise _err(422, "ORG_SYNC_DUPLICATE_EXTERNAL_ID", f"同步数据包含重复的 external_id: {eid}")
        if item.code is not None:
            if (c := item.code.strip()) in seen_codes:
                raise _err(422, "ORG_SYNC_DUPLICATE_CODE", f"同步数据包含重复的组织编码: {c}")
            seen_codes.add(c)
        by_ext[eid] = item
    ordered, visiting, visited = [], set(), set()

    def visit(eid: str) -> None:
        if eid in visited:
            return
        if eid in visiting:
            raise _err(422, "ORG_CYCLE_DETECTED", f"外部组织树存在循环引用: {eid}")
        visiting.add(eid)
        if p_ext := (by_ext[eid].parent_external_id.strip() if by_ext[eid].parent_external_id else None):
            if p_ext in by_ext:
                visit(p_ext)
            elif p_ext not in existing_by_ext:
                raise _err(422, "PARENT_ORG_NOT_FOUND", f"组织 {eid} 引用的上级外部组织不存在: {p_ext}")
        visiting.remove(eid)
        visited.add(eid)
        ordered.append(by_ext[eid])

    for eid in by_ext:
        visit(eid)
    return ordered


async def sync_external_org_tree(db: AsyncSession, *, tenant_id: int, actor: RequestActorContext, body: ExternalOrgSyncIn) -> ExternalOrgSyncOut:
    if not actor.is_platform_admin and (actor.tenant_id != tenant_id or not actor.has_permission(PermissionCode.ORG_MANAGE)):
        raise _err(403, "FORBIDDEN", "缺少目标租户的组织架构同步管理权限")
    await _get_tenant(db, tenant_id)
    orgs_c = orgs_u = orgs_d = mems_s = mems_d = mems_o = 0
    with tenant_scope(tenant_id):
        await _lock_org_tree(db, tenant_id)
        existing = list((await db.scalars(select(_OU).where(_OU.tenant_id == tenant_id, _OU.is_deleted == 0).order_by(_OU.depth.asc(), _OU.id.asc()))).all())
        by_ext, root = {o.external_id: o for o in existing if o.external_id}, next((o for o in existing if o.parent_id is None), None)
        synced_eids: set[str] = set()

        for u in _topo_sort_orgs(body.org_units, by_ext):
            eid, p_ext = u.external_id.strip(), (u.parent_external_id.strip() if u.parent_external_id else None)
            p_code, name, kind = (u.code.strip() if u.code is not None else None), u.name.strip(), u.unit_kind.value
            synced_eids.add(eid)
            p_node: OrgUnit | None = None
            if p_ext is not None:
                if (p_node := by_ext.get(p_ext)) is None:
                    raise _err(422, "PARENT_ORG_NOT_FOUND", f"上级外部组织不存在: {p_ext}")
                if (depth := p_node.depth + 1) > MAX_ORG_DEPTH:
                    raise _err(422, "ORG_DEPTH_LIMIT_EXCEEDED", f"组织架构层级不能超过 {MAX_ORG_DEPTH} 层")
            else:
                depth = 1
            node = by_ext.get(eid)
            if node is None and p_node is None and root is not None and root.external_id is None:
                node, root.external_id = root, eid
            pid = p_node.id if p_node else None
            if node is None:
                code = p_code if p_code is not None else _pending_org_code()
                node = _OU(tenant_id=tenant_id, parent_id=pid, code=code, name=name, unit_kind=kind, path="/", depth=depth, sort_order=u.sort_order, **_LIVE)
                node.external_id = eid
                db.add(node)
                await db.flush()
                if p_code is None:
                    node.code = await _allocate_auto_org_code(db, tenant_id=tenant_id, org_id=node.id)
                node.path = f"{p_node.path}{node.id}/" if p_node else f"/{node.id}/"
                if p_node is None:
                    root = node
                orgs_c += 1
            else:
                path = f"{p_node.path}{node.id}/" if p_node else f"/{node.id}/"
                nxt = (pid, p_code if p_code is not None else node.code, name, kind, u.sort_order, path, depth)
                if (node.parent_id, node.code, node.name, node.unit_kind, node.sort_order, node.path, node.depth) != nxt:
                    node.parent_id, node.code, node.name, node.unit_kind, node.sort_order, node.path, node.depth = nxt
                    node.version += 1
                    orgs_u += 1
            by_ext[eid] = node

        for item in body.members:
            tu: Admin | None = None
            if item.user_id is not None:
                tu = await db.get(Admin, item.user_id)
            elif item.employee_no:
                q_u = select(_TM.user_id).where(_TM.tenant_id == tenant_id, _TM.employee_no == item.employee_no, _TM.is_deleted == 0)
                if (uid := await db.scalar(q_u)) is not None:
                    tu = await db.get(Admin, uid)
            if tu is None and item.username:
                ident = item.username.strip().lower()
                tu = await db.scalar(select(Admin).where(or_(func.lower(Admin.username) == ident, func.lower(Admin.mail) == ident), Admin.is_deleted == 0))
            if tu is None or tu.is_deleted != 0:
                raise _err(404, "USER_NOT_FOUND", "待同步的外部成员在平台中不存在")
            m = await db.scalar(select(_TM).where(_TM.tenant_id == tenant_id, _TM.user_id == tu.id, _TM.is_deleted == 0))
            was_active = bool(m is not None and m.member_status == TenantMemberStatus.ACTIVE.value)
            if m is None:
                m = await enroll_tenant_member(db, tenant_id=tenant_id, user_id=tu.id, employee_no=item.employee_no, role_codes=(BuiltinRoleCode.MEMBER.value,))
            elif item.employee_no is not None and m.employee_no != item.employee_no:
                m.employee_no, m.version = item.employee_no, m.version + 1
            if m.member_status != item.member_status.value:
                m.member_status, m.version = item.member_status.value, m.version + 1
            if item.primary_org_external_id is not None:
                if (p_org := by_ext.get(item.primary_org_external_id.strip())) is None:
                    raise _err(404, "ORG_UNIT_NOT_FOUND", f"成员主归属外部组织不存在: {item.primary_org_external_id}")
                desired: list[tuple[int, bool, str | None]] = [(p_org.id, True, item.position_title)]
                seen = {p_org.id}
                for s_ext in item.secondary_org_external_ids:
                    if (sec := by_ext.get(s_ext.strip())) is None:
                        raise _err(404, "ORG_UNIT_NOT_FOUND", f"成员副归属外部组织不存在: {s_ext}")
                    if sec.id not in seen:
                        desired.append((sec.id, False, None))
                        seen.add(sec.id)
                cur = (await db.scalars(select(_MA).where(_MA.tenant_id == tenant_id, _MA.user_id == tu.id, _MA.is_deleted == 0))).all()
                if {(r.org_unit_id, bool(r.is_primary)) for r in cur} != {(o, p) for o, p, _ in desired}:
                    await _replace_affs(db, tenant_id, tu.id, desired)
                    await db.flush()
                    m.version += 1
                    await notify_member_org_changed(db, tenant_id, tu.id)
                    mems_o += 1
            if was_active and m.member_status == TenantMemberStatus.SUSPENDED.value:
                await _handle_deactivated(db, tenant_id=tenant_id, user_id=tu.id)
                mems_d += 1
            mems_s += 1

        if body.prune_missing_orgs and body.org_units:
            rem = sorted(
                (n for e, n in by_ext.items() if e not in synced_eids and n.parent_id is not None and n.is_deleted == 0), key=lambda o: o.depth, reverse=True
            )
            for node in rem:
                if await _soft_delete_org_if_empty(db, tenant_id, node, raise_on_busy=False):
                    orgs_d += 1

        stats = {
            "orgs_created": orgs_c,
            "orgs_updated": orgs_u,
            "orgs_deleted": orgs_d,
            "members_synced": mems_s,
            "members_deactivated": mems_d,
            "members_org_changed": mems_o,
        }
        _audit(db, "org_unit.external_synced", actor.user_id, tenant_id, "tenant", tenant_id, stats)
        await db.commit()
    return ExternalOrgSyncOut(tenant_id=tenant_id, **stats)
