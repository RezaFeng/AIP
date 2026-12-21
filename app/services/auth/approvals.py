# -*- coding: utf-8 -*-
"""企业治理双轨组织冒泡审批状态机、待审查询与运行时单动作/会话放行审批引擎。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any, Protocol, TypeVar
from urllib.parse import urlsplit
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.governance import (
    ApprovalTicketKind, ApprovalTicketState, GrantAccessLevel, GranteeType,
    PermissionCode, ResourceType, RoleSubjectType, TenantMemberStatus,
)
from app.core.enums.tool import SessionApprovalMode, SessionApprovalScope
from app.core.registry import PluginRegistry, PluginSlot
from app.core.security import ExecutionPrincipal, RequestActorContext, parse_org_path_ids
from app.core.settings import RunRuntimeSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.governance import ApprovalTicket, Role, RoleBinding
from app.models.run import AgentRun
from app.models.tenant import MemberOrgAffiliation, OrgUnit, TenantMember
from app.schemas.governance import ApprovalTicketOut
from app.services.auth.grants import list_layer_resource_grants, parse_optional_expires_at, sync_layer_grants, validate_grantee_in_tenant
from app.services.auth.hooks import (
    get_asset_publication_adapter, notify_approval_webhook,
    register_approval_webhook_listener as register_approval_webhook_listener,
    unregister_approval_webhook_listener as unregister_approval_webhook_listener,
    validate_grant_target,
)
from app.services.auth.identity import audit

_T = TypeVar("_T")
_OUTBOUND = frozenset({
    ApprovalTicketKind.SKILL_PUBLISH.value, ApprovalTicketKind.MCP_PUBLISH.value,
    ApprovalTicketKind.AGENT_PUBLISH.value, ApprovalTicketKind.MODEL_PUBLISH.value,
})
LARGE_ARGS_REF_THRESHOLD_BYTES = 16_384
SESSION_GRANT_SCHEMA_VERSION = 2
DEFAULT_ACTION_APPROVAL_TTL_SECONDS = 24 * 3600
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

def _check(cond: Any, status: int, code: str, detail: str) -> None:
    if not cond:
        raise CustomException(status_code=status, error_code=code, detail=detail)
def _must(val: _T | None, status: int, code: str, detail: str) -> _T:
    if val is None:
        raise CustomException(status_code=status, error_code=code, detail=detail)
    return val
def _path_ids(path: str) -> list[int]:
    return [int(p) for p in path.strip("/").split("/") if p.isdecimal()]
def _enum_val(raw: Any, cls: Any, code: str = "INVALID_PARAM", detail: str = "") -> str:
    if isinstance(raw, cls):
        return str(raw.value)
    try:
        return str(cls(str(raw)).value)
    except ValueError as exc:
        raise CustomException(status_code=400, error_code=code, detail=detail or f"不支持的值：{raw}") from exc
def _audit_ticket(db: AsyncSession, actor_id: int, tid: int, ticket_id: str, action: str, details: dict[str, Any]) -> None:
    audit(db, action, actor_id=actor_id, tenant_id=tid, resource_type="approval_ticket", resource_id=ticket_id, details=details)
async def _get_ticket_row(db: AsyncSession, ticket_id: str, tenant_id: int) -> ApprovalTicket:
    T = ApprovalTicket
    stmt = select(T).where(T.id == ticket_id, T.tenant_id == tenant_id, T.is_deleted == 0)
    return _must(await db.scalar(stmt), 404, "TICKET_NOT_FOUND", "审批工单不存在")

def compute_lca_org_path(requester_path: str, target_path: str) -> tuple[int, list[int]]:
    req_ids, tgt_ids = _path_ids(requester_path), _path_ids(target_path)
    _check(req_ids and tgt_ids, 400, "INVALID_ORG_PATH", "组织物化路径格式无效")
    lca = -1
    for i, (a, b) in enumerate(zip(req_ids, tgt_ids)):
        if a != b:
            break
        lca = i
    return req_ids[max(0, lca)], list(reversed(req_ids[max(0, lca):]))

async def _load_orgs(db: AsyncSession, tid: int, *, require: bool = True) -> tuple[dict[int, OrgUnit], OrgUnit | None]:
    orgs = (await db.scalars(select(OrgUnit).where(OrgUnit.tenant_id == tid, OrgUnit.is_deleted == 0).order_by(OrgUnit.depth.asc(), OrgUnit.id.asc()))).all()
    if not orgs:
        _check(not require, 409, "ORG_TREE_MISSING", "当前租户尚未初始化组织架构")
        return {}, None
    return {o.id: o for o in orgs}, next((o for o in orgs if o.depth == 1 or o.parent_id is None), orgs[0])
async def _primary_org_id(db: AsyncSession, tid: int, uid: int, fallback: int) -> int:
    A = MemberOrgAffiliation
    stmt = select(A.org_unit_id).where(A.tenant_id == tid, A.user_id == uid, A.is_deleted == 0).order_by(A.is_primary.desc(), A.id.asc()).limit(1)
    row = (await db.execute(stmt)).first()
    return int(row[0]) if row else fallback

async def _collect_approvers(db: AsyncSession, tid: int, orgs: dict[int, OrgUnit]) -> tuple[dict[int, set[int]], set[int]]:
    M, A, S = TenantMember, MemberOrgAffiliation, RoleSubjectType
    m_stmt = select(M.user_id).where(M.tenant_id == tid, M.member_status == TenantMemberStatus.ACTIVE.value, M.is_deleted == 0)
    active = {int(u) for u in (await db.scalars(m_stmt)).all()}
    org_app = {oid: ({int(o.leader_user_id)} if o.leader_user_id is not None and int(o.leader_user_id) in active else set()) for oid, o in orgs.items()}
    direct: dict[int, set[int]] = {}
    subtree: dict[int, set[int]] = {}
    fallback: set[int] = set()
    a_stmt = select(A.user_id, OrgUnit.id, OrgUnit.path).join(OrgUnit, OrgUnit.id == A.org_unit_id).where(
        A.tenant_id == tid, A.is_deleted == 0, OrgUnit.tenant_id == tid, OrgUnit.is_deleted == 0,
    )
    for uid, oid, opath in (await db.execute(a_stmt)).all():
        if (u := int(uid)) in active:
            direct.setdefault(int(oid), set()).add(u)
            for anc in parse_org_path_ids(str(opath)):
                subtree.setdefault(anc, set()).add(u)
    b_stmt = select(RoleBinding, Role).join(Role, Role.id == RoleBinding.role_id).where(
        RoleBinding.tenant_id == tid, RoleBinding.is_deleted == 0, Role.is_deleted == 0, or_(Role.tenant_id == tid, Role.tenant_id.is_(None)),
    )
    for b, r in (await db.execute(b_stmt)).all():
        if PermissionCode.APPROVAL_REVIEW.value not in {str(p) for p in (r.permissions or ())}:
            continue
        st, sid = b.subject_type, int(b.subject_id)
        by_org = direct if st == S.ORG_UNIT.value else subtree
        matched = ({sid} & active) if st == S.USER.value else (set(by_org.get(sid, ())) if st in (S.ORG_UNIT.value, S.ORG_SUBTREE.value) else set())
        if matched and b.scope_org_unit_id == 0:
            fallback.update(matched)
        elif matched and b.scope_org_unit_id in org_app:
            org_app[b.scope_org_unit_id].update(matched)
    return org_app, fallback

def _build_chain(
    raw_oids: list[int], orgs: dict[int, OrgUnit], root: OrgUnit, org_app: dict[int, set[int]], fallback: set[int], req_uid: int,
) -> list[dict[str, Any]]:
    def _step(o: OrgUnit, st: str, app: list[int], esc: int | None, cmt: str, **ex: Any) -> dict[str, Any]:
        return {"org_unit_id": o.id, "org_code": o.code, "org_name": o.name, "status": st, "approver_user_ids": app,
                "escalated_from_org_id": esc, "decided_by_user_id": None, "decided_at": None, "comment": cmt, **ex}
    chain, pend_oids, skip_oids = [], set(), set()
    for raw_oid in raw_oids:
        if raw_oid not in orgs:
            continue
        resolved, esc_from = False, None
        for idx, cid in enumerate(reversed(_path_ids(orgs[raw_oid].path))):
            org = orgs[cid]
            all_app = set(org_app.get(cid, ())) | (fallback if cid == root.id else set())
            distinct = sorted(u for u in all_app if u != req_uid)
            if not all_app or not distinct:
                if all_app and cid not in skip_oids:
                    skip_oids.add(cid)
                    msg = "唯一审批人为申请人本人，依据职责分离（SoD）自动跳过并上浮"
                    chain.append(_step(org, "skipped_self", [], esc_from if idx > 0 else None, msg, skipped_user_id=req_uid))
                esc_from = (cid if all_app else raw_oid) if esc_from is None else esc_from
                continue
            if cid not in pend_oids:
                pend_oids.add(cid)
                chain.append(_step(org, "pending", distinct, esc_from if cid != raw_oid else None, ""))
            resolved = True
            break
        _check(resolved, 409, "NO_APPROVER_AVAILABLE", "审批链及根组织均无除申请人外的可用审批人，请配置审批角色")
    _check(any(s["status"] == "pending" for s in chain), 409, "NO_APPROVER_AVAILABLE", "审批链中不存在有效的待审节点，请配置具备审批权限的租户成员")
    return chain

async def _norm_grant_item(db: AsyncSession, *, tid: int, raw: dict[str, Any]) -> dict[str, Any]:
    _check(raw_gt := raw.get("grantee_type"), 400, "INVALID_GRANT_PAYLOAD", "申请载荷缺少 grantee_type")
    gt = _enum_val(raw_gt, GranteeType, "INVALID_GRANTEE_TYPE", f"不支持的授权主体类型：{raw_gt}")
    _check(gt != GranteeType.PLATFORM_ALL.value, 403, "FORBIDDEN", "租户审批工单禁止申请 platform_all 平台级公共授权")
    gid = str(raw.get("grantee_id") or "").strip() or (str(tid) if gt == GranteeType.TENANT.value else "")
    _check(gid, 400, "INVALID_GRANT_PAYLOAD", "申请载荷缺少 grantee_id")
    raw_lvl = raw.get("access_level") or GrantAccessLevel.USE.value
    lvl = _enum_val(raw_lvl, GrantAccessLevel, "INVALID_ACCESS_LEVEL", f"不支持的授权访问级别：{raw_lvl}")
    await validate_grantee_in_tenant(db, tenant_id=tid, grantee_type=gt, grantee_id=gid)
    raw_exp = raw.get("expires_at")
    exp = parse_optional_expires_at(raw_exp)
    exp_s = None if exp is None else (raw_exp.strip() if isinstance(raw_exp, str) else exp.isoformat())
    return {"grantee_type": gt, "grantee_id": gid, "access_level": lvl, "policy_payload": dict(raw.get("policy_payload") or {}), "expires_at": exp_s}

async def _norm_ticket_payload(
    db: AsyncSession, *, tid: int, rtype: str, rid: int, raw_payload: dict[str, Any],
) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    payload, keep = dict(raw_payload or {}), bool((raw_payload or {}).get("keep_existing_grants", False))
    _check("grants" in payload or keep, 400, "INVALID_GRANT_PAYLOAD", "申请载荷必须包含 grants 列表或启用 keep_existing_grants")
    raw_grants = payload.get("grants")
    if raw_grants is None:
        raw_grants = []
    if not isinstance(raw_grants, list):
        raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="grants 必须为列表格式")
    dedup: dict[tuple[str, str], dict[str, Any]] = {}
    for item in raw_grants:
        _check(isinstance(item, dict), 400, "INVALID_GRANT_PAYLOAD", "grants 元素必须为对象")
        norm = await _norm_grant_item(db, tid=tid, raw=item)
        dedup[(norm["grantee_type"], norm["grantee_id"])] = norm
    grants, targets = list(dedup.values()), []
    if keep:
        existing = await list_layer_resource_grants(db, tenant_id=tid, resource_type=rtype, resource_id=rid, active_only=True)
        targets.extend((g.grantee_type, g.grantee_id) for g in existing)
        _check(grants or targets, 400, "NO_EXISTING_GRANTS", "当前资产在租户下尚无存量有效授权，无法保留现有授权发起审批")
    else:
        _check(grants, 400, "INVALID_GRANT_PAYLOAD", "申请载荷至少需要指定一个授权目标")
    targets.extend((i["grantee_type"], i["grantee_id"]) for i in grants)
    payload["grants"], payload["keep_existing_grants"] = grants, keep
    return payload, list(dict.fromkeys(targets))

async def preview_approval_chain(
    db: AsyncSession, *, actor: RequestActorContext, ticket_kind: ApprovalTicketKind | str,
    grant_targets: Sequence[tuple[str, str]], target_org_id: int | None = None,
) -> tuple[list[dict[str, Any]], int, int | None]:
    kind, tid, GT = _enum_val(ticket_kind, ApprovalTicketKind), actor.tenant_id, GranteeType
    orgs, root = await _load_orgs(db, tid)
    assert root is not None
    req_oid = actor.primary_org_id if actor.primary_org_id in orgs else await _primary_org_id(db, tid, actor.user_id, root.id)
    req_org, res_tgt, raw_chain, seen = orgs[req_oid], target_org_id, [], set()
    if kind in _OUTBOUND:
        _check(grant_targets, 400, "INVALID_GRANT_PAYLOAD", "计算发布审批链至少需要一个授权目标")
        tgts: list[int] = []
        for rgt, rgid in grant_targets:
            gt, gid = GT(str(rgt)).value, str(rgid).strip()
            if gt == GT.USER.value:
                _check(gid.isdecimal(), 400, "INVALID_GRANTEE", "用户型 grantee_id 必须为正整数")
                toid = await _primary_org_id(db, tid, int(gid), root.id)
            elif gt in (GT.ORG_UNIT.value, GT.ORG_SUBTREE.value):
                _check(gid.isdecimal() and int(gid) in orgs, 404, "ORG_UNIT_NOT_FOUND", "目标组织单元不存在")
                toid = int(gid)
            else:
                toid = root.id
            is_lca = gt in (GT.USER.value, GT.ORG_UNIT.value, GT.ORG_SUBTREE.value)
            part = compute_lca_org_path(req_org.path, orgs[toid].path)[1] if is_lca else list(reversed(_path_ids(req_org.path)))
            tgts.append(toid)
            raw_chain.extend(oid for oid in part if oid not in seen)
            seen.update(part)
        res_tgt = min(tgts, key=lambda oid: (orgs[oid].depth, oid))
    else:
        _check(res_tgt is None or res_tgt in orgs, 404, "ORG_UNIT_NOT_FOUND", "目标组织单元不存在")
        dest = res_tgt if res_tgt is not None else root.id
        res_tgt, raw_chain = dest, ([req_oid] if dest == req_oid else [req_oid, dest])
    org_app, fallback = await _collect_approvers(db, tid, orgs)
    return _build_chain(raw_chain, orgs, root, org_app, fallback, actor.user_id), req_oid, res_tgt

async def create_approval_ticket(
    db: AsyncSession, *, actor: RequestActorContext, ticket_kind: ApprovalTicketKind | str,
    resource_type: ResourceType | str, resource_id: int, requested_grant_payload: dict[str, Any],
    reason: str = "", resource_version: int | None = None, target_org_id: int | None = None,
    external_oa_ref: str | None = None, skip_target_validator: bool = False,
) -> ApprovalTicket:
    kind, rtype, tid, rid = _enum_val(ticket_kind, ApprovalTicketKind), _enum_val(resource_type, ResourceType), actor.tenant_id, int(resource_id)
    if not skip_target_validator:
        _check(await validate_grant_target(db, tid, rtype, str(rid)), 404, "RESOURCE_NOT_FOUND", "目标资产不存在或不属于当前租户")
    payload, targets = await _norm_ticket_payload(db, tid=tid, rtype=rtype, rid=rid, raw_payload=requested_grant_payload)
    chain, req_oid, tgt_oid = await preview_approval_chain(db, actor=actor, ticket_kind=kind, grant_targets=targets, target_org_id=target_org_id)
    first_idx = next(i for i, s in enumerate(chain) if s["status"] == "pending")
    first_oid = int(chain[first_idx]["org_unit_id"])
    t = ApprovalTicket(
        id=str(uuid4()), tenant_id=tid, ticket_kind=kind, requester_user_id=actor.user_id, requester_org_id=req_oid, target_org_id=tgt_oid,
        resource_type=rtype, resource_id=rid, resource_version=resource_version, requested_grant_payload=payload, reason=(reason or "").strip()[:1024],
        state=ApprovalTicketState.PENDING.value, approval_chain=chain, current_step_index=first_idx, current_approver_org_id=first_oid,
        external_oa_ref=external_oa_ref.strip() if external_oa_ref else None, decided_at=None, version=1, status=1, is_deleted=0,
    )
    db.add(t)
    await db.flush()
    det = {"ticket_kind": kind, "resource_type": rtype, "resource_id": rid, "resource_version": resource_version,
           "current_approver_org_id": t.current_approver_org_id}
    _audit_ticket(db, actor.user_id, tid, t.id, "approval_ticket.created", det)
    await db.commit()
    await db.refresh(t)
    return t

def _can_review(actor: RequestActorContext, step: Mapping[str, Any], org_path: str | None) -> bool:
    return actor.user_id in (step.get("approver_user_ids") or ()) or actor.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=org_path)
def _broad_view(actor: RequestActorContext) -> bool:
    P = PermissionCode
    return actor.is_platform_admin or any(actor.has_permission(p) for p in (P.AUDIT_READ, P.TENANT_MANAGE, P.APPROVAL_REVIEW))

async def get_approval_ticket(db: AsyncSession, *, actor: RequestActorContext, ticket_id: str) -> ApprovalTicket:
    ticket = await _get_ticket_row(db, ticket_id, actor.tenant_id)
    if ticket.requester_user_id == actor.user_id or _broad_view(actor):
        return ticket
    orgs, _ = await _load_orgs(db, actor.tenant_id)
    for step in (ticket.approval_chain or ()):
        org = orgs.get(int(step.get("org_unit_id", 0)))
        if _can_review(actor, step, org.path if org else None):
            return ticket
    raise CustomException(status_code=403, error_code="FORBIDDEN", detail="无权查看该审批工单")

async def list_approval_tickets(
    db: AsyncSession, *, actor: RequestActorContext, scope: str = "mine",
    state: ApprovalTicketState | None = None, ticket_kind: ApprovalTicketKind | None = None, page: int = 1, page_size: int = 20,
) -> tuple[list[ApprovalTicket], int]:
    """按视角（mine / pending_my_review / all）基于 SQL 条件与索引分页查询审批工单列表。"""
    T, S, P = ApprovalTicket, ApprovalTicketState, PermissionCode.APPROVAL_REVIEW
    _check(scope in ("mine", "pending_my_review", "all"), 400, "INVALID_SCOPE", "scope 仅支持 mine / pending_my_review / all")
    conds: list[Any] = [T.tenant_id == actor.tenant_id, T.is_deleted == 0]
    if ticket_kind is not None:
        conds.append(T.ticket_kind == ticket_kind.value)
    if scope == "mine":
        conds.append(T.requester_user_id == actor.user_id)
    elif scope == "all":
        _check(_broad_view(actor), 403, "FORBIDDEN", "缺少查看全量审批工单的权限")
    else:
        if state is not None and state != S.PENDING:
            return [], 0
        conds.extend((T.state == S.PENDING.value, T.requester_user_id != actor.user_id))
        if not (actor.is_platform_admin or actor.has_permission(P)):
            orgs, _ = await _load_orgs(db, actor.tenant_id, require=False)
            oids = [oid for oid, o in orgs.items() if o.leader_user_id == actor.user_id or actor.has_permission(P, target_org_path=o.path)]
            if not oids:
                return [], 0
            conds.append(T.current_approver_org_id.in_(oids))
    if scope != "pending_my_review" and state is not None:
        conds.append(T.state == state.value)
    total = int(await db.scalar(select(func.count()).select_from(T).where(*conds)) or 0)
    if total == 0:
        return [], 0
    stmt = select(T).where(*conds).order_by(T.create_time.desc(), T.id.desc()).offset((page - 1) * page_size).limit(page_size)
    return list((await db.scalars(stmt)).all()), total

async def load_pending_ticket_ids_by_resource(
    db: AsyncSession, *, tenant_id: int | None, resource_type: ResourceType | str, resource_ids: Sequence[int],
) -> dict[int, str]:
    """批量查询指定资产列表的待审批工单 ID 映射 `{resource_id: ticket_id}`。"""
    T, uids = ApprovalTicket, [int(r) for r in dict.fromkeys(resource_ids) if r]
    if not uids:
        return {}
    rt = _enum_val(resource_type, ResourceType)
    conds: list[Any] = [T.resource_type == rt, T.resource_id.in_(uids), T.state == ApprovalTicketState.PENDING.value, T.is_deleted == 0]
    if tenant_id is not None:
        conds.append(T.tenant_id == int(tenant_id))
    pending: dict[int, str] = {}
    for rid, tid in (await db.execute(select(T.resource_id, T.id).where(*conds).order_by(T.create_time.desc(), T.id.desc()))).all():
        pending.setdefault(int(rid), str(tid))
    return pending

async def _load_pending(
    db: AsyncSession, actor: RequestActorContext, ticket_id: str, expected_version: int, *, not_pending: str, verify_reviewer: bool = True,
) -> tuple[ApprovalTicket, list[dict[str, Any]], int]:
    t = await _get_ticket_row(db, ticket_id, actor.tenant_id)
    _check(t.version == expected_version, 412, "ETAG_MISMATCH", "审批工单版本已变化，请刷新后重试")
    _check(t.state == ApprovalTicketState.PENDING.value, 409, "TICKET_NOT_PENDING", not_pending)
    chain, idx = [dict(s) for s in (t.approval_chain or ())], t.current_step_index
    if verify_reviewer:
        _check(actor.user_id != t.requester_user_id, 409, "SELF_APPROVAL_FORBIDDEN", "依据职责分离（SoD）原则，申请人禁止审批自己发起的工单")
        _check(0 <= idx < len(chain) and chain[idx].get("status") == "pending", 409, "TICKET_INVALID_STEP", "当前审批节点状态异常")
        orgs, _ = await _load_orgs(db, actor.tenant_id)
        org = orgs.get(int(chain[idx].get("org_unit_id", 0)))
        _check(_can_review(actor, chain[idx], org.path if org else None), 403, "FORBIDDEN", "当前账号无权审批该节点")
    return t, chain, idx

async def _finalize_ticket(
    db: AsyncSession, t: ApprovalTicket, actor: RequestActorContext, *, state: ApprovalTicketState, action: str,
    details: dict[str, Any], chain: list[dict[str, Any]] | None = None, decided_at: datetime | None = None, webhook_extra: dict[str, Any] | None = None,
) -> ApprovalTicket:
    if chain is not None:
        t.approval_chain = chain
    t.state, t.current_approver_org_id, t.decided_at = state.value, None, decided_at or shanghai_now(naive=True)
    t.version += 1
    _audit_ticket(db, actor.user_id, actor.tenant_id, t.id, action, details)
    await db.commit()
    await db.refresh(t)
    payload = {"ticket_id": t.id, "tenant_id": t.tenant_id, "ticket_kind": t.ticket_kind, "state": t.state,
               "resource_type": t.resource_type, "resource_id": t.resource_id, "external_oa_ref": t.external_oa_ref, **(webhook_extra or {})}
    await notify_approval_webhook(action, payload)
    return t

async def approve_ticket(db: AsyncSession, *, actor: RequestActorContext, ticket_id: str, expected_version: int, comment: str | None = None) -> ApprovalTicket:
    t, chain, idx = await _load_pending(db, actor, ticket_id, expected_version, not_pending="审批工单已完结，无法再次审批")
    now = shanghai_now(naive=True)
    chain[idx].update({"status": "approved", "decided_by_user_id": actor.user_id, "decided_at": now.isoformat(), "comment": (comment or "").strip()})
    if (nxt := next((i for i in range(idx + 1, len(chain)) if chain[i].get("status") == "pending"), None)) is not None:
        t.approval_chain, t.current_step_index, t.current_approver_org_id = chain, nxt, int(chain[nxt]["org_unit_id"])
        t.version += 1
        d = {"step_index": idx, "next_step_index": nxt, "next_approver_org_id": t.current_approver_org_id}
        _audit_ticket(db, actor.user_id, actor.tenant_id, t.id, "approval_ticket.step_approved", d)
        await db.commit()
        await db.refresh(t)
        return t
    req, pub_ver = dict(t.requested_grant_payload or {}), t.resource_version
    if (adp := get_asset_publication_adapter(t.resource_type)) is not None and t.ticket_kind in _OUTBOUND and not req.get("skip_commit_publication"):
        meta = await adp.inspect_asset(db, t.resource_id)
        if meta is None or meta.tenant_id is not None:
            pub_ver = await adp.commit_publication(db, t.resource_id, target_version=int(t.resource_version or 1),
                                                   snapshot=req.get("submitted_snapshot"), snapshot_sha256=req.get("snapshot_sha256"))
    raw_grants = req.get("grants")
    if raw_grants is not None and not isinstance(raw_grants, list):
        raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="授权载荷格式无效")
    specs = []
    for item in (raw_grants or ()):
        _check(isinstance(item, dict), 400, "INVALID_GRANT_PAYLOAD", "授权载荷格式无效")
        specs.append(await _norm_grant_item(db, tid=t.tenant_id, raw=item))
    synced = await sync_layer_grants(
        db, tenant_id=t.tenant_id, resource_type=t.resource_type, resource_id=t.resource_id, grants_spec=specs,
        keep_existing_grants=bool(req.get("keep_existing_grants", False)), granted_by_user_id=actor.user_id,
        source_ticket_id=t.id, skill_published_version=pub_ver if pub_ver is not None else t.resource_version, actor=actor, skip_validators=True,
    )
    first, gids = (synced[0] if synced else None), [g.id for g in synced]
    extra = {"resource_version": t.resource_version, "published_version": pub_ver, "grant_id": first.id if first else None, "grant_ids": gids}
    det = {**extra, "resource_type": t.resource_type, "resource_id": t.resource_id,
           "grantee_type": first.grantee_type if first else None, "grantee_id": first.grantee_id if first else None}
    return await _finalize_ticket(db, t, actor, state=ApprovalTicketState.APPROVED, action="approval_ticket.approved",
                                  details=det, chain=chain, decided_at=now, webhook_extra=extra)

async def reject_ticket(db: AsyncSession, *, actor: RequestActorContext, ticket_id: str, expected_version: int, comment: str | None = None) -> ApprovalTicket:
    t, chain, idx = await _load_pending(db, actor, ticket_id, expected_version, not_pending="审批工单已完结，无法驳回")
    now = shanghai_now(naive=True)
    chain[idx].update({"status": "rejected", "decided_by_user_id": actor.user_id, "decided_at": now.isoformat(), "comment": (comment or "").strip()})
    det = {"step_index": idx, "comment": chain[idx]["comment"]}
    return await _finalize_ticket(db, t, actor, state=ApprovalTicketState.REJECTED, action="approval_ticket.rejected", details=det, chain=chain, decided_at=now)

async def cancel_ticket(db: AsyncSession, *, actor: RequestActorContext, ticket_id: str, expected_version: int) -> ApprovalTicket:
    t, _, _ = await _load_pending(db, actor, ticket_id, expected_version, not_pending="仅待审批工单支持撤回", verify_reviewer=False)
    can_cancel = actor.user_id == t.requester_user_id or actor.is_platform_admin or actor.has_permission(PermissionCode.TENANT_MANAGE)
    _check(can_cancel, 403, "FORBIDDEN", "仅申请人本人或租户管理员可撤回审批工单")
    det = {"requester_user_id": t.requester_user_id}
    return await _finalize_ticket(db, t, actor, state=ApprovalTicketState.CANCELLED, action="approval_ticket.cancelled", details=det)

async def enrich_approval_tickets(db: AsyncSession, tickets: Sequence[ApprovalTicket]) -> list[ApprovalTicketOut]:
    if not tickets:
        return []
    req_ids = sorted({int(t.requester_user_id) for t in tickets})
    req_map = {int(u): (n or un) for u, n, un in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(req_ids)))).all()}
    res_map: dict[tuple[str, int], str | None] = {}
    for rt, rid in dict.fromkeys((str(t.resource_type), int(t.resource_id)) for t in tickets):
        if (adp := get_asset_publication_adapter(rt)) is not None and (meta := await adp.inspect_asset(db, rid)) is not None:
            res_map[(rt, rid)] = meta.name
    outs = []
    for t in tickets:
        rname = res_map.get((str(t.resource_type), int(t.resource_id)))
        if not rname:
            p = t.requested_grant_payload or {}
            snap = s if isinstance(s := p.get("submitted_snapshot"), dict) else {}
            cand = p.get("resource_name") or snap.get("name") or snap.get("display_name") or snap.get("title")
            rname = cand.strip() if isinstance(cand, str) and cand.strip() else None
        outs.append(ApprovalTicketOut.model_validate(t).model_copy(update={"requester_name": req_map.get(int(t.requester_user_id)), "resource_name": rname}))
    return outs

class ApprovalPolicyConflictError(RuntimeError):
    """会话审批放行策略存储不可用或版本冲突异常。"""

def _canon(v: Any) -> Any:
    if isinstance(v, Mapping):
        return {str(k): _canon(v[k]) for k in sorted(v.keys(), key=str)}
    return [_canon(x) for x in v] if isinstance(v, (list, tuple)) else v
def canonicalize_tool_arguments(args: Mapping[str, Any] | None) -> tuple[dict[str, Any], str, int]:
    norm = _canon(args if isinstance(args, Mapping) else {})
    assert isinstance(norm, dict)
    raw = json.dumps(norm, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return norm, hashlib.sha256(raw).hexdigest(), len(raw)
def _action_scope(p: ExecutionPrincipal) -> str:
    sc = p.resource_scope
    return f"{sc.scope_kind}:{sc.space_id or sc.project_id or sc.automation_id or sc.parent_run_id or p.run_owner_id}"
def _version_stem(bver: str) -> str:
    parts = bver.split(":")
    return ":".join(parts[:3]) if len(parts) >= 4 else bver

def build_action_binding_payload(
    spec: Any | None, *, principal: ExecutionPrincipal, args: Mapping[str, Any] | None, tool_name: str | None = None,
    expires_at: str | datetime | None = None, ttl_seconds: int | None = DEFAULT_ACTION_APPROVAL_TTL_SECONDS, now: datetime | None = None,
) -> dict[str, Any]:
    _, digest, size = canonicalize_tool_arguments(args)
    cname, ckind = str(spec.name if spec is not None else (tool_name or "")).strip(), str(spec.call_kind.value if spec is not None else "tool")
    b, d = (spec.binding, spec.decision) if spec is not None else (None, None)
    rt = b.resource_type if b is not None else None
    bver = b.binding_version if (b and b.binding_version) else f"{rt or 'builtin'}:{cname}:v1"
    cred = b.credential_ref if (b and b.credential_ref is not None) else f"principal:{principal.effective_principal_id}"
    if isinstance(expires_at, datetime) or (isinstance(expires_at, str) and expires_at.strip()):
        exp_s = expires_at.isoformat() if isinstance(expires_at, datetime) else expires_at.strip()
    else:
        ttl = DEFAULT_ACTION_APPROVAL_TTL_SECONDS if ttl_seconds is None else int(ttl_seconds)
        if ttl <= 0:
            raise ValueError("审批动作绑定有效期 ttl_seconds 必须为正整数")
        exp_s = ((now if now is not None else shanghai_now()) + timedelta(seconds=ttl)).isoformat()
    return {"version": 1, "tool_name": cname, "tool_identity": f"{ckind}:{cname}", "binding_version": bver, "resource_type": rt,
            "resource_id": b.resource_id if b is not None else None, "tenant_id": principal.tenant_id, "principal_fingerprint": principal.fingerprint(),
            "credential_ref": cred, "action_scope": _action_scope(principal), "policy_version": d.policy_version if d else "v1",
            "args_digest": digest, "args_bytes": size, "args_ref": f"sha256:{digest}", "expires_at": exp_s}

@dataclass(frozen=True, slots=True)
class ApprovedActionEvidence:
    interrupt_id: str
    call_id: str
    tool_name: str
    binding_version: str
    resource_type: str | None
    resource_id: str | None
    tenant_id: int
    principal_fingerprint: str
    credential_ref: str | None
    action_scope: str
    policy_version: str
    args_digest: str
    expires_at: str | None = None
    @classmethod
    def from_binding_dict(cls, interrupt_id: str, call_id: str, raw: Any) -> "ApprovedActionEvidence | None":
        if not isinstance(raw, Mapping):
            return None
        tn, bv, tid, fp, sc, dig = (raw.get(k) for k in ("tool_name", "binding_version", "tenant_id", "principal_fingerprint", "action_scope", "args_digest"))
        if (not all(isinstance(x, str) and x.strip() for x in (tn, bv, fp, sc, dig))
                or isinstance(tid, bool) or not isinstance(tid, int) or not re.fullmatch(r"[0-9a-fA-F]{64}", dig.strip())):
            return None
        opt = {k: (str(raw[k]) if raw.get(k) is not None else None) for k in ("resource_type", "resource_id", "credential_ref", "expires_at")}
        return cls(str(interrupt_id), str(call_id), tn.strip(), bv.strip(), opt["resource_type"], opt["resource_id"],
                   int(tid), fp.strip(), opt["credential_ref"], sc.strip(), str(raw.get("policy_version") or "v1"), dig.strip(), opt["expires_at"])

def validate_action_binding_expiry(binding: Any, *, now: datetime | None = None) -> bool:
    if not isinstance(binding, Mapping) or not isinstance(raw := binding.get("expires_at"), str) or not raw.strip():
        return False
    try:
        s = raw.strip()
        exp = datetime.fromisoformat(s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s)
        cur = now if now is not None else shanghai_now()
        return (exp.replace(tzinfo=_SHANGHAI_TZ) if exp.tzinfo is None else exp) > (cur.replace(tzinfo=_SHANGHAI_TZ) if cur.tzinfo is None else cur)
    except ValueError:
        return False

def validate_approved_action_binding(
    interrupt_id: str, action: Any, *, expected_tenant_id: int | None = None, now: datetime | None = None,
) -> ApprovedActionEvidence | None:
    if not isinstance(action, Mapping):
        return None
    name, cid, b = str(action.get("name") or "").strip(), str(action.get("call_id") or "").strip(), action.get("binding")
    if not name or not isinstance(b, Mapping) or (ev := ApprovedActionEvidence.from_binding_dict(interrupt_id, cid, b)) is None:
        return None
    ad, ref = action.get("args_digest"), b.get("args_ref")
    ok = (ev.tool_name == name and (expected_tenant_id is None or ev.tenant_id == int(expected_tenant_id))
          and not (isinstance(ad, str) and ad.strip() and ad.strip() != ev.args_digest)
          and not (isinstance(ref, str) and ref.strip().startswith("sha256:") and ref.strip()[7:] != ev.args_digest)
          and validate_action_binding_expiry(b, now=now))
    return ev if ok else None

def verify_action_approval_evidence(
    evidence: ApprovedActionEvidence, *, spec: Any | None, principal: ExecutionPrincipal, args_digest: str, now: datetime | None = None,
) -> bool:
    if (evidence.tenant_id != principal.tenant_id or evidence.principal_fingerprint != principal.fingerprint()
            or evidence.args_digest != args_digest or evidence.action_scope != _action_scope(principal)):
        return False
    if spec is not None:
        lb = spec.binding
        bver = lb.binding_version or f"{lb.resource_type or 'builtin'}:{spec.name}:v1"
        cred = lb.credential_ref if lb.credential_ref is not None else f"principal:{principal.effective_principal_id}"
        if (evidence.tool_name != spec.name or _version_stem(evidence.binding_version) != _version_stem(bver)
                or evidence.resource_type != lb.resource_type or evidence.resource_id != lb.resource_id or evidence.credential_ref != cred):
            return False
    return validate_action_binding_expiry({"expires_at": evidence.expires_at}, now=now)

_GrantFn = Callable[[AsyncSession, AgentRun, RunRuntimeSettings], Awaitable[dict[str, dict]]]
_Settings = RunRuntimeSettings | None
SessionGrantEventRecorder = Callable[[AsyncSession, AgentRun, dict[str, Any]], Awaitable[None]]

class ApprovalPolicyStore(Protocol):
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None: ...
    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool: ...

_SESSION_GRANT_PROVIDERS: PluginRegistry[str, _GrantFn] = PluginRegistry("auth.approvals.session_grant_providers")
_APPROVAL_POLICY_STORES: PluginRegistry[str, ApprovalPolicyStore] = PluginRegistry("auth.approvals.policy_stores")
_APPROVAL_PREVIEW_PROVIDERS: PluginRegistry[str, Callable[[dict], dict]] = PluginRegistry("auth.approvals.preview_providers")
_SESSION_GRANT_EVENT_RECORDER: PluginSlot[SessionGrantEventRecorder] = PluginSlot("auth.approvals.session_grant_event_recorder")
register_approval_preview_provider = _APPROVAL_PREVIEW_PROVIDERS.register
register_approval_policy_store = _APPROVAL_POLICY_STORES.register
unregister_approval_policy_store = _APPROVAL_POLICY_STORES.unregister
register_session_grant_provider = _SESSION_GRANT_PROVIDERS.register
unregister_session_grant_provider = _SESSION_GRANT_PROVIDERS.unregister
register_session_grant_event_recorder = _SESSION_GRANT_EVENT_RECORDER.set

def _grant_key(i: Mapping[str, Any]) -> tuple[Any, ...]:
    return (i.get("resource_type"), i.get("resource_id"), i.get("tool_name"))
def _is_v2_grant(item: Any) -> bool:
    return bool(isinstance(item, Mapping) and item.get("grant_schema_version") == SESSION_GRANT_SCHEMA_VERSION
                and all(isinstance(item.get(k), str) and item[k].strip() for k in ("tool_name", "binding_version", "principal_fingerprint", "resource_type"))
                and item.get("resource_id") is not None and isinstance(item.get("tenant_id"), int) and not isinstance(item.get("tenant_id"), bool)
                and isinstance(b := item.get("boundary"), Mapping) and isinstance(b.get("scope_kind"), str))
def _grant_matches(saved: Mapping[str, Any], cand: Mapping[str, Any]) -> bool:
    exact = ("grant_schema_version", "tool_name", "resource_type", "resource_id", "tenant_id", "principal_fingerprint", "credential_ref", "boundary")
    return (_is_v2_grant(saved) and _is_v2_grant(cand) and all(saved.get(k) == cand.get(k) for k in exact)
            and _version_stem(str(saved["binding_version"])) == _version_stem(str(cand["binding_version"])))

async def _candidates(db: AsyncSession, run: AgentRun, active: RunRuntimeSettings) -> dict[str, dict]:
    if run.require_mcp_approval or active.force_tool_approval:
        return {}
    out: dict[str, dict] = {}
    for fn in _SESSION_GRANT_PROVIDERS.values():
        out.update(await fn(db, run, active))
    return out
async def _load_policy(db: AsyncSession, run: AgentRun) -> tuple[str, str, dict | None, int] | None:
    for name, store in _APPROVAL_POLICY_STORES.items():
        if (found := await store.read(db, run)) is not None:
            return name, found[0], found[1], found[2]
    return None
def is_automation_auto_approved(run: AgentRun | None, *, run_settings: _Settings = None) -> bool:
    s = run_settings or RunRuntimeSettings()
    return bool(run and run.automation_id is not None and not run.require_mcp_approval and not s.force_tool_approval
                and run.automation_approval_policy == AutomationApprovalPolicy.AUTO_APPROVE.value)

async def allowed_session_tools(db: AsyncSession, run: AgentRun, *, run_settings: _Settings = None) -> dict[str, dict]:
    s, M = run_settings or RunRuntimeSettings(), SessionApprovalMode
    cands = await _candidates(db, run, s)
    if is_automation_auto_approved(run, run_settings=s):
        return cands
    pol = ((await _load_policy(db, run)) or (None, None, None, 0))[2] or {}
    mode = pol.get("mode")
    if mode not in (M.ALLOW_TOOLS, M.ALLOW_ALL) or (mode == M.ALLOW_ALL and (run.space_id is not None or not s.session_allow_all)):
        return {}
    saved = [i for i in (pol.get("tools") or ()) if _is_v2_grant(i)]
    return {name: tok for name, tok in cands.items() if any(_grant_matches(i, tok) for i in saved)}
async def is_session_tool_allowed(db: AsyncSession, run: AgentRun, tool_name: str, *, token: dict | None = None, run_settings: _Settings = None) -> bool:
    allowed = await allowed_session_tools(db, run, run_settings=run_settings)
    return tool_name in allowed and (_grant_matches(allowed[tool_name], token) if token is not None else True)
def _req_val(cond: Any, msg: str) -> None:
    if not cond:
        raise ValueError(msg)

async def prepare_session_grant(db: AsyncSession, run: AgentRun, actions: list[dict], scope: SessionApprovalScope, *, run_settings: _Settings = None) -> dict:
    M, Sc = SessionApprovalMode, SessionApprovalScope
    if scope == Sc.ONCE:
        return {}
    _req_val(actions, "本次审批含不可会话放行的工具或强制审批约束")
    now_aware = shanghai_now()
    if any(validate_approved_action_binding("", a, expected_tenant_id=int(run.tenant_id), now=now_aware) is None for a in actions):
        raise ApprovalPolicyConflictError("审批动作绑定缺失、结构无效或已过期，禁止写入会话放行授权")
    s = run_settings or RunRuntimeSettings()
    if (rec := await _load_policy(db, run)) is None:
        raise ValueError("当前运行没有可授权的活动会话")
    store_name, scope_id, raw_existing, ver = rec
    all_err = "协作空间任务不允许全部允许" if run.space_id is not None else "部署不允许本对话全部允许"
    _req_val(scope != Sc.ALL or (run.space_id is None and s.session_allow_all), all_err)
    cands, names = await _candidates(db, run, s), {a["name"] for a in actions if isinstance(a.get("name"), str)}
    _req_val(names and all(a.get("name") in cands for a in actions), "本次审批含不可会话放行的工具或强制审批约束")
    _req_val(scope != Sc.TOOL or len(names) == 1, "本对话允许此工具仅接受同一工具的审批动作")
    sel = list(cands.values()) if scope == Sc.ALL else [cands[next(iter(names))]]
    ex = {} if (raw_existing or {}).get("mode") == M.ALLOW_ALL and not s.session_allow_all else (raw_existing or {})
    merged = {_grant_key(i): i for i in (*ex.get("tools", ()), *sel) if _is_v2_grant(i)}
    mode = M.ALLOW_ALL if (scope == Sc.ALL or ex.get("mode") == M.ALLOW_ALL) else M.ALLOW_TOOLS
    return {"store_name": store_name, "session_id": scope_id, "version": ver, "policy": {"mode": mode, "tools": list(merged.values())}}

async def save_session_grant(db: AsyncSession, run: AgentRun, grant: dict) -> None:
    if (store := _APPROVAL_POLICY_STORES.get(grant.get("store_name", ""))) is None:
        raise ApprovalPolicyConflictError("会话放行策略存储不可用")
    if not await store.write(db, run, grant["session_id"], grant["version"], grant["policy"]):
        raise ApprovalPolicyConflictError("会话放行策略已变化，请刷新后重试")
    if (rec := _SESSION_GRANT_EVENT_RECORDER.get()) is not None:
        desc = [f"{i['connection_id']}:{i['remote_name']}" for i in grant["policy"]["tools"] if i.get("connection_id") is not None]
        await rec(db, run, {"mode": grant["policy"]["mode"], "tools": desc, "policy_version": grant["version"] + 1})
    audit(db, "session.approval_policy_changed", actor_id=run.owner_id, target_id=None, subject=grant["session_id"])

async def revoke_session_tool_grant(db: AsyncSession, run: AgentRun, tool_name: str, *, run_settings: _Settings = None) -> bool:
    if (rec := await _load_policy(db, run)) is None or (store := _APPROVAL_POLICY_STORES.get(rec[0])) is None:
        return False
    tok = (await _candidates(db, run, run_settings or RunRuntimeSettings())).get(tool_name)
    saved = list((rec[2] or {}).get("tools") or ())
    left = [i for i in saved if _grant_key(i) != _grant_key(tok)] if tok is not None else saved
    if len(left) == len(saved):
        return False
    return await store.write(db, run, rec[1], rec[3], {"mode": SessionApprovalMode.ALLOW_TOOLS if left else SessionApprovalMode.ASK, "tools": left})

def serialize_policy_tools(policy: dict | None) -> list[dict[str, Any]]:
    return [{"tool_id": i.get("connection_tool_id"), "tool_version": i.get("connection_version"), "connection_id": i.get("connection_id"),
             "remote_name": i.get("remote_name"), "name": str(i.get("name") or i.get("remote_name") or "")}
            for i in (policy or {}).get("tools", ()) if isinstance(i, dict)]
def session_policy_output(holder: Any, *, run_settings: _Settings = None) -> dict:
    s, pol = run_settings or RunRuntimeSettings(), holder.approval_policy or {}
    return {"mode": pol.get("mode", SessionApprovalMode.ASK), "version": holder.approval_policy_version, "tools": serialize_policy_tools(pol),
            "allow_all_available": s.session_allow_all and not s.force_tool_approval, "force_approval": s.force_tool_approval}
def build_revoked_policy(current_policy: dict | None, tool_id: int | None = None) -> dict:
    rem = [i for i in (current_policy or {}).get("tools", ()) if (i.get("connection_tool_id") or i.get("tool_id")) != tool_id] if tool_id else []
    return {"mode": (current_policy or {}).get("mode", SessionApprovalMode.ALLOW_TOOLS) if rem else SessionApprovalMode.ASK, "tools": rem}

def approval_preview(arguments: dict, *, tool_name: str | None = None) -> dict:
    if tool_name and (prov := _APPROVAL_PREVIEW_PROVIDERS.get(tool_name)) is not None:
        with suppress(Exception):
            if isinstance(custom := prov(arguments), dict) and custom:
                return custom
    out, id_keys = {}, {"id", "order_id", "project_id", "record_id", "ticket_id", "artifact_id"}
    for k, v in arguments.items():
        if k in {"count", "limit", "quantity", "offset", "page"} and type(v) is int and 0 <= v <= 1_000_000:
            out[k] = v
        elif k in id_keys and isinstance(v, (str, int)) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", str(v)):
            out[k] = str(v)
        elif k in {"ids", "order_ids", "record_ids"} and isinstance(v, list):
            out[f"{k}_count"] = len(v)
        elif k == "url" and isinstance(v, str):
            with suppress(ValueError):
                if (parts := urlsplit(v)).scheme in {"http", "https"} and parts.hostname:
                    out["target_host"] = parts.hostname[:128]
    return out
