# -*- coding: utf-8 -*-
"""企业治理双轨组织冒泡审批状态机（LCA 计算、空心组织上浮、SoD 反自审、终审原子授信与 OA Webhook）。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    GrantAccessLevel,
    GranteeType,
    PermissionCode,
    ResourceType,
    RoleSubjectType,
    TenantMemberStatus,
)
from app.core.security import RequestActorContext, parse_org_path_ids
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_now
from app.models.governance import ApprovalTicket, ResourceGrant, Role, RoleBinding
from app.models.tenant import MemberOrgAffiliation, OrgUnit, TenantMember
from app.schemas.governance import ApprovalTicketOut
from app.services.auth.grants import (
    list_layer_resource_grants,
    parse_optional_expires_at,
    sync_layer_grants,
    upsert_resource_grant,
    validate_grantee_in_tenant,
)
from app.services.auth.hooks import (
    get_asset_publication_adapter,
    notify_approval_webhook,
    register_approval_webhook_listener,
    unregister_approval_webhook_listener,
    validate_grant_target,
)

__all__ = [
    "approve_ticket",
    "cancel_ticket",
    "compute_lca_org_path",
    "create_approval_ticket",
    "enrich_approval_tickets",
    "get_approval_ticket",
    "list_approval_tickets",
    "preview_approval_chain",
    "register_approval_webhook_listener",
    "reject_ticket",
    "unregister_approval_webhook_listener",
]

_OUTBOUND_KINDS: frozenset[str] = frozenset(
    {
        ApprovalTicketKind.SKILL_PUBLISH.value,
        ApprovalTicketKind.MCP_PUBLISH.value,
        ApprovalTicketKind.AGENT_PUBLISH.value,
        ApprovalTicketKind.MODEL_PUBLISH.value,
    }
)


def _ordered_path_ids(path: str) -> list[int]:
    return [int(part) for part in path.strip("/").split("/") if part.isdecimal()]


def compute_lca_org_path(requester_path: str, target_path: str) -> tuple[int, list[int]]:
    """根据两条物化路径计算最近公共祖先（LCA）及从申请人组织冒泡至 LCA（含）的组织 ID 列表。"""
    req_ids = _ordered_path_ids(requester_path)
    tgt_ids = _ordered_path_ids(target_path)
    if not req_ids or not tgt_ids:
        raise CustomException(status_code=400, error_code="INVALID_ORG_PATH", detail="组织物化路径格式无效")

    lca_idx = -1
    for idx, (a, b) in enumerate(zip(req_ids, tgt_ids)):
        if a == b:
            lca_idx = idx
        else:
            break
    if lca_idx < 0:
        lca_idx = 0
    lca_org_id = req_ids[lca_idx]
    bubble_chain = list(reversed(req_ids[lca_idx:]))
    return lca_org_id, bubble_chain


def _record_approval_audit(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int | None,
    action: str,
    ticket_id: str,
    details: dict[str, Any] | None = None,
) -> None:
    db.add(
        AuditEvent(
            tenant_id=tenant_id,
            actor_id=actor_id,
            action=action,
            resource_type="approval_ticket",
            resource_id=ticket_id,
            details=details,
        )
    )


async def _load_tenant_orgs(db: AsyncSession, tenant_id: int) -> tuple[dict[int, OrgUnit], OrgUnit]:
    orgs = (
        await db.scalars(
            select(OrgUnit)
            .where(OrgUnit.tenant_id == tenant_id, OrgUnit.is_deleted == 0)
            .order_by(OrgUnit.depth.asc(), OrgUnit.id.asc())
        )
    ).all()
    if not orgs:
        raise CustomException(status_code=409, error_code="ORG_TREE_MISSING", detail="当前租户尚未初始化组织架构")
    by_id = {org.id: org for org in orgs}
    root = next((o for o in orgs if o.depth == 1 or o.parent_id is None), orgs[0])
    return by_id, root


async def _resolve_user_primary_org_id(
    db: AsyncSession,
    tenant_id: int,
    user_id: int,
    fallback_root_id: int,
) -> int:
    rows = (
        await db.execute(
            select(MemberOrgAffiliation.org_unit_id, MemberOrgAffiliation.is_primary)
            .where(
                MemberOrgAffiliation.tenant_id == tenant_id,
                MemberOrgAffiliation.user_id == user_id,
                MemberOrgAffiliation.is_deleted == 0,
            )
            .order_by(MemberOrgAffiliation.is_primary.desc(), MemberOrgAffiliation.id.asc())
        )
    ).all()
    if not rows:
        return fallback_root_id
    return int(rows[0][0])


async def _collect_approver_maps(
    db: AsyncSession,
    tenant_id: int,
    orgs_by_id: dict[int, OrgUnit],
) -> tuple[dict[int, set[int]], set[int]]:
    """收集每个组织节点的活跃审批人集合，以及全租户兜底审批人集合（scope_org_unit_id=0）。"""
    active_user_ids = set(
        int(uid)
        for uid in (
            await db.scalars(
                select(TenantMember.user_id).where(
                    TenantMember.tenant_id == tenant_id,
                    TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                    TenantMember.is_deleted == 0,
                )
            )
        ).all()
    )

    org_approvers: dict[int, set[int]] = {oid: set() for oid in orgs_by_id}
    for oid, org in orgs_by_id.items():
        if org.leader_user_id is not None and org.leader_user_id in active_user_ids:
            org_approvers[oid].add(int(org.leader_user_id))

    aff_rows = (
        await db.execute(
            select(MemberOrgAffiliation.user_id, OrgUnit.id, OrgUnit.path)
            .join(OrgUnit, OrgUnit.id == MemberOrgAffiliation.org_unit_id)
            .where(
                MemberOrgAffiliation.tenant_id == tenant_id,
                MemberOrgAffiliation.is_deleted == 0,
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.is_deleted == 0,
            )
        )
    ).all()
    users_in_direct_org: dict[int, set[int]] = {}
    users_in_subtree_org: dict[int, set[int]] = {}
    for uid, oid, opath in aff_rows:
        uid_int = int(uid)
        if uid_int not in active_user_ids:
            continue
        users_in_direct_org.setdefault(int(oid), set()).add(uid_int)
        for anc_id in parse_org_path_ids(str(opath)):
            users_in_subtree_org.setdefault(anc_id, set()).add(uid_int)

    binding_rows = (
        await db.execute(
            select(RoleBinding, Role)
            .join(Role, Role.id == RoleBinding.role_id)
            .where(
                RoleBinding.tenant_id == tenant_id,
                RoleBinding.is_deleted == 0,
                Role.is_deleted == 0,
                or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
            )
        )
    ).all()

    tenant_fallback_approvers: set[int] = set()
    for binding, role in binding_rows:
        perms = set(str(p) for p in (role.permissions or []))
        if PermissionCode.APPROVAL_REVIEW.value not in perms:
            continue

        if binding.subject_type == RoleSubjectType.USER.value:
            matched_users = {int(binding.subject_id)} & active_user_ids
        elif binding.subject_type == RoleSubjectType.ORG_UNIT.value:
            matched_users = set(users_in_direct_org.get(int(binding.subject_id), set()))
        elif binding.subject_type == RoleSubjectType.ORG_SUBTREE.value:
            matched_users = set(users_in_subtree_org.get(int(binding.subject_id), set()))
        else:
            matched_users = set()

        if not matched_users:
            continue

        if binding.scope_org_unit_id == 0:
            tenant_fallback_approvers.update(matched_users)
        elif binding.scope_org_unit_id in org_approvers:
            org_approvers[binding.scope_org_unit_id].update(matched_users)

    return org_approvers, tenant_fallback_approvers


def _build_resolved_approval_chain(
    *,
    raw_org_ids: list[int],
    orgs_by_id: dict[int, OrgUnit],
    root_org: OrgUnit,
    org_approvers: dict[int, set[int]],
    tenant_fallback_approvers: set[int],
    requester_user_id: int,
) -> list[dict[str, Any]]:
    """执行空心组织上浮合并与 SoD 反自审跳过，生成最终审批链节点列表。"""
    chain: list[dict[str, Any]] = []
    pending_org_ids: set[int] = set()
    skipped_org_ids: set[int] = set()

    def _effective_approvers(oid: int) -> set[int]:
        users = set(org_approvers.get(oid, set()))
        if oid == root_org.id:
            users.update(tenant_fallback_approvers)
        return users

    def _ancestors_from(start_oid: int) -> list[int]:
        org = orgs_by_id[start_oid]
        # 从 start_oid 自身沿祖先向上到 root
        return list(reversed(_ordered_path_ids(org.path)))

    for raw_oid in raw_org_ids:
        if raw_oid not in orgs_by_id:
            continue
        lineage = _ancestors_from(raw_oid)
        resolved = False
        escalated_from: int | None = None

        for idx, cand_oid in enumerate(lineage):
            org = orgs_by_id[cand_oid]
            all_approvers = _effective_approvers(cand_oid)
            distinct_approvers = sorted(uid for uid in all_approvers if uid != requester_user_id)

            if not all_approvers:
                # 空心组织：继续向最近上级祖先上浮
                if escalated_from is None:
                    escalated_from = raw_oid
                continue

            if not distinct_approvers:
                # 该节点唯一审批人是申请人本人 -> 标记 skipped_self 并继续上浮
                if cand_oid not in skipped_org_ids:
                    skipped_org_ids.add(cand_oid)
                    chain.append(
                        {
                            "org_unit_id": cand_oid,
                            "org_code": org.code,
                            "org_name": org.name,
                            "status": "skipped_self",
                            "approver_user_ids": [],
                            "skipped_user_id": requester_user_id,
                            "escalated_from_org_id": escalated_from if idx > 0 else None,
                            "decided_by_user_id": None,
                            "decided_at": None,
                            "comment": "唯一审批人为申请人本人，依据职责分离（SoD）自动跳过并上浮",
                        }
                    )
                if escalated_from is None:
                    escalated_from = cand_oid
                continue

            # 找到有效的非本人审批人节点（同组织去重合并）
            if cand_oid not in pending_org_ids:
                pending_org_ids.add(cand_oid)
                chain.append(
                    {
                        "org_unit_id": cand_oid,
                        "org_code": org.code,
                        "org_name": org.name,
                        "status": "pending",
                        "approver_user_ids": distinct_approvers,
                        "escalated_from_org_id": escalated_from if cand_oid != raw_oid else None,
                        "decided_by_user_id": None,
                        "decided_at": None,
                        "comment": "",
                    }
                )
            resolved = True
            break

        if not resolved:
            raise CustomException(
                status_code=409,
                error_code="NO_APPROVER_AVAILABLE",
                detail="审批链及根组织均无除申请人外的可用审批人，请联系租户管理员配置审批角色",
            )

    if not any(step["status"] == "pending" for step in chain):
        raise CustomException(
            status_code=409,
            error_code="NO_APPROVER_AVAILABLE",
            detail="审批链中不存在有效的待审节点，请配置具备审批权限的租户成员",
        )

    return chain


def _is_batch_grant_payload(payload: dict[str, Any]) -> bool:
    return "grants" in payload or bool(payload.get("keep_existing_grants"))


def _serialize_expires_at(raw: Any) -> str | None:
    parsed = parse_optional_expires_at(raw)
    if parsed is None:
        return None
    if isinstance(raw, str):
        return raw.strip()
    if isinstance(raw, datetime):
        return raw.isoformat()
    return parsed.isoformat()


async def _normalize_single_grant_item(
    db: AsyncSession,
    *,
    tenant_id: int,
    raw_item: dict[str, Any],
) -> dict[str, Any]:
    raw_gtype = raw_item.get("grantee_type")
    if not raw_gtype:
        raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="申请载荷缺少 grantee_type")
    try:
        gtype_val = GranteeType(str(raw_gtype)).value
    except ValueError:
        raise CustomException(
            status_code=400,
            error_code="INVALID_GRANTEE_TYPE",
            detail=f"不支持的授权主体类型：{raw_gtype}",
        ) from None

    if gtype_val == GranteeType.PLATFORM_ALL.value:
        raise CustomException(
            status_code=403,
            error_code="FORBIDDEN",
            detail="租户审批工单禁止申请 platform_all 平台级公共授权",
        )

    gid = str(raw_item.get("grantee_id") or "").strip()
    if gtype_val == GranteeType.TENANT.value and not gid:
        gid = str(tenant_id)
    if not gid:
        raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="申请载荷缺少 grantee_id")

    raw_level = raw_item.get("access_level") or GrantAccessLevel.USE.value
    try:
        access_level_val = GrantAccessLevel(str(raw_level)).value
    except ValueError:
        raise CustomException(
            status_code=400,
            error_code="INVALID_ACCESS_LEVEL",
            detail=f"不支持的授权访问级别：{raw_level}",
        ) from None

    await validate_grantee_in_tenant(db, tenant_id=tenant_id, grantee_type=gtype_val, grantee_id=gid)
    expires_at_str = _serialize_expires_at(raw_item.get("expires_at"))
    policy_payload = dict(raw_item.get("policy_payload") or {})

    return {
        "grantee_type": gtype_val,
        "grantee_id": gid,
        "access_level": access_level_val,
        "policy_payload": policy_payload,
        "expires_at": expires_at_str,
    }


async def _normalize_ticket_grant_payload(
    db: AsyncSession,
    *,
    tenant_id: int,
    resource_type: str,
    resource_id: int,
    requested_grant_payload: dict[str, Any],
) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    payload = dict(requested_grant_payload or {})
    if _is_batch_grant_payload(payload):
        keep_existing = bool(payload.get("keep_existing_grants", False))
        raw_grants = payload.get("grants")
        if raw_grants is None:
            raw_grants = []
        if not isinstance(raw_grants, list):
            raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="grants 必须为列表格式")

        normalized_grants: list[dict[str, Any]] = []
        seen_grant_keys: set[tuple[str, str]] = set()
        for raw_item in raw_grants:
            if not isinstance(raw_item, dict):
                raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="grants 元素必须为对象")
            item = await _normalize_single_grant_item(db, tenant_id=tenant_id, raw_item=raw_item)
            key = (item["grantee_type"], item["grantee_id"])
            if key in seen_grant_keys:
                normalized_grants = [g for g in normalized_grants if (g["grantee_type"], g["grantee_id"]) != key]
            seen_grant_keys.add(key)
            normalized_grants.append(item)

        chain_targets: list[tuple[str, str]] = []
        if keep_existing:
            existing_grants = await list_layer_resource_grants(
                db,
                tenant_id=tenant_id,
                resource_type=resource_type,
                resource_id=resource_id,
                active_only=True,
            )
            for existing in existing_grants:
                chain_targets.append((existing.grantee_type, existing.grantee_id))
            if not normalized_grants and not chain_targets:
                raise CustomException(
                    status_code=400,
                    error_code="NO_EXISTING_GRANTS",
                    detail="当前资产在租户下尚无存量有效授权，无法保留现有授权发起审批，请至少指定一个授权目标",
                )
        elif not normalized_grants:
            raise CustomException(
                status_code=400,
                error_code="INVALID_GRANT_PAYLOAD",
                detail="申请载荷至少需要指定一个授权目标",
            )

        for item in normalized_grants:
            chain_targets.append((item["grantee_type"], item["grantee_id"]))

        dedup_targets = list(dict.fromkeys(chain_targets))
        payload["grants"] = normalized_grants
        payload["keep_existing_grants"] = keep_existing
        return payload, dedup_targets

    # 兼容旧单条授权载荷格式
    normalized_single = await _normalize_single_grant_item(db, tenant_id=tenant_id, raw_item=payload)
    payload["grantee_type"] = normalized_single["grantee_type"]
    payload["grantee_id"] = normalized_single["grantee_id"]
    payload["access_level"] = normalized_single["access_level"]
    payload.setdefault("policy_payload", normalized_single["policy_payload"])
    if "expires_at" in payload:
        payload["expires_at"] = normalized_single["expires_at"]
    return payload, [(normalized_single["grantee_type"], normalized_single["grantee_id"])]


async def preview_approval_chain(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    ticket_kind: ApprovalTicketKind | str,
    grant_targets: Sequence[tuple[str, str]],
    target_org_id: int | None = None,
) -> tuple[list[dict[str, Any]], int, int | None]:
    """计算单目标或多目标接收方的组织冒泡审批链，返回 `(chain, requester_org_id, resolved_target_org_id)`。"""
    kind_val = (
        ticket_kind.value
        if isinstance(ticket_kind, ApprovalTicketKind)
        else ApprovalTicketKind(str(ticket_kind)).value
    )
    tenant_id = actor.tenant_id

    orgs_by_id, root_org = await _load_tenant_orgs(db, tenant_id)
    requester_org_id = (
        actor.primary_org_id
        if actor.primary_org_id in orgs_by_id
        else await _resolve_user_primary_org_id(db, tenant_id, actor.user_id, root_org.id)
    )
    requester_org = orgs_by_id[requester_org_id]

    resolved_target_org_id: int | None = target_org_id
    raw_chain: list[int] = []
    seen_org_ids: set[int] = set()

    if kind_val in _OUTBOUND_KINDS:
        if not grant_targets:
            raise CustomException(
                status_code=400,
                error_code="INVALID_GRANT_PAYLOAD",
                detail="计算发布审批链至少需要一个授权目标",
            )
        resolved_targets: list[int] = []
        for raw_gtype, raw_gid in grant_targets:
            gtype_val = GranteeType(str(raw_gtype)).value
            gid = str(raw_gid).strip()
            if gtype_val == GranteeType.USER.value:
                if not gid.isdecimal():
                    raise CustomException(status_code=400, error_code="INVALID_GRANTEE", detail="用户型 grantee_id 必须为正整数")
                target_uid = int(gid)
                tgt_oid = await _resolve_user_primary_org_id(db, tenant_id, target_uid, root_org.id)
                target_org = orgs_by_id[tgt_oid]
                _, part_chain = compute_lca_org_path(requester_org.path, target_org.path)
            elif gtype_val in (GranteeType.ORG_UNIT.value, GranteeType.ORG_SUBTREE.value):
                if not gid.isdecimal() or int(gid) not in orgs_by_id:
                    raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="目标组织单元不存在")
                tgt_oid = int(gid)
                target_org = orgs_by_id[tgt_oid]
                _, part_chain = compute_lca_org_path(requester_org.path, target_org.path)
            else:
                # collab_space / role / tenant -> 冒泡至租户根组织
                tgt_oid = root_org.id
                part_chain = list(reversed(_ordered_path_ids(requester_org.path)))

            resolved_targets.append(tgt_oid)
            for oid in part_chain:
                if oid not in seen_org_ids:
                    seen_org_ids.add(oid)
                    raw_chain.append(oid)

        resolved_target_org_id = min(resolved_targets, key=lambda oid: (orgs_by_id[oid].depth, oid))
    else:
        # inbound_access (mcp_access_request): 2-step chain [requester_org, target_org or root]
        if resolved_target_org_id is not None and resolved_target_org_id not in orgs_by_id:
            raise CustomException(status_code=404, error_code="ORG_UNIT_NOT_FOUND", detail="目标组织单元不存在")
        dest_org_id = resolved_target_org_id if resolved_target_org_id is not None else root_org.id
        resolved_target_org_id = dest_org_id
        raw_chain = [requester_org_id] if dest_org_id == requester_org_id else [requester_org_id, dest_org_id]

    org_approvers, tenant_fallback_approvers = await _collect_approver_maps(db, tenant_id, orgs_by_id)
    chain = _build_resolved_approval_chain(
        raw_org_ids=raw_chain,
        orgs_by_id=orgs_by_id,
        root_org=root_org,
        org_approvers=org_approvers,
        tenant_fallback_approvers=tenant_fallback_approvers,
        requester_user_id=actor.user_id,
    )
    return chain, requester_org_id, resolved_target_org_id


async def create_approval_ticket(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    ticket_kind: ApprovalTicketKind | str,
    resource_type: ResourceType | str,
    resource_id: int,
    requested_grant_payload: dict[str, Any],
    reason: str = "",
    resource_version: int | None = None,
    target_org_id: int | None = None,
    external_oa_ref: str | None = None,
    skip_target_validator: bool = False,
) -> ApprovalTicket:
    """创建审批工单：按双轨规则计算组织冒泡审批链，自动处理空心组织上浮与 SoD 反自审。"""
    kind_val = ticket_kind.value if isinstance(ticket_kind, ApprovalTicketKind) else ApprovalTicketKind(str(ticket_kind)).value
    rtype_val = resource_type.value if isinstance(resource_type, ResourceType) else ResourceType(str(resource_type)).value
    tenant_id = actor.tenant_id

    if not skip_target_validator:
        ok = await validate_grant_target(db, tenant_id, rtype_val, str(resource_id))
        if not ok:
            raise CustomException(status_code=404, error_code="RESOURCE_NOT_FOUND", detail="目标资产不存在或不属于当前租户")

    payload, grant_targets = await _normalize_ticket_grant_payload(
        db,
        tenant_id=tenant_id,
        resource_type=rtype_val,
        resource_id=int(resource_id),
        requested_grant_payload=requested_grant_payload,
    )

    chain, requester_org_id, resolved_target_org_id = await preview_approval_chain(
        db,
        actor=actor,
        ticket_kind=kind_val,
        grant_targets=grant_targets,
        target_org_id=target_org_id,
    )

    first_pending_idx = next(idx for idx, step in enumerate(chain) if step["status"] == "pending")
    first_approver_org_id = int(chain[first_pending_idx]["org_unit_id"])

    ticket = ApprovalTicket(
        id=str(uuid4()),
        tenant_id=tenant_id,
        ticket_kind=kind_val,
        requester_user_id=actor.user_id,
        requester_org_id=requester_org_id,
        target_org_id=resolved_target_org_id,
        resource_type=rtype_val,
        resource_id=int(resource_id),
        resource_version=resource_version,
        requested_grant_payload=payload,
        reason=(reason or "").strip()[:1024],
        state=ApprovalTicketState.PENDING.value,
        approval_chain=chain,
        current_step_index=first_pending_idx,
        current_approver_org_id=first_approver_org_id,
        external_oa_ref=external_oa_ref.strip() if external_oa_ref else None,
        decided_at=None,
        version=1,
        status=1,
        is_deleted=0,
    )
    db.add(ticket)
    await db.flush()

    _record_approval_audit(
        db,
        tenant_id=tenant_id,
        actor_id=actor.user_id,
        action="approval_ticket.created",
        ticket_id=ticket.id,
        details={
            "ticket_kind": ticket.ticket_kind,
            "resource_type": ticket.resource_type,
            "resource_id": ticket.resource_id,
            "resource_version": ticket.resource_version,
            "current_approver_org_id": ticket.current_approver_org_id,
        },
    )
    await db.commit()
    await db.refresh(ticket)
    return ticket


def _actor_can_review_step(
    actor: RequestActorContext,
    step: dict[str, Any],
    org_path: str | None,
) -> bool:
    approver_ids = step.get("approver_user_ids") or []
    if actor.user_id in approver_ids:
        return True
    return actor.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=org_path)


async def get_approval_ticket(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    ticket_id: str,
) -> ApprovalTicket:
    """读取当前租户内指定审批工单详情（校验可见性权限）。"""
    ticket = await db.scalar(
        select(ApprovalTicket).where(
            ApprovalTicket.id == ticket_id,
            ApprovalTicket.tenant_id == actor.tenant_id,
            ApprovalTicket.is_deleted == 0,
        )
    )
    if ticket is None:
        raise CustomException(status_code=404, error_code="TICKET_NOT_FOUND", detail="审批工单不存在")

    if (
        ticket.requester_user_id == actor.user_id
        or actor.is_platform_admin
        or actor.has_permission(PermissionCode.AUDIT_READ)
        or actor.has_permission(PermissionCode.TENANT_MANAGE)
        or actor.has_permission(PermissionCode.APPROVAL_REVIEW)
    ):
        return ticket

    chain = list(ticket.approval_chain or [])
    orgs_by_id, _ = await _load_tenant_orgs(db, actor.tenant_id)
    for step in chain:
        org = orgs_by_id.get(int(step.get("org_unit_id", 0)))
        if _actor_can_review_step(actor, step, org.path if org else None):
            return ticket

    raise CustomException(status_code=403, error_code="FORBIDDEN", detail="无权查看该审批工单")


async def list_approval_tickets(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    scope: str = "mine",
    state: ApprovalTicketState | None = None,
    ticket_kind: ApprovalTicketKind | None = None,
    page: int = 1,
    page_size: int = 20,
) -> tuple[list[ApprovalTicket], int]:
    """按视角（mine / pending_my_review / all）分页查询审批工单列表。"""
    if scope not in ("mine", "pending_my_review", "all"):
        raise CustomException(status_code=400, error_code="INVALID_SCOPE", detail="scope 仅支持 mine / pending_my_review / all")

    base_conds = [
        ApprovalTicket.tenant_id == actor.tenant_id,
        ApprovalTicket.is_deleted == 0,
    ]
    if state is not None:
        base_conds.append(ApprovalTicket.state == state.value)
    if ticket_kind is not None:
        base_conds.append(ApprovalTicket.ticket_kind == ticket_kind.value)

    if scope == "mine":
        conds = [*base_conds, ApprovalTicket.requester_user_id == actor.user_id]
        total = int(await db.scalar(select(func.count()).select_from(ApprovalTicket).where(*conds)) or 0)
        rows = (
            await db.scalars(
                select(ApprovalTicket)
                .where(*conds)
                .order_by(ApprovalTicket.create_time.desc(), ApprovalTicket.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        return list(rows), total

    if scope == "all":
        if not (
            actor.is_platform_admin
            or actor.has_permission(PermissionCode.AUDIT_READ)
            or actor.has_permission(PermissionCode.TENANT_MANAGE)
            or actor.has_permission(PermissionCode.APPROVAL_REVIEW)
        ):
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="缺少查看全量审批工单的权限")
        total = int(await db.scalar(select(func.count()).select_from(ApprovalTicket).where(*base_conds)) or 0)
        rows = (
            await db.scalars(
                select(ApprovalTicket)
                .where(*base_conds)
                .order_by(ApprovalTicket.create_time.desc(), ApprovalTicket.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        return list(rows), total

    # scope == "pending_my_review"
    pending_conds = [
        ApprovalTicket.tenant_id == actor.tenant_id,
        ApprovalTicket.is_deleted == 0,
        ApprovalTicket.state == ApprovalTicketState.PENDING.value,
        ApprovalTicket.requester_user_id != actor.user_id,
    ]
    if ticket_kind is not None:
        pending_conds.append(ApprovalTicket.ticket_kind == ticket_kind.value)
    if state is not None and state != ApprovalTicketState.PENDING:
        return [], 0

    candidates = (
        await db.scalars(
            select(ApprovalTicket)
            .where(*pending_conds)
            .order_by(ApprovalTicket.create_time.desc(), ApprovalTicket.id.desc())
        )
    ).all()
    if not candidates:
        return [], 0

    orgs_by_id, _ = await _load_tenant_orgs(db, actor.tenant_id)
    matched: list[ApprovalTicket] = []
    for ticket in candidates:
        chain = list(ticket.approval_chain or [])
        idx = ticket.current_step_index
        if 0 <= idx < len(chain):
            step = chain[idx]
            if step.get("status") == "pending":
                org = orgs_by_id.get(int(step.get("org_unit_id", 0)))
                if _actor_can_review_step(actor, step, org.path if org else None):
                    matched.append(ticket)

    total = len(matched)
    start = (page - 1) * page_size
    return matched[start : start + page_size], total


async def approve_ticket(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    ticket_id: str,
    expected_version: int,
    comment: str | None = None,
) -> ApprovalTicket:
    """审批通过当前节点；若为终审节点则原子写入 ResourceGrant、审计日志并触发 OA Webhook。"""
    ticket = await db.scalar(
        select(ApprovalTicket).where(
            ApprovalTicket.id == ticket_id,
            ApprovalTicket.tenant_id == actor.tenant_id,
            ApprovalTicket.is_deleted == 0,
        )
    )
    if ticket is None:
        raise CustomException(status_code=404, error_code="TICKET_NOT_FOUND", detail="审批工单不存在")
    if ticket.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="审批工单版本已变化，请刷新后重试")
    if ticket.state != ApprovalTicketState.PENDING.value:
        raise CustomException(status_code=409, error_code="TICKET_NOT_PENDING", detail="审批工单已完结，无法再次审批")
    if actor.user_id == ticket.requester_user_id:
        raise CustomException(
            status_code=409,
            error_code="SELF_APPROVAL_FORBIDDEN",
            detail="依据职责分离（SoD）原则，申请人禁止审批自己发起的工单",
        )

    chain = [dict(step) for step in (ticket.approval_chain or [])]
    idx = ticket.current_step_index
    if not (0 <= idx < len(chain)) or chain[idx].get("status") != "pending":
        raise CustomException(status_code=409, error_code="TICKET_INVALID_STEP", detail="当前审批节点状态异常")

    current_step = chain[idx]
    orgs_by_id, _ = await _load_tenant_orgs(db, actor.tenant_id)
    step_org = orgs_by_id.get(int(current_step.get("org_unit_id", 0)))
    if not _actor_can_review_step(actor, current_step, step_org.path if step_org else None):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="当前账号无权审批该节点")

    now = shanghai_now(naive=True)
    current_step["status"] = "approved"
    current_step["decided_by_user_id"] = actor.user_id
    current_step["decided_at"] = now.isoformat()
    current_step["comment"] = (comment or "").strip()
    chain[idx] = current_step

    next_pending_idx = next(
        (i for i in range(idx + 1, len(chain)) if chain[i].get("status") == "pending"),
        None,
    )

    if next_pending_idx is not None:
        ticket.approval_chain = chain
        ticket.current_step_index = next_pending_idx
        ticket.current_approver_org_id = int(chain[next_pending_idx]["org_unit_id"])
        ticket.version += 1
        _record_approval_audit(
            db,
            tenant_id=actor.tenant_id,
            actor_id=actor.user_id,
            action="approval_ticket.step_approved",
            ticket_id=ticket.id,
            details={
                "step_index": idx,
                "next_step_index": next_pending_idx,
                "next_approver_org_id": ticket.current_approver_org_id,
            },
        )
        await db.commit()
        await db.refresh(ticket)
        return ticket

    # 终审通过：同一事务内固化发布快照（防 TOCTOU）并原子落盘 ResourceGrant
    req_payload = dict(ticket.requested_grant_payload or {})
    published_version: int | None = ticket.resource_version
    adapter = get_asset_publication_adapter(ticket.resource_type)
    if (
        adapter is not None
        and ticket.ticket_kind in _OUTBOUND_KINDS
        and not req_payload.get("skip_commit_publication")
    ):
        asset_meta = await adapter.inspect_asset(db, ticket.resource_id)
        if asset_meta is None or asset_meta.tenant_id is not None:
            published_version = await adapter.commit_publication(
                db,
                ticket.resource_id,
                target_version=int(ticket.resource_version or 1),
                snapshot=req_payload.get("submitted_snapshot"),
                snapshot_sha256=req_payload.get("snapshot_sha256"),
            )

    effective_version = published_version if published_version is not None else ticket.resource_version
    synced_grants: list[ResourceGrant] = []
    if _is_batch_grant_payload(req_payload):
        keep_existing = bool(req_payload.get("keep_existing_grants", False))
        raw_grants = list(req_payload.get("grants") or [])
        validated_specs: list[dict[str, Any]] = []
        for raw_item in raw_grants:
            if not isinstance(raw_item, dict):
                raise CustomException(status_code=400, error_code="INVALID_GRANT_PAYLOAD", detail="授权载荷格式无效")
            validated_specs.append(
                await _normalize_single_grant_item(db, tenant_id=ticket.tenant_id, raw_item=raw_item)
            )
        synced_grants = await sync_layer_grants(
            db,
            tenant_id=ticket.tenant_id,
            resource_type=ticket.resource_type,
            resource_id=ticket.resource_id,
            grants_spec=validated_specs,
            keep_existing_grants=keep_existing,
            granted_by_user_id=actor.user_id,
            source_ticket_id=ticket.id,
            skill_published_version=effective_version,
            actor=actor,
            skip_validators=True,
        )
    else:
        if str(req_payload.get("grantee_type") or "") == GranteeType.PLATFORM_ALL.value:
            raise CustomException(
                status_code=403,
                error_code="FORBIDDEN",
                detail="租户审批工单禁止签发 platform_all 平台级公共授权",
            )
        await validate_grantee_in_tenant(
            db,
            tenant_id=ticket.tenant_id,
            grantee_type=str(req_payload["grantee_type"]),
            grantee_id=str(req_payload["grantee_id"]),
        )
        policy_payload = dict(req_payload.get("policy_payload") or {})
        if ticket.resource_type == ResourceType.SKILL.value and effective_version is not None:
            policy_payload["max_approved_version"] = int(effective_version)

        expires_at = parse_optional_expires_at(req_payload.get("expires_at"))
        grant = await upsert_resource_grant(
            db,
            tenant_id=ticket.tenant_id,
            resource_type=ticket.resource_type,
            resource_id=ticket.resource_id,
            grantee_type=req_payload["grantee_type"],
            grantee_id=req_payload["grantee_id"],
            access_level=req_payload.get("access_level") or GrantAccessLevel.USE.value,
            policy_payload=policy_payload,
            granted_by_user_id=actor.user_id,
            source_ticket_id=ticket.id,
            expires_at=expires_at,
            skip_validators=True,
        )
        synced_grants = [grant]

    first_grant = synced_grants[0] if synced_grants else None
    ticket.approval_chain = chain
    ticket.state = ApprovalTicketState.APPROVED.value
    ticket.current_approver_org_id = None
    ticket.decided_at = now
    ticket.version += 1

    _record_approval_audit(
        db,
        tenant_id=actor.tenant_id,
        actor_id=actor.user_id,
        action="approval_ticket.approved",
        ticket_id=ticket.id,
        details={
            "grant_id": first_grant.id if first_grant is not None else None,
            "grant_ids": [g.id for g in synced_grants],
            "resource_type": ticket.resource_type,
            "resource_id": ticket.resource_id,
            "resource_version": ticket.resource_version,
            "published_version": published_version,
            "grantee_type": first_grant.grantee_type if first_grant is not None else None,
            "grantee_id": first_grant.grantee_id if first_grant is not None else None,
        },
    )
    await db.commit()
    await db.refresh(ticket)

    await notify_approval_webhook(
        "approval_ticket.approved",
        {
            "ticket_id": ticket.id,
            "tenant_id": ticket.tenant_id,
            "ticket_kind": ticket.ticket_kind,
            "state": ticket.state,
            "resource_type": ticket.resource_type,
            "resource_id": ticket.resource_id,
            "resource_version": ticket.resource_version,
            "published_version": published_version,
            "grant_id": first_grant.id if first_grant is not None else None,
            "grant_ids": [g.id for g in synced_grants],
            "external_oa_ref": ticket.external_oa_ref,
        },
    )
    return ticket


async def reject_ticket(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    ticket_id: str,
    expected_version: int,
    comment: str | None = None,
) -> ApprovalTicket:
    """驳回当前审批工单并记录审计日志与外发 OA Webhook。"""
    ticket = await db.scalar(
        select(ApprovalTicket).where(
            ApprovalTicket.id == ticket_id,
            ApprovalTicket.tenant_id == actor.tenant_id,
            ApprovalTicket.is_deleted == 0,
        )
    )
    if ticket is None:
        raise CustomException(status_code=404, error_code="TICKET_NOT_FOUND", detail="审批工单不存在")
    if ticket.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="审批工单版本已变化，请刷新后重试")
    if ticket.state != ApprovalTicketState.PENDING.value:
        raise CustomException(status_code=409, error_code="TICKET_NOT_PENDING", detail="审批工单已完结，无法驳回")
    if actor.user_id == ticket.requester_user_id:
        raise CustomException(
            status_code=409,
            error_code="SELF_APPROVAL_FORBIDDEN",
            detail="依据职责分离（SoD）原则，申请人禁止审批自己发起的工单",
        )

    chain = [dict(step) for step in (ticket.approval_chain or [])]
    idx = ticket.current_step_index
    if not (0 <= idx < len(chain)) or chain[idx].get("status") != "pending":
        raise CustomException(status_code=409, error_code="TICKET_INVALID_STEP", detail="当前审批节点状态异常")

    current_step = chain[idx]
    orgs_by_id, _ = await _load_tenant_orgs(db, actor.tenant_id)
    step_org = orgs_by_id.get(int(current_step.get("org_unit_id", 0)))
    if not _actor_can_review_step(actor, current_step, step_org.path if step_org else None):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="当前账号无权审批该节点")

    now = shanghai_now(naive=True)
    current_step["status"] = "rejected"
    current_step["decided_by_user_id"] = actor.user_id
    current_step["decided_at"] = now.isoformat()
    current_step["comment"] = (comment or "").strip()
    chain[idx] = current_step

    ticket.approval_chain = chain
    ticket.state = ApprovalTicketState.REJECTED.value
    ticket.current_approver_org_id = None
    ticket.decided_at = now
    ticket.version += 1

    _record_approval_audit(
        db,
        tenant_id=actor.tenant_id,
        actor_id=actor.user_id,
        action="approval_ticket.rejected",
        ticket_id=ticket.id,
        details={"step_index": idx, "comment": current_step["comment"]},
    )
    await db.commit()
    await db.refresh(ticket)

    await notify_approval_webhook(
        "approval_ticket.rejected",
        {
            "ticket_id": ticket.id,
            "tenant_id": ticket.tenant_id,
            "ticket_kind": ticket.ticket_kind,
            "state": ticket.state,
            "resource_type": ticket.resource_type,
            "resource_id": ticket.resource_id,
            "external_oa_ref": ticket.external_oa_ref,
        },
    )
    return ticket


async def cancel_ticket(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    ticket_id: str,
    expected_version: int,
) -> ApprovalTicket:
    """撤回待审批工单（仅申请人本人或租户管理员/平台管理员可操作）。"""
    ticket = await db.scalar(
        select(ApprovalTicket).where(
            ApprovalTicket.id == ticket_id,
            ApprovalTicket.tenant_id == actor.tenant_id,
            ApprovalTicket.is_deleted == 0,
        )
    )
    if ticket is None:
        raise CustomException(status_code=404, error_code="TICKET_NOT_FOUND", detail="审批工单不存在")
    if ticket.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="审批工单版本已变化，请刷新后重试")
    if ticket.state != ApprovalTicketState.PENDING.value:
        raise CustomException(status_code=409, error_code="TICKET_NOT_PENDING", detail="仅待审批工单支持撤回")

    if (
        actor.user_id != ticket.requester_user_id
        and not actor.is_platform_admin
        and not actor.has_permission(PermissionCode.TENANT_MANAGE)
    ):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅申请人本人或租户管理员可撤回审批工单")

    now = shanghai_now(naive=True)
    ticket.state = ApprovalTicketState.CANCELLED.value
    ticket.current_approver_org_id = None
    ticket.decided_at = now
    ticket.version += 1

    _record_approval_audit(
        db,
        tenant_id=actor.tenant_id,
        actor_id=actor.user_id,
        action="approval_ticket.cancelled",
        ticket_id=ticket.id,
        details={"requester_user_id": ticket.requester_user_id},
    )
    await db.commit()
    await db.refresh(ticket)

    await notify_approval_webhook(
        "approval_ticket.cancelled",
        {
            "ticket_id": ticket.id,
            "tenant_id": ticket.tenant_id,
            "ticket_kind": ticket.ticket_kind,
            "state": ticket.state,
            "resource_type": ticket.resource_type,
            "resource_id": ticket.resource_id,
            "external_oa_ref": ticket.external_oa_ref,
        },
    )
    return ticket


async def enrich_approval_tickets(
    db: AsyncSession,
    tickets: Sequence[ApprovalTicket],
) -> list[ApprovalTicketOut]:
    """批量补齐审批工单的申请人展示名称（requester_name）与资产名称（resource_name），消除 N+1。"""
    if not tickets:
        return []

    requester_ids = sorted({int(t.requester_user_id) for t in tickets})
    user_rows = (
        await db.execute(
            select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(requester_ids))
        )
    ).all()
    requester_map: dict[int, str | None] = {
        int(uid): (nick or uname) for uid, nick, uname in user_rows
    }

    resource_keys = list(dict.fromkeys((str(t.resource_type), int(t.resource_id)) for t in tickets))
    resource_name_map: dict[tuple[str, int], str | None] = {}
    for rtype, rid in resource_keys:
        adapter = get_asset_publication_adapter(rtype)
        if adapter is not None:
            meta = await adapter.inspect_asset(db, rid)
            if meta is not None:
                resource_name_map[(rtype, rid)] = meta.name

    outputs: list[ApprovalTicketOut] = []
    for ticket in tickets:
        key = (str(ticket.resource_type), int(ticket.resource_id))
        res_name = resource_name_map.get(key)
        if not res_name:
            payload = ticket.requested_grant_payload or {}
            raw_name = payload.get("resource_name")
            if isinstance(raw_name, str) and raw_name.strip():
                res_name = raw_name.strip()
            else:
                snap = payload.get("submitted_snapshot")
                if isinstance(snap, dict):
                    snap_name = snap.get("name") or snap.get("display_name") or snap.get("title")
                    if isinstance(snap_name, str) and snap_name.strip():
                        res_name = snap_name.strip()

        outputs.append(
            ApprovalTicketOut.model_validate(ticket).model_copy(
                update={
                    "requester_name": requester_map.get(int(ticket.requester_user_id)),
                    "resource_name": res_name,
                }
            )
        )
    return outputs
