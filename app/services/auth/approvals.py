# -*- coding: utf-8 -*-
"""企业治理双轨组织冒泡审批状态机（LCA 计算、空心组织上浮、SoD 反自审、终审原子授信与 OA Webhook）。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any, Protocol
from urllib.parse import urlsplit
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationApprovalPolicy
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
from app.core.enums.tool import SessionApprovalMode, SessionApprovalScope
from app.core.registry import PluginRegistry, PluginSlot
from app.core.security import ExecutionPrincipal, RequestActorContext, parse_org_path_ids
from app.core.settings import RunRuntimeSettings
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_now
from app.models.governance import ApprovalTicket, ResourceGrant, Role, RoleBinding
from app.models.run import AgentRun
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
from app.services.auth.identity import audit

__all__ = [
    "DEFAULT_ACTION_APPROVAL_TTL_SECONDS",
    "LARGE_ARGS_REF_THRESHOLD_BYTES",
    "SESSION_GRANT_SCHEMA_VERSION",
    "ApprovalPolicyConflictError",
    "ApprovalPolicyStore",
    "ApprovedActionEvidence",
    "SessionGrantEventRecorder",
    "allowed_session_tools",
    "approval_preview",
    "approve_ticket",
    "build_action_binding_payload",
    "build_revoked_policy",
    "cancel_ticket",
    "canonicalize_tool_arguments",
    "compute_lca_org_path",
    "create_approval_ticket",
    "enrich_approval_tickets",
    "get_approval_ticket",
    "is_automation_auto_approved",
    "is_session_tool_allowed",
    "list_approval_tickets",
    "prepare_session_grant",
    "preview_approval_chain",
    "register_approval_policy_store",
    "register_approval_preview_provider",
    "register_approval_webhook_listener",
    "register_session_grant_event_recorder",
    "register_session_grant_provider",
    "reject_ticket",
    "revoke_session_tool_grant",
    "save_session_grant",
    "serialize_policy_tools",
    "session_policy_output",
    "unregister_approval_policy_store",
    "unregister_approval_webhook_listener",
    "unregister_session_grant_provider",
    "validate_action_binding_expiry",
    "validate_approved_action_binding",
    "verify_action_approval_evidence",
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


# ---------------------------------------------------------------------------
# 运行时单动作绑定审批证据与 v2 会话放行策略（零反向依赖 runtime / tools / artifacts）
# ---------------------------------------------------------------------------

LARGE_ARGS_REF_THRESHOLD_BYTES = 16_384
SESSION_GRANT_SCHEMA_VERSION = 2
DEFAULT_ACTION_APPROVAL_TTL_SECONDS = 24 * 3600
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


class ApprovalPolicyConflictError(RuntimeError):
    """会话审批放行策略存储不可用或版本冲突异常。"""


def _canonical_json_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _canonical_json_value(value[k]) for k in sorted(value.keys(), key=lambda x: str(x))}
    if isinstance(value, (list, tuple)):
        return [_canonical_json_value(item) for item in value]
    return value


def canonicalize_tool_arguments(args: Mapping[str, Any] | None) -> tuple[dict[str, Any], str, int]:
    """将工具入参规范化为确定性字典，并返回 `(normalized_args, sha256_hex, utf8_byte_size)`。"""
    normalized = _canonical_json_value(args if isinstance(args, Mapping) else {})
    assert isinstance(normalized, dict)
    encoded = json.dumps(normalized, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return normalized, hashlib.sha256(encoded).hexdigest(), len(encoded)


def build_action_binding_payload(
    spec: Any | None,
    *,
    principal: ExecutionPrincipal,
    args: Mapping[str, Any] | None,
    tool_name: str | None = None,
    expires_at: str | datetime | None = None,
    ttl_seconds: int | None = DEFAULT_ACTION_APPROVAL_TTL_SECONDS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """为单次人工审批动作生成完整的不可篡改绑定载荷（大参数仅保存受控引用与 SHA-256 摘要，并默认填充明确 expires_at）。"""
    _, args_digest, args_bytes = canonicalize_tool_arguments(args)
    canonical_name = str(spec.name if spec is not None else (tool_name or "")).strip()
    call_kind = str(spec.call_kind.value if spec is not None else "tool")
    binding = spec.binding if spec is not None else None
    decision = spec.decision if spec is not None else None
    resource_type = binding.resource_type if binding is not None else None
    resource_id = binding.resource_id if binding is not None else None
    binding_version = (
        binding.binding_version
        if (binding is not None and binding.binding_version)
        else f"{resource_type or 'builtin'}:{canonical_name}:v1"
    )
    credential_ref = (
        binding.credential_ref
        if (binding is not None and binding.credential_ref is not None)
        else f"principal:{principal.effective_principal_id}"
    )
    policy_version = decision.policy_version if decision is not None else "v1"
    scope = principal.resource_scope
    action_scope = (
        f"{scope.scope_kind}:{scope.space_id or scope.project_id or scope.automation_id or scope.parent_run_id or principal.run_owner_id}"
    )
    if isinstance(expires_at, datetime):
        resolved_expires_at = expires_at.isoformat()
    elif isinstance(expires_at, str) and expires_at.strip():
        resolved_expires_at = expires_at.strip()
    else:
        effective_ttl = DEFAULT_ACTION_APPROVAL_TTL_SECONDS if ttl_seconds is None else int(ttl_seconds)
        if effective_ttl <= 0:
            raise ValueError("审批动作绑定有效期 ttl_seconds 必须为正整数")
        base_now = now if now is not None else shanghai_now()
        resolved_expires_at = (base_now + timedelta(seconds=effective_ttl)).isoformat()
    payload: dict[str, Any] = {
        "version": 1,
        "tool_name": canonical_name,
        "tool_identity": f"{call_kind}:{canonical_name}",
        "binding_version": binding_version,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "tenant_id": principal.tenant_id,
        "principal_fingerprint": principal.fingerprint(),
        "credential_ref": credential_ref,
        "action_scope": action_scope,
        "policy_version": policy_version,
        "args_digest": args_digest,
        "args_bytes": args_bytes,
        "args_ref": f"sha256:{args_digest}",
        "expires_at": resolved_expires_at,
    }
    return payload


@dataclass(frozen=True, slots=True)
class ApprovedActionEvidence:
    """单次人工批准绑定的不可变执行证据。"""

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
        tool_name = raw.get("tool_name")
        binding_version = raw.get("binding_version")
        tenant_id = raw.get("tenant_id")
        principal_fp = raw.get("principal_fingerprint")
        action_scope = raw.get("action_scope")
        args_digest = raw.get("args_digest")
        if (
            not isinstance(tool_name, str)
            or not tool_name.strip()
            or not isinstance(binding_version, str)
            or not binding_version.strip()
            or isinstance(tenant_id, bool)
            or not isinstance(tenant_id, int)
            or not isinstance(principal_fp, str)
            or not principal_fp.strip()
            or not isinstance(action_scope, str)
            or not action_scope.strip()
            or not isinstance(args_digest, str)
            or not re.fullmatch(r"[0-9a-fA-F]{64}", args_digest.strip())
        ):
            return None
        return cls(
            interrupt_id=str(interrupt_id),
            call_id=str(call_id),
            tool_name=tool_name.strip(),
            binding_version=binding_version.strip(),
            resource_type=str(raw["resource_type"]) if raw.get("resource_type") is not None else None,
            resource_id=str(raw["resource_id"]) if raw.get("resource_id") is not None else None,
            tenant_id=int(tenant_id),
            principal_fingerprint=principal_fp.strip(),
            credential_ref=str(raw["credential_ref"]) if raw.get("credential_ref") is not None else None,
            action_scope=action_scope.strip(),
            policy_version=str(raw.get("policy_version") or "v1"),
            args_digest=args_digest.strip(),
            expires_at=str(raw["expires_at"]) if raw.get("expires_at") is not None else None,
        )


def validate_action_binding_expiry(
    binding: Any,
    *,
    now: datetime | None = None,
) -> bool:
    """校验审批动作绑定载荷是否包含合法且未过期的 expires_at（缺字段、格式错误或已过期均返回 False）。"""
    if not isinstance(binding, Mapping):
        return False
    raw_exp = binding.get("expires_at")
    if not isinstance(raw_exp, str) or not raw_exp.strip():
        return False
    try:
        cleaned = raw_exp.strip()
        exp_str = cleaned[:-1] + "+00:00" if cleaned.endswith(("Z", "z")) else cleaned
        exp_dt = datetime.fromisoformat(exp_str)
        cur = now if now is not None else shanghai_now()
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=_SHANGHAI_TZ)
        if cur.tzinfo is None:
            cur = cur.replace(tzinfo=_SHANGHAI_TZ)
        return exp_dt > cur
    except ValueError:
        return False


def validate_approved_action_binding(
    interrupt_id: str,
    action: Any,
    *,
    expected_tenant_id: int | None = None,
    now: datetime | None = None,
) -> ApprovedActionEvidence | None:
    """无条件校验审批动作的 binding 证据完整性、身份/参数摘要一致性与有效期；任何缺失或损坏均返回 None。"""
    if not isinstance(action, Mapping):
        return None
    action_name = str(action.get("name") or "").strip()
    call_id = str(action.get("call_id") or "").strip()
    binding = action.get("binding")
    if not action_name or not isinstance(binding, Mapping):
        return None
    evidence = ApprovedActionEvidence.from_binding_dict(interrupt_id, call_id, binding)
    if evidence is None:
        return None
    if evidence.tool_name != action_name:
        return None
    if expected_tenant_id is not None and evidence.tenant_id != int(expected_tenant_id):
        return None
    action_args_digest = action.get("args_digest")
    if isinstance(action_args_digest, str) and action_args_digest.strip() and action_args_digest.strip() != evidence.args_digest:
        return None
    raw_args_ref = binding.get("args_ref")
    if isinstance(raw_args_ref, str) and raw_args_ref.strip().startswith("sha256:"):
        if raw_args_ref.strip()[len("sha256:") :] != evidence.args_digest:
            return None
    if not validate_action_binding_expiry(binding, now=now):
        return None
    return evidence


def verify_action_approval_evidence(
    evidence: ApprovedActionEvidence,
    *,
    spec: Any | None,
    principal: ExecutionPrincipal,
    args_digest: str,
    now: datetime | None = None,
) -> bool:
    """将人工批准证据与当前实时工具绑定、执行主体和规范化参数摘要做精确核对。"""
    if evidence.tenant_id != principal.tenant_id:
        return False
    if evidence.principal_fingerprint != principal.fingerprint():
        return False
    if evidence.args_digest != args_digest:
        return False
    scope = principal.resource_scope
    expected_scope = (
        f"{scope.scope_kind}:{scope.space_id or scope.project_id or scope.automation_id or scope.parent_run_id or principal.run_owner_id}"
    )
    if evidence.action_scope != expected_scope:
        return False
    if spec is not None:
        if evidence.tool_name != spec.name:
            return False
        live_binding = spec.binding
        expected_bver = live_binding.binding_version or f"{live_binding.resource_type or 'builtin'}:{spec.name}:v1"
        if evidence.binding_version != expected_bver:
            return False
        if evidence.resource_type != live_binding.resource_type or evidence.resource_id != live_binding.resource_id:
            return False
        expected_cred = live_binding.credential_ref if live_binding.credential_ref is not None else f"principal:{principal.effective_principal_id}"
        if evidence.credential_ref != expected_cred:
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
_APPROVAL_PREVIEW_PROVIDERS: PluginRegistry[str, Callable[[dict], dict]] = PluginRegistry(
    "auth.approvals.preview_providers"
)
_SESSION_GRANT_EVENT_RECORDER: PluginSlot[SessionGrantEventRecorder] = PluginSlot(
    "auth.approvals.session_grant_event_recorder"
)


def register_approval_preview_provider(tool_name: str, provider: Callable[[dict], dict]) -> None:
    _APPROVAL_PREVIEW_PROVIDERS.register(tool_name, provider)


def register_approval_policy_store(name: str, store: ApprovalPolicyStore) -> None:
    _APPROVAL_POLICY_STORES.register(name, store)


def unregister_approval_policy_store(name: str) -> None:
    _APPROVAL_POLICY_STORES.unregister(name)


def register_session_grant_provider(name: str, provider: _GrantFn) -> None:
    _SESSION_GRANT_PROVIDERS.register(name, provider)


def unregister_session_grant_provider(name: str) -> None:
    _SESSION_GRANT_PROVIDERS.unregister(name)


def register_session_grant_event_recorder(recorder: SessionGrantEventRecorder | None) -> None:
    """由 runtime 域注册会话放行策略变更事件写入回调，保持 auth 零反向依赖 runtime。"""
    _SESSION_GRANT_EVENT_RECORDER.set(recorder)


def _grant_key(i: dict) -> tuple[Any, ...]:
    return (
        i.get("resource_type") or "mcp",
        i.get("resource_id") if i.get("resource_id") is not None else i.get("connection_id"),
        i.get("tool_name") or i.get("remote_name"),
    )


def _is_valid_v2_session_grant(item: Any) -> bool:
    """校验持久化会话放行记录是否具备完整的显式工具版本、主体、资源与边界绑定（拒绝缺字段旧证据）。"""
    if not isinstance(item, Mapping):
        return False
    if item.get("grant_schema_version") != SESSION_GRANT_SCHEMA_VERSION:
        return False
    boundary = item.get("boundary")
    return bool(
        isinstance(item.get("tool_name"), str)
        and item["tool_name"].strip()
        and isinstance(item.get("binding_version"), str)
        and item["binding_version"].strip()
        and isinstance(item.get("principal_fingerprint"), str)
        and item["principal_fingerprint"].strip()
        and isinstance(item.get("resource_type"), str)
        and item["resource_type"].strip()
        and item.get("resource_id") is not None
        and not isinstance(item.get("tenant_id"), bool)
        and isinstance(item.get("tenant_id"), int)
        and isinstance(boundary, Mapping)
        and isinstance(boundary.get("scope_kind"), str)
    )


def _session_grant_matches_candidate(saved_item: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    """严格按规范化工具名、绑定版本、主体指纹、租户、凭据引用、资源与边界匹配，禁止按展示名/别名单独放行。"""
    if not _is_valid_v2_session_grant(saved_item) or not _is_valid_v2_session_grant(candidate):
        return False
    keys = (
        "grant_schema_version",
        "tool_name",
        "binding_version",
        "resource_type",
        "resource_id",
        "tenant_id",
        "principal_fingerprint",
        "credential_ref",
        "boundary",
    )
    return all(saved_item.get(k) == candidate.get(k) for k in keys)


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
    active = run_settings or RunRuntimeSettings()
    return bool(
        run
        and run.automation_id is not None
        and not run.require_mcp_approval
        and not active.force_tool_approval
        and run.automation_approval_policy == AutomationApprovalPolicy.AUTO_APPROVE.value
    )


async def allowed_session_tools(db: AsyncSession, run: AgentRun, *, run_settings: _Settings = None) -> dict[str, dict]:
    active = run_settings or RunRuntimeSettings()
    candidates = await _candidates(db, run, active)
    if is_automation_auto_approved(run, run_settings=active):
        return candidates
    policy = ((await _load_policy(db, run)) or (None, None, None, 0))[2] or {}
    mode = policy.get("mode")
    if mode not in (SessionApprovalMode.ALLOW_TOOLS, SessionApprovalMode.ALLOW_ALL) or (
        mode == SessionApprovalMode.ALLOW_ALL and (run.space_id is not None or not active.session_allow_all)
    ):
        return {}
    saved = [item for item in (policy.get("tools") or ()) if _is_valid_v2_session_grant(item)]
    return {
        name: token
        for name, token in candidates.items()
        if any(_session_grant_matches_candidate(item, token) for item in saved)
    }


async def is_session_tool_allowed(
    db: AsyncSession,
    run: AgentRun,
    tool_name: str,
    *,
    token: dict | None = None,
    run_settings: _Settings = None,
) -> bool:
    allowed = await allowed_session_tools(db, run, run_settings=run_settings)
    if tool_name not in allowed:
        return False
    return _session_grant_matches_candidate(allowed[tool_name], token) if token is not None else True


async def prepare_session_grant(
    db: AsyncSession,
    run: AgentRun,
    actions: list[dict],
    scope: SessionApprovalScope,
    *,
    run_settings: _Settings = None,
) -> dict:
    if scope == SessionApprovalScope.ONCE:
        return {}
    if not actions:
        raise ValueError("本次审批含不可会话放行的工具或强制审批约束")
    now_aware = shanghai_now()
    for action in actions:
        if (
            validate_approved_action_binding(
                "",
                action,
                expected_tenant_id=int(run.tenant_id),
                now=now_aware,
            )
            is None
        ):
            raise ApprovalPolicyConflictError("审批动作绑定缺失、结构无效或已过期，禁止写入会话放行授权")
    active = run_settings or RunRuntimeSettings()
    if (record := await _load_policy(db, run)) is None:
        raise ValueError("当前运行没有可授权的活动会话")
    store_name, scope_id, raw_existing, version = record
    if scope == SessionApprovalScope.ALL and (run.space_id is not None or not active.session_allow_all):
        raise ValueError("协作空间任务不允许全部允许" if run.space_id is not None else "部署不允许本对话全部允许")
    candidates, names = await _candidates(db, run, active), {a["name"] for a in actions if isinstance(a.get("name"), str)}
    if not actions or not names or any(a.get("name") not in candidates for a in actions):
        raise ValueError("本次审批含不可会话放行的工具或强制审批约束")
    if scope == SessionApprovalScope.TOOL and len(names) != 1:
        raise ValueError("本对话允许此工具仅接受同一工具的审批动作")
    selected = list(candidates.values()) if scope == SessionApprovalScope.ALL else [candidates[next(iter(names))]]
    existing = {} if (raw_existing or {}).get("mode") == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all else (raw_existing or {})
    merged = {_grant_key(item): item for item in (*existing.get("tools", ()), *selected)}
    is_all = scope == SessionApprovalScope.ALL or existing.get("mode") == SessionApprovalMode.ALLOW_ALL
    policy = {"mode": SessionApprovalMode.ALLOW_ALL if is_all else SessionApprovalMode.ALLOW_TOOLS, "tools": list(merged.values())}
    return {"store_name": store_name, "session_id": scope_id, "version": version, "policy": policy}


async def save_session_grant(db: AsyncSession, run: AgentRun, grant: dict) -> None:
    if (store := _APPROVAL_POLICY_STORES.get(grant.get("store_name", ""))) is None:
        raise ApprovalPolicyConflictError("会话放行策略存储不可用")
    if not await store.write(db, run, grant["session_id"], grant["version"], grant["policy"]):
        raise ApprovalPolicyConflictError("会话放行策略已变化，请刷新后重试")
    tools = grant["policy"]["tools"]
    tools_desc = [f"{i['connection_id']}:{i['remote_name']}" for i in tools if i.get("connection_id") is not None]
    details = {"mode": grant["policy"]["mode"], "tools": tools_desc, "policy_version": grant["version"] + 1}
    event_recorder = _SESSION_GRANT_EVENT_RECORDER.get()
    if event_recorder is not None:
        await event_recorder(db, run, details)
    audit(db, "session.approval_policy_changed", actor_id=run.owner_id, target_id=None, subject=grant["session_id"])


async def revoke_session_tool_grant(db: AsyncSession, run: AgentRun, tool_name: str, *, run_settings: _Settings = None) -> bool:
    if (record := await _load_policy(db, run)) is None or (store := _APPROVAL_POLICY_STORES.get(record[0])) is None:
        return False
    token = (await _candidates(db, run, run_settings or RunRuntimeSettings())).get(tool_name)
    saved = list((record[2] or {}).get("tools") or ())
    left = [i for i in saved if _grant_key(i) != _grant_key(token)] if token is not None else saved
    if len(left) == len(saved):
        return False
    return await store.write(db, run, record[1], record[3], {"mode": SessionApprovalMode.ALLOW_TOOLS if left else SessionApprovalMode.ASK, "tools": left})


def serialize_policy_tools(policy: dict | None) -> list[dict[str, Any]]:
    return [
        {
            "tool_id": i.get("connection_tool_id"),
            "tool_version": i.get("connection_version"),
            "connection_id": i.get("connection_id"),
            "remote_name": i.get("remote_name"),
            "name": str(i.get("name") or i.get("remote_name") or ""),
        }
        for i in (policy or {}).get("tools", ())
        if isinstance(i, dict)
    ]


def session_policy_output(holder: Any, *, run_settings: _Settings = None) -> dict:
    active, policy = run_settings or RunRuntimeSettings(), holder.approval_policy or {}
    return {
        "mode": policy.get("mode", SessionApprovalMode.ASK),
        "version": holder.approval_policy_version,
        "tools": serialize_policy_tools(policy),
        "allow_all_available": active.session_allow_all and not active.force_tool_approval,
        "force_approval": active.force_tool_approval,
    }


def build_revoked_policy(current_policy: dict | None, tool_id: int | None = None) -> dict:
    remaining = [i for i in (current_policy or {}).get("tools", ()) if (i.get("connection_tool_id") or i.get("tool_id")) != tool_id] if tool_id else []
    return {"mode": (current_policy or {}).get("mode", SessionApprovalMode.ALLOW_TOOLS) if remaining else SessionApprovalMode.ASK, "tools": remaining}


def approval_preview(arguments: dict, *, tool_name: str | None = None) -> dict:
    if tool_name and (preview_provider := _APPROVAL_PREVIEW_PROVIDERS.get(tool_name)) is not None:
        with suppress(Exception):
            if isinstance(custom := preview_provider(arguments), dict) and custom:
                return custom
    preview, id_keys = {}, {"id", "order_id", "project_id", "record_id", "ticket_id", "artifact_id"}
    for k, v in arguments.items():
        if k in {"count", "limit", "quantity", "offset", "page"} and type(v) is int and 0 <= v <= 1_000_000:
            preview[k] = v
        elif k in id_keys and isinstance(v, (str, int)) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", str(v)):
            preview[k] = str(v)
        elif k in {"ids", "order_ids", "record_ids"} and isinstance(v, list):
            preview[f"{k}_count"] = len(v)
        elif k == "url" and isinstance(v, str):
            with suppress(ValueError):
                if (parts := urlsplit(v)).scheme in {"http", "https"} and parts.hostname:
                    preview["target_host"] = parts.hostname[:128]
    return preview
