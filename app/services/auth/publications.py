# -*- coding: utf-8 -*-
"""统一资产发布、双层分发（平台层/租户层）与多级审批编排服务（零上层业务域依赖）。"""

from dataclasses import dataclass
from typing import Any, Literal

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    GranteeType,
    PermissionCode,
    ResourceType,
)
from app.core.security import RequestActorContext
from app.core.tenant import system_cross_tenant_scope
from app.models.auth import AuditEvent
from app.models.base import shanghai_now
from app.models.governance import ApprovalTicket, ResourceGrant
from app.models.tenant import Tenant
from app.schemas.governance import (
    ApprovalChainStepOut,
    PublicationDependencyWarningOut,
    PublicationGrantItemIn,
    PublicationPreviewIn,
    PublicationPreviewOut,
    PublicationSubmitIn,
    PublicationSubmitOut,
    UnpublishIn,
    UnpublishOut,
)
from app.services.auth.approvals import (
    create_approval_ticket,
    enrich_approval_tickets,
    preview_approval_chain,
)
from app.services.auth.grants import (
    enrich_grants_display,
    has_platform_grant_for_tenant,
    is_tenant_governance_admin,
    list_layer_resource_grants,
    revoke_resource_grant,
    sync_layer_grants,
    validate_grantee_in_tenant,
)
from app.services.auth.hooks import (
    AssetPublicationAdapter,
    AssetPublicationMeta,
    get_asset_publication_adapter,
    notify_approval_webhook,
)

__all__ = [
    "preview_publication",
    "submit_publication",
    "unpublish_asset",
]

_RESOURCE_PUBLISH_TICKET_KIND: dict[ResourceType, ApprovalTicketKind] = {
    ResourceType.MODEL: ApprovalTicketKind.MODEL_PUBLISH,
    ResourceType.MCP_CONNECTION: ApprovalTicketKind.MCP_PUBLISH,
    ResourceType.SKILL: ApprovalTicketKind.SKILL_PUBLISH,
    ResourceType.AGENT: ApprovalTicketKind.AGENT_PUBLISH,
}

_RESOURCE_GRANT_PERMISSION: dict[ResourceType, PermissionCode] = {
    ResourceType.MCP_CONNECTION: PermissionCode.MCP_GRANT,
    ResourceType.SKILL: PermissionCode.SKILL_GRANT,
    ResourceType.AGENT: PermissionCode.AGENT_GRANT,
    ResourceType.MODEL: PermissionCode.MODEL_GRANT,
}


@dataclass(slots=True)
class _PublicationPlan:
    adapter: AssetPublicationAdapter
    meta: AssetPublicationMeta
    ticket_kind: ApprovalTicketKind
    target_tenant_id: int | None
    is_secondary_distribution: bool
    mode: Literal["direct", "approval_required"]
    mode_reason: str
    serialized_grants: list[dict[str, Any]]
    effective_grants_for_check: list[dict[str, Any]]
    chain_targets: list[tuple[str, str]]


def _serialize_grant_item(item: PublicationGrantItemIn, *, target_tenant_id: int | None) -> dict[str, Any]:
    gtype = item.grantee_type.value
    gid = item.grantee_id.strip()
    if gtype == GranteeType.PLATFORM_ALL.value and not gid:
        gid = "*"
    elif gtype == GranteeType.TENANT.value and not gid and target_tenant_id is not None:
        gid = str(target_tenant_id)
    return {
        "grantee_type": gtype,
        "grantee_id": gid,
        "access_level": item.access_level.value,
        "policy_payload": dict(item.policy_payload or {}),
        "expires_at": item.expires_at.isoformat() if item.expires_at is not None else None,
    }


def _grant_orm_to_dict(grant: ResourceGrant) -> dict[str, Any]:
    return {
        "grantee_type": grant.grantee_type,
        "grantee_id": grant.grantee_id,
        "access_level": grant.access_level,
        "policy_payload": dict(grant.policy_payload or {}),
        "expires_at": grant.expires_at.isoformat() if grant.expires_at is not None else None,
    }


async def _prepare_publication_plan(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    body: PublicationPreviewIn,
) -> _PublicationPlan:
    adapter = get_asset_publication_adapter(body.resource_type.value)
    if adapter is None:
        raise CustomException(
            status_code=400,
            error_code="PUBLICATION_ADAPTER_MISSING",
            detail=f"资产类型 {body.resource_type.value} 尚未注册统一发布适配器",
        )

    meta = await adapter.inspect_asset(db, body.resource_id)
    if meta is None:
        raise CustomException(status_code=404, error_code="RESOURCE_NOT_FOUND", detail="目标资产不存在")
    if not meta.is_publishable:
        raise CustomException(
            status_code=400,
            error_code="ASSET_NOT_PUBLISHABLE",
            detail=meta.non_publishable_reason or "当前资产状态不可发布",
        )

    perm = _RESOURCE_GRANT_PERMISSION[body.resource_type]
    ticket_kind = _RESOURCE_PUBLISH_TICKET_KIND[body.resource_type]
    is_secondary_distribution = False

    if body.publish_layer == "platform":
        if not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可执行平台级发布")
        if meta.tenant_id is not None:
            raise CustomException(
                status_code=400,
                error_code="INVALID_PUBLISH_LAYER",
                detail="租户自建资产仅支持租户级发布，禁止使用平台级发布",
            )
        target_tenant_id: int | None = None
        for item in body.grants:
            if item.grantee_type not in (GranteeType.PLATFORM_ALL, GranteeType.TENANT):
                raise CustomException(
                    status_code=400,
                    error_code="INVALID_GRANTEE_TYPE",
                    detail="平台级发布仅允许授权给 platform_all 或指定 tenant",
                )
    else:
        target_tenant_id = actor.tenant_id
        if meta.tenant_id is None:
            # 平台资产的租户内二次分发：仅允许持 *:grant 权限的租户管理员/安全管理员（或平台超管）在已获平台层授权前提下操作
            if not (actor.is_platform_admin or actor.has_permission(perm)):
                raise CustomException(
                    status_code=403,
                    error_code="PERMISSION_DENIED",
                    detail=f"仅具备 {perm.value} 权限的租户管理员可对平台资产执行租户内二次分发",
                )
            has_plat = await has_platform_grant_for_tenant(
                db,
                actor.tenant_id,
                body.resource_type,
                body.resource_id,
            )
            if not has_plat:
                raise CustomException(
                    status_code=403,
                    error_code="PLATFORM_GRANT_REQUIRED",
                    detail="当前租户尚未获得该平台资产的使用授权，无法执行租户内二次分发",
                )
            is_secondary_distribution = True
        else:
            if meta.tenant_id != actor.tenant_id:
                raise CustomException(
                    status_code=404,
                    error_code="RESOURCE_NOT_FOUND",
                    detail="目标资产不存在或不属于当前租户",
                )
            is_owner = meta.owner_id is not None and meta.owner_id == actor.user_id
            if not (actor.is_platform_admin or actor.has_permission(perm) or is_owner):
                raise CustomException(
                    status_code=403,
                    error_code="PERMISSION_DENIED",
                    detail="仅资产所有者或具备授权权限的管理员可发布该资产",
                )
        for item in body.grants:
            if item.grantee_type == GranteeType.PLATFORM_ALL:
                raise CustomException(
                    status_code=403,
                    error_code="FORBIDDEN",
                    detail="租户级发布禁止授予 platform_all 平台级公共授权",
                )

    # 校验并序列化目标授权列表
    serialized_grants: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()
    for item in body.grants:
        spec = _serialize_grant_item(item, target_tenant_id=target_tenant_id)
        await validate_grantee_in_tenant(
            db,
            tenant_id=target_tenant_id,
            grantee_type=spec["grantee_type"],
            grantee_id=spec["grantee_id"],
        )
        key = (spec["grantee_type"], spec["grantee_id"])
        if key in seen_keys:
            serialized_grants = [g for g in serialized_grants if (g["grantee_type"], g["grantee_id"]) != key]
        seen_keys.add(key)
        serialized_grants.append(spec)

    existing_layer_grants: list[ResourceGrant] = []
    if body.keep_existing_grants:
        existing_layer_grants = await list_layer_resource_grants(
            db,
            tenant_id=target_tenant_id,
            resource_type=body.resource_type,
            resource_id=body.resource_id,
            active_only=True,
        )
        if not serialized_grants and not existing_layer_grants:
            raise CustomException(
                status_code=400,
                error_code="NO_EXISTING_GRANTS",
                detail="当前发布层尚无存量有效授权，无法保留现有授权发布，请至少指定一个授权目标",
            )
    elif not serialized_grants:
        raise CustomException(
            status_code=400,
            error_code="EMPTY_PUBLICATION_GRANTS",
            detail="请至少指定一个发布授权目标，或勾选保留现有授权",
        )

    effective_grants_for_check: list[dict[str, Any]] = []
    chain_targets: list[tuple[str, str]] = []
    if body.keep_existing_grants:
        for existing in existing_layer_grants:
            effective_grants_for_check.append(_grant_orm_to_dict(existing))
            chain_targets.append((existing.grantee_type, existing.grantee_id))
    for spec in serialized_grants:
        effective_grants_for_check.append(spec)
        chain_targets.append((spec["grantee_type"], spec["grantee_id"]))
    chain_targets = list(dict.fromkeys(chain_targets))

    # 审批触发判定（默认策略）
    mode: Literal["direct", "approval_required"]
    mode_reason: str
    if body.publish_layer == "platform":
        mode = "direct"
        mode_reason = "平台管理员执行平台级发布，免审直接生效"
    else:
        tenant = await db.scalar(select(Tenant).where(Tenant.id == actor.tenant_id, Tenant.is_deleted == 0))
        gov_policy = dict(tenant.governance_policy or {}) if tenant is not None else {}
        if await is_tenant_governance_admin(db, actor):
            if bool(gov_policy.get("require_approval_for_admin_publish", False)):
                mode = "approval_required"
                mode_reason = "当前租户治理策略要求管理员发布也需经过审批流程"
            else:
                mode = "direct"
                mode_reason = "租户治理管理员发布，免审直接生效"
        else:
            is_script_skill = body.resource_type == ResourceType.SKILL and bool(meta.has_scripts)
            require_asset_publish = gov_policy.get("require_approval_for_asset_publish", True)
            if require_asset_publish is False and not is_script_skill:
                mode = "direct"
                mode_reason = "当前租户治理策略已关闭普通资产发布审批，免审直接生效"
            else:
                mode = "approval_required"
                mode_reason = (
                    "含可执行脚本的 Skill 发布必须经过安全审批"
                    if is_script_skill
                    else "当前租户治理策略要求普通成员发布资产须先通过审批"
                )

    return _PublicationPlan(
        adapter=adapter,
        meta=meta,
        ticket_kind=ticket_kind,
        target_tenant_id=target_tenant_id,
        is_secondary_distribution=is_secondary_distribution,
        mode=mode,
        mode_reason=mode_reason,
        serialized_grants=serialized_grants,
        effective_grants_for_check=effective_grants_for_check,
        chain_targets=chain_targets,
    )


async def preview_publication(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    body: PublicationPreviewIn,
) -> PublicationPreviewOut:
    """发布预演：校验发布资格、判定直发或审批模式、计算预演审批链并检查依赖资产授权覆盖。"""
    plan = await _prepare_publication_plan(db, actor=actor, body=body)

    approval_chain: list[ApprovalChainStepOut] = []
    if plan.mode == "approval_required":
        raw_chain, _, _ = await preview_approval_chain(
            db,
            actor=actor,
            ticket_kind=plan.ticket_kind,
            grant_targets=plan.chain_targets,
        )
        approval_chain = [ApprovalChainStepOut.model_validate(step) for step in raw_chain]

    raw_warnings = await plan.adapter.inspect_publish_dependencies(
        db,
        body.resource_id,
        target_tenant_id=plan.target_tenant_id,
        grants=plan.effective_grants_for_check,
    )
    warnings = [PublicationDependencyWarningOut.model_validate(item) for item in (raw_warnings or [])]

    return PublicationPreviewOut(
        mode=plan.mode,
        reason=plan.mode_reason,
        approval_chain=approval_chain,
        dependency_warnings=warnings,
    )


async def submit_publication(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    body: PublicationSubmitIn,
) -> PublicationSubmitOut:
    """统一发布提交：直发模式原子固化快照并同步授权；审批模式冻结快照防 TOCTOU 并生成审批工单。"""
    plan = await _prepare_publication_plan(db, actor=actor, body=body)

    if body.expected_version is not None and plan.meta.current_version != body.expected_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="资产版本已变化，请刷新后重试",
        )

    if plan.mode == "direct":
        published_version: int | None
        if plan.is_secondary_distribution:
            published_version = plan.meta.published_version or plan.meta.current_version
        else:
            ver, snapshot, snapshot_sha256 = await plan.adapter.capture_publish_snapshot(db, body.resource_id)
            if plan.target_tenant_id is None:
                with system_cross_tenant_scope("commit_platform_publication"):
                    published_version = await plan.adapter.commit_publication(
                        db,
                        body.resource_id,
                        target_version=ver,
                        snapshot=snapshot,
                        snapshot_sha256=snapshot_sha256,
                    )
                    await db.flush()
            else:
                published_version = await plan.adapter.commit_publication(
                    db,
                    body.resource_id,
                    target_version=ver,
                    snapshot=snapshot,
                    snapshot_sha256=snapshot_sha256,
                )

        skill_ver = published_version if body.resource_type == ResourceType.SKILL else None
        synced_grants = await sync_layer_grants(
            db,
            tenant_id=plan.target_tenant_id,
            resource_type=body.resource_type,
            resource_id=body.resource_id,
            grants_spec=plan.serialized_grants,
            keep_existing_grants=body.keep_existing_grants,
            granted_by_user_id=actor.user_id,
            skill_published_version=skill_ver,
            actor=actor,
            skip_validators=True,
        )

        audit = AuditEvent(
            tenant_id=plan.target_tenant_id,
            actor_id=actor.user_id,
            action="asset.published",
            resource_type=body.resource_type.value,
            resource_id=str(body.resource_id),
            details={
                "publish_layer": body.publish_layer,
                "published_version": published_version,
                "keep_existing_grants": body.keep_existing_grants,
                "secondary_distribution": plan.is_secondary_distribution,
                "grant_ids": [g.id for g in synced_grants],
            },
        )
        db.add(audit)
        if plan.target_tenant_id is None:
            with system_cross_tenant_scope("audit_platform_publication"):
                await db.flush()
        else:
            await db.flush()

        await db.commit()
        grant_outs = await enrich_grants_display(db, synced_grants)
        return PublicationSubmitOut(
            status="published",
            published_version=published_version,
            grants=grant_outs,
            ticket=None,
        )

    # 审批分支：检查同资产同租户是否存在未完结的 PENDING 发布工单
    existing_pending = await db.scalar(
        select(ApprovalTicket.id).where(
            ApprovalTicket.tenant_id == actor.tenant_id,
            ApprovalTicket.resource_type == body.resource_type.value,
            ApprovalTicket.resource_id == body.resource_id,
            ApprovalTicket.ticket_kind == plan.ticket_kind.value,
            ApprovalTicket.state == ApprovalTicketState.PENDING.value,
            ApprovalTicket.is_deleted == 0,
        )
    )
    if existing_pending is not None:
        raise CustomException(
            status_code=409,
            error_code="PENDING_APPROVAL_EXISTS",
            detail="当前资产已存在待审批的发布工单，请等待审批完结或撤回后再提交",
        )

    if plan.is_secondary_distribution:
        ver = plan.meta.published_version or plan.meta.current_version
        snapshot: dict[str, Any] | None = None
        snapshot_sha256: str | None = None
    else:
        ver, snapshot, snapshot_sha256 = await plan.adapter.capture_publish_snapshot(db, body.resource_id)

    requested_payload: dict[str, Any] = {
        "action": "publish",
        "grants": plan.serialized_grants,
        "keep_existing_grants": body.keep_existing_grants,
        "submitted_snapshot": snapshot,
        "snapshot_sha256": snapshot_sha256,
        "resource_name": plan.meta.name,
    }
    if plan.is_secondary_distribution:
        requested_payload["skip_commit_publication"] = True

    ticket = await create_approval_ticket(
        db,
        actor=actor,
        ticket_kind=plan.ticket_kind,
        resource_type=body.resource_type,
        resource_id=body.resource_id,
        resource_version=ver,
        requested_grant_payload=requested_payload,
        reason=body.reason,
        external_oa_ref=body.external_oa_ref,
        skip_target_validator=True,
    )
    [ticket_out] = await enrich_approval_tickets(db, [ticket])
    return PublicationSubmitOut(
        status="pending_approval",
        published_version=None,
        grants=[],
        ticket=ticket_out,
    )


async def unpublish_asset(
    db: AsyncSession,
    *,
    actor: RequestActorContext,
    body: UnpublishIn,
) -> UnpublishOut:
    """统一下架：撤销指定层全部活跃授权、取消该租户下所有待审发布工单，并在无剩余授权时清理发布态快照。"""
    adapter = get_asset_publication_adapter(body.resource_type.value)
    if adapter is None:
        raise CustomException(
            status_code=400,
            error_code="PUBLICATION_ADAPTER_MISSING",
            detail=f"资产类型 {body.resource_type.value} 尚未注册统一发布适配器",
        )

    meta = await adapter.inspect_asset(db, body.resource_id)
    if meta is None:
        raise CustomException(status_code=404, error_code="RESOURCE_NOT_FOUND", detail="目标资产不存在")

    perm = _RESOURCE_GRANT_PERMISSION[body.resource_type]
    ticket_kind = _RESOURCE_PUBLISH_TICKET_KIND[body.resource_type]

    if body.publish_layer == "platform":
        if not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可执行平台级下架")
        if meta.tenant_id is not None:
            raise CustomException(
                status_code=400,
                error_code="INVALID_PUBLISH_LAYER",
                detail="租户自建资产仅支持租户级下架",
            )
        target_tenant_id: int | None = None
    else:
        target_tenant_id = actor.tenant_id
        if meta.tenant_id is None:
            if not (actor.is_platform_admin or actor.has_permission(perm)):
                raise CustomException(
                    status_code=403,
                    error_code="PERMISSION_DENIED",
                    detail=f"仅具备 {perm.value} 权限的租户管理员可取消平台资产的租户内分发",
                )
        else:
            if meta.tenant_id != actor.tenant_id:
                raise CustomException(
                    status_code=404,
                    error_code="RESOURCE_NOT_FOUND",
                    detail="目标资产不存在或不属于当前租户",
                )
            is_owner = meta.owner_id is not None and meta.owner_id == actor.user_id
            if not (actor.is_platform_admin or actor.has_permission(perm) or is_owner):
                raise CustomException(
                    status_code=403,
                    error_code="PERMISSION_DENIED",
                    detail="仅资产所有者或具备授权权限的管理员可下架该资产",
                )

    # 1. 撤销目标层全部活跃 ResourceGrant
    layer_grants = await list_layer_resource_grants(
        db,
        tenant_id=target_tenant_id,
        resource_type=body.resource_type,
        resource_id=body.resource_id,
    )
    revoked_grants = 0
    for grant in layer_grants:
        ok = await revoke_resource_grant(
            db,
            grant_id=grant.id,
            actor_id=actor.user_id,
            actor=actor,
        )
        if ok:
            revoked_grants += 1

    # 2. 取消该资产在当前租户下所有 PENDING 发布工单
    now = shanghai_now(naive=True)
    pending_tickets = list(
        (
            await db.scalars(
                select(ApprovalTicket).where(
                    ApprovalTicket.tenant_id == actor.tenant_id,
                    ApprovalTicket.resource_type == body.resource_type.value,
                    ApprovalTicket.resource_id == body.resource_id,
                    ApprovalTicket.ticket_kind == ticket_kind.value,
                    ApprovalTicket.state == ApprovalTicketState.PENDING.value,
                    ApprovalTicket.is_deleted == 0,
                )
            )
        ).all()
    )
    cancelled_payloads: list[dict[str, Any]] = []
    for ticket in pending_tickets:
        ticket.state = ApprovalTicketState.CANCELLED.value
        ticket.current_approver_org_id = None
        ticket.decided_at = now
        ticket.version += 1
        db.add(
            AuditEvent(
                tenant_id=ticket.tenant_id,
                actor_id=actor.user_id,
                action="approval_ticket.cancelled",
                resource_type="approval_ticket",
                resource_id=ticket.id,
                details={
                    "reason": "asset_unpublished",
                    "publish_layer": body.publish_layer,
                    "resource_type": ticket.resource_type,
                    "resource_id": ticket.resource_id,
                },
            )
        )
        cancelled_payloads.append(
            {
                "ticket_id": ticket.id,
                "tenant_id": ticket.tenant_id,
                "ticket_kind": ticket.ticket_kind,
                "state": ticket.state,
                "resource_type": ticket.resource_type,
                "resource_id": ticket.resource_id,
                "external_oa_ref": ticket.external_oa_ref,
            }
        )
    if pending_tickets:
        await db.flush()

    # 3. 若该资产已无任何剩余活跃授权，则调用 clear_publication 清理发布态
    cleared_publication = False
    if meta.tenant_id is None:
        if body.publish_layer == "platform":
            with system_cross_tenant_scope("clear_platform_publication"):
                remaining = int(
                    (
                        await db.scalar(
                            select(func.count())
                            .select_from(ResourceGrant)
                            .where(
                                ResourceGrant.tenant_id.is_(None),
                                ResourceGrant.resource_type == body.resource_type.value,
                                ResourceGrant.resource_id == body.resource_id,
                                ResourceGrant.is_deleted == 0,
                            )
                        )
                    )
                    or 0
                )
                if remaining == 0:
                    await adapter.clear_publication(db, body.resource_id)
                    await db.flush()
                    cleared_publication = True
    else:
        remaining = int(
            (
                await db.scalar(
                    select(func.count())
                    .select_from(ResourceGrant)
                    .where(
                        ResourceGrant.tenant_id == actor.tenant_id,
                        ResourceGrant.resource_type == body.resource_type.value,
                        ResourceGrant.resource_id == body.resource_id,
                        ResourceGrant.is_deleted == 0,
                    )
                )
            )
            or 0
        )
        if remaining == 0:
            await adapter.clear_publication(db, body.resource_id)
            cleared_publication = True

    # 4. 记录下架审计
    db.add(
        AuditEvent(
            tenant_id=target_tenant_id,
            actor_id=actor.user_id,
            action="asset.unpublished",
            resource_type=body.resource_type.value,
            resource_id=str(body.resource_id),
            details={
                "publish_layer": body.publish_layer,
                "revoked_grants": revoked_grants,
                "cancelled_tickets": len(pending_tickets),
                "cleared_publication": cleared_publication,
            },
        )
    )
    if target_tenant_id is None:
        with system_cross_tenant_scope("audit_platform_unpublish"):
            await db.flush()
    else:
        await db.flush()

    await db.commit()

    for payload in cancelled_payloads:
        await notify_approval_webhook("approval_ticket.cancelled", payload)

    return UnpublishOut(
        revoked_grants=revoked_grants,
        cancelled_tickets=len(pending_tickets),
        cleared_publication=cleared_publication,
    )
