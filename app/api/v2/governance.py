# -*- coding: utf-8 -*-
"""企业治理统一资产授权（ResourceGrant）与多级审批工单（ApprovalTicket）v2 薄路由（纯 GET/POST）。"""

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import ApprovalTicketKind, ApprovalTicketState, GrantAccessLevel, GranteeType, PermissionCode, ResourceType
from app.core.http import optional_if_match, require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor
from app.db.session import get_db_session
from app.schemas.governance import (
    ApprovalTicketCreateIn, ApprovalTicketDecisionIn, ApprovalTicketOut, ApprovalTicketPageOut,
    PublicationPreviewIn, PublicationPreviewOut, PublicationSubmitIn, PublicationSubmitOut,
    ResourceGrantOut, ResourceGrantUpsertIn, UnpublishIn, UnpublishOut,
)
from app.services.auth.approvals import (
    approve_ticket, cancel_ticket, create_approval_ticket, enrich_approval_tickets,
    get_approval_ticket, list_approval_tickets, reject_ticket,
)
from app.services.auth.grants import (
    enrich_grants_display, get_resource_grant, has_resource_grant, list_resource_grants,
    principal_context_from_actor, revoke_resource_grant, upsert_resource_grant,
)
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.auth.publications import preview_publication, submit_publication, unpublish_asset

router = APIRouter(prefix="/governance", tags=["governance"])
ActorDep = Annotated[RequestActorContext, Depends(get_current_actor)]
DbDep = Annotated[AsyncSession, Depends(get_db_session)]
OptVerDep = Annotated[int | None, Depends(optional_if_match)]
ReqVerDep = Annotated[int, Depends(require_if_match)]

_GRANT_PERM: dict[ResourceType, PermissionCode] = {
    ResourceType.MCP_CONNECTION: PermissionCode.MCP_GRANT, ResourceType.SKILL: PermissionCode.SKILL_GRANT,
    ResourceType.AGENT: PermissionCode.AGENT_GRANT, ResourceType.MODEL: PermissionCode.MODEL_GRANT,
}


async def _can_access_asset_grants(
    db: AsyncSession, actor: RequestActorContext, rtype: ResourceType, rid: int, *, allow_audit: bool = False, check_owner: bool = True,
) -> bool:
    if actor.is_platform_admin or actor.has_permission(_GRANT_PERM[rtype]) or (allow_audit and actor.has_permission(PermissionCode.AUDIT_READ)):
        return True
    if await has_resource_grant(db, principal_context_from_actor(actor), rtype, rid, min_access_level=GrantAccessLevel.MANAGE):
        return True
    if check_owner and (adp := get_asset_publication_adapter(rtype.value)) is not None:
        meta = await adp.inspect_asset(db, rid)
        return meta is not None and meta.tenant_id == actor.tenant_id and meta.owner_id is not None and meta.owner_id == actor.user_id
    return False


async def _ticket_out(db: AsyncSession, response: Response, ticket: Any) -> ApprovalTicketOut:
    [out] = await enrich_approval_tickets(db, [ticket])
    set_etag(response, out.version)
    return out


@router.get("/grants", response_model=list[ResourceGrantOut], summary="查询指定资产的活跃授权列表")
async def get_governance_grants(
    actor: ActorDep, db: DbDep,
    resource_type: ResourceType = Query(description="被授权资产类型"),
    resource_id: int = Query(ge=1, description="被授权资产主键 ID"),
    grantee_type: GranteeType | None = Query(default=None, description="按接收方主体类型筛选"),
) -> list[ResourceGrantOut]:
    if not await _can_access_asset_grants(db, actor, resource_type, resource_id, allow_audit=True):
        raise CustomException(status_code=403, error_code="PERMISSION_DENIED", detail="无权查看该资产的授权记录")
    rows = await list_resource_grants(db, resource_type=resource_type, resource_id=resource_id, grantee_type=grantee_type)
    return await enrich_grants_display(db, rows)


@router.post("/grants/upsert", response_model=ResourceGrantOut, summary="新增或更新资产授权记录")
async def upsert_governance_grant(
    body: ResourceGrantUpsertIn, response: Response, actor: ActorDep, db: DbDep, expected_version: OptVerDep = None,
) -> ResourceGrantOut:
    adp = get_asset_publication_adapter(body.resource_type.value)
    meta = await adp.inspect_asset(db, body.resource_id) if adp is not None else None
    is_plat = meta.tenant_id is None if meta is not None else (adp is None and body.grantee_type == GranteeType.PLATFORM_ALL)
    if body.grantee_type == GranteeType.PLATFORM_ALL:
        if not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可授予 platform_all 公共资产权限")
        target_tid: int | None = None
    elif is_plat and actor.is_platform_admin and body.grantee_type == GranteeType.TENANT:
        target_tid = None
    else:
        perm = _GRANT_PERM[body.resource_type]
        if not actor.has_permission(perm):
            raise CustomException(status_code=403, error_code="PERMISSION_DENIED", detail=f"缺少所需授权权限：{perm.value}")
        target_tid = actor.tenant_id
    grant = await upsert_resource_grant(
        db, tenant_id=target_tid, resource_type=body.resource_type, resource_id=body.resource_id,
        grantee_type=body.grantee_type, grantee_id=body.grantee_id, access_level=body.access_level,
        policy_payload=body.policy_payload, granted_by_user_id=actor.user_id, expires_at=body.expires_at, expected_version=expected_version,
    )
    await db.commit()
    await db.refresh(grant)
    [out] = await enrich_grants_display(db, [grant])
    set_etag(response, out.version)
    return out


@router.post("/grants/{grant_id}/revoke", status_code=204, response_class=Response, summary="撤销指定资产授权记录")
async def revoke_governance_grant(grant_id: int, actor: ActorDep, db: DbDep, expected_version: OptVerDep = None) -> Response:
    if (grant := await get_resource_grant(db, grant_id)) is None:
        raise CustomException(status_code=404, error_code="GRANT_NOT_FOUND", detail="授权记录不存在")
    if grant.tenant_id is None or grant.grantee_type == GranteeType.PLATFORM_ALL.value:
        if not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可撤销平台级公共授权")
    else:
        rtype = ResourceType(grant.resource_type)
        if not await _can_access_asset_grants(db, actor, rtype, grant.resource_id, check_owner=(grant.tenant_id == actor.tenant_id)):
            raise CustomException(status_code=403, error_code="PERMISSION_DENIED", detail=f"缺少所需授权权限：{_GRANT_PERM[rtype].value}")
    if not await revoke_resource_grant(db, grant_id=grant_id, expected_version=expected_version, actor_id=actor.user_id, actor=actor):
        raise CustomException(status_code=404, error_code="GRANT_NOT_FOUND", detail="授权记录不存在")
    await db.commit()
    return Response(status_code=204)


@router.post("/publications/preview", response_model=PublicationPreviewOut, summary="预演资产发布策略、审批链与依赖风险")
async def preview_governance_publication(body: PublicationPreviewIn, actor: ActorDep, db: DbDep) -> PublicationPreviewOut:
    return await preview_publication(db, actor=actor, body=body)


@router.post("/publications/submit", response_model=PublicationSubmitOut, summary="提交资产发布（免审直发或发起审批工单）")
async def submit_governance_publication(body: PublicationSubmitIn, actor: ActorDep, db: DbDep) -> PublicationSubmitOut:
    return await submit_publication(db, actor=actor, body=body)


@router.post("/publications/unpublish", response_model=UnpublishOut, summary="下架资产并撤销对应层全部授权与待审工单")
async def unpublish_governance_asset(body: UnpublishIn, actor: ActorDep, db: DbDep) -> UnpublishOut:
    return await unpublish_asset(db, actor=actor, body=body)


@router.post("/approval-tickets", response_model=ApprovalTicketOut, status_code=201, summary="发起资产发布或访问审批工单")
async def create_governance_approval_ticket(body: ApprovalTicketCreateIn, response: Response, actor: ActorDep, db: DbDep) -> ApprovalTicketOut:
    ticket = await create_approval_ticket(
        db, actor=actor, ticket_kind=body.ticket_kind, resource_type=body.resource_type, resource_id=body.resource_id,
        resource_version=body.resource_version, target_org_id=body.target_org_id,
        requested_grant_payload=body.requested_grant_payload, reason=body.reason, external_oa_ref=body.external_oa_ref,
    )
    return await _ticket_out(db, response, ticket)


@router.get("/approval-tickets", response_model=ApprovalTicketPageOut, summary="分页查询审批工单列表")
async def list_governance_approval_tickets(
    actor: ActorDep, db: DbDep,
    scope: Literal["mine", "pending_my_review", "all"] = Query(default="mine", description="查询视角：mine / pending_my_review / all"),
    state: ApprovalTicketState | None = Query(default=None, description="按工单状态筛选"),
    ticket_kind: ApprovalTicketKind | None = Query(default=None, description="按工单类型筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> ApprovalTicketPageOut:
    items, total = await list_approval_tickets(db, actor=actor, scope=scope, state=state, ticket_kind=ticket_kind, page=page, page_size=page_size)
    return ApprovalTicketPageOut(items=await enrich_approval_tickets(db, items), total=total, page=page, page_size=page_size)


@router.get("/approval-tickets/{ticket_id}", response_model=ApprovalTicketOut, summary="查看审批工单详情")
async def read_governance_approval_ticket(ticket_id: str, response: Response, actor: ActorDep, db: DbDep) -> ApprovalTicketOut:
    return await _ticket_out(db, response, await get_approval_ticket(db, actor=actor, ticket_id=ticket_id))


@router.post("/approval-tickets/{ticket_id}/approve", response_model=ApprovalTicketOut, summary="审批通过当前节点")
async def approve_governance_ticket(
    ticket_id: str, body: ApprovalTicketDecisionIn, response: Response, expected_version: ReqVerDep, actor: ActorDep, db: DbDep,
) -> ApprovalTicketOut:
    return await _ticket_out(db, response, await approve_ticket(db, actor=actor, ticket_id=ticket_id, expected_version=expected_version, comment=body.comment))


@router.post("/approval-tickets/{ticket_id}/reject", response_model=ApprovalTicketOut, summary="驳回审批工单")
async def reject_governance_ticket(
    ticket_id: str, body: ApprovalTicketDecisionIn, response: Response, expected_version: ReqVerDep, actor: ActorDep, db: DbDep,
) -> ApprovalTicketOut:
    return await _ticket_out(db, response, await reject_ticket(db, actor=actor, ticket_id=ticket_id, expected_version=expected_version, comment=body.comment))


@router.post("/approval-tickets/{ticket_id}/cancel", response_model=ApprovalTicketOut, summary="撤回待审批工单")
async def cancel_governance_ticket(ticket_id: str, response: Response, expected_version: ReqVerDep, actor: ActorDep, db: DbDep) -> ApprovalTicketOut:
    return await _ticket_out(db, response, await cancel_ticket(db, actor=actor, ticket_id=ticket_id, expected_version=expected_version))
