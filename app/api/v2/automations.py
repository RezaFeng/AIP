# -*- coding: utf-8 -*-
"""自动化域薄路由：规则 CRUD、日程预览、启停、立即运行、Standing Grants、站内收件箱与 Inbound Webhook（v2）。"""

from typing import Literal

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.automation import AutomationState, AutomationTriggerType
from app.core.enums.governance import PermissionCode
from app.core.http import require_idempotency_key, require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_user, require_permission
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.automation import (
    AutomationCreateIn,
    AutomationCreateOut,
    AutomationDispatchOut,
    AutomationDispatchPageOut,
    AutomationInboxPageOut,
    AutomationInboxSummaryOut,
    AutomationOut,
    AutomationPageOut,
    AutomationSchedulePreviewIn,
    AutomationSchedulePreviewOut,
    AutomationUpdateIn,
    StandingGrantRevokeIn,
    WebhookSecretRotateOut,
    WebhookTriggerAcceptedOut,
)
from app.services.automations.dispatcher import trigger_automation_manual, trigger_automation_webhook
from app.services.automations.service import (
    create_automation,
    delete_automation,
    get_inbox_summary,
    get_owned_automation,
    list_automation_dispatches,
    list_automations,
    list_inbox,
    mark_all_inbox_read,
    mark_dispatch_read,
    pause_automation,
    preview_automation_schedule,
    resume_automation,
    revoke_standing_grants,
    rotate_webhook_secret,
    serialize_automation,
    update_automation,
)

router = APIRouter(prefix="/automations", tags=["automations"])


@router.post("/schedule-preview", response_model=AutomationSchedulePreviewOut, summary="校验触发配置并预览未来若干次运行时间")
async def preview_schedule_route(
    body: AutomationSchedulePreviewIn,
    _actor: Admin = Depends(get_current_user),
) -> AutomationSchedulePreviewOut:
    return preview_automation_schedule(body, settings=get_config().to_automation_settings())


@router.get("/inbox/summary", response_model=AutomationInboxSummaryOut, summary="读取自动化收件箱未读与待审批角标计数")
async def get_inbox_summary_route(
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationInboxSummaryOut:
    return await get_inbox_summary(db, actor.id)


@router.get("/inbox", response_model=AutomationInboxPageOut, summary="分页查询跨全部自动化的站内运行收件箱")
async def list_inbox_route(
    filter_kind: str = Query(default="all", alias="filter", pattern="^(all|unread|waiting_approval|failed)$", description="收件箱筛选视图"),
    project_id: str | None = Query(default=None, max_length=36, description="按所属个人项目工作区 ID 筛选"),
    unassigned: bool = Query(default=False, description="仅筛选未归属任何项目工作区的默认工作区记录"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationInboxPageOut:
    return await list_inbox(
        db,
        actor.id,
        filter_kind=filter_kind,
        project_id=project_id,
        unassigned=unassigned,
        page=page,
        page_size=page_size,
    )


@router.post("/inbox/read-all", status_code=204, response_class=Response, summary="将当前用户全部自动化收件箱记录标记为已读")
async def mark_all_inbox_read_route(
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await mark_all_inbox_read(db, actor.id)
    return Response(status_code=204)


@router.post("/dispatches/{dispatch_id}/read", status_code=204, response_class=Response, summary="将单条触发记录标记为已读")
async def mark_dispatch_read_route(
    dispatch_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await mark_dispatch_read(db, dispatch_id, actor.id)
    return Response(status_code=204)


@router.post(
    "/webhooks/{webhook_key}",
    response_model=WebhookTriggerAcceptedOut,
    status_code=202,
    summary="Inbound Webhook 外部回调触发入口（异步受理返回 202）",
)
async def inbound_webhook_route(
    webhook_key: str,
    request: Request,
    db: AsyncSession = Depends(get_db_session),
) -> WebhookTriggerAcceptedOut:
    raw_body = await request.body()
    headers = dict(request.headers.items())
    return await trigger_automation_webhook(
        db,
        webhook_key,
        raw_body,
        headers,
        settings=get_config().to_app_settings(),
    )


@router.post("", response_model=AutomationCreateOut, status_code=201, summary="创建自动化规则")
async def create_automation_route(
    body: AutomationCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.AUTOMATION_CREATE)),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationCreateOut:
    out = await create_automation(db, body, actor.user_id, settings=get_config().to_automation_settings())
    set_etag(response, out.version)
    return out


@router.get("", response_model=AutomationPageOut, summary="分页查询当前用户的自动化规则列表")
async def list_automations_route(
    scope: Literal["personal", "space", "all"] = Query(
        default="personal",
        description="归属域筛选：personal 个人任务，space 我所在协作群任务，all 全部",
    ),
    space_id: str | None = Query(default=None, max_length=64, description="按指定协作空间 ID 筛选群任务"),
    project_id: str | None = Query(default=None, max_length=36, description="按所属个人项目工作区 ID 筛选"),
    unassigned: bool = Query(default=False, description="仅筛选未归属任何项目工作区与协作空间的默认工作区任务"),
    state: AutomationState | None = Query(default=None, description="按状态筛选：active / paused / completed"),
    trigger_type: AutomationTriggerType | None = Query(default=None, description="按触发器类型筛选"),
    q: str | None = Query(default=None, max_length=128, description="按名称或指令关键词搜索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationPageOut:
    return await list_automations(
        db,
        actor.id,
        scope=scope,
        space_id=space_id,
        project_id=project_id,
        unassigned=unassigned,
        state=state,
        trigger_type=trigger_type,
        search=q,
        page=page,
        page_size=page_size,
    )


@router.get("/{automation_id}", response_model=AutomationOut, summary="查看自动化规则详情")
async def get_automation_route(
    automation_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationOut:
    item = await get_owned_automation(db, automation_id, actor.id)
    out = await serialize_automation(db, item, actor_id=actor.id)
    set_etag(response, out.version)
    return out


@router.post("/{automation_id}/update", response_model=AutomationOut, summary="局部更新自动化规则")
async def update_automation_route(
    automation_id: str,
    body: AutomationUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationOut:
    out = await update_automation(
        db,
        automation_id,
        body,
        actor.id,
        expected_version=expected_version,
        settings=get_config().to_automation_settings(),
    )
    set_etag(response, out.version)
    return out


@router.post("/{automation_id}/pause", response_model=AutomationOut, summary="暂停自动化规则")
async def pause_automation_route(
    automation_id: str,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationOut:
    out = await pause_automation(db, automation_id, actor.id, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/{automation_id}/resume", response_model=AutomationOut, summary="恢复启用自动化规则")
async def resume_automation_route(
    automation_id: str,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationOut:
    out = await resume_automation(db, automation_id, actor.id, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/{automation_id}/delete", status_code=204, response_class=Response, summary="软删除自动化规则并取消关联活跃运行")
async def delete_automation_route(
    automation_id: str,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_automation(
        db,
        automation_id,
        actor.id,
        expected_version=expected_version,
        redis_enabled=get_config().REDIS_ENABLED,
    )
    return Response(status_code=204)


@router.post("/{automation_id}/trigger", response_model=AutomationDispatchOut, status_code=202, summary="手动立即试跑自动化（不影响原定计划节奏）")
async def trigger_automation_route(
    automation_id: str,
    idempotency_key: str = Depends(require_idempotency_key),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationDispatchOut:
    return await trigger_automation_manual(
        db,
        automation_id,
        actor,
        idempotency_key=idempotency_key,
        settings=get_config().to_app_settings(),
    )


@router.get("/{automation_id}/dispatches", response_model=AutomationDispatchPageOut, summary="分页查询单条自动化的触发历史时间线")
async def list_automation_dispatches_route(
    automation_id: str,
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationDispatchPageOut:
    return await list_automation_dispatches(db, automation_id, actor.id, page=page, page_size=page_size)


@router.post("/{automation_id}/webhook/rotate-secret", response_model=WebhookSecretRotateOut, summary="生成或轮换 Webhook 一次性回调密钥")
async def rotate_webhook_secret_route(
    automation_id: str,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> WebhookSecretRotateOut:
    out = await rotate_webhook_secret(db, automation_id, actor.id, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/{automation_id}/standing-grants/revoke", response_model=AutomationOut, summary="撤销自动化的全部或指定常驻工具授权")
async def revoke_standing_grants_route(
    automation_id: str,
    body: StandingGrantRevokeIn,
    response: Response,
    expected_grants_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AutomationOut:
    out = await revoke_standing_grants(
        db,
        automation_id,
        actor.id,
        expected_grants_version=expected_grants_version,
        tool_id=body.tool_id,
    )
    set_etag(response, out.standing_grants.version)
    return out
