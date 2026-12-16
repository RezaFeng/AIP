# -*- coding: utf-8 -*-
"""长期记忆管理薄路由（v2，纯 GET/POST 强类型契约；范围授权、审批与状态机全部由记忆服务负责）。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.memory import MemoryItemState, MemoryKind, MemoryScopeKind
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor
from app.db.session import get_db_session
from app.schemas.memory import (
    MemoryCreateIn,
    MemoryForgetIn,
    MemoryItemOut,
    MemoryItemPageOut,
    MemoryOverviewOut,
    MemoryReviewIn,
    MemoryReviseIn,
    MemoryScopeTargetIn,
    MemorySearchOut,
    MemorySettingsOut,
    MemorySettingsUpdateIn,
)
from app.services.memory.service import (
    MemoryActor,
    create_memory_item,
    forget_memory_item,
    get_memory_item,
    get_memory_overview,
    get_memory_runtime,
    get_memory_settings,
    list_memory_items,
    review_memory_proposal,
    revise_memory_item,
    search_memories_for_actor,
    update_memory_settings,
)

router = APIRouter(prefix="/memories", tags=["memories"])


def _actor(ctx: RequestActorContext) -> MemoryActor:
    return MemoryActor(tenant_id=ctx.tenant_id, user_id=ctx.user_id)


def _target(
    scope_kind: MemoryScopeKind = Query(description="范围维度：personal / agent / project / project_agent / space"),
    agent_id: int | None = Query(default=None, gt=0, description="Agent 专属范围的 Agent ID"),
    project_id: str | None = Query(default=None, max_length=36, description="项目工作区 ID"),
    space_id: str | None = Query(default=None, max_length=36, description="协作空间 ID"),
) -> MemoryScopeTargetIn:
    return MemoryScopeTargetIn(kind=scope_kind, agent_id=agent_id, project_id=project_id, space_id=space_id)


@router.get("", response_model=MemoryItemPageOut, summary="分页查看范围内的记忆与待确认建议")
async def list_memories_route(
    target: MemoryScopeTargetIn = Depends(_target),
    state: MemoryItemState | None = Query(default=None, description="按状态筛选；留空返回生效与待确认"),
    kind: MemoryKind | None = Query(default=None, description="按记忆类别筛选：preference / fact / decision / experience"),
    q: str | None = Query(default=None, max_length=200, description="按主题、正文或适用条件关键词模糊筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=50, ge=1, le=100, description="每页数量"),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryItemPageOut:
    return await list_memory_items(
        db,
        _actor(actor),
        target,
        state=state,
        kind=kind,
        q=q,
        page=page,
        page_size=page_size,
    )


@router.get("/overview", response_model=MemoryOverviewOut, summary="获取当前用户跨四维授权可见记忆范围的分类总览")
async def get_memory_overview_route(
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryOverviewOut:
    return await get_memory_overview(db, _actor(actor))


@router.get("/search", response_model=MemorySearchOut, summary="在指定范围内预览记忆召回结果")
async def search_memories_route(
    target: MemoryScopeTargetIn = Depends(_target),
    q: str = Query(min_length=1, max_length=500, description="检索问题"),
    context_window: int | None = Query(default=None, gt=0, description="按模型上下文窗口计算动态召回预算；留空使用保守默认窗口"),
    actor: RequestActorContext = Depends(get_current_actor),
) -> MemorySearchOut:
    return await search_memories_for_actor(get_memory_runtime(), _actor(actor), target, q, context_window=context_window)


@router.get("/settings", response_model=MemorySettingsOut, summary="查看范围记忆策略")
async def get_memory_settings_route(
    target: MemoryScopeTargetIn = Depends(_target),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemorySettingsOut:
    return await get_memory_settings(db, _actor(actor), target)


@router.post("/settings", response_model=MemorySettingsOut, summary="更新范围记忆策略")
async def update_memory_settings_route(
    body: MemorySettingsUpdateIn,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemorySettingsOut:
    return await update_memory_settings(db, _actor(actor), body)


@router.post("", response_model=MemoryItemOut, status_code=201, summary="人工新增记忆")
async def create_memory_route(
    body: MemoryCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryItemOut:
    out = await create_memory_item(db, _actor(actor), body)
    set_etag(response, out.revision)
    return out


@router.get("/{item_id}", response_model=MemoryItemOut, summary="查看单条记忆")
async def get_memory_route(
    item_id: int,
    response: Response,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryItemOut:
    out = await get_memory_item(db, _actor(actor), item_id)
    set_etag(response, out.revision)
    return out


@router.post("/{item_id}/revise", response_model=MemoryItemOut, summary="更正生效记忆（If-Match 乐观锁）")
async def revise_memory_route(
    item_id: int,
    body: MemoryReviseIn,
    response: Response,
    expected_revision: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryItemOut:
    out = await revise_memory_item(db, _actor(actor), item_id, expected_revision, body)
    set_etag(response, out.revision)
    return out


@router.post("/{item_id}/forget", response_model=MemoryItemOut, summary="遗忘记忆（If-Match 乐观锁）")
async def forget_memory_route(
    item_id: int,
    body: MemoryForgetIn,
    response: Response,
    expected_revision: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryItemOut:
    out = await forget_memory_item(db, _actor(actor), item_id, expected_revision, body)
    set_etag(response, out.revision)
    return out


@router.post("/{item_id}/review", response_model=MemoryItemOut, summary="确认、编辑后确认或驳回待审建议（If-Match 乐观锁）")
async def review_memory_route(
    item_id: int,
    body: MemoryReviewIn,
    response: Response,
    expected_revision: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> MemoryItemOut:
    out = await review_memory_proposal(db, _actor(actor), item_id, expected_revision, body)
    set_etag(response, out.revision)
    return out
