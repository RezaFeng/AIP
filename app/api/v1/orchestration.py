# -*- coding: utf-8 -*-
"""多 Agent 编排对话薄路由层。"""

from contextlib import suppress

from fastapi import APIRouter, Depends, Header, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.response import api_response
from app.core.security import (
    STREAM_COOKIE_NAME,
    STREAM_TICKET_SECONDS,
    get_current_admin,
    get_orchestration_stream_admin,
    make_orchestration_stream_ticket,
)
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.orchestration import (
    OrchestrationDispatchIn,
    OrchestrationInterruptIn,
    OrchestrationThreadCreateIn,
    OrchestrationThreadUpdateIn,
)
from app.services.orchestration.hub import (
    cancel_turn,
    create_thread,
    delete_thread,
    dispatch_turn,
    get_thread_snapshot,
    list_available_models,
    list_members,
    list_threads,
    owned_thread,
    resolve_turn_interrupt,
    update_thread,
)
from app.services.orchestration.runtime import build_orchestration_stream
from app.services.sandbox.sessions import destroy_scope_sandbox

router = APIRouter(prefix="/orchestration", tags=["orchestration"])


@router.get("/agents", summary="查询可参与编排的成员 Agent")
async def members(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_members(db, actor.id), is_pop=False)


@router.post("/threads", summary="创建多 Agent 编排对话")
async def create_orchestration_thread(
    body: OrchestrationThreadCreateIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    status_code, data = await create_thread(db, actor.id, str(body.id))
    return api_response(http_code=status_code, code=status_code, data=data)


@router.get("/threads", summary="分页查询我的编排主对话")
async def list_orchestration_threads(
    cursor: str | None = Query(default=None, description="键集分页游标"),
    limit: int = Query(30, ge=1, le=100, description="单页返回数量", examples=[30]),
    archived: bool = Query(False, description="是否查询归档目录", examples=[False]),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await list_threads(db, actor.id, cursor=cursor, limit=limit, archived=archived), is_pop=False)


@router.get("/models", summary="查询编排对话可用模型")
async def list_orchestration_models(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(
        data=await list_available_models(db, settings=get_config().to_orchestration_settings()),
        is_pop=False,
    )


@router.put("/threads/{thread_id}", summary="重命名、归档、恢复或切换编排主对话模型")
async def update_orchestration_thread(
    thread_id: str,
    body: OrchestrationThreadUpdateIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    config = get_config()
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    data = await update_thread(
        db,
        thread_id,
        actor.id,
        expected_version=body.expected_version,
        changes=changes,
        title=body.title,
        archived=body.archived,
        model_id=body.model_id,
        settings=config.to_orchestration_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
    return api_response(data=data)


@router.delete("/threads/{thread_id}", summary="删除编排主对话")
async def delete_orchestration_thread(
    thread_id: str,
    expected_version: int = Query(ge=1, description="预期主对话版本", examples=[1]),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await delete_thread(db, thread_id, actor.id, expected_version)
    with suppress(Exception):
        await destroy_scope_sandbox(
            async_sessionmaker(db.bind, expire_on_commit=False),
            owner_id=actor.id,
            orchestration_thread_id=thread_id,
            settings=get_config().to_app_settings(),
        )
    return api_response(message="主对话已删除")


@router.get("/threads/{thread_id}", summary="恢复编排主对话及分页轮次快照")
async def thread_snapshot(
    thread_id: str,
    limit: int | None = Query(default=None, ge=1, le=50),
    before_turn: int | None = Query(default=None, ge=1),
    cursor: str | None = Query(default=None, pattern=r"^[0-9a-f]{64}$"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await get_thread_snapshot(
            db,
            thread_id,
            actor.id,
            limit=limit,
            before_turn=before_turn,
            cursor=cursor,
        ),
    )


@router.post("/threads/{thread_id}/stream-ticket", summary="签发编排主对话 SSE 订阅凭证")
async def issue_stream_ticket(
    thread_id: str,
    request: Request,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await owned_thread(db, thread_id, actor.id)
    response = api_response(data={"expires_in": STREAM_TICKET_SECONDS})
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(
        key=STREAM_COOKIE_NAME,
        value=make_orchestration_stream_ticket(actor, request.state.auth_session_id, thread_id),
        max_age=STREAM_TICKET_SECONDS,
        path=f"/api/v1/orchestration/threads/{thread_id}/stream",
        secure=get_config().stream_cookie_secure,
        httponly=True,
        samesite="strict",
    )
    return response


@router.get("/threads/{thread_id}/stream", summary="订阅编排主对话多路复用实时事件流")
async def stream_thread(
    thread_id: str,
    request: Request,
    after: int = Query(default=0, ge=0, description="已收到的最后编排事件 ID"),
    run_cursors: str | None = Query(default=None, description="按 run_id 索引的已收到 AG-UI 帧序号 JSON 映射"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID", description="上次收到的编排主对话事件 ID"),
    actor: Admin = Depends(get_orchestration_stream_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return await build_orchestration_stream(
        thread_id,
        request,
        actor,
        db,
        after=after,
        last_event_id=last_event_id,
        raw_run_cursors=run_cursors,
        redis_enabled=get_config().REDIS_ENABLED,
    )


@router.post("/threads/{thread_id}/turns/{turn}/cancel", summary="停止编排整轮任务")
async def cancel_orchestration_turn(
    thread_id: str,
    turn: int,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await cancel_turn(db, thread_id, turn, actor.id, redis_enabled=get_config().REDIS_ENABLED)
    return api_response(message="已请求停止本轮")


@router.post("/threads/{thread_id}/runs/{run_id}/interrupt", summary="提交编排轮次的中断处置决定")
async def resolve_orchestration_run(
    thread_id: str,
    run_id: str,
    body: OrchestrationInterruptIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    config = get_config()
    actions = [item.model_dump(mode="json") for item in body.decisions] if body.decisions is not None else None
    answer = body.answer.model_dump(mode="json") if body.answer is not None else None
    await resolve_turn_interrupt(
        db,
        thread_id,
        run_id,
        actor.id,
        interrupt_id=body.interrupt_id,
        decision=body.decision,
        decisions=actions,
        answer=answer,
        scope=body.scope,
        run_settings=config.to_run_runtime_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
    return api_response(message="中断处置已记录")


@router.post("/threads/{thread_id}/dispatch", summary="按协同模式统一派发本轮任务")
async def route_turn(
    thread_id: str,
    body: OrchestrationDispatchIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    config = get_config()
    status_code, data = await dispatch_turn(
        db,
        thread_id,
        actor,
        body,
        settings=config.to_orchestration_settings(),
        mcp_settings=config.to_mcp_settings(),
        run_settings=config.to_run_runtime_settings(),
        artifact_settings=config.to_artifact_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
    return api_response(code=status_code, http_code=status_code, data=data)
