# -*- coding: utf-8 -*-
"""运行域路由：运行查询、快照、取消、分叉、子代理、跨度、事件流、Bearer SSE 与中断审批（v2）。"""

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.run import RunState
from app.core.http import require_idempotency_key, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent_session import SessionMessageOut, SessionOut
from app.schemas.artifact import ArtifactOut
from app.schemas.run import (
    InterruptOut,
    RunDetailOut,
    RunEventPageOut,
    RunInterruptResolveIn,
    RunOut,
    RunPageOut,
    RunSnapshotOut,
    RunSpanPageOut,
    RunSteerIn,
    RunSteerOut,
    ToolApprovalResolveIn,
)
from app.services.artifacts.store import list_run_generated_artifacts
from app.services.runs.interrupts import interrupt_output, resolve_interrupt_by_id
from app.services.runs.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    drain_run_notifications,
    enqueue_run_steering,
    get_event_seq,
    request_cancel,
)
from app.services.runs.streaming.bus import notify_run_event
from app.services.runs.queries import (
    get_run_interrupt_by_id,
    list_run_children_with_interrupts,
    list_run_events_page,
    list_run_interrupts,
    list_run_spans,
    list_user_runs,
    read_run_detail,
    read_run_snapshot,
)
from app.services.runs.streaming.sse import build_run_stream, get_authorized_run
from app.services.sessions.protocol import load_run_messages
from app.services.sessions.service import fork_run_to_session

router = APIRouter(prefix="/runs", tags=["runs"])


@router.get("", response_model=RunPageOut, summary="分页查询当前用户的运行列表")
async def list_runs_route(
    session_id: str | None = Query(default=None, max_length=36, description="按会话 ID 筛选"),
    state: RunState | None = Query(default=None, description="按运行状态筛选"),
    include_subagents: bool = Query(default=False, description="是否包含委派子运行"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunPageOut:
    return await list_user_runs(
        db,
        actor.id,
        session_id=session_id,
        state=state,
        include_subagents=include_subagents,
        page=page,
        page_size=page_size,
    )


@router.get("/{run_id}", response_model=RunDetailOut, summary="查看运行详情与诊断摘要")
async def get_run_route(
    run_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunDetailOut:
    run = await get_authorized_run(db, run_id, actor.id)
    out = await read_run_detail(db, run)
    set_etag(response, out.version)
    return out


@router.get("/{run_id}/snapshot", response_model=RunSnapshotOut, summary="查看运行终态/当前快照")
async def get_run_snapshot_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSnapshotOut:
    run = await get_authorized_run(db, run_id, actor.id)
    return read_run_snapshot(run)


@router.post("/{run_id}/cancel", response_model=RunOut, summary="请求取消运行")
async def cancel_run_route(
    run_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunOut:
    await get_authorized_run(db, run_id, actor.id)
    try:
        run = await request_cancel(db, run_id, actor.id)
        await db.commit()
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    redis_enabled = get_config().REDIS_ENABLED
    event_seq = await get_event_seq(db, run.id)
    await notify_run_event(run.id, event_seq, redis_enabled=redis_enabled)
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    out = RunOut.from_run(run, event_seq=event_seq)
    set_etag(response, out.version)
    return out


@router.post("/{run_id}/steer", response_model=RunSteerOut, summary="向运行中任务追加中途引导消息")
async def steer_run_route(
    run_id: str,
    body: RunSteerIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSteerOut:
    await get_authorized_run(db, run_id, actor.id)
    try:
        run, entry = await enqueue_run_steering(db, run_id, actor.id, body.content)
        await db.commit()
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    redis_enabled = get_config().REDIS_ENABLED
    event_seq = await get_event_seq(db, run.id)
    await notify_run_event(run.id, event_seq, redis_enabled=redis_enabled)
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    return RunSteerOut(
        id=entry["id"],
        run_id=run.id,
        content=entry["content"],
        created_at=entry["created_at"],
        pending_count=len(run.pending_steering_messages or ()),
        state=run.state,
    )


@router.post("/{run_id}/fork", response_model=SessionOut, status_code=201, summary="从指定运行检查点分叉出新会话")
async def fork_run_route(
    run_id: str,
    response: Response,
    idempotency_key: str = Depends(require_idempotency_key),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionOut:
    out, created = await fork_run_to_session(
        db,
        run_id,
        idempotency_key,
        actor.id,
        run_settings=get_config().to_run_runtime_settings(),
    )
    response.status_code = 201 if created else 200
    set_etag(response, out.version)
    return out


@router.get("/{run_id}/children", response_model=list[RunOut], summary="查看委派子运行列表及待处理中断")
async def list_run_children_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[RunOut]:
    run = await get_authorized_run(db, run_id, actor.id)
    return await list_run_children_with_interrupts(db, run, actor.id)


@router.get("/{run_id}/messages", response_model=list[SessionMessageOut], summary="查看单次运行产生的消息列表")
async def list_run_messages_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[SessionMessageOut]:
    run = await get_authorized_run(db, run_id, actor.id)
    return await load_run_messages(db, run, actor.id)


@router.get("/{run_id}/artifacts", response_model=list[ArtifactOut], summary="查看单次运行生成的私有产物列表")
async def list_run_artifacts_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ArtifactOut]:
    items = await list_run_generated_artifacts(db, run_id, actor.id)
    return [ArtifactOut.model_validate(item) for item in items]


@router.get("/{run_id}/spans", response_model=RunSpanPageOut, summary="游标分页查询运行内模型与工具调用跨度")
async def list_run_spans_route(
    run_id: str,
    kind: str | None = Query(default=None, description="按跨度类型筛选（model 或 tool）"),
    cursor: int = Query(default=0, ge=0, description="起始序号游标"),
    limit: int = Query(default=50, ge=1, le=200, description="每页条数"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSpanPageOut:
    run = await get_authorized_run(db, run_id, actor.id)
    return await list_run_spans(db, run, actor.id, kind=kind, cursor=cursor, limit=limit)


@router.get("/{run_id}/events", response_model=RunEventPageOut, summary="游标分页查询持久化运行事件（无 SSE 轮询回退）")
async def list_run_events_route(
    run_id: str,
    cursor: int = Query(default=0, ge=0, description="起始事件序号游标"),
    limit: int = Query(default=200, ge=1, le=500, description="每页事件数"),
    through: int | None = Query(default=None, ge=0, description="可选截断上界序号"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunEventPageOut:
    run = await get_authorized_run(db, run_id, actor.id)
    return await list_run_events_page(db, run, cursor=cursor, limit=limit, through=through)


@router.get(
    "/{run_id}/stream",
    response_class=StreamingResponse,
    summary="通过标准 Bearer 鉴权订阅运行 SSE 实时事件流",
)
async def stream_run_route(
    run_id: str,
    request: Request,
    after: int = Query(default=0, ge=0, description="起始重放序号"),
    include_children: bool = Query(default=False, description="是否同时聚合子运行事件"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> StreamingResponse:
    return await build_run_stream(
        run_id,
        request,
        actor,
        db,
        after=after,
        last_event_id=last_event_id,
        include_children=include_children,
        redis_enabled=get_config().REDIS_ENABLED,
    )


@router.get("/{run_id}/interrupts", response_model=list[InterruptOut], summary="查看运行的人工中断列表")
async def list_run_interrupts_route(
    run_id: str,
    state: str | None = Query(default=None, description="按中断状态筛选（pending/resolved/cancelled）"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[InterruptOut]:
    await get_authorized_run(db, run_id, actor.id)
    rows = await list_run_interrupts(db, run_id, actor.id, state=state)
    run_settings = get_config().to_run_runtime_settings()
    return [InterruptOut.model_validate(await interrupt_output(db, row, actor.id, run_settings=run_settings)) for row in rows]


@router.get("/{run_id}/interrupts/{interrupt_id}", response_model=InterruptOut, summary="查看单个中断详情")
async def get_run_interrupt_route(
    run_id: str,
    interrupt_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> InterruptOut:
    await get_authorized_run(db, run_id, actor.id)
    row = await get_run_interrupt_by_id(db, run_id, interrupt_id, actor.id)
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="中断记录不存在")
    return InterruptOut.model_validate(await interrupt_output(db, row, actor.id, run_settings=get_config().to_run_runtime_settings()))


@router.post("/{run_id}/interrupts/{interrupt_id}/resolve", response_model=InterruptOut, summary="审批或回答人工中断以恢复运行")
async def resolve_run_interrupt_route(
    run_id: str,
    interrupt_id: str,
    body: RunInterruptResolveIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> InterruptOut:
    await get_authorized_run(db, run_id, actor.id)
    cfg = get_config()
    run_settings = cfg.to_run_runtime_settings()
    try:
        if isinstance(body, ToolApprovalResolveIn):
            row = await resolve_interrupt_by_id(
                db,
                run_id=run_id,
                interrupt_id=interrupt_id,
                owner_id=actor.id,
                kind=body.kind,
                decision=body.decision,
                decisions=[item.model_dump(mode="json") for item in body.decisions] if body.decisions is not None else None,
                scope=body.scope,
                run_settings=run_settings,
            )
        else:
            row = await resolve_interrupt_by_id(
                db,
                run_id=run_id,
                interrupt_id=interrupt_id,
                owner_id=actor.id,
                kind=body.kind,
                decision=body.decision,
                answer=body.answer,
                run_settings=run_settings,
            )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=422, custom_code=10006, detail=str(exc)) from None
    event_seq = await get_event_seq(db, run_id)
    await notify_run_event(run_id, event_seq, redis_enabled=cfg.REDIS_ENABLED)
    await drain_run_notifications(db, redis_enabled=cfg.REDIS_ENABLED)
    return InterruptOut.model_validate(await interrupt_output(db, row, actor.id, run_settings=run_settings))
