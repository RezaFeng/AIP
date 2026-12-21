# -*- coding: utf-8 -*-
"""运行域路由：运行查询、取消、排队改单、引导、子代理、产物、Bearer SSE 与中断审批（v2）。"""

from collections.abc import Awaitable
from typing import TypeVar

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.http import parse_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.artifact import ArtifactOut
from app.schemas.run import (
    InterruptOut,
    RunExternalEventIn,
    RunExternalEventOut,
    RunInterruptResolveIn,
    RunOut,
    RunQueuedUpdateIn,
    RunSteerIn,
    RunSteerOut,
    ToolApprovalResolveIn,
)
from app.services.artifacts.store import list_run_generated_artifacts
from app.services.runtime.interrupts import (
    interrupt_output,
    list_visible_run_interrupts_output,
    resolve_external_event_interrupt,
    resolve_interrupt_by_id,
)
from app.services.runtime.lifecycle import (
    RunConflictError,
    TERMINAL_STATES,
    drain_run_notifications,
    enqueue_run_steering,
    queue_run_notification,
    request_cancel,
    update_queued_run_by_actor,
)
from app.services.runtime.queries import list_run_children_with_interrupts, read_run_detail
from app.services.runtime.streaming.sse import (
    build_run_stream,
    bump_blackboard_revision,
    get_authorized_run,
)

router = APIRouter(prefix="/runs", tags=["runs"])
_T = TypeVar("_T")


def _optional_run_if_match(if_match: str | None = Header(default=None, alias="If-Match")) -> int | None:
    """运行排队改单可选 If-Match 头解析（允许初始版本 0）。"""
    return parse_if_match(if_match, required=False, allow_zero=True)


async def _commit_or_rollback(
    db: AsyncSession,
    op: Awaitable[_T],
    *,
    value_error_status: int = 400,
    conflict_error_code: str | None = None,
) -> _T:
    """统一提交并在异常时回滚；领域异常交由全局 exception_handlers 映射。"""
    try:
        result = await op
        await db.commit()
        if hasattr(result, "__table__"):
            await db.refresh(result)
        elif isinstance(result, tuple) and result and hasattr(result[0], "__table__"):
            await db.refresh(result[0])
        return result
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=value_error_status, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        if conflict_error_code is not None:
            raise CustomException(status_code=409, error_code=conflict_error_code, detail=str(exc)) from None
        raise
    except Exception:
        await db.rollback()
        raise


def _build_steer_out(run: object, entry: dict[str, object]) -> RunSteerOut:
    raw_priority = entry.get("priority")
    priority = "when_idle" if raw_priority == "when_idle" else "asap"
    raw_uid = entry.get("sender_user_id")
    raw_name = entry.get("sender_name")
    return RunSteerOut(
        id=str(entry["id"]),
        run_id=str(getattr(run, "id")),
        content=str(entry["content"]),
        priority=priority,
        sender_user_id=int(raw_uid) if isinstance(raw_uid, int) else None,
        sender_name=str(raw_name) if raw_name is not None else None,
        created_at=str(entry["created_at"]),
        pending_count=len(getattr(run, "pending_steering_messages", None) or ()),
        state=getattr(run, "state"),
    )


@router.post("/events/{correlation_key}", response_model=RunExternalEventOut, summary="投递外部回调事件唤醒等待中的休眠运行")
async def trigger_external_event_route(
    correlation_key: str,
    body: RunExternalEventIn,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunExternalEventOut:
    effective_idem = body.idempotency_key or (idempotency_key.strip() if isinstance(idempotency_key, str) and idempotency_key.strip() else None)
    resolved = await _commit_or_rollback(
        db,
        resolve_external_event_interrupt(
            db,
            correlation_key,
            actor_id=actor.id,
            event_payload=body.payload,
            idempotency_key=effective_idem,
        ),
        value_error_status=422,
    )
    await drain_run_notifications(db)
    return RunExternalEventOut(
        correlation_key=correlation_key.strip(),
        resolved_count=len(resolved),
        run_ids=[item.run_id for item in resolved],
        interrupt_ids=[item.id for item in resolved],
    )


@router.get("/{run_id}", response_model=RunOut, summary="查看运行详情")
async def get_run_route(
    run_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunOut:
    run = await get_authorized_run(db, run_id, actor.id)
    out = await read_run_detail(db, run)
    set_etag(response, out.version)
    return out


@router.post("/{run_id}/cancel", response_model=RunOut, summary="请求取消运行")
async def cancel_run_route(
    run_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunOut:
    run = await _commit_or_rollback(db, request_cancel(db, run_id, actor.id))
    if run.session_id is not None or run.project_id is not None:
        await bump_blackboard_revision(session_id=run.session_id, project_id=run.project_id)
    queue_run_notification(db, run.id, terminal=(run.state in TERMINAL_STATES))
    await drain_run_notifications(db)
    out = await read_run_detail(db, run)
    set_etag(response, out.version)
    return out


@router.post("/{run_id}/update-queued", response_model=RunOut, summary="修改排队中运行的用户输入正文")
async def update_queued_run_route(
    run_id: str,
    body: RunQueuedUpdateIn,
    response: Response,
    expected_version: int | None = Depends(_optional_run_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunOut:
    run = await _commit_or_rollback(
        db,
        update_queued_run_by_actor(db, run_id, actor.id, input_text=body.input_text, expected_version=expected_version),
        conflict_error_code="RUN_NOT_QUEUED",
    )
    await drain_run_notifications(db)
    out = await read_run_detail(db, run)
    set_etag(response, out.version)
    return out


@router.post("/{run_id}/steer", response_model=RunSteerOut, summary="向运行中任务追加中途引导消息")
async def steer_run_route(
    run_id: str,
    body: RunSteerIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSteerOut:
    run, entry = await _commit_or_rollback(
        db,
        enqueue_run_steering(db, run_id, actor.id, body.content, sender_name=(actor.nickname or actor.username), priority=body.priority),
    )
    await drain_run_notifications(db)
    return _build_steer_out(run, entry)


@router.get("/{run_id}/children", response_model=list[RunOut], summary="查看委派子运行列表及待处理中断")
async def list_run_children_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[RunOut]:
    run = await get_authorized_run(db, run_id, actor.id)
    return await list_run_children_with_interrupts(db, run, actor.id)


@router.get("/{run_id}/artifacts", response_model=list[ArtifactOut], summary="查看单次运行生成的私有产物列表")
async def list_run_artifacts_route(
    run_id: str,
    include_children: bool = Query(default=False, description="是否同时聚合本轮子代理发布的正式交付物"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ArtifactOut]:
    items = await list_run_generated_artifacts(db, run_id, actor.id, include_children=include_children)
    return [ArtifactOut.model_validate(item) for item in items]


@router.get("/{run_id}/stream", response_class=StreamingResponse, summary="通过标准 Bearer 鉴权订阅运行 SSE 实时事件流")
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
        run_id, request, actor, db, after=after, last_event_id=last_event_id, include_children=include_children,
    )


@router.get("/{run_id}/interrupts", response_model=list[InterruptOut], summary="查看运行的人工中断列表")
async def list_run_interrupts_route(
    run_id: str,
    state: str | None = Query(default=None, description="按中断状态筛选（pending/resolved/cancelled）"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[InterruptOut]:
    items = await list_visible_run_interrupts_output(
        db, run_id, actor.id, state=state, run_settings=get_config().to_run_runtime_settings(),
    )
    return [InterruptOut.model_validate(item) for item in items]


@router.post("/{run_id}/interrupts/{interrupt_id}/resolve", response_model=InterruptOut, summary="审批或回答人工中断以恢复运行")
async def resolve_run_interrupt_route(
    run_id: str,
    interrupt_id: str,
    body: RunInterruptResolveIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> InterruptOut:
    run_settings = get_config().to_run_runtime_settings()
    if isinstance(body, ToolApprovalResolveIn):
        coro = resolve_interrupt_by_id(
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
        coro = resolve_interrupt_by_id(
            db,
            run_id=run_id,
            interrupt_id=interrupt_id,
            owner_id=actor.id,
            kind=body.kind,
            decision=body.decision,
            answer=body.answer,
            run_settings=run_settings,
        )
    row = await _commit_or_rollback(db, coro, value_error_status=422)
    queue_run_notification(db, run_id)
    await drain_run_notifications(db)
    return InterruptOut.model_validate(await interrupt_output(db, row, actor.id, run_settings=run_settings))
