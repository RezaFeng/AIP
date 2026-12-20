# -*- coding: utf-8 -*-
"""运行域路由：运行查询、取消、引导、分叉、子代理、产物、Bearer SSE 与中断审批（v2）。"""

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.run import RunState
from app.core.http import parse_if_match, require_idempotency_key, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent_session import SessionOut
from app.schemas.artifact import ArtifactOut
from app.schemas.run import (
    InterruptOut,
    RunEvalSampleOut,
    RunExternalEventIn,
    RunExternalEventOut,
    RunInterruptResolveIn,
    RunOut,
    RunPageOut,
    RunQueuedUpdateIn,
    RunSendNowOut,
    RunSteerIn,
    RunSteerOut,
    RunSteerUpdateIn,
    RunSteerWithdrawOut,
    RunStepListOut,
    ToolApprovalResolveIn,
    ToolReconciliationResolveIn,
)
from app.services.artifacts.store import list_run_generated_artifacts
from app.services.runtime.interrupts import (
    get_visible_run_interrupt_output,
    interrupt_output,
    list_visible_run_interrupts_output,
    resolve_external_event_interrupt,
    resolve_interrupt_by_id,
)
from app.services.runtime.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    TERMINAL_STATES,
    drain_run_notifications,
    enqueue_run_steering,
    promote_queued_run_to_steering,
    promote_run_steering,
    queue_run_notification,
    request_cancel,
    update_or_withdraw_run_steering,
    update_queued_run_by_actor,
)
from app.services.runtime.queries import (
    extract_evaluation_sample,
    list_run_children_with_interrupts,
    list_run_steps,
    list_user_runs,
    read_run_detail,
)
from app.services.runtime.streaming.sse import (
    build_run_stream,
    bump_blackboard_revision,
    get_authorized_run,
)
from app.services.sessions.service import fork_run_step_from_snapshot

router = APIRouter(prefix="/runs", tags=["runs"])


def _optional_run_if_match(if_match: str | None = Header(default=None, alias="If-Match")) -> int | None:
    """运行排队改单可选 If-Match 头解析（允许初始版本 0）。"""
    return parse_if_match(if_match, required=False, allow_zero=True)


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


@router.post("/events/{correlation_key}", response_model=RunExternalEventOut, summary="投递外部回调事件唤醒等待中的休眠运行")
async def trigger_external_event_route(
    correlation_key: str,
    body: RunExternalEventIn,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunExternalEventOut:
    effective_idem = body.idempotency_key or (idempotency_key.strip() if isinstance(idempotency_key, str) and idempotency_key.strip() else None)
    try:
        resolved = await resolve_external_event_interrupt(
            db,
            correlation_key,
            actor_id=actor.id,
            event_payload=body.payload,
            idempotency_key=effective_idem,
        )
        await db.commit()
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=422, detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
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
    try:
        run = await request_cancel(db, run_id, actor.id)
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    redis_enabled = get_config().REDIS_ENABLED
    if run.session_id is not None or run.project_id is not None:
        await bump_blackboard_revision(
            session_id=run.session_id,
            project_id=run.project_id,
            redis_enabled=redis_enabled,
        )
    queue_run_notification(db, run.id, terminal=(run.state in TERMINAL_STATES))
    await drain_run_notifications(db, redis_enabled=redis_enabled)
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
    try:
        run = await update_queued_run_by_actor(
            db,
            run_id,
            actor.id,
            input_text=body.input_text,
            expected_version=expected_version,
        )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=400, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, error_code="RUN_NOT_QUEUED", detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    out = await read_run_detail(db, run)
    set_etag(response, out.version)
    return out


def _build_steer_out(run: object, entry: dict[str, object]) -> RunSteerOut:
    raw_priority = entry.get("priority")
    priority = "when_idle" if raw_priority == "when_idle" else "asap"
    return RunSteerOut(
        id=str(entry["id"]),
        run_id=str(getattr(run, "id")),
        content=str(entry["content"]),
        priority=priority,
        sender_user_id=int(raw_uid) if isinstance((raw_uid := entry.get("sender_user_id")), int) else None,
        sender_name=str(raw_name) if (raw_name := entry.get("sender_name")) is not None else None,
        created_at=str(entry["created_at"]),
        pending_count=len(getattr(run, "pending_steering_messages", None) or ()),
        state=getattr(run, "state"),
    )


@router.post("/{run_id}/steer", response_model=RunSteerOut, summary="向运行中任务追加中途引导消息")
async def steer_run_route(
    run_id: str,
    body: RunSteerIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSteerOut:
    try:
        run, entry = await enqueue_run_steering(
            db,
            run_id,
            actor.id,
            body.content,
            sender_name=(actor.nickname or actor.username),
            priority=body.priority,
        )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=400, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return _build_steer_out(run, entry)


@router.post("/{run_id}/steer/{steering_id}/send-now", response_model=RunSteerOut, summary="将待注入引导消息提升为 asap 尽早投递")
async def promote_steer_route(
    run_id: str,
    steering_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSteerOut:
    try:
        run, entry = await promote_run_steering(
            db,
            run_id,
            actor.id,
            steering_id,
            sender_name=(actor.nickname or actor.username),
        )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=400, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return _build_steer_out(run, entry)


@router.post("/{run_id}/steer/{steering_id}/update", response_model=RunSteerOut, summary="修改尚未消费的待注入引导消息正文或优先级")
async def update_steer_route(
    run_id: str,
    steering_id: str,
    body: RunSteerUpdateIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSteerOut:
    try:
        run, entry = await update_or_withdraw_run_steering(
            db,
            run_id,
            actor.id,
            steering_id,
            content=body.content,
            priority=body.priority,
            sender_name=(actor.nickname or actor.username),
        )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=400, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return _build_steer_out(run, entry)


@router.post("/{run_id}/steer/{steering_id}/withdraw", response_model=RunSteerWithdrawOut, summary="撤回尚未消费的待注入引导消息")
async def withdraw_steer_route(
    run_id: str,
    steering_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSteerWithdrawOut:
    try:
        run, entry = await update_or_withdraw_run_steering(
            db,
            run_id,
            actor.id,
            steering_id,
            withdraw=True,
            sender_name=(actor.nickname or actor.username),
        )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return RunSteerWithdrawOut(
        id=str(entry["id"]),
        run_id=run.id,
        withdrawn=True,
        pending_count=len(run.pending_steering_messages or ()),
        state=run.state,
    )


@router.post("/{run_id}/send-now", response_model=RunSendNowOut, summary="撤回未开始的排队主运行并转为当前活跃主运行的 asap 引导")
async def send_now_queued_run_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunSendNowOut:
    try:
        cancelled_run, target_run, entry = await promote_queued_run_to_steering(
            db,
            run_id,
            actor.id,
            sender_name=(actor.nickname or actor.username),
        )
        await db.commit()
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=400, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return RunSendNowOut(
        queued_run_id=cancelled_run.id,
        target_run_id=target_run.id,
        cancelled_queued_run=True,
        steering=_build_steer_out(target_run, entry),
    )


@router.get("/{run_id}/steps", response_model=RunStepListOut, summary="查看单次运行的步骤快照列表")
async def list_run_steps_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunStepListOut:
    return await list_run_steps(db, run_id, actor.id)


@router.post("/{run_id}/steps/{step_id}/fork", response_model=SessionOut, status_code=201, summary="从指定步骤快照检查点分叉出独立新会话")
async def fork_run_step_route(
    run_id: str,
    step_id: str,
    response: Response,
    idempotency_key: str = Depends(require_idempotency_key),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionOut:
    out, created = await fork_run_step_from_snapshot(
        db,
        run_id,
        step_id,
        idempotency_key,
        actor.id,
        run_settings=get_config().to_run_runtime_settings(),
    )
    response.status_code = 201 if created else 200
    set_etag(response, out.version)
    return out


@router.post("/{run_id}/to-evaluation-sample", response_model=RunEvalSampleOut, summary="从单次运行提取提示词评测样本")
async def extract_evaluation_sample_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunEvalSampleOut:
    return await extract_evaluation_sample(db, run_id, actor.id)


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
    run_settings = get_config().to_run_runtime_settings()
    try:
        items = await list_visible_run_interrupts_output(db, run_id, actor.id, state=state, run_settings=run_settings)
    except RunNotFoundError as exc:
        raise CustomException(status_code=404, detail=str(exc)) from None
    return [InterruptOut.model_validate(item) for item in items]


@router.get("/{run_id}/interrupts/{interrupt_id}", response_model=InterruptOut, summary="查看单个中断详情")
async def get_run_interrupt_route(
    run_id: str,
    interrupt_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> InterruptOut:
    try:
        item = await get_visible_run_interrupt_output(
            db,
            run_id,
            interrupt_id,
            actor.id,
            run_settings=get_config().to_run_runtime_settings(),
        )
    except PermissionError as exc:
        raise CustomException(status_code=403, detail=str(exc)) from None
    except RunNotFoundError as exc:
        raise CustomException(status_code=404, detail=str(exc)) from None
    if item is None:
        raise CustomException(status_code=404, detail="中断记录不存在")
    return InterruptOut.model_validate(item)


@router.post("/{run_id}/interrupts/{interrupt_id}/resolve", response_model=InterruptOut, summary="审批或回答人工中断以恢复运行")
async def resolve_run_interrupt_route(
    run_id: str,
    interrupt_id: str,
    body: RunInterruptResolveIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> InterruptOut:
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
        elif isinstance(body, ToolReconciliationResolveIn):
            reconcile_answer = (
                {"reconciliations": [item.model_dump(mode="json") for item in body.reconciliations]}
                if body.reconciliations is not None
                else body.answer
            )
            row = await resolve_interrupt_by_id(
                db,
                run_id=run_id,
                interrupt_id=interrupt_id,
                owner_id=actor.id,
                kind=body.kind,
                decision=body.decision,
                answer=reconcile_answer,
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
    except PermissionError as exc:
        await db.rollback()
        raise CustomException(status_code=403, detail=str(exc)) from None
    except RunNotFoundError as exc:
        await db.rollback()
        raise CustomException(status_code=404, detail=str(exc)) from None
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=str(exc)) from None
    except ValueError as exc:
        await db.rollback()
        raise CustomException(status_code=422, detail=str(exc)) from None
    queue_run_notification(db, run_id)
    await drain_run_notifications(db, redis_enabled=cfg.REDIS_ENABLED)
    return InterruptOut.model_validate(await interrupt_output(db, row, actor.id, run_settings=run_settings))
