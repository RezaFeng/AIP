from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.run import InterruptKind, InterruptState, PlatformRunWindow, RunState
from app.core.response import api_response
from app.core.security import (
    STREAM_COOKIE_NAME,
    STREAM_TICKET_SECONDS,
    get_current_admin,
    get_stream_admin,
    make_stream_ticket,
    require_admin,
)
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.run import RunInterrupt
from app.schemas.run import (
    PlatformRunResponse,
    RunDetailResponse,
    RunInterruptResolveIn,
    RunMessageOut,
    RunModelCallResponse,
    RunOut,
    RunSteerIn,
    RunSteerOut,
    WorkerStatusOut,
    WorkerStatusResponse,
)
from app.services.artifacts.message_attachments import load_message_artifacts, load_message_attachments
from app.services.runs.interrupts import interrupt_output, resolve_interrupt
from app.services.runs.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    drain_run_notifications,
    enqueue_run_steering,
    get_event_seq,
    get_event_seqs,
    get_owned_interrupt,
    get_owned_messages,
    list_child_runs,
    request_cancel,
)
from app.services.runs.queries import list_platform_runs, list_run_model_calls, load_run_calls, read_run_diagnostics
from app.services.runs.streaming.ag_ui import load_projection, replay_live_deltas_into_projection
from app.services.runs.streaming.bus import notify_run_event, notify_worker_wakeup
from app.services.runs.streaming.sse import build_run_stream, get_authorized_run
from app.services.worker.monitor import inspect_worker_status

router = APIRouter(prefix="/runs", tags=["runs"])


def _run_data(run, event_seq: int, *, interrupt_kind: InterruptKind | str | None = None) -> dict:
    return RunOut.from_run(run, event_seq, interrupt_kind=interrupt_kind).model_dump(mode="json")


@router.get("/workers/status", summary="查询运行执行器状态", response_model=WorkerStatusResponse)
async def read_worker_status(_: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    status = await inspect_worker_status(db)
    response = api_response(data=WorkerStatusOut.model_validate(status).model_dump(mode="json"), datetime_format=False)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.get("/platform", summary="读取平台执行历史和窗口统计", response_model=PlatformRunResponse)
async def read_platform_runs(
    window: PlatformRunWindow = PlatformRunWindow.DAY,
    state: RunState | None = None,
    page: int = Query(1, ge=1, le=1000000),
    size: int = Query(20, ge=1, le=100),
    through: int | None = Query(None, ge=0, le=253402214400000),
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    data = await list_platform_runs(db, actor.id, window, state, page, size, through)
    response = api_response(data=data.model_dump(mode="json"), datetime_format=False, is_pop=False)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@router.get("/{run_id}", summary="查询文本运行详情与诊断", response_model=RunDetailResponse)
async def read_run(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    run = await get_authorized_run(db, run_id, actor.id)
    event_seq = await get_event_seq(db, run.id)
    interrupt_kind = None
    if run.state == RunState.INTERRUPTED:
        interrupt_kind = await db.scalar(
            select(RunInterrupt.kind)
            .where(RunInterrupt.run_id == run.id, RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.create_time.desc())
            .limit(1)
        )
    data = _run_data(run, event_seq, interrupt_kind=interrupt_kind)
    data["diagnostics"] = (await read_run_diagnostics(db, run, through_sequence=event_seq)).model_dump(mode="json")
    response = api_response(data=data, datetime_format=False)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.get("/{run_id}/children", summary="查询主运行委派的子代理运行列表")
async def read_run_children(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    run = await get_authorized_run(db, run_id, actor.id)
    children = await list_child_runs(db, run.id, actor.id)
    child_ids = [item.id for item in children]
    seqs = await get_event_seqs(db, child_ids)
    pending_kinds: dict[str, str] = {}
    if child_ids:
        rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(child_ids), RunInterrupt.state == InterruptState.PENDING)
            )
        ).all()
        pending_kinds = {row.run_id: row.kind for row in rows}
    data = [_run_data(item, seqs.get(item.id, 0), interrupt_kind=pending_kinds.get(item.id)) for item in children]
    response = api_response(data=data, datetime_format=False, is_pop=False)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.post("/{run_id}/cancel", summary="取消文本运行")
async def cancel_run(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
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
    return api_response(data=_run_data(run, event_seq), datetime_format=False)


@router.post("/{run_id}/steer", summary="向运行中任务追加中途引导消息")
async def steer_run(
    run_id: str,
    body: RunSteerIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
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
    await notify_worker_wakeup(redis_enabled=redis_enabled)
    payload = RunSteerOut(
        id=entry["id"],
        run_id=run.id,
        content=entry["content"],
        created_at=entry["created_at"],
        pending_count=len(run.pending_steering_messages or ()),
        state=run.state,
    ).model_dump(mode="json")
    return api_response(data=payload, datetime_format=False)


@router.get("/{run_id}/messages", summary="查询文本运行消息")
async def read_messages(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await get_authorized_run(db, run_id, actor.id)
    messages = await get_owned_messages(db, run_id, actor.id)
    by_message = await load_message_attachments(db, actor.id, [item.id for item in messages])
    by_artifact = await load_message_artifacts(db, actor.id, messages)
    result = []
    for item in messages:
        data = RunMessageOut.model_validate(item).model_dump(mode="json")
        data["attachments"] = by_message.get(item.id, [])
        data["artifacts"] = by_artifact.get(item.id, [])
        result.append(data)
    return api_response(data=result, is_pop=False)


@router.get("/{run_id}/interrupt", summary="查询运行中断请求")
async def read_interrupt(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await get_authorized_run(db, run_id, actor.id)
    try:
        interrupt = await get_owned_interrupt(db, run_id, actor.id)
    except RunNotFoundError:
        raise CustomException(status_code=404, custom_code=10002, detail="中断请求不存在") from None
    return api_response(data=await interrupt_output(db, interrupt, actor.id, run_settings=get_config().to_run_runtime_settings()), datetime_format=False)


@router.post("/{run_id}/interrupt", summary="处理运行中断请求（工具审批 / 用户提问，支持子代理运行）")
async def submit_interrupt(
    run_id: str,
    body: RunInterruptResolveIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await get_authorized_run(db, run_id, actor.id)
    config = get_config()
    try:
        existing = await get_owned_interrupt(db, run_id, actor.id)
        if existing.kind == InterruptKind.DELEGATION:
            raise CustomException(status_code=409, custom_code=10005, detail="子代理委派中断由系统自动唤醒，不支持手动恢复")
        interrupt = await resolve_interrupt(
            db,
            run_id,
            actor.id,
            body.decision,
            expected_interrupt_id=body.interrupt_id,
            decisions=[item.model_dump(mode="json") for item in body.decisions] if body.decisions is not None else None,
            answer=body.answer,
            scope=body.scope,
            run_settings=config.to_run_runtime_settings(),
        )
        await db.commit()
    except RunNotFoundError:
        await db.rollback()
        raise CustomException(status_code=404, custom_code=10002, detail="中断请求不存在") from None
    except (RunConflictError, ValueError) as exc:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    event_seq = await get_event_seq(db, run_id)
    await notify_run_event(run_id, event_seq, redis_enabled=config.REDIS_ENABLED)
    await drain_run_notifications(db, redis_enabled=config.REDIS_ENABLED)
    await notify_worker_wakeup(redis_enabled=config.REDIS_ENABLED)
    return api_response(
        data=await interrupt_output(db, interrupt, actor.id, run_settings=config.to_run_runtime_settings()),
        datetime_format=False,
    )


@router.get("/{run_id}/calls", summary="读取本轮实际调用名称与执行状态")
async def read_run_calls(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await get_authorized_run(db, run_id, actor.id)
    calls = await load_run_calls(db, actor.id, [run_id])
    response = api_response(data=[call.model_dump(mode="json") for call in calls.get(run_id, [])], is_pop=False)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.get("/{run_id}/model-calls", summary="分页读取本轮模型请求尝试", response_model=RunModelCallResponse)
async def read_run_model_calls(
    run_id: str,
    after: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=100),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    data = await list_run_model_calls(db, run, after, limit)
    response = api_response(data=data.model_dump(mode="json"), datetime_format=False, is_pop=False)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@router.get("/{run_id}/ag-ui/snapshot", summary="读取 AG-UI 1.0 可恢复事件快照")
async def ag_ui_snapshot(
    run_id: str,
    after: int = Query(0, ge=0, description="AG-UI 线事件游标"),
    limit: int = Query(200, ge=1, le=500, description="每页协议事件数量"),
    through: int | None = Query(None, ge=0, description="首个快照返回的固定源事件上界"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    run = await get_authorized_run(db, run_id, actor.id)
    latest_seq = await get_event_seq(db, run.id)
    source_high_water = latest_seq if through is None else through
    if source_high_water > latest_seq:
        raise CustomException(status_code=400, custom_code=10006, detail="快照上界超过最新源事件")
    projection, frames = await load_projection(db, run, through=source_high_water)
    if through is None and run.state == RunState.RUNNING:
        live_frames, _, _ = await replay_live_deltas_into_projection(
            projection,
            run.id,
            redis_enabled=get_config().REDIS_ENABLED,
        )
        frames.extend(live_frames)
    if after > projection.sequence:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过快照事件数")
    selected = frames[after : after + limit]
    next_after = selected[-1]["sequence"] if selected else after
    response = api_response(
        data={
            "run": _run_data(run, latest_seq),
            "resources_complete": True,
            "events": selected,
            "next_after": next_after,
            "latest_sequence": projection.sequence,
            "through": source_high_water,
            "has_more": next_after < projection.sequence,
        },
        datetime_format=False,
    )
    response.headers["Cache-Control"] = "no-store"
    return response


@router.post("/{run_id}/stream-ticket", summary="签发浏览器 SSE 订阅凭证")
async def issue_stream_ticket(run_id: str, request: Request, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await get_authorized_run(db, run_id, actor.id)
    response = api_response(
        data={
            "expires_in": STREAM_TICKET_SECONDS,
        },
    )
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(
        key=STREAM_COOKIE_NAME,
        value=make_stream_ticket(actor, request.state.auth_session_id, run_id),
        max_age=STREAM_TICKET_SECONDS,
        path=f"/api/v1/runs/{run_id}/stream",
        secure=get_config().stream_cookie_secure,
        httponly=True,
        samesite="strict",
    )
    return response


@router.get("/{run_id}/stream", summary="订阅文本运行状态事件")
async def stream_events(
    run_id: str,
    request: Request,
    after: int = Query(default=0, ge=0, description="已收到的最后事件序号"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID", description="上次收到的运行 ID 与事件序号"),
    actor: Admin = Depends(get_stream_admin),
    db: AsyncSession = Depends(get_db_session),
):
    run = await get_authorized_run(db, run_id, actor.id)
    return await build_run_stream(
        run_id,
        request,
        actor,
        db,
        after=after,
        last_event_id=last_event_id,
        include_children=(run.parent_run_id is None),
        redis_enabled=get_config().REDIS_ENABLED,
    )
