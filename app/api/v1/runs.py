# -*- coding: utf-8 -*-
# @Time    : 2026-10-22 22:21:38
# @Author  : yangyuexiong
# @File    : runs.py

"""运行资源、取消与 AG-UI 持久化观察；对话统一通过 AG-UI 提交。"""

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import PlatformRunWindow, RunState
from app.core.enums.mcp import SessionApprovalScope
from app.core.enums.artifact import ArtifactState
from app.core.custom_exception import CustomException
from app.core.response import api_response
from app.core.config import get_config
from app.core.security import (
    STREAM_COOKIE_NAME,
    STREAM_TICKET_SECONDS,
    get_current_admin,
    get_stream_admin,
    make_stream_ticket,
    require_admin,
)
from app.db.session import get_db_session
from app.models.admin import Admin
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.schemas.run import (
    ApprovalOut,
    PlatformRunResponse,
    RunDetailResponse,
    RunMessageOut,
    RunModelCallResponse,
    RunOut,
    WorkerStatusOut,
    WorkerStatusResponse,
)
from app.schemas.personal_memory import MemoryRetrievalResponse
from app.services.ag_ui_projection import load_projection
from app.services.memory_retrieval import list_memory_retrievals
from app.services.message_attachments import load_message_artifacts, load_message_attachments
from app.services.run_event_stream import notify_run_event
from app.services.run_manager import (
    RunConflictError,
    RunNotFoundError,
    get_event_seq,
    get_owned_approval,
    get_owned_messages,
    get_owned_run,
    request_cancel,
)
from app.services.session_approval import prepare_session_grant
from app.services.session_runs import build_run_stream, get_authorized_run
from app.services.worker_monitor import inspect_worker_status
from app.services.run_calls import load_run_calls
from app.services.run_model_calls import list_run_model_calls
from app.services.platform_runs import list_platform_runs
from app.services.run_diagnostics import read_run_diagnostics

router = APIRouter(prefix="/runs", tags=["runs"])


def _run_data(run, event_seq: int) -> dict:
    """将运行转换为不含租约和内部检查点的公开结构。"""
    return RunOut.from_run(run, event_seq).model_dump(mode="json")


async def _approval_data(db: AsyncSession, approval: object, owner_id: int) -> dict:
    """仅为当前所有者补充仍可访问的审批目标文件名。"""
    data = ApprovalOut.model_validate(approval).model_dump(mode="json")
    run = await get_owned_run(db, approval.run_id, owner_id)
    mcp_settings = get_config().to_mcp_settings()
    for scope in (SessionApprovalScope.TOOL, SessionApprovalScope.ALL):
        try:
            await prepare_session_grant(db, run, approval, scope, settings=mcp_settings)
        except ValueError:
            continue
        data["allowed_scopes"].append(scope)
    for action in data["actions"]:
        resource_id = action.get("resource_id")
        if resource_id is None:
            continue
        artifact = await db.get(Artifact, resource_id)
        if (
            artifact is not None
            and artifact.owner_id == owner_id
            and artifact.state == ArtifactState.READY
            and artifact.status == 1
            and artifact.is_deleted == 0
            and (artifact.expires_at is None or artifact.expires_at > shanghai_now(naive=True))
        ):
            action["resource_name"] = artifact.filename
    return data


@router.get("/workers/status", summary="查询运行执行器状态", response_model=WorkerStatusResponse)
async def read_worker_status(_: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    """向管理员展示新鲜心跳、排队等待和过期运行数量。"""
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
    """向管理员返回固定时间窗口内的平台执行记录与聚合指标。"""
    data = await list_platform_runs(db, actor.id, window, state, page, size, through)
    response = api_response(data=data.model_dump(mode="json"), datetime_format=False, is_pop=False)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@router.get("/{run_id}", summary="查询文本运行详情与诊断", response_model=RunDetailResponse)
async def read_run(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """返回当前用户有权查看的运行状态和可确认的执行阶段。"""
    run = await get_authorized_run(db, run_id, actor.id)
    event_seq = await get_event_seq(db, run.id)
    data = _run_data(run, event_seq)
    data["diagnostics"] = (await read_run_diagnostics(db, run, through_sequence=event_seq)).model_dump(mode="json")
    response = api_response(data=data, datetime_format=False)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.post("/{run_id}/cancel", summary="取消文本运行")
async def cancel_run(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """请求取消运行；运行中由执行器停止后确认。"""
    await get_authorized_run(db, run_id, actor.id)
    try:
        run = await request_cancel(db, run_id, actor.id)
        await db.commit()
    except RunConflictError as exc:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    event_seq = await get_event_seq(db, run.id)
    await notify_run_event(run.id, event_seq, redis_enabled=get_config().REDIS_ENABLED)
    return api_response(data=_run_data(run, event_seq), datetime_format=False)


@router.get("/{run_id}/memory-retrievals", summary="查询本轮个人记忆检索记录", response_model=MemoryRetrievalResponse)
async def read_memory_retrievals(
    run_id: str,
    after: int = Query(0, ge=0, description="上一页的最后记录序号", examples=[0]),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """仅向仍有权访问 Run 的所有者返回当前有效的记忆引用。"""
    run = await get_authorized_run(db, run_id, actor.id)
    rows = await list_memory_retrievals(db, run, after)
    response = api_response(data=[row.model_dump(mode="json") for row in rows], datetime_format=False, is_pop=False)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@router.get("/{run_id}/messages", summary="查询文本运行消息")
async def read_messages(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """返回用户输入及已落库的最终可见回答。"""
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


@router.get("/{run_id}/approval", summary="查询运行审批请求")
async def read_approval(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """仅向运行所有者展示待审核工具和参数摘要。"""
    await get_authorized_run(db, run_id, actor.id)
    try:
        approval = await get_owned_approval(db, run_id, actor.id)
    except RunNotFoundError:
        raise CustomException(status_code=404, custom_code=10002, detail="审批请求不存在") from None
    return api_response(data=await _approval_data(db, approval, actor.id), datetime_format=False)


@router.get("/{run_id}/calls", summary="读取本轮实际调用名称与执行状态")
async def read_run_calls(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """复核运行和 Agent 当前权限，仅公开调用类型、名称和事件确认的状态。"""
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
    """仅向仍有权访问 Run 的所有者返回逐次模型调用元数据。"""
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
    """按固定源事件上界回放，页间新增事件由后续实时订阅补齐。"""
    run = await get_authorized_run(db, run_id, actor.id)
    latest_seq = await get_event_seq(db, run.id)
    source_high_water = latest_seq if through is None else through
    if source_high_water > latest_seq:
        raise CustomException(status_code=400, custom_code=10006, detail="快照上界超过最新源事件")
    # 不修改 ORM 实例，只把冻结的事件上界传递给投影器。
    projection, frames = await load_projection(db, run, through=source_high_water)
    if after > projection.sequence:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过快照事件数")
    selected = frames[after : after + limit]
    next_after = selected[-1]["sequence"] if selected else after
    resources_complete = not run.publish_answer_artifact or bool(
        await db.scalar(select(Artifact.id).where(Artifact.run_id == run_id, Artifact.publication_key == "final-answer-v1").limit(1)),
    )
    response = api_response(
        data={
            "run": _run_data(run, latest_seq),
            "resources_complete": resources_complete,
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
    """用 Bearer 换取仅限当前 Run 的短期 HttpOnly Cookie。"""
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
    """从持久化游标补发标准事件；订阅断开不取消 Worker。"""
    return await build_run_stream(run_id, request, actor, db, after=after, last_event_id=last_event_id, redis_enabled=get_config().REDIS_ENABLED)
