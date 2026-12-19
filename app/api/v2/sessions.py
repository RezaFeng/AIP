# -*- coding: utf-8 -*-
"""会话域路由：会话生命周期、游标分页消息、原生运行提交、附件校验与会话授权（v2）。"""

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.http import optional_if_match, require_idempotency_key, require_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent_session import (
    SessionApprovalPolicyOut,
    SessionCancelOut,
    SessionCreateIn,
    SessionFileOut,
    SessionMessagesPageOut,
    SessionOut,
    SessionPageOut,
    SessionRewindIn,
    SessionRewindOut,
    SessionRunSubmitIn,
    SessionUpdateIn,
    SubagentRunSubmitIn,
    SubagentThreadDetailOut,
    SubagentThreadSummaryOut,
)
from app.schemas.blackboard import BlackboardSnapshotOut
from app.schemas.run import RunOut
from app.services.sessions.protocol import (
    build_session_blackboard_out,
    list_session_files,
    list_session_subagent_threads,
    load_session_messages_page,
    load_subagent_thread_detail,
    submit_session_run,
    submit_subagent_run,
)
from app.services.sessions.service import (
    cancel_agent_session_runs,
    create_agent_session,
    delete_agent_session,
    get_visible_session,
    list_agent_sessions,
    revoke_agent_session_grants,
    rewind_agent_session,
    serialize_session_out,
    update_agent_session,
)
from app.services.auth.approvals import session_policy_output

router = APIRouter(prefix="/sessions", tags=["sessions"])


@router.post("", response_model=SessionOut, status_code=201, summary="创建对话会话")
async def create_session_route(
    body: SessionCreateIn,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionOut:
    out = await create_agent_session(db, body, actor.id, run_settings=get_config().to_run_runtime_settings())
    set_etag(response, out.version)
    return out


@router.get("", response_model=SessionPageOut, summary="分页查询当前用户的对话会话")
async def list_sessions_route(
    archived: bool | None = Query(default=None, description="按归档状态筛选"),
    q: str | None = Query(default=None, max_length=128, description="按会话标题检索"),
    include_automated: bool = Query(default=False, description="是否包含自动化创建的隐藏会话"),
    project_id: str | None = Query(default=None, max_length=36, description="按所属项目工作区 ID 筛选"),
    unassigned: bool = Query(default=False, description="仅筛选未归属任何项目工作区的默认工作区会话"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionPageOut:
    return await list_agent_sessions(
        db,
        actor.id,
        page=page,
        page_size=page_size,
        archived=archived,
        search=q,
        include_automated=include_automated,
        project_id=project_id,
        unassigned=unassigned,
        run_settings=get_config().to_run_runtime_settings(),
    )


@router.get("/{session_id}", response_model=SessionOut, summary="查看对话会话详情")
async def get_session_route(
    session_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionOut:
    session = await get_visible_session(db, session_id, actor.id)
    out = await serialize_session_out(db, session, run_settings=get_config().to_run_runtime_settings())
    set_etag(response, out.version)
    return out


@router.post("/{session_id}/update", response_model=SessionOut, summary="局部更新对话会话（标题/归档/模型/归属项目）")
async def update_session_route(
    session_id: str,
    body: SessionUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionOut:
    out = await update_agent_session(
        db,
        session_id,
        body,
        actor.id,
        expected_version=expected_version,
        run_settings=get_config().to_run_runtime_settings(),
    )
    set_etag(response, out.version)
    return out


@router.post("/{session_id}/cancel", response_model=SessionCancelOut, summary="一键取消会话主运行、全部在途/排队子代理并清空待唤醒收件箱")
async def cancel_session_route(
    session_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionCancelOut:
    cfg = get_config()
    return await cancel_agent_session_runs(
        db,
        session_id,
        actor.id,
        worker_settings=cfg.to_worker_settings(),
        redis_enabled=cfg.REDIS_ENABLED,
    )


@router.post("/{session_id}/delete", status_code=204, response_class=Response, summary="软删除对话会话并清理沙箱")
async def delete_session_route(
    session_id: str,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    sandbox_sessions = async_sessionmaker(db.bind, expire_on_commit=False)
    await delete_agent_session(
        db,
        session_id,
        actor.id,
        expected_version=expected_version,
        sandbox_sessions=sandbox_sessions,
        app_settings=get_config().to_app_settings(),
    )
    return Response(status_code=204)


@router.post("/{session_id}/rewind", response_model=SessionRewindOut, summary="将个人会话原地回退至指定轮次之前")
async def rewind_session_route(
    session_id: str,
    body: SessionRewindIn,
    response: Response,
    expected_version: int | None = Depends(optional_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionRewindOut:
    out = await rewind_agent_session(
        db,
        session_id,
        body.before_run_id,
        actor.id,
        expected_version=expected_version,
        run_settings=get_config().to_run_runtime_settings(),
    )
    set_etag(response, out.session.version)
    return out


@router.get("/{session_id}/messages", response_model=SessionMessagesPageOut, summary="游标分页读取会话消息历史")
async def list_session_messages_route(
    session_id: str,
    before: str | None = Query(default=None, max_length=64, description="向前翻页游标（消息 ID）"),
    limit: int = Query(default=50, ge=1, le=200, description="每页消息条数"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionMessagesPageOut:
    session = await get_visible_session(db, session_id, actor.id)
    return await load_session_messages_page(
        db,
        session,
        actor.id,
        before=before,
        limit=limit,
        run_settings=get_config().to_run_runtime_settings(),
    )


@router.post(
    "/{session_id}/runs",
    response_model=RunOut,
    status_code=201,
    responses={200: {"description": "当请求头 Accept 包含 text/event-stream 时直接返回 SSE 事件流", "content": {"text/event-stream": {}}}},
    summary="在会话中提交新一轮对话运行（支持 JSON 201 或 SSE 流式返回）",
)
async def submit_session_run_route(
    session_id: str,
    body: SessionRunSubmitIn,
    request: Request,
    response: Response,
    idempotency_key: str = Depends(require_idempotency_key),
    expected_session_version: int | None = Depends(optional_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    cfg = get_config()
    result = await submit_session_run(
        session_id,
        body,
        request,
        actor,
        db,
        idempotency_key=idempotency_key,
        expected_session_version=expected_session_version,
        artifact_settings=cfg.to_artifact_settings(),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
        redis_enabled=cfg.REDIS_ENABLED,
    )
    if isinstance(result, StreamingResponse):
        return result
    set_etag(response, result.version)
    return result


@router.get("/{session_id}/files", response_model=list[SessionFileOut], summary="查看会话全部上传附件与各轮最新正式交付物")
async def list_session_files_route(
    session_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[SessionFileOut]:
    session = await get_visible_session(db, session_id, actor.id)
    return await list_session_files(db, session, actor.id)


@router.get("/{session_id}/blackboard", response_model=BlackboardSnapshotOut, summary="查看会话或所属项目工作区的结构化协作黑板快照")
async def get_session_blackboard_route(
    session_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> BlackboardSnapshotOut:
    session = await get_visible_session(db, session_id, actor.id)
    return await build_session_blackboard_out(db, session, actor.id)


@router.get("/{session_id}/subagents", response_model=list[SubagentThreadSummaryOut], summary="查看会话内按线程聚合的子代理列表")
async def list_session_subagents_route(
    session_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[SubagentThreadSummaryOut]:
    session = await get_visible_session(db, session_id, actor.id)
    return await list_session_subagent_threads(db, session, actor.id)


@router.get("/{session_id}/subagents/{thread_id}", response_model=SubagentThreadDetailOut, summary="查看单个子代理线程的完整多轮执行过程")
async def get_session_subagent_detail_route(
    session_id: str,
    thread_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SubagentThreadDetailOut:
    session = await get_visible_session(db, session_id, actor.id)
    return await load_subagent_thread_detail(db, session, thread_id, actor.id)


@router.post(
    "/{session_id}/subagents/{thread_id}/runs",
    response_model=RunOut,
    status_code=201,
    responses={200: {"description": "当请求头 Accept 包含 text/event-stream 时直接返回子代理 SSE 事件流", "content": {"text/event-stream": {}}}},
    summary="在既有子代理线程中由用户直接发起新一轮对话（支持 JSON 201 或 SSE 流式返回）",
)
async def submit_session_subagent_run_route(
    session_id: str,
    thread_id: str,
    body: SubagentRunSubmitIn,
    request: Request,
    response: Response,
    idempotency_key: str = Depends(require_idempotency_key),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    cfg = get_config()
    session = await get_visible_session(db, session_id, actor.id)
    result = await submit_subagent_run(
        session,
        thread_id,
        body,
        request,
        actor,
        db,
        idempotency_key=idempotency_key,
        artifact_settings=cfg.to_artifact_settings(),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
        redis_enabled=cfg.REDIS_ENABLED,
    )
    if isinstance(result, StreamingResponse):
        return result
    set_etag(response, result.version)
    return result


@router.get("/{session_id}/approval-grants", response_model=SessionApprovalPolicyOut, summary="查看会话级免审批工具授权策略")
async def get_session_approval_grants_route(
    session_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionApprovalPolicyOut:
    session = await get_visible_session(db, session_id, actor.id)
    return SessionApprovalPolicyOut.model_validate(
        session_policy_output(session, run_settings=get_config().to_run_runtime_settings())
    )


@router.post("/{session_id}/approval-grants/revoke", status_code=204, response_class=Response, summary="撤销会话全部免审批工具授权")
async def revoke_all_session_grants_route(
    session_id: str,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    session = await get_visible_session(db, session_id, actor.id)
    await revoke_agent_session_grants(db, session, expected_version)
    return Response(status_code=204)


@router.post("/{session_id}/approval-grants/{tool_id}/revoke", status_code=204, response_class=Response, summary="撤销会话内单个工具的免审批授权")
async def revoke_single_session_grant_route(
    session_id: str,
    tool_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    session = await get_visible_session(db, session_id, actor.id)
    await revoke_agent_session_grants(db, session, expected_version, tool_id=tool_id)
    return Response(status_code=204)
