# -*- coding: utf-8 -*-
"""会话域路由：会话生命周期、游标分页消息、原生运行提交、黑板与授权（v2）。"""

from typing import Annotated, Any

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
from app.services.auth.approvals import session_policy_output
import app.services.sessions.protocol as sp
import app.services.sessions.service as ss

router = APIRouter(prefix="/sessions", tags=["sessions"])
_Actor = Annotated[Admin, Depends(get_current_user)]
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_Ver = Annotated[int, Depends(require_if_match)]
_OptVer = Annotated[int | None, Depends(optional_if_match)]
_Key = Annotated[str, Depends(require_idempotency_key)]
_SSE_200: dict[int | str, dict[str, Any]] = {200: {"description": "Accept 包含 text/event-stream 时直接返回 SSE 事件流", "content": {"text/event-stream": {}}}}


def _run_or_stream(result: StreamingResponse | RunOut, response: Response) -> StreamingResponse | RunOut:
    if not isinstance(result, StreamingResponse):
        set_etag(response, result.version)
    return result


@router.post("", response_model=SessionOut, status_code=201, summary="创建对话会话")
async def create_session_route(body: SessionCreateIn, response: Response, actor: _Actor, db: _Db) -> SessionOut:
    out = await ss.create_agent_session(db, body, actor.id, run_settings=get_config().to_run_runtime_settings())
    set_etag(response, out.version)
    return out


@router.get("", response_model=SessionPageOut, summary="分页查询当前用户的对话会话")
async def list_sessions_route(
    actor: _Actor,
    db: _Db,
    archived: bool | None = Query(default=None, description="按归档状态筛选"),
    q: str | None = Query(default=None, max_length=128, description="按会话标题检索"),
    include_automated: bool = Query(default=False, description="是否包含自动化创建的隐藏会话"),
    project_id: str | None = Query(default=None, max_length=36, description="按所属项目工作区 ID 筛选"),
    unassigned: bool = Query(default=False, description="仅筛选默认工作区会话"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> SessionPageOut:
    return await ss.list_agent_sessions(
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
async def get_session_route(session_id: str, response: Response, actor: _Actor, db: _Db) -> SessionOut:
    out = await ss.serialize_session_out(db, await ss.get_visible_session(db, session_id, actor.id), run_settings=get_config().to_run_runtime_settings())
    set_etag(response, out.version)
    return out


@router.post("/{session_id}/update", response_model=SessionOut, summary="局部更新对话会话")
async def update_session_route(session_id: str, body: SessionUpdateIn, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> SessionOut:
    out = await ss.update_agent_session(db, session_id, body, actor.id, expected_version=ver, run_settings=get_config().to_run_runtime_settings())
    set_etag(response, out.version)
    return out


@router.post("/{session_id}/cancel", response_model=SessionCancelOut, summary="一键取消会话主运行、子代理并清空收件箱")
async def cancel_session_route(session_id: str, actor: _Actor, db: _Db) -> SessionCancelOut:
    return await ss.cancel_agent_session_runs(db, session_id, actor.id, worker_settings=get_config().to_worker_settings())


@router.post("/{session_id}/delete", status_code=204, response_class=Response, summary="软删除对话会话并清理沙箱")
async def delete_session_route(session_id: str, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await ss.delete_agent_session(
        db,
        session_id,
        actor.id,
        expected_version=ver,
        sandbox_sessions=async_sessionmaker(db.bind, expire_on_commit=False),
        app_settings=get_config().to_app_settings(),
    )
    return Response(status_code=204)


@router.post("/{session_id}/rewind", response_model=SessionRewindOut, summary="将个人会话原地回退至指定轮次之前")
async def rewind_session_route(session_id: str, body: SessionRewindIn, response: Response, ver: _OptVer, actor: _Actor, db: _Db) -> SessionRewindOut:
    out = await ss.rewind_agent_session(db, session_id, body.before_run_id, actor.id, expected_version=ver, run_settings=get_config().to_run_runtime_settings())
    set_etag(response, out.session.version)
    return out


@router.get("/{session_id}/messages", response_model=SessionMessagesPageOut, summary="游标分页读取会话消息历史")
async def list_session_messages_route(
    session_id: str,
    actor: _Actor,
    db: _Db,
    before: str | None = Query(default=None, max_length=64, description="向前翻页游标"),
    limit: int = Query(default=50, ge=1, le=200, description="每页消息条数"),
) -> SessionMessagesPageOut:
    return await sp.load_session_messages_page(
        db, await ss.get_visible_session(db, session_id, actor.id), actor.id, before=before, limit=limit, run_settings=get_config().to_run_runtime_settings()
    )


@router.post("/{session_id}/runs", response_model=RunOut, status_code=201, responses=_SSE_200, summary="提交新一轮对话运行")
async def submit_session_run_route(
    session_id: str, body: SessionRunSubmitIn, request: Request, response: Response, key: _Key, ver: _OptVer, actor: _Actor, db: _Db
):
    cfg = get_config()
    result = await sp.submit_session_run(
        session_id,
        body,
        request,
        actor,
        db,
        idempotency_key=key,
        expected_session_version=ver,
        artifact_settings=cfg.to_artifact_settings(),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
    )
    return _run_or_stream(result, response)


@router.get("/{session_id}/files", response_model=list[SessionFileOut], summary="查看会话文件总览")
async def list_session_files_route(session_id: str, actor: _Actor, db: _Db) -> list[SessionFileOut]:
    return await sp.list_session_files(db, await ss.get_visible_session(db, session_id, actor.id), actor.id)


@router.get("/{session_id}/blackboard", response_model=BlackboardSnapshotOut, summary="查看会话协作黑板快照")
async def get_session_blackboard_route(session_id: str, actor: _Actor, db: _Db) -> BlackboardSnapshotOut:
    return await sp.build_session_blackboard_out(db, await ss.get_visible_session(db, session_id, actor.id), actor.id)


@router.get("/{session_id}/subagents", response_model=list[SubagentThreadSummaryOut], summary="查看子代理线程列表")
async def list_session_subagents_route(session_id: str, actor: _Actor, db: _Db) -> list[SubagentThreadSummaryOut]:
    return await sp.list_session_subagent_threads(db, await ss.get_visible_session(db, session_id, actor.id), actor.id)


@router.get("/{session_id}/subagents/{thread_id}", response_model=SubagentThreadDetailOut, summary="查看子代理线程详情")
async def get_session_subagent_detail_route(session_id: str, thread_id: str, actor: _Actor, db: _Db) -> SubagentThreadDetailOut:
    return await sp.load_subagent_thread_detail(db, await ss.get_visible_session(db, session_id, actor.id), thread_id, actor.id)


@router.post("/{session_id}/subagents/{thread_id}/runs", response_model=RunOut, status_code=201, responses=_SSE_200, summary="在子代理线程发起新一轮对话")
async def submit_session_subagent_run_route(
    session_id: str, thread_id: str, body: SubagentRunSubmitIn, request: Request, response: Response, key: _Key, actor: _Actor, db: _Db
):
    cfg = get_config()
    result = await sp.submit_subagent_run(
        await ss.get_visible_session(db, session_id, actor.id),
        thread_id,
        body,
        request,
        actor,
        db,
        idempotency_key=key,
        artifact_settings=cfg.to_artifact_settings(),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
    )
    return _run_or_stream(result, response)


@router.get("/{session_id}/approval-grants", response_model=SessionApprovalPolicyOut, summary="查看免审批工具授权策略")
async def get_session_approval_grants_route(session_id: str, actor: _Actor, db: _Db) -> SessionApprovalPolicyOut:
    return SessionApprovalPolicyOut.model_validate(
        session_policy_output(await ss.get_visible_session(db, session_id, actor.id), run_settings=get_config().to_run_runtime_settings())
    )


@router.post("/{session_id}/approval-grants/revoke", status_code=204, response_class=Response, summary="撤销全部免审批工具授权")
async def revoke_all_session_grants_route(session_id: str, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await ss.revoke_agent_session_grants(db, await ss.get_visible_session(db, session_id, actor.id), ver)
    return Response(status_code=204)


@router.post("/{session_id}/approval-grants/{tool_id}/revoke", status_code=204, response_class=Response, summary="撤销单个工具免审批授权")
async def revoke_single_session_grant_route(session_id: str, tool_id: int, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await ss.revoke_agent_session_grants(db, await ss.get_visible_session(db, session_id, actor.id), ver, tool_id=tool_id)
    return Response(status_code=204)
