# -*- coding: utf-8 -*-
# @Time    : 2026-12-02 13:26:09
# @Author  : yangyuexiong
# @File    : workspace_chat.py

"""工作区主对话及统一轮次派发入口。"""

from contextlib import suppress
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.enums.run import InterruptDecision
from app.core.enums.tool import SessionApprovalScope
from app.core.enums.workspace import WorkspaceMode
from app.core.response import api_response
from app.core.security import (
    STREAM_COOKIE_NAME,
    STREAM_TICKET_SECONDS,
    get_current_admin,
    get_workspace_stream_admin,
    make_workspace_stream_ticket,
)
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent_session import ArtifactId
from app.schemas.ask_user import AskUserAnswerIn
from app.services.sandbox.sessions import destroy_scope_sandbox
from app.services.workspace.stream import build_workspace_stream
from app.services.workspace.threads import (
    resolve_workspace_run_interrupt,
    cancel_workspace_thread_turn,
    create_workspace_thread,
    delete_workspace_thread,
    dispatch_workspace_turn,
    get_workspace_thread_snapshot,
    list_available_workspace_models,
    list_workspace_members,
    list_workspace_threads,
    owned_thread,
    update_workspace_thread,
)

router = APIRouter(prefix="/workspace", tags=["workspace-chat"])


class ThreadCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID = Field(description="主对话 UUID", examples=["550e8400-e29b-41d4-a716-446655440000"])


class ThreadUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    expected_version: int = Field(ge=1, strict=True, description="预期主对话版本", examples=[1])
    title: str | None = Field(default=None, min_length=1, max_length=128, description="新标题", examples=["研发日报讨论"])
    archived: bool | None = Field(default=None, description="是否归档", examples=[False])
    model_id: int | None = Field(default=None, gt=0, strict=True, description="工作区普通对话默认模型 ID", examples=[1])


class WorkspaceInterruptAction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action_id: str = Field(min_length=1, max_length=128, description="待审批动作 ID")
    decision: Literal["approve", "reject", "stop"] = Field(description="单动作审批决定")


class WorkspaceInterruptIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interrupt_id: UUID = Field(description="预期中断请求 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    decision: InterruptDecision = Field(description="中断处置决定", examples=["approve"])
    decisions: list[WorkspaceInterruptAction] | None = Field(default=None, description="逐项决定列表")
    answer: AskUserAnswerIn | None = Field(default=None, description="用户提问中断的结构化回答")
    scope: SessionApprovalScope = Field(default=SessionApprovalScope.ONCE, description="会话放行范围", examples=["once"])


class DispatchIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    mode: Literal[WorkspaceMode.AUTO, WorkspaceMode.COLLABORATE, WorkspaceMode.MANUAL] = Field(description="主对话协同模式", examples=["auto"])
    request_id: UUID = Field(description="本次请求的稳定 UUID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    expected_version: int = Field(ge=1, strict=True, description="主对话版本", examples=[1])
    message: str = Field(min_length=1, max_length=32768, description="用户任务或问题", examples=["生成本月销售额明细"])
    agent_id: int | None = Field(default=None, gt=0, strict=True, description="指定成员模式下的智能体 ID", examples=[1])
    artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=5, description="本轮用户上传的附件", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=5, description="允许读取正文的附件", examples=[[]])
    member_ids: list[int] = Field(default_factory=list, description="协作可使用的参与者范围", examples=[[1, 2]])
    consult_all: bool = Field(default=False, description="向所有指定成员发送同一问题", examples=[True])
    resume_turn: int | None = Field(default=None, ge=1, strict=True, description="显式继续的原轮次", examples=[1])
    skill_ids: list[int] = Field(default_factory=list, max_length=32, description="本轮临时挂载的可见 Skill ID", examples=[[]])


@router.get("/agents", summary="查询可指定的工作区成员")
async def members(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """返回可用成员的公开名称和职责。"""
    return api_response(data=await list_workspace_members(db, actor.id), is_pop=False)


@router.post("/threads", summary="创建工作区主对话")
async def create_thread(body: ThreadCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """按用户生成的稳定身份幂等创建空对话。"""
    status_code, data = await create_workspace_thread(db, actor.id, str(body.id))
    return api_response(http_code=status_code, code=status_code, data=data)


@router.get("/threads", summary="查询我的主对话")
async def list_threads(
    cursor: str | None = Query(default=None, description="键集分页游标"),
    limit: int = Query(30, ge=1, le=100, description="单页返回数量", examples=[30]),
    archived: bool = Query(False, description="是否查询归档目录", examples=[False]),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """按最近更新倒序基于键集游标分页返回本人主对话。"""
    return api_response(data=await list_workspace_threads(db, actor.id, cursor=cursor, limit=limit, archived=archived), is_pop=False)


@router.get("/models", summary="查询工作区普通对话可用模型")
async def list_workspace_models(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """返回模型标识、供应商名称及已经验证的能力。"""
    return api_response(data=await list_available_workspace_models(db, settings=get_config().to_workspace_settings()), is_pop=False)


@router.put("/threads/{thread_id}", summary="重命名、归档、恢复或切换主对话模型")
async def update_thread(thread_id: str, body: ThreadUpdateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """按版本保存会话属性，切换模型仅影响后续普通对话。"""
    config = get_config()
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    data = await update_workspace_thread(
        db,
        thread_id,
        actor.id,
        expected_version=body.expected_version,
        changes=changes,
        title=body.title,
        archived=body.archived,
        model_id=body.model_id,
        settings=config.to_workspace_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
    return api_response(data=data)


@router.delete("/threads/{thread_id}", summary="删除工作区主对话")
async def delete_thread(
    thread_id: str,
    expected_version: int = Query(ge=1, description="预期主对话版本", examples=[1]),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await delete_workspace_thread(db, thread_id, actor.id, expected_version)
    with suppress(Exception):
        await destroy_scope_sandbox(
            async_sessionmaker(db.bind, expire_on_commit=False),
            owner_id=actor.id,
            workspace_thread_id=thread_id,
            settings=get_config().to_app_settings(),
        )
    return api_response(message="主对话已删除")


@router.get("/threads/{thread_id}", summary="恢复工作区主对话及署名轮次")
async def thread_snapshot(
    thread_id: str,
    limit: int | None = Query(default=None, ge=1, le=50),
    before_turn: int | None = Query(default=None, ge=1),
    cursor: str | None = Query(default=None, pattern=r"^[0-9a-f]{64}$"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """用版本上界固定可见轮次；文件、正文及过程继续由授权的 Run 与会话接口投影。"""
    return api_response(
        data=await get_workspace_thread_snapshot(
            db,
            thread_id,
            actor.id,
            limit=limit,
            before_turn=before_turn,
            cursor=cursor,
        ),
    )


@router.post("/threads/{thread_id}/stream-ticket", summary="签发工作区主对话 SSE 订阅凭证")
async def issue_workspace_stream_ticket(
    thread_id: str,
    request: Request,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """用 Bearer 换取绑定到当前工作区主对话的短期 HttpOnly Cookie。"""
    await owned_thread(db, thread_id, actor.id)
    response = api_response(
        data={
            "expires_in": STREAM_TICKET_SECONDS,
        },
    )
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(
        key=STREAM_COOKIE_NAME,
        value=make_workspace_stream_ticket(actor, request.state.auth_session_id, thread_id),
        max_age=STREAM_TICKET_SECONDS,
        path=f"/api/v1/workspace/threads/{thread_id}/stream",
        secure=get_config().stream_cookie_secure,
        httponly=True,
        samesite="strict",
    )
    return response


@router.get("/threads/{thread_id}/stream", summary="订阅工作区主对话多路复用实时事件流")
async def stream_workspace_thread(
    thread_id: str,
    request: Request,
    after: int = Query(default=0, ge=0, description="已收到的最后工作区事件序号"),
    run_cursors: str | None = Query(default=None, description="按 run_id 索引的已收到 AG-UI 帧序号 JSON 映射"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID", description="上次收到的工作区主对话事件 ID"),
    actor: Admin = Depends(get_workspace_stream_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """在单条持久连接上同步推送主对话领域事件与当前轮次活跃 Run 帧。"""
    return await build_workspace_stream(
        thread_id,
        request,
        actor,
        db,
        after=after,
        last_event_id=last_event_id,
        raw_run_cursors=run_cursors,
        redis_enabled=get_config().REDIS_ENABLED,
    )


@router.post("/threads/{thread_id}/turns/{turn}/cancel", summary="停止工作区整轮任务")
async def cancel_workspace_turn(thread_id: str, turn: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """原子停止后续派发、汇总和本轮尚未结束的任务。"""
    await cancel_workspace_thread_turn(db, thread_id, turn, actor.id, redis_enabled=get_config().REDIS_ENABLED)
    return api_response(message="已请求停止本轮")


@router.post("/threads/{thread_id}/runs/{run_id}/interrupt", summary="提交工作区轮次的中断处置决定")
async def resolve_workspace_run(
    thread_id: str,
    run_id: str,
    body: WorkspaceInterruptIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    config = get_config()
    actions = [item.model_dump(mode="json") for item in body.decisions] if body.decisions is not None else None
    answer = body.answer.model_dump(mode="json") if body.answer is not None else None
    await resolve_workspace_run_interrupt(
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
async def route_turn(thread_id: str, body: DispatchIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """先完成只读语义决策，再原子保存全部子任务和执行快照。"""
    config = get_config()
    status_code, data = await dispatch_workspace_turn(
        db,
        thread_id,
        actor,
        body,
        settings=config.to_workspace_settings(),
        mcp_settings=config.to_mcp_settings(),
        run_settings=config.to_run_runtime_settings(),
        artifact_settings=config.to_artifact_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
    return api_response(code=status_code, http_code=status_code, data=data)
