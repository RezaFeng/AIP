# -*- coding: utf-8 -*-
"""多人多智能体协作空间薄路由（v2，纯 GET/POST 强类型契约）。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Header, Path, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.automation import AutomationState, AutomationTriggerType
from app.core.enums.space import SpaceFileSource
from app.core.http import require_idempotency_key, require_if_match, require_if_match_allow_zero, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.automation import (
    AutomationCreateIn,
    AutomationCreateOut,
    AutomationDispatchOut,
    AutomationDispatchPageOut,
    AutomationOut,
    AutomationPageOut,
    AutomationUpdateIn,
    StandingGrantRevokeIn,
    WebhookSecretRotateOut,
)
from app.schemas.blackboard import BlackboardSnapshotOut
from app.schemas.space import (
    SpaceAgentAttachIn,
    SpaceAgentOut,
    SpaceAgentThreadResetOut,
    SpaceAgentUpdateIn,
    SpaceAssistantConfigOut,
    SpaceAssistantUpdateIn,
    SpaceCreateIn,
    SpaceFileOut,
    SpaceFilesAttachIn,
    SpaceMemberAddIn,
    SpaceMemberOut,
    SpaceMemberUpdateIn,
    SpaceMessageCreateIn,
    SpaceMessageCreateOut,
    SpaceMessageOut,
    SpaceMessagesPageOut,
    SpaceOut,
    SpacePageOut,
    SpaceReadIn,
    SpaceReadOut,
    SpaceRunSummaryOut,
    SpaceSessionOut,
    SpaceUpdateIn,
)
import app.services.spaces.automations as sa
import app.services.spaces.files as sf
import app.services.spaces.service as ss
import app.services.spaces.timeline as st
from app.services.spaces.router import build_space_blackboard_out

router = APIRouter(prefix="/spaces", tags=["spaces"])
_Actor = Annotated[Admin, Depends(get_current_user)]
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_Ver = Annotated[int, Depends(require_if_match)]
_Ver0 = Annotated[int, Depends(require_if_match_allow_zero)]
_Key = Annotated[str, Depends(require_idempotency_key)]


def _etag(resp: Response, out):
    set_etag(resp, out.version)
    return out


@router.post("", response_model=SpaceOut, status_code=201, summary="创建多人多 Agent 协作空间")
async def create_space_route(body: SpaceCreateIn, response: Response, actor: _Actor, db: _Db) -> SpaceOut:
    return _etag(response, await ss.create_space(db, actor, body))


@router.get("", response_model=SpacePageOut, summary="分页查询当前用户所在的协作空间")
async def list_spaces_route(
    actor: _Actor,
    db: _Db,
    archived: bool | None = Query(default=False, description="按归档状态筛选；留空返回全部"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> SpacePageOut:
    return await ss.list_spaces(db, actor.id, archived=archived, page=page, page_size=page_size)


@router.get("/{space_id}", response_model=SpaceOut, summary="查看协作空间详情")
async def get_space_route(space_id: str, response: Response, actor: _Actor, db: _Db) -> SpaceOut:
    return _etag(response, await ss.get_space(db, space_id, actor.id))


@router.get("/{space_id}/blackboard", response_model=BlackboardSnapshotOut, summary="查看协作空间实时共享结构化黑板快照")
async def get_space_blackboard_route(space_id: str, actor: _Actor, db: _Db) -> BlackboardSnapshotOut:
    return await build_space_blackboard_out(db, space_id, actor.id)


@router.post("/{space_id}/update", response_model=SpaceOut, summary="更新协作空间配置")
async def update_space_route(space_id: str, body: SpaceUpdateIn, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> SpaceOut:
    return _etag(response, await ss.update_space(db, space_id, actor.id, body, expected_version=ver))


@router.post("/{space_id}/delete", status_code=204, response_class=Response, summary="解散协作空间（仅群主）")
async def delete_space_route(space_id: str, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await ss.delete_space(db, space_id, actor.id, expected_version=ver)
    return Response(status_code=204)


@router.post("/{space_id}/read", response_model=SpaceReadOut, summary="上报当前用户已读消息游标")
async def mark_space_read_route(space_id: str, body: SpaceReadIn, actor: _Actor, db: _Db) -> SpaceReadOut:
    return await ss.mark_space_read(db, space_id, actor.id, body.last_read_seq)


@router.get("/{space_id}/members", response_model=list[SpaceMemberOut], summary="查看空间真人成员列表")
async def list_space_members_route(space_id: str, actor: _Actor, db: _Db) -> list[SpaceMemberOut]:
    return await ss.list_space_members(db, space_id, actor.id)


@router.post("/{space_id}/members", response_model=list[SpaceMemberOut], status_code=201, summary="邀请成员加入协作空间")
async def add_space_members_route(space_id: str, body: SpaceMemberAddIn, actor: _Actor, db: _Db) -> list[SpaceMemberOut]:
    return await ss.add_space_members(db, space_id, actor.id, body)


@router.post("/{space_id}/members/{user_id}/update", response_model=SpaceMemberOut, summary="调整空间成员角色或转让群主")
async def update_space_member_route(space_id: str, user_id: int, body: SpaceMemberUpdateIn, actor: _Actor, db: _Db) -> SpaceMemberOut:
    return await ss.update_space_member_role(db, space_id, user_id, actor.id, body)


@router.post("/{space_id}/members/{user_id}/remove", status_code=204, response_class=Response, summary="移出空间成员并级联校验凭据委托")
async def remove_space_member_route(space_id: str, user_id: int, actor: _Actor, db: _Db) -> Response:
    await ss.remove_space_member(db, space_id, user_id, actor.id)
    return Response(status_code=204)


@router.get("/{space_id}/assistant", response_model=SpaceAssistantConfigOut, summary="查看协作空间内置群助手配置")
async def get_space_assistant_route(space_id: str, response: Response, actor: _Actor, db: _Db) -> SpaceAssistantConfigOut:
    return _etag(response, await ss.get_space_assistant_config(db, space_id, actor.id))


@router.post("/{space_id}/assistant/update", response_model=SpaceAssistantConfigOut, summary="更新协作空间内置群助手配置（仅群主或管理员）")
async def update_space_assistant_route(
    space_id: str, body: SpaceAssistantUpdateIn, response: Response, ver: _Ver0, actor: _Actor, db: _Db
) -> SpaceAssistantConfigOut:
    return _etag(response, await ss.update_space_assistant_config(db, space_id, actor.id, body, expected_version=ver))


@router.get("/{space_id}/agents", response_model=list[SpaceAgentOut], summary="查看空间内置群助手及入驻智能体健康态")
async def list_space_agents_route(space_id: str, actor: _Actor, db: _Db) -> list[SpaceAgentOut]:
    return await ss.list_space_agents(db, space_id, actor.id)


@router.post("/{space_id}/agents", response_model=SpaceAgentOut, status_code=201, summary="拉入专职智能体并配置单员细粒度权限")
async def add_space_agent_route(space_id: str, body: SpaceAgentAttachIn, actor: _Actor, db: _Db) -> SpaceAgentOut:
    return await ss.add_space_agent(db, space_id, actor.id, body)


@router.post("/{space_id}/agents/{agent_id}/update", response_model=SpaceAgentOut, summary="调整单个群内智能体的读写与审批策略")
async def update_space_agent_route(space_id: str, agent_id: int, body: SpaceAgentUpdateIn, actor: _Actor, db: _Db) -> SpaceAgentOut:
    return await ss.update_space_agent(db, space_id, agent_id, actor.id, body)


@router.post("/{space_id}/agents/{agent_id}/remove", status_code=204, response_class=Response, summary="移出群内智能体并终止在途任务")
async def remove_space_agent_route(space_id: str, agent_id: int, actor: _Actor, db: _Db) -> Response:
    await ss.remove_space_agent(db, space_id, agent_id, actor.id)
    return Response(status_code=204)


@router.post(
    "/{space_id}/agents/{agent_id}/reset-thread", response_model=SpaceAgentThreadResetOut, summary="归档空闲话题并开启全新话题会话（agent_id=0 表示内置群助手）"
)
async def reset_space_agent_thread_route(
    space_id: str, actor: _Actor, db: _Db, agent_id: int = Path(ge=0, description="目标智能体 ID；0 表示空间内置群助手")
) -> SpaceAgentThreadResetOut:
    return await ss.reset_space_agent_thread(db, space_id, agent_id, actor.id)


@router.get("/{space_id}/sessions", response_model=list[SpaceSessionOut], summary="查看协作空间话题会话列表")
async def list_space_sessions_route(
    space_id: str,
    actor: _Actor,
    db: _Db,
    agent_id: int | None = Query(default=None, ge=0, description="按智能体筛选；0 表示内置群助手，留空返回全部"),
    include_archived: bool = Query(default=False, description="是否包含已归档话题会话"),
    limit: int = Query(default=50, ge=1, le=100, description="返回最大会话数"),
) -> list[SpaceSessionOut]:
    return await ss.list_space_sessions(db, space_id, actor.id, agent_id=agent_id, include_archived=include_archived, limit=limit)


@router.get("/{space_id}/messages", response_model=SpaceMessagesPageOut, summary="按 seq 游标分页读取空间消息")
async def list_space_messages_route(
    space_id: str,
    actor: _Actor,
    db: _Db,
    before_seq: int | None = Query(default=None, gt=0, description="向上拉取早于该序号的历史消息"),
    after_seq: int | None = Query(default=None, ge=0, description="向下拉取晚于该序号的增量消息"),
    around_seq: int | None = Query(default=None, gt=0, description="围绕指定消息序号定位上下文窗口"),
    limit: int = Query(default=50, ge=1, le=100, description="单页最大条数"),
) -> SpaceMessagesPageOut:
    return await st.list_space_messages(db, space_id, actor.id, before_seq=before_seq, after_seq=after_seq, around_seq=around_seq, limit=limit)


@router.post("/{space_id}/messages", response_model=SpaceMessageCreateOut, status_code=201, summary="发送群消息并并发唤醒 @ 智能体")
async def post_space_message_route(space_id: str, body: SpaceMessageCreateIn, key: _Key, actor: _Actor, db: _Db) -> SpaceMessageCreateOut:
    cfg = get_config()
    return await st.post_space_message(
        db,
        space_id,
        actor,
        body,
        idempotency_key=key,
        artifact_settings=cfg.to_artifact_settings(),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
    )


@router.post("/{space_id}/messages/{message_id}/withdraw", response_model=SpaceMessageOut, summary="撤回群消息")
async def withdraw_space_message_route(space_id: str, message_id: str, actor: _Actor, db: _Db) -> SpaceMessageOut:
    return await st.withdraw_space_message(db, space_id, message_id, actor.id)


@router.get("/{space_id}/events", response_class=StreamingResponse, summary="订阅协作空间统一实时 SSE 事件流")
async def stream_space_events_route(
    space_id: str,
    request: Request,
    actor: _Actor,
    db: _Db,
    after_seq: int = Query(default=0, ge=0, description="起始重放消息序号"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    return await st.stream_space_events(space_id, request, actor, db, after_seq=after_seq, last_event_id=last_event_id)


@router.get("/{space_id}/runs", response_model=list[SpaceRunSummaryOut], summary="查看协作空间任务总览（按关注优先级排序，支持按 Agent 筛选）")
async def list_space_runs_route(
    space_id: str,
    actor: _Actor,
    db: _Db,
    active_only: bool = Query(default=False, description="是否仅返回未结束的活跃任务"),
    agent_id: int | None = Query(default=None, ge=0, description="按执行智能体筛选；0 表示内置群助手"),
    limit: int = Query(default=80, ge=1, le=200, description="返回最大任务数"),
) -> list[SpaceRunSummaryOut]:
    return await st.list_space_runs(db, space_id, actor.id, active_only=active_only, agent_id=agent_id, limit=limit)


@router.get("/{space_id}/files", response_model=list[SpaceFileOut], summary="查看协作空间群文件总览（按文件名收敛最新版）")
async def list_space_files_route(
    space_id: str,
    actor: _Actor,
    db: _Db,
    source_type: SpaceFileSource | None = Query(default=None, description="按文件来源筛选"),
    q: str | None = Query(default=None, max_length=64, description="按文件名关键词检索"),
    limit: int = Query(default=100, ge=1, le=200, description="返回最大文件数"),
    offset: int = Query(default=0, ge=0, description="分页偏移量"),
) -> list[SpaceFileOut]:
    return await sf.list_space_files(db, space_id, actor.id, source_type=source_type, q=q, limit=limit, offset=offset)


@router.get("/{space_id}/files/{file_id}/versions", response_model=list[SpaceFileOut], summary="查看同名群文件的完整版本演进链")
async def list_space_file_versions_route(space_id: str, file_id: str, actor: _Actor, db: _Db) -> list[SpaceFileOut]:
    return await sf.list_space_file_versions(db, space_id, file_id, actor.id)


@router.post("/{space_id}/files", response_model=list[SpaceFileOut], status_code=201, summary="将已上传私有文件归档至协作空间群文件库")
async def attach_space_files_route(space_id: str, body: SpaceFilesAttachIn, actor: _Actor, db: _Db) -> list[SpaceFileOut]:
    return await sf.attach_space_files(db, space_id, body.artifact_ids, actor)


@router.post("/{space_id}/files/{file_id}/delete", status_code=204, response_class=Response, summary="移除协作空间群文件")
async def delete_space_file_route(space_id: str, file_id: str, actor: _Actor, db: _Db) -> Response:
    await sf.delete_space_file(db, space_id, file_id, actor.id)
    return Response(status_code=204)


@router.get("/{space_id}/automations", response_model=AutomationPageOut, summary="分页查询协作空间自动任务列表")
async def list_space_automations_route(
    space_id: str,
    actor: _Actor,
    db: _Db,
    state: AutomationState | None = Query(default=None, description="按自动任务状态筛选"),
    trigger_type: AutomationTriggerType | None = Query(default=None, description="按触发器类型筛选"),
    search: str | None = Query(default=None, max_length=64, description="按名称或指令关键词检索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> AutomationPageOut:
    return await sa.list_space_automations(db, space_id, actor.id, state=state, trigger_type=trigger_type, search=search, page=page, page_size=page_size)


@router.post("/{space_id}/automations", response_model=AutomationCreateOut, status_code=201, summary="创建协作空间自动任务")
async def create_space_automation_route(space_id: str, body: AutomationCreateIn, response: Response, actor: _Actor, db: _Db) -> AutomationCreateOut:
    return _etag(response, await sa.create_space_automation(db, space_id, body, actor, settings=get_config().to_automation_settings()))


@router.get("/{space_id}/automations/{automation_id}", response_model=AutomationOut, summary="查看协作空间自动任务详情")
async def get_space_automation_route(space_id: str, automation_id: str, response: Response, actor: _Actor, db: _Db) -> AutomationOut:
    return _etag(response, await sa.get_space_automation(db, space_id, automation_id, actor.id))


@router.post("/{space_id}/automations/{automation_id}/update", response_model=AutomationOut, summary="更新协作空间自动任务")
async def update_space_automation_route(
    space_id: str, automation_id: str, body: AutomationUpdateIn, response: Response, ver: _Ver, actor: _Actor, db: _Db
) -> AutomationOut:
    out = await sa.update_space_automation(db, space_id, automation_id, body, actor.id, expected_version=ver, settings=get_config().to_automation_settings())
    return _etag(response, out)


@router.post("/{space_id}/automations/{automation_id}/pause", response_model=AutomationOut, summary="暂停协作空间自动任务")
async def pause_space_automation_route(space_id: str, automation_id: str, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> AutomationOut:
    return _etag(response, await sa.pause_space_automation(db, space_id, automation_id, actor.id, expected_version=ver))


@router.post("/{space_id}/automations/{automation_id}/resume", response_model=AutomationOut, summary="恢复协作空间自动任务")
async def resume_space_automation_route(space_id: str, automation_id: str, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> AutomationOut:
    return _etag(response, await sa.resume_space_automation(db, space_id, automation_id, actor.id, expected_version=ver))


@router.post("/{space_id}/automations/{automation_id}/delete", status_code=204, response_class=Response, summary="删除协作空间自动任务")
async def delete_space_automation_route(space_id: str, automation_id: str, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await sa.delete_space_automation(db, space_id, automation_id, actor.id, expected_version=ver)
    return Response(status_code=204)


@router.post("/{space_id}/automations/{automation_id}/cancel-run", response_model=AutomationOut, summary="停止协作空间自动任务当前在途运行")
async def cancel_space_automation_run_route(space_id: str, automation_id: str, response: Response, actor: _Actor, db: _Db) -> AutomationOut:
    return _etag(response, await sa.cancel_space_automation_run(db, space_id, automation_id, actor.id))


@router.post("/{space_id}/automations/{automation_id}/trigger", response_model=AutomationDispatchOut, status_code=202, summary="手动立即试跑协作空间自动任务")
async def trigger_space_automation_route(space_id: str, automation_id: str, key: _Key, actor: _Actor, db: _Db) -> AutomationDispatchOut:
    return await sa.trigger_space_automation(db, space_id, automation_id, actor, idempotency_key=key, settings=get_config().to_app_settings())


@router.get("/{space_id}/automations/{automation_id}/dispatches", response_model=AutomationDispatchPageOut, summary="查看协作空间自动任务派发历史")
async def list_space_automation_dispatches_route(
    space_id: str,
    automation_id: str,
    actor: _Actor,
    db: _Db,
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> AutomationDispatchPageOut:
    return await sa.list_space_automation_dispatches(db, space_id, automation_id, actor.id, page=page, page_size=page_size)


@router.post(
    "/{space_id}/automations/{automation_id}/standing-grants/revoke",
    response_model=AutomationOut,
    summary="撤销协作空间自动任务的常驻免审批授权（Standing Grants）",
)
async def revoke_space_standing_grants_route(
    space_id: str, automation_id: str, body: StandingGrantRevokeIn, response: Response, ver: _Ver, actor: _Actor, db: _Db
) -> AutomationOut:
    out = await sa.revoke_space_standing_grants(db, space_id, automation_id, actor.id, expected_grants_version=ver, tool_id=body.tool_id)
    set_etag(response, out.standing_grants.version)
    return out


@router.post(
    "/{space_id}/automations/{automation_id}/webhook/rotate-secret", response_model=WebhookSecretRotateOut, summary="轮换协作空间 Webhook 自动任务密钥"
)
async def rotate_space_webhook_secret_route(space_id: str, automation_id: str, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> WebhookSecretRotateOut:
    return _etag(response, await sa.rotate_space_webhook_secret(db, space_id, automation_id, actor.id, expected_version=ver))
