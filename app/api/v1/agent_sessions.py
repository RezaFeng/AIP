from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import AsyncSessionLocal, get_db_session
from app.models.auth import Admin
from app.schemas.agent_session import (
    SessionAttachmentCheckIn,
    SessionBranchIn,
    SessionCreateIn,
    SessionUpdateIn,
)
from app.services.runs.approval import revoke_session_grants, session_policy_output
from app.services.runs.queries import load_session_metrics
from app.services.sessions.branches import create_session_branch
from app.services.sessions.lifecycle import (
    create_agent_session,
    delete_agent_session,
    get_usable_agent,
    get_visible_session,
    list_agent_session_runs,
    list_agent_sessions,
    serialize_session_out,
    update_agent_session,
)
from app.services.sessions.model_policy import session_model_options
from app.services.sessions.submission import check_session_attachments

router = APIRouter(prefix="/agents/{agent_id}/sessions", tags=["agent-sessions"])


@router.get("/{session_id}/approval-policy", summary="读取当前会话 MCP 放行策略")
async def get_session_approval_policy(agent_id: int, session_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    session = await get_visible_session(db, agent_id, session_id, actor.id)
    response = api_response(data=session_policy_output(session, settings=get_config().to_mcp_settings()))
    response.headers["Cache-Control"] = "no-store"
    return response


@router.delete("/{session_id}/approval-policy", summary="撤销当前会话全部或指定 MCP 工具的放行")
async def delete_session_approval_policy(
    agent_id: int,
    session_id: str,
    expected_version: int = Query(ge=1, description="读取到的会话放行策略版本"),
    tool_id: int | None = Query(default=None, gt=0, description="仅撤销一个工具；省略表示撤销全部"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    session = await get_visible_session(db, agent_id, session_id, actor.id)
    await revoke_session_grants(db, session, expected_version, tool_id)
    await db.commit()
    return api_response(data=session_policy_output(session, settings=get_config().to_mcp_settings()))


@router.post("", summary="创建智能体会话")
async def create_session(agent_id: int, body: SessionCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    result = await create_agent_session(db, agent_id, body, actor.id, mcp_settings=get_config().to_mcp_settings())
    return api_response(http_code=201, code=201, data=result.model_dump(mode="json"), datetime_format=False)


@router.post("/{session_id}/runs/{run_id}/branches", summary="从已完成的纯文本回复创建独立会话")
async def create_branch(
    agent_id: int,
    session_id: str,
    run_id: str,
    body: SessionBranchIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    config = get_config()
    result, created = await create_session_branch(
        db,
        agent_id,
        session_id,
        run_id,
        body,
        actor.id,
        run_settings=config.to_run_runtime_settings(),
        mcp_settings=config.to_mcp_settings(),
    )
    if created:
        return api_response(http_code=201, code=201, data=result.model_dump(mode="json"), datetime_format=False)
    return api_response(data=result.model_dump(mode="json"), datetime_format=False)


@router.get("", summary="分页查询智能体会话")
async def list_sessions(
    agent_id: int,
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=100, description="每页数量"),
    archived: bool | None = Query(None, description="按归档状态筛选"),
    search: str | None = Query(None, max_length=128, description="按标题搜索"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    result = await list_agent_sessions(
        db,
        agent_id,
        actor.id,
        page=page,
        page_size=page_size,
        archived=archived,
        search=search,
        mcp_settings=get_config().to_mcp_settings(),
    )
    return api_response(data=result.model_dump(mode="json"), datetime_format=False)


@router.get("/{session_id}", summary="查询智能体会话")
async def get_session(agent_id: int, session_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    session = await get_visible_session(db, agent_id, session_id, actor.id)
    result = await serialize_session_out(db, session, mcp_settings=get_config().to_mcp_settings())
    return api_response(data=result.model_dump(mode="json"), datetime_format=False)


@router.get("/{session_id}/models", summary="查询会话可切换模型")
async def list_session_models(agent_id: int, session_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await get_visible_session(db, agent_id, session_id, actor.id)
    agent = await get_usable_agent(db, agent_id, actor.id)
    options = await session_model_options(db, agent)
    return api_response(data=[item.model_dump(mode="json") for item in options], is_pop=False)


@router.put("/{session_id}", summary="修改、归档或切换智能体会话模型")
async def update_session(
    agent_id: int,
    session_id: str,
    body: SessionUpdateIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    result = await update_agent_session(db, agent_id, session_id, body, actor.id, mcp_settings=get_config().to_mcp_settings())
    return api_response(data=result.model_dump(mode="json"), datetime_format=False)


@router.delete("/{session_id}", summary="删除智能体会话")
async def delete_session(agent_id: int, session_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_agent_session(
        db,
        agent_id,
        session_id,
        actor.id,
        sandbox_sessions=AsyncSessionLocal,
        app_settings=get_config().to_app_settings(),
    )
    return api_response(message="会话已删除")


@router.post("/{session_id}/attachments/check", summary="检查本轮附件能否进入当前模型上下文")
async def check_attachments(
    agent_id: int,
    session_id: str,
    body: SessionAttachmentCheckIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    data = await check_session_attachments(
        db,
        agent_id,
        session_id,
        body,
        actor.id,
        artifact_settings=get_config().to_artifact_settings(),
    )
    return api_response(data=data)


@router.get("/{session_id}/runs", summary="分页查询会话运行")
async def list_session_runs(
    agent_id: int,
    session_id: str,
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    result = await list_agent_session_runs(db, agent_id, session_id, actor.id, page=page, page_size=page_size)
    return api_response(data=result.model_dump(mode="json"), datetime_format=False)


@router.get("/{session_id}/metrics", summary="查询整个会话累计耗时与用量")
async def get_session_metrics(agent_id: int, session_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await get_visible_session(db, agent_id, session_id, actor.id)
    result = await load_session_metrics(db, actor.id, agent_id, session_id)
    response = api_response(data=result.model_dump(mode="json"), datetime_format=False)
    response.headers["Cache-Control"] = "no-store"
    return response
