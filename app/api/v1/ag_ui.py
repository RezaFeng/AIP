from ag_ui.core import RunAgentInput
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.services.sessions.history import load_ag_ui_thread_history
from app.services.sessions.lifecycle import get_visible_session
from app.services.sessions.submission import ag_ui_capabilities, submit_ag_ui_input

router = APIRouter(prefix="/agents/{agent_id}/ag-ui", tags=["ag-ui"])


@router.get("/capabilities", summary="读取 AG-UI 支持范围")
async def capabilities(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    data = await ag_ui_capabilities(db, agent_id, actor.id)
    return JSONResponse(data)


@router.get("/threads/{session_id}", summary="读取标准入口所需的公开会话历史")
async def thread_history(agent_id: int, session_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    session = await get_visible_session(db, agent_id, session_id, actor.id)
    data = await load_ag_ui_thread_history(db, agent_id, session, actor.id, run_settings=get_config().to_run_runtime_settings())
    response = api_response(data=data)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.post("", summary="以 AG-UI RunAgentInput 提交或恢复运行并订阅 SSE")
async def run_agent(
    agent_id: int,
    body: RunAgentInput,
    request: Request,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    config = get_config()
    return await submit_ag_ui_input(
        agent_id,
        body,
        request,
        actor,
        db,
        artifact_settings=config.to_artifact_settings(),
        mcp_settings=config.to_mcp_settings(),
        run_settings=config.to_run_runtime_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
