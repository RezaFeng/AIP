# -*- coding: utf-8 -*-
"""对外 AG-UI 1.0 协议适配路由（与内部领域端点完全解耦）。"""

from typing import Any

from ag_ui.core import RunAgentInput
from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.run import AgUiCapabilitiesOut, AgUiSnapshotOut
from app.services.runs.lifecycle import get_event_seq
from app.services.runs.queries import read_run_detail
from app.services.runs.streaming.ag_ui import load_projection
from app.services.runs.streaming.sse import get_authorized_run
from app.services.sessions.protocol import ag_ui_capabilities, load_ag_ui_thread_history, submit_ag_ui_input
from app.services.sessions.service import get_visible_session

router = APIRouter(prefix="/protocols/ag-ui", tags=["ag-ui"])


@router.get("/capabilities", response_model=AgUiCapabilitiesOut, summary="读取 AG-UI 1.0 协议支持能力")
async def capabilities_route(_: Admin = Depends(get_current_user)) -> AgUiCapabilitiesOut:
    return AgUiCapabilitiesOut.model_validate(ag_ui_capabilities())


@router.post("/runs", response_class=StreamingResponse, summary="以 AG-UI RunAgentInput 提交或恢复运行并订阅 SSE")
async def submit_ag_ui_run_route(
    body: RunAgentInput,
    request: Request,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> StreamingResponse:
    cfg = get_config()
    return await submit_ag_ui_input(
        body,
        request,
        actor,
        db,
        artifact_settings=cfg.to_artifact_settings(),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
        redis_enabled=cfg.REDIS_ENABLED,
    )


@router.get("/threads/{session_id}", response_model=dict[str, Any], summary="读取 AG-UI 线程历史")
async def ag_ui_thread_history_route(
    session_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    session = await get_visible_session(db, session_id, actor.id)
    data = await load_ag_ui_thread_history(db, session, actor.id, run_settings=get_config().to_run_runtime_settings())
    response.headers["Cache-Control"] = "no-store"
    return data


@router.get("/runs/{run_id}/snapshot", response_model=AgUiSnapshotOut, summary="读取 AG-UI 格式运行快照")
async def ag_ui_run_snapshot_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgUiSnapshotOut:
    run = await get_authorized_run(db, run_id, actor.id)
    sequence = await get_event_seq(db, run.id)
    _, frames = await load_projection(db, run, through=sequence)
    run_out = await read_run_detail(db, run)
    return AgUiSnapshotOut(
        run=run_out,
        resources_complete=True,
        events=frames,
        next_after=len(frames),
        latest_sequence=len(frames),
        through=sequence,
        has_more=False,
    )
