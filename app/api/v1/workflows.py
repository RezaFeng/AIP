# -*- coding: utf-8 -*-
"""顺序 Workflow 薄路由层，所有业务逻辑收口至 app/services/orchestration/hub.py。"""

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.workflow import WorkflowDraftIn, WorkflowEditIn, WorkflowExecuteIn, WorkflowVersionIn
from app.services.orchestration.hub import (
    create_workflow as create_workflow_service,
    execute_workflow as execute_workflow_service,
    get_workflow as get_workflow_service,
    list_workflows as list_workflows_service,
    publish_workflow as publish_workflow_service,
    update_workflow as update_workflow_service,
)

router = APIRouter(prefix="/workflows", tags=["workflows"])


def _response(data: dict[str, object], *, created: bool = False) -> JSONResponse:
    code = 201 if created else 200
    response = api_response(http_code=code, code=code, data=data, datetime_format=False, is_pop=False)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@router.get("", summary="读取我的 Workflow 目录")
async def list_workflows(
    before: int | None = Query(None, ge=1),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    return _response(await list_workflows_service(db, actor.id, before=before))


@router.get("/{workflow_id}", summary="读取 Workflow 草稿和当前发布版本")
async def read_workflow(
    workflow_id: int,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    return _response(await get_workflow_service(db, workflow_id, actor.id))


@router.post("", summary="新建 Workflow 草稿")
async def create_workflow(
    body: WorkflowDraftIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    return _response(await create_workflow_service(db, actor.id, body), created=True)


@router.put("/{workflow_id}", summary="按草稿版本保存 Workflow")
async def update_workflow(
    workflow_id: int,
    body: WorkflowEditIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    return _response(await update_workflow_service(db, workflow_id, actor.id, body))


@router.post("/{workflow_id}/publish", summary="发布 Workflow 草稿")
async def publish_workflow(
    workflow_id: int,
    body: WorkflowVersionIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    return _response(await publish_workflow_service(db, workflow_id, actor.id, body))


@router.post("/{workflow_id}/execute", summary="按发布版本派发 Workflow")
async def execute_workflow(
    workflow_id: int,
    body: WorkflowExecuteIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    config = get_config()
    data, created = await execute_workflow_service(
        db,
        workflow_id,
        actor,
        body,
        orchestration_settings=config.to_orchestration_settings(),
        mcp_settings=config.to_mcp_settings(),
        run_settings=config.to_run_runtime_settings(),
        artifact_settings=config.to_artifact_settings(),
        redis_enabled=config.REDIS_ENABLED,
    )
    return _response(data, created=created)
