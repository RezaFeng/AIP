# -*- coding: utf-8 -*-
"""平台内置能力目录与用户脚本工具治理路由（v2）。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.common import Visibility
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.tool import (
    BuiltinCapabilityOut,
    ScriptToolOut,
    ScriptToolPageOut,
    ScriptToolVersionOut,
    ToolCreateIn,
    ToolTestIn,
    ToolTestOut,
    ToolUpdateIn,
)
from app.services.runs.lifecycle import drain_run_notifications
from app.services.tools.user_tools import (
    create_user_tool,
    delete_user_tool,
    get_user_tool_detail,
    list_builtin_capabilities,
    list_script_tool_versions,
    list_script_tools_page,
    retry_user_tool_environment,
    test_user_tool,
    update_user_tool,
)

router = APIRouter(tags=["tools"])


@router.get("/builtin-capabilities", response_model=list[BuiltinCapabilityOut], summary="查看平台内置能力目录")
async def get_builtin_capabilities_route(_: Admin = Depends(get_current_user)) -> list[BuiltinCapabilityOut]:
    return [BuiltinCapabilityOut.model_validate(item) for item in list_builtin_capabilities()]


@router.get("/script-tools", response_model=ScriptToolPageOut, summary="分页查询可见用户脚本工具")
async def list_script_tools_route(
    q: str | None = Query(default=None, max_length=64, description="按名称、显示名或简介检索"),
    visibility: Visibility | None = Query(default=None, description="按可见性筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ScriptToolPageOut:
    raw = await list_script_tools_page(
        db,
        actor.id,
        query=q,
        visibility=visibility,
        enabled=enabled,
        page=page,
        page_size=page_size,
    )
    return ScriptToolPageOut.model_validate(raw)


@router.post("/script-tools", response_model=ScriptToolOut, status_code=201, summary="创建私有脚本工具")
async def create_script_tool_route(
    body: ToolCreateIn,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ScriptToolOut:
    raw = await create_user_tool(
        db,
        payload=body.model_dump(exclude_none=True),
        name=body.name,
        display_name=body.display_name,
        description=body.description,
        actor_id=actor.id,
    )
    out = ScriptToolOut.model_validate(raw)
    set_etag(response, out.current_version)
    return out


@router.get("/script-tools/{tool_id}", response_model=ScriptToolOut, summary="查看脚本工具详情")
async def get_script_tool_route(
    tool_id: int,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ScriptToolOut:
    raw = await get_user_tool_detail(db, tool_id, actor.id)
    out = ScriptToolOut.model_validate(raw)
    set_etag(response, out.current_version)
    return out


@router.post("/script-tools/{tool_id}/update", response_model=ScriptToolOut, summary="局部更新脚本工具并发布新版本")
async def update_script_tool_route(
    tool_id: int,
    body: ToolUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ScriptToolOut:
    changes = body.model_dump(exclude_unset=True)
    raw = await update_user_tool(
        db,
        tool_id,
        expected_version=expected_version,
        changes=changes,
        actor_id=actor.id,
    )
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    out = ScriptToolOut.model_validate(raw)
    set_etag(response, out.current_version)
    return out


@router.post("/script-tools/{tool_id}/delete", status_code=204, response_class=Response, summary="删除脚本工具")
async def delete_script_tool_route(
    tool_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_user_tool(db, tool_id, actor.id, expected_version=expected_version)
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return Response(status_code=204)


@router.get("/script-tools/{tool_id}/versions", response_model=list[ScriptToolVersionOut], summary="查看脚本工具历史版本列表")
async def list_script_tool_versions_route(
    tool_id: int,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ScriptToolVersionOut]:
    rows = await list_script_tool_versions(db, tool_id, actor.id)
    return [ScriptToolVersionOut.model_validate(item) for item in rows]


@router.post("/script-tools/{tool_id}/test", response_model=ToolTestOut, summary="隔离沙箱试运行脚本工具并完成验证")
async def test_script_tool_route(
    tool_id: int,
    body: ToolTestIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ToolTestOut:
    result = await test_user_tool(
        db,
        tool_id,
        arguments=body.arguments,
        actor_id=actor.id,
        app_settings=get_config().to_app_settings(),
    )
    return ToolTestOut(result=str(result))


@router.post("/script-tools/{tool_id}/environment/rebuild", response_model=ScriptToolOut, summary="重建或重试脚本工具沙箱依赖环境")
async def rebuild_script_tool_environment_route(
    tool_id: int,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ScriptToolOut:
    raw = await retry_user_tool_environment(
        db,
        tool_id,
        expected_version=expected_version,
        actor_id=actor.id,
    )
    out = ScriptToolOut.model_validate(raw)
    set_etag(response, out.current_version)
    return out
