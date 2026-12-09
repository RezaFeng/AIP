from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.tool import ToolCreateIn, ToolEnvironmentRetryIn, ToolTestIn, ToolUpdateIn
from app.services.tools.user_tools import (
    create_user_tool,
    delete_user_tool,
    get_user_tool_detail,
    list_run_tool_invocations,
    list_user_tool_catalog,
    retry_user_tool_environment,
    test_user_tool,
    update_user_tool,
)

router = APIRouter(prefix="/tools", tags=["tools"])


@router.get("/catalog", summary="列出当前用户可选脚本 Tool")
async def list_tool_catalog(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_user_tool_catalog(db, actor.id), datetime_format=False)


@router.get("/runs/{run_id}/calls", summary="查询本轮 Tool 调用记录")
async def list_tool_calls(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_run_tool_invocations(db, run_id, actor.id), is_pop=False)


@router.post("", summary="创建脚本 Tool")
async def create_tool(body: ToolCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    data = await create_user_tool(
        db,
        payload=body.model_dump(exclude_unset=True),
        kind=body.kind,
        name=body.name,
        display_name=body.display_name,
        description=body.description,
        visibility=body.visibility,
        actor_id=actor.id,
    )
    return api_response(http_code=201, code=201, data=data, datetime_format=False)


@router.get("/{tool_id}", summary="查询脚本 Tool 详情")
async def get_tool(tool_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await get_user_tool_detail(db, tool_id, actor.id), datetime_format=False)


@router.put("/{tool_id}", summary="更新脚本 Tool 并发布新版本")
async def update_tool(tool_id: int, body: ToolUpdateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    data = await update_user_tool(
        db,
        tool_id,
        expected_version=body.expected_version,
        changes=changes,
        actor_id=actor.id,
    )
    return api_response(data=data, datetime_format=False)


@router.delete("/{tool_id}", summary="删除我的脚本 Tool")
async def delete_tool(tool_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_user_tool(db, tool_id, actor.id)
    return api_response(message="Tool 已删除")


@router.post("/{tool_id}/test", summary="在隔离环境中试运行我的脚本 Tool")
async def test_tool(tool_id: int, body: ToolTestIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    result = await test_user_tool(
        db,
        tool_id,
        arguments=body.arguments,
        actor_id=actor.id,
        app_settings=get_config().to_app_settings(),
    )
    return api_response(data={"result": result}, datetime_format=False)


@router.post("/{tool_id}/environment/retry", summary="重试或重新准备我的脚本 Tool 依赖环境")
async def retry_tool_environment(
    tool_id: int,
    body: ToolEnvironmentRetryIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    data = await retry_user_tool_environment(
        db,
        tool_id,
        expected_version=body.expected_version,
        actor_id=actor.id,
    )
    return api_response(data=data, datetime_format=False)
