from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.mcp_connection import McpConnectionCreateIn, McpConnectionShareIn, McpConnectionUpdateIn
from app.services.mcp.connections import (
    connection_directory,
    create_owned_connection,
    delete_owned_connection,
    discover_owned_connection,
    list_connection_shares,
    list_owned_connections,
    revoke_connection_share,
    save_connection_share,
    sync_owned_connection,
    update_owned_connection,
)

router = APIRouter(prefix="/mcp-connections", tags=["mcp-connections"])


@router.get("/catalog", summary="查询有权使用的 MCP 连接与工具目录")
async def list_connection_catalog(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await connection_directory(db, actor.id, settings=get_config().to_mcp_settings()), is_pop=False)


@router.get("", summary="查询自己的 MCP 连接")
async def list_connections(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_owned_connections(db, actor.id), is_pop=False)


@router.post("", summary="创建 MCP 连接")
async def create_connection(body: McpConnectionCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    data = await create_owned_connection(db, actor.id, body)
    return api_response(http_code=201, code=201, data=data, is_pop=False)


@router.put("/{connection_id}", summary="更新 MCP 连接")
async def update_connection(
    connection_id: int,
    body: McpConnectionUpdateIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    data = await update_owned_connection(db, connection_id, actor.id, body, settings=get_config().to_mcp_settings())
    return api_response(data=data, is_pop=False)


@router.delete("/{connection_id}", summary="删除 MCP 连接")
async def delete_connection(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_owned_connection(db, connection_id, actor.id)
    return api_response()


@router.post("/{connection_id}/discover", summary="测试连接并发现远端 MCP 工具")
async def discover_connection(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    cfg = get_config()
    data = await discover_owned_connection(
        db,
        connection_id,
        actor.id,
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
    )
    return api_response(data=data, is_pop=False)


@router.post("/{connection_id}/sync", summary="一键刷新同步连接下的 MCP 工具目录")
async def sync_connection(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    cfg = get_config()
    data = await sync_owned_connection(
        db,
        connection_id,
        actor.id,
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
    )
    return api_response(data=data, is_pop=False)


@router.get("/{connection_id}/shares", summary="查询连接指定用户共享")
async def get_connection_shares(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_connection_shares(db, connection_id, actor.id), is_pop=False)


@router.put("/{connection_id}/shares/{user_id}", summary="授予或修改指定用户的连接工具授权")
async def put_connection_share(
    connection_id: int,
    user_id: int,
    body: McpConnectionShareIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    data = await save_connection_share(db, connection_id, user_id, actor.id, body)
    return api_response(data=data, is_pop=False)


@router.delete("/{connection_id}/shares/{user_id}", summary="撤销指定用户的连接授权")
async def delete_connection_share(
    connection_id: int,
    user_id: int,
    expected_version: int = Query(ge=1),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await revoke_connection_share(db, connection_id, user_id, actor.id, expected_version)
    return api_response()
