"""远端 MCP 连接管理、工具同步探测与细粒度共享授权路由（v2）。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.governance import PermissionCode
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor, require_permission
from app.db.session import get_db_session
from app.schemas.mcp_connection import (
    McpConnectionCreateIn,
    McpConnectionOut,
    McpConnectionPageOut,
    McpConnectionSyncIn,
    McpConnectionToolOut,
    McpConnectionToolUpdateIn,
    McpConnectionUpdateIn,
    McpSyncResultOut,
    McpUserBindingStartIn,
    McpUserBindingStartOut,
    McpUserBindingStatusOut,
    McpUserBindingUnbindOut,
    McpUserSecretUpdateIn,
)
import app.services.mcp.connections as mc
from app.services.runtime.lifecycle import drain_run_notifications

router = APIRouter(prefix="/mcp-connections", tags=["mcp-connections"])
_Actor = Annotated[RequestActorContext, Depends(get_current_actor)]
_Create = Annotated[RequestActorContext, Depends(require_permission(PermissionCode.MCP_CREATE))]
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_Ver = Annotated[int, Depends(require_if_match)]


@router.get("", response_model=McpConnectionPageOut, summary="分页查询本人、获共享或公开的 MCP 连接")
async def list_mcp_connections_route(
    actor: _Actor,
    db: _Db,
    scope: str = Query(default="all", pattern="^(owned|shared|public|bindable|all)$", description="范围筛选：owned/shared/public/bindable/all"),
    include_tools: bool = Query(default=True, description="是否附带已同步工具目录"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> McpConnectionPageOut:
    raw = await mc.list_mcp_connections_page(
        db, actor.user_id, scope=scope, include_tools=include_tools, page=page, page_size=page_size, settings=get_config().to_mcp_settings(), actor=actor
    )
    return McpConnectionPageOut.model_validate(raw)


@router.post("", response_model=McpConnectionOut, status_code=201, summary="创建远端 MCP 连接")
async def create_mcp_connection_route(body: McpConnectionCreateIn, response: Response, actor: _Create, db: _Db) -> McpConnectionOut:
    out = McpConnectionOut.model_validate(await mc.create_owned_connection(db, actor.user_id, body, actor_role=actor.user.role, actor=actor))
    set_etag(response, out.version)
    return out


@router.get("/{connection_id}", response_model=McpConnectionOut, summary="查看 MCP 连接详情")
async def get_mcp_connection_route(connection_id: int, response: Response, actor: _Actor, db: _Db) -> McpConnectionOut:
    out = McpConnectionOut.model_validate(
        await mc.get_owned_connection_detail(db, connection_id, actor.user_id, settings=get_config().to_mcp_settings(), actor=actor)
    )
    set_etag(response, out.version)
    return out


@router.post("/{connection_id}/update", response_model=McpConnectionOut, summary="局部更新 MCP 连接配置与凭据")
async def update_mcp_connection_route(
    connection_id: int, body: McpConnectionUpdateIn, response: Response, ver: _Ver, actor: _Actor, db: _Db
) -> McpConnectionOut:
    raw = await mc.update_owned_connection(
        db, connection_id, actor.user_id, body, expected_version=ver, settings=get_config().to_mcp_settings(), actor_role=actor.user.role, actor=actor
    )
    await drain_run_notifications(db)
    out = McpConnectionOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{connection_id}/delete", status_code=204, response_class=Response, summary="删除 MCP 连接")
async def delete_mcp_connection_route(connection_id: int, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await mc.delete_owned_connection(db, connection_id, actor.user_id, expected_version=ver, actor=actor)
    await drain_run_notifications(db)
    return Response(status_code=204)


@router.post("/{connection_id}/sync", response_model=McpSyncResultOut, summary="同步或探测远端 MCP 工具目录")
async def sync_mcp_connection_route(connection_id: int, actor: _Actor, db: _Db, body: McpConnectionSyncIn | None = None) -> McpSyncResultOut:
    cfg = get_config()
    raw = await mc.sync_owned_connection(
        db,
        connection_id,
        actor.user_id,
        dry_run=(body.dry_run if body is not None else False),
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
        actor=actor,
    )
    await drain_run_notifications(db)
    return McpSyncResultOut.model_validate(raw)


@router.post("/{connection_id}/tools/{tool_id}/update", response_model=McpConnectionToolOut, summary="更新已同步 MCP 工具的显示名称")
async def update_mcp_connection_tool_route(connection_id: int, tool_id: int, body: McpConnectionToolUpdateIn, actor: _Actor, db: _Db) -> McpConnectionToolOut:
    raw = await mc.update_owned_connection_tool(db, connection_id, tool_id, actor.user_id, body, actor=actor)
    return McpConnectionToolOut.model_validate(raw)


@router.get("/{connection_id}/binding", response_model=McpUserBindingStatusOut, summary="查询当前用户在 MCP 连接上的个人绑定状态")
async def get_mcp_connection_user_binding_route(connection_id: int, actor: _Actor, db: _Db) -> McpUserBindingStatusOut:
    return McpUserBindingStatusOut.model_validate(
        await mc.get_connection_user_binding_status(db, connection_id, actor, settings=get_config().to_mcp_settings())
    )


@router.post("/{connection_id}/binding/start", response_model=McpUserBindingStartOut, summary="发起当前用户的远端 MCP 个人绑定流程")
async def start_mcp_connection_user_binding_route(
    connection_id: int, actor: _Actor, db: _Db, body: McpUserBindingStartIn | None = None
) -> McpUserBindingStartOut:
    return McpUserBindingStartOut.model_validate(
        await mc.start_connection_user_binding(db, connection_id, actor, body, settings=get_config().to_mcp_settings())
    )


@router.post("/{connection_id}/binding/secret", response_model=McpUserBindingStatusOut, summary="保存或更新当前用户在 MCP 连接上的个人凭据")
async def save_mcp_connection_user_secret_route(connection_id: int, body: McpUserSecretUpdateIn, actor: _Actor, db: _Db) -> McpUserBindingStatusOut:
    raw = await mc.save_connection_user_secret(db, connection_id, actor, body)
    await drain_run_notifications(db)
    return McpUserBindingStatusOut.model_validate(raw)


@router.post("/{connection_id}/binding/unbind", response_model=McpUserBindingUnbindOut, summary="解除当前用户在 MCP 连接上的个人绑定")
async def unbind_mcp_connection_user_route(connection_id: int, actor: _Actor, db: _Db) -> McpUserBindingUnbindOut:
    raw = await mc.unbind_connection_user(db, connection_id, actor, settings=get_config().to_mcp_settings())
    await drain_run_notifications(db)
    return McpUserBindingUnbindOut.model_validate(raw)
