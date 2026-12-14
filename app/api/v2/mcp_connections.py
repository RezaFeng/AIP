# -*- coding: utf-8 -*-
"""远端 MCP 连接管理、工具同步探测与细粒度共享授权路由（v2）。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.http import require_if_match, require_if_match_allow_zero, set_etag
from app.core.security import RequestActorContext, get_current_actor
from app.db.session import get_db_session
from app.schemas.mcp_connection import (
    McpConnectionCreateIn,
    McpConnectionOut,
    McpConnectionPageOut,
    McpConnectionShareIn,
    McpConnectionShareOut,
    McpConnectionSyncIn,
    McpConnectionUpdateIn,
    McpSyncResultOut,
    McpUserBindingStartIn,
    McpUserBindingStartOut,
    McpUserBindingStatusOut,
    McpUserBindingUnbindOut,
    McpUserSecretUpdateIn,
)
from app.services.mcp.connections import (
    create_owned_connection,
    delete_owned_connection,
    get_connection_user_binding_status,
    get_owned_connection_detail,
    list_connection_shares,
    list_mcp_connections_page,
    revoke_connection_share,
    save_connection_share,
    save_connection_user_secret,
    start_connection_user_binding,
    sync_owned_connection,
    unbind_connection_user,
    update_owned_connection,
)
from app.services.runs.lifecycle import drain_run_notifications

router = APIRouter(prefix="/mcp-connections", tags=["mcp-connections"])


@router.get("", response_model=McpConnectionPageOut, summary="分页查询本人、获共享或公开的 MCP 连接")
async def list_mcp_connections_route(
    scope: str = Query(
        default="all",
        pattern="^(owned|shared|public|bindable|all)$",
        description="范围筛选：owned/shared/public/bindable/all",
    ),
    include_tools: bool = Query(default=True, description="是否附带已同步工具目录"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpConnectionPageOut:
    raw = await list_mcp_connections_page(
        db,
        actor.user_id,
        scope=scope,
        include_tools=include_tools,
        page=page,
        page_size=page_size,
        settings=get_config().to_mcp_settings(),
        actor=actor,
    )
    return McpConnectionPageOut.model_validate(raw)


@router.post("", response_model=McpConnectionOut, status_code=201, summary="创建远端 MCP 连接")
async def create_mcp_connection_route(
    body: McpConnectionCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpConnectionOut:
    raw = await create_owned_connection(db, actor.user_id, body, actor_role=actor.user.role, actor=actor)
    out = McpConnectionOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.get("/{connection_id}", response_model=McpConnectionOut, summary="查看 MCP 连接详情")
async def get_mcp_connection_route(
    connection_id: int,
    response: Response,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpConnectionOut:
    raw = await get_owned_connection_detail(
        db,
        connection_id,
        actor.user_id,
        settings=get_config().to_mcp_settings(),
        actor=actor,
    )
    out = McpConnectionOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{connection_id}/update", response_model=McpConnectionOut, summary="局部更新 MCP 连接配置与凭据")
async def update_mcp_connection_route(
    connection_id: int,
    body: McpConnectionUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpConnectionOut:
    cfg = get_config()
    raw = await update_owned_connection(
        db,
        connection_id,
        actor.user_id,
        body,
        expected_version=expected_version,
        settings=cfg.to_mcp_settings(),
        actor_role=actor.user.role,
        actor=actor,
    )
    await drain_run_notifications(db, redis_enabled=cfg.REDIS_ENABLED)
    out = McpConnectionOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{connection_id}/delete", status_code=204, response_class=Response, summary="删除 MCP 连接")
async def delete_mcp_connection_route(
    connection_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_owned_connection(db, connection_id, actor.user_id, expected_version=expected_version)
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return Response(status_code=204)


@router.post("/{connection_id}/sync", response_model=McpSyncResultOut, summary="同步或探测远端 MCP 工具目录")
async def sync_mcp_connection_route(
    connection_id: int,
    body: McpConnectionSyncIn | None = None,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpSyncResultOut:
    cfg = get_config()
    raw = await sync_owned_connection(
        db,
        connection_id,
        actor.user_id,
        dry_run=body.dry_run if body is not None else False,
        mcp_settings=cfg.to_mcp_settings(),
        run_settings=cfg.to_run_runtime_settings(),
    )
    await drain_run_notifications(db, redis_enabled=cfg.REDIS_ENABLED)
    return McpSyncResultOut.model_validate(raw)


@router.get("/{connection_id}/shares", response_model=list[McpConnectionShareOut], summary="查看 MCP 连接的共享授权列表")
async def list_mcp_connection_shares_route(
    connection_id: int,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> list[McpConnectionShareOut]:
    rows = await list_connection_shares(db, connection_id, actor.user_id)
    return [McpConnectionShareOut.model_validate(item) for item in rows]


@router.post("/{connection_id}/shares/{user_id}/set", response_model=McpConnectionShareOut, summary="设置或更新指定用户的 MCP 共享授权")
async def set_mcp_connection_share_route(
    connection_id: int,
    user_id: int,
    body: McpConnectionShareIn,
    response: Response,
    expected_version: int = Depends(require_if_match_allow_zero),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpConnectionShareOut:
    raw = await save_connection_share(db, connection_id, user_id, actor.user_id, body, expected_version=expected_version)
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    out = McpConnectionShareOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{connection_id}/shares/{user_id}/delete", status_code=204, response_class=Response, summary="撤销指定用户的 MCP 共享授权")
async def delete_mcp_connection_share_route(
    connection_id: int,
    user_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await revoke_connection_share(db, connection_id, user_id, actor.user_id, expected_version=expected_version)
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return Response(status_code=204)


@router.get("/{connection_id}/binding", response_model=McpUserBindingStatusOut, summary="查询当前用户在 MCP 连接上的个人绑定状态")
async def get_mcp_connection_user_binding_route(
    connection_id: int,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpUserBindingStatusOut:
    raw = await get_connection_user_binding_status(
        db,
        connection_id,
        actor,
        settings=get_config().to_mcp_settings(),
    )
    return McpUserBindingStatusOut.model_validate(raw)


@router.post("/{connection_id}/binding/start", response_model=McpUserBindingStartOut, summary="发起当前用户的远端 MCP 个人绑定流程")
async def start_mcp_connection_user_binding_route(
    connection_id: int,
    body: McpUserBindingStartIn | None = None,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpUserBindingStartOut:
    raw = await start_connection_user_binding(
        db,
        connection_id,
        actor,
        body,
        settings=get_config().to_mcp_settings(),
    )
    return McpUserBindingStartOut.model_validate(raw)


@router.post("/{connection_id}/binding/secret", response_model=McpUserBindingStatusOut, summary="保存或更新当前用户在 MCP 连接上的个人凭据")
async def save_mcp_connection_user_secret_route(
    connection_id: int,
    body: McpUserSecretUpdateIn,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpUserBindingStatusOut:
    raw = await save_connection_user_secret(db, connection_id, actor, body)
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return McpUserBindingStatusOut.model_validate(raw)


@router.post("/{connection_id}/binding/unbind", response_model=McpUserBindingUnbindOut, summary="解除当前用户在 MCP 连接上的个人绑定")
async def unbind_mcp_connection_user_route(
    connection_id: int,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> McpUserBindingUnbindOut:
    cfg = get_config()
    raw = await unbind_connection_user(
        db,
        connection_id,
        actor,
        settings=cfg.to_mcp_settings(),
    )
    await drain_run_notifications(db, redis_enabled=cfg.REDIS_ENABLED)
    return McpUserBindingUnbindOut.model_validate(raw)
