from uuid import uuid4

from fastapi import APIRouter, Depends, Query
from loguru import logger
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.credentials import decrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.tool import ToolLeaseKind
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.mcp import McpConnection, McpConnectionShare, McpConnectionTool
from app.schemas.mcp_connection import McpConnectionCreateIn, McpConnectionShareIn, McpConnectionUpdateIn
from app.services.auth.identity import audit
from app.services.mcp.access import connection_share
from app.services.mcp.connections import (
    cancel_connection_runs,
    connection_output,
    owned_connection,
    prepare_connection_payload,
    stdio_profiles,
)
from app.services.mcp.directory import cancel_shared_runs, connection_directory, save_connection_share, share_output
from app.services.mcp.outbound_policy import McpEndpointDenied
from app.services.mcp.policy import cancel_tightened_mcp_runs
from app.services.mcp.sync import serialize_connection_tool, sync_connection_tools
from app.services.mcp.tools import discover_mcp_tools
from app.services.tools.execution import ToolCapacityError, tool_execution_slot

router = APIRouter(prefix="/mcp-connections", tags=["mcp-connections"])


async def _connection_tools(db: AsyncSession, connection_ids: list[int]) -> dict[int, list[dict]]:
    if not connection_ids:
        return {}
    rows = (
        await db.scalars(
            select(McpConnectionTool)
            .where(
                McpConnectionTool.connection_id.in_(connection_ids),
                McpConnectionTool.is_deleted == 0,
                McpConnectionTool.enabled.is_(True),
            )
            .order_by(McpConnectionTool.remote_name)
        )
    ).all()
    grouped: dict[int, list[dict]] = {}
    for row in rows:
        grouped.setdefault(row.connection_id, []).append(serialize_connection_tool(row))
    return grouped


@router.get("/catalog", summary="查询有权使用的 MCP 连接与工具目录")
async def list_connection_catalog(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await connection_directory(db, actor.id, settings=get_config().to_mcp_settings()), is_pop=False)


@router.get("", summary="查询自己的 MCP 连接")
async def list_connections(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    items = list(
        (
            await db.scalars(
                select(McpConnection).where(McpConnection.owner_id == actor.id, McpConnection.is_deleted == 0).order_by(McpConnection.id.desc())
            )
        ).all()
    )
    tools_map = await _connection_tools(db, [item.id for item in items])
    return api_response(data=[connection_output(item, tools=tools_map.get(item.id, [])) for item in items], is_pop=False)


@router.get("/stdio-profiles", summary="查询允许使用的 stdio 启动配置")
async def list_profiles(actor: Admin = Depends(get_current_admin)):
    try:
        profiles = stdio_profiles(settings=get_config().to_mcp_settings())
    except ValueError as exc:
        raise CustomException(status_code=503, custom_code=10005, detail="管理员 stdio 启动配置无效") from exc
    return api_response(
        data=[{"name": name, "env_keys": profile.get("env_keys", [])} for name, profile in profiles.items()],
        is_pop=False,
    )


@router.post("", summary="创建 MCP 连接")
async def create_connection(body: McpConnectionCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    data = body.model_dump(exclude_none=True, exclude_unset=True)
    data.setdefault("transport", body.transport)
    try:
        config, secret = await prepare_connection_payload(data, settings=get_config().to_mcp_settings())
    except McpEndpointDenied as exc:
        logger.warning("MCP 出站拒绝 owner_id={} reason={}", actor.id, str(exc))
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    item = McpConnection(
        owner_id=actor.id,
        name=body.name,
        version=1,
        config=config,
        encrypted_credentials=secret,
        enabled=body.enabled,
        approval_mode=body.approval_mode,
        share_credentials=body.share_credentials,
    )
    db.add(item)
    try:
        await db.flush()
        audit(db, "mcp_connection.created", actor_id=actor.id, target_id=item.id)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 MCP 连接已存在") from None
    return api_response(http_code=201, code=201, data=connection_output(item, tools=[]), is_pop=False)


@router.put("/{connection_id}", summary="更新 MCP 连接")
async def update_connection(
    connection_id: int,
    body: McpConnectionUpdateIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    preview = await owned_connection(db, connection_id, actor.id, lock=False)
    if preview.version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接版本已变化，请刷新后重试")
    data = body.model_dump(exclude_none=True, exclude_unset=True)
    data.setdefault("transport", body.transport)
    mcp_settings = get_config().to_mcp_settings()
    try:
        config, secret = await prepare_connection_payload(data, preview, settings=mcp_settings)
    except McpEndpointDenied as exc:
        logger.warning("MCP 出站拒绝 owner_id={} connection_id={} reason={}", preview.owner_id, preview.id, str(exc))
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    item = await owned_connection(db, connection_id, actor.id, lock=True)
    if item.version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接版本已变化，请刷新后重试")
    rotated = secret != item.encrypted_credentials
    scope_changed = any(config.get(key) != item.config.get(key) for key in ("auth_type", "api_key_header", "headers"))
    old_http = item.config.get("transport") == "streamable_http"
    if old_http and "auth_type" not in item.config:
        old_key, _ = decrypt_credentials(item.encrypted_credentials)
        scope_changed = config.get("auth_type", "bearer" if old_key else "none") != ("bearer" if old_key else "none") or bool(config.get("headers"))
    tightened = not body.enabled or rotated or scope_changed
    shared_revoked = item.share_credentials and not body.share_credentials
    previous = item.version
    try:
        result = await db.execute(
            update(McpConnection)
            .where(McpConnection.id == item.id, McpConnection.version == previous, McpConnection.is_deleted == 0)
            .values(
                name=body.name,
                version=previous + 1,
                config=config,
                encrypted_credentials=secret,
                enabled=body.enabled,
                approval_mode=body.approval_mode if "approval_mode" in body.model_fields_set else item.approval_mode,
                share_credentials=body.share_credentials,
            )
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接版本已变化")
        if tightened or shared_revoked:
            await cancel_connection_runs(db, item, others_only=not tightened)
        await db.refresh(item)
        await cancel_tightened_mcp_runs(db, item, settings=mcp_settings)
        audit(db, "mcp_connection.updated", actor_id=actor.id, target_id=item.id)
        await db.commit()
        await db.refresh(item)
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 MCP 连接已存在") from None
    tools_map = await _connection_tools(db, [item.id])
    return api_response(data=connection_output(item, tools=tools_map.get(item.id, [])), is_pop=False)


@router.delete("/{connection_id}", summary="删除 MCP 连接")
async def delete_connection(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    item = await owned_connection(db, connection_id, actor.id, lock=True)
    item.is_deleted = item.id
    item.version += 1
    item.enabled = False
    item.name = f"deleted_{item.id}_{uuid4().hex}"
    await cancel_connection_runs(db, item)
    audit(db, "mcp_connection.deleted", actor_id=actor.id, target_id=item.id)
    await db.commit()
    return api_response()


async def _discover_saved(db: AsyncSession, item: McpConnection, actor_id: int) -> list[dict]:
    if not item.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接已停用")
    cfg = get_config()
    try:
        async with tool_execution_slot(
            async_sessionmaker(db.bind, expire_on_commit=False),
            actor_id,
            None,
            ToolLeaseKind.CALL,
            cfg.MCP_DISCOVERY_TIMEOUT_SECONDS,
            settings=cfg.to_run_runtime_settings(),
        ):
            return await discover_mcp_tools(item.config, item.encrypted_credentials, settings=cfg.to_mcp_settings())
    except ToolCapacityError as exc:
        raise CustomException(status_code=429, custom_code=10005, detail=str(exc)) from exc
    except McpEndpointDenied as exc:
        logger.warning("MCP 出站拒绝 owner_id={} connection_id={} reason={}", item.owner_id, item.id, str(exc))
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from exc
    except Exception as exc:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 发现失败，请检查地址、鉴权与网络连通性") from exc


@router.post("/{connection_id}/discover", summary="测试连接并发现远端 MCP 工具")
async def discover_connection(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    item = await owned_connection(db, connection_id, actor.id)
    return api_response(data=await _discover_saved(db, item, actor.id), is_pop=False)


@router.post("/{connection_id}/sync", summary="一键刷新同步连接下的 MCP 工具目录")
async def sync_connection(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    item = await owned_connection(db, connection_id, actor.id)
    discovered = await _discover_saved(db, item, actor.id)
    result = await sync_connection_tools(db, item, discovered)
    audit(db, "mcp_connection.synced", actor_id=actor.id, target_id=item.id)
    await db.commit()
    return api_response(data=result, is_pop=False)


@router.get("/{connection_id}/shares", summary="查询连接指定用户共享")
async def list_connection_shares(connection_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await owned_connection(db, connection_id, actor.id)
    rows = await db.execute(
        select(McpConnectionShare, Admin)
        .join(Admin, Admin.id == McpConnectionShare.user_id)
        .where(McpConnectionShare.connection_id == connection_id, McpConnectionShare.is_deleted == 0)
        .order_by(Admin.id)
    )
    return api_response(data=[share_output(share, user) for share, user in rows], is_pop=False)


@router.put("/{connection_id}/shares/{user_id}", summary="授予或修改指定用户的连接工具授权")
async def put_connection_share(
    connection_id: int,
    user_id: int,
    body: McpConnectionShareIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    try:
        data = await save_connection_share(db, connection_id, user_id, actor.id, body)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权发生并发变化，请刷新后重试") from None
    return api_response(data=data, is_pop=False)


@router.delete("/{connection_id}/shares/{user_id}", summary="撤销指定用户的连接授权")
async def delete_connection_share(
    connection_id: int,
    user_id: int,
    expected_version: int = Query(ge=1),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await owned_connection(db, connection_id, actor.id, lock=True)
    share = await connection_share(db, connection_id, user_id)
    if share is None or share.version != expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权已变化，请刷新后重试")
    await cancel_shared_runs(db, connection_id, user_id, None)
    changed = await db.execute(
        update(McpConnectionShare)
        .where(McpConnectionShare.id == share.id, McpConnectionShare.version == expected_version, McpConnectionShare.is_deleted == 0)
        .values(is_deleted=share.id, status=0, version=expected_version + 1)
        .execution_options(synchronize_session=False)
    )
    if changed.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权已变化，请刷新后重试")
    audit(db, "mcp_connection.share_revoked", actor_id=actor.id, target_id=user_id, subject=str(connection_id))
    await db.commit()
    return api_response()
