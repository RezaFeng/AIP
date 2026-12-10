from typing import Any
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.credentials import decrypt_credentials, encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport
from app.core.enums.tool import ToolEffect, ToolLeaseKind
from app.core.settings import McpSettings, RunRuntimeSettings
from app.models.auth import Admin
from app.models.base import shanghai_datetime, shanghai_now
from app.models.mcp import McpConnection, McpConnectionShare, McpConnectionTool
from app.services.auth.identity import audit
from app.services.mcp.client import (
    discover_mcp_tools,
    normalize_headers,
    resolve_auth_material,
    validate_header_name,
)
from app.services.mcp.policy import (
    can_borrow_connection_credentials,
    cancel_affected_mcp_runs,
    connection_share,
    filter_authorized_connection_tools,
    mcp_tool_callability,
)
from app.services.tools.execution import ToolCapacityError, tool_execution_slot


def serialize_connection_tool(item: McpConnectionTool) -> dict:
    synced_at = shanghai_datetime(item.synced_at)
    return {
        "id": item.id,
        "connection_id": item.connection_id,
        "remote_name": item.remote_name,
        "description": item.description,
        "input_schema": item.input_schema,
        "output_schema": item.output_schema,
        "annotations": item.annotations or {},
        "effect": item.effect,
        "enabled": item.enabled,
        "synced_at": synced_at.isoformat() if synced_at is not None else None,
    }


def _build_auth_config(data: dict, previous: dict | None = None) -> dict:
    previous = previous or {}
    mode = data.get("auth_type") or (
        McpAuthType.BEARER if data.get("bearer_token") else McpAuthType.API_KEY if data.get("api_key") else previous.get("auth_type", McpAuthType.NONE)
    )
    if mode not in McpAuthType:
        raise ValueError("MCP 鉴权方式无效")
    key_name = data.get("api_key_header") or previous.get("api_key_header") or "X-API-Key"
    if mode == McpAuthType.API_KEY:
        key_name = validate_header_name(key_name)
    headers = (
        {k: v for k, v in normalize_headers(data["headers"]).items() if v is not None}
        if data.get("headers") is not None
        else dict(previous.get("headers") or {})
    )
    if mode == McpAuthType.API_KEY and key_name in headers:
        raise ValueError("MCP API Key Header 与自定义 Header 冲突")
    return {
        "auth_type": mode,
        "api_key_header": key_name if mode == McpAuthType.API_KEY else None,
        "headers": headers,
    }


def _build_http_credentials(
    data: dict,
    config: dict,
    previous_secret: str | None = None,
    previous_config: dict | None = None,
    *,
    fields_set: set[str] | None = None,
) -> str | None:
    key, secrets = decrypt_credentials(previous_secret)
    old_mode = (previous_config or {}).get("auth_type", McpAuthType.BEARER if key else McpAuthType.NONE)
    mode = config.get("auth_type", old_mode)
    provided_fields = fields_set if fields_set is not None else set(data.keys())

    # 统一 secret 字段（支持 JSON Merge Patch：省略保留，显式传 null 清空）
    incoming: str | None = None
    clear_primary_key = False
    if "secret" in provided_fields:
        raw_secret = data.get("secret")
        if raw_secret is None:
            clear_primary_key = True
        else:
            if mode == McpAuthType.NONE:
                raise ValueError("鉴权方式为 none 时不能提供密钥")
            incoming = raw_secret
    else:
        incoming = data.get("bearer_token") if mode == McpAuthType.BEARER else data.get("api_key") if mode == McpAuthType.API_KEY else None
        if data.get("bearer_token") and mode != McpAuthType.BEARER or data.get("api_key") and mode != McpAuthType.API_KEY:
            raise ValueError("MCP 密钥字段与鉴权方式不一致")

    if "sensitive_headers" in provided_fields and data.get("sensitive_headers") is None:
        secrets = {}
        changes: dict[str, str | None] = {}
    else:
        changes = normalize_headers(data.get("sensitive_headers") or {}, removal=True)

    if data.get("clear_credentials"):
        if incoming or any(value is not None for value in changes.values()):
            raise ValueError("清除凭据与替换凭据不能同时提交")
        key, secrets = None, {}
    else:
        if mode != old_mode or clear_primary_key:
            key = None
        if incoming:
            key = incoming
        for name, value in changes.items():
            if value is None:
                secrets.pop(name, None)
            else:
                secrets[name] = value
    if mode == McpAuthType.NONE:
        key = None
    if key and (len(key.encode()) > 8192 or any(ord(c) < 33 or ord(c) > 126 for c in key)):
        raise ValueError("MCP 密钥须为可打印 ASCII 且不超过 8192 字节")
    candidate = encrypt_credentials(key, secrets)
    resolve_auth_material(config, candidate, require_key=False)
    old_key, old_secrets = decrypt_credentials(previous_secret)
    return previous_secret if key == old_key and secrets == old_secrets else candidate


def prepare_connection_payload(
    data: dict,
    previous: McpConnection | None = None,
    *,
    fields_set: set[str] | None = None,
) -> tuple[dict, str | None]:
    if data.get("transport", McpTransport.STREAMABLE_HTTP) != McpTransport.STREAMABLE_HTTP:
        raise ValueError("仅支持 Streamable HTTP MCP 连接")
    url = data.get("url") if data.get("url") is not None else (previous.config.get("url") if previous is not None else None)
    if not isinstance(url, str) or not url:
        raise ValueError("HTTP 连接必须提供有效的 MCP URL")
    stateful = bool(data["stateful"]) if data.get("stateful") is not None else bool(previous.config.get("stateful", False) if previous else False)
    same_transport = previous is not None and previous.config.get("transport") == McpTransport.STREAMABLE_HTTP
    old_config = dict(previous.config) if same_transport else {}
    if old_config and "auth_type" not in old_config:
        old_key, _ = decrypt_credentials(previous.encrypted_credentials)
        old_config["auth_type"] = McpAuthType.BEARER if old_key else McpAuthType.NONE
    config = {
        "transport": McpTransport.STREAMABLE_HTTP,
        "url": url,
        "stateful": stateful,
        **_build_auth_config(data, old_config),
    }
    secret = _build_http_credentials(
        data,
        config,
        previous.encrypted_credentials if same_transport else None,
        previous.config if same_transport else None,
        fields_set=fields_set,
    )
    _, secret_headers = decrypt_credentials(secret)
    if secret_headers:
        config["sensitive_header_names"] = sorted(secret_headers)
    return config, secret


def connection_output(item: McpConnection, *, tools: list[dict] | None = None) -> dict:
    token, secret_headers = decrypt_credentials(item.encrypted_credentials)
    http = item.config.get("transport") == McpTransport.STREAMABLE_HTTP
    payload = {
        "id": item.id,
        "owner_id": item.owner_id,
        "can_edit": True,
        "name": item.name,
        "version": item.version,
        "enabled": item.enabled,
        "stateful": bool(item.config.get("stateful", False)),
        "approval_mode": item.approval_mode,
        "transport": item.config.get("transport"),
        "auth_type": item.config.get("auth_type", McpAuthType.BEARER if http and token else McpAuthType.NONE),
        "api_key_header": item.config.get("api_key_header"),
        "header_names": sorted((item.config.get("headers") or {}).keys()),
        "sensitive_header_names": sorted(secret_headers) if http else [],
        "has_auth_key": bool(token) if http else False,
        "url": item.config.get("url"),
        "has_credentials": bool(item.encrypted_credentials),
        "share_credentials": item.share_credentials,
    }
    if tools is not None:
        payload["tools"] = tools
    return payload


def share_output(share: McpConnectionShare, user: Admin) -> dict:
    return {
        "user_id": user.id,
        "username": user.username,
        "version": share.version,
        "selection_mode": share.selection_mode,
        "allowed_tool_names": list(share.allowed_tool_names or ()),
        "allow_credentials": share.allow_credentials,
    }


async def owned_connection(db: AsyncSession, connection_id: int, owner_id: int, *, lock: bool = False) -> McpConnection:
    query = select(McpConnection).where(
        McpConnection.id == connection_id,
        McpConnection.owner_id == owner_id,
        McpConnection.is_deleted == 0,
    )
    item = await db.scalar(query.with_for_update() if lock else query)
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    return item


async def _grouped_connection_tools(db: AsyncSession, connection_ids: list[int]) -> dict[int, list[dict]]:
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


async def list_owned_connections(db: AsyncSession, actor_id: int) -> list[dict]:
    items = list(
        (
            await db.scalars(
                select(McpConnection)
                .where(McpConnection.owner_id == actor_id, McpConnection.is_deleted == 0)
                .order_by(McpConnection.id.desc())
            )
        ).all()
    )
    tools_map = await _grouped_connection_tools(db, [item.id for item in items])
    return [connection_output(item, tools=tools_map.get(item.id, [])) for item in items]


async def create_owned_connection(db: AsyncSession, actor_id: int, body) -> dict:
    data = body.model_dump(exclude_unset=True)
    data.setdefault("transport", body.transport)
    try:
        config, secret = prepare_connection_payload(data, fields_set=set(body.model_fields_set))
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    item = McpConnection(
        owner_id=actor_id,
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
        audit(db, "mcp_connection.created", actor_id=actor_id, target_id=item.id)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 MCP 连接已存在") from None
    return connection_output(item, tools=[])


async def update_owned_connection(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    body,
    *,
    expected_version: int,
    settings: McpSettings | None = None,
) -> dict:
    item = await owned_connection(db, connection_id, actor_id, lock=True)
    if item.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="MCP 连接版本已变化，请刷新后重试")
    fields_set = set(body.model_fields_set)
    data = body.model_dump(exclude_unset=True)
    data.setdefault("transport", item.config.get("transport", McpTransport.STREAMABLE_HTTP))
    try:
        config, secret = prepare_connection_payload(data, item, fields_set=fields_set)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    new_name = body.name if "name" in fields_set and body.name is not None else item.name
    new_enabled = body.enabled if "enabled" in fields_set and body.enabled is not None else item.enabled
    new_approval_mode = body.approval_mode if "approval_mode" in fields_set and body.approval_mode is not None else item.approval_mode
    new_share_credentials = (
        body.share_credentials if "share_credentials" in fields_set and body.share_credentials is not None else item.share_credentials
    )
    rotated = secret != item.encrypted_credentials
    scope_changed = any(config.get(key) != item.config.get(key) for key in ("auth_type", "api_key_header", "headers"))
    if item.config.get("transport") == McpTransport.STREAMABLE_HTTP and "auth_type" not in item.config:
        old_key, _ = decrypt_credentials(item.encrypted_credentials)
        old_mode = McpAuthType.BEARER if old_key else McpAuthType.NONE
        scope_changed = config.get("auth_type", old_mode) != old_mode or bool(config.get("headers"))
    tightened = not new_enabled or rotated or scope_changed
    shared_revoked = item.share_credentials and not new_share_credentials
    previous = item.version
    try:
        result = await db.execute(
            update(McpConnection)
            .where(McpConnection.id == item.id, McpConnection.version == previous, McpConnection.is_deleted == 0)
            .values(
                name=new_name,
                version=previous + 1,
                config=config,
                encrypted_credentials=secret,
                enabled=new_enabled,
                approval_mode=new_approval_mode,
                share_credentials=new_share_credentials,
            )
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="MCP 连接版本已变化")
        if tightened or shared_revoked:
            await cancel_affected_mcp_runs(db, item, others_only=not tightened)
        await db.refresh(item)
        await cancel_affected_mcp_runs(db, item, only_newly_requiring_approval=True, settings=settings)
        audit(db, "mcp_connection.updated", actor_id=actor_id, target_id=item.id)
        await db.commit()
        await db.refresh(item)
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 MCP 连接已存在") from None
    tools_map = await _grouped_connection_tools(db, [item.id])
    return connection_output(item, tools=tools_map.get(item.id, []))


async def delete_owned_connection(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    *,
    expected_version: int | None = None,
) -> None:
    item = await owned_connection(db, connection_id, actor_id, lock=True)
    if expected_version is not None and item.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="MCP 连接版本已变化，请刷新后重试")
    item.is_deleted = item.id
    item.version += 1
    item.enabled = False
    item.name = f"deleted_{item.id}_{uuid4().hex}"
    await cancel_affected_mcp_runs(db, item)
    audit(db, "mcp_connection.deleted", actor_id=actor_id, target_id=item.id)
    await db.commit()


async def sync_connection_tools(
    db: AsyncSession,
    connection: McpConnection,
    discovered: list[dict],
    *,
    settings: McpSettings | None = None,
) -> dict:
    existing_rows = list(
        (
            await db.scalars(
                select(McpConnectionTool)
                .where(McpConnectionTool.connection_id == connection.id, McpConnectionTool.is_deleted == 0)
                .order_by(McpConnectionTool.id)
            )
        ).all()
    )
    by_name = {row.remote_name: row for row in existing_rows}
    now = shanghai_now(naive=True)
    seen: set[str] = set()
    added = 0
    updated = 0
    tightened_effects: dict[str, str] = {}
    for remote in discovered:
        remote_name = remote["name"]
        seen.add(remote_name)
        annotations = dict(remote.get("annotations") or {})
        read_only = remote.get("read_only")
        if read_only is not None:
            annotations["readOnlyHint"] = read_only
        effect = ToolEffect.READ if read_only is True else ToolEffect.WRITE
        description = (remote.get("description") or "")[:1024]
        input_schema = remote["input_schema"]
        output_schema = remote.get("output_schema")
        row = by_name.get(remote_name)
        if row is None:
            row = McpConnectionTool(
                connection_id=connection.id,
                remote_name=remote_name,
                description=description,
                input_schema=input_schema,
                output_schema=output_schema,
                annotations=annotations,
                effect=effect,
                enabled=True,
                synced_at=now,
                is_deleted=0,
                status=1,
            )
            db.add(row)
            by_name[remote_name] = row
            added += 1
        else:
            if row.effect == ToolEffect.READ and effect == ToolEffect.WRITE:
                tightened_effects[remote_name] = effect
            changed = (
                row.description != description
                or row.input_schema != input_schema
                or row.output_schema != output_schema
                or (row.annotations or {}) != annotations
                or row.effect != effect
                or not row.enabled
            )
            row.description = description
            row.input_schema = input_schema
            row.output_schema = output_schema
            row.annotations = annotations
            row.effect = effect
            row.enabled = True
            row.synced_at = now
            if changed:
                updated += 1
    disabled_names: list[str] = []
    for row in existing_rows:
        if row.remote_name not in seen and row.enabled:
            row.enabled = False
            row.synced_at = now
            disabled_names.append(row.remote_name)
    if disabled_names:
        await cancel_affected_mcp_runs(db, connection, remote_names=disabled_names)
    if tightened_effects:
        await cancel_affected_mcp_runs(
            db,
            connection,
            remote_names=list(tightened_effects),
            only_newly_requiring_approval=True,
            effect_overrides=tightened_effects,
            settings=settings,
        )
    await db.flush()
    active_tools = [serialize_connection_tool(row) for row in sorted(by_name.values(), key=lambda item: item.remote_name) if row.enabled]
    return {
        "connection_id": connection.id,
        "total": len(active_tools),
        "added": added,
        "updated": updated,
        "disabled": len(disabled_names),
        "tools": active_tools,
    }


async def _run_discovery(
    sessions: async_sessionmaker[AsyncSession],
    config: dict,
    encrypted_credentials: str | None,
    actor_id: int,
    *,
    mcp_settings: McpSettings,
    run_settings: RunRuntimeSettings,
) -> list[dict]:
    try:
        async with tool_execution_slot(
            sessions,
            actor_id,
            None,
            ToolLeaseKind.CALL,
            mcp_settings.discovery_timeout_seconds,
            settings=run_settings,
        ):
            return await discover_mcp_tools(config, encrypted_credentials, settings=mcp_settings)
    except ToolCapacityError as exc:
        raise CustomException(status_code=429, custom_code=10005, detail=str(exc)) from exc
    except Exception as exc:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 发现失败，请检查地址、鉴权与网络连通性") from exc


async def discover_owned_connection(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    *,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> list[dict]:
    item = await owned_connection(db, connection_id, actor_id)
    if not item.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接已停用")
    config = dict(item.config)
    credentials = item.encrypted_credentials
    sessions = async_sessionmaker(db.bind, expire_on_commit=False)
    await db.rollback()
    return await _run_discovery(
        sessions,
        config,
        credentials,
        actor_id,
        mcp_settings=mcp_settings or McpSettings(),
        run_settings=run_settings or RunRuntimeSettings(),
    )


async def sync_owned_connection(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    *,
    dry_run: bool = False,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    active_mcp = mcp_settings or McpSettings()
    item = await owned_connection(db, connection_id, actor_id)
    if not item.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接已停用")
    snapshot_version = item.version
    config = dict(item.config)
    credentials = item.encrypted_credentials
    sessions = async_sessionmaker(db.bind, expire_on_commit=False)
    await db.rollback()
    discovered = await _run_discovery(
        sessions,
        config,
        credentials,
        actor_id,
        mcp_settings=active_mcp,
        run_settings=run_settings or RunRuntimeSettings(),
    )
    if dry_run:
        preview_tools = [
            {
                "id": None,
                "connection_id": connection_id,
                "remote_name": remote["name"],
                "description": (remote.get("description") or "")[:1024],
                "input_schema": remote["input_schema"],
                "output_schema": remote.get("output_schema"),
                "annotations": dict(remote.get("annotations") or {}),
                "effect": ToolEffect.READ if remote.get("read_only") is True else ToolEffect.WRITE,
                "enabled": True,
                "synced_at": None,
                "callability": None,
            }
            for remote in discovered
        ]
        return {
            "connection_id": connection_id,
            "dry_run": True,
            "total": len(preview_tools),
            "added": 0,
            "updated": 0,
            "disabled": 0,
            "tools": preview_tools,
        }
    locked = await owned_connection(db, connection_id, actor_id, lock=True)
    if not locked.enabled or locked.version != snapshot_version:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接状态或版本已变化，请刷新后重新同步")
    result = await sync_connection_tools(db, locked, discovered, settings=active_mcp)
    audit(db, "mcp_connection.synced", actor_id=actor_id, target_id=locked.id)
    await db.commit()
    return {**result, "dry_run": False}


async def get_owned_connection_detail(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    *,
    settings: McpSettings | None = None,
) -> dict[str, Any]:
    item = await db.scalar(
        select(McpConnection).where(McpConnection.id == connection_id, McpConnection.is_deleted == 0, McpConnection.status == 1)
    )
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    if item.owner_id == actor_id:
        tools_map = await _grouped_connection_tools(db, [item.id])
        return connection_output(item, tools=tools_map.get(item.id, []))
    share = await connection_share(db, connection_id, actor_id)
    if share is None:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    catalog_rows = list(
        (
            await db.scalars(
                select(McpConnectionTool)
                .where(
                    McpConnectionTool.connection_id == item.id,
                    McpConnectionTool.is_deleted == 0,
                    McpConnectionTool.enabled.is_(True),
                )
                .order_by(McpConnectionTool.remote_name)
            )
        ).all()
    )
    visible_tools = filter_authorized_connection_tools(catalog_rows, is_owner=False, share=share)
    tools = [
        {**serialize_connection_tool(tool), "callability": mcp_tool_callability(item, tool, actor_id, share=share, settings=settings)}
        for tool in visible_tools
    ]
    return {
        "id": item.id,
        "name": item.name,
        "version": item.version,
        "owner_id": item.owner_id,
        "enabled": item.enabled,
        "approval_mode": item.approval_mode,
        "can_edit": False,
        "share_version": share.version,
        "share_selection_mode": share.selection_mode,
        "allow_credentials": can_borrow_connection_credentials(item, share, actor_id),
        "tools": tools,
    }


async def list_mcp_connections_page(
    db: AsyncSession,
    actor_id: int,
    *,
    scope: str = "all",
    include_tools: bool = True,
    page: int = 1,
    page_size: int = 20,
    settings: McpSettings | None = None,
) -> dict[str, Any]:
    if scope not in {"owned", "shared", "all"}:
        raise CustomException(status_code=400, custom_code=10006, detail="scope 仅支持 owned、shared 或 all")
    granted = select(McpConnectionShare.connection_id).where(
        McpConnectionShare.user_id == actor_id,
        McpConnectionShare.is_deleted == 0,
        McpConnectionShare.status == 1,
    )
    conditions = [McpConnection.is_deleted == 0, McpConnection.status == 1]
    if scope == "owned":
        conditions.append(McpConnection.owner_id == actor_id)
    elif scope == "shared":
        conditions.append(McpConnection.owner_id != actor_id)
        conditions.append(McpConnection.id.in_(granted))
    else:
        conditions.append(or_(McpConnection.owner_id == actor_id, McpConnection.id.in_(granted)))

    total = int(await db.scalar(select(func.count(McpConnection.id)).where(*conditions)) or 0)
    connections = list(
        (
            await db.scalars(
                select(McpConnection)
                .where(*conditions)
                .order_by(McpConnection.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    if not connections:
        return {"items": [], "total": total, "page": page, "page_size": page_size}
    conn_ids = [item.id for item in connections]
    non_owned_ids = [item.id for item in connections if item.owner_id != actor_id]
    shares_by_conn: dict[int, McpConnectionShare] = {}
    if non_owned_ids:
        shares = (
            await db.scalars(
                select(McpConnectionShare).where(
                    McpConnectionShare.connection_id.in_(non_owned_ids),
                    McpConnectionShare.user_id == actor_id,
                    McpConnectionShare.is_deleted == 0,
                    McpConnectionShare.status == 1,
                )
            )
        ).all()
        shares_by_conn = {share.connection_id: share for share in shares}
    catalog_by_conn: dict[int, list[McpConnectionTool]] = {}
    if include_tools:
        catalog_rows = (
            await db.scalars(
                select(McpConnectionTool)
                .where(
                    McpConnectionTool.connection_id.in_(conn_ids),
                    McpConnectionTool.is_deleted == 0,
                    McpConnectionTool.enabled.is_(True),
                )
                .order_by(McpConnectionTool.connection_id, McpConnectionTool.remote_name)
            )
        ).all()
        for tool in catalog_rows:
            catalog_by_conn.setdefault(tool.connection_id, []).append(tool)
    items: list[dict[str, Any]] = []
    for item in connections:
        is_owner = item.owner_id == actor_id
        share = None if is_owner else shares_by_conn.get(item.id)
        tools: list[dict[str, Any]] = []
        if include_tools:
            visible_tools = filter_authorized_connection_tools(catalog_by_conn.get(item.id, []), is_owner=is_owner, share=share)
            for tool in visible_tools:
                serialized = serialize_connection_tool(tool)
                serialized["callability"] = mcp_tool_callability(item, tool, actor_id, share=share, settings=settings)
                tools.append(serialized)
        if is_owner:
            items.append(connection_output(item, tools=tools))
        else:
            items.append(
                {
                    "id": item.id,
                    "name": item.name,
                    "version": item.version,
                    "owner_id": item.owner_id,
                    "enabled": item.enabled,
                    "approval_mode": item.approval_mode,
                    "can_edit": False,
                    "share_version": share.version if share is not None else None,
                    "share_selection_mode": share.selection_mode if share is not None else McpSelectionMode.ALL,
                    "allow_credentials": can_borrow_connection_credentials(item, share, actor_id),
                    "tools": tools,
                }
            )
    return {"items": items, "total": total, "page": page, "page_size": page_size}


async def connection_directory(db: AsyncSession, actor_id: int, *, settings: McpSettings | None = None) -> list[dict]:
    granted = select(McpConnectionShare.connection_id).where(
        McpConnectionShare.user_id == actor_id,
        McpConnectionShare.is_deleted == 0,
        McpConnectionShare.status == 1,
    )
    connections = (
        await db.scalars(
            select(McpConnection)
            .where(
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
                or_(McpConnection.owner_id == actor_id, McpConnection.id.in_(granted)),
            )
            .order_by(McpConnection.id.desc())
        )
    ).all()
    if not connections:
        return []
    conn_ids = [item.id for item in connections]
    non_owned_ids = [item.id for item in connections if item.owner_id != actor_id]
    shares_by_conn: dict[int, McpConnectionShare] = {}
    if non_owned_ids:
        shares = (
            await db.scalars(
                select(McpConnectionShare).where(
                    McpConnectionShare.connection_id.in_(non_owned_ids),
                    McpConnectionShare.user_id == actor_id,
                    McpConnectionShare.is_deleted == 0,
                    McpConnectionShare.status == 1,
                )
            )
        ).all()
        shares_by_conn = {share.connection_id: share for share in shares}
    catalog_rows = (
        await db.scalars(
            select(McpConnectionTool)
            .where(
                McpConnectionTool.connection_id.in_(conn_ids),
                McpConnectionTool.is_deleted == 0,
                McpConnectionTool.enabled.is_(True),
            )
            .order_by(McpConnectionTool.connection_id, McpConnectionTool.remote_name)
        )
    ).all()
    catalog_by_conn: dict[int, list[McpConnectionTool]] = {}
    for tool in catalog_rows:
        catalog_by_conn.setdefault(tool.connection_id, []).append(tool)
    result = []
    for item in connections:
        is_owner = item.owner_id == actor_id
        share = None if is_owner else shares_by_conn.get(item.id)
        visible_tools = filter_authorized_connection_tools(catalog_by_conn.get(item.id, []), is_owner=is_owner, share=share)
        allow_creds = can_borrow_connection_credentials(item, share, actor_id)
        tools = []
        for tool in visible_tools:
            serialized = serialize_connection_tool(tool)
            serialized["callability"] = mcp_tool_callability(item, tool, actor_id, share=share, settings=settings)
            tools.append(serialized)
        result.append(
            {
                "id": item.id,
                "name": item.name,
                "version": item.version,
                "owner_id": item.owner_id,
                "enabled": item.enabled,
                "approval_mode": item.approval_mode,
                "can_edit": is_owner,
                "share_version": share.version if share is not None else None,
                "share_selection_mode": share.selection_mode if share is not None else McpSelectionMode.ALL,
                "allow_credentials": allow_creds,
                "tools": tools,
            }
        )
    return result


async def list_connection_shares(db: AsyncSession, connection_id: int, owner_id: int) -> list[dict]:
    await owned_connection(db, connection_id, owner_id)
    rows = await db.execute(
        select(McpConnectionShare, Admin)
        .join(Admin, Admin.id == McpConnectionShare.user_id)
        .where(McpConnectionShare.connection_id == connection_id, McpConnectionShare.is_deleted == 0)
        .order_by(Admin.id)
    )
    return [share_output(share, user) for share, user in rows]


async def save_connection_share(
    db: AsyncSession,
    connection_id: int,
    user_id: int,
    owner_id: int,
    body,
    *,
    expected_version: int,
) -> dict:
    connection = await owned_connection(db, connection_id, owner_id, lock=True)
    user = await db.get(Admin, user_id)
    if user is None or user.id == owner_id or user.is_deleted != 0 or user.status != 1:
        raise CustomException(status_code=404, custom_code=10002, detail="用户不存在或不可共享")
    share = await db.scalar(select(McpConnectionShare).where(McpConnectionShare.connection_id == connection_id, McpConnectionShare.user_id == user_id))
    active = share is not None and share.is_deleted == 0 and share.status == 1
    if expected_version != (share.version if active else 0):
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="连接共享授权已变化，请刷新后重试")
    catalog_names = set(
        (
            await db.scalars(
                select(McpConnectionTool.remote_name).where(
                    McpConnectionTool.connection_id == connection.id,
                    McpConnectionTool.is_deleted == 0,
                    McpConnectionTool.enabled.is_(True),
                )
            )
        ).all()
    )
    allowed_names = sorted(set(body.allowed_tool_names)) if body.selection_mode == McpSelectionMode.SELECTED else []
    unknown = [name for name in allowed_names if name not in catalog_names]
    if unknown:
        raise CustomException(status_code=409, custom_code=10005, detail=f"以下工具不在连接已同步目录中：{', '.join(unknown)}")
    if share is None:
        share = McpConnectionShare(
            connection_id=connection_id,
            user_id=user_id,
            version=1,
            selection_mode=body.selection_mode,
            allowed_tool_names=allowed_names,
            allow_credentials=body.allow_credentials,
            is_deleted=0,
            status=1,
        )
        db.add(share)
    else:
        previous_version = share.version
        tightened_creds = share.allow_credentials and not body.allow_credentials
        if tightened_creds:
            await cancel_affected_mcp_runs(db, connection, user_id=user_id)
        elif body.selection_mode == McpSelectionMode.SELECTED:
            if share.selection_mode == McpSelectionMode.ALL:
                removed = sorted(catalog_names - set(allowed_names))
            else:
                removed = sorted(set(share.allowed_tool_names or ()) - set(allowed_names))
            if removed:
                await cancel_affected_mcp_runs(db, connection, user_id=user_id, remote_names=removed)
        changed = await db.execute(
            update(McpConnectionShare)
            .where(McpConnectionShare.id == share.id, McpConnectionShare.version == previous_version)
            .values(
                version=previous_version + 1,
                selection_mode=body.selection_mode,
                allowed_tool_names=allowed_names,
                allow_credentials=body.allow_credentials,
                is_deleted=0,
                status=1,
            )
            .execution_options(synchronize_session=False)
        )
        if changed.rowcount != 1:
            raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权已变化，请刷新后重试")
        await db.refresh(share)
    audit(db, "mcp_connection.shared", actor_id=owner_id, target_id=user_id, subject=str(connection_id))
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权发生并发变化，请刷新后重试") from None
    return share_output(share, user)


async def revoke_connection_share(db: AsyncSession, connection_id: int, user_id: int, owner_id: int, expected_version: int) -> None:
    connection = await owned_connection(db, connection_id, owner_id, lock=True)
    share = await connection_share(db, connection_id, user_id)
    if share is None or share.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="连接共享授权已变化，请刷新后重试")
    await cancel_affected_mcp_runs(db, connection, user_id=user_id)
    changed = await db.execute(
        update(McpConnectionShare)
        .where(McpConnectionShare.id == share.id, McpConnectionShare.version == expected_version, McpConnectionShare.is_deleted == 0)
        .values(is_deleted=share.id, status=0, version=expected_version + 1)
        .execution_options(synchronize_session=False)
    )
    if changed.rowcount != 1:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="连接共享授权已变化，请刷新后重试")
    audit(db, "mcp_connection.share_revoked", actor_id=owner_id, target_id=user_id, subject=str(connection_id))
    await db.commit()
