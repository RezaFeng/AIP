from collections.abc import Sequence
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_credentials, encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole, Visibility
from app.core.enums.governance import GranteeType, PermissionCode, ResourceType
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import ToolEffect, ToolLeaseKind
from app.core.security import RequestActorContext
from app.core.settings import McpSettings, RunRuntimeSettings
from app.core.tenant import require_current_tenant_id
from app.models.auth import Admin
from app.models.base import shanghai_datetime, shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool, McpUserCredential
from app.schemas.mcp_connection import McpUserBindingStartIn, McpUserSecretUpdateIn
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    compute_share_scopes,
    list_resource_grants,
    load_effective_grants,
    principal_context_from_actor,
    resolve_principal_context,
    revoke_all_grants_for_resource,
    revoke_resource_grant,
    sync_tenant_visibility_grant,
    upsert_resource_grant,
)
from app.services.auth.identity import audit
from app.services.auth.tenants import get_tenant_trusted_4a_passthrough_hosts
from app.services.mcp.client import (
    McpCallerIdentity,
    compute_mcp_schema_hash,
    derive_remote_binding_base_url,
    discover_mcp_tools,
    fetch_remote_user_binding_status,
    initiate_remote_user_binding,
    is_host_in_allowlist,
    normalize_headers,
    normalize_mcp_endpoint_url,
    resolve_auth_material,
    revoke_remote_user_binding,
    validate_header_name,
)
from app.services.mcp.policy import (
    cancel_affected_mcp_runs,
    connection_propagates_user_identity,
    connection_user_binding_mode,
    filter_authorized_connection_tools_by_grants,
    is_per_user_identity_connection,
    mcp_tool_callability,
    user_credential_record,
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
    if previous is not None and old_config and "auth_type" not in old_config:
        old_key, _ = decrypt_credentials(previous.encrypted_credentials)
        old_config["auth_type"] = McpAuthType.BEARER if old_key else McpAuthType.NONE

    provided_fields = fields_set if fields_set is not None else set(data.keys())
    if "user_binding_mode" in provided_fields and data.get("user_binding_mode") is not None:
        raw_binding_mode = data["user_binding_mode"]
    else:
        raw_binding_mode = old_config.get("user_binding_mode", McpUserBindingMode.NONE.value)
    if raw_binding_mode not in McpUserBindingMode:
        raise ValueError("MCP 用户绑定模式无效")
    user_binding_mode = McpUserBindingMode(raw_binding_mode)

    if user_binding_mode in (McpUserBindingMode.PAIRING_CODE, McpUserBindingMode.OAUTH_REDIRECT):
        propagate_user_identity = True
    elif user_binding_mode == McpUserBindingMode.USER_SECRET:
        if "propagate_user_identity" in provided_fields and bool(data.get("propagate_user_identity")):
            raise ValueError("user_secret 模式不能同时启用 propagate_user_identity")
        propagate_user_identity = False
    elif "propagate_user_identity" in provided_fields and data.get("propagate_user_identity") is not None:
        propagate_user_identity = bool(data["propagate_user_identity"])
    else:
        propagate_user_identity = bool(old_config.get("propagate_user_identity", False))

    url = normalize_mcp_endpoint_url(url, user_binding_mode=user_binding_mode)

    config = {
        "transport": McpTransport.STREAMABLE_HTTP,
        "url": url,
        "stateful": stateful,
        "propagate_user_identity": propagate_user_identity,
        "user_binding_mode": user_binding_mode.value,
        **_build_auth_config(data, old_config),
    }
    secret = _build_http_credentials(
        data,
        config,
        previous.encrypted_credentials if same_transport else None,
        previous.config if same_transport else None,
        fields_set=fields_set,
    )
    primary_key, secret_headers = decrypt_credentials(secret)
    if propagate_user_identity:
        if config["auth_type"] not in (McpAuthType.BEARER, McpAuthType.API_KEY):
            raise ValueError("启用调用者身份透传时鉴权方式必须为 bearer 或 api_key")
        if not primary_key:
            raise ValueError("启用调用者身份透传时必须配置连接主密钥")
    if secret_headers:
        config["sensitive_header_names"] = sorted(secret_headers)
    return config, secret


def connection_output(
    item: McpConnection,
    *,
    tools: list[dict] | None = None,
    has_user_credentials: bool = False,
    visibility: str = Visibility.PRIVATE.value,
    share_scope: str = "private",
) -> dict:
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
        "visibility": visibility,
        "share_scope": share_scope,
        "propagate_user_identity": connection_propagates_user_identity(item),
        "user_binding_mode": connection_user_binding_mode(item),
        "has_user_credentials": has_user_credentials,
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


def _non_owner_grant_summary(
    item: McpConnection,
    grants: Sequence[Any],
    actor_id: int,
    *,
    has_user_credentials: bool,
) -> tuple[int | None, str, bool]:
    user_grant = next(
        (g for g in grants if getattr(g, "grantee_type", None) == GranteeType.USER.value and str(getattr(g, "grantee_id", "")) == str(actor_id)),
        None,
    )
    share_version = int(user_grant.version) if user_grant is not None else None
    if user_grant is not None:
        selection_mode = str((user_grant.policy_payload or {}).get("selection_mode") or McpSelectionMode.ALL)
    else:
        selection_mode = McpSelectionMode.ALL
    if is_per_user_identity_connection(item) or not item.encrypted_credentials or item.share_credentials or has_user_credentials:
        allow_creds = True
    else:
        allow_creds = any(bool((getattr(g, "policy_payload", None) or {}).get("allow_credentials", False)) for g in grants)
    return share_version, selection_mode, allow_creds


def _non_owner_connection_output(
    item: McpConnection,
    *,
    grants: Sequence[Any],
    actor_id: int,
    tools: list[dict[str, Any]],
    has_user_credentials: bool = False,
    visibility: str = Visibility.PRIVATE.value,
    share_scope: str = "private",
) -> dict[str, Any]:
    share_version, selection_mode, allow_creds = _non_owner_grant_summary(
        item,
        grants,
        actor_id,
        has_user_credentials=has_user_credentials,
    )
    return {
        "id": item.id,
        "name": item.name,
        "version": item.version,
        "owner_id": item.owner_id,
        "enabled": item.enabled,
        "approval_mode": item.approval_mode,
        "visibility": visibility,
        "share_scope": share_scope,
        "propagate_user_identity": connection_propagates_user_identity(item),
        "user_binding_mode": connection_user_binding_mode(item),
        "has_user_credentials": has_user_credentials,
        "can_edit": False,
        "share_version": share_version,
        "share_selection_mode": selection_mode,
        "allow_credentials": allow_creds,
        "tools": tools,
    }


async def _user_credential_conn_ids(db: AsyncSession, actor_id: int, connection_ids: list[int]) -> set[int]:
    if not connection_ids:
        return set()
    rows = (
        await db.scalars(
            select(McpUserCredential.connection_id).where(
                McpUserCredential.connection_id.in_(connection_ids),
                McpUserCredential.user_id == actor_id,
                McpUserCredential.is_deleted == 0,
                McpUserCredential.status == 1,
                McpUserCredential.encrypted_user_credentials.is_not(None),
            )
        )
    ).all()
    return set(rows)


async def _resolve_ctx(
    db: AsyncSession,
    actor_id: int,
    actor: RequestActorContext | None = None,
) -> GrantPrincipalContext:
    if actor is not None:
        return principal_context_from_actor(actor)
    return await resolve_principal_context(
        db,
        tenant_id=require_current_tenant_id(),
        user_id=actor_id,
    )


async def _ensure_public_name_unique(db: AsyncSession, name: str, *, exclude_id: int | None = None) -> None:
    current_tid = require_current_tenant_id()
    query = select(McpConnection.id).where(
        McpConnection.tenant_id == current_tid,
        McpConnection.name == name,
        McpConnection.is_deleted == 0,
        McpConnection.status == 1,
    )
    if exclude_id is not None:
        query = query.where(McpConnection.id != exclude_id)
    candidate_ids = list((await db.scalars(query)).all())
    if not candidate_ids:
        return
    scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=candidate_ids)
    if any(vis == Visibility.PUBLIC.value for vis, _scope in scopes.values()):
        raise CustomException(status_code=409, custom_code=10005, detail="同名公开 MCP 连接已存在")


async def _require_privileged_config(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor: RequestActorContext | None,
    actor_role: str,
    visibility: str,
    config: dict[str, Any],
) -> None:
    binding_mode = config.get("user_binding_mode")
    if binding_mode == McpUserBindingMode.UPSTREAM_4A_TOKEN.value:
        allowed_4a = (
            (actor.is_platform_admin or actor.has_permission(PermissionCode.MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH))
            if actor is not None
            else str(actor_role) == UserRole.ADMIN.value
        )
        if not allowed_4a:
            raise CustomException(
                status_code=403,
                custom_code=10003,
                error_code="FORBIDDEN",
                detail="缺少配置 MCP 上游 4A 令牌透传（upstream_4a_token）的权限",
            )
        allowlist = await get_tenant_trusted_4a_passthrough_hosts(db, tenant_id)
        target_url = str(config.get("url") or "")
        if not is_host_in_allowlist(target_url, allowlist):
            raise CustomException(
                status_code=403,
                custom_code=10003,
                error_code="UNTRUSTED_4A_PASSTHROUGH_HOST",
                detail="目标 MCP 服务主机不在当前租户可信 4A 令牌透传白名单中",
            )
    needs_identity_perm = bool(config.get("propagate_user_identity", False)) or binding_mode in (
        McpUserBindingMode.PAIRING_CODE.value,
        McpUserBindingMode.OAUTH_REDIRECT.value,
    )
    if needs_identity_perm:
        allowed = (
            actor.has_permission(PermissionCode.MCP_CONFIGURE_IDENTITY_PASSTHROUGH)
            if actor is not None
            else str(actor_role) == UserRole.ADMIN.value
        )
        if not allowed:
            raise CustomException(status_code=403, custom_code=10003, detail="缺少配置 MCP 调用者身份透传或远端个人绑定的权限")
    if visibility == Visibility.PUBLIC.value:
        allowed_public = (
            actor.has_permission(PermissionCode.MCP_GRANT)
            if actor is not None
            else str(actor_role) == UserRole.ADMIN.value
        )
        if not allowed_public:
            raise CustomException(status_code=403, custom_code=10003, detail="仅管理员或具备公开授权权限的用户可配置公开连接")


def share_output(grant: Any, user: Admin) -> dict:
    payload = grant.policy_payload or {}
    return {
        "user_id": user.id,
        "username": user.username,
        "version": int(grant.version),
        "selection_mode": str(payload.get("selection_mode") or McpSelectionMode.ALL),
        "allowed_tool_names": list(payload.get("allowed_tool_names") or ()),
        "allow_credentials": bool(payload.get("allow_credentials", False)),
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
    conn_ids = [item.id for item in items]
    tools_map = await _grouped_connection_tools(db, conn_ids)
    user_cred_ids = await _user_credential_conn_ids(db, actor_id, conn_ids)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=conn_ids)
    return [
        connection_output(
            item,
            tools=tools_map.get(item.id, []),
            has_user_credentials=(item.id in user_cred_ids),
            visibility=scopes.get(item.id, (Visibility.PRIVATE.value, "private"))[0],
            share_scope=scopes.get(item.id, (Visibility.PRIVATE.value, "private"))[1],
        )
        for item in items
    ]


async def create_owned_connection(
    db: AsyncSession,
    actor_id: int,
    body,
    *,
    actor_role: str = UserRole.USER,
    actor: RequestActorContext | None = None,
) -> dict:
    data = body.model_dump(exclude_unset=True)
    data.setdefault("transport", body.transport)
    try:
        config, secret = prepare_connection_payload(data, fields_set=set(body.model_fields_set))
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    effective_visibility = str(body.visibility)
    current_tid = actor.tenant_id if actor is not None else require_current_tenant_id()
    await _require_privileged_config(
        db,
        tenant_id=current_tid,
        actor=actor,
        actor_role=actor_role,
        visibility=effective_visibility,
        config=config,
    )
    is_per_user = bool(config.get("propagate_user_identity", False)) or (
        config.get("user_binding_mode", McpUserBindingMode.NONE.value) != McpUserBindingMode.NONE.value
    )
    effective_share_credentials = False if is_per_user else bool(body.share_credentials)
    if effective_visibility == Visibility.PUBLIC.value:
        await _ensure_public_name_unique(db, body.name)
        if not is_per_user and secret is not None and not effective_share_credentials:
            raise CustomException(
                status_code=400,
                custom_code=10005,
                detail="公开静态凭据连接必须开启 share_credentials，或启用调用者身份透传 / 个人绑定",
            )
    item = McpConnection(
        owner_id=actor_id,
        name=body.name,
        version=1,
        config=config,
        encrypted_credentials=secret,
        enabled=body.enabled,
        approval_mode=body.approval_mode,
        share_credentials=effective_share_credentials,
    )
    db.add(item)
    try:
        await db.flush()
        if effective_visibility == Visibility.PUBLIC.value:
            tenant_id = actor.tenant_id if actor is not None else require_current_tenant_id()
            if actor is not None:
                await sync_tenant_visibility_grant(
                    db,
                    tenant_id=tenant_id,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=item.id,
                    visibility=effective_visibility,
                    actor=actor,
                    policy_payload={
                        "selection_mode": McpSelectionMode.ALL,
                        "allowed_tool_names": [],
                        "allow_credentials": effective_share_credentials,
                    },
                )
            else:
                await upsert_resource_grant(
                    db,
                    tenant_id=tenant_id,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=item.id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id=str(tenant_id),
                    policy_payload={
                        "selection_mode": McpSelectionMode.ALL,
                        "allowed_tool_names": [],
                        "allow_credentials": effective_share_credentials,
                    },
                    granted_by_user_id=actor_id,
                    skip_validators=True,
                )
        audit(db, "mcp_connection.created", actor_id=actor_id, target_id=item.id)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 MCP 连接已存在") from None
    scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=[item.id])
    vis, share_scope = scopes.get(item.id, (Visibility.PRIVATE.value, "private"))
    return connection_output(item, tools=[], has_user_credentials=False, visibility=vis, share_scope=share_scope)


async def update_owned_connection(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    body,
    *,
    expected_version: int,
    settings: McpSettings | None = None,
    actor_role: str = UserRole.USER,
    actor: RequestActorContext | None = None,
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
    old_scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=[item.id])
    old_visibility = old_scopes.get(item.id, (Visibility.PRIVATE.value, "private"))[0]
    effective_visibility = str(body.visibility) if "visibility" in fields_set and body.visibility is not None else old_visibility
    current_tid = actor.tenant_id if actor is not None else item.tenant_id
    await _require_privileged_config(
        db,
        tenant_id=current_tid,
        actor=actor,
        actor_role=actor_role,
        visibility=effective_visibility,
        config=config,
    )
    is_per_user = bool(config.get("propagate_user_identity", False)) or (
        config.get("user_binding_mode", McpUserBindingMode.NONE.value) != McpUserBindingMode.NONE.value
    )
    new_share_credentials = (
        body.share_credentials if "share_credentials" in fields_set and body.share_credentials is not None else item.share_credentials
    )
    if is_per_user:
        new_share_credentials = False
    if effective_visibility == Visibility.PUBLIC.value:
        await _ensure_public_name_unique(db, new_name, exclude_id=item.id)
        if not is_per_user and secret is not None and not new_share_credentials:
            raise CustomException(
                status_code=400,
                custom_code=10005,
                detail="公开静态凭据连接必须开启 share_credentials，或启用调用者身份透传 / 个人绑定",
            )
    rotated = secret != item.encrypted_credentials
    scope_changed = any(config.get(key) != item.config.get(key) for key in ("auth_type", "api_key_header", "headers"))
    if item.config.get("transport") == McpTransport.STREAMABLE_HTTP and "auth_type" not in item.config:
        old_key, _ = decrypt_credentials(item.encrypted_credentials)
        old_mode = McpAuthType.BEARER if old_key else McpAuthType.NONE
        scope_changed = config.get("auth_type", old_mode) != old_mode or bool(config.get("headers"))
    visibility_downgraded = old_visibility == Visibility.PUBLIC.value and effective_visibility != Visibility.PUBLIC.value
    binding_changed = any(
        config.get(key) != item.config.get(key)
        for key in ("url", "propagate_user_identity", "user_binding_mode")
    )
    tightened = not new_enabled or rotated or scope_changed or visibility_downgraded or binding_changed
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
        if "visibility" in fields_set or (effective_visibility == Visibility.PUBLIC.value and new_share_credentials != item.share_credentials):
            tenant_id = actor.tenant_id if actor is not None else item.tenant_id
            policy_payload = {
                "selection_mode": McpSelectionMode.ALL,
                "allowed_tool_names": [],
                "allow_credentials": new_share_credentials,
            }
            if actor is not None:
                await sync_tenant_visibility_grant(
                    db,
                    tenant_id=tenant_id,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=item.id,
                    visibility=effective_visibility,
                    actor=actor,
                    policy_payload=policy_payload,
                )
            elif effective_visibility == Visibility.PUBLIC.value:
                await upsert_resource_grant(
                    db,
                    tenant_id=tenant_id,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=item.id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id=str(tenant_id),
                    policy_payload=policy_payload,
                    granted_by_user_id=actor_id,
                    skip_validators=True,
                )
            else:
                await revoke_resource_grant(
                    db,
                    resource_type=ResourceType.MCP_CONNECTION,
                    resource_id=item.id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id=str(tenant_id),
                    actor_id=actor_id,
                )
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
    user_cred_ids = await _user_credential_conn_ids(db, actor_id, [item.id])
    new_scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=[item.id])
    vis, share_scope = new_scopes.get(item.id, (Visibility.PRIVATE.value, "private"))
    return connection_output(
        item,
        tools=tools_map.get(item.id, []),
        has_user_credentials=(item.id in user_cred_ids),
        visibility=vis,
        share_scope=share_scope,
    )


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
    await revoke_all_grants_for_resource(db, resource_type=ResourceType.MCP_CONNECTION, resource_id=item.id)
    await db.execute(
        update(McpUserCredential)
        .where(McpUserCredential.connection_id == item.id, McpUserCredential.is_deleted == 0)
        .values(is_deleted=McpUserCredential.id, status=0)
    )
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
        input_schema_hash = compute_mcp_schema_hash(input_schema)
        output_schema = remote.get("output_schema")
        row = by_name.get(remote_name)
        if row is None:
            row = McpConnectionTool(
                connection_id=connection.id,
                remote_name=remote_name,
                description=description,
                input_schema=input_schema,
                input_schema_hash=input_schema_hash,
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
            row.input_schema_hash = input_schema_hash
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
    config: dict,
    encrypted_credentials: str | None,
    actor_id: int,
    *,
    mcp_settings: McpSettings,
    run_settings: RunRuntimeSettings,
) -> list[dict]:
    try:
        async with tool_execution_slot(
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
    await db.rollback()
    return await _run_discovery(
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
    await db.rollback()
    discovered = await _run_discovery(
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
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    item = await db.scalar(
        select(McpConnection).where(McpConnection.id == connection_id, McpConnection.is_deleted == 0, McpConnection.status == 1)
    )
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    user_cred_ids = await _user_credential_conn_ids(db, actor_id, [item.id])
    has_user_creds = item.id in user_cred_ids
    scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=[item.id])
    vis, share_scope = scopes.get(item.id, (Visibility.PRIVATE.value, "private"))
    if item.owner_id == actor_id:
        tools_map = await _grouped_connection_tools(db, [item.id])
        return connection_output(
            item,
            tools=tools_map.get(item.id, []),
            has_user_credentials=has_user_creds,
            visibility=vis,
            share_scope=share_scope,
        )
    ctx = await _resolve_ctx(db, actor_id, actor)
    grants = await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, [item.id])
    if not grants:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    has_direct_user_grant = any(
        getattr(g, "grantee_type", None) == GranteeType.USER.value and str(getattr(g, "grantee_id", "")) == str(actor_id)
        for g in grants
    )
    if not has_direct_user_grant and not item.enabled:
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
    visible_pairs = filter_authorized_connection_tools_by_grants(
        catalog_rows,
        connection=item,
        actor_id=actor_id,
        grants=grants,
        has_user_secret=has_user_creds,
    )
    tools = [
        {
            **serialize_connection_tool(tool),
            "callability": mcp_tool_callability(item, tool, actor_id, grant_decision=decision, settings=settings),
        }
        for tool, decision in visible_pairs
    ]
    return _non_owner_connection_output(
        item,
        grants=grants,
        actor_id=actor_id,
        tools=tools,
        has_user_credentials=has_user_creds,
        visibility=vis,
        share_scope=share_scope,
    )


async def list_mcp_connections_page(
    db: AsyncSession,
    actor_id: int,
    *,
    scope: str = "all",
    include_tools: bool = True,
    page: int = 1,
    page_size: int = 20,
    settings: McpSettings | None = None,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    if scope not in {"owned", "shared", "public", "bindable", "all"}:
        raise CustomException(status_code=400, custom_code=10006, detail="scope 仅支持 owned、shared、public、bindable 或 all")
    ctx = await _resolve_ctx(db, actor_id, actor)
    granted_subq = authorized_resource_ids_subquery(ctx, ResourceType.MCP_CONNECTION)
    accessible = or_(McpConnection.owner_id == actor_id, McpConnection.id.in_(granted_subq))
    conditions = [McpConnection.is_deleted == 0, McpConnection.status == 1]
    if scope == "owned":
        conditions.append(McpConnection.owner_id == actor_id)
    elif scope == "shared":
        conditions.append(McpConnection.owner_id != actor_id)
        conditions.append(McpConnection.id.in_(granted_subq))
    elif scope == "public":
        conditions.append(accessible)
    elif scope == "bindable":
        conditions.append(accessible)
        conditions.append(
            func.coalesce(McpConnection.config["user_binding_mode"].as_string(), McpUserBindingMode.NONE.value)
            != McpUserBindingMode.NONE.value
        )
    else:
        conditions.append(accessible)

    if scope in ("public", "shared"):
        all_candidates = list(
            (
                await db.scalars(
                    select(McpConnection)
                    .where(*conditions)
                    .order_by(McpConnection.id.desc())
                )
            ).all()
        )
        cand_scopes = await compute_share_scopes(
            db,
            resource_type=ResourceType.MCP_CONNECTION,
            resource_ids=[c.id for c in all_candidates],
        )
        if scope == "public":
            filtered = [
                c
                for c in all_candidates
                if cand_scopes.get(c.id, (Visibility.PRIVATE.value, "private"))[0] == Visibility.PUBLIC.value
                and (c.enabled or c.owner_id == actor_id)
            ]
        else:
            filtered = [
                c
                for c in all_candidates
                if cand_scopes.get(c.id, (Visibility.PRIVATE.value, "private"))[0] != Visibility.PUBLIC.value
            ]
        total = len(filtered)
        connections = filtered[(page - 1) * page_size : page * page_size]
        scopes = cand_scopes
    else:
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
        scopes = await compute_share_scopes(
            db,
            resource_type=ResourceType.MCP_CONNECTION,
            resource_ids=[item.id for item in connections],
        )
    if not connections:
        return {"items": [], "total": total, "page": page, "page_size": page_size}
    conn_ids = [item.id for item in connections]
    non_owned_ids = [item.id for item in connections if item.owner_id != actor_id]
    grants_by_conn: dict[int, list[Any]] = {}
    if non_owned_ids:
        effective_grants = await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, non_owned_ids)
        for grant in effective_grants:
            grants_by_conn.setdefault(int(grant.resource_id), []).append(grant)
    user_cred_ids = await _user_credential_conn_ids(db, actor_id, conn_ids)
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
        conn_grants = [] if is_owner else grants_by_conn.get(item.id, [])
        has_user_creds = item.id in user_cred_ids
        vis, share_scope = scopes.get(item.id, (Visibility.PRIVATE.value, "private"))
        tools: list[dict[str, Any]] = []
        if include_tools:
            visible_pairs = filter_authorized_connection_tools_by_grants(
                catalog_by_conn.get(item.id, []),
                connection=item,
                actor_id=actor_id,
                grants=conn_grants,
                has_user_secret=has_user_creds,
            )
            for tool, decision in visible_pairs:
                serialized = serialize_connection_tool(tool)
                serialized["callability"] = mcp_tool_callability(item, tool, actor_id, grant_decision=decision, settings=settings)
                tools.append(serialized)
        if is_owner:
            items.append(
                connection_output(
                    item,
                    tools=tools,
                    has_user_credentials=has_user_creds,
                    visibility=vis,
                    share_scope=share_scope,
                )
            )
        else:
            items.append(
                _non_owner_connection_output(
                    item,
                    grants=conn_grants,
                    actor_id=actor_id,
                    tools=tools,
                    has_user_credentials=has_user_creds,
                    visibility=vis,
                    share_scope=share_scope,
                )
            )
    return {"items": items, "total": total, "page": page, "page_size": page_size}


async def connection_directory(
    db: AsyncSession,
    actor_id: int,
    *,
    settings: McpSettings | None = None,
    actor: RequestActorContext | None = None,
) -> list[dict]:
    ctx = await _resolve_ctx(db, actor_id, actor)
    granted_subq = authorized_resource_ids_subquery(ctx, ResourceType.MCP_CONNECTION)
    connections = (
        await db.scalars(
            select(McpConnection)
            .where(
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
                or_(McpConnection.owner_id == actor_id, McpConnection.id.in_(granted_subq)),
            )
            .order_by(McpConnection.id.desc())
        )
    ).all()
    if not connections:
        return []
    conn_ids = [item.id for item in connections]
    non_owned_ids = [item.id for item in connections if item.owner_id != actor_id]
    grants_by_conn: dict[int, list[Any]] = {}
    if non_owned_ids:
        effective_grants = await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, non_owned_ids)
        for grant in effective_grants:
            grants_by_conn.setdefault(int(grant.resource_id), []).append(grant)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=conn_ids)
    user_cred_ids = await _user_credential_conn_ids(db, actor_id, conn_ids)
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
        conn_grants = [] if is_owner else grants_by_conn.get(item.id, [])
        has_user_creds = item.id in user_cred_ids
        vis, share_scope = scopes.get(item.id, (Visibility.PRIVATE.value, "private"))
        visible_pairs = filter_authorized_connection_tools_by_grants(
            catalog_by_conn.get(item.id, []),
            connection=item,
            actor_id=actor_id,
            grants=conn_grants,
            has_user_secret=has_user_creds,
        )
        share_version, selection_mode, allow_creds = (
            (None, McpSelectionMode.ALL, True)
            if is_owner
            else _non_owner_grant_summary(item, conn_grants, actor_id, has_user_credentials=has_user_creds)
        )
        tools = []
        for tool, decision in visible_pairs:
            serialized = serialize_connection_tool(tool)
            serialized["callability"] = mcp_tool_callability(item, tool, actor_id, grant_decision=decision, settings=settings)
            tools.append(serialized)
        result.append(
            {
                "id": item.id,
                "name": item.name,
                "version": item.version,
                "owner_id": item.owner_id,
                "enabled": item.enabled,
                "approval_mode": item.approval_mode,
                "visibility": vis,
                "share_scope": share_scope,
                "propagate_user_identity": connection_propagates_user_identity(item),
                "user_binding_mode": connection_user_binding_mode(item),
                "has_user_credentials": has_user_creds,
                "can_edit": is_owner,
                "share_version": share_version,
                "share_selection_mode": selection_mode,
                "allow_credentials": allow_creds,
                "tools": tools,
            }
        )
    return result


async def list_connection_shares(db: AsyncSession, connection_id: int, owner_id: int) -> list[dict]:
    await owned_connection(db, connection_id, owner_id)
    grants = await list_resource_grants(
        db,
        resource_type=ResourceType.MCP_CONNECTION,
        resource_id=connection_id,
        grantee_type=GranteeType.USER,
    )
    user_ids = [int(g.grantee_id) for g in grants if str(g.grantee_id).isdecimal()]
    if not user_ids:
        return []
    users = (
        await db.scalars(select(Admin).where(Admin.id.in_(user_ids), Admin.is_deleted == 0).order_by(Admin.id))
    ).all()
    users_by_id = {u.id: u for u in users}
    items = [
        (int(g.grantee_id), share_output(g, users_by_id[int(g.grantee_id)]))
        for g in grants
        if str(g.grantee_id).isdecimal() and int(g.grantee_id) in users_by_id
    ]
    items.sort(key=lambda pair: pair[0])
    return [row for _uid, row in items]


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
    existing_grants = await list_resource_grants(
        db,
        resource_type=ResourceType.MCP_CONNECTION,
        resource_id=connection_id,
        grantee_type=GranteeType.USER,
    )
    existing = next((g for g in existing_grants if str(g.grantee_id) == str(user_id)), None)
    if expected_version != (int(existing.version) if existing is not None else 0):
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
    if existing is not None:
        old_payload = existing.policy_payload or {}
        old_allow_creds = bool(old_payload.get("allow_credentials", False))
        old_mode = str(old_payload.get("selection_mode") or McpSelectionMode.ALL)
        old_allowed = set(old_payload.get("allowed_tool_names") or ())
        if old_allow_creds and not body.allow_credentials:
            await cancel_affected_mcp_runs(db, connection, user_id=user_id)
        elif body.selection_mode == McpSelectionMode.SELECTED:
            removed = sorted((catalog_names if old_mode == McpSelectionMode.ALL else old_allowed) - set(allowed_names))
            if removed:
                await cancel_affected_mcp_runs(db, connection, user_id=user_id, remote_names=removed)
    grant = await upsert_resource_grant(
        db,
        tenant_id=connection.tenant_id,
        resource_type=ResourceType.MCP_CONNECTION,
        resource_id=connection_id,
        grantee_type=GranteeType.USER,
        grantee_id=str(user_id),
        policy_payload={
            "selection_mode": str(body.selection_mode),
            "allowed_tool_names": allowed_names,
            "allow_credentials": bool(body.allow_credentials),
        },
        granted_by_user_id=owner_id,
        expected_version=expected_version if existing is not None else None,
        skip_validators=True,
    )
    audit(db, "mcp_connection.shared", actor_id=owner_id, target_id=user_id, subject=str(connection_id))
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权发生并发变化，请刷新后重试") from None
    return share_output(grant, user)


async def revoke_connection_share(db: AsyncSession, connection_id: int, user_id: int, owner_id: int, expected_version: int) -> None:
    connection = await owned_connection(db, connection_id, owner_id, lock=True)
    existing_grants = await list_resource_grants(
        db,
        resource_type=ResourceType.MCP_CONNECTION,
        resource_id=connection_id,
        grantee_type=GranteeType.USER,
    )
    existing = next((g for g in existing_grants if str(g.grantee_id) == str(user_id)), None)
    if existing is None or int(existing.version) != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="连接共享授权已变化，请刷新后重试")
    await cancel_affected_mcp_runs(db, connection, user_id=user_id)
    revoked = await revoke_resource_grant(
        db,
        grant_id=existing.id,
        expected_version=expected_version,
        actor_id=owner_id,
    )
    if not revoked:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="连接共享授权已变化，请刷新后重试")
    audit(db, "mcp_connection.share_revoked", actor_id=owner_id, target_id=user_id, subject=str(connection_id))
    await db.commit()


async def _load_accessible_connection(
    db: AsyncSession,
    connection_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> McpConnection:
    item = await db.scalar(
        select(McpConnection).where(McpConnection.id == connection_id, McpConnection.is_deleted == 0, McpConnection.status == 1)
    )
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    if item.owner_id != actor_id:
        ctx = await _resolve_ctx(db, actor_id, actor)
        grants = await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, [item.id])
        if not grants:
            raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
        has_direct_user_grant = any(
            getattr(g, "grantee_type", None) == GranteeType.USER.value and str(getattr(g, "grantee_id", "")) == str(actor_id)
            for g in grants
        )
        if not has_direct_user_grant and not item.enabled:
            raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    return item


def _build_remote_binding_headers(
    config: dict[str, Any],
    encrypted_credentials: str | None,
    *,
    connection_id: int,
    actor: Admin | RequestActorContext,
) -> dict[str, str]:
    if isinstance(actor, RequestActorContext):
        identity = McpCallerIdentity(
            user_id=actor.user_id,
            username=actor.user.username or "",
            connection_id=connection_id,
            tenant_id=actor.tenant_id,
            tenant_slug=actor.tenant_slug or "",
            employee_no=actor.employee_no or "",
            org_code=actor.primary_org_code or "",
        )
    else:
        identity = McpCallerIdentity(
            user_id=actor.id,
            username=actor.username or "",
            connection_id=connection_id,
        )
    try:
        auth = resolve_auth_material(
            config,
            encrypted_credentials,
            caller_identity=identity,
            require_key=True,
        )
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    return auth.request_headers


async def get_connection_user_binding_status(
    db: AsyncSession,
    connection_id: int,
    actor: Admin | RequestActorContext,
    *,
    settings: McpSettings | None = None,
) -> dict[str, Any]:
    actor_ctx = actor if isinstance(actor, RequestActorContext) else None
    actor_id = actor.user_id if isinstance(actor, RequestActorContext) else actor.id
    item = await _load_accessible_connection(db, connection_id, actor_id, actor=actor_ctx)
    mode = McpUserBindingMode(connection_user_binding_mode(item))
    if mode == McpUserBindingMode.NONE:
        return {
            "connection_id": item.id,
            "mode": mode,
            "bound": True,
            "online": None,
            "account_label": None,
            "expires_at": None,
            "has_user_credentials": False,
            "sensitive_header_names": [],
        }
    if mode == McpUserBindingMode.USER_SECRET:
        record = await user_credential_record(db, item.id, actor_id)
        user_key, user_secret_headers = decrypt_credentials(record.encrypted_user_credentials if record is not None else None)
        has_creds = bool(record is not None and record.encrypted_user_credentials)
        auth_type = (item.config or {}).get("auth_type", McpAuthType.NONE)
        bound = bool(user_key) if auth_type != McpAuthType.NONE else has_creds
        return {
            "connection_id": item.id,
            "mode": mode,
            "bound": bound,
            "online": None,
            "account_label": None,
            "expires_at": None,
            "has_user_credentials": has_creds,
            "sensitive_header_names": sorted(user_secret_headers),
        }
    config = dict(item.config or {})
    binding_url = derive_remote_binding_base_url(str(config.get("url") or ""))
    encrypted_credentials = item.encrypted_credentials
    request_headers = _build_remote_binding_headers(
        config,
        encrypted_credentials,
        connection_id=connection_id,
        actor=actor,
    )
    await db.rollback()
    timeout = float((settings or McpSettings()).connect_timeout_seconds)
    try:
        remote = await fetch_remote_user_binding_status(binding_url, request_headers, timeout_seconds=timeout)
    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
        raise CustomException(status_code=502, custom_code=10005, detail="查询远端个人绑定状态失败") from exc
    return {
        "connection_id": connection_id,
        "mode": mode,
        "bound": bool(remote.get("bound", False)),
        "online": remote.get("online"),
        "account_label": remote.get("account_label"),
        "expires_at": remote.get("expires_at"),
        "has_user_credentials": False,
        "sensitive_header_names": [],
    }


async def start_connection_user_binding(
    db: AsyncSession,
    connection_id: int,
    actor: Admin | RequestActorContext,
    body: McpUserBindingStartIn | None = None,
    *,
    settings: McpSettings | None = None,
) -> dict[str, Any]:
    actor_ctx = actor if isinstance(actor, RequestActorContext) else None
    actor_id = actor.user_id if isinstance(actor, RequestActorContext) else actor.id
    item = await _load_accessible_connection(db, connection_id, actor_id, actor=actor_ctx)
    if not item.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接已停用")
    mode = McpUserBindingMode(connection_user_binding_mode(item))
    if mode not in (McpUserBindingMode.PAIRING_CODE, McpUserBindingMode.OAUTH_REDIRECT):
        raise CustomException(status_code=400, custom_code=10005, detail="当前连接模式不支持发起远端个人绑定")
    config = dict(item.config or {})
    binding_url = derive_remote_binding_base_url(str(config.get("url") or ""))
    encrypted_credentials = item.encrypted_credentials
    request_headers = _build_remote_binding_headers(
        config,
        encrypted_credentials,
        connection_id=connection_id,
        actor=actor,
    )
    await db.rollback()
    timeout = float((settings or McpSettings()).connect_timeout_seconds)
    redirect_uri = body.redirect_uri if body is not None else None
    try:
        remote = await initiate_remote_user_binding(
            binding_url,
            mode,
            request_headers,
            redirect_uri=redirect_uri,
            timeout_seconds=timeout,
        )
    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
        raise CustomException(status_code=502, custom_code=10005, detail="发起远端个人绑定失败") from exc
    raw_expires_in = remote.get("expires_in")
    expires_in = raw_expires_in if isinstance(raw_expires_in, int) and not isinstance(raw_expires_in, bool) else None
    return {
        "connection_id": connection_id,
        "mode": mode,
        "pairing_code": str(remote["pairing_code"]) if remote.get("pairing_code") is not None else None,
        "authorize_url": str(remote["authorize_url"]) if remote.get("authorize_url") is not None else None,
        "ws_url": str(remote["ws_url"]) if remote.get("ws_url") is not None else None,
        "state": str(remote["state"]) if remote.get("state") is not None else None,
        "expires_in": expires_in,
        "expires_at": str(remote["expires_at"]) if remote.get("expires_at") is not None else None,
        "instruction": str(remote["instruction"]) if remote.get("instruction") is not None else None,
    }


async def save_connection_user_secret(
    db: AsyncSession,
    connection_id: int,
    actor: Admin | RequestActorContext,
    body: McpUserSecretUpdateIn,
) -> dict[str, Any]:
    actor_ctx = actor if isinstance(actor, RequestActorContext) else None
    actor_id = actor.user_id if isinstance(actor, RequestActorContext) else actor.id
    item = await _load_accessible_connection(db, connection_id, actor_id, actor=actor_ctx)
    mode = McpUserBindingMode(connection_user_binding_mode(item))
    if mode != McpUserBindingMode.USER_SECRET:
        raise CustomException(status_code=400, custom_code=10005, detail="仅 user_secret 模式连接支持保存个人凭据")
    record = await db.scalar(
        select(McpUserCredential).where(
            McpUserCredential.connection_id == connection_id,
            McpUserCredential.user_id == actor_id,
            McpUserCredential.is_deleted == 0,
        )
    )
    previous_secret = (
        record.encrypted_user_credentials
        if (record is not None and record.status == 1)
        else None
    )
    key, secrets = decrypt_credentials(previous_secret)
    auth_type = (item.config or {}).get("auth_type", McpAuthType.NONE)
    fields_set = set(body.model_fields_set)
    incoming: str | None = None
    clear_primary_key = False
    try:
        if "secret" in fields_set:
            if body.secret is None:
                clear_primary_key = True
            else:
                if auth_type == McpAuthType.NONE:
                    raise ValueError("鉴权方式为 none 时不能提供密钥")
                incoming = body.secret
        if "sensitive_headers" in fields_set and body.sensitive_headers is None:
            secrets = {}
            changes: dict[str, str | None] = {}
        else:
            changes = normalize_headers(body.sensitive_headers or {}, removal=True)
        if body.clear_credentials:
            if incoming or any(value is not None for value in changes.values()):
                raise ValueError("清除凭据与替换凭据不能同时提交")
            key, secrets = None, {}
        else:
            if clear_primary_key:
                key = None
            if incoming:
                key = incoming
            for name, value in changes.items():
                if value is None:
                    secrets.pop(name, None)
                else:
                    secrets[name] = value
        if auth_type == McpAuthType.NONE:
            key = None
        if key and (len(key.encode()) > 8192 or any(ord(c) < 33 or ord(c) > 126 for c in key)):
            raise ValueError("MCP 密钥须为可打印 ASCII 且不超过 8192 字节")
        candidate = encrypt_credentials(key, secrets)
        resolve_auth_material(
            item.config,
            item.encrypted_credentials,
            user_encrypted_credentials=candidate,
            require_key=False,
        )
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc

    if record is None:
        if candidate is not None:
            db.add(
                McpUserCredential(
                    tenant_id=item.tenant_id,
                    connection_id=connection_id,
                    user_id=actor_id,
                    encrypted_user_credentials=candidate,
                    version=1,
                    is_deleted=0,
                    status=1,
                )
            )
    else:
        record.encrypted_user_credentials = candidate
        record.version += 1
        if candidate is None:
            record.is_deleted = record.id
            record.status = 0
        else:
            record.status = 1

    await cancel_affected_mcp_runs(db, item, user_id=actor_id)
    audit(db, "mcp_connection.user_secret_updated", actor_id=actor_id, target_id=item.id)
    await db.commit()
    has_creds = candidate is not None
    bound = bool(key) if auth_type != McpAuthType.NONE else has_creds
    return {
        "connection_id": item.id,
        "mode": mode,
        "bound": bound,
        "online": None,
        "account_label": None,
        "expires_at": None,
        "has_user_credentials": has_creds,
        "sensitive_header_names": sorted(secrets),
    }


async def unbind_connection_user(
    db: AsyncSession,
    connection_id: int,
    actor: Admin | RequestActorContext,
    *,
    settings: McpSettings | None = None,
) -> dict[str, Any]:
    actor_ctx = actor if isinstance(actor, RequestActorContext) else None
    actor_id = actor.user_id if isinstance(actor, RequestActorContext) else actor.id
    item = await _load_accessible_connection(db, connection_id, actor_id, actor=actor_ctx)
    mode = McpUserBindingMode(connection_user_binding_mode(item))
    if mode == McpUserBindingMode.NONE:
        raise CustomException(status_code=400, custom_code=10005, detail="当前连接未启用个人绑定")
    if mode == McpUserBindingMode.USER_SECRET:
        record = await user_credential_record(db, item.id, actor_id)
        if record is not None:
            record.encrypted_user_credentials = None
            record.is_deleted = record.id
            record.status = 0
            record.version += 1
        await cancel_affected_mcp_runs(db, item, user_id=actor_id)
        audit(db, "mcp_connection.user_unbound", actor_id=actor_id, target_id=item.id)
        await db.commit()
        return {
            "connection_id": item.id,
            "mode": mode,
            "unbound": True,
        }
    config = dict(item.config or {})
    binding_url = derive_remote_binding_base_url(str(config.get("url") or ""))
    encrypted_credentials = item.encrypted_credentials
    request_headers = _build_remote_binding_headers(
        config,
        encrypted_credentials,
        connection_id=connection_id,
        actor=actor,
    )
    await db.rollback()
    timeout = float((settings or McpSettings()).connect_timeout_seconds)
    try:
        unbound = await revoke_remote_user_binding(binding_url, request_headers, timeout_seconds=timeout)
    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
        raise CustomException(status_code=502, custom_code=10005, detail="解除远端个人绑定失败") from exc
    refreshed = await db.scalar(
        select(McpConnection).where(McpConnection.id == connection_id, McpConnection.is_deleted == 0, McpConnection.status == 1)
    )
    if refreshed is not None:
        await cancel_affected_mcp_runs(db, refreshed, user_id=actor_id)
    audit(db, "mcp_connection.user_unbound", actor_id=actor_id, target_id=connection_id)
    await db.commit()
    return {
        "connection_id": connection_id,
        "mode": mode,
        "unbound": bool(unbound),
    }
