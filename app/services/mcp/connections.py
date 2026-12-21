from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_credentials, encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole, Visibility
from app.core.enums.governance import (
    ApprovalTicketKind, ApprovalTicketState, AssetOwnerScope, AssetPublishStatus, GranteeType, PermissionCode, ResourceType)
from app.core.enums.mcp import McpAuthType as _AT, McpSelectionMode, McpTransport, McpUserBindingMode as _BM
from app.core.enums.tool import ToolEffect, ToolLeaseKind
from app.core.security import RequestActorContext
from app.core.settings import McpSettings, RunRuntimeSettings
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.auth import Admin
from app.models.base import shanghai_datetime, shanghai_now
from app.models.mcp import McpConnection as _MC, McpConnectionTool as _MCT, McpUserCredential as _MUC
from app.schemas.mcp_connection import McpUserBindingStartIn, McpUserSecretUpdateIn
from app.services.auth.approvals import list_approval_tickets
from app.services.auth.grants import (
    GrantPrincipalContext, authorized_resource_ids_subquery, compute_share_scopes, load_effective_grants,
    principal_context_from_actor, resolve_principal_context, revoke_all_grants_for_resource)
from app.services.auth.identity import audit
from app.services.auth.tenants import get_tenant_trusted_4a_passthrough_hosts
from app.services.mcp.client import (
    McpCallerIdentity, compute_mcp_schema_hash, derive_remote_binding_base_url, discover_mcp_tools,
    fetch_remote_user_binding_status, initiate_remote_user_binding, is_host_in_allowlist, normalize_headers,
    normalize_mcp_endpoint_url, resolve_auth_material, revoke_remote_user_binding, validate_header_name)
from app.services.mcp.policy import (
    cancel_affected_mcp_runs, connection_propagates_user_identity, connection_user_binding_mode,
    filter_authorized_connection_tools_by_grants as _filter_tools, filter_layered_mcp_grants, is_mcp_connection_published,
    is_per_user_identity_connection as _is_pu, load_enabled_catalog_tools, mcp_tool_callability,
    project_mcp_connection_for_consumer, user_credential_record)
from app.services.tools.definitions import ToolCapacityError, tool_execution_slot

def _err(status: int, detail: str, *, code: int = 10005, error_code: str | None = None) -> CustomException:
    return CustomException(status_code=status, custom_code=code, error_code=error_code, detail=detail)
def _cfg_is_per_user(cfg: dict[str, Any]) -> bool:
    return bool(cfg.get("propagate_user_identity", False)) or cfg.get("user_binding_mode", _BM.NONE.value) != _BM.NONE.value
def _plat_scope(is_plat: bool, reason: str) -> Any:
    return system_cross_tenant_scope(reason) if is_plat else nullcontext()
def _tid(actor: RequestActorContext | None, item: _MC | None = None) -> int:
    return actor.tenant_id if actor is not None else ((item.tenant_id if item is not None else None) or require_current_tenant_id())
def serialize_connection_tool(item: _MCT) -> dict[str, Any]:
    synced = shanghai_datetime(item.synced_at)
    return {
        "id": item.id, "connection_id": item.connection_id, "remote_name": item.remote_name, "description": item.description,
        "input_schema": item.input_schema, "output_schema": item.output_schema, "annotations": item.annotations or {},
        "effect": item.effect, "enabled": item.enabled, "synced_at": synced.isoformat() if synced is not None else None}

def _merge_secret_material(
    prev_secret: str | None, *, auth_type: Any, fields: set[str], raw_secret: str | None,
    sec_hdrs_null: bool, sec_hdrs: dict[str, Any] | None, clear_all: bool = False, reset_primary: bool = False,
) -> tuple[str | None, dict[str, str], str | None]:
    incoming, clear_primary = None, ("secret" in fields and raw_secret is None)
    if "secret" in fields and raw_secret is not None:
        if auth_type == _AT.NONE:
            raise ValueError("鉴权方式为 none 时不能提供密钥")
        incoming = raw_secret
    key, secrets = decrypt_credentials(prev_secret)
    changes: dict[str, str | None] = {} if sec_hdrs_null else normalize_headers(sec_hdrs or {}, removal=True)
    secrets = {} if sec_hdrs_null else secrets
    if clear_all:
        if incoming or any(v is not None for v in changes.values()):
            raise ValueError("清除凭据与替换凭据不能同时提交")
        key, secrets = None, {}
    else:
        key = incoming or (None if (reset_primary or clear_primary) else key)
        for name, val in changes.items():
            secrets.pop(name, None) if val is None else secrets.__setitem__(name, val)
    key = None if auth_type == _AT.NONE else key
    if key and (len(key.encode()) > 8192 or any(ord(c) < 33 or ord(c) > 126 for c in key)):
        raise ValueError("MCP 密钥须为可打印 ASCII 且不超过 8192 字节")
    return key, secrets, encrypt_credentials(key, secrets)
def prepare_connection_payload(data: dict, previous: _MC | None = None, *, fields_set: set[str] | None = None) -> tuple[dict, str | None]:
    if data.get("transport", McpTransport.STREAMABLE_HTTP) != McpTransport.STREAMABLE_HTTP:
        raise ValueError("仅支持 Streamable HTTP MCP 连接")
    if not isinstance(url := (data.get("url") if data.get("url") is not None else (previous.config.get("url") if previous else None)), str) or not url:
        raise ValueError("HTTP 连接必须提供有效的 MCP URL")
    same_tr = previous is not None and previous.config.get("transport") == McpTransport.STREAMABLE_HTTP
    old_cfg, prev_sec = (dict(previous.config) if same_tr else {}), (previous.encrypted_credentials if same_tr else None)
    prev_key, prev_secrets = decrypt_credentials(prev_sec)
    old_mode, provided = old_cfg.get("auth_type", _AT.BEARER if prev_key else _AT.NONE), (fields_set if fields_set is not None else set(data.keys()))
    bm_in = "user_binding_mode" in provided and data.get("user_binding_mode") is not None
    if (raw_bm := data["user_binding_mode"] if bm_in else old_cfg.get("user_binding_mode", _BM.NONE.value)) not in _BM:
        raise ValueError("MCP 用户绑定模式无效")
    bm = _BM(raw_bm)
    if bm == _BM.USER_SECRET and "propagate_user_identity" in provided and bool(data.get("propagate_user_identity")):
        raise ValueError("user_secret 模式不能同时启用 propagate_user_identity")
    p_in = "propagate_user_identity" in provided and data.get("propagate_user_identity") is not None
    old_p = bool(data["propagate_user_identity"]) if p_in else bool(old_cfg.get("propagate_user_identity", False))
    propagate = True if bm in (_BM.PAIRING_CODE, _BM.OAUTH_REDIRECT) else (False if bm == _BM.USER_SECRET else old_p)
    if (auth_mode := data.get("auth_type") or old_mode) not in _AT:
        raise ValueError("MCP 鉴权方式无效")
    key_hdr = validate_header_name(data.get("api_key_header") or old_cfg.get("api_key_header") or "X-API-Key") if auth_mode == _AT.API_KEY else None
    raw_h = data.get("headers")
    hdrs = {k: v for k, v in normalize_headers(raw_h).items() if v is not None} if raw_h is not None else dict(old_cfg.get("headers") or {})
    if auth_mode == _AT.API_KEY and key_hdr in hdrs:
        raise ValueError("MCP API Key Header 与自定义 Header 冲突")
    config: dict[str, Any] = {
        "transport": McpTransport.STREAMABLE_HTTP, "url": normalize_mcp_endpoint_url(url, user_binding_mode=bm),
        "stateful": bool(data["stateful"]) if data.get("stateful") is not None else bool(previous.config.get("stateful", False) if previous else False),
        "propagate_user_identity": propagate, "user_binding_mode": bm.value, "auth_type": auth_mode, "api_key_header": key_hdr, "headers": hdrs}
    key, sec_hdrs, cand = _merge_secret_material(
        prev_sec, auth_type=auth_mode, fields=provided, raw_secret=data.get("secret"),
        sec_hdrs_null=("sensitive_headers" in provided and data.get("sensitive_headers") is None),
        sec_hdrs=data.get("sensitive_headers"), reset_primary=(auth_mode != old_mode))
    resolve_auth_material(config, cand, require_key=False)
    secret = prev_sec if key == prev_key and sec_hdrs == prev_secrets else cand
    if propagate and auth_mode not in (_AT.BEARER, _AT.API_KEY):
        raise ValueError("启用调用者身份透传时鉴权方式必须为 bearer 或 api_key")
    if propagate and not key:
        raise ValueError("启用调用者身份透传时必须配置连接主密钥")
    if sec_hdrs:
        config["sensitive_header_names"] = sorted(sec_hdrs)
    return config, secret

def _parse_payload(data: dict, previous: _MC | None = None, *, fields_set: set[str] | None = None) -> tuple[dict, str | None]:
    try:
        return prepare_connection_payload(data, previous, fields_set=fields_set)
    except ValueError as exc:
        raise _err(400, str(exc)) from exc
async def _pending_mcp_ticket_ids(db: AsyncSession, actor: RequestActorContext | None) -> dict[int, str]:
    if actor is None:
        return {}
    can_all = actor.is_platform_admin or any(
        actor.has_permission(p) for p in (PermissionCode.AUDIT_READ, PermissionCode.TENANT_MANAGE, PermissionCode.APPROVAL_REVIEW))
    tickets, _ = await list_approval_tickets(
        db, actor=actor, scope=("all" if can_all else "mine"), state=ApprovalTicketState.PENDING,
        ticket_kind=ApprovalTicketKind.MCP_PUBLISH, page=1, page_size=200)
    out: dict[int, str] = {}
    for t in tickets:
        if t.resource_id is not None:
            out.setdefault(int(t.resource_id), t.id)
    return out
async def _serialize_entries(
    db: AsyncSession, entries: list[tuple[_MC, _MC, list[Any]]], actor_id: int, *,
    scopes: dict[int, tuple[str, str]] | None = None, include_tools: bool = True, owner_callability: bool = True,
    settings: McpSettings | None = None, actor: RequestActorContext | None = None, load_meta: bool = True,
) -> list[dict[str, Any]]:
    if not entries:
        return []
    ids = [r.id for r, _, _ in entries]
    sc_map = scopes if scopes is not None else await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=ids)
    pending_map = await _pending_mcp_ticket_ids(db, actor) if load_meta else {}
    ucred_q = select(_MUC.connection_id).where(
        _MUC.connection_id.in_(ids), _MUC.user_id == actor_id, _MUC.is_deleted == 0, _MUC.status == 1, _MUC.encrypted_user_credentials.is_not(None))
    ucred_ids = set((await db.scalars(ucred_q)).all()) if load_meta else set()
    cat_map = await load_enabled_catalog_tools(db, ids) if (load_meta and include_tools) else {}
    aid_s, out = str(actor_id), []
    for raw, proj, grants in entries:
        is_owner, has_c = raw.owner_id == actor_id, raw.id in ucred_ids
        item, (vis, sscope) = (raw if is_owner else proj), sc_map.get(raw.id, (Visibility.PRIVATE.value, "private"))
        pub_ver = int(raw.published_version) if raw.published_version is not None else None
        can_edit = bool(actor.is_platform_admin) if (raw.tenant_id is None and actor is not None) else is_owner
        can_grant = bool(actor is not None and (actor.is_platform_admin or actor.has_permission(PermissionCode.MCP_GRANT)))
        can_pub, has_unpub = (can_edit or can_grant), (bool(pub_ver is not None and int(raw.version) != pub_ver) if (is_owner or can_edit) else False)
        vis_pending = pending_map.get(raw.id) if (is_owner or can_pub) else None
        pstatus = (
            AssetPublishStatus.PENDING_APPROVAL if vis_pending is not None else AssetPublishStatus.DRAFT if pub_ver is None
            else AssetPublishStatus.PUBLISHED_WITH_DRAFT if has_unpub else AssetPublishStatus.PUBLISHED)
        tools: list[dict[str, Any]] = (
            [] if not (load_meta and include_tools)
            else [serialize_connection_tool(t) for t in cat_map.get(raw.id, ())] if (is_owner and not owner_callability)
            else [
                {**serialize_connection_tool(t), "callability": mcp_tool_callability(proj, t, actor_id, grant_decision=d, settings=settings)}
                for t, d in _filter_tools(cat_map.get(raw.id, []), connection=proj, actor_id=actor_id, grants=grants, has_user_secret=has_c)])
        row_out: dict[str, Any] = {
            "id": item.id, "name": item.name, "version": item.version, "owner_id": item.owner_id,
            "owner_scope": (AssetOwnerScope.PLATFORM if raw.tenant_id is None else AssetOwnerScope.TENANT).value,
            "publish_status": pstatus.value, "published_version": pub_ver, "has_unpublished_changes": has_unpub,
            "pending_ticket_id": vis_pending, "can_edit": can_edit, "can_publish": can_pub, "can_grant": can_grant,
            "enabled": item.enabled, "approval_mode": item.approval_mode, "visibility": vis, "share_scope": sscope,
            "propagate_user_identity": connection_propagates_user_identity(item), "user_binding_mode": connection_user_binding_mode(item),
            "has_user_credentials": has_c, "share_credentials": item.share_credentials, "tools": tools}
        if is_owner:
            tok, sec_h = decrypt_credentials(item.encrypted_credentials)
            cfg, http = item.config, (item.config.get("transport") == McpTransport.STREAMABLE_HTTP)
            row_out.update(
                stateful=bool(cfg.get("stateful", False)), transport=cfg.get("transport"), api_key_header=cfg.get("api_key_header"),
                auth_type=cfg.get("auth_type", _AT.BEARER if http and tok else _AT.NONE), header_names=sorted((cfg.get("headers") or {}).keys()),
                sensitive_header_names=(sorted(sec_h) if http else []), has_auth_key=(bool(tok) if http else False),
                url=cfg.get("url"), has_credentials=bool(item.encrypted_credentials))
        else:
            ug = next((g for g in grants if getattr(g, "grantee_type", None) == GranteeType.USER.value and str(getattr(g, "grantee_id", "")) == aid_s), None)
            allow_c = (
                True if (_is_pu(item) or not item.encrypted_credentials or item.share_credentials or has_c)
                else any(bool((getattr(g, "policy_payload", None) or {}).get("allow_credentials", False)) for g in grants))
            sel = str((ug.policy_payload or {}).get("selection_mode") or McpSelectionMode.ALL) if ug is not None else McpSelectionMode.ALL
            row_out.update(share_version=(int(ug.version) if ug is not None else None), share_selection_mode=sel, allow_credentials=allow_c)
        out.append(row_out)
    return out

async def _resolve_ctx(db: AsyncSession, actor_id: int, actor: RequestActorContext | None = None) -> GrantPrincipalContext:
    if actor is not None:
        return principal_context_from_actor(actor)
    return await resolve_principal_context(db, tenant_id=require_current_tenant_id(), user_id=actor_id)
async def _require_privileged_config(
    db: AsyncSession, *, tenant_id: int, actor: RequestActorContext | None, actor_role: str, config: dict[str, Any]
) -> None:
    bm = config.get("user_binding_mode")
    if bm == _BM.UPSTREAM_4A_TOKEN.value:
        ok = (
            actor.is_platform_admin or actor.has_permission(PermissionCode.MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH)
            if actor is not None else str(actor_role) == UserRole.ADMIN.value)
        if not ok:
            raise _err(403, "缺少配置 MCP 上游 4A 令牌透传（upstream_4a_token）的权限", code=10003, error_code="FORBIDDEN")
        if not is_host_in_allowlist(str(config.get("url") or ""), await get_tenant_trusted_4a_passthrough_hosts(db, tenant_id)):
            raise _err(403, "目标 MCP 服务主机不在当前租户可信 4A 令牌透传白名单中", code=10003, error_code="UNTRUSTED_4A_PASSTHROUGH_HOST")
    if bool(config.get("propagate_user_identity", False)) or bm in (_BM.PAIRING_CODE.value, _BM.OAUTH_REDIRECT.value):
        ok = actor.has_permission(PermissionCode.MCP_CONFIGURE_IDENTITY_PASSTHROUGH) if actor is not None else str(actor_role) == UserRole.ADMIN.value
        if not ok:
            raise _err(403, "缺少配置 MCP 调用者身份透传或远端个人绑定的权限", code=10003)
async def owned_connection(db: AsyncSession, connection_id: int, owner_id: int, *, lock: bool = False, actor: RequestActorContext | None = None) -> _MC:
    q = select(_MC).where(_MC.id == connection_id, _MC.owner_id == owner_id, _MC.is_deleted == 0)
    if (item := await db.scalar(q.with_for_update() if lock else q)) is None:
        raise _err(404, "MCP 连接不存在", code=10002)
    if item.tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可修改、同步或删除平台级 MCP 连接")
    return item
async def create_owned_connection(
    db: AsyncSession, actor_id: int, body, *, actor_role: str = UserRole.USER, actor: RequestActorContext | None = None
) -> dict:
    is_plat = getattr(body, "scope", AssetOwnerScope.TENANT) == AssetOwnerScope.PLATFORM
    if is_plat and (actor is None or not actor.is_platform_admin):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可创建平台级 MCP 连接")
    payload = {**body.model_dump(exclude_unset=True, exclude={"scope"}), "transport": body.transport}
    config, secret = _parse_payload(payload, fields_set=set(body.model_fields_set))
    tid = _tid(actor)
    await _require_privileged_config(db, tenant_id=tid, actor=actor, actor_role=actor_role, config=config)
    item = _MC(
        tenant_id=(None if is_plat else tid), owner_id=actor_id, name=body.name, version=1, config=config, encrypted_credentials=secret,
        enabled=body.enabled, approval_mode=body.approval_mode, share_credentials=(False if _cfg_is_per_user(config) else bool(body.share_credentials)))
    try:
        with _plat_scope(is_plat, "create_platform_mcp_connection"):
            db.add(item)
            await db.flush()
            audit(db, "mcp_connection.created", actor_id=actor_id, target_id=item.id, tenant_id=tid)
            await db.commit()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "同名 MCP 连接已存在") from None
    return (await _serialize_entries(db, [(item, item, [])], actor_id, actor=actor, load_meta=False))[0]
async def update_owned_connection(
    db: AsyncSession, connection_id: int, actor_id: int, body, *, expected_version: int,
    settings: McpSettings | None = None, actor_role: str = UserRole.USER, actor: RequestActorContext | None = None,
) -> dict:
    item = await owned_connection(db, connection_id, actor_id, lock=True, actor=actor)
    if item.version != expected_version:
        raise _err(412, "MCP 连接版本已变化，请刷新后重试", error_code="ETAG_MISMATCH")
    fset, data = set(body.model_fields_set), {**body.model_dump(exclude_unset=True)}
    data.setdefault("transport", item.config.get("transport", McpTransport.STREAMABLE_HTTP))
    config, secret = _parse_payload(data, item, fields_set=fset)
    def _f(name: str) -> Any:
        return getattr(body, name) if name in fset and getattr(body, name) is not None else getattr(item, name)
    tid, new_enabled = _tid(actor, item), _f("enabled")
    await _require_privileged_config(db, tenant_id=tid, actor=actor, actor_role=actor_role, config=config)
    new_share = False if _cfg_is_per_user(config) else _f("share_credentials")
    scope_chg = any(config.get(k) != item.config.get(k) for k in ("auth_type", "api_key_header", "headers"))
    if item.config.get("transport") == McpTransport.STREAMABLE_HTTP and "auth_type" not in item.config:
        om = _AT.BEARER if decrypt_credentials(item.encrypted_credentials)[0] else _AT.NONE
        scope_chg = config.get("auth_type", om) != om or bool(config.get("headers"))
    tightened = not new_enabled or secret != item.encrypted_credentials or scope_chg or any(
        config.get(k) != item.config.get(k) for k in ("url", "propagate_user_identity", "user_binding_mode"))
    prev_ver, has_pub = item.version, is_mcp_connection_published(item)
    try:
        with _plat_scope(item.tenant_id is None, "update_platform_mcp_connection"):
            q = update(_MC).where(_MC.id == item.id, _MC.version == prev_ver, _MC.is_deleted == 0).values(
                name=_f("name"), version=prev_ver + 1, config=config, encrypted_credentials=secret,
                enabled=new_enabled, approval_mode=_f("approval_mode"), share_credentials=new_share).execution_options(synchronize_session=False)
            if (await db.execute(q)).rowcount != 1:
                raise _err(412, "MCP 连接版本已变化", error_code="ETAG_MISMATCH")
            if item.enabled and not new_enabled:
                await cancel_affected_mcp_runs(db, item)
            elif tightened or (item.share_credentials and not new_share):
                await cancel_affected_mcp_runs(db, item, user_id=(actor_id if has_pub else None), others_only=(False if has_pub else not tightened))
            await db.refresh(item)
            await cancel_affected_mcp_runs(db, item, user_id=(actor_id if has_pub else None), only_newly_requiring_approval=True, settings=settings)
            audit(db, "mcp_connection.updated", actor_id=actor_id, target_id=item.id, tenant_id=tid)
            await db.commit()
            await db.refresh(item)
    except IntegrityError:
        await db.rollback()
        raise _err(409, "同名 MCP 连接已存在") from None
    return (await _serialize_entries(db, [(item, item, [])], actor_id, owner_callability=False, actor=actor))[0]
async def delete_owned_connection(
    db: AsyncSession, connection_id: int, actor_id: int, *, expected_version: int | None = None, actor: RequestActorContext | None = None
) -> None:
    item = await owned_connection(db, connection_id, actor_id, lock=True, actor=actor)
    if expected_version is not None and item.version != expected_version:
        raise _err(412, "MCP 连接版本已变化，请刷新后重试", error_code="ETAG_MISMATCH")
    with _plat_scope(item.tenant_id is None, "delete_platform_mcp_connection"):
        item.is_deleted, item.version, item.enabled, item.name = item.id, item.version + 1, False, f"deleted_{item.id}_{uuid4().hex}"
        item.published_version = item.published_snapshot = item.published_encrypted_credentials = None
        await revoke_all_grants_for_resource(db, resource_type=ResourceType.MCP_CONNECTION, resource_id=item.id)
        await db.execute(update(_MUC).where(_MUC.connection_id == item.id, _MUC.is_deleted == 0).values(is_deleted=_MUC.id, status=0))
        await cancel_affected_mcp_runs(db, item)
        audit(db, "mcp_connection.deleted", actor_id=actor_id, target_id=item.id, tenant_id=_tid(actor, item))
        await db.commit()

def _parse_discovered_tool(rem: dict[str, Any]) -> tuple[str, str, ToolEffect, dict[str, Any], Any, Any]:
    ro = rem.get("read_only")
    anns = {**dict(rem.get("annotations") or {}), **({"readOnlyHint": ro} if ro is not None else {})}
    eff = ToolEffect.READ if ro is True else ToolEffect.WRITE
    return rem["name"], (rem.get("description") or "")[:1024], eff, anns, rem["input_schema"], rem.get("output_schema")
async def sync_owned_connection(
    db: AsyncSession, connection_id: int, actor_id: int, *, dry_run: bool = False,
    mcp_settings: McpSettings | None = None, run_settings: RunRuntimeSettings | None = None, actor: RequestActorContext | None = None,
) -> dict:
    active_mcp, active_run = mcp_settings or McpSettings(), run_settings or RunRuntimeSettings()
    item = await owned_connection(db, connection_id, actor_id, actor=actor)
    if not item.enabled:
        raise _err(409, "MCP 连接已停用")
    snap_ver, cfg, creds, tid = item.version, dict(item.config), item.encrypted_credentials, _tid(actor, item)
    await db.rollback()
    try:
        async with tool_execution_slot(actor_id, None, ToolLeaseKind.CALL, active_mcp.discovery_timeout_seconds, settings=active_run):
            discovered = await discover_mcp_tools(cfg, creds, settings=active_mcp)
    except ToolCapacityError as exc:
        raise _err(429, str(exc)) from exc
    except Exception as exc:
        raise _err(409, "MCP 发现失败，请检查地址、鉴权与网络连通性") from exc
    if dry_run:
        preview = [
            {"id": None, "connection_id": connection_id, "remote_name": rn, "description": desc, "input_schema": inp, "output_schema": outp,
             "annotations": dict(r.get("annotations") or {}), "effect": eff, "enabled": True, "synced_at": None, "callability": None}
            for r in discovered for rn, desc, eff, _, inp, outp in [_parse_discovered_tool(r)]]
        return {"connection_id": connection_id, "dry_run": True, "total": len(preview), "added": 0, "updated": 0, "disabled": 0, "tools": preview}
    locked = await owned_connection(db, connection_id, actor_id, lock=True, actor=actor)
    if not locked.enabled or locked.version != snap_ver:
        raise _err(409, "MCP 连接状态或版本已变化，请刷新后重新同步")
    with _plat_scope(locked.tenant_id is None, "sync_platform_mcp_connection"):
        existing = list((await db.scalars(select(_MCT).where(_MCT.connection_id == locked.id, _MCT.is_deleted == 0).order_by(_MCT.id))).all())
        by_name, now, seen, added, updated, tightened = {r.remote_name: r for r in existing}, shanghai_now(naive=True), set(), 0, 0, {}
        for rem in discovered:
            rname, desc, eff, anns, inp, outp = _parse_discovered_tool(rem)
            seen.add(rname)
            h = compute_mcp_schema_hash(inp)
            if (row := by_name.get(rname)) is None:
                row = _MCT(
                    tenant_id=locked.tenant_id, connection_id=locked.id, remote_name=rname, description=desc, input_schema=inp,
                    input_schema_hash=h, output_schema=outp, annotations=anns, effect=eff, enabled=True, synced_at=now, is_deleted=0, status=1)
                db.add(row)
                by_name[rname], added = row, added + 1
            else:
                if row.effect == ToolEffect.READ and eff == ToolEffect.WRITE:
                    tightened[rname] = eff
                cur_t = (row.description, row.input_schema, row.output_schema, row.annotations or {}, row.effect, row.enabled)
                updated += int(cur_t != (desc, inp, outp, anns, eff, True))
                row.description, row.input_schema, row.input_schema_hash, row.output_schema = desc, inp, h, outp
                row.annotations, row.effect, row.enabled, row.synced_at = anns, eff, True, now
        disabled = []
        for r in existing:
            if r.remote_name not in seen and r.enabled:
                r.enabled, r.synced_at = False, now
                disabled.append(r.remote_name)
        if disabled:
            await cancel_affected_mcp_runs(db, locked, remote_names=disabled)
        if tightened:
            await cancel_affected_mcp_runs(
                db, locked, remote_names=list(tightened), only_newly_requiring_approval=True, effect_overrides=tightened, settings=active_mcp)
        await db.flush()
        audit(db, "mcp_connection.synced", actor_id=actor_id, target_id=locked.id, tenant_id=tid)
        await db.commit()
    active = [serialize_connection_tool(r) for r in sorted(by_name.values(), key=lambda x: x.remote_name) if r.enabled]
    return {"connection_id": locked.id, "dry_run": False, "total": len(active), "added": added, "updated": updated, "disabled": len(disabled), "tools": active}

async def _load_visible_connection_entry(
    db: AsyncSession, connection_id: int, actor_id: int, *, actor: RequestActorContext | None = None
) -> tuple[_MC, _MC, list[Any], bool]:
    if (item := await db.scalar(select(_MC).where(_MC.id == connection_id, _MC.is_deleted == 0, _MC.status == 1))) is None:
        raise _err(404, "MCP 连接不存在", code=10002)
    if item.owner_id == actor_id:
        return item, item, [], True
    if is_mcp_connection_published(item):
        ctx = await _resolve_ctx(db, actor_id, actor)
        if grants := await filter_layered_mcp_grants(db, ctx, item, await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, [item.id])):
            proj, aid_s = project_mcp_connection_for_consumer(item, is_owner=False), str(actor_id)
            if proj.enabled or any(getattr(g, "grantee_type", None) == GranteeType.USER.value and str(getattr(g, "grantee_id", "")) == aid_s for g in grants):
                return item, proj, grants, False
    raise _err(404, "MCP 连接不存在", code=10002)
async def get_owned_connection_detail(
    db: AsyncSession, connection_id: int, actor_id: int, *, settings: McpSettings | None = None, actor: RequestActorContext | None = None
) -> dict[str, Any]:
    raw, proj, grants, _ = await _load_visible_connection_entry(db, connection_id, actor_id, actor=actor)
    return (await _serialize_entries(db, [(raw, proj, grants)], actor_id, owner_callability=False, settings=settings, actor=actor))[0]
async def list_mcp_connections_page(
    db: AsyncSession, actor_id: int, *, scope: str = "all", include_tools: bool = True,
    page: int = 1, page_size: int = 20, settings: McpSettings | None = None, actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    if scope not in {"owned", "shared", "public", "bindable", "all"}:
        raise _err(400, "scope 仅支持 owned、shared、public、bindable 或 all", code=10006)
    ctx = await _resolve_ctx(db, actor_id, actor)
    non_own_pub = (
        _MC.id.in_(authorized_resource_ids_subquery(ctx, ResourceType.MCP_CONNECTION))
        & _MC.published_version.is_not(None) & _MC.published_snapshot.is_not(None))
    conds = (
        (_MC.owner_id != actor_id, non_own_pub) if scope == "shared"
        else (_MC.owner_id == actor_id,) if scope == "owned" else (or_(_MC.owner_id == actor_id, non_own_pub),))
    if not (candidates := list((await db.scalars(select(_MC).where(_MC.is_deleted == 0, _MC.status == 1, *conds).order_by(_MC.id.desc()))).all())):
        return {"items": [], "total": 0, "page": page, "page_size": page_size}
    scopes, raw_grants = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=[c.id for c in candidates]), {}
    for g in (await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, no) if (no := [c.id for c in candidates if c.owner_id != actor_id]) else ()):
        raw_grants.setdefault(int(g.resource_id), []).append(g)
    eligible: list[tuple[_MC, _MC, list[Any]]] = []
    for raw in candidates:
        if (is_owner := raw.owner_id == actor_id):
            proj, c_grants = raw, []
        else:
            if not is_mcp_connection_published(raw) or not (c_grants := await filter_layered_mcp_grants(db, ctx, raw, raw_grants.get(raw.id, ()))):
                continue
            proj = project_mcp_connection_for_consumer(raw, is_owner=False)
        vis, _ = scopes.get(raw.id, (Visibility.PRIVATE.value, "private"))
        skip_pub = scope == "public" and (vis != Visibility.PUBLIC.value or (not proj.enabled and not is_owner))
        skip_bind = scope == "bindable" and connection_user_binding_mode(proj) == _BM.NONE.value
        if not (skip_pub or (scope == "shared" and vis == Visibility.PUBLIC.value) or skip_bind):
            eligible.append((raw, proj, c_grants))
    items = await _serialize_entries(
        db, eligible[(page - 1) * page_size : page * page_size], actor_id, scopes=scopes, include_tools=include_tools, settings=settings, actor=actor)
    return {"items": items, "total": len(eligible), "page": page, "page_size": page_size}

async def _load_binding_target(db: AsyncSession, connection_id: int, actor: Admin | RequestActorContext) -> tuple[int, _MC, _BM]:
    act_ctx, act_id = (actor, actor.user_id) if isinstance(actor, RequestActorContext) else (None, actor.id)
    _, item, _, _ = await _load_visible_connection_entry(db, connection_id, act_id, actor=act_ctx)
    return act_id, item, _BM(connection_user_binding_mode(item))
def _binding_status_payload(
    connection_id: int, mode: _BM, *, bound: bool, online: bool | None = None,
    account_label: str | None = None, expires_at: str | None = None, has_user_creds: bool = False, sec_hdr_names: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "connection_id": connection_id, "mode": mode, "bound": bound, "online": online, "account_label": account_label,
        "expires_at": expires_at, "has_user_credentials": has_user_creds, "sensitive_header_names": sec_hdr_names or []}
def _secret_status_payload(item: _MC, mode: _BM, key: str | None, sec_hdrs: dict[str, str], has_c: bool) -> dict[str, Any]:
    bound = bool(key) if (item.config or {}).get("auth_type", _AT.NONE) != _AT.NONE else has_c
    return _binding_status_payload(item.id, mode, bound=bound, has_user_creds=has_c, sec_hdr_names=sorted(sec_hdrs))
async def _call_remote_binding(
    db: AsyncSession, item: _MC, connection_id: int, actor: Admin | RequestActorContext, settings: McpSettings | None,
    fn: Callable[[str, dict[str, str], float], Awaitable[Any]], err_msg: str,
) -> Any:
    cfg = dict(item.config or {})
    identity = (
        McpCallerIdentity(
            user_id=actor.user_id, username=actor.user.username or "", connection_id=connection_id,
            tenant_id=actor.tenant_id, tenant_slug=actor.tenant_slug or "", employee_no=actor.employee_no or "", org_code=actor.primary_org_code or "")
        if isinstance(actor, RequestActorContext) else McpCallerIdentity(user_id=actor.id, username=actor.username or "", connection_id=connection_id))
    try:
        headers = resolve_auth_material(cfg, item.encrypted_credentials, caller_identity=identity, require_key=True).request_headers
    except ValueError as exc:
        raise _err(400, str(exc)) from exc
    await db.rollback()
    try:
        return await fn(derive_remote_binding_base_url(str(cfg.get("url") or "")), headers, float((settings or McpSettings()).connect_timeout_seconds))
    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
        raise _err(502, err_msg) from exc
async def get_connection_user_binding_status(
    db: AsyncSession, connection_id: int, actor: Admin | RequestActorContext, *, settings: McpSettings | None = None
) -> dict[str, Any]:
    act_id, item, mode = await _load_binding_target(db, connection_id, actor)
    if mode == _BM.NONE:
        return _binding_status_payload(item.id, mode, bound=True)
    if mode == _BM.USER_SECRET:
        rec = await user_credential_record(db, item.id, act_id)
        ukey, usec = decrypt_credentials(rec.encrypted_user_credentials if rec is not None else None)
        return _secret_status_payload(item, mode, ukey, usec, bool(rec is not None and rec.encrypted_user_credentials))
    rem = await _call_remote_binding(
        db, item, connection_id, actor, settings, lambda u, h, t: fetch_remote_user_binding_status(u, h, timeout_seconds=t), "查询远端个人绑定状态失败")
    return _binding_status_payload(
        connection_id, mode, bound=bool(rem.get("bound", False)), online=rem.get("online"),
        account_label=rem.get("account_label"), expires_at=rem.get("expires_at"))
async def start_connection_user_binding(
    db: AsyncSession, connection_id: int, actor: Admin | RequestActorContext, body: McpUserBindingStartIn | None = None, *, settings: McpSettings | None = None
) -> dict[str, Any]:
    _, item, mode = await _load_binding_target(db, connection_id, actor)
    if not item.enabled:
        raise _err(409, "MCP 连接已停用")
    if mode not in (_BM.PAIRING_CODE, _BM.OAUTH_REDIRECT):
        raise _err(400, "当前连接模式不支持发起远端个人绑定")
    redir = body.redirect_uri if body is not None else None
    rem = await _call_remote_binding(
        db, item, connection_id, actor, settings,
        lambda u, h, t: initiate_remote_user_binding(u, mode, h, redirect_uri=redir, timeout_seconds=t), "发起远端个人绑定失败")
    exp = rem.get("expires_in")
    return {
        "connection_id": connection_id, "mode": mode, "expires_in": exp if isinstance(exp, int) and not isinstance(exp, bool) else None,
        **{k: (str(rem[k]) if rem.get(k) is not None else None) for k in ("pairing_code", "authorize_url", "ws_url", "state", "expires_at", "instruction")}}
async def save_connection_user_secret(db: AsyncSession, connection_id: int, actor: Admin | RequestActorContext, body: McpUserSecretUpdateIn) -> dict[str, Any]:
    act_id, item, mode = await _load_binding_target(db, connection_id, actor)
    if mode != _BM.USER_SECRET:
        raise _err(400, "仅 user_secret 模式连接支持保存个人凭据")
    rec = await db.scalar(select(_MUC).where(_MUC.connection_id == connection_id, _MUC.user_id == act_id, _MUC.is_deleted == 0))
    auth_type, fset = (item.config or {}).get("auth_type", _AT.NONE), set(body.model_fields_set)
    try:
        key, secrets, cand = _merge_secret_material(
            rec.encrypted_user_credentials if (rec is not None and rec.status == 1) else None, auth_type=auth_type, fields=fset,
            raw_secret=body.secret, sec_hdrs_null=("sensitive_headers" in fset and body.sensitive_headers is None),
            sec_hdrs=body.sensitive_headers, clear_all=bool(body.clear_credentials))
        resolve_auth_material(item.config, item.encrypted_credentials, user_encrypted_credentials=cand, require_key=False)
    except ValueError as exc:
        raise _err(400, str(exc)) from exc
    if rec is None and cand is not None:
        ctid = actor.tenant_id if isinstance(actor, RequestActorContext) else require_current_tenant_id()
        db.add(_MUC(tenant_id=ctid, connection_id=connection_id, user_id=act_id, encrypted_user_credentials=cand, version=1, is_deleted=0, status=1))
    elif rec is not None:
        pv = int(rec.version or 1)
        uq = update(_MUC).where(_MUC.id == rec.id, _MUC.version == pv, _MUC.is_deleted == 0).values(
            encrypted_user_credentials=cand, version=pv + 1, is_deleted=(rec.id if cand is None else 0), status=(0 if cand is None else 1))
        if (await db.execute(uq)).rowcount != 1:
            raise CustomException(status_code=409, error_code="CONCURRENT_MODIFICATION", detail="个人凭据已并发更新，请刷新后重试")
    await cancel_affected_mcp_runs(db, item, user_id=act_id)
    audit(db, "mcp_connection.user_secret_updated", actor_id=act_id, target_id=item.id)
    await db.commit()
    return _secret_status_payload(item, mode, key, secrets, cand is not None)
async def unbind_connection_user(
    db: AsyncSession, connection_id: int, actor: Admin | RequestActorContext, *, settings: McpSettings | None = None
) -> dict[str, Any]:
    act_id, item, mode = await _load_binding_target(db, connection_id, actor)
    if mode == _BM.NONE:
        raise _err(400, "当前连接未启用个人绑定")
    if mode == _BM.USER_SECRET:
        if (rec := await user_credential_record(db, item.id, act_id)) is not None:
            rec.encrypted_user_credentials, rec.is_deleted, rec.status, rec.version = None, rec.id, 0, rec.version + 1
        unbound, target = True, item
    else:
        unbound = bool(await _call_remote_binding(
            db, item, connection_id, actor, settings, lambda u, h, t: revoke_remote_user_binding(u, h, timeout_seconds=t), "解除远端个人绑定失败"))
        target = await db.scalar(select(_MC).where(_MC.id == connection_id, _MC.is_deleted == 0, _MC.status == 1))
    if target is not None:
        await cancel_affected_mcp_runs(db, target, user_id=act_id)
    audit(db, "mcp_connection.user_unbound", actor_id=act_id, target_id=connection_id)
    await db.commit()
    return {"connection_id": connection_id, "mode": mode, "unbound": unbound}
