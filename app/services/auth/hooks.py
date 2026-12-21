# -*- coding: utf-8 -*-
"""认证与多租户治理向下插件钩子注册表与基础审计写入（零上层业务域依赖）。"""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
import hashlib
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.registry import PluginRegistry, assert_plugin_registries_mutable
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.auth import AuditEvent

MemberEventCallback = Callable[[AsyncSession, int, int], Awaitable[None]]
MemberLifecycleListener = MemberEventCallback
GrantTargetValidator = Callable[[AsyncSession, int | None, str], Awaitable[bool]]
GranteeValidator = Callable[[AsyncSession, int | None, str], Awaitable[bool]]
GrantRevokedListener = Callable[[AsyncSession, int | None, str, str, str, str], Awaitable[None]]
ApprovalWebhookListener = Callable[[str, dict[str, Any]], Awaitable[None]]

@dataclass(frozen=True, slots=True)
class AssetPublicationMeta:
    """治理资产发布态与可发布性只读元数据快照。"""
    resource_type: str
    resource_id: int
    tenant_id: int | None
    owner_id: int | None
    name: str
    current_version: int
    published_version: int | None
    has_unpublished_changes: bool
    enabled: bool
    has_scripts: bool = False
    is_publishable: bool = True
    non_publishable_reason: str | None = None

class AssetPublicationAdapter(Protocol):
    async def inspect_asset(self, db: AsyncSession, resource_id: int) -> AssetPublicationMeta | None: ...
    async def capture_publish_snapshot(self, db: AsyncSession, resource_id: int) -> tuple[int, dict[str, Any], str]: ...
    async def commit_publication(
        self, db: AsyncSession, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None
    ) -> int: ...
    async def clear_publication(self, db: AsyncSession, resource_id: int) -> None: ...
    async def inspect_publish_dependencies(
        self, db: AsyncSession, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]: ...

_member_event_listeners: PluginRegistry[str, Callable[..., Awaitable[None]]] = PluginRegistry("auth.hooks.member_event_listeners")
_member_deactivated_callbacks: PluginRegistry[str, MemberEventCallback] = PluginRegistry("auth.hooks.member_deactivated_callbacks")
_member_org_changed_callbacks: PluginRegistry[str, MemberEventCallback] = PluginRegistry("auth.hooks.member_org_changed_callbacks")
_grant_target_validators: PluginRegistry[str, GrantTargetValidator] = PluginRegistry("auth.hooks.grant_target_validators")
_grantee_validators: PluginRegistry[str, GranteeValidator] = PluginRegistry("auth.hooks.grantee_validators")
_grant_revoked_listeners: PluginRegistry[str, GrantRevokedListener] = PluginRegistry("auth.hooks.grant_revoked_listeners")
_approval_webhook_listeners: PluginRegistry[str, ApprovalWebhookListener] = PluginRegistry("auth.hooks.approval_webhook_listeners")
_asset_publication_adapters: PluginRegistry[str, AssetPublicationAdapter] = PluginRegistry("auth.hooks.asset_publication_adapters")

def audit(
    db: AsyncSession, action: str, actor_id: int | None = None, target_id: int | None = None, subject: str | None = None,
    *, tenant_id: int | None = None, resource_type: str | None = None, resource_id: str | None = None, details: dict[str, Any] | None = None,
) -> None:
    """在当前事务中记录不包含明文凭据的审计事件。"""
    resolved_tid = tenant_id
    if resolved_tid is None:
        scope = get_tenant_scope()
        if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None:
            resolved_tid = scope.tenant_id
    db.add(AuditEvent(
        tenant_id=resolved_tid, action=action, actor_id=actor_id, target_id=target_id,
        subject_hash=hashlib.sha256(subject.encode()).hexdigest() if subject else None,
        resource_type=resource_type, resource_id=resource_id, details=details,
    ))

def register_member_lifecycle_listener(
    name: str, on_deactivated_arg: MemberEventCallback | None = None, *,
    on_event: Callable[[AsyncSession, int, int, str], Awaitable[None]] | None = None,
    on_deactivated: MemberEventCallback | None = None, on_org_changed: MemberEventCallback | None = None,
) -> None:
    assert_plugin_registries_mutable()
    if on_event is not None:
        _member_event_listeners.register(name, on_event)
    if (eff := on_deactivated if on_deactivated is not None else on_deactivated_arg) is not None:
        _member_deactivated_callbacks.register(name, eff)
    if on_org_changed is not None:
        _member_org_changed_callbacks.register(name, on_org_changed)

def unregister_member_lifecycle_listener(name: str) -> None:
    for reg in (_member_event_listeners, _member_deactivated_callbacks, _member_org_changed_callbacks):
        reg.unregister(name)

async def _notify_member(db: AsyncSession, tenant_id: int, user_id: int, event: str, cbs: PluginRegistry[str, MemberEventCallback]) -> None:
    for listener in _member_event_listeners.values():
        await listener(db, tenant_id, user_id, event)
    for cb in cbs.values():
        await cb(db, tenant_id, user_id)

async def notify_member_deactivated(db: AsyncSession, tenant_id: int, user_id: int) -> None:
    await _notify_member(db, tenant_id, user_id, "deactivated", _member_deactivated_callbacks)

async def notify_member_org_changed(db: AsyncSession, tenant_id: int, user_id: int) -> None:
    await _notify_member(db, tenant_id, user_id, "org_changed", _member_org_changed_callbacks)

def register_grant_target_validator(resource_type: str, fn: GrantTargetValidator) -> None: _grant_target_validators.register(str(resource_type), fn)
def register_grantee_validator(grantee_type: str, fn: GranteeValidator) -> None: _grantee_validators.register(str(grantee_type), fn)
def register_grant_revoked_listener(name: str, fn: GrantRevokedListener) -> None: _grant_revoked_listeners.register(name, fn)
def unregister_grant_revoked_listener(name: str) -> None: _grant_revoked_listeners.unregister(name)
def register_approval_webhook_listener(name: str, fn: ApprovalWebhookListener) -> None: _approval_webhook_listeners.register(name, fn)
def unregister_approval_webhook_listener(name: str) -> None: _approval_webhook_listeners.unregister(name)

def register_asset_publication_adapter(resource_type: str, adapter: AssetPublicationAdapter) -> None:
    _asset_publication_adapters.register(str(resource_type), adapter)

def get_asset_publication_adapter(resource_type: str) -> AssetPublicationAdapter | None:
    return _asset_publication_adapters.get(str(resource_type))

async def validate_grant_target(db: AsyncSession, tenant_id: int | None, resource_type: str, resource_id: str | int) -> bool:
    v = _grant_target_validators.get(str(resource_type))
    return True if v is None else bool(await v(db, tenant_id, str(resource_id)))

async def validate_grantee(db: AsyncSession, tenant_id: int | None, grantee_type: str, grantee_id: str) -> bool:
    v = _grantee_validators.get(str(grantee_type))
    return True if v is None else bool(await v(db, tenant_id, str(grantee_id)))

async def notify_grant_revoked(
    db: AsyncSession, tenant_id: int | None, resource_type: str, resource_id: str | int, grantee_type: str, grantee_id: str
) -> None:
    for listener in _grant_revoked_listeners.values():
        await listener(db, tenant_id, str(resource_type), str(resource_id), str(grantee_type), str(grantee_id))

async def notify_approval_webhook(event_type: str, payload: dict[str, Any]) -> None:
    for listener in _approval_webhook_listeners.values():
        await listener(event_type, dict(payload))

def clear_auth_hooks() -> None:
    assert_plugin_registries_mutable()
    for reg in (
        _member_event_listeners, _member_deactivated_callbacks, _member_org_changed_callbacks,
        _grant_target_validators, _grantee_validators, _grant_revoked_listeners, _approval_webhook_listeners, _asset_publication_adapters,
    ):
        reg.clear()
