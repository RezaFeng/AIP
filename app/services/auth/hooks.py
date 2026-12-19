# -*- coding: utf-8 -*-
"""认证与多租户治理向下插件钩子注册表（零上层业务域依赖）。"""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
import inspect
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession


class MemberLifecycleListener(Protocol):
    """租户成员停用/移出监听器标准契约 `(db, tenant_id, user_id)`。"""

    async def __call__(
        self,
        db: AsyncSession,
        tenant_id: int,
        user_id: int,
    ) -> None: ...


class GrantTargetValidator(Protocol):
    """资产授权目标存在性与租户归属校验器。"""

    async def __call__(
        self,
        db: AsyncSession,
        tenant_id: int | None,
        resource_id: str,
    ) -> bool: ...


class GranteeValidator(Protocol):
    """资产授权接收方存在性与有效性校验器。"""

    async def __call__(
        self,
        db: AsyncSession,
        tenant_id: int | None,
        grantee_id: str,
    ) -> bool: ...


class GrantRevokedListener(Protocol):
    """资产授权撤销事件监听器。"""

    async def __call__(
        self,
        db: AsyncSession,
        tenant_id: int | None,
        resource_type: str,
        resource_id: str,
        grantee_type: str,
        grantee_id: str,
    ) -> None: ...


class ApprovalWebhookListener(Protocol):
    """审批工单终审事件外发 OA Webhook 监听器。"""

    async def __call__(
        self,
        event_type: str,
        payload: dict[str, Any],
    ) -> None: ...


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
    """业务资产域向下注册到治理层的发布快照与依赖校验适配器契约。"""

    async def inspect_asset(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> AssetPublicationMeta | None: ...

    async def capture_publish_snapshot(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> tuple[int, dict[str, Any], str]: ...

    async def commit_publication(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_version: int,
        snapshot: dict[str, Any] | None,
        snapshot_sha256: str | None,
    ) -> int: ...

    async def clear_publication(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> None: ...

    async def inspect_publish_dependencies(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_tenant_id: int | None,
        grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]: ...


MemberEventCallback = Callable[[AsyncSession, int, int], Awaitable[None]]

_member_event_listeners: dict[str, Callable[..., Awaitable[None]]] = {}
_member_deactivated_callbacks: dict[str, MemberEventCallback] = {}
_member_org_changed_callbacks: dict[str, MemberEventCallback] = {}
_grant_target_validators: dict[str, GrantTargetValidator] = {}
_grantee_validators: dict[str, GranteeValidator] = {}
_grant_revoked_listeners: dict[str, GrantRevokedListener] = {}
_approval_webhook_listeners: dict[str, ApprovalWebhookListener] = {}
_asset_publication_adapters: dict[str, AssetPublicationAdapter] = {}
_AUTH_HOOKS_FROZEN: bool = False


def _require_auth_hooks_mutable() -> None:
    if _AUTH_HOOKS_FROZEN:
        raise RuntimeError("认证与治理钩子注册表已冻结，禁止在装配完成后动态修改")


def freeze_auth_hook_registries() -> None:
    """冻结认证与治理钩子注册表。"""
    global _AUTH_HOOKS_FROZEN
    _AUTH_HOOKS_FROZEN = True


def unfreeze_auth_hook_registries() -> None:
    """解冻认证与治理钩子注册表（仅供受控测试重置使用）。"""
    global _AUTH_HOOKS_FROZEN
    _AUTH_HOOKS_FROZEN = False


def is_auth_hook_registries_frozen() -> bool:
    """返回认证与治理钩子注册表是否已冻结。"""
    return _AUTH_HOOKS_FROZEN


def _accepts_event_arg(fn: Callable[..., Any]) -> bool:
    sig = inspect.signature(fn)
    positional = [
        p
        for p in sig.parameters.values()
        if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
    return has_varargs or len(positional) >= 4


def register_member_lifecycle_listener(
    name: str,
    fn: Callable[..., Awaitable[None]] | None = None,
    *,
    on_deactivated: MemberEventCallback | None = None,
    on_org_changed: MemberEventCallback | None = None,
) -> None:
    """幂等注册租户成员生命周期变更监听器。

    - 传入 3 参函数 `async def fn(db, tenant_id, user_id)` 时，自动绑定为成员停用/移出回调；
    - 传入 4 参函数 `async def fn(db, tenant_id, user_id, event)` 时，同时接收 `deactivated` 与 `org_changed`；
    - 也可通过 `on_deactivated` / `on_org_changed` 显式分别注册。
    """
    if fn is not None:
        _require_auth_hooks_mutable()
        if _accepts_event_arg(fn):
            _member_event_listeners[name] = fn
        else:
            _member_deactivated_callbacks[name] = fn
    if on_deactivated is not None:
        _require_auth_hooks_mutable()
        _member_deactivated_callbacks[name] = on_deactivated
    if on_org_changed is not None:
        _require_auth_hooks_mutable()
        _member_org_changed_callbacks[name] = on_org_changed


def unregister_member_lifecycle_listener(name: str) -> None:
    """移除指定名称的成员生命周期监听器。"""
    _require_auth_hooks_mutable()
    _member_event_listeners.pop(name, None)
    _member_deactivated_callbacks.pop(name, None)
    _member_org_changed_callbacks.pop(name, None)


async def notify_member_deactivated(db: AsyncSession, tenant_id: int, user_id: int) -> None:
    """在当前事务中通知所有监听器：成员已在指定租户中停用或移出。"""
    for listener in list(_member_event_listeners.values()):
        await listener(db, tenant_id, user_id, "deactivated")
    for cb in list(_member_deactivated_callbacks.values()):
        await cb(db, tenant_id, user_id)


async def notify_member_org_changed(db: AsyncSession, tenant_id: int, user_id: int) -> None:
    """在当前事务中通知所有监听器：成员在指定租户中的组织归属已变更。"""
    for listener in list(_member_event_listeners.values()):
        await listener(db, tenant_id, user_id, "org_changed")
    for cb in list(_member_org_changed_callbacks.values()):
        await cb(db, tenant_id, user_id)


def register_grant_target_validator(resource_type: str, fn: GrantTargetValidator) -> None:
    """按资产类型注册授权目标存在性与租户归属校验器。"""
    _require_auth_hooks_mutable()
    _grant_target_validators[str(resource_type)] = fn


def register_grantee_validator(grantee_type: str, fn: GranteeValidator) -> None:
    """按授权接收方类型注册主体有效性校验器。"""
    _require_auth_hooks_mutable()
    _grantee_validators[str(grantee_type)] = fn


def register_grant_revoked_listener(name: str, fn: GrantRevokedListener) -> None:
    """注册资产授权撤销联动监听器。"""
    _require_auth_hooks_mutable()
    _grant_revoked_listeners[name] = fn


def unregister_grant_revoked_listener(name: str) -> None:
    """移除指定名称的资产授权撤销监听器。"""
    _require_auth_hooks_mutable()
    _grant_revoked_listeners.pop(name, None)


def register_approval_webhook_listener(name: str, fn: ApprovalWebhookListener) -> None:
    """注册审批工单外发 OA Webhook 监听器。"""
    _require_auth_hooks_mutable()
    _approval_webhook_listeners[name] = fn


def unregister_approval_webhook_listener(name: str) -> None:
    """移除指定名称的审批工单外发 OA Webhook 监听器。"""
    _require_auth_hooks_mutable()
    _approval_webhook_listeners.pop(name, None)


def register_asset_publication_adapter(
    resource_type: str,
    adapter: AssetPublicationAdapter,
) -> None:
    """按资产类型注册发布生命周期适配器。"""
    _require_auth_hooks_mutable()
    _asset_publication_adapters[str(resource_type)] = adapter


def get_asset_publication_adapter(resource_type: str) -> AssetPublicationAdapter | None:
    """按资产类型查询已注册的发布生命周期适配器。"""
    return _asset_publication_adapters.get(str(resource_type))


async def validate_grant_target(
    db: AsyncSession,
    tenant_id: int | None,
    resource_type: str,
    resource_id: str | int,
) -> bool:
    """校验待授权资源在指定租户中有效；未注册对应校验器时默认放行。"""
    validator = _grant_target_validators.get(str(resource_type))
    if validator is None:
        return True
    return bool(await validator(db, tenant_id, str(resource_id)))


async def validate_grantee(
    db: AsyncSession,
    tenant_id: int | None,
    grantee_type: str,
    grantee_id: str,
) -> bool:
    """校验授权接收方主体在指定租户中有效；未注册对应校验器时默认放行。"""
    validator = _grantee_validators.get(str(grantee_type))
    if validator is None:
        return True
    return bool(await validator(db, tenant_id, str(grantee_id)))


async def notify_grant_revoked(
    db: AsyncSession,
    tenant_id: int | None,
    resource_type: str,
    resource_id: str | int,
    grantee_type: str,
    grantee_id: str,
) -> None:
    """通知所有监听器某条资产授权已被撤销。"""
    for listener in list(_grant_revoked_listeners.values()):
        await listener(db, tenant_id, str(resource_type), str(resource_id), str(grantee_type), str(grantee_id))


async def notify_approval_webhook(
    event_type: str,
    payload: dict[str, Any],
) -> None:
    """触发已注册的审批工单外发 OA Webhook 监听器。"""
    for listener in list(_approval_webhook_listeners.values()):
        await listener(event_type, dict(payload))


def clear_auth_hooks() -> None:
    """清空全部已注册钩子（仅用于单元测试隔离，冻结后禁止修改）。"""
    _require_auth_hooks_mutable()
    _member_event_listeners.clear()
    _member_deactivated_callbacks.clear()
    _member_org_changed_callbacks.clear()
    _grant_target_validators.clear()
    _grantee_validators.clear()
    _grant_revoked_listeners.clear()
    _approval_webhook_listeners.clear()
    _asset_publication_adapters.clear()
