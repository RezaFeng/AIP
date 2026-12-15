# -*- coding: utf-8 -*-
"""请求级与后台任务级多租户上下文隔离原语（零数据库与业务域依赖）。"""

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from enum import StrEnum


class TenantScopeMode(StrEnum):
    """当前执行上下文的租户作用域模式。"""

    UNSET = "unset"
    TENANT = "tenant"
    SYSTEM_CROSS_TENANT = "system_cross_tenant"


@dataclass(frozen=True, slots=True)
class TenantScopeState:
    """不可变租户上下文状态快照。"""

    mode: TenantScopeMode = TenantScopeMode.UNSET
    tenant_id: int | None = None
    reason: str | None = None


class TenantScopeRequiredError(RuntimeError):
    """在未建立有效租户作用域时访问严格租户隔离资源抛出的异常。"""


_TENANT_SCOPE: ContextVar[TenantScopeState] = ContextVar(
    "yp_tenant_scope",
    default=TenantScopeState(),
)


def get_tenant_scope() -> TenantScopeState:
    """获取当前协程或线程的租户作用域状态。"""
    return _TENANT_SCOPE.get()


def require_current_tenant_id() -> int:
    """返回当前严格租户作用域内的 tenant_id；未绑定或处于跨租户模式时抛出异常。"""
    state = _TENANT_SCOPE.get()
    if state.mode != TenantScopeMode.TENANT or state.tenant_id is None:
        raise TenantScopeRequiredError(
            f"当前上下文未绑定有效租户作用域（mode={state.mode.value}）"
        )
    return state.tenant_id


@contextmanager
def tenant_scope(tenant_id: int) -> Generator[TenantScopeState, None, None]:
    """在当前执行块内绑定指定租户 ID 的严格作用域。"""
    if isinstance(tenant_id, bool) or not isinstance(tenant_id, int) or tenant_id <= 0:
        raise ValueError(f"tenant_id 必须为正整数，实际收到: {tenant_id!r}")
    state = TenantScopeState(mode=TenantScopeMode.TENANT, tenant_id=tenant_id)
    token = _TENANT_SCOPE.set(state)
    try:
        yield state
    finally:
        _TENANT_SCOPE.reset(token)


@contextmanager
def system_cross_tenant_scope(reason: str) -> Generator[TenantScopeState, None, None]:
    """显式进入受控系统跨租户作用域（仅用于后台调度、运维巡检或跨租户认证流程）。"""
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("system_cross_tenant_scope 必须提供非空 reason 说明")
    state = TenantScopeState(
        mode=TenantScopeMode.SYSTEM_CROSS_TENANT,
        tenant_id=None,
        reason=reason.strip(),
    )
    token = _TENANT_SCOPE.set(state)
    try:
        yield state
    finally:
        _TENANT_SCOPE.reset(token)


@contextmanager
def unset_tenant_scope() -> Generator[TenantScopeState, None, None]:
    """显式清空当前租户作用域，用于测试或隔离边界清理。"""
    state = TenantScopeState(mode=TenantScopeMode.UNSET, tenant_id=None, reason=None)
    token = _TENANT_SCOPE.set(state)
    try:
        yield state
    finally:
        _TENANT_SCOPE.reset(token)
