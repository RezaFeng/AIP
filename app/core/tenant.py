"""请求级与后台任务级多租户上下文隔离原语（零数据库与业务域依赖）。"""

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from enum import StrEnum


class TenantScopeMode(StrEnum):
    UNSET, TENANT, SYSTEM_CROSS_TENANT = "unset", "tenant", "system_cross_tenant"


@dataclass(frozen=True, slots=True)
class TenantScopeState:
    mode: TenantScopeMode = TenantScopeMode.UNSET
    tenant_id: int | None = None
    reason: str | None = None


class TenantScopeRequiredError(RuntimeError):
    pass


_TENANT_SCOPE: ContextVar[TenantScopeState] = ContextVar("loom_tenant_scope", default=TenantScopeState())


def get_tenant_scope() -> TenantScopeState:
    return _TENANT_SCOPE.get()


def require_current_tenant_id() -> int:
    state = _TENANT_SCOPE.get()
    if state.mode != TenantScopeMode.TENANT or state.tenant_id is None:
        raise TenantScopeRequiredError(f"当前上下文未绑定有效租户作用域（mode={state.mode.value}）")
    return state.tenant_id


@contextmanager
def _bind_scope(state: TenantScopeState) -> Generator[TenantScopeState, None, None]:
    token = _TENANT_SCOPE.set(state)
    try:
        yield state
    finally:
        _TENANT_SCOPE.reset(token)


def tenant_scope(tenant_id: int):
    if isinstance(tenant_id, bool) or not isinstance(tenant_id, int) or tenant_id <= 0:
        raise ValueError(f"tenant_id 必须为正整数，实际收到: {tenant_id!r}")
    return _bind_scope(TenantScopeState(TenantScopeMode.TENANT, tenant_id))


def system_cross_tenant_scope(reason: str):
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("system_cross_tenant_scope 必须提供非空 reason 说明")
    return _bind_scope(TenantScopeState(TenantScopeMode.SYSTEM_CROSS_TENANT, None, reason.strip()))


def unset_tenant_scope():
    return _bind_scope(TenantScopeState(TenantScopeMode.UNSET))
