from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.models.run import AgentRun, RunInterrupt


class RunClaimGuard(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> None: ...


class RunStateListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None: ...


class RunDispatchFilter(Protocol):
    def __call__(self) -> ColumnElement[bool]: ...


class InterruptPersistedListener(Protocol):
    async def __call__(self, db: AsyncSession, interrupt: RunInterrupt) -> None: ...


class RunAccessGuard(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, actor_id: int) -> bool: ...


_RUN_CLAIM_GUARDS: dict[str, RunClaimGuard] = {}
_RUN_STATE_LISTENERS: dict[str, RunStateListener] = {}
_RUN_DISPATCH_FILTERS: dict[str, RunDispatchFilter] = {}
_INTERRUPT_PERSISTED_LISTENERS: dict[str, InterruptPersistedListener] = {}
_RUN_ACCESS_GUARDS: dict[str, RunAccessGuard] = {}


def register_run_claim_guard(name: str, guard: RunClaimGuard) -> None:
    _RUN_CLAIM_GUARDS[name] = guard


def unregister_run_claim_guard(name: str) -> None:
    _RUN_CLAIM_GUARDS.pop(name, None)


def iter_run_claim_guards() -> tuple[RunClaimGuard, ...]:
    return tuple(_RUN_CLAIM_GUARDS.values())


def register_run_state_listener(name: str, listener: RunStateListener) -> None:
    _RUN_STATE_LISTENERS[name] = listener


def unregister_run_state_listener(name: str) -> None:
    _RUN_STATE_LISTENERS.pop(name, None)


def iter_run_state_listeners() -> tuple[RunStateListener, ...]:
    return tuple(_RUN_STATE_LISTENERS.values())


def register_run_dispatch_filter(name: str, dispatch_filter: RunDispatchFilter) -> None:
    _RUN_DISPATCH_FILTERS[name] = dispatch_filter


def unregister_run_dispatch_filter(name: str) -> None:
    _RUN_DISPATCH_FILTERS.pop(name, None)


def iter_run_dispatch_filters() -> tuple[RunDispatchFilter, ...]:
    return tuple(_RUN_DISPATCH_FILTERS.values())


def register_interrupt_persisted_listener(name: str, listener: InterruptPersistedListener) -> None:
    _INTERRUPT_PERSISTED_LISTENERS[name] = listener


def iter_interrupt_persisted_listeners() -> tuple[InterruptPersistedListener, ...]:
    return tuple(_INTERRUPT_PERSISTED_LISTENERS.values())


def register_run_access_guard(name: str, guard: RunAccessGuard) -> None:
    _RUN_ACCESS_GUARDS[name] = guard


def unregister_run_access_guard(name: str) -> None:
    _RUN_ACCESS_GUARDS.pop(name, None)


def iter_run_access_guards() -> tuple[RunAccessGuard, ...]:
    return tuple(_RUN_ACCESS_GUARDS.values())
