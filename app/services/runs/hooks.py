from datetime import datetime
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement
from typing import Protocol

from app.models.run import AgentRun, RunInterrupt


class RunClaimGuard(Protocol):

    async def __call__(self, db: AsyncSession, run: AgentRun) -> None: ...


class RunStateListener(Protocol):

    async def __call__(self, db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None: ...


class RunDispatchFilter(Protocol):

    def __call__(self) -> ColumnElement[bool]: ...


class DeliveryMessageIdResolver(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, final_text: str | None) -> str | None: ...


class InterruptPersistedListener(Protocol):
    async def __call__(self, db: AsyncSession, interrupt: RunInterrupt) -> None: ...


_RUN_CLAIM_GUARDS: dict[str, RunClaimGuard] = {}
_RUN_STATE_LISTENERS: dict[str, RunStateListener] = {}
_RUN_DISPATCH_FILTERS: dict[str, RunDispatchFilter] = {}
_INTERRUPT_PERSISTED_LISTENERS: dict[str, InterruptPersistedListener] = {}
_DELIVERY_MESSAGE_ID_RESOLVER: DeliveryMessageIdResolver | None = None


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


def register_delivery_message_id_resolver(resolver: DeliveryMessageIdResolver) -> None:
    global _DELIVERY_MESSAGE_ID_RESOLVER
    _DELIVERY_MESSAGE_ID_RESOLVER = resolver


def unregister_delivery_message_id_resolver() -> None:
    global _DELIVERY_MESSAGE_ID_RESOLVER
    _DELIVERY_MESSAGE_ID_RESOLVER = None


def get_delivery_message_id_resolver() -> DeliveryMessageIdResolver | None:
    return _DELIVERY_MESSAGE_ID_RESOLVER


def register_interrupt_persisted_listener(name: str, listener: InterruptPersistedListener) -> None:
    _INTERRUPT_PERSISTED_LISTENERS[name] = listener


def unregister_interrupt_persisted_listener(name: str) -> None:
    _INTERRUPT_PERSISTED_LISTENERS.pop(name, None)


def iter_interrupt_persisted_listeners() -> tuple[InterruptPersistedListener, ...]:
    return tuple(_INTERRUPT_PERSISTED_LISTENERS.values())
