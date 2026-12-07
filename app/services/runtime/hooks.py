# -*- coding: utf-8 -*-
"""Run 生命周期与队列调度的轻量扩展点注册表。"""

from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.models.run import AgentRun, RunInterrupt


class RunClaimGuard(Protocol):
    """运行领取或审批恢复执行槽阶段的扩展校验协议。"""

    async def __call__(self, db: AsyncSession, run: AgentRun) -> None: ...


class RunStateListener(Protocol):
    """运行状态变更同事务通知协议。"""

    async def __call__(self, db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None: ...


class RunDispatchFilter(Protocol):
    """排队检索阶段追加的排除条件协议。"""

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
    """按名称幂等注册运行领取槽位校验器。"""
    _RUN_CLAIM_GUARDS[name] = guard


def unregister_run_claim_guard(name: str) -> None:
    """移除已注册的运行领取槽位校验器。"""
    _RUN_CLAIM_GUARDS.pop(name, None)


def iter_run_claim_guards() -> tuple[RunClaimGuard, ...]:
    """返回当前生效的运行领取槽位校验器列表。"""
    return tuple(_RUN_CLAIM_GUARDS.values())


def register_run_state_listener(name: str, listener: RunStateListener) -> None:
    """按名称幂等注册状态变更监听器。"""
    _RUN_STATE_LISTENERS[name] = listener


def unregister_run_state_listener(name: str) -> None:
    """移除已注册的状态变更监听器。"""
    _RUN_STATE_LISTENERS.pop(name, None)


def iter_run_state_listeners() -> tuple[RunStateListener, ...]:
    """返回当前生效的状态变更监听器列表。"""
    return tuple(_RUN_STATE_LISTENERS.values())


def register_run_dispatch_filter(name: str, dispatch_filter: RunDispatchFilter) -> None:
    """按名称幂等注册队列领取阻塞谓词。"""
    _RUN_DISPATCH_FILTERS[name] = dispatch_filter


def unregister_run_dispatch_filter(name: str) -> None:
    """移除已注册的队列领取阻塞谓词。"""
    _RUN_DISPATCH_FILTERS.pop(name, None)


def iter_run_dispatch_filters() -> tuple[RunDispatchFilter, ...]:
    """返回当前生效的队列领取阻塞谓词列表。"""
    return tuple(_RUN_DISPATCH_FILTERS.values())


def register_delivery_message_id_resolver(resolver: DeliveryMessageIdResolver) -> None:
    """幂等注册交付屏障使用的公开消息 ID 解析器。"""
    global _DELIVERY_MESSAGE_ID_RESOLVER
    _DELIVERY_MESSAGE_ID_RESOLVER = resolver


def unregister_delivery_message_id_resolver() -> None:
    """移除交付屏障的公开消息 ID 解析器。"""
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
