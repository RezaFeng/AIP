# -*- coding: utf-8 -*-
"""Run 生命周期与队列调度的轻量扩展点注册表。"""

from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.models.agent_run import AgentRun


class ModelCallGuard(Protocol):
    """模型调用额度预留阶段的扩展校验协议。"""

    async def __call__(self, db: AsyncSession, run: AgentRun, *, estimated_input_tokens: int | None = None) -> None: ...


class ModelCallSettler(Protocol):
    """模型响应返回后按实际用量结算预留额度的扩展协议。"""

    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun,
        *,
        total_tokens: int | None,
        input_tokens: int | None,
        output_tokens: int | None,
    ) -> None: ...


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
    """交付屏障持久化时解析公开消息 ID 的扩展协议。"""

    async def __call__(self, db: AsyncSession, run: AgentRun, final_text: str | None) -> str | None: ...


_MODEL_CALL_GUARDS: dict[str, ModelCallGuard] = {}
_MODEL_CALL_SETTLERS: dict[str, ModelCallSettler] = {}
_RUN_CLAIM_GUARDS: dict[str, RunClaimGuard] = {}
_RUN_STATE_LISTENERS: dict[str, RunStateListener] = {}
_RUN_DISPATCH_FILTERS: dict[str, RunDispatchFilter] = {}
_DELIVERY_MESSAGE_ID_RESOLVER: DeliveryMessageIdResolver | None = None


def register_model_call_guard(name: str, guard: ModelCallGuard) -> None:
    """按名称幂等注册模型调用前校验器。"""
    _MODEL_CALL_GUARDS[name] = guard


def unregister_model_call_guard(name: str) -> None:
    """移除已注册的模型调用前校验器。"""
    _MODEL_CALL_GUARDS.pop(name, None)


def iter_model_call_guards() -> tuple[ModelCallGuard, ...]:
    """返回当前生效的模型调用前校验器列表。"""
    return tuple(_MODEL_CALL_GUARDS.values())


def register_model_call_settler(name: str, settler: ModelCallSettler) -> None:
    """按名称幂等注册模型用量结算器。"""
    _MODEL_CALL_SETTLERS[name] = settler


def unregister_model_call_settler(name: str) -> None:
    """移除已注册的模型用量结算器。"""
    _MODEL_CALL_SETTLERS.pop(name, None)


def iter_model_call_settlers() -> tuple[ModelCallSettler, ...]:
    """返回当前生效的模型用量结算器列表。"""
    return tuple(_MODEL_CALL_SETTLERS.values())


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
    """返回当前注册的交付公开消息 ID 解析器。"""
    return _DELIVERY_MESSAGE_ID_RESOLVER
