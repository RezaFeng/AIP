# -*- coding: utf-8 -*-
"""跨领域共享执行权原语、异常、终态常量与单向依赖注入端口契约。

本模块严格归属 `app.core`，不依赖 `app.models` 或 `app.services`，供工具执行、交付物存储、
MCP 治理等下层领域在不反向依赖 `app.services.runtime` 实现模块的前提下执行租约围栏与端口调用；
具体端口实现统一由 `app.composition` 在装配期注入并通过 `app.core.registry` 冻结保护。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.core.concurrency import RootUsageBudgetTracker
from app.core.enums.run import RunState
from app.core.registry import PluginSlot

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

TERMINAL_STATES: frozenset[RunState] = frozenset(
    {
        RunState.COMPLETED,
        RunState.FAILED,
        RunState.CANCELLED,
        RunState.TIMED_OUT,
    }
)


class RunConflictError(Exception):
    """运行状态或 Attempt 租约世代并发冲突。"""


class RunNotFoundError(Exception):
    """目标运行记录不存在。"""


class LeaseMonitorError(RuntimeError):
    """后台租约守护或心跳失联异常。"""


class RootBudgetExceededError(RuntimeError):
    """根任务累计动作或模型调用预算耗尽（跨子代理与重试不可重置）。"""

    def __init__(self, message: str, *, budget_status: str = "exhausted") -> None:
        super().__init__(message)
        self.budget_status = budget_status


def parse_shanghai_naive_datetime(raw: Any) -> datetime | None:
    """将 ISO 8601 字符串或 datetime 规范化为东八区无时区 datetime，便于与数据库 ShanghaiDateTime 对齐。"""
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(_SHANGHAI_TZ).replace(tzinfo=None) if raw.tzinfo is not None else raw
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if cleaned.endswith(("Z", "z")):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        return parsed.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)
    return parsed


@dataclass(frozen=True, slots=True)
class AttemptRef:
    """单次认领/恢复生成的不可变执行权句柄，贯穿步骤提交、工具准入、控制写入、暂停与结束。"""

    tenant_id: int
    run_id: str
    worker_id: str | None
    epoch: int
    token: str


class AttemptCarrier(Protocol):
    """具备五列执行权围栏字段的运行实体结构协议。"""

    @property
    def id(self) -> str: ...

    @property
    def tenant_id(self) -> int: ...

    @property
    def worker_id(self) -> str | None: ...

    @property
    def lease_epoch(self) -> int | None: ...

    @property
    def lease_token(self) -> str | None: ...


def attempt_from_run(run: AttemptCarrier) -> AttemptRef:
    """从已认领/恢复的运行实体构造不可变 AttemptRef；无有效租约令牌时直接拒绝。"""
    if not run.lease_token:
        raise RunConflictError("执行器租约已失效")
    return AttemptRef(
        tenant_id=int(run.tenant_id),
        run_id=run.id,
        worker_id=run.worker_id,
        epoch=int(run.lease_epoch or 0),
        token=run.lease_token,
    )


def attempt_fencing_predicates(run_cls: Any, attempt: AttemptRef) -> tuple[ColumnElement[bool], ...]:
    """构造五元组 Attempt 执行权 SQLAlchemy WHERE 谓词（零 ORM 模块耦合）。"""
    worker_cond = run_cls.worker_id.is_(None) if attempt.worker_id is None else run_cls.worker_id == attempt.worker_id
    return (
        run_cls.tenant_id == attempt.tenant_id,
        run_cls.id == attempt.run_id,
        worker_cond,
        run_cls.lease_epoch == attempt.epoch,
        run_cls.lease_token == attempt.token,
    )


class ActionBudgetAuthorityPort(Protocol):
    """根运行累计动作配额与监督根解析端口（由 runtime.attempts 实现并经 composition 注入）。"""

    async def resolve_root_run_id(self, db: AsyncSession, run_id: str) -> str: ...

    async def reserve_root_budget_action(
        self,
        db: AsyncSession,
        *,
        run_id: str,
        action_id: str,
        units: int = 1,
        max_total_actions: int | None = None,
        locked_root: Any = None,
    ) -> tuple[bool, RootUsageBudgetTracker]: ...

    async def settle_root_budget_action(
        self,
        db: AsyncSession,
        *,
        run_id: str,
        action_id: str,
        actual_units: int = 1,
        unknown: bool = False,
    ) -> RootUsageBudgetTracker | None: ...

    async def release_root_budget_action(
        self,
        db: AsyncSession,
        *,
        run_id: str,
        action_id: str,
        locked_root: Any = None,
    ) -> RootUsageBudgetTracker | None: ...


class RunEventSinkPort(Protocol):
    """运行事件序号分配、围栏事件追加与流通知端口（由 runtime 实现并经 composition 注入）。"""

    async def allocate_event_sequences(self, db: AsyncSession, run_id: str, count: int = 1) -> int: ...

    async def append_running_event(
        self,
        db: AsyncSession,
        run_id: str,
        attempt: AttemptRef,
        event_type: str,
        *,
        content: str | None = None,
        tool_call_id: str | None = None,
        tool_name: str | None = None,
        failure_code: str | None = None,
        details: dict[str, Any] | None = None,
        allow_cancel_requested: bool = False,
    ) -> Any: ...

    async def notify_run_event(
        self,
        run_id: str,
        sequence: int | None = None,
        *,
        terminal: bool = False,
        redis_enabled: bool = False,
    ) -> None: ...


class RunTaskListStorePort(Protocol):
    """运行级任务计划快照持久化端口（由 runtime.attempts 实现并经 composition 注入）。"""

    async def persist_run_task_list(
        self,
        db: AsyncSession,
        run_id: str,
        attempt: AttemptRef,
        snapshot: dict[str, Any],
        *,
        tool_call_id: str | None = None,
    ) -> Any: ...


class SystemRunCancelPort(Protocol):
    """系统级后台级联取消运行端口（由 runtime.lifecycle 实现并经 composition 注入）。"""

    async def request_cancel_by_system(
        self,
        db: AsyncSession,
        run_id: str,
        *,
        cancel_grace_seconds: int | None = None,
    ) -> Any: ...


_ACTION_BUDGET_AUTHORITY: PluginSlot[ActionBudgetAuthorityPort] = PluginSlot("core.execution.action_budget_authority")
_RUN_EVENT_SINK: PluginSlot[RunEventSinkPort] = PluginSlot("core.execution.run_event_sink")
_RUN_TASK_LIST_STORE: PluginSlot[RunTaskListStorePort] = PluginSlot("core.execution.run_task_list_store")
_SYSTEM_RUN_CANCEL_PORT: PluginSlot[SystemRunCancelPort] = PluginSlot("core.execution.system_run_cancel_port")


def register_action_budget_authority(port: ActionBudgetAuthorityPort | None) -> None:
    _ACTION_BUDGET_AUTHORITY.set(port)


def get_action_budget_authority() -> ActionBudgetAuthorityPort:
    port = _ACTION_BUDGET_AUTHORITY.get()
    if port is None:
        raise RuntimeError("ActionBudgetAuthorityPort 尚未通过 assemble_plugins 装配注入")
    return port


def register_run_event_sink(port: RunEventSinkPort | None) -> None:
    _RUN_EVENT_SINK.set(port)


def get_run_event_sink() -> RunEventSinkPort:
    port = _RUN_EVENT_SINK.get()
    if port is None:
        raise RuntimeError("RunEventSinkPort 尚未通过 assemble_plugins 装配注入")
    return port


def register_run_task_list_store(port: RunTaskListStorePort | None) -> None:
    _RUN_TASK_LIST_STORE.set(port)


def get_run_task_list_store() -> RunTaskListStorePort:
    port = _RUN_TASK_LIST_STORE.get()
    if port is None:
        raise RuntimeError("RunTaskListStorePort 尚未通过 assemble_plugins 装配注入")
    return port


def register_system_run_cancel_port(port: SystemRunCancelPort | None) -> None:
    _SYSTEM_RUN_CANCEL_PORT.set(port)


def get_system_run_cancel_port() -> SystemRunCancelPort:
    port = _SYSTEM_RUN_CANCEL_PORT.get()
    if port is None:
        raise RuntimeError("SystemRunCancelPort 尚未通过 assemble_plugins 装配注入")
    return port
