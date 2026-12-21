"""跨领域共享执行权原语、异常、终态常量与单向依赖注入端口契约。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.core.concurrency import RootBudgetExceededError as RootBudgetExceededError, RootBudgetSnapshot
from app.core.enums.run import RunState
from app.core.registry import PluginSlot

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
TERMINAL_STATES: frozenset[RunState] = frozenset({RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT})


class RunConflictError(Exception):
    pass


class RunNotFoundError(Exception):
    pass


class LeaseMonitorError(RuntimeError):
    pass


def parse_shanghai_naive_datetime(raw: Any) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(_SHANGHAI_TZ).replace(tzinfo=None) if raw.tzinfo is not None else raw
    if not isinstance(raw, str) or not (cleaned := raw.strip()):
        return None
    if cleaned.endswith(("Z", "z")):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    return parsed.astimezone(_SHANGHAI_TZ).replace(tzinfo=None) if parsed.tzinfo is not None else parsed


@dataclass(frozen=True, slots=True)
class AttemptRef:
    tenant_id: int
    run_id: str
    worker_id: str | None
    epoch: int
    token: str


class AttemptCarrier(Protocol):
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
    if not run.lease_token:
        raise RunConflictError("执行器租约已失效")
    return AttemptRef(int(run.tenant_id), run.id, run.worker_id, int(run.lease_epoch or 0), run.lease_token)


def attempt_fencing_predicates(run_cls: Any, attempt: AttemptRef) -> tuple[ColumnElement[bool], ...]:
    worker_cond = run_cls.worker_id.is_(None) if attempt.worker_id is None else run_cls.worker_id == attempt.worker_id
    return (
        run_cls.tenant_id == attempt.tenant_id,
        run_cls.id == attempt.run_id,
        worker_cond,
        run_cls.lease_epoch == attempt.epoch,
        run_cls.lease_token == attempt.token,
    )  # noqa: E501


class ActionBudgetAuthorityPort(Protocol):
    async def resolve_root_run_id(self, db: AsyncSession, run_id: str) -> str: ...
    async def reserve_root_budget_action(
        self, db: AsyncSession, *, run_id: str, action_id: str, units: int = 1, max_total_actions: int | None = None, locked_root: Any = None
    ) -> tuple[bool, RootBudgetSnapshot]: ...  # noqa: E501
    async def settle_root_budget_action(
        self, db: AsyncSession, *, run_id: str, action_id: str, actual_units: int = 1, unknown: bool = False
    ) -> RootBudgetSnapshot | None: ...  # noqa: E501
    async def release_root_budget_action(self, db: AsyncSession, *, run_id: str, action_id: str, locked_root: Any = None) -> RootBudgetSnapshot | None: ...


class RunEventSinkPort(Protocol):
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
    ) -> Any: ...  # noqa: E501
    async def notify_run_event(self, run_id: str, sequence: int | None = None, *, terminal: bool = False) -> None: ...


class RunTaskListStorePort(Protocol):
    async def persist_run_task_list(
        self, db: AsyncSession, run_id: str, attempt: AttemptRef, snapshot: dict[str, Any], *, tool_call_id: str | None = None
    ) -> Any: ...  # noqa: E501


class SystemRunCancelPort(Protocol):
    async def request_cancel_by_system(self, db: AsyncSession, run_id: str, *, cancel_grace_seconds: int | None = None) -> Any: ...


_ACTION_BUDGET_AUTHORITY: PluginSlot[ActionBudgetAuthorityPort] = PluginSlot("core.execution.action_budget_authority")
_RUN_EVENT_SINK: PluginSlot[RunEventSinkPort] = PluginSlot("core.execution.run_event_sink")
_RUN_TASK_LIST_STORE: PluginSlot[RunTaskListStorePort] = PluginSlot("core.execution.run_task_list_store")
_SYSTEM_RUN_CANCEL_PORT: PluginSlot[SystemRunCancelPort] = PluginSlot("core.execution.system_run_cancel_port")


def _require_slot(slot: PluginSlot[Any], label: str) -> Any:
    if (port := slot.get()) is None:
        raise RuntimeError(f"{label} 尚未通过 assemble_plugins 装配注入")
    return port


def register_action_budget_authority(port: ActionBudgetAuthorityPort | None) -> None:
    _ACTION_BUDGET_AUTHORITY.set(port)


def get_action_budget_authority() -> ActionBudgetAuthorityPort:
    return _require_slot(_ACTION_BUDGET_AUTHORITY, "ActionBudgetAuthorityPort")


def register_run_event_sink(port: RunEventSinkPort | None) -> None:
    _RUN_EVENT_SINK.set(port)


def get_run_event_sink() -> RunEventSinkPort:
    return _require_slot(_RUN_EVENT_SINK, "RunEventSinkPort")


def register_run_task_list_store(port: RunTaskListStorePort | None) -> None:
    _RUN_TASK_LIST_STORE.set(port)


def get_run_task_list_store() -> RunTaskListStorePort:
    return _require_slot(_RUN_TASK_LIST_STORE, "RunTaskListStorePort")


def register_system_run_cancel_port(port: SystemRunCancelPort | None) -> None:
    _SYSTEM_RUN_CANCEL_PORT.set(port)


def get_system_run_cancel_port() -> SystemRunCancelPort:
    return _require_slot(_SYSTEM_RUN_CANCEL_PORT, "SystemRunCancelPort")
