# -*- coding: utf-8 -*-
"""Runtime 内核核心契约、值对象、异常与单一真相源插件钩子注册表。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol
from uuid import uuid4

from pydantic_ai.messages import ModelMessage
from pydantic_ai.models import Model
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement

from app.core.context_budget import (
    ContextDocumentItem as ContextDocumentItem,
    ContextFragment,
    RunContextContribution as RunContextContribution,
)
from app.core.enums.run import CursorPhase as CursorPhase
from app.core.execution import (
    LeaseMonitorError as LeaseMonitorError,
    RootBudgetExceededError as RootBudgetExceededError,
    RunConflictError as RunConflictError,
    RunNotFoundError as RunNotFoundError,
    parse_shanghai_naive_datetime as parse_shanghai_naive_datetime,
)
from app.core.registry import PluginRegistry, PluginSlot, assert_plugin_registries_mutable
from app.core.settings import ArtifactStorageSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt

STEP_CURSOR_VERSION = 1



class UnsupportedCursorVersionError(RuntimeError):
    """步骤快照中的游标版本不受当前运行时支持，必须停止推进并给出可诊断原因。"""

    def __init__(self, version: Any) -> None:
        self.version = version
        super().__init__(f"不支持的步骤游标版本: {version!r}")


@dataclass(slots=True)
class StepCursor:
    """带版本的轻量恢复游标：仅记录下一动作、待处理动作身份、等待引用、已确认输入水位与预算，不重复序列化消息历史。"""

    version: int = STEP_CURSOR_VERSION
    phase: CursorPhase = CursorPhase.BEFORE_MODEL
    pending_tool_calls: list[dict[str, Any]] = field(default_factory=list)
    wait_interrupt_kind: str | None = None
    acked_steer_count: int = 0
    acked_inbox_seq: int = 0
    model_steps_used: int = 0
    completion_guard_retries: int = 0
    guard_checked: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": int(self.version),
            "phase": self.phase.value,
            "pending_tool_calls": [dict(item) for item in self.pending_tool_calls],
            "wait_interrupt_kind": self.wait_interrupt_kind,
            "acked_steer_count": int(self.acked_steer_count),
            "acked_inbox_seq": int(self.acked_inbox_seq),
            "model_steps_used": int(self.model_steps_used),
            "completion_guard_retries": int(self.completion_guard_retries),
            "guard_checked": bool(self.guard_checked),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "StepCursor":
        ver = raw.get("version")
        if type(ver) is not int or ver != STEP_CURSOR_VERSION:
            raise UnsupportedCursorVersionError(ver)
        raw_phase = raw.get("phase")
        try:
            phase = CursorPhase(str(raw_phase))
        except ValueError as exc:
            raise UnsupportedCursorVersionError(f"phase={raw_phase!r}") from exc
        raw_calls = raw.get("pending_tool_calls")
        pending_calls = [dict(item) for item in raw_calls if isinstance(item, Mapping)] if isinstance(raw_calls, list) else []
        wait_kind = raw.get("wait_interrupt_kind")
        return cls(
            version=ver,
            phase=phase,
            pending_tool_calls=pending_calls,
            wait_interrupt_kind=str(wait_kind) if isinstance(wait_kind, str) and wait_kind else None,
            acked_steer_count=max(0, int(raw.get("acked_steer_count") or 0)),
            acked_inbox_seq=max(0, int(raw.get("acked_inbox_seq") or 0)),
            model_steps_used=max(0, int(raw.get("model_steps_used") or 0)),
            completion_guard_retries=max(0, int(raw.get("completion_guard_retries") or 0)),
            guard_checked=bool(raw.get("guard_checked", False)),
        )


def decode_step_cursor_payload(
    raw_state: Mapping[str, Any] | None,
    *,
    node_name: str | None = None,
    pending_interrupt_json: Mapping[str, Any] | None = None,
    legacy_has_trailing_tool_calls: bool = False,
) -> StepCursor:
    """单一游标解码器（纯函数）：存在 cursor 时严格校验版本（未知版本失败关闭）；
    缺失 cursor 时仅保留单向历史读取兼容。
    """
    state_map = raw_state if isinstance(raw_state, Mapping) else {}
    if "cursor" in state_map and state_map["cursor"] is not None:
        raw_cursor = state_map["cursor"]
        if not isinstance(raw_cursor, Mapping):
            raise UnsupportedCursorVersionError(type(raw_cursor).__name__)
        return StepCursor.from_dict(raw_cursor)
    guard_retries = max(0, int(state_map.get("completion_guard_retries") or 0))
    if pending_interrupt_json is not None:
        raw_kind = pending_interrupt_json.get("kind") if isinstance(pending_interrupt_json, Mapping) else None
        return StepCursor(
            phase=CursorPhase.WAITING,
            wait_interrupt_kind=str(raw_kind) if isinstance(raw_kind, str) and raw_kind else None,
            completion_guard_retries=guard_retries,
        )
    if node_name in ("completed", "seed"):
        return StepCursor(phase=CursorPhase.COMPLETED, completion_guard_retries=guard_retries, guard_checked=True)
    if node_name == "interrupted":
        return StepCursor(phase=CursorPhase.TERMINAL, completion_guard_retries=guard_retries)
    if node_name == "model":
        if legacy_has_trailing_tool_calls:
            return StepCursor(phase=CursorPhase.TOOL_PLANNED, completion_guard_retries=guard_retries)
        return StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT, completion_guard_retries=guard_retries, guard_checked=False)
    return StepCursor(phase=CursorPhase.BEFORE_MODEL, completion_guard_retries=guard_retries)


@dataclass(frozen=True, slots=True)
class FinalResult:
    """不可变强类型终态交付结果：正常完成与故障接管恢复共享唯一提交契约（建议 4.4）。"""

    answer: str | None
    final_checkpoint_id: str | None = None
    resolved_actions: tuple[dict[str, Any], ...] = ()
    deliverables: tuple[dict[str, Any], ...] = ()
    unresolved_effects: tuple[dict[str, Any], ...] = ()
    completion_evidence: Mapping[str, Any] = field(default_factory=dict)
    usage: Mapping[str, Any] = field(default_factory=dict)

    @property
    def has_unresolved_effects(self) -> bool:
        return bool(self.unresolved_effects)


ModelResolver = Callable[[AsyncSession, AgentRun], Awaitable[Model]]
SummaryModelResolver = Callable[[AsyncSession, AgentRun], Awaitable[Model | None]]


class CancelWatcher(Protocol):
    async def __call__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        lease_token: str,
        task: asyncio.Task,
        *,
        poll_seconds: float,
        stop_event: asyncio.Event | None = None,
    ) -> None: ...


class RunClaimGuard(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> None: ...


class RunStateListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None: ...


class QueuedRunUpdatedListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> None: ...


class RunDispatchFilter(Protocol):
    def __call__(self) -> ColumnElement[bool]: ...


class InterruptPersistedListener(Protocol):
    async def __call__(self, db: AsyncSession, interrupt: RunInterrupt) -> None: ...


class InterruptResolvedListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt) -> None: ...


class RunCompletionGuard(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> str | None: ...


class RunCompletionHook(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun,
        completed_at: datetime,
        *,
        artifact_settings: ArtifactStorageSettings | None = None,
    ) -> None: ...


class RunContextUnavailableError(Exception):
    """运行上下文准备或访问校验失败的受控异常。"""

    def __init__(self, message: str, *, failure_code: str = "delegation_unavailable") -> None:
        super().__init__(message)
        self.failure_code = failure_code



class RunContextProvider(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun,
        *,
        catalog_model: ModelCatalog | None,
        resume: bool,
    ) -> list[RunContextContribution]: ...


class WireRequestEnricher(Protocol):
    """出站模型请求增强协议：产出带层级、可见范围与估算成本的 ContextFragment，交由 L0-L5 单遍装配器统一裁剪。"""

    async def provide_fragments(
        self,
        run: AgentRun,
        messages: Sequence[ModelMessage],
        *,
        context_window: int | None,
    ) -> list[ContextFragment]: ...


class TaskLedgerSyncHook(Protocol):
    """运行期任务进度档案同步钩子：在 AgentRun.task_list 写入或终态收敛时原子同步会话级长期任务档案。"""

    async def __call__(
        self,
        db: AsyncSession,
        run_id: str,
        snapshot: Mapping[str, Any],
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class RunSourceRecord(Mapping[str, Any]):
    """强类型运行记忆来源记录，同时实现只读 Mapping 协议以向后兼容既有监听器。"""

    source_type: str
    source_id: str
    text: str | None = None
    run_id: str | None = None
    thread_id: str | None = None
    source_version: str | None = None
    extra: Mapping[str, Any] = field(default_factory=dict)

    def _to_mapping(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "source_type": self.source_type,
            "source_kind": self.source_type,
            "source_id": self.source_id,
        }
        if self.text is not None:
            payload["text"] = self.text
            payload["content"] = self.text
        if self.run_id is not None:
            payload["run_id"] = self.run_id
        if self.thread_id is not None:
            payload["thread_id"] = self.thread_id
        if self.source_version is not None:
            payload["source_version"] = self.source_version
        for key, value in self.extra.items():
            payload.setdefault(key, value)
        return payload

    def __getitem__(self, key: str) -> Any:
        return self._to_mapping()[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._to_mapping())

    def __len__(self) -> int:
        return len(self._to_mapping())


class RunSourceExtractionListener(Protocol):
    """运行/空间来源提炼回调协议：供上游域解耦投递待提炼来源引用或文本。"""

    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun | None,
        sources: Sequence[Mapping[str, Any]],
    ) -> None: ...


class RunInboxDeliveryProvider(Protocol):
    """运行态收件箱投递准备协议：模型调用前按严格队首 FIFO 准备到期事件。

    实现可持久化超大事件溢出产物并隔离单条毒丸/退避故障；事件消费确认仍延后至步骤提交同事务的 RunInboxAckProvider。
    """

    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun,
        *,
        max_tokens: int | None = None,
        artifact_settings: ArtifactStorageSettings | None = None,
    ) -> list[dict[str, Any]]: ...


class RunInboxAckProvider(Protocol):
    """运行态收件箱原子确认协议：在步骤提交同一事务内将已注入模型的事件标记为已消费。"""

    async def __call__(self, db: AsyncSession, run: AgentRun, event_ids: Sequence[str]) -> int: ...


RunBlackboardProvider = Callable[[AsyncSession, AgentRun, int], Awaitable[dict[str, Any] | None]]


@dataclass(frozen=True, slots=True)
class RunAccessDecision:
    can_read: bool = False
    can_steer: bool = False
    can_cancel: bool = False
    can_approve: bool = False
    denial_reason: str | None = None


class RunAccessPolicy(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision | None: ...


class RunExecutionPolicy(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> bool | None: ...


class SessionSupervisionCancelHook(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        session_id: str,
        *,
        actor_id: int,
        trigger_run_id: str | None = None,
    ) -> None: ...


class CheckpointPointerStore(Protocol):
    async def read(self, db: AsyncSession, run: AgentRun) -> str | None: ...

    async def write(self, db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None: ...

    async def validate_thread_owner(
        self,
        db: AsyncSession,
        owner_id: int,
        thread_id: str,
        *,
        session_id: str | None,
        agent_id: int | None,
        space_id: str | None = None,
    ) -> bool | None: ...


def new_trace_id() -> str:
    """生成 32 位十六进制 W3C Trace ID。"""
    return uuid4().hex




_RUN_CLAIM_GUARDS: PluginRegistry[str, RunClaimGuard] = PluginRegistry("runtime.contracts.run_claim_guards")
_RUN_STATE_LISTENERS: PluginRegistry[str, RunStateListener] = PluginRegistry("runtime.contracts.run_state_listeners")
_QUEUED_RUN_UPDATED_LISTENERS: PluginRegistry[str, QueuedRunUpdatedListener] = PluginRegistry(
    "runtime.contracts.queued_run_updated_listeners"
)
_RUN_DISPATCH_FILTERS: PluginRegistry[str, RunDispatchFilter] = PluginRegistry("runtime.contracts.run_dispatch_filters")
_INTERRUPT_PERSISTED_LISTENERS: PluginRegistry[str, InterruptPersistedListener] = PluginRegistry(
    "runtime.contracts.interrupt_persisted_listeners"
)
_INTERRUPT_RESOLVED_LISTENERS: PluginRegistry[str, InterruptResolvedListener] = PluginRegistry(
    "runtime.contracts.interrupt_resolved_listeners"
)
_RUN_COMPLETION_GUARDS: PluginRegistry[str, RunCompletionGuard] = PluginRegistry("runtime.contracts.run_completion_guards")
_RUN_COMPLETION_HOOKS: PluginRegistry[str, RunCompletionHook] = PluginRegistry("runtime.contracts.run_completion_hooks")
_RUN_CONTEXT_PROVIDERS: PluginRegistry[str, RunContextProvider] = PluginRegistry("runtime.contracts.run_context_providers")
_WIRE_REQUEST_ENRICHERS: PluginRegistry[str, WireRequestEnricher] = PluginRegistry("runtime.contracts.wire_request_enrichers")
_RUN_SOURCE_EXTRACTION_LISTENERS: PluginRegistry[str, RunSourceExtractionListener] = PluginRegistry(
    "runtime.contracts.run_source_extraction_listeners"
)
_RUN_INBOX_DELIVERY_PROVIDERS: PluginRegistry[str, RunInboxDeliveryProvider] = PluginRegistry(
    "runtime.contracts.run_inbox_delivery_providers"
)
_RUN_INBOX_ACK_PROVIDERS: PluginRegistry[str, RunInboxAckProvider] = PluginRegistry("runtime.contracts.run_inbox_ack_providers")
_RUN_BLACKBOARD_PROVIDERS: PluginRegistry[str, RunBlackboardProvider] = PluginRegistry(
    "runtime.contracts.run_blackboard_providers"
)
_CHECKPOINT_POINTER_STORES: PluginRegistry[str, CheckpointPointerStore] = PluginRegistry(
    "runtime.contracts.checkpoint_pointer_stores"
)
_RUN_ACCESS_POLICIES: PluginRegistry[str, RunAccessPolicy] = PluginRegistry("runtime.contracts.run_access_policies")
_RUN_EXECUTION_POLICIES: PluginRegistry[str, RunExecutionPolicy] = PluginRegistry("runtime.contracts.run_execution_policies")
_SESSION_SUPERVISION_CANCEL_HOOKS: PluginRegistry[str, SessionSupervisionCancelHook] = PluginRegistry(
    "runtime.contracts.session_supervision_cancel_hooks"
)
_TASK_LEDGER_SYNC_HOOKS: PluginRegistry[str, TaskLedgerSyncHook] = PluginRegistry(
    "runtime.contracts.task_ledger_sync_hooks"
)


def register_run_access_policy(name: str, policy: RunAccessPolicy) -> None:
    _RUN_ACCESS_POLICIES.register(name, policy)


def unregister_run_access_policy(name: str) -> None:
    _RUN_ACCESS_POLICIES.unregister(name)


async def evaluate_run_access(db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision | None:
    """调用已注册跨域策略计算 actor 对运行的读/引导/取消/审批权限；返回 None 表示走默认所有者规则。"""
    for policy in _RUN_ACCESS_POLICIES.values():
        decision = await policy(db, run, actor_id)
        if decision is not None:
            return decision
    return None


def register_run_execution_policy(name: str, policy: RunExecutionPolicy) -> None:
    _RUN_EXECUTION_POLICIES.register(name, policy)


def unregister_run_execution_policy(name: str) -> None:
    _RUN_EXECUTION_POLICIES.unregister(name)


def register_session_supervision_cancel_hook(name: str, hook: SessionSupervisionCancelHook) -> None:
    _SESSION_SUPERVISION_CANCEL_HOOKS.register(name, hook)


def unregister_session_supervision_cancel_hook(name: str) -> None:
    _SESSION_SUPERVISION_CANCEL_HOOKS.unregister(name)


def iter_session_supervision_cancel_hooks() -> tuple[SessionSupervisionCancelHook, ...]:
    return _SESSION_SUPERVISION_CANCEL_HOOKS.values()


async def invoke_session_supervision_cancel_hooks(
    db: AsyncSession,
    session_id: str,
    *,
    actor_id: int,
    trigger_run_id: str | None = None,
) -> int:
    """调用已注册的会话级监督树取消回调（runtime 域与 sessions 域解耦）。"""
    hooks = iter_session_supervision_cancel_hooks()
    for hook in hooks:
        await hook(db, session_id, actor_id=actor_id, trigger_run_id=trigger_run_id)
    return len(hooks)


async def evaluate_run_execution_allowed(db: AsyncSession, run: AgentRun) -> bool | None:
    """调用全部已注册跨域策略校验在跑 Run 是否仍具备执行授权；任一域拒绝即 fail-closed 返回 False，无适用域返回 None。"""
    explicitly_allowed = False
    for policy in _RUN_EXECUTION_POLICIES.values():
        allowed = await policy(db, run)
        if allowed is False:
            return False
        if allowed is True:
            explicitly_allowed = True
    return True if explicitly_allowed else None


def register_run_claim_guard(name: str, guard: RunClaimGuard) -> None:
    _RUN_CLAIM_GUARDS.register(name, guard)


def unregister_run_claim_guard(name: str) -> None:
    _RUN_CLAIM_GUARDS.unregister(name)


def iter_run_claim_guards() -> tuple[RunClaimGuard, ...]:
    return _RUN_CLAIM_GUARDS.values()


def register_run_state_listener(name: str, listener: RunStateListener) -> None:
    _RUN_STATE_LISTENERS.register(name, listener)


def unregister_run_state_listener(name: str) -> None:
    _RUN_STATE_LISTENERS.unregister(name)


def iter_run_state_listeners() -> tuple[RunStateListener, ...]:
    return _RUN_STATE_LISTENERS.values()


def register_queued_run_updated_listener(name: str, listener: QueuedRunUpdatedListener) -> None:
    _QUEUED_RUN_UPDATED_LISTENERS.register(name, listener)


def unregister_queued_run_updated_listener(name: str) -> None:
    _QUEUED_RUN_UPDATED_LISTENERS.unregister(name)


def iter_queued_run_updated_listeners() -> tuple[QueuedRunUpdatedListener, ...]:
    return _QUEUED_RUN_UPDATED_LISTENERS.values()


def register_run_dispatch_filter(name: str, dispatch_filter: RunDispatchFilter) -> None:
    _RUN_DISPATCH_FILTERS.register(name, dispatch_filter)


def unregister_run_dispatch_filter(name: str) -> None:
    _RUN_DISPATCH_FILTERS.unregister(name)


def iter_run_dispatch_filters() -> tuple[RunDispatchFilter, ...]:
    return _RUN_DISPATCH_FILTERS.values()


def register_interrupt_persisted_listener(name: str, listener: InterruptPersistedListener) -> None:
    _INTERRUPT_PERSISTED_LISTENERS.register(name, listener)


def iter_interrupt_persisted_listeners() -> tuple[InterruptPersistedListener, ...]:
    return _INTERRUPT_PERSISTED_LISTENERS.values()


def register_interrupt_resolved_listener(name: str, listener: InterruptResolvedListener) -> None:
    _INTERRUPT_RESOLVED_LISTENERS.register(name, listener)


def unregister_interrupt_resolved_listener(name: str) -> None:
    _INTERRUPT_RESOLVED_LISTENERS.unregister(name)


def iter_interrupt_resolved_listeners() -> tuple[InterruptResolvedListener, ...]:
    return _INTERRUPT_RESOLVED_LISTENERS.values()


def register_run_completion_guard(name: str, guard: RunCompletionGuard) -> None:
    _RUN_COMPLETION_GUARDS.register(name, guard)


def unregister_run_completion_guard(name: str) -> None:
    _RUN_COMPLETION_GUARDS.unregister(name)


def iter_run_completion_guards() -> tuple[RunCompletionGuard, ...]:
    return _RUN_COMPLETION_GUARDS.values()


def register_run_completion_hook(name: str, hook: RunCompletionHook) -> None:
    _RUN_COMPLETION_HOOKS.register(name, hook)


def unregister_run_completion_hook(name: str) -> None:
    _RUN_COMPLETION_HOOKS.unregister(name)


def iter_run_completion_hooks() -> tuple[RunCompletionHook, ...]:
    ordered: list[RunCompletionHook] = []
    priority_names = ("artifacts_promotion", "artifacts")
    for name in priority_names:
        if name in _RUN_COMPLETION_HOOKS:
            ordered.append(_RUN_COMPLETION_HOOKS[name])
    for name, hook in _RUN_COMPLETION_HOOKS.items():
        if name not in priority_names:
            ordered.append(hook)
    return tuple(ordered)


def register_run_context_provider(name: str, provider: RunContextProvider) -> None:
    _RUN_CONTEXT_PROVIDERS.register(name, provider)


def iter_run_context_providers() -> tuple[RunContextProvider, ...]:
    return _RUN_CONTEXT_PROVIDERS.values()


def register_wire_request_enricher(name: str, enricher: WireRequestEnricher) -> None:
    _WIRE_REQUEST_ENRICHERS.register(name, enricher)


def unregister_wire_request_enricher(name: str) -> None:
    _WIRE_REQUEST_ENRICHERS.unregister(name)


def iter_wire_request_enrichers() -> tuple[WireRequestEnricher, ...]:
    return _WIRE_REQUEST_ENRICHERS.values()


def register_task_ledger_sync_hook(name: str, hook: TaskLedgerSyncHook) -> None:
    _TASK_LEDGER_SYNC_HOOKS.register(name, hook)


def unregister_task_ledger_sync_hook(name: str) -> None:
    _TASK_LEDGER_SYNC_HOOKS.unregister(name)


def iter_task_ledger_sync_hooks() -> tuple[TaskLedgerSyncHook, ...]:
    return _TASK_LEDGER_SYNC_HOOKS.values()


def register_run_source_extraction_listener(name: str, listener: RunSourceExtractionListener) -> None:
    _RUN_SOURCE_EXTRACTION_LISTENERS.register(name, listener)


def unregister_run_source_extraction_listener(name: str) -> None:
    _RUN_SOURCE_EXTRACTION_LISTENERS.unregister(name)


def iter_run_source_extraction_listeners() -> tuple[RunSourceExtractionListener, ...]:
    return _RUN_SOURCE_EXTRACTION_LISTENERS.values()


def register_run_inbox_delivery_provider(name: str, provider: RunInboxDeliveryProvider) -> None:
    _RUN_INBOX_DELIVERY_PROVIDERS.register(name, provider)


def unregister_run_inbox_delivery_provider(name: str) -> None:
    _RUN_INBOX_DELIVERY_PROVIDERS.unregister(name)


def iter_run_inbox_delivery_providers() -> tuple[RunInboxDeliveryProvider, ...]:
    return _RUN_INBOX_DELIVERY_PROVIDERS.values()


def register_run_inbox_ack_provider(name: str, provider: RunInboxAckProvider) -> None:
    _RUN_INBOX_ACK_PROVIDERS.register(name, provider)


def unregister_run_inbox_ack_provider(name: str) -> None:
    _RUN_INBOX_ACK_PROVIDERS.unregister(name)


def iter_run_inbox_ack_providers() -> tuple[RunInboxAckProvider, ...]:
    return _RUN_INBOX_ACK_PROVIDERS.values()


def register_run_blackboard_provider(name: str, provider: RunBlackboardProvider) -> None:
    _RUN_BLACKBOARD_PROVIDERS.register(name, provider)


def unregister_run_blackboard_provider(name: str) -> None:
    _RUN_BLACKBOARD_PROVIDERS.unregister(name)


def iter_run_blackboard_providers() -> tuple[RunBlackboardProvider, ...]:
    return _RUN_BLACKBOARD_PROVIDERS.values()


def register_checkpoint_pointer_store(name: str, store: CheckpointPointerStore) -> None:
    _CHECKPOINT_POINTER_STORES.register(name, store)


async def read_committed_checkpoint(db: AsyncSession, run: AgentRun) -> str | None:
    for store in _CHECKPOINT_POINTER_STORES.values():
        found = await store.read(db, run)
        if found is not None:
            return found
    return None


async def write_committed_checkpoint(db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
    for store in _CHECKPOINT_POINTER_STORES.values():
        await store.write(db, run, checkpoint_id)


def _all_run_hook_registries() -> tuple[PluginRegistry[str, Any], ...]:
    return (
        _RUN_CLAIM_GUARDS,
        _RUN_STATE_LISTENERS,
        _QUEUED_RUN_UPDATED_LISTENERS,
        _RUN_DISPATCH_FILTERS,
        _INTERRUPT_PERSISTED_LISTENERS,
        _INTERRUPT_RESOLVED_LISTENERS,
        _RUN_COMPLETION_GUARDS,
        _RUN_COMPLETION_HOOKS,
        _RUN_CONTEXT_PROVIDERS,
        _WIRE_REQUEST_ENRICHERS,
        _RUN_SOURCE_EXTRACTION_LISTENERS,
        _RUN_INBOX_DELIVERY_PROVIDERS,
        _RUN_INBOX_ACK_PROVIDERS,
        _RUN_BLACKBOARD_PROVIDERS,
        _CHECKPOINT_POINTER_STORES,
        _RUN_ACCESS_POLICIES,
        _RUN_EXECUTION_POLICIES,
        _SESSION_SUPERVISION_CANCEL_HOOKS,
        _TASK_LEDGER_SYNC_HOOKS,
    )


def snapshot_run_hook_registrations() -> dict[str, tuple[str, ...]]:
    """返回所有运行核心钩子注册表的确定性顺序快照（用于装配验收与重复注册检测）。"""
    return {
        "run_claim_guards": _RUN_CLAIM_GUARDS.keys(),
        "run_state_listeners": _RUN_STATE_LISTENERS.keys(),
        "queued_run_updated_listeners": _QUEUED_RUN_UPDATED_LISTENERS.keys(),
        "run_dispatch_filters": _RUN_DISPATCH_FILTERS.keys(),
        "interrupt_persisted_listeners": _INTERRUPT_PERSISTED_LISTENERS.keys(),
        "interrupt_resolved_listeners": _INTERRUPT_RESOLVED_LISTENERS.keys(),
        "run_completion_guards": _RUN_COMPLETION_GUARDS.keys(),
        "run_completion_hooks": _RUN_COMPLETION_HOOKS.keys(),
        "run_context_providers": _RUN_CONTEXT_PROVIDERS.keys(),
        "wire_request_enrichers": _WIRE_REQUEST_ENRICHERS.keys(),
        "run_source_extraction_listeners": _RUN_SOURCE_EXTRACTION_LISTENERS.keys(),
        "run_inbox_delivery_providers": _RUN_INBOX_DELIVERY_PROVIDERS.keys(),
        "run_inbox_ack_providers": _RUN_INBOX_ACK_PROVIDERS.keys(),
        "run_blackboard_providers": _RUN_BLACKBOARD_PROVIDERS.keys(),
        "checkpoint_pointer_stores": _CHECKPOINT_POINTER_STORES.keys(),
        "run_access_policies": _RUN_ACCESS_POLICIES.keys(),
        "run_execution_policies": _RUN_EXECUTION_POLICIES.keys(),
        "session_supervision_cancel_hooks": _SESSION_SUPERVISION_CANCEL_HOOKS.keys(),
        "task_ledger_sync_hooks": _TASK_LEDGER_SYNC_HOOKS.keys(),
    }


def clear_run_hook_registrations() -> None:
    """清空所有运行核心钩子注册表（仅供隔离测试重置装配态，冻结后禁止修改）。"""
    assert_plugin_registries_mutable()
    for registry in _all_run_hook_registries():
        registry.clear()


def capture_run_hook_registries() -> tuple[dict[str, Any], ...]:
    """捕获所有运行核心钩子注册表的浅拷贝，配合 restore_run_hook_registries 实现测试隔离恢复。"""
    return tuple(registry.capture() for registry in _all_run_hook_registries())


def restore_run_hook_registries(captured: tuple[dict[str, Any], ...]) -> None:
    """将所有运行核心钩子注册表恢复到先前捕获的精确状态（受统一冻结态硬约束保护）。"""
    assert_plugin_registries_mutable()
    registries = _all_run_hook_registries()
    if len(captured) != len(registries):
        raise ValueError("捕获的钩子注册表数量不匹配")
    for registry, saved in zip(registries, captured, strict=True):
        registry.restore(saved)


class DelegationDeliveriesBuilder(Protocol):
    """子代理委派结果构建单一真相源契约（正常唤醒、崩溃接管恢复与后台收件箱共享同一交付物/长文本落盘构建逻辑）。"""

    async def __call__(
        self,
        db: AsyncSession,
        children: Sequence[AgentRun],
        *,
        artifact_settings: ArtifactStorageSettings | None = None,
    ) -> list[dict[str, Any]]: ...


_DELEGATION_DELIVERIES_BUILDER: PluginSlot[DelegationDeliveriesBuilder] = PluginSlot(
    "runtime.contracts.delegation_deliveries_builder"
)


def register_delegation_deliveries_builder(builder: DelegationDeliveriesBuilder | None) -> None:
    _DELEGATION_DELIVERIES_BUILDER.set(builder)


def get_delegation_deliveries_builder() -> DelegationDeliveriesBuilder | None:
    return _DELEGATION_DELIVERIES_BUILDER.get()


async def validate_checkpoint_thread_owner(
    db: AsyncSession,
    owner_id: int,
    thread_id: str,
    *,
    session_id: str | None,
    agent_id: int | None,
    space_id: str | None = None,
) -> bool | None:
    """校验 thread_id 归属；返回 True 表示已由某业务域确认合法，False 表示明确拒绝，None 表示未命中任何域记录。"""
    for store in _CHECKPOINT_POINTER_STORES.values():
        verdict = await store.validate_thread_owner(
            db,
            owner_id,
            thread_id,
            session_id=session_id,
            agent_id=agent_id,
            space_id=space_id,
        )
        if verdict is not None:
            return verdict
    return None
