# -*- coding: utf-8 -*-
"""Runtime 内核核心契约、值对象、异常与插件钩子注册表。"""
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
from app.core.context_budget import ContextDocumentItem, ContextFragment, RunContextContribution
from app.core.enums.run import CursorPhase
from app.core.execution import (
    LeaseMonitorError,
    RootBudgetExceededError,
    RunConflictError,
    RunNotFoundError,
    parse_shanghai_naive_datetime,
)
from app.core.registry import PluginRegistry, PluginSlot
from app.core.settings import ArtifactStorageSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt
__all__ = [
    "ContextDocumentItem", "RunContextContribution", "CursorPhase",
    "LeaseMonitorError", "RootBudgetExceededError", "RunConflictError", "RunNotFoundError",
    "parse_shanghai_naive_datetime",
]
STEP_CURSOR_VERSION = 1
class UnsupportedCursorVersionError(RuntimeError):
    def __init__(self, version: Any) -> None:
        self.version = version
        super().__init__(f"不支持的步骤游标版本: {version!r}")
@dataclass(slots=True)
class StepCursor:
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
        try:
            phase = CursorPhase(str(raw.get("phase")))
        except ValueError as exc:
            raise UnsupportedCursorVersionError(f"phase={raw.get('phase')!r}") from exc
        raw_calls = raw.get("pending_tool_calls")
        wk = raw.get("wait_interrupt_kind")
        return cls(
            version=ver,
            phase=phase,
            pending_tool_calls=[dict(i) for i in raw_calls if isinstance(i, Mapping)] if isinstance(raw_calls, list) else [],
            wait_interrupt_kind=str(wk) if isinstance(wk, str) and wk else None,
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
) -> StepCursor:
    state_map = raw_state if isinstance(raw_state, Mapping) else {}
    if "cursor" in state_map and state_map["cursor"] is not None:
        if not isinstance(state_map["cursor"], Mapping):
            raise UnsupportedCursorVersionError(type(state_map["cursor"]).__name__)
        return StepCursor.from_dict(state_map["cursor"])
    guard_retries = max(0, int(state_map.get("completion_guard_retries") or 0))
    if pending_interrupt_json is not None:
        rk = pending_interrupt_json.get("kind") if isinstance(pending_interrupt_json, Mapping) else None
        return StepCursor(phase=CursorPhase.WAITING, wait_interrupt_kind=str(rk) if isinstance(rk, str) and rk else None,
            completion_guard_retries=guard_retries)
    if node_name in ("completed", "seed"):
        return StepCursor(phase=CursorPhase.COMPLETED, completion_guard_retries=guard_retries, guard_checked=True)
    if node_name == "interrupted":
        return StepCursor(phase=CursorPhase.TERMINAL, completion_guard_retries=guard_retries)
    if node_name == "model":
        return StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT, completion_guard_retries=guard_retries, guard_checked=False)
    return StepCursor(phase=CursorPhase.BEFORE_MODEL, completion_guard_retries=guard_retries)
@dataclass(frozen=True, slots=True)
class FinalResult:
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
        self, sessions: async_sessionmaker[AsyncSession], run_id: str, lease_token: str,
        task: asyncio.Task, *, poll_seconds: float, stop_event: asyncio.Event | None = None,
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
    async def __call__(self, db: AsyncSession, run: AgentRun, completed_at: datetime, *,
        artifact_settings: ArtifactStorageSettings | None = None) -> None: ...
class RunContextUnavailableError(Exception):
    def __init__(self, message: str, *, failure_code: str = "delegation_unavailable") -> None:
        super().__init__(message)
        self.failure_code = failure_code
class RunContextProvider(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, *, catalog_model: ModelCatalog | None, resume: bool) -> list[RunContextContribution]: ...
class WireRequestEnricher(Protocol):
    async def provide_fragments(self, run: AgentRun, messages: Sequence[ModelMessage], *, context_window: int | None) -> list[ContextFragment]: ...
@dataclass(frozen=True, slots=True)
class RunSourceRecord(Mapping[str, Any]):
    source_type: str
    source_id: str
    text: str | None = None
    run_id: str | None = None
    thread_id: str | None = None
    source_version: str | None = None
    extra: Mapping[str, Any] = field(default_factory=dict)
    def _to_mapping(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"source_type": self.source_type, "source_kind": self.source_type, "source_id": self.source_id}
        if self.text is not None:
            payload["text"] = payload["content"] = self.text
        for k in ("run_id", "thread_id", "source_version"):
            if (v := getattr(self, k)) is not None:
                payload[k] = v
        for k, v in self.extra.items():
            payload.setdefault(k, v)
        return payload
    def __getitem__(self, key: str) -> Any:
        return self._to_mapping()[key]
    def __iter__(self) -> Iterator[str]:
        return iter(self._to_mapping())
    def __len__(self) -> int:
        return len(self._to_mapping())
class RunSourceExtractionListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun | None, sources: Sequence[Mapping[str, Any]]) -> None: ...
class RunInboxDeliveryProvider(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, *, max_tokens: int | None = None,
        artifact_settings: ArtifactStorageSettings | None = None) -> list[dict[str, Any]]: ...
class RunInboxAckProvider(Protocol):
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
    async def __call__(self, db: AsyncSession, session_id: str, *, actor_id: int, trigger_run_id: str | None = None) -> None: ...
class CheckpointPointerStore(Protocol):
    async def read(self, db: AsyncSession, run: AgentRun) -> str | None: ...
    async def write(self, db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None: ...
    async def validate_thread_owner(
        self, db: AsyncSession, owner_id: int, thread_id: str,
        *, session_id: str | None, agent_id: int | None, space_id: str | None = None,
    ) -> bool | None: ...
class DelegationDeliveriesBuilder(Protocol):
    async def __call__(self, db: AsyncSession, children: Sequence[AgentRun], *, artifact_settings: ArtifactStorageSettings | None = None) -> list[dict[str,
        Any]]: ...
def new_trace_id() -> str:
    return uuid4().hex
_RUN_CLAIM_GUARDS: PluginRegistry[str, RunClaimGuard] = PluginRegistry("runtime.contracts.run_claim_guards")
_RUN_STATE_LISTENERS: PluginRegistry[str, RunStateListener] = PluginRegistry("runtime.contracts.run_state_listeners")
_QUEUED_RUN_UPDATED_LISTENERS: PluginRegistry[str, QueuedRunUpdatedListener] = PluginRegistry("runtime.contracts.queued_run_updated_listeners")
_RUN_DISPATCH_FILTERS: PluginRegistry[str, RunDispatchFilter] = PluginRegistry("runtime.contracts.run_dispatch_filters")
_INTERRUPT_PERSISTED_LISTENERS: PluginRegistry[str, InterruptPersistedListener] = PluginRegistry("runtime.contracts.interrupt_persisted_listeners")
_INTERRUPT_RESOLVED_LISTENERS: PluginRegistry[str, InterruptResolvedListener] = PluginRegistry("runtime.contracts.interrupt_resolved_listeners")
_RUN_COMPLETION_GUARDS: PluginRegistry[str, RunCompletionGuard] = PluginRegistry("runtime.contracts.run_completion_guards")
_RUN_COMPLETION_HOOKS: PluginRegistry[str, RunCompletionHook] = PluginRegistry("runtime.contracts.run_completion_hooks")
_RUN_CONTEXT_PROVIDERS: PluginRegistry[str, RunContextProvider] = PluginRegistry("runtime.contracts.run_context_providers")
_WIRE_REQUEST_ENRICHERS: PluginRegistry[str, WireRequestEnricher] = PluginRegistry("runtime.contracts.wire_request_enrichers")
_RUN_SOURCE_EXTRACTION_LISTENERS: PluginRegistry[str, RunSourceExtractionListener] = PluginRegistry("runtime.contracts.run_source_extraction_listeners")
_RUN_INBOX_DELIVERY_PROVIDERS: PluginRegistry[str, RunInboxDeliveryProvider] = PluginRegistry("runtime.contracts.run_inbox_delivery_providers")
_RUN_INBOX_ACK_PROVIDERS: PluginRegistry[str, RunInboxAckProvider] = PluginRegistry("runtime.contracts.run_inbox_ack_providers")
_RUN_BLACKBOARD_PROVIDERS: PluginRegistry[str, RunBlackboardProvider] = PluginRegistry("runtime.contracts.run_blackboard_providers")
_CHECKPOINT_POINTER_STORES: PluginRegistry[str, CheckpointPointerStore] = PluginRegistry("runtime.contracts.checkpoint_pointer_stores")
_RUN_ACCESS_POLICIES: PluginRegistry[str, RunAccessPolicy] = PluginRegistry("runtime.contracts.run_access_policies")
_RUN_EXECUTION_POLICIES: PluginRegistry[str, RunExecutionPolicy] = PluginRegistry("runtime.contracts.run_execution_policies")
_SESSION_SUPERVISION_CANCEL_HOOKS: PluginRegistry[str, SessionSupervisionCancelHook] = PluginRegistry("runtime.contracts.session_supervision_cancel_hooks")
_DELEGATION_DELIVERIES_BUILDER: PluginSlot[DelegationDeliveriesBuilder] = PluginSlot("runtime.contracts.delegation_deliveries_builder")
register_run_access_policy = _RUN_ACCESS_POLICIES.register
unregister_run_access_policy = _RUN_ACCESS_POLICIES.unregister
register_run_execution_policy = _RUN_EXECUTION_POLICIES.register
unregister_run_execution_policy = _RUN_EXECUTION_POLICIES.unregister
register_session_supervision_cancel_hook = _SESSION_SUPERVISION_CANCEL_HOOKS.register
register_run_claim_guard = _RUN_CLAIM_GUARDS.register
register_run_state_listener = _RUN_STATE_LISTENERS.register
unregister_run_state_listener = _RUN_STATE_LISTENERS.unregister
register_queued_run_updated_listener = _QUEUED_RUN_UPDATED_LISTENERS.register
register_run_dispatch_filter = _RUN_DISPATCH_FILTERS.register
register_interrupt_persisted_listener = _INTERRUPT_PERSISTED_LISTENERS.register
register_interrupt_resolved_listener = _INTERRUPT_RESOLVED_LISTENERS.register
register_run_completion_guard = _RUN_COMPLETION_GUARDS.register
register_run_completion_hook = _RUN_COMPLETION_HOOKS.register
register_run_context_provider = _RUN_CONTEXT_PROVIDERS.register
register_wire_request_enricher = _WIRE_REQUEST_ENRICHERS.register
unregister_wire_request_enricher = _WIRE_REQUEST_ENRICHERS.unregister
register_run_source_extraction_listener = _RUN_SOURCE_EXTRACTION_LISTENERS.register
unregister_run_source_extraction_listener = _RUN_SOURCE_EXTRACTION_LISTENERS.unregister
register_run_inbox_delivery_provider = _RUN_INBOX_DELIVERY_PROVIDERS.register
register_run_inbox_ack_provider = _RUN_INBOX_ACK_PROVIDERS.register
register_run_blackboard_provider = _RUN_BLACKBOARD_PROVIDERS.register
register_checkpoint_pointer_store = _CHECKPOINT_POINTER_STORES.register
register_delegation_deliveries_builder = _DELEGATION_DELIVERIES_BUILDER.set
get_delegation_deliveries_builder = _DELEGATION_DELIVERIES_BUILDER.get
iter_run_claim_guards = _RUN_CLAIM_GUARDS.values
iter_run_state_listeners = _RUN_STATE_LISTENERS.values
iter_queued_run_updated_listeners = _QUEUED_RUN_UPDATED_LISTENERS.values
iter_run_dispatch_filters = _RUN_DISPATCH_FILTERS.values
iter_interrupt_persisted_listeners = _INTERRUPT_PERSISTED_LISTENERS.values
iter_interrupt_resolved_listeners = _INTERRUPT_RESOLVED_LISTENERS.values
iter_run_completion_guards = _RUN_COMPLETION_GUARDS.values
iter_run_context_providers = _RUN_CONTEXT_PROVIDERS.values
iter_wire_request_enrichers = _WIRE_REQUEST_ENRICHERS.values
iter_run_source_extraction_listeners = _RUN_SOURCE_EXTRACTION_LISTENERS.values
iter_run_inbox_delivery_providers = _RUN_INBOX_DELIVERY_PROVIDERS.values
iter_run_inbox_ack_providers = _RUN_INBOX_ACK_PROVIDERS.values
iter_run_blackboard_providers = _RUN_BLACKBOARD_PROVIDERS.values
def iter_run_completion_hooks() -> tuple[RunCompletionHook, ...]:
    priority = ("artifacts_promotion", "artifacts")
    ordered = [_RUN_COMPLETION_HOOKS[n] for n in priority if n in _RUN_COMPLETION_HOOKS]
    ordered.extend(h for n, h in _RUN_COMPLETION_HOOKS.items() if n not in priority)
    return tuple(ordered)
async def evaluate_run_access(db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision | None:
    for policy in _RUN_ACCESS_POLICIES.values():
        if (decision := await policy(db, run, actor_id)) is not None:
            return decision
    return None
async def evaluate_run_execution_allowed(db: AsyncSession, run: AgentRun) -> bool | None:
    allowed_seen = False
    for policy in _RUN_EXECUTION_POLICIES.values():
        verdict = await policy(db, run)
        if verdict is False:
            return False
        if verdict is True:
            allowed_seen = True
    return True if allowed_seen else None
async def invoke_session_supervision_cancel_hooks(db: AsyncSession, session_id: str, *, actor_id: int, trigger_run_id: str | None = None) -> int:
    hooks = _SESSION_SUPERVISION_CANCEL_HOOKS.values()
    for hook in hooks:
        await hook(db, session_id, actor_id=actor_id, trigger_run_id=trigger_run_id)
    return len(hooks)
async def read_committed_checkpoint(db: AsyncSession, run: AgentRun) -> str | None:
    for store in _CHECKPOINT_POINTER_STORES.values():
        if (found := await store.read(db, run)) is not None:
            return found
    return None
async def write_committed_checkpoint(db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
    for store in _CHECKPOINT_POINTER_STORES.values():
        await store.write(db, run, checkpoint_id)
async def validate_checkpoint_thread_owner(
    db: AsyncSession, owner_id: int, thread_id: str, *, session_id: str | None, agent_id: int | None, space_id: str | None = None,
) -> bool | None:
    for store in _CHECKPOINT_POINTER_STORES.values():
        if (verdict := await store.validate_thread_owner(db, owner_id, thread_id, session_id=session_id, agent_id=agent_id, space_id=space_id)) is not None:
            return verdict
    return None
