import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import uuid4

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.core.settings import ArtifactStorageSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt


class RunClaimGuard(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> None: ...


class RunStateListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None: ...


class RunDispatchFilter(Protocol):
    def __call__(self) -> ColumnElement[bool]: ...


class InterruptPersistedListener(Protocol):
    async def __call__(self, db: AsyncSession, interrupt: RunInterrupt) -> None: ...


class InterruptResolvedListener(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt) -> None: ...


class RunAccessGuard(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun, actor_id: int) -> bool: ...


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


@dataclass(frozen=True, slots=True)
class ContextDocumentItem:
    source: str
    content: str
    title: str | None = None
    metadata: dict[str, object] | None = None


@dataclass(frozen=True, slots=True)
class RunContextContribution:
    header: str
    documents: tuple[ContextDocumentItem, ...]
    guidance: str | None = None


class RunContextProvider(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun,
        *,
        catalog_model: ModelCatalog | None,
        resume: bool,
    ) -> list[RunContextContribution]: ...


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
    ) -> bool | None: ...


@dataclass(frozen=True, slots=True)
class TraceSpanStart:
    id: str
    trace_id: str
    span_id: str
    run_id: str
    owner_id: int
    span_kind: str
    name: str
    started_at_ms: int
    parent_span_id: str | None = None
    parent_run_id: str | None = None
    session_id: str | None = None
    agent_id: int | None = None
    automation_id: str | None = None
    step_index: int | None = None
    model_id: int | None = None
    provider_id: int | None = None
    model_name: str | None = None
    tool_call_id: str | None = None
    call_kind: str | None = None
    checkpoint_id: str | None = None
    forkable: bool = False
    start_event_seq: int | None = None
    attributes: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class TraceSpanEnd:
    id: str
    run_id: str
    status: str | None = None
    ended_at_ms: int | None = None
    duration_ms: int | None = None
    failure_code: str | None = None
    ttft_ms: int | None = None
    model_id: int | None = None
    provider_id: int | None = None
    model_name: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_input_tokens: int | None = None
    reasoning_tokens: int | None = None
    total_tokens: int | None = None
    checkpoint_id: str | None = None
    forkable: bool | None = None
    end_event_seq: int | None = None
    attributes: dict[str, Any] | None = None


class RunTraceObserver(Protocol):
    async def on_span_start(self, span: TraceSpanStart) -> None: ...

    async def on_span_end(self, span: TraceSpanEnd) -> None: ...

    async def flush(self) -> None: ...


def new_trace_id() -> str:
    return uuid4().hex


def new_span_id() -> str:
    return uuid4().hex[:16]


def now_ms() -> int:
    return int(time.time() * 1000)


_RUN_CLAIM_GUARDS: dict[str, RunClaimGuard] = {}
_RUN_STATE_LISTENERS: dict[str, RunStateListener] = {}
_RUN_DISPATCH_FILTERS: dict[str, RunDispatchFilter] = {}
_INTERRUPT_PERSISTED_LISTENERS: dict[str, InterruptPersistedListener] = {}
_INTERRUPT_RESOLVED_LISTENERS: dict[str, InterruptResolvedListener] = {}
_RUN_ACCESS_GUARDS: dict[str, RunAccessGuard] = {}
_RUN_COMPLETION_GUARDS: dict[str, RunCompletionGuard] = {}
_RUN_COMPLETION_HOOKS: dict[str, RunCompletionHook] = {}
_RUN_CONTEXT_PROVIDERS: dict[str, RunContextProvider] = {}
_CHECKPOINT_POINTER_STORES: dict[str, CheckpointPointerStore] = {}
_RUN_TRACE_OBSERVERS: dict[str, RunTraceObserver] = {}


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


def register_interrupt_resolved_listener(name: str, listener: InterruptResolvedListener) -> None:
    _INTERRUPT_RESOLVED_LISTENERS[name] = listener


def unregister_interrupt_resolved_listener(name: str) -> None:
    _INTERRUPT_RESOLVED_LISTENERS.pop(name, None)


def iter_interrupt_resolved_listeners() -> tuple[InterruptResolvedListener, ...]:
    return tuple(_INTERRUPT_RESOLVED_LISTENERS.values())


def register_run_access_guard(name: str, guard: RunAccessGuard) -> None:
    _RUN_ACCESS_GUARDS[name] = guard


def iter_run_access_guards() -> tuple[RunAccessGuard, ...]:
    return tuple(_RUN_ACCESS_GUARDS.values())


def register_run_completion_guard(name: str, guard: RunCompletionGuard) -> None:
    _RUN_COMPLETION_GUARDS[name] = guard


def unregister_run_completion_guard(name: str) -> None:
    _RUN_COMPLETION_GUARDS.pop(name, None)


def iter_run_completion_guards() -> tuple[RunCompletionGuard, ...]:
    return tuple(_RUN_COMPLETION_GUARDS.values())


def register_run_completion_hook(name: str, hook: RunCompletionHook) -> None:
    _RUN_COMPLETION_HOOKS[name] = hook


def unregister_run_completion_hook(name: str) -> None:
    _RUN_COMPLETION_HOOKS.pop(name, None)


def iter_run_completion_hooks() -> tuple[RunCompletionHook, ...]:
    return tuple(_RUN_COMPLETION_HOOKS.values())


def register_run_context_provider(name: str, provider: RunContextProvider) -> None:
    _RUN_CONTEXT_PROVIDERS[name] = provider


def iter_run_context_providers() -> tuple[RunContextProvider, ...]:
    return tuple(_RUN_CONTEXT_PROVIDERS.values())


def register_checkpoint_pointer_store(name: str, store: CheckpointPointerStore) -> None:
    _CHECKPOINT_POINTER_STORES[name] = store


async def read_committed_checkpoint(db: AsyncSession, run: AgentRun) -> str | None:
    for store in tuple(_CHECKPOINT_POINTER_STORES.values()):
        found = await store.read(db, run)
        if found is not None:
            return found
    return None


async def write_committed_checkpoint(db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
    for store in tuple(_CHECKPOINT_POINTER_STORES.values()):
        await store.write(db, run, checkpoint_id)


async def validate_checkpoint_thread_owner(
    db: AsyncSession,
    owner_id: int,
    thread_id: str,
    *,
    session_id: str | None,
    agent_id: int | None,
) -> bool | None:
    """校验 thread_id 归属；返回 True 表示已由某业务域确认合法，False 表示明确拒绝，None 表示未命中任何域记录。"""
    for store in tuple(_CHECKPOINT_POINTER_STORES.values()):
        verdict = await store.validate_thread_owner(
            db,
            owner_id,
            thread_id,
            session_id=session_id,
            agent_id=agent_id,
        )
        if verdict is not None:
            return verdict
    return None


def register_run_trace_observer(name: str, observer: RunTraceObserver) -> None:
    _RUN_TRACE_OBSERVERS[name] = observer


def unregister_run_trace_observer(name: str) -> None:
    _RUN_TRACE_OBSERVERS.pop(name, None)


def iter_run_trace_observers() -> tuple[RunTraceObserver, ...]:
    return tuple(_RUN_TRACE_OBSERVERS.values())


async def emit_span_start(span: TraceSpanStart) -> None:
    for observer in iter_run_trace_observers():
        try:
            await observer.on_span_start(span)
        except Exception as exc:
            logger.warning(
                "追踪观察器 on_span_start 异常（已降级放行）run_id={} span_id={} err={}",
                span.run_id,
                span.span_id,
                type(exc).__name__,
            )


async def emit_span_end(span: TraceSpanEnd) -> None:
    for observer in iter_run_trace_observers():
        try:
            await observer.on_span_end(span)
        except Exception as exc:
            logger.warning(
                "追踪观察器 on_span_end 异常（已降级放行）run_id={} span_record_id={} err={}",
                span.run_id,
                span.id,
                type(exc).__name__,
            )


async def flush_trace_observers() -> None:
    for observer in iter_run_trace_observers():
        try:
            await observer.flush()
        except Exception as exc:
            logger.warning("追踪观察器 flush 异常（已降级放行）err={}", type(exc).__name__)
