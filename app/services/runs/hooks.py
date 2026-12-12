import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import NAMESPACE_URL, uuid4, uuid5

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.core.enums.observability import SpanStatus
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
class RunTraceScope:
    """单次运行的追踪上下文，统一收敛透传给下层组件的所有追踪字段。"""

    trace_id: str
    run_id: str
    owner_id: int
    parent_span_id: str
    parent_run_id: str | None = None
    session_id: str | None = None
    agent_id: int | None = None
    automation_id: str | None = None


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
    attributes: dict[str, Any] | None = None
    # 可选信封字段：用于跨进程关闭（如 API 进程关闭 Worker 创建的 Interrupt Span）时独立重建 OTLP Span
    trace_id: str | None = None
    span_id: str | None = None
    parent_span_id: str | None = None
    span_kind: str | None = None
    name: str | None = None
    started_at_ms: int | None = None
    parent_run_id: str | None = None
    session_id: str | None = None
    owner_id: int | None = None
    agent_id: int | None = None
    automation_id: str | None = None


@dataclass(frozen=True, slots=True)
class TraceSpanBatchCheckpoint:
    """图节点落盘 Checkpoint 后，批量回填该步骤下各 Span 的 checkpoint_id 与可分叉标记。"""

    run_id: str
    span_record_ids: tuple[str, ...]
    checkpoint_id: str
    forkable_ids: frozenset[str] = frozenset()
    non_forkable_ids: frozenset[str] = frozenset()


@dataclass(slots=True)
class SpanHandle:
    """trace_span 上下文句柄，允许调用方在执行过程中补充状态、用量与属性。"""

    record_id: str
    span_id: str
    started_at_ms: int
    status: str | None = None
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
    attributes: dict[str, Any] | None = None


class RunTraceObserver(Protocol):
    async def on_span_start(self, span: TraceSpanStart) -> None: ...

    async def on_span_end(self, span: TraceSpanEnd) -> None: ...

    async def on_instant_span(
        self,
        span: TraceSpanStart,
        *,
        status: str,
        failure_code: str | None = None,
    ) -> None: ...

    async def on_spans_checkpointed(self, batch: TraceSpanBatchCheckpoint) -> None: ...

    async def flush(self) -> None: ...


def new_trace_id() -> str:
    return uuid4().hex


def new_span_id() -> str:
    return uuid4().hex[:16]


def run_root_span_id(run_id: str) -> str:
    """由 run_id 确定性派生 16 位十六进制根 Span ID，跨进程/子代理/中断天然对齐父子关系。"""
    return uuid5(NAMESPACE_URL, f"yp-run-span:{run_id}:root").hex[:16]


def run_span_record_id(run_id: str) -> str:
    """由 run_id 确定性派生根 Span 数据库主键，续跑时 upsert 同一条记录而非重复建根 Span。"""
    return str(uuid5(NAMESPACE_URL, f"yp-run-span-rec:{run_id}"))


def interrupt_span_id(interrupt_id: str) -> str:
    """由 interrupt_id 确定性派生 16 位十六进制 Span ID，确保跨进程关闭中断时 DB 与 OTLP 一致。"""
    return uuid5(NAMESPACE_URL, f"yp-interrupt-span:{interrupt_id}").hex[:16]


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


async def emit_instant_span(
    span: TraceSpanStart,
    *,
    status: str = SpanStatus.OK.value,
    failure_code: str | None = None,
) -> None:
    for observer in iter_run_trace_observers():
        try:
            await observer.on_instant_span(span, status=status, failure_code=failure_code)
        except Exception as exc:
            logger.warning(
                "追踪观察器 on_instant_span 异常（已降级放行）run_id={} span_id={} err={}",
                span.run_id,
                span.span_id,
                type(exc).__name__,
            )


async def emit_spans_checkpointed(batch: TraceSpanBatchCheckpoint) -> None:
    if not batch.span_record_ids:
        return
    for observer in iter_run_trace_observers():
        try:
            await observer.on_spans_checkpointed(batch)
        except Exception as exc:
            logger.warning(
                "追踪观察器 on_spans_checkpointed 异常（已降级放行）run_id={} count={} err={}",
                batch.run_id,
                len(batch.span_record_ids),
                type(exc).__name__,
            )


@asynccontextmanager
async def trace_span(
    scope: RunTraceScope | None,
    *,
    kind: str,
    name: str,
    step_index: int | None = None,
    model_id: int | None = None,
    provider_id: int | None = None,
    model_name: str | None = None,
    tool_call_id: str | None = None,
    call_kind: str | None = None,
    checkpoint_id: str | None = None,
    forkable: bool = False,
    attributes: dict[str, Any] | None = None,
    span_record_id: str | None = None,
    span_id: str | None = None,
    interrupt_exc_types: tuple[type[BaseException], ...] = (),
    error_mapper: Callable[[Exception, SpanHandle], None] | None = None,
) -> AsyncIterator[SpanHandle]:
    """结构化 Span 生命周期管理器：统一处理正常结束、取消、中断与异常收敛，杜绝悬空 RUNNING Span。"""
    started_at_ms = now_ms()
    rec_id = span_record_id or str(uuid4())
    sid = span_id or new_span_id()
    handle = SpanHandle(
        record_id=rec_id,
        span_id=sid,
        started_at_ms=started_at_ms,
        model_id=model_id,
        provider_id=provider_id,
        model_name=model_name,
        checkpoint_id=checkpoint_id,
    )
    if scope is None:
        yield handle
        return

    await emit_span_start(
        TraceSpanStart(
            id=rec_id,
            trace_id=scope.trace_id,
            span_id=sid,
            parent_span_id=scope.parent_span_id,
            run_id=scope.run_id,
            parent_run_id=scope.parent_run_id,
            session_id=scope.session_id,
            owner_id=scope.owner_id,
            agent_id=scope.agent_id,
            automation_id=scope.automation_id,
            span_kind=kind,
            name=name,
            step_index=step_index,
            started_at_ms=started_at_ms,
            model_id=model_id,
            provider_id=provider_id,
            model_name=model_name,
            tool_call_id=tool_call_id,
            call_kind=call_kind,
            checkpoint_id=checkpoint_id,
            forkable=forkable,
            attributes=attributes,
        )
    )
    cancelled = False
    try:
        yield handle
    except asyncio.CancelledError:
        cancelled = True
        handle.status = SpanStatus.CANCELLED.value
        handle.failure_code = handle.failure_code or "cancelled"
        raise
    except BaseException as exc:
        if interrupt_exc_types and isinstance(exc, interrupt_exc_types):
            handle.status = handle.status or SpanStatus.INTERRUPTED.value
        elif isinstance(exc, Exception):
            if error_mapper is not None:
                error_mapper(exc, handle)
            handle.status = handle.status or SpanStatus.ERROR.value
            handle.failure_code = handle.failure_code or type(exc).__name__
        else:
            handle.status = handle.status or SpanStatus.ERROR.value
            handle.failure_code = handle.failure_code or type(exc).__name__
        raise
    finally:
        ended_at_ms = now_ms()
        end_event = TraceSpanEnd(
            id=rec_id,
            run_id=scope.run_id,
            status=handle.status or SpanStatus.OK.value,
            ended_at_ms=ended_at_ms,
            duration_ms=max(0, ended_at_ms - started_at_ms),
            failure_code=handle.failure_code,
            ttft_ms=handle.ttft_ms,
            model_id=handle.model_id,
            provider_id=handle.provider_id,
            model_name=handle.model_name,
            input_tokens=handle.input_tokens,
            output_tokens=handle.output_tokens,
            cached_input_tokens=handle.cached_input_tokens,
            reasoning_tokens=handle.reasoning_tokens,
            total_tokens=handle.total_tokens,
            checkpoint_id=handle.checkpoint_id,
            forkable=handle.forkable,
            attributes=handle.attributes,
            trace_id=scope.trace_id,
            span_id=sid,
            parent_span_id=scope.parent_span_id,
            span_kind=kind,
            name=name,
            started_at_ms=started_at_ms,
            parent_run_id=scope.parent_run_id,
            session_id=scope.session_id,
            owner_id=scope.owner_id,
            agent_id=scope.agent_id,
            automation_id=scope.automation_id,
        )
        if cancelled:
            try:
                await asyncio.shield(emit_span_end(end_event))
            except asyncio.CancelledError:
                pass
        else:
            await emit_span_end(end_event)


async def flush_trace_observers() -> None:
    for observer in iter_run_trace_observers():
        try:
            await observer.flush()
        except Exception as exc:
            logger.warning("追踪观察器 flush 异常（已降级放行）err={}", type(exc).__name__)
