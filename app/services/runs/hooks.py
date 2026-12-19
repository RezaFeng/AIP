from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol
from uuid import uuid4

from pydantic_ai.messages import ModelMessage
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.core.context_budget import ContextFragment
from app.core.settings import ArtifactStorageSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt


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


@dataclass(frozen=True, slots=True)
class ContextDocumentItem:
    source: str
    content: str
    title: str | None = None
    metadata: dict[str, object] | None = None
    fragment_id: str | None = None
    source_version: str | None = None
    visibility_scope: str | None = None
    layer: str | None = None
    estimated_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class RunContextContribution:
    header: str
    documents: tuple[ContextDocumentItem, ...]
    guidance: str | None = None
    layer: str = "L4"
    visibility_scope: str | None = None
    source_version: str | None = None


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
    """运行态收件箱只读窥视协议：供 harness/loop 在模型调用前读取到期收件箱事件（不修改数据库）。"""

    async def __call__(self, db: AsyncSession, run: AgentRun) -> list[dict[str, Any]]: ...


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


_RUN_CLAIM_GUARDS: dict[str, RunClaimGuard] = {}
_RUN_STATE_LISTENERS: dict[str, RunStateListener] = {}
_QUEUED_RUN_UPDATED_LISTENERS: dict[str, QueuedRunUpdatedListener] = {}
_RUN_DISPATCH_FILTERS: dict[str, RunDispatchFilter] = {}
_INTERRUPT_PERSISTED_LISTENERS: dict[str, InterruptPersistedListener] = {}
_INTERRUPT_RESOLVED_LISTENERS: dict[str, InterruptResolvedListener] = {}
_RUN_COMPLETION_GUARDS: dict[str, RunCompletionGuard] = {}
_RUN_COMPLETION_HOOKS: dict[str, RunCompletionHook] = {}
_RUN_CONTEXT_PROVIDERS: dict[str, RunContextProvider] = {}
_WIRE_REQUEST_ENRICHERS: dict[str, WireRequestEnricher] = {}
_RUN_SOURCE_EXTRACTION_LISTENERS: dict[str, RunSourceExtractionListener] = {}
_RUN_INBOX_DELIVERY_PROVIDERS: dict[str, RunInboxDeliveryProvider] = {}
_RUN_INBOX_ACK_PROVIDERS: dict[str, RunInboxAckProvider] = {}
_RUN_BLACKBOARD_PROVIDERS: dict[str, RunBlackboardProvider] = {}
_CHECKPOINT_POINTER_STORES: dict[str, CheckpointPointerStore] = {}
_RUN_ACCESS_POLICIES: dict[str, RunAccessPolicy] = {}
_RUN_EXECUTION_POLICIES: dict[str, RunExecutionPolicy] = {}
_SESSION_SUPERVISION_CANCEL_HOOKS: dict[str, SessionSupervisionCancelHook] = {}
_RUN_HOOK_REGISTRIES_FROZEN: bool = False


def _require_run_hooks_mutable() -> None:
    if _RUN_HOOK_REGISTRIES_FROZEN:
        raise RuntimeError("运行核心钩子注册表已冻结，禁止在装配完成后动态修改")


def freeze_run_hook_registries() -> None:
    """冻结所有运行核心钩子注册表，禁止启动后动态增删或清空。"""
    global _RUN_HOOK_REGISTRIES_FROZEN
    _RUN_HOOK_REGISTRIES_FROZEN = True


def unfreeze_run_hook_registries() -> None:
    """解冻运行核心钩子注册表（仅供受控测试重置使用）。"""
    global _RUN_HOOK_REGISTRIES_FROZEN
    _RUN_HOOK_REGISTRIES_FROZEN = False


def is_run_hook_registries_frozen() -> bool:
    """返回运行核心钩子注册表是否已冻结。"""
    return _RUN_HOOK_REGISTRIES_FROZEN


def register_run_access_policy(name: str, policy: RunAccessPolicy) -> None:
    _require_run_hooks_mutable()
    _RUN_ACCESS_POLICIES[name] = policy


def unregister_run_access_policy(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_ACCESS_POLICIES.pop(name, None)


async def evaluate_run_access(db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision | None:
    """调用已注册跨域策略计算 actor 对运行的读/引导/取消/审批权限；返回 None 表示走默认所有者规则。"""
    for policy in tuple(_RUN_ACCESS_POLICIES.values()):
        decision = await policy(db, run, actor_id)
        if decision is not None:
            return decision
    return None


def register_run_execution_policy(name: str, policy: RunExecutionPolicy) -> None:
    _require_run_hooks_mutable()
    _RUN_EXECUTION_POLICIES[name] = policy


def unregister_run_execution_policy(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_EXECUTION_POLICIES.pop(name, None)


def register_session_supervision_cancel_hook(name: str, hook: SessionSupervisionCancelHook) -> None:
    _require_run_hooks_mutable()
    _SESSION_SUPERVISION_CANCEL_HOOKS[name] = hook


def unregister_session_supervision_cancel_hook(name: str) -> None:
    _require_run_hooks_mutable()
    _SESSION_SUPERVISION_CANCEL_HOOKS.pop(name, None)


def iter_session_supervision_cancel_hooks() -> tuple[SessionSupervisionCancelHook, ...]:
    return tuple(_SESSION_SUPERVISION_CANCEL_HOOKS.values())


async def invoke_session_supervision_cancel_hooks(
    db: AsyncSession,
    session_id: str,
    *,
    actor_id: int,
    trigger_run_id: str | None = None,
) -> int:
    """调用已注册的会话级监督树取消回调（runs 域与 sessions 域解耦）。"""
    hooks = iter_session_supervision_cancel_hooks()
    for hook in hooks:
        await hook(db, session_id, actor_id=actor_id, trigger_run_id=trigger_run_id)
    return len(hooks)


async def evaluate_run_execution_allowed(db: AsyncSession, run: AgentRun) -> bool | None:
    """调用全部已注册跨域策略校验在跑 Run 是否仍具备执行授权；任一域拒绝即 fail-closed 返回 False，无适用域返回 None。"""
    explicitly_allowed = False
    for policy in tuple(_RUN_EXECUTION_POLICIES.values()):
        allowed = await policy(db, run)
        if allowed is False:
            return False
        if allowed is True:
            explicitly_allowed = True
    return True if explicitly_allowed else None


def register_run_claim_guard(name: str, guard: RunClaimGuard) -> None:
    _require_run_hooks_mutable()
    _RUN_CLAIM_GUARDS[name] = guard


def unregister_run_claim_guard(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_CLAIM_GUARDS.pop(name, None)


def iter_run_claim_guards() -> tuple[RunClaimGuard, ...]:
    return tuple(_RUN_CLAIM_GUARDS.values())


def register_run_state_listener(name: str, listener: RunStateListener) -> None:
    _require_run_hooks_mutable()
    _RUN_STATE_LISTENERS[name] = listener


def unregister_run_state_listener(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_STATE_LISTENERS.pop(name, None)


def iter_run_state_listeners() -> tuple[RunStateListener, ...]:
    return tuple(_RUN_STATE_LISTENERS.values())


def register_queued_run_updated_listener(name: str, listener: QueuedRunUpdatedListener) -> None:
    _require_run_hooks_mutable()
    _QUEUED_RUN_UPDATED_LISTENERS[name] = listener


def unregister_queued_run_updated_listener(name: str) -> None:
    _require_run_hooks_mutable()
    _QUEUED_RUN_UPDATED_LISTENERS.pop(name, None)


def iter_queued_run_updated_listeners() -> tuple[QueuedRunUpdatedListener, ...]:
    return tuple(_QUEUED_RUN_UPDATED_LISTENERS.values())


def register_run_dispatch_filter(name: str, dispatch_filter: RunDispatchFilter) -> None:
    _require_run_hooks_mutable()
    _RUN_DISPATCH_FILTERS[name] = dispatch_filter


def unregister_run_dispatch_filter(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_DISPATCH_FILTERS.pop(name, None)


def iter_run_dispatch_filters() -> tuple[RunDispatchFilter, ...]:
    return tuple(_RUN_DISPATCH_FILTERS.values())


def register_interrupt_persisted_listener(name: str, listener: InterruptPersistedListener) -> None:
    _require_run_hooks_mutable()
    _INTERRUPT_PERSISTED_LISTENERS[name] = listener


def iter_interrupt_persisted_listeners() -> tuple[InterruptPersistedListener, ...]:
    return tuple(_INTERRUPT_PERSISTED_LISTENERS.values())


def register_interrupt_resolved_listener(name: str, listener: InterruptResolvedListener) -> None:
    _require_run_hooks_mutable()
    _INTERRUPT_RESOLVED_LISTENERS[name] = listener


def unregister_interrupt_resolved_listener(name: str) -> None:
    _require_run_hooks_mutable()
    _INTERRUPT_RESOLVED_LISTENERS.pop(name, None)


def iter_interrupt_resolved_listeners() -> tuple[InterruptResolvedListener, ...]:
    return tuple(_INTERRUPT_RESOLVED_LISTENERS.values())


def register_run_completion_guard(name: str, guard: RunCompletionGuard) -> None:
    _require_run_hooks_mutable()
    _RUN_COMPLETION_GUARDS[name] = guard


def unregister_run_completion_guard(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_COMPLETION_GUARDS.pop(name, None)


def iter_run_completion_guards() -> tuple[RunCompletionGuard, ...]:
    return tuple(_RUN_COMPLETION_GUARDS.values())


def register_run_completion_hook(name: str, hook: RunCompletionHook) -> None:
    _require_run_hooks_mutable()
    _RUN_COMPLETION_HOOKS[name] = hook


def unregister_run_completion_hook(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_COMPLETION_HOOKS.pop(name, None)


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
    _require_run_hooks_mutable()
    _RUN_CONTEXT_PROVIDERS[name] = provider


def iter_run_context_providers() -> tuple[RunContextProvider, ...]:
    return tuple(_RUN_CONTEXT_PROVIDERS.values())


def register_wire_request_enricher(name: str, enricher: WireRequestEnricher) -> None:
    _require_run_hooks_mutable()
    _WIRE_REQUEST_ENRICHERS[name] = enricher


def unregister_wire_request_enricher(name: str) -> None:
    _require_run_hooks_mutable()
    _WIRE_REQUEST_ENRICHERS.pop(name, None)


def iter_wire_request_enrichers() -> tuple[WireRequestEnricher, ...]:
    return tuple(_WIRE_REQUEST_ENRICHERS.values())


def register_run_source_extraction_listener(name: str, listener: RunSourceExtractionListener) -> None:
    _require_run_hooks_mutable()
    _RUN_SOURCE_EXTRACTION_LISTENERS[name] = listener


def unregister_run_source_extraction_listener(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_SOURCE_EXTRACTION_LISTENERS.pop(name, None)


def iter_run_source_extraction_listeners() -> tuple[RunSourceExtractionListener, ...]:
    return tuple(_RUN_SOURCE_EXTRACTION_LISTENERS.values())


def register_run_inbox_delivery_provider(name: str, provider: RunInboxDeliveryProvider) -> None:
    _require_run_hooks_mutable()
    _RUN_INBOX_DELIVERY_PROVIDERS[name] = provider


def unregister_run_inbox_delivery_provider(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_INBOX_DELIVERY_PROVIDERS.pop(name, None)


def iter_run_inbox_delivery_providers() -> tuple[RunInboxDeliveryProvider, ...]:
    return tuple(_RUN_INBOX_DELIVERY_PROVIDERS.values())


def register_run_inbox_ack_provider(name: str, provider: RunInboxAckProvider) -> None:
    _require_run_hooks_mutable()
    _RUN_INBOX_ACK_PROVIDERS[name] = provider


def unregister_run_inbox_ack_provider(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_INBOX_ACK_PROVIDERS.pop(name, None)


def iter_run_inbox_ack_providers() -> tuple[RunInboxAckProvider, ...]:
    return tuple(_RUN_INBOX_ACK_PROVIDERS.values())


def register_run_blackboard_provider(name: str, provider: RunBlackboardProvider) -> None:
    _require_run_hooks_mutable()
    _RUN_BLACKBOARD_PROVIDERS[name] = provider


def unregister_run_blackboard_provider(name: str) -> None:
    _require_run_hooks_mutable()
    _RUN_BLACKBOARD_PROVIDERS.pop(name, None)


def iter_run_blackboard_providers() -> tuple[RunBlackboardProvider, ...]:
    return tuple(_RUN_BLACKBOARD_PROVIDERS.values())


def register_checkpoint_pointer_store(name: str, store: CheckpointPointerStore) -> None:
    _require_run_hooks_mutable()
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


def _all_run_hook_registries() -> tuple[dict[str, Any], ...]:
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
    )


def snapshot_run_hook_registrations() -> dict[str, tuple[str, ...]]:
    """返回所有运行核心钩子注册表的确定性顺序快照（用于装配验收与重复注册检测）。"""
    return {
        "run_claim_guards": tuple(_RUN_CLAIM_GUARDS),
        "run_state_listeners": tuple(_RUN_STATE_LISTENERS),
        "queued_run_updated_listeners": tuple(_QUEUED_RUN_UPDATED_LISTENERS),
        "run_dispatch_filters": tuple(_RUN_DISPATCH_FILTERS),
        "interrupt_persisted_listeners": tuple(_INTERRUPT_PERSISTED_LISTENERS),
        "interrupt_resolved_listeners": tuple(_INTERRUPT_RESOLVED_LISTENERS),
        "run_completion_guards": tuple(_RUN_COMPLETION_GUARDS),
        "run_completion_hooks": tuple(_RUN_COMPLETION_HOOKS),
        "run_context_providers": tuple(_RUN_CONTEXT_PROVIDERS),
        "wire_request_enrichers": tuple(_WIRE_REQUEST_ENRICHERS),
        "run_source_extraction_listeners": tuple(_RUN_SOURCE_EXTRACTION_LISTENERS),
        "run_inbox_delivery_providers": tuple(_RUN_INBOX_DELIVERY_PROVIDERS),
        "run_inbox_ack_providers": tuple(_RUN_INBOX_ACK_PROVIDERS),
        "run_blackboard_providers": tuple(_RUN_BLACKBOARD_PROVIDERS),
        "checkpoint_pointer_stores": tuple(_CHECKPOINT_POINTER_STORES),
        "run_access_policies": tuple(_RUN_ACCESS_POLICIES),
        "run_execution_policies": tuple(_RUN_EXECUTION_POLICIES),
        "session_supervision_cancel_hooks": tuple(_SESSION_SUPERVISION_CANCEL_HOOKS),
    }


def clear_run_hook_registrations() -> None:
    """清空所有运行核心钩子注册表（仅供隔离测试重置装配态，冻结后禁止修改）。"""
    _require_run_hooks_mutable()
    for registry in _all_run_hook_registries():
        registry.clear()


def capture_run_hook_registries() -> tuple[dict[str, Any], ...]:
    """捕获所有运行核心钩子注册表的浅拷贝，配合 restore_run_hook_registries 实现测试隔离恢复。"""
    return tuple(dict(registry) for registry in _all_run_hook_registries())


def restore_run_hook_registries(captured: tuple[dict[str, Any], ...]) -> None:
    """将所有运行核心钩子注册表恢复到先前捕获的精确状态（测试夹具受控恢复，不破坏解冻态）。"""
    registries = _all_run_hook_registries()
    if len(captured) != len(registries):
        raise ValueError("捕获的钩子注册表数量不匹配")
    for registry, saved in zip(registries, captured, strict=True):
        registry.clear()
        registry.update(saved)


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
    for store in tuple(_CHECKPOINT_POINTER_STORES.values()):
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
