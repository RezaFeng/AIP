from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
import re
from typing import Any, Literal, Protocol, runtime_checkable

from loguru import logger
from pydantic import BaseModel, ValidationError as PydanticValidationError
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.messages import BinaryContent, ToolReturn
from pydantic_ai.tools import RunContext, Tool
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset, ToolsetTool, WrapperToolset
from pydantic_ai_harness import FileSystem, Shell
from pydantic_ai_harness.tool_output_limits import Band, Spill, ToolOutputLimits, Truncate, WorkspaceOverflowStore
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, RunCallKind, RunState
from app.core.enums.tool import (
    RecoveryPolicy,
    ToolActionDomain,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
    ToolSchemaMode,
)
from app.core.execution import AttemptRef, RunConflictError, attempt_fencing_predicates, attempt_from_run
from app.core.registry import PluginRegistry
from app.core.security import ExecutionPrincipal, build_execution_principal_from_run
from app.core.settings import AppSettings, McpSettings
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.auth.authorization import (
    RunAccessTierProvider as RunAccessTierProvider,
    ToolAuthorizationDecision,
    ToolBinding,
    ToolDefinition,
    ToolPolicyFacts,
    ToolSearchMetadata,
    build_auth_denial_json,
    check_run_agent_execution_allowed,
    compose_tool_authorization,
    register_run_access_tier_provider as register_run_access_tier_provider,
    resolve_run_access_tier as resolve_run_access_tier,
    resolve_run_policy_facts,
    unregister_run_access_tier_provider as unregister_run_access_tier_provider,
)
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability
from app.services.tools.definitions import (
    READ_ONLY_DESCRIPTION_SUFFIX,
    RESERVED_TOOL_NAMES,
    ToolCatalogEntry,
    ToolExecutionRuntime,
    build_read_only_refusal_json as build_read_only_refusal_json,
    format_pydantic_validation_error,
    supports_tools as supports_tools,
)

STATIC_DYNAMIC_TOOL_THRESHOLD = 20
TOOL_OUTPUT_SPILL_OVER_TOKENS = 10_000
TOOL_OUTPUT_SPILL_PREVIEW_CHARS = 3_000
TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS = 32_000
DEFAULT_TOOL_MAX_RETRIES = 100

ToolContent = str | Sequence[str | BinaryContent]
ToolExecutionOutput = str | Sequence[str | BinaryContent] | ToolReturn[Any]

_ACTIVE_TOOL_CONTEXT: ContextVar["ToolContext | None"] = ContextVar("_ypoint_active_tool_context", default=None)


def active_tool_context() -> "ToolContext | None":
    return _ACTIVE_TOOL_CONTEXT.get()


@contextmanager
def bind_tool_context(ctx: "ToolContext") -> Generator[None, None, None]:
    token = _ACTIVE_TOOL_CONTEXT.set(ctx)
    try:
        yield
    finally:
        _ACTIVE_TOOL_CONTEXT.reset(token)


@dataclass(frozen=True)
class ToolContext:
    sessions: async_sessionmaker[AsyncSession]
    run_id: str
    owner_id: int
    lease_token: str
    settings: AppSettings = field(default_factory=AppSettings)
    sandbox_manager: SandboxSessionManager | None = None
    active_call_id: str | None = None
    supports_vision: bool | None = None
    runtime: ToolExecutionRuntime = field(default_factory=ToolExecutionRuntime)
    principal: ExecutionPrincipal | None = None

    def with_call_id(self, call_id: str | None) -> "ToolContext":
        return replace(self, active_call_id=call_id)

    def with_runtime(self, runtime: ToolExecutionRuntime) -> "ToolContext":
        return replace(
            self,
            runtime=runtime,
            active_call_id=runtime.tool_call_id if runtime.tool_call_id is not None else self.active_call_id,
        )

    def require_sandbox_manager(self) -> SandboxSessionManager:
        if self.sandbox_manager is None:
            raise RuntimeError("ToolContext 缺少 sandbox_manager 依赖注入")
        return self.sandbox_manager

    async def check_active(
        self,
        db: AsyncSession,
        *,
        enabled: Callable[[AgentRun], bool],
        run: AgentRun | None = None,
        skip_agent_access: bool = False,
    ) -> AgentRun | None:
        resolved = run if run is not None else await db.get(AgentRun, self.run_id)
        owner = await db.get(Admin, self.owner_id)
        if (
            resolved is None
            or resolved.owner_id != self.owner_id
            or resolved.state != RunState.RUNNING
            or not self.lease_token
            or resolved.lease_token != self.lease_token
            or not enabled(resolved)
            or owner is None
            or owner.status != 1
            or owner.is_deleted != 0
        ):
            return None
        if not skip_agent_access and not await check_run_agent_execution_allowed(db, resolved):
            return None
        if resolved.model_id is not None:
            model = await db.get(ModelCatalog, resolved.model_id)
            if model is None or model.status != 1 or model.is_deleted != 0 or ModelCapability.TOOLS not in effective_capabilities(model):
                return None
            provider = await db.get(ProviderConnection, model.provider_id)
            if provider is None or provider.status != 1 or provider.is_deleted != 0:
                return None
        return resolved

    async def require_active(self, db: AsyncSession, *, enabled: Callable[[AgentRun], bool]) -> AgentRun:
        run = await self.check_active(db, enabled=enabled)
        if run is None:
            raise ValueError("工具授权已失效")
        return run

    def authoritative_principal(self) -> ExecutionPrincipal | None:
        auth_inv = self.runtime.authorized_invocation
        if auth_inv is not None:
            return auth_inv.principal
        return self.principal

    def authorized_denial_json(self, display_name: str) -> str | None:
        auth_inv = self.runtime.authorized_invocation
        if auth_inv is not None and auth_inv.decision.is_denied:
            return build_auth_denial_json(auth_inv.decision, display_name)
        return None

    async def require_active_attempt(
        self,
        db: AsyncSession,
        *,
        enabled: Callable[[AgentRun], bool],
    ) -> tuple[AgentRun, AttemptRef]:
        """校验当前运行处于活跃 RUNNING 且租约有效，并结合 AuthorizedInvocation 主体核验返回强类型 AttemptRef。"""
        principal = self.authoritative_principal()
        effective_owner_id = int(principal.run_owner_id) if principal is not None else int(self.owner_id)
        check_ctx = self if effective_owner_id == self.owner_id else replace(self, owner_id=effective_owner_id)
        try:
            run = await check_ctx.require_active(db, enabled=enabled)
        except ValueError:
            await db.rollback()
            raise RunConflictError("执行器租约已失效或运行授权已撤销") from None
        if principal is not None and int(run.tenant_id) != int(principal.tenant_id):
            await db.rollback()
            raise RunConflictError("运行租户与已授权执行主体不一致")
        attempt = attempt_from_run(run)
        if not attempt.token or attempt.token != self.lease_token:
            await db.rollback()
            raise RunConflictError("执行器租约令牌已失效")
        return run, attempt

    async def verify_attempt_before_commit(
        self,
        db: AsyncSession,
        expected_attempt: AttemptRef,
        *,
        enabled: Callable[[AgentRun], bool] | None = None,
    ) -> AgentRun:
        """在写工具 db.commit() 前于同一事务内复核 AgentRun 活跃状态与 AttemptRef 租约围栏，失权则回滚抛 RunConflictError。"""
        stmt = (
            select(AgentRun)
            .where(
                *attempt_fencing_predicates(AgentRun, expected_attempt),
                AgentRun.state == RunState.RUNNING,
                AgentRun.is_deleted == 0,
            )
            .execution_options(populate_existing=True)
        )
        bind = db.get_bind()
        if bind is not None and bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        live_run = await db.scalar(stmt)
        if live_run is None or not self.lease_token or live_run.lease_token != self.lease_token:
            await db.rollback()
            raise RunConflictError("提交前复核执行器租约已失效，已回滚写入")
        principal = self.authoritative_principal()
        effective_owner_id = int(principal.run_owner_id) if principal is not None else int(self.owner_id)
        check_ctx = self if effective_owner_id == self.owner_id else replace(self, owner_id=effective_owner_id)
        predicate = enabled if enabled is not None else (lambda current: current.id == expected_attempt.run_id)
        active = await check_ctx.check_active(db, enabled=predicate, run=live_run)
        if active is None:
            await db.rollback()
            raise RunConflictError("提交前复核运行授权已失效，已回滚写入")
        return active


@dataclass(frozen=True, slots=True)
class ControlStateContext:
    run_id: str
    allowed_names: frozenset[str] = frozenset()
    tool_aliases: Mapping[str, str] = field(default_factory=dict)
    tool_specs: Mapping[str, "ToolSpec"] = field(default_factory=dict)


ToolHandler = Callable[[ToolContext, dict[str, Any]], Awaitable[ToolExecutionOutput]]
DeferredResumeFormatter = Callable[[Mapping[str, Any], Mapping[str, Any]], str]


@runtime_checkable
class RunSessionCloseAware(Protocol):
    async def close_run(self, run_id: str) -> None: ...


@dataclass(frozen=True, slots=True)
class ToolSourceContext:
    sessions: async_sessionmaker[AsyncSession]
    model: ModelCatalog | None = None
    sandbox_manager: SandboxSessionManager | None = None
    settings: AppSettings = field(default_factory=AppSettings)
    access_tier: str | None = None
    policy_facts: ToolPolicyFacts | None = None
    cache: dict[str, Any] = field(default_factory=dict)


def make_native_tool(
    *,
    name: str,
    description: str,
    handler: ToolHandler,
    args_model: type[BaseModel] | None = None,
    parameters_json_schema: dict[str, Any] | None = None,
    strict: bool | None = None,
    sequential: bool = False,
    requires_approval: bool = False,
    defer_loading: bool = False,
    timeout: float | None = None,
    metadata: dict[str, Any] | None = None,
    base_context: ToolContext | None = None,
) -> Tool[Any]:
    if parameters_json_schema is not None:
        schema = dict(parameters_json_schema)
    elif args_model is not None:
        schema = dict(args_model.model_json_schema())
        schema.pop("title", None)
    else:
        schema = {"type": "object", "properties": {}}

    async def _invoke(run_ctx: RunContext[Any], **kwargs: Any) -> ToolExecutionOutput:
        effective_ctx = active_tool_context()
        if effective_ctx is None:
            deps = getattr(run_ctx, "deps", None)
            if isinstance(deps, ToolContext):
                effective_ctx = deps
            elif deps is not None and isinstance(getattr(deps, "tool_context", None), ToolContext):
                effective_ctx = deps.tool_context
            elif base_context is not None:
                effective_ctx = base_context
                call_id = getattr(run_ctx, "tool_call_id", None)
                if effective_ctx.active_call_id is None and isinstance(call_id, str) and call_id:
                    effective_ctx = effective_ctx.with_call_id(call_id)
            else:
                raise RuntimeError(f"工具 {name} 缺少 ToolContext 依赖注入")
        if base_context is not None:
            if effective_ctx.sandbox_manager is None and base_context.sandbox_manager is not None:
                effective_ctx = replace(effective_ctx, sandbox_manager=base_context.sandbox_manager)
            if effective_ctx.supports_vision is None and base_context.supports_vision is not None:
                effective_ctx = replace(effective_ctx, supports_vision=base_context.supports_vision)
        if args_model is not None:
            try:
                validated = args_model.model_validate(kwargs)
            except PydanticValidationError as exc:
                raise format_pydantic_validation_error(exc) from None
            parsed_args = {field_name: getattr(validated, field_name) for field_name in type(validated).model_fields}
        else:
            parsed_args = dict(kwargs)
        return await handler(effective_ctx, parsed_args)

    tool = Tool.from_schema(
        _invoke,
        name=name,
        description=description,
        json_schema=schema,
        takes_ctx=True,
        sequential=sequential,
    )
    return replace(
        tool,
        strict=strict,
        requires_approval=requires_approval,
        defer_loading=defer_loading,
        timeout=timeout,
        metadata=dict(metadata) if metadata is not None else None,
    )


@dataclass(frozen=True)
class ToolSpec:
    """运行期已绑定的工具规格：固有元数据归入 definition，资源身份/版本/凭据引用与授权决策归入 binding。"""

    definition: ToolDefinition
    binding: ToolBinding
    factory: Callable[[ToolContext], Tool[Any]] | None
    enabled: Callable[[AgentRun], bool]
    require_active_on_resolve: bool = True

    @property
    def name(self) -> str:
        return self.definition.name

    @property
    def effect(self) -> ToolEffect:
        return self.definition.effect

    @property
    def recovery(self) -> RecoveryPolicy:
        return self.definition.recovery

    @property
    def decision(self) -> ToolAuthorizationDecision:
        return self.binding.decision

    @property
    def requires_approval(self) -> bool:
        return self.binding.decision.outcome == ToolAuthOutcome.REQUIRE_APPROVAL

    @property
    def call_kind(self) -> RunCallKind:
        return self.definition.call_kind

    @property
    def display_name(self) -> str | None:
        return self.definition.display_name

    @property
    def prompt_fragment(self) -> str | None:
        return self.definition.prompt_fragment

    @property
    def prompt_group(self) -> str | None:
        return self.definition.prompt_group

    @property
    def timeout_cap(self) -> Callable[[AppSettings], int] | None:
        return self.definition.timeout_cap

    @property
    def defer_schema(self) -> bool:
        return self.definition.defer_schema

    @property
    def tool_id(self) -> int | None:
        return self.binding.tool_id

    @property
    def tool_kind(self) -> ToolKind | None:
        return self.definition.tool_kind

    @property
    def consumes_tool_budget(self) -> bool:
        return self.definition.consumes_tool_budget

    @property
    def uses_execution_slot(self) -> bool:
        return self.definition.uses_execution_slot

    @property
    def control_plane(self) -> bool:
        return self.definition.control_plane

    @property
    def exclusive_scope(self) -> Literal["turn", "action"] | None:
        return self.definition.exclusive_scope

    @property
    def search_metadata(self) -> ToolSearchMetadata | None:
        return self.definition.search_metadata

    @property
    def alias_names(self) -> tuple[str, ...]:
        return self.definition.alias_names

    @property
    def action_domain(self) -> ToolActionDomain:
        return self.definition.action_domain


def build_tool_spec(
    definition: ToolDefinition,
    *,
    factory: Callable[[ToolContext], Tool[Any]] | None,
    enabled: Callable[[AgentRun], bool],
    run: AgentRun | None = None,
    facts: ToolPolicyFacts | None = None,
    access_tier: str | None = None,
    resource_type: str | None = None,
    resource_id: str | None = None,
    published_version: int | None = None,
    binding_version: str | None = None,
    credential_ref: str | None = None,
    tool_id: int | None = None,
    schema_hash: str | None = None,
    decision: ToolAuthorizationDecision | None = None,
    require_active_on_resolve: bool = True,
) -> ToolSpec:
    """基于固有 ToolDefinition 与批量策略事实构造单一决策绑定的 ToolSpec。"""
    if decision is None:
        if facts is not None:
            effective_facts = (
                replace(facts, scope_access_tier=access_tier)
                if access_tier is not None and facts.scope_access_tier is None
                else facts
            )
            principal = effective_facts.principal
        elif run is not None:
            principal = build_execution_principal_from_run(run)
            effective_facts = ToolPolicyFacts(principal=principal, scope_access_tier=access_tier)
        else:
            fallback_principal = ExecutionPrincipal(
                tenant_id=1,
                initiator_user_id=0,
                effective_principal_id=0,
                run_owner_id=0,
                delegated_agent_id=None,
                delegation_chain=(),
                trigger_source="user",
                resource_scope=build_execution_principal_from_run(
                    AgentRun(id="", tenant_id=1, owner_id=0, thread_id="", state=RunState.RUNNING.value)
                ).resource_scope,
            )
            principal = fallback_principal
            effective_facts = ToolPolicyFacts(principal=principal, scope_access_tier=access_tier)
        resolved_decision = compose_tool_authorization(definition, principal=principal, facts=effective_facts)
    else:
        resolved_decision = decision
    binding = ToolBinding(
        tool_name=definition.name,
        decision=resolved_decision,
        resource_type=resource_type,
        resource_id=resource_id,
        published_version=published_version,
        binding_version=binding_version or f"{resource_type or 'builtin'}:{definition.name}:v{published_version or 1}",
        credential_ref=credential_ref,
        constraints=resolved_decision.constraints,
        tool_id=tool_id,
        schema_hash=schema_hash,
    )
    return ToolSpec(
        definition=definition,
        binding=binding,
        factory=factory,
        enabled=enabled,
        require_active_on_resolve=require_active_on_resolve,
    )


@dataclass(frozen=True, slots=True)
class ResolvedToolset:
    toolset: AbstractToolset[Any] = field(default_factory=FunctionToolset)
    extra_toolsets: tuple[AbstractToolset[Any], ...] = ()
    capabilities: tuple[AbstractCapability[Any], ...] = ()
    tools: list[Tool[Any]] = field(default_factory=list)
    tool_specs: dict[str, ToolSpec] = field(default_factory=dict)
    interrupt_on: dict[str, bool] = field(default_factory=dict)
    deferred_tool_names: frozenset[str] = frozenset()
    aliases: dict[str, str] = field(default_factory=dict)

    @property
    def has_file_read_tool(self) -> bool:
        return any(isinstance(cap, FileSystem) for cap in self.capabilities)

    @property
    def has_code_sandbox(self) -> bool:
        return any(tool.name == "execute_python" for tool in self.tools) or any(
            isinstance(cap, Shell) for cap in self.capabilities
        )


ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[ResolvedToolset]]


class ToolSource(Protocol):
    @property
    def catalog_entries(self) -> Sequence[ToolCatalogEntry]: ...

    async def specs(self, db: AsyncSession, run: AgentRun, /, *, context: ToolSourceContext) -> Sequence[ToolSpec]: ...


@runtime_checkable
class CapabilityToolSource(Protocol):
    async def capabilities(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]: ...


@runtime_checkable
class ExtraToolsetSource(Protocol):
    async def extra_toolsets(
        self,
        db: AsyncSession,
        run: AgentRun,
        *,
        context: ToolSourceContext,
        defer_loading: bool = False,
    ) -> Sequence[AbstractToolset[Any]]: ...


class RunToolSnapshotter(Protocol):
    def __call__(
        self,
        db: AsyncSession,
        run_id: str,
        agent_id: int,
        actor_id: int,
        settings: McpSettings | None = None,
        *,
        access_tier: str | None = None,
        graceful_degrade: bool = False,
        public_shared_only: bool = False,
        override_bindings: Sequence[Mapping[str, Any]] | None = None,
    ) -> Awaitable[Any]: ...

_BUILTIN_TOOL_SOURCES: PluginRegistry[str, ToolSource] = PluginRegistry("tools.bindings.builtin_tool_sources")
_STATIC_CATALOG_ENTRIES: PluginRegistry[str, ToolCatalogEntry] = PluginRegistry("tools.bindings.static_catalog_entries")
_TOOL_SOURCES: PluginRegistry[str, ToolSource] = PluginRegistry("tools.bindings.tool_sources")
_DEFERRED_RESUME_FORMATTERS: PluginRegistry[InterruptKind, DeferredResumeFormatter] = PluginRegistry(
    "tools.bindings.deferred_resume_formatters"
)
_RUN_TOOL_SNAPSHOTTERS: PluginRegistry[str, RunToolSnapshotter] = PluginRegistry("tools.bindings.run_tool_snapshotters")


def register_run_tool_snapshotter(name: str, snapshotter: RunToolSnapshotter) -> None:
    _RUN_TOOL_SNAPSHOTTERS.register(name, snapshotter)


def unregister_run_tool_snapshotter(name: str) -> None:
    _RUN_TOOL_SNAPSHOTTERS.unregister(name)


async def snapshot_run_tools(
    db: AsyncSession,
    run_id: str,
    agent_id: int,
    actor_id: int,
    *,
    settings: McpSettings | None = None,
    access_tier: str | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
    override_bindings: Sequence[Mapping[str, Any]] | None = None,
) -> None:
    for snapshotter in _RUN_TOOL_SNAPSHOTTERS.values():
        await snapshotter(
            db,
            run_id,
            agent_id,
            actor_id,
            settings,
            access_tier=access_tier,
            graceful_degrade=graceful_degrade,
            public_shared_only=public_shared_only,
            override_bindings=override_bindings,
        )


def register_deferred_resume_formatter(kind: InterruptKind, formatter: DeferredResumeFormatter) -> None:
    _DEFERRED_RESUME_FORMATTERS.register(kind, formatter)


def format_deferred_resume_result(
    kind: InterruptKind,
    payload: Mapping[str, Any],
    resolution: Mapping[str, Any],
) -> str:
    formatter = _DEFERRED_RESUME_FORMATTERS.get(kind)
    if formatter is None:
        raise ValueError(f"未注册的延迟工具恢复格式化器：{kind}")
    return formatter(payload, resolution)


def register_builtin_tool_source(name: str, source: ToolSource) -> None:
    _BUILTIN_TOOL_SOURCES.register(name, source)


def iter_builtin_tool_sources() -> tuple[ToolSource, ...]:
    return _BUILTIN_TOOL_SOURCES.values()


def register_catalog_entry(entry: ToolCatalogEntry) -> None:
    _STATIC_CATALOG_ENTRIES.register(entry.model_name, entry)


def register_tool_source(name: str, source: ToolSource) -> None:
    _TOOL_SOURCES.register(name, source)


def unregister_tool_source(name: str) -> None:
    _TOOL_SOURCES.unregister(name)


def iter_tool_sources(overrides: Mapping[str, ToolSource] | None = None) -> tuple[ToolSource, ...]:
    if not overrides:
        return _TOOL_SOURCES.values()
    merged = _TOOL_SOURCES.snapshot()
    merged.update(overrides)
    return tuple(merged.values())


def iter_catalog_entries() -> tuple[ToolCatalogEntry, ...]:
    ordered: dict[str, ToolCatalogEntry] = {}
    for source in (*_BUILTIN_TOOL_SOURCES.values(), *_TOOL_SOURCES.values()):
        for entry in getattr(source, "catalog_entries", ()):
            ordered.setdefault(entry.model_name, entry)
    for entry in _STATIC_CATALOG_ENTRIES.values():
        ordered.setdefault(entry.model_name, entry)
    return tuple(ordered.values())


def prompt_groups_for_tool_names(tool_names: Sequence[str]) -> tuple[str, ...]:
    if not tool_names:
        return ()
    target = set(tool_names)
    groups: list[str] = []
    for entry in iter_catalog_entries():
        if entry.model_name in target and entry.prompt_group and entry.prompt_group not in groups:
            groups.append(entry.prompt_group)
    return tuple(groups)


def list_builtin_tools() -> list[dict]:
    return [
        {
            "model_name": entry.model_name,
            "display_name": entry.display_name,
            "description": entry.description,
            "kind": "builtin",
            "visibility": "builtin",
            "tier": entry.tier,
            "capability_key": entry.capability_key,
        }
        for entry in iter_catalog_entries()
    ]


def list_builtin_capabilities() -> list[dict[str, Any]]:
    return [
        {
            "model_name": item["model_name"],
            "display_name": item.get("display_name"),
            "description": item["description"],
            "tier": item.get("tier", "system"),
            "capability_key": item.get("capability_key"),
        }
        for item in list_builtin_tools()
    ]


def reserved_tool_names() -> frozenset[str]:
    return RESERVED_TOOL_NAMES | frozenset(entry.model_name for entry in iter_catalog_entries())


def _denied_tool_attrs(
    spec: ToolSpec,
    base_description: str | None,
    base_metadata: Mapping[str, Any] | None,
) -> tuple[str, dict[str, Any], str]:
    desc = base_description or spec.display_name or spec.name
    if spec.decision.reason == ToolAuthReason.READ_ONLY_PERMISSION and READ_ONLY_DESCRIPTION_SUFFIX not in desc:
        desc = f"{desc}{READ_ONLY_DESCRIPTION_SUFFIX}"
    metadata = {
        **(base_metadata or {}),
        "auth_outcome": spec.decision.outcome.value,
        "auth_reason": spec.decision.reason.value,
    }
    return desc, metadata, build_auth_denial_json(spec.decision, spec.display_name or spec.name)


@dataclass
class _DeniedToolsToolset(WrapperToolset[Any]):
    """原生 WrapperToolset：对被拒/只读工具统一注入提示描述与元数据，并在调用入口直接返回拒绝 JSON。"""

    denied_specs: Mapping[str, ToolSpec] = field(default_factory=dict)

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        tools = await super().get_tools(ctx)
        if not self.denied_specs:
            return tools
        patched: dict[str, ToolsetTool[Any]] = {}
        for name, tool in tools.items():
            spec = self.denied_specs.get(name)
            if spec is None:
                patched[name] = tool
                continue
            desc, meta, _ = _denied_tool_attrs(spec, tool.tool_def.description, tool.tool_def.metadata)
            patched[name] = replace(
                tool,
                tool_def=replace(tool.tool_def, description=desc, metadata=meta),
            )
        return patched

    async def call_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        ctx: RunContext[Any],
        tool: ToolsetTool[Any],
    ) -> Any:
        spec = self.denied_specs.get(name)
        if spec is not None:
            return build_auth_denial_json(spec.decision, spec.display_name or spec.name)
        return await super().call_tool(name, tool_args, ctx, tool)


def _apply_denied_tool_contract(tool_obj: Tool[Any], spec: ToolSpec) -> Tool[Any]:
    desc, metadata, refusal_payload = _denied_tool_attrs(spec, tool_obj.description, tool_obj.metadata)

    async def _deny(*_args: Any, **_kwargs: Any) -> str:
        return refusal_payload

    return replace(
        tool_obj,
        function=_deny,
        description=desc,
        sequential=spec.control_plane or tool_obj.sequential,
        requires_approval=False,
        metadata=metadata,
    )


class ToolRegistry:
    def __init__(self) -> None:
        self._specs: dict[str, ToolSpec] = {}

    @property
    def specs(self) -> dict[str, ToolSpec]:
        return dict(self._specs)

    def register(self, spec: ToolSpec) -> None:
        if re.fullmatch(r"[a-z][a-z0-9_]*", spec.name) is None or spec.name in RESERVED_TOOL_NAMES:
            raise ValueError("工具名无效或与运行时内置工具冲突")
        if spec.name in self._specs:
            raise ValueError("工具名重复")
        if spec.effect not in ToolEffect or spec.recovery not in RecoveryPolicy:
            raise ValueError("工具副作用或恢复策略无效")
        if spec.binding.tool_name != spec.definition.name:
            raise ValueError("工具定义与绑定名称不一致")
        if spec.effect == ToolEffect.WRITE and spec.recovery == RecoveryPolicy.SAFE:
            raise ValueError("写工具不允许声明 SAFE 恢复策略")
        if spec.effect == ToolEffect.WRITE and spec.decision.outcome not in ToolAuthOutcome:
            raise ValueError("写工具必须具备明确的授权决策")
        self._specs[spec.name] = spec

    async def resolve(
        self,
        db: AsyncSession,
        run: AgentRun,
        sessions: async_sessionmaker[AsyncSession],
        *,
        settings: AppSettings | None = None,
        sandbox_manager: SandboxSessionManager | None = None,
        model: ModelCatalog | None = None,
        principal: ExecutionPrincipal | None = None,
    ) -> tuple[list[Tool[Any]], dict[str, bool]]:
        selected = [spec for spec in self._specs.values() if spec.enabled(run)]
        if not selected:
            return [], {}
        resolved_model = model if model is not None else (await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None)
        supports_vision = ModelCapability.VISION in effective_capabilities(resolved_model)
        context = ToolContext(
            sessions,
            run.id,
            run.owner_id,
            run.lease_token or "",
            settings=settings if settings is not None else AppSettings(),
            sandbox_manager=sandbox_manager,
            supports_vision=supports_vision,
            principal=principal or build_execution_principal_from_run(run),
        )
        active_required = [spec for spec in selected if spec.require_active_on_resolve]
        if active_required:
            await context.require_active(db, enabled=lambda current: all(spec.enabled(current) for spec in active_required))
        tools: list[Tool[Any]] = []
        for spec in selected:
            if spec.factory is None:
                continue
            tool_obj = spec.factory(context)
            if tool_obj.name != spec.name:
                raise ValueError("工具实现名称与注册声明不一致")
            if spec.decision.is_denied:
                tools.append(_apply_denied_tool_contract(tool_obj, spec))
            else:
                tools.append(tool_obj)
        return tools, {spec.name: True for spec in selected if spec.decision.requires_approval}


class _TruncateOnlyToolOutputLimits(ToolOutputLimits[Any]):
    """无独立可写工作区时仅做有界截断，不向模型暴露无底层存储支撑的 read_tool_result 工具。"""

    def get_toolset(self) -> None:
        return None


def _build_tool_output_limits(capabilities: Sequence[AbstractCapability[Any]]) -> ToolOutputLimits[Any]:
    has_writable_workspace = any(
        isinstance(cap, SandboxWorkspaceCapability) and cap.is_writable for cap in capabilities
    )
    if has_writable_workspace:
        return ToolOutputLimits(
            over_tokens=True,
            bands=[
                Band(
                    over=TOOL_OUTPUT_SPILL_OVER_TOKENS,
                    action=Spill(
                        preview_chars=TOOL_OUTPUT_SPILL_PREVIEW_CHARS,
                        then=Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS),
                    ),
                )
            ],
            per_tool={"read_file": ()},
            store=WorkspaceOverflowStore(),
        )
    return _TruncateOnlyToolOutputLimits(
        over_tokens=True,
        bands=[
            Band(
                over=TOOL_OUTPUT_SPILL_OVER_TOKENS,
                action=Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS),
            )
        ],
        per_tool={"read_file": ()},
    )


def _fallback_tool_spec(tool_obj: Tool[Any], *, requires_approval: bool = False) -> ToolSpec:
    meta = tool_obj.metadata if isinstance(tool_obj.metadata, Mapping) else {}
    needs_approval = bool(requires_approval or meta.get("requires_approval") or tool_obj.requires_approval)
    defn = ToolDefinition(
        name=tool_obj.name,
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        display_name=tool_obj.name,
        control_plane=bool(meta.get("control_plane", False)),
        exclusive_scope=meta.get("exclusive_scope"),
        defer_schema=bool(tool_obj.defer_loading),
        action_domain=ToolActionDomain.CONTROL_PLANE if bool(meta.get("control_plane", False)) else ToolActionDomain.PERSISTENT_ACTION,
        default_requires_approval=needs_approval,
    )
    decision = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.REQUIRE_APPROVAL if needs_approval else ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.APPROVAL_REQUIRED if needs_approval else ToolAuthReason.ALLOWED,
        source="fallback",
    )
    return build_tool_spec(
        defn,
        factory=lambda _ctx, _t=tool_obj: _t,
        enabled=lambda _run: True,
        decision=decision,
    )


def collect_tool_specs(
    tools: Sequence[Tool[Any]],
    existing_specs: Mapping[str, ToolSpec] | None = None,
    interrupt_on: Mapping[str, bool] | None = None,
) -> dict[str, ToolSpec]:
    specs: dict[str, ToolSpec] = dict(existing_specs) if existing_specs is not None else {}
    for item in tools:
        if item.name not in specs:
            specs[item.name] = _fallback_tool_spec(
                item,
                requires_approval=bool(interrupt_on and interrupt_on.get(item.name)),
            )
    return specs


def _dynamic_candidate_names(tool_specs: Mapping[str, ToolSpec]) -> frozenset[str]:
    return frozenset(name for name, spec in tool_specs.items() if spec.defer_schema)


def _should_use_dynamic_loading(tool_specs: Mapping[str, ToolSpec], settings: AppSettings) -> bool:
    candidates = _dynamic_candidate_names(tool_specs)
    return (
        settings.mcp.tool_schema_mode == ToolSchemaMode.DYNAMIC
        or len(candidates) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )


def finalize_resolved_toolset(
    *,
    tools: list[Tool[Any]],
    interrupt_on: dict[str, bool],
    settings: AppSettings,
    tool_specs: Mapping[str, ToolSpec] | None = None,
    extra_toolsets: Sequence[AbstractToolset[Any]] = (),
    capabilities: Sequence[AbstractCapability[Any]] = (),
) -> ResolvedToolset | str:
    tool_names = [item.name for item in tools]
    resolved_specs = collect_tool_specs(tools, existing_specs=tool_specs, interrupt_on=interrupt_on)
    all_names = set(tool_names) | set(resolved_specs)
    if len(tool_names) != len(set(tool_names)) or (all_names & RESERVED_TOOL_NAMES):
        return "runtime_error"
    if not set(interrupt_on) <= all_names:
        return "runtime_error"

    dynamic_candidates = _dynamic_candidate_names(resolved_specs)
    use_dynamic = _should_use_dynamic_loading(resolved_specs, settings)
    deferred_tool_names = dynamic_candidates if use_dynamic else frozenset()

    final_tools: list[Tool[Any]] = []
    for item in tools:
        spec = resolved_specs[item.name]
        is_deferred = item.name in deferred_tool_names
        final_tools.append(
            replace(
                item,
                defer_loading=is_deferred,
                sequential=spec.control_plane or item.sequential,
                requires_approval=False,
                metadata={
                    **(item.metadata or {}),
                    "control_plane": spec.control_plane,
                    "exclusive_scope": spec.exclusive_scope,
                    "requires_approval": spec.decision.requires_approval,
                },
            )
        )

    final_tools.sort(key=lambda item: item.name)
    base_toolset: AbstractToolset[Any] = FunctionToolset(tools=final_tools, max_retries=DEFAULT_TOOL_MAX_RETRIES)
    denied_specs = {name: spec for name, spec in resolved_specs.items() if spec.decision.is_denied and name in tool_names}
    toolset: AbstractToolset[Any] = _DeniedToolsToolset(base_toolset, denied_specs=denied_specs) if denied_specs else base_toolset

    existing_names = all_names | reserved_tool_names()
    aliases: dict[str, str] = {}
    for spec in resolved_specs.values():
        if spec.alias_names:
            primary_alias = spec.alias_names[0]
            if spec.name in existing_names and primary_alias not in existing_names and primary_alias not in aliases:
                aliases[primary_alias] = spec.name
    final_capabilities = list(capabilities)
    if not any(isinstance(cap, ToolOutputLimits) for cap in final_capabilities):
        final_capabilities.append(_build_tool_output_limits(final_capabilities))
    for cap in final_capabilities:
        if isinstance(cap, ToolOutputLimits):
            cap_toolset = cap.get_toolset()
            if cap_toolset is not None:
                cap_tools_map = getattr(cap_toolset, "tools", None)
                injected_names = (
                    tuple(cap_tools_map.keys())
                    if isinstance(cap_tools_map, Mapping) and cap_tools_map
                    else ("read_tool_result",)
                )
                for injected_name in injected_names:
                    if injected_name not in resolved_specs:
                        resolved_specs[injected_name] = build_tool_spec(
                            ToolDefinition(
                                name=injected_name,
                                effect=ToolEffect.READ,
                                recovery=RecoveryPolicy.SAFE,
                                call_kind=RunCallKind.TOOL,
                                display_name="读取溢出工具结果" if injected_name == "read_tool_result" else injected_name,
                                consumes_tool_budget=True,
                                uses_execution_slot=True,
                                action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                            ),
                            factory=lambda _ctx, _n=injected_name: Tool(lambda: "", name=_n),
                            enabled=lambda _run: True,
                            decision=ToolAuthorizationDecision(
                                outcome=ToolAuthOutcome.ALLOW,
                                reason=ToolAuthReason.ALLOWED,
                                source="builtin_capability",
                            ),
                            resource_type="workspace",
                            resource_id="tool_output_overflow",
                        )
    return ResolvedToolset(
        toolset=toolset,
        extra_toolsets=tuple(extra_toolsets),
        capabilities=tuple(final_capabilities),
        tools=final_tools,
        tool_specs=resolved_specs,
        interrupt_on=interrupt_on,
        deferred_tool_names=deferred_tool_names,
        aliases=aliases,
    )


async def resolve_run_toolset(
    db: AsyncSession,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    resolve_tools: ToolResolver | None,
    *,
    resume: bool,
    settings: AppSettings,
) -> ResolvedToolset | str:
    if resolve_tools is not None:
        try:
            resolved = await resolve_tools(db, run)
        except Exception as exc:
            logger.warning("解析运行工具集失败 run_id={} error_type={}", run.id, type(exc).__name__)
            return "runtime_error"
        if resume and not (resolved.tools or resolved.extra_toolsets or resolved.capabilities):
            return "runtime_error"
        return resolved
    return finalize_resolved_toolset(
        tools=[],
        interrupt_on={},
        settings=settings,
    )


class WorkerToolResolver:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        sources: Sequence[ToolSource] | None = None,
        source_overrides: Mapping[str, ToolSource] | None = None,
        sandbox_manager: SandboxSessionManager | None = None,
        settings: AppSettings | None = None,
    ) -> None:
        self._sessions = sessions
        self._sources = sources
        self._source_overrides = dict(source_overrides) if source_overrides else None
        self._settings = settings if settings is not None else AppSettings()
        self._sandbox_manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=self._settings)

    def _active_sources(self) -> tuple[ToolSource, ...]:
        if self._sources is not None:
            return tuple(self._sources)
        return (*iter_builtin_tool_sources(), *iter_tool_sources(overrides=self._source_overrides))

    async def __call__(self, db: AsyncSession, run: AgentRun) -> ResolvedToolset:
        model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
        policy_facts = await resolve_run_policy_facts(db, run, settings=self._settings, skip_agent_access=True)
        source_context = ToolSourceContext(
            sessions=self._sessions,
            model=model,
            sandbox_manager=self._sandbox_manager,
            settings=self._settings,
            access_tier=policy_facts.scope_access_tier,
            policy_facts=policy_facts,
        )
        registry = ToolRegistry()
        active_sources = self._active_sources()
        for source in active_sources:
            for spec in await source.specs(db, run, context=source_context):
                registry.register(spec)
        tools, interrupt_on = await registry.resolve(
            db,
            run,
            self._sessions,
            settings=self._settings,
            sandbox_manager=self._sandbox_manager,
            model=model,
            principal=policy_facts.principal,
        )
        use_dynamic = _should_use_dynamic_loading(registry.specs, self._settings)
        extra_toolsets: list[AbstractToolset[Any]] = []
        capabilities: list[AbstractCapability[Any]] = []
        for source in active_sources:
            if isinstance(source, CapabilityToolSource):
                capabilities.extend(await source.capabilities(db, run, context=source_context))
            if isinstance(source, ExtraToolsetSource):
                extra_toolsets.extend(
                    await source.extra_toolsets(db, run, context=source_context, defer_loading=use_dynamic)
                )
        finalized = finalize_resolved_toolset(
            tools=tools,
            interrupt_on=interrupt_on,
            settings=self._settings,
            tool_specs=registry.specs,
            extra_toolsets=extra_toolsets,
            capabilities=capabilities,
        )
        if isinstance(finalized, str):
            raise ValueError(finalized)
        return finalized

    async def close_run(self, run_id: str) -> None:
        try:
            for source in self._active_sources():
                if isinstance(source, RunSessionCloseAware):
                    await source.close_run(run_id)
        finally:
            if self._sandbox_manager is not None:
                await self._sandbox_manager.close_run(run_id)


def make_worker_tool_resolver(
    sessions: async_sessionmaker[AsyncSession],
    *,
    sources: Sequence[ToolSource] | None = None,
    source_overrides: Mapping[str, ToolSource] | None = None,
    sandbox_manager: SandboxSessionManager | None = None,
    settings: AppSettings | None = None,
) -> WorkerToolResolver:
    return WorkerToolResolver(
        sessions,
        sources=sources,
        source_overrides=source_overrides,
        sandbox_manager=sandbox_manager,
        settings=settings,
    )
