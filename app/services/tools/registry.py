from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
import re
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ValidationError as PydanticValidationError
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.messages import BinaryContent, ToolReturn, ToolReturnPart
from pydantic_ai.tools import RunContext, Tool
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset
from pydantic_ai_harness import FileSystem, Shell
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, RunCallKind, RunState
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import (
    RecoveryPolicy,
    ToolActionDomain,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
)
from app.core.security import ExecutionPrincipal, build_execution_principal_from_run
from app.core.settings import AppSettings, McpSettings
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.service import can_execute_run_agent
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.authorization import (
    RunAccessTierProvider,
    ToolAuthorizationDecision,
    ToolBinding,
    ToolDefinition,
    ToolPolicyFacts,
    ToolSearchMetadata,
    build_auth_denial_json,
    compose_tool_authorization,
    register_run_access_tier_provider,
    resolve_run_access_tier,
    unregister_run_access_tier_provider,
)
from app.services.tools.execution import (
    ToolExecutionRuntime,
    format_pydantic_validation_error,
)

RESERVED_TOOL_NAMES = frozenset({"search_tools"})
READ_ONLY_DESCRIPTION_SUFFIX = "[当前仅只读权限，写操作不可执行]"


def build_read_only_refusal_json(tool_label: str) -> str:
    return build_auth_denial_json(
        ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.READ_ONLY_PERMISSION,
        ),
        tool_label,
    )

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


def supports_tools(model: ModelCatalog | None) -> bool:
    return model is not None and ModelCapability.TOOLS in effective_capabilities(model)


@dataclass(frozen=True, slots=True)
class ToolCatalogEntry:
    model_name: str
    display_name: str
    description: str
    tier: Literal["system", "capability"]
    capability_key: str | None = None
    prompt_group: str | None = None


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
        if not skip_agent_access and not await can_execute_run_agent(db, resolved):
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


@dataclass(frozen=True, slots=True)
class ToolCallAuthResult:
    call_kind: RunCallKind = RunCallKind.TOOL
    display_name: str | None = None
    skill_phase: SkillActivityPhase | None = None
    call_timeout: int | None = None
    effect: ToolEffect = ToolEffect.READ
    verified_snapshot: Any = None


@dataclass(frozen=True, slots=True)
class ControlStateContext:
    run_id: str
    allowed_names: frozenset[str] = frozenset()
    tool_aliases: Mapping[str, str] = field(default_factory=dict)
    tool_specs: Mapping[str, "ToolSpec"] = field(default_factory=dict)


ToolHandler = Callable[[ToolContext, dict[str, Any]], Awaitable[ToolExecutionOutput]]
ToolCallAuthorizer = Callable[
    [AsyncSession, AgentRun, str, str, str, frozenset[str] | set[str], frozenset[str] | set[str]],
    Awaitable[ToolCallAuthResult],
]
ToolResultHook = Callable[[AsyncSession, ToolContext | None, str, ToolReturnPart], Awaitable[None]]
ControlStateExtractor = Callable[
    [ControlStateContext, ToolReturn[Any] | ToolReturnPart, Mapping[str, Any]],
    dict[str, Any],
]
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
    is_available: Callable[[AsyncSession, AgentRun], Awaitable[bool]] | None = None
    authorize_call: ToolCallAuthorizer | None = None
    on_result: ToolResultHook | None = None
    extract_control_state: ControlStateExtractor | None = None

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
    is_available: Callable[[AsyncSession, AgentRun], Awaitable[bool]] | None = None,
    authorize_call: ToolCallAuthorizer | None = None,
    on_result: ToolResultHook | None = None,
    extract_control_state: ControlStateExtractor | None = None,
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
        is_available=is_available,
        authorize_call=authorize_call,
        on_result=on_result,
        extract_control_state=extract_control_state,
    )


@dataclass(frozen=True, slots=True)
class ResolvedToolset:
    toolset: FunctionToolset[Any] = field(default_factory=FunctionToolset)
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

_BUILTIN_TOOL_SOURCES: dict[str, ToolSource] = {}
_STATIC_CATALOG_ENTRIES: dict[str, ToolCatalogEntry] = {}
_TOOL_SOURCES: dict[str, ToolSource] = {}
_DEFERRED_RESUME_FORMATTERS: dict[InterruptKind, DeferredResumeFormatter] = {}
_RUN_TOOL_SNAPSHOTTERS: dict[str, RunToolSnapshotter] = {}

__all_reexports__ = (
    RunAccessTierProvider,
    register_run_access_tier_provider,
    unregister_run_access_tier_provider,
    resolve_run_access_tier,
)


def register_run_tool_snapshotter(name: str, snapshotter: RunToolSnapshotter) -> None:
    _RUN_TOOL_SNAPSHOTTERS[name] = snapshotter


def unregister_run_tool_snapshotter(name: str) -> None:
    _RUN_TOOL_SNAPSHOTTERS.pop(name, None)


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
    for snapshotter in tuple(_RUN_TOOL_SNAPSHOTTERS.values()):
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
    _DEFERRED_RESUME_FORMATTERS[kind] = formatter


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
    _BUILTIN_TOOL_SOURCES[name] = source


def iter_builtin_tool_sources() -> tuple[ToolSource, ...]:
    return tuple(_BUILTIN_TOOL_SOURCES.values())


def register_catalog_entry(entry: ToolCatalogEntry) -> None:
    _STATIC_CATALOG_ENTRIES[entry.model_name] = entry


def register_tool_source(name: str, source: ToolSource) -> None:
    _TOOL_SOURCES[name] = source


def unregister_tool_source(name: str) -> None:
    _TOOL_SOURCES.pop(name, None)


def iter_tool_sources(overrides: Mapping[str, ToolSource] | None = None) -> tuple[ToolSource, ...]:
    if not overrides:
        return tuple(_TOOL_SOURCES.values())
    merged = dict(_TOOL_SOURCES)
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
                refusal_payload = build_auth_denial_json(spec.decision, spec.display_name or spec.name)

                async def _blocked_handler(
                    _ctx: ToolContext,
                    _args: dict[str, Any],
                    _payload: str = refusal_payload,
                ) -> str:
                    return _payload

                desc = tool_obj.description or spec.display_name or spec.name
                if spec.decision.reason == ToolAuthReason.READ_ONLY_PERMISSION and READ_ONLY_DESCRIPTION_SUFFIX not in desc:
                    desc = f"{desc}{READ_ONLY_DESCRIPTION_SUFFIX}"
                tools.append(
                    make_native_tool(
                        name=tool_obj.name,
                        description=desc,
                        handler=_blocked_handler,
                        parameters_json_schema=dict(tool_obj.function_schema.json_schema),
                        strict=tool_obj.strict,
                        sequential=spec.control_plane or tool_obj.sequential,
                        requires_approval=False,
                        defer_loading=tool_obj.defer_loading,
                        timeout=tool_obj.timeout,
                        metadata={
                            **(tool_obj.metadata or {}),
                            "auth_outcome": spec.decision.outcome.value,
                            "auth_reason": spec.decision.reason.value,
                        },
                        base_context=context,
                    )
                )
            else:
                tools.append(tool_obj)
        return tools, {spec.name: True for spec in selected if spec.decision.requires_approval}
