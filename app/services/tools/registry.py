from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
import json
import re
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ValidationError as PydanticValidationError
from pydantic_ai.messages import BinaryContent, ToolReturnPart
from pydantic_ai.tools import ToolDefinition
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, RunCallKind, RunState
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolFeedbackFailure, ToolKind
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.access import can_access_run_agent
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.execution import (
    ToolArgumentsError,
    ToolInvocationRuntime,
    format_pydantic_validation_error,
)

LEGACY_RESERVED_TOOL_NAMES = frozenset(
    {"ls", "read_file", "write_file", "edit_file", "glob", "grep", "execute", "task", "write_todos"}
)
RESERVED_TOOL_NAMES = LEGACY_RESERVED_TOOL_NAMES | {"tool_search"}
MAX_LOADED_DEFERRED_TOOLS = 20

ToolContent = str | Sequence[str | BinaryContent]


@dataclass(frozen=True, slots=True)
class ToolResultPayload:
    content: ToolContent
    artifact: dict[str, Any] | None = None
    is_error: bool = False


ToolExecutionOutput = str | Sequence[str | BinaryContent] | ToolResultPayload


def supports_tools(model: ModelCatalog | None) -> bool:
    return model is not None and ModelCapability.TOOLS in effective_capabilities(model)


def merge_deferred_tool_selection(previous: dict | None, current: dict | None) -> dict:
    if not isinstance(current, dict) or not isinstance(current.get("run_id"), str):
        return previous if isinstance(previous, dict) else {}
    run_id = current["run_id"]
    incoming = [name for name in current.get("names", []) if isinstance(name, str)]
    if isinstance(previous, dict) and previous.get("run_id") == run_id:
        combined = [name for name in previous.get("names", []) if isinstance(name, str) and name not in incoming]
        combined.extend(dict.fromkeys(incoming))
    else:
        combined = list(dict.fromkeys(incoming))
    return {
        "run_id": run_id,
        "names": combined[-MAX_LOADED_DEFERRED_TOOLS:],
    }


def selected_deferred_tools(state: Mapping[str, Any], run_id: str) -> frozenset[str]:
    selection = state.get("deferred_tool_selection") or {}
    if selection.get("run_id") != run_id:
        return frozenset()
    return frozenset(name for name in selection.get("names", []) if isinstance(name, str))


@dataclass(frozen=True, slots=True)
class ToolCatalogEntry:
    model_name: str
    display_name: str
    description: str
    tier: Literal["system", "capability"]
    capability_key: str | None = None
    prompt_group: str | None = None


@dataclass(frozen=True, slots=True)
class InvocationAuditTarget:
    tool_id: int | None = None
    tool_version: int | None = None
    mcp_connection_id: int | None = None
    mcp_tool_name: str | None = None

    @property
    def is_valid(self) -> bool:
        return (self.tool_id is not None and self.tool_version is not None) or (
            self.mcp_connection_id is not None and self.mcp_tool_name is not None
        )


@dataclass(frozen=True, slots=True)
class ToolSearchMetadata:
    raw_name: str = ""
    tool_id: int | None = None
    tool_version: int | None = None
    connection_id: int | None = None
    remote_name: str = ""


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
    runtime: ToolInvocationRuntime = field(default_factory=ToolInvocationRuntime)

    def with_call_id(self, call_id: str | None) -> "ToolContext":
        return replace(self, active_call_id=call_id)

    def with_runtime(self, runtime: ToolInvocationRuntime) -> "ToolContext":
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
        now = shanghai_now(naive=True)
        if (
            resolved is None
            or resolved.owner_id != self.owner_id
            or resolved.state != RunState.RUNNING
            or not self.lease_token
            or resolved.lease_token != self.lease_token
            or resolved.lease_expires_at is None
            or resolved.lease_expires_at <= now
            or not enabled(resolved)
            or owner is None
            or owner.status != 1
            or owner.is_deleted != 0
        ):
            return None
        if not skip_agent_access and not await can_access_run_agent(db, resolved.agent_id, self.owner_id):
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
    record_invocation: bool = False
    audit_target: InvocationAuditTarget | None = None
    invocation_effect: ToolEffect = ToolEffect.READ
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
    [ControlStateContext, ToolReturnPart, Mapping[str, Any]],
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
    run_tools: Sequence[Any] | None = None


@dataclass(frozen=True, slots=True)
class BoundTool:
    definition: ToolDefinition
    handler: ToolHandler
    spec: "ToolSpec"
    args_model: type[BaseModel] | None = None
    base_context: ToolContext | None = None

    @property
    def name(self) -> str:
        return self.definition.name

    @property
    def description(self) -> str:
        return self.definition.description or ""

    @property
    def parameters_json_schema(self) -> dict[str, Any]:
        return self.definition.parameters_json_schema

    async def invoke(self, ctx: ToolContext, raw_args: Mapping[str, Any]) -> ToolExecutionOutput:
        if not isinstance(raw_args, Mapping):
            raise ToolArgumentsError(
                json.dumps(
                    {
                        "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                        "message": "工具参数必须为对象字典，工具未执行。",
                        "retryable": True,
                        "issues": [{"path": "/", "rule": "type"}],
                        "truncated": False,
                    },
                    ensure_ascii=False,
                )
            )
        effective_ctx = ctx
        if self.base_context is not None:
            if effective_ctx.sandbox_manager is None and self.base_context.sandbox_manager is not None:
                effective_ctx = replace(effective_ctx, sandbox_manager=self.base_context.sandbox_manager)
            if effective_ctx.supports_vision is None and self.base_context.supports_vision is not None:
                effective_ctx = replace(effective_ctx, supports_vision=self.base_context.supports_vision)
        if self.args_model is not None:
            try:
                validated = self.args_model.model_validate(dict(raw_args))
            except PydanticValidationError as exc:
                raise format_pydantic_validation_error(exc) from None
            parsed_args = {field_name: getattr(validated, field_name) for field_name in type(validated).model_fields}
        else:
            parsed_args = dict(raw_args)
        return await self.handler(effective_ctx, parsed_args)


def _default_bound_tool_spec(name: str) -> "ToolSpec":
    def _unregistered_factory(_ctx: ToolContext) -> BoundTool:
        raise RuntimeError(f"工具 {name} 未通过 ToolSpec.factory 注册")

    return ToolSpec(
        name=name,
        factory=_unregistered_factory,
        enabled=lambda _run: True,
        requires_approval=False,
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        display_name=name,
    )


def make_bound_tool(
    *,
    name: str,
    description: str,
    handler: ToolHandler,
    spec: "ToolSpec | None" = None,
    args_model: type[BaseModel] | None = None,
    parameters_json_schema: dict[str, Any] | None = None,
    strict: bool | None = None,
    base_context: ToolContext | None = None,
) -> BoundTool:
    if parameters_json_schema is not None:
        schema = dict(parameters_json_schema)
    elif args_model is not None:
        schema = dict(args_model.model_json_schema())
        schema.pop("title", None)
    else:
        schema = {"type": "object", "properties": {}}
    definition = ToolDefinition(
        name=name,
        description=description,
        parameters_json_schema=schema,
        strict=strict,
    )
    resolved_spec = spec if spec is not None else _default_bound_tool_spec(name)
    return BoundTool(
        definition=definition,
        handler=handler,
        spec=resolved_spec,
        args_model=args_model,
        base_context=base_context,
    )


@dataclass(frozen=True)
class ToolSpec:
    name: str
    factory: Callable[[ToolContext], BoundTool]
    enabled: Callable[[AgentRun], bool]
    requires_approval: bool
    effect: ToolEffect
    recovery: RecoveryPolicy
    staged: bool = False
    call_kind: RunCallKind = RunCallKind.TOOL
    display_name: str | None = None
    prompt_fragment: str | None = None
    prompt_group: str | None = None
    timeout_cap: Callable[[AppSettings], int] | None = None
    defer_schema: bool = False
    tool_id: int | None = None
    tool_kind: ToolKind | None = None
    record_invocation: bool = False
    policy_verified: bool = False
    require_active_on_resolve: bool = True
    is_available: Callable[[AsyncSession, AgentRun], Awaitable[bool]] | None = None
    authorize_call: ToolCallAuthorizer | None = None
    on_result: ToolResultHook | None = None
    consumes_tool_budget: bool = True
    uses_execution_slot: bool = True
    control_plane: bool = False
    exclusive_scope: Literal["turn", "action"] | None = None
    extract_control_state: ControlStateExtractor | None = None
    search_metadata: ToolSearchMetadata | None = None
    alias_names: tuple[str, ...] = ()
    catalog_entry_line: str | None = None


@dataclass(frozen=True, slots=True)
class ResolvedToolset:
    tools: list[BoundTool] = field(default_factory=list)
    tool_specs: dict[str, ToolSpec] = field(default_factory=dict)
    interrupt_on: dict[str, bool] = field(default_factory=dict)
    deferred_tools: dict[str, BoundTool] = field(default_factory=dict)
    aliases: dict[str, str] = field(default_factory=dict)


ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[ResolvedToolset]]


class ToolSource(Protocol):
    catalog_entries: Sequence[ToolCatalogEntry] = ()

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]: ...


_BUILTIN_TOOL_SOURCES: dict[str, ToolSource] = {}
_STATIC_CATALOG_ENTRIES: dict[str, ToolCatalogEntry] = {}
_TOOL_SOURCES: dict[str, ToolSource] = {}
_DEFERRED_RESUME_FORMATTERS: dict[InterruptKind, DeferredResumeFormatter] = {}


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


def reserved_tool_names() -> frozenset[str]:
    return LEGACY_RESERVED_TOOL_NAMES | {"tool_search"} | frozenset(entry.model_name for entry in iter_catalog_entries())


class ToolRegistry:
    def __init__(self) -> None:
        self._specs: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        if re.fullmatch(r"[a-z][a-z0-9_]*", spec.name) is None or spec.name in RESERVED_TOOL_NAMES:
            raise ValueError("工具名无效或与运行时内置工具冲突")
        if spec.name in self._specs:
            raise ValueError("工具名重复")
        if spec.effect not in ToolEffect or spec.recovery not in RecoveryPolicy:
            raise ValueError("工具副作用或恢复策略无效")
        if spec.effect == ToolEffect.WRITE and (
            spec.recovery == RecoveryPolicy.SAFE
            or (not spec.policy_verified and not spec.requires_approval and not (spec.staged and spec.recovery == RecoveryPolicy.IDEMPOTENT))
        ):
            raise ValueError("写工具必须经过审批，或仅暂存并具备幂等策略")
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
    ) -> tuple[list[BoundTool], dict[str, bool]]:
        selected = [spec for spec in self._specs.values() if spec.enabled(run)]
        if not selected:
            return [], {}
        resolved_model = model if model is not None else (await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None)
        supports_vision = resolved_model is not None and ModelCapability.VISION in (resolved_model.verified_capabilities or ())
        context = ToolContext(
            sessions,
            run.id,
            run.owner_id,
            run.lease_token,
            settings=settings if settings is not None else AppSettings(),
            sandbox_manager=sandbox_manager,
            supports_vision=supports_vision,
        )
        active_required = [spec for spec in selected if spec.require_active_on_resolve]
        if active_required:
            await context.require_active(db, enabled=lambda current: all(spec.enabled(current) for spec in active_required))
        tools = [replace(spec.factory(context), spec=spec, base_context=context) for spec in selected]
        if any(tool.name != spec.name for tool, spec in zip(tools, selected, strict=True)):
            raise ValueError("工具实现名称与注册声明不一致")
        return tools, {spec.name: True for spec in selected if spec.requires_approval}
