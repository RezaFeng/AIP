from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
import json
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
from app.core.enums.tool import RecoveryPolicy, ToolApprovalMode, ToolEffect, ToolKind, narrow_access_tier
from app.core.settings import AppSettings, McpSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.service import can_execute_run_agent
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.execution import (
    ToolExecutionRuntime,
    format_pydantic_validation_error,
)

RESERVED_TOOL_NAMES = frozenset({"search_tools"})
READ_ONLY_DESCRIPTION_SUFFIX = "[当前仅只读权限，写操作不可执行]"


def build_read_only_refusal_json(tool_label: str) -> str:
    return json.dumps(
        {
            "blocked": True,
            "reason": "read_only_permission",
            "tool": tool_label,
            "message": (
                "当前运行处于只读权限（read_only），禁止执行写操作。"
                "请告知用户当前为只读权限，如需执行请管理员将群/智能体或 MCP 连接权限调整为人工审批或自动审批。"
            ),
        },
        ensure_ascii=False,
    )


def resolve_builtin_write_policy(
    access_tier: str | None,
    *,
    default_requires_approval: bool,
    default_policy_verified: bool = False,
) -> tuple[bool, bool, bool]:
    """将统一三档权限映射为内置写工具的 (write_blocked, requires_approval, policy_verified)。"""
    if access_tier is None:
        return False, default_requires_approval, default_policy_verified
    if access_tier == ToolApprovalMode.READ_ONLY.value:
        return True, False, False
    if access_tier == ToolApprovalMode.AUTO_APPROVE.value:
        return False, False, True
    return False, default_requires_approval, default_policy_verified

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
    runtime: ToolExecutionRuntime = field(default_factory=ToolExecutionRuntime)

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
    name: str
    factory: Callable[[ToolContext], Tool[Any]] | None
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
    policy_verified: bool = False
    write_blocked: bool = False
    respects_access_tier: bool = True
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
    ) -> Awaitable[Any]: ...

_BUILTIN_TOOL_SOURCES: dict[str, ToolSource] = {}
_STATIC_CATALOG_ENTRIES: dict[str, ToolCatalogEntry] = {}
_TOOL_SOURCES: dict[str, ToolSource] = {}
_DEFERRED_RESUME_FORMATTERS: dict[InterruptKind, DeferredResumeFormatter] = {}
_RUN_TOOL_SNAPSHOTTERS: dict[str, RunToolSnapshotter] = {}
RunAccessTierProvider = Callable[[AsyncSession, AgentRun], Awaitable[str | None]]
_RUN_ACCESS_TIER_PROVIDERS: dict[str, RunAccessTierProvider] = {}


def register_run_access_tier_provider(name: str, provider: RunAccessTierProvider) -> None:
    _RUN_ACCESS_TIER_PROVIDERS[name] = provider


def unregister_run_access_tier_provider(name: str) -> None:
    _RUN_ACCESS_TIER_PROVIDERS.pop(name, None)


async def resolve_run_access_tier(db: AsyncSession, run: AgentRun) -> str | None:
    tiers: list[str] = []
    for provider in tuple(_RUN_ACCESS_TIER_PROVIDERS.values()):
        tier = await provider(db, run)
        if tier is not None:
            tiers.append(tier)
    if not tiers:
        return None
    return narrow_access_tier(*tiers)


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
) -> None:
    for snapshotter in tuple(_RUN_TOOL_SNAPSHOTTERS.values()):
        if graceful_degrade or public_shared_only:
            await snapshotter(
                db,
                run_id,
                agent_id,
                actor_id,
                settings,
                access_tier=access_tier,
                graceful_degrade=graceful_degrade,
                public_shared_only=public_shared_only,
            )
        elif access_tier is not None:
            await snapshotter(db, run_id, agent_id, actor_id, settings, access_tier=access_tier)
        else:
            await snapshotter(db, run_id, agent_id, actor_id, settings)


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
        if spec.effect == ToolEffect.WRITE and (
            spec.recovery == RecoveryPolicy.SAFE
            or (
                not spec.write_blocked
                and not spec.policy_verified
                and not spec.requires_approval
                and not (spec.staged and spec.recovery == RecoveryPolicy.IDEMPOTENT)
            )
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
            if spec.write_blocked:
                refusal_payload = build_read_only_refusal_json(spec.display_name or spec.name)

                async def _blocked_handler(
                    _ctx: ToolContext,
                    _args: dict[str, Any],
                    _payload: str = refusal_payload,
                ) -> str:
                    return _payload

                desc = tool_obj.description or spec.display_name or spec.name
                if READ_ONLY_DESCRIPTION_SUFFIX not in desc:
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
                            "control_plane": spec.control_plane,
                            "exclusive_scope": spec.exclusive_scope,
                            "requires_approval": False,
                            "write_blocked": True,
                        },
                        base_context=context,
                    )
                )
            else:
                tools.append(
                    replace(
                        tool_obj,
                        sequential=spec.control_plane or tool_obj.sequential,
                        requires_approval=False,
                        metadata={
                            **(tool_obj.metadata or {}),
                            "control_plane": spec.control_plane,
                            "exclusive_scope": spec.exclusive_scope,
                            "requires_approval": spec.requires_approval,
                        },
                    )
                )
        return tools, {spec.name: True for spec in selected if spec.requires_approval and not spec.write_blocked}
