from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
import re
from typing import Any, Literal, Protocol, runtime_checkable

from langchain_core.tools import BaseTool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import ModelCapability
from app.core.enums.run import RunCallKind, RunState
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.access import can_access_run_agent

RESERVED_TOOL_NAMES = frozenset({"ls", "read_file", "write_file", "edit_file", "glob", "grep", "execute", "task", "write_todos", "tool_search"})
TOOL_SPEC_METADATA_KEY = "y_point_tool_spec"
MAX_LOADED_DEFERRED_TOOLS = 20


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
    selection = state.get("mcp_tool_selection") or {}
    if selection.get("run_id") != run_id:
        return frozenset()
    return frozenset(name for name in selection.get("names", []) if isinstance(name, str))


@dataclass(frozen=True)
class ToolContext:
    sessions: async_sessionmaker[AsyncSession]
    run_id: str
    owner_id: int
    lease_token: str
    settings: AppSettings = field(default_factory=AppSettings)
    sandbox_manager: Any = None
    active_call_id: str | None = None

    def with_call_id(self, call_id: str | None) -> "ToolContext":
        return replace(self, active_call_id=call_id)

    async def require_active(self, db: AsyncSession, *, enabled: Callable[[AgentRun], bool]) -> AgentRun:
        run = await db.get(AgentRun, self.run_id)
        owner = await db.get(Admin, self.owner_id)
        now = shanghai_now(naive=True)
        if (
            run is None
            or run.owner_id != self.owner_id
            or run.state != RunState.RUNNING
            or not self.lease_token
            or run.lease_token != self.lease_token
            or run.lease_expires_at is None
            or run.lease_expires_at <= now
            or not enabled(run)
            or owner is None
            or owner.status != 1
            or owner.is_deleted != 0
        ):
            raise ValueError("工具授权已失效")
        if not await can_access_run_agent(db, run.agent_id, self.owner_id):
            raise ValueError("工具授权已失效")
        if run.model_id is not None:
            model = await db.get(ModelCatalog, run.model_id)
            if model is None or model.status != 1 or model.is_deleted != 0 or ModelCapability.TOOLS not in (model.verified_capabilities or []):
                raise ValueError("工具授权已失效")
            provider = await db.get(ProviderConnection, model.provider_id)
            if provider is None or provider.status != 1 or provider.is_deleted != 0:
                raise ValueError("工具授权已失效")
        return run


@dataclass(frozen=True, slots=True)
class ToolCallAuthResult:
    call_kind: RunCallKind = RunCallKind.TOOL
    display_name: str | None = None
    skill_phase: SkillActivityPhase | None = None
    call_timeout: int | None = None
    record_invocation: bool = False
    tool_id: int | None = None
    tool_version: int | None = None
    mcp_connection_id: int | None = None
    mcp_tool_name: str | None = None
    invocation_effect: ToolEffect = ToolEffect.READ
    verified_tool: Any = None
    verified_mcp_tool: Any = None


ToolCallAuthorizer = Callable[
    [AsyncSession, AgentRun, str, str, str, frozenset[str] | set[str], frozenset[str] | set[str]],
    Awaitable[ToolCallAuthResult],
]
ToolResultHook = Callable[[AsyncSession, ToolContext | None, str, Any], Awaitable[None]]
ControlStateExtractor = Callable[
    [str, Any, Mapping[str, Any], Mapping[str, frozenset[str]]],
    dict[str, Any],
]


@runtime_checkable
class RunSessionCloseAware(Protocol):
    async def close_run(self, run_id: str) -> None: ...


@dataclass(frozen=True, slots=True)
class ToolSourceContext:
    sessions: async_sessionmaker[AsyncSession]
    mcp_provider: Any = None
    model: ModelCatalog | None = None
    sandbox_manager: Any = None
    settings: AppSettings = field(default_factory=AppSettings)
    run_tools: Sequence[Any] | None = None
    run_mcp_tools: Sequence[Any] | None = None
    skill_files: Mapping[str, str] | None = None


@dataclass(frozen=True)
class ToolCachePolicy:
    namespace: str
    version_token: str
    ttl_seconds: int | None = None
    max_bytes: int = 8192


@dataclass(frozen=True)
class ToolSpec:
    name: str
    factory: Callable[[ToolContext], BaseTool]
    enabled: Callable[[AgentRun], bool]
    requires_approval: bool
    effect: ToolEffect
    recovery: RecoveryPolicy
    staged: bool = False
    call_kind: RunCallKind = RunCallKind.TOOL
    display_name: str | None = None
    prompt_fragment: str | None = None
    defer_schema: bool = False
    tool_id: int | None = None
    tool_kind: ToolKind | None = None
    record_invocation: bool = False
    policy_verified: bool = False
    require_active_on_resolve: bool = True
    is_available: Callable[[AsyncSession, AgentRun], Awaitable[bool]] | None = None
    authorize_call: ToolCallAuthorizer | None = None
    on_result: ToolResultHook | None = None
    cache_policy: ToolCachePolicy | None = None
    consumes_tool_budget: bool = True
    uses_execution_slot: bool = True
    control_plane: bool = False
    exclusive_scope: Literal["turn", "action"] | None = None
    extract_control_state: ControlStateExtractor | None = None


@dataclass(frozen=True, slots=True)
class ResolvedToolset:
    tools: list[BaseTool] = field(default_factory=list)
    tool_specs: dict[str, ToolSpec] = field(default_factory=dict)
    interrupt_on: dict[str, bool] = field(default_factory=dict)
    deferred_tools: dict[str, BaseTool] = field(default_factory=dict)
    aliases: dict[str, str] = field(default_factory=dict)
    catalog: str = ""
    skill_files: dict[str, str] = field(default_factory=dict)
    skill_allowed_tools: dict[str, frozenset[str]] = field(default_factory=dict)


ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[ResolvedToolset | tuple[list[BaseTool], dict[str, bool]]]]


class ToolSource(Protocol):
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]: ...


_TOOL_SOURCES: dict[str, ToolSource] = {}


def register_tool_source(name: str, source: ToolSource) -> None:
    _TOOL_SOURCES[name] = source


def unregister_tool_source(name: str) -> None:
    _TOOL_SOURCES.pop(name, None)


def iter_tool_sources() -> tuple[ToolSource, ...]:
    return tuple(_TOOL_SOURCES.values())


def attach_tool_spec(tool: BaseTool, spec: ToolSpec) -> BaseTool:
    metadata = dict(tool.metadata or {})
    metadata[TOOL_SPEC_METADATA_KEY] = spec
    tool.metadata = metadata
    return tool


def get_tool_spec(tool: BaseTool) -> ToolSpec | None:
    spec = (getattr(tool, "metadata", None) or {}).get(TOOL_SPEC_METADATA_KEY)
    return spec if isinstance(spec, ToolSpec) else None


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
        sandbox_manager: Any = None,
    ) -> tuple[list[BaseTool], dict[str, bool]]:
        selected = [spec for spec in self._specs.values() if spec.enabled(run)]
        if not selected:
            return [], {}
        context = ToolContext(
            sessions,
            run.id,
            run.owner_id,
            run.lease_token,
            settings=settings if settings is not None else AppSettings(),
            sandbox_manager=sandbox_manager,
        )
        active_required = [spec for spec in selected if spec.require_active_on_resolve]
        if active_required:
            await context.require_active(db, enabled=lambda current: all(spec.enabled(current) for spec in active_required))
        tools = [attach_tool_spec(spec.factory(context), spec) for spec in selected]
        if any(tool.name != spec.name for tool, spec in zip(tools, selected, strict=True)):
            raise ValueError("工具实现名称与注册声明不一致")
        return tools, {spec.name: True for spec in selected if spec.requires_approval}
