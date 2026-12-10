from collections.abc import Mapping, Sequence

from langchain_core.tools import BaseTool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind, ToolSchemaMode
from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.artifacts.access import register_batch_result_source_authorizer, register_result_source_authorizer
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.builtin.ask_user import AskUserToolSource
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.session_files import SessionFileToolSource
from app.services.tools.builtin.task_list import TaskListToolSource
from app.services.tools.builtin.tool_results import ToolResultReaderSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.registry import (
    RESERVED_TOOL_NAMES,
    ResolvedToolset,
    RunSessionCloseAware,
    ToolContext,
    ToolRegistry,
    ToolResolver,
    ToolSource,
    ToolSourceContext,
    ToolSpec,
    get_tool_spec,
    iter_builtin_tool_sources,
    iter_tool_sources,
    register_builtin_tool_source,
    register_catalog_entry,
    reserved_tool_names,
)
from app.services.tools.tool_search import TOOL_SEARCH_CATALOG_ENTRY, make_tool_search
from app.services.tools.user_tools import (
    ScriptToolSource,
    can_access_script_result_source,
    filter_accessible_script_result_sources,
    load_run_tools,
    model_tool_name,
    tool_display_name,
    tool_name_aliases,
)

STATIC_DYNAMIC_TOOL_THRESHOLD = 20


def register_builtin_tool_sources() -> None:
    register_builtin_tool_source("session_files", SessionFileToolSource())
    register_builtin_tool_source("workspace_files", WorkspaceToolSource())
    register_builtin_tool_source("tool_results", ToolResultReaderSource())
    register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    register_builtin_tool_source("task_list", TaskListToolSource())
    register_builtin_tool_source("ask_user", AskUserToolSource())
    register_builtin_tool_source("code_execution", CodeExecutionToolSource())
    register_builtin_tool_source("script_tools", ScriptToolSource())
    register_result_source_authorizer("tool_id", can_access_script_result_source)
    register_batch_result_source_authorizer("tool_id", filter_accessible_script_result_sources)


def collect_tool_specs(tools: Sequence[BaseTool], available_tools: Sequence) -> dict[str, ToolSpec]:
    by_model_name = {model_tool_name(item): item for item in available_tools}
    specs: dict[str, ToolSpec] = {}
    for item in tools:
        spec = get_tool_spec(item)
        if spec is None:
            matched = by_model_name.get(item.name)
            is_mcp = matched is not None and matched.kind == ToolKind.MCP
            spec = ToolSpec(
                name=item.name,
                factory=lambda _ctx, _t=item: _t,
                enabled=lambda _run: True,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.MCP if is_mcp else RunCallKind.TOOL,
                display_name=tool_display_name(matched) if matched is not None else item.name,
                defer_schema=is_mcp,
                tool_id=matched.id if matched is not None else None,
                tool_kind=matched.kind if matched is not None else None,
            )
        specs[item.name] = spec
    return specs


def finalize_resolved_toolset(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    tools: list[BaseTool],
    interrupt_on: dict[str, bool],
    available_tools: Sequence,
    settings: AppSettings,
) -> ResolvedToolset | str:
    tool_names = [item.name for item in tools]
    if len(tool_names) != len(set(tool_names)) or set(tool_names) & RESERVED_TOOL_NAMES:
        return "runtime_error"
    if not set(interrupt_on) <= set(tool_names):
        return "runtime_error"
    tool_specs = collect_tool_specs(tools, available_tools)
    dynamic_candidates = [
        item
        for item in tools
        if (spec := tool_specs.get(item.name)) is not None
        and (spec.defer_schema or (spec.tool_id is not None and spec.tool_kind == ToolKind.SCRIPT))
    ]
    use_dynamic = (
        settings.mcp.tool_schema_mode == ToolSchemaMode.DYNAMIC
        or len(dynamic_candidates) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )
    deferred_tools = {item.name: item for item in dynamic_candidates} if use_dynamic else {}
    if deferred_tools:
        if any(item.name == "tool_search" for item in tools):
            return "runtime_error"
        search_tool = make_tool_search(
            ToolContext(sessions, run.id, run.owner_id, lease_token, settings=settings),
            deferred_tools,
            tool_specs,
        )
        tools.append(search_tool)
        search_spec = get_tool_spec(search_tool)
        if search_spec is not None:
            tool_specs[search_tool.name] = search_spec
    existing_names = {item.name for item in tools} | reserved_tool_names()
    aliases = tool_name_aliases(available_tools, existing_names)
    for spec in tool_specs.values():
        if spec.alias_names:
            primary_alias = spec.alias_names[0]
            if spec.name in existing_names and primary_alias not in existing_names and primary_alias not in aliases:
                aliases[primary_alias] = spec.name
    return ResolvedToolset(
        tools=tools,
        tool_specs=tool_specs,
        interrupt_on=interrupt_on,
        deferred_tools=deferred_tools,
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
        except Exception:
            return "runtime_error"
        if isinstance(resolved, ResolvedToolset):
            if resume and not resolved.tools:
                return "runtime_error"
            return resolved
        tools, interrupt_on = resolved
    else:
        tools, interrupt_on = [], {}
    try:
        available_tools = [item for item, _ in await load_run_tools(db, run.id, run.owner_id, run=run, settings=settings.mcp)]
    except Exception:
        return "tool_access_revoked"
    finalized = finalize_resolved_toolset(
        sessions=sessions,
        run=run,
        lease_token=lease_token,
        tools=list(tools),
        interrupt_on=dict(interrupt_on),
        available_tools=available_tools,
        settings=settings,
    )
    if isinstance(finalized, str):
        return finalized
    if resume and not finalized.tools:
        return "runtime_error"
    return finalized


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
        run_tools = await load_run_tools(db, run.id, run.owner_id, run=run, settings=self._settings.mcp)
        source_context = ToolSourceContext(
            sessions=self._sessions,
            model=model,
            sandbox_manager=self._sandbox_manager,
            settings=self._settings,
            run_tools=run_tools,
        )
        registry = ToolRegistry()
        for source in self._active_sources():
            for spec in await source.specs(db, run, context=source_context):
                registry.register(spec)
        tools, interrupt_on = await registry.resolve(
            db,
            run,
            self._sessions,
            settings=self._settings,
            sandbox_manager=self._sandbox_manager,
            model=model,
        )
        available_tools = [item for item, _ in run_tools]
        finalized = finalize_resolved_toolset(
            sessions=self._sessions,
            run=run,
            lease_token=run.lease_token or "",
            tools=tools,
            interrupt_on=interrupt_on,
            available_tools=available_tools,
            settings=self._settings,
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
