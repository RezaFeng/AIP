from collections.abc import Mapping, Sequence
from dataclasses import replace
import re
from typing import Any

from pydantic_ai.capabilities import AbstractCapability, ToolSearchFunc
from pydantic_ai.tools import RunContext, Tool, ToolDefinition
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset
from pydantic_ai_harness.tool_output_limits import Band, Spill, ToolOutputLimits, Truncate, WorkspaceOverflowStore
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind, ToolSchemaMode
from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability
from app.services.tools.builtin.ask_user import AskUserToolSource, register_ask_user_resume_formatter
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.session_files import SessionFileToolSource
from app.services.tools.builtin.task_list import TaskListToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.registry import (
    RESERVED_TOOL_NAMES,
    CapabilityToolSource,
    ExtraToolsetSource,
    ResolvedToolset,
    RunSessionCloseAware,
    ToolCatalogEntry,
    ToolRegistry,
    ToolResolver,
    ToolSearchMetadata,
    ToolSource,
    ToolSourceContext,
    ToolSpec,
    iter_builtin_tool_sources,
    iter_tool_sources,
    register_builtin_tool_source,
    register_catalog_entry,
    reserved_tool_names,
)
from app.services.tools.user_tools import (
    ScriptToolSource,
    load_run_tools,
    model_tool_name,
    tool_display_name,
    tool_name_aliases,
)

STATIC_DYNAMIC_TOOL_THRESHOLD = 20
TOOL_OUTPUT_SPILL_OVER_CHARS = 16_000
TOOL_OUTPUT_SPILL_PREVIEW_CHARS = 2_000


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
            bands=[
                Band(
                    over=TOOL_OUTPUT_SPILL_OVER_CHARS,
                    action=Spill(
                        preview_chars=TOOL_OUTPUT_SPILL_PREVIEW_CHARS,
                        then=Truncate(max_chars=TOOL_OUTPUT_SPILL_OVER_CHARS),
                    ),
                )
            ],
            store=WorkspaceOverflowStore(),
        )
    return _TruncateOnlyToolOutputLimits(
        bands=[Band(over=TOOL_OUTPUT_SPILL_OVER_CHARS, action=Truncate(max_chars=TOOL_OUTPUT_SPILL_OVER_CHARS))],
    )

TOOL_SEARCH_CATALOG_ENTRY = ToolCatalogEntry(
    model_name="search_tools",
    display_name="按需加载工具",
    description="在本轮授权集合内按需检索并加载 MCP 或脚本工具参数结构",
    tier="system",
    prompt_group="progressive_loading",
)


def _cjk_search_score(query: str, fields: Sequence[str]) -> int:
    normalized = query.strip().casefold()
    if normalized == "*":
        return 1
    if not normalized:
        return 0
    content = " ".join(fields).casefold()
    exact = 10000 if any(normalized == value.casefold() for value in fields[:4] if value) else 0
    terms = re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]+", normalized)
    score = sum(100 for term in terms if term in content)
    for term in terms:
        if len(term) > 2 and re.fullmatch(r"[\u3400-\u9fff]+", term):
            score += sum(1 for index in range(len(term) - 1) if term[index : index + 2] in content)
    return exact + score


def make_cjk_tool_search(tool_specs: Mapping[str, ToolSpec]) -> ToolSearchFunc[Any]:
    """原生 ToolSearch 自定义策略：支持精确名、英文词元、中文二元组与 '*' 通配。"""

    def search_tools(ctx: RunContext[Any], queries: Sequence[str], tools: Sequence[ToolDefinition]) -> list[str]:
        discovered = getattr(ctx, "discovered_tool_names", frozenset())
        scored: list[tuple[bool, int, str]] = []
        for tool_def in tools:
            spec = tool_specs.get(tool_def.name)
            meta = spec.search_metadata if spec is not None and spec.search_metadata is not None else ToolSearchMetadata()
            display = (spec.display_name or tool_def.name) if spec is not None else tool_def.name
            raw_name = meta.raw_name or meta.remote_name or tool_def.name
            fields = (tool_def.name, raw_name, display, meta.remote_name, tool_def.description or "")
            score = sum(_cjk_search_score(query, fields) for query in queries)
            if score > 0:
                scored.append((tool_def.name in discovered, -score, tool_def.name))
        scored.sort()
        return [name for _, _, name in scored]

    return search_tools


def register_builtin_tool_sources() -> None:
    register_builtin_tool_source("session_files", SessionFileToolSource())
    register_builtin_tool_source("workspace_files", WorkspaceToolSource())
    register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    register_builtin_tool_source("task_list", TaskListToolSource())
    register_builtin_tool_source("ask_user", AskUserToolSource())
    register_ask_user_resume_formatter()
    register_builtin_tool_source("code_execution", CodeExecutionToolSource())
    register_builtin_tool_source("script_tools", ScriptToolSource())


def _fallback_tool_spec(tool_obj: Tool[Any], *, requires_approval: bool = False) -> ToolSpec:
    meta = tool_obj.metadata if isinstance(tool_obj.metadata, Mapping) else {}
    return ToolSpec(
        name=tool_obj.name,
        factory=lambda _ctx, _t=tool_obj: _t,
        enabled=lambda _run: True,
        requires_approval=bool(requires_approval or meta.get("requires_approval") or tool_obj.requires_approval),
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        display_name=tool_obj.name,
        control_plane=bool(meta.get("control_plane", False)),
        exclusive_scope=meta.get("exclusive_scope"),
        defer_schema=bool(tool_obj.defer_loading),
    )


def collect_tool_specs(
    tools: Sequence[Tool[Any]],
    available_tools: Sequence,
    existing_specs: Mapping[str, ToolSpec] | None = None,
    interrupt_on: Mapping[str, bool] | None = None,
) -> dict[str, ToolSpec]:
    by_model_name = {model_tool_name(item): item for item in available_tools}
    specs: dict[str, ToolSpec] = dict(existing_specs) if existing_specs is not None else {}
    for item in tools:
        spec = specs.get(item.name)
        if spec is None:
            spec = _fallback_tool_spec(
                item,
                requires_approval=bool(interrupt_on and interrupt_on.get(item.name)),
            )
        if spec.tool_id is None and (matched := by_model_name.get(item.name)) is not None:
            is_mcp = matched.kind == ToolKind.MCP
            spec = ToolSpec(
                name=item.name,
                factory=lambda _ctx, _t=item: _t,
                enabled=spec.enabled,
                requires_approval=spec.requires_approval,
                effect=spec.effect,
                recovery=spec.recovery,
                call_kind=RunCallKind.MCP if is_mcp else RunCallKind.TOOL,
                display_name=tool_display_name(matched),
                defer_schema=is_mcp,
                tool_id=matched.id,
                tool_kind=matched.kind,
            )
        specs[item.name] = spec
    return specs


def _dynamic_candidate_names(tool_specs: Mapping[str, ToolSpec]) -> frozenset[str]:
    return frozenset(
        name
        for name, spec in tool_specs.items()
        if spec.defer_schema or (spec.tool_id is not None and spec.tool_kind == ToolKind.SCRIPT)
    )


def _should_use_dynamic_loading(tool_specs: Mapping[str, ToolSpec], settings: AppSettings) -> bool:
    candidates = _dynamic_candidate_names(tool_specs)
    return (
        settings.mcp.tool_schema_mode == ToolSchemaMode.DYNAMIC
        or len(candidates) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )


def finalize_resolved_toolset(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    tools: list[Tool[Any]],
    interrupt_on: dict[str, bool],
    available_tools: Sequence,
    settings: AppSettings,
    tool_specs: Mapping[str, ToolSpec] | None = None,
    extra_toolsets: Sequence[AbstractToolset[Any]] = (),
    capabilities: Sequence[AbstractCapability[Any]] = (),
) -> ResolvedToolset | str:
    del sessions, lease_token
    tool_names = [item.name for item in tools]
    resolved_specs = collect_tool_specs(tools, available_tools, existing_specs=tool_specs, interrupt_on=interrupt_on)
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
                    "requires_approval": spec.requires_approval,
                },
            )
        )

    max_tool_retries = max(int(getattr(run, "max_tool_calls", 0) or 0), 100)
    toolset = FunctionToolset(tools=final_tools, max_retries=max_tool_retries)

    existing_names = all_names | reserved_tool_names()
    aliases = tool_name_aliases(available_tools, existing_names)
    for spec in resolved_specs.values():
        if spec.alias_names:
            primary_alias = spec.alias_names[0]
            if spec.name in existing_names and primary_alias not in existing_names and primary_alias not in aliases:
                aliases[primary_alias] = spec.name
    final_capabilities = list(capabilities)
    if not any(isinstance(cap, ToolOutputLimits) for cap in final_capabilities):
        final_capabilities.append(_build_tool_output_limits(final_capabilities))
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
        except Exception:
            return "runtime_error"
        if resume and not (resolved.tools or resolved.extra_toolsets or resolved.capabilities):
            return "runtime_error"
        return resolved
    try:
        available_tools = [item for item, _ in await load_run_tools(db, run.id, run.owner_id, run=run, settings=settings.mcp)]
    except Exception:
        return "tool_access_revoked"
    finalized = finalize_resolved_toolset(
        sessions=sessions,
        run=run,
        lease_token=lease_token,
        tools=[],
        interrupt_on={},
        available_tools=available_tools,
        settings=settings,
    )
    if isinstance(finalized, str):
        return finalized
    if resume and not (finalized.tools or finalized.extra_toolsets or finalized.capabilities):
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
        available_tools = [item for item, _ in run_tools]
        finalized = finalize_resolved_toolset(
            sessions=self._sessions,
            run=run,
            lease_token=run.lease_token or "",
            tools=tools,
            interrupt_on=interrupt_on,
            available_tools=available_tools,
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
