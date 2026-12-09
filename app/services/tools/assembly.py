from collections.abc import Sequence

from langchain_core.tools import BaseTool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.mcp import McpToolSchemaMode
from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.mcp.agent_binding import load_run_mcp_tools, mcp_model_tool_name
from app.services.mcp.provider import McpToolProvider
import app.services.tools.builtin.workspace as workspace_builtin
from app.services.tools.builtin.ask_user import AskUserToolSource
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.session_files import SessionFileToolSource, has_workspace_file_access
from app.services.tools.builtin.task_list import TaskListToolSource
from app.services.tools.builtin.tool_results import ToolResultReaderSource
from app.services.tools.definitions import (
    model_tool_name,
    reserved_tool_names,
    skill_tool_catalog,
    tool_display_name,
    tool_name_aliases,
)
from app.services.tools.registry import (
    RESERVED_TOOL_NAMES,
    ResolvedToolset,
    ToolCatalogEntry,
    ToolContext,
    ToolRegistry,
    ToolResolver,
    ToolSource,
    ToolSourceContext,
    ToolSpec,
    compute_registered_skill_allowed_tools,
    get_tool_spec,
    iter_builtin_tool_sources,
    iter_tool_sources,
    load_registered_skill_files,
    register_builtin_tool_source,
    register_catalog_entry,
    supports_tools,
)
from app.services.tools.sandbox.sessions import SandboxSessionManager
from app.services.tools.tool_search import TOOL_SEARCH_CATALOG_ENTRY, make_tool_search
from app.services.tools.user_tools import (
    ScriptToolSource,
    authorize_user_tool_call,
    confirm_invocation_success,
    load_run_tools,
)

STATIC_DYNAMIC_TOOL_THRESHOLD = 20

_WRITE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="write_workspace_file",
    display_name="写入工作区文件",
    description="写入或追加会话沙箱 /workspace 中间文本文件",
    tier="system",
    prompt_group="sandbox",
)
_EDIT_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="edit_workspace_file",
    display_name="编辑工作区文件",
    description="精确替换会话沙箱 /workspace 文本文件片段并返回带行号上下文预览",
    tier="system",
    prompt_group="sandbox",
)
_READ_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="read_workspace_file",
    display_name="读取工作区文件",
    description="按行号范围分页读取会话沙箱 /workspace 文本文件",
    tier="system",
    prompt_group="sandbox",
)
_GLOB_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="glob_workspace_files",
    display_name="匹配工作区文件",
    description="按通配符与目录范围检索会话沙箱 /workspace 文件清单（按修改时间倒序）",
    tier="system",
    prompt_group="sandbox",
)
_GREP_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="grep_workspace_files",
    display_name="检索工作区内容",
    description="按正则表达式或字面量检索会话沙箱 /workspace 文本内容与行号上下文",
    tier="system",
    prompt_group="sandbox",
)
_DELETE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="delete_workspace_file",
    display_name="删除工作区文件",
    description="删除会话沙箱 /workspace 中的指定文件",
    tier="system",
    prompt_group="sandbox",
)
_MOVE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="move_workspace_file",
    display_name="移动工作区文件",
    description="在会话沙箱 /workspace 内移动或重命名指定文件",
    tier="system",
    prompt_group="sandbox",
)


class WorkspaceToolSource:
    @property
    def catalog_entries(self) -> tuple[ToolCatalogEntry, ...]:
        entries: list[ToolCatalogEntry] = [
            _WRITE_WORKSPACE_ENTRY,
            _EDIT_WORKSPACE_ENTRY,
            _READ_WORKSPACE_ENTRY,
            _GLOB_WORKSPACE_ENTRY,
            _GREP_WORKSPACE_ENTRY,
        ]
        if getattr(workspace_builtin, "delete_workspace_file_tool", None) is not None:
            entries.append(_DELETE_WORKSPACE_ENTRY)
        if getattr(workspace_builtin, "move_workspace_file_tool", None) is not None:
            entries.append(_MOVE_WORKSPACE_ENTRY)
        return tuple(entries)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        specs: list[ToolSpec] = [
            ToolSpec(
                name=_WRITE_WORKSPACE_ENTRY.model_name,
                factory=lambda tool_context: workspace_builtin.write_workspace_file_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name=_WRITE_WORKSPACE_ENTRY.display_name,
                prompt_group=_WRITE_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_EDIT_WORKSPACE_ENTRY.model_name,
                factory=lambda tool_context: workspace_builtin.edit_workspace_file_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name=_EDIT_WORKSPACE_ENTRY.display_name,
                prompt_group=_EDIT_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_READ_WORKSPACE_ENTRY.model_name,
                factory=lambda tool_context: workspace_builtin.read_workspace_file_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_READ_WORKSPACE_ENTRY.display_name,
                prompt_group=_READ_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_GLOB_WORKSPACE_ENTRY.model_name,
                factory=lambda tool_context: workspace_builtin.glob_workspace_files_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_GLOB_WORKSPACE_ENTRY.display_name,
                prompt_group=_GLOB_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_GREP_WORKSPACE_ENTRY.model_name,
                factory=lambda tool_context: workspace_builtin.grep_workspace_files_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_GREP_WORKSPACE_ENTRY.display_name,
                prompt_group=_GREP_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
        ]
        delete_factory = getattr(workspace_builtin, "delete_workspace_file_tool", None)
        if delete_factory is not None:
            specs.append(
                ToolSpec(
                    name=_DELETE_WORKSPACE_ENTRY.model_name,
                    factory=lambda tool_context, _f=delete_factory: _f(
                        tool_context,
                        sandbox_manager=context.sandbox_manager,
                    ),
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=_DELETE_WORKSPACE_ENTRY.display_name,
                    prompt_group=_DELETE_WORKSPACE_ENTRY.prompt_group,
                    uses_execution_slot=False,
                )
            )
        move_factory = getattr(workspace_builtin, "move_workspace_file_tool", None)
        if move_factory is not None:
            specs.append(
                ToolSpec(
                    name=_MOVE_WORKSPACE_ENTRY.model_name,
                    factory=lambda tool_context, _f=move_factory: _f(
                        tool_context,
                        sandbox_manager=context.sandbox_manager,
                    ),
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=_MOVE_WORKSPACE_ENTRY.display_name,
                    prompt_group=_MOVE_WORKSPACE_ENTRY.prompt_group,
                    uses_execution_slot=False,
                )
            )
        return tuple(specs)


def register_builtin_tool_sources() -> None:
    register_builtin_tool_source("session_files", SessionFileToolSource())
    register_builtin_tool_source("workspace_files", WorkspaceToolSource())
    register_builtin_tool_source("tool_results", ToolResultReaderSource())
    register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    register_builtin_tool_source("task_list", TaskListToolSource())
    register_builtin_tool_source("ask_user", AskUserToolSource())
    register_builtin_tool_source("code_execution", CodeExecutionToolSource())
    register_builtin_tool_source("script_tools", ScriptToolSource())


register_builtin_tool_sources()

__all__ = [
    "AskUserToolSource",
    "CodeExecutionToolSource",
    "ResolvedToolset",
    "STATIC_DYNAMIC_TOOL_THRESHOLD",
    "ScriptToolSource",
    "SessionFileToolSource",
    "TaskListToolSource",
    "ToolResolver",
    "ToolResultReaderSource",
    "ToolSourceContext",
    "WorkerToolResolver",
    "WorkspaceToolSource",
    "authorize_user_tool_call",
    "collect_tool_specs",
    "compute_skill_allowed_tools",
    "confirm_invocation_success",
    "default_tool_sources",
    "finalize_resolved_toolset",
    "make_worker_tool_resolver",
    "register_builtin_tool_sources",
    "resolve_run_toolset",
    "supports_tools",
]


def default_tool_sources() -> tuple[ToolSource, ...]:
    return iter_builtin_tool_sources()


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


def compute_skill_allowed_tools(
    skill_files: dict[str, str],
    tools: Sequence[BaseTool],
    aliases: dict[str, str],
    available_tools: Sequence,
    mcp_rows: Sequence,
) -> dict[str, frozenset[str]]:
    raw_to_model = {item.name: model_tool_name(item) for item in available_tools}
    for row, _conn in mcp_rows:
        model_name = mcp_model_tool_name(row.connection_id, row.remote_name)
        raw_to_model.setdefault(row.remote_name, model_name)
        raw_to_model.setdefault(row.display_name, model_name)
    return compute_registered_skill_allowed_tools(skill_files, tools, aliases, raw_to_model)


def finalize_resolved_toolset(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    tools: list[BaseTool],
    interrupt_on: dict[str, bool],
    available_tools: Sequence,
    available_mcp: Sequence,
    skill_files: dict[str, str],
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
        settings.mcp.tool_schema_mode == McpToolSchemaMode.DYNAMIC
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
    for row, _conn in available_mcp:
        target = mcp_model_tool_name(row.connection_id, row.remote_name)
        if target in existing_names and row.remote_name not in existing_names and row.remote_name not in aliases:
            aliases[row.remote_name] = target
    catalog = skill_tool_catalog(available_tools, aliases)
    if available_mcp:
        mcp_lines = [
            f"- {row.display_name} -> `{mcp_model_tool_name(row.connection_id, row.remote_name)}`"
            for row, _conn in available_mcp
        ]
        catalog = (catalog + "\n" if catalog else "\n本轮授权 MCP 工具：\n") + "\n".join(mcp_lines)
    skill_allowed = compute_skill_allowed_tools(skill_files, tools, aliases, available_tools, available_mcp)
    return ResolvedToolset(
        tools=tools,
        tool_specs=tool_specs,
        interrupt_on=interrupt_on,
        deferred_tools=deferred_tools,
        aliases=aliases,
        catalog=catalog,
        skill_files=skill_files,
        skill_allowed_tools=skill_allowed,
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
        available_mcp = await load_run_mcp_tools(db, run.id, run.owner_id, run=run, settings=settings.mcp)
    except Exception:
        return "tool_access_revoked"
    skill_files = await load_registered_skill_files(db, run.id, run.owner_id)
    finalized = finalize_resolved_toolset(
        sessions=sessions,
        run=run,
        lease_token=lease_token,
        tools=list(tools),
        interrupt_on=dict(interrupt_on),
        available_tools=available_tools,
        available_mcp=available_mcp,
        skill_files=skill_files,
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
        mcp_provider: McpToolProvider | None = None,
        sources: Sequence[ToolSource] | None = None,
        sandbox_manager: SandboxSessionManager | None = None,
        settings: AppSettings | None = None,
    ) -> None:
        self._sessions = sessions
        self._mcp_provider = mcp_provider
        self._sources = sources
        self._settings = settings if settings is not None else AppSettings()
        self._sandbox_manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=self._settings)

    async def __call__(self, db: AsyncSession, run: AgentRun) -> ResolvedToolset:
        model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
        run_tools = await load_run_tools(db, run.id, run.owner_id, run=run, settings=self._settings.mcp)
        run_mcp_tools = await load_run_mcp_tools(db, run.id, run.owner_id, run=run, settings=self._settings.mcp)
        skill_files = await load_registered_skill_files(db, run.id, run.owner_id)
        source_context = ToolSourceContext(
            sessions=self._sessions,
            mcp_provider=self._mcp_provider,
            model=model,
            sandbox_manager=self._sandbox_manager,
            settings=self._settings,
            run_tools=run_tools,
            run_mcp_tools=run_mcp_tools,
            skill_files=skill_files,
        )
        active_sources = self._sources if self._sources is not None else (*default_tool_sources(), *iter_tool_sources())
        registry = ToolRegistry()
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
        available_tools = [item for item, _ in run_tools]
        finalized = finalize_resolved_toolset(
            sessions=self._sessions,
            run=run,
            lease_token=run.lease_token or "",
            tools=tools,
            interrupt_on=interrupt_on,
            available_tools=available_tools,
            available_mcp=run_mcp_tools,
            skill_files=skill_files,
            settings=self._settings,
        )
        if isinstance(finalized, str):
            raise ValueError(finalized)
        return finalized

    async def close_run(self, run_id: str) -> None:
        try:
            if self._mcp_provider is not None:
                await self._mcp_provider.close_run(run_id)
        finally:
            if self._sandbox_manager is not None:
                await self._sandbox_manager.close_run(run_id)


def make_worker_tool_resolver(
    sessions: async_sessionmaker[AsyncSession],
    *,
    mcp_sessions=None,
    mcp_provider: McpToolProvider | None = None,
    sources: Sequence[ToolSource] | None = None,
    sandbox_manager: SandboxSessionManager | None = None,
    settings: AppSettings | None = None,
) -> WorkerToolResolver:
    active_settings = settings or AppSettings()
    provider = mcp_provider if mcp_provider is not None else (McpToolProvider(mcp_sessions, settings=active_settings.mcp) if mcp_sessions is not None else None)
    return WorkerToolResolver(
        sessions,
        mcp_provider=provider,
        sources=sources,
        sandbox_manager=sandbox_manager,
        settings=settings,
    )
