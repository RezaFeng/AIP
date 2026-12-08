from collections.abc import Awaitable, Callable, Sequence

from langchain_core.tools import BaseTool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.mcp.provider import McpToolProvider
from app.services.runtime.tool_sources_builtin import (
    MEMORY_PROMPT_FRAGMENT,
    SKILL_REPORT_PROMPT_FRAGMENT,
    AskUserToolSource,
    CodeExecutionToolSource,
    DynamicSkillToolSource,
    KnowledgeToolSource,
    MemoryToolSource,
    SessionFileToolSource,
    SkillReportToolSource,
    TaskListToolSource,
    WorkspaceDelegationToolSource,
    WorkspaceDeliveryToolSource,
    supports_tools,
)
from app.services.runtime.tool_sources_managed import (
    McpToolSource,
    ScriptToolSource,
    SkillScriptRunnerToolSource,
    ToolResultReaderSource,
    authorize_mcp_tool_call,
    authorize_user_tool_call,
    confirm_invocation_success,
    run_unmanaged_skill_script_entries,
)
from app.services.tools.registry import ToolRegistry, ToolSource, ToolSourceContext, iter_tool_sources
from app.services.tools.sandbox_sessions import SandboxSessionManager

ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[tuple[list[BaseTool], dict[str, bool]]]]

__all__ = [
    "MEMORY_PROMPT_FRAGMENT",
    "SKILL_REPORT_PROMPT_FRAGMENT",
    "AskUserToolSource",
    "CodeExecutionToolSource",
    "DynamicSkillToolSource",
    "KnowledgeToolSource",
    "McpToolSource",
    "MemoryToolSource",
    "ScriptToolSource",
    "SessionFileToolSource",
    "SkillReportToolSource",
    "SkillScriptRunnerToolSource",
    "TaskListToolSource",
    "ToolResolver",
    "ToolResultReaderSource",
    "WorkerToolResolver",
    "WorkspaceDelegationToolSource",
    "WorkspaceDeliveryToolSource",
    "authorize_mcp_tool_call",
    "authorize_user_tool_call",
    "confirm_invocation_success",
    "default_tool_sources",
    "make_worker_tool_resolver",
    "run_unmanaged_skill_script_entries",
    "supports_tools",
]


def default_tool_sources() -> tuple[ToolSource, ...]:
    return (
        KnowledgeToolSource(),
        SessionFileToolSource(),
        WorkspaceDelegationToolSource(),
        MemoryToolSource(),
        WorkspaceDeliveryToolSource(),
        CodeExecutionToolSource(),
        SkillReportToolSource(),
        SkillScriptRunnerToolSource(),
        DynamicSkillToolSource(),
        TaskListToolSource(),
        AskUserToolSource(),
        ToolResultReaderSource(),
        ScriptToolSource(),
        McpToolSource(),
    )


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

    async def __call__(self, db: AsyncSession, run: AgentRun) -> tuple[list[BaseTool], dict[str, bool]]:
        model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
        source_context = ToolSourceContext(
            sessions=self._sessions,
            mcp_provider=self._mcp_provider,
            model=model,
            sandbox_manager=self._sandbox_manager,
            settings=self._settings,
        )
        active_sources = self._sources if self._sources is not None else (*default_tool_sources(), *iter_tool_sources())
        registry = ToolRegistry()
        for source in active_sources:
            for spec in await source.specs(db, run, context=source_context):
                registry.register(spec)
        return await registry.resolve(db, run, self._sessions, settings=self._settings)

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
