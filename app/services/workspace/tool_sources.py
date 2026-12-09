from collections.abc import Sequence

from langchain_core.tools import BaseTool
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.enums.workspace import WorkspaceCoordination
from app.models.run import AgentRun
from app.models.workspace import WorkspaceDispatch
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    register_tool_source,
    supports_tools,
)
from app.services.workspace.handoff import read_workspace_delivery_tool
from app.services.workspace.orchestrator import DELEGATE_TO_AGENT_TOOL, workspace_delegation_tool

_DELEGATE_TO_AGENT_ENTRY = ToolCatalogEntry(
    model_name=DELEGATE_TO_AGENT_TOOL,
    display_name="委派专职成员",
    description="由工作区主控编排智能体并行或分波次委派任务给授权专职成员 Agent 执行",
    tier="system",
    prompt_group="delegation",
)
_READ_WORKSPACE_DELIVERY_ENTRY = ToolCatalogEntry(
    model_name="read_workspace_delivery",
    display_name="读取工作区交付",
    description="按字符偏移分页读取授权工作区前序或参考成员交付正文",
    tier="system",
)


class WorkspaceDelegationToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (_DELEGATE_TO_AGENT_ENTRY,)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or run.agent_id is not None or run.session_id is not None:
            return ()
        dispatch = await db.scalar(select(WorkspaceDispatch).where(WorkspaceDispatch.fallback_run_id == run.id))
        if dispatch is None or dispatch.coordination != WorkspaceCoordination.PENDING:
            return ()
        routing = dispatch.routing or {}
        allowed_ids = frozenset(
            int(item)
            for item in (routing.get("allowed_agent_ids") or ())
            if isinstance(item, int) and item > 0
        )
        if not allowed_ids:
            return ()
        thread_id = dispatch.thread_id
        turn = dispatch.turn

        def delegation_factory(tool_ctx: ToolContext) -> BaseTool:
            return workspace_delegation_tool(
                tool_ctx,
                thread_id=thread_id,
                turn=turn,
                allowed_agent_ids=allowed_ids,
            )

        return (
            ToolSpec(
                name=_DELEGATE_TO_AGENT_ENTRY.model_name,
                factory=delegation_factory,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                call_kind=RunCallKind.TOOL,
                display_name=_DELEGATE_TO_AGENT_ENTRY.display_name,
                prompt_group=_DELEGATE_TO_AGENT_ENTRY.prompt_group,
                consumes_tool_budget=False,
                uses_execution_slot=False,
                exclusive_scope="action",
            ),
        )


class WorkspaceDeliveryToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (_READ_WORKSPACE_DELIVERY_ENTRY,)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        if run.workspace_predecessor_id is None and not bool(run.workspace_source_ids):
            return ()
        return (
            ToolSpec(
                name=_READ_WORKSPACE_DELIVERY_ENTRY.model_name,
                factory=read_workspace_delivery_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_READ_WORKSPACE_DELIVERY_ENTRY.display_name,
                uses_execution_slot=False,
            ),
        )


def register_workspace_tool_sources() -> None:
    register_tool_source("workspace_delegation", WorkspaceDelegationToolSource())
    register_tool_source("workspace_delivery", WorkspaceDeliveryToolSource())
