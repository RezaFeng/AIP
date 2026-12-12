from collections.abc import Mapping, Sequence
from typing import Any

from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import ToolReturn, ToolReturnPart
from pydantic_ai.tools import Tool
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.schemas.task_list import (
    MAX_TASK_LIST_UPDATES_PER_RUN,
    TASK_LIST_TOOL_NAME,
    TaskListItemIn,
    UpdateTaskListIn,
    format_task_list_markdown,
    normalize_task_list,
)
from app.services.runs.events import persist_run_task_list
from app.services.runs.streaming.bus import notify_run_event
from app.services.tools.registry import (
    ControlStateContext,
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_native_tool,
    supports_tools,
)

TASK_LIST_CATALOG_ENTRY = ToolCatalogEntry(
    model_name=TASK_LIST_TOOL_NAME,
    display_name="更新任务清单",
    description="在复杂多步骤任务中动态拆解并实时同步步骤进度",
    tier="system",
    prompt_group="task_list",
)


def extract_task_list_control_state(
    _ctx: ControlStateContext,
    msg: ToolReturn[Any] | ToolReturnPart,
    _state: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    artifact = msg.metadata if isinstance(msg.metadata, dict) else None
    if isinstance(artifact, dict) and isinstance(artifact.get("items"), list):
        return {
            "task_list": artifact,
            "steps_since_task_update": 0,
        }
    return {}


def build_task_list_spec(run_id: str) -> ToolSpec:
    return ToolSpec(
        name=TASK_LIST_CATALOG_ENTRY.model_name,
        factory=task_list_tool,
        enabled=lambda current: current.id == run_id,
        requires_approval=False,
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        call_kind=RunCallKind.PLAN,
        display_name=TASK_LIST_CATALOG_ENTRY.display_name,
        prompt_group=TASK_LIST_CATALOG_ENTRY.prompt_group,
        consumes_tool_budget=False,
        uses_execution_slot=False,
        control_plane=True,
        extract_control_state=extract_task_list_control_state,
    )


def task_list_tool(context: ToolContext) -> Tool[Any]:
    async def update_task_list(ctx: ToolContext, args: dict[str, Any]) -> ToolReturn[str]:
        tasks: list[TaskListItemIn] = args["tasks"]
        async with ctx.sessions.begin() as db:
            run = await ctx.require_active(db, enabled=lambda current: current.id == ctx.run_id)
            current_snapshot: dict[str, Any] = run.task_list if isinstance(run.task_list, dict) else {}
            previous_revision = int(current_snapshot.get("revision") or 0)
            if previous_revision >= MAX_TASK_LIST_UPDATES_PER_RUN:
                raise ModelRetry("任务清单更新次数已达本轮上限，请直接继续完成剩余工作并输出最终结果。")
            try:
                snapshot = normalize_task_list(tasks, revision=previous_revision + 1, enforce_active_step=True)
            except ValueError as exc:
                raise ModelRetry(str(exc)) from None
            await persist_run_task_list(
                db,
                run.id,
                ctx.lease_token,
                snapshot,
                tool_call_id=ctx.runtime.tool_call_id,
            )
        redis_enabled = (getattr(ctx, "settings", None) or AppSettings()).run.redis_enabled
        await notify_run_event(ctx.run_id, redis_enabled=redis_enabled)
        return ToolReturn(return_value=format_task_list_markdown(snapshot), metadata=snapshot)

    return make_native_tool(
        name=TASK_LIST_TOOL_NAME,
        description=(
            "创建并更新当前会话的任务进度清单，向用户实时呈现工作计划与推进状态。\n"
            "何时必须主动调用：\n"
            "1. 3 步及以上的多阶段复杂任务（例如“先检索/收集资料 → 再分析/设计大纲 → 最后生成文档或交付物”）；\n"
            "2. 用户一次提出多个子目标、逗号/序号分隔的多项要求，或需要跨多个工具协作完成的流程；\n"
            "3. 用户显式要求列出计划、大纲或分步进度。\n"
            "调用时机：收到上述任务指令后，在首轮开始执行第一步工作时即刻调用本工具"
            "（可与首轮首个只读探查工具在同一响应中并行发起），将第一步标为 in_progress、后续步骤标为 pending。\n"
            "何时跳过：单步直接问答、纯概念解释，或 1 至 2 次简单工具调用即可完成的琐碎操作，直接执行，禁止调用本工具。\n"
            "状态与推进规范：每次调用须提交完整任务清单并保持各步骤 id 不变；只要存在未完成步骤，必须始终保持唯一 in_progress；"
            "每完成一步立即在下一轮与下一步工具调用并行将其标为 completed 并激活下一步，严禁积压到末尾批量更新；"
            "若当前步骤遇到报错、未验证通过或被阻塞而未真正完成，必须保持 in_progress，绝不虚假标为 completed。"
        ),
        handler=update_task_list,
        args_model=UpdateTaskListIn,
        sequential=True,
        metadata={"control_plane": True, "exclusive_scope": None, "requires_approval": False},
        base_context=context,
    )


class TaskListToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (TASK_LIST_CATALOG_ENTRY,)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        return (build_task_list_spec(run.id),)
