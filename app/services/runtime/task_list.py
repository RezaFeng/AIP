from typing import Any

from langchain_core.tools import BaseTool, StructuredTool, ToolException

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.schemas.task_list import (
    MAX_TASK_LIST_UPDATES_PER_RUN,
    TASK_LIST_TOOL_NAME,
    TaskListItemIn,
    UpdateTaskListIn,
    format_task_list_markdown,
    normalize_task_list,
)
from app.services.runtime.event_stream import notify_run_event
from app.services.runtime.manager import persist_run_task_list
from app.services.tools.execution import CURRENT_TOOL_CALL_ID
from app.services.tools.registry import ToolContext, ToolSpec, attach_tool_spec

TASK_LIST_PROMPT_FRAGMENT = (
    "\n仅 3 步以上复杂任务使用 update_task_list，简单问答禁止调用。"
    "每次提交完整清单且保持 id 不变，有 pending 时须保持唯一 in_progress；"
    "每完成一步须在下一轮与下一步工具并行更新进度，严禁末尾批量跳标 completed。"
)


def extract_task_list_control_state(_run_id: str, msg: Any) -> dict[str, Any]:
    artifact = getattr(msg, "artifact", None)
    if isinstance(artifact, dict) and isinstance(artifact.get("items"), list):
        return {
            "task_list": artifact,
            "steps_since_task_update": 0,
        }
    return {}


def build_task_list_spec(run_id: str) -> ToolSpec:
    return ToolSpec(
        name=TASK_LIST_TOOL_NAME,
        factory=task_list_tool,
        enabled=lambda current: current.id == run_id,
        requires_approval=False,
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        call_kind=RunCallKind.PLAN,
        display_name="更新任务清单",
        prompt_fragment=TASK_LIST_PROMPT_FRAGMENT,
        consumes_tool_budget=False,
        uses_execution_slot=False,
        control_plane=True,
        extract_control_state=extract_task_list_control_state,
    )


def task_list_tool(context: ToolContext) -> BaseTool:
    async def update_task_list(tasks: list[TaskListItemIn]) -> tuple[str, dict[str, Any]]:
        async with context.sessions.begin() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            current_snapshot: dict[str, Any] = run.task_list if isinstance(run.task_list, dict) else {}
            previous_revision = int(current_snapshot.get("revision") or 0)
            if previous_revision >= MAX_TASK_LIST_UPDATES_PER_RUN:
                raise ToolException("任务清单更新次数已达本轮上限，请直接继续完成剩余工作并输出最终结果。")
            try:
                snapshot = normalize_task_list(tasks, revision=previous_revision + 1, enforce_active_step=True)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            await persist_run_task_list(
                db,
                run.id,
                context.lease_token,
                snapshot,
                tool_call_id=CURRENT_TOOL_CALL_ID.get(),
            )
        redis_enabled = (getattr(context, "settings", None) or AppSettings()).run.redis_enabled
        await notify_run_event(context.run_id, redis_enabled=redis_enabled)
        return format_task_list_markdown(snapshot), snapshot

    tool = StructuredTool.from_function(
        coroutine=update_task_list,
        name=TASK_LIST_TOOL_NAME,
        description="创建或更新当前复杂任务的动态步骤进度清单；仅在 3 步及以上多步骤任务中使用，简单问答禁止调用。",
        args_schema=UpdateTaskListIn,
        response_format="content_and_artifact",
    )
    tool.handle_tool_error = True
    return attach_tool_spec(tool, build_task_list_spec(context.run_id))
