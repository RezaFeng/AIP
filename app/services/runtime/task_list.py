# -*- coding: utf-8 -*-
"""运行期动态 TaskList 规划工具与租约校验持久化实现。"""

import json
from typing import Any

from langchain_core.tools import BaseTool, StructuredTool, ToolException
from sqlalchemy import update

from app.core.enums.run import RunEventType, RunState, TaskItemStatus
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.models.base import shanghai_now
from app.schemas.task_list import (
    MAX_TASK_LIST_UPDATES_PER_RUN,
    TASK_LIST_TOOL_NAME,
    TaskListItemIn,
    UpdateTaskListIn,
    normalize_task_list,
)
from app.services.runtime.event_stream import notify_run_event
from app.services.runtime.manager import RunConflictError, append_running_event
from app.services.tools.execution import CURRENT_TOOL_CALL_ID
from app.services.tools.registry import ToolContext

TASK_LIST_PROMPT_FRAGMENT = (
    "\n仅当任务明确需要 3 步及以上协作、检索或工具编排时，使用 update_task_list 拆解有序任务清单并持续同步各步骤状态；"
    "简单问答、寒暄或 1-2 步即可直接回答的任务禁止调用 update_task_list。"
    "每次调用须提交完整清单，标题简短明确，当前执行项标记为 in_progress，结束后及时更新；"
    "更新清单时可与当前步骤的业务工具在同一轮并行调用，减少额外模型请求消耗。"
)


def task_list_tool(context: ToolContext) -> BaseTool:
    """构建同事务持久化 AgentRun.task_list 与 TASK_LIST_UPDATED 事件的规划工具。"""

    async def update_task_list(tasks: list[TaskListItemIn]) -> str:
        """创建或全量更新当前运行的动态任务进度清单，仅用于 3 步及以上复杂任务。"""
        async with context.sessions.begin() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            current_snapshot: dict[str, Any] = run.task_list if isinstance(run.task_list, dict) else {}
            previous_revision = int(current_snapshot.get("revision") or 0)
            if previous_revision >= MAX_TASK_LIST_UPDATES_PER_RUN:
                raise ToolException("任务清单更新次数已达本轮上限，请直接继续完成剩余工作并输出最终结果。")
            try:
                snapshot = normalize_task_list(tasks, revision=previous_revision + 1)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            now = shanghai_now(naive=True)
            result = await db.execute(
                update(AgentRun)
                .where(
                    AgentRun.id == run.id,
                    AgentRun.state == RunState.RUNNING,
                    AgentRun.lease_token == context.lease_token,
                    AgentRun.lease_expires_at > now,
                )
                .values(task_list=snapshot)
                .execution_options(synchronize_session=False)
            )
            if result.rowcount != 1:
                raise RunConflictError("执行器租约已失效")
            await append_running_event(
                db,
                run.id,
                context.lease_token,
                RunEventType.TASK_LIST_UPDATED,
                tool_call_id=CURRENT_TOOL_CALL_ID.get(),
                tool_name=TASK_LIST_TOOL_NAME,
                details=snapshot,
            )
        redis_enabled = (getattr(context, "settings", None) or AppSettings()).run.redis_enabled
        await notify_run_event(context.run_id, redis_enabled=redis_enabled)
        items = snapshot["items"]
        return json.dumps(
            {
                "revision": snapshot["revision"],
                "total": len(items),
                "completed": sum(1 for item in items if item["status"] == TaskItemStatus.COMPLETED.value),
                "in_progress": sum(1 for item in items if item["status"] == TaskItemStatus.IN_PROGRESS.value),
            },
            ensure_ascii=False,
        )

    tool = StructuredTool.from_function(
        coroutine=update_task_list,
        name=TASK_LIST_TOOL_NAME,
        description="创建或更新当前复杂任务的动态步骤进度清单；仅在 3 步及以上多步骤任务中使用，简单问答禁止调用。",
        args_schema=UpdateTaskListIn,
    )
    tool.handle_tool_error = True
    return tool
