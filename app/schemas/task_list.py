# -*- coding: utf-8 -*-
"""运行期动态 TaskList 输入输出契约、规范化与终态收敛规则。"""

from collections.abc import Sequence
from typing import Any

from pydantic import BaseModel, Field

from app.core.enums.run import RunState, TaskItemStatus

TASK_LIST_TOOL_NAME = "update_task_list"
MAX_TASK_ITEMS = 20
MAX_TASK_TITLE_LENGTH = 160
MAX_TASK_ID_LENGTH = 32
MAX_TASK_LIST_UPDATES_PER_RUN = 30

_TERMINAL_IN_PROGRESS_STATUS: dict[RunState, TaskItemStatus] = {
    RunState.COMPLETED: TaskItemStatus.COMPLETED,
    RunState.FAILED: TaskItemStatus.FAILED,
    RunState.TIMED_OUT: TaskItemStatus.FAILED,
    RunState.CANCELLED: TaskItemStatus.SKIPPED,
}


class TaskListItemIn(BaseModel):
    """模型提交的单条任务步骤。"""

    id: str | None = Field(default=None, description="可选稳定步骤 ID；缺省时按序号分配")
    title: str = Field(..., description="简短命令式任务步骤标题")
    status: TaskItemStatus = Field(..., description="任务步骤状态")


class UpdateTaskListIn(BaseModel):
    """全量幂等更新当前运行任务清单的请求参数。"""

    tasks: list[TaskListItemIn] = Field(..., description="按执行顺序排列的完整任务步骤列表（1-20 项）")


class TaskListItemOut(BaseModel):
    """对外公开的单条任务步骤。"""

    id: str = Field(..., description="步骤标识")
    title: str = Field(..., description="步骤标题")
    status: TaskItemStatus = Field(..., description="步骤状态")


class TaskListSnapshotOut(BaseModel):
    """对外公开的 TaskList 最新快照。"""

    version: int = Field(default=1, description="任务清单结构版本")
    revision: int = Field(..., ge=1, description="单调递增修订序号")
    items: list[TaskListItemOut] = Field(default_factory=list, description="有序任务项列表")


def normalize_task_list(tasks: Sequence[TaskListItemIn | dict[str, Any]], *, revision: int) -> dict[str, Any]:
    """校验条数、标题、去重标识和合法状态，生成标准 TaskList 快照。"""
    if revision < 1:
        raise ValueError("任务清单修订号必须大于零")
    if not 1 <= len(tasks) <= MAX_TASK_ITEMS:
        raise ValueError(f"任务清单须包含 1 至 {MAX_TASK_ITEMS} 项")
    normalized: list[dict[str, str]] = []
    seen_ids: set[str] = set()
    for index, raw in enumerate(tasks, start=1):
        if isinstance(raw, TaskListItemIn):
            raw_id = raw.id
            raw_title = raw.title
            raw_status = raw.status
        elif isinstance(raw, dict):
            raw_id = raw.get("id")
            raw_title = raw.get("title")
            raw_status = raw.get("status")
        else:
            raise ValueError("任务项格式无效")
        if not isinstance(raw_title, str):
            raise ValueError("任务标题必须为文本")
        title = raw_title.strip()
        if not title or len(title) > MAX_TASK_TITLE_LENGTH:
            raise ValueError(f"任务标题须为 1 至 {MAX_TASK_TITLE_LENGTH} 个字符")
        if raw_id is None:
            item_id = str(index)
        elif isinstance(raw_id, str):
            item_id = raw_id.strip() or str(index)
        else:
            raise ValueError("任务 ID 必须为字符串")
        if len(item_id) > MAX_TASK_ID_LENGTH:
            raise ValueError(f"任务 ID 不能超过 {MAX_TASK_ID_LENGTH} 个字符")
        if item_id in seen_ids:
            raise ValueError(f"任务 ID 重复：{item_id}")
        seen_ids.add(item_id)
        try:
            status = TaskItemStatus(raw_status)
        except ValueError:
            raise ValueError(f"无效的任务状态：{raw_status}") from None
        normalized.append(
            {
                "id": item_id,
                "title": title,
                "status": status.value,
            }
        )
    return {
        "version": 1,
        "revision": revision,
        "items": normalized,
    }


def reconcile_task_list_for_terminal_state(
    snapshot: dict[str, Any] | None,
    state: RunState | str,
) -> tuple[dict[str, Any] | None, bool]:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
        return snapshot, False
    try:
        target_run_state = RunState(state)
    except ValueError:
        return snapshot, False
    target_status = _TERMINAL_IN_PROGRESS_STATUS.get(target_run_state)
    if target_status is None:
        return snapshot, False
    changed = False
    had_in_progress = False
    reconciled_items: list[dict[str, Any]] = []
    for item in snapshot["items"]:
        if isinstance(item, dict) and item.get("status") == TaskItemStatus.IN_PROGRESS.value:
            reconciled_items.append({**item, "status": target_status.value})
            changed = True
            had_in_progress = True
        elif (
            target_run_state == RunState.COMPLETED
            and isinstance(item, dict)
            and item.get("status") == TaskItemStatus.PENDING.value
        ):
            reconciled_items.append({**item, "status": TaskItemStatus.COMPLETED.value})
            changed = True
        else:
            reconciled_items.append(dict(item) if isinstance(item, dict) else item)
    if target_run_state in {RunState.FAILED, RunState.TIMED_OUT} and not had_in_progress:
        for index, item in enumerate(reconciled_items):
            if isinstance(item, dict) and item.get("status") == TaskItemStatus.PENDING.value:
                reconciled_items[index] = {**item, "status": TaskItemStatus.FAILED.value}
                changed = True
                break
    if not changed:
        return snapshot, False
    return {**snapshot, "items": reconciled_items}, True
