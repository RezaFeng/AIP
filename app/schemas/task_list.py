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

_STATUS_MARKERS: dict[str, str] = {
    TaskItemStatus.COMPLETED.value: "[✓]",
    TaskItemStatus.IN_PROGRESS.value: "[→]",
    TaskItemStatus.FAILED.value: "[✗]",
    TaskItemStatus.SKIPPED.value: "[-]",
    TaskItemStatus.PENDING.value: "[ ]",
}

_INCOMPLETE_RUN_STATES = frozenset(
    {
        RunState.CANCELLED,
        RunState.FAILED,
        RunState.TIMED_OUT,
        RunState.INTERRUPTED,
    }
)


class TaskListItemIn(BaseModel):
    id: str | None = Field(default=None, description="可选稳定步骤 ID；缺省时按序号分配")
    title: str = Field(..., description="简短命令式任务步骤标题")
    status: TaskItemStatus = Field(..., description="任务步骤状态")


class UpdateTaskListIn(BaseModel):
    tasks: list[TaskListItemIn] = Field(..., description="按执行顺序排列的完整任务步骤列表（1-20 项）")


class TaskListItemOut(BaseModel):
    id: str = Field(..., description="步骤标识")
    title: str = Field(..., description="步骤标题")
    status: TaskItemStatus = Field(..., description="步骤状态")


class TaskListSnapshotOut(BaseModel):
    version: int = Field(default=1, description="任务清单结构版本")
    revision: int = Field(..., ge=1, description="单调递增修订序号")
    items: list[TaskListItemOut] = Field(default_factory=list, description="有序任务项列表")


def normalize_task_list(
    tasks: Sequence[TaskListItemIn | dict[str, Any]],
    *,
    revision: int,
    enforce_active_step: bool = False,
) -> dict[str, Any]:
    if revision < 1:
        raise ValueError("任务清单修订号必须大于零")
    if not 1 <= len(tasks) <= MAX_TASK_ITEMS:
        raise ValueError(f"任务清单须包含 1 至 {MAX_TASK_ITEMS} 项")
    normalized: list[dict[str, str]] = []
    seen_ids: set[str] = set()
    in_progress_count = 0
    pending_count = 0
    failed_count = 0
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
        if status == TaskItemStatus.IN_PROGRESS:
            in_progress_count += 1
        elif status == TaskItemStatus.PENDING:
            pending_count += 1
        elif status == TaskItemStatus.FAILED:
            failed_count += 1
        normalized.append(
            {
                "id": item_id,
                "title": title,
                "status": status.value,
            }
        )
    if in_progress_count > 1:
        raise ValueError("同一时刻最多只能有一个步骤处于 in_progress 状态")
    if enforce_active_step and pending_count > 0 and in_progress_count == 0 and failed_count == 0:
        raise ValueError("存在待执行（pending）步骤时，必须将当前正在执行的步骤标记为 in_progress")
    return {
        "version": 1,
        "revision": revision,
        "items": normalized,
    }


def active_task_id(snapshot: dict[str, Any] | None) -> str | None:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
        return None
    for item in snapshot["items"]:
        if isinstance(item, dict) and item.get("status") == TaskItemStatus.IN_PROGRESS.value:
            item_id = item.get("id")
            if isinstance(item_id, str) and item_id:
                return item_id
    return None


def has_unfinished_tasks(snapshot: dict[str, Any] | None) -> bool:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
        return False
    return any(
        isinstance(item, dict)
        and item.get("status") in {TaskItemStatus.IN_PROGRESS.value, TaskItemStatus.PENDING.value, TaskItemStatus.FAILED.value}
        for item in snapshot["items"]
    )


def format_task_list_markdown(snapshot: dict[str, Any]) -> str:
    items = [item for item in snapshot.get("items", []) if isinstance(item, dict)]
    revision = int(snapshot.get("revision") or 1)
    completed = sum(1 for item in items if item.get("status") == TaskItemStatus.COMPLETED.value)
    lines = [f"任务清单 (revision={revision}, 已完成 {completed}/{len(items)})"]
    for item in items:
        status = str(item.get("status") or TaskItemStatus.PENDING.value)
        marker = _STATUS_MARKERS.get(status, "[ ]")
        lines.append(f"{marker} {item.get('id', '')}: {item.get('title', '')} ({status})")
    return "\n".join(lines)


def prepare_inherited_task_list(
    snapshot: dict[str, Any] | None,
    previous_state: RunState | str | None = None,
) -> dict[str, Any] | None:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
        return None
    items = [item for item in snapshot["items"] if isinstance(item, dict)]
    if not items:
        return None
    try:
        prev = RunState(previous_state) if previous_state is not None else None
    except ValueError:
        prev = None
    unfinished_statuses = {
        TaskItemStatus.IN_PROGRESS.value,
        TaskItemStatus.PENDING.value,
        TaskItemStatus.FAILED.value,
    }
    if prev in _INCOMPLETE_RUN_STATES:
        unfinished_statuses.add(TaskItemStatus.SKIPPED.value)
    if not any(item.get("status") in unfinished_statuses for item in items):
        return None
    inherited: list[dict[str, Any]] = []
    activated = False
    for item in items:
        status = item.get("status")
        if status in unfinished_statuses:
            next_status = TaskItemStatus.IN_PROGRESS.value if not activated else TaskItemStatus.PENDING.value
            activated = True
            inherited.append({"id": item.get("id"), "title": item.get("title"), "status": next_status})
        else:
            inherited.append({"id": item.get("id"), "title": item.get("title"), "status": status})
    return normalize_task_list(inherited, revision=1)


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
    return {**snapshot, "revision": int(snapshot.get("revision") or 0) + 1, "items": reconciled_items}, True
