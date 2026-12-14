"""运行期动态任务清单对外 DTO 与跨轮继承/终态收敛纯函数（配合原生 pydantic_ai_harness.Planning 使用）。"""

from typing import Any

from pydantic import BaseModel, Field

from app.core.enums.run import RunState, TaskItemStatus

_TERMINAL_IN_PROGRESS_STATUS: dict[RunState, TaskItemStatus] = {
    RunState.COMPLETED: TaskItemStatus.COMPLETED,
    RunState.FAILED: TaskItemStatus.FAILED,
    RunState.TIMED_OUT: TaskItemStatus.FAILED,
    RunState.CANCELLED: TaskItemStatus.SKIPPED,
}

_INCOMPLETE_RUN_STATES = frozenset(
    {
        RunState.CANCELLED,
        RunState.FAILED,
        RunState.TIMED_OUT,
        RunState.INTERRUPTED,
    }
)


class TaskListItemOut(BaseModel):
    id: str = Field(..., description="步骤标识", examples=["1"])
    title: str = Field(..., description="步骤标题", examples=["核对本月账单明细"])
    status: TaskItemStatus = Field(..., description="步骤状态", examples=["completed"])


class TaskListSnapshotOut(BaseModel):
    version: int = Field(default=1, description="任务清单结构版本", examples=[1])
    revision: int = Field(..., ge=1, description="单调递增修订序号", examples=[2])
    items: list[TaskListItemOut] = Field(
        default_factory=list,
        description="有序任务项列表",
        examples=[[{"id": "1", "title": "核对本月账单明细", "status": "completed"}]],
    )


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
    unfinished = {TaskItemStatus.IN_PROGRESS.value, TaskItemStatus.PENDING.value, TaskItemStatus.FAILED.value}
    if prev in _INCOMPLETE_RUN_STATES:
        unfinished.add(TaskItemStatus.SKIPPED.value)
    if not any(item.get("status") in unfinished for item in items):
        return None
    inherited: list[dict[str, str]] = []
    activated = False
    for index, item in enumerate(items, start=1):
        status = str(item.get("status") or TaskItemStatus.PENDING.value)
        raw_id = item.get("id")
        item_id = raw_id.strip() if isinstance(raw_id, str) and raw_id.strip() else str(index)
        title = str(item.get("title") or "").strip()
        if status in unfinished:
            next_status = TaskItemStatus.IN_PROGRESS.value if not activated else TaskItemStatus.PENDING.value
            activated = True
        else:
            next_status = status
        inherited.append({"id": item_id, "title": title, "status": next_status})
    return {"version": 1, "revision": 1, "items": inherited}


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


def summarize_task_list_progress(raw_task_list: Any, *, max_in_progress: int = 2) -> str:
    """将运行期任务清单快照压缩为简短进度摘要文本。"""
    if not isinstance(raw_task_list, dict):
        return ""
    items = raw_task_list.get("items")
    if not isinstance(items, list) or not items:
        return ""
    valid_items = [item for item in items if isinstance(item, dict)]
    if not valid_items:
        return ""
    total = len(valid_items)
    done = sum(
        1
        for item in valid_items
        if item.get("status") in (TaskItemStatus.COMPLETED.value, TaskItemStatus.SKIPPED.value)
    )
    in_prog: list[str] = []
    limit = max(0, int(max_in_progress))
    if limit > 0:
        for item in valid_items:
            if item.get("status") == TaskItemStatus.IN_PROGRESS.value:
                title = str(item.get("title") or "").strip()[:40]
                if title:
                    in_prog.append(title)
                if len(in_prog) >= limit:
                    break
    return f"已完成 {done}/{total}" + (f"（进行中：{'；'.join(in_prog)}）" if in_prog else "")
