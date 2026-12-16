"""运行期动态任务清单对外 DTO 与跨轮继承/终态收敛纯函数（配合原生 pydantic_ai_harness.Planning 使用）。"""

from collections import deque
from collections.abc import Mapping, Sequence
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

_SATISFIED_DEPENDENCY_STATUSES = frozenset(
    {
        TaskItemStatus.COMPLETED.value,
        TaskItemStatus.SKIPPED.value,
    }
)


def _clean_str_list(raw: Any) -> list[str]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    return list(dict.fromkeys(item.strip() for item in raw if isinstance(item, str) and item.strip()))


def _extract_dag_fields(item: Any) -> tuple[str, str | None, list[str]]:
    if isinstance(item, Mapping):
        raw_id = item.get("id")
        raw_parent = item.get("parent_id")
        raw_deps = item.get("depends_on")
    else:
        raw_id = getattr(item, "id", None)
        raw_parent = getattr(item, "parent_id", None)
        raw_deps = getattr(item, "depends_on", None)
    item_id = raw_id.strip() if isinstance(raw_id, str) else ""
    parent_id = raw_parent.strip() if isinstance(raw_parent, str) and raw_parent.strip() else None
    depends_on = _clean_str_list(raw_deps)
    return item_id, parent_id, depends_on


def validate_task_dag(items: Sequence[Any]) -> None:
    """严格校验任务清单 DAG 不变量：唯一 ID、非悬空 parent_id/depends_on、无自环、无父子环与 Kahn 拓扑无有向环。"""
    nodes: list[tuple[str, str | None, list[str]]] = []
    seen_ids: set[str] = set()
    for raw_item in items:
        item_id, parent_id, depends_on = _extract_dag_fields(raw_item)
        if not item_id:
            raise ValueError("任务清单包含缺少有效步骤 id 的任务项")
        if item_id in seen_ids:
            raise ValueError(f"任务清单存在重复的步骤 id：{item_id}")
        seen_ids.add(item_id)
        nodes.append((item_id, parent_id, depends_on))

    parent_map: dict[str, str | None] = {}
    dependents: dict[str, list[str]] = {item_id: [] for item_id, _, _ in nodes}
    in_degree: dict[str, int] = {item_id: 0 for item_id, _, _ in nodes}

    for item_id, parent_id, depends_on in nodes:
        if parent_id is not None:
            if parent_id == item_id:
                raise ValueError(f"任务项 {item_id} 的 parent_id 不能指向自身")
            if parent_id not in seen_ids:
                raise ValueError(f"任务项 {item_id} 引用了不存在的父任务 parent_id={parent_id}")
        parent_map[item_id] = parent_id

        for dep_id in depends_on:
            if dep_id == item_id:
                raise ValueError(f"任务项 {item_id} 不能在 depends_on 中依赖自身")
            if dep_id not in seen_ids:
                raise ValueError(f"任务项 {item_id} 引用了不存在的前置依赖 depends_on={dep_id}")
            dependents[dep_id].append(item_id)
            in_degree[item_id] += 1

    # 校验 parent_id 父子层级无环
    for start_id in seen_ids:
        visited_ancestors: set[str] = {start_id}
        cur = parent_map[start_id]
        while cur is not None:
            if cur in visited_ancestors:
                raise ValueError(f"任务清单的父子层级 parent_id 存在循环引用（涉及步骤 {cur}）")
            visited_ancestors.add(cur)
            cur = parent_map[cur]

    # Kahn 拓扑排序校验 depends_on 无有向环
    queue: deque[str] = deque(item_id for item_id, _, _ in nodes if in_degree[item_id] == 0)
    visited_count = 0
    while queue:
        current = queue.popleft()
        visited_count += 1
        for nxt in dependents[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if visited_count != len(nodes):
        cycle_ids = [item_id for item_id, _, _ in nodes if in_degree[item_id] > 0]
        raise ValueError(f"任务清单的 depends_on 存在有向环路，涉及步骤：{', '.join(cycle_ids)}")


class TaskListItemOut(BaseModel):
    id: str = Field(..., description="步骤标识", examples=["1"])
    title: str = Field(..., description="步骤标题", examples=["核对本月账单明细"])
    status: TaskItemStatus = Field(..., description="步骤状态", examples=["completed"])
    parent_id: str | None = Field(default=None, description="父任务步骤标识；顶层任务为空", examples=["1", None])
    depends_on: list[str] = Field(default_factory=list, description="前置依赖任务步骤标识列表", examples=[["1"], []])
    assigned_run_ids: list[str] = Field(
        default_factory=list,
        description="关联执行该任务项的子运行 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440001"], []],
    )
    deliverable_artifact_ids: list[str] = Field(
        default_factory=list,
        description="该任务项关联产出的正式交付物 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440010"], []],
    )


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
    inherited: list[dict[str, Any]] = []
    preliminary_status_by_id: dict[str, str] = {}
    unfinished_flags: list[bool] = []
    for index, item in enumerate(items, start=1):
        status = str(item.get("status") or TaskItemStatus.PENDING.value)
        raw_id = item.get("id")
        item_id = raw_id.strip() if isinstance(raw_id, str) and raw_id.strip() else str(index)
        title = str(item.get("title") or "").strip()
        is_unfinished = status in unfinished
        preliminary_status = TaskItemStatus.PENDING.value if is_unfinished else status
        preliminary_status_by_id[item_id] = preliminary_status
        unfinished_flags.append(is_unfinished)

        entry: dict[str, Any] = {"id": item_id, "title": title, "status": preliminary_status}
        raw_parent = item.get("parent_id")
        parent_id = raw_parent.strip() if isinstance(raw_parent, str) and raw_parent.strip() else None
        if parent_id is not None:
            entry["parent_id"] = parent_id
        depends_on = _clean_str_list(item.get("depends_on"))
        if depends_on:
            entry["depends_on"] = depends_on
        assigned_run_ids = _clean_str_list(item.get("assigned_run_ids"))
        if assigned_run_ids:
            entry["assigned_run_ids"] = assigned_run_ids
        deliverable_artifact_ids = _clean_str_list(item.get("deliverable_artifact_ids"))
        if deliverable_artifact_ids:
            entry["deliverable_artifact_ids"] = deliverable_artifact_ids
        inherited.append(entry)

    # 跨轮恢复时仅将 depends_on 全部处于 completed/skipped 的首个未完成项置为 in_progress
    for entry, is_unfinished in zip(inherited, unfinished_flags):
        if not is_unfinished:
            continue
        deps = entry.get("depends_on") or ()
        if all(preliminary_status_by_id.get(dep_id) in _SATISFIED_DEPENDENCY_STATUSES for dep_id in deps):
            entry["status"] = TaskItemStatus.IN_PROGRESS.value
            break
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
