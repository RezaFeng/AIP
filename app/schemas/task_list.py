"""运行期动态任务清单对外 DTO、DAG 校验与跨轮继承/终态收敛纯函数。"""

from collections import deque
from collections.abc import Mapping, Sequence
from enum import StrEnum
from typing import Any, Self

from pydantic import BaseModel, Field, model_validator

from app.core.enums.run import RunState, TaskItemStatus


class TaskLifecycleStatus(StrEnum):
    """长期任务生命周期状态单一真相枚举。"""

    ACTIVE = "active"
    PAUSED = "paused"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"
    ARCHIVED = "archived"


TASK_LIFECYCLE_STATUSES: frozenset[str] = frozenset(s.value for s in TaskLifecycleStatus)
_TERMINAL_IN_PROGRESS_STATUS = {
    RunState.FAILED: TaskItemStatus.FAILED,
    RunState.TIMED_OUT: TaskItemStatus.FAILED,
    RunState.CANCELLED: TaskItemStatus.CANCELLED,
}
_SATISFIED_DEP = frozenset({TaskItemStatus.COMPLETED.value, TaskItemStatus.SKIPPED.value})
_AUTO_UNFINISHED = frozenset({TaskItemStatus.IN_PROGRESS.value, TaskItemStatus.PENDING.value, TaskItemStatus.FAILED.value})
_RESUME_UNFINISHED = _AUTO_UNFINISHED | {TaskItemStatus.CANCELLED.value}
_NON_AUTO_INHERITABLE = frozenset({"cancelled", "completed", "archived", "paused"})


def _clean_str_list(raw: Any) -> list[str]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    return list(dict.fromkeys(x.strip() for x in raw if isinstance(x, str) and x.strip()))


def _clean_task_id(raw: Any) -> str | None:
    cleaned = raw.strip() if isinstance(raw, str) else ""
    return cleaned[:128] if cleaned else None


def _clean_task_status(raw: Any) -> str | None:
    cleaned = raw.strip().lower() if isinstance(raw, str) else ""
    return cleaned if cleaned in TASK_LIFECYCLE_STATUSES else None


def _get_field(obj: Any, key: str) -> Any:
    return obj.get(key) if isinstance(obj, Mapping) else getattr(obj, key, None)


def validate_task_dag(items: Sequence[Any]) -> None:
    """校验任务清单 DAG 不变量：唯一 ID、有效 parent_id/depends_on、无父子环与无依赖环。"""
    nodes: list[tuple[str, str | None, list[str]]] = []
    seen: set[str] = set()
    for raw in items:
        item_id = str(_get_field(raw, "id") or "").strip()
        if not item_id:
            raise ValueError("任务清单包含缺少有效步骤 id 的任务项")
        if item_id in seen:
            raise ValueError(f"任务清单存在重复的步骤 id：{item_id}")
        seen.add(item_id)
        raw_parent = _get_field(raw, "parent_id")
        parent_id = raw_parent.strip() if isinstance(raw_parent, str) and raw_parent.strip() else None
        nodes.append((item_id, parent_id, _clean_str_list(_get_field(raw, "depends_on"))))

    parent_map: dict[str, str | None] = {}
    dependents: dict[str, list[str]] = {nid: [] for nid, _, _ in nodes}
    in_degree: dict[str, int] = {nid: 0 for nid, _, _ in nodes}
    for nid, parent_id, deps in nodes:
        if parent_id is not None:
            if parent_id == nid:
                raise ValueError(f"任务项 {nid} 的 parent_id 不能指向自身")
            if parent_id not in seen:
                raise ValueError(f"任务项 {nid} 引用了不存在的父任务 parent_id={parent_id}")
        parent_map[nid] = parent_id
        for dep in deps:
            if dep == nid:
                raise ValueError(f"任务项 {nid} 不能在 depends_on 中依赖自身")
            if dep not in seen:
                raise ValueError(f"任务项 {nid} 引用了不存在的前置依赖 depends_on={dep}")
            dependents[dep].append(nid)
            in_degree[nid] += 1

    for nid in seen:
        visited = {nid}
        cur = parent_map[nid]
        while cur is not None:
            if cur in visited:
                raise ValueError(f"任务清单的父子层级 parent_id 存在循环引用（涉及步骤 {cur}）")
            visited.add(cur)
            cur = parent_map[cur]

    q = deque(nid for nid, _, _ in nodes if in_degree[nid] == 0)
    count = 0
    while q:
        cur = q.popleft()
        count += 1
        for nxt in dependents[cur]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                q.append(nxt)
    if count != len(nodes):
        cycle_ids = [nid for nid, _, _ in nodes if in_degree[nid] > 0]
        raise ValueError(f"任务清单的 depends_on 存在有向环路，涉及步骤：{', '.join(cycle_ids)}")


class TaskEvidenceItemOut(BaseModel):
    summary: str = Field(..., description="证据结论或核实摘要", examples=["Q3 物流成本同比上升 12%"])
    source: str | None = Field(default=None, description="证据来源文件、链接或查询说明", examples=["finance_q3.xlsx", None])
    artifact_id: str | None = Field(default=None, description="关联交付物 Artifact ID", examples=["550e8400-e29b-41d4-a716-446655440010", None])


class TaskListItemOut(BaseModel):
    id: str = Field(..., description="步骤标识", examples=["1"])
    title: str = Field(..., description="步骤标题", examples=["核对本月账单明细"])
    status: TaskItemStatus = Field(..., description="步骤状态", examples=["completed"])
    parent_id: str | None = Field(default=None, description="父任务步骤标识；顶层任务为空", examples=["1", None])
    depends_on: list[str] = Field(default_factory=list, description="前置依赖任务步骤标识列表", examples=[["1"], []])
    assigned_run_ids: list[str] = Field(default_factory=list, description="关联子运行 ID 列表", examples=[["550e8400-e29b-41d4-a716-446655440001"], []])
    deliverable_artifact_ids: list[str] = Field(default_factory=list, description="关联交付物 ID 列表", examples=[["550e8400-e29b-41d4-a716-446655440010"], []])


class DeliveryCheck[Metric: str](BaseModel, extra="forbid"):
    path: str = Field(min_length=1, max_length=1024, description="最终交付文件的 /workspace 绝对路径", examples=["/workspace/output/report.pdf"])
    metric: Metric = Field(description="交付物实测指标", examples=["bytes"])
    minimum: int = Field(ge=1, description="用户要求的下限，精确值时与 maximum 相同", examples=[10])
    maximum: int | None = Field(default=None, ge=1, description="验收上限", examples=[12])

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        if self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("验收下限不能超过上限")
        if not self.path.startswith("/workspace/") or any(part in {"", ".", ".."} for part in self.path.split("/")[2:]):
            raise ValueError("请提供 /workspace 下的规范文件路径")
        return self


class TaskListSnapshotOut(BaseModel):
    version: int = Field(default=1, description="任务清单结构版本", examples=[1])
    revision: int = Field(..., ge=1, description="单调递增修订序号", examples=[2])
    task_id: str | None = Field(default=None, description="长期任务唯一标识", examples=["task-550e8400e29b", None])
    task_status: TaskLifecycleStatus | None = Field(default=None, description="长期任务生命周期状态", examples=["active", "cancelled", None])
    items: list[TaskListItemOut] = Field(
        default_factory=list, description="有序任务项列表", examples=[[{"id": "1", "title": "核对账单", "status": "completed"}]]
    )
    objective: str | None = Field(default=None, description="长期任务业务目标", examples=["完成跨季度成本归因调研并输出报告", None])
    constraints: list[str] = Field(default_factory=list, description="长期任务业务约束列表", examples=[["仅采用近 12 个月审计口径"], []])
    acceptance_criteria: list[str] = Field(default_factory=list, description="长期任务验收条件列表", examples=[["结论均关联可追溯证据"], []])
    delivery_checks: list[DeliveryCheck] = Field(default_factory=list, description="按交付文件实测的量化验收条件", examples=[[]])
    decisions: list[str] = Field(default_factory=list, description="已确认关键决策列表", examples=[["按含税口径归集跨境物流费用"], []])
    evidence: list[TaskEvidenceItemOut] = Field(default_factory=list, description="已核实证据引用列表", examples=[[{"summary": "Q3 成本上升 12%"}], []])


def _clean_evidence_list(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    cleaned: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for entry in raw:
        summary = str(_get_field(entry, "summary") or "").strip()
        if not summary:
            continue
        source = str(_get_field(entry, "source") or "").strip() or None
        artifact_id = str(_get_field(entry, "artifact_id") or "").strip() or None
        key = (summary, source or "", artifact_id or "")
        if key in seen:
            continue
        seen.add(key)
        row: dict[str, Any] = {"summary": summary}
        if source:
            row["source"] = source
        if artifact_id:
            row["artifact_id"] = artifact_id
        cleaned.append(row)
    return cleaned


def extract_task_ledger_context(snapshot: Mapping[str, Any] | None) -> dict[str, Any]:
    """提取并规范化非空的长期任务档案字段。"""
    if not isinstance(snapshot, Mapping):
        return {}
    result: dict[str, Any] = {}
    if original := snapshot.get("original_request"):
        result["original_request"] = original
    if isinstance(obj := snapshot.get("objective"), str) and obj.strip():
        result["objective"] = obj.strip()
    for key in ("constraints", "acceptance_criteria", "decisions"):
        if vals := _clean_str_list(snapshot.get(key)):
            result[key] = vals
    if ev := _clean_evidence_list(snapshot.get("evidence")):
        result["evidence"] = ev
    if checks := snapshot.get("delivery_checks"):
        result["delivery_checks"] = checks
    return result


def merge_task_ledger_context(base_context: Mapping[str, Any] | None, override_context: Mapping[str, Any] | None) -> dict[str, Any]:
    """合并长期任务上下文：标量/约束按非空覆盖，decisions 与 evidence 保序去重归并。"""
    base, over = extract_task_ledger_context(base_context), extract_task_ledger_context(override_context)
    merged: dict[str, Any] = {}
    if original := base.get("original_request") or over.get("original_request"):
        merged["original_request"] = original
    if obj := over.get("objective") or base.get("objective"):
        merged["objective"] = obj
    for key in ("constraints", "acceptance_criteria", "delivery_checks"):
        if vals := (over.get(key) if key in over else base.get(key)):
            merged[key] = list(vals)
    if decisions := _clean_str_list([*(base.get("decisions") or ()), *(over.get("decisions") or ())]):
        merged["decisions"] = decisions
    if evidence := _clean_evidence_list([*(base.get("evidence") or ()), *(over.get("evidence") or ())]):
        merged["evidence"] = evidence
    return merged


def _infer_task_status(items: Sequence[Mapping[str, Any]], *, explicit_status: str | None = None, run_state: RunState | None = None) -> str:
    if explicit_status in _NON_AUTO_INHERITABLE:
        return explicit_status
    if run_state == RunState.CANCELLED:
        return "cancelled"
    if run_state in (RunState.FAILED, RunState.TIMED_OUT):
        return "failed"
    if run_state == RunState.COMPLETED:
        if items:
            return "active" if any(str(i.get("status") or TaskItemStatus.PENDING.value) in _RESUME_UNFINISHED for i in items) else "completed"
        return "completed" if explicit_status == "completed" else "active"
    if explicit_status in TASK_LIFECYCLE_STATUSES:
        return explicit_status
    if items:
        statuses = {str(i.get("status") or TaskItemStatus.PENDING.value) for i in items}
        if TaskItemStatus.CANCELLED.value in statuses and not (statuses & _AUTO_UNFINISHED):
            return "cancelled"
        if statuses <= _SATISFIED_DEP:
            return "completed"
    return "active"


def rebuild_session_task_ledger_from_runs(runs: Sequence[tuple[str, Mapping[str, Any] | None, RunState | str]]) -> dict[str, Any] | None:
    """按时间正序扫描历史主运行 task_list，直接汇总各 task_id 的最新快照（无持久化 v2 账本归一化开销）。"""
    tasks: dict[str, dict[str, Any]] = {}
    active_id: str | None = None
    for run_id, task_list, run_state in runs:
        try:
            parsed_state: RunState | None = RunState(run_state)
        except ValueError:
            parsed_state = None
        if not isinstance(task_list, Mapping):
            continue
        raw_items = task_list.get("items")
        items = [dict(i) for i in raw_items if isinstance(i, Mapping)] if isinstance(raw_items, list) else []
        ctx = extract_task_ledger_context(task_list)
        if not items and not ctx:
            active_id = None
            continue
        if task_list.get("inherited_from_run_id"):
            parsed_state = None
        tid = _clean_task_id(task_list.get("task_id")) or active_id or (f"task-{run_id}" if run_id else "task-default")
        prev = tasks.get(tid)
        status = _infer_task_status(items, explicit_status=_clean_task_status(task_list.get("task_status") or task_list.get("status")), run_state=parsed_state)
        merged_ctx = merge_task_ledger_context(prev, ctx)
        final_items = items if (items or prev is None) else list(prev.get("items") or [])
        tasks[tid] = {
            "version": 1,
            "revision": max(1, int((prev or {}).get("revision") or 0), int(task_list.get("revision") or 0)),
            "task_id": tid,
            "status": status,
            "task_status": status,
            "items": final_items,
            **({"last_run_id": run_id} if run_id else {}),
            **merged_ctx,
        }
        active_id = None if status in _NON_AUTO_INHERITABLE else tid
    return {"version": 2, "active_task_id": active_id, "tasks": tasks} if tasks else None


def get_session_task_record(raw_ledger: Mapping[str, Any] | None, task_id: str) -> dict[str, Any] | None:
    """按 task_id 读取任务快照字典；不存在返回 None。"""
    tid = _clean_task_id(task_id)
    if not tid or not isinstance(raw_ledger, Mapping):
        return None
    tasks = raw_ledger.get("tasks")
    rec = tasks.get(tid) if isinstance(tasks, Mapping) else (raw_ledger if _clean_task_id(raw_ledger.get("task_id")) == tid else None)
    if not isinstance(rec, Mapping):
        return None
    raw_items = rec.get("items")
    status = _clean_task_status(rec.get("status") or rec.get("task_status")) or "active"
    return {
        "version": 1,
        "revision": max(1, int(rec.get("revision") or 1)),
        "task_id": tid,
        "task_status": status,
        "items": [dict(i) for i in raw_items if isinstance(i, Mapping)] if isinstance(raw_items, list) else [],
        **extract_task_ledger_context(rec),
    }


def _norm_item(raw: Mapping[str, Any], idx: int, status: str) -> dict[str, Any]:
    item_id = str(raw.get("id") or "").strip() or str(idx)
    entry: dict[str, Any] = {"id": item_id, "title": str(raw.get("title") or "").strip(), "status": status}
    if isinstance(raw_parent := raw.get("parent_id"), str) and raw_parent.strip():
        entry["parent_id"] = raw_parent.strip()
    for key in ("depends_on", "assigned_run_ids", "deliverable_artifact_ids"):
        if vals := _clean_str_list(raw.get(key)):
            entry[key] = vals
    return entry


def unfinished_steps(plan: Mapping[str, Any] | None) -> list[str]:
    if not plan or plan.get("inherited_from_run_id") or plan.get("task_status", "active") != "active":
        return []
    return [item["id"] for item in plan.get("items", ()) if item.get("status", "pending") in _AUTO_UNFINISHED]


def blocked_steps(items: Sequence[Mapping[str, Any]]) -> set[str]:
    done = {item["id"] for item in items if item.get("status") in _SATISFIED_DEP}
    return {item["id"] for item in items if set(item.get("depends_on") or ()) - done}


def prepare_inherited_task_list(
    snapshot: Mapping[str, Any] | None, previous_state: RunState | str | None = None, *, explicit_resume: bool = False
) -> dict[str, Any] | None:
    """准备跨轮继承或显式恢复的任务清单快照。"""
    if not isinstance(snapshot, Mapping):
        return None
    try:
        prev = RunState(previous_state) if previous_state is not None else None
    except ValueError:
        prev = None
    snap_status = _clean_task_status(snapshot.get("task_status") or snapshot.get("status"))
    if not explicit_resume and (prev == RunState.CANCELLED or snap_status in _NON_AUTO_INHERITABLE):
        return None
    meta: dict[str, Any] = {"task_status": "active"}
    if tid := _clean_task_id(snapshot.get("task_id")):
        meta["task_id"] = tid
    ctx = extract_task_ledger_context(snapshot)
    raw_items = snapshot.get("items")
    items = [i for i in raw_items if isinstance(i, Mapping)] if isinstance(raw_items, list) else []
    if not items and not ctx and "task_id" not in meta:
        return None
    if not explicit_resume:
        if items and not any(i.get("status", "pending") in _AUTO_UNFINISHED for i in items):
            return None
        return {
            "version": 1,
            "revision": max(1, int(snapshot.get("revision") or 1)),
            **meta,
            "task_status": snap_status or "active",
            "items": [dict(item) for item in items],
            **ctx,
        }
    inherited, status_by_id, flags = [], {}, []
    for idx, raw in enumerate(items, 1):
        st = str(raw.get("status") or TaskItemStatus.PENDING.value)
        is_un = st in _RESUME_UNFINISHED
        prelim = TaskItemStatus.PENDING.value if is_un else st
        entry = _norm_item(raw, idx, prelim)
        status_by_id[entry["id"]] = prelim
        flags.append(is_un)
        inherited.append(entry)
    for entry, is_un in zip(inherited, flags):
        if is_un and all(status_by_id.get(d) in _SATISFIED_DEP for d in entry.get("depends_on") or ()):
            entry["status"] = TaskItemStatus.IN_PROGRESS.value
            break
    return {"version": 1, "revision": 1, **meta, "items": inherited, **ctx}


def prepare_resumed_task_list(snapshot: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """显式恢复指定历史任务。"""
    return prepare_inherited_task_list(snapshot, explicit_resume=True)


def reconcile_task_list_for_terminal_state(snapshot: dict[str, Any] | None, state: RunState | str) -> tuple[dict[str, Any] | None, bool]:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
        return snapshot, False
    try:
        run_state = RunState(state)
    except ValueError:
        return snapshot, False
    if run_state != RunState.COMPLETED and run_state not in _TERMINAL_IN_PROGRESS_STATUS:
        return snapshot, False
    status = _clean_task_status(snapshot.get("task_status"))
    if status in _NON_AUTO_INHERITABLE or (snapshot.get("inherited_from_run_id") and run_state != RunState.CANCELLED):
        return snapshot, False
    target = _TERMINAL_IN_PROGRESS_STATUS.get(run_state)
    items = [
        {**item, "status": target.value} if target and isinstance(item, dict) and item.get("status") == TaskItemStatus.IN_PROGRESS else item
        for item in snapshot["items"]
    ]
    next_status = _infer_task_status(items, explicit_status=status, run_state=run_state)
    changed = items != snapshot["items"] or status != next_status
    return (
        ({**snapshot, "revision": int(snapshot.get("revision") or 0) + 1, "task_status": next_status, "items": items}, True) if changed else (snapshot, False)
    )


def summarize_task_list_progress(raw_task_list: Any, *, max_in_progress: int = 2) -> str:
    """将运行期任务清单压缩为简短进度摘要文本。"""
    if not isinstance(raw_task_list, Mapping):
        return ""
    raw_items = raw_task_list.get("items")
    valid = [i for i in raw_items if isinstance(i, Mapping)] if isinstance(raw_items, list) else []
    if not valid:
        return ""
    counts = {s: sum(1 for i in valid if i.get("status") == s) for s in ("completed", "failed", "cancelled", "skipped")}
    limit = max(0, int(max_in_progress))
    in_prog = [str(i.get("title") or "").strip()[:40] for i in valid if i.get("status") == "in_progress" and str(i.get("title") or "").strip()][:limit]
    details = [
        *([f"进行中：{'；'.join(in_prog)}"] if in_prog else []),
        *([f"失败 {counts['failed']}"] if counts["failed"] else []),
        *([f"已取消 {counts['cancelled']}"] if counts["cancelled"] else []),
        *([f"已跳过 {counts['skipped']}"] if counts["skipped"] else []),
    ]
    return f"已完成 {counts['completed']}/{len(valid)}" + (f"（{'，'.join(details)}）" if details else "")
