"""运行期动态任务清单对外 DTO、多目标会话任务档案（v2）与跨轮继承/终态收敛纯函数（配合原生 pydantic_ai_harness.Planning 使用）。"""

from collections import deque
from collections.abc import Mapping, Sequence
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field

from app.core.context_budget import estimate_tokens
from app.core.enums.run import RunState, TaskItemStatus


class TaskLifecycleStatus(StrEnum):
    """长期任务生命周期状态单一真相枚举（供任务档案与 DTO 共同派生）。"""

    ACTIVE = "active"
    PAUSED = "paused"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"
    ARCHIVED = "archived"


TASK_LIFECYCLE_STATUSES: frozenset[str] = frozenset(status.value for status in TaskLifecycleStatus)

_TERMINAL_IN_PROGRESS_STATUS: dict[RunState, TaskItemStatus] = {
    RunState.COMPLETED: TaskItemStatus.COMPLETED,
    RunState.FAILED: TaskItemStatus.FAILED,
    RunState.TIMED_OUT: TaskItemStatus.FAILED,
    RunState.CANCELLED: TaskItemStatus.CANCELLED,
}

_SATISFIED_DEPENDENCY_STATUSES = frozenset(
    {
        TaskItemStatus.COMPLETED.value,
        TaskItemStatus.SKIPPED.value,
    }
)

_AUTO_INHERIT_UNFINISHED_STATUSES = frozenset(
    {
        TaskItemStatus.IN_PROGRESS.value,
        TaskItemStatus.PENDING.value,
        TaskItemStatus.FAILED.value,
    }
)

_EXPLICIT_RESUME_UNFINISHED_STATUSES = frozenset(
    {
        TaskItemStatus.IN_PROGRESS.value,
        TaskItemStatus.PENDING.value,
        TaskItemStatus.FAILED.value,
        TaskItemStatus.CANCELLED.value,
    }
)

_NON_AUTO_INHERITABLE_TASK_STATUSES = frozenset(
    {
        TaskLifecycleStatus.CANCELLED.value,
        TaskLifecycleStatus.COMPLETED.value,
        TaskLifecycleStatus.ARCHIVED.value,
    }
)


def _clean_str_list(raw: Any) -> list[str]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    return list(dict.fromkeys(item.strip() for item in raw if isinstance(item, str) and item.strip()))


def _clean_task_id(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    return cleaned[:128] if cleaned else None


def _clean_task_status(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip().lower()
    return cleaned if cleaned in TASK_LIFECYCLE_STATUSES else None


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


class TaskEvidenceItemOut(BaseModel):
    summary: str = Field(..., description="证据结论或核实摘要", examples=["Q3 物流成本同比上升 12%"])
    source: str | None = Field(default=None, description="证据来源文件、链接或查询说明", examples=["finance_q3.xlsx", None])
    artifact_id: str | None = Field(
        default=None,
        description="关联的不可变交付物或归档 Artifact ID",
        examples=["550e8400-e29b-41d4-a716-446655440010", None],
    )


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
    task_id: str | None = Field(
        default=None,
        description="长期任务唯一标识，用于在会话多目标任务档案中追踪与显式恢复指定任务",
        examples=["task-550e8400e29b", None],
    )
    task_status: TaskLifecycleStatus | None = Field(
        default=None,
        description="长期任务生命周期状态（active|paused|completed|cancelled|failed|archived）",
        examples=["active", "cancelled", None],
    )
    items: list[TaskListItemOut] = Field(
        default_factory=list,
        description="有序任务项列表",
        examples=[[{"id": "1", "title": "核对本月账单明细", "status": "completed"}]],
    )
    objective: str | None = Field(
        default=None,
        description="长期任务最终业务目标（独立于对话消息历史持久化）",
        examples=["完成跨季度供应链成本归因调研并输出正式报告", None],
    )
    constraints: list[str] = Field(
        default_factory=list,
        description="长期任务必须持续遵守的业务约束列表",
        examples=[["仅采用近 12 个月审计确认口径数据"], []],
    )
    acceptance_criteria: list[str] = Field(
        default_factory=list,
        description="长期任务验收条件列表",
        examples=[["每项核心结论均关联可追溯数据证据或正式交付物"], []],
    )
    decisions: list[str] = Field(
        default_factory=list,
        description="执行过程中已确认的关键业务或技术决策列表",
        examples=[["统一按含税口径归集跨境物流费用"], []],
    )
    evidence: list[TaskEvidenceItemOut] = Field(
        default_factory=list,
        description="已核实沉淀的证据及交付物引用列表",
        examples=[[{"summary": "Q3 物流成本同比上升 12%", "source": "finance_q3.xlsx"}], []],
    )


def _clean_evidence_list(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    cleaned: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str]] = set()
    for entry in raw:
        if isinstance(entry, Mapping):
            raw_summary = entry.get("summary")
            raw_source = entry.get("source")
            raw_art = entry.get("artifact_id")
        else:
            raw_summary = getattr(entry, "summary", None)
            raw_source = getattr(entry, "source", None)
            raw_art = getattr(entry, "artifact_id", None)
        summary = str(raw_summary).strip() if isinstance(raw_summary, str) else ""
        if not summary:
            continue
        source = str(raw_source).strip() if isinstance(raw_source, str) and str(raw_source).strip() else None
        artifact_id = str(raw_art).strip() if isinstance(raw_art, str) and str(raw_art).strip() else None
        dedup_key = (summary, source or "", artifact_id or "")
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)
        item_dict: dict[str, Any] = {"summary": summary}
        if source is not None:
            item_dict["source"] = source
        if artifact_id is not None:
            item_dict["artifact_id"] = artifact_id
        cleaned.append(item_dict)
    return cleaned


def extract_task_ledger_context(snapshot: Mapping[str, Any] | None) -> dict[str, Any]:
    """提取并规范化独立于消息历史的长期任务档案字段（仅输出非空键，保持旧快照结构完全兼容）。"""
    if not isinstance(snapshot, Mapping):
        return {}
    result: dict[str, Any] = {}
    raw_obj = snapshot.get("objective")
    if isinstance(raw_obj, str) and raw_obj.strip():
        result["objective"] = raw_obj.strip()
    constraints = _clean_str_list(snapshot.get("constraints"))
    if constraints:
        result["constraints"] = constraints
    criteria = _clean_str_list(snapshot.get("acceptance_criteria"))
    if criteria:
        result["acceptance_criteria"] = criteria
    decisions = _clean_str_list(snapshot.get("decisions"))
    if decisions:
        result["decisions"] = decisions
    evidence = _clean_evidence_list(snapshot.get("evidence"))
    if evidence:
        result["evidence"] = evidence
    return result


def has_task_ledger_context(snapshot: Mapping[str, Any] | None) -> bool:
    return bool(extract_task_ledger_context(snapshot))


def merge_task_ledger_context(
    base_context: Mapping[str, Any] | None,
    override_context: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """行锁或跨轮合并长期任务上下文：override 显式非空覆盖标量/约束，decisions 与 evidence 保序去重归并。"""
    base = extract_task_ledger_context(base_context)
    over = extract_task_ledger_context(override_context)
    merged: dict[str, Any] = {}
    obj = over.get("objective") or base.get("objective")
    if isinstance(obj, str) and obj:
        merged["objective"] = obj
    constraints = over.get("constraints") if "constraints" in over else base.get("constraints")
    if constraints:
        merged["constraints"] = list(constraints)
    criteria = over.get("acceptance_criteria") if "acceptance_criteria" in over else base.get("acceptance_criteria")
    if criteria:
        merged["acceptance_criteria"] = list(criteria)
    decisions = _clean_str_list([*(base.get("decisions") or ()), *(over.get("decisions") or ())])
    if decisions:
        merged["decisions"] = decisions
    evidence = _clean_evidence_list([*(base.get("evidence") or ()), *(over.get("evidence") or ())])
    if evidence:
        merged["evidence"] = evidence
    return merged


def _is_v2_session_ledger(raw: Mapping[str, Any] | None) -> bool:
    return isinstance(raw, Mapping) and int(raw.get("version") or 0) == 2 and isinstance(raw.get("tasks"), Mapping)


def _infer_task_status_from_snapshot(
    items: Sequence[Mapping[str, Any]],
    *,
    explicit_status: str | None = None,
    run_state: RunState | None = None,
) -> str:
    if run_state == RunState.CANCELLED:
        return "cancelled"
    if run_state in (RunState.FAILED, RunState.TIMED_OUT):
        return "failed"
    if run_state == RunState.COMPLETED:
        if explicit_status in ("cancelled", "archived"):
            return explicit_status
        if items:
            has_unfinished = any(
                str(item.get("status") or TaskItemStatus.PENDING.value) in _EXPLICIT_RESUME_UNFINISHED_STATUSES
                for item in items
            )
            return "active" if has_unfinished else "completed"
        if explicit_status == "completed":
            return "completed"
        return "active"
    if explicit_status in TASK_LIFECYCLE_STATUSES:
        return explicit_status
    if items:
        statuses = {str(item.get("status") or TaskItemStatus.PENDING.value) for item in items}
        if TaskItemStatus.CANCELLED.value in statuses and not (statuses & _AUTO_INHERIT_UNFINISHED_STATUSES):
            return "cancelled"
        if statuses <= _SATISFIED_DEPENDENCY_STATUSES:
            return "completed"
    return "active"


def _record_to_run_snapshot(task_id: str, record: Mapping[str, Any]) -> dict[str, Any]:
    raw_items = record.get("items")
    items = [dict(item) for item in raw_items if isinstance(item, Mapping)] if isinstance(raw_items, list) else []
    status = _clean_task_status(record.get("status") or record.get("task_status")) or "active"
    rev = max(1, int(record.get("revision") or 1))
    ctx = extract_task_ledger_context(record)
    return {
        "version": 1,
        "revision": rev,
        "task_id": task_id,
        "task_status": status,
        "items": items,
        **ctx,
    }


def _build_v2_ledger(
    tasks: dict[str, dict[str, Any]],
    active_task_id: str | None,
) -> dict[str, Any] | None:
    if not tasks:
        return None
    resolved_active = active_task_id if (active_task_id is not None and active_task_id in tasks) else None
    ledger: dict[str, Any] = {
        "version": 2,
        "active_task_id": resolved_active,
        "tasks": tasks,
    }
    if resolved_active is not None:
        active_record = tasks[resolved_active]
        active_snap = _record_to_run_snapshot(resolved_active, active_record)
        ledger["task_id"] = active_snap["task_id"]
        ledger["task_status"] = active_snap["task_status"]
        ledger["revision"] = active_snap["revision"]
        ledger["items"] = active_snap["items"]
        for key in ("objective", "constraints", "acceptance_criteria", "decisions", "evidence"):
            if key in active_snap:
                ledger[key] = active_snap[key]
    return ledger


def build_fresh_task_snapshot(task_id: str) -> dict[str, Any]:
    """构造全新空任务快照（用于 start_new_task 显式隔离旧任务上下文，阻断自动继承）。"""
    cleaned = _clean_task_id(task_id) or "task-new"
    return {
        "version": 1,
        "revision": 1,
        "task_id": cleaned,
        "task_status": "active",
        "items": [],
    }


def normalize_session_task_ledger(raw_ledger: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """将 v1 或 v2 格式的 AgentSession.task_ledger_json 统一规范化为 v2 多目标任务档案结构。"""
    if not isinstance(raw_ledger, Mapping) or not raw_ledger:
        return None

    if _is_v2_session_ledger(raw_ledger):
        raw_tasks = raw_ledger.get("tasks")
        assert isinstance(raw_tasks, Mapping)
        tasks: dict[str, dict[str, Any]] = {}
        for raw_tid, raw_rec in raw_tasks.items():
            tid = _clean_task_id(raw_tid)
            if tid is None or not isinstance(raw_rec, Mapping):
                continue
            raw_items = raw_rec.get("items")
            items = [dict(it) for it in raw_items if isinstance(it, Mapping)] if isinstance(raw_items, list) else []
            ctx = extract_task_ledger_context(raw_rec)
            status = _infer_task_status_from_snapshot(
                items,
                explicit_status=_clean_task_status(raw_rec.get("status") or raw_rec.get("task_status")),
            )
            entry: dict[str, Any] = {
                "task_id": tid,
                "status": status,
                "revision": max(1, int(raw_rec.get("revision") or 1)),
                "items": items,
                **ctx,
            }
            if isinstance(raw_rec.get("last_run_id"), str) and raw_rec["last_run_id"].strip():
                entry["last_run_id"] = raw_rec["last_run_id"].strip()
            tasks[tid] = entry
        active_id = _clean_task_id(raw_ledger.get("active_task_id"))
        if active_id is not None and active_id in tasks:
            if tasks[active_id]["status"] in _NON_AUTO_INHERITABLE_TASK_STATUSES:
                active_id = None
        else:
            active_id = None
        return _build_v2_ledger(tasks, active_id)

    # 兼容 v1 平铺结构：无缝提升为 v2 单任务记录
    raw_items = raw_ledger.get("items")
    items = [dict(it) for it in raw_items if isinstance(it, Mapping)] if isinstance(raw_items, list) else []
    ctx = extract_task_ledger_context(raw_ledger)
    if not items and not ctx:
        return None
    tid = _clean_task_id(raw_ledger.get("task_id")) or "legacy-task-1"
    status = _infer_task_status_from_snapshot(
        items,
        explicit_status=_clean_task_status(raw_ledger.get("task_status") or raw_ledger.get("status")),
    )
    record: dict[str, Any] = {
        "task_id": tid,
        "status": status,
        "revision": max(1, int(raw_ledger.get("revision") or 1)),
        "items": items,
        **ctx,
    }
    active_id = tid if status in ("active", "failed") else None
    return _build_v2_ledger({tid: record}, active_id)


def get_session_task_record(raw_ledger: Mapping[str, Any] | None, task_id: str) -> dict[str, Any] | None:
    """从 v1/v2 会话任务档案中按 task_id 读取指定任务的标准快照（不存在返回 None）。"""
    cleaned_tid = _clean_task_id(task_id)
    if cleaned_tid is None:
        return None
    v2 = normalize_session_task_ledger(raw_ledger)
    if v2 is None:
        return None
    record = v2["tasks"].get(cleaned_tid)
    if not isinstance(record, Mapping):
        return None
    return _record_to_run_snapshot(cleaned_tid, record)


def get_active_session_task_record(raw_ledger: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """从 v1/v2 会话任务档案中读取当前活跃任务的标准快照（无活跃任务返回 None）。"""
    v2 = normalize_session_task_ledger(raw_ledger)
    if v2 is None:
        return None
    active_id = v2.get("active_task_id")
    if not isinstance(active_id, str) or active_id not in v2["tasks"]:
        return None
    return _record_to_run_snapshot(active_id, v2["tasks"][active_id])


def mark_session_active_task_cancelled(existing_ledger: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """将当前活跃任务标为 cancelled 并清空 active_task_id（保留全部历史任务供显式恢复）。"""
    v2 = normalize_session_task_ledger(existing_ledger)
    if v2 is None:
        return None
    tasks = {tid: dict(rec) for tid, rec in v2["tasks"].items()}
    active_id = v2.get("active_task_id")
    if isinstance(active_id, str) and active_id in tasks:
        rec = dict(tasks[active_id])
        raw_items = rec.get("items")
        if isinstance(raw_items, list):
            updated_items = [
                {**it, "status": TaskItemStatus.CANCELLED.value}
                if isinstance(it, Mapping) and it.get("status") == TaskItemStatus.IN_PROGRESS.value
                else dict(it)
                for it in raw_items
                if isinstance(it, Mapping)
            ]
            rec["items"] = updated_items
        rec["status"] = "cancelled"
        rec["revision"] = max(1, int(rec.get("revision") or 1)) + 1
        tasks[active_id] = rec
    return _build_v2_ledger(tasks, None)


def pause_session_active_task(existing_ledger: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """暂停当前活跃任务并清空 active_task_id（用于 start_new_task 开启全新任务）。"""
    v2 = normalize_session_task_ledger(existing_ledger)
    if v2 is None:
        return None
    tasks = {tid: dict(rec) for tid, rec in v2["tasks"].items()}
    active_id = v2.get("active_task_id")
    if isinstance(active_id, str) and active_id in tasks:
        rec = dict(tasks[active_id])
        if rec.get("status") == "active":
            rec["status"] = "paused"
        tasks[active_id] = rec
    return _build_v2_ledger(tasks, None)


def activate_session_task(
    existing_ledger: Mapping[str, Any] | None,
    task_id: str,
    resumed_snapshot: Mapping[str, Any],
    *,
    run_id: str | None = None,
) -> dict[str, Any] | None:
    """将指定历史任务恢复为当前活跃任务（若存在其他活跃任务则先标为 paused）。"""
    cleaned_tid = _clean_task_id(task_id)
    if cleaned_tid is None:
        return normalize_session_task_ledger(existing_ledger)
    v2 = normalize_session_task_ledger(existing_ledger)
    tasks: dict[str, dict[str, Any]] = {tid: dict(rec) for tid, rec in v2["tasks"].items()} if v2 is not None else {}
    prev_active = v2.get("active_task_id") if v2 is not None else None
    if isinstance(prev_active, str) and prev_active != cleaned_tid and prev_active in tasks:
        if tasks[prev_active].get("status") == "active":
            tasks[prev_active] = {**tasks[prev_active], "status": "paused"}
    raw_items = resumed_snapshot.get("items")
    items = [dict(it) for it in raw_items if isinstance(it, Mapping)] if isinstance(raw_items, list) else []
    ctx = extract_task_ledger_context(resumed_snapshot)
    prev_rev = int(tasks[cleaned_tid].get("revision") or 0) if cleaned_tid in tasks else 0
    cur_rev = int(resumed_snapshot.get("revision") or 0)
    record: dict[str, Any] = {
        "task_id": cleaned_tid,
        "status": "active",
        "revision": max(1, prev_rev, cur_rev),
        "items": items,
        **ctx,
    }
    if run_id:
        record["last_run_id"] = run_id
    elif cleaned_tid in tasks and tasks[cleaned_tid].get("last_run_id"):
        record["last_run_id"] = tasks[cleaned_tid]["last_run_id"]
    tasks[cleaned_tid] = record
    return _build_v2_ledger(tasks, cleaned_tid)


def merge_session_task_ledger(
    existing_ledger: Mapping[str, Any] | None,
    latest_snapshot: Mapping[str, Any] | None,
    *,
    run_state: RunState | str | None = None,
    run_id: str | None = None,
    replace_context: bool = False,
) -> dict[str, Any] | None:
    """将单轮 AgentRun.task_list 归并至会话级 v2 多目标任务档案 AgentSession.task_ledger_json。"""
    parsed_state: RunState | None = None
    if run_state is not None:
        try:
            parsed_state = RunState(run_state)
        except ValueError:
            parsed_state = None

    v2 = normalize_session_task_ledger(existing_ledger)

    if not isinstance(latest_snapshot, Mapping):
        if parsed_state == RunState.CANCELLED:
            return mark_session_active_task_cancelled(v2)
        return v2

    # 若调用方误传 v2 顶层账本，解包其当前活跃任务快照
    effective_snapshot: Mapping[str, Any] = latest_snapshot
    if _is_v2_session_ledger(latest_snapshot):
        active_snap = get_active_session_task_record(latest_snapshot)
        if active_snap is None:
            return mark_session_active_task_cancelled(v2) if parsed_state == RunState.CANCELLED else v2
        effective_snapshot = active_snap

    tasks: dict[str, dict[str, Any]] = {tid: dict(rec) for tid, rec in v2["tasks"].items()} if v2 is not None else {}
    existing_active_id = v2.get("active_task_id") if v2 is not None else None

    target_task_id = (
        _clean_task_id(effective_snapshot.get("task_id"))
        or (existing_active_id if isinstance(existing_active_id, str) else None)
        or (f"task-{run_id}" if isinstance(run_id, str) and run_id.strip() else "task-default")
    )

    prev_record = tasks.get(target_task_id)
    merged_ctx = (
        extract_task_ledger_context(effective_snapshot)
        if replace_context
        else merge_task_ledger_context(prev_record, effective_snapshot)
    )
    raw_latest_items = effective_snapshot.get("items")
    latest_items = (
        [dict(item) for item in raw_latest_items if isinstance(item, Mapping)]
        if isinstance(raw_latest_items, list)
        else []
    )
    raw_prev_items = prev_record.get("items") if isinstance(prev_record, Mapping) else None
    prev_items = (
        [dict(item) for item in raw_prev_items if isinstance(item, Mapping)]
        if isinstance(raw_prev_items, list)
        else []
    )
    final_items = latest_items if (latest_items or replace_context or prev_record is None) else prev_items

    if not final_items and not merged_ctx and prev_record is None:
        if parsed_state == RunState.CANCELLED:
            return mark_session_active_task_cancelled(v2)
        if (
            isinstance(existing_active_id, str)
            and existing_active_id != target_task_id
            and _clean_task_id(effective_snapshot.get("task_id")) is not None
        ):
            return pause_session_active_task(v2)
        return v2

    explicit_status = _clean_task_status(effective_snapshot.get("task_status") or effective_snapshot.get("status"))
    next_status = _infer_task_status_from_snapshot(
        final_items,
        explicit_status=explicit_status,
        run_state=parsed_state,
    )

    if (
        isinstance(existing_active_id, str)
        and existing_active_id != target_task_id
        and existing_active_id in tasks
        and tasks[existing_active_id].get("status") == "active"
        and next_status == "active"
    ):
        tasks[existing_active_id] = {**tasks[existing_active_id], "status": "paused"}

    prev_rev = int(prev_record.get("revision") or 0) if isinstance(prev_record, Mapping) else 0
    cur_rev = int(effective_snapshot.get("revision") or 0)
    record: dict[str, Any] = {
        "task_id": target_task_id,
        "status": next_status,
        "revision": max(1, prev_rev, cur_rev),
        "items": final_items,
        **merged_ctx,
    }
    if isinstance(run_id, str) and run_id.strip():
        record["last_run_id"] = run_id.strip()
    elif isinstance(prev_record, Mapping) and isinstance(prev_record.get("last_run_id"), str):
        record["last_run_id"] = prev_record["last_run_id"]
    tasks[target_task_id] = record

    if next_status in ("cancelled", "completed", "archived", "paused"):
        next_active_id: str | None = (
            None if (existing_active_id is None or existing_active_id == target_task_id) else existing_active_id
        )
    else:
        next_active_id = target_task_id

    return _build_v2_ledger(tasks, next_active_id)


def rebuild_session_task_ledger_from_runs(
    runs: Sequence[tuple[str, Mapping[str, Any] | None, RunState | str]],
) -> dict[str, Any] | None:
    """从按时间正序排列的 (run_id, task_list, run_state) 序列确定性重建 v2 会话多目标任务档案。"""
    ledger: dict[str, Any] | None = None
    for run_id, task_list, run_state in runs:
        try:
            parsed_state: RunState | None = RunState(run_state)
        except ValueError:
            parsed_state = None
        if isinstance(task_list, Mapping):
            raw_items = task_list.get("items")
            has_items = isinstance(raw_items, list) and len(raw_items) > 0
            has_ctx = has_task_ledger_context(task_list)
            if has_items or has_ctx:
                ledger = merge_session_task_ledger(
                    ledger,
                    task_list,
                    run_state=parsed_state,
                    run_id=run_id,
                )
                continue
        if parsed_state == RunState.CANCELLED and ledger is not None:
            ledger = mark_session_active_task_cancelled(ledger)
    return ledger


def _normalize_inherited_item(raw_item: Mapping[str, Any], index: int, status_value: str) -> dict[str, Any]:
    raw_id = raw_item.get("id")
    item_id = raw_id.strip() if isinstance(raw_id, str) and raw_id.strip() else str(index)
    title = str(raw_item.get("title") or "").strip()
    entry: dict[str, Any] = {"id": item_id, "title": title, "status": status_value}
    raw_parent = raw_item.get("parent_id")
    parent_id = raw_parent.strip() if isinstance(raw_parent, str) and raw_parent.strip() else None
    if parent_id is not None:
        entry["parent_id"] = parent_id
    depends_on = _clean_str_list(raw_item.get("depends_on"))
    if depends_on:
        entry["depends_on"] = depends_on
    assigned_run_ids = _clean_str_list(raw_item.get("assigned_run_ids"))
    if assigned_run_ids:
        entry["assigned_run_ids"] = assigned_run_ids
    deliverable_artifact_ids = _clean_str_list(raw_item.get("deliverable_artifact_ids"))
    if deliverable_artifact_ids:
        entry["deliverable_artifact_ids"] = deliverable_artifact_ids
    return entry


def prepare_inherited_task_list(
    snapshot: Mapping[str, Any] | None,
    previous_state: RunState | str | None = None,
    *,
    explicit_resume: bool = False,
) -> dict[str, Any] | None:
    """准备跨轮继承或显式恢复的任务清单快照。

    规则：
    - 默认自动继承（explicit_resume=False）：严禁复活已取消（CANCELLED）或已全部完成/归档的任务，
      且仅将 pending/in_progress/failed 视为未完成（绝不复活 skipped 或 cancelled）；
    - 显式恢复（explicit_resume=True）：完整恢复目标、约束、验收条件、决策、证据与 DAG 步骤，
      按前置依赖重新激活 cancelled/failed/pending/in_progress 项，同时保持 completed/skipped 原样不动。
    """
    if not isinstance(snapshot, Mapping):
        return None

    effective_snapshot: Mapping[str, Any] = snapshot
    if _is_v2_session_ledger(snapshot):
        active_snap = get_active_session_task_record(snapshot)
        if active_snap is None:
            return None
        effective_snapshot = active_snap

    try:
        prev = RunState(previous_state) if previous_state is not None else None
    except ValueError:
        prev = None

    snap_status = _clean_task_status(effective_snapshot.get("task_status") or effective_snapshot.get("status"))
    if not explicit_resume:
        if prev == RunState.CANCELLED or snap_status in _NON_AUTO_INHERITABLE_TASK_STATUSES:
            return None

    task_id = _clean_task_id(effective_snapshot.get("task_id"))
    task_meta: dict[str, Any] = {"task_status": "active"}
    if task_id is not None:
        task_meta["task_id"] = task_id

    ledger_ctx = extract_task_ledger_context(effective_snapshot)
    raw_items = effective_snapshot.get("items")
    items = [item for item in raw_items if isinstance(item, Mapping)] if isinstance(raw_items, list) else []
    if not items:
        if not ledger_ctx:
            return None
        return {"version": 1, "revision": 1, **task_meta, "items": [], **ledger_ctx}

    unfinished = _EXPLICIT_RESUME_UNFINISHED_STATUSES if explicit_resume else _AUTO_INHERIT_UNFINISHED_STATUSES
    if not any(str(item.get("status") or TaskItemStatus.PENDING.value) in unfinished for item in items):
        if explicit_resume:
            preserved_items = [
                _normalize_inherited_item(
                    item,
                    index,
                    str(item.get("status") or TaskItemStatus.COMPLETED.value),
                )
                for index, item in enumerate(items, start=1)
            ]
            return {"version": 1, "revision": 1, **task_meta, "items": preserved_items, **ledger_ctx}
        return None

    inherited: list[dict[str, Any]] = []
    preliminary_status_by_id: dict[str, str] = {}
    unfinished_flags: list[bool] = []
    for index, item in enumerate(items, start=1):
        status = str(item.get("status") or TaskItemStatus.PENDING.value)
        is_unfinished = status in unfinished
        preliminary_status = TaskItemStatus.PENDING.value if is_unfinished else status
        entry = _normalize_inherited_item(item, index, preliminary_status)
        preliminary_status_by_id[entry["id"]] = preliminary_status
        unfinished_flags.append(is_unfinished)
        inherited.append(entry)

    # 跨轮恢复时仅将 depends_on 全部处于 completed/skipped 的首个未完成项置为 in_progress
    for entry, is_unfinished in zip(inherited, unfinished_flags):
        if not is_unfinished:
            continue
        deps = entry.get("depends_on") or ()
        if all(preliminary_status_by_id.get(dep_id) in _SATISFIED_DEPENDENCY_STATUSES for dep_id in deps):
            entry["status"] = TaskItemStatus.IN_PROGRESS.value
            break
    return {"version": 1, "revision": 1, **task_meta, "items": inherited, **ledger_ctx}


def prepare_resumed_task_list(snapshot: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """显式恢复指定历史任务：保留 completed/skipped 项，按 DAG 依赖重新激活 cancelled/failed/pending 项。"""
    return prepare_inherited_task_list(snapshot, explicit_resume=True)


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

    next_task_status = _infer_task_status_from_snapshot(
        reconciled_items,
        explicit_status=_clean_task_status(snapshot.get("task_status")),
        run_state=target_run_state,
    )
    if snapshot.get("task_status") != next_task_status:
        changed = True

    if not changed:
        return snapshot, False
    return {
        **snapshot,
        "revision": int(snapshot.get("revision") or 0) + 1,
        "task_status": next_task_status,
        "items": reconciled_items,
    }, True


def summarize_task_list_progress(raw_task_list: Any, *, max_in_progress: int = 2) -> str:
    """将运行期任务清单快照压缩为简短进度摘要文本（仅 COMPLETED 计入已完成 X/N，区分取消/跳过/失败/进行中）。"""
    if not isinstance(raw_task_list, Mapping):
        return ""
    effective: Mapping[str, Any] = raw_task_list
    if _is_v2_session_ledger(raw_task_list):
        active = get_active_session_task_record(raw_task_list)
        if active is None:
            return ""
        effective = active
    items = effective.get("items")
    if not isinstance(items, list) or not items:
        return ""
    valid_items = [item for item in items if isinstance(item, Mapping)]
    if not valid_items:
        return ""
    total = len(valid_items)
    done = sum(1 for item in valid_items if item.get("status") == TaskItemStatus.COMPLETED.value)
    failed = sum(1 for item in valid_items if item.get("status") == TaskItemStatus.FAILED.value)
    cancelled = sum(1 for item in valid_items if item.get("status") == TaskItemStatus.CANCELLED.value)
    skipped = sum(1 for item in valid_items if item.get("status") == TaskItemStatus.SKIPPED.value)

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

    details: list[str] = []
    if in_prog:
        details.append(f"进行中：{'；'.join(in_prog)}")
    if failed:
        details.append(f"失败 {failed}")
    if cancelled:
        details.append(f"已取消 {cancelled}")
    if skipped:
        details.append(f"已跳过 {skipped}")
    return f"已完成 {done}/{total}" + (f"（{'，'.join(details)}）" if details else "")


def render_task_ledger_l2_anchor(
    snapshot: Mapping[str, Any] | None,
    *,
    max_tokens: int = 768,
) -> str | None:
    """将持久化任务进度档案渲染为容量有界的 L2 锚点文本（不受 L3 消息压缩淘汰，支撑跨数十轮长周期目标保持）。"""
    if not isinstance(snapshot, Mapping):
        return None
    effective: Mapping[str, Any] = snapshot
    if _is_v2_session_ledger(snapshot):
        active = get_active_session_task_record(snapshot)
        if active is None:
            return None
        effective = active

    task_status = _clean_task_status(effective.get("task_status") or effective.get("status"))
    if task_status in ("cancelled", "archived"):
        return None

    ctx = extract_task_ledger_context(effective)
    raw_items = effective.get("items")
    items = [item for item in raw_items if isinstance(item, Mapping)] if isinstance(raw_items, list) else []
    if not ctx and not items:
        return None

    task_id = _clean_task_id(effective.get("task_id"))
    budget = max(160, int(max_tokens))
    sections: list[str] = ["<task_progress_ledger>"]

    if task_id is not None:
        status_suffix = f"（状态：{task_status}）" if task_status else ""
        sections.append(f"任务标识：{task_id}{status_suffix}")
    if "objective" in ctx:
        sections.append(f"最终目标：{ctx['objective'][:400]}")
    if "constraints" in ctx:
        joined = "；".join(str(c)[:160] for c in ctx["constraints"][:8])
        sections.append(f"业务约束：{joined}")
    if "acceptance_criteria" in ctx:
        joined = "；".join(str(c)[:160] for c in ctx["acceptance_criteria"][:8])
        sections.append(f"验收条件：{joined}")

    if items:
        completed_items = [it for it in items if str(it.get("status") or "") == TaskItemStatus.COMPLETED.value]
        skipped_items = [it for it in items if str(it.get("status") or "") == TaskItemStatus.SKIPPED.value]
        active_items = [
            it
            for it in items
            if str(it.get("status") or "") not in (TaskItemStatus.COMPLETED.value, TaskItemStatus.SKIPPED.value)
        ]
        progress_text = summarize_task_list_progress({"items": items}, max_in_progress=3)
        sections.append(f"计划进度：{progress_text}，待完成 {len(active_items)}")
        if completed_items:
            recent_done = completed_items[-6:]
            prefix = f"（仅列最近 {len(recent_done)} 项）" if len(completed_items) > len(recent_done) else ""
            done_lines = [
                f"  - [{it.get('id')}] ({it.get('status')}) {str(it.get('title') or '')[:80]}"
                + (
                    f" -> artifacts={','.join(_clean_str_list(it.get('deliverable_artifact_ids'))[:3])}"
                    if _clean_str_list(it.get("deliverable_artifact_ids"))
                    else ""
                )
                for it in recent_done
            ]
            sections.append(f"已完成事项{prefix}：\n" + "\n".join(done_lines))
        if skipped_items:
            skip_lines = [f"  - [{it.get('id')}] (skipped) {str(it.get('title') or '')[:80]}" for it in skipped_items[-4:]]
            sections.append("已跳过事项：\n" + "\n".join(skip_lines))
        if active_items:
            shown_active = active_items[:12]
            active_lines = []
            for it in shown_active:
                deps = _clean_str_list(it.get("depends_on"))
                dep_note = f" (depends_on={','.join(deps)})" if deps else ""
                active_lines.append(
                    f"  - [{it.get('id')}] ({it.get('status')}) {str(it.get('title') or '')[:100]}{dep_note}"
                )
            if len(active_items) > len(shown_active):
                active_lines.append(f"  - ... 其余 {len(active_items) - len(shown_active)} 项可通过 read_plan 查看")
            sections.append("进行中与待处理事项：\n" + "\n".join(active_lines))

    if "decisions" in ctx:
        recent_decisions = ctx["decisions"][-8:]
        sections.append("已确认决策：" + "；".join(str(d)[:160] for d in recent_decisions))

    if "evidence" in ctx:
        recent_ev = ctx["evidence"][-8:]
        ev_parts: list[str] = []
        for ev in recent_ev:
            ref = []
            if ev.get("source"):
                ref.append(f"source={ev['source']}")
            if ev.get("artifact_id"):
                ref.append(f"artifact_id={ev['artifact_id']}")
            suffix = f" ({', '.join(ref)})" if ref else ""
            ev_parts.append(f"  - {str(ev['summary'])[:140]}{suffix}")
        sections.append("关键证据与交付物引用：\n" + "\n".join(ev_parts))

    sections.append("</task_progress_ledger>")
    rendered = "\n".join(sections)
    if estimate_tokens(rendered) <= budget:
        return rendered

    # 超出小窗口比例上限时优雅折叠详情，始终完整保留最终目标、关键约束与进度计数
    compact_lines = ["<task_progress_ledger>"]
    if task_id is not None:
        compact_lines.append(f"任务标识：{task_id}")
    if "objective" in ctx:
        compact_lines.append(f"最终目标：{ctx['objective'][:220]}")
    if "constraints" in ctx:
        compact_lines.append("业务约束：" + "；".join(str(c)[:80] for c in ctx["constraints"][:4]))
    if "acceptance_criteria" in ctx:
        compact_lines.append("验收条件：" + "；".join(str(c)[:80] for c in ctx["acceptance_criteria"][:4]))
    if items:
        compact_lines.append("计划进度：" + summarize_task_list_progress({"items": items}, max_in_progress=3))
    if "decisions" in ctx:
        compact_lines.append("已确认决策：" + "；".join(str(d)[:80] for d in ctx["decisions"][-3:]))
    if "evidence" in ctx:
        compact_lines.append(f"已登记证据数：{len(ctx['evidence'])}（可通过 read_plan / 产物检索查看详情）")
    compact_lines.append("</task_progress_ledger>")
    return "\n".join(compact_lines)
