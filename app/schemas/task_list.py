"""运行期动态任务清单对外 DTO 与跨轮继承/终态收敛纯函数（配合原生 pydantic_ai_harness.Planning 使用）。"""

from collections import deque
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel, Field

from app.core.context_budget import estimate_tokens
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


def merge_session_task_ledger(
    existing_ledger: Mapping[str, Any] | None,
    latest_snapshot: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """将单轮 AgentRun.task_list 归并至会话级持久化档案 AgentSession.task_ledger_json。"""
    if not isinstance(latest_snapshot, Mapping):
        return dict(existing_ledger) if isinstance(existing_ledger, Mapping) else None
    merged_ctx = merge_task_ledger_context(existing_ledger, latest_snapshot)
    raw_latest_items = latest_snapshot.get("items")
    latest_items = (
        [dict(item) for item in raw_latest_items if isinstance(item, Mapping)]
        if isinstance(raw_latest_items, list)
        else []
    )
    raw_existing_items = existing_ledger.get("items") if isinstance(existing_ledger, Mapping) else None
    existing_items = (
        [dict(item) for item in raw_existing_items if isinstance(item, Mapping)]
        if isinstance(raw_existing_items, list)
        else []
    )
    final_items = latest_items if latest_items else existing_items
    if not final_items and not merged_ctx:
        return None
    prev_rev = int(existing_ledger.get("revision") or 0) if isinstance(existing_ledger, Mapping) else 0
    cur_rev = int(latest_snapshot.get("revision") or 0)
    return {
        "version": 1,
        "revision": max(1, prev_rev, cur_rev),
        "items": final_items,
        **merged_ctx,
    }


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
    snapshot: dict[str, Any] | None,
    previous_state: RunState | str | None = None,
) -> dict[str, Any] | None:
    if not isinstance(snapshot, dict):
        return None
    ledger_ctx = extract_task_ledger_context(snapshot)
    raw_items = snapshot.get("items")
    items = [item for item in raw_items if isinstance(item, dict)] if isinstance(raw_items, list) else []
    if not items:
        if not ledger_ctx:
            return None
        return {"version": 1, "revision": 1, "items": [], **ledger_ctx}
    try:
        prev = RunState(previous_state) if previous_state is not None else None
    except ValueError:
        prev = None
    unfinished = {TaskItemStatus.IN_PROGRESS.value, TaskItemStatus.PENDING.value, TaskItemStatus.FAILED.value}
    if prev in _INCOMPLETE_RUN_STATES:
        unfinished.add(TaskItemStatus.SKIPPED.value)
    if not any(item.get("status") in unfinished for item in items):
        if not ledger_ctx:
            return None
        preserved_items = [
            _normalize_inherited_item(
                item,
                index,
                str(item.get("status") or TaskItemStatus.COMPLETED.value),
            )
            for index, item in enumerate(items, start=1)
        ]
        return {"version": 1, "revision": 1, "items": preserved_items, **ledger_ctx}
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
    return {"version": 1, "revision": 1, "items": inherited, **ledger_ctx}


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


def render_task_ledger_l2_anchor(
    snapshot: Mapping[str, Any] | None,
    *,
    max_tokens: int = 768,
) -> str | None:
    """将持久化任务进度档案渲染为容量有界的 L2 锚点文本（不受 L3 消息压缩淘汰，支撑跨数十轮长周期目标保持）。"""
    if not isinstance(snapshot, Mapping):
        return None
    ctx = extract_task_ledger_context(snapshot)
    raw_items = snapshot.get("items")
    items = [item for item in raw_items if isinstance(item, Mapping)] if isinstance(raw_items, list) else []
    if not ctx and not items:
        return None

    budget = max(160, int(max_tokens))
    sections: list[str] = ["<task_progress_ledger>"]

    if "objective" in ctx:
        sections.append(f"最终目标：{ctx['objective'][:400]}")
    if "constraints" in ctx:
        joined = "；".join(str(c)[:160] for c in ctx["constraints"][:8])
        sections.append(f"业务约束：{joined}")
    if "acceptance_criteria" in ctx:
        joined = "；".join(str(c)[:160] for c in ctx["acceptance_criteria"][:8])
        sections.append(f"验收条件：{joined}")

    if items:
        completed_items = [
            it for it in items if str(it.get("status") or "") in (TaskItemStatus.COMPLETED.value, TaskItemStatus.SKIPPED.value)
        ]
        active_items = [
            it for it in items if str(it.get("status") or "") not in (TaskItemStatus.COMPLETED.value, TaskItemStatus.SKIPPED.value)
        ]
        sections.append(f"计划进度：已完成 {len(completed_items)}/{len(items)}，待完成 {len(active_items)}")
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
