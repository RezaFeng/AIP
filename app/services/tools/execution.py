# -*- coding: utf-8 -*-
"""工具执行上下文、内建控制面/规划/提问/休眠工具源与内建工具源注册入口。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import timedelta
import json
import re
from typing import Any
from uuid import uuid4
import weakref
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field
from pydantic_ai.capabilities import AbstractCapability, ToolSearchFunc
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.tools import RunContext, Tool, ToolDefinition as PydanticToolDefinition
from pydantic_ai_harness import AskUser, Planning
from pydantic_ai_harness.ask_user import TOOL_NAME as ASK_USER_TOOL_NAME
from pydantic_ai_harness.planning import PlanItem, TaskStatus
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import InterruptKind, RunCallKind, RunState, TaskItemStatus
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect
from app.core.registry import PluginSlot
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.schemas.task_list import (
    TASK_LIFECYCLE_STATUSES,
    extract_task_ledger_context,
    get_session_task_record,
    merge_task_ledger_context,
    prepare_resumed_task_list,
    rebuild_session_task_ledger_from_runs,
    validate_task_dag,
)
from app.services.auth.delegation import ToolDefinition, ToolSearchMetadata
from app.core.execution import (
    AttemptRef,
    RunConflictError,
    attempt_from_run,
    get_run_event_sink,
    get_run_task_list_store,
    parse_shanghai_naive_datetime,
)
from app.services.tools.bindings import (
    ToolCatalogEntry,
    ToolContext as ToolContext,
    ToolSourceContext,
    ToolSpec,
    active_tool_context as active_tool_context,
    bind_tool_context as bind_tool_context,
    build_tool_spec,
    make_native_tool as make_native_tool,
    register_builtin_tool_source,
    register_catalog_entry,
    supports_tools,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.definitions import (
    TOOL_SEARCH_CATALOG_ENTRY,
    AuthorizedInvocation as AuthorizedInvocation,
    ExecutionBudget as ExecutionBudget,
    ToolExecutionRuntime as ToolExecutionRuntime,
)

SLEEP_EXECUTION_TOOL = "sleep_execution"
UPDATE_TASK_CONTEXT_TOOL = "update_task_context"
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _cjk_search_score(query: str, fields: Sequence[str]) -> int:
    normalized = query.strip().casefold()
    if normalized == "*":
        return 1
    if not normalized:
        return 0
    content = " ".join(fields).casefold()
    exact = 10000 if any(normalized == value.casefold() for value in fields[:4] if value) else 0
    terms = re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]+", normalized)
    score = sum(100 for term in terms if term in content)
    for term in terms:
        if len(term) > 2 and re.fullmatch(r"[\u3400-\u9fff]+", term):
            score += sum(1 for index in range(len(term) - 1) if term[index : index + 2] in content)
    return exact + score


def make_cjk_tool_search(tool_specs: Mapping[str, ToolSpec]) -> ToolSearchFunc[Any]:
    """原生 ToolSearch 自定义策略：支持精确名、英文词元、中文二元组与 '*' 通配。"""

    def search_tools(ctx: RunContext[Any], queries: Sequence[str], tools: Sequence[PydanticToolDefinition]) -> list[str]:
        discovered = getattr(ctx, "discovered_tool_names", frozenset())
        scored: list[tuple[bool, int, str]] = []
        for tool_def in tools:
            spec = tool_specs.get(tool_def.name)
            meta = spec.search_metadata if spec is not None and spec.search_metadata is not None else ToolSearchMetadata()
            display = (spec.display_name or tool_def.name) if spec is not None else tool_def.name
            raw_name = meta.raw_name or meta.remote_name or tool_def.name
            fields = (tool_def.name, raw_name, display, meta.remote_name, tool_def.description or "")
            score = sum(_cjk_search_score(query, fields) for query in queries)
            if score > 0:
                scored.append((tool_def.name in discovered, -score, tool_def.name))
        scored.sort()
        return [name for _, _, name in scored]

    return search_tools


_PLANNING_TOOL_NAMES: tuple[str, ...] = (
    "write_plan",
    "read_plan",
    "add_task",
    "update_task_status",
    "update_task_statuses",
    "remove_task",
)
_PLAN_TO_PUBLIC_STATUS: dict[TaskStatus, str] = {
    TaskStatus.pending: TaskItemStatus.PENDING.value,
    TaskStatus.in_progress: TaskItemStatus.IN_PROGRESS.value,
    TaskStatus.completed: TaskItemStatus.COMPLETED.value,
    TaskStatus.cancelled: TaskItemStatus.SKIPPED.value,
    TaskStatus.blocked: TaskItemStatus.PENDING.value,
}
_PUBLIC_TO_PLAN_STATUS: dict[str, TaskStatus] = {
    TaskItemStatus.PENDING.value: TaskStatus.pending,
    TaskItemStatus.IN_PROGRESS.value: TaskStatus.in_progress,
    TaskItemStatus.COMPLETED.value: TaskStatus.completed,
    TaskItemStatus.SKIPPED.value: TaskStatus.cancelled,
    TaskItemStatus.CANCELLED.value: TaskStatus.cancelled,
    TaskItemStatus.FAILED.value: TaskStatus.pending,
}


SessionTaskArchiveLoader = Callable[[AsyncSession, str, str], Awaitable[dict[str, Any] | None]]
_SESSION_TASK_ARCHIVE_LOADER: PluginSlot[SessionTaskArchiveLoader] = PluginSlot(
    "tools.execution.session_task_archive_loader"
)


def register_session_task_archive_loader(loader: SessionTaskArchiveLoader | None) -> None:
    """注册会话多目标任务档案按 task_id 读取器（由 sessions 域在启动装配期注入）。"""
    _SESSION_TASK_ARCHIVE_LOADER.set(loader)


async def _load_archived_task_record_for_run(
    db: AsyncSession,
    run: AgentRun,
    task_id: str,
) -> dict[str, Any] | None:
    cleaned_tid = (task_id or "").strip()
    if not cleaned_tid:
        return None
    loader = _SESSION_TASK_ARCHIVE_LOADER.get()
    if loader is not None and run.session_id:
        loaded = await loader(db, run.session_id, cleaned_tid)
        if loaded is not None:
            return loaded
    # 回退：从同会话/同线程的历史主运行 AgentRun.task_list 重建档案并按 task_id 定位
    filters = [AgentRun.is_deleted == 0, AgentRun.parent_run_id.is_(None)]
    if run.session_id:
        filters.append(AgentRun.session_id == run.session_id)
    else:
        filters.append(AgentRun.thread_id == run.thread_id)
    prior_runs = list(
        (
            await db.scalars(
                select(AgentRun).where(*filters).order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    rebuilt = rebuild_session_task_ledger_from_runs(
        [(item.id, item.task_list if isinstance(item.task_list, dict) else None, item.state) for item in prior_runs]
    )
    return get_session_task_record(rebuilt, cleaned_tid)


_ACTIVE_PLAN_STORES: weakref.WeakValueDictionary[str, "RunPlanStore"] = weakref.WeakValueDictionary()


def get_active_plan_store(run_id: str) -> "RunPlanStore | None":
    """返回本进程内指定 run_id 活跃持有的 RunPlanStore 实例（无则返回 None）。"""
    return _ACTIVE_PLAN_STORES.get(run_id)


def unregister_plan_store(run_id: str, store: "RunPlanStore | None" = None) -> None:
    """在运行结束清理期注销活跃 RunPlanStore 引用。"""
    current = _ACTIVE_PLAN_STORES.get(run_id)
    if current is not None and (store is None or current is store):
        _ACTIVE_PLAN_STORES.pop(run_id, None)


class RunPlanStore:
    """基于原生 PlanStore 协议的真 DAG 任务计划持久化适配器，同步 parent_id/depends_on/关联运行与交付物至 AgentRun.task_list。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        attempt: AttemptRef | None,
        *,
        initial_snapshot: dict[str, Any] | None = None,
        redis_enabled: bool = False,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._attempt: AttemptRef | None = attempt
        self._redis_enabled = redis_enabled
        self._revision = int(initial_snapshot.get("revision") or 0) if isinstance(initial_snapshot, dict) else 0
        raw_tid = initial_snapshot.get("task_id") if isinstance(initial_snapshot, dict) else None
        self._task_id: str = (
            raw_tid.strip()
            if isinstance(raw_tid, str) and raw_tid.strip()
            else (f"task-{run_id}" if run_id else f"task-{uuid4().hex[:12]}")
        )
        raw_tstatus = initial_snapshot.get("task_status") if isinstance(initial_snapshot, dict) else None
        self._task_status: str = (
            raw_tstatus.strip().lower()
            if isinstance(raw_tstatus, str) and raw_tstatus.strip().lower() in TASK_LIFECYCLE_STATUSES
            else "active"
        )
        self._item_meta: dict[str, dict[str, list[str]]] = self._extract_item_meta(initial_snapshot)
        self._preserved_statuses: dict[str, str] = self._extract_preserved_statuses(initial_snapshot)
        self._context: dict[str, Any] = extract_task_ledger_context(initial_snapshot)
        self._items: list[PlanItem] = self._hydrate(initial_snapshot)
        # 单 Run 进程内串行锁：防止同一轮模型并发调用 update_task_status 等计划工具时乱序覆盖 revision / task_list。
        self._lock = asyncio.Lock()
        if run_id:
            _ACTIVE_PLAN_STORES[run_id] = self

    @property
    def task_id(self) -> str:
        return self._task_id

    @property
    def task_status(self) -> str:
        return self._task_status

    @staticmethod
    def _extract_preserved_statuses(snapshot: dict[str, Any] | None) -> dict[str, str]:
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
            return {}
        preserved: dict[str, str] = {}
        for idx, raw in enumerate(snapshot["items"], start=1):
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("id") or idx).strip() or str(idx)
            status = str(raw.get("status") or "").strip()
            if status in (TaskItemStatus.CANCELLED.value, TaskItemStatus.FAILED.value):
                preserved[item_id] = status
        return preserved

    @staticmethod
    def _validate_dag_or_retry(items: Sequence[PlanItem]) -> None:
        try:
            validate_task_dag(items)
        except ValueError as exc:
            raise ModelRetry(f"任务清单 DAG 校验失败：{exc}。请修正步骤 id、parent_id 或 depends_on 后重试。") from exc

    def merge_item_metadata(
        self,
        item_id: str,
        *,
        assigned_run_ids: Sequence[str] = (),
        deliverable_artifact_ids: Sequence[str] = (),
        revision: int | None = None,
    ) -> None:
        """同步合并来自数据库侧（如子代理委派/交付物回流）的最新任务项元数据，消除内存缓存陈旧覆写。"""
        cleaned_id = (item_id or "").strip()
        if not cleaned_id:
            return
        meta = self._item_meta.setdefault(cleaned_id, {"assigned_run_ids": [], "deliverable_artifact_ids": []})
        if assigned_run_ids:
            meta["assigned_run_ids"] = self._clean_str_list([*meta["assigned_run_ids"], *assigned_run_ids])
        if deliverable_artifact_ids:
            meta["deliverable_artifact_ids"] = self._clean_str_list(
                [*meta["deliverable_artifact_ids"], *deliverable_artifact_ids]
            )
        if revision is not None and revision > self._revision:
            self._revision = int(revision)

    @staticmethod
    def _clean_str_list(raw: Any) -> list[str]:
        if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
            return []
        return list(dict.fromkeys(str(item).strip() for item in raw if isinstance(item, str) and item.strip()))

    @classmethod
    def _extract_item_meta(cls, snapshot: dict[str, Any] | None) -> dict[str, dict[str, list[str]]]:
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
            return {}
        meta: dict[str, dict[str, list[str]]] = {}
        for idx, raw in enumerate(snapshot["items"], start=1):
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("id") or idx).strip() or str(idx)
            assigned = cls._clean_str_list(raw.get("assigned_run_ids"))
            deliverables = cls._clean_str_list(raw.get("deliverable_artifact_ids"))
            if assigned or deliverables:
                meta[item_id] = {
                    "assigned_run_ids": assigned,
                    "deliverable_artifact_ids": deliverables,
                }
        return meta

    @classmethod
    def _hydrate(cls, snapshot: dict[str, Any] | None) -> list[PlanItem]:
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
            return []
        result: list[PlanItem] = []
        for idx, raw in enumerate(snapshot["items"], start=1):
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("id") or idx).strip() or str(idx)
            title = str(raw.get("title") or "").strip()
            if not title:
                continue
            status = _PUBLIC_TO_PLAN_STATUS.get(str(raw.get("status") or ""), TaskStatus.pending)
            raw_parent = raw.get("parent_id")
            parent_id = str(raw_parent).strip() or None if isinstance(raw_parent, str) else None
            depends_on = cls._clean_str_list(raw.get("depends_on"))
            active_form = str(raw.get("active_form") or "").strip() if isinstance(raw.get("active_form"), str) else ""
            result.append(
                PlanItem(
                    id=item_id,
                    content=title,
                    status=status,
                    active_form=active_form,
                    parent_id=parent_id,
                    depends_on=depends_on,
                )
            )
        return result

    def hydrate_snapshot(self, snapshot: dict[str, Any] | None) -> None:
        if not isinstance(snapshot, dict):
            return
        self._revision = int(snapshot.get("revision") or self._revision)
        raw_tid = snapshot.get("task_id")
        if isinstance(raw_tid, str) and raw_tid.strip():
            self._task_id = raw_tid.strip()
        raw_tstatus = snapshot.get("task_status")
        if isinstance(raw_tstatus, str) and raw_tstatus.strip().lower() in TASK_LIFECYCLE_STATUSES:
            self._task_status = raw_tstatus.strip().lower()
        self._item_meta = self._extract_item_meta(snapshot)
        self._preserved_statuses = self._extract_preserved_statuses(snapshot)
        self._context = merge_task_ledger_context(self._context, snapshot)
        self._items = self._hydrate(snapshot)

    def get_context(self) -> dict[str, Any]:
        return extract_task_ledger_context(self._context)

    def _apply_context_patch(
        self,
        *,
        objective: str | None = None,
        constraints: Sequence[str] | None = None,
        acceptance_criteria: Sequence[str] | None = None,
        decisions: Sequence[str] | None = None,
        evidence: Sequence[Mapping[str, Any]] | None = None,
    ) -> None:
        patch: dict[str, Any] = {}
        if objective is not None and objective.strip():
            patch["objective"] = objective.strip()
        if constraints is not None:
            patch["constraints"] = self._clean_str_list(constraints)
        if acceptance_criteria is not None:
            patch["acceptance_criteria"] = self._clean_str_list(acceptance_criteria)
        if decisions is not None:
            patch["decisions"] = self._clean_str_list(decisions)
        if evidence is not None:
            patch["evidence"] = list(evidence)
        self._context = merge_task_ledger_context(self._context, patch)
        if constraints is not None and not patch["constraints"]:
            self._context.pop("constraints", None)
        if acceptance_criteria is not None and not patch["acceptance_criteria"]:
            self._context.pop("acceptance_criteria", None)

    async def update_context(
        self,
        *,
        objective: str | None = None,
        constraints: Sequence[str] | None = None,
        acceptance_criteria: Sequence[str] | None = None,
        decisions: Sequence[str] | None = None,
        evidence: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """更新独立于消息历史的长期任务目标、业务约束、验收条件、已确认决策与证据引用。"""
        async with self._lock:
            self._apply_context_patch(
                objective=objective,
                constraints=constraints,
                acceptance_criteria=acceptance_criteria,
                decisions=decisions,
                evidence=evidence,
            )
            await self._persist()
            return self.get_context()

    async def start_new_task(
        self,
        *,
        task_id: str | None = None,
        objective: str | None = None,
        constraints: Sequence[str] | None = None,
        acceptance_criteria: Sequence[str] | None = None,
        decisions: Sequence[str] | None = None,
        evidence: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """显式开启全新独立任务，清空当前运行内存中的旧任务计划与上下文并分配新的 task_id。"""
        async with self._lock:
            self._task_id = (task_id or "").strip() or f"task-{uuid4().hex[:12]}"
            self._task_status = "active"
            self._items = []
            self._item_meta = {}
            self._preserved_statuses = {}
            self._context = {}
            self._apply_context_patch(
                objective=objective,
                constraints=constraints,
                acceptance_criteria=acceptance_criteria,
                decisions=decisions,
                evidence=evidence,
            )
            await self._persist(replace_context=True)
            return self.get_context()

    async def restore_task_snapshot(
        self,
        resumed_snapshot: Mapping[str, Any],
        *,
        objective: str | None = None,
        constraints: Sequence[str] | None = None,
        acceptance_criteria: Sequence[str] | None = None,
        decisions: Sequence[str] | None = None,
        evidence: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """将已准备好的历史任务恢复快照完整装载到当前运行并同步落库。"""
        async with self._lock:
            snap_dict = dict(resumed_snapshot)
            raw_tid = snap_dict.get("task_id")
            if isinstance(raw_tid, str) and raw_tid.strip():
                self._task_id = raw_tid.strip()
            self._task_status = "active"
            self._items = self._hydrate(snap_dict)
            self._item_meta = self._extract_item_meta(snap_dict)
            self._preserved_statuses = self._extract_preserved_statuses(snap_dict)
            self._context = extract_task_ledger_context(snap_dict)
            self._apply_context_patch(
                objective=objective,
                constraints=constraints,
                acceptance_criteria=acceptance_criteria,
                decisions=decisions,
                evidence=evidence,
            )
            await self._persist(replace_context=True)
            return self.get_context()

    def get_item_metadata(self, item_id: str) -> dict[str, list[str]]:
        entry = self._item_meta.get(item_id) or {}
        return {
            "assigned_run_ids": list(entry.get("assigned_run_ids") or ()),
            "deliverable_artifact_ids": list(entry.get("deliverable_artifact_ids") or ()),
        }

    async def link_item_metadata(
        self,
        item_id: str,
        *,
        assigned_run_ids: Sequence[str] | None = None,
        deliverable_artifact_ids: Sequence[str] | None = None,
    ) -> bool:
        async with self._lock:
            if not any(entry.id == item_id for entry in self._items):
                return False
            meta = self._item_meta.setdefault(item_id, {"assigned_run_ids": [], "deliverable_artifact_ids": []})
            if assigned_run_ids is not None:
                meta["assigned_run_ids"] = self._clean_str_list([*meta["assigned_run_ids"], *assigned_run_ids])
            if deliverable_artifact_ids is not None:
                meta["deliverable_artifact_ids"] = self._clean_str_list(
                    [*meta["deliverable_artifact_ids"], *deliverable_artifact_ids]
                )
            await self._persist()
            return True

    def _serialize_item(self, item: PlanItem) -> dict[str, Any]:
        meta = self._item_meta.get(item.id) or {}
        assigned = self._clean_str_list(getattr(item, "assigned_run_ids", None) or meta.get("assigned_run_ids"))
        deliverables = self._clean_str_list(
            getattr(item, "deliverable_artifact_ids", None) or meta.get("deliverable_artifact_ids")
        )
        preserved = self._preserved_statuses.get(item.id)
        if preserved == TaskItemStatus.CANCELLED.value and item.status == TaskStatus.cancelled:
            public_status = TaskItemStatus.CANCELLED.value
        elif preserved == TaskItemStatus.FAILED.value and item.status == TaskStatus.pending:
            public_status = TaskItemStatus.FAILED.value
        else:
            public_status = _PLAN_TO_PUBLIC_STATUS.get(item.status, TaskItemStatus.PENDING.value)
        return {
            "id": item.id,
            "title": item.content,
            "status": public_status,
            "parent_id": item.parent_id,
            "depends_on": list(item.depends_on or ()),
            "assigned_run_ids": assigned,
            "deliverable_artifact_ids": deliverables,
        }

    async def _persist(self, *, replace_context: bool = False) -> None:
        if self._attempt is None or not self._attempt.token:
            return
        async with self._sessions.begin() as db:
            stmt = select(AgentRun).where(AgentRun.id == self._run_id, AgentRun.is_deleted == 0)
            bind = db.get_bind()
            if bind is not None and bind.dialect.name == "postgresql":
                stmt = stmt.with_for_update()
            current_run = await db.scalar(stmt)
            db_snapshot = current_run.task_list if (current_run is not None and isinstance(current_run.task_list, dict)) else None
            db_task_id = db_snapshot.get("task_id") if isinstance(db_snapshot, dict) else None
            same_task_in_db = (
                not replace_context
                and db_snapshot is not None
                and (not isinstance(db_task_id, str) or not db_task_id.strip() or db_task_id.strip() == self._task_id)
            )
            db_meta = self._extract_item_meta(db_snapshot) if same_task_in_db else {}
            db_revision = int(db_snapshot.get("revision") or 0) if db_snapshot is not None else 0

            # 行锁下与数据库最新 assigned_run_ids / deliverable_artifact_ids 并集保留，彻底根除并发 Lost Update
            merged_meta: dict[str, dict[str, list[str]]] = {}
            for item in self._items:
                local_entry = self._item_meta.get(item.id) or {}
                db_entry = db_meta.get(item.id) or {}
                assigned = self._clean_str_list(
                    [*(local_entry.get("assigned_run_ids") or ()), *(db_entry.get("assigned_run_ids") or ())]
                )
                deliverables = self._clean_str_list(
                    [*(local_entry.get("deliverable_artifact_ids") or ()), *(db_entry.get("deliverable_artifact_ids") or ())]
                )
                if assigned or deliverables:
                    merged_meta[item.id] = {
                        "assigned_run_ids": assigned,
                        "deliverable_artifact_ids": deliverables,
                    }
            self._item_meta = merged_meta
            if same_task_in_db:
                self._context = merge_task_ledger_context(db_snapshot, self._context)
            next_revision = max(self._revision, db_revision) + 1
            snapshot = {
                "version": 1,
                "revision": next_revision,
                "task_id": self._task_id,
                "task_status": self._task_status,
                "items": [self._serialize_item(item) for item in self._items],
                **self._context,
            }
            await get_run_task_list_store().persist_run_task_list(db, self._run_id, self._attempt, snapshot)
            self._revision = next_revision
        await get_run_event_sink().notify_run_event(self._run_id, redis_enabled=self._redis_enabled)

    async def get_items(self) -> list[PlanItem]:
        return [item.model_copy(deep=True) for item in self._items]

    async def set_items(self, items: list[PlanItem]) -> None:
        async with self._lock:
            candidates = [item.model_copy(deep=True) for item in items]
            self._validate_dag_or_retry(candidates)
            self._items = candidates
            valid_ids = {item.id for item in self._items}
            self._item_meta = {k: v for k, v in self._item_meta.items() if k in valid_ids}
            self._preserved_statuses = {}
            await self._persist()

    async def get_item(self, item_id: str) -> PlanItem | None:
        item = next((entry for entry in self._items if entry.id == item_id), None)
        return None if item is None else item.model_copy(deep=True)

    async def add_item(self, item: PlanItem) -> PlanItem:
        async with self._lock:
            if any(existing.id == item.id for existing in self._items):
                raise ValueError(f"A step with id {item.id!r} is already in this plan.")
            stored = item.model_copy(deep=True)
            self._validate_dag_or_retry([*self._items, stored])
            self._items.append(stored)
            await self._persist()
            return stored.model_copy(deep=True)

    async def update_item(
        self,
        item_id: str,
        *,
        content: str | None = None,
        status: TaskStatus | None = None,
        active_form: str | None = None,
        parent_id: str | None = None,
        depends_on: list[str] | None = None,
    ) -> PlanItem | None:
        async with self._lock:
            idx = next((i for i, entry in enumerate(self._items) if entry.id == item_id), None)
            if idx is None:
                return None
            candidate = self._items[idx].model_copy(deep=True)
            if content is not None:
                candidate.content = content
            if status is not None:
                candidate.status = status
                self._preserved_statuses.pop(item_id, None)
            if active_form is not None:
                candidate.active_form = active_form
            if parent_id is not None:
                candidate.parent_id = parent_id
            if depends_on is not None:
                candidate.depends_on = list(depends_on)
            candidates = list(self._items)
            candidates[idx] = candidate
            self._validate_dag_or_retry(candidates)
            self._items[idx] = candidate
            await self._persist()
            return candidate.model_copy(deep=True)

    async def remove_item(self, item_id: str) -> bool:
        async with self._lock:
            for index, item in enumerate(self._items):
                if item.id == item_id:
                    self._items.pop(index)
                    self._item_meta.pop(item_id, None)
                    self._preserved_statuses.pop(item_id, None)
                    for remaining in self._items:
                        if remaining.parent_id == item_id:
                            remaining.parent_id = None
                        if remaining.depends_on and item_id in remaining.depends_on:
                            remaining.depends_on = [dep for dep in remaining.depends_on if dep != item_id]
                    await self._persist()
                    return True
            return False


async def link_run_task_metadata(
    db: AsyncSession,
    *,
    run_id: str,
    item_id: str,
    assigned_run_id: str | None = None,
    deliverable_artifact_ids: Sequence[str] = (),
    attempt: AttemptRef | None = None,
) -> bool:
    """并发安全地向 AgentRun.task_list 指定任务项合并子运行与交付物元数据，并同步刷新本进程活跃 RunPlanStore。

    写围栏规则：
    - 运行态（RUNNING）或显式传入 `attempt` 时，统一经 `persist_run_task_list` 以 `AttemptRef` 租约围栏写入并落盘事件；
    - 挂起等待子任务（INTERRUPTED/QUEUED 且无活跃租约）时，严格使用 `(id, tenant_id, state, lease_epoch, lease_token IS NULL, version)` CAS 围栏；
    - 终态或无有效租约的 RUNNING 拒绝旁路覆写。
    """
    cleaned_item_id = (item_id or "").strip()
    new_runs = [assigned_run_id.strip()] if isinstance(assigned_run_id, str) and assigned_run_id.strip() else []
    new_arts = RunPlanStore._clean_str_list(deliverable_artifact_ids)
    if not run_id or not cleaned_item_id or (not new_runs and not new_arts):
        return False

    stmt = select(AgentRun).where(AgentRun.id == run_id, AgentRun.is_deleted == 0)
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        stmt = stmt.with_for_update()
    run = await db.scalar(stmt.execution_options(populate_existing=True))
    if run is None or not isinstance(run.task_list, dict) or not isinstance(run.task_list.get("items"), list):
        return False

    raw_items = [dict(item) for item in run.task_list["items"] if isinstance(item, dict)]
    target_idx = next(
        (
            idx
            for idx, entry in enumerate(raw_items)
            if (str(entry.get("id") or (idx + 1)).strip() or str(idx + 1)) == cleaned_item_id
        ),
        None,
    )
    if target_idx is None:
        return False

    target = raw_items[target_idx]
    existing_runs = RunPlanStore._clean_str_list(target.get("assigned_run_ids"))
    existing_arts = RunPlanStore._clean_str_list(target.get("deliverable_artifact_ids"))
    merged_runs = RunPlanStore._clean_str_list([*existing_runs, *new_runs])
    merged_arts = RunPlanStore._clean_str_list([*existing_arts, *new_arts])
    changed = merged_runs != existing_runs or merged_arts != existing_arts

    active_store = _ACTIVE_PLAN_STORES.get(run_id)
    if not changed:
        if active_store is not None:
            active_store.merge_item_metadata(
                cleaned_item_id,
                assigned_run_ids=merged_runs,
                deliverable_artifact_ids=merged_arts,
            )
        return False

    target["assigned_run_ids"] = merged_runs
    target["deliverable_artifact_ids"] = merged_arts
    updated = {
        **run.task_list,
        "version": int(run.task_list.get("version") or 1),
        "revision": int(run.task_list.get("revision") or 0) + 1,
        "items": raw_items,
    }
    if attempt is not None:
        await get_run_task_list_store().persist_run_task_list(db, run.id, attempt, updated)
    elif run.state == RunState.RUNNING and run.lease_token:
        await get_run_task_list_store().persist_run_task_list(db, run.id, attempt_from_run(run), updated)
    elif run.state in (RunState.INTERRUPTED, RunState.QUEUED) and not run.lease_token:
        expected_version = 0 if run.version is None else int(run.version)
        result = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.tenant_id == int(run.tenant_id),
                AgentRun.state == run.state,
                AgentRun.lease_epoch == int(run.lease_epoch or 0),
                AgentRun.lease_token.is_(None),
                AgentRun.version == expected_version,
                AgentRun.is_deleted == 0,
            )
            .values(task_list=updated, version=expected_version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            raise RunConflictError("运行状态或租约世代已变更，拒绝更新任务清单元数据")
        run.version = expected_version + 1
    else:
        return False
    run.task_list = updated
    if active_store is not None:
        active_store.merge_item_metadata(
            cleaned_item_id,
            assigned_run_ids=merged_runs,
            deliverable_artifact_ids=merged_arts,
            revision=updated["revision"],
        )
    return True


PLANNING_TOOL_DESCRIPTIONS: dict[str, str] = {
    "write_plan": (
        "创建或整体替换当前运行的结构化 DAG 任务计划。适用于 3 步及以上的多阶段工作、多源并行调研或复杂编排"
        "（单一简单动作或纯问答无需调用）。支持通过 parent_id 组织父子层级、通过 depends_on 声明前置依赖关系，"
        "互不依赖的并行分支允许多个步骤同时处于 in_progress；每次调用传入完整步骤列表，每步用简洁动宾短语写明具体可验证动作。"
    ),
    "read_plan": (
        "读取当前任务计划的全部步骤（含步骤 id、内容、状态、parent_id 与 depends_on 依赖）及完成度摘要。"
        "在进行单步增删改前调用以确认最新步骤 id 与剩余工作。"
    ),
    "add_task": (
        "在不重写整张计划的前提下追加 1 个 pending 状态的新步骤（支持指定 parent_id 与 depends_on 挂入 DAG）。"
    ),
    "update_task_status": (
        "按步骤 id 实时更新单个步骤的状态。开始执行某步或并行分支前设为 in_progress；"
        "仅在该步彻底完成且无未解报错时立即设为 completed（严禁攒批延迟更新，未完成或受阻时保持 in_progress）。"
    ),
    "update_task_statuses": (
        "在一次调用中原子更新多个步骤的状态，适用于同时收敛多个已完成分支并启动下一阶段并行步骤；"
        "请按实际先后顺序排列变更项。"
    ),
    "remove_task": (
        "按步骤 id 永久移除不再相关或误建的步骤；已完成的步骤应使用 update_task_status 标为 completed 而非删除。"
    ),
}


class _TaskEvidenceEntryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    summary: str = Field(min_length=1, max_length=500, description="已核实的关键证据摘要或数据结论")
    source: str | None = Field(default=None, max_length=256, description="证据来源文件、路径或外部标识")
    artifact_id: str | None = Field(default=None, max_length=64, description="关联的不可变交付物或归档 Artifact ID")


class _UpdateTaskContextArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    objective: str | None = Field(default=None, max_length=800, description="长期任务最终业务目标")
    constraints: list[str] | None = Field(default=None, max_length=16, description="必须持续遵守的业务约束列表")
    acceptance_criteria: list[str] | None = Field(default=None, max_length=16, description="长期任务验收条件列表")
    decisions: list[str] | None = Field(default=None, max_length=16, description="新增或已确认的关键决策（自动去重归并）")
    evidence: list[_TaskEvidenceEntryIn] | None = Field(
        default=None,
        max_length=16,
        description="新增的关键证据与交付物引用（自动去重归并）",
    )
    resume_task_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="显式恢复本会话任务档案中指定 task_id 的历史任务（还原目标、约束、决策、证据与未完成 DAG 步骤）",
    )
    start_new_task: bool = Field(
        default=False,
        description="设为 true 时暂停当前任务并开启全新独立任务（分配新 task_id 并清空旧任务计划与上下文）",
    )


def make_update_task_context_tool(context: ToolContext) -> Tool[Any]:
    async def update_task_context(ctx: ToolContext, args: dict[str, Any]) -> str:
        raw_resume_id = args.get("resume_task_id")
        resume_task_id = raw_resume_id.strip() if isinstance(raw_resume_id, str) and raw_resume_id.strip() else None
        start_new_task = bool(args.get("start_new_task", False))
        if resume_task_id is not None and start_new_task:
            raise ModelRetry("resume_task_id 与 start_new_task 不能同时指定")

        store = get_active_plan_store(ctx.run_id)
        current: AgentRun | None = None
        if store is None or resume_task_id is not None:
            async with ctx.sessions() as db:
                current = await db.get(AgentRun, ctx.run_id)
            if current is None:
                raise ModelRetry("当前运行不存在，无法更新长期任务档案")
        if store is None:
            assert current is not None
            store = RunPlanStore(
                ctx.sessions,
                ctx.run_id,
                attempt_from_run(current) if current.lease_token else None,
                initial_snapshot=current.task_list if isinstance(current.task_list, dict) else None,
                redis_enabled=ctx.settings.run.redis_enabled,
            )

        raw_evidence = args.get("evidence")
        ev_dicts = (
            [item.model_dump(exclude_none=True) if isinstance(item, BaseModel) else dict(item) for item in raw_evidence]
            if isinstance(raw_evidence, list)
            else None
        )

        if resume_task_id is not None:
            assert current is not None
            async with ctx.sessions() as db:
                archived_record = await _load_archived_task_record_for_run(db, current, resume_task_id)
            if archived_record is None:
                raise ModelRetry(f"未在当前会话任务档案中找到 task_id={resume_task_id!r} 对应的历史任务")
            resumed_snapshot = prepare_resumed_task_list(archived_record)
            if resumed_snapshot is None:
                raise ModelRetry(f"历史任务 task_id={resume_task_id!r} 无可恢复的内容")
            updated_ctx = await store.restore_task_snapshot(
                resumed_snapshot,
                objective=args.get("objective"),
                constraints=args.get("constraints"),
                acceptance_criteria=args.get("acceptance_criteria"),
                decisions=args.get("decisions"),
                evidence=ev_dicts,
            )
            restored_items = [
                {"id": it.id, "title": it.content, "status": _PLAN_TO_PUBLIC_STATUS.get(it.status, TaskItemStatus.PENDING.value)}
                for it in await store.get_items()
            ]
            return json.dumps(
                {
                    "ok": True,
                    "resumed": True,
                    "task_id": store.task_id,
                    "task_status": store.task_status,
                    "task_context": updated_ctx,
                    "items": restored_items,
                },
                ensure_ascii=False,
            )

        if start_new_task:
            updated_ctx = await store.start_new_task(
                objective=args.get("objective"),
                constraints=args.get("constraints"),
                acceptance_criteria=args.get("acceptance_criteria"),
                decisions=args.get("decisions"),
                evidence=ev_dicts,
            )
            return json.dumps(
                {
                    "ok": True,
                    "started_new_task": True,
                    "task_id": store.task_id,
                    "task_status": store.task_status,
                    "task_context": updated_ctx,
                    "items": [],
                },
                ensure_ascii=False,
            )

        updated_ctx = await store.update_context(
            objective=args.get("objective"),
            constraints=args.get("constraints"),
            acceptance_criteria=args.get("acceptance_criteria"),
            decisions=args.get("decisions"),
            evidence=ev_dicts,
        )
        return json.dumps(
            {
                "ok": True,
                "task_id": store.task_id,
                "task_status": store.task_status,
                "task_context": updated_ctx,
            },
            ensure_ascii=False,
        )

    desc = (
        "记录或增量更新独立于对话消息历史的长期任务进度档案（最终目标 objective、业务约束 constraints、"
        "验收条件 acceptance_criteria、已确认决策 decisions、关键证据与交付物引用 evidence），"
        "亦支持通过 resume_task_id 显式恢复会话历史任务档案或通过 start_new_task=true 开启全新独立任务。"
        "写入后自动沉淀至会话持久化账本并以 L2 锚点常驻上下文，跨多轮压缩与异步唤醒不丢失。"
    )
    return make_native_tool(
        name=UPDATE_TASK_CONTEXT_TOOL,
        description=desc,
        handler=update_task_context,
        args_model=_UpdateTaskContextArgs,
        base_context=context,
    )


class _NativePlanningToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name="write_plan",
            display_name="规划任务清单",
            description="在复杂多步骤任务中创建并实时同步结构化 DAG 执行计划",
            tier="system",
            prompt_group="task_list",
        ),
        ToolCatalogEntry(
            model_name=UPDATE_TASK_CONTEXT_TOOL,
            display_name="更新长期任务档案",
            description="记录长期任务目标、业务约束、验收条件、已确认决策与证据引用（跨压缩与唤醒持久保留）",
            tier="system",
            prompt_group="task_list",
        ),
    )

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not supports_tools(context.model):
            return ()
        store = RunPlanStore(
            context.sessions,
            run.id,
            attempt_from_run(run) if run.lease_token else None,
            initial_snapshot=run.task_list if isinstance(run.task_list, dict) else None,
            redis_enabled=context.settings.run.redis_enabled,
        )
        return (Planning(store=store, guidance="", descriptions=PLANNING_TOOL_DESCRIPTIONS, enable_subtasks=True),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        plan_specs = tuple(
            build_tool_spec(
                ToolDefinition(
                    name=tool_name,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.PLAN,
                    display_name="任务计划",
                    prompt_group="task_list",
                    consumes_tool_budget=False,
                    uses_execution_slot=False,
                    control_plane=True,
                    action_domain=ToolActionDomain.CONTROL_PLANE,
                ),
                factory=None,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="plan",
                resource_id=run.id,
                require_active_on_resolve=False,
            )
            for tool_name in _PLANNING_TOOL_NAMES
        )
        ledger_spec = build_tool_spec(
            ToolDefinition(
                name=UPDATE_TASK_CONTEXT_TOOL,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.PLAN,
                display_name="长期任务档案",
                prompt_group="task_list",
                consumes_tool_budget=False,
                uses_execution_slot=False,
                control_plane=True,
                action_domain=ToolActionDomain.CONTROL_PLANE,
            ),
            factory=make_update_task_context_tool,
            enabled=lambda current: current.id == run.id,
            run=run,
            facts=context.policy_facts,
            resource_type="plan",
            resource_id=run.id,
            require_active_on_resolve=False,
        )
        return (*plan_specs, ledger_spec)


    async def close_run(self, run_id: str) -> None:
        unregister_plan_store(run_id)


class _NativeAskUserToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name=ASK_USER_TOOL_NAME,
            display_name="向用户确认",
            description="在缺少关键决策时向用户发起结构化选项确认并挂起等待恢复",
            tier="system",
        ),
    )

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if run.automation_id is not None or not supports_tools(context.model):
            return ()
        return (AskUser(answerer=None),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if run.automation_id is not None or not supports_tools(context.model):
            return ()
        return (
            build_tool_spec(
                ToolDefinition(
                    name=ASK_USER_TOOL_NAME,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.TOOL,
                    display_name="向用户确认",
                    consumes_tool_budget=False,
                    uses_execution_slot=False,
                    exclusive_scope="turn",
                    action_domain=ToolActionDomain.CONTROL_PLANE,
                ),
                factory=None,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="interrupt",
                resource_id=run.id,
                require_active_on_resolve=False,
            ),
        )


class _SleepExecutionArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    duration_seconds: int | None = Field(
        default=None,
        ge=1,
        le=2_592_000,
        description="相对当前时间休眠等待的秒数（1 秒至 30 天）",
    )
    until_iso: str | None = Field(
        default=None,
        max_length=64,
        description="绝对恢复时间（ISO 8601 字符串，未带时区时默认东八区）",
    )
    wait_event_key: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="等待外部系统通过 POST /runs/events/{correlation_key} 触发回调的关联键",
    )
    reason: str = Field(
        min_length=1,
        max_length=512,
        description="本次主动休眠或等待外部事件的原因说明",
    )


def make_sleep_execution_tool(context: ToolContext) -> Tool[Any]:
    async def sleep_execution(_ctx: ToolContext, args: dict[str, Any]) -> str:
        duration_seconds: int | None = args.get("duration_seconds")
        raw_until: str | None = args.get("until_iso")
        raw_event_key: str | None = args.get("wait_event_key")
        reason = str(args.get("reason") or "").strip()

        until_str = raw_until.strip() if isinstance(raw_until, str) and raw_until.strip() else None
        event_key = raw_event_key.strip() if isinstance(raw_event_key, str) and raw_event_key.strip() else None
        if duration_seconds is None and until_str is None and event_key is None:
            raise ModelRetry("必须至少提供 duration_seconds、until_iso 或 wait_event_key 之一作为休眠唤醒条件")

        resume_at_iso: str | None = None
        if duration_seconds is not None:
            resume_dt = shanghai_now() + timedelta(seconds=int(duration_seconds))
            resume_at_iso = resume_dt.isoformat()
        elif until_str is not None:
            parsed_naive = parse_shanghai_naive_datetime(until_str)
            if parsed_naive is None:
                raise ModelRetry("until_iso 不是有效的 ISO 8601 时间格式，请传如 2026-12-16T09:00:00+08:00")
            resume_at_iso = parsed_naive.replace(tzinfo=_SHANGHAI_TZ).isoformat()

        interrupt_kind = (
            InterruptKind.EXTERNAL_EVENT.value
            if event_key is not None
            else InterruptKind.TIMER.value
        )
        raise CallDeferred(
            metadata={
                "interrupt_kind": interrupt_kind,
                "payload": {
                    "resume_at": resume_at_iso,
                    "correlation_key": event_key,
                    "reason": reason,
                },
            },
            kind="external",
        )

    desc = (
        "主动挂起当前运行并立即释放执行槽，进入零资源休眠状态，直到指定时长/时间点到期（TIMER）"
        "或外部系统触发关联事件回调（EXTERNAL_EVENT）后自动恢复执行。"
    )
    return make_native_tool(
        name=SLEEP_EXECUTION_TOOL,
        description=desc,
        handler=sleep_execution,
        args_model=_SleepExecutionArgs,
        base_context=context,
    )


class _SleepExecutionToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name=SLEEP_EXECUTION_TOOL,
            display_name="主动休眠等待",
            description="挂起当前运行并释放执行槽，直到定时到期或外部事件回调后自动恢复",
            tier="system",
        ),
    )

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        return (
            build_tool_spec(
                ToolDefinition(
                    name=SLEEP_EXECUTION_TOOL,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    call_kind=RunCallKind.TOOL,
                    display_name="主动休眠等待",
                    consumes_tool_budget=False,
                    uses_execution_slot=False,
                    exclusive_scope="turn",
                    action_domain=ToolActionDomain.CONTROL_PLANE,
                ),
                factory=make_sleep_execution_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="run",
                resource_id=run.id,
            ),
        )



def register_builtin_tool_sources() -> None:
    register_builtin_tool_source("workspace_files", WorkspaceToolSource())
    register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    register_builtin_tool_source("task_list", _NativePlanningToolSource())
    register_builtin_tool_source("ask_user", _NativeAskUserToolSource())
    register_builtin_tool_source("sleep_execution", _SleepExecutionToolSource())
    register_builtin_tool_source("code_execution", CodeExecutionToolSource())
