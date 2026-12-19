import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import timedelta
import re
from typing import Any
import weakref
from zoneinfo import ZoneInfo

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field
from pydantic_ai.capabilities import AbstractCapability, ToolSearchFunc
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.tools import RunContext, Tool, ToolDefinition as PydanticToolDefinition
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset
from pydantic_ai_harness import AskUser, Planning
from pydantic_ai_harness.ask_user import TOOL_NAME as ASK_USER_TOOL_NAME
from pydantic_ai_harness.planning import PlanItem, TaskStatus
from pydantic_ai_harness.tool_output_limits import Band, Spill, ToolOutputLimits, Truncate, WorkspaceOverflowStore
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import InterruptKind, RunCallKind, RunState, TaskItemStatus
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolAuthOutcome, ToolAuthReason, ToolEffect, ToolSchemaMode
from app.core.settings import AppSettings
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.schemas.task_list import validate_task_dag
from app.services.runs.events import persist_run_task_list
from app.services.runs.lifecycle import AttemptRef, RunConflictError, attempt_from_run
from app.services.runs.interrupts import (
    format_external_event_resume_result,
    format_stagnation_alert_resume_result,
    format_timer_resume_result,
    parse_shanghai_naive_datetime,
)
from app.services.runs.streaming.bus import notify_run_event
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability
from app.services.tools.authorization import (
    ToolAuthorizationDecision,
    ToolDefinition,
    resolve_run_policy_facts,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.registry import (
    RESERVED_TOOL_NAMES,
    CapabilityToolSource,
    ExtraToolsetSource,
    ResolvedToolset,
    RunSessionCloseAware,
    ToolCatalogEntry,
    ToolContext,
    ToolRegistry,
    ToolResolver,
    ToolSearchMetadata,
    ToolSource,
    ToolSourceContext,
    ToolSpec,
    build_tool_spec,
    iter_builtin_tool_sources,
    iter_tool_sources,
    make_native_tool,
    register_builtin_tool_source,
    register_catalog_entry,
    register_deferred_resume_formatter,
    reserved_tool_names,
    supports_tools,
)

STATIC_DYNAMIC_TOOL_THRESHOLD = 20
TOOL_OUTPUT_SPILL_OVER_TOKENS = 10_000
TOOL_OUTPUT_SPILL_PREVIEW_CHARS = 3_000
TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS = 32_000
DEFAULT_TOOL_MAX_RETRIES = 100
SLEEP_EXECUTION_TOOL = "sleep_execution"
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


class _TruncateOnlyToolOutputLimits(ToolOutputLimits[Any]):
    """无独立可写工作区时仅做有界截断，不向模型暴露无底层存储支撑的 read_tool_result 工具。"""

    def get_toolset(self) -> None:
        return None


def _build_tool_output_limits(capabilities: Sequence[AbstractCapability[Any]]) -> ToolOutputLimits[Any]:
    has_writable_workspace = any(
        isinstance(cap, SandboxWorkspaceCapability) and cap.is_writable for cap in capabilities
    )
    if has_writable_workspace:
        return ToolOutputLimits(
            over_tokens=True,
            bands=[
                Band(
                    over=TOOL_OUTPUT_SPILL_OVER_TOKENS,
                    action=Spill(
                        preview_chars=TOOL_OUTPUT_SPILL_PREVIEW_CHARS,
                        then=Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS),
                    ),
                )
            ],
            per_tool={"read_file": ()},
            store=WorkspaceOverflowStore(),
        )
    return _TruncateOnlyToolOutputLimits(
        over_tokens=True,
        bands=[
            Band(
                over=TOOL_OUTPUT_SPILL_OVER_TOKENS,
                action=Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS),
            )
        ],
        per_tool={"read_file": ()},
    )


TOOL_SEARCH_CATALOG_ENTRY = ToolCatalogEntry(
    model_name="search_tools",
    display_name="按需加载工具",
    description="在本轮授权集合内按需检索并加载 MCP 工具参数结构",
    tier="system",
    prompt_group="progressive_loading",
)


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
    TaskItemStatus.FAILED.value: TaskStatus.pending,
}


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
        self._item_meta: dict[str, dict[str, list[str]]] = self._extract_item_meta(initial_snapshot)
        self._items: list[PlanItem] = self._hydrate(initial_snapshot)
        # 单 Run 进程内串行锁：防止同一轮模型并发调用 update_task_status 等计划工具时乱序覆盖 revision / task_list。
        self._lock = asyncio.Lock()
        if run_id:
            _ACTIVE_PLAN_STORES[run_id] = self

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
        self._item_meta = self._extract_item_meta(snapshot)
        self._items = self._hydrate(snapshot)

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
        return {
            "id": item.id,
            "title": item.content,
            "status": _PLAN_TO_PUBLIC_STATUS.get(item.status, TaskItemStatus.PENDING.value),
            "parent_id": item.parent_id,
            "depends_on": list(item.depends_on or ()),
            "assigned_run_ids": assigned,
            "deliverable_artifact_ids": deliverables,
        }

    async def _persist(self) -> None:
        if self._attempt is None or not self._attempt.token:
            return
        async with self._sessions.begin() as db:
            stmt = select(AgentRun).where(AgentRun.id == self._run_id, AgentRun.is_deleted == 0)
            bind = db.get_bind()
            if bind is not None and bind.dialect.name == "postgresql":
                stmt = stmt.with_for_update()
            current_run = await db.scalar(stmt)
            db_snapshot = current_run.task_list if (current_run is not None and isinstance(current_run.task_list, dict)) else None
            db_meta = self._extract_item_meta(db_snapshot)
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
            next_revision = max(self._revision, db_revision) + 1
            snapshot = {
                "version": 1,
                "revision": next_revision,
                "items": [self._serialize_item(item) for item in self._items],
            }
            await persist_run_task_list(db, self._run_id, self._attempt, snapshot)
            self._revision = next_revision
        await notify_run_event(self._run_id, redis_enabled=self._redis_enabled)

    async def get_items(self) -> list[PlanItem]:
        return [item.model_copy(deep=True) for item in self._items]

    async def set_items(self, items: list[PlanItem]) -> None:
        async with self._lock:
            candidates = [item.model_copy(deep=True) for item in items]
            self._validate_dag_or_retry(candidates)
            self._items = candidates
            valid_ids = {item.id for item in self._items}
            self._item_meta = {k: v for k, v in self._item_meta.items() if k in valid_ids}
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
        await persist_run_task_list(db, run.id, attempt, updated)
    elif run.state == RunState.RUNNING and run.lease_token:
        await persist_run_task_list(db, run.id, attempt_from_run(run), updated)
    elif run.state in (RunState.INTERRUPTED, RunState.QUEUED) and not run.lease_token:
        expected_version = int(run.version or 1)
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


class _NativePlanningToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name="write_plan",
            display_name="规划任务清单",
            description="在复杂多步骤任务中创建并实时同步结构化 DAG 执行计划",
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
        return tuple(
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


def register_sleep_and_stagnation_formatters() -> None:
    register_deferred_resume_formatter(InterruptKind.TIMER, format_timer_resume_result)
    register_deferred_resume_formatter(InterruptKind.EXTERNAL_EVENT, format_external_event_resume_result)
    register_deferred_resume_formatter(InterruptKind.STAGNATION_ALERT, format_stagnation_alert_resume_result)


def register_builtin_tool_sources() -> None:
    register_builtin_tool_source("workspace_files", WorkspaceToolSource())
    register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    register_builtin_tool_source("task_list", _NativePlanningToolSource())
    register_builtin_tool_source("ask_user", _NativeAskUserToolSource())
    register_builtin_tool_source("sleep_execution", _SleepExecutionToolSource())
    register_builtin_tool_source("code_execution", CodeExecutionToolSource())
    register_sleep_and_stagnation_formatters()


def _fallback_tool_spec(tool_obj: Tool[Any], *, requires_approval: bool = False) -> ToolSpec:
    meta = tool_obj.metadata if isinstance(tool_obj.metadata, Mapping) else {}
    needs_approval = bool(requires_approval or meta.get("requires_approval") or tool_obj.requires_approval)
    defn = ToolDefinition(
        name=tool_obj.name,
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        display_name=tool_obj.name,
        control_plane=bool(meta.get("control_plane", False)),
        exclusive_scope=meta.get("exclusive_scope"),
        defer_schema=bool(tool_obj.defer_loading),
        action_domain=ToolActionDomain.CONTROL_PLANE if bool(meta.get("control_plane", False)) else ToolActionDomain.PERSISTENT_ACTION,
        default_requires_approval=needs_approval,
    )
    decision = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.REQUIRE_APPROVAL if needs_approval else ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.APPROVAL_REQUIRED if needs_approval else ToolAuthReason.ALLOWED,
        source="fallback",
    )
    return build_tool_spec(
        defn,
        factory=lambda _ctx, _t=tool_obj: _t,
        enabled=lambda _run: True,
        decision=decision,
    )


def collect_tool_specs(
    tools: Sequence[Tool[Any]],
    existing_specs: Mapping[str, ToolSpec] | None = None,
    interrupt_on: Mapping[str, bool] | None = None,
) -> dict[str, ToolSpec]:
    specs: dict[str, ToolSpec] = dict(existing_specs) if existing_specs is not None else {}
    for item in tools:
        if item.name not in specs:
            specs[item.name] = _fallback_tool_spec(
                item,
                requires_approval=bool(interrupt_on and interrupt_on.get(item.name)),
            )
    return specs


def _dynamic_candidate_names(tool_specs: Mapping[str, ToolSpec]) -> frozenset[str]:
    return frozenset(name for name, spec in tool_specs.items() if spec.defer_schema)


def _should_use_dynamic_loading(tool_specs: Mapping[str, ToolSpec], settings: AppSettings) -> bool:
    candidates = _dynamic_candidate_names(tool_specs)
    return (
        settings.mcp.tool_schema_mode == ToolSchemaMode.DYNAMIC
        or len(candidates) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )


def finalize_resolved_toolset(
    *,
    tools: list[Tool[Any]],
    interrupt_on: dict[str, bool],
    settings: AppSettings,
    tool_specs: Mapping[str, ToolSpec] | None = None,
    extra_toolsets: Sequence[AbstractToolset[Any]] = (),
    capabilities: Sequence[AbstractCapability[Any]] = (),
) -> ResolvedToolset | str:
    tool_names = [item.name for item in tools]
    resolved_specs = collect_tool_specs(tools, existing_specs=tool_specs, interrupt_on=interrupt_on)
    all_names = set(tool_names) | set(resolved_specs)
    if len(tool_names) != len(set(tool_names)) or (all_names & RESERVED_TOOL_NAMES):
        return "runtime_error"
    if not set(interrupt_on) <= all_names:
        return "runtime_error"

    dynamic_candidates = _dynamic_candidate_names(resolved_specs)
    use_dynamic = _should_use_dynamic_loading(resolved_specs, settings)
    deferred_tool_names = dynamic_candidates if use_dynamic else frozenset()

    final_tools: list[Tool[Any]] = []
    for item in tools:
        spec = resolved_specs[item.name]
        is_deferred = item.name in deferred_tool_names
        final_tools.append(
            replace(
                item,
                defer_loading=is_deferred,
                sequential=spec.control_plane or item.sequential,
                requires_approval=False,
                metadata={
                    **(item.metadata or {}),
                    "control_plane": spec.control_plane,
                    "exclusive_scope": spec.exclusive_scope,
                    "requires_approval": spec.decision.requires_approval,
                },
            )
        )

    final_tools.sort(key=lambda item: item.name)
    toolset = FunctionToolset(tools=final_tools, max_retries=DEFAULT_TOOL_MAX_RETRIES)

    existing_names = all_names | reserved_tool_names()
    aliases: dict[str, str] = {}
    for spec in resolved_specs.values():
        if spec.alias_names:
            primary_alias = spec.alias_names[0]
            if spec.name in existing_names and primary_alias not in existing_names and primary_alias not in aliases:
                aliases[primary_alias] = spec.name
    final_capabilities = list(capabilities)
    if not any(isinstance(cap, ToolOutputLimits) for cap in final_capabilities):
        final_capabilities.append(_build_tool_output_limits(final_capabilities))
    return ResolvedToolset(
        toolset=toolset,
        extra_toolsets=tuple(extra_toolsets),
        capabilities=tuple(final_capabilities),
        tools=final_tools,
        tool_specs=resolved_specs,
        interrupt_on=interrupt_on,
        deferred_tool_names=deferred_tool_names,
        aliases=aliases,
    )


async def resolve_run_toolset(
    db: AsyncSession,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    resolve_tools: ToolResolver | None,
    *,
    resume: bool,
    settings: AppSettings,
) -> ResolvedToolset | str:
    if resolve_tools is not None:
        try:
            resolved = await resolve_tools(db, run)
        except Exception as exc:
            logger.warning("解析运行工具集失败 run_id={} error_type={}", run.id, type(exc).__name__)
            return "runtime_error"
        if resume and not (resolved.tools or resolved.extra_toolsets or resolved.capabilities):
            return "runtime_error"
        return resolved
    return finalize_resolved_toolset(
        tools=[],
        interrupt_on={},
        settings=settings,
    )


class WorkerToolResolver:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        sources: Sequence[ToolSource] | None = None,
        source_overrides: Mapping[str, ToolSource] | None = None,
        sandbox_manager: SandboxSessionManager | None = None,
        settings: AppSettings | None = None,
    ) -> None:
        self._sessions = sessions
        self._sources = sources
        self._source_overrides = dict(source_overrides) if source_overrides else None
        self._settings = settings if settings is not None else AppSettings()
        self._sandbox_manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=self._settings)

    def _active_sources(self) -> tuple[ToolSource, ...]:
        if self._sources is not None:
            return tuple(self._sources)
        return (*iter_builtin_tool_sources(), *iter_tool_sources(overrides=self._source_overrides))

    async def __call__(self, db: AsyncSession, run: AgentRun) -> ResolvedToolset:
        model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
        policy_facts = await resolve_run_policy_facts(db, run, settings=self._settings, skip_agent_access=True)
        source_context = ToolSourceContext(
            sessions=self._sessions,
            model=model,
            sandbox_manager=self._sandbox_manager,
            settings=self._settings,
            access_tier=policy_facts.scope_access_tier,
            policy_facts=policy_facts,
        )
        registry = ToolRegistry()
        active_sources = self._active_sources()
        for source in active_sources:
            for spec in await source.specs(db, run, context=source_context):
                registry.register(spec)
        tools, interrupt_on = await registry.resolve(
            db,
            run,
            self._sessions,
            settings=self._settings,
            sandbox_manager=self._sandbox_manager,
            model=model,
            principal=policy_facts.principal,
        )
        use_dynamic = _should_use_dynamic_loading(registry.specs, self._settings)
        extra_toolsets: list[AbstractToolset[Any]] = []
        capabilities: list[AbstractCapability[Any]] = []
        for source in active_sources:
            if isinstance(source, CapabilityToolSource):
                capabilities.extend(await source.capabilities(db, run, context=source_context))
            if isinstance(source, ExtraToolsetSource):
                extra_toolsets.extend(
                    await source.extra_toolsets(db, run, context=source_context, defer_loading=use_dynamic)
                )
        finalized = finalize_resolved_toolset(
            tools=tools,
            interrupt_on=interrupt_on,
            settings=self._settings,
            tool_specs=registry.specs,
            extra_toolsets=extra_toolsets,
            capabilities=capabilities,
        )
        if isinstance(finalized, str):
            raise ValueError(finalized)
        return finalized

    async def close_run(self, run_id: str) -> None:
        try:
            unregister_plan_store(run_id)
            for source in self._active_sources():
                if isinstance(source, RunSessionCloseAware):
                    await source.close_run(run_id)
        finally:
            if self._sandbox_manager is not None:
                await self._sandbox_manager.close_run(run_id)


def make_worker_tool_resolver(
    sessions: async_sessionmaker[AsyncSession],
    *,
    sources: Sequence[ToolSource] | None = None,
    source_overrides: Mapping[str, ToolSource] | None = None,
    sandbox_manager: SandboxSessionManager | None = None,
    settings: AppSettings | None = None,
) -> WorkerToolResolver:
    return WorkerToolResolver(
        sessions,
        sources=sources,
        source_overrides=source_overrides,
        sandbox_manager=sandbox_manager,
        settings=settings,
    )
