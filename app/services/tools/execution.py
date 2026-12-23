from __future__ import annotations
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import timedelta
import json
import re
from typing import Any, Literal, TypeAlias
from uuid import uuid4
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
import app.core.enums.run as _er
import app.core.enums.tool as _et
from app.core.execution import AttemptRef, RunConflictError, attempt_from_run, get_run_event_sink, get_run_task_list_store, parse_shanghai_naive_datetime
from app.core.registry import PluginSlot
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
import app.schemas.task_list as _tl
from app.services.auth.delegation import ToolDefinition, ToolPolicyFacts, ToolSearchMetadata
import app.services.tools.bindings as _tb
from app.services.tools.bindings import (
    ToolContext as ToolContext,
    active_tool_context as active_tool_context,
    bind_tool_context as bind_tool_context,
    make_native_tool as make_native_tool,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceDeliveryCheck, WorkspaceToolSource
from app.services.tools.definitions import (
    TOOL_SEARCH_CATALOG_ENTRY,
    AuthorizedInvocation as AuthorizedInvocation,
    ExecutionBudget as ExecutionBudget,
    ToolExecutionRuntime as ToolExecutionRuntime,
)

SLEEP_EXECUTION_TOOL, UPDATE_TASK_CONTEXT_TOOL, _SHANGHAI_TZ = "sleep_execution", "update_task_context", ZoneInfo("Asia/Shanghai")
_PLANNING_TOOL_NAMES = (
    "write_plan",
    "read_plan",
    "add_task",
    "update_task_status",
    "update_task_statuses",
    "remove_task",
    "add_subtask",
    "set_dependency",
    "get_available_tasks",
)
_TS = _er.TaskItemStatus
_Meta: TypeAlias = dict[str, tuple[list[str], list[str], str]]
_PLAN_TO_PUBLIC = {
    TaskStatus.pending: _TS.PENDING.value,
    TaskStatus.in_progress: _TS.IN_PROGRESS.value,
    TaskStatus.completed: _TS.COMPLETED.value,
    TaskStatus.cancelled: _TS.SKIPPED.value,
    TaskStatus.blocked: _TS.PENDING.value,
}
_PUBLIC_TO_PLAN = {
    _TS.PENDING.value: TaskStatus.pending,
    _TS.IN_PROGRESS.value: TaskStatus.in_progress,
    _TS.COMPLETED.value: TaskStatus.completed,
    _TS.SKIPPED.value: TaskStatus.cancelled,
    _TS.CANCELLED.value: TaskStatus.cancelled,
    _TS.FAILED.value: TaskStatus.pending,
}
SessionTaskArchiveLoader = Callable[[AsyncSession, str, str], Awaitable[dict[str, Any] | None]]
_SESSION_TASK_ARCHIVE_LOADER: PluginSlot[SessionTaskArchiveLoader] = PluginSlot("tools.execution.session_task_archive_loader")


def register_session_task_archive_loader(loader: SessionTaskArchiveLoader | None) -> None:
    _SESSION_TASK_ARCHIVE_LOADER.set(loader)


def unregister_plan_store(run_id: str, store: Any = None) -> None:
    del run_id, store


def _cjk_search_score(query: str, fields: Sequence[str]) -> int:
    if (norm := query.strip().casefold()) in ("", "*"):
        return 1 if norm == "*" else 0
    content, terms = " ".join(fields).casefold(), re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]+", norm)
    exact = 10000 if any(norm == v.casefold() for v in fields[:4] if v) else 0
    bigrams = sum(sum(1 for i in range(len(t) - 1) if t[i : i + 2] in content) for t in terms if len(t) > 2 and re.fullmatch(r"[\u3400-\u9fff]+", t))
    return exact + sum(100 for t in terms if t in content) + bigrams


def make_cjk_tool_search(tool_specs: Mapping[str, _tb.ToolSpec]) -> ToolSearchFunc[Any]:
    def search_tools(ctx: RunContext[Any], queries: Sequence[str], tools: Sequence[PydanticToolDefinition]) -> list[str]:
        disc, scored = getattr(ctx, "discovered_tool_names", frozenset()), []
        for td in tools:
            spec = tool_specs.get(td.name)
            meta = spec.search_metadata if (spec and spec.search_metadata) else ToolSearchMetadata()
            fields = (
                td.name,
                meta.raw_name or meta.remote_name or td.name,
                (spec.display_name or td.name) if spec else td.name,
                meta.remote_name,
                td.description or "",
            )
            if (score := sum(_cjk_search_score(q, fields) for q in queries)) > 0:
                scored.append((td.name in disc, -score, td.name))
        return [name for _, _, name in sorted(scored)]

    return search_tools


def _clean_strs(raw: Any) -> list[str]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    return list(dict.fromkeys(str(x).strip() for x in raw if isinstance(x, str) and x.strip()))


async def _select_run_for_update(db: AsyncSession, run_id: str) -> AgentRun | None:
    stmt = select(AgentRun).where(AgentRun.id == run_id, AgentRun.is_deleted == 0).execution_options(populate_existing=True)
    return await db.scalar(stmt.with_for_update() if ((bind := db.get_bind()) is not None and bind.dialect.name == "postgresql") else stmt)


def _merge_item_links(items: list[dict[str, Any]], item_id: str, runs: Sequence[str] | None, arts: Sequence[str] | None) -> tuple[bool, bool]:
    if (tgt := next((it for i, it in enumerate(items, 1) if (str(it.get("id") or i).strip() or str(i)) == item_id), None)) is None:
        return False, False
    er, ea = _clean_strs(tgt.get("assigned_run_ids")), _clean_strs(tgt.get("deliverable_artifact_ids"))
    mr, ma = (_clean_strs([*er, *runs]) if runs is not None else er), (_clean_strs([*ea, *arts]) if arts is not None else ea)
    if mr != er and tgt.get("status") in ("pending", "failed"):
        tgt["status"] = _TS.IN_PROGRESS.value
    tgt.update({**({"assigned_run_ids": mr} if runs is not None else {}), **({"deliverable_artifact_ids": ma} if arts is not None else {})})
    return True, (mr != er or ma != ea)


async def _load_archived_task_record(db: AsyncSession, run: AgentRun, task_id: str) -> dict[str, Any] | None:
    if not (tid := (task_id or "").strip()):
        return None
    if run.parent_run_id or run.space_id or run.automation_id:
        return None
    if (loader := _SESSION_TASK_ARCHIVE_LOADER.get()) is not None and run.session_id:
        return await loader(db, run.session_id, tid)
    cond = AgentRun.session_id == run.session_id if run.session_id else AgentRun.thread_id == run.thread_id
    stmt = select(AgentRun).where(AgentRun.is_deleted == 0, AgentRun.parent_run_id.is_(None), cond).order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
    rows = [(r.id, r.task_list if isinstance(r.task_list, dict) else None, r.state) for r in (await db.scalars(stmt)).all()]
    return _tl.get_session_task_record(_tl.rebuild_session_task_ledger_from_runs(rows), tid)


def _snap_items(snap: Mapping[str, Any] | None) -> list[PlanItem]:
    if not isinstance(snap, Mapping) or not isinstance(snap.get("items"), list):
        return []
    return [
        PlanItem(
            id=str(r.get("id") or i).strip() or str(i),
            content=title,
            status=_PUBLIC_TO_PLAN.get(str(r.get("status") or ""), TaskStatus.pending),
            active_form=str(r.get("active_form") or "").strip() if isinstance(r.get("active_form"), str) else "",
            parent_id=str(rp).strip() or None if isinstance(rp := r.get("parent_id"), str) else None,
            depends_on=_clean_strs(r.get("depends_on")),
        )
        for i, r in enumerate(snap["items"], 1)
        if isinstance(r, Mapping) and (title := str(r.get("title") or "").strip())
    ]


def _meta_map(snap: Mapping[str, Any] | None) -> _Meta:
    if not isinstance(snap, Mapping) or not isinstance(snap.get("items"), list):
        return {}
    return {
        str(r.get("id") or i).strip() or str(i): (
            _clean_strs(r.get("assigned_run_ids")),
            _clean_strs(r.get("deliverable_artifact_ids")),
            str(r.get("status") or "").strip(),
        )
        for i, r in enumerate(snap["items"], 1)
        if isinstance(r, Mapping)
    }


def _dump_items(items: Sequence[PlanItem], prev: _Meta, *, reset_preserved: bool = False) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for it in items:
        assigned, delivs, prev_st = prev.get(it.id, ([], [], ""))
        keep = not reset_preserved and (
            (prev_st == _TS.CANCELLED.value and it.status == TaskStatus.cancelled) or (prev_st == _TS.FAILED.value and it.status == TaskStatus.pending)
        )
        rows.append(
            {
                "id": it.id,
                "title": it.content,
                "status": prev_st if keep else _PLAN_TO_PUBLIC.get(it.status, _TS.PENDING.value),
                "parent_id": it.parent_id,
                "depends_on": list(it.depends_on or ()),
                "assigned_run_ids": _clean_strs(getattr(it, "assigned_run_ids", None) or assigned),
                "deliverable_artifact_ids": _clean_strs(getattr(it, "deliverable_artifact_ids", None) or delivs),
            }
        )
    return rows


def _patch_ctx(base: Mapping[str, Any], kw: Mapping[str, Any]) -> dict[str, Any]:
    obj, ev = kw.get("objective"), kw.get("evidence")
    patch: dict[str, Any] = {
        **({"objective": obj.strip()} if isinstance(obj, str) and obj.strip() else {}),
        **{k: _clean_strs(kw[k]) for k in ("constraints", "acceptance_criteria", "decisions") if kw.get(k) is not None},
        **({"evidence": list(ev)} if ev is not None else {}),
    }
    merged = _tl.merge_task_ledger_context(base, patch)
    if (checks := kw.get("delivery_checks")) is not None:
        # 同一任务的交付约束独立于可重写的执行计划，重复提交保持幂等。
        registered = list(merged.get("delivery_checks", ()))
        for check in checks:
            rule = check.model_dump(exclude_none=True)
            if rule in registered:
                continue
            if any(item["path"] == check.path and item["metric"] == check.metric for item in registered):
                raise ModelRetry("该文件指标已有验收范围，请遵循已登记的约束。")
            registered.append(rule)
        if len(registered) > 20:
            raise ModelRetry("同一任务最多登记 20 项交付约束。")
        if registered:
            merged["delivery_checks"] = registered
    for k in ("constraints", "acceptance_criteria"):
        if k in patch and not patch[k]:
            merged.pop(k, None)
    return merged


class RunPlanStore:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], run_id: str, attempt: AttemptRef | None, *, initial_snapshot: dict[str, Any] | None = None
    ) -> None:
        self._sessions, self._run_id, self._attempt = sessions, run_id, attempt
        self._snapshot = self._norm(initial_snapshot)

    def _norm(self, raw: Mapping[str, Any] | None) -> dict[str, Any]:
        s = dict(raw) if isinstance(raw, Mapping) else {}
        rtid, rst = s.get("task_id"), s.get("task_status")
        tid = rtid.strip() if isinstance(rtid, str) and rtid.strip() else (f"task-{self._run_id}" if self._run_id else f"task-{uuid4().hex[:12]}")
        tst = rst.strip().lower() if isinstance(rst, str) and rst.strip().lower() in _tl.TASK_LIFECYCLE_STATUSES else "active"
        return {
            "version": int(s.get("version") or 1),
            "revision": int(s.get("revision") or 0),
            "task_id": tid,
            "task_status": tst,
            "items": list(s["items"]) if isinstance(s.get("items"), list) else [],
            **_tl.extract_task_ledger_context(s),
        }

    @property
    def task_id(self) -> str:
        return str(self._snapshot["task_id"])

    @property
    def task_status(self) -> str:
        return str(self._snapshot["task_status"])

    def hydrate_snapshot(self, snapshot: dict[str, Any] | None) -> None:
        if isinstance(snapshot, dict):
            self._snapshot = self._norm(snapshot)

    def get_context(self) -> dict[str, Any]:
        return _tl.extract_task_ledger_context(self._snapshot)

    def get_item_metadata(self, item_id: str) -> dict[str, list[str]]:
        a, d, _ = _meta_map(self._snapshot).get(item_id, ([], [], ""))
        return {"assigned_run_ids": list(a), "deliverable_artifact_ids": list(d)}

    @staticmethod
    def _validate(items: Sequence[PlanItem]) -> None:
        try:
            _tl.validate_task_dag(items)
        except ValueError as exc:
            raise ModelRetry(f"任务清单 DAG 校验失败：{exc}。请修正步骤 id、parent_id 或 depends_on 后重试。") from exc

    async def _read(self) -> dict[str, Any]:
        if self._run_id:
            async with self._sessions() as db:
                run = await db.scalar(select(AgentRun).where(AgentRun.id == self._run_id, AgentRun.is_deleted == 0).execution_options(populate_existing=True))
                self.hydrate_snapshot(run.task_list if run is not None else None)
        return dict(self._snapshot)

    async def _write(self, mutator: Callable[[dict[str, Any]], tuple[dict[str, Any] | None, Any]]) -> Any:
        if self._attempt is None or not self._attempt.token or not self._run_id:
            nxt, res = mutator(dict(self._snapshot))
            self._snapshot = self._norm(nxt) if nxt is not None else self._snapshot
            return res
        async with self._sessions.begin() as db:
            run = await _select_run_for_update(db, self._run_id)
            base = self._norm(run.task_list if (run is not None and isinstance(run.task_list, dict)) else self._snapshot)
            nxt, res = mutator(base)
            if nxt is None:
                self._snapshot = base
                return res
            nxt = {**self._norm(nxt), "revision": int(base.get("revision") or 0) + 1}
            if run is not None and run.session_id and not run.parent_run_id and not run.space_id and not run.automation_id and not nxt.get("original_request"):
                previous = run.task_list or {}
                source = previous.get("inherited_from_run_id") if previous.get("task_id") == nxt["task_id"] else None
                request = await db.scalar(
                    select(AgentRunMessage.content)
                    .where(AgentRunMessage.run_id == (source or run.id), AgentRunMessage.role == "user", AgentRunMessage.is_deleted == 0)
                    .order_by(AgentRunMessage.create_time)
                    .limit(1)
                )
                if request:
                    nxt["original_request"] = request if len(request) <= 2048 else request[:1024] + "…[节选]…" + request[-1024:]
            await get_run_task_list_store().persist_run_task_list(db, self._run_id, self._attempt, nxt)
            self._snapshot = nxt
        await get_run_event_sink().notify_run_event(self._run_id)
        return res

    async def _edit(self, fn: Callable[[list[PlanItem], _Meta], tuple[bool, Any]], *, reset: bool = False) -> Any:
        def _op(s: dict[str, Any]) -> tuple[dict[str, Any] | None, Any]:
            cur, meta = _snap_items(s), _meta_map(s)
            changed, res = fn(cur, meta)
            if changed:
                self._validate(cur)
                return {**s, "task_status": "active", "items": _dump_items(cur, meta, reset_preserved=reset)}, res
            return None, res

        return await self._write(_op)

    async def get_items(self) -> list[PlanItem]:
        return _snap_items(await self._read())

    async def get_item(self, item_id: str) -> PlanItem | None:
        return next((x for x in await self.get_items() if x.id == item_id), None)

    async def set_items(self, items: list[PlanItem]) -> None:
        cands = [x.model_copy(deep=True) for x in items]
        self._validate(cands)
        await self._write(lambda s: ({**s, "task_status": "active", "items": _dump_items(cands, _meta_map(s), reset_preserved=True)}, None))

    async def add_item(self, item: PlanItem) -> PlanItem:
        stored = item.model_copy(deep=True)

        def _fn(cur: list[PlanItem], _m: _Meta) -> tuple[bool, PlanItem]:
            if any(x.id == stored.id for x in cur):
                raise ValueError(f"A step with id {stored.id!r} is already in this plan.")
            cur.append(stored)
            return True, stored.model_copy(deep=True)

        return await self._edit(_fn)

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
        vals = (
            ("content", content),
            ("status", status),
            ("active_form", active_form),
            ("parent_id", parent_id),
            ("depends_on", list(depends_on) if depends_on is not None else None),
        )

        def _fn(cur: list[PlanItem], meta: _Meta) -> tuple[bool, PlanItem | None]:
            if (idx := next((i for i, e in enumerate(cur) if e.id == item_id), None)) is None:
                return False, None
            c = cur[idx].model_copy(deep=True)
            for k, v in vals:
                if v is not None:
                    setattr(c, k, v)
            cur[idx] = c
            if status is not None and item_id in meta:
                meta[item_id] = (meta[item_id][0], meta[item_id][1], "")
            return True, c.model_copy(deep=True)

        return await self._edit(_fn)

    async def remove_item(self, item_id: str) -> bool:
        def _fn(cur: list[PlanItem], meta: _Meta) -> tuple[bool, bool]:
            if (idx := next((i for i, e in enumerate(cur) if e.id == item_id), None)) is None:
                return False, False
            cur.pop(idx)
            for r in cur:
                r.parent_id = None if r.parent_id == item_id else r.parent_id
                r.depends_on = [d for d in r.depends_on if d != item_id] if (r.depends_on and item_id in r.depends_on) else r.depends_on
            meta.pop(item_id, None)
            return True, True

        return await self._edit(_fn)

    async def _set_ctx(self, mode: str, *, task_id: str | None = None, resumed: Mapping[str, Any] | None = None, **kw: Any) -> dict[str, Any]:
        def _op(s: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
            if mode == "new":
                tid, tst, items, bctx = (task_id or "").strip() or f"task-{uuid4().hex[:12]}", "active", [], {}
            elif mode == "restore" and resumed is not None:
                tid = rtid.strip() if isinstance(rtid := resumed.get("task_id"), str) and rtid.strip() else s["task_id"]
                tst, items, bctx = "active", _dump_items(_snap_items(resumed), _meta_map(resumed)), _tl.extract_task_ledger_context(resumed)
            else:
                tid, tst, items, bctx = s["task_id"], s["task_status"], s["items"], _tl.extract_task_ledger_context(s)
            ctx = _patch_ctx(bctx, kw)
            return {"version": 1, "revision": s["revision"], "task_id": tid, "task_status": tst, "items": items, **ctx}, ctx

        return await self._write(_op)

    async def update_context(self, **kw: Any) -> dict[str, Any]:
        return await self._set_ctx("update", **kw)

    async def start_new_task(self, **kw: Any) -> dict[str, Any]:
        return await self._set_ctx("new", **kw)

    async def restore_task_snapshot(self, resumed_snapshot: Mapping[str, Any], **kw: Any) -> dict[str, Any]:
        return await self._set_ctx("restore", resumed=resumed_snapshot, **kw)

    async def link_item_metadata(
        self, item_id: str, *, assigned_run_ids: Sequence[str] | None = None, deliverable_artifact_ids: Sequence[str] | None = None
    ) -> bool:
        def _op(s: dict[str, Any]) -> tuple[dict[str, Any] | None, bool]:
            its = [dict(it) for it in s.get("items") or () if isinstance(it, Mapping)]
            return ({**s, "items": its}, True) if _merge_item_links(its, item_id, assigned_run_ids, deliverable_artifact_ids)[0] else (None, False)

        return await self._write(_op)


async def link_run_task_metadata(
    db: AsyncSession,
    *,
    run_id: str,
    item_id: str,
    assigned_run_id: str | None = None,
    deliverable_artifact_ids: Sequence[str] = (),
    attempt: AttemptRef | None = None,
) -> bool:
    cid, new_arts = (item_id or "").strip(), _clean_strs(deliverable_artifact_ids)
    new_runs = [assigned_run_id.strip()] if isinstance(assigned_run_id, str) and assigned_run_id.strip() else []
    if (
        not run_id
        or not cid
        or (not new_runs and not new_arts)
        or (run := await _select_run_for_update(db, run_id)) is None
        or not isinstance(run.task_list, dict)
        or not isinstance(run.task_list.get("items"), list)
    ):
        return False
    items = [dict(it) for it in run.task_list["items"] if isinstance(it, dict)]
    if not all(_merge_item_links(items, cid, new_runs, new_arts)):
        return False
    updated = {**run.task_list, "version": int(run.task_list.get("version") or 1), "revision": int(run.task_list.get("revision") or 0) + 1, "items": items}
    if new_runs:
        updated.pop("inherited_from_run_id", None)
    if attempt is not None or (run.state == _er.RunState.RUNNING and run.lease_token):
        await get_run_task_list_store().persist_run_task_list(db, run.id, attempt or attempt_from_run(run), updated)
    elif run.state in (_er.RunState.INTERRUPTED, _er.RunState.QUEUED) and not run.lease_token:
        exp_ver = 0 if run.version is None else int(run.version)
        res = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.tenant_id == int(run.tenant_id),
                AgentRun.state == run.state,
                AgentRun.lease_epoch == int(run.lease_epoch or 0),
                AgentRun.lease_token.is_(None),
                AgentRun.version == exp_ver,
                AgentRun.is_deleted == 0,
            )
            .values(task_list=updated, version=exp_ver + 1)
            .execution_options(synchronize_session=False)
        )
        if res.rowcount != 1:
            raise RunConflictError("运行状态或租约世代已变更，拒绝更新任务清单元数据")
        run.version = exp_ver + 1
    else:
        return False
    run.task_list = updated
    return True


PLANNING_TOOL_DESCRIPTIONS: dict[str, str] = {
    "write_plan": "创建或整体替换当前运行的结构化 DAG 任务计划（支持 parent_id 层级与 depends_on 前置依赖）。",
    "read_plan": "读取当前任务计划的全部步骤（含 id、内容、状态、parent_id 与 depends_on）及完成度摘要。",
    "add_task": "在不重写整张计划的前提下追加 1 个 pending 状态的新步骤（支持 parent_id 与 depends_on）。",
    "update_task_status": "按步骤 id 实时更新单个步骤状态（开始前设 in_progress，彻底完成后立即设 completed）。",
    "update_task_statuses": "在一次调用中原子更新多个步骤状态，适用于并行分支收敛与阶段推进。",
    "remove_task": "按步骤 id 永久移除不再相关或误建的步骤。",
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
    delivery_checks: list[WorkspaceDeliveryCheck] | None = Field(
        default=None, max_length=20, description="按用户明确要求追加交付文件的量化约束，同一任务已登记的约束不能覆盖或清空。"
    )
    decisions: list[str] | None = Field(default=None, max_length=16, description="新增或已确认的关键决策")
    evidence: list[_TaskEvidenceEntryIn] | None = Field(default=None, max_length=16, description="新增的关键证据与交付物引用")
    resume_task_id: str | None = Field(default=None, min_length=1, max_length=128, description="显式恢复本会话任务档案中指定 task_id 的历史任务")
    start_new_task: bool = Field(default=False, description="设为 true 时暂停当前任务并开启全新独立任务")


def make_update_task_context_tool(context: ToolContext) -> Tool[Any]:
    async def update_task_context(ctx: ToolContext, args: dict[str, Any]) -> str:
        start_new = bool(args.get("start_new_task", False))
        resume_id = r.strip() if isinstance(r := args.get("resume_task_id"), str) and r.strip() else None
        if resume_id is not None and start_new:
            raise ModelRetry("resume_task_id 与 start_new_task 不能同时指定")
        async with ctx.sessions() as db:
            if (current := await db.get(AgentRun, ctx.run_id)) is None:
                raise ModelRetry("当前运行不存在，无法更新长期任务档案")
            archived = await _load_archived_task_record(db, current, resume_id) if resume_id is not None else None
        store = RunPlanStore(
            ctx.sessions,
            ctx.run_id,
            attempt_from_run(current) if current.lease_token else None,
            initial_snapshot=current.task_list if isinstance(current.task_list, dict) else None,
        )
        raw_ev = args.get("evidence")
        ev = [it.model_dump(exclude_none=True) if isinstance(it, BaseModel) else dict(it) for it in raw_ev] if isinstance(raw_ev, list) else None
        kw = {k: args.get(k) for k in ("objective", "constraints", "acceptance_criteria", "delivery_checks", "decisions")} | {"evidence": ev}
        if resume_id is not None:
            if archived is None or (resumed := _tl.prepare_resumed_task_list(archived)) is None:
                raise ModelRetry(f"未在当前会话任务档案中找到可恢复的历史任务 task_id={resume_id!r}")
            uctx = await store.restore_task_snapshot(resumed, **kw)
            extra = {
                "resumed": True,
                "items": [{"id": x.id, "title": x.content, "status": _PLAN_TO_PUBLIC.get(x.status, _TS.PENDING.value)} for x in await store.get_items()],
            }
        else:
            uctx, extra = (await store.start_new_task(**kw), {"started_new_task": True, "items": []}) if start_new else (await store.update_context(**kw), {})
        return json.dumps({"ok": True, "task_id": store.task_id, "task_status": store.task_status, "task_context": uctx, **extra}, ensure_ascii=False)

    return make_native_tool(
        name=UPDATE_TASK_CONTEXT_TOOL,
        description="记录或增量更新长期任务目标、约束、验收条件、决策与证据，支持 resume_task_id 与 start_new_task。",
        handler=update_task_context,
        args_model=_UpdateTaskContextArgs,
        base_context=context,
    )


def _ctrl_spec(
    name: str,
    display: str,
    run: AgentRun,
    facts: ToolPolicyFacts | None,
    *,
    factory: Any = None,
    call_kind: _er.RunCallKind = _er.RunCallKind.TOOL,
    prompt_group: str | None = None,
    recovery: _et.RecoveryPolicy = _et.RecoveryPolicy.SAFE,
    exclusive_scope: Literal["turn", "action"] | None = None,
    control_plane: bool = False,
    rtype: str = "run",
    req: bool = False,
) -> _tb.ToolSpec:
    defn = ToolDefinition(
        name,
        _et.ToolEffect.READ,
        recovery,
        call_kind=call_kind,
        display_name=display,
        prompt_group=prompt_group,
        consumes_tool_budget=False,
        uses_execution_slot=False,
        control_plane=control_plane,
        exclusive_scope=exclusive_scope,
        action_domain=_et.ToolActionDomain.CONTROL_PLANE,
    )
    return _tb.build_tool_spec(
        defn, factory=factory, enabled=lambda c: c.id == run.id, run=run, facts=facts, resource_type=rtype, resource_id=run.id, require_active_on_resolve=req
    )


class _NativePlanningToolSource:
    catalog_entries = (
        _tb.ToolCatalogEntry("write_plan", "规划任务清单", "在复杂多步骤任务中创建并实时同步结构化 DAG 执行计划", "system", prompt_group="task_list"),
        _tb.ToolCatalogEntry(UPDATE_TASK_CONTEXT_TOOL, "更新长期任务档案", "记录长期任务目标、约束、验收条件与证据", "system", prompt_group="task_list"),
    )

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not _tb.supports_tools(context.model):
            return ()
        store = RunPlanStore(
            context.sessions,
            run.id,
            attempt_from_run(run) if run.lease_token else None,
            initial_snapshot=run.task_list if isinstance(run.task_list, dict) else None,
        )
        return (Planning(store=store, guidance="", descriptions=PLANNING_TOOL_DESCRIPTIONS, enable_subtasks=True),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[_tb.ToolSpec]:
        if not _tb.supports_tools(context.model):
            return ()
        pf = context.policy_facts
        return (
            *(
                _ctrl_spec(n, "任务计划", run, pf, call_kind=_er.RunCallKind.PLAN, prompt_group="task_list", control_plane=True, rtype="plan")
                for n in _PLANNING_TOOL_NAMES
            ),
            _ctrl_spec(
                UPDATE_TASK_CONTEXT_TOOL,
                "长期任务档案",
                run,
                pf,
                factory=make_update_task_context_tool,
                call_kind=_er.RunCallKind.PLAN,
                prompt_group="task_list",
                control_plane=True,
                rtype="plan",
            ),
        )


class _NativeAskUserToolSource:
    catalog_entries = (_tb.ToolCatalogEntry(ASK_USER_TOOL_NAME, "向用户确认", "在缺少关键决策时向用户发起结构化选项确认并挂起等待恢复", "system"),)

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        return () if (run.automation_id is not None or not _tb.supports_tools(context.model)) else (AskUser(answerer=None),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[_tb.ToolSpec]:
        return (
            ()
            if (run.automation_id is not None or not _tb.supports_tools(context.model))
            else (_ctrl_spec(ASK_USER_TOOL_NAME, "向用户确认", run, context.policy_facts, exclusive_scope="turn", rtype="interrupt"),)
        )


class _SleepExecutionArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    duration_seconds: int | None = Field(default=None, ge=1, le=2_592_000, description="相对当前时间休眠等待的秒数（1 秒至 30 天）")
    until_iso: str | None = Field(default=None, max_length=64, description="绝对恢复时间（ISO 8601 字符串，未带时区默认东八区）")
    wait_event_key: str | None = Field(default=None, min_length=1, max_length=128, description="等待外部系统触发回调的关联键")
    reason: str = Field(min_length=1, max_length=512, description="本次主动休眠或等待外部事件的原因说明")


def make_sleep_execution_tool(context: ToolContext) -> Tool[Any]:
    async def sleep_execution(_ctx: ToolContext, args: dict[str, Any]) -> str:
        dur = args.get("duration_seconds")
        until_s = u.strip() if isinstance(u := args.get("until_iso"), str) and u.strip() else None
        ev_key = k.strip() if isinstance(k := args.get("wait_event_key"), str) and k.strip() else None
        if dur is None and until_s is None and ev_key is None:
            raise ModelRetry("必须至少提供 duration_seconds、until_iso 或 wait_event_key 之一作为休眠唤醒条件")
        resume_iso: str | None = (shanghai_now() + timedelta(seconds=int(dur))).isoformat() if dur is not None else None
        if resume_iso is None and until_s is not None:
            if (parsed := parse_shanghai_naive_datetime(until_s)) is None:
                raise ModelRetry("until_iso 不是有效的 ISO 8601 时间格式，请传如 2026-12-16T09:00:00+08:00")
            resume_iso = parsed.replace(tzinfo=_SHANGHAI_TZ).isoformat()
        raise CallDeferred(
            kind="external",
            metadata={
                "interrupt_kind": _er.InterruptKind.EXTERNAL_EVENT.value if ev_key is not None else _er.InterruptKind.TIMER.value,
                "payload": {"resume_at": resume_iso, "correlation_key": ev_key, "reason": str(args.get("reason") or "").strip()},
            },
        )

    return make_native_tool(
        name=SLEEP_EXECUTION_TOOL,
        description="主动挂起当前运行并释放执行槽，直到定时到期（TIMER）或外部事件回调（EXTERNAL_EVENT）后自动恢复。",
        handler=sleep_execution,
        args_model=_SleepExecutionArgs,
        base_context=context,
    )


class _SleepExecutionToolSource:
    catalog_entries = (_tb.ToolCatalogEntry(SLEEP_EXECUTION_TOOL, "主动休眠等待", "挂起当前运行并释放执行槽，直到定时到期或外部事件回调后自动恢复", "system"),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[_tb.ToolSpec]:
        return (
            ()
            if not _tb.supports_tools(context.model)
            else (
                _ctrl_spec(
                    SLEEP_EXECUTION_TOOL,
                    "主动休眠等待",
                    run,
                    context.policy_facts,
                    factory=make_sleep_execution_tool,
                    recovery=_et.RecoveryPolicy.IDEMPOTENT,
                    exclusive_scope="turn",
                    req=True,
                ),
            )
        )


def register_builtin_tool_sources() -> None:
    _tb.register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    for key, src in (
        ("workspace_files", WorkspaceToolSource()),
        ("task_list", _NativePlanningToolSource()),
        ("ask_user", _NativeAskUserToolSource()),
        ("sleep_execution", _SleepExecutionToolSource()),
        ("code_execution", CodeExecutionToolSource()),
    ):
        _tb.register_builtin_tool_source(key, src)
