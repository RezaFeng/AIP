# -*- coding: utf-8 -*-

"""工作区主对话只读投影、批量可见性预加载与轻量轮询游标。"""

import json
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.models.agent import AgentConfig
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession
from app.models.agent import AgentShare
from app.models.provider import ModelCatalog
from app.models.workspace import WorkspaceDispatch, WorkspaceThread
from app.services.runtime.manager import TERMINAL_STATES

_TURN_PUBLIC_FIELDS = (
    "turn",
    "title",
    "mode",
    "message",
    "session_id",
    "agent_id",
    "name",
    "run_id",
    "state",
    "model_id",
    "step",
    "waiting_for_predecessor",
    "failure_code",
)


@dataclass(slots=True)
class _RunMeta:
    """运行可见性与溯源检查所需的最小元数据。"""

    id: str
    owner_id: int
    agent_id: int | None
    session_id: str | None
    is_deleted: int
    workspace_predecessor_id: str | None
    workspace_source_ids: tuple[str, ...]


@dataclass(slots=True)
class _SessionMeta:
    """运行关联会话的最小归属与删除状态。"""

    id: str
    owner_id: int
    workspace_thread_id: str | None
    workspace_turn: int | None
    is_deleted: int


@dataclass(slots=True)
class _PreloadedContext:
    """轻量游标检查阶段已加载的可复用权限与活跃轮次上下文。"""

    active_accessible_agents: set[int]
    usable_agents: set[int]
    active_turn: int | None = None
    active_turn_loaded: bool = False


class _WorkspaceVisibilityResolver:
    """基于预加载元数据的纯内存工作区运行可见性解析器。"""

    def __init__(
        self,
        owner_id: int,
        active_accessible_agents: set[int],
        runs: dict[str, _RunMeta],
        sessions: dict[str, _SessionMeta],
        fallback_origins: dict[str, tuple[str, int]],
    ) -> None:
        self._owner_id = owner_id
        self._active_accessible_agents = active_accessible_agents
        self._runs = runs
        self._sessions = sessions
        self._fallback_origins = fallback_origins

    def origin_of(self, run: _RunMeta) -> tuple[str, int] | None:
        """定位运行所属主对话及轮次，普通对话查派发表。"""
        if run.session_id is not None:
            session = self._sessions.get(run.session_id)
            if (
                session is not None
                and session.owner_id == run.owner_id
                and session.workspace_thread_id
                and session.workspace_turn is not None
            ):
                return session.workspace_thread_id, session.workspace_turn
            return None
        return self._fallback_origins.get(run.id)

    def can_read_sources(self, run: _RunMeta) -> bool:
        """沿前序步骤与引用来源链验证交付是否仍对发起用户可见。"""
        pending = [run]
        checked = {run.id}
        while pending:
            current = pending.pop()
            source_ids = set(current.workspace_source_ids)
            if current.workspace_predecessor_id:
                source_ids.add(current.workspace_predecessor_id)
            source_ids -= checked
            if not source_ids:
                continue
            origin = self.origin_of(current)
            if origin is None:
                return False
            for source_id in source_ids:
                source = self._runs.get(source_id)
                if source is None or source.owner_id != run.owner_id or source.is_deleted:
                    return False
                source_origin = self.origin_of(source)
                if source_origin is None or source_origin[0] != origin[0] or source_origin[1] > origin[1]:
                    return False
                if source.session_id is not None:
                    session = self._sessions.get(source.session_id)
                    if session is None or session.is_deleted:
                        return False
                    if source.agent_id is None or source.agent_id not in self._active_accessible_agents:
                        return False
                checked.add(source_id)
                pending.append(source)
        return True

    def is_run_visible(self, run_id: str) -> bool:
        """判断运行本人及其所有历史依赖是否均对当前用户可见。"""
        run = self._runs.get(run_id)
        if run is None or run.is_deleted or run.owner_id != self._owner_id:
            return False
        if run.agent_id is not None and run.agent_id not in self._active_accessible_agents:
            return False
        return self.can_read_sources(run)

    def is_external_summary_run_visible(self, run_id: str, thread_id: str, expected_turn: int) -> bool:
        """复核汇总引用的页外运行是否仍属于当前主对话且授权未撤销。"""
        run = self._runs.get(run_id)
        if run is None or run.owner_id != self._owner_id:
            return False
        if self.origin_of(run) != (thread_id, expected_turn):
            return False
        if run.session_id is not None:
            session = self._sessions.get(run.session_id)
            if session is None or session.is_deleted:
                return False
        return self.is_run_visible(run_id)


def thread_header(thread: WorkspaceThread) -> dict:
    """返回所属用户可见的主对话目录字段。"""
    return {
        "id": thread.id,
        "title": thread.title,
        "version": thread.version,
        "archived": thread.archived,
        "model_id": thread.model_id,
    }


def accessible_agent_ids(owner_id: int):
    """构造本人或获指定共享的可见成员查询。"""
    shares = select(AgentShare.agent_id).where(AgentShare.user_id == owner_id)
    return select(AgentConfig.id).where((AgentConfig.owner_id == owner_id) | AgentConfig.id.in_(shares), AgentConfig.is_deleted == 0)


async def workspace_agent_catalog(db: AsyncSession, owner_id: int, *, enabled_only: bool = False) -> list[dict]:
    """读取授权目录的公开字段，停用成员可在目录中查看。"""
    conditions = [AgentConfig.id.in_(accessible_agent_ids(owner_id))]
    if enabled_only:
        conditions.append(AgentConfig.enabled.is_(True))
    rows = await db.execute(
        select(AgentConfig.id, AgentConfig.name, AgentConfig.description, AgentConfig.workspace_aliases, AgentConfig.enabled)
        .where(*conditions)
        .order_by(AgentConfig.name, AgentConfig.id),
    )
    return [dict(row) for row in rows.mappings()]


async def _load_agent_access_snapshot(db: AsyncSession, owner_id: int) -> tuple[set[int], set[int], list[tuple]]:
    """单次查询当前用户所有相关成员配置与共享权限，并产出轻量指纹序列。"""
    shares = select(AgentShare.agent_id).where(AgentShare.user_id == owner_id)
    rows = (
        await db.execute(
            select(
                AgentConfig.id,
                AgentConfig.owner_id,
                AgentConfig.is_deleted,
                AgentConfig.enabled,
                AgentConfig.version,
                AgentConfig.name,
                AgentConfig.update_time,
            )
            .where((AgentConfig.owner_id == owner_id) | AgentConfig.id.in_(shares))
            .order_by(AgentConfig.id),
        )
    ).all()
    active_accessible_agents = {row.id for row in rows if row.is_deleted == 0}
    usable_agents = {row.id for row in rows if row.owner_id == owner_id or row.is_deleted == 0}
    fingerprint_rows = [
        (
            row.id,
            row.owner_id,
            row.is_deleted,
            row.enabled,
            row.version,
            row.name,
            row.update_time.isoformat() if row.update_time else None,
        )
        for row in rows
    ]
    return active_accessible_agents, usable_agents, fingerprint_rows


async def _resolve_active_turn(db: AsyncSession, thread_id: str, thread_version: int, owner_id: int) -> int | None:
    """查询当前主对话在版本上界内的最大未结束轮次。"""
    active_child = (
        select(AgentSession.workspace_turn.label("turn"))
        .join(AgentRun, AgentRun.session_id == AgentSession.id)
        .where(
            AgentSession.workspace_thread_id == thread_id,
            AgentSession.workspace_turn < thread_version,
            AgentSession.owner_id == owner_id,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
    )
    active_dispatch = (
        select(WorkspaceDispatch.turn.label("turn"))
        .outerjoin(AgentRun, AgentRun.id == WorkspaceDispatch.fallback_run_id)
        .where(
            WorkspaceDispatch.thread_id == thread_id,
            WorkspaceDispatch.turn < thread_version,
            or_(WorkspaceDispatch.coordination == WorkspaceCoordination.PENDING, AgentRun.state.not_in(TERMINAL_STATES)),
        )
    )
    active = active_child.union_all(active_dispatch).subquery()
    return await db.scalar(select(func.max(active.c.turn)))


async def _resolve_workspace_visibility(
    db: AsyncSession,
    owner_id: int,
    seed_run_ids: set[str],
    active_accessible_agents: set[int],
    *,
    initial_runs: dict[str, _RunMeta] | None = None,
    initial_sessions: dict[str, _SessionMeta] | None = None,
) -> _WorkspaceVisibilityResolver:
    """按依赖层级批量加载运行、会话及派发归属，消除逐行 N+1 权限检查。"""
    runs = dict(initial_runs or {})
    fetched_runs = set(runs)
    frontier = set(seed_run_ids)
    while frontier:
        missing_run_ids = frontier - fetched_runs
        if missing_run_ids:
            rows = (
                await db.execute(
                    select(
                        AgentRun.id,
                        AgentRun.owner_id,
                        AgentRun.agent_id,
                        AgentRun.session_id,
                        AgentRun.is_deleted,
                        AgentRun.workspace_predecessor_id,
                        AgentRun.workspace_source_ids,
                    ).where(AgentRun.id.in_(missing_run_ids)),
                )
            ).all()
            for row in rows:
                runs[row.id] = _RunMeta(
                    id=row.id,
                    owner_id=row.owner_id,
                    agent_id=row.agent_id,
                    session_id=row.session_id,
                    is_deleted=row.is_deleted,
                    workspace_predecessor_id=row.workspace_predecessor_id,
                    workspace_source_ids=tuple(row.workspace_source_ids or ()),
                )
            fetched_runs.update(missing_run_ids)
        next_frontier: set[str] = set()
        for run_id in frontier:
            meta = runs.get(run_id)
            if meta is None:
                continue
            next_frontier.update(meta.workspace_source_ids)
            if meta.workspace_predecessor_id:
                next_frontier.add(meta.workspace_predecessor_id)
        frontier = next_frontier - fetched_runs

    session_ids = {meta.session_id for meta in runs.values() if meta.session_id is not None}
    sessions: dict[str, _SessionMeta] = dict(initial_sessions or {})
    missing_session_ids = session_ids - set(sessions)
    if missing_session_ids:
        session_rows = (
            await db.execute(
                select(
                    AgentSession.id,
                    AgentSession.owner_id,
                    AgentSession.workspace_thread_id,
                    AgentSession.workspace_turn,
                    AgentSession.is_deleted,
                ).where(AgentSession.id.in_(missing_session_ids)),
            )
        ).all()
        for row in session_rows:
            sessions[row.id] = _SessionMeta(
                id=row.id,
                owner_id=row.owner_id,
                workspace_thread_id=row.workspace_thread_id,
                workspace_turn=row.workspace_turn,
                is_deleted=row.is_deleted,
            )

    fallback_ids = {meta.id for meta in runs.values() if meta.session_id is None}
    fallback_origins: dict[str, tuple[str, int]] = {}
    if fallback_ids:
        dispatch_rows = (
            await db.execute(
                select(WorkspaceDispatch.fallback_run_id, WorkspaceDispatch.thread_id, WorkspaceDispatch.turn).where(
                    WorkspaceDispatch.fallback_run_id.in_(fallback_ids),
                ),
            )
        ).all()
        for row in dispatch_rows:
            if row.fallback_run_id:
                fallback_origins[row.fallback_run_id] = (row.thread_id, row.turn)

    return _WorkspaceVisibilityResolver(owner_id, active_accessible_agents, runs, sessions, fallback_origins)


async def _compute_poll_fingerprint(
    db: AsyncSession,
    thread: WorkspaceThread,
    owner_id: int,
    *,
    page_turns: list[int],
    before_turn: int | None,
    next_before: int | None,
) -> tuple[str, _PreloadedContext]:
    """仅读取轻量元字段计算轮询游标指纹，避免加载大 JSON 摘要正文。"""
    active_accessible_agents, usable_agents, agent_fingerprint_rows = await _load_agent_access_snapshot(db, owner_id)
    member_rows_meta: list[tuple] = []
    dispatch_rows_meta: list[tuple] = []
    if page_turns:
        predecessor = aliased(AgentRun)
        member_rows = (
            await db.execute(
                select(
                    AgentSession.workspace_turn,
                    AgentSession.id,
                    AgentSession.version,
                    AgentSession.is_deleted,
                    AgentSession.agent_id,
                    AgentSession.title,
                    AgentSession.update_time,
                    AgentRun.id,
                    AgentRun.state,
                    AgentRun.version,
                    AgentRun.model_id,
                    AgentRun.workspace_step,
                    AgentRun.workspace_predecessor_id,
                    predecessor.state,
                    AgentRun.failure_code,
                    AgentRun.is_deleted,
                )
                .join(AgentRun, AgentRun.session_id == AgentSession.id)
                .outerjoin(predecessor, predecessor.id == AgentRun.workspace_predecessor_id)
                .where(
                    AgentSession.workspace_thread_id == thread.id,
                    AgentSession.workspace_turn.in_(page_turns),
                    AgentSession.owner_id == owner_id,
                )
                .order_by(AgentSession.workspace_turn, func.coalesce(AgentRun.workspace_step, 0), AgentSession.agent_id, AgentRun.id),
            )
        ).all()
        member_rows_meta = [
            (
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                row[6].isoformat() if row[6] else None,
                row[7],
                row[8],
                row[9],
                row[10],
                row[11],
                row[12],
                row[13],
                row[14],
                row[15],
            )
            for row in member_rows
        ]
        dispatch_rows = (
            await db.execute(
                select(
                    WorkspaceDispatch.turn,
                    WorkspaceDispatch.coordination,
                    WorkspaceDispatch.fallback_run_id,
                    WorkspaceDispatch.followup,
                    WorkspaceDispatch.summary.is_not(None),
                    AgentRun.state,
                    AgentRun.version,
                    AgentRun.model_id,
                    AgentRun.is_deleted,
                    ModelCatalog.display_name,
                )
                .outerjoin(AgentRun, (AgentRun.id == WorkspaceDispatch.fallback_run_id) & (AgentRun.owner_id == owner_id))
                .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
                .where(WorkspaceDispatch.thread_id == thread.id, WorkspaceDispatch.turn.in_(page_turns))
                .order_by(WorkspaceDispatch.turn),
            )
        ).all()
        dispatch_rows_meta = [tuple(row) for row in dispatch_rows]

    active_turn = await _resolve_active_turn(db, thread.id, thread.version, owner_id)
    del_sess_cnt = (
        select(func.count(AgentSession.id))
        .where(
            AgentSession.workspace_thread_id == thread.id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 1,
        )
        .scalar_subquery()
    )
    del_sess_ver = (
        select(func.coalesce(func.max(AgentSession.version), 0))
        .where(
            AgentSession.workspace_thread_id == thread.id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 1,
        )
        .scalar_subquery()
    )
    children_ids = select(AgentSession.id).where(AgentSession.workspace_thread_id == thread.id, AgentSession.owner_id == owner_id)
    fallback_ids = select(WorkspaceDispatch.fallback_run_id).where(WorkspaceDispatch.thread_id == thread.id, WorkspaceDispatch.fallback_run_id.is_not(None))
    del_runs_cnt = (
        select(func.count(AgentRun.id))
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.is_deleted == 1,
            or_(AgentRun.session_id.in_(children_ids), AgentRun.id.in_(fallback_ids)),
        )
        .scalar_subquery()
    )
    deletion_sig = (await db.execute(select(del_sess_cnt, del_sess_ver, del_runs_cnt))).one()

    payload = {
        "header": thread_header(thread),
        "before_turn": before_turn,
        "next_before": next_before,
        "page_turns": page_turns,
        "agents": agent_fingerprint_rows,
        "members": member_rows_meta,
        "dispatches": dispatch_rows_meta,
        "active_turn": active_turn,
        "deleted": list(deletion_sig),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    cursor = sha256(encoded.encode()).hexdigest()
    preloaded = _PreloadedContext(
        active_accessible_agents=active_accessible_agents,
        usable_agents=usable_agents,
        active_turn=active_turn,
        active_turn_loaded=True,
    )
    return cursor, preloaded


async def workspace_snapshot(
    db: AsyncSession,
    thread: WorkspaceThread,
    owner_id: int,
    *,
    page_turns: list[int] | None = None,
    preloaded: _PreloadedContext | None = None,
) -> dict:
    """读取可访问的阶段、汇总结果及可继续的轮次，并以批量预取消除 N+1 查询。"""
    if preloaded is not None:
        active_accessible_agents = preloaded.active_accessible_agents
        usable_agents = preloaded.usable_agents
    else:
        active_accessible_agents, usable_agents, _ = await _load_agent_access_snapshot(db, owner_id)

    data = thread_header(thread)
    member_rows: list[dict] = []
    fallback_rows = []
    dispatches: list[WorkspaceDispatch] = []
    initial_runs: dict[str, _RunMeta] = {}
    initial_sessions: dict[str, _SessionMeta] = {}

    if page_turns != []:
        if active_accessible_agents:
            predecessor = aliased(AgentRun)
            member_query = (
                select(
                    AgentSession.workspace_turn.label("turn"),
                    AgentSession.title,
                    WorkspaceDispatch.mode,
                    WorkspaceDispatch.message,
                    AgentSession.id.label("session_id"),
                    AgentConfig.id.label("agent_id"),
                    AgentConfig.name,
                    AgentRun.id.label("run_id"),
                    AgentRun.state,
                    AgentRun.model_id,
                    AgentRun.workspace_step.label("step"),
                    (AgentRun.workspace_predecessor_id.is_not(None) & (predecessor.state != RunState.COMPLETED)).label("waiting_for_predecessor"),
                    AgentRun.failure_code,
                    AgentRun.owner_id.label("_meta_owner_id"),
                    AgentRun.is_deleted.label("_meta_is_deleted"),
                    AgentRun.workspace_predecessor_id.label("_meta_predecessor_id"),
                    AgentRun.workspace_source_ids.label("_meta_source_ids"),
                )
                .join(AgentConfig, AgentConfig.id == AgentSession.agent_id)
                .join(AgentRun, AgentRun.session_id == AgentSession.id)
                .outerjoin(predecessor, predecessor.id == AgentRun.workspace_predecessor_id)
                .outerjoin(
                    WorkspaceDispatch,
                    (WorkspaceDispatch.thread_id == AgentSession.workspace_thread_id) & (WorkspaceDispatch.turn == AgentSession.workspace_turn),
                )
                .where(
                    AgentSession.workspace_thread_id == thread.id,
                    AgentSession.workspace_turn < thread.version,
                    AgentSession.owner_id == owner_id,
                    AgentSession.is_deleted == 0,
                    AgentConfig.id.in_(active_accessible_agents),
                )
                .order_by(AgentSession.workspace_turn, func.coalesce(AgentRun.workspace_step, 0), AgentSession.agent_id)
            )
            if page_turns is not None:
                member_query = member_query.where(AgentSession.workspace_turn.in_(page_turns))
            for mapping in (await db.execute(member_query)).mappings():
                run_id = mapping["run_id"]
                initial_runs[run_id] = _RunMeta(
                    id=run_id,
                    owner_id=mapping["_meta_owner_id"],
                    agent_id=mapping["agent_id"],
                    session_id=mapping["session_id"],
                    is_deleted=mapping["_meta_is_deleted"],
                    workspace_predecessor_id=mapping["_meta_predecessor_id"],
                    workspace_source_ids=tuple(mapping["_meta_source_ids"] or ()),
                )
                initial_sessions[mapping["session_id"]] = _SessionMeta(
                    id=mapping["session_id"],
                    owner_id=owner_id,
                    workspace_thread_id=thread.id,
                    workspace_turn=mapping["turn"],
                    is_deleted=0,
                )
                member_rows.append({field: mapping[field] for field in _TURN_PUBLIC_FIELDS})

        dispatch_query = (
            select(WorkspaceDispatch, AgentRun, ModelCatalog.display_name)
            .outerjoin(AgentRun, (AgentRun.id == WorkspaceDispatch.fallback_run_id) & (AgentRun.owner_id == owner_id))
            .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
            .where(WorkspaceDispatch.thread_id == thread.id, WorkspaceDispatch.turn < thread.version)
            .order_by(WorkspaceDispatch.turn)
        )
        if page_turns is not None:
            dispatch_query = dispatch_query.where(WorkspaceDispatch.turn.in_(page_turns))
        for dispatch, run, model_name in await db.execute(dispatch_query):
            dispatches.append(dispatch)
            if run is not None:
                fallback_rows.append((dispatch, run, model_name))
                initial_runs[run.id] = _RunMeta(
                    id=run.id,
                    owner_id=run.owner_id,
                    agent_id=run.agent_id,
                    session_id=run.session_id,
                    is_deleted=run.is_deleted,
                    workspace_predecessor_id=run.workspace_predecessor_id,
                    workspace_source_ids=tuple(run.workspace_source_ids or ()),
                )

    seed_run_ids = set(initial_runs)
    external_refs: dict[str, int] = {}
    if page_turns is not None:
        page_turn_set = set(page_turns)
        for dispatch in dispatches:
            summary = dispatch.summary
            if not summary:
                continue
            for item in [*summary["sources"], *summary["missing"]]:
                run_id = item["run_id"]
                if run_id in initial_runs or item["turn"] in page_turn_set:
                    continue
                seed_run_ids.add(run_id)
                external_refs[run_id] = item["turn"]

    resolver = await _resolve_workspace_visibility(
        db,
        owner_id,
        seed_run_ids,
        active_accessible_agents,
        initial_runs=initial_runs,
        initial_sessions=initial_sessions,
    )

    turns = [row for row in member_rows if resolver.is_run_visible(row["run_id"])]
    for dispatch, run, model_name in fallback_rows:
        if not resolver.is_run_visible(run.id):
            continue
        turns.append(
            {
                "turn": dispatch.turn,
                "title": dispatch.message[:128],
                "mode": dispatch.mode,
                "message": dispatch.message,
                "session_id": None,
                "agent_id": None,
                "name": model_name or f"模型 #{run.model_id}",
                "run_id": run.id,
                "state": run.state,
                "model_id": run.model_id,
            },
        )

    interrupted_run_ids = [row["run_id"] for row in turns if row["state"] == RunState.INTERRUPTED]
    interrupt_kinds: dict[str, str] = {}
    if interrupted_run_ids:
        intr_rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_run_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            )
        ).all()
        for rid, kind in intr_rows:
            interrupt_kinds.setdefault(rid, kind)
    for row in turns:
        row["interrupt_kind"] = interrupt_kinds.get(row["run_id"])

    data["turns"] = sorted(turns, key=lambda turn: (turn["turn"], 0 if turn["agent_id"] is None else 1, turn.get("step") or 0))
    data["coordination"] = {}
    data["uncovered"] = {}
    data["resumed_from"] = {}
    data["routing_reasons"] = {}
    visible = {row["run_id"] for row in turns}
    visible_turns = {row["turn"] for row in turns}
    active_turns = {row["turn"] for row in turns if row["state"] not in TERMINAL_STATES}
    unfinished = {row["turn"] for row in turns if row["state"] in TERMINAL_STATES and row["state"] != RunState.COMPLETED}
    external_allowed = {
        run_id
        for run_id, ref_turn in external_refs.items()
        if run_id not in visible and resolver.is_external_summary_run_visible(run_id, thread.id, ref_turn)
    }
    allowed = visible | external_allowed
    catalog = None

    for dispatch in dispatches:
        routing = dispatch.routing or {}
        if routing.get("resumed_from") is not None:
            data["resumed_from"][dispatch.turn] = routing["resumed_from"]
        if routing.get("reason_type") and (dispatch.turn in visible_turns or dispatch.fallback_run_id is not None or dispatch.coordination is not None):
            data["routing_reasons"][dispatch.turn] = {
                "type": routing["reason_type"],
                "reason": routing.get("reason") or "",
            }
        if routing.get("missing") and dispatch.turn in visible_turns:
            data["uncovered"][dispatch.turn] = routing["missing"]
        if routing.get("workflow") and not routing.get("resumed_from") and dispatch.turn in visible_turns:
            release = routing["workflow"]
            data.setdefault("workflows", {})[dispatch.turn] = {
                "id": routing["workflow_id"],
                "name": release["name"],
                "version": release["version"],
                "steps": len(release["steps"]),
            }
        if dispatch.coordination is None:
            continue
        if dispatch.coordination == WorkspaceCoordination.PENDING:
            active_turns.add(dispatch.turn)
        elif dispatch.coordination == WorkspaceCoordination.CANCELLED and (
            dispatch.turn in visible_turns or visible.intersection(routing.get("reused_run_ids", []))
        ):
            unfinished.add(dispatch.turn)
        followup = dispatch.followup
        if followup and (followup["requester_run_id"] not in visible or followup["target_agent_id"] not in usable_agents):
            followup = None
        summary = dispatch.summary
        if summary:
            sources = [item for item in summary["sources"] if item["run_id"] in allowed]
            missing = [item for item in summary["missing"] if item["run_id"] in allowed]
            summary = dict(
                answer=summary["answer"] if len(sources) == len(summary["sources"]) and len(missing) == len(summary["missing"]) else "",
                sources=sources,
                missing=missing,
                citations=[item for item in summary.get("citations", []) if item["run_id"] in allowed],
                rejected_citations=summary.get("rejected_citations", 0),
                followup_reason=summary.get("followup_reason") if followup else None,
            )
        data["coordination"][dispatch.turn] = dict(
            state=dispatch.coordination,
            summary=summary,
            followup=followup,
            message=dispatch.message,
            mode=dispatch.mode,
        )
        if routing.get("agent_catalog"):
            if catalog is None:
                catalog = await workspace_agent_catalog(db, owner_id)
            data["coordination"][dispatch.turn]["catalog"] = catalog

    resumed_parents = set(data["resumed_from"].values())
    if page_turns is not None:
        if unfinished:
            parent = WorkspaceDispatch.routing["resumed_from"].as_integer()
            resumed_parents.update(
                await db.scalars(
                    select(parent).where(WorkspaceDispatch.thread_id == thread.id, WorkspaceDispatch.turn < thread.version, parent.in_(unfinished)),
                ),
            )
        if preloaded is not None and preloaded.active_turn_loaded:
            active_turn = preloaded.active_turn
        else:
            active_turn = await _resolve_active_turn(db, thread.id, thread.version, owner_id)
        if active_turn is not None:
            active_turns.add(active_turn)

    data["resumed_from"] = {turn: parent for turn, parent in data["resumed_from"].items() if turn in visible_turns or turn in data["coordination"]}
    data["active_turn"] = max(active_turns, default=None)
    data["continuable_turns"] = sorted(unfinished - active_turns - resumed_parents, reverse=True)
    return data


async def resolve_visible_run_ids(db: AsyncSession, owner_id: int, run_ids: Iterable[str]) -> set[str]:
    """批量检查指定运行集合及各自前序交付是否仍对当前用户可见。"""
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return set()
    active_accessible_agents, _, _ = await _load_agent_access_snapshot(db, owner_id)
    resolver = await _resolve_workspace_visibility(db, owner_id, set(unique_ids), active_accessible_agents)
    return {run_id for run_id in unique_ids if resolver.is_run_visible(run_id)}


async def workspace_continuation_state(db: AsyncSession, thread: WorkspaceThread, owner_id: int) -> dict:
    """为「继续执行」路由判定加载最小活跃轮次、可续跑轮次和最近普通对话轮次。"""
    active_turn = await _resolve_active_turn(db, thread.id, thread.version, owner_id)
    if active_turn is not None:
        child_wait = (
            select(AgentRun.id)
            .join(AgentSession, AgentSession.id == AgentRun.session_id)
            .join(
                RunInterrupt,
                (RunInterrupt.run_id == AgentRun.id)
                & (RunInterrupt.state == InterruptState.PENDING)
                & (RunInterrupt.kind != InterruptKind.DELEGATION),
            )
            .where(
                AgentSession.workspace_thread_id == thread.id,
                AgentSession.workspace_turn == active_turn,
                AgentSession.owner_id == owner_id,
                AgentRun.state == RunState.INTERRUPTED,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        fallback_wait = (
            select(AgentRun.id)
            .join(WorkspaceDispatch, WorkspaceDispatch.fallback_run_id == AgentRun.id)
            .join(
                RunInterrupt,
                (RunInterrupt.run_id == AgentRun.id)
                & (RunInterrupt.state == InterruptState.PENDING)
                & (RunInterrupt.kind != InterruptKind.DELEGATION),
            )
            .where(
                WorkspaceDispatch.thread_id == thread.id,
                WorkspaceDispatch.turn == active_turn,
                AgentRun.owner_id == owner_id,
                AgentRun.state == RunState.INTERRUPTED,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        approvals = await db.scalar(select(child_wait.exists() | fallback_wait.exists()))
        return {
            "active_turn": active_turn,
            "active_has_approval": bool(approvals),
            "continuable_turns": [],
            "latest_completed_model_turn": 0,
        }

    active_accessible_agents, _, _ = await _load_agent_access_snapshot(db, owner_id)
    initial_runs: dict[str, _RunMeta] = {}
    turn_runs: dict[int, list[tuple[str, str]]] = {}
    if active_accessible_agents:
        member_rows = (
            await db.execute(
                select(
                    AgentSession.workspace_turn,
                    AgentRun.id,
                    AgentRun.owner_id,
                    AgentRun.agent_id,
                    AgentRun.session_id,
                    AgentRun.is_deleted,
                    AgentRun.workspace_predecessor_id,
                    AgentRun.workspace_source_ids,
                    AgentRun.state,
                )
                .join(AgentRun, AgentRun.session_id == AgentSession.id)
                .where(
                    AgentSession.workspace_thread_id == thread.id,
                    AgentSession.workspace_turn < thread.version,
                    AgentSession.owner_id == owner_id,
                    AgentSession.is_deleted == 0,
                    AgentRun.agent_id.in_(active_accessible_agents),
                    AgentRun.is_deleted == 0,
                ),
            )
        ).all()
        for row in member_rows:
            initial_runs[row.id] = _RunMeta(
                id=row.id,
                owner_id=row.owner_id,
                agent_id=row.agent_id,
                session_id=row.session_id,
                is_deleted=row.is_deleted,
                workspace_predecessor_id=row.workspace_predecessor_id,
                workspace_source_ids=tuple(row.workspace_source_ids or ()),
            )
            if row.workspace_turn is not None:
                turn_runs.setdefault(row.workspace_turn, []).append((row.id, row.state))

    fallback_rows = (
        await db.execute(
            select(WorkspaceDispatch.turn, AgentRun)
            .join(AgentRun, AgentRun.id == WorkspaceDispatch.fallback_run_id)
            .where(
                WorkspaceDispatch.thread_id == thread.id,
                WorkspaceDispatch.turn < thread.version,
                AgentRun.owner_id == owner_id,
                AgentRun.is_deleted == 0,
            ),
        )
    ).all()
    for dispatch_turn, run in fallback_rows:
        initial_runs[run.id] = _RunMeta(
            id=run.id,
            owner_id=run.owner_id,
            agent_id=run.agent_id,
            session_id=run.session_id,
            is_deleted=run.is_deleted,
            workspace_predecessor_id=run.workspace_predecessor_id,
            workspace_source_ids=tuple(run.workspace_source_ids or ()),
        )
        turn_runs.setdefault(dispatch_turn, []).append((run.id, run.state))

    dispatch_rows = (
        await db.execute(
            select(
                WorkspaceDispatch.turn,
                WorkspaceDispatch.coordination,
                WorkspaceDispatch.fallback_run_id,
                WorkspaceDispatch.routing["resumed_from"].as_integer().label("resumed_from"),
                WorkspaceDispatch.routing["reused_run_ids"].label("reused_run_ids"),
            ).where(
                WorkspaceDispatch.thread_id == thread.id,
                WorkspaceDispatch.turn < thread.version,
            ),
        )
    ).all()

    resolver = await _resolve_workspace_visibility(db, owner_id, set(initial_runs), active_accessible_agents, initial_runs=initial_runs)
    visible = {run_id for run_id in initial_runs if resolver.is_run_visible(run_id)}
    visible_turns = {turn for turn, items in turn_runs.items() if any(run_id in visible for run_id, _ in items)}
    unfinished = {
        turn
        for turn, items in turn_runs.items()
        if any(run_id in visible and state in TERMINAL_STATES and state != RunState.COMPLETED for run_id, state in items)
    }
    resumed_parents: set[int] = set()
    latest_completed_model_turn = 0
    for row in dispatch_rows:
        if row.resumed_from is not None:
            resumed_parents.add(row.resumed_from)
        if row.fallback_run_id and row.fallback_run_id in visible:
            if any(run_id == row.fallback_run_id and state == RunState.COMPLETED for run_id, state in turn_runs.get(row.turn, ())):
                latest_completed_model_turn = max(latest_completed_model_turn, row.turn)
        if row.coordination == WorkspaceCoordination.CANCELLED and (
            row.turn in visible_turns or visible.intersection(row.reused_run_ids or ())
        ):
            unfinished.add(row.turn)
    return {
        "active_turn": None,
        "active_has_approval": False,
        "continuable_turns": sorted(unfinished - resumed_parents, reverse=True),
        "latest_completed_model_turn": latest_completed_model_turn,
    }


async def workspace_thread_snapshot_page(
    db: AsyncSession,
    thread: WorkspaceThread,
    owner_id: int,
    *,
    limit: int | None,
    before_turn: int | None,
    cursor: str | None,
) -> dict:
    """分页恢复主对话投影；省略 limit 时默认只取最近 20 轮，无变化条件游标早退。"""
    upper = min(before_turn or thread.version, thread.version)
    page_limit = limit or 20
    all_turns = (
        select(WorkspaceDispatch.turn.label("turn"))
        .where(WorkspaceDispatch.thread_id == thread.id, WorkspaceDispatch.turn < thread.version)
        .union(
            select(AgentSession.workspace_turn).where(
                AgentSession.workspace_thread_id == thread.id,
                AgentSession.workspace_turn < thread.version,
                AgentSession.owner_id == owner_id,
                AgentSession.is_deleted == 0,
            ),
        )
        .subquery()
    )
    all_ordered = list(await db.scalars(select(all_turns.c.turn).order_by(all_turns.c.turn.asc())))
    ordinal_by_turn = {turn_key: index for index, turn_key in enumerate(all_ordered, start=1)}
    eligible = [turn_key for turn_key in all_ordered if turn_key < upper]
    descending = list(reversed(eligible))
    page_turns = descending[:page_limit]
    next_before = descending[page_limit - 1] if len(descending) > page_limit else None
    current_cursor, preloaded = await _compute_poll_fingerprint(
        db,
        thread,
        owner_id,
        page_turns=page_turns,
        before_turn=before_turn,
        next_before=next_before,
    )
    if current_cursor == cursor:
        return {"cursor": current_cursor, "unchanged": True}
    data = await workspace_snapshot(db, thread, owner_id, page_turns=page_turns, preloaded=preloaded)
    relevant_turns = set(page_turns) | set(data["resumed_from"].values())
    data["turn_indexes"] = {turn_key: ordinal_by_turn[turn_key] for turn_key in sorted(relevant_turns) if turn_key in ordinal_by_turn}
    data["event_seq"] = int(thread.event_seq or 0)
    data["next_before"] = next_before
    data["before_turn"] = before_turn
    data["page_turns"] = page_turns
    data["cursor"] = current_cursor
    return data
