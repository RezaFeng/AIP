# -*- coding: utf-8 -*-
"""多 Agent 编排对话轻量只读投影与分页快照。

基于 AgentRun 一等编排字段单表索引查询与独立单调 turn_seq，消灭双路径 UNION、全历史轮次扫描与 6 SQL 指纹。
"""

from hashlib import sha256
import json

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.enums.orchestration import OrchestrationCoordination
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.models.agent import AgentConfig
from app.models.orchestration import OrchestrationEvent, OrchestrationThread, OrchestrationTurn
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt
from app.services.orchestration.lineage import (
    RunLineageMeta,
    accessible_agent_ids,
    build_visibility_resolver,
    load_accessible_agent_ids,
)
from app.services.runs.lifecycle import TERMINAL_STATES


def thread_header(thread: OrchestrationThread) -> dict:
    return {
        "id": thread.id,
        "title": thread.title,
        "version": thread.version,
        "turn_seq": thread.turn_seq,
        "archived": thread.archived,
        "model_id": thread.model_id,
    }


async def orchestration_agent_catalog(db: AsyncSession, owner_id: int, *, enabled_only: bool = False) -> list[dict]:
    conditions = [AgentConfig.id.in_(accessible_agent_ids(owner_id))]
    if enabled_only:
        conditions.append(AgentConfig.enabled.is_(True))
    rows = await db.execute(
        select(AgentConfig.id, AgentConfig.name, AgentConfig.description, AgentConfig.workspace_aliases, AgentConfig.enabled)
        .where(*conditions)
        .order_by(AgentConfig.name, AgentConfig.id),
    )
    return [dict(row) for row in rows.mappings()]


async def resolve_active_turn(db: AsyncSession, thread_id: str, owner_id: int) -> int | None:
    active_run_turn = await db.scalar(
        select(func.max(AgentRun.turn_seq)).where(
            AgentRun.orchestration_thread_id == thread_id,
            AgentRun.owner_id == owner_id,
            AgentRun.is_deleted == 0,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
    )
    active_coord_turn = await db.scalar(
        select(func.max(OrchestrationTurn.turn)).where(
            OrchestrationTurn.thread_id == thread_id,
            OrchestrationTurn.coordination == OrchestrationCoordination.PENDING,
        )
    )
    if active_run_turn is None:
        return active_coord_turn
    if active_coord_turn is None:
        return active_run_turn
    return max(active_run_turn, active_coord_turn)


async def _compute_lightweight_cursor(
    db: AsyncSession,
    thread: OrchestrationThread,
    owner_id: int,
    *,
    page_turns: list[int],
    before_turn: int | None,
    next_before: int | None,
    latest_event_id: int,
    accessible_agents: set[int],
) -> str:
    run_sig: list[tuple] = []
    turn_sig: list[tuple] = []
    if page_turns:
        rows = (
            await db.execute(
                select(AgentRun.id, AgentRun.state, AgentRun.version, AgentRun.is_deleted, AgentRun.failure_code)
                .where(
                    AgentRun.orchestration_thread_id == thread.id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.turn_seq.in_(page_turns),
                )
                .order_by(AgentRun.turn_seq, AgentRun.id)
            )
        ).all()
        run_sig = [tuple(row) for row in rows]
        turn_rows = (
            await db.execute(
                select(OrchestrationTurn.turn, OrchestrationTurn.coordination, OrchestrationTurn.summary.is_not(None))
                .where(OrchestrationTurn.thread_id == thread.id, OrchestrationTurn.turn.in_(page_turns))
                .order_by(OrchestrationTurn.turn)
            )
        ).all()
        turn_sig = [tuple(row) for row in turn_rows]
    agent_sig = (
        [
            tuple(row)
            for row in (
                await db.execute(
                    select(AgentConfig.id, AgentConfig.name, AgentConfig.version)
                    .where(AgentConfig.id.in_(accessible_agents))
                    .order_by(AgentConfig.id)
                )
            ).all()
        ]
        if accessible_agents
        else []
    )
    payload = {
        "v": thread.version,
        "t": thread.turn_seq,
        "a": thread.archived,
        "m": thread.model_id,
        "e": latest_event_id,
        "b": before_turn,
        "n": next_before,
        "p": page_turns,
        "ag": agent_sig,
        "tn": turn_sig,
        "r": run_sig,
    }
    return sha256(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def _run_kind(run_agent_id: int | None, parent_run_id: str | None) -> str:
    if run_agent_id is not None:
        return "member"
    if parent_run_id is not None:
        return "subagent"
    return "lead"


async def orchestration_snapshot(
    db: AsyncSession,
    thread: OrchestrationThread,
    owner_id: int,
    *,
    page_turns: list[int] | None = None,
    accessible_agents: set[int] | None = None,
) -> dict:
    active_agents = accessible_agents if accessible_agents is not None else await load_accessible_agent_ids(db, owner_id)
    data = thread_header(thread)
    turn_rows: list[OrchestrationTurn] = []
    run_entries: list[dict] = []
    initial_runs: dict[str, RunLineageMeta] = {}

    if page_turns != []:
        turn_query = select(OrchestrationTurn).where(OrchestrationTurn.thread_id == thread.id).order_by(OrchestrationTurn.turn)
        if page_turns is not None:
            turn_query = turn_query.where(OrchestrationTurn.turn.in_(page_turns))
        turn_rows = list((await db.scalars(turn_query)).all())
        turn_by_seq = {row.turn: row for row in turn_rows}

        predecessor = aliased(AgentRun)
        run_query = (
            select(
                AgentRun.id.label("run_id"),
                AgentRun.owner_id.label("_owner_id"),
                AgentRun.agent_id,
                AgentRun.orchestration_thread_id.label("_thread_id"),
                AgentRun.turn_seq.label("turn"),
                AgentRun.parent_run_id,
                AgentRun.display_name,
                AgentRun.state,
                AgentRun.model_id,
                AgentRun.step_index.label("step"),
                AgentRun.failure_code,
                AgentRun.is_deleted.label("_is_deleted"),
                AgentRun.predecessor_run_id.label("_predecessor_id"),
                AgentRun.source_run_ids.label("_source_ids"),
                (AgentRun.predecessor_run_id.is_not(None) & (predecessor.state != RunState.COMPLETED)).label("waiting_for_predecessor"),
                AgentConfig.name.label("agent_name"),
                ModelCatalog.display_name.label("model_name"),
            )
            .outerjoin(predecessor, predecessor.id == AgentRun.predecessor_run_id)
            .outerjoin(AgentConfig, AgentConfig.id == AgentRun.agent_id)
            .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
            .where(
                AgentRun.orchestration_thread_id == thread.id,
                AgentRun.owner_id == owner_id,
                AgentRun.is_deleted == 0,
            )
            .order_by(AgentRun.turn_seq, func.coalesce(AgentRun.step_index, 0), AgentRun.create_time, AgentRun.id)
        )
        if page_turns is not None:
            run_query = run_query.where(AgentRun.turn_seq.in_(page_turns))
        for m in (await db.execute(run_query)).mappings():
            rid = m["run_id"]
            turn_seq = m["turn"]
            turn_meta = turn_by_seq.get(turn_seq)
            initial_runs[rid] = RunLineageMeta(
                id=rid,
                owner_id=m["_owner_id"],
                agent_id=m["agent_id"],
                orchestration_thread_id=m["_thread_id"],
                turn_seq=turn_seq,
                parent_run_id=m["parent_run_id"],
                is_deleted=m["_is_deleted"],
                predecessor_run_id=m["_predecessor_id"],
                source_run_ids=tuple(m["_source_ids"] or ()),
            )
            kind = _run_kind(m["agent_id"], m["parent_run_id"])
            if kind == "member":
                resolved_name = m["agent_name"] or f"Agent #{m['agent_id']}"
                resolved_title = m["display_name"] or (turn_meta.message[:128] if turn_meta else resolved_name)
            elif kind == "subagent":
                resolved_name = m["display_name"] or "临时子代理"
                assignments = (turn_meta.routing or {}).get("assignments") or () if turn_meta else ()
                matched_assign = next((a for a in assignments if isinstance(a, dict) and a.get("run_id") == rid), None)
                resolved_title = (matched_assign.get("task") if matched_assign else None) or resolved_name
            else:
                resolved_name = m["model_name"] or (f"模型 #{m['model_id']}" if m["model_id"] else "主控编排")
                resolved_title = turn_meta.message[:128] if turn_meta else resolved_name
            run_entries.append(
                {
                    "turn": turn_seq,
                    "title": resolved_title,
                    "mode": turn_meta.mode if turn_meta else None,
                    "message": turn_meta.message if turn_meta else None,
                    "kind": kind,
                    "parent_run_id": m["parent_run_id"],
                    "display_name": m["display_name"],
                    "agent_id": m["agent_id"],
                    "name": resolved_name,
                    "run_id": rid,
                    "state": m["state"],
                    "model_id": m["model_id"],
                    "step": m["step"],
                    "waiting_for_predecessor": bool(m["waiting_for_predecessor"]),
                    "failure_code": m["failure_code"],
                }
            )

    seed_ids = set(initial_runs)
    external_refs: dict[str, int] = {}
    if page_turns is not None:
        page_set = set(page_turns)
        for t_row in turn_rows:
            summary = t_row.summary
            if not summary:
                continue
            for item in [*summary.get("sources", []), *summary.get("missing", [])]:
                rid = item["run_id"]
                if rid not in initial_runs and item.get("turn") not in page_set:
                    seed_ids.add(rid)
                    external_refs[rid] = item["turn"]

    resolver = await build_visibility_resolver(
        db,
        owner_id,
        seed_ids,
        active_accessible_agents=active_agents,
        initial_runs=initial_runs,
    )
    visible_runs = [row for row in run_entries if resolver.is_run_visible(row["run_id"])]

    interrupted_ids = [row["run_id"] for row in visible_runs if row["state"] == RunState.INTERRUPTED]
    interrupt_kinds: dict[str, str] = {}
    if interrupted_ids:
        intr_rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            )
        ).all()
        for rid, kind in intr_rows:
            interrupt_kinds.setdefault(rid, kind)
    for row in visible_runs:
        row["interrupt_kind"] = interrupt_kinds.get(row["run_id"])

    visible_runs.sort(key=lambda r: (r["turn"] or 0, 0 if r["kind"] == "lead" else 1, r.get("step") or 0))
    data["turns"] = visible_runs
    data["coordination"] = {}
    data["uncovered"] = {}
    data["resumed_from"] = {}
    data["routing_reasons"] = {}

    visible_id_set = {row["run_id"] for row in visible_runs}
    visible_turns = {row["turn"] for row in visible_runs}
    active_turns = {row["turn"] for row in visible_runs if row["state"] not in TERMINAL_STATES}
    unfinished = {row["turn"] for row in visible_runs if row["state"] in TERMINAL_STATES and row["state"] != RunState.COMPLETED}
    external_allowed = {
        rid for rid, ref_turn in external_refs.items() if rid not in visible_id_set and resolver.is_thread_run_visible(rid, thread.id, ref_turn)
    }
    allowed_summary_ids = visible_id_set | external_allowed
    catalog = None

    for t_row in turn_rows:
        routing = t_row.routing or {}
        if routing.get("resumed_from") is not None:
            data["resumed_from"][t_row.turn] = routing["resumed_from"]
        if routing.get("reason_type") and (t_row.turn in visible_turns or t_row.lead_run_id is not None or t_row.coordination is not None):
            data["routing_reasons"][t_row.turn] = {
                "type": routing["reason_type"],
                "reason": routing.get("reason") or "",
            }
        if routing.get("missing") and t_row.turn in visible_turns:
            data["uncovered"][t_row.turn] = routing["missing"]
        if routing.get("workflow") and not routing.get("resumed_from") and t_row.turn in visible_turns:
            release = routing["workflow"]
            data.setdefault("workflows", {})[t_row.turn] = {
                "id": routing["workflow_id"],
                "name": release["name"],
                "version": release["version"],
                "steps": len(release["steps"]),
            }
        if t_row.coordination is None:
            continue
        if t_row.coordination == OrchestrationCoordination.PENDING:
            active_turns.add(t_row.turn)
        elif t_row.coordination == OrchestrationCoordination.CANCELLED and (
            t_row.turn in visible_turns or visible_id_set.intersection(routing.get("reused_run_ids", []))
        ):
            unfinished.add(t_row.turn)
        summary = t_row.summary
        if summary:
            sources = [item for item in summary.get("sources", []) if item["run_id"] in allowed_summary_ids]
            missing = [item for item in summary.get("missing", []) if item["run_id"] in allowed_summary_ids]
            summary = {
                "answer": summary.get("answer", "")
                if len(sources) == len(summary.get("sources", [])) and len(missing) == len(summary.get("missing", []))
                else "",
                "sources": sources,
                "missing": missing,
            }
        data["coordination"][t_row.turn] = {
            "state": t_row.coordination,
            "summary": summary,
            "message": t_row.message,
            "mode": t_row.mode,
        }
        if routing.get("agent_catalog"):
            if catalog is None:
                catalog = await orchestration_agent_catalog(db, owner_id)
            data["coordination"][t_row.turn]["catalog"] = catalog

    resumed_parents = set(data["resumed_from"].values())
    if page_turns is not None:
        if unfinished:
            parent_expr = OrchestrationTurn.routing["resumed_from"].as_integer()
            resumed_parents.update(
                await db.scalars(
                    select(parent_expr).where(OrchestrationTurn.thread_id == thread.id, parent_expr.in_(unfinished))
                )
            )
        active_turn = await resolve_active_turn(db, thread.id, owner_id)
        if active_turn is not None:
            active_turns.add(active_turn)

    data["resumed_from"] = {t: p for t, p in data["resumed_from"].items() if t in visible_turns or t in data["coordination"]}
    data["active_turn"] = max(active_turns, default=None)
    data["continuable_turns"] = sorted(unfinished - active_turns - resumed_parents, reverse=True)
    return data


async def continuation_state(db: AsyncSession, thread: OrchestrationThread, owner_id: int) -> dict:
    """为「继续执行」路由加载最小活跃轮次与最近可续跑轮次（有界查询，不扫全历史）。"""
    active_turn = await resolve_active_turn(db, thread.id, owner_id)
    if active_turn is not None:
        has_approval = await db.scalar(
            select(AgentRun.id)
            .join(
                RunInterrupt,
                (RunInterrupt.run_id == AgentRun.id)
                & (RunInterrupt.state == InterruptState.PENDING)
                & (RunInterrupt.kind != InterruptKind.DELEGATION),
            )
            .where(
                AgentRun.orchestration_thread_id == thread.id,
                AgentRun.turn_seq == active_turn,
                AgentRun.owner_id == owner_id,
                AgentRun.state == RunState.INTERRUPTED,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        return {
            "active_turn": active_turn,
            "active_has_approval": has_approval is not None,
            "continuable_turns": [],
            "latest_completed_lead_turn": 0,
        }

    recent_turns = list(
        await db.scalars(
            select(OrchestrationTurn)
            .where(OrchestrationTurn.thread_id == thread.id)
            .order_by(OrchestrationTurn.turn.desc())
            .limit(50)
        )
    )
    if not recent_turns:
        return {
            "active_turn": None,
            "active_has_approval": False,
            "continuable_turns": [],
            "latest_completed_lead_turn": 0,
        }
    turn_nums = [row.turn for row in recent_turns]
    runs = list(
        await db.scalars(
            select(AgentRun).where(
                AgentRun.orchestration_thread_id == thread.id,
                AgentRun.owner_id == owner_id,
                AgentRun.is_deleted == 0,
                AgentRun.turn_seq.in_(turn_nums),
            )
        )
    )
    initial_runs = {
        r.id: RunLineageMeta(
            id=r.id,
            owner_id=r.owner_id,
            agent_id=r.agent_id,
            orchestration_thread_id=r.orchestration_thread_id,
            turn_seq=r.turn_seq,
            parent_run_id=r.parent_run_id,
            is_deleted=r.is_deleted,
            predecessor_run_id=r.predecessor_run_id,
            source_run_ids=tuple(r.source_run_ids or ()),
        )
        for r in runs
    }
    resolver = await build_visibility_resolver(db, owner_id, set(initial_runs), initial_runs=initial_runs)
    visible = {rid for rid in initial_runs if resolver.is_run_visible(rid)}
    turn_runs: dict[int, list[AgentRun]] = {}
    for r in runs:
        if r.id in visible and r.turn_seq is not None:
            turn_runs.setdefault(r.turn_seq, []).append(r)

    unfinished: set[int] = set()
    resumed_parents: set[int] = set()
    latest_completed_lead_turn = 0
    for t_row in recent_turns:
        routing = t_row.routing or {}
        if routing.get("resumed_from") is not None:
            resumed_parents.add(int(routing["resumed_from"]))
        t_runs = turn_runs.get(t_row.turn, [])
        if any(r.state in TERMINAL_STATES and r.state != RunState.COMPLETED for r in t_runs):
            unfinished.add(t_row.turn)
        if t_row.lead_run_id and any(r.id == t_row.lead_run_id and r.state == RunState.COMPLETED for r in t_runs):
            latest_completed_lead_turn = max(latest_completed_lead_turn, t_row.turn)
        if t_row.coordination == OrchestrationCoordination.CANCELLED and (
            bool(t_runs) or visible.intersection(routing.get("reused_run_ids", []))
        ):
            unfinished.add(t_row.turn)

    return {
        "active_turn": None,
        "active_has_approval": False,
        "continuable_turns": sorted(unfinished - resumed_parents, reverse=True),
        "latest_completed_lead_turn": latest_completed_lead_turn,
    }


async def thread_snapshot_page(
    db: AsyncSession,
    thread: OrchestrationThread,
    owner_id: int,
    *,
    limit: int | None,
    before_turn: int | None,
    cursor: str | None,
) -> dict:
    """按独立单调 turn_seq 分页恢复主对话投影；无变化时轻量 O(1) 游标早退。"""
    page_limit = limit or 20
    turn_q = select(OrchestrationTurn.turn).where(OrchestrationTurn.thread_id == thread.id)
    if before_turn is not None:
        turn_q = turn_q.where(OrchestrationTurn.turn < before_turn)
    fetched_turns = list(await db.scalars(turn_q.order_by(OrchestrationTurn.turn.desc()).limit(page_limit + 1)))
    has_more = len(fetched_turns) > page_limit
    page_turns = fetched_turns[:page_limit]
    next_before = page_turns[-1] if has_more and page_turns else None

    latest_event_id = int(
        await db.scalar(select(func.max(OrchestrationEvent.id)).where(OrchestrationEvent.thread_id == thread.id)) or 0
    )
    accessible_agents = await load_accessible_agent_ids(db, owner_id)
    current_cursor = await _compute_lightweight_cursor(
        db,
        thread,
        owner_id,
        page_turns=page_turns,
        before_turn=before_turn,
        next_before=next_before,
        latest_event_id=latest_event_id,
        accessible_agents=accessible_agents,
    )
    if current_cursor == cursor:
        return {"cursor": current_cursor, "unchanged": True}

    data = await orchestration_snapshot(
        db,
        thread,
        owner_id,
        page_turns=page_turns,
        accessible_agents=accessible_agents,
    )
    relevant_turns = set(page_turns) | set(data["resumed_from"].values())
    data["turn_indexes"] = {turn_key: turn_key for turn_key in sorted(relevant_turns)}
    data["event_seq"] = latest_event_id
    data["next_before"] = next_before
    data["before_turn"] = before_turn
    data["page_turns"] = page_turns
    data["cursor"] = current_cursor
    return data
