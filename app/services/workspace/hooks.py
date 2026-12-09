from datetime import datetime

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.run import InterruptKind, InterruptState, RunRuntimeFailureReason, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch
from app.services.runs.hooks import (
    register_interrupt_persisted_listener,
    register_run_access_guard,
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
)
from app.services.runs.lifecycle import TERMINAL_STATES, RunConflictError, cancel_queued_run, request_cancel
from app.services.workspace.access import can_read_workspace_sources, workspace_origin, workspace_run_visible
from app.services.workspace.handoff import workspace_answer
from app.services.workspace.orchestrator import workspace_runs
from app.services.workspace.stream import record_workspace_event
from app.services.workspace.tool_sources import register_workspace_tool_sources

WORKSPACE_HOOK_NAME = "workspace"
WORKSPACE_PARALLEL_LIMIT = 2
WORKSPACE_SLOT_STATES = (RunState.RUNNING, RunState.CANCEL_REQUESTED)


async def guard_workspace_claim_slot(db: AsyncSession, run: AgentRun) -> None:
    if run.session_id is None:
        return
    session = await db.get(AgentSession, run.session_id)
    if session is None or session.workspace_thread_id is None or session.workspace_turn is None:
        return
    conditions = (WorkspaceDispatch.thread_id == session.workspace_thread_id, WorkspaceDispatch.turn == session.workspace_turn)
    dispatch = await db.get(WorkspaceDispatch, (session.workspace_thread_id, session.workspace_turn))
    if dispatch is None or dispatch.coordination is None:
        return
    locked = await db.execute(
        update(WorkspaceDispatch)
        .where(*conditions, WorkspaceDispatch.coordination == WorkspaceCoordination.PENDING)
        .values(coordination=WorkspaceCoordination.PENDING),
    )
    if not locked.rowcount:
        raise RunConflictError("协作轮次已停止")
    siblings = select(AgentSession.id).where(
        AgentSession.workspace_thread_id == session.workspace_thread_id,
        AgentSession.workspace_turn == session.workspace_turn,
        AgentSession.owner_id == run.owner_id,
    )
    occupied = await db.scalars(
        select(AgentRun.id)
        .where(AgentRun.session_id.in_(siblings), AgentRun.state.in_(WORKSPACE_SLOT_STATES))
        .limit(WORKSPACE_PARALLEL_LIMIT)
        .with_for_update(),
    )
    if len(occupied.all()) >= WORKSPACE_PARALLEL_LIMIT:
        raise RunConflictError("工作区协作执行槽已满")


async def _collect_member_outcomes(
    db: AsyncSession,
    dispatch: WorkspaceDispatch,
    owner_id: int,
    runs: list[AgentRun],
) -> tuple[list[dict], list[dict]]:
    sources: list[dict] = []
    missing: list[dict] = []
    for item_run in runs:
        if item_run.id == dispatch.fallback_run_id or not await workspace_run_visible(db, item_run):
            continue
        session = await db.get(AgentSession, item_run.session_id) if item_run.session_id else None
        agent = await db.get(AgentConfig, item_run.agent_id) if item_run.agent_id else None
        origin = await workspace_origin(db, item_run)
        entry = {
            "run_id": item_run.id,
            "agent_id": item_run.agent_id,
            "kind": "member",
            "turn": origin[1] if origin else dispatch.turn,
            "name": agent.name if agent else "成员",
            "task": session.title if session else "",
            "state": item_run.state,
        }
        answer = await workspace_answer(db, item_run) if item_run.state == RunState.COMPLETED else ""
        if answer:
            sources.append(entry)
        else:
            missing.append(entry)
    return sources, missing


async def _resolve_ready_delegation(db: AsyncSession, dispatch: WorkspaceDispatch, now: datetime) -> bool:
    if dispatch.fallback_run_id is None or dispatch.coordination != WorkspaceCoordination.PENDING:
        return False
    lead_run = await db.get(AgentRun, dispatch.fallback_run_id)
    if lead_run is None or lead_run.state != RunState.INTERRUPTED or not lead_run.checkpoint_id:
        return False
    interrupt_row = await db.scalar(
        select(RunInterrupt).where(
            RunInterrupt.run_id == lead_run.id,
            RunInterrupt.checkpoint_id == lead_run.checkpoint_id,
            RunInterrupt.kind == InterruptKind.DELEGATION,
            RunInterrupt.state == InterruptState.PENDING,
        )
    )
    if interrupt_row is None:
        return False
    child_ids = list((interrupt_row.payload or {}).get("child_run_ids") or ())
    if not child_ids:
        return False
    children = {item.id: item for item in await db.scalars(select(AgentRun).where(AgentRun.id.in_(child_ids)))}
    if len(children) != len(child_ids) or any(children[cid].state not in TERMINAL_STATES for cid in child_ids):
        return False

    results: list[dict] = []
    for cid in child_ids:
        child = children[cid]
        visible = await workspace_run_visible(db, child)
        agent = await db.get(AgentConfig, child.agent_id) if child.agent_id is not None else None
        session = await db.get(AgentSession, child.session_id) if child.session_id is not None else None
        answer = await workspace_answer(db, child) if (visible and child.state == RunState.COMPLETED) else ""
        artifact_rows = (
            list(
                await db.scalars(
                    select(Artifact)
                    .where(
                        Artifact.run_id == child.id,
                        Artifact.source == ArtifactOrigin.GENERATED,
                        Artifact.state == ArtifactState.READY,
                        Artifact.is_deleted == 0,
                    )
                    .order_by(Artifact.create_time, Artifact.id)
                )
            )
            if visible
            else []
        )
        results.append(
            {
                "run_id": child.id,
                "agent_id": child.agent_id,
                "agent_name": agent.name if agent else f"Agent #{child.agent_id}",
                "task": session.title if session else "",
                "state": child.state,
                "failure_code": child.failure_code,
                "answer": answer[:12000],
                "artifacts": [
                    {"artifact_id": art.id, "filename": art.filename, "media_type": art.media_type}
                    for art in artifact_rows
                ],
            }
        )
    updated = await db.execute(
        update(RunInterrupt)
        .where(RunInterrupt.id == interrupt_row.id, RunInterrupt.state == InterruptState.PENDING)
        .values(state=InterruptState.RESOLVED, resolution={"results": results}, resolved_at=now)
        .execution_options(synchronize_session=False)
    )
    if updated.rowcount != 1:
        return False
    await db.refresh(interrupt_row)
    await record_workspace_event(
        db,
        dispatch.thread_id,
        "delegation_resolved",
        turn=dispatch.turn,
        payload={"run_id": lead_run.id, "child_run_ids": child_ids},
    )
    return True


async def on_workspace_interrupt_persisted(db: AsyncSession, interrupt: RunInterrupt) -> None:
    if interrupt.kind != InterruptKind.DELEGATION or interrupt.state != InterruptState.PENDING:
        return
    payload = interrupt.payload or {}
    thread_id = payload.get("thread_id")
    turn = payload.get("turn")
    if not isinstance(thread_id, str) or type(turn) is not int:
        return
    dispatch = await db.get(WorkspaceDispatch, (thread_id, turn))
    if dispatch is None:
        return
    await _resolve_ready_delegation(db, dispatch, shanghai_now(naive=True))


async def on_workspace_run_state_changed(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    identity = await workspace_origin(db, run)
    if identity is not None:
        await record_workspace_event(
            db,
            identity[0],
            "run_state",
            turn=identity[1],
            payload={"run_id": run.id, "state": state, "failure_code": run.failure_code},
        )
    if run.workspace_step is not None and state in TERMINAL_STATES and state != RunState.COMPLETED:
        next_step = await db.scalar(
            select(AgentRun)
            .where(AgentRun.workspace_predecessor_id == run.id, AgentRun.owner_id == run.owner_id, AgentRun.state == RunState.QUEUED)
            .with_for_update(),
        )
        if next_step is not None:
            await cancel_queued_run(db, next_step, now=now, failure_code=RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED)
    if identity is None or state not in TERMINAL_STATES:
        return
    dispatch = await db.get(WorkspaceDispatch, identity)
    if dispatch is None or dispatch.coordination != WorkspaceCoordination.PENDING:
        return
    if dispatch.fallback_run_id == run.id:
        if state == RunState.CANCELLED:
            dispatch.coordination = WorkspaceCoordination.CANCELLED
            dispatch.lease_token = None
            dispatch.lease_until = None
            for sibling in await workspace_runs(db, identity[0], run.owner_id, identity[1]):
                if sibling.id != run.id and sibling.state not in TERMINAL_STATES:
                    await request_cancel(db, sibling.id, run.owner_id)
            return
        runs = await workspace_runs(db, identity[0], run.owner_id, identity[1])
        routing = dispatch.routing or {}
        historical_ids = dict.fromkeys([*routing.get("source_run_ids", []), *routing.get("reused_run_ids", [])])
        historical = [await db.get(AgentRun, run_id) for run_id in historical_ids]
        historical = [item for item in historical if item is not None and item.owner_id == run.owner_id]
        sources, missing = await _collect_member_outcomes(db, dispatch, run.owner_id, [*historical, *runs])
        lead_answer = await workspace_answer(db, run) if state == RunState.COMPLETED else ""
        dispatch.coordination = WorkspaceCoordination.COMPLETED
        dispatch.lease_token = None
        dispatch.lease_until = None
        dispatch.summary = {
            "answer": lead_answer,
            "sources": sources,
            "missing": missing,
            "citations": [],
            "rejected_citations": 0,
        }
        await record_workspace_event(db, identity[0], "coordination_completed", turn=identity[1])
        return

    if dispatch.fallback_run_id is not None:
        await _resolve_ready_delegation(db, dispatch, now)
        return

    runs = await workspace_runs(db, identity[0], run.owner_id, identity[1])
    if runs and all(item.state in TERMINAL_STATES for item in runs):
        routing = dispatch.routing or {}
        historical_ids = dict.fromkeys([*routing.get("source_run_ids", []), *routing.get("reused_run_ids", [])])
        historical = [await db.get(AgentRun, run_id) for run_id in historical_ids]
        historical = [item for item in historical if item is not None and item.owner_id == run.owner_id]
        sources, missing = await _collect_member_outcomes(db, dispatch, run.owner_id, [*historical, *runs])
        dispatch.coordination = WorkspaceCoordination.COMPLETED
        dispatch.lease_token = None
        dispatch.lease_until = None
        dispatch.summary = {
            "answer": "",
            "sources": sources,
            "missing": missing,
            "citations": [],
            "rejected_citations": 0,
        }
        await record_workspace_event(db, identity[0], "coordination_completed", turn=identity[1])


def workspace_dispatch_blocked_predicate() -> ColumnElement[bool]:
    active_run = aliased(AgentRun)
    sibling = aliased(AgentSession)
    occupied = (
        select(func.count())
        .select_from(sibling)
        .join(active_run, active_run.session_id == sibling.id)
        .where(
            sibling.workspace_thread_id == AgentSession.workspace_thread_id,
            sibling.workspace_turn == AgentSession.workspace_turn,
            sibling.owner_id == AgentSession.owner_id,
            active_run.state.in_(WORKSPACE_SLOT_STATES),
        )
        .correlate(AgentSession)
        .scalar_subquery()
    )
    return (
        select(AgentSession.id)
        .join(
            WorkspaceDispatch,
            and_(
                WorkspaceDispatch.thread_id == AgentSession.workspace_thread_id,
                WorkspaceDispatch.turn == AgentSession.workspace_turn,
            ),
        )
        .where(
            AgentSession.id == AgentRun.session_id,
            WorkspaceDispatch.coordination.is_not(None),
            or_(WorkspaceDispatch.coordination != WorkspaceCoordination.PENDING, occupied >= WORKSPACE_PARALLEL_LIMIT),
        )
        .exists()
    )


async def guard_workspace_read_access(db: AsyncSession, run: AgentRun, _actor_id: int) -> bool:
    return await can_read_workspace_sources(db, run)


def register_workspace_run_hooks() -> None:
    register_run_claim_guard(WORKSPACE_HOOK_NAME, guard_workspace_claim_slot)
    register_run_state_listener(WORKSPACE_HOOK_NAME, on_workspace_run_state_changed)
    register_run_dispatch_filter(WORKSPACE_HOOK_NAME, workspace_dispatch_blocked_predicate)
    register_interrupt_persisted_listener(WORKSPACE_HOOK_NAME, on_workspace_interrupt_persisted)
    register_run_access_guard(WORKSPACE_HOOK_NAME, guard_workspace_read_access)
    register_workspace_tool_sources()
