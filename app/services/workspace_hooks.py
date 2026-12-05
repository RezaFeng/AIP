# -*- coding: utf-8 -*-
"""将工作区整轮预算、协作并发槽和步骤失败级联接入 Run 生命周期钩子。"""

from datetime import datetime

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement

from app.core.enums.run import RunRuntimeFailureReason, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.models.agent_run import AgentRun
from app.models.agent_session import AgentSession
from app.models.model_catalog import ModelCatalog
from app.models.workspace_thread import WorkspaceDispatch
from app.services.run_hooks import (
    register_model_call_guard,
    register_model_call_settler,
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
)
from app.services.run_manager import ModelCallBudgetExceeded, RunConflictError, TERMINAL_STATES, cancel_queued_run
from app.services.workspace_budget import (
    WorkspaceBudgetExceeded,
    finalize_run_workspace_reservations,
    reserve_workspace_model,
    settle_workspace_model,
)
from app.services.workspace_handoff import workspace_origin
from app.services.workspace_stream import record_workspace_event

WORKSPACE_HOOK_NAME = "workspace"
WORKSPACE_PARALLEL_LIMIT = 2
WORKSPACE_SLOT_STATES = (RunState.RUNNING, RunState.CANCEL_REQUESTED)


async def guard_workspace_model_call(
    db: AsyncSession,
    run: AgentRun,
    *,
    estimated_input_tokens: int | None = None,
) -> None:
    """成员或普通对话发起模型请求前预留所属工作区轮次的估算额度。"""
    identity = await workspace_origin(db, run)
    if identity is None:
        return
    model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
    try:
        await reserve_workspace_model(
            db,
            identity,
            model,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=run.agent_max_output_tokens,
            run_id=run.id,
            reservation_id=f"run:{run.id}:{run.model_call_count}",
            call_scope="member",
        )
    except WorkspaceBudgetExceeded as exc:
        raise ModelCallBudgetExceeded(str(exc)) from exc


async def settle_workspace_model_call(
    db: AsyncSession,
    run: AgentRun,
    *,
    total_tokens: int | None,
    input_tokens: int | None,
    output_tokens: int | None,
) -> None:
    """成员或普通对话模型返回后按上游实际用量结算当前工作区预算预留。"""
    if await workspace_origin(db, run) is None:
        return
    model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
    await settle_workspace_model(
        db,
        f"run:{run.id}:{run.model_call_count}",
        model,
        total_tokens=total_tokens,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
    )


async def guard_workspace_claim_slot(db: AsyncSession, run: AgentRun) -> None:
    """串行占用主轮次并核对工作区成员协作并发槽，审批等待期间归还槽位。"""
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


async def on_workspace_run_state_changed(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    """运行状态变化时写工作区领域事件、终态收敛预算流水，并在顺序步骤失败时级联取消后继步骤。"""
    identity = await workspace_origin(db, run)
    if identity is not None:
        await record_workspace_event(
            db,
            identity[0],
            "run_state",
            turn=identity[1],
            payload={"run_id": run.id, "state": state, "failure_code": run.failure_code},
        )
    if state in TERMINAL_STATES:
        await finalize_run_workspace_reservations(db, run.id)
    if run.workspace_step is None or state not in TERMINAL_STATES or state == RunState.COMPLETED:
        return
    next_step = await db.scalar(
        select(AgentRun)
        .where(AgentRun.workspace_predecessor_id == run.id, AgentRun.owner_id == run.owner_id, AgentRun.state == RunState.QUEUED)
        .with_for_update(),
    )
    if next_step is not None:
        await cancel_queued_run(db, next_step, now=now, failure_code=RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED)


def workspace_dispatch_blocked_predicate() -> ColumnElement[bool]:
    """构造工作区协作停止或并发槽已满的 SQL 排除谓词。"""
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


def register_workspace_run_hooks() -> None:
    """幂等注册工作区相关的 Run 生命周期及调度扩展钩子。"""
    register_model_call_guard(WORKSPACE_HOOK_NAME, guard_workspace_model_call)
    register_model_call_settler(WORKSPACE_HOOK_NAME, settle_workspace_model_call)
    register_run_claim_guard(WORKSPACE_HOOK_NAME, guard_workspace_claim_slot)
    register_run_state_listener(WORKSPACE_HOOK_NAME, on_workspace_run_state_changed)
    register_run_dispatch_filter(WORKSPACE_HOOK_NAME, workspace_dispatch_blocked_predicate)
