# -*- coding: utf-8 -*-
"""将工作区整轮预算、协作并发槽和步骤失败级联接入 Run 生命周期钩子。"""

from datetime import datetime

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement

from app.core.enums import RunRuntimeFailureReason, RunState, WorkspaceCoordination
from app.models.agent_run import AgentRun
from app.models.agent_session import AgentSession
from app.models.model_catalog import ModelCatalog
from app.models.workspace_thread import WorkspaceDispatch
from app.services.run_hooks import (
    register_model_call_guard,
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
)
from app.services.run_manager import ModelCallBudgetExceeded, RunConflictError, TERMINAL_STATES, cancel_queued_run
from app.services.workspace_budget import WorkspaceBudgetExceeded, reserve_workspace_model
from app.services.workspace_handoff import workspace_origin

WORKSPACE_HOOK_NAME = "workspace"
WORKSPACE_PARALLEL_LIMIT = 2
WORKSPACE_SLOT_STATES = (RunState.RUNNING, RunState.CANCEL_REQUESTED)


async def guard_workspace_model_call(db: AsyncSession, run: AgentRun) -> None:
    """成员或普通对话发起模型请求前预留所属工作区轮次的保守额度。"""
    identity = await workspace_origin(db, run)
    if identity is None:
        return
    model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
    try:
        await reserve_workspace_model(db, identity, model)
    except WorkspaceBudgetExceeded as exc:
        raise ModelCallBudgetExceeded(str(exc)) from exc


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
    """工作区顺序步骤未成功结束时，同事务级联取消依赖它的排队后继步骤。"""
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
    register_run_claim_guard(WORKSPACE_HOOK_NAME, guard_workspace_claim_slot)
    register_run_state_listener(WORKSPACE_HOOK_NAME, on_workspace_run_state_changed)
    register_run_dispatch_filter(WORKSPACE_HOOK_NAME, workspace_dispatch_blocked_predicate)
