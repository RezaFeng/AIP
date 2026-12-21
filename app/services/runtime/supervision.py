# -*- coding: utf-8 -*-
"""父子 Run 监督树关系、等待依赖、受控转交继承与会话级批量取消/软删。"""
from __future__ import annotations
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement
from app.core.enums.run import InterruptState, RunExecutionMode, RunState
from app.models.run import AgentRun, RunInterrupt
from app.services.runtime.attempts import (
    TERMINAL_STATES,
    queue_run_cancel_signal,
    queue_run_notification,
    resolve_root_run_id,
    transition_run_state,
)
from app.services.runtime.contracts import RunConflictError, RunNotFoundError
__all__ = [
    "SessionRunsCancelResult",
    "bind_run_delivery_target",
    "cancel_session_runs_batch",
    "cancel_single_run_cas",
    "collect_descendant_runs",
    "list_child_runs",
    "resolve_root_run_id",
    "set_run_execution_mode",
    "soft_delete_runs_batch",
    "transfer_supervised_runs_on_handoff",
    "update_run_wait_dependencies",
]
async def list_child_runs(db: AsyncSession, parent_run_id: str) -> list[AgentRun]:
    return list(
        (await db.scalars(
            select(AgentRun).where(AgentRun.parent_run_id == parent_run_id, AgentRun.is_deleted == 0)
            .order_by(AgentRun.create_time, AgentRun.id)
        )).all()
    )
async def collect_descendant_runs(
    db: AsyncSession,
    root_run_ids: Sequence[str],
    *,
    active_only: bool = False,
    exclude_ids: Sequence[str] = (),
) -> list[AgentRun]:
    """穿透终态中间节点，按 BFS 完整收集给定运行集合的全部未删除后代。"""
    frontier = [rid for rid in dict.fromkeys(root_run_ids) if rid]
    if not frontier:
        return []
    seen = set(frontier) | {rid for rid in exclude_ids if rid}
    collected: list[AgentRun] = []
    while frontier:
        children = list(
            (await db.scalars(
                select(AgentRun).where(AgentRun.parent_run_id.in_(frontier), AgentRun.is_deleted == 0)
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )).all()
        )
        next_frontier: list[str] = []
        for child in children:
            if child.id in seen:
                continue
            seen.add(child.id)
            next_frontier.append(child.id)
            if not active_only or child.state not in TERMINAL_STATES:
                collected.append(child)
        frontier = next_frontier
    return collected
async def cancel_single_run_cas(
    db: AsyncSession,
    target_run: AgentRun,
    *,
    now: datetime,
    cancel_grace_seconds: int,
    actor_id: int | None = None,
    failure_code: str = "user_cancelled",
) -> tuple[AgentRun, bool]:
    """统一单条 Run 取消 CAS 状态机；返回 (updated_run, is_active_cancelling)。"""
    deadline = now + timedelta(seconds=max(1, int(cancel_grace_seconds)))
    for _ in range(5):
        if target_run.state in TERMINAL_STATES:
            return target_run, False
        if target_run.state == RunState.CANCEL_REQUESTED:
            if target_run.cancel_deadline_at is None:
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == target_run.id, AgentRun.state == RunState.CANCEL_REQUESTED, AgentRun.cancel_deadline_at.is_(None))
                    .values(cancel_deadline_at=deadline)
                    .execution_options(synchronize_session=False)
                )
                target_run.cancel_deadline_at = deadline
            queue_run_cancel_signal(db, target_run.id)
            queue_run_notification(db, target_run.id, terminal=False)
            return target_run, True
        if target_run.state == RunState.INTERRUPTED:
            vals: dict[str, Any] = {"state": InterruptState.CANCELLED}
            if actor_id is not None:
                vals.update(resolved_by=actor_id, resolved_at=now)
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.run_id == target_run.id, RunInterrupt.state == InterruptState.PENDING, RunInterrupt.is_deleted == 0)
                .values(**vals)
                .execution_options(synchronize_session=False)
            )
        next_state = RunState.CANCEL_REQUESTED if target_run.state == RunState.RUNNING else RunState.CANCELLED
        try:
            updated = await transition_run_state(
                db, target_run, next_state, now=now,
                cancel_grace_seconds=cancel_grace_seconds if next_state == RunState.CANCEL_REQUESTED else None,
                failure_code=failure_code if next_state == RunState.CANCELLED else None,
            )
        except RunConflictError:
            await db.refresh(target_run)
            continue
        is_active = updated.state == RunState.CANCEL_REQUESTED
        if is_active:
            queue_run_cancel_signal(db, updated.id)
        queue_run_notification(db, updated.id, terminal=not is_active)
        return updated, is_active
    raise RunConflictError("取消运行时状态持续变化")
@dataclass(frozen=True, slots=True)
class SessionRunsCancelResult:
    cancelled_main_run_ids: tuple[str, ...]
    cancelled_subagent_run_ids: tuple[str, ...]
    active_cancelling_count: int
async def cancel_session_runs_batch(
    db: AsyncSession,
    *,
    main_runs: Sequence[AgentRun],
    subagent_runs: Sequence[AgentRun] = (),
    actor_id: int,
    now: datetime,
    cancel_grace_seconds: int,
    failure_code: str = "user_cancelled",
) -> SessionRunsCancelResult:
    """先取消子任务再取消主任务，统一复用 cancel_single_run_cas。"""
    cancelled_main: list[str] = []
    cancelled_sub: list[str] = []
    active_cancelling = 0
    for target_run, is_main in (*((r, False) for r in subagent_runs), *((r, True) for r in main_runs)):
        bucket = cancelled_main if is_main else cancelled_sub
        if target_run.state in TERMINAL_STATES:
            if target_run.state == RunState.CANCELLED and target_run.id not in bucket:
                bucket.append(target_run.id)
            continue
        updated, is_active = await cancel_single_run_cas(
            db, target_run, now=now, cancel_grace_seconds=cancel_grace_seconds, actor_id=actor_id, failure_code=failure_code
        )
        if updated.id not in bucket:
            bucket.append(updated.id)
        if is_active:
            active_cancelling += 1
    return SessionRunsCancelResult(tuple(cancelled_main), tuple(cancelled_sub), active_cancelling)
async def soft_delete_runs_batch(db: AsyncSession, *, run_ids: Sequence[str]) -> int:
    unique_ids = list(dict.fromkeys(str(rid).strip() for rid in run_ids if str(rid).strip()))
    if not unique_ids:
        return 0
    res = await db.execute(update(AgentRun).where(AgentRun.id.in_(unique_ids),
        AgentRun.is_deleted == 0).values(is_deleted=1).execution_options(synchronize_session=False))
    return int(res.rowcount or 0)
async def transfer_supervised_runs_on_handoff(
    db: AsyncSession, *, descendant_ids: Sequence[str], direct_child_ids: Sequence[str],
    target_session_id: str, target_cancel_epoch: int, target_parent_run_id: str | None,
) -> int:
    unique_desc = list(dict.fromkeys(str(r).strip() for r in descendant_ids if str(r).strip()))
    unique_dir = list(dict.fromkeys(str(r).strip() for r in direct_child_ids if str(r).strip()))
    if not unique_desc:
        return 0
    moved = int((await db.execute(
        update(AgentRun)
        .where(AgentRun.id.in_(unique_desc), AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES))
        .values(session_id=target_session_id, delivery_target_session_id=target_session_id, execution_mode=RunExecutionMode.BACKGROUND.value,
            cancel_epoch=int(target_cancel_epoch))
        .execution_options(synchronize_session=False)
    )).rowcount or 0)
    if unique_dir:
        await db.execute(
            update(AgentRun)
            .where(AgentRun.id.in_(unique_dir), AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES))
            .values(parent_run_id=target_parent_run_id)
            .execution_options(synchronize_session=False)
        )
    return moved
async def set_run_execution_mode(
    db: AsyncSession, *, execution_mode: RunExecutionMode | str,
    run_ids: Sequence[str] | None = None, parent_run_id: str | None = None,
) -> int:
    normalized = RunExecutionMode(execution_mode).value
    conds: list[ColumnElement[bool]] = [AgentRun.is_deleted == 0]
    if run_ids is not None:
        unique = list(dict.fromkeys(str(r).strip() for r in run_ids if str(r).strip()))
        if not unique:
            return 0
        conds.append(AgentRun.id.in_(unique))
    elif parent_run_id is not None:
        conds.append(AgentRun.parent_run_id == parent_run_id)
    else:
        raise ValueError("必须指定 run_ids 或 parent_run_id")
    return int((await db.execute(update(AgentRun).where(*conds).values(execution_mode=normalized).execution_options(synchronize_session=False))).rowcount or 0)
async def update_run_wait_dependencies(db: AsyncSession, *, run_id: str, dependency_ids: Sequence[str], merge: bool = True) -> list[str]:
    waiter = await db.get(AgentRun, run_id)
    if waiter is None or waiter.is_deleted != 0:
        raise RunNotFoundError("等待方运行不存在")
    norm = list(dict.fromkeys(str(d).strip() for d in dependency_ids if str(d).strip()))
    updated = list(dict.fromkeys([*(waiter.wait_dependency_ids or ()), *norm])) if merge else norm
    await db.execute(
        update(AgentRun).where(AgentRun.id == waiter.id, AgentRun.tenant_id == int(waiter.tenant_id), AgentRun.is_deleted == 0)
        .values(wait_dependency_ids=updated).execution_options(synchronize_session=False)
    )
    waiter.wait_dependency_ids = updated
    return updated
async def bind_run_delivery_target(db: AsyncSession, *, run_id: str, delivery_target_session_id: str | None, request_key: str | None = None) -> bool:
    values: dict[str, Any] = {"delivery_target_session_id": delivery_target_session_id}
    if request_key is not None:
        if not request_key or len(request_key) > 128:
            raise ValueError("无效的运行提交幂等键")
        values["request_key"] = request_key
    res = await db.execute(update(AgentRun).where(AgentRun.id == run_id,
        AgentRun.is_deleted == 0).values(**values).execution_options(synchronize_session=False))
    return int(res.rowcount or 0) == 1
