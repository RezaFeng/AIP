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
    resolve_root_run_id as resolve_root_run_id,
    transition_run_state,
)
from app.services.runtime.contracts import RunConflictError, RunNotFoundError


async def list_child_runs(db: AsyncSession, parent_run_id: str) -> list[AgentRun]:
    return list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.parent_run_id == parent_run_id,
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )


@dataclass(frozen=True, slots=True)
class SessionRunsCancelResult:
    """会话级批量取消领域命令返回摘要。"""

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
    """会话级批量取消唯一写入口：先取消子任务再取消主任务，统一处理 RUNNING 宽限期与 QUEUED/INTERRUPTED 直接终结。"""
    cancelled_main: list[str] = []
    cancelled_sub: list[str] = []
    active_cancelling = 0
    cancel_deadline = now + timedelta(seconds=max(1, int(cancel_grace_seconds)))

    ordered_targets: list[tuple[AgentRun, bool]] = [
        *((r, False) for r in subagent_runs),
        *((r, True) for r in main_runs),
    ]
    for target_run, is_main in ordered_targets:
        bucket = cancelled_main if is_main else cancelled_sub
        for _ in range(5):
            if target_run.state == RunState.CANCELLED:
                if target_run.id not in bucket:
                    bucket.append(target_run.id)
                break
            if target_run.state in TERMINAL_STATES:
                break
            if target_run.state == RunState.CANCEL_REQUESTED:
                if target_run.cancel_deadline_at is None:
                    await db.execute(
                        update(AgentRun)
                        .where(
                            AgentRun.id == target_run.id,
                            AgentRun.tenant_id == int(target_run.tenant_id),
                            AgentRun.state == RunState.CANCEL_REQUESTED,
                            AgentRun.cancel_deadline_at.is_(None),
                        )
                        .values(cancel_deadline_at=cancel_deadline)
                        .execution_options(synchronize_session=False)
                    )
                    target_run.cancel_deadline_at = cancel_deadline
                queue_run_cancel_signal(db, target_run.id)
                queue_run_notification(db, target_run.id, terminal=False)
                if target_run.id not in bucket:
                    bucket.append(target_run.id)
                active_cancelling += 1
                break
            if target_run.state == RunState.RUNNING:
                try:
                    updated = await transition_run_state(
                        db,
                        target_run,
                        RunState.CANCEL_REQUESTED,
                        now=now,
                        cancel_grace_seconds=cancel_grace_seconds,
                    )
                except RunConflictError:
                    await db.refresh(target_run)
                    continue
                queue_run_cancel_signal(db, updated.id)
                queue_run_notification(db, updated.id, terminal=False)
                if updated.id not in bucket:
                    bucket.append(updated.id)
                active_cancelling += 1
                break
            await db.execute(
                update(RunInterrupt)
                .where(
                    RunInterrupt.run_id == target_run.id,
                    RunInterrupt.state == InterruptState.PENDING,
                    RunInterrupt.is_deleted == 0,
                )
                .values(state=InterruptState.CANCELLED, resolved_by=actor_id, resolved_at=now)
                .execution_options(synchronize_session=False)
            )
            try:
                updated = await transition_run_state(
                    db,
                    target_run,
                    RunState.CANCELLED,
                    now=now,
                    failure_code=failure_code,
                )
            except RunConflictError:
                await db.refresh(target_run)
                continue
            queue_run_notification(db, updated.id, terminal=True)
            if updated.id not in bucket:
                bucket.append(updated.id)
            break

    return SessionRunsCancelResult(
        cancelled_main_run_ids=tuple(cancelled_main),
        cancelled_subagent_run_ids=tuple(cancelled_sub),
        active_cancelling_count=active_cancelling,
    )


async def soft_delete_runs_batch(
    db: AsyncSession,
    *,
    run_ids: Sequence[str],
) -> int:
    """回退会话时受控软删运行记录的唯一写入口。"""
    unique_ids = list(dict.fromkeys(str(rid).strip() for rid in run_ids if str(rid).strip()))
    if not unique_ids:
        return 0
    res = await db.execute(
        update(AgentRun)
        .where(AgentRun.id.in_(unique_ids), AgentRun.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def transfer_supervised_runs_on_handoff(
    db: AsyncSession,
    *,
    descendant_ids: Sequence[str],
    direct_child_ids: Sequence[str],
    target_session_id: str,
    target_cancel_epoch: int,
    target_parent_run_id: str | None,
) -> int:
    """受控转交时原子迁移在途后代运行与直接子任务监督归属的唯一写入口。"""
    unique_descendants = list(dict.fromkeys(str(rid).strip() for rid in descendant_ids if str(rid).strip()))
    unique_direct = list(dict.fromkeys(str(rid).strip() for rid in direct_child_ids if str(rid).strip()))
    if not unique_descendants:
        return 0
    child_res = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id.in_(unique_descendants),
            AgentRun.is_deleted == 0,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
        .values(
            session_id=target_session_id,
            delivery_target_session_id=target_session_id,
            execution_mode=RunExecutionMode.BACKGROUND.value,
            cancel_epoch=int(target_cancel_epoch),
        )
        .execution_options(synchronize_session=False)
    )
    moved = int(child_res.rowcount or 0)
    if unique_direct:
        await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id.in_(unique_direct),
                AgentRun.is_deleted == 0,
                AgentRun.state.not_in(TERMINAL_STATES),
            )
            .values(parent_run_id=target_parent_run_id)
            .execution_options(synchronize_session=False)
        )
    return moved


async def set_run_execution_mode(
    db: AsyncSession,
    *,
    execution_mode: RunExecutionMode | str,
    run_ids: Sequence[str] | None = None,
    parent_run_id: str | None = None,
) -> int:
    """受控切换运行执行模式（SYNC / BACKGROUND）的唯一写入口。"""
    normalized_mode = RunExecutionMode(execution_mode).value
    conditions: list[ColumnElement[bool]] = [AgentRun.is_deleted == 0]
    if run_ids is not None:
        unique_ids = list(dict.fromkeys(str(rid).strip() for rid in run_ids if str(rid).strip()))
        if not unique_ids:
            return 0
        conditions.append(AgentRun.id.in_(unique_ids))
    elif parent_run_id is not None:
        conditions.append(AgentRun.parent_run_id == parent_run_id)
    else:
        raise ValueError("必须指定 run_ids 或 parent_run_id")
    res = await db.execute(
        update(AgentRun)
        .where(*conditions)
        .values(execution_mode=normalized_mode)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def update_run_wait_dependencies(
    db: AsyncSession,
    *,
    run_id: str,
    dependency_ids: Sequence[str],
    merge: bool = True,
) -> list[str]:
    """受控写入运行多等待 DAG 依赖列表的唯一写入口。"""
    waiter = await db.get(AgentRun, run_id)
    if waiter is None or waiter.is_deleted != 0:
        raise RunNotFoundError("等待方运行不存在")
    normalized = list(dict.fromkeys(str(dep).strip() for dep in dependency_ids if str(dep).strip()))
    if merge:
        updated_deps = list(dict.fromkeys([*(waiter.wait_dependency_ids or ()), *normalized]))
    else:
        updated_deps = normalized
    await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == waiter.id,
            AgentRun.tenant_id == int(waiter.tenant_id),
            AgentRun.is_deleted == 0,
        )
        .values(wait_dependency_ids=updated_deps)
        .execution_options(synchronize_session=False)
    )
    waiter.wait_dependency_ids = updated_deps
    return updated_deps


async def bind_run_delivery_target(
    db: AsyncSession,
    *,
    run_id: str,
    delivery_target_session_id: str | None,
    request_key: str | None = None,
) -> bool:
    """受控绑定运行的投递目标会话（及可选确定性请求幂等键），消除外部模块直改 AgentRun。"""
    values: dict[str, Any] = {"delivery_target_session_id": delivery_target_session_id}
    if request_key is not None:
        if not request_key or len(request_key) > 128:
            raise ValueError("无效的运行提交幂等键")
        values["request_key"] = request_key
    res = await db.execute(
        update(AgentRun)
        .where(AgentRun.id == run_id, AgentRun.is_deleted == 0)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0) == 1
