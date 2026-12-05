# -*- coding: utf-8 -*-
"""已删除工作区主对话在保留期结束后的关联记录物理清理。"""

from datetime import timedelta

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import WorkspaceSettings
from app.models.base import shanghai_now
from app.models.workspace_thread import (
    WorkspaceBudgetReservation,
    WorkspaceDispatch,
    WorkspaceThread,
    WorkspaceThreadEvent,
    WorkspaceTurnBudget,
)


async def prune_deleted_workspace_data(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: WorkspaceSettings | None = None,
    retention_days: int | None = None,
    batch_size: int = 100,
) -> dict[str, int]:
    """按批清理超过保留期的已删除主对话派发、预算、结算流水和领域事件。"""
    days = retention_days if retention_days is not None else (settings or WorkspaceSettings()).deleted_retention_days
    if days < 0 or not 1 <= batch_size <= 1000:
        raise ValueError("无效的工作区清理参数")
    now = shanghai_now(naive=True)
    cutoff = now - timedelta(days=days)
    async with sessions.begin() as db:
        expired_ids = list(
            await db.scalars(
                select(WorkspaceThread.id)
                .where(
                    WorkspaceThread.is_deleted == 1,
                    WorkspaceThread.purged_at.is_(None),
                    WorkspaceThread.deleted_at.is_not(None),
                    WorkspaceThread.deleted_at <= cutoff,
                )
                .order_by(WorkspaceThread.deleted_at, WorkspaceThread.id)
                .limit(batch_size),
            ),
        )
        if not expired_ids:
            return {
                "threads": 0,
                "dispatches": 0,
                "budgets": 0,
                "reservations": 0,
                "events": 0,
            }
        res_del = await db.execute(delete(WorkspaceBudgetReservation).where(WorkspaceBudgetReservation.thread_id.in_(expired_ids)))
        budget_del = await db.execute(delete(WorkspaceTurnBudget).where(WorkspaceTurnBudget.thread_id.in_(expired_ids)))
        event_del = await db.execute(delete(WorkspaceThreadEvent).where(WorkspaceThreadEvent.thread_id.in_(expired_ids)))
        dispatch_del = await db.execute(delete(WorkspaceDispatch).where(WorkspaceDispatch.thread_id.in_(expired_ids)))
        await db.execute(
            update(WorkspaceThread)
            .where(WorkspaceThread.id.in_(expired_ids), WorkspaceThread.purged_at.is_(None))
            .values(purged_at=now)
            .execution_options(synchronize_session=False),
        )
        return {
            "threads": len(expired_ids),
            "dispatches": dispatch_del.rowcount or 0,
            "budgets": budget_del.rowcount or 0,
            "reservations": res_del.rowcount or 0,
            "events": event_del.rowcount or 0,
        }
