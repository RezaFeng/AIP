from datetime import timedelta

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import AppSettings, WorkspaceSettings
from app.models.base import shanghai_now
from app.models.workspace import (
    WorkspaceDispatch,
    WorkspaceThread,
    WorkspaceThreadEvent,
)
from app.services.tools.sandbox_sessions import destroy_scope_sandbox


async def prune_deleted_workspace_data(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: WorkspaceSettings | None = None,
    app_settings: AppSettings | None = None,
    retention_days: int | None = None,
    batch_size: int = 100,
) -> dict[str, int]:
    days = retention_days if retention_days is not None else (settings or WorkspaceSettings()).deleted_retention_days
    if days < 0 or not 1 <= batch_size <= 1000:
        raise ValueError("无效的工作区清理参数")
    now = shanghai_now(naive=True)
    cutoff = now - timedelta(days=days)
    expired_rows: list[tuple[str, int]] = []
    async with sessions.begin() as db:
        rows = (
            await db.execute(
                select(WorkspaceThread.id, WorkspaceThread.owner_id)
                .where(
                    WorkspaceThread.is_deleted == 1,
                    WorkspaceThread.purged_at.is_(None),
                    WorkspaceThread.deleted_at.is_not(None),
                    WorkspaceThread.deleted_at <= cutoff,
                )
                .order_by(WorkspaceThread.deleted_at, WorkspaceThread.id)
                .limit(batch_size),
            )
        ).all()
        if not rows:
            return {
                "threads": 0,
                "dispatches": 0,
                "events": 0,
            }
        expired_rows = [(str(tid), int(oid)) for tid, oid in rows]
        expired_ids = [tid for tid, _ in expired_rows]
        event_del = await db.execute(delete(WorkspaceThreadEvent).where(WorkspaceThreadEvent.thread_id.in_(expired_ids)))
        dispatch_del = await db.execute(delete(WorkspaceDispatch).where(WorkspaceDispatch.thread_id.in_(expired_ids)))
        await db.execute(
            update(WorkspaceThread)
            .where(WorkspaceThread.id.in_(expired_ids), WorkspaceThread.purged_at.is_(None))
            .values(purged_at=now)
            .execution_options(synchronize_session=False),
        )
        result = {
            "threads": len(expired_ids),
            "dispatches": dispatch_del.rowcount or 0,
            "events": event_del.rowcount or 0,
        }
    for tid, oid in expired_rows:
        await destroy_scope_sandbox(sessions, owner_id=oid, workspace_thread_id=tid, settings=app_settings)
    return result
