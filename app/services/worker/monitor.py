"""Worker 进程心跳生命周期与就绪状态查询（API 层唯一允许导入的 worker 模块）。"""

from datetime import datetime, timedelta
import socket

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.tenant import system_cross_tenant_scope
from app.models.base import shanghai_now
from app.models.run import RunWorkerHeartbeat


WORKER_STALE_SECONDS = 20
WORKER_HEARTBEAT_RETENTION_DAYS = 30


async def register_worker(
    db: AsyncSession,
    worker_id: str,
    *,
    hostname: str | None = None,
    max_concurrency: int = 1,
) -> None:
    now = shanghai_now(naive=True)
    resolved_host = (hostname or socket.gethostname() or "")[:128] or None
    db.add(
        RunWorkerHeartbeat(
            id=worker_id,
            started_at=now,
            last_seen_at=now,
            hostname=resolved_host,
            max_concurrency=max(1, int(max_concurrency)),
            active_runs=0,
            draining=False,
        )
    )
    await db.flush()


async def touch_worker(
    db: AsyncSession,
    worker_id: str,
    *,
    active_runs: int | None = None,
    draining: bool | None = None,
) -> None:
    values: dict = {"last_seen_at": shanghai_now(naive=True)}
    if active_runs is not None:
        values["active_runs"] = max(0, int(active_runs))
    if draining is not None:
        values["draining"] = bool(draining)
    result = await db.execute(
        update(RunWorkerHeartbeat)
        .where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None))
        .values(**values),
    )
    if result.rowcount != 1:
        raise RuntimeError("执行器心跳记录不存在或已停止")


async def stop_worker(db: AsyncSession, worker_id: str) -> None:
    now = shanghai_now(naive=True)
    await db.execute(
        update(RunWorkerHeartbeat)
        .where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None))
        .values(last_seen_at=now, stopped_at=now, active_runs=0, draining=True),
    )


async def prune_worker_heartbeats(
    db: AsyncSession,
    *,
    retention_days: int = WORKER_HEARTBEAT_RETENTION_DAYS,
    limit: int = 1000,
    now: datetime | None = None,
) -> int:
    if retention_days <= 0 or not 1 <= limit <= 1000:
        raise ValueError("无效的心跳保留时长或清理数量")
    cutoff = (now or shanghai_now(naive=True)) - timedelta(days=retention_days)
    expired_ids = (
        select(RunWorkerHeartbeat.id)
        .where(RunWorkerHeartbeat.last_seen_at < cutoff)
        .order_by(RunWorkerHeartbeat.last_seen_at, RunWorkerHeartbeat.id)
        .limit(limit)
    )
    with system_cross_tenant_scope("worker_prune_heartbeats"):
        result = await db.execute(delete(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id.in_(expired_ids)))
    return int(result.rowcount or 0)


def _ready_worker_filters(cutoff: datetime) -> tuple:
    return (
        RunWorkerHeartbeat.stopped_at.is_(None),
        RunWorkerHeartbeat.draining.is_(False),
        RunWorkerHeartbeat.last_seen_at >= cutoff,
    )


async def count_active_workers(db: AsyncSession, *, stale_after_seconds: int = WORKER_STALE_SECONDS) -> int:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = shanghai_now(naive=True) - timedelta(seconds=stale_after_seconds)
    count = await db.scalar(
        select(func.count())
        .select_from(RunWorkerHeartbeat)
        .where(*_ready_worker_filters(cutoff))
    )
    return int(count or 0)


async def worker_available(db: AsyncSession, *, stale_after_seconds: int = WORKER_STALE_SECONDS) -> bool:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = shanghai_now(naive=True) - timedelta(seconds=stale_after_seconds)
    worker_id = await db.scalar(
        select(RunWorkerHeartbeat.id)
        .where(*_ready_worker_filters(cutoff))
        .limit(1),
    )
    return worker_id is not None
