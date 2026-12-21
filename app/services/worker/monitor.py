"""Worker 心跳生命周期、轻量异步心跳循环与就绪状态查询。"""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime, timedelta
import socket

from loguru import logger
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import WorkerSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.run import RunWorkerHeartbeat
from app.services.runtime.attempts import db_shanghai_now

DEFAULT_WORKER_STALE_SECONDS = WORKER_STALE_SECONDS = WorkerSettings().stale_seconds
WORKER_HEARTBEAT_RETENTION_DAYS = 30


async def register_worker(db: AsyncSession, worker_id: str, *, hostname: str | None = None, max_concurrency: int = 1) -> None:
    now, host, conc = await db_shanghai_now(db), (hostname or socket.gethostname() or "")[:128] or None, max(1, int(max_concurrency))
    if (e := await db.get(RunWorkerHeartbeat, worker_id)) is not None:
        e.started_at = e.last_seen_at = now
        e.stopped_at, e.hostname, e.max_concurrency, e.active_runs, e.draining = None, host, conc, 0, False
    else:
        db.add(RunWorkerHeartbeat(id=worker_id, started_at=now, last_seen_at=now, hostname=host, max_concurrency=conc, active_runs=0, draining=False))
    await db.flush()


async def touch_worker(db: AsyncSession, worker_id: str, *, active_runs: int | None = None, draining: bool | None = None) -> None:
    vals: dict = {"last_seen_at": await db_shanghai_now(db)}
    if active_runs is not None:
        vals["active_runs"] = max(0, int(active_runs))
    if draining is not None:
        vals["draining"] = bool(draining)
    res = await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None)).values(**vals))
    if res.rowcount != 1:
        raise RuntimeError("执行器心跳记录不存在或已停止")


async def stop_worker(db: AsyncSession, worker_id: str) -> None:
    now = await db_shanghai_now(db)
    await db.execute(
        update(RunWorkerHeartbeat)
        .where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None))
        .values(last_seen_at=now, stopped_at=now, active_runs=0, draining=True)
    )


async def prune_worker_heartbeats(
    db: AsyncSession, *, retention_days: int = WORKER_HEARTBEAT_RETENTION_DAYS, limit: int = 1000, now: datetime | None = None
) -> int:
    if retention_days <= 0 or not 1 <= limit <= 1000:
        raise ValueError("无效的心跳保留时长或清理数量")
    cutoff = (now or await db_shanghai_now(db)) - timedelta(days=retention_days)
    exp = (
        select(RunWorkerHeartbeat.id)
        .where(RunWorkerHeartbeat.last_seen_at < cutoff)
        .order_by(RunWorkerHeartbeat.last_seen_at, RunWorkerHeartbeat.id)
        .limit(limit)
    )
    with system_cross_tenant_scope("worker_prune_heartbeats"):
        return int((await db.execute(delete(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id.in_(exp)))).rowcount or 0)


async def count_active_workers(db: AsyncSession, *, stale_after_seconds: int = DEFAULT_WORKER_STALE_SECONDS) -> int:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = (await db_shanghai_now(db)) - timedelta(seconds=stale_after_seconds)
    return int(
        await db.scalar(
            select(func.count())
            .select_from(RunWorkerHeartbeat)
            .where(RunWorkerHeartbeat.stopped_at.is_(None), RunWorkerHeartbeat.draining.is_(False), RunWorkerHeartbeat.last_seen_at >= cutoff)
        )
        or 0
    )


async def worker_available(db: AsyncSession, *, stale_after_seconds: int = DEFAULT_WORKER_STALE_SECONDS) -> bool:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = (await db_shanghai_now(db)) - timedelta(seconds=stale_after_seconds)
    return (
        await db.scalar(
            select(RunWorkerHeartbeat.id)
            .where(RunWorkerHeartbeat.stopped_at.is_(None), RunWorkerHeartbeat.draining.is_(False), RunWorkerHeartbeat.last_seen_at >= cutoff)
            .limit(1)
        )
    ) is not None


class WorkerHeartbeatLoop:
    def __init__(
        self, *, worker_id: str, sessions: async_sessionmaker[AsyncSession], heartbeat_seconds: float, get_workload_state: Callable[[], tuple[int, bool]]
    ) -> None:
        if heartbeat_seconds <= 0:
            raise ValueError("执行器心跳节拍必须大于零")
        self._worker_id, self._sessions, self._interval, self._get_state = worker_id, sessions, float(heartbeat_seconds), get_workload_state
        self._stop, self._task, self.ticks_succeeded = asyncio.Event(), None, 0

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self._loop(), name=f"worker-hb-{self._worker_id[:8]}")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while not self._stop.is_set():
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self._interval)
            if self._stop.is_set():
                return
            active_runs, is_draining = self._get_state()
            try:
                async with self._sessions.begin() as db:
                    await touch_worker(db, self._worker_id, active_runs=active_runs, draining=is_draining)
                self.ticks_succeeded += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("Worker 心跳写入失败 worker_id={} error_type={}", self._worker_id, type(exc).__name__)
