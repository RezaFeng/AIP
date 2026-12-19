"""Worker 进程心跳生命周期、独立控制面心跳线程与就绪状态查询（API 层唯一允许导入的 worker 模块）。"""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime, timedelta
import socket
import threading
import time

from loguru import logger
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.settings import WorkerSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.run import RunWorkerHeartbeat
from app.services.runtime.attempts import db_shanghai_now

DEFAULT_WORKER_STALE_SECONDS = WorkerSettings().stale_seconds
WORKER_STALE_SECONDS = DEFAULT_WORKER_STALE_SECONDS
WORKER_HEARTBEAT_RETENTION_DAYS = 30
_LOOP_LAG_WARNING_SECONDS = 5.0


async def register_worker(
    db: AsyncSession,
    worker_id: str,
    *,
    hostname: str | None = None,
    max_concurrency: int = 1,
) -> None:
    now = await db_shanghai_now(db)
    resolved_host = (hostname or socket.gethostname() or "")[:128] or None
    concurrency = max(1, int(max_concurrency))
    existing = await db.get(RunWorkerHeartbeat, worker_id)
    if existing is not None:
        existing.started_at = now
        existing.last_seen_at = now
        existing.stopped_at = None
        existing.hostname = resolved_host
        existing.max_concurrency = concurrency
        existing.active_runs = 0
        existing.draining = False
    else:
        db.add(
            RunWorkerHeartbeat(
                id=worker_id,
                started_at=now,
                last_seen_at=now,
                hostname=resolved_host,
                max_concurrency=concurrency,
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
    now = await db_shanghai_now(db)
    values: dict = {"last_seen_at": now}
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
    now = await db_shanghai_now(db)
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
    base_now = now or await db_shanghai_now(db)
    cutoff = base_now - timedelta(days=retention_days)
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


async def count_active_workers(db: AsyncSession, *, stale_after_seconds: int = DEFAULT_WORKER_STALE_SECONDS) -> int:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = (await db_shanghai_now(db)) - timedelta(seconds=stale_after_seconds)
    count = await db.scalar(
        select(func.count())
        .select_from(RunWorkerHeartbeat)
        .where(*_ready_worker_filters(cutoff))
    )
    return int(count or 0)


async def worker_available(db: AsyncSession, *, stale_after_seconds: int = DEFAULT_WORKER_STALE_SECONDS) -> bool:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = (await db_shanghai_now(db)) - timedelta(seconds=stale_after_seconds)
    worker_id = await db.scalar(
        select(RunWorkerHeartbeat.id)
        .where(*_ready_worker_filters(cutoff))
        .limit(1),
    )
    return worker_id is not None


class WorkerHeartbeatThread:
    """运行于独立 OS 守护线程 + 私有 asyncio 事件循环 + 独立微型 DB 连接池的进程级存活心跳器。"""

    def __init__(
        self,
        *,
        worker_id: str,
        main_loop: asyncio.AbstractEventLoop,
        control_sessionmaker_factory: Callable[[], tuple[AsyncEngine, async_sessionmaker[AsyncSession]] | None],
        fallback_sessions: async_sessionmaker[AsyncSession],
        heartbeat_seconds: float,
        max_loop_lag_seconds: float,
        get_workload_state: Callable[[], tuple[int, bool]],
    ) -> None:
        if heartbeat_seconds <= 0:
            raise ValueError("执行器心跳节拍必须大于零")
        if max_loop_lag_seconds <= 0:
            raise ValueError("主事件循环滞后阈值必须大于零")
        self._worker_id = worker_id
        self._main_loop = main_loop
        self._control_sessionmaker_factory = control_sessionmaker_factory
        self._fallback_sessions = fallback_sessions
        self._heartbeat_seconds = float(heartbeat_seconds)
        self._max_loop_lag_seconds = float(max_loop_lag_seconds)
        self._get_workload_state = get_workload_state

        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_pong_mono = time.monotonic()
        self._pending_ping_sent_mono: float | None = None
        self._last_ping_rtt_seconds = 0.0
        self._last_lag_seconds = 0.0
        self._lag_exceeded = False
        self._ticks_succeeded = 0

    @property
    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    @property
    def last_lag_seconds(self) -> float:
        return self._last_lag_seconds

    @property
    def lag_exceeded(self) -> bool:
        return self._lag_exceeded

    @property
    def ticks_succeeded(self) -> int:
        return self._ticks_succeeded

    def _record_main_loop_pong(self, sent_mono: float) -> None:
        now = time.monotonic()
        self._last_pong_mono = now
        self._last_ping_rtt_seconds = max(0.0, now - sent_mono)
        if self._pending_ping_sent_mono == sent_mono:
            self._pending_ping_sent_mono = None

    def _schedule_ping(self) -> None:
        if self._pending_ping_sent_mono is not None:
            return
        sent_mono = time.monotonic()
        self._pending_ping_sent_mono = sent_mono
        try:
            self._main_loop.call_soon_threadsafe(self._record_main_loop_pong, sent_mono)
        except RuntimeError:
            self._pending_ping_sent_mono = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._last_pong_mono = time.monotonic()
        self._pending_ping_sent_mono = None
        self._last_ping_rtt_seconds = 0.0
        self._lag_exceeded = False
        self._thread = threading.Thread(
            target=self._thread_main,
            name=f"worker-hb-{self._worker_id[:8]}",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, timeout: float = 5.0) -> None:
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        self._thread = None

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._async_run())
        finally:
            with suppress(Exception):
                loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()

    async def _touch_via_fallback(self, *, active_runs: int, is_draining: bool) -> None:
        async def _do_touch() -> None:
            async with self._fallback_sessions.begin() as db:
                await touch_worker(
                    db,
                    self._worker_id,
                    active_runs=active_runs,
                    draining=is_draining,
                )

        fut = asyncio.run_coroutine_threadsafe(_do_touch(), self._main_loop)
        wait_timeout = min(5.0, max(1.0, self._heartbeat_seconds))
        try:
            fut.result(timeout=wait_timeout)
        except Exception:
            fut.cancel()
            raise

    async def _async_run(self) -> None:
        ctrl_engine: AsyncEngine | None = None
        ctrl_sessions: async_sessionmaker[AsyncSession] | None = None
        try:
            created = self._control_sessionmaker_factory()
            if created is not None:
                ctrl_engine, ctrl_sessions = created
        except Exception as exc:
            logger.warning("初始化控制面独立连接池失败，回退主会话工厂：{}", type(exc).__name__)
            ctrl_engine, ctrl_sessions = None, None

        self._last_pong_mono = time.monotonic()
        self._pending_ping_sent_mono = None
        self._last_ping_rtt_seconds = 0.0
        self._schedule_ping()
        next_tick = time.monotonic() + self._heartbeat_seconds
        try:
            while not self._stop_event.is_set():
                wait_s = next_tick - time.monotonic()
                if wait_s > 0 and self._stop_event.wait(timeout=wait_s):
                    break
                if self._stop_event.is_set():
                    break
                now_mono = time.monotonic()
                next_tick += self._heartbeat_seconds
                if next_tick < now_mono:
                    missed = int((now_mono - next_tick) // self._heartbeat_seconds) + 1
                    next_tick += missed * self._heartbeat_seconds

                pending_sent = self._pending_ping_sent_mono
                lag_s = max(0.0, now_mono - pending_sent) if pending_sent is not None else self._last_ping_rtt_seconds
                self._last_lag_seconds = lag_s
                self._schedule_ping()

                if lag_s > self._max_loop_lag_seconds:
                    self._lag_exceeded = True
                    logger.critical(
                        "主事件循环滞后超过阈值，主动停止刷新存活心跳以触发安全故障转移 worker_id={} lag_seconds={:.2f} max_loop_lag_seconds={:.2f}",
                        self._worker_id,
                        lag_s,
                        self._max_loop_lag_seconds,
                    )
                    continue

                self._lag_exceeded = False
                if lag_s > _LOOP_LAG_WARNING_SECONDS:
                    logger.warning(
                        "主事件循环出现高延迟（保持存活心跳不自杀） worker_id={} lag_seconds={:.2f}",
                        self._worker_id,
                        lag_s,
                    )

                active_runs, is_draining = self._get_workload_state()
                try:
                    if ctrl_sessions is not None:
                        async with ctrl_sessions.begin() as db:
                            await touch_worker(
                                db,
                                self._worker_id,
                                active_runs=active_runs,
                                draining=is_draining,
                            )
                    else:
                        await self._touch_via_fallback(active_runs=active_runs, is_draining=is_draining)
                    self._ticks_succeeded += 1
                except Exception as exc:
                    logger.error("独立控制面心跳写入失败 worker_id={} error_type={}", self._worker_id, type(exc).__name__)
        finally:
            if ctrl_engine is not None:
                with suppress(Exception):
                    await ctrl_engine.dispose()
