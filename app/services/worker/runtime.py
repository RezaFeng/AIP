"""Worker 运行时核心编排器：多工作负载隔离池、实时控制总线、共享 Checkpointer 池与两阶段优雅排空。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
import time
from typing import Any
from uuid import uuid4

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.harness.graph import open_shared_checkpointer
from app.services.runs.streaming.bus import WorkerWakeupSubscription
from app.services.tools.registry import ToolResolver
from app.services.worker.executor import dispatch_next_run, execute_claimed_run
from app.services.worker.lease import BatchLeaseManager
from app.services.worker.maintenance import MaintenanceScheduler, MaintenanceTask
from app.services.worker.monitor import (
    WORKER_STALE_SECONDS,
    count_active_workers,
    register_worker,
    stop_worker,
    touch_worker,
)
from app.services.worker.queue import ClaimedRun, DatabaseRunQueue, RunQueue


@dataclass(frozen=True, slots=True)
class JobSpec:
    """可插拔的后台非交互式异步作业规范（并发隔离、按需唤醒、优雅排空）。"""

    name: str
    claim_and_execute: Callable[[str], Awaitable[Any | None]]
    concurrency: int = 1
    wakeup_reasons: frozenset[str] = field(default_factory=frozenset)
    poll_seconds: float = 5.0


class BackgroundJobPool:
    """通用有界并发异步作业池，彻底与 Run 调度池及运维维护循环隔离。"""

    def __init__(
        self,
        spec: JobSpec,
        *,
        worker_id: str,
        wakeup: WorkerWakeupSubscription,
    ) -> None:
        self._spec = spec
        self._worker_id = worker_id
        self._wakeup = wakeup
        self._concurrency = max(1, int(spec.concurrency))
        self._running: set[asyncio.Task] = set()
        self._draining = False
        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def active_count(self) -> int:
        return len(self._running)

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._draining = False
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name=f"worker-job-pool-{self._spec.name}")

    def begin_drain(self) -> None:
        self._draining = True
        self._stop_event.set()

    async def wait_drained(self, timeout: float) -> bool:
        if self._loop_task is not None and not self._loop_task.done():
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
        if not self._running:
            return True
        _, pending = await asyncio.wait(self._running, timeout=max(0.0, timeout))
        return not pending

    async def force_stop(self) -> None:
        self._draining = True
        self._stop_event.set()
        if self._loop_task is not None and not self._loop_task.done():
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
        for task in list(self._running):
            task.cancel()
        if self._running:
            await asyncio.gather(*self._running, return_exceptions=True)
            self._running.clear()

    async def _run_one(self) -> bool:
        try:
            outcome = await self._spec.claim_and_execute(self._worker_id)
            return outcome is not None
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("异步作业 {} 执行失败：{}", self._spec.name, type(exc).__name__)
            return False

    async def _run_loop(self) -> None:
        reasons = self._spec.wakeup_reasons or None
        while not self._draining and not self._stop_event.is_set():
            if len(self._running) < self._concurrency:
                # 先探一次是否可领取，非空则立即继续填充并发槽，避免空等
                probe = asyncio.create_task(self._run_one(), name=f"worker-job-{self._spec.name}")
                self._running.add(probe)
                probe.add_done_callback(self._running.discard)
                done, _ = await asyncio.wait({probe}, timeout=0.05)
                if done:
                    with suppress(Exception, asyncio.CancelledError):
                        if probe.result():
                            continue
                else:
                    if len(self._running) < self._concurrency:
                        await asyncio.sleep(0.01)
                        continue

            if not self._running:
                await self._wakeup.wait_for(reasons, timeout=self._spec.poll_seconds)
                continue

            wait_tasks: set[asyncio.Task] = set(self._running)
            wake_task: asyncio.Task | None = None
            if len(self._running) < self._concurrency:
                wake_task = asyncio.create_task(self._wakeup.wait_for(reasons, timeout=self._spec.poll_seconds))
                wait_tasks.add(wake_task)
            try:
                await asyncio.wait(wait_tasks, timeout=self._spec.poll_seconds, return_when=asyncio.FIRST_COMPLETED)
            finally:
                if wake_task is not None and not wake_task.done():
                    wake_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await wake_task
                elif wake_task is not None and not wake_task.cancelled():
                    with suppress(Exception):
                        wake_task.exception()


class WorkerRuntime:
    """企业级多实例 Worker 编排内核（零业务域硬编码，所有作业与维护任务均由外部声明注入）。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        checkpoint_path: Path,
        *,
        settings: AppSettings,
        resolve_tools: ToolResolver,
        idle_seconds: float = 2.0,
        heartbeat_seconds: float = 5.0,
        health_file: Path | None = None,
        run_queue: RunQueue | None = None,
        job_specs: Sequence[JobSpec] = (),
        maintenance_tasks: Sequence[MaintenanceTask] = (),
        maintenance_factory: Callable[[Any], Sequence[MaintenanceTask]] | None = None,
        on_shutdown: Sequence[Callable[[], Awaitable[None]]] = (),
        worker_id: str | None = None,
    ) -> None:
        if idle_seconds <= 0 or not 0 < heartbeat_seconds < WORKER_STALE_SECONDS / 2:
            raise ValueError("空闲轮询间隔或执行器心跳间隔无效")
        self._sessions = sessions
        self._checkpoint_path = checkpoint_path
        self._settings = settings
        self._resolve_tools = resolve_tools
        self._idle_seconds = idle_seconds
        self._heartbeat_seconds = heartbeat_seconds
        self._health_file = health_file
        self._run_queue = run_queue or DatabaseRunQueue(
            sessions,
            max_parallel_subagents=settings.run.max_parallel_subagents,
        )
        self._job_specs = tuple(job_specs)
        self._static_maintenance_tasks = tuple(maintenance_tasks)
        self._maintenance_factory = maintenance_factory
        self._on_shutdown = tuple(on_shutdown)
        self.worker_id = worker_id or str(uuid4())

        self._drain_event = asyncio.Event()
        self._running_runs: dict[asyncio.Task[AgentRun | None], str] = {}
        self._deferred_until: dict[str, float] = {}
        self._deferred_strikes: dict[str, int] = {}
        self._warned_sqlite_multi_worker = False

    def request_drain(self) -> None:
        """触发两阶段优雅停机（Phase 1：停止接新、保持续租等待存量完成）。"""
        self._drain_event.set()

    @property
    def active_run_count(self) -> int:
        return len(self._running_runs)

    def _record_defer(self, run_id: str) -> None:
        strikes = min(self._deferred_strikes.get(run_id, 0) + 1, 5)
        self._deferred_strikes[run_id] = strikes
        backoff = min(self._idle_seconds * (2 ** (strikes - 1)), 30.0)
        self._deferred_until[run_id] = time.monotonic() + backoff

    def _prune_deferred(self) -> set[str]:
        now = time.monotonic()
        expired = [rid for rid, until in self._deferred_until.items() if until <= now]
        for rid in expired:
            self._deferred_until.pop(rid, None)
        return set(self._deferred_until)

    async def _heartbeat_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=self._heartbeat_seconds)
            if stop_event.is_set():
                return
            try:
                async with self._sessions.begin() as db:
                    await touch_worker(
                        db,
                        self.worker_id,
                        active_runs=self.active_run_count,
                        draining=self._drain_event.is_set(),
                    )
                if not self._warned_sqlite_multi_worker and self._settings.run.checkpoint_backend.lower() == "sqlite":
                    async with self._sessions() as db:
                        if await count_active_workers(db) > 1:
                            self._warned_sqlite_multi_worker = True
                            logger.warning(
                                "检测到多个活跃 Worker 实例但 CHECKPOINT_BACKEND=sqlite；"
                                "多实例生产部署请切换为 CHECKPOINT_BACKEND=postgres 以共享检查点状态"
                            )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("执行器心跳写入失败：{}", type(exc).__name__)

    async def _dispatch_runs_loop(
        self,
        checkpointer: Any,
        wakeup: WorkerWakeupSubscription,
        lease_manager: BatchLeaseManager,
    ) -> None:
        concurrency = self._settings.worker.run_concurrency
        lease_seconds = self._settings.worker.lease_seconds
        redis_enabled = self._settings.run.redis_enabled
        drain_wait_task = asyncio.create_task(self._drain_event.wait(), name="worker-drain-watch")
        try:
            while not self._drain_event.is_set():
                deferred = self._prune_deferred()
                exclude_ids = deferred.union(self._running_runs.values())
                slots = concurrency - len(self._running_runs)
                if slots > 0:
                    try:
                        claimed_batch: list[ClaimedRun] = await self._run_queue.claim_batch(
                            slots,
                            include_approved=True,
                            exclude_ids=exclude_ids,
                            lease_seconds=lease_seconds,
                            redis_enabled=redis_enabled,
                        )
                        for claimed in claimed_batch:
                            run_id = claimed.run.id
                            self._deferred_until.pop(run_id, None)
                            self._deferred_strikes.pop(run_id, None)
                            task = asyncio.create_task(
                                execute_claimed_run(
                                    self._sessions,
                                    self._checkpoint_path,
                                    claimed,
                                    checkpointer=checkpointer,
                                    lease_manager=lease_manager,
                                    resolve_tools=self._resolve_tools,
                                    lease_seconds=lease_seconds,
                                    settings=self._settings,
                                ),
                                name=f"worker-run-{run_id[:8]}",
                            )
                            self._running_runs[task] = run_id
                    except Exception as exc:
                        logger.error("运行队列扫描失败：{}", type(exc).__name__)

                if self._drain_event.is_set():
                    break

                wait_set: set[asyncio.Task] = set(self._running_runs) | {drain_wait_task}
                wake_task: asyncio.Task | None = None
                if len(self._running_runs) < concurrency:
                    wake_task = asyncio.create_task(wakeup.wait(timeout=self._idle_seconds))
                    wait_set.add(wake_task)
                try:
                    done, _ = await asyncio.wait(wait_set, timeout=self._idle_seconds, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    if wake_task is not None and not wake_task.done():
                        wake_task.cancel()
                        with suppress(asyncio.CancelledError):
                            await wake_task
                    elif wake_task is not None and not wake_task.cancelled():
                        with suppress(Exception):
                            wake_task.exception()

                for task in done:
                    if task is wake_task or task is drain_wait_task:
                        continue
                    run_id = self._running_runs.pop(task, "")
                    try:
                        run = task.result()
                    except (Exception, asyncio.CancelledError) as exc:
                        logger.error("运行 {} 调度失败：{}", run_id, type(exc).__name__)
                        run = None
                    if run is None and run_id:
                        self._record_defer(run_id)
                    elif run is not None:
                        self._deferred_strikes.pop(run.id, None)
                        logger.info("运行 {} 结束，状态 {}", run.id, run.state)
        finally:
            if not drain_wait_task.done():
                drain_wait_task.cancel()
                with suppress(asyncio.CancelledError):
                    await drain_wait_task

    async def _drain_active_workloads(self, job_pools: list[BackgroundJobPool]) -> None:
        """两阶段优雅停机：Phase 1 宽限等待存量完成，Phase 2 超时后强制取消并安全清理。"""
        drain_seconds = float(self._settings.worker.drain_seconds)
        with suppress(Exception):
            async with self._sessions.begin() as db:
                await touch_worker(db, self.worker_id, active_runs=self.active_run_count, draining=True)

        for pool in job_pools:
            pool.begin_drain()

        deadline = time.monotonic() + drain_seconds
        if self._running_runs:
            logger.info("执行器进入优雅排空，等待 {} 个在跑运行结束（上限 {}s）", len(self._running_runs), int(drain_seconds))
            while self._running_runs:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                done, _ = await asyncio.wait(set(self._running_runs), timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    self._running_runs.pop(task, "")
                    with suppress(Exception, asyncio.CancelledError):
                        run = task.result()
                        if run is not None:
                            logger.info("排空期间运行 {} 正常结束，状态 {}", run.id, run.state)

        for pool in job_pools:
            remaining = max(0.0, deadline - time.monotonic())
            await pool.wait_drained(remaining)

        if self._running_runs:
            logger.warning("排空超时，强制中止 {} 个未结束运行", len(self._running_runs))
            for task in list(self._running_runs):
                task.cancel()
            await asyncio.gather(*list(self._running_runs), return_exceptions=True)
            self._running_runs.clear()

        for pool in job_pools:
            await pool.force_stop()

    async def run(self) -> None:
        """启动共享 Checkpointer 池、控制总线、批量租约管理器、多工作负载池与分频运维调度器。"""
        pool_max = self._settings.worker.effective_checkpoint_pool_max_size()
        heartbeat_stop = asyncio.Event()
        heartbeat_task: asyncio.Task[None] | None = None
        scheduler: MaintenanceScheduler | None = None
        job_pools: list[BackgroundJobPool] = []

        async with self._sessions.begin() as db:
            await register_worker(
                db,
                self.worker_id,
                max_concurrency=self._settings.worker.run_concurrency,
            )
        if self._health_file is not None:
            self._health_file.write_text(self.worker_id, encoding="utf-8")

        heartbeat_task = asyncio.create_task(self._heartbeat_loop(heartbeat_stop), name="worker-heartbeat")
        lease_manager = BatchLeaseManager(
            self._sessions,
            lease_seconds=self._settings.worker.lease_seconds,
            renew_seconds=self._settings.worker.lease_renew_seconds,
            redis_enabled=self._settings.run.redis_enabled,
        )

        try:
            async with open_shared_checkpointer(
                self._checkpoint_path,
                settings=self._settings.run,
                max_pool_size=pool_max,
            ) as checkpointer:
                async with WorkerWakeupSubscription(
                    redis_enabled=self._settings.run.redis_enabled,
                    on_cancel=lease_manager.cancel_run,
                ) as wakeup:
                    lease_manager.start()
                    dynamic_tasks = tuple(self._maintenance_factory(checkpointer)) if self._maintenance_factory is not None else ()
                    all_maint_tasks = (*self._static_maintenance_tasks, *dynamic_tasks)
                    scheduler = MaintenanceScheduler(
                        self._sessions,
                        worker_id=self.worker_id,
                        tasks=all_maint_tasks,
                        lease_ttl_seconds=self._settings.worker.maintenance_lease_seconds,
                    )
                    scheduler.start()
                    for spec in self._job_specs:
                        pool = BackgroundJobPool(spec, worker_id=self.worker_id, wakeup=wakeup)
                        pool.start()
                        job_pools.append(pool)

                    logger.info(
                        "执行器已启动 worker_id={} run_concurrency={} eval_concurrency={}",
                        self.worker_id,
                        self._settings.worker.run_concurrency,
                        self._settings.worker.eval_concurrency,
                    )
                    try:
                        await self._dispatch_runs_loop(checkpointer, wakeup, lease_manager)
                    finally:
                        if scheduler is not None:
                            await scheduler.stop()
                        await self._drain_active_workloads(job_pools)
                        await lease_manager.stop()
        finally:
            for hook in self._on_shutdown:
                with suppress(Exception):
                    await hook()
            if self._health_file is not None:
                self._health_file.unlink(missing_ok=True)
            heartbeat_stop.set()
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                with suppress(asyncio.CancelledError):
                    await heartbeat_task
            try:
                async with self._sessions.begin() as db:
                    await stop_worker(db, self.worker_id)
            except Exception as exc:
                logger.error("执行器退出状态写入失败：{}", type(exc).__name__)


async def run_worker_once(
    sessions: async_sessionmaker[AsyncSession],
    checkpoint_path: Path,
    *,
    settings: AppSettings,
    resolve_tools: ToolResolver,
    maintenance_handlers: Sequence[Callable[[Any], Awaitable[None]]] = (),
    job_specs: Sequence[JobSpec] = (),
    on_shutdown: Sequence[Callable[[], Awaitable[None]]] = (),
    worker_id: str = "worker-once",
) -> AgentRun | None:
    """单轮同步执行模式（--once）：执行维护对账、一条待运行 Run 及已注册异步作业后立即退出。"""
    try:
        async with open_shared_checkpointer(
            checkpoint_path,
            settings=settings.run,
            max_pool_size=2,
        ) as checkpointer:
            for handler in maintenance_handlers:
                await handler(checkpointer)
            run = await dispatch_next_run(
                sessions,
                checkpoint_path,
                checkpointer=checkpointer,
                resolve_tools=resolve_tools,
                lease_seconds=settings.worker.lease_seconds,
                settings=settings,
            )
            for spec in job_specs:
                await spec.claim_and_execute(worker_id)
            if run is not None:
                logger.info("运行 {} 结束，状态 {}", run.id, run.state)
            return run
    finally:
        for hook in on_shutdown:
            with suppress(Exception):
                await hook()
