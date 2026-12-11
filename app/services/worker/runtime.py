"""Worker 运行时核心编排器：多工作负载隔离池、独立唤醒通道、共享 Checkpointer 池与两阶段优雅排空。"""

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
from app.services.harness.graph import open_async_checkpointer
from app.services.runs.streaming.bus import WakeupChannel, WorkerWakeupSubscription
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
    """可插拔的后台非交互式异步作业规范（显式 claim/execute 两阶段、并发隔离与独立唤醒）。"""

    name: str
    claim: Callable[[str], Awaitable[Any | None]]
    execute: Callable[[Any, str], Awaitable[Any]]
    concurrency: int = 1
    wakeup_reasons: frozenset[str] = field(default_factory=frozenset)
    poll_seconds: float = 5.0


class BackgroundJobPool:
    """通用有界并发异步作业池，使用独立唤醒通道与 Run 调度池彻底隔离。"""

    def __init__(
        self,
        spec: JobSpec,
        *,
        worker_id: str,
        channel: WakeupChannel,
    ) -> None:
        self._spec = spec
        self._worker_id = worker_id
        self._channel = channel
        self._concurrency = max(1, int(spec.concurrency))
        self._running: set[asyncio.Task] = set()
        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def active_count(self) -> int:
        return len(self._running)

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name=f"worker-job-pool-{self._spec.name}")

    def begin_drain(self) -> None:
        self._stop_event.set()

    async def wait_drained(self, timeout: float) -> bool:
        self._stop_event.set()
        if self._loop_task is not None and not self._loop_task.done():
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
        if not self._running:
            return True
        _, pending = await asyncio.wait(self._running, timeout=max(0.0, timeout))
        return not pending

    async def force_stop(self) -> None:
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

    async def _execute_one(self, job: Any) -> None:
        try:
            await self._spec.execute(job, self._worker_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("异步作业 {} 执行失败：{}", self._spec.name, type(exc).__name__)

    async def _run_loop(self) -> None:
        stop_task = asyncio.create_task(self._stop_event.wait(), name=f"worker-job-stop-{self._spec.name}")
        try:
            while not self._stop_event.is_set():
                while len(self._running) < self._concurrency and not self._stop_event.is_set():
                    try:
                        job = await self._spec.claim(self._worker_id)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.error("异步作业 {} 领取失败：{}", self._spec.name, type(exc).__name__)
                        break
                    if job is None:
                        break
                    task = asyncio.create_task(self._execute_one(job), name=f"worker-job-{self._spec.name}")
                    self._running.add(task)
                    task.add_done_callback(self._running.discard)

                if self._stop_event.is_set():
                    break

                wait_tasks: set[asyncio.Task] = set(self._running) | {stop_task}
                wake_task: asyncio.Task | None = None
                if len(self._running) < self._concurrency:
                    wake_task = asyncio.create_task(self._channel.wait(timeout=self._spec.poll_seconds))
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
        finally:
            if not stop_task.done():
                stop_task.cancel()
                with suppress(asyncio.CancelledError):
                    await stop_task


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
        self._maintenance_factory = maintenance_factory
        self._on_shutdown = tuple(on_shutdown)
        self.worker_id = worker_id or str(uuid4())

        self._drain_event = asyncio.Event()
        self._running_runs: dict[asyncio.Task[AgentRun | None], str] = {}
        self._warned_sqlite_multi_worker = False
        self._last_sqlite_check = 0.0

    def request_drain(self) -> None:
        """触发两阶段优雅停机（Phase 1：停止接新、保持续租等待存量完成）。"""
        self._drain_event.set()

    @property
    def active_run_count(self) -> int:
        return len(self._running_runs)

    async def _heartbeat_loop(self, stop_event: asyncio.Event) -> None:
        is_sqlite_cp = self._settings.run.checkpoint_backend.lower() == "sqlite"
        while not stop_event.is_set():
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=self._heartbeat_seconds)
            if stop_event.is_set():
                return
            try:
                now_mono = time.monotonic()
                should_check_multi = (
                    is_sqlite_cp
                    and not self._warned_sqlite_multi_worker
                    and (now_mono - self._last_sqlite_check >= 60.0)
                )
                async with self._sessions.begin() as db:
                    await touch_worker(
                        db,
                        self.worker_id,
                        active_runs=self.active_run_count,
                        draining=self._drain_event.is_set(),
                    )
                    if should_check_multi:
                        self._last_sqlite_check = now_mono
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
        channel: WakeupChannel,
        lease_manager: BatchLeaseManager,
    ) -> None:
        concurrency = self._settings.worker.run_concurrency
        lease_seconds = self._settings.worker.lease_seconds
        redis_enabled = self._settings.run.redis_enabled
        drain_wait_task = asyncio.create_task(self._drain_event.wait(), name="worker-drain-watch")
        try:
            while not self._drain_event.is_set():
                slots = concurrency - len(self._running_runs)
                if slots > 0:
                    try:
                        claimed_batch: list[ClaimedRun] = await self._run_queue.claim_batch(
                            slots,
                            include_approved=True,
                            exclude_ids=self._running_runs.values(),
                            lease_seconds=lease_seconds,
                            redis_enabled=redis_enabled,
                        )
                        for claimed in claimed_batch:
                            run_id = claimed.run.id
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
                    wake_task = asyncio.create_task(channel.wait(timeout=self._idle_seconds))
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
                    if run is not None:
                        logger.info("运行 {} 结束，状态 {}", run.id, run.state)
        finally:
            if not drain_wait_task.done():
                drain_wait_task.cancel()
                with suppress(asyncio.CancelledError):
                    await drain_wait_task

    async def _drain_active_workloads(self, job_pools: list[BackgroundJobPool]) -> None:
        """两阶段优雅停机：Phase 1 并发宽限等待存量 Run 与后台作业自然完成，Phase 2 超时强制清理。"""
        drain_seconds = float(self._settings.worker.drain_seconds)
        with suppress(Exception):
            async with self._sessions.begin() as db:
                await touch_worker(db, self.worker_id, active_runs=self.active_run_count, draining=True)

        for pool in job_pools:
            pool.begin_drain()

        deadline = time.monotonic() + drain_seconds

        async def _wait_runs() -> None:
            if not self._running_runs:
                return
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

        async def _wait_pool(pool: BackgroundJobPool) -> None:
            await pool.wait_drained(max(0.0, deadline - time.monotonic()))

        await asyncio.gather(_wait_runs(), *(_wait_pool(pool) for pool in job_pools))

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
            async with open_async_checkpointer(
                self._checkpoint_path,
                settings=self._settings.run,
                max_pool_size=pool_max,
            ) as checkpointer:
                async with WorkerWakeupSubscription(
                    redis_enabled=self._settings.run.redis_enabled,
                    on_cancel=lease_manager.cancel_run,
                ) as wakeup:
                    lease_manager.start()
                    maint_tasks = tuple(self._maintenance_factory(checkpointer)) if self._maintenance_factory is not None else ()
                    scheduler = MaintenanceScheduler(
                        self._sessions,
                        worker_id=self.worker_id,
                        tasks=maint_tasks,
                        lease_ttl_seconds=self._settings.worker.maintenance_lease_seconds,
                    )
                    scheduler.start()
                    job_wakeup_reasons = frozenset().union(*(spec.wakeup_reasons for spec in self._job_specs))
                    run_channel = wakeup.channel(exclude_reasons=job_wakeup_reasons)
                    for spec in self._job_specs:
                        pool = BackgroundJobPool(
                            spec,
                            worker_id=self.worker_id,
                            channel=wakeup.channel(reasons=spec.wakeup_reasons or None),
                        )
                        pool.start()
                        job_pools.append(pool)

                    logger.info(
                        "执行器已启动 worker_id={} run_concurrency={} eval_concurrency={}",
                        self.worker_id,
                        self._settings.worker.run_concurrency,
                        self._settings.worker.eval_concurrency,
                    )
                    try:
                        await self._dispatch_runs_loop(checkpointer, run_channel, lease_manager)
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
    maintenance_factory: Callable[[Any], Sequence[MaintenanceTask]] | None = None,
    job_specs: Sequence[JobSpec] = (),
    on_shutdown: Sequence[Callable[[], Awaitable[None]]] = (),
    worker_id: str = "worker-once",
) -> AgentRun | None:
    """单轮同步执行模式（--once）：执行标记为 run_in_once 的维护任务、一条待运行 Run 及已注册异步作业后立即退出。"""
    lease_manager = BatchLeaseManager(
        sessions,
        lease_seconds=settings.worker.lease_seconds,
        renew_seconds=settings.worker.lease_renew_seconds,
        redis_enabled=settings.run.redis_enabled,
    )
    try:
        async with open_async_checkpointer(
            checkpoint_path,
            settings=settings.run,
            max_pool_size=2,
        ) as checkpointer:
            if maintenance_factory is not None:
                for task in maintenance_factory(checkpointer):
                    if task.run_in_once:
                        await task.handler()
            lease_manager.start()
            try:
                run = await dispatch_next_run(
                    sessions,
                    checkpoint_path,
                    checkpointer=checkpointer,
                    lease_manager=lease_manager,
                    resolve_tools=resolve_tools,
                    lease_seconds=settings.worker.lease_seconds,
                    settings=settings,
                )
            finally:
                await lease_manager.stop()
            for spec in job_specs:
                job = await spec.claim(worker_id)
                if job is not None:
                    await spec.execute(job, worker_id)
            if run is not None:
                logger.info("运行 {} 结束，状态 {}", run.id, run.state)
            return run
    finally:
        for hook in on_shutdown:
            with suppress(Exception):
                await hook()
