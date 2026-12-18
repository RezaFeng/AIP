"""Worker 运行时核心编排器：多工作负载隔离池、独立唤醒通道与两阶段优雅排空。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import shutil
import time
from typing import Any
from uuid import uuid4

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.settings import AppSettings
from app.core.tenant import unset_tenant_scope
from app.db.session import create_control_plane_sessionmaker
from app.models.run import AgentRun
from app.services.runs.streaming.bus import WakeupChannel, WorkerWakeupSubscription
from app.services.tools.registry import ToolResolver
from app.services.worker.executor import dispatch_next_run, execute_claimed_run
from app.services.worker.lease import BatchLeaseManager
from app.services.worker.maintenance import MaintenanceScheduler, MaintenanceTask
from app.services.worker.monitor import (
    WorkerHeartbeatThread,
    register_worker,
    stop_worker,
    touch_worker,
)
from app.services.worker.queue import ClaimedRun, DatabaseRunQueue, RunQueue


_SAFE_INSTANCE_RE = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_worker_instance_id(raw: str) -> str:
    cleaned = _SAFE_INSTANCE_RE.sub("-", (raw or "").strip()).strip("-.")
    return cleaned[:64] if cleaned else f"worker-{os.getpid()}"


@dataclass(frozen=True, slots=True)
class WorkerRuntimePaths:
    """单个 Worker 实例隔离的运行命名空间（健康文件、就绪标记与专属临时目录）。"""

    instance_id: str
    instance_dir: Path | None
    tmp_dir: Path | None
    health_file: Path | None
    readiness_file: Path | None


def resolve_worker_runtime_paths(
    *,
    worker_id: str,
    runtime_dir: Path | str | None = None,
    health_file: Path | str | None = None,
    instance_id: str | None = None,
) -> WorkerRuntimePaths:
    """计算当前 Worker 独占的健康标识、就绪标记与临时目录路径，杜绝多副本共享目录互相覆盖。"""
    resolved_instance = sanitize_worker_instance_id(instance_id or worker_id)
    raw_runtime = str(runtime_dir).strip() if runtime_dir is not None else ""
    raw_health = str(health_file).strip() if health_file is not None else ""

    if raw_runtime:
        inst_dir = Path(raw_runtime) / f"instance-{resolved_instance}"
        tmp_dir = inst_dir / "tmp"
        resolved_health = Path(raw_health) if raw_health else (inst_dir / "health.json")
        resolved_ready = inst_dir / "ready"
        return WorkerRuntimePaths(
            instance_id=resolved_instance,
            instance_dir=inst_dir,
            tmp_dir=tmp_dir,
            health_file=resolved_health,
            readiness_file=resolved_ready,
        )

    if raw_health:
        hf = Path(raw_health)
        return WorkerRuntimePaths(
            instance_id=resolved_instance,
            instance_dir=None,
            tmp_dir=None,
            health_file=hf,
            readiness_file=hf.parent / f".{resolved_instance}.ready",
        )

    return WorkerRuntimePaths(
        instance_id=resolved_instance,
        instance_dir=None,
        tmp_dir=None,
        health_file=None,
        readiness_file=None,
    )


def read_worker_health_marker(path: Path) -> dict[str, Any] | None:
    """解析 Worker 健康标记文件（兼容新版 JSON 与旧版纯 UUID 文本）。"""
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw:
        return None
    if raw.startswith("{"):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict) and isinstance(parsed.get("worker_id"), str) and parsed["worker_id"].strip():
                return parsed
        except ValueError:
            return None
        return None
    return {"worker_id": raw, "state": "ready"}


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{os.getpid()}.{uuid4().hex[:8]}.tmp"
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, path)


def _unlink_if_owned(path: Path | None, expected_worker_id: str) -> bool:
    """仅当标记文件确属当前 worker_id 时才删除，防止多副本误删其他活跃实例标识。"""
    if path is None or not path.exists():
        return False
    marker = read_worker_health_marker(path)
    if marker is None or marker.get("worker_id") != expected_worker_id:
        return False
    with suppress(OSError):
        path.unlink(missing_ok=True)
        return True
    return False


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
        *,
        settings: AppSettings,
        resolve_tools: ToolResolver,
        idle_seconds: float = 2.0,
        heartbeat_seconds: float | None = None,
        health_file: Path | None = None,
        runtime_dir: Path | None = None,
        run_queue: RunQueue | None = None,
        job_specs: Sequence[JobSpec] = (),
        maintenance_tasks: Sequence[MaintenanceTask] = (),
        on_shutdown: Sequence[Callable[[], Awaitable[None]]] = (),
        worker_id: str | None = None,
        control_sessionmaker_factory: Callable[[], tuple[AsyncEngine, async_sessionmaker[AsyncSession]] | None] | None = None,
    ) -> None:
        resolved_heartbeat = settings.worker.heartbeat_seconds if heartbeat_seconds is None else float(heartbeat_seconds)
        if idle_seconds <= 0 or not 0 < resolved_heartbeat < settings.worker.stale_seconds / 2:
            raise ValueError("空闲轮询间隔或执行器心跳间隔无效")
        self._sessions = sessions
        self._settings = settings
        self._resolve_tools = resolve_tools
        self._idle_seconds = idle_seconds
        self._heartbeat_seconds = resolved_heartbeat
        self._run_queue = run_queue or DatabaseRunQueue(
            sessions,
            max_parallel_subagents=settings.run.max_parallel_subagents,
        )
        self._job_specs = tuple(job_specs)
        self._maintenance_tasks = tuple(maintenance_tasks)
        self._on_shutdown = tuple(on_shutdown)
        self.worker_id = worker_id or (settings.worker.instance_id.strip() or str(uuid4()))
        resolved_runtime_dir = runtime_dir if runtime_dir is not None else (Path(settings.worker.runtime_dir) if settings.worker.runtime_dir.strip() else None)
        self._paths = resolve_worker_runtime_paths(
            worker_id=self.worker_id,
            runtime_dir=resolved_runtime_dir,
            health_file=health_file,
            instance_id=settings.worker.instance_id.strip() or self.worker_id,
        )
        self._health_file = self._paths.health_file
        self._control_sessionmaker_factory = control_sessionmaker_factory or self._default_control_sessionmaker_factory

        self._drain_event = asyncio.Event()
        self._running_runs: dict[asyncio.Task[AgentRun | None], str] = {}

    @property
    def runtime_paths(self) -> WorkerRuntimePaths:
        return self._paths

    def _write_health_state(self, state: str) -> None:
        if self._paths.health_file is None:
            return
        payload: dict[str, Any] = {
            "worker_id": self.worker_id,
            "instance_id": self._paths.instance_id,
            "pid": os.getpid(),
            "state": state,
        }
        if self._paths.readiness_file is not None:
            payload["readiness_file"] = str(self._paths.readiness_file)
        if self._paths.tmp_dir is not None:
            payload["tmp_dir"] = str(self._paths.tmp_dir)
        _atomic_write_text(self._paths.health_file, json.dumps(payload, ensure_ascii=False))

    def _mark_ready(self) -> None:
        if self._paths.tmp_dir is not None:
            self._paths.tmp_dir.mkdir(parents=True, exist_ok=True)
        self._write_health_state("ready")
        if self._paths.readiness_file is not None:
            _atomic_write_text(self._paths.readiness_file, self.worker_id)

    def _revoke_readiness_for_drain(self) -> None:
        """停止认领进入排空时立即撤销就绪标记，保留存活健康文件直到排空完成。"""
        _unlink_if_owned(self._paths.readiness_file, self.worker_id)
        if self._paths.health_file is not None:
            with suppress(OSError):
                self._write_health_state("draining")

    def _cleanup_own_runtime_namespace(self) -> None:
        """排空结束后仅清理属于本 worker_id 的健康标记、就绪标记与专属临时目录。"""
        _unlink_if_owned(self._paths.readiness_file, self.worker_id)
        _unlink_if_owned(self._paths.health_file, self.worker_id)
        if self._paths.tmp_dir is not None and self._paths.tmp_dir.is_dir():
            shutil.rmtree(self._paths.tmp_dir, ignore_errors=True)
        if self._paths.instance_dir is not None and self._paths.instance_dir.is_dir():
            with suppress(OSError):
                self._paths.instance_dir.rmdir()

    def _default_control_sessionmaker_factory(
        self,
    ) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]] | None:
        bind = self._sessions.kw.get("bind")
        database_url: str | None = None
        if isinstance(bind, AsyncEngine):
            database_url = bind.url.render_as_string(hide_password=False)
        return create_control_plane_sessionmaker(
            pool_timeout=self._settings.worker.control_pool_timeout_seconds,
            database_url=database_url,
        )

    def _workload_state_snapshot(self) -> tuple[int, bool]:
        return len(self._running_runs), self._drain_event.is_set()

    def request_drain(self) -> None:
        """触发两阶段优雅停机（Phase 1：立即撤销就绪、停止接新、保持存活心跳等待存量完成）。"""
        self._drain_event.set()
        self._revoke_readiness_for_drain()

    @property
    def active_run_count(self) -> int:
        return len(self._running_runs)

    async def _dispatch_runs_loop(
        self,
        channel: WakeupChannel,
        lease_manager: BatchLeaseManager,
    ) -> None:
        with unset_tenant_scope():
            concurrency = self._settings.worker.run_concurrency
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
                                worker_id=self.worker_id,
                                redis_enabled=redis_enabled,
                            )
                            for claimed in claimed_batch:
                                run_id = claimed.run.id
                                task = asyncio.create_task(
                                    execute_claimed_run(
                                        self._sessions,
                                        claimed,
                                        lease_manager=lease_manager,
                                        resolve_tools=self._resolve_tools,
                                        settings=self._settings,
                                        drain_event=self._drain_event,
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
        """启动独立控制面心跳线程、控制总线、轻量取消监督表、多工作负载池与分频运维调度器。"""
        heartbeat_thread: WorkerHeartbeatThread | None = None
        scheduler: MaintenanceScheduler | None = None
        job_pools: list[BackgroundJobPool] = []

        async with self._sessions.begin() as db:
            await register_worker(
                db,
                self.worker_id,
                max_concurrency=self._settings.worker.run_concurrency,
            )
        self._mark_ready()

        heartbeat_thread = WorkerHeartbeatThread(
            worker_id=self.worker_id,
            main_loop=asyncio.get_running_loop(),
            control_sessionmaker_factory=self._control_sessionmaker_factory,
            fallback_sessions=self._sessions,
            heartbeat_seconds=self._heartbeat_seconds,
            max_loop_lag_seconds=self._settings.worker.max_loop_lag_seconds,
            get_workload_state=self._workload_state_snapshot,
        )
        heartbeat_thread.start()
        lease_manager = BatchLeaseManager(
            self._sessions,
            cancel_poll_seconds=self._settings.worker.cancel_poll_seconds,
            redis_enabled=self._settings.run.redis_enabled,
        )

        try:
            async with WorkerWakeupSubscription(
                redis_enabled=self._settings.run.redis_enabled,
                on_cancel=lambda rid: (lease_manager.cancel_run(rid), None)[1],
            ) as wakeup:
                lease_manager.start()
                scheduler = MaintenanceScheduler(
                    self._sessions,
                    worker_id=self.worker_id,
                    tasks=self._maintenance_tasks,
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
                    "执行器已启动 worker_id={} run_concurrency={}",
                    self.worker_id,
                    self._settings.worker.run_concurrency,
                )
                try:
                    await self._dispatch_runs_loop(run_channel, lease_manager)
                finally:
                    # 停机顺序：先停认领并撤销就绪 -> 停运维调度 -> 限时排空并交还在跑任务 -> 停止租约监听并封闭回调
                    self._drain_event.set()
                    self._revoke_readiness_for_drain()
                    if scheduler is not None:
                        await scheduler.stop()
                    await self._drain_active_workloads(job_pools)
                    await lease_manager.stop()
        finally:
            for hook in self._on_shutdown:
                with suppress(Exception):
                    await hook()
            if heartbeat_thread is not None:
                await asyncio.to_thread(heartbeat_thread.stop, timeout=5.0)
            try:
                async with self._sessions.begin() as db:
                    await stop_worker(db, self.worker_id)
            except Exception as exc:
                logger.error("执行器退出状态写入失败：{}", type(exc).__name__)
            self._cleanup_own_runtime_namespace()


async def run_worker_once(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: AppSettings,
    resolve_tools: ToolResolver,
    maintenance_tasks: Sequence[MaintenanceTask] = (),
    job_specs: Sequence[JobSpec] = (),
    on_shutdown: Sequence[Callable[[], Awaitable[None]]] = (),
    worker_id: str = "worker-once",
) -> AgentRun | None:
    """单轮同步执行模式（--once）：执行标记为 run_in_once 的维护任务、一条待运行 Run 及已注册异步作业后立即退出。"""
    with unset_tenant_scope():
        lease_manager = BatchLeaseManager(
            sessions,
            cancel_poll_seconds=settings.worker.cancel_poll_seconds,
            redis_enabled=settings.run.redis_enabled,
        )
        try:
            for task in maintenance_tasks:
                if task.run_in_once:
                    await task.handler()
            lease_manager.start()
            try:
                run = await dispatch_next_run(
                    sessions,
                    lease_manager=lease_manager,
                    resolve_tools=resolve_tools,
                    worker_id=worker_id,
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
