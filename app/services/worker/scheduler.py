"""Worker 运行时核心编排器：多工作负载隔离池、独立唤醒通道与两阶段优雅排空。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import shutil
import time
from typing import Any
from uuid import uuid4

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import AppSettings, read_worker_health_marker, resolve_worker_runtime_paths
from app.core.telemetry import harness_span
from app.core.tenant import unset_tenant_scope
from app.models.run import AgentRun
from app.services.runtime.streaming.bus import ProviderInvalidateCallback, WakeupChannel, WorkerWakeupSubscription
from app.services.tools.bindings import ToolResolver
from app.services.worker.admission import BatchLeaseManager, DatabaseRunQueue, RunQueue
from app.services.worker.executor import dispatch_next_run, execute_claimed_run
from app.services.worker.maintenance import MaintenanceScheduler, MaintenanceTask
from app.services.worker.monitor import WorkerHeartbeatLoop, register_worker, stop_worker, touch_worker


def _write_marker_file(path: Path | None, payload: dict[str, Any]) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{uuid4().hex[:8]}.tmp"
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def _unlink_if_owned(path: Path | None, expected_worker_id: str) -> None:
    if path is not None and path.exists() and (m := read_worker_health_marker(path)) is not None and m.get("worker_id") == expected_worker_id:
        with suppress(OSError):
            path.unlink(missing_ok=True)


async def _wait_tasks_or_wake(tasks: set[asyncio.Task], wake_coro: Any | None, timeout: float) -> set[asyncio.Task]:
    wt = asyncio.create_task(wake_coro) if wake_coro is not None else None
    try:
        done, _ = await asyncio.wait(tasks | ({wt} if wt else set()), timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        return {t for t in done if t is not wt}
    finally:
        if wt is not None and not wt.done():
            wt.cancel()
            with suppress(asyncio.CancelledError):
                await wt


@dataclass(frozen=True, slots=True)
class JobSpec:
    name: str
    claim: Callable[[str], Awaitable[Any | None]]
    execute: Callable[[Any, str], Awaitable[Any]]
    concurrency: int = 1
    wakeup_reasons: frozenset[str] = field(default_factory=frozenset)
    poll_seconds: float = 5.0


class BackgroundJobPool:
    def __init__(self, spec: JobSpec, *, worker_id: str, channel: WakeupChannel) -> None:
        self._spec, self._worker_id, self._channel = spec, worker_id, channel
        self._conc, self._running, self._stop, self._loop_task = max(1, int(spec.concurrency)), set(), asyncio.Event(), None

    active_count = property(lambda self: len(self._running))

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._stop.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name=f"worker-job-pool-{self._spec.name}")

    def begin_drain(self) -> None:
        self._stop.set()

    async def wait_drained(self, timeout: float) -> bool:
        self._stop.set()
        if self._loop_task is not None and not self._loop_task.done():
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
        return True if not self._running else not (await asyncio.wait(self._running, timeout=max(0.0, timeout)))[1]

    async def force_stop(self) -> None:
        await self.wait_drained(0.0)
        for t in list(self._running):
            t.cancel()
        if self._running:
            await asyncio.gather(*self._running, return_exceptions=True)
            self._running.clear()

    async def _exec(self, job: Any) -> None:
        try:
            await self._spec.execute(job, self._worker_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("异步作业 {} 执行失败：{}", self._spec.name, type(exc).__name__)

    async def _run_loop(self) -> None:
        st = asyncio.create_task(self._stop.wait())
        try:
            while not self._stop.is_set():
                while len(self._running) < self._conc and not self._stop.is_set():
                    try:
                        job = await self._spec.claim(self._worker_id)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.error("异步作业 {} 领取失败：{}", self._spec.name, type(exc).__name__)
                        break
                    if job is None:
                        break
                    t = asyncio.create_task(self._exec(job), name=f"worker-job-{self._spec.name}")
                    self._running.add(t)
                    t.add_done_callback(self._running.discard)
                if self._stop.is_set():
                    break
                wake = self._channel.wait(timeout=self._spec.poll_seconds) if len(self._running) < self._conc else None
                await _wait_tasks_or_wake(set(self._running) | {st}, wake, self._spec.poll_seconds)
        finally:
            st.cancel()
            with suppress(asyncio.CancelledError):
                await st


class WorkerRuntime:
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
        on_provider_invalidate: ProviderInvalidateCallback | None = None,
        on_control_resync: Callable[[], None] | None = None,
        worker_id: str | None = None,
        **_: Any,
    ) -> None:
        hb = settings.worker.heartbeat_seconds if heartbeat_seconds is None else float(heartbeat_seconds)
        if idle_seconds <= 0 or not 0 < hb < settings.worker.stale_seconds / 2:
            raise ValueError("空闲轮询间隔或执行器心跳间隔无效")
        self._sessions, self._settings, self._resolve_tools, self._idle_seconds, self._hb_seconds = sessions, settings, resolve_tools, idle_seconds, hb
        self._run_queue = run_queue or DatabaseRunQueue(sessions, max_parallel_subagents=settings.run.max_parallel_subagents)
        self._job_specs, self._maint_tasks, self._on_shutdown = tuple(job_specs), tuple(maintenance_tasks), tuple(on_shutdown)
        self._on_provider_invalidate, self._on_control_resync = on_provider_invalidate, on_control_resync
        self.worker_id = worker_id or (settings.worker.instance_id.strip() or str(uuid4()))
        rt_dir = runtime_dir if runtime_dir is not None else (Path(settings.worker.runtime_dir) if settings.worker.runtime_dir.strip() else None)
        self._paths = resolve_worker_runtime_paths(
            worker_id=self.worker_id, runtime_dir=rt_dir, health_file=health_file, instance_id=settings.worker.instance_id.strip() or self.worker_id
        )
        self._drain_event, self._running_runs = asyncio.Event(), {}

    runtime_paths = property(lambda self: self._paths)
    active_run_count = property(lambda self: len(self._running_runs))

    def _marker_payload(self, state: str) -> dict[str, Any]:
        p: dict[str, Any] = {"worker_id": self.worker_id, "instance_id": self._paths.instance_id, "pid": os.getpid(), "state": state}
        if self._paths.readiness_file:
            p["readiness_file"] = str(self._paths.readiness_file)
        if self._paths.tmp_dir:
            p["tmp_dir"] = str(self._paths.tmp_dir)
        return p

    def _revoke_readiness(self) -> None:
        _unlink_if_owned(self._paths.readiness_file, self.worker_id)
        with suppress(OSError):
            _write_marker_file(self._paths.health_file, self._marker_payload("draining"))

    def _cleanup_runtime_dir(self) -> None:
        _unlink_if_owned(self._paths.readiness_file, self.worker_id)
        _unlink_if_owned(self._paths.health_file, self.worker_id)
        if self._paths.tmp_dir is not None and self._paths.tmp_dir.is_dir():
            shutil.rmtree(self._paths.tmp_dir, ignore_errors=True)
        if self._paths.instance_dir is not None and self._paths.instance_dir.is_dir():
            with suppress(OSError):
                self._paths.instance_dir.rmdir()

    def request_drain(self) -> None:
        self._drain_event.set()
        self._revoke_readiness()

    async def _dispatch_runs_loop(self, channel: WakeupChannel, lease_manager: BatchLeaseManager) -> None:
        with unset_tenant_scope():
            conc, dt = self._settings.worker.run_concurrency, asyncio.create_task(self._drain_event.wait())
            try:
                while not self._drain_event.is_set():
                    if (slots := conc - len(self._running_runs)) > 0:
                        try:
                            claimed = await self._run_queue.claim_batch(
                                slots, include_approved=True, exclude_ids=self._running_runs.values(), worker_id=self.worker_id
                            )
                            if claimed:
                                with harness_span("loom.worker.dispatch") as span:
                                    span.set_attributes(
                                        {
                                            "loom.worker.id": self.worker_id,
                                            "loom.worker.claimed": len(claimed),
                                            "loom.worker.utilization": (len(self._running_runs) + len(claimed)) / conc,
                                        }
                                    )
                            for c in claimed:
                                t = asyncio.create_task(
                                    execute_claimed_run(
                                        self._sessions,
                                        c,
                                        lease_manager=lease_manager,
                                        resolve_tools=self._resolve_tools,
                                        settings=self._settings,
                                        drain_event=self._drain_event,
                                    ),
                                    name=f"worker-run-{c.run.id[:8]}",
                                )
                                self._running_runs[t] = c.run.id
                        except Exception as exc:
                            logger.error("运行队列扫描失败：{}", type(exc).__name__)
                    if self._drain_event.is_set():
                        break
                    wake = channel.wait(timeout=self._idle_seconds) if len(self._running_runs) < conc else None
                    for t in await _wait_tasks_or_wake(set(self._running_runs) | {dt}, wake, self._idle_seconds):
                        if t is not dt:
                            self._running_runs.pop(t, "")
                            with suppress(Exception, asyncio.CancelledError):
                                if (run := t.result()) is not None:
                                    logger.info("运行 {} 结束，状态 {}", run.id, run.state)
            finally:
                dt.cancel()
                with suppress(asyncio.CancelledError):
                    await dt

    async def _drain_workloads(self, pools: list[BackgroundJobPool]) -> None:
        deadline = time.monotonic() + float(self._settings.worker.drain_seconds)
        with suppress(Exception):
            async with self._sessions.begin() as db:
                await touch_worker(db, self.worker_id, active_runs=self.active_run_count, draining=True)
        for p in pools:
            p.begin_drain()
        while self._running_runs and (rem := deadline - time.monotonic()) > 0:
            done, _ = await asyncio.wait(set(self._running_runs), timeout=rem, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                self._running_runs.pop(t, "")
        await asyncio.gather(*(p.wait_drained(max(0.0, deadline - time.monotonic())) for p in pools))
        for t in list(self._running_runs):
            t.cancel()
        if self._running_runs:
            await asyncio.gather(*list(self._running_runs), return_exceptions=True)
            self._running_runs.clear()
        for p in pools:
            await p.force_stop()

    async def run(self) -> None:
        async with self._sessions.begin() as db:
            await register_worker(db, self.worker_id, max_concurrency=self._settings.worker.run_concurrency)
        if self._paths.tmp_dir is not None:
            self._paths.tmp_dir.mkdir(parents=True, exist_ok=True)
        ready = self._marker_payload("ready")
        _write_marker_file(self._paths.health_file, ready)
        _write_marker_file(self._paths.readiness_file, ready)
        hb = WorkerHeartbeatLoop(
            worker_id=self.worker_id,
            sessions=self._sessions,
            heartbeat_seconds=self._hb_seconds,
            get_workload_state=lambda: (len(self._running_runs), self._drain_event.is_set()),
        )
        hb.start()
        lm = BatchLeaseManager(self._sessions, cancel_poll_seconds=self._settings.worker.cancel_poll_seconds)
        sched, pools = None, []
        try:
            async with WorkerWakeupSubscription(
                on_cancel=lambda rid: (lm.cancel_run(rid), None)[1],
                on_provider_invalidate=self._on_provider_invalidate,
                on_control_resync=self._on_control_resync,
            ) as wakeup:
                lm.start()
                sched = MaintenanceScheduler(
                    self._sessions, worker_id=self.worker_id, tasks=self._maint_tasks, lease_ttl_seconds=self._settings.worker.maintenance_lease_seconds
                )
                sched.start()
                jr = frozenset().union(*(s.wakeup_reasons for s in self._job_specs))
                for s in self._job_specs:
                    p = BackgroundJobPool(s, worker_id=self.worker_id, channel=wakeup.channel(reasons=s.wakeup_reasons or None))
                    p.start()
                    pools.append(p)
                try:
                    await self._dispatch_runs_loop(wakeup.channel(exclude_reasons=jr), lm)
                finally:
                    self._drain_event.set()
                    self._revoke_readiness()
                    if sched is not None:
                        await sched.stop()
                    await self._drain_workloads(pools)
                    await lm.stop()
        finally:
            for hook in self._on_shutdown:
                with suppress(Exception):
                    await hook()
            await hb.stop()
            with suppress(Exception):
                async with self._sessions.begin() as db:
                    await stop_worker(db, self.worker_id)
            self._cleanup_runtime_dir()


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
    with unset_tenant_scope():
        lm = BatchLeaseManager(sessions, cancel_poll_seconds=settings.worker.cancel_poll_seconds)
        try:
            for task in maintenance_tasks:
                if task.run_in_once:
                    await task.handler()
            lm.start()
            try:
                run = await dispatch_next_run(sessions, lease_manager=lm, resolve_tools=resolve_tools, worker_id=worker_id, settings=settings)
            finally:
                await lm.stop()
            for spec in job_specs:
                if (job := await spec.claim(worker_id)) is not None:
                    await spec.execute(job, worker_id)
            return run
        finally:
            for hook in on_shutdown:
                with suppress(Exception):
                    await hook()
