# -*- coding: utf-8 -*-
"""独立 Worker 主进程入口：薄装配插件、异步作业池与分频运维任务。"""

# ruff: noqa: E402
import argparse
import asyncio
from functools import partial
import os
from pathlib import Path
from typing import Any
import signal
import sys
from loguru import logger
from app.core.config import BASE_DIR, BaseConfig, get_config, normalize_env, resolve_env_files
from app.core.schema_cache import install_function_schema_cache
from app.core.settings import AppSettings
from app.core.telemetry import configure_telemetry, shutdown_telemetry
from app.core.tenant import system_cross_tenant_scope
from app.core.worker_logging import WorkerLogCapture


def _exit_on_termination(signum: int, _frame: object) -> None:
    raise SystemExit(128 + signum)


def configure_worker_logging() -> None:
    env_name = normalize_env(os.getenv("FAST_API_ENV"))
    config = BaseConfig(_env_file=[str(path) for path in resolve_env_files(env_name)])
    if not config.WORKER_LOG_STDOUT:
        log_path = Path(config.WORKER_LOG_FILE).expanduser()
        WorkerLogCapture(log_path if log_path.is_absolute() else BASE_DIR / log_path, config.WORKER_LOG_MAX_BYTES)
    signal.signal(signal.SIGTERM, _exit_on_termination)


if __name__ == "__main__" and not {"-h", "--help"}.intersection(sys.argv[1:]):
    configure_worker_logging()
from app.composition import assemble_plugins
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import AsyncSessionLocal, close_db, engine
from app.services.artifacts.store import prune_artifacts
from app.services.automations.dispatcher import dispatch_due_automations, prune_automation_dispatches
from app.services.memory.service import (
    MEMORY_EXTRACT_WAKEUP,
    MEMORY_INDEX_WAKEUP,
    MemoryDeps,
    claim_memory_extract_job,
    claim_memory_index_job,
    execute_memory_extract_job,
    execute_memory_index_job,
)
from app.services.providers.gateway import (
    invalidate_provider_client,
    invalidate_provider_client_sync,
    shutdown_provider_gateway,
    sync_provider_pool_versions_from_db,
)
from app.services.runtime.interrupts import resolve_due_timer_interrupts
from app.services.runtime.lifecycle import (
    expire_interrupts,
    expire_queued_runs,
    flush_post_commit_signals,
    pop_post_commit_signals,
)
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    get_shared_sandbox_backend,
    hibernate_expired_sandboxes,
    prune_local_tool_directories,
    reconcile_orphan_sandboxes,
    shutdown_shared_sandbox_backend,
)
from app.services.sessions.delegation import reconcile_pending_delegations
from app.services.sessions.inbox import SESSION_INBOX_WAKEUP_REASON, claim_due_session_inbox_batch, execute_session_inbox_wakeup
from app.services.spaces.router import SPACE_ROUTING_WAKEUP_REASON, claim_due_space_routing_job
from app.services.spaces.routing_executor import execute_space_routing_job
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.worker.maintenance import MaintenanceTask, prune_terminal_step_snapshots, reconcile_and_recover_expired_runs
from app.services.worker.monitor import prune_worker_heartbeats
from app.services.worker.scheduler import JobSpec, WorkerRuntime, run_worker_once


def _register_worker_plugins(app_settings: AppSettings | None = None) -> MemoryDeps:
    assembled = assemble_plugins(role="worker", settings=app_settings, sessions=AsyncSessionLocal, dialect_name=engine.dialect.name)
    assert assembled.memory_deps is not None
    return assembled.memory_deps


def _build_maintenance_tasks(*, settings: AppSettings, sandbox_manager: SandboxSessionManager) -> list[MaintenanceTask]:
    async def _maintain_runs() -> None:
        with system_cross_tenant_scope("worker_maintain_runs"):
            _, recovered = await reconcile_and_recover_expired_runs(
                AsyncSessionLocal, stale_seconds=settings.worker.stale_seconds, max_recovery_attempts=settings.worker.max_recovery_attempts
            )
            async with AsyncSessionLocal.begin() as db:
                expired = await expire_interrupts(db)
                timers = await resolve_due_timer_interrupts(db)
                q_exp = await expire_queued_runs(db)
                deleg = await reconcile_pending_delegations(db)
                signals = pop_post_commit_signals(db)
            if signals:
                await flush_post_commit_signals(AsyncSessionLocal, signals)
        if any((recovered, expired, timers, q_exp, deleg)):
            logger.info("运行维护完成 recovered={} timers={} expired={} queue_exp={} deleg={}", recovered, timers, expired, q_exp, deleg)

    async def _maintain_sandboxes() -> None:
        hib = await hibernate_expired_sandboxes(AsyncSessionLocal, backend=sandbox_manager.backend, settings=settings, limit=32)
        orph = await reconcile_orphan_sandboxes(AsyncSessionLocal, backend=sandbox_manager.backend, settings=settings)
        if hib.get("hibernated") or hib.get("destroyed") or orph.get("orphans_killed"):
            logger.info("沙箱维护完成 hibernate={} orphans={}", hib, orph)

    async def _maintain_cluster_gc() -> None:
        with system_cross_tenant_scope("worker_cluster_gc"):
            async with AsyncSessionLocal.begin() as db:
                hb = await prune_worker_heartbeats(db)
            exp_f, orph_f = await prune_artifacts(AsyncSessionLocal, settings=settings.artifact)
            disp = await prune_automation_dispatches(AsyncSessionLocal, retention_days=settings.automation.dispatch_retention_days)
            snap_gc = await prune_terminal_step_snapshots(AsyncSessionLocal, retention_days=settings.worker.snapshot_retention_days)
        if any((hb, exp_f, orph_f, disp, snap_gc.get("snapshots_deleted"), snap_gc.get("chunks_deleted"))):
            logger.info("集群 GC 完成 hb={} artifacts=({},{}) disp={} snaps={}", hb, exp_f, orph_f, disp, snap_gc)

    async def _dispatch_automations() -> None:
        if n := await dispatch_due_automations(AsyncSessionLocal, settings=settings):
            logger.info("已到期派发 {} 次自动化运行", n)

    async def _maintain_local_dirs() -> None:
        local = await prune_local_tool_directories(AsyncSessionLocal, settings=settings.code_sandbox)
        if local["directories"]:
            logger.info("本地工具临时目录清理完成：{}", local["directories"])

    async def _maintain_provider_pool_versions() -> None:
        if (n := await sync_provider_pool_versions_from_db(AsyncSessionLocal)) > 0:
            logger.info("供应商连接池版本对账已失效 {} 个供应商", n)

    reconcile_s = float(settings.code_sandbox.resource_reconcile_seconds)
    return [
        MaintenanceTask("runs_lifecycle", "cluster", 10.0, 30.0, _maintain_runs, run_on_start=True, run_in_once=True),
        MaintenanceTask(
            "automations_dispatch",
            "cluster",
            float(settings.automation.dispatch_poll_seconds),
            30.0,
            _dispatch_automations,
            run_on_start=True,
            run_in_once=True,
        ),
        MaintenanceTask("sandboxes_hibernate", "cluster", reconcile_s, 90.0, _maintain_sandboxes),
        MaintenanceTask("cluster_gc", "cluster", 3600.0, 300.0, _maintain_cluster_gc),
        MaintenanceTask("local_tool_directories", "local", reconcile_s, 60.0, _maintain_local_dirs),
        MaintenanceTask("provider_pool_version_sync", "local", 60.0, 30.0, _maintain_provider_pool_versions),
    ]


async def _serve(*, once: bool, idle_seconds: float, heartbeat_seconds: float | None) -> None:
    install_function_schema_cache()
    config = get_config()
    app_settings = config.to_app_settings()
    memory_deps = _register_worker_plugins(app_settings)
    configure_telemetry(app_settings.telemetry)
    loop = asyncio.get_running_loop()
    terminating_signal: int | None = None
    sandbox_manager = SandboxSessionManager(backend=get_shared_sandbox_backend(app_settings), settings=app_settings, owns_backend=False)
    resolve_tools = make_worker_tool_resolver(AsyncSessionLocal, sandbox_manager=sandbox_manager, settings=app_settings)
    jobs: list[JobSpec] = [
        JobSpec(
            "space_routing",
            lambda wid: claim_due_space_routing_job(wid, sessions=AsyncSessionLocal, lease_seconds=app_settings.worker.job_lease_seconds),
            lambda c, wid: execute_space_routing_job(
                c, wid, sessions=AsyncSessionLocal, artifact_settings=app_settings.artifact, mcp_settings=app_settings.mcp, run_settings=app_settings.run
            ),
            concurrency=4,
            wakeup_reasons=frozenset({SPACE_ROUTING_WAKEUP_REASON}),
            poll_seconds=1.0,
        ),
        JobSpec(
            "session_inbox",
            lambda wid: claim_due_session_inbox_batch(wid, sessions=AsyncSessionLocal, lease_seconds=app_settings.worker.job_lease_seconds),
            lambda b, wid: execute_session_inbox_wakeup(
                b, wid, sessions=AsyncSessionLocal, mcp_settings=app_settings.mcp, run_settings=app_settings.run, artifact_settings=app_settings.artifact
            ),
            concurrency=4,
            wakeup_reasons=frozenset({SESSION_INBOX_WAKEUP_REASON}),
            poll_seconds=1.0,
        ),
    ]
    if app_settings.memory.enabled:
        jobs.extend(
            (
                JobSpec(
                    "memory_extract",
                    partial(claim_memory_extract_job, memory_deps),
                    partial(execute_memory_extract_job, memory_deps),
                    concurrency=app_settings.memory.extract_concurrency,
                    wakeup_reasons=frozenset({MEMORY_EXTRACT_WAKEUP}),
                    poll_seconds=5.0,
                ),
                JobSpec(
                    "memory_index",
                    partial(claim_memory_index_job, memory_deps),
                    partial(execute_memory_index_job, memory_deps),
                    concurrency=app_settings.memory.index_concurrency,
                    wakeup_reasons=frozenset({MEMORY_INDEX_WAKEUP}),
                    poll_seconds=5.0,
                ),
            )
        )

    async def _shutdown_telemetry_hook() -> None:
        shutdown_telemetry()

    shutdown_hooks = (sandbox_manager.aclose, shutdown_shared_sandbox_backend, shutdown_provider_gateway, _shutdown_telemetry_hook)
    maintenance_tasks = _build_maintenance_tasks(settings=app_settings, sandbox_manager=sandbox_manager)
    bg_tasks: set[asyncio.Task[object]] = set()

    def _spawn(coro: Any) -> None:
        t = asyncio.create_task(coro)
        bg_tasks.add(t)
        t.add_done_callback(bg_tasks.discard)

    def _on_provider_invalidate(provider_id: int, abort_active: bool, reason: str, revoked_version: int | None) -> None:
        invalidate_provider_client_sync(provider_id, abort_active=abort_active, reason=reason, revoked_version=revoked_version)
        _spawn(invalidate_provider_client(provider_id, abort_active=abort_active, reason=reason, revoked_version=revoked_version))

    runtime = (
        None
        if once
        else WorkerRuntime(
            AsyncSessionLocal,
            settings=app_settings,
            resolve_tools=resolve_tools,
            idle_seconds=idle_seconds,
            heartbeat_seconds=app_settings.worker.heartbeat_seconds if heartbeat_seconds is None else heartbeat_seconds,
            health_file=Path(config.WORKER_HEALTH_FILE) if config.WORKER_HEALTH_FILE else None,
            runtime_dir=Path(config.WORKER_RUNTIME_DIR) if config.WORKER_RUNTIME_DIR else None,
            worker_id=config.WORKER_INSTANCE_ID.strip() or None,
            job_specs=tuple(jobs),
            maintenance_tasks=maintenance_tasks,
            on_shutdown=shutdown_hooks,
            on_provider_invalidate=_on_provider_invalidate,
            on_control_resync=lambda: _spawn(sync_provider_pool_versions_from_db(AsyncSessionLocal)),
        )
    )

    def _on_signal(signum: int) -> None:
        nonlocal terminating_signal
        if terminating_signal is None:
            terminating_signal = signum
            if runtime is not None:
                logger.info("收到信号 {}，启动优雅排空", signum)
                runtime.request_drain()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _on_signal, sig)
    try:
        try:
            await create_redis_connection_pool()
        except (ValueError, RuntimeError) as exc:
            logger.warning("Redis 连接初始化失败：{}", type(exc).__name__)
        if once:
            await run_worker_once(
                AsyncSessionLocal,
                settings=app_settings,
                resolve_tools=resolve_tools,
                maintenance_tasks=maintenance_tasks,
                job_specs=tuple(jobs),
                on_shutdown=shutdown_hooks,
            )
        else:
            assert runtime is not None
            await runtime.run()
        if terminating_signal == signal.SIGTERM:
            raise SystemExit(128 + signal.SIGTERM)
    finally:
        try:
            await close_redis_connection_pool()
        finally:
            await close_db()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)


def main() -> None:
    parser = argparse.ArgumentParser(description="运行 Loom 独立异步任务执行器")
    parser.add_argument("--once", action="store_true", help="只扫描并处理一轮")
    parser.add_argument("--idle-seconds", type=float, default=2, help="无任务时的轮询间隔秒数")
    parser.add_argument("--heartbeat-seconds", type=float, default=None, help="心跳间隔秒数")
    args = parser.parse_args()
    asyncio.run(_serve(once=args.once, idle_seconds=args.idle_seconds, heartbeat_seconds=args.heartbeat_seconds))


if __name__ == "__main__":
    main()
