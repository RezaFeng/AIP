# -*- coding: utf-8 -*-
"""独立 Worker 主进程入口（与 app.main 对称）：薄装配插件、异步作业池与分频运维任务。"""

# ruff: noqa: E402

import argparse
import asyncio
from functools import partial
import os
from pathlib import Path
import signal
import sys

from loguru import logger

from app.core.concurrency import QoSLane
from app.core.config import BASE_DIR, BaseConfig, get_config, normalize_env, resolve_env_files
from app.core.settings import AppSettings
from app.core.telemetry import configure_telemetry, shutdown_telemetry
from app.core.tenant import system_cross_tenant_scope
from app.core.worker_logging import WorkerLogCapture


def _exit_on_termination(signum: int, _frame: object) -> None:
    """将启动器的终止信号转为正常异常展开，执行退出时的日志排空。"""
    raise SystemExit(128 + signum)


def configure_worker_logging() -> None:
    """在加载业务模块前收集执行器输出，按容量循环保留最新日志。"""
    env_name = normalize_env(os.getenv("FAST_API_ENV"))
    config = BaseConfig(_env_file=[str(path) for path in resolve_env_files(env_name)])
    if not config.WORKER_LOG_STDOUT:
        log_path = Path(config.WORKER_LOG_FILE).expanduser()
        if not log_path.is_absolute():
            log_path = BASE_DIR / log_path
        WorkerLogCapture(log_path, config.WORKER_LOG_MAX_BYTES)
    signal.signal(signal.SIGTERM, _exit_on_termination)


# 业务模块导入时会初始化数据库日志，因此先重定向输出。
if __name__ == "__main__" and not {"-h", "--help"}.intersection(sys.argv[1:]):
    configure_worker_logging()

from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import AsyncSessionLocal, close_db, engine
from app.services.agents.service import register_agent_governance_plugins
from app.services.artifacts.store import prune_artifacts, register_artifact_plugins
from app.services.automations.dispatcher import (
    dispatch_due_automations,
    prune_automation_dispatches,
    register_automation_plugins,
)
from app.services.mcp.tool_source import register_mcp_tool_source
from app.services.memory.extractor import build_default_memory_model_resolver
from app.services.memory.hooks import build_memory_deps, build_memory_runtime_settings, register_memory_plugins
from app.services.memory.service import (
    MEMORY_EXTRACT_WAKEUP,
    MEMORY_INDEX_WAKEUP,
    MemoryDeps,
    claim_memory_extract_job,
    claim_memory_index_job,
    execute_memory_extract_job,
    execute_memory_index_job,
)
from app.services.projects.hooks import register_project_plugins, register_project_session_digest_updater
from app.services.providers.catalog import register_provider_governance_plugins
from app.services.providers.gateway import RequestContext, shutdown_provider_gateway
from app.services.runs.interrupts import resolve_due_timer_interrupts
from app.services.runs.lifecycle import (
    PostCommitSignals,
    expire_interrupts,
    expire_queued_runs,
    flush_post_commit_signals,
    pop_post_commit_signals,
)
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.sandbox.sessions import (
    SandboxSessionManager,
    get_shared_sandbox_backend,
    hibernate_expired_sandboxes,
    prune_local_tool_directories,
    reconcile_orphan_sandboxes,
    register_sandbox_plugins,
    shutdown_shared_sandbox_backend,
)
from app.services.sessions.blackboard import register_session_blackboard_plugin
from app.services.sessions.delegation import (
    reconcile_pending_delegations,
    register_delegation_plugins,
    set_delegation_artifact_settings,
    set_max_parallel_subagents,
)
from app.services.sessions.inbox import (
    SESSION_INBOX_WAKEUP_REASON,
    claim_due_session_inbox_batch,
    execute_session_inbox_wakeup,
)
from app.services.sessions.service import register_session_plugins, update_session_reply_digest
from app.services.sessions.workspace_tasks import register_workspace_task_plugins
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.spaces.hooks import register_session_digest_updater, register_space_plugins
from app.services.spaces.router import SPACE_ROUTING_WAKEUP_REASON, claim_due_space_routing_job
from app.services.spaces.routing_executor import execute_space_routing_job
from app.services.tools.approval import register_tool_approval_interrupt_handler
from app.services.tools.assembly import make_worker_tool_resolver, register_builtin_tool_sources
from app.services.worker.maintenance import MaintenanceTask, prune_terminal_step_snapshots, reconcile_and_recover_expired_runs
from app.services.worker.monitor import prune_worker_heartbeats
from app.services.worker.runtime import JobSpec, WorkerRuntime, run_worker_once


def _build_worker_memory_deps(app_settings: AppSettings) -> MemoryDeps:
    mem = app_settings.memory
    redis_enabled = app_settings.run.redis_enabled
    return build_memory_deps(
        AsyncSessionLocal,
        dialect_name=engine.dialect.name,
        settings=build_memory_runtime_settings(mem, redis_enabled=redis_enabled),
        model_resolver=build_default_memory_model_resolver(
            AsyncSessionLocal,
            redis_enabled=redis_enabled,
            rerank_enabled=mem.rerank_enabled,
            interactive_context=lambda tid: RequestContext(tenant_id=tid, qos_lane=QoSLane.P0_INTERACTIVE),
            background_context=lambda tid: RequestContext(tenant_id=tid, qos_lane=QoSLane.P2_BACKGROUND),
        ),
    )


def _register_worker_plugins(app_settings: AppSettings | None = None) -> MemoryDeps:
    """幂等装配独立 Worker 所需的全部业务域插件（与 app.main 保持对称）。"""
    effective = app_settings if app_settings is not None else AppSettings()
    if app_settings is not None:
        set_max_parallel_subagents(app_settings.run.max_parallel_subagents)
        set_delegation_artifact_settings(app_settings.artifact)
    register_builtin_tool_sources()
    register_artifact_plugins()
    register_sandbox_plugins()
    register_session_plugins()
    register_session_blackboard_plugin()
    register_delegation_plugins()
    register_workspace_task_plugins()
    register_skill_tool_sources()
    register_mcp_tool_source()
    register_ag_ui_delivery_hook()
    register_tool_approval_interrupt_handler()
    register_automation_plugins(settings=app_settings.automation if app_settings is not None else None)
    register_space_plugins(redis_enabled=app_settings.run.redis_enabled if app_settings is not None else False)
    register_session_digest_updater(update_session_reply_digest)
    register_project_plugins()
    register_project_session_digest_updater(update_session_reply_digest)
    register_agent_governance_plugins()
    register_provider_governance_plugins()
    memory_deps = _build_worker_memory_deps(effective)
    register_memory_plugins(memory_deps)
    return memory_deps


def _build_maintenance_tasks(
    *,
    settings: AppSettings,
    sandbox_manager: SandboxSessionManager,
) -> list[MaintenanceTask]:
    redis_enabled = settings.run.redis_enabled

    async def _maintain_runs() -> None:
        with system_cross_tenant_scope("worker_maintain_runs"):
            reconciled, recovered = await reconcile_and_recover_expired_runs(
                AsyncSessionLocal,
                artifact_settings=settings.artifact,
                redis_enabled=redis_enabled,
                stale_seconds=settings.worker.stale_seconds,
                max_recovery_attempts=settings.worker.max_recovery_attempts,
            )
            signals = PostCommitSignals()
            async with AsyncSessionLocal.begin() as db:
                expired = await expire_interrupts(db)
                timers_resolved = await resolve_due_timer_interrupts(db)
                queue_expired = await expire_queued_runs(db)
                delegations_resolved = await reconcile_pending_delegations(db)
                signals = pop_post_commit_signals(db)
            if signals:
                await flush_post_commit_signals(AsyncSessionLocal, signals, redis_enabled=redis_enabled)
        if reconciled:
            logger.info("已从步骤快照补偿 {} 个已完成运行", reconciled)
        if recovered:
            logger.warning("已回收 {} 个过期运行", recovered)
        if delegations_resolved:
            logger.info("已对账唤醒 {} 个等待中的委派主运行", delegations_resolved)
        if timers_resolved:
            logger.info("已到期唤醒 {} 个休眠定时中断运行", timers_resolved)
        if expired:
            logger.info("已关闭 {} 个到期审批", expired)
        if queue_expired:
            logger.info("已关闭 {} 个排队超时运行", queue_expired)

    async def _maintain_sandboxes() -> None:
        hibernated = await hibernate_expired_sandboxes(
            AsyncSessionLocal,
            backend=sandbox_manager.backend,
            settings=settings,
            limit=32,
        )
        if hibernated["hibernated"] or hibernated["destroyed"] or hibernated.get("recovered_hibernating"):
            logger.info("空闲会话沙箱休眠回收完成：{}", hibernated)
        reconciled_orphans = await reconcile_orphan_sandboxes(
            AsyncSessionLocal,
            backend=sandbox_manager.backend,
            settings=settings,
        )
        if reconciled_orphans["stale_provisioning_recovered"] or reconciled_orphans["orphans_killed"]:
            logger.warning("沙箱控制面对账 GC 清理完成：{}", reconciled_orphans)

    async def _maintain_cluster_gc() -> None:
        with system_cross_tenant_scope("worker_cluster_gc"):
            async with AsyncSessionLocal.begin() as db:
                pruned_hb = await prune_worker_heartbeats(db)
            if pruned_hb:
                logger.info("已清理 {} 条过期执行器心跳", pruned_hb)
            expired_files, orphan_files = await prune_artifacts(
                AsyncSessionLocal,
                settings=settings.artifact,
                redis_enabled=redis_enabled,
            )
            if expired_files or orphan_files:
                logger.info("已清理 {} 个到期文件及 {} 个孤儿文件", expired_files, orphan_files)
            pruned_dispatches = await prune_automation_dispatches(
                AsyncSessionLocal,
                retention_days=settings.automation.dispatch_retention_days,
            )
            if pruned_dispatches:
                logger.info("已清理 {} 条超期自动化触发审计记录", pruned_dispatches)
            snapshot_gc = await prune_terminal_step_snapshots(
                AsyncSessionLocal,
                retention_days=settings.worker.snapshot_retention_days,
                archive_to_s3=settings.worker.snapshot_archive_to_s3,
                artifact_settings=settings.artifact,
            )
            if snapshot_gc.get("snapshots_deleted") or snapshot_gc.get("chunks_deleted"):
                logger.info("终态步骤快照冷热清理完成：{}", snapshot_gc)

    async def _dispatch_automations() -> None:
        dispatched = await dispatch_due_automations(AsyncSessionLocal, settings=settings)
        if dispatched:
            logger.info("已到期派发 {} 次自动化运行", dispatched)

    async def _maintain_local_dirs() -> None:
        local = await prune_local_tool_directories(AsyncSessionLocal, settings=settings.code_sandbox)
        if local["directories"]:
            logger.info("本地工具临时目录清理完成：{}", local["directories"])

    return [
        MaintenanceTask(
            name="runs_lifecycle",
            scope="cluster",
            interval_seconds=10.0,
            timeout_seconds=30.0,
            handler=_maintain_runs,
            run_on_start=True,
            run_in_once=True,
        ),
        MaintenanceTask(
            name="automations_dispatch",
            scope="cluster",
            interval_seconds=float(settings.automation.dispatch_poll_seconds),
            timeout_seconds=30.0,
            handler=_dispatch_automations,
            run_on_start=True,
            run_in_once=True,
        ),
        MaintenanceTask(
            name="sandboxes_hibernate",
            scope="cluster",
            interval_seconds=float(settings.code_sandbox.resource_reconcile_seconds),
            timeout_seconds=90.0,
            handler=_maintain_sandboxes,
        ),
        MaintenanceTask(
            name="cluster_gc",
            scope="cluster",
            interval_seconds=3600.0,
            timeout_seconds=300.0,
            handler=_maintain_cluster_gc,
        ),
        MaintenanceTask(
            name="local_tool_directories",
            scope="local",
            interval_seconds=float(settings.code_sandbox.resource_reconcile_seconds),
            timeout_seconds=60.0,
            handler=_maintain_local_dirs,
        ),
    ]


async def _serve(
    *,
    once: bool,
    idle_seconds: float,
    heartbeat_seconds: float | None,
) -> None:
    config = get_config()
    app_settings = config.to_app_settings()
    effective_heartbeat_seconds = (
        app_settings.worker.heartbeat_seconds if heartbeat_seconds is None else heartbeat_seconds
    )
    memory_deps = _register_worker_plugins(app_settings)
    configure_telemetry(app_settings.telemetry)
    loop = asyncio.get_running_loop()
    terminating_signal: int | None = None

    sandbox_manager = SandboxSessionManager(
        backend=get_shared_sandbox_backend(app_settings),
        settings=app_settings,
        owns_backend=False,
    )
    health_file = Path(config.WORKER_HEALTH_FILE) if config.WORKER_HEALTH_FILE and not once else None
    runtime_dir = Path(config.WORKER_RUNTIME_DIR) if config.WORKER_RUNTIME_DIR and not once else None
    worker_instance_id = config.WORKER_INSTANCE_ID.strip() or None
    resolve_tools = make_worker_tool_resolver(
        AsyncSessionLocal,
        sandbox_manager=sandbox_manager,
        settings=app_settings,
    )
    job_spec_list: list[JobSpec] = [
        JobSpec(
            name="space_routing",
            claim=lambda wid: claim_due_space_routing_job(
                wid,
                sessions=AsyncSessionLocal,
                lease_seconds=app_settings.worker.job_lease_seconds,
            ),
            execute=lambda claim, wid: execute_space_routing_job(
                claim,
                wid,
                sessions=AsyncSessionLocal,
                artifact_settings=app_settings.artifact,
                mcp_settings=app_settings.mcp,
                run_settings=app_settings.run,
                redis_enabled=app_settings.run.redis_enabled,
            ),
            concurrency=4,
            wakeup_reasons=frozenset({SPACE_ROUTING_WAKEUP_REASON}),
            poll_seconds=1.0,
        ),
        JobSpec(
            name="session_inbox",
            claim=lambda wid: claim_due_session_inbox_batch(
                wid,
                sessions=AsyncSessionLocal,
                lease_seconds=app_settings.worker.job_lease_seconds,
            ),
            execute=lambda batch, wid: execute_session_inbox_wakeup(
                batch,
                wid,
                sessions=AsyncSessionLocal,
                mcp_settings=app_settings.mcp,
                run_settings=app_settings.run,
                redis_enabled=app_settings.run.redis_enabled,
            ),
            concurrency=4,
            wakeup_reasons=frozenset({SESSION_INBOX_WAKEUP_REASON}),
            poll_seconds=1.0,
        ),
    ]
    if app_settings.memory.enabled:
        job_spec_list.extend(
            (
                JobSpec(
                    name="memory_extract",
                    claim=partial(claim_memory_extract_job, memory_deps),
                    execute=partial(execute_memory_extract_job, memory_deps),
                    concurrency=app_settings.memory.extract_concurrency,
                    wakeup_reasons=frozenset({MEMORY_EXTRACT_WAKEUP}),
                    poll_seconds=5.0,
                ),
                JobSpec(
                    name="memory_index",
                    claim=partial(claim_memory_index_job, memory_deps),
                    execute=partial(execute_memory_index_job, memory_deps),
                    concurrency=app_settings.memory.index_concurrency,
                    wakeup_reasons=frozenset({MEMORY_INDEX_WAKEUP}),
                    poll_seconds=5.0,
                ),
            )
        )
    job_specs = tuple(job_spec_list)

    async def _shutdown_telemetry_hook() -> None:
        shutdown_telemetry()

    shutdown_hooks = (
        sandbox_manager.aclose,
        shutdown_shared_sandbox_backend,
        shutdown_provider_gateway,
        _shutdown_telemetry_hook,
    )
    maintenance_tasks = _build_maintenance_tasks(
        settings=app_settings,
        sandbox_manager=sandbox_manager,
    )

    runtime: WorkerRuntime | None = None
    if not once:
        runtime = WorkerRuntime(
            AsyncSessionLocal,
            settings=app_settings,
            resolve_tools=resolve_tools,
            idle_seconds=idle_seconds,
            heartbeat_seconds=effective_heartbeat_seconds,
            health_file=health_file,
            runtime_dir=runtime_dir,
            worker_id=worker_instance_id,
            job_specs=job_specs,
            maintenance_tasks=maintenance_tasks,
            on_shutdown=shutdown_hooks,
        )

    def _on_signal(signum: int) -> None:
        nonlocal terminating_signal
        if terminating_signal is None:
            terminating_signal = signum
            if runtime is not None:
                logger.info("收到信号 {}，启动两阶段优雅排空", signum)
                runtime.request_drain()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _on_signal, sig)

    try:
        if config.REDIS_ENABLED:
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
                job_specs=job_specs,
                on_shutdown=shutdown_hooks,
            )
        else:
            assert runtime is not None
            await runtime.run()
        if terminating_signal == signal.SIGTERM:
            raise SystemExit(128 + signal.SIGTERM)
    finally:
        try:
            try:
                await close_redis_connection_pool()
            finally:
                await close_db()
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)


def main() -> None:
    parser = argparse.ArgumentParser(description="运行 Y-Point 独立异步任务执行器")
    parser.add_argument("--once", action="store_true", help="只扫描并处理一轮")
    parser.add_argument("--idle-seconds", type=float, default=2, help="无任务时的轮询间隔秒数")
    parser.add_argument(
        "--heartbeat-seconds",
        type=float,
        default=None,
        help="执行器写入存活心跳的间隔秒数（默认跟随 WORKER_HEARTBEAT_SECONDS）",
    )
    args = parser.parse_args()
    asyncio.run(
        _serve(
            once=args.once,
            idle_seconds=args.idle_seconds,
            heartbeat_seconds=args.heartbeat_seconds,
        )
    )


if __name__ == "__main__":
    main()
