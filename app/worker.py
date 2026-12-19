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

from app.composition import assemble_plugins
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import AsyncSessionLocal, close_db, engine
from app.services.artifacts.store import prune_artifacts
from app.services.automations.dispatcher import (
    dispatch_due_automations,
    prune_automation_dispatches,
)
from app.services.memory.service import (
    MEMORY_EXTRACT_WAKEUP,
    MEMORY_INDEX_WAKEUP,
    MemoryDeps,
    claim_memory_extract_job,
    claim_memory_index_job,
    execute_memory_extract_job,
    execute_memory_index_job,
    list_memory_reconcile_tenant_ids,
    reconcile_memory_projections,
)
from app.services.providers.gateway import (
    invalidate_provider_client,
    invalidate_provider_client_sync,
    shutdown_provider_gateway,
    sync_provider_pool_versions_from_db,
)
from app.services.runtime.interrupts import resolve_due_timer_interrupts
from app.services.runtime.lifecycle import (
    PostCommitSignals,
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
from app.services.sandbox.workspace import reconcile_pending_isolated_workspace_commits
from app.services.sessions.delegation import reconcile_pending_delegations
from app.services.sessions.inbox import (
    SESSION_INBOX_WAKEUP_REASON,
    claim_due_session_inbox_batch,
    execute_session_inbox_wakeup,
)
from app.services.spaces.router import SPACE_ROUTING_WAKEUP_REASON, claim_due_space_routing_job
from app.services.spaces.routing_executor import execute_space_routing_job
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.worker.maintenance import (
    MaintenanceTask,
    load_memory_reconcile_cursor,
    prune_terminal_step_snapshots,
    reconcile_and_recover_expired_runs,
    save_memory_reconcile_cursor,
)
from app.services.worker.monitor import prune_worker_heartbeats
from app.services.worker.scheduler import JobSpec, WorkerRuntime, run_worker_once


def _register_worker_plugins(app_settings: AppSettings | None = None) -> MemoryDeps:
    """委托统一装配入口幂等注册独立 Worker 所需的全部业务域插件（与 app.main 共享确定顺序）。"""
    assembled = assemble_plugins(
        role="worker",
        settings=app_settings,
        sessions=AsyncSessionLocal,
        dialect_name=engine.dialect.name,
    )
    assert assembled.memory_deps is not None
    return assembled.memory_deps


async def run_periodic_memory_reconcile_tick(
    memory_deps: MemoryDeps,
    *,
    max_tenants_per_tick: int = 5,
    chunk_size: int = 100,
    max_chunks_per_tenant: int = 5,
) -> dict[str, int]:
    """集群级有界周期巡检：按持久化 (tenant_id, item_cursor, proj_cursor) 游标分批巡检所有租户记忆投影漂移并入队修复。"""
    cur_tenant_id, item_cursor, proj_cursor = await load_memory_reconcile_cursor(memory_deps.sessions)
    summary = {"tenants_scanned": 0, "enqueued_upserts": 0, "enqueued_deletes": 0, "coalesced": 0}
    tenants_left = max(1, int(max_tenants_per_tick))

    while tenants_left > 0:
        if cur_tenant_id <= 0:
            batch_tenants = await list_memory_reconcile_tenant_ids(memory_deps, after_tenant_id=0, limit=tenants_left)
            if not batch_tenants:
                await save_memory_reconcile_cursor(memory_deps.sessions, None)
                break
            cur_tenant_id = batch_tenants[0]
            item_cursor = 0
            proj_cursor = 0

        report = await reconcile_memory_projections(
            memory_deps,
            cur_tenant_id,
            chunk_size=chunk_size,
            max_chunks=max_chunks_per_tenant,
            after_item_id=item_cursor,
            after_projection_id=proj_cursor,
            dry_run=False,
        )
        summary["tenants_scanned"] += 1
        summary["enqueued_upserts"] += report.enqueued_upserts
        summary["enqueued_deletes"] += report.enqueued_deletes
        summary["coalesced"] += report.coalesced_in_flight
        tenants_left -= 1

        if report.has_more_items or report.has_more_projections:
            next_item = report.next_item_cursor
            next_proj = report.next_projection_cursor
            if next_item == item_cursor and next_proj == proj_cursor:
                # 防御游标停滞：直接推进至下一租户
                pass
            else:
                await save_memory_reconcile_cursor(memory_deps.sessions, (cur_tenant_id, next_item, next_proj))
                return summary

        next_tenants = await list_memory_reconcile_tenant_ids(memory_deps, after_tenant_id=cur_tenant_id, limit=1)
        if not next_tenants:
            # 本轮全集群巡检完成，回绕游标至起点等待下个周期
            await save_memory_reconcile_cursor(memory_deps.sessions, None)
            return summary
        cur_tenant_id = next_tenants[0]
        item_cursor = 0
        proj_cursor = 0
        await save_memory_reconcile_cursor(memory_deps.sessions, (cur_tenant_id, 0, 0))

    return summary


def _build_maintenance_tasks(
    *,
    settings: AppSettings,
    sandbox_manager: SandboxSessionManager,
    memory_deps: MemoryDeps | None = None,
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

    async def _maintain_isolated_workspace_merges() -> None:
        reconciled = await reconcile_pending_isolated_workspace_commits(
            AsyncSessionLocal,
            settings=settings,
            include_pending=True,
            respect_retry_schedule=True,
            limit=32,
        )
        if reconciled:
            merged_cnt = sum(1 for item in reconciled if item.merge_status == "merged")
            logger.info("后台隔离子工作区合并补偿完成：处理={} 成功={}", len(reconciled), merged_cnt)

    tasks = [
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
        MaintenanceTask(
            name="isolated_workspace_merges",
            scope="local",
            interval_seconds=10.0,
            timeout_seconds=45.0,
            handler=_maintain_isolated_workspace_merges,
            run_on_start=True,
            run_in_once=True,
        ),
        MaintenanceTask(
            name="provider_pool_version_sync",
            scope="local",
            interval_seconds=15.0,
            timeout_seconds=15.0,
            handler=lambda: _maintain_provider_pool_versions(),
            run_on_start=False,
            run_in_once=False,
        ),
    ]
    if settings.memory.enabled and memory_deps is not None:
        bound_memory_deps = memory_deps

        async def _maintain_memory_projections() -> None:
            summary = await run_periodic_memory_reconcile_tick(bound_memory_deps)
            if summary["enqueued_upserts"] or summary["enqueued_deletes"]:
                logger.info("记忆投影周期对账修复入队完成：{}", summary)

        tasks.append(
            MaintenanceTask(
                name="memory_projections_reconcile",
                scope="cluster",
                interval_seconds=300.0,
                timeout_seconds=120.0,
                handler=_maintain_memory_projections,
                run_on_start=False,
                run_in_once=True,
            )
        )
    async def _maintain_provider_pool_versions() -> None:
        invalidated = await sync_provider_pool_versions_from_db(AsyncSessionLocal)
        if invalidated > 0:
            logger.info("供应商连接池数据库权威版本对账已失效 {} 个供应商", invalidated)

    return tasks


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
                artifact_settings=app_settings.artifact,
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
        memory_deps=memory_deps,
    )

    bg_provider_invalidation_tasks: set[asyncio.Task[object]] = set()

    def _on_provider_invalidate(
        provider_id: int,
        abort_active: bool,
        reason: str,
        revoked_version: int | None,
    ) -> None:
        # 同步先推进本进程连接池撤销水位并退役旧客户端，再异步关闭受影响连接
        invalidate_provider_client_sync(
            provider_id,
            abort_active=abort_active,
            reason=reason,
            revoked_version=revoked_version,
        )
        task = asyncio.create_task(
            invalidate_provider_client(
                provider_id,
                abort_active=abort_active,
                reason=reason,
                revoked_version=revoked_version,
            )
        )
        bg_provider_invalidation_tasks.add(task)
        task.add_done_callback(bg_provider_invalidation_tasks.discard)

    def _on_control_resync() -> None:
        task = asyncio.create_task(sync_provider_pool_versions_from_db(AsyncSessionLocal))
        bg_provider_invalidation_tasks.add(task)
        task.add_done_callback(bg_provider_invalidation_tasks.discard)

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
            on_provider_invalidate=_on_provider_invalidate,
            on_control_resync=_on_control_resync,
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
