# -*- coding: utf-8 -*-
"""独立 Worker 主进程入口（与 app.main 对称）：薄装配插件、异步作业池与分频运维任务。"""

# ruff: noqa: E402

import argparse
import asyncio
import os
from pathlib import Path
import signal
import sys

from loguru import logger

from app.core.config import BASE_DIR, BaseConfig, get_config, normalize_env, resolve_env_files
from app.core.settings import AppSettings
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
from app.db.session import AsyncSessionLocal, close_db
from app.services.agents.prompt_history import claim_next_evaluation, execute_claimed_evaluation
from app.services.agents.service import register_agent_plugins
from app.services.artifacts.store import artifact_root, prune_artifacts, register_artifact_plugins
from app.services.automations.dispatcher import (
    dispatch_due_automations,
    prune_automation_dispatches,
    register_automation_plugins,
)
from app.services.mcp.tool_source import create_worker_mcp_tool_source, register_mcp_tool_source
from app.services.observability.recorder import prune_observability_spans, register_observability_plugins
from app.services.providers.gateway import shutdown_provider_gateway
from app.services.runs.hooks import flush_trace_observers
from app.services.runs.lifecycle import (
    PostCommitSignals,
    expire_interrupts,
    expire_queued_runs,
    flush_post_commit_signals,
    pop_post_commit_signals,
)
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.sandbox.resources import prune_local_tool_directories, reconcile_stale_tool_invocations
from app.services.sandbox.sessions import (
    SandboxSessionManager,
    get_shared_sandbox_backend,
    hibernate_expired_sandboxes,
    register_sandbox_plugins,
    shutdown_shared_sandbox_backend,
)
from app.services.sessions.delegation import (
    reconcile_pending_delegations,
    register_delegation_plugins,
    set_max_parallel_subagents,
)
from app.services.sessions.service import register_session_plugins
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.tools.approval import register_tool_approval_interrupt_handler
from app.services.tools.assembly import make_worker_tool_resolver, register_builtin_tool_sources
from app.services.worker.maintenance import MaintenanceTask, reconcile_and_recover_expired_runs
from app.services.worker.monitor import prune_worker_heartbeats
from app.services.worker.runtime import JobSpec, WorkerRuntime, run_worker_once

register_builtin_tool_sources()
register_agent_plugins()
register_artifact_plugins()
register_sandbox_plugins()
register_session_plugins()
register_delegation_plugins()
register_skill_tool_sources()
register_mcp_tool_source()
register_ag_ui_delivery_hook()
register_tool_approval_interrupt_handler()
register_automation_plugins()
register_observability_plugins(AsyncSessionLocal)


def _build_maintenance_tasks(
    checkpoint_path: Path,
    checkpointer,
    *,
    settings: AppSettings,
    mcp_source,
    sandbox_manager: SandboxSessionManager,
    root: Path,
) -> list[MaintenanceTask]:
    redis_enabled = settings.run.redis_enabled

    async def _maintain_runs() -> None:
        reconciled, recovered = await reconcile_and_recover_expired_runs(
            AsyncSessionLocal,
            checkpoint_path,
            checkpointer=checkpointer,
            settings=settings.run,
            artifact_settings=settings.artifact,
            redis_enabled=redis_enabled,
        )
        signals = PostCommitSignals()
        async with AsyncSessionLocal.begin() as db:
            expired = await expire_interrupts(db)
            queue_expired = await expire_queued_runs(db)
            delegations_resolved = await reconcile_pending_delegations(db)
            signals = pop_post_commit_signals(db)
        if signals:
            await flush_post_commit_signals(AsyncSessionLocal, signals, redis_enabled=redis_enabled)
        if reconciled:
            logger.info("已从检查点补偿 {} 个已完成运行", reconciled)
        if recovered:
            logger.warning("已回收 {} 个过期运行", recovered)
        if delegations_resolved:
            logger.info("已对账唤醒 {} 个等待中的委派主运行", delegations_resolved)
        if expired:
            logger.info("已关闭 {} 个到期审批", expired)
        if queue_expired:
            logger.info("已关闭 {} 个排队超时运行", queue_expired)

    async def _maintain_sandboxes() -> None:
        unknown = await reconcile_stale_tool_invocations(AsyncSessionLocal)
        if unknown:
            logger.info("已核对标记 {} 条残留工具调用为未知状态", unknown)
        hibernated = await hibernate_expired_sandboxes(
            AsyncSessionLocal,
            backend=sandbox_manager.backend,
            settings=settings,
            limit=6,
        )
        if hibernated["hibernated"] or hibernated["destroyed"] or hibernated.get("recovered_hibernating"):
            logger.info("空闲会话沙箱休眠回收完成：{}", hibernated)

    async def _maintain_cluster_gc() -> None:
        async with AsyncSessionLocal.begin() as db:
            pruned_hb = await prune_worker_heartbeats(db)
        if pruned_hb:
            logger.info("已清理 {} 条过期执行器心跳", pruned_hb)
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        expired_files, orphan_files = await prune_artifacts(
            AsyncSessionLocal,
            root,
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
        pruned_spans = await prune_observability_spans(
            AsyncSessionLocal,
            retention_days=settings.observability.retention_days,
        )
        if pruned_spans:
            logger.info("已清理 {} 条超期运行追踪 Span 记录", pruned_spans)

    async def _dispatch_automations() -> None:
        dispatched = await dispatch_due_automations(AsyncSessionLocal, settings=settings)
        if dispatched:
            logger.info("已到期派发 {} 次自动化运行", dispatched)

    async def _maintain_local_dirs() -> None:
        local = await prune_local_tool_directories(AsyncSessionLocal, settings=settings.script_sandbox)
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
            name="sandboxes_and_invocations",
            scope="cluster",
            interval_seconds=float(settings.script_sandbox.resource_reconcile_seconds),
            timeout_seconds=60.0,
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
            name="mcp_session_sweep",
            scope="local",
            interval_seconds=15.0,
            timeout_seconds=10.0,
            handler=mcp_source.sweep,
            run_in_once=True,
        ),
        MaintenanceTask(
            name="local_tool_directories",
            scope="local",
            interval_seconds=float(settings.script_sandbox.resource_reconcile_seconds),
            timeout_seconds=60.0,
            handler=_maintain_local_dirs,
        ),
    ]


async def _serve(
    checkpoint_path: Path,
    *,
    once: bool,
    idle_seconds: float,
    heartbeat_seconds: float,
) -> None:
    config = get_config()
    app_settings = config.to_app_settings()
    set_max_parallel_subagents(app_settings.run.max_parallel_subagents)
    register_automation_plugins(settings=app_settings.automation)
    register_observability_plugins(AsyncSessionLocal, settings=app_settings.observability)
    loop = asyncio.get_running_loop()
    terminating_signal: int | None = None

    mcp_source = create_worker_mcp_tool_source(settings=app_settings.mcp)
    sandbox_manager = SandboxSessionManager(
        backend=get_shared_sandbox_backend(app_settings),
        settings=app_settings,
        owns_backend=False,
    )
    root = artifact_root(app_settings.artifact)
    health_file = Path(config.WORKER_HEALTH_FILE) if config.WORKER_HEALTH_FILE and not once else None
    resolve_tools = make_worker_tool_resolver(
        AsyncSessionLocal,
        source_overrides={"mcp": mcp_source},
        sandbox_manager=sandbox_manager,
        settings=app_settings,
    )
    job_specs = (
        JobSpec(
            name="prompt_evaluation",
            claim=lambda wid: claim_next_evaluation(AsyncSessionLocal, worker_id=wid),
            execute=lambda eval_id, wid: execute_claimed_evaluation(AsyncSessionLocal, eval_id, worker_id=wid),
            concurrency=app_settings.worker.eval_concurrency,
            wakeup_reasons=frozenset({"eval_queued"}),
            poll_seconds=max(idle_seconds, 3.0),
        ),
    )
    shutdown_hooks = (
        mcp_source.aclose,
        sandbox_manager.aclose,
        shutdown_shared_sandbox_backend,
        shutdown_provider_gateway,
        flush_trace_observers,
    )

    def _maintenance_factory(cp) -> list[MaintenanceTask]:
        return _build_maintenance_tasks(
            checkpoint_path,
            cp,
            settings=app_settings,
            mcp_source=mcp_source,
            sandbox_manager=sandbox_manager,
            root=root,
        )

    runtime: WorkerRuntime | None = None
    if not once:
        runtime = WorkerRuntime(
            AsyncSessionLocal,
            checkpoint_path,
            settings=app_settings,
            resolve_tools=resolve_tools,
            idle_seconds=idle_seconds,
            heartbeat_seconds=heartbeat_seconds,
            health_file=health_file,
            job_specs=job_specs,
            maintenance_factory=_maintenance_factory,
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
                checkpoint_path,
                settings=app_settings,
                resolve_tools=resolve_tools,
                maintenance_factory=_maintenance_factory,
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
    parser.add_argument(
        "--checkpoint-db",
        type=Path,
        default=get_config().CHECKPOINT_SQLITE_PATH,
        help="SQLite 私有检查点文件，默认使用 CHECKPOINT_SQLITE_PATH",
    )
    parser.add_argument("--once", action="store_true", help="只扫描并处理一轮")
    parser.add_argument("--idle-seconds", type=float, default=2, help="无任务时的轮询间隔秒数")
    parser.add_argument("--heartbeat-seconds", type=float, default=5, help="执行器写入存活心跳的间隔秒数")
    args = parser.parse_args()
    asyncio.run(
        _serve(
            args.checkpoint_db,
            once=args.once,
            idle_seconds=args.idle_seconds,
            heartbeat_seconds=args.heartbeat_seconds,
        )
    )


if __name__ == "__main__":
    main()
