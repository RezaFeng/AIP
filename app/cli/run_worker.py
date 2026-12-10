# -*- coding: utf-8 -*-
# @Time    : 2026-10-22 22:18:34
# @Author  : yangyuexiong
# @File    : run_worker.py

"""运行独立的 M3 持久化文本任务执行器。"""

# ruff: noqa: E402

import argparse
import asyncio
import os
import signal
import sys
import time
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from loguru import logger

from app.core.config import BASE_DIR, BaseConfig, get_config, normalize_env, resolve_env_files
from app.core.settings import AppSettings
from app.core.worker_logging import WorkerLogCapture


def _exit_on_termination(signum: int, _frame: object) -> None:
    """将启动器的终止信号转为正常异常展开，执行退出时的日志排空。"""
    raise SystemExit(128 + signum)


def _redirect_output_to_log() -> None:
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
    _redirect_output_to_log()

from app.db.session import AsyncSessionLocal, close_db
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.services.agents.prompt_history import claim_and_execute_next_evaluation
from app.services.agents.service import register_agent_plugins
from app.services.artifacts.store import artifact_root, prune_artifacts, register_artifact_plugins
from app.models.run import AgentRun
from app.services.worker.dispatcher import DatabaseRunQueue, RunQueue, dispatch_next_run, dispatch_run
from app.services.tools.registry import ToolResolver
from app.services.runs.lifecycle import (
    expire_interrupts,
    expire_queued_runs,
    flush_post_commit_signals,
    pop_post_commit_signals,
    recover_expired_runs,
)
from app.services.runs.streaming.bus import WorkerWakeupSubscription
from app.services.sessions.delegation import reconcile_pending_delegations, register_delegation_plugins, set_max_parallel_subagents
from app.services.sessions.service import register_session_plugins
from app.services.worker.reconciler import reconcile_expired_runs
from app.services.harness.graph import open_async_checkpointer
from app.services.worker.monitor import (
    WORKER_STALE_SECONDS,
    prune_worker_heartbeats,
    register_worker,
    stop_worker,
    touch_worker,
)
from app.services.mcp.tool_source import create_worker_mcp_tool_source, register_mcp_tool_source
from app.services.providers.gateway import shutdown_provider_gateway
from app.services.tools.assembly import make_worker_tool_resolver, register_builtin_tool_sources
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.tools.approval import register_tool_approval_interrupt_handler

from app.services.sandbox.resources import prune_tool_resources
from app.services.sandbox.sessions import SandboxSessionManager, hibernate_expired_sandboxes, register_sandbox_plugins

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

HEARTBEAT_PRUNE_INTERVAL_SECONDS = 3600


async def _heartbeat_loop(worker_id: str, heartbeat_seconds: float) -> None:
    """在空闲和执行模型期间持续更新独立进程心跳。"""
    while True:
        await asyncio.sleep(heartbeat_seconds)
        try:
            async with AsyncSessionLocal.begin() as db:
                await touch_worker(db, worker_id)
        except Exception as exc:
            logger.error("执行器心跳写入失败：{}", type(exc).__name__)


async def _tool_resource_loop(settings: AppSettings, sandbox_manager: SandboxSessionManager) -> None:
    while True:
        try:
            resources = await prune_tool_resources(AsyncSessionLocal, settings=settings.script_sandbox)
            if any(resources[key] for key in ("containers", "networks", "directories", "unknown_invocations")):
                logger.info("工具资源核对完成：{}", resources)
            hibernated = await hibernate_expired_sandboxes(
                AsyncSessionLocal,
                backend=sandbox_manager.backend,
                settings=settings,
            )
            if hibernated["hibernated"] or hibernated["destroyed"]:
                logger.info("空闲会话沙箱休眠回收完成：{}", hibernated)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("工具资源核对失败：{}", type(exc).__name__)
        await asyncio.sleep(settings.script_sandbox.resource_reconcile_seconds)


async def _dispatch_runs(
    checkpoint_path: Path,
    *,
    resolve_tools: ToolResolver,
    concurrency: int,
    idle_seconds: float,
    run_queue: RunQueue | None = None,
    settings: AppSettings | None = None,
) -> None:
    queue = run_queue or DatabaseRunQueue(
        AsyncSessionLocal,
        max_parallel_subagents=settings.run.max_parallel_subagents if settings is not None else 4,
    )
    redis_enabled = settings.run.redis_enabled if settings is not None else False
    running: dict[asyncio.Task[AgentRun | None], str] = {}
    deferred_ids: set[str] = set()
    retry_at = 0.0
    async with WorkerWakeupSubscription(redis_enabled=redis_enabled) as wakeup:
        try:
            while True:
                if time.monotonic() >= retry_at:
                    deferred_ids.clear()
                    retry_at = time.monotonic() + idle_seconds
                exclude_ids = deferred_ids.union(running.values())
                slots = concurrency - len(running)
                try:
                    candidates = (
                        await queue.claim_batch(
                            slots,
                            include_approved=True,
                            exclude_ids=exclude_ids,
                        )
                        if slots > 0
                        else []
                    )
                    for run_id, state in candidates:
                        task = asyncio.create_task(
                            dispatch_run(
                                AsyncSessionLocal,
                                checkpoint_path,
                                run_id,
                                state,
                                resolve_tools=resolve_tools,
                                settings=settings,
                            ),
                        )
                        running[task] = run_id
                        exclude_ids.add(run_id)
                except Exception as exc:
                    logger.error("运行队列扫描失败：{}", type(exc).__name__)

                if not running:
                    await wakeup.wait(timeout=idle_seconds)
                    continue
                wake_task = asyncio.create_task(wakeup.wait(timeout=idle_seconds))
                wait_set: set[asyncio.Task] = set(running) | {wake_task}
                try:
                    done, _ = await asyncio.wait(wait_set, timeout=idle_seconds, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    if not wake_task.done():
                        wake_task.cancel()
                        with suppress(asyncio.CancelledError):
                            await wake_task
                    elif not wake_task.cancelled():
                        with suppress(Exception):
                            wake_task.exception()
                for task in done:
                    if task is wake_task:
                        continue
                    run_id = running.pop(task)
                    try:
                        run = task.result()
                    except (Exception, asyncio.CancelledError) as exc:
                        logger.error("运行 {} 调度失败：{}", run_id, type(exc).__name__)
                        run = None
                    if run is None:
                        deferred_ids.add(run_id)
                    else:
                        logger.info("运行 {} 结束，状态 {}", run.id, run.state)
        finally:
            for task in running:
                task.cancel()
            await asyncio.gather(*running, return_exceptions=True)


async def run_worker(
    checkpoint_path: Path,
    *,
    once: bool = False,
    idle_seconds: float = 2,
    heartbeat_seconds: float = 5,
    artifact_path: Path | None = None,
) -> None:
    """回收遗留租约并按进程配置并发执行排队任务。"""
    if idle_seconds <= 0 or not 0 < heartbeat_seconds < WORKER_STALE_SECONDS / 2:
        raise ValueError("空闲轮询间隔或执行器心跳间隔无效")
    config = get_config()
    app_settings = config.to_app_settings()
    async with open_async_checkpointer(checkpoint_path, settings=app_settings.run) as checkpointer:
        await checkpointer.setup()
    worker_id = str(uuid4()) if not once else None
    mcp_source = create_worker_mcp_tool_source(settings=app_settings.mcp)
    sandbox_manager = SandboxSessionManager(settings=app_settings)
    health_file = Path(config.WORKER_HEALTH_FILE) if config.WORKER_HEALTH_FILE and not once else None
    root = artifact_path or artifact_root(app_settings.artifact)
    resolve_tools = make_worker_tool_resolver(
        AsyncSessionLocal,
        source_overrides={"mcp": mcp_source},
        sandbox_manager=sandbox_manager,
        settings=app_settings,
    )
    heartbeat_task = None
    resource_task = None
    if worker_id is not None:
        async with AsyncSessionLocal.begin() as db:
            await register_worker(db, worker_id)
        if health_file is not None:
            health_file.write_text(worker_id, encoding="utf-8")
        heartbeat_task = asyncio.create_task(_heartbeat_loop(worker_id, heartbeat_seconds))
        resource_task = asyncio.create_task(_tool_resource_loop(app_settings, sandbox_manager))
    dispatch_task = None
    background_tasks: list[asyncio.Task[None]] = []
    try:
        last_prune_at = None
        while True:
            try:
                reconciled = await reconcile_expired_runs(AsyncSessionLocal, checkpoint_path, settings=app_settings.run)
                await mcp_source.sweep()
                set_max_parallel_subagents(app_settings.run.max_parallel_subagents)
                prune_due = last_prune_at is None or time.monotonic() - last_prune_at >= HEARTBEAT_PRUNE_INTERVAL_SECONDS
                pending_notifications: dict[str, bool] = {}
                pending_wakeups: list[str] = []
                async with AsyncSessionLocal.begin() as db:
                    recovered = await recover_expired_runs(db)
                    expired = await expire_interrupts(db)
                    queue_expired = await expire_queued_runs(db)
                    delegations_resolved = await reconcile_pending_delegations(db)
                    pruned = await prune_worker_heartbeats(db) if prune_due else 0
                    pending_notifications, pending_wakeups = pop_post_commit_signals(db)
                await flush_post_commit_signals(
                    AsyncSessionLocal,
                    pending_notifications,
                    pending_wakeups,
                    redis_enabled=app_settings.run.redis_enabled,
                )
                if prune_due:
                    last_prune_at = time.monotonic()
                if recovered:
                    logger.warning("已回收 {} 个过期运行", recovered)
                if reconciled:
                    logger.info("已从检查点补偿 {} 个已完成运行", reconciled)
                if delegations_resolved:
                    logger.info("已对账唤醒 {} 个等待中的委派主运行", delegations_resolved)
                if expired:
                    logger.info("已关闭 {} 个到期审批", expired)
                if queue_expired:
                    logger.info("已关闭 {} 个排队超时运行", queue_expired)
                if pruned:
                    logger.info("已清理 {} 条过期执行器心跳", pruned)
                if prune_due and not once:
                    try:
                        root.mkdir(mode=0o700, parents=True, exist_ok=True)
                        expired_files, orphan_files = await prune_artifacts(AsyncSessionLocal, root, settings=app_settings.artifact)
                        if expired_files or orphan_files:
                            logger.info("已清理 {} 个到期文件及 {} 个孤儿文件", expired_files, orphan_files)
                    except Exception as exc:
                        logger.error("文件清理失败：{}", type(exc).__name__)
                if once:
                    run = await dispatch_next_run(
                        AsyncSessionLocal,
                        checkpoint_path,
                        resolve_tools=resolve_tools,
                        settings=app_settings,
                    )
                    await claim_and_execute_next_evaluation(AsyncSessionLocal, worker_id=worker_id or "worker-once")
                    await mcp_source.sweep()
                    if run is not None:
                        logger.info("运行 {} 结束，状态 {}", run.id, run.state)
                    return
                await claim_and_execute_next_evaluation(AsyncSessionLocal, worker_id=worker_id or "worker")
                if dispatch_task is None:
                    dispatch_task = asyncio.create_task(
                        _dispatch_runs(
                            checkpoint_path,
                            resolve_tools=resolve_tools,
                            concurrency=config.WORKER_RUN_CONCURRENCY,
                            idle_seconds=idle_seconds,
                            settings=app_settings,
                        ),
                    )
                    logger.info("执行器已启动，运行并发上限 {}", config.WORKER_RUN_CONCURRENCY)
            except Exception as exc:
                # 独立执行器只记录异常类别，避免将凭据或消息正文写入日志。
                logger.error("运行调度失败：{}", type(exc).__name__)
                if once:
                    raise
            await asyncio.sleep(idle_seconds)
    finally:
        if dispatch_task is not None:
            dispatch_task.cancel()
            with suppress(asyncio.CancelledError):
                await dispatch_task
        for task in background_tasks:
            task.cancel()
        await asyncio.gather(*background_tasks, return_exceptions=True)
        await mcp_source.aclose()
        await sandbox_manager.aclose()
        await shutdown_provider_gateway()
        if health_file is not None:
            health_file.unlink(missing_ok=True)
        if resource_task is not None:
            resource_task.cancel()
            with suppress(asyncio.CancelledError):
                await resource_task
        if heartbeat_task is not None:
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task
        if worker_id is not None:
            try:
                async with AsyncSessionLocal.begin() as db:
                    await stop_worker(db, worker_id)
            except Exception as exc:
                logger.error("执行器退出状态写入失败：{}", type(exc).__name__)


async def _serve(checkpoint_path: Path, *, once: bool, idle_seconds: float, heartbeat_seconds: float) -> None:
    """按需初始化 Redis，并在同一事件循环内释放连接池。"""
    config = get_config()
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    assert main_task is not None
    terminating = False

    def request_shutdown() -> None:
        """收到终止信号时，让运行循环先清理执行中的任务。"""
        nonlocal terminating
        if not terminating:
            terminating = True
            main_task.cancel()

    loop.add_signal_handler(signal.SIGTERM, request_shutdown)
    try:
        if config.REDIS_ENABLED:
            try:
                await create_redis_connection_pool()
            except (ValueError, RuntimeError) as exc:
                logger.warning("Redis 连接初始化失败：{}", type(exc).__name__)
        await run_worker(checkpoint_path, once=once, idle_seconds=idle_seconds, heartbeat_seconds=heartbeat_seconds)
    except asyncio.CancelledError:
        if terminating:
            raise SystemExit(128 + signal.SIGTERM) from None
        raise
    finally:
        try:
            try:
                await close_redis_connection_pool()
            finally:
                await close_db()
        finally:
            loop.remove_signal_handler(signal.SIGTERM)


def main() -> None:
    """解析检查点文件位置并启动独立执行进程。"""
    parser = argparse.ArgumentParser(description="运行 M3 持久化文本任务执行器")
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
    asyncio.run(_serve(args.checkpoint_db, once=args.once, idle_seconds=args.idle_seconds, heartbeat_seconds=args.heartbeat_seconds))


if __name__ == "__main__":
    main()
