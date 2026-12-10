import datetime
import os
import platform
import threading
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, suppress

from apscheduler.schedulers.base import SchedulerNotRunningError
from fastapi import FastAPI
from loguru import logger

import app.db.redis_client as redis_module
from app.core.config import get_config
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db
from app.tasks.scheduler import scheduler

project_config = get_config()
_STARTUP_HOOKS: dict[str, Callable[[], Awaitable[None]]] = {}
_SHUTDOWN_HOOKS: dict[str, Callable[[], Awaitable[None]]] = {}


def register_startup_hook(name: str, hook: Callable[[], Awaitable[None]]) -> None:
    """注册应用启动时执行的异步初始化钩子（按名称幂等覆盖）。"""
    _STARTUP_HOOKS[name] = hook


def register_shutdown_hook(name: str, hook: Callable[[], Awaitable[None]]) -> None:
    """注册应用关闭时执行的异步清理钩子（按名称幂等覆盖）。"""
    _SHUTDOWN_HOOKS[name] = hook


def _log_startup_info() -> None:
    fast_api_env = os.getenv("FAST_API_ENV", "development")
    logger.info(">>> startup")
    logger.info("<" + "-" * 66 + ">")
    logger.info(f"时间: {datetime.datetime.now()}")
    logger.info(f"操作系统: {platform.system()}")
    logger.info(f"项目路径: {os.getcwd()}")
    logger.info(f"当前环境: {fast_api_env} (config: {project_config.ENV})")
    logger.info(f"父进程id: {os.getppid()}")
    logger.info(f"子进程id: {os.getpid()}")
    logger.info(f"线程id: {threading.get_ident()}")
    logger.info("<" + "-" * 66 + ">")


async def _init_db() -> None:
    logger.info(">>> 数据库连接池初始化")
    await init_db()


async def _init_redis() -> None:
    logger.info(">>> Redis连接池初始化")
    await create_redis_connection_pool()
    logger.debug(f"redis_pool: {redis_module.redis_pool!r}")
    logger.info(">>> Redis 连接池初始化完成")


async def _shutdown_scheduler() -> None:
    if getattr(scheduler, "running", False):
        try:
            with suppress(SchedulerNotRunningError):
                scheduler.shutdown(wait=False)
            logger.info(">>> 定时任务已关闭")
        except Exception:
            logger.exception(">>> 定时任务关闭失败")
    else:
        logger.info(">>> 定时任务未启动，跳过关闭")


async def _shutdown_redis() -> None:
    try:
        await close_redis_connection_pool()
        logger.info(">>> Redis 连接池已关闭")
    except Exception:
        logger.exception(">>> Redis 连接池关闭失败")


async def _shutdown_db() -> None:
    try:
        await close_db()
        logger.info(">>> 数据库连接已关闭")
    except Exception:
        logger.exception(">>> 数据库连接关闭失败")


async def startup_event(app: FastAPI) -> None:

    _log_startup_info()
    logger.info(f">>> Config初始化: {project_config.ENV}")

    if project_config.ENV_NAME in {"production", "staging"} and (
        len(project_config.SECRET_KEY) < 32 or project_config.SECRET_KEY in {"change-me", "your-secret-key"}
    ):
        raise RuntimeError("生产和预发布环境必须配置至少 32 字符的 SECRET_KEY")

    try:
        app.state.project_config = project_config.model_dump()
        await _init_db()
        if project_config.REDIS_ENABLED:
            await _init_redis()
        for name, hook in list(_STARTUP_HOOKS.items()):
            await hook()
    except Exception:
        logger.exception("应用启动失败，开始回收资源")
        await _shutdown_scheduler()
        await _shutdown_redis()
        await _shutdown_db()
        raise


async def shutdown_event(app: FastAPI) -> None:

    logger.info(">>> shutdown")
    for name, hook in list(_SHUTDOWN_HOOKS.items()):
        try:
            await hook()
        except Exception:
            logger.exception(">>> 关闭钩子执行失败: {}", name)
    await _shutdown_redis()
    await _shutdown_db()


@asynccontextmanager
async def lifespan(app: FastAPI):

    await startup_event(app)
    try:
        yield
    finally:
        await shutdown_event(app)
