from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
import datetime
import os
import platform
import threading

from fastapi import FastAPI
from loguru import logger

from app.core.config import get_config
from app.core.registry import PluginRegistry
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db

project_config = get_config()
_STARTUP_HOOKS: PluginRegistry[str, Callable[[], Awaitable[None]]] = PluginRegistry("core.lifespan.startup_hooks")
_SHUTDOWN_HOOKS: PluginRegistry[str, Callable[[], Awaitable[None]]] = PluginRegistry("core.lifespan.shutdown_hooks")


def register_startup_hook(name: str, hook: Callable[[], Awaitable[None]]) -> None:
    _STARTUP_HOOKS.register(name, hook)


def unregister_startup_hook(name: str) -> None:
    _STARTUP_HOOKS.unregister(name)


def register_shutdown_hook(name: str, hook: Callable[[], Awaitable[None]]) -> None:
    _SHUTDOWN_HOOKS.register(name, hook)


def unregister_shutdown_hook(name: str) -> None:
    _SHUTDOWN_HOOKS.unregister(name)


def snapshot_lifespan_hooks() -> dict[str, tuple[str, ...]]:
    return {"startup": _STARTUP_HOOKS.keys(), "shutdown": _SHUTDOWN_HOOKS.keys()}


async def _safe_close(fn: Callable[[], Awaitable[None]], label: str) -> None:
    try:
        await fn()
        logger.info(">>> {}已关闭", label)
    except Exception:
        logger.exception(">>> {}关闭失败", label)


async def startup_event(app: FastAPI) -> None:
    logger.info(
        ">>> startup env={} os={} pid={} ppid={} tid={} cwd={} at={}",
        project_config.ENV, platform.system(), os.getpid(), os.getppid(), threading.get_ident(), os.getcwd(), datetime.datetime.now(),
    )
    if project_config.ENV_NAME in {"production", "staging"} and (
        len(project_config.SECRET_KEY) < 32 or project_config.SECRET_KEY in {"change-me", "your-secret-key"}
    ):
        raise RuntimeError("生产和预发布环境必须配置至少 32 字符的 SECRET_KEY")
    try:
        app.state.project_config = project_config.model_dump()
        await init_db()
        await create_redis_connection_pool()
        for _name, hook in list(_STARTUP_HOOKS.items()):
            await hook()
    except Exception:
        logger.exception("应用启动失败，开始回收资源")
        await _safe_close(close_redis_connection_pool, "Redis 连接池")
        await _safe_close(close_db, "数据库连接")
        raise


async def shutdown_event(app: FastAPI) -> None:
    del app
    logger.info(">>> shutdown")
    for name, hook in list(_SHUTDOWN_HOOKS.items()):
        try:
            await hook()
        except Exception:
            logger.exception(">>> 关闭钩子执行失败: {}", name)
    await _safe_close(close_redis_connection_pool, "Redis 连接池")
    await _safe_close(close_db, "数据库连接")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await startup_event(app)
    try:
        yield
    finally:
        await shutdown_event(app)
