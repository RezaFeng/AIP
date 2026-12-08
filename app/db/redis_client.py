from typing import Optional

from loguru import logger
from redis.asyncio import Redis

from app.core.config import get_config

project_config = get_config()
REDIS_URL = project_config.redis_url

redis_pool: Optional[Redis] = None


async def create_redis_connection_pool(force: bool = False) -> Redis:
    global redis_pool
    if redis_pool and not force:
        return redis_pool
    if redis_pool and force:
        await close_redis_connection_pool()
    redis_pool = Redis.from_url(REDIS_URL)
    logger.info("Redis 连接池已创建")
    return redis_pool


async def close_redis_connection_pool():
    global redis_pool
    if redis_pool:
        close_method = getattr(redis_pool, "aclose", None)
        if close_method:
            await close_method()
        else:
            await redis_pool.close()
        redis_pool = None
        logger.info("Redis 连接池已关闭")


async def get_redis_pool() -> Redis:
    if not redis_pool:
        raise RuntimeError("Redis 连接池未初始化，请先调用 create_redis_connection_pool()")
    return redis_pool
