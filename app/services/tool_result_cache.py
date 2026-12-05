# -*- coding: utf-8 -*-

"""基于 ToolSpec 策略的统一只读工具加密结果缓存。"""

import asyncio
import base64
import hmac
import json
import os
from dataclasses import dataclass

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.tool import ToolEffect, ToolResultCacheOutcome
from app.core.settings import RunRuntimeSettings
from app.db.redis_client import get_redis_pool
from app.models.admin import Admin
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.services.tool_registry import ToolSpec

CACHE_IO_TIMEOUT_SECONDS = 0.075
CACHE_MAX_BYTES = 8192
MAX_ARGUMENTS_BYTES = 64 * 1024


@dataclass(frozen=True)
class ToolResultCacheEntry:
    """保存单次只读工具调用的 Redis 缓存键、加密器与写入约束。"""

    key: str
    cipher: AESGCM
    ttl_seconds: int
    max_bytes: int

    async def read(self) -> tuple[ToolResultCacheOutcome, str | None]:
        """读取并验证缓存密文，Redis 故障或密文损坏时降级回退。"""
        try:
            async with asyncio.timeout(CACHE_IO_TIMEOUT_SECONDS):
                redis = await get_redis_pool()
                token = await redis.get(self.key)
            if token is None:
                return ToolResultCacheOutcome.MISS, None
            if len(token) > 4 * ((self.max_bytes + 30) // 3):
                return ToolResultCacheOutcome.UNAVAILABLE, None
            encrypted = base64.b64decode(token, validate=True)
            data = self.cipher.decrypt(encrypted[:12], encrypted[12:], self.key.encode())
            if len(data) <= self.max_bytes:
                return ToolResultCacheOutcome.HIT, data.decode()
        except (RedisError, TimeoutError, RuntimeError, ValueError, InvalidTag):
            pass
        return ToolResultCacheOutcome.UNAVAILABLE, None

    async def fill(self, result: str) -> bool | None:
        """仅缓存符合大小上限的非临时引用结果，首个写入者固定 TTL。"""
        try:
            parsed = json.loads(result)
            if isinstance(parsed, dict) and parsed.get("delivery") in {"stored", "unavailable"} and (
                "artifact_id" in parsed or "read_tool" in parsed or "operation_succeeded" in parsed
            ):
                return None
        except (ValueError, TypeError):
            pass
        try:
            data = result.encode()
            if len(data) > self.max_bytes:
                return None
            nonce = os.urandom(12)
            encrypted = self.cipher.encrypt(nonce, data, self.key.encode())
            async with asyncio.timeout(CACHE_IO_TIMEOUT_SECONDS):
                redis = await get_redis_pool()
                await redis.set(self.key, base64.b64encode(nonce + encrypted), ex=self.ttl_seconds, nx=True)
        except (RedisError, TimeoutError, RuntimeError, ValueError):
            return False
        return True


async def resolve_tool_result_cache(
    db: AsyncSession,
    run: AgentRun,
    spec: ToolSpec,
    arguments: dict,
    *,
    settings: RunRuntimeSettings | None = None,
) -> ToolResultCacheEntry | None:
    """在授权校验后根据用户、Agent、Tool 版本与规范化参数构造缓存句柄。"""
    policy = spec.cache_policy
    active = settings if settings is not None else RunRuntimeSettings()
    if (
        policy is None
        or spec.effect != ToolEffect.READ
        or not active.redis_enabled
        or not active.tool_result_cache_enabled
    ):
        return None
    try:
        secret = bytes.fromhex(active.tool_result_cache_key)
        if len(secret) != 32:
            return None
        parameters = json.dumps(arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    except (ValueError, TypeError, RecursionError):
        return None
    if len(parameters) > MAX_ARGUMENTS_BYTES:
        return None

    owner = (
        await db.execute(
            select(Admin.update_time).where(
                Admin.id == run.owner_id,
                Admin.status == 1,
                Admin.is_deleted == 0,
            )
        )
    ).one_or_none()
    if owner is None:
        return None

    agent_version: int | None = None
    if run.agent_id is not None:
        agent_row = (
            await db.execute(
                select(AgentConfig.version).where(
                    AgentConfig.id == run.agent_id,
                    AgentConfig.enabled.is_(True),
                    AgentConfig.status == 1,
                    AgentConfig.is_deleted == 0,
                )
            )
        ).one_or_none()
        if agent_row is None:
            return None
        agent_version = agent_row.version

    ttl = policy.ttl_seconds if policy.ttl_seconds is not None else active.tool_result_cache_ttl_seconds
    max_bytes = min(policy.max_bytes, CACHE_MAX_BYTES, active.script_result_preview_bytes)
    scope_bytes = json.dumps(
        [
            run.owner_id,
            owner.update_time.isoformat(),
            run.agent_id,
            agent_version,
            spec.name,
            spec.tool_id,
            spec.tool_kind.value if spec.tool_kind is not None else None,
            policy.namespace,
            policy.version_token,
            ttl,
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    key = "yp:tool-result:v1:" + hmac.digest(secret, scope_bytes + parameters, "sha256").hex()
    cipher = AESGCM(hmac.digest(secret, b"yp:tool-result:v1:encryption", "sha256"))
    return ToolResultCacheEntry(key=key, cipher=cipher, ttl_seconds=ttl, max_bytes=max_bytes)
