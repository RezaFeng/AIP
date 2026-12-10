# -*- coding: utf-8 -*-
"""Agent 访问控制（所有者隔离 + 全局系统默认主控 + 5 秒进程内热路径缓存）。"""

from time import monotonic

from sqlalchemy import and_, or_
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.agent import AgentConfig

_ACCESS_CACHE_TTL_SECONDS = 5.0
_ACCESS_CACHE_MAX_ENTRIES = 2048
# key: (bind_id, kind, agent_id, user_id) -> (expires_at, allowed)
_ACCESS_CACHE: dict[tuple[int, str, int, int], tuple[float, bool]] = {}


def invalidate_agent_access_cache(agent_id: int | None = None) -> None:
    """在 Agent 配置、状态或删除变更后清理进程内访问缓存。"""
    if agent_id is None:
        _ACCESS_CACHE.clear()
        return
    stale_keys = [key for key in _ACCESS_CACHE if key[2] == agent_id]
    for key in stale_keys:
        _ACCESS_CACHE.pop(key, None)


def _cache_get(bind_id: int, kind: str, agent_id: int, user_id: int) -> bool | None:
    key = (bind_id, kind, agent_id, user_id)
    entry = _ACCESS_CACHE.get(key)
    if entry is None:
        return None
    expires_at, allowed = entry
    if monotonic() >= expires_at:
        _ACCESS_CACHE.pop(key, None)
        return None
    return allowed


def _cache_set(bind_id: int, kind: str, agent_id: int, user_id: int, allowed: bool) -> bool:
    if len(_ACCESS_CACHE) >= _ACCESS_CACHE_MAX_ENTRIES:
        now = monotonic()
        expired = [k for k, (exp, _) in _ACCESS_CACHE.items() if now >= exp]
        for k in expired:
            _ACCESS_CACHE.pop(k, None)
        if len(_ACCESS_CACHE) >= _ACCESS_CACHE_MAX_ENTRIES:
            _ACCESS_CACHE.clear()
    _ACCESS_CACHE[(bind_id, kind, agent_id, user_id)] = (monotonic() + _ACCESS_CACHE_TTL_SECONDS, allowed)
    return allowed


def _bind_id(db: AsyncSession) -> int:
    return id(db.bind) if db.bind is not None else id(db)


async def can_invoke_agent(db: AsyncSession, agent_id: int, user_id: int) -> bool:
    """检查用户是否可发起调用：必须未删除且启用，且为所有者或系统默认主控。"""
    bid = _bind_id(db)
    cached = _cache_get(bid, "invoke", agent_id, user_id)
    if cached is not None:
        return cached

    agent = await db.get(AgentConfig, agent_id)
    allowed = (
        agent is not None
        and agent.is_deleted == 0
        and bool(agent.enabled)
        and (agent.is_system_default or agent.owner_id == user_id)
    )
    return _cache_set(bid, "invoke", agent_id, user_id, allowed)


async def can_read_agent_history(db: AsyncSession, agent_id: int, user_id: int) -> bool:
    """检查用户是否可查看历史会话/运行：所有者即使在智能体软删或停用后仍可审计历史。"""
    bid = _bind_id(db)
    cached = _cache_get(bid, "history", agent_id, user_id)
    if cached is not None:
        return cached

    agent = await db.get(AgentConfig, agent_id)
    allowed = agent is not None and (
        agent.owner_id == user_id or (agent.is_deleted == 0 and agent.is_system_default)
    )
    return _cache_set(bid, "history", agent_id, user_id, allowed)


async def can_edit_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    is_admin: bool = False,
) -> bool:
    """检查用户是否可编辑智能体配置：系统默认主控仅管理员可编辑；专职智能体仅所有者可编辑。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0:
        return False
    if agent.is_system_default:
        return is_admin
    return agent.owner_id == user_id


def accessible_agent_filter(user_id: int):
    """返回可拼入 SQLAlchemy WHERE 子句的布尔表达式，筛选当前用户有权调用的启用智能体。"""
    return and_(
        AgentConfig.is_deleted == 0,
        AgentConfig.enabled.is_(True),
        or_(
            AgentConfig.is_system_default.is_(True),
            AgentConfig.owner_id == user_id,
        ),
    )


async def can_use_agent(db: AsyncSession, agent_id: int, user_id: int) -> bool:
    """兼容语义入口：等价于 can_invoke_agent（要求未删除且启用）。"""
    return await can_invoke_agent(db, agent_id, user_id)


async def can_access_run_agent(db: AsyncSession, agent_id: int | None, user_id: int) -> bool:
    """按运行所引用的智能体复核当前用户查看权限（允许所有者查看已删除智能体的历史运行）。"""
    return agent_id is None or await can_read_agent_history(db, agent_id, user_id)
