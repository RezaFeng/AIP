# -*- coding: utf-8 -*-
"""Agent 细粒度 RBAC 权限检查（正交原语 + 5 秒进程内热路径缓存 + 工作区可见性过滤）。"""

from time import monotonic

from sqlalchemy import and_, exists, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.agent import AgentGrantPermission, AgentGrantSubjectType
from app.core.enums.common import UserRole, Visibility
from app.models.agent import AgentConfig, AgentGrant
from app.models.auth import Admin

_ACCESS_CACHE_TTL_SECONDS = 5.0
_ACCESS_CACHE_MAX_ENTRIES = 2048
# key: (bind_id, kind, agent_id, user_id, role_key) -> (expires_at, allowed)
_ACCESS_CACHE: dict[tuple[int, str, int, int, str], tuple[float, bool]] = {}


def invalidate_agent_access_cache(agent_id: int | None = None) -> None:
    """在 Agent 配置、可见性、状态或授权变更后清理进程内权限缓存。"""
    if agent_id is None:
        _ACCESS_CACHE.clear()
        return
    stale_keys = [key for key in _ACCESS_CACHE if key[2] == agent_id]
    for key in stale_keys:
        _ACCESS_CACHE.pop(key, None)


def _cache_get(bind_id: int, kind: str, agent_id: int, user_id: int, role_key: str) -> bool | None:
    key = (bind_id, kind, agent_id, user_id, role_key)
    entry = _ACCESS_CACHE.get(key)
    if entry is None:
        return None
    expires_at, allowed = entry
    if monotonic() >= expires_at:
        _ACCESS_CACHE.pop(key, None)
        return None
    return allowed


def _cache_set(bind_id: int, kind: str, agent_id: int, user_id: int, role_key: str, allowed: bool) -> bool:
    if len(_ACCESS_CACHE) >= _ACCESS_CACHE_MAX_ENTRIES:
        now = monotonic()
        expired = [k for k, (exp, _) in _ACCESS_CACHE.items() if now >= exp]
        for k in expired:
            _ACCESS_CACHE.pop(k, None)
        if len(_ACCESS_CACHE) >= _ACCESS_CACHE_MAX_ENTRIES:
            _ACCESS_CACHE.clear()
    _ACCESS_CACHE[(bind_id, kind, agent_id, user_id, role_key)] = (monotonic() + _ACCESS_CACHE_TTL_SECONDS, allowed)
    return allowed


def _bind_id(db: AsyncSession) -> int:
    return id(db.bind) if db.bind is not None else id(db)


async def _resolve_user_role(db: AsyncSession, user_id: int, user_role: str | None) -> str | None:
    if user_role is not None:
        return str(user_role)
    role = await db.scalar(select(Admin.role).where(Admin.id == user_id, Admin.is_deleted == 0).limit(1))
    return str(role) if role is not None else None


async def _has_matching_grant(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    user_role: str | None = None,
    permissions: tuple[str, ...] | None = None,
) -> bool:
    base_filters = [
        AgentGrant.agent_id == agent_id,
        AgentGrant.is_deleted == 0,
        AgentGrant.status == 1,
    ]
    if permissions is not None:
        base_filters.append(AgentGrant.permission.in_(permissions))

    direct = await db.scalar(
        select(AgentGrant.id)
        .where(
            *base_filters,
            AgentGrant.subject_type == AgentGrantSubjectType.USER,
            AgentGrant.subject_id == str(user_id),
        )
        .limit(1)
    )
    if direct is not None:
        return True

    resolved_role = await _resolve_user_role(db, user_id, user_role)
    if not resolved_role:
        return False
    role_hit = await db.scalar(
        select(AgentGrant.id)
        .where(
            *base_filters,
            AgentGrant.subject_type == AgentGrantSubjectType.ROLE,
            AgentGrant.subject_id == resolved_role,
        )
        .limit(1)
    )
    return role_hit is not None


async def can_invoke_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    user_role: str | None = None,
) -> bool:
    """检查用户是否可发起调用：必须未删除且启用，且为所有者、系统默认主控、公开智能体或具有有效授权。"""
    bid = _bind_id(db)
    role_key = str(user_role or "")
    cached = _cache_get(bid, "invoke", agent_id, user_id, role_key)
    if cached is not None:
        return cached

    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or not agent.enabled:
        return _cache_set(bid, "invoke", agent_id, user_id, role_key, False)
    if agent.is_system_default or agent.owner_id == user_id or agent.visibility == Visibility.PUBLIC:
        return _cache_set(bid, "invoke", agent_id, user_id, role_key, True)
    allowed = await _has_matching_grant(db, agent_id, user_id, user_role=user_role)
    return _cache_set(bid, "invoke", agent_id, user_id, role_key, allowed)


async def can_read_agent_history(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    user_role: str | None = None,
) -> bool:
    """检查用户是否可查看历史会话/运行：所有者即使在智能体软删或停用后仍可审计历史。"""
    bid = _bind_id(db)
    role_key = str(user_role or "")
    cached = _cache_get(bid, "history", agent_id, user_id, role_key)
    if cached is not None:
        return cached

    agent = await db.get(AgentConfig, agent_id)
    if agent is None:
        return _cache_set(bid, "history", agent_id, user_id, role_key, False)
    if agent.owner_id == user_id:
        return _cache_set(bid, "history", agent_id, user_id, role_key, True)
    if agent.is_deleted != 0:
        return _cache_set(bid, "history", agent_id, user_id, role_key, False)
    if agent.is_system_default or agent.visibility == Visibility.PUBLIC:
        return _cache_set(bid, "history", agent_id, user_id, role_key, True)
    allowed = await _has_matching_grant(db, agent_id, user_id, user_role=user_role)
    return _cache_set(bid, "history", agent_id, user_id, role_key, allowed)


async def can_edit_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    user_role: str | None = None,
) -> bool:
    """检查用户是否可编辑智能体配置：系统默认主控仅管理员可编辑；普通智能体支持所有者及 edit 协作者。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0:
        return False
    if agent.is_system_default:
        resolved_role = await _resolve_user_role(db, user_id, user_role)
        return resolved_role == UserRole.ADMIN
    if agent.owner_id == user_id:
        return True
    return await _has_matching_grant(
        db,
        agent_id,
        user_id,
        user_role=user_role,
        permissions=(AgentGrantPermission.EDIT.value,),
    )


async def can_fork_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    user_role: str | None = None,
) -> bool:
    """检查用户是否可克隆（Fork）智能体：所有者、公开市场智能体或具有 fork/edit 授权者可克隆。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or agent.is_system_default:
        return False
    if agent.owner_id == user_id:
        return True
    if agent.visibility == Visibility.PUBLIC and agent.enabled:
        return True
    return await _has_matching_grant(
        db,
        agent_id,
        user_id,
        user_role=user_role,
        permissions=(AgentGrantPermission.FORK.value, AgentGrantPermission.EDIT.value),
    )


def accessible_agent_filter(user_id: int, *, user_role: str | None = None):
    """返回可拼入 SQLAlchemy WHERE 子句的布尔表达式，筛选当前用户有权调用的启用智能体。"""
    subject_clauses = [
        and_(
            AgentGrant.subject_type == AgentGrantSubjectType.USER,
            AgentGrant.subject_id == str(user_id),
        )
    ]
    if user_role:
        subject_clauses.append(
            and_(
                AgentGrant.subject_type == AgentGrantSubjectType.ROLE,
                AgentGrant.subject_id == str(user_role),
            )
        )
    grant_exists = exists(
        select(1).where(
            AgentGrant.agent_id == AgentConfig.id,
            AgentGrant.is_deleted == 0,
            AgentGrant.status == 1,
            or_(*subject_clauses),
        )
    )
    return and_(
        AgentConfig.is_deleted == 0,
        AgentConfig.enabled.is_(True),
        or_(
            AgentConfig.is_system_default.is_(True),
            AgentConfig.owner_id == user_id,
            AgentConfig.visibility == Visibility.PUBLIC,
            grant_exists,
        ),
    )


async def can_use_agent(db: AsyncSession, agent_id: int, user_id: int, *, user_role: str | None = None) -> bool:
    """兼容语义入口：等价于 can_invoke_agent（要求未删除且启用）。"""
    return await can_invoke_agent(db, agent_id, user_id, user_role=user_role)


async def can_access_run_agent(
    db: AsyncSession,
    agent_id: int | None,
    user_id: int,
    *,
    user_role: str | None = None,
) -> bool:
    """按运行所引用的智能体复核当前用户查看权限（允许所有者查看已删除智能体的历史运行）。"""
    return agent_id is None or await can_read_agent_history(db, agent_id, user_id, user_role=user_role)
