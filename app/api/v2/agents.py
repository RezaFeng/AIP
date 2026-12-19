# -*- coding: utf-8 -*-
"""智能体配置管理路由（v2）。"""

from typing import Literal

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.governance import PermissionCode
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor, require_permission
from app.db.session import get_db_session
from app.schemas.agent import (
    AgentBindingsHealthOut,
    AgentBindingsUpgradeIn,
    AgentBindingsUpgradeOut,
    AgentCreateIn,
    AgentOut,
    AgentPageOut,
    AgentUpdateIn,
)
from app.services.agents.service import (
    create_agent_config,
    delete_agent_config,
    get_readable_agent,
    inspect_agent_bindings_health,
    list_owned_agents,
    serialize_agent,
    update_agent_config,
    upgrade_agent_bindings,
)
from app.services.runtime.lifecycle import drain_run_notifications

router = APIRouter(prefix="/agents", tags=["agents"])


@router.post("", response_model=AgentOut, status_code=201, summary="创建智能体")
async def create_agent_route(
    body: AgentCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.AGENT_CREATE)),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await create_agent_config(db, actor.user_id, body, actor=actor)
    out = AgentOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.get("", response_model=AgentPageOut, summary="分页查询当前用户拥有的智能体")
async def list_agents_route(
    q: str | None = Query(default=None, max_length=64, description="按名称或描述检索"),
    category: str | None = Query(default=None, max_length=64, description="按分组筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    delegatable: bool | None = Query(default=None, description="按是否允许被委派筛选"),
    scope: Literal["mine", "public", "usable"] = Query(default="mine", description="可见范围筛选：mine 本人创建，public 平台公开，usable 本人或公开可用"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> AgentPageOut:
    return await list_owned_agents(
        db,
        actor.user_id,
        page,
        page_size,
        q=q,
        category=category,
        enabled=enabled,
        delegatable=delegatable,
        scope=scope,
        actor=actor,
    )


@router.get("/{agent_id}", response_model=AgentOut, summary="查看智能体详情")
async def get_agent_route(
    agent_id: int,
    response: Response,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    agent = await get_readable_agent(db, agent_id, actor.user_id, actor=actor)
    out = AgentOut.model_validate(await serialize_agent(db, agent, actor_id=actor.user_id, actor=actor))
    set_etag(response, out.version)
    return out


@router.post("/{agent_id}/update", response_model=AgentOut, summary="局部更新智能体配置")
async def update_agent_route(
    agent_id: int,
    body: AgentUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await update_agent_config(
        db,
        agent_id,
        actor.user_id,
        body,
        expected_version=expected_version,
        actor=actor,
    )
    out = AgentOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{agent_id}/delete", status_code=204, response_class=Response, summary="软删除智能体")
async def delete_agent_route(
    agent_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_agent_config(
        db,
        agent_id,
        actor.user_id,
        expected_version=expected_version,
        actor=actor,
    )
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return Response(status_code=204)


@router.get("/{agent_id}/bindings/health", response_model=AgentBindingsHealthOut, summary="检查智能体绑定的技能版本健康度")
async def get_bindings_health_route(
    agent_id: int,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> AgentBindingsHealthOut:
    raw = await inspect_agent_bindings_health(
        db,
        agent_id,
        actor.user_id,
        actor=actor,
    )
    return AgentBindingsHealthOut.model_validate(raw)


@router.post("/{agent_id}/bindings/upgrade", response_model=AgentBindingsUpgradeOut, summary="升级智能体已过期的技能绑定版本")
async def upgrade_bindings_route(
    agent_id: int,
    body: AgentBindingsUpgradeIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> AgentBindingsUpgradeOut:
    raw = await upgrade_agent_bindings(
        db,
        agent_id,
        actor.user_id,
        body,
        expected_version=expected_version,
        actor=actor,
    )
    out = AgentBindingsUpgradeOut.model_validate(raw)
    set_etag(response, out.agent.version)
    return out
