# -*- coding: utf-8 -*-
"""智能体配置管理路由（v2）。"""

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.governance import PermissionCode
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor, require_permission
from app.db.session import get_db_session
from app.schemas.agent import AgentBindingsHealthOut, AgentBindingsUpgradeIn, AgentBindingsUpgradeOut, AgentCreateIn, AgentOut, AgentPageOut, AgentUpdateIn
import app.services.agents.service as ag
from app.services.runtime.lifecycle import drain_run_notifications

router = APIRouter(prefix="/agents", tags=["agents"])
_Actor = Annotated[RequestActorContext, Depends(get_current_actor)]
_CreateActor = Annotated[RequestActorContext, Depends(require_permission(PermissionCode.AGENT_CREATE))]
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_Ver = Annotated[int, Depends(require_if_match)]


def _out(response: Response, data: object) -> AgentOut:
    out = AgentOut.model_validate(data)
    set_etag(response, out.version)
    return out


@router.post("", response_model=AgentOut, status_code=201, summary="创建智能体")
async def create_agent_route(body: AgentCreateIn, response: Response, actor: _CreateActor, db: _Db) -> AgentOut:
    return _out(response, await ag.create_agent_config(db, actor.user_id, body, actor=actor))


@router.get("", response_model=AgentPageOut, summary="分页查询当前用户拥有的智能体")
async def list_agents_route(
    actor: _Actor,
    db: _Db,
    q: str | None = Query(default=None, max_length=64, description="按名称或描述检索"),
    category: str | None = Query(default=None, max_length=64, description="按分组筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    delegatable: bool | None = Query(default=None, description="按是否允许被委派筛选"),
    scope: Literal["mine", "public", "usable"] = Query(default="mine", description="可见范围筛选：mine 本人创建，public 平台公开，usable 本人或公开可用"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
) -> AgentPageOut:
    return await ag.list_owned_agents(
        db, actor.user_id, page, page_size, q=q, category=category, enabled=enabled, delegatable=delegatable, scope=scope, actor=actor
    )


@router.get("/{agent_id}", response_model=AgentOut, summary="查看智能体详情")
async def get_agent_route(agent_id: int, response: Response, actor: _Actor, db: _Db) -> AgentOut:
    return _out(
        response, await ag.serialize_agent(db, await ag.get_readable_agent(db, agent_id, actor.user_id, actor=actor), actor_id=actor.user_id, actor=actor)
    )


@router.post("/{agent_id}/update", response_model=AgentOut, summary="局部更新智能体配置")
async def update_agent_route(agent_id: int, body: AgentUpdateIn, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> AgentOut:
    return _out(response, await ag.update_agent_config(db, agent_id, actor.user_id, body, expected_version=ver, actor=actor))


@router.post("/{agent_id}/delete", status_code=204, response_class=Response, summary="软删除智能体")
async def delete_agent_route(agent_id: int, ver: _Ver, actor: _Actor, db: _Db) -> Response:
    await ag.delete_agent_config(db, agent_id, actor.user_id, expected_version=ver, actor=actor)
    await drain_run_notifications(db)
    return Response(status_code=204)


@router.get("/{agent_id}/bindings/health", response_model=AgentBindingsHealthOut, summary="检查智能体绑定的技能版本健康度")
async def get_bindings_health_route(agent_id: int, actor: _Actor, db: _Db) -> AgentBindingsHealthOut:
    return AgentBindingsHealthOut.model_validate(await ag.inspect_agent_bindings_health(db, agent_id, actor.user_id, actor=actor))


@router.post("/{agent_id}/bindings/upgrade", response_model=AgentBindingsUpgradeOut, summary="升级智能体已过期的技能绑定版本")
async def upgrade_bindings_route(agent_id: int, body: AgentBindingsUpgradeIn, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> AgentBindingsUpgradeOut:
    out = AgentBindingsUpgradeOut.model_validate(await ag.upgrade_agent_bindings(db, agent_id, actor.user_id, body, expected_version=ver, actor=actor))
    set_etag(response, out.agent.version)
    return out
