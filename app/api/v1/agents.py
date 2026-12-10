# -*- coding: utf-8 -*-
# @Time    : 2026-10-26 11:00:31
# @Author  : yangyuexiong
# @File    : agents.py

"""当前用户的私有 Agent 配置管理。"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent import AgentCreateIn, AgentShareIn, AgentUpdateIn
from app.schemas.runtime_limits import RuntimeLimitsOut
from app.services.agents.service import (
    create_agent_config,
    delete_agent_config,
    get_default_agent_summary,
    get_owned_agent,
    get_shared_agent_detail,
    grant_agent_share_access,
    list_agent_share_users,
    list_owned_agents,
    list_shared_agents_for_user,
    revoke_agent_share_access,
    search_agent_share_targets,
    serialize_agent,
    update_agent_config,
)
from app.services.artifacts.store import MAX_FILES

router = APIRouter(prefix="/agents", tags=["agents"])


@router.get("/runtime-limits", summary="查询附件限额及运行参数默认值")
async def runtime_limits(_admin: Admin = Depends(get_current_admin)):
    """仅向已登录用户返回页面所需的业务限额，不公开环境配置或密钥。"""
    config = get_config()
    limits = RuntimeLimitsOut(
        upload_max_bytes=config.ARTIFACT_UPLOAD_MAX_BYTES,
        context_max_bytes=config.ATTACHMENT_CONTEXT_MAX_BYTES,
        max_files=MAX_FILES,
        recursion_limit=config.RUNTIME_RECURSION_LIMIT,
        mcp_connect_timeout_seconds=config.MCP_CONNECT_TIMEOUT_SECONDS,
        mcp_discovery_timeout_seconds=config.MCP_DISCOVERY_TIMEOUT_SECONDS,
        mcp_call_timeout_seconds=config.MCP_CALL_TIMEOUT_SECONDS,
        script_execution_timeout_seconds=config.SCRIPT_EXECUTION_TIMEOUT_SECONDS,
        script_test_timeout_seconds=config.SCRIPT_TEST_TIMEOUT_SECONDS,
        default_model_timeout_seconds=config.AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS,
        max_model_timeout_seconds=config.AGENT_MAX_MODEL_TIMEOUT_SECONDS,
        default_tool_timeout_seconds=config.AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS,
        max_tool_timeout_seconds=config.AGENT_MAX_TOOL_TIMEOUT_SECONDS,
        default_max_output_tokens=config.AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
        max_output_tokens=config.AGENT_MAX_OUTPUT_TOKENS,
    )
    return api_response(data=limits.model_dump())


@router.post("", summary="创建私有智能体")
async def create_agent(body: AgentCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """验证默认模型后保存当前用户的私有 Agent 配置。"""
    return api_response(
        http_code=201,
        code=201,
        data=await create_agent_config(db, actor.id, body),
        datetime_format=False,
    )


@router.get("", summary="分页查询我的智能体")
async def list_agents(
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """仅分页展示当前用户未删除的 Agent 配置。"""
    return api_response(data=await list_owned_agents(db, actor.id, page, page_size), datetime_format=False)


@router.get("/default", summary="查询平台默认主控智能体摘要")
async def get_default_agent(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """返回全局默认主控智能体展示信息及当前用户是否可编辑。"""
    return api_response(data=await get_default_agent_summary(db, actor), datetime_format=False)


@router.get("/shared", summary="查询共享给我的智能体")
async def list_shared_agents(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """列出显式共享给当前用户且未删除的智能体安全资料。"""
    return api_response(data=await list_shared_agents_for_user(db, actor.id), is_pop=False)


@router.get("/shared/{agent_id}", summary="查询共享智能体资料")
async def get_shared_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """复核当前用户的使用授权后读取共享智能体安全资料。"""
    return api_response(data=await get_shared_agent_detail(db, agent_id, actor.id), datetime_format=False)


@router.get("/share-targets", summary="搜索可共享的用户")
async def search_share_targets(
    query: str = Query(min_length=2, max_length=64),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """仅按用户名搜索有效用户，不公开个人资料。"""
    return api_response(data=await search_agent_share_targets(db, actor.id, query), is_pop=False)


@router.get("/{agent_id}", summary="查询我的智能体详情")
async def get_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """读取当前用户的指定 Agent 配置（管理员可读取系统默认主控配置）。"""
    agent = await get_owned_agent(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN)
    return api_response(data=await serialize_agent(db, agent), datetime_format=False)


@router.get("/{agent_id}/shares", summary="查询智能体指定用户授权")
async def list_agent_shares(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """向智能体所有者列出显式获授权的用户。"""
    return api_response(data=await list_agent_share_users(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN), is_pop=False)


@router.post("/{agent_id}/shares", summary="授权指定用户使用智能体")
async def grant_agent_share(agent_id: int, body: AgentShareIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """校验所有权和目标用户状态，幂等授予智能体使用权限并记录审计。"""
    return api_response(data=await grant_agent_share_access(db, agent_id, actor.id, body.user_id, is_admin=actor.role == UserRole.ADMIN))


@router.delete("/{agent_id}/shares/{user_id}", summary="撤销指定用户的智能体授权")
async def revoke_agent_share(agent_id: int, user_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """撤销指定用户的智能体使用权限，并请求取消其未结束运行。"""
    await revoke_agent_share_access(db, agent_id, actor.id, user_id, is_admin=actor.role == UserRole.ADMIN)
    return api_response(message="授权已撤销")


@router.put("/{agent_id}", summary="修改我的智能体")
async def update_agent(agent_id: int, body: AgentUpdateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """使用期望版本原子更新配置，避免覆盖其他请求的编辑。"""
    return api_response(
        data=await update_agent_config(db, agent_id, actor.id, body, is_admin=actor.role == UserRole.ADMIN),
        datetime_format=False,
    )


@router.delete("/{agent_id}", summary="删除我的智能体")
async def delete_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_agent_config(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN)
    return api_response(message="智能体已删除")
