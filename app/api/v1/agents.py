# -*- coding: utf-8 -*-
"""智能体配置管理、企业广场、复刻、多主体 RBAC 授权、不可变修订与依赖升级薄路由。"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent import (
    AgentBindingsUpgradeIn,
    AgentCreateIn,
    AgentForkIn,
    AgentGrantIn,
    AgentRevisionPublishIn,
    AgentRevisionRollbackIn,
    AgentUpdateIn,
)
from app.schemas.runtime_limits import RuntimeLimitsOut
from app.services.agents.revisions import (
    get_agent_revision_detail,
    inspect_agent_bindings_health,
    list_agent_revisions,
    publish_agent_revision,
    rollback_agent_revision,
    upgrade_agent_bindings,
)
from app.services.agents.service import (
    create_agent_config,
    delete_agent_config,
    fork_agent_config,
    get_catalog_agent_detail,
    get_default_agent_summary,
    get_editable_agent,
    get_shared_agent_detail,
    list_agent_grants,
    list_catalog_agents,
    list_owned_agents,
    list_shared_agents_for_user,
    revoke_agent_grant,
    search_agent_share_targets,
    serialize_agent,
    update_agent_config,
    upsert_agent_grant,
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


@router.post("", summary="创建智能体")
async def create_agent(body: AgentCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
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
    return api_response(data=await list_owned_agents(db, actor.id, page, page_size), datetime_format=False)


@router.get("/default", summary="查询平台默认主控智能体摘要")
async def get_default_agent(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await get_default_agent_summary(db, actor), datetime_format=False)


@router.get("/catalog", summary="分页浏览企业公开智能体广场")
async def list_catalog(
    category: str | None = Query(None, max_length=64, description="按分类筛选"),
    query: str | None = Query(None, max_length=64, description="按名称或描述关键字搜索"),
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await list_catalog_agents(
            db,
            actor.id,
            category=category,
            query=query,
            page=page,
            page_size=page_size,
            user_role=actor.role,
        ),
        datetime_format=False,
    )


@router.get("/catalog/{agent_id}", summary="查询企业公开广场智能体详情")
async def get_catalog_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(
        data=await get_catalog_agent_detail(db, agent_id, actor.id, user_role=actor.role),
        datetime_format=False,
    )


@router.get("/shared", summary="查询共享给我的智能体")
async def list_shared_agents(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_shared_agents_for_user(db, actor.id, user_role=actor.role), is_pop=False)


@router.get("/shared/{agent_id}", summary="查询共享智能体资料")
async def get_shared_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(
        data=await get_shared_agent_detail(db, agent_id, actor.id, user_role=actor.role),
        datetime_format=False,
    )


@router.get("/share-targets", summary="搜索可授权的用户")
async def search_share_targets(
    query: str = Query(min_length=2, max_length=64),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await search_agent_share_targets(db, actor.id, query), is_pop=False)


@router.get("/{agent_id}", summary="查询可编辑的智能体详情")
async def get_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    agent = await get_editable_agent(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN)
    return api_response(data=await serialize_agent(db, agent), datetime_format=False)


@router.put("/{agent_id}", summary="更新智能体配置")
async def update_agent(agent_id: int, body: AgentUpdateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(
        data=await update_agent_config(db, agent_id, actor.id, body, is_admin=actor.role == UserRole.ADMIN),
        datetime_format=False,
    )


@router.delete("/{agent_id}", summary="删除智能体")
async def delete_agent(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_agent_config(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN)
    return api_response(message="智能体已删除")


@router.post("/{agent_id}/fork", summary="复刻公开或共享智能体为我的私有副本")
async def fork_agent(
    agent_id: int,
    body: AgentForkIn = AgentForkIn(),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        http_code=201,
        code=201,
        data=await fork_agent_config(db, agent_id, actor.id, body, user_role=actor.role),
        datetime_format=False,
    )


@router.get("/{agent_id}/grants", summary="查询智能体企业级多主体授权列表")
async def list_grants(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(
        data=await list_agent_grants(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN),
        is_pop=False,
    )


@router.post("/{agent_id}/grants", summary="授予或变更用户/角色权限（use / fork / edit）")
async def upsert_grant(
    agent_id: int,
    body: AgentGrantIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await upsert_agent_grant(db, agent_id, actor.id, body, is_admin=actor.role == UserRole.ADMIN),
        datetime_format=False,
    )


@router.delete("/{agent_id}/grants/{grant_id}", summary="撤销指定授权记录")
async def delete_grant(
    agent_id: int,
    grant_id: int,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await revoke_agent_grant(db, agent_id, actor.id, grant_id, is_admin=actor.role == UserRole.ADMIN)
    return api_response(message="授权已撤销")


@router.get("/{agent_id}/revisions", summary="分页查询不可变修订版本列表")
async def list_revisions(
    agent_id: int,
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await list_agent_revisions(
            db,
            agent_id,
            actor.id,
            is_admin=actor.role == UserRole.ADMIN,
            page=page,
            page_size=page_size,
        ),
        datetime_format=False,
    )


@router.post("/{agent_id}/revisions/publish", summary="将当前草稿正式发布为不可变修订版")
async def publish_revision(
    agent_id: int,
    body: AgentRevisionPublishIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await publish_agent_revision(db, agent_id, actor.id, body, is_admin=actor.role == UserRole.ADMIN),
        datetime_format=False,
    )


@router.get("/{agent_id}/revisions/{revision}", summary="查看修订版全量快照及结构化 Diff")
async def get_revision_detail(
    agent_id: int,
    revision: int,
    base: int | None = Query(None, ge=1, description="可选的基准对比修订号"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await get_agent_revision_detail(
            db,
            agent_id,
            revision,
            actor.id,
            base_revision=base,
            is_admin=actor.role == UserRole.ADMIN,
        ),
        datetime_format=False,
    )


@router.post("/{agent_id}/revisions/{revision}/rollback", summary="O(1) 全配置回滚至指定修订版")
async def rollback_revision(
    agent_id: int,
    revision: int,
    body: AgentRevisionRollbackIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await rollback_agent_revision(
            db,
            agent_id,
            revision,
            actor.id,
            body,
            is_admin=actor.role == UserRole.ADMIN,
        ),
        datetime_format=False,
    )


@router.get("/{agent_id}/bindings/health", summary="检查已绑定 Skill/Tool 的版本滞后状态")
async def bindings_health(agent_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(
        data=await inspect_agent_bindings_health(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN),
        datetime_format=False,
    )


@router.post("/{agent_id}/bindings/upgrade", summary="一键升级过期的 Skill/Tool 绑定版本")
async def bindings_upgrade(
    agent_id: int,
    body: AgentBindingsUpgradeIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(
        data=await upgrade_agent_bindings(db, agent_id, actor.id, body, is_admin=actor.role == UserRole.ADMIN),
        datetime_format=False,
    )
