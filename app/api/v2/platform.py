# -*- coding: utf-8 -*-
"""平台运维域路由：运行限额、内置能力目录、审计日志与用户个人专属默认主控智能体。"""

from datetime import datetime

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user, require_admin_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent import AgentOut, AgentUpdateIn, DefaultAgentSummaryOut
from app.schemas.auth import AuditEventPageOut
from app.schemas.runtime_limits import BuiltinCapabilityOut, RuntimeLimitsOut
from app.services.agents.service import get_default_agent_summary, update_default_agent_config
from app.services.artifacts.codecs import MAX_FILES, context_max_bytes, image_upload_max_bytes, upload_max_bytes
from app.services.auth.identity import list_audit_events
from app.services.tools.registry import list_builtin_capabilities

router = APIRouter(prefix="/platform", tags=["platform"])
tools_catalog_router = APIRouter(tags=["tools"])


@router.get("/runtime-limits", response_model=RuntimeLimitsOut, summary="查询平台运行参数限额")
async def get_runtime_limits(_: Admin = Depends(get_current_user)) -> RuntimeLimitsOut:
    cfg = get_config()
    artifact_settings = cfg.to_artifact_settings()
    return RuntimeLimitsOut(
        upload_max_bytes=upload_max_bytes(artifact_settings),
        image_upload_max_bytes=image_upload_max_bytes(artifact_settings),
        context_max_bytes=context_max_bytes(artifact_settings),
        max_files=MAX_FILES,
        recursion_limit=cfg.RUNTIME_RECURSION_LIMIT,
        mcp_connect_timeout_seconds=cfg.MCP_CONNECT_TIMEOUT_SECONDS,
        mcp_discovery_timeout_seconds=cfg.MCP_DISCOVERY_TIMEOUT_SECONDS,
        mcp_call_timeout_seconds=cfg.MCP_CALL_TIMEOUT_SECONDS,
        default_model_timeout_seconds=cfg.AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS,
        max_model_timeout_seconds=cfg.AGENT_MAX_MODEL_TIMEOUT_SECONDS,
        default_tool_timeout_seconds=cfg.AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS,
        max_tool_timeout_seconds=cfg.AGENT_MAX_TOOL_TIMEOUT_SECONDS,
        default_max_output_tokens=cfg.AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
        max_output_tokens=cfg.AGENT_MAX_OUTPUT_TOKENS,
    )


@router.get("/audit-events", response_model=AuditEventPageOut, summary="游标分页查询审计日志")
async def get_audit_events(
    action: str | None = Query(default=None, max_length=64, description="按动作标识筛选"),
    actor_id: int | None = Query(default=None, ge=1, description="按操作者用户 ID 筛选"),
    since: datetime | None = Query(default=None, description="起始时间（RFC 3339）"),
    until: datetime | None = Query(default=None, description="截止时间（RFC 3339）"),
    cursor: str | None = Query(default=None, max_length=64, description="游标"),
    limit: int = Query(default=50, ge=1, le=200, description="每页数量"),
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> AuditEventPageOut:
    return await list_audit_events(db, action=action, actor_id=actor_id, since=since, until=until, cursor=cursor, limit=limit)


@router.get("/default-agent", response_model=DefaultAgentSummaryOut, summary="查看个人默认助手配置")
async def get_default_agent(
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> DefaultAgentSummaryOut:
    summary = await get_default_agent_summary(db, actor)
    set_etag(response, summary.version)
    return summary


@router.post("/default-agent/update", response_model=AgentOut, summary="更新个人默认助手配置")
async def update_default_agent(
    body: AgentUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await update_default_agent_config(db, actor.id, body, expected_version=expected_version)
    agent_out = AgentOut.model_validate(raw)
    set_etag(response, agent_out.version)
    return agent_out


@tools_catalog_router.get("/builtin-capabilities", response_model=list[BuiltinCapabilityOut], summary="查看平台内置能力目录")
async def get_builtin_capabilities_route(_: Admin = Depends(get_current_user)) -> list[BuiltinCapabilityOut]:
    return [BuiltinCapabilityOut.model_validate(item) for item in list_builtin_capabilities()]
