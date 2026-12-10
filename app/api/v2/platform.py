# -*- coding: utf-8 -*-
"""平台运维域路由：运行限额、执行器监控、全局运行、审计日志与系统默认智能体。"""

from datetime import datetime

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.run import PlatformRunWindow, RunState
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user, require_admin_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent import AgentOut, AgentUpdateIn, DefaultAgentSummaryOut
from app.schemas.auth import AuditEventPageOut
from app.schemas.run import PlatformRunPage, WorkerStatusOut
from app.schemas.runtime_limits import RuntimeLimitsOut
from app.services.agents.service import get_default_agent_summary, update_default_agent_config
from app.services.artifacts.codecs import context_max_bytes
from app.services.artifacts.store import MAX_FILES, upload_max_bytes
from app.services.auth.identity import list_audit_events
from app.services.runs.queries import list_platform_runs
from app.services.worker.monitor import inspect_worker_status

router = APIRouter(prefix="/platform", tags=["platform"])


@router.get("/runtime-limits", response_model=RuntimeLimitsOut, summary="查询平台运行参数限额")
async def get_runtime_limits(_: Admin = Depends(get_current_user)) -> RuntimeLimitsOut:
    cfg = get_config()
    artifact_settings = cfg.to_artifact_settings()
    return RuntimeLimitsOut(
        upload_max_bytes=upload_max_bytes(artifact_settings),
        context_max_bytes=context_max_bytes(artifact_settings),
        max_files=MAX_FILES,
        recursion_limit=cfg.RUNTIME_RECURSION_LIMIT,
        mcp_connect_timeout_seconds=cfg.MCP_CONNECT_TIMEOUT_SECONDS,
        mcp_discovery_timeout_seconds=cfg.MCP_DISCOVERY_TIMEOUT_SECONDS,
        mcp_call_timeout_seconds=cfg.MCP_CALL_TIMEOUT_SECONDS,
        script_execution_timeout_seconds=cfg.SCRIPT_EXECUTION_TIMEOUT_SECONDS,
        script_test_timeout_seconds=cfg.SCRIPT_TEST_TIMEOUT_SECONDS,
        default_model_timeout_seconds=cfg.AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS,
        max_model_timeout_seconds=cfg.AGENT_MAX_MODEL_TIMEOUT_SECONDS,
        default_tool_timeout_seconds=cfg.AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS,
        max_tool_timeout_seconds=cfg.AGENT_MAX_TOOL_TIMEOUT_SECONDS,
        default_max_output_tokens=cfg.AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
        max_output_tokens=cfg.AGENT_MAX_OUTPUT_TOKENS,
    )


@router.get("/workers", response_model=WorkerStatusOut, summary="查看执行器状态与近期指标")
async def get_workers(
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> WorkerStatusOut:
    data = await inspect_worker_status(db)
    return WorkerStatusOut.model_validate(data)


@router.get("/runs", response_model=PlatformRunPage, summary="分页查询平台全局运行")
async def get_platform_runs(
    window: PlatformRunWindow = Query(default=PlatformRunWindow.DAY, description="统计时间窗口"),
    state: RunState | None = Query(default=None, description="按运行状态筛选"),
    through: int | None = Query(default=None, ge=0, description="统计截止时间戳（毫秒）"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> PlatformRunPage:
    return await list_platform_runs(db, actor.id, window, state, page, page_size, through)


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


@router.get("/default-agent", response_model=DefaultAgentSummaryOut, summary="查看系统默认助手配置")
async def get_default_agent(
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> DefaultAgentSummaryOut:
    summary = await get_default_agent_summary(db, actor)
    set_etag(response, summary.version)
    return summary


@router.post("/default-agent/update", response_model=AgentOut, summary="更新系统默认助手配置")
async def update_default_agent(
    body: AgentUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await update_default_agent_config(db, actor.id, body, expected_version=expected_version)
    agent_out = AgentOut.model_validate(raw)
    set_etag(response, agent_out.version)
    return agent_out
