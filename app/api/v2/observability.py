# -*- coding: utf-8 -*-
"""可观测性域路由：个人追踪列表、端到端轨迹回放、脱敏 JSONL 导出、步骤分叉、评测提取与聚合概览（v2）。"""

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.run import RunState, RunTriggerSource
from app.core.http import require_idempotency_key, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent_session import SessionOut
from app.schemas.observability import (
    ObservabilityOverviewOut,
    RunTrajectoryOut,
    TraceListPageOut,
    TrajectoryEvalSampleOut,
)
from app.services.observability.metrics import get_observability_overview, list_user_traces
from app.services.observability.replay import (
    export_sanitized_trajectory_jsonl,
    extract_evaluation_sample,
    fork_run_step,
    load_run_trajectory,
)

router = APIRouter(prefix="/observability", tags=["observability"])


@router.get("/traces", response_model=TraceListPageOut, summary="分页检索当前用户的运行追踪列表")
async def list_traces_route(
    session_id: str | None = Query(default=None, max_length=36, description="按会话 ID 筛选"),
    agent_id: int | None = Query(default=None, ge=1, description="按智能体 ID 筛选"),
    model_id: int | None = Query(default=None, ge=1, description="按模型 ID 筛选"),
    automation_id: str | None = Query(default=None, max_length=36, description="按自动化规则 ID 筛选"),
    is_automation: bool | None = Query(default=None, description="是否仅看自动化触发的运行"),
    state: RunState | None = Query(default=None, description="按运行状态筛选"),
    trigger_source: RunTriggerSource | None = Query(default=None, description="按发起源筛选"),
    failure_code: str | None = Query(default=None, max_length=64, description="按脱敏故障码筛选"),
    since: datetime | None = Query(default=None, description="起始时间（ISO 8601）"),
    until: datetime | None = Query(default=None, description="截止时间（ISO 8601）"),
    min_duration_ms: int | None = Query(default=None, ge=0, description="最小耗时阈值（毫秒）"),
    include_subagents: bool = Query(default=False, description="是否包含委派子运行"),
    search: str | None = Query(default=None, max_length=128, description="按运行 ID、Trace ID、会话标题、智能体或输入正文检索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页条数"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> TraceListPageOut:
    return await list_user_traces(
        db,
        actor.id,
        session_id=session_id,
        agent_id=agent_id,
        model_id=model_id,
        automation_id=automation_id,
        is_automation=is_automation,
        state=state,
        trigger_source=trigger_source,
        failure_code=failure_code,
        since=since,
        until=until,
        min_duration_ms=min_duration_ms,
        include_subagents=include_subagents,
        search=search,
        page=page,
        page_size=page_size,
    )


@router.get("/runs/{run_id}/trajectory", response_model=RunTrajectoryOut, summary="获取单次运行的完整端到端轨迹回放")
async def get_run_trajectory_route(
    run_id: str,
    include_subagents: bool = Query(default=True, description="是否聚合委派子代理轨迹与 Span"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> RunTrajectoryOut:
    return await load_run_trajectory(
        db,
        run_id,
        actor.id,
        include_subagents=include_subagents,
    )


@router.get(
    "/runs/{run_id}/trajectory/export",
    response_class=StreamingResponse,
    summary="导出脱敏后的 NDJSON 格式运行轨迹文件",
)
async def export_run_trajectory_route(
    run_id: str,
    include_subagents: bool = Query(default=True, description="是否包含委派子代理轨迹"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> StreamingResponse:
    chunks, filename = await export_sanitized_trajectory_jsonl(
        db,
        run_id,
        actor.id,
        include_subagents=include_subagents,
    )
    return StreamingResponse(
        chunks,
        media_type="application/x-ndjson",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
        },
    )


@router.post(
    "/runs/{run_id}/steps/{span_id}/fork",
    response_model=SessionOut,
    status_code=201,
    summary="从指定可分叉步骤检查点分叉出独立新会话",
)
async def fork_run_step_route(
    run_id: str,
    span_id: str,
    response: Response,
    idempotency_key: str = Depends(require_idempotency_key),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SessionOut:
    out, created = await fork_run_step(
        db,
        run_id,
        span_id,
        idempotency_key,
        actor.id,
        run_settings=get_config().to_run_runtime_settings(),
    )
    response.status_code = 201 if created else 200
    set_etag(response, out.version)
    return out


@router.post(
    "/runs/{run_id}/to-evaluation-sample",
    response_model=TrajectoryEvalSampleOut,
    summary="从单次运行提取 Agent Studio 提示词评测样本",
)
async def extract_evaluation_sample_route(
    run_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> TrajectoryEvalSampleOut:
    return await extract_evaluation_sample(db, run_id, actor.id)


@router.get("/overview", response_model=ObservabilityOverviewOut, summary="查询个人或全局匿名化可观测性聚合指标概览")
async def get_observability_overview_route(
    scope: Literal["personal", "global"] = Query(default="personal", description="统计范围（personal 个人或 global 管理员全局匿名）"),
    window_days: int = Query(default=7, ge=1, le=90, description="统计时间窗口天数"),
    agent_id: int | None = Query(default=None, ge=1, description="按智能体 ID 筛选（仅 personal 视图生效）"),
    model_id: int | None = Query(default=None, ge=1, description="按模型 ID 筛选"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ObservabilityOverviewOut:
    otlp_enabled = bool(get_config().OBSERVABILITY_OTLP_ENDPOINT.strip())
    return await get_observability_overview(
        db,
        actor_id=actor.id,
        actor_role=str(actor.role),
        scope=scope,
        window_days=window_days,
        agent_id=agent_id,
        model_id=model_id,
        otlp_enabled=otlp_enabled,
    )
