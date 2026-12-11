# -*- coding: utf-8 -*-
"""智能体配置、不可变修订版、依赖绑定健康检查与异步 Prompt 评测路由（v2）。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.http import require_idempotency_key, require_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent import (
    AgentBindingsHealthOut,
    AgentBindingsUpgradeIn,
    AgentBindingsUpgradeOut,
    AgentCreateIn,
    AgentEvaluationCreateIn,
    AgentEvaluationOut,
    AgentEvaluationPageOut,
    AgentOut,
    AgentPageOut,
    AgentPublishedRevisionSetIn,
    AgentRevisionCreateIn,
    AgentRevisionDetailOut,
    AgentRevisionPageOut,
    AgentUpdateIn,
    EvaluationSampleReviewIn,
)
from app.services.agents.prompt_history import (
    cancel_agent_evaluation,
    enqueue_agent_evaluation,
    get_agent_evaluation,
    list_agent_evaluations,
    review_evaluation_sample,
)
from app.services.agents.revisions import (
    create_agent_revision,
    get_agent_revision_detail,
    inspect_agent_bindings_health,
    list_agent_revisions,
    set_published_revision,
    upgrade_agent_bindings,
)
from app.services.agents.service import (
    create_agent_config,
    delete_agent_config,
    get_owned_agent,
    list_owned_agents,
    serialize_agent,
    update_agent_config,
)
from app.services.runs.lifecycle import drain_run_notifications

router = APIRouter(prefix="/agents", tags=["agents"])


@router.post("", response_model=AgentOut, status_code=201, summary="创建智能体")
async def create_agent_route(
    body: AgentCreateIn,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await create_agent_config(db, actor.id, body)
    out = AgentOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.get("", response_model=AgentPageOut, summary="分页查询当前用户拥有的智能体")
async def list_agents_route(
    q: str | None = Query(default=None, max_length=64, description="按名称或描述检索"),
    category: str | None = Query(default=None, max_length=64, description="按分组筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    delegatable: bool | None = Query(default=None, description="按是否允许被委派筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentPageOut:
    return await list_owned_agents(
        db,
        actor.id,
        page,
        page_size,
        q=q,
        category=category,
        enabled=enabled,
        delegatable=delegatable,
    )


@router.get("/{agent_id}", response_model=AgentOut, summary="查看智能体详情")
async def get_agent_route(
    agent_id: int,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    agent = await get_owned_agent(db, agent_id, actor.id, is_admin=actor.role == UserRole.ADMIN)
    out = AgentOut.model_validate(await serialize_agent(db, agent))
    set_etag(response, out.version)
    return out


@router.post("/{agent_id}/update", response_model=AgentOut, summary="局部更新智能体草稿配置")
async def update_agent_route(
    agent_id: int,
    body: AgentUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await update_agent_config(
        db,
        agent_id,
        actor.id,
        body,
        expected_version=expected_version,
        is_admin=actor.role == UserRole.ADMIN,
    )
    out = AgentOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{agent_id}/delete", status_code=204, response_class=Response, summary="软删除智能体")
async def delete_agent_route(
    agent_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_agent_config(
        db,
        agent_id,
        actor.id,
        expected_version=expected_version,
        is_admin=actor.role == UserRole.ADMIN,
    )
    await drain_run_notifications(db, redis_enabled=get_config().REDIS_ENABLED)
    return Response(status_code=204)


@router.get("/{agent_id}/revisions", response_model=AgentRevisionPageOut, summary="分页查询智能体不可变修订版历史")
async def list_agent_revisions_route(
    agent_id: int,
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentRevisionPageOut:
    raw = await list_agent_revisions(
        db,
        agent_id,
        actor.id,
        page=page,
        page_size=page_size,
        is_admin=actor.role == UserRole.ADMIN,
    )
    return AgentRevisionPageOut.model_validate(raw)


@router.post("/{agent_id}/revisions", response_model=AgentOut, status_code=201, summary="发布智能体新修订版快照")
async def create_agent_revision_route(
    agent_id: int,
    body: AgentRevisionCreateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await create_agent_revision(
        db,
        agent_id,
        actor.id,
        body,
        expected_version=expected_version,
        is_admin=actor.role == UserRole.ADMIN,
    )
    out = AgentOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.get("/{agent_id}/revisions/{revision}", response_model=AgentRevisionDetailOut, summary="查看指定智能体修订版详情")
async def get_agent_revision_route(
    agent_id: int,
    revision: int,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentRevisionDetailOut:
    raw = await get_agent_revision_detail(
        db,
        agent_id,
        revision,
        actor.id,
        is_admin=actor.role == UserRole.ADMIN,
    )
    return AgentRevisionDetailOut.model_validate(raw)


@router.post("/{agent_id}/published-revision/set", response_model=AgentOut, summary="切换或回滚智能体当前生效修订版")
async def set_published_revision_route(
    agent_id: int,
    body: AgentPublishedRevisionSetIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentOut:
    raw = await set_published_revision(
        db,
        agent_id,
        actor.id,
        body,
        expected_version=expected_version,
        is_admin=actor.role == UserRole.ADMIN,
    )
    out = AgentOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.get("/{agent_id}/bindings/health", response_model=AgentBindingsHealthOut, summary="检查智能体绑定的技能与工具版本健康度")
async def get_bindings_health_route(
    agent_id: int,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentBindingsHealthOut:
    raw = await inspect_agent_bindings_health(
        db,
        agent_id,
        actor.id,
        is_admin=actor.role == UserRole.ADMIN,
    )
    return AgentBindingsHealthOut.model_validate(raw)


@router.post("/{agent_id}/bindings/upgrade", response_model=AgentBindingsUpgradeOut, summary="升级智能体已过期的技能与工具绑定版本")
async def upgrade_bindings_route(
    agent_id: int,
    body: AgentBindingsUpgradeIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentBindingsUpgradeOut:
    raw = await upgrade_agent_bindings(
        db,
        agent_id,
        actor.id,
        body,
        expected_version=expected_version,
        is_admin=actor.role == UserRole.ADMIN,
    )
    out = AgentBindingsUpgradeOut.model_validate(raw)
    set_etag(response, out.agent.version)
    return out


@router.post("/{agent_id}/evaluations", response_model=AgentEvaluationOut, status_code=202, summary="提交异步提示词评测对比任务")
async def create_evaluation_route(
    agent_id: int,
    body: AgentEvaluationCreateIn,
    response: Response,
    idempotency_key: str = Depends(require_idempotency_key),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentEvaluationOut:
    out, created = await enqueue_agent_evaluation(
        db,
        agent_id,
        actor.id,
        body,
        idempotency_key=idempotency_key,
        is_admin=actor.role == UserRole.ADMIN,
        redis_enabled=get_config().REDIS_ENABLED,
    )
    response.status_code = 202 if created else 200
    set_etag(response, out.version)
    return out


@router.get("/{agent_id}/evaluations", response_model=AgentEvaluationPageOut, summary="分页查询智能体提示词评测任务列表")
async def list_evaluations_route(
    agent_id: int,
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentEvaluationPageOut:
    return await list_agent_evaluations(
        db,
        agent_id,
        actor.id,
        page=page,
        page_size=page_size,
        is_admin=actor.role == UserRole.ADMIN,
    )


@router.get("/{agent_id}/evaluations/{evaluation_id}", response_model=AgentEvaluationOut, summary="查看提示词评测任务详情与样本结果")
async def get_evaluation_route(
    agent_id: int,
    evaluation_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentEvaluationOut:
    out = await get_agent_evaluation(
        db,
        agent_id,
        evaluation_id,
        actor.id,
        is_admin=actor.role == UserRole.ADMIN,
    )
    set_etag(response, out.version)
    return out


@router.post("/{agent_id}/evaluations/{evaluation_id}/cancel", response_model=AgentEvaluationOut, summary="取消排队中或执行中的评测任务")
async def cancel_evaluation_route(
    agent_id: int,
    evaluation_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentEvaluationOut:
    out = await cancel_agent_evaluation(
        db,
        agent_id,
        evaluation_id,
        actor.id,
        is_admin=actor.role == UserRole.ADMIN,
    )
    set_etag(response, out.version)
    return out


@router.post("/{agent_id}/evaluations/{evaluation_id}/samples/{sample_index}/review", response_model=AgentEvaluationOut, summary="人工评审评测样本结果")
async def review_evaluation_sample_route(
    agent_id: int,
    evaluation_id: str,
    sample_index: int,
    body: EvaluationSampleReviewIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> AgentEvaluationOut:
    out = await review_evaluation_sample(
        db,
        agent_id,
        evaluation_id,
        sample_index,
        actor.id,
        body,
        expected_version=expected_version,
        is_admin=actor.role == UserRole.ADMIN,
    )
    set_etag(response, out.version)
    return out
