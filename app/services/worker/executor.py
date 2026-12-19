"""Worker 侧单次 Run 执行装配：模型/回退链解析与批量租约接入。"""

import asyncio


from pydantic_ai.models import Model
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import qos_lane_for_run
from app.core.enums.governance import ResourceType
from app.core.enums.model import ModelCallRole
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.service import can_execute_run_agent, is_agent_published, project_agent_for_consumer
from app.services.auth.grants import GrantPrincipalContext, has_resource_grant, resolve_principal_context
from app.services.auth.tenants import get_tenant_caller_identity, get_tenant_max_model_concurrency
from app.services.runtime.execution import ModelResolver, execute_text_run
from app.services.providers.availability import check_model_eligibility
from app.services.providers.gateway import RequestContext, build_chat_model, resolve_model_targets
from app.services.runtime.lifecycle import RunConflictError
from app.services.tools.bindings import ToolResolver
from app.services.worker.admission import BatchLeaseManager, make_single_run_cancel_watcher
from app.services.worker.admission import ClaimedRun, claim_next_run


async def _is_model_authorized_for_ctx(
    db: AsyncSession,
    model: ModelCatalog,
    ctx: GrantPrincipalContext,
) -> bool:
    if model.tenant_id is not None or ctx.is_platform_admin:
        return True
    return await has_resource_grant(db, ctx, ResourceType.MODEL, model.id)


async def _pick_run_model_and_provider(
    db: AsyncSession,
    run: AgentRun,
    *,
    principal_ctx: GrantPrincipalContext | None = None,
) -> tuple[ModelCatalog, ProviderConnection, list[int]]:
    ctx = principal_ctx or await resolve_principal_context(
        db,
        tenant_id=run.tenant_id,
        user_id=run.owner_id,
        space_id=run.space_id,
    )
    primary_model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
    primary_provider = (
        await db.get(ProviderConnection, primary_model.provider_id)
        if primary_model is not None
        else None
    )
    raw_agent = await db.get(AgentConfig, run.agent_id) if run.agent_id is not None else None
    agent = (
        project_agent_for_consumer(raw_agent, is_owner=False)
        if (raw_agent is not None and raw_agent.owner_id != run.owner_id and is_agent_published(raw_agent))
        else raw_agent
    )
    fallback_ids = (
        [int(mid) for mid in (agent.fallback_model_ids or ()) if isinstance(mid, int) and mid > 0]
        if agent is not None
        else []
    )
    primary_authorized = primary_model is not None and await _is_model_authorized_for_ctx(db, primary_model, ctx)
    primary_available = (
        primary_authorized
        and primary_model is not None
        and primary_model.status == 1
        and primary_model.is_deleted == 0
        and primary_provider is not None
        and primary_provider.status == 1
        and primary_provider.is_deleted == 0
        and primary_model.availability_failure is None
    )
    primary_eligible = (
        primary_available
        and check_model_eligibility(
            primary_model,
            primary_provider,
            max_output_tokens=run.agent_max_output_tokens,
            thinking_mode=run.agent_thinking_mode,
            requires_tools=False,
        )
        is None
    )
    if primary_eligible:
        assert primary_model is not None and primary_provider is not None
        return primary_model, primary_provider, fallback_ids

    for candidate_id in fallback_ids:
        if candidate_id == run.model_id:
            continue
        cand_model = await db.get(ModelCatalog, candidate_id)
        if cand_model is None or not await _is_model_authorized_for_ctx(db, cand_model, ctx):
            continue
        cand_provider = await db.get(ProviderConnection, cand_model.provider_id)
        if (
            cand_provider is not None
            and check_model_eligibility(
                cand_model,
                cand_provider,
                max_output_tokens=run.agent_max_output_tokens,
                thinking_mode=run.agent_thinking_mode,
                requires_tools=False,
            )
            is None
        ):
            remaining_fallbacks = [fid for fid in fallback_ids if fid != cand_model.id]
            return cand_model, cand_provider, remaining_fallbacks

    if primary_available:
        assert primary_model is not None and primary_provider is not None
        return primary_model, primary_provider, fallback_ids
    if primary_model is not None and not primary_authorized:
        raise RunConflictError("当前租户或用户未获授权使用该平台共享模型")
    if primary_model is None or primary_model.status != 1 or primary_model.is_deleted != 0:
        raise RunConflictError("模型不可用")
    raise RunConflictError("供应商连接不可用")


async def resolve_stored_model(
    db: AsyncSession,
    run: AgentRun,
    *,
    output_cap: int | None = None,
    redis_enabled: bool = False,
) -> Model:
    user = await db.get(Admin, run.owner_id)
    if user is None or user.status != 1 or user.is_deleted != 0 or run.model_id is None:
        raise RunConflictError("用户或模型不可用")
    if not await can_execute_run_agent(db, run):
        raise RunConflictError("智能体授权已撤销")
    ctx = await resolve_principal_context(
        db,
        tenant_id=run.tenant_id,
        user_id=run.owner_id,
        space_id=run.space_id,
    )
    model, provider, fallback_ids = await _pick_run_model_and_provider(db, run, principal_ctx=ctx)
    max_output_tokens = run.agent_max_output_tokens
    if output_cap is not None:
        max_output_tokens = min(max_output_tokens or output_cap, output_cap)
    targets = await resolve_model_targets(db, model.id, fallback_ids, principal_ctx=ctx)
    tenant_slug, employee_no, org_code = await get_tenant_caller_identity(
        db,
        tenant_id=run.tenant_id,
        user_id=user.id,
    )
    tenant_max_concurrency = await get_tenant_max_model_concurrency(db, run.tenant_id)
    request_context = RequestContext(
        user_id=user.id,
        username=user.username,
        session_id=run.session_id,
        thread_id=run.thread_id,
        run_id=run.id,
        trace_id=run.trace_id,
        tenant_id=run.tenant_id,
        tenant_slug=tenant_slug or None,
        employee_no=employee_no or None,
        org_code=org_code or None,
        qos_lane=qos_lane_for_run(run),
        call_role=(
            ModelCallRole.SUBAGENT.value
            if run.parent_run_id is not None
            else ModelCallRole.PRIMARY.value
        ),
    )
    return build_chat_model(
        model,
        provider,
        targets=targets,
        temperature=run.agent_temperature,
        max_output_tokens=max_output_tokens,
        thinking_mode=run.agent_thinking_mode,
        session_id=run.session_id,
        request_context=request_context,
        redis_enabled=redis_enabled,
        tenant_max_concurrency=tenant_max_concurrency,
    )


async def execute_claimed_run(
    sessions: async_sessionmaker[AsyncSession],
    claimed: ClaimedRun,
    *,
    lease_manager: BatchLeaseManager | None = None,
    resolve_model: ModelResolver = resolve_stored_model,
    resolve_tools: ToolResolver | None = None,
    timeout_seconds: float | None = None,
    settings: AppSettings | None = None,
    drain_event: asyncio.Event | None = None,
) -> AgentRun | None:
    active_settings = settings if settings is not None else AppSettings()
    redis_enabled = active_settings.run.redis_enabled
    effective_model_resolver: ModelResolver = resolve_model
    if resolve_model is resolve_stored_model and redis_enabled:

        async def _resolve_with_redis(db: AsyncSession, run: AgentRun) -> Model:
            return await resolve_stored_model(db, run, redis_enabled=True)

        effective_model_resolver = _resolve_with_redis

    run = claimed.run
    current_task = asyncio.current_task()
    registered = False
    if lease_manager is not None and current_task is not None and run.lease_token:
        lease_manager.register(
            run_id=run.id,
            lease_token=run.lease_token,
            owner_id=run.owner_id,
            model_id=run.model_id,
            agent_id=run.agent_id,
            space_id=run.space_id,
            tenant_id=run.tenant_id,
            lease_epoch=int(run.lease_epoch or 0),
            task=current_task,
        )
        registered = True
    try:
        with tenant_scope(run.tenant_id):
            return await execute_text_run(
                sessions,
                run.id,
                None,
                resolve_model=effective_model_resolver,
                resolve_tools=resolve_tools,
                resume=claimed.resumed,
                claimed_run=run,
                timeout_seconds=timeout_seconds,
                cancel_poll_seconds=active_settings.worker.cancel_poll_seconds,
                cancel_watcher=None if registered else make_single_run_cancel_watcher,
                settings=active_settings,
                drain_event=drain_event,
            )
    except RunConflictError:
        return None
    finally:
        if registered and lease_manager is not None:
            lease_manager.unregister(run.id)


async def dispatch_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    lease_manager: BatchLeaseManager | None = None,
    resolve_model: ModelResolver = resolve_stored_model,
    resolve_tools: ToolResolver | None = None,
    timeout_seconds: float | None = None,
    worker_id: str | None = None,
    settings: AppSettings | None = None,
    drain_event: asyncio.Event | None = None,
) -> AgentRun | None:
    active_settings = settings if settings is not None else AppSettings()
    max_parallel = active_settings.run.max_parallel_subagents
    redis_enabled = active_settings.run.redis_enabled
    claimed = await claim_next_run(
        sessions,
        include_approved=resolve_tools is not None,
        max_parallel_subagents=max_parallel,
        worker_id=worker_id,
        lease_seconds=None if worker_id is not None else active_settings.worker.fallback_lease_seconds,
        redis_enabled=redis_enabled,
    )
    if claimed is None:
        return None
    return await execute_claimed_run(
        sessions,
        claimed,
        lease_manager=lease_manager,
        resolve_model=resolve_model,
        resolve_tools=resolve_tools,
        timeout_seconds=timeout_seconds,
        settings=active_settings,
        drain_event=drain_event,
    )
