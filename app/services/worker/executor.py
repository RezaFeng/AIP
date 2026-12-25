"""Worker 侧单次 Run 执行装配：批量模型/回退链解析与租约接入。"""

import asyncio

from pydantic_ai.models import Model
from sqlalchemy import select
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
from app.services.providers.availability import check_model_eligibility
from app.services.providers.gateway import RequestContext, build_chat_model, resolve_model_targets
from app.services.runtime.execution import ModelResolver, execute_text_run
from app.services.runtime.lifecycle import RunConflictError
from app.services.tools.bindings import ToolResolver
from app.services.worker.admission import BatchLeaseManager, ClaimedRun, claim_next_run, make_single_run_cancel_watcher


async def _auth(db: AsyncSession, m: ModelCatalog, ctx: GrantPrincipalContext) -> bool:
    return True if (m.tenant_id is not None or ctx.is_platform_admin) else await has_resource_grant(db, ctx, ResourceType.MODEL, m.id)


async def resolve_stored_model(db: AsyncSession, run: AgentRun, *, output_cap: int | None = None) -> Model:
    user = await db.get(Admin, run.owner_id)
    if user is None or user.status != 1 or user.is_deleted != 0 or run.model_id is None:
        raise RunConflictError("用户或模型不可用")
    if not await can_execute_run_agent(db, run):
        raise RunConflictError("智能体授权已撤销")
    ctx = await resolve_principal_context(db, tenant_id=run.tenant_id, user_id=run.owner_id, space_id=run.space_id)
    raw = await db.get(AgentConfig, run.agent_id) if run.agent_id is not None else None
    agent = project_agent_for_consumer(raw, is_owner=False) if (raw and raw.owner_id != run.owner_id and is_agent_published(raw)) else raw
    fb = [int(mid) for mid in (agent.fallback_model_ids or ()) if isinstance(mid, int) and mid > 0] if agent else []
    ids = list(dict.fromkeys([int(run.model_id), *fb]))
    models = {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(ids)))).all()} if ids else {}
    pids = list({m.provider_id for m in models.values() if m.provider_id is not None})
    provs = {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(pids)))).all()} if pids else {}
    pm = models.get(run.model_id)
    pp = provs.get(pm.provider_id) if pm is not None else None
    p_auth = pm is not None and await _auth(db, pm, ctx)
    p_ok = p_auth and pm and pp and pm.status == 1 and pm.is_deleted == 0 and pp.status == 1 and pp.is_deleted == 0 and pm.availability_failure is None
    chosen: tuple[ModelCatalog, ProviderConnection, list[int]] | None = None
    if (
        p_ok
        and pm
        and pp
        and check_model_eligibility(pm, pp, max_output_tokens=run.agent_max_output_tokens, thinking_mode=run.agent_thinking_mode, requires_tools=False) is None
    ):
        chosen = (pm, pp, fb)
    else:
        for cid in fb:
            cm, cp = (models.get(cid), provs.get(models[cid].provider_id) if cid in models else None) if cid != run.model_id else (None, None)
            if (
                cm
                and cp
                and await _auth(db, cm, ctx)
                and check_model_eligibility(cm, cp, max_output_tokens=run.agent_max_output_tokens, thinking_mode=run.agent_thinking_mode, requires_tools=False)
                is None
            ):
                chosen = (cm, cp, [fid for fid in fb if fid != cm.id])
                break
    if chosen is None:
        if p_ok and pm and pp:
            chosen = (pm, pp, fb)
        elif pm is not None and not p_auth:
            raise RunConflictError("当前租户或用户未获授权使用该平台共享模型")
        else:
            raise RunConflictError("模型不可用" if (pm is None or pm.status != 1 or pm.is_deleted != 0) else "供应商连接不可用")
    model, prov, chain = chosen
    out_tok = min(run.agent_max_output_tokens or output_cap, output_cap) if output_cap is not None else run.agent_max_output_tokens
    targets = await resolve_model_targets(
        db,
        model.id,
        chain,
        principal_ctx=ctx,
        preloaded_models=models,
        preloaded_providers=provs,
        preloaded_authorized_ids={int(model.id)} if not chain else None,
    )
    slug, emp, org = await get_tenant_caller_identity(db, tenant_id=run.tenant_id, user_id=user.id)
    req_ctx = RequestContext(
        user_id=user.id,
        username=user.username,
        session_id=run.session_id,
        thread_id=run.thread_id,
        run_id=run.id,
        trace_id=run.trace_id,
        tenant_id=run.tenant_id,
        tenant_slug=slug or None,
        employee_no=emp or None,
        org_code=org or None,
        qos_lane=qos_lane_for_run(run),
        call_role=ModelCallRole.SUBAGENT.value if run.parent_run_id is not None else ModelCallRole.PRIMARY.value,
    )
    return build_chat_model(
        model,
        prov,
        targets=targets,
        temperature=run.agent_temperature,
        max_output_tokens=out_tok,
        thinking_mode=run.agent_thinking_mode,
        session_id=run.session_id,
        request_context=req_ctx,
        tenant_max_concurrency=await get_tenant_max_model_concurrency(db, run.tenant_id),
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
    cfg, run, task = settings or AppSettings(), claimed.run, asyncio.current_task()
    reg = bool(lease_manager is not None and task is not None and run.lease_token)
    if reg and lease_manager is not None and task is not None and run.lease_token:
        lease_manager.register(run_id=run.id, lease_token=run.lease_token, task=task, lease_epoch=int(run.lease_epoch or 0))
    try:
        with tenant_scope(run.tenant_id):
            return await execute_text_run(
                sessions,
                run.id,
                None,
                resolve_model=resolve_model,
                resolve_tools=resolve_tools,
                resume=claimed.resumed,
                claimed_run=run,
                timeout_seconds=timeout_seconds,
                cancel_poll_seconds=cfg.worker.cancel_poll_seconds,
                cancel_watcher=None if reg else make_single_run_cancel_watcher,
                settings=cfg,
                drain_event=drain_event,
            )
    except RunConflictError:
        return None
    finally:
        if reg and lease_manager is not None:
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
    cfg = settings or AppSettings()
    claimed = await claim_next_run(
        sessions,
        include_approved=resolve_tools is not None,
        max_parallel_subagents=cfg.run.max_parallel_subagents,
        worker_id=worker_id,
        lease_seconds=None if worker_id is not None else cfg.worker.fallback_lease_seconds,
    )
    return (
        None
        if claimed is None
        else await execute_claimed_run(
            sessions,
            claimed,
            lease_manager=lease_manager,
            resolve_model=resolve_model,
            resolve_tools=resolve_tools,
            timeout_seconds=timeout_seconds,
            settings=cfg,
            drain_event=drain_event,
        )
    )
