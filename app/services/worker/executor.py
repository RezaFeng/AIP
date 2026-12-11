"""Worker 侧单次 Run 执行装配：模型/回退链解析、共享 Checkpointer 池注入与批量租约接入。"""

import asyncio
from pathlib import Path
from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import ModelDefaultSlot
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.access import can_access_run_agent
from app.services.harness.engine import ModelResolver, execute_text_run
from app.services.providers.availability import (
    check_model_eligibility,
    resolve_default_model,
)
from app.services.providers.gateway import RequestContext, build_chat_model, resolve_model_targets
from app.services.runs.lifecycle import RunConflictError
from app.services.tools.registry import ToolResolver
from app.services.worker.lease import BatchLeaseManager, make_single_run_lease_watcher
from app.services.worker.queue import ClaimedRun, claim_next_run


async def _pick_run_model_and_provider(
    db: AsyncSession,
    run: AgentRun,
) -> tuple[ModelCatalog, ProviderConnection, list[int]]:
    primary_model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
    primary_provider = (
        await db.get(ProviderConnection, primary_model.provider_id)
        if primary_model is not None
        else None
    )
    agent = await db.get(AgentConfig, run.agent_id) if run.agent_id is not None else None
    fallback_ids = (
        [int(mid) for mid in (agent.fallback_model_ids or ()) if isinstance(mid, int) and mid > 0]
        if agent is not None
        else []
    )
    primary_available = (
        primary_model is not None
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
        cand_provider = (
            await db.get(ProviderConnection, cand_model.provider_id)
            if cand_model is not None
            else None
        )
        if (
            cand_model is not None
            and cand_provider is not None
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
    if primary_model is None or primary_model.status != 1 or primary_model.is_deleted != 0:
        raise RunConflictError("模型不可用")
    raise RunConflictError("供应商连接不可用")


async def resolve_stored_model(
    db: AsyncSession,
    run: AgentRun,
    *,
    output_cap: int | None = None,
    redis_enabled: bool = False,
) -> BaseChatModel:
    user = await db.get(Admin, run.owner_id)
    if user is None or user.status != 1 or user.is_deleted != 0 or run.model_id is None:
        raise RunConflictError("用户或模型不可用")
    if not await can_access_run_agent(db, run.agent_id, run.owner_id):
        raise RunConflictError("智能体授权已撤销")
    model, provider, fallback_ids = await _pick_run_model_and_provider(db, run)
    max_output_tokens = run.agent_max_output_tokens
    if output_cap is not None:
        max_output_tokens = min(max_output_tokens or output_cap, output_cap)
    targets = await resolve_model_targets(db, model.id, fallback_ids)
    request_context = RequestContext(
        user_id=user.id,
        username=user.username,
        session_id=run.session_id,
        thread_id=run.thread_id,
        run_id=run.id,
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
    )


async def resolve_summary_model(
    db: AsyncSession,
    run: AgentRun,
    *,
    redis_enabled: bool = False,
) -> BaseChatModel | None:
    """优先使用 AgentConfig.summary_model_id -> 平台 summary_default -> 返回 None 回退主模型。"""
    resolved: tuple[ModelCatalog, ProviderConnection] | None = None
    if run.agent_id is not None:
        agent = await db.get(AgentConfig, run.agent_id)
        if agent is not None and agent.summary_model_id is not None:
            cand_model = await db.get(ModelCatalog, agent.summary_model_id)
            cand_provider = (
                await db.get(ProviderConnection, cand_model.provider_id)
                if cand_model is not None
                else None
            )
            if (
                cand_model is not None
                and cand_provider is not None
                and check_model_eligibility(
                    cand_model,
                    cand_provider,
                    max_output_tokens=None,
                    thinking_mode=None,
                    requires_tools=False,
                )
                is None
            ):
                resolved = (cand_model, cand_provider)
    if resolved is None:
        resolved = await resolve_default_model(db, ModelDefaultSlot.SUMMARY)
    if resolved is None:
        return None
    model, provider = resolved
    user = await db.get(Admin, run.owner_id)
    request_context = RequestContext(
        user_id=user.id if user is not None else run.owner_id,
        username=user.username if user is not None else None,
        session_id=run.session_id,
        thread_id=run.thread_id,
        run_id=run.id,
    )
    return build_chat_model(
        model,
        provider,
        session_id=run.session_id,
        request_context=request_context,
        redis_enabled=redis_enabled,
    )


async def execute_claimed_run(
    sessions: async_sessionmaker[AsyncSession],
    checkpoint_path: Path,
    claimed: ClaimedRun,
    *,
    checkpointer: Any | None = None,
    lease_manager: BatchLeaseManager | None = None,
    resolve_model: ModelResolver = resolve_stored_model,
    resolve_tools: ToolResolver | None = None,
    timeout_seconds: float | None = None,
    lease_seconds: int = 30,
    poll_seconds: float = 5,
    settings: AppSettings | None = None,
) -> AgentRun | None:
    redis_enabled = settings.run.redis_enabled if settings is not None else False
    effective_model_resolver: ModelResolver = resolve_model
    if resolve_model is resolve_stored_model and redis_enabled:

        async def _resolve_with_redis(db: AsyncSession, run: AgentRun) -> BaseChatModel:
            return await resolve_stored_model(db, run, redis_enabled=True)

        effective_model_resolver = _resolve_with_redis

    async def _resolve_summary(db: AsyncSession, run: AgentRun) -> BaseChatModel | None:
        return await resolve_summary_model(db, run, redis_enabled=redis_enabled)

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
            task=current_task,
        )
        registered = True
    try:
        return await execute_text_run(
            sessions,
            run.id,
            None,
            checkpoint_path,
            resolve_model=effective_model_resolver,
            resolve_summary_model=_resolve_summary,
            resolve_tools=resolve_tools,
            resume=claimed.resumed,
            claimed_run=run,
            checkpointer=checkpointer,
            timeout_seconds=timeout_seconds,
            lease_seconds=lease_seconds,
            poll_seconds=poll_seconds,
            lease_watcher=None if registered else make_single_run_lease_watcher,
            settings=settings,
        )
    except RunConflictError:
        return None
    finally:
        if registered and lease_manager is not None:
            lease_manager.unregister(run.id)


async def dispatch_next_run(
    sessions: async_sessionmaker[AsyncSession],
    checkpoint_path: Path,
    *,
    checkpointer: Any | None = None,
    resolve_model: ModelResolver = resolve_stored_model,
    resolve_tools: ToolResolver | None = None,
    timeout_seconds: float | None = None,
    lease_seconds: int = 30,
    poll_seconds: float = 5,
    settings: AppSettings | None = None,
) -> AgentRun | None:
    max_parallel = settings.run.max_parallel_subagents if settings is not None else 4
    redis_enabled = settings.run.redis_enabled if settings is not None else False
    claimed = await claim_next_run(
        sessions,
        include_approved=resolve_tools is not None,
        max_parallel_subagents=max_parallel,
        lease_seconds=lease_seconds,
        redis_enabled=redis_enabled,
    )
    if claimed is None:
        return None
    return await execute_claimed_run(
        sessions,
        checkpoint_path,
        claimed,
        checkpointer=checkpointer,
        resolve_model=resolve_model,
        resolve_tools=resolve_tools,
        timeout_seconds=timeout_seconds,
        lease_seconds=lease_seconds,
        poll_seconds=poll_seconds,
        settings=settings,
    )
