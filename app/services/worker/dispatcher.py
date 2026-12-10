from collections.abc import Collection, Sequence
from langchain_core.language_models.chat_models import BaseChatModel
from pathlib import Path
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement
from typing import Protocol

from app.core.enums.model import ModelDefaultSlot
from app.core.enums.run import InterruptState, RunState
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunInterrupt
from app.services.agents.access import can_access_run_agent
from app.services.harness.engine import ModelResolver, execute_text_run
from app.services.providers.availability import (
    check_model_eligibility,
    resolve_default_model,
    resolve_primary_endpoint_and_provider,
)
from app.services.providers.gateway import RequestContext, build_chat_model, load_model_endpoints
from app.services.runs.hooks import iter_run_dispatch_filters
from app.services.runs.lifecycle import RunConflictError
from app.services.tools.registry import ToolResolver
from app.services.worker.monitor import watch_run


async def _pick_run_model_and_provider(
    db: AsyncSession,
    run: AgentRun,
) -> tuple[ModelCatalog, ProviderConnection]:
    primary_model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
    primary_pair = (
        await resolve_primary_endpoint_and_provider(db, primary_model.id, require_enabled=True)
        if primary_model is not None
        else None
    )
    primary_provider = primary_pair[1] if primary_pair is not None else None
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
        return primary_model, primary_provider

    if run.agent_id is not None:
        agent = await db.get(AgentConfig, run.agent_id)
        fallback_ids = (
            [int(mid) for mid in (agent.fallback_model_ids or ()) if isinstance(mid, int) and mid > 0]
            if agent is not None
            else []
        )
        for candidate_id in fallback_ids:
            if candidate_id == run.model_id:
                continue
            cand_model = await db.get(ModelCatalog, candidate_id)
            cand_pair = (
                await resolve_primary_endpoint_and_provider(db, cand_model.id, require_enabled=True)
                if cand_model is not None
                else None
            )
            cand_provider = cand_pair[1] if cand_pair is not None else None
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
                return cand_model, cand_provider

    if primary_available:
        assert primary_model is not None and primary_provider is not None
        return primary_model, primary_provider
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
    model, provider = await _pick_run_model_and_provider(db, run)
    max_output_tokens = run.agent_max_output_tokens
    if output_cap is not None:
        max_output_tokens = min(max_output_tokens or output_cap, output_cap)
    endpoints = await load_model_endpoints(db, model, provider)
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
        endpoints=endpoints,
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
            cand_pair = (
                await resolve_primary_endpoint_and_provider(db, cand_model.id, require_enabled=True)
                if cand_model is not None
                else None
            )
            cand_provider = cand_pair[1] if cand_pair is not None else None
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
    endpoints = await load_model_endpoints(db, model, provider)
    if not endpoints:
        return None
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
        endpoints=endpoints,
        session_id=run.session_id,
        request_context=request_context,
        redis_enabled=redis_enabled,
    )


class SchedulingPolicy(Protocol):

    def blocked_predicate(self) -> ColumnElement[bool]:
        ...


class RunQueue(Protocol):
    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
    ) -> list[tuple[str, RunState]]:
        ...


class DatabaseRunQueue:

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        policies: Sequence[SchedulingPolicy] | None = None,
        max_parallel_subagents: int = 4,
    ) -> None:
        self._sessions = sessions
        self._policies = tuple(policies) if policies is not None else None
        self._max_parallel_subagents = max(1, int(max_parallel_subagents))

    def _blocked_predicates(self) -> tuple[ColumnElement[bool], ...]:
        if self._policies is not None:
            return tuple(policy.blocked_predicate() for policy in self._policies)
        return tuple(blocked_filter() for blocked_filter in iter_run_dispatch_filters())

    @staticmethod
    def _supports_skip_locked(db: AsyncSession) -> bool:
        bind = db.get_bind()
        dialect = bind.dialect.name if bind is not None else ""
        return dialect in {"postgresql", "mysql", "mariadb"}

    def _build_state_query(
        self,
        db: AsyncSession,
        state_predicate: ColumnElement[bool],
        *,
        limit: int,
        exclude_ids: Collection[str],
        blocked_predicates: tuple[ColumnElement[bool], ...],
    ):
        statement = select(AgentRun.id, AgentRun.state, AgentRun.create_time, AgentRun.parent_run_id).where(
            state_predicate,
            *(~predicate for predicate in blocked_predicates),
        )
        if exclude_ids:
            statement = statement.where(AgentRun.id.not_in(exclude_ids))
        statement = statement.order_by(AgentRun.create_time, AgentRun.id).limit(limit)
        if self._supports_skip_locked(db):
            statement = statement.with_for_update(skip_locked=True)
        return statement

    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
    ) -> list[tuple[str, RunState]]:
        if limit <= 0:
            return []
        blocked_predicates = self._blocked_predicates()
        queued_predicate = and_(
            AgentRun.state == RunState.QUEUED,
            or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > shanghai_now(naive=True)),
        )
        async with self._sessions() as db:
            queued_rows = (
                await db.execute(
                    self._build_state_query(
                        db,
                        queued_predicate,
                        limit=limit,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                    ),
                )
            ).all()
            approved_rows = []
            if include_approved:
                approved = (
                    select(RunInterrupt.id)
                    .where(
                        RunInterrupt.run_id == AgentRun.id,
                        RunInterrupt.checkpoint_id == AgentRun.checkpoint_id,
                        RunInterrupt.state == InterruptState.RESOLVED,
                    )
                    .exists()
                )
                approved_predicate = and_(AgentRun.state == RunState.INTERRUPTED, approved)
                approved_rows = (
                    await db.execute(
                        self._build_state_query(
                            db,
                            approved_predicate,
                            limit=limit,
                            exclude_ids=exclude_ids,
                            blocked_predicates=blocked_predicates,
                        ),
                    )
                ).all()
        merged = sorted([*queued_rows, *approved_rows], key=lambda row: (row.create_time, row.id))
        max_per_parent = self._max_parallel_subagents
        per_parent_counts: dict[str, int] = {}
        selected: list[tuple[str, RunState]] = []
        for row in merged:
            if row.parent_run_id is not None and row.state == RunState.QUEUED:
                seen = per_parent_counts.get(row.parent_run_id, 0)
                if seen >= max_per_parent:
                    continue
                per_parent_counts[row.parent_run_id] = seen + 1
            selected.append((row.id, RunState(row.state)))
            if len(selected) >= limit:
                break
        return selected


async def find_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    include_approved: bool,
    exclude_ids: Collection[str] = (),
    max_parallel_subagents: int = 4,
) -> tuple[str, RunState] | None:
    batch = await DatabaseRunQueue(sessions, max_parallel_subagents=max_parallel_subagents).claim_batch(
        1,
        include_approved=include_approved,
        exclude_ids=exclude_ids,
    )
    return batch[0] if batch else None


async def dispatch_run(
    sessions: async_sessionmaker[AsyncSession],
    checkpoint_path: Path,
    run_id: str,
    state: RunState,
    *,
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

    try:
        return await execute_text_run(
            sessions,
            run_id,
            None,
            checkpoint_path,
            resolve_model=effective_model_resolver,
            resolve_summary_model=_resolve_summary,
            resolve_tools=resolve_tools,
            resume=state == RunState.INTERRUPTED,
            timeout_seconds=timeout_seconds,
            lease_seconds=lease_seconds,
            poll_seconds=poll_seconds,
            lease_watcher=watch_run,
            settings=settings,
        )
    except RunConflictError:
        return None


async def dispatch_next_run(
    sessions: async_sessionmaker[AsyncSession],
    checkpoint_path: Path,
    *,
    resolve_model: ModelResolver = resolve_stored_model,
    resolve_tools: ToolResolver | None = None,
    timeout_seconds: float | None = None,
    lease_seconds: int = 30,
    poll_seconds: float = 5,
    settings: AppSettings | None = None,
) -> AgentRun | None:
    max_parallel = settings.run.max_parallel_subagents if settings is not None else 4
    candidate = await find_next_run(
        sessions,
        include_approved=resolve_tools is not None,
        max_parallel_subagents=max_parallel,
    )
    if candidate is None:
        return None
    return await dispatch_run(
        sessions,
        checkpoint_path,
        *candidate,
        resolve_model=resolve_model,
        resolve_tools=resolve_tools,
        timeout_seconds=timeout_seconds,
        lease_seconds=lease_seconds,
        poll_seconds=poll_seconds,
        settings=settings,
    )
