# -*- coding: utf-8 -*-
# @Time    : 2026-10-22 22:16:25
# @Author  : yangyuexiong
# @File    : run_dispatcher.py

"""从持久化队列中发现并执行一个待处理运行。"""

from collections.abc import Collection, Sequence
from pathlib import Path
from typing import Protocol

from langchain_core.language_models.chat_models import BaseChatModel
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement

from app.core.enums.run import ApprovalState, RunState
from app.core.settings import AppSettings
from app.models.admin import Admin
from app.models.agent_run import AgentRun
from app.models.base import shanghai_now
from app.models.model_catalog import ModelCatalog
from app.models.provider_connection import ProviderConnection
from app.models.run_approval import RunApproval
from app.services.agent_access import can_access_run_agent
from app.services.model_adapter import build_chat_model
from app.services.run_executor import ModelResolver, ToolResolver, execute_text_run
from app.services.run_hooks import iter_run_dispatch_filters
from app.services.run_manager import RunConflictError


async def resolve_stored_model(db: AsyncSession, run: AgentRun, *, output_cap: int | None = None) -> BaseChatModel:
    """在领取事务中校验用户、模型与供应商状态并构造聊天模型。"""
    user = await db.get(Admin, run.owner_id)
    if user is None or user.status != 1 or user.is_deleted != 0 or run.model_id is None:
        raise RunConflictError("用户或模型不可用")
    if not await can_access_run_agent(db, run.agent_id, run.owner_id):
        raise RunConflictError("智能体授权已撤销")
    model = await db.get(ModelCatalog, run.model_id)
    if model is None or model.status != 1 or model.is_deleted != 0:
        raise RunConflictError("模型不可用")
    provider = await db.get(ProviderConnection, model.provider_id)
    if provider is None or provider.status != 1 or provider.is_deleted != 0:
        raise RunConflictError("供应商连接不可用")
    max_output_tokens = run.agent_max_output_tokens
    if output_cap is not None:
        max_output_tokens = min(max_output_tokens or output_cap, output_cap)
    return build_chat_model(
        model,
        provider,
        temperature=run.agent_temperature,
        max_output_tokens=max_output_tokens,
        thinking_mode=run.agent_thinking_mode,
    )


class SchedulingPolicy(Protocol):
    """队列调度策略协议，提供领取时需排除的运行谓词。"""

    def blocked_predicate(self) -> ColumnElement[bool]:
        """返回当前策略下应暂缓领取的 SQL 过滤条件。"""
        ...


class RunQueue(Protocol):
    """持久化或可扩展运行队列的批量领取接口。"""

    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        mcp_worker_id: str | None = None,
        exclude_ids: Collection[str] = (),
    ) -> list[tuple[str, RunState]]:
        """批量检索按创建时间排序的可领取运行。"""
        ...


class DatabaseRunQueue:
    """基于数据库复合索引的 RunQueue 实现，支持可插拔调度策略。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        policies: Sequence[SchedulingPolicy] | None = None,
    ) -> None:
        """绑定会话工厂与可选调度策略集合，未显式传入时读取全局调度钩子。"""
        self._sessions = sessions
        self._policies = tuple(policies) if policies is not None else None

    def _blocked_predicates(self) -> tuple[ColumnElement[bool], ...]:
        """解析当前生效的调度阻塞谓词。"""
        if self._policies is not None:
            return tuple(policy.blocked_predicate() for policy in self._policies)
        return tuple(blocked_filter() for blocked_filter in iter_run_dispatch_filters())

    @staticmethod
    def _supports_skip_locked(db: AsyncSession) -> bool:
        """判断当前数据库连接方言是否支持 FOR UPDATE SKIP LOCKED。"""
        bind = db.get_bind()
        dialect = bind.dialect.name if bind is not None else ""
        return dialect in {"postgresql", "mysql", "mariadb"}

    def _build_state_query(
        self,
        db: AsyncSession,
        state_predicate: ColumnElement[bool],
        *,
        limit: int,
        mcp_worker_id: str | None,
        exclude_ids: Collection[str],
        blocked_predicates: tuple[ColumnElement[bool], ...],
    ):
        """构造命中 (state, create_time, id) 复合索引的单状态候选查询。"""
        affinity = (
            or_(AgentRun.mcp_worker_id.is_(None), AgentRun.mcp_worker_id == mcp_worker_id)
            if mcp_worker_id
            else AgentRun.mcp_worker_id.is_(None)
        )
        statement = (
            select(AgentRun.id, AgentRun.state, AgentRun.create_time)
            .where(state_predicate, affinity, *(~predicate for predicate in blocked_predicates))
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
        mcp_worker_id: str | None = None,
        exclude_ids: Collection[str] = (),
    ) -> list[tuple[str, RunState]]:
        """分状态利用复合索引一次批量检索最多 limit 个待处理运行。"""
        if limit <= 0:
            return []
        blocked_predicates = self._blocked_predicates()
        predecessor = aliased(AgentRun)
        predecessor_completed = (
            select(predecessor.id)
            .where(
                predecessor.id == AgentRun.workspace_predecessor_id,
                predecessor.owner_id == AgentRun.owner_id,
                predecessor.state == RunState.COMPLETED,
            )
            .exists()
        )
        queued_predicate = and_(
            AgentRun.state == RunState.QUEUED,
            or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > shanghai_now(naive=True)),
            or_(AgentRun.workspace_predecessor_id.is_(None), predecessor_completed),
        )
        async with self._sessions() as db:
            queued_rows = (
                await db.execute(
                    self._build_state_query(
                        db,
                        queued_predicate,
                        limit=limit,
                        mcp_worker_id=mcp_worker_id,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                    ),
                )
            ).all()
            approved_rows = []
            if include_approved:
                approved = (
                    select(RunApproval.id)
                    .where(
                        RunApproval.run_id == AgentRun.id,
                        RunApproval.checkpoint_id == AgentRun.checkpoint_id,
                        RunApproval.state.in_((ApprovalState.APPROVED, ApprovalState.RESOLVED)),
                    )
                    .exists()
                )
                approved_predicate = and_(AgentRun.state == RunState.WAITING_FOR_APPROVAL, approved)
                approved_rows = (
                    await db.execute(
                        self._build_state_query(
                            db,
                            approved_predicate,
                            limit=limit,
                            mcp_worker_id=mcp_worker_id,
                            exclude_ids=exclude_ids,
                            blocked_predicates=blocked_predicates,
                        ),
                    )
                ).all()
        merged = sorted([*queued_rows, *approved_rows], key=lambda row: (row.create_time, row.id))
        return [(row.id, RunState(row.state)) for row in merged[:limit]]


async def find_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    include_approved: bool,
    mcp_worker_id: str | None = None,
    exclude_ids: Collection[str] = (),
) -> tuple[str, RunState] | None:
    """查找最早可领取的运行，跳过本进程已提交到执行槽的任务。"""
    batch = await DatabaseRunQueue(sessions).claim_batch(
        1,
        include_approved=include_approved,
        mcp_worker_id=mcp_worker_id,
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
    mcp_worker_id: str | None = None,
    settings: AppSettings | None = None,
) -> AgentRun | None:
    """原子领取或恢复指定运行，由数据库租约解决跨进程竞争。"""
    try:
        return await execute_text_run(
            sessions,
            run_id,
            None,
            checkpoint_path,
            resolve_model=resolve_model,
            resolve_tools=resolve_tools,
            resume=state == RunState.WAITING_FOR_APPROVAL,
            timeout_seconds=timeout_seconds,
            lease_seconds=lease_seconds,
            poll_seconds=poll_seconds,
            mcp_worker_id=mcp_worker_id,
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
    mcp_worker_id: str | None = None,
    settings: AppSettings | None = None,
) -> AgentRun | None:
    """扫描并执行一个待处理运行。"""
    candidate = await find_next_run(sessions, include_approved=resolve_tools is not None, mcp_worker_id=mcp_worker_id)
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
        mcp_worker_id=mcp_worker_id,
        settings=settings,
    )
