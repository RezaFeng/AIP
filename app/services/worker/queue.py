"""原子批量认领队列与租户/主子运行公平调度策略。"""

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Protocol

from sqlalchemy import and_, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement

from app.core.enums.run import InterruptState, RunState
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.runs.hooks import iter_run_dispatch_filters
from app.services.runs.lifecycle import (
    RunConflictError,
    claim_run,
    flush_post_commit_signals,
    pop_post_commit_signals,
    resume_interrupted_run,
)


@dataclass(frozen=True, slots=True)
class ClaimedRun:
    run: AgentRun
    resumed: bool


class SchedulingPolicy(Protocol):
    def blocked_predicate(self) -> ColumnElement[bool]: ...


class RunQueue(Protocol):
    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
        lease_seconds: int = 30,
        redis_enabled: bool = False,
    ) -> list[ClaimedRun]: ...


class DatabaseRunQueue:
    """基于数据库索引与 FOR UPDATE SKIP LOCKED 的单事务原子批量认领队列。"""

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

    @staticmethod
    async def _acquire_pg_subagent_locks(db: AsyncSession, parent_ids: Sequence[str]) -> None:
        """按字典序统一获取 PG 事务级咨询锁，保证多 Worker 并发批量认领子代理零 AB-BA 死锁。"""
        bind = db.get_bind()
        if bind is None or bind.dialect.name != "postgresql":
            return
        for parent_id in sorted(set(parent_ids)):
            await db.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                {"lock_key": f"subagent_slot:{parent_id}"},
            )

    def _build_state_query(
        self,
        db: AsyncSession,
        state_predicate: ColumnElement[bool],
        *,
        limit: int,
        exclude_ids: Collection[str],
        blocked_predicates: tuple[ColumnElement[bool], ...],
        for_update: bool,
    ):
        statement = select(
            AgentRun.id,
            AgentRun.state,
            AgentRun.create_time,
            AgentRun.parent_run_id,
            AgentRun.owner_id,
        ).where(
            state_predicate,
            *(~predicate for predicate in blocked_predicates),
        )
        if exclude_ids:
            statement = statement.where(AgentRun.id.not_in(exclude_ids))
        statement = statement.order_by(AgentRun.create_time, AgentRun.id).limit(limit)
        if for_update and self._supports_skip_locked(db):
            statement = statement.with_for_update(skip_locked=True)
        return statement

    def _fair_select_candidates(self, rows: Sequence, limit: int) -> list:
        """交互主运行优先 + 同层按租户/父运行轮转公平选槽，消除子代理洪峰队头饥饿。"""
        if not rows or limit <= 0:
            return []
        ordered = sorted(rows, key=lambda row: (row.create_time, row.id))
        primary_rows = [row for row in ordered if row.parent_run_id is None]
        subagent_rows = [row for row in ordered if row.parent_run_id is not None]

        def _round_robin(group: list, *, cap_per_parent: int | None = None) -> list:
            bucket_ranks: dict[str, int] = {}
            ranked: list[tuple[int, object, str, object]] = []
            for row in group:
                key = f"parent:{row.parent_run_id}" if row.parent_run_id is not None else f"owner:{row.owner_id}"
                rank = bucket_ranks.get(key, 0)
                if cap_per_parent is not None and row.state == RunState.QUEUED and rank >= cap_per_parent:
                    continue
                bucket_ranks[key] = rank + 1
                ranked.append((rank, row.create_time, row.id, row))
            ranked.sort(key=lambda item: (item[0], item[1], item[2]))
            return [item[3] for item in ranked]

        fair_primary = _round_robin(primary_rows)
        fair_subagents = _round_robin(subagent_rows, cap_per_parent=self._max_parallel_subagents)
        return [*fair_primary, *fair_subagents][:limit]

    async def peek_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
    ) -> list[tuple[str, RunState]]:
        """只读预览下一批可调度 Run（不修改状态，用于队列计划与策略检验）。"""
        if limit <= 0:
            return []
        blocked_predicates = self._blocked_predicates()
        scan_limit = min(max(limit * 3, limit + 8), 200)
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
                        limit=scan_limit,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                        for_update=False,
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
                            limit=scan_limit,
                            exclude_ids=exclude_ids,
                            blocked_predicates=blocked_predicates,
                            for_update=False,
                        ),
                    )
                ).all()
        selected = self._fair_select_candidates([*queued_rows, *approved_rows], limit)
        return [(row.id, RunState(row.state)) for row in selected]

    async def claim_batch(
        self,
        limit: int,
        *,
        include_approved: bool,
        exclude_ids: Collection[str] = (),
        lease_seconds: int = 30,
        redis_enabled: bool = False,
    ) -> list[ClaimedRun]:
        """在单个短事务内完成 SKIP LOCKED 锁定、公平选槽与原子状态认领，杜绝多 Worker 雷群争抢。"""
        if limit <= 0:
            return []
        blocked_predicates = self._blocked_predicates()
        scan_limit = min(max(limit * 3, limit + 8), 200)
        queued_predicate = and_(
            AgentRun.state == RunState.QUEUED,
            or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > shanghai_now(naive=True)),
        )
        claimed: list[ClaimedRun] = []
        pending_notifications: dict[str, bool] = {}
        pending_wakeups: list[str] = []
        async with self._sessions.begin() as db:
            queued_rows = (
                await db.execute(
                    self._build_state_query(
                        db,
                        queued_predicate,
                        limit=scan_limit,
                        exclude_ids=exclude_ids,
                        blocked_predicates=blocked_predicates,
                        for_update=True,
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
                            limit=scan_limit,
                            exclude_ids=exclude_ids,
                            blocked_predicates=blocked_predicates,
                            for_update=True,
                        ),
                    )
                ).all()
            candidates = self._fair_select_candidates([*queued_rows, *approved_rows], limit)
            parent_ids = [row.parent_run_id for row in candidates if row.parent_run_id is not None]
            if parent_ids:
                await self._acquire_pg_subagent_locks(db, parent_ids)
            for row in candidates:
                is_resume = row.state == RunState.INTERRUPTED
                try:
                    async with db.begin_nested():
                        run = await (resume_interrupted_run if is_resume else claim_run)(
                            db,
                            row.id,
                            lease_seconds=lease_seconds,
                        )
                    claimed.append(ClaimedRun(run=run, resumed=is_resume))
                except RunConflictError:
                    continue
            pending_notifications, pending_wakeups = pop_post_commit_signals(db)
        if pending_notifications or pending_wakeups:
            await flush_post_commit_signals(
                self._sessions,
                pending_notifications,
                pending_wakeups,
                redis_enabled=redis_enabled,
            )
        return claimed


async def claim_next_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    include_approved: bool,
    exclude_ids: Collection[str] = (),
    max_parallel_subagents: int = 4,
    lease_seconds: int = 30,
    redis_enabled: bool = False,
) -> ClaimedRun | None:
    batch = await DatabaseRunQueue(sessions, max_parallel_subagents=max_parallel_subagents).claim_batch(
        1,
        include_approved=include_approved,
        exclude_ids=exclude_ids,
        lease_seconds=lease_seconds,
        redis_enabled=redis_enabled,
    )
    return batch[0] if batch else None
