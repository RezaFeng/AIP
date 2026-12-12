"""分布式集群租约选主、原子化单库步骤快照补偿/过期回收流水线与分频运维调度器。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
import random
from typing import Literal

from loguru import logger
from pydantic_ai.messages import ModelResponse
from sqlalchemy import delete, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.enums.tool import ToolInvocationState
from app.core.settings import ArtifactStorageSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage, DistributedLease, RunStepSnapshot
from app.models.tool import ToolInvocation
from app.services.harness.loop import deserialize_messages, load_latest_thread_snapshot
from app.services.runs.lifecycle import (
    PostCommitSignals,
    RunConflictError,
    complete_expired_run,
    flush_post_commit_signals,
    pop_post_commit_signals,
    recover_expired_runs,
)

CLUSTER_LEADER_LEASE_KEY = "maint:leader"


async def try_acquire_or_renew_lease(
    sessions: async_sessionmaker[AsyncSession],
    lease_key: str,
    holder_id: str,
    *,
    ttl_seconds: int = 30,
) -> bool:
    """全方言兼容的数据库 CAS 分布式租约获取/续期原语（支持 PG/MySQL/SQLite）。"""
    if not lease_key or not holder_id or ttl_seconds <= 0:
        raise ValueError("无效的分布式租约参数")
    now = shanghai_now(naive=True)
    expires_at = now + timedelta(seconds=ttl_seconds)
    async with sessions.begin() as db:
        result = await db.execute(
            update(DistributedLease)
            .where(
                DistributedLease.lease_key == lease_key,
                or_(DistributedLease.holder_id == holder_id, DistributedLease.expires_at <= now),
            )
            .values(holder_id=holder_id, acquired_at=now, expires_at=expires_at)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount == 1:
            return True
    try:
        async with sessions.begin() as db:
            db.add(
                DistributedLease(
                    lease_key=lease_key,
                    holder_id=holder_id,
                    acquired_at=now,
                    expires_at=expires_at,
                )
            )
        return True
    except IntegrityError:
        return False


async def release_all_leases(
    sessions: async_sessionmaker[AsyncSession],
    holder_id: str,
) -> int:
    """优雅停机时主动释放当前实例持有的全部分布式租约，让备节点秒级接管。"""
    async with sessions.begin() as db:
        result = await db.execute(delete(DistributedLease).where(DistributedLease.holder_id == holder_id))
        return int(result.rowcount or 0)


async def reconcile_and_recover_expired_runs(
    sessions: async_sessionmaker[AsyncSession],
    *,
    limit: int = 100,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, int]:
    """有序执行“单库步骤快照终态补偿 -> 过期租约回收”流水线，消除多 Worker 竞态。"""
    if not 1 <= limit <= 1000:
        raise ValueError("无效的检查点补偿数量")
    async with sessions() as db:
        statement = (
            select(AgentRun.id, AgentRun.owner_id, AgentRun.thread_id)
            .where(AgentRun.state == RunState.RUNNING, AgentRun.lease_expires_at <= shanghai_now(naive=True))
            .order_by(AgentRun.lease_expires_at, AgentRun.id)
            .limit(limit)
        )
        candidates = (await db.execute(statement)).all()

    completed = 0
    for run_id, owner_id, thread_id in candidates:
        try:
            async with sessions() as db:
                snapshot = await load_latest_thread_snapshot(db, thread_id)
        except Exception as exc:
            logger.warning("运行 {} 的步骤快照读取失败：{}", run_id, type(exc).__name__)
            continue
        if (
            snapshot is None
            or snapshot.run_id != run_id
            or snapshot.pending_interrupt_json is not None
            or snapshot.node_name not in ("completed", "model", "guard")
        ):
            continue
        try:
            messages = deserialize_messages(snapshot.messages_json)
        except Exception as exc:
            logger.warning("运行 {} 的步骤快照反序列化失败：{}", run_id, type(exc).__name__)
            continue
        if not messages or not isinstance(messages[-1], ModelResponse):
            continue
        last_response = messages[-1]
        invalid_tool_calls = (last_response.provider_details or {}).get("invalid_tool_calls")
        if last_response.tool_calls or invalid_tool_calls:
            continue
        final_text = last_response.text or ""
        if not final_text.strip() or len(final_text) > 262144:
            continue
        signals = PostCommitSignals()
        try:
            async with sessions.begin() as db:
                user = await db.get(Admin, owner_id)
                if user is None or user.status != 1 or user.is_deleted != 0:
                    continue
                unresolved_tool = await db.scalar(
                    select(ToolInvocation.id)
                    .where(
                        ToolInvocation.run_id == run_id,
                        ToolInvocation.state.in_((ToolInvocationState.RUNNING, ToolInvocationState.UNKNOWN)),
                    )
                    .limit(1)
                )
                if unresolved_tool is not None:
                    continue
                existing = await db.scalar(
                    select(AgentRunMessage.id)
                    .where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.ASSISTANT)
                    .limit(1)
                )
                if existing is not None:
                    continue
                if snapshot.node_name != "completed":
                    await db.execute(
                        update(RunStepSnapshot)
                        .where(RunStepSnapshot.id == snapshot.id, RunStepSnapshot.run_id == run_id)
                        .values(node_name="completed")
                        .execution_options(synchronize_session=False)
                    )
                await complete_expired_run(
                    db,
                    run_id,
                    checkpoint_id=snapshot.id,
                    final_text=final_text,
                    artifact_settings=artifact_settings,
                )
                signals = pop_post_commit_signals(db)
            completed += 1
            if signals:
                await flush_post_commit_signals(sessions, signals, redis_enabled=redis_enabled)
        except RunConflictError:
            continue

    signals = PostCommitSignals()
    async with sessions.begin() as db:
        recovered = await recover_expired_runs(db, limit=limit)
        signals = pop_post_commit_signals(db)
    if signals:
        await flush_post_commit_signals(sessions, signals, redis_enabled=redis_enabled)
    return completed, recovered


@dataclass(frozen=True, slots=True)
class MaintenanceTask:
    name: str
    scope: Literal["cluster", "local"]
    interval_seconds: float
    timeout_seconds: float
    handler: Callable[[], Awaitable[None]]
    run_on_start: bool = False
    run_in_once: bool = False


class MaintenanceScheduler:
    """基于单条集群 Leader 分布式租约选主的分频运维调度器（支持停机主动交棒与故障 TTL 接管）。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        worker_id: str,
        tasks: Sequence[MaintenanceTask],
        lease_ttl_seconds: int = 30,
        leader_lease_key: str = CLUSTER_LEADER_LEASE_KEY,
        leader_renew_seconds: float | None = None,
    ) -> None:
        self._sessions = sessions
        self._worker_id = worker_id
        self._tasks = tuple(tasks)
        self._lease_ttl_seconds = max(1, int(lease_ttl_seconds))
        self._leader_lease_key = leader_lease_key
        self._leader_renew_seconds = (
            max(0.02, float(leader_renew_seconds))
            if leader_renew_seconds is not None
            else max(0.5, min(self._lease_ttl_seconds / 3.0, 10.0))
        )
        self._stop_event = asyncio.Event()
        self._leader_ready = asyncio.Event()
        self._is_leader = False
        self._leader_task: asyncio.Task[None] | None = None
        self._runners: list[asyncio.Task[None]] = []

    @property
    def is_leader(self) -> bool:
        return self._is_leader

    def start(self) -> None:
        if self._runners or self._leader_task is not None:
            return
        self._stop_event.clear()
        self._leader_ready.clear()
        self._is_leader = False
        has_cluster = any(task.scope == "cluster" for task in self._tasks)
        if has_cluster:
            self._leader_task = asyncio.create_task(self._leader_loop(), name="worker-maint-leader")
        else:
            self._leader_ready.set()
        for task in self._tasks:
            runner = asyncio.create_task(self._loop_task(task), name=f"worker-maint-{task.name}")
            self._runners.append(runner)

    async def stop(self) -> None:
        self._stop_event.set()
        tasks_to_stop = list(self._runners)
        if self._leader_task is not None:
            tasks_to_stop.append(self._leader_task)
        for runner in tasks_to_stop:
            runner.cancel()
        if tasks_to_stop:
            await asyncio.gather(*tasks_to_stop, return_exceptions=True)
        self._runners.clear()
        self._leader_task = None
        self._is_leader = False
        with suppress(Exception):
            await release_all_leases(self._sessions, self._worker_id)

    async def _leader_loop(self) -> None:
        """持续竞争并按 lease_ttl/3 周期续期集群 Leader 租约；续期失败时立即退位。"""
        while not self._stop_event.is_set():
            try:
                acquired = await try_acquire_or_renew_lease(
                    self._sessions,
                    self._leader_lease_key,
                    self._worker_id,
                    ttl_seconds=self._lease_ttl_seconds,
                )
                self._is_leader = acquired
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._is_leader = False
                logger.warning("集群运维选主租约续期失败：{}", type(exc).__name__)
            finally:
                self._leader_ready.set()
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._leader_renew_seconds)

    async def _execute_once(self, task: MaintenanceTask) -> None:
        if task.scope == "cluster" and not self._is_leader:
            return
        await asyncio.wait_for(task.handler(), timeout=task.timeout_seconds)

    async def _loop_task(self, task: MaintenanceTask) -> None:
        first_round = True
        while not self._stop_event.is_set():
            if first_round and task.run_on_start:
                if task.scope == "cluster":
                    await self._leader_ready.wait()
                    if self._stop_event.is_set():
                        return
            else:
                jitter = random.uniform(0.9, 1.1)
                wait_seconds = max(0.05, task.interval_seconds * jitter)
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=wait_seconds)
                if self._stop_event.is_set():
                    return
            first_round = False
            try:
                await self._execute_once(task)
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                logger.warning("维护任务 {} 执行超时（>{:.1f}s）", task.name, task.timeout_seconds)
            except Exception as exc:
                logger.error("维护任务 {} 执行失败：{}", task.name, type(exc).__name__)
