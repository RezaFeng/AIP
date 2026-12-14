"""Worker 级集中批量租约管理器、低频批量权限校验与亚秒级实时取消通道。"""

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import time

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunState
from app.core.security import is_active_tenant_member
from app.core.tenant import system_cross_tenant_scope
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.service import can_access_run_agent, can_execute_run_agent
from app.services.runs.lifecycle import (
    PostCommitSignals,
    RunConflictError,
    RunNotFoundError,
    flush_post_commit_signals,
    heartbeat_runs_batch,
    pop_post_commit_signals,
    request_cancel_by_system,
)


@dataclass(slots=True)
class TrackedRun:
    run_id: str
    lease_token: str
    owner_id: int
    model_id: int | None
    agent_id: int | None
    task: asyncio.Task
    space_id: str | None = None
    tenant_id: int = 1


class BatchLeaseManager:
    """以单条 Worker 后台协程集中管理本进程所有在跑 Run 的租约续期、权限校验与实时取消。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        lease_seconds: int = 30,
        renew_seconds: float = 10.0,
        access_check_seconds: float = 15.0,
        redis_enabled: bool = False,
    ) -> None:
        if lease_seconds <= 0 or not 0 < renew_seconds < lease_seconds / 2:
            raise ValueError("无效的批量租约时长或续租周期")
        self._sessions = sessions
        self._lease_seconds = lease_seconds
        self._renew_seconds = renew_seconds
        self._access_check_seconds = max(renew_seconds, access_check_seconds)
        self._redis_enabled = redis_enabled
        self._tracked: dict[str, TrackedRun] = {}
        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None
        self._last_access_check = 0.0

    @property
    def active_count(self) -> int:
        return len(self._tracked)

    def register(
        self,
        *,
        run_id: str,
        lease_token: str,
        owner_id: int,
        model_id: int | None,
        agent_id: int | None,
        task: asyncio.Task,
        space_id: str | None = None,
        tenant_id: int = 1,
    ) -> None:
        self._tracked[run_id] = TrackedRun(
            run_id=run_id,
            lease_token=lease_token,
            owner_id=owner_id,
            model_id=model_id,
            agent_id=agent_id,
            task=task,
            space_id=space_id,
            tenant_id=tenant_id,
        )

    def unregister(self, run_id: str) -> None:
        self._tracked.pop(run_id, None)

    def cancel_run(self, run_id: str) -> bool:
        """收到控制流取消信号时立即中断本地正在飞行的 Run 任务。"""
        entry = self._tracked.get(run_id)
        if entry is None or entry.task.done():
            return False
        entry.task.cancel()
        return True

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name="worker-batch-lease-manager")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._renew_seconds)
            if self._stop_event.is_set():
                return
            await self.tick()

    async def tick(self, *, force_access_check: bool = False) -> tuple[set[str], set[str]]:
        """执行一轮批量续租及按需低频批量权限校验，返回 (已续租集合, 已触发取消集合)。"""
        snapshot = [entry for entry in list(self._tracked.values()) if not entry.task.done()]
        if not snapshot:
            return set(), set()

        leases = {entry.run_id: entry.lease_token for entry in snapshot}
        try:
            with system_cross_tenant_scope("worker_batch_lease"):
                async with self._sessions.begin() as db:
                    renewed = await heartbeat_runs_batch(db, leases, lease_seconds=self._lease_seconds)
        except Exception as exc:
            logger.error("批量续租失败 error_type={} active_runs={}", type(exc).__name__, len(snapshot))
            return set(), set()

        cancelled: set[str] = set()
        for entry in snapshot:
            if entry.run_id not in renewed:
                if not entry.task.done():
                    entry.task.cancel()
                cancelled.add(entry.run_id)

        now_mono = time.monotonic()
        alive_entries = [entry for entry in snapshot if entry.run_id in renewed and not entry.task.done()]
        if alive_entries and (force_access_check or now_mono - self._last_access_check >= self._access_check_seconds):
            self._last_access_check = now_mono
            revoked = await self._check_access_batch(alive_entries)
            if revoked:
                await self._cancel_revoked_runs(revoked)
                for entry in revoked:
                    if not entry.task.done():
                        entry.task.cancel()
                    cancelled.add(entry.run_id)
        return renewed, cancelled

    async def _check_access_batch(self, entries: list[TrackedRun]) -> list[TrackedRun]:
        owner_ids = sorted({entry.owner_id for entry in entries})
        model_ids = sorted({entry.model_id for entry in entries if entry.model_id is not None})
        revoked: list[TrackedRun] = []
        try:
            with system_cross_tenant_scope("worker_batch_lease"):
                async with self._sessions() as db:
                    valid_owners = set(
                        (
                            await db.scalars(
                                select(Admin.id).where(
                                    Admin.id.in_(owner_ids),
                                    Admin.status == 1,
                                    Admin.is_deleted == 0,
                                )
                            )
                        ).all()
                    )
                    valid_models: set[int] = set()
                    if model_ids:
                        valid_models = set(
                            (
                                await db.scalars(
                                    select(ModelCatalog.id)
                                    .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                                    .where(
                                        ModelCatalog.id.in_(model_ids),
                                        ModelCatalog.is_deleted == 0,
                                        ModelCatalog.status == 1,
                                        ProviderConnection.is_deleted == 0,
                                        ProviderConnection.status == 1,
                                    )
                                )
                            ).all()
                        )
                    tenant_member_cache: dict[tuple[int, int], bool] = {}
                    agent_cache: dict[tuple[int | None, int], bool] = {}
                    space_run_ids = [entry.run_id for entry in entries if entry.space_id is not None]
                    space_runs_by_id = (
                        {item.id: item for item in (await db.scalars(select(AgentRun).where(AgentRun.id.in_(space_run_ids)))).all()}
                        if space_run_ids
                        else {}
                    )

                    for entry in entries:
                        if entry.owner_id not in valid_owners:
                            revoked.append(entry)
                            continue
                        tm_key = (entry.tenant_id, entry.owner_id)
                        is_member = tenant_member_cache.get(tm_key)
                        if is_member is None:
                            is_member = await is_active_tenant_member(db, entry.tenant_id, entry.owner_id)
                            tenant_member_cache[tm_key] = is_member
                        if not is_member:
                            revoked.append(entry)
                            continue
                        if entry.model_id is not None and entry.model_id not in valid_models:
                            revoked.append(entry)
                            continue
                        if entry.space_id is not None:
                            space_run = space_runs_by_id.get(entry.run_id)
                            if space_run is None or not await can_execute_run_agent(db, space_run):
                                revoked.append(entry)
                            continue
                        cache_key = (entry.agent_id, entry.owner_id)
                        allowed_agent = agent_cache.get(cache_key)
                        if allowed_agent is None:
                            allowed_agent = await can_access_run_agent(db, entry.agent_id, entry.owner_id)
                            agent_cache[cache_key] = allowed_agent
                        if not allowed_agent:
                            revoked.append(entry)
                            continue
        except Exception as exc:
            logger.warning("批量权限与模型状态核对失败 error_type={}", type(exc).__name__)
        return revoked

    async def _cancel_revoked_runs(self, revoked: list[TrackedRun]) -> None:
        signals = PostCommitSignals()
        with system_cross_tenant_scope("worker_batch_lease"):
            async with self._sessions.begin() as db:
                for entry in revoked:
                    with suppress(RunNotFoundError, RunConflictError):
                        await request_cancel_by_system(db, entry.run_id)
                signals = pop_post_commit_signals(db)
            if signals:
                await flush_post_commit_signals(
                    self._sessions,
                    signals,
                    redis_enabled=self._redis_enabled,
                )


async def make_single_run_lease_watcher(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    task: asyncio.Task,
    *,
    poll_seconds: float,
    lease_seconds: int,
    stop_event: asyncio.Event | None = None,
) -> None:
    """基于 BatchLeaseManager 的单 Run 租约监护适配器（复用唯一续租与权限校验实现）。"""
    with system_cross_tenant_scope("worker_batch_lease"):
        async with sessions() as db:
            run = await db.get(AgentRun, run_id)
            if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
                task.cancel()
                return
            owner_id, model_id, agent_id, space_id, tenant_id = run.owner_id, run.model_id, run.agent_id, run.space_id, run.tenant_id
    manager = BatchLeaseManager(
        sessions,
        lease_seconds=lease_seconds,
        renew_seconds=poll_seconds,
        access_check_seconds=poll_seconds,
    )
    manager.register(
        run_id=run_id,
        lease_token=lease_token,
        owner_id=owner_id,
        model_id=model_id,
        agent_id=agent_id,
        space_id=space_id,
        tenant_id=tenant_id,
        task=task,
    )
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        if stop_event is None:
            await asyncio.sleep(poll_seconds)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=poll_seconds)
        if task.done() or (stop_event is not None and stop_event.is_set()):
            return
        _, cancelled = await manager.tick(force_access_check=True)
        if run_id in cancelled:
            return
