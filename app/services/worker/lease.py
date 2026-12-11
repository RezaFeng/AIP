"""Worker 级集中批量租约管理器、低频批量权限校验与亚秒级实时取消通道。"""

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import time

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunState
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.access import can_access_run_agent
from app.services.runs.hooks import iter_run_access_guards
from app.services.runs.lifecycle import (
    LeaseMonitorError,
    RunConflictError,
    flush_post_commit_signals,
    heartbeat_run,
    heartbeat_runs_batch,
    pop_post_commit_signals,
    request_cancel,
)


@dataclass(slots=True)
class TrackedRun:
    run_id: str
    lease_token: str
    owner_id: int
    model_id: int | None
    agent_id: int | None
    task: asyncio.Task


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
    ) -> None:
        self._tracked[run_id] = TrackedRun(
            run_id=run_id,
            lease_token=lease_token,
            owner_id=owner_id,
            model_id=model_id,
            agent_id=agent_id,
            task=task,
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
        access_guards = iter_run_access_guards()
        revoked: list[TrackedRun] = []
        try:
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
                agent_cache: dict[tuple[int | None, int], bool] = {}
                runs_by_id: dict[str, AgentRun] = {}
                if access_guards:
                    run_rows = (
                        await db.scalars(select(AgentRun).where(AgentRun.id.in_([entry.run_id for entry in entries])))
                    ).all()
                    runs_by_id = {row.id: row for row in run_rows}

                for entry in entries:
                    if entry.owner_id not in valid_owners:
                        revoked.append(entry)
                        continue
                    if entry.model_id is not None and entry.model_id not in valid_models:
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
                    if access_guards:
                        run_row = runs_by_id.get(entry.run_id)
                        if run_row is None:
                            revoked.append(entry)
                            continue
                        denied = False
                        for guard in access_guards:
                            if not await guard(db, run_row, entry.owner_id):
                                denied = True
                                break
                        if denied:
                            revoked.append(entry)
        except Exception as exc:
            logger.warning("批量权限与模型状态核对失败 error_type={}", type(exc).__name__)
        return revoked

    async def _cancel_revoked_runs(self, revoked: list[TrackedRun]) -> None:
        pending_notifications: dict[str, bool] = {}
        pending_wakeups: list[str] = []
        async with self._sessions.begin() as db:
            for entry in revoked:
                with suppress(RunConflictError):
                    await request_cancel(db, entry.run_id, entry.owner_id)
            pending_notifications, pending_wakeups = pop_post_commit_signals(db)
        if pending_notifications or pending_wakeups:
            await flush_post_commit_signals(
                self._sessions,
                pending_notifications,
                pending_wakeups,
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
    """单 Run 独立租约监护器（用于 --once 模式及隔离单测，与 Harness LeaseWatcher 协议对齐）。"""
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        if stop_event is None:
            await asyncio.sleep(poll_seconds)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=poll_seconds)
        if task.done() or (stop_event is not None and stop_event.is_set()):
            return
        try:
            should_cancel = False
            needs_cancel_write = False
            owner_id_for_cancel: int | None = None
            async with sessions() as db:
                row = (
                    await db.execute(
                        select(
                            AgentRun,
                            Admin.status.label("user_status"),
                            Admin.is_deleted.label("user_deleted"),
                            ModelCatalog.status.label("model_status"),
                            ModelCatalog.is_deleted.label("model_deleted"),
                        )
                        .outerjoin(Admin, Admin.id == AgentRun.owner_id)
                        .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
                        .where(AgentRun.id == run_id)
                    )
                ).first()
                run = row[0] if row is not None else None
                if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
                    should_cancel = True
                else:
                    invalid_model = False
                    if run.model_id is not None:
                        active_pair = await db.scalar(
                            select(ModelCatalog.id)
                            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                            .where(
                                ModelCatalog.id == run.model_id,
                                ModelCatalog.is_deleted == 0,
                                ModelCatalog.status == 1,
                                ProviderConnection.is_deleted == 0,
                                ProviderConnection.status == 1,
                            )
                            .limit(1)
                        )
                        invalid_model = row.model_status != 1 or row.model_deleted != 0 or active_pair is None
                    access_denied = not await can_access_run_agent(db, run.agent_id, run.owner_id)
                    if not access_denied:
                        for guard in iter_run_access_guards():
                            if not await guard(db, run, run.owner_id):
                                access_denied = True
                                break
                    if row.user_status != 1 or row.user_deleted != 0 or invalid_model or access_denied:
                        needs_cancel_write = True
                        owner_id_for_cancel = run.owner_id
                        should_cancel = True
            if needs_cancel_write and owner_id_for_cancel is not None:
                async with sessions.begin() as db:
                    await request_cancel(db, run_id, owner_id_for_cancel)
            elif not should_cancel:
                async with sessions.begin() as db:
                    await heartbeat_run(db, run_id, lease_token, lease_seconds=lease_seconds)
            if should_cancel:
                task.cancel()
                return
        except RunConflictError as exc:
            task.cancel()
            raise LeaseMonitorError("运行租约状态已变化") from exc
        except Exception as exc:
            task.cancel()
            raise LeaseMonitorError("运行租约监视失败") from exc
