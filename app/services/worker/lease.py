"""轻量级本地运行监督注册表：亚秒级实时取消通道与只读取消/世代抢占兜底检测。"""

import asyncio
from contextlib import suppress
from dataclasses import dataclass

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunState
from app.core.settings import WorkerSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.run import AgentRun
from app.services.runs.lifecycle import TERMINAL_STATES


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
    lease_epoch: int = 0
    cancel_signaled: bool = False


class BatchLeaseManager:
    """本进程活跃 Run 的轻量只读监督注册表：严禁墙钟自杀，仅在确认取消或世代被抢占时单次中断本地协程。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        cancel_poll_seconds: float | None = None,
        redis_enabled: bool = False,
    ) -> None:
        resolved_poll = WorkerSettings().cancel_poll_seconds if cancel_poll_seconds is None else float(cancel_poll_seconds)
        if resolved_poll <= 0:
            raise ValueError("无效的只读取消轮询周期")
        self._sessions = sessions
        self._cancel_poll_seconds = resolved_poll
        self._redis_enabled = redis_enabled
        self._tracked: dict[str, TrackedRun] = {}
        self._stop_event = asyncio.Event()
        self._closed = False
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def is_closed(self) -> bool:
        return self._closed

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
        lease_epoch: int = 0,
    ) -> None:
        if self._closed:
            return
        self._tracked[run_id] = TrackedRun(
            run_id=run_id,
            lease_token=lease_token,
            owner_id=owner_id,
            model_id=model_id,
            agent_id=agent_id,
            task=task,
            space_id=space_id,
            tenant_id=tenant_id,
            lease_epoch=lease_epoch,
            cancel_signaled=False,
        )

    def unregister(self, run_id: str) -> None:
        self._tracked.pop(run_id, None)

    def cancel_run(self, run_id: str) -> bool:
        """收到控制流取消信号时单次中断本地正在飞行的 Run 任务（防二次 task.cancel 打断收尾）。"""
        if self._closed:
            return False
        entry = self._tracked.get(run_id)
        if entry is None or entry.task.done() or entry.cancel_signaled:
            return False
        entry.cancel_signaled = True
        entry.task.cancel()
        return True

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._closed = False
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name="worker-batch-lease-manager")

    async def stop(self) -> None:
        self._closed = True
        self._stop_event.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None
        self._tracked.clear()

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set() and not self._closed:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._cancel_poll_seconds)
            if self._stop_event.is_set() or self._closed:
                return
            await self.tick()

    async def tick(self) -> tuple[set[str], set[str]]:
        """纯只读无锁批量检测本进程在跑任务的取消状态与世代归属，返回 (仍合法集合, 已触发取消集合)。"""
        if self._closed:
            return set(), set()
        snapshot = [entry for entry in list(self._tracked.values()) if not entry.task.done()]
        if not snapshot:
            return set(), set()

        tracked_ids = [entry.run_id for entry in snapshot]
        try:
            with system_cross_tenant_scope("worker_batch_lease"):
                async with self._sessions() as db:
                    rows = (
                        await db.execute(select(AgentRun.id, AgentRun.state, AgentRun.lease_token, AgentRun.lease_epoch).where(AgentRun.id.in_(tracked_ids)))
                    ).all()
        except Exception as exc:
            logger.error("只读取消状态轮询失败 error_type={} active_runs={}", type(exc).__name__, len(snapshot))
            return {entry.run_id for entry in snapshot}, set()

        by_id = {str(rid): (str(state), tok, int(epoch or 0)) for rid, state, tok, epoch in rows}
        alive: set[str] = set()
        cancelled: set[str] = set()
        for entry in snapshot:
            row = by_id.get(entry.run_id)
            should_cancel = (
                row is None
                or row[0] in TERMINAL_STATES
                or row[0] == RunState.CANCEL_REQUESTED
                or row[1] != entry.lease_token
                or (entry.lease_epoch > 0 and row[2] != entry.lease_epoch)
            )
            if should_cancel:
                if not entry.cancel_signaled and not entry.task.done():
                    entry.cancel_signaled = True
                    entry.task.cancel()
                cancelled.add(entry.run_id)
            else:
                alive.add(entry.run_id)
        return alive, cancelled


async def make_single_run_cancel_watcher(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    task: asyncio.Task,
    *,
    poll_seconds: float | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """基于 BatchLeaseManager 的单 Run 只读取消与世代抢占监护器（绝不执行墙钟自杀）。"""
    effective_poll = WorkerSettings().cancel_poll_seconds if poll_seconds is None else float(poll_seconds)
    if effective_poll <= 0:
        raise ValueError("无效的只读取消轮询周期")
    with system_cross_tenant_scope("worker_batch_lease"):
        async with sessions() as db:
            run = await db.get(AgentRun, run_id)
            if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
                if not task.done():
                    task.cancel()
                return
            owner_id, model_id, agent_id, space_id, tenant_id, lease_epoch = (
                run.owner_id,
                run.model_id,
                run.agent_id,
                run.space_id,
                run.tenant_id,
                int(run.lease_epoch or 0),
            )
    manager = BatchLeaseManager(
        sessions,
        cancel_poll_seconds=effective_poll,
    )
    manager.register(
        run_id=run_id,
        lease_token=lease_token,
        owner_id=owner_id,
        model_id=model_id,
        agent_id=agent_id,
        space_id=space_id,
        tenant_id=tenant_id,
        lease_epoch=lease_epoch,
        task=task,
    )
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        if stop_event is None:
            await asyncio.sleep(effective_poll)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=effective_poll)
        if task.done() or (stop_event is not None and stop_event.is_set()):
            return
        _, cancelled = await manager.tick()
        if run_id in cancelled:
            return
