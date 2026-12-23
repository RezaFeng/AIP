"""分布式租约选主、单遍终态快照 GC 与分频运维调度器。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import random
from typing import Any, Literal

from loguru import logger
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import InterruptState, ToolActionState
from app.core.settings import ArtifactStorageSettings, WorkerSettings
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import tx_advisory_lock
from app.models.base import Base, shanghai_now
from app.models.run import AgentRun, DistributedLease, RunInterrupt, RunStepSnapshot, RunToolAction, ThreadMessageChunk
from app.services.runtime.attempts import build_orphaned_run_candidates_query
from app.services.runtime.lifecycle import TERMINAL_STATES, db_shanghai_now, flush_post_commit_signals, pop_post_commit_signals
from app.services.runtime.recovery import recover_orphaned_run

CLUSTER_LEADER_LEASE_KEY = "maint:leader"
SNAPSHOT_GC_CURSOR_KEY = "maint:cursor:snapshot_gc"
_CURSOR_KEY_PREFIX, _GC_BATCH = "maint:cursor:", 400


async def try_acquire_or_renew_lease(
    sessions: async_sessionmaker[AsyncSession], lease_key: str, holder_id: str, *, ttl_seconds: int = WorkerSettings().maintenance_lease_seconds
) -> bool:
    if not lease_key or not holder_id or ttl_seconds <= 0:
        raise ValueError("无效的分布式租约参数")
    now, exp = shanghai_now(naive=True), shanghai_now(naive=True) + timedelta(seconds=ttl_seconds)
    async with sessions.begin() as db:
        res = await db.execute(
            update(DistributedLease)
            .where(DistributedLease.lease_key == lease_key, or_(DistributedLease.holder_id == holder_id, DistributedLease.expires_at <= now))
            .values(holder_id=holder_id, acquired_at=now, expires_at=exp)
            .execution_options(synchronize_session=False)
        )
        if res.rowcount == 1:
            return True
    try:
        async with sessions.begin() as db:
            db.add(DistributedLease(lease_key=lease_key, holder_id=holder_id, acquired_at=now, expires_at=exp))
        return True
    except IntegrityError:
        return False


async def release_all_leases(sessions: async_sessionmaker[AsyncSession], holder_id: str) -> int:
    async with sessions.begin() as db:
        return int(
            (
                await db.execute(
                    delete(DistributedLease).where(DistributedLease.holder_id == holder_id, ~DistributedLease.lease_key.startswith(_CURSOR_KEY_PREFIX))
                )
            ).rowcount
            or 0
        )


async def load_snapshot_prune_cursor(sessions: async_sessionmaker[AsyncSession], *, cursor_key: str = SNAPSHOT_GC_CURSOR_KEY) -> tuple[datetime, str] | None:
    async with sessions() as db:
        row = await db.get(DistributedLease, cursor_key)
        return (row.acquired_at, str(row.holder_id)) if (row is not None and row.holder_id) else None


async def save_snapshot_prune_cursor(
    sessions: async_sessionmaker[AsyncSession], cursor: tuple[datetime, str] | None, *, cursor_key: str = SNAPSHOT_GC_CURSOR_KEY
) -> None:
    async with sessions.begin() as db:
        if cursor is None:
            await db.execute(delete(DistributedLease).where(DistributedLease.lease_key == cursor_key))
            return
        sort_ts, rid, exp = cursor[0], str(cursor[1])[:64], shanghai_now(naive=True) + timedelta(days=365)
        res = await db.execute(
            update(DistributedLease)
            .where(DistributedLease.lease_key == cursor_key)
            .values(holder_id=rid, acquired_at=sort_ts, expires_at=exp)
            .execution_options(synchronize_session=False)
        )
        if int(res.rowcount or 0) == 0:
            db.add(DistributedLease(lease_key=cursor_key, holder_id=rid, acquired_at=sort_ts, expires_at=exp))


async def reconcile_and_recover_expired_runs(
    sessions: async_sessionmaker[AsyncSession],
    *,
    limit: int = 100,
    artifact_settings: ArtifactStorageSettings | None = None,
    stale_seconds: int | None = None,
    max_recovery_attempts: int | None = None,
) -> tuple[int, int]:
    del artifact_settings
    if not 1 <= limit <= 1000:
        raise ValueError("无效的检查点补偿数量")
    stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    max_att = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    with system_cross_tenant_scope("worker_reconcile_expired_runs"):
        async with sessions() as db:
            cands = [
                r.id for r in (await db.scalars(build_orphaned_run_candidates_query(now=await db_shanghai_now(db), stale_seconds=stale, limit=limit))).all()
            ]
        recovered = 0
        for cid in cands:
            try:
                async with sessions.begin() as db:
                    did = await recover_orphaned_run(db, cid, stale_seconds=stale, max_recovery_attempts=max_att)
                    sigs = pop_post_commit_signals(db)
                recovered += int(bool(did))
                if sigs:
                    await flush_post_commit_signals(sessions, sigs)
            except Exception as exc:
                logger.opt(exception=exc).warning("恢复过期运行失败，已跳过继续处理后续候选 run_id={} err={}", cid, type(exc).__name__)
    return 0, recovered


async def prune_terminal_step_snapshots(
    sessions: async_sessionmaker[AsyncSession],
    *,
    retention_days: int = 7,
    limit: int = 100,
    batch_size: int | None = None,
    scan_limit: int | None = None,
    delete_limit: int | None = None,
    cursor_key: str = SNAPSHOT_GC_CURSOR_KEY,
    **_: Any,
) -> dict[str, int]:
    if retention_days < 0 or not 1 <= limit <= 1000:
        raise ValueError("无效的快照回收参数")
    delete_cap = limit if delete_limit is None else int(delete_limit)
    scan_cap = max(delete_cap * 10, 500) if scan_limit is None else int(scan_limit)
    page_size = limit if batch_size is None else int(batch_size)
    if not 1 <= delete_cap <= 1000 or not 1 <= scan_cap <= 10000 or not 1 <= page_size <= 1000:
        raise ValueError("无效的快照回收参数")
    cutoff = shanghai_now(naive=True) - timedelta(days=retention_days)
    stats = {"runs_scanned": 0, "runs_processed": 0, "runs_skipped_protected": 0, "snapshots_deleted": 0, "chunks_deleted": 0, "wrapped": 0}
    sess_tbl = Base.metadata.tables.get("loom_agent_session")
    sort_expr = func.coalesce(AgentRun.finished_at, AgentRun.update_time, type_=AgentRun.finished_at.type)
    cursor = await load_snapshot_prune_cursor(sessions, cursor_key=cursor_key)
    reached_end = False
    while stats["runs_scanned"] < scan_cap and stats["runs_processed"] < delete_cap:
        with system_cross_tenant_scope("worker_snapshot_gc"):
            async with sessions() as db:
                multi = (
                    select(RunStepSnapshot.run_id, RunStepSnapshot.thread_id)
                    .where(RunStepSnapshot.is_deleted == 0)
                    .group_by(RunStepSnapshot.run_id, RunStepSnapshot.thread_id)
                    .having(func.count(RunStepSnapshot.id) > 1)
                    .subquery()
                )
                conds: list[Any] = [AgentRun.state.in_(TERMINAL_STATES), AgentRun.is_deleted == 0, sort_expr <= cutoff]
                if cursor is not None:
                    conds.append(or_(sort_expr > cursor[0], and_(sort_expr == cursor[0], AgentRun.id > cursor[1])))
                rows = (
                    await db.execute(
                        select(AgentRun.id, AgentRun.tenant_id, AgentRun.thread_id, sort_expr.label("sort_ts"))
                        .join(multi, and_(multi.c.run_id == AgentRun.id, multi.c.thread_id == AgentRun.thread_id))
                        .where(*conds)
                        .order_by(sort_expr.asc(), AgentRun.id.asc())
                        .limit(page_size)
                    )
                ).all()
        if not rows:
            reached_end = True
            break
        exhausted_page = True
        for rid, tid, thread_id, sort_ts in rows:
            if stats["runs_scanned"] >= scan_cap or stats["runs_processed"] >= delete_cap:
                exhausted_page = False
                break
            run_id, t, th = str(rid), int(tid), str(thread_id)
            cursor = (sort_ts, run_id)
            stats["runs_scanned"] += 1
            try:
                with tenant_scope(t):
                    async with sessions.begin() as db:
                        run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.tenant_id == t).with_for_update())
                        if not run or run.is_deleted or run.state not in TERMINAL_STATES:
                            continue
                        await tx_advisory_lock(db, f"thread_chunk:{t}:{th}")
                        snaps = (
                            await db.execute(
                                select(RunStepSnapshot.id, RunStepSnapshot.step_index, RunStepSnapshot.message_refs_json)
                                .where(
                                    RunStepSnapshot.tenant_id == t,
                                    RunStepSnapshot.run_id == run_id,
                                    RunStepSnapshot.thread_id == th,
                                    RunStepSnapshot.is_deleted == 0,
                                )
                                .order_by(RunStepSnapshot.step_index.asc())
                            )
                        ).all()
                        max_step = max((int(s.step_index) for s in snaps), default=-1)
                        cands = [s for s in snaps if s.step_index < max_step and s.id != run.checkpoint_id]
                        prot = set(
                            await db.scalars(
                                select(RunInterrupt.checkpoint_id).where(
                                    RunInterrupt.tenant_id == t,
                                    RunInterrupt.run_id == run_id,
                                    RunInterrupt.is_deleted == 0,
                                    RunInterrupt.state == InterruptState.PENDING,
                                )
                            )
                        )
                        prot.update(
                            await db.scalars(
                                select(RunToolAction.committed_step_id).where(
                                    RunToolAction.tenant_id == t,
                                    RunToolAction.run_id == run_id,
                                    RunToolAction.is_deleted == 0,
                                    RunToolAction.state.not_in((ToolActionState.SUCCEEDED, ToolActionState.REJECTED, ToolActionState.FAILED)),
                                )
                            )
                        )
                        for off in range(0, len(cands), _GC_BATCH):
                            b = [s.id for s in cands[off : off + _GC_BATCH]]
                            if sess_tbl is not None:
                                srows = (
                                    await db.execute(
                                        select(sess_tbl.c.committed_checkpoint_id, sess_tbl.c.source_checkpoint_id).where(
                                            sess_tbl.c.tenant_id == t,
                                            sess_tbl.c.is_deleted == 0,
                                            or_(sess_tbl.c.committed_checkpoint_id.in_(b), sess_tbl.c.source_checkpoint_id.in_(b)),
                                        )
                                    )
                                ).all()
                                prot.update(str(v) for sr in srows for v in sr if v)
                            pids = (
                                await db.scalars(
                                    select(RunStepSnapshot.parent_checkpoint_id).where(
                                        RunStepSnapshot.tenant_id == t,
                                        RunStepSnapshot.is_deleted == 0,
                                        RunStepSnapshot.parent_checkpoint_id.in_(b),
                                        or_(RunStepSnapshot.thread_id != th, RunStepSnapshot.run_id != run_id),
                                    )
                                )
                            ).all()
                            prot.update(str(p) for p in pids if p)
                        prunable = [s for s in cands if s.id not in prot]
                        if not prunable:
                            stats["runs_skipped_protected"] += 1
                            continue
                        cand_seqs = {int(q) for s in prunable if isinstance(s.message_refs_json, list) for q in s.message_refs_json}
                        del_snaps = int(
                            (
                                await db.execute(
                                    delete(RunStepSnapshot).where(
                                        RunStepSnapshot.tenant_id == t, RunStepSnapshot.run_id == run_id, RunStepSnapshot.id.in_([s.id for s in prunable])
                                    )
                                )
                            ).rowcount
                            or 0
                        )
                        del_chunks = 0
                        if cand_seqs:
                            live = await db.stream_scalars(
                                select(RunStepSnapshot.message_refs_json).where(
                                    RunStepSnapshot.tenant_id == t,
                                    RunStepSnapshot.thread_id == th,
                                    RunStepSnapshot.is_deleted == 0,
                                    RunStepSnapshot.message_refs_json.is_not(None),
                                )
                            )
                            async for refs in live:
                                cand_seqs.difference_update(int(q) for q in refs or ())
                                if not cand_seqs:
                                    break
                            await live.close()
                            if orphans := sorted(cand_seqs):
                                del_chunks = int(
                                    (
                                        await db.execute(
                                            delete(ThreadMessageChunk).where(
                                                ThreadMessageChunk.tenant_id == t,
                                                ThreadMessageChunk.thread_id == th,
                                                ThreadMessageChunk.chunk_seq.in_(orphans),
                                            )
                                        )
                                    ).rowcount
                                    or 0
                                )
                        stats["runs_processed"], stats["snapshots_deleted"], stats["chunks_deleted"] = (
                            stats["runs_processed"] + 1,
                            stats["snapshots_deleted"] + del_snaps,
                            stats["chunks_deleted"] + del_chunks,
                        )
            except Exception as exc:
                logger.opt(exception=exc).warning("回收终态快照失败，已跳过继续处理后续候选 run_id={} err={}", run_id, type(exc).__name__)
        if exhausted_page and len(rows) < page_size:
            reached_end = True
            break
    if reached_end:
        await save_snapshot_prune_cursor(sessions, None, cursor_key=cursor_key)
        stats["wrapped"] = 1
    elif cursor is not None:
        await save_snapshot_prune_cursor(sessions, cursor, cursor_key=cursor_key)
    return stats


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
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        worker_id: str,
        tasks: Sequence[MaintenanceTask],
        lease_ttl_seconds: int = WorkerSettings().maintenance_lease_seconds,
        leader_lease_key: str = CLUSTER_LEADER_LEASE_KEY,
        leader_renew_seconds: float | None = None,
    ) -> None:
        self._sessions, self._worker_id, self._tasks = sessions, worker_id, tuple(tasks)
        self._ttl, self._leader_key = max(1, int(lease_ttl_seconds)), leader_lease_key
        self._renew_s = max(0.02, float(leader_renew_seconds)) if leader_renew_seconds is not None else max(0.5, min(self._ttl / 3.0, 10.0))
        self._stop, self._leader_ready, self._is_leader, self._runners = asyncio.Event(), asyncio.Event(), False, []

    is_leader = property(lambda self: self._is_leader)

    def start(self) -> None:
        if self._runners:
            return
        self._stop.clear(), self._leader_ready.clear()
        self._is_leader = False
        self._runners.append(asyncio.create_task(self._leader_loop(), name="worker-maint-leader")) if any(
            t.scope == "cluster" for t in self._tasks
        ) else self._leader_ready.set()
        self._runners.extend(asyncio.create_task(self._loop_task(t), name=f"worker-maint-{t.name}") for t in self._tasks)

    async def stop(self) -> None:
        self._stop.set()
        for t in self._runners:
            t.cancel()
        if self._runners:
            await asyncio.gather(*self._runners, return_exceptions=True)
            self._runners.clear()
        self._is_leader = False
        with suppress(Exception):
            await release_all_leases(self._sessions, self._worker_id)

    async def _leader_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._is_leader = await try_acquire_or_renew_lease(self._sessions, self._leader_key, self._worker_id, ttl_seconds=self._ttl)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._is_leader = False
                logger.warning("集群运维选主租约续期失败：{}", type(exc).__name__)
            finally:
                self._leader_ready.set()
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self._renew_s)

    async def _loop_task(self, task: MaintenanceTask) -> None:
        first = True
        while not self._stop.is_set():
            if first and task.run_on_start:
                if task.scope == "cluster":
                    await self._leader_ready.wait()
            else:
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=max(0.05, task.interval_seconds * random.uniform(0.9, 1.1)))
            if self._stop.is_set():
                return
            first = False
            if task.scope == "cluster" and not self._is_leader:
                continue
            try:
                await asyncio.wait_for(task.handler(), timeout=task.timeout_seconds)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("维护任务 {} 执行失败：{}", task.name, type(exc).__name__)
