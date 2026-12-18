"""分布式集群租约选主、原子化单库步骤快照补偿/过期回收流水线与分频运维调度器。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
import gzip
import json
import random
import threading
from typing import Any, Literal

import boto3
from botocore.config import Config
from loguru import logger
from pydantic_ai.messages import ModelResponse
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.settings import ArtifactStorageSettings, WorkerSettings
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.run import AgentRun, AgentRunMessage, DistributedLease, RunStepSnapshot, ThreadMessageChunk
from app.services.harness.context import load_latest_thread_snapshot, load_snapshot_messages, serialize_messages
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    PostCommitSignals,
    RunConflictError,
    build_orphaned_run_candidates_query,
    complete_expired_run,
    db_shanghai_now,
    flush_post_commit_signals,
    pop_post_commit_signals,
    recover_orphaned_run,
)

CLUSTER_LEADER_LEASE_KEY = "maint:leader"
_GC_IN_BATCH_SIZE = 400


async def try_acquire_or_renew_lease(
    sessions: async_sessionmaker[AsyncSession],
    lease_key: str,
    holder_id: str,
    *,
    ttl_seconds: int = WorkerSettings().maintenance_lease_seconds,
) -> bool:
    """全方言兼容的数据库 CAS 分布式租约获取/续期原语（支持 PostgreSQL/SQLite）。"""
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
    stale_seconds: int | None = None,
    max_recovery_attempts: int | None = None,
) -> tuple[int, int]:
    """有序执行“失联 Worker 校验 -> 步骤快照终态补偿 -> 断点续跑故障转移/终态回收”流水线，绝不误杀存活 Worker 任务。"""
    if not 1 <= limit <= 1000:
        raise ValueError("无效的检查点补偿数量")
    effective_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    effective_max_attempts = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    with system_cross_tenant_scope("worker_reconcile_expired_runs"):
        async with sessions() as db:
            now = await db_shanghai_now(db)
            orphaned_runs = (
                await db.scalars(
                    build_orphaned_run_candidates_query(
                        now=now,
                        stale_seconds=effective_stale,
                        limit=limit,
                        states=(RunState.RUNNING,),
                    )
                )
            ).all()
            candidates = [(r.id, r.owner_id, r.thread_id) for r in orphaned_runs]

        completed = 0
        for run_id, owner_id, thread_id in candidates:
            snapshot: RunStepSnapshot | None = None
            messages = []
            try:
                async with sessions() as db:
                    snapshot = await load_latest_thread_snapshot(db, thread_id)
                    if (
                        snapshot is not None
                        and snapshot.run_id == run_id
                        and snapshot.pending_interrupt_json is None
                        and snapshot.node_name in ("completed", "model", "guard")
                    ):
                        messages = await load_snapshot_messages(db, snapshot)
            except Exception as exc:
                logger.warning("运行 {} 的步骤快照读取或反序列化失败：{}", run_id, type(exc).__name__)
                continue
            if (
                snapshot is None
                or snapshot.run_id != run_id
                or snapshot.pending_interrupt_json is not None
                or snapshot.node_name not in ("completed", "model", "guard")
            ):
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
                    existing = await db.scalar(
                        select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.ASSISTANT).limit(1)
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
                        stale_seconds=effective_stale,
                    )
                    signals = pop_post_commit_signals(db)
                completed += 1
                if signals:
                    await flush_post_commit_signals(sessions, signals, redis_enabled=redis_enabled)
            except RunConflictError:
                continue

        async with sessions() as db:
            now = await db_shanghai_now(db)
            recovery_candidates = [
                run.id
                for run in (
                    await db.scalars(
                        build_orphaned_run_candidates_query(
                            now=now,
                            stale_seconds=effective_stale,
                            limit=limit,
                        )
                    )
                ).all()
            ]
        recovered = 0
        for candidate_id in recovery_candidates:
            signals = PostCommitSignals()
            did_recover = False
            async with sessions.begin() as db:
                did_recover = await recover_orphaned_run(
                    db,
                    candidate_id,
                    stale_seconds=effective_stale,
                    max_recovery_attempts=effective_max_attempts,
                )
                signals = pop_post_commit_signals(db)
            if did_recover:
                recovered += 1
            if signals:
                await flush_post_commit_signals(sessions, signals, redis_enabled=redis_enabled)
    return completed, recovered


_S3_ARCHIVE_CLIENTS: dict[tuple[str | None, str | None, str | None, str | None], Any] = {}
_S3_ARCHIVE_CLIENTS_LOCK = threading.Lock()
_S3_ARCHIVE_CLIENTS_MAX = 16


def _get_archive_s3_client(settings: ArtifactStorageSettings) -> Any:
    """按 (endpoint, region, access_key, secret_key) 缓存复用 boto3 S3 客户端连接池。"""
    cache_key = (
        settings.s3_endpoint_url or None,
        settings.s3_region or None,
        settings.s3_access_key_id or None,
        settings.s3_secret_access_key or None,
    )
    with _S3_ARCHIVE_CLIENTS_LOCK:
        cached = _S3_ARCHIVE_CLIENTS.get(cache_key)
        if cached is not None:
            return cached
        options: dict[str, Any] = {
            "endpoint_url": cache_key[0],
            "region_name": cache_key[1],
            "config": Config(connect_timeout=5, read_timeout=30),
        }
        if cache_key[2]:
            options["aws_access_key_id"] = cache_key[2]
            options["aws_secret_access_key"] = settings.s3_secret_access_key
        client = boto3.client("s3", **options)
        if len(_S3_ARCHIVE_CLIENTS) >= _S3_ARCHIVE_CLIENTS_MAX:
            oldest_key = next(iter(_S3_ARCHIVE_CLIENTS))
            _S3_ARCHIVE_CLIENTS.pop(oldest_key, None)
        _S3_ARCHIVE_CLIENTS[cache_key] = client
        return client


def _put_run_archive_object_sync(
    settings: ArtifactStorageSettings,
    *,
    object_key: str,
    body: bytes,
) -> None:
    if not settings.s3_bucket:
        raise ValueError("未配置对象存储桶")
    client = _get_archive_s3_client(settings)
    client.put_object(
        Bucket=settings.s3_bucket,
        Key=object_key,
        Body=body,
        ContentType="application/gzip",
        ContentEncoding="gzip",
    )


def _compress_archive_payload_sync(payload: dict[str, Any]) -> bytes:
    return gzip.compress(json.dumps(payload, ensure_ascii=False).encode("utf-8"))


def _serialize_archive_messages_sync(msgs: Sequence[Any]) -> list[Any]:
    return json.loads(serialize_messages(msgs)) if msgs else []


async def _archive_prunable_snapshots_to_s3(
    artifact_settings: ArtifactStorageSettings | None,
    *,
    tenant_id: int,
    run_id: str,
    thread_id: str,
    entries: Sequence[dict[str, Any]],
) -> str:
    active = artifact_settings if artifact_settings is not None else ArtifactStorageSettings()
    object_key = f"run-archives/{tenant_id}/{run_id}.json.gz"
    payload = {
        "version": 1,
        "tenant_id": tenant_id,
        "run_id": run_id,
        "thread_id": thread_id,
        "archived_at": shanghai_now().isoformat(),
        "snapshots": list(entries),
    }
    compressed = await asyncio.to_thread(_compress_archive_payload_sync, payload)
    await asyncio.to_thread(_put_run_archive_object_sync, active, object_key=object_key, body=compressed)
    return object_key


async def prune_terminal_step_snapshots(
    sessions: async_sessionmaker[AsyncSession],
    *,
    retention_days: int = 7,
    limit: int = 100,
    archive_to_s3: bool = False,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> dict[str, int]:
    """终态冷热分层 GC：清理超期终态运行的中间步骤快照与孤儿消息分块，严格保活终态快照、会话提交指针与被分叉快照。"""
    if retention_days < 0:
        raise ValueError("保留天数不能为负数")
    if not 1 <= limit <= 1000:
        raise ValueError("无效的终态快照回收批量上限")

    cutoff = shanghai_now(naive=True) - timedelta(days=retention_days)
    grouped_candidates: dict[int, list[tuple[str, str, str | None]]] = {}
    with system_cross_tenant_scope("worker_snapshot_gc"):
        async with sessions() as db:
            multi_snap_runs = (
                select(RunStepSnapshot.run_id)
                .where(RunStepSnapshot.is_deleted == 0)
                .group_by(RunStepSnapshot.run_id)
                .having(func.count(RunStepSnapshot.id) > 1)
                .subquery()
            )
            stmt = (
                select(AgentRun.id, AgentRun.tenant_id, AgentRun.thread_id, AgentRun.checkpoint_id)
                .join(multi_snap_runs, multi_snap_runs.c.run_id == AgentRun.id)
                .where(
                    AgentRun.state.in_(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                    or_(
                        AgentRun.finished_at <= cutoff,
                        and_(AgentRun.finished_at.is_(None), AgentRun.update_time <= cutoff),
                    ),
                )
                .order_by(AgentRun.finished_at.asc(), AgentRun.id.asc())
                .limit(limit)
            )
            for run_id, tid, thread_id, run_cp_id in (await db.execute(stmt)).all():
                grouped_candidates.setdefault(int(tid), []).append((str(run_id), str(thread_id), run_cp_id))

    stats = {"runs_processed": 0, "snapshots_deleted": 0, "chunks_deleted": 0, "archived_runs": 0}
    session_table = Base.metadata.tables.get("yp_agent_session")

    for tid, runs in grouped_candidates.items():
        with tenant_scope(tid):
            for run_id, thread_id, run_cp_id in runs:
                async with sessions() as db:
                    snaps = list(
                        (
                            await db.scalars(
                                select(RunStepSnapshot)
                                .where(
                                    RunStepSnapshot.tenant_id == tid,
                                    RunStepSnapshot.run_id == run_id,
                                    RunStepSnapshot.is_deleted == 0,
                                )
                                .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.create_time.asc(), RunStepSnapshot.id.asc())
                            )
                        ).all()
                    )
                    if len(snaps) <= 1:
                        continue
                    final_step = max(int(s.step_index) for s in snaps)
                    candidates = [s for s in snaps if int(s.step_index) < final_step and s.id != run_cp_id]
                    if not candidates:
                        continue
                    cand_ids = [s.id for s in candidates]
                    protected_ids: set[str] = set()
                    if session_table is not None:
                        for offset in range(0, len(cand_ids), _GC_IN_BATCH_SIZE):
                            batch = cand_ids[offset : offset + _GC_IN_BATCH_SIZE]
                            sess_rows = (
                                await db.execute(
                                    select(
                                        session_table.c.committed_checkpoint_id,
                                        session_table.c.source_checkpoint_id,
                                    ).where(
                                        session_table.c.tenant_id == tid,
                                        session_table.c.is_deleted == 0,
                                        or_(
                                            session_table.c.committed_checkpoint_id.in_(batch),
                                            session_table.c.source_checkpoint_id.in_(batch),
                                        ),
                                    )
                                )
                            ).all()
                            for committed_id, source_id in sess_rows:
                                if committed_id:
                                    protected_ids.add(str(committed_id))
                                if source_id:
                                    protected_ids.add(str(source_id))
                    for offset in range(0, len(cand_ids), _GC_IN_BATCH_SIZE):
                        batch = cand_ids[offset : offset + _GC_IN_BATCH_SIZE]
                        child_refs = (
                            await db.scalars(
                                select(RunStepSnapshot.parent_checkpoint_id).where(
                                    RunStepSnapshot.tenant_id == tid,
                                    RunStepSnapshot.is_deleted == 0,
                                    RunStepSnapshot.parent_checkpoint_id.in_(batch),
                                    or_(
                                        RunStepSnapshot.thread_id != thread_id,
                                        RunStepSnapshot.run_id != run_id,
                                    ),
                                )
                            )
                        ).all()
                        for parent_id in child_refs:
                            if parent_id:
                                protected_ids.add(str(parent_id))

                    prunable = [s for s in candidates if s.id not in protected_ids]
                    if not prunable:
                        continue

                    archive_entries: list[dict[str, Any]] = []
                    if archive_to_s3:
                        for snap in prunable:
                            msgs = await load_snapshot_messages(db, snap)
                            serialized_msgs = await asyncio.to_thread(_serialize_archive_messages_sync, msgs)
                            archive_entries.append(
                                {
                                    "id": snap.id,
                                    "step_index": int(snap.step_index),
                                    "node_name": snap.node_name,
                                    "parent_checkpoint_id": snap.parent_checkpoint_id,
                                    "messages": serialized_msgs,
                                    "state_json": snap.state_json,
                                    "metadata_json": snap.metadata_json,
                                }
                            )

                if archive_to_s3:
                    try:
                        await _archive_prunable_snapshots_to_s3(
                            artifact_settings,
                            tenant_id=tid,
                            run_id=run_id,
                            thread_id=thread_id,
                            entries=archive_entries,
                        )
                        stats["archived_runs"] += 1
                    except Exception as exc:
                        logger.warning("运行 {} 中间快照归档 S3 失败，跳过本次清理：{}", run_id, type(exc).__name__)
                        continue

                prunable_ids = [s.id for s in prunable]
                candidate_seqs = {int(seq) for s in prunable if isinstance(s.message_refs_json, list) for seq in s.message_refs_json}
                async with sessions.begin() as db:
                    deleted_snaps = 0
                    for offset in range(0, len(prunable_ids), _GC_IN_BATCH_SIZE):
                        batch = prunable_ids[offset : offset + _GC_IN_BATCH_SIZE]
                        res = await db.execute(
                            delete(RunStepSnapshot).where(
                                RunStepSnapshot.tenant_id == tid,
                                RunStepSnapshot.run_id == run_id,
                                RunStepSnapshot.id.in_(batch),
                            )
                        )
                        deleted_snaps += int(res.rowcount or 0)

                    deleted_chunks = 0
                    if candidate_seqs:
                        live_ref_rows = (
                            await db.scalars(
                                select(RunStepSnapshot.message_refs_json).where(
                                    RunStepSnapshot.tenant_id == tid,
                                    RunStepSnapshot.thread_id == thread_id,
                                    RunStepSnapshot.is_deleted == 0,
                                    RunStepSnapshot.message_refs_json.is_not(None),
                                )
                            )
                        ).all()
                        live_seqs = {int(seq) for refs in live_ref_rows if isinstance(refs, list) for seq in refs}
                        orphan_seqs = sorted(candidate_seqs - live_seqs)
                        for offset in range(0, len(orphan_seqs), _GC_IN_BATCH_SIZE):
                            batch = orphan_seqs[offset : offset + _GC_IN_BATCH_SIZE]
                            res = await db.execute(
                                delete(ThreadMessageChunk).where(
                                    ThreadMessageChunk.tenant_id == tid,
                                    ThreadMessageChunk.thread_id == thread_id,
                                    ThreadMessageChunk.chunk_seq.in_(batch),
                                )
                            )
                            deleted_chunks += int(res.rowcount or 0)

                if deleted_snaps > 0:
                    stats["runs_processed"] += 1
                    stats["snapshots_deleted"] += deleted_snaps
                    stats["chunks_deleted"] += deleted_chunks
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
    """基于单条集群 Leader 分布式租约选主的分频运维调度器（支持停机主动交棒与故障 TTL 接管）。"""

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
        self._sessions = sessions
        self._worker_id = worker_id
        self._tasks = tuple(tasks)
        self._lease_ttl_seconds = max(1, int(lease_ttl_seconds))
        self._leader_lease_key = leader_lease_key
        self._leader_renew_seconds = (
            max(0.02, float(leader_renew_seconds)) if leader_renew_seconds is not None else max(0.5, min(self._lease_ttl_seconds / 3.0, 10.0))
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
