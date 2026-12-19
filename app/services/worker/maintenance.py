"""分布式集群租约选主、原子化单库步骤快照补偿/过期回收流水线与分频运维调度器。"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import gzip
import hashlib
import json
import random
import threading
import time
from typing import Any, Literal

import boto3
from botocore.config import Config
from loguru import logger
from sqlalchemy import and_, delete, func, or_, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import ArtifactStorageSettings, WorkerSettings
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.base import Base, shanghai_now
from app.models.run import AgentRun, DistributedLease, RunStepSnapshot, ThreadMessageChunk
from app.services.harness.state import serialize_messages
from app.services.runtime.steps import load_snapshot_messages
from app.services.runtime.attempts import build_orphaned_run_candidates_query
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    PostCommitSignals,
    db_shanghai_now,
    flush_post_commit_signals,
    pop_post_commit_signals,
)
from app.services.runtime.recovery import recover_orphaned_run

CLUSTER_LEADER_LEASE_KEY = "maint:leader"
SNAPSHOT_GC_CURSOR_KEY = "maint:cursor:snapshot_gc"
_CURSOR_KEY_PREFIX = "maint:cursor:"
_GC_IN_BATCH_SIZE = 400
_SNAPSHOT_GC_DEFAULT_TIME_BUDGET_SECONDS = 20.0
_SNAPSHOT_GC_DEFAULT_ARCHIVE_TIMEOUT_SECONDS = 15.0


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
    """优雅停机时主动释放当前实例持有的全部分布式租约，保留持久化扫描游标供新 Leader 续扫。"""
    async with sessions.begin() as db:
        result = await db.execute(
            delete(DistributedLease).where(
                DistributedLease.holder_id == holder_id,
                ~DistributedLease.lease_key.startswith(_CURSOR_KEY_PREFIX),
            )
        )
        return int(result.rowcount or 0)


async def load_snapshot_prune_cursor(
    sessions: async_sessionmaker[AsyncSession],
    *,
    cursor_key: str = SNAPSHOT_GC_CURSOR_KEY,
) -> tuple[datetime, str] | None:
    """读取持久化快照回收扫描游标 (sort_ts, run_id)。"""
    async with sessions() as db:
        row = await db.get(DistributedLease, cursor_key)
        if row is None or not row.holder_id:
            return None
        return (row.acquired_at, str(row.holder_id))


async def save_snapshot_prune_cursor(
    sessions: async_sessionmaker[AsyncSession],
    cursor: tuple[datetime, str] | None,
    *,
    cursor_key: str = SNAPSHOT_GC_CURSOR_KEY,
) -> None:
    """持久化或清空快照回收扫描游标（扫到末尾回绕时清空）。"""
    async with sessions.begin() as db:
        if cursor is None:
            await db.execute(delete(DistributedLease).where(DistributedLease.lease_key == cursor_key))
            return
        sort_ts, run_id = cursor
        expires_at = shanghai_now(naive=True) + timedelta(days=365)
        res = await db.execute(
            update(DistributedLease)
            .where(DistributedLease.lease_key == cursor_key)
            .values(holder_id=str(run_id)[:64], acquired_at=sort_ts, expires_at=expires_at)
            .execution_options(synchronize_session=False)
        )
        if int(res.rowcount or 0) == 0:
            db.add(
                DistributedLease(
                    lease_key=cursor_key,
                    holder_id=str(run_id)[:64],
                    acquired_at=sort_ts,
                    expires_at=expires_at,
                )
            )


async def reset_snapshot_prune_cursor(
    sessions: async_sessionmaker[AsyncSession],
    *,
    cursor_key: str = SNAPSHOT_GC_CURSOR_KEY,
) -> None:
    """显式重置快照回收扫描起点（运维回退或测试隔离）。"""
    await save_snapshot_prune_cursor(sessions, None, cursor_key=cursor_key)


MEMORY_RECONCILE_CURSOR_KEY = f"{_CURSOR_KEY_PREFIX}memory_reconcile"


async def load_memory_reconcile_cursor(
    sessions: async_sessionmaker[AsyncSession],
    *,
    cursor_key: str = MEMORY_RECONCILE_CURSOR_KEY,
) -> tuple[int, int, int]:
    """读取记忆投影周期对账扫描游标 (tenant_id, after_item_id, after_projection_id)。"""
    async with sessions() as db:
        row = await db.get(DistributedLease, cursor_key)
        if row is None or not row.holder_id:
            return (0, 0, 0)
        parts = str(row.holder_id).split(":")
        if len(parts) != 3:
            return (0, 0, 0)
        try:
            return (max(0, int(parts[0])), max(0, int(parts[1])), max(0, int(parts[2])))
        except ValueError:
            return (0, 0, 0)


async def save_memory_reconcile_cursor(
    sessions: async_sessionmaker[AsyncSession],
    cursor: tuple[int, int, int] | None,
    *,
    cursor_key: str = MEMORY_RECONCILE_CURSOR_KEY,
) -> None:
    """持久化或重置记忆投影周期对账扫描游标（全量轮询结束后回绕归零）。"""
    async with sessions.begin() as db:
        if cursor is None or cursor == (0, 0, 0):
            await db.execute(delete(DistributedLease).where(DistributedLease.lease_key == cursor_key))
            return
        encoded = f"{max(0, int(cursor[0]))}:{max(0, int(cursor[1]))}:{max(0, int(cursor[2]))}"[:64]
        now = shanghai_now(naive=True)
        expires_at = now + timedelta(days=365)
        res = await db.execute(
            update(DistributedLease)
            .where(DistributedLease.lease_key == cursor_key)
            .values(holder_id=encoded, acquired_at=now, expires_at=expires_at)
            .execution_options(synchronize_session=False)
        )
        if int(res.rowcount or 0) == 0:
            db.add(
                DistributedLease(
                    lease_key=cursor_key,
                    holder_id=encoded,
                    acquired_at=now,
                    expires_at=expires_at,
                )
            )


async def reconcile_and_recover_expired_runs(
    sessions: async_sessionmaker[AsyncSession],
    *,
    limit: int = 100,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
    stale_seconds: int | None = None,
    max_recovery_attempts: int | None = None,
) -> tuple[int, int]:
    """扫描失联/超时候选运行并在短事务内逐条复核 Worker 心跳后交由运行域统一回队续跑或落终态（绝不绕开游标与完成守卫直接宣告成功）。"""
    _ = artifact_settings
    if not 1 <= limit <= 1000:
        raise ValueError("无效的检查点补偿数量")
    effective_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    effective_max_attempts = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    with system_cross_tenant_scope("worker_reconcile_expired_runs"):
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
    return 0, recovered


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


def _snapshot_archive_object_key(tenant_id: int, run_id: str) -> str:
    return f"run-archives/{tenant_id}/{run_id}.json.gz"


def _candidate_version_digest(candidates: Sequence[RunStepSnapshot]) -> str:
    tokens = [
        f"{snap.id}:{int(snap.step_index)}:{snap.update_time.isoformat() if snap.update_time is not None else ''}"
        for snap in candidates
    ]
    return hashlib.sha256("|".join(tokens).encode("utf-8")).hexdigest()[:24]


async def _archive_prunable_snapshots_to_s3(
    artifact_settings: ArtifactStorageSettings | None,
    *,
    tenant_id: int,
    run_id: str,
    thread_id: str,
    entries: Sequence[dict[str, Any]],
    candidate_version: str = "",
    object_key: str | None = None,
) -> str:
    active = artifact_settings if artifact_settings is not None else ArtifactStorageSettings()
    resolved_key = object_key or _snapshot_archive_object_key(tenant_id, run_id)
    payload = {
        "version": 1,
        "tenant_id": tenant_id,
        "run_id": run_id,
        "thread_id": thread_id,
        "object_key": resolved_key,
        "candidate_version": candidate_version,
        "archived_at": shanghai_now().isoformat(),
        "snapshots": list(entries),
    }
    compressed = await asyncio.to_thread(_compress_archive_payload_sync, payload)
    await asyncio.to_thread(_put_run_archive_object_sync, active, object_key=resolved_key, body=compressed)
    return resolved_key


async def _compute_prunable_snapshots(
    db: AsyncSession,
    *,
    tid: int,
    run_id: str,
    thread_id: str,
    run_cp_id: str | None,
    session_table: Any,
) -> list[RunStepSnapshot]:
    """统一计算单次运行当前真正可回收的中间快照集合（保活终态/最新恢复点、会话提交/分叉指针与跨运行分叉引用）。"""
    snaps = list(
        (
            await db.scalars(
                select(RunStepSnapshot)
                .where(
                    RunStepSnapshot.tenant_id == tid,
                    RunStepSnapshot.run_id == run_id,
                    RunStepSnapshot.thread_id == thread_id,
                    RunStepSnapshot.is_deleted == 0,
                )
                .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.create_time.asc(), RunStepSnapshot.id.asc())
            )
        ).all()
    )
    if len(snaps) <= 1:
        return []
    final_step = max(int(s.step_index) for s in snaps)
    candidates = [s for s in snaps if int(s.step_index) < final_step and s.id != run_cp_id]
    if not candidates:
        return []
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
    return [s for s in candidates if s.id not in protected_ids]


async def prune_terminal_step_snapshots(
    sessions: async_sessionmaker[AsyncSession],
    *,
    retention_days: int = 7,
    limit: int = 100,
    batch_size: int | None = None,
    scan_limit: int | None = None,
    delete_limit: int | None = None,
    time_budget_seconds: float | None = _SNAPSHOT_GC_DEFAULT_TIME_BUDGET_SECONDS,
    archive_to_s3: bool = False,
    archive_timeout_seconds: float = _SNAPSHOT_GC_DEFAULT_ARCHIVE_TIMEOUT_SECONDS,
    artifact_settings: ArtifactStorageSettings | None = None,
    cursor_key: str = SNAPSHOT_GC_CURSOR_KEY,
) -> dict[str, int]:
    """终态冷热分层 GC：分离扫描上限、删除上限与时间预算，按 (sort_ts, id) 持久化推进游标并回绕，归档无锁外置且删除前短事务统一锁序复核。"""
    if retention_days < 0:
        raise ValueError("保留天数不能为负数")
    if not 1 <= limit <= 1000:
        raise ValueError("无效的终态快照回收批量上限")
    delete_cap = limit if delete_limit is None else int(delete_limit)
    if not 1 <= delete_cap <= 1000:
        raise ValueError("无效的终态快照删除上限")
    scan_cap = max(delete_cap * 10, 500) if scan_limit is None else int(scan_limit)
    if not 1 <= scan_cap <= 10000:
        raise ValueError("无效的终态快照扫描上限")
    page_size = limit if batch_size is None else int(batch_size)
    if not 1 <= page_size <= 1000:
        raise ValueError("无效的终态快照分页大小")
    archive_timeout = max(0.05, float(archive_timeout_seconds))
    deadline = (time.monotonic() + max(0.001, float(time_budget_seconds))) if time_budget_seconds is not None else None

    cutoff = shanghai_now(naive=True) - timedelta(days=retention_days)
    stats = {
        "runs_scanned": 0,
        "runs_processed": 0,
        "runs_skipped_protected": 0,
        "runs_archive_failed": 0,
        "snapshots_deleted": 0,
        "chunks_deleted": 0,
        "archived_runs": 0,
        "wrapped": 0,
    }
    session_table = Base.metadata.tables.get("yp_agent_session")
    sort_expr = func.coalesce(AgentRun.finished_at, AgentRun.update_time, type_=AgentRun.finished_at.type)

    cursor = await load_snapshot_prune_cursor(sessions, cursor_key=cursor_key)
    reached_end = False

    while (
        stats["runs_scanned"] < scan_cap
        and stats["runs_processed"] < delete_cap
        and (deadline is None or time.monotonic() < deadline)
    ):
        page_rows: list[tuple[str, int, str, str | None, datetime]] = []
        with system_cross_tenant_scope("worker_snapshot_gc"):
            async with sessions() as db:
                multi_snap_runs = (
                    select(RunStepSnapshot.run_id, RunStepSnapshot.thread_id)
                    .where(RunStepSnapshot.is_deleted == 0)
                    .group_by(RunStepSnapshot.run_id, RunStepSnapshot.thread_id)
                    .having(func.count(RunStepSnapshot.id) > 1)
                    .subquery()
                )
                conditions: list[Any] = [
                    AgentRun.state.in_(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                    sort_expr <= cutoff,
                ]
                if cursor is not None:
                    cursor_ts, cursor_id = cursor
                    conditions.append(
                        or_(
                            sort_expr > cursor_ts,
                            and_(sort_expr == cursor_ts, AgentRun.id > cursor_id),
                        )
                    )
                stmt = (
                    select(
                        AgentRun.id,
                        AgentRun.tenant_id,
                        AgentRun.thread_id,
                        AgentRun.checkpoint_id,
                        sort_expr.label("sort_ts"),
                    )
                    .join(
                        multi_snap_runs,
                        and_(
                            multi_snap_runs.c.run_id == AgentRun.id,
                            multi_snap_runs.c.thread_id == AgentRun.thread_id,
                        ),
                    )
                    .where(*conditions)
                    .order_by(sort_expr.asc(), AgentRun.id.asc())
                    .limit(page_size)
                )
                for rid, tid, thread_id, run_cp_id, sort_ts in (await db.execute(stmt)).all():
                    page_rows.append((str(rid), int(tid), str(thread_id), run_cp_id, sort_ts))

        if not page_rows:
            reached_end = True
            break

        exhausted_page = True
        for run_id, tid, thread_id, run_cp_id, sort_ts in page_rows:
            if (
                stats["runs_scanned"] >= scan_cap
                or stats["runs_processed"] >= delete_cap
                or (deadline is not None and time.monotonic() >= deadline)
            ):
                exhausted_page = False
                break

            cursor = (sort_ts, run_id)
            stats["runs_scanned"] += 1

            with tenant_scope(tid):
                archive_entries: list[dict[str, Any]] = []
                candidate_versions: dict[str, datetime | None] = {}
                candidate_version = ""
                object_key = _snapshot_archive_object_key(tid, run_id)

                async with sessions() as db:
                    prunable = await _compute_prunable_snapshots(
                        db,
                        tid=tid,
                        run_id=run_id,
                        thread_id=thread_id,
                        run_cp_id=run_cp_id,
                        session_table=session_table,
                    )
                    if not prunable:
                        stats["runs_skipped_protected"] += 1
                        continue
                    candidate_versions = {s.id: s.update_time for s in prunable}
                    candidate_version = _candidate_version_digest(prunable)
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

                # 归档上传在任何数据库行锁之外执行；超时或失败保留源数据并在下轮以同一 object_key 重试
                if archive_to_s3:
                    try:
                        await asyncio.wait_for(
                            _archive_prunable_snapshots_to_s3(
                                artifact_settings,
                                tenant_id=tid,
                                run_id=run_id,
                                thread_id=thread_id,
                                entries=archive_entries,
                                candidate_version=candidate_version,
                                object_key=object_key,
                            ),
                            timeout=archive_timeout,
                        )
                        stats["archived_runs"] += 1
                    except Exception as exc:
                        stats["runs_archive_failed"] += 1
                        logger.warning(
                            "运行 {} 中间快照归档 S3 失败（key={} version={}），保留源数据等待重试：{}",
                            run_id,
                            object_key,
                            candidate_version,
                            type(exc).__name__,
                        )
                        continue

                # 删除前短事务内按与 fork_checkpoint_state 一致的锁序锁定 AgentRun 并全量复核终态/恢复点/分叉/版本
                deleted_snaps = 0
                deleted_chunks = 0
                async with sessions.begin() as db:
                    locked_run = await db.scalar(
                        select(AgentRun)
                        .where(AgentRun.id == run_id, AgentRun.tenant_id == tid)
                        .with_for_update()
                    )
                    if locked_run is None or locked_run.is_deleted != 0 or locked_run.state not in TERMINAL_STATES:
                        stats["runs_skipped_protected"] += 1
                        continue

                    fresh_prunable = await _compute_prunable_snapshots(
                        db,
                        tid=tid,
                        run_id=run_id,
                        thread_id=thread_id,
                        run_cp_id=locked_run.checkpoint_id,
                        session_table=session_table,
                    )
                    verified_prunable = [
                        snap
                        for snap in fresh_prunable
                        if snap.id in candidate_versions and snap.update_time == candidate_versions[snap.id]
                    ]
                    if not verified_prunable:
                        stats["runs_skipped_protected"] += 1
                        continue

                    verified_ids = [s.id for s in verified_prunable]
                    candidate_seqs = {
                        int(seq)
                        for s in verified_prunable
                        if isinstance(s.message_refs_json, list)
                        for seq in s.message_refs_json
                    }
                    for offset in range(0, len(verified_ids), _GC_IN_BATCH_SIZE):
                        batch = verified_ids[offset : offset + _GC_IN_BATCH_SIZE]
                        res = await db.execute(
                            delete(RunStepSnapshot).where(
                                RunStepSnapshot.tenant_id == tid,
                                RunStepSnapshot.run_id == run_id,
                                RunStepSnapshot.thread_id == thread_id,
                                RunStepSnapshot.id.in_(batch),
                            )
                        )
                        deleted_snaps += int(res.rowcount or 0)

                    if candidate_seqs:
                        bind = db.get_bind()
                        if bind is not None and bind.dialect.name == "postgresql":
                            await db.execute(
                                text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                                {"lock_key": f"thread_chunk:{tid}:{thread_id}"},
                            )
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
                else:
                    stats["runs_skipped_protected"] += 1

        if exhausted_page and len(page_rows) < page_size:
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
