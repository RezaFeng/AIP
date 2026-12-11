"""Worker 进程心跳生命周期与平台只读观测指标（API 层唯一允许导入的 worker 模块）。"""

from datetime import datetime, timedelta
import socket

from sqlalchemy import and_, case, delete, extract, func, literal_column, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunEventType, RunState
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunWorkerHeartbeat


WORKER_STALE_SECONDS = 20
WORKER_HEARTBEAT_RETENTION_DAYS = 30
WORKER_METRICS_WINDOW = timedelta(minutes=15)


async def register_worker(
    db: AsyncSession,
    worker_id: str,
    *,
    hostname: str | None = None,
    max_concurrency: int = 1,
) -> None:
    now = shanghai_now(naive=True)
    resolved_host = (hostname or socket.gethostname() or "")[:128] or None
    db.add(
        RunWorkerHeartbeat(
            id=worker_id,
            started_at=now,
            last_seen_at=now,
            hostname=resolved_host,
            max_concurrency=max(1, int(max_concurrency)),
            active_runs=0,
            draining=False,
        )
    )
    await db.flush()


async def touch_worker(
    db: AsyncSession,
    worker_id: str,
    *,
    active_runs: int | None = None,
    draining: bool | None = None,
) -> None:
    values: dict = {"last_seen_at": shanghai_now(naive=True)}
    if active_runs is not None:
        values["active_runs"] = max(0, int(active_runs))
    if draining is not None:
        values["draining"] = bool(draining)
    result = await db.execute(
        update(RunWorkerHeartbeat)
        .where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None))
        .values(**values),
    )
    if result.rowcount != 1:
        raise RuntimeError("执行器心跳记录不存在或已停止")


async def stop_worker(db: AsyncSession, worker_id: str) -> None:
    now = shanghai_now(naive=True)
    await db.execute(
        update(RunWorkerHeartbeat)
        .where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None))
        .values(last_seen_at=now, stopped_at=now, active_runs=0, draining=True),
    )


async def prune_worker_heartbeats(
    db: AsyncSession,
    *,
    retention_days: int = WORKER_HEARTBEAT_RETENTION_DAYS,
    limit: int = 1000,
    now: datetime | None = None,
) -> int:
    if retention_days <= 0 or not 1 <= limit <= 1000:
        raise ValueError("无效的心跳保留时长或清理数量")
    cutoff = (now or shanghai_now(naive=True)) - timedelta(days=retention_days)
    expired_ids = (
        select(RunWorkerHeartbeat.id)
        .where(RunWorkerHeartbeat.last_seen_at < cutoff)
        .order_by(RunWorkerHeartbeat.last_seen_at, RunWorkerHeartbeat.id)
        .limit(limit)
    )
    result = await db.execute(delete(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id.in_(expired_ids)))
    return int(result.rowcount or 0)


def _ready_worker_filters(cutoff: datetime) -> tuple:
    return (
        RunWorkerHeartbeat.stopped_at.is_(None),
        RunWorkerHeartbeat.draining.is_(False),
        RunWorkerHeartbeat.last_seen_at >= cutoff,
    )


async def count_active_workers(db: AsyncSession, *, stale_after_seconds: int = WORKER_STALE_SECONDS) -> int:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = shanghai_now(naive=True) - timedelta(seconds=stale_after_seconds)
    count = await db.scalar(
        select(func.count())
        .select_from(RunWorkerHeartbeat)
        .where(*_ready_worker_filters(cutoff))
    )
    return int(count or 0)


async def worker_available(db: AsyncSession, *, stale_after_seconds: int = WORKER_STALE_SECONDS) -> bool:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = shanghai_now(naive=True) - timedelta(seconds=stale_after_seconds)
    worker_id = await db.scalar(
        select(RunWorkerHeartbeat.id)
        .where(*_ready_worker_filters(cutoff))
        .limit(1),
    )
    return worker_id is not None


async def inspect_worker_status(
    db: AsyncSession,
    *,
    stale_after_seconds: int = WORKER_STALE_SECONDS,
    now: datetime | None = None,
) -> dict:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    cutoff = now - timedelta(seconds=stale_after_seconds)

    alive_cond = and_(RunWorkerHeartbeat.stopped_at.is_(None), RunWorkerHeartbeat.last_seen_at >= cutoff)
    ready_cond = RunWorkerHeartbeat.draining.is_(False)
    draining_cond = RunWorkerHeartbeat.draining.is_(True)

    hb_row = (
        await db.execute(
            select(
                func.coalesce(func.sum(case((ready_cond, 1), else_=0)), 0).label("active_workers"),
                func.coalesce(func.sum(case((draining_cond, 1), else_=0)), 0).label("draining_workers"),
                func.coalesce(func.sum(RunWorkerHeartbeat.active_runs), 0).label("active_runs"),
                func.coalesce(func.sum(case((ready_cond, RunWorkerHeartbeat.max_concurrency), else_=0)), 0).label("total_concurrency"),
            ).where(alive_cond)
        )
    ).one()

    latest_heartbeat_at = await db.scalar(
        select(RunWorkerHeartbeat.last_seen_at)
        .order_by(RunWorkerHeartbeat.last_seen_at.desc())
        .limit(1)
    )

    queued_cond = AgentRun.state == RunState.QUEUED
    expired_cond = and_(
        AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
        AgentRun.lease_expires_at <= now,
    )
    run_row = (
        await db.execute(
            select(
                func.coalesce(func.sum(case((queued_cond, 1), else_=0)), 0).label("queued_runs"),
                func.min(case((queued_cond, AgentRun.create_time), else_=None)).label("oldest_queued_at"),
                func.coalesce(func.sum(case((expired_cond, 1), else_=0)), 0).label("expired_running_runs"),
            ).where(AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING, RunState.CANCEL_REQUESTED)))
        )
    ).one()

    active_workers = int(hb_row.active_workers or 0)
    oldest_queued_seconds = None
    if run_row.oldest_queued_at is not None:
        oldest_queued_seconds = max(0, int((now - shanghai_datetime(run_row.oldest_queued_at, naive=True)).total_seconds()))

    metrics = await _worker_metrics(db, now)
    return {
        "worker_available": bool(active_workers),
        "active_workers": active_workers,
        "draining_workers": int(hb_row.draining_workers or 0),
        "active_runs": int(hb_row.active_runs or 0),
        "total_concurrency": int(hb_row.total_concurrency or 0),
        "latest_heartbeat_at": shanghai_datetime(latest_heartbeat_at),
        "queued_runs": int(run_row.queued_runs or 0),
        "oldest_queued_seconds": oldest_queued_seconds,
        "expired_running_runs": int(run_row.expired_running_runs or 0),
        **metrics,
    }


async def _worker_metrics(db: AsyncSession, end: datetime) -> dict:
    """单遍 GROUP BY 聚合最近窗口内的运行失败率与工具平均耗时（O(N) 替代双层相关子查询）。"""
    start = end - WORKER_METRICS_WINDOW
    event = AgentRunEvent
    failed = (RunState.FAILED, RunState.TIMED_OUT)
    terminal = (
        select(event.run_id, func.max(case((event.state.in_(failed), 1), else_=0)).label("failed"))
        .where(
            event.event_type == RunEventType.STATE,
            event.state.in_((RunState.COMPLETED, *failed)),
            event.create_time >= start,
            event.create_time < end,
        )
        .group_by(event.run_id)
        .subquery()
    )
    run_count, failed_count = (
        await db.execute(select(func.count(), func.coalesce(func.sum(terminal.c.failed), 0)).select_from(terminal))
    ).one()

    tool_end_types = (RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED)
    tool_events_window_start = start - timedelta(hours=1)
    grouped_calls = (
        select(
            event.run_id.label("run_id"),
            event.tool_call_id.label("tool_call_id"),
            func.min(case((event.event_type == RunEventType.TOOL_STARTED, event.create_time), else_=None)).label("started_at"),
            func.min(case((event.event_type.in_(tool_end_types), event.create_time), else_=None)).label("finished_at"),
        )
        .where(
            event.event_type.in_((RunEventType.TOOL_STARTED, *tool_end_types)),
            event.tool_call_id.is_not(None),
            event.create_time >= tool_events_window_start,
            event.create_time < end,
        )
        .group_by(event.run_id, event.tool_call_id)
        .having(
            and_(
                func.min(case((event.event_type == RunEventType.TOOL_STARTED, event.create_time), else_=None)).is_not(None),
                func.min(case((event.event_type.in_(tool_end_types), event.create_time), else_=None)) >= start,
                func.min(case((event.event_type.in_(tool_end_types), event.create_time), else_=None)) < end,
            )
        )
        .subquery()
    )

    dialect = db.get_bind().dialect.name
    if dialect == "sqlite":
        elapsed_ms = func.round((func.julianday(grouped_calls.c.finished_at) - func.julianday(grouped_calls.c.started_at)) * 86400000)
    elif dialect == "mysql":
        elapsed_ms = func.timestampdiff(literal_column("MICROSECOND"), grouped_calls.c.started_at, grouped_calls.c.finished_at) / 1000
    else:
        elapsed_ms = extract("epoch", grouped_calls.c.finished_at - grouped_calls.c.started_at) * 1000

    tool_count, average = (
        await db.execute(
            select(func.count(), func.avg(elapsed_ms))
            .select_from(grouped_calls)
            .where(grouped_calls.c.finished_at >= grouped_calls.c.started_at)
        )
    ).one()

    return {
        "window_started_at": shanghai_datetime(start),
        "window_ended_at": shanghai_datetime(end),
        "run_failure_rate": failed_count / run_count if run_count else None,
        "run_sample_count": int(run_count or 0),
        "avg_tool_duration_ms": float(average) if average is not None else None,
        "tool_sample_count": int(tool_count or 0),
    }
