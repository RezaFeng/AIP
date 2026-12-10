import asyncio
from contextlib import suppress
from datetime import datetime, timedelta
from sqlalchemy import case, delete, extract, func, literal_column, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.core.enums.run import RunEventType, RunState
from app.models.auth import Admin
from app.models.base import shanghai_datetime, shanghai_now
from app.models.provider import ModelCatalog, ModelEndpoint, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, RunWorkerHeartbeat
from app.services.agents.access import can_access_run_agent
from app.services.runs.hooks import iter_run_access_guards
from app.services.runs.lifecycle import LeaseMonitorError, RunConflictError, heartbeat_run, request_cancel


WORKER_STALE_SECONDS = 20
WORKER_HEARTBEAT_RETENTION_DAYS = 30
WORKER_METRICS_WINDOW = timedelta(minutes=15)


async def register_worker(db: AsyncSession, worker_id: str) -> None:
    now = shanghai_now(naive=True)
    db.add(RunWorkerHeartbeat(id=worker_id, started_at=now, last_seen_at=now))
    await db.flush()


async def touch_worker(db: AsyncSession, worker_id: str) -> None:
    result = await db.execute(
        update(RunWorkerHeartbeat)
        .where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None))
        .values(last_seen_at=shanghai_now(naive=True)),
    )
    if result.rowcount != 1:
        raise RuntimeError("执行器心跳记录不存在或已停止")


async def stop_worker(db: AsyncSession, worker_id: str) -> None:
    now = shanghai_now(naive=True)
    await db.execute(
        update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == worker_id, RunWorkerHeartbeat.stopped_at.is_(None)).values(last_seen_at=now, stopped_at=now),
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
    return result.rowcount


async def worker_available(db: AsyncSession, *, stale_after_seconds: int = WORKER_STALE_SECONDS) -> bool:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    cutoff = shanghai_now(naive=True) - timedelta(seconds=stale_after_seconds)
    worker_id = await db.scalar(
        select(RunWorkerHeartbeat.id).where(RunWorkerHeartbeat.stopped_at.is_(None), RunWorkerHeartbeat.last_seen_at >= cutoff).limit(1),
    )
    return worker_id is not None


async def inspect_worker_status(db: AsyncSession, *, stale_after_seconds: int = WORKER_STALE_SECONDS, now: datetime | None = None) -> dict:
    if stale_after_seconds <= 0:
        raise ValueError("心跳过期时长必须大于零")
    now = shanghai_datetime(now, naive=True) if now is not None else shanghai_now(naive=True)
    cutoff = now - timedelta(seconds=stale_after_seconds)
    active_workers = await db.scalar(
        select(func.count()).select_from(RunWorkerHeartbeat).where(RunWorkerHeartbeat.stopped_at.is_(None), RunWorkerHeartbeat.last_seen_at >= cutoff),
    )
    latest_heartbeat_at = await db.scalar(select(func.max(RunWorkerHeartbeat.last_seen_at)))
    queued_runs = await db.scalar(select(func.count()).select_from(AgentRun).where(AgentRun.state == RunState.QUEUED))
    oldest_queued_at = await db.scalar(select(func.min(AgentRun.create_time)).where(AgentRun.state == RunState.QUEUED))
    expired_running_runs = await db.scalar(
        select(func.count()).select_from(AgentRun).where(AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)), AgentRun.lease_expires_at <= now),
    )
    oldest_queued_seconds = None
    if oldest_queued_at is not None:
        oldest_queued_seconds = max(0, int((now - shanghai_datetime(oldest_queued_at, naive=True)).total_seconds()))
    metrics = await _worker_metrics(db, now)
    return {
        "worker_available": bool(active_workers),
        "active_workers": active_workers,
        "latest_heartbeat_at": shanghai_datetime(latest_heartbeat_at),
        "queued_runs": queued_runs,
        "oldest_queued_seconds": oldest_queued_seconds,
        "expired_running_runs": expired_running_runs,
        **metrics,
    }


async def _worker_metrics(db: AsyncSession, end: datetime) -> dict:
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
    run_count, failed_count = (await db.execute(select(func.count(), func.coalesce(func.sum(terminal.c.failed), 0)).select_from(terminal))).one()
    tool_end_types = (RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED)
    earlier = aliased(AgentRunEvent)
    earlier_end = (
        select(earlier.id)
        .where(
            earlier.run_id == event.run_id,
            earlier.tool_call_id == event.tool_call_id,
            earlier.event_type.in_(tool_end_types),
            earlier.sequence < event.sequence,
        )
        .correlate(event)
        .exists()
    )
    ends = (
        select(event.run_id, event.tool_call_id, event.sequence, event.create_time.label("finished_at"))
        .where(
            event.event_type.in_(tool_end_types),
            event.tool_call_id.is_not(None),
            event.create_time >= start,
            event.create_time < end,
            ~earlier_end,
        )
        .subquery()
    )
    beginning = aliased(AgentRunEvent)
    tool_start = (
        select(beginning.create_time)
        .where(
            beginning.run_id == ends.c.run_id,
            beginning.tool_call_id == ends.c.tool_call_id,
            beginning.event_type == RunEventType.TOOL_STARTED,
            beginning.sequence < ends.c.sequence,
            beginning.create_time <= ends.c.finished_at,
        )
        .order_by(beginning.sequence)
        .limit(1)
        .correlate(ends)
        .scalar_subquery()
    )
    calls = select(ends.c.finished_at, tool_start.label("started_at")).subquery()
    dialect = db.get_bind().dialect.name
    if dialect == "sqlite":
        elapsed_ms = func.round((func.julianday(calls.c.finished_at) - func.julianday(calls.c.started_at)) * 86400000)
    elif dialect == "mysql":
        elapsed_ms = func.timestampdiff(literal_column("MICROSECOND"), calls.c.started_at, calls.c.finished_at) / 1000
    else:
        elapsed_ms = extract("epoch", calls.c.finished_at - calls.c.started_at) * 1000
    tool_count, average = (await db.execute(select(func.count(calls.c.started_at), func.avg(elapsed_ms)).select_from(calls))).one()
    return {
        "window_started_at": shanghai_datetime(start),
        "window_ended_at": shanghai_datetime(end),
        "run_failure_rate": failed_count / run_count if run_count else None,
        "run_sample_count": run_count,
        "avg_tool_duration_ms": float(average) if average is not None else None,
        "tool_sample_count": tool_count,
    }


async def watch_run(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    task: asyncio.Task,
    *,
    poll_seconds: float,
    lease_seconds: int,
    stop_event: asyncio.Event | None = None,
) -> None:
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
                        active_ep = await db.scalar(
                            select(ModelEndpoint.id)
                            .join(ProviderConnection, ProviderConnection.id == ModelEndpoint.provider_id)
                            .where(
                                ModelEndpoint.model_id == run.model_id,
                                ModelEndpoint.is_deleted == 0,
                                ModelEndpoint.enabled.is_(True),
                                ProviderConnection.is_deleted == 0,
                                ProviderConnection.status == 1,
                            )
                            .limit(1)
                        )
                        invalid_model = row.model_status != 1 or row.model_deleted != 0 or active_ep is None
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
