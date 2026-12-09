from dataclasses import dataclass, field
import json
import time

from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.run import RunEventType, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.core.security import utc_now
from app.models.artifact import Artifact
from app.models.auth import Admin, AuthSession
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch, WorkspaceThread, WorkspaceThreadEvent
from app.schemas.run import RunOut
from app.services.agents.access import can_access_run_agent
from app.services.runs.events import replay_events
from app.services.runs.streaming.ag_ui import RunProjection, load_projection, replay_live_deltas_into_projection
from app.services.runs.streaming.bus import LiveStreamSubscription, publish_channel, publish_stream_entry, run_stream_key
from app.services.runs.lifecycle import TERMINAL_STATES, RunConflictError, get_event_seq
from app.services.workspace.handoff import can_read_workspace_sources


def workspace_thread_channel(thread_id: str) -> str:
    return f"yp:ws:events:{thread_id}"


def workspace_stream_key(thread_id: str) -> str:
    return f"yp:ws:stream:{thread_id}"


async def notify_workspace_event(thread_id: str, sequence: int | None = None, *, redis_enabled: bool = False) -> None:
    await publish_stream_entry(
        workspace_stream_key(thread_id),
        {"kind": "ws", "sequence": int(sequence or 0)},
        redis_enabled=redis_enabled,
    )
    await publish_channel(workspace_thread_channel(thread_id), sequence, redis_enabled=redis_enabled)


@dataclass(slots=True)
class _TrackedRun:
    run_id: str
    after: int
    source_cursor: int
    projection: RunProjection
    pending_frames: list[dict]
    live_seen: dict[tuple[int, str], int] = field(default_factory=dict)
    last_state: str | None = None
    terminal_drained: bool = False


async def allocate_workspace_event_seq(db: AsyncSession, thread_id: str) -> int:
    dialect = db.get_bind().dialect.name
    if dialect == "mysql":
        current = await db.scalar(
            select(WorkspaceThread.event_seq).where(WorkspaceThread.id == thread_id).with_for_update(),
        )
        if current is None:
            raise RunConflictError("工作区主对话不存在")
        next_seq = int(current) + 1
        await db.execute(
            update(WorkspaceThread)
            .where(WorkspaceThread.id == thread_id)
            .values(event_seq=next_seq)
            .execution_options(synchronize_session=False),
        )
        return next_seq
    next_seq = await db.scalar(
        update(WorkspaceThread)
        .where(WorkspaceThread.id == thread_id)
        .values(event_seq=WorkspaceThread.event_seq + 1)
        .returning(WorkspaceThread.event_seq)
        .execution_options(synchronize_session=False),
    )
    if next_seq is None:
        raise RunConflictError("工作区主对话不存在")
    return int(next_seq)


async def record_workspace_event(
    db: AsyncSession,
    thread_id: str,
    event_type: str,
    *,
    turn: int | None = None,
    payload: dict | None = None,
) -> int:
    seq = await allocate_workspace_event_seq(db, thread_id)
    db.add(
        WorkspaceThreadEvent(
            thread_id=thread_id,
            sequence=seq,
            turn=turn,
            event_type=event_type,
            payload=payload,
        ),
    )
    await db.flush()
    return seq


def parse_run_cursors(raw: str | None) -> dict[str, int]:
    if raw is None or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError):
        raise CustomException(status_code=400, custom_code=10006, detail="无效的运行游标") from None
    if not isinstance(parsed, dict) or len(parsed) > 32:
        raise CustomException(status_code=400, custom_code=10006, detail="无效的运行游标")
    cursors: dict[str, int] = {}
    for run_id, seq in parsed.items():
        if not isinstance(run_id, str) or not 1 <= len(run_id) <= 64 or type(seq) is not int or seq < 0:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的运行游标")
        cursors[run_id] = seq
    return cursors


def _run_payload(run: AgentRun, event_seq: int) -> dict:
    return RunOut.from_run(run, event_seq).model_dump(mode="json")


async def _load_thread_run(db: AsyncSession, thread_id: str, owner_id: int, run_id: str) -> AgentRun | None:
    children = select(AgentSession.id).where(
        AgentSession.workspace_thread_id == thread_id,
        AgentSession.owner_id == owner_id,
        AgentSession.is_deleted == 0,
    )
    fallback = select(WorkspaceDispatch.fallback_run_id).where(
        WorkspaceDispatch.thread_id == thread_id,
        WorkspaceDispatch.fallback_run_id.is_not(None),
    )
    return await db.scalar(
        select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.owner_id == owner_id,
            AgentRun.is_deleted == 0,
            (AgentRun.session_id.in_(children)) | (AgentRun.id.in_(fallback)),
        ),
    )


async def build_workspace_stream(
    thread_id: str,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    after: int = 0,
    last_event_id: str | None = None,
    raw_run_cursors: str | None = None,
    redis_enabled: bool = False,
) -> StreamingResponse:
    thread = await db.get(WorkspaceThread, thread_id)
    if thread is None or thread.owner_id != actor.id or thread.is_deleted:
        raise CustomException(status_code=404, custom_code=10002, detail="主对话不存在")
    if last_event_id is not None:
        prefix, separator, value = last_event_id.rpartition(":")
        if separator != ":" or prefix != thread_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        after = max(after, int(value))
    if after > int(thread.event_seq or 0):
        raise CustomException(status_code=400, custom_code=10006, detail="工作区事件游标超过当前事件数")
    run_cursors = parse_run_cursors(raw_run_cursors)

    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    owner_id = actor.id

    async def authorized_thread() -> WorkspaceThread | None:
        await db.rollback()
        user = await db.get(Admin, owner_id)
        auth_session = await db.get(AuthSession, session_id)
        if (
            user is None
            or user.status != 1
            or user.is_deleted != 0
            or user.token_version != token_version
            or time.time() >= token_expires_at
            or auth_session is None
            or auth_session.admin_id != owner_id
            or auth_session.revoked_at is not None
            or auth_session.expires_at <= utc_now()
        ):
            return None
        current = await db.get(WorkspaceThread, thread_id)
        if current is None or current.owner_id != owner_id or current.is_deleted:
            return None
        return current

    async def is_run_drained(run: AgentRun, source_cursor: int) -> bool:
        if run.state not in TERMINAL_STATES:
            return False
        latest_seq = await get_event_seq(db, run.id)
        return source_cursor >= latest_seq

    async def event_stream():
        ws_cursor = after
        tracked: dict[str, _TrackedRun] = {}
        stream_to_run: dict[str, str] = {}
        denied_ids: set[str] = set()
        referenced_run_ids: set[str] = set(run_cursors.keys())
        live_deltas: list[tuple[str, dict]] = []
        last_activity = last_heartbeat = last_pg_poll_at = time.monotonic()
        last_auth_at = 0.0
        need_pg_sync = True
        current_thread_event_seq = int(thread.event_seq or 0)
        active_runs: list[AgentRun] = []
        pending_coordination = False

        async with LiveStreamSubscription({workspace_stream_key(thread_id): "0-0"}, redis_enabled=redis_enabled) as subscription:
            while not await request.is_disconnected():
                outgoing: list[tuple[str, str | None, dict]] = []
                had_run_activity = False
                ws_events: list[WorkspaceThreadEvent] = []

                if live_deltas:
                    deferred: list[tuple[str, dict]] = []
                    for rid, payload in live_deltas:
                        entry = tracked.get(rid)
                        if entry is None:
                            need_pg_sync = True
                            continue
                        anchor = int(payload.get("anchor_seq", -1))
                        if anchor > entry.source_cursor:
                            need_pg_sync = True
                            deferred.append((rid, payload))
                            continue
                        if anchor < entry.source_cursor:
                            continue
                        msg_key = payload.get("message_key")
                        chunk_index = int(payload.get("chunk_index", -1))
                        if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
                            continue
                        seen_key = (anchor, msg_key)
                        expected = entry.live_seen.get(seen_key, 0)
                        if chunk_index < expected:
                            continue
                        frames = entry.projection.feed_live_delta(payload)
                        entry.live_seen[seen_key] = chunk_index + 1
                        for frame in frames:
                            if frame["sequence"] > entry.after:
                                outgoing.append(
                                    (
                                        "workspace.run_frame",
                                        None,
                                        {
                                            "run_id": rid,
                                            "sequence": frame["sequence"],
                                            "event": frame["event"],
                                        },
                                    ),
                                )
                                entry.after = frame["sequence"]
                                had_run_activity = True
                    live_deltas = deferred

                if need_pg_sync or time.monotonic() - last_auth_at >= 2.0:
                    checked_thread = await authorized_thread()
                    if checked_thread is None:
                        break
                    current_thread_event_seq = int(checked_thread.event_seq or 0)
                    last_auth_at = time.monotonic()
                    if not need_pg_sync:
                        await db.rollback()

                if need_pg_sync:
                    ws_events = list(
                        (
                            await db.scalars(
                                select(WorkspaceThreadEvent)
                                .where(WorkspaceThreadEvent.thread_id == thread_id, WorkspaceThreadEvent.sequence > ws_cursor)
                                .order_by(WorkspaceThreadEvent.sequence),
                            )
                        ).all()
                    )
                    for ev in ws_events:
                        ws_cursor = ev.sequence
                        payload = ev.payload or {}
                        if isinstance(payload.get("run_id"), str):
                            referenced_run_ids.add(payload["run_id"])
                        for item_id in payload.get("run_ids") or ():
                            if isinstance(item_id, str):
                                referenced_run_ids.add(item_id)
                        outgoing.append(
                            (
                                "workspace.event",
                                f"{thread_id}:{ev.sequence}",
                                {
                                    "id": ev.id,
                                    "thread_id": ev.thread_id,
                                    "sequence": ev.sequence,
                                    "turn": ev.turn,
                                    "event_type": ev.event_type,
                                    "payload": ev.payload,
                                    "create_time": ev.create_time.isoformat() if ev.create_time else None,
                                },
                            ),
                        )

                    children = select(AgentSession.id).where(
                        AgentSession.workspace_thread_id == thread_id,
                        AgentSession.owner_id == owner_id,
                        AgentSession.is_deleted == 0,
                    )
                    fallback = select(WorkspaceDispatch.fallback_run_id).where(
                        WorkspaceDispatch.thread_id == thread_id,
                        WorkspaceDispatch.fallback_run_id.is_not(None),
                    )
                    active_runs = list(
                        (
                            await db.scalars(
                                select(AgentRun).where(
                                    AgentRun.owner_id == owner_id,
                                    AgentRun.is_deleted == 0,
                                    AgentRun.state.not_in(TERMINAL_STATES),
                                    (AgentRun.session_id.in_(children)) | (AgentRun.id.in_(fallback)),
                                ),
                            )
                        ).all()
                    )
                    pending_coordination = (
                        await db.scalar(
                            select(WorkspaceDispatch.turn)
                            .where(
                                WorkspaceDispatch.thread_id == thread_id,
                                WorkspaceDispatch.coordination == WorkspaceCoordination.PENDING,
                            )
                            .limit(1),
                        )
                    ) is not None

                    candidate_ids = ({run.id for run in active_runs} | referenced_run_ids) - denied_ids - tracked.keys()
                    for rid in sorted(candidate_ids):
                        run = await _load_thread_run(db, thread_id, owner_id, rid)
                        if run is None:
                            denied_ids.add(rid)
                            continue
                        if not await can_access_run_agent(db, run.agent_id, owner_id) or not await can_read_workspace_sources(db, run):
                            denied_ids.add(rid)
                            outgoing.append(("workspace.run_denied", None, {"run_id": rid}))
                            continue
                        projection, initial_frames = await load_projection(db, run)
                        live_seen: dict[tuple[int, str], int] = {}
                        tail_id = "0-0"
                        if run.state == RunState.RUNNING:
                            live_frames, live_seen, tail_id = await replay_live_deltas_into_projection(
                                projection,
                                rid,
                                redis_enabled=redis_enabled,
                            )
                            initial_frames.extend(live_frames)
                        init_after = run_cursors.get(rid, 0)
                        init_state = None if (rid not in run_cursors or run.state not in TERMINAL_STATES) else run.state
                        tracked[rid] = _TrackedRun(
                            run_id=rid,
                            after=init_after,
                            source_cursor=projection.source_sequence,
                            projection=projection,
                            pending_frames=initial_frames,
                            live_seen=live_seen,
                            last_state=init_state,
                        )
                        skey = run_stream_key(rid)
                        stream_to_run[skey] = rid
                        await subscription.add_stream(skey, last_id=tail_id)

                    for rid, entry in list(tracked.items()):
                        run = await db.get(AgentRun, rid)
                        if (
                            run is None
                            or run.owner_id != owner_id
                            or run.is_deleted
                            or not await can_access_run_agent(db, run.agent_id, owner_id)
                            or not await can_read_workspace_sources(db, run)
                        ):
                            tracked.pop(rid, None)
                            skey = run_stream_key(rid)
                            stream_to_run.pop(skey, None)
                            subscription.remove_stream(skey)
                            denied_ids.add(rid)
                            outgoing.append(("workspace.run_denied", None, {"run_id": rid}))
                            had_run_activity = True
                            continue

                        latest_run_seq = await get_event_seq(db, rid)
                        for frame in entry.pending_frames:
                            if frame["sequence"] > entry.after:
                                outgoing.append(
                                    (
                                        "workspace.run_frame",
                                        None,
                                        {
                                            "run_id": rid,
                                            "sequence": frame["sequence"],
                                            "event": frame["event"],
                                        },
                                    ),
                                )
                                entry.after = frame["sequence"]
                                had_run_activity = True
                        entry.pending_frames = []

                        while True:
                            run_events = await replay_events(db, rid, owner_id, after=entry.source_cursor)
                            if run_events:
                                had_run_activity = True
                            for ev in run_events:
                                entry.source_cursor = ev.sequence
                                if (
                                    not entry.projection.open
                                    and ev.event_type == "state"
                                    and ev.state == RunState.CANCELLED
                                    and not (ev.details or {}).get("protocol_run_id")
                                ):
                                    outgoing.append(("workspace.run_state", None, {"run_id": rid, "run": _run_payload(run, latest_run_seq)}))
                                    entry.last_state = run.state
                                if not entry.projection.open and ev.event_type == "artifact_published":
                                    outgoing.append(
                                        (
                                            "workspace.run_resource",
                                            None,
                                            {"run_id": rid, "version": 1, "artifactId": ev.artifact_id},
                                        ),
                                    )
                                details = ev.details or {}
                                skip_chunks = 0
                                if ev.event_type in (RunEventType.TEXT_DELTA, RunEventType.REASONING_DELTA):
                                    anchor = details.get("anchor_seq")
                                    msg_key = details.get("message_key")
                                    if isinstance(anchor, int) and isinstance(msg_key, str) and msg_key:
                                        seen_total = entry.live_seen.get((anchor, msg_key), 0)
                                        chunk_start = int(details.get("chunk_start", 0))
                                        skip_chunks = max(0, seen_total - chunk_start)
                                elif ev.event_type in (RunEventType.MODEL_STARTED, RunEventType.MODEL_FINISHED):
                                    entry.live_seen = {key: val for key, val in entry.live_seen.items() if key[0] >= entry.source_cursor}
                                for frame in entry.projection.feed(ev, skip_chunks=skip_chunks):
                                    if frame["sequence"] > entry.after:
                                        outgoing.append(
                                            (
                                                "workspace.run_frame",
                                                None,
                                                {
                                                    "run_id": rid,
                                                    "sequence": frame["sequence"],
                                                    "event": frame["event"],
                                                },
                                            ),
                                        )
                                        entry.after = frame["sequence"]
                            if len(run_events) < 100:
                                break
                        if run.state != entry.last_state:
                            entry.last_state = run.state
                            outgoing.append(("workspace.run_state", None, {"run_id": rid, "run": _run_payload(run, latest_run_seq)}))
                            had_run_activity = True
                        entry.terminal_drained = await is_run_drained(run, entry.source_cursor)
                        if entry.terminal_drained:
                            skey = run_stream_key(rid)
                            stream_to_run.pop(skey, None)
                            subscription.remove_stream(skey)

                    if live_deltas:
                        remaining: list[tuple[str, dict]] = []
                        for rid, payload in live_deltas:
                            entry = tracked.get(rid)
                            if entry is None:
                                continue
                            anchor = int(payload.get("anchor_seq", -1))
                            if anchor > entry.source_cursor:
                                remaining.append((rid, payload))
                                continue
                            if anchor < entry.source_cursor:
                                continue
                            msg_key = payload.get("message_key")
                            chunk_index = int(payload.get("chunk_index", -1))
                            if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
                                continue
                            seen_key = (anchor, msg_key)
                            expected = entry.live_seen.get(seen_key, 0)
                            if chunk_index < expected:
                                continue
                            frames = entry.projection.feed_live_delta(payload)
                            entry.live_seen[seen_key] = chunk_index + 1
                            for frame in frames:
                                if frame["sequence"] > entry.after:
                                    outgoing.append(
                                        (
                                            "workspace.run_frame",
                                            None,
                                            {
                                                "run_id": rid,
                                                "sequence": frame["sequence"],
                                                "event": frame["event"],
                                            },
                                        ),
                                    )
                                    entry.after = frame["sequence"]
                                    had_run_activity = True
                        live_deltas = remaining

                    need_pg_sync = False
                    last_pg_poll_at = time.monotonic()

                for event_name, event_id, data in outgoing:
                    if await request.is_disconnected():
                        return
                    if time.monotonic() - last_auth_at >= 2.0:
                        checked_thread = await authorized_thread()
                        if checked_thread is None:
                            return
                        current_thread_event_seq = int(checked_thread.event_seq or 0)
                        last_auth_at = time.monotonic()
                        await db.rollback()
                    prefix = f"id: {event_id}\n" if event_id is not None else ""
                    yield f"{prefix}event: {event_name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

                if not active_runs and not pending_coordination and all(entry.terminal_drained for entry in tracked.values()):
                    if outgoing or time.monotonic() - last_auth_at >= 2.0:
                        refreshed_thread = await authorized_thread()
                        if refreshed_thread is None:
                            return
                        current_thread_event_seq = int(refreshed_thread.event_seq or 0)
                        last_auth_at = time.monotonic()
                    if ws_cursor >= current_thread_event_seq:
                        yield f"event: workspace.idle\ndata: {json.dumps({'event_seq': ws_cursor})}\n\n"
                        return

                now = time.monotonic()
                if ws_events or had_run_activity:
                    last_activity = now
                elif now - last_heartbeat >= 10:
                    last_heartbeat = now
                    yield ": heartbeat\n\n"
                if now - last_activity >= 60:
                    break
                await db.rollback()
                if need_pg_sync:
                    continue
                remaining_heartbeat = max(0.05, 10.0 - (now - last_heartbeat))
                remaining_idle = max(0.05, 60.0 - (now - last_activity))
                stream_items = await subscription.read(timeout=min(1.0, remaining_heartbeat, remaining_idle))
                if not stream_items:
                    if time.monotonic() - last_pg_poll_at >= 2.0:
                        need_pg_sync = True
                    continue
                for skey, payload in stream_items:
                    if payload.get("kind") == "delta" and skey in stream_to_run:
                        live_deltas.append((stream_to_run[skey], payload))
                    else:
                        need_pg_sync = True
        await db.rollback()

    response = StreamingResponse(event_stream(), media_type="text/event-stream")
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Accel-Buffering"] = "no"
    return response
