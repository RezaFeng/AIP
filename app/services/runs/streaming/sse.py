import json
import time

from ag_ui.encoder import EventEncoder
from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.run import RunEventType, RunState
from app.core.security import utc_now
from app.models.auth import Admin, AuthSession
from app.models.run import AgentRun
from app.schemas.run import RunOut
from app.services.agents.access import can_access_run_agent
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunNotFoundError,
    get_event_seq,
    get_owned_run,
    replay_events,
)
from app.services.runs.streaming.ag_ui import EVENT_ADAPTER, load_projection, replay_live_deltas_into_projection
from app.services.runs.streaming.bus import LiveStreamSubscription, run_stream_key
from app.services.workspace.handoff import can_read_workspace_sources


async def get_authorized_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    try:
        run = await get_owned_run(db, run_id, owner_id)
    except RunNotFoundError:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在") from None
    if not await can_access_run_agent(db, run.agent_id, owner_id) or not await can_read_workspace_sources(db, run):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    return run


async def build_run_stream(
    run_id: str,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    after: int = 0,
    last_event_id: str | None = None,
    stop_at_interrupt: bool = False,
    redis_enabled: bool = False,
) -> StreamingResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    if last_event_id is not None:
        prefix, separator, value = last_event_id.rpartition(":")
        if separator != ":" or prefix != run_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        after = max(after, int(value))
    projection, initial_frames = await load_projection(db, run)
    live_seen: dict[tuple[int, str], int] = {}
    live_tail_id = "0-0"
    if run.state == RunState.RUNNING:
        live_frames, live_seen, live_tail_id = await replay_live_deltas_into_projection(
            projection,
            run.id,
            redis_enabled=redis_enabled,
        )
        initial_frames.extend(live_frames)
    if after > projection.sequence:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    owner_id = actor.id

    async def authorized_run():
        await db.rollback()
        user = await db.get(Admin, owner_id)
        session = await db.get(AuthSession, session_id)
        if (
            user is None
            or user.status != 1
            or user.is_deleted != 0
            or user.token_version != token_version
            or time.time() >= token_expires_at
            or session is None
            or session.admin_id != owner_id
            or session.revoked_at is not None
            or session.expires_at <= utc_now()
        ):
            return None
        current = await get_owned_run(db, run_id, owner_id)
        if await can_access_run_agent(db, current.agent_id, owner_id) and await can_read_workspace_sources(db, current):
            return current
        return None

    async def event_stream():
        encoder = EventEncoder()
        cursor = projection.source_sequence
        pending_frames = initial_frames
        seen_live = dict(live_seen)
        live_deltas: list[dict] = []
        last_activity = last_heartbeat = last_pg_poll_at = time.monotonic()
        last_auth_at = 0.0
        need_pg_sync = True
        current_run = run
        current_run_state = run.state
        async with LiveStreamSubscription({run_stream_key(run_id): live_tail_id}, redis_enabled=redis_enabled) as subscription:
            while not await request.is_disconnected():
                outgoing: list[tuple[str, dict]] = []
                had_activity = False
                if pending_frames:
                    outgoing.extend(("protocol", frame) for frame in pending_frames if frame["sequence"] > after)
                    pending_frames = []

                if live_deltas:
                    deferred: list[dict] = []
                    for entry in live_deltas:
                        anchor = int(entry.get("anchor_seq", -1))
                        if anchor > cursor:
                            need_pg_sync = True
                            deferred.append(entry)
                            continue
                        if anchor < cursor:
                            continue
                        msg_key = entry.get("message_key")
                        chunk_index = int(entry.get("chunk_index", -1))
                        if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
                            continue
                        seen_key = (anchor, msg_key)
                        expected = seen_live.get(seen_key, 0)
                        if chunk_index < expected:
                            continue
                        frames = projection.feed_live_delta(entry)
                        seen_live[seen_key] = chunk_index + 1
                        if frames:
                            had_activity = True
                            outgoing.extend(("protocol", frame) for frame in frames if frame["sequence"] > after)
                    live_deltas = deferred

                if need_pg_sync or time.monotonic() - last_auth_at >= 2.0:
                    checked = await authorized_run()
                    if checked is None:
                        break
                    current_run = checked
                    current_run_state = checked.state
                    last_auth_at = time.monotonic()
                    if not need_pg_sync:
                        await db.rollback()

                if need_pg_sync:
                    latest_seq = await get_event_seq(db, run_id)
                    while True:
                        events = await replay_events(db, run_id, owner_id, after=cursor)
                        if events:
                            had_activity = True
                        for event in events:
                            cursor = event.sequence
                            if (
                                not projection.open
                                and not stop_at_interrupt
                                and event.event_type == "state"
                                and event.state == RunState.CANCELLED
                                and not (event.details or {}).get("protocol_run_id")
                            ):
                                outgoing.append(("y-point.run-state", RunOut.from_run(current_run, latest_seq).model_dump(mode="json")))
                            if not projection.open and event.event_type == "artifact_published":
                                outgoing.append(
                                    (
                                        "y-point.resource",
                                        {
                                            "version": 1,
                                            "artifactId": event.artifact_id,
                                        },
                                    )
                                )
                            details = event.details or {}
                            skip_chunks = 0
                            if event.event_type in (RunEventType.TEXT_DELTA, RunEventType.REASONING_DELTA):
                                anchor = details.get("anchor_seq")
                                msg_key = details.get("message_key")
                                if isinstance(anchor, int) and isinstance(msg_key, str) and msg_key:
                                    seen_total = seen_live.get((anchor, msg_key), 0)
                                    chunk_start = int(details.get("chunk_start", 0))
                                    skip_chunks = max(0, seen_total - chunk_start)
                            elif event.event_type in (RunEventType.MODEL_STARTED, RunEventType.MODEL_FINISHED):
                                seen_live = {key: val for key, val in seen_live.items() if key[0] >= cursor}
                            outgoing.extend(("protocol", frame) for frame in projection.feed(event, skip_chunks=skip_chunks) if frame["sequence"] > after)
                        if len(events) < 100:
                            break
                    if live_deltas:
                        remaining: list[dict] = []
                        for entry in live_deltas:
                            anchor = int(entry.get("anchor_seq", -1))
                            if anchor > cursor:
                                remaining.append(entry)
                                continue
                            if anchor < cursor:
                                continue
                            msg_key = entry.get("message_key")
                            chunk_index = int(entry.get("chunk_index", -1))
                            if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
                                continue
                            seen_key = (anchor, msg_key)
                            expected = seen_live.get(seen_key, 0)
                            if chunk_index < expected:
                                continue
                            frames = projection.feed_live_delta(entry)
                            seen_live[seen_key] = chunk_index + 1
                            if frames:
                                had_activity = True
                                outgoing.extend(("protocol", frame) for frame in frames if frame["sequence"] > after)
                        live_deltas = remaining
                    need_pg_sync = False
                    last_pg_poll_at = time.monotonic()

                for name, data in outgoing:
                    if await request.is_disconnected():
                        return
                    if time.monotonic() - last_auth_at >= 2.0:
                        checked = await authorized_run()
                        if checked is None:
                            return
                        current_run = checked
                        current_run_state = checked.state
                        last_auth_at = time.monotonic()
                        await db.rollback()
                    if name == "protocol":
                        yield f"id: {run_id}:{data['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(data["event"]))
                        if stop_at_interrupt and data["event"]["type"] in ("RUN_FINISHED", "RUN_ERROR"):
                            return
                    else:
                        yield f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

                if current_run_state in TERMINAL_STATES:
                    latest_seq = await get_event_seq(db, run_id)
                    if cursor >= latest_seq:
                        break
                    need_pg_sync = True

                now = time.monotonic()
                if had_activity:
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
                for _, payload in stream_items:
                    if payload.get("kind") == "delta":
                        live_deltas.append(payload)
                    else:
                        need_pg_sync = True
        await db.rollback()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
