from dataclasses import dataclass, field
import json
import time

from ag_ui.encoder import EventEncoder
from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.security import utc_now
from app.models.auth import Admin, AuthSession
from app.models.run import AgentRun, RunInterrupt
from app.schemas.run import RunOut
from app.services.agents.access import can_access_run_agent
from app.services.runs.events import replay_events
from app.services.runs.hooks import iter_run_access_guards
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunNotFoundError,
    get_event_seq,
    get_event_seqs,
    get_owned_run,
    list_child_runs,
)
from app.services.runs.streaming.ag_ui import EVENT_ADAPTER, RunProjection, load_projection, replay_live_deltas_into_projection
from app.services.runs.streaming.bus import LiveStreamSubscription, run_stream_key


async def can_read_run(db: AsyncSession, run: AgentRun, actor_id: int) -> bool:
    if not await can_access_run_agent(db, run.agent_id, actor_id):
        return False
    for guard in iter_run_access_guards():
        if not await guard(db, run, actor_id):
            return False
    return True


async def get_authorized_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    try:
        run = await get_owned_run(db, run_id, owner_id)
    except RunNotFoundError:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在") from None
    if not await can_read_run(db, run, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    return run


async def verify_auth_session(
    db: AsyncSession,
    *,
    owner_id: int,
    session_id: str,
    token_version: int,
    token_expires_at: float,
) -> bool:
    user = await db.get(Admin, owner_id)
    auth_session = await db.get(AuthSession, session_id)
    return not (
        user is None
        or user.status != 1
        or user.is_deleted != 0
        or user.token_version != token_version
        or time.time() >= token_expires_at
        or auth_session is None
        or auth_session.admin_id != owner_id
        or auth_session.revoked_at is not None
        or auth_session.expires_at <= utc_now()
    )


@dataclass(slots=True)
class RunStreamTracker:
    run_id: str
    after: int
    source_cursor: int
    projection: RunProjection
    pending_frames: list[dict]
    live_seen: dict[tuple[int, str], int] = field(default_factory=dict)
    last_state: str | None = None
    last_interrupt_kind: str | None = None
    terminal_drained: bool = False


async def init_run_tracker(
    db: AsyncSession,
    run: AgentRun,
    *,
    after: int = 0,
    init_state: str | None = None,
    redis_enabled: bool = False,
) -> tuple[RunStreamTracker, str]:
    projection, initial_frames = await load_projection(db, run)
    live_seen: dict[tuple[int, str], int] = {}
    tail_id = "0-0"
    if run.state == RunState.RUNNING:
        live_frames, live_seen, tail_id = await replay_live_deltas_into_projection(
            projection,
            run.id,
            redis_enabled=redis_enabled,
        )
        initial_frames.extend(live_frames)
    tracker = RunStreamTracker(
        run_id=run.id,
        after=after,
        source_cursor=projection.source_sequence,
        projection=projection,
        pending_frames=initial_frames,
        live_seen=live_seen,
        last_state=init_state,
    )
    return tracker, tail_id


def drain_tracker_live_deltas(
    tracker: RunStreamTracker,
    deltas: list[dict],
) -> tuple[list[dict], list[dict], bool]:
    """将 anchor_seq 匹配的实时 delta 喂入 RunProjection，返回 (deferred, emitted_frames, need_pg_sync)。"""
    deferred: list[dict] = []
    emitted: list[dict] = []
    need_pg_sync = False
    for entry in deltas:
        anchor = int(entry.get("anchor_seq", -1))
        if anchor > tracker.source_cursor:
            need_pg_sync = True
            deferred.append(entry)
            continue
        if anchor < tracker.source_cursor:
            continue
        msg_key = entry.get("message_key")
        chunk_index = int(entry.get("chunk_index", -1))
        if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
            continue
        seen_key = (anchor, msg_key)
        expected = tracker.live_seen.get(seen_key, 0)
        if chunk_index < expected:
            continue
        frames = tracker.projection.feed_live_delta(entry)
        tracker.live_seen[seen_key] = chunk_index + 1
        for frame in frames:
            if frame["sequence"] > tracker.after:
                emitted.append(frame)
                tracker.after = frame["sequence"]
    return deferred, emitted, need_pg_sync


async def sync_tracker_pg_events(
    db: AsyncSession,
    tracker: RunStreamTracker,
    run: AgentRun,
    owner_id: int,
    *,
    latest_seq: int | None = None,
    stop_at_interrupt: bool = False,
) -> tuple[list[tuple[str, dict]], bool]:
    """从 PG 重放游标之后的 Run 事件并按 live_seen 零重复去重，返回 (items, had_activity)。"""
    items: list[tuple[str, dict]] = []
    had_activity = False
    resolved_seq = latest_seq if latest_seq is not None else await get_event_seq(db, tracker.run_id)
    if tracker.pending_frames:
        for frame in tracker.pending_frames:
            if frame["sequence"] > tracker.after:
                items.append(("protocol", frame))
                tracker.after = frame["sequence"]
                had_activity = True
        tracker.pending_frames = []

    if resolved_seq > tracker.source_cursor:
        while True:
            events = await replay_events(db, tracker.run_id, owner_id, after=tracker.source_cursor)
            if events:
                had_activity = True
            for event in events:
                tracker.source_cursor = event.sequence
                if (
                    not tracker.projection.open
                    and not stop_at_interrupt
                    and event.event_type == "state"
                    and event.state == RunState.CANCELLED
                    and not (event.details or {}).get("protocol_run_id")
                ):
                    items.append(("run_state", RunOut.from_run(run, resolved_seq).model_dump(mode="json")))
                    tracker.last_state = run.state
                if not tracker.projection.open and event.event_type == "artifact_published":
                    items.append(("resource", {"version": 1, "artifactId": event.artifact_id}))
                details = event.details or {}
                skip_chunks = 0
                if event.event_type in (RunEventType.TEXT_DELTA, RunEventType.REASONING_DELTA):
                    anchor = details.get("anchor_seq")
                    msg_key = details.get("message_key")
                    if isinstance(anchor, int) and isinstance(msg_key, str) and msg_key:
                        seen_total = tracker.live_seen.get((anchor, msg_key), 0)
                        chunk_start = int(details.get("chunk_start", 0))
                        skip_chunks = max(0, seen_total - chunk_start)
                elif event.event_type in (RunEventType.MODEL_STARTED, RunEventType.MODEL_FINISHED):
                    tracker.live_seen = {key: val for key, val in tracker.live_seen.items() if key[0] >= tracker.source_cursor}
                for frame in tracker.projection.feed(event, skip_chunks=skip_chunks):
                    if frame["sequence"] > tracker.after:
                        items.append(("protocol", frame))
                        tracker.after = frame["sequence"]
            if len(events) < 100:
                break
    if run.state in TERMINAL_STATES:
        latest_after = await get_event_seq(db, tracker.run_id)
        tracker.terminal_drained = tracker.source_cursor >= latest_after
    return items, had_activity


def _is_delegation_interrupt_finish(event: dict) -> bool:
    if event.get("type") != "RUN_FINISHED":
        return False
    outcome = event.get("outcome")
    if not isinstance(outcome, dict) or outcome.get("type") != "interrupt":
        return False
    interrupts = outcome.get("interrupts")
    if not isinstance(interrupts, list) or not interrupts:
        return False
    return all(isinstance(item, dict) and item.get("reason") == InterruptKind.DELEGATION for item in interrupts)


async def _pending_interrupt_kinds(db: AsyncSession, run_ids: list[str]) -> dict[str, str]:
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.id.desc())
        )
    ).all()
    kinds: dict[str, str] = {}
    for rid, kind in rows:
        kinds.setdefault(rid, kind)
    return kinds


async def build_run_stream(
    run_id: str,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    after: int = 0,
    last_event_id: str | None = None,
    stop_at_interrupt: bool = False,
    include_children: bool = False,
    redis_enabled: bool = False,
) -> StreamingResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    if last_event_id is not None:
        prefix, separator, value = last_event_id.rpartition(":")
        if separator != ":" or prefix != run_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        after = max(after, int(value))
    tracker, live_tail_id = await init_run_tracker(db, run, after=after, redis_enabled=redis_enabled)
    if after > tracker.projection.sequence:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    owner_id = actor.id
    multiplex_children = include_children and run.parent_run_id is None

    async def authorized_run() -> AgentRun | None:
        await db.rollback()
        if not await verify_auth_session(
            db,
            owner_id=owner_id,
            session_id=session_id,
            token_version=token_version,
            token_expires_at=token_expires_at,
        ):
            return None
        current = await get_owned_run(db, run_id, owner_id)
        return current if await can_read_run(db, current, owner_id) else None

    async def event_stream():
        encoder = EventEncoder()
        live_deltas: list[dict] = []
        child_trackers: dict[str, RunStreamTracker] = {}
        child_live_deltas: dict[str, list[dict]] = {}
        completed_child_ids: set[str] = set()
        last_activity = last_heartbeat = last_pg_poll_at = time.monotonic()
        last_auth_at = 0.0
        need_pg_sync = True
        current_run = run
        current_state = run.state
        main_key = run_stream_key(run_id)
        try:
            async with LiveStreamSubscription({main_key: live_tail_id}, redis_enabled=redis_enabled) as subscription:
                while not await request.is_disconnected():
                    outgoing: list[tuple[str, dict]] = []
                    had_activity = False

                    if live_deltas:
                        live_deltas, emitted, delta_needs_sync = drain_tracker_live_deltas(tracker, live_deltas)
                        if emitted:
                            outgoing.extend(("protocol", frame) for frame in emitted)
                            had_activity = True
                        need_pg_sync = need_pg_sync or delta_needs_sync

                    if child_live_deltas:
                        for cid in list(child_live_deltas):
                            ctracker = child_trackers.get(cid)
                            if ctracker is None:
                                child_live_deltas.pop(cid, None)
                                continue
                            remaining, emitted, c_needs_sync = drain_tracker_live_deltas(ctracker, child_live_deltas[cid])
                            if remaining:
                                child_live_deltas[cid] = remaining
                            else:
                                child_live_deltas.pop(cid, None)
                            if emitted:
                                outgoing.extend(
                                    (
                                        "y-point.subagent-frame",
                                        {"runId": cid, "sequence": frame["sequence"], "event": frame["event"]},
                                    )
                                    for frame in emitted
                                )
                                had_activity = True
                            need_pg_sync = need_pg_sync or c_needs_sync

                    if need_pg_sync or time.monotonic() - last_auth_at >= 2.0:
                        checked = await authorized_run()
                        if checked is None:
                            break
                        current_run = checked
                        current_state = checked.state
                        last_auth_at = time.monotonic()
                        if not need_pg_sync:
                            await db.rollback()

                    if need_pg_sync:
                        child_runs: list[AgentRun] = []
                        if multiplex_children:
                            child_runs = await list_child_runs(db, run_id, owner_id)
                        all_seq_ids = [run_id, *(child.id for child in child_runs if child.id not in completed_child_ids)]
                        seqs = await get_event_seqs(db, all_seq_ids)
                        interrupted_child_ids = [
                            child.id
                            for child in child_runs
                            if child.state == RunState.INTERRUPTED and child.id not in completed_child_ids
                        ]
                        interrupt_kinds = await _pending_interrupt_kinds(db, interrupted_child_ids)

                        pg_items, pg_activity = await sync_tracker_pg_events(
                            db,
                            tracker,
                            current_run,
                            owner_id,
                            latest_seq=seqs.get(run_id, 0),
                            stop_at_interrupt=stop_at_interrupt,
                        )
                        had_activity = had_activity or pg_activity
                        for kind, payload in pg_items:
                            if kind == "protocol":
                                outgoing.append(("protocol", payload))
                            elif kind == "run_state":
                                outgoing.append(("y-point.run-state", payload))
                            elif kind == "resource":
                                outgoing.append(("y-point.resource", payload))
                        if live_deltas:
                            live_deltas, emitted, _ = drain_tracker_live_deltas(tracker, live_deltas)
                            if emitted:
                                outgoing.extend(("protocol", frame) for frame in emitted)
                                had_activity = True

                        if multiplex_children and child_runs:
                            for child in child_runs:
                                cid = child.id
                                if cid in completed_child_ids:
                                    continue
                                if not await can_access_run_agent(db, child.agent_id, owner_id):
                                    child_trackers.pop(cid, None)
                                    child_live_deltas.pop(cid, None)
                                    subscription.remove_stream(run_stream_key(cid))
                                    completed_child_ids.add(cid)
                                    continue
                                ctracker = child_trackers.get(cid)
                                if ctracker is None:
                                    ctracker, c_tail = await init_run_tracker(db, child, after=0, redis_enabled=redis_enabled)
                                    child_trackers[cid] = ctracker
                                    if child.state not in TERMINAL_STATES:
                                        await subscription.add_stream(run_stream_key(cid), last_id=c_tail)
                                c_kind = interrupt_kinds.get(cid)
                                if ctracker.last_state != child.state or ctracker.last_interrupt_kind != c_kind:
                                    outgoing.append(
                                        (
                                            "y-point.subagent-state",
                                            RunOut.from_run(child, seqs.get(cid, 0), interrupt_kind=c_kind).model_dump(mode="json"),
                                        )
                                    )
                                    ctracker.last_state = child.state
                                    ctracker.last_interrupt_kind = c_kind
                                    had_activity = True
                                c_items, c_activity = await sync_tracker_pg_events(
                                    db,
                                    ctracker,
                                    child,
                                    owner_id,
                                    latest_seq=seqs.get(cid, 0),
                                    stop_at_interrupt=False,
                                )
                                had_activity = had_activity or c_activity
                                for kind, payload in c_items:
                                    if kind == "protocol":
                                        outgoing.append(
                                            (
                                                "y-point.subagent-frame",
                                                {"runId": cid, "sequence": payload["sequence"], "event": payload["event"]},
                                            )
                                        )
                                    elif kind == "resource":
                                        outgoing.append(
                                            (
                                                "y-point.subagent-resource",
                                                {"runId": cid, **payload},
                                            )
                                        )
                                if child.state in TERMINAL_STATES and ctracker.terminal_drained:
                                    child_trackers.pop(cid, None)
                                    child_live_deltas.pop(cid, None)
                                    subscription.remove_stream(run_stream_key(cid))
                                    completed_child_ids.add(cid)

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
                            current_state = checked.state
                            last_auth_at = time.monotonic()
                            await db.rollback()
                        if name == "protocol":
                            yield f"id: {run_id}:{data['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(data["event"]))
                            if stop_at_interrupt and data["event"]["type"] in ("RUN_FINISHED", "RUN_ERROR"):
                                if not (multiplex_children and _is_delegation_interrupt_finish(data["event"])):
                                    return
                        else:
                            yield f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

                    if current_state in TERMINAL_STATES:
                        if tracker.terminal_drained and not child_trackers:
                            break
                        if not tracker.terminal_drained:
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
                    for stream_key, payload in stream_items:
                        if stream_key == main_key:
                            if payload.get("kind") == "delta":
                                live_deltas.append(payload)
                            else:
                                need_pg_sync = True
                        elif stream_key.startswith("ypoint:run_stream:"):
                            cid = stream_key.removeprefix("ypoint:run_stream:")
                            if payload.get("kind") == "delta" and cid in child_trackers:
                                child_live_deltas.setdefault(cid, []).append(payload)
                            else:
                                need_pg_sync = True
        finally:
            await db.rollback()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
