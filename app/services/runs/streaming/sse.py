from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import json
import time

from ag_ui.encoder import EventEncoder
from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState
from app.core.security import is_active_tenant_member, utc_now
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.auth import Admin, AuthSession
from app.models.run import AgentRun, RunInterrupt
from app.schemas.run import RunOut
from app.services.agents.service import can_access_run_agent
from app.services.runs.events import (
    max_ag_ui_seq,
    max_ag_ui_seqs_batch,
    replay_ag_ui_frames,
    replay_published_artifact_events,
)
from app.services.runs.hooks import evaluate_run_access, iter_run_blackboard_providers
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunNotFoundError,
    get_accessible_run,
    get_event_seq,
    get_event_seqs,
    list_child_runs,
)
from app.services.runs.streaming.ag_ui import EVENT_ADAPTER
from app.services.runs.streaming.bus import (
    LiveStreamSubscription,
    buffered_tail_seq,
    bump_blackboard_revision as _bus_bump_blackboard_revision,
    current_stream_tail,
    get_blackboard_revision as _bus_get_blackboard_revision,
    read_buffered_frames_after,
    run_stream_key,
)

SSE_AUTH_RECHECK_SECONDS: float = 30.0

BlackboardRevisionGetter = Callable[[str, str | None], Awaitable[int]]
BlackboardRevisionBumper = Callable[[str, str | None], Awaitable[int]]

_BLACKBOARD_REVISION_GETTER: BlackboardRevisionGetter | None = None
_BLACKBOARD_REVISION_BUMPER: BlackboardRevisionBumper | None = None


def register_blackboard_revision_hooks(
    *,
    getter: BlackboardRevisionGetter,
    bumper: BlackboardRevisionBumper,
) -> None:
    """注册外部黑板修订号覆写钩子（默认直连 bus.py Redis/本地跨进程总线，钩子供测试或自定义扩展覆盖）。"""
    global _BLACKBOARD_REVISION_GETTER, _BLACKBOARD_REVISION_BUMPER
    _BLACKBOARD_REVISION_GETTER = getter
    _BLACKBOARD_REVISION_BUMPER = bumper


def unregister_blackboard_revision_hooks() -> None:
    """注销外部黑板修订号覆写钩子，恢复默认 bus.py 跨进程总线实现。"""
    global _BLACKBOARD_REVISION_GETTER, _BLACKBOARD_REVISION_BUMPER
    _BLACKBOARD_REVISION_GETTER = None
    _BLACKBOARD_REVISION_BUMPER = None


def _blackboard_scope_keys(session_id: str | None, project_id: str | None) -> tuple[str, ...]:
    keys: list[str] = []
    if session_id:
        keys.append(f"session:{session_id}")
    if project_id:
        keys.append(f"project:{project_id}")
    return tuple(keys)


async def bump_blackboard_revision(
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    redis_enabled: bool | None = None,
) -> int:
    """递增会话与/或项目工作区黑板修订号（直连 bus.py Redis/本地跨进程总线，驱动 SSE 跳过空闲期查库）。"""
    keys = _blackboard_scope_keys(session_id, project_id)
    if not keys:
        return 0
    if _BLACKBOARD_REVISION_BUMPER is not None:
        try:
            return int(await _BLACKBOARD_REVISION_BUMPER(session_id or "", project_id))
        except Exception:
            pass
    latest = 0
    for key in keys:
        nxt = await _bus_bump_blackboard_revision(key, redis_enabled=redis_enabled)
        latest = max(latest, nxt)
    return latest


async def get_blackboard_revision(
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    redis_enabled: bool | None = None,
) -> int:
    """读取会话与/或项目工作区黑板当前聚合修订号（直连 bus.py Redis/本地跨进程总线）。"""
    keys = _blackboard_scope_keys(session_id, project_id)
    if not keys:
        return 0
    if _BLACKBOARD_REVISION_GETTER is not None:
        try:
            remote = int(await _BLACKBOARD_REVISION_GETTER(session_id or "", project_id))
            if remote >= 0:
                return remote
        except Exception:
            pass
    total = 0
    for key in keys:
        total += await _bus_get_blackboard_revision(key, redis_enabled=redis_enabled)
    return total


async def can_read_run(db: AsyncSession, run: AgentRun, actor_id: int) -> bool:
    if run.space_id is not None:
        return True
    return await can_access_run_agent(db, run.agent_id, actor_id)


async def get_authorized_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    try:
        run, _decision = await get_accessible_run(db, run_id, owner_id)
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
    expected_tenant_id: int | None = None,
) -> bool:
    if time.time() >= token_expires_at:
        return False
    user = await db.get(Admin, owner_id)
    auth_session = await db.get(AuthSession, session_id)
    if (
        user is None
        or user.status != 1
        or user.is_deleted != 0
        or user.token_version != token_version
        or auth_session is None
        or auth_session.admin_id != owner_id
        or auth_session.revoked_at is not None
        or auth_session.expires_at <= utc_now()
    ):
        return False
    resolved_tid = expected_tenant_id
    if resolved_tid is None:
        scope = get_tenant_scope()
        if scope.mode == TenantScopeMode.TENANT:
            resolved_tid = scope.tenant_id
    if resolved_tid is not None:
        if getattr(auth_session, "active_tenant_id", None) != resolved_tid:
            return False
        if not await is_active_tenant_member(db, resolved_tid, owner_id):
            return False
    return True


@dataclass(slots=True)
class RunStreamTracker:
    run_id: str
    cursor: int
    last_state: str | None = None
    last_execution_phase: str | None = None
    last_active_interrupt_kind: str | None = None
    last_interrupt_kind: str | None = None
    last_task_rev: int | None = None
    last_blackboard_fingerprint: str | None = None
    last_blackboard_revision: int | None = None
    seen_resource_seq: int = 0
    terminal_drained: bool = False
    execution_mode: str = RunExecutionMode.SYNC.value


def _task_list_revision(run: AgentRun) -> int | None:
    return int(run.task_list.get("revision") or 0) if isinstance(run.task_list, dict) else None


async def sync_tracker_events(
    db: AsyncSession,
    tracker: RunStreamTracker,
    run: AgentRun,
    *,
    latest_seq: int | None = None,
    latest_ag_ui_count: int | None = None,
    redis_enabled: bool = False,
) -> tuple[list[dict], list[str], bool]:
    """优先从流缓冲消费连续 AG-UI 帧，缓冲缺失或过期时无损回退 PG 折叠展开回放，并同步已发布产物通知。"""
    frames: list[dict] = []
    published_artifact_ids: list[str] = []
    had_activity = False

    while True:
        buffered = await read_buffered_frames_after(
            tracker.run_id,
            tracker.cursor,
            limit=200,
            redis_enabled=redis_enabled,
        )
        if not buffered:
            break
        had_activity = True
        for item in buffered:
            tracker.cursor = int(item["sequence"])
            frames.append({"sequence": tracker.cursor, "event": item["event"]})
        if len(buffered) < 200:
            break

    resolved_ag_ui = latest_ag_ui_count if latest_ag_ui_count is not None else await max_ag_ui_seq(db, tracker.run_id)
    resolved_seq = latest_seq if latest_seq is not None else await get_event_seq(db, tracker.run_id)
    pg_replayed = False
    if resolved_ag_ui > tracker.cursor:
        while True:
            pg_batch = await replay_ag_ui_frames(db, tracker.run_id, after=tracker.cursor, limit=200)
            if not pg_batch:
                break
            had_activity = True
            pg_replayed = True
            for item in pg_batch:
                tracker.cursor = int(item["sequence"])
                frames.append(item)
            if len(pg_batch) < 200:
                break

    if pg_replayed:
        while True:
            tail_buffered = await read_buffered_frames_after(
                tracker.run_id,
                tracker.cursor,
                limit=200,
                redis_enabled=redis_enabled,
            )
            if not tail_buffered:
                break
            had_activity = True
            for item in tail_buffered:
                tracker.cursor = int(item["sequence"])
                frames.append({"sequence": tracker.cursor, "event": item["event"]})
            if len(tail_buffered) < 200:
                break

    if resolved_seq > tracker.seen_resource_seq:
        art_rows = await replay_published_artifact_events(db, tracker.run_id, after=tracker.seen_resource_seq)
        for art_row in art_rows:
            tracker.seen_resource_seq = art_row.sequence
            if art_row.artifact_id:
                published_artifact_ids.append(art_row.artifact_id)
                had_activity = True
        tracker.seen_resource_seq = max(tracker.seen_resource_seq, resolved_seq)
    if run.state in TERMINAL_STATES:
        latest_ag_ui_after = await max_ag_ui_seq(db, tracker.run_id)
        latest_after = await get_event_seq(db, tracker.run_id)
        if tracker.cursor >= latest_ag_ui_after and resolved_seq >= latest_after:
            tracker.terminal_drained = True
    return frames, published_artifact_ids, had_activity


def _is_delegation_interrupt_finish(event: dict) -> bool:
    if event.get("type") != "RUN_FINISHED":
        return False
    outcome = event.get("outcome")
    if not isinstance(outcome, dict) or outcome.get("type") != "interrupt":
        return False
    interrupts = outcome.get("interrupts")
    return (
        isinstance(interrupts, list)
        and bool(interrupts)
        and all(isinstance(item, dict) and item.get("reason") == InterruptKind.DELEGATION for item in interrupts)
    )


async def _pending_interrupt_meta(db: AsyncSession, run_ids: list[str]) -> dict[str, tuple[str, str]]:
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.id.desc())
        )
    ).all()
    meta: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in rows:
        meta.setdefault(rid, (iid, kind))
    return meta


def _drain_live_frames(tracker: RunStreamTracker, incoming: list[dict]) -> tuple[list[dict], bool]:
    """按 (sequence, prev_seq) 连续性零重复消费 Redis Streams 实时 AG-UI 1.0 帧。"""
    emitted: list[dict] = []
    need_pg_sync = False
    for item in incoming:
        seq = int(item.get("sequence", 0))
        prev_seq = int(item.get("prev_seq", 0))
        ev = item.get("event")
        if seq <= tracker.cursor or not isinstance(ev, dict):
            continue
        if prev_seq > tracker.cursor:
            need_pg_sync = True
            continue
        tracker.cursor = seq
        emitted.append({"sequence": seq, "event": ev})
    return emitted, need_pg_sync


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
    current_ag_ui_seq = max(
        await max_ag_ui_seq(db, run_id),
        await buffered_tail_seq(run_id, redis_enabled=redis_enabled),
    )
    if after > current_ag_ui_seq:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    current_raw_seq = await get_event_seq(db, run_id)

    tracker = RunStreamTracker(run_id=run_id, cursor=after, seen_resource_seq=0 if after == 0 else current_raw_seq)
    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    expected_tenant_id = getattr(request.state, "tenant_id", None)
    if expected_tenant_id is None:
        expected_tenant_id = run.tenant_id
    owner_id = actor.id
    multiplex_children = include_children and run.parent_run_id is None

    async def refresh_run() -> AgentRun | None:
        await db.rollback()
        try:
            current, _decision = await get_accessible_run(db, run_id, owner_id)
            return current
        except RunNotFoundError:
            return None

    async def authorized_run() -> AgentRun | None:
        await db.rollback()
        if not await verify_auth_session(
            db,
            owner_id=owner_id,
            session_id=session_id,
            token_version=token_version,
            token_expires_at=token_expires_at,
            expected_tenant_id=expected_tenant_id,
        ):
            return None
        try:
            current, _decision = await get_accessible_run(db, run_id, owner_id)
        except RunNotFoundError:
            return None
        return current if await can_read_run(db, current, owner_id) else None

    async def event_stream():
        encoder = EventEncoder()
        live_frames: list[dict] = []
        child_trackers: dict[str, RunStreamTracker] = {}
        child_live_frames: dict[str, list[dict]] = {}
        completed_child_ids: set[str] = set()
        last_activity = last_heartbeat = last_pg_poll_at = time.monotonic()
        last_auth_at: float | None = None
        need_pg_sync = True
        current_run = run
        current_state = run.state
        main_key = run_stream_key(run_id)
        main_tail = await current_stream_tail(main_key, redis_enabled=redis_enabled)
        try:
            async with LiveStreamSubscription({main_key: main_tail}, redis_enabled=redis_enabled) as subscription:
                while not await request.is_disconnected():
                    if time.time() >= token_expires_at:
                        break
                    outgoing: list[tuple[str, dict]] = []
                    had_activity = False

                    if live_frames:
                        emitted, gap = _drain_live_frames(tracker, live_frames)
                        live_frames.clear()
                        if emitted:
                            outgoing.extend(("protocol", frame) for frame in emitted)
                            had_activity = True
                        need_pg_sync = need_pg_sync or gap

                    if child_live_frames:
                        for cid in list(child_live_frames):
                            ctracker = child_trackers.get(cid)
                            batch = child_live_frames.pop(cid, [])
                            if ctracker is None:
                                continue
                            emitted, gap = _drain_live_frames(ctracker, batch)
                            if emitted:
                                outgoing.extend(("y-point.subagent-frame", {"runId": cid, "sequence": f["sequence"], "event": f["event"]}) for f in emitted)
                                had_activity = True
                            need_pg_sync = need_pg_sync or gap

                    auth_due = last_auth_at is None or (time.monotonic() - last_auth_at) >= SSE_AUTH_RECHECK_SECONDS
                    if auth_due:
                        checked = await authorized_run()
                        if checked is None:
                            break
                        current_run = checked
                        current_state = checked.state
                        last_auth_at = time.monotonic()
                        if not need_pg_sync:
                            await db.rollback()
                    elif need_pg_sync:
                        checked = await refresh_run()
                        if checked is None:
                            break
                        current_run = checked
                        current_state = checked.state

                    if need_pg_sync:
                        child_runs = await list_child_runs(db, run_id) if multiplex_children else []
                        all_ids = [run_id, *(c.id for c in child_runs if c.id not in completed_child_ids)]
                        seqs = await get_event_seqs(db, all_ids)
                        ag_ui_counts = await max_ag_ui_seqs_batch(db, all_ids)
                        interrupted_ids = [
                            *([] if current_run.state != RunState.INTERRUPTED else [run_id]),
                            *(c.id for c in child_runs if c.state == RunState.INTERRUPTED and c.id not in completed_child_ids),
                        ]
                        interrupt_meta = await _pending_interrupt_meta(db, interrupted_ids)

                        main_iid, main_kind = interrupt_meta.get(run_id, (None, None))
                        main_task_rev = _task_list_revision(current_run)
                        if (
                            tracker.last_state != current_run.state
                            or tracker.last_execution_phase != current_run.execution_phase
                            or tracker.last_active_interrupt_kind != current_run.active_interrupt_kind
                            or tracker.last_interrupt_kind != main_kind
                            or tracker.last_task_rev != main_task_rev
                        ):
                            outgoing.append(
                                (
                                    "y-point.run-state",
                                    RunOut.from_run(
                                        current_run,
                                        seqs.get(run_id, 0),
                                        interrupt_kind=main_kind,
                                        pending_interrupt_id=main_iid,
                                    ).model_dump(mode="json"),
                                )
                            )
                            (
                                tracker.last_state,
                                tracker.last_execution_phase,
                                tracker.last_active_interrupt_kind,
                                tracker.last_interrupt_kind,
                                tracker.last_task_rev,
                            ) = (
                                current_run.state,
                                current_run.execution_phase,
                                current_run.active_interrupt_kind,
                                main_kind,
                                main_task_rev,
                            )
                            had_activity = True

                        pg_frames, pg_artifacts, pg_activity = await sync_tracker_events(
                            db,
                            tracker,
                            current_run,
                            latest_seq=seqs.get(run_id, 0),
                            latest_ag_ui_count=ag_ui_counts.get(run_id, 0),
                            redis_enabled=redis_enabled,
                        )
                        had_activity = had_activity or pg_activity
                        outgoing.extend(("protocol", frame) for frame in pg_frames)
                        outgoing.extend(("y-point.resource", {"artifactId": aid}) for aid in pg_artifacts)

                        space_read_cache: dict[str, bool | None] = {}
                        for child in child_runs if multiplex_children else ():
                            cid = child.id
                            if cid in completed_child_ids:
                                continue
                            if child.space_id is not None:
                                if child.space_id not in space_read_cache:
                                    child_decision = await evaluate_run_access(db, child, owner_id)
                                    space_read_cache[child.space_id] = child_decision.can_read if child_decision is not None else None
                                cached_read = space_read_cache[child.space_id]
                                child_readable = cached_read if cached_read is not None else (child.owner_id == owner_id)
                            else:
                                child_readable = await can_access_run_agent(db, child.agent_id, owner_id)
                            if not child_readable:
                                child_trackers.pop(cid, None)
                                child_live_frames.pop(cid, None)
                                subscription.remove_stream(run_stream_key(cid))
                                completed_child_ids.add(cid)
                                continue
                            ctracker = child_trackers.get(cid)
                            parent_terminal_drained = (
                                current_run.parent_run_id is None
                                and current_run.state in TERMINAL_STATES
                                and tracker.terminal_drained
                            )
                            is_detached_bg_child = (
                                parent_terminal_drained
                                and child.execution_mode == RunExecutionMode.BACKGROUND.value
                                and child.state not in TERMINAL_STATES
                            )
                            if ctracker is None:
                                ctracker = RunStreamTracker(
                                    run_id=cid,
                                    cursor=0,
                                    execution_mode=child.execution_mode,
                                )
                                child_trackers[cid] = ctracker
                                if child.state not in TERMINAL_STATES and not is_detached_bg_child:
                                    c_key = run_stream_key(cid)
                                    c_tail = await current_stream_tail(c_key, redis_enabled=redis_enabled)
                                    await subscription.add_stream(c_key, last_id=c_tail)
                            else:
                                ctracker.execution_mode = child.execution_mode
                            c_iid, c_kind = interrupt_meta.get(cid, (None, None))
                            c_task_rev = _task_list_revision(child)
                            if (
                                ctracker.last_state != child.state
                                or ctracker.last_execution_phase != child.execution_phase
                                or ctracker.last_active_interrupt_kind != child.active_interrupt_kind
                                or ctracker.last_interrupt_kind != c_kind
                                or ctracker.last_task_rev != c_task_rev
                            ):
                                outgoing.append(
                                    (
                                        "y-point.subagent-state",
                                        RunOut.from_run(
                                            child,
                                            seqs.get(cid, 0),
                                            interrupt_kind=c_kind,
                                            pending_interrupt_id=c_iid,
                                        ).model_dump(mode="json"),
                                    )
                                )
                                (
                                    ctracker.last_state,
                                    ctracker.last_execution_phase,
                                    ctracker.last_active_interrupt_kind,
                                    ctracker.last_interrupt_kind,
                                    ctracker.last_task_rev,
                                    had_activity,
                                ) = (
                                    child.state,
                                    child.execution_phase,
                                    child.active_interrupt_kind,
                                    c_kind,
                                    c_task_rev,
                                    True,
                                )
                            c_frames, c_artifacts, c_activity = await sync_tracker_events(
                                db,
                                ctracker,
                                child,
                                latest_seq=seqs.get(cid, 0),
                                latest_ag_ui_count=ag_ui_counts.get(cid, 0),
                                redis_enabled=redis_enabled,
                            )
                            had_activity = had_activity or c_activity
                            outgoing.extend(("y-point.subagent-frame", {"runId": cid, "sequence": f["sequence"], "event": f["event"]}) for f in c_frames)
                            outgoing.extend(("y-point.subagent-resource", {"runId": cid, "artifactId": aid}) for aid in c_artifacts)
                            if (child.state in TERMINAL_STATES and ctracker.terminal_drained) or is_detached_bg_child:
                                child_trackers.pop(cid, None)
                                child_live_frames.pop(cid, None)
                                subscription.remove_stream(run_stream_key(cid))
                                completed_child_ids.add(cid)

                        if current_run.parent_run_id is None:
                            bb_providers = iter_run_blackboard_providers()
                            if bb_providers:
                                current_bb_rev = await get_blackboard_revision(
                                    session_id=current_run.session_id,
                                    project_id=current_run.project_id,
                                    redis_enabled=redis_enabled,
                                )
                                bb_due = (
                                    tracker.last_blackboard_revision is None
                                    or had_activity
                                    or current_bb_rev != tracker.last_blackboard_revision
                                )
                                if bb_due:
                                    tracker.last_blackboard_revision = current_bb_rev
                                    for bb_provider in bb_providers:
                                        bb_snap = await bb_provider(db, current_run, owner_id)
                                        if not isinstance(bb_snap, dict):
                                            continue
                                        bb_fp = str(bb_snap.get("fingerprint") or "")
                                        if bb_fp != tracker.last_blackboard_fingerprint:
                                            outgoing.append(("y-point.blackboard", bb_snap))
                                            tracker.last_blackboard_fingerprint = bb_fp
                                            had_activity = True
                                        break

                        need_pg_sync = False
                        last_pg_poll_at = time.monotonic()

                    for name, data in outgoing:
                        if await request.is_disconnected() or time.time() >= token_expires_at:
                            return
                        if last_auth_at is None or (time.monotonic() - last_auth_at) >= SSE_AUTH_RECHECK_SECONDS:
                            checked = await authorized_run()
                            if checked is None:
                                return
                            current_run, current_state, last_auth_at = checked, checked.state, time.monotonic()
                            await db.rollback()
                        if name == "protocol":
                            yield f"id: {run_id}:{data['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(data["event"]))
                            if stop_at_interrupt and data["event"].get("type") in ("RUN_FINISHED", "RUN_ERROR"):
                                if not (multiplex_children and _is_delegation_interrupt_finish(data["event"])):
                                    return
                        else:
                            yield f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

                    if current_state in TERMINAL_STATES:
                        if current_run.parent_run_id is None and tracker.terminal_drained and child_trackers:
                            for cid, ctracker in list(child_trackers.items()):
                                if ctracker.execution_mode == RunExecutionMode.BACKGROUND.value:
                                    child_trackers.pop(cid, None)
                                    child_live_frames.pop(cid, None)
                                    subscription.remove_stream(run_stream_key(cid))
                                    completed_child_ids.add(cid)
                        if tracker.terminal_drained and not child_trackers:
                            break
                        if not tracker.terminal_drained:
                            need_pg_sync = True

                    if time.time() >= token_expires_at:
                        break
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
                    remaining_token = token_expires_at - time.time()
                    if remaining_token <= 0:
                        break
                    stream_items = await subscription.read(
                        timeout=min(
                            1.0,
                            max(0.05, 10.0 - (now - last_heartbeat)),
                            max(0.05, 60.0 - (now - last_activity)),
                            max(0.01, remaining_token),
                        )
                    )
                    if not stream_items:
                        if time.monotonic() - last_pg_poll_at >= 2.0:
                            need_pg_sync = True
                        continue
                    for stream_key, payload in stream_items:
                        if stream_key == main_key:
                            if payload.get("kind") == "ag_ui":
                                live_frames.append(payload)
                            else:
                                need_pg_sync = True
                        elif stream_key.startswith("ypoint:run_stream:"):
                            cid = stream_key.removeprefix("ypoint:run_stream:")
                            if payload.get("kind") == "ag_ui" and cid in child_trackers:
                                child_live_frames.setdefault(cid, []).append(payload)
                            else:
                                need_pg_sync = True
        finally:
            await db.rollback()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
