# -*- coding: utf-8 -*-
"""SSE 实时事件流与断线追赶（统一父子快照构建与回放游标状态机）。"""
from collections.abc import Mapping
from dataclasses import dataclass, field
import json
import time
from typing import Any
from ag_ui.encoder import EventEncoder
from fastapi import Request
from fastapi.responses import StreamingResponse
from loguru import logger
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
from app.services.runtime.attempts import max_ag_ui_seq, max_ag_ui_seqs_batch, replay_ag_ui_frames, replay_published_artifact_events
from app.services.runtime.contracts import evaluate_run_access, iter_run_blackboard_providers
from app.services.runtime.lifecycle import TERMINAL_STATES, RunNotFoundError, get_accessible_run, get_event_seq, get_event_seqs
from app.services.runtime.streaming.ag_ui import EVENT_ADAPTER
from app.services.runtime.streaming.bus import (
    LiveStreamSubscription,
    buffered_tail_seq,
    bump_blackboard_scopes,
    get_blackboard_scopes_revision,
    read_buffered_frames_after,
    register_blackboard_revision_hooks,
    run_stream_key,
    unregister_blackboard_revision_hooks,
)
from app.services.runtime.supervision import list_child_runs
__all__ = [
    "SSE_AUTH_RECHECK_SECONDS", "SSE_MAX_CATCHUP_BATCH", "SSE_MAX_LIVE_BUFFER_FRAMES",
    "SSE_PG_FALLBACK_POLL_SECONDS", "ReplaySourceCursor", "ReplaySourceSnapshot",
    "ReplayState", "ReplayTransitionInput", "ReplayTransitionResult",
    "advance_run_replay_state", "build_run_stream", "bump_blackboard_revision",
    "can_read_run", "get_authorized_run", "get_blackboard_revision",
    "register_blackboard_revision_hooks", "sync_source_events",
    "unregister_blackboard_revision_hooks", "verify_auth_session",
]
SSE_AUTH_RECHECK_SECONDS: float = 30.0
SSE_MAX_CATCHUP_BATCH: int = 200
SSE_MAX_LIVE_BUFFER_FRAMES: int = 512
SSE_PG_FALLBACK_POLL_SECONDS: float = 2.0
async def bump_blackboard_revision(*, session_id: str | None = None, project_id: str | None = None) -> int:
    return await bump_blackboard_scopes(session_id=session_id, project_id=project_id)
async def get_blackboard_revision(*, session_id: str | None = None, project_id: str | None = None) -> int:
    return await get_blackboard_scopes_revision(session_id=session_id, project_id=project_id)
async def can_read_run(db: AsyncSession, run: AgentRun, actor_id: int) -> bool:
    return True if run.space_id is not None else await can_access_run_agent(db, run.agent_id, actor_id)
async def get_authorized_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    try:
        run, _ = await get_accessible_run(db, run_id, owner_id)
    except RunNotFoundError:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在") from None
    if not await can_read_run(db, run, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    return run
async def verify_auth_session(
    db: AsyncSession, *, owner_id: int, session_id: str, token_version: int,
    token_expires_at: float, expected_tenant_id: int | None = None,
) -> bool:
    if time.time() >= token_expires_at:
        return False
    user = await db.get(Admin, owner_id)
    auth_session = await db.get(AuthSession, session_id)
    if (user is None or user.status != 1 or user.is_deleted != 0 or user.token_version != token_version
            or auth_session is None or auth_session.admin_id != owner_id
            or auth_session.revoked_at is not None or auth_session.expires_at <= utc_now()):
        return False
    tid = expected_tenant_id
    if tid is None and (scope := get_tenant_scope()).mode == TenantScopeMode.TENANT:
        tid = scope.tenant_id
    if tid is not None and (getattr(auth_session, "active_tenant_id", None) != tid or not await is_active_tenant_member(db, tid, owner_id)):
        return False
    return True
@dataclass(frozen=True, slots=True)
class ReplaySourceCursor:
    run_id: str
    cursor: int = 0
    seen_resource_seq: int = 0
    last_state_signature: tuple[Any, ...] | None = None
    terminal_frame_emitted: bool = False
    terminal_drained: bool = False
    execution_mode: str = RunExecutionMode.SYNC.value
@dataclass(frozen=True, slots=True)
class ReplaySourceSnapshot:
    run_id: str
    is_child: bool
    state: str
    execution_mode: str = RunExecutionMode.SYNC.value
    state_event_payload: dict[str, Any] | None = None
    state_signature: tuple[Any, ...] | None = None
    live_frames: tuple[dict[str, Any], ...] = ()
    catchup_frames: tuple[dict[str, Any], ...] = ()
    published_artifact_ids: tuple[str, ...] = ()
    seen_resource_seq: int = 0
    latest_ag_ui_seq: int | None = None
    latest_resource_seq: int | None = None
    has_more_catchup: bool = False
    catchup_performed: bool = False
@dataclass(frozen=True, slots=True)
class ReplayState:
    parent: ReplaySourceCursor
    children: dict[str, ReplaySourceCursor] = field(default_factory=dict)
    completed_child_ids: frozenset[str] = frozenset()
    last_blackboard_fingerprint: str | None = None
    last_blackboard_revision: int | None = None
@dataclass(frozen=True, slots=True)
class ReplayTransitionInput:
    parent: ReplaySourceSnapshot
    children: tuple[ReplaySourceSnapshot, ...] = ()
    revoked_child_ids: frozenset[str] = frozenset()
    blackboard_snapshot: dict[str, Any] | None = None
    blackboard_revision: int | None = None
    stop_at_interrupt: bool = False
    multiplex_children: bool = False
    max_live_buffer: int = SSE_MAX_LIVE_BUFFER_FRAMES
@dataclass(frozen=True, slots=True)
class ReplayTransitionResult:
    next_state: ReplayState
    outgoing: tuple[tuple[str, dict[str, Any]], ...]
    need_catchup: bool
    had_activity: bool
    should_close: bool
    close_reason: str | None
    retire_child_ids: tuple[str, ...]
def _is_delegation_interrupt(ev: Mapping[str, Any]) -> bool:
    outcome = ev.get("outcome")
    interrupts = outcome.get("interrupts") if isinstance(outcome, Mapping) else None
    return (ev.get("type") == "RUN_FINISHED" and isinstance(outcome, Mapping) and outcome.get("type") == "interrupt"
            and isinstance(interrupts, list) and bool(interrupts)
            and all(isinstance(i, Mapping) and i.get("reason") == InterruptKind.DELEGATION for i in interrupts))
def _is_final_terminal_frame(ev: Mapping[str, Any]) -> bool:
    t = ev.get("type")
    if t == "RUN_ERROR":
        return True
    if t != "RUN_FINISHED":
        return False
    outcome = ev.get("outcome")
    return not (isinstance(outcome, Mapping) and outcome.get("type") == "interrupt")
def _merge_source_frames(src: ReplaySourceCursor, *, catchup_frames: tuple[dict[str, Any], ...], live_frames: tuple[dict[str, Any],
    ...]) -> tuple[list[dict[str, Any]], int, bool, bool]:
    cursor, term_emitted = src.cursor, src.terminal_frame_emitted
    emitted: list[dict[str, Any]] = []
    need_catchup = False
    def _accept(seq: int, ev: Mapping[str, Any]) -> None:
        nonlocal cursor, term_emitted
        if seq <= cursor:
            return
        is_final = _is_final_terminal_frame(ev)
        cursor = seq
        if is_final and term_emitted:
            return
        if is_final:
            term_emitted = True
        emitted.append({"sequence": seq, "event": dict(ev)})
    for item in catchup_frames:
        if isinstance(ev := item.get("event"), Mapping):
            _accept(int(item.get("sequence", 0)), ev)
    for item in live_frames:
        if not isinstance(ev := item.get("event"), Mapping):
            continue
        seq, prev_seq = int(item.get("sequence", 0)), int(item.get("prev_seq", 0))
        if seq <= cursor:
            continue
        if prev_seq > cursor:
            need_catchup = True
            continue
        _accept(seq, ev)
    return emitted, cursor, term_emitted, need_catchup
def _advance_single_source(cur: ReplaySourceCursor, snap: ReplaySourceSnapshot) -> tuple[ReplaySourceCursor, list[dict[str, Any]], bool, bool]:
    emitted, next_cursor, next_term, gap = _merge_source_frames(cur, catchup_frames=snap.catchup_frames, live_frames=snap.live_frames)
    next_res = max(cur.seen_resource_seq, snap.seen_resource_seq)
    drained = cur.terminal_drained
    if snap.state in TERMINAL_STATES and snap.catchup_performed and not snap.has_more_catchup:
        ag_done = snap.latest_ag_ui_seq is None or next_cursor >= snap.latest_ag_ui_seq
        res_done = snap.latest_resource_seq is None or next_res >= snap.latest_resource_seq
        if ag_done and res_done:
            drained = True
    return (
        ReplaySourceCursor(cur.run_id, next_cursor, next_res, snap.state_signature if snap.state_event_payload is not None else cur.last_state_signature,
            next_term, drained, snap.execution_mode),
        emitted, gap or snap.has_more_catchup,
        bool(emitted or snap.published_artifact_ids or (snap.state_event_payload is not None and snap.state_signature != cur.last_state_signature)),
    )
def advance_run_replay_state(state: ReplayState, inp: ReplayTransitionInput) -> ReplayTransitionResult:
    max_live = max(1, int(inp.max_live_buffer))
    if len(inp.parent.live_frames) > max_live or any(len(c.live_frames) > max_live for c in inp.children):
        return ReplayTransitionResult(state, (), False, False, True, "slow_consumer", ())
    outgoing: list[tuple[str, dict[str, Any]]] = []
    if inp.parent.state_event_payload is not None and inp.parent.state_signature != state.parent.last_state_signature:
        outgoing.append(("y-point.run-state", inp.parent.state_event_payload))
    next_parent, p_emitted, need_catchup, had_activity = _advance_single_source(state.parent, inp.parent)
    stop = False
    for frame in p_emitted:
        outgoing.append(("protocol", frame))
        if inp.stop_at_interrupt and frame["event"].get("type") in ("RUN_FINISHED", "RUN_ERROR"):
            if not (inp.multiplex_children and _is_delegation_interrupt(frame["event"])):
                stop = True
    outgoing.extend(("y-point.resource", {"artifactId": aid}) for aid in inp.parent.published_artifact_ids)
    next_children = dict(state.children)
    completed = set(state.completed_child_ids)
    retire: list[str] = []
    for rid in sorted(inp.revoked_child_ids):
        next_children.pop(rid, None)
        completed.add(rid)
        retire.append(rid)
    parent_drained = inp.parent.state in TERMINAL_STATES and next_parent.terminal_drained
    for c_snap in inp.children:
        cid = c_snap.run_id
        if cid in completed or cid in inp.revoked_child_ids:
            continue
        c_cur = next_children.get(cid, ReplaySourceCursor(run_id=cid, execution_mode=c_snap.execution_mode))
        if c_snap.state_event_payload is not None and c_snap.state_signature != c_cur.last_state_signature:
            outgoing.append(("y-point.subagent-state", c_snap.state_event_payload))
        next_c, c_emitted, c_need, c_act = _advance_single_source(c_cur, c_snap)
        need_catchup, had_activity = need_catchup or c_need, had_activity or c_act
        outgoing.extend(("y-point.subagent-frame", {"runId": cid, "sequence": f["sequence"], "event": f["event"]}) for f in c_emitted)
        outgoing.extend(("y-point.subagent-resource", {"runId": cid, "artifactId": aid}) for aid in c_snap.published_artifact_ids)
        detached_bg = parent_drained and c_snap.execution_mode == RunExecutionMode.BACKGROUND.value and c_snap.state not in TERMINAL_STATES
        if (c_snap.state in TERMINAL_STATES and next_c.terminal_drained) or detached_bg:
            next_children.pop(cid, None)
            completed.add(cid)
            retire.append(cid)
        else:
            next_children[cid] = next_c
    if parent_drained:
        for cid, c_cur in list(next_children.items()):
            if c_cur.execution_mode == RunExecutionMode.BACKGROUND.value:
                next_children.pop(cid, None)
                completed.add(cid)
                retire.append(cid)
    next_bb_fp = state.last_blackboard_fingerprint
    next_bb_rev = inp.blackboard_revision if inp.blackboard_revision is not None else state.last_blackboard_revision
    if isinstance(inp.blackboard_snapshot, dict) and (fp := str(inp.blackboard_snapshot.get("fingerprint") or "")) != next_bb_fp:
        outgoing.append(("y-point.blackboard", inp.blackboard_snapshot))
        next_bb_fp, had_activity = fp, True
    should_close, reason = False, None
    if stop:
        should_close, reason = True, "stop_at_interrupt"
    elif inp.parent.state in TERMINAL_STATES:
        if next_parent.terminal_drained and not next_children and not need_catchup:
            should_close, reason = True, "terminal"
        elif not next_parent.terminal_drained:
            need_catchup = True
    return ReplayTransitionResult(ReplayState(next_parent, next_children, frozenset(completed), next_bb_fp, next_bb_rev), tuple(outgoing), need_catchup,
        had_activity, should_close, reason, tuple(dict.fromkeys(retire)))
async def sync_source_events(
    db: AsyncSession, *, run_id: str, cursor: int, seen_resource_seq: int,
    latest_seq: int, latest_ag_ui_seq: int, max_frames: int = SSE_MAX_CATCHUP_BATCH,
) -> tuple[list[dict[str, Any]], list[str], int, int, bool]:
    budget = max(1, int(max_frames))
    frames: list[dict[str, Any]] = []
    for item in await read_buffered_frames_after(run_id, cursor, limit=budget):
        cursor = int(item["sequence"])
        frames.append({"sequence": cursor, "event": item["event"]})
    if latest_ag_ui_seq > cursor and len(frames) < budget:
        for item in await replay_ag_ui_frames(db, run_id, after=cursor, limit=min(500, budget - len(frames))):
            cursor = int(item["sequence"])
            frames.append(item)
        if len(frames) < budget:
            for item in await read_buffered_frames_after(run_id, cursor, limit=budget - len(frames)):
                cursor = int(item["sequence"])
                frames.append({"sequence": cursor, "event": item["event"]})
    has_more = max(latest_ag_ui_seq, await buffered_tail_seq(run_id)) > cursor
    artifacts: list[str] = []
    if latest_seq > seen_resource_seq:
        for row in await replay_published_artifact_events(db, run_id, after=seen_resource_seq):
            seen_resource_seq = row.sequence
            if row.artifact_id:
                artifacts.append(row.artifact_id)
        seen_resource_seq = max(seen_resource_seq, latest_seq)
    return frames, artifacts, cursor, seen_resource_seq, has_more
def _state_sig(run: AgentRun, interrupt_kind: str | None) -> tuple[Any, ...]:
    task_rev = int(run.task_list.get("revision") or 0) if isinstance(run.task_list, dict) else None
    return (run.state, run.execution_phase, run.active_interrupt_kind, interrupt_kind, task_rev)
async def _build_source_snapshot(
    db: AsyncSession, run: AgentRun, cur: ReplaySourceCursor | None, *, is_child: bool,
    seqs: Mapping[str, int], ag_counts: Mapping[str, int], intr_meta: Mapping[str, tuple[str, str]],
    live_frames: tuple[dict[str, Any], ...], max_frames: int,
) -> tuple[ReplaySourceSnapshot, bool]:
    iid, kind = intr_meta.get(run.id, (None, None))
    sig = _state_sig(run, kind)
    payload = RunOut.from_run(run, seqs.get(run.id, 0), interrupt_kind=kind,
        pending_interrupt_id=iid).model_dump(mode="json") if (cur is None or sig != cur.last_state_signature) else None
    c_frames, c_arts, _cursor, seen_res, has_more = await sync_source_events(
        db, run_id=run.id, cursor=cur.cursor if cur else 0, seen_resource_seq=cur.seen_resource_seq if cur else 0,
        latest_seq=seqs.get(run.id, 0), latest_ag_ui_seq=ag_counts.get(run.id, 0), max_frames=max_frames,
    )
    lat_ag = await max_ag_ui_seq(db, run.id) if (run.state in TERMINAL_STATES and not has_more) else ag_counts.get(run.id, 0)
    lat_res = await get_event_seq(db, run.id) if (run.state in TERMINAL_STATES and not has_more) else seqs.get(run.id, 0)
    snap = ReplaySourceSnapshot(
        run_id=run.id, is_child=is_child, state=run.state, execution_mode=run.execution_mode,
        state_event_payload=payload, state_signature=sig, live_frames=live_frames,
        catchup_frames=tuple(c_frames), published_artifact_ids=tuple(c_arts),
        seen_resource_seq=seen_res, latest_ag_ui_seq=lat_ag, latest_resource_seq=lat_res,
        has_more_catchup=has_more, catchup_performed=True,
    )
    return snap, bool(c_frames or c_arts or payload is not None)
async def _pending_interrupt_meta(db: AsyncSession, run_ids: list[str]) -> dict[str, tuple[str, str]]:
    if not run_ids:
        return {}
    rows = (await db.execute(select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind).where(RunInterrupt.run_id.in_(run_ids),
        RunInterrupt.state == InterruptState.PENDING).order_by(RunInterrupt.id.desc()))).all()
    meta: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in rows:
        meta.setdefault(rid, (iid, kind))
    return meta
async def build_run_stream(
    run_id: str, request: Request, actor: Admin, db: AsyncSession, *,
    after: int = 0, last_event_id: str | None = None, stop_at_interrupt: bool = False,
    include_children: bool = False, max_catchup_batch: int = SSE_MAX_CATCHUP_BATCH,
    max_live_buffer: int = SSE_MAX_LIVE_BUFFER_FRAMES, pg_poll_interval_seconds: float = SSE_PG_FALLBACK_POLL_SECONDS,
) -> StreamingResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    if last_event_id is not None:
        prefix, sep, value = last_event_id.rpartition(":")
        if sep != ":" or prefix != run_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        parsed_seq = int(value)
    else:
        parsed_seq = None
    cur_ag = max(await max_ag_ui_seq(db, run_id), await buffered_tail_seq(run_id))
    if parsed_seq is not None:
        if parsed_seq > cur_ag:
            logger.warning("SSE Last-Event-ID 越界回退 run_id={} last={} tail={}", run_id, parsed_seq, cur_ag)
        after = min(max(after, parsed_seq), cur_ag) if parsed_seq > cur_ag else max(after, parsed_seq)
    if after > cur_ag:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    init_res_seq = 0 if after == 0 else await get_event_seq(db, run_id)
    session_id, token_ver, token_exp = request.state.auth_session_id, request.state.auth_token_version, request.state.auth_token_expires_at
    expected_tid = getattr(request.state, "tenant_id", None) or run.tenant_id
    owner_id, multiplex = actor.id, (include_children and run.parent_run_id is None)
    poll_s = max(0.05, float(pg_poll_interval_seconds))
    async def _checked_run(*, auth: bool) -> AgentRun | None:
        await db.rollback()
        if auth and not await verify_auth_session(db, owner_id=owner_id, session_id=session_id, token_version=token_ver, token_expires_at=token_exp,
            expected_tenant_id=expected_tid):
            return None
        try:
            current, _ = await get_accessible_run(db, run_id, owner_id)
        except RunNotFoundError:
            return None
        return current if (not auth or await can_read_run(db, current, owner_id)) else None
    async def event_stream():
        encoder = EventEncoder()
        state = ReplayState(parent=ReplaySourceCursor(run_id=run_id, cursor=after, seen_resource_seq=init_res_seq, execution_mode=run.execution_mode))
        live_p: list[dict[str, Any]] = []
        live_c: dict[str, list[dict[str, Any]]] = {}
        sub_children: set[str] = set()
        last_act = last_hb = last_pg = time.monotonic()
        last_auth: float | None = None
        need_pg, cur_run = True, run
        main_key = run_stream_key(run_id)
        try:
            async with LiveStreamSubscription(subscribe_keys=(main_key,)) as sub:
                while not await request.is_disconnected() and time.time() < token_exp:
                    auth_due = last_auth is None or (time.monotonic() - last_auth) >= SSE_AUTH_RECHECK_SECONDS
                    if auth_due or need_pg:
                        if (checked := await _checked_run(auth=auth_due)) is None:
                            break
                        cur_run = checked
                        if auth_due:
                            last_auth = time.monotonic()
                    p_live, live_p = tuple(live_p), []
                    c_live = {cid: tuple(b) for cid, b in live_c.items()}
                    live_c.clear()
                    revoked: set[str] = set()
                    c_snaps: list[ReplaySourceSnapshot] = []
                    bb_snap: dict[str, Any] | None = None
                    bb_rev: int | None = None
                    if need_pg:
                        children = [c for c in (await list_child_runs(db, run_id) if multiplex else []) if c.id not in state.completed_child_ids]
                        all_ids = [run_id, *(c.id for c in children)]
                        seqs, ag_counts = await get_event_seqs(db, all_ids), await max_ag_ui_seqs_batch(db, all_ids)
                        intr_meta = await _pending_interrupt_meta(db, [i for i, r in [(run_id, cur_run), *((c.id,
                            c) for c in children)] if r.state == RunState.INTERRUPTED])
                        p_snap, any_act = await _build_source_snapshot(db, cur_run, state.parent, is_child=False, seqs=seqs, ag_counts=ag_counts,
                            intr_meta=intr_meta, live_frames=p_live, max_frames=max_catchup_batch)
                        space_cache: dict[str, bool | None] = {}
                        for child in children:
                            if child.space_id is not None:
                                if child.space_id not in space_cache:
                                    dec = await evaluate_run_access(db, child, owner_id)
                                    space_cache[child.space_id] = dec.can_read if dec is not None else None
                                readable = space_cache[child.space_id] if space_cache[child.space_id] is not None else (child.owner_id == owner_id)
                            else:
                                readable = await can_access_run_agent(db, child.agent_id, owner_id)
                            if not readable:
                                revoked.add(child.id)
                                continue
                            if child.id not in sub_children and child.state not in TERMINAL_STATES:
                                await sub.add_stream(run_stream_key(child.id), last_id=None)
                                sub_children.add(child.id)
                            cs, c_act = await _build_source_snapshot(db, child, state.children.get(child.id), is_child=True, seqs=seqs,
                                ag_counts=ag_counts, intr_meta=intr_meta, live_frames=c_live.pop(child.id, ()), max_frames=max_catchup_batch)
                            c_snaps.append(cs)
                            any_act = any_act or c_act
                        if cur_run.parent_run_id is None and (bb_provs := iter_run_blackboard_providers()):
                            bb_rev = await get_blackboard_revision(session_id=cur_run.session_id, project_id=cur_run.project_id)
                            if state.last_blackboard_revision is None or any_act or p_live or bb_rev != state.last_blackboard_revision:
                                for prov in bb_provs:
                                    if isinstance(s := await prov(db, cur_run, owner_id), dict):
                                        bb_snap = s
                                        break
                        last_pg = time.monotonic()
                    else:
                        p_snap = ReplaySourceSnapshot(run_id=run_id, is_child=False, state=cur_run.state, execution_mode=cur_run.execution_mode,
                            live_frames=p_live, seen_resource_seq=state.parent.seen_resource_seq)
                        for cid, batch in c_live.items():
                            if (c_cur := state.children.get(cid)) is not None:
                                c_snaps.append(ReplaySourceSnapshot(run_id=cid, is_child=True,
                                    state=str(c_cur.last_state_signature[0]) if c_cur.last_state_signature else RunState.RUNNING,
                                    execution_mode=c_cur.execution_mode, live_frames=batch, seen_resource_seq=c_cur.seen_resource_seq))
                    res = advance_run_replay_state(state, ReplayTransitionInput(p_snap, tuple(c_snaps), frozenset(revoked), bb_snap, bb_rev,
                        stop_at_interrupt, multiplex, max_live_buffer))
                    state, need_pg = res.next_state, res.need_catchup
                    for rcid in res.retire_child_ids:
                        sub_children.discard(rcid)
                        live_c.pop(rcid, None)
                        sub.remove_stream(run_stream_key(rcid))
                    for name, data in res.outgoing:
                        if await request.is_disconnected() or time.time() >= token_exp:
                            return
                        if name == "protocol":
                            yield f"id: {run_id}:{data['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(data["event"]))
                        else:
                            yield f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
                    if res.should_close:
                        break
                    now = time.monotonic()
                    if res.had_activity:
                        last_act = now
                    elif now - last_hb >= 10:
                        last_hb = now
                        yield ": heartbeat\n\n"
                    if now - last_act >= 60:
                        break
                    await db.rollback()
                    if need_pg:
                        continue
                    items = await sub.read(timeout=min(poll_s, 1.0, max(0.05, 10.0 - (now - last_hb)), max(0.05, 60.0 - (now - last_act)), max(0.01,
                        token_exp - time.time())))
                    if not items:
                        if time.monotonic() - last_pg >= poll_s:
                            need_pg = True
                        continue
                    for sk, payload in items:
                        if sk == main_key:
                            if payload.get("kind") == "ag_ui":
                                live_p.append(payload)
                            else:
                                need_pg = True
                        elif sk.startswith("ypoint:run_stream:"):
                            cid = sk.removeprefix("ypoint:run_stream:")
                            if payload.get("kind") == "ag_ui" and cid in state.children:
                                live_c.setdefault(cid, []).append(payload)
                            else:
                                need_pg = True
        finally:
            await db.rollback()
    return StreamingResponse(event_stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
