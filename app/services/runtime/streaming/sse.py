# -*- coding: utf-8 -*-
"""SSE 实时事件流与断线追赶。"""

from collections.abc import Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import json
import time
from typing import Any

from ag_ui.encoder import EventEncoder
from fastapi import Request
from fastapi.responses import StreamingResponse
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState
from app.core.security import is_active_tenant_member, utc_now
from app.core.tenant import TenantScopeMode, get_tenant_scope, tenant_scope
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
    register_blackboard_revision_hooks as register_blackboard_revision_hooks,
    run_stream_key,
    unregister_blackboard_revision_hooks as unregister_blackboard_revision_hooks,
)
from app.services.runtime.supervision import list_child_runs

SSE_AUTH_RECHECK_SECONDS, SSE_MAX_CATCHUP_BATCH, SSE_MAX_LIVE_BUFFER_FRAMES, SSE_PG_FALLBACK_POLL_SECONDS = 30.0, 200, 512, 2.0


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
    db: AsyncSession, *, owner_id: int, session_id: str, token_version: int, token_expires_at: float, expected_tenant_id: int | None = None
) -> bool:
    if time.time() >= token_expires_at:
        return False
    user, auth_session = await db.get(Admin, owner_id), await db.get(AuthSession, session_id)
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
    tid = expected_tenant_id if expected_tenant_id is not None else (scope.tenant_id if (scope := get_tenant_scope()).mode == TenantScopeMode.TENANT else None)
    return not (tid is not None and (getattr(auth_session, "active_tenant_id", None) != tid or not await is_active_tenant_member(db, tid, owner_id)))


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


def _is_final_terminal_frame(ev: Mapping[str, Any]) -> bool:
    return ev.get("type") == "RUN_ERROR" or (
        ev.get("type") == "RUN_FINISHED" and not (isinstance(o := ev.get("outcome"), Mapping) and o.get("type") == "interrupt")
    )


def _advance_single_source(cur: ReplaySourceCursor, snap: ReplaySourceSnapshot) -> tuple[ReplaySourceCursor, list[dict[str, Any]], bool, bool]:
    cursor, term_emitted, emitted, gap = cur.cursor, cur.terminal_frame_emitted, [], False

    def _accept(seq: int, ev: Mapping[str, Any]) -> None:
        nonlocal cursor, term_emitted
        if seq <= cursor:
            return
        is_final, cursor = _is_final_terminal_frame(ev), seq
        if is_final and term_emitted:
            return
        if is_final:
            term_emitted = True
        emitted.append({"sequence": seq, "event": dict(ev)})

    for item in snap.catchup_frames:
        if isinstance(ev := item.get("event"), Mapping):
            _accept(int(item.get("sequence", 0)), ev)
    for item in snap.live_frames:
        if isinstance(ev := item.get("event"), Mapping) and (seq := int(item.get("sequence", 0))) > cursor:
            if int(item.get("prev_seq", 0)) > cursor:
                gap = True
            else:
                _accept(seq, ev)
    next_res, drained = max(cur.seen_resource_seq, snap.seen_resource_seq), cur.terminal_drained
    if snap.state in TERMINAL_STATES and snap.catchup_performed and not snap.has_more_catchup:
        if (snap.latest_ag_ui_seq is None or cursor >= snap.latest_ag_ui_seq) and (snap.latest_resource_seq is None or next_res >= snap.latest_resource_seq):
            drained = True
    return (
        ReplaySourceCursor(
            cur.run_id,
            cursor,
            next_res,
            snap.state_signature if snap.state_event_payload is not None else cur.last_state_signature,
            term_emitted,
            drained,
            snap.execution_mode,
        ),
        emitted,
        gap or snap.has_more_catchup,
        bool(emitted or snap.published_artifact_ids or (snap.state_event_payload is not None and snap.state_signature != cur.last_state_signature)),
    )


def advance_run_replay_state(state: ReplayState, inp: ReplayTransitionInput) -> ReplayTransitionResult:
    max_live = max(1, int(inp.max_live_buffer))
    if len(inp.parent.live_frames) > max_live or any(len(c.live_frames) > max_live for c in inp.children):
        return ReplayTransitionResult(state, (), False, False, True, "slow_consumer", ())
    outgoing: list[tuple[str, dict[str, Any]]] = (
        [("agent.run-state", inp.parent.state_event_payload)]
        if (inp.parent.state_event_payload is not None and inp.parent.state_signature != state.parent.last_state_signature)
        else []
    )
    next_parent, p_emitted, need_catchup, had_activity = _advance_single_source(state.parent, inp.parent)
    stop = False
    for frame in p_emitted:
        outgoing.append(("protocol", frame))
        ev = frame["event"]
        if inp.stop_at_interrupt and ev.get("type") in ("RUN_FINISHED", "RUN_ERROR"):
            o = ev.get("outcome")
            is_del = (
                ev.get("type") == "RUN_FINISHED"
                and isinstance(o, Mapping)
                and o.get("type") == "interrupt"
                and isinstance(o.get("interrupts"), list)
                and bool(o["interrupts"])
                and all(isinstance(i, Mapping) and i.get("reason") == InterruptKind.DELEGATION for i in o["interrupts"])
            )
            if not (inp.multiplex_children and is_del):
                stop = True
    outgoing.extend(("agent.resource", {"artifactId": aid}) for aid in inp.parent.published_artifact_ids)
    next_children, completed, retire = dict(state.children), set(state.completed_child_ids), []
    for rid in sorted(inp.revoked_child_ids):
        next_children.pop(rid, None)
        completed.add(rid)
        retire.append(rid)
    parent_drained = inp.parent.state in TERMINAL_STATES and next_parent.terminal_drained
    for c_snap in inp.children:
        if (cid := c_snap.run_id) in completed or cid in inp.revoked_child_ids:
            continue
        c_cur = next_children.get(cid, ReplaySourceCursor(run_id=cid, execution_mode=c_snap.execution_mode))
        if c_snap.state_event_payload is not None and c_snap.state_signature != c_cur.last_state_signature:
            outgoing.append(("agent.subagent-state", c_snap.state_event_payload))
        next_c, c_emitted, c_need, c_act = _advance_single_source(c_cur, c_snap)
        need_catchup, had_activity = need_catchup or c_need, had_activity or c_act
        outgoing.extend(("agent.subagent-frame", {"runId": cid, "sequence": f["sequence"], "event": f["event"]}) for f in c_emitted)
        outgoing.extend(("agent.subagent-resource", {"runId": cid, "artifactId": aid}) for aid in c_snap.published_artifact_ids)
        if (c_snap.state in TERMINAL_STATES and next_c.terminal_drained) or (
            parent_drained and c_snap.execution_mode == RunExecutionMode.BACKGROUND.value and c_snap.state not in TERMINAL_STATES
        ):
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
    next_bb_fp, next_bb_rev = (
        state.last_blackboard_fingerprint,
        inp.blackboard_revision if inp.blackboard_revision is not None else state.last_blackboard_revision,
    )
    if isinstance(inp.blackboard_snapshot, dict) and (fp := str(inp.blackboard_snapshot.get("fingerprint") or "")) != next_bb_fp:
        outgoing.append(("agent.blackboard", inp.blackboard_snapshot))
        next_bb_fp, had_activity = fp, True
    should_close, reason = False, None
    if stop:
        should_close, reason = True, "stop_at_interrupt"
    elif inp.parent.state in TERMINAL_STATES:
        if next_parent.terminal_drained and not next_children and not need_catchup:
            should_close, reason = True, "terminal"
        elif not next_parent.terminal_drained:
            need_catchup = True
    return ReplayTransitionResult(
        ReplayState(next_parent, next_children, frozenset(completed), next_bb_fp, next_bb_rev),
        tuple(outgoing),
        need_catchup,
        had_activity,
        should_close,
        reason,
        tuple(dict.fromkeys(retire)),
    )


async def sync_source_events(
    db: AsyncSession, *, run_id: str, cursor: int, seen_resource_seq: int, latest_seq: int, latest_ag_ui_seq: int, max_frames: int = SSE_MAX_CATCHUP_BATCH
) -> tuple[list[dict[str, Any]], list[str], int, int, bool]:
    budget, frames = max(1, int(max_frames)), []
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
    has_more = bool(frames) and len(frames) >= budget and max(latest_ag_ui_seq, await buffered_tail_seq(run_id)) > cursor
    artifacts: list[str] = []
    if latest_seq > seen_resource_seq:
        for row in await replay_published_artifact_events(db, run_id, after=seen_resource_seq):
            seen_resource_seq = row.sequence
            if row.artifact_id:
                artifacts.append(row.artifact_id)
        seen_resource_seq = max(seen_resource_seq, latest_seq)
    return frames, artifacts, cursor, seen_resource_seq, has_more


async def _build_source_snapshot(
    db: AsyncSession,
    run: AgentRun,
    cur: ReplaySourceCursor | None,
    *,
    is_child: bool,
    seqs: Mapping[str, int],
    ag_counts: Mapping[str, int],
    intr_meta: Mapping[str, tuple[str, str]],
    live_frames: tuple[dict[str, Any], ...],
    max_frames: int,
) -> tuple[ReplaySourceSnapshot, bool]:
    iid, kind = intr_meta.get(run.id, (None, None))
    sig = (
        run.state,
        run.execution_phase,
        run.active_interrupt_kind,
        kind,
        int(run.task_list.get("revision") or 0) if isinstance(run.task_list, dict) else None,
    )
    payload = (
        RunOut.from_run(run, seqs.get(run.id, 0), interrupt_kind=kind, pending_interrupt_id=iid).model_dump(mode="json")
        if (cur is None or sig != cur.last_state_signature)
        else None
    )
    c_frames, c_arts, _cursor, seen_res, has_more = await sync_source_events(
        db,
        run_id=run.id,
        cursor=cur.cursor if cur else 0,
        seen_resource_seq=cur.seen_resource_seq if cur else 0,
        latest_seq=seqs.get(run.id, 0),
        latest_ag_ui_seq=ag_counts.get(run.id, 0),
        max_frames=max_frames,
    )
    lat_ag = await max_ag_ui_seq(db, run.id) if (run.state in TERMINAL_STATES and not has_more) else ag_counts.get(run.id, 0)
    lat_res = await get_event_seq(db, run.id) if (run.state in TERMINAL_STATES and not has_more) else seqs.get(run.id, 0)
    return ReplaySourceSnapshot(
        run.id, is_child, run.state, run.execution_mode, payload, sig, live_frames, tuple(c_frames), tuple(c_arts), seen_res, lat_ag, lat_res, has_more, True
    ), bool(c_frames or c_arts or payload is not None)


async def _pending_interrupt_meta(db: AsyncSession, run_ids: list[str]) -> dict[str, tuple[str, str]]:
    if not run_ids:
        return {}
    meta: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.id.desc())
        )
    ).all():
        meta.setdefault(rid, (iid, kind))
    return meta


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
    max_catchup_batch: int = SSE_MAX_CATCHUP_BATCH,
    max_live_buffer: int = SSE_MAX_LIVE_BUFFER_FRAMES,
    pg_poll_interval_seconds: float = SSE_PG_FALLBACK_POLL_SECONDS,
) -> StreamingResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    parsed_seq: int | None = None
    if last_event_id is not None:
        prefix, sep, value = last_event_id.rpartition(":")
        if sep != ":" or prefix != run_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        parsed_seq = int(value)
    cur_ag = max(await max_ag_ui_seq(db, run_id), await buffered_tail_seq(run_id))
    if parsed_seq is not None:
        if parsed_seq > cur_ag:
            logger.warning("SSE Last-Event-ID 越界回退 run_id={} last={} tail={}", run_id, parsed_seq, cur_ag)
        after = min(max(after, parsed_seq), cur_ag) if parsed_seq > cur_ag else max(after, parsed_seq)
    if after > cur_ag:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    init_res_seq = 0 if after == 0 else await get_event_seq(db, run_id)
    run_exec_mode = run.execution_mode
    session_id, token_ver, token_exp = request.state.auth_session_id, request.state.auth_token_version, request.state.auth_token_expires_at
    expected_tid, owner_id, multiplex, poll_s = (
        getattr(request.state, "tenant_id", None) or run.tenant_id,
        actor.id,
        (include_children and run.parent_run_id is None),
        max(0.05, float(pg_poll_interval_seconds)),
    )

    bind = getattr(db, "bind", None)
    pool_engine = bind if isinstance(bind, AsyncEngine) else None
    if pool_engine is not None:
        # 进入流推送前立即归还请求级数据库连接，避免响应头阶段或慢消费期间占用连接池。
        await db.rollback()

    @asynccontextmanager
    async def _poll_session():
        if pool_engine is not None:
            with tenant_scope(expected_tid):
                async with AsyncSession(pool_engine, expire_on_commit=False) as poll_db:
                    yield poll_db
            return
        await db.rollback()
        try:
            yield db
        finally:
            await db.rollback()

    async def _checked_run(poll_db: AsyncSession, *, auth: bool) -> AgentRun | None:
        if auth and not await verify_auth_session(
            poll_db, owner_id=owner_id, session_id=session_id, token_version=token_ver, token_expires_at=token_exp, expected_tenant_id=expected_tid
        ):
            return None
        try:
            current, _ = await get_accessible_run(poll_db, run_id, owner_id)
        except RunNotFoundError:
            return None
        return current if (not auth or await can_read_run(poll_db, current, owner_id)) else None

    async def event_stream():
        encoder = EventEncoder()
        state = ReplayState(parent=ReplaySourceCursor(run_id=run_id, cursor=after, seen_resource_seq=init_res_seq, execution_mode=run_exec_mode))
        live_p, live_c, sub_children = [], {}, set()
        last_act = last_hb = last_pg = time.monotonic()
        last_auth, need_pg, cur_run, main_key = None, True, run, run_stream_key(run_id)
        cur_state, cur_mode = RunState.RUNNING, run_exec_mode
        try:
            async with LiveStreamSubscription(subscribe_keys=(main_key,)) as sub:
                while not await request.is_disconnected() and time.time() < token_exp:
                    auth_due = last_auth is None or (time.monotonic() - last_auth) >= SSE_AUTH_RECHECK_SECONDS
                    p_live, live_p = tuple(live_p), []
                    c_live = {cid: tuple(b) for cid, b in live_c.items()}
                    live_c.clear()
                    revoked, c_snaps, bb_snap, bb_rev = set(), [], None, None
                    new_child_streams: list[str] = []
                    if auth_due or need_pg:
                        async with _poll_session() as poll_db:
                            if (checked := await _checked_run(poll_db, auth=auth_due)) is None:
                                break
                            cur_run = checked
                            cur_state, cur_mode = checked.state, checked.execution_mode
                            if auth_due:
                                last_auth = time.monotonic()
                            if need_pg:
                                children = [c for c in (await list_child_runs(poll_db, run_id) if multiplex else []) if c.id not in state.completed_child_ids]
                                all_ids = [run_id, *(c.id for c in children)]
                                seqs, ag_counts = await get_event_seqs(poll_db, all_ids), await max_ag_ui_seqs_batch(poll_db, all_ids)
                                intr_meta = await _pending_interrupt_meta(
                                    poll_db, [i for i, r in [(run_id, cur_run), *((c.id, c) for c in children)] if r.state == RunState.INTERRUPTED]
                                )
                                p_snap, any_act = await _build_source_snapshot(
                                    poll_db,
                                    cur_run,
                                    state.parent,
                                    is_child=False,
                                    seqs=seqs,
                                    ag_counts=ag_counts,
                                    intr_meta=intr_meta,
                                    live_frames=p_live,
                                    max_frames=max_catchup_batch,
                                )
                                space_cache: dict[str, bool | None] = {}
                                for child in children:
                                    if child.space_id is not None:
                                        if child.space_id not in space_cache:
                                            dec = await evaluate_run_access(poll_db, child, owner_id)
                                            space_cache[child.space_id] = dec.can_read if dec is not None else None
                                        readable = space_cache[child.space_id] if space_cache[child.space_id] is not None else (child.owner_id == owner_id)
                                    else:
                                        readable = await can_access_run_agent(poll_db, child.agent_id, owner_id)
                                    if not readable:
                                        revoked.add(child.id)
                                        continue
                                    if child.id not in sub_children and child.state not in TERMINAL_STATES:
                                        new_child_streams.append(child.id)
                                    cs, c_act = await _build_source_snapshot(
                                        poll_db,
                                        child,
                                        state.children.get(child.id),
                                        is_child=True,
                                        seqs=seqs,
                                        ag_counts=ag_counts,
                                        intr_meta=intr_meta,
                                        live_frames=c_live.pop(child.id, ()),
                                        max_frames=max_catchup_batch,
                                    )
                                    c_snaps.append(cs)
                                    any_act = any_act or c_act
                                if cur_run.parent_run_id is None and (bb_provs := iter_run_blackboard_providers()):
                                    bb_rev = await get_blackboard_revision(session_id=cur_run.session_id, project_id=cur_run.project_id)
                                    if state.last_blackboard_revision is None or any_act or p_live or bb_rev != state.last_blackboard_revision:
                                        for prov in bb_provs:
                                            if isinstance(s := await prov(poll_db, cur_run, owner_id), dict):
                                                bb_snap = s
                                                break
                                last_pg = time.monotonic()
                        for cid in new_child_streams:
                            # 使用 last_id="0-0" 避免快照到订阅窗口期漏掉新推入帧，重复序号由 _advance_single_source 幂等去重
                            await sub.add_stream(run_stream_key(cid), last_id="0-0")
                            sub_children.add(cid)
                    if not need_pg:
                        p_snap = ReplaySourceSnapshot(
                            run_id=run_id,
                            is_child=False,
                            state=cur_state,
                            execution_mode=cur_mode,
                            live_frames=p_live,
                            seen_resource_seq=state.parent.seen_resource_seq,
                        )
                        for cid, batch in c_live.items():
                            if (c_cur := state.children.get(cid)) is not None:
                                c_snaps.append(
                                    ReplaySourceSnapshot(
                                        run_id=cid,
                                        is_child=True,
                                        state=str(c_cur.last_state_signature[0]) if c_cur.last_state_signature else RunState.RUNNING,
                                        execution_mode=c_cur.execution_mode,
                                        live_frames=batch,
                                        seen_resource_seq=c_cur.seen_resource_seq,
                                    )
                                )
                    res = advance_run_replay_state(
                        state, ReplayTransitionInput(p_snap, tuple(c_snaps), frozenset(revoked), bb_snap, bb_rev, stop_at_interrupt, multiplex, max_live_buffer)
                    )
                    state, need_pg = res.next_state, res.need_catchup
                    for rcid in res.retire_child_ids:
                        sub_children.discard(rcid)
                        live_c.pop(rcid, None)
                        sub.remove_stream(run_stream_key(rcid))
                    for name, data in res.outgoing:
                        if await request.is_disconnected() or time.time() >= token_exp:
                            return
                        yield (
                            (f"id: {run_id}:{data['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(data["event"])))
                            if name == "protocol"
                            else f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
                        )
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
                    if need_pg:
                        continue
                    items = await sub.read(
                        timeout=min(poll_s, 1.0, max(0.05, 10.0 - (now - last_hb)), max(0.05, 60.0 - (now - last_act)), max(0.01, token_exp - time.time()))
                    )
                    if not items:
                        if time.monotonic() - last_pg >= poll_s:
                            need_pg = True
                        continue
                    for sk, payload in items:
                        if sk == main_key:
                            live_p.append(payload) if payload.get("kind") == "ag_ui" else (need_pg := True)
                        elif sk.startswith("loom:run_stream:"):
                            cid = sk.removeprefix("loom:run_stream:")
                            live_c.setdefault(cid, []).append(payload) if (payload.get("kind") == "ag_ui" and cid in state.children) else (need_pg := True)
        finally:
            if pool_engine is None:
                await db.rollback()

    return StreamingResponse(event_stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
