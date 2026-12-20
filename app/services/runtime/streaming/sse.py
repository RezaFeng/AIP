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
from app.services.runtime.attempts import (
    max_ag_ui_seq,
    max_ag_ui_seqs_batch,
    replay_ag_ui_frames,
    replay_published_artifact_events,
)
from app.services.runtime.contracts import evaluate_run_access, iter_run_blackboard_providers
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    RunNotFoundError,
    get_accessible_run,
    get_event_seq,
    get_event_seqs,
)
from app.services.runtime.supervision import list_child_runs
from app.services.runtime.streaming.ag_ui import EVENT_ADAPTER
from app.services.runtime.streaming.bus import (
    BlackboardRevisionBumper,
    BlackboardRevisionGetter,
    LiveStreamSubscription,
    buffered_tail_seq,
    bump_blackboard_scopes,
    get_blackboard_scopes_revision,
    read_buffered_frames_after,
    register_blackboard_revision_hooks as _bus_register_blackboard_revision_hooks,
    run_stream_key,
    unregister_blackboard_revision_hooks as _bus_unregister_blackboard_revision_hooks,
)

SSE_AUTH_RECHECK_SECONDS: float = 30.0
SSE_MAX_CATCHUP_BATCH: int = 200
SSE_MAX_LIVE_BUFFER_FRAMES: int = 512
SSE_PG_FALLBACK_POLL_SECONDS: float = 2.0


def register_blackboard_revision_hooks(
    *,
    getter: BlackboardRevisionGetter,
    bumper: BlackboardRevisionBumper,
) -> None:
    """注册外部黑板修订号覆写钩子（委派至 bus.py 单一真相源）。"""
    _bus_register_blackboard_revision_hooks(getter=getter, bumper=bumper)


def unregister_blackboard_revision_hooks() -> None:
    """注销外部黑板修订号覆写钩子，恢复默认 bus.py 跨进程总线实现。"""
    _bus_unregister_blackboard_revision_hooks()


async def bump_blackboard_revision(
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    redis_enabled: bool | None = None,
) -> int:
    """递增会话与/或项目工作区黑板修订号（委派至 bus.py 跨进程总线）。"""
    return await bump_blackboard_scopes(
        session_id=session_id,
        project_id=project_id,
        redis_enabled=redis_enabled,
    )


async def get_blackboard_revision(
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    redis_enabled: bool | None = None,
) -> int:
    """读取会话与/或项目工作区黑板当前聚合修订号（委派至 bus.py 跨进程总线）。"""
    return await get_blackboard_scopes_revision(
        session_id=session_id,
        project_id=project_id,
        redis_enabled=redis_enabled,
    )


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
    has_more_catchup: bool = False
    execution_mode: str = RunExecutionMode.SYNC.value


@dataclass(frozen=True, slots=True)
class ReplaySourceCursor:
    """单个运行来源（主运行或子运行）的独立不可变回放游标与终态去重状态。"""

    run_id: str
    cursor: int = 0
    seen_resource_seq: int = 0
    last_state_signature: tuple[Any, ...] | None = None
    terminal_frame_emitted: bool = False
    terminal_drained: bool = False
    execution_mode: str = RunExecutionMode.SYNC.value


@dataclass(frozen=True, slots=True)
class ReplaySourceSnapshot:
    """单个运行来源在本次纯状态转换中的已授权观测输入。"""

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
    """SSE 回放状态机的不可变状态（父子游标完全隔离）。"""

    parent: ReplaySourceCursor
    children: dict[str, ReplaySourceCursor] = field(default_factory=dict)
    completed_child_ids: frozenset[str] = frozenset()
    last_blackboard_fingerprint: str | None = None
    last_blackboard_revision: int | None = None


@dataclass(frozen=True, slots=True)
class ReplayTransitionInput:
    """纯回放状态转换输入：已授权有序帧、当前状态、撤权子流与慢消费者上限。"""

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
    """纯回放状态转换输出：待发送帧、更新后状态、追赶需求、关闭决策与退订子流。"""

    next_state: ReplayState
    outgoing: tuple[tuple[str, dict[str, Any]], ...]
    need_catchup: bool
    had_activity: bool
    should_close: bool
    close_reason: str | None
    retire_child_ids: tuple[str, ...]


def _task_list_revision(run: AgentRun) -> int | None:
    return int(run.task_list.get("revision") or 0) if isinstance(run.task_list, dict) else None


def _is_delegation_interrupt_finish(event: Mapping[str, Any]) -> bool:
    if event.get("type") != "RUN_FINISHED":
        return False
    outcome = event.get("outcome")
    if not isinstance(outcome, Mapping) or outcome.get("type") != "interrupt":
        return False
    interrupts = outcome.get("interrupts")
    return (
        isinstance(interrupts, list)
        and bool(interrupts)
        and all(isinstance(item, Mapping) and item.get("reason") == InterruptKind.DELEGATION for item in interrupts)
    )


def _is_final_terminal_frame(event: Mapping[str, Any]) -> bool:
    """判断是否为不可恢复的最终终态帧（排除可恢复的 interrupt RUN_FINISHED）。"""
    ev_type = event.get("type")
    if ev_type == "RUN_ERROR":
        return True
    if ev_type != "RUN_FINISHED":
        return False
    outcome = event.get("outcome")
    if isinstance(outcome, Mapping) and outcome.get("type") == "interrupt":
        return False
    return True


def _merge_source_frames(
    source_cursor: ReplaySourceCursor,
    *,
    catchup_frames: tuple[dict[str, Any], ...],
    live_frames: tuple[dict[str, Any], ...],
) -> tuple[list[dict[str, Any]], int, bool, bool]:
    """合并同一来源的追赶帧与实时帧：按序号严格去重保序，禁止重复发射终态帧，检测断层触发追赶。"""
    cursor = source_cursor.cursor
    terminal_emitted = source_cursor.terminal_frame_emitted
    emitted: list[dict[str, Any]] = []
    need_catchup = False

    def _accept(seq: int, ev: Mapping[str, Any]) -> None:
        nonlocal cursor, terminal_emitted
        if seq <= cursor:
            return
        is_final = _is_final_terminal_frame(ev)
        if is_final and terminal_emitted:
            cursor = seq
            return
        cursor = seq
        if is_final:
            terminal_emitted = True
        emitted.append({"sequence": seq, "event": dict(ev)})

    for item in catchup_frames:
        ev = item.get("event")
        if not isinstance(ev, Mapping):
            continue
        _accept(int(item.get("sequence", 0)), ev)

    for item in live_frames:
        ev = item.get("event")
        if not isinstance(ev, Mapping):
            continue
        seq = int(item.get("sequence", 0))
        prev_seq = int(item.get("prev_seq", 0))
        if seq <= cursor:
            continue
        if prev_seq > cursor:
            need_catchup = True
            continue
        _accept(seq, ev)

    return emitted, cursor, terminal_emitted, need_catchup


def advance_run_replay_state(
    state: ReplayState,
    inp: ReplayTransitionInput,
) -> ReplayTransitionResult:
    """纯函数 SSE 回放状态转换：消费已授权有序帧、独立推进父子游标并给出关闭与退订决策。"""
    max_live = max(1, int(inp.max_live_buffer))
    if len(inp.parent.live_frames) > max_live or any(len(c.live_frames) > max_live for c in inp.children):
        return ReplayTransitionResult(
            next_state=state,
            outgoing=(),
            need_catchup=False,
            had_activity=False,
            should_close=True,
            close_reason="slow_consumer",
            retire_child_ids=(),
        )

    outgoing: list[tuple[str, dict[str, Any]]] = []
    need_catchup = False
    had_activity = False
    stop_triggered = False

    p_snap = inp.parent
    p_cur = state.parent
    next_p_state_sig = p_cur.last_state_signature
    if p_snap.state_event_payload is not None and p_snap.state_signature != p_cur.last_state_signature:
        outgoing.append(("y-point.run-state", p_snap.state_event_payload))
        next_p_state_sig = p_snap.state_signature
        had_activity = True

    p_emitted, next_p_cursor, next_p_terminal_emitted, p_gap = _merge_source_frames(
        p_cur,
        catchup_frames=p_snap.catchup_frames,
        live_frames=p_snap.live_frames,
    )
    need_catchup = need_catchup or p_gap or p_snap.has_more_catchup
    if p_emitted:
        had_activity = True
        for frame in p_emitted:
            outgoing.append(("protocol", frame))
            if inp.stop_at_interrupt and frame["event"].get("type") in ("RUN_FINISHED", "RUN_ERROR"):
                if not (inp.multiplex_children and _is_delegation_interrupt_finish(frame["event"])):
                    stop_triggered = True

    if p_snap.published_artifact_ids:
        had_activity = True
        outgoing.extend(("y-point.resource", {"artifactId": aid}) for aid in p_snap.published_artifact_ids)

    next_p_seen_res = max(p_cur.seen_resource_seq, p_snap.seen_resource_seq)
    next_p_terminal_drained = p_cur.terminal_drained
    if p_snap.state in TERMINAL_STATES and p_snap.catchup_performed and not p_snap.has_more_catchup:
        ag_ui_caught_up = p_snap.latest_ag_ui_seq is None or next_p_cursor >= p_snap.latest_ag_ui_seq
        res_caught_up = p_snap.latest_resource_seq is None or next_p_seen_res >= p_snap.latest_resource_seq
        if ag_ui_caught_up and res_caught_up:
            next_p_terminal_drained = True

    next_parent = ReplaySourceCursor(
        run_id=p_cur.run_id,
        cursor=next_p_cursor,
        seen_resource_seq=next_p_seen_res,
        last_state_signature=next_p_state_sig,
        terminal_frame_emitted=next_p_terminal_emitted,
        terminal_drained=next_p_terminal_drained,
        execution_mode=p_snap.execution_mode,
    )

    next_children = dict(state.children)
    completed_children = set(state.completed_child_ids)
    retire_child_ids: list[str] = []

    for revoked_id in sorted(inp.revoked_child_ids):
        next_children.pop(revoked_id, None)
        completed_children.add(revoked_id)
        retire_child_ids.append(revoked_id)

    parent_terminal_drained = p_snap.state in TERMINAL_STATES and next_parent.terminal_drained

    for c_snap in inp.children:
        cid = c_snap.run_id
        if cid in completed_children or cid in inp.revoked_child_ids:
            continue
        c_cur = next_children.get(
            cid,
            ReplaySourceCursor(run_id=cid, cursor=0, execution_mode=c_snap.execution_mode),
        )
        is_detached_bg = (
            parent_terminal_drained
            and c_snap.execution_mode == RunExecutionMode.BACKGROUND.value
            and c_snap.state not in TERMINAL_STATES
        )
        next_c_state_sig = c_cur.last_state_signature
        if c_snap.state_event_payload is not None and c_snap.state_signature != c_cur.last_state_signature:
            outgoing.append(("y-point.subagent-state", c_snap.state_event_payload))
            next_c_state_sig = c_snap.state_signature
            had_activity = True

        c_emitted, next_c_cursor, next_c_terminal_emitted, c_gap = _merge_source_frames(
            c_cur,
            catchup_frames=c_snap.catchup_frames,
            live_frames=c_snap.live_frames,
        )
        need_catchup = need_catchup or c_gap or c_snap.has_more_catchup
        if c_emitted:
            had_activity = True
            outgoing.extend(
                (
                    "y-point.subagent-frame",
                    {"runId": cid, "sequence": frame["sequence"], "event": frame["event"]},
                )
                for frame in c_emitted
            )

        if c_snap.published_artifact_ids:
            had_activity = True
            outgoing.extend(
                ("y-point.subagent-resource", {"runId": cid, "artifactId": aid})
                for aid in c_snap.published_artifact_ids
            )

        next_c_seen_res = max(c_cur.seen_resource_seq, c_snap.seen_resource_seq)
        next_c_terminal_drained = c_cur.terminal_drained
        if c_snap.state in TERMINAL_STATES and c_snap.catchup_performed and not c_snap.has_more_catchup:
            c_ag_ui_ok = c_snap.latest_ag_ui_seq is None or next_c_cursor >= c_snap.latest_ag_ui_seq
            c_res_ok = c_snap.latest_resource_seq is None or next_c_seen_res >= c_snap.latest_resource_seq
            if c_ag_ui_ok and c_res_ok:
                next_c_terminal_drained = True

        if (c_snap.state in TERMINAL_STATES and next_c_terminal_drained) or is_detached_bg:
            next_children.pop(cid, None)
            completed_children.add(cid)
            retire_child_ids.append(cid)
        else:
            next_children[cid] = ReplaySourceCursor(
                run_id=cid,
                cursor=next_c_cursor,
                seen_resource_seq=next_c_seen_res,
                last_state_signature=next_c_state_sig,
                terminal_frame_emitted=next_c_terminal_emitted,
                terminal_drained=next_c_terminal_drained,
                execution_mode=c_snap.execution_mode,
            )

    if parent_terminal_drained and next_children:
        for cid, c_cur in list(next_children.items()):
            if c_cur.execution_mode == RunExecutionMode.BACKGROUND.value:
                next_children.pop(cid, None)
                completed_children.add(cid)
                retire_child_ids.append(cid)

    next_bb_fp = state.last_blackboard_fingerprint
    next_bb_rev = inp.blackboard_revision if inp.blackboard_revision is not None else state.last_blackboard_revision
    if isinstance(inp.blackboard_snapshot, dict):
        bb_fp = str(inp.blackboard_snapshot.get("fingerprint") or "")
        if bb_fp != next_bb_fp:
            outgoing.append(("y-point.blackboard", inp.blackboard_snapshot))
            next_bb_fp = bb_fp
            had_activity = True

    should_close = False
    close_reason: str | None = None
    if stop_triggered:
        should_close = True
        close_reason = "stop_at_interrupt"
    elif p_snap.state in TERMINAL_STATES:
        if next_parent.terminal_drained and not next_children and not need_catchup:
            should_close = True
            close_reason = "terminal"
        elif not next_parent.terminal_drained:
            need_catchup = True

    next_state = ReplayState(
        parent=next_parent,
        children=next_children,
        completed_child_ids=frozenset(completed_children),
        last_blackboard_fingerprint=next_bb_fp,
        last_blackboard_revision=next_bb_rev,
    )
    return ReplayTransitionResult(
        next_state=next_state,
        outgoing=tuple(outgoing),
        need_catchup=need_catchup,
        had_activity=had_activity,
        should_close=should_close,
        close_reason=close_reason,
        retire_child_ids=tuple(dict.fromkeys(retire_child_ids)),
    )


async def sync_tracker_events(
    db: AsyncSession,
    tracker: RunStreamTracker,
    run: AgentRun,
    *,
    latest_seq: int | None = None,
    latest_ag_ui_count: int | None = None,
    redis_enabled: bool = False,
    max_frames: int = SSE_MAX_CATCHUP_BATCH,
) -> tuple[list[dict], list[str], bool]:
    """有界消费流缓冲与 PG 折叠展开回放（单轮至多 max_frames 帧），并同步已发布产物通知。"""
    budget = max(1, int(max_frames))
    frames: list[dict] = []
    published_artifact_ids: list[str] = []
    had_activity = False
    tracker.has_more_catchup = False

    if len(frames) < budget:
        buffered = await read_buffered_frames_after(
            tracker.run_id,
            tracker.cursor,
            limit=budget - len(frames),
            redis_enabled=redis_enabled,
        )
        if buffered:
            had_activity = True
            for item in buffered:
                tracker.cursor = int(item["sequence"])
                frames.append({"sequence": tracker.cursor, "event": item["event"]})

    resolved_ag_ui = latest_ag_ui_count if latest_ag_ui_count is not None else await max_ag_ui_seq(db, tracker.run_id)
    resolved_seq = latest_seq if latest_seq is not None else await get_event_seq(db, tracker.run_id)
    pg_replayed = False
    if resolved_ag_ui > tracker.cursor and len(frames) < budget:
        pg_batch = await replay_ag_ui_frames(
            db,
            tracker.run_id,
            after=tracker.cursor,
            limit=min(500, budget - len(frames)),
        )
        if pg_batch:
            had_activity = True
            pg_replayed = True
            for item in pg_batch:
                tracker.cursor = int(item["sequence"])
                frames.append(item)

    if pg_replayed and len(frames) < budget:
        tail_buffered = await read_buffered_frames_after(
            tracker.run_id,
            tracker.cursor,
            limit=budget - len(frames),
            redis_enabled=redis_enabled,
        )
        if tail_buffered:
            had_activity = True
            for item in tail_buffered:
                tracker.cursor = int(item["sequence"])
                frames.append({"sequence": tracker.cursor, "event": item["event"]})

    buf_tail = await buffered_tail_seq(tracker.run_id, redis_enabled=redis_enabled)
    high_water = max(resolved_ag_ui, buf_tail)
    tracker.has_more_catchup = high_water > tracker.cursor

    if resolved_seq > tracker.seen_resource_seq:
        art_rows = await replay_published_artifact_events(db, tracker.run_id, after=tracker.seen_resource_seq)
        for art_row in art_rows:
            tracker.seen_resource_seq = art_row.sequence
            if art_row.artifact_id:
                published_artifact_ids.append(art_row.artifact_id)
                had_activity = True
        tracker.seen_resource_seq = max(tracker.seen_resource_seq, resolved_seq)

    if run.state in TERMINAL_STATES and not tracker.has_more_catchup:
        latest_ag_ui_after = await max_ag_ui_seq(db, tracker.run_id)
        latest_after = await get_event_seq(db, tracker.run_id)
        if tracker.cursor >= latest_ag_ui_after and tracker.seen_resource_seq >= latest_after:
            tracker.terminal_drained = True
        elif latest_ag_ui_after > tracker.cursor or latest_after > tracker.seen_resource_seq:
            tracker.has_more_catchup = True
    return frames, published_artifact_ids, had_activity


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
    """按 (sequence, prev_seq) 连续性零重复消费实时 AG-UI 1.0 帧（委派纯状态机去重逻辑）。"""
    src = ReplaySourceCursor(run_id=tracker.run_id, cursor=tracker.cursor)
    emitted, next_cursor, _term, need_pg_sync = _merge_source_frames(
        src,
        catchup_frames=(),
        live_frames=tuple(incoming),
    )
    tracker.cursor = next_cursor
    return emitted, need_pg_sync


def _state_signature(run: AgentRun, interrupt_kind: str | None) -> tuple[Any, ...]:
    return (
        run.state,
        run.execution_phase,
        run.active_interrupt_kind,
        interrupt_kind,
        _task_list_revision(run),
    )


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
    max_catchup_batch: int = SSE_MAX_CATCHUP_BATCH,
    max_live_buffer: int = SSE_MAX_LIVE_BUFFER_FRAMES,
    pg_poll_interval_seconds: float = SSE_PG_FALLBACK_POLL_SECONDS,
) -> StreamingResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    parsed_last_event_seq: int | None = None
    if last_event_id is not None:
        prefix, separator, value = last_event_id.rpartition(":")
        if separator != ":" or prefix != run_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        parsed_last_event_seq = int(value)
    current_ag_ui_seq = max(
        await max_ag_ui_seq(db, run_id),
        await buffered_tail_seq(run_id, redis_enabled=redis_enabled),
    )
    if parsed_last_event_seq is not None:
        if parsed_last_event_seq > current_ag_ui_seq:
            logger.warning(
                "SSE Last-Event-ID 游标越界，钳制回退至权威尾部继续追赶 run_id={} last_event_seq={} authoritative_seq={}",
                run_id,
                parsed_last_event_seq,
                current_ag_ui_seq,
            )
            after = min(max(after, parsed_last_event_seq), current_ag_ui_seq)
        else:
            after = max(after, parsed_last_event_seq)
    if after > current_ag_ui_seq:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    current_raw_seq = await get_event_seq(db, run_id)

    initial_seen_resource_seq = 0 if after == 0 else current_raw_seq
    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    expected_tenant_id = getattr(request.state, "tenant_id", None)
    if expected_tenant_id is None:
        expected_tenant_id = run.tenant_id
    owner_id = actor.id
    multiplex_children = include_children and run.parent_run_id is None
    poll_interval = max(0.05, float(pg_poll_interval_seconds))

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
        replay_state = ReplayState(
            parent=ReplaySourceCursor(
                run_id=run_id,
                cursor=after,
                seen_resource_seq=initial_seen_resource_seq,
                execution_mode=run.execution_mode,
            )
        )
        live_frames: list[dict[str, Any]] = []
        child_live_frames: dict[str, list[dict[str, Any]]] = {}
        subscribed_children: set[str] = set()
        last_activity = last_heartbeat = last_pg_poll_at = time.monotonic()
        last_auth_at: float | None = None
        need_pg_sync = True
        current_run = run
        current_state = run.state
        current_execution_mode = run.execution_mode
        main_key = run_stream_key(run_id)
        try:
            # 先订阅总线并截取高水位尾游标，再执行首次追赶读取，确保交错写入零漏帧且由状态机去重
            async with LiveStreamSubscription(
                subscribe_keys=(main_key,),
                redis_enabled=redis_enabled,
            ) as subscription:
                while not await request.is_disconnected():
                    if time.time() >= token_expires_at:
                        break

                    auth_due = last_auth_at is None or (time.monotonic() - last_auth_at) >= SSE_AUTH_RECHECK_SECONDS
                    if auth_due:
                        checked = await authorized_run()
                        if checked is None:
                            break
                        current_run = checked
                        current_state = checked.state
                        current_execution_mode = checked.execution_mode
                        last_auth_at = time.monotonic()
                        if not need_pg_sync:
                            await db.rollback()
                    elif need_pg_sync:
                        checked = await refresh_run()
                        if checked is None:
                            break
                        current_run = checked
                        current_state = checked.state
                        current_execution_mode = checked.execution_mode

                    parent_live_batch = tuple(live_frames)
                    live_frames.clear()
                    child_live_batches: dict[str, tuple[dict[str, Any], ...]] = {
                        cid: tuple(batch) for cid, batch in child_live_frames.items()
                    }
                    child_live_frames.clear()

                    revoked_children: set[str] = set()
                    child_snapshots: list[ReplaySourceSnapshot] = []
                    bb_snapshot: dict[str, Any] | None = None
                    bb_revision: int | None = None

                    if need_pg_sync:
                        child_runs = await list_child_runs(db, run_id) if multiplex_children else []
                        active_child_runs = [c for c in child_runs if c.id not in replay_state.completed_child_ids]
                        all_ids = [run_id, *(c.id for c in active_child_runs)]
                        seqs = await get_event_seqs(db, all_ids)
                        ag_ui_counts = await max_ag_ui_seqs_batch(db, all_ids)
                        interrupted_ids = [
                            *([] if current_run.state != RunState.INTERRUPTED else [run_id]),
                            *(c.id for c in active_child_runs if c.state == RunState.INTERRUPTED),
                        ]
                        interrupt_meta = await _pending_interrupt_meta(db, interrupted_ids)

                        main_iid, main_kind = interrupt_meta.get(run_id, (None, None))
                        main_sig = _state_signature(current_run, main_kind)
                        main_state_payload = (
                            RunOut.from_run(
                                current_run,
                                seqs.get(run_id, 0),
                                interrupt_kind=main_kind,
                                pending_interrupt_id=main_iid,
                            ).model_dump(mode="json")
                            if main_sig != replay_state.parent.last_state_signature
                            else None
                        )
                        p_tracker = RunStreamTracker(
                            run_id=run_id,
                            cursor=replay_state.parent.cursor,
                            seen_resource_seq=replay_state.parent.seen_resource_seq,
                            terminal_drained=replay_state.parent.terminal_drained,
                            execution_mode=current_run.execution_mode,
                        )
                        pg_frames, pg_artifacts, pg_activity = await sync_tracker_events(
                            db,
                            p_tracker,
                            current_run,
                            latest_seq=seqs.get(run_id, 0),
                            latest_ag_ui_count=ag_ui_counts.get(run_id, 0),
                            redis_enabled=redis_enabled,
                            max_frames=max_catchup_batch,
                        )
                        latest_p_ag_ui = (
                            await max_ag_ui_seq(db, run_id)
                            if current_run.state in TERMINAL_STATES and not p_tracker.has_more_catchup
                            else ag_ui_counts.get(run_id, 0)
                        )
                        latest_p_res = (
                            await get_event_seq(db, run_id)
                            if current_run.state in TERMINAL_STATES and not p_tracker.has_more_catchup
                            else seqs.get(run_id, 0)
                        )
                        parent_snapshot = ReplaySourceSnapshot(
                            run_id=run_id,
                            is_child=False,
                            state=current_run.state,
                            execution_mode=current_run.execution_mode,
                            state_event_payload=main_state_payload,
                            state_signature=main_sig,
                            live_frames=parent_live_batch,
                            catchup_frames=tuple(pg_frames),
                            published_artifact_ids=tuple(pg_artifacts),
                            seen_resource_seq=p_tracker.seen_resource_seq,
                            latest_ag_ui_seq=latest_p_ag_ui,
                            latest_resource_seq=latest_p_res,
                            has_more_catchup=p_tracker.has_more_catchup,
                            catchup_performed=True,
                        )

                        space_read_cache: dict[str, bool | None] = {}
                        any_pg_activity = bool(pg_activity or main_state_payload is not None)
                        parent_done_now = (
                            current_run.parent_run_id is None
                            and current_run.state in TERMINAL_STATES
                            and p_tracker.terminal_drained
                        )
                        for child in active_child_runs if multiplex_children else ():
                            cid = child.id
                            if child.space_id is not None:
                                if child.space_id not in space_read_cache:
                                    child_decision = await evaluate_run_access(db, child, owner_id)
                                    space_read_cache[child.space_id] = (
                                        child_decision.can_read if child_decision is not None else None
                                    )
                                cached_read = space_read_cache[child.space_id]
                                child_readable = cached_read if cached_read is not None else (child.owner_id == owner_id)
                            else:
                                child_readable = await can_access_run_agent(db, child.agent_id, owner_id)
                            if not child_readable:
                                revoked_children.add(cid)
                                continue

                            is_detached_bg_child = (
                                parent_done_now
                                and child.execution_mode == RunExecutionMode.BACKGROUND.value
                                and child.state not in TERMINAL_STATES
                            )
                            if cid not in subscribed_children and child.state not in TERMINAL_STATES and not is_detached_bg_child:
                                await subscription.add_stream(run_stream_key(cid), last_id=None)
                                subscribed_children.add(cid)

                            existing_c = replay_state.children.get(cid)
                            c_iid, c_kind = interrupt_meta.get(cid, (None, None))
                            c_sig = _state_signature(child, c_kind)
                            c_state_payload = (
                                RunOut.from_run(
                                    child,
                                    seqs.get(cid, 0),
                                    interrupt_kind=c_kind,
                                    pending_interrupt_id=c_iid,
                                ).model_dump(mode="json")
                                if existing_c is None or c_sig != existing_c.last_state_signature
                                else None
                            )
                            c_tracker = RunStreamTracker(
                                run_id=cid,
                                cursor=existing_c.cursor if existing_c is not None else 0,
                                seen_resource_seq=existing_c.seen_resource_seq if existing_c is not None else 0,
                                terminal_drained=existing_c.terminal_drained if existing_c is not None else False,
                                execution_mode=child.execution_mode,
                            )
                            c_frames, c_artifacts, c_activity = await sync_tracker_events(
                                db,
                                c_tracker,
                                child,
                                latest_seq=seqs.get(cid, 0),
                                latest_ag_ui_count=ag_ui_counts.get(cid, 0),
                                redis_enabled=redis_enabled,
                                max_frames=max_catchup_batch,
                            )
                            any_pg_activity = any_pg_activity or c_activity or (c_state_payload is not None)
                            latest_c_ag_ui = (
                                await max_ag_ui_seq(db, cid)
                                if child.state in TERMINAL_STATES and not c_tracker.has_more_catchup
                                else ag_ui_counts.get(cid, 0)
                            )
                            latest_c_res = (
                                await get_event_seq(db, cid)
                                if child.state in TERMINAL_STATES and not c_tracker.has_more_catchup
                                else seqs.get(cid, 0)
                            )
                            child_snapshots.append(
                                ReplaySourceSnapshot(
                                    run_id=cid,
                                    is_child=True,
                                    state=child.state,
                                    execution_mode=child.execution_mode,
                                    state_event_payload=c_state_payload,
                                    state_signature=c_sig,
                                    live_frames=child_live_batches.pop(cid, ()),
                                    catchup_frames=tuple(c_frames),
                                    published_artifact_ids=tuple(c_artifacts),
                                    seen_resource_seq=c_tracker.seen_resource_seq,
                                    latest_ag_ui_seq=latest_c_ag_ui,
                                    latest_resource_seq=latest_c_res,
                                    has_more_catchup=c_tracker.has_more_catchup,
                                    catchup_performed=True,
                                )
                            )

                        if current_run.parent_run_id is None:
                            bb_providers = iter_run_blackboard_providers()
                            if bb_providers:
                                current_bb_rev = await get_blackboard_revision(
                                    session_id=current_run.session_id,
                                    project_id=current_run.project_id,
                                    redis_enabled=redis_enabled,
                                )
                                bb_due = (
                                    replay_state.last_blackboard_revision is None
                                    or any_pg_activity
                                    or bool(parent_live_batch)
                                    or current_bb_rev != replay_state.last_blackboard_revision
                                )
                                bb_revision = current_bb_rev
                                if bb_due:
                                    for bb_provider in bb_providers:
                                        snap = await bb_provider(db, current_run, owner_id)
                                        if isinstance(snap, dict):
                                            bb_snapshot = snap
                                            break
                        last_pg_poll_at = time.monotonic()
                    else:
                        parent_snapshot = ReplaySourceSnapshot(
                            run_id=run_id,
                            is_child=False,
                            state=current_state,
                            execution_mode=current_execution_mode,
                            live_frames=parent_live_batch,
                            seen_resource_seq=replay_state.parent.seen_resource_seq,
                            catchup_performed=False,
                        )
                        for cid, c_batch in child_live_batches.items():
                            c_cur = replay_state.children.get(cid)
                            if c_cur is None:
                                continue
                            child_snapshots.append(
                                ReplaySourceSnapshot(
                                    run_id=cid,
                                    is_child=True,
                                    state=str(c_cur.last_state_signature[0]) if c_cur.last_state_signature else RunState.RUNNING,
                                    execution_mode=c_cur.execution_mode,
                                    live_frames=c_batch,
                                    seen_resource_seq=c_cur.seen_resource_seq,
                                    catchup_performed=False,
                                )
                            )

                    transition = advance_run_replay_state(
                        replay_state,
                        ReplayTransitionInput(
                            parent=parent_snapshot,
                            children=tuple(child_snapshots),
                            revoked_child_ids=frozenset(revoked_children),
                            blackboard_snapshot=bb_snapshot,
                            blackboard_revision=bb_revision,
                            stop_at_interrupt=stop_at_interrupt,
                            multiplex_children=multiplex_children,
                            max_live_buffer=max_live_buffer,
                        ),
                    )
                    replay_state = transition.next_state
                    need_pg_sync = transition.need_catchup
                    for retired_cid in transition.retire_child_ids:
                        subscribed_children.discard(retired_cid)
                        child_live_frames.pop(retired_cid, None)
                        subscription.remove_stream(run_stream_key(retired_cid))

                    for name, data in transition.outgoing:
                        if await request.is_disconnected() or time.time() >= token_expires_at:
                            return
                        if last_auth_at is None or (time.monotonic() - last_auth_at) >= SSE_AUTH_RECHECK_SECONDS:
                            checked = await authorized_run()
                            if checked is None:
                                return
                            current_run = checked
                            current_state = checked.state
                            current_execution_mode = checked.execution_mode
                            last_auth_at = time.monotonic()
                            await db.rollback()
                        if name == "protocol":
                            yield f"id: {run_id}:{data['sequence']}\n" + encoder.encode(
                                EVENT_ADAPTER.validate_python(data["event"])
                            )
                        else:
                            yield f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

                    if transition.should_close:
                        break

                    if time.time() >= token_expires_at:
                        break
                    now = time.monotonic()
                    if transition.had_activity:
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
                            poll_interval,
                            1.0,
                            max(0.05, 10.0 - (now - last_heartbeat)),
                            max(0.05, 60.0 - (now - last_activity)),
                            max(0.01, remaining_token),
                        )
                    )
                    if not stream_items:
                        if time.monotonic() - last_pg_poll_at >= poll_interval:
                            need_pg_sync = True
                        continue
                    for stream_key, payload in stream_items:
                        if stream_key == main_key:
                            if payload.get("kind") == "ag_ui":
                                live_frames.append(payload)
                                if len(live_frames) > max_live_buffer:
                                    break
                            else:
                                need_pg_sync = True
                        elif stream_key.startswith("ypoint:run_stream:"):
                            cid = stream_key.removeprefix("ypoint:run_stream:")
                            if payload.get("kind") == "ag_ui" and cid in replay_state.children:
                                buf = child_live_frames.setdefault(cid, [])
                                buf.append(payload)
                                if len(buf) > max_live_buffer:
                                    break
                            else:
                                need_pg_sync = True
        finally:
            await db.rollback()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
