# -*- coding: utf-8 -*-
"""会话协议适配层：游标分页消息、子代理线程聚合与运行/子代理提交。"""

from collections.abc import Sequence

from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession
from app.schemas.agent_session import (
    SessionApprovalPolicyOut,
    SessionFileOut,
    SessionMessageOut,
    SessionMessagesPageOut,
    SessionRunCreateIn,
    SessionRunSubmitIn,
    SubagentRunSubmitIn,
    SubagentRunSummaryOut,
    SubagentThreadDetailOut,
    SubagentThreadSummaryOut,
    SubagentThreadTurnOut,
)
from app.schemas.run import RunOut, compute_run_elapsed_ms
from app.services.agents.service import can_access_run_agent
from app.services.artifacts.context import load_message_artifacts, load_message_attachments
from app.services.artifacts.store import list_session_files_overview
from app.services.auth.approvals import session_policy_output
from app.services.runtime.attempts import load_ag_ui_frames_by_runs
from app.services.runtime.lifecycle import TERMINAL_STATES, drain_run_notifications, get_event_seq, get_event_seqs
from app.services.runtime.queries import load_run_presentation
from app.services.runtime.streaming.bus import notify_run_event
from app.services.runtime.streaming.sse import build_run_stream
from app.services.sessions.blackboard import batch_accessible_run_agents, build_session_blackboard_out, load_agent_names_map, register_session_blackboard_plugin
from app.services.sessions.delegation import compute_unseen_async_runs_for_main, create_user_subagent_run
from app.services.sessions.execution import create_session_run

__all__ = [
    "RESERVED_CLIENT_REQUEST_KEY_PREFIXES",
    "build_session_blackboard_out",
    "inherited_messages",
    "list_session_files",
    "list_session_subagent_threads",
    "load_session_message_details",
    "load_session_messages_page",
    "load_subagent_thread_detail",
    "register_session_blackboard_plugin",
    "submit_session_run",
    "submit_subagent_run",
    "validate_client_request_key",
]

RESERVED_CLIENT_REQUEST_KEY_PREFIXES = ("ws_task_notify:", "ws_task:", "sub:", "submsg:", "map:", "handoff:", "auto:", "inbox:")
REACTIVE_WAKEUP_PUBLIC_SUMMARY = "后台任务有新进展，系统已自动唤醒继续汇总。"


def validate_client_request_key(request_key: str) -> str:
    cleaned = (request_key or "").strip()
    if any(cleaned.lower().startswith(p) for p in RESERVED_CLIENT_REQUEST_KEY_PREFIXES):
        raise CustomException(status_code=422, custom_code=10006, detail="Idempotency-Key / request_key 不允许使用系统保留内部前缀")
    return cleaned


def public_session_message_content(*, role: MessageRole | str, content: str, trigger_source: str | None) -> str:
    return REACTIVE_WAKEUP_PUBLIC_SUMMARY if (role == MessageRole.USER and trigger_source == RunTriggerSource.REACTIVE_WAKEUP.value) else content


async def inherited_messages(db: AsyncSession, session_id: str, owner_id: int) -> list[dict]:
    return list(
        await db.scalar(
            select(AgentSession.branch_messages).where(AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0)
        )
        or []
    )


async def _load_pending_interrupt_pairs(db: AsyncSession, runs: Sequence[AgentRun]) -> dict[str, tuple[str, str]]:
    ids = [r.id for r in runs if r.state == RunState.INTERRUPTED]
    if not ids:
        return {}
    out: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
        )
    ).all():
        out.setdefault(str(rid), (str(iid), str(kind)))
    return out


async def _load_assistant_maps(
    db: AsyncSession, owner_id: int, run_ids: Sequence[str], *, include_turn_children: bool = False
) -> tuple[dict[str, str], dict[str, list[dict]]]:
    if not run_ids:
        return {}, {}
    msgs = list(
        (
            await db.scalars(
                select(AgentRunMessage).where(
                    AgentRunMessage.run_id.in_(list(run_ids)), AgentRunMessage.role == MessageRole.ASSISTANT, AgentRunMessage.is_deleted == 0
                )
            )
        ).all()
    )
    arts_by_msg = await load_message_artifacts(db, owner_id, msgs, include_turn_children=include_turn_children)
    return {m.run_id: m.content for m in msgs}, {m.run_id: arts_by_msg.get(m.id, []) for m in msgs}


async def _load_subagents_by_parent(db: AsyncSession, owner_id: int, parent_run_ids: list[str]) -> dict[str, list[dict]]:
    if not parent_run_ids:
        return {}
    children = list(
        (
            await db.scalars(
                select(AgentRun).where(AgentRun.parent_run_id.in_(parent_run_ids), AgentRun.is_deleted == 0).order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )
    if not children:
        return {}
    cids = [c.id for c in children]
    ag_names = await load_agent_names_map(db, [c.agent_id for c in children])
    ans_map, arts_map = await _load_assistant_maps(db, owner_id, cids)
    pres_map = await load_run_presentation(db, owner_id, cids)
    pend_map = await _load_pending_interrupt_pairs(db, children)

    groups: dict[tuple[str, str], list[AgentRun]] = {}
    for c in children:
        assert c.parent_run_id is not None
        groups.setdefault((c.parent_run_id, c.thread_id), []).append(c)
    grouped: dict[str, list[dict]] = {}
    for (parent_id, tid), grp in groups.items():
        first, latest = grp[0], grp[-1]
        lp = pres_map.get(latest.id, {})
        answer = next((ans_map[i.id] for i in reversed(grp) if ans_map.get(i.id)), "")
        reason = next((pres_map.get(i.id, {}).get("reasoning_content", "") for i in reversed(grp) if pres_map.get(i.id, {}).get("reasoning_content")), "")
        merged_arts: list[dict] = []
        seen_aid: set[str] = set()
        for item in grp:
            for art in arts_map.get(item.id, ()):
                aid = art.get("artifact_id") if isinstance(art, dict) else getattr(art, "artifact_id", None)
                if not aid or aid not in seen_aid:
                    if aid:
                        seen_aid.add(aid)
                    merged_arts.append(art)
        pend = pend_map.get(latest.id)
        grouped.setdefault(parent_id, []).append(
            SubagentRunSummaryOut(
                id=latest.id,
                thread_id=tid,
                agent_id=latest.agent_id,
                agent_name=ag_names.get(latest.agent_id) if latest.agent_id is not None else (latest.display_name or "临时子代理"),
                display_name=latest.display_name or first.display_name,
                workspace_mode=AgentWorkspaceMode(latest.workspace_mode or AgentWorkspaceMode.SHARED.value),
                trigger_source=RunTriggerSource(latest.trigger_source or RunTriggerSource.DELEGATION.value),
                execution_mode=RunExecutionMode(latest.execution_mode or RunExecutionMode.SYNC.value),
                state=RunState(latest.state),
                failure_code=latest.failure_code,
                interrupt_kind=InterruptKind(pend[1]) if pend else None,
                answer=answer,
                partial_content=lp.get("partial_content", ""),
                reasoning_content=reason,
                artifacts=merged_arts,
                create_time=first.create_time,
                started_at=latest.started_at,
                finished_at=latest.finished_at,
                elapsed_ms=compute_run_elapsed_ms(create_time=latest.create_time, started_at=latest.started_at, finished_at=latest.finished_at),
            ).model_dump(mode="json")
        )
    return grouped


async def list_session_files(db: AsyncSession, session: AgentSession, owner_id: int) -> list[SessionFileOut]:
    return [SessionFileOut.model_validate(item) for item in await list_session_files_overview(db, session.id, owner_id)]


async def list_session_subagent_threads(db: AsyncSession, session: AgentSession, owner_id: int) -> list[SubagentThreadSummaryOut]:
    runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(AgentRun.session_id == session.id, AgentRun.parent_run_id.is_not(None), AgentRun.is_deleted == 0)
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )
    if not runs:
        return []
    ag_names = await batch_accessible_run_agents(db, [int(r.agent_id) for r in runs if r.agent_id is not None], owner_id)
    visible = [r for r in runs if r.agent_id is None or int(r.agent_id) in ag_names]
    if not visible:
        return []
    threads: dict[str, list[AgentRun]] = {}
    for r in visible:
        threads.setdefault(r.thread_id, []).append(r)
    unseen = await compute_unseen_async_runs_for_main(db, session.id)
    unseen_by_tid: dict[str, list[AgentRun]] = {}
    for u in unseen:
        unseen_by_tid.setdefault(u.thread_id, []).append(u)
    tids = list(dict.fromkeys([g[-1].id for g in threads.values()] + [u.id for u in unseen]))
    ans_map, arts_map = await _load_assistant_maps(db, owner_id, tids, include_turn_children=False)
    pend_map = await _load_pending_interrupt_pairs(db, [g[-1] for g in threads.values()])
    out: list[SubagentThreadSummaryOut] = []
    for tid, grp in threads.items():
        first, latest = grp[0], grp[-1]
        t_unseen = unseen_by_tid.get(tid, [])
        delivs = {str(a.get("filename") or a.get("artifact_id") or ""): a for sr in (t_unseen or [latest]) for a in arts_map.get(sr.id, ())}
        pend = pend_map.get(latest.id)
        name = ag_names.get(latest.agent_id) if latest.agent_id is not None else (latest.display_name or "临时子代理")
        out.append(
            SubagentThreadSummaryOut(
                thread_id=tid,
                session_id=session.id,
                agent_id=latest.agent_id,
                agent_name=name,
                display_name=latest.display_name or first.display_name or name,
                workspace_mode=AgentWorkspaceMode(latest.workspace_mode or AgentWorkspaceMode.SHARED.value),
                latest_run_id=latest.id,
                latest_state=RunState(latest.state),
                latest_failure_code=latest.failure_code,
                interrupt_kind=InterruptKind(pend[1]) if pend else None,
                pending_interrupt_id=pend[0] if pend else None,
                turn_count=len(grp),
                user_turn_count=sum(1 for i in grp if i.trigger_source == RunTriggerSource.USER_DIRECT.value),
                latest_trigger_source=RunTriggerSource(latest.trigger_source or RunTriggerSource.DELEGATION.value),
                execution_mode=RunExecutionMode(latest.execution_mode or RunExecutionMode.SYNC.value),
                pending_main_sync_count=len(t_unseen),
                latest_deliverables=list(delivs.values()),
                latest_answer=(ans_map.get(latest.id) or "")[:400],
                created_at=first.create_time,
                updated_at=latest.update_time or latest.create_time,
                finished_at=latest.finished_at,
            )
        )
    return out


async def load_subagent_thread_detail(db: AsyncSession, session: AgentSession, thread_id: str, owner_id: int) -> SubagentThreadDetailOut:
    runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.session_id == session.id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.thread_id == thread_id,
                    AgentRun.parent_run_id.is_not(None),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )
    if not runs or (runs[-1].agent_id is not None and not await can_access_run_agent(db, runs[-1].agent_id, owner_id)):
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="子代理线程不存在")
    latest, rids = runs[-1], [r.id for r in runs]
    ag_name = (
        (await db.scalar(select(AgentConfig.name).where(AgentConfig.id == latest.agent_id)) if latest.agent_id is not None else None)
        or latest.display_name
        or "临时子代理"
    )
    all_msgs = list(
        (
            await db.scalars(
                select(AgentRunMessage)
                .where(AgentRunMessage.run_id.in_(rids), AgentRunMessage.owner_id == owner_id, AgentRunMessage.is_deleted == 0)
                .order_by(AgentRunMessage.id)
            )
        ).all()
    )
    u_msgs, a_msgs = [m for m in all_msgs if m.role == MessageRole.USER], [m for m in all_msgs if m.role == MessageRole.ASSISTANT]
    u_by_run, a_by_run = {m.run_id: m for m in u_msgs}, {m.run_id: m for m in a_msgs}
    atts_by_msg = await load_message_attachments(db, owner_id, [m.id for m in u_msgs])
    arts_by_msg = await load_message_artifacts(db, owner_id, a_msgs)
    pres_map = await load_run_presentation(db, owner_id, rids)
    seqs = await get_event_seqs(db, rids)
    pend_map = await _load_pending_interrupt_pairs(db, runs)
    frames_map = await load_ag_ui_frames_by_runs(db, rids)
    main_active = (
        await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.session_id == session.id,
                AgentRun.owner_id == owner_id,
                AgentRun.parent_run_id.is_(None),
                AgentRun.is_deleted == 0,
                AgentRun.state.not_in(TERMINAL_STATES),
            )
            .limit(1)
        )
        is not None
    )
    turns = [
        SubagentThreadTurnOut(
            run_id=r.id,
            parent_run_id=r.parent_run_id,
            trigger_source=RunTriggerSource(r.trigger_source or RunTriggerSource.DELEGATION.value),
            state=RunState(r.state),
            failure_code=r.failure_code,
            interrupt_kind=InterruptKind(p[1]) if (p := pend_map.get(r.id)) else None,
            pending_interrupt_id=p[0] if p else None,
            input_text=um.content if (um := u_by_run.get(r.id)) else "",
            answer=am.content if (am := a_by_run.get(r.id)) else "",
            partial_content=pres_map.get(r.id, {}).get("partial_content", ""),
            reasoning_content=pres_map.get(r.id, {}).get("reasoning_content", ""),
            task_list=r.task_list,
            attachments=atts_by_msg.get(um.id, []) if um else [],
            artifacts=arts_by_msg.get(am.id, []) if am else [],
            frames=frames_map.get(r.id, []),
            event_seq=seqs.get(r.id, 0),
            created_at=r.create_time,
            started_at=r.started_at,
            finished_at=r.finished_at,
            elapsed_ms=compute_run_elapsed_ms(create_time=r.create_time, started_at=r.started_at, finished_at=r.finished_at),
        )
        for r in runs
    ]
    ws_val = latest.workspace_mode or AgentWorkspaceMode.SHARED.value
    lp = pend_map.get(latest.id)
    return SubagentThreadDetailOut(
        thread_id=thread_id,
        session_id=session.id,
        agent_id=latest.agent_id,
        agent_name=ag_name,
        display_name=latest.display_name or runs[0].display_name or ag_name,
        workspace_mode=AgentWorkspaceMode(ws_val),
        latest_state=RunState(latest.state),
        latest_run_id=latest.id,
        execution_mode=RunExecutionMode(latest.execution_mode or RunExecutionMode.SYNC.value),
        pending_main_sync_count=sum(1 for u in await compute_unseen_async_runs_for_main(db, session.id) if u.thread_id == thread_id),
        interrupt_kind=InterruptKind(lp[1]) if lp else None,
        pending_interrupt_id=lp[0] if lp else None,
        main_run_active=main_active,
        can_steer=(latest.state not in TERMINAL_STATES and latest.state != RunState.CANCEL_REQUESTED),
        can_send_message=(not session.archived and latest.state in TERMINAL_STATES and (ws_val != AgentWorkspaceMode.SHARED.value or not main_active)),
        turns=turns,
    )


async def _build_session_message_items(db: AsyncSession, session_id: str, owner_id: int, messages: Sequence[AgentRunMessage]) -> list[SessionMessageOut]:
    if not messages:
        return []
    rids = list({m.run_id for m in messages})
    atts = await load_message_attachments(db, owner_id, [m.id for m in messages])
    arts = await load_message_artifacts(db, owner_id, list(messages), include_turn_children=True)
    pres = await load_run_presentation(db, owner_id, rids)
    subs = await _load_subagents_by_parent(db, owner_id, rids)
    labels = {
        row.id: row
        for row in (
            await db.execute(
                select(
                    AgentRun.id,
                    AgentRun.agent_id,
                    AgentRun.trigger_source,
                    AgentRun.handoff_from_run_id,
                    AgentRun.handoff_reason,
                    AgentRun.model_id,
                    AgentRun.task_list,
                    AgentRun.mentioned_agent_ids,
                    AgentRun.create_time,
                    AgentRun.started_at,
                    AgentRun.finished_at,
                    ModelCatalog.display_name,
                    ProviderConnection.name.label("provider_name"),
                )
                .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
                .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                .where(AgentRun.id.in_(rids))
            )
        ).all()
    }
    ho_ids = sorted({str(r.handoff_from_run_id) for r in labels.values() if r.handoff_from_run_id})
    ho_ag = {r.id: r.agent_id for r in (await db.execute(select(AgentRun.id, AgentRun.agent_id).where(AgentRun.id.in_(ho_ids)))).all()} if ho_ids else {}
    ag_names = await load_agent_names_map(
        db,
        [
            *(r.agent_id for r in labels.values()),
            *ho_ag.values(),
            *(int(m) for r in labels.values() for m in (r.mentioned_agent_ids or ()) if isinstance(m, int) and m > 0),
        ],
    )
    items: list[SessionMessageOut] = []
    for m in messages:
        lbl = labels.get(m.run_id)
        trig = lbl.trigger_source if (lbl and lbl.trigger_source) else None
        ho_aid = ho_ag.get(lbl.handoff_from_run_id) if (lbl and lbl.handoff_from_run_id) else None
        pm = pres.get(m.run_id, {})
        items.append(
            SessionMessageOut(
                id=str(m.id),
                run_id=m.run_id,
                trigger_source=RunTriggerSource(trig) if trig else None,
                role=MessageRole(m.role),
                content=public_session_message_content(role=m.role, content=m.content, trigger_source=trig),
                created_at=m.create_time,
                run_started_at=lbl.started_at if lbl else None,
                run_finished_at=lbl.finished_at if lbl else None,
                elapsed_ms=compute_run_elapsed_ms(create_time=lbl.create_time, started_at=lbl.started_at, finished_at=lbl.finished_at) if lbl else None,
                agent_id=lbl.agent_id if lbl else None,
                agent_name=ag_names.get(lbl.agent_id) if (lbl and lbl.agent_id is not None) else None,
                handoff_from_run_id=lbl.handoff_from_run_id if lbl else None,
                handoff_from_agent_name=ag_names.get(ho_aid) if ho_aid is not None else None,
                handoff_reason=lbl.handoff_reason if lbl else None,
                model_id=lbl.model_id if lbl else None,
                model_name=lbl.display_name if lbl else None,
                provider_name=lbl.provider_name if lbl else None,
                task_list=lbl.task_list if lbl else None,
                attachments=atts.get(m.id, []),
                artifacts=arts.get(m.id, []),
                subagents=subs.get(m.run_id, []),
                mentioned_agents=[
                    {"id": int(mid), "name": ag_names.get(int(mid), f"Agent #{mid}")}
                    for mid in (lbl.mentioned_agent_ids if (m.role == MessageRole.USER and lbl and lbl.mentioned_agent_ids) else ())
                    if isinstance(mid, int) and mid > 0
                ],
                reasoning_content=pm.get("reasoning_content", ""),
                partial_content=pm.get("partial_content", ""),
                run_state=pm.get("run_state"),
                failure_code=pm.get("failure_code"),
            )
        )
    return items


async def load_session_message_details(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    before_message_id: int | None = None,
    limit: int | None = None,
    preloaded_messages: Sequence[AgentRunMessage] | None = None,
) -> dict:
    if preloaded_messages is not None:
        msgs = list(preloaded_messages)
    else:
        stmt = (
            select(AgentRunMessage)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                AgentRun.owner_id == owner_id,
                AgentRun.session_id == session_id,
                AgentRun.parent_run_id.is_(None),
                AgentRun.is_deleted == 0,
                AgentRunMessage.owner_id == owner_id,
            )
        )
        if before_message_id is not None:
            stmt = stmt.where(AgentRunMessage.id < before_message_id)
        msgs = (
            list(reversed((await db.scalars(stmt.order_by(AgentRunMessage.id.desc()).limit(limit))).all()))
            if limit is not None
            else list((await db.scalars(stmt.order_by(AgentRunMessage.id))).all())
        )
    built = await _build_session_message_items(db, session_id, owner_id, msgs)
    return {str(m.ag_ui_message_id or m.id): item.model_dump(mode="json", exclude={"content", "role"}) for m, item in zip(msgs, built)}


async def load_session_messages_page(
    db: AsyncSession,
    session: AgentSession,
    owner_id: int,
    *,
    before: str | None = None,
    limit: int = 50,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionMessagesPageOut:
    before_id: int | None = None
    if before is not None:
        if not before.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_CURSOR", detail="消息游标无效")
        before_id = int(before)
    prefix = await inherited_messages(db, session.id, owner_id) if session.source_run_id else []
    stmt = (
        select(AgentRunMessage)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.session_id == session.id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
            AgentRunMessage.owner_id == owner_id,
        )
    )
    if before_id is not None:
        stmt = stmt.where(AgentRunMessage.id < before_id)
    fetched = list((await db.scalars(stmt.order_by(AgentRunMessage.id.desc()).limit(limit + 1))).all())
    has_more, page_rows = len(fetched) > limit, list(reversed(fetched[:limit]))
    items: list[SessionMessageOut] = []
    if not has_more and before_id is None and prefix:
        for inh in prefix:
            if (rv := inh.get("role")) in (MessageRole.USER, MessageRole.ASSISTANT):
                rt = inh.get("trigger_source")
                te = RunTriggerSource(rt) if isinstance(rt, str) and rt else None
                items.append(
                    SessionMessageOut(
                        id=str(inh.get("id") or ""),
                        inherited=True,
                        trigger_source=te,
                        role=MessageRole(rv),
                        content=public_session_message_content(role=rv, content=str(inh.get("content") or ""), trigger_source=te.value if te else None),
                    )
                )
    items.extend(await _build_session_message_items(db, session.id, owner_id, page_rows))
    return SessionMessagesPageOut(
        items=items,
        next_cursor=str(page_rows[0].id) if has_more and page_rows else None,
        has_more=has_more,
        inherited_message_count=len(prefix),
        session_version=session.version,
        approval_policy=SessionApprovalPolicyOut.model_validate(session_policy_output(session, run_settings=run_settings)),
    )


async def _run_or_sse(run: AgentRun, request: Request, actor: Admin, db: AsyncSession, *, include_children: bool) -> StreamingResponse | RunOut:
    seq = await get_event_seq(db, run.id)
    if include_children:
        await notify_run_event(run.id, seq)
        await drain_run_notifications(db)
    if "text/event-stream" in (request.headers.get("accept") or "").lower():
        resp = await build_run_stream(run.id, request, actor, db, after=0, include_children=include_children)
        resp.headers["X-Y-Point-Run-ID"], resp.headers["X-Y-Point-After"] = run.id, "0"
        return resp
    return RunOut.from_run(run, seq)


async def submit_session_run(
    session_id: str,
    body: SessionRunSubmitIn,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    idempotency_key: str,
    expected_session_version: int | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> StreamingResponse | RunOut:
    draft = SessionRunCreateIn(**body.model_dump(), request_key=validate_client_request_key(idempotency_key), expected_session_version=expected_session_version)
    run = await create_session_run(session_id, draft, actor, db, artifact_settings=artifact_settings, mcp_settings=mcp_settings, run_settings=run_settings)
    return await _run_or_sse(run, request, actor, db, include_children=True)


async def submit_subagent_run(
    session: AgentSession,
    thread_id: str,
    body: SubagentRunSubmitIn,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    idempotency_key: str,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> StreamingResponse | RunOut:
    run = await create_user_subagent_run(
        db,
        session,
        thread_id,
        body,
        actor,
        idempotency_key=validate_client_request_key(idempotency_key),
        artifact_settings=artifact_settings,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
    )
    return await _run_or_sse(run, request, actor, db, include_children=False)
