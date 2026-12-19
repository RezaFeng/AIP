# -*- coding: utf-8 -*-
"""个人与项目工作区结构化协作黑板唯一构建器（批量鉴权、单次收件箱查询与 SSE 黑板提供者）。"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.governance import GrantAccessLevel, ResourceType
from app.core.enums.run import InterruptState, RunExecutionPhase, RunState
from app.core.tenant import require_current_tenant_id
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.blackboard import (
    BlackboardRelatedTopicOut,
    BlackboardSharedFileOut,
    BlackboardSignalItemOut,
    BlackboardSnapshotOut,
    BlackboardTaskItemOut,
    blackboard_timestamp_seconds,
    classify_blackboard_task_status,
    compute_blackboard_fingerprint,
    max_blackboard_timestamp,
    normalize_topic_digest,
    render_blackboard_prompt_markdown,
    safe_interrupt_kind,
)
from app.schemas.task_list import summarize_task_list_progress
from app.services.artifacts.access import safe_input_filename
from app.services.artifacts.store import list_session_files_overview
from app.services.auth.grants import load_effective_grants, resolve_principal_context
from app.services.projects.files import load_active_project_file_items
from app.services.projects.service import get_project_names_map
from app.services.runtime.contracts import register_run_blackboard_provider
from app.services.runtime.lifecycle import TERMINAL_STATES
from app.services.sessions.delegation import compute_unseen_async_runs_for_main
from app.services.sessions.inbox import (
    INBOX_STATE_CLAIMED,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_DISPATCHED,
    INBOX_STATE_PENDING,
    format_inbox_event_summary,
)
from app.services.sessions.service import SESSION_PLUGIN_NAME

_BLACKBOARD_MAX_RELATED_TOPICS = 12
_BLACKBOARD_MAX_SHARED_FILES = 20
_BLACKBOARD_MAX_PENDING_SIGNALS = 10
_BLACKBOARD_MAX_RECENT_CONSUMED_SIGNALS = 4
_ALLOWED_AGENT_GRANT_LEVELS: frozenset[str] = frozenset(
    {
        GrantAccessLevel.USE.value,
        GrantAccessLevel.MANAGE.value,
    }
)


async def batch_accessible_run_agents(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    space_id: str | None = None,
) -> dict[int, str]:
    """单次批量加载当前用户有权查看运行历史的 AgentConfig，返回 {agent_id: name}，消除循环 N+1。"""
    unique_ids = sorted({int(aid) for aid in agent_ids if aid is not None})
    if not unique_ids:
        return {}
    agents = list((await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(unique_ids)))).all())
    allowed_names: dict[int, str] = {}
    need_grant_by_tenant: dict[int, list[AgentConfig]] = {}
    for agent in agents:
        if agent.owner_id == actor_id:
            allowed_names[int(agent.id)] = str(agent.name)
        elif agent.is_deleted == 0:
            resolved_tid = int(agent.tenant_id) if agent.tenant_id is not None else require_current_tenant_id()
            need_grant_by_tenant.setdefault(resolved_tid, []).append(agent)

    for tenant_id, group in need_grant_by_tenant.items():
        ctx = await resolve_principal_context(db, tenant_id=tenant_id, user_id=actor_id, space_id=space_id)
        grants = await load_effective_grants(
            db,
            ctx,
            ResourceType.AGENT,
            [int(agent.id) for agent in group],
        )
        granted_ids = {int(g.resource_id) for g in grants if g.access_level in _ALLOWED_AGENT_GRANT_LEVELS}
        for agent in group:
            if int(agent.id) in granted_ids:
                allowed_names[int(agent.id)] = str(agent.name)
    return allowed_names


async def build_session_blackboard_out(
    db: AsyncSession,
    session: AgentSession,
    actor_id: int,
    *,
    exclude_run_id: str | None = None,
) -> BlackboardSnapshotOut:
    """聚合默认个人会话或项目工作区会话的结构化协作黑板快照（零 N+1，合并收件箱计数与列表查询）。"""
    is_project = session.project_id is not None
    scope_kind = "project" if is_project else "session"
    project_name: str | None = None
    if session.project_id is not None:
        project_names = await get_project_names_map(db, actor_id, [session.project_id])
        project_name = project_names.get(session.project_id)

    now = shanghai_now(naive=True)

    # 1. 当前会话未结束子代理 + 待同步异步完成子代理（批量授权校验消除 can_access_run_agent N+1）
    active_subagents = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.session_id == session.id,
                    AgentRun.parent_run_id.is_not(None),
                    AgentRun.state.not_in(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.update_time.desc(), AgentRun.create_time.desc(), AgentRun.id.desc())
            )
        ).all()
    )
    unseen_subagents = await compute_unseen_async_runs_for_main(db, session.id)
    unseen_ids = {r.id for r in unseen_subagents}
    merged_subagents_map: dict[str, AgentRun] = {r.id: r for r in active_subagents}
    for u_run in unseen_subagents:
        merged_subagents_map.setdefault(u_run.id, u_run)
    candidate_subagents = list(merged_subagents_map.values())

    subagent_agent_ids = sorted({int(r.agent_id) for r in candidate_subagents if r.agent_id is not None})
    allowed_agent_names = await batch_accessible_run_agents(db, subagent_agent_ids, actor_id)
    visible_subagents = [r for r in candidate_subagents if r.agent_id is None or int(r.agent_id) in allowed_agent_names]

    # 2. 同项目其他活跃主运行（仅项目工作区）
    peer_project_runs: list[AgentRun] = []
    if session.project_id is not None:
        peer_conds = [
            AgentRun.project_id == session.project_id,
            AgentRun.owner_id == actor_id,
            AgentRun.space_id.is_(None),
            AgentRun.parent_run_id.is_(None),
            AgentRun.session_id != session.id,
            AgentRun.state.not_in(TERMINAL_STATES),
            AgentRun.is_deleted == 0,
        ]
        if exclude_run_id is not None:
            peer_conds.append(AgentRun.id != exclude_run_id)
        peer_project_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(*peer_conds)
                    .order_by(AgentRun.update_time.desc(), AgentRun.create_time.desc(), AgentRun.id.desc())
                )
            ).all()
        )

    # 3. 项目兄弟话题（仅项目工作区）
    sibling_sessions: list[AgentSession] = []
    topics_overflow_count = 0
    if session.project_id is not None:
        sib_conds = [
            AgentSession.project_id == session.project_id,
            AgentSession.owner_id == actor_id,
            AgentSession.space_id.is_(None),
            AgentSession.id != session.id,
            AgentSession.is_deleted == 0,
            AgentSession.archived.is_(False),
            AgentSession.automation_id.is_(None),
        ]
        sib_rows = (
            await db.execute(
                select(
                    AgentSession,
                    func.count(AgentSession.id).over().label("total_siblings"),
                )
                .where(*sib_conds)
                .order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
                .limit(_BLACKBOARD_MAX_RELATED_TOPICS)
            )
        ).all()
        total_siblings = int(sib_rows[0][1]) if sib_rows else 0
        sibling_sessions = [row[0] for row in sib_rows]
        topics_overflow_count = max(0, total_siblings - len(sibling_sessions))

    all_task_runs = [*visible_subagents, *peer_project_runs]
    agent_names: dict[int, str] = dict(allowed_agent_names)
    missing_agent_ids = sorted(
        {
            int(aid)
            for aid in (
                *(r.agent_id for r in peer_project_runs),
                *(s.agent_id for s in sibling_sessions),
            )
            if aid is not None and int(aid) not in agent_names
        }
    )
    if missing_agent_ids:
        for aid, aname in (
            await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(missing_agent_ids)))
        ).all():
            agent_names[int(aid)] = str(aname)

    interrupted_ids = [r.id for r in all_task_runs if r.state == RunState.INTERRUPTED]
    pending_interrupts: dict[str, str] = {}
    if interrupted_ids:
        for rid, kind in (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            )
        ).all():
            pending_interrupts.setdefault(str(rid), str(kind))

    peer_session_titles: dict[str, str] = {s.id: s.title for s in sibling_sessions}
    missing_peer_sids = sorted({r.session_id for r in peer_project_runs if r.session_id and r.session_id not in peer_session_titles})
    if missing_peer_sids:
        for sid, title in (
            await db.execute(
                select(AgentSession.id, AgentSession.title).where(
                    AgentSession.id.in_(missing_peer_sids),
                    AgentSession.owner_id == actor_id,
                    AgentSession.is_deleted == 0,
                )
            )
        ).all():
            peer_session_titles[str(sid)] = str(title)

    active_tasks: list[BlackboardTaskItemOut] = []
    for run in visible_subagents:
        actor_name = (
            agent_names.get(int(run.agent_id), f"智能体#{run.agent_id}")
            if run.agent_id is not None
            else (run.display_name or "临时子代理")
        )
        intr_kind = safe_interrupt_kind(pending_interrupts.get(run.id) or run.active_interrupt_kind)
        status_kind, status_label = classify_blackboard_task_status(run.state, run.execution_phase, intr_kind)
        active_tasks.append(
            BlackboardTaskItemOut(
                run_id=run.id,
                session_id=run.session_id,
                thread_id=run.thread_id,
                relation="subagent",
                agent_id=run.agent_id,
                actor_name=actor_name,
                title=(run.display_name or actor_name)[:128],
                state=RunState(run.state),
                execution_phase=run.execution_phase or RunExecutionPhase.QUEUED.value,
                interrupt_kind=intr_kind,
                status_kind=status_kind,
                status_label=status_label,
                progress_summary=summarize_task_list_progress(run.task_list, max_in_progress=1),
                pending_sync=run.id in unseen_ids,
                updated_at=run.finished_at or run.update_time or run.create_time or now,
            )
        )
    for run in peer_project_runs:
        actor_name = agent_names.get(int(run.agent_id), f"智能体#{run.agent_id}") if run.agent_id is not None else "默认主控"
        intr_kind = safe_interrupt_kind(pending_interrupts.get(run.id) or run.active_interrupt_kind)
        status_kind, status_label = classify_blackboard_task_status(run.state, run.execution_phase, intr_kind)
        title = (run.display_name or peer_session_titles.get(run.session_id or "", "") or actor_name)[:128]
        active_tasks.append(
            BlackboardTaskItemOut(
                run_id=run.id,
                session_id=run.session_id,
                thread_id=run.thread_id,
                relation="peer_project",
                agent_id=run.agent_id,
                actor_name=actor_name,
                title=title,
                state=RunState(run.state),
                execution_phase=run.execution_phase or RunExecutionPhase.QUEUED.value,
                interrupt_kind=intr_kind,
                status_kind=status_kind,
                status_label=status_label,
                progress_summary=summarize_task_list_progress(run.task_list, max_in_progress=1),
                pending_sync=False,
                updated_at=run.update_time or run.create_time or now,
            )
        )
    active_tasks.sort(
        key=lambda item: (
            1 if item.pending_sync else 0,
            0 if item.relation == "subagent" else 1,
            -blackboard_timestamp_seconds(item.updated_at),
            item.run_id,
        )
    )

    # 4. 收件箱待消费计数 + 待消费列表合并为单次 SQL 查询，再补充最近已消费信号
    pending_result = (
        await db.execute(
            select(
                SessionInboxEvent,
                func.count(SessionInboxEvent.id).over().label("total_pending"),
            )
            .where(
                SessionInboxEvent.session_id == session.id,
                SessionInboxEvent.state.in_((INBOX_STATE_PENDING, INBOX_STATE_CLAIMED, INBOX_STATE_DISPATCHED)),
                SessionInboxEvent.is_deleted == 0,
            )
            .order_by(SessionInboxEvent.create_time.desc(), SessionInboxEvent.id.desc())
            .limit(_BLACKBOARD_MAX_PENDING_SIGNALS)
        )
    ).all()
    pending_inbox_count = int(pending_result[0][1]) if pending_result else 0
    pending_rows = [row[0] for row in pending_result]

    consumed_rows = list(
        (
            await db.scalars(
                select(SessionInboxEvent)
                .where(
                    SessionInboxEvent.session_id == session.id,
                    SessionInboxEvent.state == INBOX_STATE_CONSUMED,
                    SessionInboxEvent.is_deleted == 0,
                )
                .order_by(SessionInboxEvent.update_time.desc(), SessionInboxEvent.id.desc())
                .limit(_BLACKBOARD_MAX_RECENT_CONSUMED_SIGNALS)
            )
        ).all()
    )
    pending_signals: list[BlackboardSignalItemOut] = [
        BlackboardSignalItemOut(
            id=ev.id,
            source_kind=ev.source_kind,
            source_run_id=ev.source_run_id,
            state=ev.state,
            summary=format_inbox_event_summary(ev),
            created_at=ev.create_time or now,
        )
        for ev in [*pending_rows, *consumed_rows]
    ]

    # 5. 项目兄弟话题摘要
    peer_run_by_session: dict[str, AgentRun] = {}
    for run in peer_project_runs:
        if run.session_id and run.session_id not in peer_run_by_session:
            peer_run_by_session[run.session_id] = run

    related_topics: list[BlackboardRelatedTopicOut] = []
    for sib in sibling_sessions:
        actor_name = agent_names.get(int(sib.agent_id), f"智能体#{sib.agent_id}") if sib.agent_id is not None else "默认主控"
        active_peer = peer_run_by_session.get(sib.id)
        if active_peer is not None:
            intr_kind = safe_interrupt_kind(pending_interrupts.get(active_peer.id) or active_peer.active_interrupt_kind)
            busy_state, status_label = classify_blackboard_task_status(active_peer.state, active_peer.execution_phase, intr_kind)
            progress_summary = summarize_task_list_progress(active_peer.task_list, max_in_progress=1)
        else:
            busy_state, status_label, progress_summary = "idle", "空闲", ""
        sib_digest = normalize_topic_digest(
            sib.topic_digest_json,
            fallback_preview=sib.last_reply_preview,
            fallback_updated_at=sib.update_time or sib.create_time,
        )
        goal = sib_digest.goal if sib_digest is not None else ""
        conclusion = sib_digest.latest_conclusion if sib_digest is not None else ""
        related_topics.append(
            BlackboardRelatedTopicOut(
                session_id=sib.id,
                title=sib.title,
                agent_id=sib.agent_id,
                actor_name=actor_name,
                busy_state=busy_state,
                status_label=status_label,
                goal=goal,
                latest_conclusion=conclusion,
                progress_summary=progress_summary,
                updated_at=sib.update_time or sib.create_time or now,
            )
        )

    # 6. 共享文件（项目工作区）或子代理跨线程产出交付物（个人单对话）
    shared_files: list[BlackboardSharedFileOut] = []
    files_overflow_count = 0
    if session.project_id is not None:
        proj_files = await load_active_project_file_items(db, session.project_id, actor_id)
        files_overflow_count = max(0, len(proj_files) - _BLACKBOARD_MAX_SHARED_FILES)
        for item in proj_files[:_BLACKBOARD_MAX_SHARED_FILES]:
            shared_files.append(
                BlackboardSharedFileOut(
                    artifact_id=item.artifact_id,
                    filename=item.filename,
                    sandbox_path=item.sandbox_path,
                    version_no=item.version_no,
                    producer_name=item.producer_name,
                    producer_thread_id=None,
                    media_type=item.media_type,
                    byte_size=item.byte_size,
                    change_summary=item.change_summary,
                    note=item.note,
                    updated_at=item.created_at,
                )
            )
    else:
        sess_files = await list_session_files_overview(db, session.id, actor_id)
        deliverables = [
            f
            for f in sess_files
            if str(f.get("source") or "") == ArtifactOrigin.GENERATED.value
            and f.get("producer_thread_id")
            and str(f["producer_thread_id"]) != session.thread_id
        ]
        files_overflow_count = max(0, len(deliverables) - _BLACKBOARD_MAX_SHARED_FILES)
        used_sandbox_names: set[str] = set()
        for item in deliverables[:_BLACKBOARD_MAX_SHARED_FILES]:
            filename = str(item["filename"])
            sandbox_path = f"/input/{safe_input_filename(filename, used_sandbox_names)}"
            shared_files.append(
                BlackboardSharedFileOut(
                    artifact_id=str(item["artifact_id"]),
                    filename=filename,
                    sandbox_path=sandbox_path,
                    version_no=max(1, int(item.get("version_count") or 1)),
                    producer_name=str(item.get("producer_name") or "子代理"),
                    producer_thread_id=str(item["producer_thread_id"]),
                    media_type=str(item.get("media_type") or "application/octet-stream"),
                    byte_size=max(0, int(item.get("byte_size") or 0)),
                    change_summary=str(item["change_summary"]) if item.get("change_summary") else None,
                    note=None,
                    updated_at=item.get("created_at") or now,
                )
            )

    snapshot_updated_at = max_blackboard_timestamp(
        [
            session.update_time or session.create_time,
            *(t.updated_at for t in active_tasks),
            *(s.created_at for s in pending_signals),
            *(rt.updated_at for rt in related_topics),
            *(sf.updated_at for sf in shared_files),
        ],
        fallback=session.create_time or now,
    )

    draft = BlackboardSnapshotOut(
        scope_kind=scope_kind,
        session_id=session.id,
        project_id=session.project_id,
        project_name=project_name,
        space_id=None,
        space_title=None,
        fingerprint="",
        updated_at=snapshot_updated_at,
        topic_digest=None,
        active_tasks=active_tasks,
        pending_inbox_count=pending_inbox_count,
        pending_signals=pending_signals,
        related_topics=related_topics,
        topics_overflow_count=topics_overflow_count,
        shared_files=shared_files,
        files_overflow_count=files_overflow_count,
        rendered_prompt="",
    )
    rendered_prompt = render_blackboard_prompt_markdown(draft)
    return draft.model_copy(
        update={
            "fingerprint": compute_blackboard_fingerprint(draft),
            "rendered_prompt": rendered_prompt,
        }
    )


async def _session_run_blackboard_provider(
    db: AsyncSession,
    run: AgentRun,
    actor_id: int,
) -> dict[str, Any] | None:
    if run.session_id is None or run.space_id is not None or run.parent_run_id is not None:
        return None
    session = await db.scalar(
        select(AgentSession).where(
            AgentSession.id == run.session_id,
            AgentSession.owner_id == actor_id,
            AgentSession.space_id.is_(None),
            AgentSession.is_deleted == 0,
        )
    )
    if session is None:
        return None
    return (await build_session_blackboard_out(db, session, actor_id)).model_dump(mode="json")


def register_session_blackboard_plugin() -> None:
    """幂等注册会话/项目工作区运行态 SSE 协作黑板提供者。"""
    register_run_blackboard_provider(SESSION_PLUGIN_NAME, _session_run_blackboard_provider)
