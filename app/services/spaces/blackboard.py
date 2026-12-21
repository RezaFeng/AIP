# -*- coding: utf-8 -*-
"""协作空间共享黑板薄层：统一基于 BlackboardSnapshotOut 与会话反范式摘要派生，无重复快照 DTO。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import case, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import ProportionalContextBudgeter, pack_items_within_budget
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabSpace
from app.schemas.blackboard import (
    BlackboardRelatedTopicOut,
    BlackboardSharedFileOut,
    BlackboardSnapshotOut,
    BlackboardTaskItemOut,
    blackboard_timestamp_seconds,
    build_blackboard_topic_item,
    finalize_blackboard_snapshot,
    format_blackboard_file_line,
    format_blackboard_task_line,
    format_blackboard_topic_line,
    format_topic_digest_snippet,
    render_blackboard_files_markdown,
    render_blackboard_tasks_markdown,
    render_blackboard_topics_markdown,
)
from app.schemas.task_list import summarize_task_list_progress
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.runtime.contracts import ContextDocumentItem
from app.services.runtime.lifecycle import TERMINAL_STATES
from app.services.sessions.blackboard import (
    build_mounted_sandbox_paths,
    load_active_subagent_runs,
    load_agent_names_map,
    load_pending_interrupt_kinds,
    load_run_explicit_attachment_rows,
    load_user_names_map,
    pack_blackboard_markdown_doc,
    project_blackboard_task_items,
)
from app.services.sessions.service import SpaceTopicSessionSummary, get_space_topic_sessions_by_ids, list_space_topic_sessions
from app.services.spaces.files import format_space_file_producer_name, list_run_visible_space_files, list_space_files
from app.services.spaces.service import SPACE_ASSISTANT_NAME, get_active_space_and_member

SPACE_BLACKBOARD_QUERY_LIMIT = 50
_MAX_TOPICS = 20
_MAX_FILES = 20


@dataclass(frozen=True, slots=True)
class _SpaceDomainState:
    open_sessions: list[SpaceTopicSessionSummary]
    active_main_runs: list[AgentRun]
    active_subagent_runs: list[AgentRun]
    visible_files: list[BlackboardSharedFileOut]
    agent_names: dict[int, str]
    session_title_by_id: dict[str, str]
    input_by_run_id: dict[str, str]
    pending_interrupts: dict[str, str]
    latest_msg_by_session: dict[str, str]


async def _filter_accessible_ready_ids(db: AsyncSession, actor_id: int, artifact_ids: Sequence[str]) -> set[str]:
    ordered = list(dict.fromkeys(str(aid).strip() for aid in artifact_ids if str(aid).strip()))

    async def _collect(batch: list[str]) -> set[str]:
        if not batch:
            return set()
        try:
            loaded = await load_accessible_artifacts_by_ids(db, actor_id, batch)
        except ArtifactNotFoundError:
            if len(batch) == 1:
                return set()
            mid = len(batch) // 2
            return (await _collect(batch[:mid])) | (await _collect(batch[mid:]))
        return {str(a.id) for a in loaded if str(getattr(a, "visibility", ArtifactVisibility.DELIVERABLE.value)) != ArtifactVisibility.INTERNAL.value}

    return await _collect(ordered)


async def resolve_space_file_producer_names(db: AsyncSession, files: Sequence[Any]) -> dict[str, str]:
    user_names = await load_user_names_map(db, [f.producer_user_id for f in files])
    agent_names = await load_agent_names_map(db, [f.producer_agent_id for f in files])
    return {f.artifact_id: format_space_file_producer_name(f, user_names, agent_names, fallback_id=True) for f in files}


async def load_visible_space_blackboard_files(
    db: AsyncSession, space_id: str, *, actor_id: int | None = None, space_owner_id: int | None = None, limit: int = SPACE_BLACKBOARD_QUERY_LIMIT
) -> list[BlackboardSharedFileOut]:
    bounded, now = max(1, int(limit)), shanghai_now(naive=True)
    if actor_id is not None:
        raw_files: Sequence[Any] = await list_space_files(db, space_id, actor_id, limit=bounded)
        eff_actor = actor_id
    else:
        owner = space_owner_id or await db.scalar(select(CollabSpace.owner_id).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0))
        if owner is None:
            return []
        eff_actor = int(owner)
        raw_files = await list_run_visible_space_files(db, AgentRun(space_id=space_id), limit=bounded)
    if not raw_files:
        return []
    allowed = await _filter_accessible_ready_ids(db, eff_actor, [i.artifact_id for i in raw_files])
    filtered = [i for i in raw_files if i.artifact_id in allowed]
    if not filtered:
        return []
    producers = {} if actor_id is not None else await resolve_space_file_producer_names(db, filtered)
    mounted = build_mounted_sandbox_paths([(i.artifact_id, i.filename) for i in filtered])
    return [
        BlackboardSharedFileOut(
            artifact_id=i.artifact_id,
            filename=i.filename,
            sandbox_path=mounted[i.artifact_id],
            version_no=max(1, int(i.version_no or 1)),
            producer_name=str(getattr(i, "producer_name", "")) if actor_id is not None else producers[i.artifact_id],
            producer_thread_id=None,
            media_type=i.media_type,
            byte_size=max(0, int(i.byte_size or 0)),
            change_summary=i.change_summary,
            note=None,
            updated_at=(getattr(i, "created_at", None) if actor_id is not None else (getattr(i, "update_time", None) or getattr(i, "create_time", None)))
            or now,
        )
        for i in filtered
    ]


async def resolve_space_session_snippets(
    db: AsyncSession, space_id: str, sessions: Sequence[SpaceTopicSessionSummary], *, max_chars: int = 160
) -> dict[str, str]:
    """O(1) 读取会话反范式摘要（移除旧表 CollabMessage 扫描回退）。"""
    del db, space_id
    out: dict[str, str] = {}
    for sess in sessions:
        if text := format_topic_digest_snippet(
            getattr(sess, "topic_digest_json", None), fallback_preview=getattr(sess, "last_reply_preview", None), max_chars=max_chars
        ):
            out[sess.id] = text
    return out


async def load_ordered_active_space_runs(
    db: AsyncSession, space_id: str, *, exclude_run_id: str | None = None, limit: int = SPACE_BLACKBOARD_QUERY_LIMIT
) -> list[AgentRun]:
    conds = [AgentRun.space_id == space_id, AgentRun.parent_run_id.is_(None), AgentRun.state.not_in(TERMINAL_STATES), AgentRun.is_deleted == 0]
    if exclude_run_id is not None:
        conds.append(AgentRun.id != exclude_run_id)
    prio = case((AgentRun.state == RunState.RUNNING, 0), (AgentRun.state == RunState.QUEUED, 1), else_=2)
    return list(
        (await db.scalars(select(AgentRun).where(*conds).order_by(prio, AgentRun.create_time.desc(), AgentRun.id.desc()).limit(max(1, int(limit))))).all()
    )


async def _load_space_domain_state(
    db: AsyncSession,
    space_id: str,
    *,
    actor_id: int | None = None,
    space_owner_id: int | None = None,
    include_subagents: bool = False,
    include_files: bool = True,
    include_snippets: bool = True,
    include_pending_interrupts: bool = False,
    exclude_run_id: str | None = None,
) -> _SpaceDomainState:
    active_main = await load_ordered_active_space_runs(db, space_id, exclude_run_id=exclude_run_id)
    active_sub = await load_active_subagent_runs(db, space_id=space_id, limit=SPACE_BLACKBOARD_QUERY_LIMIT) if include_subagents else []
    all_runs = [*active_main, *active_sub]
    open_sessions = await list_space_topic_sessions(db, space_id, include_archived=False, include_automations=False, limit=SPACE_BLACKBOARD_QUERY_LIMIT)
    files = await load_visible_space_blackboard_files(db, space_id, actor_id=actor_id, space_owner_id=space_owner_id) if include_files else []
    agent_names = await load_agent_names_map(db, [*(s.agent_id for s in open_sessions), *(r.agent_id for r in all_runs)])
    titles = {s.id: s.title for s in open_sessions}
    missing = sorted({r.session_id for r in all_runs if r.session_id and r.session_id not in titles})
    if missing:
        for sid, sess in (await get_space_topic_sessions_by_ids(db, space_id, missing)).items():
            titles[sid] = sess.title
    inputs: dict[str, str] = {}
    if all_runs:
        for rid, content in (
            await db.execute(
                select(AgentRunMessage.run_id, AgentRunMessage.content).where(
                    AgentRunMessage.run_id.in_([r.id for r in all_runs]), AgentRunMessage.role == MessageRole.USER, AgentRunMessage.is_deleted == 0
                )
            )
        ).all():
            inputs[str(rid)] = " ".join((content or "").strip().split())[:90]
    pend = await load_pending_interrupt_kinds(db, all_runs) if include_pending_interrupts else {}
    snippets = await resolve_space_session_snippets(db, space_id, open_sessions) if include_snippets else {}
    return _SpaceDomainState(open_sessions, active_main, active_sub, files, agent_names, titles, inputs, pend, snippets)


def _project_tasks(state: _SpaceDomainState, *, include_subagents: bool, now: datetime) -> list[BlackboardTaskItemOut]:
    runs = [*state.active_main_runs, *state.active_subagent_runs] if include_subagents else state.active_main_runs

    def _actor(r: AgentRun) -> str:
        if r.agent_id is not None:
            return state.agent_names.get(int(r.agent_id), f"智能体#{r.agent_id}")
        return (r.display_name or "临时子代理") if r.parent_run_id is not None else SPACE_ASSISTANT_NAME

    return project_blackboard_task_items(
        runs,
        pending_interrupts=state.pending_interrupts,
        relation_fn=lambda r: "subagent" if r.parent_run_id is not None else "space_task",
        actor_name_fn=_actor,
        title_fn=lambda r, a: r.display_name or state.session_title_by_id.get(r.session_id or "", "") or state.input_by_run_id.get(r.id, "") or a,
        now=now,
        sort_key_fn=lambda i: (0 if i.relation == "space_task" else 1, -blackboard_timestamp_seconds(i.updated_at), i.run_id),
    )


def _project_topics(state: _SpaceDomainState) -> list[BlackboardRelatedTopicOut]:
    by_sid: dict[str, list[AgentRun]] = {}
    for r in state.active_main_runs:
        if r.session_id:
            by_sid.setdefault(r.session_id, []).append(r)
    topics: list[BlackboardRelatedTopicOut] = []
    for s in state.open_sessions:
        s_runs = by_sid.get(s.id, [])
        head = s_runs[0] if s_runs else None
        topics.append(
            build_blackboard_topic_item(
                session_id=s.id,
                title=s.title,
                agent_id=s.agent_id,
                actor_name=SPACE_ASSISTANT_NAME if s.agent_id is None else state.agent_names.get(int(s.agent_id), f"智能体#{s.agent_id}"),
                active_run_state=head.state if head else None,
                active_run_phase=head.execution_phase if head else None,
                active_run_interrupt_kind=(state.pending_interrupts.get(head.id) or head.active_interrupt_kind) if head else None,
                extra_queued=max(0, len(s_runs) - 1),
                progress_summary=summarize_task_list_progress(head.task_list, max_in_progress=1) if head else "",
                topic_digest_raw=s.topic_digest_json,
                fallback_preview=s.last_reply_preview or state.latest_msg_by_session.get(s.id),
                fallback_conclusion=state.latest_msg_by_session.get(s.id, ""),
                updated_at=s.updated_at,
            )
        )
    return topics


async def build_peer_in_flight_blackboard_lines(
    db: AsyncSession, space_id: str, *, exclude_run_id: str, context_window: int | None = None, budgeter: ProportionalContextBudgeter | None = None
) -> list[str]:
    state = await _load_space_domain_state(
        db, space_id, include_files=False, include_snippets=False, include_pending_interrupts=True, exclude_run_id=exclude_run_id
    )
    tasks = _project_tasks(state, include_subagents=False, now=shanghai_now(naive=True))
    if not tasks:
        return []
    bb_tokens = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window).blackboard_tokens
    selected, overflow = pack_items_within_budget(tasks, bb_tokens, render_fn=format_blackboard_task_line)
    lines = [format_blackboard_task_line(t) for t in selected]
    if overflow > 0:
        lines.append(f"… 另有 {overflow} 个在途/排队任务未展开")
    return lines


async def build_space_run_blackboard_documents(
    db: AsyncSession, run: AgentRun, *, context_window: int | None = None, budgeter: ProportionalContextBudgeter | None = None
) -> list[ContextDocumentItem]:
    if run.space_id is None:
        return []
    owner_id = await db.scalar(select(CollabSpace.owner_id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0))
    state = await _load_space_domain_state(
        db, run.space_id, space_owner_id=int(owner_id) if owner_id is not None else None, include_pending_interrupts=True, exclude_run_id=run.id
    )
    bb_tokens = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window).blackboard_tokens
    shared_files = state.visible_files
    if shared_files:
        explicit_rows = await load_run_explicit_attachment_rows(db, run.id)
        mounted = build_mounted_sandbox_paths([(f.artifact_id, f.filename) for f in shared_files], explicit_rows=explicit_rows)
        shared_files = [f.model_copy(update={"sandbox_path": mounted.get(f.artifact_id, f.sandbox_path)}) for f in shared_files]
    docs = (
        pack_blackboard_markdown_doc(
            _project_tasks(state, include_subagents=False, now=shanghai_now(naive=True)),
            bb_tokens,
            render_line=format_blackboard_task_line,
            render_section=render_blackboard_tasks_markdown,
            source="collab_space_blackboard_tasks",
            title="空间共享黑板：当前群内其他在途与排队任务实时看板",
        ),
        pack_blackboard_markdown_doc(
            _project_topics(state),
            bb_tokens,
            render_line=format_blackboard_topic_line,
            render_section=render_blackboard_topics_markdown,
            source="collab_space_blackboard_topics",
            title="空间共享黑板：群内开放话题目标与最新结论进展",
        ),
        pack_blackboard_markdown_doc(
            shared_files,
            bb_tokens,
            render_line=format_blackboard_file_line,
            render_section=render_blackboard_files_markdown,
            source="collab_space_files",
            title="已挂载至 /input 的群共享文件清单（最新版本，可直接用 read_file 或代码沙箱读取）",
        ),
    )
    return [d for d in docs if d is not None]


async def build_space_blackboard_out(db: AsyncSession, space_id: str, actor_id: int) -> BlackboardSnapshotOut:
    space, _m = await get_active_space_and_member(db, space_id, actor_id)
    now = shanghai_now(naive=True)
    state = await _load_space_domain_state(
        db, space.id, actor_id=actor_id, space_owner_id=int(space.owner_id), include_subagents=True, include_pending_interrupts=True
    )
    all_topics = _project_topics(state)
    return finalize_blackboard_snapshot(
        scope_kind="space",
        space_id=space.id,
        space_title=space.title,
        timestamp_candidates=[space.last_message_at, space.update_time or space.create_time],
        fallback_updated_at=space.create_time or now,
        active_tasks=_project_tasks(state, include_subagents=True, now=now),
        related_topics=all_topics[:_MAX_TOPICS],
        topics_overflow_count=max(0, len(all_topics) - _MAX_TOPICS),
        shared_files=state.visible_files[:_MAX_FILES],
        files_overflow_count=max(0, len(state.visible_files) - _MAX_FILES),
    )
