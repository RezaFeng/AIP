# -*- coding: utf-8 -*-
"""协作空间共享黑板薄层：群查询、成员/READY 可见性过滤与空间视图投影（复用 sessions.blackboard 与 schemas.blackboard 内核）。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import ProportionalContextBudgeter, pack_items_within_budget
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.enums.space import SpaceFileSource, SpaceSenderType
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabMessage, CollabSpace
from app.schemas.blackboard import (
    BlackboardRelatedTopicOut,
    BlackboardSharedFileOut,
    BlackboardSnapshotOut,
    BlackboardTaskItemOut,
    blackboard_timestamp_seconds,
    build_blackboard_topic_item,
    finalize_blackboard_snapshot,
    format_blackboard_file_line,
    format_blackboard_prompt_run_state,
    format_blackboard_task_line,
    format_blackboard_topic_line,
    format_topic_digest_snippet,
    render_blackboard_files_markdown,
    render_blackboard_tasks_markdown,
    render_blackboard_topics_markdown,
)
from app.schemas.task_list import summarize_task_list_progress
from app.services.agents.service import format_specialist_roster_line, normalize_delegation_card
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
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    get_space_topic_sessions_by_ids,
    list_space_topic_sessions,
)
from app.services.spaces.files import list_run_visible_space_files, list_space_files
from app.services.spaces.service import (
    SPACE_ASSISTANT_NAME,
    get_active_space_and_member,
    load_runnable_space_specialists,
    load_space_assistant_capability_summary,
    load_space_specialist_capability_summaries,
)

SPACE_BLACKBOARD_TOPIC_QUERY_LIMIT = 50
SPACE_BLACKBOARD_FILE_QUERY_LIMIT = 50
SPACE_BLACKBOARD_RUN_QUERY_LIMIT = 50
_SPACE_BLACKBOARD_MAX_TOPICS = 20
_SPACE_BLACKBOARD_MAX_FILES = 20


@dataclass(frozen=True, slots=True)
class SpaceBlackboardSnapshot:
    """单一真相源派生的协作空间实时共享黑板快照（零独立黑板表、零额外工具调用）。"""

    roster_lines: tuple[str, ...]
    topic_lines: tuple[str, ...]
    in_flight_lines: tuple[str, ...]
    deliverable_lines: tuple[str, ...]
    latest_msg_by_session: dict[str, str]
    runnable_agent_ids: frozenset[int] = frozenset()
    busy_session_states: dict[str, str] = field(default_factory=dict)
    topic_overflow_count: int = 0
    in_flight_overflow_count: int = 0
    deliverable_overflow_count: int = 0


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


async def _filter_accessible_ready_artifact_ids(db: AsyncSession, actor_id: int, artifact_ids: Sequence[str]) -> set[str]:
    """批量校验产物处于 READY、未删除、非 INTERNAL 且当前成员有权访问；混入受限项时二分收窄。"""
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
        return {
            str(art.id)
            for art in loaded
            if str(getattr(art, "visibility", ArtifactVisibility.DELIVERABLE.value)) != ArtifactVisibility.INTERNAL.value
        }

    return await _collect(ordered)


async def resolve_space_file_producer_names(db: AsyncSession, files: Sequence[Any]) -> dict[str, str]:
    """批量解析空间共享文件记录的产出者展示名称，返回 {artifact_id: producer_name}。"""
    user_names = await load_user_names_map(db, [f.producer_user_id for f in files])
    agent_names = await load_agent_names_map(db, [f.producer_agent_id for f in files])
    resolved: dict[str, str] = {}
    for fitem in files:
        if fitem.producer_agent_id is not None:
            resolved[fitem.artifact_id] = agent_names.get(int(fitem.producer_agent_id), f"智能体#{fitem.producer_agent_id}")
        elif fitem.source_type in (SpaceFileSource.AGENT_GENERATED.value, SpaceFileSource.AUTOMATION_GENERATED.value):
            resolved[fitem.artifact_id] = SPACE_ASSISTANT_NAME
        elif fitem.producer_user_id is not None:
            resolved[fitem.artifact_id] = user_names.get(int(fitem.producer_user_id), f"用户#{fitem.producer_user_id}")
        else:
            resolved[fitem.artifact_id] = "系统"
    return resolved


async def load_visible_space_blackboard_files(
    db: AsyncSession,
    space_id: str,
    *,
    actor_id: int | None = None,
    space_owner_id: int | None = None,
    limit: int = SPACE_BLACKBOARD_FILE_QUERY_LIMIT,
) -> list[BlackboardSharedFileOut]:
    """通过 spaces/files.py 受控查询与 READY/非 INTERNAL 核验加载空间最新共享文件。"""
    bounded_limit = max(1, int(limit))
    now = shanghai_now(naive=True)
    if actor_id is not None:
        raw_files: Sequence[Any] = await list_space_files(db, space_id, actor_id, limit=bounded_limit)
        effective_actor = actor_id
    else:
        effective_owner = space_owner_id or await db.scalar(
            select(CollabSpace.owner_id).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        )
        if effective_owner is None:
            return []
        effective_actor = int(effective_owner)
        raw_files = await list_run_visible_space_files(db, AgentRun(space_id=space_id), limit=bounded_limit)
    if not raw_files:
        return []
    allowed_ids = await _filter_accessible_ready_artifact_ids(db, effective_actor, [item.artifact_id for item in raw_files])
    filtered = [item for item in raw_files if item.artifact_id in allowed_ids]
    if not filtered:
        return []
    producer_map = {} if actor_id is not None else await resolve_space_file_producer_names(db, filtered)
    mounted = build_mounted_sandbox_paths([(item.artifact_id, item.filename) for item in filtered])
    return [
        BlackboardSharedFileOut(
            artifact_id=item.artifact_id,
            filename=item.filename,
            sandbox_path=mounted[item.artifact_id],
            version_no=max(1, int(item.version_no or 1)),
            producer_name=(
                str(getattr(item, "producer_name", ""))
                if actor_id is not None
                else producer_map[item.artifact_id]
            ),
            producer_thread_id=None,
            media_type=item.media_type,
            byte_size=max(0, int(item.byte_size or 0)),
            change_summary=item.change_summary,
            note=None,
            updated_at=(
                getattr(item, "created_at", None)
                if actor_id is not None
                else (getattr(item, "update_time", None) or getattr(item, "create_time", None))
            )
            or now,
        )
        for item in filtered
    ]


async def resolve_space_session_snippets(
    db: AsyncSession,
    space_id: str,
    sessions: Sequence[SpaceTopicSessionSummary],
    *,
    max_chars: int = 160,
) -> dict[str, str]:
    """O(1) 读取会话反范式摘要，仅对未回填旧会话按需回退查询最新群消息。"""
    snippets: dict[str, str] = {}
    missing_sids: list[str] = []
    for sess in sessions:
        text = format_topic_digest_snippet(
            getattr(sess, "topic_digest_json", None),
            fallback_preview=getattr(sess, "last_reply_preview", None),
            max_chars=max_chars,
        )
        if text:
            snippets[sess.id] = text
        else:
            missing_sids.append(sess.id)
    if not missing_sids:
        return snippets
    max_seq_rows = (
        await db.execute(
            select(CollabMessage.session_id, func.max(CollabMessage.seq))
            .where(
                CollabMessage.space_id == space_id,
                CollabMessage.session_id.in_(missing_sids),
                CollabMessage.sender_type == SpaceSenderType.AGENT.value,
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
            )
            .group_by(CollabMessage.session_id)
        )
    ).all()
    target_seqs = [int(seq) for _sid, seq in max_seq_rows if seq is not None]
    if target_seqs:
        for sid, content in (
            await db.execute(
                select(CollabMessage.session_id, CollabMessage.content).where(
                    CollabMessage.space_id == space_id,
                    CollabMessage.seq.in_(target_seqs),
                    CollabMessage.is_deleted == 0,
                )
            )
        ).all():
            if sid and (snippet := " ".join((content or "").strip().split())[:max_chars]):
                snippets[str(sid)] = snippet
    return snippets


async def load_ordered_active_space_runs(
    db: AsyncSession,
    space_id: str,
    *,
    exclude_run_id: str | None = None,
    limit: int = SPACE_BLACKBOARD_RUN_QUERY_LIMIT,
) -> list[AgentRun]:
    """按优先级（running > queued > 其他）与创建时间倒序加载空间内未终结顶层运行。"""
    conds = [AgentRun.space_id == space_id, AgentRun.parent_run_id.is_(None), AgentRun.state.not_in(TERMINAL_STATES), AgentRun.is_deleted == 0]
    if exclude_run_id is not None:
        conds.append(AgentRun.id != exclude_run_id)
    priority = case((AgentRun.state == RunState.RUNNING, 0), (AgentRun.state == RunState.QUEUED, 1), else_=2)
    stmt = (
        select(AgentRun)
        .where(*conds)
        .order_by(priority, AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(max(1, int(limit)))
    )
    return list((await db.scalars(stmt)).all())


async def _load_space_domain_state(
    db: AsyncSession,
    space_id: str,
    *,
    actor_id: int | None = None,
    space_owner_id: int | None = None,
    seed_agent_names: dict[int, str] | None = None,
    include_subagents: bool = False,
    include_files: bool = True,
    include_snippets: bool = True,
    include_pending_interrupts: bool = False,
    exclude_run_id: str | None = None,
) -> _SpaceDomainState:
    active_main_runs = await load_ordered_active_space_runs(db, space_id, exclude_run_id=exclude_run_id)
    active_subagent_runs = await load_active_subagent_runs(db, space_id=space_id, limit=SPACE_BLACKBOARD_RUN_QUERY_LIMIT) if include_subagents else []
    all_runs = [*active_main_runs, *active_subagent_runs]
    open_sessions = await list_space_topic_sessions(db, space_id, include_archived=False, include_automations=False, limit=SPACE_BLACKBOARD_TOPIC_QUERY_LIMIT)
    visible_files = (
        await load_visible_space_blackboard_files(db, space_id, actor_id=actor_id, space_owner_id=space_owner_id)
        if include_files
        else []
    )
    agent_names = await load_agent_names_map(
        db,
        [*(s.agent_id for s in open_sessions), *(r.agent_id for r in all_runs)],
        seed=seed_agent_names,
    )
    session_title_by_id = {s.id: s.title for s in open_sessions}
    missing_sids = sorted({r.session_id for r in all_runs if r.session_id and r.session_id not in session_title_by_id})
    if missing_sids:
        for msid, msess in (await get_space_topic_sessions_by_ids(db, space_id, missing_sids)).items():
            session_title_by_id[msid] = msess.title
    input_by_run_id: dict[str, str] = {}
    if all_runs:
        for rid, content in (
            await db.execute(
                select(AgentRunMessage.run_id, AgentRunMessage.content).where(
                    AgentRunMessage.run_id.in_([r.id for r in all_runs]),
                    AgentRunMessage.role == MessageRole.USER,
                    AgentRunMessage.is_deleted == 0,
                )
            )
        ).all():
            input_by_run_id[str(rid)] = " ".join((content or "").strip().split())[:90]
    pending_interrupts = await load_pending_interrupt_kinds(db, all_runs) if include_pending_interrupts else {}
    latest_msg_by_session = await resolve_space_session_snippets(db, space_id, open_sessions) if include_snippets else {}
    return _SpaceDomainState(
        open_sessions=open_sessions,
        active_main_runs=active_main_runs,
        active_subagent_runs=active_subagent_runs,
        visible_files=visible_files,
        agent_names=agent_names,
        session_title_by_id=session_title_by_id,
        input_by_run_id=input_by_run_id,
        pending_interrupts=pending_interrupts,
        latest_msg_by_session=latest_msg_by_session,
    )


def _group_runs_by_session(runs: Sequence[AgentRun]) -> dict[str, list[AgentRun]]:
    grouped: dict[str, list[AgentRun]] = {}
    for run in runs:
        if run.session_id:
            grouped.setdefault(run.session_id, []).append(run)
    return grouped


def _pack_lines(lines: Sequence[str], budget_tokens: int, overflow_label: str) -> tuple[tuple[str, ...], int]:
    packed, overflow = pack_items_within_budget(lines, budget_tokens, render_fn=lambda line: line)
    if overflow > 0:
        packed.append(f"… 另有 {overflow} 个{overflow_label}未展开")
    return tuple(packed), overflow


def _project_tasks(state: _SpaceDomainState, *, include_subagents: bool, now: datetime) -> list[BlackboardTaskItemOut]:
    runs = [*state.active_main_runs, *state.active_subagent_runs] if include_subagents else state.active_main_runs

    def _actor(run: AgentRun) -> str:
        if run.agent_id is not None:
            return state.agent_names.get(int(run.agent_id), f"智能体#{run.agent_id}")
        return (run.display_name or "临时子代理") if run.parent_run_id is not None else SPACE_ASSISTANT_NAME

    return project_blackboard_task_items(
        runs,
        pending_interrupts=state.pending_interrupts,
        relation_fn=lambda r: "subagent" if r.parent_run_id is not None else "space_task",
        actor_name_fn=_actor,
        title_fn=lambda r, actor: r.display_name or state.session_title_by_id.get(r.session_id or "", "") or state.input_by_run_id.get(r.id, "") or actor,
        now=now,
        sort_key_fn=lambda item: (0 if item.relation == "space_task" else 1, -blackboard_timestamp_seconds(item.updated_at), item.run_id),
    )


def _project_topics(state: _SpaceDomainState) -> list[BlackboardRelatedTopicOut]:
    runs_by_session = _group_runs_by_session(state.active_main_runs)
    topics: list[BlackboardRelatedTopicOut] = []
    for sess in state.open_sessions:
        s_runs = runs_by_session.get(sess.id, [])
        head = s_runs[0] if s_runs else None
        topics.append(
            build_blackboard_topic_item(
                session_id=sess.id,
                title=sess.title,
                agent_id=sess.agent_id,
                actor_name=SPACE_ASSISTANT_NAME if sess.agent_id is None else state.agent_names.get(int(sess.agent_id), f"智能体#{sess.agent_id}"),
                active_run_state=head.state if head is not None else None,
                active_run_phase=head.execution_phase if head is not None else None,
                active_run_interrupt_kind=(
                    (state.pending_interrupts.get(head.id) or head.active_interrupt_kind) if head is not None else None
                ),
                extra_queued=max(0, len(s_runs) - 1),
                progress_summary=summarize_task_list_progress(head.task_list, max_in_progress=1) if head is not None else "",
                topic_digest_raw=sess.topic_digest_json,
                fallback_preview=sess.last_reply_preview or state.latest_msg_by_session.get(sess.id),
                fallback_conclusion=state.latest_msg_by_session.get(sess.id, ""),
                updated_at=sess.updated_at,
            )
        )
    return topics


async def build_space_blackboard_snapshot(
    db: AsyncSession,
    space_id: str,
    *,
    caller_actor_id: int | None = None,
    context_window: int | None = None,
    budgeter: ProportionalContextBudgeter | None = None,
) -> SpaceBlackboardSnapshot:
    """从统一受控查询派生路由 Prompt 黑板：委派名册 + 开放话题/在途任务动态态势 + 受控共享成果文件。"""
    budget = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window)
    topic_budget = max(32, int(budget.blackboard_tokens * 0.50))
    in_flight_budget = max(32, int(budget.blackboard_tokens * 0.30))
    deliverable_budget = max(32, budget.blackboard_tokens - topic_budget - in_flight_budget)

    specialist_pairs = await load_runnable_space_specialists(db, space_id)
    runnable_agent_ids = frozenset(int(ag.id) for _sa, ag in specialist_pairs)
    space_row = await db.get(CollabSpace, space_id)
    assistant_ag, asst_skills, asst_mcps = await load_space_assistant_capability_summary(
        db,
        space_row,
        space_id,
        caller_actor_id=caller_actor_id,
    )
    assistant_desc = (
        (assistant_ag.description or "").strip()[:140]
        if assistant_ag is not None and (assistant_ag.description or "").strip()
        else "通用群聊解答、共享文档分析整理"
    )
    assistant_parts = [
        f"简介={assistant_desc}",
        "内置编排=查询/派发/修改/取消本群在途与排队任务（list_workspace_tasks/dispatch_workspace_task/update_queued_workspace_task/cancel_workspace_task）、"
        "幕后子代理委派汇总（delegate_to_agent）与群定时任务管理",
    ]
    if asst_skills:
        assistant_parts.append(f"已装备技能={'; '.join(asst_skills)[:180]}")
    if asst_mcps:
        assistant_parts.append(f"已装备工具={'; '.join(asst_mcps)[:180]}")

    spec_skills, spec_mcps = await load_space_specialist_capability_summaries(db, specialist_pairs, caller_actor_id=caller_actor_id, limit_per_agent=6)
    roster_lines = (
        f"- target_ref=space_assistant | name={SPACE_ASSISTANT_NAME} | {' | '.join(assistant_parts)}",
        *(
            format_specialist_roster_line(
                ag.name,
                target_ref=f"target_ref=agent:{ag.id}",
                description=ag.description,
                delegation_card=normalize_delegation_card(ag.delegation_card),
                skills=spec_skills.get(ag.id, []),
                mcp_tools=spec_mcps.get(ag.id, []),
            )
            for _sa, ag in specialist_pairs
        ),
    )

    state = await _load_space_domain_state(
        db,
        space_id,
        actor_id=caller_actor_id,
        space_owner_id=int(space_row.owner_id) if space_row is not None else None,
        seed_agent_names={int(ag.id): ag.name for _sa, ag in specialist_pairs},
    )
    runs_by_session = _group_runs_by_session(state.active_main_runs)
    busy_session_states = {
        sid: format_blackboard_prompt_run_state(s_runs[0].state, s_runs[0].active_interrupt_kind)[0]
        for sid, s_runs in runs_by_session.items()
    }

    all_topic_lines: list[str] = []
    for sess in state.open_sessions:
        owner_label = (
            f"{SPACE_ASSISTANT_NAME}(space_assistant)"
            if sess.agent_id is None
            else f"{state.agent_names.get(int(sess.agent_id), f'智能体#{sess.agent_id}')}(agent:{sess.agent_id})"
        )
        s_runs = runs_by_session.get(sess.id, [])
        if s_runs:
            head = s_runs[0]
            _, state_label = format_blackboard_prompt_run_state(head.state, head.active_interrupt_kind, extra_queued=len(s_runs) - 1)
            active_detail = f' | 当前任务="{snip}"' if (snip := state.input_by_run_id.get(head.id, "")) else ""
            if prog := summarize_task_list_progress(head.task_list, max_in_progress=1):
                active_detail += f" [{prog}]"
        else:
            state_label, active_detail = "idle(空闲)", ""
        latest_detail = f' | 最近进展="{latest}"' if (latest := state.latest_msg_by_session.get(sess.id, "")) else ""
        all_topic_lines.append(f"- session_id={sess.id} | 归属={owner_label} | 状态={state_label} | 话题={sess.title}{active_detail}{latest_detail}")

    all_in_flight_lines = [
        (
            f"- run_id={run.id} | session_id={run.session_id}"
            f" | 执行者={SPACE_ASSISTANT_NAME if run.agent_id is None else state.agent_names.get(int(run.agent_id), f'智能体#{run.agent_id}')}"
            f" | 状态={format_blackboard_prompt_run_state(run.state, run.active_interrupt_kind)[1]}"
            + (f" | 话题={st}" if (st := state.session_title_by_id.get(run.session_id or "", "")) else "")
            + (f' | 指令="{ip}"' if (ip := state.input_by_run_id.get(run.id, "")) else "")
            + (f" [{pg}]" if (pg := summarize_task_list_progress(run.task_list, max_in_progress=1)) else "")
        )
        for run in state.active_main_runs
    ]
    all_file_lines = [
        f"- {f.filename} (v{f.version_no}, 来源={f.producer_name})" + (f" | 摘要={f.change_summary}" if f.change_summary else "")
        for f in state.visible_files
    ]
    topic_lines, topic_overflow = _pack_lines(all_topic_lines, topic_budget, "历史开放话题")
    in_flight_lines, in_flight_overflow = _pack_lines(all_in_flight_lines, in_flight_budget, "在途/排队任务")
    deliverable_lines, deliverable_overflow = _pack_lines(all_file_lines, deliverable_budget, "共享文件")

    return SpaceBlackboardSnapshot(
        roster_lines=roster_lines,
        topic_lines=topic_lines,
        in_flight_lines=in_flight_lines,
        deliverable_lines=deliverable_lines,
        latest_msg_by_session=state.latest_msg_by_session,
        runnable_agent_ids=runnable_agent_ids,
        busy_session_states=busy_session_states,
        topic_overflow_count=topic_overflow,
        in_flight_overflow_count=in_flight_overflow,
        deliverable_overflow_count=deliverable_overflow,
    )


async def build_peer_in_flight_blackboard_lines(
    db: AsyncSession,
    space_id: str,
    *,
    exclude_run_id: str,
    context_window: int | None = None,
    budgeter: ProportionalContextBudgeter | None = None,
) -> list[str]:
    """供空间运行恢复增量上下文注入：返回同群其他在途/排队/中断任务实时状态。"""
    state = await _load_space_domain_state(
        db,
        space_id,
        include_files=False,
        include_snippets=False,
        include_pending_interrupts=True,
        exclude_run_id=exclude_run_id,
    )
    active_tasks = _project_tasks(state, include_subagents=False, now=shanghai_now(naive=True))
    if not active_tasks:
        return []
    budget = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window)
    selected, overflow = pack_items_within_budget(active_tasks, budget.blackboard_tokens, render_fn=format_blackboard_task_line)
    lines = [format_blackboard_task_line(task) for task in selected]
    if overflow > 0:
        lines.append(f"… 另有 {overflow} 个在途/排队任务未展开")
    return lines


async def build_space_run_blackboard_documents(
    db: AsyncSession,
    run: AgentRun,
    *,
    context_window: int | None = None,
    budgeter: ProportionalContextBudgeter | None = None,
) -> list[ContextDocumentItem]:
    """与前端空间黑板严格同源：产出在途任务、开放话题与群共享文件三块运行上下文文档。"""
    if run.space_id is None:
        return []
    space_owner_id = await db.scalar(select(CollabSpace.owner_id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0))
    state = await _load_space_domain_state(
        db,
        run.space_id,
        space_owner_id=int(space_owner_id) if space_owner_id is not None else None,
        include_pending_interrupts=True,
        exclude_run_id=run.id,
    )
    bb_tokens = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window).blackboard_tokens
    shared_files = state.visible_files
    if shared_files:
        explicit_rows = await load_run_explicit_attachment_rows(db, run.id)
        mounted = build_mounted_sandbox_paths([(f.artifact_id, f.filename) for f in shared_files], explicit_rows=explicit_rows)
        shared_files = [f.model_copy(update={"sandbox_path": mounted.get(f.artifact_id, f.sandbox_path)}) for f in shared_files]

    candidates = (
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
    return [doc for doc in candidates if doc is not None]


async def build_space_blackboard_out(db: AsyncSession, space_id: str, actor_id: int) -> BlackboardSnapshotOut:
    """校验空间成员身份后，构造对外协作空间结构化黑板快照。"""
    space, _member = await get_active_space_and_member(db, space_id, actor_id)
    now = shanghai_now(naive=True)
    state = await _load_space_domain_state(
        db,
        space.id,
        actor_id=actor_id,
        space_owner_id=int(space.owner_id),
        include_subagents=True,
        include_pending_interrupts=True,
    )
    all_topics = _project_topics(state)
    return finalize_blackboard_snapshot(
        scope_kind="space",
        space_id=space.id,
        space_title=space.title,
        timestamp_candidates=[space.last_message_at, space.update_time or space.create_time],
        fallback_updated_at=space.create_time or now,
        active_tasks=_project_tasks(state, include_subagents=True, now=now),
        related_topics=all_topics[:_SPACE_BLACKBOARD_MAX_TOPICS],
        topics_overflow_count=max(0, len(all_topics) - _SPACE_BLACKBOARD_MAX_TOPICS),
        shared_files=state.visible_files[:_SPACE_BLACKBOARD_MAX_FILES],
        files_overflow_count=max(0, len(state.visible_files) - _SPACE_BLACKBOARD_MAX_FILES),
    )
