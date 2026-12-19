# -*- coding: utf-8 -*-
"""协作空间共享黑板单一真相源：统一受控查询、文件可见性/READY 过滤与三态投影（REST/SSE、路由 Prompt、在途同伴看板）。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import ProportionalContextBudgeter, pack_items_within_budget
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptState, RunExecutionPhase, RunState
from app.core.enums.space import SpaceFileSource, SpaceSenderType
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunInterrupt
from app.models.space import CollabMessage, CollabSpace
from app.schemas.blackboard import (
    BlackboardRelatedTopicOut,
    BlackboardSharedFileOut,
    BlackboardSnapshotOut,
    BlackboardTaskItemOut,
    blackboard_timestamp_seconds,
    classify_blackboard_task_status,
    compute_blackboard_fingerprint,
    format_blackboard_file_line,
    format_blackboard_prompt_run_state,
    format_blackboard_task_line,
    format_blackboard_topic_line,
    format_topic_digest_snippet,
    max_blackboard_timestamp,
    normalize_topic_digest,
    render_blackboard_files_markdown,
    render_blackboard_prompt_markdown,
    render_blackboard_tasks_markdown,
    render_blackboard_topics_markdown,
    safe_interrupt_kind,
)
from app.schemas.task_list import summarize_task_list_progress
from app.services.agents.service import format_specialist_roster_line, normalize_delegation_card
from app.services.artifacts.access import load_accessible_artifacts_by_ids, safe_input_filename
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.mcp.bindings import list_authorized_agent_mcp_summaries
from app.services.runtime.contracts import ContextDocumentItem
from app.services.runtime.lifecycle import TERMINAL_STATES
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    get_space_topic_sessions_by_ids,
    list_space_topic_sessions,
)
from app.services.skills.bindings import list_authorized_agent_skill_summaries
from app.services.spaces.files import list_run_visible_space_files, list_space_files
from app.services.spaces.service import (
    SPACE_ASSISTANT_NAME,
    get_active_space_and_member,
    load_runnable_space_specialists,
    load_space_specialist_capability_summaries,
)

SPACE_BLACKBOARD_TOPIC_QUERY_LIMIT = 50
SPACE_BLACKBOARD_FILE_QUERY_LIMIT = 50
SPACE_BLACKBOARD_RUN_QUERY_LIMIT = 50
_SPACE_BLACKBOARD_MAX_TOPICS = 20
_SPACE_BLACKBOARD_MAX_FILES = 20


@dataclass(frozen=True, slots=True)
class SpaceBlackboardFileItem:
    """经可见性与 READY 产物状态核验后的空间共享文件统一条目。"""

    artifact_id: str
    filename: str
    sandbox_path: str
    version_no: int
    producer_name: str
    media_type: str
    byte_size: int
    change_summary: str | None
    updated_at: datetime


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
class _SpaceBlackboardDomainState:
    """空间黑板底层受控查询聚合态（统一驱动 REST 快照、路由 Prompt 快照与同伴在途看板）。"""

    open_sessions: list[SpaceTopicSessionSummary]
    active_main_runs: list[AgentRun]
    active_subagent_runs: list[AgentRun]
    visible_files: list[SpaceBlackboardFileItem]
    agent_names: dict[int, str]
    session_title_by_id: dict[str, str]
    input_by_run_id: dict[str, str]
    pending_interrupts: dict[str, str]
    latest_msg_by_session: dict[str, str]


async def _filter_accessible_ready_space_artifact_ids(
    db: AsyncSession,
    actor_id: int,
    artifact_ids: Sequence[str],
) -> set[str]:
    """批量校验产物处于 READY、未过期/未删除、非 INTERNAL 内部可见性且当前成员有权访问。

    正常路径单次批量查询完成；仅当集合中混入无效或受限产物时二分收窄，避免无谓 N+1。
    """
    ordered = list(dict.fromkeys(str(aid).strip() for aid in artifact_ids if str(aid).strip()))
    if not ordered:
        return set()

    async def _collect(batch: list[str]) -> set[str]:
        if not batch:
            return set()
        try:
            loaded = await load_accessible_artifacts_by_ids(db, actor_id, batch)
        except ArtifactNotFoundError:
            if len(batch) == 1:
                return set()
            mid = len(batch) // 2
            left = await _collect(batch[:mid])
            right = await _collect(batch[mid:])
            return left | right
        return {
            str(art.id)
            for art in loaded
            if str(getattr(art, "visibility", ArtifactVisibility.DELIVERABLE.value)) != ArtifactVisibility.INTERNAL.value
        }

    return await _collect(ordered)


async def load_visible_space_blackboard_files(
    db: AsyncSession,
    space_id: str,
    *,
    actor_id: int | None = None,
    space_owner_id: int | None = None,
    limit: int = SPACE_BLACKBOARD_FILE_QUERY_LIMIT,
) -> list[SpaceBlackboardFileItem]:
    """通过 spaces/files.py 受控查询 + artifacts/access.py READY 与可见性校验加载空间最新共享文件。"""
    bounded_limit = max(1, int(limit))
    now = shanghai_now(naive=True)

    if actor_id is not None:
        raw_out = await list_space_files(db, space_id, actor_id, limit=bounded_limit)
        if not raw_out:
            return []
        allowed_ids = await _filter_accessible_ready_space_artifact_ids(
            db,
            actor_id,
            [item.artifact_id for item in raw_out],
        )
        used_names: set[str] = set()
        items: list[SpaceBlackboardFileItem] = []
        for item in raw_out:
            if item.artifact_id not in allowed_ids:
                continue
            items.append(
                SpaceBlackboardFileItem(
                    artifact_id=item.artifact_id,
                    filename=item.filename,
                    sandbox_path=f"/input/{safe_input_filename(item.filename, used_names)}",
                    version_no=max(1, int(item.version_no or 1)),
                    producer_name=item.producer_name,
                    media_type=item.media_type,
                    byte_size=max(0, int(item.byte_size or 0)),
                    change_summary=item.change_summary,
                    updated_at=item.created_at or now,
                )
            )
        return items

    # 无显式调用成员（如后台智能感知路由）：复用 list_run_visible_space_files 并以空间所有者身份核验 READY 与非 INTERNAL 可见性
    effective_actor = space_owner_id
    if effective_actor is None:
        effective_actor = await db.scalar(
            select(CollabSpace.owner_id).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        )
    if effective_actor is None:
        return []
    raw_files = await list_run_visible_space_files(db, AgentRun(space_id=space_id), limit=bounded_limit)
    if not raw_files:
        return []
    allowed_ids = await _filter_accessible_ready_space_artifact_ids(
        db,
        int(effective_actor),
        [item.artifact_id for item in raw_files],
    )
    filtered = [item for item in raw_files if item.artifact_id in allowed_ids]
    if not filtered:
        return []

    user_ids = sorted({int(f.producer_user_id) for f in filtered if f.producer_user_id is not None})
    agent_ids = sorted({int(f.producer_agent_id) for f in filtered if f.producer_agent_id is not None})
    user_names = (
        {
            int(uid): (nick or uname or f"用户#{uid}").strip()
            for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all()
        }
        if user_ids
        else {}
    )
    agent_names = (
        {
            int(aid): str(aname)
            for aid, aname in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()
        }
        if agent_ids
        else {}
    )
    used_names = set()
    items = []
    for fitem in filtered:
        if fitem.producer_agent_id is not None:
            producer = agent_names.get(int(fitem.producer_agent_id), f"智能体#{fitem.producer_agent_id}")
        elif fitem.source_type in (SpaceFileSource.AGENT_GENERATED.value, SpaceFileSource.AUTOMATION_GENERATED.value):
            producer = SPACE_ASSISTANT_NAME
        elif fitem.producer_user_id is not None:
            producer = user_names.get(int(fitem.producer_user_id), f"用户#{fitem.producer_user_id}")
        else:
            producer = "系统"
        items.append(
            SpaceBlackboardFileItem(
                artifact_id=fitem.artifact_id,
                filename=fitem.filename,
                sandbox_path=f"/input/{safe_input_filename(fitem.filename, used_names)}",
                version_no=max(1, int(fitem.version_no or 1)),
                producer_name=producer,
                media_type=fitem.media_type,
                byte_size=max(0, int(fitem.byte_size or 0)),
                change_summary=fitem.change_summary,
                updated_at=fitem.update_time or fitem.create_time or now,
            )
        )
    return items


async def resolve_space_session_snippets(
    db: AsyncSession,
    space_id: str,
    sessions: Sequence[SpaceTopicSessionSummary],
    *,
    max_chars: int = 160,
) -> dict[str, str]:
    """O(1) 读取会话反范式摘要，仅对历史未回填旧会话按需回退查询（零窗口函数扫描）。"""
    if not sessions:
        return {}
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
    if not target_seqs:
        return snippets
    rows = (
        await db.execute(
            select(CollabMessage.session_id, CollabMessage.content).where(
                CollabMessage.space_id == space_id,
                CollabMessage.seq.in_(target_seqs),
                CollabMessage.is_deleted == 0,
            )
        )
    ).all()
    for sid, content in rows:
        if sid:
            snippet = " ".join((content or "").strip().split())[:max_chars]
            if snippet:
                snippets[str(sid)] = snippet
    return snippets


async def load_ordered_active_space_runs(
    db: AsyncSession,
    space_id: str,
    *,
    exclude_run_id: str | None = None,
    limit: int = SPACE_BLACKBOARD_RUN_QUERY_LIMIT,
) -> list[AgentRun]:
    """按优先级（running > queued > interrupted/其他）与创建时间倒序加载空间内未终结顶层运行。"""
    conditions = [
        AgentRun.space_id == space_id,
        AgentRun.parent_run_id.is_(None),
        AgentRun.state.not_in(TERMINAL_STATES),
        AgentRun.is_deleted == 0,
    ]
    if exclude_run_id is not None:
        conditions.append(AgentRun.id != exclude_run_id)
    state_priority = case(
        (AgentRun.state == RunState.RUNNING, 0),
        (AgentRun.state == RunState.QUEUED, 1),
        else_=2,
    )
    stmt = (
        select(AgentRun)
        .where(*conditions)
        .order_by(state_priority, AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(max(1, int(limit)))
    )
    return list((await db.scalars(stmt)).all())


async def _load_space_blackboard_domain_state(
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
    topic_limit: int = SPACE_BLACKBOARD_TOPIC_QUERY_LIMIT,
    file_limit: int = SPACE_BLACKBOARD_FILE_QUERY_LIMIT,
) -> _SpaceBlackboardDomainState:
    """单点受控加载协作空间黑板共享状态，供 REST、路由 Prompt 与同伴看板统一派生。"""
    active_main_runs = await load_ordered_active_space_runs(
        db,
        space_id,
        exclude_run_id=exclude_run_id,
        limit=SPACE_BLACKBOARD_RUN_QUERY_LIMIT,
    )
    active_subagent_runs: list[AgentRun] = []
    if include_subagents:
        active_subagent_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.space_id == space_id,
                        AgentRun.parent_run_id.is_not(None),
                        AgentRun.state.not_in(TERMINAL_STATES),
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.update_time.desc(), AgentRun.create_time.desc(), AgentRun.id.desc())
                    .limit(SPACE_BLACKBOARD_RUN_QUERY_LIMIT)
                )
            ).all()
        )
    all_active_runs = [*active_main_runs, *active_subagent_runs]

    open_sessions = await list_space_topic_sessions(
        db,
        space_id,
        include_archived=False,
        include_automations=False,
        limit=topic_limit,
    )

    visible_files: list[SpaceBlackboardFileItem] = []
    if include_files:
        visible_files = await load_visible_space_blackboard_files(
            db,
            space_id,
            actor_id=actor_id,
            space_owner_id=space_owner_id,
            limit=file_limit,
        )

    agent_names: dict[int, str] = dict(seed_agent_names or {})
    missing_agent_ids = sorted(
        {
            int(aid)
            for aid in (
                *(s.agent_id for s in open_sessions),
                *(r.agent_id for r in all_active_runs),
            )
            if aid is not None and int(aid) not in agent_names
        }
    )
    if missing_agent_ids:
        for aid, aname in (
            await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(missing_agent_ids)))
        ).all():
            agent_names[int(aid)] = str(aname)

    session_title_by_id: dict[str, str] = {s.id: s.title for s in open_sessions}
    missing_session_ids = sorted({r.session_id for r in all_active_runs if r.session_id and r.session_id not in session_title_by_id})
    if missing_session_ids:
        missing_sessions = await get_space_topic_sessions_by_ids(db, space_id, missing_session_ids)
        for msid, msess in missing_sessions.items():
            session_title_by_id[msid] = msess.title

    input_by_run_id: dict[str, str] = {}
    if all_active_runs:
        for rid, content in (
            await db.execute(
                select(AgentRunMessage.run_id, AgentRunMessage.content).where(
                    AgentRunMessage.run_id.in_([r.id for r in all_active_runs]),
                    AgentRunMessage.role == MessageRole.USER,
                    AgentRunMessage.is_deleted == 0,
                )
            )
        ).all():
            input_by_run_id[str(rid)] = " ".join((content or "").strip().split())[:90]

    pending_interrupts: dict[str, str] = {}
    if include_pending_interrupts:
        interrupted_ids = [r.id for r in all_active_runs if r.state == RunState.INTERRUPTED]
        if interrupted_ids:
            for rid, kind in (
                await db.execute(
                    select(RunInterrupt.run_id, RunInterrupt.kind)
                    .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                    .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
                )
            ).all():
                pending_interrupts.setdefault(str(rid), str(kind))

    latest_msg_by_session = (
        await resolve_space_session_snippets(db, space_id, open_sessions)
        if include_snippets
        else {}
    )

    return _SpaceBlackboardDomainState(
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


def _format_in_flight_line(
    run: AgentRun,
    *,
    agent_names: dict[int, str],
    session_title_by_id: dict[str, str],
    input_by_run_id: dict[str, str],
    include_session_id: bool,
) -> str:
    actor_label = SPACE_ASSISTANT_NAME if run.agent_id is None else agent_names.get(int(run.agent_id), f"智能体#{run.agent_id}")
    prompt_snip = input_by_run_id.get(run.id, "")
    plan_prog = summarize_task_list_progress(run.task_list, max_in_progress=1)
    stitle = session_title_by_id.get(run.session_id or "", "")
    _, run_state_label = format_blackboard_prompt_run_state(run.state, run.active_interrupt_kind)
    prefix = f"- run_id={run.id} | session_id={run.session_id}" if include_session_id else f"- run_id={run.id}"
    line = f"{prefix} | 执行者={actor_label} | 状态={run_state_label}"
    if stitle:
        line += f" | 话题={stitle}"
    if prompt_snip:
        line += f' | 指令="{prompt_snip}"'
    if plan_prog:
        line += f" [{plan_prog}]"
    return line


async def build_space_blackboard_snapshot(
    db: AsyncSession,
    space_id: str,
    *,
    caller_actor_id: int | None = None,
    context_window: int | None = None,
    budgeter: ProportionalContextBudgeter | None = None,
) -> SpaceBlackboardSnapshot:
    """从统一受控查询派生路由 Prompt 黑板：委派名册 + 开放话题/在途任务动态态势 + 受控共享成果文件。"""
    active_budgeter = budgeter or ProportionalContextBudgeter()
    budget = active_budgeter.allocate(context_window=context_window)
    topic_budget = max(32, int(budget.blackboard_tokens * 0.50))
    in_flight_budget = max(32, int(budget.blackboard_tokens * 0.30))
    deliverable_budget = max(32, budget.blackboard_tokens - topic_budget - in_flight_budget)

    specialist_pairs = await load_runnable_space_specialists(db, space_id)
    runnable_agent_ids = frozenset(int(ag.id) for _sa, ag in specialist_pairs)
    seed_agent_names: dict[int, str] = {int(ag.id): ag.name for _sa, ag in specialist_pairs}

    space_row = await db.get(CollabSpace, space_id)
    assistant_ag = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    assistant_desc = (
        (assistant_ag.description or "").strip()[:140]
        if assistant_ag is not None and (assistant_ag.description or "").strip()
        else "通用群聊解答、共享文档分析整理"
    )
    assistant_parts: list[str] = [
        f"简介={assistant_desc}",
        "内置编排=查询/派发/修改/取消本群在途与排队任务（list_workspace_tasks/dispatch_workspace_task/update_queued_workspace_task/cancel_workspace_task）、"
        "幕后子代理委派汇总（delegate_to_agent）与群定时任务管理",
    ]
    if assistant_ag is not None:
        summary_actor = (
            int(space_row.assistant_delegated_by_user_id)
            if (space_row is not None and space_row.assistant_delegated_by_user_id is not None)
            else int(assistant_ag.owner_id)
        )
        asst_skills = (await list_authorized_agent_skill_summaries(db, [assistant_ag.id], summary_actor, limit_per_agent=8)).get(
            assistant_ag.id, []
        )
        asst_mcps = (
            await list_authorized_agent_mcp_summaries(
                db,
                [assistant_ag.id],
                summary_actor,
                caller_actor_id=caller_actor_id,
                limit_per_agent=8,
            )
        ).get(assistant_ag.id, [])
        if asst_skills:
            assistant_parts.append(f"已装备技能={'; '.join(asst_skills)[:180]}")
        if asst_mcps:
            assistant_parts.append(f"已装备工具={'; '.join(asst_mcps)[:180]}")

    spec_skills, spec_mcps = await load_space_specialist_capability_summaries(
        db,
        specialist_pairs,
        caller_actor_id=caller_actor_id,
        limit_per_agent=6,
    )

    roster_lines: list[str] = [f"- target_ref=space_assistant | name={SPACE_ASSISTANT_NAME} | {' | '.join(assistant_parts)}"]
    for _sa, ag in specialist_pairs:
        card = normalize_delegation_card(ag.delegation_card)
        roster_lines.append(
            format_specialist_roster_line(
                ag.name,
                target_ref=f"target_ref=agent:{ag.id}",
                description=ag.description,
                delegation_card=card,
                skills=spec_skills.get(ag.id, []),
                mcp_tools=spec_mcps.get(ag.id, []),
            )
        )

    state = await _load_space_blackboard_domain_state(
        db,
        space_id,
        actor_id=caller_actor_id,
        space_owner_id=int(space_row.owner_id) if space_row is not None else None,
        seed_agent_names=seed_agent_names,
        include_subagents=False,
        include_files=True,
        include_snippets=True,
        include_pending_interrupts=False,
    )

    runs_by_session: dict[str, list[AgentRun]] = {}
    busy_session_states: dict[str, str] = {}
    for run in state.active_main_runs:
        if run.session_id:
            runs_by_session.setdefault(run.session_id, []).append(run)
    for sid, s_runs in runs_by_session.items():
        busy_key, _ = format_blackboard_prompt_run_state(s_runs[0].state, s_runs[0].active_interrupt_kind)
        busy_session_states[sid] = busy_key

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
            busy_key, state_label = format_blackboard_prompt_run_state(
                head.state,
                head.active_interrupt_kind,
                extra_queued=len(s_runs) - 1,
            )
            busy_session_states[sess.id] = busy_key
            prompt_snip = state.input_by_run_id.get(head.id, "")
            plan_prog = summarize_task_list_progress(head.task_list, max_in_progress=1)
            active_detail = f' | 当前任务="{prompt_snip}"' if prompt_snip else ""
            if plan_prog:
                active_detail += f" [{plan_prog}]"
        else:
            state_label = "idle(空闲)"
            active_detail = ""
        latest_snip = state.latest_msg_by_session.get(sess.id, "")
        latest_detail = f' | 最近进展="{latest_snip}"' if latest_snip else ""
        all_topic_lines.append(f"- session_id={sess.id} | 归属={owner_label} | 状态={state_label} | 话题={sess.title}{active_detail}{latest_detail}")

    topic_lines, topic_overflow = pack_items_within_budget(
        all_topic_lines,
        topic_budget,
        render_fn=lambda line: line,
    )
    if topic_overflow > 0:
        topic_lines.append(f"… 另有 {topic_overflow} 个历史开放话题未展开")

    all_in_flight_lines = [
        _format_in_flight_line(
            run,
            agent_names=state.agent_names,
            session_title_by_id=state.session_title_by_id,
            input_by_run_id=state.input_by_run_id,
            include_session_id=True,
        )
        for run in state.active_main_runs
    ]
    in_flight_lines, in_flight_overflow = pack_items_within_budget(
        all_in_flight_lines,
        in_flight_budget,
        render_fn=lambda line: line,
    )
    if in_flight_overflow > 0:
        in_flight_lines.append(f"… 另有 {in_flight_overflow} 个在途/排队任务未展开")

    all_deliverable_lines = [
        f"- {fitem.filename} (v{fitem.version_no}, 来源={fitem.producer_name})"
        + (f" | 摘要={fitem.change_summary}" if fitem.change_summary else "")
        for fitem in state.visible_files
    ]
    deliverable_lines, deliverable_overflow = pack_items_within_budget(
        all_deliverable_lines,
        deliverable_budget,
        render_fn=lambda line: line,
    )
    if deliverable_overflow > 0:
        deliverable_lines.append(f"… 另有 {deliverable_overflow} 个共享文件未展开")

    return SpaceBlackboardSnapshot(
        roster_lines=tuple(roster_lines),
        topic_lines=tuple(topic_lines),
        in_flight_lines=tuple(in_flight_lines),
        deliverable_lines=tuple(deliverable_lines),
        latest_msg_by_session=state.latest_msg_by_session,
        runnable_agent_ids=runnable_agent_ids,
        busy_session_states=busy_session_states,
        topic_overflow_count=topic_overflow,
        in_flight_overflow_count=in_flight_overflow,
        deliverable_overflow_count=deliverable_overflow,
    )


def _project_space_blackboard_tasks(
    state: _SpaceBlackboardDomainState,
    *,
    include_subagents: bool,
    now: datetime,
) -> list[BlackboardTaskItemOut]:
    runs = [*state.active_main_runs, *state.active_subagent_runs] if include_subagents else list(state.active_main_runs)
    active_tasks: list[BlackboardTaskItemOut] = []
    for run in runs:
        is_sub = run.parent_run_id is not None
        if run.agent_id is not None:
            actor_name = state.agent_names.get(int(run.agent_id), f"智能体#{run.agent_id}")
        else:
            actor_name = (run.display_name or "临时子代理") if is_sub else SPACE_ASSISTANT_NAME
        intr_kind = safe_interrupt_kind(state.pending_interrupts.get(run.id) or run.active_interrupt_kind)
        status_kind, status_label = classify_blackboard_task_status(run.state, run.execution_phase, intr_kind)
        title = (
            run.display_name
            or state.session_title_by_id.get(run.session_id or "", "")
            or state.input_by_run_id.get(run.id, "")
            or actor_name
        )[:128]
        active_tasks.append(
            BlackboardTaskItemOut(
                run_id=run.id,
                session_id=run.session_id,
                thread_id=run.thread_id,
                relation="subagent" if is_sub else "space_task",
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
            0 if item.relation == "space_task" else 1,
            -blackboard_timestamp_seconds(item.updated_at),
            item.run_id,
        )
    )
    return active_tasks


def _project_space_blackboard_topics(
    state: _SpaceBlackboardDomainState,
) -> list[BlackboardRelatedTopicOut]:
    runs_by_session: dict[str, list[AgentRun]] = {}
    for run in state.active_main_runs:
        if run.session_id:
            runs_by_session.setdefault(run.session_id, []).append(run)

    related_topics: list[BlackboardRelatedTopicOut] = []
    for sess in state.open_sessions:
        actor_name = (
            SPACE_ASSISTANT_NAME
            if sess.agent_id is None
            else state.agent_names.get(int(sess.agent_id), f"智能体#{sess.agent_id}")
        )
        s_runs = runs_by_session.get(sess.id, [])
        if s_runs:
            head = s_runs[0]
            intr_kind = safe_interrupt_kind(state.pending_interrupts.get(head.id) or head.active_interrupt_kind)
            busy_state, status_label = classify_blackboard_task_status(head.state, head.execution_phase, intr_kind)
            if len(s_runs) > 1:
                status_label = f"{status_label}（+{len(s_runs) - 1}排队）"
            progress_summary = summarize_task_list_progress(head.task_list, max_in_progress=1)
        else:
            busy_state, status_label, progress_summary = "idle", "空闲", ""
        s_digest = normalize_topic_digest(
            sess.topic_digest_json,
            fallback_preview=sess.last_reply_preview or state.latest_msg_by_session.get(sess.id),
            fallback_updated_at=sess.updated_at,
        )
        goal = s_digest.goal if s_digest is not None else ""
        conclusion = s_digest.latest_conclusion if s_digest is not None else state.latest_msg_by_session.get(sess.id, "")
        related_topics.append(
            BlackboardRelatedTopicOut(
                session_id=sess.id,
                title=sess.title,
                agent_id=sess.agent_id,
                actor_name=actor_name,
                busy_state=busy_state,
                status_label=status_label,
                goal=goal,
                latest_conclusion=conclusion,
                progress_summary=progress_summary,
                updated_at=sess.updated_at,
            )
        )
    return related_topics


def _project_space_blackboard_files(
    visible_files: Sequence[SpaceBlackboardFileItem],
    *,
    mounted_path_by_artifact: Mapping[str, str] | None = None,
) -> list[BlackboardSharedFileOut]:
    return [
        BlackboardSharedFileOut(
            artifact_id=fitem.artifact_id,
            filename=fitem.filename,
            sandbox_path=(
                mounted_path_by_artifact.get(fitem.artifact_id, fitem.sandbox_path)
                if mounted_path_by_artifact is not None
                else fitem.sandbox_path
            ),
            version_no=fitem.version_no,
            producer_name=fitem.producer_name,
            producer_thread_id=None,
            media_type=fitem.media_type,
            byte_size=fitem.byte_size,
            change_summary=fitem.change_summary,
            note=None,
            updated_at=fitem.updated_at,
        )
        for fitem in visible_files
    ]


async def build_peer_in_flight_blackboard_lines(
    db: AsyncSession,
    space_id: str,
    *,
    exclude_run_id: str,
    context_window: int | None = None,
    budgeter: ProportionalContextBudgeter | None = None,
) -> list[str]:
    """供空间运行恢复增量上下文注入：复用统一黑板底层查询返回同群其他在途/排队/中断任务实时状态。"""
    now = shanghai_now(naive=True)
    state = await _load_space_blackboard_domain_state(
        db,
        space_id,
        include_subagents=False,
        include_files=False,
        include_snippets=False,
        include_pending_interrupts=True,
        exclude_run_id=exclude_run_id,
    )
    active_tasks = _project_space_blackboard_tasks(state, include_subagents=False, now=now)
    if not active_tasks:
        return []
    budget = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window)
    selected, overflow = pack_items_within_budget(
        active_tasks,
        budget.blackboard_tokens,
        render_fn=format_blackboard_task_line,
    )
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
    """与前端空间黑板严格同源：复用 _load_space_blackboard_domain_state 产出在途任务、开放话题与群共享文件三块文档。"""
    if run.space_id is None:
        return []
    now = shanghai_now(naive=True)
    space_owner_id = await db.scalar(
        select(CollabSpace.owner_id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0)
    )
    state = await _load_space_blackboard_domain_state(
        db,
        run.space_id,
        actor_id=None,
        space_owner_id=int(space_owner_id) if space_owner_id is not None else None,
        include_subagents=False,
        include_files=True,
        include_snippets=True,
        include_pending_interrupts=True,
        exclude_run_id=run.id,
    )

    budget = (budgeter or ProportionalContextBudgeter()).allocate(context_window=context_window)
    docs: list[ContextDocumentItem] = []

    active_tasks = _project_space_blackboard_tasks(state, include_subagents=False, now=now)
    if active_tasks:
        selected_tasks, task_overflow = pack_items_within_budget(
            active_tasks,
            budget.blackboard_tokens,
            render_fn=format_blackboard_task_line,
        )
        tasks_md = render_blackboard_tasks_markdown(selected_tasks, overflow_count=task_overflow)
        if tasks_md:
            docs.append(
                ContextDocumentItem(
                    source="collab_space_blackboard_tasks",
                    title="空间共享黑板：当前群内其他在途与排队任务实时看板",
                    content=tasks_md,
                )
            )

    related_topics = _project_space_blackboard_topics(state)
    if related_topics:
        selected_topics, topic_overflow = pack_items_within_budget(
            related_topics,
            budget.blackboard_tokens,
            render_fn=format_blackboard_topic_line,
        )
        topics_md = render_blackboard_topics_markdown(selected_topics, overflow_count=topic_overflow)
        if topics_md:
            docs.append(
                ContextDocumentItem(
                    source="collab_space_blackboard_topics",
                    title="空间共享黑板：群内开放话题目标与最新结论进展",
                    content=topics_md,
                )
            )

    if state.visible_files:
        explicit_rows = (
            await db.execute(
                select(AgentMessageAttachment.artifact_id, AgentMessageAttachment.filename)
                .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                .where(AgentRunMessage.run_id == run.id)
                .order_by(AgentMessageAttachment.position)
            )
        ).all()
        used_names: set[str] = set()
        mounted_path_by_artifact: dict[str, str] = {}
        for art_id, fname in explicit_rows:
            art_key = str(art_id)
            if art_key not in mounted_path_by_artifact:
                mounted_path_by_artifact[art_key] = f"/input/{safe_input_filename(str(fname), used_names)}"
        for fitem in state.visible_files:
            if fitem.artifact_id not in mounted_path_by_artifact:
                mounted_path_by_artifact[fitem.artifact_id] = f"/input/{safe_input_filename(fitem.filename, used_names)}"
        shared_files = _project_space_blackboard_files(
            state.visible_files,
            mounted_path_by_artifact=mounted_path_by_artifact,
        )
        selected_files, file_overflow = pack_items_within_budget(
            shared_files,
            budget.blackboard_tokens,
            render_fn=format_blackboard_file_line,
        )
        files_md = render_blackboard_files_markdown(selected_files, overflow_count=file_overflow)
        if files_md:
            docs.append(
                ContextDocumentItem(
                    source="collab_space_files",
                    title="已挂载至 /input 的群共享文件清单（最新版本，可直接用 read_file 或代码沙箱读取）",
                    content=files_md,
                )
            )

    return docs


async def build_space_blackboard_out(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
) -> BlackboardSnapshotOut:
    """校验空间成员身份后，复用统一受控查询构造对外协作空间结构化黑板快照。"""
    space, _member = await get_active_space_and_member(db, space_id, actor_id)
    now = shanghai_now(naive=True)

    state = await _load_space_blackboard_domain_state(
        db,
        space.id,
        actor_id=actor_id,
        space_owner_id=int(space.owner_id),
        include_subagents=True,
        include_files=True,
        include_snippets=True,
        include_pending_interrupts=True,
    )

    active_tasks = _project_space_blackboard_tasks(state, include_subagents=True, now=now)
    all_topics = _project_space_blackboard_topics(state)
    topics_overflow_count = max(0, len(all_topics) - _SPACE_BLACKBOARD_MAX_TOPICS)
    related_topics = all_topics[:_SPACE_BLACKBOARD_MAX_TOPICS]

    files_overflow_count = max(0, len(state.visible_files) - _SPACE_BLACKBOARD_MAX_FILES)
    shared_files = _project_space_blackboard_files(state.visible_files[:_SPACE_BLACKBOARD_MAX_FILES])

    snapshot_updated_at = max_blackboard_timestamp(
        [
            space.last_message_at,
            space.update_time or space.create_time,
            *(t.updated_at for t in active_tasks),
            *(rt.updated_at for rt in related_topics),
            *(sf.updated_at for sf in shared_files),
        ],
        fallback=space.create_time or now,
    )

    draft = BlackboardSnapshotOut(
        scope_kind="space",
        session_id=None,
        project_id=None,
        project_name=None,
        space_id=space.id,
        space_title=space.title,
        fingerprint="",
        updated_at=snapshot_updated_at,
        topic_digest=None,
        active_tasks=active_tasks,
        pending_inbox_count=0,
        pending_signals=[],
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
