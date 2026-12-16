from collections.abc import Sequence
from typing import Any

from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.common import MessageRole
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunExecutionMode,
    RunExecutionPhase,
    RunState,
    RunTriggerSource,
)
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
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
from app.schemas.blackboard import (
    BlackboardRelatedTopicOut,
    BlackboardSharedFileOut,
    BlackboardSignalItemOut,
    BlackboardSnapshotOut,
    BlackboardTaskItemOut,
    blackboard_timestamp_seconds,
    classify_run_blackboard_status,
    compute_blackboard_fingerprint,
    max_blackboard_timestamp,
    parse_blackboard_topic_digest,
)
from app.schemas.run import RunOut
from app.schemas.task_list import summarize_task_list_progress
from app.services.agents.service import can_access_run_agent
from app.services.artifacts.context import load_message_artifacts, load_message_attachments
from app.services.artifacts.store import list_session_files_overview
from app.services.projects.files import load_active_project_file_items
from app.services.projects.service import get_project_names_map
from app.services.runs.events import load_ag_ui_frames_by_runs
from app.services.runs.hooks import register_run_blackboard_provider
from app.services.runs.lifecycle import TERMINAL_STATES, drain_run_notifications, get_event_seq, get_event_seqs
from app.services.runs.queries import load_run_presentation
from app.services.runs.streaming.bus import notify_run_event
from app.services.runs.streaming.sse import build_run_stream
from app.services.sessions.delegation import compute_unseen_async_runs_for_main, create_user_subagent_run
from app.services.sessions.execution import create_session_run
from app.services.sessions.inbox import (
    INBOX_STATE_CLAIMED,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_PENDING,
    format_inbox_event_summary,
)
from app.services.sessions.service import SESSION_PLUGIN_NAME
from app.services.tools.approval import session_policy_output


async def inherited_messages(db: AsyncSession, session_id: str, owner_id: int) -> list[dict]:
    messages = await db.scalar(
        select(AgentSession.branch_messages).where(
            AgentSession.id == session_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
        )
    )
    return list(messages or [])


async def _load_subagents_by_parent(
    db: AsyncSession,
    owner_id: int,
    parent_run_ids: list[str],
) -> dict[str, list[dict]]:
    if not parent_run_ids:
        return {}
    children = list(
        await db.scalars(
            select(AgentRun)
            .where(
                AgentRun.parent_run_id.in_(parent_run_ids),
                AgentRun.is_deleted == 0,
            )
            .order_by(AgentRun.create_time, AgentRun.id)
        )
    )
    if not children:
        return {}
    child_ids = [c.id for c in children]
    agent_ids = sorted({c.agent_id for c in children if c.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        agent_names = {
            row.id: row.name
            for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()
        }
    assistant_msgs = list(
        await db.scalars(
            select(AgentRunMessage).where(
                AgentRunMessage.run_id.in_(child_ids),
                AgentRunMessage.role == MessageRole.ASSISTANT,
                AgentRunMessage.is_deleted == 0,
            )
        )
    )
    answer_by_run = {msg.run_id: msg.content for msg in assistant_msgs}
    artifacts_by_msg = await load_message_artifacts(db, owner_id, assistant_msgs)
    artifacts_by_run = {msg.run_id: artifacts_by_msg.get(msg.id, []) for msg in assistant_msgs}
    pres_by_run = await load_run_presentation(db, owner_id, child_ids)
    pending_interrupts: dict[str, str] = {}
    interrupted_ids = [c.id for c in children if c.state == RunState.INTERRUPTED]
    if interrupted_ids:
        for rid, kind in (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.id.desc())
            )
        ).all():
            pending_interrupts.setdefault(rid, kind)

    by_parent_thread: dict[tuple[str, str], list[AgentRun]] = {}
    thread_order: list[tuple[str, str]] = []
    for child in children:
        assert child.parent_run_id is not None
        key = (child.parent_run_id, child.thread_id)
        if key not in by_parent_thread:
            by_parent_thread[key] = []
            thread_order.append(key)
        by_parent_thread[key].append(child)

    grouped: dict[str, list[dict]] = {}
    for parent_id, thread_id in thread_order:
        group = by_parent_thread[(parent_id, thread_id)]
        first = group[0]
        latest = group[-1]
        latest_pres = pres_by_run.get(latest.id, {})
        latest_answer = answer_by_run.get(latest.id, "")
        if not latest_answer:
            for item in reversed(group[:-1]):
                if answer_by_run.get(item.id):
                    latest_answer = answer_by_run[item.id]
                    break
        latest_reasoning = latest_pres.get("reasoning_content", "")
        if not latest_reasoning:
            for item in reversed(group[:-1]):
                prev_reason = pres_by_run.get(item.id, {}).get("reasoning_content", "")
                if prev_reason:
                    latest_reasoning = prev_reason
                    break
        merged_artifacts: list[dict] = []
        seen_artifact_ids: set[str] = set()
        for item in group:
            for art in artifacts_by_run.get(item.id, ()):
                aid = art.get("artifact_id") if isinstance(art, dict) else getattr(art, "artifact_id", None)
                if aid and aid in seen_artifact_ids:
                    continue
                if aid:
                    seen_artifact_ids.add(aid)
                merged_artifacts.append(art)
        summary = SubagentRunSummaryOut(
            id=latest.id,
            thread_id=thread_id,
            agent_id=latest.agent_id,
            agent_name=agent_names.get(latest.agent_id) if latest.agent_id is not None else (latest.display_name or "临时子代理"),
            display_name=latest.display_name or first.display_name,
            workspace_mode=AgentWorkspaceMode(latest.workspace_mode or AgentWorkspaceMode.SHARED.value),
            trigger_source=RunTriggerSource(latest.trigger_source or RunTriggerSource.DELEGATION.value),
            execution_mode=RunExecutionMode(latest.execution_mode or RunExecutionMode.SYNC.value),
            state=RunState(latest.state),
            failure_code=latest.failure_code,
            interrupt_kind=InterruptKind(pending_interrupts[latest.id]) if latest.id in pending_interrupts else None,
            answer=latest_answer,
            partial_content=latest_pres.get("partial_content", ""),
            reasoning_content=latest_reasoning,
            artifacts=merged_artifacts,
            create_time=first.create_time,
            finished_at=latest.finished_at,
        )
        grouped.setdefault(parent_id, []).append(summary.model_dump(mode="json"))
    return grouped


async def list_session_files(
    db: AsyncSession,
    session: AgentSession,
    owner_id: int,
) -> list[SessionFileOut]:
    rows = await list_session_files_overview(db, session.id, owner_id)
    return [SessionFileOut.model_validate(item) for item in rows]


async def list_session_subagent_threads(
    db: AsyncSession,
    session: AgentSession,
    owner_id: int,
) -> list[SubagentThreadSummaryOut]:
    """按 thread_id 聚合当前会话内所有有权访问的子代理线程摘要。"""
    runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.session_id == session.id,
                    AgentRun.parent_run_id.is_not(None),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )
    if not runs:
        return []
    distinct_agent_ids = sorted({r.agent_id for r in runs if r.agent_id is not None})
    allowed_agent_ids: set[int] = set()
    for aid in distinct_agent_ids:
        if await can_access_run_agent(db, aid, owner_id):
            allowed_agent_ids.add(aid)
    visible_runs = [r for r in runs if r.agent_id is None or r.agent_id in allowed_agent_ids]
    if not visible_runs:
        return []

    agent_names: dict[int, str] = {}
    if allowed_agent_ids:
        agent_names = {
            row.id: row.name
            for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(sorted(allowed_agent_ids))))).all()
        }

    threads: dict[str, list[AgentRun]] = {}
    for run in visible_runs:
        threads.setdefault(run.thread_id, []).append(run)

    unseen_runs = await compute_unseen_async_runs_for_main(db, session.id)
    unseen_by_thread: dict[str, list[AgentRun]] = {}
    for u_run in unseen_runs:
        unseen_by_thread.setdefault(u_run.thread_id, []).append(u_run)

    target_run_ids = list(
        dict.fromkeys([group[-1].id for group in threads.values()] + [u.id for u in unseen_runs])
    )
    assistant_msgs = list(
        (
            await db.scalars(
                select(AgentRunMessage).where(
                    AgentRunMessage.run_id.in_(target_run_ids),
                    AgentRunMessage.role == MessageRole.ASSISTANT,
                    AgentRunMessage.is_deleted == 0,
                )
            )
        ).all()
    )
    latest_answers = {msg.run_id: msg.content for msg in assistant_msgs}
    artifacts_by_msg = await load_message_artifacts(db, owner_id, assistant_msgs, include_turn_children=False)
    artifacts_by_run = {msg.run_id: artifacts_by_msg.get(msg.id, []) for msg in assistant_msgs}

    interrupted_ids = [group[-1].id for group in threads.values() if group[-1].state == RunState.INTERRUPTED]
    pending_interrupts: dict[str, tuple[str, str]] = {}
    if interrupted_ids:
        for rid, iid, kind in (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            )
        ).all():
            pending_interrupts.setdefault(rid, (iid, kind))

    summaries: list[SubagentThreadSummaryOut] = []
    for thread_id, group in threads.items():
        first = group[0]
        latest = group[-1]
        agent_name = agent_names.get(latest.agent_id) if latest.agent_id is not None else (latest.display_name or "临时子代理")
        user_turns = sum(1 for item in group if item.trigger_source == RunTriggerSource.USER_DIRECT.value)
        thread_unseen = unseen_by_thread.get(thread_id, [])
        source_runs = thread_unseen if thread_unseen else [latest]
        deliverable_by_name: dict[str, dict] = {}
        deliverable_order: list[str] = []
        for s_run in source_runs:
            for art in artifacts_by_run.get(s_run.id, ()):
                fname = str(art.get("filename") or art.get("artifact_id") or "")
                if fname not in deliverable_by_name:
                    deliverable_order.append(fname)
                deliverable_by_name[fname] = art
        latest_deliverables = [deliverable_by_name[name] for name in deliverable_order]
        pend = pending_interrupts.get(latest.id)
        summaries.append(
            SubagentThreadSummaryOut(
                thread_id=thread_id,
                session_id=session.id,
                agent_id=latest.agent_id,
                agent_name=agent_name,
                display_name=latest.display_name or first.display_name or agent_name,
                workspace_mode=AgentWorkspaceMode(latest.workspace_mode or AgentWorkspaceMode.SHARED.value),
                latest_run_id=latest.id,
                latest_state=RunState(latest.state),
                latest_failure_code=latest.failure_code,
                interrupt_kind=InterruptKind(pend[1]) if pend is not None else None,
                pending_interrupt_id=pend[0] if pend is not None else None,
                turn_count=len(group),
                user_turn_count=user_turns,
                latest_trigger_source=RunTriggerSource(latest.trigger_source or RunTriggerSource.DELEGATION.value),
                execution_mode=RunExecutionMode(latest.execution_mode or RunExecutionMode.SYNC.value),
                pending_main_sync_count=len(thread_unseen),
                latest_deliverables=latest_deliverables,
                latest_answer=(latest_answers.get(latest.id) or "")[:400],
                created_at=first.create_time,
                updated_at=latest.update_time or latest.create_time,
                finished_at=latest.finished_at,
            )
        )
    return summaries


async def load_subagent_thread_detail(
    db: AsyncSession,
    session: AgentSession,
    thread_id: str,
    owner_id: int,
) -> SubagentThreadDetailOut:
    """加载指定子代理线程的完整多轮历史及每轮 AG-UI 投影事件帧。"""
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
    if not runs:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="子代理线程不存在")
    latest = runs[-1]
    if latest.agent_id is not None and not await can_access_run_agent(db, latest.agent_id, owner_id):
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="子代理线程不存在")

    agent_name: str | None = None
    if latest.agent_id is not None:
        agent_name = await db.scalar(select(AgentConfig.name).where(AgentConfig.id == latest.agent_id))
    if not agent_name:
        agent_name = latest.display_name or "临时子代理"

    run_ids = [r.id for r in runs]
    all_msgs = list(
        (
            await db.scalars(
                select(AgentRunMessage)
                .where(
                    AgentRunMessage.run_id.in_(run_ids),
                    AgentRunMessage.owner_id == owner_id,
                    AgentRunMessage.is_deleted == 0,
                )
                .order_by(AgentRunMessage.id)
            )
        ).all()
    )
    user_msgs = [m for m in all_msgs if m.role == MessageRole.USER]
    assistant_msgs = [m for m in all_msgs if m.role == MessageRole.ASSISTANT]
    user_msg_by_run = {m.run_id: m for m in user_msgs}
    assistant_msg_by_run = {m.run_id: m for m in assistant_msgs}

    attachments_by_msg = await load_message_attachments(db, owner_id, [m.id for m in user_msgs])
    artifacts_by_msg = await load_message_artifacts(db, owner_id, assistant_msgs)
    pres_by_run = await load_run_presentation(db, owner_id, run_ids)
    seqs = await get_event_seqs(db, run_ids)

    interrupted_ids = [r.id for r in runs if r.state == RunState.INTERRUPTED]
    pending_interrupts: dict[str, tuple[str, str]] = {}
    if interrupted_ids:
        for rid, iid, kind in (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
            )
        ).all():
            pending_interrupts.setdefault(rid, (iid, kind))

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
    ) is not None

    frames_by_run = await load_ag_ui_frames_by_runs(db, run_ids)
    turns: list[SubagentThreadTurnOut] = []
    for run in runs:
        frames = frames_by_run.get(run.id, [])
        u_msg = user_msg_by_run.get(run.id)
        a_msg = assistant_msg_by_run.get(run.id)
        pres = pres_by_run.get(run.id, {})
        pend = pending_interrupts.get(run.id)
        turns.append(
            SubagentThreadTurnOut(
                run_id=run.id,
                parent_run_id=run.parent_run_id,
                trigger_source=RunTriggerSource(run.trigger_source or RunTriggerSource.DELEGATION.value),
                state=RunState(run.state),
                failure_code=run.failure_code,
                interrupt_kind=InterruptKind(pend[1]) if pend is not None else None,
                pending_interrupt_id=pend[0] if pend is not None else None,
                input_text=u_msg.content if u_msg is not None else "",
                answer=a_msg.content if a_msg is not None else "",
                partial_content=pres.get("partial_content", ""),
                reasoning_content=pres.get("reasoning_content", ""),
                task_list=run.task_list,
                attachments=attachments_by_msg.get(u_msg.id, []) if u_msg is not None else [],
                artifacts=artifacts_by_msg.get(a_msg.id, []) if a_msg is not None else [],
                frames=frames,
                event_seq=seqs.get(run.id, 0),
                created_at=run.create_time,
                finished_at=run.finished_at,
            )
        )

    unseen_runs = await compute_unseen_async_runs_for_main(db, session.id)
    pending_sync_count = sum(1 for item in unseen_runs if item.thread_id == thread_id)
    latest_pend = pending_interrupts.get(latest.id)
    workspace_mode_val = latest.workspace_mode or AgentWorkspaceMode.SHARED.value
    can_steer = latest.state not in TERMINAL_STATES and latest.state != RunState.CANCEL_REQUESTED
    can_send_message = (
        (not session.archived)
        and (latest.state in TERMINAL_STATES)
        and (workspace_mode_val != AgentWorkspaceMode.SHARED.value or not main_active)
    )
    return SubagentThreadDetailOut(
        thread_id=thread_id,
        session_id=session.id,
        agent_id=latest.agent_id,
        agent_name=agent_name,
        display_name=latest.display_name or runs[0].display_name or agent_name,
        workspace_mode=AgentWorkspaceMode(workspace_mode_val),
        latest_state=RunState(latest.state),
        latest_run_id=latest.id,
        execution_mode=RunExecutionMode(latest.execution_mode or RunExecutionMode.SYNC.value),
        pending_main_sync_count=pending_sync_count,
        interrupt_kind=InterruptKind(latest_pend[1]) if latest_pend is not None else None,
        pending_interrupt_id=latest_pend[0] if latest_pend is not None else None,
        main_run_active=main_active,
        can_steer=can_steer,
        can_send_message=can_send_message,
        turns=turns,
    )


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
        messages = list(preloaded_messages)
    else:
        statement = (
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
            statement = statement.where(AgentRunMessage.id < before_message_id)
        if limit is not None:
            statement = statement.order_by(AgentRunMessage.id.desc()).limit(limit)
            messages = list(reversed((await db.scalars(statement)).all()))
        else:
            messages = list((await db.scalars(statement.order_by(AgentRunMessage.id))).all())
    if not messages:
        return {}
    run_ids = list({item.run_id for item in messages})
    by_message = await load_message_attachments(db, owner_id, [item.id for item in messages])
    by_artifact = await load_message_artifacts(db, owner_id, messages, include_turn_children=True)
    presentation = await load_run_presentation(db, owner_id, run_ids)
    subagents_by_run = await _load_subagents_by_parent(db, owner_id, run_ids)
    model_rows = (
        await db.execute(
            select(
                AgentRun.id,
                AgentRun.agent_id,
                AgentRun.handoff_from_run_id,
                AgentRun.handoff_reason,
                AgentRun.model_id,
                AgentRun.task_list,
                AgentRun.mentioned_agent_ids,
                ModelCatalog.display_name,
                ProviderConnection.name.label("provider_name"),
            )
            .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
            .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(AgentRun.id.in_(run_ids)),
        )
    ).all()
    model_labels = {row.id: row for row in model_rows}
    handoff_source_run_ids = sorted({str(row.handoff_from_run_id) for row in model_labels.values() if row.handoff_from_run_id})
    handoff_source_agent_by_run: dict[str, int | None] = {}
    if handoff_source_run_ids:
        handoff_source_agent_by_run = {
            row.id: row.agent_id
            for row in (await db.execute(select(AgentRun.id, AgentRun.agent_id).where(AgentRun.id.in_(handoff_source_run_ids)))).all()
        }
    all_agent_ids = sorted(
        {
            *[int(row.agent_id) for row in model_labels.values() if row.agent_id is not None],
            *[int(aid) for aid in handoff_source_agent_by_run.values() if aid is not None],
            *[
                int(mid)
                for row in model_labels.values()
                for mid in (row.mentioned_agent_ids or ())
                if isinstance(mid, int) and mid > 0
            ],
        }
    )
    agent_names: dict[int, str] = {}
    if all_agent_ids:
        agent_names = {
            row.id: row.name
            for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(all_agent_ids)))).all()
        }
    result = {}
    for item in messages:
        data = SessionMessageOut(
            id=str(item.id),
            run_id=item.run_id,
            role=MessageRole(item.role),
            content=item.content,
            created_at=item.create_time,
        ).model_dump(mode="json")
        label = model_labels.get(item.run_id)
        data["agent_id"] = label.agent_id if label else None
        data["agent_name"] = agent_names.get(label.agent_id) if (label and label.agent_id is not None) else None
        data["handoff_from_run_id"] = label.handoff_from_run_id if label else None
        if label and label.handoff_from_run_id:
            src_aid = handoff_source_agent_by_run.get(label.handoff_from_run_id)
            data["handoff_from_agent_name"] = agent_names.get(src_aid) if src_aid is not None else None
        else:
            data["handoff_from_agent_name"] = None
        data["handoff_reason"] = label.handoff_reason if label else None
        data["model_id"] = label.model_id if label else None
        data["model_name"] = label.display_name if label else None
        data["provider_name"] = label.provider_name if label else None
        data["task_list"] = label.task_list if label else None
        data["attachments"] = by_message.get(item.id, [])
        data["artifacts"] = by_artifact.get(item.id, [])
        data["subagents"] = subagents_by_run.get(item.run_id, [])
        if item.role == MessageRole.USER and label and label.mentioned_agent_ids:
            data["mentioned_agents"] = [
                {"id": int(mid), "name": agent_names.get(int(mid), f"Agent #{mid}")}
                for mid in label.mentioned_agent_ids
                if isinstance(mid, int) and mid > 0
            ]
        else:
            data["mentioned_agents"] = []
        data.update(presentation.get(item.run_id, {}))
        data.pop("content")
        data.pop("role")
        result[item.ag_ui_message_id or str(item.id)] = data
    return result


async def load_session_messages_page(
    db: AsyncSession,
    session: AgentSession,
    owner_id: int,
    *,
    before: str | None = None,
    limit: int = 50,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionMessagesPageOut:
    """领域原生游标分页消息查询：返回自包含 snake_case 消息列表，支持向前翻页。"""
    before_id: int | None = None
    if before is not None:
        if not before.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_CURSOR", detail="消息游标无效")
        before_id = int(before)

    prefix = await inherited_messages(db, session.id, owner_id) if session.source_run_id else []
    statement = (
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
        statement = statement.where(AgentRunMessage.id < before_id)
    fetched = list((await db.scalars(statement.order_by(AgentRunMessage.id.desc()).limit(limit + 1))).all())
    has_more_db = len(fetched) > limit
    page_rows = list(reversed(fetched[:limit]))

    details = await load_session_message_details(
        db,
        session.id,
        owner_id,
        preloaded_messages=page_rows,
    )
    items: list[SessionMessageOut] = []
    if not has_more_db and before_id is None and prefix:
        for inherited in prefix:
            role_val = inherited.get("role")
            if role_val not in (MessageRole.USER, MessageRole.ASSISTANT):
                continue
            items.append(
                SessionMessageOut(
                    id=str(inherited.get("id") or ""),
                    run_id=None,
                    inherited=True,
                    role=MessageRole(role_val),
                    content=str(inherited.get("content") or ""),
                )
            )
    for row in page_rows:
        key = row.ag_ui_message_id or str(row.id)
        extra = dict(details.get(key) or {})
        extra["id"] = str(row.id)
        extra["run_id"] = row.run_id
        extra["role"] = MessageRole(row.role)
        extra["content"] = row.content
        extra["created_at"] = row.create_time
        items.append(SessionMessageOut.model_validate(extra))

    next_cursor = str(page_rows[0].id) if has_more_db and page_rows else None
    policy = SessionApprovalPolicyOut.model_validate(session_policy_output(session, run_settings=run_settings))
    return SessionMessagesPageOut(
        items=items,
        next_cursor=next_cursor,
        has_more=has_more_db,
        inherited_message_count=len(prefix),
        session_version=session.version,
        approval_policy=policy,
    )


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
    redis_enabled: bool = False,
) -> StreamingResponse | RunOut:
    """领域原生对话提交：Accept: text/event-stream 直接开 SSE 流，否则返回 RunOut。"""
    draft = SessionRunCreateIn(
        **body.model_dump(),
        request_key=idempotency_key,
        expected_session_version=expected_session_version,
    )
    run = await create_session_run(
        session_id,
        draft,
        actor,
        db,
        artifact_settings=artifact_settings,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
        redis_enabled=redis_enabled,
    )
    event_seq = await get_event_seq(db, run.id)
    await notify_run_event(run.id, event_seq, redis_enabled=redis_enabled)
    await drain_run_notifications(db, redis_enabled=redis_enabled)

    accept = (request.headers.get("accept") or "").lower()
    if "text/event-stream" in accept:
        response = await build_run_stream(
            run.id,
            request,
            actor,
            db,
            after=0,
            include_children=True,
            redis_enabled=redis_enabled,
        )
        response.headers["X-Y-Point-Run-ID"] = run.id
        response.headers["X-Y-Point-After"] = "0"
        return response
    return RunOut.from_run(run, event_seq)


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
    redis_enabled: bool = False,
) -> StreamingResponse | RunOut:
    """用户在子代理线程内直接发起新一轮对话：Accept: text/event-stream 直接开 SSE 流，否则返回 RunOut。"""
    run = await create_user_subagent_run(
        db,
        session,
        thread_id,
        body,
        actor,
        idempotency_key=idempotency_key,
        artifact_settings=artifact_settings,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
        redis_enabled=redis_enabled,
    )
    event_seq = await get_event_seq(db, run.id)
    accept = (request.headers.get("accept") or "").lower()
    if "text/event-stream" in accept:
        response = await build_run_stream(
            run.id,
            request,
            actor,
            db,
            after=0,
            include_children=False,
            redis_enabled=redis_enabled,
        )
        response.headers["X-Y-Point-Run-ID"] = run.id
        response.headers["X-Y-Point-After"] = "0"
        return response
    return RunOut.from_run(run, event_seq)


_BLACKBOARD_MAX_RELATED_TOPICS = 12
_BLACKBOARD_MAX_SHARED_FILES = 20
_BLACKBOARD_MAX_PENDING_SIGNALS = 10
_BLACKBOARD_MAX_RECENT_CONSUMED_SIGNALS = 4


def _safe_interrupt_kind(raw: str | None) -> InterruptKind | None:
    if not raw:
        return None
    try:
        return InterruptKind(raw)
    except ValueError:
        return None


async def build_session_blackboard_out(
    db: AsyncSession,
    session: AgentSession,
    actor_id: int,
) -> BlackboardSnapshotOut:
    """聚合默认个人会话或项目工作区会话的结构化协作黑板快照。"""
    is_project = session.project_id is not None
    scope_kind = "project" if is_project else "session"
    project_name: str | None = None
    if session.project_id is not None:
        project_names = await get_project_names_map(db, actor_id, [session.project_id])
        project_name = project_names.get(session.project_id)

    now = shanghai_now(naive=True)
    topic_digest = parse_blackboard_topic_digest(
        session.topic_digest_json,
        fallback_preview=session.last_reply_preview,
        fallback_updated_at=session.update_time or session.create_time,
    )

    # 1. 当前会话未结束子代理 + 待同步异步完成子代理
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

    allowed_agent_ids: set[int] = set()
    for aid in sorted({r.agent_id for r in candidate_subagents if r.agent_id is not None}):
        if await can_access_run_agent(db, aid, actor_id):
            allowed_agent_ids.add(aid)
    visible_subagents = [r for r in candidate_subagents if r.agent_id is None or r.agent_id in allowed_agent_ids]

    # 2. 同项目其他活跃主运行（仅项目工作区）
    peer_project_runs: list[AgentRun] = []
    if session.project_id is not None:
        peer_project_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.project_id == session.project_id,
                        AgentRun.owner_id == actor_id,
                        AgentRun.space_id.is_(None),
                        AgentRun.parent_run_id.is_(None),
                        AgentRun.session_id != session.id,
                        AgentRun.state.not_in(TERMINAL_STATES),
                        AgentRun.is_deleted == 0,
                    )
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
        total_siblings = int(await db.scalar(select(func.count(AgentSession.id)).where(*sib_conds)) or 0)
        sibling_sessions = list(
            (
                await db.scalars(
                    select(AgentSession)
                    .where(*sib_conds)
                    .order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
                    .limit(_BLACKBOARD_MAX_RELATED_TOPICS)
                )
            ).all()
        )
        topics_overflow_count = max(0, total_siblings - len(sibling_sessions))

    all_task_runs = [*visible_subagents, *peer_project_runs]
    needed_agent_ids = sorted(
        {
            int(aid)
            for aid in (
                *(r.agent_id for r in all_task_runs),
                *(s.agent_id for s in sibling_sessions),
            )
            if aid is not None
        }
    )
    agent_names: dict[int, str] = {}
    if needed_agent_ids:
        for aid, aname in (
            await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(needed_agent_ids)))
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
            agent_names.get(run.agent_id, f"智能体#{run.agent_id}")
            if run.agent_id is not None
            else (run.display_name or "临时子代理")
        )
        intr_kind = _safe_interrupt_kind(pending_interrupts.get(run.id) or run.active_interrupt_kind)
        status_kind, status_label = classify_run_blackboard_status(run.state, run.execution_phase, intr_kind)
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
        actor_name = agent_names.get(run.agent_id, f"智能体#{run.agent_id}") if run.agent_id is not None else "默认主控"
        intr_kind = _safe_interrupt_kind(pending_interrupts.get(run.id) or run.active_interrupt_kind)
        status_kind, status_label = classify_run_blackboard_status(run.state, run.execution_phase, intr_kind)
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

    # 4. 收件箱待消费与最近已投递信号
    pending_inbox_count = int(
        await db.scalar(
            select(func.count(SessionInboxEvent.id)).where(
                SessionInboxEvent.session_id == session.id,
                SessionInboxEvent.state.in_((INBOX_STATE_PENDING, INBOX_STATE_CLAIMED)),
                SessionInboxEvent.is_deleted == 0,
            )
        )
        or 0
    )
    pending_rows = list(
        (
            await db.scalars(
                select(SessionInboxEvent)
                .where(
                    SessionInboxEvent.session_id == session.id,
                    SessionInboxEvent.state.in_((INBOX_STATE_PENDING, INBOX_STATE_CLAIMED)),
                    SessionInboxEvent.is_deleted == 0,
                )
                .order_by(SessionInboxEvent.create_time.desc(), SessionInboxEvent.id.desc())
                .limit(_BLACKBOARD_MAX_PENDING_SIGNALS)
            )
        ).all()
    )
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
        actor_name = agent_names.get(sib.agent_id, f"智能体#{sib.agent_id}") if sib.agent_id is not None else "默认主控"
        active_peer = peer_run_by_session.get(sib.id)
        if active_peer is not None:
            intr_kind = _safe_interrupt_kind(pending_interrupts.get(active_peer.id) or active_peer.active_interrupt_kind)
            busy_state, status_label = classify_run_blackboard_status(active_peer.state, active_peer.execution_phase, intr_kind)
            progress_summary = summarize_task_list_progress(active_peer.task_list, max_in_progress=1)
        else:
            busy_state, status_label, progress_summary = "idle", "空闲", ""
        sib_digest = parse_blackboard_topic_digest(
            sib.topic_digest_json,
            fallback_preview=sib.last_reply_preview,
            fallback_updated_at=sib.update_time or sib.create_time,
        )
        conclusion = sib_digest.latest_conclusion if sib_digest is not None else ""
        if not conclusion and sib_digest is not None:
            conclusion = sib_digest.goal
        related_topics.append(
            BlackboardRelatedTopicOut(
                session_id=sib.id,
                title=sib.title,
                agent_id=sib.agent_id,
                actor_name=actor_name,
                busy_state=busy_state,
                status_label=status_label,
                latest_conclusion=conclusion,
                progress_summary=progress_summary,
                updated_at=sib.update_time or sib.create_time or now,
            )
        )

    # 6. 共享文件（项目工作区）或会话生成交付物（默认工作区）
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
                    version_no=item.version_no,
                    producer_name=item.producer_name,
                    producer_thread_id=None,
                    media_type=item.media_type,
                    byte_size=item.byte_size,
                    change_summary=item.change_summary,
                    updated_at=item.created_at,
                )
            )
    else:
        sess_files = await list_session_files_overview(db, session.id, actor_id)
        deliverables = [f for f in sess_files if str(f.get("source") or "") == ArtifactOrigin.GENERATED.value]
        files_overflow_count = max(0, len(deliverables) - _BLACKBOARD_MAX_SHARED_FILES)
        for item in deliverables[:_BLACKBOARD_MAX_SHARED_FILES]:
            shared_files.append(
                BlackboardSharedFileOut(
                    artifact_id=str(item["artifact_id"]),
                    filename=str(item["filename"]),
                    version_no=max(1, int(item.get("version_count") or 1)),
                    producer_name=str(item.get("producer_name") or "主控助手"),
                    producer_thread_id=str(item["producer_thread_id"]) if item.get("producer_thread_id") else None,
                    media_type=str(item.get("media_type") or "application/octet-stream"),
                    byte_size=max(0, int(item.get("byte_size") or 0)),
                    change_summary=str(item["change_summary"]) if item.get("change_summary") else None,
                    updated_at=item.get("created_at") or now,
                )
            )

    snapshot_updated_at = max_blackboard_timestamp(
        [
            session.update_time or session.create_time,
            topic_digest.updated_at if topic_digest is not None else None,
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
        topic_digest=topic_digest,
        active_tasks=active_tasks,
        pending_inbox_count=pending_inbox_count,
        pending_signals=pending_signals,
        related_topics=related_topics,
        topics_overflow_count=topics_overflow_count,
        shared_files=shared_files,
        files_overflow_count=files_overflow_count,
    )
    return draft.model_copy(update={"fingerprint": compute_blackboard_fingerprint(draft)})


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
