# -*- coding: utf-8 -*-
"""会话域核心服务：生命周期、模型校验、监督树取消、原地回退、空间话题与统一 Run 派生管线。"""

from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptState, RunExecutionMode, RunState, SessionModelReason
from app.core.registry import PluginSlot
from app.core.settings import AppSettings, ArtifactStorageSettings, McpSettings, RunRuntimeSettings, WorkerSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import SessionCancelOut, SessionCreateIn, SessionOut, SessionPageOut, SessionRewindOut, SessionUpdateIn
from app.schemas.blackboard import build_topic_digest_payload
from app.schemas.task_list import get_session_task_record, rebuild_session_task_ledger_from_runs
from app.services.agents.service import (
    agent_requires_tools,
    can_read_agent_history,
    ensure_user_default_agent,
    extract_published_agent_mcp_connections,
    extract_published_agent_skill_ids,
    is_agent_published,
    load_invokable_agent,
    project_agent_for_consumer,
    render_agent_prompt,
    resolve_direct_agent_workspace_mode,
)
from app.services.artifacts.context import filter_vision_context_ids, save_run_attachments
from app.services.artifacts.store import list_ready_deliverables_by_runs
from app.services.auth.approvals import build_revoked_policy, register_approval_policy_store, session_policy_output
from app.services.auth.identity import audit
from app.services.projects.service import (
    ProjectSummary,
    get_owned_project_summary,
    get_project_names_map,
    register_project_counts_provider,
    register_project_delete_listener,
    touch_project_activity,
)
from app.services.providers.availability import check_model_eligibility, effective_capabilities, list_eligible_text_models
from app.services.runtime.contracts import (
    evaluate_run_access,
    register_checkpoint_pointer_store,
    register_run_completion_hook,
    register_session_supervision_cancel_hook,
)
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    collect_descendant_runs,
    create_run,
    drain_run_notifications,
    is_unstarted_queued_run,
    queue_blackboard_revision,
    queue_run_notification,
    queue_worker_wakeup,
)
from app.services.runtime.steps import load_latest_thread_snapshot, load_step_snapshot
from app.services.runtime.streaming.sse import bump_blackboard_revision
from app.services.runtime.supervision import cancel_session_runs_batch, list_child_runs, soft_delete_runs_batch
from app.services.sandbox.lifecycle import destroy_scope_sandbox
from app.services.skills.bindings import copy_run_skills, snapshot_run_skills
from app.services.tools.bindings import snapshot_run_tools
from app.services.tools.execution import register_session_task_archive_loader

SESSION_PLUGIN_NAME = "sessions"


@dataclass(frozen=True, slots=True)
class SpaceDelegationTarget:
    agent_id: int
    credential_actor_id: int
    workspace_mode: str
    access_tier: str
    fallback_model_id: int | None = None


SpaceDelegationTargetResolver = Callable[[AsyncSession, AgentRun, int], Awaitable[SpaceDelegationTarget | None]]
SPACE_DELEGATION_TARGET_RESOLVER_SLOT: PluginSlot[SpaceDelegationTargetResolver] = PluginSlot("sessions.delegation.space_target_resolver")


def register_space_delegation_target_resolver(resolver: SpaceDelegationTargetResolver) -> None:
    SPACE_DELEGATION_TARGET_RESOLVER_SLOT.set(resolver)


async def resolve_space_delegation_target(db: AsyncSession, probe_run: AgentRun, target_agent_id: int) -> SpaceDelegationTarget | None:
    resolver = SPACE_DELEGATION_TARGET_RESOLVER_SLOT.get()
    return await resolver(db, probe_run, target_agent_id) if resolver is not None else None


@dataclass(frozen=True, slots=True)
class SpaceTopicSessionSummary:
    """协作空间话题会话只读摘要（供 spaces 域跨边界消费）。"""

    id: str
    space_id: str
    owner_id: int
    agent_id: int | None
    model_id: int | None
    thread_id: str
    title: str
    archived: bool
    automation_id: str | None
    version: int
    created_at: datetime
    updated_at: datetime
    last_reply_seq: int | None = None
    last_reply_preview: str | None = None
    topic_digest_json: dict[str, Any] | None = None
    cancel_epoch: int = 0


def _to_space_topic_summary(s: AgentSession) -> SpaceTopicSessionSummary:
    now = shanghai_now(naive=True)
    raw_digest = getattr(s, "topic_digest_json", None)
    return SpaceTopicSessionSummary(
        id=s.id,
        space_id=str(s.space_id or ""),
        owner_id=s.owner_id,
        agent_id=s.agent_id,
        model_id=s.model_id,
        thread_id=s.thread_id,
        title=s.title,
        archived=bool(s.archived),
        automation_id=s.automation_id,
        version=s.version,
        created_at=s.create_time or now,
        updated_at=s.update_time or now,
        last_reply_seq=s.last_reply_seq,
        last_reply_preview=s.last_reply_preview,
        topic_digest_json=dict(raw_digest) if isinstance(raw_digest, dict) else None,
        cancel_epoch=int(getattr(s, "cancel_epoch", 0) or 0),
    )


async def create_space_topic_session(
    db: AsyncSession,
    *,
    space_id: str,
    creator_id: int,
    agent_id: int | None,
    model_id: int | None,
    title: str,
    automation_id: str | None = None,
) -> SpaceTopicSessionSummary:
    s = AgentSession(
        id=str(uuid4()),
        owner_id=creator_id,
        space_id=space_id,
        agent_id=agent_id,
        model_id=model_id,
        thread_id=str(uuid4()),
        title=(title or "").strip()[:128] or "协作话题",
        archived=False,
        automation_id=automation_id,
        hidden_in_chat=True,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(s)
    await db.flush()
    return _to_space_topic_summary(s)


async def get_space_topic_session(db: AsyncSession, space_id: str, session_id: str) -> SpaceTopicSessionSummary | None:
    s = await db.scalar(select(AgentSession).where(AgentSession.id == session_id, AgentSession.space_id == space_id, AgentSession.is_deleted == 0))
    return _to_space_topic_summary(s) if s is not None else None


async def get_space_topic_sessions_by_ids(db: AsyncSession, space_id: str, session_ids: Sequence[str]) -> dict[str, SpaceTopicSessionSummary]:
    ids = list(dict.fromkeys(sid for sid in session_ids if sid))
    if not ids:
        return {}
    rows = (await db.scalars(select(AgentSession).where(AgentSession.space_id == space_id, AgentSession.id.in_(ids), AgentSession.is_deleted == 0))).all()
    return {r.id: _to_space_topic_summary(r) for r in rows}


async def list_space_topic_sessions(
    db: AsyncSession,
    space_id: str,
    *,
    agent_id: int | None = None,
    filter_by_agent: bool = False,
    include_archived: bool = False,
    include_automations: bool = False,
    limit: int | None = None,
) -> list[SpaceTopicSessionSummary]:
    conds: list[Any] = [AgentSession.space_id == space_id, AgentSession.is_deleted == 0]
    if filter_by_agent:
        conds.append(AgentSession.agent_id.is_(None) if agent_id is None else AgentSession.agent_id == agent_id)
    elif agent_id is not None:
        conds.append(AgentSession.agent_id == agent_id)
    if not include_archived:
        conds.append(AgentSession.archived.is_(False))
    if not include_automations:
        conds.append(AgentSession.automation_id.is_(None))
    stmt = select(AgentSession).where(*conds).order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
    if limit is not None:
        stmt = stmt.limit(max(1, int(limit)))
    return [_to_space_topic_summary(r) for r in (await db.scalars(stmt)).all()]


async def archive_space_topic_sessions(
    db: AsyncSession,
    space_id: str,
    *,
    session_ids: Sequence[str] | None = None,
    agent_id: int | None = None,
) -> int:
    conds: list[Any] = [AgentSession.space_id == space_id, AgentSession.is_deleted == 0, AgentSession.archived.is_(False)]
    if session_ids is not None:
        if not (ids := [sid for sid in session_ids if sid]):
            return 0
        conds.append(AgentSession.id.in_(ids))
    if agent_id is not None:
        conds.append(AgentSession.agent_id == agent_id)
    res = await db.execute(
        update(AgentSession).where(*conds).values(archived=True, version=AgentSession.version + 1).execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def update_session_reply_digest(
    db: AsyncSession,
    session_id: str,
    *,
    reply_seq: int | None = None,
    reply_preview: str | None = None,
    topic_digest: dict[str, Any] | None = None,
) -> None:
    """按 session_id 原子更新话题回复投影与结构化进展摘要；reply_seq 单调不回退。"""
    sid = (session_id or "").strip()
    if not sid:
        return
    preview = " ".join(reply_preview.split())[:200] if isinstance(reply_preview, str) and reply_preview.strip() else None
    digest = dict(topic_digest) if isinstance(topic_digest, dict) else None
    values: dict[str, Any] = {
        **({"last_reply_preview": preview} if reply_preview is not None else {}),
        **({"topic_digest_json": digest} if digest is not None else {}),
    }
    if reply_seq is not None:
        seq_val = int(reply_seq)
        res = await db.execute(
            update(AgentSession)
            .where(AgentSession.id == sid, AgentSession.is_deleted == 0, or_(AgentSession.last_reply_seq.is_(None), AgentSession.last_reply_seq <= seq_val))
            .values(last_reply_seq=seq_val, **values)
            .execution_options(synchronize_session="fetch")
        )
        if res.rowcount == 0 and digest is not None:
            await db.execute(
                update(AgentSession)
                .where(AgentSession.id == sid, AgentSession.is_deleted == 0)
                .values(topic_digest_json=digest)
                .execution_options(synchronize_session="fetch")
            )
    elif not values:
        return
    else:
        await db.execute(
            update(AgentSession).where(AgentSession.id == sid, AgentSession.is_deleted == 0).values(**values).execution_options(synchronize_session="fetch")
        )
    queue_blackboard_revision(db, session_id=sid)


def is_delegated_subagent_run(run: AgentRun) -> bool:
    """判定运行是否为委派子任务（排除跨会话工作区任务与空间任务）。"""
    if run.parent_run_id is not None:
        return True
    if run.delivery_target_session_id is None or run.delivery_target_session_id != run.session_id:
        return False
    return not (run.request_key or "").startswith(("ws_task:", "space:"))


class _SessionCheckpointPointerStore:
    async def read(self, db: AsyncSession, run: AgentRun) -> str | None:
        if run.session_id is None or is_delegated_subagent_run(run):
            return None
        s = await db.get(AgentSession, run.session_id)
        return s.committed_checkpoint_id if (s is not None and s.thread_id == run.thread_id) else None

    async def write(self, db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
        if run.session_id is None or is_delegated_subagent_run(run) or not checkpoint_id:
            return
        s = await db.get(AgentSession, run.session_id)
        if s is not None and s.thread_id == run.thread_id and s.committed_checkpoint_id != checkpoint_id:
            s.committed_checkpoint_id = checkpoint_id

    async def validate_thread_owner(
        self,
        db: AsyncSession,
        owner_id: int,
        thread_id: str,
        *,
        session_id: str | None,
        agent_id: int | None,
        space_id: str | None = None,
    ) -> bool | None:
        s = await db.scalar(select(AgentSession).where(AgentSession.thread_id == thread_id))
        if s is None:
            if session_id is None:
                return None
            p_conds = [AgentSession.id == session_id, AgentSession.is_deleted == 0, AgentSession.archived.is_(False)]
            p_conds.append(AgentSession.space_id == space_id if space_id is not None else AgentSession.space_id.is_(None))
            if space_id is None:
                p_conds.append(AgentSession.owner_id == owner_id)
            if await db.scalar(select(AgentSession.id).where(*p_conds)) is None:
                return False
            c_conds = [AgentRun.thread_id == thread_id, AgentRun.session_id == session_id, AgentRun.parent_run_id.is_not(None), AgentRun.is_deleted == 0]
            c_conds.append(AgentRun.space_id == space_id if space_id is not None else AgentRun.owner_id == owner_id)
            prior = await db.scalar(select(AgentRun).where(*c_conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
            return prior is not None and prior.agent_id == agent_id
        if session_id is None or s.id != session_id or s.is_deleted != 0 or s.archived:
            return False
        return (space_id == s.space_id and s.agent_id == agent_id) if s.space_id is not None else (space_id is None and s.owner_id == owner_id)


class _SessionApprovalPolicyStore:
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None:
        if run.session_id is None or run.automation_id is not None:
            return None
        s = await db.get(AgentSession, run.session_id, populate_existing=True)
        if s is None or s.is_deleted != 0 or s.archived:
            return None
        if s.space_id is not None:
            if run.space_id != s.space_id or (not is_delegated_subagent_run(run) and s.agent_id != run.agent_id):
                return None
        elif s.owner_id != run.owner_id or run.space_id is not None:
            return None
        return s.id, s.approval_policy, s.approval_policy_version

    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool:
        if run.session_id is None or run.session_id != scope_id:
            return False
        conds = [AgentSession.id == scope_id, AgentSession.approval_policy_version == expected_version]
        conds.extend(
            [AgentSession.space_id == run.space_id] if run.space_id is not None else [AgentSession.space_id.is_(None), AgentSession.owner_id == run.owner_id]
        )
        res = await db.execute(
            update(AgentSession)
            .where(*conds)
            .values(approval_policy=policy, approval_policy_version=AgentSession.approval_policy_version + 1)
            .execution_options(synchronize_session=False)
        )
        return res.rowcount == 1


async def _count_project_sessions(db: AsyncSession, owner_id: int, project_ids: Sequence[str]) -> dict[str, int]:
    ids = sorted({str(pid) for pid in project_ids if pid})
    if not ids:
        return {}
    rows = (
        await db.execute(
            select(AgentSession.project_id, func.count(AgentSession.id))
            .where(
                AgentSession.owner_id == owner_id,
                AgentSession.space_id.is_(None),
                AgentSession.project_id.in_(ids),
                AgentSession.is_deleted == 0,
                AgentSession.archived.is_(False),
                AgentSession.hidden_in_chat.is_(False),
            )
            .group_by(AgentSession.project_id)
        )
    ).all()
    return {str(pid): int(cnt or 0) for pid, cnt in rows if pid is not None}


async def _on_project_deleted(db: AsyncSession, project_id: str, owner_id: int, delete_sessions: bool) -> list[str]:
    base = [AgentSession.owner_id == owner_id, AgentSession.project_id == project_id, AgentSession.is_deleted == 0]
    if not delete_sessions:
        await db.execute(
            update(AgentSession).where(*base).values(project_id=None, version=AgentSession.version + 1).execution_options(synchronize_session=False)
        )
        return []
    sids = list((await db.scalars(select(AgentSession.id).where(*base))).all())
    if not sids:
        return []
    ext = await db.scalar(
        select(AgentSession.id).where(AgentSession.is_deleted == 0, AgentSession.source_session_id.in_(sids), AgentSession.id.not_in(sids)).limit(1)
    )
    if ext is not None:
        raise CustomException(status_code=409, error_code="SESSION_HAS_BRANCHES", detail="项目工作区内存在被外部会话分叉引用的会话，无法一并删除")
    await db.execute(
        update(AgentSession)
        .where(AgentSession.id.in_(sids), AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0)
        .values(is_deleted=1, archived=True, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False)
    )
    return sids


async def _record_session_run_topic_digest(
    db: AsyncSession, run: AgentRun, completed_at: datetime, *, artifact_settings: ArtifactStorageSettings | None = None
) -> None:
    del artifact_settings
    if run.session_id is None or run.project_id is not None or run.space_id is not None or run.parent_run_id is not None:
        return
    msgs = (
        await db.execute(select(AgentRunMessage.role, AgentRunMessage.content).where(AgentRunMessage.run_id == run.id, AgentRunMessage.is_deleted == 0))
    ).all()
    user_goal = next((str(c or "") for r, c in msgs if r == MessageRole.USER.value), "")
    answer = next((str(c or "") for r, c in msgs if r == MessageRole.ASSISTANT.value), "")
    sync_children = [c for c in await list_child_runs(db, run.id) if c.execution_mode == RunExecutionMode.SYNC.value and c.state == RunState.COMPLETED]
    ordered = [*sync_children, run]
    deliv_map = await list_ready_deliverables_by_runs(db, [r.id for r in ordered])
    key_arts = list(
        dict.fromkeys(
            str(i.get("filename") or "").strip()
            for r in ordered
            for i in deliv_map.get(r.id, ())
            if i.get("visibility") == ArtifactVisibility.DELIVERABLE.value and str(i.get("filename") or "").strip()
        )
    )
    if not answer.strip() and not key_arts:
        return
    title = await db.scalar(select(AgentSession.title).where(AgentSession.id == run.session_id, AgentSession.is_deleted == 0))
    digest = build_topic_digest_payload(
        goal=user_goal or run.display_name or str(title or ""), latest_conclusion=answer, key_artifacts=key_arts, updated_at=completed_at
    )
    await update_session_reply_digest(db, run.session_id, reply_seq=None, reply_preview=str(digest["latest_conclusion"]) or None, topic_digest=digest)
    await db.flush()


async def load_session_task_archive_record(db: AsyncSession, session_id: str, task_id: str) -> dict[str, Any] | None:
    """按 task_id 直接从历史主运行 AgentRun.task_list 重建查询。"""
    sid, tid = (session_id or "").strip(), (task_id or "").strip()
    if not sid or not tid or await db.scalar(select(AgentSession.id).where(AgentSession.id == sid, AgentSession.is_deleted == 0)) is None:
        return None
    runs = (
        await db.scalars(
            select(AgentRun)
            .where(AgentRun.session_id == sid, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0)
            .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
        )
    ).all()
    return get_session_task_record(
        rebuild_session_task_ledger_from_runs([(r.id, r.task_list if isinstance(r.task_list, dict) else None, r.state) for r in runs]), tid
    )


def register_session_plugins() -> None:
    register_checkpoint_pointer_store(SESSION_PLUGIN_NAME, _SessionCheckpointPointerStore())
    register_approval_policy_store(SESSION_PLUGIN_NAME, _SessionApprovalPolicyStore())
    register_project_counts_provider(SESSION_PLUGIN_NAME, _count_project_sessions)
    register_project_delete_listener(SESSION_PLUGIN_NAME, _on_project_deleted)
    register_run_completion_hook(SESSION_PLUGIN_NAME, _record_session_run_topic_digest)
    register_session_supervision_cancel_hook(SESSION_PLUGIN_NAME, cancel_session_supervision_tree_by_id)
    register_session_task_archive_loader(load_session_task_archive_record)


def session_model_conflict(reason: SessionModelReason, detail: str, *, version: int | None = None) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail, data={"reason": reason, **({"version": version} if version is not None else {})})


def _etag_mismatch(detail: str, version: int | None = None) -> CustomException:
    return CustomException(
        status_code=412,
        error_code="ETAG_MISMATCH",
        detail=detail,
        data={"reason": SessionModelReason.VERSION, "version": version} if version is not None else None,
    )


async def get_visible_session(db: AsyncSession, session_id: str, owner_id: int, *, agent_id: int | None = None) -> AgentSession:
    conds = [AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.space_id.is_(None), AgentSession.is_deleted == 0]
    if agent_id is not None:
        conds.append(AgentSession.agent_id == agent_id)
    s = await db.scalar(select(AgentSession).where(*conds))
    if s is None or (s.agent_id is not None and not await can_read_agent_history(db, s.agent_id, owner_id)):
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    return s


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    if (
        await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session.id, AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
        is not None
    ):
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


async def _pick_default_model_id(db: AsyncSession, agent: AgentConfig | None, run_settings: RunRuntimeSettings | None = None) -> int | None:
    if agent is not None and agent.default_model_id is not None:
        return agent.default_model_id
    eligible = await list_eligible_text_models(db, default_max_output_tokens=(run_settings or RunRuntimeSettings()).agent_default_max_output_tokens)
    return eligible[0][0].id if eligible else None


async def effective_session_model(
    db: AsyncSession, session: AgentSession, agent: AgentConfig | None, *, run_settings: RunRuntimeSettings | None = None
) -> int | None:
    if session.model_id is not None:
        return session.model_id
    for completed_only in (True, False):
        stmt = select(AgentRun.model_id).where(
            AgentRun.session_id == session.id, AgentRun.owner_id == session.owner_id, AgentRun.parent_run_id.is_(None), AgentRun.model_id.is_not(None)
        )
        if completed_only:
            stmt = stmt.where(AgentRun.state == RunState.COMPLETED)
        if (mid := await db.scalar(stmt.order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))) is not None:
            return mid
    return await _pick_default_model_id(db, agent, run_settings)


async def validate_session_model(
    db: AsyncSession,
    agent: AgentConfig | None,
    model_id: int | None,
    *,
    actor_id: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> ModelCatalog:
    if model_id is None:
        raise session_model_conflict(SessionModelReason.MODEL_UNAVAILABLE, "缺少可用的已验证文本模型，请检查模型目录")
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    eff_agent = (
        project_agent_for_consumer(agent, is_owner=False)
        if (agent is not None and actor_id is not None and agent.owner_id != actor_id and is_agent_published(agent))
        else agent
    )
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=eff_agent.max_output_tokens if eff_agent is not None else (run_settings or RunRuntimeSettings()).agent_default_max_output_tokens,
        thinking_mode=eff_agent.thinking_mode if eff_agent is not None else None,
        requires_tools=(await agent_requires_tools(db, eff_agent.id, agent=eff_agent, actor_id=actor_id) if eff_agent is not None else False),
    )
    if issue is not None:
        raise session_model_conflict(*issue)
    assert model is not None
    return model


async def serialize_session_out(
    db: AsyncSession,
    session: AgentSession,
    *,
    agent: AgentConfig | None = None,
    agent_names: dict[int, str] | None = None,
    project_names: dict[str, str] | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    raw_digest = session.topic_digest_json
    resolved_agent = agent
    if resolved_agent is not None and resolved_agent.owner_id != session.owner_id and is_agent_published(resolved_agent):
        resolved_agent = project_agent_for_consumer(resolved_agent, is_owner=False)

    async def _load_agent() -> AgentConfig | None:
        nonlocal resolved_agent
        if resolved_agent is None and session.agent_id is not None:
            raw = await db.get(AgentConfig, session.agent_id)
            resolved_agent = (
                project_agent_for_consumer(raw, is_owner=False) if (raw is not None and raw.owner_id != session.owner_id and is_agent_published(raw)) else raw
            )
        return resolved_agent

    if session.agent_id is None:
        agent_name = None
    elif agent_names is not None and session.agent_id in agent_names:
        agent_name = agent_names[session.agent_id]
    else:
        ag = await _load_agent()
        agent_name = ag.name if ag is not None else None

    if session.project_id is None:
        project_name = None
    elif project_names is not None:
        project_name = project_names.get(session.project_id)
    else:
        project_name = (await get_project_names_map(db, session.owner_id, [session.project_id])).get(session.project_id)

    model_id = session.model_id if session.model_id is not None else await effective_session_model(db, session, await _load_agent(), run_settings=run_settings)
    return SessionOut(
        id=session.id,
        project_id=session.project_id,
        project_name=project_name,
        agent_id=session.agent_id,
        agent_name=agent_name,
        source_session_id=session.source_session_id,
        source_run_id=session.source_run_id,
        source_checkpoint_id=session.source_checkpoint_id,
        thread_id=session.thread_id,
        model_id=model_id,
        title=session.title,
        archived=bool(session.archived),
        version=session.version,
        last_reply_preview=session.last_reply_preview,
        topic_digest=dict(raw_digest) if isinstance(raw_digest, dict) else None,
        approval_policy=session_policy_output(session, run_settings=run_settings),
        created_at=session.create_time,
        updated_at=session.update_time,
    )


async def create_agent_session(db: AsyncSession, body: SessionCreateIn, owner_id: int, *, run_settings: RunRuntimeSettings | None = None) -> SessionOut:
    project = await get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True) if body.project_id is not None else None
    if body.agent_id is not None:
        try:
            target_agent = await load_invokable_agent(db, body.agent_id, owner_id)
        except CustomException as exc:
            if exc.status_code == 409:
                raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在") from None
            raise
    elif project is not None and project.default_agent_id is not None:
        try:
            target_agent = await load_invokable_agent(
                db, project.default_agent_id, owner_id, unavailable_detail="项目工作区默认智能体已停用或不可用，请在项目设置中更换"
            )
        except CustomException as exc:
            if exc.status_code == 404:
                raise CustomException(status_code=409, custom_code=10005, detail="项目工作区默认智能体已停用或不可用，请在项目设置中更换") from None
            raise
    else:
        target_agent = await ensure_user_default_agent(db, owner_id)

    model_id = body.model_id if body.model_id is not None else (project.default_model_id if project and project.default_model_id is not None else None)
    if model_id is not None:
        await validate_session_model(db, target_agent, model_id, actor_id=owner_id, run_settings=run_settings)
    else:
        model_id = await _pick_default_model_id(db, target_agent, run_settings)

    s = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        project_id=project.id if project else None,
        agent_id=target_agent.id,
        thread_id=str(uuid4()),
        model_id=model_id,
        title=body.title,
        archived=False,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(s)
    if project is not None:
        await touch_project_activity(db, project.id, owner_id)
    audit(db, "session.created", actor_id=owner_id, target_id=target_agent.id, subject=s.id)
    await db.commit()
    await db.refresh(s)
    return await serialize_session_out(db, s, agent=target_agent, project_names=({project.id: project.name} if project else None), run_settings=run_settings)


async def create_automation_session(
    db: AsyncSession,
    *,
    owner_id: int,
    agent_id: int | None,
    model_id: int | None,
    title: str,
    automation_id: str,
    project_id: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentSession:
    ag = (
        await ensure_user_default_agent(db, owner_id)
        if agent_id is None
        else await load_invokable_agent(db, agent_id, owner_id, not_found_detail="目标智能体不存在或已删除", unavailable_detail="目标智能体当前不可用")
    )
    s = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        project_id=project_id,
        agent_id=ag.id,
        thread_id=str(uuid4()),
        model_id=model_id if model_id is not None else await _pick_default_model_id(db, ag, run_settings),
        title=(title or "自动化运行")[:128],
        archived=False,
        automation_id=automation_id,
        hidden_in_chat=True,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(s)
    await db.flush()
    return s


async def sync_automation_session_project(db: AsyncSession, session_id: str, owner_id: int, project_id: str | None) -> None:
    s = await db.get(AgentSession, session_id, populate_existing=True)
    if s is not None and s.owner_id == owner_id and s.space_id is None and s.is_deleted == 0 and s.project_id != project_id:
        s.project_id = project_id
        await db.flush()


async def list_agent_sessions(
    db: AsyncSession,
    owner_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
    archived: bool | None = None,
    search: str | None = None,
    include_automated: bool = False,
    project_id: str | None = None,
    unassigned: bool = False,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionPageOut:
    if project_id is not None and unassigned:
        raise CustomException(status_code=422, custom_code=10004, detail="不能同时指定 project_id 与 unassigned")
    conds: list[Any] = [AgentSession.owner_id == owner_id, AgentSession.space_id.is_(None), AgentSession.is_deleted == 0]
    if not include_automated:
        conds.append(AgentSession.hidden_in_chat.is_(False))
    if archived is not None:
        conds.append(AgentSession.archived == archived)
    if project_id is not None:
        conds.append(AgentSession.project_id == project_id)
    elif unassigned:
        conds.append(AgentSession.project_id.is_(None))
    if search:
        conds.append(AgentSession.title.contains(search))
    total = await db.scalar(select(func.count()).select_from(AgentSession).where(*conds))
    rows = (
        await db.scalars(
            select(AgentSession).where(*conds).order_by(AgentSession.update_time.desc(), AgentSession.id.desc()).offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    aids = sorted({r.agent_id for r in rows if r.agent_id is not None})
    agent_names = {
        a.id: (project_agent_for_consumer(a, is_owner=False).name if a.owner_id != owner_id and is_agent_published(a) else a.name)
        for a in ((await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(aids)))).all() if aids else ())
    }
    pids = sorted({r.project_id for r in rows if r.project_id is not None})
    proj_names = await get_project_names_map(db, owner_id, pids) if pids else {}
    return SessionPageOut(
        items=[await serialize_session_out(db, r, agent_names=agent_names, project_names=proj_names, run_settings=run_settings) for r in rows],
        total=total or 0,
        page=page,
        page_size=page_size,
    )


async def update_agent_session(
    db: AsyncSession,
    session_id: str,
    body: SessionUpdateIn,
    owner_id: int,
    *,
    expected_version: int,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    s = await get_visible_session(db, session_id, owner_id)
    agent: AgentConfig | None = None
    if s.agent_id is not None:
        raw = await db.get(AgentConfig, s.agent_id)
        if raw is None or not await can_read_agent_history(db, s.agent_id, owner_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="智能体不存在")
        agent = project_agent_for_consumer(raw, is_owner=False) if raw.owner_id != owner_id and is_agent_published(raw) else raw
    fields, changes = body.model_fields_set, body.model_dump(exclude_unset=True)
    if any(k in fields and changes.get(k) is None for k in ("title", "archived", "model_id")):
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="会话标题、归档状态和模型不能为空")
    if s.version != expected_version:
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    moved_proj: ProjectSummary | None = None
    if "project_id" in fields and body.project_id != s.project_id:
        await ensure_session_idle(db, s)
        if body.project_id is not None:
            moved_proj = await get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True)
    if "model_id" in changes:
        await ensure_session_idle(db, s)
        if s.archived or changes.get("archived") is True or (agent is not None and (agent.is_deleted != 0 or not agent.enabled)):
            raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档或智能体不可用，不能切换模型")
        cur_mid = await effective_session_model(db, s, agent, run_settings=run_settings)
        await validate_session_model(db, agent, body.model_id, actor_id=owner_id, run_settings=run_settings)
        if cur_mid != body.model_id:
            audit(db, "session.model_changed", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
    if changes.get("archived") is True:
        await ensure_session_idle(db, s)
    if changes:
        res = await db.execute(
            update(AgentSession)
            .where(AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0, AgentSession.version == expected_version)
            .values(**changes, version=AgentSession.version + 1)
            .execution_options(synchronize_session=False)
        )
        if res.rowcount != 1:
            await db.rollback()
            raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
        if moved_proj is not None:
            await touch_project_activity(db, moved_proj.id, owner_id)
        audit(db, "session.updated", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
        await db.commit()
        await db.refresh(s)
    return await serialize_session_out(db, s, agent=agent, project_names=({moved_proj.id: moved_proj.name} if moved_proj else None), run_settings=run_settings)


async def revoke_agent_session_grants(db: AsyncSession, session: AgentSession, expected_version: int, tool_id: int | None = None) -> None:
    res = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session.id, AgentSession.owner_id == session.owner_id, AgentSession.approval_policy_version == expected_version)
        .values(approval_policy=build_revoked_policy(session.approval_policy, tool_id), approval_policy_version=AgentSession.approval_policy_version + 1)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise _etag_mismatch("会话放行策略版本已变化，请刷新后重试")
    audit(db, "session.approval_revoked", actor_id=session.owner_id, target_id=session.agent_id, subject=session.id)
    await db.refresh(session)


async def _cancel_pending_interrupts(db: AsyncSession, run_ids: Sequence[str], actor_id: int, now: datetime) -> None:
    if run_ids:
        await db.execute(
            update(RunInterrupt)
            .where(RunInterrupt.run_id.in_(list(run_ids)), RunInterrupt.state == InterruptState.PENDING, RunInterrupt.is_deleted == 0)
            .values(state=InterruptState.CANCELLED, resolved_by=actor_id, resolved_at=now)
            .execution_options(synchronize_session=False)
        )


async def cancel_session_supervision_tree(
    db: AsyncSession,
    session: AgentSession,
    *,
    actor_id: int,
    trigger_run_id: str | None = None,
    worker_settings: WorkerSettings | None = None,
    now: datetime | None = None,
) -> SessionCancelOut:
    """单事务原子写入取消墓碑、取消主运行与全部子代理并作废收件箱事件（不自动提交）。"""
    locked = await db.scalar(select(AgentSession).where(AgentSession.id == session.id, AgentSession.is_deleted == 0).with_for_update())
    if locked is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    ts = now or shanghai_now(naive=True)
    grace = max(1, int((worker_settings or WorkerSettings()).cancel_grace_seconds))
    locked.cancel_epoch = int(locked.cancel_epoch or 0) + 1
    locked.cancelled_at = ts
    locked.version = int(locked.version or 1) + 1
    await db.flush()

    inbox_res = await db.execute(
        update(SessionInboxEvent)
        .where(SessionInboxEvent.session_id == locked.id, SessionInboxEvent.state.in_(("pending", "claimed", "dispatched")), SessionInboxEvent.is_deleted == 0)
        .values(state="expired", lease_token=None, lease_expires_at=None, update_time=ts)
        .execution_options(synchronize_session=False)
    )
    expired_inbox = int(inbox_res.rowcount or 0)

    scope_cond = or_(AgentRun.session_id == locked.id, AgentRun.delivery_target_session_id == locked.id)
    all_sids = list((await db.scalars(select(AgentRun.id).where(scope_cond, AgentRun.is_deleted == 0))).all())
    active_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(scope_cond, AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES))
                .order_by(AgentRun.parent_run_id.is_(None).desc(), AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    if all_sids:
        active_runs.extend(await collect_descendant_runs(db, all_sids, active_only=True, exclude_ids=[r.id for r in active_runs]))
    await _cancel_pending_interrupts(db, [r.id for r in active_runs], actor_id, ts)

    cancel_res = await cancel_session_runs_batch(
        db,
        main_runs=[r for r in active_runs if not is_delegated_subagent_run(r)],
        subagent_runs=[r for r in active_runs if is_delegated_subagent_run(r)],
        actor_id=actor_id,
        now=ts,
        cancel_grace_seconds=grace,
        failure_code="user_cancelled",
    )
    audit(
        db,
        "session.cancelled",
        actor_id=actor_id,
        target_id=locked.agent_id,
        subject=locked.id,
        details={
            "cancel_epoch": int(locked.cancel_epoch),
            "trigger_run_id": trigger_run_id,
            "cancelled_main_count": len(cancel_res.cancelled_main_run_ids),
            "cancelled_subagent_count": len(cancel_res.cancelled_subagent_run_ids),
            "expired_inbox_count": expired_inbox,
            "active_cancelling_count": int(cancel_res.active_cancelling_count),
        },
    )
    return SessionCancelOut(
        session_id=locked.id,
        cancel_epoch=int(locked.cancel_epoch),
        cancelled_at=ts,
        cancelled_main_run_ids=list(cancel_res.cancelled_main_run_ids),
        cancelled_subagent_run_ids=list(cancel_res.cancelled_subagent_run_ids),
        expired_inbox_count=expired_inbox,
        active_cancelling_count=int(cancel_res.active_cancelling_count),
    )


async def cancel_session_supervision_tree_by_id(db: AsyncSession, session_id: str, *, actor_id: int, trigger_run_id: str | None = None) -> None:
    sid = (session_id or "").strip()
    if not sid or (s := await db.scalar(select(AgentSession).where(AgentSession.id == sid, AgentSession.is_deleted == 0).with_for_update())) is None:
        return
    if trigger_run_id:
        trig = await db.scalar(select(AgentRun).where(AgentRun.id == trigger_run_id, AgentRun.is_deleted == 0).execution_options(populate_existing=True))
        if trig is not None and is_unstarted_queued_run(trig):
            return
        if (
            trig is not None
            and trig.state in TERMINAL_STATES
            and await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.session_id == s.id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != trig.id,
                    AgentRun.is_deleted == 0,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
                .limit(1)
            )
            is not None
        ):
            desc = await collect_descendant_runs(db, [trig.id], active_only=True)
            if desc:
                ts = shanghai_now(naive=True)
                await _cancel_pending_interrupts(db, [r.id for r in desc], actor_id, ts)
                await cancel_session_runs_batch(
                    db,
                    main_runs=[],
                    subagent_runs=desc,
                    actor_id=actor_id,
                    now=ts,
                    cancel_grace_seconds=max(1, int(WorkerSettings().cancel_grace_seconds)),
                    failure_code="user_cancelled",
                )
                queue_blackboard_revision(db, session_id=s.id, project_id=s.project_id)
            return
    await cancel_session_supervision_tree(db, s, actor_id=actor_id, trigger_run_id=trigger_run_id)
    queue_blackboard_revision(db, session_id=s.id, project_id=s.project_id)


async def cancel_agent_session_runs(db: AsyncSession, session_id: str, actor_id: int, *, worker_settings: WorkerSettings | None = None) -> SessionCancelOut:
    s = await db.scalar(select(AgentSession).where(AgentSession.id == session_id, AgentSession.is_deleted == 0).with_for_update())
    if s is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    if s.space_id is None:
        s = await get_visible_session(db, session_id, actor_id)
    else:
        probe = await db.scalar(
            select(AgentRun)
            .where(AgentRun.session_id == s.id, AgentRun.is_deleted == 0)
            .order_by(AgentRun.state.not_in(TERMINAL_STATES).desc(), AgentRun.parent_run_id.is_(None).desc(), AgentRun.create_time.desc(), AgentRun.id.desc())
            .limit(1)
        )
        if probe is None:
            probe = AgentRun(
                id="",
                tenant_id=s.tenant_id,
                owner_id=s.owner_id,
                triggered_by_user_id=s.owner_id,
                session_id=s.id,
                space_id=s.space_id,
                agent_id=s.agent_id,
                thread_id=s.thread_id,
                state=RunState.QUEUED,
            )
        dec = await evaluate_run_access(db, probe, actor_id)
        if (dec is None and s.owner_id != actor_id) or (dec is not None and not dec.can_read):
            raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
        if dec is not None and not dec.can_cancel:
            raise CustomException(status_code=403, custom_code=10003, detail=dec.denial_reason or "当前用户无权取消该会话运行")
    result = await cancel_session_supervision_tree(db, s, actor_id=actor_id, worker_settings=worker_settings)
    await db.commit()
    await bump_blackboard_revision(session_id=s.id, project_id=s.project_id)
    await drain_run_notifications(db)
    return result


async def delete_agent_session(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
    sandbox_sessions: async_sessionmaker[AsyncSession] | None = None,
    app_settings: AppSettings | None = None,
) -> None:
    s = await get_visible_session(db, session_id, owner_id)
    ver = expected_version if expected_version is not None else s.version
    if s.version != ver:
        raise _etag_mismatch("会话版本已变化，请刷新后重试")
    if (
        await db.execute(
            update(AgentSession)
            .where(AgentSession.id == s.id, AgentSession.is_deleted == 0)
            .values(version=AgentSession.version)
            .execution_options(synchronize_session=False)
        )
    ).rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="来源会话已删除")
    if await db.scalar(select(AgentSession.id).where(AgentSession.source_session_id == session_id, AgentSession.is_deleted == 0).limit(1)) is not None:
        raise CustomException(status_code=409, error_code="SESSION_HAS_BRANCHES", detail="此会话仍有分支引用，请先删除其分支或归档此会话")
    await ensure_session_idle(db, s)
    res = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0, AgentSession.version == ver)
        .values(is_deleted=1, archived=True, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        await db.rollback()
        raise _etag_mismatch("会话版本已变化，请刷新后重试")
    audit(db, "session.deleted", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
    await db.commit()
    if sandbox_sessions is not None:
        with suppress(Exception):
            await destroy_scope_sandbox(sandbox_sessions, owner_id=owner_id, session_id=session_id, settings=app_settings)


async def rewind_agent_session(
    db: AsyncSession,
    session_id: str,
    before_run_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionRewindOut:
    """将个人会话原地回退至指定主运行之前（保留 S3 产物与沙箱工作区）。"""
    s = await get_visible_session(db, session_id, owner_id)
    if s.archived:
        raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档，请先取消归档后再回退")
    ver = expected_version if expected_version is not None else s.version
    if s.version != ver:
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    if (
        await db.execute(
            update(AgentSession)
            .where(AgentSession.id == s.id, AgentSession.is_deleted == 0)
            .values(version=AgentSession.version)
            .execution_options(synchronize_session=False)
        )
    ).rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="来源会话已删除")
    await db.refresh(s)
    if s.version != ver:
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    await ensure_session_idle(db, s)

    roots = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(AgentRun.session_id == session_id, AgentRun.owner_id == owner_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0)
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    idx = next((i for i, r in enumerate(roots) if r.id == before_run_id.strip()), None)
    if idx is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标运行不存在或不属于当前会话")
    kept_roots, rewound_roots = roots[:idx], roots[idx:]
    rewound_root_ids = [r.id for r in rewound_roots]
    desc = [c for c in await collect_descendant_runs(db, rewound_root_ids, active_only=False) if c.session_id == session_id]
    desc.sort(key=lambda r: (r.create_time, r.id))
    rewound_child_ids = [r.id for r in desc]
    all_ids = [*rewound_root_ids, *rewound_child_ids]

    await soft_delete_runs_batch(db, run_ids=all_ids)
    await db.execute(
        update(AgentRunMessage)
        .where(AgentRunMessage.run_id.in_(all_ids), AgentRunMessage.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    await db.execute(
        update(RunStepSnapshot)
        .where(RunStepSnapshot.run_id.in_(all_ids), RunStepSnapshot.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    await db.execute(
        update(SessionInboxEvent)
        .where(SessionInboxEvent.session_id == session_id, SessionInboxEvent.source_run_id.in_(all_ids), SessionInboxEvent.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    await db.flush()

    restored_cp: str | None = None
    for kept in reversed(kept_roots):
        if kept.checkpoint_id and (snap := await load_step_snapshot(db, kept.checkpoint_id, thread_id=s.thread_id)) is not None:
            restored_cp = snap.id
            break
    if restored_cp is None and not kept_roots:
        seed = await load_latest_thread_snapshot(db, s.thread_id, node_names=("seed",))
        restored_cp = seed.id if seed is not None else None

    res = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0, AgentSession.version == ver)
        .values(committed_checkpoint_id=restored_cp, last_reply_preview=None, topic_digest_json=None, task_ledger_json=None, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        await db.rollback()
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    if (last_done := next((r for r in reversed(kept_roots) if r.state == RunState.COMPLETED), None)) is not None:
        await _record_session_run_topic_digest(db, last_done, last_done.finished_at or last_done.update_time)
    audit(db, "session.rewound", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
    await db.commit()
    await db.refresh(s)
    return SessionRewindOut(
        session=await serialize_session_out(db, s, run_settings=run_settings),
        rewound_run_ids=rewound_root_ids,
        rewound_child_run_ids=rewound_child_ids,
        restored_checkpoint_id=restored_cp,
        workspace_preserved=True,
    )


async def fork_run_step_from_snapshot(
    db: AsyncSession,
    run_id: str,
    step_id: str,
    idempotency_key: str,
    actor_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """Deprecated stub kept solely until Wave 3 removes /steps/{step_id}/fork from app/api/v2/runs.py."""
    del db, run_id, step_id, idempotency_key, actor_id, run_settings
    raise CustomException(status_code=410, error_code="GONE", detail="步骤分叉接口已退役，请改用会话回退 /sessions/{session_id}/rewind")


def format_agent_frozen_prompt(agent: AgentConfig, *, user_name: str | None = None, system_prompt_override: str | None = None) -> str:
    raw = agent.system_prompt or "" if system_prompt_override is None else system_prompt_override
    return (
        render_agent_prompt(raw, agent_name=agent.name, user_name=user_name, enabled_variables=agent.prompt_variables or []) if agent.prompt_variables else raw
    )


async def snapshot_agent_run_bindings(
    db: AsyncSession,
    *,
    run_id: str,
    agent: AgentConfig,
    actor_id: int,
    mcp_settings: McpSettings | None = None,
    access_tier: str | None = None,
    extra_skill_ids: Sequence[int] = (),
    extra_actor_id: int | None = None,
    agent_owner_id: int | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
) -> None:
    is_shared = (agent.owner_id != actor_id) and not graceful_degrade
    await snapshot_run_skills(
        db,
        run_id,
        agent.id,
        actor_id,
        extra_skill_ids=list(extra_skill_ids),
        extra_actor_id=extra_actor_id,
        agent_owner_id=agent_owner_id if agent_owner_id is not None else (None if public_shared_only else agent.owner_id),
        override_skill_ids=extract_published_agent_skill_ids(agent) if is_shared else None,
        graceful_agent_degrade=graceful_degrade,
        agent_public_only=public_shared_only,
    )
    await snapshot_run_tools(
        db,
        run_id,
        agent.id,
        actor_id,
        settings=mcp_settings,
        access_tier=access_tier,
        override_bindings=extract_published_agent_mcp_connections(agent) if is_shared else None,
        graceful_degrade=graceful_degrade,
        public_shared_only=public_shared_only,
    )


async def spawn_supervised_run(
    db: AsyncSession,
    *,
    actor_id: int,
    model: ModelCatalog,
    input_text: str,
    request_key: str,
    agent: AgentConfig | None = None,
    binding_agent: AgentConfig | None = None,
    binding_actor_id: int | None = None,
    actor_name: str | None = None,
    session_id: str | None = None,
    thread_id: str | None = None,
    parent_run_id: str | None = None,
    display_name: str | None = None,
    trigger_source: str | None = None,
    execution_mode: str = RunExecutionMode.SYNC.value,
    allow_thread_queue: bool = False,
    require_mcp_approval: bool | None = None,
    agent_config_version: int | None = None,
    agent_system_prompt: str | None = None,
    agent_temperature: float | Decimal | None = None,
    agent_max_output_tokens: int | None = None,
    agent_thinking_mode: str | None = None,
    agent_builtin_capabilities: Sequence[str] | None = None,
    workspace_mode: str | None = None,
    model_timeout_seconds: int | None = None,
    tool_timeout_seconds: int | None = None,
    mentioned_agent_ids: Sequence[int] | None = None,
    handoff_from_run_id: str | None = None,
    handoff_reason: str | None = None,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    space_id: str | None = None,
    triggered_by_user_id: int | None = None,
    credential_actor_id: int | None = None,
    trigger_message_seq: int | None = None,
    project_id: str | None = None,
    project_instructions: str | None = None,
    trace_id: str | None = None,
    cancel_epoch: int = 0,
    delivery_target_session_id: str | None = None,
    initial_event_details: dict[str, Any] | None = None,
    run_settings: RunRuntimeSettings | None = None,
    mcp_settings: McpSettings | None = None,
    access_tier: str | None = None,
    extra_skill_ids: Sequence[int] = (),
    extra_actor_id: int | None = None,
    binding_agent_owner_id: int | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
    inherit_from_run: AgentRun | None = None,
    artifacts: Sequence[Any] = (),
    context_artifact_ids: set[str] | None = None,
    filter_vision: bool = True,
    after_create: Callable[[AgentRun], Awaitable[None]] | None = None,
    wakeup_reason: str | None = None,
) -> AgentRun:
    """统一受监督 Run 派生管线：冻结提示词 -> create_run -> 钩子 -> 技能/工具快照 -> 附件 -> 提交后信号。"""
    prompt = agent_system_prompt if agent_system_prompt is not None else (format_agent_frozen_prompt(agent, user_name=actor_name) if agent is not None else "")
    ws = workspace_mode or (
        (AgentWorkspaceMode.SHARED.value if agent.is_system_default else resolve_direct_agent_workspace_mode(agent, owner_id=actor_id))
        if agent is not None
        else AgentWorkspaceMode.ISOLATED.value
    )
    eff_thinking = agent_thinking_mode if agent_thinking_mode is not None else (agent.thinking_mode if agent is not None else None)
    kwargs: dict[str, Any] = dict(
        agent_id=agent.id if agent is not None else None,
        session_id=session_id,
        thread_id=thread_id,
        parent_run_id=parent_run_id,
        model_id=model.id,
        input_text=input_text,
        request_key=request_key,
        execution_mode=execution_mode,
        allow_thread_queue=allow_thread_queue,
        agent_config_version=agent_config_version if agent_config_version is not None else (agent.version if agent is not None else None),
        agent_system_prompt=prompt,
        agent_temperature=agent_temperature if agent_temperature is not None else (agent.temperature if agent is not None else None),
        agent_max_output_tokens=agent_max_output_tokens if agent_max_output_tokens is not None else (agent.max_output_tokens if agent is not None else None),
        agent_builtin_capabilities=list(agent_builtin_capabilities)
        if agent_builtin_capabilities is not None
        else (list(agent.builtin_capabilities or ()) if agent is not None else []),
        workspace_mode=ws,
        model_timeout_seconds=model_timeout_seconds if model_timeout_seconds is not None else (agent.model_timeout_seconds if agent is not None else None),
        tool_timeout_seconds=tool_timeout_seconds if tool_timeout_seconds is not None else (agent.tool_timeout_seconds if agent is not None else None),
        automation_id=automation_id,
        automation_approval_policy=automation_approval_policy,
        space_id=space_id,
        triggered_by_user_id=triggered_by_user_id,
        credential_actor_id=credential_actor_id,
        trigger_message_seq=trigger_message_seq,
        handoff_from_run_id=handoff_from_run_id,
        handoff_reason=handoff_reason,
        project_id=project_id,
        project_instructions=project_instructions,
        trace_id=trace_id,
        cancel_epoch=max(0, int(cancel_epoch or 0)),
        delivery_target_session_id=delivery_target_session_id,
        initial_event_details=initial_event_details,
        run_settings=run_settings,
    )
    if eff_thinking is not None:
        kwargs["agent_thinking_mode"] = eff_thinking
    if display_name is not None:
        kwargs["display_name"] = display_name[:128]
    if trigger_source is not None:
        kwargs["trigger_source"] = trigger_source
    if require_mcp_approval is not None:
        kwargs["require_mcp_approval"] = require_mcp_approval
    if mentioned_agent_ids is not None:
        kwargs["mentioned_agent_ids"] = list(mentioned_agent_ids)

    run = await create_run(db, actor_id, **kwargs)
    if after_create is not None:
        await after_create(run)

    eff_actor = int(binding_actor_id if binding_actor_id is not None else actor_id)
    eff_agent = binding_agent if binding_agent is not None else agent
    if inherit_from_run is not None:
        if await copy_run_skills(db, inherit_from_run.id, run.id) == 0 and inherit_from_run.agent_id is not None:
            await snapshot_run_skills(db, run.id, inherit_from_run.agent_id, eff_actor)
    elif eff_agent is not None:
        await snapshot_agent_run_bindings(
            db,
            run_id=run.id,
            agent=eff_agent,
            actor_id=eff_actor,
            mcp_settings=mcp_settings,
            access_tier=access_tier,
            extra_skill_ids=extra_skill_ids,
            extra_actor_id=extra_actor_id,
            agent_owner_id=binding_agent_owner_id,
            graceful_degrade=graceful_degrade,
            public_shared_only=public_shared_only,
        )
    if artifacts:
        raw_ctx = set(context_artifact_ids or ())
        resolved_ctx = filter_vision_context_ids(ModelCapability.VISION in effective_capabilities(model), artifacts, raw_ctx) if filter_vision else raw_ctx
        await save_run_attachments(db, run.id, list(artifacts), resolved_ctx)
    if wakeup_reason is not None:
        queue_run_notification(db, run.id)
        queue_worker_wakeup(db, wakeup_reason)
    return run
