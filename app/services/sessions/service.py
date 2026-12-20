from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic_ai.messages import ModelMessage, ModelResponse
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context_budget import ContextFragment, ContextLayer, DEFAULT_CONTEXT_WINDOW, estimate_tokens
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, SessionModelReason
from app.core.registry import PluginSlot
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings, WorkerSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot
from app.models.sandbox import WorkspaceMergeIntent
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import (
    SessionCancelOut,
    SessionCreateIn,
    SessionOut,
    SessionPageOut,
    SessionRewindOut,
    SessionUpdateIn,
)
from app.schemas.blackboard import build_topic_digest_payload
from app.schemas.task_list import (
    get_session_task_record,
    mark_session_active_task_cancelled,
    merge_session_task_ledger,
    rebuild_session_task_ledger_from_runs,
    render_task_ledger_l2_anchor,
)
from app.services.agents.service import (
    agent_requires_tools,
    can_invoke_agent,
    can_read_agent_history,
    ensure_user_default_agent,
    is_agent_published,
    load_invokable_agent,
    project_agent_for_consumer,
)
from app.services.artifacts.store import list_ready_deliverables_by_runs
from app.services.auth.identity import audit
from app.services.runtime.steps import (
    fork_checkpoint_state,
    load_latest_thread_snapshot,
    load_step_snapshot,
)
from app.services.projects.service import (
    ProjectSummary,
    get_owned_project_summary,
    get_project_names_map,
    register_project_counts_provider,
    register_project_delete_listener,
    touch_project_activity,
)
from app.services.providers.availability import check_model_eligibility, list_eligible_text_models
from app.services.runtime.contracts import (
    evaluate_run_access,
    register_checkpoint_pointer_store,
    register_run_completion_hook,
    register_run_state_listener,
    register_session_supervision_cancel_hook,
    register_task_ledger_sync_hook,
    register_wire_request_enricher,
)
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    drain_run_notifications,
    is_unstarted_queued_run,
    queue_blackboard_revision,
)
from app.services.runtime.supervision import (
    cancel_session_runs_batch,
    list_child_runs,
    soft_delete_runs_batch,
)
from app.services.runtime.streaming.sse import bump_blackboard_revision
from app.services.sandbox.lifecycle import destroy_scope_sandbox
from app.services.auth.approvals import (
    build_revoked_policy,
    register_approval_policy_store,
    session_policy_output,
)
from app.services.tools.execution import register_session_task_archive_loader

MAX_HANDOFF_TURNS = 100
SESSION_PLUGIN_NAME = "sessions"


@dataclass(frozen=True, slots=True)
class SpaceDelegationTarget:
    agent_id: int
    credential_actor_id: int
    workspace_mode: str
    access_tier: str
    fallback_model_id: int | None = None


SpaceDelegationTargetResolver = Callable[[AsyncSession, AgentRun, int], Awaitable[SpaceDelegationTarget | None]]
SPACE_DELEGATION_TARGET_RESOLVER_SLOT: PluginSlot[SpaceDelegationTargetResolver] = PluginSlot(
    "sessions.delegation.space_target_resolver"
)


async def resolve_space_delegation_target(
    db: AsyncSession,
    probe_run: AgentRun,
    target_agent_id: int,
) -> SpaceDelegationTarget | None:
    """通过空间域已注册的目标解析器校验入驻专职智能体并返回凭据委托人、隔离模式与访问档位。"""
    resolver = SPACE_DELEGATION_TARGET_RESOLVER_SLOT.get()
    if resolver is None:
        return None
    return await resolver(db, probe_run, target_agent_id)


@dataclass(frozen=True, slots=True)
class SpaceTopicSessionSummary:
    """协作空间话题会话的只读摘要，供 spaces 域跨边界消费而无需直接依赖 AgentSession ORM。"""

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


def _to_space_topic_summary(session: AgentSession) -> SpaceTopicSessionSummary:
    now = shanghai_now(naive=True)
    raw_digest = getattr(session, "topic_digest_json", None)
    return SpaceTopicSessionSummary(
        id=session.id,
        space_id=str(session.space_id or ""),
        owner_id=session.owner_id,
        agent_id=session.agent_id,
        model_id=session.model_id,
        thread_id=session.thread_id,
        title=session.title,
        archived=bool(session.archived),
        automation_id=session.automation_id,
        version=session.version,
        created_at=session.create_time or now,
        updated_at=session.update_time or now,
        last_reply_seq=session.last_reply_seq,
        last_reply_preview=session.last_reply_preview,
        topic_digest_json=dict(raw_digest) if isinstance(raw_digest, dict) else None,
        cancel_epoch=int(getattr(session, "cancel_epoch", 0) or 0),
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
    """在当前事务内刷新创建一条归属于协作空间的隐藏话题会话（不自动提交）。"""
    clean_title = (title or "").strip()[:128] or "协作话题"
    session = AgentSession(
        id=str(uuid4()),
        owner_id=creator_id,
        space_id=space_id,
        agent_id=agent_id,
        model_id=model_id,
        thread_id=str(uuid4()),
        title=clean_title,
        archived=False,
        automation_id=automation_id,
        hidden_in_chat=True,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(session)
    await db.flush()
    return _to_space_topic_summary(session)


async def get_space_topic_session(
    db: AsyncSession,
    space_id: str,
    session_id: str,
) -> SpaceTopicSessionSummary | None:
    """按 space_id 与 session_id 查询未删除的协作空间话题会话摘要。"""
    session = await db.scalar(
        select(AgentSession).where(
            AgentSession.id == session_id,
            AgentSession.space_id == space_id,
            AgentSession.is_deleted == 0,
        )
    )
    return _to_space_topic_summary(session) if session is not None else None


async def get_space_topic_sessions_by_ids(
    db: AsyncSession,
    space_id: str,
    session_ids: Sequence[str],
) -> dict[str, SpaceTopicSessionSummary]:
    """按 space_id 与 session_ids 批量查询未删除的协作空间话题会话摘要（单次 IN 查询）。"""
    unique_ids = list(dict.fromkeys(sid for sid in session_ids if sid))
    if not unique_ids:
        return {}
    rows = (
        await db.scalars(
            select(AgentSession).where(
                AgentSession.space_id == space_id,
                AgentSession.id.in_(unique_ids),
                AgentSession.is_deleted == 0,
            )
        )
    ).all()
    return {row.id: _to_space_topic_summary(row) for row in rows}


async def update_session_reply_digest(
    db: AsyncSession,
    session_id: str,
    *,
    reply_seq: int | None = None,
    reply_preview: str | None = None,
    topic_digest: dict[str, Any] | None = None,
) -> None:
    """按 session_id 原子更新话题回复投影与结构化进展摘要；仅当 reply_seq 不回退时更新序号与预览。"""
    cleaned_sid = (session_id or "").strip()
    if not cleaned_sid:
        return
    normalized_preview = " ".join(reply_preview.split())[:200] if isinstance(reply_preview, str) and reply_preview.strip() else None
    normalized_digest = dict(topic_digest) if isinstance(topic_digest, dict) else None

    if reply_seq is not None:
        seq_val = int(reply_seq)
        seq_values: dict[str, Any] = {"last_reply_seq": seq_val}
        if reply_preview is not None:
            seq_values["last_reply_preview"] = normalized_preview
        if normalized_digest is not None:
            seq_values["topic_digest_json"] = normalized_digest
        res = await db.execute(
            update(AgentSession)
            .where(
                AgentSession.id == cleaned_sid,
                AgentSession.is_deleted == 0,
                or_(AgentSession.last_reply_seq.is_(None), AgentSession.last_reply_seq <= seq_val),
            )
            .values(**seq_values)
            .execution_options(synchronize_session="fetch")
        )
        if res.rowcount == 0 and normalized_digest is not None:
            await db.execute(
                update(AgentSession)
                .where(AgentSession.id == cleaned_sid, AgentSession.is_deleted == 0)
                .values(topic_digest_json=normalized_digest)
                .execution_options(synchronize_session="fetch")
            )
        queue_blackboard_revision(db, session_id=cleaned_sid)
        return

    values: dict[str, Any] = {}
    if reply_preview is not None:
        values["last_reply_preview"] = normalized_preview
    if normalized_digest is not None:
        values["topic_digest_json"] = normalized_digest
    if not values:
        return
    await db.execute(
        update(AgentSession)
        .where(AgentSession.id == cleaned_sid, AgentSession.is_deleted == 0)
        .values(**values)
        .execution_options(synchronize_session="fetch")
    )
    queue_blackboard_revision(db, session_id=cleaned_sid)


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
    """按最近活跃时间倒序列出协作空间内的话题会话摘要（limit=None 时不设硬截断）。"""
    conditions = [
        AgentSession.space_id == space_id,
        AgentSession.is_deleted == 0,
    ]
    if filter_by_agent:
        if agent_id is None:
            conditions.append(AgentSession.agent_id.is_(None))
        else:
            conditions.append(AgentSession.agent_id == agent_id)
    elif agent_id is not None:
        conditions.append(AgentSession.agent_id == agent_id)
    if not include_archived:
        conditions.append(AgentSession.archived.is_(False))
    if not include_automations:
        conditions.append(AgentSession.automation_id.is_(None))
    stmt = select(AgentSession).where(*conditions).order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
    if limit is not None:
        stmt = stmt.limit(max(1, int(limit)))
    rows = (await db.scalars(stmt)).all()
    return [_to_space_topic_summary(item) for item in rows]


async def archive_space_topic_sessions(
    db: AsyncSession,
    space_id: str,
    *,
    session_ids: Sequence[str] | None = None,
    agent_id: int | None = None,
) -> int:
    """批量归档协作空间内的话题会话（不自动提交），返回实际更新行数。"""
    conditions = [
        AgentSession.space_id == space_id,
        AgentSession.is_deleted == 0,
        AgentSession.archived.is_(False),
    ]
    if session_ids is not None:
        ids = [sid for sid in session_ids if sid]
        if not ids:
            return 0
        conditions.append(AgentSession.id.in_(ids))
    if agent_id is not None:
        conditions.append(AgentSession.agent_id == agent_id)
    result = await db.execute(
        update(AgentSession).where(*conditions).values(archived=True, version=AgentSession.version + 1).execution_options(synchronize_session=False)
    )
    return int(result.rowcount or 0)


def is_delegated_subagent_run(run: AgentRun) -> bool:
    """判定运行是否为委派子任务（含转交至空闲会话后与旧父解绑但保留同会话 delivery_target_session_id 的后台子任务，排除跨会话工作区任务）。"""
    if run.parent_run_id is not None:
        return True
    if run.delivery_target_session_id is None:
        return False
    if run.delivery_target_session_id != run.session_id:
        return False
    req_key = run.request_key or ""
    return not req_key.startswith(("ws_task:", "space:"))


_is_delegated_subagent_run = is_delegated_subagent_run


class _SessionCheckpointPointerStore:
    async def read(self, db: AsyncSession, run: AgentRun) -> str | None:
        if run.session_id is None or _is_delegated_subagent_run(run):
            return None
        session = await db.get(AgentSession, run.session_id)
        if session is not None and session.thread_id == run.thread_id:
            return session.committed_checkpoint_id
        return None

    async def write(self, db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
        if run.session_id is None or _is_delegated_subagent_run(run) or not checkpoint_id:
            return
        session = await db.get(AgentSession, run.session_id)
        if session is not None and session.thread_id == run.thread_id and session.committed_checkpoint_id != checkpoint_id:
            session.committed_checkpoint_id = checkpoint_id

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
        session = await db.scalar(select(AgentSession).where(AgentSession.thread_id == thread_id))
        if session is None:
            if session_id is None:
                return None
            parent_conditions = [
                AgentSession.id == session_id,
                AgentSession.is_deleted == 0,
                AgentSession.archived.is_(False),
            ]
            if space_id is not None:
                parent_conditions.append(AgentSession.space_id == space_id)
            else:
                parent_conditions.extend([AgentSession.space_id.is_(None), AgentSession.owner_id == owner_id])
            parent_session = await db.scalar(select(AgentSession).where(*parent_conditions))
            if parent_session is None:
                return False
            child_conditions = [
                AgentRun.thread_id == thread_id,
                AgentRun.session_id == session_id,
                AgentRun.parent_run_id.is_not(None),
                AgentRun.is_deleted == 0,
            ]
            if space_id is not None:
                child_conditions.append(AgentRun.space_id == space_id)
            else:
                child_conditions.append(AgentRun.owner_id == owner_id)
            prior_child = await db.scalar(select(AgentRun).where(*child_conditions).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
            if prior_child is None or prior_child.agent_id != agent_id:
                return False
            return True
        if session_id is None:
            return False
        if session.space_id is not None:
            return (
                session.id == session_id and space_id == session.space_id and session.agent_id == agent_id and session.is_deleted == 0 and not session.archived
            )
        return (
            session.id == session_id
            and space_id is None
            and session.owner_id == owner_id
            and session.is_deleted == 0
            and not session.archived
        )


class _SessionApprovalPolicyStore:
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None:
        if run.session_id is None or run.automation_id is not None:
            return None
        session = await db.get(AgentSession, run.session_id, populate_existing=True)
        if session is None or session.is_deleted != 0 or session.archived:
            return None
        if session.space_id is not None:
            if run.space_id != session.space_id:
                return None
            if not _is_delegated_subagent_run(run) and session.agent_id != run.agent_id:
                return None
        elif session.owner_id != run.owner_id or run.space_id is not None:
            return None
        return session.id, session.approval_policy, session.approval_policy_version

    async def write(
        self,
        db: AsyncSession,
        run: AgentRun,
        scope_id: str,
        expected_version: int,
        policy: dict,
    ) -> bool:
        if run.session_id is None or run.session_id != scope_id:
            return False
        where_clauses = [
            AgentSession.id == scope_id,
            AgentSession.approval_policy_version == expected_version,
        ]
        if run.space_id is not None:
            where_clauses.append(AgentSession.space_id == run.space_id)
        else:
            where_clauses.extend([AgentSession.space_id.is_(None), AgentSession.owner_id == run.owner_id])
        result = await db.execute(
            update(AgentSession)
            .where(*where_clauses)
            .values(approval_policy=policy, approval_policy_version=AgentSession.approval_policy_version + 1)
            .execution_options(synchronize_session=False),
        )
        return result.rowcount == 1


async def _count_project_sessions(
    db: AsyncSession,
    owner_id: int,
    project_ids: Sequence[str],
) -> dict[str, int]:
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


async def _on_project_deleted(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    delete_sessions: bool,
) -> list[str]:
    if not delete_sessions:
        await db.execute(
            update(AgentSession)
            .where(
                AgentSession.owner_id == owner_id,
                AgentSession.project_id == project_id,
                AgentSession.is_deleted == 0,
            )
            .values(project_id=None, version=AgentSession.version + 1)
            .execution_options(synchronize_session=False)
        )
        return []
    proj_sids = list(
        (
            await db.scalars(
                select(AgentSession.id).where(
                    AgentSession.owner_id == owner_id,
                    AgentSession.project_id == project_id,
                    AgentSession.is_deleted == 0,
                )
            )
        ).all()
    )
    if not proj_sids:
        return []
    external_branch = await db.scalar(
        select(AgentSession.id)
        .where(
            AgentSession.is_deleted == 0,
            AgentSession.source_session_id.in_(proj_sids),
            AgentSession.id.not_in(proj_sids),
        )
        .limit(1)
    )
    if external_branch is not None:
        raise CustomException(
            status_code=409,
            error_code="SESSION_HAS_BRANCHES",
            detail="项目工作区内存在被外部会话分叉引用的会话，无法一并删除会话，请先删除外部分支或选择保留会话",
        )
    await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id.in_(proj_sids),
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
        )
        .values(is_deleted=1, archived=True, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False)
    )
    return list(proj_sids)


async def _personal_session_run_completion_hook(
    db: AsyncSession,
    run: AgentRun,
    completed_at: datetime,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """默认工作区个人会话主运行完成时，同事务更新 last_reply_preview 与结构化 topic_digest_json。"""
    del artifact_settings
    if run.session_id is None or run.project_id is not None or run.space_id is not None or run.parent_run_id is not None:
        return
    msg_rows = (
        await db.execute(
            select(AgentRunMessage.role, AgentRunMessage.content).where(
                AgentRunMessage.run_id == run.id,
                AgentRunMessage.is_deleted == 0,
            )
        )
    ).all()
    user_goal = ""
    assistant_answer = ""
    for role, content in msg_rows:
        if role == MessageRole.USER.value and not user_goal:
            user_goal = str(content or "")
        elif role == MessageRole.ASSISTANT.value and not assistant_answer:
            assistant_answer = str(content or "")

    child_runs = await list_child_runs(db, run.id)
    sync_children = [
        child
        for child in child_runs
        if child.execution_mode == RunExecutionMode.SYNC.value and child.state == RunState.COMPLETED
    ]
    ordered_runs = [*sync_children, run]
    deliverables_map = await list_ready_deliverables_by_runs(db, [item.id for item in ordered_runs])
    key_artifacts: list[str] = []
    seen_names: set[str] = set()
    for src_run in ordered_runs:
        for item in deliverables_map.get(src_run.id, ()):
            if item.get("visibility") != ArtifactVisibility.DELIVERABLE.value:
                continue
            fname = str(item.get("filename") or "").strip()
            if fname and fname not in seen_names:
                seen_names.add(fname)
                key_artifacts.append(fname)

    if not assistant_answer.strip() and not key_artifacts:
        return

    session_title = await db.scalar(
        select(AgentSession.title).where(AgentSession.id == run.session_id, AgentSession.is_deleted == 0)
    )
    topic_digest = build_topic_digest_payload(
        goal=user_goal or run.display_name or str(session_title or ""),
        latest_conclusion=assistant_answer,
        key_artifacts=key_artifacts,
        updated_at=completed_at,
    )
    reply_preview = str(topic_digest["latest_conclusion"]) or None
    await update_session_reply_digest(
        db,
        run.session_id,
        reply_seq=None,
        reply_preview=reply_preview,
        topic_digest=topic_digest,
    )
    await db.flush()


async def _sync_session_task_ledger_hook(
    db: AsyncSession,
    run_id: str,
    snapshot: Mapping[str, Any],
) -> None:
    """将主运行 AgentRun.task_list 实时归并到会话级 v2 多目标任务档案 AgentSession.task_ledger_json。"""
    run = await db.get(AgentRun, run_id)
    if run is None or run.session_id is None or run.parent_run_id is not None or run.is_deleted != 0:
        return
    session = await db.scalar(
        select(AgentSession).where(
            AgentSession.id == run.session_id,
            AgentSession.is_deleted == 0,
        )
    )
    if session is None:
        return
    terminal_state = run.state if run.state in TERMINAL_STATES else None
    merged = merge_session_task_ledger(
        session.task_ledger_json if isinstance(session.task_ledger_json, Mapping) else None,
        snapshot,
        run_state=terminal_state,
        run_id=run.id,
    )
    if merged is not None:
        session.task_ledger_json = merged
        await db.flush()


async def _reconcile_session_task_ledger_on_run_state(
    db: AsyncSession,
    run: AgentRun,
    state: str,
    now: datetime,
) -> None:
    """主运行进入 CANCELLED 终态且未携带 task_list 时，兜底将会话当前活跃任务标为 cancelled 并清空 active_task_id。"""
    del now
    if run.parent_run_id is not None or run.session_id is None or run.is_deleted != 0:
        return
    if state != RunState.CANCELLED.value and state != RunState.CANCELLED:
        return
    if isinstance(run.task_list, dict):
        return
    # 从未启动执行的排队追问取消（或同会话仍有其他在途主运行）绝不得将正在进行的会话活跃任务误标为 cancelled
    if (
        run.started_at is None
        and run.checkpoint_id is None
        and int(run.lease_epoch or 0) == 0
        and int(run.recovery_attempt or 0) == 0
        and run.handoff_from_run_id is None
    ):
        return
    has_other_active_main = (
        await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.session_id == run.session_id,
                AgentRun.parent_run_id.is_(None),
                AgentRun.id != run.id,
                AgentRun.is_deleted == 0,
                AgentRun.state.not_in(TERMINAL_STATES),
            )
            .limit(1)
        )
    ) is not None
    if has_other_active_main:
        return
    session = await db.scalar(
        select(AgentSession).where(
            AgentSession.id == run.session_id,
            AgentSession.is_deleted == 0,
        )
    )
    if session is None or not isinstance(session.task_ledger_json, Mapping):
        return
    updated = mark_session_active_task_cancelled(session.task_ledger_json)
    if updated != session.task_ledger_json:
        session.task_ledger_json = updated
        await db.flush()


async def load_session_task_archive_record(
    db: AsyncSession,
    session_id: str,
    task_id: str,
) -> dict[str, Any] | None:
    """按 task_id 读取会话多目标任务档案记录；若账本尚未涵盖则从历史主运行 AgentRun.task_list 确定性重建回退。"""
    cleaned_sid = (session_id or "").strip()
    cleaned_tid = (task_id or "").strip()
    if not cleaned_sid or not cleaned_tid:
        return None
    session = await db.scalar(
        select(AgentSession).where(
            AgentSession.id == cleaned_sid,
            AgentSession.is_deleted == 0,
        )
    )
    if session is None:
        return None
    if isinstance(session.task_ledger_json, Mapping):
        found = get_session_task_record(session.task_ledger_json, cleaned_tid)
        if found is not None:
            return found
    prior_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.session_id == cleaned_sid,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    rebuilt = rebuild_session_task_ledger_from_runs(
        [(item.id, item.task_list if isinstance(item.task_list, dict) else None, item.state) for item in prior_runs]
    )
    return get_session_task_record(rebuilt, cleaned_tid)


class _SessionTaskLedgerWireEnricher:
    """以 L2 锚点向出站模型请求注入独立于消息历史的持久化任务进度档案（跨多轮 L3 压缩保持目标与进度不丢失）。"""

    async def provide_fragments(
        self,
        run: AgentRun,
        messages: Sequence[ModelMessage],
        *,
        context_window: int | None,
    ) -> list[ContextFragment]:
        del messages
        if not isinstance(run.task_list, Mapping):
            return []
        effective_window = (
            int(context_window)
            if context_window is not None and int(context_window) > 0
            else DEFAULT_CONTEXT_WINDOW
        )
        anchor_budget = min(768, max(160, int(effective_window * 0.12)))
        rendered = render_task_ledger_l2_anchor(run.task_list, max_tokens=anchor_budget)
        if not rendered:
            return []
        rev = int(run.task_list.get("revision") or 1)
        scope_id = run.session_id or run.id
        return [
            ContextFragment(
                fragment_id=f"task_ledger:{scope_id}",
                layer=ContextLayer.L2,
                source_type="task_ledger",
                content=rendered,
                visibility_scope=f"tenant:{int(run.tenant_id)}",
                source_version=f"r{rev}",
                estimated_tokens=estimate_tokens(rendered),
                source_id=str(scope_id),
                label="持久化任务进度档案",
                header="以下是当前任务独立持久化的目标、约束、计划进度、关键决策与证据档案（L2 状态锚点，供续跑对齐）：",
                metadata={"run_id": run.id, "revision": rev},
            )
        ]


_SESSION_TASK_LEDGER_WIRE_ENRICHER = _SessionTaskLedgerWireEnricher()


def register_session_plugins() -> None:
    register_checkpoint_pointer_store(SESSION_PLUGIN_NAME, _SessionCheckpointPointerStore())
    register_approval_policy_store(SESSION_PLUGIN_NAME, _SessionApprovalPolicyStore())
    register_project_counts_provider(SESSION_PLUGIN_NAME, _count_project_sessions)
    register_project_delete_listener(SESSION_PLUGIN_NAME, _on_project_deleted)
    register_run_completion_hook(SESSION_PLUGIN_NAME, _personal_session_run_completion_hook)
    register_run_state_listener(SESSION_PLUGIN_NAME, _reconcile_session_task_ledger_on_run_state)
    register_session_supervision_cancel_hook(SESSION_PLUGIN_NAME, cancel_session_supervision_tree_by_id)
    register_task_ledger_sync_hook(SESSION_PLUGIN_NAME, _sync_session_task_ledger_hook)
    register_session_task_archive_loader(load_session_task_archive_record)
    register_wire_request_enricher(SESSION_PLUGIN_NAME, _SESSION_TASK_LEDGER_WIRE_ENRICHER)


def session_model_conflict(reason: SessionModelReason, detail: str, *, version: int | None = None) -> CustomException:
    data: dict = {"reason": reason}
    if version is not None:
        data["version"] = version
    return CustomException(status_code=409, custom_code=10005, detail=detail, data=data)


def branch_conflict(detail: str) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail)


async def get_usable_agent(db: AsyncSession, agent_id: int, owner_id: int) -> AgentConfig:
    try:
        return await load_invokable_agent(db, agent_id, owner_id)
    except CustomException as exc:
        if exc.status_code == 409:
            raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在") from None
        raise


async def get_visible_session(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    agent_id: int | None = None,
) -> AgentSession:
    conditions = [
        AgentSession.id == session_id,
        AgentSession.owner_id == owner_id,
        AgentSession.space_id.is_(None),
        AgentSession.is_deleted == 0,
    ]
    if agent_id is not None:
        conditions.append(AgentSession.agent_id == agent_id)
    session = await db.scalar(select(AgentSession).where(*conditions))
    if session is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    if session.agent_id is not None and not await can_read_agent_history(db, session.agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    return session


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    """整会话级空闲校验：用于归档、删除会话、回退与切换模型，要求主运行与全部子代理均已终态。"""
    active = await db.scalar(
        select(AgentRun.id)
        .where(AgentRun.session_id == session.id, AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES))
        .limit(1)
    )
    if active is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


async def ensure_main_thread_idle(
    db: AsyncSession,
    session: AgentSession,
    *,
    allow_detachable_delegation: bool = False,
) -> None:
    """主对话提交并发边界校验：拦截主运行并发及 shared 共享可写子代理并发；放行 isolated/readonly 后台子代理及可自动转后台的 DELEGATION 等待态。

    并发边界说明：
    1. 若会话存在正在运行的 shared 共享可写工作区子代理，拒绝主运行启动以避免共享 /workspace 写竞争；
    2. 当 allow_detachable_delegation=True 且唯一活动主运行处于 INTERRUPTED（等待 DELEGATION 中断）时放行，
       由写事务内的 detach_delegation_for_new_main_run 在 advisory lock 下原子将其子代理升级为 background 并收尾旧主运行；
    3. 其余活动主运行（RUNNING/QUEUED/等待人工审批或提问）一律返回 409 BUSY。
    """
    active_shared_child = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.session_id == session.id,
            AgentRun.is_deleted == 0,
            AgentRun.parent_run_id.is_not(None),
            AgentRun.state.not_in(TERMINAL_STATES),
            AgentRun.workspace_mode == AgentWorkspaceMode.SHARED.value,
        )
        .limit(1)
    )
    if active_shared_child is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "当前共享工作区子代理仍在执行中，请等待本轮结束后发送")

    active_main = await db.scalar(
        select(AgentRun)
        .where(
            AgentRun.session_id == session.id,
            AgentRun.is_deleted == 0,
            AgentRun.parent_run_id.is_(None),
            AgentRun.state.not_in(TERMINAL_STATES),
        )
        .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(1)
    )
    if active_main is None:
        return
    if allow_detachable_delegation and active_main.state == RunState.INTERRUPTED:
        has_delegation_interrupt = await db.scalar(
            select(RunInterrupt.id)
            .where(
                RunInterrupt.run_id == active_main.id,
                RunInterrupt.kind == InterruptKind.DELEGATION,
                RunInterrupt.state == InterruptState.PENDING,
                RunInterrupt.is_deleted == 0,
            )
            .limit(1)
        )
        if has_delegation_interrupt is not None:
            return
    raise session_model_conflict(SessionModelReason.BUSY, "当前主对话仍在执行中，请等待本轮结束后发送")


async def lock_branch_source(db: AsyncSession, session: AgentSession) -> None:
    held = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session.id, AgentSession.is_deleted == 0)
        .values(version=AgentSession.version, update_time=AgentSession.update_time)
        .execution_options(synchronize_session=False),
    )
    if held.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="来源会话已删除")


async def effective_session_model(
    db: AsyncSession,
    session: AgentSession,
    agent: AgentConfig | None,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> int | None:
    if session.model_id is not None:
        return session.model_id
    for completed_only in (True, False):
        statement = select(AgentRun.model_id).where(
            AgentRun.session_id == session.id,
            AgentRun.owner_id == session.owner_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.model_id.is_not(None),
        )
        if completed_only:
            statement = statement.where(AgentRun.state == RunState.COMPLETED)
        model_id = await db.scalar(statement.order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
        if model_id is not None:
            return model_id
    if agent is not None and agent.default_model_id is not None:
        return agent.default_model_id
    active_run = run_settings or RunRuntimeSettings()
    eligible = await list_eligible_text_models(db, default_max_output_tokens=active_run.agent_default_max_output_tokens)
    return eligible[0][0].id if eligible else None


async def requires_tools(
    db: AsyncSession,
    agent_id: int,
    *,
    agent: AgentConfig | None = None,
    actor_id: int | None = None,
) -> bool:
    return await agent_requires_tools(db, agent_id, agent=agent, actor_id=actor_id)


async def validate_session_model(
    db: AsyncSession,
    agent: AgentConfig | None,
    model_id: int | None,
    *,
    actor_id: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> ModelCatalog:
    """无排他锁校验模型与当前对话/Agent 配置的兼容性。"""
    if model_id is None:
        raise session_model_conflict(SessionModelReason.MODEL_UNAVAILABLE, "缺少可用的已验证文本模型，请检查模型目录")
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    active_run = run_settings or RunRuntimeSettings()
    effective_agent = agent
    if effective_agent is not None and actor_id is not None and effective_agent.owner_id != actor_id and is_agent_published(effective_agent):
        effective_agent = project_agent_for_consumer(effective_agent, is_owner=False)
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=effective_agent.max_output_tokens if effective_agent is not None else active_run.agent_default_max_output_tokens,
        thinking_mode=effective_agent.thinking_mode if effective_agent is not None else None,
        requires_tools=(
            await requires_tools(db, effective_agent.id, agent=effective_agent, actor_id=actor_id)
            if effective_agent is not None
            else False
        ),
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
    data = {
        name: getattr(
            session,
            "create_time"
            if name == "created_at"
            else "update_time"
            if name == "updated_at"
            else "topic_digest_json"
            if name == "topic_digest"
            else name,
        )
        for name in SessionOut.model_fields
        if name not in ("approval_policy", "agent_name", "project_name")
    }
    raw_digest = data.get("topic_digest")
    data["topic_digest"] = dict(raw_digest) if isinstance(raw_digest, dict) else None
    data["approval_policy"] = session_policy_output(session, run_settings=run_settings)
    resolved_agent = agent
    if resolved_agent is not None and resolved_agent.owner_id != session.owner_id and is_agent_published(resolved_agent):
        resolved_agent = project_agent_for_consumer(resolved_agent, is_owner=False)
    if session.agent_id is not None:
        if agent_names is not None and session.agent_id in agent_names:
            data["agent_name"] = agent_names[session.agent_id]
        else:
            if resolved_agent is None:
                raw_agent = await db.get(AgentConfig, session.agent_id)
                if raw_agent is not None and raw_agent.owner_id != session.owner_id and is_agent_published(raw_agent):
                    resolved_agent = project_agent_for_consumer(raw_agent, is_owner=False)
                else:
                    resolved_agent = raw_agent
            data["agent_name"] = resolved_agent.name if resolved_agent is not None else None
    else:
        data["agent_name"] = None
    if session.project_id is not None:
        if project_names is not None:
            data["project_name"] = project_names.get(session.project_id)
        else:
            resolved_projects = await get_project_names_map(db, session.owner_id, [session.project_id])
            data["project_name"] = resolved_projects.get(session.project_id)
    else:
        data["project_name"] = None
    result = SessionOut.model_validate(data)
    if result.model_id is None:
        if session.agent_id is not None and resolved_agent is None:
            raw_agent = await db.get(AgentConfig, session.agent_id)
            if raw_agent is not None and raw_agent.owner_id != session.owner_id and is_agent_published(raw_agent):
                resolved_agent = project_agent_for_consumer(raw_agent, is_owner=False)
            else:
                resolved_agent = raw_agent
        result.model_id = await effective_session_model(db, session, resolved_agent, run_settings=run_settings)
    return result


async def create_agent_session(
    db: AsyncSession,
    body: SessionCreateIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    project: ProjectSummary | None = None
    if body.project_id is not None:
        project = await get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True)

    if body.agent_id is not None:
        target_agent = await get_usable_agent(db, body.agent_id, owner_id)
    elif project is not None and project.default_agent_id is not None:
        try:
            target_agent = await load_invokable_agent(
                db,
                project.default_agent_id,
                owner_id,
                unavailable_detail="项目工作区默认智能体已停用或不可用，请在项目设置中更换默认智能体",
            )
        except CustomException as exc:
            if exc.status_code == 404:
                raise CustomException(
                    status_code=409,
                    custom_code=10005,
                    detail="项目工作区默认智能体已停用或不可用，请在项目设置中更换默认智能体",
                ) from None
            raise
    else:
        target_agent = await ensure_user_default_agent(db, owner_id)

    target_model_id: int | None = body.model_id
    if target_model_id is not None:
        await validate_session_model(db, target_agent, target_model_id, actor_id=owner_id, run_settings=run_settings)
    elif project is not None and project.default_model_id is not None:
        target_model_id = project.default_model_id
        await validate_session_model(db, target_agent, target_model_id, actor_id=owner_id, run_settings=run_settings)
    elif target_agent.default_model_id is not None:
        target_model_id = target_agent.default_model_id
    else:
        active_run = run_settings or RunRuntimeSettings()
        eligible = await list_eligible_text_models(db, default_max_output_tokens=active_run.agent_default_max_output_tokens)
        target_model_id = eligible[0][0].id if eligible else None

    session = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        project_id=project.id if project is not None else None,
        agent_id=target_agent.id,
        thread_id=str(uuid4()),
        model_id=target_model_id,
        title=body.title,
        archived=False,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(session)
    if project is not None:
        await touch_project_activity(db, project.id, owner_id)
    audit(db, "session.created", actor_id=owner_id, target_id=target_agent.id, subject=session.id)
    await db.commit()
    await db.refresh(session)
    return await serialize_session_out(
        db,
        session,
        agent=target_agent,
        project_names=({project.id: project.name} if project is not None else None),
        run_settings=run_settings,
    )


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
    """为自动化创建隐藏于普通 /chat 侧栏的专属会话（不自动提交事务，由派发事务统一落库）。"""
    if agent_id is None:
        resolved_agent = await ensure_user_default_agent(db, owner_id)
    else:
        resolved_agent = await load_invokable_agent(
            db,
            agent_id,
            owner_id,
            not_found_detail="目标智能体不存在或已删除",
            unavailable_detail="目标智能体当前不可用",
        )
    target_model_id = model_id
    if target_model_id is None and resolved_agent.default_model_id is not None:
        target_model_id = resolved_agent.default_model_id
    if target_model_id is None:
        active_run = run_settings or RunRuntimeSettings()
        eligible = await list_eligible_text_models(db, default_max_output_tokens=active_run.agent_default_max_output_tokens)
        target_model_id = eligible[0][0].id if eligible else None
    session = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        project_id=project_id,
        agent_id=resolved_agent.id,
        thread_id=str(uuid4()),
        model_id=target_model_id,
        title=(title or "自动化运行")[:128],
        archived=False,
        automation_id=automation_id,
        hidden_in_chat=True,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(session)
    await db.flush()
    return session


async def sync_automation_session_project(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    project_id: str | None,
) -> None:
    """在 reuse 模式自动化派发前同步专属会话的项目工作区归属。"""
    session = await db.get(AgentSession, session_id, populate_existing=True)
    if session is None or session.owner_id != owner_id or session.space_id is not None or session.is_deleted != 0:
        return
    if session.project_id != project_id:
        session.project_id = project_id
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
    conditions = [
        AgentSession.owner_id == owner_id,
        AgentSession.space_id.is_(None),
        AgentSession.is_deleted == 0,
    ]
    if not include_automated:
        conditions.append(AgentSession.hidden_in_chat.is_(False))
    if archived is not None:
        conditions.append(AgentSession.archived == archived)
    if project_id is not None:
        conditions.append(AgentSession.project_id == project_id)
    elif unassigned:
        conditions.append(AgentSession.project_id.is_(None))
    if search:
        conditions.append(AgentSession.title.contains(search))
    total = await db.scalar(select(func.count()).select_from(AgentSession).where(*conditions))
    items = (
        await db.scalars(
            select(AgentSession)
            .where(*conditions)
            .order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size),
        )
    ).all()
    needed_agent_ids = sorted({item.agent_id for item in items if item.agent_id is not None})
    agent_names: dict[int, str] = {}
    if needed_agent_ids:
        agent_rows = list((await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(needed_agent_ids)))).all())
        for row in agent_rows:
            if row.owner_id != owner_id and is_agent_published(row):
                agent_names[row.id] = project_agent_for_consumer(row, is_owner=False).name
            else:
                agent_names[row.id] = row.name
    needed_project_ids = sorted({item.project_id for item in items if item.project_id is not None})
    project_names = await get_project_names_map(db, owner_id, needed_project_ids) if needed_project_ids else {}
    return SessionPageOut(
        items=[
            await serialize_session_out(
                db,
                item,
                agent_names=agent_names,
                project_names=project_names,
                run_settings=run_settings,
            )
            for item in items
        ],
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
    session = await get_visible_session(db, session_id, owner_id)
    agent: AgentConfig | None = None
    if session.agent_id is not None:
        agent = await db.get(AgentConfig, session.agent_id)
        if agent is None or not await can_read_agent_history(db, session.agent_id, owner_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="智能体不存在")
        if agent.owner_id != owner_id and is_agent_published(agent):
            agent = project_agent_for_consumer(agent, is_owner=False)
    fields = body.model_fields_set
    changes = body.model_dump(exclude_unset=True)
    if any(key in fields and changes.get(key) is None for key in ("title", "archived", "model_id")):
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="会话标题、归档状态和模型不能为空")
    if session.version != expected_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="会话版本已变化，请刷新后重试",
            data={"reason": SessionModelReason.VERSION, "version": session.version},
        )
    moved_to_project: ProjectSummary | None = None
    if "project_id" in fields:
        target_project_id = body.project_id
        if target_project_id != session.project_id:
            await ensure_session_idle(db, session)
            if target_project_id is not None:
                moved_to_project = await get_owned_project_summary(db, target_project_id, owner_id, require_unarchived=True)
    if "model_id" in changes:
        await ensure_session_idle(db, session)
        if session.archived or changes.get("archived") is True or (agent is not None and (agent.is_deleted != 0 or not agent.enabled)):
            raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档或智能体不可用，不能切换模型")
        current_model_id = await effective_session_model(db, session, agent, run_settings=run_settings)
        await validate_session_model(db, agent, body.model_id, actor_id=owner_id, run_settings=run_settings)
        if current_model_id != body.model_id:
            audit(db, "session.model_changed", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
    if changes.get("archived") is True:
        await ensure_session_idle(db, session)
    if changes:
        result = await db.execute(
            update(AgentSession)
            .where(
                AgentSession.id == session_id,
                AgentSession.owner_id == owner_id,
                AgentSession.is_deleted == 0,
                AgentSession.version == expected_version,
            )
            .values(**changes, version=AgentSession.version + 1)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(
                status_code=412,
                error_code="ETAG_MISMATCH",
                detail="会话版本已变化，请刷新后重试",
                data={"reason": SessionModelReason.VERSION, "version": session.version},
            )
        if moved_to_project is not None:
            await touch_project_activity(db, moved_to_project.id, owner_id)
        audit(db, "session.updated", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
        await db.commit()
        await db.refresh(session)
    return await serialize_session_out(
        db,
        session,
        agent=agent,
        project_names=({moved_to_project.id: moved_to_project.name} if moved_to_project is not None else None),
        run_settings=run_settings,
    )


async def revoke_agent_session_grants(
    db: AsyncSession,
    session: AgentSession,
    expected_version: int,
    tool_id: int | None = None,
) -> None:
    policy = build_revoked_policy(session.approval_policy, tool_id)
    result = await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session.id,
            AgentSession.owner_id == session.owner_id,
            AgentSession.approval_policy_version == expected_version,
        )
        .values(approval_policy=policy, approval_policy_version=AgentSession.approval_policy_version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="会话放行策略版本已变化，请刷新后重试")
    audit(db, "session.approval_revoked", actor_id=session.owner_id, target_id=session.agent_id, subject=session.id)
    await db.refresh(session)


async def cancel_session_supervision_tree(
    db: AsyncSession,
    session: AgentSession,
    *,
    actor_id: int,
    trigger_run_id: str | None = None,
    worker_settings: WorkerSettings | None = None,
    now: datetime | None = None,
) -> SessionCancelOut:
    """单事务原子写入会话取消墓碑、取消全部主运行与 sync/background/排队子代理并批量作废收件箱事件（不自动提交）。

    并发边界：通过 SELECT ... FOR UPDATE 串行化同一会话的监督树取消，批量作废 PENDING 中断后再按子代理->主运行
    顺序执行 CAS 状态迁移，避免父 Run 终态监听器与本事务循环重复竞争取消，并彻底阻断旧后台子代理唤醒主会话。
    """
    locked_session = await db.scalar(
        select(AgentSession)
        .where(AgentSession.id == session.id, AgentSession.is_deleted == 0)
        .with_for_update()
    )
    if locked_session is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")

    current_time = now or shanghai_now(naive=True)
    grace_seconds = max(1, int((worker_settings or WorkerSettings()).cancel_grace_seconds))

    locked_session.cancel_epoch = int(locked_session.cancel_epoch or 0) + 1
    locked_session.cancelled_at = current_time
    locked_session.version = int(locked_session.version or 1) + 1
    if isinstance(locked_session.task_ledger_json, Mapping):
        locked_session.task_ledger_json = mark_session_active_task_cancelled(locked_session.task_ledger_json)
    await db.flush()

    inbox_res = await db.execute(
        update(SessionInboxEvent)
        .where(
            SessionInboxEvent.session_id == locked_session.id,
            SessionInboxEvent.state.in_(("pending", "claimed", "dispatched")),
            SessionInboxEvent.is_deleted == 0,
        )
        .values(
            state="expired",
            lease_token=None,
            lease_expires_at=None,
            update_time=current_time,
        )
        .execution_options(synchronize_session=False)
    )
    expired_inbox_count = int(inbox_res.rowcount or 0)

    active_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    or_(
                        AgentRun.session_id == locked_session.id,
                        AgentRun.delivery_target_session_id == locked_session.id,
                    ),
                    AgentRun.is_deleted == 0,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
                .order_by(AgentRun.parent_run_id.is_(None).desc(), AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    if active_runs:
        seen_active_ids = {item.id for item in active_runs}
        frontier = list(seen_active_ids)
        while frontier:
            descendants = list(
                (
                    await db.scalars(
                        select(AgentRun)
                        .where(
                            AgentRun.parent_run_id.in_(frontier),
                            AgentRun.is_deleted == 0,
                            AgentRun.state.not_in(TERMINAL_STATES),
                        )
                        .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                    )
                ).all()
            )
            next_frontier: list[str] = []
            for desc in descendants:
                if desc.id not in seen_active_ids:
                    seen_active_ids.add(desc.id)
                    active_runs.append(desc)
                    next_frontier.append(desc.id)
            frontier = next_frontier
        await db.execute(
            update(RunInterrupt)
            .where(
                RunInterrupt.run_id.in_([item.id for item in active_runs]),
                RunInterrupt.state == InterruptState.PENDING,
                RunInterrupt.is_deleted == 0,
            )
            .values(state=InterruptState.CANCELLED, resolved_by=actor_id, resolved_at=current_time)
            .execution_options(synchronize_session=False)
        )

    main_runs = [item for item in active_runs if not _is_delegated_subagent_run(item)]
    subagent_runs = [item for item in active_runs if _is_delegated_subagent_run(item)]
    cancel_res = await cancel_session_runs_batch(
        db,
        main_runs=main_runs,
        subagent_runs=subagent_runs,
        actor_id=actor_id,
        now=current_time,
        cancel_grace_seconds=grace_seconds,
        failure_code="user_cancelled",
    )
    cancelled_main_run_ids = list(cancel_res.cancelled_main_run_ids)
    cancelled_subagent_run_ids = list(cancel_res.cancelled_subagent_run_ids)
    active_cancelling_count = int(cancel_res.active_cancelling_count)

    audit(
        db,
        "session.cancelled",
        actor_id=actor_id,
        target_id=locked_session.agent_id,
        subject=locked_session.id,
        details={
            "cancel_epoch": int(locked_session.cancel_epoch),
            "trigger_run_id": trigger_run_id,
            "cancelled_main_count": len(cancelled_main_run_ids),
            "cancelled_subagent_count": len(cancelled_subagent_run_ids),
            "expired_inbox_count": expired_inbox_count,
            "active_cancelling_count": active_cancelling_count,
        },
    )
    return SessionCancelOut(
        session_id=locked_session.id,
        cancel_epoch=int(locked_session.cancel_epoch),
        cancelled_at=current_time,
        cancelled_main_run_ids=cancelled_main_run_ids,
        cancelled_subagent_run_ids=cancelled_subagent_run_ids,
        expired_inbox_count=expired_inbox_count,
        active_cancelling_count=active_cancelling_count,
    )


async def cancel_session_supervision_tree_by_id(
    db: AsyncSession,
    session_id: str,
    *,
    actor_id: int,
    trigger_run_id: str | None = None,
) -> None:
    """按 session_id 在调用方事务内执行会话级监督树原子取消（供 SessionSupervisionCancelHook 回调使用）。"""
    cleaned_sid = (session_id or "").strip()
    if not cleaned_sid:
        return
    session = await db.scalar(
        select(AgentSession)
        .where(AgentSession.id == cleaned_sid, AgentSession.is_deleted == 0)
        .with_for_update()
    )
    if session is None:
        return
    if trigger_run_id:
        trigger_run = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == trigger_run_id, AgentRun.is_deleted == 0)
            .execution_options(populate_existing=True)
        )
        if trigger_run is not None and is_unstarted_queued_run(trigger_run):
            # 纵深防御：锁内复核若触发运行仍为未启动排队消息，绝不级联取消整个会话
            return
        if trigger_run is not None and trigger_run.state in TERMINAL_STATES:
            # 跨代保护：若会话中已有其他非终态顶层主运行在执行/排队，取消旧终态运行不得越代误杀新轮次与递增 cancel_epoch，
            # 仅清理严格归属该旧主运行子树下的残余非终态子代理
            has_other_active_main = (
                await db.scalar(
                    select(AgentRun.id)
                    .where(
                        AgentRun.session_id == session.id,
                        AgentRun.parent_run_id.is_(None),
                        AgentRun.id != trigger_run.id,
                        AgentRun.is_deleted == 0,
                        AgentRun.state.not_in(TERMINAL_STATES),
                    )
                    .limit(1)
                )
            ) is not None
            if has_other_active_main:
                descendants: list[AgentRun] = []
                seen_ids: set[str] = {trigger_run.id}
                frontier: list[str] = [trigger_run.id]
                while frontier:
                    children = list(
                        (
                            await db.scalars(
                                select(AgentRun)
                                .where(
                                    AgentRun.parent_run_id.in_(frontier),
                                    AgentRun.is_deleted == 0,
                                    AgentRun.state.not_in(TERMINAL_STATES),
                                )
                                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                            )
                        ).all()
                    )
                    next_frontier: list[str] = []
                    for child in children:
                        if child.id not in seen_ids:
                            seen_ids.add(child.id)
                            descendants.append(child)
                            next_frontier.append(child.id)
                    frontier = next_frontier
                if descendants:
                    now_ts = shanghai_now(naive=True)
                    await db.execute(
                        update(RunInterrupt)
                        .where(
                            RunInterrupt.run_id.in_([item.id for item in descendants]),
                            RunInterrupt.state == InterruptState.PENDING,
                            RunInterrupt.is_deleted == 0,
                        )
                        .values(state=InterruptState.CANCELLED, resolved_by=actor_id, resolved_at=now_ts)
                        .execution_options(synchronize_session=False)
                    )
                    await cancel_session_runs_batch(
                        db,
                        main_runs=[],
                        subagent_runs=descendants,
                        actor_id=actor_id,
                        now=now_ts,
                        cancel_grace_seconds=max(1, int(WorkerSettings().cancel_grace_seconds)),
                        failure_code="user_cancelled",
                    )
                    queue_blackboard_revision(db, session_id=session.id, project_id=session.project_id)
                return
    await cancel_session_supervision_tree(
        db,
        session,
        actor_id=actor_id,
        trigger_run_id=trigger_run_id,
    )
    queue_blackboard_revision(db, session_id=session.id, project_id=session.project_id)


async def cancel_agent_session_runs(
    db: AsyncSession,
    session_id: str,
    actor_id: int,
    *,
    worker_settings: WorkerSettings | None = None,
    redis_enabled: bool = False,
) -> SessionCancelOut:
    """校验个人或协作空间会话取消权限，单事务原子止血整棵会话监督树并清空待唤醒收件箱。"""
    session = await db.scalar(
        select(AgentSession)
        .where(AgentSession.id == session_id, AgentSession.is_deleted == 0)
        .with_for_update()
    )
    if session is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    if session.space_id is None:
        session = await get_visible_session(db, session_id, actor_id)
    else:
        probe_run = await db.scalar(
            select(AgentRun)
            .where(
                AgentRun.session_id == session.id,
                AgentRun.is_deleted == 0,
            )
            .order_by(
                AgentRun.state.not_in(TERMINAL_STATES).desc(),
                AgentRun.parent_run_id.is_(None).desc(),
                AgentRun.create_time.desc(),
                AgentRun.id.desc(),
            )
            .limit(1)
        )
        if probe_run is None:
            probe_run = AgentRun(
                id="",
                tenant_id=session.tenant_id,
                owner_id=session.owner_id,
                triggered_by_user_id=session.owner_id,
                session_id=session.id,
                space_id=session.space_id,
                agent_id=session.agent_id,
                thread_id=session.thread_id,
                state=RunState.QUEUED,
            )
        decision = await evaluate_run_access(db, probe_run, actor_id)
        if decision is None:
            if session.owner_id != actor_id:
                raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
        elif not decision.can_read:
            raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
        elif not decision.can_cancel:
            raise CustomException(
                status_code=403,
                custom_code=10003,
                detail=decision.denial_reason or "当前用户无权取消该会话运行",
            )

    result = await cancel_session_supervision_tree(
        db,
        session,
        actor_id=actor_id,
        worker_settings=worker_settings,
    )
    await db.commit()
    await bump_blackboard_revision(
        session_id=session.id,
        project_id=session.project_id,
        redis_enabled=redis_enabled,
    )
    await drain_run_notifications(db, redis_enabled=redis_enabled)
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
    session = await get_visible_session(db, session_id, owner_id)
    target_version = expected_version if expected_version is not None else session.version
    if session.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="会话版本已变化，请刷新后重试")
    await lock_branch_source(db, session)
    if await db.scalar(select(AgentSession.id).where(AgentSession.source_session_id == session_id, AgentSession.is_deleted == 0).limit(1)) is not None:
        raise CustomException(status_code=409, error_code="SESSION_HAS_BRANCHES", detail="此会话仍有分支引用，请先删除其分支或归档此会话")
    await ensure_session_idle(db, session)
    result = await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
            AgentSession.version == target_version,
        )
        .values(is_deleted=1, archived=True, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="会话版本已变化，请刷新后重试")
    audit(db, "session.deleted", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
    await db.commit()
    if sandbox_sessions is not None:
        with suppress(Exception):
            await destroy_scope_sandbox(
                sandbox_sessions,
                owner_id=owner_id,
                session_id=session_id,
                settings=app_settings,
            )


async def rewind_agent_session(
    db: AsyncSession,
    session_id: str,
    before_run_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionRewindOut:
    """将个人会话原地回退至指定主运行之前：软删除该轮及后续运行/消息/快照/收件箱事件，保留 S3 产物与沙箱工作区。"""
    session = await get_visible_session(db, session_id, owner_id)
    if session.archived:
        raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档，请先取消归档后再回退")
    target_version = expected_version if expected_version is not None else session.version
    if session.version != target_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="会话版本已变化，请刷新后重试",
            data={"reason": SessionModelReason.VERSION, "version": session.version},
        )
    await lock_branch_source(db, session)
    await db.refresh(session)
    if session.version != target_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="会话版本已变化，请刷新后重试",
            data={"reason": SessionModelReason.VERSION, "version": session.version},
        )
    await ensure_session_idle(db, session)

    cleaned_before_run_id = before_run_id.strip()
    root_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.session_id == session_id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    target_idx = next((idx for idx, item in enumerate(root_runs) if item.id == cleaned_before_run_id), None)
    if target_idx is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标运行不存在或不属于当前会话")

    kept_root_runs = root_runs[:target_idx]
    rewound_root_runs = root_runs[target_idx:]
    rewound_root_ids = [item.id for item in rewound_root_runs]

    rewound_child_rows: list[AgentRun] = []
    seen_ids = set(rewound_root_ids)
    frontier = list(rewound_root_ids)
    while frontier:
        children = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.session_id == session_id,
                        AgentRun.parent_run_id.in_(frontier),
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
        )
        next_frontier: list[str] = []
        for child in children:
            if child.id not in seen_ids:
                seen_ids.add(child.id)
                rewound_child_rows.append(child)
                next_frontier.append(child.id)
        frontier = next_frontier
    rewound_child_rows.sort(key=lambda item: (item.create_time, item.id))
    rewound_child_ids = [item.id for item in rewound_child_rows]
    all_rewound_run_ids = [*rewound_root_ids, *rewound_child_ids]

    rewound_snapshot_ids = list(
        (
            await db.scalars(
                select(RunStepSnapshot.id).where(
                    RunStepSnapshot.run_id.in_(all_rewound_run_ids),
                    RunStepSnapshot.is_deleted == 0,
                )
            )
        ).all()
    )
    rewound_checkpoint_ids = list(
        dict.fromkeys(
            [
                *rewound_snapshot_ids,
                *(
                    str(item.checkpoint_id).strip()
                    for item in (*rewound_root_runs, *rewound_child_rows)
                    if item.checkpoint_id and str(item.checkpoint_id).strip()
                ),
            ]
        )
    )

    await soft_delete_runs_batch(db, run_ids=all_rewound_run_ids)
    await db.execute(
        update(AgentRunMessage)
        .where(AgentRunMessage.run_id.in_(all_rewound_run_ids), AgentRunMessage.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    await db.execute(
        update(RunStepSnapshot)
        .where(RunStepSnapshot.run_id.in_(all_rewound_run_ids), RunStepSnapshot.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    merge_match_clauses: list[Any] = [
        WorkspaceMergeIntent.child_run_id.in_(all_rewound_run_ids),
        WorkspaceMergeIntent.parent_run_id.in_(all_rewound_run_ids),
    ]
    if rewound_checkpoint_ids:
        merge_match_clauses.append(
            and_(
                WorkspaceMergeIntent.session_id == session_id,
                WorkspaceMergeIntent.checkpoint_id.in_(rewound_checkpoint_ids),
            )
        )
    await db.execute(
        update(WorkspaceMergeIntent)
        .where(
            WorkspaceMergeIntent.is_deleted == 0,
            WorkspaceMergeIntent.state != "merged",
            or_(*merge_match_clauses),
        )
        .values(is_deleted=1, merge_attempt_token=None, next_retry_at=None)
        .execution_options(synchronize_session=False)
    )
    await db.execute(
        update(SessionInboxEvent)
        .where(
            SessionInboxEvent.session_id == session_id,
            SessionInboxEvent.source_run_id.in_(all_rewound_run_ids),
            SessionInboxEvent.is_deleted == 0,
        )
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    await db.flush()

    restored_checkpoint_id: str | None = None
    for kept_run in reversed(kept_root_runs):
        if kept_run.checkpoint_id:
            snap = await load_step_snapshot(db, kept_run.checkpoint_id, thread_id=session.thread_id)
            if snap is not None:
                restored_checkpoint_id = snap.id
                break
    if restored_checkpoint_id is None and not kept_root_runs:
        seed_snap = await load_latest_thread_snapshot(db, session.thread_id, node_names=("seed",))
        restored_checkpoint_id = seed_snap.id if seed_snap is not None else None

    rebuilt_ledger = rebuild_session_task_ledger_from_runs(
        [(item.id, item.task_list if isinstance(item.task_list, dict) else None, item.state) for item in kept_root_runs]
    )

    result = await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
            AgentSession.version == target_version,
        )
        .values(
            committed_checkpoint_id=restored_checkpoint_id,
            last_reply_preview=None,
            topic_digest_json=None,
            task_ledger_json=rebuilt_ledger,
            version=AgentSession.version + 1,
        )
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="会话版本已变化，请刷新后重试",
            data={"reason": SessionModelReason.VERSION, "version": session.version},
        )

    last_completed = next((item for item in reversed(kept_root_runs) if item.state == RunState.COMPLETED), None)
    if last_completed is not None:
        await _personal_session_run_completion_hook(
            db,
            last_completed,
            last_completed.finished_at or last_completed.update_time,
        )

    audit(db, "session.rewound", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
    await db.commit()
    await db.refresh(session)
    return SessionRewindOut(
        session=await serialize_session_out(db, session, run_settings=run_settings),
        rewound_run_ids=rewound_root_ids,
        rewound_child_run_ids=rewound_child_ids,
        restored_checkpoint_id=restored_checkpoint_id,
        workspace_preserved=True,
    )


async def _validate_branch_target(
    db: AsyncSession,
    source: AgentSession,
    run: AgentRun,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentConfig | None:
    agent: AgentConfig | None = None
    if source.agent_id is not None:
        agent = await db.get(AgentConfig, source.agent_id)
        if agent is None or agent.is_deleted != 0 or not agent.enabled or not await can_invoke_agent(db, source.agent_id, owner_id):
            raise branch_conflict("来源智能体已不可用")
        if agent.owner_id != owner_id and is_agent_published(agent):
            agent = project_agent_for_consumer(agent, is_owner=False)
        if run.agent_config_version != agent.version or run.model_id is None:
            raise branch_conflict("来源运行的智能体配置版本已失效")
    await validate_session_model(db, agent, run.model_id, actor_id=owner_id, run_settings=run_settings)
    return agent


async def _load_prior_branch_history(
    db: AsyncSession,
    source: AgentSession,
    *,
    cutoff_message_id: int,
    include_cutoff: bool,
    require_completed: bool,
) -> list[dict]:
    inherited = list(await db.scalar(select(AgentSession.branch_messages).where(AgentSession.id == source.id, AgentSession.owner_id == source.owner_id)) or [])
    cutoff_cond = AgentRunMessage.id <= cutoff_message_id if include_cutoff else AgentRunMessage.id < cutoff_message_id
    run_rows = (
        await db.execute(
            select(AgentRun.id, AgentRun.state)
            .join(AgentRunMessage, AgentRunMessage.run_id == AgentRun.id)
            .where(
                AgentRun.session_id == source.id,
                AgentRun.owner_id == source.owner_id,
                AgentRun.parent_run_id.is_(None),
                AgentRunMessage.role == MessageRole.USER,
                AgentRunMessage.is_deleted == 0,
                cutoff_cond,
            )
            .order_by(AgentRunMessage.id)
            .limit(MAX_HANDOFF_TURNS + 1),
        )
    ).all()
    extra_turns = 0 if include_cutoff else 1
    if len(inherited) // 2 + len(run_rows) + extra_turns > MAX_HANDOFF_TURNS:
        raise branch_conflict("来源历史超过可完整继承的轮数")
    if require_completed and any(row.state != RunState.COMPLETED for row in run_rows):
        raise branch_conflict("来源历史包含未完成运行，无法创建分支")
    ids = [row.id for row in run_rows]
    history = list(inherited)
    if ids:
        msg_rows = list(
            await db.scalars(
                select(AgentRunMessage)
                .where(
                    AgentRunMessage.run_id.in_(ids),
                    AgentRunMessage.owner_id == source.owner_id,
                    AgentRunMessage.is_deleted == 0,
                )
                .order_by(AgentRunMessage.id)
            )
        )
        for row in msg_rows:
            history.append(
                {
                    "id": str(uuid4()),
                    "role": row.role,
                    "content": row.content,
                }
            )
    return history


async def _resolve_branch_project_id(
    db: AsyncSession,
    source: AgentSession,
    owner_id: int,
) -> str | None:
    if source.project_id is None:
        return None
    try:
        summary = await get_owned_project_summary(db, source.project_id, owner_id, require_unarchived=False)
    except CustomException as exc:
        if exc.status_code == 404:
            return None
        raise
    if summary.archived:
        raise branch_conflict("所属项目工作区已归档，请先取消归档后再分叉")
    return summary.id


async def _persist_branch_session(
    db: AsyncSession,
    *,
    branch_id: str,
    new_thread_id: str,
    source: AgentSession,
    run: AgentRun,
    owner_id: int,
    title: str,
    source_checkpoint_id: str,
    seeded_checkpoint_id: str | None,
    history: list[dict],
    audit_action: str,
    agent: AgentConfig | None,
    project_id: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    branch = AgentSession(
        id=branch_id,
        thread_id=new_thread_id,
        project_id=project_id,
        agent_id=source.agent_id,
        owner_id=owner_id,
        model_id=run.model_id,
        title=title[:128],
        source_session_id=source.id,
        source_checkpoint_id=source_checkpoint_id,
        source_run_id=run.id,
        committed_checkpoint_id=seeded_checkpoint_id,
        branch_messages=history,
    )
    db.add(branch)
    if project_id is not None:
        await touch_project_activity(db, project_id, owner_id)
    audit(db, audit_action, actor_id=owner_id, target_id=source.agent_id, subject=branch_id)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise branch_conflict("分支创建标识已被使用") from None
    await db.refresh(branch)
    return await serialize_session_out(db, branch, agent=agent, run_settings=run_settings)


async def fork_run_step_to_session(
    db: AsyncSession,
    run_id: str,
    checkpoint_id: str,
    idempotency_key: str,
    owner_id: int,
    *,
    step_label: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """从单次已到达终态的主运行的任意中间或终态步骤检查点分叉出独立新会话（严格仅限所有者）。"""
    clean_cp = (checkpoint_id or "").strip()
    if not clean_cp or len(clean_cp) > 128:
        raise branch_conflict("无效的步骤检查点标识")
    run = await db.get(AgentRun, run_id)
    if run is None or run.owner_id != owner_id or run.space_id is not None or run.is_deleted != 0 or not run.session_id or run.parent_run_id is not None:
        raise CustomException(status_code=404, custom_code=10002, detail="来源运行不存在")
    if run.state not in TERMINAL_STATES:
        raise branch_conflict("运行尚未结束，请等待到达终态后再从步骤分叉")
    source = await get_visible_session(db, run.session_id, owner_id)
    await lock_branch_source(db, source)
    try:
        branch_uuid = UUID(idempotency_key)
    except ValueError:
        branch_uuid = uuid5(NAMESPACE_URL, f"yp-step-fork:{owner_id}:{run_id}:{clean_cp}:{idempotency_key}")
    branch_id = str(branch_uuid)
    existing = await db.get(AgentSession, branch_id, with_for_update=True)
    if existing is not None:
        if (
            existing.owner_id,
            existing.source_session_id,
            existing.source_run_id,
            existing.source_checkpoint_id,
            existing.is_deleted,
        ) != (owner_id, source.id, run.id, clean_cp, 0):
            raise branch_conflict("分支创建标识已被使用")
        return await serialize_session_out(db, existing, run_settings=run_settings), False

    agent = await _validate_branch_target(db, source, run, owner_id, run_settings=run_settings)
    inherited_project_id = await _resolve_branch_project_id(db, source, owner_id)
    current_user_msg = await db.scalar(
        select(AgentRunMessage).where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.owner_id == source.owner_id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.is_deleted == 0,
        )
    )
    if current_user_msg is None:
        raise branch_conflict("来源运行缺少用户输入记录，无法分叉")
    history = await _load_prior_branch_history(
        db,
        source,
        cutoff_message_id=int(current_user_msg.id),
        include_cutoff=False,
        require_completed=False,
    )

    new_thread_id = str(uuid4())
    try:
        seeded_checkpoint_id, forked_messages = await fork_checkpoint_state(
            db,
            run.thread_id,
            clean_cp,
            new_thread_id,
            owner_id=owner_id,
            expected_run_id=run.id,
            allow_intermediate=True,
        )
    except Exception as exc:
        raise branch_conflict("无法读取或克隆来源步骤检查点，请确认检查点可用且无未决中断") from exc

    history.append({"id": str(uuid4()), "role": MessageRole.USER.value, "content": current_user_msg.content})
    if forked_messages:
        last_msg = forked_messages[-1]
        if isinstance(last_msg, ModelResponse) and not last_msg.tool_calls:
            raw_text = last_msg.text or ""
            if raw_text.strip():
                history.append({"id": str(uuid4()), "role": MessageRole.ASSISTANT.value, "content": raw_text})

    clean_label = (step_label or "").strip()
    title = f"{source.title[:100]} · {clean_label[:22]}" if clean_label else f"{source.title[:120]} · 步骤分支"
    out = await _persist_branch_session(
        db,
        branch_id=branch_id,
        new_thread_id=new_thread_id,
        source=source,
        run=run,
        owner_id=owner_id,
        title=title,
        source_checkpoint_id=clean_cp,
        seeded_checkpoint_id=seeded_checkpoint_id,
        history=history,
        audit_action="session.step_branched",
        agent=agent,
        project_id=inherited_project_id,
        run_settings=run_settings,
    )
    return out, True


async def fork_run_step_from_snapshot(
    db: AsyncSession,
    run_id: str,
    step_id: str,
    idempotency_key: str,
    actor_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """校验步骤快照归属并从对应 RunStepSnapshot 检查点分叉出独立新会话（严格仅限所有者）。"""
    snapshot = await db.scalar(
        select(RunStepSnapshot).where(
            RunStepSnapshot.id == step_id,
            RunStepSnapshot.run_id == run_id,
            RunStepSnapshot.owner_id == actor_id,
            RunStepSnapshot.is_deleted == 0,
        )
    )
    if snapshot is None:
        raise CustomException(status_code=404, custom_code=10002, detail="步骤快照不存在")
    if snapshot.pending_interrupt_json is not None:
        raise branch_conflict("该步骤存在未决中断，暂不支持直接分叉")
    return await fork_run_step_to_session(
        db,
        run_id,
        snapshot.id,
        idempotency_key,
        actor_id,
        step_label=f"{snapshot.node_name} #{snapshot.step_index}",
        run_settings=run_settings,
    )
