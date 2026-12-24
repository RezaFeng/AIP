# -*- coding: utf-8 -*-
"""会话域核心服务：生命周期、模型校验、监督树取消、原地回退、空间话题与统一 Run 派生管线。"""

import json
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, overload
from uuid import uuid4

from pydantic_ai.messages import ModelMessage
from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context_budget import ContextFragment, ContextLayer
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptState, RunExecutionMode, RunState, RunTriggerSource, SessionModelReason
from app.core.registry import PluginSlot
from app.core.settings import AppSettings, ArtifactStorageSettings, McpSettings, RunRuntimeSettings, WorkerSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import SessionCancelOut, SessionCreateIn, SessionOut, SessionPageOut, SessionRewindOut, SessionUpdateIn
from app.schemas.artifact import summarize_artifact_annotations
from app.schemas.blackboard import build_topic_digest_payload
from app.schemas.task_list import extract_task_ledger_context, get_session_task_record, rebuild_session_task_ledger_from_runs
import app.services.agents.service as _ag
from app.services.artifacts.context import filter_vision_context_ids, save_run_attachments
from app.services.artifacts.store import list_ready_deliverables_by_runs
import app.services.auth.approvals as _appr
from app.services.auth.identity import audit
import app.services.projects.service as _proj
import app.services.providers.availability as _prov
import app.services.runtime.contracts as _rt_c
import app.services.runtime.lifecycle as _rt
from app.services.runtime.steps import load_latest_thread_snapshot, load_step_snapshot
from app.services.runtime.streaming.sse import bump_blackboard_revision
from app.services.runtime.supervision import cancel_session_runs_batch, list_child_runs, soft_delete_runs_batch
from app.services.sandbox.lifecycle import destroy_scope_sandbox
from app.services.skills.bindings import copy_run_skills, snapshot_run_skills
from app.services.tools.bindings import snapshot_run_tools
from app.services.tools.execution import register_session_task_archive_loader

SESSION_PLUGIN_NAME = "sessions"


@overload
def _project_for_consumer(agent: AgentConfig, viewer_id: int) -> AgentConfig: ...
@overload
def _project_for_consumer(agent: None, viewer_id: int) -> None: ...
def _project_for_consumer(agent: AgentConfig | None, viewer_id: int) -> AgentConfig | None:
    return _ag.project_agent_for_consumer(agent, is_owner=False) if (agent and agent.owner_id != viewer_id and _ag.is_agent_published(agent)) else agent


def _session_404() -> CustomException:
    return CustomException(status_code=404, custom_code=10002, detail="会话不存在")


def _etag_mismatch(detail: str, version: int | None = None) -> CustomException:
    data = {"reason": SessionModelReason.VERSION, "version": version} if version is not None else None
    return CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=detail, data=data)


def session_model_conflict(reason: SessionModelReason, detail: str, *, version: int | None = None) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail, data={"reason": reason, **({"version": version} if version is not None else {})})


async def _upd(db: AsyncSession, model: Any, *conds: Any, sync: Literal[False, "fetch"] = False, **values: Any) -> Any:
    return await db.execute(update(model).where(*conds).values(**values).execution_options(synchronize_session=sync))


async def _cas_update_session(
    db: AsyncSession, session_id: str, owner_id: int, expected_version: int, *, err_version: int | None = None, **values: Any
) -> None:
    vals: dict[str, Any] = {**values, "version": AgentSession.version + 1}
    conds = (AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0, AgentSession.version == expected_version)
    if (await _upd(db, AgentSession, *conds, **vals)).rowcount != 1:
        await db.rollback()
        raise _etag_mismatch("会话版本已变化，请刷新后重试", err_version)


async def _touch_session_alive(db: AsyncSession, session_id: str) -> None:
    if (await _upd(db, AgentSession, AgentSession.id == session_id, AgentSession.is_deleted == 0, version=AgentSession.version)).rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="来源会话已删除")


async def _has_active_run(db: AsyncSession, *conds: Any) -> bool:
    return await db.scalar(select(AgentRun.id).where(*conds, AgentRun.is_deleted == 0, AgentRun.state.not_in(_rt.TERMINAL_STATES)).limit(1)) is not None


async def _new_session(db: AsyncSession, **fields: Any) -> AgentSession:
    s = AgentSession(id=str(uuid4()), thread_id=str(uuid4()), archived=False, version=1, is_deleted=0, status=1, **fields)
    db.add(s)
    return s


def _space_conds(space_id: str, *extra: Any) -> list[Any]:
    return [AgentSession.space_id == space_id, AgentSession.is_deleted == 0, *extra]


def _ag_or(val: Any, agent: AgentConfig | None, attr: str) -> Any:
    return val if val is not None else (getattr(agent, attr) if agent is not None else None)


@dataclass(frozen=True, slots=True)
class SpaceDelegationTarget:
    agent_id: int
    credential_actor_id: int
    workspace_mode: str
    access_tier: str
    fallback_model_id: int | None = None


SpaceDelegationTargetResolver = Callable[[AsyncSession, AgentRun, int], Awaitable[SpaceDelegationTarget | None]]
SPACE_DELEGATION_TARGET_RESOLVER_SLOT: PluginSlot[SpaceDelegationTargetResolver] = PluginSlot("sessions.delegation.space_target_resolver")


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


_TOPIC_ATTRS = "id owner_id agent_id model_id thread_id title automation_id version last_reply_seq last_reply_preview".split()


def _to_space_topic_summary(s: AgentSession) -> SpaceTopicSessionSummary:
    now, raw = shanghai_now(naive=True), getattr(s, "topic_digest_json", None)
    data: dict[str, Any] = {k: getattr(s, k) for k in _TOPIC_ATTRS}
    data.update(space_id=str(s.space_id or ""), archived=bool(s.archived), created_at=s.create_time or now, updated_at=s.update_time or now)
    data.update(topic_digest_json=dict(raw) if isinstance(raw, dict) else None, cancel_epoch=int(getattr(s, "cancel_epoch", 0) or 0))
    return SpaceTopicSessionSummary(**data)


async def create_space_topic_session(
    db: AsyncSession, *, space_id: str, creator_id: int, agent_id: int | None, model_id: int | None, title: str, automation_id: str | None = None
) -> SpaceTopicSessionSummary:
    kw: dict[str, Any] = dict(owner_id=creator_id, space_id=space_id, agent_id=agent_id, model_id=model_id, automation_id=automation_id, hidden_in_chat=True)
    s = await _new_session(db, title=(title or "").strip()[:128] or "协作话题", **kw)
    await db.flush()
    return _to_space_topic_summary(s)


async def get_space_topic_session(db: AsyncSession, space_id: str, session_id: str) -> SpaceTopicSessionSummary | None:
    s = await db.scalar(select(AgentSession).where(*_space_conds(space_id, AgentSession.id == session_id)))
    return _to_space_topic_summary(s) if s is not None else None


async def get_space_topic_sessions_by_ids(db: AsyncSession, space_id: str, session_ids: Sequence[str]) -> dict[str, SpaceTopicSessionSummary]:
    if not (ids := list(dict.fromkeys(sid for sid in session_ids if sid))):
        return {}
    return {r.id: _to_space_topic_summary(r) for r in (await db.scalars(select(AgentSession).where(*_space_conds(space_id, AgentSession.id.in_(ids))))).all()}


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
    conds = _space_conds(space_id)
    if filter_by_agent:
        conds.append(AgentSession.agent_id.is_(None) if agent_id is None else AgentSession.agent_id == agent_id)
    elif agent_id is not None:
        conds.append(AgentSession.agent_id == agent_id)
    if not include_archived:
        conds.append(AgentSession.archived.is_(False))
    if not include_automations:
        conds.append(AgentSession.automation_id.is_(None))
    stmt = select(AgentSession).where(*conds).order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
    return [_to_space_topic_summary(r) for r in (await db.scalars(stmt.limit(max(1, int(limit))) if limit is not None else stmt)).all()]


async def archive_space_topic_sessions(db: AsyncSession, space_id: str, *, session_ids: Sequence[str] | None = None, agent_id: int | None = None) -> int:
    conds = _space_conds(space_id, AgentSession.archived.is_(False))
    if session_ids is not None:
        if not (ids := [sid for sid in session_ids if sid]):
            return 0
        conds.append(AgentSession.id.in_(ids))
    if agent_id is not None:
        conds.append(AgentSession.agent_id == agent_id)
    return int((await _upd(db, AgentSession, *conds, archived=True, version=AgentSession.version + 1)).rowcount or 0)


async def update_session_reply_digest(
    db: AsyncSession, session_id: str, *, reply_seq: int | None = None, reply_preview: str | None = None, topic_digest: dict[str, Any] | None = None
) -> None:
    """按 session_id 原子更新话题回复投影与结构化进展摘要；reply_seq 单调不回退。"""
    if not (sid := (session_id or "").strip()):
        return
    preview = " ".join(reply_preview.split())[:200] if isinstance(reply_preview, str) and reply_preview.strip() else None
    digest = dict(topic_digest) if isinstance(topic_digest, dict) else None
    vals: dict[str, Any] = {
        **({"last_reply_preview": preview} if reply_preview is not None else {}),
        **({"topic_digest_json": digest} if digest is not None else {}),
    }
    if reply_seq is not None:
        seq_val = int(reply_seq)
        conds = (AgentSession.id == sid, AgentSession.is_deleted == 0, or_(AgentSession.last_reply_seq.is_(None), AgentSession.last_reply_seq <= seq_val))
        res = await _upd(db, AgentSession, *conds, sync="fetch", last_reply_seq=seq_val, **vals)
        if res.rowcount == 0 and digest is not None:
            await _upd(db, AgentSession, AgentSession.id == sid, AgentSession.is_deleted == 0, sync="fetch", topic_digest_json=digest)
    elif vals:
        await _upd(db, AgentSession, AgentSession.id == sid, AgentSession.is_deleted == 0, sync="fetch", **vals)
    else:
        return
    _rt.queue_blackboard_revision(db, session_id=sid)


def is_delegated_subagent_run(run: AgentRun) -> bool:
    """判定运行是否为委派子任务（排除跨会话工作区任务与空间任务）。"""
    if run.parent_run_id is not None:
        return True
    return (
        bool(run.delivery_target_session_id == run.session_id and not (run.request_key or "").startswith(("ws_task:", "space:")))
        if run.delivery_target_session_id is not None
        else False
    )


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
        self, db: AsyncSession, owner_id: int, thread_id: str, *, session_id: str | None, agent_id: int | None, space_id: str | None = None
    ) -> bool | None:
        s = await db.scalar(select(AgentSession).where(AgentSession.thread_id == thread_id))
        if s is None:
            if session_id is None:
                return None
            p_scope = [AgentSession.space_id == space_id] if space_id is not None else [AgentSession.space_id.is_(None), AgentSession.owner_id == owner_id]
            if (
                await db.scalar(
                    select(AgentSession.id).where(AgentSession.id == session_id, AgentSession.is_deleted == 0, AgentSession.archived.is_(False), *p_scope)
                )
                is None
            ):
                return False
            c_scope = AgentRun.space_id == space_id if space_id is not None else AgentRun.owner_id == owner_id
            stmt = select(AgentRun).where(AgentRun.thread_id == thread_id, AgentRun.session_id == session_id, AgentRun.parent_run_id.is_not(None))
            prior = await db.scalar(stmt.where(AgentRun.is_deleted == 0, c_scope).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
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
        scope = (
            [AgentSession.space_id == run.space_id] if run.space_id is not None else [AgentSession.space_id.is_(None), AgentSession.owner_id == run.owner_id]
        )
        vals: dict[str, Any] = {"approval_policy": policy, "approval_policy_version": AgentSession.approval_policy_version + 1}
        conds = (AgentSession.id == scope_id, AgentSession.approval_policy_version == expected_version, *scope)
        return (await _upd(db, AgentSession, *conds, **vals)).rowcount == 1


async def _count_project_sessions(db: AsyncSession, owner_id: int, project_ids: Sequence[str]) -> dict[str, int]:
    if not (ids := sorted({str(pid) for pid in project_ids if pid})):
        return {}
    conds = (AgentSession.owner_id == owner_id, AgentSession.space_id.is_(None), AgentSession.project_id.in_(ids))
    vis = (AgentSession.is_deleted == 0, AgentSession.archived.is_(False), AgentSession.hidden_in_chat.is_(False))
    stmt = select(AgentSession.project_id, func.count(AgentSession.id)).where(*conds, *vis).group_by(AgentSession.project_id)
    return {str(pid): int(cnt or 0) for pid, cnt in (await db.execute(stmt)).all() if pid is not None}


async def _on_project_deleted(db: AsyncSession, project_id: str, owner_id: int, delete_sessions: bool) -> list[str]:
    base = (AgentSession.owner_id == owner_id, AgentSession.project_id == project_id, AgentSession.is_deleted == 0)
    if not delete_sessions:
        await _upd(db, AgentSession, *base, project_id=None, version=AgentSession.version + 1)
        return []
    if not (sids := list((await db.scalars(select(AgentSession.id).where(*base))).all())):
        return []
    if (
        await db.scalar(
            select(AgentSession.id).where(AgentSession.is_deleted == 0, AgentSession.source_session_id.in_(sids), AgentSession.id.not_in(sids)).limit(1)
        )
        is not None
    ):
        raise CustomException(status_code=409, error_code="SESSION_HAS_BRANCHES", detail="项目工作区内存在被外部会话分叉引用的会话，无法一并删除")
    vals: dict[str, Any] = {"is_deleted": 1, "archived": True, "version": AgentSession.version + 1}
    await _upd(db, AgentSession, AgentSession.id.in_(sids), AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0, **vals)
    return sids


async def _record_session_run_topic_digest(
    db: AsyncSession, run: AgentRun, completed_at: datetime, *, artifact_settings: ArtifactStorageSettings | None = None
) -> None:
    del artifact_settings
    if run.session_id is None or run.project_id is not None or run.space_id is not None or run.parent_run_id is not None:
        return
    msgs = (
        await db.execute(
            select(AgentRunMessage.role, AgentRunMessage.content, AgentRunMessage.annotations).where(
                AgentRunMessage.run_id == run.id, AgentRunMessage.is_deleted == 0
            )
        )
    ).all()
    user_goal = next((str(c or "").strip() or summarize_artifact_annotations(ann or ()) for r, c, ann in msgs if r == MessageRole.USER.value), "")
    answer = next((str(c or "") for r, c, _ann in msgs if r == MessageRole.ASSISTANT.value), "")
    ordered = [*[c for c in await list_child_runs(db, run.id) if c.execution_mode == RunExecutionMode.SYNC.value and c.state == RunState.COMPLETED], run]
    deliv_map = await list_ready_deliverables_by_runs(db, [r.id for r in ordered])
    raw_arts = (
        str(i.get("filename") or "").strip() for r in ordered for i in deliv_map.get(r.id, ()) if i.get("visibility") == ArtifactVisibility.DELIVERABLE.value
    )
    key_arts = list(dict.fromkeys(f for f in raw_arts if f))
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
    if not sid or not tid:
        return None
    stmt = (
        select(AgentRun.id, AgentRun.task_list, AgentRun.state)
        .join(AgentSession, AgentRun.session_id == AgentSession.id)
        .where(
            AgentSession.id == sid,
            AgentSession.is_deleted == 0,
            AgentSession.owner_id == AgentRun.owner_id,
            AgentSession.thread_id == AgentRun.thread_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.automation_id.is_(None),
            AgentRun.space_id.is_(None),
            AgentRun.trigger_source == RunTriggerSource.USER,
            AgentRun.state != RunState.QUEUED,
            AgentRun.is_deleted == 0,
            AgentRun.task_list.is_not(None),
        )
        .order_by(AgentRun.create_time, AgentRun.id)
    )
    return get_session_task_record(rebuild_session_task_ledger_from_runs((await db.execute(stmt)).tuples().all()), tid)


class _TaskContextEnricher:
    async def provide_fragments(self, run: AgentRun, messages: Sequence[ModelMessage], *, context_window: int | None) -> list[ContextFragment]:
        # Planning 已负责步骤提醒。仅在出站请求补充 PlanItem 无法表达的任务事实。
        plan = run.task_list
        if not plan or run.parent_run_id or run.space_id or run.automation_id or not run.session_id:
            return []
        facts = extract_task_ledger_context(plan)
        failed = [item["id"] for item in plan.get("items", []) if item.get("status") == "failed"]
        if failed:
            facts["failed_step_ids"] = failed
        if not facts:
            return []
        facts["task_id"] = plan.get("task_id")
        content = "历史任务记录（按最新要求核验原始目标与进度）" + json.dumps(facts, ensure_ascii=False, separators=(",", ":"))
        return [ContextFragment(f"task:{run.id}", ContextLayer.L2, "task", content, f"tenant:{run.tenant_id}")]


def register_session_plugins() -> None:
    _rt_c.register_wire_request_enricher(SESSION_PLUGIN_NAME, _TaskContextEnricher())
    _rt_c.register_checkpoint_pointer_store(SESSION_PLUGIN_NAME, _SessionCheckpointPointerStore())
    _appr.register_approval_policy_store(SESSION_PLUGIN_NAME, _SessionApprovalPolicyStore())
    _proj.register_project_counts_provider(SESSION_PLUGIN_NAME, _count_project_sessions)
    _proj.register_project_delete_listener(SESSION_PLUGIN_NAME, _on_project_deleted)
    _rt_c.register_run_completion_hook(SESSION_PLUGIN_NAME, _record_session_run_topic_digest)
    _rt_c.register_session_supervision_cancel_hook(SESSION_PLUGIN_NAME, cancel_session_supervision_tree_by_id)
    register_session_task_archive_loader(load_session_task_archive_record)


async def get_visible_session(db: AsyncSession, session_id: str, owner_id: int, *, agent_id: int | None = None) -> AgentSession:
    conds = [AgentSession.id == session_id, AgentSession.owner_id == owner_id, AgentSession.space_id.is_(None), AgentSession.is_deleted == 0]
    if agent_id is not None:
        conds.append(AgentSession.agent_id == agent_id)
    s = await db.scalar(select(AgentSession).where(*conds))
    if s is None or (s.agent_id is not None and not await _ag.can_read_agent_history(db, s.agent_id, owner_id)):
        raise _session_404()
    return s


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    if await _has_active_run(db, AgentRun.session_id == session.id):
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


async def _pick_default_model_id(db: AsyncSession, agent: AgentConfig | None, run_settings: RunRuntimeSettings | None = None) -> int | None:
    if agent is not None and agent.default_model_id is not None:
        return agent.default_model_id
    eligible = await _prov.list_eligible_text_models(db, default_max_output_tokens=(run_settings or RunRuntimeSettings()).agent_default_max_output_tokens)
    return eligible[0][0].id if eligible else None


async def effective_session_model(
    db: AsyncSession, session: AgentSession, agent: AgentConfig | None, *, run_settings: RunRuntimeSettings | None = None
) -> int | None:
    if session.model_id is not None:
        return session.model_id
    for completed_only in (True, False):
        stmt = select(AgentRun.model_id).where(AgentRun.session_id == session.id, AgentRun.owner_id == session.owner_id, AgentRun.parent_run_id.is_(None))
        stmt = stmt.where(AgentRun.model_id.is_not(None), *([AgentRun.state == RunState.COMPLETED] if completed_only else ()))
        if (mid := await db.scalar(stmt.order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))) is not None:
            return mid
    return await _pick_default_model_id(db, agent, run_settings)


async def validate_session_model(
    db: AsyncSession, agent: AgentConfig | None, model_id: int | None, *, actor_id: int | None = None, run_settings: RunRuntimeSettings | None = None
) -> ModelCatalog:
    if model_id is None:
        raise session_model_conflict(SessionModelReason.MODEL_UNAVAILABLE, "缺少可用的已验证文本模型，请检查模型目录")
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    eff_agent = _project_for_consumer(agent, actor_id) if actor_id is not None else agent
    max_tok = eff_agent.max_output_tokens if eff_agent is not None else (run_settings or RunRuntimeSettings()).agent_default_max_output_tokens
    need_tools = await _ag.agent_requires_tools(db, eff_agent.id, agent=eff_agent, actor_id=actor_id) if eff_agent is not None else False
    issue = _prov.check_model_eligibility(
        model, provider, max_output_tokens=max_tok, thinking_mode=eff_agent.thinking_mode if eff_agent else None, requires_tools=need_tools
    )
    if issue is not None:
        raise session_model_conflict(*issue)
    assert model is not None
    return model


_SESSION_OUT_ATTRS = "id project_id agent_id source_session_id source_run_id source_checkpoint_id thread_id title version last_reply_preview".split()
_SPAWN_PASSTHROUGH = (
    "session_id thread_id parent_run_id input_text request_key execution_mode allow_thread_queue automation_id automation_approval_policy space_id "
    "triggered_by_user_id credential_actor_id trigger_message_seq handoff_from_run_id handoff_reason project_id project_instructions trace_id "
    "delivery_target_session_id initial_event_details run_settings"
).split()
_SPAWN_AG_FALLBACKS = {"agent_config_version": "version", "agent_temperature": "temperature", "agent_max_output_tokens": "max_output_tokens"}
_SPAWN_TIMEOUTS = ("model_timeout_seconds", "tool_timeout_seconds")


async def serialize_session_out(
    db: AsyncSession,
    session: AgentSession,
    *,
    agent: AgentConfig | None = None,
    agent_names: dict[int, str] | None = None,
    project_names: dict[str, str] | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    resolved_agent = _project_for_consumer(agent, session.owner_id)

    async def _load_agent() -> AgentConfig | None:
        nonlocal resolved_agent
        if resolved_agent is None and session.agent_id is not None:
            resolved_agent = _project_for_consumer(await db.get(AgentConfig, session.agent_id), session.owner_id)
        return resolved_agent

    if session.agent_id is None:
        agent_name = None
    elif agent_names is not None and session.agent_id in agent_names:
        agent_name = agent_names[session.agent_id]
    else:
        agent_name = ag.name if (ag := await _load_agent()) is not None else None
    project_name = (
        None
        if session.project_id is None
        else project_names.get(session.project_id)
        if project_names is not None
        else (await _proj.get_project_names_map(db, session.owner_id, [session.project_id])).get(session.project_id)
    )
    model_id = session.model_id if session.model_id is not None else await effective_session_model(db, session, await _load_agent(), run_settings=run_settings)
    data: dict[str, Any] = {k: getattr(session, k) for k in _SESSION_OUT_ATTRS}
    digest = dict(session.topic_digest_json) if isinstance(session.topic_digest_json, dict) else None
    data.update(project_name=project_name, agent_name=agent_name, model_id=model_id, archived=bool(session.archived), topic_digest=digest)
    data.update(approval_policy=_appr.session_policy_output(session, run_settings=run_settings), created_at=session.create_time, updated_at=session.update_time)
    return SessionOut.model_validate(data)


async def create_agent_session(db: AsyncSession, body: SessionCreateIn, owner_id: int, *, run_settings: RunRuntimeSettings | None = None) -> SessionOut:
    project = await _proj.get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True) if body.project_id is not None else None
    if body.agent_id is not None:
        try:
            target_agent = await _ag.load_invokable_agent(db, body.agent_id, owner_id)
        except CustomException as exc:
            if exc.status_code == 409:
                raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在") from None
            raise
    elif project is not None and project.default_agent_id is not None:
        detail = "项目工作区默认智能体已停用或不可用，请在项目设置中更换"
        try:
            target_agent = await _ag.load_invokable_agent(db, project.default_agent_id, owner_id, unavailable_detail=detail)
        except CustomException as exc:
            if exc.status_code == 404:
                raise CustomException(status_code=409, custom_code=10005, detail=detail) from None
            raise
    else:
        target_agent = await _ag.ensure_user_default_agent(db, owner_id)
    model_id = body.model_id if body.model_id is not None else (project.default_model_id if project and project.default_model_id is not None else None)
    if model_id is not None:
        await validate_session_model(db, target_agent, model_id, actor_id=owner_id, run_settings=run_settings)
    else:
        model_id = await _pick_default_model_id(db, target_agent, run_settings)
    s = await _new_session(db, owner_id=owner_id, project_id=project.id if project else None, agent_id=target_agent.id, model_id=model_id, title=body.title)
    if project is not None:
        await _proj.touch_project_activity(db, project.id, owner_id)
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
        await _ag.ensure_user_default_agent(db, owner_id)
        if agent_id is None
        else await _ag.load_invokable_agent(db, agent_id, owner_id, not_found_detail="目标智能体不存在或已删除", unavailable_detail="目标智能体当前不可用")
    )
    mid = model_id if model_id is not None else await _pick_default_model_id(db, ag, run_settings)
    kw: dict[str, Any] = dict(owner_id=owner_id, project_id=project_id, agent_id=ag.id, model_id=mid, automation_id=automation_id, hidden_in_chat=True)
    s = await _new_session(db, title=(title or "自动化运行")[:128], **kw)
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
    stmt = select(AgentSession).where(*conds).order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
    rows = (await db.scalars(stmt.offset((page - 1) * page_size).limit(page_size))).all()
    aids = sorted({r.agent_id for r in rows if r.agent_id is not None})
    agent_names = {
        a.id: _project_for_consumer(a, owner_id).name for a in ((await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(aids)))).all() if aids else ())
    }
    pids = sorted({r.project_id for r in rows if r.project_id is not None})
    proj_names = await _proj.get_project_names_map(db, owner_id, pids) if pids else {}
    items = [await serialize_session_out(db, r, agent_names=agent_names, project_names=proj_names, run_settings=run_settings) for r in rows]
    return SessionPageOut(items=items, total=total or 0, page=page, page_size=page_size)


async def update_agent_session(
    db: AsyncSession, session_id: str, body: SessionUpdateIn, owner_id: int, *, expected_version: int, run_settings: RunRuntimeSettings | None = None
) -> SessionOut:
    s = await get_visible_session(db, session_id, owner_id)
    agent: AgentConfig | None = None
    if s.agent_id is not None:
        raw = await db.get(AgentConfig, s.agent_id)
        if raw is None or not await _ag.can_read_agent_history(db, s.agent_id, owner_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="智能体不存在")
        agent = _project_for_consumer(raw, owner_id)
    fields, changes = body.model_fields_set, body.model_dump(exclude_unset=True)
    if any(k in fields and changes.get(k) is None for k in ("title", "archived", "model_id")):
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="会话标题、归档状态和模型不能为空")
    if s.version != expected_version:
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    moved_proj: _proj.ProjectSummary | None = None
    if "project_id" in fields and body.project_id != s.project_id:
        await ensure_session_idle(db, s)
        if body.project_id is not None:
            moved_proj = await _proj.get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True)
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
        await _cas_update_session(db, session_id, owner_id, expected_version, err_version=s.version, **changes)
        if moved_proj is not None:
            await _proj.touch_project_activity(db, moved_proj.id, owner_id)
        audit(db, "session.updated", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
        await db.commit()
        await db.refresh(s)
    return await serialize_session_out(db, s, agent=agent, project_names=({moved_proj.id: moved_proj.name} if moved_proj else None), run_settings=run_settings)


async def revoke_agent_session_grants(db: AsyncSession, session: AgentSession, expected_version: int, tool_id: int | None = None) -> None:
    vals: dict[str, Any] = {
        "approval_policy": _appr.build_revoked_policy(session.approval_policy, tool_id),
        "approval_policy_version": AgentSession.approval_policy_version + 1,
    }
    conds = (AgentSession.id == session.id, AgentSession.owner_id == session.owner_id, AgentSession.approval_policy_version == expected_version)
    if (await _upd(db, AgentSession, *conds, **vals)).rowcount != 1:
        raise _etag_mismatch("会话放行策略版本已变化，请刷新后重试")
    audit(db, "session.approval_revoked", actor_id=session.owner_id, target_id=session.agent_id, subject=session.id)
    await db.refresh(session)


async def _cancel_runs(db: AsyncSession, *, main_runs: list[AgentRun], subagent_runs: list[AgentRun], actor_id: int, ts: datetime, grace: int) -> Any:
    if run_ids := [r.id for r in (*main_runs, *subagent_runs)]:
        conds = (RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == InterruptState.PENDING, RunInterrupt.is_deleted == 0)
        await _upd(db, RunInterrupt, *conds, state=InterruptState.CANCELLED, resolved_by=actor_id, resolved_at=ts)
    kw: dict[str, Any] = dict(
        main_runs=main_runs, subagent_runs=subagent_runs, actor_id=actor_id, now=ts, cancel_grace_seconds=grace, failure_code="user_cancelled"
    )
    return await cancel_session_runs_batch(db, **kw)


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
    if (locked := await db.scalar(select(AgentSession).where(AgentSession.id == session.id, AgentSession.is_deleted == 0).with_for_update())) is None:
        raise _session_404()
    ts, grace = now or shanghai_now(naive=True), max(1, int((worker_settings or WorkerSettings()).cancel_grace_seconds))
    locked.cancel_epoch, locked.cancelled_at, locked.version = int(locked.cancel_epoch or 0) + 1, ts, int(locked.version or 1) + 1
    await db.flush()
    ib_conds = (SessionInboxEvent.session_id == locked.id, SessionInboxEvent.state.in_(("pending", "claimed", "dispatched")), SessionInboxEvent.is_deleted == 0)
    inbox_res = await _upd(db, SessionInboxEvent, *ib_conds, state="expired", lease_token=None, lease_expires_at=None, update_time=ts)
    expired_inbox, scope = int(inbox_res.rowcount or 0), or_(AgentRun.session_id == locked.id, AgentRun.delivery_target_session_id == locked.id)
    all_sids = list((await db.scalars(select(AgentRun.id).where(scope, AgentRun.is_deleted == 0))).all())
    stmt = select(AgentRun).where(scope, AgentRun.is_deleted == 0, AgentRun.state.not_in(_rt.TERMINAL_STATES))
    active = list((await db.scalars(stmt.order_by(AgentRun.parent_run_id.is_(None).desc(), AgentRun.create_time.asc(), AgentRun.id.asc()))).all())
    if all_sids:
        active.extend(await _rt.collect_descendant_runs(db, all_sids, active_only=True, exclude_ids=[r.id for r in active]))
    main_r, sub_r = [r for r in active if not is_delegated_subagent_run(r)], [r for r in active if is_delegated_subagent_run(r)]
    res = await _cancel_runs(db, main_runs=main_r, subagent_runs=sub_r, actor_id=actor_id, ts=ts, grace=grace)
    main_ids, sub_ids, cancelling = list(res.cancelled_main_run_ids), list(res.cancelled_subagent_run_ids), int(res.active_cancelling_count)
    ep = int(locked.cancel_epoch)
    details = dict(
        cancel_epoch=ep,
        trigger_run_id=trigger_run_id,
        cancelled_main_count=len(main_ids),
        cancelled_subagent_count=len(sub_ids),
        expired_inbox_count=expired_inbox,
        active_cancelling_count=cancelling,
    )
    audit(db, "session.cancelled", actor_id=actor_id, target_id=locked.agent_id, subject=locked.id, details=details)
    out: dict[str, Any] = dict(session_id=locked.id, cancel_epoch=ep, cancelled_at=ts, cancelled_main_run_ids=main_ids, cancelled_subagent_run_ids=sub_ids)
    out.update(expired_inbox_count=expired_inbox, active_cancelling_count=cancelling)
    return SessionCancelOut(**out)


async def cancel_session_supervision_tree_by_id(db: AsyncSession, session_id: str, *, actor_id: int, trigger_run_id: str | None = None) -> None:
    sid = (session_id or "").strip()
    if not sid or (s := await db.scalar(select(AgentSession).where(AgentSession.id == sid, AgentSession.is_deleted == 0).with_for_update())) is None:
        return
    if trigger_run_id:
        trig = await db.scalar(select(AgentRun).where(AgentRun.id == trigger_run_id, AgentRun.is_deleted == 0).execution_options(populate_existing=True))
        if trig is not None and _rt.is_unstarted_queued_run(trig):
            return
        if (
            trig is not None
            and trig.state in _rt.TERMINAL_STATES
            and await _has_active_run(db, AgentRun.session_id == s.id, AgentRun.parent_run_id.is_(None), AgentRun.id != trig.id)
        ):
            if desc := await _rt.collect_descendant_runs(db, [trig.id], active_only=True):
                grace = max(1, int(WorkerSettings().cancel_grace_seconds))
                await _cancel_runs(db, main_runs=[], subagent_runs=desc, actor_id=actor_id, ts=shanghai_now(naive=True), grace=grace)
                _rt.queue_blackboard_revision(db, session_id=s.id, project_id=s.project_id)
            return
    await cancel_session_supervision_tree(db, s, actor_id=actor_id, trigger_run_id=trigger_run_id)
    _rt.queue_blackboard_revision(db, session_id=s.id, project_id=s.project_id)


async def cancel_agent_session_runs(db: AsyncSession, session_id: str, actor_id: int, *, worker_settings: WorkerSettings | None = None) -> SessionCancelOut:
    if (s := await db.scalar(select(AgentSession).where(AgentSession.id == session_id, AgentSession.is_deleted == 0).with_for_update())) is None:
        raise _session_404()
    if s.space_id is None:
        s = await get_visible_session(db, session_id, actor_id)
    else:
        order = (AgentRun.state.not_in(_rt.TERMINAL_STATES).desc(), AgentRun.parent_run_id.is_(None).desc(), AgentRun.create_time.desc(), AgentRun.id.desc())
        probe = await db.scalar(select(AgentRun).where(AgentRun.session_id == s.id, AgentRun.is_deleted == 0).order_by(*order).limit(1))
        if probe is None:
            pkw: dict[str, Any] = dict(id="", tenant_id=s.tenant_id, owner_id=s.owner_id, triggered_by_user_id=s.owner_id, session_id=s.id)
            pkw.update(space_id=s.space_id, agent_id=s.agent_id, thread_id=s.thread_id, state=RunState.QUEUED)
            probe = AgentRun(**pkw)
        dec = await _rt_c.evaluate_run_access(db, probe, actor_id)
        if (dec is None and s.owner_id != actor_id) or (dec is not None and not dec.can_read):
            raise _session_404()
        if dec is not None and not dec.can_cancel:
            raise CustomException(status_code=403, custom_code=10003, detail=dec.denial_reason or "当前用户无权取消该会话运行")
    result = await cancel_session_supervision_tree(db, s, actor_id=actor_id, worker_settings=worker_settings)
    await db.commit()
    await bump_blackboard_revision(session_id=s.id, project_id=s.project_id)
    await _rt.drain_run_notifications(db)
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
    await _touch_session_alive(db, s.id)
    if await db.scalar(select(AgentSession.id).where(AgentSession.source_session_id == session_id, AgentSession.is_deleted == 0).limit(1)) is not None:
        raise CustomException(status_code=409, error_code="SESSION_HAS_BRANCHES", detail="此会话仍有分支引用，请先删除其分支或归档此会话")
    await ensure_session_idle(db, s)
    await _cas_update_session(db, session_id, owner_id, ver, is_deleted=1, archived=True)
    audit(db, "session.deleted", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
    await db.commit()
    if sandbox_sessions is not None:
        with suppress(Exception):
            await destroy_scope_sandbox(sandbox_sessions, owner_id=owner_id, session_id=session_id, settings=app_settings)


async def rewind_agent_session(
    db: AsyncSession, session_id: str, before_run_id: str, owner_id: int, *, expected_version: int | None = None, run_settings: RunRuntimeSettings | None = None
) -> SessionRewindOut:
    """将个人会话原地回退至指定主运行之前（保留 S3 产物与沙箱工作区）。"""
    s = await get_visible_session(db, session_id, owner_id)
    if s.archived:
        raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档，请先取消归档后再回退")
    ver = expected_version if expected_version is not None else s.version
    if s.version != ver:
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    await _touch_session_alive(db, s.id)
    await db.refresh(s)
    if s.version != ver:
        raise _etag_mismatch("会话版本已变化，请刷新后重试", s.version)
    await ensure_session_idle(db, s)
    r_conds = (AgentRun.session_id == session_id, AgentRun.owner_id == owner_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0)
    roots = list((await db.scalars(select(AgentRun).where(*r_conds).order_by(AgentRun.create_time.asc(), AgentRun.id.asc()))).all())
    if (idx := next((i for i, r in enumerate(roots) if r.id == before_run_id.strip()), None)) is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标运行不存在或不属于当前会话")
    kept_roots, rewound_root_ids = roots[:idx], [r.id for r in roots[idx:]]
    rewound_child_ids = [
        r.id
        for r in sorted(
            [c for c in await _rt.collect_descendant_runs(db, rewound_root_ids, active_only=False) if c.session_id == session_id],
            key=lambda r: (r.create_time, r.id),
        )
    ]
    all_ids = [*rewound_root_ids, *rewound_child_ids]
    await soft_delete_runs_batch(db, run_ids=all_ids)
    for model, extra in (
        (AgentRunMessage, (AgentRunMessage.run_id.in_(all_ids), AgentRunMessage.is_deleted == 0)),
        (RunStepSnapshot, (RunStepSnapshot.run_id.in_(all_ids), RunStepSnapshot.is_deleted == 0)),
        (SessionInboxEvent, (SessionInboxEvent.session_id == session_id, SessionInboxEvent.source_run_id.in_(all_ids), SessionInboxEvent.is_deleted == 0)),
    ):
        await _upd(db, model, *extra, is_deleted=1)
    await db.flush()
    restored_cp: str | None = None
    for kept in reversed(kept_roots):
        if kept.checkpoint_id and (snap := await load_step_snapshot(db, kept.checkpoint_id, thread_id=s.thread_id)) is not None:
            restored_cp = snap.id
            break
    if restored_cp is None and not kept_roots:
        restored_cp = seed.id if (seed := await load_latest_thread_snapshot(db, s.thread_id, node_names=("seed",))) is not None else None
    reset = dict(committed_checkpoint_id=restored_cp, last_reply_preview=None, topic_digest_json=None, task_ledger_json=None)
    await _cas_update_session(db, session_id, owner_id, ver, err_version=s.version, **reset)
    if (last_done := next((r for r in reversed(kept_roots) if r.state == RunState.COMPLETED), None)) is not None:
        await _record_session_run_topic_digest(db, last_done, last_done.finished_at or last_done.update_time)
    audit(db, "session.rewound", actor_id=owner_id, target_id=s.agent_id, subject=session_id)
    await db.commit()
    await db.refresh(s)
    out_kw: dict[str, Any] = dict(
        rewound_run_ids=rewound_root_ids, rewound_child_run_ids=rewound_child_ids, restored_checkpoint_id=restored_cp, workspace_preserved=True
    )
    return SessionRewindOut(session=await serialize_session_out(db, s, run_settings=run_settings), **out_kw)


def format_agent_frozen_prompt(agent: AgentConfig, *, user_name: str | None = None, system_prompt_override: str | None = None) -> str:
    raw = agent.system_prompt or "" if system_prompt_override is None else system_prompt_override
    return (
        _ag.render_agent_prompt(raw, agent_name=agent.name, user_name=user_name, enabled_variables=agent.prompt_variables or [])
        if agent.prompt_variables
        else raw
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
    sk_owner = agent_owner_id if agent_owner_id is not None else (None if public_shared_only else agent.owner_id)
    sk_kw: dict[str, Any] = dict(extra_skill_ids=list(extra_skill_ids), extra_actor_id=extra_actor_id, agent_owner_id=sk_owner)
    sk_kw.update(
        override_skill_ids=_ag.extract_published_agent_skill_ids(agent) if is_shared else None,
        graceful_agent_degrade=graceful_degrade,
        agent_public_only=public_shared_only,
    )
    await snapshot_run_skills(db, run_id, agent.id, actor_id, **sk_kw)
    tl_kw: dict[str, Any] = dict(settings=mcp_settings, access_tier=access_tier, graceful_degrade=graceful_degrade, public_shared_only=public_shared_only)
    tl_kw["override_bindings"] = _ag.extract_published_agent_mcp_connections(agent) if is_shared else None
    await snapshot_run_tools(db, run_id, agent.id, actor_id, **tl_kw)


async def spawn_supervised_run(
    db: AsyncSession,
    *,
    actor_id: int,
    model: ModelCatalog,
    input_text: str,
    request_key: str,
    annotations: Sequence[dict[str, Any]] = (),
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
        (AgentWorkspaceMode.SHARED.value if agent.is_system_default else _ag.resolve_direct_agent_workspace_mode(agent, owner_id=actor_id))
        if agent is not None
        else AgentWorkspaceMode.ISOLATED.value
    )
    caps = list(agent_builtin_capabilities) if agent_builtin_capabilities is not None else (list(agent.builtin_capabilities or ()) if agent is not None else [])
    loc = locals()
    kwargs: dict[str, Any] = {k: loc[k] for k in _SPAWN_PASSTHROUGH}
    kwargs.update(agent_id=agent.id if agent is not None else None, model_id=model.id, agent_system_prompt=prompt, workspace_mode=ws)
    kwargs.update(agent_builtin_capabilities=caps, cancel_epoch=max(0, int(cancel_epoch or 0)), annotations=list(annotations))
    for param, attr in (*_SPAWN_AG_FALLBACKS.items(), *((k, k) for k in _SPAWN_TIMEOUTS)):
        kwargs[param] = _ag_or(loc[param], agent, attr)
    opt_vals = (
        ("agent_thinking_mode", _ag_or(agent_thinking_mode, agent, "thinking_mode")),
        ("display_name", display_name[:128] if display_name is not None else None),
        ("trigger_source", trigger_source),
        ("require_mcp_approval", require_mcp_approval),
        ("mentioned_agent_ids", list(mentioned_agent_ids) if mentioned_agent_ids is not None else None),
    )
    kwargs.update({k: v for k, v in opt_vals if v is not None})
    run = await _rt.create_run(db, actor_id, **kwargs)
    if after_create is not None:
        await after_create(run)
    eff_actor, eff_agent = int(binding_actor_id if binding_actor_id is not None else actor_id), binding_agent if binding_agent is not None else agent
    if inherit_from_run is not None:
        if await copy_run_skills(db, inherit_from_run.id, run.id) == 0 and inherit_from_run.agent_id is not None:
            await snapshot_run_skills(db, run.id, inherit_from_run.agent_id, eff_actor)
    elif eff_agent is not None:
        bkw: dict[str, Any] = dict(mcp_settings=mcp_settings, access_tier=access_tier, extra_skill_ids=extra_skill_ids, extra_actor_id=extra_actor_id)
        bkw.update(agent_owner_id=binding_agent_owner_id, graceful_degrade=graceful_degrade, public_shared_only=public_shared_only)
        await snapshot_agent_run_bindings(db, run_id=run.id, agent=eff_agent, actor_id=eff_actor, **bkw)
    if artifacts:
        raw_ctx = set(context_artifact_ids or ())
        resolved_ctx = (
            filter_vision_context_ids(ModelCapability.VISION in _prov.effective_capabilities(model), artifacts, raw_ctx) if filter_vision else raw_ctx
        )
        await save_run_attachments(db, run.id, list(artifacts), resolved_ctx)
    if wakeup_reason is not None:
        _rt.queue_run_notification(db, run.id)
        _rt.queue_worker_wakeup(db, wakeup_reason)
    return run
