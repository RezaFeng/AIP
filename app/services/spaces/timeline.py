# -*- coding: utf-8 -*-
"""协作空间消息时间线、结构化 @ 唤醒、多话题会话派发、排队任务编辑与任务总览。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
from typing import Any, Protocol
from uuid import uuid4

from fastapi import Request
from fastapi.responses import StreamingResponse
from loguru import logger
from sqlalchemy import exists, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource, describe_run_failure
from app.core.enums.space import (
    SpaceApprovalPolicy,
    SpaceAutoRespondMode,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
    resolve_space_access_tier,
    resolve_space_approval_policy,
)
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunInterrupt
from app.models.space import CollabFile, CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.schemas.blackboard import HUMAN_WAIT_INTERRUPT_KINDS
from app.schemas.run import compute_run_elapsed_ms
from app.schemas.space import (
    SpaceMentionItemOut,
    SpaceMessageCreateIn,
    SpaceMessageCreateOut,
    SpaceMessageOut,
    SpaceMessagesPageOut,
    SpaceRunSummaryOut,
)
from app.schemas.task_list import TaskListSnapshotOut
from app.services.agents.service import (
    extract_published_agent_mcp_connections,
    extract_published_agent_skill_ids,
    render_agent_prompt,
    require_available_text_model,
)
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import (
    CONTEXT_MEDIA_TYPES,
    IMAGE_CONTEXT_MEDIA_TYPES,
    ArtifactConflictError,
    ArtifactError,
    ArtifactNotFoundError,
    ArtifactTooLargeError,
)
from app.services.artifacts.access import load_ready_artifact_ids_set
from app.services.artifacts.context import check_context_files, save_run_attachments
from app.services.artifacts.store import pin_artifacts_retention_by_ids
from app.services.providers.availability import check_model_eligibility, effective_capabilities, resolve_default_model
from app.services.runs.hooks import RunAccessDecision
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunConflictError,
    create_run,
    pop_post_commit_signals,
)
from app.services.runs.streaming.bus import notify_worker_wakeup
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    create_space_topic_session,
    get_space_topic_session,
)
from app.services.skills.bindings import snapshot_run_skills
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.router import (
    AMBIENT_DEFAULT_DEBOUNCE_SECONDS,
    SPACE_ROUTING_MODE_AMBIENT,
    SPACE_ROUTING_MODE_EXPLICIT,
    SPACE_ROUTING_STATE_CLAIMED,
    SPACE_ROUTING_STATE_PENDING,
    SPACE_ROUTING_STATE_SKIPPED,
    SPACE_ROUTING_WAKEUP_REASON,
    AmbientTargetDecision,
    PlannedTopicRoute,
    derive_space_topic_title,
    remember_space_routing_bind,
    should_skip_ambient_prefilter,
    try_plan_deterministic_space_target_session,
)
from app.services.spaces.service import (
    SPACE_ASSISTANT_BUILTIN_CAPABILITIES,
    SPACE_ASSISTANT_NAME,
    SPACE_ASSISTANT_SYSTEM_PROMPT,
    SpaceLifecycleListener as SpaceLifecycleListener,
    allocate_space_seq,
    ensure_space_assistant_agent,
    get_active_space_and_member,
    get_runnable_space_specialist,
    load_runnable_space_specialists,
    notify_space_lifecycle as notify_space_lifecycle,
    register_space_lifecycle_listener as register_space_lifecycle_listener,
    require_runnable_space_specialist,
    unregister_space_lifecycle_listener as unregister_space_lifecycle_listener,
    update_member_last_mention_seq,
    update_space_last_message_metadata,
)
from app.services.spaces.streaming import build_space_event_stream, drain_space_events, queue_space_event
from app.services.tools.registry import snapshot_run_tools


_HUMAN_WAIT_INTERRUPT_KINDS: tuple[str, ...] = tuple(HUMAN_WAIT_INTERRUPT_KINDS)


@dataclass(frozen=True, slots=True)
class SpaceMessageSourceRecord:
    """协作空间人类消息窄投影：供外部域按 ID 核验并读取有效人类来源（严禁跨边界暴露 ORM）。"""

    id: str
    space_id: str
    seq: int
    sender_type: str
    sender_user_id: int | None
    content: str
    created_at: datetime | None


class SpaceMessageCreatedListener(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        *,
        tenant_id: int,
        space_id: str,
        message_id: str,
        seq: int,
        agent_id: int | None = None,
    ) -> None: ...


class SpaceMessageWithdrawnListener(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        *,
        tenant_id: int,
        space_id: str,
        message_id: str,
    ) -> None: ...


_SPACE_MESSAGE_CREATED_LISTENERS: dict[str, SpaceMessageCreatedListener] = {}
_SPACE_MESSAGE_WITHDRAWN_LISTENERS: dict[str, SpaceMessageWithdrawnListener] = {}
_SPACE_TIMELINE_FROZEN: bool = False


def _require_space_timeline_mutable() -> None:
    if _SPACE_TIMELINE_FROZEN:
        raise RuntimeError("协作空间消息时间线监听器注册表已冻结，禁止在装配完成后动态修改")


def freeze_space_timeline_registries() -> None:
    """冻结协作空间消息创建/撤回监听器注册表。"""
    global _SPACE_TIMELINE_FROZEN
    _SPACE_TIMELINE_FROZEN = True


def unfreeze_space_timeline_registries() -> None:
    """解冻协作空间消息时间线监听器注册表（仅供受控测试重置使用）。"""
    global _SPACE_TIMELINE_FROZEN
    _SPACE_TIMELINE_FROZEN = False


def is_space_timeline_registries_frozen() -> bool:
    """返回协作空间消息时间线监听器注册表是否已冻结。"""
    return _SPACE_TIMELINE_FROZEN


def register_space_message_created_listener(name: str, listener: SpaceMessageCreatedListener) -> None:
    """注册协作空间人类消息入库同事务监听器（依赖倒置，零反向导入）。"""
    _require_space_timeline_mutable()
    _SPACE_MESSAGE_CREATED_LISTENERS[name] = listener


def unregister_space_message_created_listener(name: str) -> None:
    """注销协作空间消息创建监听器。"""
    _require_space_timeline_mutable()
    _SPACE_MESSAGE_CREATED_LISTENERS.pop(name, None)


async def notify_space_message_created(
    db: AsyncSession,
    *,
    tenant_id: int,
    space_id: str,
    message_id: str,
    seq: int,
    agent_id: int | None = None,
) -> None:
    for listener in tuple(_SPACE_MESSAGE_CREATED_LISTENERS.values()):
        await listener(
            db,
            tenant_id=tenant_id,
            space_id=space_id,
            message_id=message_id,
            seq=seq,
            agent_id=agent_id,
        )


def register_space_message_withdrawn_listener(name: str, listener: SpaceMessageWithdrawnListener) -> None:
    """注册协作空间消息撤回同事务监听器（供记忆域级联失效证据与索引）。"""
    _require_space_timeline_mutable()
    _SPACE_MESSAGE_WITHDRAWN_LISTENERS[name] = listener


def unregister_space_message_withdrawn_listener(name: str) -> None:
    """注销协作空间消息撤回监听器。"""
    _require_space_timeline_mutable()
    _SPACE_MESSAGE_WITHDRAWN_LISTENERS.pop(name, None)


async def notify_space_message_withdrawn(
    db: AsyncSession,
    *,
    tenant_id: int,
    space_id: str,
    message_id: str,
) -> None:
    for listener in tuple(_SPACE_MESSAGE_WITHDRAWN_LISTENERS.values()):
        await listener(
            db,
            tenant_id=tenant_id,
            space_id=space_id,
            message_id=message_id,
        )


async def load_space_messages_by_ids(
    db: AsyncSession,
    message_ids: Sequence[str],
) -> list[SpaceMessageSourceRecord]:
    """窄查询：按消息 ID 批量加载仍有效的空间人类发言（已撤回、已删除、非人类或所属空间已归档/删除均不返回）。"""
    unique_ids = list(dict.fromkeys(str(mid).strip() for mid in message_ids if str(mid).strip()))
    if not unique_ids:
        return []
    rows = (
        await db.scalars(
            select(CollabMessage)
            .join(CollabSpace, CollabSpace.id == CollabMessage.space_id)
            .where(
                CollabMessage.id.in_(unique_ids),
                CollabMessage.sender_type == SpaceSenderType.USER.value,
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
                CollabSpace.is_deleted == 0,
                CollabSpace.archived.is_(False),
            )
            .order_by(CollabMessage.seq.asc())
        )
    ).all()
    return [
        SpaceMessageSourceRecord(
            id=row.id,
            space_id=row.space_id,
            seq=int(row.seq),
            sender_type=row.sender_type,
            sender_user_id=row.sender_user_id,
            content=row.content,
            created_at=row.create_time,
        )
        for row in rows
        if row.content and row.content.strip()
    ]


def build_space_run_request_key(space_id: str, idempotency_key: str, target_key: str) -> str:
    """使用定长 SHA-256 派生空间运行幂等键，彻底杜绝多 @ 场景截断碰撞。"""
    digest = hashlib.sha256(f"{space_id}:{idempotency_key}:{target_key}".encode("utf-8")).hexdigest()[:48]
    return f"space:{digest}:{target_key}"[:128]


def compute_space_run_access(
    space: CollabSpace,
    member: CollabSpaceMember,
    run: AgentRun,
    space_agent: CollabSpaceAgent | None,
    *,
    assistant_delegator_active: bool = True,
    agent_owner_id: int | None = None,
    active_member_ids: set[int] | frozenset[int] | None = None,
) -> RunAccessDecision:
    """纯内存计算协作空间运行权限（零额外 SQL），供列表批量序列化与单条鉴权复用。"""
    actor_id = member.user_id
    trigger_uid = run.triggered_by_user_id or run.owner_id
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    if space_agent is not None:
        delegator_id = space_agent.delegated_by_user_id
        policy = resolve_space_approval_policy(
            space_agent.approval_policy,
            space_default_policy=space.default_approval_policy,
        )
    else:
        delegator_id = space.assistant_delegated_by_user_id if assistant_delegator_active else None
        policy = resolve_space_approval_policy(
            space.assistant_approval_policy,
            space_default_policy=space.default_approval_policy,
        )
    can_cancel = actor_id == trigger_uid or is_admin or (delegator_id is not None and actor_id == delegator_id)

    if policy == SpaceApprovalPolicy.SPACE_ADMIN.value:
        can_approve = is_admin
        denial = None if can_approve else "该任务需要群主或管理员审批"
    elif policy == SpaceApprovalPolicy.AGENT_OWNER.value:
        if getattr(run, "agent_id", None) is not None or space_agent is not None:
            owner_uid = (
                agent_owner_id
                if agent_owner_id is not None
                else (space_agent.delegated_by_user_id if space_agent is not None else space.owner_id)
            )
        else:
            owner_uid = space.owner_id
        owner_in_space = (owner_uid is not None) and (active_member_ids is None or owner_uid in active_member_ids)
        if owner_in_space:
            can_approve = actor_id == owner_uid
            denial = None if can_approve else "该任务需要该 AI 员工所属人审批"
        else:
            can_approve = is_admin
            denial = None if can_approve else "该 AI 员工所属人不在当前群内，需由群主或管理员审批"
    else:
        trigger_in_space = (active_member_ids is None) or (trigger_uid in active_member_ids)
        if trigger_in_space:
            can_approve = actor_id == trigger_uid
            denial = None if can_approve else "该任务仅允许发起人本人审批"
        else:
            can_approve = is_admin
            denial = None if can_approve else "任务发起人不在当前群内，需由群主或管理员审批"

    return RunAccessDecision(
        can_read=True,
        can_steer=True,
        can_cancel=can_cancel,
        can_approve=can_approve,
        denial_reason=denial,
    )


async def evaluate_space_run_access(db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision:
    """协作空间运行的单一真相源权限判定：读、多人引导、取消与写操作审批。"""
    if not run.space_id:
        return RunAccessDecision(can_read=False)
    row = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(
                CollabSpace.id == run.space_id,
                CollabSpace.is_deleted == 0,
                CollabSpaceMember.user_id == actor_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .limit(1)
        )
    ).first()
    if row is None:
        return RunAccessDecision(can_read=False)
    space, member = row[0], row[1]

    space_agent = (
        await db.scalar(
            select(CollabSpaceAgent).where(
                CollabSpaceAgent.space_id == run.space_id,
                CollabSpaceAgent.agent_id == run.agent_id,
                CollabSpaceAgent.is_deleted == 0,
            )
        )
        if run.agent_id is not None
        else None
    )
    active_member_ids = {
        int(uid)
        for uid in (
            await db.scalars(
                select(CollabSpaceMember.user_id)
                .join(Admin, Admin.id == CollabSpaceMember.user_id)
                .where(
                    CollabSpaceMember.space_id == space.id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                    Admin.is_deleted == 0,
                    Admin.status == 1,
                )
            )
        ).all()
    }
    assistant_delegator_active = (
        space.assistant_delegated_by_user_id in active_member_ids
        if space.assistant_delegated_by_user_id is not None
        else True
    )
    if run.agent_id is not None:
        raw_owner_id = await db.scalar(
            select(AgentConfig.owner_id).where(
                AgentConfig.id == run.agent_id,
                AgentConfig.is_deleted == 0,
            )
        )
        agent_owner_id = int(raw_owner_id) if raw_owner_id is not None else None
    else:
        agent_owner_id = space.owner_id
    return compute_space_run_access(
        space,
        member,
        run,
        space_agent,
        assistant_delegator_active=assistant_delegator_active,
        agent_owner_id=agent_owner_id,
        active_member_ids=active_member_ids,
    )


async def serialize_space_messages(db: AsyncSession, rows: Sequence[CollabMessage]) -> list[SpaceMessageOut]:
    if not rows:
        return []
    user_ids = sorted({m.sender_user_id for m in rows if m.sender_user_id is not None})
    agent_ids = sorted({m.sender_agent_id for m in rows if m.sender_agent_id is not None})
    user_names: dict[int, str] = {}
    if user_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all():
            user_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    agent_names: dict[int, str] = {}
    agent_owners: dict[int, int] = {}
    if agent_ids:
        for aid, name, a_owner_id in (
            await db.execute(select(AgentConfig.id, AgentConfig.name, AgentConfig.owner_id).where(AgentConfig.id.in_(agent_ids)))
        ).all():
            agent_names[int(aid)] = name
            agent_owners[int(aid)] = int(a_owner_id)

    out: list[SpaceMessageOut] = []
    for msg in rows:
        if msg.sender_type == SpaceSenderType.USER.value and msg.sender_user_id is not None:
            sender_name = user_names.get(msg.sender_user_id, f"用户#{msg.sender_user_id}")
        elif msg.sender_type == SpaceSenderType.AGENT.value:
            sender_name = SPACE_ASSISTANT_NAME if msg.sender_agent_id is None else agent_names.get(msg.sender_agent_id, f"智能体#{msg.sender_agent_id}")
        elif msg.sender_type == SpaceSenderType.AUTOMATION.value:
            sender_name = str((msg.payload or {}).get("automation_name") or "群自动任务")
        else:
            sender_name = "系统通知"
        withdrawn = msg.withdrawn_at is not None
        raw_mentions: list[SpaceMentionItemOut] = []
        for item in msg.mentions or ():
            if not isinstance(item, dict):
                continue
            mtype = item.get("type")
            if mtype == "space_assistant":
                raw_mentions.append(SpaceMentionItemOut(type="space_assistant", id=None, name=str(item.get("name") or SPACE_ASSISTANT_NAME)))
            elif mtype in ("user", "agent") and isinstance(item.get("id"), int):
                raw_mentions.append(SpaceMentionItemOut.model_validate(item))
        out.append(
            SpaceMessageOut(
                id=msg.id,
                space_id=msg.space_id,
                seq=int(msg.seq),
                sender_type=SpaceSenderType(msg.sender_type),
                sender_user_id=msg.sender_user_id,
                sender_agent_id=msg.sender_agent_id,
                sender_name=sender_name,
                content="" if withdrawn else msg.content,
                mentions=[] if withdrawn else raw_mentions,
                artifact_ids=[] if withdrawn else list(msg.artifact_ids or ()),
                reply_to_seq=msg.reply_to_seq,
                session_id=msg.session_id,
                thread_id=msg.thread_id,
                run_id=msg.run_id,
                automation_id=msg.automation_id,
                automation_dispatch_id=msg.automation_dispatch_id,
                payload=None if withdrawn else msg.payload,
                withdrawn=withdrawn,
                created_at=msg.create_time,
            )
        )
    return out


async def list_space_messages(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    before_seq: int | None = None,
    after_seq: int | None = None,
    around_seq: int | None = None,
    limit: int = 50,
) -> SpaceMessagesPageOut:
    """按 seq 游标分页读取空间消息（支持 before_seq、after_seq 与 around_seq 锚点定位）。"""
    await get_active_space_and_member(db, space_id, actor_id)
    base_conds = [
        CollabMessage.space_id == space_id,
        CollabMessage.is_deleted == 0,
    ]
    if around_seq is not None:
        half = max(1, limit // 2)
        upper_limit = max(1, limit - half)
        before_rows = list(
            reversed(
                (
                    await db.scalars(
                        select(CollabMessage).where(*base_conds, CollabMessage.seq <= around_seq).order_by(CollabMessage.seq.desc()).limit(half + 1)
                    )
                ).all()
            )
        )
        has_older = len(before_rows) > half
        before_slice = before_rows[-half:] if has_older else before_rows
        after_rows = list(
            (
                await db.scalars(
                    select(CollabMessage).where(*base_conds, CollabMessage.seq > around_seq).order_by(CollabMessage.seq.asc()).limit(upper_limit + 1)
                )
            ).all()
        )
        has_newer = len(after_rows) > upper_limit
        after_slice = after_rows[:upper_limit]
        page_rows = [*before_slice, *after_slice]
        has_more = has_older or has_newer
        next_cursor = int(page_rows[-1].seq) if has_newer and page_rows else (int(page_rows[0].seq) if has_older and page_rows else None)
    elif after_seq is not None:
        rows = list(
            (await db.scalars(select(CollabMessage).where(*base_conds, CollabMessage.seq > after_seq).order_by(CollabMessage.seq.asc()).limit(limit + 1))).all()
        )
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_cursor = int(page_rows[-1].seq) if has_more and page_rows else None
    else:
        conds = list(base_conds)
        if before_seq is not None:
            conds.append(CollabMessage.seq < before_seq)
        rows = list((await db.scalars(select(CollabMessage).where(*conds).order_by(CollabMessage.seq.desc()).limit(limit + 1))).all())
        has_more = len(rows) > limit
        page_rows = list(reversed(rows[:limit]))
        next_cursor = int(page_rows[0].seq) if has_more and page_rows else None
    return SpaceMessagesPageOut(
        items=await serialize_space_messages(db, page_rows),
        has_more=has_more,
        next_cursor=next_cursor,
    )


async def _resolve_space_assistant_model(db: AsyncSession, space: CollabSpace) -> ModelCatalog:
    """解析空间内置群助手模型：space.default_model_id -> CHAT 默认模型。"""
    if space.default_model_id is not None:
        model = await db.get(ModelCatalog, space.default_model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        if model is not None and check_model_eligibility(model, provider, requires_tools=False) is None:
            return model
    resolved = await resolve_default_model(db, ModelDefaultSlot.CHAT)
    if resolved is not None:
        return resolved[0]
    raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=f"「{SPACE_ASSISTANT_NAME}」暂无可用推理模型")


async def _resolve_space_specialist_model(db: AsyncSession, space: CollabSpace, agent: AgentConfig) -> ModelCatalog:
    """解析空间入驻专职智能体模型：agent.default_model_id -> space.default_model_id -> CHAT 默认模型。"""
    for cand_id in (agent.default_model_id, space.default_model_id):
        if cand_id is not None:
            model = await db.get(ModelCatalog, cand_id)
            provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
            issue = check_model_eligibility(
                model,
                provider,
                max_output_tokens=agent.max_output_tokens,
                thinking_mode=agent.thinking_mode,
                requires_tools=False,
            )
            if issue is None and model is not None:
                return model
    resolved = await resolve_default_model(db, ModelDefaultSlot.CHAT)
    if resolved is not None:
        return resolved[0]
    raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=f"智能体「{agent.name}」暂无可用推理模型")


async def resolve_space_model(
    db: AsyncSession,
    space: CollabSpace,
    *,
    agent: AgentConfig | None = None,
    model_id_override: int | None = None,
) -> ModelCatalog:
    """协作空间统一模型解析（SSOT）：显式覆写严格校验，未覆写时按专职智能体或内置群助手规则优雅回退。"""
    if model_id_override is not None:
        return await require_available_text_model(
            db,
            model_id_override,
            agent.max_output_tokens if agent is not None else None,
            thinking_mode=agent.thinking_mode if agent is not None else ModelThinkingMode.AUTO,
        )
    if agent is not None:
        return await _resolve_space_specialist_model(db, space, agent)
    return await _resolve_space_assistant_model(db, space)


@dataclass(frozen=True, slots=True)
class SpaceExecutionTarget:
    """协作空间已校验且已解析模型的可执行目标（解析一次、零重复查库）。"""

    agent_id: int | None
    agent: AgentConfig | None
    space_agent: CollabSpaceAgent | None
    display_name: str
    model: ModelCatalog


async def resolve_space_execution_target(
    db: AsyncSession,
    space: CollabSpace,
    target_agent_id: int | None,
    *,
    model_id_override: int | None = None,
    not_found_status: int = 404,
) -> SpaceExecutionTarget:
    """一次性完成空间目标智能体可用性校验与模型解析，供全部空间任务入口共享。"""
    if target_agent_id is None:
        assistant_ag = await ensure_space_assistant_agent(db, space)
        model = await resolve_space_model(db, space, agent=assistant_ag, model_id_override=model_id_override)
        return SpaceExecutionTarget(
            agent_id=None,
            agent=assistant_ag,
            space_agent=None,
            display_name=SPACE_ASSISTANT_NAME,
            model=model,
        )
    sa, ag = await require_runnable_space_specialist(
        db,
        space.id,
        target_agent_id,
        not_found_status=not_found_status,
    )
    model = await resolve_space_model(db, space, agent=ag, model_id_override=model_id_override)
    return SpaceExecutionTarget(
        agent_id=ag.id,
        agent=ag,
        space_agent=sa,
        display_name=ag.name,
        model=model,
    )


async def _serialize_space_runs(
    db: AsyncSession,
    space: CollabSpace,
    member: CollabSpaceMember,
    runs: Sequence[AgentRun],
    *,
    include_children: bool = False,
) -> list[SpaceRunSummaryOut]:
    if not runs:
        return []
    space_id = space.id
    child_runs: list[AgentRun] = []
    if include_children:
        top_ids = [r.id for r in runs if r.parent_run_id is None]
        if top_ids:
            child_runs = list(
                (
                    await db.scalars(
                        select(AgentRun)
                        .where(
                            AgentRun.space_id == space_id,
                            AgentRun.parent_run_id.in_(top_ids),
                            AgentRun.is_deleted == 0,
                        )
                        .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                    )
                ).all()
            )
    all_runs = [*runs, *child_runs]
    all_run_ids = [r.id for r in all_runs]

    handoff_source_ids = sorted({r.handoff_from_run_id for r in all_runs if r.handoff_from_run_id})
    handoff_sources: dict[str, tuple[int | None, str | None]] = {}
    if handoff_source_ids:
        for src_id, src_aid, src_display in (
            await db.execute(
                select(AgentRun.id, AgentRun.agent_id, AgentRun.display_name).where(AgentRun.id.in_(handoff_source_ids))
            )
        ).all():
            handoff_sources[str(src_id)] = (int(src_aid) if src_aid is not None else None, src_display)

    agent_ids = sorted(
        {
            *(r.agent_id for r in all_runs if r.agent_id is not None),
            *(src_aid for src_aid, _ in handoff_sources.values() if src_aid is not None),
        }
    )
    user_ids = sorted({uid for r in all_runs for uid in (r.triggered_by_user_id or r.owner_id, r.credential_actor_id) if uid is not None})
    agent_names: dict[int, str] = {}
    agent_owners: dict[int, int] = {}
    if agent_ids:
        for aid, name, a_owner_id in (
            await db.execute(select(AgentConfig.id, AgentConfig.name, AgentConfig.owner_id).where(AgentConfig.id.in_(agent_ids)))
        ).all():
            agent_names[int(aid)] = name
            agent_owners[int(aid)] = int(a_owner_id)
    user_names: dict[int, str] = {}
    if user_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all():
            user_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    space_agents = {
        sa.agent_id: sa
        for sa in (await db.scalars(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.is_deleted == 0))).all()
    }
    pending_interrupts: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(all_run_ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
        )
    ).all():
        pending_interrupts.setdefault(str(rid), (str(iid), str(kind)))
    raw_run_files = (
        await db.execute(
            select(CollabFile.run_id, CollabFile.artifact_id).where(
                CollabFile.space_id == space_id,
                CollabFile.run_id.in_(all_run_ids),
                CollabFile.removed_at.is_(None),
                CollabFile.is_deleted == 0,
            )
        )
    ).all()
    ready_file_artifact_ids = await load_ready_artifact_ids_set(
        db,
        [str(aid) for _rid, aid in raw_run_files if aid],
    )
    file_counts: dict[str, int] = {}
    for rid, aid in raw_run_files:
        if rid is not None and str(aid) in ready_file_artifact_ids:
            key = str(rid)
            file_counts[key] = file_counts.get(key, 0) + 1

    active_member_ids = {
        int(uid)
        for uid in (
            await db.scalars(
                select(CollabSpaceMember.user_id)
                .join(Admin, Admin.id == CollabSpaceMember.user_id)
                .where(
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                    Admin.is_deleted == 0,
                    Admin.status == 1,
                )
            )
        ).all()
    }
    assistant_delegator_active = (
        space.assistant_delegated_by_user_id in active_member_ids
        if space.assistant_delegated_by_user_id is not None
        else True
    )

    def _build_item(run: AgentRun, children: list[SpaceRunSummaryOut]) -> SpaceRunSummaryOut:
        is_subagent = run.parent_run_id is not None
        is_assistant = run.agent_id is None and not is_subagent
        sa = space_agents.get(run.agent_id) if run.agent_id is not None else None
        trigger_uid = run.triggered_by_user_id or run.owner_id
        trigger_name = user_names.get(trigger_uid, f"用户#{trigger_uid}")
        if is_assistant:
            agent_name = SPACE_ASSISTANT_NAME
            if run.credential_actor_id is not None:
                exec_identity = f"内置群助手（借用 {user_names.get(run.credential_actor_id, f'用户#{run.credential_actor_id}')} 委托凭据）"
            else:
                exec_identity = "内置群助手（无个人凭据）"
        elif run.agent_id is None:
            agent_name = run.display_name or "临时子代理"
            exec_identity = "临时子代理（继承主控身份）"
        else:
            agent_name = agent_names.get(run.agent_id, run.display_name or "智能体")
            cred_uid = run.credential_actor_id or (sa.delegated_by_user_id if sa is not None else trigger_uid)
            cred_name = user_names.get(cred_uid, f"用户#{cred_uid}")
            exec_identity = f"借用 {cred_name} 委托凭据执行"
        pend = pending_interrupts.get(run.id)
        access = compute_space_run_access(
            space,
            member,
            run,
            sa,
            assistant_delegator_active=assistant_delegator_active,
            agent_owner_id=(agent_owners.get(run.agent_id) if run.agent_id is not None else space.owner_id),
            active_member_ids=active_member_ids,
        )
        can_approve = bool(pend is not None and pend[1] != InterruptKind.DELEGATION.value and access.can_approve)
        handoff_from_name: str | None = None
        if run.handoff_from_run_id and (src := handoff_sources.get(run.handoff_from_run_id)) is not None:
            src_aid, src_display = src
            handoff_from_name = SPACE_ASSISTANT_NAME if src_aid is None else agent_names.get(src_aid, src_display or f"智能体#{src_aid}")
        return SpaceRunSummaryOut(
            run_id=run.id,
            parent_run_id=run.parent_run_id,
            run_kind="subagent" if is_subagent else "main",
            execution_mode=RunExecutionMode(run.execution_mode or RunExecutionMode.SYNC.value),
            handoff_from_run_id=run.handoff_from_run_id,
            handoff_from_agent_name=handoff_from_name,
            handoff_reason=run.handoff_reason,
            session_id=run.session_id,
            thread_id=run.thread_id,
            agent_id=run.agent_id,
            agent_name=agent_name,
            is_space_assistant=is_assistant,
            triggered_by_user_id=trigger_uid,
            triggered_by_name=trigger_name,
            execution_identity=exec_identity,
            trigger_message_seq=run.trigger_message_seq,
            state=RunState(run.state),
            version=int(run.version or 0),
            failure_code=run.failure_code,
            failure_message=(describe_run_failure(run.failure_code) if (run.failure_code or run.state in (RunState.FAILED, RunState.TIMED_OUT)) else None),
            interrupt_kind=InterruptKind(pend[1]) if pend is not None else None,
            pending_interrupt_id=(pend[0] if (pend is not None and (pend[1] == InterruptKind.DELEGATION.value or can_approve)) else None),
            can_current_user_approve=can_approve,
            artifact_count=file_counts.get(run.id, 0),
            task_list=(TaskListSnapshotOut.model_validate(run.task_list) if isinstance(run.task_list, dict) else None),
            children=children,
            created_at=run.create_time,
            updated_at=run.update_time,
            started_at=run.started_at,
            finished_at=run.finished_at,
            elapsed_ms=compute_run_elapsed_ms(
                create_time=run.create_time,
                started_at=run.started_at,
                finished_at=run.finished_at,
            ),
        )

    children_by_parent: dict[str, list[SpaceRunSummaryOut]] = {}
    for child in child_runs:
        if child.parent_run_id is not None:
            children_by_parent.setdefault(child.parent_run_id, []).append(_build_item(child, []))

    return [_build_item(run, children_by_parent.get(run.id, [])) for run in runs]


def _needs_human_attention(item: SpaceRunSummaryOut) -> bool:
    return item.state == RunState.INTERRUPTED and item.interrupt_kind != InterruptKind.DELEGATION


def _run_priority_key(item: SpaceRunSummaryOut) -> tuple[int, float]:
    if _needs_human_attention(item) or any(_needs_human_attention(child) for child in item.children):
        rank = 0
    elif item.state in (RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED):
        rank = 1
    elif item.state in (RunState.FAILED, RunState.TIMED_OUT):
        rank = 2
    else:
        rank = 3
    return (rank, -item.created_at.timestamp())


async def list_space_runs(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    active_only: bool = False,
    agent_id: int | None = None,
    limit: int = 80,
) -> list[SpaceRunSummaryOut]:
    """空间任务总览：按「待确认 > 运行中 > 异常 > 已完成」排序，支持按 Agent 筛选（agent_id=0 表示内置群助手）。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    conds = [
        AgentRun.space_id == space_id,
        AgentRun.parent_run_id.is_(None),
        AgentRun.is_deleted == 0,
    ]
    if active_only:
        child_run = AgentRun.__table__.alias("active_space_child")
        conds.append(
            or_(
                AgentRun.state.not_in(TERMINAL_STATES),
                exists(
                    select(child_run.c.id).where(
                        child_run.c.parent_run_id == AgentRun.id,
                        child_run.c.is_deleted == 0,
                        child_run.c.state.not_in(TERMINAL_STATES),
                    )
                ),
            )
        )
    if agent_id is not None:
        if agent_id == 0:
            conds.append(AgentRun.agent_id.is_(None))
        else:
            conds.append(AgentRun.agent_id == agent_id)
    rows = list((await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(limit))).all())
    items = await _serialize_space_runs(db, space, member, rows, include_children=True)
    items.sort(key=_run_priority_key)
    return items


async def stream_space_events(
    space_id: str,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    after_seq: int = 0,
    last_event_id: str | None = None,
    redis_enabled: bool = False,
) -> StreamingResponse:
    """薄包装空间统一 SSE 事件流，消除路由层中间人胶水回调。"""

    async def _list_active(session: AsyncSession, sid: str, uid: int) -> list[SpaceRunSummaryOut]:
        return await list_space_runs(session, sid, uid, active_only=True)

    return await build_space_event_stream(
        space_id,
        request,
        actor,
        db,
        after_seq=after_seq,
        last_event_id=last_event_id,
        serialize_messages_fn=serialize_space_messages,
        list_active_runs_fn=_list_active,
        redis_enabled=redis_enabled,
    )


@dataclass(frozen=True, slots=True)
class _ResolvedTarget:
    target: SpaceExecutionTarget
    context_artifact_ids: set[str]

    @property
    def agent_id(self) -> int | None:
        return self.target.agent_id

    @property
    def display_name(self) -> str:
        return self.target.display_name

    @property
    def model(self) -> ModelCatalog:
        return self.target.model


async def launch_space_task_run(
    db: AsyncSession,
    space: CollabSpace,
    *,
    target: SpaceExecutionTarget,
    actor_id: int,
    actor_display_name: str,
    input_text: str,
    request_key: str,
    topic_session: SpaceTopicSessionSummary,
    allow_thread_queue: bool = True,
    trigger_message_seq: int | None = None,
    trigger_source: str | None = None,
    handoff_from_run_id: str | None = None,
    handoff_reason: str | None = None,
    artifacts: Sequence[Any] = (),
    context_artifact_ids: set[str] | None = None,
    extra_skill_ids: Sequence[int] = (),
    require_mcp_approval: bool = False,
    thinking_mode_override: ModelThinkingMode | str | None = None,
    display_name_override: str | None = None,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    delivery_target_session_id: str | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentRun:
    """统一创建空间任务标准 AgentRun（直接消费已解析的 SpaceExecutionTarget，零重复查库）。"""
    active_run_settings = run_settings or RunRuntimeSettings()
    model = target.model
    is_ambient = trigger_source == RunTriggerSource.AMBIENT.value
    if target.agent_id is None or target.space_agent is None:
        assistant_ag = target.agent or await ensure_space_assistant_agent(db, space)
        eff_cred_actor_id: int | None = None
        if space.assistant_delegated_by_user_id is not None:
            delegator_ok = await db.scalar(
                select(CollabSpaceMember.id)
                .join(Admin, Admin.id == CollabSpaceMember.user_id)
                .where(
                    CollabSpaceMember.space_id == space.id,
                    CollabSpaceMember.user_id == space.assistant_delegated_by_user_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                    Admin.is_deleted == 0,
                    Admin.status == 1,
                )
                .limit(1)
            )
            if delegator_ok is not None:
                eff_cred_actor_id = int(space.assistant_delegated_by_user_id)

        raw_prompt = (assistant_ag.system_prompt or "").strip() or SPACE_ASSISTANT_SYSTEM_PROMPT
        frozen_prompt = (
            render_agent_prompt(
                raw_prompt,
                agent_name=SPACE_ASSISTANT_NAME,
                user_name=actor_display_name,
                enabled_variables=assistant_ag.prompt_variables,
            )
            if assistant_ag.prompt_variables
            else raw_prompt
        )
        run = await create_run(
            db,
            actor_id,
            agent_id=None,
            session_id=topic_session.id,
            model_id=model.id,
            thread_id=topic_session.thread_id,
            trigger_source=trigger_source,
            handoff_from_run_id=handoff_from_run_id,
            handoff_reason=handoff_reason,
            display_name=(display_name_override or target.display_name)[:128],
            agent_config_version=assistant_ag.version,
            agent_system_prompt=frozen_prompt,
            agent_temperature=assistant_ag.temperature,
            agent_max_output_tokens=assistant_ag.max_output_tokens,
            agent_thinking_mode=(
                ModelThinkingMode(thinking_mode_override).value
                if thinking_mode_override is not None
                else (assistant_ag.thinking_mode or ModelThinkingMode.AUTO)
            ),
            agent_builtin_capabilities=list(SPACE_ASSISTANT_BUILTIN_CAPABILITIES),
            workspace_mode="isolated",
            request_key=request_key,
            input_text=input_text,
            model_timeout_seconds=assistant_ag.model_timeout_seconds,
            tool_timeout_seconds=assistant_ag.tool_timeout_seconds,
            require_mcp_approval=require_mcp_approval,
            automation_id=automation_id,
            automation_approval_policy=automation_approval_policy,
            space_id=space.id,
            triggered_by_user_id=actor_id,
            credential_actor_id=eff_cred_actor_id,
            trigger_message_seq=trigger_message_seq,
            cancel_epoch=int(getattr(topic_session, "cancel_epoch", 0) or 0),
            delivery_target_session_id=delivery_target_session_id,
            allow_thread_queue=allow_thread_queue,
            run_settings=active_run_settings,
        )
        skill_owner_actor = eff_cred_actor_id if eff_cred_actor_id is not None else actor_id
        await snapshot_run_skills(
            db,
            run.id,
            assistant_ag.id,
            skill_owner_actor,
            extra_skill_ids=list(extra_skill_ids),
            extra_actor_id=actor_id,
            agent_owner_id=eff_cred_actor_id,
            graceful_agent_degrade=True,
            agent_public_only=(eff_cred_actor_id is None),
        )
        assistant_access_tier = resolve_space_access_tier(
            space.assistant_access_tier,
            space_default_tier=space.default_access_tier,
            ambient_tier=space.ambient_access_tier,
            is_ambient=is_ambient,
        )
        await snapshot_run_tools(
            db,
            run.id,
            assistant_ag.id,
            skill_owner_actor,
            settings=mcp_settings,
            access_tier=assistant_access_tier,
            graceful_degrade=True,
            public_shared_only=(eff_cred_actor_id is None),
        )
    else:
        assert target.agent is not None
        sa, ag = target.space_agent, target.agent
        cred_actor_id = int(sa.delegated_by_user_id)
        frozen_prompt = (
            render_agent_prompt(
                ag.system_prompt or "",
                agent_name=ag.name,
                user_name=actor_display_name,
                enabled_variables=ag.prompt_variables,
            )
            if ag.prompt_variables
            else (ag.system_prompt or "")
        )
        run = await create_run(
            db,
            actor_id,
            agent_id=ag.id,
            session_id=topic_session.id,
            model_id=model.id,
            thread_id=topic_session.thread_id,
            trigger_source=trigger_source,
            handoff_from_run_id=handoff_from_run_id,
            handoff_reason=handoff_reason,
            display_name=(display_name_override or ag.name)[:128],
            agent_config_version=ag.version,
            agent_system_prompt=frozen_prompt,
            agent_temperature=ag.temperature,
            agent_max_output_tokens=ag.max_output_tokens,
            agent_thinking_mode=(
                ModelThinkingMode(thinking_mode_override).value
                if thinking_mode_override is not None
                else ag.thinking_mode
            ),
            agent_builtin_capabilities=list(ag.builtin_capabilities or ()),
            workspace_mode=("readonly" if sa.workspace_mode == "readonly" else "isolated"),
            request_key=request_key,
            input_text=input_text,
            model_timeout_seconds=ag.model_timeout_seconds,
            tool_timeout_seconds=ag.tool_timeout_seconds,
            require_mcp_approval=require_mcp_approval,
            automation_id=automation_id,
            automation_approval_policy=automation_approval_policy,
            space_id=space.id,
            triggered_by_user_id=actor_id,
            credential_actor_id=cred_actor_id,
            trigger_message_seq=trigger_message_seq,
            cancel_epoch=int(getattr(topic_session, "cancel_epoch", 0) or 0),
            delivery_target_session_id=delivery_target_session_id,
            allow_thread_queue=allow_thread_queue,
            run_settings=active_run_settings,
        )
        is_shared_sp = ag.owner_id != cred_actor_id
        pub_skill_ids = extract_published_agent_skill_ids(ag) if is_shared_sp else None
        pub_mcp_conns = extract_published_agent_mcp_connections(ag) if is_shared_sp else None
        await snapshot_run_skills(
            db,
            run.id,
            ag.id,
            cred_actor_id,
            extra_skill_ids=list(extra_skill_ids),
            extra_actor_id=actor_id,
            agent_owner_id=ag.owner_id,
            override_skill_ids=pub_skill_ids,
        )
        agent_access_tier = resolve_space_access_tier(
            sa.access_tier,
            space_default_tier=space.default_access_tier,
            ambient_tier=space.ambient_access_tier,
            is_ambient=is_ambient,
        )
        await snapshot_run_tools(
            db,
            run.id,
            ag.id,
            cred_actor_id,
            settings=mcp_settings,
            access_tier=agent_access_tier,
            override_bindings=pub_mcp_conns,
        )

    if artifacts:
        await save_run_attachments(db, run.id, list(artifacts), context_artifact_ids or set())
    return run


async def dispatch_ambient_space_targets(
    db: AsyncSession,
    space: CollabSpace,
    trigger_msg: CollabMessage,
    targets: list[AmbientTargetDecision],
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> list[AgentRun]:
    """智能感知路由命中后的后台派发回调：执行 Post-LLM TOCTOU 二次校验、附件复水与单响应者派发。"""
    fresh_space = await db.scalar(
        select(CollabSpace)
        .where(CollabSpace.id == space.id, CollabSpace.is_deleted == 0)
        .execution_options(populate_existing=True)
    )
    if fresh_space is None or fresh_space.archived or fresh_space.auto_respond_mode != SpaceAutoRespondMode.SMART_ASSIST.value:
        return []

    fresh_msg = await db.scalar(
        select(CollabMessage)
        .where(CollabMessage.id == trigger_msg.id, CollabMessage.is_deleted == 0)
        .execution_options(populate_existing=True)
    )
    if fresh_msg is None or fresh_msg.withdrawn_at is not None:
        return []
    if isinstance(fresh_msg.payload, dict) and fresh_msg.payload.get("suppress_ambient") is True:
        return []

    newer_human_seq = await db.scalar(
        select(CollabMessage.seq)
        .where(
            CollabMessage.space_id == fresh_space.id,
            CollabMessage.sender_type == SpaceSenderType.USER.value,
            CollabMessage.seq > fresh_msg.seq,
            CollabMessage.withdrawn_at.is_(None),
            CollabMessage.is_deleted == 0,
        )
        .limit(1)
    )
    if newer_human_seq is not None:
        return []

    already_run = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.space_id == fresh_space.id,
            AgentRun.trigger_message_seq == fresh_msg.seq,
            AgentRun.is_deleted == 0,
        )
        .limit(1)
    )
    if already_run is not None:
        return []

    actor_id = int(fresh_msg.sender_user_id or fresh_space.owner_id)
    actor_row = (await db.execute(select(Admin.nickname, Admin.username).where(Admin.id == actor_id))).first()
    actor_name = ((actor_row[0] or actor_row[1]) if actor_row is not None else None) or f"用户#{actor_id}"

    artifacts: list[Any] = []
    if fresh_msg.artifact_ids:
        try:
            artifacts = list(await load_accessible_artifacts_by_ids(db, actor_id, list(fresh_msg.artifact_ids)))
        except ArtifactNotFoundError as exc:
            logger.warning(
                "协作空间智能感知派发忽略不可访问附件 space_id={} seq={}: {}",
                fresh_space.id,
                fresh_msg.seq,
                exc,
            )
            artifacts = []
    raw_ctx_source = (
        fresh_msg.payload.get("context_artifact_ids")
        if isinstance(fresh_msg.payload, dict) and fresh_msg.payload.get("context_artifact_ids")
        else fresh_msg.artifact_ids
    )
    raw_ctx_ids = {str(aid) for aid in (raw_ctx_source or ())}

    spawned: list[AgentRun] = []
    seen_targets: set[int | None] = set()
    first_session_id: str | None = None
    first_topic_title: str | None = None

    for item in targets[:1]:
        target_aid: int | None = None if item.kind == "space_assistant" else item.agent_id
        if item.kind == "specialist" and (target_aid is None or target_aid <= 0):
            continue
        if target_aid in seen_targets:
            continue
        seen_targets.add(target_aid)

        try:
            exec_target = await resolve_space_execution_target(db, fresh_space, target_aid)
            target_ctx_ids = await filter_and_check_context_files(
                artifacts,
                raw_ctx_ids,
                ModelCapability.VISION in effective_capabilities(exec_target.model),
                artifact_settings,
            )

            topic_sess: SpaceTopicSessionSummary | None = None
            allow_queue = False
            if item.session_action == "continue" and item.session_id:
                cand = await get_space_topic_session(db, fresh_space.id, item.session_id)
                if (
                    cand is not None
                    and not cand.archived
                    and cand.automation_id is None
                    and cand.agent_id == target_aid
                ):
                    has_interrupted = await db.scalar(
                        select(AgentRun.id)
                        .where(
                            AgentRun.space_id == fresh_space.id,
                            AgentRun.session_id == cand.id,
                            AgentRun.parent_run_id.is_(None),
                            AgentRun.state == RunState.INTERRUPTED,
                            or_(
                                AgentRun.active_interrupt_kind.is_(None),
                                AgentRun.active_interrupt_kind.in_(_HUMAN_WAIT_INTERRUPT_KINDS),
                            ),
                            AgentRun.is_deleted == 0,
                        )
                        .limit(1)
                    )
                    if has_interrupted is None:
                        topic_sess = cand
                        allow_queue = True
            if topic_sess is None:
                title = derive_space_topic_title(item.topic_title or fresh_msg.content, SPACE_ASSISTANT_NAME)
                topic_sess = await create_space_topic_session(
                    db,
                    space_id=fresh_space.id,
                    creator_id=actor_id,
                    agent_id=target_aid,
                    model_id=exec_target.model.id,
                    title=title,
                )
                allow_queue = False

            target_key = "assistant" if target_aid is None else str(target_aid)
            req_key = build_space_run_request_key(fresh_space.id, f"ambient:{fresh_msg.seq}", target_key)
            run = await launch_space_task_run(
                db,
                fresh_space,
                target=exec_target,
                actor_id=actor_id,
                actor_display_name=str(actor_name).strip(),
                input_text=fresh_msg.content,
                request_key=req_key,
                topic_session=topic_sess,
                allow_thread_queue=allow_queue,
                trigger_message_seq=int(fresh_msg.seq),
                trigger_source=RunTriggerSource.AMBIENT.value,
                artifacts=artifacts,
                context_artifact_ids=target_ctx_ids,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
            )
        except (CustomException, RunConflictError) as exc:
            logger.warning(
                "协作空间智能感知派发跳过 space_id={} seq={} agent_id={}: {}",
                fresh_space.id,
                fresh_msg.seq,
                target_aid,
                getattr(exc, "detail", str(exc)),
            )
            continue
        spawned.append(run)
        if first_session_id is None:
            first_session_id = topic_sess.id
            first_topic_title = topic_sess.title
        queue_space_event(
            db,
            fresh_space.id,
            "run.state",
            payload={
                "run_id": run.id,
                "state": run.state,
                "agent_id": run.agent_id,
                "session_id": topic_sess.id,
                "topic_title": topic_sess.title,
                "trigger_message_seq": int(fresh_msg.seq),
                "auto_sensed": True,
            },
            redis_enabled=redis_enabled,
        )

    if not spawned:
        return []

    existing_payload = dict(fresh_msg.payload) if isinstance(fresh_msg.payload, dict) else {}
    existing_payload["auto_sensed"] = True
    existing_payload["session_id"] = first_session_id
    existing_payload["topic_title"] = first_topic_title
    fresh_msg.payload = existing_payload
    if fresh_msg.session_id is None and first_session_id is not None:
        fresh_msg.session_id = first_session_id

    await db.commit()
    await notify_worker_wakeup("space_run_created", redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)
    return spawned


async def _select_space_message_participants(
    db: AsyncSession,
    space: CollabSpace,
    body: SpaceMessageCreateIn,
    *,
    artifacts: Sequence[Any],
    context_ids: set[str],
    replied_msg: CollabMessage | None,
    artifact_settings: ArtifactStorageSettings | None,
) -> tuple[list[dict[str, Any]], list[int], list[_ResolvedTarget], bool]:
    """阶段 A（参与者选择）：仅基于结构化 mentions 与引用回复解析目标用户与可执行智能体清单，不做建 Run 写操作。"""
    space_id = space.id
    mentions: list[dict[str, Any]] = []
    valid_mentioned_user_ids: list[int] = []
    if body.mention_user_ids:
        valid_members = (
            await db.execute(
                select(Admin.id, Admin.nickname, Admin.username)
                .join(CollabSpaceMember, CollabSpaceMember.user_id == Admin.id)
                .where(
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.user_id.in_(body.mention_user_ids),
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
        user_map = {int(uid): (nick or uname or f"用户#{uid}").strip() for uid, nick, uname in valid_members}
        for uid in body.mention_user_ids:
            if uid in user_map:
                valid_mentioned_user_ids.append(uid)
                mentions.append({"type": "user", "id": uid, "name": user_map[uid]})

    resolved_targets: list[_ResolvedTarget] = []
    if body.mention_space_assistant:
        assistant_target = await resolve_space_execution_target(db, space, None)
        supports_vis = ModelCapability.VISION in effective_capabilities(assistant_target.model)
        assistant_ctx_ids = await filter_and_check_context_files(artifacts, context_ids, supports_vis, artifact_settings)
        mentions.append({"type": "space_assistant", "id": None, "name": SPACE_ASSISTANT_NAME})
        resolved_targets.append(_ResolvedTarget(target=assistant_target, context_artifact_ids=assistant_ctx_ids))

    if body.mention_agent_ids:
        runnable_pairs = await load_runnable_space_specialists(db, space_id, agent_ids=body.mention_agent_ids)
        runnable_by_aid = {sa.agent_id: (sa, ag) for sa, ag in runnable_pairs}
        missing_aids = [aid for aid in body.mention_agent_ids if aid not in runnable_by_aid]
        by_aid: dict[int, tuple[CollabSpaceAgent, AgentConfig]] = {}
        active_member_ids: set[int] = set()
        if missing_aids:
            rows = (
                await db.execute(
                    select(CollabSpaceAgent, AgentConfig)
                    .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
                    .where(
                        CollabSpaceAgent.space_id == space_id,
                        CollabSpaceAgent.agent_id.in_(missing_aids),
                        CollabSpaceAgent.removed_at.is_(None),
                        CollabSpaceAgent.is_deleted == 0,
                        AgentConfig.is_deleted == 0,
                        AgentConfig.is_system_default.is_(False),
                    )
                )
            ).all()
            by_aid = {sa.agent_id: (sa, ag) for sa, ag in rows}
            active_member_ids = set(
                (
                    await db.scalars(
                        select(CollabSpaceMember.user_id).where(
                            CollabSpaceMember.space_id == space_id,
                            CollabSpaceMember.removed_at.is_(None),
                            CollabSpaceMember.is_deleted == 0,
                        )
                    )
                ).all()
            )
        for aid in body.mention_agent_ids:
            runnable_pair = runnable_by_aid.get(aid)
            if runnable_pair is None:
                pair = by_aid.get(aid)
                if pair is None:
                    raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{aid} 未加入当前协作空间")
                sa_err, ag_err = pair
                if not sa_err.enabled or not ag_err.enabled:
                    raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag_err.name}」在当前空间已停用")
                if sa_err.delegated_by_user_id not in active_member_ids:
                    raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag_err.name}」的凭据委托人已离开空间，请重新授权")
                raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag_err.name}」的凭据委托人账号已停用，请重新授权")
            sa, ag = runnable_pair
            model = await resolve_space_model(db, space, agent=ag)
            supports_vis = ModelCapability.VISION in effective_capabilities(model)
            agent_ctx_ids = await filter_and_check_context_files(artifacts, context_ids, supports_vis, artifact_settings)
            mentions.append({"type": "agent", "id": ag.id, "name": ag.name})
            resolved_targets.append(
                _ResolvedTarget(
                    target=SpaceExecutionTarget(
                        agent_id=ag.id,
                        agent=ag,
                        space_agent=sa,
                        display_name=ag.name,
                        model=model,
                    ),
                    context_artifact_ids=agent_ctx_ids,
                )
            )

    # 仅在 smart_assist 模式下支持无显式 @ 的引用回复 AI 续接（mention_only 严格要求显式 @；绝不自动续接 AUTOMATION 卡片）
    suppress_ambient = False
    if (
        space.auto_respond_mode == SpaceAutoRespondMode.SMART_ASSIST.value
        and not resolved_targets
        and not valid_mentioned_user_ids
        and replied_msg is not None
        and replied_msg.withdrawn_at is None
        and replied_msg.sender_type == SpaceSenderType.AGENT.value
    ):
        if replied_msg.sender_agent_id is None:
            assistant_target = await resolve_space_execution_target(db, space, None)
            supports_vis = ModelCapability.VISION in effective_capabilities(assistant_target.model)
            assistant_ctx_ids = await filter_and_check_context_files(artifacts, context_ids, supports_vis, artifact_settings)
            resolved_targets.append(_ResolvedTarget(target=assistant_target, context_artifact_ids=assistant_ctx_ids))
        else:
            quoted_pair = await get_runnable_space_specialist(db, space_id, int(replied_msg.sender_agent_id))
            if quoted_pair is None:
                suppress_ambient = True
            else:
                sa, ag = quoted_pair
                model = await resolve_space_model(db, space, agent=ag)
                supports_vis = ModelCapability.VISION in effective_capabilities(model)
                agent_ctx_ids = await filter_and_check_context_files(artifacts, context_ids, supports_vis, artifact_settings)
                resolved_targets.append(
                    _ResolvedTarget(
                        target=SpaceExecutionTarget(
                            agent_id=ag.id,
                            agent=ag,
                            space_agent=sa,
                            display_name=ag.name,
                            model=model,
                        ),
                        context_artifact_ids=agent_ctx_ids,
                    )
                )

    if body.session_id and len(resolved_targets) > 1:
        raise CustomException(status_code=400, custom_code=10006, detail="显式指定 session_id 时仅支持单目标唤醒")
    return mentions, valid_mentioned_user_ids, resolved_targets, suppress_ambient


async def _plan_space_message_routes(
    db: AsyncSession,
    space: CollabSpace,
    body: SpaceMessageCreateIn,
    *,
    resolved_targets: Sequence[_ResolvedTarget],
    replied_msg: CollabMessage | None,
) -> tuple[list[tuple[_ResolvedTarget, PlannedTopicRoute]], list[_ResolvedTarget]]:
    """阶段 B（消息路由规划）：零外部 I/O 确定性快速路径规划，将需模型路由的目标分流至异步队列。"""
    immediate_routes: list[tuple[_ResolvedTarget, PlannedTopicRoute]] = []
    deferred_targets: list[_ResolvedTarget] = []
    for target in resolved_targets:
        deterministic = await try_plan_deterministic_space_target_session(
            db,
            space,
            target_agent_id=target.agent_id,
            target_name=target.display_name,
            message_content=body.content,
            explicit_session_id=body.session_id,
            replied_msg=replied_msg,
        )
        if deterministic is not None:
            immediate_routes.append((target, deterministic))
        else:
            deferred_targets.append(target)
    return immediate_routes, deferred_targets


async def _launch_space_message_runs(
    db: AsyncSession,
    space: CollabSpace,
    actor: Admin,
    body: SpaceMessageCreateIn,
    *,
    user_msg: CollabMessage,
    msg_seq: int,
    idempotency_key: str,
    actor_display: str,
    resolved_targets: Sequence[_ResolvedTarget],
    immediate_routes: Sequence[tuple[_ResolvedTarget, PlannedTopicRoute]],
    artifacts: Sequence[Any],
    mcp_settings: McpSettings | None,
    run_settings: RunRuntimeSettings | None,
    redis_enabled: bool,
) -> list[AgentRun]:
    """阶段 C（同事务创建任务运行）：沿用同一创建事务物化话题会话并经由 launch_space_task_run 创建 Run。"""
    space_id = space.id
    spawned_runs: list[AgentRun] = []
    for target, plan in immediate_routes:
        topic_session = plan.existing_session or await create_space_topic_session(
            db,
            space_id=space_id,
            creator_id=actor.id,
            agent_id=target.agent_id,
            model_id=target.model.id,
            title=plan.topic_title,
        )
        topic_title = topic_session.title
        target_key = "assistant" if target.agent_id is None else str(target.agent_id)
        req_key = build_space_run_request_key(space_id, idempotency_key, target_key)
        run = await launch_space_task_run(
            db,
            space,
            target=target.target,
            actor_id=actor.id,
            actor_display_name=actor_display,
            input_text=body.content,
            request_key=req_key,
            topic_session=topic_session,
            allow_thread_queue=plan.allow_thread_queue,
            trigger_message_seq=msg_seq,
            artifacts=artifacts,
            context_artifact_ids=target.context_artifact_ids,
            extra_skill_ids=body.skill_ids,
            require_mcp_approval=body.require_mcp_approval,
            thinking_mode_override=body.thinking_mode,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
        )
        spawned_runs.append(run)
        if len(resolved_targets) == 1:
            user_msg.session_id = topic_session.id
            user_msg.thread_id = topic_session.thread_id
            user_msg.payload = {**(user_msg.payload or {}), "session_id": topic_session.id, "topic_title": topic_title}
        queue_space_event(
            db,
            space_id,
            "run.state",
            payload={
                "run_id": run.id,
                "state": run.state,
                "agent_id": run.agent_id,
                "session_id": topic_session.id,
                "topic_title": topic_title,
                "trigger_message_seq": msg_seq,
            },
            redis_enabled=redis_enabled,
        )
    return spawned_runs


async def post_space_message(
    db: AsyncSession,
    space_id: str,
    actor: Admin,
    body: SpaceMessageCreateIn,
    *,
    idempotency_key: str,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> SpaceMessageCreateOut:
    """发送群消息：在同一创建事务内依次执行参与者选择、确定性消息路由规划、消息落盘与任务运行创建。"""
    space, member = await get_active_space_and_member(db, space_id, actor.id)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法发送消息")

    # 基于唯一部分索引 uq_yp_collab_message_idem 的幂等重放检查与载荷冲突校验
    prev = await db.scalar(
        select(CollabMessage).where(
            CollabMessage.space_id == space_id,
            CollabMessage.sender_user_id == actor.id,
            CollabMessage.idempotency_key == idempotency_key,
            CollabMessage.is_deleted == 0,
        )
    )
    if prev is not None:
        if prev.content != body.content:
            raise CustomException(status_code=409, error_code="IDEMPOTENCY_CONFLICT", detail="相同幂等键提交了不同的消息内容")
        prior_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.space_id == space_id,
                        AgentRun.trigger_message_seq == prev.seq,
                        AgentRun.parent_run_id.is_(None),
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
        )
        return SpaceMessageCreateOut(
            message=(await serialize_space_messages(db, [prev]))[0],
            runs=await _serialize_space_runs(db, space, member, prior_runs),
        )

    replied_msg: CollabMessage | None = None
    if body.reply_to_seq is not None:
        replied_msg = await db.scalar(
            select(CollabMessage).where(
                CollabMessage.space_id == space_id,
                CollabMessage.seq == body.reply_to_seq,
                CollabMessage.is_deleted == 0,
            )
        )
        if replied_msg is None:
            raise CustomException(status_code=404, custom_code=10002, detail="引用的群消息不存在")

    try:
        artifacts = await load_accessible_artifacts_by_ids(db, actor.id, body.artifact_ids)
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    context_ids = set(body.context_artifact_ids)

    mentions, valid_mentioned_user_ids, resolved_targets, suppress_ambient = await _select_space_message_participants(
        db,
        space,
        body,
        artifacts=artifacts,
        context_ids=context_ids,
        replied_msg=replied_msg,
        artifact_settings=artifact_settings,
    )
    immediate_routes, deferred_targets = await _plan_space_message_routes(
        db,
        space,
        body,
        resolved_targets=resolved_targets,
        replied_msg=replied_msg,
    )

    # 原子写入阶段（申请消息序号、落库消息、同事务物化会话与创建运行）
    msg_seq = await allocate_space_seq(db, space_id, 1)
    now = shanghai_now(naive=True)
    msg_payload: dict[str, Any] = {}
    if context_ids:
        msg_payload["context_artifact_ids"] = sorted(context_ids)
    if suppress_ambient:
        msg_payload["suppress_ambient"] = True
    user_msg = CollabMessage(
        id=str(uuid4()),
        space_id=space_id,
        seq=msg_seq,
        sender_type=SpaceSenderType.USER.value,
        sender_user_id=actor.id,
        content=body.content,
        mentions=mentions,
        artifact_ids=[a.id for a in artifacts],
        reply_to_seq=body.reply_to_seq,
        idempotency_key=idempotency_key,
        payload=msg_payload,
        is_deleted=0,
        status=1,
    )
    db.add(user_msg)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        existing = await db.scalar(
            select(CollabMessage).where(
                CollabMessage.space_id == space_id,
                CollabMessage.sender_user_id == actor.id,
                CollabMessage.idempotency_key == idempotency_key,
                CollabMessage.is_deleted == 0,
            )
        )
        if existing is None:
            raise
        if existing.content != body.content:
            raise CustomException(status_code=409, error_code="IDEMPOTENCY_CONFLICT", detail="相同幂等键提交了不同的消息内容") from None
        prior_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.space_id == space_id,
                        AgentRun.trigger_message_seq == existing.seq,
                        AgentRun.parent_run_id.is_(None),
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
        )
        return SpaceMessageCreateOut(
            message=(await serialize_space_messages(db, [existing]))[0],
            runs=await _serialize_space_runs(db, space, member, prior_runs),
        )

    await update_space_last_message_metadata(db, space_id, seq=msg_seq, preview=body.content, message_at=now)
    if valid_mentioned_user_ids:
        await update_member_last_mention_seq(db, space_id, valid_mentioned_user_ids, msg_seq)

    for art in artifacts:
        await archive_artifact_to_space(
            db,
            space_id=space_id,
            artifact_id=art.id,
            filename=art.filename,
            media_type=art.media_type,
            byte_size=int(art.byte_size),
            source_type=SpaceFileSource.USER_UPLOAD,
            producer_user_id=actor.id,
            message_seq=msg_seq,
            pin_retention=False,
            space_locked=True,
        )
    if artifacts:
        await pin_artifacts_retention_by_ids(db, [art.id for art in artifacts])

    actor_display = (actor.nickname or actor.username or f"用户#{actor.id}").strip()
    spawned_runs = await _launch_space_message_runs(
        db,
        space,
        actor,
        body,
        user_msg=user_msg,
        msg_seq=msg_seq,
        idempotency_key=idempotency_key,
        actor_display=actor_display,
        resolved_targets=resolved_targets,
        immediate_routes=immediate_routes,
        artifacts=artifacts,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
        redis_enabled=redis_enabled,
    )

    routing_enqueued = False
    if deferred_targets:
        user_msg.routing_state = SPACE_ROUTING_STATE_PENDING
        user_msg.routing_mode = SPACE_ROUTING_MODE_EXPLICIT
        user_msg.routing_due_at = now
        user_msg.routing_attempts = 0
        user_msg.routing_payload = {
            "actor_id": int(actor.id),
            "actor_display": actor_display,
            "idempotency_key": idempotency_key,
            "total_target_count": len(resolved_targets),
            "replied_seq": body.reply_to_seq,
            "extra_skill_ids": list(body.skill_ids or ()),
            "require_mcp_approval": bool(body.require_mcp_approval),
            "thinking_mode_override": (
                body.thinking_mode.value if isinstance(body.thinking_mode, ModelThinkingMode) else body.thinking_mode
            ),
            "targets": [
                {
                    "agent_id": target.agent_id,
                    "display_name": target.display_name,
                    "context_artifact_ids": sorted(target.context_artifact_ids),
                }
                for target in deferred_targets
            ],
        }
        routing_enqueued = True
    elif not resolved_targets and not suppress_ambient and space.auto_respond_mode == SpaceAutoRespondMode.SMART_ASSIST.value:
        prev_sender_type = await db.scalar(
            select(CollabMessage.sender_type)
            .where(
                CollabMessage.space_id == space_id,
                CollabMessage.seq < msg_seq,
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
            )
            .order_by(CollabMessage.seq.desc())
            .limit(1)
        )
        if not should_skip_ambient_prefilter(
            body.content,
            valid_mentioned_user_ids,
            has_artifacts=bool(artifacts),
            replied_sender_type=(replied_msg.sender_type if replied_msg is not None else None),
            prev_sender_type=prev_sender_type,
        ):
            await db.execute(
                update(CollabMessage)
                .where(
                    CollabMessage.space_id == space_id,
                    CollabMessage.routing_mode == SPACE_ROUTING_MODE_AMBIENT,
                    CollabMessage.routing_state == SPACE_ROUTING_STATE_PENDING,
                    CollabMessage.seq < msg_seq,
                    CollabMessage.is_deleted == 0,
                )
                .values(
                    routing_state=SPACE_ROUTING_STATE_SKIPPED,
                    routing_lease_token=None,
                    routing_lease_expires_at=None,
                    update_time=now,
                )
                .execution_options(synchronize_session=False)
            )
            user_msg.routing_state = SPACE_ROUTING_STATE_PENDING
            user_msg.routing_mode = SPACE_ROUTING_MODE_AMBIENT
            user_msg.routing_due_at = now + timedelta(seconds=AMBIENT_DEFAULT_DEBOUNCE_SECONDS)
            user_msg.routing_attempts = 0
            user_msg.routing_payload = {"actor_id": int(actor.id)}
            routing_enqueued = True

    await notify_space_message_created(
        db,
        tenant_id=int(space.tenant_id),
        space_id=space_id,
        message_id=user_msg.id,
        seq=msg_seq,
        agent_id=None,
    )
    post_commit_signals = pop_post_commit_signals(db)
    queue_space_event(db, space_id, "message.created", seq=msg_seq, redis_enabled=redis_enabled)
    await db.commit()
    if spawned_runs:
        await notify_worker_wakeup("space_run_created", redis_enabled=redis_enabled)
    if routing_enqueued:
        remember_space_routing_bind(db)
        await notify_worker_wakeup(SPACE_ROUTING_WAKEUP_REASON, redis_enabled=redis_enabled)
    for reason in post_commit_signals.wakeups:
        await notify_worker_wakeup(reason, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)

    return SpaceMessageCreateOut(
        message=(await serialize_space_messages(db, [user_msg]))[0],
        runs=await _serialize_space_runs(db, space, member, spawned_runs),
    )


async def filter_and_check_context_files(
    artifacts: Sequence[Any],
    context_ids: set[str],
    supports_vision: bool,
    artifact_settings: ArtifactStorageSettings | None,
) -> set[str]:
    agent_context_ids: set[str] = set()
    if artifacts and context_ids:
        image_count = 0
        for art in artifacts:
            if art.id not in context_ids:
                continue
            if art.media_type in CONTEXT_MEDIA_TYPES:
                agent_context_ids.add(art.id)
            elif supports_vision and art.media_type in IMAGE_CONTEXT_MEDIA_TYPES and image_count < 2:
                agent_context_ids.add(art.id)
                image_count += 1
    if artifacts and agent_context_ids:
        try:
            check_context_files(
                list(artifacts),
                agent_context_ids,
                supports_vision=supports_vision,
                settings=artifact_settings,
            )
        except ArtifactConflictError as exc:
            raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
        except ArtifactTooLargeError as exc:
            raise CustomException(status_code=413, custom_code=10005, detail=str(exc)) from None
        except ArtifactError as exc:
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    return agent_context_ids


async def withdraw_space_message(
    db: AsyncSession,
    space_id: str,
    message_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> SpaceMessageOut:
    """撤回群消息（仅发送人本人或空间 owner/admin 可操作）。"""
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    msg = await db.scalar(
        select(CollabMessage).where(
            CollabMessage.id == message_id,
            CollabMessage.space_id == space_id,
            CollabMessage.is_deleted == 0,
        )
    )
    if msg is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群消息不存在")
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    if not is_admin and msg.sender_user_id != actor_id:
        raise CustomException(status_code=403, custom_code=10003, detail="仅发送人或空间管理员可撤回该消息")
    if msg.withdrawn_at is None:
        msg.withdrawn_at = shanghai_now(naive=True)
        msg.withdrawn_by_user_id = actor_id
        if msg.routing_state in (SPACE_ROUTING_STATE_PENDING, SPACE_ROUTING_STATE_CLAIMED):
            msg.routing_state = SPACE_ROUTING_STATE_SKIPPED
            msg.routing_lease_token = None
            msg.routing_lease_expires_at = None
        await notify_space_message_withdrawn(
            db,
            tenant_id=int(msg.tenant_id),
            space_id=space_id,
            message_id=msg.id,
        )
        post_commit_signals = pop_post_commit_signals(db)
        queue_space_event(
            db,
            space_id,
            "message.withdrawn",
            seq=int(msg.seq),
            payload={"message_id": msg.id},
            redis_enabled=redis_enabled,
        )
        await db.commit()
        for reason in post_commit_signals.wakeups:
            await notify_worker_wakeup(reason, redis_enabled=redis_enabled)
        await drain_space_events(db, redis_enabled=redis_enabled)
    return (await serialize_space_messages(db, [msg]))[0]
