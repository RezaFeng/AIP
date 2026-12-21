# -*- coding: utf-8 -*-
"""协作空间生命周期、成员角色治理、单 Agent 权限、统一凭据健康校验与话题会话服务。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal, Protocol
from uuid import uuid4

from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode
from app.core.enums.governance import ResourceType
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunState, RunTriggerSource
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceAmbientAccessTier,
    SpaceApprovalPolicy,
    SpaceAutoRespondMode,
    SpaceAutomationManagePolicy,
    SpaceMemberRole,
    SpaceSenderType,
    resolve_space_access_tier,
    resolve_space_approval_policy,
)
from app.core.enums.tool import ACCESS_TIER_RANK, BuiltinCapability, ToolApprovalMode, ToolAuthReason
from app.core.registry import PluginRegistry
from app.core.security import has_tenant_membership_records, is_active_tenant_member
from app.core.settings import ArtifactStorageSettings
from app.core.tenant import require_current_tenant_id
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt
from app.models.space import CollabFile, CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.schemas.agent import AgentMcpConnectionIn
from app.schemas.space import (
    SpaceAgentAttachIn,
    SpaceAgentOut,
    SpaceAgentThreadResetOut,
    SpaceAgentUpdateIn,
    SpaceAssistantConfigOut,
    SpaceAssistantUpdateIn,
    SpaceCreateIn,
    SpaceMemberAddIn,
    SpaceMemberOut,
    SpaceMemberUpdateIn,
    SpaceOut,
    SpacePageOut,
    SpaceReadOut,
    SpaceSessionOut,
    SpaceUpdateIn,
)
from app.services.agents.service import (
    can_invoke_agent,
    extract_published_agent_mcp_connections,
    has_layered_agent_access,
    is_agent_published,
    normalize_delegation_card,
    project_agent_for_consumer,
    require_available_text_model,
)
from app.services.artifacts.store import release_artifacts_retention
from app.services.auth.grants import has_resource_grant, resolve_principal_context
from app.services.auth.identity import audit
from app.services.automations.service import count_failed_space_automations, pause_space_automations_by_agents
from app.services.mcp.bindings import (
    agent_mcp_connection_output,
    batch_agent_mcp_connection_outputs,
    inspect_space_assistant_mcp_health,
    list_authorized_agent_mcp_summaries,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.providers.availability import effective_capabilities
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    drain_run_notifications,
    queue_run_notification,
    request_cancel_by_system,
)
from app.services.sessions.service import archive_space_topic_sessions, create_space_topic_session, list_space_topic_sessions
from app.services.skills.bindings import (
    agent_skill_ids,
    batch_agent_skill_bindings,
    inspect_space_assistant_skill_health,
    list_authorized_agent_skill_summaries,
    replace_agent_skills,
    validate_agent_skills,
)
from app.services.spaces.streaming import drain_space_events, queue_space_event

SPACE_ASSISTANT_NAME = "群助手"
SPACE_ASSISTANT_DESCRIPTION = "协作空间内置群助手（负责群内对话、知识检索、文件处理、多话题并行编排与自动任务管理）"
SPACE_ASSISTANT_ICON = "bot"
SPACE_ASSISTANT_BUILTIN_CAPABILITIES: tuple[str, ...] = (
    BuiltinCapability.CODE_EXECUTION.value,
    BuiltinCapability.SUBAGENT_DELEGATION.value,
)
SPACE_ASSISTANT_SYSTEM_PROMPT = (
    "你是当前协作空间面向全体成员的「群助手」（空间任务协调与通用执行智能体），所有回复与产出的文件均对全群透明共享。\n"
    "1. 能直答不空转委派：常规答疑、讨论归纳、`/input` 共享群文件分析与本群任务队列治理直接完成；3 步及以上先调用 `write_plan`。\n"
    "2. 幕后子代理委派（`delegate_to_agent` / `await_subagents`）：需多专职综合研判并整合唯一终稿时并发派生幕后子代理。\n"
    "3. 台前工作区话题派单（`dispatch_workspace_task`）：需专职以自身身份在群公共时间线持续多轮互动时异步派发自包含任务简报。\n"
    "4. 使用 `list_workspace_tasks` / `update_queued_workspace_task` / `cancel_workspace_task` 与自动化工具管理群任务。"
)
_UNREAD_COUNT_CAP = 100
_AMBIENT_TIER_RANK = {
    SpaceAmbientAccessTier.READ_ONLY.value: 0,
    SpaceAmbientAccessTier.CONTROLLED_WRITE.value: 1,
    SpaceAmbientAccessTier.INHERIT.value: 3,
}


class SpaceLifecycleListener(Protocol):
    async def __call__(
        self, db: AsyncSession, *, tenant_id: int, space_id: str, event: Literal["archived", "deleted"]
    ) -> None: ...


_SPACE_LIFECYCLE_LISTENERS: PluginRegistry[str, SpaceLifecycleListener] = PluginRegistry("spaces.service.lifecycle_listeners")


def register_space_lifecycle_listener(name: str, listener: SpaceLifecycleListener) -> None:
    _SPACE_LIFECYCLE_LISTENERS.register(name, listener)


def unregister_space_lifecycle_listener(name: str) -> None:
    _SPACE_LIFECYCLE_LISTENERS.unregister(name)


async def notify_space_lifecycle(
    db: AsyncSession, *, tenant_id: int, space_id: str, event: Literal["archived", "deleted"]
) -> None:
    for listener in tuple(_SPACE_LIFECYCLE_LISTENERS.values()):
        await listener(db, tenant_id=tenant_id, space_id=space_id, event=event)


class SpaceSpecialistIssueCode(StrEnum):
    AGENT_DISABLED = "AGENT_DISABLED"
    LEADER_FORBIDDEN = "SPACE_AUTOMATION_LEADER_FORBIDDEN"
    AGENT_UNAVAILABLE = "SPACE_AGENT_UNAVAILABLE"
    DELEGATOR_MISSING = "SPACE_CREDENTIAL_DELEGATOR_MISSING"
    DELEGATOR_DISABLED = "SPACE_CREDENTIAL_DELEGATOR_DISABLED"


@dataclass(frozen=True, slots=True)
class SpaceAgentHealth:
    """协作空间智能体/群助手凭据与授权健康态统一判定结果（单一真相源）。"""

    healthy: bool
    reason: ToolAuthReason | None = None
    issue_code: SpaceSpecialistIssueCode | None = None
    notice: str | None = None
    delegator_active: bool = True
    space_agent: CollabSpaceAgent | None = None
    agent: AgentConfig | None = None


async def evaluate_space_agent_health(
    db: AsyncSession,
    space_id: str,
    agent_id: int | None,
    *,
    space: CollabSpace | None = None,
    assistant_agent: AgentConfig | None = None,
    space_agent: CollabSpaceAgent | None = None,
    delegator_id_override: int | None = None,
    active_member_ids: set[int] | None = None,
    delegators_by_id: dict[int, Admin] | None = None,
    bindings_by_agent: dict[int, list[dict]] | None = None,
    check_tenant_member: bool = False,
    check_resource_grant: bool = False,
    check_invoke: bool = False,
    check_bindings: bool = False,
    check_assistant_health: bool = False,
    tenant_id: int | None = None,
) -> SpaceAgentHealth:
    """统一评估群助手（agent_id=None）或入驻专职智能体（agent_id>0）的健康态与授权有效性。"""
    sp = space
    if sp is None and (agent_id is None or tenant_id is None):
        sp = await db.scalar(select(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0))
    eff_tid = tenant_id if tenant_id is not None else (int(sp.tenant_id) if sp is not None else None)
    has_memberships = await has_tenant_membership_records(db, eff_tid) if (check_tenant_member and eff_tid is not None) else False

    async def _is_delegator_active(uid: int | None) -> tuple[bool, bool, Admin | None]:
        """返回 (in_space, account_ok, user_obj)。"""
        if uid is None:
            return False, False, None
        in_space = (
            uid in active_member_ids
            if active_member_ids is not None
            else (
                await db.scalar(
                    select(CollabSpaceMember.id).where(
                        CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == uid,
                        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0,
                    ).limit(1)
                )
                is not None
            )
        )
        user = delegators_by_id.get(uid) if delegators_by_id is not None else await db.get(Admin, uid)
        acct_ok = user is not None and user.is_deleted == 0 and user.status == 1
        if acct_ok and has_memberships and eff_tid is not None:
            acct_ok = await is_active_tenant_member(db, eff_tid, uid)
        return in_space, acct_ok, user

    if agent_id is None:
        delegator_id = delegator_id_override if delegator_id_override is not None else (sp.assistant_delegated_by_user_id if sp is not None else None)
        if delegator_id is None:
            active = False
        else:
            in_sp, acct_ok, _u = await _is_delegator_active(int(delegator_id))
            active = in_sp and acct_ok
        if check_assistant_health and sp is not None and assistant_agent is not None:
            notice = await inspect_space_assistant_mcp_health(db, assistant_agent.id, delegator_id, delegator_active=active, space_id=sp.id,
                tenant_id=sp.tenant_id)
            if notice is None:
                notice = await inspect_space_assistant_skill_health(db, assistant_agent.id, delegator_id, delegator_active=active, space_id=sp.id,
                    tenant_id=sp.tenant_id)
            if notice is not None:
                return SpaceAgentHealth(False, ToolAuthReason.SPACE_DELEGATOR_INACTIVE, None, notice, active, None, assistant_agent)
        elif delegator_id is not None and not active:
            return SpaceAgentHealth(False, ToolAuthReason.SPACE_DELEGATOR_INACTIVE, SpaceSpecialistIssueCode.DELEGATOR_DISABLED,
                "群助手当前运行借用的凭据授权人已离开空间或已停用",
                False, None, assistant_agent)
        return SpaceAgentHealth(True, delegator_active=active, agent=assistant_agent)

    ag = await db.get(AgentConfig, agent_id)
    if ag is None or ag.is_deleted != 0 or not ag.enabled or ag.space_id is not None:
        return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_DISABLED, "目标智能体已被停用或删除", False)
    if ag.is_system_default:
        return SpaceAgentHealth(
            False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.LEADER_FORBIDDEN,
            "协作空间不支持绑定个人默认 Leader Agent，请使用内置「群助手」或指定已入驻专职智能体", False,
        )
    sa = space_agent or await db.scalar(
        select(CollabSpaceAgent).where(
            CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0,
        )
    )
    if sa is None or not sa.enabled:
        return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE,
            f"智能体 #{agent_id} 未入驻或已在当前空间停用", False, sa, ag)
    in_sp, acct_ok, _u = await _is_delegator_active(int(sa.delegated_by_user_id))
    if not in_sp:
        return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.DELEGATOR_MISSING,
            f"智能体「{ag.name}」的凭据委托人已离开空间，请重新授权", False, sa,
            ag)
    if not acct_ok:
        return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.DELEGATOR_DISABLED,
            f"智能体「{ag.name}」的凭据委托人账号已停用，请重新授权", False,
            sa, ag)
    if ag.owner_id != int(sa.delegated_by_user_id):
        if not is_agent_published(ag):
            return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE, "目标智能体当前不可在协作空间执行", False,
                sa, ag)
        ag = project_agent_for_consumer(ag, is_owner=False)
        if not ag.enabled:
            return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_DISABLED, "目标智能体已被停用或删除", False, sa, ag)
        if check_resource_grant and eff_tid is not None:
            ctx = await resolve_principal_context(db, tenant_id=eff_tid, user_id=int(sa.delegated_by_user_id), space_id=space_id)
            if not await has_resource_grant(db, ctx, ResourceType.AGENT, ag.id):
                return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE,
                    "该智能体的空间或委托人访问授权已撤销", False, sa, ag)
    if check_invoke and not await can_invoke_agent(db, ag.id, int(sa.delegated_by_user_id), space_id=space_id):
        return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE, "协作空间专职智能体委托人调用授权已失效",
            False, sa, ag)
    if check_bindings:
        bindings = (bindings_by_agent or {}).get(ag.id, [])
        if bindings:
            try:
                await validate_agent_mcp_connections(db, bindings, int(sa.delegated_by_user_id), space_id=space_id)
            except CustomException as exc:
                return SpaceAgentHealth(False, ToolAuthReason.AGENT_REVOKED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE, str(exc.detail), True, sa, ag)
    return SpaceAgentHealth(True, delegator_active=True, space_agent=sa, agent=ag)


async def load_runnable_space_specialists(
    db: AsyncSession, space_id: str, *, agent_ids: Sequence[int] | None = None
) -> list[tuple[CollabSpaceAgent, AgentConfig]]:
    conds = [
        CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.enabled.is_(True), CollabSpaceAgent.is_deleted == 0,
        AgentConfig.is_deleted == 0, AgentConfig.enabled.is_(True), AgentConfig.is_system_default.is_(False), AgentConfig.space_id.is_(None),
        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0, Admin.is_deleted == 0, Admin.status == 1,
    ]
    if agent_ids is not None:
        if not list(agent_ids):
            return []
        conds.append(CollabSpaceAgent.agent_id.in_(list(agent_ids)))
    rows = (
        await db.execute(
            select(CollabSpaceAgent, AgentConfig)
            .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
            .join(CollabSpaceMember,
                and_(CollabSpaceMember.space_id == CollabSpaceAgent.space_id, CollabSpaceMember.user_id == CollabSpaceAgent.delegated_by_user_id))
            .join(Admin, Admin.id == CollabSpaceAgent.delegated_by_user_id)
            .where(*conds)
            .order_by(AgentConfig.name.asc(), AgentConfig.id.asc())
        )
    ).all()
    out: list[tuple[CollabSpaceAgent, AgentConfig]] = []
    for sa, ag in rows:
        if ag.owner_id != int(sa.delegated_by_user_id):
            if not is_agent_published(ag):
                continue
            ag = project_agent_for_consumer(ag, is_owner=False)
            if not ag.enabled:
                continue
        out.append((sa, ag))
    return out


async def get_runnable_space_specialist(db: AsyncSession, space_id: str, agent_id: int) -> tuple[CollabSpaceAgent, AgentConfig] | None:
    rows = await load_runnable_space_specialists(db, space_id, agent_ids=(agent_id,))
    return rows[0] if rows else None


async def require_runnable_space_specialist(
    db: AsyncSession, space_id: str, agent_id: int, *, not_found_status: int = 409
) -> tuple[CollabSpaceAgent, AgentConfig]:
    health = await evaluate_space_agent_health(db, space_id, agent_id)
    if health.healthy and health.space_agent is not None and health.agent is not None:
        return health.space_agent, health.agent
    code = health.issue_code or SpaceSpecialistIssueCode.AGENT_UNAVAILABLE
    status_code = not_found_status if code in (SpaceSpecialistIssueCode.AGENT_DISABLED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE) else 409
    raise CustomException(
        status_code=status_code, custom_code=10002 if status_code == 404 else 10005,
        error_code=code.value, detail=health.notice or "目标智能体当前不可在协作空间执行",
    )


async def load_space_specialist_capability_summaries(
    db: AsyncSession, specialists: Sequence[tuple[CollabSpaceAgent, AgentConfig]], *,
    caller_actor_id: int | None = None, space_id: str | None = None, limit_per_agent: int = 16,
) -> tuple[dict[int, list[str]], dict[int, list[str]]]:
    if not specialists:
        return {}, {}
    sid = space_id or specialists[0][0].space_id
    by_del: dict[int, list[int]] = {}
    for sa, ag in specialists:
        by_del.setdefault(int(sa.delegated_by_user_id), []).append(ag.id)
    skills: dict[int, list[str]] = {}
    mcps: dict[int, list[str]] = {}
    for del_id, aids in by_del.items():
        skills.update(await list_authorized_agent_skill_summaries(db, aids, del_id, space_id=sid, limit_per_agent=limit_per_agent))
        mcps.update(await list_authorized_agent_mcp_summaries(db, aids, del_id, caller_actor_id=caller_actor_id, space_id=sid, limit_per_agent=limit_per_agent))
    return skills, mcps


async def load_space_assistant_capability_summary(
    db: AsyncSession, space_row: CollabSpace | None, space_id: str, *, caller_actor_id: int | None = None, limit_per_agent: int = 8
) -> tuple[AgentConfig | None, list[str], list[str]]:
    ag = await db.scalar(select(AgentConfig).where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0).order_by(AgentConfig.id.asc()).limit(1))
    if ag is None:
        return None, [], []
    actor = int(space_row.assistant_delegated_by_user_id) if (space_row and space_row.assistant_delegated_by_user_id is not None) else int(ag.owner_id)
    skills = (await list_authorized_agent_skill_summaries(db, [ag.id], actor, limit_per_agent=limit_per_agent)).get(ag.id, [])
    mcps = (await list_authorized_agent_mcp_summaries(db, [ag.id], actor, caller_actor_id=caller_actor_id, limit_per_agent=limit_per_agent)).get(ag.id, [])
    return ag, skills, mcps


async def get_active_space_and_member(
    db: AsyncSession, space_id: str, user_id: int, *, for_update: bool = False
) -> tuple[CollabSpace, CollabSpaceMember]:
    stmt = (
        select(CollabSpace, CollabSpaceMember)
        .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
        .where(
            CollabSpace.id == space_id, CollabSpace.is_deleted == 0, CollabSpaceMember.user_id == user_id,
            CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0,
        )
        .limit(1)
    )
    row = (await db.execute(stmt.with_for_update(of=CollabSpaceMember) if for_update else stmt)).first()
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return row[0], row[1]


def require_space_admin(member: CollabSpaceMember) -> None:
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(status_code=403, custom_code=10003, detail="仅空间群主或管理员可执行该操作")


def require_space_owner(member: CollabSpaceMember) -> None:
    if member.role != SpaceMemberRole.OWNER.value:
        raise CustomException(status_code=403, custom_code=10003, detail="仅空间群主可执行该操作")


async def list_actor_space_summaries(db: AsyncSession, actor_id: int) -> list[tuple[str, str, str, bool]]:
    rows = (
        await db.execute(
            select(CollabSpace.id, CollabSpace.title, CollabSpaceMember.role, CollabSpace.archived)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(CollabSpace.is_deleted == 0, CollabSpaceMember.user_id == actor_id, CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0)
            .order_by(CollabSpace.last_message_at.desc(), CollabSpace.update_time.desc(), CollabSpace.id.desc())
        )
    ).all()
    return [(str(s), str(t), str(r), bool(a)) for s, t, r, a in rows]


async def allocate_space_seq(db: AsyncSession, space_id: str, count: int = 1) -> int:
    if count < 1:
        raise ValueError("消息序号增量必须大于零")
    end_seq = await db.scalar(
        update(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        .values(last_seq=CollabSpace.last_seq + count, update_time=shanghai_now(naive=True))
        .returning(CollabSpace.last_seq).execution_options(synchronize_session=False)
    )
    if end_seq is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return int(end_seq) - count + 1


async def update_space_last_message_metadata(
    db: AsyncSession, space_id: str, *, seq: int, preview: str | None, message_at: datetime | None = None
) -> None:
    ts = message_at or shanghai_now(naive=True)
    await db.execute(
        update(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0, CollabSpace.last_message_seq < seq)
        .values(last_message_seq=seq, last_message_preview=(preview or "").strip().replace("\n", " ")[:160] or None, last_message_at=ts, update_time=ts)
        .execution_options(synchronize_session=False)
    )


async def update_member_last_mention_seq(db: AsyncSession, space_id: str, user_ids: Sequence[int], seq: int) -> None:
    ids = sorted({int(u) for u in user_ids if u and u > 0})
    if not ids:
        return
    await db.execute(
        update(CollabSpaceMember)
        .where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id.in_(ids), CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0)
        .values(last_mention_seq=case((CollabSpaceMember.last_mention_seq < seq, seq), else_=CollabSpaceMember.last_mention_seq))
        .execution_options(synchronize_session=False)
    )


async def _find_space_assistant(db: AsyncSession, space_id: str) -> AgentConfig | None:
    return await db.scalar(select(AgentConfig).where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0).order_by(AgentConfig.id.asc()).limit(1))


async def ensure_space_assistant_agent(db: AsyncSession, space: CollabSpace) -> AgentConfig:
    def _ensure_delegation(ag: AgentConfig) -> bool:
        caps = list(ag.builtin_capabilities or ())
        if BuiltinCapability.SUBAGENT_DELEGATION.value not in caps:
            caps.append(BuiltinCapability.SUBAGENT_DELEGATION.value)
            ag.builtin_capabilities = caps
            return True
        return False

    existing = await _find_space_assistant(db, space.id)
    if existing is not None:
        if _ensure_delegation(existing):
            await db.flush()
        return existing
    try:
        async with db.begin_nested():
            ag = AgentConfig(
                tenant_id=space.tenant_id, owner_id=space.owner_id, space_id=space.id, name=SPACE_ASSISTANT_NAME,
                description=SPACE_ASSISTANT_DESCRIPTION, icon=SPACE_ASSISTANT_ICON, category="协作空间", tags=["群助手"],
                system_prompt=SPACE_ASSISTANT_SYSTEM_PROMPT, default_model_id=None, summary_model_id=None, fallback_model_ids=[],
                temperature=Decimal("0.70"), max_output_tokens=None, thinking_mode=ModelThinkingMode.AUTO.value,
                model_timeout_seconds=None, tool_timeout_seconds=60, enabled=True, is_system_default=False,
                builtin_capabilities=list(SPACE_ASSISTANT_BUILTIN_CAPABILITIES),
                delegation_card=normalize_delegation_card({"delegation_mode": AgentDelegationMode.DISABLED.value}),
                prompt_variables=[], version=1, is_deleted=0, status=1,
            )
            db.add(ag)
            await db.flush()
            return ag
    except IntegrityError:
        existing = await _find_space_assistant(db, space.id)
        if existing is not None:
            if _ensure_delegation(existing):
                await db.flush()
            return existing
        raise


async def _validate_agent_for_space(db: AsyncSession, actor_id: int, *, agent_id: int, space_id: str | None = None) -> AgentConfig:
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or not agent.enabled or agent.space_id is not None:
        raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{agent_id} 不存在或已停用")
    if agent.is_system_default:
        raise CustomException(status_code=409, custom_code=10005, detail="个人默认 Leader Agent 不可拉入协作空间，协作空间已内置专属「群助手」")
    ctx = await resolve_principal_context(db, tenant_id=agent.tenant_id if agent.tenant_id is not None else require_current_tenant_id(), user_id=actor_id,
        space_id=space_id)
    if agent.owner_id != actor_id and not (is_agent_published(agent) and await has_layered_agent_access(db, ctx, agent)):
        raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{agent_id} 未授权且不属于当前用户")
    if agent.owner_id != actor_id:
        agent = project_agent_for_consumer(agent, is_owner=False)
        snap = extract_published_agent_mcp_connections(agent)
        bindings = snap if snap is not None else await agent_mcp_connection_output(db, agent.id)
    else:
        bindings = await agent_mcp_connection_output(db, agent.id)
    if bindings:
        await validate_agent_mcp_connections(db, bindings, actor_id, principal_ctx=ctx, space_id=space_id)
    return agent


async def _validate_active_tenant_users(db: AsyncSession, user_ids: Sequence[int]) -> None:
    if not user_ids:
        return
    tid = require_current_tenant_id()
    found = set((await db.scalars(select(Admin.id).where(Admin.id.in_(user_ids), Admin.is_deleted == 0, Admin.status == 1))).all())
    missing = [u for u in user_ids if u not in found]
    if missing:
        raise CustomException(status_code=404, custom_code=10002, detail=f"用户不存在或已停用：{missing}")
    non_members = [u for u in user_ids if not await is_active_tenant_member(db, tid, u)]
    if non_members:
        raise CustomException(status_code=404, custom_code=10002, detail=f"用户不属于当前租户或已停用：{non_members}")


async def _serialize_spaces_batch(db: AsyncSession, pairs: Sequence[tuple[CollabSpace, CollabSpaceMember]]) -> list[SpaceOut]:
    if not pairs:
        return []
    sids = [s.id for s, _m in pairs]
    member_c = {str(s): int(c) for s,
        c in (await db.execute(select(CollabSpaceMember.space_id, func.count(CollabSpaceMember.id)).where(CollabSpaceMember.space_id.in_(sids),
        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0).group_by(CollabSpaceMember.space_id))).all()}
    agent_c = {str(s): int(c) for s,
        c in (await db.execute(select(CollabSpaceAgent.space_id, func.count(CollabSpaceAgent.id)).where(CollabSpaceAgent.space_id.in_(sids),
        CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0).group_by(CollabSpaceAgent.space_id))).all()}
    run_c = {str(s): int(c) for s,
        c in (await db.execute(select(AgentRun.space_id, func.count(AgentRun.id)).where(AgentRun.space_id.in_(sids), AgentRun.parent_run_id.is_(None),
        AgentRun.is_deleted == 0, AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING))).group_by(AgentRun.space_id))).all()}
    appr_c = {str(s): int(c) for s,
        c in (await db.execute(select(AgentRun.space_id, func.count(RunInterrupt.id)).join(RunInterrupt,
        RunInterrupt.run_id == AgentRun.id).where(AgentRun.space_id.in_(sids), AgentRun.is_deleted == 0, RunInterrupt.state == InterruptState.PENDING,
        RunInterrupt.kind != InterruptKind.DELEGATION).group_by(AgentRun.space_id))).all()}
    unread_c: dict[str, int] = {}
    unread_mids = [m.id for s, m in pairs if int(s.last_message_seq or s.last_seq or 0) > int(m.last_read_seq or 0)]
    if unread_mids:
        for s, c in (
            await db.execute(
                select(CollabMessage.space_id, func.count(CollabMessage.id))
                .join(CollabSpaceMember, and_(CollabSpaceMember.space_id == CollabMessage.space_id, CollabSpaceMember.id.in_(unread_mids)))
                .where(CollabMessage.is_deleted == 0, CollabMessage.seq > func.coalesce(CollabSpaceMember.last_read_seq, 0))
                .group_by(CollabMessage.space_id)
            )
        ).all():
            unread_c[str(s)] = min(int(c or 0), _UNREAD_COUNT_CAP)
    failed_auto_c = await count_failed_space_automations(db, sids)
    return [
        SpaceOut(
            id=s.id, owner_id=s.owner_id, title=s.title, context_prompt=s.context_prompt, default_model_id=s.default_model_id,
            default_approval_policy=SpaceApprovalPolicy(s.default_approval_policy),
            default_access_tier=SpaceAgentAccessTier(s.default_access_tier or SpaceAgentAccessTier.CONTROLLED_WRITE.value),
            ambient_access_tier=SpaceAmbientAccessTier(s.ambient_access_tier or SpaceAmbientAccessTier.INHERIT.value),
            automation_manage_policy=SpaceAutomationManagePolicy(s.automation_manage_policy),
            auto_respond_mode=SpaceAutoRespondMode(s.auto_respond_mode or SpaceAutoRespondMode.SMART_ASSIST.value),
            router_prompt=s.router_prompt or "", router_model_id=s.router_model_id,
            router_thinking_mode=ModelThinkingMode(s.router_thinking_mode or ModelThinkingMode.DISABLED.value),
            last_seq=int(s.last_seq or 0), archived=bool(s.archived), version=int(s.version),
            current_user_role=SpaceMemberRole(m.role), unread_count=unread_c.get(s.id, 0),
            has_mention_me=int(m.last_mention_seq or 0) > int(m.last_read_seq or 0),
            pending_approval_count=appr_c.get(s.id, 0), active_run_count=run_c.get(s.id, 0),
            failed_automation_count=failed_auto_c.get(s.id, 0), member_count=member_c.get(s.id, 1),
            agent_count=agent_c.get(s.id, 0) + 1, last_message_preview=s.last_message_preview,
            last_message_at=s.last_message_at, created_at=s.create_time, updated_at=s.update_time,
        )
        for s, m in pairs
    ]


async def create_space(db: AsyncSession, actor: Admin, body: SpaceCreateIn) -> SpaceOut:
    for mid in (body.default_model_id, body.router_model_id):
        if mid is not None:
            await require_available_text_model(db, mid, None)
    member_ids = [u for u in body.member_user_ids if u != actor.id]
    await _validate_active_tenant_users(db, member_ids)
    for spec in body.agents:
        await _validate_agent_for_space(db, actor.id, agent_id=spec.agent_id)
    now = shanghai_now(naive=True)
    space = CollabSpace(
        id=str(uuid4()), owner_id=actor.id, title=body.title, context_prompt=body.context_prompt,
        default_model_id=body.default_model_id, default_approval_policy=body.default_approval_policy.value,
        default_access_tier=body.default_access_tier.value, ambient_access_tier=body.ambient_access_tier.value,
        assistant_access_tier=SpaceAgentAccessTier.INHERIT.value, automation_manage_policy=body.automation_manage_policy.value,
        auto_respond_mode=body.auto_respond_mode.value, router_prompt=body.router_prompt, router_model_id=body.router_model_id,
        router_thinking_mode=body.router_thinking_mode.value, last_seq=0, last_message_seq=0, archived=False, version=1, is_deleted=0, status=1,
    )
    db.add(space)
    await db.flush()
    await ensure_space_assistant_agent(db, space)
    owner_member = CollabSpaceMember(space_id=space.id, user_id=actor.id, role=SpaceMemberRole.OWNER.value, invited_by_user_id=actor.id, last_read_seq=0,
        last_mention_seq=0, joined_at=now, is_deleted=0, status=1)
    db.add(owner_member)
    for uid in member_ids:
        db.add(CollabSpaceMember(space_id=space.id, user_id=uid, role=SpaceMemberRole.MEMBER.value, invited_by_user_id=actor.id, last_read_seq=0,
            last_mention_seq=0, joined_at=now, is_deleted=0, status=1))
    for spec in body.agents:
        db.add(CollabSpaceAgent(space_id=space.id, agent_id=spec.agent_id, added_by_user_id=actor.id, delegated_by_user_id=actor.id,
            access_tier=spec.access_tier.value, approval_policy=(spec.approval_policy
            or SpaceApprovalPolicy.INHERIT).value, workspace_mode=spec.workspace_mode, enabled=True, is_deleted=0, status=1))
    audit(db, "space.created", actor_id=actor.id, target_id=None, subject=space.id)
    queue_space_event(db, space.id, "member.updated", payload={"action": "space_created"})
    await db.commit()
    await db.refresh(space)
    await drain_space_events(db)
    return (await _serialize_spaces_batch(db, [(space, owner_member)]))[0]


async def list_spaces(db: AsyncSession, actor_id: int, *, archived: bool | None = False, page: int = 1, page_size: int = 20) -> SpacePageOut:
    conds = [CollabSpace.is_deleted == 0, CollabSpaceMember.user_id == actor_id, CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0]
    if archived is not None:
        conds.append(CollabSpace.archived.is_(archived))
    total = await db.scalar(select(func.count(CollabSpace.id)).join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id).where(*conds))
    rows = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember).join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(*conds).order_by(CollabSpace.update_time.desc(), CollabSpace.id.desc()).offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    return SpacePageOut(items=await _serialize_spaces_batch(db, [(r[0], r[1]) for r in rows]), total=int(total or 0), page=page, page_size=page_size)


async def get_space(db: AsyncSession, space_id: str, actor_id: int) -> SpaceOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    return (await _serialize_spaces_batch(db, [(space, member)]))[0]


async def resolve_space_target_access_tier(db: AsyncSession, space_id: str, agent_id: int | None, *, is_ambient: bool = False) -> str:
    row = (await db.execute(select(CollabSpace.default_access_tier, CollabSpace.ambient_access_tier,
        CollabSpace.assistant_access_tier).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0))).first()
    if row is None:
        return ToolApprovalMode.READ_ONLY.value
    configured = row[2] if agent_id is None else await db.scalar(
        select(CollabSpaceAgent.access_tier).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0, CollabSpaceAgent.enabled.is_(True))
    )
    if agent_id is not None and configured is None:
        return ToolApprovalMode.READ_ONLY.value
    return resolve_space_access_tier(configured, space_default_tier=row[0], ambient_tier=row[1], is_ambient=is_ambient)


async def _cancel_active_runs(
    db: AsyncSession, space_id: str, *, agent_id: int | None = None, assistant_only: bool = False,
    ambient_only: bool = False, agent_ids_filter: Sequence[int] | None = None, include_assistant: bool = False,
    user_id_filter: int | None = None,
) -> bool:
    conds: list[Any] = [AgentRun.space_id == space_id, AgentRun.state.not_in(TERMINAL_STATES)]
    if assistant_only:
        conds.append(AgentRun.agent_id.is_(None))
    elif agent_id is not None:
        conds.append(AgentRun.agent_id == agent_id)
    elif agent_ids_filter is not None or include_assistant:
        ors = [*( [AgentRun.agent_id.in_(list(agent_ids_filter))] if agent_ids_filter else [] ),
            *( [AgentRun.agent_id.is_(None)] if include_assistant else [] )]
        if not ors:
            return False
        conds.append(or_(*ors))
    if ambient_only:
        conds.append(AgentRun.trigger_source == RunTriggerSource.AMBIENT.value)
    if user_id_filter is not None:
        conds.append(or_(AgentRun.credential_actor_id == user_id_filter, AgentRun.triggered_by_user_id == user_id_filter))
    runs = list((await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.id.asc()))).all())
    for r in runs:
        cancelled = await request_cancel_by_system(db, r.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
    return bool(runs)


async def update_space(db: AsyncSession, space_id: str, actor_id: int, body: SpaceUpdateIn, *, expected_version: int) -> SpaceOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(member)
    changes = body.model_dump(exclude_unset=True)
    for mid_key in ("default_model_id", "router_model_id"):
        if changes.get(mid_key) is not None:
            await require_available_text_model(db, changes[mid_key], None)
    updates: dict[str, Any] = {"version": CollabSpace.version + 1, "update_time": shanghai_now(naive=True)}
    for k in ("title", "context_prompt", "default_model_id", "router_prompt", "router_model_id", "archived"):
        if k in changes:
            updates[k] = changes[k]
    for k, enum_cls in (
        ("default_approval_policy", SpaceApprovalPolicy), ("default_access_tier", SpaceAgentAccessTier),
        ("ambient_access_tier", SpaceAmbientAccessTier), ("automation_manage_policy", SpaceAutomationManagePolicy),
        ("auto_respond_mode", SpaceAutoRespondMode), ("router_thinking_mode", ModelThinkingMode),
    ):
        if changes.get(k) is not None:
            updates[k] = enum_cls(changes[k]).value
    old_def = space.default_access_tier or SpaceAgentAccessTier.CONTROLLED_WRITE.value
    old_amb = space.ambient_access_tier or SpaceAmbientAccessTier.INHERIT.value
    def_tight = ACCESS_TIER_RANK.get(updates.get("default_access_tier", old_def), 0) < ACCESS_TIER_RANK.get(old_def, 0)
    amb_tight = _AMBIENT_TIER_RANK.get(updates.get("ambient_access_tier", old_amb), 0) < _AMBIENT_TIER_RANK.get(old_amb, 0)
    res = await db.execute(update(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0,
        CollabSpace.version == expected_version).values(**updates).execution_options(synchronize_session=False))
    if res.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    cancelled = False
    if def_tight:
        inherit_aids = list((await db.scalars(select(CollabSpaceAgent.agent_id).where(CollabSpaceAgent.space_id == space_id,
            CollabSpaceAgent.access_tier == SpaceAgentAccessTier.INHERIT.value,
            CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0))).all())
        cancelled = await _cancel_active_runs(db, space_id, agent_ids_filter=inherit_aids,
            include_assistant=((space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value) == SpaceAgentAccessTier.INHERIT.value)) or cancelled
    if amb_tight:
        cancelled = await _cancel_active_runs(db, space_id, ambient_only=True) or cancelled
    if changes.get("archived") is True and not space.archived:
        await notify_space_lifecycle(db, tenant_id=int(space.tenant_id), space_id=space.id, event="archived")
    queue_space_event(db, space_id, "member.updated", payload={"action": "space_updated"})
    await db.commit()
    await db.refresh(space)
    if cancelled:
        await drain_run_notifications(db)
    await drain_space_events(db)
    return (await _serialize_spaces_batch(db, [(space, member)]))[0]


async def delete_space(db: AsyncSession, space_id: str, actor_id: int, *, expected_version: int,
    artifact_settings: ArtifactStorageSettings | None = None) -> None:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_owner(member)
    if space.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    await _cancel_active_runs(db, space_id)
    if await db.scalar(select(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0).with_for_update()) is None:
        await db.rollback()
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    now = shanghai_now(naive=True)
    res = await db.execute(update(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0,
        CollabSpace.version == expected_version).values(is_deleted=1, version=CollabSpace.version + 1,
        update_time=now).execution_options(synchronize_session=False))
    if res.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    await db.execute(update(AgentConfig).where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0).values(is_deleted=1,
        update_time=now).execution_options(synchronize_session=False))
    art_ids = list((await db.scalars(select(CollabFile.artifact_id).where(CollabFile.space_id == space_id, CollabFile.removed_at.is_(None),
        CollabFile.is_deleted == 0))).all())
    if art_ids:
        await db.execute(update(CollabFile).where(CollabFile.space_id == space_id, CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0).values(is_deleted=1, is_latest=False, removed_at=now,
            removed_by_user_id=actor_id).execution_options(synchronize_session=False))
        await db.flush()
        still = set((await db.scalars(select(CollabFile.artifact_id).join(CollabSpace,
            CollabSpace.id == CollabFile.space_id).where(CollabFile.artifact_id.in_(art_ids), CollabFile.space_id != space_id, CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0, CollabSpace.is_deleted == 0))).all())
        await release_artifacts_retention(db, None, art_ids, still_retained_ids=still, settings=artifact_settings)
    audit(db, "space.deleted", actor_id=actor_id, target_id=None, subject=space.id)
    await notify_space_lifecycle(db, tenant_id=int(space.tenant_id), space_id=space.id, event="deleted")
    queue_space_event(db, space_id, "space.deleted", payload={"space_id": space_id})
    await db.commit()
    await drain_run_notifications(db)
    await drain_space_events(db)


async def mark_space_read(db: AsyncSession, space_id: str, actor_id: int, last_read_seq: int) -> SpaceReadOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    target = min(max(0, int(last_read_seq)), int(space.last_seq or 0))
    upd = await db.scalar(
        update(CollabSpaceMember).where(CollabSpaceMember.id == member.id)
        .values(last_read_seq=case((CollabSpaceMember.last_read_seq < target, target), else_=CollabSpaceMember.last_read_seq),
            update_time=shanghai_now(naive=True))
        .returning(CollabSpaceMember.last_read_seq).execution_options(synchronize_session=False)
    )
    await db.commit()
    return SpaceReadOut(space_id=space.id, last_read_seq=int(upd if upd is not None else member.last_read_seq or 0))


async def list_space_members(db: AsyncSession, space_id: str, actor_id: int) -> list[SpaceMemberOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    rows = (await db.execute(select(CollabSpaceMember, Admin).join(Admin, Admin.id == CollabSpaceMember.user_id).where(CollabSpaceMember.space_id == space_id,
        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0).order_by(CollabSpaceMember.joined_at.asc(),
        CollabSpaceMember.id.asc()))).all()
    return [SpaceMemberOut(user_id=u.id, username=u.username or f"user_{u.id}", nickname=u.nickname, role=SpaceMemberRole(m.role),
        last_read_seq=int(m.last_read_seq or 0), joined_at=m.joined_at) for m, u in rows]


async def add_space_members(db: AsyncSession, space_id: str, actor_id: int, body: SpaceMemberAddIn) -> list[SpaceMemberOut]:
    space, actor_m = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_m)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法邀请新成员")
    await _validate_active_tenant_users(db, body.user_ids)
    existing = {m.user_id: m
        for m in (await db.scalars(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id,
        CollabSpaceMember.user_id.in_(body.user_ids)))).all()}
    now = shanghai_now(naive=True)
    for uid in body.user_ids:
        if (row := existing.get(uid)) is not None:
            if row.removed_at is not None or row.is_deleted != 0:
                row.removed_at, row.is_deleted, row.role, row.invited_by_user_id, row.joined_at = None, 0, body.role, actor_id, now
        else:
            db.add(CollabSpaceMember(space_id=space_id, user_id=uid, role=body.role, invited_by_user_id=actor_id, last_read_seq=0, last_mention_seq=0,
                joined_at=now, is_deleted=0, status=1))
    queue_space_event(db, space_id, "member.updated", payload={"action": "members_added", "user_ids": body.user_ids})
    await db.commit()
    await drain_space_events(db)
    return await list_space_members(db, space_id, actor_id)


async def update_space_member_role(db: AsyncSession, space_id: str, target_user_id: int, actor_id: int, body: SpaceMemberUpdateIn) -> SpaceMemberOut:
    space = await db.scalar(select(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0).with_for_update())
    if space is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    actor_m = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == actor_id,
        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0))
    if actor_m is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    require_space_owner(actor_m)
    target = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == target_user_id,
        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0).with_for_update())
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标成员不在协作空间内")
    if body.role == SpaceMemberRole.OWNER:
        if target.user_id != actor_id:
            actor_m.role = SpaceMemberRole.ADMIN.value
            await db.flush()
            target.role, space.owner_id = SpaceMemberRole.OWNER.value, target_user_id
    else:
        if target.user_id == actor_id:
            raise CustomException(status_code=409, custom_code=10005, detail="群主不能直接降级自己，请先转让群主")
        target.role = body.role.value
    queue_space_event(db, space_id, "member.updated", payload={"action": "role_updated", "user_id": target_user_id, "role": body.role.value})
    await db.commit()
    await drain_space_events(db)
    user = await db.get(Admin, target_user_id)
    assert user is not None
    return SpaceMemberOut(user_id=user.id, username=user.username or f"user_{user.id}", nickname=user.nickname, role=SpaceMemberRole(target.role),
        last_read_seq=int(target.last_read_seq or 0), joined_at=target.joined_at)


async def remove_space_member(db: AsyncSession, space_id: str, target_user_id: int, actor_id: int) -> None:
    _sp, actor_m = await get_active_space_and_member(db, space_id, actor_id)
    target = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == target_user_id,
        CollabSpaceMember.removed_at.is_(None), CollabSpaceMember.is_deleted == 0).with_for_update())
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标成员不在协作空间内")
    if target.role == SpaceMemberRole.OWNER.value:
        raise CustomException(status_code=409, custom_code=10005, detail="不能移出空间群主，请先转让群主或解散空间")
    if target_user_id != actor_id:
        require_space_admin(actor_m)
        if target.role == SpaceMemberRole.ADMIN.value and actor_m.role != SpaceMemberRole.OWNER.value:
            raise CustomException(status_code=403, custom_code=10003, detail="仅群主可移出空间管理员")
    now = shanghai_now(naive=True)
    target.removed_at = now
    delegated = list((await db.scalars(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id,
        CollabSpaceAgent.delegated_by_user_id == target_user_id, CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0))).all())
    affected = [i.agent_id for i in delegated]
    for i in delegated:
        i.enabled = False
    if affected:
        await pause_space_automations_by_agents(db, space_id, affected)
    await _cancel_active_runs(db, space_id, user_id_filter=target_user_id)
    if affected:
        seq = await allocate_space_seq(db, space_id, 1)
        preview = f"凭据授权人已离开空间，已自动停用 {len(affected)} 个群共用智能体，请管理员重新授权后启用。"
        db.add(CollabMessage(id=str(uuid4()), space_id=space_id, seq=seq, sender_type=SpaceSenderType.SYSTEM.value, content=preview, mentions=[],
            artifact_ids=[], payload={"kind": "delegation_revoked", "affected_agent_ids": affected}, is_deleted=0, status=1))
        await update_space_last_message_metadata(db, space_id, seq=seq, preview=preview, message_at=now)
        queue_space_event(db, space_id, "message.created", seq=seq)
    queue_space_event(db, space_id, "member.updated", payload={"action": "member_removed", "user_id": target_user_id, "affected_agent_ids": affected})
    await db.commit()
    await drain_run_notifications(db)
    await drain_space_events(db)


async def list_space_agents(db: AsyncSession, space_id: str, actor_id: int) -> list[SpaceAgentOut]:
    """只读返回空间内置群助手与入驻专职智能体（无 write-on-GET 副作用）。"""
    space, _m = await get_active_space_and_member(db, space_id, actor_id)
    assistant_ag = await _find_space_assistant(db, space_id)
    rows = (
        await db.execute(
            select(CollabSpaceAgent, AgentConfig).join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
            .where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0, AgentConfig.is_deleted == 0,
                AgentConfig.is_system_default.is_(False), AgentConfig.space_id.is_(None))
            .order_by(CollabSpaceAgent.id.asc())
        )
    ).all()
    active_mids = set((await db.scalars(select(CollabSpaceMember.user_id).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.removed_at.is_(None),
        CollabSpaceMember.is_deleted == 0))).all())
    del_ids = sorted({*(i.delegated_by_user_id for i, _a in rows),
        *([space.assistant_delegated_by_user_id] if space.assistant_delegated_by_user_id is not None else [])})
    delegators: dict[int, Admin] = {}
    del_names: dict[int, str] = {}
    if del_ids:
        for u in (await db.scalars(select(Admin).where(Admin.id.in_(del_ids)))).all():
            delegators[u.id] = u
            del_names[u.id] = (u.nickname or u.username or f"用户#{u.id}").strip()
    all_aids = [*([assistant_ag.id] if assistant_ag else []), *(a.id for _i, a in rows)]
    skills_by = await batch_agent_skill_bindings(db, all_aids) if all_aids else {}
    mcps_by = await batch_agent_mcp_connection_outputs(db, all_aids) if all_aids else {}
    latest_sid: dict[int | None, str] = {}
    for s in await list_space_topic_sessions(db, space_id, include_archived=False, limit=100):
        latest_sid.setdefault(s.agent_id, s.id)
    asst_h = (
        await evaluate_space_agent_health(
            db, space_id, None, space=space, assistant_agent=assistant_ag,
            active_member_ids=active_mids, delegators_by_id=delegators, check_assistant_health=True,
        )
        if assistant_ag is not None
        else SpaceAgentHealth(True)
    )
    asst_tier = SpaceAgentAccessTier(space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value)
    asst_pol = SpaceApprovalPolicy(space.assistant_approval_policy) if space.assistant_approval_policy is not None else SpaceApprovalPolicy.INHERIT
    out = [
        SpaceAgentOut(
            agent_id=None, name=SPACE_ASSISTANT_NAME, description=(assistant_ag.description if assistant_ag else None) or SPACE_ASSISTANT_DESCRIPTION,
            icon=SPACE_ASSISTANT_ICON, is_space_assistant=True, added_by_user_id=space.owner_id,
            delegated_by_user_id=space.assistant_delegated_by_user_id,
            delegated_by_name=del_names.get(space.assistant_delegated_by_user_id) if space.assistant_delegated_by_user_id is not None else None,
            access_tier=asst_tier, effective_access_tier=SpaceAgentAccessTier(resolve_space_access_tier(asst_tier.value,
                space_default_tier=space.default_access_tier)),
            approval_policy=asst_pol, effective_approval_policy=SpaceApprovalPolicy(resolve_space_approval_policy(space.assistant_approval_policy,
                space_default_policy=space.default_approval_policy)),
            workspace_mode="isolated", enabled=True, credential_healthy=asst_h.healthy, credential_notice=asst_h.notice,
            skill_count=len(skills_by.get(assistant_ag.id, ())) if assistant_ag else 0,
            mcp_connection_count=len(mcps_by.get(assistant_ag.id, ())) if assistant_ag else 0,
            latest_session_id=latest_sid.get(None),
        )
    ]
    for item, agent in rows:
        h = await evaluate_space_agent_health(
            db, space_id, agent.id, space=space, space_agent=item, active_member_ids=active_mids,
            delegators_by_id=delegators, bindings_by_agent=mcps_by, check_bindings=True,
        )
        out.append(
            SpaceAgentOut(
                agent_id=agent.id, name=agent.name, description=agent.description, icon=agent.icon, is_space_assistant=False,
                added_by_user_id=item.added_by_user_id, delegated_by_user_id=item.delegated_by_user_id,
                delegated_by_name=del_names.get(item.delegated_by_user_id), access_tier=SpaceAgentAccessTier(item.access_tier),
                effective_access_tier=SpaceAgentAccessTier(resolve_space_access_tier(item.access_tier, space_default_tier=space.default_access_tier)),
                approval_policy=SpaceApprovalPolicy(item.approval_policy),
                effective_approval_policy=SpaceApprovalPolicy(resolve_space_approval_policy(item.approval_policy,
                    space_default_policy=space.default_approval_policy)),
                workspace_mode="readonly" if item.workspace_mode == "readonly" else "isolated",
                enabled=bool(item.enabled and agent.enabled), credential_healthy=h.healthy, credential_notice=h.notice,
                skill_count=len(skills_by.get(agent.id, ())), mcp_connection_count=len(mcps_by.get(agent.id, ())),
                latest_session_id=latest_sid.get(agent.id),
            )
        )
    return out


async def _serialize_space_assistant_config(
    db: AsyncSession, space: CollabSpace, member: CollabSpaceMember, assistant_agent: AgentConfig | None
) -> SpaceAssistantConfigOut:
    active_mids = set((await db.scalars(select(CollabSpaceMember.user_id).where(CollabSpaceMember.space_id == space.id, CollabSpaceMember.removed_at.is_(None),
        CollabSpaceMember.is_deleted == 0))).all())
    delegators: dict[int, Admin] = {}
    del_name: str | None = None
    if space.assistant_delegated_by_user_id is not None and (u := await db.get(Admin, space.assistant_delegated_by_user_id)) is not None:
        delegators[u.id] = u
        del_name = (u.nickname or u.username or f"用户#{u.id}").strip()
    h = (
        await evaluate_space_agent_health(db, space.id, None, space=space, assistant_agent=assistant_agent, active_member_ids=active_mids,
            delegators_by_id=delegators, check_assistant_health=True)
        if assistant_agent is not None
        else SpaceAgentHealth(True)
    )
    skill_ids = await agent_skill_ids(db, assistant_agent.id) if assistant_agent else []
    raw_mcps = await agent_mcp_connection_output(db, assistant_agent.id) if assistant_agent else []
    tier = space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value
    return SpaceAssistantConfigOut(
        space_id=space.id, agent_id=assistant_agent.id if assistant_agent else 1, name=SPACE_ASSISTANT_NAME,
        description=(assistant_agent.description if assistant_agent else None) or SPACE_ASSISTANT_DESCRIPTION,
        icon=SPACE_ASSISTANT_ICON, system_prompt=(assistant_agent.system_prompt if assistant_agent else None) or SPACE_ASSISTANT_SYSTEM_PROMPT,
        default_model_id=assistant_agent.default_model_id if assistant_agent else None,
        thinking_mode=ModelThinkingMode((assistant_agent.thinking_mode if assistant_agent else None) or ModelThinkingMode.AUTO.value),
        access_tier=SpaceAgentAccessTier(tier),
        effective_access_tier=SpaceAgentAccessTier(resolve_space_access_tier(tier, space_default_tier=space.default_access_tier)),
        approval_policy=SpaceApprovalPolicy(resolve_space_approval_policy(space.assistant_approval_policy, space_default_policy=space.default_approval_policy)),
        explicit_approval_policy=SpaceApprovalPolicy(space.assistant_approval_policy) if space.assistant_approval_policy is not None else None,
        delegated_by_user_id=space.assistant_delegated_by_user_id, delegated_by_name=del_name,
        credential_healthy=h.healthy, credential_notice=h.notice, skill_ids=skill_ids,
        mcp_connections=[AgentMcpConnectionIn.model_validate(i) for i in raw_mcps],
        can_edit=member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value),
        version=int(assistant_agent.version or 1) if assistant_agent else 1,
    )


async def get_space_assistant_config(db: AsyncSession, space_id: str, actor_id: int) -> SpaceAssistantConfigOut:
    """只读查看群助手配置（无 write-on-GET 副作用）。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    return await _serialize_space_assistant_config(db, space, member, await _find_space_assistant(db, space_id))


async def update_space_assistant_config(
    db: AsyncSession, space_id: str, actor_id: int, body: SpaceAssistantUpdateIn, *, expected_version: int | None = None
) -> SpaceAssistantConfigOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(member)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法修改群助手配置")
    assistant_ag = await ensure_space_assistant_agent(db, space)
    if expected_version is not None and int(assistant_ag.version or 1) != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="群助手配置版本已变化，请刷新后重试")
    changes = body.model_dump(exclude_unset=True)
    if "skill_ids" in body.model_fields_set and body.skill_ids is None:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为 null，请使用空列表清除")
    if "mcp_connections" in body.model_fields_set and body.mcp_connections is None:
        raise CustomException(status_code=400, custom_code=10005, detail="MCP 连接列表不能为 null，请使用空列表清除")
    target_skills = list(body.skill_ids) if body.skill_ids is not None else await agent_skill_ids(db, assistant_ag.id)
    target_mcps = [i.model_dump() for i in body.mcp_connections] if body.mcp_connections is not None else await agent_mcp_connection_output(db, assistant_ag.id)
    reauth = "skill_ids" in changes or "mcp_connections" in changes or space.assistant_delegated_by_user_id != actor_id
    val_skills = await validate_agent_skills(db, target_skills, actor_id, lock=False) if ("skill_ids" in changes or (reauth and target_skills)) else None
    val_mcps = await validate_agent_mcp_connections(db, target_mcps, actor_id) if ("mcp_connections" in changes or (reauth and target_mcps)) else None
    next_mid = changes.get("default_model_id", assistant_ag.default_model_id) if "default_model_id" in changes else assistant_ag.default_model_id
    next_think = ModelThinkingMode(changes["thinking_mode"]).value if changes.get("thinking_mode") is not None else (assistant_ag.thinking_mode
        or ModelThinkingMode.AUTO.value)
    if next_mid is not None and ("default_model_id" in changes or "thinking_mode" in changes):
        await require_available_text_model(db, next_mid, assistant_ag.max_output_tokens, next_think)
    eff_mid = next_mid if next_mid is not None else space.default_model_id
    if target_mcps and eff_mid is not None and (eff_m := await db.get(ModelCatalog,
        eff_mid)) is not None and ModelCapability.TOOLS not in effective_capabilities(eff_m):
        raise CustomException(status_code=409, custom_code=10005, detail="当前模型不支持工具调用，无法为群助手挂载 MCP 连接")
    now = shanghai_now(naive=True)
    ag_upd: dict[str, Any] = {"owner_id": actor_id, "builtin_capabilities": list(SPACE_ASSISTANT_BUILTIN_CAPABILITIES), "version": AgentConfig.version + 1,
        "update_time": now}
    if "description" in changes:
        ag_upd["description"] = (changes["description"] or "").strip() or SPACE_ASSISTANT_DESCRIPTION
    if "system_prompt" in changes:
        ag_upd["system_prompt"] = (changes["system_prompt"] or "").strip() or SPACE_ASSISTANT_SYSTEM_PROMPT
    if "default_model_id" in changes:
        ag_upd["default_model_id"] = next_mid
    if changes.get("thinking_mode") is not None:
        ag_upd["thinking_mode"] = next_think
    where = [AgentConfig.id == assistant_ag.id, AgentConfig.is_deleted == 0,
        *([AgentConfig.version == expected_version] if expected_version is not None else [])]
    if (await db.execute(update(AgentConfig).where(*where).values(**ag_upd).execution_options(synchronize_session=False))).rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="群助手配置版本已变化，请刷新后重试")
    if val_skills is not None:
        await replace_agent_skills(db, assistant_ag.id, val_skills)
    if val_mcps is not None:
        await replace_agent_mcp_connections(db, assistant_ag.id, val_mcps)
    old_eff = resolve_space_access_tier(space.assistant_access_tier, space_default_tier=space.default_access_tier)
    if changes.get("access_tier") is not None:
        space.assistant_access_tier = SpaceAgentAccessTier(changes["access_tier"]).value
    asst_tight = ACCESS_TIER_RANK.get(resolve_space_access_tier(space.assistant_access_tier, space_default_tier=space.default_access_tier),
        0) < ACCESS_TIER_RANK.get(old_eff, 0)
    if "approval_policy" in changes:
        raw_ap = changes["approval_policy"]
        space.assistant_approval_policy = None if (raw_ap is None
            or SpaceApprovalPolicy(raw_ap) == SpaceApprovalPolicy.INHERIT) else SpaceApprovalPolicy(raw_ap).value
    space.assistant_delegated_by_user_id = actor_id if (target_skills or target_mcps) else None
    space.update_time = now
    cancelled = await _cancel_active_runs(db, space_id, assistant_only=True) if asst_tight else False
    audit(db, "space.assistant.updated", actor_id=actor_id, target_id=assistant_ag.id, subject=space.id)
    queue_space_event(db, space_id, "member.updated", payload={"action": "assistant_updated"})
    await db.commit()
    await db.refresh(space)
    await db.refresh(assistant_ag)
    if cancelled:
        await drain_run_notifications(db)
    await drain_space_events(db)
    return await _serialize_space_assistant_config(db, space, member, assistant_ag)


async def add_space_agent(db: AsyncSession, space_id: str, actor_id: int, body: SpaceAgentAttachIn) -> SpaceAgentOut:
    space, actor_m = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_m)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法拉入智能体")
    await _validate_agent_for_space(db, actor_id, agent_id=body.agent_id, space_id=space_id)
    existing = await db.scalar(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == body.agent_id))
    policy_val = (body.approval_policy or SpaceApprovalPolicy.INHERIT).value
    if existing is not None:
        if existing.removed_at is None and existing.is_deleted == 0:
            raise CustomException(status_code=409, custom_code=10005, detail="该智能体已在协作空间中")
        existing.removed_at, existing.is_deleted, existing.added_by_user_id, existing.delegated_by_user_id = None, 0, actor_id, actor_id
        existing.access_tier, existing.approval_policy = body.access_tier.value, policy_val
        existing.workspace_mode, existing.enabled = body.workspace_mode, True
    else:
        db.add(CollabSpaceAgent(space_id=space_id, agent_id=body.agent_id, added_by_user_id=actor_id, delegated_by_user_id=actor_id,
            access_tier=body.access_tier.value, approval_policy=policy_val, workspace_mode=body.workspace_mode, enabled=True, is_deleted=0, status=1))
    queue_space_event(db, space_id, "member.updated", payload={"action": "agent_added", "agent_id": body.agent_id})
    await db.commit()
    await drain_space_events(db)
    return next(i for i in await list_space_agents(db, space_id, actor_id) if i.agent_id == body.agent_id)


async def _require_space_agent(db: AsyncSession, space_id: str, agent_id: int) -> CollabSpaceAgent:
    row = await db.scalar(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == agent_id,
        CollabSpaceAgent.removed_at.is_(None), CollabSpaceAgent.is_deleted == 0))
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")
    return row


async def update_space_agent(db: AsyncSession, space_id: str, agent_id: int, actor_id: int, body: SpaceAgentUpdateIn) -> SpaceAgentOut:
    space, actor_m = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_m)
    row = await _require_space_agent(db, space_id, agent_id)
    if body.enabled is True and not row.enabled:
        await _validate_agent_for_space(db, actor_id, agent_id=agent_id, space_id=space_id)
        row.delegated_by_user_id = actor_id
    old_eff = resolve_space_access_tier(row.access_tier, space_default_tier=space.default_access_tier)
    if body.access_tier is not None:
        row.access_tier = body.access_tier.value
    tier_tight = ACCESS_TIER_RANK.get(resolve_space_access_tier(row.access_tier, space_default_tier=space.default_access_tier),
        0) < ACCESS_TIER_RANK.get(old_eff, 0)
    if body.approval_policy is not None:
        row.approval_policy = body.approval_policy.value
    if body.workspace_mode is not None:
        row.workspace_mode = body.workspace_mode
    disabling = body.enabled is False and row.enabled
    if body.enabled is not None:
        row.enabled = body.enabled
    if disabling:
        await pause_space_automations_by_agents(db, space_id, [agent_id])
    cancelled = await _cancel_active_runs(db, space_id, agent_id=agent_id) if (disabling or tier_tight) else False
    queue_space_event(db, space_id, "member.updated", payload={"action": "agent_updated", "agent_id": agent_id})
    await db.commit()
    if cancelled:
        await drain_run_notifications(db)
    await drain_space_events(db)
    return next(i for i in await list_space_agents(db, space_id, actor_id) if i.agent_id == agent_id)


async def remove_space_agent(db: AsyncSession, space_id: str, agent_id: int, actor_id: int) -> None:
    _sp, actor_m = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_m)
    row = await _require_space_agent(db, space_id, agent_id)
    row.removed_at, row.enabled = shanghai_now(naive=True), False
    await pause_space_automations_by_agents(db, space_id, [agent_id])
    await _cancel_active_runs(db, space_id, agent_id=agent_id)
    queue_space_event(db, space_id, "member.updated", payload={"action": "agent_removed", "agent_id": agent_id})
    await db.commit()
    await drain_run_notifications(db)
    await drain_space_events(db)


async def list_space_sessions(
    db: AsyncSession, space_id: str, actor_id: int, *, agent_id: int | None = None,
    include_archived: bool = False, include_automations: bool = False, limit: int = 50,
) -> list[SpaceSessionOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    summaries = await list_space_topic_sessions(
        db, space_id, agent_id=None if agent_id == 0 else agent_id, filter_by_agent=(agent_id is not None),
        include_archived=include_archived, include_automations=include_automations, limit=limit,
    )
    if not summaries:
        return []
    aids = sorted({s.agent_id for s in summaries if s.agent_id is not None})
    agent_names = {int(a): n for a, n in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(aids)))).all()} if aids else {}
    run_c = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(AgentRun.session_id, func.count(AgentRun.id))
                .where(AgentRun.space_id == space_id, AgentRun.session_id.in_([s.id for s in summaries]), AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES))
                .group_by(AgentRun.session_id)
            )
        ).all()
        if sid is not None
    }
    return [
        SpaceSessionOut(
            id=s.id, space_id=s.space_id, agent_id=s.agent_id,
            agent_name=SPACE_ASSISTANT_NAME if s.agent_id is None else agent_names.get(s.agent_id, f"智能体#{s.agent_id}"),
            is_space_assistant=(s.agent_id is None), thread_id=s.thread_id, title=s.title, archived=s.archived,
            automation_id=s.automation_id, active_run_count=run_c.get(s.id, 0), version=s.version, created_at=s.created_at, updated_at=s.updated_at,
        )
        for s in summaries
    ]


async def reset_space_agent_thread(db: AsyncSession, space_id: str, agent_id: int, actor_id: int) -> SpaceAgentThreadResetOut:
    space, _m = await get_active_space_and_member(db, space_id, actor_id)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法重置智能体上下文")
    if agent_id == 0:
        eff_aid, target_name, default_mid = None, SPACE_ASSISTANT_NAME, space.default_model_id
    else:
        pair = (
            await db.execute(
                select(CollabSpaceAgent, AgentConfig).join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
                .where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == agent_id, CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0, AgentConfig.is_deleted == 0, AgentConfig.is_system_default.is_(False))
            )
        ).first()
        if pair is None:
            raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")
        eff_aid, target_name, default_mid = pair[1].id, pair[1].name, pair[1].default_model_id or space.default_model_id
    open_s = await list_space_topic_sessions(db, space_id, agent_id=eff_aid, filter_by_agent=True, include_archived=False, include_automations=False, limit=100)
    idle_ids: list[str] = []
    if open_s:
        open_ids = [s.id for s in open_s]
        busy = set((await db.scalars(select(AgentRun.session_id).where(AgentRun.space_id == space_id, AgentRun.session_id.in_(open_ids),
            AgentRun.state.not_in(TERMINAL_STATES), AgentRun.is_deleted == 0))).all())
        idle_ids = [sid for sid in open_ids if sid not in busy]
    archived_c = await archive_space_topic_sessions(db, space_id, session_ids=idle_ids) if idle_ids else 0
    new_s = await create_space_topic_session(db, space_id=space_id, creator_id=actor_id, agent_id=eff_aid, model_id=default_mid, title=f"{target_name} 新话题")
    seq = await allocate_space_seq(db, space_id, 1)
    content = f"已为 @{target_name} 开启全新群内话题会话（已归档 {archived_c} 个空闲旧话题）。"
    db.add(CollabMessage(id=str(uuid4()), space_id=space_id, seq=seq, sender_type=SpaceSenderType.SYSTEM.value, sender_agent_id=eff_aid, content=content,
        mentions=[], artifact_ids=[], session_id=new_s.id, thread_id=new_s.thread_id, payload={"kind": "agent_thread_reset", "agent_id": eff_aid,
        "new_session_id": new_s.id, "new_thread_id": new_s.thread_id,
        "archived_session_count": archived_c, "reset_by_user_id": actor_id}, is_deleted=0, status=1))
    await update_space_last_message_metadata(db, space_id, seq=seq, preview=content, message_at=shanghai_now(naive=True))
    queue_space_event(db, space_id, "message.created", seq=seq)
    queue_space_event(db, space_id, "session.updated", payload={"action": "agent_thread_reset", "agent_id": eff_aid, "new_session_id": new_s.id})
    await db.commit()
    await drain_space_events(db)
    return SpaceAgentThreadResetOut(agent_id=eff_aid, new_session_id=new_s.id, new_thread_id=new_s.thread_id, archived_session_count=archived_c, reset_seq=seq)
