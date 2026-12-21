# -*- coding: utf-8 -*-
"""协作空间生命周期、成员角色治理、单 Agent 细粒度权限、话题会话与退群级联撤权服务。"""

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
from app.core.enums.tool import ACCESS_TIER_RANK, BuiltinCapability, ToolApprovalMode
from app.core.registry import PluginRegistry
from app.core.security import is_active_tenant_member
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
from app.services.artifacts.store import release_artifacts_retention
from app.services.agents.service import (
    extract_published_agent_mcp_connections,
    has_layered_agent_access,
    is_agent_published,
    normalize_delegation_card,
    project_agent_for_consumer,
    require_available_text_model,
)
from app.services.auth.grants import resolve_principal_context
from app.services.auth.identity import audit
from app.services.automations.service import (
    count_failed_space_automations,
    pause_space_automations_by_agents,
)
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
from app.services.sessions.service import (
    archive_space_topic_sessions,
    create_space_topic_session,
    list_space_topic_sessions,
)
from app.services.skills.bindings import (
    agent_skill_ids,
    batch_agent_skill_bindings,
    inspect_space_assistant_skill_health,
    list_authorized_agent_skill_summaries,
    replace_agent_skills,
    validate_agent_skills,
)
from app.services.spaces.streaming import drain_space_events, queue_space_event


class SpaceLifecycleListener(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        *,
        tenant_id: int,
        space_id: str,
        event: Literal["archived", "deleted"],
    ) -> None: ...


_SPACE_LIFECYCLE_LISTENERS: PluginRegistry[str, SpaceLifecycleListener] = PluginRegistry(
    "spaces.service.lifecycle_listeners"
)


def register_space_lifecycle_listener(name: str, listener: SpaceLifecycleListener) -> None:
    """注册协作空间归档/删除生命周期监听器（供记忆域即时取消空间范围可见性）。"""
    _SPACE_LIFECYCLE_LISTENERS.register(name, listener)


def unregister_space_lifecycle_listener(name: str) -> None:
    """注销协作空间生命周期监听器。"""
    _SPACE_LIFECYCLE_LISTENERS.unregister(name)


async def notify_space_lifecycle(
    db: AsyncSession,
    *,
    tenant_id: int,
    space_id: str,
    event: Literal["archived", "deleted"],
) -> None:
    for listener in tuple(_SPACE_LIFECYCLE_LISTENERS.values()):
        await listener(
            db,
            tenant_id=tenant_id,
            space_id=space_id,
            event=event,
        )

SPACE_ASSISTANT_NAME = "群助手"
SPACE_ASSISTANT_DESCRIPTION = "协作空间内置群助手（负责群内对话、知识检索、文件处理、多话题并行编排与自动任务管理）"
SPACE_ASSISTANT_ICON = "bot"
SPACE_ASSISTANT_BUILTIN_CAPABILITIES: tuple[str, ...] = (
    BuiltinCapability.CODE_EXECUTION.value,
    BuiltinCapability.SUBAGENT_DELEGATION.value,
)
SPACE_ASSISTANT_SYSTEM_PROMPT = (
    "你是当前协作空间面向全体成员的「群助手」（空间任务协调与通用执行智能体），所有回复与产出的文件均对全群透明共享。\n"
    "## 职责与双模编排准则\n"
    "1. 能直答不空转委派：常规答疑、讨论归纳、`/input` 共享群文件分析、文档撰写以及本群任务队列查询/修改/取消，由你直接闭环完成；"
    "当自身执行包含 3 步及以上操作时，先调用 `write_plan` 建立任务清单并实时更新进度。\n"
    "2. 幕后子代理委派（`delegate_to_agent` / `await_subagents`，Map-Reduce 汇总模式）："
    "当需求需要多专职综合研判、多文件/多维度并行深挖并由你整合输出**唯一汇总终稿**（不在群公共时间线刷屏）时，"
    "优先调用 `delegate_to_agent` 并发派生幕后专职或临时子代理执行，再汇总输出完整结论；子代理产出的正式交付物会自动归档进群文件库并随你的终稿一并交付。\n"
    "3. 台前工作区话题派单（`dispatch_workspace_task`，独立话题互动模式）："
    "当需要把独立长线议题交给某专职智能体（见空间共享黑板名册），让其以自身身份在群公共时间线直接发言并与群成员持续多轮互动时，"
    "调用 `dispatch_workspace_task` 异步派发（续接既有话题传 `session_id`，开启全新并行话题留空并填写 `topic_title`）。"
    "派发前务必自行提炼上下文，写出自包含任务简报（含目标、背景/群文件名、交付要求），派发后向群成员说明已启动的异步任务，严禁编造尚未产出的结果。\n"
    "4. 空间队列与自动化治理：使用 `list_workspace_tasks`、`update_queued_workspace_task`、`cancel_workspace_task` 查看或治理空间在途与排队任务；"
    "使用自动化工具管理本空间的定时或 Webhook 群级自动任务。"
)
_UNREAD_COUNT_CAP = 100


async def load_runnable_space_specialists(
    db: AsyncSession,
    space_id: str,
    *,
    agent_ids: Sequence[int] | None = None,
) -> list[tuple[CollabSpaceAgent, AgentConfig]]:
    """单一真相源：查询协作空间内当前有效、已启用且凭据授权人仍在群且账号有效的可运行专职智能体。"""
    conditions = [
        CollabSpaceAgent.space_id == space_id,
        CollabSpaceAgent.removed_at.is_(None),
        CollabSpaceAgent.enabled.is_(True),
        CollabSpaceAgent.is_deleted == 0,
        AgentConfig.is_deleted == 0,
        AgentConfig.enabled.is_(True),
        AgentConfig.is_system_default.is_(False),
        AgentConfig.space_id.is_(None),
        CollabSpaceMember.removed_at.is_(None),
        CollabSpaceMember.is_deleted == 0,
        Admin.is_deleted == 0,
        Admin.status == 1,
    ]
    if agent_ids is not None:
        ids = list(agent_ids)
        if not ids:
            return []
        conditions.append(CollabSpaceAgent.agent_id.in_(ids))
    rows = (
        await db.execute(
            select(CollabSpaceAgent, AgentConfig)
            .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
            .join(
                CollabSpaceMember,
                and_(
                    CollabSpaceMember.space_id == CollabSpaceAgent.space_id,
                    CollabSpaceMember.user_id == CollabSpaceAgent.delegated_by_user_id,
                ),
            )
            .join(Admin, Admin.id == CollabSpaceAgent.delegated_by_user_id)
            .where(*conditions)
            .order_by(AgentConfig.name.asc(), AgentConfig.id.asc())
        )
    ).all()
    result: list[tuple[CollabSpaceAgent, AgentConfig]] = []
    for sa, raw_ag in rows:
        if raw_ag.owner_id != int(sa.delegated_by_user_id):
            if not is_agent_published(raw_ag):
                continue
            projected = project_agent_for_consumer(raw_ag, is_owner=False)
            if not projected.enabled:
                continue
            result.append((sa, projected))
        else:
            result.append((sa, raw_ag))
    return result


async def get_runnable_space_specialist(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
) -> tuple[CollabSpaceAgent, AgentConfig] | None:
    """按 space_id 与 agent_id 查询单个可运行专职智能体，不存在或不可运行返回 None。"""
    rows = await load_runnable_space_specialists(db, space_id, agent_ids=(agent_id,))
    return rows[0] if rows else None


async def load_space_specialist_capability_summaries(
    db: AsyncSession,
    specialists: Sequence[tuple[CollabSpaceAgent, AgentConfig]],
    *,
    caller_actor_id: int | None = None,
    space_id: str | None = None,
    limit_per_agent: int = 16,
) -> tuple[dict[int, list[str]], dict[int, list[str]]]:
    """按各自凭据委托人分组，批量汇总空间入驻专职智能体的已授权 Skill 与 MCP 工具摘要。"""
    if not specialists:
        return {}, {}
    resolved_space_id = space_id or specialists[0][0].space_id
    by_delegator: dict[int, list[int]] = {}
    for sa, ag in specialists:
        by_delegator.setdefault(int(sa.delegated_by_user_id), []).append(ag.id)
    skill_summaries: dict[int, list[str]] = {}
    mcp_summaries: dict[int, list[str]] = {}
    for delegator_id, group_agent_ids in by_delegator.items():
        skill_summaries.update(
            await list_authorized_agent_skill_summaries(
                db,
                group_agent_ids,
                delegator_id,
                space_id=resolved_space_id,
                limit_per_agent=limit_per_agent,
            )
        )
        mcp_summaries.update(
            await list_authorized_agent_mcp_summaries(
                db,
                group_agent_ids,
                delegator_id,
                caller_actor_id=caller_actor_id,
                space_id=resolved_space_id,
                limit_per_agent=limit_per_agent,
            )
        )
    return skill_summaries, mcp_summaries


async def load_space_assistant_capability_summary(
    db: AsyncSession,
    space_row: CollabSpace | None,
    space_id: str,
    *,
    caller_actor_id: int | None = None,
    limit_per_agent: int = 8,
) -> tuple[AgentConfig | None, list[str], list[str]]:
    """查询群助手配置及其在当前委托人授权下的 Skill/MCP 摘要。"""
    assistant_ag = await db.scalar(
        select(AgentConfig).where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0).order_by(AgentConfig.id.asc()).limit(1)
    )
    if assistant_ag is None:
        return None, [], []
    summary_actor = (
        int(space_row.assistant_delegated_by_user_id)
        if (space_row is not None and space_row.assistant_delegated_by_user_id is not None)
        else int(assistant_ag.owner_id)
    )
    skills = (await list_authorized_agent_skill_summaries(db, [assistant_ag.id], summary_actor, limit_per_agent=limit_per_agent)).get(assistant_ag.id, [])
    mcps = (
        await list_authorized_agent_mcp_summaries(
            db,
            [assistant_ag.id],
            summary_actor,
            caller_actor_id=caller_actor_id,
            limit_per_agent=limit_per_agent,
        )
    ).get(assistant_ag.id, [])
    return assistant_ag, skills, mcps


class SpaceSpecialistIssueCode(StrEnum):
    """协作空间专职智能体不可运行的纯领域原因码（不含 HTTP 语义）。"""

    AGENT_DISABLED = "AGENT_DISABLED"
    LEADER_FORBIDDEN = "SPACE_AUTOMATION_LEADER_FORBIDDEN"
    AGENT_UNAVAILABLE = "SPACE_AGENT_UNAVAILABLE"
    DELEGATOR_MISSING = "SPACE_CREDENTIAL_DELEGATOR_MISSING"
    DELEGATOR_DISABLED = "SPACE_CREDENTIAL_DELEGATOR_DISABLED"


@dataclass(frozen=True, slots=True)
class SpaceSpecialistIssue:
    """协作空间专职智能体不可运行的纯领域诊断结果（唯一真相源）。"""

    code: SpaceSpecialistIssueCode
    detail: str


async def diagnose_space_specialist_unavailability(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
) -> SpaceSpecialistIssue:
    """按统一顺序诊断协作空间专职智能体不可运行的具体领域原因。"""
    ag = await db.get(AgentConfig, agent_id)
    if ag is None or ag.is_deleted != 0 or not ag.enabled or ag.space_id is not None:
        return SpaceSpecialistIssue(
            code=SpaceSpecialistIssueCode.AGENT_DISABLED,
            detail="目标智能体已被停用或删除",
        )
    if ag.is_system_default:
        return SpaceSpecialistIssue(
            code=SpaceSpecialistIssueCode.LEADER_FORBIDDEN,
            detail="协作空间不支持绑定个人默认 Leader Agent，请使用内置「群助手」或指定已入驻专职智能体",
        )
    sa = await db.scalar(
        select(CollabSpaceAgent).where(
            CollabSpaceAgent.space_id == space_id,
            CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None),
            CollabSpaceAgent.is_deleted == 0,
        )
    )
    if sa is None or not sa.enabled:
        return SpaceSpecialistIssue(
            code=SpaceSpecialistIssueCode.AGENT_UNAVAILABLE,
            detail=f"智能体 #{agent_id} 未入驻或已在当前空间停用",
        )
    delegator_member = await db.scalar(
        select(CollabSpaceMember.id).where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == sa.delegated_by_user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
    )
    if delegator_member is None:
        return SpaceSpecialistIssue(
            code=SpaceSpecialistIssueCode.DELEGATOR_MISSING,
            detail=f"智能体「{ag.name}」的凭据委托人已离开空间，请重新授权",
        )
    delegator = await db.get(Admin, sa.delegated_by_user_id)
    if delegator is None or delegator.is_deleted != 0 or delegator.status != 1:
        return SpaceSpecialistIssue(
            code=SpaceSpecialistIssueCode.DELEGATOR_DISABLED,
            detail=f"智能体「{ag.name}」的凭据委托人账号已停用，请重新授权",
        )
    return SpaceSpecialistIssue(
        code=SpaceSpecialistIssueCode.AGENT_UNAVAILABLE,
        detail="目标智能体当前不可在协作空间执行",
    )


async def require_runnable_space_specialist(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    *,
    not_found_status: int = 409,
) -> tuple[CollabSpaceAgent, AgentConfig]:
    """校验并返回协作空间可运行的入驻专职智能体，不可运行时在此唯一边界映射为 HTTP CustomException。"""
    runnable = await get_runnable_space_specialist(db, space_id, agent_id)
    if runnable is not None:
        return runnable
    issue = await diagnose_space_specialist_unavailability(db, space_id, agent_id)
    if issue.code in (SpaceSpecialistIssueCode.AGENT_DISABLED, SpaceSpecialistIssueCode.AGENT_UNAVAILABLE):
        status_code = not_found_status
        custom_code = 10002 if not_found_status == 404 else 10005
    else:
        status_code = 409
        custom_code = 10005
    raise CustomException(
        status_code=status_code,
        custom_code=custom_code,
        error_code=issue.code.value,
        detail=issue.detail,
    )


async def get_active_space_and_member(
    db: AsyncSession,
    space_id: str,
    user_id: int,
    *,
    for_update: bool = False,
) -> tuple[CollabSpace, CollabSpaceMember]:
    """校验空间存在且当前用户为有效成员，否则统一返回 404；for_update=True 时对成员行加行级排他锁。"""
    stmt = (
        select(CollabSpace, CollabSpaceMember)
        .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
        .where(
            CollabSpace.id == space_id,
            CollabSpace.is_deleted == 0,
            CollabSpaceMember.user_id == user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
        .limit(1)
    )
    if for_update:
        stmt = stmt.with_for_update(of=CollabSpaceMember)
    row = (await db.execute(stmt)).first()
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return row[0], row[1]


def require_space_admin(member: CollabSpaceMember) -> None:
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(status_code=403, custom_code=10003, detail="仅空间群主或管理员可执行该操作")


def require_space_owner(member: CollabSpaceMember) -> None:
    if member.role != SpaceMemberRole.OWNER.value:
        raise CustomException(status_code=403, custom_code=10003, detail="仅空间群主可执行该操作")


async def list_actor_space_summaries(
    db: AsyncSession,
    actor_id: int,
) -> list[tuple[str, str, str, bool]]:
    """窄查询辅助：列出当前用户活跃参与的未删除协作空间 (space_id, title, role, archived) 元组列表。"""
    rows = (
        await db.execute(
            select(CollabSpace.id, CollabSpace.title, CollabSpaceMember.role, CollabSpace.archived)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(
                CollabSpace.is_deleted == 0,
                CollabSpaceMember.user_id == actor_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .order_by(CollabSpace.last_message_at.desc(), CollabSpace.update_time.desc(), CollabSpace.id.desc())
        )
    ).all()
    return [(str(sid), str(title), str(role), bool(archived)) for sid, title, role, archived in rows]


async def allocate_space_seq(db: AsyncSession, space_id: str, count: int = 1) -> int:
    """在当前事务内原子递增并返回起始消息序号（兼容 PostgreSQL 与 SQLite）。"""
    if count < 1:
        raise ValueError("消息序号增量必须大于零")
    end_seq = await db.scalar(
        update(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        .values(last_seq=CollabSpace.last_seq + count, update_time=shanghai_now(naive=True))
        .returning(CollabSpace.last_seq)
        .execution_options(synchronize_session=False)
    )
    if end_seq is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return int(end_seq) - count + 1


async def update_space_last_message_metadata(
    db: AsyncSession,
    space_id: str,
    *,
    seq: int,
    preview: str | None,
    message_at: datetime | None = None,
) -> None:
    """单调更新空间最新有效消息冗余摘要字段，支撑 1 年运行规模下 O(1) 列表渲染。"""
    ts = message_at or shanghai_now(naive=True)
    trimmed = (preview or "").strip().replace("\n", " ")[:160] or None
    await db.execute(
        update(CollabSpace)
        .where(
            CollabSpace.id == space_id,
            CollabSpace.is_deleted == 0,
            CollabSpace.last_message_seq < seq,
        )
        .values(
            last_message_seq=seq,
            last_message_preview=trimmed,
            last_message_at=ts,
            update_time=ts,
        )
        .execution_options(synchronize_session=False)
    )


async def update_member_last_mention_seq(
    db: AsyncSession,
    space_id: str,
    user_ids: Sequence[int],
    seq: int,
) -> None:
    """单调推进被 @ 提及成员的 last_mention_seq，支撑 O(1) 未读提及红点判定。"""
    unique_ids = sorted({int(uid) for uid in user_ids if uid and uid > 0})
    if not unique_ids:
        return
    await db.execute(
        update(CollabSpaceMember)
        .where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id.in_(unique_ids),
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
        .values(
            last_mention_seq=case(
                (CollabSpaceMember.last_mention_seq < seq, seq),
                else_=CollabSpaceMember.last_mention_seq,
            )
        )
        .execution_options(synchronize_session=False)
    )


async def ensure_space_assistant_agent(db: AsyncSession, space: CollabSpace) -> AgentConfig:
    """幂等读取或懒初始化协作空间专属内置「群助手」配置实体（不在个人智能体列表暴露）。"""
    existing = await db.scalar(
        select(AgentConfig)
        .where(
            AgentConfig.space_id == space.id,
            AgentConfig.is_deleted == 0,
        )
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if existing is not None:
        caps = list(existing.builtin_capabilities or ())
        if BuiltinCapability.SUBAGENT_DELEGATION.value not in caps:
            caps.append(BuiltinCapability.SUBAGENT_DELEGATION.value)
            existing.builtin_capabilities = caps
            await db.flush()
        return existing

    try:
        async with db.begin_nested():
            agent = AgentConfig(
                tenant_id=space.tenant_id,
                owner_id=space.owner_id,
                space_id=space.id,
                name=SPACE_ASSISTANT_NAME,
                description=SPACE_ASSISTANT_DESCRIPTION,
                icon=SPACE_ASSISTANT_ICON,
                category="协作空间",
                tags=["群助手"],
                system_prompt=SPACE_ASSISTANT_SYSTEM_PROMPT,
                welcome_message=None,
                default_model_id=None,
                summary_model_id=None,
                fallback_model_ids=[],
                temperature=Decimal("0.70"),
                max_output_tokens=None,
                thinking_mode=ModelThinkingMode.AUTO.value,
                model_timeout_seconds=None,
                tool_timeout_seconds=60,
                enabled=True,
                is_system_default=False,
                builtin_capabilities=list(SPACE_ASSISTANT_BUILTIN_CAPABILITIES),
                delegation_card=normalize_delegation_card({"delegation_mode": AgentDelegationMode.DISABLED.value}),
                prompt_variables=[],
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(agent)
            await db.flush()
            return agent
    except IntegrityError:
        existing = await db.scalar(
            select(AgentConfig)
            .where(
                AgentConfig.space_id == space.id,
                AgentConfig.is_deleted == 0,
            )
            .order_by(AgentConfig.id.asc())
            .limit(1)
        )
        if existing is not None:
            caps = list(existing.builtin_capabilities or ())
            if BuiltinCapability.SUBAGENT_DELEGATION.value not in caps:
                caps.append(BuiltinCapability.SUBAGENT_DELEGATION.value)
                existing.builtin_capabilities = caps
                await db.flush()
            return existing
        raise


async def _inspect_space_assistant_credential_health(
    db: AsyncSession,
    space: CollabSpace,
    assistant_agent: AgentConfig,
    active_member_ids: set[int],
    delegators_by_id: dict[int, Admin],
) -> tuple[bool, str | None, bool]:
    """检查空间内置群助手的凭据授权健康态，返回 (credential_healthy, credential_notice, delegator_active)。"""
    delegator_id = space.assistant_delegated_by_user_id
    delegator = delegators_by_id.get(delegator_id) if delegator_id is not None else None
    delegator_active = bool(
        delegator_id is not None
        and delegator_id in active_member_ids
        and delegator is not None
        and delegator.is_deleted == 0
        and delegator.status == 1
    )
    mcp_notice = await inspect_space_assistant_mcp_health(
        db,
        assistant_agent.id,
        delegator_id,
        delegator_active=delegator_active,
        space_id=space.id,
        tenant_id=space.tenant_id,
    )
    if mcp_notice is not None:
        return False, mcp_notice, delegator_active
    skill_notice = await inspect_space_assistant_skill_health(
        db,
        assistant_agent.id,
        delegator_id,
        delegator_active=delegator_active,
        space_id=space.id,
        tenant_id=space.tenant_id,
    )
    if skill_notice is not None:
        return False, skill_notice, delegator_active
    return True, None, delegator_active


async def _validate_agent_for_space(
    db: AsyncSession,
    actor_id: int,
    *,
    agent_id: int,
    space_id: str | None = None,
) -> AgentConfig:
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or not agent.enabled or agent.space_id is not None:
        raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{agent_id} 不存在或已停用")
    if agent.is_system_default:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="个人默认 Leader Agent 不可拉入协作空间，协作空间已内置专属「群助手」",
        )
    ctx = await resolve_principal_context(
        db,
        tenant_id=agent.tenant_id if agent.tenant_id is not None else require_current_tenant_id(),
        user_id=actor_id,
        space_id=space_id,
    )
    can_pick = agent.owner_id == actor_id or (
        is_agent_published(agent) and await has_layered_agent_access(db, ctx, agent)
    )
    if not can_pick:
        raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{agent_id} 未授权且不属于当前用户")
    if agent.owner_id != actor_id:
        agent = project_agent_for_consumer(agent, is_owner=False)
        snap_bindings = extract_published_agent_mcp_connections(agent)
        bindings = snap_bindings if snap_bindings is not None else await agent_mcp_connection_output(db, agent.id)
    else:
        bindings = await agent_mcp_connection_output(db, agent.id)
    if bindings:
        await validate_agent_mcp_connections(db, bindings, actor_id, principal_ctx=ctx, space_id=space_id)
    return agent


async def _inspect_space_agent_credential_health(
    db: AsyncSession,
    item: CollabSpaceAgent,
    active_member_ids: set[int],
    delegators_by_id: dict[int, Admin],
    bindings_by_agent: dict[int, list[dict]],
) -> tuple[bool, str | None]:
    if not item.enabled:
        return False, "该智能体在当前空间已停用"
    delegator_id = item.delegated_by_user_id
    if delegator_id not in active_member_ids:
        return False, "凭据授权委托人已离开空间，请管理员重新启用并授权"
    delegator = delegators_by_id.get(delegator_id)
    if delegator is None or delegator.is_deleted != 0 or delegator.status != 1:
        return False, "凭据授权委托人账号已停用，请重新授权"
    bindings = bindings_by_agent.get(item.agent_id, [])
    if not bindings:
        return True, None
    try:
        await validate_agent_mcp_connections(db, bindings, delegator_id, space_id=item.space_id)
    except CustomException as exc:
        return False, str(exc.detail)
    return True, None


async def _serialize_spaces_batch(
    db: AsyncSession,
    pairs: Sequence[tuple[CollabSpace, CollabSpaceMember]],
) -> list[SpaceOut]:
    if not pairs:
        return []
    space_ids = [space.id for space, _m in pairs]

    member_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(CollabSpaceMember.space_id, func.count(CollabSpaceMember.id))
                .where(
                    CollabSpaceMember.space_id.in_(space_ids),
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
                .group_by(CollabSpaceMember.space_id)
            )
        ).all()
    }
    agent_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(CollabSpaceAgent.space_id, func.count(CollabSpaceAgent.id))
                .where(
                    CollabSpaceAgent.space_id.in_(space_ids),
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                )
                .group_by(CollabSpaceAgent.space_id)
            )
        ).all()
    }
    active_run_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(AgentRun.space_id, func.count(AgentRun.id))
                .where(
                    AgentRun.space_id.in_(space_ids),
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                    AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING)),
                )
                .group_by(AgentRun.space_id)
            )
        ).all()
    }
    pending_approval_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(AgentRun.space_id, func.count(RunInterrupt.id))
                .join(RunInterrupt, RunInterrupt.run_id == AgentRun.id)
                .where(
                    AgentRun.space_id.in_(space_ids),
                    AgentRun.is_deleted == 0,
                    RunInterrupt.state == InterruptState.PENDING,
                    RunInterrupt.kind != InterruptKind.DELEGATION,
                )
                .group_by(AgentRun.space_id)
            )
        ).all()
    }

    # 单次批量 SQL 聚合未读计数（按成员 last_read_seq 联结 CollabMessage，每空间上限 _UNREAD_COUNT_CAP）
    unread_by_space: dict[str, int] = {}
    unread_member_ids: list[int] = []
    for space, member in pairs:
        read_seq = int(member.last_read_seq or 0)
        latest_seq = int(space.last_message_seq or space.last_seq or 0)
        if latest_seq <= read_seq:
            unread_by_space[space.id] = 0
        else:
            unread_member_ids.append(member.id)
    if unread_member_ids:
        unread_rows = (
            await db.execute(
                select(CollabMessage.space_id, func.count(CollabMessage.id))
                .join(
                    CollabSpaceMember,
                    and_(
                        CollabSpaceMember.space_id == CollabMessage.space_id,
                        CollabSpaceMember.id.in_(unread_member_ids),
                    ),
                )
                .where(
                    CollabMessage.is_deleted == 0,
                    CollabMessage.seq > func.coalesce(CollabSpaceMember.last_read_seq, 0),
                )
                .group_by(CollabMessage.space_id)
            )
        ).all()
        for sid, cnt in unread_rows:
            unread_by_space[str(sid)] = min(int(cnt or 0), _UNREAD_COUNT_CAP)

    failed_automation_counts = await count_failed_space_automations(db, space_ids)
    out: list[SpaceOut] = []
    for space, member in pairs:
        read_seq = int(member.last_read_seq or 0)
        mention_seq = int(member.last_mention_seq or 0)
        out.append(
            SpaceOut(
                id=space.id,
                owner_id=space.owner_id,
                title=space.title,
                context_prompt=space.context_prompt,
                default_model_id=space.default_model_id,
                default_approval_policy=SpaceApprovalPolicy(space.default_approval_policy),
                default_access_tier=SpaceAgentAccessTier(space.default_access_tier or SpaceAgentAccessTier.CONTROLLED_WRITE.value),
                ambient_access_tier=SpaceAmbientAccessTier(space.ambient_access_tier or SpaceAmbientAccessTier.INHERIT.value),
                automation_manage_policy=SpaceAutomationManagePolicy(space.automation_manage_policy),
                auto_respond_mode=SpaceAutoRespondMode(space.auto_respond_mode or SpaceAutoRespondMode.SMART_ASSIST.value),
                router_prompt=space.router_prompt or "",
                router_model_id=space.router_model_id,
                router_thinking_mode=ModelThinkingMode(space.router_thinking_mode or ModelThinkingMode.DISABLED.value),
                last_seq=int(space.last_seq or 0),
                archived=bool(space.archived),
                version=int(space.version),
                current_user_role=SpaceMemberRole(member.role),
                unread_count=unread_by_space.get(space.id, 0),
                has_mention_me=mention_seq > read_seq,
                pending_approval_count=pending_approval_counts.get(space.id, 0),
                active_run_count=active_run_counts.get(space.id, 0),
                failed_automation_count=failed_automation_counts.get(space.id, 0),
                member_count=member_counts.get(space.id, 1),
                agent_count=agent_counts.get(space.id, 0) + 1,
                last_message_preview=space.last_message_preview,
                last_message_at=space.last_message_at,
                created_at=space.create_time,
                updated_at=space.update_time,
            )
        )
    return out


async def create_space(
    db: AsyncSession,
    actor: Admin,
    body: SpaceCreateIn,
    *,
    redis_enabled: bool = False,
) -> SpaceOut:
    """一步创建协作空间、初始成员与入驻智能体（含共享凭据预检）。"""
    if body.default_model_id is not None:
        await require_available_text_model(db, body.default_model_id, None)
    if body.router_model_id is not None:
        await require_available_text_model(db, body.router_model_id, None)

    member_ids = [uid for uid in body.member_user_ids if uid != actor.id]
    if member_ids:
        current_tid = require_current_tenant_id()
        existing_users = set((await db.scalars(select(Admin.id).where(Admin.id.in_(member_ids), Admin.is_deleted == 0, Admin.status == 1))).all())
        missing = [uid for uid in member_ids if uid not in existing_users]
        if missing:
            raise CustomException(status_code=404, custom_code=10002, detail=f"邀请的用户不存在或已停用：{missing}")
        non_members = [uid for uid in member_ids if not await is_active_tenant_member(db, current_tid, uid)]
        if non_members:
            raise CustomException(status_code=404, custom_code=10002, detail=f"邀请的用户不属于当前租户或已停用：{non_members}")

    for spec in body.agents:
        await _validate_agent_for_space(db, actor.id, agent_id=spec.agent_id)

    now = shanghai_now(naive=True)
    space = CollabSpace(
        id=str(uuid4()),
        owner_id=actor.id,
        title=body.title,
        context_prompt=body.context_prompt,
        default_model_id=body.default_model_id,
        default_approval_policy=body.default_approval_policy.value,
        default_access_tier=body.default_access_tier.value,
        ambient_access_tier=body.ambient_access_tier.value,
        assistant_access_tier=SpaceAgentAccessTier.INHERIT.value,
        automation_manage_policy=body.automation_manage_policy.value,
        auto_respond_mode=body.auto_respond_mode.value,
        router_prompt=body.router_prompt,
        router_model_id=body.router_model_id,
        router_thinking_mode=body.router_thinking_mode.value,
        last_seq=0,
        last_message_seq=0,
        archived=False,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(space)
    await db.flush()
    await ensure_space_assistant_agent(db, space)
    owner_member = CollabSpaceMember(
        space_id=space.id,
        user_id=actor.id,
        role=SpaceMemberRole.OWNER.value,
        invited_by_user_id=actor.id,
        last_read_seq=0,
        last_mention_seq=0,
        joined_at=now,
        is_deleted=0,
        status=1,
    )
    db.add(owner_member)
    for uid in member_ids:
        db.add(
            CollabSpaceMember(
                space_id=space.id,
                user_id=uid,
                role=SpaceMemberRole.MEMBER.value,
                invited_by_user_id=actor.id,
                last_read_seq=0,
                last_mention_seq=0,
                joined_at=now,
                is_deleted=0,
                status=1,
            )
        )
    for spec in body.agents:
        db.add(
            CollabSpaceAgent(
                space_id=space.id,
                agent_id=spec.agent_id,
                added_by_user_id=actor.id,
                delegated_by_user_id=actor.id,
                access_tier=spec.access_tier.value,
                approval_policy=(spec.approval_policy or SpaceApprovalPolicy.INHERIT).value,
                workspace_mode=spec.workspace_mode,
                enabled=True,
                is_deleted=0,
                status=1,
            )
        )
    audit(db, "space.created", actor_id=actor.id, target_id=None, subject=space.id)
    queue_space_event(db, space.id, "member.updated", payload={"action": "space_created"}, redis_enabled=redis_enabled)
    await db.commit()
    await db.refresh(space)
    await drain_space_events(db, redis_enabled=redis_enabled)
    return (await _serialize_spaces_batch(db, [(space, owner_member)]))[0]


async def list_spaces(
    db: AsyncSession,
    actor_id: int,
    *,
    archived: bool | None = False,
    page: int = 1,
    page_size: int = 20,
) -> SpacePageOut:
    """分页列出当前用户所在的全部协作空间及其聚合红点指标。"""
    conds = [
        CollabSpace.is_deleted == 0,
        CollabSpaceMember.user_id == actor_id,
        CollabSpaceMember.removed_at.is_(None),
        CollabSpaceMember.is_deleted == 0,
    ]
    if archived is not None:
        conds.append(CollabSpace.archived.is_(archived))
    total = await db.scalar(select(func.count(CollabSpace.id)).join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id).where(*conds))
    rows = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(*conds)
            .order_by(CollabSpace.update_time.desc(), CollabSpace.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    items = await _serialize_spaces_batch(db, [(row[0], row[1]) for row in rows])
    return SpacePageOut(items=items, total=int(total or 0), page=page, page_size=page_size)


async def get_space(db: AsyncSession, space_id: str, actor_id: int) -> SpaceOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    return (await _serialize_spaces_batch(db, [(space, member)]))[0]


_AMBIENT_TIER_RANK: dict[str, int] = {
    SpaceAmbientAccessTier.READ_ONLY.value: 0,
    SpaceAmbientAccessTier.CONTROLLED_WRITE.value: 1,
    SpaceAmbientAccessTier.INHERIT.value: 3,
}


async def resolve_space_target_access_tier(
    db: AsyncSession,
    space_id: str,
    agent_id: int | None,
    *,
    is_ambient: bool = False,
) -> str:
    """单一真相源解析协作空间内群助手或入驻专职智能体的生效三档权限。"""
    space_row = (
        await db.execute(
            select(
                CollabSpace.default_access_tier,
                CollabSpace.ambient_access_tier,
                CollabSpace.assistant_access_tier,
            ).where(
                CollabSpace.id == space_id,
                CollabSpace.is_deleted == 0,
            )
        )
    ).first()
    if space_row is None:
        return ToolApprovalMode.READ_ONLY.value
    default_tier, ambient_tier, assistant_tier = space_row[0], space_row[1], space_row[2]
    if agent_id is None:
        configured = assistant_tier
    else:
        configured = await db.scalar(
            select(CollabSpaceAgent.access_tier).where(
                CollabSpaceAgent.space_id == space_id,
                CollabSpaceAgent.agent_id == agent_id,
                CollabSpaceAgent.removed_at.is_(None),
                CollabSpaceAgent.is_deleted == 0,
                CollabSpaceAgent.enabled.is_(True),
            )
        )
        if configured is None:
            return ToolApprovalMode.READ_ONLY.value
    return resolve_space_access_tier(
        configured,
        space_default_tier=default_tier,
        ambient_tier=ambient_tier,
        is_ambient=is_ambient,
    )


async def _cancel_space_active_runs_on_tightening(
    db: AsyncSession,
    space_id: str,
    *,
    agent_id: int | None = None,
    assistant_only: bool = False,
    ambient_only: bool = False,
    agent_ids_filter: Sequence[int] | None = None,
    include_assistant: bool = False,
) -> bool:
    """空间或单员权限收紧时取消受影响的未终态运行，杜绝在途任务沿用旧宽权限。"""
    conds: list[Any] = [
        AgentRun.space_id == space_id,
        AgentRun.state.not_in(TERMINAL_STATES),
    ]
    if assistant_only:
        conds.append(AgentRun.agent_id.is_(None))
    elif agent_id is not None:
        conds.append(AgentRun.agent_id == agent_id)
    elif agent_ids_filter is not None or include_assistant:
        or_clauses: list[Any] = []
        if agent_ids_filter:
            or_clauses.append(AgentRun.agent_id.in_(list(agent_ids_filter)))
        if include_assistant:
            or_clauses.append(AgentRun.agent_id.is_(None))
        if not or_clauses:
            return False
        conds.append(or_(*or_clauses))
    if ambient_only:
        conds.append(AgentRun.trigger_source == RunTriggerSource.AMBIENT.value)
    active_runs = list((await db.scalars(select(AgentRun).where(*conds))).all())
    if not active_runs:
        return False
    for active in active_runs:
        cancelled = await request_cancel_by_system(db, active.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
    return True


async def update_space(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceUpdateIn,
    *,
    expected_version: int,
    redis_enabled: bool = False,
) -> SpaceOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(member)
    changes = body.model_dump(exclude_unset=True)
    if "default_model_id" in changes and changes["default_model_id"] is not None:
        await require_available_text_model(db, changes["default_model_id"], None)
    if "router_model_id" in changes and changes["router_model_id"] is not None:
        await require_available_text_model(db, changes["router_model_id"], None)
    updates: dict[str, Any] = {"version": CollabSpace.version + 1, "update_time": shanghai_now(naive=True)}
    for key in ("title", "context_prompt", "default_model_id", "router_prompt", "router_model_id", "archived"):
        if key in changes:
            updates[key] = changes[key]
    if "default_approval_policy" in changes and changes["default_approval_policy"] is not None:
        updates["default_approval_policy"] = SpaceApprovalPolicy(changes["default_approval_policy"]).value
    if "default_access_tier" in changes and changes["default_access_tier"] is not None:
        updates["default_access_tier"] = SpaceAgentAccessTier(changes["default_access_tier"]).value
    if "ambient_access_tier" in changes and changes["ambient_access_tier"] is not None:
        updates["ambient_access_tier"] = SpaceAmbientAccessTier(changes["ambient_access_tier"]).value
    if "automation_manage_policy" in changes and changes["automation_manage_policy"] is not None:
        updates["automation_manage_policy"] = SpaceAutomationManagePolicy(changes["automation_manage_policy"]).value
    if "auto_respond_mode" in changes and changes["auto_respond_mode"] is not None:
        updates["auto_respond_mode"] = SpaceAutoRespondMode(changes["auto_respond_mode"]).value
    if "router_thinking_mode" in changes and changes["router_thinking_mode"] is not None:
        updates["router_thinking_mode"] = ModelThinkingMode(changes["router_thinking_mode"]).value

    old_default_tier = space.default_access_tier or SpaceAgentAccessTier.CONTROLLED_WRITE.value
    old_ambient_tier = space.ambient_access_tier or SpaceAmbientAccessTier.INHERIT.value
    new_default_tier = (
        SpaceAgentAccessTier(changes["default_access_tier"]).value
        if "default_access_tier" in changes and changes["default_access_tier"] is not None
        else old_default_tier
    )
    new_ambient_tier = (
        SpaceAmbientAccessTier(changes["ambient_access_tier"]).value
        if "ambient_access_tier" in changes and changes["ambient_access_tier"] is not None
        else old_ambient_tier
    )
    default_tightened = ACCESS_TIER_RANK.get(new_default_tier, 0) < ACCESS_TIER_RANK.get(old_default_tier, 0)
    ambient_tightened = _AMBIENT_TIER_RANK.get(new_ambient_tier, 0) < _AMBIENT_TIER_RANK.get(old_ambient_tier, 0)

    res = await db.execute(
        update(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0, CollabSpace.version == expected_version)
        .values(**updates)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    cancelled_any = False
    if default_tightened:
        inherit_agent_ids = list(
            (
                await db.scalars(
                    select(CollabSpaceAgent.agent_id).where(
                        CollabSpaceAgent.space_id == space_id,
                        CollabSpaceAgent.access_tier == SpaceAgentAccessTier.INHERIT.value,
                        CollabSpaceAgent.removed_at.is_(None),
                        CollabSpaceAgent.is_deleted == 0,
                    )
                )
            ).all()
        )
        include_asst = (space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value) == SpaceAgentAccessTier.INHERIT.value
        if await _cancel_space_active_runs_on_tightening(
            db,
            space_id,
            agent_ids_filter=inherit_agent_ids,
            include_assistant=include_asst,
        ):
            cancelled_any = True
    if ambient_tightened:
        if await _cancel_space_active_runs_on_tightening(db, space_id, ambient_only=True):
            cancelled_any = True
    if changes.get("archived") is True and not space.archived:
        await notify_space_lifecycle(
            db,
            tenant_id=int(space.tenant_id),
            space_id=space.id,
            event="archived",
        )
    queue_space_event(db, space_id, "member.updated", payload={"action": "space_updated"}, redis_enabled=redis_enabled)
    await db.commit()
    await db.refresh(space)
    if cancelled_any:
        await drain_run_notifications(db, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)
    return (await _serialize_spaces_batch(db, [(space, member)]))[0]


async def delete_space(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    expected_version: int,
    redis_enabled: bool = False,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """群主软删除/解散协作空间：按 AgentRun -> CollabSpace -> CollabFile -> Artifact 锁序取消在途运行并释放群文件保留期。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_owner(member)
    if space.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")

    active_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.space_id == space_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
                .order_by(AgentRun.id.asc())
            )
        ).all()
    )
    for run in active_runs:
        cancelled = await request_cancel_by_system(db, run.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))

    locked_space = await db.scalar(
        select(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        .with_for_update()
    )
    if locked_space is None:
        await db.rollback()
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    now = shanghai_now(naive=True)
    res = await db.execute(
        update(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0, CollabSpace.version == expected_version)
        .values(is_deleted=1, version=CollabSpace.version + 1, update_time=now)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    await db.execute(
        update(AgentConfig)
        .where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0)
        .values(is_deleted=1, update_time=now)
        .execution_options(synchronize_session=False)
    )
    space_artifact_ids = list(
        (
            await db.scalars(
                select(CollabFile.artifact_id).where(
                    CollabFile.space_id == space_id,
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
            )
        ).all()
    )
    if space_artifact_ids:
        await db.execute(
            update(CollabFile)
            .where(
                CollabFile.space_id == space_id,
                CollabFile.removed_at.is_(None),
                CollabFile.is_deleted == 0,
            )
            .values(is_deleted=1, is_latest=False, removed_at=now, removed_by_user_id=actor_id)
            .execution_options(synchronize_session=False)
        )
        await db.flush()
        still_space_retained = set(
            (
                await db.scalars(
                    select(CollabFile.artifact_id)
                    .join(CollabSpace, CollabSpace.id == CollabFile.space_id)
                    .where(
                        CollabFile.artifact_id.in_(space_artifact_ids),
                        CollabFile.space_id != space_id,
                        CollabFile.removed_at.is_(None),
                        CollabFile.is_deleted == 0,
                        CollabSpace.is_deleted == 0,
                    )
                )
            ).all()
        )
        await release_artifacts_retention(
            db,
            None,
            space_artifact_ids,
            still_retained_ids=still_space_retained,
            settings=artifact_settings,
        )
    audit(db, "space.deleted", actor_id=actor_id, target_id=None, subject=space.id)
    await notify_space_lifecycle(
        db,
        tenant_id=int(space.tenant_id),
        space_id=space.id,
        event="deleted",
    )
    queue_space_event(db, space_id, "space.deleted", payload={"space_id": space_id}, redis_enabled=redis_enabled)
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)


async def mark_space_read(db: AsyncSession, space_id: str, actor_id: int, last_read_seq: int) -> SpaceReadOut:
    """使用 SQL 原子单调递增更新成员已读游标，杜绝并发请求导致的已读回退。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    target_seq = min(max(0, int(last_read_seq)), int(space.last_seq or 0))
    updated_seq = await db.scalar(
        update(CollabSpaceMember)
        .where(CollabSpaceMember.id == member.id)
        .values(
            last_read_seq=case(
                (CollabSpaceMember.last_read_seq < target_seq, target_seq),
                else_=CollabSpaceMember.last_read_seq,
            ),
            update_time=shanghai_now(naive=True),
        )
        .returning(CollabSpaceMember.last_read_seq)
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    return SpaceReadOut(space_id=space.id, last_read_seq=int(updated_seq if updated_seq is not None else member.last_read_seq or 0))


async def list_space_members(db: AsyncSession, space_id: str, actor_id: int) -> list[SpaceMemberOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    rows = (
        await db.execute(
            select(CollabSpaceMember, Admin)
            .join(Admin, Admin.id == CollabSpaceMember.user_id)
            .where(
                CollabSpaceMember.space_id == space_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .order_by(CollabSpaceMember.joined_at.asc(), CollabSpaceMember.id.asc())
        )
    ).all()
    return [
        SpaceMemberOut(
            user_id=user.id,
            username=user.username or f"user_{user.id}",
            nickname=user.nickname,
            role=SpaceMemberRole(member.role),
            last_read_seq=int(member.last_read_seq or 0),
            joined_at=member.joined_at,
        )
        for member, user in rows
    ]


async def add_space_members(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceMemberAddIn,
    *,
    redis_enabled: bool = False,
) -> list[SpaceMemberOut]:
    space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法邀请新成员")
    current_tid = require_current_tenant_id()
    users = list((await db.scalars(select(Admin).where(Admin.id.in_(body.user_ids), Admin.is_deleted == 0, Admin.status == 1))).all())
    found_ids = {u.id for u in users}
    missing = [uid for uid in body.user_ids if uid not in found_ids]
    if missing:
        raise CustomException(status_code=404, custom_code=10002, detail=f"用户不存在或已停用：{missing}")
    non_members = [uid for uid in body.user_ids if not await is_active_tenant_member(db, current_tid, uid)]
    if non_members:
        raise CustomException(status_code=404, custom_code=10002, detail=f"用户不属于当前租户或已停用：{non_members}")
    existing = {
        m.user_id: m
        for m in (await db.scalars(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id.in_(body.user_ids)))).all()
    }
    now = shanghai_now(naive=True)
    for uid in body.user_ids:
        row = existing.get(uid)
        if row is not None:
            if row.removed_at is not None or row.is_deleted != 0:
                row.removed_at = None
                row.is_deleted = 0
                row.role = body.role
                row.invited_by_user_id = actor_id
                row.joined_at = now
        else:
            db.add(
                CollabSpaceMember(
                    space_id=space_id,
                    user_id=uid,
                    role=body.role,
                    invited_by_user_id=actor_id,
                    last_read_seq=0,
                    last_mention_seq=0,
                    joined_at=now,
                    is_deleted=0,
                    status=1,
                )
            )
    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "members_added", "user_ids": body.user_ids},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)
    return await list_space_members(db, space_id, actor_id)


async def update_space_member_role(
    db: AsyncSession,
    space_id: str,
    target_user_id: int,
    actor_id: int,
    body: SpaceMemberUpdateIn,
    *,
    redis_enabled: bool = False,
) -> SpaceMemberOut:
    """调整成员角色或转让群主；转让群主时锁定 CollabSpace 行，并先降级旧群主再提升新群主以维护单活群主唯一约束。"""
    space = await db.scalar(select(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0).with_for_update())
    if space is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    actor_member = await db.scalar(
        select(CollabSpaceMember).where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == actor_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
    )
    if actor_member is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    require_space_owner(actor_member)
    target = await db.scalar(
        select(CollabSpaceMember)
        .where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == target_user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
        .with_for_update()
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标成员不在协作空间内")
    if body.role == SpaceMemberRole.OWNER:
        if target.user_id != actor_id:
            actor_member.role = SpaceMemberRole.ADMIN.value
            await db.flush()
            target.role = SpaceMemberRole.OWNER.value
            space.owner_id = target_user_id
    else:
        if target.user_id == actor_id:
            raise CustomException(status_code=409, custom_code=10005, detail="群主不能直接降级自己，请先转让群主")
        target.role = body.role.value
    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "role_updated", "user_id": target_user_id, "role": body.role.value},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)
    user = await db.get(Admin, target_user_id)
    assert user is not None
    return SpaceMemberOut(
        user_id=user.id,
        username=user.username or f"user_{user.id}",
        nickname=user.nickname,
        role=SpaceMemberRole(target.role),
        last_read_seq=int(target.last_read_seq or 0),
        joined_at=target.joined_at,
    )


async def remove_space_member(
    db: AsyncSession,
    space_id: str,
    target_user_id: int,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    """移出成员：即时撤销访问权，并级联停用其作为 delegated_by_user_id 授权的共用智能体、暂停自动任务及取消在途 Run。"""
    _space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    target = await db.scalar(
        select(CollabSpaceMember)
        .where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == target_user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
        .with_for_update()
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标成员不在协作空间内")
    if target.role == SpaceMemberRole.OWNER.value:
        raise CustomException(status_code=409, custom_code=10005, detail="不能移出空间群主，请先转让群主或解散空间")
    if target_user_id != actor_id:
        require_space_admin(actor_member)
        if target.role == SpaceMemberRole.ADMIN.value and actor_member.role != SpaceMemberRole.OWNER.value:
            raise CustomException(status_code=403, custom_code=10003, detail="仅群主可移出空间管理员")

    now = shanghai_now(naive=True)
    target.removed_at = now

    delegated_agents = list(
        (
            await db.scalars(
                select(CollabSpaceAgent).where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.delegated_by_user_id == target_user_id,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                )
            )
        ).all()
    )
    affected_agent_ids = [item.agent_id for item in delegated_agents]
    for item in delegated_agents:
        item.enabled = False
    if affected_agent_ids:
        await pause_space_automations_by_agents(db, space_id, affected_agent_ids)

    runs_to_cancel = list(
        (
            await db.scalars(
                select(AgentRun).where(
                    AgentRun.space_id == space_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    or_(
                        AgentRun.credential_actor_id == target_user_id,
                        AgentRun.triggered_by_user_id == target_user_id,
                    ),
                )
            )
        ).all()
    )
    for run in runs_to_cancel:
        cancelled = await request_cancel_by_system(db, run.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))

    notice_seq: int | None = None
    if affected_agent_ids:
        notice_seq = await allocate_space_seq(db, space_id, 1)
        notice_content = f"凭据授权人已离开空间，已自动停用 {len(affected_agent_ids)} 个群共用智能体，请管理员重新授权后启用。"
        db.add(
            CollabMessage(
                id=str(uuid4()),
                space_id=space_id,
                seq=notice_seq,
                sender_type=SpaceSenderType.SYSTEM.value,
                content=notice_content,
                mentions=[],
                artifact_ids=[],
                payload={"kind": "delegation_revoked", "affected_agent_ids": affected_agent_ids},
                is_deleted=0,
                status=1,
            )
        )
        await update_space_last_message_metadata(db, space_id, seq=notice_seq, preview=notice_content, message_at=now)
        queue_space_event(db, space_id, "message.created", seq=notice_seq, redis_enabled=redis_enabled)

    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "member_removed", "user_id": target_user_id, "affected_agent_ids": affected_agent_ids},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)


async def list_space_agents(db: AsyncSession, space_id: str, actor_id: int) -> list[SpaceAgentOut]:
    """返回空间内置「群助手」与已入驻专职智能体（含技能/MCP 计数与凭据健康态；老空间自动懒物化群助手实体）。"""
    space, _member = await get_active_space_and_member(db, space_id, actor_id)
    existing_assistant = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if existing_assistant is None:
        assistant_agent = await ensure_space_assistant_agent(db, space)
        await db.commit()
    else:
        assistant_agent = existing_assistant

    rows = (
        await db.execute(
            select(CollabSpaceAgent, AgentConfig)
            .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
            .where(
                CollabSpaceAgent.space_id == space_id,
                CollabSpaceAgent.removed_at.is_(None),
                CollabSpaceAgent.is_deleted == 0,
                AgentConfig.is_deleted == 0,
                AgentConfig.is_system_default.is_(False),
                AgentConfig.space_id.is_(None),
            )
            .order_by(CollabSpaceAgent.id.asc())
        )
    ).all()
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
    delegator_ids = sorted(
        {
            *(item.delegated_by_user_id for item, _a in rows),
            *([space.assistant_delegated_by_user_id] if space.assistant_delegated_by_user_id is not None else []),
        }
    )
    delegators_by_id: dict[int, Admin] = {}
    delegator_names: dict[int, str] = {}
    if delegator_ids:
        for user in (await db.scalars(select(Admin).where(Admin.id.in_(delegator_ids)))).all():
            delegators_by_id[user.id] = user
            delegator_names[user.id] = (user.nickname or user.username or f"用户#{user.id}").strip()

    agent_ids = [agent.id for _item, agent in rows]
    all_binding_agent_ids = [assistant_agent.id, *agent_ids]
    skills_by_agent = await batch_agent_skill_bindings(db, all_binding_agent_ids)
    bindings_by_agent = await batch_agent_mcp_connection_outputs(db, all_binding_agent_ids)

    open_sessions = await list_space_topic_sessions(db, space_id, include_archived=False, limit=100)
    latest_session_by_agent: dict[int | None, str] = {}
    for sess in open_sessions:
        latest_session_by_agent.setdefault(sess.agent_id, sess.id)

    assistant_healthy, assistant_notice, _assistant_delegator_active = await _inspect_space_assistant_credential_health(
        db,
        space,
        assistant_agent,
        active_member_ids,
        delegators_by_id,
    )
    assistant_policy = (
        SpaceApprovalPolicy(space.assistant_approval_policy)
        if space.assistant_approval_policy is not None
        else SpaceApprovalPolicy.INHERIT
    )
    assistant_effective_policy = SpaceApprovalPolicy(
        resolve_space_approval_policy(
            space.assistant_approval_policy,
            space_default_policy=space.default_approval_policy,
        )
    )
    assistant_tier = SpaceAgentAccessTier(space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value)
    assistant_effective_tier = SpaceAgentAccessTier(
        resolve_space_access_tier(assistant_tier.value, space_default_tier=space.default_access_tier)
    )

    out: list[SpaceAgentOut] = [
        SpaceAgentOut(
            agent_id=None,
            name=SPACE_ASSISTANT_NAME,
            description=(assistant_agent.description or SPACE_ASSISTANT_DESCRIPTION),
            icon=SPACE_ASSISTANT_ICON,
            is_space_assistant=True,
            added_by_user_id=space.owner_id,
            delegated_by_user_id=space.assistant_delegated_by_user_id,
            delegated_by_name=(
                delegator_names.get(space.assistant_delegated_by_user_id)
                if space.assistant_delegated_by_user_id is not None
                else None
            ),
            access_tier=assistant_tier,
            effective_access_tier=assistant_effective_tier,
            approval_policy=assistant_policy,
            effective_approval_policy=assistant_effective_policy,
            workspace_mode="isolated",
            enabled=True,
            credential_healthy=assistant_healthy,
            credential_notice=assistant_notice,
            skill_count=len(skills_by_agent.get(assistant_agent.id, ())),
            mcp_connection_count=len(bindings_by_agent.get(assistant_agent.id, ())),
            latest_session_id=latest_session_by_agent.get(None),
        )
    ]
    for item, agent in rows:
        healthy, notice = await _inspect_space_agent_credential_health(
            db,
            item,
            active_member_ids,
            delegators_by_id,
            bindings_by_agent,
        )
        out.append(
            SpaceAgentOut(
                agent_id=agent.id,
                name=agent.name,
                description=agent.description,
                icon=agent.icon,
                is_space_assistant=False,
                added_by_user_id=item.added_by_user_id,
                delegated_by_user_id=item.delegated_by_user_id,
                delegated_by_name=delegator_names.get(item.delegated_by_user_id),
                access_tier=SpaceAgentAccessTier(item.access_tier),
                effective_access_tier=SpaceAgentAccessTier(
                    resolve_space_access_tier(item.access_tier, space_default_tier=space.default_access_tier)
                ),
                approval_policy=SpaceApprovalPolicy(item.approval_policy),
                effective_approval_policy=SpaceApprovalPolicy(
                    resolve_space_approval_policy(
                        item.approval_policy,
                        space_default_policy=space.default_approval_policy,
                    )
                ),
                workspace_mode="readonly" if item.workspace_mode == "readonly" else "isolated",
                enabled=bool(item.enabled and agent.enabled),
                credential_healthy=healthy,
                credential_notice=notice,
                skill_count=len(skills_by_agent.get(agent.id, ())),
                mcp_connection_count=len(bindings_by_agent.get(agent.id, ())),
                latest_session_id=latest_session_by_agent.get(agent.id),
            )
        )
    return out


async def _serialize_space_assistant_config(
    db: AsyncSession,
    space: CollabSpace,
    member: CollabSpaceMember,
    assistant_agent: AgentConfig,
) -> SpaceAssistantConfigOut:
    active_member_ids = set(
        (
            await db.scalars(
                select(CollabSpaceMember.user_id).where(
                    CollabSpaceMember.space_id == space.id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
    )
    delegators_by_id: dict[int, Admin] = {}
    delegator_name: str | None = None
    if space.assistant_delegated_by_user_id is not None:
        user = await db.get(Admin, space.assistant_delegated_by_user_id)
        if user is not None:
            delegators_by_id[user.id] = user
            delegator_name = (user.nickname or user.username or f"用户#{user.id}").strip()
    healthy, notice, _delegator_active = await _inspect_space_assistant_credential_health(
        db,
        space,
        assistant_agent,
        active_member_ids,
        delegators_by_id,
    )
    skill_ids = await agent_skill_ids(db, assistant_agent.id)
    raw_mcps = await agent_mcp_connection_output(db, assistant_agent.id)
    return SpaceAssistantConfigOut(
        space_id=space.id,
        agent_id=assistant_agent.id,
        name=SPACE_ASSISTANT_NAME,
        description=(assistant_agent.description or SPACE_ASSISTANT_DESCRIPTION),
        icon=SPACE_ASSISTANT_ICON,
        system_prompt=(assistant_agent.system_prompt or SPACE_ASSISTANT_SYSTEM_PROMPT),
        default_model_id=assistant_agent.default_model_id,
        thinking_mode=ModelThinkingMode(assistant_agent.thinking_mode or ModelThinkingMode.AUTO.value),
        access_tier=SpaceAgentAccessTier(space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value),
        effective_access_tier=SpaceAgentAccessTier(
            resolve_space_access_tier(
                space.assistant_access_tier or SpaceAgentAccessTier.INHERIT.value,
                space_default_tier=space.default_access_tier,
            )
        ),
        approval_policy=SpaceApprovalPolicy(
            resolve_space_approval_policy(
                space.assistant_approval_policy,
                space_default_policy=space.default_approval_policy,
            )
        ),
        explicit_approval_policy=(
            SpaceApprovalPolicy(space.assistant_approval_policy) if space.assistant_approval_policy is not None else None
        ),
        delegated_by_user_id=space.assistant_delegated_by_user_id,
        delegated_by_name=delegator_name,
        credential_healthy=healthy,
        credential_notice=notice,
        skill_ids=skill_ids,
        mcp_connections=[AgentMcpConnectionIn.model_validate(item) for item in raw_mcps],
        can_edit=member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value),
        version=int(assistant_agent.version or 1),
    )


async def get_space_assistant_config(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
) -> SpaceAssistantConfigOut:
    """查看协作空间内置「群助手」的完整配置（Skills、MCP、提示词、模型、读写与审批策略及凭据健康态）。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    existing = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.space_id == space_id, AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if existing is None:
        assistant_agent = await ensure_space_assistant_agent(db, space)
        await db.commit()
    else:
        assistant_agent = existing
    return await _serialize_space_assistant_config(db, space, member, assistant_agent)


async def update_space_assistant_config(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceAssistantUpdateIn,
    *,
    expected_version: int | None = None,
    redis_enabled: bool = False,
) -> SpaceAssistantConfigOut:
    """更新协作空间内置「群助手」配置（仅群主或管理员可操作；固定群助手身份与沙箱/任务编排底座不可误关）。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(member)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法修改群助手配置")

    assistant_agent = await ensure_space_assistant_agent(db, space)
    if expected_version is not None and int(assistant_agent.version or 1) != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="群助手配置版本已变化，请刷新后重试")

    changes = body.model_dump(exclude_unset=True)
    if "skill_ids" in body.model_fields_set and body.skill_ids is None:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为 null，请使用空列表清除")
    if "mcp_connections" in body.model_fields_set and body.mcp_connections is None:
        raise CustomException(status_code=400, custom_code=10005, detail="MCP 连接列表不能为 null，请使用空列表清除")

    current_skill_ids = await agent_skill_ids(db, assistant_agent.id)
    current_mcps = await agent_mcp_connection_output(db, assistant_agent.id)
    target_skill_ids = list(body.skill_ids) if body.skill_ids is not None else current_skill_ids
    target_mcps = (
        [item.model_dump() for item in body.mcp_connections]
        if body.mcp_connections is not None
        else current_mcps
    )

    reauth_needed = (
        "skill_ids" in changes
        or "mcp_connections" in changes
        or space.assistant_delegated_by_user_id != actor_id
    )
    validated_skills = (
        await validate_agent_skills(db, target_skill_ids, actor_id, lock=False)
        if ("skill_ids" in changes or (reauth_needed and target_skill_ids))
        else None
    )
    validated_mcps = (
        await validate_agent_mcp_connections(db, target_mcps, actor_id)
        if ("mcp_connections" in changes or (reauth_needed and target_mcps))
        else None
    )

    next_model_id = changes["default_model_id"] if "default_model_id" in changes else assistant_agent.default_model_id
    next_thinking = (
        ModelThinkingMode(changes["thinking_mode"]).value
        if "thinking_mode" in changes and changes["thinking_mode"] is not None
        else (assistant_agent.thinking_mode or ModelThinkingMode.AUTO.value)
    )
    if next_model_id is not None and ("default_model_id" in changes or "thinking_mode" in changes):
        await require_available_text_model(db, next_model_id, assistant_agent.max_output_tokens, next_thinking)

    effective_model_id = next_model_id if next_model_id is not None else space.default_model_id
    if target_mcps and effective_model_id is not None:
        eff_model = await db.get(ModelCatalog, effective_model_id)
        if eff_model is not None and ModelCapability.TOOLS not in effective_capabilities(eff_model):
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型不支持工具调用，无法为群助手挂载 MCP 连接")

    now = shanghai_now(naive=True)
    agent_updates: dict[str, Any] = {
        "owner_id": actor_id,
        "builtin_capabilities": list(SPACE_ASSISTANT_BUILTIN_CAPABILITIES),
        "version": AgentConfig.version + 1,
        "update_time": now,
    }
    if "description" in changes:
        agent_updates["description"] = (changes["description"] or "").strip() or SPACE_ASSISTANT_DESCRIPTION
    if "system_prompt" in changes:
        agent_updates["system_prompt"] = (changes["system_prompt"] or "").strip() or SPACE_ASSISTANT_SYSTEM_PROMPT
    if "default_model_id" in changes:
        agent_updates["default_model_id"] = next_model_id
    if "thinking_mode" in changes and changes["thinking_mode"] is not None:
        agent_updates["thinking_mode"] = next_thinking

    where_clauses = [AgentConfig.id == assistant_agent.id, AgentConfig.is_deleted == 0]
    if expected_version is not None:
        where_clauses.append(AgentConfig.version == expected_version)
    res = await db.execute(
        update(AgentConfig)
        .where(*where_clauses)
        .values(**agent_updates)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="群助手配置版本已变化，请刷新后重试")

    if validated_skills is not None:
        await replace_agent_skills(db, assistant_agent.id, validated_skills)
    if validated_mcps is not None:
        await replace_agent_mcp_connections(db, assistant_agent.id, validated_mcps)

    old_asst_eff = resolve_space_access_tier(space.assistant_access_tier, space_default_tier=space.default_access_tier)
    if "access_tier" in changes and changes["access_tier"] is not None:
        space.assistant_access_tier = SpaceAgentAccessTier(changes["access_tier"]).value
    new_asst_eff = resolve_space_access_tier(space.assistant_access_tier, space_default_tier=space.default_access_tier)
    asst_tightened = ACCESS_TIER_RANK.get(new_asst_eff, 0) < ACCESS_TIER_RANK.get(old_asst_eff, 0)
    if "approval_policy" in changes:
        raw_ap = changes["approval_policy"]
        if raw_ap is None or SpaceApprovalPolicy(raw_ap) == SpaceApprovalPolicy.INHERIT:
            space.assistant_approval_policy = None
        else:
            space.assistant_approval_policy = SpaceApprovalPolicy(raw_ap).value
    space.assistant_delegated_by_user_id = actor_id if (target_skill_ids or target_mcps) else None
    space.update_time = now

    cancelled_asst = False
    if asst_tightened:
        cancelled_asst = await _cancel_space_active_runs_on_tightening(db, space_id, assistant_only=True)

    audit(db, "space.assistant.updated", actor_id=actor_id, target_id=assistant_agent.id, subject=space.id)
    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "assistant_updated"},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await db.refresh(space)
    await db.refresh(assistant_agent)
    if cancelled_asst:
        await drain_run_notifications(db, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)
    return await _serialize_space_assistant_config(db, space, member, assistant_agent)


async def add_space_agent(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceAgentAttachIn,
    *,
    redis_enabled: bool = False,
) -> SpaceAgentOut:
    space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法拉入智能体")
    await _validate_agent_for_space(db, actor_id, agent_id=body.agent_id, space_id=space_id)

    existing = await db.scalar(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == body.agent_id))
    policy_val = (body.approval_policy or SpaceApprovalPolicy.INHERIT).value
    if existing is not None:
        if existing.removed_at is None and existing.is_deleted == 0:
            raise CustomException(status_code=409, custom_code=10005, detail="该智能体已在协作空间中")
        existing.removed_at = None
        existing.is_deleted = 0
        existing.added_by_user_id = actor_id
        existing.delegated_by_user_id = actor_id
        existing.access_tier = body.access_tier.value
        existing.approval_policy = policy_val
        existing.workspace_mode = body.workspace_mode
        existing.enabled = True
    else:
        db.add(
            CollabSpaceAgent(
                space_id=space_id,
                agent_id=body.agent_id,
                added_by_user_id=actor_id,
                delegated_by_user_id=actor_id,
                access_tier=body.access_tier.value,
                approval_policy=policy_val,
                workspace_mode=body.workspace_mode,
                enabled=True,
                is_deleted=0,
                status=1,
            )
        )
    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "agent_added", "agent_id": body.agent_id},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)
    items = await list_space_agents(db, space_id, actor_id)
    return next(item for item in items if item.agent_id == body.agent_id)


async def _require_active_space_agent(db: AsyncSession, space_id: str, agent_id: int) -> CollabSpaceAgent:
    row = await db.scalar(
        select(CollabSpaceAgent).where(
            CollabSpaceAgent.space_id == space_id,
            CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None),
            CollabSpaceAgent.is_deleted == 0,
        )
    )
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")
    return row


async def update_space_agent(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    actor_id: int,
    body: SpaceAgentUpdateIn,
    *,
    redis_enabled: bool = False,
) -> SpaceAgentOut:
    """调整群内智能体权限配置；停用时同步取消其在途任务并暂停关联空间自动任务。"""
    space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    row = await _require_active_space_agent(db, space_id, agent_id)

    if body.enabled is True and not row.enabled:
        await _validate_agent_for_space(db, actor_id, agent_id=agent_id, space_id=space_id)
        row.delegated_by_user_id = actor_id

    old_eff_tier = resolve_space_access_tier(row.access_tier, space_default_tier=space.default_access_tier)
    if body.access_tier is not None:
        row.access_tier = body.access_tier.value
    new_eff_tier = resolve_space_access_tier(row.access_tier, space_default_tier=space.default_access_tier)
    tier_tightened = ACCESS_TIER_RANK.get(new_eff_tier, 0) < ACCESS_TIER_RANK.get(old_eff_tier, 0)
    if body.approval_policy is not None:
        row.approval_policy = body.approval_policy.value
    if body.workspace_mode is not None:
        row.workspace_mode = body.workspace_mode

    disabling = body.enabled is False and row.enabled
    if body.enabled is not None:
        row.enabled = body.enabled

    cancelled_runs = False
    if disabling:
        await pause_space_automations_by_agents(db, space_id, [agent_id])
        cancelled_runs = await _cancel_space_active_runs_on_tightening(db, space_id, agent_id=agent_id)
    elif tier_tightened:
        cancelled_runs = await _cancel_space_active_runs_on_tightening(db, space_id, agent_id=agent_id)

    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "agent_updated", "agent_id": agent_id},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    if cancelled_runs:
        await drain_run_notifications(db, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)
    items = await list_space_agents(db, space_id, actor_id)
    return next(item for item in items if item.agent_id == agent_id)


async def remove_space_agent(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    """移出群内 Agent 并终止其在本空间的未结束运行与自动任务。"""
    _space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    row = await _require_active_space_agent(db, space_id, agent_id)
    row.removed_at = shanghai_now(naive=True)
    row.enabled = False
    await pause_space_automations_by_agents(db, space_id, [agent_id])
    await _cancel_space_active_runs_on_tightening(db, space_id, agent_id=agent_id)
    queue_space_event(
        db,
        space_id,
        "member.updated",
        payload={"action": "agent_removed", "agent_id": agent_id},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    await drain_space_events(db, redis_enabled=redis_enabled)


async def list_space_sessions(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    agent_id: int | None = None,
    include_archived: bool = False,
    include_automations: bool = False,
    limit: int = 50,
) -> list[SpaceSessionOut]:
    """查询协作空间内的话题会话列表（agent_id=0 表示仅查询内置群助手会话）。"""
    await get_active_space_and_member(db, space_id, actor_id)
    filter_by_agent = agent_id is not None
    query_agent_id = None if agent_id == 0 else agent_id
    summaries = await list_space_topic_sessions(
        db,
        space_id,
        agent_id=query_agent_id,
        filter_by_agent=filter_by_agent,
        include_archived=include_archived,
        include_automations=include_automations,
        limit=limit,
    )
    if not summaries:
        return []
    session_ids = [s.id for s in summaries]
    agent_ids = sorted({s.agent_id for s in summaries if s.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        for aid, name in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all():
            agent_names[int(aid)] = name
    active_run_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(AgentRun.session_id, func.count(AgentRun.id))
                .where(
                    AgentRun.space_id == space_id,
                    AgentRun.session_id.in_(session_ids),
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
                .group_by(AgentRun.session_id)
            )
        ).all()
        if sid is not None
    }
    return [
        SpaceSessionOut(
            id=s.id,
            space_id=s.space_id,
            agent_id=s.agent_id,
            agent_name=(SPACE_ASSISTANT_NAME if s.agent_id is None else agent_names.get(s.agent_id, f"智能体#{s.agent_id}")),
            is_space_assistant=(s.agent_id is None),
            thread_id=s.thread_id,
            title=s.title,
            archived=s.archived,
            automation_id=s.automation_id,
            active_run_count=active_run_counts.get(s.id, 0),
            version=s.version,
            created_at=s.created_at,
            updated_at=s.updated_at,
        )
        for s in summaries
    ]


async def reset_space_agent_thread(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> SpaceAgentThreadResetOut:
    """归档指定目标（agent_id=0 为内置群助手，>0 为入驻专职智能体）的空闲话题会话并开启全新话题会话。"""
    space, _member = await get_active_space_and_member(db, space_id, actor_id)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法重置智能体上下文")

    if agent_id == 0:
        effective_aid: int | None = None
        target_name = SPACE_ASSISTANT_NAME
        default_model_id = space.default_model_id
    else:
        pair = (
            await db.execute(
                select(CollabSpaceAgent, AgentConfig)
                .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
                .where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.agent_id == agent_id,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                    AgentConfig.is_deleted == 0,
                    AgentConfig.is_system_default.is_(False),
                )
            )
        ).first()
        if pair is None:
            raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")
        effective_aid = pair[1].id
        target_name = pair[1].name
        default_model_id = pair[1].default_model_id or space.default_model_id

    open_sessions = await list_space_topic_sessions(
        db,
        space_id,
        agent_id=effective_aid,
        filter_by_agent=True,
        include_archived=False,
        include_automations=False,
        limit=100,
    )
    idle_session_ids: list[str] = []
    if open_sessions:
        open_ids = [s.id for s in open_sessions]
        busy_session_ids = set(
            (
                await db.scalars(
                    select(AgentRun.session_id).where(
                        AgentRun.space_id == space_id,
                        AgentRun.session_id.in_(open_ids),
                        AgentRun.state.not_in(TERMINAL_STATES),
                        AgentRun.is_deleted == 0,
                    )
                )
            ).all()
        )
        idle_session_ids = [sid for sid in open_ids if sid not in busy_session_ids]

    archived_count = 0
    if idle_session_ids:
        archived_count = await archive_space_topic_sessions(db, space_id, session_ids=idle_session_ids)

    new_session = await create_space_topic_session(
        db,
        space_id=space_id,
        creator_id=actor_id,
        agent_id=effective_aid,
        model_id=default_model_id,
        title=f"{target_name} 新话题",
    )

    seq = await allocate_space_seq(db, space_id, 1)
    now = shanghai_now(naive=True)
    content = f"已为 @{target_name} 开启全新群内话题会话（已归档 {archived_count} 个空闲旧话题）。"
    db.add(
        CollabMessage(
            id=str(uuid4()),
            space_id=space_id,
            seq=seq,
            sender_type=SpaceSenderType.SYSTEM.value,
            sender_agent_id=effective_aid,
            content=content,
            mentions=[],
            artifact_ids=[],
            session_id=new_session.id,
            thread_id=new_session.thread_id,
            payload={
                "kind": "agent_thread_reset",
                "agent_id": effective_aid,
                "new_session_id": new_session.id,
                "new_thread_id": new_session.thread_id,
                "archived_session_count": archived_count,
                "reset_by_user_id": actor_id,
            },
            is_deleted=0,
            status=1,
        )
    )
    await update_space_last_message_metadata(db, space_id, seq=seq, preview=content, message_at=now)
    queue_space_event(db, space_id, "message.created", seq=seq, redis_enabled=redis_enabled)
    queue_space_event(
        db,
        space_id,
        "session.updated",
        payload={"action": "agent_thread_reset", "agent_id": effective_aid, "new_session_id": new_session.id},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)
    return SpaceAgentThreadResetOut(
        agent_id=effective_aid,
        new_session_id=new_session.id,
        new_thread_id=new_session.thread_id,
        archived_session_count=archived_count,
        reset_seq=seq,
    )
