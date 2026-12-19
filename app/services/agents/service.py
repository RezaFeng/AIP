# -*- coding: utf-8 -*-
"""私有 Agent 配置生命周期、访问控制、委派名片规范化、提示词渲染与零 N+1 批量序列化服务。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date
from decimal import Decimal
import hashlib
import json
import re
from typing import Any

from sqlalchemy import and_, case, cast, func, or_, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import Visibility
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    AssetOwnerScope,
    AssetPublishStatus,
    PermissionCode,
    ResourceType,
)
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.tool import BuiltinCapability, ToolAuthReason
from app.core.registry import PluginRegistry
from app.core.security import RequestActorContext
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.schemas.agent import (
    AgentBindingsHealthOut,
    AgentBindingsUpgradeIn,
    AgentCreateIn,
    AgentOut,
    AgentOutdatedBindingOut,
    AgentPageOut,
    AgentUpdateIn,
    DefaultAgentSummaryOut,
)
from app.services.auth.approvals import list_approval_tickets
from app.services.auth.authorization import DomainExecutionFact, register_run_execution_fact_provider
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    compute_share_scopes,
    has_resource_grant,
    layered_resource_access_filter,
    list_resource_grants,
    load_effective_grants,
    principal_context_from_actor,
    resolve_principal_context,
    revoke_all_grants_for_resource,
)
from app.services.auth.hooks import (
    AssetPublicationMeta,
    register_asset_publication_adapter,
    register_grant_target_validator,
)
from app.services.auth.identity import audit
from app.services.mcp.bindings import (
    agent_mcp_connections,
    batch_agent_mcp_connection_outputs,
    has_active_agent_mcp_bindings,
    inspect_mcp_connections_publish_state,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.providers.availability import check_model_eligibility, effective_capabilities
from app.services.runtime.contracts import evaluate_run_execution_allowed
from app.services.runtime.lifecycle import TERMINAL_STATES, request_cancel
from app.services.skills.bindings import (
    batch_agent_skill_bindings,
    has_active_agent_skills,
    inspect_agent_skill_upgrades,
    inspect_skills_publish_state,
    replace_agent_skills,
    upgrade_agent_skill_bindings,
    validate_agent_skills,
)

SYSTEM_DEFAULT_AGENT_NAME = "Leader Agent"
SYSTEM_DEFAULT_AGENT_DESCRIPTION = "用户个人专属默认主控智能体，负责日常对话与多智能体任务编排。"
SYSTEM_DEFAULT_AGENT_WELCOME = "你好！我是 Leader Agent，可以直接为你解答问题，或输入 @ 指定专职智能体协作执行。"
SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT = (
    "你是 Y-Point 企业级智能体平台的用户个人专属默认主控智能体 Leader Agent，以专业、清晰、务实的风格优先直接、独立地解决用户问题；"
    "仅在用户显式 @ 指定、任务强命中专职智能体职责或确有必要隔离上下文时再协作调度子代理。"
)

_SYSTEM_DEFAULT_ID_CACHE: dict[tuple[int, int, int], int] = {}
AgentDeletedListener = Callable[[AsyncSession, int], Awaitable[None]]
_AGENT_DELETED_LISTENERS: PluginRegistry[str, AgentDeletedListener] = PluginRegistry("agents.service.agent_deleted_listeners")

ALLOWED_PROMPT_VARIABLES: frozenset[str] = frozenset({"current_date", "user_name", "agent_name"})

DEFAULT_DELEGATION_CARD: dict[str, Any] = {
    "delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value,
    "when_to_use": None,
    "non_goals": None,
    "input_hint": None,
    "output_contract": None,
    "workspace_mode": AgentWorkspaceMode.ISOLATED.value,
}

_VAR_PATTERN = re.compile(r"\{\{\s*([a-zA-Z_][a-zA-Z0-9_]{0,63})\s*\}\}")
_VALID_MODES = {item.value for item in AgentDelegationMode}
_VALID_WORKSPACE_MODES = {item.value for item in AgentWorkspaceMode}


def _optional_text(value: Any, limit: int = 512) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text[:limit] if text else None


def normalize_delegation_card(raw: Mapping[str, Any] | None) -> dict[str, Any]:
    """将任意输入规范化为结构稳定的委派名片字典。"""
    source = dict(raw) if isinstance(raw, Mapping) else {}
    mode_raw = str(source.get("delegation_mode") or AgentDelegationMode.AUTO_ROUTABLE.value).strip()
    delegation_mode = mode_raw if mode_raw in _VALID_MODES else AgentDelegationMode.AUTO_ROUTABLE.value

    ws_raw = str(source.get("workspace_mode") or AgentWorkspaceMode.ISOLATED.value).strip()
    workspace_mode = ws_raw if ws_raw in _VALID_WORKSPACE_MODES else AgentWorkspaceMode.ISOLATED.value

    return {
        "delegation_mode": delegation_mode,
        "when_to_use": _optional_text(source.get("when_to_use")),
        "non_goals": _optional_text(source.get("non_goals")),
        "input_hint": _optional_text(source.get("input_hint")),
        "output_contract": _optional_text(source.get("output_contract")),
        "workspace_mode": workspace_mode,
    }


def resolve_direct_agent_workspace_mode(agent: AgentConfig, *, owner_id: int) -> str:
    """解析用户直聊或受控转交目标专职智能体的工作区隔离模式。"""
    if getattr(agent, "is_system_default", False):
        return AgentWorkspaceMode.SHARED.value
    mode = normalize_delegation_card(agent.delegation_card)["workspace_mode"]
    if mode in (AgentWorkspaceMode.READONLY.value, AgentWorkspaceMode.ISOLATED.value):
        return mode
    if agent.owner_id != owner_id:
        return AgentWorkspaceMode.ISOLATED.value
    return AgentWorkspaceMode.SHARED.value


def format_specialist_roster_line(
    name: str,
    *,
    target_ref: str,
    description: str | None = None,
    delegation_card: Mapping[str, Any] | None = None,
    skills: Sequence[str] = (),
    mcp_tools: Sequence[str] = (),
    tools: Sequence[str] = (),
) -> str:
    """单一真相源：统一格式化专职智能体名册条目（简介、适用场景、非职责、输入提示、交付规范与已装备技能/工具）。"""
    parts = [f"- {target_ref} | 名称={name}"]
    if desc := _optional_text(description, limit=240):
        parts.append(f"职责={desc}")
    card = normalize_delegation_card(delegation_card) if delegation_card is not None else {}
    for key, label in (
        ("when_to_use", "适用场景"),
        ("non_goals", "非职责"),
        ("input_hint", "输入提示"),
        ("output_contract", "交付规范"),
    ):
        if val := card.get(key):
            parts.append(f"{label}={val}")
    for seq, label in (
        (skills, "Skills"),
        (tools, "Tools"),
        (mcp_tools, "MCP"),
    ):
        cleaned = [str(item).strip() for item in seq if str(item).strip()][:8]
        if cleaned:
            parts.append(f"{label}={','.join(cleaned)}")
    return " | ".join(parts)


def render_agent_prompt(
    template: str,
    *,
    agent_name: str,
    user_name: str | None = None,
    current_date: str | None = None,
    enabled_variables: Sequence[str] | None = None,
) -> str:
    """安全渲染系统提示词中的受控模板变量（仅白名单上下文变量，杜绝格式字符串注入）。"""
    if "{{" not in template:
        return template
    allowed = ALLOWED_PROMPT_VARIABLES & {str(v) for v in enabled_variables} if enabled_variables is not None else ALLOWED_PROMPT_VARIABLES
    if not allowed:
        return template
    context: dict[str, str] = {
        "current_date": current_date or date.today().isoformat(),
        "agent_name": agent_name,
        "user_name": user_name or "用户",
    }

    def _replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name in allowed:
            return context[name]
        return match.group(0)

    return _VAR_PATTERN.sub(_replace, template)


async def _resolve_agent_ctx(
    db: AsyncSession,
    user_id: int,
    *,
    tenant_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> GrantPrincipalContext:
    if principal_ctx is not None:
        return principal_ctx
    if actor is not None:
        return principal_context_from_actor(actor, space_id=space_id)
    return await resolve_principal_context(
        db,
        tenant_id=tenant_id if tenant_id is not None else require_current_tenant_id(),
        user_id=user_id,
        space_id=space_id,
    )


def is_agent_published(agent: AgentConfig | None) -> bool:
    """判定智能体是否已对外发布且具备有效发布快照。"""
    return (
        agent is not None
        and agent.published_version is not None
        and isinstance(agent.published_snapshot, Mapping)
    )


def extract_published_agent_skill_ids(agent: AgentConfig) -> list[int] | None:
    """从智能体 published_snapshot 提取已发布绑定的 Skill ID 列表；若快照未记录该字段返回 None。"""
    snap = agent.published_snapshot
    if not isinstance(snap, Mapping) or "skill_ids" not in snap:
        return None
    raw = snap.get("skill_ids")
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    return [int(sid) for sid in raw if isinstance(sid, int) and not isinstance(sid, bool) and sid > 0]


def extract_published_agent_mcp_connections(agent: AgentConfig) -> list[dict[str, Any]] | None:
    """从智能体 published_snapshot 提取已发布绑定的 MCP 连接配置列表；若快照未记录该字段返回 None。"""
    snap = agent.published_snapshot
    if not isinstance(snap, Mapping) or "mcp_connections" not in snap:
        return None
    raw = snap.get("mcp_connections")
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return []
    result: list[dict[str, Any]] = []
    for item in raw:
        if isinstance(item, Mapping) and isinstance(item.get("connection_id"), int) and item["connection_id"] > 0:
            result.append(
                {
                    "connection_id": int(item["connection_id"]),
                    "selection_mode": str(item.get("selection_mode") or "all"),
                    "allowed_tool_names": list(item.get("allowed_tool_names") or ()),
                    "approval_mode": str(item.get("approval_mode") or "inherit"),
                }
            )
    return result


def project_agent_for_consumer(
    agent: AgentConfig,
    *,
    is_owner: bool,
) -> AgentConfig:
    """草稿/发布分离投影（SSOT）：所有者返回主列草稿，非所有者返回基于 published_snapshot 的离线投影实体。"""
    if is_owner:
        return agent
    if not is_agent_published(agent):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在或尚未发布")
    snap = agent.published_snapshot or {}
    assert agent.published_version is not None
    raw_temp = snap.get("temperature", agent.temperature)
    try:
        projected_temp = Decimal(str(raw_temp))
    except Exception:
        projected_temp = agent.temperature
    raw_fallbacks = snap.get("fallback_model_ids")
    fallbacks = (
        [int(mid) for mid in raw_fallbacks if isinstance(mid, int) and not isinstance(mid, bool) and mid > 0]
        if isinstance(raw_fallbacks, Sequence) and not isinstance(raw_fallbacks, (str, bytes))
        else list(agent.fallback_model_ids or ())
    )
    raw_default_mid = snap.get("default_model_id") if "default_model_id" in snap else agent.default_model_id
    raw_summary_mid = snap.get("summary_model_id") if "summary_model_id" in snap else agent.summary_model_id
    return AgentConfig(
        id=agent.id,
        tenant_id=agent.tenant_id,
        owner_id=agent.owner_id,
        name=str(snap.get("name") or agent.name),
        description=snap.get("description") if "description" in snap else agent.description,
        icon=snap.get("icon") if "icon" in snap else agent.icon,
        category=snap.get("category") if "category" in snap else agent.category,
        tags=list(snap.get("tags") or ()) if "tags" in snap else list(agent.tags or ()),
        system_prompt=str(snap.get("system_prompt") if "system_prompt" in snap else (agent.system_prompt or "")),
        welcome_message=snap.get("welcome_message") if "welcome_message" in snap else agent.welcome_message,
        default_model_id=int(raw_default_mid) if isinstance(raw_default_mid, int) and not isinstance(raw_default_mid, bool) else None,
        summary_model_id=int(raw_summary_mid) if isinstance(raw_summary_mid, int) and not isinstance(raw_summary_mid, bool) else None,
        fallback_model_ids=fallbacks,
        temperature=projected_temp,
        max_output_tokens=snap.get("max_output_tokens") if "max_output_tokens" in snap else agent.max_output_tokens,
        thinking_mode=str(snap.get("thinking_mode") or agent.thinking_mode),
        model_timeout_seconds=snap.get("model_timeout_seconds") if "model_timeout_seconds" in snap else agent.model_timeout_seconds,
        tool_timeout_seconds=int(snap.get("tool_timeout_seconds") or agent.tool_timeout_seconds),
        enabled=bool(agent.enabled) and bool(snap.get("enabled", True)),
        is_system_default=agent.is_system_default,
        space_id=agent.space_id,
        builtin_capabilities=list(snap.get("builtin_capabilities") or ()) if "builtin_capabilities" in snap else list(agent.builtin_capabilities or ()),
        delegation_card=(
            normalize_delegation_card(snap.get("delegation_card"))
            if "delegation_card" in snap
            else normalize_delegation_card(agent.delegation_card)
        ),
        prompt_variables=list(snap.get("prompt_variables") or ()) if "prompt_variables" in snap else list(agent.prompt_variables or ()),
        version=int(agent.published_version),
        published_version=agent.published_version,
        published_snapshot=agent.published_snapshot,
        create_time=agent.create_time,
        update_time=agent.update_time,
        status=agent.status,
        is_deleted=agent.is_deleted,
    )


async def has_layered_agent_access(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    agent: AgentConfig,
    *,
    effective_grants: Sequence[Any] | None = None,
) -> bool:
    """按平台/租户两层授权规则判定非所有者主体是否获准消费指定智能体。"""
    grants = (
        list(effective_grants)
        if effective_grants is not None
        else await load_effective_grants(db, ctx, ResourceType.AGENT, [agent.id])
    )
    if not grants:
        return False
    if agent.tenant_id is not None:
        return any(getattr(g, "tenant_id", None) == ctx.tenant_id for g in grants)

    has_platform = any(getattr(g, "tenant_id", -1) is None for g in grants)
    if not has_platform:
        return False

    now = shanghai_now(naive=True)
    all_grants = await list_resource_grants(db, resource_type=ResourceType.AGENT, resource_id=agent.id)
    has_tenant_layer_config = any(
        g.tenant_id == ctx.tenant_id and (g.expires_at is None or g.expires_at > now)
        for g in all_grants
    )
    if not has_tenant_layer_config:
        return True
    return any(getattr(g, "tenant_id", None) == ctx.tenant_id for g in grants)


async def can_invoke_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> bool:
    """检查用户是否可发起调用：必须未删除且启用，非空间专属内置群助手；非所有者必须已发布且通过两层授权。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or agent.space_id is not None or not bool(agent.enabled):
        return False
    if agent.owner_id == user_id:
        return True
    if not is_agent_published(agent):
        return False
    projected = project_agent_for_consumer(agent, is_owner=False)
    if not projected.enabled:
        return False
    ctx = await _resolve_agent_ctx(
        db,
        user_id,
        tenant_id=agent.tenant_id,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
    return await has_layered_agent_access(db, ctx, agent)


async def load_invokable_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    not_found_detail: str = "智能体不存在",
    unavailable_detail: str = "智能体不可用",
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> AgentConfig:
    """单次主键查询加载当前用户可调用的智能体（非所有者自动投影为已发布快照）：不存在/未发布/未授权返 404，已停用返 409。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or agent.space_id is not None:
        raise CustomException(status_code=404, custom_code=10002, detail=not_found_detail)
    if agent.owner_id != user_id:
        if not is_agent_published(agent):
            raise CustomException(status_code=404, custom_code=10002, detail=not_found_detail)
        ctx = await _resolve_agent_ctx(
            db,
            user_id,
            tenant_id=agent.tenant_id,
            actor=actor,
            principal_ctx=principal_ctx,
            space_id=space_id,
        )
        if not await has_layered_agent_access(db, ctx, agent):
            raise CustomException(status_code=404, custom_code=10002, detail=not_found_detail)
        agent = project_agent_for_consumer(agent, is_owner=False)
    if not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail=unavailable_detail)
    return agent


async def agent_requires_tools(
    db: AsyncSession,
    agent_id: int,
    *,
    agent: AgentConfig | None = None,
    actor_id: int | None = None,
) -> bool:
    """判断智能体是否绑定了 Skill 或活跃 MCP 连接，从而要求模型具备工具调用能力（共享非所有者优先读已发布快照）。"""
    if agent is not None and actor_id is not None and agent.owner_id != actor_id and is_agent_published(agent):
        pub_skills = extract_published_agent_skill_ids(agent)
        pub_mcps = extract_published_agent_mcp_connections(agent)
        has_skills = bool(pub_skills) if pub_skills is not None else await has_active_agent_skills(db, agent_id)
        has_mcps = bool(pub_mcps) if pub_mcps is not None else await has_active_agent_mcp_bindings(db, agent_id)
        return has_skills or has_mcps
    return await has_active_agent_skills(db, agent_id) or await has_active_agent_mcp_bindings(db, agent_id)


async def can_read_agent_history(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> bool:
    """检查用户是否可查看历史会话/运行：所有者即使在智能体软删或停用后仍可审计历史。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None:
        return False
    if agent.owner_id == user_id:
        return True
    if agent.is_deleted != 0 or not is_agent_published(agent):
        return False
    ctx = await _resolve_agent_ctx(
        db,
        user_id,
        tenant_id=agent.tenant_id,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
    return await has_layered_agent_access(db, ctx, agent)


def accessible_agent_filter(
    user_id: int,
    *,
    principal_ctx: GrantPrincipalContext | None = None,
):
    """返回可拼入 SQLAlchemy WHERE 子句的布尔表达式，筛选当前用户有权调用的启用智能体（非所有者要求已发布）。"""
    ctx = principal_ctx or GrantPrincipalContext(
        tenant_id=require_current_tenant_id(),
        user_id=user_id,
    )
    granted_subq = authorized_resource_ids_subquery(ctx, ResourceType.AGENT)
    return and_(
        AgentConfig.is_deleted == 0,
        AgentConfig.space_id.is_(None),
        AgentConfig.enabled.is_(True),
        or_(
            AgentConfig.owner_id == user_id,
            and_(
                AgentConfig.id.in_(granted_subq),
                AgentConfig.published_version.is_not(None),
                AgentConfig.published_snapshot.is_not(None),
            ),
        ),
    )


async def can_access_run_agent(
    db: AsyncSession,
    agent_id: int | None,
    user_id: int,
    *,
    space_id: str | None = None,
) -> bool:
    """按运行所引用的智能体复核当前用户查看权限（允许所有者查看已删除智能体的历史运行）。"""
    return agent_id is None or await can_read_agent_history(db, agent_id, user_id, space_id=space_id)


async def can_execute_run_agent(db: AsyncSession, run: AgentRun) -> bool:
    """单一真相源：复核在跑 Run 对其关联智能体及所属协作空间/所有者的持续执行授权。"""
    policy_allowed = await evaluate_run_execution_allowed(db, run)
    if policy_allowed is not None:
        return policy_allowed
    return await can_access_run_agent(db, run.agent_id, run.owner_id, space_id=run.space_id)


def register_agent_deleted_listener(name: str, listener: AgentDeletedListener) -> None:
    _AGENT_DELETED_LISTENERS.register(name, listener)


def unregister_agent_deleted_listener(name: str) -> None:
    _AGENT_DELETED_LISTENERS.unregister(name)


async def _pending_agent_ticket_ids(
    db: AsyncSession,
    actor: RequestActorContext | None,
) -> dict[int, str]:
    if actor is None:
        return {}
    can_read_all = (
        actor.is_platform_admin
        or actor.has_permission(PermissionCode.AUDIT_READ)
        or actor.has_permission(PermissionCode.TENANT_MANAGE)
        or actor.has_permission(PermissionCode.APPROVAL_REVIEW)
    )
    tickets, _ = await list_approval_tickets(
        db,
        actor=actor,
        scope="all" if can_read_all else "mine",
        state=ApprovalTicketState.PENDING,
        ticket_kind=ApprovalTicketKind.AGENT_PUBLISH,
        page=1,
        page_size=200,
    )
    mapping: dict[int, str] = {}
    for ticket in tickets:
        if ticket.resource_id is not None and int(ticket.resource_id) not in mapping:
            mapping[int(ticket.resource_id)] = ticket.id
    return mapping


async def serialize_agents_batch(
    db: AsyncSession,
    agents: Sequence[AgentConfig],
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
) -> list[dict[str, Any]]:
    """批量序列化 Agent 列表：非所有者自动投影为 published_snapshot，并统一附带发布治理字段，消除 N+1。"""
    agent_list = list(agents)
    if not agent_list:
        return []
    eff_actor_id = actor.user_id if actor is not None else actor_id
    agent_ids = [agent.id for agent in agent_list]
    skills_by_agent = await batch_agent_skill_bindings(db, agent_ids)
    mcps_by_agent = await batch_agent_mcp_connection_outputs(db, agent_ids)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.AGENT, resource_ids=agent_ids)
    pending_map = await _pending_agent_ticket_ids(db, actor)
    serialized: list[dict[str, Any]] = []
    for raw_agent in agent_list:
        is_owner = eff_actor_id is None or raw_agent.owner_id == eff_actor_id
        if is_owner:
            agent = raw_agent
            skill_ids = [sid for sid, _ver in skills_by_agent.get(raw_agent.id, ())]
            mcp_conns = mcps_by_agent.get(raw_agent.id, [])
        else:
            agent = project_agent_for_consumer(raw_agent, is_owner=False)
            snap_skills = extract_published_agent_skill_ids(raw_agent)
            snap_mcps = extract_published_agent_mcp_connections(raw_agent)
            skill_ids = snap_skills if snap_skills is not None else [sid for sid, _ver in skills_by_agent.get(raw_agent.id, ())]
            mcp_conns = snap_mcps if snap_mcps is not None else mcps_by_agent.get(raw_agent.id, [])

        vis, share_scope = scopes.get(raw_agent.id, (Visibility.PRIVATE.value, "private"))
        owner_scope = AssetOwnerScope.PLATFORM if raw_agent.tenant_id is None else AssetOwnerScope.TENANT
        published_version = int(raw_agent.published_version) if raw_agent.published_version is not None else None
        can_edit = (
            bool(actor.is_platform_admin)
            if (raw_agent.tenant_id is None and actor is not None)
            else is_owner
        )
        can_grant = bool(actor is not None and (actor.is_platform_admin or actor.has_permission(PermissionCode.AGENT_GRANT)))
        can_publish = (not raw_agent.is_system_default and raw_agent.space_id is None) and (can_edit or can_grant)
        has_unpublished = (
            bool(published_version is not None and int(raw_agent.version) != published_version)
            if (is_owner or can_edit)
            else False
        )
        visible_pending = pending_map.get(raw_agent.id) if (is_owner or can_publish) else None
        if visible_pending is not None:
            publish_status = AssetPublishStatus.PENDING_APPROVAL
        elif published_version is None:
            publish_status = AssetPublishStatus.DRAFT
        elif has_unpublished:
            publish_status = AssetPublishStatus.PUBLISHED_WITH_DRAFT
        else:
            publish_status = AssetPublishStatus.PUBLISHED

        item = AgentOut.model_validate(
            {
                "id": agent.id,
                "owner_id": agent.owner_id,
                "name": agent.name,
                "description": agent.description,
                "icon": agent.icon,
                "category": agent.category,
                "tags": list(agent.tags or ()),
                "system_prompt": agent.system_prompt,
                "welcome_message": agent.welcome_message,
                "default_model_id": agent.default_model_id,
                "summary_model_id": agent.summary_model_id,
                "fallback_model_ids": list(agent.fallback_model_ids or ()),
                "temperature": agent.temperature,
                "max_output_tokens": agent.max_output_tokens,
                "thinking_mode": agent.thinking_mode,
                "model_timeout_seconds": agent.model_timeout_seconds,
                "tool_timeout_seconds": agent.tool_timeout_seconds,
                "enabled": agent.enabled,
                "visibility": vis,
                "share_scope": share_scope,
                "owner_scope": owner_scope.value,
                "publish_status": publish_status.value,
                "published_version": published_version,
                "has_unpublished_changes": has_unpublished,
                "pending_ticket_id": visible_pending,
                "can_edit": can_edit,
                "can_publish": can_publish,
                "can_grant": can_grant,
                "is_system_default": agent.is_system_default,
                "builtin_capabilities": list(agent.builtin_capabilities or ()),
                "delegation_card": normalize_delegation_card(agent.delegation_card),
                "prompt_variables": list(agent.prompt_variables or ()),
                "version": agent.version,
                "skill_ids": skill_ids,
                "mcp_connections": mcp_conns,
                "create_time": agent.create_time,
                "update_time": agent.update_time,
            }
        ).model_dump(mode="json")
        serialized.append(item)
    return serialized


async def serialize_agent(
    db: AsyncSession,
    agent: AgentConfig,
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    return (await serialize_agents_batch(db, [agent], actor_id=actor_id, actor=actor))[0]


async def require_available_text_model(
    db: AsyncSession,
    model_id: int,
    max_output_tokens: int | None,
    thinking_mode: str = ModelThinkingMode.AUTO,
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
) -> ModelCatalog:
    """确认默认模型及所属通道可用、模型已通过文本能力验证，且平台共享模型具备有效 ResourceGrant 授权。"""
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=max_output_tokens,
        thinking_mode=thinking_mode,
        requires_tools=False,
    )
    if issue is not None:
        _reason_code, detail = issue
        data = {"reason": model.availability_failure} if (model is not None and model.availability_failure) else None
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=detail, data=data)
    assert model is not None
    if model.tenant_id is None:
        if principal_ctx is not None:
            ctx = principal_ctx
        elif actor is not None:
            ctx = principal_context_from_actor(actor)
        elif actor_id is not None:
            ctx = await resolve_principal_context(db, tenant_id=require_current_tenant_id(), user_id=actor_id)
        else:
            ctx = GrantPrincipalContext(tenant_id=require_current_tenant_id(), user_id=0)
        if not ctx.is_platform_admin and not await has_resource_grant(db, ctx, ResourceType.MODEL, model.id):
            raise CustomException(status_code=403, error_code="MODEL_ACCESS_DENIED", detail="当前租户或用户未获授权使用该平台共享模型")
    return model


async def _validate_auxiliary_models(
    db: AsyncSession,
    *,
    default_model_id: int | None,
    summary_model_id: int | None,
    fallback_model_ids: Sequence[int] | None,
    max_output_tokens: int | None,
    thinking_mode: str,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
) -> None:
    if summary_model_id is not None:
        await require_available_text_model(db, summary_model_id, None, ModelThinkingMode.AUTO, actor_id=actor_id, actor=actor)
    if fallback_model_ids:
        for fallback_id in fallback_model_ids:
            if default_model_id is not None and fallback_id == default_model_id:
                raise CustomException(status_code=400, custom_code=10005, detail="备选模型不能与默认模型相同")
            await require_available_text_model(db, fallback_id, max_output_tokens, thinking_mode, actor_id=actor_id, actor=actor)


async def ensure_system_default_agent(
    db: AsyncSession,
    *,
    owner_id: int | None = None,
    fallback_owner_id: int = 0,
    tenant_id: int | None = None,
) -> AgentConfig | None:
    """幂等读取或初始化指定用户在当前租户下专属的个人默认主控智能体（热路径走 (bind, tenant_id, owner_id) 缓存 + PK 查询）。"""
    resolved_tenant_id = int(tenant_id) if tenant_id is not None else require_current_tenant_id()
    target_owner = int(owner_id) if owner_id is not None else int(fallback_owner_id)
    if target_owner <= 0:
        active_user_ids = list((await db.scalars(select(Admin.id).where(Admin.is_deleted == 0, Admin.status == 1).order_by(Admin.id.asc()))).all())
        if not active_user_ids:
            return None
        first_agent: AgentConfig | None = None
        for uid in active_user_ids:
            ensured = await ensure_system_default_agent(db, owner_id=int(uid), tenant_id=resolved_tenant_id)
            if first_agent is None and ensured is not None:
                first_agent = ensured
        return first_agent

    bind_key = id(db.bind) if db.bind is not None else id(db)
    cache_key = (bind_key, resolved_tenant_id, target_owner)
    cached_id = _SYSTEM_DEFAULT_ID_CACHE.get(cache_key)
    if cached_id is not None:
        cached = await db.get(AgentConfig, cached_id)
        if (
            cached is not None
            and cached.tenant_id == resolved_tenant_id
            and cached.owner_id == target_owner
            and cached.is_system_default
            and cached.is_deleted == 0
        ):
            return cached
        _SYSTEM_DEFAULT_ID_CACHE.pop(cache_key, None)

    existing = await db.scalar(
        select(AgentConfig)
        .where(
            AgentConfig.tenant_id == resolved_tenant_id,
            AgentConfig.owner_id == target_owner,
            AgentConfig.is_system_default.is_(True),
            AgentConfig.space_id.is_(None),
            AgentConfig.is_deleted == 0,
        )
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if existing is not None:
        _SYSTEM_DEFAULT_ID_CACHE[cache_key] = existing.id
        return existing

    try:
        async with db.begin_nested():
            agent = AgentConfig(
                tenant_id=resolved_tenant_id,
                owner_id=target_owner,
                name=SYSTEM_DEFAULT_AGENT_NAME,
                description=SYSTEM_DEFAULT_AGENT_DESCRIPTION,
                icon="sparkles",
                category="平台主控",
                tags=["主控", "默认"],
                system_prompt=SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT,
                welcome_message=SYSTEM_DEFAULT_AGENT_WELCOME,
                default_model_id=None,
                summary_model_id=None,
                fallback_model_ids=[],
                temperature=Decimal("0.70"),
                max_output_tokens=None,
                thinking_mode=ModelThinkingMode.AUTO,
                model_timeout_seconds=None,
                tool_timeout_seconds=60,
                enabled=True,
                is_system_default=True,
                builtin_capabilities=[
                    BuiltinCapability.CODE_EXECUTION.value,
                    BuiltinCapability.SUBAGENT_DELEGATION.value,
                ],
                delegation_card=normalize_delegation_card(
                    {
                        "delegation_mode": AgentDelegationMode.DISABLED.value,
                        "workspace_mode": AgentWorkspaceMode.SHARED.value,
                    }
                ),
                prompt_variables=[],
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(agent)
            await db.flush()
            _SYSTEM_DEFAULT_ID_CACHE[cache_key] = agent.id
            return agent
    except IntegrityError:
        existing = await db.scalar(
            select(AgentConfig)
            .where(
                AgentConfig.tenant_id == resolved_tenant_id,
                AgentConfig.owner_id == target_owner,
                AgentConfig.is_system_default.is_(True),
                AgentConfig.is_deleted == 0,
            )
            .order_by(AgentConfig.id.asc())
            .limit(1)
        )
        if existing is not None:
            _SYSTEM_DEFAULT_ID_CACHE[cache_key] = existing.id
            return existing
        raise


async def ensure_user_default_agent(
    db: AsyncSession,
    user_id: int,
    *,
    tenant_id: int | None = None,
) -> AgentConfig:
    """读取或懒初始化指定用户在当前租户下专属的私有 Leader Agent。"""
    if user_id <= 0:
        raise ValueError("user_id 必须为正整数")
    agent = await ensure_system_default_agent(db, owner_id=user_id, tenant_id=tenant_id)
    assert agent is not None
    return agent


async def get_default_agent_summary(db: AsyncSession, actor: Admin) -> DefaultAgentSummaryOut:
    """返回当前用户专属 Leader Agent 的摘要与完整配置（每人均可编辑自己的 Leader Agent）。"""
    agent = await db.scalar(
        select(AgentConfig)
        .where(
            AgentConfig.owner_id == actor.id,
            AgentConfig.is_system_default.is_(True),
            AgentConfig.is_deleted == 0,
        )
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if agent is None:
        agent = await ensure_user_default_agent(db, actor.id)
        await db.commit()
        await db.refresh(agent)
    full_config = AgentOut.model_validate(await serialize_agent(db, agent))
    return DefaultAgentSummaryOut(
        id=agent.id,
        name=agent.name,
        description=agent.description,
        welcome_message=agent.welcome_message,
        default_model_id=agent.default_model_id,
        is_system_default=True,
        enabled=agent.enabled,
        can_edit=True,
        version=agent.version,
        config=full_config,
    )


async def update_default_agent_config(
    db: AsyncSession,
    actor_id: int,
    body: AgentUpdateIn,
    *,
    expected_version: int,
) -> dict[str, Any]:
    """更新当前用户专属 Leader Agent 配置。"""
    agent = await db.scalar(
        select(AgentConfig)
        .where(
            AgentConfig.owner_id == actor_id,
            AgentConfig.is_system_default.is_(True),
            AgentConfig.is_deleted == 0,
        )
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if agent is None:
        agent = await ensure_user_default_agent(db, actor_id)
        await db.commit()
        await db.refresh(agent)
    return await update_agent_config(
        db,
        agent.id,
        actor_id,
        body,
        expected_version=expected_version,
    )


async def get_owned_agent(
    db: AsyncSession,
    agent_id: int,
    owner_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> AgentConfig:
    """读取当前用户拥有完全所有权的 Agent（含其个人专属 Leader Agent，排除空间专属内置群助手）。"""
    agent = await db.scalar(
        select(AgentConfig).where(
            AgentConfig.id == agent_id,
            AgentConfig.space_id.is_(None),
            AgentConfig.is_deleted == 0,
        )
    )
    if agent is None or agent.owner_id != owner_id:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if agent.tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可修改或删除平台级智能体")
    return agent


async def get_readable_agent(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> AgentConfig:
    """读取当前用户可查看的智能体（所有者读草稿态；非所有者须满足已发布且命中平台/租户两层授权，排除他人个人默认主控）。"""
    agent = await db.scalar(
        select(AgentConfig).where(
            AgentConfig.id == agent_id,
            AgentConfig.space_id.is_(None),
            AgentConfig.is_deleted == 0,
        )
    )
    if agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if agent.owner_id == actor_id:
        return agent
    if agent.is_system_default or not is_agent_published(agent):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)
    if not await has_layered_agent_access(db, ctx, agent):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def create_agent_config(
    db: AsyncSession,
    actor_id: int,
    body: AgentCreateIn,
    *,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """验证模型与关联资源后创建智能体（支持 default_model_id=None 跟随对话模型，支持 platform/tenant 双作用域）。"""
    is_platform = body.scope == AssetOwnerScope.PLATFORM
    if is_platform and (actor is None or not actor.is_platform_admin):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可创建平台级智能体")

    model: ModelCatalog | None = None
    if body.default_model_id is not None:
        model = await require_available_text_model(
            db,
            body.default_model_id,
            body.max_output_tokens,
            body.thinking_mode,
            actor_id=actor_id,
            actor=actor,
        )
    await _validate_auxiliary_models(
        db,
        default_model_id=body.default_model_id,
        summary_model_id=body.summary_model_id,
        fallback_model_ids=body.fallback_model_ids,
        max_output_tokens=body.max_output_tokens,
        thinking_mode=body.thinking_mode,
        actor_id=actor_id,
        actor=actor,
    )
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)
    skill_bindings = await validate_agent_skills(db, body.skill_ids, actor_id, lock=False, principal_ctx=ctx)
    mcp_bindings = await validate_agent_mcp_connections(db, [group.model_dump() for group in body.mcp_connections], actor_id, principal_ctx=ctx)
    if model is not None and mcp_bindings and ModelCapability.TOOLS not in effective_capabilities(model):
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")

    current_tid = actor.tenant_id if actor is not None else require_current_tenant_id()
    target_tenant_id: int | None = None if is_platform else current_tid

    payload = body.model_dump(exclude={"skill_ids", "mcp_connections", "scope"})
    payload["builtin_capabilities"] = [item.value for item in body.builtin_capabilities]
    payload["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())
    agent = AgentConfig(
        tenant_id=target_tenant_id,
        owner_id=actor_id,
        **payload,
        version=1,
        published_version=None,
        published_snapshot=None,
        is_deleted=0,
        status=1,
    )
    if is_platform:
        with system_cross_tenant_scope("create_platform_agent"):
            db.add(agent)
            await db.flush()
            await replace_agent_skills(db, agent.id, skill_bindings, tenant_id=None)
            await replace_agent_mcp_connections(db, agent.id, mcp_bindings, tenant_id=None)
            audit(db, "agent.created", actor_id=actor_id, target_id=agent.id, tenant_id=current_tid)
            await db.commit()
            await db.refresh(agent)
    else:
        db.add(agent)
        await db.flush()
        await replace_agent_skills(db, agent.id, skill_bindings, tenant_id=current_tid)
        await replace_agent_mcp_connections(db, agent.id, mcp_bindings, tenant_id=current_tid)
        audit(db, "agent.created", actor_id=actor_id, target_id=agent.id, tenant_id=current_tid)
        await db.commit()
        await db.refresh(agent)
    return await serialize_agent(db, agent, actor_id=actor_id, actor=actor)


def _agent_snapshot_has_key(key: str, dialect_name: str) -> Any:
    if dialect_name == "postgresql":
        return func.jsonb_exists(cast(AgentConfig.published_snapshot, JSONB), key)
    return func.json_type(AgentConfig.published_snapshot, f"$.{key}").is_not(None)


def _agent_effective_columns(actor_id: int, dialect_name: str) -> tuple[Any, Any, Any, Any, Any]:
    """构造调用方可见口径的 Agent SQL 投影表达式（所有者看草稿，非所有者看发布快照）。"""
    is_owner = AgentConfig.owner_id == actor_id
    snap = AgentConfig.published_snapshot

    eff_name = case(
        (is_owner, AgentConfig.name),
        else_=func.coalesce(func.nullif(snap["name"].as_string(), ""), AgentConfig.name),
    )
    eff_desc = case(
        (is_owner, AgentConfig.description),
        (_agent_snapshot_has_key("description", dialect_name), snap["description"].as_string()),
        else_=AgentConfig.description,
    )
    eff_category = case(
        (is_owner, AgentConfig.category),
        (_agent_snapshot_has_key("category", dialect_name), snap["category"].as_string()),
        else_=AgentConfig.category,
    )
    snap_enabled = func.coalesce(snap["enabled"].as_boolean(), True)
    eff_enabled = case(
        (is_owner, AgentConfig.enabled),
        else_=and_(AgentConfig.enabled.is_(True), snap_enabled.is_(True)),
    )
    draft_mode = func.coalesce(
        func.trim(AgentConfig.delegation_card["delegation_mode"].as_string()),
        AgentDelegationMode.AUTO_ROUTABLE.value,
    )
    snap_mode = func.coalesce(
        func.trim(snap[("delegation_card", "delegation_mode")].as_string()),
        AgentDelegationMode.AUTO_ROUTABLE.value,
    )
    eff_mode = case(
        (is_owner, draft_mode),
        (_agent_snapshot_has_key("delegation_card", dialect_name), snap_mode),
        else_=draft_mode,
    )
    return eff_name, eff_desc, eff_category, eff_enabled, eff_mode


async def list_owned_agents(
    db: AsyncSession,
    actor_id: int,
    page: int,
    page_size: int,
    *,
    q: str | None = None,
    category: str | None = None,
    enabled: bool | None = None,
    delegatable: bool | None = None,
    scope: str = "mine",
    actor: RequestActorContext | None = None,
) -> AgentPageOut:
    """权限过滤后 SQL 分页返回 Agent 配置：总数与页内 ID 复用同一谓词，仅对当前页批量装配详情。"""
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)
    bind = db.get_bind()
    dialect_name = bind.dialect.name if bind is not None else "sqlite"

    eff_name, eff_desc, eff_category, eff_enabled, eff_mode = _agent_effective_columns(actor_id, dialect_name)
    layered_auth = layered_resource_access_filter(ctx, ResourceType.AGENT, AgentConfig.id, AgentConfig.tenant_id)
    snap_enabled_true = func.coalesce(AgentConfig.published_snapshot["enabled"].as_boolean(), True).is_(True)
    published_granted = and_(
        layered_auth,
        AgentConfig.enabled.is_(True),
        AgentConfig.published_version.is_not(None),
        AgentConfig.published_snapshot.is_not(None),
        or_(AgentConfig.owner_id == actor_id, snap_enabled_true),
    )

    if scope == "public":
        scope_cond: Any = published_granted
    elif scope == "usable":
        await ensure_user_default_agent(db, actor_id)
        scope_cond = or_(
            AgentConfig.owner_id == actor_id,
            and_(published_granted, AgentConfig.is_system_default.is_(False)),
        )
    else:
        scope_cond = AgentConfig.owner_id == actor_id

    conditions: list[Any] = [
        scope_cond,
        AgentConfig.space_id.is_(None),
        AgentConfig.is_deleted == 0,
    ]
    if scope != "usable":
        conditions.append(AgentConfig.is_system_default.is_(False))

    q_lower = q.strip().lower() if q and q.strip() else None
    cat_filter = category.strip() if category and category.strip() else None
    if q_lower is not None:
        conditions.append(
            or_(
                func.lower(func.coalesce(eff_name, "")).contains(q_lower, autoescape=True),
                func.lower(func.coalesce(eff_desc, "")).contains(q_lower, autoescape=True),
            )
        )
    if cat_filter is not None:
        conditions.append(eff_category == cat_filter)
    if enabled is not None:
        conditions.append(eff_enabled.is_(enabled))
    if delegatable is not None:
        is_delegatable = and_(
            eff_enabled.is_(True),
            func.coalesce(eff_mode, AgentDelegationMode.AUTO_ROUTABLE.value) != AgentDelegationMode.DISABLED.value,
        )
        conditions.append(is_delegatable if delegatable else ~is_delegatable)

    total = int(await db.scalar(select(func.count(AgentConfig.id)).where(*conditions)) or 0)
    offset = max(0, (page - 1) * page_size)
    if total == 0 or offset >= total:
        return AgentPageOut(items=[], total=total, page=page, page_size=page_size)

    order_clauses = (
        (eff_name.asc(), AgentConfig.id.asc())
        if delegatable is not None
        else (AgentConfig.is_system_default.desc(), AgentConfig.id.desc())
    )
    page_ids = [
        int(aid)
        for aid in (
            await db.scalars(
                select(AgentConfig.id)
                .where(*conditions)
                .order_by(*order_clauses)
                .offset(offset)
                .limit(page_size)
            )
        ).all()
    ]
    if not page_ids:
        return AgentPageOut(items=[], total=total, page=page, page_size=page_size)

    loaded_rows = {
        int(row.id): row
        for row in (await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(page_ids)))).all()
    }
    sliced_raw = [loaded_rows[aid] for aid in page_ids if aid in loaded_rows]
    serialized_dicts = await serialize_agents_batch(db, sliced_raw, actor_id=actor_id, actor=actor)

    if delegatable is None:
        return AgentPageOut(
            items=[AgentOut.model_validate(item) for item in serialized_dicts],
            total=total,
            page=page,
            page_size=page_size,
        )

    sliced_eff = [
        raw if raw.owner_id == actor_id else project_agent_for_consumer(raw, is_owner=False)
        for raw in sliced_raw
    ]
    model_ids = [eff.default_model_id for eff in sliced_eff if eff.default_model_id is not None]
    models_map = (
        {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(model_ids)))).all()}
        if model_ids
        else {}
    )
    provider_ids = sorted({m.provider_id for m in models_map.values() if m.provider_id})
    providers_map = (
        {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(provider_ids)))).all()}
        if provider_ids
        else {}
    )
    out_items: list[AgentOut] = []
    for eff_agent, data in zip(sliced_eff, serialized_dicts, strict=True):
        if eff_agent.default_model_id is None:
            data["selectable"] = True
            data["notice"] = None
        else:
            model = models_map.get(eff_agent.default_model_id)
            provider = providers_map.get(model.provider_id) if model is not None else None
            issue = check_model_eligibility(
                model,
                provider,
                max_output_tokens=eff_agent.max_output_tokens,
                thinking_mode=eff_agent.thinking_mode,
                requires_tools=False,
            )
            data["selectable"] = issue is None
            data["notice"] = issue[1] if issue is not None else None
        out_items.append(AgentOut.model_validate(data))
    return AgentPageOut(items=out_items, total=total, page=page, page_size=page_size)


async def update_agent_config(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentUpdateIn,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """使用 If-Match 乐观锁原子更新智能体草稿配置（允许任何智能体将 default_model_id 设为 null 跟随对话模型）。"""
    agent = await get_owned_agent(db, agent_id, actor_id, actor=actor)
    changes = body.model_dump(exclude_unset=True)
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)

    requested_skill_ids = changes.pop("skill_ids", None)
    if requested_skill_ids is None and "skill_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为空")
    selected_skill_bindings = (
        await validate_agent_skills(db, requested_skill_ids, actor_id, lock=False, principal_ctx=ctx)
        if requested_skill_ids is not None
        else None
    )

    requested_groups = changes.pop("mcp_connections", None)
    if requested_groups is None and "mcp_connections" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="连接选择不能为 null，请用空列表清除")
    existing_groups = await agent_mcp_connections(db, agent_id)
    grouped = await validate_agent_mcp_connections(db, requested_groups, actor_id, principal_ctx=ctx) if requested_groups is not None else None

    required = {
        "name",
        "system_prompt",
        "temperature",
        "thinking_mode",
        "tool_timeout_seconds",
        "enabled",
        "builtin_capabilities",
        "delegation_card",
        "tags",
        "prompt_variables",
        "fallback_model_ids",
    }
    if any(changes.get(name) is None for name in required & changes.keys()):
        raise CustomException(status_code=400, custom_code=10005, detail="必填配置不能为空")

    if "builtin_capabilities" in changes:
        changes["builtin_capabilities"] = [item.value for item in body.builtin_capabilities or ()]
    if "delegation_card" in changes and body.delegation_card is not None:
        changes["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())

    if agent.is_system_default:
        if changes.get("enabled") is False:
            raise CustomException(status_code=400, custom_code=10006, detail="个人默认主控智能体不可停用")
        if "builtin_capabilities" in changes and BuiltinCapability.SUBAGENT_DELEGATION.value not in changes["builtin_capabilities"]:
            raise CustomException(status_code=400, custom_code=10006, detail="个人默认主控智能体必须保留子代理委派能力")

    resolved_model_id = changes["default_model_id"] if "default_model_id" in changes else agent.default_model_id
    resolved_max_tokens = changes.get("max_output_tokens", agent.max_output_tokens)
    resolved_thinking = changes.get("thinking_mode", agent.thinking_mode)
    if resolved_model_id is not None and ({"default_model_id", "max_output_tokens", "thinking_mode"} & changes.keys() or changes.get("enabled") is True):
        await require_available_text_model(db, resolved_model_id, resolved_max_tokens, resolved_thinking, actor_id=actor_id, actor=actor)

    if {"default_model_id", "summary_model_id", "fallback_model_ids", "max_output_tokens", "thinking_mode"} & changes.keys():
        await _validate_auxiliary_models(
            db,
            default_model_id=resolved_model_id,
            summary_model_id=changes.get("summary_model_id", agent.summary_model_id),
            fallback_model_ids=changes.get("fallback_model_ids", agent.fallback_model_ids),
            max_output_tokens=resolved_max_tokens,
            thinking_mode=resolved_thinking,
            actor_id=actor_id,
            actor=actor,
        )

    selected_groups = grouped if grouped is not None else existing_groups
    if selected_groups and resolved_model_id is not None:
        current_model = await db.get(ModelCatalog, resolved_model_id)
        if current_model is None or ModelCapability.TOOLS not in effective_capabilities(current_model):
            raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")

    has_mutation = bool(changes) or selected_skill_bindings is not None or grouped is not None
    if has_mutation:
        where_clauses = [
            AgentConfig.id == agent_id,
            AgentConfig.owner_id == actor_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == expected_version,
        ]
        current_tid = actor.tenant_id if actor is not None else (agent.tenant_id or require_current_tenant_id())

        async def _do_update() -> None:
            result = await db.execute(
                update(AgentConfig).where(*where_clauses).values(**changes, version=AgentConfig.version + 1).execution_options(synchronize_session=False)
            )
            if result.rowcount != 1:
                await db.rollback()
                raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")
            if selected_skill_bindings is not None:
                await replace_agent_skills(db, agent.id, selected_skill_bindings, tenant_id=agent.tenant_id)
            if grouped is not None:
                await replace_agent_mcp_connections(db, agent.id, grouped, tenant_id=agent.tenant_id)
            audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id, tenant_id=current_tid)
            await db.commit()
            await db.refresh(agent)

        if agent.tenant_id is None:
            with system_cross_tenant_scope("update_platform_agent"):
                await _do_update()
        else:
            await _do_update()
    elif agent.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")
    return await serialize_agent(db, agent, actor_id=actor_id, actor=actor)


async def delete_agent_config(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
) -> None:
    """逻辑删除当前用户的 Agent，回收全部 ResourceGrant 授权，清空发布态并取消活动运行。"""
    agent = await get_owned_agent(db, agent_id, actor_id, actor=actor)
    if agent.is_system_default:
        raise CustomException(status_code=400, error_code="SYSTEM_DEFAULT_PROTECTED", detail="个人默认主控智能体不可删除")
    current_tid = actor.tenant_id if actor is not None else (agent.tenant_id or require_current_tenant_id())

    async def _do_delete() -> None:
        result = await db.execute(
            update(AgentConfig)
            .where(
                AgentConfig.id == agent_id,
                AgentConfig.owner_id == actor_id,
                AgentConfig.is_deleted == 0,
                AgentConfig.version == expected_version,
            )
            .values(
                is_deleted=1,
                enabled=False,
                published_version=None,
                published_snapshot=None,
                version=AgentConfig.version + 1,
            )
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")
        await revoke_all_grants_for_resource(db, resource_type=ResourceType.AGENT, resource_id=agent_id)
        active_runs = (
            await db.execute(
                select(AgentRun.id, AgentRun.owner_id).where(
                    AgentRun.agent_id == agent_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
            )
        ).all()
        for run_id, run_owner_id in active_runs:
            await request_cancel(db, run_id, run_owner_id)
        for listener in tuple(_AGENT_DELETED_LISTENERS.values()):
            await listener(db, agent_id)
        audit(db, "agent.deleted", actor_id=actor_id, target_id=agent_id, tenant_id=current_tid)
        await db.commit()

    if agent.tenant_id is None:
        with system_cross_tenant_scope("delete_platform_agent"):
            await _do_delete()
    else:
        await _do_delete()


async def inspect_agent_bindings_health(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """检查 Agent 绑定的 Skill 是否存在可升级的新版本（按调用者核准版本上限封顶）。"""
    await get_owned_agent(db, agent_id, actor_id)
    outdated_skills = await inspect_agent_skill_upgrades(db, agent_id, actor_id=actor_id, actor=actor)
    items = [AgentOutdatedBindingOut(**item) for item in outdated_skills]
    return AgentBindingsHealthOut(outdated_count=len(items), items=items).model_dump(mode="json")


async def upgrade_agent_bindings(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentBindingsUpgradeIn,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """将 Agent 已绑定的过期 Skill 一键升级至当前主体获准的最高有效版本。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    if agent.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")

    upgraded_skills = await upgrade_agent_skill_bindings(db, agent_id, actor_id=actor_id, actor=actor) if body.upgrade_skills else 0
    if upgraded_skills == 0:
        return {
            "upgraded_skills": 0,
            "agent": await serialize_agent(db, agent, actor_id=actor_id, actor=actor),
        }

    current_tid = actor.tenant_id if actor is not None else (agent.tenant_id or require_current_tenant_id())

    async def _do_upgrade() -> None:
        result = await db.execute(
            update(AgentConfig)
            .where(
                AgentConfig.id == agent_id,
                AgentConfig.is_deleted == 0,
                AgentConfig.version == expected_version,
            )
            .values(version=AgentConfig.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")
        audit(db, "agent.bindings_upgraded", actor_id=actor_id, target_id=agent_id, tenant_id=current_tid)
        await db.commit()
        await db.refresh(agent)

    if agent.tenant_id is None:
        with system_cross_tenant_scope("upgrade_platform_agent_bindings"):
            await _do_upgrade()
    else:
        await _do_upgrade()
    return {
        "upgraded_skills": upgraded_skills,
        "agent": await serialize_agent(db, agent, actor_id=actor_id, actor=actor),
    }


def _canonical_agent_snapshot_sha256(snapshot: dict[str, Any]) -> str:
    encoded = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


async def _build_agent_publish_snapshot(db: AsyncSession, agent: AgentConfig) -> dict[str, Any]:
    skills_map = await batch_agent_skill_bindings(db, [agent.id])
    mcps_map = await batch_agent_mcp_connection_outputs(db, [agent.id])
    return {
        "name": agent.name,
        "description": agent.description,
        "icon": agent.icon,
        "category": agent.category,
        "tags": list(agent.tags or ()),
        "system_prompt": agent.system_prompt or "",
        "welcome_message": agent.welcome_message,
        "default_model_id": agent.default_model_id,
        "summary_model_id": agent.summary_model_id,
        "fallback_model_ids": list(agent.fallback_model_ids or ()),
        "temperature": str(agent.temperature),
        "max_output_tokens": agent.max_output_tokens,
        "thinking_mode": agent.thinking_mode,
        "model_timeout_seconds": agent.model_timeout_seconds,
        "tool_timeout_seconds": agent.tool_timeout_seconds,
        "enabled": bool(agent.enabled),
        "builtin_capabilities": list(agent.builtin_capabilities or ()),
        "delegation_card": normalize_delegation_card(agent.delegation_card),
        "prompt_variables": list(agent.prompt_variables or ()),
        "skill_ids": [sid for sid, _ver in skills_map.get(agent.id, ())],
        "mcp_connections": mcps_map.get(agent.id, []),
    }


async def _validate_agent_grant_target(
    db: AsyncSession,
    tenant_id: int | None,
    resource_id: str,
) -> bool:
    """校验智能体授权目标必须存在、未删除、已启用、非个人默认主控智能体且非空间内置群助手。"""
    if not str(resource_id).isdecimal():
        return False
    agent = await db.scalar(
        select(AgentConfig).where(
            AgentConfig.id == int(resource_id),
            AgentConfig.is_deleted == 0,
            AgentConfig.enabled.is_(True),
            AgentConfig.is_system_default.is_(False),
            AgentConfig.space_id.is_(None),
        )
    )
    if agent is None:
        return False
    if tenant_id is None:
        return agent.tenant_id is None
    return agent.tenant_id in (tenant_id, None)


class AgentPublicationAdapter:
    """智能体资产发布生命周期适配器（快照固化、下架清空与模型/Skill/MCP 依赖预检告警）。"""

    async def inspect_asset(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> AssetPublicationMeta | None:
        agent = await db.scalar(
            select(AgentConfig).where(AgentConfig.id == int(resource_id), AgentConfig.is_deleted == 0)
        )
        if agent is None:
            return None
        is_publishable = True
        reason: str | None = None
        if agent.is_system_default:
            is_publishable = False
            reason = "个人默认主控智能体不支持对外发布"
        elif agent.space_id is not None:
            is_publishable = False
            reason = "协作空间内置群助手不支持对外发布"
        elif not agent.enabled:
            is_publishable = False
            reason = "智能体已停用，请先启用后再发布"
        has_unpublished = agent.published_version is not None and int(agent.version) != int(agent.published_version)
        return AssetPublicationMeta(
            resource_type=ResourceType.AGENT.value,
            resource_id=agent.id,
            tenant_id=agent.tenant_id,
            owner_id=agent.owner_id,
            name=agent.name,
            current_version=int(agent.version),
            published_version=int(agent.published_version) if agent.published_version is not None else None,
            has_unpublished_changes=has_unpublished,
            enabled=bool(agent.enabled),
            has_scripts=False,
            is_publishable=is_publishable,
            non_publishable_reason=reason,
        )

    async def capture_publish_snapshot(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> tuple[int, dict[str, Any], str]:
        agent = await db.scalar(
            select(AgentConfig).where(AgentConfig.id == int(resource_id), AgentConfig.is_deleted == 0)
        )
        if agent is None:
            raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
        snapshot = await _build_agent_publish_snapshot(db, agent)
        return int(agent.version), snapshot, _canonical_agent_snapshot_sha256(snapshot)

    async def commit_publication(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_version: int,
        snapshot: dict[str, Any] | None,
        snapshot_sha256: str | None,
    ) -> int:
        agent = await db.scalar(
            select(AgentConfig).where(AgentConfig.id == int(resource_id), AgentConfig.is_deleted == 0)
        )
        if agent is None:
            raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
        effective_snapshot = dict(snapshot) if snapshot is not None else await _build_agent_publish_snapshot(db, agent)
        if snapshot_sha256 is not None and _canonical_agent_snapshot_sha256(effective_snapshot) != snapshot_sha256:
            raise CustomException(status_code=409, error_code="SNAPSHOT_MISMATCH", detail="智能体发布快照完整性校验失败")
        published_ver = int(target_version)
        agent.published_version = published_ver
        agent.published_snapshot = effective_snapshot
        if agent.tenant_id is None:
            with system_cross_tenant_scope("commit_platform_agent_publication"):
                await db.flush()
        else:
            await db.flush()
        return published_ver

    async def clear_publication(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> None:
        agent = await db.scalar(
            select(AgentConfig).where(AgentConfig.id == int(resource_id), AgentConfig.is_deleted == 0)
        )
        if agent is None:
            return
        agent.published_version = None
        agent.published_snapshot = None
        if agent.tenant_id is None:
            with system_cross_tenant_scope("clear_platform_agent_publication"):
                await db.flush()
        else:
            await db.flush()

    async def inspect_publish_dependencies(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_tenant_id: int | None,
        grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        del grants
        agent = await db.scalar(
            select(AgentConfig).where(AgentConfig.id == int(resource_id), AgentConfig.is_deleted == 0)
        )
        if agent is None:
            return []
        warnings: list[dict[str, Any]] = []
        is_platform_publish = target_tenant_id is None

        if agent.default_model_id is not None:
            model = await db.get(ModelCatalog, int(agent.default_model_id))
            if model is None or model.is_deleted != 0 or model.status != 1:
                warnings.append(
                    {
                        "code": "MODEL_UNAVAILABLE",
                        "resource_type": ResourceType.MODEL.value,
                        "resource_id": int(agent.default_model_id),
                        "name": f"model#{agent.default_model_id}",
                        "message": "绑定的默认模型不存在或已停用，共享成员调用可能失败",
                    }
                )
            else:
                model_scopes = await compute_share_scopes(db, resource_type=ResourceType.MODEL, resource_ids=[model.id])
                _m_vis, m_scope = model_scopes.get(model.id, (Visibility.PRIVATE.value, "private"))
                if model.published_version is None or m_scope == "private":
                    warnings.append(
                        {
                            "code": "MODEL_UNPUBLISHED_OR_PRIVATE",
                            "resource_type": ResourceType.MODEL.value,
                            "resource_id": model.id,
                            "name": model.display_name,
                            "message": f"默认模型「{model.display_name}」尚未对外发布或无共享授权，建议同步发布或将智能体改为跟随对话模型",
                        }
                    )
                elif is_platform_publish and model.tenant_id is not None:
                    warnings.append(
                        {
                            "code": "MODEL_TENANT_SCOPED",
                            "resource_type": ResourceType.MODEL.value,
                            "resource_id": model.id,
                            "name": model.display_name,
                            "message": f"平台级智能体绑定了租户私有模型「{model.display_name}」，其他租户将无法使用该模型",
                        }
                    )

        skill_bindings = (await batch_agent_skill_bindings(db, [agent.id])).get(agent.id, ())
        skill_ids = [sid for sid, _ver in skill_bindings]
        if skill_ids:
            skill_states = await inspect_skills_publish_state(db, skill_ids)
            skill_scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=skill_ids)
            for sid in skill_ids:
                info = skill_states.get(sid)
                if info is None or info["is_deleted"] != 0 or not info["enabled"]:
                    warnings.append(
                        {
                            "code": "SKILL_UNAVAILABLE",
                            "resource_type": ResourceType.SKILL.value,
                            "resource_id": sid,
                            "name": info["name"] if info else f"skill#{sid}",
                            "message": f"绑定的技能「{info['name'] if info else sid}」不存在或已停用",
                        }
                    )
                    continue
                _s_vis, s_scope = skill_scopes.get(sid, (Visibility.PRIVATE.value, "private"))
                if info["published_version"] is None or s_scope == "private":
                    warnings.append(
                        {
                            "code": "SKILL_UNPUBLISHED_OR_PRIVATE",
                            "resource_type": ResourceType.SKILL.value,
                            "resource_id": sid,
                            "name": info["name"],
                            "message": f"绑定的技能「{info['name']}」处于未发布/私有状态，共享成员调用时将无法挂载该技能",
                        }
                    )
                elif is_platform_publish and info["tenant_id"] is not None:
                    warnings.append(
                        {
                            "code": "SKILL_TENANT_SCOPED",
                            "resource_type": ResourceType.SKILL.value,
                            "resource_id": sid,
                            "name": info["name"],
                            "message": f"平台级智能体绑定了租户级技能「{info['name']}」，其他租户将无法挂载该技能",
                        }
                    )

        mcp_bindings = (await batch_agent_mcp_connection_outputs(db, [agent.id])).get(agent.id, [])
        mcp_ids = [int(row["connection_id"]) for row in mcp_bindings if isinstance(row.get("connection_id"), int)]
        if mcp_ids:
            mcp_states = await inspect_mcp_connections_publish_state(db, mcp_ids)
            mcp_scopes = await compute_share_scopes(db, resource_type=ResourceType.MCP_CONNECTION, resource_ids=mcp_ids)
            for cid in mcp_ids:
                info = mcp_states.get(cid)
                if info is None or info["is_deleted"] != 0 or info["status"] != 1 or not info["enabled"]:
                    warnings.append(
                        {
                            "code": "MCP_UNAVAILABLE",
                            "resource_type": ResourceType.MCP_CONNECTION.value,
                            "resource_id": cid,
                            "name": info["name"] if info else f"mcp#{cid}",
                            "message": f"绑定的 MCP 连接「{info['name'] if info else cid}」不存在或已停用",
                        }
                    )
                    continue
                _c_vis, c_scope = mcp_scopes.get(cid, (Visibility.PRIVATE.value, "private"))
                if not info["has_published_snapshot"] or c_scope == "private":
                    warnings.append(
                        {
                            "code": "MCP_UNPUBLISHED_OR_PRIVATE",
                            "resource_type": ResourceType.MCP_CONNECTION.value,
                            "resource_id": cid,
                            "name": info["name"],
                            "message": f"绑定的 MCP 连接「{info['name']}」处于未发布/私有状态，共享成员调用时将无法使用其工具",
                        }
                    )
                elif is_platform_publish and info["tenant_id"] is not None:
                    warnings.append(
                        {
                            "code": "MCP_TENANT_SCOPED",
                            "resource_type": ResourceType.MCP_CONNECTION.value,
                            "resource_id": cid,
                            "name": info["name"],
                            "message": f"平台级智能体绑定了租户级 MCP 连接「{info['name']}」，其他租户将无法调用该连接",
                        }
                    )
                elif info["has_credentials"] and not info["share_credentials"] and not info["is_per_user"]:
                    warnings.append(
                        {
                            "code": "MCP_CREDENTIALS_NOT_SHARED",
                            "resource_type": ResourceType.MCP_CONNECTION.value,
                            "resource_id": cid,
                            "name": info["name"],
                            "message": f"绑定的静态凭据 MCP 连接「{info['name']}」未开启凭据共享，共享成员可能无法借用凭据",
                        }
                    )

        return warnings


async def _agent_execution_fact_provider(db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None:
    if not await can_execute_run_agent(db, run):
        return DomainExecutionFact(
            allowed=False,
            denial_reason=ToolAuthReason.AGENT_REVOKED,
            denial_message="关联智能体不可用或执行授权已撤销",
        )
    return DomainExecutionFact(allowed=True)


def register_agent_governance_plugins() -> None:
    """注册智能体域的资源授权目标校验钩子、发布生命周期适配器与执行授权事实提供方（API 与 Worker 对称调用）。"""
    register_grant_target_validator(ResourceType.AGENT.value, _validate_agent_grant_target)
    register_asset_publication_adapter(ResourceType.AGENT.value, AgentPublicationAdapter())
    register_run_execution_fact_provider("agent_access", _agent_execution_fact_provider)
