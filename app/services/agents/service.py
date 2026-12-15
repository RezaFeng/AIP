# -*- coding: utf-8 -*-
"""私有 Agent 配置生命周期、访问控制、委派名片规范化、提示词渲染与零 N+1 批量序列化服务。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date
from decimal import Decimal
import re
from typing import Any

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import Visibility
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.core.security import RequestActorContext
from app.core.tenant import require_current_tenant_id
from app.models.agent import AgentConfig
from app.models.auth import Admin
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
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    compute_share_scopes,
    has_resource_grant,
    principal_context_from_actor,
    resolve_principal_context,
    revoke_all_grants_for_resource,
    revoke_resource_grant,
    sync_tenant_visibility_grant,
    upsert_resource_grant,
)
from app.services.auth.hooks import register_grant_target_validator
from app.services.auth.identity import audit
from app.services.mcp.bindings import (
    agent_mcp_connections,
    batch_agent_mcp_connection_outputs,
    has_active_agent_mcp_bindings,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.providers.availability import check_model_eligibility, effective_capabilities
from app.services.runs.hooks import evaluate_run_execution_allowed
from app.services.runs.lifecycle import TERMINAL_STATES, request_cancel
from app.services.skills.bindings import (
    batch_agent_skill_bindings,
    has_active_agent_skills,
    inspect_agent_skill_upgrades,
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
_AGENT_DELETED_LISTENERS: dict[str, AgentDeletedListener] = {}

ALLOWED_PROMPT_VARIABLES: frozenset[str] = frozenset({"current_date", "user_name", "agent_name"})

DEFAULT_DELEGATION_CARD: dict[str, Any] = {
    "delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value,
    "when_to_use": None,
    "non_goals": None,
    "input_hint": None,
    "output_contract": None,
    "workspace_mode": AgentWorkspaceMode.SHARED.value,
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

    ws_raw = str(source.get("workspace_mode") or AgentWorkspaceMode.SHARED.value).strip()
    workspace_mode = ws_raw if ws_raw in _VALID_WORKSPACE_MODES else AgentWorkspaceMode.SHARED.value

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


async def can_invoke_agent(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> bool:
    """检查用户是否可发起调用：必须未删除且启用，非空间专属内置群助手，且为所有者或持有有效 ResourceGrant 授权。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or agent.space_id is not None or not bool(agent.enabled):
        return False
    if agent.owner_id == user_id:
        return True
    ctx = await _resolve_agent_ctx(
        db,
        user_id,
        tenant_id=agent.tenant_id,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
    return await has_resource_grant(db, ctx, ResourceType.AGENT, agent.id)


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
    """单次主键查询加载当前用户可调用的智能体：不存在/已删除/未授权返 404，已停用返 409。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or agent.space_id is not None:
        raise CustomException(status_code=404, custom_code=10002, detail=not_found_detail)
    if agent.owner_id != user_id:
        ctx = await _resolve_agent_ctx(
            db,
            user_id,
            tenant_id=agent.tenant_id,
            actor=actor,
            principal_ctx=principal_ctx,
            space_id=space_id,
        )
        if not await has_resource_grant(db, ctx, ResourceType.AGENT, agent.id):
            raise CustomException(status_code=404, custom_code=10002, detail=not_found_detail)
    if not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail=unavailable_detail)
    return agent


async def agent_requires_tools(db: AsyncSession, agent_id: int) -> bool:
    """判断智能体是否绑定了 Skill 或活跃 MCP 连接，从而要求模型具备工具调用能力。"""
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
    if agent.is_deleted != 0:
        return False
    ctx = await _resolve_agent_ctx(
        db,
        user_id,
        tenant_id=agent.tenant_id,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
    return await has_resource_grant(db, ctx, ResourceType.AGENT, agent.id)


def accessible_agent_filter(
    user_id: int,
    *,
    principal_ctx: GrantPrincipalContext | None = None,
):
    """返回可拼入 SQLAlchemy WHERE 子句的布尔表达式，筛选当前用户有权调用的启用智能体。"""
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
            AgentConfig.id.in_(granted_subq),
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
    _AGENT_DELETED_LISTENERS[name] = listener


async def serialize_agents_batch(db: AsyncSession, agents: Sequence[AgentConfig]) -> list[dict[str, Any]]:
    """批量序列化 Agent 列表：固定 3 次批量查询（Skill/MCP/ResourceGrant）+ 单次 Pydantic 校验，彻底消除 N+1。"""
    agent_list = list(agents)
    if not agent_list:
        return []
    agent_ids = [agent.id for agent in agent_list]
    skills_by_agent = await batch_agent_skill_bindings(db, agent_ids)
    mcps_by_agent = await batch_agent_mcp_connection_outputs(db, agent_ids)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.AGENT, resource_ids=agent_ids)
    serialized: list[dict[str, Any]] = []
    for agent in agent_list:
        vis, share_scope = scopes.get(agent.id, (Visibility.PRIVATE.value, "private"))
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
                "is_system_default": agent.is_system_default,
                "builtin_capabilities": list(agent.builtin_capabilities or ()),
                "delegation_card": normalize_delegation_card(agent.delegation_card),
                "prompt_variables": list(agent.prompt_variables or ()),
                "version": agent.version,
                "skill_ids": [sid for sid, _ver in skills_by_agent.get(agent.id, ())],
                "mcp_connections": mcps_by_agent.get(agent.id, []),
                "create_time": agent.create_time,
                "update_time": agent.update_time,
            }
        ).model_dump(mode="json")
        serialized.append(item)
    return serialized


async def serialize_agent(db: AsyncSession, agent: AgentConfig) -> dict[str, Any]:
    return (await serialize_agents_batch(db, [agent]))[0]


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
                delegation_card=normalize_delegation_card({"delegation_mode": AgentDelegationMode.DISABLED.value}),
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


async def get_owned_agent(db: AsyncSession, agent_id: int, owner_id: int) -> AgentConfig:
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
    return agent


async def create_agent_config(
    db: AsyncSession,
    actor_id: int,
    body: AgentCreateIn,
    *,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """验证模型与关联资源后创建智能体，并通过 ResourceGrant 同步可见性授权。"""
    model = await require_available_text_model(db, body.default_model_id, body.max_output_tokens, body.thinking_mode, actor_id=actor_id, actor=actor)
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
    if mcp_bindings and ModelCapability.TOOLS not in effective_capabilities(model):
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")

    payload = body.model_dump(exclude={"skill_ids", "mcp_connections", "visibility"})
    payload["builtin_capabilities"] = [item.value for item in body.builtin_capabilities]
    payload["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())
    agent = AgentConfig(
        owner_id=actor_id,
        **payload,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(agent)
    await db.flush()

    if body.visibility == Visibility.PUBLIC:
        tenant_id = actor.tenant_id if actor is not None else agent.tenant_id
        if actor is not None:
            await sync_tenant_visibility_grant(
                db,
                tenant_id=tenant_id,
                resource_type=ResourceType.AGENT,
                resource_id=agent.id,
                visibility=Visibility.PUBLIC.value,
                actor=actor,
            )
        else:
            await upsert_resource_grant(
                db,
                tenant_id=tenant_id,
                resource_type=ResourceType.AGENT,
                resource_id=agent.id,
                grantee_type=GranteeType.TENANT,
                grantee_id=str(tenant_id),
                granted_by_user_id=actor_id,
                skip_validators=True,
            )

    await replace_agent_skills(db, agent.id, skill_bindings)
    await replace_agent_mcp_connections(db, agent.id, mcp_bindings)
    audit(db, "agent.created", actor_id=actor_id, target_id=agent.id)
    await db.commit()
    await db.refresh(agent)
    return await serialize_agent(db, agent)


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
    """分页返回专职 Agent 配置（默认 mine 仅本人创建；public 已授权共享可用；usable 本人或已授权可用）。"""
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)
    granted_subq = authorized_resource_ids_subquery(ctx, ResourceType.AGENT)
    if scope == "public":
        scope_cond = and_(AgentConfig.id.in_(granted_subq), AgentConfig.enabled.is_(True))
    elif scope == "usable":
        await ensure_user_default_agent(db, actor_id)
        scope_cond = or_(
            AgentConfig.owner_id == actor_id,
            and_(
                AgentConfig.id.in_(granted_subq),
                AgentConfig.enabled.is_(True),
                AgentConfig.is_system_default.is_(False),
            ),
        )
    else:
        scope_cond = AgentConfig.owner_id == actor_id
    conditions = [
        scope_cond,
        AgentConfig.space_id.is_(None),
        AgentConfig.is_deleted == 0,
    ]
    if scope != "usable":
        conditions.append(AgentConfig.is_system_default.is_(False))
    if q and q.strip():
        pattern = f"%{q.strip().lower()}%"
        conditions.append(
            or_(
                func.lower(AgentConfig.name).like(pattern),
                func.lower(AgentConfig.description).like(pattern),
            )
        )
    if category and category.strip():
        conditions.append(AgentConfig.category == category.strip())
    if enabled is not None:
        conditions.append(AgentConfig.enabled.is_(enabled))

    if delegatable is None:
        total = await db.scalar(select(func.count()).select_from(AgentConfig).where(*conditions))
        items = list(
            (
                await db.scalars(
                    select(AgentConfig)
                    .where(*conditions)
                    .order_by(AgentConfig.is_system_default.desc(), AgentConfig.id.desc())
                    .offset((page - 1) * page_size)
                    .limit(page_size)
                )
            ).all()
        )
        serialized = [AgentOut.model_validate(item) for item in await serialize_agents_batch(db, items)]
        return AgentPageOut(items=serialized, total=int(total or 0), page=page, page_size=page_size)

    all_items = list((await db.scalars(select(AgentConfig).where(*conditions).order_by(AgentConfig.name, AgentConfig.id))).all())
    filtered: list[AgentConfig] = []
    for agent in all_items:
        mode = normalize_delegation_card(agent.delegation_card)["delegation_mode"]
        is_delegatable = agent.enabled and mode != AgentDelegationMode.DISABLED.value
        if is_delegatable == delegatable:
            filtered.append(agent)
    total = len(filtered)
    sliced = filtered[(page - 1) * page_size : page * page_size]
    serialized_dicts = await serialize_agents_batch(db, sliced)
    model_ids = [a.default_model_id for a in sliced if a.default_model_id is not None]
    models_map = {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(model_ids)))).all()} if model_ids else {}
    provider_ids = sorted({m.provider_id for m in models_map.values() if m.provider_id})
    providers_map = (
        {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(provider_ids)))).all()} if provider_ids else {}
    )
    out_items: list[AgentOut] = []
    for agent, data in zip(sliced, serialized_dicts, strict=True):
        model = models_map.get(agent.default_model_id) if agent.default_model_id is not None else None
        provider = providers_map.get(model.provider_id) if model is not None else None
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=agent.max_output_tokens,
            thinking_mode=agent.thinking_mode,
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
    """使用 If-Match 乐观锁原子更新智能体配置。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    changes = body.model_dump(exclude_unset=True)
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)

    requested_visibility = changes.pop("visibility", None)
    has_visibility_change = "visibility" in body.model_fields_set
    if has_visibility_change and requested_visibility is None:
        raise CustomException(status_code=400, custom_code=10005, detail="必填配置不能为空")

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
    if not agent.is_system_default:
        required.add("default_model_id")
    if any(changes.get(name) is None for name in required & changes.keys()):
        raise CustomException(status_code=400, custom_code=10005, detail="必填配置不能为空")

    if "builtin_capabilities" in changes:
        changes["builtin_capabilities"] = [item.value for item in body.builtin_capabilities or ()]
    if "delegation_card" in changes and body.delegation_card is not None:
        changes["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())

    if agent.is_system_default:
        if changes.get("enabled") is False:
            raise CustomException(status_code=400, custom_code=10006, detail="个人默认主控智能体不可停用")
        if has_visibility_change and str(requested_visibility) == Visibility.PUBLIC.value:
            raise CustomException(status_code=400, custom_code=10006, detail="个人默认主控智能体不支持设为全员公开")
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

    has_mutation = bool(changes) or has_visibility_change or selected_skill_bindings is not None or grouped is not None
    if has_mutation:
        where_clauses = [
            AgentConfig.id == agent_id,
            AgentConfig.owner_id == actor_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == expected_version,
        ]

        result = await db.execute(
            update(AgentConfig).where(*where_clauses).values(**changes, version=AgentConfig.version + 1).execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")

        if has_visibility_change:
            tenant_id = actor.tenant_id if actor is not None else agent.tenant_id
            vis_str = str(requested_visibility)
            if actor is not None:
                await sync_tenant_visibility_grant(
                    db,
                    tenant_id=tenant_id,
                    resource_type=ResourceType.AGENT,
                    resource_id=agent.id,
                    visibility=vis_str,
                    actor=actor,
                )
            elif vis_str == Visibility.PUBLIC.value:
                await upsert_resource_grant(
                    db,
                    tenant_id=tenant_id,
                    resource_type=ResourceType.AGENT,
                    resource_id=agent.id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id=str(tenant_id),
                    granted_by_user_id=actor_id,
                    skip_validators=True,
                )
            else:
                await revoke_resource_grant(
                    db,
                    resource_type=ResourceType.AGENT,
                    resource_id=agent.id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id=str(tenant_id),
                    actor_id=actor_id,
                )

        if selected_skill_bindings is not None:
            await replace_agent_skills(db, agent.id, selected_skill_bindings)
        if grouped is not None:
            await replace_agent_mcp_connections(db, agent.id, grouped)

        audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id)
        await db.commit()
        await db.refresh(agent)
    elif agent.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")
    return await serialize_agent(db, agent)


async def delete_agent_config(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    expected_version: int,
) -> None:
    """逻辑删除当前用户的 Agent，回收全部 ResourceGrant 授权，并取消该智能体尚未结束的活动运行。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    if agent.is_system_default:
        raise CustomException(status_code=400, error_code="SYSTEM_DEFAULT_PROTECTED", detail="个人默认主控智能体不可删除")
    result = await db.execute(
        update(AgentConfig)
        .where(
            AgentConfig.id == agent_id,
            AgentConfig.owner_id == actor_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == expected_version,
        )
        .values(is_deleted=1, enabled=False, version=AgentConfig.version + 1)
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
    audit(db, "agent.deleted", actor_id=actor_id, target_id=agent_id)
    await db.commit()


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
            "agent": await serialize_agent(db, agent),
        }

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

    audit(db, "agent.bindings_upgraded", actor_id=actor_id, target_id=agent_id)
    await db.commit()
    await db.refresh(agent)
    return {
        "upgraded_skills": upgraded_skills,
        "agent": await serialize_agent(db, agent),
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
    if tenant_id is not None and agent.tenant_id != tenant_id:
        return False
    return True


def register_agent_governance_plugins() -> None:
    """注册智能体域的资源授权目标校验钩子（API 与 Worker 对称调用）。"""
    register_grant_target_validator(ResourceType.AGENT.value, _validate_agent_grant_target)
