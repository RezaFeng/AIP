# -*- coding: utf-8 -*-
"""私有 Agent 配置生命周期、访问控制、委派名片规范化、提示词渲染与零 N+1 批量序列化服务。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from datetime import date
from decimal import Decimal
import hashlib
import json
import re
from typing import Any, Literal

from sqlalchemy import and_, case, cast, func, or_, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import Visibility
from app.core.enums.governance import ApprovalTicketKind, ApprovalTicketState, AssetOwnerScope, AssetPublishStatus, PermissionCode, ResourceType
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
import app.schemas.agent as asc
import app.services.auth.grants as gr
from app.services.auth.approvals import list_approval_tickets
from app.services.auth.authorization import DomainExecutionFact, evaluate_run_execution_allowed, register_run_execution_fact_provider
from app.services.auth.hooks import AssetPublicationMeta, register_asset_publication_adapter, register_grant_target_validator
from app.services.auth.identity import audit
import app.services.mcp.bindings as mcp_b
from app.services.providers.availability import check_model_eligibility, effective_capabilities
import app.services.skills.bindings as sk_b

SYSTEM_DEFAULT_AGENT_NAME = "Leader Agent"
SYSTEM_DEFAULT_AGENT_DESCRIPTION = "用户个人专属默认主控智能体，负责日常对话与多智能体任务编排。"
SYSTEM_DEFAULT_AGENT_WELCOME = "你好！我是 Leader Agent，可以直接为你解答问题，或输入 @ 指定专职智能体协作执行。"
SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT = (
    "你是 Loom 企业级智能体平台的用户个人专属默认主控智能体 Leader Agent，以专业、清晰、务实的风格优先直接、独立地解决用户问题；"
    "仅在用户显式 @ 指定、任务强命中专职智能体职责或确有必要隔离上下文时再协作调度子代理。"
)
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
_VALID_MODES = {i.value for i in AgentDelegationMode}
_VALID_WS = {i.value for i in AgentWorkspaceMode}
_ETAG_DETAIL, _NOT_FOUND_DETAIL = "智能体配置版本已变化，请刷新后重试", "智能体不存在"
_REQUIRED_UPDATE_FIELDS = frozenset(
    {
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
)
_PUBLISHED_SNAPSHOT_FIELDS: tuple[tuple[str, str], ...] = (
    ("name", "name"),
    ("description", "opt"),
    ("icon", "opt"),
    ("category", "opt"),
    ("tags", "list"),
    ("system_prompt", "str_empty"),
    ("welcome_message", "opt"),
    ("default_model_id", "int_opt"),
    ("summary_model_id", "int_opt"),
    ("fallback_model_ids", "int_list"),
    ("temperature", "decimal"),
    ("max_output_tokens", "opt"),
    ("thinking_mode", "str"),
    ("model_timeout_seconds", "opt"),
    ("tool_timeout_seconds", "int"),
    ("enabled", "enabled"),
    ("builtin_capabilities", "list"),
    ("delegation_card", "card"),
    ("prompt_variables", "list"),
)
_SNAPSHOT_KIND = dict(_PUBLISHED_SNAPSHOT_FIELDS)
_DEP_RULES: Mapping[str, tuple[ResourceType, str, str, str, str]] = {
    "MODEL": (
        ResourceType.MODEL,
        "model",
        "绑定的默认模型不存在或已停用，共享成员调用可能失败",
        "默认模型「{name}」尚未对外发布或无共享授权，建议同步发布或将智能体改为跟随对话模型",
        "平台级智能体绑定了租户私有模型「{name}」，其他租户将无法使用该模型",
    ),
    "SKILL": (
        ResourceType.SKILL,
        "skill",
        "绑定的技能「{raw_name}」不存在或已停用",
        "绑定的技能「{name}」处于未发布/私有状态，共享成员调用时将无法挂载该技能",
        "平台级智能体绑定了租户级技能「{name}」，其他租户将无法挂载该技能",
    ),
    "MCP": (
        ResourceType.MCP_CONNECTION,
        "mcp",
        "绑定的 MCP 连接「{raw_name}」不存在或已停用",
        "绑定的 MCP 连接「{name}」处于未发布/私有状态，共享成员调用时将无法使用其工具",
        "平台级智能体绑定了租户级 MCP 连接「{name}」，其他租户将无法调用该连接",
    ),
}


def _plat_scope(is_platform: bool, reason: str) -> AbstractContextManager[Any]:
    return system_cross_tenant_scope(reason) if is_platform else nullcontext()


def _not_found(detail: str = _NOT_FOUND_DETAIL) -> CustomException:
    return CustomException(status_code=404, custom_code=10002, detail=detail)


def _opt_text(value: Any, limit: int = 512) -> str | None:
    return (str(value).strip()[:limit] or None) if value is not None else None


def normalize_delegation_card(raw: Mapping[str, Any] | None) -> dict[str, Any]:
    src = dict(raw) if isinstance(raw, Mapping) else {}
    mode = str(src.get("delegation_mode") or AgentDelegationMode.AUTO_ROUTABLE.value).strip()
    ws = str(src.get("workspace_mode") or AgentWorkspaceMode.ISOLATED.value).strip()
    return {
        "delegation_mode": mode if mode in _VALID_MODES else AgentDelegationMode.AUTO_ROUTABLE.value,
        **{k: _opt_text(src.get(k)) for k in ("when_to_use", "non_goals", "input_hint", "output_contract")},
        "workspace_mode": ws if ws in _VALID_WS else AgentWorkspaceMode.ISOLATED.value,
    }


def resolve_direct_agent_workspace_mode(agent: AgentConfig, *, owner_id: int) -> str:
    if getattr(agent, "is_system_default", False):
        return AgentWorkspaceMode.SHARED.value
    mode = normalize_delegation_card(agent.delegation_card)["workspace_mode"]
    if mode in (AgentWorkspaceMode.READONLY.value, AgentWorkspaceMode.ISOLATED.value):
        return mode
    return AgentWorkspaceMode.ISOLATED.value if agent.owner_id != owner_id else AgentWorkspaceMode.SHARED.value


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
    parts = [f"- {target_ref} | 名称={name}"]
    if desc := _opt_text(description, limit=240):
        parts.append(f"职责={desc}")
    card = normalize_delegation_card(delegation_card) if delegation_card is not None else {}
    for key, label in (("when_to_use", "适用场景"), ("non_goals", "非职责"), ("input_hint", "输入提示"), ("output_contract", "交付规范")):
        if val := card.get(key):
            parts.append(f"{label}={val}")
    for seq, label in ((skills, "Skills"), (tools, "Tools"), (mcp_tools, "MCP")):
        if cleaned := [str(i).strip() for i in seq if str(i).strip()][:8]:
            parts.append(f"{label}={','.join(cleaned)}")
    return " | ".join(parts)


def render_agent_prompt(
    template: str, *, agent_name: str, user_name: str | None = None, current_date: str | None = None, enabled_variables: Sequence[str] | None = None
) -> str:
    if "{{" not in template:
        return template
    allowed = ALLOWED_PROMPT_VARIABLES & {str(v) for v in enabled_variables} if enabled_variables is not None else ALLOWED_PROMPT_VARIABLES
    if not allowed:
        return template
    ctx = {"current_date": current_date or date.today().isoformat(), "agent_name": agent_name, "user_name": user_name or "用户"}
    return _VAR_PATTERN.sub(lambda m: ctx[m.group(1)] if m.group(1) in allowed else m.group(0), template)


async def _resolve_agent_ctx(
    db: AsyncSession,
    user_id: int,
    *,
    tenant_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: gr.GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> gr.GrantPrincipalContext:
    if principal_ctx is not None:
        return principal_ctx
    if actor is not None:
        return gr.principal_context_from_actor(actor, space_id=space_id)
    return await gr.resolve_principal_context(
        db, tenant_id=tenant_id if tenant_id is not None else require_current_tenant_id(), user_id=user_id, space_id=space_id
    )


def is_agent_published(agent: AgentConfig | None) -> bool:
    return agent is not None and agent.published_version is not None and isinstance(agent.published_snapshot, Mapping)


def _snap_seq(agent: AgentConfig, key: str) -> Sequence[Any] | None:
    snap = agent.published_snapshot
    if not isinstance(snap, Mapping) or key not in snap:
        return None
    raw = snap.get(key)
    return raw if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)) else ()


def extract_published_agent_skill_ids(agent: AgentConfig) -> list[int] | None:
    return None if (raw := _snap_seq(agent, "skill_ids")) is None else [int(s) for s in raw if isinstance(s, int) and not isinstance(s, bool) and s > 0]


def extract_published_agent_mcp_connections(agent: AgentConfig) -> list[dict[str, Any]] | None:
    if (raw := _snap_seq(agent, "mcp_connections")) is None:
        return None
    return [
        {
            "connection_id": int(i["connection_id"]),
            "selection_mode": str(i.get("selection_mode") or "all"),
            "allowed_tool_names": list(i.get("allowed_tool_names") or ()),
            "approval_mode": str(i.get("approval_mode") or "inherit"),
        }
        for i in raw
        if isinstance(i, Mapping) and isinstance(i.get("connection_id"), int) and i["connection_id"] > 0
    ]


def _format_snapshot_fields(agent: AgentConfig, *, for_snapshot: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fn, kind in _PUBLISHED_SNAPSHOT_FIELDS:
        v = getattr(agent, fn)
        out[fn] = (
            list(v or ())
            if kind in ("list", "int_list")
            else normalize_delegation_card(v)
            if kind == "card"
            else (v or "")
            if for_snapshot and kind == "str_empty"
            else str(v)
            if for_snapshot and kind == "decimal"
            else bool(v)
            if for_snapshot and kind == "enabled"
            else v
        )
    return out


def _coerce_projected(snap: Mapping[str, Any], agent: AgentConfig, fname: str, kind: str) -> Any:
    in_snap, raw, fb = fname in snap, snap.get(fname), getattr(agent, fname)
    if kind in ("name", "str"):
        return str(raw or fb)
    if kind == "opt":
        return raw if in_snap else fb
    if kind == "list":
        return list(raw or ()) if in_snap else list(fb or ())
    if kind == "str_empty":
        return str(raw if in_snap else (fb or ""))
    if kind == "int_opt":
        v = raw if in_snap else fb
        return int(v) if isinstance(v, int) and not isinstance(v, bool) else None
    if kind == "int_list":
        return (
            [int(x) for x in raw if isinstance(x, int) and not isinstance(x, bool) and x > 0]
            if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes))
            else list(fb or ())
        )
    if kind == "decimal":
        try:
            return Decimal(str(snap.get(fname, fb)))
        except Exception:
            return fb
    if kind == "int":
        return int(raw or fb)
    if kind == "enabled":
        return bool(fb) and bool(snap.get(fname, True))
    return normalize_delegation_card(raw if in_snap else fb)


def project_agent_for_consumer(agent: AgentConfig, *, is_owner: bool) -> AgentConfig:
    """草稿/发布分离投影（SSOT）：所有者返回主列草稿，非所有者返回 published_snapshot 离线投影实体。"""
    if is_owner:
        return agent
    if not is_agent_published(agent):
        raise _not_found("智能体不存在或尚未发布")
    snap = agent.published_snapshot or {}
    assert agent.published_version is not None
    return AgentConfig(
        id=agent.id,
        tenant_id=agent.tenant_id,
        owner_id=agent.owner_id,
        is_system_default=agent.is_system_default,
        space_id=agent.space_id,
        version=int(agent.published_version),
        published_version=agent.published_version,
        published_snapshot=agent.published_snapshot,
        create_time=agent.create_time,
        update_time=agent.update_time,
        status=agent.status,
        is_deleted=agent.is_deleted,
        **{fn: _coerce_projected(snap, agent, fn, k) for fn, k in _PUBLISHED_SNAPSHOT_FIELDS},
    )


async def has_layered_agent_access(
    db: AsyncSession, ctx: gr.GrantPrincipalContext, agent: AgentConfig, *, effective_grants: Sequence[Any] | None = None
) -> bool:
    grants = list(effective_grants) if effective_grants is not None else await gr.load_effective_grants(db, ctx, ResourceType.AGENT, [agent.id])
    if not grants:
        return False
    if agent.tenant_id is not None:
        return any(getattr(g, "tenant_id", None) == ctx.tenant_id for g in grants)
    if not any(getattr(g, "tenant_id", -1) is None for g in grants):
        return False
    now = shanghai_now(naive=True)
    all_g = await gr.list_resource_grants(db, resource_type=ResourceType.AGENT, resource_id=agent.id)
    has_t = any(g.tenant_id == ctx.tenant_id and (g.expires_at is None or g.expires_at > now) for g in all_g)
    return (not has_t) or any(getattr(g, "tenant_id", None) == ctx.tenant_id for g in grants)


async def resolve_agent_for_actor(
    db: AsyncSession,
    agent_id: int,
    user_id: int,
    *,
    mode: Literal["own", "read", "invoke", "history"],
    actor: RequestActorContext | None = None,
    principal_ctx: gr.GrantPrincipalContext | None = None,
    space_id: str | None = None,
    not_found_detail: str = _NOT_FOUND_DETAIL,
    unavailable_detail: str = "智能体不可用",
) -> AgentConfig:
    if (agent := await db.get(AgentConfig, agent_id)) is None or (mode != "history" and (agent.is_deleted != 0 or agent.space_id is not None)):
        raise _not_found(not_found_detail)
    if agent.owner_id == user_id:
        if mode == "own" and agent.tenant_id is None and actor is not None and not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可修改或删除平台级智能体")
        if mode == "invoke" and not agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail=unavailable_detail)
        return agent
    if mode == "own" or agent.is_deleted != 0 or (mode == "read" and agent.is_system_default) or not is_agent_published(agent):
        raise _not_found(not_found_detail)
    ctx = await _resolve_agent_ctx(
        db, user_id, tenant_id=None if mode == "read" else agent.tenant_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id
    )
    if not await has_layered_agent_access(db, ctx, agent):
        raise _not_found(not_found_detail)
    if mode == "invoke":
        agent = project_agent_for_consumer(agent, is_owner=False)
        if not agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail=unavailable_detail)
    return agent


async def _can_resolve(db: AsyncSession, agent_id: int, user_id: int, mode: Literal["invoke", "history"], **kw: Any) -> bool:
    try:
        await resolve_agent_for_actor(db, agent_id, user_id, mode=mode, **kw)
        return True
    except CustomException:
        return False


async def can_invoke_agent(db: AsyncSession, agent_id: int, user_id: int, **kw: Any) -> bool:
    return await _can_resolve(db, agent_id, user_id, "invoke", **kw)


async def can_read_agent_history(db: AsyncSession, agent_id: int, user_id: int, **kw: Any) -> bool:
    return await _can_resolve(db, agent_id, user_id, "history", **kw)


async def load_invokable_agent(db: AsyncSession, agent_id: int, user_id: int, **kw: Any) -> AgentConfig:
    return await resolve_agent_for_actor(db, agent_id, user_id, mode="invoke", **kw)


async def get_owned_agent(db: AsyncSession, agent_id: int, owner_id: int, *, actor: RequestActorContext | None = None) -> AgentConfig:
    return await resolve_agent_for_actor(db, agent_id, owner_id, mode="own", actor=actor)


async def get_readable_agent(db: AsyncSession, agent_id: int, actor_id: int, *, actor: RequestActorContext | None = None) -> AgentConfig:
    return await resolve_agent_for_actor(db, agent_id, actor_id, mode="read", actor=actor)


async def can_access_run_agent(db: AsyncSession, agent_id: int | None, user_id: int, *, space_id: str | None = None) -> bool:
    return agent_id is None or await can_read_agent_history(db, agent_id, user_id, space_id=space_id)


async def can_execute_run_agent(db: AsyncSession, run: AgentRun) -> bool:
    allowed = await evaluate_run_execution_allowed(db, run)
    return allowed if allowed is not None else await can_access_run_agent(db, run.agent_id, run.owner_id, space_id=run.space_id)


async def agent_requires_tools(db: AsyncSession, agent_id: int, *, agent: AgentConfig | None = None, actor_id: int | None = None) -> bool:
    if agent is not None and actor_id is not None and agent.owner_id != actor_id and is_agent_published(agent):
        pub_s, pub_m = extract_published_agent_skill_ids(agent), extract_published_agent_mcp_connections(agent)
        return (bool(pub_s) if pub_s is not None else await sk_b.has_active_agent_skills(db, agent_id)) or (
            bool(pub_m) if pub_m is not None else await mcp_b.has_active_agent_mcp_bindings(db, agent_id)
        )
    return await sk_b.has_active_agent_skills(db, agent_id) or await mcp_b.has_active_agent_mcp_bindings(db, agent_id)


def accessible_agent_filter(user_id: int, *, principal_ctx: gr.GrantPrincipalContext | None = None):
    ctx = principal_ctx or gr.GrantPrincipalContext(tenant_id=require_current_tenant_id(), user_id=user_id)
    subq = gr.authorized_resource_ids_subquery(ctx, ResourceType.AGENT)
    return and_(
        AgentConfig.is_deleted == 0,
        AgentConfig.space_id.is_(None),
        AgentConfig.enabled.is_(True),
        or_(
            AgentConfig.owner_id == user_id,
            and_(AgentConfig.id.in_(subq), AgentConfig.published_version.is_not(None), AgentConfig.published_snapshot.is_not(None)),
        ),
    )


def register_agent_deleted_listener(name: str, listener: AgentDeletedListener) -> None:
    _AGENT_DELETED_LISTENERS.register(name, listener)


def unregister_agent_deleted_listener(name: str) -> None:
    _AGENT_DELETED_LISTENERS.unregister(name)


async def _pending_agent_ticket_ids(db: AsyncSession, actor: RequestActorContext | None) -> dict[int, str]:
    if actor is None:
        return {}
    all_scope = actor.is_platform_admin or any(
        actor.has_permission(p) for p in (PermissionCode.AUDIT_READ, PermissionCode.TENANT_MANAGE, PermissionCode.APPROVAL_REVIEW)
    )
    tickets, _ = await list_approval_tickets(
        db,
        actor=actor,
        scope="all" if all_scope else "mine",
        state=ApprovalTicketState.PENDING,
        ticket_kind=ApprovalTicketKind.AGENT_PUBLISH,
        page=1,
        page_size=200,
    )
    return {int(t.resource_id): t.id for t in reversed(tickets) if t.resource_id is not None}


async def serialize_agents_batch(
    db: AsyncSession, agents: Sequence[AgentConfig], *, actor_id: int | None = None, actor: RequestActorContext | None = None
) -> list[dict[str, Any]]:
    agent_list = list(agents)
    if not agent_list:
        return []
    eff_aid, ids = (actor.user_id if actor is not None else actor_id), [a.id for a in agent_list]
    skills_by, mcps_by = await sk_b.batch_agent_skill_bindings(db, ids), await mcp_b.batch_agent_mcp_connection_outputs(db, ids)
    scopes, pending_map = await gr.compute_share_scopes(db, resource_type=ResourceType.AGENT, resource_ids=ids), await _pending_agent_ticket_ids(db, actor)
    out: list[dict[str, Any]] = []
    for raw in agent_list:
        is_owner = eff_aid is None or raw.owner_id == eff_aid
        ds, dm = [sid for sid, _v in skills_by.get(raw.id, ())], mcps_by.get(raw.id, [])
        if is_owner:
            agent, skill_ids, mcp_conns = raw, ds, dm
        else:
            agent = project_agent_for_consumer(raw, is_owner=False)
            ss, sm = extract_published_agent_skill_ids(raw), extract_published_agent_mcp_connections(raw)
            skill_ids, mcp_conns = (ss if ss is not None else ds), (sm if sm is not None else dm)
        vis, share_scope = scopes.get(raw.id, (Visibility.PRIVATE.value, "private"))
        pub_ver = int(raw.published_version) if raw.published_version is not None else None
        can_edit = bool(actor.is_platform_admin) if (raw.tenant_id is None and actor is not None) else is_owner
        can_grant = bool(actor is not None and (actor.is_platform_admin or actor.has_permission(PermissionCode.AGENT_GRANT)))
        can_publish = (not raw.is_system_default and raw.space_id is None) and (can_edit or can_grant)
        has_unpub = bool(pub_ver is not None and int(raw.version) != pub_ver) if (is_owner or can_edit) else False
        pid = pending_map.get(raw.id) if (is_owner or can_publish) else None
        pub_st = (
            AssetPublishStatus.PENDING_APPROVAL
            if pid is not None
            else AssetPublishStatus.DRAFT
            if pub_ver is None
            else AssetPublishStatus.PUBLISHED_WITH_DRAFT
            if has_unpub
            else AssetPublishStatus.PUBLISHED
        )
        data = {
            **_format_snapshot_fields(agent),
            "id": agent.id,
            "owner_id": agent.owner_id,
            "visibility": vis,
            "share_scope": share_scope,
            "owner_scope": (AssetOwnerScope.PLATFORM if raw.tenant_id is None else AssetOwnerScope.TENANT).value,
            "publish_status": pub_st.value,
            "published_version": pub_ver,
            "has_unpublished_changes": has_unpub,
            "pending_ticket_id": pid,
            "can_edit": can_edit,
            "can_publish": can_publish,
            "can_grant": can_grant,
            "is_system_default": agent.is_system_default,
            "version": agent.version,
            "skill_ids": skill_ids,
            "mcp_connections": mcp_conns,
            "create_time": agent.create_time,
            "update_time": agent.update_time,
        }
        out.append(asc.AgentOut.model_validate(data).model_dump(mode="json"))
    return out


async def serialize_agent(db: AsyncSession, agent: AgentConfig, *, actor_id: int | None = None, actor: RequestActorContext | None = None) -> dict[str, Any]:
    return (await serialize_agents_batch(db, [agent], actor_id=actor_id, actor=actor))[0]


async def require_available_text_model(
    db: AsyncSession,
    model_id: int,
    max_output_tokens: int | None,
    thinking_mode: str = ModelThinkingMode.AUTO,
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: gr.GrantPrincipalContext | None = None,
) -> ModelCatalog:
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    if (issue := check_model_eligibility(model, provider, max_output_tokens=max_output_tokens, thinking_mode=thinking_mode, requires_tools=False)) is not None:
        raise CustomException(
            status_code=409,
            error_code="MODEL_UNAVAILABLE",
            detail=issue[1],
            data={"reason": model.availability_failure} if (model is not None and model.availability_failure) else None,
        )
    assert model is not None
    if model.tenant_id is None:
        ctx = (
            principal_ctx
            if principal_ctx is not None
            else gr.principal_context_from_actor(actor)
            if actor is not None
            else await gr.resolve_principal_context(db, tenant_id=require_current_tenant_id(), user_id=actor_id)
            if actor_id is not None
            else gr.GrantPrincipalContext(tenant_id=require_current_tenant_id(), user_id=0)
        )
        if not ctx.is_platform_admin and not await gr.has_resource_grant(db, ctx, ResourceType.MODEL, model.id):
            raise CustomException(status_code=403, error_code="MODEL_ACCESS_DENIED", detail="当前租户或用户未获授权使用该平台共享模型")
    return model


async def _validate_agent_models(
    db: AsyncSession,
    *,
    default_model_id: int | None,
    summary_model_id: int | None,
    fallback_model_ids: Sequence[int] | None,
    max_output_tokens: int | None,
    thinking_mode: str,
    check_default: bool,
    check_aux: bool,
    has_mcps: bool,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
) -> None:
    model = (
        await require_available_text_model(db, default_model_id, max_output_tokens, thinking_mode, actor_id=actor_id, actor=actor)
        if (check_default and default_model_id is not None)
        else None
    )
    if check_aux:
        if summary_model_id is not None:
            await require_available_text_model(db, summary_model_id, None, ModelThinkingMode.AUTO, actor_id=actor_id, actor=actor)
        for fid in fallback_model_ids or ():
            if default_model_id is not None and fid == default_model_id:
                raise CustomException(status_code=400, custom_code=10005, detail="备选模型不能与默认模型相同")
            await require_available_text_model(db, fid, max_output_tokens, thinking_mode, actor_id=actor_id, actor=actor)
    if has_mcps and default_model_id is not None:
        cur = model if model is not None else await db.get(ModelCatalog, default_model_id)
        if cur is None or ModelCapability.TOOLS not in effective_capabilities(cur):
            raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")


async def _find_default_agent(db: AsyncSession, owner_id: int, tenant_id: int | None = None) -> AgentConfig | None:
    conds = [
        AgentConfig.owner_id == owner_id,
        AgentConfig.is_system_default.is_(True),
        AgentConfig.space_id.is_(None),
        AgentConfig.is_deleted == 0,
        *([AgentConfig.tenant_id == tenant_id] if tenant_id is not None else []),
    ]
    return await db.scalar(select(AgentConfig).where(*conds).order_by(AgentConfig.id.asc()).limit(1))


async def ensure_system_default_agent(
    db: AsyncSession, *, owner_id: int | None = None, fallback_owner_id: int = 0, tenant_id: int | None = None
) -> AgentConfig | None:
    tid, target = int(tenant_id) if tenant_id is not None else require_current_tenant_id(), int(owner_id) if owner_id is not None else int(fallback_owner_id)
    if target <= 0:
        first: AgentConfig | None = None
        for uid in (await db.scalars(select(Admin.id).where(Admin.is_deleted == 0, Admin.status == 1).order_by(Admin.id.asc()))).all():
            first = first or await ensure_system_default_agent(db, owner_id=int(uid), tenant_id=tid)
        return first
    if (existing := await _find_default_agent(db, target, tid)) is not None:
        return existing
    card = normalize_delegation_card({"delegation_mode": AgentDelegationMode.DISABLED.value, "workspace_mode": AgentWorkspaceMode.SHARED.value})
    try:
        async with db.begin_nested():
            agent = AgentConfig(
                tenant_id=tid,
                owner_id=target,
                name=SYSTEM_DEFAULT_AGENT_NAME,
                description=SYSTEM_DEFAULT_AGENT_DESCRIPTION,
                icon="sparkles",
                category="平台主控",
                tags=["主控", "默认"],
                system_prompt=SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT,
                welcome_message=SYSTEM_DEFAULT_AGENT_WELCOME,
                fallback_model_ids=[],
                temperature=Decimal("0.70"),
                thinking_mode=ModelThinkingMode.AUTO,
                tool_timeout_seconds=60,
                enabled=True,
                is_system_default=True,
                delegation_card=card,
                prompt_variables=[],
                builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value, BuiltinCapability.SUBAGENT_DELEGATION.value],
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(agent)
            await db.flush()
            await sk_b.bind_default_platform_skills(db, agent_id=int(agent.id), owner_id=target, tenant_id=tid)
            return agent
    except IntegrityError:
        if (existing := await _find_default_agent(db, target, tid)) is not None:
            return existing
        raise


async def bind_skill_to_system_default_agents(db: AsyncSession, skill_id: int) -> int:
    with system_cross_tenant_scope("bind_skill_to_system_default_agents"):
        rows = (
            await db.execute(
                select(AgentConfig.id, AgentConfig.tenant_id)
                .where(
                    AgentConfig.is_system_default.is_(True),
                    AgentConfig.space_id.is_(None),
                    AgentConfig.is_deleted == 0,
                    AgentConfig.tenant_id.is_not(None),
                )
                .order_by(AgentConfig.id.asc())
            )
        ).all()
    bound = 0
    for aid, tid in rows:
        if tid is not None:
            bound += await sk_b.ensure_agent_skill_bindings(db, agent_id=int(aid), skill_ids=[skill_id], tenant_id=int(tid))
    return bound


async def ensure_user_default_agent(db: AsyncSession, user_id: int, *, tenant_id: int | None = None) -> AgentConfig:
    if user_id <= 0:
        raise ValueError("user_id 必须为正整数")
    agent = await ensure_system_default_agent(db, owner_id=user_id, tenant_id=tenant_id)
    assert agent is not None
    return agent


async def _load_or_init_default_agent(db: AsyncSession, owner_id: int) -> AgentConfig:
    if (agent := await _find_default_agent(db, owner_id)) is None:
        agent = await ensure_user_default_agent(db, owner_id)
        await db.commit()
        await db.refresh(agent)
    return agent


async def get_default_agent_summary(db: AsyncSession, actor: Admin) -> asc.DefaultAgentSummaryOut:
    a = await _load_or_init_default_agent(db, actor.id)
    return asc.DefaultAgentSummaryOut(
        id=a.id,
        name=a.name,
        description=a.description,
        welcome_message=a.welcome_message,
        default_model_id=a.default_model_id,
        is_system_default=True,
        enabled=a.enabled,
        can_edit=True,
        version=a.version,
        config=asc.AgentOut.model_validate(await serialize_agent(db, a)),
    )


async def update_default_agent_config(db: AsyncSession, actor_id: int, body: asc.AgentUpdateIn, *, expected_version: int) -> dict[str, Any]:
    return await update_agent_config(db, (await _load_or_init_default_agent(db, actor_id)).id, actor_id, body, expected_version=expected_version)


async def _bump_agent_version(db: AsyncSession, agent_id: int, expected_version: int, values: Mapping[str, Any], *, owner_id: int | None = None) -> None:
    conds = [
        AgentConfig.id == agent_id,
        AgentConfig.is_deleted == 0,
        AgentConfig.version == expected_version,
        *([AgentConfig.owner_id == owner_id] if owner_id is not None else []),
    ]
    if (
        await db.execute(update(AgentConfig).where(*conds).values(**values, version=AgentConfig.version + 1).execution_options(synchronize_session=False))
    ).rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_ETAG_DETAIL)


async def create_agent_config(db: AsyncSession, actor_id: int, body: asc.AgentCreateIn, *, actor: RequestActorContext | None = None) -> dict[str, Any]:
    is_plat = body.scope == AssetOwnerScope.PLATFORM
    if is_plat and (actor is None or not actor.is_platform_admin):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可创建平台级智能体")
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)
    skill_b = await sk_b.validate_agent_skills(db, body.skill_ids, actor_id, lock=False, principal_ctx=ctx)
    mcp_bindings = await mcp_b.validate_agent_mcp_connections(db, [g.model_dump() for g in body.mcp_connections], actor_id, principal_ctx=ctx)
    await _validate_agent_models(
        db,
        default_model_id=body.default_model_id,
        summary_model_id=body.summary_model_id,
        fallback_model_ids=body.fallback_model_ids,
        max_output_tokens=body.max_output_tokens,
        thinking_mode=body.thinking_mode,
        check_default=True,
        check_aux=True,
        has_mcps=bool(mcp_bindings),
        actor_id=actor_id,
        actor=actor,
    )
    cur_tid = actor.tenant_id if actor is not None else require_current_tenant_id()
    target_tid = None if is_plat else cur_tid
    payload = {
        **body.model_dump(exclude={"skill_ids", "mcp_connections", "scope"}),
        "builtin_capabilities": [i.value for i in body.builtin_capabilities],
        "delegation_card": normalize_delegation_card(body.delegation_card.model_dump()),
    }
    agent = AgentConfig(tenant_id=target_tid, owner_id=actor_id, **payload, version=1, is_deleted=0, status=1)
    with _plat_scope(is_plat, "create_platform_agent"):
        db.add(agent)
        await db.flush()
        await sk_b.replace_agent_skills(db, agent.id, skill_b, tenant_id=target_tid)
        await mcp_b.replace_agent_mcp_connections(db, agent.id, mcp_bindings, tenant_id=target_tid)
        audit(db, "agent.created", actor_id=actor_id, target_id=agent.id, tenant_id=cur_tid)
        await db.commit()
        await db.refresh(agent)
    return await serialize_agent(db, agent, actor_id=actor_id, actor=actor)


def _agent_effective_columns(actor_id: int, dialect_name: str) -> tuple[Any, Any, Any, Any, Any]:
    is_owner, snap = AgentConfig.owner_id == actor_id, AgentConfig.published_snapshot
    has_key = (lambda k: func.jsonb_exists(cast(snap, JSONB), k)) if dialect_name == "postgresql" else (lambda k: func.json_type(snap, f"$.{k}").is_not(None))

    def _proj(key: str) -> Any:
        col, kind = getattr(AgentConfig, key), _SNAPSHOT_KIND[key]
        if kind == "name":
            return case((is_owner, col), else_=func.coalesce(func.nullif(snap[key].as_string(), ""), col))
        if kind == "enabled":
            return case((is_owner, col), else_=and_(col.is_(True), func.coalesce(snap[key].as_boolean(), True).is_(True)))
        if kind == "card":
            dm = func.coalesce(func.trim(col["delegation_mode"].as_string()), AgentDelegationMode.AUTO_ROUTABLE.value)
            sm = func.coalesce(func.trim(snap[(key, "delegation_mode")].as_string()), AgentDelegationMode.AUTO_ROUTABLE.value)
            return case((is_owner, dm), (has_key(key), sm), else_=dm)
        return case((is_owner, col), (has_key(key), snap[key].as_string()), else_=col)

    return _proj("name"), _proj("description"), _proj("category"), _proj("enabled"), _proj("delegation_card")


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
) -> asc.AgentPageOut:
    ctx = await _resolve_agent_ctx(db, actor_id, actor=actor)
    dialect = db.get_bind().dialect.name if db.get_bind() is not None else "sqlite"
    eff_name, eff_desc, eff_cat, eff_en, eff_mode = _agent_effective_columns(actor_id, dialect)
    pub = and_(
        gr.layered_resource_access_filter(ctx, ResourceType.AGENT, AgentConfig.id, AgentConfig.tenant_id),
        AgentConfig.enabled.is_(True),
        AgentConfig.published_version.is_not(None),
        AgentConfig.published_snapshot.is_not(None),
        or_(AgentConfig.owner_id == actor_id, func.coalesce(AgentConfig.published_snapshot["enabled"].as_boolean(), True).is_(True)),
    )
    if scope == "usable":
        await ensure_user_default_agent(db, actor_id)
    scope_cond: Any = (
        pub
        if scope == "public"
        else or_(AgentConfig.owner_id == actor_id, and_(pub, AgentConfig.is_system_default.is_(False)))
        if scope == "usable"
        else AgentConfig.owner_id == actor_id
    )
    conds: list[Any] = [
        scope_cond,
        AgentConfig.space_id.is_(None),
        AgentConfig.is_deleted == 0,
        *([AgentConfig.is_system_default.is_(False)] if scope != "usable" else []),
    ]
    if q and (ql := q.strip().lower()):
        conds.append(
            or_(func.lower(func.coalesce(eff_name, "")).contains(ql, autoescape=True), func.lower(func.coalesce(eff_desc, "")).contains(ql, autoescape=True))
        )
    if category and category.strip():
        conds.append(eff_cat == category.strip())
    if enabled is not None:
        conds.append(eff_en.is_(enabled))
    if delegatable is not None:
        is_del = and_(eff_en.is_(True), func.coalesce(eff_mode, AgentDelegationMode.AUTO_ROUTABLE.value) != AgentDelegationMode.DISABLED.value)
        conds.append(is_del if delegatable else ~is_del)
    total = int(await db.scalar(select(func.count(AgentConfig.id)).where(*conds)) or 0)
    offset = max(0, (page - 1) * page_size)
    if total == 0 or offset >= total:
        return asc.AgentPageOut(items=[], total=total, page=page, page_size=page_size)
    order = (eff_name.asc(), AgentConfig.id.asc()) if delegatable is not None else (AgentConfig.is_system_default.desc(), AgentConfig.id.desc())
    page_ids = [int(aid) for aid in (await db.scalars(select(AgentConfig.id).where(*conds).order_by(*order).offset(offset).limit(page_size))).all()]
    if not page_ids:
        return asc.AgentPageOut(items=[], total=total, page=page, page_size=page_size)
    loaded = {int(r.id): r for r in (await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(page_ids)))).all()}
    sliced = [loaded[aid] for aid in page_ids if aid in loaded]
    serialized = await serialize_agents_batch(db, sliced, actor_id=actor_id, actor=actor)
    if delegatable is not None:
        effs = [r if r.owner_id == actor_id else project_agent_for_consumer(r, is_owner=False) for r in sliced]
        mids = [e.default_model_id for e in effs if e.default_model_id is not None]
        models = {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(mids)))).all()} if mids else {}
        pids = sorted({m.provider_id for m in models.values() if m.provider_id})
        provs = {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(pids)))).all()} if pids else {}
        for eff_a, data in zip(effs, serialized, strict=True):
            if eff_a.default_model_id is None:
                data["selectable"], data["notice"] = True, None
            else:
                m = models.get(eff_a.default_model_id)
                issue = check_model_eligibility(
                    m,
                    provs.get(m.provider_id) if m else None,
                    max_output_tokens=eff_a.max_output_tokens,
                    thinking_mode=eff_a.thinking_mode,
                    requires_tools=False,
                )
                data["selectable"], data["notice"] = (issue is None), (issue[1] if issue else None)
    return asc.AgentPageOut(items=[asc.AgentOut.model_validate(i) for i in serialized], total=total, page=page, page_size=page_size)


async def update_agent_config(
    db: AsyncSession, agent_id: int, actor_id: int, body: asc.AgentUpdateIn, *, expected_version: int, actor: RequestActorContext | None = None
) -> dict[str, Any]:
    agent = await get_owned_agent(db, agent_id, actor_id, actor=actor)
    changes, ctx = body.model_dump(exclude_unset=True), await _resolve_agent_ctx(db, actor_id, actor=actor)
    req_s, req_g = changes.pop("skill_ids", None), changes.pop("mcp_connections", None)
    if req_s is None and "skill_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为空")
    if req_g is None and "mcp_connections" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="连接选择不能为 null，请用空列表清除")
    skill_b = await sk_b.validate_agent_skills(db, req_s, actor_id, lock=False, principal_ctx=ctx) if req_s is not None else None
    existing_g = await mcp_b.agent_mcp_connections(db, agent_id)
    grouped = await mcp_b.validate_agent_mcp_connections(db, req_g, actor_id, principal_ctx=ctx) if req_g is not None else None
    if any(changes.get(n) is None for n in _REQUIRED_UPDATE_FIELDS & changes.keys()):
        raise CustomException(status_code=400, custom_code=10005, detail="必填配置不能为空")
    if "builtin_capabilities" in changes:
        changes["builtin_capabilities"] = [i.value for i in body.builtin_capabilities or ()]
    if "delegation_card" in changes and body.delegation_card is not None:
        changes["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())
    if agent.is_system_default and changes.get("enabled") is False:
        raise CustomException(status_code=400, custom_code=10006, detail="个人默认主控智能体不可停用")
    if agent.is_system_default and "builtin_capabilities" in changes and BuiltinCapability.SUBAGENT_DELEGATION.value not in changes["builtin_capabilities"]:
        raise CustomException(status_code=400, custom_code=10006, detail="个人默认主控智能体必须保留子代理委派能力")
    resolved_mid = changes["default_model_id"] if "default_model_id" in changes else agent.default_model_id
    await _validate_agent_models(
        db,
        default_model_id=resolved_mid,
        summary_model_id=changes.get("summary_model_id", agent.summary_model_id),
        fallback_model_ids=changes.get("fallback_model_ids", agent.fallback_model_ids),
        max_output_tokens=changes.get("max_output_tokens", agent.max_output_tokens),
        thinking_mode=changes.get("thinking_mode", agent.thinking_mode),
        check_default=bool({"default_model_id", "max_output_tokens", "thinking_mode"} & changes.keys() or changes.get("enabled") is True),
        check_aux=bool({"default_model_id", "summary_model_id", "fallback_model_ids", "max_output_tokens", "thinking_mode"} & changes.keys()),
        has_mcps=bool(grouped if grouped is not None else existing_g),
        actor_id=actor_id,
        actor=actor,
    )
    if changes or skill_b is not None or grouped is not None:
        cur_tid = actor.tenant_id if actor is not None else (agent.tenant_id or require_current_tenant_id())
        with _plat_scope(agent.tenant_id is None, "update_platform_agent"):
            await _bump_agent_version(db, agent_id, expected_version, changes, owner_id=actor_id)
            if skill_b is not None:
                await sk_b.replace_agent_skills(db, agent.id, skill_b, tenant_id=agent.tenant_id)
            if grouped is not None:
                await mcp_b.replace_agent_mcp_connections(db, agent.id, grouped, tenant_id=agent.tenant_id)
            audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id, tenant_id=cur_tid)
            await db.commit()
            await db.refresh(agent)
    elif agent.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_ETAG_DETAIL)
    return await serialize_agent(db, agent, actor_id=actor_id, actor=actor)


async def delete_agent_config(db: AsyncSession, agent_id: int, actor_id: int, *, expected_version: int, actor: RequestActorContext | None = None) -> None:
    agent = await get_owned_agent(db, agent_id, actor_id, actor=actor)
    if agent.is_system_default:
        raise CustomException(status_code=400, error_code="SYSTEM_DEFAULT_PROTECTED", detail="个人默认主控智能体不可删除")
    cur_tid = actor.tenant_id if actor is not None else (agent.tenant_id or require_current_tenant_id())
    with _plat_scope(agent.tenant_id is None, "delete_platform_agent"):
        await _bump_agent_version(
            db, agent_id, expected_version, {"is_deleted": 1, "enabled": False, "published_version": None, "published_snapshot": None}, owner_id=actor_id
        )
        await gr.revoke_all_grants_for_resource(db, resource_type=ResourceType.AGENT, resource_id=agent_id)
        for listener in tuple(_AGENT_DELETED_LISTENERS.values()):
            await listener(db, agent_id)
        audit(db, "agent.deleted", actor_id=actor_id, target_id=agent_id, tenant_id=cur_tid)
        await db.commit()


async def inspect_agent_bindings_health(db: AsyncSession, agent_id: int, actor_id: int, *, actor: RequestActorContext | None = None) -> dict[str, Any]:
    await get_owned_agent(db, agent_id, actor_id)
    items = [asc.AgentOutdatedBindingOut(**i) for i in await sk_b.inspect_agent_skill_upgrades(db, agent_id, actor_id=actor_id, actor=actor)]
    return asc.AgentBindingsHealthOut(outdated_count=len(items), items=items).model_dump(mode="json")


async def upgrade_agent_bindings(
    db: AsyncSession, agent_id: int, actor_id: int, body: asc.AgentBindingsUpgradeIn, *, expected_version: int, actor: RequestActorContext | None = None
) -> dict[str, Any]:
    agent = await get_owned_agent(db, agent_id, actor_id)
    if agent.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_ETAG_DETAIL)
    upgraded = await sk_b.upgrade_agent_skill_bindings(db, agent_id, actor_id=actor_id, actor=actor) if body.upgrade_skills else 0
    if upgraded > 0:
        cur_tid = actor.tenant_id if actor is not None else (agent.tenant_id or require_current_tenant_id())
        with _plat_scope(agent.tenant_id is None, "upgrade_platform_agent_bindings"):
            await _bump_agent_version(db, agent_id, expected_version, {})
            audit(db, "agent.bindings_upgraded", actor_id=actor_id, target_id=agent_id, tenant_id=cur_tid)
            await db.commit()
            await db.refresh(agent)
    return {"upgraded_skills": upgraded, "agent": await serialize_agent(db, agent, actor_id=actor_id, actor=actor)}


def _canonical_sha256(snapshot: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


async def _build_snapshot(db: AsyncSession, agent: AgentConfig) -> dict[str, Any]:
    return {
        **_format_snapshot_fields(agent, for_snapshot=True),
        "skill_ids": [sid for sid, _v in (await sk_b.batch_agent_skill_bindings(db, [agent.id])).get(agent.id, ())],
        "mcp_connections": (await mcp_b.batch_agent_mcp_connection_outputs(db, [agent.id])).get(agent.id, []),
    }


async def _validate_agent_grant_target(db: AsyncSession, tenant_id: int | None, resource_id: str) -> bool:
    if not str(resource_id).isdecimal():
        return False
    a = await db.scalar(
        select(AgentConfig).where(
            AgentConfig.id == int(resource_id),
            AgentConfig.is_deleted == 0,
            AgentConfig.enabled.is_(True),
            AgentConfig.is_system_default.is_(False),
            AgentConfig.space_id.is_(None),
        )
    )
    return a is not None and (a.tenant_id is None if tenant_id is None else a.tenant_id in (tenant_id, None))


def _check_dep(
    prefix: str, rid: int, name: str, raw_name: Any, avail: bool, published: bool, scope: str, tid: int | None, is_plat: bool
) -> dict[str, Any] | None:
    rtype, _tag, m_unavail, m_unpub, m_ten = _DEP_RULES[prefix]
    if not avail:
        code, msg = f"{prefix}_UNAVAILABLE", m_unavail.format(name=name, raw_name=raw_name)
    elif not published or scope == "private":
        code, msg = f"{prefix}_UNPUBLISHED_OR_PRIVATE", m_unpub.format(name=name)
    elif is_plat and tid is not None:
        code, msg = f"{prefix}_TENANT_SCOPED", m_ten.format(name=name)
    else:
        return None
    return {"code": code, "resource_type": rtype.value, "resource_id": rid, "name": name, "message": msg}


class AgentPublicationAdapter:
    """智能体资产发布生命周期适配器（快照固化、下架清空与依赖预检告警）。"""

    async def _load(self, db: AsyncSession, resource_id: int) -> AgentConfig | None:
        return await db.scalar(select(AgentConfig).where(AgentConfig.id == int(resource_id), AgentConfig.is_deleted == 0))

    async def inspect_asset(self, db: AsyncSession, resource_id: int) -> AssetPublicationMeta | None:
        if (a := await self._load(db, resource_id)) is None:
            return None
        reason = (
            "个人默认主控智能体不支持对外发布"
            if a.is_system_default
            else "协作空间内置群助手不支持对外发布"
            if a.space_id is not None
            else "智能体已停用，请先启用后再发布"
            if not a.enabled
            else None
        )
        return AssetPublicationMeta(
            resource_type=ResourceType.AGENT.value,
            resource_id=a.id,
            tenant_id=a.tenant_id,
            owner_id=a.owner_id,
            name=a.name,
            current_version=int(a.version),
            published_version=int(a.published_version) if a.published_version is not None else None,
            has_unpublished_changes=a.published_version is not None and int(a.version) != int(a.published_version),
            enabled=bool(a.enabled),
            has_scripts=False,
            is_publishable=reason is None,
            non_publishable_reason=reason,
        )

    async def capture_publish_snapshot(self, db: AsyncSession, resource_id: int) -> tuple[int, dict[str, Any], str]:
        if (a := await self._load(db, resource_id)) is None:
            raise _not_found()
        snap = await _build_snapshot(db, a)
        return int(a.version), snap, _canonical_sha256(snap)

    async def commit_publication(
        self, db: AsyncSession, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None
    ) -> int:
        if (a := await self._load(db, resource_id)) is None:
            raise _not_found()
        eff = dict(snapshot) if snapshot is not None else await _build_snapshot(db, a)
        if snapshot_sha256 is not None and _canonical_sha256(eff) != snapshot_sha256:
            raise CustomException(status_code=409, error_code="SNAPSHOT_MISMATCH", detail="智能体发布快照完整性校验失败")
        a.published_version, a.published_snapshot = int(target_version), eff
        with _plat_scope(a.tenant_id is None, "commit_platform_agent_publication"):
            await db.flush()
        return int(target_version)

    async def clear_publication(self, db: AsyncSession, resource_id: int) -> None:
        if (a := await self._load(db, resource_id)) is not None:
            a.published_version = a.published_snapshot = None
            with _plat_scope(a.tenant_id is None, "clear_platform_agent_publication"):
                await db.flush()

    async def inspect_publish_dependencies(
        self, db: AsyncSession, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        del grants
        if (agent := await self._load(db, resource_id)) is None:
            return []
        warnings, is_plat = [], target_tenant_id is None

        async def _model_state(_db: AsyncSession, ids: Sequence[int]) -> dict[int, dict[str, Any]]:
            m = await _db.get(ModelCatalog, ids[0])
            return (
                {}
                if m is None
                else {
                    ids[0]: {
                        "name": m.display_name,
                        "is_deleted": m.is_deleted,
                        "status": m.status,
                        "enabled": True,
                        "published_version": m.published_version,
                        "tenant_id": m.tenant_id,
                    }
                }
            )

        sids = [sid for sid, _v in (await sk_b.batch_agent_skill_bindings(db, [agent.id])).get(agent.id, ())]
        mids = [
            int(r["connection_id"])
            for r in (await mcp_b.batch_agent_mcp_connection_outputs(db, [agent.id])).get(agent.id, [])
            if isinstance(r.get("connection_id"), int)
        ]
        for prefix, ids, loader in (
            ("MODEL", [int(agent.default_model_id)] if agent.default_model_id is not None else [], _model_state),
            ("SKILL", sids, sk_b.inspect_skills_publish_state),
            ("MCP", mids, mcp_b.inspect_mcp_connections_publish_state),
        ):
            if not ids:
                continue
            rtype, tag = _DEP_RULES[prefix][0], _DEP_RULES[prefix][1]
            states, scopes = await loader(db, ids), await gr.compute_share_scopes(db, resource_type=rtype, resource_ids=ids)
            for rid in ids:
                info = states.get(rid)
                name, raw_name = (info["name"], info["name"]) if info else (f"{tag}#{rid}", rid)
                sc, tid = scopes.get(rid, (Visibility.PRIVATE.value, "private"))[1], (info["tenant_id"] if info else None)
                avail = bool(info and info["is_deleted"] == 0 and info["enabled"] and (prefix == "SKILL" or info["status"] == 1))
                pub = bool(info and (info["has_published_snapshot"] if prefix == "MCP" else info["published_version"] is not None))
                if w := _check_dep(prefix, rid, name, raw_name, avail, pub, sc, tid, is_plat):
                    warnings.append(w)
                elif prefix == "MCP" and info and info["has_credentials"] and not info["share_credentials"] and not info["is_per_user"]:
                    warnings.append(
                        {
                            "code": "MCP_CREDENTIALS_NOT_SHARED",
                            "resource_type": rtype.value,
                            "resource_id": rid,
                            "name": name,
                            "message": f"绑定的静态凭据 MCP 连接「{name}」未开启凭据共享，共享成员可能无法借用凭据",
                        }
                    )
        return warnings


async def _agent_execution_fact_provider(db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None:
    return (
        DomainExecutionFact(allowed=True)
        if await can_execute_run_agent(db, run)
        else DomainExecutionFact(allowed=False, denial_reason=ToolAuthReason.AGENT_REVOKED, denial_message="关联智能体不可用或执行授权已撤销")
    )


def register_agent_governance_plugins() -> None:
    register_grant_target_validator(ResourceType.AGENT.value, _validate_agent_grant_target)
    register_asset_publication_adapter(ResourceType.AGENT.value, AgentPublicationAdapter())
    register_run_execution_fact_provider("agent_access", _agent_execution_fact_provider)
