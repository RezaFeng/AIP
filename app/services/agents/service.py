# -*- coding: utf-8 -*-
"""Agent 配置生命周期、零 N+1 批量序列化、企业广场与复刻、细粒度授权管理服务。"""

from collections.abc import Sequence
from decimal import Decimal
from typing import Any

from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentGrantPermission, AgentGrantSubjectType
from app.core.enums.common import UserRole, Visibility
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.models.agent import AgentConfig, AgentGrant
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.tool import UserTool
from app.schemas.agent import (
    AgentCreateIn,
    AgentForkIn,
    AgentGrantIn,
    AgentGrantOut,
    AgentOut,
    AgentShareTargetOut,
    AgentUpdateIn,
    DefaultAgentSummaryOut,
    SharedAgentOut,
)
from app.services.agents.access import (
    can_edit_agent,
    can_fork_agent,
    can_invoke_agent,
    can_read_agent_history,
    invalidate_agent_access_cache,
)
from app.services.agents.revisions import (
    build_spec_from_agent,
    create_revision_record,
)
from app.services.agents.spec import normalize_delegation_card
from app.services.auth.identity import audit
from app.services.mcp.bindings import (
    agent_mcp_connections,
    batch_agent_mcp_connection_outputs,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.providers.availability import check_model_eligibility
from app.services.runs.lifecycle import TERMINAL_STATES, request_cancel
from app.services.skills.bindings import (
    batch_agent_skill_bindings,
    replace_agent_skills,
    validate_agent_skills,
)
from app.services.tools.user_tools import (
    agent_tool_rows,
    batch_agent_tool_bindings,
    replace_agent_tools,
    selected_tools,
)

SYSTEM_DEFAULT_AGENT_NAME = "Y-Point 主控助手"
SYSTEM_DEFAULT_AGENT_DESCRIPTION = "平台默认主控智能体，负责日常对话与多智能体任务编排。"
SYSTEM_DEFAULT_AGENT_WELCOME = "你好！我是 Y-Point 主控助手，可以直接为你解答问题，或输入 @ 指定专职智能体协作执行。"
SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT = (
    "你是 Y-Point 企业级智能体平台的默认主控助手，以专业、清晰、务实的风格优先直接、独立地解决用户问题；"
    "仅在用户显式 @ 指定、任务强命中专职智能体职责或确有必要隔离上下文时再协作调度子代理。"
)

_ROLE_LABELS: dict[str, str] = {
    UserRole.ADMIN.value: "管理员角色",
    UserRole.USER.value: "普通成员角色",
}
_SYSTEM_DEFAULT_ID_CACHE: dict[int, int] = {}


async def serialize_agents_batch(db: AsyncSession, agents: Sequence[AgentConfig]) -> list[dict[str, Any]]:
    """批量序列化 Agent 列表：固定 3 次批量绑定查询 + 单次 Pydantic 校验，彻底消除 N+1 与双重序列化。"""
    agent_list = list(agents)
    if not agent_list:
        return []
    agent_ids = [agent.id for agent in agent_list]
    skills_by_agent = await batch_agent_skill_bindings(db, agent_ids)
    tools_by_agent = await batch_agent_tool_bindings(db, agent_ids)
    mcps_by_agent = await batch_agent_mcp_connection_outputs(db, agent_ids)
    serialized: list[dict[str, Any]] = []
    for agent in agent_list:
        item = AgentOut.model_validate(
            {
                "id": agent.id,
                "owner_id": agent.owner_id,
                "name": agent.name,
                "description": agent.description,
                "icon": agent.icon,
                "category": agent.category,
                "tags": list(agent.tags or ()),
                "visibility": agent.visibility or Visibility.PRIVATE,
                "system_prompt": agent.system_prompt,
                "prompt_version": agent.prompt_version,
                "published_revision": agent.published_revision,
                "welcome_message": agent.welcome_message,
                "default_model_id": agent.default_model_id,
                "summary_model_id": agent.summary_model_id,
                "fallback_model_ids": list(agent.fallback_model_ids or ()),
                "temperature": agent.temperature,
                "max_output_tokens": agent.max_output_tokens,
                "thinking_mode": agent.thinking_mode,
                "model_timeout_seconds": agent.model_timeout_seconds,
                "tool_timeout_seconds": agent.tool_timeout_seconds,
                "max_model_calls": agent.max_model_calls,
                "max_tool_calls": agent.max_tool_calls,
                "max_total_tokens": agent.max_total_tokens,
                "enabled": agent.enabled,
                "is_system_default": agent.is_system_default,
                "builtin_capabilities": list(agent.builtin_capabilities or ()),
                "delegation_card": normalize_delegation_card(agent.delegation_card),
                "prompt_variables": list(agent.prompt_variables or ()),
                "forked_from_agent_id": agent.forked_from_agent_id,
                "version": agent.version,
                "skill_ids": [sid for sid, _ver in skills_by_agent.get(agent.id, ())],
                "tool_ids": [tid for tid, _ver in tools_by_agent.get(agent.id, ())],
                "mcp_connections": mcps_by_agent.get(agent.id, []),
                "create_time": agent.create_time,
                "update_time": agent.update_time,
            }
        ).model_dump(mode="json")
        serialized.append(item)
    return serialized


async def serialize_agent(db: AsyncSession, agent: AgentConfig) -> dict[str, Any]:
    return (await serialize_agents_batch(db, [agent]))[0]


def serialize_shared_agent(agent: AgentConfig, *, can_fork: bool = False, can_edit: bool = False) -> dict[str, Any]:
    """仅输出共享或公开广场智能体可对外展示的安全资料。"""
    card = normalize_delegation_card(agent.delegation_card)
    return SharedAgentOut.model_validate(
        {
            "id": agent.id,
            "owner_id": agent.owner_id,
            "name": agent.name,
            "description": agent.description,
            "icon": agent.icon,
            "category": agent.category,
            "tags": list(agent.tags or ()),
            "visibility": agent.visibility or Visibility.PRIVATE,
            "welcome_message": agent.welcome_message,
            "enabled": agent.enabled,
            "published_revision": agent.published_revision,
            "delegation_mode": card["delegation_mode"],
            "can_fork": can_fork,
            "can_edit": can_edit,
        }
    ).model_dump(mode="json")


async def require_available_text_model(
    db: AsyncSession,
    model_id: int,
    max_output_tokens: int | None,
    thinking_mode: str = ModelThinkingMode.AUTO,
) -> ModelCatalog:
    """确认默认模型及供应商可用，且模型已经通过文本能力验证（无排他锁）。"""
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
        raise CustomException(status_code=409, custom_code=10005, detail=detail, data=data)
    assert model is not None
    return model


async def _validate_auxiliary_models(
    db: AsyncSession,
    *,
    default_model_id: int | None,
    summary_model_id: int | None,
    fallback_model_ids: Sequence[int] | None,
    max_output_tokens: int | None,
    thinking_mode: str,
) -> None:
    if summary_model_id is not None:
        await require_available_text_model(db, summary_model_id, None, ModelThinkingMode.AUTO)
    if fallback_model_ids:
        for fallback_id in fallback_model_ids:
            if default_model_id is not None and fallback_id == default_model_id:
                raise CustomException(status_code=400, custom_code=10005, detail="备选模型不能与默认模型相同")
            await require_available_text_model(db, fallback_id, max_output_tokens, thinking_mode)


async def ensure_system_default_agent(db: AsyncSession, *, fallback_owner_id: int = 0) -> AgentConfig:
    """幂等读取或初始化全局唯一的平台默认主控智能体（热路径走进程内 ID 缓存 + PK 查询）。"""
    bind_key = id(db.bind) if db.bind is not None else id(db)
    cached_id = _SYSTEM_DEFAULT_ID_CACHE.get(bind_key)
    if cached_id is not None:
        cached = await db.get(AgentConfig, cached_id)
        if cached is not None and cached.is_system_default and cached.is_deleted == 0:
            return cached
        _SYSTEM_DEFAULT_ID_CACHE.pop(bind_key, None)

    existing = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if existing is not None:
        _SYSTEM_DEFAULT_ID_CACHE[bind_key] = existing.id
        return existing

    owner_id = await db.scalar(
        select(Admin.id)
        .where(Admin.role == UserRole.ADMIN, Admin.is_deleted == 0)
        .order_by(Admin.id.asc())
        .limit(1)
    )
    if owner_id is None:
        owner_id = await db.scalar(select(Admin.id).where(Admin.is_deleted == 0).order_by(Admin.id.asc()).limit(1))
    resolved_owner = int(owner_id) if owner_id is not None else int(fallback_owner_id)

    try:
        async with db.begin_nested():
            agent = AgentConfig(
                owner_id=resolved_owner,
                name=SYSTEM_DEFAULT_AGENT_NAME,
                description=SYSTEM_DEFAULT_AGENT_DESCRIPTION,
                icon="sparkles",
                category="平台主控",
                tags=["主控", "默认"],
                visibility=Visibility.PUBLIC,
                system_prompt=SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT,
                prompt_version=1,
                published_revision=1,
                welcome_message=SYSTEM_DEFAULT_AGENT_WELCOME,
                default_model_id=None,
                summary_model_id=None,
                fallback_model_ids=[],
                temperature=Decimal("0.70"),
                max_output_tokens=None,
                thinking_mode=ModelThinkingMode.AUTO,
                model_timeout_seconds=None,
                tool_timeout_seconds=60,
                max_model_calls=48,
                max_tool_calls=64,
                max_total_tokens=None,
                enabled=True,
                is_system_default=True,
                builtin_capabilities=[
                    BuiltinCapability.CODE_EXECUTION.value,
                    BuiltinCapability.SUBAGENT_DELEGATION.value,
                ],
                delegation_card=normalize_delegation_card({"delegation_mode": AgentDelegationMode.DISABLED.value}),
                prompt_variables=[],
                forked_from_agent_id=None,
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(agent)
            await db.flush()
            spec = build_spec_from_agent(agent, skill_bindings=[], tool_bindings=[], mcp_connections=[])
            db.add(
                create_revision_record(
                    agent.id,
                    1,
                    spec,
                    editor_id=resolved_owner if resolved_owner > 0 else None,
                    change_note="系统默认主控初始版本",
                )
            )
            await db.flush()
            _SYSTEM_DEFAULT_ID_CACHE[bind_key] = agent.id
            return agent
    except IntegrityError:
        existing = await db.scalar(
            select(AgentConfig)
            .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
            .order_by(AgentConfig.id.asc())
            .limit(1)
        )
        if existing is not None:
            _SYSTEM_DEFAULT_ID_CACHE[bind_key] = existing.id
            return existing
        raise


async def get_default_agent_summary(db: AsyncSession, actor: Admin) -> dict[str, Any]:
    """读取平台默认主控智能体的公开展示摘要。"""
    existed = await db.scalar(
        select(AgentConfig.id)
        .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
        .limit(1)
    )
    agent = await ensure_system_default_agent(db, fallback_owner_id=actor.id)
    if existed is None:
        await db.commit()
        await db.refresh(agent)
    return DefaultAgentSummaryOut(
        id=agent.id,
        name=agent.name,
        description=agent.description,
        welcome_message=agent.welcome_message,
        default_model_id=agent.default_model_id,
        is_system_default=True,
        enabled=agent.enabled,
        can_edit=actor.role == UserRole.ADMIN,
    ).model_dump(mode="json")


async def get_owned_agent(db: AsyncSession, agent_id: int, owner_id: int, *, is_admin: bool = False) -> AgentConfig:
    """读取当前用户拥有完全所有权的 Agent；系统默认主控仅允许管理员管理。"""
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id, AgentConfig.is_deleted == 0))
    if agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if agent.is_system_default:
        if not is_admin:
            raise CustomException(status_code=403, custom_code=10003, detail="仅管理员可配置系统默认主控智能体")
        return agent
    if agent.owner_id != owner_id:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def get_editable_agent(db: AsyncSession, agent_id: int, actor_id: int, *, is_admin: bool = False) -> AgentConfig:
    """读取当前用户拥有编辑权限的 Agent（所有者、系统默认管理员或被授予 edit 权限的协作者）。"""
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id, AgentConfig.is_deleted == 0))
    if agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    role = UserRole.ADMIN.value if is_admin else UserRole.USER.value
    if not await can_edit_agent(db, agent_id, actor_id, user_role=role):
        if agent.is_system_default:
            raise CustomException(status_code=403, custom_code=10003, detail="仅管理员可配置系统默认主控智能体")
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def create_agent_config(db: AsyncSession, actor_id: int, body: AgentCreateIn) -> dict[str, Any]:
    """验证模型与关联资源后创建智能体，并冻结初始不可变修订版本 v1。"""
    model = await require_available_text_model(db, body.default_model_id, body.max_output_tokens, body.thinking_mode)
    await _validate_auxiliary_models(
        db,
        default_model_id=body.default_model_id,
        summary_model_id=body.summary_model_id,
        fallback_model_ids=body.fallback_model_ids,
        max_output_tokens=body.max_output_tokens,
        thinking_mode=body.thinking_mode,
    )
    skill_bindings = await validate_agent_skills(db, body.skill_ids, actor_id, lock=False)
    tools = await selected_tools(db, body.tool_ids, actor_id, lock=False)
    mcp_bindings = await validate_agent_mcp_connections(db, [group.model_dump() for group in body.mcp_connections], actor_id)
    if (tools or mcp_bindings) and ModelCapability.TOOLS not in (model.verified_capabilities or []):
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")

    payload = body.model_dump(exclude={"skill_ids", "tool_ids", "mcp_connections", "change_note"})
    payload["builtin_capabilities"] = [item.value for item in body.builtin_capabilities]
    payload["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())
    payload["visibility"] = body.visibility.value
    agent = AgentConfig(
        owner_id=actor_id,
        **payload,
        prompt_version=1,
        published_revision=1,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(agent)
    await db.flush()

    tool_bindings = [(item.id, item.current_version) for item in tools]
    await replace_agent_skills(db, agent.id, skill_bindings)
    await replace_agent_tools(db, agent.id, tool_bindings)
    await replace_agent_mcp_connections(db, agent.id, mcp_bindings)

    spec = build_spec_from_agent(
        agent,
        skill_bindings=skill_bindings,
        tool_bindings=tool_bindings,
        mcp_connections=mcp_bindings,
    )
    db.add(
        create_revision_record(
            agent.id,
            1,
            spec,
            editor_id=actor_id,
            change_note=body.change_note or "初始版本发布",
        )
    )
    audit(db, "agent.created", actor_id=actor_id, target_id=agent.id)
    await db.commit()
    await db.refresh(agent)
    invalidate_agent_access_cache(agent.id)
    return await serialize_agent(db, agent)


async def list_owned_agents(db: AsyncSession, actor_id: int, page: int, page_size: int) -> dict[str, Any]:
    """分页返回当前用户未删除的专职 Agent 配置（固定 4-5 条 SQL，零 N+1）。"""
    condition = (
        AgentConfig.owner_id == actor_id,
        AgentConfig.is_deleted == 0,
        AgentConfig.is_system_default.is_(False),
    )
    total = await db.scalar(select(func.count()).select_from(AgentConfig).where(*condition))
    items = list(
        (
            await db.scalars(
                select(AgentConfig)
                .where(*condition)
                .order_by(AgentConfig.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    return {
        "items": await serialize_agents_batch(db, items),
        "total": int(total or 0),
        "page": page,
        "page_size": page_size,
    }


async def list_shared_agents_for_user(db: AsyncSession, actor_id: int, *, user_role: str | None = None) -> list[dict[str, Any]]:
    """列出通过用户/角色授权共享给当前用户且未删除的专职智能体安全资料。"""
    subject_clauses = [
        and_(AgentGrant.subject_type == AgentGrantSubjectType.USER, AgentGrant.subject_id == str(actor_id))
    ]
    if user_role:
        subject_clauses.append(
            and_(AgentGrant.subject_type == AgentGrantSubjectType.ROLE, AgentGrant.subject_id == str(user_role))
        )
    rows = (
        await db.execute(
            select(AgentConfig, AgentGrant.permission)
            .join(AgentGrant, AgentGrant.agent_id == AgentConfig.id)
            .where(
                AgentGrant.is_deleted == 0,
                AgentGrant.status == 1,
                or_(*subject_clauses),
                AgentConfig.owner_id != actor_id,
                AgentConfig.is_deleted == 0,
                AgentConfig.is_system_default.is_(False),
            )
            .order_by(AgentConfig.id.desc())
        )
    ).all()
    # 同一 Agent 可能同时存在用户授权与角色授权，取最高权限合并去重
    merged: dict[int, tuple[AgentConfig, set[str]]] = {}
    for agent, perm in rows:
        entry = merged.get(agent.id)
        if entry is None:
            merged[agent.id] = (agent, {str(perm)})
        else:
            entry[1].add(str(perm))
    result: list[dict[str, Any]] = []
    for agent, perms in merged.values():
        can_edit = AgentGrantPermission.EDIT.value in perms
        can_fork = (
            can_edit
            or AgentGrantPermission.FORK.value in perms
            or (agent.visibility == Visibility.PUBLIC and agent.enabled)
        )
        result.append(serialize_shared_agent(agent, can_fork=can_fork, can_edit=can_edit))
    return result


async def get_shared_agent_detail(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    user_role: str | None = None,
) -> dict[str, Any]:
    """复核使用授权后读取共享/公开智能体安全资料。"""
    agent = await db.get(AgentConfig, agent_id)
    if (
        agent is None
        or agent.is_deleted != 0
        or agent.owner_id == actor_id
        or not await can_read_agent_history(db, agent_id, actor_id, user_role=user_role)
    ):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return serialize_shared_agent(
        agent,
        can_fork=await can_fork_agent(db, agent_id, actor_id, user_role=user_role),
        can_edit=await can_edit_agent(db, agent_id, actor_id, user_role=user_role),
    )


async def list_catalog_agents(
    db: AsyncSession,
    actor_id: int,
    *,
    category: str | None = None,
    query: str | None = None,
    page: int = 1,
    page_size: int = 20,
    user_role: str | None = None,
) -> dict[str, Any]:
    """分页浏览企业公开智能体广场（显式排除系统默认主控）。"""
    conditions = [
        AgentConfig.visibility == Visibility.PUBLIC,
        AgentConfig.enabled.is_(True),
        AgentConfig.is_deleted == 0,
        AgentConfig.is_system_default.is_(False),
    ]
    if category and category.strip():
        conditions.append(AgentConfig.category == category.strip())
    if query and query.strip():
        pattern = f"%{query.strip().lower()}%"
        conditions.append(
            or_(
                func.lower(AgentConfig.name).like(pattern),
                func.lower(func.coalesce(AgentConfig.description, "")).like(pattern),
            )
        )
    total = await db.scalar(select(func.count()).select_from(AgentConfig).where(*conditions))
    agents = list(
        (
            await db.scalars(
                select(AgentConfig)
                .where(*conditions)
                .order_by(AgentConfig.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    items = [
        serialize_shared_agent(
            agent,
            can_fork=True,
            can_edit=(agent.owner_id == actor_id) or await can_edit_agent(db, agent.id, actor_id, user_role=user_role),
        )
        for agent in agents
    ]
    return {"items": items, "total": int(total or 0), "page": page, "page_size": page_size}


async def get_catalog_agent_detail(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    user_role: str | None = None,
) -> dict[str, Any]:
    """查看公开广场智能体详情。"""
    agent = await db.scalar(
        select(AgentConfig).where(
            AgentConfig.id == agent_id,
            AgentConfig.visibility == Visibility.PUBLIC,
            AgentConfig.enabled.is_(True),
            AgentConfig.is_deleted == 0,
            AgentConfig.is_system_default.is_(False),
        )
    )
    if agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="公开智能体不存在")
    return serialize_shared_agent(
        agent,
        can_fork=True,
        can_edit=(agent.owner_id == actor_id) or await can_edit_agent(db, agent.id, actor_id, user_role=user_role),
    )


async def fork_agent_config(
    db: AsyncSession,
    source_agent_id: int,
    actor_id: int,
    body: AgentForkIn,
    *,
    user_role: str | None = None,
) -> dict[str, Any]:
    """将有权复刻的公开或共享智能体克隆为当前用户的私有智能体。"""
    if not await can_fork_agent(db, source_agent_id, actor_id, user_role=user_role):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在或无权复刻")
    source = await db.get(AgentConfig, source_agent_id)
    if source is None or source.is_deleted != 0 or source.is_system_default:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在或不可复刻")

    target_name = body.name or f"{source.name}（副本）"[:128]
    cloned = AgentConfig(
        owner_id=actor_id,
        name=target_name,
        description=source.description,
        icon=source.icon,
        category=source.category,
        tags=list(source.tags or ()),
        visibility=Visibility.PRIVATE,
        system_prompt=source.system_prompt,
        prompt_version=1,
        published_revision=1,
        welcome_message=source.welcome_message,
        default_model_id=source.default_model_id,
        summary_model_id=source.summary_model_id,
        fallback_model_ids=list(source.fallback_model_ids or ()),
        temperature=source.temperature,
        max_output_tokens=source.max_output_tokens,
        thinking_mode=source.thinking_mode,
        model_timeout_seconds=source.model_timeout_seconds,
        tool_timeout_seconds=source.tool_timeout_seconds,
        max_model_calls=source.max_model_calls,
        max_tool_calls=source.max_tool_calls,
        max_total_tokens=source.max_total_tokens,
        enabled=True,
        is_system_default=False,
        builtin_capabilities=list(source.builtin_capabilities or ()),
        delegation_card=normalize_delegation_card(source.delegation_card),
        prompt_variables=list(source.prompt_variables or ()),
        forked_from_agent_id=source.id,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(cloned)
    await db.flush()

    # 仅克隆当前复刻者有权访问的 Skill/Tool/MCP 绑定，避免借用原作者私有凭据
    src_skills = (await batch_agent_skill_bindings(db, [source.id])).get(source.id, [])
    copied_skills: list[tuple[int, int]] = []
    for sid, _ver in src_skills:
        try:
            validated = await validate_agent_skills(db, [sid], actor_id, lock=False)
            copied_skills.extend(validated)
        except CustomException:
            continue

    src_tools = (await batch_agent_tool_bindings(db, [source.id])).get(source.id, [])
    copied_tools: list[tuple[int, int]] = []
    for tid, _ver in src_tools:
        try:
            validated_tools = await selected_tools(db, [tid], actor_id, lock=False)
            copied_tools.extend((item.id, item.current_version) for item in validated_tools)
        except CustomException:
            continue

    src_mcps = (await batch_agent_mcp_connection_outputs(db, [source.id])).get(source.id, [])
    copied_mcps: list[dict[str, Any]] = []
    for mcp_item in src_mcps:
        try:
            validated_mcps = await validate_agent_mcp_connections(db, [mcp_item], actor_id)
            copied_mcps.extend(validated_mcps)
        except CustomException:
            continue

    await replace_agent_skills(db, cloned.id, copied_skills)
    await replace_agent_tools(db, cloned.id, copied_tools)
    await replace_agent_mcp_connections(db, cloned.id, copied_mcps)

    spec = build_spec_from_agent(
        cloned,
        skill_bindings=copied_skills,
        tool_bindings=copied_tools,
        mcp_connections=copied_mcps,
    )
    db.add(
        create_revision_record(
            cloned.id,
            1,
            spec,
            editor_id=actor_id,
            change_note=f"复刻自智能体 #{source.id}（{source.name}）",
        )
    )
    audit(db, "agent.forked", actor_id=actor_id, target_id=cloned.id, subject=str(source.id))
    await db.commit()
    await db.refresh(cloned)
    invalidate_agent_access_cache(cloned.id)
    return await serialize_agent(db, cloned)


async def search_agent_share_targets(db: AsyncSession, actor_id: int, query: str) -> list[dict[str, Any]]:
    """按用户名前缀搜索有效可授权用户。"""
    term = query.strip().lower()
    if len(term) < 2:
        return []
    users = (
        await db.scalars(
            select(Admin)
            .where(
                Admin.id != actor_id,
                Admin.status == 1,
                Admin.is_deleted == 0,
                Admin.username.is_not(None),
                func.lower(Admin.username).startswith(term, autoescape=True),
            )
            .order_by(Admin.username)
            .limit(20)
        )
    ).all()
    return [AgentShareTargetOut(user_id=user.id, username=user.username).model_dump() for user in users]


async def list_agent_grants(
    db: AsyncSession,
    agent_id: int,
    owner_id: int,
    *,
    is_admin: bool = False,
) -> list[dict[str, Any]]:
    """列出智能体的全部用户与角色授权记录。"""
    agent = await get_owned_agent(db, agent_id, owner_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体已默认对全员开放，无需单独授权")
    grants = list(
        (
            await db.scalars(
                select(AgentGrant)
                .where(AgentGrant.agent_id == agent_id, AgentGrant.is_deleted == 0, AgentGrant.status == 1)
                .order_by(AgentGrant.id.asc())
            )
        ).all()
    )
    user_ids = [int(g.subject_id) for g in grants if g.subject_type == AgentGrantSubjectType.USER and g.subject_id.isdigit()]
    usernames: dict[int, str] = {}
    if user_ids:
        user_rows = (await db.execute(select(Admin.id, Admin.username).where(Admin.id.in_(user_ids)))).all()
        usernames = {int(uid): str(uname or f"user#{uid}") for uid, uname in user_rows}
    result: list[dict[str, Any]] = []
    for grant in grants:
        if grant.subject_type == AgentGrantSubjectType.USER:
            label = usernames.get(int(grant.subject_id), f"user#{grant.subject_id}") if grant.subject_id.isdigit() else grant.subject_id
        else:
            label = _ROLE_LABELS.get(grant.subject_id, grant.subject_id)
        result.append(
            AgentGrantOut(
                id=grant.id,
                agent_id=grant.agent_id,
                subject_type=AgentGrantSubjectType(grant.subject_type),
                subject_id=grant.subject_id,
                subject_label=label,
                permission=AgentGrantPermission(grant.permission),
            ).model_dump(mode="json")
        )
    return result


async def upsert_agent_grant(
    db: AsyncSession,
    agent_id: int,
    owner_id: int,
    body: AgentGrantIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """幂等授予或变更指定用户/角色对智能体的权限（use / fork / edit）。"""
    agent = await get_owned_agent(db, agent_id, owner_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体已默认对全员开放，无需单独授权")

    subject_id = body.subject_id.strip()
    if body.subject_type == AgentGrantSubjectType.USER:
        if not subject_id.isdigit():
            raise CustomException(status_code=400, custom_code=10005, detail="用户授权主体 ID 须为正整数")
        target_uid = int(subject_id)
        user = await db.get(Admin, target_uid)
        if user is None or user.id == owner_id or user.status != 1 or user.is_deleted != 0:
            raise CustomException(status_code=404, custom_code=10002, detail="用户不存在或不可授权")
        subject_label = str(user.username or f"user#{user.id}")
    else:
        valid_roles = {item.value for item in UserRole}
        if subject_id not in valid_roles:
            raise CustomException(status_code=400, custom_code=10005, detail="不支持的角色授权主体")
        subject_label = _ROLE_LABELS.get(subject_id, subject_id)

    existing = await db.scalar(
        select(AgentGrant).where(
            AgentGrant.agent_id == agent_id,
            AgentGrant.subject_type == body.subject_type.value,
            AgentGrant.subject_id == subject_id,
        )
    )
    if existing is not None:
        existing.permission = body.permission.value
        existing.granted_by = owner_id
        existing.is_deleted = 0
        existing.status = 1
        grant = existing
    else:
        grant = AgentGrant(
            agent_id=agent_id,
            subject_type=body.subject_type.value,
            subject_id=subject_id,
            permission=body.permission.value,
            granted_by=owner_id,
            is_deleted=0,
            status=1,
        )
        db.add(grant)
    audit(
        db,
        "agent.grant_upserted",
        actor_id=owner_id,
        target_id=agent_id,
        subject=f"{body.subject_type.value}:{subject_id}:{body.permission.value}",
    )
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="授权状态已变化，请重试") from None
    await db.refresh(grant)
    invalidate_agent_access_cache(agent_id)
    return AgentGrantOut(
        id=grant.id,
        agent_id=grant.agent_id,
        subject_type=AgentGrantSubjectType(grant.subject_type),
        subject_id=grant.subject_id,
        subject_label=subject_label,
        permission=AgentGrantPermission(grant.permission),
    ).model_dump(mode="json")


async def revoke_agent_grant(
    db: AsyncSession,
    agent_id: int,
    owner_id: int,
    grant_id: int,
    *,
    is_admin: bool = False,
) -> None:
    """撤销指定授权记录，并在目标用户失去调用权限时取消其活动运行。"""
    agent = await get_owned_agent(db, agent_id, owner_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体已默认对全员开放，无需单独授权")
    grant = await db.scalar(select(AgentGrant).where(AgentGrant.id == grant_id, AgentGrant.agent_id == agent_id))
    if grant is None:
        raise CustomException(status_code=404, custom_code=10002, detail="授权不存在")
    revoked_type = grant.subject_type
    revoked_subject_id = grant.subject_id
    await db.execute(delete(AgentGrant).where(AgentGrant.id == grant_id, AgentGrant.agent_id == agent_id))
    invalidate_agent_access_cache(agent_id)

    if revoked_type == AgentGrantSubjectType.USER and revoked_subject_id.isdigit():
        target_uid = int(revoked_subject_id)
        if not await can_invoke_agent(db, agent_id, target_uid):
            active_ids = (
                await db.scalars(
                    select(AgentRun.id).where(
                        AgentRun.agent_id == agent_id,
                        AgentRun.owner_id == target_uid,
                        AgentRun.state.not_in(TERMINAL_STATES),
                    )
                )
            ).all()
            for run_id in active_ids:
                await request_cancel(db, run_id, target_uid)
    audit(db, "agent.grant_revoked", actor_id=owner_id, target_id=agent_id, subject=f"{revoked_type}:{revoked_subject_id}")
    await db.commit()
    invalidate_agent_access_cache(agent_id)


async def update_agent_config(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentUpdateIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """使用乐观锁原子更新智能体配置，支持草稿/同步发布不可变修订版，以及协作者编辑。"""
    agent = await get_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version", "publish_immediately", "change_note"})

    # 仅所有者或管理员可变更可见范围
    if "visibility" in changes and not agent.is_system_default and agent.owner_id != actor_id:
        raise CustomException(status_code=403, custom_code=10003, detail="仅智能体所有者可修改可见范围")

    requested_skill_ids = changes.pop("skill_ids", None)
    if requested_skill_ids is None and "skill_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为空")
    selected_skill_bindings = (
        await validate_agent_skills(db, requested_skill_ids, actor_id, lock=False) if requested_skill_ids is not None else None
    )

    requested_groups = changes.pop("mcp_connections", None)
    if requested_groups is None and "mcp_connections" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="连接选择不能为 null，请用空列表清除")
    existing_groups = await agent_mcp_connections(db, agent_id)
    grouped = await validate_agent_mcp_connections(db, requested_groups, actor_id) if requested_groups is not None else None

    requested_tool_ids = changes.pop("tool_ids", None)
    if requested_tool_ids is None and "tool_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Tool 列表不能为空")
    selected_user_tools = (
        await selected_tools(db, requested_tool_ids, actor_id, lock=False) if requested_tool_ids is not None else None
    )

    required = {
        "name",
        "system_prompt",
        "temperature",
        "thinking_mode",
        "tool_timeout_seconds",
        "enabled",
        "builtin_capabilities",
        "visibility",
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
    if "visibility" in changes and body.visibility is not None:
        changes["visibility"] = body.visibility.value
    if "delegation_card" in changes and body.delegation_card is not None:
        changes["delegation_card"] = normalize_delegation_card(body.delegation_card.model_dump())

    if agent.is_system_default:
        if changes.get("enabled") is False:
            raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体不可停用")
        if "builtin_capabilities" in changes and BuiltinCapability.SUBAGENT_DELEGATION.value not in changes["builtin_capabilities"]:
            raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体必须保留子代理委派能力")

    resolved_model_id = changes["default_model_id"] if "default_model_id" in changes else agent.default_model_id
    resolved_max_tokens = changes.get("max_output_tokens", agent.max_output_tokens)
    resolved_thinking = changes.get("thinking_mode", agent.thinking_mode)
    if resolved_model_id is not None and (
        {"default_model_id", "max_output_tokens", "thinking_mode"} & changes.keys() or changes.get("enabled") is True
    ):
        await require_available_text_model(db, resolved_model_id, resolved_max_tokens, resolved_thinking)

    if {"default_model_id", "summary_model_id", "fallback_model_ids", "max_output_tokens", "thinking_mode"} & changes.keys():
        await _validate_auxiliary_models(
            db,
            default_model_id=resolved_model_id,
            summary_model_id=changes.get("summary_model_id", agent.summary_model_id),
            fallback_model_ids=changes.get("fallback_model_ids", agent.fallback_model_ids),
            max_output_tokens=resolved_max_tokens,
            thinking_mode=resolved_thinking,
        )

    pinned_direct = {row.tool_id: row.tool_version for row in await agent_tool_rows(db, agent_id)}
    direct_versions = (
        {item.id: pinned_direct.get(item.id, item.current_version) for item in selected_user_tools}
        if selected_user_tools is not None
        else pinned_direct
    )
    selected_groups = grouped if grouped is not None else existing_groups
    linked_tools = list(await db.scalars(select(UserTool).where(UserTool.id.in_(set(direct_versions))))) if direct_versions else []
    if (linked_tools or selected_groups) and resolved_model_id is not None:
        current_model = await db.get(ModelCatalog, resolved_model_id)
        if current_model is None or ModelCapability.TOOLS not in (current_model.verified_capabilities or []):
            raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")

    has_mutation = bool(changes) or selected_skill_bindings is not None or selected_user_tools is not None or grouped is not None
    if has_mutation:
        new_revision = agent.prompt_version + 1
        changes["prompt_version"] = new_revision
        if body.publish_immediately:
            changes["published_revision"] = new_revision

        result = await db.execute(
            update(AgentConfig)
            .where(
                AgentConfig.id == agent_id,
                AgentConfig.is_deleted == 0,
                AgentConfig.version == body.expected_version,
            )
            .values(**changes, version=AgentConfig.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")

        if selected_skill_bindings is not None:
            await replace_agent_skills(db, agent.id, selected_skill_bindings)
        if selected_user_tools is not None:
            new_tool_bindings = [(item.id, pinned_direct.get(item.id, item.current_version)) for item in selected_user_tools]
            await replace_agent_tools(db, agent.id, new_tool_bindings)
        if grouped is not None:
            await replace_agent_mcp_connections(db, agent.id, grouped)

        await db.refresh(agent)
        final_skills = (
            selected_skill_bindings
            if selected_skill_bindings is not None
            else (await batch_agent_skill_bindings(db, [agent.id])).get(agent.id, [])
        )
        final_tools = (
            [(item.id, pinned_direct.get(item.id, item.current_version)) for item in selected_user_tools]
            if selected_user_tools is not None
            else (await batch_agent_tool_bindings(db, [agent.id])).get(agent.id, [])
        )
        final_mcps = (
            grouped
            if grouped is not None
            else (await batch_agent_mcp_connection_outputs(db, [agent.id])).get(agent.id, [])
        )
        spec = build_spec_from_agent(
            agent,
            skill_bindings=final_skills,
            tool_bindings=final_tools,
            mcp_connections=final_mcps,
        )
        db.add(
            create_revision_record(
                agent.id,
                new_revision,
                spec,
                editor_id=actor_id,
                change_note=body.change_note,
            )
        )
        audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id)
        await db.commit()
        await db.refresh(agent)
        invalidate_agent_access_cache(agent_id)
    elif agent.version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
    return await serialize_agent(db, agent)


async def delete_agent_config(db: AsyncSession, agent_id: int, actor_id: int, *, is_admin: bool = False) -> None:
    """逻辑删除当前用户的 Agent，清理全部授权并取消所有者及所有受授权用户的活动运行。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体不可删除")
    result = await db.execute(
        update(AgentConfig)
        .where(
            AgentConfig.id == agent_id,
            AgentConfig.owner_id == actor_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == agent.version,
        )
        .values(is_deleted=1, enabled=False, version=AgentConfig.version + 1)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
    await db.execute(delete(AgentGrant).where(AgentGrant.agent_id == agent_id))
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
    audit(db, "agent.deleted", actor_id=actor_id, target_id=agent_id)
    await db.commit()
    invalidate_agent_access_cache(agent_id)
