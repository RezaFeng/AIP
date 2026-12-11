# -*- coding: utf-8 -*-
"""私有 Agent 配置生命周期、零 N+1 批量序列化与用户检索服务。"""

from collections.abc import Awaitable, Callable, Sequence
from decimal import Decimal
from typing import Any

from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.tool import UserTool
from app.schemas.agent import (
    AgentCreateIn,
    AgentOut,
    AgentPageOut,
    AgentUpdateIn,
    DefaultAgentSummaryOut,
)
from app.services.agents.access import invalidate_agent_access_cache
from app.services.agents.revisions import (
    build_spec_from_agent,
    create_revision_record,
)
from app.services.agents.spec import normalize_delegation_card
from app.services.artifacts.context import register_cleanup_scope_resolver
from app.services.auth.identity import audit
from app.services.mcp.bindings import (
    agent_mcp_connections,
    batch_agent_mcp_connection_outputs,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.providers.availability import (
    check_model_eligibility,
)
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

_SYSTEM_DEFAULT_ID_CACHE: dict[int, int] = {}
AgentDeletedListener = Callable[[AsyncSession, int], Awaitable[None]]
_AGENT_DELETED_LISTENERS: dict[str, AgentDeletedListener] = {}


def register_agent_deleted_listener(name: str, listener: AgentDeletedListener) -> None:
    _AGENT_DELETED_LISTENERS[name] = listener


def unregister_agent_deleted_listener(name: str) -> None:
    _AGENT_DELETED_LISTENERS.pop(name, None)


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
                "system_prompt": agent.system_prompt,
                "latest_revision": agent.prompt_version,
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


async def require_available_text_model(
    db: AsyncSession,
    model_id: int,
    max_output_tokens: int | None,
    thinking_mode: str = ModelThinkingMode.AUTO,
) -> ModelCatalog:
    """确认默认模型及所属通道可用，且模型已经通过文本能力验证（无排他锁）。"""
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
                max_model_calls=None,
                max_tool_calls=None,
                max_total_tokens=None,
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


async def get_default_agent_summary(db: AsyncSession, actor: Admin) -> DefaultAgentSummaryOut:
    """只读返回平台默认主控智能体摘要（管理员附带完整配置）；绝不在 GET 路径写库。"""
    agent = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if agent is None:
        raise CustomException(status_code=503, error_code="DEFAULT_AGENT_UNINITIALIZED", detail="系统默认主控智能体尚未初始化")
    is_admin = actor.role == UserRole.ADMIN
    full_config = AgentOut.model_validate(await serialize_agent(db, agent)) if is_admin else None
    return DefaultAgentSummaryOut(
        id=agent.id,
        name=agent.name,
        description=agent.description,
        welcome_message=agent.welcome_message,
        default_model_id=agent.default_model_id,
        is_system_default=True,
        enabled=agent.enabled,
        can_edit=is_admin,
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
    """由管理员更新平台默认主控智能体草稿配置。"""
    agent = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if agent is None:
        raise CustomException(status_code=503, error_code="DEFAULT_AGENT_UNINITIALIZED", detail="系统默认主控智能体尚未初始化")
    return await update_agent_config(
        db,
        agent.id,
        actor_id,
        body,
        expected_version=expected_version,
        is_admin=True,
    )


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


async def create_agent_config(db: AsyncSession, actor_id: int, body: AgentCreateIn) -> dict[str, Any]:
    """验证模型与关联资源后创建私有智能体，并冻结初始不可变修订版本 v1。"""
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
) -> AgentPageOut:
    """分页返回当前用户未删除的专职 Agent 配置（支持检索、分组、启停与可委派筛选）。"""
    conditions = [
        AgentConfig.owner_id == actor_id,
        AgentConfig.is_deleted == 0,
        AgentConfig.is_system_default.is_(False),
    ]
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
                    .order_by(AgentConfig.id.desc())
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
    is_admin: bool = False,
) -> dict[str, Any]:
    """使用 If-Match 乐观锁原子更新智能体草稿配置（不自动冻结不可变修订版）。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    changes = body.model_dump(exclude_unset=True)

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
        where_clauses = [
            AgentConfig.id == agent_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == expected_version,
        ]
        if agent.is_system_default:
            where_clauses.append(AgentConfig.is_system_default.is_(True))
        else:
            where_clauses.append(AgentConfig.owner_id == actor_id)

        result = await db.execute(
            update(AgentConfig)
            .where(*where_clauses)
            .values(**changes, version=AgentConfig.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")

        if selected_skill_bindings is not None:
            await replace_agent_skills(db, agent.id, selected_skill_bindings)
        if selected_user_tools is not None:
            new_tool_bindings = [(item.id, pinned_direct.get(item.id, item.current_version)) for item in selected_user_tools]
            await replace_agent_tools(db, agent.id, new_tool_bindings)
        if grouped is not None:
            await replace_agent_mcp_connections(db, agent.id, grouped)

        audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id)
        await db.commit()
        await db.refresh(agent)
        invalidate_agent_access_cache(agent_id)
    elif agent.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="智能体配置版本已变化，请刷新后重试")
    return await serialize_agent(db, agent)


async def delete_agent_config(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    expected_version: int,
    is_admin: bool = False,
) -> None:
    """逻辑删除当前用户的 Agent，并取消该智能体尚未结束的活动运行。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, error_code="SYSTEM_DEFAULT_PROTECTED", detail="系统默认主控智能体不可删除")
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
    invalidate_agent_access_cache(agent_id)


class _AgentCleanupScopeResolver:
    async def exists(self, db: AsyncSession, owner_id: int, scope_value: object) -> bool:
        if type(scope_value) is not int:
            return False
        found = await db.scalar(select(AgentConfig.id).where(AgentConfig.id == scope_value, AgentConfig.owner_id == owner_id))
        return found is not None

    async def lock_sessions(self, db: AsyncSession, owner_id: int, session_ids: Sequence[str]) -> list[str]:
        del db, owner_id
        return list(session_ids)


def register_agent_plugins() -> None:
    register_cleanup_scope_resolver("agent", _AgentCleanupScopeResolver())
