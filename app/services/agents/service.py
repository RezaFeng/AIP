# -*- coding: utf-8 -*-
"""私有 Agent 配置、共享授权与工具版本升级服务。"""

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.mcp import McpOperationKind
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.agent import AgentShare
from app.models.knowledge import AgentKnowledgeBase
from app.models.mcp import AgentMcpTool
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.models.skill import AgentSkill
from app.models.tool import AgentTool, UserTool
from app.schemas.agent import AgentCreateIn, AgentOut, AgentPageOut, AgentShareOut, AgentUpdateIn, SharedAgentOut
from app.schemas.mcp_connection import AgentToolUpgradeIn
from app.services.agents.access import can_use_agent
from app.services.mcp.agent_binding import (
    agent_tool_rows,
    binding_conflict,
    connection_bindings,
    connection_selection_output,
    validate_binding_versions,
    validate_connection_selection,
)
from app.services.agents.identity import audit
from app.services.knowledge.service import agent_knowledge_ids, selected_knowledge_bases
from app.services.mcp.sync import agent_upgrade_preview, apply_agent_upgrades, replay_operation
from app.services.providers.model_adapter import thinking_request_options, validate_output_token_setting
from app.services.providers.model_availability import model_availability_notice
from app.services.agents.prompt_history import prompt_record
from app.services.runtime.manager import TERMINAL_STATES, request_cancel
from app.services.runtime.adapter import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.services.runtime.session_runs import check_cost_pricing
from app.services.skills.package_runtime import check_agent_dependencies
from app.services.skills.service import agent_skill_rows, selected_skills
from app.services.tools.user_tools import selected_tools


async def serialize_agent(db: AsyncSession, agent: AgentConfig) -> dict:
    """输出 Agent 配置与关联 Skill、Tool、MCP 连接及知识库标识。"""
    data = AgentOut.model_validate(agent).model_dump(mode="json")
    data["skill_ids"] = [row.skill_id for row in await agent_skill_rows(db, agent.id)]
    data["tool_ids"] = [row.tool_id for row in await agent_tool_rows(db, agent.id, direct_only=True)]
    data["mcp_connections"] = await connection_selection_output(db, agent.id)
    data["knowledge_base_ids"] = await agent_knowledge_ids(db, agent.id)
    return data


def serialize_shared_agent(agent: AgentConfig) -> dict:
    """仅输出共享智能体可向获授权用户公开的安全资料。"""
    return SharedAgentOut.model_validate(
        {
            "id": agent.id,
            "owner_id": agent.owner_id,
            "name": agent.name,
            "description": agent.description,
            "icon": agent.icon,
            "welcome_message": agent.welcome_message,
            "enabled": agent.enabled,
        },
    ).model_dump(mode="json")


async def require_available_text_model(
    db: AsyncSession,
    model_id: int,
    max_output_tokens: int | None,
    thinking_mode: str = ModelThinkingMode.AUTO,
) -> ModelCatalog:
    """确认默认模型及供应商可用，且模型已经通过文本能力验证。"""
    model = await db.get(ModelCatalog, model_id, with_for_update=True)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    if model is None or model.is_deleted != 0 or model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型或供应商不可用")
    notice = model_availability_notice(model)
    if notice:
        raise CustomException(status_code=409, custom_code=10005, detail=notice, data={"reason": model.availability_failure})
    thinking_request_options(provider.kind, thinking_mode)
    validate_output_token_setting(provider.kind, max_output_tokens)
    if ModelCapability.TEXT not in (model.verified_capabilities or []):
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过文本能力验证")
    if model.context_window is not None and model.context_window - (max_output_tokens or 0) < CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS:
        raise CustomException(status_code=409, custom_code=10005, detail="模型上下文窗口无法容纳输出上限和最低输入空间")
    return model


async def get_owned_agent(db: AsyncSession, agent_id: int, owner_id: int) -> AgentConfig:
    """只读取当前用户仍有效的 Agent，跨用户访问与不存在统一返回 404。"""
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id, AgentConfig.owner_id == owner_id, AgentConfig.is_deleted == 0))
    if agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def create_agent_config(db: AsyncSession, actor_id: int, body: AgentCreateIn, *, settings: McpSettings | None = None) -> dict:
    """验证默认模型与关联资源后创建私有 Agent 配置。"""
    model = await require_available_text_model(db, body.default_model_id, body.max_output_tokens, body.thinking_mode)
    check_cost_pricing(model, body.max_estimated_cost)
    skills = await selected_skills(db, body.skill_ids, actor_id, lock=True)
    tools = await selected_tools(db, body.tool_ids, actor_id)
    grouped = await validate_connection_selection(db, [group.model_dump() for group in body.mcp_connections], actor_id, settings=settings)
    validate_binding_versions({tool.id: tool.current_version for tool in tools}, grouped)
    grouped_tools = list(await db.scalars(select(UserTool).where(UserTool.id.in_([row["tool_id"] for row in grouped]))))
    await check_agent_dependencies(db, skills, list({tool.id: tool for tool in tools + grouped_tools}.values()))
    knowledge = await selected_knowledge_bases(db, body.knowledge_base_ids, actor_id)
    if (tools or grouped or knowledge) and ModelCapability.TOOLS not in (model.verified_capabilities or []):
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")
    agent = AgentConfig(
        owner_id=actor_id,
        **body.model_dump(exclude={"skill_ids", "tool_ids", "mcp_connections", "knowledge_base_ids"}),
        version=1,
        is_deleted=0,
        status=1,
    )
    agent.builtin_capabilities = [item.value for item in body.builtin_capabilities]
    db.add(agent)
    await db.flush()
    db.add(prompt_record(agent.id, agent.prompt_version, agent.system_prompt, actor_id))
    db.add_all([AgentSkill(agent_id=agent.id, skill_id=item.id, skill_version=item.current_version, is_deleted=0, status=1) for item in skills])
    db.add_all([AgentTool(agent_id=agent.id, tool_id=item.id, tool_version=item.current_version, is_deleted=0, status=1) for item in tools])
    db.add_all([AgentMcpTool(agent_id=agent.id, **row, is_deleted=0, status=1) for row in grouped])
    db.add_all([AgentKnowledgeBase(agent_id=agent.id, knowledge_base_id=item.id) for item in knowledge])
    audit(db, "agent.created", actor_id=actor_id, target_id=agent.id)
    await db.commit()
    await db.refresh(agent)
    return await serialize_agent(db, agent)


async def list_owned_agents(db: AsyncSession, actor_id: int, page: int, page_size: int) -> dict:
    """分页返回当前用户未删除的私有 Agent 配置。"""
    condition = (AgentConfig.owner_id == actor_id, AgentConfig.is_deleted == 0)
    total = await db.scalar(select(func.count()).select_from(AgentConfig).where(*condition))
    items = (await db.scalars(select(AgentConfig).where(*condition).order_by(AgentConfig.id.desc()).offset((page - 1) * page_size).limit(page_size))).all()
    result = AgentPageOut(items=[AgentOut.model_validate(item) for item in items], total=total or 0, page=page, page_size=page_size)
    data = result.model_dump(mode="json")
    data["items"] = [await serialize_agent(db, item) for item in items]
    return data


async def list_shared_agents_for_user(db: AsyncSession, actor_id: int) -> list[dict]:
    """列出显式共享给当前用户且未删除的智能体安全资料。"""
    agents = (
        await db.scalars(
            select(AgentConfig)
            .join(AgentShare, AgentShare.agent_id == AgentConfig.id)
            .where(AgentShare.user_id == actor_id, AgentConfig.is_deleted == 0)
            .order_by(AgentConfig.id.desc()),
        )
    ).all()
    return [serialize_shared_agent(agent) for agent in agents]


async def get_shared_agent_detail(db: AsyncSession, agent_id: int, actor_id: int) -> dict:
    """复核使用授权后读取共享智能体安全资料。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.owner_id == actor_id or not await can_use_agent(db, agent_id, actor_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return serialize_shared_agent(agent)


async def search_agent_share_targets(db: AsyncSession, actor_id: int, query: str) -> list[dict]:
    """仅按用户名前缀搜索有效可共享用户。"""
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
            .limit(20),
        )
    ).all()
    return [AgentShareOut(user_id=user.id, username=user.username).model_dump() for user in users]


async def list_agent_share_users(db: AsyncSession, agent_id: int, owner_id: int) -> list[dict]:
    """向所有者列出显式获授权的用户列表。"""
    await get_owned_agent(db, agent_id, owner_id)
    rows = (
        (await db.execute(select(Admin).join(AgentShare, AgentShare.user_id == Admin.id).where(AgentShare.agent_id == agent_id).order_by(Admin.id)))
        .scalars()
        .all()
    )
    return [AgentShareOut(user_id=user.id, username=user.username).model_dump() for user in rows]


async def grant_agent_share_access(db: AsyncSession, agent_id: int, owner_id: int, target_user_id: int) -> dict:
    """校验所有权和目标用户状态，幂等授予智能体使用权限并记录审计。"""
    await get_owned_agent(db, agent_id, owner_id)
    locked_agent = await db.scalar(
        select(AgentConfig).where(AgentConfig.id == agent_id, AgentConfig.owner_id == owner_id, AgentConfig.is_deleted == 0).with_for_update(),
    )
    if locked_agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    user = await db.get(Admin, target_user_id)
    if user is None or user.id == owner_id or user.status != 1 or user.is_deleted != 0:
        raise CustomException(status_code=404, custom_code=10002, detail="用户不存在或不可共享")
    recipient_id, recipient_name = user.id, user.username
    if not await can_use_agent(db, agent_id, recipient_id):
        db.add(AgentShare(agent_id=agent_id, user_id=recipient_id, is_deleted=0, status=1))
        audit(db, "agent.shared", actor_id=owner_id, target_id=recipient_id, subject=str(agent_id))
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            if not await can_use_agent(db, agent_id, recipient_id):
                raise CustomException(status_code=409, custom_code=10005, detail="授权状态已变化") from None
    return AgentShareOut(user_id=recipient_id, username=recipient_name).model_dump()


async def revoke_agent_share_access(db: AsyncSession, agent_id: int, owner_id: int, target_user_id: int) -> None:
    """撤销指定用户的智能体使用权限，并取消其未结束运行。"""
    await get_owned_agent(db, agent_id, owner_id)
    await db.scalar(select(AgentConfig.id).where(AgentConfig.id == agent_id).with_for_update())
    removed = await db.execute(delete(AgentShare).where(AgentShare.agent_id == agent_id, AgentShare.user_id == target_user_id))
    if removed.rowcount == 0:
        raise CustomException(status_code=404, custom_code=10002, detail="授权不存在")
    active_ids = (
        await db.scalars(select(AgentRun.id).where(AgentRun.agent_id == agent_id, AgentRun.owner_id == target_user_id, AgentRun.state.not_in(TERMINAL_STATES)))
    ).all()
    for run_id in active_ids:
        await request_cancel(db, run_id, target_user_id)
    audit(db, "agent.share_revoked", actor_id=owner_id, target_id=target_user_id, subject=str(agent_id))
    await db.commit()


async def update_agent_config(db: AsyncSession, agent_id: int, actor_id: int, body: AgentUpdateIn, *, settings: McpSettings | None = None) -> dict:
    """使用期望版本原子更新智能体配置，避免覆盖并发编辑。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    requested_knowledge_ids = changes.pop("knowledge_base_ids", None)
    knowledge = await selected_knowledge_bases(db, requested_knowledge_ids, actor_id) if requested_knowledge_ids is not None else None
    if requested_knowledge_ids is None and "knowledge_base_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="知识库列表不能为空")
    requested_skill_ids = changes.pop("skill_ids", None)
    selected = await selected_skills(db, requested_skill_ids, actor_id, lock=True) if requested_skill_ids is not None else None
    requested_groups = changes.pop("mcp_connections", None)
    if requested_groups is None and "mcp_connections" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="连接选择不能为 null，请用空列表清除")
    existing_groups = await connection_bindings(db, agent_id)
    grouped = (
        await validate_connection_selection(db, requested_groups, actor_id, existing=existing_groups, settings=settings)
        if requested_groups is not None
        else None
    )
    requested_tool_ids = changes.pop("tool_ids", None)
    selected_user_tools = await selected_tools(db, requested_tool_ids, actor_id) if requested_tool_ids is not None else None
    if requested_skill_ids is None and "skill_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为空")
    if requested_tool_ids is None and "tool_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Tool 列表不能为空")
    required = {
        "name",
        "system_prompt",
        "default_model_id",
        "temperature",
        "thinking_mode",
        "knowledge_mode",
        "tool_timeout_seconds",
        "enabled",
        "builtin_capabilities",
    }
    if any(changes.get(name) is None for name in required & changes.keys()):
        raise CustomException(status_code=400, custom_code=10005, detail="必填配置不能为空")
    if "builtin_capabilities" in changes:
        changes["builtin_capabilities"] = [item.value for item in body.builtin_capabilities or ()]
    if {"default_model_id", "max_output_tokens", "thinking_mode", "max_estimated_cost"} & changes.keys() or changes.get("enabled") is True:
        model = await require_available_text_model(
            db,
            changes.get("default_model_id", agent.default_model_id),
            changes.get("max_output_tokens", agent.max_output_tokens),
            changes.get("thinking_mode", agent.thinking_mode),
        )
        check_cost_pricing(model, changes.get("max_estimated_cost", agent.max_estimated_cost))
    pinned_direct = {row.tool_id: row.tool_version for row in await agent_tool_rows(db, agent_id, direct_only=True)}
    pinned_all = {row.tool_id: row.tool_version for row in await agent_tool_rows(db, agent_id)}
    direct_versions = (
        {item.id: pinned_all.get(item.id, item.current_version) for item in selected_user_tools} if selected_user_tools is not None else pinned_direct
    )
    if grouped is not None:
        for row in grouped:
            if row["tool_id"] in pinned_all and pinned_all[row["tool_id"]] != row["tool_version"]:
                raise binding_conflict(row["tool_id"])
    selected_groups = grouped if grouped is not None else existing_groups
    validate_binding_versions(direct_versions, selected_groups)
    linked_ids = set(direct_versions) | {row["tool_id"] if isinstance(row, dict) else row.tool_id for row in selected_groups}
    linked_tools = list(await db.scalars(select(UserTool).where(UserTool.id.in_(linked_ids))))
    linked_skills = selected if selected is not None else await agent_skill_rows(db, agent_id)
    await check_agent_dependencies(db, linked_skills, linked_tools)
    linked_knowledge = knowledge if knowledge is not None else await agent_knowledge_ids(db, agent_id)
    if linked_tools or linked_knowledge:
        current_model = await db.get(ModelCatalog, changes.get("default_model_id", agent.default_model_id))
        if current_model is None or ModelCapability.TOOLS not in (current_model.verified_capabilities or []):
            raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")
    if changes or selected is not None or selected_user_tools is not None or grouped is not None or knowledge is not None:
        prompt_changed = "system_prompt" in changes and changes["system_prompt"] != agent.system_prompt
        if prompt_changed:
            changes["prompt_version"] = agent.prompt_version + 1
        result = await db.execute(
            update(AgentConfig)
            .where(
                AgentConfig.id == agent_id,
                AgentConfig.owner_id == actor_id,
                AgentConfig.is_deleted == 0,
                AgentConfig.version == body.expected_version,
            )
            .values(**changes, version=AgentConfig.version + 1)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
        if prompt_changed:
            db.add(prompt_record(agent.id, changes["prompt_version"], changes["system_prompt"], actor_id))
        if selected is not None:
            await db.execute(delete(AgentSkill).where(AgentSkill.agent_id == agent_id))
            db.add_all([AgentSkill(agent_id=agent.id, skill_id=item.id, skill_version=item.current_version, is_deleted=0, status=1) for item in selected])
        if selected_user_tools is not None:
            pinned = pinned_all
            await db.execute(delete(AgentTool).where(AgentTool.agent_id == agent_id))
            db.add_all(
                [
                    AgentTool(agent_id=agent.id, tool_id=item.id, tool_version=pinned.get(item.id, item.current_version), is_deleted=0, status=1)
                    for item in selected_user_tools
                ],
            )
        if grouped is not None:
            await db.execute(delete(AgentMcpTool).where(AgentMcpTool.agent_id == agent_id))
            db.add_all([AgentMcpTool(agent_id=agent.id, **row, is_deleted=0, status=1) for row in grouped])
        if knowledge is not None:
            await db.execute(delete(AgentKnowledgeBase).where(AgentKnowledgeBase.agent_id == agent_id))
            db.add_all([AgentKnowledgeBase(agent_id=agent.id, knowledge_base_id=item.id) for item in knowledge])
        audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id)
        await db.commit()
        await db.refresh(agent)
    elif agent.version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
    return await serialize_agent(db, agent)


async def delete_agent_config(db: AsyncSession, agent_id: int, actor_id: int) -> None:
    """逻辑删除当前用户的 Agent，并取消原受共享用户的活动运行。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    result = await db.execute(
        update(AgentConfig)
        .where(AgentConfig.id == agent_id, AgentConfig.owner_id == actor_id, AgentConfig.is_deleted == 0, AgentConfig.version == agent.version)
        .values(is_deleted=1, enabled=False, version=AgentConfig.version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
    recipients = (await db.scalars(select(AgentShare.user_id).where(AgentShare.agent_id == agent_id))).all()
    await db.execute(delete(AgentShare).where(AgentShare.agent_id == agent_id))
    if recipients:
        active_runs = (
            await db.execute(
                select(AgentRun.id, AgentRun.owner_id).where(
                    AgentRun.agent_id == agent_id,
                    AgentRun.owner_id.in_(recipients),
                    AgentRun.state.not_in(TERMINAL_STATES),
                ),
            )
        ).all()
        for run_id, owner_id in active_runs:
            await request_cancel(db, run_id, owner_id)
    audit(db, "agent.deleted", actor_id=actor_id, target_id=agent_id)
    await db.commit()


async def preview_agent_tool_upgrades(db: AsyncSession, agent_id: int, actor_id: int, *, settings: McpSettings | None = None) -> dict:
    """仅所有者可预览已授权工具版本升级导致的 Schema 与审批变化。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    return await agent_upgrade_preview(db, agent, settings=settings)


async def apply_agent_tool_upgrades(db: AsyncSession, agent_id: int, actor_id: int, body: AgentToolUpgradeIn, *, settings: McpSettings | None = None) -> dict:
    """以幂等操作回执提交选定 Agent 工具版本升级。"""
    agent = await get_owned_agent(db, agent_id, actor_id)
    replay = await replay_operation(db, actor_id, McpOperationKind.AGENT_UPGRADE, agent_id, body)
    if replay is not None:
        return replay
    try:
        result = await apply_agent_upgrades(db, agent, body, settings=settings)
        await db.commit()
    except (IntegrityError, CustomException) as exc:
        await db.rollback()
        replay = await replay_operation(db, actor_id, McpOperationKind.AGENT_UPGRADE, agent_id, body)
        if replay is not None:
            return replay
        if isinstance(exc, CustomException):
            raise
        raise CustomException(status_code=409, custom_code=10005, detail="升级发生并发变化，请重新预览") from None
    return result
