# -*- coding: utf-8 -*-
"""私有 Agent 配置、共享授权与工具版本升级服务。"""

from decimal import Decimal

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.agent import AgentShare
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.models.tool import AgentTool, UserTool
from app.schemas.agent import (
    AgentCreateIn,
    AgentOut,
    AgentPageOut,
    AgentShareOut,
    AgentUpdateIn,
    DefaultAgentSummaryOut,
    SharedAgentOut,
)
from app.services.agents.access import can_use_agent
from app.services.mcp.bindings import (
    agent_mcp_connection_output,
    agent_mcp_connections,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.auth.identity import audit
from app.services.providers.model_availability import check_model_eligibility
from app.services.agents.prompt_history import prompt_record
from app.services.runs.lifecycle import TERMINAL_STATES, request_cancel
from app.services.skills.bindings import agent_skill_ids, replace_agent_skills, validate_agent_skills
from app.services.tools.user_tools import agent_tool_rows, selected_tools


async def serialize_agent(db: AsyncSession, agent: AgentConfig) -> dict:
    data = AgentOut.model_validate(agent).model_dump(mode="json")
    data["skill_ids"] = await agent_skill_ids(db, agent.id)
    data["tool_ids"] = [row.tool_id for row in await agent_tool_rows(db, agent.id)]
    data["mcp_connections"] = await agent_mcp_connection_output(db, agent.id)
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
        reason_code, detail = issue
        data = {"reason": model.availability_failure} if (model is not None and model.availability_failure) else None
        raise CustomException(status_code=409, custom_code=10005, detail=detail, data=data)
    assert model is not None
    return model


SYSTEM_DEFAULT_AGENT_NAME = "Y-Point 主控助手"
SYSTEM_DEFAULT_AGENT_DESCRIPTION = "平台默认主控智能体，负责日常对话与多智能体任务编排。"
SYSTEM_DEFAULT_AGENT_WELCOME = "你好！我是 Y-Point 主控助手，可以直接为你解答问题，或输入 @ 指定专职智能体协作执行。"
SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT = (
    "你是 Y-Point 企业级智能体平台的默认主控助手，以专业、清晰、务实的风格优先直接、独立地解决用户问题；"
    "仅在用户显式 @ 指定、任务强命中专职智能体职责或确有必要隔离上下文时再协作调度子代理。"
)


async def ensure_system_default_agent(db: AsyncSession, *, fallback_owner_id: int = 0) -> AgentConfig:
    """幂等读取或初始化全局唯一的平台默认主控智能体。"""
    existing = await db.scalar(
        select(AgentConfig)
        .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
        .order_by(AgentConfig.id.asc())
        .limit(1)
    )
    if existing is not None:
        return existing

    owner_id = await db.scalar(
        select(Admin.id)
        .where(Admin.role == UserRole.ADMIN, Admin.is_deleted == 0)
        .order_by(Admin.id.asc())
        .limit(1)
    )
    if owner_id is None:
        owner_id = await db.scalar(
            select(Admin.id).where(Admin.is_deleted == 0).order_by(Admin.id.asc()).limit(1)
        )
    resolved_owner = int(owner_id) if owner_id is not None else int(fallback_owner_id)

    try:
        async with db.begin_nested():
            agent = AgentConfig(
                owner_id=resolved_owner,
                name=SYSTEM_DEFAULT_AGENT_NAME,
                description=SYSTEM_DEFAULT_AGENT_DESCRIPTION,
                icon="sparkles",
                system_prompt=SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT,
                prompt_version=1,
                welcome_message=SYSTEM_DEFAULT_AGENT_WELCOME,
                default_model_id=None,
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
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(agent)
            await db.flush()
            db.add(prompt_record(agent.id, 1, agent.system_prompt, resolved_owner if resolved_owner > 0 else None))
            await db.flush()
            return agent
    except IntegrityError:
        existing = await db.scalar(
            select(AgentConfig)
            .where(AgentConfig.is_system_default.is_(True), AgentConfig.is_deleted == 0)
            .order_by(AgentConfig.id.asc())
            .limit(1)
        )
        if existing is not None:
            return existing
        raise


async def get_default_agent_summary(db: AsyncSession, actor: Admin) -> dict:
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
    """读取当前用户可管理的 Agent；系统默认主控仅允许管理员读取与编辑。"""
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


async def create_agent_config(db: AsyncSession, actor_id: int, body: AgentCreateIn) -> dict:
    """验证默认模型与关联资源后创建私有 Agent 配置。"""
    model = await require_available_text_model(db, body.default_model_id, body.max_output_tokens, body.thinking_mode)
    skill_bindings = await validate_agent_skills(db, body.skill_ids, actor_id, lock=True)
    tools = await selected_tools(db, body.tool_ids, actor_id)
    mcp_bindings = await validate_agent_mcp_connections(db, [group.model_dump() for group in body.mcp_connections], actor_id)
    if (tools or mcp_bindings) and ModelCapability.TOOLS not in (model.verified_capabilities or []):
        raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")
    agent = AgentConfig(
        owner_id=actor_id,
        **body.model_dump(exclude={"skill_ids", "tool_ids", "mcp_connections"}),
        version=1,
        is_deleted=0,
        status=1,
    )
    agent.builtin_capabilities = [item.value for item in body.builtin_capabilities]
    db.add(agent)
    await db.flush()
    db.add(prompt_record(agent.id, agent.prompt_version, agent.system_prompt, actor_id))
    await replace_agent_skills(db, agent.id, skill_bindings)
    db.add_all([AgentTool(agent_id=agent.id, tool_id=item.id, tool_version=item.current_version, is_deleted=0, status=1) for item in tools])
    await replace_agent_mcp_connections(db, agent.id, mcp_bindings)
    audit(db, "agent.created", actor_id=actor_id, target_id=agent.id)
    await db.commit()
    await db.refresh(agent)
    return await serialize_agent(db, agent)


async def list_owned_agents(db: AsyncSession, actor_id: int, page: int, page_size: int) -> dict:
    """分页返回当前用户未删除的私有专职 Agent 配置（不含系统默认主控）。"""
    condition = (
        AgentConfig.owner_id == actor_id,
        AgentConfig.is_deleted == 0,
        AgentConfig.is_system_default.is_(False),
    )
    total = await db.scalar(select(func.count()).select_from(AgentConfig).where(*condition))
    items = (await db.scalars(select(AgentConfig).where(*condition).order_by(AgentConfig.id.desc()).offset((page - 1) * page_size).limit(page_size))).all()
    result = AgentPageOut(items=[AgentOut.model_validate(item) for item in items], total=total or 0, page=page, page_size=page_size)
    data = result.model_dump(mode="json")
    data["items"] = [await serialize_agent(db, item) for item in items]
    return data


async def list_shared_agents_for_user(db: AsyncSession, actor_id: int) -> list[dict]:
    """列出显式共享给当前用户且未删除的专职智能体安全资料。"""
    agents = (
        await db.scalars(
            select(AgentConfig)
            .join(AgentShare, AgentShare.agent_id == AgentConfig.id)
            .where(
                AgentShare.user_id == actor_id,
                AgentConfig.is_deleted == 0,
                AgentConfig.is_system_default.is_(False),
            )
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


async def list_agent_share_users(db: AsyncSession, agent_id: int, owner_id: int, *, is_admin: bool = False) -> list[dict]:
    """向所有者列出显式获授权的用户列表。"""
    agent = await get_owned_agent(db, agent_id, owner_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体已默认对全员开放，无需单独共享")
    rows = (
        (await db.execute(select(Admin).join(AgentShare, AgentShare.user_id == Admin.id).where(AgentShare.agent_id == agent_id).order_by(Admin.id)))
        .scalars()
        .all()
    )
    return [AgentShareOut(user_id=user.id, username=user.username).model_dump() for user in rows]


async def grant_agent_share_access(db: AsyncSession, agent_id: int, owner_id: int, target_user_id: int, *, is_admin: bool = False) -> dict:
    """校验所有权和目标用户状态，幂等授予智能体使用权限并记录审计。"""
    agent = await get_owned_agent(db, agent_id, owner_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体已默认对全员开放，无需单独共享")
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


async def revoke_agent_share_access(db: AsyncSession, agent_id: int, owner_id: int, target_user_id: int, *, is_admin: bool = False) -> None:
    """撤销指定用户的智能体使用权限，并取消其未结束运行。"""
    agent = await get_owned_agent(db, agent_id, owner_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体已默认对全员开放，无需单独共享")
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


async def update_agent_config(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentUpdateIn,
    *,
    is_admin: bool = False,
) -> dict:
    """使用期望版本原子更新智能体配置，避免覆盖并发编辑。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    requested_skill_ids = changes.pop("skill_ids", None)
    selected_skill_bindings = await validate_agent_skills(db, requested_skill_ids, actor_id, lock=True) if requested_skill_ids is not None else None
    requested_groups = changes.pop("mcp_connections", None)
    if requested_groups is None and "mcp_connections" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="连接选择不能为 null，请用空列表清除")
    existing_groups = await agent_mcp_connections(db, agent_id)
    grouped = await validate_agent_mcp_connections(db, requested_groups, actor_id) if requested_groups is not None else None
    requested_tool_ids = changes.pop("tool_ids", None)
    selected_user_tools = await selected_tools(db, requested_tool_ids, actor_id) if requested_tool_ids is not None else None
    if requested_skill_ids is None and "skill_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Skill 列表不能为空")
    if requested_tool_ids is None and "tool_ids" in body.model_fields_set:
        raise CustomException(status_code=400, custom_code=10005, detail="Tool 列表不能为空")
    required = {
        "name",
        "system_prompt",
        "temperature",
        "thinking_mode",
        "tool_timeout_seconds",
        "enabled",
        "builtin_capabilities",
    }
    if not agent.is_system_default:
        required.add("default_model_id")
    if any(changes.get(name) is None for name in required & changes.keys()):
        raise CustomException(status_code=400, custom_code=10005, detail="必填配置不能为空")
    if "builtin_capabilities" in changes:
        changes["builtin_capabilities"] = [item.value for item in body.builtin_capabilities or ()]
    if agent.is_system_default:
        if changes.get("enabled") is False:
            raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体不可停用")
        if "builtin_capabilities" in changes and BuiltinCapability.SUBAGENT_DELEGATION.value not in changes["builtin_capabilities"]:
            raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体必须保留子代理委派能力")
    resolved_model_id = changes["default_model_id"] if "default_model_id" in changes else agent.default_model_id
    if resolved_model_id is not None and (
        {"default_model_id", "max_output_tokens", "thinking_mode"} & changes.keys() or changes.get("enabled") is True
    ):
        await require_available_text_model(
            db,
            resolved_model_id,
            changes.get("max_output_tokens", agent.max_output_tokens),
            changes.get("thinking_mode", agent.thinking_mode),
        )
    pinned_direct = {row.tool_id: row.tool_version for row in await agent_tool_rows(db, agent_id)}
    direct_versions = (
        {item.id: pinned_direct.get(item.id, item.current_version) for item in selected_user_tools} if selected_user_tools is not None else pinned_direct
    )
    selected_groups = grouped if grouped is not None else existing_groups
    linked_tools = list(await db.scalars(select(UserTool).where(UserTool.id.in_(set(direct_versions))))) if direct_versions else []
    if (linked_tools or selected_groups) and resolved_model_id is not None:
        current_model = await db.get(ModelCatalog, resolved_model_id)
        if current_model is None or ModelCapability.TOOLS not in (current_model.verified_capabilities or []):
            raise CustomException(status_code=409, custom_code=10005, detail="默认模型尚未通过工具调用能力验证")
    if changes or selected_skill_bindings is not None or selected_user_tools is not None or grouped is not None:
        prompt_changed = "system_prompt" in changes and changes["system_prompt"] != agent.system_prompt
        if prompt_changed:
            changes["prompt_version"] = agent.prompt_version + 1
        where_clauses = [
            AgentConfig.id == agent_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == body.expected_version,
        ]
        if agent.is_system_default:
            where_clauses.append(AgentConfig.is_system_default.is_(True))
        else:
            where_clauses.append(AgentConfig.owner_id == actor_id)
        result = await db.execute(
            update(AgentConfig)
            .where(*where_clauses)
            .values(**changes, version=AgentConfig.version + 1)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
        if prompt_changed:
            db.add(prompt_record(agent.id, changes["prompt_version"], changes["system_prompt"], actor_id))
        if selected_skill_bindings is not None:
            await replace_agent_skills(db, agent.id, selected_skill_bindings)
        if selected_user_tools is not None:
            await db.execute(delete(AgentTool).where(AgentTool.agent_id == agent_id))
            db.add_all(
                [
                    AgentTool(agent_id=agent.id, tool_id=item.id, tool_version=pinned_direct.get(item.id, item.current_version), is_deleted=0, status=1)
                    for item in selected_user_tools
                ],
            )
        if grouped is not None:
            await replace_agent_mcp_connections(db, agent.id, grouped)
        audit(db, "agent.updated", actor_id=actor_id, target_id=agent_id)
        await db.commit()
        await db.refresh(agent)
    elif agent.version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
    return await serialize_agent(db, agent)


async def delete_agent_config(db: AsyncSession, agent_id: int, actor_id: int, *, is_admin: bool = False) -> None:
    """逻辑删除当前用户的 Agent，并取消原受共享用户的活动运行。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    if agent.is_system_default:
        raise CustomException(status_code=400, custom_code=10006, detail="系统默认主控智能体不可删除")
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
