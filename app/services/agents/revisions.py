# -*- coding: utf-8 -*-
"""Agent 不可变修订版本（AgentRevision）发布、差异比对、O(1) 全配置回滚与依赖版本健康/升级服务。"""

from decimal import Decimal
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.models.agent import AgentConfig, AgentRevision
from app.models.provider import ModelCatalog, ProviderConnection
from app.schemas.agent import (
    AgentBindingsHealthOut,
    AgentBindingsUpgradeIn,
    AgentOut,
    AgentOutdatedBindingOut,
    AgentRevisionDetailOut,
    AgentRevisionPublishIn,
    AgentRevisionRollbackIn,
    AgentRevisionSummaryOut,
)
from app.services.agents.access import can_edit_agent, invalidate_agent_access_cache
from app.services.agents.spec import (
    build_agent_spec,
    compute_prompt_digest,
    compute_spec_hash,
    diff_agent_specs,
    normalize_delegation_card,
)
from app.services.auth.identity import audit
from app.services.mcp.bindings import (
    agent_mcp_connection_output,
    replace_agent_mcp_connections,
    validate_agent_mcp_connections,
)
from app.services.providers.availability import check_model_eligibility
from app.services.skills.bindings import (
    batch_agent_skill_bindings,
    inspect_agent_skill_upgrades,
    replace_agent_skills,
    upgrade_agent_skill_bindings,
    validate_pinned_agent_skills,
)
from app.services.tools.user_tools import (
    batch_agent_tool_bindings,
    inspect_agent_tool_upgrades,
    replace_agent_tools,
    upgrade_agent_tool_bindings,
    validate_pinned_agent_tools,
)


async def _require_editable_agent(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    is_admin: bool = False,
) -> AgentConfig:
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id, AgentConfig.is_deleted == 0))
    if agent is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if not await can_edit_agent(db, agent_id, actor_id, is_admin=is_admin):
        if agent.is_system_default:
            raise CustomException(status_code=403, custom_code=10003, detail="仅管理员可配置系统默认主控智能体")
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


def build_spec_from_agent(
    agent: AgentConfig,
    *,
    skill_bindings: list[tuple[int, int]],
    tool_bindings: list[tuple[int, int]],
    mcp_connections: list[dict[str, Any]],
) -> dict[str, Any]:
    """从当前 ORM 对象与已加载的绑定快照构建规范化 AgentSpec。"""
    return build_agent_spec(
        name=agent.name,
        description=agent.description,
        icon=agent.icon,
        category=agent.category,
        tags=agent.tags,
        system_prompt=agent.system_prompt,
        prompt_variables=agent.prompt_variables,
        welcome_message=agent.welcome_message,
        default_model_id=agent.default_model_id,
        summary_model_id=agent.summary_model_id,
        fallback_model_ids=agent.fallback_model_ids,
        temperature=agent.temperature,
        max_output_tokens=agent.max_output_tokens,
        thinking_mode=agent.thinking_mode,
        model_timeout_seconds=agent.model_timeout_seconds,
        tool_timeout_seconds=agent.tool_timeout_seconds,
        max_model_calls=agent.max_model_calls,
        max_tool_calls=agent.max_tool_calls,
        max_total_tokens=agent.max_total_tokens,
        enabled=agent.enabled,
        builtin_capabilities=agent.builtin_capabilities,
        delegation_card=agent.delegation_card,
        skill_bindings=skill_bindings,
        tool_bindings=tool_bindings,
        mcp_connections=mcp_connections,
    )


def create_revision_record(
    agent_id: int,
    revision: int,
    spec: dict[str, Any],
    *,
    editor_id: int | None,
    change_note: str | None = None,
) -> AgentRevision:
    """生成一条不可变全配置修订版本 ORM 记录。"""
    prompt_content = str(spec.get("system_prompt") or "")
    return AgentRevision(
        agent_id=agent_id,
        revision=revision,
        spec=spec,
        spec_hash=compute_spec_hash(spec),
        prompt_content=prompt_content,
        prompt_digest=compute_prompt_digest(prompt_content),
        change_note=(change_note.strip()[:512] if isinstance(change_note, str) and change_note.strip() else None),
        editor_id=editor_id,
    )


async def read_agent_revision(db: AsyncSession, agent_id: int, revision: int) -> AgentRevision:
    """读取指定智能体的不可变修订记录，不存在则抛出 404。"""
    row = await db.get(AgentRevision, (agent_id, revision))
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="智能体修订版本不存在")
    return row


async def _load_live_bindings(
    db: AsyncSession,
    agent_id: int,
) -> tuple[list[tuple[int, int]], list[tuple[int, int]], list[dict[str, Any]]]:
    skills_map = await batch_agent_skill_bindings(db, [agent_id])
    tools_map = await batch_agent_tool_bindings(db, [agent_id])
    mcp_list = await agent_mcp_connection_output(db, agent_id)
    return skills_map.get(agent_id, []), tools_map.get(agent_id, []), mcp_list


def _serialize_agent_with_bindings(
    agent: AgentConfig,
    *,
    skill_bindings: list[tuple[int, int]],
    tool_bindings: list[tuple[int, int]],
    mcp_connections: list[dict[str, Any]],
) -> dict[str, Any]:
    data = AgentOut.model_validate(
        {
            "id": agent.id,
            "owner_id": agent.owner_id,
            "name": agent.name,
            "description": agent.description,
            "icon": agent.icon,
            "category": agent.category,
            "tags": list(agent.tags or ()),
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
            "version": agent.version,
            "skill_ids": [sid for sid, _ver in skill_bindings],
            "tool_ids": [tid for tid, _ver in tool_bindings],
            "mcp_connections": mcp_connections,
            "create_time": agent.create_time,
            "update_time": agent.update_time,
        }
    ).model_dump(mode="json")
    return data


async def list_agent_revisions(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    is_admin: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    """分页列出智能体的不可变修订版本历史。"""
    agent = await _require_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    total = await db.scalar(select(func.count()).select_from(AgentRevision).where(AgentRevision.agent_id == agent_id))
    rows = list(
        (
            await db.scalars(
                select(AgentRevision)
                .where(AgentRevision.agent_id == agent_id)
                .order_by(AgentRevision.revision.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    items = [
        AgentRevisionSummaryOut(
            agent_id=row.agent_id,
            revision=row.revision,
            spec_hash=row.spec_hash,
            prompt_digest=row.prompt_digest,
            change_note=row.change_note,
            editor_id=row.editor_id,
            published_at=row.published_at,
            is_published=row.revision == agent.published_revision,
        ).model_dump(mode="json")
        for row in rows
    ]
    return {
        "items": items,
        "total": int(total or 0),
        "page": page,
        "page_size": page_size,
        "published_revision": agent.published_revision,
        "latest_revision": agent.prompt_version,
    }


async def get_agent_revision_detail(
    db: AsyncSession,
    agent_id: int,
    revision: int,
    actor_id: int,
    *,
    base_revision: int | None = None,
    is_admin: bool = False,
) -> dict[str, Any]:
    """查看指定修订版本全量快照，并可选与基准版本进行全字段结构化 Diff。"""
    agent = await _require_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    target = await read_agent_revision(db, agent_id, revision)
    prompt_diff = ""
    field_changes: list[dict[str, Any]] = []
    if base_revision is not None:
        base = await read_agent_revision(db, agent_id, base_revision)
        prompt_diff, field_changes = diff_agent_specs(
            base.spec or {"system_prompt": base.prompt_content},
            target.spec or {"system_prompt": target.prompt_content},
            base_label=f"v{base_revision}",
            target_label=f"v{revision}",
        )
    return AgentRevisionDetailOut(
        agent_id=target.agent_id,
        revision=target.revision,
        spec_hash=target.spec_hash,
        prompt_digest=target.prompt_digest,
        change_note=target.change_note,
        editor_id=target.editor_id,
        published_at=target.published_at,
        is_published=target.revision == agent.published_revision,
        prompt_content=target.prompt_content,
        spec=dict(target.spec or {}),
        prompt_diff=prompt_diff,
        field_changes=field_changes,
    ).model_dump(mode="json")


async def publish_agent_revision(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentRevisionPublishIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """将当前草稿配置冻结发布为新的不可变修订版本；若最新修订与当前规格完全一致，则直接推进 published_revision 避免重复版本。"""
    agent = await _require_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    skill_bindings, tool_bindings, mcp_connections = await _load_live_bindings(db, agent_id)
    spec = build_spec_from_agent(
        agent,
        skill_bindings=skill_bindings,
        tool_bindings=tool_bindings,
        mcp_connections=mcp_connections,
    )
    spec_hash = compute_spec_hash(spec)
    latest_rev = await db.scalar(
        select(AgentRevision)
        .where(AgentRevision.agent_id == agent_id)
        .order_by(AgentRevision.revision.desc())
        .limit(1)
    )
    if latest_rev is not None and latest_rev.spec_hash == spec_hash:
        if agent.published_revision == latest_rev.revision:
            if agent.version != body.expected_version:
                raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
            return _serialize_agent_with_bindings(
                agent,
                skill_bindings=skill_bindings,
                tool_bindings=tool_bindings,
                mcp_connections=mcp_connections,
            )
        target_rev = latest_rev.revision
        update_values: dict[str, Any] = {
            "published_revision": target_rev,
            "version": AgentConfig.version + 1,
        }
        rev_record: AgentRevision | None = None
    else:
        target_rev = max(agent.prompt_version, latest_rev.revision if latest_rev is not None else 0) + 1
        update_values = {
            "prompt_version": target_rev,
            "published_revision": target_rev,
            "version": AgentConfig.version + 1,
        }
        rev_record = create_revision_record(
            agent_id,
            target_rev,
            spec,
            editor_id=actor_id,
            change_note=body.change_note or f"发布 v{target_rev}",
        )

    result = await db.execute(
        update(AgentConfig)
        .where(
            AgentConfig.id == agent_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == body.expected_version,
        )
        .values(**update_values)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")
    if rev_record is not None:
        db.add(rev_record)
    audit(db, "agent.revision_published", actor_id=actor_id, target_id=agent_id, subject=f"v{target_rev}")
    await db.commit()
    await db.refresh(agent)
    invalidate_agent_access_cache(agent_id)
    return _serialize_agent_with_bindings(
        agent,
        skill_bindings=skill_bindings,
        tool_bindings=tool_bindings,
        mcp_connections=mcp_connections,
    )


def _validate_loaded_rollback_model(
    model: ModelCatalog | None,
    provider: ProviderConnection | None,
    *,
    max_output_tokens: int | None,
    thinking_mode: str,
    requires_tools: bool,
    role_label: str,
) -> None:
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=max_output_tokens,
        thinking_mode=thinking_mode,
        requires_tools=requires_tools,
    )
    if issue is not None:
        raise CustomException(status_code=409, custom_code=10005, detail=f"回滚依赖的{role_label}不可用：{issue[1]}")


async def rollback_agent_revision(
    db: AsyncSession,
    agent_id: int,
    target_revision: int,
    actor_id: int,
    body: AgentRevisionRollbackIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """O(1) 全配置回滚：先校验历史快照依赖资源有效性，再原子恢复完整 AgentSpec 与绑定并生成新修订号。"""
    agent = await _require_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    target = await read_agent_revision(db, agent_id, target_revision)
    spec = dict(target.spec or {})
    if not spec:
        raise CustomException(status_code=409, custom_code=10005, detail="目标修订版本缺少完整规格快照，无法回滚")

    restored_name = str(spec.get("name") or agent.name)
    restored_prompt = str(spec.get("system_prompt") if "system_prompt" in spec else target.prompt_content)
    restored_temp = Decimal(str(spec.get("temperature", agent.temperature)))
    restored_thinking = str(spec.get("thinking_mode") or agent.thinking_mode or ModelThinkingMode.AUTO)
    restored_max_output = spec.get("max_output_tokens")
    restored_default_model_id = spec.get("default_model_id")
    restored_summary_model_id = spec.get("summary_model_id")
    restored_fallback_ids = [int(mid) for mid in (spec.get("fallback_model_ids") or ()) if isinstance(mid, int)]
    restored_caps = list(spec.get("builtin_capabilities") or agent.builtin_capabilities or [])
    if agent.is_system_default and BuiltinCapability.SUBAGENT_DELEGATION.value not in restored_caps:
        restored_caps.append(BuiltinCapability.SUBAGENT_DELEGATION.value)
    restored_enabled = True if agent.is_system_default else bool(spec.get("enabled", True))
    restored_card = normalize_delegation_card(spec.get("delegation_card"))
    restored_skills: list[tuple[int, int]] = [
        (int(item["skill_id"]), int(item["skill_version"]))
        for item in (spec.get("skill_bindings") or ())
        if isinstance(item, dict) and "skill_id" in item and "skill_version" in item
    ]
    restored_tools: list[tuple[int, int]] = [
        (int(item["tool_id"]), int(item["tool_version"]))
        for item in (spec.get("tool_bindings") or ())
        if isinstance(item, dict) and "tool_id" in item and "tool_version" in item
    ]
    restored_mcp: list[dict[str, Any]] = [
        {
            "connection_id": int(item["connection_id"]),
            "selection_mode": str(item.get("selection_mode") or "all"),
            "allowed_tool_names": list(item.get("allowed_tool_names") or ()),
            "approval_mode": str(item.get("approval_mode") or "inherit"),
        }
        for item in (spec.get("mcp_connections") or ())
        if isinstance(item, dict) and "connection_id" in item
    ]

    if not agent.is_system_default and restored_default_model_id is None:
        raise CustomException(status_code=400, custom_code=10005, detail="目标修订版本缺少默认模型，无法回滚")
    if restored_fallback_ids:
        if len(restored_fallback_ids) != len(set(restored_fallback_ids)):
            raise CustomException(status_code=400, custom_code=10005, detail="备选回退模型链存在重复模型")
        if restored_default_model_id is not None and int(restored_default_model_id) in restored_fallback_ids:
            raise CustomException(status_code=400, custom_code=10005, detail="备选模型不能与默认模型相同")

    referenced_model_ids = sorted(
        {
            int(mid)
            for mid in (restored_default_model_id, restored_summary_model_id, *restored_fallback_ids)
            if mid is not None
        }
    )
    models_by_id: dict[int, ModelCatalog] = {}
    providers_by_id: dict[int, ProviderConnection] = {}
    if referenced_model_ids:
        models_by_id = {
            item.id: item
            for item in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(referenced_model_ids)))).all()
        }
        provider_ids = sorted({item.provider_id for item in models_by_id.values() if item.provider_id is not None})
        if provider_ids:
            providers_by_id = {
                item.id: item
                for item in (
                    await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(provider_ids)))
                ).all()
            }

    def _model_and_provider(mid: int) -> tuple[ModelCatalog | None, ProviderConnection | None]:
        model = models_by_id.get(mid)
        provider = providers_by_id.get(model.provider_id) if model is not None else None
        return model, provider

    if restored_default_model_id is not None:
        model, provider = _model_and_provider(int(restored_default_model_id))
        _validate_loaded_rollback_model(
            model,
            provider,
            max_output_tokens=restored_max_output,
            thinking_mode=restored_thinking,
            requires_tools=bool(restored_tools or restored_mcp),
            role_label="默认模型",
        )
    if restored_summary_model_id is not None:
        model, provider = _model_and_provider(int(restored_summary_model_id))
        _validate_loaded_rollback_model(
            model,
            provider,
            max_output_tokens=None,
            thinking_mode=ModelThinkingMode.AUTO,
            requires_tools=False,
            role_label="摘要模型",
        )
    for fb_id in restored_fallback_ids:
        model, provider = _model_and_provider(fb_id)
        _validate_loaded_rollback_model(
            model,
            provider,
            max_output_tokens=restored_max_output,
            thinking_mode=restored_thinking,
            requires_tools=False,
            role_label=f"备选模型 #{fb_id}",
        )
    try:
        await validate_pinned_agent_skills(db, restored_skills, actor_id)
        await validate_pinned_agent_tools(db, restored_tools, actor_id)
        restored_mcp = await validate_agent_mcp_connections(db, restored_mcp, actor_id)
    except CustomException as exc:
        if exc.status_code == 404:
            raise CustomException(status_code=409, custom_code=10005, detail=f"回滚依赖资源已删除或已取消授权：{exc.detail}") from None
        raise

    new_revision = agent.prompt_version + 1
    values: dict[str, Any] = {
        "name": restored_name,
        "description": spec.get("description"),
        "icon": spec.get("icon"),
        "category": spec.get("category"),
        "tags": list(spec.get("tags") or ()),
        "system_prompt": restored_prompt,
        "prompt_variables": list(spec.get("prompt_variables") or ()),
        "welcome_message": spec.get("welcome_message"),
        "default_model_id": restored_default_model_id,
        "summary_model_id": restored_summary_model_id,
        "fallback_model_ids": restored_fallback_ids,
        "temperature": restored_temp,
        "max_output_tokens": restored_max_output,
        "thinking_mode": restored_thinking,
        "model_timeout_seconds": spec.get("model_timeout_seconds"),
        "tool_timeout_seconds": int(spec.get("tool_timeout_seconds") or agent.tool_timeout_seconds),
        "max_model_calls": spec.get("max_model_calls"),
        "max_tool_calls": spec.get("max_tool_calls"),
        "max_total_tokens": spec.get("max_total_tokens"),
        "enabled": restored_enabled,
        "builtin_capabilities": restored_caps,
        "delegation_card": restored_card,
        "prompt_version": new_revision,
        "published_revision": new_revision,
        "version": AgentConfig.version + 1,
    }
    result = await db.execute(
        update(AgentConfig)
        .where(
            AgentConfig.id == agent_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == body.expected_version,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")

    await replace_agent_skills(db, agent_id, restored_skills)
    await replace_agent_tools(db, agent_id, restored_tools)
    await replace_agent_mcp_connections(db, agent_id, restored_mcp)

    rebuilt_spec = build_agent_spec(
        name=restored_name,
        description=values["description"],
        icon=values["icon"],
        category=values["category"],
        tags=values["tags"],
        system_prompt=restored_prompt,
        prompt_variables=values["prompt_variables"],
        welcome_message=values["welcome_message"],
        default_model_id=values["default_model_id"],
        summary_model_id=values["summary_model_id"],
        fallback_model_ids=values["fallback_model_ids"],
        temperature=restored_temp,
        max_output_tokens=values["max_output_tokens"],
        thinking_mode=restored_thinking,
        model_timeout_seconds=values["model_timeout_seconds"],
        tool_timeout_seconds=values["tool_timeout_seconds"],
        max_model_calls=values["max_model_calls"],
        max_tool_calls=values["max_tool_calls"],
        max_total_tokens=values["max_total_tokens"],
        enabled=restored_enabled,
        builtin_capabilities=restored_caps,
        delegation_card=restored_card,
        skill_bindings=restored_skills,
        tool_bindings=restored_tools,
        mcp_connections=restored_mcp,
    )
    note = body.change_note or f"回滚至 v{target_revision}"
    db.add(create_revision_record(agent_id, new_revision, rebuilt_spec, editor_id=actor_id, change_note=note))
    audit(db, "agent.revision_rolled_back", actor_id=actor_id, target_id=agent_id, subject=f"v{target_revision}->v{new_revision}")
    await db.commit()
    await db.refresh(agent)
    invalidate_agent_access_cache(agent_id)
    return _serialize_agent_with_bindings(
        agent,
        skill_bindings=restored_skills,
        tool_bindings=restored_tools,
        mcp_connections=restored_mcp,
    )


async def inspect_agent_bindings_health(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """检查 Agent 绑定的 Skill 与脚本工具是否存在可升级的新版本。"""
    await _require_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    outdated_skills = await inspect_agent_skill_upgrades(db, agent_id)
    outdated_tools = await inspect_agent_tool_upgrades(db, agent_id)
    combined = [AgentOutdatedBindingOut(**item) for item in (*outdated_skills, *outdated_tools)]
    return AgentBindingsHealthOut(outdated_count=len(combined), items=combined).model_dump(mode="json")


async def upgrade_agent_bindings(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentBindingsUpgradeIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """将 Agent 已绑定的过期 Skill/Tool 一键升级至最新已验证版本，并可选同步发布新修订版。"""
    agent = await _require_editable_agent(db, agent_id, actor_id, is_admin=is_admin)
    if agent.version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")

    upgraded_skills = await upgrade_agent_skill_bindings(db, agent_id) if body.upgrade_skills else 0
    upgraded_tools = await upgrade_agent_tool_bindings(db, agent_id) if body.upgrade_tools else 0

    if upgraded_skills == 0 and upgraded_tools == 0:
        skill_bindings, tool_bindings, mcp_connections = await _load_live_bindings(db, agent_id)
        return {
            "upgraded_skills": 0,
            "upgraded_tools": 0,
            "agent": _serialize_agent_with_bindings(
                agent,
                skill_bindings=skill_bindings,
                tool_bindings=tool_bindings,
                mcp_connections=mcp_connections,
            ),
        }

    new_revision = agent.prompt_version + 1
    values: dict[str, Any] = {
        "prompt_version": new_revision,
        "version": AgentConfig.version + 1,
    }
    if body.publish:
        values["published_revision"] = new_revision
    result = await db.execute(
        update(AgentConfig)
        .where(
            AgentConfig.id == agent_id,
            AgentConfig.is_deleted == 0,
            AgentConfig.version == body.expected_version,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="智能体配置版本已变化")

    skill_bindings, tool_bindings, mcp_connections = await _load_live_bindings(db, agent_id)
    spec = build_spec_from_agent(
        agent,
        skill_bindings=skill_bindings,
        tool_bindings=tool_bindings,
        mcp_connections=mcp_connections,
    )
    db.add(
        create_revision_record(
            agent_id,
            new_revision,
            spec,
            editor_id=actor_id,
            change_note=f"升级依赖绑定（Skill +{upgraded_skills} / Tool +{upgraded_tools}）",
        )
    )
    audit(db, "agent.bindings_upgraded", actor_id=actor_id, target_id=agent_id)
    await db.commit()
    await db.refresh(agent)
    return {
        "upgraded_skills": upgraded_skills,
        "upgraded_tools": upgraded_tools,
        "agent": _serialize_agent_with_bindings(
            agent,
            skill_bindings=skill_bindings,
            tool_bindings=tool_bindings,
            mcp_connections=mcp_connections,
        ),
    }
