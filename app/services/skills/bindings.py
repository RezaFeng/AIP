# -*- coding: utf-8 -*-

"""Skill 跨业务域绑定边界：Agent/Run 快照、L1 单条标量摘要、L2 实时鉴权激活与 L3 按激活懒水合。

app/models/skill.py 严格私有于 app/services/skills/；agents、sessions、workspace 仅通过本模块协作。
"""

import asyncio
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

from sqlalchemy import delete, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.governance import GranteeType, ResourceType
from app.core.security import RequestActorContext
from app.core.settings import AppSettings
from app.core.tenant import require_current_tenant_id
from app.models.run import AgentRun
from app.models.skill import AgentSkill, RunSkill, Skill, SkillVersion
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    load_effective_grants,
    principal_context_from_actor,
    resolve_principal_context,
    resolve_skill_max_approved_version,
)
from app.services.sandbox.sessions import SandboxSkillFileSpec
from app.services.skills.package import read_cached_file_bytes
from app.services.skills.registry import ensure_version_package_dir


async def agent_skill_ids(db: AsyncSession, agent_id: int) -> list[int]:
    return list((await db.scalars(select(AgentSkill.skill_id).where(AgentSkill.agent_id == agent_id).order_by(AgentSkill.id))).all())


async def batch_agent_skill_bindings(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, list[tuple[int, int]]]:
    """批量读取多个 Agent 绑定的 (skill_id, skill_version) 列表，避免列表序列化 N+1。"""
    unique_ids = list(dict.fromkeys(agent_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentSkill.agent_id, AgentSkill.skill_id, AgentSkill.skill_version)
            .where(AgentSkill.agent_id.in_(unique_ids))
            .order_by(AgentSkill.agent_id, AgentSkill.id)
        )
    ).all()
    result: dict[int, list[tuple[int, int]]] = {aid: [] for aid in unique_ids}
    for aid, sid, ver in rows:
        result.setdefault(int(aid), []).append((int(sid), int(ver)))
    return result


async def _resolve_binding_ctx(
    db: AsyncSession,
    actor_id: int,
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
        user_id=actor_id,
        space_id=space_id,
    )


async def _batch_effective_skill_versions(
    db: AsyncSession,
    skills: Sequence[Skill],
    *,
    actor_id: int,
    ctx: GrantPrincipalContext,
) -> dict[int, int | None]:
    non_owned = [s for s in skills if s.owner_id != actor_id]
    grants_by_skill: dict[int, list[Any]] = {}
    has_scripts_by_skill: dict[int, bool] = {}
    if non_owned:
        non_owned_ids = [s.id for s in non_owned]
        effective_grants = await load_effective_grants(db, ctx, ResourceType.SKILL, non_owned_ids)
        for grant in effective_grants:
            grants_by_skill.setdefault(int(grant.resource_id), []).append(grant)
        pairs = [(s.id, s.current_version) for s in non_owned if s.current_version >= 1]
        if pairs:
            ver_rows = (
                await db.execute(
                    select(SkillVersion.skill_id, SkillVersion.has_scripts).where(
                        tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs)
                    )
                )
            ).all()
            has_scripts_by_skill = {int(sid): bool(hs) for sid, hs in ver_rows}
    result: dict[int, int | None] = {}
    for s in skills:
        if s.is_deleted != 0 or s.current_version < 1:
            result[s.id] = None
        elif s.owner_id == actor_id:
            result[s.id] = int(s.current_version)
        elif not s.enabled:
            result[s.id] = None
        else:
            result[s.id] = resolve_skill_max_approved_version(
                grants_by_skill.get(s.id, ()),
                current_version=int(s.current_version),
                has_scripts=has_scripts_by_skill.get(s.id, False),
            )
    return result


async def inspect_agent_skill_upgrades(
    db: AsyncSession,
    agent_id: int,
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> list[dict[str, Any]]:
    """检查 Agent 已固定版本的 Skill 是否落后于当前主体获准的最高有效版本。"""
    rows = (
        await db.execute(
            select(AgentSkill, Skill)
            .outerjoin(Skill, Skill.id == AgentSkill.skill_id)
            .where(AgentSkill.agent_id == agent_id)
            .order_by(AgentSkill.id)
        )
    ).all()
    resolved_actor_id = (
        principal_ctx.user_id
        if principal_ctx is not None
        else actor.user_id
        if actor is not None
        else actor_id
    )
    eff_map: dict[int, int | None] | None = None
    if resolved_actor_id is not None:
        skills = [s for _b, s in rows if s is not None]
        ctx = await _resolve_binding_ctx(
            db,
            resolved_actor_id,
            actor=actor,
            principal_ctx=principal_ctx,
            space_id=space_id,
        )
        eff_map = await _batch_effective_skill_versions(db, skills, actor_id=resolved_actor_id, ctx=ctx)

    outdated: list[dict[str, Any]] = []
    for binding, skill in rows:
        pinned_ver = int(binding.skill_version)
        if skill is None or skill.is_deleted != 0 or not skill.enabled or int(skill.current_version or 0) < 1:
            continue
        if eff_map is not None:
            latest = eff_map.get(skill.id)
            if latest is None:
                continue
        else:
            latest = int(skill.current_version)
        if latest > pinned_ver:
            outdated.append(
                {
                    "resource_type": "skill",
                    "resource_id": int(binding.skill_id),
                    "name": str(skill.name or f"skill#{binding.skill_id}"),
                    "pinned_version": pinned_ver,
                    "latest_version": int(latest),
                }
            )
    return outdated


async def upgrade_agent_skill_bindings(
    db: AsyncSession,
    agent_id: int,
    *,
    target_ids: Sequence[int] | None = None,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> int:
    """将 Agent 绑定的过期 Skill 一键升级到当前主体获准的最高有效版本，返回实际升级条目数。"""
    target_set = set(target_ids) if target_ids is not None else None
    rows = (
        await db.execute(
            select(AgentSkill, Skill)
            .outerjoin(Skill, Skill.id == AgentSkill.skill_id)
            .where(AgentSkill.agent_id == agent_id)
            .order_by(AgentSkill.id)
        )
    ).all()
    resolved_actor_id = (
        principal_ctx.user_id
        if principal_ctx is not None
        else actor.user_id
        if actor is not None
        else actor_id
    )
    eff_map: dict[int, int | None] | None = None
    if resolved_actor_id is not None:
        skills = [s for _b, s in rows if s is not None]
        ctx = await _resolve_binding_ctx(
            db,
            resolved_actor_id,
            actor=actor,
            principal_ctx=principal_ctx,
            space_id=space_id,
        )
        eff_map = await _batch_effective_skill_versions(db, skills, actor_id=resolved_actor_id, ctx=ctx)

    candidates: list[tuple[AgentSkill, int]] = []
    for binding, skill in rows:
        if target_set is not None and binding.skill_id not in target_set:
            continue
        if skill is None or skill.is_deleted != 0 or not skill.enabled or int(skill.current_version or 0) < 1:
            continue
        target_ver = eff_map.get(skill.id) if eff_map is not None else int(skill.current_version)
        if target_ver is None or int(target_ver) <= binding.skill_version:
            continue
        candidates.append((binding, int(target_ver)))
    if not candidates:
        return 0
    pairs = [(b.skill_id, ver) for b, ver in candidates]
    existing_pairs = set(
        (await db.execute(select(SkillVersion.skill_id, SkillVersion.version).where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs)))).all()
    )
    upgraded = 0
    for binding, new_ver in candidates:
        if (binding.skill_id, new_ver) in existing_pairs:
            binding.skill_version = new_ver
            upgraded += 1
    return upgraded


async def has_active_agent_skills(db: AsyncSession, agent_id: int) -> bool:
    return await db.scalar(select(AgentSkill.id).where(AgentSkill.agent_id == agent_id).limit(1)) is not None


async def list_run_mounted_skill_ids(db: AsyncSession, run_id: str) -> set[int]:
    return set((await db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == run_id))).all())


async def _load_selectable_skills_with_versions(
    db: AsyncSession,
    skill_ids: Sequence[int],
    actor_id: int,
    *,
    lock: bool = False,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> list[tuple[Skill, int]]:
    ordered = list(skill_ids)
    if len(ordered) != len(set(ordered)):
        raise CustomException(status_code=400, custom_code=10005, detail="不能重复关联相同的 Skill")
    if not ordered:
        return []
    statement = select(Skill).where(Skill.id.in_(ordered))
    if lock:
        statement = statement.with_for_update()
    rows = list((await db.scalars(statement)).all())
    by_id = {item.id: item for item in rows}
    if len(by_id) != len(ordered):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在或不可用")
    selected = [by_id[sid] for sid in ordered]
    ctx = await _resolve_binding_ctx(db, actor_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id)
    eff_map = await _batch_effective_skill_versions(db, selected, actor_id=actor_id, ctx=ctx)
    result: list[tuple[Skill, int]] = []
    for item in selected:
        eff_ver = eff_map.get(item.id)
        if item.is_deleted != 0 or not item.enabled or item.current_version < 1 or eff_ver is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在或不可用")
        result.append((item, int(eff_ver)))
    if len({item.name for item, _ver in result}) != len(result):
        raise CustomException(status_code=409, custom_code=10005, detail="关联的 Skill 名称冲突")
    return result


async def validate_agent_skills(
    db: AsyncSession,
    skill_ids: Sequence[int],
    actor_id: int,
    *,
    lock: bool = False,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> list[tuple[int, int]]:
    """校验待绑定 Skill 的授权与核准版本，返回 (skill_id, effective_version) 列表。"""
    selected = await _load_selectable_skills_with_versions(
        db,
        skill_ids,
        actor_id,
        lock=lock,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
    if not selected:
        return []
    pairs = [(item.id, eff_ver) for item, eff_ver in selected]
    existing_pairs = set(
        (await db.execute(select(SkillVersion.skill_id, SkillVersion.version).where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs)))).all()
    )
    if len(existing_pairs) != len(pairs):
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 发布版本不可用")
    return pairs


async def validate_pinned_agent_skills(
    db: AsyncSession,
    bindings: Sequence[tuple[int, int]],
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> None:
    """校验历史固定绑定中的 Skill 及其指定版本号当前是否仍可用与授权。"""
    ordered_pairs = list(bindings)
    if not ordered_pairs:
        return
    selected = await _load_selectable_skills_with_versions(
        db,
        [sid for sid, _ver in ordered_pairs],
        actor_id,
        lock=False,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
    eff_by_id = {item.id: eff_ver for item, eff_ver in selected}
    for sid, ver in ordered_pairs:
        if ver > eff_by_id.get(sid, 0):
            raise CustomException(status_code=409, custom_code=10005, detail=f"Skill #{sid}@v{ver} 超出当前核准版本上限")
    existing_pairs = set(
        (
            await db.execute(
                select(SkillVersion.skill_id, SkillVersion.version).where(
                    tuple_(SkillVersion.skill_id, SkillVersion.version).in_(ordered_pairs),
                    SkillVersion.is_deleted == 0,
                    SkillVersion.status == 1,
                )
            )
        ).all()
    )
    missing = [f"#{sid}@v{ver}" for sid, ver in ordered_pairs if (sid, ver) not in existing_pairs]
    if missing:
        raise CustomException(status_code=409, custom_code=10005, detail=f"回滚引用的 Skill 版本不可用：{', '.join(missing)}")


async def replace_agent_skills(db: AsyncSession, agent_id: int, bindings: Sequence[tuple[int, int]]) -> None:
    """在既有事务中替换 Agent 绑定的 Skill 固定版本列表。"""
    await db.execute(delete(AgentSkill).where(AgentSkill.agent_id == agent_id))
    if bindings:
        db.add_all([AgentSkill(agent_id=agent_id, skill_id=skill_id, skill_version=version, is_deleted=0, status=1) for skill_id, version in bindings])


async def list_authorized_agent_skill_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    limit_per_agent: int = 16,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> dict[int, list[str]]:
    """批量获取工作区成员名册中当前用户有权使用的 Skill 摘要。"""
    unique_agents = list(dict.fromkeys(agent_ids))
    if not unique_agents:
        return {}
    ctx = await _resolve_binding_ctx(db, actor_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id)
    granted_subq = authorized_resource_ids_subquery(ctx, ResourceType.SKILL)
    rows = (
        await db.execute(
            select(AgentSkill.agent_id, Skill.name, Skill.description)
            .join(Skill, Skill.id == AgentSkill.skill_id)
            .where(
                AgentSkill.agent_id.in_(unique_agents),
                Skill.is_deleted == 0,
                Skill.enabled.is_(True),
                Skill.current_version >= 1,
                or_(Skill.owner_id == actor_id, Skill.id.in_(granted_subq)),
            )
            .order_by(AgentSkill.agent_id, Skill.id)
        )
    ).all()
    summaries: dict[int, list[str]] = {}
    for aid, name, desc in rows:
        bucket = summaries.setdefault(aid, [])
        if len(bucket) >= limit_per_agent:
            continue
        bucket.append(f"{name}: {(desc or '')[:100]}")
    return summaries


async def snapshot_run_skills(
    db: AsyncSession,
    run_id: str,
    agent_id: int | None,
    owner_id: int,
    *,
    extra_skill_ids: Sequence[int] = (),
    extra_actor_id: int | None = None,
    agent_owner_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
    graceful_agent_degrade: bool = False,
    agent_public_only: bool = False,
) -> None:
    """在创建 Run 的事务中批量固定 Agent 绑定与本轮临时挂载的 Skill 版本（按主体核准上限封顶，杜绝越权挂载）。"""
    del agent_owner_id
    agent_rows = (
        list((await db.scalars(select(AgentSkill).where(AgentSkill.agent_id == agent_id).order_by(AgentSkill.id))).all()) if agent_id is not None else []
    )
    extra_list = list(extra_skill_ids)
    if len(extra_list) != len(set(extra_list)):
        raise CustomException(status_code=400, custom_code=10005, detail="不能重复挂载相同的 Skill")

    resolved_space_id = space_id
    resolved_tenant_id: int | None = None
    if resolved_space_id is None or graceful_agent_degrade:
        run_row = await db.get(AgentRun, run_id)
        if run_row is not None:
            if resolved_space_id is None:
                resolved_space_id = run_row.space_id
            resolved_tenant_id = int(run_row.tenant_id)

    effective_extra_actor = extra_actor_id if extra_actor_id is not None else owner_id
    if graceful_agent_degrade:
        pairs: list[tuple[int, int]] = []
        seen_ids: set[int] = set()
        if agent_rows:
            bound_ids = [row.skill_id for row in agent_rows]
            bound_skills = list(
                (
                    await db.scalars(
                        select(Skill).where(
                            Skill.id.in_(bound_ids),
                            Skill.is_deleted == 0,
                            Skill.enabled.is_(True),
                            Skill.current_version >= 1,
                        )
                    )
                ).all()
            )
            ctx = await _resolve_binding_ctx(
                db,
                owner_id,
                tenant_id=resolved_tenant_id,
                actor=actor,
                principal_ctx=principal_ctx,
                space_id=resolved_space_id,
            )
            if agent_public_only:
                eff_ver_by_id: dict[int, int | None] = {}
                if bound_skills:
                    grants = await load_effective_grants(db, ctx, ResourceType.SKILL, [s.id for s in bound_skills])
                    shared_types = {GranteeType.TENANT.value, GranteeType.PLATFORM_ALL.value, GranteeType.COLLAB_SPACE.value}
                    grants_by_skill: dict[int, list[Any]] = {}
                    for g in grants:
                        if g.grantee_type in shared_types:
                            grants_by_skill.setdefault(int(g.resource_id), []).append(g)
                    ver_pairs = [(s.id, s.current_version) for s in bound_skills if s.current_version >= 1]
                    has_scripts_map = {
                        int(sid): bool(hs)
                        for sid, hs in (
                            await db.execute(
                                select(SkillVersion.skill_id, SkillVersion.has_scripts).where(
                                    tuple_(SkillVersion.skill_id, SkillVersion.version).in_(ver_pairs)
                                )
                            )
                        ).all()
                    } if ver_pairs else {}
                    for s in bound_skills:
                        eff_ver_by_id[s.id] = resolve_skill_max_approved_version(
                            grants_by_skill.get(s.id, ()),
                            current_version=int(s.current_version),
                            has_scripts=has_scripts_map.get(s.id, False),
                        )
            else:
                eff_ver_by_id = await _batch_effective_skill_versions(db, bound_skills, actor_id=owner_id, ctx=ctx)

            candidate_pairs: list[tuple[int, int]] = []
            for row in agent_rows:
                eff_ver = eff_ver_by_id.get(row.skill_id)
                if eff_ver is None or row.skill_version < 1:
                    continue
                ver_num = min(int(row.skill_version), int(eff_ver))
                if ver_num >= 1:
                    candidate_pairs.append((row.skill_id, ver_num))
            existing_ver_pairs = (
                set(
                    (
                        await db.execute(
                            select(SkillVersion.skill_id, SkillVersion.version).where(
                                tuple_(SkillVersion.skill_id, SkillVersion.version).in_(candidate_pairs),
                                SkillVersion.is_deleted == 0,
                                SkillVersion.status == 1,
                            )
                        )
                    ).all()
                )
                if candidate_pairs
                else set()
            )
            for sid, ver in candidate_pairs:
                if (sid, ver) in existing_ver_pairs and sid not in seen_ids:
                    pairs.append((sid, ver))
                    seen_ids.add(sid)

        if extra_list:
            extra_selected = await _load_selectable_skills_with_versions(
                db,
                extra_list,
                effective_extra_actor,
                space_id=resolved_space_id,
            )
            extra_eff_by_id = {item.id: eff_ver for item, eff_ver in extra_selected}
            extra_pairs: list[tuple[int, int]] = []
            for sid in extra_list:
                if sid in seen_ids:
                    continue
                eff_ver = extra_eff_by_id[sid]
                if eff_ver < 1:
                    raise CustomException(status_code=409, custom_code=10005, detail="Skill 尚未发布可用版本")
                extra_pairs.append((sid, eff_ver))
            if extra_pairs:
                found_extra = set(
                    (
                        await db.execute(
                            select(SkillVersion.skill_id, SkillVersion.version).where(
                                tuple_(SkillVersion.skill_id, SkillVersion.version).in_(extra_pairs),
                                SkillVersion.is_deleted == 0,
                                SkillVersion.status == 1,
                            )
                        )
                    ).all()
                )
                if len(found_extra) != len(extra_pairs):
                    raise CustomException(status_code=409, custom_code=10005, detail="Skill 发布版本不可用")
                pairs.extend(extra_pairs)

        if pairs:
            db.add_all(
                [
                    RunSkill(
                        run_id=run_id,
                        skill_id=skill_id,
                        skill_version=version_num,
                        activated=False,
                        is_deleted=0,
                        status=1,
                    )
                    for skill_id, version_num in pairs
                ]
            )
        return

    pinned_by_id = {row.skill_id: row.skill_version for row in agent_rows}
    ordered_ids = [row.skill_id for row in agent_rows] + [sid for sid in extra_list if sid not in pinned_by_id]
    if not ordered_ids:
        return
    if extra_list and effective_extra_actor != owner_id:
        await _load_selectable_skills_with_versions(
            db,
            extra_list,
            effective_extra_actor,
            space_id=resolved_space_id,
        )
    selected = await _load_selectable_skills_with_versions(
        db,
        ordered_ids,
        owner_id,
        actor=actor,
        principal_ctx=principal_ctx,
        space_id=resolved_space_id,
    )
    eff_by_id = {item.id: eff_ver for item, eff_ver in selected}
    pairs: list[tuple[int, int]] = []
    for skill_id in ordered_ids:
        eff_ver = eff_by_id[skill_id]
        pinned = pinned_by_id.get(skill_id)
        version_num = min(int(pinned), eff_ver) if pinned is not None else eff_ver
        if version_num < 1:
            raise CustomException(status_code=409, custom_code=10005, detail="Skill 尚未发布可用版本")
        pairs.append((skill_id, version_num))
    existing_pairs = set(
        (await db.execute(select(SkillVersion.skill_id, SkillVersion.version).where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs)))).all()
    )
    if len(existing_pairs) != len(pairs):
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 发布版本不可用")
    db.add_all(
        [RunSkill(run_id=run_id, skill_id=skill_id, skill_version=version_num, activated=False, is_deleted=0, status=1) for skill_id, version_num in pairs]
    )


async def inspect_space_assistant_skill_health(
    db: AsyncSession,
    agent_id: int,
    delegator_id: int | None,
    *,
    delegator_active: bool,
    space_id: str | None = None,
    tenant_id: int | None = None,
) -> str | None:
    """检查空间内置群助手已挂载技能的可用性与凭据授权健康度，异常时返回中文提示。"""
    rows = list((await db.scalars(select(AgentSkill).where(AgentSkill.agent_id == agent_id).order_by(AgentSkill.id))).all())
    if not rows:
        return None
    skill_ids = [r.skill_id for r in rows]
    skills_by_id = {s.id: s for s in (await db.scalars(select(Skill).where(Skill.id.in_(skill_ids)))).all()}
    pairs = [(r.skill_id, r.skill_version) for r in rows]
    valid_versions = set(
        (
            await db.execute(
                select(SkillVersion.skill_id, SkillVersion.version).where(
                    tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs),
                    SkillVersion.is_deleted == 0,
                    SkillVersion.status == 1,
                )
            )
        ).all()
    )
    resolved_tid = tenant_id if tenant_id is not None else require_current_tenant_id()
    shared_skill_ids: set[int] = set()
    delegator_granted_ids: set[int] = set()
    if delegator_id is not None:
        delegator_ctx = await resolve_principal_context(db, tenant_id=resolved_tid, user_id=delegator_id, space_id=space_id)
        delegator_grants = await load_effective_grants(db, delegator_ctx, ResourceType.SKILL, skill_ids)
        shared_types = {GranteeType.TENANT.value, GranteeType.PLATFORM_ALL.value, GranteeType.COLLAB_SPACE.value}
        for g in delegator_grants:
            rid = int(g.resource_id)
            delegator_granted_ids.add(rid)
            if g.grantee_type in shared_types:
                shared_skill_ids.add(rid)
    else:
        anon_ctx = GrantPrincipalContext(tenant_id=resolved_tid, user_id=0, space_id=space_id)
        anon_grants = await load_effective_grants(db, anon_ctx, ResourceType.SKILL, skill_ids)
        shared_types = {GranteeType.TENANT.value, GranteeType.PLATFORM_ALL.value, GranteeType.COLLAB_SPACE.value}
        shared_skill_ids = {int(g.resource_id) for g in anon_grants if g.grantee_type in shared_types}

    has_degraded_private = False
    has_invalid = False
    for r in rows:
        sk = skills_by_id.get(r.skill_id)
        if sk is None or sk.is_deleted != 0 or not sk.enabled or int(sk.current_version or 0) < 1 or (r.skill_id, r.skill_version) not in valid_versions:
            has_invalid = True
            continue
        if sk.id not in shared_skill_ids:
            if not delegator_active or delegator_id is None or (sk.owner_id != delegator_id and sk.id not in delegator_granted_ids):
                has_degraded_private = True
    if has_degraded_private:
        return "原凭据授权管理员已离开空间或权限变更，私有技能已自动暂停，请现任群主或管理员重新保存授权"
    if has_invalid:
        return "群助手绑定的部分技能已停用或版本失效，请管理员在群助手设置中更新"
    return None


async def copy_run_skills(db: AsyncSession, source_run_id: str, target_run_id: str) -> int:
    """将源运行已固定的 RunSkill 版本快照完整复制到子运行（初始未激活，按需加载）。"""
    rows = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == source_run_id, RunSkill.is_deleted == 0))).all())
    if not rows:
        return 0
    db.add_all(
        [RunSkill(run_id=target_run_id, skill_id=row.skill_id, skill_version=row.skill_version, activated=False, is_deleted=0, status=1) for row in rows]
    )
    return len(rows)


async def _load_run_mounted_skill_rows(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
) -> list[tuple[Skill, SkillVersion]]:
    run = await db.get(AgentRun, run_id)
    tenant_id = int(run.tenant_id) if run is not None else require_current_tenant_id()
    space_id = run.space_id if run is not None else None
    cred_actor_id = int(run.credential_actor_id) if (run is not None and run.credential_actor_id is not None) else owner_id
    allowed_owners = {owner_id, cred_actor_id}
    rows = (
        await db.execute(
            select(Skill, SkillVersion)
            .join(RunSkill, RunSkill.skill_id == Skill.id)
            .join(
                SkillVersion,
                (SkillVersion.skill_id == RunSkill.skill_id) & (SkillVersion.version == RunSkill.skill_version),
            )
            .where(
                RunSkill.run_id == run_id,
                Skill.is_deleted == 0,
                Skill.enabled.is_(True),
                Skill.current_version >= 1,
            )
            .order_by(RunSkill.id)
        )
    ).all()
    if not rows:
        return []
    non_owned_ids = list({skill.id for skill, _ver in rows if skill.owner_id not in allowed_owners})
    grants_by_skill: dict[int, list[Any]] = {}
    if non_owned_ids:
        ctx = await resolve_principal_context(db, tenant_id=tenant_id, user_id=cred_actor_id, space_id=space_id)
        effective_grants = await load_effective_grants(db, ctx, ResourceType.SKILL, non_owned_ids)
        for grant in effective_grants:
            grants_by_skill.setdefault(int(grant.resource_id), []).append(grant)
    unique: list[tuple[Skill, SkillVersion]] = []
    seen_names: set[str] = set()
    for skill, version in rows:
        if skill.name in seen_names:
            continue
        if skill.owner_id not in allowed_owners:
            eff_ver = resolve_skill_max_approved_version(
                grants_by_skill.get(skill.id, ()),
                current_version=int(skill.current_version),
                has_scripts=bool(version.has_scripts),
            )
            if eff_ver is None or int(version.version) > eff_ver:
                continue
        seen_names.add(skill.name)
        unique.append((skill, version))
    return unique


async def load_run_mounted_skill_authorities(
    db: AsyncSession,
    run: AgentRun,
    *,
    prefix: str = "/skills",
) -> dict[str, Literal["operator", "user"]]:
    """按 Skill 归属分级授权：仅 run.owner_id 自有或平台统发（platform_all）技能授予 operator，其余降为 user。"""
    rows = await _load_run_mounted_skill_rows(db, run.id, run.owner_id)
    non_owned_ids = [skill.id for skill, _ver in rows if skill.owner_id != run.owner_id]
    platform_all_skill_ids: set[int] = set()
    ctx: GrantPrincipalContext | None = None
    if non_owned_ids:
        ctx = await resolve_principal_context(
            db,
            tenant_id=run.tenant_id,
            user_id=run.owner_id,
            space_id=run.space_id,
        )
        grants = await load_effective_grants(db, ctx, ResourceType.SKILL, non_owned_ids)
        platform_all_skill_ids = {
            int(g.resource_id)
            for g in grants
            if getattr(g, "grantee_type", None) == GranteeType.PLATFORM_ALL.value
        }
    base = prefix.rstrip("/")
    result: dict[str, Literal["operator", "user"]] = {}
    for skill, _version in rows:
        is_trusted = (
            skill.owner_id == run.owner_id
            or skill.id in platform_all_skill_ids
            or bool(ctx and ctx.is_platform_admin)
        )
        key = f"{base}/{skill.name}" if base else f"/{skill.name}"
        result[key] = "operator" if is_trusted else "user"
    return result


async def load_run_mounted_skill_dirs(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    settings: AppSettings | None = None,
) -> dict[str, Path]:
    """为无沙箱运行水合本轮已挂载 Skill 的只读本地缓存目录映射 {skill_name: package_dir}。"""
    active_settings = settings if settings is not None else AppSettings()
    rows = await _load_run_mounted_skill_rows(db, run_id, owner_id)
    result: dict[str, Path] = {}
    for skill, version in rows:
        result[skill.name] = await ensure_version_package_dir(
            db,
            skill.owner_id,
            version,
            sandbox_storage_dir=active_settings.code_sandbox.storage_dir,
            artifact_settings=active_settings.artifact,
        )
    return result


async def load_sandbox_skill_manifest(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    settings: AppSettings | None = None,
) -> list[SandboxSkillFileSpec]:
    """L3 只读水合清单：单条三表 JOIN 拉取本轮全部已挂载且仍有效的 Skill，供原生 pydantic_ai_harness.Skills 扫描发现与沙箱脚本执行。

    仅返回轻量 SHA-256 描述符（相对 /skills 根目录），沙箱命中缓存时 0 磁盘/S3 读取；
    冷未命中并发读取由 ensure_version_package_dir 进程内单飞锁合并为最多 1 次 ZIP 拉取与解压。
    """
    active_settings = settings if settings is not None else AppSettings()
    async with sessions() as db:
        rows = await _load_run_mounted_skill_rows(db, run_id, owner_id)

    specs: list[SandboxSkillFileSpec] = []
    for skill, version in rows:
        for entry in version.manifest or ():
            if not isinstance(entry, dict) or not entry.get("path"):
                continue
            rel = str(entry["path"])
            sha = str(entry.get("sha256") or "")
            byte_size = int(entry.get("bytes") or 0)

            async def _read_file(
                _owner_id: int = skill.owner_id,
                _version: SkillVersion = version,
                _rel: str = rel,
            ) -> bytes:
                async with sessions() as fetch_db:
                    pkg_dir = await ensure_version_package_dir(
                        fetch_db,
                        _owner_id,
                        _version,
                        sandbox_storage_dir=active_settings.code_sandbox.storage_dir,
                        artifact_settings=active_settings.artifact,
                    )
                return await asyncio.to_thread(read_cached_file_bytes, pkg_dir, _rel)

            specs.append(
                SandboxSkillFileSpec(
                    rel_path=f"{skill.name}/{rel}",
                    sha256=sha,
                    byte_size=byte_size,
                    read_bytes=_read_file,
                )
            )
    return specs
