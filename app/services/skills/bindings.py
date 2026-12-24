"""Skill 跨业务域绑定边界：Agent/Run 快照、L1 摘要、L2 实时鉴权与 L3 懒水合。"""

from collections.abc import Sequence
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Literal

from sqlalchemy import delete, func, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.governance import GranteeType, ResourceType
from app.core.security import RequestActorContext
from app.core.settings import SKILL_PACKAGE_CACHE_SUBDIR, AppSettings
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.run import AgentRun
from app.models.skill import AgentSkill, RunSkill, Skill, SkillVersion
import app.services.auth.grants as grant_svc
from app.services.sandbox.mounts import SandboxSkillMount
import app.services.skills.registry as skill_reg

_AUTO_TENANT: object = object()
_SHARED_GRANTEES: frozenset[str] = frozenset({GranteeType.TENANT.value, GranteeType.PLATFORM_ALL.value, GranteeType.COLLAB_SPACE.value})
_Actor = RequestActorContext | None
_PCtx = grant_svc.GrantPrincipalContext | None
_BindPairs = Sequence[tuple[int, int | None]]


def _err(status: int, detail: str, code: int = 10005) -> CustomException:
    return CustomException(status_code=status, custom_code=code, detail=detail)


async def _eff_map(
    db: AsyncSession, ids: Sequence[int], actor_id: int, *, shared_grants_only: bool = False, enabled_only: bool = False, **kw: Any
) -> dict[int, int | None]:
    ctx = await skill_reg.resolve_skill_principal_ctx(db, actor_id, **kw)
    return await skill_reg.resolve_effective_skill_versions(
        db, ids, actor_id=actor_id, ctx=ctx, shared_grants_only=shared_grants_only, enabled_only=enabled_only
    )


async def _existing_ver_pairs(db: AsyncSession, pairs: Sequence[tuple[int, int]], *, active_only: bool = False) -> set[tuple[int, int]]:
    if not pairs:
        return set()
    conds = [tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs), *([SkillVersion.is_deleted == 0, SkillVersion.status == 1] if active_only else [])]
    return {(int(s), int(v)) for s, v in (await db.execute(select(SkillVersion.skill_id, SkillVersion.version).where(*conds))).all()}


async def agent_skill_ids(db: AsyncSession, agent_id: int) -> list[int]:
    return [sid for sid, _ in (await batch_agent_skill_bindings(db, [agent_id])).get(agent_id, ())]


async def batch_agent_skill_bindings(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, list[tuple[int, int | None]]]:
    if not (unique := list(dict.fromkeys(agent_ids))):
        return {}
    stmt = select(AgentSkill.agent_id, AgentSkill.skill_id, AgentSkill.skill_version).where(AgentSkill.agent_id.in_(unique))
    out: dict[int, list[tuple[int, int | None]]] = {aid: [] for aid in unique}
    for aid, sid, ver in (await db.execute(stmt.order_by(AgentSkill.agent_id, AgentSkill.id))).all():
        out.setdefault(int(aid), []).append((int(sid), int(ver) if ver is not None else None))
    return out


async def inspect_skills_publish_state(db: AsyncSession, skill_ids: Sequence[int]) -> dict[int, dict[str, Any]]:
    if not (unique := list(dict.fromkeys(int(s) for s in skill_ids if isinstance(s, int) and s > 0))):
        return {}
    return {
        int(r.id): dict(
            id=int(r.id),
            name=r.name,
            tenant_id=r.tenant_id,
            enabled=bool(r.enabled),
            is_deleted=int(r.is_deleted),
            current_version=int(r.current_version),
            published_version=int(r.published_version) if r.published_version is not None else None,
        )
        for r in (await db.scalars(select(Skill).where(Skill.id.in_(unique)))).all()
    }


async def _outdated_pinned(
    db: AsyncSession, agent_id: int, *, target_ids: Sequence[int] | None = None, actor_id: int | None = None, **kw: Any
) -> list[tuple[AgentSkill, Skill, int]]:
    conds = [AgentSkill.agent_id == agent_id, AgentSkill.skill_version.is_not(None), Skill.is_deleted == 0, Skill.enabled.is_(True), Skill.current_version >= 1]
    if target_ids is not None:
        conds.append(AgentSkill.skill_id.in_(set(target_ids)))
    if not (rows := (await db.execute(select(AgentSkill, Skill).join(Skill, Skill.id == AgentSkill.skill_id).where(*conds).order_by(AgentSkill.id))).all()):
        return []
    pc, ac = kw.get("principal_ctx"), kw.get("actor")
    resolved = pc.user_id if pc is not None else (ac.user_id if ac is not None else actor_id)
    em = await _eff_map(db, [s.id for _, s in rows], resolved, enabled_only=True, **kw) if resolved is not None else None
    return [
        (b, s, int(lat))
        for b, s in rows
        if b.skill_version is not None and (lat := em.get(s.id) if em is not None else int(s.current_version)) is not None and int(lat) > int(b.skill_version)
    ]


async def inspect_agent_skill_upgrades(
    db: AsyncSession, agent_id: int, *, actor_id: int | None = None, actor: _Actor = None, principal_ctx: _PCtx = None, space_id: str | None = None
) -> list[dict[str, Any]]:
    rows = await _outdated_pinned(db, agent_id, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id)
    return [
        dict(
            resource_type="skill",
            resource_id=int(b.skill_id),
            name=str(s.name or f"skill#{b.skill_id}"),
            pinned_version=int(b.skill_version or 0),
            latest_version=v,
        )
        for b, s, v in rows
    ]


async def upgrade_agent_skill_bindings(
    db: AsyncSession,
    agent_id: int,
    *,
    target_ids: Sequence[int] | None = None,
    actor_id: int | None = None,
    actor: _Actor = None,
    principal_ctx: _PCtx = None,
    space_id: str | None = None,
) -> int:
    rows = await _outdated_pinned(db, agent_id, target_ids=target_ids, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id)
    if not rows:
        return 0
    existing, upgraded = await _existing_ver_pairs(db, [(b.skill_id, v) for b, _, v in rows]), 0
    for b, _, new_ver in rows:
        if (b.skill_id, new_ver) in existing:
            b.skill_version, upgraded = new_ver, upgraded + 1
    return upgraded


async def has_active_agent_skills(db: AsyncSession, agent_id: int) -> bool:
    return await db.scalar(select(AgentSkill.id).where(AgentSkill.agent_id == agent_id).limit(1)) is not None


async def list_run_mounted_skill_ids(db: AsyncSession, run_id: str) -> set[int]:
    return set((await db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == run_id))).all())


async def _resolve_snapshot_group(
    db: AsyncSession,
    binding_pairs: _BindPairs,
    actor_id: int,
    *,
    on_unauthorized: Literal["skip", "raise"],
    lock: bool = False,
    shared_grants_only: bool = False,
    active_versions_only: bool = False,
    **kw: Any,
) -> list[tuple[int, int]]:
    if not binding_pairs:
        return []
    ids, strict = [sid for sid, _ in binding_pairs], on_unauthorized == "raise"
    if strict and len(ids) != len(set(ids)):
        raise _err(400, "不能重复关联相同的 Skill")
    by_id: dict[int, Skill] = {}
    if strict:
        stmt = select(Skill).where(Skill.id.in_(ids))
        by_id = {s.id: s for s in (await db.scalars(stmt.with_for_update() if lock else stmt)).all()}
        if len(by_id) != len(ids):
            raise _err(404, "Skill 不存在或不可用", 10002)
    eff_map = await _eff_map(db, ids, actor_id, shared_grants_only=shared_grants_only, enabled_only=True, **kw)
    candidates: dict[int, int] = {}
    for sid, pinned in binding_pairs:
        if (eff := eff_map.get(sid)) is None or (ver := min(int(pinned), int(eff)) if pinned is not None else int(eff)) < 1:
            if strict:
                raise _err(404 if eff is None else 409, "Skill 不存在或不可用" if eff is None else "Skill 尚未发布可用版本", 10002 if eff is None else 10005)
            continue
        candidates.setdefault(sid, ver)
    if strict and len({by_id[s].name for s in candidates}) != len(candidates):
        raise _err(409, "关联的 Skill 名称冲突")
    existing = await _existing_ver_pairs(db, list(candidates.items()), active_only=active_versions_only)
    if strict and len(existing) != len(candidates):
        raise _err(409, "Skill 发布版本不可用")
    return [(s, v) for s, v in candidates.items() if (s, v) in existing]


async def validate_agent_skills(
    db: AsyncSession,
    skill_ids: Sequence[int],
    actor_id: int,
    *,
    lock: bool = False,
    actor: _Actor = None,
    principal_ctx: _PCtx = None,
    space_id: str | None = None,
) -> list[tuple[int, int]]:
    return await _resolve_snapshot_group(
        db, [(s, None) for s in skill_ids], actor_id, on_unauthorized="raise", lock=lock, actor=actor, principal_ctx=principal_ctx, space_id=space_id
    )


async def replace_agent_skills(
    db: AsyncSession,
    agent_id: int,
    bindings: Sequence[tuple[int, int | None] | int],
    *,
    pin_versions: bool = False,
    tenant_id: int | None | object = _AUTO_TENANT,
) -> None:
    norm = [(int(e), None) if isinstance(e, int) else (int(e[0]), int(e[1]) if (pin_versions and e[1] is not None) else None) for e in bindings]
    extra = {"tenant_id": tenant_id} if tenant_id is not _AUTO_TENANT else {}
    with system_cross_tenant_scope("replace_platform_agent_skills") if tenant_id is None else nullcontext():
        await db.execute(delete(AgentSkill).where(AgentSkill.agent_id == agent_id))
        if norm:
            db.add_all([AgentSkill(agent_id=agent_id, skill_id=s, skill_version=v, is_deleted=0, status=1, **extra) for s, v in norm])
        if tenant_id is None:
            await db.flush()


async def ensure_agent_skill_bindings(db: AsyncSession, *, agent_id: int, skill_ids: Sequence[int], tenant_id: int | None) -> int:
    unique = list(dict.fromkeys(int(s) for s in skill_ids if isinstance(s, int) and s > 0))
    if not unique:
        return 0
    with system_cross_tenant_scope("ensure_agent_skill_bindings"):
        existing = set((await db.scalars(select(AgentSkill.skill_id).where(AgentSkill.agent_id == agent_id, AgentSkill.skill_id.in_(unique)))).all())
        missing = [sid for sid in unique if sid not in existing]
        if missing:
            db.add_all([AgentSkill(tenant_id=tenant_id, agent_id=agent_id, skill_id=sid, skill_version=None, is_deleted=0, status=1) for sid in missing])
            await db.flush()
    return len(missing)


async def bind_default_platform_skills(db: AsyncSession, *, agent_id: int, owner_id: int, tenant_id: int) -> int:
    ctx = grant_svc.GrantPrincipalContext(tenant_id=tenant_id, user_id=owner_id)
    stmt = (
        select(Skill.id)
        .where(
            Skill.tenant_id.is_(None),
            Skill.category == skill_reg.PLATFORM_BUILTIN_CATEGORY,
            Skill.is_deleted == 0,
            Skill.enabled.is_(True),
            Skill.published_version.is_not(None),
            Skill.published_version >= 1,
            Skill.id.in_(grant_svc.platform_authorized_resource_ids_subquery(ctx, ResourceType.SKILL)),
        )
        .order_by(Skill.id.asc())
    )
    skill_ids = [int(sid) for sid in (await db.scalars(stmt)).all()]
    if not skill_ids:
        return 0
    return await ensure_agent_skill_bindings(db, agent_id=agent_id, skill_ids=skill_ids, tenant_id=tenant_id)


async def list_authorized_agent_skill_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    limit_per_agent: int = 16,
    actor: _Actor = None,
    principal_ctx: _PCtx = None,
    space_id: str | None = None,
) -> dict[int, list[str]]:
    if not (unique := list(dict.fromkeys(agent_ids))):
        return {}
    stmt = select(AgentSkill.agent_id, Skill).join(Skill, Skill.id == AgentSkill.skill_id)
    stmt = stmt.where(AgentSkill.agent_id.in_(unique), Skill.is_deleted == 0, Skill.enabled.is_(True), Skill.current_version >= 1).order_by(
        AgentSkill.agent_id, Skill.id
    )
    if not (rows := (await db.execute(stmt)).all()):
        return {}
    eff_map = await _eff_map(db, [s.id for _, s in rows], actor_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id, enabled_only=True)
    out: dict[int, list[str]] = {}
    for aid, s in rows:
        if eff_map.get(s.id) is not None and len(bucket := out.setdefault(aid, [])) < limit_per_agent:
            disp = (s.display_name or "").strip()
            label = f"{disp} ({s.name})" if disp and disp != s.name else s.name
            bucket.append(f"{label}: {(s.description or '')[:100]}")
    return out


async def snapshot_run_skills(
    db: AsyncSession,
    run_id: str,
    agent_id: int | None,
    owner_id: int,
    *,
    extra_skill_ids: Sequence[int] = (),
    extra_actor_id: int | None = None,
    agent_owner_id: int | None = None,
    actor: _Actor = None,
    principal_ctx: _PCtx = None,
    space_id: str | None = None,
    graceful_agent_degrade: bool = False,
    on_unauthorized: Literal["skip", "raise"] | None = None,
    agent_public_only: bool = False,
    override_skill_ids: Sequence[int] | None = None,
) -> None:
    """固化 Agent 与临时挂载的 Skill 版本快照，通过 on_unauthorized 统一处理 skip / raise。"""
    mode: Literal["skip", "raise"] = on_unauthorized if on_unauthorized is not None else ("skip" if graceful_agent_degrade else "raise")
    agent_pairs: list[tuple[int, int | None]] = (
        [(int(s), None) for s in dict.fromkeys(override_skill_ids) if isinstance(s, int) and s > 0]
        if override_skill_ids is not None
        else ((await batch_agent_skill_bindings(db, [agent_id])).get(agent_id, []) if agent_id is not None else [])
    )
    extra = list(extra_skill_ids)
    if len(extra) != len(set(extra)):
        raise _err(400, "不能重复挂载相同的 Skill")
    r_space, r_tid = space_id, None
    if (r_space is None or mode == "skip") and (run_row := await db.get(AgentRun, run_id)) is not None:
        r_space, r_tid = r_space or run_row.space_id, int(run_row.tenant_id)
    ex_actor = extra_actor_id if extra_actor_id is not None else owner_id
    pkw: dict[str, Any] = dict(actor=actor, principal_ctx=principal_ctx, space_id=r_space)
    if mode == "skip":
        pairs = await _resolve_snapshot_group(
            db, agent_pairs, owner_id, on_unauthorized="skip", tenant_id=r_tid, shared_grants_only=agent_public_only, active_versions_only=True, **pkw
        )
        ex = await _resolve_snapshot_group(db, [(s, None) for s in extra], ex_actor, on_unauthorized="raise", space_id=r_space, active_versions_only=True)
        pairs.extend((s, v) for s, v in ex if s not in {s for s, _ in pairs})
    else:
        if extra and ex_actor != owner_id:
            await _resolve_snapshot_group(db, [(s, None) for s in extra], ex_actor, on_unauthorized="raise", space_id=r_space)
        ordered = list(agent_pairs) + [(s, None) for s in extra if s not in {s for s, _ in agent_pairs}]
        pairs = await _resolve_snapshot_group(db, ordered, owner_id, on_unauthorized="raise", **pkw)
    if pairs:
        db.add_all([RunSkill(run_id=run_id, skill_id=s, skill_version=v, activated=False, is_deleted=0, status=1) for s, v in pairs])


async def inspect_space_assistant_skill_health(
    db: AsyncSession, agent_id: int, delegator_id: int | None, *, delegator_active: bool, space_id: str | None = None, tenant_id: int | None = None
) -> str | None:
    if not (bindings := (await batch_agent_skill_bindings(db, [agent_id])).get(agent_id, [])):
        return None
    skill_ids = [sid for sid, _ in bindings]
    by_id = {s.id: s for s in (await db.scalars(select(Skill).where(Skill.id.in_(skill_ids)))).all()}
    checked = [(sid, sk := by_id.get(sid), int(pin) if pin is not None else (int(sk.current_version) if sk is not None else 0)) for sid, pin in bindings]
    valid = await _existing_ver_pairs(db, [(sid, ver) for sid, _, ver in checked if ver >= 1], active_only=True)
    tid = tenant_id if tenant_id is not None else require_current_tenant_id()
    ctx = (
        await grant_svc.resolve_principal_context(db, tenant_id=tid, user_id=delegator_id, space_id=space_id)
        if delegator_id is not None
        else grant_svc.GrantPrincipalContext(tid, 0, space_id=space_id)
    )
    grants = await grant_svc.load_effective_grants(db, ctx, ResourceType.SKILL, skill_ids)
    granted = {int(g.resource_id) for g in grants} if delegator_id is not None else set()
    shared = {int(g.resource_id) for g in grants if g.grantee_type in _SHARED_GRANTEES}
    degraded = invalid = False
    for sid, sk, ver in checked:
        if sk is None or sk.is_deleted != 0 or not sk.enabled or int(sk.current_version or 0) < 1 or (sid, ver) not in valid:
            invalid = True
        elif (sk.id not in shared or sk.published_version is None) and (
            not delegator_active or delegator_id is None or not (sk.owner_id == delegator_id or (sk.id in granted and sk.published_version is not None))
        ):
            degraded = True
    if degraded:
        return "原凭据授权管理员已离开空间或权限变更，私有技能已自动暂停，请现任群主或管理员重新保存授权"
    return "群助手绑定的部分技能已停用或版本失效，请管理员在群助手设置中更新" if invalid else None


async def copy_run_skills(db: AsyncSession, source_run_id: str, target_run_id: str) -> int:
    rows = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == source_run_id, RunSkill.is_deleted == 0))).all())
    if rows:
        db.add_all([RunSkill(run_id=target_run_id, skill_id=r.skill_id, skill_version=r.skill_version, activated=False, is_deleted=0, status=1) for r in rows])
    return len(rows)


async def _load_mounted_rows(db: AsyncSession, run_id: str, owner_id: int) -> list[tuple[Skill, SkillVersion]]:
    run = await db.get(AgentRun, run_id)
    tid = int(run.tenant_id) if run is not None else require_current_tenant_id()
    cred = int(run.credential_actor_id) if (run is not None and run.credential_actor_id is not None) else owner_id
    allowed = {owner_id, cred}
    ctx = await grant_svc.resolve_principal_context(db, tenant_id=tid, user_id=cred, space_id=run.space_id if run is not None else None)
    gc = grant_svc.skill_grant_caps_subquery(ctx, dialect_name=bind.dialect.name if (bind := db.get_bind()) is not None else "sqlite")
    _ok, eff_expr = skill_reg.skill_effective_version_expr(gc, func.coalesce(SkillVersion.has_scripts, False).is_(True), owner_ids=tuple(allowed))
    stmt = select(Skill, SkillVersion, eff_expr).join(RunSkill, RunSkill.skill_id == Skill.id)
    stmt = stmt.join(SkillVersion, (SkillVersion.skill_id == RunSkill.skill_id) & (SkillVersion.version == RunSkill.skill_version)).outerjoin(
        gc, gc.c.resource_id == Skill.id
    )
    rows = (
        await db.execute(
            stmt.where(RunSkill.run_id == run_id, Skill.is_deleted == 0, Skill.enabled.is_(True), Skill.current_version >= 1).order_by(RunSkill.id)
        )
    ).all()
    out, seen = [], set()
    for skill, ver, eff in rows:
        if skill.name in seen or (skill.owner_id not in allowed and (eff is None or int(ver.version) > int(eff))):
            continue
        seen.add(skill.name)
        out.append((skill, ver))
    return out


async def load_run_mounted_skill_authorities(db: AsyncSession, run: AgentRun, *, prefix: str = "/skills") -> dict[str, Literal["operator", "user"]]:
    rows, plat_all, ctx = await _load_mounted_rows(db, run.id, run.owner_id), set(), None
    if non_owned := [s.id for s, _ in rows if s.owner_id != run.owner_id]:
        ctx = await grant_svc.resolve_principal_context(db, tenant_id=run.tenant_id, user_id=run.owner_id, space_id=run.space_id)
        grants = await grant_svc.load_effective_grants(db, ctx, ResourceType.SKILL, non_owned)
        plat_all = {int(g.resource_id) for g in grants if getattr(g, "grantee_type", None) == GranteeType.PLATFORM_ALL.value}
    base, padmin = prefix.rstrip("/"), bool(ctx and ctx.is_platform_admin)
    return {
        (f"{base}/{s.name}" if base else f"/{s.name}"): ("operator" if (s.owner_id == run.owner_id or s.id in plat_all or padmin) else "user") for s, _ in rows
    }


async def _hydrate(db: AsyncSession, run_id: str, owner_id: int, settings: AppSettings | None) -> list[tuple[Skill, SkillVersion, Path]]:
    cfg = settings if settings is not None else AppSettings()
    return [
        (s, v, await skill_reg.ensure_version_package_dir(db, s.owner_id, v, sandbox_storage_dir=cfg.code_sandbox.storage_dir, artifact_settings=cfg.artifact))
        for s, v in await _load_mounted_rows(db, run_id, owner_id)
    ]


async def load_run_mounted_skill_dirs(db: AsyncSession, run_id: str, owner_id: int, *, settings: AppSettings | None = None) -> dict[str, Path]:
    return {s.name: d for s, _, d in await _hydrate(db, run_id, owner_id, settings)}


async def load_sandbox_skill_mounts(
    sessions: async_sessionmaker[AsyncSession], run_id: str, owner_id: int, settings: AppSettings | None = None
) -> list[SandboxSkillMount]:
    async with sessions() as db:
        mounts = [
            SandboxSkillMount(name=s.name, content_hash=v.content_hash, host_dir=d, volume_sub_path=f"{SKILL_PACKAGE_CACHE_SUBDIR}/{v.content_hash}")
            for s, v, d in await _hydrate(db, run_id, owner_id, settings)
        ]
    return sorted(mounts, key=lambda m: m.name)


async def load_referenced_skill_package_hashes(db: AsyncSession, hashes: Sequence[str]) -> set[str]:
    if not (unique := list(dict.fromkeys(h for h in hashes if h))):
        return set()
    stmt = select(SkillVersion.content_hash).join(Skill, Skill.id == SkillVersion.skill_id)
    stmt = stmt.where(Skill.is_deleted == 0, SkillVersion.is_deleted == 0, SkillVersion.content_hash.in_(unique)).distinct()
    return {h for h in (await db.scalars(stmt)).all() if isinstance(h, str)}
