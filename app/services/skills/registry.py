"""Skill 不可变包仓库服务：导入发布、O(1) 版本回滚与导出、单源两层授权与资源配额回收。"""

import asyncio
from collections.abc import Sequence
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Literal
from weakref import WeakValueDictionary
import zipfile

from fastapi import UploadFile
from loguru import logger
from sqlalchemy import and_, case, func, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, defer

from app.core.custom_exception import CustomException
import app.core.enums.governance as gov
from app.core.enums.common import Visibility
from app.core.security import RequestActorContext
from app.core.settings import ArtifactStorageSettings
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.skill import Skill, SkillVersion
from app.schemas.governance import PublicationGrantItemIn, PublicationSubmitIn
from app.schemas.skill import SkillUpdateIn
import app.services.artifacts.store as art_store
from app.services.artifacts.codecs import ArtifactValidationError
import app.services.auth.grants as grant_svc
from app.services.auth.approvals import list_approval_tickets
from app.services.auth.hooks import AssetPublicationMeta, register_asset_publication_adapter, register_grant_target_validator
from app.services.auth.identity import audit
from app.services.auth.publications import submit_publication
import app.services.skills.package as pkg

MAX_IMPORT_FILES = 10
PLATFORM_BUILTIN_CATEGORY = "平台内置"
_QUERY_SPLIT_RE = re.compile(r"[\s,/|;:：，、]+")
_CACHE_LOCKS: WeakValueDictionary[tuple[str, str], asyncio.Lock] = WeakValueDictionary()
_DEFAULT_SCOPE = (Visibility.PRIVATE.value, "private")
_READ_ALL_PERMS = (gov.PermissionCode.AUDIT_READ, gov.PermissionCode.TENANT_MANAGE, gov.PermissionCode.APPROVAL_REVIEW)
_Actor = RequestActorContext | None
_ArtCfg = ArtifactStorageSettings | None
_PCtx = grant_svc.GrantPrincipalContext
_Scope = gov.AssetOwnerScope


def _err(status: int, detail: str, *, code: int = 10006, error_code: str | None = None) -> CustomException:
    return CustomException(status_code=status, custom_code=code, error_code=error_code, detail=detail)


def _pscope(enabled: bool, reason: str) -> Any:
    return system_cross_tenant_scope(reason) if enabled else nullcontext()


def _tid(actor: _Actor, fallback: int | None = None) -> int:
    return actor.tenant_id if actor is not None else (fallback if fallback is not None else require_current_tenant_id())


def _read_pkg(db: AsyncSession, aid: str, owner_id: int, settings: _ArtCfg) -> Any:
    return art_store.read_immutable_package_bytes(db, aid, owner_id, max_bytes=pkg.MAX_PACKAGE_BYTES, settings=settings)


async def resolve_skill_principal_ctx(
    db: AsyncSession, actor_id: int, *, tenant_id: int | None = None, actor: _Actor = None, principal_ctx: _PCtx | None = None, space_id: str | None = None
) -> _PCtx:
    if principal_ctx is not None:
        return principal_ctx
    if actor is not None:
        return grant_svc.principal_context_from_actor(actor, space_id=space_id)
    return await grant_svc.resolve_principal_context(db, tenant_id=_tid(None, tenant_id), user_id=actor_id, space_id=space_id)


def skill_effective_version_expr(gc: Any, has_scripts: Any, *, owner_ids: Sequence[int] = ()) -> tuple[Any, Any]:
    """单源 SQL 表达式：按发布态、两层授权与脚本核准封顶计算可见最高版本号。"""
    cap = case((Skill.published_version < Skill.current_version, Skill.published_version), else_=Skill.current_version)

    def _best(has_g: Any, unb: Any, max_v: Any) -> Any:
        g = func.coalesce(has_g, 0) == 1
        return case((and_(g, ~has_scripts, func.coalesce(unb, 0) == 1), cap), (and_(g, max_v.is_not(None), max_v >= 1), case((cap < max_v, cap), else_=max_v)))

    t_best = _best(gc.c.has_tenant_grant, gc.c.tenant_unbounded, gc.c.tenant_max_ver)
    p_best = _best(gc.c.has_platform_grant, gc.c.platform_unbounded, gc.c.platform_max_ver)
    p_cap = case((p_best < gc.c.tenant_max_ver, p_best), else_=gc.c.tenant_max_ver)
    p_final = case(
        (p_best.is_(None), None),
        (func.coalesce(gc.c.has_any_tenant_layer_config, 0) == 0, p_best),
        (func.coalesce(gc.c.has_tenant_grant, 0) == 0, None),
        (and_(gc.c.tenant_max_ver.is_not(None), gc.c.tenant_max_ver >= 1), p_cap),
        else_=p_best,
    )
    non_owner = and_(Skill.enabled.is_(True), Skill.published_version.is_not(None), Skill.published_version >= 1)
    own = [(Skill.owner_id.in_(tuple(owner_ids)), Skill.current_version)] if owner_ids else []
    return non_owner, case(*own, (and_(non_owner, Skill.tenant_id.is_not(None)), t_best), (and_(non_owner, Skill.tenant_id.is_(None)), p_final))


def _skill_eff_select(db: AsyncSession, ctx: _PCtx, *, owner_ids: Sequence[int] = (), cols: Sequence[Any] = ()) -> tuple[Any, Any]:
    gc, pub_ver = grant_svc.skill_grant_caps_subquery(ctx, dialect_name=b.dialect.name if (b := db.get_bind()) is not None else "sqlite"), aliased(SkillVersion)
    non_owner, eff_expr = skill_effective_version_expr(gc, func.coalesce(pub_ver.has_scripts, False).is_(True), owner_ids=owner_ids)
    stmt = select(Skill.id.label("id"), *cols, eff_expr.label("eff_ver")).select_from(Skill)
    stmt = stmt.outerjoin(pub_ver, and_(pub_ver.skill_id == Skill.id, pub_ver.version == Skill.published_version)).outerjoin(gc, gc.c.resource_id == Skill.id)
    return stmt, non_owner


async def resolve_effective_skill_versions(
    db: AsyncSession, skill_ids: Sequence[int], *, actor_id: int, ctx: _PCtx, shared_grants_only: bool = False, enabled_only: bool = False
) -> dict[int, int | None]:
    if not (unique_ids := list(dict.fromkeys(int(s) for s in skill_ids))):
        return {}
    eff_ctx = grant_svc.GrantPrincipalContext(tenant_id=ctx.tenant_id, user_id=0, space_id=ctx.space_id) if shared_grants_only else ctx
    stmt, _ = _skill_eff_select(db, eff_ctx, owner_ids=() if shared_grants_only else (actor_id,))
    conds = [Skill.id.in_(unique_ids), Skill.is_deleted == 0, Skill.current_version >= 1, *([Skill.enabled.is_(True)] if enabled_only else [])]
    return {int(sid): (int(ver) if ver is not None else None) for sid, ver in (await db.execute(stmt.where(*conds))).all()}


def _ver_out(v: SkillVersion) -> dict[str, Any]:
    out = {k: getattr(v, k) for k in ("version", "description", "content_hash", "file_count", "total_bytes", "has_scripts")}
    return out | {"allowed_tools": list(v.allowed_tools), "frontmatter_meta": dict(v.frontmatter_meta), "created_at": v.create_time}


async def _pending_tickets(db: AsyncSession, actor: _Actor) -> dict[int, str]:
    if actor is None:
        return {}
    scope = "all" if (actor.is_platform_admin or any(actor.has_permission(p) for p in _READ_ALL_PERMS)) else "mine"
    tickets, _ = await list_approval_tickets(
        db, actor=actor, scope=scope, state=gov.ApprovalTicketState.PENDING, ticket_kind=gov.ApprovalTicketKind.SKILL_PUBLISH, page=1, page_size=200
    )
    return {int(t.resource_id): t.id for t in reversed(tickets) if t.resource_id is not None}


def _skill_out(
    s: Skill,
    ver: SkillVersion | None,
    *,
    readonly: bool,
    warnings: Sequence[str] = (),
    scope: tuple[str, str] = _DEFAULT_SCOPE,
    pending_id: str | None = None,
    actor: _Actor = None,
) -> dict[str, Any]:
    pub_ver, is_owner = (int(s.published_version) if s.published_version is not None else None), not readonly
    can_edit = bool(actor.is_platform_admin) if (s.tenant_id is None and actor is not None) else is_owner
    can_grant = bool(actor and (actor.is_platform_admin or actor.has_permission(gov.PermissionCode.SKILL_GRANT)))
    has_unpub = bool(pub_ver is not None and int(s.current_version) != pub_ver) and (is_owner or can_edit)
    pending = pending_id if (is_owner or can_edit or can_grant) else None
    st, owner_scope = gov.AssetPublishStatus, gov.AssetOwnerScope.PLATFORM if s.tenant_id is None else gov.AssetOwnerScope.TENANT
    status = st.PENDING_APPROVAL if pending is not None else st.DRAFT if pub_ver is None else st.PUBLISHED_WITH_DRAFT if has_unpub else st.PUBLISHED
    desc = ver.description if (readonly and ver is not None and ver.description) else s.description
    out: dict[str, Any] = {"id": s.id, "owner_id": s.owner_id, "name": s.name, "display_name": s.display_name, "description": desc, "category": s.category}
    out |= {"visibility": scope[0], "share_scope": scope[1], "enabled": s.enabled, "owner_scope": owner_scope.value, "publish_status": status.value}
    out |= {"published_version": pub_ver, "has_unpublished_changes": has_unpub, "pending_ticket_id": pending, "can_edit": can_edit}
    out |= {"can_publish": can_edit or can_grant, "can_grant": can_grant, "current_version": ver.version if ver is not None else s.current_version}
    out |= {"version": s.version, "readonly": not can_edit, "current_version_summary": _ver_out(ver) if ver is not None else None}
    return out | {"warnings": list(warnings), "created_at": s.create_time, "updated_at": s.update_time}


async def _skill_out_with_gov(
    db: AsyncSession, s: Skill, ver: SkillVersion | None, *, readonly: bool, warnings: Sequence[str] = (), actor: _Actor = None
) -> dict[str, Any]:
    scope = (await grant_svc.compute_share_scopes(db, resource_type=gov.ResourceType.SKILL, resource_ids=[s.id])).get(s.id, _DEFAULT_SCOPE)
    return _skill_out(s, ver, readonly=readonly, warnings=warnings, scope=scope, pending_id=(await _pending_tickets(db, actor)).get(s.id), actor=actor)


async def _get_owned(db: AsyncSession, skill_id: int, owner_id: int, *, lock: bool = False, expected_version: int | None = None, actor: _Actor = None) -> Skill:
    stmt = select(Skill).where(Skill.id == skill_id, Skill.owner_id == owner_id, Skill.is_deleted == 0)
    if (item := await db.scalar(stmt.with_for_update() if lock else stmt)) is None:
        raise _err(404, "Skill 不存在", code=10002)
    if item.tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise _err(403, "仅平台管理员可修改或删除平台级 Skill", error_code="FORBIDDEN")
    if expected_version is not None and item.version != expected_version:
        raise _err(412, "Skill 版本已变化，请刷新后重试", code=10005, error_code="ETAG_MISMATCH")
    return item


async def _get_ver(db: AsyncSession, skill_id: int, ver_num: int) -> SkillVersion | None:
    return await db.scalar(select(SkillVersion).where(SkillVersion.skill_id == skill_id, SkillVersion.version == ver_num))


async def _visible_skill_and_cap(db: AsyncSession, skill_id: int, actor_id: int, *, actor: _Actor = None) -> tuple[Skill, int]:
    if (item := await db.get(Skill, skill_id)) is None or item.is_deleted != 0 or item.current_version < 1:
        raise _err(404, "Skill 不存在", code=10002)
    if item.owner_id == actor_id:
        return item, int(item.current_version)
    ctx = await resolve_skill_principal_ctx(db, actor_id, actor=actor) if (item.enabled and item.published_version) else None
    if (eff := (await resolve_effective_skill_versions(db, [item.id], actor_id=actor_id, ctx=ctx)).get(item.id) if ctx else None) is None:
        raise _err(404, "Skill 不存在", code=10002)
    return item, eff


async def _resolve_visible_ver(db: AsyncSession, skill_id: int, ver_num: int | None, actor_id: int, *, actor: _Actor = None) -> tuple[Skill, SkillVersion]:
    item, max_ver = await _visible_skill_and_cap(db, skill_id, actor_id, actor=actor)
    target = max_ver if ver_num is None else ver_num
    if (item.owner_id != actor_id and not 1 <= target <= max_ver) or (fixed := await _get_ver(db, skill_id, target)) is None:
        raise _err(404, "版本不存在", code=10002)
    return item, fixed


async def _read_upload(upload: UploadFile) -> bytes:
    try:
        return await upload.read(pkg.MAX_PACKAGE_BYTES + 1)
    finally:
        await upload.close()


async def _stage_and_commit(
    db: AsyncSession, owner_id: int, tid: int, skill: Skill, ver_num: int, parsed: pkg.ParsedSkillPackage, *, settings: _ArtCfg, is_new: bool = False
) -> SkillVersion:
    is_platform, event, staged, fm = skill.tenant_id is None, ("skill.published" if is_new else "skill.version_published"), None, parsed.frontmatter
    try:
        staged = await art_store.stage_immutable_package_artifact(db, owner_id, f"{skill.name}.zip", parsed.canonical_zip, settings=settings)
        staged.artifact.tenant_id = tid
        with _pscope(is_platform, event):
            db.add(staged.artifact)
            if is_new:
                db.add(skill)
                await db.flush()
            ver = SkillVersion(tenant_id=skill.tenant_id, skill_id=skill.id, version=ver_num, description=fm.description, content_hash=parsed.content_hash)
            ver.package_artifact_id, ver.manifest, ver.allowed_tools = staged.artifact.id, parsed.manifest, list(fm.allowed_tools)
            ver.has_scripts, ver.frontmatter_meta, ver.file_count = parsed.has_scripts, dict(fm.extra_metadata), parsed.file_count
            ver.total_bytes, ver.status, ver.is_deleted = parsed.total_bytes, 1, 0
            db.add(ver)
            audit(db, event, actor_id=owner_id, target_id=skill.id, tenant_id=tid)
            await db.commit()
    except BaseException as exc:
        await db.rollback()
        await art_store.cleanup_staged_package_artifact(staged, settings=settings)
        if isinstance(exc, ArtifactValidationError):
            raise _err(400, str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise _err(409, "已存在同名 Skill，如需更新请上传新版本" if is_new else "Skill 版本并发冲突，请刷新后重试", code=10005) from None
        raise
    with _pscope(is_platform, f"refresh_{event}"):
        await db.refresh(skill)
        await db.refresh(ver)
    return ver


async def _parse_zip(raw_zip: bytes) -> pkg.ParsedSkillPackage:
    try:
        return await asyncio.to_thread(pkg.parse_skill_zip, raw_zip)
    except (ValueError, zipfile.BadZipFile) as exc:
        raise _err(400, str(exc)) from None


def _check_platform(scope: gov.AssetOwnerScope, actor: _Actor) -> bool:
    is_p = scope == gov.AssetOwnerScope.PLATFORM
    if is_p and (actor is None or not actor.is_platform_admin):
        raise _err(403, "仅平台管理员可创建平台级 Skill", error_code="FORBIDDEN")
    return is_p


async def import_skill_zip(
    db: AsyncSession,
    owner_id: int,
    raw_zip: bytes,
    *,
    display_name: str | None = None,
    category: str | None = None,
    scope: _Scope = gov.AssetOwnerScope.TENANT,
    enabled: bool = True,
    artifact_settings: _ArtCfg = None,
    actor: _Actor = None,
) -> tuple[Skill, SkillVersion, tuple[str, ...]]:
    is_platform, tid, parsed = _check_platform(scope, actor), _tid(actor), await _parse_zip(raw_zip)
    dup, fm = Skill.tenant_id.is_(None) if is_platform else (Skill.tenant_id == tid), parsed.frontmatter
    if await db.scalar(select(Skill.id).where(dup, Skill.owner_id == owner_id, Skill.name == fm.name, Skill.is_deleted == 0).limit(1)):
        raise _err(409, "已存在同名 Skill，如需更新请上传新版本", code=10005)
    cat = category.strip() if isinstance(category, str) and category.strip() else None
    disp = (display_name.strip()[:128] if isinstance(display_name, str) and display_name.strip() else None) or fm.display_name
    skill = Skill(
        tenant_id=None if is_platform else tid, owner_id=owner_id, name=fm.name, display_name=disp, description=fm.description, category=cat, enabled=enabled
    )
    skill.current_version, skill.published_version, skill.status, skill.is_deleted = 1, None, 1, 0
    ver = await _stage_and_commit(db, owner_id, tid, skill, 1, parsed, settings=artifact_settings, is_new=True)
    return skill, ver, parsed.warnings


async def import_skill_zip_batch(
    db: AsyncSession,
    owner_id: int,
    files: Sequence[UploadFile],
    *,
    display_name: str | None = None,
    category: str | None = None,
    scope: _Scope = gov.AssetOwnerScope.TENANT,
    enabled: bool = True,
    artifact_settings: _ArtCfg = None,
    actor: _Actor = None,
) -> dict[str, list[dict[str, Any]]]:
    closed = 0
    try:
        _check_platform(scope, actor)
        if not 1 <= len(files) <= MAX_IMPORT_FILES:
            raise _err(400, f"单次须上传 1 至 {MAX_IMPORT_FILES} 个 Skill ZIP 文件")
        items, failed = [], []
        for idx, upload in enumerate(files, start=1):
            clean, raw_zip, closed = (upload.filename or "").strip() or f"skill-{idx}.zip", await _read_upload(upload), idx
            try:
                skill, ver, warnings = await import_skill_zip(
                    db,
                    owner_id,
                    raw_zip,
                    display_name=display_name,
                    category=category,
                    scope=scope,
                    enabled=enabled,
                    artifact_settings=artifact_settings,
                    actor=actor,
                )
                items.append(_skill_out(skill, ver, readonly=False, warnings=warnings, actor=actor))
            except CustomException as exc:
                await db.rollback()
                logger.warning("Skill 批量导入单包失败 filename={} status={} code={}: {}", clean, exc.status_code, exc.error_code, exc.detail)
                failed.append({"filename": clean, "status": exc.status_code, "code": exc.error_code, "detail": str(exc.detail)})
        return {"items": items, "failed": failed}
    finally:
        for upload in files[closed:]:
            await upload.close()


async def publish_skill_version_bytes(
    db: AsyncSession, skill_id: int, owner_id: int, raw_zip: bytes, *, artifact_settings: _ArtCfg = None, actor: _Actor = None
) -> dict[str, Any]:
    parsed, skill = await _parse_zip(raw_zip), await _get_owned(db, skill_id, owner_id, lock=True, actor=actor)
    if parsed.frontmatter.name != skill.name:
        raise _err(400, f"Skill 名称不可变更（当前为 {skill.name}，上传包为 {parsed.frontmatter.name}）")
    if (cur := await _get_ver(db, skill.id, skill.current_version)) is not None and cur.content_hash == parsed.content_hash:
        raise _err(409, "上传包内容与当前版本完全一致，无需重复发布", code=10005)
    next_ver = int(await db.scalar(select(func.max(SkillVersion.version)).where(SkillVersion.skill_id == skill.id)) or 0) + 1
    skill.description, skill.current_version, skill.version = parsed.frontmatter.description, next_ver, skill.version + 1
    ver = await _stage_and_commit(db, owner_id, _tid(actor), skill, next_ver, parsed, settings=artifact_settings)
    return await _skill_out_with_gov(db, skill, ver, readonly=False, warnings=parsed.warnings, actor=actor)


async def publish_skill_version(
    db: AsyncSession, skill_id: int, owner_id: int, file: UploadFile, *, artifact_settings: _ArtCfg = None, actor: _Actor = None
) -> dict[str, Any]:
    return await publish_skill_version_bytes(db, skill_id, owner_id, await _read_upload(file), artifact_settings=artifact_settings, actor=actor)


async def sync_platform_skill_package(
    db: AsyncSession,
    *,
    raw_zip: bytes,
    actor: RequestActorContext,
    category: str | None = PLATFORM_BUILTIN_CATEGORY,
    artifact_settings: _ArtCfg = None,
) -> tuple[int, str, Literal["created", "updated", "unchanged"]]:
    _check_platform(gov.AssetOwnerScope.PLATFORM, actor)
    parsed, fm = await _parse_zip(raw_zip), None
    fm = parsed.frontmatter
    with _pscope(True, "lookup_platform_skill_by_name"):
        existing = await db.scalar(
            select(Skill).where(Skill.tenant_id.is_(None), Skill.name == fm.name, Skill.is_deleted == 0).order_by(Skill.id.asc()).limit(1)
        )
    if existing is None:
        skill, _, _ = await import_skill_zip(
            db, actor.user_id, raw_zip, category=category, scope=gov.AssetOwnerScope.PLATFORM, enabled=True, artifact_settings=artifact_settings, actor=actor
        )
        state: Literal["created", "updated", "unchanged"] = "created"
    else:
        with _pscope(True, "inspect_platform_skill_version"):
            cur = await _get_ver(db, existing.id, int(existing.current_version))
        if cur is not None and cur.content_hash == parsed.content_hash:
            if not existing.enabled or (category and existing.category != category):
                with _pscope(True, "enable_platform_skill"):
                    existing.enabled = True
                    existing.category = category or existing.category
                    existing.version += 1
                    await db.commit()
                    await db.refresh(existing)
            skill, state = existing, "unchanged"
        else:
            with _pscope(True, "next_platform_skill_version"):
                next_ver = int(await db.scalar(select(func.max(SkillVersion.version)).where(SkillVersion.skill_id == existing.id)) or 0) + 1
            existing.description = fm.description
            existing.enabled = True
            existing.category = category or existing.category
            existing.current_version = next_ver
            existing.version += 1
            await _stage_and_commit(db, existing.owner_id, _tid(actor), existing, next_ver, parsed, settings=artifact_settings)
            skill, state = existing, "updated"
    grants = await grant_svc.list_layer_resource_grants(db, tenant_id=None, resource_type=gov.ResourceType.SKILL, resource_id=skill.id, active_only=True)
    target_ver = int(skill.current_version)
    has_plat_all = any(
        g.grantee_type == gov.GranteeType.PLATFORM_ALL.value
        and g.grantee_id == "*"
        and int((g.policy_payload or {}).get("max_approved_version") or 0) >= target_ver
        for g in grants
    )
    if skill.published_version != target_ver or not has_plat_all:
        await submit_publication(
            db,
            actor=actor,
            body=PublicationSubmitIn(
                resource_type=gov.ResourceType.SKILL,
                resource_id=skill.id,
                publish_layer="platform",
                grants=[PublicationGrantItemIn(grantee_type=gov.GranteeType.PLATFORM_ALL, grantee_id="*", access_level=gov.GrantAccessLevel.USE)],
                keep_existing_grants=True,
                expected_version=target_ver,
                reason="同步平台内置技能",
            ),
        )
    return int(skill.id), skill.name, state


async def update_skill_metadata(
    db: AsyncSession, skill_id: int, owner_id: int, body: SkillUpdateIn, *, expected_version: int | None = None, actor: _Actor = None
) -> dict[str, Any]:
    skill = await _get_owned(db, skill_id, owner_id, lock=True, expected_version=expected_version, actor=actor)
    if "display_name" in body.model_fields_set:
        skill.display_name = body.display_name
    if "category" in body.model_fields_set:
        skill.category = body.category
    if "enabled" in body.model_fields_set and body.enabled is None:
        raise _err(400, "启用状态不能为空")
    if "enabled" in body.model_fields_set:
        skill.enabled = bool(body.enabled)
    if (ver := await _get_ver(db, skill.id, body.current_version if body.current_version is not None else skill.current_version)) is None:
        raise _err(404, "目标 Skill 版本不存在", code=10002)
    if body.current_version is not None and body.current_version != skill.current_version:
        skill.current_version, skill.description = body.current_version, ver.description or skill.description
    skill.version += 1
    with _pscope(skill.tenant_id is None, "update_platform_skill"):
        audit(db, "skill.updated", actor_id=owner_id, target_id=skill.id, tenant_id=_tid(actor, skill.tenant_id))
        await db.commit()
        await db.refresh(skill)
    return await _skill_out_with_gov(db, skill, ver, readonly=False, actor=actor)


async def delete_owned_skill(
    db: AsyncSession, skill_id: int, actor_id: int, *, expected_version: int | None = None, artifact_settings: _ArtCfg = None, actor: _Actor = None
) -> None:
    item = await _get_owned(db, skill_id, actor_id, lock=True, expected_version=expected_version, actor=actor)
    artifact_ids = list((await db.scalars(select(SkillVersion.package_artifact_id).where(SkillVersion.skill_id == item.id))).all())
    with _pscope(item.tenant_id is None, "delete_platform_skill"):
        keys = await art_store.revoke_immutable_package_artifacts(db, artifact_ids, actor_id)
        await grant_svc.revoke_all_grants_for_resource(db, resource_type=gov.ResourceType.SKILL, resource_id=item.id)
        item.is_deleted, item.enabled, item.published_version, item.version, item.name = 1, False, None, item.version + 1, f"_deleted_{item.id}"
        audit(db, "skill.deleted", actor_id=actor_id, target_id=item.id, tenant_id=_tid(actor, item.tenant_id))
        await db.commit()
    await art_store.cleanup_revoked_blobs(keys, settings=artifact_settings)


async def ensure_version_package_dir(
    db: AsyncSession, owner_id: int, version: SkillVersion, *, sandbox_storage_dir: str = ".run-private/tool-sandbox", artifact_settings: _ArtCfg = None
) -> Path:
    target = pkg.package_cache_dir(version.content_hash, storage_dir=sandbox_storage_dir)
    if await asyncio.to_thread(pkg.has_cached_package, target, version.content_hash):
        return target
    key = (str(sandbox_storage_dir), version.content_hash)
    async with _CACHE_LOCKS.get(key) or _CACHE_LOCKS.setdefault(key, asyncio.Lock()):
        if await asyncio.to_thread(pkg.has_cached_package, target, version.content_hash):
            return target
        with _pscope(version.tenant_id is None, "read_platform_skill_package"):
            raw = await _read_pkg(db, version.package_artifact_id, owner_id, artifact_settings)
        return await asyncio.to_thread(pkg.materialize_package_cache, version.content_hash, raw, storage_dir=sandbox_storage_dir)


async def build_skill_export_zip(
    db: AsyncSession, skill_id: int, version_number: int | None, actor_id: int, *, artifact_settings: _ArtCfg = None, actor: _Actor = None
) -> tuple[str, bytes]:
    item, fixed = await _resolve_visible_ver(db, skill_id, version_number, actor_id, actor=actor)
    try:
        with _pscope(fixed.tenant_id is None or item.tenant_id is None, "export_platform_skill_package"):
            payload = await _read_pkg(db, fixed.package_artifact_id, item.owner_id, artifact_settings)
    except ValueError as exc:
        raise _err(409, str(exc), code=10005) from None
    return (f"{item.name}.zip" if version_number is None else f"{item.name}-v{fixed.version}.zip"), payload


async def read_skill_file_payload(
    db: AsyncSession,
    skill_id: int,
    path: str,
    version_number: int | None,
    actor_id: int,
    *,
    artifact_settings: _ArtCfg = None,
    sandbox_storage_dir: str = ".run-private/tool-sandbox",
    actor: _Actor = None,
) -> tuple[bytes, dict[str, Any]]:
    try:
        clean = pkg.normalize_package_path(path)
    except ValueError as exc:
        raise _err(400, str(exc)) from None
    item, fixed = await _resolve_visible_ver(db, skill_id, version_number, actor_id, actor=actor)
    if (entry := next((r for r in fixed.manifest if r.get("path") == clean), None)) is None:
        raise _err(404, "文件不存在", code=10002)
    try:
        pkg_dir = await ensure_version_package_dir(db, item.owner_id, fixed, sandbox_storage_dir=sandbox_storage_dir, artifact_settings=artifact_settings)
        raw = await asyncio.to_thread(pkg.read_cached_file_bytes, pkg_dir, clean)
    except (ValueError, FileNotFoundError, OSError) as exc:
        raise _err(409, str(exc), code=10005) from None
    if len(raw) != entry["bytes"] or hashlib.sha256(raw).hexdigest() != entry["sha256"]:
        raise _err(409, "Skill 文件完整性校验失败", code=10005)
    return raw, dict(entry)


async def list_visible_skills_page(
    db: AsyncSession,
    actor_id: int,
    *,
    query: str | None = None,
    category: str | None = None,
    visibility: Visibility | None = None,
    enabled: bool | None = None,
    page: int = 1,
    page_size: int = 20,
    actor: _Actor = None,
) -> dict[str, Any]:
    ctx = await resolve_skill_principal_ctx(db, actor_id, actor=actor)
    cols = (
        Skill.name.label("name"),
        Skill.display_name.label("display_name"),
        Skill.description.label("skill_description"),
        Skill.category.label("category"),
        Skill.enabled.label("enabled"),
    )
    base_stmt, non_owner = _skill_eff_select(db, ctx, owner_ids=(actor_id,), cols=cols)
    base = base_stmt.where(Skill.is_deleted == 0, Skill.current_version >= 1, or_(Skill.owner_id == actor_id, non_owner)).subquery()
    eff_row, conds = aliased(SkillVersion), [base.c.eff_ver.is_not(None), *([base.c.category == category.strip()] if category and category.strip() else [])]
    if enabled is not None:
        conds.append(base.c.enabled.is_(enabled))
    if visibility is not None:
        conds.append(grant_svc.public_visibility_filter(gov.ResourceType.SKILL, base.c.id, is_public=(str(visibility) == Visibility.PUBLIC.value)))
    if tokens := list(dict.fromkeys(tok for tok in _QUERY_SPLIT_RE.split((query or "").strip().lower()) if tok))[:8]:
        qcols = (
            func.coalesce(base.c.name, ""),
            func.coalesce(base.c.display_name, ""),
            func.coalesce(eff_row.description, base.c.skill_description, ""),
            func.coalesce(base.c.category, ""),
        )
        conds.append(or_(*[or_(*[func.lower(col).contains(tok, autoescape=True) for col in qcols]) for tok in tokens]))
    joined = base.outerjoin(eff_row, and_(eff_row.skill_id == base.c.id, eff_row.version == base.c.eff_ver))
    total, offset = int(await db.scalar(select(func.count(base.c.id)).select_from(joined).where(*conds)) or 0), max(0, (page - 1) * page_size)
    page_stmt = select(base.c.id, base.c.eff_ver).select_from(joined).where(*conds).order_by(base.c.id.desc()).offset(offset).limit(page_size)
    page_pairs = [(int(s), int(v)) for s, v in (await db.execute(page_stmt)).all()] if (total > 0 and offset < total) else []
    page_meta = {"total": total, "page": page, "page_size": page_size}
    if not page_pairs:
        return {"items": []} | page_meta
    page_ids, vcond = [sid for sid, _ in page_pairs], tuple_(SkillVersion.skill_id, SkillVersion.version).in_(page_pairs) & (SkillVersion.skill_id == Skill.id)
    stmt = select(Skill, SkillVersion).outerjoin(SkillVersion, vcond).options(defer(SkillVersion.manifest)).where(Skill.id.in_(page_ids))
    by_sid = {int(s.id): (s, v) for s, v in (await db.execute(stmt)).all()}
    scopes = await grant_svc.compute_share_scopes(db, resource_type=gov.ResourceType.SKILL, resource_ids=page_ids)
    pending = await _pending_tickets(db, actor)
    items = [
        _skill_out(p[0], p[1], readonly=p[0].owner_id != actor_id, scope=scopes.get(sid, _DEFAULT_SCOPE), pending_id=pending.get(sid), actor=actor)
        for sid, _ in page_pairs
        if (p := by_sid.get(sid)) is not None
    ]
    return {"items": items} | page_meta


async def get_skill_summary(db: AsyncSession, skill_id: int, actor_id: int, *, actor: _Actor = None) -> dict[str, Any]:
    item, fixed = await _resolve_visible_ver(db, skill_id, None, actor_id, actor=actor)
    return await _skill_out_with_gov(db, item, fixed, readonly=item.owner_id != actor_id, actor=actor)


async def list_skill_versions_page(
    db: AsyncSession, skill_id: int, actor_id: int, *, page: int = 1, page_size: int = 20, actor: _Actor = None
) -> dict[str, Any]:
    item, max_ver = await _visible_skill_and_cap(db, skill_id, actor_id, actor=actor)
    conds = [SkillVersion.skill_id == skill_id, *([SkillVersion.version <= max_ver] if item.owner_id != actor_id else [])]
    total = int(await db.scalar(select(func.count(SkillVersion.id)).where(*conds)) or 0)
    stmt = select(SkillVersion).options(defer(SkillVersion.manifest)).where(*conds).order_by(SkillVersion.version.desc())
    rows = (await db.scalars(stmt.offset((page - 1) * page_size).limit(page_size))).all()
    return {"items": [_ver_out(v) for v in rows], "total": total, "page": page, "page_size": page_size}


def parse_skill_version_ref(version_ref: str) -> int | None:
    if (cleaned := version_ref.strip().lower()) == "current":
        return None
    if cleaned.isdigit() and int(cleaned) >= 1:
        return int(cleaned)
    raise _err(400, "版本号必须为 current 或正整数")


async def get_skill_version_detail(db: AsyncSession, skill_id: int, version_ref: str, actor_id: int, *, actor: _Actor = None) -> dict[str, Any]:
    _, fixed = await _resolve_visible_ver(db, skill_id, parse_skill_version_ref(version_ref), actor_id, actor=actor)
    return {**_ver_out(fixed), "manifest": list(fixed.manifest)}


async def _validate_skill_grant_target(db: AsyncSession, tenant_id: int | None, resource_id: str, policy_payload: dict[str, Any] | None = None) -> bool:
    if not str(resource_id).isdecimal():
        return False
    skill = await db.scalar(select(Skill).where(Skill.id == int(resource_id), Skill.is_deleted == 0, Skill.current_version >= 1))
    return skill is not None and (skill.tenant_id is None if tenant_id is None else skill.tenant_id in (tenant_id, None))


class SkillPublicationAdapter:
    def _sha(self, snap: dict[str, Any]) -> str:
        return hashlib.sha256(json.dumps(snap, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

    async def _load(self, db: AsyncSession, rid: int, *, req_ver: bool = True) -> Skill | None:
        return await db.scalar(select(Skill).where(Skill.id == int(rid), Skill.is_deleted == 0, *([Skill.current_version >= 1] if req_ver else [])))

    async def _set_pub(self, db: AsyncSession, s: Skill, ver: int | None, reason: str) -> None:
        s.published_version = ver
        with _pscope(s.tenant_id is None, reason):
            await db.flush()

    async def inspect_asset(self, db: AsyncSession, resource_id: int) -> AssetPublicationMeta | None:
        if (s := await self._load(db, resource_id)) is None:
            return None
        cur, pub = await _get_ver(db, s.id, int(s.current_version)), (int(s.published_version) if s.published_version is not None else None)
        ok, reason = bool(s.enabled) and cur is not None, "Skill 已停用，请先启用后再发布" if not s.enabled else "Skill 当前版本不存在"
        args = (gov.ResourceType.SKILL.value, s.id, s.tenant_id, s.owner_id, s.name, int(s.current_version), pub, bool(s.enabled))
        return AssetPublicationMeta(*args, pub is not None and int(s.current_version) != pub, bool(cur and cur.has_scripts), ok, None if ok else reason)

    async def capture_publish_snapshot(self, db: AsyncSession, resource_id: int) -> tuple[int, dict[str, Any], str]:
        if (s := await self._load(db, resource_id)) is None or (cur := await _get_ver(db, s.id, int(s.current_version))) is None:
            raise _err(404, "Skill 不存在" if s is None else "Skill 当前版本不存在", code=10002)
        snap: dict[str, Any] = {"name": s.name, "description": cur.description, "version": int(cur.version), "content_hash": cur.content_hash}
        snap |= {"has_scripts": bool(cur.has_scripts), "file_count": int(cur.file_count), "total_bytes": int(cur.total_bytes)}
        return int(cur.version), snap, self._sha(snap)

    async def commit_publication(
        self, db: AsyncSession, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None
    ) -> int:
        if (s := await self._load(db, resource_id, req_ver=False)) is None or await _get_ver(db, s.id, int(target_version)) is None:
            raise _err(404, "Skill 不存在" if s is None else "待发布的 Skill 版本不存在", code=10002)
        if snapshot is not None and snapshot_sha256 is not None and self._sha(dict(snapshot)) != snapshot_sha256:
            raise _err(409, "Skill 发布快照完整性校验失败", error_code="SNAPSHOT_MISMATCH")
        await self._set_pub(db, s, int(target_version), "commit_platform_skill_publication")
        return int(target_version)

    async def clear_publication(self, db: AsyncSession, resource_id: int) -> None:
        if (s := await self._load(db, resource_id, req_ver=False)) is not None:
            await self._set_pub(db, s, None, "clear_platform_skill_publication")

    async def inspect_publish_dependencies(
        self, db: AsyncSession, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        return []


def register_skill_governance_plugins() -> None:
    register_grant_target_validator(gov.ResourceType.SKILL.value, _validate_skill_grant_target)
    register_asset_publication_adapter(gov.ResourceType.SKILL.value, SkillPublicationAdapter())
