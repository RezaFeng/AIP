# -*- coding: utf-8 -*-

"""Skill 不可变包仓库服务：导入发布、O(1) 版本回滚与导出、进程内单飞缓存与资源配额回收。"""

import asyncio
from collections.abc import Sequence
import hashlib
import json
from pathlib import Path
import re
from typing import Any
from weakref import WeakValueDictionary
import zipfile

from fastapi import UploadFile
from loguru import logger
from sqlalchemy import and_, case, func, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, defer

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    AssetOwnerScope,
    AssetPublishStatus,
    PermissionCode,
    ResourceType,
)
from app.core.security import RequestActorContext
from app.core.settings import ArtifactStorageSettings
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.base import shanghai_now
from app.models.skill import Skill, SkillVersion
from app.schemas.skill import SkillUpdateIn
from app.services.artifacts.codecs import ArtifactValidationError
from app.services.artifacts.store import (
    StagedPackageArtifact,
    cleanup_revoked_blobs,
    cleanup_staged_package_artifact,
    read_immutable_package_bytes,
    revoke_immutable_package_artifacts,
    stage_immutable_package_artifact,
)
from app.services.auth.approvals import list_approval_tickets
from app.services.auth.grants import (
    GrantPrincipalContext,
    compute_share_scopes,
    list_resource_grants,
    load_effective_grants,
    principal_context_from_actor,
    public_visibility_filter,
    resolve_principal_context,
    resolve_skill_max_approved_version,
    revoke_all_grants_for_resource,
    skill_grant_caps_subquery,
)
from app.services.auth.hooks import (
    AssetPublicationMeta,
    register_asset_publication_adapter,
    register_grant_target_validator,
)
from app.services.auth.identity import audit
from app.services.skills.package import (
    MAX_PACKAGE_BYTES,
    ParsedSkillPackage,
    has_cached_package,
    materialize_package_cache,
    normalize_package_path,
    package_cache_dir,
    parse_skill_zip,
    read_cached_file_bytes,
)

MAX_IMPORT_FILES = 10
_QUERY_SPLIT_RE = re.compile(r"[\s,/|;:：，、]+")

# 进程内按 (storage_dir, content_hash) 维度的单飞锁表：
# 仅在本地缓存冷未命中时串行化同一不可变包的 ZIP 下载与解压，避免并发 Run / HTTP 惊群；
# 使用 WeakValueDictionary 在全部协程释放引用后自动回收，无内存泄漏，且跨进程仍由原子 os.rename 兜底。
_CACHE_SINGLEFLIGHT_LOCKS: WeakValueDictionary[tuple[str, str], asyncio.Lock] = WeakValueDictionary()


def _singleflight_lock(storage_dir: str, content_hash: str) -> asyncio.Lock:
    key = (str(storage_dir), content_hash)
    lock = _CACHE_SINGLEFLIGHT_LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _CACHE_SINGLEFLIGHT_LOCKS[key] = lock
    return lock


def serialize_version_summary_output(version: SkillVersion) -> dict[str, Any]:
    return {
        "version": version.version,
        "description": version.description,
        "content_hash": version.content_hash,
        "file_count": version.file_count,
        "total_bytes": version.total_bytes,
        "has_scripts": version.has_scripts,
        "allowed_tools": list(version.allowed_tools),
        "frontmatter_meta": dict(version.frontmatter_meta),
        "created_at": version.create_time,
    }


def _canonical_snapshot_sha256(snapshot: dict[str, Any]) -> str:
    encoded = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


async def _pending_skill_ticket_ids(
    db: AsyncSession,
    actor: RequestActorContext | None,
) -> dict[int, str]:
    if actor is None:
        return {}
    can_read_all = (
        actor.is_platform_admin
        or actor.has_permission(PermissionCode.AUDIT_READ)
        or actor.has_permission(PermissionCode.TENANT_MANAGE)
        or actor.has_permission(PermissionCode.APPROVAL_REVIEW)
    )
    tickets, _ = await list_approval_tickets(
        db,
        actor=actor,
        scope="all" if can_read_all else "mine",
        state=ApprovalTicketState.PENDING,
        ticket_kind=ApprovalTicketKind.SKILL_PUBLISH,
        page=1,
        page_size=200,
    )
    mapping: dict[int, str] = {}
    for ticket in tickets:
        if ticket.resource_id is not None and int(ticket.resource_id) not in mapping:
            mapping[int(ticket.resource_id)] = ticket.id
    return mapping


def _compute_skill_publish_status(
    *,
    published_version: int | None,
    has_unpublished_changes: bool,
    pending_ticket_id: str | None,
) -> AssetPublishStatus:
    if pending_ticket_id is not None:
        return AssetPublishStatus.PENDING_APPROVAL
    if published_version is None:
        return AssetPublishStatus.DRAFT
    if has_unpublished_changes:
        return AssetPublishStatus.PUBLISHED_WITH_DRAFT
    return AssetPublishStatus.PUBLISHED


def serialize_skill_output(
    skill: Skill,
    version: SkillVersion | None = None,
    *,
    readonly: bool = False,
    warnings: Sequence[str] = (),
    visibility: str = Visibility.PRIVATE.value,
    share_scope: str = "private",
    pending_ticket_id: str | None = None,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """输出公开元信息；附带 version 时返回当前版本摘要（不含内部存储键）。"""
    owner_scope = AssetOwnerScope.PLATFORM if skill.tenant_id is None else AssetOwnerScope.TENANT
    published_version = int(skill.published_version) if skill.published_version is not None else None
    is_owner = not readonly
    can_edit = (
        bool(actor.is_platform_admin)
        if (skill.tenant_id is None and actor is not None)
        else is_owner
    )
    can_grant = bool(actor is not None and (actor.is_platform_admin or actor.has_permission(PermissionCode.SKILL_GRANT)))
    can_publish = can_edit or can_grant
    has_unpublished_changes = (
        bool(published_version is not None and int(skill.current_version) != published_version)
        if (is_owner or can_edit)
        else False
    )
    visible_pending_id = pending_ticket_id if (is_owner or can_publish) else None
    publish_status = _compute_skill_publish_status(
        published_version=published_version,
        has_unpublished_changes=has_unpublished_changes,
        pending_ticket_id=visible_pending_id,
    )
    visible_description = (
        version.description
        if (readonly and version is not None and version.description)
        else skill.description
    )
    return {
        "id": skill.id,
        "owner_id": skill.owner_id,
        "name": skill.name,
        "description": visible_description,
        "category": skill.category,
        "visibility": visibility,
        "share_scope": share_scope,
        "enabled": skill.enabled,
        "owner_scope": owner_scope.value,
        "publish_status": publish_status.value,
        "published_version": published_version,
        "has_unpublished_changes": has_unpublished_changes,
        "pending_ticket_id": visible_pending_id,
        "can_edit": can_edit,
        "can_publish": can_publish,
        "can_grant": can_grant,
        "current_version": version.version if version is not None else skill.current_version,
        "version": skill.version,
        "readonly": not can_edit,
        "current_version_summary": serialize_version_summary_output(version) if version is not None else None,
        "warnings": list(warnings),
        "created_at": skill.create_time,
        "updated_at": skill.update_time,
    }


def serialize_version_output(version: SkillVersion) -> dict[str, Any]:
    return {
        **serialize_version_summary_output(version),
        "manifest": list(version.manifest),
    }


async def _resolve_skill_ctx(
    db: AsyncSession,
    actor_id: int,
    *,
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
        tenant_id=require_current_tenant_id(),
        user_id=actor_id,
        space_id=space_id,
    )


async def resolve_skill_layered_max_version(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    skill: Skill,
    effective_grants: Sequence[Any],
    *,
    has_scripts: bool,
) -> int | None:
    """按发布态与两层授权规则（平台层 + 可选租户收敛层）计算非所有者可见的最高 Skill 版本号。"""
    if skill.published_version is None or int(skill.published_version) < 1:
        return None
    published_cap = min(int(skill.published_version), int(skill.current_version)) if skill.current_version >= 1 else int(skill.published_version)
    if published_cap < 1 or not effective_grants:
        return None

    if skill.tenant_id is not None:
        tenant_eff = [g for g in effective_grants if g.tenant_id == ctx.tenant_id]
        if not tenant_eff:
            return None
        return resolve_skill_max_approved_version(
            tenant_eff,
            current_version=published_cap,
            has_scripts=has_scripts,
        )

    platform_eff = [g for g in effective_grants if g.tenant_id is None]
    if not platform_eff:
        return None
    platform_max = resolve_skill_max_approved_version(
        platform_eff,
        current_version=published_cap,
        has_scripts=has_scripts,
    )
    if platform_max is None:
        return None

    now = shanghai_now(naive=True)
    all_grants = await list_resource_grants(db, resource_type=ResourceType.SKILL, resource_id=skill.id)
    has_tenant_layer_config = any(
        g.tenant_id == ctx.tenant_id and (g.expires_at is None or g.expires_at > now)
        for g in all_grants
    )
    if not has_tenant_layer_config:
        return platform_max

    tenant_eff = [g for g in effective_grants if g.tenant_id == ctx.tenant_id]
    if not tenant_eff:
        return None
    explicit_caps = [
        int(raw_max)
        for g in tenant_eff
        if isinstance((raw_max := (g.policy_payload or {}).get("max_approved_version")), int)
        and not isinstance(raw_max, bool)
        and raw_max >= 1
    ]
    if explicit_caps:
        return min(platform_max, max(explicit_caps))
    return platform_max


async def resolve_effective_skill_version(
    db: AsyncSession,
    skill: Skill,
    *,
    actor_id: int,
    grants: Sequence[Any] | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
    has_scripts: bool | None = None,
) -> int | None:
    """计算调用者对指定 Skill 可见的最高有效版本号（所有者为 current_version，非所有者严格受 published_version 与核准版本封顶）。"""
    if skill.current_version < 1:
        return None
    if skill.owner_id == actor_id:
        return int(skill.current_version)
    if not skill.enabled or skill.published_version is None or int(skill.published_version) < 1:
        return None
    ctx = await _resolve_skill_ctx(db, actor_id, actor=actor, principal_ctx=principal_ctx, space_id=space_id)
    resolved_grants = grants
    if resolved_grants is None:
        resolved_grants = await load_effective_grants(db, ctx, ResourceType.SKILL, [skill.id])
    if not resolved_grants:
        return None
    resolved_has_scripts = has_scripts
    if resolved_has_scripts is None:
        pub_ver = await get_skill_version(db, skill.id, int(skill.published_version))
        resolved_has_scripts = bool(pub_ver.has_scripts) if pub_ver is not None else False
    return await resolve_skill_layered_max_version(
        db,
        ctx,
        skill,
        resolved_grants,
        has_scripts=bool(resolved_has_scripts),
    )


async def get_owned_skill(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    *,
    lock: bool = False,
    actor: RequestActorContext | None = None,
) -> Skill:
    statement = select(Skill).where(Skill.id == skill_id, Skill.owner_id == owner_id, Skill.is_deleted == 0)
    item = await db.scalar(statement.with_for_update() if lock else statement)
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    if item.tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可修改或删除平台级 Skill")
    return item


async def get_visible_skill(
    db: AsyncSession,
    skill_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> Skill:
    item = await db.get(Skill, skill_id)
    if item is None or item.is_deleted != 0 or item.current_version < 1:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    if item.owner_id != actor_id:
        effective_version = await resolve_effective_skill_version(
            db,
            item,
            actor_id=actor_id,
            actor=actor,
            principal_ctx=principal_ctx,
            space_id=space_id,
        )
        if effective_version is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return item


async def get_skill_version(db: AsyncSession, skill_id: int, version_number: int) -> SkillVersion | None:
    return await db.scalar(select(SkillVersion).where(SkillVersion.skill_id == skill_id, SkillVersion.version == version_number))


async def _resolve_visible_version(
    db: AsyncSession,
    skill_id: int,
    version_number: int | None,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> tuple[Skill, SkillVersion]:
    item = await db.get(Skill, skill_id)
    if item is None or item.is_deleted != 0 or item.current_version < 1:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    if item.owner_id == actor_id:
        target_version = item.current_version if version_number is None else version_number
    else:
        effective_version = await resolve_effective_skill_version(
            db,
            item,
            actor_id=actor_id,
            actor=actor,
            principal_ctx=principal_ctx,
            space_id=space_id,
        )
        if effective_version is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
        target_version = effective_version if version_number is None else version_number
        if target_version < 1 or target_version > effective_version:
            raise CustomException(status_code=404, custom_code=10002, detail="版本不存在")
    fixed = await get_skill_version(db, skill_id, target_version)
    if fixed is None:
        raise CustomException(status_code=404, custom_code=10002, detail="版本不存在")
    return item, fixed


def _tokenize_query(query: str | None) -> list[str]:
    if not query or not query.strip():
        return []
    tokens = [tok for tok in _QUERY_SPLIT_RE.split(query.strip().lower()) if tok]
    return list(dict.fromkeys(tokens))[:8]


async def _parse_and_validate_zip(raw_zip: bytes) -> ParsedSkillPackage:
    try:
        return await asyncio.to_thread(parse_skill_zip, raw_zip)
    except (ValueError, zipfile.BadZipFile) as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None


def _build_skill_version(
    skill_id: int,
    version_num: int,
    artifact_id: str,
    parsed: ParsedSkillPackage,
    *,
    tenant_id: int | None = None,
) -> SkillVersion:
    return SkillVersion(
        tenant_id=tenant_id,
        skill_id=skill_id,
        version=version_num,
        description=parsed.frontmatter.description,
        content_hash=parsed.content_hash,
        package_artifact_id=artifact_id,
        manifest=parsed.manifest,
        allowed_tools=list(parsed.frontmatter.allowed_tools),
        has_scripts=parsed.has_scripts,
        frontmatter_meta=dict(parsed.frontmatter.extra_metadata),
        file_count=parsed.file_count,
        total_bytes=parsed.total_bytes,
        status=1,
        is_deleted=0,
    )


async def import_skill_zip(
    db: AsyncSession,
    owner_id: int,
    raw_zip: bytes,
    *,
    category: str | None = None,
    scope: AssetOwnerScope = AssetOwnerScope.TENANT,
    enabled: bool = True,
    artifact_settings: ArtifactStorageSettings | None = None,
    actor: RequestActorContext | None = None,
) -> tuple[Skill, SkillVersion, tuple[str, ...]]:
    """直接导入标准 Skill ZIP 并原子写入 v1（初始为私有草稿，对外共享统一走发布流程）。"""
    is_platform = scope == AssetOwnerScope.PLATFORM
    if is_platform and (actor is None or not actor.is_platform_admin):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可创建平台级 Skill")

    current_tid = actor.tenant_id if actor is not None else require_current_tenant_id()
    target_tenant_id: int | None = None if is_platform else current_tid

    parsed = await _parse_and_validate_zip(raw_zip)
    clean_category = category.strip() if isinstance(category, str) and category.strip() else None

    dup_tenant_cond = Skill.tenant_id.is_(None) if is_platform else (Skill.tenant_id == current_tid)
    existing_id = await db.scalar(
        select(Skill.id).where(dup_tenant_cond, Skill.owner_id == owner_id, Skill.name == parsed.frontmatter.name, Skill.is_deleted == 0).limit(1)
    )
    if existing_id is not None:
        raise CustomException(status_code=409, custom_code=10005, detail="已存在同名 Skill，如需更新请上传新版本")

    staged: StagedPackageArtifact | None = None
    try:
        staged = await stage_immutable_package_artifact(
            db,
            owner_id,
            f"{parsed.frontmatter.name}.zip",
            parsed.canonical_zip,
            settings=artifact_settings,
        )
        staged.artifact.tenant_id = current_tid
        skill = Skill(
            tenant_id=target_tenant_id,
            owner_id=owner_id,
            name=parsed.frontmatter.name,
            description=parsed.frontmatter.description,
            category=clean_category,
            enabled=enabled,
            current_version=1,
            published_version=None,
            status=1,
            is_deleted=0,
        )
        if is_platform:
            with system_cross_tenant_scope("create_platform_skill"):
                db.add(staged.artifact)
                db.add(skill)
                await db.flush()
                version = _build_skill_version(skill.id, 1, staged.artifact.id, parsed, tenant_id=None)
                db.add(version)
                await db.flush()
                audit(db, "skill.published", actor_id=owner_id, target_id=skill.id, tenant_id=current_tid)
                await db.commit()
        else:
            db.add(staged.artifact)
            db.add(skill)
            await db.flush()
            version = _build_skill_version(skill.id, 1, staged.artifact.id, parsed, tenant_id=current_tid)
            db.add(version)
            await db.flush()
            audit(db, "skill.published", actor_id=owner_id, target_id=skill.id, tenant_id=current_tid)
            await db.commit()
    except BaseException as exc:
        await db.rollback()
        await cleanup_staged_package_artifact(staged, settings=artifact_settings)
        if isinstance(exc, ArtifactValidationError):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="已存在同名 Skill，如需更新请上传新版本") from None
        raise
    if is_platform:
        with system_cross_tenant_scope("refresh_platform_skill"):
            await db.refresh(skill)
            await db.refresh(version)
    else:
        await db.refresh(skill)
        await db.refresh(version)
    return skill, version, parsed.warnings


async def import_skill_zip_batch(
    db: AsyncSession,
    owner_id: int,
    files: Sequence[UploadFile],
    *,
    category: str | None = None,
    scope: AssetOwnerScope = AssetOwnerScope.TENANT,
    enabled: bool = True,
    artifact_settings: ArtifactStorageSettings | None = None,
    actor: RequestActorContext | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """逐包独立原子导入多个 Skill ZIP（允许部分成功，失败项独立回滚并记录原因）。"""
    closed_count = 0
    try:
        if scope == AssetOwnerScope.PLATFORM and (actor is None or not actor.is_platform_admin):
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台管理员可创建平台级 Skill")
        if len(files) < 1 or len(files) > MAX_IMPORT_FILES:
            raise CustomException(
                status_code=400,
                custom_code=10006,
                detail=f"单次须上传 1 至 {MAX_IMPORT_FILES} 个 Skill ZIP 文件",
            )
        items: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []
        for idx, upload in enumerate(files, start=1):
            clean_name = (upload.filename or "").strip() or f"skill-{idx}.zip"
            try:
                raw_zip = await upload.read(MAX_PACKAGE_BYTES + 1)
            finally:
                await upload.close()
                closed_count = idx
            try:
                skill, version, warnings = await import_skill_zip(
                    db,
                    owner_id,
                    raw_zip,
                    category=category,
                    scope=scope,
                    enabled=enabled,
                    artifact_settings=artifact_settings,
                    actor=actor,
                )
                scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=[skill.id])
                vis, share_scope = scopes.get(skill.id, (Visibility.PRIVATE.value, "private"))
                items.append(
                    serialize_skill_output(
                        skill,
                        version,
                        readonly=False,
                        warnings=warnings,
                        visibility=vis,
                        share_scope=share_scope,
                        actor=actor,
                    )
                )
            except CustomException as exc:
                await db.rollback()
                logger.warning(
                    "Skill 批量导入单包失败 filename={} status={} code={}: {}",
                    clean_name,
                    exc.status_code,
                    exc.error_code,
                    exc.detail,
                )
                failed.append(
                    {
                        "filename": clean_name,
                        "status": exc.status_code,
                        "code": exc.error_code,
                        "detail": str(exc.detail),
                    }
                )
        return {"items": items, "failed": failed}
    finally:
        for upload in files[closed_count:]:
            await upload.close()


async def publish_skill_version(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    file: UploadFile,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """上传新 ZIP 为已有 Skill 原子发布不可变新版本 v(N+1)（仅更新所有者草稿版本，对外已发布版本不变）。"""
    try:
        raw_zip = await file.read(MAX_PACKAGE_BYTES + 1)
    finally:
        await file.close()
    parsed = await _parse_and_validate_zip(raw_zip)

    staged: StagedPackageArtifact | None = None
    is_platform = False
    try:
        skill = await get_owned_skill(db, skill_id, owner_id, lock=True, actor=actor)
        is_platform = skill.tenant_id is None
        current_tid = actor.tenant_id if actor is not None else require_current_tenant_id()
        if parsed.frontmatter.name != skill.name:
            raise CustomException(
                status_code=400,
                custom_code=10006,
                detail=f"Skill 名称不可变更（当前为 {skill.name}，上传包为 {parsed.frontmatter.name}）",
            )
        current = await get_skill_version(db, skill.id, skill.current_version)
        if current is not None and current.content_hash == parsed.content_hash:
            raise CustomException(status_code=409, custom_code=10005, detail="上传包内容与当前版本完全一致，无需重复发布")
        latest_num = await db.scalar(select(func.max(SkillVersion.version)).where(SkillVersion.skill_id == skill.id)) or 0
        next_version = int(latest_num) + 1

        staged = await stage_immutable_package_artifact(
            db,
            owner_id,
            f"{skill.name}.zip",
            parsed.canonical_zip,
            settings=artifact_settings,
        )
        staged.artifact.tenant_id = current_tid
        version = _build_skill_version(skill.id, next_version, staged.artifact.id, parsed, tenant_id=skill.tenant_id)
        skill.description = parsed.frontmatter.description
        skill.current_version = next_version
        skill.version += 1
        if is_platform:
            with system_cross_tenant_scope("publish_platform_skill_version"):
                db.add(staged.artifact)
                db.add(version)
                audit(db, "skill.version_published", actor_id=owner_id, target_id=skill.id, tenant_id=current_tid)
                await db.commit()
        else:
            db.add(staged.artifact)
            db.add(version)
            audit(db, "skill.version_published", actor_id=owner_id, target_id=skill.id, tenant_id=current_tid)
            await db.commit()
    except BaseException as exc:
        await db.rollback()
        await cleanup_staged_package_artifact(staged, settings=artifact_settings)
        if isinstance(exc, ArtifactValidationError):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="Skill 版本并发冲突，请刷新后重试") from None
        raise
    if is_platform:
        with system_cross_tenant_scope("refresh_platform_skill_version"):
            await db.refresh(skill)
            await db.refresh(version)
    else:
        await db.refresh(skill)
        await db.refresh(version)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=[skill.id])
    vis, share_scope = scopes.get(skill.id, (Visibility.PRIVATE.value, "private"))
    pending_map = await _pending_skill_ticket_ids(db, actor)
    return serialize_skill_output(
        skill,
        version,
        readonly=False,
        warnings=parsed.warnings,
        visibility=vis,
        share_scope=share_scope,
        pending_ticket_id=pending_map.get(skill.id),
        actor=actor,
    )


async def update_skill_metadata(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    body: SkillUpdateIn,
    *,
    expected_version: int | None = None,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """更新 Skill 分组、启停状态或 O(1) 零 IO 回滚 current_version。"""
    skill = await get_owned_skill(db, skill_id, owner_id, lock=True, actor=actor)
    if expected_version is not None and skill.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Skill 版本已变化，请刷新后重试")
    fields_set = body.model_fields_set
    if "category" in fields_set:
        skill.category = body.category
    if "enabled" in fields_set:
        if body.enabled is None:
            raise CustomException(status_code=400, custom_code=10006, detail="启用状态不能为空")
        skill.enabled = body.enabled

    target_version_num = body.current_version if body.current_version is not None else skill.current_version
    version = await get_skill_version(db, skill.id, target_version_num)
    if version is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标 Skill 版本不存在")

    if body.current_version is not None and body.current_version != skill.current_version:
        skill.current_version = body.current_version
        if version.description:
            skill.description = version.description

    skill.version += 1
    current_tid = actor.tenant_id if actor is not None else (skill.tenant_id or require_current_tenant_id())
    if skill.tenant_id is None:
        with system_cross_tenant_scope("update_platform_skill"):
            audit(db, "skill.updated", actor_id=owner_id, target_id=skill.id, tenant_id=current_tid)
            await db.commit()
            await db.refresh(skill)
    else:
        audit(db, "skill.updated", actor_id=owner_id, target_id=skill.id, tenant_id=current_tid)
        await db.commit()
        await db.refresh(skill)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=[skill.id])
    vis, share_scope = scopes.get(skill.id, (Visibility.PRIVATE.value, "private"))
    pending_map = await _pending_skill_ticket_ids(db, actor)
    return serialize_skill_output(
        skill,
        version,
        readonly=False,
        visibility=vis,
        share_scope=share_scope,
        pending_ticket_id=pending_map.get(skill.id),
        actor=actor,
    )


async def delete_owned_skill(
    db: AsyncSession,
    skill_id: int,
    actor_id: int,
    *,
    expected_version: int | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    actor: RequestActorContext | None = None,
) -> None:
    """逻辑删除 Skill，同时回收关联版本 ZIP 资源记录与底层存储，立即释放用户配额。"""
    item = await get_owned_skill(db, skill_id, actor_id, lock=True, actor=actor)
    if expected_version is not None and item.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Skill 版本已变化，请刷新后重试")
    artifact_ids = list(
        (await db.scalars(select(SkillVersion.package_artifact_id).where(SkillVersion.skill_id == item.id))).all()
    )
    current_tid = actor.tenant_id if actor is not None else (item.tenant_id or require_current_tenant_id())
    if item.tenant_id is None:
        with system_cross_tenant_scope("delete_platform_skill"):
            storage_keys = await revoke_immutable_package_artifacts(db, artifact_ids, actor_id)
            await revoke_all_grants_for_resource(db, resource_type=ResourceType.SKILL, resource_id=item.id)
            item.is_deleted = 1
            item.enabled = False
            item.published_version = None
            item.version += 1
            item.name = f"_deleted_{item.id}"
            audit(db, "skill.deleted", actor_id=actor_id, target_id=item.id, tenant_id=current_tid)
            await db.commit()
    else:
        storage_keys = await revoke_immutable_package_artifacts(db, artifact_ids, actor_id)
        await revoke_all_grants_for_resource(db, resource_type=ResourceType.SKILL, resource_id=item.id)
        item.is_deleted = 1
        item.enabled = False
        item.published_version = None
        item.version += 1
        item.name = f"_deleted_{item.id}"
        audit(db, "skill.deleted", actor_id=actor_id, target_id=item.id, tenant_id=current_tid)
        await db.commit()

    await cleanup_revoked_blobs(storage_keys, settings=artifact_settings)


async def ensure_version_package_dir(
    db: AsyncSession,
    owner_id: int,
    version: SkillVersion,
    *,
    sandbox_storage_dir: str = ".run-private/tool-sandbox",
    artifact_settings: ArtifactStorageSettings | None = None,
) -> Path:
    """优先命中内容寻址只读缓存；冷启动按 content_hash 进程内单飞去重，仅执行 1 次 ZIP 拉取与原子物化。"""
    target = package_cache_dir(version.content_hash, storage_dir=sandbox_storage_dir)
    if await asyncio.to_thread(has_cached_package, target, version.content_hash):
        return target
    lock = _singleflight_lock(sandbox_storage_dir, version.content_hash)
    async with lock:
        if await asyncio.to_thread(has_cached_package, target, version.content_hash):
            return target
        if version.tenant_id is None:
            with system_cross_tenant_scope("read_platform_skill_package"):
                canonical_zip = await read_immutable_package_bytes(
                    db,
                    version.package_artifact_id,
                    owner_id,
                    max_bytes=MAX_PACKAGE_BYTES,
                    settings=artifact_settings,
                )
        else:
            canonical_zip = await read_immutable_package_bytes(
                db,
                version.package_artifact_id,
                owner_id,
                max_bytes=MAX_PACKAGE_BYTES,
                settings=artifact_settings,
            )
        return await asyncio.to_thread(
            materialize_package_cache,
            version.content_hash,
            canonical_zip,
            storage_dir=sandbox_storage_dir,
        )


async def build_skill_export_zip(
    db: AsyncSession,
    skill_id: int,
    version_number: int | None,
    actor_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    actor: RequestActorContext | None = None,
) -> tuple[str, bytes]:
    """O(1) 零解压、零重压缩直出不可变规范单根 ZIP。"""
    item, fixed = await _resolve_visible_version(db, skill_id, version_number, actor_id, actor=actor)
    try:
        if fixed.tenant_id is None or item.tenant_id is None:
            with system_cross_tenant_scope("export_platform_skill_package"):
                payload = await read_immutable_package_bytes(
                    db,
                    fixed.package_artifact_id,
                    item.owner_id,
                    max_bytes=MAX_PACKAGE_BYTES,
                    settings=artifact_settings,
                )
        else:
            payload = await read_immutable_package_bytes(
                db,
                fixed.package_artifact_id,
                item.owner_id,
                max_bytes=MAX_PACKAGE_BYTES,
                settings=artifact_settings,
            )
    except ValueError as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    filename = f"{item.name}.zip" if version_number is None else f"{item.name}-v{fixed.version}.zip"
    return filename, payload


async def read_skill_file_payload(
    db: AsyncSession,
    skill_id: int,
    path: str,
    version_number: int | None,
    actor_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    sandbox_storage_dir: str = ".run-private/tool-sandbox",
    actor: RequestActorContext | None = None,
) -> tuple[bytes, dict[str, Any]]:
    """授权逻辑路径后从内容寻址缓存读取指定版本单文件字节与元数据。"""
    try:
        clean_path = normalize_package_path(path)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    item, fixed = await _resolve_visible_version(db, skill_id, version_number, actor_id, actor=actor)
    entry = next((row for row in fixed.manifest if row.get("path") == clean_path), None)
    if entry is None:
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    try:
        package_dir = await ensure_version_package_dir(
            db,
            item.owner_id,
            fixed,
            sandbox_storage_dir=sandbox_storage_dir,
            artifact_settings=artifact_settings,
        )
        raw = await asyncio.to_thread(read_cached_file_bytes, package_dir, clean_path)
    except (ValueError, FileNotFoundError, OSError) as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    if len(raw) != entry["bytes"] or hashlib.sha256(raw).hexdigest() != entry["sha256"]:
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 文件完整性校验失败")
    return raw, dict(entry)


def _sql_min_int(left: Any, right: Any) -> Any:
    return case((left < right, left), else_=right)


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
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    """权限过滤后 SQL 分页返回可见 Skill：单谓词共享总数与页内 (id, effective_version)，仅对当前页批量加载详情。"""
    ctx = await _resolve_skill_ctx(db, actor_id, actor=actor)
    bind = db.get_bind()
    dialect_name = bind.dialect.name if bind is not None else "sqlite"

    grant_caps = skill_grant_caps_subquery(ctx, dialect_name=dialect_name)
    pub_ver = aliased(SkillVersion)
    eff_ver_row = aliased(SkillVersion)

    published_cap = _sql_min_int(Skill.published_version, Skill.current_version)
    has_scripts = func.coalesce(pub_ver.has_scripts, False).is_(True)
    has_tenant_grant = func.coalesce(grant_caps.c.has_tenant_grant, 0) == 1
    tenant_unbounded = func.coalesce(grant_caps.c.tenant_unbounded, 0) == 1
    tenant_max_ver = grant_caps.c.tenant_max_ver
    has_platform_grant = func.coalesce(grant_caps.c.has_platform_grant, 0) == 1
    platform_unbounded = func.coalesce(grant_caps.c.platform_unbounded, 0) == 1
    platform_max_ver = grant_caps.c.platform_max_ver
    has_any_tenant_cfg = func.coalesce(grant_caps.c.has_any_tenant_layer_config, 0) == 1

    tenant_best = case(
        (and_(has_tenant_grant, ~has_scripts, tenant_unbounded), published_cap),
        (and_(has_tenant_grant, tenant_max_ver.is_not(None), tenant_max_ver >= 1), _sql_min_int(published_cap, tenant_max_ver)),
        else_=None,
    )
    platform_best = case(
        (and_(has_platform_grant, ~has_scripts, platform_unbounded), published_cap),
        (and_(has_platform_grant, platform_max_ver.is_not(None), platform_max_ver >= 1), _sql_min_int(published_cap, platform_max_ver)),
        else_=None,
    )
    platform_final = case(
        (platform_best.is_(None), None),
        (~has_any_tenant_cfg, platform_best),
        (~has_tenant_grant, None),
        (and_(tenant_max_ver.is_not(None), tenant_max_ver >= 1), _sql_min_int(platform_best, tenant_max_ver)),
        else_=platform_best,
    )

    non_owner_eligible = and_(
        Skill.enabled.is_(True),
        Skill.published_version.is_not(None),
        Skill.published_version >= 1,
    )
    eff_ver_expr = case(
        (Skill.owner_id == actor_id, Skill.current_version),
        (and_(non_owner_eligible, Skill.tenant_id.is_not(None)), tenant_best),
        (and_(non_owner_eligible, Skill.tenant_id.is_(None)), platform_final),
        else_=None,
    )

    visible_base = (
        select(
            Skill.id.label("id"),
            Skill.name.label("name"),
            Skill.description.label("skill_description"),
            Skill.category.label("category"),
            Skill.enabled.label("enabled"),
            eff_ver_expr.label("eff_ver"),
        )
        .select_from(Skill)
        .outerjoin(
            pub_ver,
            and_(pub_ver.skill_id == Skill.id, pub_ver.version == Skill.published_version),
        )
        .outerjoin(grant_caps, grant_caps.c.resource_id == Skill.id)
        .where(
            Skill.is_deleted == 0,
            Skill.current_version >= 1,
            or_(Skill.owner_id == actor_id, non_owner_eligible),
        )
        .subquery()
    )

    conditions: list[Any] = [visible_base.c.eff_ver.is_not(None)]
    if category is not None and category.strip():
        conditions.append(visible_base.c.category == category.strip())
    if enabled is not None:
        conditions.append(visible_base.c.enabled.is_(enabled))
    if visibility is not None:
        conditions.append(
            public_visibility_filter(
                ResourceType.SKILL,
                visible_base.c.id,
                is_public=(str(visibility) == Visibility.PUBLIC.value),
            )
        )
    tokens = _tokenize_query(query)
    if tokens:
        eff_desc = func.coalesce(eff_ver_row.description, visible_base.c.skill_description, "")
        token_clauses = [
            or_(
                func.lower(func.coalesce(visible_base.c.name, "")).contains(token, autoescape=True),
                func.lower(eff_desc).contains(token, autoescape=True),
                func.lower(func.coalesce(visible_base.c.category, "")).contains(token, autoescape=True),
            )
            for token in tokens
        ]
        conditions.append(or_(*token_clauses))

    filtered_from = visible_base.outerjoin(
        eff_ver_row,
        and_(eff_ver_row.skill_id == visible_base.c.id, eff_ver_row.version == visible_base.c.eff_ver),
    )

    total = int(
        await db.scalar(select(func.count(visible_base.c.id)).select_from(filtered_from).where(*conditions)) or 0
    )
    offset = max(0, (page - 1) * page_size)
    if total == 0 or offset >= total:
        return {"items": [], "total": total, "page": page, "page_size": page_size}

    page_pairs = [
        (int(sid), int(ver))
        for sid, ver in (
            await db.execute(
                select(visible_base.c.id, visible_base.c.eff_ver)
                .select_from(filtered_from)
                .where(*conditions)
                .order_by(visible_base.c.id.desc())
                .offset(offset)
                .limit(page_size)
            )
        ).all()
    ]
    if not page_pairs:
        return {"items": [], "total": total, "page": page, "page_size": page_size}

    page_ids = [sid for sid, _ver in page_pairs]
    skills_map = {
        int(row.id): row
        for row in (await db.scalars(select(Skill).where(Skill.id.in_(page_ids)))).all()
    }
    versions_rows = (
        await db.scalars(
            select(SkillVersion)
            .options(defer(SkillVersion.manifest))
            .where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(page_pairs))
        )
    ).all()
    version_map = {(int(v.skill_id), int(v.version)): v for v in versions_rows}
    scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=page_ids)
    pending_map = await _pending_skill_ticket_ids(db, actor)

    items_out: list[dict[str, Any]] = []
    for sid, eff_ver in page_pairs:
        item = skills_map.get(sid)
        if item is None:
            continue
        vis, share_scope = scopes.get(sid, (Visibility.PRIVATE.value, "private"))
        items_out.append(
            serialize_skill_output(
                item,
                version_map.get((sid, eff_ver)),
                readonly=item.owner_id != actor_id,
                visibility=vis,
                share_scope=share_scope,
                pending_ticket_id=pending_map.get(sid),
                actor=actor,
            )
        )

    return {
        "items": items_out,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


async def get_skill_summary(
    db: AsyncSession,
    skill_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    item, fixed = await _resolve_visible_version(db, skill_id, None, actor_id, actor=actor)
    scopes = await compute_share_scopes(db, resource_type=ResourceType.SKILL, resource_ids=[item.id])
    vis, share_scope = scopes.get(item.id, (Visibility.PRIVATE.value, "private"))
    pending_map = await _pending_skill_ticket_ids(db, actor)
    return serialize_skill_output(
        item,
        fixed,
        readonly=item.owner_id != actor_id,
        visibility=vis,
        share_scope=share_scope,
        pending_ticket_id=pending_map.get(item.id),
        actor=actor,
    )


async def list_skill_versions_page(
    db: AsyncSession,
    skill_id: int,
    actor_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    item = await db.get(Skill, skill_id)
    if item is None or item.is_deleted != 0 or item.current_version < 1:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    conditions = [SkillVersion.skill_id == skill_id]
    if item.owner_id != actor_id:
        effective_version = await resolve_effective_skill_version(db, item, actor_id=actor_id, actor=actor)
        if effective_version is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
        conditions.append(SkillVersion.version <= effective_version)
    total = int(await db.scalar(select(func.count(SkillVersion.id)).where(*conditions)) or 0)
    rows = list(
        (
            await db.scalars(
                select(SkillVersion)
                .options(defer(SkillVersion.manifest))
                .where(*conditions)
                .order_by(SkillVersion.version.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    return {
        "items": [serialize_version_summary_output(v) for v in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


def parse_skill_version_ref(version_ref: str) -> int | None:
    cleaned = version_ref.strip().lower()
    if cleaned == "current":
        return None
    if cleaned.isdigit() and int(cleaned) >= 1:
        return int(cleaned)
    raise CustomException(status_code=400, custom_code=10006, detail="版本号必须为 current 或正整数")


async def get_skill_version_detail(
    db: AsyncSession,
    skill_id: int,
    version_ref: str,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> dict[str, Any]:
    version_number = parse_skill_version_ref(version_ref)
    _item, fixed = await _resolve_visible_version(db, skill_id, version_number, actor_id, actor=actor)
    return serialize_version_output(fixed)


async def _validate_skill_grant_target(
    db: AsyncSession,
    tenant_id: int | None,
    resource_id: str,
    policy_payload: dict[str, Any] | None = None,
) -> bool:
    del policy_payload
    if not str(resource_id).isdecimal():
        return False
    skill = await db.scalar(
        select(Skill).where(
            Skill.id == int(resource_id),
            Skill.is_deleted == 0,
            Skill.current_version >= 1,
        )
    )
    if skill is None:
        return False
    if tenant_id is None:
        return skill.tenant_id is None
    return skill.tenant_id in (tenant_id, None)


class SkillPublicationAdapter:
    """Skill 资产发布生命周期适配器（与治理层审批/直发引擎解耦）。"""

    async def inspect_asset(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> AssetPublicationMeta | None:
        skill = await db.scalar(
            select(Skill).where(Skill.id == int(resource_id), Skill.is_deleted == 0, Skill.current_version >= 1)
        )
        if skill is None:
            return None
        cur_ver = await get_skill_version(db, skill.id, int(skill.current_version))
        has_scripts = bool(cur_ver.has_scripts) if cur_ver is not None else False
        is_publishable = bool(skill.enabled) and cur_ver is not None
        reason = None if is_publishable else ("Skill 已停用，请先启用后再发布" if not skill.enabled else "Skill 当前版本不存在")
        has_unpublished = skill.published_version is not None and int(skill.current_version) != int(skill.published_version)
        return AssetPublicationMeta(
            resource_type=ResourceType.SKILL.value,
            resource_id=skill.id,
            tenant_id=skill.tenant_id,
            owner_id=skill.owner_id,
            name=skill.name,
            current_version=int(skill.current_version),
            published_version=int(skill.published_version) if skill.published_version is not None else None,
            has_unpublished_changes=has_unpublished,
            enabled=bool(skill.enabled),
            has_scripts=has_scripts,
            is_publishable=is_publishable,
            non_publishable_reason=reason,
        )

    async def capture_publish_snapshot(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> tuple[int, dict[str, Any], str]:
        skill = await db.scalar(
            select(Skill).where(Skill.id == int(resource_id), Skill.is_deleted == 0, Skill.current_version >= 1)
        )
        if skill is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
        cur_ver = await get_skill_version(db, skill.id, int(skill.current_version))
        if cur_ver is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 当前版本不存在")
        snapshot: dict[str, Any] = {
            "name": skill.name,
            "description": cur_ver.description,
            "version": int(cur_ver.version),
            "content_hash": cur_ver.content_hash,
            "has_scripts": bool(cur_ver.has_scripts),
            "file_count": int(cur_ver.file_count),
            "total_bytes": int(cur_ver.total_bytes),
        }
        return int(cur_ver.version), snapshot, _canonical_snapshot_sha256(snapshot)

    async def commit_publication(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_version: int,
        snapshot: dict[str, Any] | None,
        snapshot_sha256: str | None,
    ) -> int:
        skill = await db.scalar(
            select(Skill).where(Skill.id == int(resource_id), Skill.is_deleted == 0)
        )
        if skill is None:
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
        ver_obj = await get_skill_version(db, skill.id, int(target_version))
        if ver_obj is None:
            raise CustomException(status_code=404, custom_code=10002, detail="待发布的 Skill 版本不存在")
        if snapshot is not None and snapshot_sha256 is not None:
            if _canonical_snapshot_sha256(dict(snapshot)) != snapshot_sha256:
                raise CustomException(status_code=409, error_code="SNAPSHOT_MISMATCH", detail="Skill 发布快照完整性校验失败")
        published_ver = int(target_version)
        skill.published_version = published_ver
        if skill.tenant_id is None:
            with system_cross_tenant_scope("commit_platform_skill_publication"):
                await db.flush()
        else:
            await db.flush()
        return published_ver

    async def clear_publication(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> None:
        skill = await db.scalar(select(Skill).where(Skill.id == int(resource_id), Skill.is_deleted == 0))
        if skill is None:
            return
        skill.published_version = None
        if skill.tenant_id is None:
            with system_cross_tenant_scope("clear_platform_skill_publication"):
                await db.flush()
        else:
            await db.flush()

    async def inspect_publish_dependencies(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_tenant_id: int | None,
        grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        del db, resource_id, target_tenant_id, grants
        return []


def register_skill_governance_plugins() -> None:
    """注册 Skill 领域的统一资产授权目标校验器与发布生命周期适配器。"""
    register_grant_target_validator(ResourceType.SKILL.value, _validate_skill_grant_target)
    register_asset_publication_adapter(ResourceType.SKILL.value, SkillPublicationAdapter())
