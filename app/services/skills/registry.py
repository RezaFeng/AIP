# -*- coding: utf-8 -*-

"""Skill 不可变包仓库服务：导入发布、O(1) 版本回滚与导出、进程内单飞缓存与资源配额回收。"""

import asyncio
from collections.abc import Sequence
import hashlib
from pathlib import Path
import re
from typing import Any
from weakref import WeakValueDictionary
import zipfile

from fastapi import UploadFile
from loguru import logger
from sqlalchemy import func, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.settings import ArtifactStorageSettings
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


def serialize_skill_output(
    skill: Skill,
    version: SkillVersion | None = None,
    *,
    readonly: bool = False,
    warnings: Sequence[str] = (),
) -> dict[str, Any]:
    """输出公开元信息；附带 version 时返回当前版本摘要（不含内部存储键）。"""
    return {
        "id": skill.id,
        "owner_id": skill.owner_id,
        "name": skill.name,
        "description": skill.description,
        "category": skill.category,
        "visibility": skill.visibility,
        "enabled": skill.enabled,
        "current_version": skill.current_version,
        "version": skill.version,
        "readonly": readonly,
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


async def get_owned_skill(db: AsyncSession, skill_id: int, owner_id: int, *, lock: bool = False) -> Skill:
    statement = select(Skill).where(Skill.id == skill_id, Skill.owner_id == owner_id, Skill.is_deleted == 0)
    item = await db.scalar(statement.with_for_update() if lock else statement)
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return item


async def get_visible_skill(db: AsyncSession, skill_id: int, actor_id: int) -> Skill:
    item = await db.get(Skill, skill_id)
    if (
        item is None
        or item.is_deleted != 0
        or item.current_version < 1
        or (item.owner_id != actor_id and (item.visibility != Visibility.PUBLIC or not item.enabled))
    ):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return item


async def get_skill_version(db: AsyncSession, skill_id: int, version_number: int) -> SkillVersion | None:
    return await db.scalar(select(SkillVersion).where(SkillVersion.skill_id == skill_id, SkillVersion.version == version_number))


async def _resolve_visible_version(
    db: AsyncSession,
    skill_id: int,
    version_number: int | None,
    actor_id: int,
) -> tuple[Skill, SkillVersion]:
    item = await get_visible_skill(db, skill_id, actor_id)
    target_version = item.current_version if version_number is None else version_number
    if item.owner_id != actor_id and target_version != item.current_version:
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
) -> SkillVersion:
    return SkillVersion(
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
    visibility: Visibility = Visibility.PRIVATE,
    enabled: bool = True,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> tuple[Skill, SkillVersion, tuple[str, ...]]:
    """直接导入标准 Skill ZIP 并原子发布 v1，无草稿中间态。"""
    parsed = await _parse_and_validate_zip(raw_zip)
    clean_category = category.strip() if isinstance(category, str) and category.strip() else None

    existing_id = await db.scalar(
        select(Skill.id).where(Skill.owner_id == owner_id, Skill.name == parsed.frontmatter.name, Skill.is_deleted == 0).limit(1)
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
        skill = Skill(
            owner_id=owner_id,
            name=parsed.frontmatter.name,
            description=parsed.frontmatter.description,
            category=clean_category,
            visibility=visibility,
            enabled=enabled,
            current_version=1,
            status=1,
            is_deleted=0,
        )
        db.add(staged.artifact)
        db.add(skill)
        await db.flush()
        version = _build_skill_version(skill.id, 1, staged.artifact.id, parsed)
        db.add(version)
        audit(db, "skill.published", actor_id=owner_id, target_id=skill.id)
        await db.commit()
    except BaseException as exc:
        await db.rollback()
        await cleanup_staged_package_artifact(staged, settings=artifact_settings)
        if isinstance(exc, ArtifactValidationError):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="已存在同名 Skill，如需更新请上传新版本") from None
        raise
    await db.refresh(skill)
    await db.refresh(version)
    return skill, version, parsed.warnings


async def import_skill_zip_batch(
    db: AsyncSession,
    owner_id: int,
    files: Sequence[UploadFile],
    *,
    category: str | None = None,
    visibility: Visibility = Visibility.PRIVATE,
    enabled: bool = True,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """逐包独立原子导入多个 Skill ZIP（允许部分成功，失败项独立回滚并记录原因）。"""
    closed_count = 0
    try:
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
                    visibility=visibility,
                    enabled=enabled,
                    artifact_settings=artifact_settings,
                )
                items.append(serialize_skill_output(skill, version, readonly=False, warnings=warnings))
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
) -> dict[str, Any]:
    """上传新 ZIP 为已有 Skill 原子发布不可变新版本 v(N+1)。"""
    try:
        raw_zip = await file.read(MAX_PACKAGE_BYTES + 1)
    finally:
        await file.close()
    parsed = await _parse_and_validate_zip(raw_zip)

    staged: StagedPackageArtifact | None = None
    try:
        skill = await get_owned_skill(db, skill_id, owner_id, lock=True)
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
        db.add(staged.artifact)
        version = _build_skill_version(skill.id, next_version, staged.artifact.id, parsed)
        db.add(version)
        skill.description = parsed.frontmatter.description
        skill.current_version = next_version
        skill.version += 1
        audit(db, "skill.version_published", actor_id=owner_id, target_id=skill.id)
        await db.commit()
    except BaseException as exc:
        await db.rollback()
        await cleanup_staged_package_artifact(staged, settings=artifact_settings)
        if isinstance(exc, ArtifactValidationError):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="Skill 版本并发冲突，请刷新后重试") from None
        raise
    await db.refresh(skill)
    await db.refresh(version)
    return serialize_skill_output(skill, version, readonly=False, warnings=parsed.warnings)


async def update_skill_metadata(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    body: SkillUpdateIn,
    *,
    expected_version: int | None = None,
) -> dict[str, Any]:
    """更新 Skill 分组、可见性、启停状态或 O(1) 零 IO 回滚 current_version。"""
    skill = await get_owned_skill(db, skill_id, owner_id, lock=True)
    if expected_version is not None and skill.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Skill 版本已变化，请刷新后重试")
    fields_set = body.model_fields_set
    if "category" in fields_set:
        skill.category = body.category
    if "visibility" in fields_set:
        if body.visibility is None:
            raise CustomException(status_code=400, custom_code=10006, detail="可见性不能为空")
        skill.visibility = body.visibility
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
    audit(db, "skill.updated", actor_id=owner_id, target_id=skill.id)
    await db.commit()
    await db.refresh(skill)
    return serialize_skill_output(skill, version, readonly=False)


async def delete_owned_skill(
    db: AsyncSession,
    skill_id: int,
    actor_id: int,
    *,
    expected_version: int | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """逻辑删除 Skill，同时回收关联版本 ZIP 资源记录与底层存储，立即释放用户配额。"""
    item = await get_owned_skill(db, skill_id, actor_id, lock=True)
    if expected_version is not None and item.version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Skill 版本已变化，请刷新后重试")
    artifact_ids = list(
        (await db.scalars(select(SkillVersion.package_artifact_id).where(SkillVersion.skill_id == item.id))).all()
    )
    storage_keys = await revoke_immutable_package_artifacts(db, artifact_ids, actor_id)
    item.is_deleted = 1
    item.enabled = False
    item.version += 1
    item.name = f"_deleted_{item.id}"
    audit(db, "skill.deleted", actor_id=actor_id, target_id=item.id)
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
) -> tuple[str, bytes]:
    """O(1) 零解压、零重压缩直出不可变规范单根 ZIP。"""
    item, fixed = await _resolve_visible_version(db, skill_id, version_number, actor_id)
    try:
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
) -> tuple[bytes, dict[str, Any]]:
    """授权逻辑路径后从内容寻址缓存读取指定版本单文件字节与元数据。"""
    try:
        clean_path = normalize_package_path(path)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    item, fixed = await _resolve_visible_version(db, skill_id, version_number, actor_id)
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
) -> dict[str, Any]:
    conditions = [
        Skill.is_deleted == 0,
        Skill.current_version >= 1,
        or_(Skill.owner_id == actor_id, (Skill.visibility == Visibility.PUBLIC) & Skill.enabled.is_(True)),
    ]
    if category is not None and category.strip():
        conditions.append(Skill.category == category.strip())
    if visibility is not None:
        conditions.append(Skill.visibility == visibility)
    if enabled is not None:
        conditions.append(Skill.enabled.is_(enabled))
    tokens = _tokenize_query(query)
    if tokens:
        token_clauses = [
            or_(
                Skill.name.ilike(f"%{token}%"),
                Skill.description.ilike(f"%{token}%"),
                Skill.category.ilike(f"%{token}%"),
            )
            for token in tokens
        ]
        conditions.append(or_(*token_clauses))
    total = int(await db.scalar(select(func.count(Skill.id)).where(*conditions)) or 0)
    rows = list(
        (
            await db.scalars(
                select(Skill)
                .where(*conditions)
                .order_by(Skill.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    version_map: dict[tuple[int, int], SkillVersion] = {}
    if rows:
        version_pairs = [(item.id, item.current_version) for item in rows]
        versions = (
            await db.scalars(
                select(SkillVersion)
                .options(defer(SkillVersion.manifest))
                .where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(version_pairs))
            )
        ).all()
        version_map = {(v.skill_id, v.version): v for v in versions}
    return {
        "items": [
            serialize_skill_output(
                item,
                version_map.get((item.id, item.current_version)),
                readonly=item.owner_id != actor_id,
            )
            for item in rows
        ],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


async def get_skill_summary(db: AsyncSession, skill_id: int, actor_id: int) -> dict[str, Any]:
    item = await get_visible_skill(db, skill_id, actor_id)
    current = await get_skill_version(db, item.id, item.current_version)
    return serialize_skill_output(item, current, readonly=item.owner_id != actor_id)


async def list_skill_versions_page(
    db: AsyncSession,
    skill_id: int,
    actor_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    item = await get_visible_skill(db, skill_id, actor_id)
    conditions = [SkillVersion.skill_id == skill_id]
    if item.owner_id != actor_id:
        conditions.append(SkillVersion.version == item.current_version)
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
) -> dict[str, Any]:
    version_number = parse_skill_version_ref(version_ref)
    _item, fixed = await _resolve_visible_version(db, skill_id, version_number, actor_id)
    return serialize_version_output(fixed)
