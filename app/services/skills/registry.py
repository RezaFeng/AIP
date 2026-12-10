# -*- coding: utf-8 -*-

"""Skill 不可变包仓库服务：导入发布、O(1) 版本回滚与导出、进程内单飞缓存与资源配额回收。"""

import asyncio
from collections.abc import Collection, Sequence
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import tempfile
from typing import Any
from uuid import uuid4
from weakref import WeakValueDictionary
import zipfile

from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import Visibility
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.skill import Skill, SkillVersion
from app.schemas.skill import SkillUpdateIn
from app.services.artifacts.private_blob_store import delete_blob, read_blob, store_blob, using_s3
from app.services.artifacts.store import ArtifactValidationError, artifact_root, enforce_owner_quota, scan_file, validate_file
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
        "allowed_tools": list(version.allowed_tools or ()),
        "frontmatter_meta": dict(version.frontmatter_meta or {}),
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
        "manifest": list(version.manifest or ()),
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


def _score_skill_match(skill: Skill, raw_query: str, tokens: Sequence[str], mounted_ids: Collection[int]) -> tuple[int, int]:
    name = (skill.name or "").lower()
    desc = (skill.description or "").lower()
    category = (skill.category or "").lower()
    score = 0
    if name == raw_query:
        score += 120
    elif name.startswith(raw_query):
        score += 70
    elif raw_query in name:
        score += 45
    matched_tokens = 0
    for token in tokens:
        hit = False
        if token in name:
            score += 30
            hit = True
        if category and token in category:
            score += 20
            hit = True
        if token in desc:
            score += 10
            hit = True
        if hit:
            matched_tokens += 1
    if tokens and matched_tokens == len(tokens):
        score += 40
    if skill.id in mounted_ids:
        score += 15
    return score, skill.id


async def search_visible_skills(
    db: AsyncSession,
    actor_id: int,
    *,
    query: str | None = None,
    limit: int | None = None,
    published_only: bool = False,
    mounted_ids: Collection[int] = (),
) -> list[Skill]:
    """多关键词分词检索可见 Skill，按名称/分组/简介相关度与挂载状态排序。"""
    conditions = [
        Skill.is_deleted == 0,
        Skill.current_version >= 1,
    ]
    if published_only:
        conditions.append(Skill.enabled.is_(True))
        conditions.append(or_(Skill.owner_id == actor_id, Skill.visibility == Visibility.PUBLIC))
    else:
        conditions.append(or_(Skill.owner_id == actor_id, (Skill.visibility == Visibility.PUBLIC) & Skill.enabled.is_(True)))

    tokens = _tokenize_query(query)
    statement = select(Skill).where(*conditions)
    if tokens:
        token_clauses = []
        for token in tokens:
            pattern = f"%{token}%"
            token_clauses.append(
                or_(
                    Skill.name.ilike(pattern),
                    Skill.description.ilike(pattern),
                    Skill.category.ilike(pattern),
                )
            )
        statement = statement.where(or_(*token_clauses))

    statement = statement.order_by(Skill.id.desc())
    if not tokens:
        if limit is not None:
            statement = statement.limit(limit)
        return list((await db.scalars(statement)).all())

    fetch_cap = max((limit or 50) * 4, 200)
    candidates = list((await db.scalars(statement.limit(fetch_cap))).all())
    raw_query = (query or "").strip().lower()
    ranked = sorted(
        candidates,
        key=lambda item: _score_skill_match(item, raw_query, tokens, mounted_ids),
        reverse=True,
    )
    return ranked[:limit] if limit is not None else ranked


async def _validate_package_entries(
    parsed: ParsedSkillPackage,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> list[dict[str, Any]]:
    """逐项校验包内二进制格式与可选恶意内容扫描，返回补全 MIME 的最终清单。"""
    active = artifact_settings if artifact_settings is not None else ArtifactStorageSettings()
    need_temp = active.require_malware_scan or any(not entry["is_text"] for entry in parsed.manifest)
    if not need_temp:
        return [dict(entry) for entry in parsed.manifest]

    updated_manifest: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="yp-skill-check-") as temp_dir:
        tmp_root = Path(temp_dir)
        for idx, entry in enumerate(parsed.manifest):
            item = dict(entry)
            raw = parsed.files[item["path"]]
            if not item["is_text"] or active.require_malware_scan:
                filename = PurePosixPath(item["path"]).name
                probe = tmp_root / f"{idx}_{filename}"
                probe.write_bytes(raw)
                if not item["is_text"]:
                    item["media_type"] = await asyncio.to_thread(validate_file, probe, filename)
                if active.require_malware_scan:
                    await scan_file(probe, settings=active)
            updated_manifest.append(item)
    return updated_manifest


async def _parse_and_validate_zip(
    raw_zip: bytes,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> tuple[ParsedSkillPackage, list[dict[str, Any]]]:
    try:
        parsed = await asyncio.to_thread(parse_skill_zip, raw_zip)
        final_manifest = await _validate_package_entries(parsed, artifact_settings=artifact_settings)
    except (ValueError, zipfile.BadZipFile, ArtifactValidationError) as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    return parsed, final_manifest


def _build_skill_version(
    skill_id: int,
    version_num: int,
    artifact_id: str,
    parsed: ParsedSkillPackage,
    final_manifest: list[dict[str, Any]],
) -> SkillVersion:
    return SkillVersion(
        skill_id=skill_id,
        version=version_num,
        description=parsed.frontmatter.description,
        content_hash=parsed.content_hash,
        package_artifact_id=artifact_id,
        manifest=final_manifest,
        allowed_tools=list(parsed.frontmatter.allowed_tools),
        has_scripts=parsed.has_scripts,
        frontmatter_meta=dict(parsed.frontmatter.extra_metadata),
        file_count=parsed.file_count,
        total_bytes=parsed.total_bytes,
        status=1,
        is_deleted=0,
    )


async def _store_canonical_bundle(
    db: AsyncSession,
    owner_id: int,
    skill_name: str,
    canonical_zip: bytes,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> tuple[Artifact, Path]:
    """将规范化不可变单根 ZIP 作为单一私有资源落盘/上传，并返回待提交实体。"""
    active = artifact_settings if artifact_settings is not None else ArtifactStorageSettings()
    with db.no_autoflush:
        await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=len(canonical_zip), settings=active)

    root = artifact_root(active)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    key = uuid4().hex
    target = root / key
    digest = hashlib.sha256(canonical_zip).hexdigest()
    artifact = Artifact(
        id=str(uuid4()),
        owner_id=owner_id,
        filename=f"{skill_name}.zip",
        media_type="application/zip",
        byte_size=len(canonical_zip),
        sha256=digest,
        storage_key=key,
        source=ArtifactOrigin.SKILL_RESOURCE,
        state=ArtifactState.READY,
        expires_at=None,
        status=1,
        is_deleted=0,
    )
    with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(canonical_zip)
    try:
        if using_s3(active):
            await store_blob(root, key, target, settings=active)
            target.unlink(missing_ok=True)
    except BaseException:
        target.unlink(missing_ok=True)
        try:
            await delete_blob(root, key, settings=active)
        except Exception:
            pass
        raise
    return artifact, target


async def _cleanup_bundle_blob(
    artifact: Artifact | None,
    target: Path | None,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    if target is not None:
        try:
            target.unlink(missing_ok=True)
        except OSError:
            pass
    if artifact is not None:
        try:
            await delete_blob(artifact_root(artifact_settings), artifact.storage_key, settings=artifact_settings)
        except Exception:
            pass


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
    parsed, final_manifest = await _parse_and_validate_zip(raw_zip, artifact_settings=artifact_settings)
    clean_category = category.strip() if isinstance(category, str) and category.strip() else None

    existing_id = await db.scalar(
        select(Skill.id).where(Skill.owner_id == owner_id, Skill.name == parsed.frontmatter.name, Skill.is_deleted == 0).limit(1)
    )
    if existing_id is not None:
        raise CustomException(status_code=409, custom_code=10005, detail="已存在同名 Skill，如需更新请上传新版本")

    artifact: Artifact | None = None
    target: Path | None = None
    try:
        artifact, target = await _store_canonical_bundle(
            db,
            owner_id,
            parsed.frontmatter.name,
            parsed.canonical_zip,
            artifact_settings=artifact_settings,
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
        db.add(artifact)
        db.add(skill)
        await db.flush()
        version = _build_skill_version(skill.id, 1, artifact.id, parsed, final_manifest)
        db.add(version)
        audit(db, "skill.published", actor_id=owner_id, target_id=skill.id)
        await db.commit()
    except BaseException as exc:
        await db.rollback()
        await _cleanup_bundle_blob(artifact, target, artifact_settings=artifact_settings)
        if isinstance(exc, ArtifactValidationError):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="已存在同名 Skill，如需更新请上传新版本") from None
        raise
    await db.refresh(skill)
    await db.refresh(version)
    return skill, version, parsed.warnings


async def publish_skill_version(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    raw_zip: bytes,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> tuple[Skill, SkillVersion, tuple[str, ...]]:
    """上传新 ZIP 为已有 Skill 原子发布不可变新版本 v(N+1)。"""
    parsed, final_manifest = await _parse_and_validate_zip(raw_zip, artifact_settings=artifact_settings)

    artifact: Artifact | None = None
    target: Path | None = None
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

        artifact, target = await _store_canonical_bundle(
            db,
            owner_id,
            skill.name,
            parsed.canonical_zip,
            artifact_settings=artifact_settings,
        )
        db.add(artifact)
        version = _build_skill_version(skill.id, next_version, artifact.id, parsed, final_manifest)
        db.add(version)
        skill.description = parsed.frontmatter.description
        skill.current_version = next_version
        skill.version = (skill.version or 1) + 1
        audit(db, "skill.version_published", actor_id=owner_id, target_id=skill.id)
        await db.commit()
    except BaseException as exc:
        await db.rollback()
        await _cleanup_bundle_blob(artifact, target, artifact_settings=artifact_settings)
        if isinstance(exc, ArtifactValidationError):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="Skill 版本并发冲突，请刷新后重试") from None
        raise
    await db.refresh(skill)
    await db.refresh(version)
    return skill, version, parsed.warnings


async def update_skill_metadata(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    body: SkillUpdateIn,
    *,
    expected_version: int | None = None,
) -> tuple[Skill, SkillVersion]:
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

    skill.version = (skill.version or 1) + 1
    audit(db, "skill.updated", actor_id=owner_id, target_id=skill.id)
    await db.commit()
    await db.refresh(skill)
    return skill, version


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
    storage_keys: list[str] = []
    if artifact_ids:
        storage_keys = list(
            (
                await db.scalars(
                    select(Artifact.storage_key).where(
                        Artifact.id.in_(artifact_ids),
                        Artifact.owner_id == actor_id,
                        Artifact.source == ArtifactOrigin.SKILL_RESOURCE,
                    )
                )
            ).all()
        )
        await db.execute(
            update(Artifact)
            .where(
                Artifact.id.in_(artifact_ids),
                Artifact.owner_id == actor_id,
                Artifact.source == ArtifactOrigin.SKILL_RESOURCE,
            )
            .values(state=ArtifactState.DELETED, is_deleted=1)
        )
    item.is_deleted = 1
    item.enabled = False
    item.version = (item.version or 1) + 1
    item.name = f"_deleted_{item.id}"
    audit(db, "skill.deleted", actor_id=actor_id, target_id=item.id)
    await db.commit()

    if storage_keys:
        root = artifact_root(artifact_settings)
        for key in storage_keys:
            try:
                await delete_blob(root, key, settings=artifact_settings)
            except Exception:
                pass


async def read_version_zip_bytes(
    db: AsyncSession,
    owner_id: int,
    version: SkillVersion,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> bytes:
    """读取并校验不可变版本的规范化单根 ZIP 原始字节。"""
    item = await db.get(Artifact, version.package_artifact_id)
    if (
        item is None
        or item.owner_id != owner_id
        or item.source != ArtifactOrigin.SKILL_RESOURCE
        or item.state != ArtifactState.READY
        or item.is_deleted != 0
        or item.status != 1
    ):
        raise ValueError("Skill 包资源不可用或已失效")
    try:
        data = await read_blob(
            artifact_root(artifact_settings),
            item.storage_key,
            max_bytes=MAX_PACKAGE_BYTES,
            settings=artifact_settings,
        )
    except (OSError, BotoCoreError, ClientError):
        raise ValueError("Skill 包正文暂不可读，请稍后重试") from None
    if len(data) != item.byte_size or hashlib.sha256(data).hexdigest() != item.sha256:
        raise ValueError("Skill 包完整性校验失败")
    return data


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
        canonical_zip = await read_version_zip_bytes(db, owner_id, version, artifact_settings=artifact_settings)
        return await asyncio.to_thread(
            materialize_package_cache,
            version.content_hash,
            canonical_zip,
            storage_dir=sandbox_storage_dir,
        )


async def load_skill_detail(db: AsyncSession, skill_id: int, actor_id: int) -> dict[str, Any]:
    """加载 Skill 详情、文件清单与版本历史（非所有者仅可见当前公开启用版本）。"""
    item = await get_visible_skill(db, skill_id, actor_id)
    versions = list(
        (await db.scalars(select(SkillVersion).where(SkillVersion.skill_id == skill_id).order_by(SkillVersion.version.desc()))).all()
    )
    readonly = item.owner_id != actor_id
    if readonly:
        versions = [v for v in versions if v.version == item.current_version]
    current = next((v for v in versions if v.version == item.current_version), None)
    return {
        "skill": serialize_skill_output(item, current),
        "versions": [serialize_version_output(v) for v in versions],
        "readonly": readonly,
    }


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
        payload = await read_version_zip_bytes(db, item.owner_id, fixed, artifact_settings=artifact_settings)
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
    entry = next((row for row in (fixed.manifest or ()) if isinstance(row, dict) and row.get("path") == clean_path), None)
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
        skill_ids = [item.id for item in rows]
        versions = (
            await db.scalars(select(SkillVersion).where(SkillVersion.skill_id.in_(skill_ids)))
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


async def get_skill_summary(db: AsyncSession, skill_id: int, actor_id: int) -> tuple[Skill, dict[str, Any]]:
    item = await get_visible_skill(db, skill_id, actor_id)
    current = await get_skill_version(db, item.id, item.current_version)
    return item, serialize_skill_output(item, current, readonly=item.owner_id != actor_id)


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
