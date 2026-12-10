# -*- coding: utf-8 -*-
"""Skill 不可变包仓库、版本子资源与包内只读浏览路由（v2）。"""

import asyncio
from pathlib import PurePosixPath
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Query, Response, UploadFile
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.artifact import ArtifactPreviewOut, ArtifactPreviewSheet
from app.schemas.skill import SkillOut, SkillPageOut, SkillUpdateIn, SkillVersionDetailOut, SkillVersionPageOut
from app.services.artifacts.codecs import PREVIEW_MEDIA_TYPES, build_artifact_preview
from app.services.skills.package import MAX_PACKAGE_BYTES, build_starter_template_zip
from app.services.skills.registry import (
    build_skill_export_zip,
    delete_owned_skill,
    get_skill_summary,
    get_skill_version_detail,
    import_skill_zip,
    list_skill_versions_page,
    list_visible_skills_page,
    parse_skill_version_ref,
    publish_skill_version,
    read_skill_file_payload,
    serialize_skill_output,
    update_skill_metadata,
)

router = APIRouter(prefix="/skills", tags=["skills"])


def _parse_form_bool(raw: str | None, *, default: bool = True) -> bool:
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise CustomException(status_code=400, custom_code=10006, detail="enabled 字段必须为布尔值（true/false）")


@router.get("", response_model=SkillPageOut, summary="分页查询可见 Skill")
async def list_skills_route(
    q: str | None = Query(default=None, max_length=120, description="按名称、分组或简介分词检索"),
    category: str | None = Query(default=None, max_length=64, description="按分组筛选"),
    visibility: Visibility | None = Query(default=None, description="按可见性筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillPageOut:
    raw = await list_visible_skills_page(
        db,
        actor.id,
        query=q,
        category=category,
        visibility=visibility,
        enabled=enabled,
        page=page,
        page_size=page_size,
    )
    return SkillPageOut.model_validate(raw)


@router.get("/template", response_class=Response, summary="下载标准 Skill 入门模板 ZIP")
async def download_template_route(_: Admin = Depends(get_current_user)) -> Response:
    return Response(
        build_starter_template_zip(),
        media_type="application/zip",
        headers={"Content-Disposition": 'attachment; filename="skill-template.zip"'},
    )


@router.post("", response_model=SkillOut, status_code=201, summary="导入标准 Skill ZIP 并发布 v1")
async def import_skill_route(
    response: Response,
    file: UploadFile = File(description="最多 32 MiB 的标准 Skill ZIP（须含 SKILL.md）"),
    category: str | None = Form(default=None, max_length=64, description="可选分组名称"),
    visibility: Visibility = Form(default=Visibility.PRIVATE, description="初始可见性（private 或 public）"),
    enabled: str | None = Form(default=None, description="发布后是否立即启用（true/false，默认 true）"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillOut:
    enabled_flag = _parse_form_bool(enabled, default=True)
    try:
        raw = await file.read(MAX_PACKAGE_BYTES + 1)
    finally:
        await file.close()
    app_settings = get_config().to_app_settings()
    skill, version, warnings = await import_skill_zip(
        db,
        actor.id,
        raw,
        category=category,
        visibility=visibility,
        enabled=enabled_flag,
        artifact_settings=app_settings.artifact,
    )
    out = SkillOut.model_validate(serialize_skill_output(skill, version, readonly=False, warnings=warnings))
    set_etag(response, out.version)
    return out


@router.get("/{skill_id}", response_model=SkillOut, summary="查看 Skill 元数据与当前版本摘要")
async def get_skill_route(
    skill_id: int,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillOut:
    _skill, raw = await get_skill_summary(db, skill_id, actor.id)
    out = SkillOut.model_validate(raw)
    set_etag(response, out.version)
    return out


@router.post("/{skill_id}/update", response_model=SkillOut, summary="更新 Skill 元数据或回滚当前生效版本")
async def update_skill_route(
    skill_id: int,
    body: SkillUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillOut:
    skill, version = await update_skill_metadata(db, skill_id, actor.id, body, expected_version=expected_version)
    out = SkillOut.model_validate(serialize_skill_output(skill, version, readonly=False))
    set_etag(response, out.version)
    return out


@router.post("/{skill_id}/delete", status_code=204, response_class=Response, summary="删除 Skill 并回收存储配额")
async def delete_skill_route(
    skill_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_owned_skill(
        db,
        skill_id,
        actor.id,
        expected_version=expected_version,
        artifact_settings=get_config().to_artifact_settings(),
    )
    return Response(status_code=204)


@router.get("/{skill_id}/versions", response_model=SkillVersionPageOut, summary="分页查询 Skill 不可变版本历史")
async def list_skill_versions_route(
    skill_id: int,
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillVersionPageOut:
    raw = await list_skill_versions_page(db, skill_id, actor.id, page=page, page_size=page_size)
    return SkillVersionPageOut.model_validate(raw)


@router.post("/{skill_id}/versions", response_model=SkillOut, status_code=201, summary="上传新 ZIP 发布 Skill 新版本")
async def publish_skill_version_route(
    skill_id: int,
    response: Response,
    file: UploadFile = File(description="最多 32 MiB 的新版 Skill ZIP（须与当前 Skill 同名）"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillOut:
    try:
        raw = await file.read(MAX_PACKAGE_BYTES + 1)
    finally:
        await file.close()
    app_settings = get_config().to_app_settings()
    skill, version, warnings = await publish_skill_version(
        db,
        skill_id,
        actor.id,
        raw,
        artifact_settings=app_settings.artifact,
    )
    out = SkillOut.model_validate(serialize_skill_output(skill, version, readonly=False, warnings=warnings))
    set_etag(response, out.version)
    return out


@router.get("/{skill_id}/versions/{version}", response_model=SkillVersionDetailOut, summary="查看指定版本详情与完整文件清单")
async def get_skill_version_route(
    skill_id: int,
    version: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> SkillVersionDetailOut:
    raw = await get_skill_version_detail(db, skill_id, version, actor.id)
    return SkillVersionDetailOut.model_validate(raw)


@router.get("/{skill_id}/versions/{version}/archive", response_class=Response, summary="导出指定版本的不可变单根 ZIP")
async def export_skill_version_archive_route(
    skill_id: int,
    version: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    version_number = parse_skill_version_ref(version)
    filename, payload = await build_skill_export_zip(
        db,
        skill_id,
        version_number,
        actor.id,
        artifact_settings=get_config().to_artifact_settings(),
    )
    return Response(
        payload,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/{skill_id}/versions/{version}/files", response_class=Response, summary="只读查看或下载指定版本包内单文件")
async def get_skill_version_file_route(
    skill_id: int,
    version: str,
    path: str = Query(max_length=255, description="包内相对逻辑路径"),
    download: bool = Query(default=False, description="是否以附件下载方式返回"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    version_number = parse_skill_version_ref(version)
    app_settings = get_config().to_app_settings()
    raw, entry = await read_skill_file_payload(
        db,
        skill_id,
        path,
        version_number,
        actor.id,
        artifact_settings=app_settings.artifact,
        sandbox_storage_dir=app_settings.script_sandbox.storage_dir,
    )
    disposition = "attachment" if download or not entry.get("is_text") else "inline"
    headers = {
        "X-Content-Type-Options": "nosniff",
        "Cache-Control": "no-store",
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(PurePosixPath(path).name)}",
    }
    return Response(raw, media_type="text/plain" if entry.get("is_text") else entry["media_type"], headers=headers)


@router.get("/{skill_id}/versions/{version}/files/preview", response_model=ArtifactPreviewOut, summary="隔离预览指定版本包内文档资源")
async def preview_skill_version_file_route(
    skill_id: int,
    version: str,
    response: Response,
    path: str = Query(max_length=255, description="包内相对逻辑路径"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactPreviewOut:
    version_number = parse_skill_version_ref(version)
    app_settings = get_config().to_app_settings()
    raw, entry = await read_skill_file_payload(
        db,
        skill_id,
        path,
        version_number,
        actor.id,
        artifact_settings=app_settings.artifact,
        sandbox_storage_dir=app_settings.script_sandbox.storage_dir,
    )
    media_type = "text/plain" if entry.get("is_text") else entry["media_type"]
    if media_type not in PREVIEW_MEDIA_TYPES:
        raise CustomException(status_code=415, custom_code=10006, detail="该资源暂不支持内容预览，请下载原件查看")
    try:
        doc = await asyncio.to_thread(build_artifact_preview, "skill-resource", PurePosixPath(path).name, media_type, raw)
    except Exception:
        raise CustomException(status_code=422, custom_code=10006, detail="资源无法预览，请下载原件查看") from None
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return ArtifactPreviewOut(
        artifact_id=doc.artifact_id,
        filename=doc.filename,
        media_type=doc.media_type,
        kind=doc.kind,
        content=doc.content,
        sheets=[ArtifactPreviewSheet(name=sheet.name, rows=sheet.rows) for sheet in doc.sheets],
        truncated=doc.truncated,
        notice=doc.notice,
    )
