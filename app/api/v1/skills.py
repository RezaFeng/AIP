# -*- coding: utf-8 -*-

"""Skill 不可变包仓库统一薄路由：导入发布、版本更新、元数据治理、只读浏览与 ZIP 导出。"""

import asyncio
from pathlib import PurePosixPath
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Query, UploadFile
from fastapi.responses import Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.skill import SkillUpdateIn
from app.services.artifacts.preview import PREVIEW_MEDIA_TYPES, build_artifact_preview
from app.services.skills.package import MAX_PACKAGE_BYTES, build_starter_template_zip
from app.services.skills.registry import (
    build_skill_export_zip,
    delete_owned_skill,
    import_skill_zip,
    load_skill_detail,
    publish_skill_version,
    read_skill_file_payload,
    search_visible_skills,
    serialize_skill_output,
    update_skill_metadata,
)

router = APIRouter(prefix="/skills", tags=["skills"])


@router.get("", summary="列出可见 Skill")
async def list_skills(
    q: str | None = Query(default=None, max_length=120, description="按名称、分组或简介分词检索"),
    limit: int | None = Query(default=None, ge=1, le=200, description="返回数量上限"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """公开 Skill 与本人 Skill 对当前用户可见，列表仅返回轻量元数据。"""
    items = await search_visible_skills(db, actor.id, query=q, limit=limit)
    return api_response(data=[serialize_skill_output(item) for item in items], is_pop=False)


@router.get("/template", summary="下载标准 Skill 模板")
async def download_template(actor: Admin = Depends(get_current_admin)):
    """导出符合开放 Agent Skills 标准的 ZIP 入门模板。"""
    del actor
    return Response(
        build_starter_template_zip(),
        media_type="application/zip",
        headers={"Content-Disposition": 'attachment; filename="skill-template.zip"'},
    )


def _parse_form_bool(raw: str | None, *, default: bool = True) -> bool:
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise CustomException(status_code=400, custom_code=10006, detail="enabled 字段必须为布尔值（true/false）")


@router.post("/import", summary="导入标准 Skill ZIP 并直接发布 v1")
async def import_skill(
    file: UploadFile = File(description="最多 32 MiB 的标准 Skill ZIP（须含 SKILL.md）"),
    category: str | None = Form(default=None, max_length=64, description="可选分组名称"),
    visibility: Visibility = Form(default=Visibility.PRIVATE, description="初始可见性（private 或 public）"),
    enabled: str | None = Form(default=None, description="发布后是否立即启用（true/false，默认 true）"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """一次性校验并原子发布不可变 Skill v1，无草稿中间态。"""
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
    payload = serialize_skill_output(skill, version)
    payload["warnings"] = list(warnings)
    return api_response(http_code=201, code=201, data=payload, datetime_format=False)


@router.get("/{skill_id}", summary="查询 Skill 详情、文件清单与版本历史")
async def get_skill(
    skill_id: int,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """所有者可浏览全部历史版本，其他用户仅可见公开启用的当前版本。"""
    return api_response(data=await load_skill_detail(db, skill_id, actor.id), datetime_format=False)


@router.patch("/{skill_id}", summary="更新 Skill 元数据或回滚当前生效版本")
async def update_skill(
    skill_id: int,
    body: SkillUpdateIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """调整分组、可见性、启停状态，或 O(1) 切换 current_version 到任意历史不可变版本。"""
    app_settings = get_config().to_app_settings()
    skill, version = await update_skill_metadata(
        db,
        skill_id,
        actor.id,
        body,
        artifact_settings=app_settings.artifact,
        sandbox_storage_dir=app_settings.script_sandbox.storage_dir,
    )
    return api_response(data=serialize_skill_output(skill, version), datetime_format=False)


@router.post("/{skill_id}/versions", summary="上传新 ZIP 发布 Skill 新版本")
async def upload_skill_version(
    skill_id: int,
    file: UploadFile = File(description="最多 32 MiB 的新版 Skill ZIP（须与当前 Skill 同名）"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """校验并原子发布不可变新版本 v(N+1)，已有 Agent 绑定的历史版本不受影响。"""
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
    payload = serialize_skill_output(skill, version)
    payload["warnings"] = list(warnings)
    return api_response(http_code=201, code=201, data=payload, datetime_format=False)


@router.get("/{skill_id}/export", summary="导出当前或指定版本的完整 Skill ZIP")
async def download_skill(
    skill_id: int,
    version: int | None = Query(default=None, ge=1, description="指定导出版本号，缺省导出当前版本"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """O(1) 单包导出可移植单根 ZIP。"""
    app_settings = get_config().to_app_settings()
    filename, payload = await build_skill_export_zip(
        db,
        skill_id,
        version,
        actor.id,
        artifact_settings=app_settings.artifact,
    )
    return Response(
        payload,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/{skill_id}/files", summary="只读查看或下载指定版本包内文件")
async def get_skill_file(
    skill_id: int,
    path: str = Query(max_length=255, description="包内相对逻辑路径"),
    version: int | None = Query(default=None, ge=1, description="指定发布版本，缺省读取当前生效版本"),
    download: bool = Query(default=False, description="是否以附件下载方式返回"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """复核权限与完整性后返回固定版本单文件正文。"""
    app_settings = get_config().to_app_settings()
    raw, entry = await read_skill_file_payload(
        db,
        skill_id,
        path,
        version,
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


@router.get("/{skill_id}/files/preview", summary="预览指定版本包内的文档资源")
async def preview_skill_file(
    skill_id: int,
    path: str = Query(max_length=255, description="包内相对逻辑路径"),
    version: int | None = Query(default=None, ge=1, description="指定发布版本，缺省读取当前生效版本"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """隔离预览包内 PDF、Office 文档等只读资产。"""
    app_settings = get_config().to_app_settings()
    raw, entry = await read_skill_file_payload(
        db,
        skill_id,
        path,
        version,
        actor.id,
        artifact_settings=app_settings.artifact,
        sandbox_storage_dir=app_settings.script_sandbox.storage_dir,
    )
    media_type = "text/plain" if entry.get("is_text") else entry["media_type"]
    if media_type not in PREVIEW_MEDIA_TYPES:
        raise CustomException(status_code=415, custom_code=10006, detail="该资源暂不支持内容预览，请下载原件查看")
    try:
        preview = await asyncio.to_thread(build_artifact_preview, "skill-resource", PurePosixPath(path).name, media_type, raw)
    except Exception:
        raise CustomException(status_code=422, custom_code=10006, detail="资源无法预览，请下载原件查看") from None
    result = api_response(data=preview.model_dump(mode="json"), is_pop=False)
    result.headers["Cache-Control"] = "no-store"
    result.headers["X-Content-Type-Options"] = "nosniff"
    return result


@router.delete("/{skill_id}", summary="删除 Skill")
async def delete_skill(
    skill_id: int,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """逻辑删除并立即禁止后续装载与动态加载。"""
    await delete_owned_skill(db, skill_id, actor.id)
    return api_response(message="Skill 已删除")
