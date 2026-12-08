# -*- coding: utf-8 -*-
# @Time    : 2026-11-06 11:08:28
# @Author  : yangyuexiong
# @File    : skill_packages.py

"""Skill 文件工作区、草稿校验发布、整包往返和包内脚本试运行路由。"""

import asyncio
import json
from pathlib import PurePosixPath
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Query, UploadFile
from fastapi.responses import Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.skill_package import SkillDraftRevisionIn, SkillDraftStartIn, SkillDraftUpdateIn, SkillPackageCreateIn, SkillScriptTestIn
from app.services.artifacts.preview import PREVIEW_MEDIA_TYPES, build_artifact_preview
from app.services.skills.access import (
    build_skill_export_zip,
    load_skill_workspace,
    read_skill_file_payload,
    serialize_draft_output,
    serialize_skill_output,
)
from app.services.skills.packages import MAX_PACKAGE_BYTES, MAX_RESOURCE_BYTES
from app.services.tools.sandbox_sessions import resolve_default_sandbox_provider
from app.services.skills.publish import (
    create_skill_package,
    import_skill_package,
    prepare_draft_script,
    publish_skill_draft,
    replace_draft_package,
    save_skill_draft,
    start_skill_draft,
    test_draft_script,
    upload_draft_files,
    validate_skill_draft,
)

router = APIRouter(prefix="/skills", tags=["skill-packages"])


@router.post("/packages", summary="创建尚未发布的 Skill 文件工作区")
async def create_package(body: SkillPackageCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """使用标准入口文件创建草稿，发布前不能关联 Agent。"""
    item = await create_skill_package(db, actor.id, body.name, body.description)
    return api_response(http_code=201, code=201, data=serialize_skill_output(item), datetime_format=False)


@router.post("/packages/import", summary="将含二进制资源的完整 ZIP 导入新 Skill 草稿")
async def import_package(
    file: UploadFile = File(description="最多 32 MiB 的单个 Skill ZIP"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """导入包含一个根目录的标准包；同名对象明确冲突，不覆盖已有草稿。"""
    try:
        raw = await file.read(MAX_PACKAGE_BYTES + 1)
    finally:
        await file.close()
    item = await import_skill_package(db, actor.id, raw)
    return api_response(http_code=201, code=201, data=serialize_skill_output(item), datetime_format=False)


@router.get("/{skill_id}/workspace", summary="读取 Skill 文件工作区及发布版本目录")
async def workspace(skill_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """所有者可读取草稿与历史；其他用户只能查看公开启用的当前包。"""
    return api_response(data=await load_skill_workspace(db, skill_id, actor.id), datetime_format=False)


@router.post("/{skill_id}/draft", summary="从已发布版本创建或恢复 Skill 草稿")
async def start_draft(skill_id: int, body: SkillDraftStartIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """普通打开复用草稿；显式恢复历史必须携带当前草稿修订号。"""
    draft = await start_skill_draft(db, skill_id, actor.id, from_version=body.from_version, expected_revision=body.expected_revision)
    return api_response(data=serialize_draft_output(draft), datetime_format=False)


@router.put("/{skill_id}/draft", summary="保存 Skill 文本设置、重命名或删除草稿文件")
async def save_draft(skill_id: int, body: SkillDraftUpdateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """只修改工作区，以修订号保护整批编辑，不改变已发布版本。"""
    draft = await save_skill_draft(db, skill_id, actor.id, body)
    return api_response(data=serialize_draft_output(draft), datetime_format=False)


@router.post("/{skill_id}/draft/files", summary="批量上传 Skill 草稿文件或目录资源")
async def upload_files(
    skill_id: int,
    expected_revision: int = Form(ge=1, description="预期草稿修订号"),
    paths: str = Form(default="[]", description="按上传顺序提供的逻辑路径 JSON 数组，空时使用文件名"),
    files: list[UploadFile] = File(description="同批文件，总请求最多 33 MiB"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """先限制实际文件读取，再一次性替换草稿并保留失败前的完整内容。"""
    try:
        try:
            names = json.loads(paths) or [file.filename for file in files]
        except ValueError as exc:
            raise CustomException(status_code=400, custom_code=10006, detail="逻辑路径 JSON 格式无效") from exc
        payloads = [await file.read(MAX_RESOURCE_BYTES + 1) for file in files]
    finally:
        for file in files:
            await file.close()
    draft = await upload_draft_files(db, skill_id, actor.id, expected_revision, names, payloads)
    return api_response(data=serialize_draft_output(draft), datetime_format=False)


@router.post("/{skill_id}/draft/import", summary="将完整 Skill ZIP 原子替换到现有草稿")
async def replace_package(
    skill_id: int,
    expected_revision: int = Form(ge=1, description="预期草稿修订号"),
    file: UploadFile = File(description="完整 Skill ZIP"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """先校验单根 ZIP 再替换草稿，已发布内容不受影响。"""
    try:
        raw = await file.read(MAX_PACKAGE_BYTES + 1)
    finally:
        await file.close()
    draft = await replace_draft_package(db, skill_id, actor.id, expected_revision, raw)
    return api_response(data=serialize_draft_output(draft), datetime_format=False)


@router.get("/{skill_id}/files", summary="预览或下载指定草稿或发布版本的逻辑文件")
async def get_file(
    skill_id: int,
    path: str = Query(max_length=255, description="包内逻辑路径"),
    version: int | None = Query(default=None, ge=1, description="发布版本；不填读取所有者草稿"),
    download: bool = Query(default=False, description="是否使用附件下载方式"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """授权逻辑路径后读取固定正文，不暴露本地目录或对象存储键。"""
    raw, entry = await read_skill_file_payload(db, skill_id, path, version, actor.id)
    disposition = "attachment" if download or not entry.get("is_text") else "inline"
    headers = {
        "X-Content-Type-Options": "nosniff",
        "Cache-Control": "no-store",
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(PurePosixPath(path).name)}",
    }
    return Response(raw, media_type="text/plain" if entry.get("is_text") else entry["media_type"], headers=headers)


@router.post("/{skill_id}/draft/validate", summary="校验完整 Skill 草稿并定位发布阻断")
async def check_draft(skill_id: int, body: SkillDraftRevisionIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """校验结构、资源引用、模板及脚本验证状态，不修改已发布内容。"""
    report = await validate_skill_draft(db, skill_id, actor.id, body.expected_revision)
    return api_response(data=report, datetime_format=False)


@router.post("/{skill_id}/draft/publish", summary="原子发布经过校验的完整 Skill 文件包")
async def publish_draft(skill_id: int, body: SkillDraftRevisionIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """固定正文、模板和脚本绑定；同时检查草稿修订号与当前发布版本。"""
    item = await publish_skill_draft(db, skill_id, actor.id, body.expected_revision)
    return api_response(http_code=201, code=201, data=serialize_skill_output(item), datetime_format=False)


@router.get("/{skill_id}/versions/{version}/export", summary="导出包含二进制资源的完整 Skill 发布版本")
async def export_package(skill_id: int, version: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """按固定清单输出单根 ZIP，不包含凭据或服务器执行缓存。"""
    filename, payload = await build_skill_export_zip(db, skill_id, version, actor.id)
    return Response(
        payload,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
        },
    )


@router.post("/{skill_id}/draft/scripts/prepare", summary="准备当前 Skill 草稿脚本的固定依赖环境")
async def prepare_script(skill_id: int, body: SkillScriptTestIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """把包内脚本接入已有 worker 依赖准备队列，不执行用户代码。"""
    data = await prepare_draft_script(db, skill_id, actor.id, body.expected_revision, body.path)
    return api_response(data=data, datetime_format=False)


@router.post("/{skill_id}/draft/scripts/test", summary="在隔离沙箱中试运行当前 Skill 草稿脚本")
async def test_script(skill_id: int, body: SkillScriptTestIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    config = get_config()
    app_settings = config.to_app_settings()
    provider = resolve_default_sandbox_provider(app_settings)
    try:
        data = await test_draft_script(
            db,
            skill_id,
            actor.id,
            body.expected_revision,
            body.path,
            body.arguments,
            settings=app_settings.script_sandbox,
            run_settings=app_settings.run,
            artifact_settings=app_settings.artifact,
            sandbox_provider=provider,
        )
    finally:
        await provider.aclose()
    return api_response(data=data, datetime_format=False)


@router.get("/{skill_id}/files/preview", summary="预览 Skill 草稿或发布版本的文档资源")
async def preview_file(
    skill_id: int,
    path: str = Query(max_length=255, description="包内逻辑文件路径"),
    version: int | None = Query(default=None, ge=1, description="发布版本，不填读取本人草稿"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """复用同一文件授权和完整性检查，以隔离内容预览呈现模板和参考文档。"""
    raw, entry = await read_skill_file_payload(db, skill_id, path, version, actor.id)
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
