# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 10:33:31
# @Author  : yangyuexiong
# @File    : skills.py

"""Skill 创建、版本编辑、导入导出和访问控制接口。"""

from fastapi import APIRouter, Depends
from fastapi.responses import Response
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import Visibility
from app.core.custom_exception import CustomException
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.admin import Admin
from app.models.skill import Skill, SkillVersion
from app.services.identity import audit
from app.services.skill_packages import export_version_zip, pack_package_zip
from app.services.skills import TEMPLATE

router = APIRouter(prefix="/skills", tags=["skills"])


def _output(skill: Skill, version: SkillVersion | None = None) -> dict:
    """仅向所有者返回正文，公开列表只展示元数据。"""
    result = {
        "id": skill.id,
        "owner_id": skill.owner_id,
        "name": skill.name,
        "description": skill.description,
        "category": skill.category,
        "visibility": skill.visibility,
        "enabled": skill.enabled,
        "current_version": skill.current_version,
    }
    if version is not None:
        result.update(files=version.files, manifest=version.manifest, content_hash=version.content_hash)
        from app.services.skill_reports import template_key

        templates = [
            {
                **entry,
                "template_key": entry.get("template_key") or template_key(entry["filename"]),
            }
            for entry in version.manifest
            if entry.get("report_template") is True
        ]
        result["report_templates"] = templates
        result["report_template"] = templates[0] if len(templates) == 1 else None
    return result


async def _owned(db: AsyncSession, skill_id: int, owner_id: int, lock: bool = False) -> Skill:
    """按所有者查找仍存在的 Skill。"""
    statement = select(Skill).where(Skill.id == skill_id, Skill.owner_id == owner_id, Skill.is_deleted == 0)
    item = await db.scalar(statement.with_for_update() if lock else statement)
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return item


async def _version(db: AsyncSession, skill: Skill) -> SkillVersion:
    """读取当前完整包版本。"""
    return await db.scalar(select(SkillVersion).where(SkillVersion.skill_id == skill.id, SkillVersion.version == skill.current_version))


@router.get("", summary="列出可见 Skill")
async def list_skills(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """公开 Skill 与本人 Skill 对所有用户可见，正文不在列表中返回。"""
    items = (
        await db.scalars(
            select(Skill)
            .where(Skill.is_deleted == 0, or_(Skill.owner_id == actor.id, (Skill.visibility == Visibility.PUBLIC) & Skill.enabled.is_(True)))
            .order_by(Skill.id.desc()),
        )
    ).all()
    return api_response(data=[_output(item) for item in items], is_pop=False)


@router.get("/template", summary="下载标准 Skill 模板")
async def download_template(actor: Admin = Depends(get_current_admin)):
    """导出可自行编辑并再次导入的 ZIP 模板。"""
    return Response(
        pack_package_zip(
            {
                "SKILL.md": TEMPLATE + "\n参考资料见 [设计说明](references/architecture.md)。产物与脚本执行约定见 README.md。\n",
                "references/architecture.md": "# 参考资料\n\n在此记录任务需要读取的规范、材料或接口说明。\n",
                "scripts/validate.py": 'import json, sys\nprint(json.dumps({"valid": bool(json.load(sys.stdin))}))\n',
                "assets/templates/README.md": "# 产物模板\n\n上传 DOCX 后，在 y-point.yaml 中关联此路径与 assets/schemas 中的字段契约。\n",
                "assets/schemas/report.schema.json": '{"type":"object","properties":{"title":{"type":"string"}},"required":["title"]}',
                "assets/examples/report.json": '{"title":"示例报告"}',
                "y-point.yaml": "templates: {}\nscripts: {}\nrequired_tools: []\n",
                "README.md": "# Skill 使用说明\n\n先编写 SKILL.md，再添加资料、模板和字段契约。脚本声明后必须试运行再发布。\n",
            },
        ),
        media_type="application/zip",
        headers={
            "Content-Disposition": 'attachment; filename="skill-template.zip"',
        },
    )


@router.get("/{skill_id}", summary="查询 Skill 详情")
async def get_skill(skill_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """所有者可编辑正文；其他用户仅可读取公开元数据。"""
    item = await db.get(Skill, skill_id)
    if item is None or item.is_deleted != 0 or (item.owner_id != actor.id and (item.visibility != Visibility.PUBLIC or not item.enabled)):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return api_response(data=_output(item, await _version(db, item) if item.owner_id == actor.id else None), datetime_format=False)


@router.get("/{skill_id}/export", summary="导出 Skill ZIP")
async def download_skill(skill_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """所有者或公开 Skill 的使用者可下载当前版本。"""
    item = await db.get(Skill, skill_id)
    if item is None or item.is_deleted != 0 or (item.owner_id != actor.id and (item.visibility != Visibility.PUBLIC or not item.enabled)):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    version = await _version(db, item)
    if version is None:
        raise CustomException(status_code=409, custom_code=10005, detail="请先在工作区发布 Skill")
    try:
        payload = await export_version_zip(db, item.owner_id, item.name, version)
    except ValueError as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    return Response(
        payload,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{item.name}.zip"',
        },
    )


@router.delete("/{skill_id}", summary="删除 Skill")
async def delete_skill(skill_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """逻辑删除并立即禁止后续运行装载。"""
    item = await _owned(db, skill_id, actor.id, lock=True)
    item.is_deleted = 1
    item.enabled = False
    item.name = f"_deleted_{item.id}"
    audit(db, "skill.deleted", actor_id=actor.id, target_id=item.id)
    await db.commit()
    return api_response(message="Skill 已删除")
