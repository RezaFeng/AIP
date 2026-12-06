# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 10:33:31
# @Author  : yangyuexiong
# @File    : skills.py

"""Skill 目录查询、导出与删除接口。"""

from fastapi import APIRouter, Depends, Query
from fastapi.responses import Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.services.skills.access import (
    build_skill_export_zip,
    delete_owned_skill,
    get_skill_version,
    get_visible_skill,
    list_visible_skills,
    serialize_skill_output,
)
from app.services.skills.packages import pack_package_zip
from app.services.skills.service import TEMPLATE

router = APIRouter(prefix="/skills", tags=["skills"])


@router.get("", summary="列出可见 Skill")
async def list_skills(
    q: str | None = Query(default=None, max_length=120, description="按名称或简介检索"),
    limit: int | None = Query(default=None, ge=1, le=200, description="返回数量上限"),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    """公开 Skill 与本人 Skill 对所有用户可见，正文不在列表中返回。"""
    items = await list_visible_skills(db, actor.id, query=q, limit=limit)
    return api_response(data=[serialize_skill_output(item) for item in items], is_pop=False)


@router.get("/template", summary="下载标准 Skill 模板")
async def download_template(actor: Admin = Depends(get_current_admin)):
    """导出可自行编辑并再次导入的 ZIP 模板。"""
    del actor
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
    item = await get_visible_skill(db, skill_id, actor.id)
    version = await get_skill_version(db, item.id, item.current_version) if item.owner_id == actor.id else None
    return api_response(data=serialize_skill_output(item, version), datetime_format=False)


@router.get("/{skill_id}/export", summary="导出 Skill ZIP")
async def download_skill(skill_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """所有者或公开 Skill 的使用者可下载当前版本。"""
    filename, payload = await build_skill_export_zip(db, skill_id, None, actor.id)
    return Response(
        payload,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
        },
    )


@router.delete("/{skill_id}", summary="删除 Skill")
async def delete_skill(skill_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    """逻辑删除并立即禁止后续运行装载。"""
    await delete_owned_skill(db, skill_id, actor.id)
    return api_response(message="Skill 已删除")
