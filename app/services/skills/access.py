# -*- coding: utf-8 -*-
"""Skill 可见性校验、工作区只读查询、文件读取与导出服务。"""

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.models.skill import Skill, SkillVersion
from app.models.skill import SkillDraft
from app.services.agents.identity import audit
from app.services.skills.packages import export_version_zip, package_digest, read_resource
from app.services.skills.reports import template_key
from app.services.skills.service import package_path, selected_skills


def serialize_skill_output(skill: Skill, version: SkillVersion | None = None) -> dict:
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


def serialize_draft_output(draft: SkillDraft) -> dict:
    """仅输出逻辑清单，隐藏私有文件存储键。"""
    return {
        "revision": draft.revision,
        "base_version": draft.base_version,
        "content_hash": package_digest(draft.files),
        "files": [dict(entry, path=path) for path, entry in sorted(draft.files.items())],
        "settings": draft.settings,
    }


async def get_owned_skill(db: AsyncSession, skill_id: int, owner_id: int, *, lock: bool = False) -> Skill:
    """按所有者查找仍存在的 Skill。"""
    statement = select(Skill).where(Skill.id == skill_id, Skill.owner_id == owner_id, Skill.is_deleted == 0)
    item = await db.scalar(statement.with_for_update() if lock else statement)
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return item


async def get_visible_skill(db: AsyncSession, skill_id: int, actor_id: int) -> Skill:
    """读取当前用户自有或已公开启用的 Skill。"""
    item = await db.get(Skill, skill_id)
    if item is None or item.is_deleted != 0 or (item.owner_id != actor_id and (item.visibility != Visibility.PUBLIC or not item.enabled)):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在")
    return item


async def get_skill_version(db: AsyncSession, skill_id: int, version_number: int) -> SkillVersion | None:
    """读取指定版本号的 SkillVersion。"""
    return await db.scalar(select(SkillVersion).where(SkillVersion.skill_id == skill_id, SkillVersion.version == version_number))


async def list_visible_skills(db: AsyncSession, actor_id: int, *, query: str | None = None, limit: int | None = None) -> list[Skill]:
    """列出当前用户可见的 Skill 元数据，支持按名称和简介检索。"""
    statement = select(Skill).where(
        Skill.is_deleted == 0,
        or_(Skill.owner_id == actor_id, (Skill.visibility == Visibility.PUBLIC) & Skill.enabled.is_(True)),
    )
    if query and query.strip():
        pattern = f"%{query.strip()}%"
        statement = statement.where(or_(Skill.name.ilike(pattern), Skill.description.ilike(pattern)))
    statement = statement.order_by(Skill.id.desc())
    if limit is not None:
        statement = statement.limit(limit)
    return list((await db.scalars(statement)).all())


async def delete_owned_skill(db: AsyncSession, skill_id: int, actor_id: int) -> None:
    """逻辑删除并立即禁止后续运行装载。"""
    item = await get_owned_skill(db, skill_id, actor_id, lock=True)
    item.is_deleted = 1
    item.enabled = False
    item.name = f"_deleted_{item.id}"
    audit(db, "skill.deleted", actor_id=actor_id, target_id=item.id)
    await db.commit()


async def build_skill_export_zip(db: AsyncSession, skill_id: int, version_number: int | None, actor_id: int) -> tuple[str, bytes]:
    """按固定文件包清单导出当前或指定版本 ZIP。"""
    owner = await db.scalar(select(Skill.owner_id).where(Skill.id == skill_id))
    item = await get_owned_skill(db, skill_id, actor_id) if owner == actor_id else (await selected_skills(db, [skill_id], actor_id))[0]
    target_version = item.current_version if version_number is None else version_number
    if version_number is None and target_version <= 0:
        raise CustomException(status_code=409, custom_code=10005, detail="请先在工作区发布 Skill")
    if item.owner_id != actor_id and target_version != item.current_version:
        raise CustomException(status_code=404, custom_code=10002, detail="版本不存在")
    fixed = await get_skill_version(db, skill_id, target_version)
    if fixed is None:
        detail = "请先在工作区发布 Skill" if version_number is None else "版本不存在"
        status_code = 409 if version_number is None else 404
        custom_code = 10005 if version_number is None else 10002
        raise CustomException(status_code=status_code, custom_code=custom_code, detail=detail)
    try:
        payload = await export_version_zip(db, item.owner_id, item.name, fixed)
    except ValueError as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    filename = f"{item.name}.zip" if version_number is None else f"{item.name}-v{target_version}.zip"
    return filename, payload


async def read_skill_file_payload(
    db: AsyncSession,
    skill_id: int,
    path: str,
    version_number: int | None,
    actor_id: int,
) -> tuple[bytes, dict]:
    """授权逻辑路径后读取草稿或发布版本资源字节与清单条目。"""
    try:
        clean_path = package_path(path)
        if version_number is None:
            item = await get_owned_skill(db, skill_id, actor_id)
            draft = await db.scalar(select(SkillDraft).where(SkillDraft.skill_id == skill_id))
            if draft is None:
                raise CustomException(status_code=404, custom_code=10002, detail="草稿不存在，请先创建工作区草稿")
            entries = draft.files
        else:
            owner = await db.scalar(select(Skill.owner_id).where(Skill.id == skill_id))
            item = await get_owned_skill(db, skill_id, actor_id) if owner == actor_id else (await selected_skills(db, [skill_id], actor_id))[0]
            if item.owner_id != actor_id and version_number != item.current_version:
                raise CustomException(status_code=404, custom_code=10002, detail="版本不存在")
            fixed = await get_skill_version(db, skill_id, version_number)
            if fixed is None:
                raise CustomException(status_code=404, custom_code=10002, detail="版本不存在")
            entries = {entry["path"]: entry for entry in fixed.manifest if entry.get("package_file")}
        if clean_path not in entries:
            raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
        entry = entries[clean_path]
        raw = await read_resource(db, item.owner_id, entry)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    return raw, entry


async def load_skill_workspace(db: AsyncSession, skill_id: int, actor_id: int) -> dict:
    """读取所有者草稿与版本历史，或仅返回其他用户可见的当前发布版。"""
    owner = await db.scalar(select(Skill.owner_id).where(Skill.id == skill_id))
    item = await get_owned_skill(db, skill_id, actor_id) if owner == actor_id else (await selected_skills(db, [skill_id], actor_id))[0]
    versions = list(await db.scalars(select(SkillVersion).where(SkillVersion.skill_id == skill_id).order_by(SkillVersion.version.desc())))
    if item.owner_id != actor_id:
        versions = [version for version in versions if version.version == item.current_version]
    draft = await db.scalar(select(SkillDraft).where(SkillDraft.skill_id == skill_id)) if item.owner_id == actor_id else None
    current = next((version for version in versions if version.version == item.current_version), None)
    return {
        "skill": serialize_skill_output(item, current),
        "draft": serialize_draft_output(draft) if draft else None,
        "versions": [
            {
                "version": version.version,
                "content_hash": version.content_hash,
                "manifest": version.manifest,
                "create_time": version.create_time.isoformat() if version.create_time else None,
            }
            for version in versions
        ],
        "readonly": item.owner_id != actor_id,
    }
