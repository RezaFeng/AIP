# -*- coding: utf-8 -*-
"""项目工作区共享参考文件服务：绑定、直传、移除、归档保护与保留期联动。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from fastapi import UploadFile
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.settings import ArtifactStorageSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.project import Project, ProjectFile
from app.schemas.project import ProjectFileOut
from app.services.artifacts.access import load_owned_ready_artifacts_map, safe_input_filename
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.artifacts.store import (
    pin_artifacts_retention,
    release_artifacts_retention,
    upload_user_artifacts,
)
from app.services.auth.identity import audit

MAX_PROJECT_FILES = 25


async def find_owned_project(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    for_update: bool = False,
) -> Project | None:
    """按主键与所有者查询未删除的项目工作区（不存在返回 None）。"""
    stmt = select(Project).where(
        Project.id == project_id,
        Project.owner_id == owner_id,
        Project.is_deleted == 0,
    )
    if for_update:
        stmt = stmt.with_for_update()
    return await db.scalar(stmt)


async def require_owned_project(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    for_update: bool = False,
    require_unarchived: bool = False,
    archived_detail: str = "项目工作区已归档，无法继续关联新操作",
) -> Project:
    """查询并校验当前用户拥有的未删除项目工作区，可选校验未归档。"""
    project = await find_owned_project(db, project_id, owner_id, for_update=for_update)
    if project is None:
        raise CustomException(status_code=404, custom_code=10002, detail="项目工作区不存在")
    if require_unarchived and project.archived:
        raise CustomException(status_code=409, custom_code=10005, detail=archived_detail)
    return project


def _build_project_file_outputs(
    active_rows: Sequence[ProjectFile],
    artifacts_map: Mapping[str, Any],
) -> list[ProjectFileOut]:
    ordered_rows = sorted(active_rows, key=lambda row: (row.position, row.id))
    used: set[str] = set()
    items: list[ProjectFileOut] = []
    for row in ordered_rows:
        art = artifacts_map.get(row.artifact_id)
        if art is None:
            continue
        safe_name = safe_input_filename(art.filename, used)
        items.append(
            ProjectFileOut(
                artifact_id=art.id,
                filename=art.filename,
                media_type=art.media_type,
                byte_size=art.byte_size,
                source=art.source,
                note=row.note,
                position=row.position,
                sandbox_path=f"/input/{safe_name}",
                created_at=row.create_time,
            )
        )
    return items


async def load_active_project_file_items(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
) -> list[ProjectFileOut]:
    """非抛错助手：按挂载顺序加载项目工作区当前有效的共享参考文件列表。"""
    rows = list(
        (
            await db.scalars(
                select(ProjectFile)
                .where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.is_deleted == 0,
                )
                .order_by(ProjectFile.position.asc(), ProjectFile.id.asc())
            )
        ).all()
    )
    if not rows:
        return []
    artifacts = await load_owned_ready_artifacts_map(db, owner_id, [row.artifact_id for row in rows])
    return _build_project_file_outputs(rows, artifacts)


async def list_project_files(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
) -> list[ProjectFileOut]:
    """按挂载顺序返回项目工作区当前有效的共享参考文件列表。"""
    await require_owned_project(db, project_id, owner_id)
    return await load_active_project_file_items(db, project_id, owner_id)


async def bind_project_files(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    artifact_ids: Sequence[str],
    note: str | None = None,
    max_input_bytes: int,
    commit: bool = True,
) -> list[ProjectFileOut]:
    """将用户自有有效文件绑定到项目工作区并锁定保留期（行锁串行化同项目并发绑定）。"""
    project = await require_owned_project(
        db,
        project_id,
        owner_id,
        for_update=True,
        require_unarchived=True,
        archived_detail="项目工作区已归档，无法修改共享文件",
    )
    ordered_ids = list(dict.fromkeys(aid.strip() for aid in artifact_ids if aid.strip()))
    if not ordered_ids:
        raise CustomException(status_code=422, custom_code=10004, detail="至少需要指定一个有效文件")

    try:
        pinned_artifacts = await pin_artifacts_retention(db, owner_id, ordered_ids)
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None

    existing_rows = list(
        (
            await db.scalars(
                select(ProjectFile)
                .where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                )
                .order_by(ProjectFile.position.asc(), ProjectFile.id.asc())
            )
        ).all()
    )
    existing_by_artifact = {row.artifact_id: row for row in existing_rows}
    active_rows = [row for row in existing_rows if row.is_deleted == 0]

    new_active_ids = [
        aid for aid in ordered_ids if aid not in existing_by_artifact or existing_by_artifact[aid].is_deleted != 0
    ]
    if len(active_rows) + len(new_active_ids) > MAX_PROJECT_FILES:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail=f"单个项目工作区最多绑定 {MAX_PROJECT_FILES} 个共享文件",
        )

    existing_active_map = await load_owned_ready_artifacts_map(
        db,
        owner_id,
        [row.artifact_id for row in active_rows],
    )
    combined_artifacts = dict(existing_active_map)
    for art in pinned_artifacts:
        combined_artifacts[art.id] = art
    total_bytes = sum(art.byte_size for art in combined_artifacts.values())
    if total_bytes > max_input_bytes:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="项目工作区共享文件总大小超过沙箱挂载上限",
        )

    final_active_rows = list(active_rows)
    next_position = max((row.position for row in active_rows), default=-1) + 1
    for aid in ordered_ids:
        existing = existing_by_artifact.get(aid)
        if existing is not None:
            if existing.is_deleted != 0:
                existing.is_deleted = 0
                existing.status = 1
                existing.position = next_position
                next_position += 1
                existing.note = note
                final_active_rows.append(existing)
            elif note is not None:
                existing.note = note
        else:
            new_row = ProjectFile(
                project_id=project_id,
                owner_id=owner_id,
                artifact_id=aid,
                note=note,
                position=next_position,
                is_deleted=0,
                status=1,
            )
            db.add(new_row)
            final_active_rows.append(new_row)
            next_position += 1

    project.last_activity_at = shanghai_now(naive=True)
    project.version += 1
    audit(db, "project.files_bound", actor_id=owner_id, target_id=None, subject=project_id)
    await db.flush()
    result = _build_project_file_outputs(final_active_rows, combined_artifacts)
    if commit:
        await db.commit()
    return result


async def upload_project_files(
    db: AsyncSession,
    project_id: str,
    actor: Admin,
    files: Sequence[UploadFile],
    *,
    note: str | None = None,
    content_length: str | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    max_input_bytes: int,
) -> list[ProjectFileOut]:
    """直传文件至对象存储并立即绑定为项目工作区共享参考文件。"""
    await require_owned_project(
        db,
        project_id,
        actor.id,
        require_unarchived=True,
        archived_detail="项目工作区已归档，无法修改共享文件",
    )
    uploaded = await upload_user_artifacts(
        db,
        list(files),
        actor.id,
        content_length=content_length,
        settings=artifact_settings,
    )
    artifact_ids = [str(item["id"]) for item in uploaded]
    return await bind_project_files(
        db,
        project_id,
        actor.id,
        artifact_ids=artifact_ids,
        note=note,
        max_input_bytes=max_input_bytes,
        commit=True,
    )


async def remove_project_file(
    db: AsyncSession,
    project_id: str,
    artifact_id: str,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """从项目工作区解绑单个共享文件，并在无其他活跃项目引用时恢复其默认过期回收策略。"""
    project = await require_owned_project(
        db,
        project_id,
        owner_id,
        for_update=True,
        require_unarchived=True,
        archived_detail="项目工作区已归档，无法修改共享文件",
    )
    target = await db.scalar(
        select(ProjectFile).where(
            ProjectFile.project_id == project_id,
            ProjectFile.owner_id == owner_id,
            ProjectFile.artifact_id == artifact_id,
            ProjectFile.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="项目共享文件不存在")

    target.is_deleted = 1
    await db.flush()

    other_ref = await db.scalar(
        select(ProjectFile.artifact_id)
        .join(Project, Project.id == ProjectFile.project_id)
        .where(
            ProjectFile.owner_id == owner_id,
            ProjectFile.artifact_id == artifact_id,
            ProjectFile.project_id != project_id,
            ProjectFile.is_deleted == 0,
            Project.is_deleted == 0,
        )
        .limit(1)
    )
    still_retained = frozenset({artifact_id}) if other_ref is not None else frozenset()
    await release_artifacts_retention(
        db,
        owner_id,
        [artifact_id],
        still_retained_ids=still_retained,
        settings=artifact_settings,
    )

    project.version += 1
    project.last_activity_at = shanghai_now(naive=True)
    audit(db, "project.file_removed", actor_id=owner_id, target_id=None, subject=project_id)
    await db.commit()


async def release_all_project_files_on_delete(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """软删除项目时解绑全部共享文件并按跨项目引用计数安全释放保留期。"""
    artifact_ids = list(
        (
            await db.scalars(
                select(ProjectFile.artifact_id).where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.is_deleted == 0,
                )
            )
        ).all()
    )
    if not artifact_ids:
        return

    await db.execute(
        update(ProjectFile)
        .where(
            ProjectFile.project_id == project_id,
            ProjectFile.owner_id == owner_id,
            ProjectFile.is_deleted == 0,
        )
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )

    still_retained = set(
        (
            await db.scalars(
                select(ProjectFile.artifact_id)
                .join(Project, Project.id == ProjectFile.project_id)
                .where(
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.artifact_id.in_(artifact_ids),
                    ProjectFile.project_id != project_id,
                    ProjectFile.is_deleted == 0,
                    Project.is_deleted == 0,
                )
            )
        ).all()
    )
    await release_artifacts_retention(
        db,
        owner_id,
        artifact_ids,
        still_retained_ids=still_retained,
        settings=artifact_settings,
    )


async def load_project_active_artifact_ids(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
) -> list[str]:
    """按挂载顺序返回未删除项目的活跃共享文件 artifact_id 列表。"""
    return list(
        (
            await db.scalars(
                select(ProjectFile.artifact_id)
                .join(Project, Project.id == ProjectFile.project_id)
                .where(
                    Project.id == project_id,
                    Project.owner_id == owner_id,
                    Project.is_deleted == 0,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.is_deleted == 0,
                )
                .order_by(ProjectFile.position.asc(), ProjectFile.id.asc())
            )
        ).all()
    )
