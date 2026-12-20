# -*- coding: utf-8 -*-
"""项目工作区共享参考文件薄层：归属权检查、审计与挂载预算（版本链与保留期已下沉至 artifacts.store）。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence, Set as AbstractSet
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactOrigin, WorkspaceFileSource
from app.core.settings import ArtifactStorageSettings
from app.models.base import shanghai_now
from app.models.project import Project, ProjectFile
from app.schemas.project import ProjectFileOut
from app.services.artifacts.access import load_owned_ready_artifacts_map, safe_input_filename, select_scoped_items_within_budget
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.artifacts.store import (
    VersionedFileSpec,
    archive_versioned_file,
    compute_effective_latest_bytes,
    find_model_retained_artifact_ids,
    list_versioned_file_chain,
    load_version_counts_by_filename,
    pin_artifacts_retention,
    release_artifacts_retention,
    remove_versioned_file,
    resolve_file_producer_names,
)
from app.services.auth.identity import audit

_PROJECT_FILE_SPEC = VersionedFileSpec(
    model=ProjectFile,
    scope_column=ProjectFile.project_id,
    scope_model=Project,
    reuse_removed_row=False,
    owner_scoped_retention=True,
    upload_summary_template="用户上传项目文件 {filename}（v{version_no}）",
    automation_summary_template="自动化任务产出 {filename}（v{version_no}）",
    agent_summary_template="智能体产出交付物 {filename}（v{version_no}）",
)


async def find_owned_project(db: AsyncSession, project_id: str, owner_id: int, *, for_update: bool = False) -> Project | None:
    """按主键与所有者查询未删除的项目工作区（不存在返回 None）。"""
    stmt = select(Project).where(Project.id == project_id, Project.owner_id == owner_id, Project.is_deleted == 0)
    return await db.scalar(stmt.with_for_update() if for_update else stmt)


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


async def find_project_retained_artifact_ids(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    return await find_model_retained_artifact_ids(db, _PROJECT_FILE_SPEC, artifact_ids)


async def _next_position(db: AsyncSession, project_id: str) -> int:
    current = await db.scalar(
        select(func.max(ProjectFile.position)).where(ProjectFile.project_id == project_id, ProjectFile.removed_at.is_(None), ProjectFile.is_deleted == 0)
    )
    return int(current) + 1 if current is not None else 0


def _format_producer_name(row: ProjectFile, user_names: Mapping[int, str], agent_names: Mapping[int, str]) -> str:
    if row.producer_agent_id is not None:
        return agent_names.get(row.producer_agent_id, f"智能体#{row.producer_agent_id}")
    if row.source_type == WorkspaceFileSource.AUTOMATION_GENERATED.value:
        return "自动化任务"
    if row.source_type == WorkspaceFileSource.AGENT_GENERATED.value:
        return "主控助手"
    return user_names.get(row.owner_id, f"用户#{row.owner_id}")


def _build_project_file_outputs(
    rows: Sequence[ProjectFile],
    artifacts_map: Mapping[str, Any],
    *,
    version_counts: Mapping[str, int],
    user_names: Mapping[int, str],
    agent_names: Mapping[int, str],
    share_sandbox_names: bool = True,
) -> list[ProjectFileOut]:
    used: set[str] = set()
    items: list[ProjectFileOut] = []
    for row in rows:
        art = artifacts_map.get(row.artifact_id)
        if art is None:
            continue
        safe_name = safe_input_filename(row.filename, used if share_sandbox_names else set())
        items.append(
            ProjectFileOut(
                id=row.id,
                project_id=row.project_id,
                artifact_id=art.id,
                filename=row.filename,
                media_type=row.media_type,
                byte_size=int(row.byte_size),
                source=art.source,
                version_no=int(row.version_no),
                version_count=max(1, int(version_counts.get(row.filename, 1))),
                source_type=WorkspaceFileSource(row.source_type),
                producer_agent_id=row.producer_agent_id,
                producer_name=_format_producer_name(row, user_names, agent_names),
                run_id=row.run_id,
                change_summary=row.change_summary,
                note=row.note,
                position=int(row.position),
                sandbox_path=f"/input/{safe_name}",
                created_at=row.create_time,
            )
        )
    return items


async def archive_artifact_to_project(
    db: AsyncSession,
    *,
    project_id: str,
    owner_id: int,
    artifact_id: str,
    filename: str,
    media_type: str,
    byte_size: int,
    source_type: WorkspaceFileSource = WorkspaceFileSource.USER_UPLOAD,
    producer_agent_id: int | None = None,
    run_id: str | None = None,
    note: str | None = None,
    change_summary: str | None = None,
    position: int | None = None,
    pin_retention: bool = True,
    project_locked: bool = False,
) -> ProjectFile:
    pos = position if position is not None else await _next_position(db, project_id)
    return await archive_versioned_file(
        db,
        _PROJECT_FILE_SPEC,
        scope_id=project_id,
        artifact_id=artifact_id,
        filename=filename,
        media_type=media_type,
        byte_size=byte_size,
        source_type_value=source_type.value,
        owner_id=owner_id,
        producer_agent_id=producer_agent_id,
        run_id=run_id,
        change_summary=change_summary,
        extra_new_fields={"owner_id": owner_id, "position": pos},
        note=note,
        pin_retention=pin_retention,
        scope_locked=project_locked,
    )


async def load_active_project_file_items(db: AsyncSession, project_id: str, owner_id: int) -> list[ProjectFileOut]:
    rows = list(
        (
            await db.scalars(
                select(ProjectFile)
                .where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.is_latest.is_(True),
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
                .order_by(ProjectFile.update_time.desc(), ProjectFile.create_time.desc(), ProjectFile.id.desc())
            )
        ).all()
    )
    if not rows:
        return []
    artifacts = await load_owned_ready_artifacts_map(db, owner_id, [row.artifact_id for row in rows])
    version_counts = await load_version_counts_by_filename(db, _PROJECT_FILE_SPEC, project_id, [row.filename for row in rows], owner_id=owner_id)
    user_names, agent_names = await resolve_file_producer_names(
        db, user_ids=[r.owner_id for r in rows], agent_ids=[r.producer_agent_id for r in rows if r.producer_agent_id is not None]
    )
    return _build_project_file_outputs(rows, artifacts, version_counts=version_counts, user_names=user_names, agent_names=agent_names, share_sandbox_names=True)


async def list_project_files(db: AsyncSession, project_id: str, owner_id: int) -> list[ProjectFileOut]:
    await require_owned_project(db, project_id, owner_id)
    return await load_active_project_file_items(db, project_id, owner_id)


async def list_project_file_versions(db: AsyncSession, project_id: str, file_id: str, owner_id: int) -> list[ProjectFileOut]:
    await require_owned_project(db, project_id, owner_id)
    target_filename, versions = await list_versioned_file_chain(
        db, _PROJECT_FILE_SPEC, scope_id=project_id, file_id=file_id, owner_id=owner_id, not_found_detail="项目共享文件不存在"
    )
    if not versions:
        return []
    artifacts = await load_owned_ready_artifacts_map(db, owner_id, [row.artifact_id for row in versions])
    visible = [row for row in versions if row.artifact_id in artifacts]
    user_names, agent_names = await resolve_file_producer_names(
        db, user_ids=[r.owner_id for r in visible], agent_ids=[r.producer_agent_id for r in visible if r.producer_agent_id is not None]
    )
    return _build_project_file_outputs(
        visible, artifacts, version_counts={target_filename: len(visible)}, user_names=user_names, agent_names=agent_names, share_sandbox_names=False
    )


async def bind_project_files(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    artifact_ids: Sequence[str],
    note: str | None = None,
    change_summary: str | None = None,
    source_type: WorkspaceFileSource | None = None,
    max_input_bytes: int,
    commit: bool = True,
) -> list[ProjectFileOut]:
    project = await require_owned_project(
        db, project_id, owner_id, for_update=True, require_unarchived=True, archived_detail="项目工作区已归档，无法修改共享文件"
    )
    ordered_ids = list(dict.fromkeys(aid.strip() for aid in artifact_ids if aid.strip()))
    if not ordered_ids:
        raise CustomException(status_code=422, custom_code=10004, detail="至少需要指定一个有效文件")
    artifacts_map = await load_owned_ready_artifacts_map(db, owner_id, ordered_ids)
    if len(artifacts_map) != len(ordered_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    ordered_artifacts = [artifacts_map[aid] for aid in ordered_ids]

    active_latest_rows = list(
        (
            await db.scalars(
                select(ProjectFile).where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.is_latest.is_(True),
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
            )
        ).all()
    )
    if (
        compute_effective_latest_bytes({r.filename: int(r.byte_size) for r in active_latest_rows}, {a.filename: int(a.byte_size) for a in ordered_artifacts})
        > max_input_bytes
    ):
        raise CustomException(status_code=409, custom_code=10005, detail="项目工作区共享文件总大小超过沙箱挂载上限")

    for art in ordered_artifacts:
        resolved_source = (
            source_type
            if source_type is not None
            else (WorkspaceFileSource.AGENT_GENERATED if art.source == ArtifactOrigin.GENERATED else WorkspaceFileSource.USER_UPLOAD)
        )
        await archive_artifact_to_project(
            db,
            project_id=project_id,
            owner_id=owner_id,
            artifact_id=art.id,
            filename=art.filename,
            media_type=art.media_type,
            byte_size=int(art.byte_size),
            source_type=resolved_source,
            run_id=art.run_id,
            note=note,
            change_summary=change_summary,
            pin_retention=False,
            project_locked=True,
        )
    try:
        await pin_artifacts_retention(db, owner_id, ordered_ids)
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None

    project.last_activity_at = shanghai_now(naive=True)
    project.version += 1
    audit(db, "project.files_bound", actor_id=owner_id, target_id=None, subject=project_id)
    await db.flush()
    result = await load_active_project_file_items(db, project_id, owner_id)
    if commit:
        await db.commit()
    return result


async def remove_project_file(
    db: AsyncSession,
    project_id: str,
    file_id: str,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    project = await require_owned_project(
        db, project_id, owner_id, for_update=True, require_unarchived=True, archived_detail="项目工作区已归档，无法修改共享文件"
    )
    target = await db.scalar(
        select(ProjectFile).where(
            ProjectFile.project_id == project_id,
            ProjectFile.owner_id == owner_id,
            ProjectFile.id == file_id,
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="项目共享文件不存在")
    now = await remove_versioned_file(db, _PROJECT_FILE_SPEC, scope_id=project_id, target=target, owner_id=owner_id, artifact_settings=artifact_settings)
    project.version += 1
    project.last_activity_at = now
    audit(db, "project.file_removed", actor_id=owner_id, target_id=None, subject=project_id)
    await db.commit()


async def release_all_project_files_on_delete(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    artifact_ids = list(
        (
            await db.scalars(
                select(ProjectFile.artifact_id).where(
                    ProjectFile.project_id == project_id, ProjectFile.owner_id == owner_id, ProjectFile.removed_at.is_(None), ProjectFile.is_deleted == 0
                )
            )
        ).all()
    )
    if not artifact_ids:
        return
    await db.execute(
        update(ProjectFile)
        .where(ProjectFile.project_id == project_id, ProjectFile.owner_id == owner_id, ProjectFile.removed_at.is_(None), ProjectFile.is_deleted == 0)
        .values(is_deleted=1, is_latest=False, removed_at=shanghai_now(naive=True))
        .execution_options(synchronize_session=False)
    )
    await db.flush()
    still_retained = await find_project_retained_artifact_ids(db, artifact_ids)
    await release_artifacts_retention(db, owner_id, artifact_ids, still_retained_ids=still_retained, settings=artifact_settings)


def partition_project_files_by_mount_budget(
    items: Sequence[ProjectFileOut],
    max_input_bytes: int,
    *,
    reserved_bytes: int = 0,
    already_mounted_ids: AbstractSet[str] = frozenset(),
) -> tuple[list[ProjectFileOut], list[ProjectFileOut]]:
    return select_scoped_items_within_budget(
        items,
        max_input_bytes=max_input_bytes,
        reserved_bytes=reserved_bytes,
        already_mounted_ids=already_mounted_ids,
        id_getter=lambda item: item.artifact_id,
        size_getter=lambda item: int(item.byte_size),
    )


async def load_project_active_artifact_ids(db: AsyncSession, project_id: str, owner_id: int) -> list[str]:
    rows = (
        await db.scalars(
            select(ProjectFile.artifact_id)
            .join(Project, Project.id == ProjectFile.project_id)
            .where(
                Project.id == project_id,
                Project.owner_id == owner_id,
                Project.is_deleted == 0,
                ProjectFile.owner_id == owner_id,
                ProjectFile.is_latest.is_(True),
                ProjectFile.removed_at.is_(None),
                ProjectFile.is_deleted == 0,
            )
            .order_by(ProjectFile.update_time.desc(), ProjectFile.create_time.desc(), ProjectFile.id.desc())
        )
    ).all()
    return [str(aid) for aid in rows]
