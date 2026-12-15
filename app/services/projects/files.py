# -*- coding: utf-8 -*-
"""项目工作区共享参考文件服务：同名版本演进、并发锁控、直传绑定、回退移除与保留期联动。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from uuid import uuid4

from fastapi import UploadFile
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactOrigin, WorkspaceFileSource
from app.core.enums.common import MessageRole
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.project import Project, ProjectFile
from app.models.run import AgentRunMessage
from app.schemas.project import ProjectFileOut
from app.services.artifacts.access import load_owned_ready_artifacts_map, safe_input_filename
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.artifacts.store import (
    pin_artifacts_retention,
    release_artifacts_retention,
    upload_user_artifacts,
)
from app.services.auth.identity import audit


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


async def _lock_project_files(db: AsyncSession, project_id: str) -> None:
    """在 PostgreSQL 下使用事务级咨询锁串行化同项目文件版本与 is_latest 维护；SQLite 单写事务天然串行。"""
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext('project_file:' || :project_id))"),
            {"project_id": project_id},
        )


async def _next_version_no(db: AsyncSession, project_id: str, filename: str) -> int:
    current = await db.scalar(
        select(func.max(ProjectFile.version_no)).where(
            ProjectFile.project_id == project_id,
            ProjectFile.filename == filename,
            ProjectFile.is_deleted == 0,
        )
    )
    return int(current or 0) + 1


async def _next_position(db: AsyncSession, project_id: str) -> int:
    current = await db.scalar(
        select(func.max(ProjectFile.position)).where(
            ProjectFile.project_id == project_id,
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
    )
    return int(current) + 1 if current is not None else 0


def _extract_first_sentence(text_val: str, *, max_chars: int = 200) -> str:
    """提取关联运行答复的首句简洁语义摘要（剥离 Markdown 标题符号并收敛至 max_chars 内）。"""
    for raw_line in (text_val or "").splitlines():
        cleaned = raw_line.strip().lstrip("#>-*• \t").strip()
        if not cleaned:
            continue
        compact = " ".join(cleaned.split())
        for sep in ("。", "！", "？", "!", "?"):
            idx = compact.find(sep)
            if 0 < idx <= max_chars - 1:
                return compact[: idx + 1].strip()
        return compact[:max_chars].strip()
    return ""


async def _resolve_project_change_summary(
    db: AsyncSession,
    *,
    explicit_summary: str | None,
    filename: str,
    version_no: int,
    source_type: WorkspaceFileSource,
    run_id: str | None,
) -> str:
    """若调用方未显式提供 change_summary，则按关联运行答复首句或文件名/版本自动生成简洁摘要（<=200 字）。"""
    if explicit_summary and explicit_summary.strip():
        return " ".join(explicit_summary.strip().split())[:200]
    if run_id:
        reply_text = await db.scalar(
            select(AgentRunMessage.content).where(
                AgentRunMessage.run_id == run_id,
                AgentRunMessage.role == MessageRole.ASSISTANT.value,
                AgentRunMessage.is_deleted == 0,
            )
        )
        if isinstance(reply_text, str) and reply_text.strip():
            first = _extract_first_sentence(reply_text, max_chars=200)
            if first:
                return first
    if source_type == WorkspaceFileSource.USER_UPLOAD:
        return f"用户上传项目文件 {filename}（v{version_no}）"[:200]
    if source_type == WorkspaceFileSource.AUTOMATION_GENERATED:
        return f"自动化任务产出 {filename}（v{version_no}）"[:200]
    return f"智能体产出交付物 {filename}（v{version_no}）"[:200]


async def _resolve_producer_names(
    db: AsyncSession,
    rows: Sequence[ProjectFile],
) -> tuple[dict[int, str], dict[int, str]]:
    user_ids = sorted({row.owner_id for row in rows})
    agent_ids = sorted({row.producer_agent_id for row in rows if row.producer_agent_id is not None})
    user_names: dict[int, str] = {}
    if user_ids:
        for uid, nick, uname in (
            await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))
        ).all():
            user_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    agent_names: dict[int, str] = {}
    if agent_ids:
        for aid, name in (
            await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))
        ).all():
            agent_names[int(aid)] = str(name)
    return user_names, agent_names


def _format_producer_name(
    row: ProjectFile,
    user_names: Mapping[int, str],
    agent_names: Mapping[int, str],
) -> str:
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
) -> ProjectFile:
    """在项目文件锁保护下将 READY 产物归档入项目工作区，锁定保留期并原子维护同名版本链与 is_latest。"""
    await _lock_project_files(db, project_id)
    if pin_retention:
        await pin_artifacts_retention(db, owner_id, [artifact_id])

    existing = await db.scalar(
        select(ProjectFile).where(
            ProjectFile.project_id == project_id,
            ProjectFile.artifact_id == artifact_id,
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
    )
    if existing is not None:
        if existing.is_latest:
            if note is not None:
                existing.note = note
            if change_summary is not None:
                existing.change_summary = " ".join(change_summary.strip().split())[:200] or None
            elif not existing.change_summary:
                existing.change_summary = await _resolve_project_change_summary(
                    db,
                    explicit_summary=None,
                    filename=existing.filename,
                    version_no=int(existing.version_no),
                    source_type=source_type,
                    run_id=run_id or existing.run_id,
                )
            await db.flush()
            return existing

        # 重新固定/绑定已存在的历史活跃版本为最新：降级同名当前最新版并递增版本号
        await db.execute(
            update(ProjectFile)
            .where(
                ProjectFile.project_id == project_id,
                ProjectFile.filename == existing.filename,
                ProjectFile.is_latest.is_(True),
                ProjectFile.removed_at.is_(None),
                ProjectFile.is_deleted == 0,
            )
            .values(is_latest=False)
            .execution_options(synchronize_session="fetch")
        )
        next_ver = await _next_version_no(db, project_id, existing.filename)
        existing.is_latest = True
        existing.version_no = next_ver
        if note is not None:
            existing.note = note
        if change_summary is not None:
            existing.change_summary = " ".join(change_summary.strip().split())[:200] or None
        elif not existing.change_summary:
            existing.change_summary = await _resolve_project_change_summary(
                db,
                explicit_summary=None,
                filename=existing.filename,
                version_no=next_ver,
                source_type=source_type,
                run_id=run_id or existing.run_id,
            )
        existing.update_time = shanghai_now(naive=True)
        await db.flush()
        return existing

    await db.execute(
        update(ProjectFile)
        .where(
            ProjectFile.project_id == project_id,
            ProjectFile.filename == filename,
            ProjectFile.is_latest.is_(True),
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
        .values(is_latest=False)
        .execution_options(synchronize_session="fetch")
    )
    version_no = await _next_version_no(db, project_id, filename)
    pos = position if position is not None else await _next_position(db, project_id)
    resolved_summary = await _resolve_project_change_summary(
        db,
        explicit_summary=change_summary,
        filename=filename,
        version_no=version_no,
        source_type=source_type,
        run_id=run_id,
    )
    record = ProjectFile(
        id=str(uuid4()),
        project_id=project_id,
        owner_id=owner_id,
        artifact_id=artifact_id,
        filename=filename,
        media_type=media_type,
        byte_size=int(byte_size),
        version_no=version_no,
        is_latest=True,
        source_type=source_type.value,
        producer_agent_id=producer_agent_id,
        run_id=run_id,
        note=note,
        position=pos,
        change_summary=resolved_summary,
        removed_at=None,
        is_deleted=0,
        status=1,
    )
    db.add(record)
    await db.flush()
    return record


async def load_active_project_file_items(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
) -> list[ProjectFileOut]:
    """非抛错助手：按最新优先加载项目工作区当前有效的最新版本共享参考文件列表。"""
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
    filenames = sorted({row.filename for row in rows})
    version_counts = {
        str(fname): int(cnt)
        for fname, cnt in (
            await db.execute(
                select(ProjectFile.filename, func.count(ProjectFile.id))
                .where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.filename.in_(filenames),
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
                .group_by(ProjectFile.filename)
            )
        ).all()
    }
    user_names, agent_names = await _resolve_producer_names(db, rows)
    return _build_project_file_outputs(
        rows,
        artifacts,
        version_counts=version_counts,
        user_names=user_names,
        agent_names=agent_names,
        share_sandbox_names=True,
    )


async def list_project_files(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
) -> list[ProjectFileOut]:
    """返回项目工作区当前有效的最新版本共享参考文件列表及同名累计版本数。"""
    await require_owned_project(db, project_id, owner_id)
    return await load_active_project_file_items(db, project_id, owner_id)


async def list_project_file_versions(
    db: AsyncSession,
    project_id: str,
    file_id: str,
    owner_id: int,
) -> list[ProjectFileOut]:
    """查询项目工作区指定文件的同名历史版本链（v1..vN）。"""
    await require_owned_project(db, project_id, owner_id)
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

    versions = list(
        (
            await db.scalars(
                select(ProjectFile)
                .where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.filename == target.filename,
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
                .order_by(ProjectFile.version_no.asc(), ProjectFile.id.asc())
            )
        ).all()
    )
    if not versions:
        return []
    artifacts = await load_owned_ready_artifacts_map(db, owner_id, [row.artifact_id for row in versions])
    visible = [row for row in versions if row.artifact_id in artifacts]
    user_names, agent_names = await _resolve_producer_names(db, visible)
    return _build_project_file_outputs(
        visible,
        artifacts,
        version_counts={target.filename: len(visible)},
        user_names=user_names,
        agent_names=agent_names,
        share_sandbox_names=False,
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
    """将用户自有有效文件绑定到项目工作区并锁定保留期（按 is_latest 活跃文件总字节数校验上限）。"""
    project = await require_owned_project(
        db,
        project_id,
        owner_id,
        for_update=True,
        require_unarchived=True,
        archived_detail="项目工作区已归档，无法修改共享文件",
    )
    await _lock_project_files(db, project_id)
    ordered_ids = list(dict.fromkeys(aid.strip() for aid in artifact_ids if aid.strip()))
    if not ordered_ids:
        raise CustomException(status_code=422, custom_code=10004, detail="至少需要指定一个有效文件")

    try:
        pinned_artifacts = await pin_artifacts_retention(db, owner_id, ordered_ids)
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None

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
    bytes_by_filename: dict[str, int] = {row.filename: int(row.byte_size) for row in active_latest_rows}
    for art in pinned_artifacts:
        bytes_by_filename[art.filename] = int(art.byte_size)
    if sum(bytes_by_filename.values()) > max_input_bytes:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="项目工作区共享文件总大小超过沙箱挂载上限",
        )

    for art in pinned_artifacts:
        resolved_source = (
            source_type
            if source_type is not None
            else (
                WorkspaceFileSource.AGENT_GENERATED
                if art.source == ArtifactOrigin.GENERATED
                else WorkspaceFileSource.USER_UPLOAD
            )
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
        )

    project.last_activity_at = shanghai_now(naive=True)
    project.version += 1
    audit(db, "project.files_bound", actor_id=owner_id, target_id=None, subject=project_id)
    await db.flush()
    result = await load_active_project_file_items(db, project_id, owner_id)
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
    """直传文件至对象存储并在上传结束后的 DB 短事务内绑定为项目工作区共享参考文件。"""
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
        source_type=WorkspaceFileSource.USER_UPLOAD,
        max_input_bytes=max_input_bytes,
        commit=True,
    )


async def remove_project_file(
    db: AsyncSession,
    project_id: str,
    file_id: str,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """从项目工作区移除共享文件，回退最新版本并安全释放保留期。"""
    project = await require_owned_project(
        db,
        project_id,
        owner_id,
        for_update=True,
        require_unarchived=True,
        archived_detail="项目工作区已归档，无法修改共享文件",
    )
    await _lock_project_files(db, project_id)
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

    now = shanghai_now(naive=True)
    was_latest = bool(target.is_latest)
    removed_artifact_id = target.artifact_id
    target.removed_at = now
    target.is_latest = False
    await db.flush()

    if was_latest:
        prev_latest = await db.scalar(
            select(ProjectFile)
            .where(
                ProjectFile.project_id == project_id,
                ProjectFile.owner_id == owner_id,
                ProjectFile.filename == target.filename,
                ProjectFile.id != target.id,
                ProjectFile.removed_at.is_(None),
                ProjectFile.is_deleted == 0,
            )
            .order_by(ProjectFile.version_no.desc(), ProjectFile.id.desc())
            .limit(1)
        )
        if prev_latest is not None:
            prev_latest.is_latest = True
            await db.flush()

    other_ref = await db.scalar(
        select(ProjectFile.artifact_id)
        .join(Project, Project.id == ProjectFile.project_id)
        .where(
            ProjectFile.owner_id == owner_id,
            ProjectFile.artifact_id == removed_artifact_id,
            ProjectFile.id != target.id,
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
            Project.is_deleted == 0,
        )
        .limit(1)
    )
    still_retained = frozenset({removed_artifact_id}) if other_ref is not None else frozenset()
    await release_artifacts_retention(
        db,
        owner_id,
        [removed_artifact_id],
        still_retained_ids=still_retained,
        settings=artifact_settings,
    )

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
    """软删除项目时解绑全部活跃共享文件并按跨项目引用计数安全释放保留期。"""
    artifact_ids = list(
        (
            await db.scalars(
                select(ProjectFile.artifact_id).where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
            )
        ).all()
    )
    if not artifact_ids:
        return

    now = shanghai_now(naive=True)
    await db.execute(
        update(ProjectFile)
        .where(
            ProjectFile.project_id == project_id,
            ProjectFile.owner_id == owner_id,
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
        .values(is_deleted=1, is_latest=False, removed_at=now)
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
                    ProjectFile.removed_at.is_(None),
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
    """按最新优先返回未删除项目的活跃最新版本共享文件 artifact_id 列表。"""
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
