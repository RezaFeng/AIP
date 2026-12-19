# -*- coding: utf-8 -*-
"""项目工作区共享参考文件服务：同名版本演进、并发锁控、绑定归档、回退移除与保留期联动。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence, Set as AbstractSet
from typing import Any
from uuid import uuid4

from sqlalchemy import func, or_, select, update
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
from app.services.artifacts.access import (
    load_owned_ready_artifacts_map,
    safe_input_filename,
    select_scoped_items_within_budget,
)
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.artifacts.store import (
    FileVersionEntry,
    compute_effective_latest_bytes,
    pin_artifacts_retention,
    plan_file_version_archive,
    plan_file_version_remove,
    release_artifacts_retention,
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


async def _lock_project_row(db: AsyncSession, project_id: str) -> None:
    """统一全局锁序入口：以 Project 行级锁串行化项目文件版本链与保留期变更（替代独立咨询锁，避免 ABBA 死锁）。"""
    await db.scalar(
        select(Project.id)
        .where(Project.id == project_id, Project.is_deleted == 0)
        .with_for_update()
    )


async def find_project_retained_artifact_ids(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    """查询仍被任意未删除项目工作区活跃引用的 Artifact ID 集合（供跨域引用计数保留期释放调用）。"""
    unique_ids = sorted({aid for aid in artifact_ids if isinstance(aid, str) and aid})
    if not unique_ids:
        return set()
    rows = (
        await db.scalars(
            select(ProjectFile.artifact_id)
            .join(Project, Project.id == ProjectFile.project_id)
            .where(
                ProjectFile.artifact_id.in_(unique_ids),
                ProjectFile.removed_at.is_(None),
                ProjectFile.is_deleted == 0,
                Project.is_deleted == 0,
            )
        )
    ).all()
    return {str(aid) for aid in rows}


def _to_project_version_entry(row: ProjectFile) -> FileVersionEntry:
    return FileVersionEntry(
        id=row.id,
        artifact_id=row.artifact_id,
        filename=row.filename,
        version_no=int(row.version_no),
        is_latest=bool(row.is_latest),
        byte_size=int(row.byte_size),
        removed=row.removed_at is not None,
    )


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
    project_locked: bool = False,
) -> ProjectFile:
    """在统一 Project -> ProjectFile -> Artifact 锁序下将 READY 产物归档入项目工作区，原子维护同名版本链与保留期。"""
    if not project_locked:
        await _lock_project_row(db, project_id)

    relevant_rows = list(
        (
            await db.scalars(
                select(ProjectFile).where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.is_deleted == 0,
                    or_(
                        ProjectFile.filename == filename,
                        ProjectFile.artifact_id == artifact_id,
                    ),
                )
            )
        ).all()
    )
    # 若该 artifact 此前以不同 filename 存在活跃记录，补齐其原 filename 的版本链快照以确保版本递增准确
    active_same_art = next(
        (row for row in relevant_rows if row.artifact_id == artifact_id and row.removed_at is None),
        None,
    )
    if active_same_art is not None and active_same_art.filename != filename:
        extra_rows = list(
            (
                await db.scalars(
                    select(ProjectFile).where(
                        ProjectFile.project_id == project_id,
                        ProjectFile.filename == active_same_art.filename,
                        ProjectFile.is_deleted == 0,
                    )
                )
            ).all()
        )
        seen_ids = {row.id for row in relevant_rows}
        relevant_rows.extend(row for row in extra_rows if row.id not in seen_ids)

    rows_by_id = {row.id: row for row in relevant_rows}
    plan = plan_file_version_archive(
        [_to_project_version_entry(row) for row in relevant_rows],
        artifact_id=artifact_id,
        filename=filename,
        reuse_removed_row=False,
    )

    if plan.action == "noop" and plan.target_id is not None:
        existing = rows_by_id[plan.target_id]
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
        if pin_retention:
            await pin_artifacts_retention(db, owner_id, [artifact_id])
        return existing

    if plan.demote_ids:
        await db.execute(
            update(ProjectFile)
            .where(ProjectFile.id.in_(plan.demote_ids))
            .values(is_latest=False)
            .execution_options(synchronize_session="fetch")
        )

    if plan.action == "promote_existing" and plan.target_id is not None:
        existing = rows_by_id[plan.target_id]
        existing.is_latest = True
        existing.version_no = plan.next_version_no
        if note is not None:
            existing.note = note
        if change_summary is not None:
            existing.change_summary = " ".join(change_summary.strip().split())[:200] or None
        elif not existing.change_summary:
            existing.change_summary = await _resolve_project_change_summary(
                db,
                explicit_summary=None,
                filename=existing.filename,
                version_no=plan.next_version_no,
                source_type=source_type,
                run_id=run_id or existing.run_id,
            )
        existing.update_time = shanghai_now(naive=True)
        await db.flush()
        if pin_retention:
            await pin_artifacts_retention(db, owner_id, [artifact_id])
        return existing

    pos = position if position is not None else await _next_position(db, project_id)
    resolved_summary = await _resolve_project_change_summary(
        db,
        explicit_summary=change_summary,
        filename=filename,
        version_no=plan.next_version_no,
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
        version_no=plan.next_version_no,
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
    if pin_retention:
        await pin_artifacts_retention(db, owner_id, [artifact_id])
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
    effective_bytes = compute_effective_latest_bytes(
        {row.filename: int(row.byte_size) for row in active_latest_rows},
        {art.filename: int(art.byte_size) for art in ordered_artifacts},
    )
    if effective_bytes > max_input_bytes:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="项目工作区共享文件总大小超过沙箱挂载上限",
        )

    for art in ordered_artifacts:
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
    """从项目工作区移除共享文件，回退最新版本并按跨域引用计数安全释放保留期。"""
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
            ProjectFile.id == file_id,
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="项目共享文件不存在")

    same_name_rows = list(
        (
            await db.scalars(
                select(ProjectFile).where(
                    ProjectFile.project_id == project_id,
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.filename == target.filename,
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
            )
        ).all()
    )
    fallback_id = plan_file_version_remove(
        [_to_project_version_entry(row) for row in same_name_rows],
        target_id=target.id,
    )

    now = shanghai_now(naive=True)
    removed_artifact_id = target.artifact_id
    target.removed_at = now
    target.is_latest = False
    if fallback_id is not None:
        for row in same_name_rows:
            if row.id == fallback_id:
                row.is_latest = True
                break
    await db.flush()

    still_retained = await find_project_retained_artifact_ids(db, [removed_artifact_id])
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
    """软删除项目时解绑全部活跃共享文件并按跨项目/跨空间引用计数安全释放保留期。"""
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
    await db.flush()

    still_retained = await find_project_retained_artifact_ids(db, artifact_ids)
    await release_artifacts_retention(
        db,
        owner_id,
        artifact_ids,
        still_retained_ids=still_retained,
        settings=artifact_settings,
    )


def partition_project_files_by_mount_budget(
    items: Sequence[ProjectFileOut],
    max_input_bytes: int,
    *,
    reserved_bytes: int = 0,
    already_mounted_ids: AbstractSet[str] = frozenset(),
) -> tuple[list[ProjectFileOut], list[ProjectFileOut]]:
    """委托 artifacts.access 单一真相源，按扣除必挂附件预算后的可用空间划分实际挂载与超额未挂载的项目共享文件。"""
    return select_scoped_items_within_budget(
        items,
        max_input_bytes=max_input_bytes,
        reserved_bytes=reserved_bytes,
        already_mounted_ids=already_mounted_ids,
        id_getter=lambda item: item.artifact_id,
        size_getter=lambda item: int(item.byte_size),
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
