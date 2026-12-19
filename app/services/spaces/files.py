# -*- coding: utf-8 -*-
"""协作空间群文件库：同名版本演进、is_latest 索引收敛与跨成员产物授权。"""

from __future__ import annotations

from collections.abc import Sequence
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.space import SpaceFileSource, SpaceMemberRole
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabFile, CollabSpace, CollabSpaceMember
from app.schemas.space import SpaceFileOut
from app.services.artifacts.access import load_owned_ready_artifacts_map, load_ready_artifact_ids_set
from app.services.artifacts.store import (
    FileVersionEntry,
    pin_artifacts_retention_by_ids,
    plan_file_version_archive,
    plan_file_version_remove,
    release_artifacts_retention,
)
from app.services.spaces.service import SPACE_ASSISTANT_NAME, get_active_space_and_member
from app.services.spaces.streaming import drain_space_events, queue_space_event


async def _lock_space_row(db: AsyncSession, space_id: str) -> None:
    """统一全局锁序入口：以 CollabSpace 行级锁串行化空间群文件版本链与保留期变更。"""
    await db.scalar(
        select(CollabSpace.id)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        .with_for_update()
    )


async def find_space_retained_artifact_ids(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    """查询仍被任意未删除协作空间群文件活跃引用的 Artifact ID 集合（供跨域引用计数保留期释放调用）。"""
    unique_ids = sorted({aid for aid in artifact_ids if isinstance(aid, str) and aid})
    if not unique_ids:
        return set()
    rows = (
        await db.scalars(
            select(CollabFile.artifact_id)
            .join(CollabSpace, CollabSpace.id == CollabFile.space_id)
            .where(
                CollabFile.artifact_id.in_(unique_ids),
                CollabFile.removed_at.is_(None),
                CollabFile.is_deleted == 0,
                CollabSpace.is_deleted == 0,
            )
        )
    ).all()
    return {str(aid) for aid in rows}


def _to_space_version_entry(row: CollabFile) -> FileVersionEntry:
    return FileVersionEntry(
        id=row.id,
        artifact_id=row.artifact_id,
        filename=row.filename,
        version_no=int(row.version_no),
        is_latest=bool(row.is_latest),
        byte_size=int(row.byte_size),
        removed=row.removed_at is not None,
    )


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


async def _resolve_space_change_summary(
    db: AsyncSession,
    *,
    explicit_summary: str | None,
    filename: str,
    version_no: int,
    source_type: SpaceFileSource,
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
    if source_type == SpaceFileSource.USER_UPLOAD:
        return f"成员上传共享文件 {filename}（v{version_no}）"[:200]
    if source_type == SpaceFileSource.AUTOMATION_GENERATED:
        return f"群自动任务产出 {filename}（v{version_no}）"[:200]
    return f"智能体产出交付物 {filename}（v{version_no}）"[:200]


async def archive_artifact_to_space(
    db: AsyncSession,
    *,
    space_id: str,
    artifact_id: str,
    filename: str,
    media_type: str,
    byte_size: int,
    source_type: SpaceFileSource,
    producer_user_id: int | None = None,
    producer_agent_id: int | None = None,
    run_id: str | None = None,
    message_seq: int | None = None,
    change_summary: str | None = None,
    pin_retention: bool = True,
    space_locked: bool = False,
) -> CollabFile:
    """按统一 CollabSpace -> CollabFile -> Artifact 锁序登记群文件、维护同名版本链并锁定产物保留期。"""
    if not space_locked:
        await _lock_space_row(db, space_id)

    relevant_rows = list(
        (
            await db.scalars(
                select(CollabFile).where(
                    CollabFile.space_id == space_id,
                    CollabFile.is_deleted == 0,
                    or_(
                        CollabFile.filename == filename,
                        CollabFile.artifact_id == artifact_id,
                    ),
                )
            )
        ).all()
    )
    active_same_art = next(
        (row for row in relevant_rows if row.artifact_id == artifact_id and row.removed_at is None),
        None,
    )
    if active_same_art is not None and active_same_art.filename != filename:
        extra_rows = list(
            (
                await db.scalars(
                    select(CollabFile).where(
                        CollabFile.space_id == space_id,
                        CollabFile.filename == active_same_art.filename,
                        CollabFile.is_deleted == 0,
                    )
                )
            ).all()
        )
        seen_ids = {row.id for row in relevant_rows}
        relevant_rows.extend(row for row in extra_rows if row.id not in seen_ids)

    rows_by_id = {row.id: row for row in relevant_rows}
    plan = plan_file_version_archive(
        [_to_space_version_entry(row) for row in relevant_rows],
        artifact_id=artifact_id,
        filename=filename,
        reuse_removed_row=True,
    )

    if plan.action == "noop" and plan.target_id is not None:
        existing = rows_by_id[plan.target_id]
        if not existing.change_summary:
            existing.change_summary = await _resolve_space_change_summary(
                db,
                explicit_summary=change_summary,
                filename=existing.filename,
                version_no=int(existing.version_no),
                source_type=source_type,
                run_id=run_id or existing.run_id,
            )
            await db.flush()
        if pin_retention:
            await pin_artifacts_retention_by_ids(db, [artifact_id])
        return existing

    if plan.demote_ids:
        await db.execute(
            update(CollabFile)
            .where(CollabFile.id.in_(plan.demote_ids))
            .values(is_latest=False)
            .execution_options(synchronize_session="fetch")
        )

    if plan.action in ("promote_existing", "restore_existing") and plan.target_id is not None:
        existing = rows_by_id[plan.target_id]
        target_filename = existing.filename if plan.action == "promote_existing" else filename
        resolved_summary = await _resolve_space_change_summary(
            db,
            explicit_summary=change_summary,
            filename=target_filename,
            version_no=plan.next_version_no,
            source_type=source_type,
            run_id=run_id or existing.run_id,
        )
        existing.filename = target_filename
        existing.version_no = plan.next_version_no
        existing.is_latest = True
        existing.removed_at = None
        existing.removed_by_user_id = None
        if message_seq is not None:
            existing.message_seq = message_seq
        existing.change_summary = resolved_summary
        existing.update_time = shanghai_now(naive=True)
        await db.flush()
        if pin_retention:
            await pin_artifacts_retention_by_ids(db, [artifact_id])
        return existing

    resolved_summary = await _resolve_space_change_summary(
        db,
        explicit_summary=change_summary,
        filename=filename,
        version_no=plan.next_version_no,
        source_type=source_type,
        run_id=run_id,
    )
    record = CollabFile(
        id=str(uuid4()),
        space_id=space_id,
        artifact_id=artifact_id,
        filename=filename,
        media_type=media_type,
        byte_size=int(byte_size),
        version_no=plan.next_version_no,
        is_latest=True,
        source_type=source_type.value,
        producer_user_id=producer_user_id,
        producer_agent_id=producer_agent_id,
        run_id=run_id,
        message_seq=message_seq,
        change_summary=resolved_summary,
        is_deleted=0,
        status=1,
    )
    db.add(record)
    await db.flush()
    if pin_retention:
        await pin_artifacts_retention_by_ids(db, [artifact_id])
    return record


async def _resolve_producer_names(db: AsyncSession, files: Sequence[CollabFile]) -> tuple[dict[int, str], dict[int, str]]:
    user_ids = sorted({f.producer_user_id for f in files if f.producer_user_id is not None})
    agent_ids = sorted({f.producer_agent_id for f in files if f.producer_agent_id is not None})
    user_names: dict[int, str] = {}
    if user_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all():
            user_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    agent_names: dict[int, str] = {}
    if agent_ids:
        for aid, name in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all():
            agent_names[int(aid)] = name
    return user_names, agent_names


def _to_file_out(
    item: CollabFile,
    *,
    version_count: int,
    user_names: dict[int, str],
    agent_names: dict[int, str],
    available: bool = True,
) -> SpaceFileOut:
    if item.producer_agent_id is not None and item.producer_agent_id in agent_names:
        producer_name = agent_names[item.producer_agent_id]
    elif item.producer_agent_id is None and item.source_type in (
        SpaceFileSource.AGENT_GENERATED.value,
        SpaceFileSource.AUTOMATION_GENERATED.value,
    ):
        producer_name = SPACE_ASSISTANT_NAME
    elif item.producer_user_id is not None and item.producer_user_id in user_names:
        producer_name = user_names[item.producer_user_id]
    else:
        producer_name = "系统"
    return SpaceFileOut(
        id=item.id,
        space_id=item.space_id,
        artifact_id=item.artifact_id,
        filename=item.filename,
        media_type=item.media_type,
        byte_size=int(item.byte_size),
        version_no=int(item.version_no),
        version_count=version_count,
        source_type=SpaceFileSource(item.source_type),
        producer_user_id=item.producer_user_id,
        producer_agent_id=item.producer_agent_id,
        producer_name=producer_name,
        run_id=item.run_id,
        message_seq=item.message_seq,
        change_summary=item.change_summary,
        available=available,
        created_at=item.create_time,
    )


async def list_space_files(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    source_type: SpaceFileSource | None = None,
    q: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[SpaceFileOut]:
    """查询空间群文件总览：通过 is_latest 索引直接分页返回每个文件名的最新版本。"""
    await get_active_space_and_member(db, space_id, actor_id)
    conds = [
        CollabFile.space_id == space_id,
        CollabFile.is_latest.is_(True),
        CollabFile.removed_at.is_(None),
        CollabFile.is_deleted == 0,
    ]
    if source_type is not None:
        conds.append(CollabFile.source_type == source_type.value)
    if q and q.strip():
        conds.append(func.lower(CollabFile.filename).like(f"%{q.strip().lower()}%"))

    latest_items = list(
        (await db.scalars(select(CollabFile).where(*conds).order_by(CollabFile.create_time.desc(), CollabFile.id.desc()).offset(offset).limit(limit))).all()
    )
    if not latest_items:
        return []
    filenames = sorted({item.filename for item in latest_items})
    version_counts = {
        str(fname): int(cnt)
        for fname, cnt in (
            await db.execute(
                select(CollabFile.filename, func.count(CollabFile.id))
                .where(
                    CollabFile.space_id == space_id,
                    CollabFile.filename.in_(filenames),
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
                .group_by(CollabFile.filename)
            )
        ).all()
    }
    ready_ids = await load_ready_artifact_ids_set(db, [item.artifact_id for item in latest_items])
    user_names, agent_names = await _resolve_producer_names(db, latest_items)
    return [
        _to_file_out(
            item,
            version_count=max(1, version_counts.get(item.filename, 1)),
            user_names=user_names,
            agent_names=agent_names,
            available=(item.artifact_id in ready_ids),
        )
        for item in latest_items
    ]


async def list_space_file_versions(
    db: AsyncSession,
    space_id: str,
    file_id: str,
    actor_id: int,
) -> list[SpaceFileOut]:
    """查询指定群文件同组历史版本链（v1..vN）。"""
    await get_active_space_and_member(db, space_id, actor_id)
    target = await db.scalar(
        select(CollabFile).where(
            CollabFile.id == file_id,
            CollabFile.space_id == space_id,
            CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群文件不存在")
    versions = list(
        (
            await db.scalars(
                select(CollabFile)
                .where(
                    CollabFile.space_id == space_id,
                    CollabFile.filename == target.filename,
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
                .order_by(CollabFile.version_no.asc(), CollabFile.id.asc())
            )
        ).all()
    )
    ready_ids = await load_ready_artifact_ids_set(db, [item.artifact_id for item in versions])
    user_names, agent_names = await _resolve_producer_names(db, versions)
    total = len(versions)
    return [
        _to_file_out(
            item,
            version_count=total,
            user_names=user_names,
            agent_names=agent_names,
            available=(item.artifact_id in ready_ids),
        )
        for item in versions
    ]


async def attach_space_files(
    db: AsyncSession,
    space_id: str,
    artifact_ids: Sequence[str],
    actor: Admin,
    *,
    redis_enabled: bool = False,
) -> list[SpaceFileOut]:
    """按统一 CollabSpace -> CollabFile -> Artifact 锁序将用户自有 READY 文件归档入群文件库并锁定保留期。"""
    space, _member = await get_active_space_and_member(db, space_id, actor.id)
    await _lock_space_row(db, space_id)
    await db.refresh(space)
    if space.is_deleted != 0:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法归档文件")
    unique_ids = list(dict.fromkeys(aid.strip() for aid in artifact_ids if aid.strip()))
    if not unique_ids:
        raise CustomException(status_code=422, custom_code=10004, detail="至少需要指定一个有效文件")
    artifacts_map = await load_owned_ready_artifacts_map(db, actor.id, unique_ids)
    if len(artifacts_map) != len(unique_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")

    created: list[CollabFile] = []
    for artifact_id in unique_ids:
        art = artifacts_map[artifact_id]
        record = await archive_artifact_to_space(
            db,
            space_id=space_id,
            artifact_id=art.id,
            filename=art.filename,
            media_type=art.media_type,
            byte_size=int(art.byte_size),
            source_type=SpaceFileSource.USER_UPLOAD,
            producer_user_id=actor.id,
            pin_retention=False,
            space_locked=True,
        )
        created.append(record)
        queue_space_event(
            db,
            space_id,
            "file.updated",
            payload={"file_id": record.id, "artifact_id": record.artifact_id, "filename": record.filename, "version_no": record.version_no},
            redis_enabled=redis_enabled,
        )
    pinned_ids = await pin_artifacts_retention_by_ids(db, unique_ids)
    if len(pinned_ids) != len(unique_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    filenames = sorted({item.filename for item in created})
    version_counts = {
        str(fname): int(cnt)
        for fname, cnt in (
            await db.execute(
                select(CollabFile.filename, func.count(CollabFile.id))
                .where(
                    CollabFile.space_id == space_id,
                    CollabFile.filename.in_(filenames),
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
                .group_by(CollabFile.filename)
            )
        ).all()
    }
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)
    user_names, agent_names = await _resolve_producer_names(db, created)
    return [
        _to_file_out(
            item,
            version_count=max(1, version_counts.get(item.filename, item.version_no)),
            user_names=user_names,
            agent_names=agent_names,
            available=True,
        )
        for item in created
    ]


async def delete_space_file(
    db: AsyncSession,
    space_id: str,
    file_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """从群文件库移除文件（仅上传者或空间 owner/admin 可操作），回退 is_latest 并按跨域引用计数释放保留期。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    await _lock_space_row(db, space_id)
    await db.refresh(space)
    if space.is_deleted != 0:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    target = await db.scalar(
        select(CollabFile).where(
            CollabFile.id == file_id,
            CollabFile.space_id == space_id,
            CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群文件不存在")
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    if not is_admin and target.producer_user_id != actor_id:
        raise CustomException(status_code=403, custom_code=10003, detail="仅上传者或空间管理员可移除该群文件")

    same_name_rows = list(
        (
            await db.scalars(
                select(CollabFile).where(
                    CollabFile.space_id == space_id,
                    CollabFile.filename == target.filename,
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
            )
        ).all()
    )
    fallback_id = plan_file_version_remove(
        [_to_space_version_entry(row) for row in same_name_rows],
        target_id=target.id,
    )

    removed_artifact_id = target.artifact_id
    target.removed_at = shanghai_now(naive=True)
    target.removed_by_user_id = actor_id
    target.is_latest = False
    if fallback_id is not None:
        for row in same_name_rows:
            if row.id == fallback_id:
                row.is_latest = True
                break
    await db.flush()

    still_retained = await find_space_retained_artifact_ids(db, [removed_artifact_id])
    await release_artifacts_retention(
        db,
        None,
        [removed_artifact_id],
        still_retained_ids=still_retained,
        settings=artifact_settings,
    )

    queue_space_event(
        db,
        space_id,
        "file.updated",
        payload={"file_id": target.id, "removed": True},
        redis_enabled=redis_enabled,
    )
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)


async def check_space_artifacts_access(
    db: AsyncSession,
    actor_id: int,
    artifact_ids: Sequence[str],
) -> set[str]:
    """零 N+1 批量校验跨用户产物是否通过有效协作空间群文件对 actor_id 可见。"""
    unique_ids = list(dict.fromkeys(artifact_ids))
    if not unique_ids:
        return set()
    rows = (
        await db.scalars(
            select(CollabFile.artifact_id)
            .join(CollabSpace, CollabSpace.id == CollabFile.space_id)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabFile.space_id)
            .where(
                CollabFile.artifact_id.in_(unique_ids),
                CollabFile.removed_at.is_(None),
                CollabFile.is_deleted == 0,
                CollabSpace.is_deleted == 0,
                CollabSpaceMember.user_id == actor_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
        )
    ).all()
    return set(rows)


async def list_run_visible_space_files(db: AsyncSession, run: AgentRun, *, limit: int = 200) -> list[CollabFile]:
    """返回本空间最新版本的有效可挂载共享群文件列表（排除底层已过期或缺失的产物，确保黑板与 /input 挂载语义一致）。"""
    if not run.space_id:
        return []
    space_exists = await db.scalar(select(CollabSpace.id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0))
    if space_exists is None:
        return []
    rows = list(
        (
            await db.scalars(
                select(CollabFile)
                .where(
                    CollabFile.space_id == run.space_id,
                    CollabFile.is_latest.is_(True),
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
                .order_by(CollabFile.create_time.desc(), CollabFile.id.desc())
                .limit(limit)
            )
        ).all()
    )
    if not rows:
        return []
    ready_ids = await load_ready_artifact_ids_set(db, [item.artifact_id for item in rows])
    return [item for item in rows if item.artifact_id in ready_ids]


async def list_run_scoped_space_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    """供产物域自动挂载本空间可见群文件至 /input 目录（非空间运行返回 None）。"""
    if not run.space_id:
        return None
    files = await list_run_visible_space_files(db, run)
    return [item.artifact_id for item in files]
