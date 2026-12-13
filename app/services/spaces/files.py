# -*- coding: utf-8 -*-
"""协作空间群文件库：同名版本演进、私密文件隔离、一键公开与跨成员产物授权。"""

from __future__ import annotations

from collections.abc import Sequence
from uuid import uuid4

from fastapi import UploadFile
from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.space import SpaceFileSource, SpaceMemberRole, SpaceVisibility
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.space import CollabFile, CollabSpace, CollabSpaceMember
from app.schemas.space import SpaceFileOut
from app.services.artifacts.store import upload_user_artifacts
from app.services.spaces.streaming import publish_space_event


async def _lock_space_files(db: AsyncSession, space_id: str) -> None:
    """在 PostgreSQL 下使用事务级咨询锁串行化同空间群文件版本分配；SQLite 单写事务天然串行。"""
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext('space_file:' || :space_id))"),
            {"space_id": space_id},
        )


async def _require_active_member(db: AsyncSession, space_id: str, user_id: int) -> tuple[CollabSpace, CollabSpaceMember]:
    row = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(
                CollabSpace.id == space_id,
                CollabSpace.is_deleted == 0,
                CollabSpaceMember.user_id == user_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .limit(1)
        )
    ).first()
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return row[0], row[1]


async def _next_version_no(
    db: AsyncSession,
    space_id: str,
    filename: str,
    visibility: str,
    visible_to_user_id: int | None,
) -> int:
    conds = [
        CollabFile.space_id == space_id,
        CollabFile.filename == filename,
        CollabFile.visibility == visibility,
        CollabFile.is_deleted == 0,
    ]
    if visible_to_user_id is None:
        conds.append(CollabFile.visible_to_user_id.is_(None))
    else:
        conds.append(CollabFile.visible_to_user_id == visible_to_user_id)
    current = await db.scalar(select(func.max(CollabFile.version_no)).where(*conds))
    return int(current or 0) + 1


async def archive_artifact_to_space(
    db: AsyncSession,
    *,
    space_id: str,
    artifact_id: str,
    filename: str,
    media_type: str,
    byte_size: int,
    source_type: SpaceFileSource,
    visibility: SpaceVisibility = SpaceVisibility.SPACE_PUBLIC,
    visible_to_user_id: int | None = None,
    producer_user_id: int | None = None,
    producer_agent_id: int | None = None,
    run_id: str | None = None,
    message_seq: int | None = None,
    change_summary: str | None = None,
) -> CollabFile:
    """将底层 READY Artifact 登记入群文件库并原子分配同名递增版本号（同 artifact_id 在本空间幂等去重）。"""
    existing = await db.scalar(
        select(CollabFile).where(
            CollabFile.space_id == space_id,
            CollabFile.artifact_id == artifact_id,
            CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0,
        )
    )
    if existing is not None:
        return existing

    await _lock_space_files(db, space_id)
    target_user = visible_to_user_id if visibility == SpaceVisibility.PRIVATE_TO_TRIGGER else None
    version_no = await _next_version_no(db, space_id, filename, visibility.value, target_user)
    record = CollabFile(
        id=str(uuid4()),
        space_id=space_id,
        artifact_id=artifact_id,
        filename=filename,
        media_type=media_type,
        byte_size=int(byte_size),
        version_no=version_no,
        source_type=source_type.value,
        visibility=visibility.value,
        visible_to_user_id=target_user,
        producer_user_id=producer_user_id,
        producer_agent_id=producer_agent_id,
        run_id=run_id,
        message_seq=message_seq,
        change_summary=change_summary[:255] if change_summary else None,
        is_deleted=0,
        status=1,
    )
    db.add(record)
    await db.flush()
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
) -> SpaceFileOut:
    if item.producer_agent_id is not None and item.producer_agent_id in agent_names:
        producer_name = agent_names[item.producer_agent_id]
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
        visibility=SpaceVisibility(item.visibility),
        visible_to_user_id=item.visible_to_user_id,
        producer_user_id=item.producer_user_id,
        producer_agent_id=item.producer_agent_id,
        producer_name=producer_name,
        run_id=item.run_id,
        message_seq=item.message_seq,
        change_summary=item.change_summary,
        created_at=item.create_time,
    )


async def list_space_files(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    source_type: SpaceFileSource | None = None,
    q: str | None = None,
) -> list[SpaceFileOut]:
    """查询空间群文件总览：按文件名+可见性收敛最新版本，自动过滤他人 private_to_trigger 文件。"""
    await _require_active_member(db, space_id, actor_id)
    conds = [
        CollabFile.space_id == space_id,
        CollabFile.removed_at.is_(None),
        CollabFile.is_deleted == 0,
        or_(
            CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value,
            CollabFile.visible_to_user_id == actor_id,
        ),
    ]
    if source_type is not None:
        conds.append(CollabFile.source_type == source_type.value)
    if q and q.strip():
        conds.append(func.lower(CollabFile.filename).like(f"%{q.strip().lower()}%"))

    rows = list(
        (await db.scalars(select(CollabFile).where(*conds).order_by(CollabFile.version_no.desc(), CollabFile.create_time.desc(), CollabFile.id.desc()))).all()
    )
    if not rows:
        return []
    grouped: dict[tuple[str, str, int | None], list[CollabFile]] = {}
    for row in rows:
        key = (row.filename, row.visibility, row.visible_to_user_id)
        grouped.setdefault(key, []).append(row)
    latest_items = [group[0] for group in grouped.values()]
    latest_items.sort(key=lambda item: (item.create_time, item.id), reverse=True)
    user_names, agent_names = await _resolve_producer_names(db, latest_items)
    return [
        _to_file_out(
            item,
            version_count=len(grouped[(item.filename, item.visibility, item.visible_to_user_id)]),
            user_names=user_names,
            agent_names=agent_names,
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
    await _require_active_member(db, space_id, actor_id)
    target = await db.scalar(
        select(CollabFile).where(
            CollabFile.id == file_id,
            CollabFile.space_id == space_id,
            CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0,
            or_(
                CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                CollabFile.visible_to_user_id == actor_id,
            ),
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群文件不存在")
    conds = [
        CollabFile.space_id == space_id,
        CollabFile.filename == target.filename,
        CollabFile.visibility == target.visibility,
        CollabFile.removed_at.is_(None),
        CollabFile.is_deleted == 0,
    ]
    if target.visible_to_user_id is None:
        conds.append(CollabFile.visible_to_user_id.is_(None))
    else:
        conds.append(CollabFile.visible_to_user_id == target.visible_to_user_id)
    versions = list((await db.scalars(select(CollabFile).where(*conds).order_by(CollabFile.version_no.asc(), CollabFile.id.asc()))).all())
    user_names, agent_names = await _resolve_producer_names(db, versions)
    total = len(versions)
    return [_to_file_out(item, version_count=total, user_names=user_names, agent_names=agent_names) for item in versions]


async def upload_space_files(
    db: AsyncSession,
    space_id: str,
    files: list[UploadFile],
    actor: Admin,
    *,
    content_length: str | None = None,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> list[SpaceFileOut]:
    """直传文件至群文件库（复用纯 S3 上传管道并自动递增同名群文件版本号）。"""
    space, _member = await _require_active_member(db, space_id, actor.id)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法上传文件")
    uploaded = await upload_user_artifacts(
        db,
        files,
        actor.id,
        content_length=content_length,
        settings=settings,
    )
    created: list[CollabFile] = []
    for item in uploaded:
        record = await archive_artifact_to_space(
            db,
            space_id=space_id,
            artifact_id=str(item["id"]),
            filename=str(item["filename"]),
            media_type=str(item["media_type"]),
            byte_size=int(item["byte_size"]),
            source_type=SpaceFileSource.USER_UPLOAD,
            visibility=SpaceVisibility.SPACE_PUBLIC,
            producer_user_id=actor.id,
        )
        created.append(record)
    await db.commit()
    for record in created:
        await publish_space_event(
            space_id,
            "file.updated",
            payload={"file_id": record.id, "artifact_id": record.artifact_id, "filename": record.filename, "version_no": record.version_no},
            redis_enabled=redis_enabled,
        )
    user_names, agent_names = await _resolve_producer_names(db, created)
    return [_to_file_out(item, version_count=item.version_no, user_names=user_names, agent_names=agent_names) for item in created]


async def delete_space_file(
    db: AsyncSession,
    space_id: str,
    file_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    """从群文件库移除文件（仅上传者或空间 owner/admin 可操作）。"""
    _space, member = await _require_active_member(db, space_id, actor_id)
    target = await db.scalar(
        select(CollabFile).where(
            CollabFile.id == file_id,
            CollabFile.space_id == space_id,
            CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0,
            or_(
                CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                CollabFile.visible_to_user_id == actor_id,
            ),
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群文件不存在")
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    if not is_admin and target.producer_user_id != actor_id:
        raise CustomException(status_code=403, custom_code=10003, detail="仅上传者或空间管理员可移除该群文件")
    target.removed_at = shanghai_now(naive=True)
    target.removed_by_user_id = actor_id
    await db.commit()
    await publish_space_event(
        space_id,
        "file.updated",
        payload={"file_id": target.id, "removed": True},
        visibility=target.visibility,
        visible_to_user_id=target.visible_to_user_id,
        redis_enabled=redis_enabled,
    )


async def publish_space_file(
    db: AsyncSession,
    space_id: str,
    file_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> SpaceFileOut:
    """发起人审阅私密群文件后显式一键公开至全群。"""
    await _require_active_member(db, space_id, actor_id)
    target = await db.scalar(
        select(CollabFile).where(
            CollabFile.id == file_id,
            CollabFile.space_id == space_id,
            CollabFile.removed_at.is_(None),
            CollabFile.is_deleted == 0,
        )
    )
    if target is None or (target.visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value and target.visible_to_user_id != actor_id):
        raise CustomException(status_code=404, custom_code=10002, detail="群文件不存在")
    if target.visibility != SpaceVisibility.SPACE_PUBLIC.value:
        await _lock_space_files(db, space_id)
        target.version_no = await _next_version_no(db, space_id, target.filename, SpaceVisibility.SPACE_PUBLIC.value, None)
        target.visibility = SpaceVisibility.SPACE_PUBLIC.value
        target.visible_to_user_id = None
        await db.commit()
        await publish_space_event(
            space_id,
            "file.updated",
            payload={"file_id": target.id, "artifact_id": target.artifact_id, "filename": target.filename, "version_no": target.version_no, "published": True},
            redis_enabled=redis_enabled,
        )
    user_names, agent_names = await _resolve_producer_names(db, [target])
    return _to_file_out(target, version_count=target.version_no, user_names=user_names, agent_names=agent_names)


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
                or_(
                    CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                    CollabFile.visible_to_user_id == actor_id,
                ),
            )
        )
    ).all()
    return set(rows)


async def list_run_visible_space_files(db: AsyncSession, run: AgentRun) -> list[CollabFile]:
    """按运行可见性返回本空间最新版本的共享群文件列表（public 运行绝不自动挂载他人或本人私密文件）。"""
    if not run.space_id:
        return []
    space_exists = await db.scalar(select(CollabSpace.id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0))
    if space_exists is None:
        return []
    conds = [
        CollabFile.space_id == run.space_id,
        CollabFile.removed_at.is_(None),
        CollabFile.is_deleted == 0,
    ]
    if run.space_visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value:
        trigger_uid = run.triggered_by_user_id or run.owner_id
        conds.append(
            or_(
                CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                CollabFile.visible_to_user_id == trigger_uid,
            )
        )
    else:
        conds.append(CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value)

    rows = list(
        (await db.scalars(select(CollabFile).where(*conds).order_by(CollabFile.version_no.desc(), CollabFile.create_time.desc(), CollabFile.id.desc()))).all()
    )
    if not rows:
        return []
    grouped: dict[tuple[str, str, int | None], CollabFile] = {}
    for row in rows:
        key = (row.filename, row.visibility, row.visible_to_user_id)
        grouped.setdefault(key, row)
    latest_items = list(grouped.values())
    latest_items.sort(key=lambda item: (item.create_time, item.id), reverse=True)
    return latest_items


async def list_run_scoped_space_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    """供产物域自动挂载本空间可见群文件至 /input 目录（非空间运行返回 None）。"""
    if not run.space_id:
        return None
    files = await list_run_visible_space_files(db, run)
    return [item.artifact_id for item in files]
