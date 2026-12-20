# -*- coding: utf-8 -*-
"""协作空间群文件薄层：成员权限校验、事件广播与跨成员授权（版本链与保留期已下沉至 artifacts.store）。"""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.space import SpaceFileSource, SpaceMemberRole
from app.core.settings import ArtifactStorageSettings
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.space import CollabFile, CollabSpace, CollabSpaceMember
from app.schemas.space import SpaceFileOut
from app.services.artifacts.access import load_owned_ready_artifacts_map, load_ready_artifact_ids_set
from app.services.artifacts.store import (
    VersionedFileSpec,
    archive_versioned_file,
    find_model_retained_artifact_ids,
    list_versioned_file_chain,
    load_version_counts_by_filename,
    lock_scope_row,
    pin_artifacts_retention_by_ids,
    remove_versioned_file,
    resolve_file_producer_names,
)
from app.services.spaces.service import SPACE_ASSISTANT_NAME, get_active_space_and_member
from app.services.spaces.streaming import drain_space_events, queue_space_event

_SPACE_FILE_SPEC = VersionedFileSpec(
    model=CollabFile,
    scope_column=CollabFile.space_id,
    scope_model=CollabSpace,
    reuse_removed_row=True,
    owner_scoped_retention=False,
    upload_summary_template="成员上传共享文件 {filename}（v{version_no}）",
    automation_summary_template="群自动任务产出 {filename}（v{version_no}）",
    agent_summary_template="智能体产出交付物 {filename}（v{version_no}）",
)


async def find_space_retained_artifact_ids(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    return await find_model_retained_artifact_ids(db, _SPACE_FILE_SPEC, artifact_ids)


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
    return await archive_versioned_file(
        db,
        _SPACE_FILE_SPEC,
        scope_id=space_id,
        artifact_id=artifact_id,
        filename=filename,
        media_type=media_type,
        byte_size=byte_size,
        source_type_value=source_type.value,
        producer_agent_id=producer_agent_id,
        run_id=run_id,
        change_summary=change_summary,
        extra_new_fields={"producer_user_id": producer_user_id},
        message_seq=message_seq,
        pin_retention=pin_retention,
        scope_locked=space_locked,
    )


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
    elif item.producer_agent_id is None and item.source_type in (SpaceFileSource.AGENT_GENERATED.value, SpaceFileSource.AUTOMATION_GENERATED.value):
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


async def _serialize_space_files(
    db: AsyncSession,
    rows: Sequence[CollabFile],
    *,
    version_counts: dict[str, int] | None = None,
    fixed_count: int | None = None,
    ready_ids: set[str] | None = None,
) -> list[SpaceFileOut]:
    user_names, agent_names = await resolve_file_producer_names(
        db,
        user_ids=[f.producer_user_id for f in rows if f.producer_user_id is not None],
        agent_ids=[f.producer_agent_id for f in rows if f.producer_agent_id is not None],
    )
    resolved_ready = ready_ids if ready_ids is not None else await load_ready_artifact_ids_set(db, [item.artifact_id for item in rows])
    return [
        _to_file_out(
            item,
            version_count=fixed_count if fixed_count is not None else max(1, (version_counts or {}).get(item.filename, 1)),
            user_names=user_names,
            agent_names=agent_names,
            available=(item.artifact_id in resolved_ready),
        )
        for item in rows
    ]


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
    await get_active_space_and_member(db, space_id, actor_id)
    conds = [CollabFile.space_id == space_id, CollabFile.is_latest.is_(True), CollabFile.removed_at.is_(None), CollabFile.is_deleted == 0]
    if source_type is not None:
        conds.append(CollabFile.source_type == source_type.value)
    if q and q.strip():
        conds.append(func.lower(CollabFile.filename).like(f"%{q.strip().lower()}%"))
    latest_items = list(
        (await db.scalars(select(CollabFile).where(*conds).order_by(CollabFile.create_time.desc(), CollabFile.id.desc()).offset(offset).limit(limit))).all()
    )
    if not latest_items:
        return []
    version_counts = await load_version_counts_by_filename(db, _SPACE_FILE_SPEC, space_id, [item.filename for item in latest_items])
    return await _serialize_space_files(db, latest_items, version_counts=version_counts)


async def list_space_file_versions(db: AsyncSession, space_id: str, file_id: str, actor_id: int) -> list[SpaceFileOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    _filename, versions = await list_versioned_file_chain(db, _SPACE_FILE_SPEC, scope_id=space_id, file_id=file_id, not_found_detail="群文件不存在")
    return await _serialize_space_files(db, versions, fixed_count=len(versions))


async def attach_space_files(
    db: AsyncSession,
    space_id: str,
    artifact_ids: Sequence[str],
    actor: Admin,
    *,
    redis_enabled: bool = False,
) -> list[SpaceFileOut]:
    space, _member = await get_active_space_and_member(db, space_id, actor.id)
    await lock_scope_row(db, CollabSpace, space_id)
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
    version_counts = await load_version_counts_by_filename(db, _SPACE_FILE_SPEC, space_id, [item.filename for item in created])
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)
    return await _serialize_space_files(db, created, version_counts=version_counts, ready_ids={item.artifact_id for item in created})


async def delete_space_file(
    db: AsyncSession,
    space_id: str,
    file_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    await lock_scope_row(db, CollabSpace, space_id)
    await db.refresh(space)
    if space.is_deleted != 0:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    target = await db.scalar(
        select(CollabFile).where(CollabFile.id == file_id, CollabFile.space_id == space_id, CollabFile.removed_at.is_(None), CollabFile.is_deleted == 0)
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群文件不存在")
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value) and target.producer_user_id != actor_id:
        raise CustomException(status_code=403, custom_code=10003, detail="仅上传者或空间管理员可移除该群文件")
    await remove_versioned_file(db, _SPACE_FILE_SPEC, scope_id=space_id, target=target, removed_by_user_id=actor_id, artifact_settings=artifact_settings)
    queue_space_event(db, space_id, "file.updated", payload={"file_id": target.id, "removed": True}, redis_enabled=redis_enabled)
    await db.commit()
    await drain_space_events(db, redis_enabled=redis_enabled)


async def check_space_artifacts_access(db: AsyncSession, actor_id: int, artifact_ids: Sequence[str]) -> set[str]:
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
    if not run.space_id:
        return []
    if await db.scalar(select(CollabSpace.id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0)) is None:
        return []
    rows = list(
        (
            await db.scalars(
                select(CollabFile)
                .where(CollabFile.space_id == run.space_id, CollabFile.is_latest.is_(True), CollabFile.removed_at.is_(None), CollabFile.is_deleted == 0)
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
    if not run.space_id:
        return None
    return [item.artifact_id for item in await list_run_visible_space_files(db, run)]
