# -*- coding: utf-8 -*-
"""协作空间群文件薄层：成员权限校验、事件广播与跨成员授权。"""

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


def format_space_file_producer_name(item: CollabFile, user_names: dict[int, str], agent_names: dict[int, str], *, fallback_id: bool = False) -> str:
    if item.producer_agent_id is not None:
        if item.producer_agent_id in agent_names:
            return agent_names[item.producer_agent_id]
        if fallback_id:
            return f"智能体#{item.producer_agent_id}"
    if item.source_type in (SpaceFileSource.AGENT_GENERATED.value, SpaceFileSource.AUTOMATION_GENERATED.value) and (
        item.producer_agent_id is None or fallback_id
    ):
        return SPACE_ASSISTANT_NAME
    if item.producer_user_id is not None:
        return user_names.get(item.producer_user_id, f"用户#{item.producer_user_id}" if fallback_id else "系统")
    return "系统"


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
    ready = ready_ids if ready_ids is not None else await load_ready_artifact_ids_set(db, [i.artifact_id for i in rows])
    return [
        SpaceFileOut(
            id=i.id,
            space_id=i.space_id,
            artifact_id=i.artifact_id,
            filename=i.filename,
            media_type=i.media_type,
            byte_size=int(i.byte_size),
            version_no=int(i.version_no),
            version_count=fixed_count if fixed_count is not None else max(1, (version_counts or {}).get(i.filename, 1)),
            source_type=SpaceFileSource(i.source_type),
            producer_user_id=i.producer_user_id,
            producer_agent_id=i.producer_agent_id,
            producer_name=format_space_file_producer_name(i, user_names, agent_names),
            run_id=i.run_id,
            message_seq=i.message_seq,
            change_summary=i.change_summary,
            available=(i.artifact_id in ready),
            created_at=i.create_time,
        )
        for i in rows
    ]


async def list_space_files(
    db: AsyncSession, space_id: str, actor_id: int, *, source_type: SpaceFileSource | None = None, q: str | None = None, limit: int = 100, offset: int = 0
) -> list[SpaceFileOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    conds = [CollabFile.space_id == space_id, CollabFile.is_latest.is_(True), CollabFile.removed_at.is_(None), CollabFile.is_deleted == 0]
    if source_type is not None:
        conds.append(CollabFile.source_type == source_type.value)
    if q and q.strip():
        conds.append(func.lower(CollabFile.filename).like(f"%{q.strip().lower()}%"))
    rows = list(
        (await db.scalars(select(CollabFile).where(*conds).order_by(CollabFile.create_time.desc(), CollabFile.id.desc()).offset(offset).limit(limit))).all()
    )
    if not rows:
        return []
    return await _serialize_space_files(
        db, rows, version_counts=await load_version_counts_by_filename(db, _SPACE_FILE_SPEC, space_id, [i.filename for i in rows])
    )


async def list_space_file_versions(db: AsyncSession, space_id: str, file_id: str, actor_id: int) -> list[SpaceFileOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    _fn, versions = await list_versioned_file_chain(db, _SPACE_FILE_SPEC, scope_id=space_id, file_id=file_id, not_found_detail="群文件不存在")
    return await _serialize_space_files(db, versions, fixed_count=len(versions))


async def attach_space_files(db: AsyncSession, space_id: str, artifact_ids: Sequence[str], actor: Admin) -> list[SpaceFileOut]:
    space, _m = await get_active_space_and_member(db, space_id, actor.id)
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
    for aid in unique_ids:
        art = artifacts_map[aid]
        rec = await archive_artifact_to_space(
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
        created.append(rec)
        queue_space_event(
            db, space_id, "file.updated", payload={"file_id": rec.id, "artifact_id": rec.artifact_id, "filename": rec.filename, "version_no": rec.version_no}
        )
    if len(await pin_artifacts_retention_by_ids(db, unique_ids)) != len(unique_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    vcounts = await load_version_counts_by_filename(db, _SPACE_FILE_SPEC, space_id, [i.filename for i in created])
    await db.commit()
    await drain_space_events(db)
    return await _serialize_space_files(db, created, version_counts=vcounts, ready_ids={i.artifact_id for i in created})


async def delete_space_file(db: AsyncSession, space_id: str, file_id: str, actor_id: int, *, artifact_settings: ArtifactStorageSettings | None = None) -> None:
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
    queue_space_event(db, space_id, "file.updated", payload={"file_id": target.id, "removed": True})
    await db.commit()
    await drain_space_events(db)


async def check_space_artifacts_access(db: AsyncSession, actor_id: int, artifact_ids: Sequence[str]) -> set[str]:
    unique_ids = list(dict.fromkeys(artifact_ids))
    if not unique_ids:
        return set()
    return set(
        (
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
    )


async def list_run_visible_space_files(db: AsyncSession, run: AgentRun, *, limit: int = 200) -> list[CollabFile]:
    if not run.space_id or await db.scalar(select(CollabSpace.id).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0)) is None:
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
    ready = await load_ready_artifact_ids_set(db, [i.artifact_id for i in rows])
    return [i for i in rows if i.artifact_id in ready]


async def list_run_scoped_space_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    return None if not run.space_id else [i.artifact_id for i in await list_run_visible_space_files(db, run)]
