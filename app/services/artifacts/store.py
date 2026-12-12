# -*- coding: utf-8 -*-
"""Artifact 领域唯一写入口与生命周期引擎：配额锁控、批量流式上传、两阶段晋升、跨域托管 API 与安全 GC。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import os
from pathlib import Path
import re
import time
from typing import Any
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import UploadFile
from loguru import logger
from sqlalchemy import delete, func, or_, select, union, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunEventType, RunState
from app.core.settings import ArtifactStorageSettings
import app.db.redis_client as redis_module
from app.models.artifact import Artifact, ArtifactOwnerLock, ArtifactSource
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage, RunArtifactRead
from app.schemas.artifact import ArtifactOut, ArtifactPreviewOut, ArtifactPreviewSheet
from app.services.artifacts.access import (
    can_access_result_source,
    can_read_artifact_run,
    filter_accessible_artifacts,
    get_owned_artifact,
)
from app.services.artifacts.blob import (
    DEFAULT_BLOB_NAMESPACE,
    BlobError,
    BlobIntegrityError,
    BlobNotFoundError,
    BlobStreamHandle,
    BlobTooLargeError,
    artifact_root,
    commit_temp_blob,
    delete_blob,
    iter_blob_gc_providers,
    list_old_local_blobs,
    old_blob_batches,
    open_blob_stream,
    prune_local_derived_cache,
    read_blob,
    stage_temp_stream,
    storage_path,
    using_s3,
    verify_blob_integrity,
    write_bytes_blob,
)
from app.services.artifacts.codecs import (
    GENERATED_MEDIA_TYPES,
    MAX_FILES,
    MAX_GENERATED_FILE_BYTES,
    PREVIEW_MEDIA_TYPES,
    UTF8_TEXT_MEDIA_TYPES,
    ArtifactConflictError,
    ArtifactError,
    ArtifactNotFoundError,
    ArtifactQuotaExceededError,
    ArtifactTooLargeError,
    ArtifactUnsupportedMediaError,
    ArtifactValidationError,
    PreviewDocument,
    artifact_read_max_bytes,
    scan_file,
    upload_max_bytes,
    validate_file,
)
from app.services.artifacts.context import (
    converge_turn_deliverable_items,
    load_read_source_artifact_ids,
    load_run_context_artifact_ids,
    resolve_agent_names,
)
from app.services.artifacts.derived import get_or_build_preview, read_paginated_text
from app.services.runs.hooks import register_run_completion_hook
from app.services.runs.lifecycle import TERMINAL_STATES, allocate_event_sequences
from app.services.runs.streaming.bus import notify_run_event

ORPHAN_GRACE_SECONDS = 3600
_PRUNE_REDIS_LOCK_KEY = "yp:lock:artifact_prune"
_PRUNE_REDIS_LOCK_TTL = 55


@dataclass(slots=True)
class UploadPayload:
    filename: str
    chunks: AsyncIterator[bytes]
    content_length: int | None = None


@dataclass(frozen=True, slots=True)
class ArtifactDetail:
    artifact: Artifact
    context_artifact_ids: list[str]
    read_source_artifact_ids: list[str]
    producer_name: str | None = None
    producer_thread_id: str | None = None


@dataclass(slots=True)
class ArtifactDownloadResult:
    artifact: Artifact
    not_modified: bool
    etag: str
    stream: BlobStreamHandle | None


@dataclass(frozen=True, slots=True)
class StagedPackageArtifact:
    artifact: Artifact
    local_path: Path | None


@dataclass(frozen=True, slots=True)
class ActiveArtifactRecord:
    id: str
    storage_key: str
    byte_size: int
    sha256: str


# ── 配额引擎（独立 ArtifactOwnerLock 行锁 + 覆盖索引 + 上传前无锁预检） ──


async def _active_owner_usage(db: AsyncSession, owner_id: int) -> tuple[int, int]:
    now = shanghai_now(naive=True)
    count, total = (
        await db.execute(
            select(func.count(Artifact.id), func.coalesce(func.sum(Artifact.byte_size), 0)).where(
                Artifact.owner_id == owner_id,
                Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            ),
        )
    ).one()
    return int(count or 0), int(total or 0)


async def precheck_owner_quota(
    db: AsyncSession,
    owner_id: int,
    *,
    add_count: int,
    add_bytes: int = 0,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    """无锁快路径配额预检，在写入大文件流前提前拦截超额请求。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    if active.owner_max_files < 1 or active.owner_max_bytes < 1:
        raise ArtifactValidationError("文件配额配置无效")
    count, total = await _active_owner_usage(db, owner_id)
    if count + add_count > active.owner_max_files or total + add_bytes > active.owner_max_bytes:
        raise ArtifactQuotaExceededError("文件数量或存储容量超过用户配额")


async def _lock_owner_quota(db: AsyncSession, owner_id: int) -> None:
    """锁定独立 yp_artifact_owner_lock 行，不争抢 Admin 主表行锁；兼容 SQLite/MySQL/PostgreSQL。"""
    locked = await db.scalar(select(ArtifactOwnerLock.owner_id).where(ArtifactOwnerLock.owner_id == owner_id).with_for_update())
    if locked is not None:
        return
    try:
        async with db.begin_nested():
            db.add(ArtifactOwnerLock(owner_id=owner_id))
            await db.flush()
    except IntegrityError:
        pass
    await db.scalar(select(ArtifactOwnerLock.owner_id).where(ArtifactOwnerLock.owner_id == owner_id).with_for_update())


async def enforce_owner_quota(
    db: AsyncSession,
    owner_id: int,
    *,
    add_count: int,
    add_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if active.owner_max_files < 1 or active.owner_max_bytes < 1:
        raise ArtifactValidationError("文件配额配置无效")
    owner_exists = await db.scalar(select(Admin.id).where(Admin.id == owner_id))
    if owner_exists is None:
        raise ArtifactValidationError("文件所有者不存在")
    await _lock_owner_quota(db, owner_id)
    count, total = await _active_owner_usage(db, owner_id)
    if count + add_count > active.owner_max_files or total + add_bytes > active.owner_max_bytes:
        raise ArtifactQuotaExceededError("文件数量或存储容量超过用户配额")


async def _cleanup_uncommitted_blob(
    root: Path,
    key: str,
    *,
    remote_attempted: bool,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    for path in (root / f".{key}.tmp", storage_path(root, key)):
        try:
            await asyncio.to_thread(path.unlink, True)
        except OSError as exc:
            logger.warning("未提交文件的本地清理失败：{}", type(exc).__name__)
    if remote_attempted:
        try:
            await delete_blob(root, key, settings=settings)
        except Exception as exc:
            logger.warning("未提交文件的对象清理失败：{}", type(exc).__name__)


# ── HTTP 框架无关上传与批量事务 ──


async def save_upload_payload(
    payload: UploadPayload,
    owner_id: int,
    root: Path,
    *,
    max_bytes: int | None = None,
    allow_csv: bool = True,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[Artifact, Path]:
    active = settings if settings is not None else ArtifactStorageSettings()
    limit = upload_max_bytes(active) if max_bytes is None else max_bytes
    filename = payload.filename or ""
    key = uuid4().hex
    remote_attempted = False
    try:
        try:
            staged = await stage_temp_stream(root, payload.chunks, max_bytes=limit, temp_key=key)
        except BlobTooLargeError as exc:
            raise ArtifactTooLargeError(str(exc)) from None
        if staged.byte_size == 0:
            raise ArtifactValidationError("文件不能为空")
        media_type = await asyncio.to_thread(validate_file, staged.temp_path, filename, allow_csv=allow_csv)
        await scan_file(staged.temp_path, settings=active)
        if active.retention_days < 1:
            raise ArtifactValidationError("文件保留天数必须大于零")
        if using_s3(active):
            remote_attempted = True
        final = await commit_temp_blob(root, staged.temp_path, key, settings=active)
        expires_at = shanghai_now(naive=True) + timedelta(days=active.retention_days)
        artifact = Artifact(
            id=str(uuid4()),
            owner_id=owner_id,
            filename=filename,
            media_type=media_type,
            byte_size=staged.byte_size,
            sha256=staged.sha256,
            storage_key=key,
            source=ArtifactOrigin.UPLOAD,
            state=ArtifactState.READY,
            is_deleted=0,
            status=1,
            expires_at=expires_at,
        )
        return artifact, final
    except BaseException:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        raise


async def _cleanup_failed_batch(saved: list[tuple[Artifact, Path]], root: Path, settings: ArtifactStorageSettings) -> None:
    for item, path in saved:
        try:
            await asyncio.to_thread(path.unlink, True)
        except OSError as exc:
            logger.warning("上传回滚后的本地清理失败：{}", type(exc).__name__)
        try:
            await delete_blob(root, item.storage_key, settings=settings)
        except Exception as exc:
            logger.warning("上传回滚后的对象清理失败：{}", type(exc).__name__)


async def upload_artifact_batch(
    db: AsyncSession,
    owner_id: int,
    payloads: Sequence[UploadPayload],
    *,
    settings: ArtifactStorageSettings | None = None,
) -> list[Artifact]:
    """批量上传门面：先预检配额，再流式校验落盘，最后加锁核配额原子提交；任一失败全批回滚清理。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    if not 1 <= len(payloads) <= MAX_FILES:
        raise ArtifactValidationError(f"每批只允许上传 1 到 {MAX_FILES} 个文件")
    estimated_bytes = sum(p.content_length for p in payloads if p.content_length and p.content_length > 0)
    await precheck_owner_quota(db, owner_id, add_count=len(payloads), add_bytes=estimated_bytes, settings=active)
    root = artifact_root(active)
    saved: list[tuple[Artifact, Path]] = []
    sem = asyncio.Semaphore(4)

    async def _save_one(payload: UploadPayload) -> tuple[Artifact, Path]:
        async with sem:
            return await save_upload_payload(payload, owner_id, root, settings=active)

    try:
        outcomes = await asyncio.gather(*(_save_one(payload) for payload in payloads), return_exceptions=True)
        first_error: BaseException | None = None
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                if first_error is None:
                    first_error = outcome
            else:
                saved.append(outcome)
        if first_error is not None:
            raise first_error
        await enforce_owner_quota(
            db,
            owner_id,
            add_count=len(saved),
            add_bytes=sum(item.byte_size for item, _ in saved),
            settings=active,
        )
        db.add_all([item for item, _ in saved])
        await db.commit()
    except BaseException:
        await db.rollback()
        await _cleanup_failed_batch(saved, root, active)
        raise
    return [item for item, _ in saved]


# ── 薄路由门面（HTTP v1/v2 共用） ──


async def get_artifact_detail(db: AsyncSession, artifact_id: str, owner_id: int) -> ArtifactDetail:
    item = await get_owned_artifact(db, artifact_id, owner_id)
    context_ids: list[str] = []
    read_source_ids: list[str] = []
    if item.source == ArtifactOrigin.GENERATED and item.run_id is not None:
        context_ids = (await load_run_context_artifact_ids(db, owner_id, [item.run_id])).get(item.run_id, [])
        read_source_ids = (await load_read_source_artifact_ids(db, owner_id, [item.id])).get(item.id, [])
    return ArtifactDetail(artifact=item, context_artifact_ids=context_ids, read_source_artifact_ids=read_source_ids)


async def list_run_artifacts_detail(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    include_children: bool = False,
) -> list[ArtifactDetail]:
    run = await db.get(AgentRun, run_id)
    if run is None or run.owner_id != owner_id or not await can_read_artifact_run(db, run, owner_id):
        raise ArtifactNotFoundError("运行不存在")
    now = shanghai_now(naive=True)
    items = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id == run_id,
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.create_time, Artifact.id)
            )
        ).all()
    )
    child_runs_by_id: dict[str, AgentRun] = {}
    child_items: list[Artifact] = []
    if include_children and run.parent_run_id is None:
        child_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.parent_run_id == run_id,
                        AgentRun.owner_id == owner_id,
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time, AgentRun.id)
                )
            ).all()
        )
        child_runs_by_id = {c.id: c for c in child_runs}
        if child_runs_by_id:
            child_items = list(
                (
                    await db.scalars(
                        select(Artifact)
                        .where(
                            Artifact.run_id.in_(child_runs_by_id),
                            Artifact.owner_id == owner_id,
                            Artifact.source == ArtifactOrigin.GENERATED,
                            Artifact.state == ArtifactState.READY,
                            Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                            Artifact.tool_result.is_(None),
                            Artifact.status == 1,
                            Artifact.is_deleted == 0,
                            or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                        )
                        .order_by(Artifact.create_time, Artifact.id)
                    )
                ).all()
            )

    all_items = [*items, *child_items]
    allowed_ids = await filter_accessible_artifacts(db, owner_id, all_items, check_run=False, check_result_source=True, check_validity=False)
    visible_pairs: list[tuple[Artifact, AgentRun | None]] = [
        (item, None) for item in items if item.id in allowed_ids
    ] + [
        (item, child_runs_by_id.get(item.run_id))
        for item in child_items
        if item.id in allowed_ids and item.run_id is not None
    ]
    if include_children and run.parent_run_id is None:
        visible_pairs = converge_turn_deliverable_items(run_id, visible_pairs)

    visible_run_ids = sorted({pair[0].run_id for pair in visible_pairs if pair[0].run_id is not None})
    context_by_run = await load_run_context_artifact_ids(db, owner_id, visible_run_ids)
    read_sources = await load_read_source_artifact_ids(db, owner_id, [pair[0].id for pair in visible_pairs])
    agent_names = await resolve_agent_names(
        db,
        [pair[1].agent_id for pair in visible_pairs if pair[1] is not None and pair[1].agent_id is not None],
    )
    results: list[ArtifactDetail] = []
    for item, child_run in visible_pairs:
        producer_name: str | None = None
        producer_thread_id: str | None = None
        if child_run is not None:
            producer_name = (
                agent_names.get(child_run.agent_id)
                if child_run.agent_id is not None
                else (child_run.display_name or "临时子代理")
            ) or (child_run.display_name or "子代理")
            producer_thread_id = child_run.thread_id
        results.append(
            ArtifactDetail(
                artifact=item,
                context_artifact_ids=context_by_run.get(item.run_id, []) if item.run_id else [],
                read_source_artifact_ids=read_sources.get(item.id, []),
                producer_name=producer_name,
                producer_thread_id=producer_thread_id,
            )
        )
    return results


async def get_artifact_preview(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[Artifact, PreviewDocument]:
    active = settings if settings is not None else ArtifactStorageSettings()
    item = await get_owned_artifact(db, artifact_id, owner_id)
    if item.media_type not in PREVIEW_MEDIA_TYPES:
        raise ArtifactUnsupportedMediaError("暂不支持该类型的预览，请下载原件查看")
    root = artifact_root(active)
    try:
        preview = await get_or_build_preview(
            root,
            item.storage_key,
            artifact_id=item.id,
            filename=item.filename,
            expected_sha256=item.sha256,
            expected_size=item.byte_size,
            media_type=item.media_type,
            max_bytes=artifact_read_max_bytes(active),
            settings=active,
        )
    except (BlobNotFoundError, BlobTooLargeError, BlobIntegrityError, OSError, BotoCoreError, ClientError) as exc:
        raise ArtifactNotFoundError("文件不存在") from exc
    return item, preview


def _etag_matches(if_none_match: str | None, expected_etag: str) -> bool:
    if not if_none_match:
        return False
    for raw_tag in if_none_match.split(","):
        tag = raw_tag.strip()
        if tag == "*":
            return True
        if tag.startswith("W/"):
            tag = tag[2:].strip()
        if tag == expected_etag:
            return True
    return False


async def open_artifact_download(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    byte_range: tuple[int, int] | None = None,
    if_none_match: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> ArtifactDownloadResult:
    """授权、SHA-256 核验并打开流式下载句柄（支持 ETag/304 与 HTTP Range）。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    item = await get_owned_artifact(db, artifact_id, owner_id)
    etag = f'"{item.sha256}"'
    root = artifact_root(active)
    max_bytes = artifact_read_max_bytes(active)
    try:
        if byte_range is None and _etag_matches(if_none_match, etag):
            await verify_blob_integrity(
                root,
                item.storage_key,
                expected_sha256=item.sha256,
                expected_size=item.byte_size,
                max_bytes=max_bytes,
                settings=active,
            )
            return ArtifactDownloadResult(artifact=item, not_modified=True, etag=etag, stream=None)
        stream = await open_blob_stream(
            root,
            item.storage_key,
            byte_range=byte_range,
            expected_sha256=item.sha256,
            expected_size=item.byte_size,
            max_bytes=max_bytes,
            settings=active,
        )
    except (BlobNotFoundError, BlobTooLargeError, BlobIntegrityError, OSError, BotoCoreError, ClientError) as exc:
        raise ArtifactNotFoundError("文件不存在") from exc
    except ValueError as exc:
        raise ArtifactValidationError(str(exc)) from exc
    return ArtifactDownloadResult(artifact=item, not_modified=False, etag=etag, stream=stream)


async def _has_active_run_referencing_artifact(db: AsyncSession, artifact_id: str, owner_id: int) -> bool:
    related_runs = union(
        select(Artifact.run_id.label("run_id")).where(Artifact.id == artifact_id, Artifact.run_id.is_not(None)),
        select(AgentRunMessage.run_id.label("run_id"))
        .join(AgentMessageAttachment, AgentMessageAttachment.message_id == AgentRunMessage.id)
        .where(AgentMessageAttachment.artifact_id == artifact_id),
        select(RunArtifactRead.run_id.label("run_id")).where(RunArtifactRead.source_artifact_id == artifact_id),
    )
    active = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.state.in_((RunState.RUNNING, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)),
            AgentRun.id.in_(related_runs),
        )
        .limit(1)
    )
    return active is not None


async def delete_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> str:
    """带活跃运行在用保护的逻辑撤销与尽力物理清理。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    item = await get_owned_artifact(db, artifact_id, owner_id, check_result_source=False)
    if item.source == ArtifactOrigin.SKILL_RESOURCE:
        raise ArtifactConflictError("Skill 包资源是不可变版本文件，不能单独删除")
    if await _has_active_run_referencing_artifact(db, item.id, owner_id):
        raise ArtifactConflictError("文件正在被未结束运行使用，请等待任务结束后再删除")
    storage_key = item.storage_key
    item.state = ArtifactState.DELETED
    item.is_deleted = 1
    await db.commit()
    try:
        await delete_blob(artifact_root(active), storage_key, settings=active)
    except (OSError, BotoCoreError, ClientError, BlobError) as exc:
        logger.warning("已撤销文件 {} 的访问，但文件清理失败：{}", artifact_id, type(exc).__name__)
    return artifact_id


# ── API v2 HTTP 门面（统一映射领域异常为 RFC 9457 CustomException） ──

_RANGE_HEADER_RE = re.compile(r"^bytes=(\d+)-(\d*)$")


def _raise_http_for_artifact_error(exc: Exception) -> None:
    if isinstance(exc, PermissionError):
        raise CustomException(status_code=403, custom_code=403, detail=str(exc)) from None
    if isinstance(exc, ArtifactNotFoundError):
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    if isinstance(exc, ArtifactConflictError):
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    if isinstance(exc, ArtifactUnsupportedMediaError):
        raise CustomException(status_code=415, custom_code=10006, detail=str(exc)) from None
    if isinstance(exc, ArtifactTooLargeError):
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    if isinstance(exc, (ArtifactValidationError, ArtifactError)):
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    raise exc


async def _iter_upload_chunks(upload: UploadFile) -> AsyncIterator[bytes]:
    try:
        while chunk := await upload.read(1024 * 1024):
            yield chunk
    finally:
        await upload.close()


def _parse_range_header(range_header: str | None) -> tuple[int, int] | None:
    if not range_header:
        return None
    matched = _RANGE_HEADER_RE.match(range_header.strip())
    if matched is None:
        raise CustomException(status_code=416, custom_code=10006, detail="Range 请求头格式无效")
    start = int(matched.group(1))
    end = int(matched.group(2)) if matched.group(2) else (1 << 62)
    if end < start:
        raise CustomException(status_code=416, custom_code=10006, detail="Range 请求区间无效")
    return start, end


def _serialize_artifact_detail(detail: ArtifactDetail) -> dict[str, Any]:
    data = ArtifactOut.model_validate(detail.artifact).model_dump(mode="json")
    if detail.artifact.source == ArtifactOrigin.GENERATED and detail.artifact.run_id is not None:
        data["context_artifact_ids"] = detail.context_artifact_ids
        data["read_source_artifact_ids"] = detail.read_source_artifact_ids
    data["producer_name"] = detail.producer_name
    data["producer_thread_id"] = detail.producer_thread_id
    return data


def _preview_document_to_out(preview: PreviewDocument) -> ArtifactPreviewOut:
    return ArtifactPreviewOut(
        artifact_id=preview.artifact_id,
        filename=preview.filename,
        media_type=preview.media_type,
        kind=preview.kind,
        content=preview.content,
        sheets=[ArtifactPreviewSheet(name=sheet.name, rows=sheet.rows) for sheet in preview.sheets],
        truncated=preview.truncated,
        notice=preview.notice,
    )


async def upload_user_artifacts(
    db: AsyncSession,
    files: list[UploadFile],
    owner_id: int,
    *,
    content_length: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> list[dict[str, Any]]:
    active = settings if settings is not None else ArtifactStorageSettings()
    if content_length is not None and content_length.isdecimal() and int(content_length) > MAX_FILES * upload_max_bytes(active) + 1024 * 1024:
        raise CustomException(status_code=413, custom_code=10005, detail="上传请求超过大小限制")
    payloads = [
        UploadPayload(filename=file.filename or "", chunks=_iter_upload_chunks(file), content_length=getattr(file, "size", None))
        for file in files
    ]
    try:
        saved = await upload_artifact_batch(db, owner_id, payloads, settings=active)
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    return [ArtifactOut.model_validate(item).model_dump(mode="json") for item in saved]


async def list_user_artifacts(
    db: AsyncSession,
    owner_id: int,
    *,
    source: ArtifactOrigin | None = None,
    run_id: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    now = shanghai_now(naive=True)
    conditions = [
        Artifact.owner_id == owner_id,
        Artifact.state == ArtifactState.READY,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.source != ArtifactOrigin.SKILL_RESOURCE,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if source is not None:
        conditions.append(Artifact.source == source)
    if run_id is not None:
        conditions.append(Artifact.run_id == run_id)
    total = int(await db.scalar(select(func.count(Artifact.id)).where(*conditions)) or 0)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(*conditions)
                .order_by(Artifact.create_time.desc(), Artifact.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    allowed_ids = await filter_accessible_artifacts(db, owner_id, rows, check_run=True, check_result_source=True, check_validity=False)
    visible = [item for item in rows if item.id in allowed_ids]
    generated = [item for item in visible if item.source == ArtifactOrigin.GENERATED and item.run_id is not None]
    run_ids = list(dict.fromkeys(item.run_id for item in generated if item.run_id is not None))
    context_map = await load_run_context_artifact_ids(db, owner_id, run_ids) if run_ids else {}
    read_source_map = await load_read_source_artifact_ids(db, owner_id, [item.id for item in generated]) if generated else {}
    serialized = [
        _serialize_artifact_detail(
            ArtifactDetail(
                artifact=item,
                context_artifact_ids=context_map.get(item.run_id, []) if item.run_id is not None else [],
                read_source_artifact_ids=read_source_map.get(item.id, []),
            )
        )
        for item in visible
    ]
    return {"items": serialized, "total": total, "page": page, "page_size": page_size}


async def list_run_generated_artifacts(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    include_children: bool = False,
) -> list[dict[str, Any]]:
    try:
        details = await list_run_artifacts_detail(db, run_id, owner_id, include_children=include_children)
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    return [_serialize_artifact_detail(detail) for detail in details]


async def list_runs_trajectory_artifacts(
    db: AsyncSession,
    run_ids: Sequence[str],
    owner_id: int,
    *,
    producer_names: Mapping[str, str | None] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """批量加载多条运行的可观测性轨迹产物（单次查询，保留 visibility/tool_result/producer_name）。"""
    unique_ids = list(dict.fromkeys(rid for rid in run_ids if rid))
    if not unique_ids:
        return {}
    now = shanghai_now(naive=True)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id.in_(unique_ids),
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.create_time, Artifact.id)
            )
        ).all()
    )
    if not rows:
        return {}
    allowed_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        rows,
        check_run=False,
        check_result_source=True,
        check_validity=False,
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in rows:
        if item.id not in allowed_ids or item.run_id is None:
            continue
        rid = str(item.run_id)
        grouped.setdefault(rid, []).append(
            {
                "artifact_id": str(item.id),
                "filename": str(item.filename or ""),
                "media_type": item.media_type,
                "byte_size": int(item.byte_size) if item.byte_size is not None else None,
                "run_id": rid,
                "visibility": item.visibility,
                "tool_result": dict(item.tool_result) if isinstance(item.tool_result, dict) else None,
                "producer_name": producer_names.get(rid) if producer_names is not None else None,
            }
        )
    return grouped


async def read_artifact_detail(db: AsyncSession, artifact_id: str, owner_id: int) -> dict[str, Any]:
    try:
        detail = await get_artifact_detail(db, artifact_id, owner_id)
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    return _serialize_artifact_detail(detail)


async def preview_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> ArtifactPreviewOut:
    try:
        _, preview = await get_artifact_preview(db, artifact_id, owner_id, settings=settings)
    except ArtifactUnsupportedMediaError as exc:
        _raise_http_for_artifact_error(exc)
    except ArtifactValidationError:
        logger.warning("文件预览解析失败：ArtifactValidationError")
        raise CustomException(status_code=422, custom_code=10006, detail="文件内容无法预览，请下载原件查看") from None
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    except Exception as exc:
        logger.warning("文件预览解析失败：{}", type(exc).__name__)
        raise CustomException(status_code=422, custom_code=10006, detail="文件内容无法预览，请下载原件查看") from None
    return _preview_document_to_out(preview)


async def open_owned_artifact_download(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    range_header: str | None = None,
    if_none_match: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> ArtifactDownloadResult:
    byte_range = _parse_range_header(range_header)
    try:
        return await open_artifact_download(
            db,
            artifact_id,
            owner_id,
            byte_range=byte_range,
            if_none_match=if_none_match,
            settings=settings,
        )
    except ArtifactValidationError as exc:
        raise CustomException(status_code=416, custom_code=10006, detail=str(exc)) from None
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    raise AssertionError("unreachable")


async def read_artifact_slice(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    offset: int = 0,
    limit: int = 16384,
    expected_sha256: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    """基于派生缓存 O(1) 分段切片读取 UTF-8 文本或 JSON 文件，支持可选 SHA-256 一致性校验。"""
    try:
        item = await get_owned_artifact(db, artifact_id, owner_id)
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    if expected_sha256 is not None and item.sha256 != expected_sha256:
        raise CustomException(status_code=409, custom_code=10003, detail="文件摘要不符，请刷新后重试")
    if item.media_type not in UTF8_TEXT_MEDIA_TYPES:
        raise CustomException(status_code=415, custom_code=10006, detail="仅支持 UTF-8 文本或 JSON 文件分段读取")
    active = settings if settings is not None else ArtifactStorageSettings()
    safe_limit = max(1, min(limit, 65536))
    try:
        sliced = await read_paginated_text(
            artifact_root(active),
            item.storage_key,
            expected_sha256=item.sha256,
            expected_size=item.byte_size,
            media_type=item.media_type,
            offset=offset,
            max_chars=safe_limit,
            max_bytes=artifact_read_max_bytes(active),
            settings=active,
        )
    except BlobIntegrityError:
        raise CustomException(status_code=409, custom_code=10003, detail="文件完整性校验失败") from None
    except (BlobNotFoundError, BlobTooLargeError, OSError, BotoCoreError, ClientError):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在") from None
    except UnicodeDecodeError:
        raise CustomException(status_code=415, custom_code=10006, detail="仅支持 UTF-8 文本或 JSON 文件分段读取") from None
    except ArtifactValidationError as exc:
        raise CustomException(status_code=415, custom_code=10006, detail=str(exc)) from None
    except ValueError as exc:
        if "偏移" in str(exc):
            raise CustomException(status_code=400, custom_code=10006, detail="切片起始偏移超出文件长度") from None
        raise CustomException(status_code=415, custom_code=10006, detail="仅支持 UTF-8 文本或 JSON 文件分段读取") from None
    complete = not sliced.has_more
    fragment_format = "json" if item.media_type == "application/json" else "text"
    return {
        "artifact_id": item.id,
        "sha256": item.sha256,
        "offset": sliced.offset,
        "end_offset": sliced.end_offset,
        "next_offset": sliced.next_offset,
        "total_characters": sliced.total_chars,
        "saved_bytes": item.byte_size,
        "text_fragment": sliced.text_fragment,
        "fragment_format": fragment_format,
        "complete": complete,
        "notice": "" if complete else "结果已分段展示，请按 next_offset 继续读取后续内容",
        "source": dict(item.tool_result) if isinstance(item.tool_result, dict) else None,
    }


async def delete_user_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    try:
        await delete_owned_artifact(db, artifact_id, owner_id, settings=settings)
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)


# ── 跨领域专用最小化 API（供 skills / tools / harness / delegation / cli） ──


async def stage_immutable_package_artifact(
    db: AsyncSession,
    owner_id: int,
    filename: str,
    payload: bytes,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> StagedPackageArtifact:
    """供 skills 域托管不可变版本 ZIP 包，由 artifacts 统一核配额、落盘并构造 Artifact。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    with db.no_autoflush:
        await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=len(payload), settings=active)
    root = artifact_root(active)
    key = uuid4().hex
    digest = hashlib.sha256(payload).hexdigest()
    local_path: Path | None = None
    try:
        local_path = await write_bytes_blob(root, key, payload, settings=active)
    except BaseException:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=using_s3(active), settings=active)
        raise
    artifact = Artifact(
        id=str(uuid4()),
        owner_id=owner_id,
        filename=filename,
        media_type="application/zip",
        byte_size=len(payload),
        sha256=digest,
        storage_key=key,
        source=ArtifactOrigin.SKILL_RESOURCE,
        state=ArtifactState.READY,
        expires_at=None,
        status=1,
        is_deleted=0,
    )
    return StagedPackageArtifact(artifact=artifact, local_path=None if using_s3(active) else local_path)


async def cleanup_staged_package_artifact(
    staged: StagedPackageArtifact | None,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    if staged is None:
        return
    active = settings if settings is not None else ArtifactStorageSettings()
    root = artifact_root(active)
    if staged.local_path is not None:
        try:
            await asyncio.to_thread(staged.local_path.unlink, True)
        except OSError:
            pass
    try:
        await delete_blob(root, staged.artifact.storage_key, settings=active)
    except Exception:
        pass


async def read_immutable_package_bytes(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    max_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> bytes:
    active = settings if settings is not None else ArtifactStorageSettings()
    item = await db.get(Artifact, artifact_id)
    if (
        item is None
        or item.owner_id != owner_id
        or item.source != ArtifactOrigin.SKILL_RESOURCE
        or item.state != ArtifactState.READY
        or item.is_deleted != 0
        or item.status != 1
    ):
        raise ValueError("Skill 包资源不可用或已失效")
    try:
        return await read_blob(
            artifact_root(active),
            item.storage_key,
            max_bytes=max_bytes,
            expected_sha256=item.sha256,
            expected_size=item.byte_size,
            settings=active,
        )
    except BlobIntegrityError:
        raise ValueError("Skill 包完整性校验失败") from None
    except (BlobError, OSError, BotoCoreError, ClientError):
        raise ValueError("Skill 包正文暂不可读，请稍后重试") from None


async def revoke_immutable_package_artifacts(
    db: AsyncSession,
    artifact_ids: Sequence[str],
    owner_id: int,
) -> list[str]:
    if not artifact_ids:
        return []
    storage_keys = list(
        (
            await db.scalars(
                select(Artifact.storage_key).where(
                    Artifact.id.in_(artifact_ids),
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.SKILL_RESOURCE,
                )
            )
        ).all()
    )
    await db.execute(
        update(Artifact)
        .where(
            Artifact.id.in_(artifact_ids),
            Artifact.owner_id == owner_id,
            Artifact.source == ArtifactOrigin.SKILL_RESOURCE,
        )
        .values(state=ArtifactState.DELETED, is_deleted=1)
    )
    return storage_keys


async def cleanup_revoked_blobs(
    storage_keys: Sequence[str],
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    if not storage_keys:
        return
    active = settings if settings is not None else ArtifactStorageSettings()
    root = artifact_root(active)
    for key in storage_keys:
        try:
            await delete_blob(root, key, settings=active)
        except Exception:
            pass


async def stage_generated_artifact(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    lease_token: str,
    filename: str,
    data: bytes,
    root: Path,
    *,
    tool_result: dict[str, Any] | None = None,
    replace_pending: bool = False,
    visibility: ArtifactVisibility = ArtifactVisibility.DELIVERABLE,
    source_path: str | None = None,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> Artifact:
    active = settings if settings is not None else ArtifactStorageSettings()
    suffix = Path(filename).suffix.lower()
    if suffix not in GENERATED_MEDIA_TYPES or len(filename) > 120:
        raise ArtifactValidationError("生成文件格式不支持或文件名超过 120 字符")
    if not data or len(data) > MAX_GENERATED_FILE_BYTES:
        raise ArtifactValidationError("生成文件为空或超过 10 MiB")
    publication_key = "model-file-" + hashlib.sha256(filename.encode("utf-8")).hexdigest()
    digest = hashlib.sha256(data).hexdigest()

    async def existing_artifact() -> Artifact | None:
        async with sessions() as db:
            item = await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key))
            if item is not None and tool_result is not None:
                if (
                    item.owner_id != owner_id
                    or item.status != 1
                    or item.is_deleted != 0
                    or (item.expires_at is not None and item.expires_at <= shanghai_now(naive=True))
                    or not await can_access_result_source(db, run_id, owner_id, tool_result)
                ):
                    raise ArtifactValidationError("结果引用已失效")
            return item

    target_state = ArtifactState.READY if tool_result is not None else ArtifactState.PENDING
    existing = await existing_artifact()
    if existing is not None:
        can_replace = (
            replace_pending
            and existing.state == ArtifactState.PENDING
            and target_state == ArtifactState.PENDING
            and existing.tool_result is None
            and tool_result is None
            and existing.filename == filename
        )
        if (
            existing.sha256 == digest
            and existing.filename == filename
            and existing.state == target_state
            and existing.tool_result == tool_result
            and existing.visibility == visibility.value
            and (source_path is None or existing.source_path == source_path)
        ):
            return existing
        if not can_replace:
            raise ArtifactValidationError("同名生成文件内容冲突")

    key = uuid4().hex
    temporary = root / f".{key}.tmp"
    remote_attempted = False
    try:
        def _write_tmp() -> None:
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)

        await asyncio.to_thread(_write_tmp)
        media_type = await asyncio.to_thread(validate_file, temporary, filename, generated=True)
        await scan_file(temporary, settings=active)
        if using_s3(active):
            remote_attempted = True
        await commit_temp_blob(root, temporary, key, settings=active)

        published_sequence = None
        replaced_storage_key = None
        async with sessions.begin() as db:
            run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id).with_for_update())
            now = shanghai_now(naive=True)
            if (
                run is None
                or run.owner_id != owner_id
                or run.state != RunState.RUNNING
                or run.lease_token != lease_token
                or run.lease_expires_at is None
                or run.lease_expires_at <= now
            ):
                raise ArtifactValidationError("运行授权已失效")
            reads = (
                await db.scalars(
                    select(RunArtifactRead.source_artifact_id)
                    .where(RunArtifactRead.run_id == run_id, RunArtifactRead.owner_id == owner_id)
                    .order_by(RunArtifactRead.id),
                )
            ).all()
            source_ids = list(dict.fromkeys(reads))
            current_existing = (
                await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key).with_for_update())
                if replace_pending and tool_result is None
                else None
            )
            if current_existing is not None:
                if (
                    current_existing.owner_id != owner_id
                    or current_existing.state != ArtifactState.PENDING
                    or current_existing.tool_result is not None
                    or current_existing.filename != filename
                    or current_existing.is_deleted != 0
                    or current_existing.status != 1
                ):
                    raise ArtifactValidationError("同名生成文件内容冲突")
                delta_bytes = len(data) - current_existing.byte_size
                if delta_bytes > 0:
                    await enforce_owner_quota(db, owner_id, add_count=0, add_bytes=delta_bytes, settings=active)
                replaced_storage_key = current_existing.storage_key
                current_existing.media_type = media_type
                current_existing.byte_size = len(data)
                current_existing.sha256 = digest
                current_existing.storage_key = key
                current_existing.visibility = visibility.value
                if source_path is not None:
                    current_existing.source_path = source_path
                current_existing.expires_at = now + timedelta(hours=1)
                await db.execute(delete(ArtifactSource).where(ArtifactSource.target_artifact_id == current_existing.id))
                artifact = current_existing
            else:
                if tool_result is not None:
                    if not await can_read_artifact_run(db, run, owner_id) or not await can_access_result_source(db, run_id, owner_id, tool_result):
                        raise ArtifactValidationError("结果来源授权已失效")
                    count = await db.scalar(select(func.count(Artifact.id)).where(Artifact.run_id == run_id, Artifact.tool_result.is_not(None)))
                    if (count or 0) >= active.mcp_result_max_per_run or active.retention_days < 1:
                        raise ArtifactValidationError("本轮结果数量或保留期限配置不允许继续保存")
                await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=len(data), settings=active)
                artifact = Artifact(
                    id=str(uuid4()),
                    owner_id=owner_id,
                    run_id=run_id,
                    publication_key=publication_key,
                    filename=filename,
                    media_type=media_type,
                    byte_size=len(data),
                    sha256=digest,
                    storage_key=key,
                    tool_result=tool_result,
                    source=ArtifactOrigin.GENERATED,
                    visibility=visibility.value,
                    source_path=source_path,
                    state=target_state,
                    expires_at=now + (timedelta(days=active.retention_days) if tool_result is not None else timedelta(hours=1)),
                    is_deleted=0,
                    status=1,
                )
                db.add(artifact)
                await db.flush()
            if tool_result is not None:
                updated = await db.execute(
                    update(AgentRun)
                    .where(
                        AgentRun.id == run_id,
                        AgentRun.state == RunState.RUNNING,
                        AgentRun.lease_token == lease_token,
                        AgentRun.version == run.version,
                        AgentRun.lease_expires_at > shanghai_now(naive=True),
                    )
                    .values(version=run.version + 1)
                    .execution_options(synchronize_session=False)
                )
                if updated.rowcount != 1:
                    raise ArtifactValidationError("运行或结果发布竞争，完整响应尚未发布")
                published_sequence = await allocate_event_sequences(db, run_id, 1)
                db.add(
                    AgentRunEvent(
                        run_id=run_id,
                        sequence=published_sequence,
                        protocol_version=1,
                        event_type=RunEventType.ARTIFACT_PUBLISHED,
                        state=RunState.RUNNING,
                        artifact_id=artifact.id,
                    )
                )
            db.add_all(
                [
                    ArtifactSource(target_artifact_id=artifact.id, source_artifact_id=source_id, run_id=run_id, owner_id=owner_id, position=position)
                    for position, source_id in enumerate(source_ids)
                ]
            )
        if replaced_storage_key is not None and replaced_storage_key != key:
            await _cleanup_uncommitted_blob(root, replaced_storage_key, remote_attempted=using_s3(active), settings=active)
        if published_sequence is not None:
            await notify_run_event(run_id, published_sequence, redis_enabled=redis_enabled)
        return artifact
    except IntegrityError:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        existing = await existing_artifact()
        if (
            existing is not None
            and existing.sha256 == digest
            and existing.filename == filename
            and existing.state == target_state
            and existing.tool_result == tool_result
        ):
            return existing
        raise ArtifactValidationError("同名生成文件内容冲突") from None
    except BaseException:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        raise


async def withdraw_pending_artifact(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    artifact_id: str,
) -> tuple[str, str]:
    """撤回本轮待发布 PENDING 产物，返回 (filename, storage_key) 供事务提交后删除物理正文。"""
    item = await db.scalar(
        select(Artifact).where(
            Artifact.id == artifact_id,
            Artifact.run_id == run_id,
            Artifact.owner_id == owner_id,
            Artifact.source == ArtifactOrigin.GENERATED,
            Artifact.state == ArtifactState.PENDING,
            Artifact.tool_result.is_(None),
            Artifact.is_deleted == 0,
            Artifact.status == 1,
        )
    )
    if item is None:
        raise ArtifactNotFoundError("未找到本轮可撤回的待发布交付文件（仅支持删除本轮 PENDING 状态生成产物）")
    storage_key = item.storage_key
    filename = item.filename
    await db.execute(delete(ArtifactSource).where(ArtifactSource.target_artifact_id == item.id))
    await db.delete(item)
    return filename, storage_key


async def read_tool_result_page(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    offset: int = 0,
    max_chars: int = 8000,
    expected_sha256: str | None = None,
    run_id: str | None = None,
    max_bytes: int | None = None,
    max_bytes_resolver: Callable[[str | None], int] | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    """O(1) 缓存分页读取超大工具结果快照，每次读取均复核权限、状态与 C 级 SHA-256 摘要。"""
    if type(offset) is not int or offset < 0:
        raise ValueError("结果偏移无效")
    if type(max_chars) is not int or not 1 <= max_chars <= 16000:
        raise ValueError("单页字符数必须在 1 至 16000 之间")

    async def _is_readable(art: Artifact | None) -> bool:
        return bool(
            art is not None
            and art.owner_id == owner_id
            and art.tool_result is not None
            and art.state == ArtifactState.READY
            and art.status == 1
            and art.is_deleted == 0
            and (art.expires_at is None or art.expires_at > shanghai_now(naive=True))
            and (run_id is None or art.run_id == run_id)
            and await can_access_result_source(db, art.run_id, owner_id, art.tool_result)
        )

    item = await db.scalar(select(Artifact).where(Artifact.id == artifact_id, Artifact.owner_id == owner_id))
    if not await _is_readable(item):
        raise ValueError("结果不存在、已过期或不属于当前运行")
    assert item is not None
    digest = item.sha256
    if expected_sha256 is not None and expected_sha256 != digest:
        raise ValueError("结果摘要不匹配，请重新获取引用")
    active = settings if settings is not None else ArtifactStorageSettings()
    if max_bytes_resolver is not None:
        limit = max_bytes_resolver(item.tool_result.get("tool_kind"))
    elif max_bytes is not None:
        limit = max_bytes
    else:
        limit = artifact_read_max_bytes(active)
    try:
        sliced = await read_paginated_text(
            artifact_root(active),
            item.storage_key,
            expected_sha256=digest,
            expected_size=item.byte_size,
            media_type=item.media_type,
            offset=offset,
            max_chars=max_chars,
            max_bytes=limit,
            settings=active,
        )
    except BlobIntegrityError:
        raise ValueError("结果文件不完整，请核实来源") from None
    except ValueError as exc:
        if "偏移" in str(exc):
            raise ValueError("结果偏移超出范围") from None
        raise ValueError("结果正文不可用或超过当前读取预算，请重新核实引用") from None
    except Exception:
        raise ValueError("结果正文不可用或超过当前读取预算，请重新核实引用") from None

    await db.refresh(item)
    if not await _is_readable(item):
        raise ValueError("结果读取期间已过期或撤销")
    if item.sha256 != digest:
        raise ValueError("结果文件不完整，请核实来源")

    is_json = item.media_type == "application/json"
    return {
        "artifact_id": item.id,
        "sha256": digest,
        "total_characters": sliced.total_chars,
        "saved_bytes": item.byte_size,
        "offset": sliced.offset,
        "end_offset": sliced.end_offset,
        "next_offset": sliced.next_offset,
        "text_fragment": sliced.text_fragment,
        "fragment_format": "json_text_fragment" if is_json else "plain_text_fragment",
        "complete": not sliced.has_more,
        "source": item.tool_result,
        "notice": (
            "按 next_offset 连续拼接 text_fragment 至结尾后再解析完整 JSON。只读过部分时不能作全量结论。"
            if is_json
            else "按 next_offset 连续拼接 text_fragment 至结尾可读取完整文本输出。只读过部分时不能作全量结论。"
        ),
    }


async def resolve_owned_artifact_names(db: AsyncSession, owner_id: int, artifact_ids: Sequence[str]) -> dict[str, str]:
    """零 N+1 批量解析有效附件/产物展示名称（供 tools/approval 富化动作）。"""
    unique_ids = list(dict.fromkeys(aid for aid in artifact_ids if isinstance(aid, str) and aid))
    if not unique_ids:
        return {}
    now = shanghai_now(naive=True)
    rows = (
        await db.execute(
            select(Artifact.id, Artifact.filename).where(
                Artifact.id.in_(unique_ids),
                Artifact.owner_id == owner_id,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            )
        )
    ).all()
    return {row.id: row.filename for row in rows}


async def list_pending_filenames_by_runs(db: AsyncSession, owner_id: int, run_ids: Sequence[str]) -> dict[str, list[str]]:
    """供 harness/context 查询未完成轮次的暂存交付文件名。"""
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(Artifact.run_id, Artifact.filename)
            .where(
                Artifact.run_id.in_(run_ids),
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.state == ArtifactState.PENDING,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
            )
            .order_by(Artifact.create_time, Artifact.id)
        )
    ).all()
    by_run: dict[str, list[str]] = {}
    for run_id, filename in rows:
        if run_id is None:
            continue
        bucket = by_run.setdefault(run_id, [])
        if filename not in bucket:
            bucket.append(filename)
    return by_run


async def sync_pending_workspace_artifacts(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    lease_token: str,
    source_path: str,
    data: bytes,
    root: Path,
    *,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> list[str]:
    """同轮内修改已暂存为 PENDING 交付物的工作区源文件时，自动刷新暂存快照以消除陈旧交付。"""
    if not source_path or not data or len(data) > MAX_GENERATED_FILE_BYTES:
        return []
    async with sessions() as db:
        pending = list(
            (
                await db.scalars(
                    select(Artifact).where(
                        Artifact.run_id == run_id,
                        Artifact.owner_id == owner_id,
                        Artifact.source == ArtifactOrigin.GENERATED,
                        Artifact.state == ArtifactState.PENDING,
                        Artifact.source_path == source_path,
                        Artifact.tool_result.is_(None),
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                    )
                )
            ).all()
        )
    if not pending:
        return []
    refreshed: list[str] = []
    for item in pending:
        try:
            await stage_generated_artifact(
                sessions,
                run_id,
                owner_id,
                lease_token,
                item.filename,
                data,
                root,
                replace_pending=True,
                visibility=ArtifactVisibility(item.visibility or ArtifactVisibility.DELIVERABLE.value),
                source_path=source_path,
                settings=settings,
                redis_enabled=redis_enabled,
            )
            refreshed.append(item.filename)
        except ArtifactValidationError:
            continue
    return refreshed


async def list_session_files_overview(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
) -> list[dict[str, Any]]:
    """汇总当前会话的全部最新正式交付物（按文件名去重并统计版本数）与上传附件。"""
    runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.session_id == session_id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )
    if not runs:
        return []
    runs_by_id = {r.id: r for r in runs}
    run_ids = list(runs_by_id)
    now = shanghai_now(naive=True)

    generated_rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id.in_(run_ids),
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.READY,
                    Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                    Artifact.tool_result.is_(None),
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.create_time, Artifact.id)
            )
        ).all()
    )
    allowed_gen_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        generated_rows,
        check_run=False,
        check_result_source=True,
        check_validity=False,
    )
    visible_gen = [item for item in generated_rows if item.id in allowed_gen_ids]

    upload_rows = list(
        (
            await db.execute(
                select(Artifact, AgentRun.id.label("run_id"))
                .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
                .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
                .where(
                    AgentRun.id.in_(run_ids),
                    AgentRun.owner_id == owner_id,
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.UPLOAD,
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.create_time.desc(), Artifact.id.desc())
            )
        ).all()
    )

    agent_names = await resolve_agent_names(
        db,
        [r.agent_id for r in runs if r.parent_run_id is not None and r.agent_id is not None],
    )

    # 正式交付物按文件名聚合版本，呈现最新版本
    gen_by_name: dict[str, list[Artifact]] = {}
    for item in visible_gen:
        gen_by_name.setdefault(item.filename, []).append(item)
    deliverable_entries: list[dict[str, Any]] = []
    for filename, versions in gen_by_name.items():
        latest = versions[-1]
        owner_run = runs_by_id.get(latest.run_id or "")
        if owner_run is None or owner_run.parent_run_id is None:
            producer_name = "主控助手"
            producer_thread_id = None
        else:
            producer_name = (
                agent_names.get(owner_run.agent_id)
                if owner_run.agent_id is not None
                else (owner_run.display_name or "临时子代理")
            ) or (owner_run.display_name or "子代理")
            producer_thread_id = owner_run.thread_id
        deliverable_entries.append(
            {
                "artifact_id": latest.id,
                "filename": filename,
                "media_type": latest.media_type,
                "byte_size": latest.byte_size,
                "source": ArtifactOrigin.GENERATED,
                "visibility": ArtifactVisibility(latest.visibility or ArtifactVisibility.DELIVERABLE.value),
                "available": True,
                "run_id": latest.run_id,
                "producer_name": producer_name,
                "producer_thread_id": producer_thread_id,
                "version_count": len(versions),
                "created_at": latest.create_time,
            }
        )
    deliverable_entries.sort(key=lambda entry: (entry["created_at"], entry["artifact_id"]), reverse=True)

    seen_uploads: set[str] = set()
    upload_entries: list[dict[str, Any]] = []
    for art, upload_run_id in upload_rows:
        if art.id in seen_uploads:
            continue
        seen_uploads.add(art.id)
        upload_entries.append(
            {
                "artifact_id": art.id,
                "filename": art.filename,
                "media_type": art.media_type,
                "byte_size": art.byte_size,
                "source": ArtifactOrigin.UPLOAD,
                "visibility": ArtifactVisibility.DELIVERABLE,
                "available": True,
                "run_id": upload_run_id,
                "producer_name": "用户上传",
                "producer_thread_id": None,
                "version_count": 1,
                "created_at": art.create_time,
            }
        )
    return [*deliverable_entries, *upload_entries]


async def list_ready_deliverables_by_runs(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, list[dict[str, Any]]]:
    """供 sessions/delegation 汇总子代理已发布交付物（含类型、体积与可见范围元信息）。"""
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(Artifact.run_id, Artifact.id, Artifact.filename, Artifact.media_type, Artifact.byte_size, Artifact.visibility)
            .where(
                Artifact.run_id.in_(run_ids),
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.state == ArtifactState.READY,
                Artifact.is_deleted == 0,
            )
            .order_by(Artifact.create_time, Artifact.id)
        )
    ).all()
    by_run: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if row.run_id is not None:
            by_run.setdefault(row.run_id, []).append(
                {
                    "artifact_id": row.id,
                    "filename": row.filename,
                    "media_type": row.media_type,
                    "byte_size": int(row.byte_size or 0),
                    "visibility": row.visibility or ArtifactVisibility.DELIVERABLE.value,
                }
            )
    return by_run


async def iter_active_artifact_records(
    sessions: async_sessionmaker[AsyncSession],
    *,
    batch_size: int = 100,
) -> AsyncIterator[list[ActiveArtifactRecord]]:
    """供 CLI 迁移脚本分批读取有效文件记录，避免外部直接导入 Artifact ORM。"""
    last_id = ""
    while True:
        async with sessions() as db:
            rows = (
                await db.execute(
                    select(Artifact.id, Artifact.storage_key, Artifact.byte_size, Artifact.sha256)
                    .where(
                        Artifact.id > last_id,
                        Artifact.state == ArtifactState.READY,
                        Artifact.is_deleted == 0,
                        or_(Artifact.expires_at.is_(None), Artifact.expires_at > shanghai_now(naive=True)),
                    )
                    .order_by(Artifact.id)
                    .limit(batch_size)
                )
            ).all()
        if not rows:
            return
        yield [ActiveArtifactRecord(id=r.id, storage_key=r.storage_key, byte_size=r.byte_size, sha256=r.sha256) for r in rows]
        last_id = rows[-1].id


# ── Run 完成原子晋升钩子（彻底解除 runs/lifecycle -> Artifact 侵入） ──


async def promote_pending_run_artifacts(
    db: AsyncSession,
    run: AgentRun,
    completed_at: datetime,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    pending = (
        await db.scalars(
            select(Artifact)
            .where(Artifact.run_id == run.id, Artifact.source == ArtifactOrigin.GENERATED, Artifact.state == ArtifactState.PENDING)
            .order_by(Artifact.create_time, Artifact.id),
        )
    ).all()
    if not pending:
        return
    retention_days = (artifact_settings or ArtifactStorageSettings()).retention_days
    if retention_days < 1:
        raise ValueError("文件保留天数必须大于零")
    expires_at = completed_at + timedelta(days=retention_days)
    start_seq = await allocate_event_sequences(db, run.id, len(pending))
    for offset, artifact in enumerate(pending):
        artifact.state = ArtifactState.READY
        artifact.expires_at = expires_at
        db.add(
            AgentRunEvent(
                run_id=run.id,
                sequence=start_seq + offset,
                protocol_version=1,
                event_type=RunEventType.ARTIFACT_PUBLISHED,
                state=RunState.COMPLETED,
                artifact_id=artifact.id,
            )
        )
    await db.flush()


def register_artifact_plugins() -> None:
    register_run_completion_hook("artifacts_promotion", promote_pending_run_artifacts)


# ── 后台 GC（保护活跃 PENDING、分布式锁、命名空间插件化与派生缓存回收） ──


async def _acquire_prune_lock(redis_enabled: bool) -> str | None:
    if not redis_enabled or redis_module.redis_pool is None:
        return ""
    token = uuid4().hex
    try:
        acquired = await redis_module.redis_pool.set(_PRUNE_REDIS_LOCK_KEY, token, nx=True, ex=_PRUNE_REDIS_LOCK_TTL)
        return token if acquired else None
    except Exception:
        return ""


async def _release_prune_lock(token: str | None) -> None:
    if not token or redis_module.redis_pool is None:
        return
    try:
        current = await redis_module.redis_pool.get(_PRUNE_REDIS_LOCK_KEY)
        if current == token or (isinstance(current, bytes) and current.decode("utf-8", errors="ignore") == token):
            await redis_module.redis_pool.delete(_PRUNE_REDIS_LOCK_KEY)
    except Exception:
        pass


async def _remove_unreferenced_local_batch(
    sessions: async_sessionmaker[AsyncSession],
    paths: list[Path],
    *,
    limit: int,
    namespace: str,
    gc_provider=None,
) -> int:
    keys = [path.name for path in paths if not path.name.endswith(".tmp")]
    referenced: set[str] = set()
    if keys:
        async with sessions() as db:
            if namespace == DEFAULT_BLOB_NAMESPACE:
                # 同时保护 READY 与 PENDING，防止长任务/审批中断期间误删活跃暂存文件
                referenced = set(
                    (
                        await db.scalars(
                            select(Artifact.storage_key).where(
                                Artifact.storage_key.in_(keys),
                                Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
                            )
                        )
                    ).all()
                )
            elif gc_provider is not None:
                referenced = await gc_provider(db, keys)
    removed = 0
    for path in paths:
        if path.name not in referenced:
            await asyncio.to_thread(path.unlink, True)
            removed += 1
            if removed >= limit:
                break
    return removed


async def prune_artifacts(
    sessions: async_sessionmaker[AsyncSession],
    root: Path,
    *,
    limit: int = 1000,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, int]:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的文件清理批量")
    lock_token = await _acquire_prune_lock(redis_enabled)
    if lock_token is None:
        return 0, 0
    try:
        now = shanghai_now(naive=True)
        active_run_ids_subquery = select(AgentRun.id).where(AgentRun.state.not_in(TERMINAL_STATES))
        async with sessions.begin() as db:
            expired = list(
                (
                    await db.scalars(
                        select(Artifact)
                        .where(
                            Artifact.expires_at.is_not(None),
                            Artifact.expires_at <= now,
                            or_(
                                Artifact.state == ArtifactState.READY,
                                (
                                    (Artifact.state == ArtifactState.PENDING)
                                    & or_(Artifact.run_id.is_(None), Artifact.run_id.not_in(active_run_ids_subquery))
                                ),
                            ),
                        )
                        .order_by(Artifact.expires_at, Artifact.id)
                        .limit(limit),
                    )
                ).all()
            )
            for item in expired:
                item.state = ArtifactState.DELETED
                item.is_deleted = 1
        for item in expired:
            await delete_blob(root, item.storage_key, settings=settings)

        cutoff = time.time() - ORPHAN_GRACE_SECONDS
        orphaned = 0

        # 1. 主命名空间 artifacts 本地孤儿扫描（非阻塞 scandir）
        local_candidates = await list_old_local_blobs(root, cutoff_ts=cutoff, namespace=DEFAULT_BLOB_NAMESPACE)
        for idx in range(0, len(local_candidates), limit):
            batch = local_candidates[idx : idx + limit]
            orphaned += await _remove_unreferenced_local_batch(sessions, batch, limit=limit - orphaned, namespace=DEFAULT_BLOB_NAMESPACE)
            if orphaned >= limit:
                return len(expired), orphaned

        # 2. 注册的扩展命名空间（如 sandbox_snapshots）本地孤儿扫描
        for ns, provider in iter_blob_gc_providers():
            ns_candidates = await list_old_local_blobs(root, cutoff_ts=cutoff, namespace=ns)
            for idx in range(0, len(ns_candidates), limit):
                batch = ns_candidates[idx : idx + limit]
                orphaned += await _remove_unreferenced_local_batch(sessions, batch, limit=limit - orphaned, namespace=ns, gc_provider=provider)
                if orphaned >= limit:
                    return len(expired), orphaned

        # 3. S3 孤儿扫描（主命名空间 + 扩展命名空间隔离扫描）
        if using_s3(settings):
            before = shanghai_now() - timedelta(seconds=ORPHAN_GRACE_SECONDS)
            async for old_keys in old_blob_batches(before=before, batch_size=limit, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings):
                async with sessions() as db:
                    referenced = (
                        set(
                            (
                                await db.scalars(
                                    select(Artifact.storage_key).where(
                                        Artifact.storage_key.in_(old_keys),
                                        Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
                                    )
                                )
                            ).all()
                        )
                        if old_keys
                        else set()
                    )
                for key in old_keys:
                    if key not in referenced:
                        await delete_blob(root, key, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)
                        orphaned += 1
                        if orphaned >= limit:
                            return len(expired), orphaned

            for ns, provider in iter_blob_gc_providers():
                async for old_keys in old_blob_batches(before=before, batch_size=limit, namespace=ns, settings=settings):
                    async with sessions() as db:
                        referenced = await provider(db, old_keys) if old_keys else set()
                    for key in old_keys:
                        if key not in referenced:
                            await delete_blob(root, key, namespace=ns, settings=settings)
                            orphaned += 1
                            if orphaned >= limit:
                                return len(expired), orphaned

        # 4. 顺带清理过期的本地派生缓存
        await prune_local_derived_cache(root)
        return len(expired), orphaned
    finally:
        await _release_prune_lock(lock_token)
