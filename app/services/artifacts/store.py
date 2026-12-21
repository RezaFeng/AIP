# -*- coding: utf-8 -*-
"""Artifact 领域唯一写入口与生命周期引擎：配额锁控、S3 直传、生成物入库、版本链与安全 GC。"""
from __future__ import annotations
import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence, Set as AbstractSet
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
from pathlib import Path
import re
import tempfile
from typing import Any, Literal, TypeVar, cast
from uuid import uuid4
from botocore.exceptions import BotoCoreError, ClientError
from loguru import logger
from sqlalchemy import func, or_, select, text, union, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import set_committed_value
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin as _O, ArtifactState as _S, ArtifactVisibility as _V
from app.core.enums.common import MessageRole
from app.core.enums.run import RunEventType, RunState as _RS
from app.core.execution import TERMINAL_STATES, AttemptRef, attempt_fencing_predicates, get_run_event_sink
from app.core.registry import PluginRegistry
from app.core.settings import AppSettings, ArtifactStorageSettings as _Cfg
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
import app.db.redis_client as redis_module
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage
from app.schemas.artifact import ArtifactOut, ArtifactUploadInitOut
from app.services.artifacts.access import can_read_artifact_run, filter_accessible_artifacts, get_owned_artifact, ready_artifact_conds
from app.services.artifacts.blob import (
    DEFAULT_BLOB_NAMESPACE, STAGING_BLOB_NAMESPACE, BlobError, BlobIntegrityError, BlobNotFoundError, BlobStreamHandle, BlobTooLargeError,
    commit_temp_blob, delete_blob, download_blob_to_temp_file, head_blob, iter_blob_gc_providers, old_blob_batches, open_blob_stream,
    presign_upload_put, read_blob, store_blob, verify_blob_integrity, write_bytes_blob,
)
from app.services.artifacts.codecs import (
    ArtifactConflictError, ArtifactError, ArtifactNotFoundError, ArtifactQuotaExceededError, ArtifactTooLargeError, ArtifactValidationError,
    artifact_read_max_bytes, generated_max_bytes, image_upload_max_bytes, is_generated_filename_allowed, upload_limit_for_filename,
    validate_file, validate_upload_filename,
)
from app.services.artifacts.context import aggregate_runs_artifacts, format_child_producer, load_run_context_artifact_ids, resolve_agent_names
from app.services.auth.authorization import ArtifactPublishLimits as _Lim, resolve_live_artifact_publish_policy
_A, _R, _M, _MA = Artifact, AgentRun, AgentRunMessage, AgentMessageAttachment
_Sess = async_sessionmaker[AsyncSession]
_T = TypeVar("_T")
ORPHAN_GRACE_SECONDS, _PRUNE_REDIS_LOCK_KEY, _PRUNE_REDIS_LOCK_TTL = 3600, "yp:lock:artifact_prune", 55
_PRUNE_RELEASE_LUA = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
_RANGE_HEADER_RE = re.compile(r"^bytes=(\d+)-(\d*)$")
@dataclass(slots=True)
class ArtifactDownloadResult:
    artifact: Artifact
    not_modified: bool
    etag: str
    stream: BlobStreamHandle | None
@dataclass(frozen=True, slots=True)
class StagedPackageArtifact:
    artifact: Artifact
def _req(cond: bool, msg: str, err: Callable[[str], Exception] = ArtifactValidationError) -> None:
    if not cond:
        raise err(msg)
def _must(val: _T | None, msg: str, err: Callable[[str], Exception] = ArtifactNotFoundError) -> _T:
    if val is None:
        raise err(msg)
    return val
def _cfg(settings: _Cfg | None) -> _Cfg:
    return settings if settings is not None else _Cfg()
def _dump_art(art: Artifact) -> dict[str, Any]:
    return ArtifactOut.model_validate(art).model_dump(mode="json")
def _deliverable_dict(art: Artifact, *, include_source_path: bool = False) -> dict[str, Any]:
    return {"artifact_id": art.id, "filename": art.filename, "media_type": art.media_type, "byte_size": int(art.byte_size or 0),
            "visibility": art.visibility or _V.DELIVERABLE.value, **({"source_path": art.source_path} if include_source_path else {})}
def _serialize_artifact(
    art: Artifact, *, context_artifact_ids: list[str] | None = None, producer_name: str | None = None, producer_thread_id: str | None = None
) -> dict[str, Any]:
    return {**_dump_art(art), "producer_name": producer_name, "producer_thread_id": producer_thread_id,
            **({"context_artifact_ids": context_artifact_ids} if art.source == _O.GENERATED and art.run_id and context_artifact_ids is not None else {})}
async def _active_owner_usage(
    db: AsyncSession, owner_id: int, *, exclude_artifact_id: str | None = None, exclude_artifact_ids: Sequence[str] | None = None
) -> tuple[int, int]:
    conds: list[Any] = [
        _A.owner_id == owner_id, _A.state.in_((_S.READY, _S.PENDING)), _A.status == 1, _A.is_deleted == 0,
        or_(_A.expires_at.is_(None), _A.expires_at > shanghai_now(naive=True)), *([_A.id != exclude_artifact_id] if exclude_artifact_id else ()),
        *([_A.id.not_in(list(exclude_artifact_ids))] if exclude_artifact_ids else ())]
    count, total = (await db.execute(select(func.count(_A.id), func.coalesce(func.sum(_A.byte_size), 0)).where(*conds))).one()
    return int(count or 0), int(total or 0)
async def precheck_owner_quota(db: AsyncSession, owner_id: int, *, add_count: int, add_bytes: int = 0, settings: _Cfg | None = None) -> None:
    active = _cfg(settings)
    _req(active.owner_max_files >= 1 and active.owner_max_bytes >= 1, "文件配额配置无效")
    count, total = await _active_owner_usage(db, owner_id)
    ok = count + add_count <= active.owner_max_files and total + add_bytes <= active.owner_max_bytes
    _req(ok, "文件数量或存储容量超过用户配额", ArtifactQuotaExceededError)
async def _lock_owner_quota(db: AsyncSession, owner_id: int) -> None:
    if (bind := db.get_bind()) is not None and bind.dialect.name == "postgresql":
        await db.execute(text("SELECT pg_advisory_xact_lock(hashtext('artifact_quota:' || CAST(:owner_id AS text)))"), {"owner_id": str(owner_id)})
async def enforce_owner_quota(
    db: AsyncSession, owner_id: int, *, add_count: int, add_bytes: int, settings: _Cfg | None = None,
    max_files_override: int | None = None, max_bytes_override: int | None = None, exclude_artifact_id: str | None = None, acquire_lock: bool = True,
) -> None:
    active = _cfg(settings)
    _req(active.owner_max_files >= 1 and active.owner_max_bytes >= 1, "文件配额配置无效")
    _req(await db.scalar(select(Admin.id).where(Admin.id == owner_id)) is not None, "文件所有者不存在")
    await _lock_owner_quota(db, owner_id) if acquire_lock else None
    max_f = active.owner_max_files if max_files_override is None else min(active.owner_max_files, max(0, int(max_files_override)))
    max_b = active.owner_max_bytes if max_bytes_override is None else min(active.owner_max_bytes, max(0, int(max_bytes_override)))
    count, total = await _active_owner_usage(db, owner_id, exclude_artifact_id=exclude_artifact_id)
    _req(count + add_count <= max_f and total + add_bytes <= max_b, "文件数量或存储容量超过用户配额", ArtifactQuotaExceededError)
async def _resolve_live_limits_in_tx(
    db: AsyncSession, run: AgentRun | None, *, artifact_settings: _Cfg, owner_id: int | None = None, publish_limits: _Lim | None = None,
    max_single_bytes: int | None = None, max_total_bytes: int | None = None, max_file_count: int | None = None,
    tenant_id: int | None = None, default_max_single_bytes: int | None = None,
) -> _Lim:
    base_s = generated_max_bytes(artifact_settings) if default_max_single_bytes is None else int(default_max_single_bytes)
    eff_tid = int(run.tenant_id) if (run and run.tenant_id is not None) else (int(tenant_id) if tenant_id is not None else 1)
    eff_oid = int(owner_id) if owner_id is not None else (int(run.owner_id) if run is not None else None)
    policy = await resolve_live_artifact_publish_policy(
        db, tenant_id=eff_tid, owner_id=eff_oid, run=run, settings=AppSettings(artifact=artifact_settings), default_max_single_bytes=base_s,
        explicit_limits=publish_limits, max_single_bytes=max_single_bytes, max_total_bytes=max_total_bytes, max_file_count=max_file_count)
    _req(policy.allowed, policy.denial_message or "所属租户或执行主体授权已失效，拒绝发布文件", ArtifactQuotaExceededError)
    return policy.limits
async def _cleanup_blob(key: str, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> None:
    try:
        await delete_blob(key, namespace=namespace, settings=settings)
    except Exception as exc:
        logger.warning("未提交文件的对象清理失败：{}", type(exc).__name__)
def build_publication_key(filename: str, *, action_id: str | None = None, checkpoint_id: str | None = None, source_path: str | None = None) -> str:
    if clean_action := (action_id or "").strip():
        return f"explicit:{clean_action[:36]}:{hashlib.sha256(filename.encode('utf-8')).hexdigest()[:32]}"
    if clean_ckpt := (checkpoint_id or "").strip():
        return f"auto:{clean_ckpt[:36]}:{hashlib.sha256((source_path or filename).strip().encode('utf-8')).hexdigest()[:32]}"
    return "model-file-" + hashlib.sha256(filename.encode("utf-8")).hexdigest()
async def _abort_pending_upload(db: AsyncSession, artifact_id: str, owner_id: int, *, staging_key: str, formal_key: str | None = None, settings: _Cfg) -> None:
    await _lock_owner_quota(db, owner_id)
    locked = await db.scalar(select(_A).where(_A.id == artifact_id).with_for_update().execution_options(populate_existing=True))
    if aborted := (locked is not None and locked.owner_id == owner_id and locked.state == _S.PENDING):
        assert locked is not None
        locked.state, locked.is_deleted = _S.DELETED, 1
    await db.commit()
    await _cleanup_blob(formal_key, settings=settings) if formal_key else None
    await _cleanup_blob(staging_key, namespace=STAGING_BLOB_NAMESPACE, settings=settings) if aborted else None
async def init_artifact_upload(
    db: AsyncSession, owner_id: int, *, filename: str, byte_size: int, content_type: str | None = None, public_origin: str = "", settings: _Cfg | None = None
) -> dict[str, Any]:
    _ = content_type
    active, (cleaned_name, expected_media) = _cfg(settings), validate_upload_filename(filename)
    limit = upload_limit_for_filename(cleaned_name, active)
    _req(byte_size > 0, "文件不能为空")
    _req(byte_size <= limit, f"单个文件超过 {limit / (1024 * 1024):g} MiB", ArtifactTooLargeError)
    _req(active.upload_presign_ttl_seconds >= 1, "预签名有效期配置无效")
    expires_at, artifact_id, staging_key = shanghai_now(naive=True) + timedelta(seconds=active.upload_presign_ttl_seconds), str(uuid4()), uuid4().hex
    ep = active.s3_public_endpoint_url.strip().rstrip("/") or public_origin.strip().rstrip("/") or active.s3_endpoint_url.strip().rstrip("/")
    eff_tid = int(sc.tenant_id) if (sc := get_tenant_scope()).mode == TenantScopeMode.TENANT and sc.tenant_id is not None else 1
    try:
        await _lock_owner_quota(db, owner_id)
        lim = await _resolve_live_limits_in_tx(db, None, tenant_id=eff_tid, owner_id=owner_id, default_max_single_bytes=limit, artifact_settings=active)
        _req(byte_size <= lim.max_single_bytes, f"上传文件超过单文件大小配额上限（{lim.max_single_bytes} B）", ArtifactQuotaExceededError)
        await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=byte_size, settings=active,
                                  max_files_override=lim.max_file_count, max_bytes_override=lim.max_total_bytes, acquire_lock=False)
        db.add(_A(id=artifact_id, tenant_id=eff_tid, owner_id=owner_id, filename=cleaned_name, media_type=expected_media, byte_size=byte_size,
                  sha256="0" * 64, storage_key=staging_key, source=_O.UPLOAD, state=_S.PENDING, is_deleted=0, status=1, expires_at=expires_at))
        await db.flush()
        url, hdrs = presign_upload_put(staging_key, content_type=expected_media, expires_in=active.upload_presign_ttl_seconds,
                                       public_endpoint_url=ep, namespace=STAGING_BLOB_NAMESPACE, settings=active)
        await db.commit()
    except BaseException:
        await db.rollback()
        raise
    out = ArtifactUploadInitOut(artifact_id=artifact_id, upload_url=url, method="PUT", headers=hdrs, expires_at=expires_at, max_bytes=limit)
    return out.model_dump(mode="json")
async def complete_artifact_upload(db: AsyncSession, artifact_id: str, owner_id: int, *, settings: _Cfg | None = None) -> dict[str, Any]:
    active, now = _cfg(settings), shanghai_now(naive=True)
    def _owned(r: Artifact | None) -> bool:
        return r is not None and r.owner_id == owner_id and r.source == _O.UPLOAD and r.status == 1 and r.is_deleted == 0
    item = await db.get(_A, artifact_id)
    _req(_owned(item) and not (item and item.state == _S.READY and item.expires_at and item.expires_at <= now), "文件不存在", ArtifactNotFoundError)
    item = _must(item, "文件不存在")
    if item.state == _S.READY:
        out = _dump_art(item)
        await db.rollback()
        return out
    _req(item.state == _S.PENDING and (item.expires_at is None or item.expires_at > now), "上传会话已过期，请重新发起上传")
    staging_key, filename, limit = item.storage_key, item.filename, upload_limit_for_filename(item.filename, active)
    await db.rollback()
    formal_key, formal_uploaded, staged_tmp = uuid4().hex, False, None
    _req(active.retention_days >= 1, "文件保留天数必须大于零")
    try:
        actual = await head_blob(staging_key, namespace=STAGING_BLOB_NAMESPACE, settings=active)
        _req(actual > 0, "文件不能为空")
        _req(actual <= limit, f"单个文件超过 {limit / (1024 * 1024):g} MiB", ArtifactTooLargeError)
        staged = await download_blob_to_temp_file(staging_key, max_bytes=limit, namespace=STAGING_BLOB_NAMESPACE, settings=active)
        staged_tmp = staged.temp_path
        _req(staged.byte_size > 0, "文件不能为空")
        media_type = await asyncio.to_thread(validate_file, staged.temp_path, filename, max_image_bytes=image_upload_max_bytes(active))
        await commit_temp_blob(staged.temp_path, formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
        staged_tmp, formal_uploaded = None, True
    except BlobNotFoundError:
        raise ArtifactValidationError("文件尚未上传至对象存储") from None
    except (BlobTooLargeError, ArtifactError) as exc:
        if not formal_uploaded:
            await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, settings=active)
        raise (ArtifactTooLargeError(str(exc)) if isinstance(exc, BlobTooLargeError) else exc) from None
    finally:
        await asyncio.to_thread(staged_tmp.unlink, True) if staged_tmp is not None else None
    winner, committed = None, False
    async def _win(row: Artifact) -> dict[str, Any]:
        res, win_key = _dump_art(row), row.storage_key
        await db.rollback()
        await _cleanup_blob(formal_key, settings=active) if (formal_uploaded and formal_key != win_key) else None
        return res
    try:
        await _lock_owner_quota(db, owner_id)
        locked = await db.scalar(select(_A).where(_A.id == artifact_id).with_for_update().execution_options(populate_existing=True))
        commit_now = shanghai_now(naive=True)
        _req(_owned(locked), "文件不存在", ArtifactNotFoundError)
        locked = _must(locked, "文件不存在")
        if locked.state == _S.READY:
            return (winner := await _win(locked))
        _req(locked.state == _S.PENDING and (locked.expires_at is None or locked.expires_at > commit_now), "上传会话已过期，请重新发起上传")
        try:
            lim = await _resolve_live_limits_in_tx(
                db, None, tenant_id=int(locked.tenant_id or 1), owner_id=owner_id, default_max_single_bytes=limit, artifact_settings=active)
            _req(staged.byte_size <= lim.max_single_bytes, f"上传文件超过单文件大小配额上限（{lim.max_single_bytes} B）", ArtifactQuotaExceededError)
            await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=staged.byte_size, settings=active, max_files_override=lim.max_file_count,
                                      max_bytes_override=lim.max_total_bytes, exclude_artifact_id=artifact_id, acquire_lock=False)
        except (ArtifactQuotaExceededError, ArtifactValidationError):
            await db.rollback()
            await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, formal_key=formal_key if formal_uploaded else None, settings=active)
            formal_uploaded = False
            raise
        cas = await db.execute(update(_A).where(_A.id == artifact_id, _A.owner_id == owner_id, _A.state == _S.PENDING, _A.is_deleted == 0).values(
            storage_key=formal_key, byte_size=staged.byte_size, sha256=staged.sha256, media_type=media_type,
            state=_S.READY, expires_at=commit_now + timedelta(days=active.retention_days), update_time=commit_now).execution_options(synchronize_session=False))
        if cas.rowcount != 1:
            await db.rollback()
            raced = await db.scalar(select(_A).where(_A.id == artifact_id).execution_options(populate_existing=True))
            _req(_owned(raced) and raced is not None and raced.state == _S.READY, "上传会话已过期，请重新发起上传")
            return (winner := await _win(_must(raced, "上传会话已过期，请重新发起上传", ArtifactValidationError)))
        await db.commit()
        committed = True
    except BaseException:
        if not committed and winner is None:
            await db.rollback()
            await _cleanup_blob(formal_key, settings=active) if formal_uploaded else None
        raise
    reloaded = _must(await db.scalar(select(_A).where(_A.id == artifact_id).execution_options(populate_existing=True)), "文件不存在")
    await _cleanup_blob(staging_key, namespace=STAGING_BLOB_NAMESPACE, settings=active)
    return _dump_art(reloaded)
async def list_user_artifacts(
    db: AsyncSession, owner_id: int, *, source: _O | None = None, run_id: str | None = None, page: int = 1, page_size: int = 20
) -> dict[str, Any]:
    conds: list[Any] = [_A.owner_id == owner_id, _A.source != _O.SKILL_RESOURCE, *ready_artifact_conds(),
                        *([_A.source == source] if source is not None else ()), *([_A.run_id == run_id] if run_id is not None else ())]
    total = int(await db.scalar(select(func.count(_A.id)).where(*conds)) or 0)
    rows = list((await db.scalars(
        select(_A).where(*conds).order_by(_A.create_time.desc(), _A.id.desc()).offset((page - 1) * page_size).limit(page_size))).all())
    allowed = await filter_accessible_artifacts(db, owner_id, rows, check_run=True, check_validity=False)
    visible = [i for i in rows if i.id in allowed]
    run_ids = list(dict.fromkeys(i.run_id for i in visible if i.source == _O.GENERATED and i.run_id is not None))
    ctx_map = await load_run_context_artifact_ids(db, owner_id, run_ids) if run_ids else {}
    return {"items": [_serialize_artifact(i, context_artifact_ids=ctx_map.get(i.run_id, []) if i.run_id else []) for i in visible],
            "total": total, "page": page, "page_size": page_size}
async def list_run_generated_artifacts(db: AsyncSession, run_id: str, owner_id: int, *, include_children: bool = False) -> list[dict[str, Any]]:
    run = _must(await db.get(_R, run_id), "运行不存在")
    _req(await can_read_artifact_run(db, run, owner_id), "运行不存在", ArtifactNotFoundError)
    grouped = await aggregate_runs_artifacts(
        db, run_ids=[run_id], artifact_owner_id=run.owner_id, viewer_id=owner_id,
        include_children=include_children and run.parent_run_id is None, ready_only=True, deliverable_only_for_main=owner_id != run.owner_id)
    return [_serialize_artifact(e.artifact, context_artifact_ids=e.context_artifact_ids, producer_name=e.producer_name, producer_thread_id=e.producer_thread_id)
            for e in grouped.get(run_id, [])]
async def read_artifact_detail(db: AsyncSession, artifact_id: str, owner_id: int) -> dict[str, Any]:
    item = await get_owned_artifact(db, artifact_id, owner_id)
    ctx_map = await load_run_context_artifact_ids(db, item.owner_id, [item.run_id]) if (item.source == _O.GENERATED and item.run_id) else {}
    return _serialize_artifact(item, context_artifact_ids=ctx_map.get(item.run_id, []) if item.run_id else [])
async def open_owned_artifact_download(
    db: AsyncSession, artifact_id: str, owner_id: int, *, range_header: str | None = None,
    byte_range: tuple[int, int] | None = None, if_none_match: str | None = None, settings: _Cfg | None = None,
) -> ArtifactDownloadResult:
    active, rng = _cfg(settings), byte_range
    if rng is None and range_header:
        m = _must(_RANGE_HEADER_RE.match(range_header.strip()), "Range 请求头格式无效", lambda msg: ArtifactValidationError(msg, status_code=416))
        start, end = int(m.group(1)), int(m.group(2)) if m.group(2) else (1 << 62)
        _req(end >= start, "Range 请求区间无效", lambda msg: ArtifactValidationError(msg, status_code=416))
        rng = (start, end)
    item = await get_owned_artifact(db, artifact_id, owner_id)
    etag, max_b = f'"{item.sha256}"', artifact_read_max_bytes(active)
    hit = bool(if_none_match) and any((t := raw.strip()) == "*" or (t[2:].strip() if t.startswith("W/") else t) == etag for raw in if_none_match.split(","))
    try:
        if rng is None and hit:
            await verify_blob_integrity(item.storage_key, expected_sha256=item.sha256, expected_size=item.byte_size, max_bytes=max_b, settings=active)
            return ArtifactDownloadResult(item, True, etag, None)
        stream = await open_blob_stream(
            item.storage_key, byte_range=rng, expected_sha256=item.sha256, expected_size=item.byte_size, max_bytes=max_b, settings=active)
    except (BlobNotFoundError, BlobTooLargeError, BlobIntegrityError, OSError, BotoCoreError, ClientError) as exc:
        raise ArtifactNotFoundError("文件不存在") from exc
    except ValueError as exc:
        raise ArtifactValidationError(str(exc), status_code=416) from exc
    return ArtifactDownloadResult(item, False, etag, stream)
async def delete_user_artifact(db: AsyncSession, artifact_id: str, owner_id: int, *, settings: _Cfg | None = None) -> None:
    active, item = _cfg(settings), await get_owned_artifact(db, artifact_id, owner_id)
    _req(item.source != _O.SKILL_RESOURCE, "Skill 包资源是不可变版本文件，不能单独删除", ArtifactConflictError)
    related = union(select(_A.run_id.label("run_id")).where(_A.id == item.id, _A.run_id.is_not(None)),
                    select(_M.run_id.label("run_id")).join(_MA, _MA.message_id == _M.id).where(_MA.artifact_id == item.id))
    in_use = await db.scalar(select(_R.id).where(_R.state.in_((_RS.RUNNING, _RS.INTERRUPTED, _RS.CANCEL_REQUESTED)), _R.id.in_(related)).limit(1)) is not None
    _req(not in_use, "文件正在被未结束运行使用，请等待任务结束后再删除", ArtifactConflictError)
    key, item.state, item.is_deleted = item.storage_key, _S.DELETED, 1
    await db.commit()
    try:
        await delete_blob(key, settings=active)
    except (OSError, BotoCoreError, ClientError, BlobError) as exc:
        logger.warning("已撤销文件 {} 的访问，但文件清理失败：{}", artifact_id, type(exc).__name__)
async def stage_immutable_package_artifact(
    db: AsyncSession, owner_id: int, filename: str, payload: bytes, *, settings: _Cfg | None = None
) -> StagedPackageArtifact:
    active, key = _cfg(settings), uuid4().hex
    try:
        await write_bytes_blob(key, payload, settings=active)
        with db.no_autoflush:
            await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=len(payload), settings=active)
    except BaseException:
        await _cleanup_blob(key, settings=active)
        raise
    return StagedPackageArtifact(_A(
        id=str(uuid4()), owner_id=owner_id, filename=filename, media_type="application/zip", byte_size=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(), storage_key=key, source=_O.SKILL_RESOURCE, state=_S.READY, expires_at=None, status=1, is_deleted=0))
async def cleanup_staged_package_artifact(staged: StagedPackageArtifact | None, *, settings: _Cfg | None = None) -> None:
    await _cleanup_blob(staged.artifact.storage_key, settings=_cfg(settings)) if staged is not None else None
async def read_immutable_package_bytes(db: AsyncSession, artifact_id: str, owner_id: int, *, max_bytes: int, settings: _Cfg | None = None) -> bytes:
    active, item = _cfg(settings), await db.get(_A, artifact_id)
    ok = (item is not None and item.owner_id == owner_id and item.source == _O.SKILL_RESOURCE
          and item.state == _S.READY and not item.is_deleted and item.status == 1)
    _req(ok, "Skill 包资源不可用或已失效", ValueError)
    item = _must(item, "Skill 包资源不可用或已失效", ValueError)
    try:
        return await read_blob(item.storage_key, max_bytes=max_bytes, expected_sha256=item.sha256, expected_size=item.byte_size, settings=active)
    except BlobIntegrityError:
        raise ValueError("Skill 包完整性校验失败") from None
    except (BlobError, OSError, BotoCoreError, ClientError):
        raise ValueError("Skill 包正文暂不可读，请稍后重试") from None
async def revoke_immutable_package_artifacts(db: AsyncSession, artifact_ids: Sequence[str], owner_id: int) -> list[str]:
    if not artifact_ids:
        return []
    conds = (_A.id.in_(artifact_ids), _A.owner_id == owner_id, _A.source == _O.SKILL_RESOURCE)
    keys = list((await db.scalars(select(_A.storage_key).where(*conds))).all())
    await db.execute(update(_A).where(*conds).values(state=_S.DELETED, is_deleted=1))
    return keys
async def cleanup_revoked_blobs(storage_keys: Sequence[str], *, settings: _Cfg | None = None) -> None:
    for key in storage_keys:
        await _cleanup_blob(key, settings=settings)
def hash_local_file(file_path: Path) -> tuple[int, str]:
    _req(not file_path.is_symlink() and file_path.is_file(), "交付文件不存在或不是常规文件")
    hasher, total = hashlib.sha256(), 0
    with file_path.open("rb") as s:
        while chunk := s.read(64 * 1024):
            total += len(chunk)
            hasher.update(chunk)
    return total, hasher.hexdigest()
async def list_published_deliverable_digests(
    db: AsyncSession, *, owner_id: int, session_id: str | None, space_id: str | None, thread_id: str | None,
    exclude_run_id: str, isolated_workspace: bool = False,
) -> set[tuple[str, str]]:
    if isolated_workspace or (not session_id and not (space_id and thread_id)):
        return set()
    sf: list[Any] = (
        [_R.session_id == session_id, or_(_R.parent_run_id.is_(None), _R.workspace_mode != AgentWorkspaceMode.ISOLATED.value)]
        if session_id else [_R.space_id == space_id, _R.thread_id == thread_id, _R.parent_run_id.is_(None)])
    stmt = select(_A.source_path, _A.sha256).join(_R, _A.run_id == _R.id).where(
        *sf, _A.run_id != exclude_run_id, _A.owner_id == owner_id, _A.visibility == _V.DELIVERABLE.value,
        _A.source_path.is_not(None), _R.state == _RS.COMPLETED, _R.is_deleted == 0, *ready_artifact_conds())
    return {(r.source_path, r.sha256) for r in (await db.execute(stmt)).all() if r.source_path and r.sha256}
async def list_run_ready_deliverables_by_source(db: AsyncSession, *, run_id: str, owner_id: int) -> dict[tuple[str, str], dict[str, Any]]:
    stmt = select(_A).where(_A.run_id == run_id, _A.owner_id == owner_id, _A.source == _O.GENERATED, _A.visibility == _V.DELIVERABLE.value,
                            _A.source_path.is_not(None), *ready_artifact_conds()).order_by(_A.create_time.asc(), _A.id.asc())
    return {(a.source_path, a.sha256): _deliverable_dict(a, include_source_path=True) for a in (await db.scalars(stmt)).all() if a.source_path and a.sha256}
def _check_generated_size(byte_size: int, active: _Cfg, max_single_bytes: int | None) -> None:
    limit = generated_max_bytes(active) if max_single_bytes is None else min(generated_max_bytes(active), max(0, int(max_single_bytes)))
    if byte_size <= 0 or byte_size > limit:
        if max_single_bytes is not None and byte_size > max(0, int(max_single_bytes)):
            raise ArtifactQuotaExceededError(f"交付文件超过单文件大小配额上限（{int(max_single_bytes)} B）")
        raise ArtifactValidationError(f"生成文件为空或超过 {limit // (1024 * 1024)} MiB")
def _matches_gen(ex: Artifact, owner_id: int, digest: str, filename: str, vis: _V, pub_ready: bool, target: _S, now: datetime | None = None) -> bool:
    return (ex.owner_id == owner_id and ex.status == 1 and ex.is_deleted == 0 and ex.sha256 == digest and ex.filename == filename
            and (ex.state == target or (not pub_ready and ex.state == _S.READY)) and ex.visibility == vis.value
            and (now is None or not pub_ready or ex.expires_at is None or ex.expires_at > now))
async def _enforce_gen_quotas(
    db: AsyncSession, run: AgentRun | None, *, run_id: str, owner_id: int, byte_size: int, vis: _V,
    limits_in: tuple[_Lim | None, int | None, int | None, int | None], active: _Cfg, exclude_id: str | None = None,
) -> None:
    pub_lim, max_s, max_t, max_c = limits_in
    limits = await _resolve_live_limits_in_tx(
        db, run, artifact_settings=active, owner_id=owner_id, publish_limits=pub_lim, max_single_bytes=max_s, max_total_bytes=max_t, max_file_count=max_c)
    await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=byte_size, settings=active, exclude_artifact_id=exclude_id, acquire_lock=False)
    if vis != _V.DELIVERABLE:
        return
    _req(byte_size <= int(limits.max_single_bytes), f"交付文件超过能力单文件大小配额上限（{int(limits.max_single_bytes)} B）", ArtifactQuotaExceededError)
    if limits.max_total_bytes is None and limits.max_file_count is None:
        return
    conds: list[Any] = [_A.run_id == run_id, _A.owner_id == owner_id, _A.source == _O.GENERATED, _A.visibility == _V.DELIVERABLE.value,
                        _A.state.in_((_S.READY, _S.PENDING)), _A.status == 1, _A.is_deleted == 0,
                        or_(_A.expires_at.is_(None), _A.expires_at > shanghai_now(naive=True)), *([_A.id != exclude_id] if exclude_id else ())]
    cnt, total = (await db.execute(select(func.count(_A.id), func.coalesce(func.sum(_A.byte_size), 0)).where(*conds))).one()
    _req(limits.max_file_count is None or int(cnt or 0) + 1 <= int(limits.max_file_count),
         f"本轮累计交付文件数超过配额上限（上限 {limits.max_file_count} 个）", ArtifactQuotaExceededError)
    _req(limits.max_total_bytes is None or int(total or 0) + byte_size <= int(limits.max_total_bytes),
         f"本轮累计交付物总大小超过配额上限（上限 {limits.max_total_bytes} B）", ArtifactQuotaExceededError)
async def _persist_generated(
    run_id: str, owner_id: int, pub_key: str, filename: str, byte_size: int, digest: str, vis: _V, source_path: str | None,
    publish_ready: bool, replace_pending: bool, checkpoint_id: str | None, fencing: tuple[str, int | None] | None, retire_stale_slot: bool,
    limits_in: tuple[_Lim | None, int | None, int | None, int | None], active: _Cfg,
    upload_fn: Callable[[str], Awaitable[str]], lookup_racer: Callable[[], Awaitable[Artifact | None]],
    sessions: _Sess | None = None, db: AsyncSession | None = None,
) -> Artifact:
    key, remote_attempted, committed, result, target = uuid4().hex, False, False, None, (_S.READY if publish_ready else _S.PENDING)
    async def _commit_tx(tx_db: AsyncSession, media_type: str) -> tuple[Artifact, str | None, list[str], int | None]:
        run = await tx_db.scalar(select(_R).where(_R.id == run_id).with_for_update().execution_options(populate_existing=True))
        now, fenced = shanghai_now(naive=True), None
        if fencing is not None:
            lt, ep = fencing
            ok = run is not None and run.tenant_id is not None and run.owner_id == owner_id and run.state == _RS.RUNNING and run.lease_token == lt
            _req(ok and (ep is None or int(run.lease_epoch or 0) == ep), "运行授权已失效")
            assert run is not None and run.tenant_id is not None
            fenced = AttemptRef(int(run.tenant_id), run.id, run.worker_id, int(ep if ep is not None else (run.lease_epoch or 0)), lt)
        await _lock_owner_quota(tx_db, owner_id)
        purged: list[str] = []
        if replace_pending and (clean_ckpt := (checkpoint_id or "").strip()) and not publish_ready:
            cur_pfx = f"auto:{clean_ckpt[:36]}:"
            s_q = select(_A).where(_A.run_id == run_id, _A.owner_id == owner_id, _A.source == _O.GENERATED, _A.state == _S.PENDING, _A.is_deleted == 0,
                                   _A.publication_key.like("auto:%")).with_for_update().execution_options(populate_existing=True)
            for stale in (await tx_db.scalars(s_q)).all():
                if (pub := str(stale.publication_key or "")).startswith("auto:") and not pub.startswith(cur_pfx):
                    stale.state, stale.is_deleted = _S.DELETED, 1
                    purged.append(stale.storage_key) if stale.storage_key else None
            await tx_db.flush() if purged else None
        ex_q = select(_A).where(_A.run_id == run_id, _A.publication_key == pub_key).with_for_update().execution_options(populate_existing=True)
        if (ex := await tx_db.scalar(ex_q)) is not None:
            owned_live = ex.owner_id == owner_id and ex.status == 1 and ex.is_deleted == 0
            if retire_stale_slot:
                if owned_live and ex.state == _S.READY and (ex.expires_at is None or ex.expires_at > now):
                    return ex, key, purged, None
                ex.state, ex.is_deleted, ex.publication_key = _S.DELETED, 1, None
                await tx_db.flush()
            elif _matches_gen(ex, owner_id, digest, filename, vis, publish_ready, target, now):
                return ex, key, purged, None
            elif replace_pending and owned_live and ex.state == target == _S.PENDING and ex.filename == filename:
                await _enforce_gen_quotas(
                    tx_db, run, run_id=run_id, owner_id=owner_id, byte_size=byte_size, vis=vis, limits_in=limits_in, active=active, exclude_id=ex.id)
                old_key, ex.media_type, ex.byte_size, ex.sha256, ex.storage_key = ex.storage_key, media_type, byte_size, digest, key
                ex.visibility, ex.expires_at = vis.value, now + timedelta(hours=1)
                ex.source_path = source_path if source_path is not None else ex.source_path
                return ex, old_key, purged, None
            else:
                raise ArtifactValidationError("同名生成文件内容冲突")
        _req(not (publish_ready and fencing is not None and active.retention_days < 1), "文件保留期限配置不允许继续保存")
        await _enforce_gen_quotas(tx_db, run, run_id=run_id, owner_id=owner_id, byte_size=byte_size, vis=vis, limits_in=limits_in, active=active)
        artifact = _A(id=str(uuid4()), tenant_id=int(run.tenant_id) if (run and run.tenant_id is not None) else 1, owner_id=owner_id, run_id=run_id,
                      publication_key=pub_key, filename=filename, media_type=media_type, byte_size=byte_size, sha256=digest, storage_key=key,
                      source=_O.GENERATED, visibility=vis.value, source_path=source_path, state=target, is_deleted=0, status=1,
                      expires_at=now + (timedelta(days=max(1, active.retention_days)) if publish_ready else timedelta(hours=1)))
        tx_db.add(artifact)
        await tx_db.flush()
        pub_seq: int | None = None
        if publish_ready and fencing is not None:
            assert run is not None and fenced is not None
            upd = await tx_db.execute(update(_R).where(*attempt_fencing_predicates(_R, fenced), _R.state == _RS.RUNNING, _R.version == run.version).values(
                version=run.version + 1).execution_options(synchronize_session=False))
            _req(upd.rowcount == 1, "运行或结果发布竞争，交付物尚未发布")
            pub_seq = await get_run_event_sink().allocate_event_sequences(tx_db, run_id, 1)
            tx_db.add(AgentRunEvent(run_id=run_id, sequence=pub_seq, protocol_version=1,
                                    event_type=RunEventType.ARTIFACT_PUBLISHED, state=_RS.RUNNING, artifact_id=artifact.id))
        return artifact, None, purged, pub_seq
    try:
        media_type = await upload_fn(key)
        remote_attempted = True
        if sessions is not None:
            async with sessions.begin() as tx_db:
                result = await _commit_tx(tx_db, media_type)
        else:
            assert db is not None
            async with db.begin_nested():
                result = await _commit_tx(db, media_type)
        committed = True
    except BaseException as exc:
        await _cleanup_blob(key, settings=active) if (remote_attempted and not committed) else None
        if isinstance(exc, IntegrityError):
            if (raced := await lookup_racer()) is not None:
                return raced
            _req(retire_stale_slot, "同名生成文件内容冲突")
        raise
    assert result is not None
    artifact, replaced_key, purged_keys, pub_seq = result
    for stale_key in (*([replaced_key] if replaced_key else ()), *purged_keys):
        await _cleanup_blob(stale_key, settings=active) if stale_key != artifact.storage_key else None
    await get_run_event_sink().notify_run_event(run_id, pub_seq) if pub_seq is not None else None
    return artifact
async def _stage_gen(sessions: _Sess, run_id: str, owner_id: int, lease_token: str, filename: str, src: bytes | Path, **kw: Any) -> Artifact:
    active, unlink_source, max_s = _cfg(kw.get("settings")), isinstance(src, bytes), kw.get("max_single_bytes")
    if isinstance(src, bytes):
        _check_generated_size(len(src), active, max_s)
        byte_size, digest = len(src), hashlib.sha256(src).hexdigest()
        def _write_tmp() -> Path:
            with tempfile.NamedTemporaryFile(mode="wb", prefix=f"yp-gen-{uuid4().hex}-", suffix=".tmp", delete=False) as s:
                s.write(src)
                return Path(s.name)
        src_path = await asyncio.to_thread(_write_tmp)
    else:
        _req(not src.is_symlink() and src.is_file(), "交付文件不存在或不是常规文件")
        if (stat_in := kw.get("precomputed_stat")) is not None:
            byte_size, digest = stat_in
        else:
            _check_generated_size(src.stat().st_size, active, max_s)
            byte_size, digest = await asyncio.to_thread(hash_local_file, src)
        src_path = src
    try:
        _req(is_generated_filename_allowed(filename) and len(filename) <= 120, "生成文件格式不支持或文件名超过 120 字符")
        _check_generated_size(byte_size, active, max_s)
        pub_ready, rep_pend, vis, src_p = bool(kw["publish_ready"]), bool(kw["replace_pending"]), kw["visibility"], kw["source_path"]
        pub_key = build_publication_key(filename, action_id=kw["action_id"], checkpoint_id=kw["checkpoint_id"], source_path=src_p)
        target = _S.READY if pub_ready else _S.PENDING
        async def _existing() -> Artifact | None:
            async with sessions() as db:
                item = await db.scalar(select(_A).where(_A.run_id == run_id, _A.publication_key == pub_key))
                exp = item is not None and item.expires_at is not None and item.expires_at <= shanghai_now(naive=True)
                _req(item is None or not pub_ready or (item.owner_id == owner_id and item.status == 1 and item.is_deleted == 0 and not exp), "结果引用已失效")
                return item
        if (ex := await _existing()) is not None:
            if _matches_gen(ex, owner_id, digest, filename, vis, pub_ready, target) and (src_p is None or ex.source_path == src_p):
                return ex
            _req(rep_pend and ex.state == target == _S.PENDING and ex.filename == filename, "同名生成文件内容冲突")
        async def _upload(storage_key: str) -> str:
            mt = await asyncio.to_thread(validate_file, src_path, filename, generated=True)
            await (commit_temp_blob(src_path, storage_key, settings=active) if unlink_source else store_blob(storage_key, src_path, settings=active))
            return mt
        async def _racer() -> Artifact | None:
            f = await _existing()
            return f if (f is not None and f.sha256 == digest and f.filename == filename and f.state == target) else None
        return await _persist_generated(
            run_id, owner_id, pub_key, filename, byte_size, digest, vis, src_p, pub_ready, rep_pend, kw["checkpoint_id"],
            (lease_token, kw["expected_lease_epoch"]), False, (None, max_s, kw["max_total_bytes"], kw["max_file_count"]),
            active, _upload, _racer, sessions=sessions)
    finally:
        await asyncio.to_thread(src_path.unlink, True) if unlink_source else None
async def stage_generated_artifact(
    sessions: _Sess, run_id: str, owner_id: int, lease_token: str, filename: str, data: bytes, *, publish_ready: bool = False, replace_pending: bool = False,
    visibility: _V = _V.DELIVERABLE, source_path: str | None = None, action_id: str | None = None, checkpoint_id: str | None = None,
    expected_lease_epoch: int | None = None, max_single_bytes: int | None = None, max_total_bytes: int | None = None,
    max_file_count: int | None = None, settings: _Cfg | None = None,
) -> Artifact:
    kw = dict(publish_ready=publish_ready, replace_pending=replace_pending, visibility=visibility, source_path=source_path, action_id=action_id,
              checkpoint_id=checkpoint_id, expected_lease_epoch=expected_lease_epoch, max_single_bytes=max_single_bytes, max_total_bytes=max_total_bytes,
              max_file_count=max_file_count, settings=settings)
    return await _stage_gen(sessions, run_id, owner_id, lease_token, filename, data, **kw)
async def stage_generated_artifact_from_path(
    sessions: _Sess, run_id: str, owner_id: int, lease_token: str, filename: str, file_path: Path, *, publish_ready: bool = False,
    replace_pending: bool = False, visibility: _V = _V.DELIVERABLE, source_path: str | None = None, action_id: str | None = None,
    checkpoint_id: str | None = None, expected_lease_epoch: int | None = None, precomputed_stat: tuple[int, str] | None = None,
    max_single_bytes: int | None = None, max_total_bytes: int | None = None, max_file_count: int | None = None, settings: _Cfg | None = None,
) -> Artifact:
    kw = dict(publish_ready=publish_ready, replace_pending=replace_pending, visibility=visibility, source_path=source_path, action_id=action_id,
              checkpoint_id=checkpoint_id, expected_lease_epoch=expected_lease_epoch, precomputed_stat=precomputed_stat, max_single_bytes=max_single_bytes,
              max_total_bytes=max_total_bytes, max_file_count=max_file_count, settings=settings)
    return await _stage_gen(sessions, run_id, owner_id, lease_token, filename, file_path, **kw)
async def save_deliverable_text(
    db: AsyncSession, *, run_id: str, owner_id: int, filename: str, text: str, media_type: str = "text/markdown", settings: _Cfg | None = None,
    publish_limits: _Lim | None = None, max_single_bytes: int | None = None, max_total_bytes: int | None = None, max_file_count: int | None = None,
) -> dict[str, Any]:
    active = _cfg(settings)
    limit, data = generated_max_bytes(active), text.encode("utf-8")
    _req(bool(data) and len(data) <= limit, f"交付文本为空或超过 {limit // (1024 * 1024)} MiB")
    pub_key = "delivery-" + hashlib.sha256(f"{run_id}:{filename}".encode("utf-8")).hexdigest()
    async def _find_ready() -> Artifact | None:
        q = select(_A).where(_A.run_id == run_id, _A.owner_id == owner_id, _A.publication_key == pub_key, *ready_artifact_conds())
        return await db.scalar(q.execution_options(populate_existing=True))
    if (existing := await _find_ready()) is not None:
        return _deliverable_dict(existing)
    pre_lim = await _resolve_live_limits_in_tx(
        db, await db.scalar(select(_R).where(_R.id == run_id).execution_options(populate_existing=True)), artifact_settings=active,
        publish_limits=publish_limits, max_single_bytes=max_single_bytes, max_total_bytes=max_total_bytes, max_file_count=max_file_count)
    _req(len(data) <= pre_lim.max_single_bytes, f"交付文件超过能力单文件大小配额上限（{pre_lim.max_single_bytes} B）", ArtifactQuotaExceededError)
    async def _upload(storage_key: str) -> str:
        await write_bytes_blob(storage_key, data, settings=active)
        return media_type
    return _deliverable_dict(await _persist_generated(
        run_id, owner_id, pub_key, filename, len(data), hashlib.sha256(data).hexdigest(), _V.DELIVERABLE, None, True, False, None, None, True,
        (pre_lim, max_single_bytes, max_total_bytes, max_file_count), active, _upload, _find_ready, db=db))
async def resolve_owned_artifact_names(db: AsyncSession, owner_id: int, artifact_ids: Sequence[str]) -> dict[str, str]:
    ids = list(dict.fromkeys(a for a in artifact_ids if isinstance(a, str) and a))
    stmt = select(_A.id, _A.filename).where(_A.id.in_(ids), _A.owner_id == owner_id, *ready_artifact_conds())
    return {r.id: r.filename for r in (await db.execute(stmt)).all()} if ids else {}
async def list_session_files_overview(db: AsyncSession, session_id: str, owner_id: int) -> list[dict[str, Any]]:
    r_q = select(_R).where(_R.session_id == session_id, _R.owner_id == owner_id, _R.is_deleted == 0).order_by(_R.create_time, _R.id)
    if not (runs := list((await db.scalars(r_q)).all())):
        return []
    runs_by_id, now = {r.id: r for r in runs}, shanghai_now(naive=True)
    gen_rows = list((await db.scalars(select(_A).where(
        _A.run_id.in_(runs_by_id), _A.owner_id == owner_id, _A.source == _O.GENERATED, _A.visibility == _V.DELIVERABLE, *ready_artifact_conds(now)
    ).order_by(_A.create_time, _A.id))).all())
    allowed_gen = await filter_accessible_artifacts(db, owner_id, gen_rows, check_run=False, check_validity=False)
    up_rows = (await db.execute(
        select(_A, _R.id.label("run_id")).join(_MA, _MA.artifact_id == _A.id).join(_M, _M.id == _MA.message_id).join(_R, _R.id == _M.run_id)
        .where(_R.id.in_(runs_by_id), _R.owner_id == owner_id, _A.owner_id == owner_id, _A.source == _O.UPLOAD, *ready_artifact_conds(now))
        .order_by(_A.create_time.desc(), _A.id.desc()))).all()
    agent_names = await resolve_agent_names(db, [r.agent_id for r in runs if r.parent_run_id is not None and r.agent_id is not None])
    gen_by_name: dict[str, list[Artifact]] = {}
    for item in gen_rows:
        gen_by_name.setdefault(item.filename, []).append(item) if item.id in allowed_gen else None
    def _entry(a: Artifact, src: _O, vis: _V, rid: str | None, pn: str | None, pt: str | None, vc: int) -> dict[str, Any]:
        return {"artifact_id": a.id, "filename": a.filename, "media_type": a.media_type, "byte_size": a.byte_size, "source": src, "visibility": vis,
                "available": True, "run_id": rid, "producer_name": pn, "producer_thread_id": pt, "version_count": vc, "created_at": a.create_time}
    deliverables = sorted((
        _entry(vs[-1], _O.GENERATED, _V(vs[-1].visibility or _V.DELIVERABLE.value), vs[-1].run_id,
               *(("主控助手", None) if ((r := runs_by_id.get(vs[-1].run_id or "")) is None or r.parent_run_id is None)
                 else format_child_producer(r, agent_names)), len(vs))
        for vs in gen_by_name.values()), key=lambda e: (e["created_at"], e["artifact_id"]), reverse=True)
    up_first: dict[str, tuple[Artifact, str | None]] = {}
    for art, rid in up_rows:
        up_first.setdefault(art.id, (art, rid))
    return [*deliverables, *(_entry(art, _O.UPLOAD, _V.DELIVERABLE, rid, "用户上传", None, 1) for art, rid in up_first.values())]
async def list_ready_deliverables_by_runs(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, list[dict[str, Any]]]:
    if not run_ids:
        return {}
    stmt = select(_A.run_id, _A.id, _A.filename, _A.media_type, _A.byte_size, _A.visibility).where(
        _A.run_id.in_(run_ids), _A.source == _O.GENERATED, _A.state == _S.READY, _A.is_deleted == 0).order_by(_A.create_time, _A.id)
    by_run: dict[str, list[dict[str, Any]]] = {}
    for r in (await db.execute(stmt)).all():
        if r.run_id is not None:
            by_run.setdefault(r.run_id, []).append({"artifact_id": r.id, "filename": r.filename, "media_type": r.media_type,
                                                    "byte_size": int(r.byte_size or 0), "visibility": r.visibility or _V.DELIVERABLE.value})
    return by_run
async def promote_pending_run_artifacts(
    db: AsyncSession, run: AgentRun, completed_at: datetime, *, artifact_settings: _Cfg | None = None, publish_limits: _Lim | None = None,
    max_single_bytes: int | None = None, max_total_bytes: int | None = None, max_file_count: int | None = None,
) -> None:
    await _lock_owner_quota(db, run.owner_id)
    p_q = select(_A).where(_A.run_id == run.id, _A.source == _O.GENERATED, _A.state == _S.PENDING, _A.is_deleted == 0).order_by(
        _A.create_time, _A.id).with_for_update().execution_options(populate_existing=True)
    if not (pending := list((await db.scalars(p_q)).all())):
        return
    active, now = _cfg(artifact_settings), shanghai_now(naive=True)
    _req(active.retention_days >= 1, "文件保留天数必须大于零", ValueError)
    ready_rows = (await db.execute(select(_A.filename, _A.source_path, _A.sha256, _A.byte_size, _A.visibility, _A.status, _A.expires_at).where(
        _A.run_id == run.id, _A.source == _O.GENERATED, _A.state == _S.READY, _A.is_deleted == 0))).all()
    ready_names, ready_srcs = {str(r.filename) for r in ready_rows if r.filename}, {str(r.source_path) for r in ready_rows if r.source_path}
    ready_digests = {(str(r.source_path), str(r.sha256)) for r in ready_rows if r.source_path and r.sha256}
    live_cnt = sum(1 for r in ready_rows if r.visibility == _V.DELIVERABLE.value and int(r.status or 0) == 1 and (r.expires_at is None or r.expires_at > now))
    live_bytes = sum(int(r.byte_size or 0) for r in ready_rows
                     if r.visibility == _V.DELIVERABLE.value and int(r.status or 0) == 1 and (r.expires_at is None or r.expires_at > now))
    limits = await _resolve_live_limits_in_tx(db, run, artifact_settings=active, publish_limits=publish_limits,
                                              max_single_bytes=max_single_bytes, max_total_bytes=max_total_bytes, max_file_count=max_file_count)
    win_pfx, canonical, auto_by_src, other, superseded = (f"auto:{run.checkpoint_id[:36]}:" if run.checkpoint_id else None), [], {}, [], []
    for art in pending:
        pub, src = str(art.publication_key or ""), (str(art.source_path) if art.source_path else None)
        if pub.startswith("auto:"):
            stale = ((win_pfx and not pub.startswith(win_pfx)) or (src is None and art.filename and str(art.filename) in ready_names)
                     or (src is not None and ((src, str(art.sha256 or "")) in ready_digests or src in ready_srcs)))
            if stale:
                superseded.append(art)
            elif src is not None and src in auto_by_src:
                superseded.append(canonical[auto_by_src[src]])
                canonical[auto_by_src[src]] = art
            else:
                auto_by_src.__setitem__(src, len(canonical)) if src is not None else None
                canonical.append(art)
        elif src is not None and (src, str(art.sha256 or "")) in ready_digests:
            superseded.append(art)
        else:
            (canonical if pub.startswith("explicit:") else other).append(art)
    covered, candidates = ready_names | {str(a.filename) for a in canonical if a.filename}, list(canonical)
    for art in other:
        (superseded if (art.filename and str(art.filename) in covered) else candidates).append(art)
        covered.add(str(art.filename)) if (art.filename and str(art.filename) not in covered) else None
    owner_cnt, owner_bytes = await _active_owner_usage(db, run.owner_id, exclude_artifact_ids=[p.id for p in pending])
    to_promote: list[Artifact] = []
    for art in candidates:
        sz, is_deliv = int(art.byte_size or 0), art.visibility == _V.DELIVERABLE.value
        over = owner_cnt + 1 > active.owner_max_files or owner_bytes + sz > active.owner_max_bytes or (is_deliv and (
            sz > limits.max_single_bytes or (limits.max_file_count is not None and live_cnt + 1 > limits.max_file_count)
            or (limits.max_total_bytes is not None and live_bytes + sz > limits.max_total_bytes)))
        if over:
            logger.warning("终态交付物晋升触发配额上限，跳过晋升 run_id={} artifact_id={} filename={} bytes={}", run.id, art.id, art.filename, sz)
            superseded.append(art)
            continue
        live_cnt, live_bytes = (live_cnt + 1, live_bytes + sz) if is_deliv else (live_cnt, live_bytes)
        owner_cnt, owner_bytes = owner_cnt + 1, owner_bytes + sz
        to_promote.append(art)
    for stale in superseded:
        stale.state, stale.is_deleted = _S.DELETED, 1
    if to_promote:
        expires_at = completed_at + timedelta(days=active.retention_days)
        start_seq = await get_run_event_sink().allocate_event_sequences(db, run.id, len(to_promote))
        for offset, art in enumerate(to_promote):
            art.state, art.expires_at = _S.READY, expires_at
            db.add(AgentRunEvent(run_id=run.id, sequence=start_seq + offset, protocol_version=1,
                                 event_type=RunEventType.ARTIFACT_PUBLISHED, state=_RS.COMPLETED, artifact_id=art.id))
    await db.flush()
def register_artifact_plugins() -> None:
    return None
@dataclass(frozen=True, slots=True)
class FileVersionEntry:
    id: str
    artifact_id: str
    filename: str
    version_no: int
    is_latest: bool
    byte_size: int
    removed: bool = False
@dataclass(frozen=True, slots=True)
class FileVersionArchivePlan:
    action: Literal["noop", "promote_existing", "restore_existing", "insert_new"]
    target_id: str | None
    demote_ids: tuple[str, ...]
    next_version_no: int
@dataclass(frozen=True, slots=True)
class VersionedFileSpec:
    model: Any
    scope_column: Any
    scope_model: Any
    reuse_removed_row: bool
    owner_scoped_retention: bool
    upload_summary_template: str
    automation_summary_template: str
    agent_summary_template: str
def plan_file_version_archive(
    existing_entries: Sequence[FileVersionEntry], *, artifact_id: str, filename: str, reuse_removed_row: bool = True
) -> FileVersionArchivePlan:
    same_art = [e for e in existing_entries if e.artifact_id == artifact_id]
    if (active := next((e for e in same_art if not e.removed), None)) is not None:
        if active.is_latest:
            return FileVersionArchivePlan("noop", active.id, (), active.version_no)
        sn = [e for e in existing_entries if e.filename == active.filename]
        demote = tuple(e.id for e in sn if e.is_latest and not e.removed and e.id != active.id)
        return FileVersionArchivePlan("promote_existing", active.id, demote, max((e.version_no for e in sn), default=0) + 1)
    removed = next((e for e in same_art if e.removed), None) if reuse_removed_row else None
    sn = [e for e in existing_entries if e.filename == filename]
    demote, nv = tuple(e.id for e in sn if e.is_latest and not e.removed), max((e.version_no for e in sn), default=0) + 1
    return FileVersionArchivePlan("restore_existing", removed.id, demote, nv) if removed else FileVersionArchivePlan("insert_new", None, demote, nv)
def plan_file_version_remove(existing_entries: Sequence[FileVersionEntry], *, target_id: str) -> str | None:
    if (target := next((e for e in existing_entries if e.id == target_id and not e.removed), None)) is None or not target.is_latest:
        return None
    cands = [e for e in existing_entries if e.filename == target.filename and e.id != target.id and not e.removed]
    return max(cands, key=lambda e: (e.version_no, e.id)).id if cands else None
def compute_effective_latest_bytes(active_latest_by_filename: Mapping[str, int], incoming_by_filename: Mapping[str, int]) -> int:
    return sum({**{n: max(0, int(s)) for n, s in active_latest_by_filename.items()}, **{n: max(0, int(s)) for n, s in incoming_by_filename.items()}}.values())
async def _resolve_summary(
    db: AsyncSession, spec: VersionedFileSpec, *, explicit_summary: str | None, filename: str, version_no: int, source_type_value: str, run_id: str | None
) -> str:
    if explicit_summary and explicit_summary.strip():
        return " ".join(explicit_summary.strip().split())[:200]
    m_q = select(_M.content).where(_M.run_id == run_id, _M.role == MessageRole.ASSISTANT.value, _M.is_deleted == 0)
    if run_id and isinstance(reply := await db.scalar(m_q), str):
        for raw in reply.splitlines():
            if cleaned := raw.strip().lstrip("#>-*• \t").strip():
                compact = " ".join(cleaned.split())
                cut = next((i + 1 for sep in ("。", "！", "？", "!", "?") if 0 < (i := compact.find(sep)) <= 199), 200)
                return compact[:cut].strip()
    tmpls = {"user_upload": spec.upload_summary_template, "automation_generated": spec.automation_summary_template}
    return tmpls.get(source_type_value, spec.agent_summary_template).format(filename=filename, version_no=version_no)[:200]
async def resolve_file_producer_names(db: AsyncSession, *, user_ids: Sequence[int], agent_ids: Sequence[int]) -> tuple[dict[int, str], dict[int, str]]:
    uids = sorted(set(user_ids))
    rows = (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(uids)))).all() if uids else ()
    return {int(uid): (nick or uname or f"用户#{uid}").strip() for uid, nick, uname in rows}, await resolve_agent_names(db, agent_ids)
def _to_entry(r: Any) -> FileVersionEntry:
    return FileVersionEntry(r.id, r.artifact_id, r.filename, int(r.version_no), bool(r.is_latest), int(r.byte_size), r.removed_at is not None)
async def lock_scope_row(db: AsyncSession, scope_model: Any, scope_id: str) -> None:
    await db.scalar(select(scope_model.id).where(scope_model.id == scope_id, scope_model.is_deleted == 0).with_for_update())
async def find_model_retained_artifact_ids(db: AsyncSession, spec: VersionedFileSpec, artifact_ids: Sequence[str]) -> set[str]:
    if not (ids := sorted({a for a in artifact_ids if isinstance(a, str) and a})):
        return set()
    stmt = select(spec.model.artifact_id).join(spec.scope_model, spec.scope_model.id == spec.scope_column).where(
        spec.model.artifact_id.in_(ids), spec.model.removed_at.is_(None), spec.model.is_deleted == 0, spec.scope_model.is_deleted == 0)
    return {str(a) for a in (await db.scalars(stmt)).all()}
async def load_version_counts_by_filename(
    db: AsyncSession, spec: VersionedFileSpec, scope_id: str, filenames: Sequence[str], *, owner_id: int | None = None
) -> dict[str, int]:
    if not (names := sorted(set(filenames))):
        return {}
    conds = [spec.scope_column == scope_id, spec.model.filename.in_(names), spec.model.removed_at.is_(None), spec.model.is_deleted == 0,
             *([spec.model.owner_id == owner_id] if owner_id is not None else ())]
    q = select(spec.model.filename, func.count(spec.model.id)).where(*conds).group_by(spec.model.filename)
    return {str(f): int(c) for f, c in (await db.execute(q)).all()}
async def list_versioned_file_chain(
    db: AsyncSession, spec: VersionedFileSpec, *, scope_id: str, file_id: str, owner_id: int | None = None, not_found_detail: str = "文件不存在"
) -> tuple[str, list[Any]]:
    base = [spec.scope_column == scope_id, spec.model.removed_at.is_(None), spec.model.is_deleted == 0,
            *([spec.model.owner_id == owner_id] if owner_id is not None else ())]
    if (target := await db.scalar(select(spec.model).where(*base, spec.model.id == file_id))) is None:
        raise CustomException(status_code=404, custom_code=10002, detail=not_found_detail)
    stmt = select(spec.model).where(*base, spec.model.filename == target.filename).order_by(spec.model.version_no.asc(), spec.model.id.asc())
    return str(target.filename), list((await db.scalars(stmt)).all())
async def archive_versioned_file(
    db: AsyncSession, spec: VersionedFileSpec, *, scope_id: str, artifact_id: str, filename: str, media_type: str, byte_size: int,
    source_type_value: str, owner_id: int | None = None, producer_agent_id: int | None = None, run_id: str | None = None,
    change_summary: str | None = None, extra_new_fields: Mapping[str, Any] | None = None, note: str | None = None,
    message_seq: int | None = None, pin_retention: bool = True, scope_locked: bool = False,
) -> Any:
    await lock_scope_row(db, spec.scope_model, scope_id) if not scope_locked else None
    rel_q = select(spec.model).where(
        spec.scope_column == scope_id, spec.model.is_deleted == 0, or_(spec.model.filename == filename, spec.model.artifact_id == artifact_id))
    relevant = list((await db.scalars(rel_q)).all())
    if (same := next((r for r in relevant if r.artifact_id == artifact_id and r.removed_at is None), None)) and same.filename != filename:
        ex_q = select(spec.model).where(spec.scope_column == scope_id, spec.model.filename == same.filename, spec.model.is_deleted == 0)
        relevant.extend(r for r in (await db.scalars(ex_q)).all() if r.id not in {x.id for x in relevant})
    plan = plan_file_version_archive([_to_entry(r) for r in relevant], artifact_id=artifact_id, filename=filename, reuse_removed_row=spec.reuse_removed_row)
    if plan.demote_ids:
        await db.execute(update(spec.model).where(spec.model.id.in_(plan.demote_ids)).values(is_latest=False).execution_options(synchronize_session="fetch"))
    if plan.target_id is not None:
        record = {r.id: r for r in relevant}[plan.target_id]
        if plan.action != "noop":
            record.filename = record.filename if plan.action == "promote_existing" else filename
            record.is_latest, record.version_no, record.removed_at, record.update_time = True, plan.next_version_no, None, shanghai_now(naive=True)
            if spec.reuse_removed_row:
                record.removed_by_user_id = None
            if message_seq is not None:
                record.message_seq = message_seq
        if note is not None:
            record.note = note
        if not spec.reuse_removed_row and change_summary is not None:
            record.change_summary = " ".join(change_summary.strip().split())[:200] or None
        elif (plan.action != "noop" and spec.reuse_removed_row) or not record.change_summary:
            record.change_summary = await _resolve_summary(
                db, spec, explicit_summary=change_summary if spec.reuse_removed_row else None, filename=record.filename,
                version_no=int(record.version_no), source_type_value=source_type_value, run_id=run_id or record.run_id)
    else:
        summary = await _resolve_summary(
            db, spec, explicit_summary=change_summary, filename=filename, version_no=plan.next_version_no, source_type_value=source_type_value, run_id=run_id)
        record = spec.model(**{
            "id": str(uuid4()), spec.scope_column.key: scope_id, "artifact_id": artifact_id, "filename": filename, "media_type": media_type,
            "byte_size": int(byte_size), "version_no": plan.next_version_no, "is_latest": True, "source_type": source_type_value,
            "producer_agent_id": producer_agent_id, "run_id": run_id, "change_summary": summary, "removed_at": None, "is_deleted": 0, "status": 1,
            **(dict(extra_new_fields) if extra_new_fields else {}), **({"note": note} if note is not None else {}),
            **({"message_seq": message_seq} if message_seq is not None else {})})
        db.add(record)
    await db.flush()
    if pin_retention:
        await (pin_artifacts_retention(db, cast(int, owner_id), [artifact_id]) if spec.owner_scoped_retention
               else pin_artifacts_retention_by_ids(db, [artifact_id]))
    return record
async def remove_versioned_file(
    db: AsyncSession, spec: VersionedFileSpec, *, scope_id: str, target: Any, owner_id: int | None = None,
    removed_by_user_id: int | None = None, artifact_settings: _Cfg | None = None,
) -> datetime:
    conds = [spec.scope_column == scope_id, spec.model.filename == target.filename, spec.model.removed_at.is_(None), spec.model.is_deleted == 0,
             *([spec.model.owner_id == owner_id] if owner_id is not None else ())]
    same_name = list((await db.scalars(select(spec.model).where(*conds))).all())
    fb_id, now, removed_aid = plan_file_version_remove([_to_entry(r) for r in same_name], target_id=target.id), shanghai_now(naive=True), target.artifact_id
    target.removed_at, target.is_latest = now, False
    if removed_by_user_id is not None:
        target.removed_by_user_id = removed_by_user_id
    if (fb := next((r for r in same_name if r.id == fb_id), None)) is not None:
        fb.is_latest = True
    await db.flush()
    await release_artifacts_retention(
        db, owner_id, [removed_aid], still_retained_ids=await find_model_retained_artifact_ids(db, spec, [removed_aid]), settings=artifact_settings)
    return now
ArtifactRetentionReferenceProvider = Callable[[AsyncSession, Sequence[str]], Awaitable[set[str]]]
_ARTIFACT_RETENTION_PROVIDERS: PluginRegistry[str, ArtifactRetentionReferenceProvider] = PluginRegistry("artifacts.store.retention_providers")
def register_artifact_retention_provider(name: str, provider: ArtifactRetentionReferenceProvider) -> None:
    _ARTIFACT_RETENTION_PROVIDERS.register(name, provider)
def unregister_artifact_retention_provider(name: str) -> None:
    _ARTIFACT_RETENTION_PROVIDERS.unregister(name)
async def _pin_rows_expires_at(db: AsyncSession, rows: Sequence[Artifact], *, owner_id: int | None = None) -> None:
    if not (to_pin := sorted(i.id for i in rows if i.expires_at is not None)):
        return
    conds: list[Any] = [_A.id.in_(to_pin), *([_A.owner_id == owner_id] if owner_id is not None else ())]
    await db.execute(update(_A).where(*conds).values(expires_at=None).execution_options(synchronize_session=False))
    for item in rows:
        set_committed_value(item, "expires_at", None) if item.expires_at is not None else None
async def pin_artifacts_retention(db: AsyncSession, owner_id: int, artifact_ids: Sequence[str]) -> list[Artifact]:
    if not (ordered := list(dict.fromkeys(a for a in artifact_ids if a))):
        return []
    rows = list((await db.scalars(select(_A).where(_A.id.in_(sorted(ordered)), _A.owner_id == owner_id).order_by(_A.id.asc()).with_for_update())).all())
    allowed = await filter_accessible_artifacts(db, owner_id, rows, check_run=True, check_validity=True)
    _req(len(by_id := {i.id: i for i in rows if i.id in allowed}) == len(ordered), "文件不存在", ArtifactNotFoundError)
    pinned = [by_id[a] for a in ordered]
    await _pin_rows_expires_at(db, pinned, owner_id=owner_id)
    return pinned
async def pin_artifacts_retention_by_ids(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    if not (ids := sorted({a for a in artifact_ids if isinstance(a, str) and a})):
        return set()
    rows = list((await db.scalars(select(_A).where(_A.id.in_(ids), *ready_artifact_conds()).order_by(_A.id.asc()).with_for_update())).all())
    await _pin_rows_expires_at(db, rows)
    return {i.id for i in rows}
async def release_artifacts_retention(
    db: AsyncSession, owner_id: int | None, artifact_ids: Sequence[str], *, still_retained_ids: AbstractSet[str] = frozenset(), settings: _Cfg | None = None
) -> None:
    if not (cands := sorted({a for a in artifact_ids if isinstance(a, str) and a and a not in still_retained_ids})):
        return
    conds: list[Any] = [_A.id.in_(cands), _A.is_deleted == 0, _A.state == _S.READY, _A.expires_at.is_(None),
                        *([_A.owner_id == owner_id] if owner_id is not None else ())]
    if not (locked := list((await db.scalars(select(_A).where(*conds).order_by(_A.id.asc()).with_for_update())).all())):
        return
    locked_ids, retained = sorted(r.id for r in locked), set()
    for provider in _ARTIFACT_RETENTION_PROVIDERS.values():
        retained.update(await provider(db, locked_ids) or ())
    if targets := [a for a in locked_ids if a not in retained]:
        restored = shanghai_now(naive=True) + timedelta(days=max(1, _cfg(settings).retention_days))
        await db.execute(update(_A).where(_A.id.in_(targets)).values(expires_at=restored).execution_options(synchronize_session="fetch"))
        await db.flush()
async def _blob_refs(db: AsyncSession, *conds: Any) -> set[str]:
    return set((await db.scalars(select(_A.storage_key).where(*conds))).all())
async def prune_artifacts(sessions: _Sess, *, limit: int = 1000, settings: _Cfg | None = None) -> tuple[int, int]:
    _req(1 <= limit <= 1000, "无效的文件清理批量", ValueError)
    lock_token: str | None = ""
    if redis_module.redis_pool is not None:
        with suppress(Exception):
            lock_token = cand if await redis_module.redis_pool.set(_PRUNE_REDIS_LOCK_KEY, cand := uuid4().hex, nx=True, ex=_PRUNE_REDIS_LOCK_TTL) else None
    if lock_token is None:
        return 0, 0
    try:
        with system_cross_tenant_scope("artifact_gc"):
            now, active_runs, expired_targets = shanghai_now(naive=True), select(_R.id).where(_R.state.not_in(TERMINAL_STATES)), []
            async with sessions.begin() as db:
                exp_q = select(_A).where(
                    _A.expires_at.is_not(None), _A.expires_at <= now,
                    or_(_A.state == _S.READY, (_A.state == _S.PENDING) & or_(_A.source == _O.UPLOAD, _A.run_id.is_(None), _A.run_id.not_in(active_runs))),
                ).order_by(_A.expires_at, _A.id).limit(limit)
                for item in (expired := list((await db.scalars(exp_q)).all())):
                    expired_targets.append((item.storage_key, str(item.state), str(item.source)))
                    item.state, item.is_deleted = _S.DELETED, 1
            for key, st, src in expired_targets:
                await delete_blob(key, namespace=STAGING_BLOB_NAMESPACE, settings=settings) if (st == _S.PENDING and src == _O.UPLOAD) else None
                await delete_blob(key, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)
            before, orphaned = shanghai_now() - timedelta(seconds=ORPHAN_GRACE_SECONDS), 0
            loaders: list[tuple[str, Callable[[AsyncSession, list[str]], Awaitable[set[str]]]]] = [
                (DEFAULT_BLOB_NAMESPACE, lambda d, ks: _blob_refs(d, _A.storage_key.in_(ks), _A.state.in_((_S.READY, _S.PENDING)))),
                (STAGING_BLOB_NAMESPACE, lambda d, ks: _blob_refs(d, _A.storage_key.in_(ks), _A.state == _S.PENDING, _A.source == _O.UPLOAD)),
                *iter_blob_gc_providers()]
            for ns, loader in loaders:
                async for old_keys in old_blob_batches(before=before, batch_size=limit, namespace=ns, settings=settings):
                    async with sessions() as db:
                        refs = await loader(db, old_keys) if old_keys else set()
                    for key in [k for k in old_keys if k not in refs]:
                        await delete_blob(key, namespace=ns, settings=settings)
                        if (orphaned := orphaned + 1) >= limit:
                            return len(expired), orphaned
            return len(expired), orphaned
    finally:
        if lock_token and redis_module.redis_pool is not None:
            with suppress(Exception):
                await cast(Any, redis_module.redis_pool).eval(_PRUNE_RELEASE_LUA, 1, _PRUNE_REDIS_LOCK_KEY, lock_token)
