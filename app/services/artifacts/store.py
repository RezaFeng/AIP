# -*- coding: utf-8 -*-
"""Artifact 领域唯一写入口与生命周期引擎：配额锁控、S3 预签名两阶段直传、生成晋升、跨域托管 API 与安全 GC。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence, Set as AbstractSet
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
from pathlib import Path
import re
import tempfile
from typing import Any, Literal
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from loguru import logger
from sqlalchemy import event as sa_event, func, or_, select, text, union, update
from sqlalchemy.exc import IntegrityError, InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import set_committed_value
from sqlalchemy.orm.exc import ObjectDeletedError

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunEventType, RunState
from app.core.registry import PluginRegistry
from app.core.settings import AppSettings, ArtifactStorageSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
import app.db.redis_client as redis_module
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage
from app.schemas.artifact import ArtifactOut, ArtifactUploadInitOut
from app.services.auth.authorization import (
    ArtifactPublishLimits,
    resolve_artifact_publish_limits,
    resolve_run_policy_facts,
)
from app.services.auth.tenants import get_tenant
from app.services.artifacts.access import (
    can_read_artifact_run,
    filter_accessible_artifacts,
    get_owned_artifact,
)
from app.services.artifacts.blob import (
    DEFAULT_BLOB_NAMESPACE,
    STAGING_BLOB_NAMESPACE,
    BlobError,
    BlobIntegrityError,
    BlobNotFoundError,
    BlobStreamHandle,
    BlobTooLargeError,
    commit_temp_blob,
    delete_blob,
    download_blob_to_temp_file,
    head_blob,
    iter_blob_gc_providers,
    old_blob_batches,
    open_blob_stream,
    presign_upload_put,
    read_blob,
    store_blob,
    verify_blob_integrity,
    write_bytes_blob,
)
from app.services.artifacts.codecs import (
    UTF8_TEXT_MEDIA_TYPES,
    ArtifactConflictError,
    ArtifactError,
    ArtifactNotFoundError,
    ArtifactQuotaExceededError,
    ArtifactTooLargeError,
    ArtifactUnsupportedMediaError,
    ArtifactValidationError,
    artifact_read_max_bytes,
    generated_max_bytes,
    image_upload_max_bytes,
    is_generated_filename_allowed,
    upload_limit_for_filename,
    validate_file,
    validate_upload_filename,
)
from app.services.artifacts.context import (
    converge_turn_deliverable_items,
    load_run_context_artifact_ids,
    resolve_agent_names,
)
from app.services.artifacts.derived import read_paginated_text
from app.core.execution import (
    TERMINAL_STATES,
    AttemptRef,
    attempt_fencing_predicates,
    get_run_event_sink,
)

ORPHAN_GRACE_SECONDS = 3600
_PRUNE_REDIS_LOCK_KEY = "yp:lock:artifact_prune"
_PRUNE_REDIS_LOCK_TTL = 55


@dataclass(frozen=True, slots=True)
class ArtifactDetail:
    artifact: Artifact
    context_artifact_ids: list[str]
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


# ── 配额引擎（PostgreSQL 事务级咨询锁 + 覆盖索引 + 上传前无锁预检） ──

_LIVE_POLICY_CACHE_TABLES: frozenset[str] = frozenset(
    {
        "yp_tenant",
        "yp_resource_grant",
        "yp_tenant_member",
        "yp_member_org_affiliation",
        "yp_org_unit",
        "yp_role",
        "yp_role_binding",
        "yp_admin",
    }
)


def _is_valid_ready_artifact(art: Artifact | None, *, owner_id: int, now: datetime) -> bool:
    """校验产物仍为当前所有者有效、未禁用、未软删且未过期的 READY 正式产物。"""
    return (
        art is not None
        and art.owner_id == owner_id
        and art.state == ArtifactState.READY
        and art.status == 1
        and art.is_deleted == 0
        and (art.expires_at is None or art.expires_at > now)
    )


def _parse_optional_nonneg_int(raw: Any) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0:
        return raw
    return None


async def _refresh_clean_policy_objects_in_tx(db: AsyncSession) -> None:
    """在异步事务内原地刷新 Session 身份缓存中未修改的策略/租户/授权实体。

    相比同步 `db.expire(obj)`，原地 `await db.refresh(obj)` 既能 100% 穿透 Session 缓存读到并发事务最新提交值，
    又绝不将调用方已持有的 `Admin`/`Tenant`/`ResourceGrant` 实体留在未加载 `expired` 状态，彻底杜绝异步 `MissingGreenlet`。
    """
    sync_session = getattr(db, "sync_session", None)
    if sync_session is None:
        return
    pending = set(sync_session.dirty) | set(sync_session.new) | set(sync_session.deleted)
    targets = [
        obj
        for obj in list(sync_session.identity_map.values())
        if obj not in pending and getattr(obj.__class__, "__tablename__", None) in _LIVE_POLICY_CACHE_TABLES
    ]
    for obj in targets:
        try:
            await db.refresh(obj)
        except (InvalidRequestError, ObjectDeletedError):
            with suppress(Exception):
                sync_session.expunge(obj)


@contextmanager
def _force_populate_existing_selects(db: AsyncSession) -> Generator[None]:
    """在实时策略终审窗口内，为该 Session 的所有 ORM SELECT 强制附加 execution_options(populate_existing=True)。"""
    sync_session = getattr(db, "sync_session", None)
    if sync_session is None:
        yield
        return

    def _apply(orm_execute_state: Any) -> None:
        if orm_execute_state.is_select:
            orm_execute_state.update_execution_options(populate_existing=True)

    sa_event.listen(sync_session, "do_orm_execute", _apply)
    try:
        yield
    finally:
        sa_event.remove(sync_session, "do_orm_execute", _apply)


async def _refresh_run_chain_in_tx(db: AsyncSession, run: AgentRun | None) -> AgentRun | None:
    """在最终提交事务内以 populate_existing=True 刷新 AgentRun 及其委派祖先链，杜绝 Session 旧缓存穿透。"""
    if run is None:
        return None
    sync_session = getattr(db, "sync_session", None)
    pending = (
        set(sync_session.dirty) | set(sync_session.new) | set(sync_session.deleted)
        if sync_session is not None
        else set()
    )
    effective_run = run
    if run not in pending:
        refreshed = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == run.id)
            .execution_options(populate_existing=True)
        )
        if refreshed is not None:
            effective_run = refreshed

    seen: set[str] = {effective_run.id}
    cur_id = effective_run.parent_run_id or effective_run.handoff_from_run_id
    depth = 0
    while cur_id and cur_id not in seen and depth < 16:
        seen.add(cur_id)
        if any(isinstance(obj, AgentRun) and getattr(obj, "id", None) == cur_id for obj in pending):
            break
        anc = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == cur_id)
            .execution_options(populate_existing=True)
        )
        if anc is None:
            break
        cur_id = anc.parent_run_id or anc.handoff_from_run_id
        depth += 1
    return effective_run


async def _active_owner_usage(
    db: AsyncSession,
    owner_id: int,
    *,
    exclude_artifact_id: str | None = None,
    exclude_artifact_ids: Sequence[str] | None = None,
) -> tuple[int, int]:
    now = shanghai_now(naive=True)
    conds: list[Any] = [
        Artifact.owner_id == owner_id,
        Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if exclude_artifact_id is not None:
        conds.append(Artifact.id != exclude_artifact_id)
    if exclude_artifact_ids:
        conds.append(Artifact.id.not_in(list(exclude_artifact_ids)))
    count, total = (
        await db.execute(
            select(func.count(Artifact.id), func.coalesce(func.sum(Artifact.byte_size), 0)).where(*conds),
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
    """使用 PostgreSQL 事务级咨询锁序列化同一用户的配额扣减；SQLite 单写事务天然串行无需额外锁。"""
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext('artifact_quota:' || CAST(:owner_id AS text)))"),
            {"owner_id": str(owner_id)},
        )


async def enforce_owner_quota(
    db: AsyncSession,
    owner_id: int,
    *,
    add_count: int,
    add_bytes: int,
    settings: ArtifactStorageSettings | None = None,
    max_files_override: int | None = None,
    max_bytes_override: int | None = None,
    exclude_artifact_id: str | None = None,
    acquire_lock: bool = True,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if active.owner_max_files < 1 or active.owner_max_bytes < 1:
        raise ArtifactValidationError("文件配额配置无效")
    owner_exists = await db.scalar(select(Admin.id).where(Admin.id == owner_id))
    if owner_exists is None:
        raise ArtifactValidationError("文件所有者不存在")
    if acquire_lock:
        await _lock_owner_quota(db, owner_id)
    effective_max_files = active.owner_max_files
    if max_files_override is not None:
        effective_max_files = min(effective_max_files, max(0, int(max_files_override)))
    effective_max_bytes = active.owner_max_bytes
    if max_bytes_override is not None:
        effective_max_bytes = min(effective_max_bytes, max(0, int(max_bytes_override)))
    count, total = await _active_owner_usage(db, owner_id, exclude_artifact_id=exclude_artifact_id)
    if count + add_count > effective_max_files or total + add_bytes > effective_max_bytes:
        raise ArtifactQuotaExceededError("文件数量或存储容量超过用户配额")


async def _resolve_live_tenant_storage_limits_in_tx(
    db: AsyncSession,
    *,
    tenant_id: int,
    default_max_single_bytes: int,
    artifact_settings: ArtifactStorageSettings,
    publish_limits: ArtifactPublishLimits | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
) -> ArtifactPublishLimits:
    """在当前数据库事务内绕过 Session 缓存解析租户实时存储配额，用于无 AgentRun 绑定入口（如上传完成、无 run_id 溢出产物）。"""
    tenant_out = None
    with _force_populate_existing_selects(db):
        try:
            if get_tenant_scope().mode == TenantScopeMode.UNSET:
                with tenant_scope(int(tenant_id)):
                    await _refresh_clean_policy_objects_in_tx(db)
                    tenant_out = await get_tenant(db, int(tenant_id))
            else:
                await _refresh_clean_policy_objects_in_tx(db)
                tenant_out = await get_tenant(db, int(tenant_id))
        except CustomException as exc:
            if exc.error_code != "TENANT_NOT_FOUND":
                raise

    tenant_max_single: int | None = None
    tenant_max_total: int | None = None
    tenant_max_count: int | None = None
    if tenant_out is not None:
        if tenant_out.status is not None and tenant_out.status != 1:
            raise ArtifactQuotaExceededError("所属租户已停用，拒绝发布文件")
        gov = dict(tenant_out.governance_policy or {})
        quota = dict(tenant_out.quota_policy or {})

        def _pick(key: str) -> Any:
            if key in gov and gov[key] is not None:
                return gov[key]
            if key in quota and quota[key] is not None:
                return quota[key]
            return None

        tenant_max_single = _parse_optional_nonneg_int(_pick("artifact_max_file_bytes"))
        tenant_max_total = _parse_optional_nonneg_int(_pick("artifact_max_total_bytes"))
        tenant_max_count = _parse_optional_nonneg_int(_pick("artifact_max_file_count"))

    base = resolve_artifact_publish_limits(
        default_max_single_bytes=default_max_single_bytes,
        default_max_total_bytes=artifact_settings.owner_max_bytes,
        default_max_file_count=artifact_settings.owner_max_files,
        explicit_limits=publish_limits,
        max_single_bytes=max_single_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
    )
    eff_single = base.max_single_bytes if tenant_max_single is None else min(base.max_single_bytes, tenant_max_single)
    eff_total = base.max_total_bytes
    if tenant_max_total is not None:
        eff_total = tenant_max_total if eff_total is None else min(eff_total, tenant_max_total)
    eff_count = base.max_file_count
    if tenant_max_count is not None:
        eff_count = tenant_max_count if eff_count is None else min(eff_count, tenant_max_count)
    return ArtifactPublishLimits(
        max_single_bytes=eff_single,
        max_total_bytes=eff_total,
        max_file_count=eff_count,
    )


async def _resolve_live_artifact_publish_limits_in_tx(
    db: AsyncSession,
    run: AgentRun | None,
    *,
    artifact_settings: ArtifactStorageSettings,
    publish_limits: ArtifactPublishLimits | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
    tenant_id: int | None = None,
    default_max_single_bytes: int | None = None,
) -> ArtifactPublishLimits:
    """在当前数据库事务内绕过 Session 缓存解析并单调收窄交付物发布配额（原授权上限 ∩ 租户/主体/委托实时策略）。"""
    base_single = generated_max_bytes(artifact_settings) if default_max_single_bytes is None else int(default_max_single_bytes)
    if run is not None and run.tenant_id is not None:
        fresh_run = await _refresh_run_chain_in_tx(db, run)
        assert fresh_run is not None
        app_settings = AppSettings(artifact=artifact_settings)
        with _force_populate_existing_selects(db):
            if get_tenant_scope().mode == TenantScopeMode.UNSET:
                with tenant_scope(int(fresh_run.tenant_id)):
                    await _refresh_clean_policy_objects_in_tx(db)
                    policy_facts = await resolve_run_policy_facts(db, fresh_run, settings=app_settings, skip_agent_access=True)
            else:
                await _refresh_clean_policy_objects_in_tx(db)
                policy_facts = await resolve_run_policy_facts(db, fresh_run, settings=app_settings, skip_agent_access=True)
        if not policy_facts.principal_active:
            raise ArtifactQuotaExceededError(policy_facts.principal_denial_message or "所属租户或执行主体授权已失效，拒绝发布交付物")
        return resolve_artifact_publish_limits(
            default_max_single_bytes=base_single,
            default_max_total_bytes=artifact_settings.owner_max_bytes,
            default_max_file_count=artifact_settings.owner_max_files,
            policy_facts=policy_facts,
            explicit_limits=publish_limits,
            max_single_bytes=max_single_bytes,
            max_total_bytes=max_total_bytes,
            max_file_count=max_file_count,
        )
    if tenant_id is not None:
        return await _resolve_live_tenant_storage_limits_in_tx(
            db,
            tenant_id=int(tenant_id),
            default_max_single_bytes=base_single,
            artifact_settings=artifact_settings,
            publish_limits=publish_limits,
            max_single_bytes=max_single_bytes,
            max_total_bytes=max_total_bytes,
            max_file_count=max_file_count,
        )
    return resolve_artifact_publish_limits(
        default_max_single_bytes=base_single,
        default_max_total_bytes=artifact_settings.owner_max_bytes,
        default_max_file_count=artifact_settings.owner_max_files,
        explicit_limits=publish_limits,
        max_single_bytes=max_single_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
    )


async def _enforce_run_deliverable_limits_in_tx(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
    single_file_bytes: int,
    add_count: int,
    add_bytes: int,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
    exclude_artifact_id: str | None = None,
) -> None:
    """在已按统一锁序（AgentRun 行锁 -> 配额咨询锁 -> Artifact 行锁）加锁的提交事务内，终审交付物单文件、总大小与文件数量配额。"""
    if max_single_bytes is not None and single_file_bytes > int(max_single_bytes):
        raise ArtifactQuotaExceededError(f"交付文件超过能力单文件大小配额上限（{int(max_single_bytes)} B）")
    if max_total_bytes is None and max_file_count is None:
        return
    now = shanghai_now(naive=True)
    conds: list[Any] = [
        Artifact.run_id == run_id,
        Artifact.owner_id == owner_id,
        Artifact.source == ArtifactOrigin.GENERATED,
        Artifact.visibility == ArtifactVisibility.DELIVERABLE.value,
        Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if exclude_artifact_id is not None:
        conds.append(Artifact.id != exclude_artifact_id)
    row = (
        await db.execute(
            select(
                func.count(Artifact.id),
                func.coalesce(func.sum(Artifact.byte_size), 0),
            ).where(*conds)
        )
    ).one()
    live_count = int(row[0] or 0)
    live_bytes = int(row[1] or 0)
    if max_file_count is not None and live_count + add_count > int(max_file_count):
        raise ArtifactQuotaExceededError(f"本轮累计交付文件数超过配额上限（上限 {int(max_file_count)} 个）")
    if max_total_bytes is not None and live_bytes + add_bytes > int(max_total_bytes):
        raise ArtifactQuotaExceededError(f"本轮累计交付物总大小超过配额上限（上限 {int(max_total_bytes)} B）")


async def _cleanup_uncommitted_blob(
    key: str,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    try:
        await delete_blob(key, namespace=namespace, settings=settings)
    except Exception as exc:
        logger.warning("未提交文件的对象清理失败：{}", type(exc).__name__)


def build_publication_key(
    filename: str,
    *,
    action_id: str | None = None,
    checkpoint_id: str | None = None,
    source_path: str | None = None,
) -> str:
    """统一显式交付、自动交付与兼容入口的幂等发布键：稳定业务动作 ID / 候选检查点 + 逻辑文件名。"""
    clean_action = (action_id or "").strip()
    if clean_action:
        name_hash = hashlib.sha256(filename.encode("utf-8")).hexdigest()[:32]
        return f"explicit:{clean_action[:36]}:{name_hash}"
    clean_ckpt = (checkpoint_id or "").strip()
    if clean_ckpt:
        logical = (source_path or filename).strip()
        logical_hash = hashlib.sha256(logical.encode("utf-8")).hexdigest()[:32]
        return f"auto:{clean_ckpt[:36]}:{logical_hash}"
    return "model-file-" + hashlib.sha256(filename.encode("utf-8")).hexdigest()


# ── S3 预签名两阶段直传（init 指向可写 staging / complete 校验字节后提交不可变正式对象） ──


async def _abort_pending_upload(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    staging_key: str,
    formal_key: str | None = None,
    settings: ArtifactStorageSettings,
) -> None:
    """在统一锁顺序下中止仍处于 PENDING 的上传行并清理暂存/未提交正式对象（绝不伤害已被并发胜者提交的 READY 对象）。"""
    await _lock_owner_quota(db, owner_id)
    locked = await db.scalar(
        select(Artifact)
        .where(Artifact.id == artifact_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    aborted = False
    if locked is not None and locked.owner_id == owner_id and locked.state == ArtifactState.PENDING:
        locked.state = ArtifactState.DELETED
        locked.is_deleted = 1
        aborted = True
    await db.commit()
    if formal_key:
        await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)
    if aborted:
        await _cleanup_uncommitted_blob(staging_key, namespace=STAGING_BLOB_NAMESPACE, settings=settings)


async def _init_artifact_upload_core(
    db: AsyncSession,
    owner_id: int,
    *,
    filename: str,
    byte_size: int,
    content_type: str | None = None,
    public_origin: str = "",
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    _ = content_type
    active = settings if settings is not None else ArtifactStorageSettings()
    cleaned_name, expected_media_type = validate_upload_filename(filename)
    limit = upload_limit_for_filename(cleaned_name, active)
    if byte_size <= 0:
        raise ArtifactValidationError("文件不能为空")
    if byte_size > limit:
        raise ArtifactTooLargeError(f"单个文件超过 {limit / (1024 * 1024):g} MiB")
    if active.upload_presign_ttl_seconds < 1:
        raise ArtifactValidationError("预签名有效期配置无效")

    now = shanghai_now(naive=True)
    expires_at = now + timedelta(seconds=active.upload_presign_ttl_seconds)
    artifact_id = str(uuid4())
    staging_key = uuid4().hex
    endpoint = (
        active.s3_public_endpoint_url.strip().rstrip("/")
        or public_origin.strip().rstrip("/")
        or active.s3_endpoint_url.strip().rstrip("/")
    )
    effective_content_type = expected_media_type

    scope = get_tenant_scope()
    effective_tenant_id = (
        int(scope.tenant_id)
        if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None
        else 1
    )

    try:
        await _lock_owner_quota(db, owner_id)
        live_limits = await _resolve_live_tenant_storage_limits_in_tx(
            db,
            tenant_id=effective_tenant_id,
            default_max_single_bytes=limit,
            artifact_settings=active,
        )
        if byte_size > live_limits.max_single_bytes:
            raise ArtifactQuotaExceededError(f"上传文件超过单文件大小配额上限（{live_limits.max_single_bytes} B）")
        await enforce_owner_quota(
            db,
            owner_id,
            add_count=1,
            add_bytes=byte_size,
            settings=active,
            max_files_override=live_limits.max_file_count,
            max_bytes_override=live_limits.max_total_bytes,
            acquire_lock=False,
        )
        artifact = Artifact(
            id=artifact_id,
            tenant_id=effective_tenant_id,
            owner_id=owner_id,
            filename=cleaned_name,
            media_type=effective_content_type,
            byte_size=byte_size,
            sha256="0" * 64,
            storage_key=staging_key,
            source=ArtifactOrigin.UPLOAD,
            state=ArtifactState.PENDING,
            is_deleted=0,
            status=1,
            expires_at=expires_at,
        )
        db.add(artifact)
        await db.flush()
        upload_url, headers = presign_upload_put(
            staging_key,
            content_type=effective_content_type,
            expires_in=active.upload_presign_ttl_seconds,
            public_endpoint_url=endpoint,
            namespace=STAGING_BLOB_NAMESPACE,
            settings=active,
        )
        await db.commit()
    except BaseException:
        await db.rollback()
        raise

    return ArtifactUploadInitOut(
        artifact_id=artifact_id,
        upload_url=upload_url,
        method="PUT",
        headers=headers,
        expires_at=expires_at,
        max_bytes=limit,
    ).model_dump(mode="json")


async def _complete_artifact_upload_core(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    active = settings if settings is not None else ArtifactStorageSettings()
    item = await db.get(Artifact, artifact_id)
    if (
        item is None
        or item.owner_id != owner_id
        or item.source != ArtifactOrigin.UPLOAD
        or item.status != 1
        or item.is_deleted != 0
    ):
        await db.rollback()
        raise ArtifactNotFoundError("文件不存在")

    now = shanghai_now(naive=True)
    if item.state == ArtifactState.READY:
        if item.expires_at is not None and item.expires_at <= now:
            await db.rollback()
            raise ArtifactNotFoundError("文件不存在")
        payload = ArtifactOut.model_validate(item).model_dump(mode="json")
        await db.rollback()
        return payload
    if item.state != ArtifactState.PENDING or (item.expires_at is not None and item.expires_at <= now):
        await db.rollback()
        raise ArtifactValidationError("上传会话已过期，请重新发起上传")

    staging_key = item.storage_key
    filename = item.filename
    # 结束只读快照事务，确保所有暂存读取、字节校验与不可变正式对象写入都在数据库事务外执行
    await db.rollback()

    limit = upload_limit_for_filename(filename, active)
    try:
        actual_size = await head_blob(staging_key, namespace=STAGING_BLOB_NAMESPACE, settings=active)
    except BlobNotFoundError:
        raise ArtifactValidationError("文件尚未上传至对象存储") from None
    if actual_size <= 0:
        await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, settings=active)
        raise ArtifactValidationError("文件不能为空")
    if actual_size > limit:
        await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, settings=active)
        raise ArtifactTooLargeError(f"单个文件超过 {limit / (1024 * 1024):g} MiB")

    formal_key = uuid4().hex
    formal_uploaded = False
    staged_temp_path: Path | None = None
    try:
        try:
            staged = await download_blob_to_temp_file(
                staging_key,
                max_bytes=limit,
                namespace=STAGING_BLOB_NAMESPACE,
                settings=active,
            )
        except BlobNotFoundError:
            raise ArtifactValidationError("文件尚未上传至对象存储") from None
        except BlobTooLargeError as exc:
            await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, settings=active)
            raise ArtifactTooLargeError(str(exc)) from None

        staged_temp_path = staged.temp_path
        if staged.byte_size <= 0:
            await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, settings=active)
            raise ArtifactValidationError("文件不能为空")

        try:
            media_type = await asyncio.to_thread(
                validate_file,
                staged.temp_path,
                filename,
                max_image_bytes=image_upload_max_bytes(active),
            )
        except ArtifactError:
            await _abort_pending_upload(db, artifact_id, owner_id, staging_key=staging_key, settings=active)
            raise

        # 按已下载并通过校验的同一份字节提交服务端不可变正式对象（绝不对可变暂存键先验后复制）
        await commit_temp_blob(
            staged.temp_path,
            formal_key,
            namespace=DEFAULT_BLOB_NAMESPACE,
            settings=active,
        )
        staged_temp_path = None
        formal_uploaded = True
    finally:
        if staged_temp_path is not None:
            await asyncio.to_thread(staged_temp_path.unlink, True)

    if active.retention_days < 1:
        if formal_uploaded:
            await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
        raise ArtifactValidationError("文件保留天数必须大于零")

    # 短事务内按统一锁顺序（配额咨询锁 -> Artifact 行锁）复核状态、有效期、归属与配额差额
    winner_payload: dict[str, Any] | None = None
    committed = False
    try:
        await _lock_owner_quota(db, owner_id)
        locked_item = await db.scalar(
            select(Artifact)
            .where(Artifact.id == artifact_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        commit_now = shanghai_now(naive=True)
        if (
            locked_item is None
            or locked_item.owner_id != owner_id
            or locked_item.source != ArtifactOrigin.UPLOAD
            or locked_item.status != 1
            or locked_item.is_deleted != 0
        ):
            await db.rollback()
            await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
            raise ArtifactNotFoundError("文件不存在")

        # 并发 complete 失败者复用已提交结果，绝不重复扣费，也绝不删除胜者的正式对象
        if locked_item.state == ArtifactState.READY:
            winner_payload = ArtifactOut.model_validate(locked_item).model_dump(mode="json")
            winner_key = locked_item.storage_key
            await db.rollback()
            if formal_uploaded and formal_key != winner_key:
                await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
            return winner_payload

        if locked_item.state != ArtifactState.PENDING or (
            locked_item.expires_at is not None and locked_item.expires_at <= commit_now
        ):
            await db.rollback()
            if formal_uploaded:
                await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
            raise ArtifactValidationError("上传会话已过期，请重新发起上传")

        # 在配额咨询锁内无条件按实时租户与用户配额终审（即便 delta_bytes == 0 亦拦截上传后租户收紧）
        try:
            live_limits = await _resolve_live_tenant_storage_limits_in_tx(
                db,
                tenant_id=int(locked_item.tenant_id or 1),
                default_max_single_bytes=limit,
                artifact_settings=active,
            )
            if staged.byte_size > live_limits.max_single_bytes:
                raise ArtifactQuotaExceededError(
                    f"上传文件超过单文件大小配额上限（{live_limits.max_single_bytes} B）"
                )
            await enforce_owner_quota(
                db,
                owner_id,
                add_count=1,
                add_bytes=staged.byte_size,
                settings=active,
                max_files_override=live_limits.max_file_count,
                max_bytes_override=live_limits.max_total_bytes,
                exclude_artifact_id=artifact_id,
                acquire_lock=False,
            )
        except ArtifactQuotaExceededError:
            await db.rollback()
            await _abort_pending_upload(
                db,
                artifact_id,
                owner_id,
                staging_key=staging_key,
                formal_key=formal_key if formal_uploaded else None,
                settings=active,
            )
            formal_uploaded = False
            raise

        cas_result = await db.execute(
            update(Artifact)
            .where(
                Artifact.id == artifact_id,
                Artifact.owner_id == owner_id,
                Artifact.state == ArtifactState.PENDING,
                Artifact.is_deleted == 0,
            )
            .values(
                storage_key=formal_key,
                byte_size=staged.byte_size,
                sha256=staged.sha256,
                media_type=media_type,
                state=ArtifactState.READY,
                expires_at=commit_now + timedelta(days=active.retention_days),
                update_time=commit_now,
            )
            .execution_options(synchronize_session=False)
        )
        if cas_result.rowcount != 1:
            await db.rollback()
            raced = await db.scalar(
                select(Artifact)
                .where(Artifact.id == artifact_id)
                .execution_options(populate_existing=True)
            )
            if (
                raced is not None
                and raced.owner_id == owner_id
                and raced.state == ArtifactState.READY
                and raced.is_deleted == 0
                and raced.status == 1
            ):
                winner_payload = ArtifactOut.model_validate(raced).model_dump(mode="json")
                winner_key = raced.storage_key
                await db.rollback()
                if formal_uploaded and formal_key != winner_key:
                    await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
                return winner_payload
            if formal_uploaded:
                await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
            raise ArtifactValidationError("上传会话已过期，请重新发起上传")

        await db.commit()
        committed = True
    except BaseException:
        if not committed and winner_payload is None:
            await db.rollback()
            if formal_uploaded:
                await _cleanup_uncommitted_blob(formal_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=active)
        raise

    committed_item = await db.scalar(
        select(Artifact)
        .where(Artifact.id == artifact_id)
        .execution_options(populate_existing=True)
    )
    assert committed_item is not None
    winner_payload = ArtifactOut.model_validate(committed_item).model_dump(mode="json")

    # 提交后尽力清理暂存对象（若此时崩溃或失败，可重入 GC 将回收未被引用的 staging 对象）
    await _cleanup_uncommitted_blob(staging_key, namespace=STAGING_BLOB_NAMESPACE, settings=active)
    return winner_payload


# ── 薄路由门面（HTTP v1/v2 共用） ──


async def get_artifact_detail(db: AsyncSession, artifact_id: str, owner_id: int) -> ArtifactDetail:
    item = await get_owned_artifact(db, artifact_id, owner_id)
    context_ids: list[str] = []
    if item.source == ArtifactOrigin.GENERATED and item.run_id is not None:
        context_ids = (await load_run_context_artifact_ids(db, item.owner_id, [item.run_id])).get(item.run_id, [])
    return ArtifactDetail(artifact=item, context_artifact_ids=context_ids)


async def list_run_artifacts_detail(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    include_children: bool = False,
) -> list[ArtifactDetail]:
    run = await db.get(AgentRun, run_id)
    if run is None or not await can_read_artifact_run(db, run, owner_id):
        raise ArtifactNotFoundError("运行不存在")
    now = shanghai_now(naive=True)
    main_conditions: list[Any] = [
        Artifact.run_id == run_id,
        Artifact.owner_id == run.owner_id,
        Artifact.source == ArtifactOrigin.GENERATED,
        Artifact.state == ArtifactState.READY,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if owner_id != run.owner_id:
        main_conditions.append(Artifact.visibility == ArtifactVisibility.DELIVERABLE)
    items = list((await db.scalars(select(Artifact).where(*main_conditions).order_by(Artifact.create_time, Artifact.id))).all())
    child_runs_by_id: dict[str, AgentRun] = {}
    child_items: list[Artifact] = []
    if include_children and run.parent_run_id is None:
        child_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.parent_run_id == run_id,
                        AgentRun.owner_id == run.owner_id,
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
                            Artifact.owner_id == run.owner_id,
                            Artifact.source == ArtifactOrigin.GENERATED,
                            Artifact.state == ArtifactState.READY,
                            Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                            Artifact.status == 1,
                            Artifact.is_deleted == 0,
                            or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                        )
                        .order_by(Artifact.create_time, Artifact.id)
                    )
                ).all()
            )

    all_items = [*items, *child_items]
    allowed_ids = await filter_accessible_artifacts(db, owner_id, all_items, check_run=False, check_validity=False)
    visible_pairs: list[tuple[Artifact, AgentRun | None]] = [(item, None) for item in items if item.id in allowed_ids] + [
        (item, child_runs_by_id.get(item.run_id)) for item in child_items if item.id in allowed_ids and item.run_id is not None
    ]
    if include_children and run.parent_run_id is None:
        visible_pairs = converge_turn_deliverable_items(run_id, visible_pairs)

    visible_run_ids = sorted({pair[0].run_id for pair in visible_pairs if pair[0].run_id is not None})
    context_by_run = await load_run_context_artifact_ids(db, run.owner_id, visible_run_ids)
    agent_names = await resolve_agent_names(
        db,
        [pair[1].agent_id for pair in visible_pairs if pair[1] is not None and pair[1].agent_id is not None],
    )
    results: list[ArtifactDetail] = []
    for item, child_run in visible_pairs:
        producer_name: str | None = None
        producer_thread_id: str | None = None
        if child_run is not None:
            producer_name = (agent_names.get(child_run.agent_id) if child_run.agent_id is not None else (child_run.display_name or "临时子代理")) or (
                child_run.display_name or "子代理"
            )
            producer_thread_id = child_run.thread_id
        results.append(
            ArtifactDetail(
                artifact=item,
                context_artifact_ids=context_by_run.get(item.run_id, []) if item.run_id else [],
                producer_name=producer_name,
                producer_thread_id=producer_thread_id,
            )
        )
    return results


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
    max_bytes = artifact_read_max_bytes(active)
    try:
        if byte_range is None and _etag_matches(if_none_match, etag):
            await verify_blob_integrity(
                item.storage_key,
                expected_sha256=item.sha256,
                expected_size=item.byte_size,
                max_bytes=max_bytes,
                settings=active,
            )
            return ArtifactDownloadResult(artifact=item, not_modified=True, etag=etag, stream=None)
        stream = await open_blob_stream(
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


async def _has_active_run_referencing_artifact(db: AsyncSession, artifact_id: str) -> bool:
    related_runs = union(
        select(Artifact.run_id.label("run_id")).where(Artifact.id == artifact_id, Artifact.run_id.is_not(None)),
        select(AgentRunMessage.run_id.label("run_id"))
        .join(AgentMessageAttachment, AgentMessageAttachment.message_id == AgentRunMessage.id)
        .where(AgentMessageAttachment.artifact_id == artifact_id),
    )
    active = await db.scalar(
        select(AgentRun.id)
        .where(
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
    item = await get_owned_artifact(db, artifact_id, owner_id)
    if item.source == ArtifactOrigin.SKILL_RESOURCE:
        raise ArtifactConflictError("Skill 包资源是不可变版本文件，不能单独删除")
    if await _has_active_run_referencing_artifact(db, item.id):
        raise ArtifactConflictError("文件正在被未结束运行使用，请等待任务结束后再删除")
    storage_key = item.storage_key
    item.state = ArtifactState.DELETED
    item.is_deleted = 1
    await db.commit()
    try:
        await delete_blob(storage_key, settings=active)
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
    if isinstance(exc, ArtifactTooLargeError):
        raise CustomException(status_code=413, custom_code=10005, detail=str(exc)) from None
    if isinstance(exc, ArtifactUnsupportedMediaError):
        raise CustomException(status_code=415, custom_code=10006, detail=str(exc)) from None
    if isinstance(exc, ArtifactValidationError):
        raise CustomException(status_code=422, custom_code=10006, detail=str(exc)) from None
    if isinstance(exc, ArtifactError):
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    raise exc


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
    data["producer_name"] = detail.producer_name
    data["producer_thread_id"] = detail.producer_thread_id
    return data


async def init_artifact_upload(
    db: AsyncSession,
    owner_id: int,
    *,
    filename: str,
    byte_size: int,
    content_type: str | None = None,
    public_origin: str = "",
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    try:
        return await _init_artifact_upload_core(
            db,
            owner_id,
            filename=filename,
            byte_size=byte_size,
            content_type=content_type,
            public_origin=public_origin,
            settings=settings,
        )
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    raise AssertionError("unreachable")


async def complete_artifact_upload(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    try:
        return await _complete_artifact_upload_core(
            db,
            artifact_id,
            owner_id,
            settings=settings,
        )
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    raise AssertionError("unreachable")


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
                select(Artifact).where(*conditions).order_by(Artifact.create_time.desc(), Artifact.id.desc()).offset((page - 1) * page_size).limit(page_size)
            )
        ).all()
    )
    allowed_ids = await filter_accessible_artifacts(db, owner_id, rows, check_run=True, check_validity=False)
    visible = [item for item in rows if item.id in allowed_ids]
    generated = [item for item in visible if item.source == ArtifactOrigin.GENERATED and item.run_id is not None]
    run_ids = list(dict.fromkeys(item.run_id for item in generated if item.run_id is not None))
    context_map = await load_run_context_artifact_ids(db, owner_id, run_ids) if run_ids else {}
    serialized = [
        _serialize_artifact_detail(
            ArtifactDetail(
                artifact=item,
                context_artifact_ids=context_map.get(item.run_id, []) if item.run_id is not None else [],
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


async def read_artifact_detail(db: AsyncSession, artifact_id: str, owner_id: int) -> dict[str, Any]:
    try:
        detail = await get_artifact_detail(db, artifact_id, owner_id)
    except ArtifactError as exc:
        _raise_http_for_artifact_error(exc)
    return _serialize_artifact_detail(detail)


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
    """供 skills 域托管不可变版本 ZIP 包，由 artifacts 统一在锁外上传对象存储、锁内终审配额并构造 Artifact。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    key = uuid4().hex
    digest = hashlib.sha256(payload).hexdigest()
    try:
        await write_bytes_blob(key, payload, settings=active)
        with db.no_autoflush:
            await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=len(payload), settings=active)
    except BaseException:
        await _cleanup_uncommitted_blob(key, settings=active)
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
    return StagedPackageArtifact(artifact=artifact)


async def cleanup_staged_package_artifact(
    staged: StagedPackageArtifact | None,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    if staged is None:
        return
    active = settings if settings is not None else ArtifactStorageSettings()
    try:
        await delete_blob(staged.artifact.storage_key, settings=active)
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
    for key in storage_keys:
        try:
            await delete_blob(key, settings=active)
        except Exception:
            pass


def _hash_and_stat_file(path: Path) -> tuple[int, str]:
    hasher = hashlib.sha256()
    total = 0
    with path.open("rb") as stream:
        while chunk := stream.read(64 * 1024):
            total += len(chunk)
            hasher.update(chunk)
    return total, hasher.hexdigest()


def hash_local_file(file_path: Path) -> tuple[int, str]:
    if file_path.is_symlink() or not file_path.is_file():
        raise ArtifactValidationError("交付文件不存在或不是常规文件")
    return _hash_and_stat_file(file_path)


async def list_published_deliverable_digests(
    db: AsyncSession,
    *,
    owner_id: int,
    session_id: str | None,
    space_id: str | None,
    thread_id: str | None,
    exclude_run_id: str,
    isolated_workspace: bool = False,
) -> set[tuple[str, str]]:
    """查询同一持久化工作区作用域内历史已完成轮次已发布的交付物 (source_path, sha256) 集合，用于跨轮去重。"""
    if isolated_workspace:
        return set()
    if session_id:
        scope_filters: list[Any] = [
            AgentRun.session_id == session_id,
            or_(AgentRun.parent_run_id.is_(None), AgentRun.workspace_mode != AgentWorkspaceMode.ISOLATED.value),
        ]
    elif space_id and thread_id:
        scope_filters = [
            AgentRun.space_id == space_id,
            AgentRun.thread_id == thread_id,
            AgentRun.parent_run_id.is_(None),
        ]
    else:
        return set()

    now = shanghai_now(naive=True)
    rows = (
        await db.execute(
            select(Artifact.source_path, Artifact.sha256)
            .join(AgentRun, Artifact.run_id == AgentRun.id)
            .where(
                *scope_filters,
                Artifact.run_id != exclude_run_id,
                Artifact.owner_id == owner_id,
                Artifact.state == ArtifactState.READY,
                Artifact.visibility == ArtifactVisibility.DELIVERABLE.value,
                Artifact.source_path.is_not(None),
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                AgentRun.state == RunState.COMPLETED,
                AgentRun.is_deleted == 0,
            )
        )
    ).all()
    return {(row.source_path, row.sha256) for row in rows if row.source_path and row.sha256}


async def list_run_ready_deliverables_by_source(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
) -> dict[tuple[str, str], dict[str, Any]]:
    """查询本轮已显式发布为 READY 的交付物 (source_path, sha256) -> 句柄映射，供自动收尾幂等复用。"""
    now = shanghai_now(naive=True)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id == run_id,
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.READY,
                    Artifact.visibility == ArtifactVisibility.DELIVERABLE.value,
                    Artifact.source_path.is_not(None),
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.create_time.asc(), Artifact.id.asc())
            )
        ).all()
    )
    result: dict[tuple[str, str], dict[str, Any]] = {}
    for art in rows:
        if art.source_path and art.sha256:
            result[(art.source_path, art.sha256)] = {
                "artifact_id": art.id,
                "filename": art.filename,
                "media_type": art.media_type,
                "byte_size": int(art.byte_size or 0),
                "visibility": art.visibility or ArtifactVisibility.DELIVERABLE.value,
                "source_path": art.source_path,
            }
    return result


async def _stage_generated_artifact_core(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    lease_token: str,
    filename: str,
    *,
    byte_size: int,
    digest: str,
    source_file_path: Path,
    unlink_source: bool,
    publish_ready: bool = False,
    replace_pending: bool = False,
    visibility: ArtifactVisibility = ArtifactVisibility.DELIVERABLE,
    source_path: str | None = None,
    action_id: str | None = None,
    checkpoint_id: str | None = None,
    expected_lease_epoch: int | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> Artifact:
    active = settings if settings is not None else ArtifactStorageSettings()
    limit = generated_max_bytes(active)
    if max_single_bytes is not None:
        limit = min(limit, max(0, int(max_single_bytes)))
    if not is_generated_filename_allowed(filename) or len(filename) > 120:
        raise ArtifactValidationError("生成文件格式不支持或文件名超过 120 字符")
    if byte_size <= 0 or byte_size > limit:
        if max_single_bytes is not None and byte_size > max(0, int(max_single_bytes)):
            raise ArtifactQuotaExceededError(f"交付文件超过单文件大小配额上限（{int(max_single_bytes)} B）")
        raise ArtifactValidationError(f"生成文件为空或超过 {limit // (1024 * 1024)} MiB")
    publication_key = build_publication_key(
        filename,
        action_id=action_id,
        checkpoint_id=checkpoint_id,
        source_path=source_path,
    )
    immediate_ready = publish_ready

    async def existing_artifact() -> Artifact | None:
        async with sessions() as db:
            item = await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key))
            if item is not None and immediate_ready:
                if (
                    item.owner_id != owner_id
                    or item.status != 1
                    or item.is_deleted != 0
                    or (item.expires_at is not None and item.expires_at <= shanghai_now(naive=True))
                ):
                    raise ArtifactValidationError("结果引用已失效")
            return item

    target_state = ArtifactState.READY if immediate_ready else ArtifactState.PENDING
    existing = await existing_artifact()
    if existing is not None:
        can_replace = replace_pending and existing.state == ArtifactState.PENDING and target_state == ArtifactState.PENDING and existing.filename == filename
        if (
            existing.sha256 == digest
            and existing.filename == filename
            and (existing.state == target_state or (not immediate_ready and existing.state == ArtifactState.READY))
            and existing.visibility == visibility.value
            and (source_path is None or existing.source_path == source_path)
        ):
            if unlink_source:
                await asyncio.to_thread(source_file_path.unlink, True)
            return existing
        if not can_replace:
            if unlink_source:
                await asyncio.to_thread(source_file_path.unlink, True)
            raise ArtifactValidationError("同名生成文件内容冲突")

    key = uuid4().hex
    remote_attempted = False
    committed = False
    try:
        try:
            media_type = await asyncio.to_thread(validate_file, source_file_path, filename, generated=True)
            remote_attempted = True
            if unlink_source:
                await commit_temp_blob(source_file_path, key, settings=active)
            else:
                await store_blob(key, source_file_path, settings=active)
        finally:
            if unlink_source:
                await asyncio.to_thread(source_file_path.unlink, True)

        published_sequence = None
        replaced_storage_key = None
        purged_storage_keys: list[str] = []
        async with sessions.begin() as db:
            # 统一无环锁序（与 complete_run -> promote_pending_run_artifacts 完全一致，消除 PostgreSQL AB-BA 死锁）：
            # AgentRun(run_id) 行锁 -> artifact_quota:<owner_id> 事务咨询锁 -> Artifact 行锁
            run = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == run_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            now = shanghai_now(naive=True)
            if (
                run is None
                or run.tenant_id is None
                or run.owner_id != owner_id
                or run.state != RunState.RUNNING
                or run.lease_token != lease_token
                or (expected_lease_epoch is not None and int(run.lease_epoch or 0) != expected_lease_epoch)
            ):
                raise ArtifactValidationError("运行授权已失效")
            await _lock_owner_quota(db, owner_id)
            fenced_epoch = int(expected_lease_epoch) if expected_lease_epoch is not None else int(run.lease_epoch or 0)
            fenced_attempt = AttemptRef(
                tenant_id=int(run.tenant_id),
                run_id=run.id,
                worker_id=run.worker_id,
                epoch=fenced_epoch,
                token=lease_token,
            )
            clean_ckpt = (checkpoint_id or "").strip()
            if replace_pending and clean_ckpt and not immediate_ready:
                current_auto_prefix = f"auto:{clean_ckpt[:36]}:"
                stale_auto_rows = list(
                    (
                        await db.scalars(
                            select(Artifact)
                            .where(
                                Artifact.run_id == run_id,
                                Artifact.owner_id == owner_id,
                                Artifact.source == ArtifactOrigin.GENERATED,
                                Artifact.state == ArtifactState.PENDING,
                                Artifact.is_deleted == 0,
                                Artifact.publication_key.like("auto:%"),
                            )
                            .with_for_update()
                            .execution_options(populate_existing=True)
                        )
                    ).all()
                )
                purged_any = False
                for stale in stale_auto_rows:
                    stale_pub = str(stale.publication_key or "")
                    if stale_pub.startswith("auto:") and not stale_pub.startswith(current_auto_prefix):
                        stale.state = ArtifactState.DELETED
                        stale.is_deleted = 1
                        if stale.storage_key:
                            purged_storage_keys.append(stale.storage_key)
                        purged_any = True
                if purged_any:
                    await db.flush()
            current_existing = await db.scalar(
                select(Artifact)
                .where(Artifact.run_id == run_id, Artifact.publication_key == publication_key)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if current_existing is not None:
                if (
                    current_existing.owner_id == owner_id
                    and current_existing.is_deleted == 0
                    and current_existing.status == 1
                    and current_existing.sha256 == digest
                    and current_existing.filename == filename
                    and (
                        current_existing.state == target_state
                        or (not immediate_ready and current_existing.state == ArtifactState.READY)
                    )
                    and current_existing.visibility == visibility.value
                    and (not immediate_ready or current_existing.expires_at is None or current_existing.expires_at > now)
                ):
                    # 并发重入胜者已提交：复用胜者结果、不重复计费，并清理己方未提交对象
                    replaced_storage_key = key
                    artifact = current_existing
                elif (
                    replace_pending
                    and current_existing.owner_id == owner_id
                    and current_existing.state == ArtifactState.PENDING
                    and target_state == ArtifactState.PENDING
                    and current_existing.filename == filename
                    and current_existing.is_deleted == 0
                    and current_existing.status == 1
                ):
                    live_limits = (
                        await _resolve_live_artifact_publish_limits_in_tx(
                            db,
                            run,
                            artifact_settings=active,
                            max_single_bytes=max_single_bytes,
                            max_total_bytes=max_total_bytes,
                            max_file_count=max_file_count,
                        )
                        if visibility == ArtifactVisibility.DELIVERABLE
                        else None
                    )
                    await enforce_owner_quota(
                        db,
                        owner_id,
                        add_count=1,
                        add_bytes=byte_size,
                        settings=active,
                        exclude_artifact_id=current_existing.id,
                        acquire_lock=False,
                    )
                    if visibility == ArtifactVisibility.DELIVERABLE:
                        await _enforce_run_deliverable_limits_in_tx(
                            db,
                            run_id=run_id,
                            owner_id=owner_id,
                            single_file_bytes=byte_size,
                            add_count=1,
                            add_bytes=byte_size,
                            max_single_bytes=live_limits.max_single_bytes if live_limits is not None else max_single_bytes,
                            max_total_bytes=live_limits.max_total_bytes if live_limits is not None else max_total_bytes,
                            max_file_count=live_limits.max_file_count if live_limits is not None else max_file_count,
                            exclude_artifact_id=current_existing.id,
                        )
                    replaced_storage_key = current_existing.storage_key
                    current_existing.media_type = media_type
                    current_existing.byte_size = byte_size
                    current_existing.sha256 = digest
                    current_existing.storage_key = key
                    current_existing.visibility = visibility.value
                    if source_path is not None:
                        current_existing.source_path = source_path
                    current_existing.expires_at = now + timedelta(hours=1)
                    artifact = current_existing
                else:
                    raise ArtifactValidationError("同名生成文件内容冲突")
            else:
                if publish_ready and active.retention_days < 1:
                    raise ArtifactValidationError("文件保留期限配置不允许继续保存")
                live_limits = (
                    await _resolve_live_artifact_publish_limits_in_tx(
                        db,
                        run,
                        artifact_settings=active,
                        max_single_bytes=max_single_bytes,
                        max_total_bytes=max_total_bytes,
                        max_file_count=max_file_count,
                    )
                    if visibility == ArtifactVisibility.DELIVERABLE
                    else None
                )
                await enforce_owner_quota(
                    db,
                    owner_id,
                    add_count=1,
                    add_bytes=byte_size,
                    settings=active,
                    acquire_lock=False,
                )
                if visibility == ArtifactVisibility.DELIVERABLE:
                    await _enforce_run_deliverable_limits_in_tx(
                        db,
                        run_id=run_id,
                        owner_id=owner_id,
                        single_file_bytes=byte_size,
                        add_count=1,
                        add_bytes=byte_size,
                        max_single_bytes=live_limits.max_single_bytes if live_limits is not None else max_single_bytes,
                        max_total_bytes=live_limits.max_total_bytes if live_limits is not None else max_total_bytes,
                        max_file_count=live_limits.max_file_count if live_limits is not None else max_file_count,
                    )
                artifact = Artifact(
                    id=str(uuid4()),
                    tenant_id=int(run.tenant_id),
                    owner_id=owner_id,
                    run_id=run_id,
                    publication_key=publication_key,
                    filename=filename,
                    media_type=media_type,
                    byte_size=byte_size,
                    sha256=digest,
                    storage_key=key,
                    source=ArtifactOrigin.GENERATED,
                    visibility=visibility.value,
                    source_path=source_path,
                    state=target_state,
                    expires_at=now + (timedelta(days=active.retention_days) if immediate_ready else timedelta(hours=1)),
                    is_deleted=0,
                    status=1,
                )
                db.add(artifact)
                await db.flush()
                if immediate_ready:
                    updated = await db.execute(
                        update(AgentRun)
                        .where(
                            *attempt_fencing_predicates(AgentRun, fenced_attempt),
                            AgentRun.state == RunState.RUNNING,
                            AgentRun.version == run.version,
                        )
                        .values(version=run.version + 1)
                        .execution_options(synchronize_session=False)
                    )
                    if updated.rowcount != 1:
                        raise ArtifactValidationError("运行或结果发布竞争，交付物尚未发布")
                    published_sequence = await get_run_event_sink().allocate_event_sequences(db, run_id, 1)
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
        committed = True
    except IntegrityError:
        if remote_attempted and not committed:
            await _cleanup_uncommitted_blob(key, settings=active)
        existing = await existing_artifact()
        if existing is not None and existing.sha256 == digest and existing.filename == filename and existing.state == target_state:
            return existing
        raise ArtifactValidationError("同名生成文件内容冲突") from None
    except BaseException:
        if remote_attempted and not committed:
            await _cleanup_uncommitted_blob(key, settings=active)
        raise

    if replaced_storage_key is not None and replaced_storage_key != artifact.storage_key:
        await _cleanup_uncommitted_blob(replaced_storage_key, settings=active)
    for purged_key in purged_storage_keys:
        if purged_key != artifact.storage_key:
            await _cleanup_uncommitted_blob(purged_key, settings=active)
    if published_sequence is not None:
        await get_run_event_sink().notify_run_event(run_id, published_sequence, redis_enabled=redis_enabled)
    return artifact


async def stage_generated_artifact(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    lease_token: str,
    filename: str,
    data: bytes,
    *,
    publish_ready: bool = False,
    replace_pending: bool = False,
    visibility: ArtifactVisibility = ArtifactVisibility.DELIVERABLE,
    source_path: str | None = None,
    action_id: str | None = None,
    checkpoint_id: str | None = None,
    expected_lease_epoch: int | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> Artifact:
    active = settings if settings is not None else ArtifactStorageSettings()
    limit = generated_max_bytes(active)
    if max_single_bytes is not None:
        limit = min(limit, max(0, int(max_single_bytes)))
    if not data or len(data) > limit:
        if max_single_bytes is not None and len(data) > max(0, int(max_single_bytes)):
            raise ArtifactQuotaExceededError(f"交付文件超过单文件大小配额上限（{int(max_single_bytes)} B）")
        raise ArtifactValidationError(f"生成文件为空或超过 {limit // (1024 * 1024)} MiB")
    digest = hashlib.sha256(data).hexdigest()

    def _write_tmp() -> Path:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=f"yp-gen-{uuid4().hex}-",
            suffix=".tmp",
            delete=False,
        ) as stream:
            stream.write(data)
            return Path(stream.name)

    temporary = await asyncio.to_thread(_write_tmp)
    try:
        return await _stage_generated_artifact_core(
            sessions,
            run_id,
            owner_id,
            lease_token,
            filename,
            byte_size=len(data),
            digest=digest,
            source_file_path=temporary,
            unlink_source=True,
            publish_ready=publish_ready,
            replace_pending=replace_pending,
            visibility=visibility,
            source_path=source_path,
            action_id=action_id,
            checkpoint_id=checkpoint_id,
            expected_lease_epoch=expected_lease_epoch,
            max_single_bytes=max_single_bytes,
            max_total_bytes=max_total_bytes,
            max_file_count=max_file_count,
            settings=active,
            redis_enabled=redis_enabled,
        )
    except BaseException:
        await asyncio.to_thread(temporary.unlink, True)
        raise


async def stage_generated_artifact_from_path(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    lease_token: str,
    filename: str,
    file_path: Path,
    *,
    publish_ready: bool = False,
    replace_pending: bool = False,
    visibility: ArtifactVisibility = ArtifactVisibility.DELIVERABLE,
    source_path: str | None = None,
    action_id: str | None = None,
    checkpoint_id: str | None = None,
    expected_lease_epoch: int | None = None,
    precomputed_stat: tuple[int, str] | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> Artifact:
    """零内存拷贝流式发布本地磁盘文件为交付物（不删除源文件）。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    if file_path.is_symlink() or not file_path.is_file():
        raise ArtifactValidationError("交付文件不存在或不是常规文件")
    limit = generated_max_bytes(active)
    if max_single_bytes is not None:
        limit = min(limit, max(0, int(max_single_bytes)))
    if precomputed_stat is not None:
        byte_size, digest = precomputed_stat
        if byte_size <= 0 or byte_size > limit:
            if max_single_bytes is not None and byte_size > max(0, int(max_single_bytes)):
                raise ArtifactQuotaExceededError(f"交付文件超过单文件大小配额上限（{int(max_single_bytes)} B）")
            raise ArtifactValidationError(f"生成文件为空或超过 {limit // (1024 * 1024)} MiB")
    else:
        stat_size = file_path.stat().st_size
        if stat_size <= 0 or stat_size > limit:
            if max_single_bytes is not None and stat_size > max(0, int(max_single_bytes)):
                raise ArtifactQuotaExceededError(f"交付文件超过单文件大小配额上限（{int(max_single_bytes)} B）")
            raise ArtifactValidationError(f"生成文件为空或超过 {limit // (1024 * 1024)} MiB")
        byte_size, digest = await asyncio.to_thread(_hash_and_stat_file, file_path)
    return await _stage_generated_artifact_core(
        sessions,
        run_id,
        owner_id,
        lease_token,
        filename,
        byte_size=byte_size,
        digest=digest,
        source_file_path=file_path,
        unlink_source=False,
        publish_ready=publish_ready,
        replace_pending=replace_pending,
        visibility=visibility,
        source_path=source_path,
        action_id=action_id,
        checkpoint_id=checkpoint_id,
        expected_lease_epoch=expected_lease_epoch,
        max_single_bytes=max_single_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
        settings=active,
        redis_enabled=redis_enabled,
    )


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
            producer_name = (agent_names.get(owner_run.agent_id) if owner_run.agent_id is not None else (owner_run.display_name or "临时子代理")) or (
                owner_run.display_name or "子代理"
            )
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


async def save_deliverable_text(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
    filename: str,
    text: str,
    media_type: str = "text/markdown",
    settings: ArtifactStorageSettings | None = None,
    publish_limits: ArtifactPublishLimits | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
) -> dict[str, Any]:
    """将超长子代理输出幂等持久化为 READY 态正式交付物，执行用户配额与实时租户/能力 ArtifactPublishLimits 校验。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    limit = generated_max_bytes(active)
    data = text.encode("utf-8")
    if not data or len(data) > limit:
        raise ArtifactValidationError(f"交付文本为空或超过 {limit // (1024 * 1024)} MiB")
    publication_key = "delivery-" + hashlib.sha256(f"{run_id}:{filename}".encode("utf-8")).hexdigest()
    digest = hashlib.sha256(data).hexdigest()
    pre_now = shanghai_now(naive=True)
    existing = await db.scalar(
        select(Artifact)
        .where(
            Artifact.run_id == run_id,
            Artifact.owner_id == owner_id,
            Artifact.publication_key == publication_key,
            Artifact.state == ArtifactState.READY,
            Artifact.status == 1,
            Artifact.is_deleted == 0,
            or_(Artifact.expires_at.is_(None), Artifact.expires_at > pre_now),
        )
        .execution_options(populate_existing=True)
    )
    if existing is not None:
        return {
            "artifact_id": existing.id,
            "filename": existing.filename,
            "media_type": existing.media_type,
            "byte_size": int(existing.byte_size or 0),
            "visibility": existing.visibility or ArtifactVisibility.DELIVERABLE.value,
        }
    run_obj = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == run_id)
        .execution_options(populate_existing=True)
    )
    pre_limits = await _resolve_live_artifact_publish_limits_in_tx(
        db,
        run_obj,
        artifact_settings=active,
        publish_limits=publish_limits,
        max_single_bytes=max_single_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
    )
    if len(data) > pre_limits.max_single_bytes:
        raise ArtifactQuotaExceededError(f"交付文件超过能力单文件大小配额上限（{pre_limits.max_single_bytes} B）")
    key = uuid4().hex
    reused_artifact: Artifact | None = None
    artifact: Artifact | None = None
    try:
        # 严格先于 pg_advisory_xact_lock 执行 S3 上传，配额或并发失败时清理孤儿对象
        await write_bytes_blob(key, data, settings=active)
        async with db.begin_nested():
            # 统一无环锁序：AgentRun -> artifact_quota:<owner_id> -> Artifact
            locked_run = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == run_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            await _lock_owner_quota(db, owner_id)
            now = shanghai_now(naive=True)
            current_existing = await db.scalar(
                select(Artifact)
                .where(Artifact.run_id == run_id, Artifact.publication_key == publication_key)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if _is_valid_ready_artifact(current_existing, owner_id=owner_id, now=now):
                reused_artifact = current_existing
            else:
                if current_existing is not None:
                    current_existing.state = ArtifactState.DELETED
                    current_existing.is_deleted = 1
                    current_existing.publication_key = None
                    await db.flush()
                live_limits = await _resolve_live_artifact_publish_limits_in_tx(
                    db,
                    locked_run,
                    artifact_settings=active,
                    publish_limits=pre_limits,
                    max_single_bytes=max_single_bytes,
                    max_total_bytes=max_total_bytes,
                    max_file_count=max_file_count,
                )
                await enforce_owner_quota(
                    db,
                    owner_id,
                    add_count=1,
                    add_bytes=len(data),
                    settings=active,
                    acquire_lock=False,
                )
                await _enforce_run_deliverable_limits_in_tx(
                    db,
                    run_id=run_id,
                    owner_id=owner_id,
                    single_file_bytes=len(data),
                    add_count=1,
                    add_bytes=len(data),
                    max_single_bytes=live_limits.max_single_bytes,
                    max_total_bytes=live_limits.max_total_bytes,
                    max_file_count=live_limits.max_file_count,
                )
                artifact = Artifact(
                    id=str(uuid4()),
                    tenant_id=int(locked_run.tenant_id) if locked_run is not None and locked_run.tenant_id is not None else 1,
                    owner_id=owner_id,
                    run_id=run_id,
                    publication_key=publication_key,
                    filename=filename,
                    media_type=media_type,
                    byte_size=len(data),
                    sha256=digest,
                    storage_key=key,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    state=ArtifactState.READY,
                    expires_at=now + timedelta(days=max(1, active.retention_days)),
                    is_deleted=0,
                    status=1,
                )
                db.add(artifact)
                await db.flush()
    except IntegrityError:
        await _cleanup_uncommitted_blob(key, settings=active)
        race_now = shanghai_now(naive=True)
        raced = await db.scalar(
            select(Artifact)
            .where(
                Artifact.run_id == run_id,
                Artifact.owner_id == owner_id,
                Artifact.publication_key == publication_key,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > race_now),
            )
            .execution_options(populate_existing=True)
        )
        if raced is not None:
            return {
                "artifact_id": raced.id,
                "filename": raced.filename,
                "media_type": raced.media_type,
                "byte_size": int(raced.byte_size or 0),
                "visibility": raced.visibility or ArtifactVisibility.DELIVERABLE.value,
            }
        raise
    except BaseException:
        await _cleanup_uncommitted_blob(key, settings=active)
        raise

    if reused_artifact is not None:
        await _cleanup_uncommitted_blob(key, settings=active)
        return {
            "artifact_id": reused_artifact.id,
            "filename": reused_artifact.filename,
            "media_type": reused_artifact.media_type,
            "byte_size": int(reused_artifact.byte_size or 0),
            "visibility": reused_artifact.visibility or ArtifactVisibility.DELIVERABLE.value,
        }
    assert artifact is not None
    return {
        "artifact_id": artifact.id,
        "filename": artifact.filename,
        "media_type": artifact.media_type,
        "byte_size": int(artifact.byte_size or 0),
        "visibility": artifact.visibility or ArtifactVisibility.DELIVERABLE.value,
    }


async def save_inbox_overflow_artifact(
    db: AsyncSession,
    *,
    event_id: str,
    owner_id: int,
    text: str,
    run_id: str | None = None,
    existing_artifact_id: str | None = None,
    filename: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    """将超大单条收件箱事件完整载荷幂等落盘为不可变只读产物，供主运行按需检索全文。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    pre_now = shanghai_now(naive=True)
    if existing_artifact_id:
        found = await db.scalar(
            select(Artifact)
            .where(
                Artifact.id == existing_artifact_id,
                Artifact.owner_id == owner_id,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > pre_now),
            )
            .execution_options(populate_existing=True)
        )
        if found is not None:
            return {
                "artifact_id": found.id,
                "filename": found.filename,
                "media_type": found.media_type,
                "byte_size": int(found.byte_size or 0),
                "visibility": found.visibility or ArtifactVisibility.INTERNAL.value,
            }
    clean_name = (filename or f"inbox-event-{event_id[:12]}.md").strip()[:255]
    publication_key = "inbox-overflow-" + hashlib.sha256(str(event_id).encode("utf-8")).hexdigest()[:48]
    if run_id is not None:
        by_pub = await db.scalar(
            select(Artifact)
            .where(
                Artifact.run_id == run_id,
                Artifact.owner_id == owner_id,
                Artifact.publication_key == publication_key,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > pre_now),
            )
            .execution_options(populate_existing=True)
        )
        if by_pub is not None:
            return {
                "artifact_id": by_pub.id,
                "filename": by_pub.filename,
                "media_type": by_pub.media_type,
                "byte_size": int(by_pub.byte_size or 0),
                "visibility": by_pub.visibility or ArtifactVisibility.INTERNAL.value,
            }
    limit = generated_max_bytes(active)
    data = text.encode("utf-8")
    if not data or len(data) > limit:
        raise ArtifactValidationError(f"收件箱事件转存文本为空或超过 {limit // (1024 * 1024)} MiB")
    digest = hashlib.sha256(data).hexdigest()
    key = uuid4().hex
    reused_artifact: Artifact | None = None
    artifact: Artifact | None = None
    try:
        # 严格先于 pg_advisory_xact_lock 执行 S3 上传，配额或并发失败时清理孤儿对象
        await write_bytes_blob(key, data, settings=active)
        async with db.begin_nested():
            # 统一无环锁序：AgentRun(若存在) -> artifact_quota:<owner_id> -> Artifact
            locked_run = (
                await db.scalar(
                    select(AgentRun)
                    .where(AgentRun.id == run_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                if run_id is not None
                else None
            )
            await _lock_owner_quota(db, owner_id)
            now = shanghai_now(naive=True)

            if existing_artifact_id:
                locked_existing = await db.scalar(
                    select(Artifact)
                    .where(Artifact.id == existing_artifact_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                if _is_valid_ready_artifact(locked_existing, owner_id=owner_id, now=now):
                    reused_artifact = locked_existing

            locked_by_pub: Artifact | None = None
            if reused_artifact is None and run_id is not None:
                locked_by_pub = await db.scalar(
                    select(Artifact)
                    .where(Artifact.run_id == run_id, Artifact.publication_key == publication_key)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                if _is_valid_ready_artifact(locked_by_pub, owner_id=owner_id, now=now):
                    reused_artifact = locked_by_pub

            if reused_artifact is None:
                # 历史同 publication_key 产物已过期、禁用或软删时，先释放唯一键槽位，再写入新的有效 READY 产物
                if locked_by_pub is not None:
                    locked_by_pub.state = ArtifactState.DELETED
                    locked_by_pub.is_deleted = 1
                    locked_by_pub.publication_key = None
                    await db.flush()

                scope = get_tenant_scope()
                effective_tenant_id = (
                    int(locked_run.tenant_id)
                    if locked_run is not None and locked_run.tenant_id is not None
                    else (
                        int(scope.tenant_id)
                        if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None
                        else 1
                    )
                )
                live_limits = await _resolve_live_artifact_publish_limits_in_tx(
                    db,
                    locked_run,
                    artifact_settings=active,
                    tenant_id=effective_tenant_id,
                )
                if len(data) > live_limits.max_single_bytes:
                    raise ArtifactQuotaExceededError(
                        f"收件箱溢出产物超过单文件大小配额上限（{live_limits.max_single_bytes} B）"
                    )
                await enforce_owner_quota(
                    db,
                    owner_id,
                    add_count=1,
                    add_bytes=len(data),
                    settings=active,
                    max_files_override=live_limits.max_file_count,
                    max_bytes_override=live_limits.max_total_bytes,
                    acquire_lock=False,
                )
                artifact = Artifact(
                    id=str(uuid4()),
                    tenant_id=effective_tenant_id,
                    owner_id=owner_id,
                    run_id=run_id,
                    publication_key=publication_key,
                    filename=clean_name,
                    media_type="text/markdown",
                    byte_size=len(data),
                    sha256=digest,
                    storage_key=key,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.INTERNAL.value,
                    state=ArtifactState.READY,
                    expires_at=now + timedelta(days=max(1, active.retention_days)),
                    is_deleted=0,
                    status=1,
                )
                db.add(artifact)
                await db.flush()
    except IntegrityError:
        await _cleanup_uncommitted_blob(key, settings=active)
        if run_id is not None:
            race_now = shanghai_now(naive=True)
            raced = await db.scalar(
                select(Artifact)
                .where(
                    Artifact.run_id == run_id,
                    Artifact.owner_id == owner_id,
                    Artifact.publication_key == publication_key,
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > race_now),
                )
                .execution_options(populate_existing=True)
            )
            if raced is not None:
                return {
                    "artifact_id": raced.id,
                    "filename": raced.filename,
                    "media_type": raced.media_type,
                    "byte_size": int(raced.byte_size or 0),
                    "visibility": raced.visibility or ArtifactVisibility.INTERNAL.value,
                }
        raise
    except BaseException:
        await _cleanup_uncommitted_blob(key, settings=active)
        raise

    if reused_artifact is not None:
        await _cleanup_uncommitted_blob(key, settings=active)
        return {
            "artifact_id": reused_artifact.id,
            "filename": reused_artifact.filename,
            "media_type": reused_artifact.media_type,
            "byte_size": int(reused_artifact.byte_size or 0),
            "visibility": reused_artifact.visibility or ArtifactVisibility.INTERNAL.value,
        }
    assert artifact is not None
    return {
        "artifact_id": artifact.id,
        "filename": artifact.filename,
        "media_type": artifact.media_type,
        "byte_size": int(artifact.byte_size or 0),
        "visibility": artifact.visibility or ArtifactVisibility.INTERNAL.value,
    }


# ── Run 完成原子晋升钩子（彻底解除 runs/lifecycle -> Artifact 侵入） ──


async def promote_pending_run_artifacts(
    db: AsyncSession,
    run: AgentRun,
    completed_at: datetime,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    publish_limits: ArtifactPublishLimits | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
) -> None:
    # 统一无环锁序：complete_run 已先持 AgentRun(run.id) 行锁，此处再持 artifact_quota:<owner_id> 咨询锁 -> Artifact 行锁
    await _lock_owner_quota(db, run.owner_id)
    pending = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id == run.id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.PENDING,
                    Artifact.is_deleted == 0,
                )
                .order_by(Artifact.create_time, Artifact.id)
                .with_for_update()
                .execution_options(populate_existing=True),
            )
        ).all()
    )
    if not pending:
        return
    active_settings = artifact_settings or ArtifactStorageSettings()
    retention_days = active_settings.retention_days
    if retention_days < 1:
        raise ValueError("文件保留天数必须大于零")

    now = shanghai_now(naive=True)
    ready_rows = list(
        (
            await db.execute(
                select(
                    Artifact.filename,
                    Artifact.source_path,
                    Artifact.sha256,
                    Artifact.byte_size,
                    Artifact.visibility,
                    Artifact.status,
                    Artifact.expires_at,
                ).where(
                    Artifact.run_id == run.id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.READY,
                    Artifact.is_deleted == 0,
                )
            )
        ).all()
    )
    ready_filenames: set[str] = set()
    ready_source_paths: set[str] = set()
    ready_source_digests: set[tuple[str, str]] = set()
    live_deliverable_count = 0
    live_deliverable_bytes = 0
    for row in ready_rows:
        if row.filename:
            ready_filenames.add(str(row.filename))
        if row.source_path:
            sp = str(row.source_path)
            ready_source_paths.add(sp)
            if row.sha256:
                ready_source_digests.add((sp, str(row.sha256)))
        if (
            row.visibility == ArtifactVisibility.DELIVERABLE.value
            and int(row.status or 0) == 1
            and (row.expires_at is None or row.expires_at > now)
        ):
            live_deliverable_count += 1
            live_deliverable_bytes += int(row.byte_size or 0)

    effective_limits = await _resolve_live_artifact_publish_limits_in_tx(
        db,
        run,
        artifact_settings=active_settings,
        publish_limits=publish_limits,
        max_single_bytes=max_single_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
    )

    winning_auto_prefix = f"auto:{run.checkpoint_id[:36]}:" if run.checkpoint_id else None
    canonical_pending: list[Artifact] = []
    canonical_auto_by_source: dict[str, int] = {}
    legacy_pending: list[Artifact] = []
    superseded: list[Artifact] = []

    for artifact in pending:
        pub_key = str(artifact.publication_key or "")
        src_path = str(artifact.source_path) if artifact.source_path else None
        if pub_key.startswith("auto:"):
            if winning_auto_prefix is not None and not pub_key.startswith(winning_auto_prefix):
                superseded.append(artifact)
            elif src_path is not None and (
                (src_path, str(artifact.sha256 or "")) in ready_source_digests or src_path in ready_source_paths
            ):
                # 并发显式 present_files 已就同一 source_path 发布 READY：去重跳过自动扫描副本
                superseded.append(artifact)
            elif src_path is None and artifact.filename and str(artifact.filename) in ready_filenames:
                superseded.append(artifact)
            else:
                if src_path is not None and src_path in canonical_auto_by_source:
                    prev_idx = canonical_auto_by_source[src_path]
                    superseded.append(canonical_pending[prev_idx])
                    canonical_pending[prev_idx] = artifact
                else:
                    if src_path is not None:
                        canonical_auto_by_source[src_path] = len(canonical_pending)
                    canonical_pending.append(artifact)
        elif pub_key.startswith("model-file-"):
            legacy_pending.append(artifact)
        else:
            if src_path is not None and (src_path, str(artifact.sha256 or "")) in ready_source_digests:
                superseded.append(artifact)
            else:
                canonical_pending.append(artifact)

    covered_filenames = set(ready_filenames) | {str(a.filename) for a in canonical_pending if a.filename}
    candidates: list[Artifact] = list(canonical_pending)

    # 跨版本兼容排空：旧格式 model-file-* PENDING 若已被规范 auto:/explicit: 或既有 READY 同名交付物覆盖，一律作废不重复晋升；
    # 若无规范副本则按文件名去重保留最新一条晋升，绝不无差别晋升双份 READY 交付物。
    legacy_by_name: dict[str, list[Artifact]] = {}
    for artifact in legacy_pending:
        fname = str(artifact.filename or "")
        if fname and fname in covered_filenames:
            superseded.append(artifact)
        else:
            legacy_by_name.setdefault(fname, []).append(artifact)
    for group in legacy_by_name.values():
        superseded.extend(group[:-1])
        candidates.append(group[-1])

    # 终态晋升前在配额锁下按实时 ArtifactPublishLimits 与用户存储上限终审，防止暂存后租户收紧配额或并发 present_files 造成 READY 越限
    owner_live_count, owner_live_bytes = await _active_owner_usage(
        db,
        run.owner_id,
        exclude_artifact_ids=[item.id for item in pending],
    )
    to_promote: list[Artifact] = []
    for artifact in candidates:
        size_val = int(artifact.byte_size or 0)
        over_owner_count = owner_live_count + 1 > active_settings.owner_max_files
        over_owner_bytes = owner_live_bytes + size_val > active_settings.owner_max_bytes
        if over_owner_count or over_owner_bytes:
            logger.warning(
                "终态交付物晋升触发用户存储配额上限，跳过晋升 run_id={} artifact_id={} filename={} bytes={}",
                run.id,
                artifact.id,
                artifact.filename,
                size_val,
            )
            superseded.append(artifact)
            continue
        if artifact.visibility == ArtifactVisibility.DELIVERABLE.value:
            over_single = size_val > effective_limits.max_single_bytes
            over_count = (
                effective_limits.max_file_count is not None
                and live_deliverable_count + 1 > effective_limits.max_file_count
            )
            over_total = (
                effective_limits.max_total_bytes is not None
                and live_deliverable_bytes + size_val > effective_limits.max_total_bytes
            )
            if over_single or over_count or over_total:
                logger.warning(
                    "终态交付物晋升触发实时配额上限，跳过晋升 run_id={} artifact_id={} filename={} bytes={}",
                    run.id,
                    artifact.id,
                    artifact.filename,
                    size_val,
                )
                superseded.append(artifact)
                continue
            live_deliverable_count += 1
            live_deliverable_bytes += size_val
        owner_live_count += 1
        owner_live_bytes += size_val
        to_promote.append(artifact)

    for stale in superseded:
        stale.state = ArtifactState.DELETED
        stale.is_deleted = 1

    if not to_promote:
        await db.flush()
        return

    expires_at = completed_at + timedelta(days=retention_days)
    start_seq = await get_run_event_sink().allocate_event_sequences(db, run.id, len(to_promote))
    for offset, artifact in enumerate(to_promote):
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
    """交付物领域钩子在 composition 层通过 register_run_completion_hook 单向装配，本入口保留幂等契约。"""
    return None


# ── 项目与空间共用文件版本演进、有效字节预算与跨域持久引用保留策略（Stage 3D 单一真相源） ──


@dataclass(frozen=True, slots=True)
class FileVersionEntry:
    """项目文件或空间文件的不可变版本链快照条目（纯领域输入）。"""

    id: str
    artifact_id: str
    filename: str
    version_no: int
    is_latest: bool
    byte_size: int
    removed: bool = False


@dataclass(frozen=True, slots=True)
class FileVersionArchivePlan:
    """同名文件归档/绑定纯计算决策（保证单调版本号、唯一 is_latest 与幂等去重）。"""

    action: Literal["noop", "promote_existing", "restore_existing", "insert_new"]
    target_id: str | None
    demote_ids: tuple[str, ...]
    next_version_no: int


def plan_file_version_archive(
    existing_entries: Sequence[FileVersionEntry],
    *,
    artifact_id: str,
    filename: str,
    reuse_removed_row: bool = True,
) -> FileVersionArchivePlan:
    """纯函数：计算归档指定 artifact_id/filename 时的版本演进计划。"""
    same_artifact = [entry for entry in existing_entries if entry.artifact_id == artifact_id]
    active_same_artifact = next((entry for entry in same_artifact if not entry.removed), None)
    if active_same_artifact is not None:
        if active_same_artifact.is_latest:
            return FileVersionArchivePlan(
                action="noop",
                target_id=active_same_artifact.id,
                demote_ids=(),
                next_version_no=active_same_artifact.version_no,
            )
        same_name_rows = [entry for entry in existing_entries if entry.filename == active_same_artifact.filename]
        max_ver = max((entry.version_no for entry in same_name_rows), default=0)
        demote = tuple(
            entry.id
            for entry in same_name_rows
            if entry.is_latest and not entry.removed and entry.id != active_same_artifact.id
        )
        return FileVersionArchivePlan(
            action="promote_existing",
            target_id=active_same_artifact.id,
            demote_ids=demote,
            next_version_no=max_ver + 1,
        )

    removed_same_artifact = next((entry for entry in same_artifact if entry.removed), None) if reuse_removed_row else None
    same_name_rows = [entry for entry in existing_entries if entry.filename == filename]
    max_ver = max((entry.version_no for entry in same_name_rows), default=0)
    demote = tuple(entry.id for entry in same_name_rows if entry.is_latest and not entry.removed)
    if removed_same_artifact is not None:
        return FileVersionArchivePlan(
            action="restore_existing",
            target_id=removed_same_artifact.id,
            demote_ids=demote,
            next_version_no=max_ver + 1,
        )
    return FileVersionArchivePlan(
        action="insert_new",
        target_id=None,
        demote_ids=demote,
        next_version_no=max_ver + 1,
    )


def plan_file_version_remove(
    existing_entries: Sequence[FileVersionEntry],
    *,
    target_id: str,
) -> str | None:
    """纯函数：移除目标版本后，若其为当前最新版本则选出应回退为 is_latest 的上一有效版本 ID。"""
    target = next((entry for entry in existing_entries if entry.id == target_id and not entry.removed), None)
    if target is None or not target.is_latest:
        return None
    candidates = [
        entry
        for entry in existing_entries
        if entry.filename == target.filename and entry.id != target.id and not entry.removed
    ]
    if not candidates:
        return None
    candidates.sort(key=lambda entry: (entry.version_no, entry.id), reverse=True)
    return candidates[0].id


def compute_effective_latest_bytes(
    active_latest_by_filename: Mapping[str, int],
    incoming_by_filename: Mapping[str, int],
) -> int:
    """纯函数：计算同名覆盖/归档/挂载后的有效最新版本总字节预算。"""
    merged: dict[str, int] = {name: max(0, int(size)) for name, size in active_latest_by_filename.items()}
    for name, size in incoming_by_filename.items():
        merged[name] = max(0, int(size))
    return sum(merged.values())


ArtifactRetentionReferenceProvider = Callable[[AsyncSession, Sequence[str]], Awaitable[set[str]]]
_ARTIFACT_RETENTION_PROVIDERS: PluginRegistry[str, ArtifactRetentionReferenceProvider] = PluginRegistry(
    "artifacts.store.retention_providers"
)


def register_artifact_retention_provider(name: str, provider: ArtifactRetentionReferenceProvider) -> None:
    """注册跨域持久引用提供方（如 projects / spaces），用于引用计数保留期释放判定。"""
    _ARTIFACT_RETENTION_PROVIDERS.register(name, provider)


def unregister_artifact_retention_provider(name: str) -> None:
    _ARTIFACT_RETENTION_PROVIDERS.unregister(name)


async def find_retained_artifact_ids(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    """查询全部已注册跨域持久引用提供方，返回仍被任一项目或空间引用的 Artifact ID 并集。"""
    ordered = sorted({aid for aid in artifact_ids if isinstance(aid, str) and aid})
    if not ordered or not _ARTIFACT_RETENTION_PROVIDERS:
        return set()
    retained: set[str] = set()
    for provider in _ARTIFACT_RETENTION_PROVIDERS.values():
        found = await provider(db, ordered)
        if found:
            retained.update(found)
    return retained


async def pin_artifacts_retention(
    db: AsyncSession,
    owner_id: int,
    artifact_ids: Sequence[str],
) -> list[Artifact]:
    """校验归属与有效性后，按排序后的 Artifact ID 顺序加锁并将指定产物设为永久保留（expires_at=None）。"""
    ordered = list(dict.fromkeys(aid for aid in artifact_ids if aid))
    if not ordered:
        return []
    sorted_ids = sorted(ordered)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.id.in_(sorted_ids),
                    Artifact.owner_id == owner_id,
                )
                .order_by(Artifact.id.asc())
                .with_for_update()
            )
        ).all()
    )
    allowed_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        rows,
        check_run=True,
        check_validity=True,
    )
    by_id = {item.id: item for item in rows if item.id in allowed_ids}
    if len(by_id) != len(ordered):
        raise ArtifactNotFoundError("文件不存在")
    pinned = [by_id[aid] for aid in ordered]
    to_pin_ids = sorted(item.id for item in pinned if item.expires_at is not None)
    if to_pin_ids:
        await db.execute(
            update(Artifact)
            .where(
                Artifact.id.in_(to_pin_ids),
                Artifact.owner_id == owner_id,
            )
            .values(expires_at=None)
            .execution_options(synchronize_session=False)
        )
        for item in pinned:
            if item.expires_at is not None:
                set_committed_value(item, "expires_at", None)
    return pinned


async def pin_artifacts_retention_by_ids(
    db: AsyncSession,
    artifact_ids: Sequence[str],
) -> set[str]:
    """供跨成员协作空间在归档 READY 产物时按排序 ID 锁定并置为永久保留（expires_at=None），返回实际固定的 ID 集合。"""
    sorted_ids = sorted({aid for aid in artifact_ids if isinstance(aid, str) and aid})
    if not sorted_ids:
        return set()
    now = shanghai_now(naive=True)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.id.in_(sorted_ids),
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.id.asc())
                .with_for_update()
            )
        ).all()
    )
    to_pin = sorted(item.id for item in rows if item.expires_at is not None)
    if to_pin:
        await db.execute(
            update(Artifact)
            .where(Artifact.id.in_(to_pin))
            .values(expires_at=None)
            .execution_options(synchronize_session=False)
        )
        for item in rows:
            if item.expires_at is not None:
                set_committed_value(item, "expires_at", None)
    return {item.id for item in rows}


async def release_artifacts_retention(
    db: AsyncSession,
    owner_id: int | None,
    artifact_ids: Sequence[str],
    *,
    still_retained_ids: AbstractSet[str] = frozenset(),
    settings: ArtifactStorageSettings | None = None,
) -> None:
    """在跨项目与协作空间全部持久引用均释放后，按排序 Artifact ID 顺序加锁并安全恢复标准过期时间。"""
    candidate_ids = sorted(
        {aid for aid in artifact_ids if isinstance(aid, str) and aid and aid not in still_retained_ids}
    )
    if not candidate_ids:
        return
    # 先按排序 Artifact ID 加行级锁，再复核跨域持久引用计数，确保与并发 pin_artifacts_retention* 严格可线性化且不破坏全局锁序
    lock_conds: list[Any] = [
        Artifact.id.in_(candidate_ids),
        Artifact.is_deleted == 0,
        Artifact.state == ArtifactState.READY,
        Artifact.expires_at.is_(None),
    ]
    if owner_id is not None:
        lock_conds.append(Artifact.owner_id == owner_id)
    locked_rows = list(
        (await db.scalars(select(Artifact).where(*lock_conds).order_by(Artifact.id.asc()).with_for_update())).all()
    )
    if not locked_rows:
        return
    locked_ids = [row.id for row in locked_rows]
    provider_retained = await find_retained_artifact_ids(db, locked_ids)
    target_ids = [aid for aid in locked_ids if aid not in provider_retained]
    if not target_ids:
        return
    active = settings if settings is not None else ArtifactStorageSettings()
    restored_expires_at = shanghai_now(naive=True) + timedelta(days=max(1, active.retention_days))
    await db.execute(
        update(Artifact)
        .where(Artifact.id.in_(target_ids))
        .values(expires_at=restored_expires_at)
        .execution_options(synchronize_session="fetch")
    )
    await db.flush()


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


async def prune_artifacts(
    sessions: async_sessionmaker[AsyncSession],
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
        with system_cross_tenant_scope("artifact_gc"):
            now = shanghai_now(naive=True)
            active_run_ids_subquery = select(AgentRun.id).where(AgentRun.state.not_in(TERMINAL_STATES))
            expired_targets: list[tuple[str, str, str]] = []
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
                                        & or_(
                                            Artifact.source == ArtifactOrigin.UPLOAD,
                                            Artifact.run_id.is_(None),
                                            Artifact.run_id.not_in(active_run_ids_subquery),
                                        )
                                    ),
                                ),
                            )
                            .order_by(Artifact.expires_at, Artifact.id)
                            .limit(limit),
                        )
                    ).all()
                )
                for item in expired:
                    expired_targets.append((item.storage_key, str(item.state), str(item.source)))
                    item.state = ArtifactState.DELETED
                    item.is_deleted = 1
            for storage_key, prev_state, source in expired_targets:
                if prev_state == ArtifactState.PENDING and source == ArtifactOrigin.UPLOAD:
                    await delete_blob(storage_key, namespace=STAGING_BLOB_NAMESPACE, settings=settings)
                    await delete_blob(storage_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)
                else:
                    await delete_blob(storage_key, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)

            orphaned = 0
            before = shanghai_now() - timedelta(seconds=ORPHAN_GRACE_SECONDS)

            # 1. 主命名空间 artifacts S3 孤儿扫描（回收未提交正式对象；跨全租户核验引用，严禁误删其他租户对象）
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
                        await delete_blob(key, namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)
                        orphaned += 1
                        if orphaned >= limit:
                            return len(expired), orphaned

            # 2. 暂存命名空间 staging S3 孤儿扫描（回收过期暂存与提交后残留的 staging 对象，保留在途 PENDING 上传）
            async for old_keys in old_blob_batches(before=before, batch_size=limit, namespace=STAGING_BLOB_NAMESPACE, settings=settings):
                async with sessions() as db:
                    referenced_staging = (
                        set(
                            (
                                await db.scalars(
                                    select(Artifact.storage_key).where(
                                        Artifact.storage_key.in_(old_keys),
                                        Artifact.state == ArtifactState.PENDING,
                                        Artifact.source == ArtifactOrigin.UPLOAD,
                                    )
                                )
                            ).all()
                        )
                        if old_keys
                        else set()
                    )
                for key in old_keys:
                    if key not in referenced_staging:
                        await delete_blob(key, namespace=STAGING_BLOB_NAMESPACE, settings=settings)
                        orphaned += 1
                        if orphaned >= limit:
                            return len(expired), orphaned

            # 3. 扩展命名空间（如 sandbox_snapshots）S3 孤儿扫描
            for ns, provider in iter_blob_gc_providers():
                async for old_keys in old_blob_batches(before=before, batch_size=limit, namespace=ns, settings=settings):
                    async with sessions() as db:
                        referenced = await provider(db, old_keys) if old_keys else set()
                    for key in old_keys:
                        if key not in referenced:
                            await delete_blob(key, namespace=ns, settings=settings)
                            orphaned += 1
                            if orphaned >= limit:
                                return len(expired), orphaned

            return len(expired), orphaned
    finally:
        await _release_prune_lock(lock_token)
