import hashlib
import os
import re
import time
from collections.abc import Sequence, Set as AbstractSet
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timedelta
from loguru import logger
from pathlib import Path
from sqlalchemy import and_, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from uuid import uuid4

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.run import RunState
from app.core.enums.tool import SandboxBackendMode, SandboxLeaseState
from app.core.settings import AppSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunArtifactRead
from app.models.session import AgentSession
from app.models.tool import SandboxLease
from app.models.workspace import WorkspaceDispatch
from app.services.artifacts.attachment_text import GENERATED_CONTEXT_MEDIA_TYPES
from app.services.artifacts.private_blob_store import delete_blob, read_blob, store_blob, using_s3
from app.services.artifacts.store import artifact_read_max_bytes, artifact_root, can_access_result_source, storage_path
from app.services.skills.package_runtime import load_run_skill_package_bytes
from app.services.tools.sandbox.bwrap import LocalBwrapProvider
from app.services.tools.sandbox.opensandbox import OpenSandboxProvider
from app.services.tools.sandbox.provider import MAX_WORKSPACE_BYTES, SandboxInstance, SandboxProvider
from app.services.workspace.handoff import (
    WorkspaceHandoffUnavailable,
    can_read_workspace_sources,
    workspace_predecessors,
    workspace_run_visible,
)


LEASE_RENEW_THROTTLE_SECONDS = 60.0


def resolve_default_sandbox_provider(settings: AppSettings) -> SandboxProvider:
    mode = (settings.code_sandbox.backend or SandboxBackendMode.AUTO).strip().lower()
    if mode == SandboxBackendMode.OPENSANDBOX or (mode == SandboxBackendMode.AUTO and bool(settings.code_sandbox.service_url.strip())):
        return OpenSandboxProvider(settings.code_sandbox, redis_enabled=settings.run.redis_enabled)
    return LocalBwrapProvider(settings.code_sandbox)


def _safe_scope_token(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_:.-]", "_", raw).strip("._-")
    return (cleaned or "default")[:120]


@dataclass(slots=True)
class SandboxScope:
    scope_key: str
    owner_id: int
    session_id: str | None
    workspace_thread_id: str | None
    persistent: bool


def safe_input_filename(raw_name: str, used: set[str]) -> str:
    candidate = Path(raw_name).name.replace("\x00", "").strip().lstrip(".")
    if not candidate or candidate in {".", ".."}:
        candidate = "input_file"
    if candidate not in used:
        used.add(candidate)
        return candidate
    stem = Path(candidate).stem or "file"
    suffix = Path(candidate).suffix
    index = 2
    while True:
        numbered = f"{stem}_{index}{suffix}"
        if numbered not in used:
            used.add(numbered)
            return numbered
        index += 1


async def session_file_run_scope(db: AsyncSession, run: AgentRun):
    if not await can_read_workspace_sources(db, run):
        raise WorkspaceHandoffUnavailable("交付资料的访问权限已变化")
    source_ids = set(run.workspace_source_ids or ())
    source_ids.update(item.id for item in await workspace_predecessors(db, run))
    if run.session_id is not None:
        return or_(AgentRun.session_id == run.session_id, AgentRun.id.in_(source_ids))
    thread_id = await db.scalar(select(WorkspaceDispatch.thread_id).where(WorkspaceDispatch.fallback_run_id == run.id))
    if thread_id is not None:
        return or_(
            AgentRun.id.in_(source_ids),
            AgentRun.id.in_(select(WorkspaceDispatch.fallback_run_id).where(WorkspaceDispatch.thread_id == thread_id)),
        )
    return or_(AgentRun.id == run.id, AgentRun.id.in_(source_ids))


async def find_readable_session_file(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    artifact_id: str,
    *,
    media_types: AbstractSet[str] | None = GENERATED_CONTEXT_MEDIA_TYPES,
    max_bytes: int | None = None,
) -> Artifact | None:
    scope = await session_file_run_scope(db, run)
    now = shanghai_now(naive=True)
    common = [
        Artifact.id == artifact_id,
        Artifact.owner_id == owner_id,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.byte_size <= (artifact_read_max_bytes() if max_bytes is None else max_bytes),
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if media_types is not None:
        common.append(Artifact.media_type.in_(media_types))
    generated = await db.scalar(
        select(Artifact)
        .join(AgentRun, Artifact.run_id == AgentRun.id)
        .where(
            *common,
            scope,
            Artifact.source == ArtifactOrigin.GENERATED,
            AgentRun.owner_id == owner_id,
            or_(
                and_(AgentRun.state == RunState.COMPLETED, Artifact.state == ArtifactState.READY),
                and_(AgentRun.id == run.id, Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING))),
            ),
        )
    )
    if generated is not None:
        owner_run = await db.get(AgentRun, generated.run_id)
        if owner_run is None or not await workspace_run_visible(db, owner_run):
            return None
        if generated.tool_result is not None and not await can_access_result_source(db, generated.run_id, run.owner_id, generated.tool_result):
            return None
        return generated
    uploaded = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                *common,
                scope,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                AgentRun.owner_id == owner_id,
            )
            .limit(1)
        )
    ).first()
    if uploaded is None:
        return None
    upload_item, owner_run = uploaded
    if not await workspace_run_visible(db, owner_run):
        return None
    return upload_item


@dataclass(slots=True)
class ManagedSandboxHandle:
    lease_id: int
    scope: SandboxScope
    instance: SandboxInstance
    synced_inputs: dict[str, dict[str, str | int]]
    mounted_inputs: list[dict[str, str | int]] = field(default_factory=list)
    last_renewed_at: float = 0.0


async def resolve_sandbox_scope(db: AsyncSession, run: AgentRun) -> SandboxScope:
    if run.session_id:
        return SandboxScope(
            scope_key=_safe_scope_token(f"u{run.owner_id}:session:{run.session_id}"),
            owner_id=run.owner_id,
            session_id=run.session_id,
            workspace_thread_id=None,
            persistent=True,
        )
    thread_id = await db.scalar(select(WorkspaceDispatch.thread_id).where(WorkspaceDispatch.fallback_run_id == run.id))
    if thread_id:
        return SandboxScope(
            scope_key=_safe_scope_token(f"u{run.owner_id}:workspace:{thread_id}"),
            owner_id=run.owner_id,
            session_id=None,
            workspace_thread_id=thread_id,
            persistent=True,
        )
    return SandboxScope(
        scope_key=_safe_scope_token(f"u{run.owner_id}:run:{run.id}"),
        owner_id=run.owner_id,
        session_id=None,
        workspace_thread_id=None,
        persistent=False,
    )


class SandboxSessionManager:
    def __init__(self, *, provider: SandboxProvider | None = None, settings: AppSettings | None = None) -> None:
        self._settings = settings if settings is not None else AppSettings()
        self._provider = provider if provider is not None else resolve_default_sandbox_provider(self._settings)
        self._ephemeral_instances: dict[str, SandboxInstance] = {}
        self._active_instances: dict[str, SandboxInstance] = {}
        self._run_handles: dict[str, ManagedSandboxHandle] = {}

    @property
    def provider(self) -> SandboxProvider:
        return self._provider

    async def acquire_for_run(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        extra_input_ids: Sequence[str] = (),
        hydrate: bool = True,
    ) -> ManagedSandboxHandle:
        active_settings = settings if settings is not None else self._settings
        ttl_seconds = max(60, active_settings.code_sandbox.idle_ttl_seconds)
        now_mono = time.monotonic()
        cached_handle = self._run_handles.get(run.id)
        if cached_handle is not None and cached_handle.instance.sandbox_id in self._active_instances:
            if now_mono - cached_handle.last_renewed_at >= LEASE_RENEW_THROTTLE_SECONDS:
                try:
                    await cached_handle.instance.renew(ttl_seconds)
                    now = shanghai_now(naive=True)
                    await self._touch_active_lease(sessions, cached_handle.lease_id, now, now + timedelta(seconds=ttl_seconds))
                    cached_handle.last_renewed_at = now_mono
                except Exception:
                    self._run_handles.pop(run.id, None)
                    self._active_instances.pop(cached_handle.instance.sandbox_id, None)
                    cached_handle = None
            if cached_handle is not None:
                if hydrate:
                    await self._hydrate_handle(sessions, run, cached_handle, active_settings, extra_input_ids=extra_input_ids)
                return cached_handle

        async with sessions() as db:
            scope = await resolve_sandbox_scope(db, run)
            lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
            existing_id = lease.sandbox_id if lease is not None and lease.state == SandboxLeaseState.ACTIVE else None
            existing_ctx = lease.jupyter_context_id if lease is not None and lease.state == SandboxLeaseState.ACTIVE else None
            snapshot_key = lease.snapshot_storage_key if lease is not None else None
            snapshot_sha = lease.snapshot_sha256 if lease is not None else None
            synced_inputs = dict(lease.synced_inputs or {}) if lease is not None and lease.state == SandboxLeaseState.ACTIVE else {}

        instance: SandboxInstance | None = None
        if existing_id:
            cached = self._active_instances.get(existing_id)
            if cached is not None:
                try:
                    await cached.renew(ttl_seconds)
                    instance = cached
                except Exception:
                    self._active_instances.pop(existing_id, None)
            if instance is None:
                instance = await self._provider.connect_session_sandbox(existing_id, context_id=existing_ctx)
                if instance is not None:
                    with suppress(Exception):
                        await instance.renew(ttl_seconds)
                    self._active_instances[instance.sandbox_id] = instance

        if instance is None:
            synced_inputs = {}
            instance = await self._provider.create_session_sandbox(scope_key=scope.scope_key, ttl_seconds=ttl_seconds)
            self._active_instances[instance.sandbox_id] = instance
            if snapshot_key:
                root = artifact_root(active_settings.artifact)
                try:
                    archive = await read_blob(root, snapshot_key, max_bytes=MAX_WORKSPACE_BYTES, settings=active_settings.artifact)
                    if snapshot_sha and hashlib.sha256(archive).hexdigest() != snapshot_sha:
                        raise ValueError("休眠工作区快照完整性校验失败")
                    await instance.import_workspace_tar(archive)
                except Exception as exc:
                    logger.warning("恢复工作区快照失败 scope={} err={}", scope.scope_key, type(exc).__name__)

        now = shanghai_now(naive=True)
        expires_at = now + timedelta(seconds=ttl_seconds)
        lease_id = await self._persist_active_lease(
            sessions,
            scope=scope,
            instance=instance,
            synced_inputs=synced_inputs,
            now=now,
            expires_at=expires_at,
        )
        if not scope.persistent:
            self._ephemeral_instances[run.id] = instance
        handle = ManagedSandboxHandle(
            lease_id=lease_id,
            scope=scope,
            instance=instance,
            synced_inputs=synced_inputs,
            last_renewed_at=now_mono,
        )
        self._run_handles[run.id] = handle
        if hydrate:
            await self._hydrate_handle(sessions, run, handle, active_settings, extra_input_ids=extra_input_ids)
        return handle

    async def _hydrate_handle(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        handle: ManagedSandboxHandle,
        settings: AppSettings,
        *,
        extra_input_ids: Sequence[str] = (),
    ) -> None:
        max_input_bytes = settings.code_sandbox.max_input_bytes
        requested_extra = list(dict.fromkeys(item.strip() for item in extra_input_ids if isinstance(item, str) and item.strip()))
        if len(requested_extra) > 10:
            raise ValueError("单次最多额外指定 10 个输入文件")

        now = shanghai_now(naive=True)
        ordered_artifacts: list[Artifact] = []
        seen_ids: set[str] = set()
        new_lineage_ids: list[str] = []

        async with sessions() as db:
            current_uploads = (
                await db.scalars(
                    select(Artifact)
                    .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
                    .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                    .where(
                        AgentRunMessage.run_id == run.id,
                        Artifact.owner_id == run.owner_id,
                        Artifact.source == ArtifactOrigin.UPLOAD,
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_input_bytes,
                    )
                    .order_by(AgentMessageAttachment.position),
                )
            ).all()
            for item in current_uploads:
                if item.expires_at is not None and item.expires_at <= now:
                    continue
                if item.id not in seen_ids:
                    seen_ids.add(item.id)
                    ordered_artifacts.append(item)

            for requested_id in requested_extra:
                if requested_id in seen_ids:
                    continue
                raw_art = await db.get(Artifact, requested_id)
                if (
                    raw_art is not None
                    and raw_art.run_id == run.id
                    and raw_art.owner_id == run.owner_id
                    and raw_art.source == ArtifactOrigin.GENERATED
                    and raw_art.tool_result is None
                ):
                    raise ValueError(f"文件 {raw_art.filename} 是本轮工作区生成的产物，请直接在 /workspace 中读写，无需挂载到 /input")
                found = await find_readable_session_file(
                    db,
                    run,
                    run.owner_id,
                    requested_id,
                    media_types=None,
                    max_bytes=max_input_bytes,
                )
                if found is None:
                    raise ValueError(f"文件 {requested_id} 不存在或无权挂载到本次代码沙箱，请先调用 list_session_files 核对可用 ID")
                if found.state != ArtifactState.READY:
                    raise ValueError(f"文件 {found.filename} 尚未固化完成，请直接在 /workspace 中读写")
                seen_ids.add(found.id)
                ordered_artifacts.append(found)
                new_lineage_ids.append(found.id)

            mandatory_bytes = sum(item.byte_size for item in ordered_artifacts)
            if mandatory_bytes > max_input_bytes:
                raise ValueError(f"挂载到 /input 的文件总大小超过 {max_input_bytes} 字节限制")
            running_bytes = mandatory_bytes

            prior_read_ids = (
                await db.scalars(
                    select(RunArtifactRead.source_artifact_id)
                    .where(RunArtifactRead.run_id == run.id, RunArtifactRead.owner_id == run.owner_id)
                    .order_by(RunArtifactRead.id)
                )
            ).all()
            for prev_id in prior_read_ids:
                if prev_id in seen_ids:
                    continue
                found = await find_readable_session_file(
                    db,
                    run,
                    run.owner_id,
                    prev_id,
                    media_types=None,
                    max_bytes=max_input_bytes,
                )
                if (
                    found is None
                    or found.state != ArtifactState.READY
                    or (found.run_id == run.id and found.source == ArtifactOrigin.GENERATED and found.tool_result is None)
                ):
                    continue
                if running_bytes + found.byte_size <= max_input_bytes:
                    seen_ids.add(found.id)
                    ordered_artifacts.append(found)
                    running_bytes += found.byte_size

            tool_result_items = (
                await db.scalars(
                    select(Artifact)
                    .where(
                        Artifact.run_id == run.id,
                        Artifact.owner_id == run.owner_id,
                        Artifact.source == ArtifactOrigin.GENERATED,
                        Artifact.tool_result.is_not(None),
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_input_bytes,
                    )
                    .order_by(Artifact.create_time, Artifact.id),
                )
            ).all()
            for item in tool_result_items:
                if item.id in seen_ids or (item.expires_at is not None and item.expires_at <= now):
                    continue
                if not await can_access_result_source(db, item.run_id, run.owner_id, item.tool_result):
                    continue
                if running_bytes + item.byte_size <= max_input_bytes:
                    seen_ids.add(item.id)
                    ordered_artifacts.append(item)
                    running_bytes += item.byte_size

            try:
                scope = await session_file_run_scope(db, run)
            except WorkspaceHandoffUnavailable:
                scope = None
            if scope is not None:
                history_uploads = (
                    await db.execute(
                        select(Artifact, AgentRun)
                        .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
                        .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
                        .where(
                            scope,
                            AgentRun.owner_id == run.owner_id,
                            AgentRun.id != run.id,
                            Artifact.owner_id == run.owner_id,
                            Artifact.source == ArtifactOrigin.UPLOAD,
                            Artifact.state == ArtifactState.READY,
                            Artifact.status == 1,
                            Artifact.is_deleted == 0,
                            Artifact.byte_size <= max_input_bytes,
                            or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                        )
                        .order_by(AgentRun.create_time.desc(), AgentMessageAttachment.position),
                    )
                ).all()
                for item, owner_run in history_uploads:
                    if item.id in seen_ids:
                        continue
                    if not await workspace_run_visible(db, owner_run):
                        continue
                    if running_bytes + item.byte_size <= max_input_bytes:
                        seen_ids.add(item.id)
                        ordered_artifacts.append(item)
                        running_bytes += item.byte_size

            skill_blobs = await load_run_skill_package_bytes(db, run.id, run.owner_id)

        if new_lineage_ids:
            async with sessions.begin() as db:
                existing_reads = set(
                    (
                        await db.scalars(
                            select(RunArtifactRead.source_artifact_id).where(
                                RunArtifactRead.run_id == run.id,
                                RunArtifactRead.owner_id == run.owner_id,
                                RunArtifactRead.source_artifact_id.in_(new_lineage_ids),
                            )
                        )
                    ).all()
                )
                for src_id in new_lineage_ids:
                    if src_id not in existing_reads:
                        db.add(RunArtifactRead(run_id=run.id, owner_id=run.owner_id, source_artifact_id=src_id))

        root = artifact_root(settings.artifact)
        used_names: set[str] = set()
        desired_inputs: list[tuple[str, Artifact]] = [
            (safe_input_filename(item.filename, used_names), item) for item in ordered_artifacts
        ]
        desired_names = {safe_name for safe_name, _ in desired_inputs}
        new_synced = dict(handle.synced_inputs)
        changed = False

        for old_key in list(new_synced.keys()):
            if old_key.startswith("skill:"):
                continue
            if old_key not in desired_names:
                await handle.instance.delete_input_file(old_key)
                del new_synced[old_key]
                changed = True

        mounted_summary: list[dict[str, str | int]] = []
        for safe_name, item in desired_inputs:
            existing = new_synced.get(safe_name)
            if (
                isinstance(existing, dict)
                and existing.get("artifact_id") == item.id
                and existing.get("sha256") == item.sha256
                and existing.get("byte_size") == item.byte_size
            ):
                mounted_summary.append(
                    {"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size}
                )
                continue
            try:
                blob = await read_blob(root, item.storage_key, max_bytes=max_input_bytes, settings=settings.artifact)
            except Exception:
                raise ValueError(f"读取输入文件 {item.filename} 失败") from None
            if len(blob) != item.byte_size or hashlib.sha256(blob).hexdigest() != item.sha256:
                raise ValueError(f"输入文件 {item.filename} 完整性校验失败")
            await handle.instance.write_input_file(safe_name, blob)
            new_synced[safe_name] = {
                "artifact_id": item.id,
                "sha256": item.sha256,
                "byte_size": item.byte_size,
            }
            changed = True
            mounted_summary.append(
                {"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size}
            )

        for virtual_path, raw_blob in skill_blobs.items():
            rel_skill_path = virtual_path.lstrip("/")
            digest = hashlib.sha256(raw_blob).hexdigest()
            sync_key = f"skill:{rel_skill_path}"
            existing_skill = new_synced.get(sync_key)
            if isinstance(existing_skill, dict) and existing_skill.get("sha256") == digest and existing_skill.get("byte_size") == len(raw_blob):
                continue
            await handle.instance.write_file(rel_skill_path, raw_blob, append=False)
            new_synced[sync_key] = {"sha256": digest, "byte_size": len(raw_blob)}
            changed = True

        handle.mounted_inputs = mounted_summary
        if changed:
            handle.synced_inputs = new_synced
            await self.save_synced_inputs(
                sessions,
                handle.lease_id,
                new_synced,
                settings.code_sandbox.idle_ttl_seconds,
            )

    async def _touch_active_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        lease_id: int,
        now,
        expires_at,
    ) -> None:
        async with sessions.begin() as db:
            lease = await db.get(SandboxLease, lease_id)
            if lease is not None and lease.state == SandboxLeaseState.ACTIVE:
                lease.last_active_at = now
                lease.idle_expires_at = expires_at

    async def _persist_active_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        scope: SandboxScope,
        instance: SandboxInstance,
        synced_inputs: dict[str, dict[str, str | int]],
        now,
        expires_at,
    ) -> int:
        for _ in range(2):
            try:
                async with sessions.begin() as db:
                    lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key).with_for_update())
                    if lease is None:
                        lease = SandboxLease(
                            scope_key=scope.scope_key,
                            owner_id=scope.owner_id,
                            session_id=scope.session_id,
                            workspace_thread_id=scope.workspace_thread_id,
                            provider=self._provider.provider_name,
                            sandbox_id=instance.sandbox_id,
                            jupyter_context_id=instance.context_id,
                            state=SandboxLeaseState.ACTIVE,
                            synced_inputs=synced_inputs,
                            last_active_at=now,
                            idle_expires_at=expires_at,
                        )
                        db.add(lease)
                        await db.flush()
                    else:
                        lease.provider = self._provider.provider_name
                        lease.sandbox_id = instance.sandbox_id
                        lease.jupyter_context_id = instance.context_id
                        lease.state = SandboxLeaseState.ACTIVE
                        lease.synced_inputs = synced_inputs
                        lease.last_active_at = now
                        lease.idle_expires_at = expires_at
                    return int(lease.id)
            except IntegrityError:
                continue
        raise RuntimeError("写入会话沙箱租约失败")

    async def save_synced_inputs(
        self,
        sessions: async_sessionmaker[AsyncSession],
        lease_id: int,
        synced_inputs: dict[str, dict[str, str | int]],
        ttl_seconds: int,
    ) -> None:
        now = shanghai_now(naive=True)
        async with sessions.begin() as db:
            lease = await db.get(SandboxLease, lease_id)
            if lease is not None and lease.state == SandboxLeaseState.ACTIVE:
                lease.synced_inputs = synced_inputs
                lease.last_active_at = now
                lease.idle_expires_at = now + timedelta(seconds=max(60, ttl_seconds))

    async def close_run(self, run_id: str) -> None:
        self._run_handles.pop(run_id, None)
        ephemeral = self._ephemeral_instances.pop(run_id, None)
        if ephemeral is not None:
            self._active_instances.pop(ephemeral.sandbox_id, None)
            with suppress(Exception):
                await ephemeral.destroy()

    async def aclose(self) -> None:
        self._run_handles.clear()
        for inst in list(self._ephemeral_instances.values()):
            self._active_instances.pop(inst.sandbox_id, None)
            with suppress(Exception):
                await inst.destroy()
        self._ephemeral_instances.clear()
        self._active_instances.clear()
        await self._provider.aclose()


async def _write_snapshot_blob(root: Path, key: str, data: bytes, settings: AppSettings) -> None:
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp_path = root / f".{key}.tmp"
    descriptor = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(data)
    if using_s3(settings.artifact):
        try:
            await store_blob(root, key, tmp_path, settings=settings.artifact)
        finally:
            tmp_path.unlink(missing_ok=True)
    else:
        os.replace(tmp_path, storage_path(root, key))


async def _remove_snapshot_blob(root: Path, key: str | None, settings: AppSettings) -> None:
    if not key:
        return
    try:
        if using_s3(settings.artifact):
            await delete_blob(root, key, settings=settings.artifact)
        else:
            storage_path(root, key).unlink(missing_ok=True)
    except Exception:
        pass


async def _is_lease_busy(db: AsyncSession, lease: SandboxLease) -> bool:
    active_states = (RunState.RUNNING, RunState.QUEUED, RunState.CANCEL_REQUESTED)
    if lease.session_id:
        busy = await db.scalar(
            select(AgentRun.id)
            .where(AgentRun.session_id == lease.session_id, AgentRun.state.in_(active_states))
            .limit(1)
        )
        return busy is not None
    if lease.workspace_thread_id:
        child_sessions = select(AgentSession.id).where(AgentSession.workspace_thread_id == lease.workspace_thread_id)
        fallback_runs = select(WorkspaceDispatch.fallback_run_id).where(
            WorkspaceDispatch.thread_id == lease.workspace_thread_id,
            WorkspaceDispatch.fallback_run_id.is_not(None),
        )
        busy = await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.state.in_(active_states),
                (AgentRun.session_id.in_(child_sessions)) | (AgentRun.id.in_(fallback_runs)),
            )
            .limit(1)
        )
        return busy is not None
    return False


async def hibernate_expired_sandboxes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    provider: SandboxProvider,
    settings: AppSettings,
    limit: int = 32,
) -> dict[str, int]:
    now = shanghai_now(naive=True)
    counts = {"hibernated": 0, "destroyed": 0, "skipped_busy": 0}
    async with sessions() as db:
        candidates = (
            await db.scalars(
                select(SandboxLease)
                .where(
                    SandboxLease.state == SandboxLeaseState.ACTIVE,
                    SandboxLease.idle_expires_at.is_not(None),
                    SandboxLease.idle_expires_at <= now,
                )
                .order_by(SandboxLease.idle_expires_at)
                .limit(limit)
            )
        ).all()

    root = artifact_root(settings.artifact)
    for lease in candidates:
        async with sessions() as db:
            if await _is_lease_busy(db, lease):
                counts["skipped_busy"] += 1
                continue
        old_snapshot_key = lease.snapshot_storage_key
        new_snapshot_key: str | None = None
        new_snapshot_sha: str | None = None
        new_snapshot_bytes = 0
        if lease.sandbox_id:
            inst = None
            with suppress(Exception):
                inst = await provider.connect_session_sandbox(lease.sandbox_id, context_id=lease.jupyter_context_id)
            if inst is not None:
                if lease.session_id or lease.workspace_thread_id:
                    try:
                        archive = await inst.export_workspace_tar()
                        if archive:
                            new_snapshot_key = uuid4().hex
                            new_snapshot_sha = hashlib.sha256(archive).hexdigest()
                            new_snapshot_bytes = len(archive)
                            await _write_snapshot_blob(root, new_snapshot_key, archive, settings)
                    except Exception as exc:
                        logger.warning("休眠导出工作区快照失败 scope={} err={}", lease.scope_key, type(exc).__name__)
                with suppress(Exception):
                    await inst.destroy()

        target_state = SandboxLeaseState.HIBERNATED if (lease.session_id or lease.workspace_thread_id) else SandboxLeaseState.DESTROYED
        async with sessions.begin() as db:
            row = await db.get(SandboxLease, lease.id)
            if row is None or row.state != SandboxLeaseState.ACTIVE:
                if new_snapshot_key:
                    await _remove_snapshot_blob(root, new_snapshot_key, settings)
                continue
            row.state = target_state
            row.sandbox_id = None
            row.jupyter_context_id = None
            row.synced_inputs = None
            row.idle_expires_at = None
            if new_snapshot_key:
                row.snapshot_storage_key = new_snapshot_key
                row.snapshot_sha256 = new_snapshot_sha
                row.snapshot_bytes = new_snapshot_bytes
        if new_snapshot_key and old_snapshot_key and old_snapshot_key != new_snapshot_key:
            await _remove_snapshot_blob(root, old_snapshot_key, settings)
        counts["hibernated" if target_state == SandboxLeaseState.HIBERNATED else "destroyed"] += 1
    return counts


async def destroy_scope_sandbox(
    sessions: async_sessionmaker[AsyncSession],
    *,
    owner_id: int,
    session_id: str | None = None,
    workspace_thread_id: str | None = None,
    provider: SandboxProvider | None = None,
    settings: AppSettings | None = None,
) -> None:
    if not session_id and not workspace_thread_id:
        return
    active_settings = settings if settings is not None else AppSettings()
    active_provider = provider if provider is not None else resolve_default_sandbox_provider(active_settings)
    owns_provider = provider is None
    scope_key = _safe_scope_token(
        f"u{owner_id}:session:{session_id}" if session_id else f"u{owner_id}:workspace:{workspace_thread_id}"
    )
    sandbox_id: str | None = None
    context_id: str | None = None
    snapshot_key: str | None = None
    async with sessions.begin() as db:
        lease = await db.scalar(
            select(SandboxLease).where(SandboxLease.scope_key == scope_key, SandboxLease.owner_id == owner_id).with_for_update()
        )
        if lease is None:
            return
        sandbox_id = lease.sandbox_id
        context_id = lease.jupyter_context_id
        snapshot_key = lease.snapshot_storage_key
        lease.state = SandboxLeaseState.DESTROYED
        lease.sandbox_id = None
        lease.jupyter_context_id = None
        lease.snapshot_storage_key = None
        lease.snapshot_sha256 = None
        lease.snapshot_bytes = 0
        lease.synced_inputs = None
        lease.idle_expires_at = None
    try:
        if sandbox_id:
            inst = None
            with suppress(Exception):
                inst = await active_provider.connect_session_sandbox(sandbox_id, context_id=context_id)
            if inst is not None:
                with suppress(Exception):
                    await inst.destroy()
        if snapshot_key:
            await _remove_snapshot_blob(artifact_root(active_settings.artifact), snapshot_key, active_settings)
    finally:
        if owns_provider:
            with suppress(Exception):
                await active_provider.aclose()
