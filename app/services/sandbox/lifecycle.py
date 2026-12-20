import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import inspect
import io
import os
from pathlib import Path
import re
import stat
import tarfile
import tempfile
import time
from typing import Any, Literal
from uuid import uuid4

from loguru import logger
from sqlalchemy import func, or_, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import SandboxBackendMode, SandboxLeaseState
from app.core.lifespan import register_shutdown_hook
from app.core.registry import PluginSlot
from app.core.settings import (
    SKILL_PACKAGE_CACHE_SUBDIR,
    AppSettings,
    CodeSandboxSettings,
    resolve_sandbox_root,
)
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.db.redis_client import get_redis_pool
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    delete_blob,
    open_blob_stream,
    read_blob,
    register_blob_gc_provider,
    store_blob,
    verify_blob_integrity,
    write_bytes_blob,
)
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.compute import (
    ComputeBackend,
    ComputeExecRequest,
    ComputeInstance,
)
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract,
    ProvisioningIdentity,
    SandboxConfigurationError,
    SandboxExecutionError,
    SandboxResourceSpec,
    SandboxSkillMount,
    WorkspaceCommitResult,
    WorkspaceUnrecoverableError,
    WorkspaceVersionConflictError,
    build_creation_marker,
    current_deployment_id,
    current_sandbox_node_id,
    remove_tree,
    resolve_effective_workspace_mode,
    resolve_mount_plan,
    scope_workspace_subpath,
    validate_mount_plan_against_capabilities,
    validate_sandbox_relpath,
)
from app.services.sandbox.storage import (
    MergeJournalRecoveryResult,
    WorkspacePathLockRegistry,
    WorkspaceStorage,
    compute_workspace_manifest_sync,
    fork_workspace_from_parent,
    read_workspace_meta_sync,
    recover_workspace_merge_journal_sync,
    sync_workspace_meta_sync,
)


SandboxSkillMountLoader = Callable[
    [async_sessionmaker[AsyncSession], str, int, AppSettings],
    Awaitable[Sequence[SandboxSkillMount]],
]
_SANDBOX_SKILL_MOUNT_LOADER: PluginSlot[SandboxSkillMountLoader] = PluginSlot(
    "sandbox.lifecycle.skill_mount_loader"
)

ReferencedSkillHashLoader = Callable[
    [AsyncSession, Sequence[str]],
    Awaitable[set[str]],
]
_REFERENCED_SKILL_HASH_LOADER: PluginSlot[ReferencedSkillHashLoader] = PluginSlot(
    "sandbox.lifecycle.referenced_skill_hash_loader"
)

_SHARED_SANDBOX_BACKEND: ComputeBackend | None = None
_SHARED_SANDBOX_BACKEND_KEY: tuple[object, ...] | None = None
_RETIRED_SANDBOX_BACKENDS: list[ComputeBackend] = []

LEASE_RENEW_THROTTLE_SECONDS = 60.0
_REDIS_SCOPE_LOCK_TTL_SECONDS = 120
_REDIS_SCOPE_LOCK_WAIT_SECONDS = 20.0
_HIBERNATING_WAIT_SECONDS = 30.0
_HIBERNATING_STALE_SECONDS = 300
_REDIS_UNLOCK_LUA = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
_SNAPSHOT_STREAM_CHUNK_BYTES = 65536


def _new_snapshot_temp_path() -> Path:
    with tempfile.NamedTemporaryFile(prefix="yp-snap-", suffix=".tar.gz", delete=False) as tmp:
        return Path(tmp.name)


def _hash_snapshot_file_sync(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as stream:
        while chunk := stream.read(_SNAPSHOT_STREAM_CHUNK_BYTES):
            digest.update(chunk)
            total += len(chunk)
    return digest.hexdigest(), total


def _snapshot_file_size_sync(path: Path) -> int:
    try:
        return int(path.stat().st_size) if path.is_file() else 0
    except OSError:
        return 0


@dataclass(slots=True)
class _VerifiedRebuildWorkspaceExport:
    """安全重建前完成 tar/SHA-256 完整性校验的工作区导出快照与逐文件摘要清单。"""

    archive_file: Path | None = None
    archive_bytes: bytes | None = None
    archive_sha256: str = ""
    archive_size: int = 0
    file_manifest: dict[str, tuple[str, int]] = field(default_factory=dict)

    @property
    def has_archive(self) -> bool:
        return self.archive_file is not None or bool(self.archive_bytes)


def _inspect_tar_stream_manifest_sync(
    archive: tarfile.TarFile,
    *,
    max_bytes: int,
    max_files: int,
) -> dict[str, tuple[str, int]]:
    file_manifest: dict[str, tuple[str, int]] = {}
    count = 0
    total = 0
    for member in archive:
        if member.isdir():
            continue
        if not member.isfile() or member.issym() or member.islnk():
            raise ValueError(f"重建快照包含不允许的条目类型：{member.name}")
        raw_name = member.name
        while raw_name.startswith("./"):
            raw_name = raw_name[2:]
        if not raw_name or raw_name.startswith("/") or raw_name.startswith("\\"):
            raise ValueError(f"重建快照路径非法：{member.name}")
        clean = validate_sandbox_relpath(raw_name)
        if member.size < 0 or member.size > max_bytes:
            raise ValueError(f"重建快照文件体积非法：{clean}")
        count += 1
        if count > max_files:
            raise ValueError("重建快照文件数量超过安全上限")
        stream = archive.extractfile(member)
        if stream is None:
            continue
        file_digest = hashlib.sha256()
        file_size = 0
        while True:
            chunk = stream.read(_SNAPSHOT_STREAM_CHUNK_BYTES)
            if not chunk:
                break
            file_size += len(chunk)
            total += len(chunk)
            if total > max_bytes:
                raise ValueError("重建快照总字节数超过安全上限")
            file_digest.update(chunk)
        if file_size != int(member.size):
            raise ValueError(f"重建快照文件截断或损坏：{clean}")
        file_manifest[clean] = (file_digest.hexdigest(), file_size)
    return file_manifest


def _verify_rebuild_tar_file_sync(
    path: Path,
    *,
    max_bytes: int,
    max_files: int,
) -> tuple[str, int, dict[str, tuple[str, int]]]:
    archive_sha, archive_size = _hash_snapshot_file_sync(path)
    if archive_size <= 0:
        return "", 0, {}
    with tarfile.open(path, "r:gz") as archive:
        manifest = _inspect_tar_stream_manifest_sync(archive, max_bytes=max_bytes, max_files=max_files)
    return archive_sha, archive_size, manifest


def _verify_rebuild_tar_bytes_sync(
    archive_bytes: bytes,
    *,
    max_bytes: int,
    max_files: int,
) -> tuple[str, int, dict[str, tuple[str, int]]]:
    if not archive_bytes:
        return "", 0, {}
    archive_sha = hashlib.sha256(archive_bytes).hexdigest()
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        manifest = _inspect_tar_stream_manifest_sync(archive, max_bytes=max_bytes, max_files=max_files)
    return archive_sha, len(archive_bytes), manifest


async def _export_workspace_for_rebuild(storage: WorkspaceStorage) -> tuple[Path | None, bytes | None]:
    export_to_file: Any = getattr(storage, "export_snapshot_tar_to_file", None)
    if callable(export_to_file):
        tmp_path = await asyncio.to_thread(_new_snapshot_temp_path)
        try:
            await export_to_file(tmp_path)
            if await asyncio.to_thread(_snapshot_file_size_sync, tmp_path) > 0:
                return tmp_path, None
        except BaseException:
            with suppress(OSError):
                await asyncio.to_thread(tmp_path.unlink, True)
            raise
        with suppress(OSError):
            await asyncio.to_thread(tmp_path.unlink, True)
        return None, None
    archive = await storage.export_snapshot_tar()
    return None, archive or None


def _compute_manifest_sha256_from_file_manifest(file_manifest: Mapping[str, tuple[str, int]]) -> str:
    """按与 storage.py 一致的确定性顺序计算工作区文件清单的整体 SHA-256 摘要。"""
    digest = hashlib.sha256()
    for rel, (file_sha, size) in sorted(file_manifest.items()):
        digest.update(f"{rel}:{size}:{file_sha}\n".encode("utf-8"))
    return digest.hexdigest()


async def _enumerate_storage_workspace_paths(storage: WorkspaceStorage) -> list[str]:
    """递归枚举 WorkspaceStorage 工作区内的全部常规文件相对路径（自动兼容浅层 list_entries + list_dir/stat_entry）。"""
    discovered_files: set[str] = set()
    dir_queue: list[str] = []
    visited_dirs: set[str] = set()

    list_dir_fn = getattr(storage, "list_dir", None)
    stat_entry_fn = getattr(storage, "stat_entry", None)

    raw_entries = await storage.list_entries("workspace")
    for entry in raw_entries:
        raw_path = str(getattr(entry, "path", "") or "").strip()
        while raw_path.startswith("./"):
            raw_path = raw_path[2:]
        if raw_path.startswith("/workspace/"):
            raw_path = raw_path[len("/workspace/") :]
        is_dir_hint = bool(getattr(entry, "is_dir", False)) or raw_path.endswith("/")
        cleaned = raw_path.strip("/")
        if not cleaned:
            continue
        parts = cleaned.split("/")
        if any(part.startswith(".yp-") or part == ".pydantic-ai-harness" for part in parts):
            continue
        clean_rel = validate_sandbox_relpath(cleaned)
        if not is_dir_hint and callable(stat_entry_fn):
            entry_size = getattr(entry, "byte_size", None)
            if entry_size is None:
                st = await stat_entry_fn("workspace", clean_rel)
                if st is not None and bool(st[0]):
                    is_dir_hint = True
        if is_dir_hint:
            if clean_rel not in visited_dirs:
                visited_dirs.add(clean_rel)
                dir_queue.append(clean_rel)
        else:
            discovered_files.add(clean_rel)

    if callable(list_dir_fn):
        if "" not in visited_dirs:
            visited_dirs.add("")
            dir_queue.append("")
        while dir_queue:
            cur_dir = dir_queue.pop(0)
            sub_entries = await list_dir_fn(cur_dir)
            for sub in sub_entries:
                sub_raw = str(getattr(sub, "path", "") or getattr(sub, "name", "") or "").strip()
                while sub_raw.startswith("./"):
                    sub_raw = sub_raw[2:]
                if sub_raw.startswith("/workspace/"):
                    sub_raw = sub_raw[len("/workspace/") :]
                if cur_dir and "/" not in sub_raw:
                    sub_raw = f"{cur_dir}/{sub_raw}"
                sub_is_dir = bool(getattr(sub, "is_dir", False)) or sub_raw.endswith("/")
                sub_clean = sub_raw.strip("/")
                if not sub_clean:
                    continue
                parts = sub_clean.split("/")
                if any(part.startswith(".yp-") or part == ".pydantic-ai-harness" for part in parts):
                    continue
                clean_rel = validate_sandbox_relpath(sub_clean)
                if sub_is_dir:
                    if clean_rel not in visited_dirs:
                        visited_dirs.add(clean_rel)
                        dir_queue.append(clean_rel)
                else:
                    discovered_files.add(clean_rel)

    return sorted(discovered_files)


async def _compute_authoritative_storage_manifest(
    storage: WorkspaceStorage,
    *,
    max_bytes: int = MAX_WORKSPACE_BYTES,
    max_files: int = MAX_WORKSPACE_FILES,
) -> dict[str, tuple[str, int]]:
    """独立递归枚举并逐文件计算工作区所有常规文件的权威清单 {rel_path: (sha256, byte_size)}。"""
    rel_paths = await _enumerate_storage_workspace_paths(storage)
    if len(rel_paths) > max_files:
        raise WorkspaceUnrecoverableError(
            f"安全重建工作区文件数量（{len(rel_paths)}）超过安全上限（{max_files}），已保留原实例"
        )
    manifest: dict[str, tuple[str, int]] = {}
    total_bytes = 0
    for rel_path in rel_paths:
        remaining = max_bytes - total_bytes
        if remaining < 0:
            raise WorkspaceUnrecoverableError(
                f"安全重建工作区总字节数超过安全上限（{max_bytes} B），已保留原实例"
            )
        data = await storage.read_bytes(rel_path, root="workspace", max_bytes=remaining)
        file_size = len(data)
        total_bytes += file_size
        if total_bytes > max_bytes:
            raise WorkspaceUnrecoverableError(
                f"安全重建工作区总字节数超过安全上限（{max_bytes} B），已保留原实例"
            )
        manifest[rel_path] = (hashlib.sha256(data).hexdigest(), file_size)
    return manifest


async def _export_and_verify_workspace_for_rebuild(
    storage: WorkspaceStorage,
    *,
    max_bytes: int,
    max_files: int,
    expected_static_manifest_sha256: str | None = None,
) -> _VerifiedRebuildWorkspaceExport:
    """安全重建第 2 步：导出前独立枚举 M_src，导出后校验 M_arc == M_src；任何差异立即抛错且严禁销毁原实例。"""
    tmp_file: Path | None = None
    try:
        source_manifest = await _compute_authoritative_storage_manifest(
            storage,
            max_bytes=max_bytes,
            max_files=max_files,
        )
        if expected_static_manifest_sha256:
            actual_static_sha = _compute_manifest_sha256_from_file_manifest(source_manifest)
            if actual_static_sha != expected_static_manifest_sha256:
                raise WorkspaceUnrecoverableError(
                    f"安全重建静态工作区清单摘要与租约记录不一致（已保留原实例以防数据丢失）："
                    f"期望={expected_static_manifest_sha256[:12]}，实际={actual_static_sha[:12]}"
                )

        tmp_file, archive_bytes = await _export_workspace_for_rebuild(storage)
        if tmp_file is not None:
            archive_sha, archive_size, archive_manifest = await asyncio.to_thread(
                _verify_rebuild_tar_file_sync,
                tmp_file,
                max_bytes=max_bytes,
                max_files=max_files,
            )
        elif archive_bytes:
            archive_sha, archive_size, archive_manifest = await asyncio.to_thread(
                _verify_rebuild_tar_bytes_sync,
                archive_bytes,
                max_bytes=max_bytes,
                max_files=max_files,
            )
        else:
            archive_sha, archive_size, archive_manifest = "", 0, {}

        if archive_manifest != source_manifest:
            missing = sorted(set(source_manifest) - set(archive_manifest))
            extra = sorted(set(archive_manifest) - set(source_manifest))
            mismatched = sorted(
                p
                for p in (set(source_manifest) & set(archive_manifest))
                if archive_manifest[p] != source_manifest[p]
            )
            raise WorkspaceUnrecoverableError(
                f"安全重建导出归档清单与原工作区清单不一致（已保留原实例以防数据丢失）："
                f"缺失={missing[:5]}，多余={extra[:5]}，摘要失配={mismatched[:5]}"
            )

        if not source_manifest:
            if tmp_file is not None:
                with suppress(OSError):
                    await asyncio.to_thread(tmp_file.unlink, True)
                tmp_file = None
            return _VerifiedRebuildWorkspaceExport()

        return _VerifiedRebuildWorkspaceExport(
            archive_file=tmp_file,
            archive_bytes=None if tmp_file is not None else archive_bytes,
            archive_sha256=archive_sha,
            archive_size=archive_size,
            file_manifest=source_manifest,
        )
    except WorkspaceUnrecoverableError:
        if tmp_file is not None:
            with suppress(OSError):
                await asyncio.to_thread(tmp_file.unlink, True)
        raise
    except Exception as exc:
        if tmp_file is not None:
            with suppress(OSError):
                await asyncio.to_thread(tmp_file.unlink, True)
        raise WorkspaceUnrecoverableError(
            f"安全重建前导出或校验原工作区归档失败（已保留原实例以防数据丢失）：{type(exc).__name__}: {exc}"
        ) from exc


async def _verify_restored_workspace_manifest(
    storage: WorkspaceStorage,
    expected_manifest: Mapping[str, tuple[str, int]],
    *,
    max_bytes: int = MAX_WORKSPACE_BYTES,
    max_files: int = MAX_WORKSPACE_FILES,
) -> None:
    """安全重建第 6 步：独立枚举新实例工作区清单 M_dst，严格要求 M_dst == M_src（拦截漏文件、字节篡改与意外多余文件）。"""
    expected_dict = dict(expected_manifest)
    restored_manifest = await _compute_authoritative_storage_manifest(
        storage,
        max_bytes=max_bytes,
        max_files=max_files,
    )
    if restored_manifest != expected_dict:
        missing = sorted(set(expected_dict) - set(restored_manifest))
        extra = sorted(set(restored_manifest) - set(expected_dict))
        mismatched = sorted(
            p
            for p in (set(expected_dict) & set(restored_manifest))
            if restored_manifest[p] != expected_dict[p]
        )
        raise WorkspaceUnrecoverableError(
            f"重建沙箱恢复工作区文件摘要不一致（拒绝激活空工作区或损坏实例）："
            f"缺失={missing[:5]}，多余={extra[:5]}，摘要失配={mismatched[:5]}"
        )


async def _try_derive_verified_contract_from_runtime(
    compute: ComputeInstance,
    *,
    tenant_id: int,
    owner_id: int,
    scope_key: str,
    check_skill_mounts: bool,
) -> ProvisionedSandboxContract | None:
    """当历史租约缺少 provisioned_contract_json 时，仅在后端 inspect() 能完整证明真实 CPU/内存/网络/只读/挂载时才构建契约；否则 fail-closed 返回 None。"""
    inspect_fn = getattr(compute, "inspect", None)
    if not callable(inspect_fn):
        return None
    try:
        status = await inspect_fn()
    except Exception:
        return None
    if getattr(status, "state", None) != "running":
        return None
    cpus = getattr(status, "cpus", None)
    memory_mib = getattr(status, "memory_mib", None)
    network_deny = getattr(status, "network_deny", None)
    workspace_readonly = getattr(status, "workspace_readonly", None)
    skill_hashes = getattr(status, "skill_mount_hashes", None)
    if (
        not isinstance(cpus, (int, float))
        or isinstance(cpus, bool)
        or float(cpus) <= 0
        or not isinstance(memory_mib, int)
        or isinstance(memory_mib, bool)
        or memory_mib <= 0
        or not isinstance(network_deny, bool)
        or not isinstance(workspace_readonly, bool)
    ):
        return None
    if check_skill_mounts and skill_hashes is None:
        return None
    frozen_skills: tuple[tuple[str, str], ...] = ()
    if skill_hashes is not None:
        if isinstance(skill_hashes, Mapping):
            frozen_skills = tuple(sorted((str(k), str(v)) for k, v in skill_hashes.items()))
        else:
            frozen_skills = tuple(sorted((str(k), str(v)) for k, v in skill_hashes))
    return ProvisionedSandboxContract(
        tenant_id=int(tenant_id),
        owner_id=int(owner_id),
        scope_key=str(scope_key),
        workspace_readonly=workspace_readonly,
        network_deny=network_deny,
        cpus=float(cpus),
        memory_mib=int(memory_mib),
        skill_mount_hashes=frozen_skills,
    )


async def _export_workspace_snapshot_to_blob(
    storage: WorkspaceStorage,
    *,
    settings: AppSettings,
) -> tuple[str | None, str | None, int]:
    export_to_file: Any = getattr(storage, "export_snapshot_tar_to_file", None)
    if callable(export_to_file):
        tmp_path = await asyncio.to_thread(_new_snapshot_temp_path)
        try:
            await export_to_file(tmp_path)
            digest, byte_size = await asyncio.to_thread(_hash_snapshot_file_sync, tmp_path)
            if byte_size <= 0:
                return None, None, 0
            snap_key = uuid4().hex
            await store_blob(
                snap_key,
                tmp_path,
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=settings.artifact,
            )
            return snap_key, digest, byte_size
        finally:
            with suppress(OSError):
                await asyncio.to_thread(tmp_path.unlink, True)

    archive = await storage.export_snapshot_tar()
    if not archive:
        return None, None, 0
    snap_key = uuid4().hex
    digest = hashlib.sha256(archive).hexdigest()
    byte_size = len(archive)
    await write_bytes_blob(
        snap_key,
        archive,
        namespace=SANDBOX_BLOB_NAMESPACE,
        settings=settings.artifact,
    )
    return snap_key, digest, byte_size


async def _restore_workspace_snapshot_blob(
    storage: WorkspaceStorage,
    *,
    snapshot_key: str,
    snapshot_sha: str | None,
    max_bytes: int,
    settings: AppSettings,
) -> None:
    import_from_file: Any = getattr(storage, "import_snapshot_tar_from_file", None)
    if callable(import_from_file):
        tmp_path = await asyncio.to_thread(_new_snapshot_temp_path)
        try:
            blob_stream = await open_blob_stream(
                snapshot_key,
                chunk_size=_SNAPSHOT_STREAM_CHUNK_BYTES,
                max_bytes=max_bytes,
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=settings.artifact,
            )
            digest = hashlib.sha256()
            total = 0
            aclose: Any = getattr(blob_stream.chunks, "aclose", None)
            try:
                with tmp_path.open("wb") as out:
                    async for chunk in blob_stream.chunks:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > max_bytes:
                            raise ValueError("休眠工作区快照超过安全恢复容量上限")
                        digest.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
            finally:
                if callable(aclose):
                    with suppress(Exception):
                        await aclose()
            if snapshot_sha and digest.hexdigest() != snapshot_sha:
                raise ValueError("休眠工作区快照完整性校验失败")
            await import_from_file(tmp_path)
        finally:
            with suppress(OSError):
                await asyncio.to_thread(tmp_path.unlink, True)
        return

    archive = await read_blob(
        snapshot_key,
        max_bytes=max_bytes,
        namespace=SANDBOX_BLOB_NAMESPACE,
        settings=settings.artifact,
    )
    if snapshot_sha and hashlib.sha256(archive).hexdigest() != snapshot_sha:
        raise ValueError("休眠工作区快照完整性校验失败")
    await storage.import_snapshot_tar(archive)


def register_sandbox_skill_mount_loader(loader: SandboxSkillMountLoader) -> None:
    _SANDBOX_SKILL_MOUNT_LOADER.set(loader)


def register_referenced_skill_hash_loader(loader: ReferencedSkillHashLoader) -> None:
    _REFERENCED_SKILL_HASH_LOADER.set(loader)


def _skill_mount_entries(mounts: Sequence[SandboxSkillMount]) -> dict[str, dict[str, str | int]]:
    return {f"skill_mount:{mount.name}": {"content_hash": mount.content_hash} for mount in mounts}


def _extract_mounted_skill_hashes(synced_inputs: Mapping[str, Any]) -> dict[str, str]:
    result: dict[str, str] = {}
    for key, value in synced_inputs.items():
        if key.startswith("skill_mount:") and isinstance(value, Mapping):
            digest = value.get("content_hash")
            if isinstance(digest, str):
                result[key] = digest
    return result


def _validate_local_volume_against_ledger_sync(
    ws_dir: Path | None,
    *,
    committed_ver: int,
    recorded_node: str | None,
    recorded_manifest: str | None,
    cur_node: str,
    check_manifest: bool = True,
) -> tuple[bool, str | None, int, str]:
    """核验本地持久卷是否满足账本已提交版本、节点亲和性与内容清单摘要，禁止凭目录非空短接放行。"""
    if ws_dir is None:
        if committed_ver > 0 or recorded_node:
            return False, "缺少本地工作区卷目录", 0, ""
        return True, None, 0, ""
    local_meta = read_workspace_meta_sync(ws_dir)
    local_ver = int(local_meta.get("version") or 0)
    local_node = str(local_meta.get("node_id") or "").strip() or None
    local_meta_manifest = str(local_meta.get("manifest_sha256") or "").strip()
    if committed_ver <= 0 and not recorded_node and not recorded_manifest:
        actual_manifest = local_meta_manifest
        return True, None, local_ver, actual_manifest
    if committed_ver > 0 and local_ver < committed_ver:
        return (
            False,
            f"本地持久卷版本 v{local_ver} 落后于账本已提交版本 v{committed_ver}",
            local_ver,
            local_meta_manifest,
        )
    if recorded_node and recorded_node != cur_node and local_node != recorded_node:
        return (
            False,
            f"本地持久卷节点归属不一致（账本节点={recorded_node}，本地元数据节点={local_node or 'unknown'}，当前节点={cur_node}）",
            local_ver,
            local_meta_manifest,
        )
    actual_manifest = local_meta_manifest
    if check_manifest and recorded_manifest and local_ver == committed_ver:
        actual_manifest, _ = compute_workspace_manifest_sync(ws_dir)
        if actual_manifest != recorded_manifest or (local_meta_manifest and local_meta_manifest != recorded_manifest):
            return (
                False,
                f"本地持久卷内容清单摘要与账本不匹配（期望={recorded_manifest[:12]}，实际={actual_manifest[:12]}）",
                local_ver,
                actual_manifest,
            )
    return True, None, local_ver, actual_manifest


def _clear_workspace_dir_contents_sync(ws_dir: Path) -> None:
    """在用远端快照覆盖旧本地卷前清空残留旧文件，保留目录本身。"""
    if ws_dir.is_symlink() or not ws_dir.is_dir():
        return
    for entry in ws_dir.iterdir():
        if entry.is_symlink() or entry.is_file():
            with suppress(OSError):
                entry.unlink(missing_ok=True)
        elif entry.is_dir():
            remove_tree(entry)


def _has_workspace_files(ws_dir: Path | None) -> bool:
    if ws_dir is None or not ws_dir.is_dir() or ws_dir.is_symlink():
        return False
    for entry in ws_dir.iterdir():
        if entry.name.startswith(".yp-"):
            continue
        if entry.name == "output" and entry.is_dir() and not entry.is_symlink():
            if any(not child.name.startswith(".yp-") for child in entry.iterdir()):
                return True
            continue
        return True
    return False


def open_backend_storage(
    backend: ComputeBackend,
    instance: ComputeInstance,
    *,
    scope_key: str | None = None,
    lock_registry: WorkspacePathLockRegistry | None = None,
) -> WorkspaceStorage:
    opener = getattr(backend, "open_workspace_storage", None)
    if callable(opener):
        return opener(instance, scope_key=scope_key, lock_registry=lock_registry)
    raise SandboxConfigurationError(
        f"计算后端 {getattr(backend, 'backend_name', type(backend).__name__)} 未提供 WorkspaceStorage 存储适配器"
    )


_open_backend_storage = open_backend_storage


async def _renew_backend_instance(backend: ComputeBackend, instance: ComputeInstance, ttl_seconds: int) -> None:
    renewer = getattr(backend, "renew_instance", None)
    if callable(renewer):
        await renewer(instance, ttl_seconds)


async def release_backend_client(backend: ComputeBackend, instance: ComputeInstance) -> None:
    releaser = getattr(backend, "release_instance_client", None)
    if callable(releaser):
        with suppress(Exception):
            await releaser(instance)


_release_backend_client = release_backend_client


async def _seal_backend_readonly(backend: ComputeBackend, instance: ComputeInstance) -> None:
    sealer = getattr(backend, "seal_readonly_workspace", None)
    if callable(sealer):
        await sealer(instance)


def _walk_skill_mount_files(mounts: Sequence[SandboxSkillMount]) -> list[tuple[str, str, int, bytes]]:
    files: list[tuple[str, str, int, bytes]] = []
    for mount in mounts:
        base = mount.host_dir.resolve()
        if not base.is_dir():
            continue
        for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
            dirnames[:] = [d for d in sorted(dirnames) if not d.startswith(".") and not (Path(dirpath) / d).is_symlink()]
            for fname in sorted(filenames):
                if fname.startswith("."):
                    continue
                full = Path(dirpath) / fname
                if full.is_symlink():
                    continue
                try:
                    st = full.lstat()
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                data = full.read_bytes()
                rel = f"{mount.name}/{full.relative_to(base).as_posix()}"
                files.append((rel, hashlib.sha256(data).hexdigest(), len(data), data))
    return files


def resolve_default_sandbox_backend(settings: AppSettings) -> ComputeBackend:
    mode = (settings.code_sandbox.backend or SandboxBackendMode.AUTO).strip().lower()
    if mode == SandboxBackendMode.OPENSANDBOX or (mode == SandboxBackendMode.AUTO and bool(settings.code_sandbox.service_url.strip())):
        return OpenSandboxBackend(
            settings.code_sandbox,
            redis_enabled=settings.run.redis_enabled,
        )
    return LocalBwrapBackend(settings.code_sandbox)


def _backend_cache_key(settings: AppSettings) -> tuple[object, ...]:
    cs = settings.code_sandbox
    return (
        (cs.backend or SandboxBackendMode.AUTO).strip().lower(),
        cs.service_url.strip(),
        cs.service_api_key,
        cs.image,
        cs.storage_dir,
        cs.skill_cache_volume.strip(),
        cs.workspace_volume.strip(),
        cs.workspace_dir.strip(),
        cs.workspace_max_bytes,
        cs.workspace_max_files,
        cs.idle_ttl_seconds,
        cs.warm_pool_max_idle,
        cs.cpus,
        cs.memory_mib,
        cs.enable_network_deny_policy,
        cs.max_concurrent_creates,
        settings.run.redis_enabled,
    )


def get_shared_sandbox_backend(settings: AppSettings) -> ComputeBackend:
    global _SHARED_SANDBOX_BACKEND, _SHARED_SANDBOX_BACKEND_KEY
    key = _backend_cache_key(settings)
    if _SHARED_SANDBOX_BACKEND is not None and _SHARED_SANDBOX_BACKEND_KEY == key:
        return _SHARED_SANDBOX_BACKEND
    if _SHARED_SANDBOX_BACKEND is not None:
        _RETIRED_SANDBOX_BACKENDS.append(_SHARED_SANDBOX_BACKEND)
    _SHARED_SANDBOX_BACKEND = resolve_default_sandbox_backend(settings)
    _SHARED_SANDBOX_BACKEND_KEY = key
    return _SHARED_SANDBOX_BACKEND


async def shutdown_shared_sandbox_backend() -> None:
    global _SHARED_SANDBOX_BACKEND, _SHARED_SANDBOX_BACKEND_KEY
    backends: list[ComputeBackend] = []
    if _SHARED_SANDBOX_BACKEND is not None:
        backends.append(_SHARED_SANDBOX_BACKEND)
        _SHARED_SANDBOX_BACKEND = None
        _SHARED_SANDBOX_BACKEND_KEY = None
    if _RETIRED_SANDBOX_BACKENDS:
        backends.extend(_RETIRED_SANDBOX_BACKENDS)
        _RETIRED_SANDBOX_BACKENDS.clear()
    for backend in backends:
        with suppress(Exception):
            await backend.aclose()


def _safe_scope_token(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_:.-]", "_", raw).strip("._-")
    return (cleaned or "default")[:120]


def _escape_sql_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@dataclass(slots=True)
class SandboxScope:
    scope_key: str
    owner_id: int
    session_id: str | None
    persistent: bool
    tenant_id: int = 1
    parent_scope_key: str | None = None
    ephemeral_compute: bool = False
    workspace_readonly: bool = False
    readonly_source_scope_key: str | None = None


@dataclass(slots=True)
class ManagedSandboxHandle:
    lease_id: int
    scope: SandboxScope
    compute: ComputeInstance
    storage: WorkspaceStorage
    synced_inputs: dict[str, dict[str, str | int]]
    mounted_inputs: list[dict[str, str | int]] = field(default_factory=list)
    last_renewed_at: float = 0.0
    hydrated_skill_revision: int | None = None
    provisioned_contract: ProvisionedSandboxContract | None = None


def _base_sandbox_scope(
    run: AgentRun,
    *,
    parent_scope: SandboxScope | None = None,
) -> SandboxScope:
    tenant_id = int(run.tenant_id)
    tid_prefix = f"t{tenant_id}"
    inherited_parent_key: str | None = None
    if parent_scope is not None:
        inherited_parent_key = parent_scope.readonly_source_scope_key or parent_scope.scope_key
    if run.space_id:
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            parent_key = (
                inherited_parent_key
                if inherited_parent_key is not None
                else (
                    _safe_scope_token(f"{tid_prefix}:space:{run.space_id}:session:{run.session_id}")
                    if run.session_id
                    else None
                )
            )
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:space:{run.space_id}:sub:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
                parent_scope_key=parent_key,
                ephemeral_compute=True,
            )
        if (
            run.parent_run_id is not None
            and parent_scope is not None
            and parent_scope.persistent
            and run.workspace_mode == AgentWorkspaceMode.SHARED.value
        ):
            return SandboxScope(
                scope_key=parent_scope.scope_key,
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
            )
        if run.session_id:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:space:{run.space_id}:session:{run.session_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
            )
        if run.parent_run_id is None and run.automation_id is None:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:space:{run.space_id}:thread:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=None,
                persistent=True,
                tenant_id=tenant_id,
            )
    if run.session_id:
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            parent_key = (
                inherited_parent_key
                if inherited_parent_key is not None
                else _safe_scope_token(f"{tid_prefix}:u{run.owner_id}:session:{run.session_id}")
            )
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:session:{run.session_id}:sub:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
                parent_scope_key=parent_key,
                ephemeral_compute=True,
            )
        if (
            run.parent_run_id is not None
            and parent_scope is not None
            and parent_scope.persistent
            and run.workspace_mode == AgentWorkspaceMode.SHARED.value
        ):
            return SandboxScope(
                scope_key=parent_scope.scope_key,
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
            )
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:session:{run.session_id}"),
            owner_id=run.owner_id,
            session_id=run.session_id,
            persistent=True,
            tenant_id=tenant_id,
        )
    if (
        run.parent_run_id is not None
        and inherited_parent_key is not None
        and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value
    ):
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:sub:{run.thread_id}"),
            owner_id=run.owner_id,
            session_id=None,
            persistent=True,
            tenant_id=tenant_id,
            parent_scope_key=inherited_parent_key,
            ephemeral_compute=True,
        )
    return SandboxScope(
        scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:run:{run.id}"),
        owner_id=run.owner_id,
        session_id=None,
        persistent=False,
        tenant_id=tenant_id,
        ephemeral_compute=True,
    )


def _uses_session_persistent_workspace_clause() -> Any:
    """根运行（parent_run_id IS NULL）以及非 isolated 子运行共享所属会话持久沙箱；仅 isolated 子运行拥有独立 :sub: 工作区。"""
    return or_(
        AgentRun.parent_run_id.is_(None),
        AgentRun.workspace_mode != AgentWorkspaceMode.ISOLATED.value,
    )


def resolve_sandbox_scope(
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
    parent_scope: SandboxScope | None = None,
) -> SandboxScope:
    base = _base_sandbox_scope(run, parent_scope=parent_scope)
    eff_mode = resolve_effective_workspace_mode(
        getattr(run, "workspace_mode", None),
        delegation_workspace_mode=delegation_workspace_mode,
    )
    tid_prefix = f"t{int(run.tenant_id)}"
    if eff_mode == AgentWorkspaceMode.READONLY.value:
        if run.parent_run_id is not None and parent_scope is not None:
            ro_source = parent_scope.readonly_source_scope_key or (
                parent_scope.scope_key if parent_scope.persistent else None
            )
        else:
            ro_source = base.scope_key if base.persistent else None
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid_prefix}:ro:{run.id}"),
            owner_id=base.owner_id,
            session_id=base.session_id,
            persistent=False,
            tenant_id=base.tenant_id,
            parent_scope_key=None,
            ephemeral_compute=True,
            workspace_readonly=True,
            readonly_source_scope_key=ro_source,
        )
    if eff_mode == AgentWorkspaceMode.ISOLATED.value and (
        getattr(run, "workspace_mode", None) != AgentWorkspaceMode.ISOLATED.value
    ):
        if run.parent_run_id is not None and parent_scope is not None:
            iso_parent = parent_scope.readonly_source_scope_key or (
                parent_scope.scope_key if parent_scope.persistent else None
            )
        else:
            iso_parent = base.scope_key if base.persistent else None
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid_prefix}:iso:{run.id}"),
            owner_id=base.owner_id,
            session_id=base.session_id,
            persistent=False,
            tenant_id=base.tenant_id,
            parent_scope_key=iso_parent,
            ephemeral_compute=True,
            workspace_readonly=False,
        )
    return base


async def resolve_sandbox_scope_chain_from_db(
    db: AsyncSession,
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
    max_depth: int = 16,
) -> tuple[SandboxScope, ...]:
    """沿 `parent_run_id` 从根到当前运行逐级解析真实工作区作用域链，杜绝多级隔离子树越级分叉或回写根工作区。"""
    if run.parent_run_id is None:
        return (resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode),)
    ancestors: list[AgentRun] = []
    seen: set[str] = {run.id}
    cur_parent_id = run.parent_run_id
    depth = 0
    while cur_parent_id and cur_parent_id not in seen and depth < max_depth:
        seen.add(cur_parent_id)
        parent = await db.get(AgentRun, cur_parent_id)
        if parent is None:
            break
        ancestors.append(parent)
        cur_parent_id = parent.parent_run_id
        depth += 1
    ancestors.reverse()
    scopes: list[SandboxScope] = []
    prev_scope: SandboxScope | None = None
    for ancestor in ancestors:
        anc_scope = resolve_sandbox_scope(ancestor, parent_scope=prev_scope)
        scopes.append(anc_scope)
        prev_scope = anc_scope
    scopes.append(
        resolve_sandbox_scope(
            run,
            delegation_workspace_mode=delegation_workspace_mode,
            parent_scope=prev_scope,
        )
    )
    return tuple(scopes)


async def resolve_sandbox_scope_from_db(
    db: AsyncSession,
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
) -> SandboxScope:
    chain = await resolve_sandbox_scope_chain_from_db(
        db,
        run,
        delegation_workspace_mode=delegation_workspace_mode,
    )
    return chain[-1]


async def resolve_sandbox_scope_chain_for_run(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
) -> tuple[SandboxScope, ...]:
    if run.parent_run_id is None:
        return (resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode),)
    if get_tenant_scope().mode == TenantScopeMode.UNSET:
        with system_cross_tenant_scope("sandbox_resolve_scope_chain"):
            async with sessions() as db:
                return await resolve_sandbox_scope_chain_from_db(
                    db,
                    run,
                    delegation_workspace_mode=delegation_workspace_mode,
                )
    async with sessions() as db:
        return await resolve_sandbox_scope_chain_from_db(
            db,
            run,
            delegation_workspace_mode=delegation_workspace_mode,
        )


async def resolve_sandbox_scope_for_run(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
) -> SandboxScope:
    chain = await resolve_sandbox_scope_chain_for_run(
        sessions,
        run,
        delegation_workspace_mode=delegation_workspace_mode,
    )
    return chain[-1]


def _is_persistent_scope_key(scope_key: str, session_id: str | None) -> bool:
    if ":ro:" in scope_key or ":iso:" in scope_key or ":run:" in scope_key:
        return False
    if session_id:
        return True
    return ":thread:" in scope_key or ":sub:" in scope_key


def require_backend_capabilities(backend: ComputeBackend) -> BackendCapabilities:
    """获取后端显式声明的能力契约；拒绝任何未声明能力的后端（禁止签名探测悄悄降级）。"""
    caps = getattr(backend, "capabilities", None)
    if not isinstance(caps, BackendCapabilities):
        raise SandboxConfigurationError(
            f"沙箱后端 {getattr(backend, 'backend_name', type(backend).__name__)} 未声明显式 BackendCapabilities，拒绝启动"
        )
    return caps


async def check_compute_network_deny_satisfied(compute: ComputeInstance) -> bool:
    """核验计算沙箱实例是否满足无外网隔离；不支持 inspect 时 fail-closed 抛异常，支持时返回布尔结果以便策略收紧触发受控重建。"""
    inspect_fn = getattr(compute, "inspect", None)
    if not callable(inspect_fn):
        raise SandboxConfigurationError(
            "当前沙箱实例不支持网络策略核验（network_enabled=False），拒绝执行"
        )
    status = await inspect_fn()
    return bool(getattr(status, "network_deny", False))


_check_compute_network_deny_satisfied = check_compute_network_deny_satisfied


async def assert_compute_network_deny_satisfied(compute: ComputeInstance) -> None:
    """核验计算沙箱实例确实处于无外网隔离状态；不支持核验或未启用无外网时失败关闭。"""
    if not await check_compute_network_deny_satisfied(compute):
        raise SandboxConfigurationError(
            "当前沙箱实例不满足无外网能力约束（network_enabled=False），拒绝执行"
        )


async def connect_backend_instance(
    backend: ComputeBackend,
    instance_id: str,
    *,
    provisioned_contract: ProvisionedSandboxContract | None = None,
    mount_plan: MountPlan | None = None,
) -> ComputeInstance | None:
    """向后兼容调用 ComputeBackend.connect，自动透传 provisioned_contract 与 mount_plan。"""
    connect_fn = backend.connect
    try:
        sig = inspect.signature(connect_fn)
        params = sig.parameters
        accepts_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        kwargs: dict[str, Any] = {}
        if accepts_varkw or "provisioned_contract" in params:
            kwargs["provisioned_contract"] = provisioned_contract
        if accepts_varkw or "mount_plan" in params:
            kwargs["mount_plan"] = mount_plan
    except (TypeError, ValueError):
        kwargs = {}
    return await connect_fn(instance_id, **kwargs)


_connect_backend_instance = connect_backend_instance


async def _create_backend_compute(
    backend: ComputeBackend,
    *,
    mount_plan: MountPlan,
    ttl_seconds: int,
    provisioning_identity: ProvisioningIdentity | None = None,
) -> ComputeInstance:
    caps = require_backend_capabilities(backend)
    validate_mount_plan_against_capabilities(mount_plan, caps)
    return await backend.provision(
        mount_plan,
        provisioning_identity,
        ttl_seconds=ttl_seconds,
    )


def _is_remote_created_recent(created_at: object, *, now_naive: datetime, stale_seconds: int) -> bool:
    if not isinstance(created_at, datetime):
        return False
    if created_at.tzinfo is not None:
        age = (datetime.now(timezone.utc) - created_at.astimezone(timezone.utc)).total_seconds()
        return age < stale_seconds
    age = (now_naive - created_at).total_seconds()
    return age < stale_seconds


async def commit_workspace_merge_outcome_in_tx(
    db: AsyncSession,
    *,
    scope_key: str | None = None,
    intent_id: str | None = None,
    child_run_id: str | None = None,
    checkpoint_id: str | None = None,
    parent_run_id: str | None = None,
    lease_epoch: int | None = None,
    merge_attempt_token: str | None = None,
    require_attempt_token_match: bool = False,
    merged_paths: Sequence[str] = (),
    conflict_paths: Sequence[tuple[str, str] | Sequence[str]] = (),
    skipped_paths: Sequence[str] = (),
    artifact_ids: Sequence[str] = (),
    parent_version: int | None = None,
    expected_workspace_version: int | None = None,
    manifest_sha256: str | None = None,
    node_id: str | None = None,
    snapshot_storage_key: str | None = None,
    snapshot_sha256: str | None = None,
    snapshot_bytes: int | None = None,
    hibernate_lease: bool = False,
    committed: bool | None = None,
    declared_output_paths_value: dict[str, Any] | list[str] | None = None,
    increment_attempts: bool = False,
    create_lease_scope: SandboxScope | None = None,
    lease_provider: str | None = None,
    now: datetime | None = None,
) -> tuple[SandboxLease | None, WorkspaceMergeIntent | None]:
    """工作区合并结果与 WAL 前滚恢复的唯一权威数据库提交入口。

    核心不变量：
    - `(SandboxLease.workspace_version, SandboxLease.workspace_manifest_sha256, SandboxLease.workspace_node_id)`
      （及无持久卷场景的 `snapshot_storage_key/sha256/bytes`）为不可拆分版本元组：
      仅当意图未达 `merged` 且尝试令牌有效且 `parent_version > int(lease.workspace_version or 0)` 时原子整体推进；
    - 当指定 `expected_workspace_version` 时，若锁内 `lease.workspace_version` 已变化则抛 `WorkspaceVersionConflictError`，
      严禁用过期基线生成的快照覆盖并发合并结果；
    - 严格按 `intent_id` 或精确 `(child_run_id, checkpoint_id)` 匹配 `WorkspaceMergeIntent`（禁止 `__completed__` 模糊回退）；
    - `WorkspaceMergeIntent.state == "merged"` 为严格不可逆终态，重复提交零版本递增、零快照覆盖。
    """
    ts = now or shanghai_now(naive=True)

    intent: WorkspaceMergeIntent | None = None
    cleaned_intent_id = (intent_id or "").strip()
    if cleaned_intent_id:
        intent = await db.scalar(
            select(WorkspaceMergeIntent)
            .where(
                WorkspaceMergeIntent.id == cleaned_intent_id,
                WorkspaceMergeIntent.is_deleted == 0,
            )
            .with_for_update()
        )
        if intent is not None and child_run_id and intent.child_run_id != child_run_id:
            intent = None
    elif child_run_id:
        ckpt_key = (checkpoint_id or "").strip()[:128] or "__completed__"
        intent = await db.scalar(
            select(WorkspaceMergeIntent)
            .where(
                WorkspaceMergeIntent.child_run_id == child_run_id,
                WorkspaceMergeIntent.checkpoint_id == ckpt_key,
                WorkspaceMergeIntent.is_deleted == 0,
            )
            .with_for_update()
        )

    effective_scope_key = scope_key or (intent.target_scope_key if intent is not None else None)
    already_merged = intent is not None and intent.state == "merged"
    token_rejected = False
    if intent is not None and not already_merged:
        if require_attempt_token_match and merge_attempt_token is not None:
            if intent.state != "merging" or intent.merge_attempt_token != merge_attempt_token:
                token_rejected = True

    lease: SandboxLease | None = None
    if effective_scope_key and not token_rejected and not already_merged:
        lease = await db.scalar(
            select(SandboxLease)
            .where(SandboxLease.scope_key == effective_scope_key)
            .with_for_update()
        )
        if expected_workspace_version is not None:
            locked_version = int(lease.workspace_version or 0) if lease is not None else 0
            if locked_version != int(expected_workspace_version):
                raise WorkspaceVersionConflictError(
                    f"父工作区版本冲突：期望 {expected_workspace_version}，实际 {locked_version}",
                    expected_version=int(expected_workspace_version),
                    actual_version=locked_version,
                )
        if lease is None:
            if create_lease_scope is not None and lease_provider and parent_version is not None and int(parent_version) > 0:
                lease = SandboxLease(
                    tenant_id=create_lease_scope.tenant_id,
                    scope_key=effective_scope_key,
                    owner_id=create_lease_scope.owner_id,
                    session_id=create_lease_scope.session_id,
                    provider=lease_provider,
                    sandbox_id=None,
                    state=SandboxLeaseState.HIBERNATED,
                    snapshot_storage_key=snapshot_storage_key,
                    snapshot_sha256=snapshot_sha256,
                    snapshot_bytes=int(snapshot_bytes or 0) if snapshot_storage_key else 0,
                    last_active_at=ts,
                    idle_expires_at=None,
                    workspace_version=int(parent_version),
                    workspace_node_id=node_id,
                    workspace_manifest_sha256=str(manifest_sha256) if manifest_sha256 else None,
                )
                db.add(lease)
                await db.flush()
        elif lease.state == SandboxLeaseState.DESTROYED:
            if (
                create_lease_scope is not None
                and lease_provider
                and parent_version is not None
                and int(parent_version) > int(lease.workspace_version or 0)
            ):
                lease.provider = lease_provider
                lease.sandbox_id = None
                lease.state = SandboxLeaseState.HIBERNATED
                lease.provisioning_token = None
                lease.provisioning_started_at = None
                lease.last_active_at = ts
                lease.idle_expires_at = None
                lease.workspace_version = int(parent_version)
                lease.workspace_manifest_sha256 = str(manifest_sha256) if manifest_sha256 else None
                if snapshot_storage_key is not None:
                    lease.snapshot_storage_key = snapshot_storage_key
                    lease.snapshot_sha256 = snapshot_sha256
                    lease.snapshot_bytes = int(snapshot_bytes or 0)
                if node_id is not None:
                    lease.workspace_node_id = node_id
        else:
            if hibernate_lease and lease.state == SandboxLeaseState.ACTIVE and lease.sandbox_id:
                raise SandboxExecutionError(
                    RunCallFailure.REMOTE_ERROR,
                    "合并期间父工作区沙箱已重新激活，请重试合并",
                )
            if parent_version is not None and int(parent_version) > int(lease.workspace_version or 0):
                lease.workspace_version = int(parent_version)
                lease.workspace_manifest_sha256 = str(manifest_sha256) if manifest_sha256 else None
                if snapshot_storage_key is not None:
                    lease.snapshot_storage_key = snapshot_storage_key
                    lease.snapshot_sha256 = snapshot_sha256
                    lease.snapshot_bytes = int(snapshot_bytes or 0)
                if hibernate_lease:
                    lease.state = SandboxLeaseState.HIBERNATED
                    lease.sandbox_id = None
                if node_id is not None:
                    lease.workspace_node_id = node_id
                lease.last_active_at = ts

    if intent is not None and not already_merged and not token_rejected:
        if parent_run_id is not None:
            intent.parent_run_id = str(parent_run_id)
        if lease_epoch is not None:
            intent.child_lease_epoch = int(lease_epoch)
        if declared_output_paths_value is not None:
            intent.declared_output_paths = declared_output_paths_value
        if increment_attempts:
            intent.attempts = max(0, int(intent.attempts or 0)) + 1
        intent.state = "merged"
        intent.merge_attempt_token = None
        intent.merging_started_at = None
        intent.next_retry_at = None
        intent.merged_paths = [str(p) for p in merged_paths]
        intent.conflict_paths = [
            [str(pair[0]), str(pair[1])]
            for pair in conflict_paths
            if len(pair) >= 2
        ]
        intent.skipped_paths = [str(p) for p in skipped_paths]
        normalized_arts = [str(a) for a in artifact_ids]
        if normalized_arts or not intent.artifact_ids:
            intent.artifact_ids = normalized_arts
        if parent_version is not None:
            intent.result_parent_version = int(parent_version)
        if manifest_sha256:
            intent.result_parent_manifest_sha256 = str(manifest_sha256)
        intent.committed = bool(committed) if committed is not None else bool(merged_paths or conflict_paths)
        intent.last_error = None
        intent.merged_at = ts
        intent.version = max(1, int(intent.version or 1)) + 1
        intent.update_time = ts

    await db.flush()
    return lease, intent


class SandboxSessionManager:
    def __init__(
        self,
        *,
        backend: ComputeBackend | None = None,
        settings: AppSettings | None = None,
        owns_backend: bool = True,
    ) -> None:
        self._settings = settings if settings is not None else AppSettings()
        self._backend = backend if backend is not None else resolve_default_sandbox_backend(self._settings)
        self._owns_backend = owns_backend
        # 句柄严格绑定在活跃 Run 上：close_run 释放本地 HTTP 客户端，不保留跨 Run 永久连接池缓存
        self._ephemeral_instances: dict[str, ComputeInstance] = {}
        self._run_handles: dict[str, ManagedSandboxHandle] = {}
        self._run_contexts: dict[str, tuple[async_sessionmaker[AsyncSession], AppSettings, SandboxScope, AgentRun]] = {}
        self._run_skill_revision: dict[str, int] = {}
        self._run_recorded_output_paths: dict[str, set[str]] = {}
        # 引用计数的进程内租约锁：最后一个持有者释放后自动 pop，避免长运行进程字典膨胀
        self._scope_locks: dict[str, tuple[asyncio.Lock, int]] = {}
        self._path_locks = WorkspacePathLockRegistry()
        self._admission_lock = asyncio.Lock()

    def recorded_output_paths_for_run(self, run_id: str) -> set[str]:
        """返回同一 Run 内由 FileSystem 与 move/delete 工具共享的 /workspace/output/ 变更追踪集合。"""
        return self._run_recorded_output_paths.setdefault(run_id, set())

    @property
    def path_lock_registry(self) -> WorkspacePathLockRegistry:
        return self._path_locks

    def has_active_run(self, run_id: str) -> bool:
        return run_id in self._run_handles

    def has_storage_run(self, run_id: str) -> bool:
        """判断当前进程内该运行是否已通过本地存储平面写入或登记过工作区上下文。"""
        return run_id in self._run_contexts

    def has_active_compute_sandbox(self, scope_key: str) -> bool:
        """判断当前进程内是否存在指向该 scope_key 的活跃计算沙箱实例。"""
        return any(handle.scope.scope_key == scope_key for handle in self._run_handles.values())

    def register_storage_run(
        self,
        run: AgentRun,
        *,
        sessions: async_sessionmaker[AsyncSession],
        settings: AppSettings,
        scope: SandboxScope,
    ) -> None:
        """登记仅使用本地存储平面的运行上下文，确保终态可触发 isolated 增量回流与清理。"""
        self._run_contexts.setdefault(run.id, (sessions, settings, scope, run))

    async def resolve_virtual_inputs(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        extra_input_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """零容器解析当前运行映射到 /input 的只读产物元数据字典。"""
        active_settings = settings if settings is not None else self._settings
        items = await resolve_sandbox_input_artifacts(
            sessions,
            run,
            max_input_bytes=active_settings.code_sandbox.max_input_bytes,
            extra_input_ids=extra_input_ids,
        )
        return dict(items)

    async def resolve_skill_mounts(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings | None = None,
    ) -> dict[str, SandboxSkillMount]:
        """零容器解析当前运行激活的只读 /skills 挂载目录映射。"""
        skill_loader = _SANDBOX_SKILL_MOUNT_LOADER.get()
        if skill_loader is None:
            return {}
        active_settings = settings if settings is not None else self._settings
        mounts = await skill_loader(sessions, run.id, run.owner_id, active_settings)
        return {mount.name: mount for mount in mounts}

    def resolve_run_mount_plan(
        self,
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        delegation_workspace_mode: str | None = None,
        skill_mounts: Sequence[SandboxSkillMount] = (),
        input_bytes: int = 0,
        network_deny_override: bool | None = None,
        scope: SandboxScope | None = None,
    ) -> MountPlan:
        """为指定运行解析权威 MountPlan（同时作为沙箱挂载与工具授权的唯一真相源）。"""
        active = settings if settings is not None else self._settings
        resolved_scope = scope if scope is not None else resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        caps = getattr(self._backend, "capabilities", None)
        resolved_caps = caps if isinstance(caps, BackendCapabilities) else None
        return resolve_mount_plan(
            tenant_id=resolved_scope.tenant_id,
            scope_key=resolved_scope.scope_key,
            workspace_mode=getattr(run, "workspace_mode", None),
            delegation_workspace_mode=delegation_workspace_mode,
            settings=active.code_sandbox,
            workspace_source_scope_key=resolved_scope.readonly_source_scope_key,
            skill_mounts=skill_mounts,
            input_bytes=input_bytes,
            run_timeout_seconds=getattr(run, "tool_timeout_seconds", None),
            persistent=resolved_scope.persistent,
            has_parent_fork=resolved_scope.parent_scope_key is not None,
            backend_capabilities=resolved_caps,
            network_deny_override=network_deny_override,
        )

    async def ensure_storage_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        scope: SandboxScope,
        *,
        commit_result: WorkspaceCommitResult | None = None,
    ) -> int:
        """纯存储平面首次写入时幂等登记 HIBERNATED(sandbox_id=None) 账本行，同步版本与本地卷节点亲和性。"""
        now = shanghai_now(naive=True)
        persistent_ws = bool(getattr(self._backend, "supports_persistent_workspace_volumes", False))
        node_id = (commit_result.node_id if commit_result is not None else None) or (
            current_sandbox_node_id() if persistent_ws else None
        )
        local_version = commit_result.version if commit_result is not None else None
        local_manifest = commit_result.manifest_sha256 if commit_result is not None else None
        if local_version is None and persistent_ws:
            resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
            if callable(resolver):
                ws_dir = resolver(scope.scope_key)
                if isinstance(ws_dir, Path):
                    meta = await asyncio.to_thread(read_workspace_meta_sync, ws_dir)
                    local_version = int(meta.get("version") or 0)
                    if meta.get("manifest_sha256"):
                        local_manifest = str(meta["manifest_sha256"])
                    if meta.get("node_id"):
                        node_id = str(meta["node_id"])
        for _ in range(2):
            try:
                async with sessions.begin() as db:
                    lease = await db.scalar(
                        select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key).with_for_update()
                    )
                    if lease is None:
                        lease = SandboxLease(
                            tenant_id=scope.tenant_id,
                            scope_key=scope.scope_key,
                            owner_id=scope.owner_id,
                            session_id=scope.session_id,
                            provider=self._backend.backend_name,
                            sandbox_id=None,
                            state=SandboxLeaseState.HIBERNATED,
                            last_active_at=now,
                            idle_expires_at=None,
                            workspace_version=int(local_version or 0),
                            workspace_node_id=node_id,
                            workspace_manifest_sha256=local_manifest or None,
                        )
                        db.add(lease)
                        await db.flush()
                    elif lease.state == SandboxLeaseState.DESTROYED:
                        lease.provider = self._backend.backend_name
                        lease.sandbox_id = None
                        lease.state = SandboxLeaseState.HIBERNATED
                        lease.provisioning_token = None
                        lease.provisioning_started_at = None
                        lease.last_active_at = now
                        lease.idle_expires_at = None
                        if local_version is not None:
                            lease.workspace_version = int(local_version)
                        if node_id is not None:
                            lease.workspace_node_id = node_id
                        lease.workspace_manifest_sha256 = local_manifest or None
                    else:
                        recorded_ver = int(lease.workspace_version or 0)
                        if recorded_ver > 0 and (local_version is None or int(local_version) < recorded_ver):
                            raise WorkspaceUnrecoverableError(
                                f"持久化工作区 {scope.scope_key} 账本拒绝版本回退：账本版本 v{recorded_ver}，"
                                f"本地待写入版本 v{0 if local_version is None else int(local_version)}，拒绝覆盖账本"
                            )
                        if lease.state == SandboxLeaseState.HIBERNATED:
                            lease.last_active_at = now
                        if local_version is not None and int(local_version) > recorded_ver:
                            lease.workspace_version = int(local_version)
                            if node_id is not None:
                                lease.workspace_node_id = node_id
                            lease.workspace_manifest_sha256 = local_manifest or None
                        elif recorded_ver == 0:
                            if local_version is not None:
                                lease.workspace_version = int(local_version)
                            if node_id is not None:
                                lease.workspace_node_id = node_id
                            if local_manifest:
                                lease.workspace_manifest_sha256 = local_manifest
                    return int(lease.id)
            except IntegrityError:
                continue
        raise RuntimeError("登记纯存储平面沙箱账本失败")

    async def _sync_rolled_forward_merge_journal_to_db(
        self,
        sessions: async_sessionmaker[AsyncSession],
        scope: SandboxScope,
        recovery: MergeJournalRecoveryResult,
        *,
        node_id: str,
    ) -> None:
        """将未结清 .yp-merge-journal.json 前滚补写的结果经单一权威入口同步至 SandboxLease 与 WorkspaceMergeIntent。"""
        receipt = recovery.receipt or {}
        now = shanghai_now(naive=True)
        merged_paths = [str(p) for p in (receipt.get("merged_paths") or ()) if isinstance(p, str)]
        raw_conflicts = receipt.get("conflict_paths")
        conflict_paths = [
            (str(pair[0]), str(pair[1]))
            for pair in (raw_conflicts if isinstance(raw_conflicts, list) else ())
            if isinstance(pair, (list, tuple)) and len(pair) >= 2
        ]
        skipped_paths = [str(p) for p in (receipt.get("skipped_paths") or ()) if isinstance(p, str)]
        artifact_ids = [str(a) for a in (receipt.get("artifact_ids") or ()) if isinstance(a, str)]

        async def _apply() -> None:
            async with sessions.begin() as db:
                await commit_workspace_merge_outcome_in_tx(
                    db,
                    scope_key=scope.scope_key,
                    intent_id=recovery.intent_id,
                    child_run_id=recovery.run_id,
                    checkpoint_id=recovery.checkpoint_id,
                    parent_run_id=recovery.parent_run_id,
                    merge_attempt_token=recovery.merge_attempt_token,
                    require_attempt_token_match=False,
                    merged_paths=merged_paths,
                    conflict_paths=conflict_paths,
                    skipped_paths=skipped_paths,
                    artifact_ids=artifact_ids,
                    parent_version=recovery.parent_version,
                    manifest_sha256=recovery.manifest_sha256 or None,
                    node_id=node_id,
                    committed=bool(receipt.get("committed")),
                    now=now,
                )

        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(scope.tenant_id):
                await _apply()
        else:
            await _apply()

    async def verify_persistent_volume_recoverable(
        self,
        sessions: async_sessionmaker[AsyncSession],
        scope: SandboxScope,
        *,
        allow_snapshot_restore: bool = False,
    ) -> bool:
        """校验本地持久化卷版本、节点亲和性与内容摘要：未通过校验且无合法恢复来源时立即报不可恢复。

        返回 True 表示本地持久卷已直接满足账本契约，False 表示本地卷落后/不一致但存在远端快照可供恢复（仅 allow_snapshot_restore=True 时允许）。
        """
        if not scope.persistent or scope.workspace_readonly:
            return True
        if not bool(getattr(self._backend, "supports_persistent_workspace_volumes", False)):
            return True
        resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
        if not callable(resolver):
            return True
        ws_dir = resolver(scope.scope_key)
        if not isinstance(ws_dir, Path):
            return True
        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(scope.tenant_id):
                async with sessions() as db:
                    lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
        else:
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
        cur_node = current_sandbox_node_id()
        if lease is None or lease.state == SandboxLeaseState.DESTROYED:
            # 即使尚无活跃租约行，若磁盘存在未结清合并预写日志也必须先核验/前滚
            recovery = await asyncio.to_thread(recover_workspace_merge_journal_sync, ws_dir)
            if recovery.status == "rolled_forward":
                await self._sync_rolled_forward_merge_journal_to_db(sessions, scope, recovery, node_id=cur_node)
            return True
        committed_ver = int(getattr(lease, "workspace_version", 0) or 0)
        recorded_node = getattr(lease, "workspace_node_id", None)
        recorded_manifest = getattr(lease, "workspace_manifest_sha256", None)
        snapshot_key = lease.snapshot_storage_key
        # 仅在静态休眠态强制比对全量文件摘要；活跃态容器可能正在执行写入但仍严格校验版本与节点归属
        check_manifest = lease.state == SandboxLeaseState.HIBERNATED
        journal_recovery = await asyncio.to_thread(
            recover_workspace_merge_journal_sync,
            ws_dir,
            committed_ver=committed_ver,
            recorded_manifest=recorded_manifest if check_manifest else None,
        )
        if journal_recovery.status == "rolled_forward":
            await self._sync_rolled_forward_merge_journal_to_db(sessions, scope, journal_recovery, node_id=cur_node)
            if journal_recovery.parent_version is not None and int(journal_recovery.parent_version) > committed_ver:
                committed_ver = int(journal_recovery.parent_version)
                recorded_manifest = journal_recovery.manifest_sha256 or None
                recorded_node = cur_node
        if committed_ver <= 0 and not recorded_node and not recorded_manifest:
            return True
        # 若存在已验证非目标文件无篡改的部分合并日志，豁免因日志在途目标文件导致的整体清单偏差，交由重试合并继续结算
        effective_check_manifest = check_manifest and journal_recovery.status != "partial"
        valid, reason, _local_ver, _local_manifest = await asyncio.to_thread(
            _validate_local_volume_against_ledger_sync,
            ws_dir,
            committed_ver=committed_ver,
            recorded_node=recorded_node,
            recorded_manifest=recorded_manifest,
            cur_node=cur_node,
            check_manifest=effective_check_manifest,
        )
        if valid:
            return True
        if allow_snapshot_restore and snapshot_key:
            return False
        raise WorkspaceUnrecoverableError(
            f"持久化工作区 {scope.scope_key} 不可恢复：{reason or '本地卷与账本不一致'}"
            f"（账本版本 v{committed_ver}，归属节点 {recorded_node or 'unknown'}，当前节点 {cur_node}），"
            "拒绝使用过期本地目录或空目录覆盖已提交版本"
        )

    async def ensure_isolated_workspace_forked(
        self,
        scope: SandboxScope,
        settings: AppSettings | None = None,
        *,
        ancestor_scopes: Sequence[SandboxScope] = (),
    ) -> Path | None:
        """对带 parent_scope_key 的 isolated 子代理工作区按祖先链自顶向下执行幂等 Fork-from-Parent 基线克隆。"""
        if not scope.parent_scope_key:
            return None
        resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
        if not callable(resolver):
            return None
        active = settings if settings is not None else self._settings
        for anc in ancestor_scopes:
            if not anc.parent_scope_key:
                continue
            anc_parent_dir = resolver(anc.parent_scope_key)
            anc_child_dir = resolver(anc.scope_key)
            if isinstance(anc_parent_dir, Path) and isinstance(anc_child_dir, Path):
                await fork_workspace_from_parent(
                    parent_dir=anc_parent_dir,
                    child_dir=anc_child_dir,
                    max_workspace_bytes=active.code_sandbox.workspace_max_bytes,
                    max_workspace_files=active.code_sandbox.workspace_max_files,
                )
        parent_dir = resolver(scope.parent_scope_key)
        child_dir = resolver(scope.scope_key)
        if not isinstance(parent_dir, Path) or not isinstance(child_dir, Path):
            return None
        await fork_workspace_from_parent(
            parent_dir=parent_dir,
            child_dir=child_dir,
            max_workspace_bytes=active.code_sandbox.workspace_max_bytes,
            max_workspace_files=active.code_sandbox.workspace_max_files,
        )
        return child_dir

    @asynccontextmanager
    async def _acquire_scope_lock(self, scope_key: str, *, redis_enabled: bool) -> AsyncGenerator[None, None]:
        lock, refs = self._scope_locks.get(scope_key, (None, 0))
        if lock is None:
            lock = asyncio.Lock()
        self._scope_locks[scope_key] = (lock, refs + 1)
        try:
            async with lock:
                redis_client = None
                redis_key = f"yp:lock:sandbox:{scope_key}"
                redis_token = uuid4().hex
                acquired_redis = False
                if redis_enabled:
                    try:
                        redis_client = await get_redis_pool()
                    except Exception as exc:
                        logger.warning("沙箱分布式租约锁不可用，降级为进程内锁：{}", type(exc).__name__)
                        redis_client = None
                if redis_client is not None:
                    deadline = time.monotonic() + _REDIS_SCOPE_LOCK_WAIT_SECONDS
                    while True:
                        try:
                            ok = await redis_client.set(
                                redis_key,
                                redis_token,
                                nx=True,
                                ex=_REDIS_SCOPE_LOCK_TTL_SECONDS,
                            )
                        except Exception as exc:
                            logger.warning("沙箱分布式租约锁异常，降级为进程内锁：{}", type(exc).__name__)
                            redis_client = None
                            break
                        if ok:
                            acquired_redis = True
                            break
                        if time.monotonic() >= deadline:
                            raise SandboxExecutionError(
                                RunCallFailure.REMOTE_ERROR,
                                "获取会话沙箱锁超时，请稍后重试",
                            )
                        await asyncio.sleep(0.05)
                try:
                    yield
                finally:
                    if acquired_redis and redis_client is not None:
                        with suppress(Exception):
                            await redis_client.eval(_REDIS_UNLOCK_LUA, 1, redis_key, redis_token)  # ty: ignore[invalid-await]
        finally:
            cur = self._scope_locks.get(scope_key)
            if cur is not None:
                cur_lock, cur_refs = cur
                if cur_refs <= 1:
                    self._scope_locks.pop(scope_key, None)
                else:
                    self._scope_locks[scope_key] = (cur_lock, cur_refs - 1)

    def notify_run_skill_activated(self, run_id: str) -> None:
        """通知沙箱管理器当前 Run 激活了新的 Skill，下次沙箱操作将按哈希差量水合 /skills。"""
        self._run_skill_revision[run_id] = self._run_skill_revision.get(run_id, 0) + 1

    def run_skill_revision(self, run_id: str) -> int:
        """读取当前 Run 的 Skill 水合版本号，供短 TTL 句柄缓存判定是否需要重新水合。"""
        return self._run_skill_revision.get(run_id, 0)

    @property
    def backend(self) -> ComputeBackend:
        return self._backend

    async def acquire_for_run(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        extra_input_ids: Sequence[str] = (),
        hydrate: bool = True,
        delegation_workspace_mode: str | None = None,
        mount_plan: MountPlan | None = None,
    ) -> ManagedSandboxHandle:
        active_settings = settings if settings is not None else self._settings
        ttl_seconds = max(60, active_settings.code_sandbox.idle_ttl_seconds)
        now_mono = time.monotonic()
        scope_chain = await resolve_sandbox_scope_chain_for_run(
            sessions,
            run,
            delegation_workspace_mode=delegation_workspace_mode,
        )
        scope = scope_chain[-1]
        ancestor_scopes = scope_chain[:-1]
        caps = require_backend_capabilities(self._backend)
        native_skill_mounts = caps.supports_native_skill_mounts
        persistent_ws_volumes = caps.supports_persistent_workspace_volumes
        skill_loader = _SANDBOX_SKILL_MOUNT_LOADER.get()
        desired_skill_mounts: list[SandboxSkillMount] = (
            list(await skill_loader(sessions, run.id, run.owner_id, active_settings))
            if hydrate and skill_loader is not None
            else []
        )
        desired_mount_hashes = {f"skill_mount:{m.name}": m.content_hash for m in desired_skill_mounts}
        preloaded_inputs: Sequence[tuple[str, Any]] | None = None
        if hydrate or active_settings.code_sandbox.heavy_input_threshold_bytes > 0:
            preloaded_inputs = await resolve_sandbox_input_artifacts(
                sessions,
                run,
                max_input_bytes=active_settings.code_sandbox.max_input_bytes,
                extra_input_ids=extra_input_ids,
            )
        run_input_bytes = (
            sum(int(art.byte_size or 0) for _, art in preloaded_inputs)
            if preloaded_inputs is not None
            else 0
        )
        effective_mount_plan = (
            mount_plan
            if mount_plan is not None
            else self.resolve_run_mount_plan(
                run,
                active_settings,
                delegation_workspace_mode=delegation_workspace_mode,
                skill_mounts=desired_skill_mounts,
                input_bytes=run_input_bytes,
                scope=scope,
            )
        )
        validate_mount_plan_against_capabilities(effective_mount_plan, caps)
        require_network_deny = bool(
            effective_mount_plan.network_deny or active_settings.code_sandbox.enable_network_deny_policy
        )
        required_contract = ProvisionedSandboxContract.from_mount_plan(
            tenant_id=scope.tenant_id,
            owner_id=scope.owner_id,
            scope_key=scope.scope_key,
            workspace_readonly=scope.workspace_readonly,
            mount_plan=effective_mount_plan,
            skill_mount_hashes=desired_mount_hashes if native_skill_mounts else None,
            require_network_deny=require_network_deny,
        )
        max_allowed_cpus = float(active_settings.code_sandbox.platform_max_cpus)
        max_allowed_memory_mib = int(active_settings.code_sandbox.platform_max_memory_mib)
        max_ws_bytes = max(MAX_WORKSPACE_BYTES, int(active_settings.code_sandbox.workspace_max_bytes))
        max_ws_files = max(MAX_WORKSPACE_FILES, int(active_settings.code_sandbox.workspace_max_files))
        check_skill_mounts = bool(native_skill_mounts and hydrate)
        rebuild_export = _VerifiedRebuildWorkspaceExport()
        old_compute_to_destroy: ComputeInstance | None = None
        old_compute_connected_fresh = False
        force_rebuild = False
        staged_rebuild_snapshot: tuple[str, str, int] | None = None
        staged_snapshot_persisted_in_db = False

        try:
            async with self._acquire_scope_lock(scope.scope_key, redis_enabled=active_settings.run.redis_enabled):
                cached_handle = self._run_handles.get(run.id)
                if cached_handle is not None:
                    # 轻量核对 DB 租约活性，避免外部销毁会话后继续复用失效句柄
                    async with sessions() as db:
                        row = (
                            await db.execute(
                                select(
                                    SandboxLease.state,
                                    SandboxLease.sandbox_id,
                                    SandboxLease.provisioned_contract_json,
                                ).where(SandboxLease.id == cached_handle.lease_id)
                            )
                        ).first()
                    if row is None or row[0] != SandboxLeaseState.ACTIVE or row[1] != cached_handle.compute.instance_id:
                        self._run_handles.pop(run.id, None)
                        await _release_backend_client(self._backend, cached_handle.compute)
                        cached_handle = None
                    else:
                        cached_contract = cached_handle.provisioned_contract or ProvisionedSandboxContract.from_dict(
                            row[2] if isinstance(row[2], Mapping) else None
                        )
                        if cached_contract is None:
                            cached_contract = await _try_derive_verified_contract_from_runtime(
                                cached_handle.compute,
                                tenant_id=scope.tenant_id,
                                owner_id=scope.owner_id,
                                scope_key=scope.scope_key,
                                check_skill_mounts=check_skill_mounts,
                            )
                        cached_net_ok = (
                            True
                            if not require_network_deny
                            else await _check_compute_network_deny_satisfied(cached_handle.compute)
                        )
                        # 历史无契约租约且后端无法证明真实规格时，必须 fail-closed 判定 reusable=False，禁止按默认档推测放行
                        contract_ok = (
                            cached_contract.is_reusable_for(
                                required_contract,
                                max_allowed_cpus=max_allowed_cpus,
                                max_allowed_memory_mib=max_allowed_memory_mib,
                                check_skill_mounts=check_skill_mounts,
                            )
                            if cached_contract is not None
                            else False
                        )
                        if not contract_ok or not cached_net_ok:
                            logger.info(
                                "已缓存沙箱实例不满足当前执行契约或缺少可验证契约，进入 8 步安全重建 "
                                "scope={} old_cpus={} max_cpus={} old_mem={} max_mem={} net_ok={}",
                                scope.scope_key,
                                cached_contract.cpus if cached_contract is not None else None,
                                max_allowed_cpus,
                                cached_contract.memory_mib if cached_contract is not None else None,
                                max_allowed_memory_mib,
                                cached_net_ok,
                            )
                            # 步骤 1：立即从可用缓存摘除旧实例（隔离撤权，不再接受 execute）
                            old_handle = self._run_handles.pop(run.id, None)
                            if self._ephemeral_instances.get(run.id) is cached_handle.compute:
                                self._ephemeral_instances.pop(run.id, None)
                            del old_handle
                            # 步骤 2：非持久卷模式下先导出并做 tar/SHA-256 完整性校验；失败严禁销毁旧实例
                            if not persistent_ws_volumes:
                                rebuild_export = await _export_and_verify_workspace_for_rebuild(
                                    cached_handle.storage,
                                    max_bytes=max_ws_bytes,
                                    max_files=max_ws_files,
                                )
                            old_compute_to_destroy = cached_handle.compute
                            old_compute_connected_fresh = False
                            cached_handle = None
                            force_rebuild = True
                        elif now_mono - cached_handle.last_renewed_at >= LEASE_RENEW_THROTTLE_SECONDS:
                            try:
                                await _renew_backend_instance(self._backend, cached_handle.compute, ttl_seconds)
                                now = shanghai_now(naive=True)
                                await self._touch_active_lease(sessions, cached_handle.lease_id, now, now + timedelta(seconds=ttl_seconds))
                                cached_handle.last_renewed_at = now_mono
                            except Exception:
                                self._run_handles.pop(run.id, None)
                                await _release_backend_client(self._backend, cached_handle.compute)
                                cached_handle = None
                    if cached_handle is not None:
                        if hydrate:
                            await self._hydrate_handle(
                                sessions,
                                run,
                                cached_handle,
                                active_settings,
                                extra_input_ids=extra_input_ids,
                                skill_mounts=desired_skill_mounts,
                                preloaded_inputs=preloaded_inputs,
                            )
                        return cached_handle

                lease: SandboxLease | None = None
                wait_deadline = time.monotonic() + _HIBERNATING_WAIT_SECONDS
                stale_retry_count = 0
                provisioning_stale_seconds = max(
                    30,
                    int(active_settings.code_sandbox.provisioning_stale_seconds),
                )
                while True:
                    async with sessions() as db:
                        lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
                    if lease is not None and lease.state == SandboxLeaseState.HIBERNATING:
                        stale_before = shanghai_now(naive=True) - timedelta(seconds=_HIBERNATING_STALE_SECONDS)
                        reclaim_ts = lease.reclaim_started_at or lease.update_time
                        if reclaim_ts is not None and reclaim_ts <= stale_before:
                            recovery_outcome = await _hibernate_single_lease(
                                sessions,
                                lease_id=lease.id,
                                backend=self._backend,
                                settings=active_settings,
                                exclude_run_id=run.id,
                                allow_stale_hibernating_before=stale_before,
                            )
                            if recovery_outcome == "export_failed":
                                raise SandboxExecutionError(
                                    RunCallFailure.REMOTE_ERROR,
                                    "会话沙箱超时休眠快照保存失败，已保留原实例以防数据丢失，请稍后重试",
                                )
                            if recovery_outcome in ("hibernated", "destroyed"):
                                continue
                            # skipped_busy / skipped：严格遵守等待期限与指数退避，杜绝高频查库空转
                            remaining_wait = wait_deadline - time.monotonic()
                            if remaining_wait <= 0:
                                raise SandboxExecutionError(
                                    RunCallFailure.REMOTE_ERROR,
                                    "会话沙箱正忙于其他活跃运行或休眠接管，请稍后重试",
                                )
                            backoff = min(remaining_wait, min(1.0, 0.15 * (2 ** min(stale_retry_count, 3))))
                            stale_retry_count += 1
                            await asyncio.sleep(backoff)
                            continue
                        if time.monotonic() < wait_deadline:
                            await asyncio.sleep(0.15)
                            continue
                        raise SandboxExecutionError(
                            RunCallFailure.REMOTE_ERROR,
                            "会话沙箱正在休眠保存快照，请稍后重试",
                        )
                    if lease is not None and lease.state == SandboxLeaseState.PROVISIONING:
                        prov_stale_before = shanghai_now(naive=True) - timedelta(seconds=provisioning_stale_seconds)
                        started_at = lease.provisioning_started_at or lease.update_time
                        if started_at is None or started_at <= prov_stale_before:
                            break
                        if time.monotonic() < wait_deadline:
                            await asyncio.sleep(0.15)
                            continue
                        raise SandboxExecutionError(
                            RunCallFailure.REMOTE_ERROR,
                            "会话沙箱正在预创建中，请稍后重试",
                        )
                    break

                existing_id = lease.sandbox_id if lease is not None and lease.state == SandboxLeaseState.ACTIVE else None
                snapshot_key = lease.snapshot_storage_key if lease is not None else None
                snapshot_sha = lease.snapshot_sha256 if lease is not None else None
                synced_inputs = dict(lease.synced_inputs or {}) if lease is not None and lease.state == SandboxLeaseState.ACTIVE else {}

                compute: ComputeInstance | None = None
                storage: WorkspaceStorage | None = None
                active_contract: ProvisionedSandboxContract = required_contract
                effective_ws_scope = scope.readonly_source_scope_key or scope.scope_key
                if existing_id and not force_rebuild and not rebuild_export.has_archive:
                    existing_contract = ProvisionedSandboxContract.from_dict(
                        lease.provisioned_contract_json
                        if lease is not None and isinstance(lease.provisioned_contract_json, Mapping)
                        else None
                    )
                    compute = await _connect_backend_instance(
                        self._backend,
                        existing_id,
                        provisioned_contract=existing_contract,
                        mount_plan=effective_mount_plan,
                    )
                    if compute is not None:
                        storage = _open_backend_storage(
                            self._backend,
                            compute,
                            scope_key=effective_ws_scope,
                            lock_registry=self._path_locks,
                        )
                        if existing_contract is None and lease is not None:
                            existing_contract = await _try_derive_verified_contract_from_runtime(
                                compute,
                                tenant_id=int(lease.tenant_id),
                                owner_id=int(lease.owner_id),
                                scope_key=str(lease.scope_key),
                                check_skill_mounts=check_skill_mounts,
                            )
                        try:
                            reconnect_net_ok = (
                                True
                                if not require_network_deny
                                else await _check_compute_network_deny_satisfied(compute)
                            )
                        except BaseException:
                            await _release_backend_client(self._backend, compute)
                            raise
                        # 历史无契约租约且后端无法证明真实 CPU/内存/网络/挂载时，严禁按默认标准档推测放行
                        reconnect_ok = (
                            existing_contract.is_reusable_for(
                                required_contract,
                                max_allowed_cpus=max_allowed_cpus,
                                max_allowed_memory_mib=max_allowed_memory_mib,
                                check_skill_mounts=check_skill_mounts,
                            )
                            if existing_contract is not None
                            else False
                        )
                        if not reconnect_ok or not reconnect_net_ok:
                            logger.info(
                                "重连活跃沙箱不满足执行契约或缺少可验证契约，进入 8 步安全重建 "
                                "scope={} lease_id={} old_cpus={} max_cpus={} old_mem={} max_mem={} net_ok={}",
                                scope.scope_key,
                                lease.id if lease is not None else None,
                                existing_contract.cpus if existing_contract is not None else None,
                                max_allowed_cpus,
                                existing_contract.memory_mib if existing_contract is not None else None,
                                max_allowed_memory_mib,
                                reconnect_net_ok,
                            )
                            # 步骤 1：隔离撤权（不入缓存、不接受 execute）
                            self._run_handles.pop(run.id, None)
                            # 步骤 2：非持久卷模式下先导出并做 tar/SHA-256 完整性校验；失败严禁销毁旧实例
                            if not persistent_ws_volumes:
                                try:
                                    rebuild_export = await _export_and_verify_workspace_for_rebuild(
                                        storage,
                                        max_bytes=max_ws_bytes,
                                        max_files=max_ws_files,
                                    )
                                except BaseException:
                                    await _release_backend_client(self._backend, compute)
                                    raise
                            old_compute_to_destroy = compute
                            old_compute_connected_fresh = True
                            compute = None
                            storage = None
                        else:
                            if existing_contract is not None:
                                active_contract = existing_contract
                            with suppress(Exception):
                                await _renew_backend_instance(self._backend, compute, ttl_seconds)

                if compute is None:
                    synced_inputs = _skill_mount_entries(desired_skill_mounts) if native_skill_mounts else {}
                    resource_spec: SandboxResourceSpec = effective_mount_plan.resource_spec
                    local_volume_valid = True
                    if persistent_ws_volumes and scope.persistent and not scope.workspace_readonly:
                        local_volume_valid = await self.verify_persistent_volume_recoverable(
                            sessions,
                            scope,
                            allow_snapshot_restore=True,
                        )
                    if scope.parent_scope_key and persistent_ws_volumes:
                        await self.ensure_isolated_workspace_forked(
                            scope,
                            active_settings,
                            ancestor_scopes=ancestor_scopes,
                        )
                    elif (
                        (scope.parent_scope_key or (scope.workspace_readonly and scope.readonly_source_scope_key))
                        and not persistent_ws_volumes
                        and not snapshot_key
                        and not rebuild_export.has_archive
                    ):
                        source_key = scope.parent_scope_key or scope.readonly_source_scope_key
                        if source_key:
                            fork_file, fork_bytes = await self._export_parent_workspace_for_fork(
                                sessions,
                                parent_scope_key=source_key,
                                settings=active_settings,
                            )
                            rebuild_export = _VerifiedRebuildWorkspaceExport(
                                archive_file=fork_file,
                                archive_bytes=fork_bytes,
                            )

                    # 步骤 2.5：持久化非卷安全重建且工作区非空时，在 _reserve_provisioning_lease 清空 sandbox_id 前先落盘暂存快照至对象存储，
                    # 确保进入 PROVISIONING 后的任意瞬间遭遇 SIGKILL 均可从 DB 指针零丢失恢复。
                    if (
                        old_compute_to_destroy is not None
                        and scope.persistent
                        and not persistent_ws_volumes
                        and rebuild_export.has_archive
                        and rebuild_export.file_manifest
                        and rebuild_export.archive_sha256
                        and rebuild_export.archive_size > 0
                    ):
                        staging_key = uuid4().hex
                        try:
                            if rebuild_export.archive_file is not None and rebuild_export.archive_file.is_file():
                                await store_blob(
                                    staging_key,
                                    rebuild_export.archive_file,
                                    namespace=SANDBOX_BLOB_NAMESPACE,
                                    settings=active_settings.artifact,
                                )
                            elif rebuild_export.archive_bytes:
                                await write_bytes_blob(
                                    staging_key,
                                    rebuild_export.archive_bytes,
                                    namespace=SANDBOX_BLOB_NAMESPACE,
                                    settings=active_settings.artifact,
                                )
                            await verify_blob_integrity(
                                staging_key,
                                expected_sha256=rebuild_export.archive_sha256,
                                expected_size=rebuild_export.archive_size,
                                namespace=SANDBOX_BLOB_NAMESPACE,
                                settings=active_settings.artifact,
                            )
                            staged_rebuild_snapshot = (
                                staging_key,
                                rebuild_export.archive_sha256,
                                rebuild_export.archive_size,
                            )
                        except Exception as exc:
                            with suppress(Exception):
                                await delete_blob(
                                    staging_key,
                                    namespace=SANDBOX_BLOB_NAMESPACE,
                                    settings=active_settings.artifact,
                                )
                            raise WorkspaceUnrecoverableError(
                                f"安全重建前持久化暂存快照失败（已保留原实例以防数据丢失）：{type(exc).__name__}"
                            ) from exc

                    # 步骤 3：Write-Ahead 硬准入与预写账本（同事务原子落盘 PROVISIONING + 暂存快照元数据 + 单调代次与不可逆归属标记）
                    reserved_lease_id, prov_token, prov_identity = await self._reserve_provisioning_lease(
                        sessions,
                        scope=scope,
                        settings=active_settings,
                        staging_snapshot=staged_rebuild_snapshot,
                    )
                    if staged_rebuild_snapshot is not None:
                        staged_snapshot_persisted_in_db = True
                    logger.info(
                        "创建会话沙箱 scope={} lease_id={} gen={} profile={} cpus={} memory_mib={} input_bytes={}",
                        scope.scope_key,
                        reserved_lease_id,
                        prov_identity.generation,
                        resource_spec.profile,
                        resource_spec.cpus,
                        resource_spec.memory_mib,
                        run_input_bytes,
                    )
                    created_compute: ComputeInstance | None = None
                    created_storage: WorkspaceStorage | None = None
                    migrated_legacy_snapshot = False
                    restored_local_manifest: str | None = None
                    activated = False
                    try:
                        # 步骤 4：在 DB 事务外按统一 MountPlan + ProvisioningIdentity 创建新契约计算实例
                        created_compute = await _create_backend_compute(
                            self._backend,
                            mount_plan=effective_mount_plan,
                            ttl_seconds=ttl_seconds,
                            provisioning_identity=prov_identity,
                        )
                        created_storage = _open_backend_storage(
                            self._backend,
                            created_compute,
                            scope_key=effective_ws_scope,
                            lock_registry=self._path_locks,
                        )
                        # 步骤 5 & 6：导入已验证归档并核验恢复后逐文件摘要一致
                        if rebuild_export.archive_file is not None:
                            try:
                                if rebuild_export.archive_sha256:
                                    cur_sha, _ = await asyncio.to_thread(_hash_snapshot_file_sync, rebuild_export.archive_file)
                                    if cur_sha != rebuild_export.archive_sha256:
                                        raise ValueError("重建临时归档文件校验和失配")
                                import_from_file: Any = getattr(created_storage, "import_snapshot_tar_from_file", None)
                                if callable(import_from_file):
                                    await import_from_file(rebuild_export.archive_file)
                                else:
                                    archive_bytes = await asyncio.to_thread(rebuild_export.archive_file.read_bytes)
                                    await created_storage.import_snapshot_tar(archive_bytes)
                                if rebuild_export.file_manifest or (old_compute_to_destroy is not None and not persistent_ws_volumes):
                                    await _verify_restored_workspace_manifest(
                                        created_storage,
                                        rebuild_export.file_manifest,
                                        max_bytes=max_ws_bytes,
                                        max_files=max_ws_files,
                                    )
                            except WorkspaceUnrecoverableError:
                                raise
                            except Exception as exc:
                                logger.warning("重建沙箱恢复工作区失败，拒绝激活空工作区 scope={} err={}", scope.scope_key, type(exc).__name__)
                                raise WorkspaceUnrecoverableError(
                                    f"重建沙箱恢复工作区失败（拒绝激活空工作区）：{type(exc).__name__}"
                                ) from exc
                        elif rebuild_export.archive_bytes:
                            try:
                                if rebuild_export.archive_sha256:
                                    if hashlib.sha256(rebuild_export.archive_bytes).hexdigest() != rebuild_export.archive_sha256:
                                        raise ValueError("重建内存归档校验和失配")
                                await created_storage.import_snapshot_tar(rebuild_export.archive_bytes)
                                if rebuild_export.file_manifest or (old_compute_to_destroy is not None and not persistent_ws_volumes):
                                    await _verify_restored_workspace_manifest(
                                        created_storage,
                                        rebuild_export.file_manifest,
                                        max_bytes=max_ws_bytes,
                                        max_files=max_ws_files,
                                    )
                            except WorkspaceUnrecoverableError:
                                raise
                            except Exception as exc:
                                logger.warning("重建沙箱恢复工作区失败，拒绝激活空工作区 scope={} err={}", scope.scope_key, type(exc).__name__)
                                raise WorkspaceUnrecoverableError(
                                    f"重建沙箱恢复工作区失败（拒绝激活空工作区）：{type(exc).__name__}"
                                ) from exc
                        elif old_compute_to_destroy is not None and not persistent_ws_volumes:
                            await _verify_restored_workspace_manifest(
                                created_storage,
                                {},
                                max_bytes=max_ws_bytes,
                                max_files=max_ws_files,
                            )
                        elif snapshot_key:
                            ws_host_dir = created_storage.workspace_dir
                            need_restore = (
                                (not persistent_ws_volumes)
                                or (not local_volume_valid)
                                or (
                                    not await asyncio.to_thread(
                                        _has_workspace_files,
                                        ws_host_dir if isinstance(ws_host_dir, Path) else None,
                                    )
                                )
                            )
                            if need_restore:
                                try:
                                    if persistent_ws_volumes and isinstance(ws_host_dir, Path):
                                        await asyncio.to_thread(_clear_workspace_dir_contents_sync, ws_host_dir)
                                    await _restore_workspace_snapshot_blob(
                                        created_storage,
                                        snapshot_key=snapshot_key,
                                        snapshot_sha=snapshot_sha,
                                        max_bytes=max(MAX_WORKSPACE_BYTES, active_settings.code_sandbox.workspace_max_bytes),
                                        settings=active_settings,
                                    )
                                    if persistent_ws_volumes and isinstance(ws_host_dir, Path):
                                        restored_manifest, restored_outputs = await asyncio.to_thread(
                                            compute_workspace_manifest_sync,
                                            ws_host_dir,
                                        )
                                        restored_ver = max(1, int(getattr(lease, "workspace_version", 0) or 0))
                                        await asyncio.to_thread(
                                            sync_workspace_meta_sync,
                                            ws_host_dir,
                                            version=restored_ver,
                                            node_id=current_sandbox_node_id(),
                                            manifest_sha256=restored_manifest,
                                            output_paths=restored_outputs,
                                        )
                                        restored_local_manifest = restored_manifest
                                    migrated_legacy_snapshot = persistent_ws_volumes
                                except Exception as exc:
                                    logger.warning("恢复工作区快照失败，保留旧快照并中止激活 scope={} err={}", scope.scope_key, type(exc).__name__)
                                    raise WorkspaceUnrecoverableError(
                                        f"工作区快照恢复失败（已保留旧快照，拒绝激活空工作区）：{type(exc).__name__}"
                                    ) from None

                        if scope.workspace_readonly and not persistent_ws_volumes:
                            await _seal_backend_readonly(self._backend, created_compute)
                        if require_network_deny:
                            await assert_compute_network_deny_satisfied(created_compute)

                        # 步骤 7：短事务 CAS 激活 PROVISIONING -> ACTIVE（复核同代次、当前 Attempt 与远端实例 ID）
                        now = shanghai_now(naive=True)
                        expires_at = now + timedelta(seconds=ttl_seconds)
                        activated = await self._activate_provisioning_lease(
                            sessions,
                            lease_id=reserved_lease_id,
                            prov_token=prov_token,
                            identity=prov_identity,
                            run=run,
                            compute=created_compute,
                            has_workspace_dir=created_storage.workspace_dir is not None,
                            synced_inputs=synced_inputs,
                            provisioned_contract=required_contract,
                            now=now,
                            expires_at=expires_at,
                        )
                        if not activated:
                            raise SandboxExecutionError(
                                RunCallFailure.REMOTE_ERROR,
                                "会话沙箱预创建租约 CAS 激活冲突，已销毁孤儿实例",
                            )
                        compute = created_compute
                        storage = created_storage
                        active_contract = required_contract
                        lease_id = reserved_lease_id
                    except BaseException:
                        if not activated:
                            preserved_snap: tuple[str, str, int] | None = None
                            if (
                                not staged_snapshot_persisted_in_db
                                and old_compute_to_destroy is not None
                                and scope.persistent
                                and rebuild_export.has_archive
                                and rebuild_export.archive_sha256
                                and rebuild_export.archive_size > 0
                            ):
                                with suppress(Exception):
                                    backup_key = uuid4().hex
                                    if rebuild_export.archive_file is not None and rebuild_export.archive_file.is_file():
                                        await store_blob(
                                            backup_key,
                                            rebuild_export.archive_file,
                                            namespace=SANDBOX_BLOB_NAMESPACE,
                                            settings=active_settings.artifact,
                                        )
                                        preserved_snap = (
                                            backup_key,
                                            rebuild_export.archive_sha256,
                                            rebuild_export.archive_size,
                                        )
                                    elif rebuild_export.archive_bytes:
                                        await write_bytes_blob(
                                            backup_key,
                                            rebuild_export.archive_bytes,
                                            namespace=SANDBOX_BLOB_NAMESPACE,
                                            settings=active_settings.artifact,
                                        )
                                        preserved_snap = (
                                            backup_key,
                                            rebuild_export.archive_sha256,
                                            rebuild_export.archive_size,
                                        )
                            with suppress(Exception):
                                await asyncio.shield(
                                    self._rollback_provisioning_lease(
                                        sessions,
                                        lease_id=reserved_lease_id,
                                        prov_token=prov_token,
                                        identity=prov_identity,
                                        scope=scope,
                                        compute=created_compute,
                                        settings=active_settings,
                                        preserved_snapshot=preserved_snap,
                                    )
                                )
                        raise

                    # 步骤 8：仅在新契约实例 CAS 激活且恢复核验成功后，才安全销毁旧实例并清理重建暂存快照
                    if old_compute_to_destroy is not None:
                        old_to_kill = old_compute_to_destroy
                        old_compute_to_destroy = None
                        with suppress(Exception):
                            await old_to_kill.destroy()

                    if staged_rebuild_snapshot is not None and staged_snapshot_persisted_in_db:
                        staging_key = staged_rebuild_snapshot[0]
                        cleared_staging_meta = False
                        try:
                            with system_cross_tenant_scope("sandbox_cleanup_rebuild_staging"):
                                async with sessions.begin() as db:
                                    lease_row = await db.scalar(
                                        select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update()
                                    )
                                    if (
                                        lease_row is not None
                                        and lease_row.state == SandboxLeaseState.ACTIVE
                                        and int(lease_row.provisioning_generation or 0) == prov_identity.generation
                                        and lease_row.snapshot_storage_key == staging_key
                                    ):
                                        lease_row.snapshot_storage_key = None
                                        lease_row.snapshot_sha256 = None
                                        lease_row.snapshot_bytes = 0
                                        cleared_staging_meta = True
                        except Exception as exc:
                            logger.warning(
                                "激活后清理重建暂存快照元数据失败（已保留生效实例） lease_id={} err={}",
                                lease_id,
                                type(exc).__name__,
                            )
                        if cleared_staging_meta:
                            with suppress(Exception):
                                await delete_blob(
                                    staging_key,
                                    namespace=SANDBOX_BLOB_NAMESPACE,
                                    settings=active_settings.artifact,
                                )
                            if snapshot_key and snapshot_key != staging_key and not migrated_legacy_snapshot:
                                with suppress(Exception):
                                    await delete_blob(
                                        snapshot_key,
                                        namespace=SANDBOX_BLOB_NAMESPACE,
                                        settings=active_settings.artifact,
                                    )

                    # 激活后的收尾清理：严格位于激活事务外，任何清理异常绝不允许回滚或销毁已生效实例
                    if migrated_legacy_snapshot and snapshot_key:
                        try:
                            async with sessions.begin() as db:
                                lease_row = await db.get(SandboxLease, lease_id)
                                if (
                                    lease_row is not None
                                    and lease_row.state == SandboxLeaseState.ACTIVE
                                    and int(lease_row.provisioning_generation or 0) == prov_identity.generation
                                    and lease_row.snapshot_storage_key == snapshot_key
                                ):
                                    lease_row.snapshot_storage_key = None
                                    lease_row.snapshot_sha256 = None
                                    lease_row.snapshot_bytes = 0
                                    if persistent_ws_volumes:
                                        lease_row.workspace_node_id = current_sandbox_node_id()
                                        if restored_local_manifest:
                                            lease_row.workspace_manifest_sha256 = restored_local_manifest
                        except Exception as exc:
                            logger.warning(
                                "激活后清理旧快照元数据失败（已保留生效实例） lease_id={} err={}",
                                lease_id,
                                type(exc).__name__,
                            )
                        else:
                            with suppress(Exception):
                                await delete_blob(
                                    snapshot_key,
                                    namespace=SANDBOX_BLOB_NAMESPACE,
                                    settings=active_settings.artifact,
                                )
                else:
                    now = shanghai_now(naive=True)
                    expires_at = now + timedelta(seconds=ttl_seconds)
                    lease_id = await self._persist_active_lease(
                        sessions,
                        scope=scope,
                        compute=compute,
                        synced_inputs=synced_inputs,
                        provisioned_contract=active_contract,
                        now=now,
                        expires_at=expires_at,
                    )

                assert storage is not None
                if not scope.persistent:
                    self._ephemeral_instances[run.id] = compute
                handle = ManagedSandboxHandle(
                    lease_id=lease_id,
                    scope=scope,
                    compute=compute,
                    storage=storage,
                    synced_inputs=synced_inputs,
                    last_renewed_at=now_mono,
                    provisioned_contract=active_contract,
                )
                self._run_handles[run.id] = handle
                self._run_contexts[run.id] = (sessions, active_settings, scope, run)
                if hydrate:
                    await self._hydrate_handle(
                        sessions,
                        run,
                        handle,
                        active_settings,
                        extra_input_ids=extra_input_ids,
                        skill_mounts=desired_skill_mounts,
                        preloaded_inputs=preloaded_inputs,
                    )
                return handle
        finally:
            if staged_rebuild_snapshot is not None and not staged_snapshot_persisted_in_db:
                with suppress(Exception):
                    await delete_blob(
                        staged_rebuild_snapshot[0],
                        namespace=SANDBOX_BLOB_NAMESPACE,
                        settings=active_settings.artifact,
                    )
            if old_compute_to_destroy is not None and old_compute_connected_fresh:
                await _release_backend_client(self._backend, old_compute_to_destroy)
            if rebuild_export.archive_file is not None:
                with suppress(OSError):
                    await asyncio.to_thread(rebuild_export.archive_file.unlink, True)

    async def _export_parent_workspace_for_fork(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        parent_scope_key: str,
        settings: AppSettings,
    ) -> tuple[Path | None, bytes | None]:
        """无共享卷模式下，尝试从父作用域活跃容器或休眠快照拉取工作区基线供 isolated 子代理克隆。"""
        async with sessions() as db:
            parent_lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == parent_scope_key))
        if parent_lease is None:
            return None, None
        if parent_lease.state == SandboxLeaseState.ACTIVE and parent_lease.sandbox_id:
            parent_compute = None
            with suppress(Exception):
                parent_compute = await self._backend.connect(parent_lease.sandbox_id)
            if parent_compute is not None:
                try:
                    parent_storage = _open_backend_storage(
                        self._backend,
                        parent_compute,
                        scope_key=parent_scope_key,
                        lock_registry=self._path_locks,
                    )
                    return await _export_workspace_for_rebuild(parent_storage)
                except Exception as exc:
                    logger.warning("无卷模式克隆父活跃工作区失败 parent={} err={}", parent_scope_key, type(exc).__name__)
                    return None, None
                finally:
                    await _release_backend_client(self._backend, parent_compute)
        if parent_lease.snapshot_storage_key:
            with suppress(Exception):
                archive = await read_blob(
                    parent_lease.snapshot_storage_key,
                    max_bytes=max(MAX_WORKSPACE_BYTES, settings.code_sandbox.workspace_max_bytes),
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )
                if not parent_lease.snapshot_sha256 or hashlib.sha256(archive).hexdigest() == parent_lease.snapshot_sha256:
                    return None, archive
        return None, None

    async def _reserve_provisioning_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        scope: SandboxScope,
        settings: AppSettings,
        staging_snapshot: tuple[str, str, int] | None = None,
    ) -> tuple[int, str, ProvisioningIdentity]:
        """Write-Ahead 硬并发准入闸门：短事务保留租约并原子递增创建代次号，生成不可逆远端归属标记。"""
        max_active = int(settings.code_sandbox.max_active_containers)
        admission_wait_seconds = max(0.0, float(settings.code_sandbox.admission_wait_seconds))
        prov_token = uuid4().hex
        deployment_id = str(getattr(self._backend, "deployment_id", "") or "").strip() or current_deployment_id(
            settings.code_sandbox
        )
        deadline = time.monotonic() + admission_wait_seconds
        in_flight_states = (
            SandboxLeaseState.PROVISIONING,
            SandboxLeaseState.ACTIVE,
            SandboxLeaseState.HIBERNATING,
        )

        while True:
            evict_candidates: list[tuple[int, str]] = []
            excess = 0
            async with self._admission_lock:
                with system_cross_tenant_scope("sandbox_admission"):
                    for _ in range(2):
                        try:
                            async with sessions.begin() as db:
                                bind = db.bind
                                if bind is not None and bind.dialect.name == "postgresql":
                                    await db.execute(text("SELECT pg_advisory_xact_lock(hashtext('sandbox_global_admission'))"))
                                in_flight_count = int(
                                    (
                                        await db.scalar(
                                            select(func.count(SandboxLease.id)).where(
                                                SandboxLease.state.in_(in_flight_states),
                                                SandboxLease.scope_key != scope.scope_key,
                                            )
                                        )
                                    )
                                    or 0
                                )
                                if max_active <= 0 or in_flight_count < max_active:
                                    now = shanghai_now(naive=True)
                                    lease = await db.scalar(
                                        select(SandboxLease)
                                        .where(SandboxLease.scope_key == scope.scope_key)
                                        .with_for_update()
                                    )
                                    if lease is None:
                                        next_generation = 1
                                        lease = SandboxLease(
                                            tenant_id=scope.tenant_id,
                                            scope_key=scope.scope_key,
                                            owner_id=scope.owner_id,
                                            session_id=scope.session_id,
                                            provider=self._backend.backend_name,
                                            sandbox_id=None,
                                            state=SandboxLeaseState.PROVISIONING,
                                            provisioning_token=prov_token,
                                            provisioning_started_at=now,
                                            provisioning_generation=next_generation,
                                            resource_marker=None,
                                            reclaim_token=None,
                                            reclaim_started_at=None,
                                            last_active_at=now,
                                            idle_expires_at=None,
                                            snapshot_storage_key=staging_snapshot[0] if staging_snapshot is not None else None,
                                            snapshot_sha256=staging_snapshot[1] if staging_snapshot is not None else None,
                                            snapshot_bytes=int(staging_snapshot[2]) if staging_snapshot is not None else 0,
                                        )
                                        db.add(lease)
                                        await db.flush()
                                    else:
                                        if int(lease.tenant_id) != int(scope.tenant_id):
                                            raise SandboxExecutionError(
                                                RunCallFailure.PERMISSION_DENIED,
                                                "跨租户沙箱租约冲突，拒绝复用其他租户账本行",
                                            )
                                        next_generation = int(lease.provisioning_generation or 0) + 1
                                        lease.provider = self._backend.backend_name
                                        lease.sandbox_id = None
                                        lease.state = SandboxLeaseState.PROVISIONING
                                        lease.provisioning_token = prov_token
                                        lease.provisioning_started_at = now
                                        lease.provisioning_generation = next_generation
                                        lease.reclaim_token = None
                                        lease.reclaim_started_at = None
                                        lease.last_active_at = now
                                        lease.idle_expires_at = None
                                        if staging_snapshot is not None:
                                            lease.snapshot_storage_key = staging_snapshot[0]
                                            lease.snapshot_sha256 = staging_snapshot[1]
                                            lease.snapshot_bytes = int(staging_snapshot[2])
                                    lease_id = int(lease.id)
                                    marker = build_creation_marker(
                                        deployment_id=deployment_id,
                                        lease_id=lease_id,
                                        generation=next_generation,
                                        provisioning_token=prov_token,
                                    )
                                    lease.resource_marker = marker
                                    identity = ProvisioningIdentity(
                                        deployment_id=deployment_id,
                                        tenant_id=int(scope.tenant_id),
                                        lease_id=lease_id,
                                        generation=next_generation,
                                        creation_marker=marker,
                                        scope_key=scope.scope_key,
                                    )
                                    return lease_id, prov_token, identity

                                excess = in_flight_count - max_active + 1
                                evict_candidates = [
                                    (int(row[0]), str(row[1]))
                                    for row in (
                                        await db.execute(
                                            select(SandboxLease.id, SandboxLease.scope_key)
                                            .where(
                                                SandboxLease.state == SandboxLeaseState.ACTIVE,
                                                SandboxLease.scope_key != scope.scope_key,
                                            )
                                            .order_by(SandboxLease.last_active_at.asc(), SandboxLease.id.asc())
                                        )
                                    ).all()
                                ]
                                break
                        except IntegrityError:
                            continue

            # 锁外按 LRU 驱逐非忙碌空闲沙箱
            local_busy_scopes = {h.scope.scope_key for h in self._run_handles.values()}
            evicted = 0
            with system_cross_tenant_scope("sandbox_admission"):
                for cand_lease_id, cand_scope_key in evict_candidates:
                    if evicted >= excess:
                        break
                    if cand_scope_key in local_busy_scopes:
                        continue
                    outcome = await _hibernate_single_lease(
                        sessions,
                        lease_id=cand_lease_id,
                        backend=self._backend,
                        settings=settings,
                        require_expired_before=None,
                    )
                    if outcome in {"hibernated", "destroyed"}:
                        evicted += 1
                        logger.info(
                            "活跃沙箱达上限，LRU 回收空闲实例 scope={} outcome={} max_active={}",
                            cand_scope_key,
                            outcome,
                            max_active,
                        )
            if evicted > 0:
                continue

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SandboxExecutionError(
                    RunCallFailure.RATE_LIMITED,
                    f"计算沙箱并发已达全局硬上限（{max_active}），请稍后重试",
                )
            await asyncio.sleep(min(0.5, remaining))

    async def _activate_provisioning_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        lease_id: int,
        prov_token: str,
        identity: ProvisioningIdentity,
        run: AgentRun | None,
        compute: ComputeInstance,
        has_workspace_dir: bool,
        synced_inputs: dict[str, dict[str, str | int]],
        now: datetime,
        expires_at: datetime,
        provisioned_contract: ProvisionedSandboxContract | None = None,
    ) -> bool:
        """短事务 CAS 激活：复核同一代次、临时握手令牌、不可逆归属摘要、远端实例 ID 与活跃 Attempt 写围栏。"""
        remote_sid = str(getattr(compute, "instance_id", "") or "").strip()
        if not remote_sid:
            return False
        with system_cross_tenant_scope("sandbox_activate"):
            async with sessions.begin() as db:
                lease = await db.scalar(
                    select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update()
                )
                if (
                    lease is None
                    or int(lease.tenant_id) != int(identity.tenant_id)
                    or lease.state != SandboxLeaseState.PROVISIONING
                    or lease.provisioning_token != prov_token
                    or int(lease.provisioning_generation or 0) != identity.generation
                    or lease.resource_marker != identity.creation_marker
                ):
                    return False
                if run is not None and getattr(run, "lease_token", None):
                    current_run = await db.get(AgentRun, run.id)
                    if (
                        current_run is None
                        or int(current_run.tenant_id) != int(run.tenant_id)
                        or current_run.state != RunState.RUNNING
                        or current_run.lease_token != run.lease_token
                        or int(current_run.lease_epoch or 0) != int(run.lease_epoch or 0)
                    ):
                        return False
                lease.provider = self._backend.backend_name
                lease.sandbox_id = remote_sid
                lease.state = SandboxLeaseState.ACTIVE
                # 清除仅用于创建握手的临时 token；持久保留 provisioning_generation 与 resource_marker 供 GC 核验
                lease.provisioning_token = None
                lease.provisioning_started_at = None
                lease.reclaim_token = None
                lease.reclaim_started_at = None
                lease.synced_inputs = synced_inputs
                if provisioned_contract is not None:
                    lease.provisioned_contract_json = provisioned_contract.to_dict()
                lease.last_active_at = now
                lease.idle_expires_at = expires_at
                if has_workspace_dir:
                    lease.workspace_node_id = current_sandbox_node_id()
                return True

    async def _rollback_provisioning_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        lease_id: int,
        prov_token: str,
        identity: ProvisioningIdentity,
        scope: SandboxScope,
        compute: ComputeInstance | None,
        settings: AppSettings,
        preserved_snapshot: tuple[str, str, int] | None = None,
    ) -> None:
        """失败尝试回滚：先短事务核对并更新账本（不持行锁做远端 I/O），再仅销毁可证明由本次代次创建且未合法激活的实例。"""
        persistent_ws_volumes = bool(getattr(self._backend, "supports_persistent_workspace_volumes", False))
        resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
        ws_dir = resolver(scope.scope_key) if (persistent_ws_volumes and callable(resolver)) else None
        has_local_ws = isinstance(ws_dir, Path) and await asyncio.to_thread(_has_workspace_files, ws_dir)

        ledger_active_sid: str | None = None
        was_legitimately_activated = False
        snapshot_saved = False
        with system_cross_tenant_scope("sandbox_rollback"):
            async with sessions.begin() as db:
                lease = await db.scalar(
                    select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update()
                )
                if lease is not None:
                    if (
                        lease.state == SandboxLeaseState.PROVISIONING
                        and lease.provisioning_token == prov_token
                        and int(lease.provisioning_generation or 0) == identity.generation
                    ):
                        if preserved_snapshot is not None:
                            snap_key, snap_sha, snap_bytes = preserved_snapshot
                            lease.snapshot_storage_key = snap_key
                            lease.snapshot_sha256 = snap_sha
                            lease.snapshot_bytes = int(snap_bytes)
                            snapshot_saved = True
                        keep_hibernated = scope.persistent and (bool(lease.snapshot_storage_key) or has_local_ws)
                        lease.state = SandboxLeaseState.HIBERNATED if keep_hibernated else SandboxLeaseState.DESTROYED
                        lease.sandbox_id = None
                        lease.provisioning_token = None
                        lease.provisioning_started_at = None
                        lease.resource_marker = None
                        lease.reclaim_token = None
                        lease.reclaim_started_at = None
                        lease.idle_expires_at = None
                    elif lease.state in (SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING):
                        ledger_active_sid = lease.sandbox_id
                        if (
                            compute is not None
                            and lease.state == SandboxLeaseState.ACTIVE
                            and lease.sandbox_id == compute.instance_id
                            and int(lease.provisioning_generation or 0) == identity.generation
                            and lease.resource_marker == identity.creation_marker
                        ):
                            was_legitimately_activated = True

        if preserved_snapshot is not None and not snapshot_saved:
            with suppress(Exception):
                await delete_blob(
                    preserved_snapshot[0],
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )

        # 严格在数据库事务外执行远端销毁，绝不持行锁做远端 I/O
        if was_legitimately_activated:
            return
        if compute is not None:
            if not ledger_active_sid or compute.instance_id != ledger_active_sid:
                with suppress(Exception):
                    await compute.destroy()
            return

        cleanup_fn = getattr(self._backend, "cleanup_provisioning_leak", None)
        if callable(cleanup_fn):
            with suppress(Exception):
                await cleanup_fn(identity=identity, active_sandbox_id=ledger_active_sid)

    async def _hydrate_handle(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        handle: ManagedSandboxHandle,
        settings: AppSettings,
        *,
        extra_input_ids: Sequence[str] = (),
        skill_mounts: Sequence[SandboxSkillMount] = (),
        preloaded_inputs: Sequence[tuple[str, Any]] | None = None,
    ) -> None:
        max_input_bytes = settings.code_sandbox.max_input_bytes
        desired_inputs = (
            list(preloaded_inputs)
            if preloaded_inputs is not None
            else await resolve_sandbox_input_artifacts(
                sessions,
                run,
                max_input_bytes=max_input_bytes,
                extra_input_ids=extra_input_ids,
            )
        )
        native_skill_mounts = bool(getattr(self._backend, "supports_native_skill_mounts", False))
        current_skill_rev = self._run_skill_revision.get(run.id, 0)
        need_skill_sync = not native_skill_mounts and handle.hydrated_skill_revision != current_skill_rev and bool(skill_mounts)

        desired_names = {safe_name for safe_name, _ in desired_inputs}
        new_synced = dict(handle.synced_inputs)
        changed = False
        # 多子代理共享会话沙箱时，不删除其他活跃运行的只读 /input 与 /skills 文件（并集挂载防踩踏）；
        # isolated 子代理按 thread_id 拥有独立沙箱，只需核查同 thread_id 下的并发兄弟（正常同一时间至多一个运行）。
        has_concurrent_siblings = False
        if handle.scope.persistent:
            sibling_handles = sum(1 for rid, item in self._run_handles.items() if rid != run.id and item.scope.scope_key == handle.scope.scope_key)
            if sibling_handles > 0:
                has_concurrent_siblings = True
            else:
                is_isolated_sub = run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value
                sibling_filter = (
                    (AgentRun.thread_id == run.thread_id,)
                    if (is_isolated_sub or not handle.scope.session_id)
                    else (
                        AgentRun.session_id == handle.scope.session_id,
                        _uses_session_persistent_workspace_clause(),
                    )
                )
                async with sessions() as db:
                    sibling = await db.scalar(
                        select(AgentRun.id)
                        .where(
                            *sibling_filter,
                            AgentRun.id != run.id,
                            AgentRun.state.in_((RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)),
                        )
                        .limit(1)
                    )
                    has_concurrent_siblings = sibling is not None

        if not has_concurrent_siblings:
            for old_key in list(new_synced.keys()):
                if old_key.startswith(("skill:", "skill_mount:")):
                    continue
                if old_key not in desired_names:
                    await handle.storage.delete_input_file(old_key)
                    del new_synced[old_key]
                    changed = True

        # 对复用容器执行 /input 不可变清单摘要校验，阻断容器内 10001 用户 chmod u+w 跨轮污染或注入非法文件
        needs_reseal = False
        verify_input_fn = getattr(handle.storage, "verify_input_manifest", None)
        if callable(verify_input_fn):
            expected_input_entries = {
                k: v
                for k, v in new_synced.items()
                if not k.startswith(("skill:", "skill_mount:")) and isinstance(v, dict)
            }
            if expected_input_entries or desired_inputs:
                corrupted_names, rogue_names, perms_tampered = await verify_input_fn(expected_input_entries)
                if rogue_names:
                    for rogue_name in rogue_names:
                        with suppress(Exception):
                            await handle.storage.delete_input_file(rogue_name)
                    needs_reseal = True
                if corrupted_names:
                    for bad_name in corrupted_names:
                        if bad_name in new_synced:
                            del new_synced[bad_name]
                            changed = True
                    needs_reseal = True
                if perms_tampered:
                    needs_reseal = True

        mounted_summary: list[dict[str, str | int]] = []
        for safe_name, item in desired_inputs:
            existing = new_synced.get(safe_name)
            if (
                isinstance(existing, dict)
                and existing.get("artifact_id") == item.id
                and existing.get("sha256") == item.sha256
                and existing.get("byte_size") == item.byte_size
            ):
                mounted_summary.append({"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size})
                continue
            try:
                blob = await read_blob(item.storage_key, max_bytes=max_input_bytes, settings=settings.artifact)
            except Exception:
                raise ValueError(f"读取输入文件 {item.filename} 失败") from None
            if len(blob) != item.byte_size or hashlib.sha256(blob).hexdigest() != item.sha256:
                raise ValueError(f"输入文件 {item.filename} 完整性校验失败")
            await handle.storage.write_input_file(safe_name, blob)
            new_synced[safe_name] = {
                "artifact_id": item.id,
                "sha256": item.sha256,
                "byte_size": item.byte_size,
            }
            changed = True
            mounted_summary.append({"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size})

        if needs_reseal:
            reseal_fn = getattr(handle.storage, "reseal_input_permissions", None)
            if callable(reseal_fn):
                with suppress(Exception):
                    await reseal_fn()

        if native_skill_mounts:
            handle.hydrated_skill_revision = current_skill_rev
        elif need_skill_sync:
            walked = await asyncio.to_thread(_walk_skill_mount_files, skill_mounts)
            desired_skill_keys = {f"skill:{rel}" for rel, _, _, _ in walked}
            if not has_concurrent_siblings:
                for old_key in list(new_synced.keys()):
                    if old_key.startswith("skill:") and old_key not in desired_skill_keys:
                        stale_rel = old_key.removeprefix("skill:")
                        with suppress(FileNotFoundError, ValueError, OSError):
                            await handle.storage.delete_skill_file(stale_rel)
                        del new_synced[old_key]
                        changed = True

            pending_files = [
                (f"skill:{rel}", rel, digest, size, data)
                for rel, digest, size, data in walked
                if not (
                    isinstance(existing_skill := new_synced.get(f"skill:{rel}"), dict)
                    and existing_skill.get("sha256") == digest
                    and existing_skill.get("byte_size") == size
                )
            ]
            if pending_files:
                sem = asyncio.Semaphore(8)

                async def _write_one(rel: str, data: bytes) -> None:
                    async with sem:
                        await handle.storage.write_skill_file(rel, data)

                await asyncio.gather(*(_write_one(rel, data) for _, rel, _, _, data in pending_files))
                for sync_key, _, digest, size, _ in pending_files:
                    new_synced[sync_key] = {"sha256": digest, "byte_size": size}
                    changed = True
            handle.hydrated_skill_revision = current_skill_rev

        handle.mounted_inputs = mounted_summary
        if changed:
            merged = await self.save_synced_inputs(
                sessions,
                handle.lease_id,
                new_synced,
                settings.code_sandbox.idle_ttl_seconds,
                merge_only=has_concurrent_siblings,
            )
            handle.synced_inputs = merged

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
        compute: ComputeInstance,
        synced_inputs: dict[str, dict[str, str | int]],
        now,
        expires_at,
        provisioned_contract: ProvisionedSandboxContract | None = None,
    ) -> int:
        contract_payload = provisioned_contract.to_dict() if provisioned_contract is not None else None
        for _ in range(2):
            try:
                async with sessions.begin() as db:
                    lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key).with_for_update())
                    if lease is None:
                        lease = SandboxLease(
                            tenant_id=scope.tenant_id,
                            scope_key=scope.scope_key,
                            owner_id=scope.owner_id,
                            session_id=scope.session_id,
                            provider=self._backend.backend_name,
                            sandbox_id=compute.instance_id,
                            state=SandboxLeaseState.ACTIVE,
                            synced_inputs=synced_inputs,
                            provisioned_contract_json=contract_payload,
                            last_active_at=now,
                            idle_expires_at=expires_at,
                        )
                        db.add(lease)
                        await db.flush()
                    else:
                        lease.provider = self._backend.backend_name
                        lease.sandbox_id = compute.instance_id
                        lease.state = SandboxLeaseState.ACTIVE
                        lease.synced_inputs = synced_inputs
                        if contract_payload is not None and lease.provisioned_contract_json is None:
                            lease.provisioned_contract_json = contract_payload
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
        *,
        merge_only: bool = False,
    ) -> dict[str, dict[str, str | int]]:
        now = shanghai_now(naive=True)
        final_synced = dict(synced_inputs)
        async with sessions.begin() as db:
            lease = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
            if lease is not None and lease.state == SandboxLeaseState.ACTIVE:
                if merge_only and isinstance(lease.synced_inputs, dict):
                    final_synced = {**lease.synced_inputs, **synced_inputs}
                lease.synced_inputs = final_synced
                lease.last_active_at = now
                lease.idle_expires_at = now + timedelta(seconds=max(60, ttl_seconds))
        return final_synced

    async def close_run(self, run_id: str) -> None:
        """释放单次运行持有的计算句柄与临时计算资源；绝不隐式向父工作区回写任何未显式提交的数据。"""
        handle = self._run_handles.pop(run_id, None)
        self._run_skill_revision.pop(run_id, None)
        self._run_recorded_output_paths.pop(run_id, None)
        ephemeral = self._ephemeral_instances.pop(run_id, None)
        run_ctx = self._run_contexts.pop(run_id, None)

        if ephemeral is not None:
            destroyed_via_lease = False
            if handle is not None and run_ctx is not None:
                sessions_factory, active_settings, _, _ = run_ctx
                with suppress(Exception):
                    with system_cross_tenant_scope("sandbox_close_ephemeral"):
                        outcome = await _hibernate_single_lease(
                            sessions_factory,
                            lease_id=handle.lease_id,
                            backend=self._backend,
                            settings=active_settings,
                            require_expired_before=None,
                            exclude_run_id=run_id,
                            compute_hint=ephemeral,
                            storage_hint=handle.storage,
                        )
                        destroyed_via_lease = outcome in {"hibernated", "destroyed"}
            if not destroyed_via_lease:
                with suppress(Exception):
                    await ephemeral.destroy()
            return

        if handle is not None:
            if handle.scope.ephemeral_compute and run_ctx is not None:
                has_local_sibling = any(
                    other.scope.scope_key == handle.scope.scope_key for other in self._run_handles.values()
                )
                if not has_local_sibling:
                    sessions_factory, active_settings, _, _ = run_ctx
                    outcome = "skipped"
                    with suppress(Exception):
                        with system_cross_tenant_scope("sandbox_close_ephemeral_compute"):
                            outcome = await _hibernate_single_lease(
                                sessions_factory,
                                lease_id=handle.lease_id,
                                backend=self._backend,
                                settings=active_settings,
                                require_expired_before=None,
                                exclude_run_id=run_id,
                                compute_hint=handle.compute,
                                storage_hint=handle.storage,
                            )
                    if outcome in {"hibernated", "destroyed"}:
                        return
            await _release_backend_client(self._backend, handle.compute)

    async def aclose(self) -> None:
        handles = list(self._run_handles.values())
        self._run_handles.clear()
        self._run_contexts.clear()
        self._run_skill_revision.clear()
        self._run_recorded_output_paths.clear()
        ephemeral_ids = {inst.instance_id for inst in self._ephemeral_instances.values()}
        for inst in list(self._ephemeral_instances.values()):
            with suppress(Exception):
                await inst.destroy()
        self._ephemeral_instances.clear()
        closed_ids: set[str] = set()
        for handle in handles:
            sid = handle.compute.instance_id
            if sid in ephemeral_ids or sid in closed_ids:
                continue
            closed_ids.add(sid)
            await _release_backend_client(self._backend, handle.compute)
        if self._owns_backend:
            await self._backend.aclose()


async def _is_lease_busy(
    db: AsyncSession,
    lease: SandboxLease,
    *,
    exclude_run_id: str | None = None,
) -> bool:
    active_states = (RunState.RUNNING, RunState.CANCEL_REQUESTED)
    extra_conds = (AgentRun.id != exclude_run_id,) if exclude_run_id else ()
    if ":ro:" in lease.scope_key:
        run_id = lease.scope_key.rsplit(":ro:", 1)[1]
        if run_id:
            busy = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.id == run_id,
                    AgentRun.state.in_(active_states),
                    *extra_conds,
                )
                .limit(1)
            )
            return busy is not None
        return False
    if ":sub:" in lease.scope_key:
        thread_id = lease.scope_key.rsplit(":sub:", 1)[1]
        if thread_id:
            busy = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.thread_id == thread_id,
                    AgentRun.state.in_(active_states),
                    *extra_conds,
                )
                .limit(1)
            )
            return busy is not None
    if lease.session_id:
        busy = await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.session_id == lease.session_id,
                _uses_session_persistent_workspace_clause(),
                AgentRun.state.in_(active_states),
                *extra_conds,
            )
            .limit(1)
        )
        return busy is not None
    if ":thread:" in lease.scope_key:
        thread_id = lease.scope_key.rsplit(":thread:", 1)[1]
        if thread_id:
            busy = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.thread_id == thread_id,
                    AgentRun.state.in_(active_states),
                    *extra_conds,
                )
                .limit(1)
            )
            return busy is not None
    if ":run:" in lease.scope_key:
        run_id = lease.scope_key.split(":run:", 1)[1]
        if run_id:
            busy = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.id == run_id,
                    AgentRun.state.in_(active_states),
                    *extra_conds,
                )
                .limit(1)
            )
            return busy is not None
    return False


async def _hibernate_single_lease(
    sessions: async_sessionmaker[AsyncSession],
    *,
    lease_id: int,
    backend: ComputeBackend,
    settings: AppSettings,
    require_expired_before: datetime | None = None,
    allow_stale_hibernating_before: datetime | None = None,
    exclude_run_id: str | None = None,
    compute_hint: ComputeInstance | None = None,
    storage_hint: WorkspaceStorage | None = None,
) -> Literal["hibernated", "destroyed", "skipped_busy", "export_failed", "skipped"]:
    """单一受守卫休眠与超时 HIBERNATING 接管结算路径：先取 reclaim_token 校验可恢复性，再释放计算实例并 CAS 结算。"""
    claimed_scope: str | None = None
    claimed_persistent = False
    claimed_sandbox_id: str | None = None
    claimed_generation = 0
    claimed_workspace_version = 0
    claimed_workspace_node: str | None = None
    claimed_workspace_manifest: str | None = None
    old_snapshot_key: str | None = None
    reclaim_tok = uuid4().hex
    claim_now = shanghai_now(naive=True)
    async with sessions.begin() as db:
        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
        if row is None:
            return "skipped"
        if row.state == SandboxLeaseState.ACTIVE:
            if require_expired_before is not None and (row.idle_expires_at is None or row.idle_expires_at > require_expired_before):
                return "skipped"
        elif allow_stale_hibernating_before is not None and row.state == SandboxLeaseState.HIBERNATING:
            reclaim_ts = row.reclaim_started_at or row.update_time
            if reclaim_ts is None or reclaim_ts > allow_stale_hibernating_before:
                return "skipped"
        else:
            return "skipped"
        if await _is_lease_busy(db, row, exclude_run_id=exclude_run_id):
            return "skipped_busy"
        row.state = SandboxLeaseState.HIBERNATING
        row.reclaim_token = reclaim_tok
        row.reclaim_started_at = claim_now
        claimed_scope = row.scope_key
        claimed_persistent = _is_persistent_scope_key(row.scope_key, row.session_id)
        claimed_sandbox_id = row.sandbox_id
        claimed_generation = int(row.provisioning_generation or 0)
        claimed_workspace_version = int(row.workspace_version or 0)
        claimed_workspace_node = getattr(row, "workspace_node_id", None)
        claimed_workspace_manifest = getattr(row, "workspace_manifest_sha256", None)
        old_snapshot_key = row.snapshot_storage_key

    new_snapshot_key: str | None = None
    new_snapshot_sha: str | None = None
    new_snapshot_bytes = 0
    verified_version: int | None = None
    verified_manifest_sha: str | None = None
    verified_node_id: str | None = None
    export_failed = False
    snapshot_persisted_in_db = False
    persistent_ws_volumes = bool(getattr(backend, "supports_persistent_workspace_volumes", False))
    if claimed_sandbox_id:
        compute: ComputeInstance | None = None
        storage: WorkspaceStorage | None = None
        if compute_hint is not None and compute_hint.instance_id == claimed_sandbox_id:
            compute = compute_hint
            storage = storage_hint
        else:
            try:
                compute = await backend.connect(claimed_sandbox_id)
            except Exception as exc:
                export_failed = True
                logger.warning(
                    "休眠连接会话沙箱失败，保留租约并延期重试 scope={} err={}",
                    claimed_scope,
                    type(exc).__name__,
                )
        if compute is not None:
            if claimed_persistent and not persistent_ws_volumes:
                try:
                    active_storage = storage or _open_backend_storage(backend, compute, scope_key=claimed_scope)
                    new_snapshot_key, new_snapshot_sha, new_snapshot_bytes = await _export_workspace_snapshot_to_blob(
                        active_storage,
                        settings=settings,
                    )
                    if new_snapshot_key and new_snapshot_sha and new_snapshot_bytes > 0:
                        await verify_blob_integrity(
                            new_snapshot_key,
                            expected_sha256=new_snapshot_sha,
                            expected_size=new_snapshot_bytes,
                            namespace=SANDBOX_BLOB_NAMESPACE,
                            settings=settings.artifact,
                        )
                        verified_version = max(1, claimed_workspace_version + 1)
                        verified_manifest_sha = new_snapshot_sha
                    elif claimed_workspace_version > 0 and not old_snapshot_key:
                        # 账本存在历史版本且无可用旧快照，但导出为空，无法证明持久数据可恢复，拒绝销毁唯一实例
                        raise WorkspaceUnrecoverableError("休眠导出快照为空且无可用历史快照，拒绝销毁计算实例")
                except Exception as exc:
                    export_failed = True
                    if new_snapshot_key:
                        with suppress(Exception):
                            await delete_blob(
                                new_snapshot_key,
                                namespace=SANDBOX_BLOB_NAMESPACE,
                                settings=settings.artifact,
                            )
                        new_snapshot_key = None
                        new_snapshot_sha = None
                        new_snapshot_bytes = 0
                    logger.warning(
                        "休眠导出或校验工作区快照失败，保留活跃容器并延期重试 scope={} err={}",
                        claimed_scope,
                        type(exc).__name__,
                    )
            elif claimed_persistent and persistent_ws_volumes:
                resolver = getattr(backend, "resolve_workspace_host_dir", None)
                ws_dir = resolver(claimed_scope) if (claimed_scope and callable(resolver)) else None
                if isinstance(ws_dir, Path):
                    cur_node = current_sandbox_node_id()
                    valid, reason, local_ver, _local_manifest = await asyncio.to_thread(
                        _validate_local_volume_against_ledger_sync,
                        ws_dir,
                        committed_ver=claimed_workspace_version,
                        recorded_node=claimed_workspace_node,
                        recorded_manifest=claimed_workspace_manifest,
                        cur_node=cur_node,
                        check_manifest=False,
                    )
                    if not valid:
                        export_failed = True
                        logger.warning(
                            "休眠前校验本地持久卷失败（{}），保留计算实例 scope={}",
                            reason,
                            claimed_scope,
                        )
                    else:
                        verified_manifest_sha, verified_outputs = await asyncio.to_thread(compute_workspace_manifest_sync, ws_dir)
                        has_files = await asyncio.to_thread(_has_workspace_files, ws_dir)
                        verified_version = local_ver if local_ver > 0 else (1 if has_files else claimed_workspace_version)
                        verified_node_id = cur_node
                        if verified_version > 0:
                            await asyncio.to_thread(
                                sync_workspace_meta_sync,
                                ws_dir,
                                version=verified_version,
                                node_id=cur_node,
                                manifest_sha256=verified_manifest_sha,
                                output_paths=verified_outputs,
                            )
            if export_failed:
                await _release_backend_client(backend, compute)
            else:
                # 写前预提交（WAL）：销毁远端实例前必须先按 (reclaim_token, provisioning_generation) CAS 持久化已验证的快照/版本引用，
                # 确保销毁后进程崩溃时接管方仍可从账本定位最新快照，同时阻止已失权的旧回收方误删实例或误删唯一快照。
                pre_destroy_cas_ok = True
                if new_snapshot_key or verified_version is not None:
                    async with sessions.begin() as db:
                        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
                        if (
                            row is None
                            or row.state != SandboxLeaseState.HIBERNATING
                            or row.reclaim_token != reclaim_tok
                            or int(row.provisioning_generation or 0) != claimed_generation
                        ):
                            pre_destroy_cas_ok = False
                        else:
                            if new_snapshot_key:
                                row.snapshot_storage_key = new_snapshot_key
                                row.snapshot_sha256 = new_snapshot_sha
                                row.snapshot_bytes = new_snapshot_bytes
                                snapshot_persisted_in_db = True
                            if verified_version is not None and verified_version >= int(row.workspace_version or 0):
                                row.workspace_version = verified_version
                                if verified_manifest_sha:
                                    row.workspace_manifest_sha256 = verified_manifest_sha
                                if verified_node_id:
                                    row.workspace_node_id = verified_node_id
                if not pre_destroy_cas_ok:
                    await _release_backend_client(backend, compute)
                    if new_snapshot_key and not snapshot_persisted_in_db:
                        with suppress(Exception):
                            await delete_blob(
                                new_snapshot_key,
                                namespace=SANDBOX_BLOB_NAMESPACE,
                                settings=settings.artifact,
                            )
                    return "skipped"
                with suppress(Exception):
                    await compute.destroy()

    if export_failed:
        async with sessions.begin() as db:
            row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
            if (
                row is not None
                and row.state == SandboxLeaseState.HIBERNATING
                and row.reclaim_token == reclaim_tok
                and int(row.provisioning_generation or 0) == claimed_generation
            ):
                row.state = SandboxLeaseState.ACTIVE
                row.reclaim_token = None
                row.reclaim_started_at = None
                row.idle_expires_at = shanghai_now(naive=True) + timedelta(seconds=300)
        return "export_failed"

    target_state = SandboxLeaseState.HIBERNATED if claimed_persistent else SandboxLeaseState.DESTROYED
    cas_lost = False
    async with sessions.begin() as db:
        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
        if (
            row is None
            or row.state != SandboxLeaseState.HIBERNATING
            or row.reclaim_token != reclaim_tok
            or int(row.provisioning_generation or 0) != claimed_generation
        ):
            cas_lost = True
        else:
            row.state = target_state
            row.sandbox_id = None
            row.synced_inputs = None
            row.idle_expires_at = None
            row.resource_marker = None
            row.reclaim_token = None
            row.reclaim_started_at = None
            if new_snapshot_key and not snapshot_persisted_in_db:
                row.snapshot_storage_key = new_snapshot_key
                row.snapshot_sha256 = new_snapshot_sha
                row.snapshot_bytes = new_snapshot_bytes
                snapshot_persisted_in_db = True
            if verified_version is not None and verified_version >= int(row.workspace_version or 0):
                row.workspace_version = verified_version
                if verified_manifest_sha:
                    row.workspace_manifest_sha256 = verified_manifest_sha
                if verified_node_id:
                    row.workspace_node_id = verified_node_id
    if cas_lost:
        # 若新快照已通过写前预提交写入账本，绝不可误删该唯一可用快照；仅清理从未落账的孤立临时对象
        if new_snapshot_key and not snapshot_persisted_in_db:
            with suppress(Exception):
                await delete_blob(
                    new_snapshot_key,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )
        return "skipped"
    if new_snapshot_key and old_snapshot_key and old_snapshot_key != new_snapshot_key:
        with suppress(Exception):
            await delete_blob(
                old_snapshot_key,
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=settings.artifact,
            )
    return "hibernated" if target_state == SandboxLeaseState.HIBERNATED else "destroyed"


async def hibernate_expired_sandboxes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    backend: ComputeBackend,
    settings: AppSettings,
    limit: int = 32,
) -> dict[str, int]:
    now = shanghai_now(naive=True)
    stale_hibernating_before = now - timedelta(seconds=_HIBERNATING_STALE_SECONDS)
    counts = {"hibernated": 0, "destroyed": 0, "skipped_busy": 0, "recovered_hibernating": 0, "export_failed": 0}
    with system_cross_tenant_scope("sandbox_hibernate"):
        async with sessions() as db:
            stale_ts_col = func.coalesce(SandboxLease.reclaim_started_at, SandboxLease.update_time)
            stale_hibernating_ids = list(
                (
                    await db.scalars(
                        select(SandboxLease.id)
                        .where(
                            SandboxLease.state == SandboxLeaseState.HIBERNATING,
                            stale_ts_col <= stale_hibernating_before,
                        )
                        .order_by(stale_ts_col)
                        .limit(limit)
                    )
                ).all()
            )
            candidate_ids = list(
                (
                    await db.scalars(
                        select(SandboxLease.id)
                        .where(
                            SandboxLease.state == SandboxLeaseState.ACTIVE,
                            SandboxLease.idle_expires_at.is_not(None),
                            SandboxLease.idle_expires_at <= now,
                        )
                        .order_by(SandboxLease.idle_expires_at)
                        .limit(limit)
                    )
                ).all()
            )

        # 统一经由 _hibernate_single_lease 接管超时 HIBERNATING 租约：导出并核验可恢复性后再销毁实例与 CAS 结算
        for lease_id in stale_hibernating_ids:
            outcome = await _hibernate_single_lease(
                sessions,
                lease_id=lease_id,
                backend=backend,
                settings=settings,
                allow_stale_hibernating_before=stale_hibernating_before,
            )
            if outcome in ("hibernated", "destroyed"):
                counts["recovered_hibernating"] += 1
            elif outcome != "skipped":
                counts[outcome] += 1

        for lease_id in candidate_ids:
            outcome = await _hibernate_single_lease(
                sessions,
                lease_id=lease_id,
                backend=backend,
                settings=settings,
                require_expired_before=now,
            )
            if outcome != "skipped":
                counts[outcome] += 1
    return counts


async def reconcile_orphan_sandboxes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    backend: ComputeBackend,
    settings: AppSettings,
) -> dict[str, int]:
    """控制面对账 GC：以最新账本核对资源身份，先取条件回收权再在事务外幂等销毁并结算。"""
    stale_seconds = max(30, int(settings.code_sandbox.provisioning_stale_seconds))
    legacy_window_seconds = max(stale_seconds * 2, int(settings.code_sandbox.idle_ttl_seconds) + stale_seconds)
    now = shanghai_now(naive=True)
    stale_before = now - timedelta(seconds=stale_seconds)
    our_deployment_id = str(getattr(backend, "deployment_id", "") or "").strip() or current_deployment_id(
        settings.code_sandbox
    )
    counts = {
        "stale_provisioning_recovered": 0,
        "orphans_killed": 0,
        "skipped_pool": 0,
        "skipped_provisioning": 0,
        "skipped_foreign": 0,
        "skipped_unproven": 0,
        "skipped_claimed": 0,
    }
    persistent_ws_volumes = bool(getattr(backend, "supports_persistent_workspace_volumes", False))
    resolver = getattr(backend, "resolve_workspace_host_dir", None)
    cleanup_fn = getattr(backend, "cleanup_provisioning_leak", None)

    with system_cross_tenant_scope("sandbox_reconcile"):
        # 1. 回收超时 PROVISIONING 预写租约（先取条件回收权 -> 锁外按同代次身份清理 -> 短事务结算）
        async with sessions() as db:
            stale_prov_ids = list(
                (
                    await db.scalars(
                        select(SandboxLease.id)
                        .where(
                            SandboxLease.state == SandboxLeaseState.PROVISIONING,
                            or_(
                                SandboxLease.provisioning_started_at.is_(None),
                                SandboxLease.provisioning_started_at <= stale_before,
                            ),
                        )
                        .order_by(SandboxLease.id)
                    )
                ).all()
            )
        for stale_lease_id in stale_prov_ids:
            reclaim_tok = uuid4().hex
            claimed_identity: ProvisioningIdentity | None = None
            claimed_scope = ""
            claimed_persistent = False
            claimed_gen = 0
            async with sessions.begin() as db:
                row = await db.scalar(
                    select(SandboxLease).where(SandboxLease.id == stale_lease_id).with_for_update()
                )
                if row is None or row.state != SandboxLeaseState.PROVISIONING:
                    continue
                started = row.provisioning_started_at
                if started is not None and started > stale_before:
                    continue
                if row.reclaim_token is not None and row.reclaim_started_at is not None and row.reclaim_started_at > stale_before:
                    counts["skipped_claimed"] += 1
                    continue
                row.reclaim_token = reclaim_tok
                row.reclaim_started_at = now
                claimed_scope = row.scope_key
                claimed_persistent = _is_persistent_scope_key(row.scope_key, row.session_id)
                claimed_gen = int(row.provisioning_generation or 0)
                if claimed_gen > 0 and row.resource_marker:
                    claimed_identity = ProvisioningIdentity(
                        deployment_id=our_deployment_id,
                        tenant_id=int(row.tenant_id),
                        lease_id=int(row.id),
                        generation=claimed_gen,
                        creation_marker=row.resource_marker,
                        scope_key=row.scope_key,
                    )

            # 锁外清理（若可证明远端实例属于该超时代次）
            if claimed_identity is not None and callable(cleanup_fn):
                with suppress(Exception):
                    await cleanup_fn(identity=claimed_identity, active_sandbox_id=None)

            ws_dir = resolver(claimed_scope) if (claimed_scope and persistent_ws_volumes and callable(resolver)) else None
            has_local_ws = isinstance(ws_dir, Path) and await asyncio.to_thread(_has_workspace_files, ws_dir)
            async with sessions.begin() as db:
                row = await db.scalar(
                    select(SandboxLease).where(SandboxLease.id == stale_lease_id).with_for_update()
                )
                if (
                    row is None
                    or row.state != SandboxLeaseState.PROVISIONING
                    or row.reclaim_token != reclaim_tok
                    or int(row.provisioning_generation or 0) != claimed_gen
                ):
                    continue
                keep_hibernated = claimed_persistent and (bool(row.snapshot_storage_key) or has_local_ws)
                row.state = SandboxLeaseState.HIBERNATED if keep_hibernated else SandboxLeaseState.DESTROYED
                row.sandbox_id = None
                row.provisioning_token = None
                row.provisioning_started_at = None
                row.resource_marker = None
                row.reclaim_token = None
                row.reclaim_started_at = None
                row.idle_expires_at = None
                counts["stale_provisioning_recovered"] += 1

        # 2. 拉取远端托管沙箱全集，逐项以最新账本与完整归属身份核验，取得条件回收权后锁外幂等强杀
        list_fn = getattr(backend, "list_managed_sandboxes", None)
        kill_fn = getattr(backend, "kill_remote_sandbox", None)
        if not callable(list_fn) or not callable(kill_fn):
            return counts

        remote_sandboxes = await list_fn()
        if not remote_sandboxes:
            return counts

        for item in remote_sandboxes:
            sid = str(item.get("id") or "").strip()
            state = str(item.get("state") or "").upper()
            if not sid or state in {"TERMINATED", "KILLED", "STOPPED"}:
                continue
            meta = item.get("metadata") or {}
            if not isinstance(meta, dict):
                counts["skipped_unproven"] += 1
                continue
            pool_tag = str(meta.get("y_point_pool") or "").strip()
            dep_tag = str(meta.get("y_point_deployment") or "").strip()
            tenant_tag = str(meta.get("y_point_tenant") or "").strip()
            lease_id_tag = str(meta.get("y_point_lease_id") or "").strip()
            gen_tag = str(meta.get("y_point_generation") or "").strip()
            marker_tag = str(meta.get("y_point_marker") or "").strip()
            created_at = item.get("created_at")

            # 豁免活跃预热池空闲容器
            if pool_tag and not lease_id_tag:
                counts["skipped_pool"] += 1
                continue

            # 归属部署核验：异部署资源一律保留并报告
            if dep_tag and dep_tag != our_deployment_id:
                counts["skipped_foreign"] += 1
                continue

            is_new_tagged = bool(dep_tag and gen_tag and marker_tag and lease_id_tag)
            if not is_new_tagged:
                # 缺失全部可核验标记 -> 归属不明，保留并报告
                if not lease_id_tag:
                    counts["skipped_unproven"] += 1
                    continue
                # 半截新标记（有 deployment/generation/marker 之一但不完整）-> 归属不明，保留
                if dep_tag or gen_tag or marker_tag:
                    counts["skipped_unproven"] += 1
                    continue
                # 纯旧标记（仅 y_point_lease_id）：仅在存量租约过期窗口内识别
                if created_at is not None and not _is_remote_created_recent(
                    created_at,
                    now_naive=now,
                    stale_seconds=legacy_window_seconds,
                ):
                    counts["skipped_unproven"] += 1
                    continue

            # 每次查杀前从最新账本核验身份并在需要时取得条件回收权（短事务，绝不持锁做远端 I/O）
            lease_pk: int | None = int(lease_id_tag) if lease_id_tag.isdigit() else None
            should_kill = False
            held_reclaim_lease_id: int | None = None
            held_reclaim_token: str | None = None
            async with sessions.begin() as db:
                # 兜底检查：是否被任意活跃/休眠中租约合法指向该 sandbox_id
                owner_by_sid = await db.scalar(
                    select(SandboxLease).where(
                        SandboxLease.sandbox_id == sid,
                        SandboxLease.state.in_((SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING)),
                    )
                )
                row = (
                    await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_pk).with_for_update())
                    if lease_pk is not None
                    else None
                )
                if owner_by_sid is not None:
                    # 账本当前仍有 ACTIVE/HIBERNATING 租约指向该 sid：一律保留，不得误杀活跃实例；
                    # 若远端标签与账本活跃记录不一致则记为 skipped_unproven 并告警报告
                    owner_matches = (
                        row is not None
                        and row.id == owner_by_sid.id
                        and (not tenant_tag or tenant_tag == str(int(owner_by_sid.tenant_id)))
                        and (
                            (not is_new_tagged and int(owner_by_sid.provisioning_generation or 0) == 0)
                            or (
                                is_new_tagged
                                and str(int(owner_by_sid.provisioning_generation or 0)) == gen_tag
                                and owner_by_sid.resource_marker == marker_tag
                            )
                        )
                    )
                    if not owner_matches:
                        counts["skipped_unproven"] += 1
                        logger.warning(
                            "控制面对账 GC 发现活跃沙箱标签与账本不一致，保留不查杀 "
                            "sid={} owner_lease={} tag_lease={} tag_tenant={} owner_tenant={} tag_gen={} owner_gen={}",
                            sid,
                            owner_by_sid.id,
                            lease_id_tag,
                            tenant_tag,
                            owner_by_sid.tenant_id,
                            gen_tag,
                            owner_by_sid.provisioning_generation,
                        )
                    continue

                if row is not None:
                    # 租户归属核验：远端 y_point_tenant 与账本租户不一致时一律保留并报告
                    if tenant_tag and tenant_tag != str(int(row.tenant_id)):
                        counts["skipped_unproven"] += 1
                        logger.warning(
                            "控制面对账 GC 跳过租户标记失配沙箱 sid={} lease_id={} tag_tenant={} row_tenant={}",
                            sid,
                            row.id,
                            tenant_tag,
                            row.tenant_id,
                        )
                        continue
                    # 旧标记绝不能误杀新代次租约资源
                    if not is_new_tagged and int(row.provisioning_generation or 0) > 0:
                        counts["skipped_unproven"] += 1
                        continue
                    # 豁免对应租约正处于未超时 PROVISIONING 的同代次在建容器
                    if row.state == SandboxLeaseState.PROVISIONING:
                        started = row.provisioning_started_at
                        is_fresh_prov = started is not None and started > stale_before
                        if is_fresh_prov and (
                            (not is_new_tagged and (created_at is None or _is_remote_created_recent(created_at, now_naive=now, stale_seconds=stale_seconds)))
                            or (is_new_tagged and str(int(row.provisioning_generation or 0)) == gen_tag and row.resource_marker == marker_tag)
                        ):
                            counts["skipped_provisioning"] += 1
                            continue
                    # 豁免对应租约合法 ACTIVE/HIBERNATING 的当前实例
                    if (
                        row.state in (SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING)
                        and row.sandbox_id == sid
                        and (
                            not is_new_tagged
                            or (str(int(row.provisioning_generation or 0)) == gen_tag and row.resource_marker == marker_tag)
                        )
                    ):
                        continue
                    # 竞争保护：若另一轮 GC 已对该租约持有未过期的条件回收权，则跳过本轮避免交错踩踏
                    if (
                        row.reclaim_token is not None
                        and row.reclaim_started_at is not None
                        and row.reclaim_started_at > stale_before
                    ):
                        counts["skipped_claimed"] += 1
                        continue
                    reclaim_tok = uuid4().hex
                    row.reclaim_token = reclaim_tok
                    row.reclaim_started_at = now
                    held_reclaim_lease_id = int(row.id)
                    held_reclaim_token = reclaim_tok
                    should_kill = True
                else:
                    # 账本中无此 lease_id 行：确认不在活跃集合内即可回收
                    should_kill = True

            if not should_kill:
                continue

            try:
                await kill_fn(sid)
                counts["orphans_killed"] += 1
                logger.info(
                    "控制面对账 GC 已查杀幽灵沙箱 sid={} lease_tag={} gen_tag={} scope_tag={}",
                    sid,
                    lease_id_tag,
                    gen_tag,
                    meta.get("y_point_scope", ""),
                )
            except Exception as exc:
                logger.warning("控制面对账 GC 查杀幽灵沙箱失败 sid={} err={}", sid, type(exc).__name__)
            finally:
                if held_reclaim_lease_id is not None and held_reclaim_token is not None:
                    with suppress(Exception):
                        async with sessions.begin() as db:
                            settled = await db.scalar(
                                select(SandboxLease).where(SandboxLease.id == held_reclaim_lease_id).with_for_update()
                            )
                            if settled is not None and settled.reclaim_token == held_reclaim_token:
                                settled.reclaim_token = None
                                settled.reclaim_started_at = None

    return counts


async def destroy_scope_sandbox(
    sessions: async_sessionmaker[AsyncSession],
    *,
    owner_id: int,
    session_id: str | None = None,
    backend: ComputeBackend | None = None,
    settings: AppSettings | None = None,
) -> None:
    if not session_id:
        return
    active_settings = settings if settings is not None else AppSettings()
    active_backend = backend if backend is not None else get_shared_sandbox_backend(active_settings)
    scope_ctx = get_tenant_scope()
    if scope_ctx.mode == TenantScopeMode.TENANT and scope_ctx.tenant_id is not None:
        scope_key = _safe_scope_token(f"t{scope_ctx.tenant_id}:u{owner_id}:session:{session_id}")
    else:
        scope_key = _safe_scope_token(f"u{owner_id}:session:{session_id}")
    escaped_prefix = f"{_escape_sql_like(scope_key)}:sub:%"
    destroyed_targets: list[tuple[str, str | None, str | None]] = []
    async with sessions.begin() as db:
        leases = list(
            (
                await db.scalars(
                    select(SandboxLease)
                    .where(
                        SandboxLease.owner_id == owner_id,
                        or_(
                            SandboxLease.session_id == session_id,
                            SandboxLease.scope_key == scope_key,
                            SandboxLease.scope_key.like(escaped_prefix, escape="\\"),
                        ),
                    )
                    .order_by(SandboxLease.id)
                    .with_for_update()
                )
            ).all()
        )
        if not leases:
            return
        for lease in leases:
            destroyed_targets.append((lease.scope_key, lease.sandbox_id, lease.snapshot_storage_key))
            lease.state = SandboxLeaseState.DESTROYED
            lease.sandbox_id = None
            lease.snapshot_storage_key = None
            lease.snapshot_sha256 = None
            lease.snapshot_bytes = 0
            lease.synced_inputs = None
            lease.idle_expires_at = None
    persistent_ws_volumes = bool(getattr(active_backend, "supports_persistent_workspace_volumes", False))
    ws_dir_root = active_settings.code_sandbox.workspace_dir.strip()
    for lease_scope_key, sandbox_id, snapshot_key in destroyed_targets:
        if sandbox_id:
            compute = None
            with suppress(Exception):
                compute = await active_backend.connect(sandbox_id)
            if compute is not None:
                if persistent_ws_volumes:
                    with suppress(Exception):
                        await compute.execute(
                            ComputeExecRequest(
                                language="bash",
                                source="rm -rf /workspace/* /workspace/.[!.]* /workspace/..?*",
                                cwd="/workspace",
                                timeout_seconds=15,
                            )
                        )
                with suppress(Exception):
                    await compute.destroy()
        if ws_dir_root:
            ws_dir = Path(ws_dir_root).expanduser() / scope_workspace_subpath(lease_scope_key)
            if ws_dir.is_dir() and not ws_dir.is_symlink():
                try:
                    await asyncio.to_thread(remove_tree, ws_dir)
                except PermissionError:
                    logger.warning("删除持久化工作区目录权限不足，等待权限对齐后清理 path={}", ws_dir)
                except FileNotFoundError:
                    pass
        if snapshot_key:
            with suppress(Exception):
                await delete_blob(
                    snapshot_key,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=active_settings.artifact,
                )


async def _referenced_sandbox_snapshot_keys(db: AsyncSession, keys: list[str]) -> set[str]:
    if not keys:
        return set()
    rows = (await db.scalars(select(SandboxLease.snapshot_storage_key).where(SandboxLease.snapshot_storage_key.in_(keys)))).all()
    return {k for k in rows if k is not None}


def register_sandbox_plugins() -> None:
    register_blob_gc_provider(SANDBOX_BLOB_NAMESPACE, _referenced_sandbox_snapshot_keys)
    register_shutdown_hook("sandbox_shared_backend", shutdown_shared_sandbox_backend)


def _list_cached_skill_package_hashes(sandbox_root: Path) -> list[str]:
    packages_dir = sandbox_root / SKILL_PACKAGE_CACHE_SUBDIR
    if not packages_dir.is_dir() or packages_dir.is_symlink():
        return []
    hashes: list[str] = []
    for path in packages_dir.iterdir():
        if path.is_symlink() or not path.is_dir():
            continue
        if re.fullmatch(r"[a-f0-9]{64}", path.name) is not None:
            hashes.append(path.name)
    return hashes


def _prune_directories(
    *,
    active_sandbox_ids: set[str],
    protected_skill_hashes: set[str],
    protected_workspace_subpaths: set[str],
    prune_unreferenced_packages: bool,
    cutoff: float,
    settings: CodeSandboxSettings | None = None,
) -> int:
    active = settings or CodeSandboxSettings()
    removed = 0
    sandbox_root = resolve_sandbox_root(active.storage_dir)

    packages_dir = sandbox_root / SKILL_PACKAGE_CACHE_SUBDIR
    if packages_dir.is_dir() and not packages_dir.is_symlink():
        for path in packages_dir.iterdir():
            if path.is_symlink() or not path.is_dir():
                continue
            if path.name.startswith(".tmp-"):
                should_check = True
            elif re.fullmatch(r"[a-f0-9]{64}", path.name) is not None:
                should_check = prune_unreferenced_packages and path.name not in protected_skill_hashes
            else:
                should_check = False
            if not should_check:
                continue
            try:
                if path.stat().st_mtime < cutoff:
                    remove_tree(path)
                    removed += 1
            except FileNotFoundError:
                continue

    bwrap_dir = sandbox_root / "bwrap-instances"
    if bwrap_dir.is_dir() and not bwrap_dir.is_symlink():
        for path in bwrap_dir.iterdir():
            if path.is_symlink() or not path.is_dir():
                continue
            if not path.name.startswith("bwrap-") or path.name in active_sandbox_ids:
                continue
            try:
                if path.stat().st_mtime < cutoff:
                    remove_tree(path)
                    removed += 1
            except FileNotFoundError:
                continue

    ws_root_raw = active.workspace_dir.strip()
    if ws_root_raw:
        ws_root = Path(ws_root_raw).expanduser()
        if ws_root.is_dir() and not ws_root.is_symlink():
            for path in ws_root.iterdir():
                if path.is_symlink() or not path.is_dir():
                    continue
                if re.fullmatch(r"ws-[a-f0-9]{32}", path.name) is None or path.name in protected_workspace_subpaths:
                    continue
                try:
                    if path.stat().st_mtime < cutoff:
                        remove_tree(path)
                        removed += 1
                except PermissionError:
                    logger.warning("清理孤儿持久化工作区目录权限不足，已跳过 path={}", path)
                except FileNotFoundError:
                    continue

    return removed


async def prune_local_tool_directories(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: CodeSandboxSettings | None = None,
) -> dict:
    """进程本地维护：清理临时解压残留、孤儿 bwrap 实例目录、无引用废弃技能包及已销毁会话的持久化工作区目录。"""
    active = settings or CodeSandboxSettings()
    cutoff = time.time() - active.resource_grace_seconds
    sandbox_root = resolve_sandbox_root(active.storage_dir)
    candidate_hashes = await asyncio.to_thread(_list_cached_skill_package_hashes, sandbox_root)
    hash_loader = _REFERENCED_SKILL_HASH_LOADER.get()
    active_sandbox_ids: set[str] = set()
    mounted_skill_hashes: set[str] = set()
    protected_workspace_subpaths: set[str] = set()
    db_referenced_hashes: set[str] = set()
    with system_cross_tenant_scope("sandbox_local_dir_gc"):
        async with sessions() as db:
            lease_rows = (
                await db.execute(
                    select(
                        SandboxLease.state,
                        SandboxLease.scope_key,
                        SandboxLease.sandbox_id,
                        SandboxLease.synced_inputs,
                    ).where(
                        SandboxLease.state.in_(
                            (
                                SandboxLeaseState.PROVISIONING,
                                SandboxLeaseState.ACTIVE,
                                SandboxLeaseState.HIBERNATING,
                                SandboxLeaseState.HIBERNATED,
                            )
                        ),
                    )
                )
            ).all()
            for state, lease_scope_key, sid, synced_inputs in lease_rows:
                if lease_scope_key:
                    protected_workspace_subpaths.add(scope_workspace_subpath(lease_scope_key))
                if state in (SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING):
                    if sid is not None:
                        active_sandbox_ids.add(sid)
                    if isinstance(synced_inputs, Mapping):
                        mounted_skill_hashes.update(_extract_mounted_skill_hashes(synced_inputs).values())
            if hash_loader is not None and candidate_hashes:
                db_referenced_hashes = set(await hash_loader(db, candidate_hashes))
    removed_dirs = await asyncio.to_thread(
        _prune_directories,
        active_sandbox_ids=active_sandbox_ids,
        protected_skill_hashes=mounted_skill_hashes | db_referenced_hashes,
        protected_workspace_subpaths=protected_workspace_subpaths,
        prune_unreferenced_packages=hash_loader is not None,
        cutoff=cutoff,
        settings=active,
    )
    return {"directories": removed_dirs}


__all__ = [
    "ManagedSandboxHandle",
    "SandboxConfigurationError",
    "SandboxExecutionError",
    "SandboxScope",
    "SandboxSessionManager",
    "SandboxSkillMount",
    "commit_workspace_merge_outcome_in_tx",
    "destroy_scope_sandbox",
    "get_shared_sandbox_backend",
    "hibernate_expired_sandboxes",
    "prune_local_tool_directories",
    "reconcile_orphan_sandboxes",
    "register_referenced_skill_hash_loader",
    "register_sandbox_plugins",
    "register_sandbox_skill_mount_loader",
    "require_backend_capabilities",
    "resolve_default_sandbox_backend",
    "resolve_sandbox_scope",
    "resolve_sandbox_scope_chain_for_run",
    "resolve_sandbox_scope_chain_from_db",
    "resolve_sandbox_scope_for_run",
    "resolve_sandbox_scope_from_db",
    "shutdown_shared_sandbox_backend",
]
