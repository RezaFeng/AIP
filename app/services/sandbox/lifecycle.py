import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import inspect
import os
from pathlib import Path
import re
import stat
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
from app.services.sandbox.compute import ComputeBackend, ComputeExecRequest, ComputeInstance
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_BYTES,
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract,
    ProvisioningIdentity,
    SandboxConfigurationError,
    SandboxExecutionError,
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
)
from app.services.sandbox.storage import (
    WorkspacePathLockRegistry,
    WorkspaceStorage,
    compute_workspace_manifest_sync,
    fork_workspace_from_parent,
    read_workspace_meta_sync,
    sync_workspace_meta_sync,
)

SandboxSkillMountLoader = Callable[
    [async_sessionmaker[AsyncSession], str, int, AppSettings],
    Awaitable[Sequence[SandboxSkillMount]],
]
_SANDBOX_SKILL_MOUNT_LOADER: PluginSlot[SandboxSkillMountLoader] = PluginSlot("sandbox.lifecycle.skill_mount_loader")

ReferencedSkillHashLoader = Callable[[AsyncSession, Sequence[str]], Awaitable[set[str]]]
_REFERENCED_SKILL_HASH_LOADER: PluginSlot[ReferencedSkillHashLoader] = PluginSlot("sandbox.lifecycle.referenced_skill_hash_loader")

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


def _verify_tar_readable_sync(path: Path) -> None:
    import tarfile

    with tarfile.open(path, "r:gz") as archive:
        for member in archive:
            if member.isdir():
                continue
            if not member.isfile() or member.issym() or member.islnk():
                raise ValueError(f"快照包含非法条目：{member.name}")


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
            await store_blob(snap_key, tmp_path, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
            return snap_key, digest, byte_size
        finally:
            with suppress(OSError):
                await asyncio.to_thread(tmp_path.unlink, True)

    archive = await storage.export_snapshot_tar()
    if not archive:
        return None, None, 0
    snap_key = uuid4().hex
    digest = hashlib.sha256(archive).hexdigest()
    await write_bytes_blob(snap_key, archive, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
    return snap_key, digest, len(archive)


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

    archive = await read_blob(snapshot_key, max_bytes=max_bytes, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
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
    return {
        key: digest
        for key, value in synced_inputs.items()
        if key.startswith("skill_mount:") and isinstance(value, Mapping) and isinstance((digest := value.get("content_hash")), str)
    }


def _validate_local_volume_against_ledger_sync(
    ws_dir: Path | None,
    *,
    committed_ver: int,
    recorded_node: str | None,
    recorded_manifest: str | None,
    cur_node: str,
    check_manifest: bool = True,
) -> tuple[bool, str | None, int, str]:
    if ws_dir is None:
        if committed_ver > 0 or recorded_node:
            return False, "缺少本地工作区卷目录", 0, ""
        return True, None, 0, ""
    local_meta = read_workspace_meta_sync(ws_dir)
    local_ver = int(local_meta.get("version") or 0)
    local_node = str(local_meta.get("node_id") or "").strip() or None
    local_meta_manifest = str(local_meta.get("manifest_sha256") or "").strip()
    if committed_ver <= 0 and not recorded_node and not recorded_manifest:
        return True, None, local_ver, local_meta_manifest
    if committed_ver > 0 and local_ver < committed_ver:
        return False, f"本地持久卷版本 v{local_ver} 落后于账本已提交版本 v{committed_ver}", local_ver, local_meta_manifest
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


async def _renew_backend_instance(backend: ComputeBackend, instance: ComputeInstance, ttl_seconds: int) -> None:
    renewer = getattr(backend, "renew_instance", None)
    if callable(renewer):
        await renewer(instance, ttl_seconds)


async def release_backend_client(backend: ComputeBackend, instance: ComputeInstance) -> None:
    releaser = getattr(backend, "release_instance_client", None)
    if callable(releaser):
        with suppress(Exception):
            await releaser(instance)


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
                with suppress(FileNotFoundError):
                    st = full.lstat()
                    if stat.S_ISREG(st.st_mode):
                        data = full.read_bytes()
                        rel = f"{mount.name}/{full.relative_to(base).as_posix()}"
                        files.append((rel, hashlib.sha256(data).hexdigest(), len(data), data))
    return files


def resolve_default_sandbox_backend(settings: AppSettings) -> ComputeBackend:
    mode = (settings.code_sandbox.backend or SandboxBackendMode.AUTO).strip().lower()
    if mode == SandboxBackendMode.OPENSANDBOX or (mode == SandboxBackendMode.AUTO and bool(settings.code_sandbox.service_url.strip())):
        return OpenSandboxBackend(settings.code_sandbox, redis_enabled=settings.run.redis_enabled)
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
    return (re.sub(r"[^a-zA-Z0-9_:.-]", "_", raw).strip("._-") or "default")[:120]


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


def _base_sandbox_scope(run: AgentRun, *, parent_scope: SandboxScope | None = None) -> SandboxScope:
    tenant_id = int(run.tenant_id)
    tid = f"t{tenant_id}"
    inherited_parent = (parent_scope.readonly_source_scope_key or parent_scope.scope_key) if parent_scope is not None else None
    container_prefix = f"{tid}:space:{run.space_id}" if run.space_id else f"{tid}:u{run.owner_id}"

    if run.session_id:
        base_session_key = _safe_scope_token(f"{container_prefix}:session:{run.session_id}")
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{container_prefix}:{'sub' if run.space_id else f'session:{run.session_id}:sub'}:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
                parent_scope_key=inherited_parent or base_session_key,
                ephemeral_compute=True,
            )
        if run.parent_run_id is not None and parent_scope is not None and parent_scope.persistent and run.workspace_mode == AgentWorkspaceMode.SHARED.value:
            return SandboxScope(
                scope_key=parent_scope.scope_key,
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
                tenant_id=tenant_id,
            )
        return SandboxScope(
            scope_key=base_session_key,
            owner_id=run.owner_id,
            session_id=run.session_id,
            persistent=True,
            tenant_id=tenant_id,
        )

    if run.space_id:
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{container_prefix}:sub:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=None,
                persistent=True,
                tenant_id=tenant_id,
                parent_scope_key=inherited_parent,
                ephemeral_compute=True,
            )
        if run.parent_run_id is not None and parent_scope is not None and parent_scope.persistent and run.workspace_mode == AgentWorkspaceMode.SHARED.value:
            return SandboxScope(scope_key=parent_scope.scope_key, owner_id=run.owner_id, session_id=None, persistent=True, tenant_id=tenant_id)
        if run.parent_run_id is None and run.automation_id is None:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{container_prefix}:thread:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=None,
                persistent=True,
                tenant_id=tenant_id,
            )

    if run.parent_run_id is not None and inherited_parent is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid}:u{run.owner_id}:sub:{run.thread_id}"),
            owner_id=run.owner_id,
            session_id=None,
            persistent=True,
            tenant_id=tenant_id,
            parent_scope_key=inherited_parent,
            ephemeral_compute=True,
        )
    return SandboxScope(
        scope_key=_safe_scope_token(f"{tid}:u{run.owner_id}:run:{run.id}"),
        owner_id=run.owner_id,
        session_id=None,
        persistent=False,
        tenant_id=tenant_id,
        ephemeral_compute=True,
    )


def _uses_session_persistent_workspace_clause() -> Any:
    return or_(AgentRun.parent_run_id.is_(None), AgentRun.workspace_mode != AgentWorkspaceMode.ISOLATED.value)


def resolve_sandbox_scope(
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
    parent_scope: SandboxScope | None = None,
) -> SandboxScope:
    base = _base_sandbox_scope(run, parent_scope=parent_scope)
    eff_mode = resolve_effective_workspace_mode(getattr(run, "workspace_mode", None), delegation_workspace_mode=delegation_workspace_mode)
    tid = f"t{int(run.tenant_id)}"
    if eff_mode == AgentWorkspaceMode.READONLY.value:
        ro_source = (
            (parent_scope.readonly_source_scope_key or (parent_scope.scope_key if parent_scope.persistent else None))
            if (run.parent_run_id is not None and parent_scope is not None)
            else (base.scope_key if base.persistent else None)
        )
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid}:ro:{run.id}"),
            owner_id=base.owner_id,
            session_id=base.session_id,
            persistent=False,
            tenant_id=base.tenant_id,
            ephemeral_compute=True,
            workspace_readonly=True,
            readonly_source_scope_key=ro_source,
        )
    if eff_mode == AgentWorkspaceMode.ISOLATED.value and getattr(run, "workspace_mode", None) != AgentWorkspaceMode.ISOLATED.value:
        iso_parent = (
            (parent_scope.readonly_source_scope_key or (parent_scope.scope_key if parent_scope.persistent else None))
            if (run.parent_run_id is not None and parent_scope is not None)
            else (base.scope_key if base.persistent else None)
        )
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid}:iso:{run.id}"),
            owner_id=base.owner_id,
            session_id=base.session_id,
            persistent=False,
            tenant_id=base.tenant_id,
            parent_scope_key=iso_parent,
            ephemeral_compute=True,
        )
    return base


async def resolve_sandbox_scope_chain_from_db(
    db: AsyncSession,
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
    max_depth: int = 16,
) -> tuple[SandboxScope, ...]:
    if run.parent_run_id is None:
        return (resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode),)
    ancestors: list[AgentRun] = []
    seen: set[str] = {run.id}
    cur_parent_id = run.parent_run_id
    while cur_parent_id and cur_parent_id not in seen and len(ancestors) < max_depth:
        seen.add(cur_parent_id)
        parent = await db.get(AgentRun, cur_parent_id)
        if parent is None:
            break
        ancestors.append(parent)
        cur_parent_id = parent.parent_run_id
    ancestors.reverse()
    scopes: list[SandboxScope] = []
    prev_scope: SandboxScope | None = None
    for ancestor in ancestors:
        prev_scope = resolve_sandbox_scope(ancestor, parent_scope=prev_scope)
        scopes.append(prev_scope)
    scopes.append(resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode, parent_scope=prev_scope))
    return tuple(scopes)


async def resolve_sandbox_scope_from_db(
    db: AsyncSession,
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
) -> SandboxScope:
    return (await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_workspace_mode))[-1]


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
                return await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_workspace_mode)
    async with sessions() as db:
        return await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_workspace_mode)


async def resolve_sandbox_scope_for_run(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    delegation_workspace_mode: str | None = None,
) -> SandboxScope:
    return (await resolve_sandbox_scope_chain_for_run(sessions, run, delegation_workspace_mode=delegation_workspace_mode))[-1]


def _is_persistent_scope_key(scope_key: str, session_id: str | None) -> bool:
    if ":ro:" in scope_key or ":iso:" in scope_key or ":run:" in scope_key:
        return False
    return bool(session_id) or ":thread:" in scope_key or ":sub:" in scope_key


def require_backend_capabilities(backend: ComputeBackend) -> BackendCapabilities:
    caps = getattr(backend, "capabilities", None)
    if not isinstance(caps, BackendCapabilities):
        raise SandboxConfigurationError(
            f"沙箱后端 {getattr(backend, 'backend_name', type(backend).__name__)} 未声明显式 BackendCapabilities，拒绝启动"
        )
    return caps


async def check_compute_network_deny_satisfied(compute: ComputeInstance) -> bool:
    inspect_fn = getattr(compute, "inspect", None)
    if not callable(inspect_fn):
        raise SandboxConfigurationError("当前沙箱实例不支持网络策略核验（network_enabled=False），拒绝执行")
    return bool(getattr(await inspect_fn(), "network_deny", False))


async def assert_compute_network_deny_satisfied(compute: ComputeInstance) -> None:
    if not await check_compute_network_deny_satisfied(compute):
        raise SandboxConfigurationError("当前沙箱实例不满足无外网能力约束（network_enabled=False），拒绝执行")


async def connect_backend_instance(
    backend: ComputeBackend,
    instance_id: str,
    *,
    provisioned_contract: ProvisionedSandboxContract | None = None,
    mount_plan: MountPlan | None = None,
) -> ComputeInstance | None:
    connect_fn = backend.connect
    try:
        params = inspect.signature(connect_fn).parameters
        accepts_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        kwargs: dict[str, Any] = {}
        if accepts_varkw or "provisioned_contract" in params:
            kwargs["provisioned_contract"] = provisioned_contract
        if accepts_varkw or "mount_plan" in params:
            kwargs["mount_plan"] = mount_plan
    except (TypeError, ValueError):
        kwargs = {}
    return await connect_fn(instance_id, **kwargs)


async def _create_backend_compute(
    backend: ComputeBackend,
    *,
    mount_plan: MountPlan,
    ttl_seconds: int,
    provisioning_identity: ProvisioningIdentity | None = None,
) -> ComputeInstance:
    caps = require_backend_capabilities(backend)
    validate_mount_plan_against_capabilities(mount_plan, caps)
    return await backend.provision(mount_plan, provisioning_identity, ttl_seconds=ttl_seconds)


def _is_remote_created_recent(created_at: object, *, now_naive: datetime, stale_seconds: int) -> bool:
    if not isinstance(created_at, datetime):
        return False
    if created_at.tzinfo is not None:
        return (datetime.now(timezone.utc) - created_at.astimezone(timezone.utc)).total_seconds() < stale_seconds
    return (now_naive - created_at).total_seconds() < stale_seconds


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
    """工作区合并结果与版本元组的唯一权威数据库提交入口（WorkspaceMergeIntent 为唯一真相源）。"""
    ts = now or shanghai_now(naive=True)

    intent: WorkspaceMergeIntent | None = None
    cleaned_intent_id = (intent_id or "").strip()
    if cleaned_intent_id:
        intent = await db.scalar(
            select(WorkspaceMergeIntent)
            .where(WorkspaceMergeIntent.id == cleaned_intent_id, WorkspaceMergeIntent.is_deleted == 0)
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
    token_rejected = (
        intent is not None
        and not already_merged
        and require_attempt_token_match
        and merge_attempt_token is not None
        and (intent.state != "merging" or intent.merge_attempt_token != merge_attempt_token)
    )

    lease: SandboxLease | None = None
    if effective_scope_key and not token_rejected and not already_merged:
        def _apply_version_meta(target: SandboxLease, *, reset_snapshot_if_missing: bool = False) -> None:
            assert parent_version is not None
            target.workspace_version = int(parent_version)
            target.workspace_manifest_sha256 = str(manifest_sha256) if manifest_sha256 else None
            if snapshot_storage_key is not None or reset_snapshot_if_missing:
                target.snapshot_storage_key = snapshot_storage_key
                target.snapshot_sha256 = snapshot_sha256
                target.snapshot_bytes = int(snapshot_bytes or 0) if snapshot_storage_key else 0
            if node_id is not None:
                target.workspace_node_id = node_id
            target.last_active_at = ts

        lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == effective_scope_key).with_for_update())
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
                    idle_expires_at=None,
                )
                _apply_version_meta(lease, reset_snapshot_if_missing=True)
                db.add(lease)
                await db.flush()
        elif lease.state == SandboxLeaseState.DESTROYED:
            if create_lease_scope is not None and lease_provider and parent_version is not None and int(parent_version) > int(lease.workspace_version or 0):
                lease.provider = lease_provider
                lease.sandbox_id = None
                lease.state = SandboxLeaseState.HIBERNATED
                lease.provisioning_token = None
                lease.provisioning_started_at = None
                lease.idle_expires_at = None
                _apply_version_meta(lease)
        else:
            if hibernate_lease and lease.state == SandboxLeaseState.ACTIVE and lease.sandbox_id:
                raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "合并期间父工作区沙箱已重新激活，请重试合并")
            if parent_version is not None and int(parent_version) > int(lease.workspace_version or 0):
                _apply_version_meta(lease)
                if hibernate_lease:
                    lease.state = SandboxLeaseState.HIBERNATED
                    lease.sandbox_id = None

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
        intent.conflict_paths = [[str(pair[0]), str(pair[1])] for pair in conflict_paths if len(pair) >= 2]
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
        self._ephemeral_instances: dict[str, ComputeInstance] = {}
        self._run_handles: dict[str, ManagedSandboxHandle] = {}
        self._run_contexts: dict[str, tuple[async_sessionmaker[AsyncSession], AppSettings, SandboxScope, AgentRun]] = {}
        self._run_skill_revision: dict[str, int] = {}
        self._run_recorded_output_paths: dict[str, set[str]] = {}
        self._scope_locks: dict[str, tuple[asyncio.Lock, int]] = {}
        self._path_locks = WorkspacePathLockRegistry()
        self._admission_lock = asyncio.Lock()

    def recorded_output_paths_for_run(self, run_id: str) -> set[str]:
        return self._run_recorded_output_paths.setdefault(run_id, set())

    @property
    def path_lock_registry(self) -> WorkspacePathLockRegistry:
        return self._path_locks

    @property
    def backend(self) -> ComputeBackend:
        return self._backend

    def has_active_run(self, run_id: str) -> bool:
        return run_id in self._run_handles

    def has_storage_run(self, run_id: str) -> bool:
        return run_id in self._run_contexts

    def has_active_compute_sandbox(self, scope_key: str) -> bool:
        return any(handle.scope.scope_key == scope_key for handle in self._run_handles.values())

    def register_storage_run(
        self,
        run: AgentRun,
        *,
        sessions: async_sessionmaker[AsyncSession],
        settings: AppSettings,
        scope: SandboxScope,
    ) -> None:
        self._run_contexts.setdefault(run.id, (sessions, settings, scope, run))

    def notify_run_skill_activated(self, run_id: str) -> None:
        self._run_skill_revision[run_id] = self._run_skill_revision.get(run_id, 0) + 1

    def run_skill_revision(self, run_id: str) -> int:
        return self._run_skill_revision.get(run_id, 0)

    async def resolve_virtual_inputs(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        extra_input_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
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
        active = settings if settings is not None else self._settings
        resolved_scope = scope if scope is not None else resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        caps = getattr(self._backend, "capabilities", None)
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
            backend_capabilities=caps if isinstance(caps, BackendCapabilities) else None,
            network_deny_override=network_deny_override,
        )

    async def ensure_storage_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        scope: SandboxScope,
        *,
        commit_result: WorkspaceCommitResult | None = None,
    ) -> int:
        now = shanghai_now(naive=True)
        persistent_ws = bool(getattr(self._backend, "supports_persistent_workspace_volumes", False))
        node_id = (commit_result.node_id if commit_result is not None else None) or (current_sandbox_node_id() if persistent_ws else None)
        local_version = commit_result.version if commit_result is not None else None
        local_manifest = commit_result.manifest_sha256 if commit_result is not None else None
        if local_version is None and persistent_ws:
            resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
            ws_dir = resolver(scope.scope_key) if callable(resolver) else None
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
                    lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key).with_for_update())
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
                        if local_version is not None and (int(local_version) > recorded_ver or recorded_ver == 0):
                            lease.workspace_version = int(local_version)
                            if node_id is not None:
                                lease.workspace_node_id = node_id
                            if local_manifest or int(local_version) > recorded_ver:
                                lease.workspace_manifest_sha256 = local_manifest or None
                        elif recorded_ver == 0:
                            if node_id is not None:
                                lease.workspace_node_id = node_id
                            if local_manifest:
                                lease.workspace_manifest_sha256 = local_manifest
                    return int(lease.id)
            except IntegrityError:
                continue
        raise RuntimeError("登记纯存储平面沙箱账本失败")

    async def verify_persistent_volume_recoverable(
        self,
        sessions: async_sessionmaker[AsyncSession],
        scope: SandboxScope,
        *,
        allow_snapshot_restore: bool = False,
    ) -> bool:
        """校验本地持久化卷版本、节点亲和性与内容摘要（零磁盘 WAL，以数据库账本为唯一真相源）。"""
        if not scope.persistent or scope.workspace_readonly:
            return True
        if not bool(getattr(self._backend, "supports_persistent_workspace_volumes", False)):
            return True
        resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
        ws_dir = resolver(scope.scope_key) if callable(resolver) else None
        if not isinstance(ws_dir, Path):
            return True

        async def _load_lease() -> SandboxLease | None:
            async with sessions() as db:
                return await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))

        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(scope.tenant_id):
                lease = await _load_lease()
        else:
            lease = await _load_lease()
        if lease is None or lease.state == SandboxLeaseState.DESTROYED:
            return True
        committed_ver = int(getattr(lease, "workspace_version", 0) or 0)
        recorded_node = getattr(lease, "workspace_node_id", None)
        recorded_manifest = getattr(lease, "workspace_manifest_sha256", None)
        if committed_ver <= 0 and not recorded_node and not recorded_manifest:
            return True
        cur_node = current_sandbox_node_id()
        valid, reason, _, _ = await asyncio.to_thread(
            _validate_local_volume_against_ledger_sync,
            ws_dir,
            committed_ver=committed_ver,
            recorded_node=recorded_node,
            recorded_manifest=recorded_manifest,
            cur_node=cur_node,
            check_manifest=lease.state == SandboxLeaseState.HIBERNATED,
        )
        if valid:
            return True
        if allow_snapshot_restore and lease.snapshot_storage_key:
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
        if not scope.parent_scope_key:
            return None
        resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
        if not callable(resolver):
            return None
        active = settings if settings is not None else self._settings
        for target in (*ancestor_scopes, scope):
            if not target.parent_scope_key:
                continue
            parent_dir = resolver(target.parent_scope_key)
            child_dir = resolver(target.scope_key)
            if isinstance(parent_dir, Path) and isinstance(child_dir, Path):
                await fork_workspace_from_parent(
                    parent_dir=parent_dir,
                    child_dir=child_dir,
                    max_workspace_bytes=active.code_sandbox.workspace_max_bytes,
                    max_workspace_files=active.code_sandbox.workspace_max_files,
                )
        result_dir = resolver(scope.scope_key)
        return result_dir if isinstance(result_dir, Path) else None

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
                            ok = await redis_client.set(redis_key, redis_token, nx=True, ex=_REDIS_SCOPE_LOCK_TTL_SECONDS)
                        except Exception as exc:
                            logger.warning("沙箱分布式租约锁异常，降级为进程内锁：{}", type(exc).__name__)
                            redis_client = None
                            break
                        if ok:
                            acquired_redis = True
                            break
                        if time.monotonic() >= deadline:
                            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "获取会话沙箱锁超时，请稍后重试")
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

    async def _wait_for_lease_ready(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        run_id: str,
        scope_key: str,
        settings: AppSettings,
    ) -> SandboxLease | None:
        deadline = time.monotonic() + _HIBERNATING_WAIT_SECONDS
        stale_retry = 0
        prov_stale_s = max(30, int(settings.code_sandbox.provisioning_stale_seconds))
        while True:
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope_key))
            if lease is None or lease.state not in (SandboxLeaseState.HIBERNATING, SandboxLeaseState.PROVISIONING):
                return lease
            if lease.state == SandboxLeaseState.HIBERNATING:
                stale_before = shanghai_now(naive=True) - timedelta(seconds=_HIBERNATING_STALE_SECONDS)
                reclaim_ts = lease.reclaim_started_at or lease.update_time
                if reclaim_ts is not None and reclaim_ts <= stale_before:
                    outcome = await _hibernate_single_lease(
                        sessions,
                        lease_id=lease.id,
                        backend=self._backend,
                        settings=settings,
                        exclude_run_id=run_id,
                        allow_stale_hibernating_before=stale_before,
                    )
                    if outcome == "export_failed":
                        raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "会话沙箱超时休眠快照保存失败，已保留原实例以防数据丢失，请稍后重试")
                    if outcome in ("hibernated", "destroyed"):
                        continue
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "会话沙箱正忙于其他活跃运行或休眠接管，请稍后重试")
                    await asyncio.sleep(min(remaining, min(1.0, 0.15 * (2 ** min(stale_retry, 3)))))
                    stale_retry += 1
                    continue
                if time.monotonic() < deadline:
                    await asyncio.sleep(0.15)
                    continue
                raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "会话沙箱正在休眠保存快照，请稍后重试")

            started_at = lease.provisioning_started_at or lease.update_time
            if started_at is None or started_at <= shanghai_now(naive=True) - timedelta(seconds=prov_stale_s):
                return lease
            if time.monotonic() < deadline:
                await asyncio.sleep(0.15)
                continue
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "会话沙箱正在预创建中，请稍后重试")

    async def _export_replace_snapshot(
        self,
        storage: WorkspaceStorage,
        *,
        settings: AppSettings,
    ) -> tuple[str, str, int] | None:
        """无持久卷容器替换前导出并校验可独立恢复的快照；失败抛 WorkspaceUnrecoverableError 并保留旧实例。"""
        try:
            snap_key, snap_sha, snap_bytes = await _export_workspace_snapshot_to_blob(storage, settings=settings)
            if snap_key and snap_sha and snap_bytes > 0:
                await verify_blob_integrity(
                    snap_key,
                    expected_sha256=snap_sha,
                    expected_size=snap_bytes,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )
                # 轻量核验 gzip/tar 结构可读，防止损坏归档触发替换并销毁唯一旧实例
                blob_stream = await open_blob_stream(
                    snap_key,
                    chunk_size=_SNAPSHOT_STREAM_CHUNK_BYTES,
                    max_bytes=max(MAX_WORKSPACE_BYTES, settings.code_sandbox.workspace_max_bytes),
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )
                tmp_check = await asyncio.to_thread(_new_snapshot_temp_path)
                try:
                    with tmp_check.open("wb") as out:
                        async for chunk in blob_stream.chunks:
                            await asyncio.to_thread(out.write, chunk)
                    await asyncio.to_thread(lambda: _verify_tar_readable_sync(tmp_check))
                finally:
                    with suppress(OSError):
                        await asyncio.to_thread(tmp_check.unlink, True)
                return (snap_key, snap_sha, snap_bytes)
            return None
        except Exception as exc:
            raise WorkspaceUnrecoverableError(
                f"替换旧沙箱前保存工作区快照失败（已保留原实例以防数据丢失）：{type(exc).__name__}"
            ) from exc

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
        """为运行获取匹配契约的计算实例：计算容器按随时可替换资源处理，契约失配直接销毁换新并挂载既有工作区。"""
        active_settings = settings if settings is not None else self._settings
        ttl_seconds = max(60, active_settings.code_sandbox.idle_ttl_seconds)
        now_mono = time.monotonic()
        scope_chain = await resolve_sandbox_scope_chain_for_run(sessions, run, delegation_workspace_mode=delegation_workspace_mode)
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
        preloaded_inputs = (
            await resolve_sandbox_input_artifacts(
                sessions,
                run,
                max_input_bytes=active_settings.code_sandbox.max_input_bytes,
                extra_input_ids=extra_input_ids,
            )
            if (hydrate or active_settings.code_sandbox.heavy_input_threshold_bytes > 0)
            else None
        )
        run_input_bytes = sum(int(art.byte_size or 0) for _, art in preloaded_inputs) if preloaded_inputs is not None else 0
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
        require_network_deny = bool(effective_mount_plan.network_deny or active_settings.code_sandbox.enable_network_deny_policy)
        required_contract = ProvisionedSandboxContract.from_mount_plan(
            tenant_id=scope.tenant_id,
            owner_id=scope.owner_id,
            scope_key=scope.scope_key,
            workspace_readonly=scope.workspace_readonly,
            mount_plan=effective_mount_plan,
            skill_mount_hashes=desired_mount_hashes if native_skill_mounts else None,
            require_network_deny=require_network_deny,
        )
        max_cpus = float(active_settings.code_sandbox.platform_max_cpus)
        max_mem = int(active_settings.code_sandbox.platform_max_memory_mib)
        check_skills = bool(native_skill_mounts and hydrate)

        def _contract_matches(contract: ProvisionedSandboxContract | None) -> bool:
            return contract is not None and contract.is_reusable_for(
                required_contract,
                max_allowed_cpus=max_cpus,
                max_allowed_memory_mib=max_mem,
                check_skill_mounts=check_skills,
            )

        old_compute_to_destroy: ComputeInstance | None = None
        old_connected_fresh = False
        staged_snapshot: tuple[str, str, int] | None = None
        staged_snapshot_persisted = False

        try:
            async with self._acquire_scope_lock(scope.scope_key, redis_enabled=active_settings.run.redis_enabled):
                # 1. 进程内缓存句柄快路径
                cached_handle = self._run_handles.get(run.id)
                if cached_handle is not None:
                    async with sessions() as db:
                        row = (
                            await db.execute(
                                select(SandboxLease.state, SandboxLease.sandbox_id, SandboxLease.provisioned_contract_json).where(
                                    SandboxLease.id == cached_handle.lease_id
                                )
                            )
                        ).first()
                    if row is None or row[0] != SandboxLeaseState.ACTIVE or row[1] != cached_handle.compute.instance_id:
                        self._run_handles.pop(run.id, None)
                        await release_backend_client(self._backend, cached_handle.compute)
                        cached_handle = None
                    else:
                        cached_contract = cached_handle.provisioned_contract or ProvisionedSandboxContract.from_dict(
                            row[2] if isinstance(row[2], Mapping) else None
                        )
                        net_ok = True if not require_network_deny else await check_compute_network_deny_satisfied(cached_handle.compute)
                        if not _contract_matches(cached_contract) or not net_ok:
                            self._run_handles.pop(run.id, None)
                            if self._ephemeral_instances.get(run.id) is cached_handle.compute:
                                self._ephemeral_instances.pop(run.id, None)
                            if not persistent_ws_volumes and scope.persistent:
                                staged_snapshot = await self._export_replace_snapshot(cached_handle.storage, settings=active_settings)
                            old_compute_to_destroy = cached_handle.compute
                            cached_handle = None
                        elif now_mono - cached_handle.last_renewed_at >= LEASE_RENEW_THROTTLE_SECONDS:
                            try:
                                await _renew_backend_instance(self._backend, cached_handle.compute, ttl_seconds)
                                now = shanghai_now(naive=True)
                                await self._touch_active_lease(sessions, cached_handle.lease_id, now, now + timedelta(seconds=ttl_seconds))
                                cached_handle.last_renewed_at = now_mono
                            except Exception:
                                self._run_handles.pop(run.id, None)
                                await release_backend_client(self._backend, cached_handle.compute)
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

                # 2. 等待休眠/创建过渡态收敛，尝试重连活跃实例（契约失配或缺失一律销毁换新）
                lease = await self._wait_for_lease_ready(sessions, run_id=run.id, scope_key=scope.scope_key, settings=active_settings)
                existing_id = lease.sandbox_id if lease is not None and lease.state == SandboxLeaseState.ACTIVE else None
                snapshot_key = lease.snapshot_storage_key if lease is not None else None
                snapshot_sha = lease.snapshot_sha256 if lease is not None else None
                synced_inputs = dict(lease.synced_inputs or {}) if lease is not None and lease.state == SandboxLeaseState.ACTIVE else {}
                effective_ws_scope = scope.readonly_source_scope_key or scope.scope_key

                compute: ComputeInstance | None = None
                storage: WorkspaceStorage | None = None
                active_contract: ProvisionedSandboxContract = required_contract
                if existing_id and old_compute_to_destroy is None:
                    existing_contract = ProvisionedSandboxContract.from_dict(
                        lease.provisioned_contract_json if (lease is not None and isinstance(lease.provisioned_contract_json, Mapping)) else None
                    )
                    reconnected = await connect_backend_instance(
                        self._backend,
                        existing_id,
                        provisioned_contract=existing_contract,
                        mount_plan=effective_mount_plan,
                    )
                    if reconnected is not None:
                        reconnected_storage = open_backend_storage(
                            self._backend,
                            reconnected,
                            scope_key=effective_ws_scope,
                            lock_registry=self._path_locks,
                        )
                        try:
                            net_ok = True if not require_network_deny else await check_compute_network_deny_satisfied(reconnected)
                        except BaseException:
                            await release_backend_client(self._backend, reconnected)
                            raise
                        if _contract_matches(existing_contract) and net_ok:
                            compute = reconnected
                            storage = reconnected_storage
                            assert existing_contract is not None
                            active_contract = existing_contract
                            with suppress(Exception):
                                await _renew_backend_instance(self._backend, compute, ttl_seconds)
                        else:
                            if not persistent_ws_volumes and scope.persistent:
                                try:
                                    staged_snapshot = await self._export_replace_snapshot(reconnected_storage, settings=active_settings)
                                except BaseException:
                                    await release_backend_client(self._backend, reconnected)
                                    raise
                            old_compute_to_destroy = reconnected
                            old_connected_fresh = True

                # 3. 挂载既有工作区存储并创建新计算实例（Write-Ahead 准入 + CAS 激活）
                if compute is None:
                    synced_inputs = _skill_mount_entries(desired_skill_mounts) if native_skill_mounts else {}
                    local_volume_valid = True
                    if persistent_ws_volumes and scope.persistent and not scope.workspace_readonly:
                        local_volume_valid = await self.verify_persistent_volume_recoverable(sessions, scope, allow_snapshot_restore=True)

                    fork_archive: tuple[Path | None, bytes | None] = (None, None)
                    if scope.parent_scope_key and persistent_ws_volumes:
                        await self.ensure_isolated_workspace_forked(scope, active_settings, ancestor_scopes=ancestor_scopes)
                    elif (
                        (scope.parent_scope_key or (scope.workspace_readonly and scope.readonly_source_scope_key))
                        and not persistent_ws_volumes
                        and not snapshot_key
                        and staged_snapshot is None
                    ):
                        source_key = scope.parent_scope_key or scope.readonly_source_scope_key
                        if source_key:
                            fork_archive = await self._export_parent_workspace_for_fork(sessions, parent_scope_key=source_key, settings=active_settings)

                    reserved_lease_id, prov_token, prov_identity = await self._reserve_provisioning_lease(
                        sessions,
                        scope=scope,
                        settings=active_settings,
                        staging_snapshot=staged_snapshot,
                    )
                    if staged_snapshot is not None:
                        staged_snapshot_persisted = True

                    created_compute: ComputeInstance | None = None
                    migrated_legacy_snapshot = False
                    restored_manifest: str | None = None
                    activated = False
                    fork_file, fork_bytes = fork_archive
                    try:
                        created_compute = await _create_backend_compute(
                            self._backend,
                            mount_plan=effective_mount_plan,
                            ttl_seconds=ttl_seconds,
                            provisioning_identity=prov_identity,
                        )
                        created_storage = open_backend_storage(
                            self._backend,
                            created_compute,
                            scope_key=effective_ws_scope,
                            lock_registry=self._path_locks,
                        )
                        restore_key = staged_snapshot[0] if staged_snapshot is not None else snapshot_key
                        restore_sha = staged_snapshot[1] if staged_snapshot is not None else snapshot_sha
                        if fork_file is not None:
                            import_from_file: Any = getattr(created_storage, "import_snapshot_tar_from_file", None)
                            if callable(import_from_file):
                                await import_from_file(fork_file)
                            else:
                                await created_storage.import_snapshot_tar(await asyncio.to_thread(fork_file.read_bytes))
                        elif fork_bytes:
                            await created_storage.import_snapshot_tar(fork_bytes)
                        elif restore_key:
                            ws_host_dir = created_storage.workspace_dir
                            need_restore = (
                                (staged_snapshot is not None)
                                or (not persistent_ws_volumes)
                                or (not local_volume_valid)
                                or (not await asyncio.to_thread(_has_workspace_files, ws_host_dir if isinstance(ws_host_dir, Path) else None))
                            )
                            if need_restore:
                                try:
                                    if persistent_ws_volumes and isinstance(ws_host_dir, Path):
                                        await asyncio.to_thread(_clear_workspace_dir_contents_sync, ws_host_dir)
                                    await _restore_workspace_snapshot_blob(
                                        created_storage,
                                        snapshot_key=restore_key,
                                        snapshot_sha=restore_sha,
                                        max_bytes=max(MAX_WORKSPACE_BYTES, active_settings.code_sandbox.workspace_max_bytes),
                                        settings=active_settings,
                                    )
                                    if persistent_ws_volumes and isinstance(ws_host_dir, Path):
                                        restored_manifest, restored_outputs = await asyncio.to_thread(compute_workspace_manifest_sync, ws_host_dir)
                                        restored_ver = max(1, int(getattr(lease, "workspace_version", 0) or 0))
                                        await asyncio.to_thread(
                                            sync_workspace_meta_sync,
                                            ws_host_dir,
                                            version=restored_ver,
                                            node_id=current_sandbox_node_id(),
                                            manifest_sha256=restored_manifest,
                                            output_paths=restored_outputs,
                                        )
                                    migrated_legacy_snapshot = persistent_ws_volumes
                                except Exception as exc:
                                    raise WorkspaceUnrecoverableError(
                                        f"工作区快照恢复失败（已保留旧快照，拒绝激活空工作区）：{type(exc).__name__}"
                                    ) from None

                        if scope.workspace_readonly and not persistent_ws_volumes:
                            await _seal_backend_readonly(self._backend, created_compute)
                        if require_network_deny:
                            await assert_compute_network_deny_satisfied(created_compute)

                        now = shanghai_now(naive=True)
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
                            expires_at=now + timedelta(seconds=ttl_seconds),
                        )
                        if not activated:
                            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "会话沙箱预创建租约 CAS 激活冲突，已销毁孤儿实例")
                        compute = created_compute
                        storage = created_storage
                        active_contract = required_contract
                        lease_id = reserved_lease_id
                    except BaseException:
                        if not activated:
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
                                    )
                                )
                        raise
                    finally:
                        if fork_file is not None:
                            with suppress(OSError):
                                await asyncio.to_thread(fork_file.unlink, True)

                    if old_compute_to_destroy is not None:
                        old_to_kill = old_compute_to_destroy
                        old_compute_to_destroy = None
                        with suppress(Exception):
                            await old_to_kill.destroy()

                    cleanup_key = (
                        staged_snapshot[0]
                        if (staged_snapshot is not None and staged_snapshot_persisted)
                        else (snapshot_key if migrated_legacy_snapshot else None)
                    )
                    if cleanup_key:
                        cleared = False
                        try:
                            with system_cross_tenant_scope("sandbox_cleanup_snapshot"):
                                async with sessions.begin() as db:
                                    lease_row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
                                    if (
                                        lease_row is not None
                                        and lease_row.state == SandboxLeaseState.ACTIVE
                                        and int(lease_row.provisioning_generation or 0) == prov_identity.generation
                                        and lease_row.snapshot_storage_key == cleanup_key
                                    ):
                                        lease_row.snapshot_storage_key = None
                                        lease_row.snapshot_sha256 = None
                                        lease_row.snapshot_bytes = 0
                                        if migrated_legacy_snapshot and persistent_ws_volumes:
                                            lease_row.workspace_node_id = current_sandbox_node_id()
                                            if restored_manifest:
                                                lease_row.workspace_manifest_sha256 = restored_manifest
                                        cleared = True
                        except Exception as exc:
                            logger.warning("激活后清理临时快照元数据失败（保留已激活实例） lease_id={} err={}", lease_id, type(exc).__name__)
                        if cleared:
                            with suppress(Exception):
                                await delete_blob(cleanup_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=active_settings.artifact)
                            if staged_snapshot is not None and snapshot_key and snapshot_key != cleanup_key:
                                with suppress(Exception):
                                    await delete_blob(snapshot_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=active_settings.artifact)
                else:
                    now = shanghai_now(naive=True)
                    lease_id = await self._persist_active_lease(
                        sessions,
                        scope=scope,
                        compute=compute,
                        synced_inputs=synced_inputs,
                        provisioned_contract=active_contract,
                        now=now,
                        expires_at=now + timedelta(seconds=ttl_seconds),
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
            if staged_snapshot is not None and not staged_snapshot_persisted:
                with suppress(Exception):
                    await delete_blob(staged_snapshot[0], namespace=SANDBOX_BLOB_NAMESPACE, settings=active_settings.artifact)
            if old_compute_to_destroy is not None and old_connected_fresh:
                await release_backend_client(self._backend, old_compute_to_destroy)

    async def _export_parent_workspace_for_fork(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        parent_scope_key: str,
        settings: AppSettings,
    ) -> tuple[Path | None, bytes | None]:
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
                    parent_storage = open_backend_storage(self._backend, parent_compute, scope_key=parent_scope_key, lock_registry=self._path_locks)
                    export_to_file: Any = getattr(parent_storage, "export_snapshot_tar_to_file", None)
                    if callable(export_to_file):
                        tmp_path = await asyncio.to_thread(_new_snapshot_temp_path)
                        try:
                            await export_to_file(tmp_path)
                            if (await asyncio.to_thread(tmp_path.stat)).st_size > 0:
                                return tmp_path, None
                        except BaseException:
                            with suppress(OSError):
                                await asyncio.to_thread(tmp_path.unlink, True)
                            raise
                        with suppress(OSError):
                            await asyncio.to_thread(tmp_path.unlink, True)
                        return None, None
                    return None, (await parent_storage.export_snapshot_tar()) or None
                except Exception as exc:
                    logger.warning("无卷模式克隆父活跃工作区失败 parent={} err={}", parent_scope_key, type(exc).__name__)
                    return None, None
                finally:
                    await release_backend_client(self._backend, parent_compute)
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
        max_active = int(settings.code_sandbox.max_active_containers)
        admission_wait_s = max(0.0, float(settings.code_sandbox.admission_wait_seconds))
        prov_token = uuid4().hex
        deployment_id = str(getattr(self._backend, "deployment_id", "") or "").strip() or current_deployment_id(settings.code_sandbox)
        deadline = time.monotonic() + admission_wait_s
        in_flight = (SandboxLeaseState.PROVISIONING, SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING)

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
                                count = int(
                                    (
                                        await db.scalar(
                                            select(func.count(SandboxLease.id)).where(
                                                SandboxLease.state.in_(in_flight),
                                                SandboxLease.scope_key != scope.scope_key,
                                            )
                                        )
                                    )
                                    or 0
                                )
                                if max_active <= 0 or count < max_active:
                                    now = shanghai_now(naive=True)
                                    lease = await db.scalar(
                                        select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key).with_for_update()
                                    )
                                    if lease is None:
                                        next_gen = 1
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
                                            provisioning_generation=next_gen,
                                            last_active_at=now,
                                            snapshot_storage_key=staging_snapshot[0] if staging_snapshot is not None else None,
                                            snapshot_sha256=staging_snapshot[1] if staging_snapshot is not None else None,
                                            snapshot_bytes=int(staging_snapshot[2]) if staging_snapshot is not None else 0,
                                        )
                                        db.add(lease)
                                        await db.flush()
                                    else:
                                        if int(lease.tenant_id) != int(scope.tenant_id):
                                            raise SandboxExecutionError(RunCallFailure.PERMISSION_DENIED, "跨租户沙箱租约冲突，拒绝复用其他租户账本行")
                                        next_gen = int(lease.provisioning_generation or 0) + 1
                                        lease.provider = self._backend.backend_name
                                        lease.sandbox_id = None
                                        lease.state = SandboxLeaseState.PROVISIONING
                                        lease.provisioning_token = prov_token
                                        lease.provisioning_started_at = now
                                        lease.provisioning_generation = next_gen
                                        lease.reclaim_token = None
                                        lease.reclaim_started_at = None
                                        lease.last_active_at = now
                                        lease.idle_expires_at = None
                                        if staging_snapshot is not None:
                                            lease.snapshot_storage_key, lease.snapshot_sha256, lease.snapshot_bytes = (
                                                staging_snapshot[0],
                                                staging_snapshot[1],
                                                int(staging_snapshot[2]),
                                            )
                                    lease_id = int(lease.id)
                                    marker = build_creation_marker(
                                        deployment_id=deployment_id,
                                        lease_id=lease_id,
                                        generation=next_gen,
                                        provisioning_token=prov_token,
                                    )
                                    lease.resource_marker = marker
                                    return (
                                        lease_id,
                                        prov_token,
                                        ProvisioningIdentity(
                                            deployment_id=deployment_id,
                                            tenant_id=int(scope.tenant_id),
                                            lease_id=lease_id,
                                            generation=next_gen,
                                            creation_marker=marker,
                                            scope_key=scope.scope_key,
                                        ),
                                    )
                                excess = count - max_active + 1
                                evict_candidates = [
                                    (int(r[0]), str(r[1]))
                                    for r in (
                                        await db.execute(
                                            select(SandboxLease.id, SandboxLease.scope_key)
                                            .where(SandboxLease.state == SandboxLeaseState.ACTIVE, SandboxLease.scope_key != scope.scope_key)
                                            .order_by(SandboxLease.last_active_at.asc(), SandboxLease.id.asc())
                                        )
                                    ).all()
                                ]
                                break
                        except IntegrityError:
                            continue

            local_busy = {h.scope.scope_key for h in self._run_handles.values()}
            evicted = 0
            with system_cross_tenant_scope("sandbox_admission"):
                for cand_id, cand_scope in evict_candidates:
                    if evicted >= excess:
                        break
                    if cand_scope in local_busy:
                        continue
                    outcome = await _hibernate_single_lease(
                        sessions, lease_id=cand_id, backend=self._backend, settings=settings, require_expired_before=None
                    )
                    if outcome in {"hibernated", "destroyed"}:
                        evicted += 1
            if evicted > 0:
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SandboxExecutionError(RunCallFailure.RATE_LIMITED, f"计算沙箱并发已达全局硬上限（{max_active}），请稍后重试")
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
        remote_sid = str(getattr(compute, "instance_id", "") or "").strip()
        if not remote_sid:
            return False
        with system_cross_tenant_scope("sandbox_activate"):
            async with sessions.begin() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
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
                    cur_run = await db.get(AgentRun, run.id)
                    if (
                        cur_run is None
                        or int(cur_run.tenant_id) != int(run.tenant_id)
                        or cur_run.state != RunState.RUNNING
                        or cur_run.lease_token != run.lease_token
                        or int(cur_run.lease_epoch or 0) != int(run.lease_epoch or 0)
                    ):
                        return False
                lease.provider = self._backend.backend_name
                lease.sandbox_id = remote_sid
                lease.state = SandboxLeaseState.ACTIVE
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
    ) -> None:
        del settings
        persistent_ws = bool(getattr(self._backend, "supports_persistent_workspace_volumes", False))
        resolver = getattr(self._backend, "resolve_workspace_host_dir", None)
        ws_dir = resolver(scope.scope_key) if (persistent_ws and callable(resolver)) else None
        has_local_ws = isinstance(ws_dir, Path) and await asyncio.to_thread(_has_workspace_files, ws_dir)
        ledger_active_sid: str | None = None
        activated = False
        with system_cross_tenant_scope("sandbox_rollback"):
            async with sessions.begin() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
                if lease is not None:
                    if (
                        lease.state == SandboxLeaseState.PROVISIONING
                        and lease.provisioning_token == prov_token
                        and int(lease.provisioning_generation or 0) == identity.generation
                    ):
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
                        activated = bool(
                            compute is not None
                            and lease.state == SandboxLeaseState.ACTIVE
                            and lease.sandbox_id == compute.instance_id
                            and int(lease.provisioning_generation or 0) == identity.generation
                            and lease.resource_marker == identity.creation_marker
                        )
        if activated:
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
            else await resolve_sandbox_input_artifacts(sessions, run, max_input_bytes=max_input_bytes, extra_input_ids=extra_input_ids)
        )
        native_skills = bool(getattr(self._backend, "supports_native_skill_mounts", False))
        current_skill_rev = self._run_skill_revision.get(run.id, 0)
        need_skill_sync = not native_skills and handle.hydrated_skill_revision != current_skill_rev and bool(skill_mounts)

        desired_names = {safe_name for safe_name, _ in desired_inputs}
        new_synced = dict(handle.synced_inputs)
        changed = False
        has_siblings = False
        if handle.scope.persistent:
            if any(rid != run.id and item.scope.scope_key == handle.scope.scope_key for rid, item in self._run_handles.items()):
                has_siblings = True
            else:
                is_isolated_sub = run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value
                sibling_filter = (
                    (AgentRun.thread_id == run.thread_id,)
                    if (is_isolated_sub or not handle.scope.session_id)
                    else (AgentRun.session_id == handle.scope.session_id, _uses_session_persistent_workspace_clause())
                )
                async with sessions() as db:
                    has_siblings = (
                        await db.scalar(
                            select(AgentRun.id)
                            .where(
                                *sibling_filter,
                                AgentRun.id != run.id,
                                AgentRun.state.in_((RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)),
                            )
                            .limit(1)
                        )
                    ) is not None

        if not has_siblings:
            for old_key in [k for k in new_synced if not k.startswith(("skill:", "skill_mount:")) and k not in desired_names]:
                await handle.storage.delete_input_file(old_key)
                del new_synced[old_key]
                changed = True

        needs_reseal = False
        verify_input_fn = getattr(handle.storage, "verify_input_manifest", None)
        if callable(verify_input_fn):
            expected = {k: v for k, v in new_synced.items() if not k.startswith(("skill:", "skill_mount:")) and isinstance(v, dict)}
            if expected or desired_inputs:
                corrupted, rogue, tampered = await verify_input_fn(expected)
                for rogue_name in rogue:
                    with suppress(Exception):
                        await handle.storage.delete_input_file(rogue_name)
                for bad_name in corrupted:
                    if bad_name in new_synced:
                        del new_synced[bad_name]
                        changed = True
                needs_reseal = bool(rogue or corrupted or tampered)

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
            new_synced[safe_name] = {"artifact_id": item.id, "sha256": item.sha256, "byte_size": item.byte_size}
            changed = True
            mounted_summary.append({"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size})

        if needs_reseal:
            reseal_fn = getattr(handle.storage, "reseal_input_permissions", None)
            if callable(reseal_fn):
                with suppress(Exception):
                    await reseal_fn()

        if native_skills:
            handle.hydrated_skill_revision = current_skill_rev
        elif need_skill_sync:
            walked = await asyncio.to_thread(_walk_skill_mount_files, skill_mounts)
            desired_keys = {f"skill:{rel}" for rel, _, _, _ in walked}
            if not has_siblings:
                for old_key in [k for k in new_synced if k.startswith("skill:") and k not in desired_keys]:
                    with suppress(FileNotFoundError, ValueError, OSError):
                        await handle.storage.delete_skill_file(old_key.removeprefix("skill:"))
                    del new_synced[old_key]
                    changed = True
            pending = [
                (f"skill:{rel}", rel, digest, size, data)
                for rel, digest, size, data in walked
                if not (
                    isinstance((cur := new_synced.get(f"skill:{rel}")), dict)
                    and cur.get("sha256") == digest
                    and cur.get("byte_size") == size
                )
            ]
            if pending:
                sem = asyncio.Semaphore(8)

                async def _write_one(rel: str, data: bytes) -> None:
                    async with sem:
                        await handle.storage.write_skill_file(rel, data)

                await asyncio.gather(*(_write_one(rel, data) for _, rel, _, _, data in pending))
                for sync_key, _, digest, size, _ in pending:
                    new_synced[sync_key] = {"sha256": digest, "byte_size": size}
                    changed = True
            handle.hydrated_skill_revision = current_skill_rev

        handle.mounted_inputs = mounted_summary
        if changed:
            handle.synced_inputs = await self.save_synced_inputs(
                sessions, handle.lease_id, new_synced, settings.code_sandbox.idle_ttl_seconds, merge_only=has_siblings
            )

    async def _touch_active_lease(self, sessions: async_sessionmaker[AsyncSession], lease_id: int, now: datetime, expires_at: datetime) -> None:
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
        now: datetime,
        expires_at: datetime,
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
        handle = self._run_handles.pop(run_id, None)
        self._run_skill_revision.pop(run_id, None)
        self._run_recorded_output_paths.pop(run_id, None)
        ephemeral = self._ephemeral_instances.pop(run_id, None)
        run_ctx = self._run_contexts.pop(run_id, None)

        if ephemeral is not None:
            destroyed = False
            if handle is not None and run_ctx is not None:
                sessions_factory, active_settings, _, _ = run_ctx
                with suppress(Exception):
                    with system_cross_tenant_scope("sandbox_close_ephemeral"):
                        destroyed = (
                            await _hibernate_single_lease(
                                sessions_factory,
                                lease_id=handle.lease_id,
                                backend=self._backend,
                                settings=active_settings,
                                require_expired_before=None,
                                exclude_run_id=run_id,
                                compute_hint=ephemeral,
                                storage_hint=handle.storage,
                            )
                        ) in {"hibernated", "destroyed"}
            if not destroyed:
                with suppress(Exception):
                    await ephemeral.destroy()
            return

        if handle is not None:
            if handle.scope.ephemeral_compute and run_ctx is not None and not any(
                other.scope.scope_key == handle.scope.scope_key for other in self._run_handles.values()
            ):
                sessions_factory, active_settings, _, _ = run_ctx
                with suppress(Exception):
                    with system_cross_tenant_scope("sandbox_close_ephemeral_compute"):
                        if (
                            await _hibernate_single_lease(
                                sessions_factory,
                                lease_id=handle.lease_id,
                                backend=self._backend,
                                settings=active_settings,
                                require_expired_before=None,
                                exclude_run_id=run_id,
                                compute_hint=handle.compute,
                                storage_hint=handle.storage,
                            )
                        ) in {"hibernated", "destroyed"}:
                            return
            await release_backend_client(self._backend, handle.compute)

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
        seen: set[str] = set(ephemeral_ids)
        for handle in handles:
            if handle.compute.instance_id not in seen:
                seen.add(handle.compute.instance_id)
                await release_backend_client(self._backend, handle.compute)
        if self._owns_backend:
            await self._backend.aclose()


async def _is_lease_busy(db: AsyncSession, lease: SandboxLease, *, exclude_run_id: str | None = None) -> bool:
    active_states = (RunState.RUNNING, RunState.CANCEL_REQUESTED)
    extra = (AgentRun.id != exclude_run_id,) if exclude_run_id else ()
    if ":ro:" in lease.scope_key and (rid := lease.scope_key.rsplit(":ro:", 1)[1]):
        return (await db.scalar(select(AgentRun.id).where(AgentRun.id == rid, AgentRun.state.in_(active_states), *extra).limit(1))) is not None
    if ":sub:" in lease.scope_key and (tid := lease.scope_key.rsplit(":sub:", 1)[1]):
        return (
            await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == tid, AgentRun.state.in_(active_states), *extra).limit(1))
        ) is not None
    if lease.session_id:
        return (
            await db.scalar(
                select(AgentRun.id)
                .where(AgentRun.session_id == lease.session_id, _uses_session_persistent_workspace_clause(), AgentRun.state.in_(active_states), *extra)
                .limit(1)
            )
        ) is not None
    if ":thread:" in lease.scope_key and (tid := lease.scope_key.rsplit(":thread:", 1)[1]):
        return (await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == tid, AgentRun.state.in_(active_states), *extra).limit(1))) is not None
    if ":run:" in lease.scope_key and (rid := lease.scope_key.split(":run:", 1)[1]):
        return (await db.scalar(select(AgentRun.id).where(AgentRun.id == rid, AgentRun.state.in_(active_states), *extra).limit(1))) is not None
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
    reclaim_tok = uuid4().hex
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
        row.reclaim_started_at = shanghai_now(naive=True)
        claimed_scope = row.scope_key
        claimed_persistent = _is_persistent_scope_key(row.scope_key, row.session_id)
        claimed_sandbox_id = row.sandbox_id
        claimed_gen = int(row.provisioning_generation or 0)
        claimed_ver = int(row.workspace_version or 0)
        claimed_node = getattr(row, "workspace_node_id", None)
        claimed_manifest = getattr(row, "workspace_manifest_sha256", None)
        old_snapshot_key = row.snapshot_storage_key

    persistent_ws = bool(getattr(backend, "supports_persistent_workspace_volumes", False))
    new_snap_key: str | None = None
    new_snap_sha: str | None = None
    new_snap_bytes = 0
    verified_ver: int | None = None
    verified_manifest: str | None = None
    verified_node: str | None = None
    snapshot_persisted = False
    export_failed = False

    def _owns_reclaim(row: SandboxLease | None) -> bool:
        return (
            row is not None
            and row.state == SandboxLeaseState.HIBERNATING
            and row.reclaim_token == reclaim_tok
            and int(row.provisioning_generation or 0) == claimed_gen
        )

    def _apply_hibernate_meta(row: SandboxLease) -> None:
        nonlocal snapshot_persisted
        if new_snap_key and not snapshot_persisted:
            row.snapshot_storage_key, row.snapshot_sha256, row.snapshot_bytes = new_snap_key, new_snap_sha, new_snap_bytes
            snapshot_persisted = True
        if verified_ver is not None and verified_ver >= int(row.workspace_version or 0):
            row.workspace_version = verified_ver
            if verified_manifest:
                row.workspace_manifest_sha256 = verified_manifest
            if verified_node:
                row.workspace_node_id = verified_node

    if claimed_sandbox_id:
        compute: ComputeInstance | None = compute_hint if (compute_hint is not None and compute_hint.instance_id == claimed_sandbox_id) else None
        storage: WorkspaceStorage | None = storage_hint if compute is not None else None
        if compute is None:
            try:
                compute = await connect_backend_instance(backend, claimed_sandbox_id)
            except Exception as exc:
                export_failed = True
                logger.warning("休眠连接会话沙箱失败，保留租约延期重试 scope={} err={}", claimed_scope, type(exc).__name__)
        if compute is not None:
            if claimed_persistent and not persistent_ws:
                try:
                    active_storage = storage or open_backend_storage(backend, compute, scope_key=claimed_scope)
                    new_snap_key, new_snap_sha, new_snap_bytes = await _export_workspace_snapshot_to_blob(active_storage, settings=settings)
                    if new_snap_key and new_snap_sha and new_snap_bytes > 0:
                        await verify_blob_integrity(
                            new_snap_key,
                            expected_sha256=new_snap_sha,
                            expected_size=new_snap_bytes,
                            namespace=SANDBOX_BLOB_NAMESPACE,
                            settings=settings.artifact,
                        )
                        verified_ver = max(1, claimed_ver + 1)
                        verified_manifest = new_snap_sha
                    elif claimed_ver > 0 and not old_snapshot_key:
                        raise WorkspaceUnrecoverableError("休眠导出快照为空且无可用历史快照，拒绝销毁计算实例")
                except Exception as exc:
                    export_failed = True
                    if new_snap_key:
                        with suppress(Exception):
                            await delete_blob(new_snap_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
                    new_snap_key, new_snap_sha, new_snap_bytes = None, None, 0
                    logger.warning("休眠导出工作区快照失败，保留活跃容器 scope={} err={}", claimed_scope, type(exc).__name__)
            elif claimed_persistent and persistent_ws:
                resolver = getattr(backend, "resolve_workspace_host_dir", None)
                ws_dir = resolver(claimed_scope) if (claimed_scope and callable(resolver)) else None
                if isinstance(ws_dir, Path):
                    cur_node = current_sandbox_node_id()
                    valid, reason, local_ver, _ = await asyncio.to_thread(
                        _validate_local_volume_against_ledger_sync,
                        ws_dir,
                        committed_ver=claimed_ver,
                        recorded_node=claimed_node,
                        recorded_manifest=claimed_manifest,
                        cur_node=cur_node,
                        check_manifest=False,
                    )
                    if not valid:
                        export_failed = True
                        logger.warning("休眠前校验本地持久卷失败（{}），保留计算实例 scope={}", reason, claimed_scope)
                    else:
                        verified_manifest, outputs = await asyncio.to_thread(compute_workspace_manifest_sync, ws_dir)
                        has_files = await asyncio.to_thread(_has_workspace_files, ws_dir)
                        verified_ver = local_ver if local_ver > 0 else (1 if has_files else claimed_ver)
                        verified_node = cur_node
                        if verified_ver > 0:
                            await asyncio.to_thread(
                                sync_workspace_meta_sync,
                                ws_dir,
                                version=verified_ver,
                                node_id=cur_node,
                                manifest_sha256=verified_manifest,
                                output_paths=outputs,
                            )

            if export_failed:
                await release_backend_client(backend, compute)
            else:
                pre_destroy_ok = True
                if new_snap_key or verified_ver is not None:
                    async with sessions.begin() as db:
                        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
                        if not _owns_reclaim(row):
                            pre_destroy_ok = False
                        else:
                            assert row is not None
                            _apply_hibernate_meta(row)
                if not pre_destroy_ok:
                    await release_backend_client(backend, compute)
                    if new_snap_key and not snapshot_persisted:
                        with suppress(Exception):
                            await delete_blob(new_snap_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
                    return "skipped"
                with suppress(Exception):
                    await compute.destroy()

    if export_failed:
        async with sessions.begin() as db:
            row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
            if _owns_reclaim(row):
                assert row is not None
                row.state = SandboxLeaseState.ACTIVE
                row.reclaim_token = None
                row.reclaim_started_at = None
                row.idle_expires_at = shanghai_now(naive=True) + timedelta(seconds=300)
        return "export_failed"

    target_state = SandboxLeaseState.HIBERNATED if claimed_persistent else SandboxLeaseState.DESTROYED
    cas_lost = False
    async with sessions.begin() as db:
        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
        if not _owns_reclaim(row):
            cas_lost = True
        else:
            assert row is not None
            row.state = target_state
            row.sandbox_id = None
            row.synced_inputs = None
            row.idle_expires_at = None
            row.resource_marker = None
            row.reclaim_token = None
            row.reclaim_started_at = None
            _apply_hibernate_meta(row)
    if cas_lost:
        if new_snap_key and not snapshot_persisted:
            with suppress(Exception):
                await delete_blob(new_snap_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
        return "skipped"
    if new_snap_key and old_snapshot_key and old_snapshot_key != new_snap_key:
        with suppress(Exception):
            await delete_blob(old_snapshot_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
    return "hibernated" if target_state == SandboxLeaseState.HIBERNATED else "destroyed"


async def hibernate_expired_sandboxes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    backend: ComputeBackend,
    settings: AppSettings,
    limit: int = 32,
) -> dict[str, int]:
    now = shanghai_now(naive=True)
    stale_before = now - timedelta(seconds=_HIBERNATING_STALE_SECONDS)
    counts = {"hibernated": 0, "destroyed": 0, "skipped_busy": 0, "recovered_hibernating": 0, "export_failed": 0}
    with system_cross_tenant_scope("sandbox_hibernate"):
        async with sessions() as db:
            stale_col = func.coalesce(SandboxLease.reclaim_started_at, SandboxLease.update_time)
            stale_ids = list(
                (
                    await db.scalars(
                        select(SandboxLease.id)
                        .where(SandboxLease.state == SandboxLeaseState.HIBERNATING, stale_col <= stale_before)
                        .order_by(stale_col)
                        .limit(limit)
                    )
                ).all()
            )
            expired_ids = list(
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
        for lease_id in stale_ids:
            outcome = await _hibernate_single_lease(
                sessions,
                lease_id=lease_id,
                backend=backend,
                settings=settings,
                allow_stale_hibernating_before=stale_before,
            )
            if outcome in ("hibernated", "destroyed"):
                counts["recovered_hibernating"] += 1
            elif outcome != "skipped":
                counts[outcome] += 1
        for lease_id in expired_ids:
            outcome = await _hibernate_single_lease(sessions, lease_id=lease_id, backend=backend, settings=settings, require_expired_before=now)
            if outcome != "skipped":
                counts[outcome] += 1
    return counts


async def reconcile_orphan_sandboxes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    backend: ComputeBackend,
    settings: AppSettings,
) -> dict[str, int]:
    stale_s = max(30, int(settings.code_sandbox.provisioning_stale_seconds))
    legacy_window_s = max(stale_s * 2, int(settings.code_sandbox.idle_ttl_seconds) + stale_s)
    now = shanghai_now(naive=True)
    stale_before = now - timedelta(seconds=stale_s)
    our_deployment = str(getattr(backend, "deployment_id", "") or "").strip() or current_deployment_id(settings.code_sandbox)
    counts = {
        "stale_provisioning_recovered": 0,
        "orphans_killed": 0,
        "skipped_pool": 0,
        "skipped_provisioning": 0,
        "skipped_foreign": 0,
        "skipped_unproven": 0,
        "skipped_claimed": 0,
    }
    persistent_ws = bool(getattr(backend, "supports_persistent_workspace_volumes", False))
    resolver = getattr(backend, "resolve_workspace_host_dir", None)
    cleanup_fn = getattr(backend, "cleanup_provisioning_leak", None)

    with system_cross_tenant_scope("sandbox_reconcile"):
        async with sessions() as db:
            stale_prov_ids = list(
                (
                    await db.scalars(
                        select(SandboxLease.id)
                        .where(
                            SandboxLease.state == SandboxLeaseState.PROVISIONING,
                            or_(SandboxLease.provisioning_started_at.is_(None), SandboxLease.provisioning_started_at <= stale_before),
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
                row = await db.scalar(select(SandboxLease).where(SandboxLease.id == stale_lease_id).with_for_update())
                if row is None or row.state != SandboxLeaseState.PROVISIONING:
                    continue
                if row.provisioning_started_at is not None and row.provisioning_started_at > stale_before:
                    continue
                if row.reclaim_token is not None and row.reclaim_started_at is not None and row.reclaim_started_at > stale_before:
                    counts["skipped_claimed"] += 1
                    continue
                row.reclaim_token, row.reclaim_started_at = reclaim_tok, now
                claimed_scope = row.scope_key
                claimed_persistent = _is_persistent_scope_key(row.scope_key, row.session_id)
                claimed_gen = int(row.provisioning_generation or 0)
                if claimed_gen > 0 and row.resource_marker:
                    claimed_identity = ProvisioningIdentity(our_deployment, int(row.tenant_id), int(row.id), claimed_gen, row.resource_marker, row.scope_key)
            if claimed_identity is not None and callable(cleanup_fn):
                with suppress(Exception):
                    await cleanup_fn(identity=claimed_identity, active_sandbox_id=None)
            ws_dir = resolver(claimed_scope) if (claimed_scope and persistent_ws and callable(resolver)) else None
            has_local_ws = isinstance(ws_dir, Path) and await asyncio.to_thread(_has_workspace_files, ws_dir)
            async with sessions.begin() as db:
                row = await db.scalar(select(SandboxLease).where(SandboxLease.id == stale_lease_id).with_for_update())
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

        list_fn = getattr(backend, "list_managed_sandboxes", None)
        kill_fn = getattr(backend, "kill_remote_sandbox", None)
        if not callable(list_fn) or not callable(kill_fn):
            return counts
        for item in await list_fn():
            sid = str(item.get("id") or "").strip()
            if not sid or str(item.get("state") or "").upper() in {"TERMINATED", "KILLED", "STOPPED"}:
                continue
            meta = item.get("metadata") or {}
            if not isinstance(meta, dict):
                counts["skipped_unproven"] += 1
                continue
            pool_tag = str(meta.get("y_point_pool") or "").strip()
            dep_tag = str(meta.get("y_point_deployment") or "").strip()
            tenant_tag = str(meta.get("y_point_tenant") or "").strip()
            lease_tag = str(meta.get("y_point_lease_id") or "").strip()
            gen_tag = str(meta.get("y_point_generation") or "").strip()
            marker_tag = str(meta.get("y_point_marker") or "").strip()
            created_at = item.get("created_at")

            if pool_tag and not lease_tag:
                counts["skipped_pool"] += 1
                continue
            if dep_tag and dep_tag != our_deployment:
                counts["skipped_foreign"] += 1
                continue
            is_new_tagged = bool(dep_tag and gen_tag and marker_tag and lease_tag)
            if not is_new_tagged:
                if not lease_tag or dep_tag or gen_tag or marker_tag:
                    counts["skipped_unproven"] += 1
                    continue
                if created_at is not None and not _is_remote_created_recent(created_at, now_naive=now, stale_seconds=legacy_window_s):
                    counts["skipped_unproven"] += 1
                    continue

            lease_pk = int(lease_tag) if lease_tag.isdigit() else None
            should_kill = False
            held_lease_id: int | None = None
            held_tok: str | None = None
            async with sessions.begin() as db:
                owner = await db.scalar(
                    select(SandboxLease).where(
                        SandboxLease.sandbox_id == sid,
                        SandboxLease.state.in_((SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING)),
                    )
                )
                row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_pk).with_for_update()) if lease_pk is not None else None
                if owner is not None:
                    matches = (
                        row is not None
                        and row.id == owner.id
                        and (not tenant_tag or tenant_tag == str(int(owner.tenant_id)))
                        and (
                            (not is_new_tagged and int(owner.provisioning_generation or 0) == 0)
                            or (is_new_tagged and str(int(owner.provisioning_generation or 0)) == gen_tag and owner.resource_marker == marker_tag)
                        )
                    )
                    if not matches:
                        counts["skipped_unproven"] += 1
                    continue
                if row is not None:
                    if tenant_tag and tenant_tag != str(int(row.tenant_id)):
                        counts["skipped_unproven"] += 1
                        continue
                    if not is_new_tagged and int(row.provisioning_generation or 0) > 0:
                        counts["skipped_unproven"] += 1
                        continue
                    if row.state == SandboxLeaseState.PROVISIONING and row.provisioning_started_at is not None and row.provisioning_started_at > stale_before:
                        if (not is_new_tagged and (created_at is None or _is_remote_created_recent(created_at, now_naive=now, stale_seconds=stale_s))) or (
                            is_new_tagged and str(int(row.provisioning_generation or 0)) == gen_tag and row.resource_marker == marker_tag
                        ):
                            counts["skipped_provisioning"] += 1
                            continue
                    if row.state in (SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING) and row.sandbox_id == sid and (
                        not is_new_tagged or (str(int(row.provisioning_generation or 0)) == gen_tag and row.resource_marker == marker_tag)
                    ):
                        continue
                    if row.reclaim_token is not None and row.reclaim_started_at is not None and row.reclaim_started_at > stale_before:
                        counts["skipped_claimed"] += 1
                        continue
                    held_tok = uuid4().hex
                    row.reclaim_token, row.reclaim_started_at = held_tok, now
                    held_lease_id = int(row.id)
                should_kill = True

            if not should_kill:
                continue
            try:
                await kill_fn(sid)
                counts["orphans_killed"] += 1
            except Exception as exc:
                logger.warning("控制面对账 GC 查杀幽灵沙箱失败 sid={} err={}", sid, type(exc).__name__)
            finally:
                if held_lease_id is not None and held_tok is not None:
                    with suppress(Exception):
                        async with sessions.begin() as db:
                            settled = await db.scalar(select(SandboxLease).where(SandboxLease.id == held_lease_id).with_for_update())
                            if settled is not None and settled.reclaim_token == held_tok:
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
    raw_key = (
        f"t{scope_ctx.tenant_id}:u{owner_id}:session:{session_id}"
        if (scope_ctx.mode == TenantScopeMode.TENANT and scope_ctx.tenant_id is not None)
        else f"u{owner_id}:session:{session_id}"
    )
    scope_key = _safe_scope_token(raw_key)
    escaped_prefix = f"{_escape_sql_like(scope_key)}:sub:%"
    targets: list[tuple[str, str | None, str | None]] = []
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
            targets.append((lease.scope_key, lease.sandbox_id, lease.snapshot_storage_key))
            lease.state = SandboxLeaseState.DESTROYED
            lease.sandbox_id = None
            lease.snapshot_storage_key = None
            lease.snapshot_sha256 = None
            lease.snapshot_bytes = 0
            lease.synced_inputs = None
            lease.idle_expires_at = None

    persistent_ws = bool(getattr(active_backend, "supports_persistent_workspace_volumes", False))
    ws_root = active_settings.code_sandbox.workspace_dir.strip()
    for lease_scope, sandbox_id, snapshot_key in targets:
        if sandbox_id:
            compute = None
            with suppress(Exception):
                compute = await active_backend.connect(sandbox_id)
            if compute is not None:
                if persistent_ws:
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
        if ws_root:
            ws_dir = Path(ws_root).expanduser() / scope_workspace_subpath(lease_scope)
            if ws_dir.is_dir() and not ws_dir.is_symlink():
                with suppress(PermissionError, FileNotFoundError):
                    await asyncio.to_thread(remove_tree, ws_dir)
        if snapshot_key:
            with suppress(Exception):
                await delete_blob(snapshot_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=active_settings.artifact)


async def _referenced_sandbox_snapshot_keys(db: AsyncSession, keys: list[str]) -> set[str]:
    if not keys:
        return set()
    return {k for k in (await db.scalars(select(SandboxLease.snapshot_storage_key).where(SandboxLease.snapshot_storage_key.in_(keys)))).all() if k is not None}


def register_sandbox_plugins() -> None:
    register_blob_gc_provider(SANDBOX_BLOB_NAMESPACE, _referenced_sandbox_snapshot_keys)
    register_shutdown_hook("sandbox_shared_backend", shutdown_shared_sandbox_backend)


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

    def _sweep(base: Path, should_remove: Callable[[Path], bool]) -> None:
        nonlocal removed
        if not base.is_dir() or base.is_symlink():
            return
        for path in base.iterdir():
            if path.is_symlink() or not path.is_dir() or not should_remove(path):
                continue
            with suppress(PermissionError, FileNotFoundError):
                if path.stat().st_mtime < cutoff:
                    remove_tree(path)
                    removed += 1

    _sweep(
        sandbox_root / SKILL_PACKAGE_CACHE_SUBDIR,
        lambda p: p.name.startswith(".tmp-")
        or (bool(re.fullmatch(r"[a-f0-9]{64}", p.name)) and prune_unreferenced_packages and p.name not in protected_skill_hashes),
    )
    _sweep(sandbox_root / "bwrap-instances", lambda p: p.name.startswith("bwrap-") and p.name not in active_sandbox_ids)
    if (ws_root := active.workspace_dir.strip()):
        _sweep(Path(ws_root).expanduser(), lambda p: bool(re.fullmatch(r"ws-[a-f0-9]{32}", p.name)) and p.name not in protected_workspace_subpaths)
    return removed


async def prune_local_tool_directories(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: CodeSandboxSettings | None = None,
) -> dict:
    active = settings or CodeSandboxSettings()
    cutoff = time.time() - active.resource_grace_seconds
    packages_dir = resolve_sandbox_root(active.storage_dir) / SKILL_PACKAGE_CACHE_SUBDIR
    candidate_hashes = (
        await asyncio.to_thread(
            lambda: [p.name for p in packages_dir.iterdir() if p.is_dir() and not p.is_symlink() and re.fullmatch(r"[a-f0-9]{64}", p.name)]
        )
        if (packages_dir.is_dir() and not packages_dir.is_symlink())
        else []
    )
    hash_loader = _REFERENCED_SKILL_HASH_LOADER.get()
    active_ids: set[str] = set()
    mounted_hashes: set[str] = set()
    protected_ws: set[str] = set()
    db_hashes: set[str] = set()
    with system_cross_tenant_scope("sandbox_local_dir_gc"):
        async with sessions() as db:
            rows = (
                await db.execute(
                    select(SandboxLease.state, SandboxLease.scope_key, SandboxLease.sandbox_id, SandboxLease.synced_inputs).where(
                        SandboxLease.state.in_(
                            (SandboxLeaseState.PROVISIONING, SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING, SandboxLeaseState.HIBERNATED)
                        )
                    )
                )
            ).all()
            for state, lease_scope, sid, synced in rows:
                if lease_scope:
                    protected_ws.add(scope_workspace_subpath(lease_scope))
                if state in (SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING):
                    if sid is not None:
                        active_ids.add(sid)
                    if isinstance(synced, Mapping):
                        mounted_hashes.update(_extract_mounted_skill_hashes(synced).values())
            if hash_loader is not None and candidate_hashes:
                db_hashes = set(await hash_loader(db, candidate_hashes))
    removed_dirs = await asyncio.to_thread(
        _prune_directories,
        active_sandbox_ids=active_ids,
        protected_skill_hashes=mounted_hashes | db_hashes,
        protected_workspace_subpaths=protected_ws,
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
