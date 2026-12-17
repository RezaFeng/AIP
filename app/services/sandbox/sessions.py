import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import hashlib
import os
from pathlib import Path
import re
import stat
import tempfile
import time
from typing import Any, Literal
from uuid import uuid4

from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import SandboxBackendMode, SandboxLeaseState
from app.core.lifespan import register_shutdown_hook
from app.core.settings import (
    SKILL_PACKAGE_CACHE_SUBDIR,
    AppSettings,
    CodeSandboxSettings,
    resolve_sandbox_root,
)
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
from app.db.redis_client import get_redis_pool
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    delete_blob,
    open_blob_stream,
    read_blob,
    register_blob_gc_provider,
    store_blob,
    write_bytes_blob,
)
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.sandbox.contract import (
    MAX_WORKSPACE_BYTES,
    SandboxBackend,
    SandboxConfigurationError,
    SandboxExecutionError,
    SandboxInstance,
    SandboxResourceSpec,
    SandboxSkillMount,
    remove_tree,
    resolve_sandbox_resource_spec,
    scope_workspace_subpath,
)
from app.services.sandbox.opensandbox import OpenSandboxBackend


SandboxSkillMountLoader = Callable[
    [async_sessionmaker[AsyncSession], str, int, AppSettings],
    Awaitable[Sequence[SandboxSkillMount]],
]
_SANDBOX_SKILL_MOUNT_LOADER: SandboxSkillMountLoader | None = None

ReferencedSkillHashLoader = Callable[
    [AsyncSession, Sequence[str]],
    Awaitable[set[str]],
]
_REFERENCED_SKILL_HASH_LOADER: ReferencedSkillHashLoader | None = None

_SHARED_SANDBOX_BACKEND: SandboxBackend | None = None
_SHARED_SANDBOX_BACKEND_KEY: tuple[object, ...] | None = None
_RETIRED_SANDBOX_BACKENDS: list[SandboxBackend] = []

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


async def _export_workspace_for_rebuild(instance: SandboxInstance) -> tuple[Path | None, bytes | None]:
    export_to_file: Any = getattr(instance, "export_workspace_tar_to_file", None)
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
    archive = await instance.export_workspace_tar()
    return None, archive or None


async def _export_workspace_snapshot_to_blob(
    instance: SandboxInstance,
    *,
    settings: AppSettings,
) -> tuple[str | None, str | None, int]:
    export_to_file: Any = getattr(instance, "export_workspace_tar_to_file", None)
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

    archive = await instance.export_workspace_tar()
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
    instance: SandboxInstance,
    *,
    snapshot_key: str,
    snapshot_sha: str | None,
    max_bytes: int,
    settings: AppSettings,
) -> None:
    import_from_file: Any = getattr(instance, "import_workspace_tar_from_file", None)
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
    await instance.import_workspace_tar(archive)


def register_sandbox_skill_mount_loader(loader: SandboxSkillMountLoader) -> None:
    global _SANDBOX_SKILL_MOUNT_LOADER
    _SANDBOX_SKILL_MOUNT_LOADER = loader


def register_referenced_skill_hash_loader(loader: ReferencedSkillHashLoader) -> None:
    global _REFERENCED_SKILL_HASH_LOADER
    _REFERENCED_SKILL_HASH_LOADER = loader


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


def _has_workspace_files(ws_dir: Path | None) -> bool:
    if ws_dir is None or not ws_dir.is_dir() or ws_dir.is_symlink():
        return False
    for entry in ws_dir.iterdir():
        if entry.name == "output" and entry.is_dir() and not entry.is_symlink():
            if any(entry.iterdir()):
                return True
            continue
        return True
    return False


def _attach_workspace_dir(backend: SandboxBackend, instance: SandboxInstance, scope_key: str) -> None:
    if getattr(instance, "workspace_dir", None) is not None:
        return
    resolver = getattr(backend, "resolve_workspace_host_dir", None)
    if callable(resolver):
        ws_dir = resolver(scope_key)
        if isinstance(ws_dir, Path):
            with suppress(AttributeError):
                setattr(instance, "workspace_dir", ws_dir)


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


def resolve_default_sandbox_backend(settings: AppSettings) -> SandboxBackend:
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
        settings.run.redis_enabled,
    )


def get_shared_sandbox_backend(settings: AppSettings) -> SandboxBackend:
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
    backends: list[SandboxBackend] = []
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


async def _close_client_if_supported(instance: SandboxInstance) -> None:
    close_client = getattr(instance, "close_client", None)
    if callable(close_client):
        with suppress(Exception):
            await close_client()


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


@dataclass(slots=True)
class ManagedSandboxHandle:
    lease_id: int
    scope: SandboxScope
    instance: SandboxInstance
    synced_inputs: dict[str, dict[str, str | int]]
    mounted_inputs: list[dict[str, str | int]] = field(default_factory=list)
    last_renewed_at: float = 0.0
    hydrated_skill_revision: int | None = None


def resolve_sandbox_scope(run: AgentRun) -> SandboxScope:
    tid_prefix = f"t{run.tenant_id}"
    if run.space_id:
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:space:{run.space_id}:sub:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
            )
        if run.session_id:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:space:{run.space_id}:session:{run.session_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
            )
        if run.parent_run_id is None and run.automation_id is None:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:space:{run.space_id}:thread:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=None,
                persistent=True,
            )
    if run.session_id:
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            return SandboxScope(
                scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:session:{run.session_id}:sub:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
            )
        return SandboxScope(
            scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:session:{run.session_id}"),
            owner_id=run.owner_id,
            session_id=run.session_id,
            persistent=True,
        )
    return SandboxScope(
        scope_key=_safe_scope_token(f"{tid_prefix}:u{run.owner_id}:run:{run.id}"),
        owner_id=run.owner_id,
        session_id=None,
        persistent=False,
    )


def _is_persistent_scope_key(scope_key: str, session_id: str | None) -> bool:
    if session_id:
        return True
    return ":run:" not in scope_key and (":thread:" in scope_key or ":sub:" in scope_key)


class SandboxSessionManager:
    def __init__(
        self,
        *,
        backend: SandboxBackend | None = None,
        settings: AppSettings | None = None,
        owns_backend: bool = True,
    ) -> None:
        self._settings = settings if settings is not None else AppSettings()
        self._backend = backend if backend is not None else resolve_default_sandbox_backend(self._settings)
        self._owns_backend = owns_backend
        # 句柄严格绑定在活跃 Run 上：close_run 释放本地 HTTP 客户端，不保留跨 Run 永久连接池缓存
        self._ephemeral_instances: dict[str, SandboxInstance] = {}
        self._run_handles: dict[str, ManagedSandboxHandle] = {}
        self._run_skill_revision: dict[str, int] = {}
        # 引用计数的进程内租约锁：最后一个持有者释放后自动 pop，避免长运行进程字典膨胀
        self._scope_locks: dict[str, tuple[asyncio.Lock, int]] = {}

    def has_active_run(self, run_id: str) -> bool:
        return run_id in self._run_handles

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
    def backend(self) -> SandboxBackend:
        return self._backend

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
        scope = resolve_sandbox_scope(run)
        native_skill_mounts = bool(getattr(self._backend, "supports_native_skill_mounts", False))
        persistent_ws_volumes = bool(getattr(self._backend, "supports_persistent_workspace_volumes", False))
        desired_skill_mounts: list[SandboxSkillMount] = (
            list(await _SANDBOX_SKILL_MOUNT_LOADER(sessions, run.id, run.owner_id, active_settings))
            if hydrate and _SANDBOX_SKILL_MOUNT_LOADER is not None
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
        rebuilt_workspace_archive: bytes | None = None
        rebuilt_workspace_file: Path | None = None

        try:
            async with self._acquire_scope_lock(scope.scope_key, redis_enabled=active_settings.run.redis_enabled):
                cached_handle = self._run_handles.get(run.id)
                if cached_handle is not None:
                    # 轻量核对 DB 租约活性，避免外部销毁会话后继续复用失效句柄
                    async with sessions() as db:
                        row = (await db.execute(select(SandboxLease.state, SandboxLease.sandbox_id).where(SandboxLease.id == cached_handle.lease_id))).first()
                    if row is None or row[0] != SandboxLeaseState.ACTIVE or row[1] != cached_handle.instance.sandbox_id:
                        self._run_handles.pop(run.id, None)
                        await _close_client_if_supported(cached_handle.instance)
                        cached_handle = None
                    elif native_skill_mounts and hydrate and _extract_mounted_skill_hashes(cached_handle.synced_inputs) != desired_mount_hashes:
                        if not persistent_ws_volumes:
                            with suppress(Exception):
                                rebuilt_workspace_file, rebuilt_workspace_archive = await _export_workspace_for_rebuild(
                                    cached_handle.instance
                                )
                        with suppress(Exception):
                            await cached_handle.instance.destroy()
                        self._run_handles.pop(run.id, None)
                        cached_handle = None
                    elif now_mono - cached_handle.last_renewed_at >= LEASE_RENEW_THROTTLE_SECONDS:
                        try:
                            await cached_handle.instance.renew(ttl_seconds)
                            now = shanghai_now(naive=True)
                            await self._touch_active_lease(sessions, cached_handle.lease_id, now, now + timedelta(seconds=ttl_seconds))
                            cached_handle.last_renewed_at = now_mono
                        except Exception:
                            self._run_handles.pop(run.id, None)
                            await _close_client_if_supported(cached_handle.instance)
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
                while True:
                    async with sessions() as db:
                        lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
                    if lease is not None and lease.state == SandboxLeaseState.HIBERNATING:
                        stale_before = shanghai_now(naive=True) - timedelta(seconds=_HIBERNATING_STALE_SECONDS)
                        if lease.update_time is not None and lease.update_time <= stale_before:
                            break
                        if time.monotonic() < wait_deadline:
                            await asyncio.sleep(0.15)
                            continue
                        raise SandboxExecutionError(
                            RunCallFailure.REMOTE_ERROR,
                            "会话沙箱正在休眠保存快照，请稍后重试",
                        )
                    break

                existing_id = lease.sandbox_id if lease is not None and lease.state == SandboxLeaseState.ACTIVE else None
                snapshot_key = lease.snapshot_storage_key if lease is not None else None
                snapshot_sha = lease.snapshot_sha256 if lease is not None else None
                synced_inputs = dict(lease.synced_inputs or {}) if lease is not None and lease.state == SandboxLeaseState.ACTIVE else {}

                instance: SandboxInstance | None = None
                created_new = False
                if existing_id and rebuilt_workspace_archive is None and rebuilt_workspace_file is None:
                    instance = await self._backend.connect_session_sandbox(existing_id)
                    if instance is not None:
                        if native_skill_mounts and hydrate and _extract_mounted_skill_hashes(synced_inputs) != desired_mount_hashes:
                            if not persistent_ws_volumes:
                                with suppress(Exception):
                                    rebuilt_workspace_file, rebuilt_workspace_archive = await _export_workspace_for_rebuild(
                                        instance
                                    )
                            with suppress(Exception):
                                await instance.destroy()
                            instance = None
                        else:
                            if persistent_ws_volumes:
                                _attach_workspace_dir(self._backend, instance, scope.scope_key)
                            with suppress(Exception):
                                await instance.renew(ttl_seconds)

                if instance is None:
                    synced_inputs = _skill_mount_entries(desired_skill_mounts) if native_skill_mounts else {}
                    run_input_bytes = (
                        sum(int(art.byte_size or 0) for _, art in preloaded_inputs)
                        if preloaded_inputs is not None
                        else 0
                    )
                    resource_spec: SandboxResourceSpec = resolve_sandbox_resource_spec(
                        active_settings.code_sandbox,
                        input_bytes=run_input_bytes,
                    )
                    await self._enforce_active_container_admission(
                        sessions,
                        active_settings,
                        exclude_scope_key=scope.scope_key,
                    )
                    logger.info(
                        "创建会话沙箱 scope={} profile={} cpus={} memory_mib={} input_bytes={}",
                        scope.scope_key,
                        resource_spec.profile,
                        resource_spec.cpus,
                        resource_spec.memory_mib,
                        run_input_bytes,
                    )
                    instance = await self._backend.create_session_sandbox(
                        scope_key=scope.scope_key,
                        ttl_seconds=ttl_seconds,
                        skill_mounts=desired_skill_mounts,
                        resource_spec=resource_spec,
                    )
                    created_new = True
                    migrated_legacy_snapshot = False
                    try:
                        if rebuilt_workspace_file is not None:
                            try:
                                import_from_file: Any = getattr(instance, "import_workspace_tar_from_file", None)
                                if callable(import_from_file):
                                    await import_from_file(rebuilt_workspace_file)
                                else:
                                    archive_bytes = await asyncio.to_thread(rebuilt_workspace_file.read_bytes)
                                    await instance.import_workspace_tar(archive_bytes)
                            except Exception as exc:
                                logger.warning("重建沙箱恢复工作区失败 scope={} err={}", scope.scope_key, type(exc).__name__)
                            finally:
                                with suppress(OSError):
                                    await asyncio.to_thread(rebuilt_workspace_file.unlink, True)
                                rebuilt_workspace_file = None
                        elif rebuilt_workspace_archive:
                            try:
                                await instance.import_workspace_tar(rebuilt_workspace_archive)
                            except Exception as exc:
                                logger.warning("重建沙箱恢复工作区失败 scope={} err={}", scope.scope_key, type(exc).__name__)
                        elif snapshot_key:
                            ws_host_dir = getattr(instance, "workspace_dir", None)
                            need_restore = (not persistent_ws_volumes) or (
                                not await asyncio.to_thread(_has_workspace_files, ws_host_dir if isinstance(ws_host_dir, Path) else None)
                            )
                            if need_restore:
                                try:
                                    await _restore_workspace_snapshot_blob(
                                        instance,
                                        snapshot_key=snapshot_key,
                                        snapshot_sha=snapshot_sha,
                                        max_bytes=max(MAX_WORKSPACE_BYTES, active_settings.code_sandbox.workspace_max_bytes),
                                        settings=active_settings,
                                    )
                                    migrated_legacy_snapshot = persistent_ws_volumes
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
                        if migrated_legacy_snapshot and snapshot_key:
                            async with sessions.begin() as db:
                                lease_row = await db.get(SandboxLease, lease_id)
                                if lease_row is not None and lease_row.snapshot_storage_key == snapshot_key:
                                    lease_row.snapshot_storage_key = None
                                    lease_row.snapshot_sha256 = None
                                    lease_row.snapshot_bytes = 0
                            with suppress(Exception):
                                await delete_blob(
                                    snapshot_key,
                                    namespace=SANDBOX_BLOB_NAMESPACE,
                                    settings=active_settings.artifact,
                                )
                    except BaseException:
                        if created_new:
                            with suppress(Exception):
                                await instance.destroy()
                        raise
                else:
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
            if rebuilt_workspace_file is not None:
                with suppress(OSError):
                    await asyncio.to_thread(rebuilt_workspace_file.unlink, True)

    async def _enforce_active_container_admission(
        self,
        sessions: async_sessionmaker[AsyncSession],
        active_settings: AppSettings,
        *,
        exclude_scope_key: str,
    ) -> None:
        max_active = int(active_settings.code_sandbox.max_active_containers)
        if max_active <= 0:
            return
        with system_cross_tenant_scope("sandbox_admission"):
            async with sessions() as db:
                active_rows = list(
                    (
                        await db.execute(
                            select(SandboxLease.id, SandboxLease.scope_key)
                            .where(
                                SandboxLease.state == SandboxLeaseState.ACTIVE,
                                SandboxLease.scope_key != exclude_scope_key,
                            )
                            .order_by(SandboxLease.last_active_at.asc(), SandboxLease.id.asc())
                        )
                    ).all()
                )
            excess = len(active_rows) - max_active + 1
            if excess <= 0:
                return
            local_busy_scopes = {h.scope.scope_key for h in self._run_handles.values()}
            evicted = 0
            for lease_id, row_scope_key in active_rows:
                if evicted >= excess:
                    break
                if row_scope_key in local_busy_scopes:
                    continue
                outcome = await _hibernate_single_lease(
                    sessions,
                    lease_id=int(lease_id),
                    backend=self._backend,
                    settings=active_settings,
                    require_expired_before=None,
                )
                if outcome in {"hibernated", "destroyed"}:
                    evicted += 1
                    logger.info(
                        "活跃沙箱达上限，LRU 回收空闲实例 scope={} outcome={} max_active={}",
                        row_scope_key,
                        outcome,
                        max_active,
                    )
            if evicted < excess:
                logger.warning(
                    "活跃沙箱达上限但空闲实例不足，允许本次突发创建 remaining_excess={} max_active={}",
                    excess - evicted,
                    max_active,
                )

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
                        AgentRun.workspace_mode != AgentWorkspaceMode.ISOLATED.value,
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
                mounted_summary.append({"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size})
                continue
            try:
                blob = await read_blob(item.storage_key, max_bytes=max_input_bytes, settings=settings.artifact)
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
            mounted_summary.append({"artifact_id": item.id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": item.byte_size})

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
                            await handle.instance.delete_skill_file(stale_rel)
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
                        await handle.instance.write_skill_file(rel, data)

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
                            provider=self._backend.backend_name,
                            sandbox_id=instance.sandbox_id,
                            state=SandboxLeaseState.ACTIVE,
                            synced_inputs=synced_inputs,
                            last_active_at=now,
                            idle_expires_at=expires_at,
                        )
                        db.add(lease)
                        await db.flush()
                    else:
                        lease.provider = self._backend.backend_name
                        lease.sandbox_id = instance.sandbox_id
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
        ephemeral = self._ephemeral_instances.pop(run_id, None)
        if ephemeral is not None:
            with suppress(Exception):
                await ephemeral.destroy()
        elif handle is not None:
            await _close_client_if_supported(handle.instance)

    async def aclose(self) -> None:
        handles = list(self._run_handles.values())
        self._run_handles.clear()
        self._run_skill_revision.clear()
        ephemeral_ids = {inst.sandbox_id for inst in self._ephemeral_instances.values()}
        for inst in list(self._ephemeral_instances.values()):
            with suppress(Exception):
                await inst.destroy()
        self._ephemeral_instances.clear()
        closed_ids: set[str] = set()
        for handle in handles:
            sid = handle.instance.sandbox_id
            if sid in ephemeral_ids or sid in closed_ids:
                continue
            closed_ids.add(sid)
            await _close_client_if_supported(handle.instance)
        if self._owns_backend:
            await self._backend.aclose()


async def _is_lease_busy(db: AsyncSession, lease: SandboxLease) -> bool:
    active_states = (RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)
    if ":sub:" in lease.scope_key:
        thread_id = lease.scope_key.rsplit(":sub:", 1)[1]
        if thread_id:
            busy = await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == thread_id, AgentRun.state.in_(active_states)).limit(1))
            return busy is not None
    if lease.session_id:
        busy = await db.scalar(select(AgentRun.id).where(AgentRun.session_id == lease.session_id, AgentRun.state.in_(active_states)).limit(1))
        return busy is not None
    if ":thread:" in lease.scope_key:
        thread_id = lease.scope_key.rsplit(":thread:", 1)[1]
        if thread_id:
            busy = await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == thread_id, AgentRun.state.in_(active_states)).limit(1))
            return busy is not None
    if ":run:" in lease.scope_key:
        run_id = lease.scope_key.split(":run:", 1)[1]
        if run_id:
            busy = await db.scalar(select(AgentRun.id).where(AgentRun.id == run_id, AgentRun.state.in_(active_states)).limit(1))
            return busy is not None
    return False


async def _hibernate_single_lease(
    sessions: async_sessionmaker[AsyncSession],
    *,
    lease_id: int,
    backend: SandboxBackend,
    settings: AppSettings,
    require_expired_before: datetime | None = None,
) -> Literal["hibernated", "destroyed", "skipped_busy", "export_failed", "skipped"]:
    # 原子 CAS 抢占 ACTIVE -> HIBERNATING，防止新请求在导出 tar 期间并发写入或续期丢失数据
    claimed_scope: str | None = None
    claimed_persistent = False
    claimed_sandbox_id: str | None = None
    old_snapshot_key: str | None = None
    async with sessions.begin() as db:
        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
        if row is None or row.state != SandboxLeaseState.ACTIVE:
            return "skipped"
        if require_expired_before is not None and (row.idle_expires_at is None or row.idle_expires_at > require_expired_before):
            return "skipped"
        if await _is_lease_busy(db, row):
            return "skipped_busy"
        row.state = SandboxLeaseState.HIBERNATING
        claimed_scope = row.scope_key
        claimed_persistent = _is_persistent_scope_key(row.scope_key, row.session_id)
        claimed_sandbox_id = row.sandbox_id
        old_snapshot_key = row.snapshot_storage_key

    new_snapshot_key: str | None = None
    new_snapshot_sha: str | None = None
    new_snapshot_bytes = 0
    export_failed = False
    persistent_ws_volumes = bool(getattr(backend, "supports_persistent_workspace_volumes", False))
    if claimed_sandbox_id:
        inst = None
        try:
            inst = await backend.connect_session_sandbox(claimed_sandbox_id)
        except Exception as exc:
            export_failed = True
            logger.warning(
                "休眠连接会话沙箱失败，保留租约并延期重试 scope={} err={}",
                claimed_scope,
                type(exc).__name__,
            )
        if inst is not None:
            if claimed_persistent and not persistent_ws_volumes:
                try:
                    new_snapshot_key, new_snapshot_sha, new_snapshot_bytes = await _export_workspace_snapshot_to_blob(
                        inst,
                        settings=settings,
                    )
                except Exception as exc:
                    export_failed = True
                    logger.warning(
                        "休眠导出工作区快照失败，保留活跃容器并延期重试 scope={} err={}",
                        claimed_scope,
                        type(exc).__name__,
                    )
            if export_failed:
                await _close_client_if_supported(inst)
            else:
                with suppress(Exception):
                    await inst.destroy()

    if export_failed:
        async with sessions.begin() as db:
            row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
            if row is not None and row.state == SandboxLeaseState.HIBERNATING:
                row.state = SandboxLeaseState.ACTIVE
                row.idle_expires_at = shanghai_now(naive=True) + timedelta(seconds=300)
        return "export_failed"

    target_state = SandboxLeaseState.HIBERNATED if claimed_persistent else SandboxLeaseState.DESTROYED
    async with sessions.begin() as db:
        row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
        if row is None or row.state != SandboxLeaseState.HIBERNATING:
            if new_snapshot_key:
                with suppress(Exception):
                    await delete_blob(
                        new_snapshot_key,
                        namespace=SANDBOX_BLOB_NAMESPACE,
                        settings=settings.artifact,
                    )
            return "skipped"
        row.state = target_state
        row.sandbox_id = None
        row.synced_inputs = None
        row.idle_expires_at = None
        if new_snapshot_key:
            row.snapshot_storage_key = new_snapshot_key
            row.snapshot_sha256 = new_snapshot_sha
            row.snapshot_bytes = new_snapshot_bytes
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
    backend: SandboxBackend,
    settings: AppSettings,
    limit: int = 32,
) -> dict[str, int]:
    now = shanghai_now(naive=True)
    stale_hibernating_before = now - timedelta(seconds=_HIBERNATING_STALE_SECONDS)
    counts = {"hibernated": 0, "destroyed": 0, "skipped_busy": 0, "recovered_hibernating": 0, "export_failed": 0}
    with system_cross_tenant_scope("sandbox_hibernate"):
        async with sessions() as db:
            stale_hibernating_ids = list(
                (
                    await db.scalars(
                        select(SandboxLease.id)
                        .where(
                            SandboxLease.state == SandboxLeaseState.HIBERNATING,
                            SandboxLease.update_time <= stale_hibernating_before,
                        )
                        .order_by(SandboxLease.update_time)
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

        # 自愈回收上次 Worker 崩溃遗留的超时 HIBERNATING 租约
        for lease_id in stale_hibernating_ids:
            stale_sandbox_id: str | None = None
            stale_persistent = False
            async with sessions.begin() as db:
                row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
                if row is None or row.state != SandboxLeaseState.HIBERNATING or row.update_time > stale_hibernating_before:
                    continue
                stale_sandbox_id = row.sandbox_id
                stale_persistent = _is_persistent_scope_key(row.scope_key, row.session_id)
            if stale_sandbox_id:
                inst = None
                with suppress(Exception):
                    inst = await backend.connect_session_sandbox(stale_sandbox_id)
                if inst is not None:
                    with suppress(Exception):
                        await inst.destroy()
            target_state = SandboxLeaseState.HIBERNATED if stale_persistent else SandboxLeaseState.DESTROYED
            async with sessions.begin() as db:
                row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
                if row is None or row.state != SandboxLeaseState.HIBERNATING:
                    continue
                row.state = target_state
                row.sandbox_id = None
                row.synced_inputs = None
                row.idle_expires_at = None
            counts["recovered_hibernating"] += 1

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


async def destroy_scope_sandbox(
    sessions: async_sessionmaker[AsyncSession],
    *,
    owner_id: int,
    session_id: str | None = None,
    backend: SandboxBackend | None = None,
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
            inst = None
            with suppress(Exception):
                inst = await active_backend.connect_session_sandbox(sandbox_id)
            if inst is not None:
                if persistent_ws_volumes:
                    with suppress(Exception):
                        await inst.exec_bash(
                            "rm -rf /workspace/* /workspace/.[!.]* /workspace/..?*",
                            cwd="/workspace",
                            timeout_seconds=15,
                        )
                with suppress(Exception):
                    await inst.destroy()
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
    hash_loader = _REFERENCED_SKILL_HASH_LOADER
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
    "destroy_scope_sandbox",
    "get_shared_sandbox_backend",
    "hibernate_expired_sandboxes",
    "prune_local_tool_directories",
    "register_referenced_skill_hash_loader",
    "register_sandbox_plugins",
    "register_sandbox_skill_mount_loader",
    "resolve_default_sandbox_backend",
    "resolve_sandbox_scope",
    "shutdown_shared_sandbox_backend",
]
