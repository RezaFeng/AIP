import asyncio
import hashlib
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import timedelta
from uuid import uuid4

from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import RunState
from app.core.enums.tool import SandboxBackendMode, SandboxLeaseState
from app.core.lifespan import register_shutdown_hook
from app.core.settings import AppSettings
from app.db.redis_client import get_redis_pool
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.tool import SandboxLease
from app.services.artifacts.access import resolve_sandbox_input_artifacts, sandbox_input_hydration_watermark
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    artifact_root,
    delete_blob,
    read_blob,
    register_blob_gc_provider,
    write_bytes_blob,
)
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.sandbox.contract import MAX_WORKSPACE_BYTES, SandboxBackend, SandboxInstance
from app.services.sandbox.opensandbox import OpenSandboxBackend


@dataclass(frozen=True, slots=True)
class SandboxSkillFileSpec:
    rel_path: str
    sha256: str
    byte_size: int
    read_bytes: Callable[[], Awaitable[bytes]]


SandboxSkillPackageLoader = Callable[
    [async_sessionmaker[AsyncSession], str, int, AppSettings],
    Awaitable[Sequence[SandboxSkillFileSpec]],
]
_SANDBOX_SKILL_PACKAGE_LOADER: SandboxSkillPackageLoader | None = None

_SHARED_SANDBOX_BACKEND: SandboxBackend | None = None
_SHARED_SANDBOX_BACKEND_KEY: tuple[object, ...] | None = None

LEASE_RENEW_THROTTLE_SECONDS = 60.0
_REDIS_SCOPE_LOCK_TTL_SECONDS = 45
_REDIS_SCOPE_LOCK_WAIT_SECONDS = 15.0
_HIBERNATING_WAIT_SECONDS = 5.0
_REDIS_UNLOCK_LUA = (
    "if redis.call('get', KEYS[1]) == ARGV[1] then "
    "return redis.call('del', KEYS[1]) "
    "else return 0 end"
)


def register_sandbox_skill_package_loader(loader: SandboxSkillPackageLoader) -> None:
    global _SANDBOX_SKILL_PACKAGE_LOADER
    _SANDBOX_SKILL_PACKAGE_LOADER = loader


def resolve_default_sandbox_backend(settings: AppSettings) -> SandboxBackend:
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
    _SHARED_SANDBOX_BACKEND = resolve_default_sandbox_backend(settings)
    _SHARED_SANDBOX_BACKEND_KEY = key
    return _SHARED_SANDBOX_BACKEND


async def shutdown_shared_sandbox_backend() -> None:
    global _SHARED_SANDBOX_BACKEND, _SHARED_SANDBOX_BACKEND_KEY
    backend = _SHARED_SANDBOX_BACKEND
    _SHARED_SANDBOX_BACKEND = None
    _SHARED_SANDBOX_BACKEND_KEY = None
    if backend is not None:
        with suppress(Exception):
            await backend.aclose()


def _safe_scope_token(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_:.-]", "_", raw).strip("._-")
    return (cleaned or "default")[:120]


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
    hydrated_signature: tuple[object, ...] | None = None


def resolve_sandbox_scope(run: AgentRun) -> SandboxScope:
    if run.session_id:
        if run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value:
            return SandboxScope(
                scope_key=_safe_scope_token(f"u{run.owner_id}:session:{run.session_id}:sub:{run.thread_id}"),
                owner_id=run.owner_id,
                session_id=run.session_id,
                persistent=True,
            )
        return SandboxScope(
            scope_key=_safe_scope_token(f"u{run.owner_id}:session:{run.session_id}"),
            owner_id=run.owner_id,
            session_id=run.session_id,
            persistent=True,
        )
    return SandboxScope(
        scope_key=_safe_scope_token(f"u{run.owner_id}:run:{run.id}"),
        owner_id=run.owner_id,
        session_id=None,
        persistent=False,
    )


class SandboxSessionManager:
    def __init__(self, *, backend: SandboxBackend | None = None, settings: AppSettings | None = None) -> None:
        self._settings = settings if settings is not None else AppSettings()
        self._backend = backend if backend is not None else resolve_default_sandbox_backend(self._settings)
        self._ephemeral_instances: dict[str, SandboxInstance] = {}
        self._active_instances: dict[str, SandboxInstance] = {}
        self._run_handles: dict[str, ManagedSandboxHandle] = {}
        self._run_skill_revision: dict[str, int] = {}
        # 引用计数的进程内租约锁：最后一个持有者释放后自动 pop，避免长运行进程字典膨胀
        self._scope_locks: dict[str, tuple[asyncio.Lock, int]] = {}

    @asynccontextmanager
    async def _acquire_scope_lock(self, scope_key: str, *, redis_enabled: bool) -> AsyncIterator[None]:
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
                        deadline = time.monotonic() + _REDIS_SCOPE_LOCK_WAIT_SECONDS
                        while True:
                            ok = await redis_client.set(
                                redis_key,
                                redis_token,
                                nx=True,
                                ex=_REDIS_SCOPE_LOCK_TTL_SECONDS,
                            )
                            if ok:
                                acquired_redis = True
                                break
                            if time.monotonic() >= deadline:
                                logger.warning("等待沙箱分布式租约锁超时 scope={}，继续以 DB 行锁兜底", scope_key)
                                break
                            await asyncio.sleep(0.05)
                    except Exception as exc:
                        logger.warning("沙箱分布式租约锁不可用，降级为进程内锁：{}", type(exc).__name__)
                        redis_client = None
                try:
                    yield
                finally:
                    if acquired_redis and redis_client is not None:
                        with suppress(Exception):
                            await redis_client.eval(_REDIS_UNLOCK_LUA, 1, redis_key, redis_token)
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
        async with self._acquire_scope_lock(scope.scope_key, redis_enabled=active_settings.run.redis_enabled):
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

            lease: SandboxLease | None = None
            wait_deadline = time.monotonic() + _HIBERNATING_WAIT_SECONDS
            while True:
                async with sessions() as db:
                    lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
                if lease is not None and lease.state == SandboxLeaseState.HIBERNATING and time.monotonic() < wait_deadline:
                    await asyncio.sleep(0.1)
                    continue
                break

            existing_id = lease.sandbox_id if lease is not None and lease.state == SandboxLeaseState.ACTIVE else None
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
                    instance = await self._backend.connect_session_sandbox(existing_id)
                    if instance is not None:
                        with suppress(Exception):
                            await instance.renew(ttl_seconds)
                        self._active_instances[instance.sandbox_id] = instance

            if instance is None:
                synced_inputs = {}
                instance = await self._backend.create_session_sandbox(scope_key=scope.scope_key, ttl_seconds=ttl_seconds)
                self._active_instances[instance.sandbox_id] = instance
                if snapshot_key:
                    root = artifact_root(active_settings.artifact)
                    try:
                        archive = await read_blob(
                            root,
                            snapshot_key,
                            max_bytes=MAX_WORKSPACE_BYTES,
                            namespace=SANDBOX_BLOB_NAMESPACE,
                            settings=active_settings.artifact,
                        )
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

    async def _hydration_fingerprint(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        handle: ManagedSandboxHandle,
        extra_input_ids: tuple[str, ...],
        current_skill_rev: int,
    ) -> tuple[object, ...]:
        synced_ids = [
            str(meta["artifact_id"])
            for key, meta in handle.synced_inputs.items()
            if not key.startswith("skill:") and isinstance(meta, dict) and meta.get("artifact_id")
        ]
        tool_result_count, read_count, active_synced_count = await sandbox_input_hydration_watermark(
            sessions,
            run,
            synced_ids,
        )
        return (run.id, extra_input_ids, current_skill_rev, tool_result_count, read_count, active_synced_count)

    async def _hydrate_handle(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        handle: ManagedSandboxHandle,
        settings: AppSettings,
        *,
        extra_input_ids: Sequence[str] = (),
    ) -> None:
        extra_tuple = tuple(extra_input_ids)
        current_skill_rev = self._run_skill_revision.get(run.id, 0)
        fingerprint = await self._hydration_fingerprint(sessions, run, handle, extra_tuple, current_skill_rev)
        if handle.hydrated_signature == fingerprint:
            return

        max_input_bytes = settings.code_sandbox.max_input_bytes
        desired_inputs = await resolve_sandbox_input_artifacts(
            sessions,
            run,
            max_input_bytes=max_input_bytes,
            extra_input_ids=extra_tuple,
        )
        need_skill_sync = handle.hydrated_skill_revision != current_skill_rev and _SANDBOX_SKILL_PACKAGE_LOADER is not None
        skill_specs: list[SandboxSkillFileSpec] = []
        if need_skill_sync:
            skill_specs = list(await _SANDBOX_SKILL_PACKAGE_LOADER(sessions, run.id, run.owner_id, settings))

        root = artifact_root(settings.artifact)
        desired_names = {safe_name for safe_name, _ in desired_inputs}
        new_synced = dict(handle.synced_inputs)
        changed = False
        # 多子代理共享会话沙箱时，不删除其他活跃运行的只读 /input 与 /skills 文件（并集挂载防踩踏）；
        # isolated 子代理按 thread_id 拥有独立沙箱，只需核查同 thread_id 下的并发兄弟（正常同一时间至多一个运行）。
        has_concurrent_siblings = False
        if handle.scope.session_id:
            sibling_handles = sum(
                1 for rid, item in self._run_handles.items() if rid != run.id and item.scope.scope_key == handle.scope.scope_key
            )
            if sibling_handles > 0:
                has_concurrent_siblings = True
            else:
                is_isolated_sub = (
                    run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value
                )
                sibling_filter = (
                    (AgentRun.thread_id == run.thread_id,)
                    if is_isolated_sub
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

        if need_skill_sync:
            desired_skill_keys = {f"skill:{spec.rel_path.lstrip('/')}" for spec in skill_specs}
            if not has_concurrent_siblings:
                for old_key in list(new_synced.keys()):
                    if old_key.startswith("skill:") and old_key not in desired_skill_keys:
                        stale_rel = old_key.removeprefix("skill:")
                        with suppress(FileNotFoundError, ValueError, OSError):
                            await handle.instance.delete_skill_file(stale_rel)
                        del new_synced[old_key]
                        changed = True

            pending_specs: list[tuple[str, str, SandboxSkillFileSpec]] = []
            for spec in skill_specs:
                rel_skill_path = spec.rel_path.lstrip("/")
                sync_key = f"skill:{rel_skill_path}"
                existing_skill = new_synced.get(sync_key)
                if (
                    isinstance(existing_skill, dict)
                    and existing_skill.get("sha256") == spec.sha256
                    and existing_skill.get("byte_size") == spec.byte_size
                ):
                    continue
                pending_specs.append((sync_key, rel_skill_path, spec))

            if pending_specs:
                fetched_blobs = await asyncio.gather(*(spec.read_bytes() for _, _, spec in pending_specs))
                for (sync_key, rel_skill_path, spec), raw_blob in zip(pending_specs, fetched_blobs, strict=True):
                    await handle.instance.write_skill_file(rel_skill_path, raw_blob)
                    new_synced[sync_key] = {"sha256": spec.sha256, "byte_size": len(raw_blob)}
                    changed = True
            handle.hydrated_skill_revision = current_skill_rev

        handle.mounted_inputs = mounted_summary
        if changed:
            handle.synced_inputs = new_synced
            await self.save_synced_inputs(
                sessions,
                handle.lease_id,
                new_synced,
                settings.code_sandbox.idle_ttl_seconds,
            )
        handle.hydrated_signature = await self._hydration_fingerprint(sessions, run, handle, extra_tuple, current_skill_rev)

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
        self._run_skill_revision.pop(run_id, None)
        ephemeral = self._ephemeral_instances.pop(run_id, None)
        if ephemeral is not None:
            self._active_instances.pop(ephemeral.sandbox_id, None)
            with suppress(Exception):
                await ephemeral.destroy()

    async def aclose(self) -> None:
        self._run_handles.clear()
        self._run_skill_revision.clear()
        for inst in list(self._ephemeral_instances.values()):
            self._active_instances.pop(inst.sandbox_id, None)
            with suppress(Exception):
                await inst.destroy()
        self._ephemeral_instances.clear()
        self._active_instances.clear()
        await self._backend.aclose()


async def _is_lease_busy(db: AsyncSession, lease: SandboxLease) -> bool:
    active_states = (RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)
    if lease.session_id:
        busy = await db.scalar(
            select(AgentRun.id)
            .where(AgentRun.session_id == lease.session_id, AgentRun.state.in_(active_states))
            .limit(1)
        )
        return busy is not None
    return False


async def hibernate_expired_sandboxes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    backend: SandboxBackend,
    settings: AppSettings,
    limit: int = 32,
) -> dict[str, int]:
    now = shanghai_now(naive=True)
    counts = {"hibernated": 0, "destroyed": 0, "skipped_busy": 0}
    async with sessions() as db:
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

    root = artifact_root(settings.artifact)
    for lease_id in candidate_ids:
        # 原子 CAS 抢占 ACTIVE -> HIBERNATING，防止新请求在导出 tar 期间并发写入或续期丢失数据
        claimed_scope: str | None = None
        claimed_session_id: str | None = None
        claimed_sandbox_id: str | None = None
        old_snapshot_key: str | None = None
        async with sessions.begin() as db:
            row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
            if (
                row is None
                or row.state != SandboxLeaseState.ACTIVE
                or row.idle_expires_at is None
                or row.idle_expires_at > now
            ):
                continue
            if await _is_lease_busy(db, row):
                counts["skipped_busy"] += 1
                continue
            row.state = SandboxLeaseState.HIBERNATING
            claimed_scope = row.scope_key
            claimed_session_id = row.session_id
            claimed_sandbox_id = row.sandbox_id
            old_snapshot_key = row.snapshot_storage_key

        new_snapshot_key: str | None = None
        new_snapshot_sha: str | None = None
        new_snapshot_bytes = 0
        if claimed_sandbox_id:
            inst = None
            with suppress(Exception):
                inst = await backend.connect_session_sandbox(claimed_sandbox_id)
            if inst is not None:
                if claimed_session_id:
                    try:
                        archive = await inst.export_workspace_tar()
                        if archive:
                            new_snapshot_key = uuid4().hex
                            new_snapshot_sha = hashlib.sha256(archive).hexdigest()
                            new_snapshot_bytes = len(archive)
                            await write_bytes_blob(
                                root,
                                new_snapshot_key,
                                archive,
                                namespace=SANDBOX_BLOB_NAMESPACE,
                                settings=settings.artifact,
                            )
                    except Exception as exc:
                        logger.warning("休眠导出工作区快照失败 scope={} err={}", claimed_scope, type(exc).__name__)
                with suppress(Exception):
                    await inst.destroy()

        target_state = SandboxLeaseState.HIBERNATED if claimed_session_id else SandboxLeaseState.DESTROYED
        async with sessions.begin() as db:
            row = await db.scalar(select(SandboxLease).where(SandboxLease.id == lease_id).with_for_update())
            if row is None or row.state != SandboxLeaseState.HIBERNATING:
                if new_snapshot_key:
                    with suppress(Exception):
                        await delete_blob(
                            root,
                            new_snapshot_key,
                            namespace=SANDBOX_BLOB_NAMESPACE,
                            settings=settings.artifact,
                        )
                continue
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
                    root,
                    old_snapshot_key,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )
        counts["hibernated" if target_state == SandboxLeaseState.HIBERNATED else "destroyed"] += 1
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
    scope_key = _safe_scope_token(f"u{owner_id}:session:{session_id}")
    destroyed_targets: list[tuple[str | None, str | None]] = []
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
                            SandboxLease.scope_key.like(f"{scope_key}:sub:%"),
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
            destroyed_targets.append((lease.sandbox_id, lease.snapshot_storage_key))
            lease.state = SandboxLeaseState.DESTROYED
            lease.sandbox_id = None
            lease.snapshot_storage_key = None
            lease.snapshot_sha256 = None
            lease.snapshot_bytes = 0
            lease.synced_inputs = None
            lease.idle_expires_at = None
    root = artifact_root(active_settings.artifact)
    for sandbox_id, snapshot_key in destroyed_targets:
        if sandbox_id:
            inst = None
            with suppress(Exception):
                inst = await active_backend.connect_session_sandbox(sandbox_id)
            if inst is not None:
                with suppress(Exception):
                    await inst.destroy()
        if snapshot_key:
            with suppress(Exception):
                await delete_blob(
                    root,
                    snapshot_key,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=active_settings.artifact,
                )


async def _referenced_sandbox_snapshot_keys(db: AsyncSession, keys: list[str]) -> set[str]:
    if not keys:
        return set()
    return set(
        (
            await db.scalars(
                select(SandboxLease.snapshot_storage_key).where(SandboxLease.snapshot_storage_key.in_(keys))
            )
        ).all()
    )


def register_sandbox_plugins() -> None:
    register_blob_gc_provider(SANDBOX_BLOB_NAMESPACE, _referenced_sandbox_snapshot_keys)
    register_shutdown_hook("sandbox_shared_backend", shutdown_shared_sandbox_backend)
