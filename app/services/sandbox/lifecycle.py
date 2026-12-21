# -*- coding: utf-8 -*-
"""沙箱租约生命周期管理、并发准入、空闲休眠、流式快照恢复与控制面对账 GC。"""

from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import hashlib
from pathlib import Path
import re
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
from app.core.settings import SKILL_PACKAGE_CACHE_SUBDIR, AppSettings, ArtifactStorageSettings, CodeSandboxSettings, resolve_sandbox_root
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
from app.db.redis_client import get_redis_pool
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, delete_blob, open_blob_stream, read_blob, register_blob_gc_provider, store_blob
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.compute import ComputeBackend, ComputeInstance
import app.services.sandbox.mounts as _sm
from app.services.sandbox.storage import WorkspacePathLockRegistry, WorkspaceStorage

_L, _LS, _R, _RS, _WM, _RF = SandboxLease, SandboxLeaseState, AgentRun, RunState, AgentWorkspaceMode, RunCallFailure
SandboxSkillMountLoader = Callable[[async_sessionmaker[AsyncSession], str, int, AppSettings], Awaitable[Sequence[_sm.SandboxSkillMount]]]
ReferencedSkillHashLoader = Callable[[AsyncSession, Sequence[str]], Awaitable[set[str]]]
_SANDBOX_SKILL_MOUNT_LOADER: PluginSlot[SandboxSkillMountLoader] = PluginSlot("sandbox.lifecycle.skill_mount_loader")
_REFERENCED_SKILL_HASH_LOADER: PluginSlot[ReferencedSkillHashLoader] = PluginSlot("sandbox.lifecycle.referenced_skill_hash_loader")
_SHARED_BACKEND: tuple[ComputeBackend | None, tuple[object, ...] | None, list[ComputeBackend]] = (None, None, [])
LEASE_RENEW_THROTTLE_SECONDS, _LOCK_TTL, _LOCK_WAIT, _HIB_WAIT, _HIB_STALE = 60.0, 120, 20.0, 30.0, 300
_UNLOCK_LUA = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
_LIVE = (_LS.ACTIVE, _LS.HIBERNATING)
_RKEYS = ("y_point_pool", "y_point_deployment", "y_point_tenant", "y_point_lease_id", "y_point_generation", "y_point_marker")
register_sandbox_skill_mount_loader = _SANDBOX_SKILL_MOUNT_LOADER.set
register_referenced_skill_hash_loader = _REFERENCED_SKILL_HASH_LOADER.set


def _new_snapshot_temp_path() -> Path:
    with tempfile.NamedTemporaryFile(prefix="yp-snap-", suffix=".tar.gz", delete=False) as tmp:
        return Path(tmp.name)


new_snapshot_temp_path = _new_snapshot_temp_path


async def _lock_lease(db: AsyncSession, *, lease_id: int | None = None, scope_key: str | None = None) -> SandboxLease | None:
    col, val = (_L.id, lease_id) if lease_id is not None else (_L.scope_key, scope_key)
    return await db.scalar(select(_L).where(col == val).with_for_update())


async def delete_blob_quiet(key: str | None, settings: ArtifactStorageSettings) -> None:
    if key:
        with suppress(Exception):
            await delete_blob(key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings)


async def unlink_quiet(path: Path | None) -> None:
    if path is not None:
        with suppress(OSError):
            await asyncio.to_thread(path.unlink, True)


async def stream_blob_to_file(
    storage_key: str,
    dest: Path,
    *,
    max_bytes: int,
    namespace: str | None = None,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
    settings: ArtifactStorageSettings,
    label: str = "工作区快照",
) -> int:
    bs = (
        await open_blob_stream(storage_key, chunk_size=65536, max_bytes=max_bytes, namespace=namespace, settings=settings)
        if namespace
        else await open_blob_stream(storage_key, chunk_size=65536, max_bytes=max_bytes, settings=settings)
    )
    digest, total = hashlib.sha256(), 0
    try:
        with dest.open("wb") as out:
            async for chunk in bs.chunks:
                if chunk:
                    if (total := total + len(chunk)) > max_bytes:
                        raise ValueError(f"{label}超过大小上限（{max_bytes} B）")
                    digest.update(chunk)
                    await asyncio.to_thread(out.write, chunk)
    finally:
        if callable((ac := getattr(bs.chunks, "aclose", None))):
            with suppress(Exception):
                await ac()
    if (expected_size is not None and total != expected_size) or (expected_sha256 and digest.hexdigest() != expected_sha256):
        raise ValueError(f"{label}完整性校验失败")
    return total


async def download_snapshot_to_temp(snapshot_key: str, *, snapshot_sha: str | None, max_bytes: int, settings: AppSettings) -> Path:
    tmp = await asyncio.to_thread(_new_snapshot_temp_path)
    try:
        await stream_blob_to_file(
            snapshot_key, tmp, max_bytes=max_bytes, namespace=SANDBOX_BLOB_NAMESPACE, expected_sha256=snapshot_sha, settings=settings.artifact
        )
        return tmp
    except BaseException:
        await unlink_quiet(tmp)
        raise


async def export_workspace_snapshot_to_blob(storage: WorkspaceStorage, *, settings: AppSettings) -> tuple[str | None, str | None, int]:
    tmp = await asyncio.to_thread(_new_snapshot_temp_path)
    try:
        await storage.export_snapshot_tar_to_file(tmp)
        if not await asyncio.to_thread(tmp.exists):
            return None, None, 0
        digest, sz = await asyncio.to_thread(_sm.hash_file_sync, tmp)
        if sz <= 0:
            return None, None, 0
        cs = settings.code_sandbox
        mf, mb = max(1, int(cs.workspace_max_files)), max(_sm.MAX_WORKSPACE_BYTES, int(cs.workspace_max_bytes))
        await asyncio.to_thread(lambda: sum(1 for _ in _sm.iter_tar_gz_members_sync(tmp, max_files=mf, max_bytes=mb)))
        await store_blob((key := uuid4().hex), tmp, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
        return key, digest, sz
    finally:
        await unlink_quiet(tmp)


def open_backend_storage(
    backend: ComputeBackend, instance: ComputeInstance, *, scope_key: str | None = None, lock_registry: WorkspacePathLockRegistry | None = None
) -> WorkspaceStorage:
    if callable((fn := getattr(backend, "open_workspace_storage", None))):
        return fn(instance, scope_key=scope_key, lock_registry=lock_registry)
    raise _sm.SandboxConfigurationError(f"计算后端 {backend.backend_name} 未提供 WorkspaceStorage 存储适配器")


async def release_backend_client(backend: ComputeBackend, instance: ComputeInstance) -> None:
    if callable((fn := getattr(backend, "release_instance_client", None))):
        with suppress(Exception):
            await fn(instance)


async def _backend_call(backend: ComputeBackend, method: str, *args: Any) -> None:
    if callable((fn := getattr(backend, method, None))):
        await fn(*args)


def resolve_default_sandbox_backend(settings: AppSettings) -> ComputeBackend:
    m = (settings.code_sandbox.backend or SandboxBackendMode.AUTO).strip().lower()
    is_osb = m == SandboxBackendMode.OPENSANDBOX or (m == SandboxBackendMode.AUTO and bool(settings.code_sandbox.service_url.strip()))
    return OpenSandboxBackend(settings.code_sandbox) if is_osb else LocalBwrapBackend(settings.code_sandbox)


def _backend_cache_key(settings: AppSettings) -> tuple[object, ...]:
    cs = settings.code_sandbox
    return (
        (cs.backend or SandboxBackendMode.AUTO).strip().lower(),
        cs.service_url.strip(),
        cs.service_api_key,
        cs.image,
        cs.storage_dir,
        cs.skill_cache_volume.strip(),
        cs.workspace_max_bytes,
        cs.workspace_max_files,
        cs.idle_ttl_seconds,
        cs.warm_pool_max_idle,
        cs.cpus,
        cs.memory_mib,
        cs.enable_network_deny_policy,
        cs.max_concurrent_creates,
    )


def get_shared_sandbox_backend(settings: AppSettings) -> ComputeBackend:
    global _SHARED_BACKEND
    be, prev_k, retired = _SHARED_BACKEND
    key = _backend_cache_key(settings)
    if be is not None and prev_k == key:
        return be
    if be is not None:
        retired.append(be)
    _SHARED_BACKEND = (new_be := resolve_default_sandbox_backend(settings), key, retired)
    return new_be


async def shutdown_shared_sandbox_backend() -> None:
    global _SHARED_BACKEND
    be, _, retired = _SHARED_BACKEND
    _SHARED_BACKEND = (None, None, [])
    for b in ([be] if be else []) + retired:
        with suppress(Exception):
            await b.aclose()


def require_backend_capabilities(backend: ComputeBackend) -> _sm.BackendCapabilities:
    if not isinstance((caps := getattr(backend, "capabilities", None)), _sm.BackendCapabilities):
        raise _sm.SandboxConfigurationError(f"沙箱后端 {getattr(backend, 'backend_name', type(backend).__name__)} 未声明显式 BackendCapabilities，拒绝启动")
    return caps


async def check_compute_network_deny_satisfied(compute: ComputeInstance) -> bool:
    if not callable((fn := getattr(compute, "inspect", None))):
        raise _sm.SandboxConfigurationError("当前沙箱实例不支持网络策略核验（network_enabled=False），拒绝执行")
    return bool((await fn()).network_deny)


async def assert_compute_network_deny_satisfied(compute: ComputeInstance) -> None:
    if not await check_compute_network_deny_satisfied(compute):
        raise _sm.SandboxConfigurationError("当前沙箱实例不满足无外网能力约束（network_enabled=False），拒绝执行")


def _safe_scope_token(raw: str) -> str:
    return (re.sub(r"[^a-zA-Z0-9_:.-]", "_", raw).strip("._-") or "default")[:120]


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
    provisioned_contract: _sm.ProvisionedSandboxContract | None = None


def resolve_sandbox_scope(run: AgentRun, *, delegation_workspace_mode: str | None = None, parent_scope: SandboxScope | None = None) -> SandboxScope:
    tid_i, wmode = int(getattr(run, "tenant_id", 1) or 1), getattr(run, "workspace_mode", None)
    tid, is_sub = f"t{tid_i}", getattr(run, "parent_run_id", None) is not None
    inh_b = (parent_scope.readonly_source_scope_key or parent_scope.scope_key) if parent_scope else None
    sp, sid, th = getattr(run, "space_id", None), getattr(run, "session_id", None), getattr(run, "thread_id", None)
    pre, iso = (f"{tid}:space:{sp}" if sp else f"{tid}:u{run.owner_id}"), (wmode == _WM.ISOLATED.value)
    if is_sub and iso and (sid or sp or inh_b):
        sub_k = f"{pre}:{'sub' if (sp or not sid) else f'session:{sid}:sub'}:{th}"
        base = SandboxScope(_safe_scope_token(sub_k), run.owner_id, sid, True, tid_i, inh_b or (f"{pre}:session:{sid}" if sid else None), True)
    elif is_sub and wmode == _WM.SHARED.value and parent_scope and parent_scope.persistent and (sid or sp):
        base = SandboxScope(parent_scope.scope_key, run.owner_id, sid, True, tid_i)
    elif sid:
        base = SandboxScope(_safe_scope_token(f"{pre}:session:{sid}"), run.owner_id, sid, True, tid_i)
    elif sp and not is_sub and getattr(run, "automation_id", None) is None:
        base = SandboxScope(_safe_scope_token(f"{pre}:thread:{th}"), run.owner_id, None, True, tid_i)
    else:
        base = SandboxScope(_safe_scope_token(f"{tid}:u{run.owner_id}:run:{run.id}"), run.owner_id, None, False, tid_i, ephemeral_compute=True)
    eff = _sm.resolve_effective_workspace_mode(wmode, delegation_workspace_mode=delegation_workspace_mode)
    inh = (
        (parent_scope.readonly_source_scope_key or (parent_scope.scope_key if parent_scope.persistent else None))
        if (is_sub and parent_scope)
        else (base.scope_key if base.persistent else None)
    )
    if eff == _WM.READONLY.value:
        return SandboxScope(_safe_scope_token(f"{tid}:ro:{run.id}"), base.owner_id, base.session_id, False, tid_i, None, True, True, inh)
    if eff == _WM.ISOLATED.value and not iso:
        return SandboxScope(_safe_scope_token(f"{tid}:iso:{run.id}"), base.owner_id, base.session_id, False, tid_i, inh, True)
    return base


async def resolve_sandbox_scope_chain_from_db(
    db: AsyncSession, run: AgentRun, *, delegation_workspace_mode: str | None = None, max_depth: int = 16
) -> tuple[SandboxScope, ...]:
    ancs, seen, cur = [], {run.id}, run.parent_run_id
    while cur and cur not in seen and len(ancs) < max_depth and (p := await db.get(_R, cur)) is not None:
        seen.add(cur)
        ancs.append(p)
        cur = p.parent_run_id
    scopes, prev = [], None
    for a in reversed(ancs):
        scopes.append(prev := resolve_sandbox_scope(a, parent_scope=prev))
    return (*scopes, resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode, parent_scope=prev))


async def resolve_sandbox_scope_from_db(
    db: AsyncSession, run: AgentRun, *, delegation_workspace_mode: str | None = None
) -> SandboxScope:
    return (await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_workspace_mode))[-1]


async def resolve_sandbox_scope_chain_for_run(
    sessions: async_sessionmaker[AsyncSession], run: AgentRun, *, delegation_workspace_mode: str | None = None
) -> tuple[SandboxScope, ...]:
    if run.parent_run_id is None:
        return (resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode),)
    with system_cross_tenant_scope("sandbox_resolve_scope_chain") if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
        async with sessions() as db:
            return await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_workspace_mode)


def _is_persistent_scope_key(scope_key: str, session_id: str | None) -> bool:
    return not any(t in scope_key for t in (":ro:", ":iso:", ":run:")) and (bool(session_id) or ":thread:" in scope_key or ":sub:" in scope_key)


def _clear_lease_transient(lease: SandboxLease, state: SandboxLeaseState) -> None:
    lease.state, lease.sandbox_id, lease.provisioning_token, lease.provisioning_started_at = state, None, None, None
    lease.resource_marker = lease.reclaim_token = lease.reclaim_started_at = lease.idle_expires_at = None


async def advance_workspace_version_in_tx(
    db: AsyncSession,
    *,
    scope: SandboxScope,
    provider: str,
    expected_version: int | None,
    manifest_sha256: str | None,
    snapshot_key: str | None,
    snapshot_sha256: str | None,
    snapshot_bytes: int,
    hibernate: bool = False,
    node_id: str | None = None,
) -> tuple[int, str | None]:
    lease = await _lock_lease(db, scope_key=scope.scope_key)
    cur = int(lease.workspace_version or 0) if lease else 0
    if expected_version is not None and cur != (exp_v := int(expected_version)):
        raise _sm.WorkspaceVersionConflictError(f"工作区版本冲突：期望 {exp_v}，实际 {cur}", expected_version=exp_v, actual_version=cur)
    old_snap, new_ver, now = (lease.snapshot_storage_key if lease else None), cur + 1, shanghai_now(naive=True)
    if lease is None:
        db.add(
            lease := _L(
                tenant_id=scope.tenant_id,
                scope_key=scope.scope_key,
                owner_id=scope.owner_id,
                session_id=scope.session_id,
                provider=provider,
                state=_LS.HIBERNATED,
            )
        )
    elif hibernate and lease.state == _LS.ACTIVE and lease.sandbox_id:
        raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "提交期间工作区沙箱已重新激活，请重试")
    elif lease.state == _LS.DESTROYED or hibernate:
        lease.provider = provider
        _clear_lease_transient(lease, _LS.HIBERNATED)
    lease.workspace_version, lease.workspace_manifest_sha256, lease.snapshot_storage_key = new_ver, manifest_sha256 or None, snapshot_key
    lease.snapshot_sha256, lease.snapshot_bytes, lease.last_active_at = (snapshot_sha256, int(snapshot_bytes), now) if snapshot_key else (None, 0, now)
    if node_id is not None:
        lease.workspace_node_id = node_id
    await db.flush()
    return new_ver, old_snap


class SandboxSessionManager:
    def __init__(self, *, backend: ComputeBackend | None = None, settings: AppSettings | None = None, owns_backend: bool = True) -> None:
        self._settings = settings or AppSettings()
        self.backend, self._owns_backend = backend or resolve_default_sandbox_backend(self._settings), owns_backend
        self._handles: dict[str, ManagedSandboxHandle] = {}
        self.registered_contexts: dict[str, tuple[async_sessionmaker[AsyncSession], AppSettings, SandboxScope, AgentRun]] = {}
        self._skill_rev: dict[str, int] = {}
        self.recorded_outputs: dict[str, set[str]] = {}
        self._scope_locks: dict[str, tuple[asyncio.Lock, int]] = {}
        self.path_lock_registry, self._admission_lock = WorkspacePathLockRegistry(), asyncio.Lock()

    def has_active_run(self, run_id: str) -> bool:
        return run_id in self._handles

    def has_active_scope(self, *scope_keys: str | None) -> bool:
        ks = {k for k in scope_keys if k}
        return any(h.scope.scope_key in ks for h in self._handles.values())

    def find_active_handle(self, scope_key: str, sandbox_id: str) -> ManagedSandboxHandle | None:
        return next((h for h in self._handles.values() if h.scope.scope_key == scope_key and h.compute.instance_id == sandbox_id), None)

    def register_storage_run(self, run: AgentRun, *, sessions: async_sessionmaker[AsyncSession], settings: AppSettings, scope: SandboxScope) -> None:
        self.registered_contexts.setdefault(run.id, (sessions, settings, scope, run))

    def notify_run_skill_activated(self, run_id: str) -> None:
        self._skill_rev[run_id] = self._skill_rev.get(run_id, 0) + 1

    def run_skill_revision(self, run_id: str) -> int:
        return self._skill_rev.get(run_id, 0)

    async def load_skill_mounts(self, sessions: async_sessionmaker[AsyncSession], run: AgentRun, settings: AppSettings) -> dict[str, _sm.SandboxSkillMount]:
        loader = _SANDBOX_SKILL_MOUNT_LOADER.get()
        return {m.name: m for m in await loader(sessions, run.id, run.owner_id, settings)} if loader else {}

    def resolve_run_mount_plan(
        self,
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        delegation_workspace_mode: str | None = None,
        skill_mounts: Sequence[_sm.SandboxSkillMount] = (),
        input_bytes: int = 0,
        network_deny_override: bool | None = None,
        scope: SandboxScope | None = None,
    ) -> _sm.MountPlan:
        active, sc = settings or self._settings, scope or resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        caps = getattr(self.backend, "capabilities", None)
        return _sm.resolve_mount_plan(
            tenant_id=sc.tenant_id,
            scope_key=sc.scope_key,
            workspace_mode=getattr(run, "workspace_mode", None),
            delegation_workspace_mode=delegation_workspace_mode,
            settings=active.code_sandbox,
            workspace_source_scope_key=sc.readonly_source_scope_key,
            skill_mounts=skill_mounts,
            input_bytes=input_bytes,
            run_timeout_seconds=getattr(run, "tool_timeout_seconds", None),
            persistent=sc.persistent,
            has_parent_fork=sc.parent_scope_key is not None,
            backend_capabilities=caps if isinstance(caps, _sm.BackendCapabilities) else None,
            network_deny_override=network_deny_override,
        )

    @asynccontextmanager
    async def acquire_scope_lock(self, scope_key: str) -> AsyncGenerator[None, None]:
        lock, refs = self._scope_locks.get(scope_key, (None, 0))
        self._scope_locks[scope_key] = (lock := lock or asyncio.Lock(), refs + 1)
        try:
            async with lock:
                rc, rkey, rtok, acq, dl = None, f"yp:lock:sandbox:{scope_key}", uuid4().hex, False, time.monotonic() + _LOCK_WAIT
                with suppress(Exception):
                    rc = await get_redis_pool()
                while rc is not None and not acq:
                    try:
                        acq = bool(await rc.set(rkey, rtok, nx=True, ex=_LOCK_TTL))
                    except Exception:
                        rc = None
                        break
                    if not acq:
                        if time.monotonic() >= dl:
                            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "获取会话沙箱锁超时，请稍后重试")
                        await asyncio.sleep(0.05)
                try:
                    yield
                finally:
                    if acq and rc is not None:
                        with suppress(Exception):
                            await rc.eval(_UNLOCK_LUA, 1, rkey, rtok)  # ty: ignore[invalid-await]
        finally:
            if (cur := self._scope_locks.get(scope_key)) is not None:
                self._scope_locks.pop(scope_key, None) if cur[1] <= 1 else self._scope_locks.__setitem__(scope_key, (cur[0], cur[1] - 1))

    async def _wait_for_lease_ready(
        self, sessions: async_sessionmaker[AsyncSession], *, run_id: str, scope_key: str, settings: AppSettings
    ) -> SandboxLease | None:
        dl, retry, prov_s = time.monotonic() + _HIB_WAIT, 0, max(30, int(settings.code_sandbox.provisioning_stale_seconds))
        while True:
            async with sessions() as db:
                lease = await db.scalar(select(_L).where(_L.scope_key == scope_key))
            if lease is None or lease.state not in (_LS.HIBERNATING, _LS.PROVISIONING):
                return lease
            now = shanghai_now(naive=True)
            stale, ts = now - timedelta(seconds=_HIB_STALE), (lease.reclaim_started_at or lease.update_time)
            if lease.state == _LS.HIBERNATING and ts and ts <= stale:
                out = await _hibernate_single_lease(
                    sessions, lease_id=lease.id, backend=self.backend, settings=settings, exclude_run_id=run_id, allow_stale_hibernating_before=stale
                )
                if out == "export_failed":
                    raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "会话沙箱超时休眠快照保存失败，已保留原实例以防数据丢失")
                if out in ("hibernated", "destroyed"):
                    continue
                if (rem := dl - time.monotonic()) <= 0:
                    raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "会话沙箱正忙于其他活跃运行或休眠接管，请稍后重试")
                await asyncio.sleep(min(rem, min(1.0, 0.15 * (2 ** min(retry, 3)))))
                retry += 1
            elif lease.state == _LS.PROVISIONING and (
                (pts := lease.provisioning_started_at or lease.update_time) is None or pts <= now - timedelta(seconds=prov_s)
            ):
                return lease
            elif time.monotonic() >= dl:
                raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "会话沙箱正在过渡状态，请稍后重试")
            else:
                await asyncio.sleep(0.15)

    async def acquire_for_run(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings | None = None,
        *,
        extra_input_ids: Sequence[str] = (),
        hydrate: bool = True,
        delegation_workspace_mode: str | None = None,
        mount_plan: _sm.MountPlan | None = None,
    ) -> ManagedSandboxHandle:
        active, now_m = settings or self._settings, time.monotonic()
        cs, ttl_s = active.code_sandbox, max(60, active.code_sandbox.idle_ttl_seconds)
        scope = (await resolve_sandbox_scope_chain_for_run(sessions, run, delegation_workspace_mode=delegation_workspace_mode))[-1]
        caps = require_backend_capabilities(self.backend)
        skills = list((await self.load_skill_mounts(sessions, run, active)).values()) if hydrate else []
        inputs = (
            await resolve_sandbox_input_artifacts(sessions, run, max_input_bytes=cs.max_input_bytes, extra_input_ids=extra_input_ids)
            if (hydrate or cs.heavy_input_threshold_bytes > 0)
            else None
        )
        plan = mount_plan or self.resolve_run_mount_plan(
            run,
            active,
            delegation_workspace_mode=delegation_workspace_mode,
            skill_mounts=skills,
            input_bytes=sum(int(a.byte_size or 0) for _, a in (inputs or ())),
            scope=scope,
        )
        _sm.validate_mount_plan_against_capabilities(plan, caps)
        req_net = bool(plan.network_deny or cs.enable_network_deny_policy)
        req_c = _sm.ProvisionedSandboxContract.from_mount_plan(
            tenant_id=scope.tenant_id,
            owner_id=scope.owner_id,
            scope_key=scope.scope_key,
            workspace_readonly=scope.workspace_readonly,
            mount_plan=plan,
            skill_mount_hashes={f"skill_mount:{m.name}": m.content_hash for m in skills} if caps.supports_native_skill_mounts else None,
            require_network_deny=req_net,
        )
        old_kill: ComputeInstance | None = None
        old_fresh, staged, staged_saved, h_out = False, None, False, None
        try:
            async with self.acquire_scope_lock(scope.scope_key):
                lease = await self._wait_for_lease_ready(sessions, run_id=run.id, scope_key=scope.scope_key, settings=active)
                ex_id = lease.sandbox_id if lease and lease.state == _LS.ACTIVE else None
                snap_k, snap_sha = (lease.snapshot_storage_key, lease.snapshot_sha256) if lease else (None, None)
                synced: dict[str, dict[str, str | int]] = dict(lease.synced_inputs or {}) if lease and lease.state == _LS.ACTIVE else {}
                ex_c = _sm.ProvisionedSandboxContract.from_dict(
                    lease.provisioned_contract_json if lease and isinstance(lease.provisioned_contract_json, Mapping) else None
                )
                ws_scope, cand = scope.readonly_source_scope_key or scope.scope_key, None
                if (cached := self._handles.get(run.id)) is not None:
                    if lease and lease.id == cached.lease_id and ex_id == cached.compute.instance_id:
                        cand = (cached.compute, cached.storage, cached.provisioned_contract or ex_c, cached)
                    else:
                        self._handles.pop(run.id, None)
                        await release_backend_client(self.backend, cached.compute)
                if cand is None and ex_id and (rc := await self.backend.connect(ex_id, provisioned_contract=ex_c, mount_plan=plan)) is not None:
                    cand = (rc, open_backend_storage(self.backend, rc, scope_key=ws_scope, lock_registry=self.path_lock_registry), ex_c, None)
                if cand is not None:
                    c_comp, c_store, c_con, c_h = cand
                    try:
                        ok = (
                            c_con is not None
                            and lease is not None
                            and c_con.is_reusable_for(
                                req_c,
                                max_allowed_cpus=float(cs.platform_max_cpus),
                                max_allowed_memory_mib=int(cs.platform_max_memory_mib),
                                check_skill_mounts=bool(caps.supports_native_skill_mounts and hydrate),
                            )
                            and ((not req_net) or await check_compute_network_deny_satisfied(c_comp))
                        )
                        if ok and lease is not None:
                            if c_h is not None and now_m - c_h.last_renewed_at < LEASE_RENEW_THROTTLE_SECONDS:
                                h_out = c_h
                            else:
                                try:
                                    await _backend_call(self.backend, "renew_instance", c_comp, ttl_s)
                                    await self.save_synced_inputs(sessions, int(lease.id), None if c_h else synced, ttl_seconds=ttl_s)
                                    h_out = c_h or ManagedSandboxHandle(
                                        int(lease.id), scope, c_comp, c_store, synced, last_renewed_at=now_m, provisioned_contract=c_con
                                    )
                                    h_out.last_renewed_at = now_m
                                except Exception:
                                    if c_h is not None:
                                        self._handles.pop(run.id, None)
                                        await release_backend_client(self.backend, c_comp)
                                    else:
                                        await self.save_synced_inputs(sessions, int(lease.id), synced, ttl_seconds=ttl_s)
                                        h_out = ManagedSandboxHandle(
                                            int(lease.id), scope, c_comp, c_store, synced, last_renewed_at=now_m, provisioned_contract=c_con
                                        )
                        else:
                            if c_h is not None:
                                self._handles.pop(run.id, None)
                            if scope.persistent:
                                try:
                                    k, sha, sz = await export_workspace_snapshot_to_blob(c_store, settings=active)
                                    staged = (k, sha, sz) if (k and sha and sz > 0) else None
                                except Exception as exc:
                                    raise _sm.WorkspaceUnrecoverableError(
                                        f"替换旧沙箱前保存工作区快照失败（已保留原实例以防数据丢失）：{type(exc).__name__}"
                                    ) from exc
                            old_kill, old_fresh = c_comp, c_h is None
                    except BaseException:
                        if c_h is None:
                            await release_backend_client(self.backend, c_comp)
                        raise
                if h_out is None:
                    synced = {f"skill_mount:{m.name}": {"content_hash": m.content_hash} for m in skills} if caps.supports_native_skill_mounts else {}
                    src_k = scope.parent_scope_key or (scope.readonly_source_scope_key if scope.workspace_readonly else None)
                    tar_p = await self._export_parent_for_fork(sessions, src_k, active) if (not snap_k and not staged and src_k) else None
                    lid, ptok, pid = await self._reserve_provisioning_lease(sessions, scope=scope, settings=active, staging_snapshot=staged)
                    staged_saved, created, activated = staged is not None, None, False
                    try:
                        created = await self.backend.provision(plan, pid, ttl_seconds=ttl_s)
                        c_store = open_backend_storage(self.backend, created, scope_key=ws_scope, lock_registry=self.path_lock_registry)
                        rk, rsha = (staged[0], staged[1]) if staged else (snap_k, snap_sha)
                        if tar_p is None and rk:
                            try:
                                mb = max(_sm.MAX_WORKSPACE_BYTES, cs.workspace_max_bytes)
                                tar_p = await download_snapshot_to_temp(rk, snapshot_sha=rsha, max_bytes=mb, settings=active)
                            except Exception:
                                raise _sm.WorkspaceUnrecoverableError("工作区快照恢复失败（已保留原实例，保留旧快照，拒绝激活空工作区）") from None
                        if tar_p is not None:
                            try:
                                await c_store.import_snapshot_tar_from_file(tar_p)
                            except Exception:
                                if rk:
                                    raise _sm.WorkspaceUnrecoverableError("工作区快照恢复失败（已保留原实例，保留旧快照，拒绝激活空工作区）") from None
                                raise
                        if scope.workspace_readonly:
                            await _backend_call(self.backend, "seal_readonly_workspace", created)
                        if req_net:
                            await assert_compute_network_deny_satisfied(created)
                        now = shanghai_now(naive=True)
                        if not (
                            activated := await self._activate_lease(
                                sessions,
                                lid,
                                ptok,
                                pid,
                                run,
                                created,
                                synced,
                                req_c,
                                now,
                                now + timedelta(seconds=ttl_s),
                                clear_staged_key=staged[0] if staged else None,
                            )
                        ):
                            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "会话沙箱预创建租约 CAS 激活冲突，已销毁孤儿实例")
                    except BaseException:
                        if not activated:
                            with suppress(Exception):
                                await asyncio.shield(self._rollback_provisioning_lease(sessions, lid, ptok, pid, scope, created))
                        raise
                    finally:
                        await unlink_quiet(tar_p)
                    if old_kill is not None:
                        ok_inst, old_kill = old_kill, None
                        with suppress(Exception):
                            await ok_inst.destroy()
                    if staged and staged_saved:
                        for k in {staged[0], snap_k}:
                            await delete_blob_quiet(k, active.artifact)
                    h_out = ManagedSandboxHandle(lid, scope, created, c_store, synced, last_renewed_at=now_m, provisioned_contract=req_c)
                self._handles[run.id], self.registered_contexts[run.id] = h_out, (sessions, active, scope, run)
                if hydrate:
                    await self._hydrate_handle(sessions, run, h_out, active, extra_input_ids, skills, inputs)
                return h_out
        finally:
            if staged and not staged_saved:
                await delete_blob_quiet(staged[0], active.artifact)
            if old_kill is not None and old_fresh:
                await release_backend_client(self.backend, old_kill)

    async def _export_parent_for_fork(self, sessions: async_sessionmaker[AsyncSession], parent_scope_key: str, settings: AppSettings) -> Path | None:
        async with sessions() as db:
            pl = await db.scalar(select(_L).where(_L.scope_key == parent_scope_key))
        if pl and pl.state == _LS.ACTIVE and pl.sandbox_id:
            with suppress(Exception):
                if (pc := await self.backend.connect(pl.sandbox_id)) is not None:
                    tmp = await asyncio.to_thread(_new_snapshot_temp_path)
                    try:
                        await open_backend_storage(
                            self.backend, pc, scope_key=parent_scope_key, lock_registry=self.path_lock_registry
                        ).export_snapshot_tar_to_file(tmp)
                        if await asyncio.to_thread(lambda: tmp.is_file() and tmp.stat().st_size > 0):
                            return tmp
                    except Exception as exc:
                        logger.warning("克隆父活跃工作区失败 parent={} err={}", parent_scope_key, type(exc).__name__)
                    finally:
                        await release_backend_client(self.backend, pc)
                    await unlink_quiet(tmp)
                    return None
        if pl and pl.snapshot_storage_key:
            with suppress(Exception):
                mb = max(_sm.MAX_WORKSPACE_BYTES, settings.code_sandbox.workspace_max_bytes)
                return await download_snapshot_to_temp(pl.snapshot_storage_key, snapshot_sha=pl.snapshot_sha256, max_bytes=mb, settings=settings)
        return None

    async def _reserve_provisioning_lease(
        self, sessions: async_sessionmaker[AsyncSession], *, scope: SandboxScope, settings: AppSettings, staging_snapshot: tuple[str, str, int] | None = None
    ) -> tuple[int, str, _sm.ProvisioningIdentity]:
        max_act, ptok = int(settings.code_sandbox.max_active_containers), uuid4().hex
        dep = str(getattr(self.backend, "deployment_id", "") or "").strip() or _sm.current_deployment_id(settings.code_sandbox)
        dl, in_flight = time.monotonic() + max(0.0, float(settings.code_sandbox.admission_wait_seconds)), (_LS.PROVISIONING, *_LIVE)
        while True:
            cands, excess, retry_now = [], 0, False
            async with self._admission_lock:
                with system_cross_tenant_scope("sandbox_admission"):
                    try:
                        async with sessions.begin() as db:
                            if db.bind and db.bind.dialect.name == "postgresql":
                                await db.execute(text("SELECT pg_advisory_xact_lock(hashtext('sandbox_global_admission'))"))
                            cnt = int((await db.scalar(select(func.count(_L.id)).where(_L.state.in_(in_flight), _L.scope_key != scope.scope_key))) or 0)
                            if max_act <= 0 or cnt < max_act:
                                now, lease = shanghai_now(naive=True), await _lock_lease(db, scope_key=scope.scope_key)
                                if lease is None:
                                    gen = 1
                                    db.add(
                                        lease := _L(
                                            tenant_id=scope.tenant_id,
                                            scope_key=scope.scope_key,
                                            owner_id=scope.owner_id,
                                            session_id=scope.session_id,
                                            provider=self.backend.backend_name,
                                            state=_LS.PROVISIONING,
                                        )
                                    )
                                else:
                                    if int(lease.tenant_id) != int(scope.tenant_id):
                                        raise _sm.SandboxExecutionError(_RF.PERMISSION_DENIED, "跨租户沙箱租约冲突，拒绝复用其他租户账本行")
                                    gen = int(lease.provisioning_generation or 0) + 1
                                _clear_lease_transient(lease, _LS.PROVISIONING)
                                lease.provider, lease.provisioning_token, lease.provisioning_started_at = self.backend.backend_name, ptok, now
                                lease.provisioning_generation, lease.last_active_at = gen, now
                                if staging_snapshot:
                                    lease.snapshot_storage_key, lease.snapshot_sha256, lease.snapshot_bytes = (
                                        staging_snapshot[0],
                                        staging_snapshot[1],
                                        int(staging_snapshot[2]),
                                    )
                                await db.flush()
                                lid = int(lease.id)
                                lease.resource_marker = (
                                    mrk := _sm.build_creation_marker(deployment_id=dep, lease_id=lid, generation=gen, provisioning_token=ptok)
                                )
                                return lid, ptok, _sm.ProvisioningIdentity(dep, int(scope.tenant_id), lid, gen, mrk, scope.scope_key)
                            excess = cnt - max_act + 1
                            q = (
                                select(_L.id, _L.scope_key)
                                .where(_L.state == _LS.ACTIVE, _L.scope_key != scope.scope_key)
                                .order_by(_L.last_active_at.asc(), _L.id.asc())
                            )
                            cands = [(int(r[0]), str(r[1])) for r in (await db.execute(q)).all()]
                    except IntegrityError:
                        retry_now = True
            if retry_now:
                continue
            busy, evicted = {h.scope.scope_key for h in self._handles.values()}, 0
            with system_cross_tenant_scope("sandbox_admission"):
                for cid, cs in cands:
                    if evicted >= excess:
                        break
                    if cs not in busy and await _hibernate_single_lease(sessions, lease_id=cid, backend=self.backend, settings=settings) in {
                        "hibernated",
                        "destroyed",
                    }:
                        evicted += 1
            if evicted > 0:
                continue
            if (rem := dl - time.monotonic()) <= 0:
                raise _sm.SandboxExecutionError(_RF.RATE_LIMITED, f"计算沙箱并发已达全局硬上限（{max_act}），请稍后重试")
            await asyncio.sleep(min(0.5, rem))

    async def _activate_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        lease_id: int,
        prov_token: str,
        ident: _sm.ProvisioningIdentity,
        run: AgentRun | None,
        compute: ComputeInstance,
        synced: dict[str, dict[str, str | int]],
        contract: _sm.ProvisionedSandboxContract | None,
        now: datetime,
        expires_at: datetime,
        *,
        clear_staged_key: str | None = None,
    ) -> bool:
        if not (sid := str(compute.instance_id or "").strip()):
            return False
        with system_cross_tenant_scope("sandbox_activate"):
            async with sessions.begin() as db:
                lease = await _lock_lease(db, lease_id=lease_id)
                if not (
                    lease
                    and int(lease.tenant_id) == int(ident.tenant_id)
                    and lease.state == _LS.PROVISIONING
                    and lease.provisioning_token == prov_token
                    and int(lease.provisioning_generation or 0) == ident.generation
                    and lease.resource_marker == ident.creation_marker
                ):
                    return False
                if run is not None and getattr(run, "lease_token", None):
                    if not ((r := await db.get(_R, run.id)) and int(r.tenant_id) == int(ident.tenant_id) and r.lease_token == run.lease_token):
                        return False
                lease.provider, lease.sandbox_id, lease.state = self.backend.backend_name, sid, _LS.ACTIVE
                lease.provisioning_token = lease.provisioning_started_at = lease.reclaim_token = lease.reclaim_started_at = None
                lease.synced_inputs, lease.last_active_at, lease.idle_expires_at = synced, now, expires_at
                if contract is not None:
                    lease.provisioned_contract_json = contract.to_dict()
                if clear_staged_key and lease.snapshot_storage_key == clear_staged_key:
                    lease.snapshot_storage_key, lease.snapshot_sha256, lease.snapshot_bytes = None, None, 0
                return True

    async def _rollback_provisioning_lease(
        self,
        sessions: async_sessionmaker[AsyncSession],
        lease_id: int,
        prov_token: str,
        identity: _sm.ProvisioningIdentity,
        scope: SandboxScope,
        compute: ComputeInstance | None,
        settings: AppSettings | None = None,
    ) -> None:
        del settings
        ledger_sid, activated = None, False
        with system_cross_tenant_scope("sandbox_rollback"):
            async with sessions.begin() as db:
                if (lease := await _lock_lease(db, lease_id=lease_id)) is not None:
                    same_g = int(lease.provisioning_generation or 0) == identity.generation
                    if lease.state == _LS.PROVISIONING and lease.provisioning_token == prov_token and same_g:
                        _clear_lease_transient(lease, _LS.HIBERNATED if (scope.persistent and lease.snapshot_storage_key) else _LS.DESTROYED)
                    elif lease.state in _LIVE:
                        ledger_sid = lease.sandbox_id
                        activated = bool(
                            compute
                            and lease.state == _LS.ACTIVE
                            and lease.sandbox_id == compute.instance_id
                            and same_g
                            and lease.resource_marker == identity.creation_marker
                        )
        if activated:
            return
        if compute is not None and (not ledger_sid or compute.instance_id != ledger_sid):
            with suppress(Exception):
                await compute.destroy()
        elif compute is None and callable((fn := getattr(self.backend, "cleanup_provisioning_leak", None))):
            with suppress(Exception):
                await fn(identity=identity, active_sandbox_id=ledger_sid)

    async def _hydrate_handle(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        handle: ManagedSandboxHandle,
        settings: AppSettings,
        extra_input_ids: Sequence[str] = (),
        skill_mounts: Sequence[_sm.SandboxSkillMount] = (),
        preloaded_inputs: Sequence[tuple[str, Any]] | None = None,
    ) -> None:
        max_b = settings.code_sandbox.max_input_bytes
        desired = (
            list(preloaded_inputs)
            if preloaded_inputs is not None
            else await resolve_sandbox_input_artifacts(sessions, run, max_input_bytes=max_b, extra_input_ids=extra_input_ids)
        )
        native_sk, sk_rev = require_backend_capabilities(self.backend).supports_native_skill_mounts, self._skill_rev.get(run.id, 0)
        names, synced, changed, siblings = {n for n, _ in desired}, dict(handle.synced_inputs), False, False
        if handle.scope.persistent:
            siblings = any(rid != run.id and h.scope.scope_key == handle.scope.scope_key for rid, h in self._handles.items())
            if not siblings:
                async with sessions() as db:
                    siblings = await _scope_has_other_runs(
                        db,
                        handle.scope.scope_key,
                        handle.scope.session_id,
                        exclude_run_id=run.id,
                        states=(_RS.RUNNING, _RS.QUEUED, _RS.INTERRUPTED, _RS.CANCEL_REQUESTED),
                    )
        if not siblings:
            for k in [k for k in synced if not k.startswith(("skill:", "skill_mount:")) and k not in names]:
                await handle.storage.delete_input_file(k)
                del synced[k]
                changed = True
        mounted: list[dict[str, str | int]] = []
        for sname, item in desired:
            ex = synced.get(sname)
            if not (isinstance(ex, dict) and (ex.get("artifact_id"), ex.get("sha256"), ex.get("byte_size")) == (item.id, item.sha256, item.byte_size)):
                try:
                    blob = await read_blob(item.storage_key, max_bytes=max_b, settings=settings.artifact)
                except Exception:
                    raise ValueError(f"读取输入文件 {item.filename} 失败") from None
                if len(blob) != item.byte_size or hashlib.sha256(blob).hexdigest() != item.sha256:
                    raise ValueError(f"输入文件 {item.filename} 完整性校验失败")
                await handle.storage.write_input_file(sname, blob)
                synced[sname], changed = {"artifact_id": item.id, "sha256": item.sha256, "byte_size": item.byte_size}, True
            mounted.append({"artifact_id": item.id, "filename": sname, "path": f"/input/{sname}", "byte_size": item.byte_size})
        if native_sk:
            handle.hydrated_skill_revision = sk_rev
        elif handle.hydrated_skill_revision != sk_rev and skill_mounts:
            walked = await asyncio.to_thread(
                lambda: [
                    (f"{m.name}/{r}", hashlib.sha256(d := p.read_bytes()).hexdigest(), len(d), d)
                    for m in skill_mounts
                    for r, p, _ in _sm.walk_regular_files_sync(m.host_dir, skip_hidden=True, skip_internal=False)
                ]
            )
            if not siblings:
                dkeys = {f"skill:{r}" for r, _, _, _ in walked}
                for ok in [k for k in synced if k.startswith("skill:") and k not in dkeys]:
                    with suppress(FileNotFoundError, ValueError, OSError):
                        await handle.storage.delete_skill_file(ok.removeprefix("skill:"))
                    del synced[ok]
                    changed = True
            pending = [
                (f"skill:{r}", r, d, sz, data)
                for r, d, sz, data in walked
                if not (isinstance((c := synced.get(f"skill:{r}")), dict) and c.get("sha256") == d and c.get("byte_size") == sz)
            ]
            if pending:
                await asyncio.gather(*(handle.storage.write_skill_file(r, data) for _, r, _, _, data in pending))
                synced.update({sk: {"sha256": d, "byte_size": sz} for sk, _, d, sz, _ in pending})
                changed = True
            handle.hydrated_skill_revision = sk_rev
        handle.mounted_inputs = mounted
        if changed:
            handle.synced_inputs = await self.save_synced_inputs(
                sessions, handle.lease_id, synced, ttl_seconds=settings.code_sandbox.idle_ttl_seconds, merge_only=siblings
            )

    async def save_synced_inputs(
        self,
        sessions: async_sessionmaker[AsyncSession],
        lease_id: int,
        synced: dict[str, dict[str, str | int]] | None,
        ttl_seconds: int = 1800,
        *,
        merge_only: bool = False,
    ) -> dict[str, dict[str, str | int]]:
        now, final = shanghai_now(naive=True), dict(synced) if synced is not None else {}
        async with sessions.begin() as db:
            if (lease := await _lock_lease(db, lease_id=lease_id)) and lease.state == _LS.ACTIVE:
                if synced is not None:
                    final = {**lease.synced_inputs, **synced} if (merge_only and isinstance(lease.synced_inputs, dict)) else final
                    lease.synced_inputs = final
                lease.last_active_at, lease.idle_expires_at = now, now + timedelta(seconds=max(60, ttl_seconds))
        return final

    async def close_run(self, run_id: str) -> None:
        h, ctx = self._handles.pop(run_id, None), self.registered_contexts.pop(run_id, None)
        self._skill_rev.pop(run_id, None)
        self.recorded_outputs.pop(run_id, None)
        if h is None:
            return
        same_sc = any(o.scope.scope_key == h.scope.scope_key for o in self._handles.values())
        if ctx and (not h.scope.persistent or (h.scope.ephemeral_compute and not same_sc)):
            with suppress(Exception), system_cross_tenant_scope("sandbox_close_ephemeral"):
                if await _hibernate_single_lease(
                    ctx[0], lease_id=h.lease_id, backend=self.backend, settings=ctx[1], exclude_run_id=run_id, compute_hint=h.compute, storage_hint=h.storage
                ) in {"hibernated", "destroyed"}:
                    return
        with suppress(Exception):
            await (h.compute.destroy() if not h.scope.persistent else release_backend_client(self.backend, h.compute))

    async def aclose(self) -> None:
        handles = list(self._handles.values())
        for d in (self._handles, self.registered_contexts, self._skill_rev, self.recorded_outputs):
            d.clear()
        seen: set[str] = set()
        for h in sorted(handles, key=lambda x: x.scope.persistent):
            if h.compute.instance_id not in seen:
                seen.add(h.compute.instance_id)
                with suppress(Exception):
                    await (h.compute.destroy() if not h.scope.persistent else release_backend_client(self.backend, h.compute))
        if self._owns_backend:
            await self.backend.aclose()


async def _scope_has_other_runs(
    db: AsyncSession,
    scope_key: str,
    session_id: str | None,
    *,
    exclude_run_id: str | None = None,
    states: tuple[RunState, ...] = (_RS.RUNNING, _RS.CANCEL_REQUESTED),
) -> bool:
    extra = (_R.id != exclude_run_id,) if exclude_run_id else ()
    for tok, col in ((":ro:", _R.id), (":sub:", _R.thread_id), (":thread:", _R.thread_id), (":run:", _R.id)):
        if tok in scope_key and (val := scope_key.rsplit(tok, 1)[1]):
            return (await db.scalar(select(_R.id).where(col == val, _R.state.in_(states), *extra).limit(1))) is not None
    if session_id:
        ws_c = or_(_R.parent_run_id.is_(None), _R.workspace_mode != _WM.ISOLATED.value)
        return (await db.scalar(select(_R.id).where(_R.session_id == session_id, ws_c, _R.state.in_(states), *extra).limit(1))) is not None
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
    rtok = uuid4().hex
    async with sessions.begin() as db:
        row = await _lock_lease(db, lease_id=lease_id)
        if row is None or row.state not in _LIVE:
            return "skipped"
        if row.state == _LS.ACTIVE and require_expired_before and (not row.idle_expires_at or row.idle_expires_at > require_expired_before):
            return "skipped"
        if row.state == _LS.HIBERNATING and (
            not allow_stale_hibernating_before or not (ts := row.reclaim_started_at or row.update_time) or ts > allow_stale_hibernating_before
        ):
            return "skipped"
        if await _scope_has_other_runs(db, row.scope_key, row.session_id, exclude_run_id=exclude_run_id):
            return "skipped_busy"
        row.state, row.reclaim_token, row.reclaim_started_at = _LS.HIBERNATING, rtok, shanghai_now(naive=True)
        c_scope, c_persist, c_sid = row.scope_key, _is_persistent_scope_key(row.scope_key, row.session_id), row.sandbox_id
        c_gen, c_ver, old_snap = int(row.provisioning_generation or 0), int(row.workspace_version or 0), row.snapshot_storage_key
    new_k, new_sha, new_b, ver, saved = None, None, 0, None, False

    async def _cas(mode: Literal["snap", "restore", "finish"]) -> bool:
        nonlocal saved
        async with sessions.begin() as db:
            r = await _lock_lease(db, lease_id=lease_id)
            if not (r and r.state == _LS.HIBERNATING and r.reclaim_token == rtok and int(r.provisioning_generation or 0) == c_gen):
                return False
            if mode == "restore":
                r.state, r.reclaim_token, r.reclaim_started_at, r.idle_expires_at = _LS.ACTIVE, None, None, shanghai_now(naive=True) + timedelta(seconds=300)
                return True
            if mode == "finish":
                _clear_lease_transient(r, _LS.HIBERNATED if c_persist else _LS.DESTROYED)
                r.synced_inputs = None
            if new_k and not saved:
                r.snapshot_storage_key, r.snapshot_sha256, r.snapshot_bytes, saved = new_k, new_sha, new_b, True
            if ver is not None and ver >= int(r.workspace_version or 0):
                r.workspace_version, r.workspace_manifest_sha256 = ver, new_sha or r.workspace_manifest_sha256
            return True

    if c_sid:
        comp = compute_hint if (compute_hint and compute_hint.instance_id == c_sid) else None
        try:
            comp = comp or await backend.connect(c_sid)
            if comp is not None and c_persist:
                st = (storage_hint if compute_hint is comp else None) or open_backend_storage(backend, comp, scope_key=c_scope)
                new_k, new_sha, new_b = await export_workspace_snapshot_to_blob(st, settings=settings)
                if new_k and new_sha and new_b > 0:
                    ver = max(1, c_ver + 1)
                elif c_ver > 0 and not old_snap:
                    raise _sm.WorkspaceUnrecoverableError("休眠导出快照为空且无可用历史快照，拒绝销毁计算实例")
        except Exception as exc:
            await delete_blob_quiet(new_k, settings.artifact)
            if comp is not None:
                await release_backend_client(backend, comp)
            logger.warning("休眠工作区快照失败 scope={} err={}", c_scope, type(exc).__name__)
            await _cas("restore")
            return "export_failed"
        if comp is not None:
            if (new_k or ver is not None) and not await _cas("snap"):
                await release_backend_client(backend, comp)
                if not saved:
                    await delete_blob_quiet(new_k, settings.artifact)
                return "skipped"
            with suppress(Exception):
                await comp.destroy()
    if not await _cas("finish"):
        if not saved:
            await delete_blob_quiet(new_k, settings.artifact)
        return "skipped"
    if new_k and old_snap != new_k:
        await delete_blob_quiet(old_snap, settings.artifact)
    return "hibernated" if c_persist else "destroyed"


async def hibernate_expired_sandboxes(
    sessions: async_sessionmaker[AsyncSession], *, backend: ComputeBackend, settings: AppSettings, limit: int = 32
) -> dict[str, int]:
    now, stale = shanghai_now(naive=True), shanghai_now(naive=True) - timedelta(seconds=_HIB_STALE)
    counts = {"hibernated": 0, "destroyed": 0, "skipped_busy": 0, "recovered_hibernating": 0, "export_failed": 0}
    with system_cross_tenant_scope("sandbox_hibernate"):
        async with sessions() as db:
            sc = func.coalesce(_L.reclaim_started_at, _L.update_time)
            stale_ids = list((await db.scalars(select(_L.id).where(_L.state == _LS.HIBERNATING, sc <= stale).order_by(sc).limit(limit))).all())
            exp_ids = list(
                (
                    await db.scalars(
                        select(_L.id)
                        .where(_L.state == _LS.ACTIVE, _L.idle_expires_at.is_not(None), _L.idle_expires_at <= now)
                        .order_by(_L.idle_expires_at)
                        .limit(limit)
                    )
                ).all()
            )
        for lid in stale_ids:
            if (
                out := await _hibernate_single_lease(sessions, lease_id=lid, backend=backend, settings=settings, allow_stale_hibernating_before=stale)
            ) != "skipped":
                counts["recovered_hibernating" if out in ("hibernated", "destroyed") else out] += 1
        for lid in exp_ids:
            if (out := await _hibernate_single_lease(sessions, lease_id=lid, backend=backend, settings=settings, require_expired_before=now)) != "skipped":
                counts[out] += 1
    return counts


async def reconcile_orphan_sandboxes(sessions: async_sessionmaker[AsyncSession], *, backend: ComputeBackend, settings: AppSettings) -> dict[str, int]:
    now = shanghai_now(naive=True)
    stale = now - timedelta(seconds=max(30, int(settings.code_sandbox.provisioning_stale_seconds)))
    our_dep = str(getattr(backend, "deployment_id", "") or "").strip() or _sm.current_deployment_id(settings.code_sandbox)
    counts = {
        k: 0
        for k in (
            "stale_provisioning_recovered",
            "orphans_killed",
            "skipped_pool",
            "skipped_provisioning",
            "skipped_foreign",
            "skipped_unproven",
            "skipped_claimed",
        )
    }
    cleanup_fn, list_fn, kill_fn = (getattr(backend, n, None) for n in ("cleanup_provisioning_leak", "list_managed_sandboxes", "kill_remote_sandbox"))
    with system_cross_tenant_scope("sandbox_reconcile"):
        async with sessions() as db:
            stale_ids = list(
                (
                    await db.scalars(
                        select(_L.id)
                        .where(_L.state == _LS.PROVISIONING, or_(_L.provisioning_started_at.is_(None), _L.provisioning_started_at <= stale))
                        .order_by(_L.id)
                    )
                ).all()
            )
        for lid in stale_ids:
            tok, ident, persist, gen = uuid4().hex, None, False, 0
            async with sessions.begin() as db:
                row = await _lock_lease(db, lease_id=lid)
                if not row or row.state != _LS.PROVISIONING or (row.provisioning_started_at and row.provisioning_started_at > stale):
                    continue
                if row.reclaim_token and row.reclaim_started_at and row.reclaim_started_at > stale:
                    counts["skipped_claimed"] += 1
                    continue
                row.reclaim_token, row.reclaim_started_at = tok, now
                persist, gen = _is_persistent_scope_key(row.scope_key, row.session_id), int(row.provisioning_generation or 0)
                if gen > 0 and row.resource_marker:
                    ident = _sm.ProvisioningIdentity(our_dep, int(row.tenant_id), int(row.id), gen, row.resource_marker, row.scope_key)
            if ident and callable(cleanup_fn):
                with suppress(Exception):
                    await cleanup_fn(identity=ident, active_sandbox_id=None)
            async with sessions.begin() as db:
                row = await _lock_lease(db, lease_id=lid)
                if row and row.state == _LS.PROVISIONING and row.reclaim_token == tok and int(row.provisioning_generation or 0) == gen:
                    _clear_lease_transient(row, _LS.HIBERNATED if (persist and row.snapshot_storage_key) else _LS.DESTROYED)
                    counts["stale_provisioning_recovered"] += 1
        if not (callable(list_fn) and callable(kill_fn)):
            return counts
        for item in await list_fn():
            sid = str(item.get("id") or "").strip()
            if not sid or str(item.get("state") or "").upper() in {"TERMINATED", "KILLED", "STOPPED"}:
                continue
            if not isinstance((meta := item.get("metadata")), dict):
                counts["skipped_unproven"] += 1
                continue
            pool, dep, ten, ltag, gtag, mtag = (str(meta.get(k) or "").strip() for k in _RKEYS)
            tag = (
                "skipped_pool"
                if (pool and not ltag)
                else ("skipped_foreign" if (dep and dep != our_dep) else ("skipped_unproven" if not (dep and gtag and mtag and ltag.isdigit()) else ""))
            )
            claim_tok: str | None = None
            if not tag:

                def _same(r: SandboxLease | None) -> bool:
                    return bool(
                        r and (not ten or ten == str(int(r.tenant_id))) and str(int(r.provisioning_generation or 0)) == gtag and r.resource_marker == mtag
                    )

                async with sessions.begin() as db:
                    owner, row = await db.scalar(select(_L).where(_L.sandbox_id == sid, _L.state.in_(_LIVE))), await _lock_lease(db, lease_id=int(ltag))
                    if owner is not None:
                        tag = "keep" if (row and row.id == owner.id and _same(owner)) else "skipped_unproven"
                    elif row is not None:
                        if ten and ten != str(int(row.tenant_id)):
                            tag = "skipped_unproven"
                        elif row.state == _LS.PROVISIONING and row.provisioning_started_at and row.provisioning_started_at > stale and _same(row):
                            tag = "skipped_provisioning"
                        elif row.state in _LIVE and row.sandbox_id == sid and _same(row):
                            tag = "keep"
                        elif row.reclaim_token and row.reclaim_started_at and row.reclaim_started_at > stale:
                            tag = "skipped_claimed"
                        else:
                            claim_tok = uuid4().hex
                            row.reclaim_token, row.reclaim_started_at = claim_tok, now
            if tag:
                if tag != "keep":
                    counts[tag] += 1
                continue
            try:
                await kill_fn(sid)
                counts["orphans_killed"] += 1
            except Exception as exc:
                logger.warning("控制面对账 GC 查杀幽灵沙箱失败 sid={} err={}", sid, type(exc).__name__)
            finally:
                if claim_tok is not None:
                    with suppress(Exception):
                        async with sessions.begin() as db:
                            if (row := await _lock_lease(db, lease_id=int(ltag))) is not None and row.reclaim_token == claim_tok:
                                row.reclaim_token = row.reclaim_started_at = None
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
    active, sctx = settings or AppSettings(), get_tenant_scope()
    be = backend or get_shared_sandbox_backend(active)
    pre = f"t{sctx.tenant_id}:" if (sctx.mode == TenantScopeMode.TENANT and sctx.tenant_id is not None) else ""
    skey = _safe_scope_token(f"{pre}u{owner_id}:session:{session_id}")
    esc, targets = skey.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_"), []
    async with sessions.begin() as db:
        rows = (
            await db.scalars(
                select(_L)
                .where(
                    _L.owner_id == owner_id,
                    or_(_L.session_id == session_id, _L.scope_key == skey, _L.scope_key.like(f"{esc}:sub:%", escape="\\")),
                )
                .order_by(_L.id)
                .with_for_update()
            )
        ).all()
        for lease in rows:
            targets.append((lease.sandbox_id, lease.snapshot_storage_key))
            _clear_lease_transient(lease, _LS.DESTROYED)
            lease.snapshot_storage_key = lease.snapshot_sha256 = lease.synced_inputs = None
            lease.snapshot_bytes = 0
    for sid, snap in targets:
        if sid:
            with suppress(Exception):
                if (comp := await be.connect(sid)) is not None:
                    await comp.destroy()
        await delete_blob_quiet(snap, active.artifact)


async def _referenced_sandbox_snapshot_keys(db: AsyncSession, keys: list[str]) -> set[str]:
    return {k for k in (await db.scalars(select(_L.snapshot_storage_key).where(_L.snapshot_storage_key.in_(keys)))).all() if k} if keys else set()


def register_sandbox_plugins() -> None:
    register_blob_gc_provider(SANDBOX_BLOB_NAMESPACE, _referenced_sandbox_snapshot_keys)
    register_shutdown_hook("sandbox_shared_backend", shutdown_shared_sandbox_backend)


async def prune_local_tool_directories(sessions: async_sessionmaker[AsyncSession], *, settings: CodeSandboxSettings | None = None) -> dict[str, int]:
    active = settings or CodeSandboxSettings()
    cutoff, root = time.time() - active.resource_grace_seconds, resolve_sandbox_root(active.storage_dir)
    pkg_dir, hex64 = root / SKILL_PACKAGE_CACHE_SUBDIR, re.compile(r"[a-f0-9]{64}")
    cands = (
        await asyncio.to_thread(lambda: [p.name for p in pkg_dir.iterdir() if p.is_dir() and not p.is_symlink() and hex64.fullmatch(p.name)])
        if (pkg_dir.is_dir() and not pkg_dir.is_symlink())
        else []
    )
    loader, act_ids, m_hashes, db_hashes = _REFERENCED_SKILL_HASH_LOADER.get(), set(), set(), set()
    with system_cross_tenant_scope("sandbox_local_dir_gc"):
        async with sessions() as db:
            for st, sid, synced in (
                await db.execute(select(_L.state, _L.sandbox_id, _L.synced_inputs).where(_L.state.in_((_LS.PROVISIONING, *_LIVE, _LS.HIBERNATED))))
            ).all():
                if st in _LIVE:
                    if sid:
                        act_ids.add(sid)
                    if isinstance(synced, Mapping):
                        m_hashes.update(
                            v["content_hash"]
                            for k, v in synced.items()
                            if k.startswith("skill_mount:") and isinstance(v, Mapping) and isinstance(v.get("content_hash"), str)
                        )
            if loader and cands:
                db_hashes = set(await loader(db, cands))

    def _sweep() -> int:
        removed, prot = 0, m_hashes | db_hashes
        rules = (
            (pkg_dir, lambda p: p.name.startswith(".tmp-") or (bool(hex64.fullmatch(p.name)) and loader is not None and p.name not in prot)),
            (root / "bwrap-instances", lambda p: p.name.startswith("bwrap-") and p.name not in act_ids),
        )
        for base, pred in rules:
            if base.is_dir() and not base.is_symlink():
                for p in base.iterdir():
                    if not p.is_symlink() and p.is_dir() and pred(p):
                        with suppress(PermissionError, FileNotFoundError):
                            if p.stat().st_mtime < cutoff:
                                _sm.remove_tree(p)
                                removed += 1
        return removed

    return {"directories": await asyncio.to_thread(_sweep)}
