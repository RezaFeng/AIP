# -*- coding: utf-8 -*-
"""基于 pydantic_ai.workspaces 的会话沙箱工作区适配器（存储/计算平面解耦、物理隔离、只读隔离与内容权威分级）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
import hashlib
import os
import posixpath
from pathlib import Path, PurePosixPath
import shlex
import tempfile
import time
from typing import Any, Literal

from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.tools import RunContext
from pydantic_ai.workspaces import (
    AuthorityWorkspace,
    CommandResult,
    FileEntry,
    ReadOnlyWorkspace,
    SupportsCommands,
    SupportsFilesystem,
    SupportsMove,
    SupportsRealpath,
    SupportsRunInDirectory,
    Workspace,
    WorkspaceBackend,
    WorkspaceCommand,
    WorkspaceReadOnlyError,
    WorkspaceRef,
    WorkspaceTimeoutError,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.registry import PluginSlot
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.artifacts.blob import open_blob_stream, read_blob
from app.services.sandbox.compute import ComputeExecRequest
from app.services.sandbox.lifecycle import (
    ManagedSandboxHandle,
    SandboxScope,
    SandboxSessionManager,
    resolve_sandbox_scope,
    resolve_sandbox_scope_chain_for_run,
)
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_TEXT_BYTES,
    BackendCapabilities,
    IsolatedWorkspaceCommitResult,
    MountPlan,
    SandboxFileEntry,
    SandboxSkillMount,
    WorkspaceCommitResult,
    normalize_input_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
    resolve_mount_plan,
)
from app.services.sandbox.storage import (
    LocalPosixWorkspaceStorage,
    StorageRoot,
    WorkspacePathLockRegistry,
    WorkspaceStorage,
    list_local_skill_dir_sync,
    open_local_skill_file_sync,
    stat_local_skill_entry_sync,
)

_HANDLE_CACHE_TTL_SECONDS = 30.0
_INPUT_STREAM_CHUNK_BYTES = 65536

VirtualRoot = Literal["root", "workspace", "input", "skills"]
AuthorityLevel = Literal["operator", "user", "none"]
SkillAuthorityLoader = Callable[[AsyncSession, AgentRun], Awaitable[Mapping[str, AuthorityLevel]]]
_SKILL_AUTHORITY_LOADER: PluginSlot[SkillAuthorityLoader] = PluginSlot("sandbox.workspace.skill_authority_loader")


def register_skill_authority_loader(loader: SkillAuthorityLoader) -> None:
    _SKILL_AUTHORITY_LOADER.set(loader)


async def resolve_run_skill_path_authority(
    db: AsyncSession,
    run: AgentRun,
) -> dict[str, AuthorityLevel]:
    loader = _SKILL_AUTHORITY_LOADER.get()
    if loader is None:
        return {}
    return dict(await loader(db, run))


_ROOT_PREFIXES: tuple[tuple[str, VirtualRoot], ...] = (
    ("/workspace", "workspace"),
    ("/input", "input"),
    ("/skills", "skills"),
)


def parse_sandbox_virtual_path(raw_path: str) -> tuple[VirtualRoot, str]:
    """将虚拟 POSIX 路径规范化并严格限制在 /workspace、/input 或 /skills 根域内。"""
    norm = posixpath.normpath((raw_path or "/workspace").strip())
    if not norm.startswith("/"):
        norm = posixpath.normpath(f"/workspace/{norm}")
    if norm == "/":
        return "root", ""
    if norm == "/workspace":
        return "workspace", ""
    if norm.startswith("/workspace/"):
        return "workspace", normalize_workspace_relpath(norm)
    if norm == "/input":
        return "input", ""
    if norm.startswith("/input/"):
        return "input", normalize_input_relpath(norm)
    if norm == "/skills":
        return "skills", ""
    if norm.startswith("/skills/"):
        return "skills", normalize_skill_relpath(norm)
    raise PermissionError(f"路径超出沙箱允许边界：{raw_path}")


def _create_temp_read_file(suffix: str) -> Path:
    with tempfile.NamedTemporaryFile(
        mode="wb",
        prefix="yp-ws-read-",
        suffix=suffix,
        delete=False,
    ) as tmp:
        return Path(tmp.name)


class SandboxWorkspaceBackend(
    WorkspaceBackend,
    SupportsFilesystem,
    SupportsCommands,
    SupportsMove,
    SupportsRealpath,
    SupportsRunInDirectory,
):
    """将 SandboxSessionManager（存储平面 LocalPosix + 计算平面 bwrap/OpenSandbox）适配为原生 pydantic_ai WorkspaceBackend。"""

    def __init__(
        self,
        *,
        manager: SandboxSessionManager,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings,
        delegation_workspace_mode: str | None = None,
        mount_plan: MountPlan | None = None,
        scope: SandboxScope | None = None,
        ancestor_scopes: Sequence[SandboxScope] = (),
    ) -> None:
        self._manager = manager
        self._sessions = sessions
        self._run = run
        self._settings = settings
        self._delegation_workspace_mode = delegation_workspace_mode
        self._mount_plan_explicit = mount_plan is not None
        self._scope = (
            scope
            if scope is not None
            else resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        )
        self._ancestor_scopes: tuple[SandboxScope, ...] = tuple(ancestor_scopes)
        self._scope_resolved = scope is not None or run.parent_run_id is None
        self._mount_plan = mount_plan if mount_plan is not None else self._build_mount_plan(self._scope)
        self._ref = WorkspaceRef(provider=manager.backend.backend_name, id=self._scope.scope_key)
        self._known_dirs: set[str] = {"output"}
        self._recorded_output_paths: set[str] = set()
        self._acquired = False
        self._storage_touched = False
        self._storage_lease_ensured = False
        self._volume_recovery_checked = False
        self._isolated_fork_ensured = False
        self._cached_handle: ManagedSandboxHandle | None = None
        self._cached_at: float = 0.0
        self._cached_skill_revision: int = -1
        self._storage: LocalPosixWorkspaceStorage | None = None
        self._storage_dir: Path | None = None
        self._virtual_inputs_cache: dict[str, Any] | None = None
        self._skill_mounts_cache: dict[str, SandboxSkillMount] | None = None
        self._skill_mounts_revision: int = -1

    def _build_mount_plan(self, scope: SandboxScope) -> MountPlan:
        if callable(getattr(self._manager, "resolve_run_mount_plan", None)):
            return self._manager.resolve_run_mount_plan(
                self._run,
                self._settings,
                delegation_workspace_mode=self._delegation_workspace_mode,
                scope=scope,
            )
        caps = getattr(getattr(self._manager, "backend", None), "capabilities", None)
        return resolve_mount_plan(
            tenant_id=scope.tenant_id,
            scope_key=scope.scope_key,
            workspace_mode=getattr(self._run, "workspace_mode", None),
            delegation_workspace_mode=self._delegation_workspace_mode,
            settings=self._settings.code_sandbox,
            workspace_source_scope_key=scope.readonly_source_scope_key,
            run_timeout_seconds=getattr(self._run, "tool_timeout_seconds", None),
            persistent=scope.persistent,
            has_parent_fork=scope.parent_scope_key is not None,
            backend_capabilities=caps if isinstance(caps, BackendCapabilities) else None,
        )

    async def _ensure_scope_resolved(self) -> SandboxScope:
        if self._scope_resolved or self._sessions is None or self._run.parent_run_id is None:
            return self._scope
        chain = await resolve_sandbox_scope_chain_for_run(
            self._sessions,
            self._run,
            delegation_workspace_mode=self._delegation_workspace_mode,
        )
        resolved = chain[-1]
        self._ancestor_scopes = chain[:-1]
        if (
            resolved.scope_key != self._scope.scope_key
            or resolved.parent_scope_key != self._scope.parent_scope_key
            or resolved.readonly_source_scope_key != self._scope.readonly_source_scope_key
        ):
            self._scope = resolved
            self._ref = WorkspaceRef(provider=self._manager.backend.backend_name, id=resolved.scope_key)
            self._storage = None
            self._storage_dir = None
            if not self._mount_plan_explicit:
                self._mount_plan = self._build_mount_plan(resolved)
        self._scope_resolved = True
        return self._scope

    @property
    def mount_plan(self) -> MountPlan:
        return self._mount_plan

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return tuple(sorted(self._recorded_output_paths))

    @property
    def ref(self) -> WorkspaceRef | None:
        return self._ref

    @property
    def was_acquired(self) -> bool:
        return (
            self._acquired
            or self._storage_touched
            or self._manager.has_active_run(self._run.id)
            or self._manager.has_storage_run(self._run.id)
        )

    @property
    def is_persistent(self) -> bool:
        return self._scope.persistent

    @property
    def local_workspace_dir(self) -> Path | None:
        if self._cached_handle is not None:
            ws_dir = self._cached_handle.storage.workspace_dir
            if isinstance(ws_dir, Path):
                return ws_dir
        resolver = getattr(self._manager.backend, "resolve_workspace_host_dir", None)
        if callable(resolver):
            ws_dir = resolver(self._scope.readonly_source_scope_key or self._scope.scope_key)
            if isinstance(ws_dir, Path):
                return ws_dir
        return None

    async def working_dir(self) -> str:
        return "/workspace"

    def _invalidate_handle_cache(self) -> None:
        self._cached_handle = None
        self._cached_at = 0.0

    def _has_active_compute_sandbox(self) -> bool:
        checker = getattr(self._manager, "has_active_compute_sandbox", None)
        if callable(checker):
            if checker(self._scope.scope_key):
                return True
            if self._scope.readonly_source_scope_key and checker(self._scope.readonly_source_scope_key):
                return True
            return False
        return self._manager.has_active_run(self._run.id)

    def _get_local_storage(self) -> LocalPosixWorkspaceStorage | None:
        ws_dir = self.local_workspace_dir
        if ws_dir is None:
            return None
        if self._storage is None or self._storage_dir != ws_dir:
            lock_registry = getattr(self._manager, "path_lock_registry", None)
            if not isinstance(lock_registry, WorkspacePathLockRegistry):
                lock_registry = WorkspacePathLockRegistry()
            self._storage = LocalPosixWorkspaceStorage(
                scope_key=self._scope.scope_key,
                workspace_dir=ws_dir,
                max_workspace_bytes=self._settings.code_sandbox.workspace_max_bytes,
                max_workspace_files=self._settings.code_sandbox.workspace_max_files,
                lock_registry=lock_registry,
            )
            self._storage_dir = ws_dir
        return self._storage

    async def _resolve_local_storage(self) -> LocalPosixWorkspaceStorage | None:
        await self._ensure_scope_resolved()
        return self._get_local_storage()

    async def _ensure_volume_recoverable_if_needed(self) -> None:
        if self._volume_recovery_checked or self._sessions is None:
            return
        await self._ensure_scope_resolved()
        verify_fn = getattr(self._manager, "verify_persistent_volume_recoverable", None)
        if callable(verify_fn):
            await verify_fn(self._sessions, self._scope)
        self._volume_recovery_checked = True

    async def _ensure_isolated_fork_if_needed(self) -> None:
        if self._isolated_fork_ensured:
            return
        await self._ensure_scope_resolved()
        if not self._scope.parent_scope_key:
            return
        fork_fn = getattr(self._manager, "ensure_isolated_workspace_forked", None)
        if callable(fork_fn):
            await fork_fn(self._scope, self._settings, ancestor_scopes=self._ancestor_scopes)
        self._isolated_fork_ensured = True

    async def _mark_storage_touched(self, *, commit_result: WorkspaceCommitResult | None = None) -> None:
        self._storage_touched = True
        if self._sessions is None:
            return
        reg_fn = getattr(self._manager, "register_storage_run", None)
        if callable(reg_fn):
            reg_fn(self._run, sessions=self._sessions, settings=self._settings, scope=self._scope)
        if not self._storage_lease_ensured or commit_result is not None:
            ensure_fn = getattr(self._manager, "ensure_storage_lease", None)
            if callable(ensure_fn):
                await ensure_fn(self._sessions, self._scope, commit_result=commit_result)
            self._storage_lease_ensured = True

    async def committed_version(self) -> int:
        """读取工作区当前已提交版本号（纯本地存储零计算实例）。"""
        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            return await storage.read_version()
        return 0

    async def commit(self, *, expected_base_version: int | None = None) -> WorkspaceCommitResult:
        """显式提交工作区当前内容：执行跨进程版本检查、记录输出清单并同步账本版本。"""
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止提交修改")
        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            result = await storage.commit(expected_base_version=expected_base_version)
            self._recorded_output_paths.update(result.output_paths)
            await self._mark_storage_touched(commit_result=result)
            return result
        handle = await self._acquire_handle()
        entries = await handle.storage.list_entries("workspace")
        digest = hashlib.sha256()
        outputs: list[str] = []
        for entry in sorted(entries, key=lambda item: item.path):
            digest.update(f"{entry.path}:{entry.byte_size}:{entry.mtime_ns}\n".encode("utf-8"))
            if entry.path.startswith("output/"):
                outputs.append(entry.path)
        self._recorded_output_paths.update(outputs)
        return WorkspaceCommitResult(
            version=1 if expected_base_version is None else expected_base_version + 1,
            manifest_sha256=digest.hexdigest(),
            output_paths=tuple(sorted(set(outputs))),
            node_id=self._mount_plan.node_affinity,
        )

    async def commit_isolated_outputs(
        self,
        sessions: async_sessionmaker[AsyncSession] | None = None,
        *,
        declared_output_paths: Sequence[str] = (),
        allowed_published_paths: Sequence[str] = (),
        conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
        expected_parent_base_version: int | None = None,
        expected_checkpoint_id: str | None = None,
        expected_lease_epoch: int | None = None,
    ) -> IsolatedWorkspaceCommitResult | None:
        parent_run_id = getattr(self._run, "parent_run_id", None)
        if not parent_run_id:
            return None
        commit_fn = getattr(self._manager, "commit_isolated_workspace_outputs", None)
        if not callable(commit_fn):
            return None
        active_sessions = sessions or self._sessions
        if active_sessions is None:
            return None
        return await commit_fn(
            self._run.id,
            parent_run_id,
            sessions=active_sessions,
            declared_output_paths=declared_output_paths,
            allowed_published_paths=allowed_published_paths,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            expected_checkpoint_id=expected_checkpoint_id,
            expected_lease_epoch=expected_lease_epoch,
            settings=self._settings,
        )

    async def _resolve_virtual_inputs(self) -> dict[str, Any] | None:
        if self._sessions is None:
            return None
        if self._virtual_inputs_cache is not None:
            return self._virtual_inputs_cache
        resolver = getattr(self._manager, "resolve_virtual_inputs", None)
        if not callable(resolver):
            return None
        resolved = await resolver(self._sessions, self._run, self._settings)
        if isinstance(resolved, dict):
            self._virtual_inputs_cache = resolved
            return resolved
        return None

    async def _resolve_skill_mounts(self) -> dict[str, SandboxSkillMount] | None:
        if self._sessions is None:
            return None
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if self._skill_mounts_cache is not None and self._skill_mounts_revision == skill_rev:
            return self._skill_mounts_cache
        resolver = getattr(self._manager, "resolve_skill_mounts", None)
        if not callable(resolver):
            return None
        resolved = await resolver(self._sessions, self._run, self._settings)
        if isinstance(resolved, dict):
            self._skill_mounts_cache = resolved
            self._skill_mounts_revision = skill_rev
            return resolved
        return None

    async def _acquire_handle(self) -> ManagedSandboxHandle:
        await self._ensure_scope_resolved()
        now_mono = time.monotonic()
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if (
            self._cached_handle is not None
            and self._manager.has_active_run(self._run.id)
            and (now_mono - self._cached_at) < _HANDLE_CACHE_TTL_SECONDS
            and skill_rev == self._cached_skill_revision
        ):
            return self._cached_handle
        handle = await self._manager.acquire_for_run(
            self._sessions,
            self._run,
            self._settings,
            delegation_workspace_mode=self._delegation_workspace_mode,
        )
        self._acquired = True
        self._cached_handle = handle
        self._cached_at = time.monotonic()
        self._cached_skill_revision = self._manager.run_skill_revision(self._run.id)
        return handle

    async def _remote_storage(self) -> WorkspaceStorage:
        return (await self._acquire_handle()).storage

    async def _entries_for(self, storage: WorkspaceStorage, root: VirtualRoot) -> list[SandboxFileEntry]:
        if root in ("workspace", "input", "skills"):
            return await storage.list_entries(root)
        return []

    def _local_dir_exists(self, storage: WorkspaceStorage, root: VirtualRoot, rel: str) -> bool:
        if root != "workspace":
            return False
        base = storage.workspace_dir
        if not isinstance(base, Path):
            return False
        candidate = base / rel if rel else base
        return candidate.is_dir() and not candidate.is_symlink()

    async def realpath(self, path: str) -> str:
        raw = (path or "/workspace").strip()
        if not raw.startswith("/"):
            raw = f"/workspace/{raw}"
        return posixpath.normpath(raw)

    async def _stat_via_storage(self, storage: WorkspaceStorage, root: StorageRoot, rel: str) -> tuple[bool, int | None] | None:
        try:
            return await storage.stat_entry(root, rel)
        except Exception:
            self._invalidate_handle_cache()
            raise

    async def _read_virtual_input_bytes(self, rel: str, art: Any, *, max_bytes: int | None = None) -> bytes:
        limit = self._settings.code_sandbox.max_input_bytes
        if max_bytes is not None:
            limit = min(limit, max_bytes)
        byte_size = int(getattr(art, "byte_size", 0) or 0)
        if max_bytes is not None and byte_size > max_bytes:
            raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
        blob = await read_blob(
            str(art.storage_key),
            max_bytes=limit,
            settings=self._settings.artifact,
        )
        expected_sha = getattr(art, "sha256", None)
        if expected_sha and (len(blob) != byte_size or hashlib.sha256(blob).hexdigest() != expected_sha):
            raise ValueError(f"输入文件 {rel} 完整性校验失败")
        return blob

    @asynccontextmanager
    async def _open_virtual_input_file(self, rel: str, art: Any, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        limit = self._settings.code_sandbox.max_input_bytes
        if max_bytes is not None:
            limit = min(limit, max_bytes)
        byte_size = int(getattr(art, "byte_size", 0) or 0)
        if max_bytes is not None and byte_size > max_bytes:
            raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
        tmp_path = await asyncio.to_thread(_create_temp_read_file, Path(rel).suffix)
        try:
            blob_stream = await open_blob_stream(
                str(art.storage_key),
                chunk_size=_INPUT_STREAM_CHUNK_BYTES,
                max_bytes=limit,
                settings=self._settings.artifact,
            )
            digest = hashlib.sha256()
            total = 0
            aclose = getattr(blob_stream.chunks, "aclose", None)
            try:
                with tmp_path.open("wb") as out:
                    async for chunk in blob_stream.chunks:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > limit:
                            raise ValueError(f"输入文件超过大小上限（{limit} B）：{rel}")
                        digest.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
            finally:
                if callable(aclose):
                    with suppress(Exception):
                        await aclose()
            expected_sha = getattr(art, "sha256", None)
            if expected_sha and (total != byte_size or digest.hexdigest() != expected_sha):
                raise ValueError(f"输入文件 {rel} 完整性校验失败")
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    async def _read_local_skill_bytes(self, mount: SandboxSkillMount, sub_rel: str, *, max_bytes: int | None = None) -> bytes:
        def _do() -> bytes:
            leaf_fd, _ = open_local_skill_file_sync(mount.host_dir, mount.name, sub_rel, max_bytes=max_bytes)
            with os.fdopen(leaf_fd, "rb") as stream:
                if max_bytes is not None:
                    data = stream.read(max_bytes + 1)
                    if len(data) > max_bytes:
                        raise ValueError(f"技能文件超过大小上限（{max_bytes} B）：{mount.name}/{sub_rel}")
                    return data
                return stream.read()

        return await asyncio.to_thread(_do)

    async def exists(self, path: str) -> bool:
        try:
            root, rel = parse_sandbox_virtual_path(path)
        except (PermissionError, ValueError):
            return False
        if root == "root" or not rel:
            return True
        if root == "workspace":
            if rel in self._known_dirs:
                return True
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                return await storage.exists(rel)
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                if rel in v_inputs:
                    return True
                if not self._has_active_compute_sandbox():
                    return False
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    try:
                        entry = await asyncio.to_thread(stat_local_skill_entry_sync, mount.host_dir, skill_name, sub_rel)
                        return entry is not None
                    except ValueError:
                        return False
                if mount is None and not self._has_active_compute_sandbox():
                    return False

        remote = await self._remote_storage()
        if callable(getattr(remote, "stat_entry", None)):
            if await self._stat_via_storage(remote, root, rel) is not None:
                return True
            return self._local_dir_exists(remote, root, rel)
        entries = await self._entries_for(remote, root)
        prefix = f"{rel}/"
        if any(e.path == rel or e.path.startswith(prefix) for e in entries):
            return True
        return self._local_dir_exists(remote, root, rel)

    async def stat(self, path: str) -> FileEntry:
        try:
            root, rel = parse_sandbox_virtual_path(path)
        except ValueError as exc:
            raise FileNotFoundError(str(exc)) from None
        if root == "root":
            return FileEntry(name="/", path="/", is_dir=True, size=None)
        if not rel:
            return FileEntry(name=root, path=f"/{root}", is_dir=True, size=None)

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                try:
                    return await storage.stat(rel)
                except FileNotFoundError:
                    if rel in self._known_dirs:
                        return FileEntry(name=PurePosixPath(rel).name, path=f"/workspace/{rel}", is_dir=True, size=None)
                    raise FileNotFoundError(path) from None
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                art = v_inputs.get(rel)
                if art is not None:
                    return FileEntry(
                        name=rel,
                        path=f"/input/{rel}",
                        is_dir=False,
                        size=int(getattr(art, "byte_size", 0) or 0),
                    )
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    entry = await asyncio.to_thread(stat_local_skill_entry_sync, mount.host_dir, skill_name, sub_rel)
                    if entry is not None:
                        return entry
                    raise FileNotFoundError(path)
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)

        remote = await self._remote_storage()
        if callable(getattr(remote, "stat_entry", None)):
            direct = await self._stat_via_storage(remote, root, rel)
            if direct is not None:
                is_dir, size = direct
                return FileEntry(
                    name=PurePosixPath(rel).name,
                    path=f"/{root}/{rel}",
                    is_dir=is_dir,
                    size=None if is_dir else size,
                )
            if (root == "workspace" and rel in self._known_dirs) or self._local_dir_exists(remote, root, rel):
                return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
            raise FileNotFoundError(path)
        entries = await self._entries_for(remote, root)
        for entry in entries:
            if entry.path == rel:
                return FileEntry(
                    name=PurePosixPath(rel).name,
                    path=f"/{root}/{rel}",
                    is_dir=False,
                    size=entry.byte_size,
                )
        prefix = f"{rel}/"
        if (root == "workspace" and rel in self._known_dirs) or any(e.path.startswith(prefix) for e in entries) or self._local_dir_exists(remote, root, rel):
            return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
        raise FileNotFoundError(path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root":
            return [FileEntry(name=r, path=p, is_dir=True, size=None) for p, r in _ROOT_PREFIXES]

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                try:
                    entries = await storage.list_dir(rel)
                except FileNotFoundError:
                    if rel and rel in self._known_dirs:
                        entries = []
                    else:
                        raise FileNotFoundError(path) from None
                children: dict[str, FileEntry] = {entry.name: entry for entry in entries}
                prefix = f"{rel}/" if rel else ""
                for known in self._known_dirs:
                    if prefix and not known.startswith(prefix):
                        continue
                    rem = known[len(prefix) :]
                    if rem:
                        top = rem.split("/", 1)[0]
                        dir_rel = f"{rel}/{top}" if rel else top
                        children.setdefault(top, FileEntry(name=top, path=f"/workspace/{dir_rel}", is_dir=True, size=None))
                return [children[name] for name in sorted(children)]
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                if rel:
                    if rel in v_inputs:
                        raise NotADirectoryError(path)
                    if not self._has_active_compute_sandbox():
                        raise FileNotFoundError(path)
                elif v_inputs or not self._has_active_compute_sandbox():
                    return [
                        FileEntry(
                            name=name,
                            path=f"/input/{name}",
                            is_dir=False,
                            size=int(getattr(v_inputs[name], "byte_size", 0) or 0),
                        )
                        for name in sorted(v_inputs)
                    ]
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                if not rel:
                    if mounts or not self._has_active_compute_sandbox():
                        return [FileEntry(name=name, path=f"/skills/{name}", is_dir=True, size=None) for name in sorted(mounts)]
                else:
                    parts = rel.split("/", 1)
                    skill_name = parts[0]
                    sub_rel = parts[1] if len(parts) > 1 else ""
                    mount = mounts.get(skill_name)
                    if mount is not None and mount.host_dir.is_dir():
                        return await asyncio.to_thread(list_local_skill_dir_sync, mount.host_dir, skill_name, sub_rel)
                    if mount is None and not self._has_active_compute_sandbox():
                        raise FileNotFoundError(path)

        remote = await self._remote_storage()
        entries = await self._entries_for(remote, root)
        prefix = f"{rel}/" if rel else ""
        if rel:
            if any(e.path == rel for e in entries):
                raise NotADirectoryError(path)
            has_children = (
                any(e.path.startswith(prefix) for e in entries)
                or (root == "workspace" and rel in self._known_dirs)
                or self._local_dir_exists(remote, root, rel)
            )
            if not has_children:
                raise FileNotFoundError(path)

        children_map: dict[str, FileEntry] = {}
        for entry in entries:
            if prefix and not entry.path.startswith(prefix):
                continue
            remainder = entry.path[len(prefix) :]
            if not remainder:
                continue
            if "/" in remainder:
                dir_name = remainder.split("/", 1)[0]
                dir_rel = f"{rel}/{dir_name}" if rel else dir_name
                children_map.setdefault(dir_name, FileEntry(name=dir_name, path=f"/{root}/{dir_rel}", is_dir=True, size=None))
            else:
                children_map[remainder] = FileEntry(name=remainder, path=f"/{root}/{entry.path}", is_dir=False, size=entry.byte_size)

        if root == "workspace":
            for known in self._known_dirs:
                if prefix and not known.startswith(prefix):
                    continue
                rem = known[len(prefix) :]
                if rem:
                    top = rem.split("/", 1)[0]
                    dir_rel = f"{rel}/{top}" if rel else top
                    children_map.setdefault(top, FileEntry(name=top, path=f"/workspace/{dir_rel}", is_dir=True, size=None))

        return [children_map[name] for name in sorted(children_map)]

    async def read_bytes(self, path: str) -> bytes:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                try:
                    return await storage.read_bytes(rel)
                except PermissionError:
                    if not self._has_active_compute_sandbox():
                        raise
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                art = v_inputs.get(rel)
                if art is not None:
                    return await self._read_virtual_input_bytes(rel, art)
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    if not sub_rel:
                        raise IsADirectoryError(path)
                    return await self._read_local_skill_bytes(mount, sub_rel)
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)

        remote = await self._remote_storage()
        return await remote.read_bytes(rel, root=root)

    @asynccontextmanager
    async def open_readable_file(
        self,
        path: str,
        *,
        max_bytes: int | None = None,
    ) -> AsyncGenerator[Path, None]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                try:
                    async with storage.open_readable_file(rel, max_bytes=max_bytes) as local_path:
                        yield local_path
                    return
                except PermissionError:
                    if not self._has_active_compute_sandbox():
                        raise
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                art = v_inputs.get(rel)
                if art is not None:
                    async with self._open_virtual_input_file(rel, art, max_bytes=max_bytes) as tmp_path:
                        yield tmp_path
                    return
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    if not sub_rel:
                        raise IsADirectoryError(path)

                    def _probe_skill() -> Path:
                        leaf_fd, resolved = open_local_skill_file_sync(
                            mount.host_dir,
                            mount.name,
                            sub_rel,
                            max_bytes=max_bytes,
                        )
                        os.close(leaf_fd)
                        return resolved

                    resolved_skill = await asyncio.to_thread(_probe_skill)
                    yield resolved_skill
                    return
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)

        remote = await self._remote_storage()
        tmp_path = await asyncio.to_thread(_create_temp_read_file, Path(rel).suffix)
        try:
            await remote.copy_file_to_local(rel, tmp_path, root=root, max_bytes=max_bytes)
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    async def write_bytes(self, path: str, data: bytes, *, expected_base_version: int | None = None) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，请将文件写入 /workspace")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止写入")
        if not rel:
            raise IsADirectoryError(path)
        if len(data) > MAX_WORKSPACE_TEXT_BYTES * 8:
            raise ValueError(f"写入文件超出容量上限：{path}")

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.write_bytes(rel, data, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
        else:
            remote = await self._remote_storage()
            await remote.write_bytes(rel, data, append=False, expected_base_version=expected_base_version)
        if rel.startswith("output/"):
            self._recorded_output_paths.add(rel)
        if "/" in rel:
            parent = str(PurePosixPath(rel).parent)
            if parent and parent != ".":
                self._known_dirs.add(parent)

    async def make_dir(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止创建目录")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止创建目录")
        if not rel:
            return
        parts = rel.split("/")
        for idx in range(1, len(parts) + 1):
            self._known_dirs.add("/".join(parts[:idx]))

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.make_dir(rel)
            await self._mark_storage_touched()
            return

        remote = await self._remote_storage()
        await remote.make_dir(rel)

    async def remove(self, path: str, *, expected_base_version: int | None = None) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止删除")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止删除")
        if not rel:
            raise ValueError("不允许删除工作区根目录")

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.remove(rel, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
            prefix = f"{rel}/"
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}
            self._recorded_output_paths = {p for p in self._recorded_output_paths if p != rel and not p.startswith(prefix)}
            return

        remote = await self._remote_storage()
        try:
            await remote.delete_file(rel, expected_base_version=expected_base_version)
            self._recorded_output_paths.discard(rel)
            return
        except (FileNotFoundError, ValueError):
            entries = await remote.list_entries("workspace")
            prefix = f"{rel}/"
            nested = [e.path for e in entries if e.path.startswith(prefix)]
            if not nested and rel not in self._known_dirs and not self._local_dir_exists(remote, "workspace", rel):
                raise FileNotFoundError(path) from None
            for child in nested:
                await remote.delete_file(child)
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}
            self._recorded_output_paths = {p for p in self._recorded_output_paths if p != rel and not p.startswith(prefix)}

    async def move(
        self,
        src: str,
        dst: str,
        *,
        overwrite: bool = True,
        expected_base_version: int | None = None,
    ) -> None:
        src_root, src_rel = parse_sandbox_virtual_path(src)
        dst_root, dst_rel = parse_sandbox_virtual_path(dst)
        if src_root != "workspace" or dst_root != "workspace":
            raise WorkspaceReadOnlyError("仅允许在 /workspace 内移动文件")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止移动文件")
        if not src_rel or not dst_rel:
            raise ValueError("源路径或目标路径不能为根目录")

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.move(src_rel, dst_rel, overwrite=overwrite, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
        else:
            remote = await self._remote_storage()
            await remote.move_file(src_rel, dst_rel, overwrite=overwrite, expected_base_version=expected_base_version)
        self._recorded_output_paths.discard(src_rel)
        if dst_rel.startswith("output/"):
            self._recorded_output_paths.add(dst_rel)
        if "/" in dst_rel:
            parent = str(PurePosixPath(dst_rel).parent)
            if parent and parent != ".":
                self._known_dirs.add(parent)

    async def _run_command(
        self,
        command: WorkspaceCommand,
        *,
        cwd: str,
        shell: bool,
        env: Mapping[str, str] | None,
        timeout: float | None,
    ) -> CommandResult:
        if shell:
            if not isinstance(command, str):
                raise TypeError("shell=True requires a string command")
            cmdline = command
        else:
            if isinstance(command, (str, bytes)) or not isinstance(command, Sequence):
                raise TypeError("shell=False requires a sequence of arguments")
            if not command:
                raise ValueError("command argv cannot be empty")
            cmdline = shlex.join(str(part) for part in command)

        cwd_root, cwd_rel = parse_sandbox_virtual_path(cwd)
        if cwd_root != "workspace":
            raise WorkspaceReadOnlyError("命令工作目录必须位于 /workspace 内")
        safe_cwd = f"/workspace/{cwd_rel}" if cwd_rel else "/workspace"

        if timeout is not None and (timeout <= 0 or timeout != timeout):
            raise ValueError("timeout must be a positive finite number")
        run_timeout = getattr(self._run, "tool_timeout_seconds", None)
        sandbox_cap = max(1, int(self._settings.code_sandbox.timeout_seconds))
        max_timeout = min(max(1, int(run_timeout)), sandbox_cap) if isinstance(run_timeout, int) and run_timeout > 0 else sandbox_cap
        eff_timeout = min(max(1, int(timeout)), max_timeout) if timeout is not None else max_timeout
        handle = await self._acquire_handle()
        try:
            res = await handle.compute.execute(
                ComputeExecRequest(
                    language="bash",
                    source=cmdline,
                    cwd=safe_cwd,
                    timeout_seconds=eff_timeout,
                    env=dict(env) if env else None,
                )
            )
        except TimeoutError as exc:
            partial_stdout = str(getattr(exc, "stdout", "") or "")
            partial_stderr = str(getattr(exc, "stderr", "") or "")
            supports_bg = bool(
                getattr(
                    self._manager.backend,
                    "supports_background_commands",
                    self._manager.backend.backend_name != "bwrap",
                )
            )
            timeout_hint = (
                "如需运行更长任务，请改用 start_command 后台启动并用 check_command 查询进度。"
                if supports_bg
                else "当前沙箱后端不支持后台命令，请拆分任务、缩小处理规模或优化命令耗时后重试。"
            )
            raise WorkspaceTimeoutError(
                f"沙箱命令执行超时（{eff_timeout}s；当前单次上限 {max_timeout}s）。{timeout_hint}",
                stdout=partial_stdout,
                stderr=partial_stderr,
            ) from exc
        return CommandResult(exit_code=res.exit_code, stdout=res.stdout, stderr=res.stderr)

    async def run(
        self,
        command: WorkspaceCommand,
        *,
        shell: bool = False,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> CommandResult:
        return await self._run_command(command, cwd="/workspace", shell=shell, env=env, timeout=timeout)

    async def run_in_directory(
        self,
        command: WorkspaceCommand,
        *,
        cwd: str,
        shell: bool = False,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> CommandResult:
        return await self._run_command(command, cwd=cwd, shell=shell, env=env, timeout=timeout)


def wrap_run_workspace(
    backend: SandboxWorkspaceBackend,
    *,
    readonly: bool = False,
    skill_path_authority: Mapping[str, AuthorityLevel] | None = None,
) -> Workspace:
    """将 SandboxWorkspaceBackend 包装为 AuthorityWorkspace + 可选 ReadOnlyWorkspace。"""
    path_authority: dict[str, AuthorityLevel] = {
        "/input": "user",
        "/skills": "user",
        "/workspace": "none",
    }
    if skill_path_authority:
        path_authority.update(skill_path_authority)
    workspace: Workspace = AuthorityWorkspace(
        Workspace(backend),
        authority="operator",
        path_authority=path_authority,
    )
    if readonly:
        workspace = ReadOnlyWorkspace(workspace)
    return workspace


class SandboxWorkspaceCapability(AbstractCapability[Any]):
    """将物理隔离的会话沙箱工作区注入 Agent 运行上下文（get_workspace）。"""

    def __init__(self, workspace: Workspace, *, backend: SandboxWorkspaceBackend | None = None) -> None:
        self._workspace = workspace
        self._backend = backend

    @property
    def workspace(self) -> Workspace:
        return self._workspace

    @property
    def is_writable(self) -> bool:
        return not isinstance(self._workspace, ReadOnlyWorkspace)

    @property
    def was_acquired(self) -> bool:
        return self._backend.was_acquired if self._backend is not None else True

    @property
    def is_persistent(self) -> bool:
        return self._backend.is_persistent if self._backend is not None else True

    @property
    def local_workspace_dir(self) -> Path | None:
        return self._backend.local_workspace_dir if self._backend is not None else None

    @property
    def mount_plan(self) -> MountPlan | None:
        return self._backend.mount_plan if self._backend is not None else None

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return self._backend.recorded_output_paths if self._backend is not None else ()

    async def commit(self, *, expected_base_version: int | None = None) -> WorkspaceCommitResult | None:
        if self._backend is None:
            return None
        return await self._backend.commit(expected_base_version=expected_base_version)

    async def committed_version(self) -> int:
        if self._backend is None:
            return 0
        return await self._backend.committed_version()

    async def commit_isolated_outputs(
        self,
        sessions: async_sessionmaker[AsyncSession] | None = None,
        *,
        declared_output_paths: Sequence[str] = (),
        allowed_published_paths: Sequence[str] = (),
        conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
        expected_parent_base_version: int | None = None,
        expected_checkpoint_id: str | None = None,
        expected_lease_epoch: int | None = None,
    ) -> IsolatedWorkspaceCommitResult | None:
        if self._backend is None:
            return None
        return await self._backend.commit_isolated_outputs(
            sessions,
            declared_output_paths=declared_output_paths,
            allowed_published_paths=allowed_published_paths,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            expected_checkpoint_id=expected_checkpoint_id,
            expected_lease_epoch=expected_lease_epoch,
        )

    @asynccontextmanager
    async def open_readable_file(
        self,
        path: str,
        *,
        max_bytes: int | None = None,
    ) -> AsyncGenerator[Path, None]:
        if self._backend is not None:
            async with self._backend.open_readable_file(path, max_bytes=max_bytes) as local_path:
                yield local_path
            return
        data = await self._workspace.read_bytes(path)
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{path}")
        tmp_path = await asyncio.to_thread(_create_temp_read_file, PurePosixPath(path).suffix)
        try:
            await asyncio.to_thread(tmp_path.write_bytes, data)
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> Workspace:
        del ctx, ref
        return self._workspace
