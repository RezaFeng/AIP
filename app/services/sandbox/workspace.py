# -*- coding: utf-8 -*-
"""基于 pydantic_ai.workspaces 的会话沙箱工作区适配器（支持物理隔离、只读隔离与内容权威分级）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
import errno
import os
import posixpath
from pathlib import Path, PurePosixPath
import shlex
import stat
import tempfile
import time
from typing import Any, Literal

from loguru import logger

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

from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.sandbox.contract import (
    MAX_WORKSPACE_TEXT_BYTES,
    SandboxFileEntry,
    SandboxInstance,
    normalize_input_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
)
from app.services.sandbox.sessions import ManagedSandboxHandle, SandboxSessionManager, resolve_sandbox_scope

_HANDLE_CACHE_TTL_SECONDS = 30.0

VirtualRoot = Literal["root", "workspace", "input", "skills"]
AuthorityLevel = Literal["operator", "user", "none"]
SkillAuthorityLoader = Callable[[AsyncSession, AgentRun], Awaitable[Mapping[str, AuthorityLevel]]]
_SKILL_AUTHORITY_LOADER: SkillAuthorityLoader | None = None


def register_skill_authority_loader(loader: SkillAuthorityLoader) -> None:
    global _SKILL_AUTHORITY_LOADER
    _SKILL_AUTHORITY_LOADER = loader


async def resolve_run_skill_path_authority(
    db: AsyncSession,
    run: AgentRun,
) -> dict[str, AuthorityLevel]:
    if _SKILL_AUTHORITY_LOADER is None:
        return {}
    return dict(await _SKILL_AUTHORITY_LOADER(db, run))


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


def _probe_local_workspace_file(
    ws_dir: Path,
    rel: str,
    *,
    path: str,
    max_bytes: int | None,
) -> Path | None:
    if ws_dir.is_symlink():
        raise ValueError("工作区根目录不允许为符号链接")
    ws_root = ws_dir.resolve()
    if not ws_root.is_dir():
        return None
    cur = ws_dir
    for part in rel.split("/"):
        cur = cur / part
        try:
            seg_st = os.lstat(cur)
        except (PermissionError, FileNotFoundError) as exc:
            logger.debug("本地工作区快路径不可用（{}），回退沙箱流式读取：{}", type(exc).__name__, rel)
            return None
        if stat.S_ISLNK(seg_st.st_mode):
            raise ValueError(f"不允许访问符号链接路径：{rel}")
    resolved = cur.resolve()
    if not resolved.is_relative_to(ws_root):
        raise ValueError(f"路径超出工作区目录边界：{rel}")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(resolved, flags)
    except (PermissionError, FileNotFoundError) as exc:
        logger.debug("本地工作区快路径不可读（{}），回退沙箱流式读取：{}", type(exc).__name__, rel)
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError(f"不允许访问符号链接路径：{rel}") from None
        if exc.errno == errno.EISDIR:
            raise IsADirectoryError(path) from None
        raise
    try:
        st = os.fstat(fd)
        if stat.S_ISDIR(st.st_mode):
            raise IsADirectoryError(path)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"目标不是常规文件：{rel}")
        if max_bytes is not None and st.st_size > max_bytes:
            raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{rel}")
    finally:
        os.close(fd)
    return resolved


class SandboxWorkspaceBackend(
    WorkspaceBackend,
    SupportsFilesystem,
    SupportsCommands,
    SupportsMove,
    SupportsRealpath,
    SupportsRunInDirectory,
):
    """将 SandboxSessionManager（bwrap / OpenSandbox）适配为原生 pydantic_ai WorkspaceBackend。"""

    def __init__(
        self,
        *,
        manager: SandboxSessionManager,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings,
    ) -> None:
        self._manager = manager
        self._sessions = sessions
        self._run = run
        self._settings = settings
        self._scope = resolve_sandbox_scope(run)
        self._ref = WorkspaceRef(provider=manager.backend.backend_name, id=self._scope.scope_key)
        self._known_dirs: set[str] = {"output"}
        self._acquired = False
        self._cached_handle: ManagedSandboxHandle | None = None
        self._cached_at: float = 0.0
        self._cached_skill_revision: int = -1

    @property
    def ref(self) -> WorkspaceRef | None:
        return self._ref

    @property
    def was_acquired(self) -> bool:
        return self._acquired or self._manager.has_active_run(self._run.id)

    @property
    def local_workspace_dir(self) -> Path | None:
        if self._cached_handle is not None:
            ws_dir = getattr(self._cached_handle.instance, "workspace_dir", None)
            if isinstance(ws_dir, Path):
                return ws_dir
        resolver = getattr(self._manager.backend, "resolve_workspace_host_dir", None)
        if callable(resolver):
            ws_dir = resolver(self._scope.scope_key)
            if isinstance(ws_dir, Path):
                return ws_dir
        return None

    async def working_dir(self) -> str:
        return "/workspace"

    def _invalidate_handle_cache(self) -> None:
        self._cached_handle = None
        self._cached_at = 0.0

    async def _instance(self) -> SandboxInstance:
        now_mono = time.monotonic()
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if (
            self._cached_handle is not None
            and self._manager.has_active_run(self._run.id)
            and (now_mono - self._cached_at) < _HANDLE_CACHE_TTL_SECONDS
            and skill_rev == self._cached_skill_revision
        ):
            return self._cached_handle.instance
        handle = await self._manager.acquire_for_run(self._sessions, self._run, self._settings)
        self._acquired = True
        self._cached_handle = handle
        self._cached_at = time.monotonic()
        self._cached_skill_revision = self._manager.run_skill_revision(self._run.id)
        return handle.instance

    async def _entries_for(self, instance: SandboxInstance, root: VirtualRoot) -> list[SandboxFileEntry]:
        if root == "workspace":
            return await instance.list_files()
        if root == "input":
            return await instance.list_input_files()
        if root == "skills":
            return await instance.list_skill_files()
        return []

    def _local_dir_exists(self, instance: SandboxInstance, root: VirtualRoot, rel: str) -> bool:
        attr = "workspace_dir" if root == "workspace" else "inputs_dir" if root == "input" else "skills_dir"
        base = getattr(instance, attr, None)
        if not isinstance(base, Path):
            return False
        candidate = base / rel if rel else base
        return candidate.is_dir() and not candidate.is_symlink()

    async def realpath(self, path: str) -> str:
        raw = (path or "/workspace").strip()
        if not raw.startswith("/"):
            raw = f"/workspace/{raw}"
        return posixpath.normpath(raw)

    async def _stat_via_instance(self, instance: SandboxInstance, root: VirtualRoot, rel: str) -> tuple[bool, int | None] | None:
        stat_fn = getattr(instance, "stat_entry", None)
        if callable(stat_fn):
            try:
                return await stat_fn(root, rel)
            except Exception:
                self._invalidate_handle_cache()
                raise
        return None

    async def exists(self, path: str) -> bool:
        try:
            root, rel = parse_sandbox_virtual_path(path)
        except (PermissionError, ValueError):
            return False
        if root == "root" or not rel:
            return True
        if root == "workspace" and rel in self._known_dirs:
            return True
        instance = await self._instance()
        if callable(getattr(instance, "stat_entry", None)):
            if await self._stat_via_instance(instance, root, rel) is not None:
                return True
            return self._local_dir_exists(instance, root, rel)
        entries = await self._entries_for(instance, root)
        prefix = f"{rel}/"
        if any(e.path == rel or e.path.startswith(prefix) for e in entries):
            return True
        return self._local_dir_exists(instance, root, rel)

    async def stat(self, path: str) -> FileEntry:
        try:
            root, rel = parse_sandbox_virtual_path(path)
        except ValueError as exc:
            raise FileNotFoundError(str(exc)) from None
        if root == "root":
            return FileEntry(name="/", path="/", is_dir=True, size=None)
        if not rel:
            return FileEntry(name=root, path=f"/{root}", is_dir=True, size=None)
        instance = await self._instance()
        if callable(getattr(instance, "stat_entry", None)):
            direct = await self._stat_via_instance(instance, root, rel)
            if direct is not None:
                is_dir, size = direct
                return FileEntry(
                    name=PurePosixPath(rel).name,
                    path=f"/{root}/{rel}",
                    is_dir=is_dir,
                    size=None if is_dir else size,
                )
            if (root == "workspace" and rel in self._known_dirs) or self._local_dir_exists(instance, root, rel):
                return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
            raise FileNotFoundError(path)
        entries = await self._entries_for(instance, root)
        for entry in entries:
            if entry.path == rel:
                return FileEntry(
                    name=PurePosixPath(rel).name,
                    path=f"/{root}/{rel}",
                    is_dir=False,
                    size=entry.byte_size,
                )
        prefix = f"{rel}/"
        if (root == "workspace" and rel in self._known_dirs) or any(e.path.startswith(prefix) for e in entries) or self._local_dir_exists(instance, root, rel):
            return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
        raise FileNotFoundError(path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root":
            return [FileEntry(name=r, path=p, is_dir=True, size=None) for p, r in _ROOT_PREFIXES]
        instance = await self._instance()
        entries = await self._entries_for(instance, root)
        prefix = f"{rel}/" if rel else ""
        if rel:
            if any(e.path == rel for e in entries):
                raise NotADirectoryError(path)
            has_children = (
                any(e.path.startswith(prefix) for e in entries)
                or (root == "workspace" and rel in self._known_dirs)
                or self._local_dir_exists(instance, root, rel)
            )
            if not has_children:
                raise FileNotFoundError(path)

        children: dict[str, FileEntry] = {}
        for entry in entries:
            if prefix and not entry.path.startswith(prefix):
                continue
            remainder = entry.path[len(prefix) :]
            if not remainder:
                continue
            if "/" in remainder:
                dir_name = remainder.split("/", 1)[0]
                dir_rel = f"{rel}/{dir_name}" if rel else dir_name
                children.setdefault(dir_name, FileEntry(name=dir_name, path=f"/{root}/{dir_rel}", is_dir=True, size=None))
            else:
                children[remainder] = FileEntry(name=remainder, path=f"/{root}/{entry.path}", is_dir=False, size=entry.byte_size)

        if root == "workspace":
            for known in self._known_dirs:
                if prefix and not known.startswith(prefix):
                    continue
                rem = known[len(prefix) :]
                if rem:
                    top = rem.split("/", 1)[0]
                    dir_rel = f"{rel}/{top}" if rel else top
                    children.setdefault(top, FileEntry(name=top, path=f"/workspace/{dir_rel}", is_dir=True, size=None))

        return [children[name] for name in sorted(children)]

    async def read_bytes(self, path: str) -> bytes:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)
        instance = await self._instance()
        if root == "input":
            return await instance.read_input_file(rel)
        if root == "skills":
            return await instance.read_skill_file(rel)
        return await instance.read_file(rel)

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
            ws_dir = self.local_workspace_dir
            if ws_dir is not None:
                local_path = await asyncio.to_thread(
                    _probe_local_workspace_file,
                    ws_dir,
                    rel,
                    path=path,
                    max_bytes=max_bytes,
                )
                if local_path is not None:
                    yield local_path
                    return
        instance = await self._instance()
        tmp_path = await asyncio.to_thread(_create_temp_read_file, Path(rel).suffix)
        try:
            copy_fn = getattr(instance, "copy_file_to_local", None)
            if root == "workspace" and callable(copy_fn):
                await copy_fn(rel, tmp_path, max_bytes=max_bytes)
            else:
                if root == "input":
                    data = await instance.read_input_file(rel)
                elif root == "skills":
                    data = await instance.read_skill_file(rel)
                else:
                    data = await instance.read_file(rel)
                if max_bytes is not None and len(data) > max_bytes:
                    raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{rel}")
                await asyncio.to_thread(tmp_path.write_bytes, data)
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    async def write_bytes(self, path: str, data: bytes) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，请将文件写入 /workspace")
        if not rel:
            raise IsADirectoryError(path)
        if len(data) > MAX_WORKSPACE_TEXT_BYTES * 8:
            raise ValueError(f"写入文件超出容量上限：{path}")
        instance = await self._instance()
        await instance.write_file(rel, data, append=False)
        if "/" in rel:
            parent = str(PurePosixPath(rel).parent)
            if parent and parent != ".":
                self._known_dirs.add(parent)

    async def make_dir(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止创建目录")
        if not rel:
            return
        parts = rel.split("/")
        for idx in range(1, len(parts) + 1):
            self._known_dirs.add("/".join(parts[:idx]))
        instance = await self._instance()
        ws_dir = getattr(instance, "workspace_dir", None)
        if isinstance(ws_dir, Path) and self._manager.backend.backend_name == "bwrap":
            await asyncio.to_thread((ws_dir / rel).mkdir, mode=0o755, parents=True, exist_ok=True)
        else:
            await instance.exec_bash(f"mkdir -p -- {shlex.quote(f'/workspace/{rel}')}", cwd="/workspace", timeout_seconds=10)

    async def remove(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止删除")
        if not rel:
            raise ValueError("不允许删除工作区根目录")
        instance = await self._instance()
        try:
            await instance.delete_file(rel)
            return
        except (FileNotFoundError, ValueError):
            entries = await instance.list_files()
            prefix = f"{rel}/"
            nested = [e.path for e in entries if e.path.startswith(prefix)]
            if not nested and rel not in self._known_dirs and not self._local_dir_exists(instance, "workspace", rel):
                raise FileNotFoundError(path) from None
            for child in nested:
                await instance.delete_file(child)
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}

    async def move(self, src: str, dst: str) -> None:
        src_root, src_rel = parse_sandbox_virtual_path(src)
        dst_root, dst_rel = parse_sandbox_virtual_path(dst)
        if src_root != "workspace" or dst_root != "workspace":
            raise WorkspaceReadOnlyError("仅允许在 /workspace 内移动文件")
        if not src_rel or not dst_rel:
            raise ValueError("源路径或目标路径不能为根目录")
        instance = await self._instance()
        await instance.move_file(src_rel, dst_rel, overwrite=True)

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
        instance = await self._instance()
        try:
            res = await instance.exec_bash(
                cmdline,
                cwd=safe_cwd,
                timeout_seconds=eff_timeout,
                env=dict(env) if env else None,
            )
        except TimeoutError as exc:
            partial_stdout = str(getattr(exc, "stdout", "") or "")
            partial_stderr = str(getattr(exc, "stderr", "") or "")
            raise WorkspaceTimeoutError(
                f"沙箱命令执行超时（{eff_timeout}s；当前单次上限 {max_timeout}s）。"
                "如需运行更长任务，请改用 start_command 后台启动并用 check_command 查询进度。",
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
    def local_workspace_dir(self) -> Path | None:
        return self._backend.local_workspace_dir if self._backend is not None else None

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
