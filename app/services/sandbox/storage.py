# -*- coding: utf-8 -*-
"""受控本地 POSIX 工作区存储平面（O_NOFOLLOW 防逃逸 + 流式 Tar 快照）。"""

from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
import errno
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
from typing import Literal, Protocol, runtime_checkable
from uuid import uuid4
from pydantic_ai.workspaces import FileEntry
import app.services.sandbox.mounts as _sm

StorageRoot = Literal["workspace", "input", "skills"]
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_DIR_F, _READ_F, _WR_EXCL = os.O_RDONLY | os.O_DIRECTORY | _NOFOLLOW, os.O_RDONLY | _NOFOLLOW, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW


@runtime_checkable
class WorkspaceStorage(Protocol):
    @property
    def workspace_dir(self) -> Path | None: ...
    async def list_entries(self, root: StorageRoot = "workspace") -> list[_sm.SandboxFileEntry]: ...
    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None: ...
    async def read_bytes(self, rel_path: str, *, root: StorageRoot = "workspace", max_bytes: int | None = None) -> bytes: ...
    async def copy_file_to_local(self, rel_path: str, dest: Path, *, root: StorageRoot = "workspace", max_bytes: int | None = None) -> int: ...
    async def write_bytes(self, rel_path: str, data: bytes, *, append: bool = False) -> int: ...
    async def make_dir(self, rel_path: str) -> None: ...
    async def delete_file(self, rel_path: str) -> None: ...
    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int: ...
    async def write_input_file(self, filename: str, data: bytes) -> int: ...
    async def delete_input_file(self, filename: str) -> None: ...
    async def write_skill_file(self, rel_path: str, data: bytes) -> int: ...
    async def delete_skill_file(self, rel_path: str) -> None: ...
    async def export_snapshot_tar_to_file(self, dest: Path) -> int: ...
    async def import_snapshot_tar_from_file(self, src: Path) -> None: ...


class WorkspacePathLockRegistry:
    def __init__(self) -> None:
        self._locks: dict[tuple[str, str], tuple[asyncio.Lock, int]] = {}

    @asynccontextmanager
    async def acquire(self, scope_key: str, rel_path: str) -> AsyncGenerator[None, None]:
        async with self.acquire_many(scope_key, (rel_path,)):
            yield

    @asynccontextmanager
    async def acquire_many(self, scope_key: str, rel_paths: Sequence[str]) -> AsyncGenerator[None, None]:
        keys = sorted({(scope_key, p.strip("/")) for p in rel_paths})
        pairs = []
        for k in keys:
            lk, refs = self._locks.get(k, (None, 0))
            self._locks[k] = (lk := lk or asyncio.Lock(), refs + 1)
            pairs.append((k, lk))
        entered: list[asyncio.Lock] = []
        try:
            for _, lk in pairs:
                await lk.acquire()
                entered.append(lk)
            yield
        finally:
            for lk in reversed(entered):
                lk.release()
            for k, _ in reversed(pairs):
                if (cur := self._locks.get(k)) is not None:
                    self._locks.pop(k, None) if cur[1] <= 1 else self._locks.__setitem__(k, (cur[0], cur[1] - 1))

    @property
    def active_lock_count(self) -> int:
        return len(self._locks)


def _ensure_ws_root(ws_dir: Path) -> Path:
    if ws_dir.is_symlink():
        raise ValueError("工作区根目录不允许为符号链接")
    ws_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    if not (out := ws_dir / "output").is_symlink():
        out.mkdir(mode=0o755, parents=True, exist_ok=True)
    return ws_dir.resolve()


@contextmanager
def _open_dir_fd(base_dir: Path, parts: Sequence[str], *, create: bool = False) -> Generator[int, None, None]:
    if base_dir.is_symlink():
        raise ValueError("根目录不允许为符号链接")
    try:
        cur = os.open(os.fspath(base_dir), _DIR_F)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ValueError("不允许访问或操作符号链接路径") from None
        raise
    try:
        for part in parts:
            if create:
                with suppress(FileExistsError):
                    os.mkdir(part, 0o755, dir_fd=cur)
            try:
                nxt = os.open(part, _DIR_F, dir_fd=cur)
            except OSError as exc:
                if exc.errno == errno.ELOOP or (exc.errno == errno.ENOTDIR and stat.S_ISLNK(os.lstat(part, dir_fd=cur).st_mode)):
                    raise ValueError(f"不允许访问或操作符号链接路径：{part}") from None
                if exc.errno == errno.ENOTDIR:
                    raise NotADirectoryError(part) from None
                raise
            os.close(cur)
            cur = nxt
        yield cur
    finally:
        os.close(cur)


@contextmanager
def _open_parent(base_dir: Path, clean_rel: str, root_label: str) -> Generator[tuple[int, str, Path], None, None]:
    if not base_dir.exists():
        raise FileNotFoundError(f"/{root_label}/{clean_rel}")
    resolved_base, parts = base_dir.resolve(), clean_rel.split("/")
    try:
        with _open_dir_fd(resolved_base, parts[:-1]) as pfd:
            yield pfd, parts[-1], resolved_base
    except NotADirectoryError:
        raise FileNotFoundError(f"/{root_label}/{clean_rel}") from None


def _open_leaf_read_sync(base_dir: Path, clean_rel: str, *, root_label: str, max_bytes: int | None = None) -> tuple[int, Path]:
    with _open_parent(base_dir, clean_rel, root_label) as (pfd, leaf, resolved_base):
        try:
            fd = os.open(leaf, _READ_F, dir_fd=pfd)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError(f"不允许访问或操作符号链接路径：{clean_rel}") from None
            if exc.errno == errno.EISDIR:
                raise IsADirectoryError(f"/{root_label}/{clean_rel}") from None
            raise
    try:
        st = os.fstat(fd)
        if stat.S_ISDIR(st.st_mode):
            raise IsADirectoryError(f"/{root_label}/{clean_rel}")
        if not stat.S_ISREG(st.st_mode) or (max_bytes is not None and st.st_size > max_bytes):
            raise ValueError(f"目标非常规文件或超出上限：{clean_rel}")
        if not (resolved := (resolved_base / clean_rel).resolve()).is_relative_to(resolved_base):
            raise ValueError(f"路径超出 /{root_label} 允许边界：{clean_rel}")
        return fd, resolved
    except BaseException:
        os.close(fd)
        raise


def _stat_nofollow_sync(base_dir: Path, clean_rel: str, *, root_label: str) -> FileEntry:
    if base_dir.is_symlink():
        raise ValueError(f"{root_label}根目录不允许为符号链接")
    if not clean_rel:
        return FileEntry(name=root_label, path=f"/{root_label}", is_dir=True, size=None)
    with _open_parent(base_dir, clean_rel, root_label) as (pfd, leaf, _):
        st = os.lstat(leaf, dir_fd=pfd)
    if stat.S_ISLNK(st.st_mode) or not (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode)):
        raise ValueError(f"不允许访问非常规文件或符号链接路径：{clean_rel}")
    is_d = stat.S_ISDIR(st.st_mode)
    return FileEntry(name=PurePosixPath(clean_rel).name, path=f"/{root_label}/{clean_rel}", is_dir=is_d, size=None if is_d else int(st.st_size))


def _rm_dir_sync(parent_fd: int, dir_name: str) -> None:
    dfd = os.open(dir_name, _DIR_F, dir_fd=parent_fd)
    try:
        for e in list(os.scandir(dfd)):
            st = os.lstat(e.name, dir_fd=dfd)
            if stat.S_ISLNK(st.st_mode):
                raise ValueError(f"不允许删除符号链接路径：{e.name}")
            _rm_dir_sync(dfd, e.name) if stat.S_ISDIR(st.st_mode) else os.unlink(e.name, dir_fd=dfd)
    finally:
        os.close(dfd)
    os.rmdir(dir_name, dir_fd=parent_fd)


def _atomic_write_sync(ws_dir: Path, clean_rel: str, data: bytes, *, max_bytes: int, mode: int = 0o644) -> int:
    if len(data) > max_bytes:
        raise ValueError(f"工作区文件超过 {max_bytes} 字节限制")
    parts = clean_rel.split("/")
    with _open_dir_fd(_ensure_ws_root(ws_dir) if mode == 0o644 else ws_dir.resolve(), parts[:-1], create=True) as pfd:
        with suppress(FileNotFoundError):
            if not stat.S_ISREG(os.lstat(parts[-1], dir_fd=pfd).st_mode):
                raise ValueError(f"不允许写入非常规文件或符号链接路径：{clean_rel}")
            if mode == 0o444:
                with suppress(OSError):
                    os.chmod(parts[-1], 0o600, dir_fd=pfd)
        tmp, tfd = f".yp-tmp-{uuid4().hex}", -1
        try:
            tfd = os.open(tmp, _WR_EXCL, 0o600, dir_fd=pfd)
            with os.fdopen(tfd, "wb") as fp:
                tfd = -1
                fp.write(data)
                fp.flush()
                os.fchmod(fp.fileno(), mode)
                sz = int(os.fstat(fp.fileno()).st_size)
            os.replace(tmp, parts[-1], src_dir_fd=pfd, dst_dir_fd=pfd)
            return sz
        except BaseException:
            if tfd >= 0:
                os.close(tfd)
            with suppress(OSError):
                os.unlink(tmp, dir_fd=pfd)
            raise


def _delete_ro_sync(base_dir: Path, clean_rel: str, *, prune_parents: bool) -> None:
    base, target = base_dir.resolve(), base_dir.resolve() / clean_rel
    if target.exists() or target.is_symlink():
        with suppress(OSError):
            os.chmod(target, 0o600)
        target.unlink(missing_ok=True)
    parent = target.parent
    while prune_parents and parent != base and parent.is_relative_to(base):
        try:
            parent.rmdir()
            parent = parent.parent
        except OSError:
            break


class LocalPosixWorkspaceStorage:
    def __init__(
        self,
        *,
        scope_key: str,
        workspace_dir: Path,
        inputs_dir: Path | None = None,
        skills_dir: Path | None = None,
        skill_mounts: Mapping[str, Path] | Sequence[_sm.SandboxSkillMount] = (),
        workspace_readonly: bool = False,
        max_workspace_bytes: int = _sm.MAX_WORKSPACE_BYTES,
        max_workspace_files: int = _sm.MAX_WORKSPACE_FILES,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> None:
        self._scope_key, self.workspace_dir, self._inputs_dir, self._skills_dir = scope_key, workspace_dir, inputs_dir, skills_dir
        self._skill_mounts = (
            {k: v.resolve() for k, v in skill_mounts.items()} if isinstance(skill_mounts, Mapping) else {m.name: m.host_dir.resolve() for m in skill_mounts}
        )
        self._readonly, self._locks = workspace_readonly, lock_registry or WorkspacePathLockRegistry()
        self._max_workspace_bytes, self._max_workspace_files = max(1, int(max_workspace_bytes)), max(1, int(max_workspace_files))

    def _assert_writable(self) -> None:
        if self._readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")

    def _open_read(self, rel_path: str, root: StorageRoot, max_bytes: int | None) -> tuple[int, Path, str]:
        if root == "workspace":
            c = _sm.normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)
            return *_open_leaf_read_sync(self.workspace_dir, c, root_label="workspace", max_bytes=max_bytes), c
        if root == "input":
            if self._inputs_dir is None:
                raise FileNotFoundError(f"输入文件不存在：{rel_path}")
            return *_open_leaf_read_sync(self._inputs_dir, c := _sm.validate_input_filename(rel_path), root_label="input", max_bytes=max_bytes), c
        parts = (c := _sm.validate_skill_relpath(rel_path)).split("/", 1)
        if len(parts) == 2 and parts[0] in self._skill_mounts:
            return *open_local_skill_file_sync(self._skill_mounts[parts[0]], parts[0], parts[1], max_bytes=max_bytes), c
        if self._skills_dir is not None:
            return *_open_leaf_read_sync(self._skills_dir, c, root_label="skills", max_bytes=max_bytes), c
        raise FileNotFoundError(f"技能文件不存在：{rel_path}")

    async def list_entries(self, root: StorageRoot = "workspace") -> list[_sm.SandboxFileEntry]:
        def _go() -> list[_sm.SandboxFileEntry]:
            if root == "workspace":
                return [_sm.SandboxFileEntry(r, int(st.st_size), int(st.st_mtime_ns)) for r, _, st in _sm.walk_regular_files_sync(self.workspace_dir)]
            if root == "input":
                if not self._inputs_dir or not self._inputs_dir.is_dir() or self._inputs_dir.is_symlink():
                    return []
                return [
                    _sm.SandboxFileEntry(e.name, int(st.st_size), int(st.st_mtime_ns))
                    for e in sorted(self._inputs_dir.iterdir(), key=lambda p: p.name)
                    if not e.name.startswith(".") and not e.is_symlink() and e.exists() and stat.S_ISREG((st := e.lstat()).st_mode)
                ]
            by_p = {
                r: _sm.SandboxFileEntry(r, int(st.st_size), int(st.st_mtime_ns))
                for r, _, st in (_sm.walk_regular_files_sync(self._skills_dir, skip_hidden=True, skip_internal=False) if self._skills_dir else ())
            }
            for n, mdir in sorted(self._skill_mounts.items()):
                for r, _, st in _sm.walk_regular_files_sync(mdir, skip_hidden=True, skip_internal=False):
                    by_p[f"{n}/{r}"] = _sm.SandboxFileEntry(f"{n}/{r}", int(st.st_size), int(st.st_mtime_ns))
            return [by_p[k] for k in sorted(by_p)]

        return await asyncio.to_thread(_go)

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None:
        def _go() -> tuple[bool, int | None] | None:
            if root == "skills" and (parts := [p for p in rel_path.split("/") if p]) and parts[0] in self._skill_mounts:
                if (se := stat_local_skill_entry_sync(self._skill_mounts[parts[0]], parts[0], "/".join(parts[1:]))) is not None:
                    return (se.is_dir, se.size)
            base = self.workspace_dir if root == "workspace" else (self._skills_dir if root == "skills" else self._inputs_dir)
            if base is None:
                return None
            clean = _sm.normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True) if root == "workspace" else rel_path.strip("/")
            with suppress(FileNotFoundError):
                e = _stat_nofollow_sync(base, clean, root_label=root)
                return (e.is_dir, e.size)
            return None

        return await asyncio.to_thread(_go)

    async def read_bytes(self, rel_path: str, *, root: StorageRoot = "workspace", max_bytes: int | None = None) -> bytes:
        def _go() -> bytes:
            fd, _, clean = self._open_read(rel_path, root, max_bytes)
            with os.fdopen(fd, "rb") as fp:
                if max_bytes is not None and len(data := fp.read(max_bytes + 1)) > max_bytes:
                    raise ValueError(f"文件超过大小上限（{max_bytes} B）：{clean}")
                return data if max_bytes is not None else fp.read()

        return await asyncio.to_thread(_go)

    async def copy_file_to_local(self, rel_path: str, dest: Path, *, root: StorageRoot = "workspace", max_bytes: int | None = None) -> int:
        def _go() -> int:
            fd, resolved, _ = self._open_read(rel_path, root, max_bytes)
            os.close(fd)
            shutil.copyfile(resolved, dest)
            return int(dest.stat().st_size)

        return await asyncio.to_thread(_go)

    async def write_bytes(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        self._assert_writable()
        clean = _sm.normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)

        def _go() -> int:
            payload, ws_root = data, _ensure_ws_root(self.workspace_dir)
            if append:
                with suppress(FileNotFoundError), os.fdopen(_open_leaf_read_sync(ws_root, clean, root_label="workspace")[0], "rb") as fp:
                    payload = fp.read() + payload
            return _atomic_write_sync(ws_root, clean, payload, max_bytes=self._max_workspace_bytes)

        async with self._locks.acquire(self._scope_key, clean):
            return await asyncio.to_thread(_go)

    async def make_dir(self, rel_path: str) -> None:
        self._assert_writable()
        if not (clean := _sm.normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)):
            await asyncio.to_thread(_ensure_ws_root, self.workspace_dir)
            return

        def _mk() -> None:
            with _open_dir_fd(_ensure_ws_root(self.workspace_dir), clean.split("/"), create=True):
                pass

        async with self._locks.acquire(self._scope_key, clean):
            await asyncio.to_thread(_mk)

    async def delete_file(self, rel_path: str) -> None:
        self._assert_writable()
        clean = _sm.normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)

        def _go() -> None:
            with _open_parent(self.workspace_dir, clean, "workspace") as (pfd, leaf, _):
                st = os.lstat(leaf, dir_fd=pfd)
                if stat.S_ISDIR(st.st_mode):
                    _rm_dir_sync(pfd, leaf)
                elif stat.S_ISREG(st.st_mode):
                    os.unlink(leaf, dir_fd=pfd)
                else:
                    raise ValueError(f"不允许删除非常规文件或符号链接路径：{clean}")

        async with self._locks.acquire(self._scope_key, clean):
            await asyncio.to_thread(_go)

    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int:
        self._assert_writable()
        src, dst = _sm.normalize_workspace_relpath(src_rel_path, strip_prefix=True), _sm.normalize_workspace_relpath(dst_rel_path, strip_prefix=True)
        if src == dst:
            raise ValueError("源路径与目标路径不能相同")

        def _go() -> int:
            with _open_parent(self.workspace_dir, src, "workspace") as (sfd, sleaf, ws_root):
                if not stat.S_ISREG(os.lstat(sleaf, dir_fd=sfd).st_mode):
                    raise ValueError(f"源路径不是常规文件：{src}")
                dp = dst.split("/")
                with _open_dir_fd(ws_root, dp[:-1], create=True) as dfd:
                    with suppress(FileNotFoundError):
                        if not stat.S_ISREG(os.lstat(dp[-1], dir_fd=dfd).st_mode) or not overwrite:
                            raise ValueError(f"无法覆盖目标路径：{dst}")
                    os.replace(sleaf, dp[-1], src_dir_fd=sfd, dst_dir_fd=dfd)
                    os.chmod(dp[-1], 0o644, dir_fd=dfd)
                    return int(os.lstat(dp[-1], dir_fd=dfd).st_size)

        async with self._locks.acquire_many(self._scope_key, (src, dst)):
            return await asyncio.to_thread(_go)

    def _write_ro(self, base: Path | None, clean: str, data: bytes, label: str) -> int:
        if base is None:
            raise ValueError(f"当前本地存储适配器未配置 /{label} 目录")
        base.mkdir(mode=0o755, parents=True, exist_ok=True)
        return _atomic_write_sync(base, clean, data, max_bytes=max(_sm.MAX_WORKSPACE_BYTES, len(data)), mode=0o444)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        return await asyncio.to_thread(self._write_ro, self._inputs_dir, _sm.validate_input_filename(filename), data, "input")

    async def delete_input_file(self, filename: str) -> None:
        if self._inputs_dir is not None:
            await asyncio.to_thread(_delete_ro_sync, self._inputs_dir, _sm.validate_input_filename(filename), prune_parents=False)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        return await asyncio.to_thread(self._write_ro, self._skills_dir, _sm.validate_skill_relpath(rel_path), data, "skills")

    async def delete_skill_file(self, rel_path: str) -> None:
        if self._skills_dir is not None:
            await asyncio.to_thread(_delete_ro_sync, self._skills_dir, _sm.validate_skill_relpath(rel_path), prune_parents=True)

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        return (
            await asyncio.to_thread(
                _sm.export_dir_to_tar_gz_sync,
                self.workspace_dir,
                dest,
                max_files=self._max_workspace_files,
                max_bytes=self._max_workspace_bytes,
            )
        )[0]

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        def _go() -> None:
            ws_root = _ensure_ws_root(self.workspace_dir)
            for clean, _, data in _sm.iter_tar_gz_members_sync(src, max_files=self._max_workspace_files, max_bytes=self._max_workspace_bytes):
                _atomic_write_sync(ws_root, clean, data, max_bytes=self._max_workspace_bytes)

        await asyncio.to_thread(_go)


def stat_local_skill_entry_sync(mount_dir: Path, skill_name: str, sub_rel: str) -> FileEntry | None:
    if mount_dir.is_symlink() or not mount_dir.is_dir():
        return None
    if not sub_rel:
        return FileEntry(name=skill_name, path=f"/skills/{skill_name}", is_dir=True, size=None)
    clean = _sm.normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False)
    with suppress(FileNotFoundError):
        e = _stat_nofollow_sync(mount_dir, clean, root_label="skills")
        return FileEntry(name=e.name, path=f"/skills/{skill_name}/{clean}", is_dir=e.is_dir, size=e.size)
    return None


def list_local_skill_dir_sync(mount_dir: Path, skill_name: str, sub_rel: str) -> list[FileEntry]:
    clean, prefix = (_sm.normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False) if sub_rel else ""), f"/skills/{skill_name}"
    if not mount_dir.exists():
        raise FileNotFoundError(f"{prefix}/{clean}".rstrip("/"))
    with _open_dir_fd(mount_dir.resolve(), clean.split("/") if clean else []) as dfd:
        entries: list[FileEntry] = []
        for item in os.scandir(dfd):
            if item.name and not item.name.startswith(".") and item.name != ".pydantic-ai-harness":
                with suppress(FileNotFoundError):
                    st = os.lstat(item.name, dir_fd=dfd)
                    if stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode):
                        is_d, rel = stat.S_ISDIR(st.st_mode), (f"{clean}/{item.name}" if clean else item.name)
                        entries.append(FileEntry(name=item.name, path=f"{prefix}/{rel}", is_dir=is_d, size=None if is_d else int(st.st_size)))
        return sorted(entries, key=lambda e: e.name)


def open_local_skill_file_sync(mount_dir: Path, skill_name: str, sub_rel: str, *, max_bytes: int | None = None) -> tuple[int, Path]:
    return _open_leaf_read_sync(
        mount_dir, _sm.normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False), root_label=f"skills/{skill_name}", max_bytes=max_bytes
    )
