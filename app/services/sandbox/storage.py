# -*- coding: utf-8 -*-
"""受控本地 POSIX 工作区存储平面（单层统一适配器、O_NOFOLLOW 防逃逸、Fork-from-Parent 与原子交付合并）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import tarfile
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import uuid4

from pydantic_ai.workspaces import FileEntry

from app.services.sandbox.mounts import (
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    SandboxFileEntry,
    SandboxSkillMount,
    WorkspaceCommitResult,
    WorkspaceVersionConflictError,
    build_safe_tar_gz,
    current_sandbox_node_id,
    extract_safe_tar_gz,
    normalize_skill_relpath,
    normalize_workspace_relpath,
    validate_input_filename,
    validate_sandbox_relpath,
    validate_skill_relpath,
)

StorageRoot = Literal["workspace", "input", "skills"]


@runtime_checkable
class WorkspaceStorage(Protocol):
    """统一工作区存储契约（解耦于纯计算实例 ComputeInstance）。"""

    workspace_dir: Path | None

    async def list_entries(self, root: StorageRoot = "workspace") -> list[SandboxFileEntry]: ...

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None: ...

    async def read_bytes(self, rel_path: str, *, root: StorageRoot = "workspace", max_bytes: int | None = None) -> bytes: ...

    async def copy_file_to_local(
        self,
        rel_path: str,
        dest: Path,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> int: ...

    async def write_bytes(
        self,
        rel_path: str,
        data: bytes,
        *,
        append: bool = False,
        expected_base_version: int | None = None,
    ) -> int: ...

    async def make_dir(self, rel_path: str) -> None: ...

    async def delete_file(self, rel_path: str, *, expected_base_version: int | None = None) -> None: ...

    async def move_file(
        self,
        src_rel_path: str,
        dst_rel_path: str,
        *,
        overwrite: bool = False,
        expected_base_version: int | None = None,
    ) -> int: ...

    async def write_input_file(self, filename: str, data: bytes) -> int: ...

    async def delete_input_file(self, filename: str) -> None: ...

    async def write_skill_file(self, rel_path: str, data: bytes) -> int: ...

    async def delete_skill_file(self, rel_path: str) -> None: ...

    async def export_snapshot_tar_to_file(self, dest: Path) -> int: ...

    async def import_snapshot_tar_from_file(self, src: Path) -> None: ...

    async def export_snapshot_tar(self) -> bytes: ...

    async def import_snapshot_tar(self, archive: bytes) -> None: ...


_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0)
_READ_FLAGS = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
_WRITE_EXCL_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
_COPY_CHUNK_BYTES = 65536

WORKSPACE_META_FILENAME = ".yp-workspace-meta.json"
WORKSPACE_LOCK_FILENAME = ".yp-workspace.lock"
MERGE_STALE_SECONDS = 120


class WorkspacePathLockRegistry:
    """进程内按 (scope_key, normalized_rel_path) 引用计数的异步写锁注册表。"""

    def __init__(self) -> None:
        self._locks: dict[tuple[str, str], tuple[asyncio.Lock, int]] = {}

    def _checkout(self, key: tuple[str, str]) -> asyncio.Lock:
        lock, refs = self._locks.get(key, (None, 0))
        if lock is None:
            lock = asyncio.Lock()
        self._locks[key] = (lock, refs + 1)
        return lock

    def _release_ref(self, key: tuple[str, str]) -> None:
        cur = self._locks.get(key)
        if cur is None:
            return
        cur_lock, cur_refs = cur
        if cur_refs <= 1:
            self._locks.pop(key, None)
        else:
            self._locks[key] = (cur_lock, cur_refs - 1)

    @asynccontextmanager
    async def acquire(self, scope_key: str, rel_path: str) -> AsyncGenerator[None, None]:
        key = (scope_key, rel_path.strip("/"))
        lock = self._checkout(key)
        try:
            async with lock:
                yield
        finally:
            self._release_ref(key)

    @asynccontextmanager
    async def acquire_many(self, scope_key: str, rel_paths: Sequence[str]) -> AsyncGenerator[None, None]:
        unique_keys = sorted({(scope_key, p.strip("/")) for p in rel_paths})
        pairs = [(key, self._checkout(key)) for key in unique_keys]
        entered: list[asyncio.Lock] = []
        try:
            for _, lock in pairs:
                await lock.acquire()
                entered.append(lock)
            yield
        finally:
            for lock in reversed(entered):
                lock.release()
            for key, _ in reversed(pairs):
                self._release_ref(key)

    @property
    def active_lock_count(self) -> int:
        return len(self._locks)


def _ensure_workspace_root_sync(workspace_dir: Path) -> Path:
    if workspace_dir.is_symlink():
        raise ValueError("工作区根目录不允许为符号链接")
    workspace_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    output_dir = workspace_dir / "output"
    if not output_dir.is_symlink():
        output_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    return workspace_dir.resolve()


@contextmanager
def _workspace_exclusive_flock(ws_root: Path):
    """跨进程排他文件锁，保护工作区基础版本检查、原子提交与多进程并发写。"""
    lock_path = ws_root / WORKSPACE_LOCK_FILENAME
    if lock_path.is_symlink():
        raise ValueError("工作区锁文件不允许为符号链接")
    fd = os.open(os.fspath(lock_path), os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _fsync_dir_sync(dir_fd: int) -> None:
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise


def _write_json_atomic_fsync_sync(ws_root: Path, filename: str, payload: Mapping[str, Any]) -> None:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    root_fd = os.open(os.fspath(ws_root), _DIR_FLAGS)
    try:
        tmp_name = f".yp-tmp-{uuid4().hex}"
        tmp_fd = os.open(tmp_name, _WRITE_EXCL_FLAGS, 0o644, dir_fd=root_fd)
        try:
            with os.fdopen(tmp_fd, "wb") as stream:
                tmp_fd = -1
                stream.write(encoded)
                stream.flush()
                os.fchmod(stream.fileno(), 0o644)
                os.fsync(stream.fileno())
            os.replace(tmp_name, filename, src_dir_fd=root_fd, dst_dir_fd=root_fd)
            _fsync_dir_sync(root_fd)
        except BaseException:
            if tmp_fd >= 0:
                os.close(tmp_fd)
            with suppress(OSError):
                os.unlink(tmp_name, dir_fd=root_fd)
            raise
    finally:
        os.close(root_fd)


def read_workspace_meta_sync(workspace_dir: Path) -> dict[str, Any]:
    """读取工作区版本元数据（不存在时返回 version=0 默认结构）。"""
    empty: dict[str, Any] = {
        "version": 0,
        "node_id": None,
        "manifest_sha256": "",
        "output_paths": [],
    }
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return empty
    meta_path = workspace_dir.resolve() / WORKSPACE_META_FILENAME
    if not meta_path.is_file() or meta_path.is_symlink():
        return empty
    try:
        raw = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return empty
    if not isinstance(raw, dict):
        return empty
    raw_outputs = raw.get("output_paths")
    outputs = [str(p) for p in raw_outputs if isinstance(p, str)] if isinstance(raw_outputs, list) else []
    return {
        "version": max(0, int(raw.get("version") or 0)),
        "node_id": str(raw["node_id"]) if raw.get("node_id") else None,
        "manifest_sha256": str(raw.get("manifest_sha256") or ""),
        "output_paths": sorted(set(outputs)),
    }


def _write_workspace_meta_sync(ws_root: Path, meta: Mapping[str, Any]) -> None:
    _write_json_atomic_fsync_sync(ws_root, WORKSPACE_META_FILENAME, meta)


def _walk_regular_files_sync(
    root: Path,
    *,
    skip_hidden: bool = False,
    skip_internal: bool = True,
) -> list[tuple[str, Path, os.stat_result]]:
    if root.is_symlink() or not root.is_dir():
        return []
    base = root.resolve()
    items: list[tuple[str, Path, os.stat_result]] = []
    for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
        kept_dirs: list[str] = []
        for d in sorted(dirnames):
            if skip_hidden and d.startswith("."):
                continue
            if skip_internal and (d.startswith(".yp-") or d == ".pydantic-ai-harness"):
                continue
            if os.path.islink(os.path.join(dirpath, d)):
                continue
            kept_dirs.append(d)
        dirnames[:] = kept_dirs
        for fname in sorted(filenames):
            if skip_hidden and fname.startswith("."):
                continue
            if skip_internal and fname.startswith(".yp-"):
                continue
            full = Path(dirpath) / fname
            if full.is_symlink():
                continue
            try:
                st = full.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISREG(st.st_mode):
                items.append((full.relative_to(base).as_posix(), full, st))
    return items


def _compute_manifest_from_file_map(files: Mapping[str, tuple[str, int]]) -> str:
    digest = hashlib.sha256()
    for rel, (file_sha, size) in sorted(files.items()):
        digest.update(f"{rel}:{size}:{file_sha}\n".encode("utf-8"))
    return digest.hexdigest()


def _stream_file_hash_and_size_sync(root: Path, clean_rel: str) -> tuple[str, int] | None:
    if root.is_symlink() or not root.is_dir():
        return None
    parts = clean_rel.split("/")
    try:
        parent_fd = _open_dir_nofollow(root, parts[:-1], create=False)
    except (FileNotFoundError, NotADirectoryError):
        return None
    try:
        try:
            fd = os.open(parts[-1], _READ_FLAGS, dir_fd=parent_fd)
        except FileNotFoundError:
            return None
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.EISDIR):
                return None
            raise
    finally:
        os.close(parent_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        digest = hashlib.sha256()
        total = 0
        with os.fdopen(fd, "rb") as stream:
            fd = -1
            while chunk := stream.read(_COPY_CHUNK_BYTES):
                total += len(chunk)
                digest.update(chunk)
        return digest.hexdigest(), total
    finally:
        if fd >= 0:
            os.close(fd)


def _scan_workspace_files_and_manifest_sync(
    workspace_dir: Path,
) -> tuple[dict[str, tuple[str, int]], str, tuple[str, ...]]:
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return {}, hashlib.sha256(b"").hexdigest(), ()
    ws_root = workspace_dir.resolve()
    files: dict[str, tuple[str, int]] = {}
    outputs: list[str] = []
    for rel, _, _ in _walk_regular_files_sync(ws_root):
        try:
            clean_rel = normalize_workspace_relpath(rel, allow_root=False, strip_prefix=False)
        except ValueError:
            continue
        loaded = _stream_file_hash_and_size_sync(ws_root, clean_rel)
        if loaded is None:
            continue
        files[clean_rel] = loaded
        if clean_rel.startswith("output/"):
            outputs.append(clean_rel)
    return files, _compute_manifest_from_file_map(files), tuple(sorted(set(outputs)))


def compute_workspace_manifest_sync(workspace_dir: Path) -> tuple[str, tuple[str, ...]]:
    """计算工作区全部常规文件的确定性内容清单 SHA-256 及 /workspace/output 路径列表。"""
    _, manifest_sha, output_paths = _scan_workspace_files_and_manifest_sync(workspace_dir)
    return manifest_sha, output_paths


def _assert_expected_base_version(meta: Mapping[str, Any], expected_base_version: int | None) -> int:
    actual = max(0, int(meta.get("version") or 0))
    if expected_base_version is not None and actual != expected_base_version:
        raise WorkspaceVersionConflictError(
            f"工作区基础版本冲突：期望版本 v{expected_base_version}，当前已提交版本为 v{actual}",
            expected_version=expected_base_version,
            actual_version=actual,
        )
    return actual


def _bump_workspace_meta_after_mutation(
    ws_root: Path,
    meta: Mapping[str, Any],
    *,
    added_output: str | None = None,
    removed_output: str | None = None,
    removed_prefix: str | None = None,
    node_id: str | None = None,
) -> int:
    next_version = max(0, int(meta.get("version") or 0)) + 1
    outputs: set[str] = {str(p) for p in (meta.get("output_paths") or ()) if isinstance(p, str)}
    if removed_output:
        outputs.discard(removed_output)
    if removed_prefix:
        prefix = f"{removed_prefix}/"
        outputs = {p for p in outputs if p != removed_prefix and not p.startswith(prefix)}
    if added_output and added_output.startswith("output/"):
        outputs.add(added_output)
    _write_workspace_meta_sync(
        ws_root,
        {
            "version": next_version,
            "node_id": node_id or meta.get("node_id") or current_sandbox_node_id(),
            "manifest_sha256": "",
            "output_paths": sorted(outputs),
        },
    )
    return next_version


def _open_dir_nofollow(base_dir: Path, dir_parts: Sequence[str], *, create: bool = False) -> int:
    if base_dir.is_symlink():
        raise ValueError("工作区根目录不允许为符号链接")
    try:
        cur_fd = os.open(os.fspath(base_dir), _DIR_FLAGS)
    except FileNotFoundError:
        raise
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ValueError("不允许访问或操作符号链接路径") from None
        raise
    try:
        for part in dir_parts:
            if create:
                try:
                    os.mkdir(part, 0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
            try:
                next_fd = os.open(part, _DIR_FLAGS, dir_fd=cur_fd)
            except FileNotFoundError:
                raise
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise ValueError(f"不允许访问或操作符号链接路径：{part}") from None
                if exc.errno == errno.ENOTDIR:
                    try:
                        seg_st = os.lstat(part, dir_fd=cur_fd)
                    except FileNotFoundError:
                        raise FileNotFoundError(part) from None
                    if stat.S_ISLNK(seg_st.st_mode):
                        raise ValueError(f"不允许访问或操作符号链接路径：{part}") from None
                    raise NotADirectoryError(part) from None
                raise
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _open_leaf_read_nofollow_sync(
    base_dir: Path,
    clean_rel: str,
    *,
    root_label: str,
    max_bytes: int | None = None,
) -> tuple[int, Path, os.stat_result]:
    if base_dir.is_symlink():
        raise ValueError(f"{root_label}根目录不允许为符号链接")
    if not base_dir.exists():
        raise FileNotFoundError(f"/{root_label}/{clean_rel}")
    resolved_base = base_dir.resolve()
    parts = clean_rel.split("/")
    try:
        parent_fd = _open_dir_nofollow(resolved_base, parts[:-1], create=False)
    except NotADirectoryError:
        raise FileNotFoundError(f"/{root_label}/{clean_rel}") from None
    try:
        try:
            leaf_fd = os.open(parts[-1], _READ_FLAGS, dir_fd=parent_fd)
        except FileNotFoundError:
            raise FileNotFoundError(f"/{root_label}/{clean_rel}") from None
        except PermissionError:
            raise
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError(f"不允许访问或操作符号链接路径：{clean_rel}") from None
            if exc.errno == errno.EISDIR:
                raise IsADirectoryError(f"/{root_label}/{clean_rel}") from None
            raise
    finally:
        os.close(parent_fd)
    try:
        st = os.fstat(leaf_fd)
        if stat.S_ISDIR(st.st_mode):
            raise IsADirectoryError(f"/{root_label}/{clean_rel}")
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"目标不是常规文件：{clean_rel}")
        if max_bytes is not None and st.st_size > max_bytes:
            raise ValueError(f"文件超过大小上限（{max_bytes} B）：{clean_rel}")
        resolved = (resolved_base / clean_rel).resolve()
        if not resolved.is_relative_to(resolved_base):
            raise ValueError(f"路径超出 /{root_label} 允许边界：{clean_rel}")
        return leaf_fd, resolved, st
    except BaseException:
        os.close(leaf_fd)
        raise


def _stat_nofollow_sync(base_dir: Path, clean_rel: str, *, root_label: str) -> FileEntry:
    if base_dir.is_symlink():
        raise ValueError(f"{root_label}根目录不允许为符号链接")
    if not clean_rel:
        return FileEntry(name=root_label, path=f"/{root_label}", is_dir=True, size=None)
    if not base_dir.exists():
        raise FileNotFoundError(f"/{root_label}/{clean_rel}")
    resolved_base = base_dir.resolve()
    parts = clean_rel.split("/")
    try:
        parent_fd = _open_dir_nofollow(resolved_base, parts[:-1], create=False)
    except (FileNotFoundError, NotADirectoryError):
        raise FileNotFoundError(f"/{root_label}/{clean_rel}") from None
    try:
        try:
            st = os.lstat(parts[-1], dir_fd=parent_fd)
        except FileNotFoundError:
            raise FileNotFoundError(f"/{root_label}/{clean_rel}") from None
        if stat.S_ISLNK(st.st_mode):
            raise ValueError(f"不允许访问或操作符号链接路径：{clean_rel}")
        resolved = (resolved_base / clean_rel).resolve()
        if not resolved.is_relative_to(resolved_base):
            raise ValueError(f"路径超出 /{root_label} 允许边界：{clean_rel}")
        if stat.S_ISDIR(st.st_mode):
            return FileEntry(name=PurePosixPath(clean_rel).name, path=f"/{root_label}/{clean_rel}", is_dir=True, size=None)
        if stat.S_ISREG(st.st_mode):
            return FileEntry(
                name=PurePosixPath(clean_rel).name,
                path=f"/{root_label}/{clean_rel}",
                is_dir=False,
                size=int(st.st_size),
            )
        raise ValueError(f"目标不是常规文件或目录：{clean_rel}")
    finally:
        os.close(parent_fd)


def _list_dir_nofollow_sync(
    base_dir: Path,
    clean_rel: str,
    *,
    root_label: str,
    display_prefix: str | None = None,
    skip_hidden: bool = False,
    allow_missing_root: bool = False,
) -> list[FileEntry]:
    prefix = display_prefix if display_prefix is not None else f"/{root_label}"
    if base_dir.is_symlink():
        raise ValueError(f"{root_label}根目录不允许为符号链接")
    if not base_dir.exists():
        if allow_missing_root and not clean_rel:
            return []
        raise FileNotFoundError(f"{prefix}/{clean_rel}".rstrip("/"))
    resolved_base = base_dir.resolve()
    parts = clean_rel.split("/") if clean_rel else []
    try:
        dir_fd = _open_dir_nofollow(resolved_base, parts, create=False)
    except FileNotFoundError:
        if allow_missing_root and not clean_rel:
            return []
        raise FileNotFoundError(f"{prefix}/{clean_rel}".rstrip("/")) from None
    try:
        entries: list[FileEntry] = []
        with os.scandir(dir_fd) as scan:
            for item in scan:
                name = item.name
                if not name or name.startswith(".yp-") or name == ".pydantic-ai-harness":
                    continue
                if skip_hidden and name.startswith("."):
                    continue
                try:
                    st = os.lstat(name, dir_fd=dir_fd)
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(st.st_mode):
                    continue
                child_rel = f"{clean_rel}/{name}" if clean_rel else name
                if stat.S_ISDIR(st.st_mode):
                    entries.append(FileEntry(name=name, path=f"{prefix}/{child_rel}", is_dir=True, size=None))
                elif stat.S_ISREG(st.st_mode):
                    entries.append(FileEntry(name=name, path=f"{prefix}/{child_rel}", is_dir=False, size=int(st.st_size)))
        entries.sort(key=lambda e: e.name)
        return entries
    finally:
        os.close(dir_fd)


def _remove_dir_recursive_nofollow_sync(parent_fd: int, dir_name: str) -> None:
    dir_fd = os.open(dir_name, _DIR_FLAGS, dir_fd=parent_fd)
    try:
        with os.scandir(dir_fd) as entries:
            items = list(entries)
        for entry in items:
            st = os.lstat(entry.name, dir_fd=dir_fd)
            if stat.S_ISLNK(st.st_mode):
                raise ValueError(f"不允许删除符号链接路径：{entry.name}")
            if stat.S_ISDIR(st.st_mode):
                _remove_dir_recursive_nofollow_sync(dir_fd, entry.name)
            else:
                os.unlink(entry.name, dir_fd=dir_fd)
    finally:
        os.close(dir_fd)
    os.rmdir(dir_name, dir_fd=parent_fd)


def _atomic_write_in_dir_sync(
    workspace_dir: Path,
    clean_rel: str,
    data: bytes,
    *,
    max_workspace_bytes: int,
    max_workspace_files: int,
) -> int:
    if len(data) > max_workspace_bytes:
        raise ValueError(f"工作区文件超过 {max_workspace_bytes} 字节限制")
    ws_root = _ensure_workspace_root_sync(workspace_dir)
    parts = clean_rel.split("/")
    parent_fd = _open_dir_nofollow(ws_root, parts[:-1], create=True)
    try:
        exists = False
        existing_size = 0
        try:
            st = os.lstat(parts[-1], dir_fd=parent_fd)
            if stat.S_ISLNK(st.st_mode):
                raise ValueError(f"不允许访问或操作符号链接路径：{clean_rel}")
            if stat.S_ISDIR(st.st_mode):
                raise ValueError(f"目标路径已存在同名目录：{clean_rel}")
            if not stat.S_ISREG(st.st_mode):
                raise ValueError(f"目标不是常规文件：{clean_rel}")
            exists = True
            existing_size = int(st.st_size)
        except FileNotFoundError:
            pass

        existing_files = _walk_regular_files_sync(ws_root)
        file_count = len(existing_files)
        total_bytes = sum(int(st.st_size) for _, _, st in existing_files)
        adding = 0 if exists else 1
        if file_count + adding > max_workspace_files or total_bytes - existing_size + len(data) > max_workspace_bytes:
            raise ValueError("工作区文件数量或容量超过上限")

        tmp_name = f".yp-tmp-{uuid4().hex}"
        tmp_fd = os.open(tmp_name, _WRITE_EXCL_FLAGS, 0o644, dir_fd=parent_fd)
        try:
            with os.fdopen(tmp_fd, "wb") as stream:
                tmp_fd = -1
                stream.write(data)
                stream.flush()
                os.fchmod(stream.fileno(), 0o644)
                final_size = int(os.fstat(stream.fileno()).st_size)
            os.replace(tmp_name, parts[-1], src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            return final_size
        except BaseException:
            if tmp_fd >= 0:
                os.close(tmp_fd)
            with suppress(OSError):
                os.unlink(tmp_name, dir_fd=parent_fd)
            raise
    finally:
        os.close(parent_fd)


def _write_ro_file_sync(base_dir: Path, clean_rel: str, data: bytes, *, root_label: str) -> int:
    base_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    base = base_dir.resolve()
    current = base
    for part in clean_rel.split("/"):
        candidate = current / part
        if candidate.is_symlink():
            raise ValueError(f"不允许访问或写入符号链接 {root_label} 路径")
        current = candidate
    resolved = current.resolve()
    if not resolved.is_relative_to(base) or resolved == base:
        raise ValueError(f"目标路径超出 /{root_label} 允许边界")
    resolved.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    if resolved.exists():
        with suppress(OSError):
            os.chmod(resolved, 0o600)
        resolved.unlink(missing_ok=True)
    resolved.write_bytes(data)
    os.chmod(resolved, 0o444)
    return len(data)


def _delete_ro_file_sync(base_dir: Path, clean_rel: str, *, prune_empty_parents: bool) -> None:
    base = base_dir.resolve()
    target = base / clean_rel
    if target.exists() or target.is_symlink():
        with suppress(OSError):
            os.chmod(target, 0o600)
        target.unlink(missing_ok=True)
    if prune_empty_parents:
        parent = target.parent
        while parent != base and parent.is_relative_to(base):
            try:
                parent.rmdir()
            except OSError:
                break
            parent = parent.parent


class LocalPosixWorkspaceStorage:
    """统一本地 POSIX 工作区存储实现（同时满足 WorkspaceStorage 与直连读写/原子提交，消除双层适配器套娃）。"""

    def __init__(
        self,
        *,
        scope_key: str,
        workspace_dir: Path,
        inputs_dir: Path | None = None,
        skills_dir: Path | None = None,
        skill_mounts: Mapping[str, Path] | Sequence[SandboxSkillMount] = (),
        workspace_readonly: bool = False,
        max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
        max_workspace_files: int = MAX_WORKSPACE_FILES,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> None:
        self._scope_key = scope_key
        self._workspace_dir = workspace_dir
        self._inputs_dir = inputs_dir
        self._skills_dir = skills_dir
        self._skill_mounts: dict[str, Path] = (
            {k: v.resolve() for k, v in skill_mounts.items()}
            if isinstance(skill_mounts, Mapping)
            else {m.name: m.host_dir.resolve() for m in skill_mounts}
        )
        self._workspace_readonly = workspace_readonly
        self._max_workspace_bytes = max(1, int(max_workspace_bytes))
        self._max_workspace_files = max(1, int(max_workspace_files))
        self._lock_registry = lock_registry or WorkspacePathLockRegistry()

    @property
    def workspace_dir(self) -> Path:
        return self._workspace_dir

    def _assert_writable(self) -> None:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")

    async def exists(self, rel_path: str) -> bool:
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)
        if not clean:
            return True

        def _do() -> bool:
            try:
                _stat_nofollow_sync(self._workspace_dir, clean, root_label="workspace")
                return True
            except FileNotFoundError:
                return False

        return await asyncio.to_thread(_do)

    async def stat(self, rel_path: str) -> FileEntry:
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)
        return await asyncio.to_thread(_stat_nofollow_sync, self._workspace_dir, clean, root_label="workspace")

    async def list_dir(self, rel_path: str) -> list[FileEntry]:
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)
        return await asyncio.to_thread(
            _list_dir_nofollow_sync,
            self._workspace_dir,
            clean,
            root_label="workspace",
            allow_missing_root=True,
        )

    async def list_entries(self, root: StorageRoot = "workspace") -> list[SandboxFileEntry]:
        def _do() -> list[SandboxFileEntry]:
            if root == "workspace":
                return [
                    SandboxFileEntry(path=rel, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns))
                    for rel, _, st in _walk_regular_files_sync(self._workspace_dir)
                ]
            if root == "input":
                if self._inputs_dir is None or not self._inputs_dir.is_dir() or self._inputs_dir.is_symlink():
                    return []
                items: list[SandboxFileEntry] = []
                for entry in sorted(self._inputs_dir.iterdir(), key=lambda p: p.name):
                    if entry.name.startswith(".") or entry.is_symlink():
                        continue
                    with suppress(FileNotFoundError):
                        st = entry.lstat()
                        if stat.S_ISREG(st.st_mode):
                            items.append(SandboxFileEntry(path=entry.name, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns)))
                return items
            if root == "skills":
                by_path: dict[str, SandboxFileEntry] = {}
                if self._skills_dir is not None:
                    for rel, _, st in _walk_regular_files_sync(self._skills_dir, skip_hidden=True, skip_internal=False):
                        by_path[rel] = SandboxFileEntry(path=rel, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns))
                for skill_name, mount_base in sorted(self._skill_mounts.items()):
                    for rel, _, st in _walk_regular_files_sync(mount_base, skip_hidden=True, skip_internal=False):
                        key = f"{skill_name}/{rel}"
                        by_path[key] = SandboxFileEntry(path=key, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns))
                return [by_path[k] for k in sorted(by_path)]
            return []

        return await asyncio.to_thread(_do)

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None:
        if root == "workspace":
            try:
                entry = await self.stat(rel_path)
                return (entry.is_dir, entry.size)
            except (FileNotFoundError, ValueError):
                return None

        def _do() -> tuple[bool, int | None] | None:
            if root == "skills":
                parts = [p for p in rel_path.split("/") if p]
                if parts and parts[0] in self._skill_mounts:
                    skill_entry = stat_local_skill_entry_sync(self._skill_mounts[parts[0]], parts[0], "/".join(parts[1:]))
                    if skill_entry is not None:
                        return (skill_entry.is_dir, skill_entry.size)
                base = self._skills_dir
            else:
                base = self._inputs_dir
            if base is None:
                return None
            try:
                entry = _stat_nofollow_sync(base, rel_path.strip("/"), root_label=root)
                return (entry.is_dir, entry.size)
            except (FileNotFoundError, ValueError):
                return None

        return await asyncio.to_thread(_do)

    async def read_bytes(
        self,
        rel_path: str,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> bytes:
        def _do() -> bytes:
            if root == "workspace":
                clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)
                leaf_fd, _, _ = _open_leaf_read_nofollow_sync(
                    self._workspace_dir, clean, root_label="workspace", max_bytes=max_bytes
                )
            elif root == "input":
                clean = validate_input_filename(rel_path)
                if self._inputs_dir is None:
                    raise FileNotFoundError(f"输入文件不存在：{clean}")
                leaf_fd, _, _ = _open_leaf_read_nofollow_sync(
                    self._inputs_dir, clean, root_label="input", max_bytes=max_bytes
                )
            else:
                clean = validate_skill_relpath(rel_path)
                parts = clean.split("/", 1)
                if len(parts) == 2 and parts[0] in self._skill_mounts:
                    leaf_fd, _ = open_local_skill_file_sync(
                        self._skill_mounts[parts[0]], parts[0], parts[1], max_bytes=max_bytes
                    )
                else:
                    if self._skills_dir is None:
                        raise FileNotFoundError(f"技能文件不存在：{rel_path}")
                    leaf_fd, _, _ = _open_leaf_read_nofollow_sync(
                        self._skills_dir, clean, root_label="skills", max_bytes=max_bytes
                    )
            with os.fdopen(leaf_fd, "rb") as stream:
                if max_bytes is not None:
                    data = stream.read(max_bytes + 1)
                    if len(data) > max_bytes:
                        raise ValueError(f"文件超过大小上限（{max_bytes} B）：{clean}")
                    return data
                return stream.read()

        return await asyncio.to_thread(_do)

    @asynccontextmanager
    async def open_readable_file(self, rel_path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)

        def _probe() -> Path:
            leaf_fd, resolved, _ = _open_leaf_read_nofollow_sync(
                self._workspace_dir, clean, root_label="workspace", max_bytes=max_bytes
            )
            os.close(leaf_fd)
            return resolved

        yield await asyncio.to_thread(_probe)

    async def copy_file_to_local(
        self,
        rel_path: str,
        dest: Path,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> int:
        if root == "workspace":
            async with self.open_readable_file(rel_path, max_bytes=max_bytes) as src_path:
                await asyncio.to_thread(shutil.copyfile, src_path, dest)
                return int((await asyncio.to_thread(dest.stat)).st_size)
        data = await self.read_bytes(rel_path, root=root, max_bytes=max_bytes)
        await asyncio.to_thread(dest.write_bytes, data)
        return len(data)

    async def read_metadata(self) -> dict[str, Any]:
        return await asyncio.to_thread(read_workspace_meta_sync, self._workspace_dir)

    async def read_version(self) -> int:
        return int((await self.read_metadata())["version"])

    async def commit(
        self,
        *,
        expected_base_version: int | None = None,
        node_id: str | None = None,
    ) -> WorkspaceCommitResult:
        """在跨进程排他锁下检查基础版本、计算清单摘要并推进已提交版本号。"""
        async with self._lock_registry.acquire(self._scope_key, "__workspace_commit__"):

            def _do() -> WorkspaceCommitResult:
                ws_root = _ensure_workspace_root_sync(self._workspace_dir)
                with _workspace_exclusive_flock(ws_root):
                    meta = read_workspace_meta_sync(ws_root)
                    actual_version = _assert_expected_base_version(meta, expected_base_version)
                    manifest_sha, output_paths = compute_workspace_manifest_sync(ws_root)
                    next_version = actual_version + 1
                    resolved_node = node_id or current_sandbox_node_id()
                    _write_workspace_meta_sync(
                        ws_root,
                        {
                            "version": next_version,
                            "node_id": resolved_node,
                            "manifest_sha256": manifest_sha,
                            "output_paths": list(output_paths),
                        },
                    )
                    return WorkspaceCommitResult(
                        version=next_version,
                        manifest_sha256=manifest_sha,
                        output_paths=output_paths,
                        node_id=resolved_node,
                    )

            return await asyncio.to_thread(_do)

    async def write_bytes(
        self,
        rel_path: str,
        data: bytes,
        *,
        append: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        self._assert_writable()
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)
        async with self._lock_registry.acquire(self._scope_key, clean):

            def _do() -> int:
                payload = data
                ws_root = _ensure_workspace_root_sync(self._workspace_dir)
                with _workspace_exclusive_flock(ws_root):
                    meta = read_workspace_meta_sync(ws_root)
                    _assert_expected_base_version(meta, expected_base_version)
                    if append:
                        try:
                            leaf_fd, _, _ = _open_leaf_read_nofollow_sync(ws_root, clean, root_label="workspace")
                            with os.fdopen(leaf_fd, "rb") as stream:
                                payload = stream.read() + payload
                        except FileNotFoundError:
                            pass
                    size = _atomic_write_in_dir_sync(
                        ws_root,
                        clean,
                        payload,
                        max_workspace_bytes=self._max_workspace_bytes,
                        max_workspace_files=self._max_workspace_files,
                    )
                    _bump_workspace_meta_after_mutation(
                        ws_root,
                        meta,
                        added_output=clean if clean.startswith("output/") else None,
                    )
                    return size

            return await asyncio.to_thread(_do)

    async def make_dir(self, rel_path: str) -> None:
        self._assert_writable()
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)
        if not clean:
            await asyncio.to_thread(_ensure_workspace_root_sync, self._workspace_dir)
            return
        async with self._lock_registry.acquire(self._scope_key, clean):

            def _do() -> None:
                ws_root = _ensure_workspace_root_sync(self._workspace_dir)
                with _workspace_exclusive_flock(ws_root):
                    fd = _open_dir_nofollow(ws_root, clean.split("/"), create=True)
                    os.close(fd)

            await asyncio.to_thread(_do)

    async def remove(
        self,
        rel_path: str,
        *,
        expected_base_version: int | None = None,
    ) -> None:
        self._assert_writable()
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)
        async with self._lock_registry.acquire(self._scope_key, clean):

            def _do() -> None:
                if self._workspace_dir.is_symlink():
                    raise ValueError("工作区根目录不允许为符号链接")
                if not self._workspace_dir.exists():
                    raise FileNotFoundError(f"/workspace/{clean}")
                ws_root = self._workspace_dir.resolve()
                with _workspace_exclusive_flock(ws_root):
                    meta = read_workspace_meta_sync(ws_root)
                    _assert_expected_base_version(meta, expected_base_version)
                    parts = clean.split("/")
                    try:
                        parent_fd = _open_dir_nofollow(ws_root, parts[:-1], create=False)
                    except (FileNotFoundError, NotADirectoryError):
                        raise FileNotFoundError(f"/workspace/{clean}") from None
                    try:
                        try:
                            st = os.lstat(parts[-1], dir_fd=parent_fd)
                        except FileNotFoundError:
                            raise FileNotFoundError(f"/workspace/{clean}") from None
                        if stat.S_ISLNK(st.st_mode):
                            raise ValueError(f"不允许删除符号链接路径：{clean}")
                        if stat.S_ISDIR(st.st_mode):
                            _remove_dir_recursive_nofollow_sync(parent_fd, parts[-1])
                        elif stat.S_ISREG(st.st_mode):
                            os.unlink(parts[-1], dir_fd=parent_fd)
                        else:
                            raise ValueError(f"目标不是常规文件：{clean}")
                    finally:
                        os.close(parent_fd)
                    _bump_workspace_meta_after_mutation(ws_root, meta, removed_prefix=clean)

            await asyncio.to_thread(_do)

    delete_file = remove

    async def move(
        self,
        src_rel: str,
        dst_rel: str,
        *,
        overwrite: bool = True,
        expected_base_version: int | None = None,
    ) -> int:
        self._assert_writable()
        src_clean = normalize_workspace_relpath(src_rel, allow_root=False, strip_prefix=True)
        dst_clean = normalize_workspace_relpath(dst_rel, allow_root=False, strip_prefix=True)
        if src_clean == dst_clean:
            raise ValueError("源路径与目标路径不能相同")
        async with self._lock_registry.acquire_many(self._scope_key, (src_clean, dst_clean)):

            def _do() -> int:
                if self._workspace_dir.is_symlink():
                    raise ValueError("工作区根目录不允许为符号链接")
                if not self._workspace_dir.exists():
                    raise FileNotFoundError(f"/workspace/{src_clean}")
                ws_root = self._workspace_dir.resolve()
                with _workspace_exclusive_flock(ws_root):
                    meta = read_workspace_meta_sync(ws_root)
                    _assert_expected_base_version(meta, expected_base_version)
                    src_parts, dst_parts = src_clean.split("/"), dst_clean.split("/")
                    try:
                        src_parent_fd = _open_dir_nofollow(ws_root, src_parts[:-1], create=False)
                    except (FileNotFoundError, NotADirectoryError):
                        raise FileNotFoundError(f"/workspace/{src_clean}") from None
                    try:
                        try:
                            src_st = os.lstat(src_parts[-1], dir_fd=src_parent_fd)
                        except FileNotFoundError:
                            raise FileNotFoundError(f"/workspace/{src_clean}") from None
                        if stat.S_ISLNK(src_st.st_mode):
                            raise ValueError(f"不允许移动符号链接路径：{src_clean}")
                        if stat.S_ISDIR(src_st.st_mode):
                            raise ValueError(f"不允许移动目录：{src_clean}")
                        if not stat.S_ISREG(src_st.st_mode):
                            raise ValueError(f"源路径不是常规文件：{src_clean}")

                        dst_parent_fd = _open_dir_nofollow(ws_root, dst_parts[:-1], create=True)
                        try:
                            with suppress(FileNotFoundError):
                                dst_st = os.lstat(dst_parts[-1], dir_fd=dst_parent_fd)
                                if stat.S_ISLNK(dst_st.st_mode):
                                    raise ValueError(f"不允许覆盖符号链接路径：{dst_clean}")
                                if stat.S_ISDIR(dst_st.st_mode):
                                    raise ValueError(f"目标路径已存在同名目录：{dst_clean}")
                                if not overwrite:
                                    raise ValueError(f"目标文件已存在：{dst_clean}")
                            os.replace(src_parts[-1], dst_parts[-1], src_dir_fd=src_parent_fd, dst_dir_fd=dst_parent_fd)
                            os.chmod(dst_parts[-1], 0o644, dir_fd=dst_parent_fd)
                            moved_size = int(os.lstat(dst_parts[-1], dir_fd=dst_parent_fd).st_size)
                        finally:
                            os.close(dst_parent_fd)
                    finally:
                        os.close(src_parent_fd)
                    _bump_workspace_meta_after_mutation(
                        ws_root,
                        meta,
                        added_output=dst_clean if dst_clean.startswith("output/") else None,
                        removed_output=src_clean,
                    )
                    return moved_size

            return await asyncio.to_thread(_do)

    async def move_file(
        self,
        src_rel_path: str,
        dst_rel_path: str,
        *,
        overwrite: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        return await self.move(
            src_rel_path,
            dst_rel_path,
            overwrite=overwrite,
            expected_base_version=expected_base_version,
        )

    async def write_input_file(self, filename: str, data: bytes) -> int:
        clean = validate_input_filename(filename)
        if self._inputs_dir is None:
            raise ValueError("当前本地存储适配器未配置 /input 目录")
        return await asyncio.to_thread(_write_ro_file_sync, self._inputs_dir, clean, data, root_label="input")

    async def delete_input_file(self, filename: str) -> None:
        clean = validate_input_filename(filename)
        if self._inputs_dir is None:
            return
        await asyncio.to_thread(_delete_ro_file_sync, self._inputs_dir, clean, prune_empty_parents=False)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        clean = validate_skill_relpath(rel_path)
        if self._skills_dir is None:
            raise ValueError("当前本地存储适配器未配置 /skills 目录")
        return await asyncio.to_thread(_write_ro_file_sync, self._skills_dir, clean, data, root_label="skills")

    async def delete_skill_file(self, rel_path: str) -> None:
        clean = validate_skill_relpath(rel_path)
        if self._skills_dir is None:
            return
        await asyncio.to_thread(_delete_ro_file_sync, self._skills_dir, clean, prune_empty_parents=True)

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        def _do() -> int:
            if not self._workspace_dir.is_dir() or self._workspace_dir.is_symlink():
                return 0
            count = 0
            total = 0
            with tarfile.open(dest, "w:gz") as archive:
                for rel, full, _ in _walk_regular_files_sync(self._workspace_dir, skip_internal=True):
                    clean = validate_sandbox_relpath(rel)
                    try:
                        fd = os.open(full, _READ_FLAGS)
                    except OSError:
                        continue
                    try:
                        st = os.fstat(fd)
                        if not stat.S_ISREG(st.st_mode):
                            continue
                        count += 1
                        total += int(st.st_size)
                        if count > self._max_workspace_files or total > self._max_workspace_bytes:
                            raise ValueError("工作区快照超过文件数量或容量上限")
                        info = tarfile.TarInfo(name=clean)
                        info.size = int(st.st_size)
                        info.mode = 0o644
                        with os.fdopen(fd, "rb") as stream:
                            fd = -1
                            archive.addfile(info, stream)
                    finally:
                        if fd >= 0:
                            os.close(fd)
            return int(dest.stat().st_size)

        return await asyncio.to_thread(_do)

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        def _do() -> None:
            try:
                if not src.is_file() or src.stat().st_size <= 0:
                    return
            except OSError:
                return
            ws_root = _ensure_workspace_root_sync(self._workspace_dir)
            count = 0
            total = 0
            with tarfile.open(src, "r:gz") as archive:
                for member in archive:
                    if member.isdir():
                        continue
                    if not member.isfile() or member.issym() or member.islnk():
                        raise ValueError(f"快照包含不允许的条目类型：{member.name}")
                    raw_name = member.name
                    while raw_name.startswith("./"):
                        raw_name = raw_name[2:]
                    if not raw_name or raw_name.startswith("/") or raw_name.startswith("\\"):
                        raise ValueError(f"快照路径非法：{member.name}")
                    clean = validate_sandbox_relpath(raw_name)
                    if member.size < 0 or member.size > self._max_workspace_bytes:
                        raise ValueError(f"快照文件体积非法：{clean}")
                    count += 1
                    if count > self._max_workspace_files:
                        raise ValueError("工作区快照超过安全恢复容量上限")
                    stream = archive.extractfile(member)
                    if stream is None:
                        continue
                    data = stream.read(self._max_workspace_bytes - total + 1)
                    total += len(data)
                    if total > self._max_workspace_bytes:
                        raise ValueError("工作区快照超过安全恢复容量上限")
                    _atomic_write_in_dir_sync(
                        ws_root,
                        clean,
                        data,
                        max_workspace_bytes=self._max_workspace_bytes,
                        max_workspace_files=self._max_workspace_files,
                    )

        await asyncio.to_thread(_do)

    async def export_snapshot_tar(self) -> bytes:
        def _do() -> bytes:
            if not self._workspace_dir.is_dir() or self._workspace_dir.is_symlink():
                return build_safe_tar_gz({})
            files = {
                rel: full.read_bytes()
                for rel, full, _ in _walk_regular_files_sync(self._workspace_dir)
            }
            return build_safe_tar_gz(files)

        return await asyncio.to_thread(_do)

    async def import_snapshot_tar(self, archive: bytes) -> None:
        if not archive:
            return

        def _do() -> None:
            ws_root = _ensure_workspace_root_sync(self._workspace_dir)
            for rel, content in extract_safe_tar_gz(archive).items():
                _atomic_write_in_dir_sync(
                    ws_root,
                    rel,
                    content,
                    max_workspace_bytes=self._max_workspace_bytes,
                    max_workspace_files=self._max_workspace_files,
                )

        await asyncio.to_thread(_do)


# ── 只读本地目录（/skills CAS 挂载卷）O_NOFOLLOW 辅助原语 ──


def stat_local_skill_entry_sync(mount_dir: Path, skill_name: str, sub_rel: str) -> FileEntry | None:
    if mount_dir.is_symlink() or not mount_dir.is_dir():
        return None
    if not sub_rel:
        return FileEntry(name=skill_name, path=f"/skills/{skill_name}", is_dir=True, size=None)
    clean_sub = normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False)
    try:
        entry = _stat_nofollow_sync(mount_dir, clean_sub, root_label="skills")
    except FileNotFoundError:
        return None
    return FileEntry(
        name=entry.name,
        path=f"/skills/{skill_name}/{clean_sub}",
        is_dir=entry.is_dir,
        size=entry.size,
    )


def list_local_skill_dir_sync(mount_dir: Path, skill_name: str, sub_rel: str) -> list[FileEntry]:
    clean_sub = normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False) if sub_rel else ""
    return _list_dir_nofollow_sync(
        mount_dir,
        clean_sub,
        root_label="skills",
        display_prefix=f"/skills/{skill_name}",
        skip_hidden=True,
    )


def open_local_skill_file_sync(
    mount_dir: Path,
    skill_name: str,
    sub_rel: str,
    *,
    max_bytes: int | None = None,
) -> tuple[int, Path]:
    clean_sub = normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False)
    leaf_fd, resolved, _ = _open_leaf_read_nofollow_sync(
        mount_dir, clean_sub, root_label=f"skills/{skill_name}", max_bytes=max_bytes
    )
    return leaf_fd, resolved



__all__ = [
    "MERGE_STALE_SECONDS",
    "WORKSPACE_LOCK_FILENAME",
    "WORKSPACE_META_FILENAME",
    "LocalPosixWorkspaceStorage",
    "StorageRoot",
    "WorkspacePathLockRegistry",
    "WorkspaceStorage",
    "compute_workspace_manifest_sync",
    "list_local_skill_dir_sync",
    "open_local_skill_file_sync",
    "read_workspace_meta_sync",
    "stat_local_skill_entry_sync",
]
