# -*- coding: utf-8 -*-
"""受控本地 POSIX 工作区存储平面（单层统一适配器、O_NOFOLLOW 防逃逸、Fork-from-Parent 与原子交付合并）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import tarfile
import time
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import uuid4

from loguru import logger
from pydantic_ai.workspaces import FileEntry

from app.core.settings import ArtifactStorageSettings
from app.services.artifacts.blob import BlobIntegrityError, open_blob_stream
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    CommittedDeliverableBlob,
    IsolatedWorkspaceCommitResult,
    SandboxFileEntry,
    SandboxSkillMount,
    WorkspaceCommitResult,
    WorkspaceOutputConflictError,
    WorkspaceQuotaExceededError,
    WorkspaceUnrecoverableError,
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
_FICLONE = 0x40049409  # Linux ioctl(FICLONE) CoW reflink
_COPY_CHUNK_BYTES = 65536

FORK_MANIFEST_FILENAME = ".yp-fork-manifest.json"
WORKSPACE_META_FILENAME = ".yp-workspace-meta.json"
WORKSPACE_LOCK_FILENAME = ".yp-workspace.lock"
MERGE_STAGING_LOCK_FILENAME = ".yp-staging.lock"
MERGE_STALE_SECONDS = 120
_MERGE_STAGING_PREFIXES = (".yp-merge-staging-", ".yp-merge-stage-")
_CONFLICT_TAG_RE = re.compile(r"[^a-zA-Z0-9_-]")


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
    workspace_dir.mkdir(parents=True, exist_ok=True)
    with suppress(PermissionError):
        os.chmod(workspace_dir, 0o777)
    output_dir = workspace_dir / "output"
    if not output_dir.is_symlink():
        output_dir.mkdir(parents=True, exist_ok=True)
        with suppress(PermissionError):
            os.chmod(output_dir, 0o777)
    return workspace_dir.resolve()


@contextmanager
def _workspace_exclusive_flock(ws_root: Path):
    """跨进程排他文件锁，保护工作区基础版本检查、原子提交与多进程并发写。"""
    lock_path = ws_root / WORKSPACE_LOCK_FILENAME
    if lock_path.is_symlink():
        raise ValueError("工作区锁文件不允许为符号链接")
    fd = os.open(os.fspath(lock_path), os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o666)
    try:
        with suppress(PermissionError, OSError):
            os.fchmod(fd, 0o666)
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


def read_workspace_commit_snapshot_sync(workspace_dir: Path) -> WorkspaceCommitResult:
    """在跨进程排他锁下读取与磁盘一致的 (version, manifest_sha256, output_paths, node_id) 提交快照。"""
    ws_root = _ensure_workspace_root_sync(workspace_dir)
    with _workspace_exclusive_flock(ws_root):
        meta = read_workspace_meta_sync(ws_root)
        manifest_sha, output_paths = compute_workspace_manifest_sync(ws_root)
        return WorkspaceCommitResult(
            version=max(1, int(meta.get("version") or 0)),
            manifest_sha256=manifest_sha,
            output_paths=output_paths,
            node_id=str(meta.get("node_id") or "") or current_sandbox_node_id(),
        )


def sync_workspace_meta_sync(
    workspace_dir: Path,
    *,
    version: int,
    node_id: str | None = None,
    manifest_sha256: str = "",
    output_paths: Sequence[str] | None = None,
) -> None:
    """将工作区元数据与账本已确认版本、节点归属及清单摘要同步落盘。"""
    ws_root = _ensure_workspace_root_sync(workspace_dir)
    with _workspace_exclusive_flock(ws_root):
        existing = read_workspace_meta_sync(ws_root)
        resolved_outputs = (
            sorted({str(p) for p in output_paths if isinstance(p, str)})
            if output_paths is not None
            else list(existing.get("output_paths") or ())
        )
        _write_workspace_meta_sync(
            ws_root,
            {
                "version": max(0, int(version)),
                "node_id": node_id or current_sandbox_node_id(),
                "manifest_sha256": str(manifest_sha256 or ""),
                "output_paths": resolved_outputs,
            },
        )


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
                    os.mkdir(part, 0o777, dir_fd=cur_fd)
                    with suppress(PermissionError, OSError):
                        os.chmod(part, 0o777, dir_fd=cur_fd)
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


LocalWorkspaceStorageAdapter = LocalPosixWorkspaceStorage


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


# ── Fork-from-Parent 与单一原子交付物合并路径 ──


def _hash_fd_sync(fd: int) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    os.lseek(fd, 0, os.SEEK_SET)
    while chunk := os.read(fd, _COPY_CHUNK_BYTES):
        digest.update(chunk)
        total += len(chunk)
    return digest.hexdigest(), total


def _copy_fd_with_reflink_sync(src_fd: int, dst_fd: int) -> tuple[str, int]:
    try:
        fcntl.ioctl(dst_fd, _FICLONE, src_fd)
        return _hash_fd_sync(src_fd)
    except OSError:
        digest = hashlib.sha256()
        total = 0
        os.lseek(src_fd, 0, os.SEEK_SET)
        while chunk := os.read(src_fd, _COPY_CHUNK_BYTES):
            digest.update(chunk)
            total += len(chunk)
            view = memoryview(chunk)
            written = 0
            while written < len(view):
                written += os.write(dst_fd, view[written:])
        return digest.hexdigest(), total


def _write_fork_manifest_sync(child_root: Path, manifest: dict[str, dict[str, int | str]]) -> None:
    _write_json_atomic_fsync_sync(child_root, FORK_MANIFEST_FILENAME, manifest)


def _load_fork_manifest_sync(child_root: Path) -> dict[str, dict[str, int | str]]:
    manifest_path = child_root / FORK_MANIFEST_FILENAME
    if not manifest_path.is_file() or manifest_path.is_symlink():
        return {}
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return {k: v for k, v in raw.items() if isinstance(k, str) and isinstance(v, dict)} if isinstance(raw, dict) else {}


async def fork_workspace_from_parent(
    *,
    parent_dir: Path,
    child_dir: Path,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
) -> dict[str, dict[str, int | str]]:
    """以 O_NOFOLLOW 从父工作区执行 CoW/安全基线克隆并写入 .yp-fork-manifest.json（幂等）。"""

    def _do() -> dict[str, dict[str, int | str]]:
        child_root = _ensure_workspace_root_sync(child_dir)
        manifest_file = child_root / FORK_MANIFEST_FILENAME
        if manifest_file.is_file() and not manifest_file.is_symlink():
            return _load_fork_manifest_sync(child_root)

        manifest: dict[str, dict[str, int | str]] = {}
        if parent_dir.is_symlink() or not parent_dir.is_dir():
            _write_fork_manifest_sync(child_root, manifest)
            return manifest

        parent_root = parent_dir.resolve()
        file_count = 0
        total_bytes = 0
        for rel, _, _ in _walk_regular_files_sync(parent_root):
            try:
                clean_rel = normalize_workspace_relpath(rel, allow_root=False, strip_prefix=False)
                src_fd, _, src_st = _open_leaf_read_nofollow_sync(parent_root, clean_rel, root_label="workspace")
            except (FileNotFoundError, ValueError, OSError):
                continue
            try:
                file_count += 1
                total_bytes += int(src_st.st_size)
                if file_count > max_workspace_files or total_bytes > max_workspace_bytes:
                    raise ValueError("父工作区基线克隆超出文件数量或容量上限")
                parts = clean_rel.split("/")
                dst_parent_fd = _open_dir_nofollow(child_root, parts[:-1], create=True)
                try:
                    tmp_name = f".yp-tmp-{uuid4().hex}"
                    dst_fd = os.open(tmp_name, _WRITE_EXCL_FLAGS, 0o644, dir_fd=dst_parent_fd)
                    try:
                        sha256_hex, copied_bytes = _copy_fd_with_reflink_sync(src_fd, dst_fd)
                        os.fchmod(dst_fd, 0o644)
                        with suppress(OSError):
                            os.utime(dst_fd, ns=(src_st.st_atime_ns, src_st.st_mtime_ns))
                        dst_st = os.fstat(dst_fd)
                        os.close(dst_fd)
                        dst_fd = -1
                        os.replace(tmp_name, parts[-1], src_dir_fd=dst_parent_fd, dst_dir_fd=dst_parent_fd)
                        manifest[clean_rel] = {
                            "size": copied_bytes,
                            "mtime_ns": int(dst_st.st_mtime_ns),
                            "sha256": sha256_hex,
                        }
                    except BaseException:
                        if dst_fd >= 0:
                            os.close(dst_fd)
                        with suppress(OSError):
                            os.unlink(tmp_name, dir_fd=dst_parent_fd)
                        raise
                finally:
                    os.close(dst_parent_fd)
            finally:
                os.close(src_fd)

        _write_fork_manifest_sync(child_root, manifest)
        return manifest

    return await asyncio.to_thread(_do)


@dataclass(frozen=True, slots=True)
class WorkspaceSyncResult:
    merged_paths: list[str]
    conflict_paths: list[tuple[str, str]]


@dataclass(frozen=True, slots=True)
class _StagedDeliverableFile:
    rel_path: str
    sha256: str
    byte_size: int
    staged_name: str
    artifact_id: str = ""


async def _stream_verified_deliverable_blob_to_staging(
    blob: CommittedDeliverableBlob,
    *,
    staging_dir: Path,
    staged_name: str,
    max_bytes: int,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> _StagedDeliverableFile:
    """以 64KiB 有界内存块流式下载并增量核验 READY 交付物 SHA-256 与字节大小。"""
    expected_size = int(blob.byte_size)
    if expected_size <= 0 or expected_size > max_bytes:
        raise BlobIntegrityError(f"交付物 {blob.source_path} 大小超出允许范围（{expected_size} B）")
    stream = await open_blob_stream(
        blob.storage_key,
        chunk_size=_COPY_CHUNK_BYTES,
        expected_sha256=blob.sha256,
        expected_size=expected_size,
        max_bytes=max_bytes,
        settings=artifact_settings,
    )
    staged_path = staging_dir / staged_name
    digest = hashlib.sha256()
    total = 0
    aclose = getattr(stream.chunks, "aclose", None)

    def _open_staged():
        return os.fdopen(os.open(str(staged_path), _WRITE_EXCL_FLAGS, 0o644), "wb")

    out_stream = await asyncio.to_thread(_open_staged)
    try:
        async for chunk in stream.chunks:
            if not chunk:
                continue
            total += len(chunk)
            if total > max_bytes or total > expected_size:
                raise BlobIntegrityError(f"交付物 {blob.source_path} 流式字节数超出预期")
            digest.update(chunk)
            await asyncio.to_thread(out_stream.write, chunk)
        await asyncio.to_thread(out_stream.flush)
    except BaseException:
        with suppress(Exception):
            await asyncio.to_thread(out_stream.close)
        await asyncio.to_thread(staged_path.unlink, True)
        raise
    finally:
        with suppress(Exception):
            await asyncio.to_thread(out_stream.close)
        if callable(aclose):
            with suppress(Exception):
                await aclose()
    if total != expected_size or digest.hexdigest() != blob.sha256:
        await asyncio.to_thread(staged_path.unlink, True)
        raise BlobIntegrityError(f"交付物 {blob.source_path} 流式摘要与已提交 SHA-256 不一致")
    return _StagedDeliverableFile(
        rel_path=blob.source_path,
        sha256=blob.sha256,
        byte_size=total,
        staged_name=staged_name,
        artifact_id=blob.artifact_id,
    )


def _try_acquire_staging_dir_lock_nb(root_fd: int, staging_dir_name: str) -> tuple[bool, int | None]:
    try:
        dir_fd = os.open(staging_dir_name, _DIR_FLAGS, dir_fd=root_fd)
    except OSError:
        return False, None
    try:
        try:
            lock_fd = os.open(MERGE_STAGING_LOCK_FILENAME, os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o644, dir_fd=dir_fd)
        except FileNotFoundError:
            return True, None
        except OSError:
            return False, None
    finally:
        os.close(dir_fd)

    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True, lock_fd
    except OSError:
        os.close(lock_fd)
        return False, None


def _sweep_stale_merge_staging_dirs_locked(
    ws_root: Path,
    *,
    stale_seconds: float = MERGE_STALE_SECONDS,
    now_ts: float | None = None,
    exclude_name: str | None = None,
) -> int:
    cutoff = (now_ts if now_ts is not None else time.time()) - max(0.0, float(stale_seconds))
    swept = 0
    root_fd = os.open(os.fspath(ws_root), _DIR_FLAGS)
    try:
        with os.scandir(root_fd) as scan:
            candidates = list(scan)
        for item in candidates:
            name = item.name
            if name == exclude_name or not name.startswith(_MERGE_STAGING_PREFIXES):
                continue
            try:
                st = os.lstat(name, dir_fd=root_fd)
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode) or st.st_mtime > cutoff:
                continue
            acquired, lock_fd = _try_acquire_staging_dir_lock_nb(root_fd, name)
            if not acquired:
                continue
            try:
                with suppress(OSError, ValueError):
                    _remove_dir_recursive_nofollow_sync(root_fd, name)
                    swept += 1
            finally:
                if lock_fd is not None:
                    with suppress(OSError):
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    with suppress(OSError):
                        os.close(lock_fd)
    finally:
        os.close(root_fd)
    return swept


def sweep_stale_merge_staging_dirs_sync(
    workspace_dir: Path,
    *,
    stale_seconds: float = MERGE_STALE_SECONDS,
    now_ts: float | None = None,
) -> int:
    """在跨进程排他锁下清扫过期且未被活跃传输锁持有的遗留暂存目录。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return 0
    with _workspace_exclusive_flock(workspace_dir.resolve()):
        return _sweep_stale_merge_staging_dirs_locked(
            workspace_dir.resolve(),
            stale_seconds=stale_seconds,
            now_ts=now_ts,
        )


def _prepare_merge_staging_dir_sync(parent_dir: Path) -> tuple[Path, str, int]:
    parent_root = _ensure_workspace_root_sync(parent_dir)
    staging_name = f".yp-merge-staging-{uuid4().hex[:16]}"
    with _workspace_exclusive_flock(parent_root):
        _sweep_stale_merge_staging_dirs_locked(
            parent_root,
            stale_seconds=MERGE_STALE_SECONDS,
            exclude_name=staging_name,
        )
        staging_fd = _open_dir_nofollow(parent_root, [staging_name], create=True)
        lock_fd = -1
        try:
            lock_fd = os.open(
                MERGE_STAGING_LOCK_FILENAME,
                os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0),
                0o644,
                dir_fd=staging_fd,
            )
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            if lock_fd >= 0:
                with suppress(OSError):
                    os.close(lock_fd)
            raise
        finally:
            os.close(staging_fd)
    return parent_root / staging_name, staging_name, lock_fd


def _cleanup_merge_staging_dir_sync(staging_dir: Path, lock_fd: int | None = None) -> None:
    try:
        if staging_dir.exists() and not staging_dir.is_symlink():
            shutil.rmtree(staging_dir, ignore_errors=True)
    finally:
        if lock_fd is not None and lock_fd >= 0:
            with suppress(OSError):
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            with suppress(OSError):
                os.close(lock_fd)


def _rollback_replaced_targets_sync(
    parent_root: Path,
    staging_fd: int,
    applied_backups: Sequence[tuple[str, str | None]],
) -> None:
    """批次落盘或元数据写回失败时，在排他锁内按逆序回滚本次已替换文件。"""
    for target_rel, backup_name in reversed(applied_backups):
        parts = target_rel.split("/")
        with suppress(OSError, ValueError):
            dst_parent_fd = _open_dir_nofollow(parent_root, parts[:-1], create=False)
            try:
                if backup_name is not None:
                    os.replace(backup_name, parts[-1], src_dir_fd=staging_fd, dst_dir_fd=dst_parent_fd)
                else:
                    with suppress(FileNotFoundError):
                        os.unlink(parts[-1], dir_fd=dst_parent_fd)
                _fsync_dir_sync(dst_parent_fd)
            finally:
                os.close(dst_parent_fd)


async def _commit_staged_entries_to_parent_workspace(
    *,
    run_id: str,
    parent_run_id: str | None,
    parent_scope_key: str,
    parent_dir: Path,
    child_dir: Path | None,
    staging_dir_name: str,
    thread_id: str,
    lock_registry: WorkspacePathLockRegistry,
    manifest: dict[str, dict[str, int | str]],
    staged_entries: Sequence[_StagedDeliverableFile],
    skipped: Sequence[str],
    artifact_ids: Sequence[str] = (),
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_parent_ledger_version: int | None = None,
    expected_parent_manifest_sha256: str | None = None,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
) -> IsolatedWorkspaceCommitResult:
    """在父工作区排他锁下执行篡改校验、三路冲突分类、配额检查与原子批量 os.replace（异常自动回滚）。"""
    safe_tag = _CONFLICT_TAG_RE.sub("", thread_id)[:8] or "sub"
    lock_paths = ["__workspace_commit__"]
    for entry in staged_entries:
        lock_paths.extend((entry.rel_path, f"output/conflict-{safe_tag}/{entry.rel_path}"))

    updated_manifest = dict(manifest)

    async with lock_registry.acquire_many(parent_scope_key, lock_paths):

        def _commit_all() -> tuple[list[str], list[tuple[str, str]], int, str, bool]:
            parent_root = _ensure_workspace_root_sync(parent_dir)
            with _workspace_exclusive_flock(parent_root):
                parent_meta = read_workspace_meta_sync(parent_root)
                actual_version = _assert_expected_base_version(parent_meta, expected_parent_base_version)
                current_files, current_manifest_sha, _ = _scan_workspace_files_and_manifest_sync(parent_root)

                meta_manifest = str(parent_meta.get("manifest_sha256") or "").strip()
                if meta_manifest and current_manifest_sha != meta_manifest:
                    raise WorkspaceUnrecoverableError(
                        f"合并前检测到父工作区磁盘内容与元数据清单不一致（期望={meta_manifest[:12]}，实际={current_manifest_sha[:12]}），拒绝写入"
                    )
                if (
                    expected_parent_manifest_sha256
                    and expected_parent_ledger_version is not None
                    and actual_version == int(expected_parent_ledger_version)
                    and current_manifest_sha != expected_parent_manifest_sha256
                ):
                    raise WorkspaceUnrecoverableError(
                        f"合并前检测到父工作区磁盘内容与租约清单不一致（期望={expected_parent_manifest_sha256[:12]}，实际={current_manifest_sha[:12]}），拒绝写入"
                    )

                planned: list[tuple[bool, _StagedDeliverableFile, str, tuple[str, int] | None]] = []
                detected_conflicts: list[str] = []
                for entry in staged_entries:
                    rel = entry.rel_path
                    conflict_rel = f"output/conflict-{safe_tag}/{rel}"
                    parent_existing = current_files.get(rel)
                    base_entry = manifest.get(rel)
                    if parent_existing is None or parent_existing[0] == entry.sha256:
                        planned.append((True, entry, rel, parent_existing))
                    elif rel.startswith("output/") and base_entry is not None and base_entry.get("sha256") == parent_existing[0]:
                        planned.append((True, entry, rel, parent_existing))
                    else:
                        detected_conflicts.append(rel)
                        planned.append((False, entry, conflict_rel, current_files.get(conflict_rel)))

                if detected_conflicts and conflict_policy == "reject":
                    raise WorkspaceOutputConflictError(
                        f"隔离子工作区提交检测到 {len(detected_conflicts)} 个写写冲突：{', '.join(detected_conflicts[:5])}",
                        conflict_paths=detected_conflicts,
                    )

                cur_files = len(current_files)
                cur_bytes = sum(size for _, size in current_files.values())
                net_add_files = 0
                net_add_bytes = 0
                for _is_clean, entry, _target_rel, target_existing in planned:
                    if target_existing is None:
                        net_add_files += 1
                        net_add_bytes += entry.byte_size
                    elif target_existing[0] != entry.sha256:
                        net_add_bytes += entry.byte_size - int(target_existing[1])
                if cur_files + net_add_files > max_workspace_files:
                    raise WorkspaceQuotaExceededError(f"工作区文件总数超过上限（{max_workspace_files}）")
                if cur_bytes + net_add_bytes > max_workspace_bytes:
                    raise WorkspaceQuotaExceededError(f"工作区总容量超过上限（{max_workspace_bytes} B）")

                staging_fd = _open_dir_nofollow(parent_root, [staging_dir_name], create=False)
                merged: list[str] = []
                conflicts: list[tuple[str, str]] = []
                applied_backups: list[tuple[str, str | None]] = []
                mutated = False
                try:
                    for idx, (is_clean, entry, target_rel, target_existing) in enumerate(planned):
                        if target_existing is None or target_existing[0] != entry.sha256:
                            parts = target_rel.split("/")
                            dst_parent_fd = _open_dir_nofollow(parent_root, parts[:-1], create=True)
                            backup_name: str | None = None
                            try:
                                if target_existing is not None:
                                    backup_name = f"bak-{idx:04d}-{uuid4().hex[:8]}"
                                    os.replace(parts[-1], backup_name, src_dir_fd=dst_parent_fd, dst_dir_fd=staging_fd)
                                try:
                                    os.replace(entry.staged_name, parts[-1], src_dir_fd=staging_fd, dst_dir_fd=dst_parent_fd)
                                except BaseException:
                                    if backup_name is not None:
                                        with suppress(OSError):
                                            os.replace(backup_name, parts[-1], src_dir_fd=staging_fd, dst_dir_fd=dst_parent_fd)
                                    raise
                                applied_backups.append((target_rel, backup_name))
                                mutated = True
                                _fsync_dir_sync(dst_parent_fd)
                            finally:
                                os.close(dst_parent_fd)
                        if is_clean:
                            merged.append(target_rel)
                            updated_manifest[entry.rel_path] = {"size": entry.byte_size, "mtime_ns": 0, "sha256": entry.sha256}
                        else:
                            conflicts.append((entry.rel_path, target_rel))
                            logger.warning(
                                "隔离子代理工作区提交检测到写写冲突，已另存冲突副本 parent_scope={} src={} conflict={}",
                                parent_scope_key,
                                entry.rel_path,
                                target_rel,
                            )

                    manifest_sha, output_paths = compute_workspace_manifest_sync(parent_root)
                    next_version = (actual_version + 1) if mutated else actual_version
                    if mutated:
                        _write_workspace_meta_sync(
                            parent_root,
                            {
                                "version": next_version,
                                "node_id": parent_meta.get("node_id") or current_sandbox_node_id(),
                                "manifest_sha256": manifest_sha,
                                "output_paths": list(output_paths),
                            },
                        )
                    return merged, conflicts, next_version, manifest_sha, mutated
                except BaseException:
                    if applied_backups:
                        _rollback_replaced_targets_sync(parent_root, staging_fd, applied_backups)
                    raise
                finally:
                    os.close(staging_fd)

        merged_paths, conflict_paths, parent_ver, parent_manifest, did_mutate = await asyncio.to_thread(_commit_all)

    if did_mutate and merged_paths and child_dir is not None and child_dir.is_dir() and not child_dir.is_symlink():
        with suppress(OSError):
            await asyncio.to_thread(_write_fork_manifest_sync, child_dir.resolve(), updated_manifest)

    return IsolatedWorkspaceCommitResult(
        run_id=run_id,
        parent_run_id=parent_run_id,
        committed_paths=tuple(merged_paths),
        conflict_paths=tuple(conflict_paths),
        skipped_paths=tuple(sorted(set(skipped))),
        parent_version=parent_ver,
        parent_manifest_sha256=parent_manifest,
        committed=bool(did_mutate and (merged_paths or conflict_paths)),
        artifact_ids=tuple(artifact_ids),
        merge_status="merged",
    )


async def commit_deliverable_blobs_to_parent_workspace(
    *,
    run_id: str,
    parent_run_id: str | None,
    parent_scope_key: str,
    parent_dir: Path,
    child_dir: Path | None,
    thread_id: str,
    lock_registry: WorkspacePathLockRegistry,
    deliverables: Sequence[CommittedDeliverableBlob],
    skipped_paths: Sequence[str] = (),
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_parent_ledger_version: int | None = None,
    expected_parent_manifest_sha256: str | None = None,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> IsolatedWorkspaceCommitResult:
    """以不可变 READY Artifact 对象存储为唯一内容真相源，流式核验 SHA-256 后原子落盘至父工作区。

    幂等性与状态机由数据库 WorkspaceMergeIntent 唯一承载（不再维护磁盘 JSON WAL 或环形回执）。
    """
    skipped = list(skipped_paths)
    normalized_blobs: list[CommittedDeliverableBlob] = []
    seen_rels: set[str] = set()
    batch_total_bytes = 0
    for blob in deliverables:
        try:
            clean_rel = normalize_workspace_relpath(blob.source_path, allow_root=False, strip_prefix=True)
        except ValueError:
            skipped.append(blob.source_path)
            continue
        if clean_rel in seen_rels:
            continue
        seen_rels.add(clean_rel)
        expected_size = int(blob.byte_size)
        if expected_size <= 0 or expected_size > max_workspace_bytes:
            raise BlobIntegrityError(f"交付物 {clean_rel} 大小超出允许范围（{expected_size} B）")
        batch_total_bytes += expected_size
        normalized_blobs.append(
            CommittedDeliverableBlob(
                artifact_id=blob.artifact_id,
                source_path=clean_rel,
                storage_key=blob.storage_key,
                sha256=blob.sha256,
                byte_size=expected_size,
            )
        )

    if len(normalized_blobs) > max_workspace_files:
        raise WorkspaceQuotaExceededError(f"单批交付文件数量超过工作区文件数上限（{max_workspace_files}）")
    if batch_total_bytes > max_workspace_bytes:
        raise WorkspaceQuotaExceededError(f"单批交付总大小超过工作区容量上限（{max_workspace_bytes} B）")
    if not normalized_blobs:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id,
            parent_run_id=parent_run_id,
            committed_paths=(),
            conflict_paths=(),
            skipped_paths=tuple(sorted(set(skipped))),
            committed=False,
            artifact_ids=(),
            merge_status="merged",
        )

    manifest: dict[str, dict[str, int | str]] = {}
    if child_dir is not None and child_dir.is_dir() and not child_dir.is_symlink():
        manifest = await asyncio.to_thread(_load_fork_manifest_sync, child_dir.resolve())

    staging_dir, staging_dir_name, staging_lock_fd = await asyncio.to_thread(_prepare_merge_staging_dir_sync, parent_dir)
    try:
        staged_entries: list[_StagedDeliverableFile] = []
        committed_artifact_ids: list[str] = []
        for idx, blob in enumerate(normalized_blobs, start=1):
            staged_entry = await _stream_verified_deliverable_blob_to_staging(
                blob,
                staging_dir=staging_dir,
                staged_name=f"blob-{idx:04d}-{uuid4().hex[:8]}.part",
                max_bytes=max_workspace_bytes,
                artifact_settings=artifact_settings,
            )
            staged_entries.append(staged_entry)
            committed_artifact_ids.append(blob.artifact_id)

        return await _commit_staged_entries_to_parent_workspace(
            run_id=run_id,
            parent_run_id=parent_run_id,
            parent_scope_key=parent_scope_key,
            parent_dir=parent_dir,
            child_dir=child_dir,
            staging_dir_name=staging_dir_name,
            thread_id=thread_id,
            lock_registry=lock_registry,
            manifest=manifest,
            staged_entries=staged_entries,
            skipped=skipped,
            artifact_ids=committed_artifact_ids,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            expected_parent_ledger_version=expected_parent_ledger_version,
            expected_parent_manifest_sha256=expected_parent_manifest_sha256,
            max_workspace_bytes=max_workspace_bytes,
            max_workspace_files=max_workspace_files,
        )
    finally:
        await asyncio.to_thread(_cleanup_merge_staging_dir_sync, staging_dir, staging_lock_fd)


__all__ = [
    "FORK_MANIFEST_FILENAME",
    "MERGE_STAGING_LOCK_FILENAME",
    "MERGE_STALE_SECONDS",
    "WORKSPACE_LOCK_FILENAME",
    "WORKSPACE_META_FILENAME",
    "LocalPosixWorkspaceStorage",
    "LocalWorkspaceStorageAdapter",
    "StorageRoot",
    "WorkspacePathLockRegistry",
    "WorkspaceStorage",
    "WorkspaceSyncResult",
    "commit_deliverable_blobs_to_parent_workspace",
    "compute_workspace_manifest_sync",
    "fork_workspace_from_parent",
    "list_local_skill_dir_sync",
    "open_local_skill_file_sync",
    "read_workspace_commit_snapshot_sync",
    "read_workspace_meta_sync",
    "stat_local_skill_entry_sync",
    "sweep_stale_merge_staging_dirs_sync",
    "sync_workspace_meta_sync",
]
