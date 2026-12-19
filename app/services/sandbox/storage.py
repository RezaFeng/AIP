# -*- coding: utf-8 -*-
"""受控本地 POSIX 工作区存储平面（零容器文件 I/O、同路径写锁与 Fork-from-Parent 隔离合并）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
from typing import Any
from uuid import uuid4

from loguru import logger
from pydantic_ai.workspaces import FileEntry

from app.services.sandbox.contract import (
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    WorkspaceCommitResult,
    WorkspaceVersionConflictError,
    current_sandbox_node_id,
    normalize_skill_relpath,
    normalize_workspace_relpath,
)

_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0)
_READ_FLAGS = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
_WRITE_EXCL_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
_FICLONE = 0x40049409  # Linux ioctl(FICLONE) CoW reflink
_COPY_CHUNK_BYTES = 65536

FORK_MANIFEST_FILENAME = ".yp-fork-manifest.json"
WORKSPACE_META_FILENAME = ".yp-workspace-meta.json"
WORKSPACE_LOCK_FILENAME = ".yp-workspace.lock"
_CONFLICT_TAG_RE = re.compile(r"[^a-zA-Z0-9_-]")


class WorkspacePathLockRegistry:
    """进程内按 (scope_key, normalized_rel_path) 引用计数的异步写锁注册表，最后一个持有者退出后自动回收键。"""

    def __init__(self) -> None:
        self._locks: dict[tuple[str, str], tuple[asyncio.Lock, int]] = {}

    @asynccontextmanager
    async def acquire(self, scope_key: str, rel_path: str) -> AsyncGenerator[None, None]:
        key = (scope_key, rel_path.strip("/"))
        lock, refs = self._locks.get(key, (None, 0))
        if lock is None:
            lock = asyncio.Lock()
        self._locks[key] = (lock, refs + 1)
        try:
            async with lock:
                yield
        finally:
            cur = self._locks.get(key)
            if cur is not None:
                cur_lock, cur_refs = cur
                if cur_refs <= 1:
                    self._locks.pop(key, None)
                else:
                    self._locks[key] = (cur_lock, cur_refs - 1)

    @asynccontextmanager
    async def acquire_many(self, scope_key: str, rel_paths: Sequence[str]) -> AsyncGenerator[None, None]:
        """按字典序依次获取多个路径锁，避免并发 move/merge 产生死锁。"""
        unique_keys = sorted({(scope_key, p.strip("/")) for p in rel_paths})
        acquired_locks: list[tuple[tuple[str, str], asyncio.Lock]] = []
        try:
            for key in unique_keys:
                lock, refs = self._locks.get(key, (None, 0))
                if lock is None:
                    lock = asyncio.Lock()
                self._locks[key] = (lock, refs + 1)
                acquired_locks.append((key, lock))
            entered: list[asyncio.Lock] = []
            try:
                for _, lock in acquired_locks:
                    await lock.acquire()
                    entered.append(lock)
                yield
            finally:
                for lock in reversed(entered):
                    lock.release()
        finally:
            for key, _ in reversed(acquired_locks):
                cur = self._locks.get(key)
                if cur is not None:
                    cur_lock, cur_refs = cur
                    if cur_refs <= 1:
                        self._locks.pop(key, None)
                    else:
                        self._locks[key] = (cur_lock, cur_refs - 1)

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
    """跨进程文件排他锁，保护工作区基础版本检查、原子提交与多进程并发写。"""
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


def read_workspace_meta_sync(workspace_dir: Path) -> dict[str, Any]:
    """读取工作区已提交版本元数据（不存在时返回 version=0 默认结构）。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return {"version": 0, "node_id": None, "manifest_sha256": "", "output_paths": []}
    meta_path = workspace_dir.resolve() / WORKSPACE_META_FILENAME
    if not meta_path.is_file() or meta_path.is_symlink():
        return {"version": 0, "node_id": None, "manifest_sha256": "", "output_paths": []}
    try:
        raw = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"version": 0, "node_id": None, "manifest_sha256": "", "output_paths": []}
    if not isinstance(raw, dict):
        return {"version": 0, "node_id": None, "manifest_sha256": "", "output_paths": []}
    raw_outputs = raw.get("output_paths")
    outputs = [str(p) for p in raw_outputs if isinstance(p, str)] if isinstance(raw_outputs, list) else []
    return {
        "version": max(0, int(raw.get("version") or 0)),
        "node_id": str(raw["node_id"]) if raw.get("node_id") else None,
        "manifest_sha256": str(raw.get("manifest_sha256") or ""),
        "output_paths": sorted(set(outputs)),
    }


def _write_workspace_meta_sync(ws_root: Path, meta: dict[str, Any]) -> None:
    encoded = json.dumps(meta, ensure_ascii=False, sort_keys=True).encode("utf-8")
    root_fd = os.open(os.fspath(ws_root), _DIR_FLAGS)
    try:
        tmp_name = f".yp-tmp-meta-{uuid4().hex}"
        tmp_fd = os.open(tmp_name, _WRITE_EXCL_FLAGS, 0o644, dir_fd=root_fd)
        try:
            with os.fdopen(tmp_fd, "wb") as stream:
                tmp_fd = -1
                stream.write(encoded)
                stream.flush()
                os.fchmod(stream.fileno(), 0o644)
            os.replace(tmp_name, WORKSPACE_META_FILENAME, src_dir_fd=root_fd, dst_dir_fd=root_fd)
        except BaseException:
            if tmp_fd >= 0:
                os.close(tmp_fd)
            with suppress(OSError):
                os.unlink(tmp_name, dir_fd=root_fd)
            raise
    finally:
        os.close(root_fd)


def compute_workspace_manifest_sync(workspace_dir: Path) -> tuple[str, tuple[str, ...]]:
    """计算工作区全部常规文件的确定性内容清单 SHA-256 及 /workspace/output 路径列表。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return hashlib.sha256(b"").hexdigest(), ()
    ws_root = workspace_dir.resolve()
    digest = hashlib.sha256()
    output_paths: list[str] = []
    entries: list[tuple[str, str, int]] = []
    for dirpath, dirnames, filenames in os.walk(ws_root, followlinks=False):
        dirnames[:] = [
            d
            for d in sorted(dirnames)
            if not d.startswith(".yp-") and d != ".pydantic-ai-harness" and not os.path.islink(os.path.join(dirpath, d))
        ]
        for fname in sorted(filenames):
            if fname.startswith(".yp-"):
                continue
            full = Path(dirpath) / fname
            if full.is_symlink():
                continue
            rel = full.relative_to(ws_root).as_posix()
            try:
                clean_rel = normalize_workspace_relpath(rel, allow_root=False, strip_prefix=False)
            except ValueError:
                continue
            loaded = _read_file_hash_and_bytes_sync(ws_root, clean_rel)
            if loaded is None:
                continue
            file_sha, data = loaded
            entries.append((clean_rel, file_sha, len(data)))
            if clean_rel.startswith("output/"):
                output_paths.append(clean_rel)
    for rel, file_sha, size in sorted(entries):
        digest.update(f"{rel}:{size}:{file_sha}\n".encode("utf-8"))
    return digest.hexdigest(), tuple(sorted(set(output_paths)))


def _assert_expected_base_version(meta: dict[str, Any], expected_base_version: int | None) -> int:
    actual = max(0, int(meta.get("version") or 0))
    if expected_base_version is not None and actual != expected_base_version:
        raise WorkspaceVersionConflictError(
            f"工作区基础版本冲突：期望版本 v{expected_base_version}，当前已提交版本为 v{actual}",
            expected_version=expected_base_version,
            actual_version=actual,
        )
    return actual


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
    meta: dict[str, Any],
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
    updated = {
        "version": next_version,
        "node_id": node_id or meta.get("node_id") or current_sandbox_node_id(),
        # 未经 commit 的内容变更必须清空旧 manifest_sha256，防止旧摘要冒充新版本
        "manifest_sha256": "",
        "output_paths": sorted(outputs),
    }
    _write_workspace_meta_sync(ws_root, updated)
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


def _scan_workspace_quota_sync(base: Path) -> tuple[int, int]:
    if not base.is_dir() or base.is_symlink():
        return 0, 0
    count = 0
    total = 0
    for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
        dirnames[:] = [
            d
            for d in sorted(dirnames)
            if not d.startswith(".yp-") and not os.path.islink(os.path.join(dirpath, d))
        ]
        for fname in sorted(filenames):
            if fname.startswith(".yp-"):
                continue
            full = os.path.join(dirpath, fname)
            if os.path.islink(full):
                continue
            try:
                st = os.lstat(full)
            except FileNotFoundError:
                continue
            if stat.S_ISREG(st.st_mode):
                count += 1
                total += int(st.st_size)
    return count, total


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
    dir_parts, leaf = parts[:-1], parts[-1]
    parent_fd = _open_dir_nofollow(ws_root, dir_parts, create=True)
    try:
        exists = False
        existing_size = 0
        try:
            st = os.lstat(leaf, dir_fd=parent_fd)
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

        file_count, total_bytes = _scan_workspace_quota_sync(ws_root)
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
            os.replace(tmp_name, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            return final_size
        except BaseException:
            if tmp_fd >= 0:
                os.close(tmp_fd)
            with suppress(OSError):
                os.unlink(tmp_name, dir_fd=parent_fd)
            raise
    finally:
        os.close(parent_fd)


class LocalPosixWorkspaceStorage:
    """基于 O_NOFOLLOW + 目录句柄逐级遍历 + mkstemp/os.replace 原子替换的零容器工作区存储平面。"""

    def __init__(
        self,
        *,
        scope_key: str,
        workspace_dir: Path,
        max_workspace_bytes: int,
        max_workspace_files: int,
        lock_registry: WorkspacePathLockRegistry,
    ) -> None:
        self._scope_key = scope_key
        self._workspace_dir = workspace_dir
        self._max_workspace_bytes = max(1, int(max_workspace_bytes))
        self._max_workspace_files = max(1, int(max_workspace_files))
        self._lock_registry = lock_registry

    @property
    def workspace_dir(self) -> Path:
        return self._workspace_dir

    def _stat_sync(self, clean_rel: str) -> FileEntry:
        if not clean_rel:
            if self._workspace_dir.is_symlink():
                raise ValueError("工作区根目录不允许为符号链接")
            return FileEntry(name="workspace", path="/workspace", is_dir=True, size=None)
        if self._workspace_dir.is_symlink():
            raise ValueError("工作区根目录不允许为符号链接")
        if not self._workspace_dir.exists():
            raise FileNotFoundError(f"/workspace/{clean_rel}")
        ws_root = self._workspace_dir.resolve()
        parts = clean_rel.split("/")
        dir_parts, leaf = parts[:-1], parts[-1]
        try:
            parent_fd = _open_dir_nofollow(ws_root, dir_parts, create=False)
        except (FileNotFoundError, NotADirectoryError):
            raise FileNotFoundError(f"/workspace/{clean_rel}") from None
        try:
            try:
                st = os.lstat(leaf, dir_fd=parent_fd)
            except FileNotFoundError:
                raise FileNotFoundError(f"/workspace/{clean_rel}") from None
            if stat.S_ISLNK(st.st_mode):
                raise ValueError(f"不允许访问或操作符号链接路径：{clean_rel}")
            resolved = (ws_root / clean_rel).resolve()
            if not resolved.is_relative_to(ws_root):
                raise ValueError(f"路径超出工作区目录边界：{clean_rel}")
            if stat.S_ISDIR(st.st_mode):
                return FileEntry(
                    name=PurePosixPath(clean_rel).name,
                    path=f"/workspace/{clean_rel}",
                    is_dir=True,
                    size=None,
                )
            if stat.S_ISREG(st.st_mode):
                return FileEntry(
                    name=PurePosixPath(clean_rel).name,
                    path=f"/workspace/{clean_rel}",
                    is_dir=False,
                    size=int(st.st_size),
                )
            raise ValueError(f"目标不是常规文件或目录：{clean_rel}")
        finally:
            os.close(parent_fd)

    async def exists(self, rel_path: str) -> bool:
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)
        if not clean:
            return True

        def _do() -> bool:
            try:
                self._stat_sync(clean)
                return True
            except FileNotFoundError:
                return False

        return await asyncio.to_thread(_do)

    async def stat(self, rel_path: str) -> FileEntry:
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)
        return await asyncio.to_thread(self._stat_sync, clean)

    async def list_dir(self, rel_path: str) -> list[FileEntry]:
        clean = normalize_workspace_relpath(rel_path, allow_root=True, strip_prefix=True)

        def _do() -> list[FileEntry]:
            if self._workspace_dir.is_symlink():
                raise ValueError("工作区根目录不允许为符号链接")
            if not self._workspace_dir.exists():
                if not clean:
                    return []
                raise FileNotFoundError(f"/workspace/{clean}")
            ws_root = self._workspace_dir.resolve()
            parts = clean.split("/") if clean else []
            try:
                dir_fd = _open_dir_nofollow(ws_root, parts, create=False)
            except FileNotFoundError:
                if not clean:
                    return []
                raise FileNotFoundError(f"/workspace/{clean}") from None
            except NotADirectoryError:
                raise NotADirectoryError(f"/workspace/{clean}") from None
            try:
                entries: list[FileEntry] = []
                with os.scandir(dir_fd) as scan:
                    for item in scan:
                        name = item.name
                        if not name or name.startswith(".yp-") or name == ".pydantic-ai-harness":
                            continue
                        try:
                            st = os.lstat(name, dir_fd=dir_fd)
                        except FileNotFoundError:
                            continue
                        if stat.S_ISLNK(st.st_mode):
                            continue
                        child_rel = f"{clean}/{name}" if clean else name
                        if stat.S_ISDIR(st.st_mode):
                            entries.append(FileEntry(name=name, path=f"/workspace/{child_rel}", is_dir=True, size=None))
                        elif stat.S_ISREG(st.st_mode):
                            entries.append(
                                FileEntry(name=name, path=f"/workspace/{child_rel}", is_dir=False, size=int(st.st_size))
                            )
                entries.sort(key=lambda e: e.name)
                return entries
            finally:
                os.close(dir_fd)

        return await asyncio.to_thread(_do)

    def _open_leaf_read_sync(self, clean_rel: str, *, max_bytes: int | None) -> tuple[int, Path, os.stat_result]:
        if self._workspace_dir.is_symlink():
            raise ValueError("工作区根目录不允许为符号链接")
        if not self._workspace_dir.exists():
            raise FileNotFoundError(f"/workspace/{clean_rel}")
        ws_root = self._workspace_dir.resolve()
        parts = clean_rel.split("/")
        dir_parts, leaf = parts[:-1], parts[-1]
        try:
            parent_fd = _open_dir_nofollow(ws_root, dir_parts, create=False)
        except NotADirectoryError:
            raise FileNotFoundError(f"/workspace/{clean_rel}") from None
        try:
            try:
                leaf_fd = os.open(leaf, _READ_FLAGS, dir_fd=parent_fd)
            except FileNotFoundError:
                raise FileNotFoundError(f"/workspace/{clean_rel}") from None
            except PermissionError:
                raise
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise ValueError(f"不允许访问或操作符号链接路径：{clean_rel}") from None
                if exc.errno == errno.EISDIR:
                    raise IsADirectoryError(f"/workspace/{clean_rel}") from None
                raise
        finally:
            os.close(parent_fd)
        try:
            st = os.fstat(leaf_fd)
            if stat.S_ISDIR(st.st_mode):
                raise IsADirectoryError(f"/workspace/{clean_rel}")
            if not stat.S_ISREG(st.st_mode):
                raise ValueError(f"目标不是常规文件：{clean_rel}")
            if max_bytes is not None and st.st_size > max_bytes:
                raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{clean_rel}")
            resolved = (ws_root / clean_rel).resolve()
            if not resolved.is_relative_to(ws_root):
                raise ValueError(f"路径超出工作区目录边界：{clean_rel}")
            return leaf_fd, resolved, st
        except BaseException:
            os.close(leaf_fd)
            raise

    async def read_bytes(self, rel_path: str, *, max_bytes: int | None = None) -> bytes:
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)

        def _do() -> bytes:
            leaf_fd, _, _ = self._open_leaf_read_sync(clean, max_bytes=max_bytes)
            with os.fdopen(leaf_fd, "rb") as stream:
                if max_bytes is not None:
                    data = stream.read(max_bytes + 1)
                    if len(data) > max_bytes:
                        raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{clean}")
                    return data
                return stream.read()

        return await asyncio.to_thread(_do)

    @asynccontextmanager
    async def open_readable_file(self, rel_path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)

        def _probe() -> Path:
            leaf_fd, resolved, _ = self._open_leaf_read_sync(clean, max_bytes=max_bytes)
            os.close(leaf_fd)
            return resolved

        resolved = await asyncio.to_thread(_probe)
        yield resolved

    async def read_metadata(self) -> dict[str, Any]:
        return await asyncio.to_thread(read_workspace_meta_sync, self._workspace_dir)

    async def read_version(self) -> int:
        meta = await self.read_metadata()
        return int(meta["version"])

    async def commit(
        self,
        *,
        expected_base_version: int | None = None,
        node_id: str | None = None,
    ) -> WorkspaceCommitResult:
        """在跨进程排他锁下检查基础版本、计算确定性内容清单摘要并推进已提交版本号。"""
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
        expected_base_version: int | None = None,
    ) -> int:
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)
        async with self._lock_registry.acquire(self._scope_key, clean):

            def _do() -> int:
                ws_root = _ensure_workspace_root_sync(self._workspace_dir)
                with _workspace_exclusive_flock(ws_root):
                    meta = read_workspace_meta_sync(ws_root)
                    _assert_expected_base_version(meta, expected_base_version)
                    size = _atomic_write_in_dir_sync(
                        ws_root,
                        clean,
                        data,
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
                    dir_parts, leaf = parts[:-1], parts[-1]
                    try:
                        parent_fd = _open_dir_nofollow(ws_root, dir_parts, create=False)
                    except (FileNotFoundError, NotADirectoryError):
                        raise FileNotFoundError(f"/workspace/{clean}") from None
                    try:
                        try:
                            st = os.lstat(leaf, dir_fd=parent_fd)
                        except FileNotFoundError:
                            raise FileNotFoundError(f"/workspace/{clean}") from None
                        if stat.S_ISLNK(st.st_mode):
                            raise ValueError(f"不允许删除符号链接路径：{clean}")
                        if stat.S_ISDIR(st.st_mode):
                            _remove_dir_recursive_nofollow_sync(parent_fd, leaf)
                        elif stat.S_ISREG(st.st_mode):
                            os.unlink(leaf, dir_fd=parent_fd)
                        else:
                            raise ValueError(f"目标不是常规文件：{clean}")
                    finally:
                        os.close(parent_fd)
                    _bump_workspace_meta_after_mutation(ws_root, meta, removed_prefix=clean)

            await asyncio.to_thread(_do)

    async def move(
        self,
        src_rel: str,
        dst_rel: str,
        *,
        overwrite: bool = True,
        expected_base_version: int | None = None,
    ) -> int:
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
                    src_parts = src_clean.split("/")
                    dst_parts = dst_clean.split("/")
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
                            try:
                                dst_st = os.lstat(dst_parts[-1], dir_fd=dst_parent_fd)
                                if stat.S_ISLNK(dst_st.st_mode):
                                    raise ValueError(f"不允许覆盖符号链接路径：{dst_clean}")
                                if stat.S_ISDIR(dst_st.st_mode):
                                    raise ValueError(f"目标路径已存在同名目录：{dst_clean}")
                                if not overwrite:
                                    raise ValueError(f"目标文件已存在：{dst_clean}")
                            except FileNotFoundError:
                                pass
                            os.replace(
                                src_parts[-1],
                                dst_parts[-1],
                                src_dir_fd=src_parent_fd,
                                dst_dir_fd=dst_parent_fd,
                            )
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


# ── 只读本地目录（/skills CAS 挂载卷）O_NOFOLLOW 辅助原语 ──


def stat_local_skill_entry_sync(mount_dir: Path, skill_name: str, sub_rel: str) -> FileEntry | None:
    if mount_dir.is_symlink() or not mount_dir.is_dir():
        return None
    if not sub_rel:
        return FileEntry(name=skill_name, path=f"/skills/{skill_name}", is_dir=True, size=None)
    clean_sub = normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False)
    base = mount_dir.resolve()
    parts = clean_sub.split("/")
    try:
        parent_fd = _open_dir_nofollow(base, parts[:-1], create=False)
    except (FileNotFoundError, NotADirectoryError):
        return None
    try:
        try:
            st = os.lstat(parts[-1], dir_fd=parent_fd)
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(st.st_mode):
            raise ValueError(f"不允许访问符号链接技能路径：{skill_name}/{clean_sub}")
        resolved = (base / clean_sub).resolve()
        if not resolved.is_relative_to(base):
            raise ValueError(f"路径超出 /skills 允许边界：{skill_name}/{clean_sub}")
        if stat.S_ISDIR(st.st_mode):
            return FileEntry(name=parts[-1], path=f"/skills/{skill_name}/{clean_sub}", is_dir=True, size=None)
        if stat.S_ISREG(st.st_mode):
            return FileEntry(
                name=parts[-1],
                path=f"/skills/{skill_name}/{clean_sub}",
                is_dir=False,
                size=int(st.st_size),
            )
        return None
    finally:
        os.close(parent_fd)


def list_local_skill_dir_sync(mount_dir: Path, skill_name: str, sub_rel: str) -> list[FileEntry]:
    if mount_dir.is_symlink() or not mount_dir.is_dir():
        raise FileNotFoundError(f"/skills/{skill_name}/{sub_rel}".rstrip("/"))
    base = mount_dir.resolve()
    parts = normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False).split("/") if sub_rel else []
    try:
        dir_fd = _open_dir_nofollow(base, parts, create=False)
    except FileNotFoundError:
        raise FileNotFoundError(f"/skills/{skill_name}/{sub_rel}".rstrip("/")) from None
    except NotADirectoryError:
        raise NotADirectoryError(f"/skills/{skill_name}/{sub_rel}".rstrip("/")) from None
    try:
        entries: list[FileEntry] = []
        with os.scandir(dir_fd) as scan:
            for item in scan:
                name = item.name
                if not name or name.startswith("."):
                    continue
                try:
                    st = os.lstat(name, dir_fd=dir_fd)
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(st.st_mode):
                    continue
                child_rel = f"{sub_rel}/{name}" if sub_rel else name
                if stat.S_ISDIR(st.st_mode):
                    entries.append(FileEntry(name=name, path=f"/skills/{skill_name}/{child_rel}", is_dir=True, size=None))
                elif stat.S_ISREG(st.st_mode):
                    entries.append(
                        FileEntry(
                            name=name,
                            path=f"/skills/{skill_name}/{child_rel}",
                            is_dir=False,
                            size=int(st.st_size),
                        )
                    )
        entries.sort(key=lambda e: e.name)
        return entries
    finally:
        os.close(dir_fd)


def open_local_skill_file_sync(
    mount_dir: Path,
    skill_name: str,
    sub_rel: str,
    *,
    max_bytes: int | None = None,
) -> tuple[int, Path]:
    if mount_dir.is_symlink() or not mount_dir.is_dir():
        raise FileNotFoundError(f"/skills/{skill_name}/{sub_rel}")
    clean_sub = normalize_skill_relpath(sub_rel, allow_root=False, strip_prefix=False)
    base = mount_dir.resolve()
    parts = clean_sub.split("/")
    try:
        parent_fd = _open_dir_nofollow(base, parts[:-1], create=False)
    except (FileNotFoundError, NotADirectoryError):
        raise FileNotFoundError(f"/skills/{skill_name}/{clean_sub}") from None
    try:
        try:
            leaf_fd = os.open(parts[-1], _READ_FLAGS, dir_fd=parent_fd)
        except FileNotFoundError:
            raise FileNotFoundError(f"/skills/{skill_name}/{clean_sub}") from None
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError(f"不允许访问符号链接技能路径：{skill_name}/{clean_sub}") from None
            if exc.errno == errno.EISDIR:
                raise IsADirectoryError(f"/skills/{skill_name}/{clean_sub}") from None
            raise
    finally:
        os.close(parent_fd)
    try:
        st = os.fstat(leaf_fd)
        if stat.S_ISDIR(st.st_mode):
            raise IsADirectoryError(f"/skills/{skill_name}/{clean_sub}")
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"目标不是常规文件：/skills/{skill_name}/{clean_sub}")
        if max_bytes is not None and st.st_size > max_bytes:
            raise ValueError(f"技能文件超过大小上限（{max_bytes} B）：{skill_name}/{clean_sub}")
        resolved = (base / clean_sub).resolve()
        if not resolved.is_relative_to(base):
            raise ValueError(f"路径超出 /skills 允许边界：{skill_name}/{clean_sub}")
        return leaf_fd, resolved
    except BaseException:
        os.close(leaf_fd)
        raise


# ── Fork-from-Parent 与 isolated 终态增量回流 ──


def _hash_fd_sync(fd: int) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    os.lseek(fd, 0, os.SEEK_SET)
    while True:
        chunk = os.read(fd, _COPY_CHUNK_BYTES)
        if not chunk:
            break
        digest.update(chunk)
        total += len(chunk)
    return digest.hexdigest(), total


def _copy_fd_with_reflink_sync(src_fd: int, dst_fd: int) -> tuple[str, int]:
    """优先使用 Linux FICLONE 写时复制克隆，不支持的文件系统回退至流式分块拷贝，并返回 (sha256, bytes)。"""
    try:
        fcntl.ioctl(dst_fd, _FICLONE, src_fd)
        return _hash_fd_sync(src_fd)
    except OSError:
        digest = hashlib.sha256()
        total = 0
        os.lseek(src_fd, 0, os.SEEK_SET)
        while True:
            chunk = os.read(src_fd, _COPY_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            total += len(chunk)
            view = memoryview(chunk)
            written = 0
            while written < len(view):
                written += os.write(dst_fd, view[written:])
        return digest.hexdigest(), total


def _write_fork_manifest_sync(child_root: Path, manifest: dict[str, dict[str, int | str]]) -> None:
    encoded = json.dumps(manifest, ensure_ascii=False, sort_keys=True).encode("utf-8")
    root_fd = os.open(os.fspath(child_root), _DIR_FLAGS)
    try:
        tmp_name = f".yp-tmp-manifest-{uuid4().hex}"
        tmp_fd = os.open(tmp_name, _WRITE_EXCL_FLAGS, 0o644, dir_fd=root_fd)
        try:
            with os.fdopen(tmp_fd, "wb") as stream:
                tmp_fd = -1
                stream.write(encoded)
                stream.flush()
                os.fchmod(stream.fileno(), 0o644)
            os.replace(tmp_name, FORK_MANIFEST_FILENAME, src_dir_fd=root_fd, dst_dir_fd=root_fd)
        except BaseException:
            if tmp_fd >= 0:
                os.close(tmp_fd)
            with suppress(OSError):
                os.unlink(tmp_name, dir_fd=root_fd)
            raise
    finally:
        os.close(root_fd)


def _load_fork_manifest_sync(child_root: Path) -> dict[str, dict[str, int | str]]:
    manifest_path = child_root / FORK_MANIFEST_FILENAME
    if not manifest_path.is_file() or manifest_path.is_symlink():
        return {}
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    result: dict[str, dict[str, int | str]] = {}
    for key, val in raw.items():
        if isinstance(key, str) and isinstance(val, dict):
            result[key] = val
    return result


async def fork_workspace_from_parent(
    *,
    parent_dir: Path,
    child_dir: Path,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
) -> dict[str, dict[str, int | str]]:
    """以 O_NOFOLLOW 从父会话工作区做 CoW/安全基线克隆并写入 .yp-fork-manifest.json（幂等）。"""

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
        for dirpath, dirnames, filenames in os.walk(parent_root, followlinks=False):
            dirnames[:] = [
                d
                for d in sorted(dirnames)
                if not d.startswith(".yp-") and d != ".pydantic-ai-harness" and not os.path.islink(os.path.join(dirpath, d))
            ]
            for fname in sorted(filenames):
                if fname.startswith(".yp-"):
                    continue
                full = Path(dirpath) / fname
                if full.is_symlink():
                    continue
                rel = full.relative_to(parent_root).as_posix()
                try:
                    clean_rel = normalize_workspace_relpath(rel, allow_root=False, strip_prefix=False)
                except ValueError:
                    continue
                parts = clean_rel.split("/")
                try:
                    src_parent_fd = _open_dir_nofollow(parent_root, parts[:-1], create=False)
                except (FileNotFoundError, NotADirectoryError, ValueError):
                    continue
                try:
                    try:
                        src_fd = os.open(parts[-1], _READ_FLAGS, dir_fd=src_parent_fd)
                    except OSError:
                        continue
                finally:
                    os.close(src_parent_fd)

                try:
                    src_st = os.fstat(src_fd)
                    if not stat.S_ISREG(src_st.st_mode):
                        continue
                    file_count += 1
                    total_bytes += int(src_st.st_size)
                    if file_count > max_workspace_files or total_bytes > max_workspace_bytes:
                        raise ValueError("父工作区基线克隆超出文件数量或容量上限")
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


def _read_file_hash_and_bytes_sync(root: Path, clean_rel: str) -> tuple[str, bytes] | None:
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
        with os.fdopen(fd, "rb") as stream:
            fd = -1
            data = stream.read()
        return hashlib.sha256(data).hexdigest(), data
    finally:
        if fd >= 0:
            os.close(fd)


def _scan_child_changes_sync(child_dir: Path) -> tuple[dict[str, dict[str, int | str]], list[tuple[str, str, bytes]]]:
    if child_dir.is_symlink() or not child_dir.is_dir():
        return {}, []
    child_root = child_dir.resolve()
    manifest = _load_fork_manifest_sync(child_root)
    changes: list[tuple[str, str, bytes]] = []
    for dirpath, dirnames, filenames in os.walk(child_root, followlinks=False):
        dirnames[:] = [
            d
            for d in sorted(dirnames)
            if not d.startswith(".yp-") and d != ".pydantic-ai-harness" and not os.path.islink(os.path.join(dirpath, d))
        ]
        for fname in sorted(filenames):
            if fname.startswith(".yp-"):
                continue
            full = Path(dirpath) / fname
            if full.is_symlink():
                continue
            rel = full.relative_to(child_root).as_posix()
            try:
                clean_rel = normalize_workspace_relpath(rel, allow_root=False, strip_prefix=False)
            except ValueError:
                continue
            loaded = _read_file_hash_and_bytes_sync(child_root, clean_rel)
            if loaded is None:
                continue
            sha_hex, data = loaded
            base_entry = manifest.get(clean_rel)
            if base_entry is not None and base_entry.get("sha256") == sha_hex:
                continue
            changes.append((clean_rel, sha_hex, data))
    return manifest, changes


async def sync_isolated_workspace_to_parent(
    *,
    parent_scope_key: str,
    parent_dir: Path,
    child_dir: Path,
    thread_id: str,
    lock_registry: WorkspacePathLockRegistry,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
) -> WorkspaceSyncResult:
    """将 isolated 子代理工作区相对 .yp-fork-manifest.json 的新增/变更文件原子回流至父工作区（写写冲突另存副本）。"""
    manifest, changes = await asyncio.to_thread(_scan_child_changes_sync, child_dir)
    if not changes:
        return WorkspaceSyncResult(merged_paths=[], conflict_paths=[])

    merged: list[str] = []
    conflicts: list[tuple[str, str]] = []
    safe_tag = _CONFLICT_TAG_RE.sub("", thread_id)[:8] or "sub"
    updated_manifest = dict(manifest)

    for rel, child_sha, data in changes:
        conflict_rel = f"output/conflict-{safe_tag}/{rel}"
        async with lock_registry.acquire_many(parent_scope_key, (rel, conflict_rel)):

            def _apply_one() -> tuple[bool, str]:
                parent_root = _ensure_workspace_root_sync(parent_dir)
                with _workspace_exclusive_flock(parent_root):
                    parent_meta = read_workspace_meta_sync(parent_root)
                    parent_existing = _read_file_hash_and_bytes_sync(parent_root, rel)
                    base_entry = manifest.get(rel)
                    if parent_existing is None:
                        _atomic_write_in_dir_sync(
                            parent_root,
                            rel,
                            data,
                            max_workspace_bytes=max_workspace_bytes,
                            max_workspace_files=max_workspace_files,
                        )
                        _bump_workspace_meta_after_mutation(
                            parent_root,
                            parent_meta,
                            added_output=rel if rel.startswith("output/") else None,
                        )
                        return True, rel
                    parent_sha, _ = parent_existing
                    if parent_sha == child_sha:
                        return True, rel
                    if base_entry is not None and base_entry.get("sha256") == parent_sha:
                        _atomic_write_in_dir_sync(
                            parent_root,
                            rel,
                            data,
                            max_workspace_bytes=max_workspace_bytes,
                            max_workspace_files=max_workspace_files,
                        )
                        _bump_workspace_meta_after_mutation(
                            parent_root,
                            parent_meta,
                            added_output=rel if rel.startswith("output/") else None,
                        )
                        return True, rel
                    _atomic_write_in_dir_sync(
                        parent_root,
                        conflict_rel,
                        data,
                        max_workspace_bytes=max_workspace_bytes,
                        max_workspace_files=max_workspace_files,
                    )
                    _bump_workspace_meta_after_mutation(
                        parent_root,
                        parent_meta,
                        added_output=conflict_rel if conflict_rel.startswith("output/") else None,
                    )
                    return False, conflict_rel

            is_merged, target_rel = await asyncio.to_thread(_apply_one)
            if is_merged:
                merged.append(target_rel)
                updated_manifest[rel] = {"size": len(data), "mtime_ns": 0, "sha256": child_sha}
            else:
                conflicts.append((rel, target_rel))
                logger.warning(
                    "隔离子代理工作区回流写写冲突，已另存冲突副本 parent_scope={} src={} conflict={}",
                    parent_scope_key,
                    rel,
                    target_rel,
                )

    if merged and child_dir.is_dir() and not child_dir.is_symlink():
        with suppress(OSError):
            await asyncio.to_thread(_write_fork_manifest_sync, child_dir.resolve(), updated_manifest)

    return WorkspaceSyncResult(merged_paths=merged, conflict_paths=conflicts)


__all__ = [
    "FORK_MANIFEST_FILENAME",
    "WORKSPACE_LOCK_FILENAME",
    "WORKSPACE_META_FILENAME",
    "LocalPosixWorkspaceStorage",
    "WorkspacePathLockRegistry",
    "WorkspaceSyncResult",
    "compute_workspace_manifest_sync",
    "fork_workspace_from_parent",
    "list_local_skill_dir_sync",
    "open_local_skill_file_sync",
    "read_workspace_meta_sync",
    "stat_local_skill_entry_sync",
    "sync_isolated_workspace_to_parent",
]
