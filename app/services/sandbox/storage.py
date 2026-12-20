# -*- coding: utf-8 -*-
"""受控本地 POSIX 工作区存储平面（零容器文件 I/O、同路径写锁与 Fork-from-Parent 隔离合并）。"""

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
    """统一工作区存储契约（承载目录/文件读写移删、输入与技能只读挂载及快照归档，彻底解耦于纯计算实例 ComputeInstance）。"""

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
MERGE_JOURNAL_FILENAME = ".yp-merge-journal.json"
MERGE_STAGING_LOCK_FILENAME = ".yp-staging.lock"
MERGE_STALE_SECONDS = 120
_MAX_APPLIED_MERGE_INTENTS = 256
_MERGE_STAGING_PREFIXES = (".yp-merge-staging-", ".yp-merge-stage-")
_CONFLICT_TAG_RE = re.compile(r"[^a-zA-Z0-9_-]")


@dataclass(frozen=True, slots=True)
class MergeJournalRecoveryResult:
    """未结清 .yp-merge-journal.json 的磁盘核验与前滚恢复结果。"""

    status: Literal["none", "rolled_forward", "partial"]
    intent_key: str | None = None
    intent_id: str | None = None
    run_id: str | None = None
    parent_run_id: str | None = None
    checkpoint_id: str | None = None
    merge_attempt_token: str | None = None
    base_version: int | None = None
    parent_version: int | None = None
    manifest_sha256: str = ""
    receipt: dict[str, Any] | None = None
    journal: dict[str, Any] | None = None


def canonical_merge_intent_key(run_id: str, checkpoint_id: str | None = None) -> str:
    """生成 (child_run_id, checkpoint_id) 对应的稳定磁盘回执键。"""
    cleaned_run = (run_id or "").strip()
    cleaned_ckpt = (checkpoint_id or "").strip()[:128] or "__completed__"
    return f"{cleaned_run}:{cleaned_ckpt}"


def _sanitize_applied_merge_intents(raw: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(raw, Mapping):
        return {}
    cleaned: dict[str, dict[str, Any]] = {}
    for raw_key, val in raw.items():
        if not isinstance(raw_key, str) or not raw_key.strip() or not isinstance(val, Mapping):
            continue
        raw_merged = val.get("merged_paths")
        merged_paths = [str(p) for p in raw_merged if isinstance(p, str)] if isinstance(raw_merged, list) else []
        raw_conflicts = val.get("conflict_paths")
        conflict_paths: list[list[str]] = []
        if isinstance(raw_conflicts, list):
            for pair in raw_conflicts:
                if isinstance(pair, (list, tuple)) and len(pair) >= 2:
                    conflict_paths.append([str(pair[0]), str(pair[1])])
        raw_skipped = val.get("skipped_paths")
        skipped_paths = [str(p) for p in raw_skipped if isinstance(p, str)] if isinstance(raw_skipped, list) else []
        raw_artifacts = val.get("artifact_ids")
        artifact_ids = [str(a) for a in raw_artifacts if isinstance(a, str)] if isinstance(raw_artifacts, list) else []
        cleaned[raw_key] = {
            "merged_paths": merged_paths,
            "conflict_paths": conflict_paths,
            "skipped_paths": skipped_paths,
            "artifact_ids": artifact_ids,
            "parent_version": max(0, int(val.get("parent_version") or 0)),
            "manifest_sha256": str(val.get("manifest_sha256") or ""),
            "committed": bool(val.get("committed")),
            "recorded_at_ns": max(0, int(val.get("recorded_at_ns") or 0)),
        }
    if len(cleaned) > _MAX_APPLIED_MERGE_INTENTS:
        ordered_keys = sorted(
            cleaned,
            key=lambda k: (int(cleaned[k].get("recorded_at_ns") or 0), k),
        )
        for stale_key in ordered_keys[: len(cleaned) - _MAX_APPLIED_MERGE_INTENTS]:
            cleaned.pop(stale_key, None)
    return cleaned


def _receipt_to_commit_result(
    receipt: Mapping[str, Any],
    *,
    run_id: str,
    parent_run_id: str | None,
    fallback_skipped: Sequence[str] = (),
    fallback_artifact_ids: Sequence[str] = (),
) -> IsolatedWorkspaceCommitResult:
    raw_conflicts = receipt.get("conflict_paths")
    conflicts_tuple = tuple(
        (str(pair[0]), str(pair[1]))
        for pair in (raw_conflicts if isinstance(raw_conflicts, list) else ())
        if isinstance(pair, (list, tuple)) and len(pair) >= 2
    )
    raw_skipped = receipt.get("skipped_paths")
    skipped_tuple = (
        tuple(str(p) for p in raw_skipped if isinstance(p, str))
        if isinstance(raw_skipped, list) and raw_skipped
        else tuple(sorted(set(fallback_skipped)))
    )
    raw_artifacts = receipt.get("artifact_ids")
    artifacts_tuple = (
        tuple(str(a) for a in raw_artifacts if isinstance(a, str))
        if isinstance(raw_artifacts, list) and raw_artifacts
        else tuple(fallback_artifact_ids)
    )
    return IsolatedWorkspaceCommitResult(
        run_id=run_id,
        parent_run_id=parent_run_id,
        committed_paths=tuple(str(p) for p in (receipt.get("merged_paths") or ()) if isinstance(p, str)),
        conflict_paths=conflicts_tuple,
        skipped_paths=skipped_tuple,
        parent_version=int(receipt.get("parent_version") or 0),
        parent_manifest_sha256=str(receipt.get("manifest_sha256") or ""),
        committed=bool(receipt.get("committed")),
        artifact_ids=artifacts_tuple,
        merge_status="merged",
    )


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
    empty: dict[str, Any] = {
        "version": 0,
        "node_id": None,
        "manifest_sha256": "",
        "output_paths": [],
        "applied_merge_intents": {},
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
        "applied_merge_intents": _sanitize_applied_merge_intents(raw.get("applied_merge_intents")),
    }


def _fsync_dir_sync(dir_fd: int) -> None:
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        if exc.errno in (errno.EINVAL, errno.ENOTSUP):
            return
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


def _write_workspace_meta_sync(ws_root: Path, meta: dict[str, Any]) -> None:
    _write_json_atomic_fsync_sync(ws_root, WORKSPACE_META_FILENAME, meta)


def read_merge_journal_sync(workspace_dir: Path) -> dict[str, Any] | None:
    """读取未结清的 .yp-merge-journal.json 预写日志；若损坏或为符号链接则失败关闭抛出 WorkspaceUnrecoverableError。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return None
    journal_path = workspace_dir.resolve() / MERGE_JOURNAL_FILENAME
    if journal_path.is_symlink():
        raise WorkspaceUnrecoverableError("工作区合并预写日志不允许为符号链接")
    if not journal_path.exists():
        return None
    if not journal_path.is_file():
        raise WorkspaceUnrecoverableError("工作区合并预写日志不是常规文件")
    try:
        raw = json.loads(journal_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise WorkspaceUnrecoverableError(f"工作区合并预写日志已损坏，拒绝静默覆盖：{type(exc).__name__}") from None
    if not isinstance(raw, dict):
        raise WorkspaceUnrecoverableError("工作区合并预写日志结构非法")
    intent_key = str(raw.get("intent_key") or "").strip()
    entries = raw.get("entries")
    base_non_target = raw.get("base_non_target_files")
    post_manifest = str(raw.get("post_manifest_sha256") or "").strip()
    if (
        not intent_key
        or not isinstance(entries, list)
        or not entries
        or not isinstance(base_non_target, dict)
        or not post_manifest
    ):
        raise WorkspaceUnrecoverableError("工作区合并预写日志缺少必需字段")
    return raw


def _write_merge_journal_sync(ws_root: Path, journal: Mapping[str, Any]) -> None:
    _write_json_atomic_fsync_sync(ws_root, MERGE_JOURNAL_FILENAME, journal)


def _remove_merge_journal_sync(ws_root: Path) -> None:
    root_fd = os.open(os.fspath(ws_root), _DIR_FLAGS)
    try:
        with suppress(FileNotFoundError):
            os.unlink(MERGE_JOURNAL_FILENAME, dir_fd=root_fd)
        _fsync_dir_sync(root_fd)
    finally:
        os.close(root_fd)


def _compute_manifest_from_file_map(files: Mapping[str, tuple[str, int]]) -> str:
    digest = hashlib.sha256()
    for rel, (file_sha, size) in sorted(files.items()):
        digest.update(f"{rel}:{size}:{file_sha}\n".encode("utf-8"))
    return digest.hexdigest()


def _scan_workspace_files_and_manifest_sync(
    workspace_dir: Path,
) -> tuple[dict[str, tuple[str, int]], str, tuple[str, ...]]:
    """单次扫描工作区全部常规文件，返回 ({rel: (sha256, size)}, manifest_sha256, output_paths)。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return {}, hashlib.sha256(b"").hexdigest(), ()
    ws_root = workspace_dir.resolve()
    files: dict[str, tuple[str, int]] = {}
    output_paths: list[str] = []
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
            loaded = _stream_file_hash_and_size_sync(ws_root, clean_rel)
            if loaded is None:
                continue
            file_sha, byte_len = loaded
            files[clean_rel] = (file_sha, byte_len)
            if clean_rel.startswith("output/"):
                output_paths.append(clean_rel)
    return files, _compute_manifest_from_file_map(files), tuple(sorted(set(output_paths)))


def compute_workspace_manifest_sync(workspace_dir: Path) -> tuple[str, tuple[str, ...]]:
    """计算工作区全部常规文件的确定性内容清单 SHA-256 及 /workspace/output 路径列表。"""
    _, manifest_sha, output_paths = _scan_workspace_files_and_manifest_sync(workspace_dir)
    return manifest_sha, output_paths


def _reconcile_merge_journal_locked(
    ws_root: Path,
    *,
    parent_meta: dict[str, Any],
    committed_ver: int = 0,
    recorded_manifest: str | None = None,
) -> tuple[MergeJournalRecoveryResult, dict[str, Any]]:
    """在已持有 _workspace_exclusive_flock 的前提下核验并前滚未结清的 .yp-merge-journal.json。

    - ① 非 journal 目标路径发生任何变化或出现未授权文件一律抛 WorkspaceUnrecoverableError；
    - ② 所有目标文件已等于 post_sha256 且整体清单等于 post_manifest_sha256 时，直接前滚补写 .yp-workspace-meta.json（版本仅递增一次）并删除 journal；
    - ③ 多文件中途停止（或父任务改写了目标路径）时返回 status='partial' 交由重试合并继续结算。
    """
    journal = read_merge_journal_sync(ws_root)
    if journal is None:
        return MergeJournalRecoveryResult(status="none"), parent_meta

    intent_key = str(journal["intent_key"])
    applied_receipts = _sanitize_applied_merge_intents(parent_meta.get("applied_merge_intents"))
    if intent_key in applied_receipts:
        # 崩溃发生在 .yp-workspace-meta.json 已写入、但 .yp-merge-journal.json 尚未删除的窗口
        _remove_merge_journal_sync(ws_root)
        return MergeJournalRecoveryResult(status="none"), parent_meta

    base_version = max(0, int(journal.get("base_version") or 0))
    base_manifest = str(journal.get("base_manifest_sha256") or "")
    meta_ver = max(0, int(parent_meta.get("version") or 0))
    if meta_ver < base_version:
        raise WorkspaceUnrecoverableError(
            f"工作区版本 v{meta_ver} 落后于合并预写日志基线版本 v{base_version}，拒绝恢复"
        )
    if (
        recorded_manifest
        and base_manifest
        and committed_ver == base_version
        and meta_ver == base_version
        and base_manifest != recorded_manifest
    ):
        raise WorkspaceUnrecoverableError(
            f"合并预写日志基线摘要与账本不匹配（账本={recorded_manifest[:12]}，日志={base_manifest[:12]}）"
        )

    raw_entries = journal["entries"]
    entries: list[dict[str, Any]] = []
    allowed_paths: set[str] = set()
    for item in raw_entries:
        if not isinstance(item, dict):
            raise WorkspaceUnrecoverableError("工作区合并预写日志条目格式非法")
        target_path = str(item.get("target_path") or "").strip()
        source_path = str(item.get("source_path") or "").strip()
        conflict_path = str(item.get("conflict_path") or "").strip()
        post_sha = str(item.get("post_sha256") or "").strip()
        if not target_path or not source_path or not post_sha:
            raise WorkspaceUnrecoverableError("工作区合并预写日志条目缺少目标路径或摘要")
        allowed_paths.add(target_path)
        allowed_paths.add(source_path)
        if conflict_path:
            allowed_paths.add(conflict_path)
        entries.append(item)

    base_non_target_raw = journal["base_non_target_files"]
    base_non_target: dict[str, tuple[str, int]] = {}
    for rel, info in base_non_target_raw.items():
        if not isinstance(rel, str) or not isinstance(info, dict):
            raise WorkspaceUnrecoverableError("工作区合并预写日志非目标基线清单非法")
        sha = str(info.get("sha256") or "").strip()
        size = int(info.get("size") or 0)
        if not sha:
            raise WorkspaceUnrecoverableError(f"工作区合并预写日志基线条目缺少摘要：{rel}")
        base_non_target[rel] = (sha, size)

    current_files, current_manifest_sha, current_outputs = _scan_workspace_files_and_manifest_sync(ws_root)

    # ① 严格校验非 journal 目标路径：任何篡改、缺失或未授权新增文件一律抛 WorkspaceUnrecoverableError
    for rel, expected_pair in base_non_target.items():
        if rel in allowed_paths:
            continue
        actual_pair = current_files.get(rel)
        if actual_pair != expected_pair:
            raise WorkspaceUnrecoverableError(
                f"合并预写日志恢复检测到非目标路径被未授权修改或删除：{rel}"
            )
    for rel in current_files:
        if rel not in allowed_paths and rel not in base_non_target:
            raise WorkspaceUnrecoverableError(
                f"合并预写日志恢复检测到未授权新增文件：{rel}"
            )

    # ② 核验是否所有目标文件已全部落位（替换完成、回执未写崩溃点）-> 直接前滚补写 meta 并删除 journal
    raw_intent_id = journal.get("intent_id")
    intent_id_val = str(raw_intent_id).strip() if isinstance(raw_intent_id, str) and raw_intent_id.strip() else None
    raw_child_run = journal.get("child_run_id") or journal.get("run_id")
    child_run_val = str(raw_child_run).strip() if isinstance(raw_child_run, str) and raw_child_run.strip() else None
    raw_attempt_token = journal.get("merge_attempt_token")
    attempt_token_val = (
        str(raw_attempt_token).strip()
        if isinstance(raw_attempt_token, str) and raw_attempt_token.strip()
        else None
    )
    raw_ckpt = journal.get("checkpoint_id")
    ckpt_val = str(raw_ckpt) if isinstance(raw_ckpt, str) and raw_ckpt else None
    raw_parent_run = journal.get("parent_run_id")
    parent_run_val = str(raw_parent_run) if isinstance(raw_parent_run, str) and raw_parent_run else None

    expected_post_manifest = str(journal.get("manifest_sha256") or journal["post_manifest_sha256"])
    all_post_matched = current_manifest_sha == expected_post_manifest and all(
        current_files.get(str(item["target_path"])) == (str(item["post_sha256"]), int(item.get("post_size") or 0))
        for item in entries
    )
    if all_post_matched:
        mutated = bool(journal.get("mutated", True))
        raw_target_parent_ver = journal.get("parent_version")
        journal_target_version = (
            max(0, int(raw_target_parent_ver))
            if raw_target_parent_ver is not None
            else (base_version + (1 if mutated else 0))
        )
        next_version = max(meta_ver, journal_target_version)
        merged_paths = [str(item["target_path"]) for item in entries if bool(item.get("is_clean", True))]
        conflict_paths = [
            [str(item["source_path"]), str(item["target_path"])]
            for item in entries
            if not bool(item.get("is_clean", True))
        ]
        skipped_paths = [str(p) for p in (journal.get("skipped_paths") or ()) if isinstance(p, str)]
        artifact_ids = [str(a) for a in (journal.get("artifact_ids") or ()) if isinstance(a, str)]
        committed_flag = bool(mutated and (merged_paths or conflict_paths))
        receipt: dict[str, Any] = {
            "merged_paths": merged_paths,
            "conflict_paths": conflict_paths,
            "skipped_paths": sorted(set(skipped_paths)),
            "artifact_ids": artifact_ids,
            "parent_version": next_version,
            "manifest_sha256": current_manifest_sha,
            "committed": committed_flag,
            "recorded_at_ns": time.time_ns(),
        }
        applied_receipts[intent_key] = receipt
        bounded_receipts = _sanitize_applied_merge_intents(applied_receipts)
        updated_meta: dict[str, Any] = {
            "version": next_version,
            "node_id": parent_meta.get("node_id") or current_sandbox_node_id(),
            "manifest_sha256": current_manifest_sha,
            "output_paths": list(current_outputs),
            "applied_merge_intents": bounded_receipts,
        }
        _write_workspace_meta_sync(ws_root, updated_meta)
        _remove_merge_journal_sync(ws_root)
        return (
            MergeJournalRecoveryResult(
                status="rolled_forward",
                intent_key=intent_key,
                intent_id=intent_id_val,
                run_id=child_run_val,
                parent_run_id=parent_run_val,
                checkpoint_id=ckpt_val,
                merge_attempt_token=attempt_token_val,
                base_version=base_version,
                parent_version=next_version,
                manifest_sha256=current_manifest_sha,
                receipt=receipt,
                journal=journal,
            ),
            updated_meta,
        )

    return (
        MergeJournalRecoveryResult(
            status="partial",
            intent_key=intent_key,
            intent_id=intent_id_val,
            run_id=child_run_val,
            parent_run_id=parent_run_val,
            checkpoint_id=ckpt_val,
            merge_attempt_token=attempt_token_val,
            base_version=base_version,
            parent_version=meta_ver,
            manifest_sha256=current_manifest_sha,
            receipt=None,
            journal=journal,
        ),
        parent_meta,
    )


def recover_workspace_merge_journal_sync(
    workspace_dir: Path,
    *,
    committed_ver: int = 0,
    recorded_manifest: str | None = None,
) -> MergeJournalRecoveryResult:
    """在跨进程排他锁下核验并按需前滚未结清的 .yp-merge-journal.json。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return MergeJournalRecoveryResult(status="none")
    ws_root = workspace_dir.resolve()
    with _workspace_exclusive_flock(ws_root):
        meta = read_workspace_meta_sync(ws_root)
        result, _ = _reconcile_merge_journal_locked(
            ws_root,
            parent_meta=meta,
            committed_ver=committed_ver,
            recorded_manifest=recorded_manifest,
        )
        return result


def _assert_expected_base_version(meta: dict[str, Any], expected_base_version: int | None) -> int:
    actual = max(0, int(meta.get("version") or 0))
    if expected_base_version is not None and actual != expected_base_version:
        raise WorkspaceVersionConflictError(
            f"工作区基础版本冲突：期望版本 v{expected_base_version}，当前已提交版本为 v{actual}",
            expected_version=expected_base_version,
            actual_version=actual,
        )
    return actual


def read_workspace_commit_snapshot_sync(workspace_dir: Path) -> WorkspaceCommitResult:
    """在跨进程排他锁下读取与当前磁盘内容一致的 (version, manifest_sha256, output_paths, node_id) 提交快照。"""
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
                "applied_merge_intents": _sanitize_applied_merge_intents(existing.get("applied_merge_intents")),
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
        "applied_merge_intents": _sanitize_applied_merge_intents(meta.get("applied_merge_intents")),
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
                            "applied_merge_intents": _sanitize_applied_merge_intents(meta.get("applied_merge_intents")),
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


_MERGE_STREAM_CHUNK_BYTES = 64 * 1024


def _stream_file_hash_and_size_sync(root: Path, clean_rel: str) -> tuple[str, int] | None:
    """以 O_NOFOLLOW + 64KiB 有界内存块增量计算常规文件的 (sha256, byte_size)，避免大文件全量读入内存。"""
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
            while True:
                chunk = stream.read(_MERGE_STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                total += len(chunk)
                digest.update(chunk)
        return digest.hexdigest(), total
    finally:
        if fd >= 0:
            os.close(fd)


def _count_workspace_usage_sync(root: Path) -> tuple[int, int]:
    """扫描当前工作区已有常规文件数与总字节数（仅 stat 元数据，零正文内存读取）。"""
    if root.is_symlink() or not root.is_dir():
        return 0, 0
    ws_root = root.resolve()
    files_cnt = 0
    bytes_sum = 0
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
            with suppress(OSError):
                st = full.lstat()
                if stat.S_ISREG(st.st_mode):
                    files_cnt += 1
                    bytes_sum += int(st.st_size)
    return files_cnt, bytes_sum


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
    """以 64KiB 有界内存块从不可变对象存储流式写入同卷临时文件，同时增量核验 byte_size 与 SHA-256。"""
    expected_size = int(blob.byte_size)
    if expected_size <= 0 or expected_size > max_bytes:
        raise BlobIntegrityError(f"交付物 {blob.source_path} 大小超出允许范围（{expected_size} B）")
    stream = await open_blob_stream(
        blob.storage_key,
        chunk_size=_MERGE_STREAM_CHUNK_BYTES,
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
        fd = os.open(str(staged_path), _WRITE_EXCL_FLAGS, 0o644)
        return os.fdopen(fd, "wb")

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
    intent_id: str | None = None,
    checkpoint_id: str | None = None,
    merge_attempt_token: str | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_parent_ledger_version: int | None = None,
    expected_parent_manifest_sha256: str | None = None,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
) -> IsolatedWorkspaceCommitResult:
    """将已核验落盘的同卷临时文件清单在父工作区排他锁下经 WAL 预写日志原子 os.replace 合入父目录（峰值内存 O(chunk_size)）。"""
    if not staged_entries:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id,
            parent_run_id=parent_run_id,
            committed_paths=(),
            conflict_paths=(),
            skipped_paths=tuple(sorted(set(skipped))),
            committed=False,
            artifact_ids=tuple(artifact_ids),
            merge_status="merged",
        )

    intent_key = canonical_merge_intent_key(run_id, checkpoint_id)
    safe_tag = _CONFLICT_TAG_RE.sub("", thread_id)[:8] or "sub"
    lock_paths: list[str] = ["__workspace_commit__"]
    for entry in staged_entries:
        lock_paths.append(entry.rel_path)
        lock_paths.append(f"output/conflict-{safe_tag}/{entry.rel_path}")

    updated_manifest = dict(manifest)

    async with lock_registry.acquire_many(parent_scope_key, lock_paths):

        def _commit_all() -> tuple[IsolatedWorkspaceCommitResult | None, list[str], list[tuple[str, str]], int, str, bool]:
            parent_root = _ensure_workspace_root_sync(parent_dir)
            with _workspace_exclusive_flock(parent_root):
                parent_meta = read_workspace_meta_sync(parent_root)
                recovery, parent_meta = _reconcile_merge_journal_locked(
                    parent_root,
                    parent_meta=parent_meta,
                    committed_ver=int(expected_parent_ledger_version or 0),
                    recorded_manifest=expected_parent_manifest_sha256,
                )
                applied_receipts = _sanitize_applied_merge_intents(parent_meta.get("applied_merge_intents"))
                existing_receipt = applied_receipts.get(intent_key)
                if existing_receipt is not None:
                    return (
                        _receipt_to_commit_result(
                            existing_receipt,
                            run_id=run_id,
                            parent_run_id=parent_run_id,
                            fallback_skipped=skipped,
                            fallback_artifact_ids=artifact_ids,
                        ),
                        [],
                        [],
                        int(existing_receipt.get("parent_version") or 0),
                        str(existing_receipt.get("manifest_sha256") or ""),
                        False,
                    )

                resuming_partial_journal: dict[str, Any] | None = None
                if recovery.status == "partial":
                    if recovery.intent_key != intent_key or recovery.journal is None:
                        raise WorkspaceUnrecoverableError(
                            f"父工作区存在未结清的其他合并预写日志（{recovery.intent_key or 'unknown'}），拒绝覆盖写入"
                        )
                    resuming_partial_journal = recovery.journal

                if resuming_partial_journal is not None:
                    journal_base_ver = max(0, int(resuming_partial_journal.get("base_version") or 0))
                    if expected_parent_base_version is not None and journal_base_ver != expected_parent_base_version:
                        actual_meta_ver = max(0, int(parent_meta.get("version") or 0))
                        if actual_meta_ver != expected_parent_base_version:
                            raise WorkspaceVersionConflictError(
                                f"工作区基础版本冲突：期望版本 v{expected_parent_base_version}，当前已提交版本为 v{actual_meta_ver}",
                                expected_version=expected_parent_base_version,
                                actual_version=actual_meta_ver,
                            )
                    actual_version = max(0, int(parent_meta.get("version") or 0))
                else:
                    actual_version = _assert_expected_base_version(parent_meta, expected_parent_base_version)

                current_files, current_manifest_sha, _ = _scan_workspace_files_and_manifest_sync(parent_root)

                # 合并前未授权磁盘篡改校验（仅在无未结清部分日志时与已落盘/账本清单严格比对）
                if resuming_partial_journal is None:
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

                prior_journal_entries_by_source: dict[str, dict[str, Any]] = {}
                if resuming_partial_journal is not None:
                    for j_item in resuming_partial_journal.get("entries") or ():
                        if isinstance(j_item, dict) and isinstance(j_item.get("source_path"), str):
                            prior_journal_entries_by_source[str(j_item["source_path"])] = j_item

                # 第一阶段：流式哈希预分类所有候选文件，reject 模式下发现冲突立即原子中止、零写入父目录
                planned: list[tuple[bool, _StagedDeliverableFile, str, tuple[str, int] | None, str]] = []
                detected_conflicts: list[str] = []
                for entry in staged_entries:
                    rel = entry.rel_path
                    prior_j = prior_journal_entries_by_source.get(rel)
                    conflict_rel = (
                        str(prior_j.get("conflict_path") or "").strip()
                        if prior_j is not None
                        else ""
                    ) or f"output/conflict-{safe_tag}/{rel}"
                    parent_existing = current_files.get(rel)
                    base_entry = manifest.get(rel)
                    if parent_existing is None:
                        planned.append((True, entry, rel, None, conflict_rel))
                    else:
                        parent_sha, _ = parent_existing
                        if parent_sha == entry.sha256:
                            planned.append((True, entry, rel, parent_existing, conflict_rel))
                        elif rel.startswith("output/") and base_entry is not None and base_entry.get("sha256") == parent_sha:
                            planned.append((True, entry, rel, parent_existing, conflict_rel))
                        else:
                            detected_conflicts.append(rel)
                            conflict_existing = current_files.get(conflict_rel)
                            planned.append((False, entry, conflict_rel, conflict_existing, conflict_rel))

                if detected_conflicts and conflict_policy == "reject":
                    raise WorkspaceOutputConflictError(
                        f"隔离子工作区提交检测到 {len(detected_conflicts)} 个写写冲突：{', '.join(detected_conflicts[:5])}",
                        conflict_paths=detected_conflicts,
                    )

                # 第二阶段：批次容量预检（任何单文件或整批合并超出工作区配额前零修改中止）
                cur_files = len(current_files)
                cur_bytes = sum(size for _, size in current_files.values())
                net_add_files = 0
                net_add_bytes = 0
                for _is_clean, entry, _target_rel, target_existing, _conflict_rel in planned:
                    if target_existing is None:
                        net_add_files += 1
                        net_add_bytes += entry.byte_size
                    elif target_existing[0] != entry.sha256:
                        net_add_bytes += entry.byte_size - int(target_existing[1])
                if cur_files + net_add_files > max_workspace_files:
                    raise WorkspaceQuotaExceededError(f"工作区文件总数超过上限（{max_workspace_files}）")
                if cur_bytes + net_add_bytes > max_workspace_bytes:
                    raise WorkspaceQuotaExceededError(f"工作区总容量超过上限（{max_workspace_bytes} B）")

                # 第二点五阶段：首次替换任何目标文件前，原子写入并 fsync 预写合并日志（.yp-merge-journal.json WAL）
                projected_files = dict(current_files)
                planned_any_replace = False
                prior_mutated_relative_to_base = False
                journal_entries: list[dict[str, Any]] = []
                journal_allowed_paths: set[str] = set()
                for is_clean, entry, target_rel, target_existing, conflict_rel in planned:
                    journal_allowed_paths.add(entry.rel_path)
                    journal_allowed_paths.add(target_rel)
                    journal_allowed_paths.add(conflict_rel)
                    needs_replace = target_existing is None or target_existing[0] != entry.sha256
                    if needs_replace:
                        planned_any_replace = True
                    prior_j = prior_journal_entries_by_source.get(entry.rel_path)
                    if prior_j is not None:
                        pre_sha = prior_j.get("pre_sha256")
                        pre_size = prior_j.get("pre_size")
                        if pre_sha != entry.sha256:
                            prior_mutated_relative_to_base = True
                    else:
                        pre_sha = target_existing[0] if target_existing is not None else None
                        pre_size = int(target_existing[1]) if target_existing is not None else None
                    projected_files[target_rel] = (entry.sha256, entry.byte_size)
                    journal_entries.append(
                        {
                            "source_path": entry.rel_path,
                            "target_path": target_rel,
                            "conflict_path": conflict_rel,
                            "artifact_id": entry.artifact_id,
                            "is_clean": bool(is_clean),
                            "pre_sha256": pre_sha,
                            "pre_size": pre_size,
                            "post_sha256": entry.sha256,
                            "post_size": entry.byte_size,
                        }
                    )

                will_mutate = bool(planned_any_replace or prior_mutated_relative_to_base)
                post_manifest_sha256 = _compute_manifest_from_file_map(projected_files)
                if resuming_partial_journal is not None and isinstance(
                    resuming_partial_journal.get("base_non_target_files"), dict
                ):
                    base_non_target_files = {
                        str(k): dict(v)
                        for k, v in resuming_partial_journal["base_non_target_files"].items()
                        if str(k) not in journal_allowed_paths and isinstance(v, Mapping)
                    }
                    journal_base_version = max(actual_version, int(resuming_partial_journal.get("base_version") or 0))
                    journal_base_manifest = str(resuming_partial_journal.get("base_manifest_sha256") or current_manifest_sha)
                else:
                    base_non_target_files = {
                        rel: {"sha256": f_sha, "size": f_size}
                        for rel, (f_sha, f_size) in current_files.items()
                        if rel not in journal_allowed_paths
                    }
                    journal_base_version = actual_version
                    journal_base_manifest = current_manifest_sha

                journal_written = False
                if will_mutate:
                    target_parent_version = journal_base_version + 1
                    _write_merge_journal_sync(
                        parent_root,
                        {
                            "version": 1,
                            "intent_key": intent_key,
                            "intent_id": intent_id,
                            "run_id": run_id,
                            "child_run_id": run_id,
                            "parent_run_id": parent_run_id,
                            "checkpoint_id": checkpoint_id,
                            "merge_attempt_token": merge_attempt_token,
                            "base_version": journal_base_version,
                            "parent_version": target_parent_version,
                            "base_manifest_sha256": journal_base_manifest,
                            "post_manifest_sha256": post_manifest_sha256,
                            "manifest_sha256": post_manifest_sha256,
                            "mutated": True,
                            "base_non_target_files": base_non_target_files,
                            "entries": journal_entries,
                            "skipped_paths": sorted(set(skipped)),
                            "artifact_ids": [str(a) for a in artifact_ids],
                            "created_at_ns": time.time_ns(),
                        },
                    )
                    journal_written = True

                # 第三阶段：同卷 O_NOFOLLOW 目录句柄下原子 os.replace 落位（零内存拷贝）
                staging_fd = _open_dir_nofollow(parent_root, [staging_dir_name], create=False)
                merged: list[str] = []
                conflicts: list[tuple[str, str]] = []
                mutated = prior_mutated_relative_to_base
                try:
                    for is_clean, entry, target_rel, target_existing, _conflict_rel in planned:
                        if target_existing is None or target_existing[0] != entry.sha256:
                            parts = target_rel.split("/")
                            dst_parent_fd = _open_dir_nofollow(parent_root, parts[:-1], create=True)
                            try:
                                os.replace(
                                    entry.staged_name,
                                    parts[-1],
                                    src_dir_fd=staging_fd,
                                    dst_dir_fd=dst_parent_fd,
                                )
                                _fsync_dir_sync(dst_parent_fd)
                                mutated = True
                            finally:
                                os.close(dst_parent_fd)
                        if is_clean:
                            merged.append(target_rel)
                            updated_manifest[entry.rel_path] = {
                                "size": entry.byte_size,
                                "mtime_ns": 0,
                                "sha256": entry.sha256,
                            }
                        else:
                            conflicts.append((entry.rel_path, target_rel))
                            logger.warning(
                                "隔离子代理工作区显式提交检测到写写冲突，已另存冲突副本 parent_scope={} src={} conflict={}",
                                parent_scope_key,
                                entry.rel_path,
                                target_rel,
                            )
                finally:
                    os.close(staging_fd)

                manifest_sha, output_paths = compute_workspace_manifest_sync(parent_root)
                next_version = (actual_version + 1) if mutated else actual_version
                committed_flag = bool(mutated and (merged or conflicts))
                applied_receipts[intent_key] = {
                    "merged_paths": list(merged),
                    "conflict_paths": [[src, dst] for src, dst in conflicts],
                    "skipped_paths": sorted(set(skipped)),
                    "artifact_ids": [str(a) for a in artifact_ids],
                    "parent_version": next_version,
                    "manifest_sha256": manifest_sha,
                    "committed": committed_flag,
                    "recorded_at_ns": time.time_ns(),
                }
                bounded_receipts = _sanitize_applied_merge_intents(applied_receipts)
                if mutated or merged or conflicts:
                    _write_workspace_meta_sync(
                        parent_root,
                        {
                            "version": next_version,
                            "node_id": parent_meta.get("node_id") or current_sandbox_node_id(),
                            "manifest_sha256": manifest_sha,
                            "output_paths": list(output_paths),
                            "applied_merge_intents": bounded_receipts,
                        },
                    )
                if journal_written or resuming_partial_journal is not None:
                    _remove_merge_journal_sync(parent_root)
                return None, merged, conflicts, next_version, manifest_sha, mutated

        receipt_result, merged_paths, conflict_paths, parent_ver, parent_manifest, did_mutate = await asyncio.to_thread(_commit_all)
        if receipt_result is not None:
            return receipt_result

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


def _try_acquire_staging_dir_lock_nb(root_fd: int, staging_dir_name: str) -> tuple[bool, int | None]:
    """对暂存目录内的 .yp-staging.lock 尝试非阻塞排他锁：若被活跃传输持有则返回 (False, None)。"""
    try:
        dir_fd = os.open(staging_dir_name, _DIR_FLAGS, dir_fd=root_fd)
    except OSError:
        return False, None
    try:
        try:
            lock_fd = os.open(
                MERGE_STAGING_LOCK_FILENAME,
                os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                0o644,
                dir_fd=dir_fd,
            )
        except FileNotFoundError:
            # 历史遗留暂存目录无锁文件，且调用方已持 _workspace_exclusive_flock，可安全清扫
            return True, None
        except OSError:
            return False, None
    finally:
        os.close(dir_fd)

    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True, lock_fd
    except BlockingIOError:
        os.close(lock_fd)
        return False, None
    except OSError as exc:
        os.close(lock_fd)
        if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
            return False, None
        return False, None


def _sweep_stale_merge_staging_dirs_locked(
    ws_root: Path,
    *,
    stale_seconds: float = MERGE_STALE_SECONDS,
    now_ts: float | None = None,
    exclude_name: str | None = None,
) -> int:
    """在已持有 _workspace_exclusive_flock 的前提下清扫超过 stale_seconds 且未被活跃进程锁持有的遗留合并暂存目录。"""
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
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                continue
            if st.st_mtime > cutoff:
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
    """在跨进程排他锁下清扫父工作区中因 SIGKILL 残留的过期 `.yp-merge-staging-*` / `.yp-merge-stage-*` 目录。"""
    if workspace_dir.is_symlink() or not workspace_dir.is_dir():
        return 0
    ws_root = workspace_dir.resolve()
    with _workspace_exclusive_flock(ws_root):
        return _sweep_stale_merge_staging_dirs_locked(
            ws_root,
            stale_seconds=stale_seconds,
            now_ts=now_ts,
        )


def lookup_applied_merge_receipt_sync(
    parent_dir: Path,
    *,
    run_id: str,
    parent_run_id: str | None,
    checkpoint_id: str | None,
    skipped_paths: Sequence[str],
    artifact_ids: Sequence[str],
    committed_ver: int = 0,
    recorded_manifest: str | None = None,
) -> IsolatedWorkspaceCommitResult | None:
    """仅当父目录已存在时在排他锁下核验未结清 WAL 日志并读取磁盘合并回执；命中时零 mkdir、零重复读 S3 短路返回。"""
    if parent_dir.is_symlink() or not parent_dir.is_dir():
        return None
    ws_root = parent_dir.resolve()
    intent_key = canonical_merge_intent_key(run_id, checkpoint_id)
    with _workspace_exclusive_flock(ws_root):
        meta = read_workspace_meta_sync(ws_root)
        _, meta = _reconcile_merge_journal_locked(
            ws_root,
            parent_meta=meta,
            committed_ver=committed_ver,
            recorded_manifest=recorded_manifest,
        )
        receipt = _sanitize_applied_merge_intents(meta.get("applied_merge_intents")).get(intent_key)
        if receipt is None:
            return None
        return _receipt_to_commit_result(
            receipt,
            run_id=run_id,
            parent_run_id=parent_run_id,
            fallback_skipped=skipped_paths,
            fallback_artifact_ids=artifact_ids,
        )


_lookup_applied_merge_receipt_sync = lookup_applied_merge_receipt_sync


def _prepare_merge_staging_dir_sync(parent_dir: Path) -> tuple[Path, str, int]:
    """创建同卷暂存目录并在持有 _workspace_exclusive_flock 时立即获取 .yp-staging.lock 非阻塞排他锁，防止慢传输被 120s 误删。"""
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
    intent_id: str | None = None,
    checkpoint_id: str | None = None,
    merge_attempt_token: str | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_parent_ledger_version: int | None = None,
    expected_parent_manifest_sha256: str | None = None,
    max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
    max_workspace_files: int = MAX_WORKSPACE_FILES,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> IsolatedWorkspaceCommitResult:
    """以子运行已提交的不可变 READY Artifact 对象存储为唯一真相源，流式核验 SHA-256 后经 WAL 原子落盘至父工作区。

    - 严禁读取可变子工作区磁盘文件正文（仅在子目录仍存在时可选读取只读 `.yp-fork-manifest.json` 辅助三方冲突判定）。
    - 即使子代理在暂存/发布后篡改或删除了工作区磁盘文件，父工作区仍只接收经 `artifact.sha256` 校验的不可变正式字节。
    - 崩溃边界幂等：若磁盘 `.yp-workspace-meta.json` 已持久化 `(run_id, checkpoint_id)` 回执，
      或 `.yp-merge-journal.json` 已全部落位，直接前滚/短路返回而不产生冲突副本或二次升版。
    """
    if not deliverables:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id,
            parent_run_id=parent_run_id,
            committed_paths=(),
            conflict_paths=(),
            skipped_paths=tuple(sorted(set(skipped_paths))),
            committed=False,
            artifact_ids=(),
            merge_status="merged",
        )

    normalized_blobs: list[CommittedDeliverableBlob] = []
    skipped = list(skipped_paths)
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

    fast_receipt = await asyncio.to_thread(
        _lookup_applied_merge_receipt_sync,
        parent_dir,
        run_id=run_id,
        parent_run_id=parent_run_id,
        checkpoint_id=checkpoint_id,
        skipped_paths=skipped,
        artifact_ids=[b.artifact_id for b in normalized_blobs],
        committed_ver=int(expected_parent_ledger_version or 0),
        recorded_manifest=expected_parent_manifest_sha256,
    )
    if fast_receipt is not None:
        return fast_receipt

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
            intent_id=intent_id,
            checkpoint_id=checkpoint_id,
            merge_attempt_token=merge_attempt_token,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            expected_parent_ledger_version=expected_parent_ledger_version,
            expected_parent_manifest_sha256=expected_parent_manifest_sha256,
            max_workspace_bytes=max_workspace_bytes,
            max_workspace_files=max_workspace_files,
        )
    finally:
        await asyncio.to_thread(_cleanup_merge_staging_dir_sync, staging_dir, staging_lock_fd)


class LocalWorkspaceStorageAdapter:
    """面向本地 POSIX 目录（如 bwrap 或本地持久卷）的统一 WorkspaceStorage 适配器。"""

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
        self.workspace_dir: Path | None = workspace_dir
        self._inputs_dir = inputs_dir
        self._skills_dir = skills_dir
        if isinstance(skill_mounts, Mapping):
            self._skill_mounts: dict[str, Path] = {k: v.resolve() for k, v in skill_mounts.items()}
        else:
            self._skill_mounts = {m.name: m.host_dir.resolve() for m in skill_mounts}
        self._workspace_readonly = workspace_readonly
        self._max_workspace_bytes = max(1, int(max_workspace_bytes))
        self._max_workspace_files = max(1, int(max_workspace_files))
        self._lock_registry = lock_registry or WorkspacePathLockRegistry()
        self._posix = LocalPosixWorkspaceStorage(
            scope_key=scope_key,
            workspace_dir=workspace_dir,
            max_workspace_bytes=self._max_workspace_bytes,
            max_workspace_files=self._max_workspace_files,
            lock_registry=self._lock_registry,
        )

    def _list_workspace_sync(self) -> list[SandboxFileEntry]:
        if self.workspace_dir is None or self.workspace_dir.is_symlink() or not self.workspace_dir.is_dir():
            return []
        items: list[SandboxFileEntry] = []
        base = self.workspace_dir.resolve()
        for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
            dirnames[:] = [
                d
                for d in sorted(dirnames)
                if not d.startswith(".yp-") and d != ".pydantic-ai-harness" and not (Path(dirpath) / d).is_symlink()
            ]
            for fname in sorted(filenames):
                if fname.startswith(".yp-"):
                    continue
                full = Path(dirpath) / fname
                if full.is_symlink():
                    continue
                try:
                    st = full.lstat()
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(st.st_mode):
                    items.append(
                        SandboxFileEntry(
                            path=full.relative_to(base).as_posix(),
                            byte_size=int(st.st_size),
                            mtime_ns=int(st.st_mtime_ns),
                        )
                    )
        return items

    def _list_inputs_sync(self) -> list[SandboxFileEntry]:
        if self._inputs_dir is None or not self._inputs_dir.is_dir() or self._inputs_dir.is_symlink():
            return []
        items: list[SandboxFileEntry] = []
        for entry in sorted(self._inputs_dir.iterdir(), key=lambda p: p.name):
            if entry.name.startswith(".") or entry.is_symlink():
                continue
            try:
                st = entry.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISREG(st.st_mode):
                items.append(SandboxFileEntry(path=entry.name, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns)))
        return items

    def _list_skills_sync(self) -> list[SandboxFileEntry]:
        by_path: dict[str, SandboxFileEntry] = {}
        if self._skills_dir is not None and self._skills_dir.is_dir() and not self._skills_dir.is_symlink():
            base = self._skills_dir.resolve()
            for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
                dirnames[:] = [
                    d for d in sorted(dirnames) if not d.startswith(".") and not (Path(dirpath) / d).is_symlink()
                ]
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
                    if stat.S_ISREG(st.st_mode):
                        rel = full.relative_to(base).as_posix()
                        by_path[rel] = SandboxFileEntry(path=rel, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns))
        for skill_name, mount_base in sorted(self._skill_mounts.items()):
            if not mount_base.is_dir():
                continue
            for dirpath, dirnames, filenames in os.walk(mount_base, followlinks=False):
                dirnames[:] = [
                    d for d in sorted(dirnames) if not d.startswith(".") and not (Path(dirpath) / d).is_symlink()
                ]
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
                    if stat.S_ISREG(st.st_mode):
                        rel = f"{skill_name}/{full.relative_to(mount_base).as_posix()}"
                        by_path[rel] = SandboxFileEntry(path=rel, byte_size=int(st.st_size), mtime_ns=int(st.st_mtime_ns))
        return [by_path[k] for k in sorted(by_path)]

    async def list_entries(self, root: StorageRoot = "workspace") -> list[SandboxFileEntry]:
        if root == "workspace":
            return await asyncio.to_thread(self._list_workspace_sync)
        if root == "input":
            return await asyncio.to_thread(self._list_inputs_sync)
        if root == "skills":
            return await asyncio.to_thread(self._list_skills_sync)
        return []

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None:
        if root == "workspace":
            try:
                entry = await self._posix.stat(rel_path)
                return (entry.is_dir, entry.size)
            except (FileNotFoundError, ValueError):
                return None

        def _do() -> tuple[bool, int | None] | None:
            if root == "skills":
                parts = [p for p in rel_path.split("/") if p]
                if parts and parts[0] in self._skill_mounts:
                    mount_base = self._skill_mounts[parts[0]]
                    sub = "/".join(parts[1:])
                    entry = stat_local_skill_entry_sync(mount_base, parts[0], sub)
                    if entry is not None:
                        return (entry.is_dir, entry.size)
                base = self._skills_dir
            else:
                base = self._inputs_dir
            if base is None or not base.is_dir() or base.is_symlink():
                return None
            resolved_base = base.resolve()
            current = resolved_base
            for part in rel_path.split("/"):
                if not part or part in {".", ".."} or part.startswith(".yp-"):
                    return None
                candidate = current / part
                if candidate.is_symlink():
                    return None
                current = candidate
            if not current.exists():
                return None
            resolved = current.resolve()
            if not resolved.is_relative_to(resolved_base) or resolved == resolved_base:
                return None
            if current.is_dir():
                return (True, None)
            if current.is_file():
                return (False, int(current.lstat().st_size))
            return None

        return await asyncio.to_thread(_do)

    async def read_bytes(
        self,
        rel_path: str,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> bytes:
        if root == "workspace":
            return await self._posix.read_bytes(rel_path, max_bytes=max_bytes)

        def _do() -> bytes:
            if root == "input":
                clean = validate_input_filename(rel_path)
                if self._inputs_dir is None:
                    raise FileNotFoundError(f"输入文件不存在：{clean}")
                base = self._inputs_dir.resolve()
                target = base / clean
                if target.is_symlink():
                    raise ValueError("不允许读取符号链接输入文件")
                resolved = target.resolve()
                if not resolved.is_relative_to(base) or resolved == base or not resolved.is_file():
                    raise FileNotFoundError(f"输入文件不存在：{clean}")
                data = resolved.read_bytes()
            else:
                clean = validate_skill_relpath(rel_path)
                parts = clean.split("/", 1)
                if len(parts) == 2 and parts[0] in self._skill_mounts:
                    leaf_fd, _ = open_local_skill_file_sync(
                        self._skill_mounts[parts[0]],
                        parts[0],
                        parts[1],
                        max_bytes=max_bytes,
                    )
                    with os.fdopen(leaf_fd, "rb") as stream:
                        return stream.read()
                if self._skills_dir is None:
                    raise FileNotFoundError(f"技能文件不存在：{rel_path}")
                base = self._skills_dir.resolve()
                current = base
                for part in clean.split("/"):
                    candidate = current / part
                    if candidate.is_symlink():
                        raise ValueError("不允许访问或写入符号链接技能路径")
                    current = candidate
                resolved = current.resolve()
                if not resolved.is_relative_to(base) or resolved == base or not resolved.is_file():
                    raise FileNotFoundError(f"技能文件不存在：{rel_path}")
                data = resolved.read_bytes()
            if max_bytes is not None and len(data) > max_bytes:
                raise ValueError(f"文件超过大小上限（{max_bytes} B）：{rel_path}")
            return data

        return await asyncio.to_thread(_do)

    async def copy_file_to_local(
        self,
        rel_path: str,
        dest: Path,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> int:
        if root == "workspace":
            async with self._posix.open_readable_file(rel_path, max_bytes=max_bytes) as src_path:
                await asyncio.to_thread(shutil.copyfile, src_path, dest)
                return int((await asyncio.to_thread(dest.stat)).st_size)
        data = await self.read_bytes(rel_path, root=root, max_bytes=max_bytes)
        await asyncio.to_thread(dest.write_bytes, data)
        return len(data)

    async def write_bytes(
        self,
        rel_path: str,
        data: bytes,
        *,
        append: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        if append:
            try:
                existing = await self._posix.read_bytes(rel_path)
            except FileNotFoundError:
                existing = b""
            data = existing + data
        return await self._posix.write_bytes(rel_path, data, expected_base_version=expected_base_version)

    async def make_dir(self, rel_path: str) -> None:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        await self._posix.make_dir(rel_path)

    async def delete_file(self, rel_path: str, *, expected_base_version: int | None = None) -> None:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        await self._posix.remove(rel_path, expected_base_version=expected_base_version)

    async def move_file(
        self,
        src_rel_path: str,
        dst_rel_path: str,
        *,
        overwrite: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        return await self._posix.move(
            src_rel_path,
            dst_rel_path,
            overwrite=overwrite,
            expected_base_version=expected_base_version,
        )

    async def write_input_file(self, filename: str, data: bytes) -> int:
        clean = validate_input_filename(filename)
        if self._inputs_dir is None:
            raise ValueError("当前本地存储适配器未配置 /input 目录")

        def _do() -> int:
            assert self._inputs_dir is not None
            self._inputs_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
            target = self._inputs_dir / clean
            if target.is_symlink():
                raise ValueError("不允许写入符号链接输入文件")
            if target.exists():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)
            target.write_bytes(data)
            os.chmod(target, 0o444)
            return len(data)

        return await asyncio.to_thread(_do)

    async def delete_input_file(self, filename: str) -> None:
        clean = validate_input_filename(filename)
        if self._inputs_dir is None:
            return

        def _do() -> None:
            assert self._inputs_dir is not None
            target = self._inputs_dir / clean
            if target.exists() or target.is_symlink():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)

        await asyncio.to_thread(_do)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        clean = validate_skill_relpath(rel_path)
        if self._skills_dir is None:
            raise ValueError("当前本地存储适配器未配置 /skills 目录")

        def _do() -> int:
            assert self._skills_dir is not None
            self._skills_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
            base = self._skills_dir.resolve()
            current = base
            for part in clean.split("/"):
                candidate = current / part
                if candidate.is_symlink():
                    raise ValueError("不允许访问或写入符号链接技能路径")
                current = candidate
            resolved = current.resolve()
            if not resolved.is_relative_to(base) or resolved == base:
                raise ValueError("目标路径超出 /skills 允许边界")
            resolved.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
            if resolved.exists():
                with suppress(OSError):
                    os.chmod(resolved, 0o600)
                resolved.unlink(missing_ok=True)
            resolved.write_bytes(data)
            os.chmod(resolved, 0o444)
            return len(data)

        return await asyncio.to_thread(_do)

    async def delete_skill_file(self, rel_path: str) -> None:
        clean = validate_skill_relpath(rel_path)
        if self._skills_dir is None:
            return

        def _do() -> None:
            assert self._skills_dir is not None
            base = self._skills_dir.resolve()
            target = base / clean
            if target.exists() or target.is_symlink():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)
            parent = target.parent
            while parent != base and parent.is_relative_to(base):
                try:
                    parent.rmdir()
                except OSError:
                    break
                parent = parent.parent

        await asyncio.to_thread(_do)

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        def _do() -> int:
            if self.workspace_dir is None or not self.workspace_dir.is_dir():
                return 0
            base = self.workspace_dir.resolve()
            count = 0
            total = 0
            with tarfile.open(dest, "w:gz") as archive:
                for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
                    dirnames[:] = [
                        d
                        for d in sorted(dirnames)
                        if not d.startswith(".yp-") and not (Path(dirpath) / d).is_symlink()
                    ]
                    for fname in sorted(filenames):
                        if fname.startswith(".yp-"):
                            continue
                        full = Path(dirpath) / fname
                        if full.is_symlink():
                            continue
                        rel = validate_sandbox_relpath(full.relative_to(base).as_posix())
                        try:
                            fd = os.open(full, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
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
                            info = tarfile.TarInfo(name=rel)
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
            if self.workspace_dir is None:
                return
            try:
                if not src.is_file() or src.stat().st_size <= 0:
                    return
            except OSError:
                return
            ws_root = _ensure_workspace_root_sync(self.workspace_dir)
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
            if self.workspace_dir is None or not self.workspace_dir.is_dir():
                return build_safe_tar_gz({})
            files: dict[str, bytes] = {}
            for entry in self._list_workspace_sync():
                files[entry.path] = (self.workspace_dir / entry.path).read_bytes()
            return build_safe_tar_gz(files)

        return await asyncio.to_thread(_do)

    async def import_snapshot_tar(self, archive: bytes) -> None:
        if not archive or self.workspace_dir is None:
            return

        def _do() -> None:
            assert self.workspace_dir is not None
            ws_root = _ensure_workspace_root_sync(self.workspace_dir)
            for rel, content in extract_safe_tar_gz(archive).items():
                _atomic_write_in_dir_sync(
                    ws_root,
                    rel,
                    content,
                    max_workspace_bytes=self._max_workspace_bytes,
                    max_workspace_files=self._max_workspace_files,
                )

        await asyncio.to_thread(_do)


__all__ = [
    "FORK_MANIFEST_FILENAME",
    "MERGE_STALE_SECONDS",
    "WORKSPACE_LOCK_FILENAME",
    "WORKSPACE_META_FILENAME",
    "LocalPosixWorkspaceStorage",
    "LocalWorkspaceStorageAdapter",
    "StorageRoot",
    "WorkspacePathLockRegistry",
    "WorkspaceStorage",
    "WorkspaceSyncResult",
    "canonical_merge_intent_key",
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
