import asyncio
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from contextlib import asynccontextmanager, contextmanager
from loguru import logger
from pathlib import Path
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import ToolInvocationState
from app.core.settings import BASE_DIR, SKILL_PACKAGE_CACHE_SUBDIR, ScriptSandboxSettings, resolve_sandbox_root
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.tool import ToolExecutionLease, ToolInvocation, UserToolVersion


BUILD_RESERVATION_BYTES = 512 * 1024 * 1024
MAX_OUTPUT_BYTES = 64 * 1024
RESOURCE_MARKER = ".yp-resource.json"


class ToolStorageCapacityError(ValueError):
    pass


def dependency_root(settings: ScriptSandboxSettings | None = None) -> Path:
    active = settings or ScriptSandboxSettings()
    path = Path(active.dependency_storage_dir).expanduser()
    return (path if path.is_absolute() else BASE_DIR / path).resolve()


def resource_scope(settings: ScriptSandboxSettings | None = None) -> str:
    return hashlib.sha256(str(dependency_root(settings)).encode()).hexdigest()[:24]


def _directory_bytes(path: Path) -> int:
    total = 0
    for directory, _, files in os.walk(path, followlinks=False):
        for name in files:
            try:
                total += (Path(directory) / name).lstat().st_size
            except FileNotFoundError:
                pass
    return total


def storage_status(settings: ScriptSandboxSettings | None = None) -> dict:
    active = settings or ScriptSandboxSettings()
    root = dependency_root(active)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    occupied = 0
    for child in root.iterdir():
        size = _directory_bytes(child) if child.is_dir() and not child.is_symlink() else child.lstat().st_size
        reserved = 0
        marker = child / RESOURCE_MARKER
        if child.is_dir() and not child.is_symlink() and marker.is_file():
            try:
                reserved = int(json.loads(marker.read_text())["reserved_bytes"])
            except (OSError, ValueError, KeyError, TypeError):
                reserved = BUILD_RESERVATION_BYTES
        occupied += max(size, reserved)
    free = shutil.disk_usage(root).free
    return {
        "accounted_bytes": occupied,
        "budget_bytes": active.storage_max_bytes,
        "free_bytes": free,
        "min_free_bytes": active.storage_min_free_bytes,
        "warning": occupied >= active.storage_max_bytes * 0.8 or free < active.storage_min_free_bytes,
    }


def mark_resource_directory(
    directory: Path,
    timeout_seconds: int,
    *,
    reserve_bytes: int = 0,
    mcp_run_id: str | None = None,
    settings: ScriptSandboxSettings | None = None,
) -> None:
    (directory / RESOURCE_MARKER).write_text(
        json.dumps(
            {
                "deadline": int(time.time()) + timeout_seconds + 30,
                "reserved_bytes": reserve_bytes,
                "scope": resource_scope(settings),
                "mcp_run_id": mcp_run_id,
            },
        ),
    )


def _acquire_workspace(
    root: Path,
    prefix: str,
    timeout_seconds: int,
    reserve_bytes: int,
    mcp_run_id: str | None,
    settings: ScriptSandboxSettings | None = None,
) -> str:
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if reserve_bytes:
        status = storage_status(settings)
        if status["accounted_bytes"] + reserve_bytes > status["budget_bytes"] or (status["free_bytes"] - reserve_bytes < status["min_free_bytes"]):
            logger.warning("工具依赖存储预算或剩余容量不足，拒绝新的准备任务")
            raise ToolStorageCapacityError("依赖存储容量不足，请联系维护者清理未引用资源或扩容")
    directory = Path(tempfile.mkdtemp(prefix=prefix, dir=root))
    mark_resource_directory(directory, timeout_seconds, reserve_bytes=reserve_bytes, mcp_run_id=mcp_run_id, settings=settings)
    return str(directory)


def remove_tree(path: Path) -> None:
    def _make_writable(func, target_path, _exc) -> None:
        parent = Path(target_path).parent
        if parent.exists():
            os.chmod(parent, 0o700)
        if Path(target_path).exists():
            os.chmod(target_path, 0o700 if Path(target_path).is_dir() else 0o600)
        func(target_path)

    shutil.rmtree(path, onexc=_make_writable)


class SandboxExecutionError(ValueError):
    def __init__(self, failure_code: RunCallFailure, message: str) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class SandboxConfigurationError(ValueError):
    pass


async def read_bounded_stream(stream: asyncio.StreamReader, *, max_bytes: int = MAX_OUTPUT_BYTES, truncate: bool = False) -> tuple[bytes, bool]:
    result = bytearray()
    truncated = False
    while chunk := await stream.read(4096):
        if len(result) < max_bytes:
            remaining = max_bytes - len(result)
            result.extend(chunk[:remaining])
            if len(chunk) > remaining:
                if not truncate:
                    raise SandboxExecutionError(RunCallFailure.RESPONSE_LIMIT, "脚本输出超过 64 KiB")
                truncated = True
        elif not truncate:
            raise SandboxExecutionError(RunCallFailure.RESPONSE_LIMIT, "脚本输出超过 64 KiB")
        else:
            truncated = True
    return bytes(result), truncated


@contextmanager
def managed_workspace(
    root: Path,
    prefix: str,
    timeout_seconds: int,
    *,
    reserve_bytes: int = 0,
    mcp_run_id: str | None = None,
    settings: ScriptSandboxSettings | None = None,
):
    directory = _acquire_workspace(root, prefix, timeout_seconds, reserve_bytes, mcp_run_id, settings)
    try:
        yield directory
    finally:
        remove_tree(Path(directory))


@asynccontextmanager
async def async_managed_workspace(
    root: Path,
    prefix: str,
    timeout_seconds: int,
    *,
    reserve_bytes: int = 0,
    mcp_run_id: str | None = None,
    settings: ScriptSandboxSettings | None = None,
):
    directory = await asyncio.to_thread(_acquire_workspace, root, prefix, timeout_seconds, reserve_bytes, mcp_run_id, settings)
    try:
        yield directory
    finally:
        await asyncio.to_thread(remove_tree, Path(directory))


def _prune_directories(
    referenced: set[str],
    active_lease: bool,
    scope: str,
    cutoff: float,
    active_mcp_runs: set[str],
    *,
    settings: ScriptSandboxSettings | None = None,
) -> int:
    active = settings or ScriptSandboxSettings()
    removed = 0
    root = dependency_root(active)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    sandbox_root = resolve_sandbox_root(active.storage_dir)
    for parent in (root, sandbox_root):
        if not parent.is_dir():
            continue
        for path in parent.iterdir():
            if not path.is_dir() or path.is_symlink() or path.name in referenced:
                continue
            marker = path / RESOURCE_MARKER
            if not marker.is_file():
                continue
            try:
                metadata = json.loads(marker.read_text())
                expired = metadata["scope"] == scope and metadata["deadline"] < cutoff and metadata.get("mcp_run_id") not in active_mcp_runs
            except (ValueError, KeyError, OSError, TypeError):
                continue
            if expired:
                remove_tree(path)
                removed += 1
    packages_dir = sandbox_root / SKILL_PACKAGE_CACHE_SUBDIR
    if packages_dir.is_dir() and not packages_dir.is_symlink() and not active_lease:
        for path in packages_dir.iterdir():
            if path.is_symlink() or not path.is_dir():
                continue
            if re.fullmatch(r"[a-f0-9]{64}", path.name) is None and not path.name.startswith(".tmp-"):
                continue
            if path.stat().st_mtime < cutoff:
                remove_tree(path)
                removed += 1
    return removed


async def reconcile_stale_tool_invocations(sessions: async_sessionmaker[AsyncSession]) -> int:
    """集群单例维护：将已进入终态的运行上残留的 RUNNING 工具调用标记为 UNKNOWN。"""
    async with sessions.begin() as db:
        ended_runs = select(AgentRun.id).where(AgentRun.state.in_([RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT]))
        result = await db.execute(
            update(ToolInvocation)
            .where(ToolInvocation.state == ToolInvocationState.RUNNING, ToolInvocation.run_id.in_(ended_runs))
            .values(state=ToolInvocationState.UNKNOWN, failure_code="worker_interrupted"),
        )
        return int(result.rowcount or 0)


async def prune_local_tool_directories(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: ScriptSandboxSettings | None = None,
) -> dict:
    """进程本地维护：清理本节点过期工具临时目录与技能包缓存并检查磁盘水位。"""
    active = settings or ScriptSandboxSettings()
    cutoff = time.time() - active.resource_grace_seconds
    scope = resource_scope(active)
    async with sessions() as db:
        referenced = set((await db.scalars(select(UserToolVersion.environment_key).where(UserToolVersion.environment_key.is_not(None)))).all())
        building = await db.scalar(select(ToolExecutionLease.id).where(ToolExecutionLease.expires_at > shanghai_now(naive=True)).limit(1))
        active_mcp_runs = set(
            (
                await db.scalars(
                    select(AgentRun.id).where(
                        AgentRun.state == RunState.RUNNING,
                        AgentRun.lease_expires_at > shanghai_now(naive=True),
                    ),
                )
            ).all(),
        )
    removed_dirs = await asyncio.to_thread(_prune_directories, referenced, building is not None, scope, cutoff, active_mcp_runs, settings=active)
    status = await asyncio.to_thread(storage_status, active)
    if status["warning"]:
        logger.warning(
            "工具依赖存储告警：预留及占用 {} 字节，预算 {} 字节，可用 {} 字节",
            status["accounted_bytes"],
            status["budget_bytes"],
            status["free_bytes"],
        )
    return {
        "directories": removed_dirs,
        "storage": status,
    }


async def prune_tool_resources(sessions: async_sessionmaker[AsyncSession], *, settings: ScriptSandboxSettings | None = None) -> dict:
    unknown_invocations = await reconcile_stale_tool_invocations(sessions)
    local = await prune_local_tool_directories(sessions, settings=settings)
    return {
        "containers": 0,
        "networks": 0,
        "directories": local["directories"],
        "unknown_invocations": unknown_invocations,
        "storage": local["storage"],
    }
