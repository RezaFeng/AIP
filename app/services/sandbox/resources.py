"""沙箱基础异常、目录安全清理与孤儿资源定期回收。"""

import asyncio
import os
import re
import shutil
import time
from pathlib import Path
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import SandboxLeaseState, ToolInvocationState
from app.core.settings import SKILL_PACKAGE_CACHE_SUBDIR, ScriptSandboxSettings, resolve_sandbox_root
from app.models.run import AgentRun
from app.models.tool import SandboxLease, ToolInvocation

MAX_OUTPUT_BYTES = 64 * 1024

# 本进程正在执行中的临时 bwrap 目录 ID 集合，防止长运行脚本在宽限期后被本地清理误删
_ACTIVE_EPHEMERAL_BWRAP_IDS: set[str] = set()


def register_active_bwrap_id(sandbox_id: str) -> None:
    _ACTIVE_EPHEMERAL_BWRAP_IDS.add(sandbox_id)


def unregister_active_bwrap_id(sandbox_id: str) -> None:
    _ACTIVE_EPHEMERAL_BWRAP_IDS.discard(sandbox_id)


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


def _prune_directories(
    *,
    active_sandbox_ids: set[str],
    cutoff: float,
    settings: ScriptSandboxSettings | None = None,
) -> int:
    active = settings or ScriptSandboxSettings()
    removed = 0
    sandbox_root = resolve_sandbox_root(active.storage_dir)

    packages_dir = sandbox_root / SKILL_PACKAGE_CACHE_SUBDIR
    if packages_dir.is_dir() and not packages_dir.is_symlink():
        for path in packages_dir.iterdir():
            if path.is_symlink() or not path.is_dir():
                continue
            if re.fullmatch(r"[a-f0-9]{64}", path.name) is None and not path.name.startswith(".tmp-"):
                continue
            try:
                if path.stat().st_mtime < cutoff:
                    remove_tree(path)
                    removed += 1
            except FileNotFoundError:
                continue

    bwrap_dir = sandbox_root / "bwrap-instances"
    if bwrap_dir.is_dir() and not bwrap_dir.is_symlink():
        for path in bwrap_dir.iterdir():
            if path.is_symlink() or not path.is_dir():
                continue
            if not path.name.startswith("bwrap-") or path.name in active_sandbox_ids:
                continue
            try:
                if path.stat().st_mtime < cutoff:
                    remove_tree(path)
                    removed += 1
            except FileNotFoundError:
                continue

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
    """进程本地维护：清理本节点过期技能包缓存与崩溃残留的孤儿 bwrap 实例目录。"""
    active = settings or ScriptSandboxSettings()
    cutoff = time.time() - active.resource_grace_seconds
    async with sessions() as db:
        active_sandbox_ids = set(
            (
                await db.scalars(
                    select(SandboxLease.sandbox_id).where(
                        SandboxLease.state.in_((SandboxLeaseState.ACTIVE, SandboxLeaseState.HIBERNATING)),
                        SandboxLease.sandbox_id.is_not(None),
                    )
                )
            ).all()
        )
    active_sandbox_ids.update(_ACTIVE_EPHEMERAL_BWRAP_IDS)
    removed_dirs = await asyncio.to_thread(
        _prune_directories,
        active_sandbox_ids=active_sandbox_ids,
        cutoff=cutoff,
        settings=active,
    )
    return {"directories": removed_dirs}
