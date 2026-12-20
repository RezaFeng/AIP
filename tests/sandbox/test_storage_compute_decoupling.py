# -*- coding: utf-8 -*-
"""支柱一 + 拼图 B/C：沙箱存储平面/计算平面解耦、零容器文件读写、/input & /skills 直读、隔离工作区 Fork/Sync 与 bwrap 持久化卷测试。"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import hashlib
import os
from pathlib import Path
import time
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.artifacts.blob import write_bytes_blob
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.compute import ComputeInstanceStatus, SandboxExecResult
from app.services.sandbox.mounts import (
    SandboxSkillMount,
    resolve_mount_plan,
    scope_workspace_subpath,
)
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    destroy_scope_sandbox,
    prune_local_tool_directories,
    register_sandbox_skill_mount_loader,
    resolve_sandbox_scope,
)
from app.services.sandbox.storage import FORK_MANIFEST_FILENAME, LocalPosixWorkspaceStorage, WorkspacePathLockRegistry
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    wrap_run_workspace,
)
from app.services.tools.builtin.workspace import move_workspace_file_tool, publish_workspace_output_deliverables
from app.services.tools.bindings import ToolContext
from tests.support.artifacts import InMemorySandboxFiles
from tests.support.models import invoke_tool
from tests.support.v2 import create_test_sqlite_engine


class _CountingVolumeInstance:
    def __init__(self, instance_id: str, workspace_dir: Path, registry: dict[str, "_CountingVolumeInstance"]) -> None:
        self.instance_id = instance_id
        self.workspace_dir = workspace_dir
        self._registry = registry
        self.destroyed = False
        self.exec_commands: list[str] = []

    async def execute(self, request) -> SandboxExecResult:
        self.exec_commands.append(request.source)
        return SandboxExecResult(
            exit_code=0,
            stdout=f"ran:{request.source}",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=1,
        )

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(self.instance_id, "opensandbox", "stopped" if self.destroyed else "running")

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.instance_id, None)


class _CountingVolumeBackend:
    backend_name = "opensandbox"
    supports_native_skill_mounts = True
    supports_persistent_workspace_volumes = True
    supports_background_commands = True

    def __init__(self, ws_root: Path) -> None:
        self._ws_root = ws_root
        self._seq = 0
        self.create_calls: list[tuple[str, int | None]] = []
        self.instances: dict[str, _CountingVolumeInstance] = {}
        self.storages: dict[str, InMemorySandboxFiles] = {}

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        return self._ws_root / scope_workspace_subpath(scope_key)

    @property
    def capabilities(self):
        from app.services.sandbox.mounts import BackendCapabilities

        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=True,
            supports_persistent_workspace_volumes=True,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    async def provision(self, mount_plan, identity=None, *, ttl_seconds: int = 1800) -> _CountingVolumeInstance:
        del ttl_seconds
        self._seq += 1
        sid = f"sbx-cnt-{self._seq}"
        ws_dir = self.resolve_workspace_host_dir(mount_plan.scope_key)
        ws_dir.mkdir(parents=True, exist_ok=True)
        (ws_dir / "output").mkdir(parents=True, exist_ok=True)
        inst = _CountingVolumeInstance(sid, ws_dir, self.instances)
        self.instances[sid] = inst
        self.storages[sid] = InMemorySandboxFiles(workspace_dir=ws_dir)
        self.create_calls.append((mount_plan.scope_key, identity.lease_id if identity is not None else None))
        return inst

    async def connect(self, instance_id: str) -> _CountingVolumeInstance | None:
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    def open_workspace_storage(self, instance: _CountingVolumeInstance, *, scope_key=None, lock_registry=None) -> InMemorySandboxFiles:
        del scope_key, lock_registry
        return self.storages[instance.instance_id]

    async def aclose(self) -> None:
        return None


async def _setup_env(tmp_path: Path):
    engine = create_test_sqlite_engine(tmp_path / "storage_decouple.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir(parents=True, exist_ok=True)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
            storage_dir=str(tmp_path / "sandbox-cache"),
            resource_grace_seconds=60,
        ),
    )
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="writer", default_model_id=1))
    return engine, sessions, settings, ws_root


async def _create_run_in_session(
    sessions: async_sessionmaker,
    *,
    session_id: str,
    thread_id: str | None,
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
) -> AgentRun:
    async with sessions.begin() as db:
        existing = await db.get(AgentSession, session_id)
        if existing is None:
            db.add(
                AgentSession(
                    id=session_id,
                    owner_id=1,
                    agent_id=1,
                    thread_id=thread_id or f"t-{session_id}",
                    title=session_id,
                )
            )
        run = await create_run(
            db,
            1,
            input_text="write book",
            agent_id=1,
            session_id=session_id,
            thread_id=thread_id,
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        claimed = await claim_run(db, run.id)
    return claimed


@pytest.mark.anyio
async def test_zero_container_file_operations_and_missing_file_never_cold_starts(tmp_path: Path) -> None:
    """持久化卷模式下，全部纯文件读写与 FileNotFoundError 均在本地 POSIX 存储平面完成（0 容器），仅执行命令时才惰性冷启动容器。"""
    engine, sessions, settings, ws_root = await _setup_env(tmp_path)
    backend = _CountingVolumeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        run = await _create_run_in_session(sessions, session_id="s-zero", thread_id="t-zero")
        ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
        ws = wrap_run_workspace(ws_backend)

        # 不存在的文件：exists/stat/read_bytes/open_readable_file 绝不回退冷启动容器
        assert await ws.exists("/workspace/missing.md") is False
        with pytest.raises(FileNotFoundError):
            await ws.stat("/workspace/missing.md")
        with pytest.raises(FileNotFoundError):
            await ws.read_bytes("/workspace/missing.md")
        with pytest.raises(FileNotFoundError):
            async with ws_backend.open_readable_file("/workspace/missing.md"):
                pass
        assert backend.create_calls == []

        # 完整目录/文件 CRUD 均走本地存储平面（0 容器）
        await ws.make_dir("/workspace/book/chapters")
        await ws.write_bytes("/workspace/book/00-outline.md", b"# Outline\nChapter 1\n")
        assert await ws.exists("/workspace/book/00-outline.md") is True
        st = await ws.stat("/workspace/book/00-outline.md")
        assert st.is_dir is False and st.size == len(b"# Outline\nChapter 1\n")
        assert await ws.read_bytes("/workspace/book/00-outline.md") == b"# Outline\nChapter 1\n"

        async with ws_backend.open_readable_file("/workspace/book/00-outline.md") as local_path:
            assert local_path.read_bytes() == b"# Outline\nChapter 1\n"

        await ws.move("/workspace/book/00-outline.md", "/workspace/book/00-outline-v2.md")
        entries = await ws.list_dir("/workspace/book")
        assert [e.name for e in entries] == ["00-outline-v2.md", "chapters"]
        await ws.remove("/workspace/book/00-outline-v2.md")
        assert await ws.exists("/workspace/book/00-outline-v2.md") is False
        assert backend.create_calls == []

        # 仅当调用 Shell 命令时，才惰性拉起计算沙箱容器
        res = await ws_backend.run("echo hello", shell=True)
        assert res.exit_code == 0 and res.stdout == "ran:echo hello"
        assert len(backend.create_calls) == 1
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_local_storage_rejects_symlinks_enforces_quota_and_serializes_concurrent_writes(tmp_path: Path) -> None:
    """验证 O_NOFOLLOW 拒绝符号链接越界、配额拦截、多子代理共享工作区并发原子写入与引用计数锁自动回收。"""
    outside = tmp_path / "secret.txt"
    outside.write_text("top-secret", encoding="utf-8")
    ws_dir = tmp_path / "ws-sec"
    ws_dir.mkdir(parents=True)
    (ws_dir / "link.txt").symlink_to(outside)
    outside_dir = tmp_path / "outside-dir"
    outside_dir.mkdir()
    (ws_dir / "dirlink").symlink_to(outside_dir)

    registry = WorkspacePathLockRegistry()
    storage = LocalPosixWorkspaceStorage(
        scope_key="t1:u1:session:sec",
        workspace_dir=ws_dir,
        max_workspace_bytes=128,
        max_workspace_files=5,
        lock_registry=registry,
    )

    for op in (
        storage.stat("link.txt"),
        storage.read_bytes("link.txt"),
        storage.write_bytes("link.txt", b"x"),
        storage.remove("link.txt"),
        storage.read_bytes("dirlink/x.txt"),
        storage.write_bytes("dirlink/x.txt", b"x"),
    ):
        with pytest.raises(ValueError, match="符号链接"):
            await op

    # 容量上限拦截
    with pytest.raises(ValueError, match="限制|上限"):
        await storage.write_bytes("big.bin", b"a" * 256)

    # 多协程并发写不同文件 + 并发覆盖同一文件：原子替换不产生脏数据且锁引用计数归零
    big_storage = LocalPosixWorkspaceStorage(
        scope_key="t1:u1:session:conc",
        workspace_dir=tmp_path / "ws-conc",
        max_workspace_bytes=1024 * 1024,
        max_workspace_files=100,
        lock_registry=registry,
    )
    valid_payloads = {f"payload-{i}-" + ("X" * 4096) for i in range(8)}

    async def _write_distinct(idx: int) -> None:
        await big_storage.write_bytes(f"chapters/ch{idx:02d}.md", f"chapter-{idx}".encode("utf-8"))

    async def _write_same(payload: str) -> None:
        await big_storage.write_bytes("shared/merged.md", payload.encode("utf-8"))

    await asyncio.gather(
        *(_write_distinct(i) for i in range(1, 5)),
        *(_write_same(p) for p in valid_payloads),
    )
    for i in range(1, 5):
        assert await big_storage.read_bytes(f"chapters/ch{i:02d}.md") == f"chapter-{i}".encode("utf-8")
    final_shared = (await big_storage.read_bytes("shared/merged.md")).decode("utf-8")
    assert final_shared in valid_payloads
    assert registry.active_lock_count == 0


@pytest.mark.anyio
async def test_storage_lease_protects_gc_publishes_zero_container_outputs_and_cleans_on_destroy(tmp_path: Path) -> None:
    """拼图 C：零容器写入自动登记 HIBERNATED(sandbox_id=None) 账本，防目录 GC 误删、保障 /workspace/output/ 自动发布与会话销毁清理。"""
    engine, sessions, settings, ws_root = await _setup_env(tmp_path)
    backend = _CountingVolumeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        with tenant_scope(1):
            run = await _create_run_in_session(sessions, session_id="s-gc-pub", thread_id="t-gc-pub")
            ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
            cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)

            await cap.workspace.write_bytes("/workspace/output/final-book.md", b"# Final Book\nZero containers!\n")
            assert cap.was_acquired is True
            assert backend.create_calls == []

            # 1) 验证 DB 已幂等写入纯存储态 HIBERNATED 账本行
            scope = resolve_sandbox_scope(run)
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
                assert lease is not None
                assert lease.state == SandboxLeaseState.HIBERNATED
                assert lease.sandbox_id is None

            # 2) 回拨目录 mtime 超过 resource_grace_seconds，验证目录 GC 不会误删
            host_dir = ws_root / scope_workspace_subpath(scope.scope_key)
            assert host_dir.is_dir()
            old_ts = time.time() - 3600
            os.utime(host_dir, (old_ts, old_ts))
            gc_res = await prune_local_tool_directories(sessions, settings=settings.code_sandbox)
            assert gc_res["directories"] == 0
            assert (host_dir / "output" / "final-book.md").is_file()

            # 3) 全程 0 容器自动发布 /workspace/output/final-book.md 为 READY 交付物
            assert run.lease_token is not None
            published = await publish_workspace_output_deliverables(
                sessions,
                run,
                run.lease_token,
                cap,
                settings=settings,
            )
            assert len(published) == 1
            assert published[0]["filename"] == "final-book.md"
            assert backend.create_calls == []

            # 4) 会话删除联动清理账本与宿主机 ws-{hash} 目录
            await destroy_scope_sandbox(
                sessions,
                owner_id=1,
                session_id="s-gc-pub",
                backend=backend,
                settings=settings,
            )
            assert not host_dir.exists()
            async with sessions() as db:
                destroyed = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope.scope_key))
                assert destroyed is not None and destroyed.state == SandboxLeaseState.DESTROYED
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_zero_container_virtual_input_including_generated_artifact_and_local_skills(tmp_path: Path) -> None:
    """拼图 B + 零容器 /input & /skills：个人会话 /input 支持 GENERATED 产物且全程 0 容器读取对象存储与本地 CAS Skill 目录。"""
    engine, sessions, settings, ws_root = await _setup_env(tmp_path)
    backend = _CountingVolumeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings)

    skill_dir = tmp_path / "skill-cas" / "demo-skill"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("# Demo Skill\nBody", encoding="utf-8")
    outside = tmp_path / "secret.md"
    outside.write_text("forbidden", encoding="utf-8")
    (skill_dir / "escape.md").symlink_to(outside)

    async def _fake_skill_loader(_sessions, _run_id: str, _owner_id: int, _settings: AppSettings):
        return [
            SandboxSkillMount(
                name="demo-skill",
                content_hash="a" * 64,
                host_dir=skill_dir,
                volume_sub_path="packages/" + "a" * 64,
            )
        ]

    register_sandbox_skill_mount_loader(_fake_skill_loader)
    try:
        run = await _create_run_in_session(sessions, session_id="s-vin", thread_id="t-vin")
        upload_bytes = b"upload-content"
        gen_bytes = b"generated-outline-content"
        up_key = uuid4().hex
        gen_key = uuid4().hex
        await write_bytes_blob(up_key, upload_bytes, settings=settings.artifact)
        await write_bytes_blob(gen_key, gen_bytes, settings=settings.artifact)

        async with sessions.begin() as db:
            up_art = Artifact(
                id="art-up-1",
                owner_id=1,
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE,
                filename="brief.txt",
                media_type="text/plain",
                byte_size=len(upload_bytes),
                sha256=hashlib.sha256(upload_bytes).hexdigest(),
                storage_key=up_key,
            )
            gen_art = Artifact(
                id="art-gen-1",
                owner_id=1,
                source=ArtifactOrigin.GENERATED,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE,
                filename="outline.md",
                media_type="text/markdown",
                byte_size=len(gen_bytes),
                sha256=hashlib.sha256(gen_bytes).hexdigest(),
                storage_key=gen_key,
            )
            db.add_all([up_art, gen_art])
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id).limit(1))
            assert msg is not None
            db.add_all(
                [
                    AgentMessageAttachment(
                        message_id=msg.id,
                        artifact_id=up_art.id,
                        position=0,
                        filename=up_art.filename,
                        media_type=up_art.media_type,
                        byte_size=up_art.byte_size,
                    ),
                    AgentMessageAttachment(
                        message_id=msg.id,
                        artifact_id=gen_art.id,
                        position=1,
                        filename=gen_art.filename,
                        media_type=gen_art.media_type,
                        byte_size=gen_art.byte_size,
                    ),
                ]
            )

        # 1) 验证 resolve_sandbox_input_artifacts 在个人会话下同时包含 UPLOAD 与 GENERATED 附件
        resolved = await resolve_sandbox_input_artifacts(sessions, run, max_input_bytes=1024 * 1024)
        assert [name for name, _ in resolved] == ["brief.txt", "outline.md"]

        # 2) 验证 SandboxWorkspaceBackend 零容器读取 /input 与 /skills
        ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
        ws = wrap_run_workspace(ws_backend)

        input_entries = await ws.list_dir("/input")
        assert [e.name for e in input_entries] == ["brief.txt", "outline.md"]
        assert await ws.read_bytes("/input/brief.txt") == upload_bytes
        assert await ws.read_bytes("/input/outline.md") == gen_bytes
        async with ws_backend.open_readable_file("/input/outline.md") as p:
            assert p.read_bytes() == gen_bytes
        assert await ws.exists("/input/nonexistent.txt") is False
        with pytest.raises(FileNotFoundError):
            await ws.read_bytes("/input/nonexistent.txt")

        skill_roots = await ws.list_dir("/skills")
        assert [e.name for e in skill_roots] == ["demo-skill"]
        assert await ws.read_bytes("/skills/demo-skill/SKILL.md") == b"# Demo Skill\nBody"
        async with ws_backend.open_readable_file("/skills/demo-skill/SKILL.md") as sp:
            assert sp.read_bytes() == b"# Demo Skill\nBody"
        with pytest.raises(ValueError, match="符号链接"):
            await ws.read_bytes("/skills/demo-skill/escape.md")

        assert backend.create_calls == []
    finally:
        register_sandbox_skill_mount_loader(None)  # type: ignore[arg-type]
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_isolated_subagent_fork_from_parent_and_conflict_safe_merge(tmp_path: Path) -> None:
    """isolated 子代理启动即继承父工作区快照基线，完成时增量原子回流，遇父并发改写则另存冲突副本绝不静默覆盖。"""
    engine, sessions, settings, ws_root = await _setup_env(tmp_path)
    backend = _CountingVolumeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        parent = await _create_run_in_session(sessions, session_id="s-fork", thread_id="t-parent")
        parent_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
        parent_ws = wrap_run_workspace(parent_backend)
        await parent_ws.write_bytes("/workspace/book/00-outline.md", b"# Parent Outline\n")
        await parent_ws.write_bytes("/workspace/book/shared.md", b"v0-baseline")
        await parent_ws.write_bytes("/workspace/output/summary.md", b"v0-summary")

        child = await _create_run_in_session(
            sessions,
            session_id="s-fork",
            thread_id=None,
            parent_run_id=parent.id,
            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
        )
        child_scope = resolve_sandbox_scope(child)
        assert child_scope.parent_scope_key == resolve_sandbox_scope(parent).scope_key
        assert child_scope.ephemeral_compute is True

        child_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child, settings=settings)
        child_ws = wrap_run_workspace(child_backend)

        # 子代理首次读父基线文件（0 容器 Fork-from-Parent）
        assert await child_ws.read_bytes("/workspace/book/00-outline.md") == b"# Parent Outline\n"
        child_host_dir = ws_root / scope_workspace_subpath(child_scope.scope_key)
        assert (child_host_dir / FORK_MANIFEST_FILENAME).is_file()

        # 子代理新增受控输出 + 改写 output/summary.md + 改写继承的 book/shared.md（不得污染父目录）
        await child_ws.write_bytes("/workspace/output/ch01.md", b"# Chapter 1\nDone")
        await child_ws.write_bytes("/workspace/output/summary.md", b"v1-from-child")
        await child_ws.write_bytes("/workspace/book/shared.md", b"child-should-not-overwrite")

        # 父代理在 fork 后同时改写了 output/summary.md（触发写写冲突）
        await parent_ws.write_bytes("/workspace/output/summary.md", b"v1-from-parent")

        # 标记子代理 COMPLETED：close_run 绝不隐式自动回写父工作区，必须由 WorkspaceMergeIntent 从不可变 READY 交付物显式合并
        ch01_bytes = b"# Chapter 1\nDone"
        summary_bytes = b"v1-from-child"
        ch01_key = uuid4().hex
        summary_key = uuid4().hex
        await write_bytes_blob(ch01_key, ch01_bytes, settings=settings.artifact)
        await write_bytes_blob(summary_key, summary_bytes, settings=settings.artifact)
        async with sessions.begin() as db:
            for rel, payload, bkey in (
                ("output/ch01.md", ch01_bytes, ch01_key),
                ("output/summary.md", summary_bytes, summary_key),
            ):
                db.add(
                    Artifact(
                        id=str(uuid4()),
                        owner_id=1,
                        run_id=child.id,
                        publication_key=f"auto:{child.id[:8]}:{rel}",
                        filename=Path(rel).name,
                        media_type="text/markdown",
                        byte_size=len(payload),
                        sha256=hashlib.sha256(payload).hexdigest(),
                        storage_key=bkey,
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path=rel,
                        state=ArtifactState.READY,
                        status=1,
                        is_deleted=0,
                    )
                )
            child_row = await db.get(AgentRun, child.id)
            assert child_row is not None
            child_row.state = RunState.COMPLETED
        await manager.close_run(child.id)
        assert not await parent_ws.exists("/workspace/output/ch01.md")

        commit_res = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child.id,
            manager=manager,
            declared_output_paths=["output/ch01.md", "output/summary.md"],
            settings=settings,
        )
        assert commit_res is not None and commit_res.committed is True
        assert "output/ch01.md" in commit_res.committed_paths

        # 验证父工作区：新增输出显式合并，output/summary.md 未被静默覆盖、冲突副本落盘，继承的 book/shared.md 仍保持原值
        assert await parent_ws.read_bytes("/workspace/output/ch01.md") == b"# Chapter 1\nDone"
        assert await parent_ws.read_bytes("/workspace/output/summary.md") == b"v1-from-parent"
        assert await parent_ws.read_bytes("/workspace/book/shared.md") == b"v0-baseline"
        conflict_path = f"/workspace/output/conflict-{child.thread_id[:8]}/output/summary.md"
        assert await parent_ws.read_bytes(conflict_path) == b"v1-from-child"
        assert backend.create_calls == []
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_bwrap_supports_persistent_workspace_volumes(tmp_path: Path) -> None:
    """LocalBwrapBackend 配置 workspace_dir 后支持持久化工作区子目录，实例销毁后工作区文件保留。"""
    ws_root = tmp_path / "bwrap-ws"
    cs = CodeSandboxSettings(
        backend="bwrap",
        storage_dir=str(tmp_path / "bwrap-cache"),
        workspace_dir=str(ws_root),
    )
    backend = LocalBwrapBackend(cs, allow_unsafe_fallback=True)
    scope_key = "t1:u1:session:bwrap-persist"
    assert backend.supports_persistent_workspace_volumes is True
    expected_dir = ws_root / scope_workspace_subpath(scope_key)
    assert backend.resolve_workspace_host_dir(scope_key) == expected_dir

    inst = await backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key=scope_key, workspace_mode="shared", settings=cs, backend_capabilities=backend.capabilities),
        ttl_seconds=60,
    )
    storage = backend.open_workspace_storage(inst)
    assert storage.workspace_dir == expected_dir
    await storage.write_bytes("notes.txt", b"persist-me")
    root_dir = inst._state.root_dir
    await inst.destroy()

    assert not root_dir.exists()
    assert (expected_dir / "notes.txt").read_bytes() == b"persist-me"


@pytest.mark.anyio
async def test_move_workspace_file_triggers_zero_container_output_auto_publish(tmp_path: Path) -> None:
    """仅调用 move_workspace_file 将既有文件移入 /workspace/output/（未调 write_file/execute_python）亦可零容器自动发布交付物。"""
    engine, sessions, settings, ws_root = await _setup_env(tmp_path)
    backend = _CountingVolumeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    try:
        with tenant_scope(1):
            run = await _create_run_in_session(sessions, session_id="s-move-pub", thread_id="t-move-pub")
            scope = resolve_sandbox_scope(run)
            host_dir = ws_root / scope_workspace_subpath(scope.scope_key)
            host_dir.mkdir(parents=True, exist_ok=True)
            (host_dir / "draft.md").write_text("# Final Draft\nReady for delivery", encoding="utf-8")

            # 挂在 run 上的主能力实例从未直接执行过 write_file / execute_python
            ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
            cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)
            assert cap.was_acquired is False

            # 通过 move_workspace_file 工具（内部独立临时 SandboxWorkspaceBackend）移动文件到 /workspace/output/
            assert run.lease_token is not None
            tool_ctx = ToolContext(
                sessions=sessions,
                run_id=run.id,
                owner_id=run.owner_id,
                lease_token=run.lease_token,
                settings=settings,
                sandbox_manager=manager,
            )
            mover = move_workspace_file_tool(tool_ctx)
            await invoke_tool(
                mover,
                tool_ctx,
                {"source_path": "draft.md", "destination_path": "output/final.md", "overwrite": True},
            )

            assert backend.create_calls == []
            assert manager.has_active_run(run.id) is False
            assert manager.has_storage_run(run.id) is True
            assert cap.was_acquired is True

            published = await publish_workspace_output_deliverables(
                sessions,
                run,
                run.lease_token,
                cap,
                settings=settings,
            )
            assert [art["filename"] for art in published] == ["final.md"]
            assert backend.create_calls == []
    finally:
        await manager.aclose()
        await engine.dispose()
