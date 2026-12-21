# -*- coding: utf-8 -*-
"""支柱一 + 拼图 B/C：沙箱存储平面/计算平面解耦、零容器文件读写、/input & /skills 直读、隔离工作区 Fork/Sync 与 bwrap 持久化卷测试。"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import hashlib
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.artifacts.blob import write_bytes_blob
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import ComputeInstanceStatus, SandboxExecResult
from app.services.sandbox.mounts import (
    SandboxSkillMount,
    scope_workspace_subpath,
)
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    register_sandbox_skill_mount_loader,
)
from app.services.sandbox.storage import LocalPosixWorkspaceStorage, WorkspacePathLockRegistry
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    wrap_run_workspace,
)
from tests.support.artifacts import InMemorySandboxFiles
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

    async def connect(self, instance_id: str, **_kw) -> _CountingVolumeInstance | None:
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
        storage.stat_entry("workspace", "link.txt"),
        storage.read_bytes("link.txt"),
        storage.write_bytes("link.txt", b"x"),
        storage.delete_file("link.txt"),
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
