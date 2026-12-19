# -*- coding: utf-8 -*-
"""验证沙箱资源档位（standard / heavy）与全局活跃容器 LRU 准入回收。"""

from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import ComputeInstanceStatus, SandboxExecResult
from app.services.sandbox.mounts import (
    SandboxResourceSpec,
    SandboxSkillMount,
    resolve_mount_plan,
    resolve_sandbox_resource_spec,
)
from tests.support.sandbox import InMemoryWorkspaceStorage
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    _backend_cache_key,
    register_sandbox_skill_mount_loader,
    resolve_sandbox_scope,
)
from tests.support.v2 import create_test_sqlite_engine


def test_resolve_sandbox_resource_spec_profiles_and_thresholds() -> None:
    """按 5 MiB 阈值选择 standard(2C/2GiB) 与 heavy(4C/4GiB)，且缓存键包含工作区卷配置。"""
    settings = CodeSandboxSettings()
    assert settings.cpus == 2.0
    assert settings.memory_mib == 2048
    assert settings.heavy_cpus == 4.0
    assert settings.heavy_memory_mib == 4096
    assert settings.heavy_input_threshold_bytes == 5 * 1024 * 1024
    assert settings.max_active_containers == 8

    small = resolve_sandbox_resource_spec(settings, input_bytes=5 * 1024 * 1024 - 1)
    assert small == SandboxResourceSpec(profile="standard", cpus=2.0, memory_mib=2048)

    large = resolve_sandbox_resource_spec(settings, input_bytes=5 * 1024 * 1024)
    assert large == SandboxResourceSpec(profile="heavy", cpus=4.0, memory_mib=4096)

    disabled = CodeSandboxSettings(heavy_input_threshold_bytes=0)
    assert resolve_sandbox_resource_spec(disabled, input_bytes=50 * 1024 * 1024) == SandboxResourceSpec(
        profile="standard",
        cpus=2.0,
        memory_mib=2048,
    )

    base_app = AppSettings()
    assert _backend_cache_key(base_app) != _backend_cache_key(
        AppSettings(code_sandbox=CodeSandboxSettings(workspace_volume="pvc-a"))
    )
    assert _backend_cache_key(base_app) != _backend_cache_key(
        AppSettings(code_sandbox=CodeSandboxSettings(workspace_dir="/tmp/ws-a"))
    )
    assert _backend_cache_key(base_app) != _backend_cache_key(
        AppSettings(code_sandbox=CodeSandboxSettings(workspace_max_bytes=1234))
    )
    assert _backend_cache_key(base_app) != _backend_cache_key(
        AppSettings(code_sandbox=CodeSandboxSettings(workspace_max_files=42))
    )


@pytest.mark.anyio
async def test_opensandbox_backend_uses_warm_pool_for_standard_and_bypasses_for_heavy(monkeypatch: pytest.MonkeyPatch) -> None:
    """standard 档走预热池，heavy 档跳过预热池并以 4.0 CPU / 4096Mi 直接创建。"""
    settings = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:8080",
        warm_pool_max_idle=1,
        workspace_volume="",
        workspace_dir="",
    )
    backend = OpenSandboxBackend(settings)

    pool_sandbox = SimpleNamespace(
        id="sb-pool-1",
        files=SimpleNamespace(create_directories=AsyncMock()),
        commands=SimpleNamespace(run=AsyncMock()),
    )
    fake_pool = SimpleNamespace(acquire=AsyncMock(return_value=pool_sandbox))
    ensure_pool_mock = AsyncMock(return_value=fake_pool)
    monkeypatch.setattr(backend, "_ensure_pool", ensure_pool_mock)

    direct_sandbox = SimpleNamespace(
        id="sb-heavy-1",
        files=SimpleNamespace(create_directories=AsyncMock()),
        commands=SimpleNamespace(run=AsyncMock()),
    )
    create_calls: list[dict] = []

    async def fake_sandbox_create(image: str, **kwargs):
        create_calls.append({"image": image, **kwargs})
        return direct_sandbox

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", fake_sandbox_create)

    std_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key="u1:session:s-std",
        workspace_mode="shared",
        settings=settings,
        input_bytes=0,
        backend_capabilities=backend.capabilities,
    )
    std_inst = await backend.provision(std_plan, ttl_seconds=600)
    assert std_inst.instance_id == "sb-pool-1"
    ensure_pool_mock.assert_awaited_once_with(image=settings.image, cpus=2.0, memory_mib=2048)
    assert create_calls == []

    ensure_pool_mock.reset_mock()
    heavy_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key="u1:session:s-heavy",
        workspace_mode="shared",
        settings=settings,
        input_bytes=settings.heavy_input_threshold_bytes,
        backend_capabilities=backend.capabilities,
    )
    heavy_inst = await backend.provision(heavy_plan, ttl_seconds=600)
    assert heavy_inst.instance_id == "sb-heavy-1"
    ensure_pool_mock.assert_not_called()
    assert len(create_calls) == 1
    assert create_calls[0]["resource"] == {"cpu": "4.0", "memory": "4096Mi"}


class _RecordingComputeInstance:
    def __init__(self, instance_id: str, scope_key: str) -> None:
        self.instance_id = instance_id
        self.scope_key = scope_key
        self.destroyed = False

    async def execute(self, request) -> SandboxExecResult:
        del request
        return SandboxExecResult(0, "", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(self.instance_id, "recording", "stopped" if self.destroyed else "running")

    async def destroy(self) -> None:
        self.destroyed = True


class _RecordingSandboxBackend:
    backend_name = "recording"
    supports_native_skill_mounts = False
    supports_persistent_workspace_volumes = False
    supports_background_commands = True

    def __init__(self) -> None:
        self.created_specs: list[tuple[str, SandboxResourceSpec | None]] = []
        self.instances: dict[str, _RecordingComputeInstance] = {}
        self.storages: dict[str, InMemoryWorkspaceStorage] = {}
        self._seq = 0

    @property
    def capabilities(self):
        from app.services.sandbox.mounts import BackendCapabilities

        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=self.supports_native_skill_mounts,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    async def provision(self, mount_plan, identity=None, *, ttl_seconds: int = 1800) -> _RecordingComputeInstance:
        del identity, ttl_seconds
        self._seq += 1
        sid = f"rec-{self._seq}"
        inst = _RecordingComputeInstance(sid, mount_plan.scope_key)
        self.instances[sid] = inst
        self.storages[sid] = InMemoryWorkspaceStorage()
        self.created_specs.append((mount_plan.scope_key, mount_plan.resource_spec))
        return inst

    async def connect(self, instance_id: str) -> _RecordingComputeInstance | None:
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    def open_workspace_storage(self, instance: _RecordingComputeInstance, *, scope_key=None, lock_registry=None) -> InMemoryWorkspaceStorage:
        del scope_key, lock_registry
        return self.storages.setdefault(instance.instance_id, InMemoryWorkspaceStorage())

    async def aclose(self) -> None:
        return None


async def _make_session_db(tmp_path: Path):
    engine = create_test_sqlite_engine(tmp_path / "sandbox_profiles.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
    return engine, sessions


async def _create_claimed_run(
    sessions: async_sessionmaker,
    *,
    session_id: str,
    attachment_bytes: int | None = None,
) -> AgentRun:
    async with sessions.begin() as db:
        db.add(AgentSession(id=session_id, owner_id=1, agent_id=1, thread_id=f"t-{session_id}", title=session_id))
        run = await create_run(
            db,
            1,
            input_text="analyze",
            agent_id=1,
            session_id=session_id,
            thread_id=f"t-{session_id}",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        if attachment_bytes is not None:
            art = Artifact(
                id=f"art-{session_id}",
                owner_id=1,
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE,
                filename="data.xlsx",
                media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                byte_size=attachment_bytes,
                sha256="0" * 64,
                storage_key=f"blob-{session_id}",
            )
            db.add(art)
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id).limit(1))
            assert msg is not None
            db.add(
                AgentMessageAttachment(
                    message_id=msg.id,
                    artifact_id=art.id,
                    position=0,
                    filename=art.filename,
                    media_type=art.media_type,
                    byte_size=art.byte_size,
                )
            )
        claimed = await claim_run(db, run.id)
    return claimed


@pytest.mark.anyio
async def test_session_manager_auto_selects_heavy_profile_for_large_attachments(tmp_path: Path) -> None:
    """run 附件总字节 >= 5 MiB 自动选用 heavy，小于 5 MiB 选用 standard。"""
    engine, sessions = await _make_session_db(tmp_path)
    backend = _RecordingSandboxBackend()
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(max_active_containers=8),
    )
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        small_run = await _create_claimed_run(sessions, session_id="s-small", attachment_bytes=1024 * 1024)
        large_run = await _create_claimed_run(sessions, session_id="s-large", attachment_bytes=6 * 1024 * 1024)

        await manager.acquire_for_run(sessions, small_run, settings, hydrate=False)
        await manager.acquire_for_run(sessions, large_run, settings, hydrate=False)

        assert len(backend.created_specs) == 2
        assert backend.created_specs[0][1] == SandboxResourceSpec(profile="standard", cpus=2.0, memory_mib=2048)
        assert backend.created_specs[1][1] == SandboxResourceSpec(profile="heavy", cpus=4.0, memory_mib=4096)
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_session_manager_evicts_oldest_idle_lease_on_max_active_containers(tmp_path: Path) -> None:
    """活跃沙箱达到 max_active_containers 上限时，按 last_active_at 优先 LRU 回收最久空闲租约，跳过运行中租约。"""
    engine, sessions = await _make_session_db(tmp_path)
    backend = _RecordingSandboxBackend()
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(max_active_containers=2),
    )
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        run_busy = await _create_claimed_run(sessions, session_id="s-busy")
        run_old_idle = await _create_claimed_run(sessions, session_id="s-old-idle")
        run_new_idle = await _create_claimed_run(sessions, session_id="s-new-idle")
        run_incoming = await _create_claimed_run(sessions, session_id="s-incoming")

        # 准备 3 个历史 ACTIVE 租约：s-busy（最早但仍在运行）、s-old-idle（最久空闲）、s-new-idle（较新空闲）
        now = shanghai_now(naive=True)
        for sid, scope_key in [
            ("sb-busy", "u1:session:s-busy"),
            ("sb-old", "u1:session:s-old-idle"),
            ("sb-new", "u1:session:s-new-idle"),
        ]:
            backend.instances[sid] = _RecordingComputeInstance(sid, scope_key)

        async with sessions.begin() as db:
            # 将两个空闲租约对应的 run 标记为已完成，s-busy 保持 RUNNING
            for r in (run_old_idle, run_new_idle):
                row = await db.get(AgentRun, r.id)
                assert row is not None
                row.state = RunState.COMPLETED
            db.add_all(
                [
                    SandboxLease(
                        scope_key="u1:session:s-busy",
                        owner_id=1,
                        session_id="s-busy",
                        provider="recording",
                        sandbox_id="sb-busy",
                        state=SandboxLeaseState.ACTIVE,
                        last_active_at=now - timedelta(minutes=30),
                        idle_expires_at=now + timedelta(minutes=10),
                    ),
                    SandboxLease(
                        scope_key="u1:session:s-old-idle",
                        owner_id=1,
                        session_id="s-old-idle",
                        provider="recording",
                        sandbox_id="sb-old",
                        state=SandboxLeaseState.ACTIVE,
                        last_active_at=now - timedelta(minutes=20),
                        idle_expires_at=now + timedelta(minutes=10),
                    ),
                    SandboxLease(
                        scope_key="u1:session:s-new-idle",
                        owner_id=1,
                        session_id="s-new-idle",
                        provider="recording",
                        sandbox_id="sb-new",
                        state=SandboxLeaseState.ACTIVE,
                        last_active_at=now - timedelta(minutes=5),
                        idle_expires_at=now + timedelta(minutes=10),
                    ),
                ]
            )

        # max_active_containers=2，当前 3 个活跃，准备创建第 4 个 -> excess=2：
        # s-busy 因运行中被跳过，s-old-idle 与 s-new-idle 被按 LRU 依次回收
        await manager.acquire_for_run(sessions, run_incoming, settings, hydrate=False)

        assert backend.instances["sb-busy"].destroyed is False
        assert backend.instances["sb-old"].destroyed is True
        assert backend.instances["sb-new"].destroyed is True

        async with sessions() as db:
            leases = {
                row.scope_key: row
                for row in (await db.scalars(select(SandboxLease))).all()
            }
            assert leases["u1:session:s-busy"].state == SandboxLeaseState.ACTIVE
            assert leases["u1:session:s-old-idle"].state == SandboxLeaseState.HIBERNATED
            assert leases["u1:session:s-new-idle"].state == SandboxLeaseState.HIBERNATED
            incoming_scope = resolve_sandbox_scope(run_incoming).scope_key
            assert leases[incoming_scope].state == SandboxLeaseState.ACTIVE
            assert run_busy.id is not None
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_acquire_resolves_inputs_once_and_rebuild_does_not_over_evict(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """acquire_for_run 仅查询一次输入附件，且原生 Skill 挂载重建排除自身 scope 避免误驱逐空闲容器。"""
    from app.services.sandbox import lifecycle as sessions_mod

    engine, sessions = await _make_session_db(tmp_path)
    backend = _RecordingSandboxBackend()
    backend.supports_native_skill_mounts = True
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(max_active_containers=2),
    )
    manager = SandboxSessionManager(backend=backend, settings=settings)

    resolve_calls = 0
    orig_resolve = sessions_mod.resolve_sandbox_input_artifacts

    async def _counting_resolve(*args, **kwargs):
        nonlocal resolve_calls
        resolve_calls += 1
        return await orig_resolve(*args, **kwargs)

    monkeypatch.setattr(sessions_mod, "resolve_sandbox_input_artifacts", _counting_resolve)

    current_mounts: list[SandboxSkillMount] = [
        SandboxSkillMount("demo-skill", "1" * 64, tmp_path / "s1", f"packages/{'1' * 64}")
    ]

    async def _loader(_sessions, _run_id: str, _owner_id: int, _settings: AppSettings) -> list[SandboxSkillMount]:
        return list(current_mounts)

    prev_loader = sessions_mod._SANDBOX_SKILL_MOUNT_LOADER.capture()
    register_sandbox_skill_mount_loader(_loader)
    try:
        run_a = await _create_claimed_run(sessions, session_id="s-rebuild-a")
        run_idle = await _create_claimed_run(sessions, session_id="s-idle-b")

        # 1) acquire_for_run(hydrate=True) 仅触发 1 次 resolve_sandbox_input_artifacts
        await manager.acquire_for_run(sessions, run_a, settings, hydrate=True)
        assert resolve_calls == 1

        # 2) 创建第二个空闲租约（共 2 个 ACTIVE，等于 max_active_containers=2）
        await manager.acquire_for_run(sessions, run_idle, settings, hydrate=False)
        await manager.close_run(run_idle.id)
        async with sessions.begin() as db:
            idle_row = await db.get(AgentRun, run_idle.id)
            assert idle_row is not None
            idle_row.state = RunState.COMPLETED
        idle_sid = next(sid for sid, inst in backend.instances.items() if "s-idle-b" in inst.scope_key)

        # 3) run_a 变更 Skill 触发重建：排除自身 scope 后剩余 1 < max_active(2)，不得误驱逐 s-idle-b
        current_mounts[:] = [
            SandboxSkillMount("demo-skill", "2" * 64, tmp_path / "s2", f"packages/{'2' * 64}")
        ]
        resolve_calls = 0
        await manager.acquire_for_run(sessions, run_a, settings, hydrate=True)
        assert resolve_calls == 1
        assert backend.instances[idle_sid].destroyed is False
        async with sessions() as db:
            idle_lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-idle-b"))
            assert idle_lease is not None and idle_lease.state == SandboxLeaseState.ACTIVE
    finally:
        sessions_mod._SANDBOX_SKILL_MOUNT_LOADER.restore(prev_loader)
        await manager.aclose()
        await engine.dispose()
