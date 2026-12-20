# -*- coding: utf-8 -*-
"""P0-4 / P1-9..P1-13 / P2-7..P2-8 沙箱重连契约、底层隔离实效、非持久卷闭环与产物事务解耦回归测试。"""

from __future__ import annotations

from decimal import Decimal
import hashlib
import json
from pathlib import Path
import resource
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

from opensandbox.models.execd import Execution, ExecutionLogs, OutputMessage
import pytest
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.tenant import Tenant
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.sandbox import WorkspaceMergeIntent
from app.models.session import AgentSession
from app.services.artifacts.blob import write_bytes_blob
from app.services.artifacts.codecs import ArtifactQuotaExceededError
from app.services.artifacts.store import (
    save_deliverable_text,
    save_inbox_overflow_artifact,
    stage_generated_artifact,
    stage_immutable_package_artifact,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.backends.bwrap import LocalBwrapBackend, _make_rlimit_preexec
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend, OpenSandboxComputeInstance
from app.services.sandbox.compute import ComputeExecRequest, ComputeExecResult, ComputeInstanceStatus
from app.services.sandbox.lifecycle import SandboxSessionManager, resolve_sandbox_scope
from app.services.sandbox.mounts import (
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract,
    ProvisioningIdentity,
    SandboxConfigurationError,
    SandboxSkillMount,
    WorkspaceOutputConflictError,
    resolve_mount_plan,
)
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    ensure_workspace_merge_intent_in_tx,
)
from app.services.tools.bindings import ToolContext, ToolSourceContext
from app.services.tools.builtin.workspace import WorkspaceToolSource
from tests.support.artifacts import InMemorySandboxFiles
from tests.support.v2 import create_test_sqlite_engine, seed_model


def _make_execution(exit_code: int = 0, stdout: str = "", stderr: str = "") -> Execution:
    return Execution(
        id="exec-1",
        exit_code=exit_code,
        logs=ExecutionLogs(
            stdout=[OutputMessage(text=stdout, timestamp=0)] if stdout else [],
            stderr=[OutputMessage(text=stderr, timestamp=0)] if stderr else [],
        ),
    )


async def _seed_basic_entities(sessions: async_sessionmaker[Any]) -> None:
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="u1", password="x", role="admin"))
        seed_model(db, model_id=1, verified_capabilities=("text", "tools"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent-1", default_model_id=1))
        db.add(AgentSession(id="sess-1", owner_id=1, agent_id=1, thread_id="th-1", title="test"))


async def _create_claimed_run(
    sessions: async_sessionmaker[Any],
    *,
    session_id: str | None = "sess-1",
    thread_id: str | None = "th-1",
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
) -> AgentRun:
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            input_text="run task",
            agent_id=1,
            model_id=1,
            session_id=session_id,
            thread_id=thread_id,
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=1024,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id)


# ---------------------------------------------------------------------------
# 1. [P0-4] OpenSandbox 跨轮重连契约水合 & 策略收紧受控重建
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p0_4_opensandbox_reconnect_hydrates_contract_and_rebuilds_on_tightened_network_deny(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """跨轮重连应从 provisioned_contract 水合 network_deny/workspace_readonly；策略收紧时受控销毁重建而非崩溃。"""
    engine = create_test_sqlite_engine(tmp_path / "p0_4_osb.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await _seed_basic_entities(sessions)

    created_remotes: list[Any] = []
    remote_by_id: dict[str, Any] = {}

    class _FakeRemoteSandbox:
        def __init__(self, sid: str, *, network_policy: Any, create_kwargs: dict[str, Any]) -> None:
            self.id = sid
            self.network_policy = network_policy
            self.create_kwargs = create_kwargs
            self.killed = False
            self.closed = False

            async def _read_bytes(path: str) -> bytes:
                if ".yp-out-" in path:
                    return b'{"ok": true}'
                return b""

            async def _read_bytes_stream(_path: str, **_kw: Any) -> Any:
                from app.services.sandbox.mounts import build_safe_tar_gz

                empty_tar = build_safe_tar_gz({})

                async def _gen() -> Any:
                    yield empty_tar

                return _gen()

            self.files = SimpleNamespace(
                create_directories=AsyncMock(),
                write_file=AsyncMock(),
                read_bytes=AsyncMock(side_effect=_read_bytes),
                read_bytes_stream=AsyncMock(side_effect=_read_bytes_stream),
                search=AsyncMock(return_value=[]),
                delete_files=AsyncMock(),
            )
            self.commands = SimpleNamespace(
                run=AsyncMock(return_value=_make_execution(0, stdout="{}")),
                interrupt=AsyncMock(),
            )

        async def get_info(self) -> Any:
            return SimpleNamespace(status=SimpleNamespace(state="RUNNING"))

        async def renew(self, _ttl: Any) -> None:
            return None

        async def kill(self) -> None:
            self.killed = True

        async def close(self) -> None:
            self.closed = True

    async def _fake_create(image: str, **kwargs: Any) -> _FakeRemoteSandbox:
        sid = f"osb-inst-{len(created_remotes) + 1}"
        remote = _FakeRemoteSandbox(sid, network_policy=kwargs.get("network_policy"), create_kwargs={"image": image, **kwargs})
        created_remotes.append(remote)
        remote_by_id[sid] = remote
        return remote

    async def _fake_connect(instance_id: str, **_kwargs: Any) -> _FakeRemoteSandbox:
        remote = remote_by_id.get(instance_id)
        if remote is None or remote.killed:
            raise RuntimeError("404 not found")
        return remote

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_create)
    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.connect", _fake_connect)

    # 场景 A：Turn 1 以 network_deny=True 创建，Turn 2 模拟进程重启后用新 Manager 重连，必须无损复用同一容器
    cs_deny = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:18090",
        enable_network_deny_policy=True,
        warm_pool_max_idle=0,
    )
    settings_deny = AppSettings(artifact=ArtifactStorageSettings(), code_sandbox=cs_deny)
    backend1 = OpenSandboxBackend(cs_deny, supports_network_deny=True)
    mgr1 = SandboxSessionManager(backend=backend1, settings=settings_deny, owns_backend=False)
    try:
        run1 = await _create_claimed_run(sessions)
        h1 = await mgr1.acquire_for_run(sessions, run1, settings_deny, hydrate=False)
        assert h1.compute.instance_id == "osb-inst-1"
        assert (await h1.compute.inspect()).network_deny is True
        await mgr1.close_run(run1.id)
        async with sessions.begin() as db:
            r1 = await db.get(AgentRun, run1.id)
            assert r1 is not None
            r1.state = RunState.COMPLETED
            r1.active_thread_id = None

        # 新建 backend2/mgr2 模拟跨轮/跨进程重连
        backend2 = OpenSandboxBackend(cs_deny, supports_network_deny=True)
        mgr2 = SandboxSessionManager(backend=backend2, settings=settings_deny, owns_backend=False)
        try:
            run2 = await _create_claimed_run(sessions)
            h2 = await mgr2.acquire_for_run(sessions, run2, settings_deny, hydrate=False)
            assert h2.compute.instance_id == "osb-inst-1"
            assert (await h2.compute.inspect()).network_deny is True
            assert len(created_remotes) == 1
        finally:
            await mgr2.aclose()

        # 场景 B：Turn 3 以 network_deny=False 创建新会话，Turn 4 策略动态收紧为 network_deny=True，
        # 无论重连路径还是句柄缓存路径都必须受控销毁并重建，不得直接抛 SandboxConfigurationError
        async with sessions.begin() as db:
            db.add(AgentSession(id="sess-tighten", owner_id=1, agent_id=1, thread_id="th-t", title="tighten"))
        cs_open = CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            enable_network_deny_policy=False,
            warm_pool_max_idle=0,
        )
        settings_open = AppSettings(artifact=ArtifactStorageSettings(), code_sandbox=cs_open)
        run3 = await _create_claimed_run(sessions, session_id="sess-tighten", thread_id="th-t")
        h3 = await mgr1.acquire_for_run(sessions, run3, settings_open, hydrate=False)
        old_id = h3.compute.instance_id
        assert (await h3.compute.inspect()).network_deny is False

        # B1: 同进程缓存句柄路径策略收紧 -> 自动销毁并重建
        h3_rebuilt = await mgr1.acquire_for_run(sessions, run3, settings_deny, hydrate=False)
        assert h3_rebuilt.compute.instance_id != old_id
        assert remote_by_id[old_id].killed is True
        assert (await h3_rebuilt.compute.inspect()).network_deny is True
        await mgr1.close_run(run3.id)

        # B2: 跨进程重连路径策略收紧 -> 自动销毁并重建
        async with sessions.begin() as db:
            db.add(AgentSession(id="sess-tighten-2", owner_id=1, agent_id=1, thread_id="th-t2", title="tighten2"))
        run4 = await _create_claimed_run(sessions, session_id="sess-tighten-2", thread_id="th-t2")
        h4 = await mgr1.acquire_for_run(sessions, run4, settings_open, hydrate=False)
        old_id4 = h4.compute.instance_id
        await mgr1.close_run(run4.id)
        async with sessions.begin() as db:
            r4 = await db.get(AgentRun, run4.id)
            assert r4 is not None
            r4.state = RunState.COMPLETED
            r4.active_thread_id = None

        backend3 = OpenSandboxBackend(cs_deny, supports_network_deny=True)
        mgr3 = SandboxSessionManager(backend=backend3, settings=settings_deny, owns_backend=False)
        try:
            run5 = await _create_claimed_run(sessions, session_id="sess-tighten-2", thread_id="th-t2")
            h5 = await mgr3.acquire_for_run(sessions, run5, settings_deny, hydrate=False)
            assert h5.compute.instance_id != old_id4
            assert remote_by_id[old_id4].killed is True
            assert (await h5.compute.inspect()).network_deny is True
        finally:
            await mgr3.aclose()
    finally:
        await mgr1.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 2. [P1-9] LocalBwrapBackend 能力声明、connect 契约水合、tmpfs --size 与 rlimits
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p1_9_bwrap_capabilities_connect_hydration_and_rlimits(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """LocalBwrapBackend 诚实声明 supports_resource_limits=False，补齐 tmpfs --size、RLIMIT_NPROC/FSIZE 及 connect 恢复。"""
    ws_root = tmp_path / "bwrap-ws"
    ws_root.mkdir()
    skill_dir = tmp_path / "skill-alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text("# Alpha", encoding="utf-8")

    cs = CodeSandboxSettings(
        backend="bwrap",
        storage_dir=str(tmp_path / "bwrap-store"),
        workspace_dir=str(ws_root),
        enable_network_deny_policy=True,
    )
    backend1 = LocalBwrapBackend(cs, allow_unsafe_fallback=True)
    backend1._bwrap_mode = "full"
    backend1._bwrap_bin = "/usr/bin/bwrap"

    # 1) 诚实声明不支持 CPU/内存硬限
    assert backend1.capabilities.supports_resource_limits is False

    skill_mount = SandboxSkillMount(
        name="alpha",
        content_hash="abc123",
        host_dir=skill_dir,
        volume_sub_path="alpha/abc123",
    )
    plan = resolve_mount_plan(
        tenant_id=1,
        scope_key="t1:ro:run-99",
        workspace_mode="readonly",
        settings=cs,
        workspace_source_scope_key="t1:u1:session:s99",
        skill_mounts=(skill_mount,),
        backend_capabilities=backend1.capabilities,
    )
    # 预先创建只读源目录使 has_persistent_workspace=True
    src_dir = backend1.resolve_workspace_host_dir("t1:u1:session:s99")
    assert src_dir is not None
    src_dir.mkdir(parents=True, exist_ok=True)

    inst1 = await backend1.provision(plan, ttl_seconds=300)
    cmd, _ = inst1._wrap_command(["/bin/true"], cwd_inside="/workspace")
    tmpfs_idx = cmd.index("--tmpfs")
    assert tmpfs_idx >= 2
    assert cmd[tmpfs_idx - 2] == "--size"
    assert int(cmd[tmpfs_idx - 1]) == plan.limits.tmp_max_bytes

    # 2) 验证 _make_rlimit_preexec 设置了 RLIMIT_NPROC 与 RLIMIT_FSIZE
    recorded_rlimits: dict[int, tuple[int, int]] = {}
    orig_getrlimit = resource.getrlimit

    def _fake_setrlimit(kind: int, limits: tuple[int, int]) -> None:
        recorded_rlimits[kind] = limits

    monkeypatch.setattr(resource, "setrlimit", _fake_setrlimit)
    monkeypatch.setattr(resource, "getrlimit", orig_getrlimit)
    preexec = _make_rlimit_preexec(30, max_open_files=256, max_file_bytes=1024 * 1024, max_processes=128)
    preexec()
    assert resource.RLIMIT_NPROC in recorded_rlimits
    assert resource.RLIMIT_FSIZE in recorded_rlimits
    assert resource.RLIMIT_NOFILE in recorded_rlimits
    assert resource.RLIMIT_CPU in recorded_rlimits

    # 3) 新建 backend2 模拟进程重启，connect 必须按 provisioned_contract + mount_plan 恢复全部只读/技能/持久卷状态
    contract = ProvisionedSandboxContract.from_mount_plan(
        tenant_id=1,
        owner_id=1,
        scope_key=plan.scope_key,
        workspace_readonly=True,
        mount_plan=plan,
        skill_mount_hashes={"skill_mount:alpha": "abc123"},
        require_network_deny=True,
    )
    backend2 = LocalBwrapBackend(cs, allow_unsafe_fallback=True)
    backend2._bwrap_mode = "full"
    backend2._bwrap_bin = "/usr/bin/bwrap"
    reconnected = await backend2.connect(
        inst1.instance_id,
        provisioned_contract=contract,
        mount_plan=plan,
    )
    assert reconnected is not None
    status = await reconnected.inspect()
    assert status.workspace_readonly is True
    assert status.network_deny is True
    assert status.has_persistent_workspace is True
    cmd2, _ = reconnected._wrap_command(["/bin/true"], cwd_inside="/workspace")
    assert "--ro-bind" in cmd2
    assert "/skills/alpha" in cmd2
    assert str(src_dir) in cmd2


# ---------------------------------------------------------------------------
# 3. [P1-9] OpenSandbox /input 与无卷只读 /workspace 加固
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p1_9_opensandbox_input_and_readonly_workspace_hardening(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """验证 Dockerfile 0555、provision 555 目录、/input 篡改检测自愈以及无卷只读 /workspace 篡改拦截。"""
    # 1) Dockerfile 收紧 /input 与 /skills 为 0555
    dockerfile_text = Path("docker/Dockerfile.code-sandbox").read_text(encoding="utf-8")
    assert "chmod 0555 /input /skills" in dockerfile_text

    # 2) OpenSandboxBackend.provision 创建 /input 与 /skills 使用 mode=555
    created_dir_modes: dict[str, int] = {}

    class _FakeFiles:
        async def create_directories(self, entries: list[Any]) -> None:
            for e in entries:
                created_dir_modes[str(e.path)] = int(e.mode)

    fake_remote = SimpleNamespace(
        id="osb-hard-1",
        files=_FakeFiles(),
        commands=SimpleNamespace(run=AsyncMock(), interrupt=AsyncMock()),
        kill=AsyncMock(),
        close=AsyncMock(),
    )

    async def _fake_create(*_a: Any, **_kw: Any) -> Any:
        return fake_remote

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_create)
    cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:18090",
        warm_pool_max_idle=0,
    )
    backend = OpenSandboxBackend(cs, supports_network_deny=True)
    plan = resolve_mount_plan(
        tenant_id=1,
        scope_key="t1:u1:session:hard",
        workspace_mode="readonly",
        settings=cs,
        backend_capabilities=backend.capabilities,
    )
    await backend.provision(plan, ttl_seconds=300)
    assert created_dir_modes.get("/input") == 555
    assert created_dir_modes.get("/skills") == 555

    # 3) /input 跨轮篡改检测与自动修复（阻断 10001 用户 chmod u+w 跨轮污染）
    engine = create_test_sqlite_engine(tmp_path / "p1_9_input.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await _seed_basic_entities(sessions)
    art_settings = ArtifactStorageSettings(s3_bucket="test-p1-9-input", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    settings = AppSettings(artifact=art_settings, code_sandbox=cs)

    authentic_bytes = b"authentic-brief-content"
    authentic_sha = hashlib.sha256(authentic_bytes).hexdigest()
    brief_key = "a" * 32
    await write_bytes_blob(brief_key, authentic_bytes, settings=art_settings)
    async with sessions.begin() as db:
        db.add(
            Artifact(
                id="art-brief-1",
                owner_id=1,
                filename="brief.txt",
                media_type="text/plain",
                byte_size=len(authentic_bytes),
                sha256=authentic_sha,
                storage_key=brief_key,
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                status=1,
                is_deleted=0,
            )
        )

    class _TamperableInputStorage(InMemorySandboxFiles):
        def __init__(self) -> None:
            super().__init__()
            self.input_dir_writable = False
            self.reseal_count = 0

        async def verify_input_manifest(
            self,
            expected_inputs: dict[str, dict[str, Any]],
        ) -> tuple[set[str], list[str], bool]:
            """返回 (需重水合的文件名集合, 发现的非法注入文件列表, 目录/文件权限是否被篡改)。"""
            corrupted: set[str] = set()
            rogue: list[str] = []
            for name, meta in expected_inputs.items():
                actual = self.inputs.get(name)
                if actual is None or len(actual) != int(meta.get("byte_size", -1)) or hashlib.sha256(actual).hexdigest() != str(meta.get("sha256", "")):
                    corrupted.add(name)
            for name in list(self.inputs.keys()):
                if name not in expected_inputs:
                    rogue.append(name)
            return corrupted, rogue, self.input_dir_writable

        async def reseal_input_permissions(self) -> None:
            self.input_dir_writable = False
            self.reseal_count += 1

    storage = _TamperableInputStorage()

    class _FakeCompute:
        def __init__(self, iid: str) -> None:
            self.instance_id = iid

        async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
            del request
            return ComputeExecResult(0, "", "", False, False, 1)

        async def cancel(self, execution_id: str | None = None) -> bool:
            del execution_id
            return False

        async def inspect(self) -> ComputeInstanceStatus:
            return ComputeInstanceStatus(self.instance_id, "opensandbox", "running", False, True)

        async def destroy(self) -> None:
            return None

    class _FakeBackend:
        backend_name = "opensandbox"
        supports_background_commands = True
        supports_native_skill_mounts = False
        supports_persistent_workspace_volumes = False

        def __init__(self) -> None:
            self.inst: _FakeCompute | None = None

        @property
        def capabilities(self) -> BackendCapabilities:
            return BackendCapabilities(
                backend_name="opensandbox",
                supports_readonly_workspace=True,
                supports_readonly_input=True,
                supports_network_deny=True,
                supports_native_skill_mounts=False,
                supports_persistent_workspace_volumes=False,
                supports_background_commands=True,
                supports_pid_isolation=True,
                supports_resource_limits=True,
            )

        async def provision(self, mount_plan: MountPlan, identity: ProvisioningIdentity | None = None, *, ttl_seconds: int = 1800) -> _FakeCompute:
            del mount_plan, identity, ttl_seconds
            self.inst = _FakeCompute("fake-osb-input-1")
            return self.inst

        async def connect(self, instance_id: str, **_kw: Any) -> _FakeCompute | None:
            return self.inst if self.inst and self.inst.instance_id == instance_id else None

        def open_workspace_storage(self, instance: Any, **_kw: Any) -> _TamperableInputStorage:
            del instance
            return storage

        async def aclose(self) -> None:
            return None

    mgr = SandboxSessionManager(backend=_FakeBackend(), settings=settings, owns_backend=False)
    try:
        run1 = await _create_claimed_run(sessions)
        async with sessions.begin() as db:
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run1.id, AgentRunMessage.role == "user"))
            assert msg is not None
            db.add(
                AgentMessageAttachment(
                    message_id=msg.id,
                    artifact_id="art-brief-1",
                    position=0,
                    filename="brief.txt",
                    media_type="text/plain",
                    byte_size=len(authentic_bytes),
                )
            )
        await mgr.acquire_for_run(sessions, run1, settings, hydrate=True)
        assert storage.inputs == {"brief.txt": authentic_bytes}

        # 模拟容器内 10001 用户执行 chmod u+w /input 并篡改 brief.txt 且注入 evil.txt
        storage.input_dir_writable = True
        storage.inputs["brief.txt"] = b"POISONED-CONTENT"
        storage.inputs["evil.txt"] = b"ROGUE-FILE"

        # 下一轮重用水合必须检测到摘要不匹配、清除 rogue 文件、从不可变对象存储恢复 authentic_bytes 并重新封印权限
        await mgr.acquire_for_run(sessions, run1, settings, hydrate=True)
        assert storage.inputs == {"brief.txt": authentic_bytes}
        assert "evil.txt" not in storage.inputs
        assert storage.input_dir_writable is False
        assert storage.reseal_count >= 1
    finally:
        await mgr.aclose()
        await engine.dispose()

    # 4) OpenSandboxComputeInstance 无卷只读 /workspace 封印清单与执行后篡改检测
    manifest_state = {"hash": "sha-v1"}

    async def _fake_cmd_run(cmd: str, **_kw: Any) -> Execution:
        if "chmod -R a-w /workspace" in cmd:
            return _make_execution(0, stdout=json.dumps({"manifest": manifest_state["hash"]}))
        if "YP_VERIFY_RO_WS" in cmd or "manifest" in cmd:
            return _make_execution(0, stdout=json.dumps({"manifest": manifest_state["hash"]}))
        # 模拟用户执行代码期间 chmod u+w /workspace 篡改了文件
        manifest_state["hash"] = "sha-tampered"
        return _make_execution(0, stdout="ran")

    ro_remote = SimpleNamespace(
        id="osb-ro-1",
        files=SimpleNamespace(
            write_file=AsyncMock(),
            delete_files=AsyncMock(),
        ),
        commands=SimpleNamespace(run=AsyncMock(side_effect=_fake_cmd_run), interrupt=AsyncMock()),
        kill=AsyncMock(),
        close=AsyncMock(),
    )
    ro_inst = OpenSandboxComputeInstance(
        ro_remote,  # type: ignore[arg-type]
        workspace_dir=None,
        workspace_readonly=True,
        network_deny=True,
    )
    await backend.seal_readonly_workspace(ro_inst)
    with pytest.raises(SandboxConfigurationError, match="只读 /workspace"):
        await ro_inst.execute(ComputeExecRequest(language="bash", source="chmod u+w /workspace && echo x > /workspace/evil"))
    assert ro_remote.kill.await_count >= 1


# ---------------------------------------------------------------------------
# 4. [P1-10] 非共享持久卷零容器只读 & WorkspaceMergeIntent 合并闭环
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p1_10_non_volume_zero_container_readonly_and_merge_intent_closure(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """无共享持久卷模式：空工作区纯读零容器冷启动；隔离子任务 READY 交付物合入父快照/活跃容器并推进至 merged。"""
    engine = create_test_sqlite_engine(tmp_path / "p1_10_novol.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await _seed_basic_entities(sessions)
    art_settings = ArtifactStorageSettings(s3_bucket="test-p1-10-novol", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:18090",
        workspace_dir="",
        workspace_volume="",
        enable_network_deny_policy=False,
    )
    settings = AppSettings(artifact=art_settings, code_sandbox=cs)

    class _NoVolCompute:
        def __init__(self, iid: str, store: InMemorySandboxFiles) -> None:
            self.instance_id = iid
            self.store = store
            self.destroyed = False

        async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
            del request
            return ComputeExecResult(0, "", "", False, False, 1)

        async def cancel(self, execution_id: str | None = None) -> bool:
            del execution_id
            return False

        async def inspect(self) -> ComputeInstanceStatus:
            return ComputeInstanceStatus(self.instance_id, "opensandbox", "stopped" if self.destroyed else "running", False, False)

        async def destroy(self) -> None:
            self.destroyed = True

    class _NoVolBackend:
        backend_name = "opensandbox"
        supports_background_commands = True
        supports_native_skill_mounts = False
        supports_persistent_workspace_volumes = False

        def __init__(self) -> None:
            self.provision_calls = 0
            self.instances: dict[str, _NoVolCompute] = {}

        @property
        def capabilities(self) -> BackendCapabilities:
            return BackendCapabilities(
                backend_name="opensandbox",
                supports_readonly_workspace=True,
                supports_readonly_input=True,
                supports_network_deny=True,
                supports_native_skill_mounts=False,
                supports_persistent_workspace_volumes=False,
                supports_background_commands=True,
                supports_pid_isolation=True,
                supports_resource_limits=True,
            )

        def resolve_workspace_host_dir(self, scope_key: str) -> Path | None:
            del scope_key
            return None

        async def provision(self, mount_plan: MountPlan, identity: ProvisioningIdentity | None = None, *, ttl_seconds: int = 1800) -> _NoVolCompute:
            del mount_plan, identity, ttl_seconds
            self.provision_calls += 1
            iid = f"novol-{self.provision_calls}"
            inst = _NoVolCompute(iid, InMemorySandboxFiles())
            self.instances[iid] = inst
            return inst

        async def connect(self, instance_id: str, **_kw: Any) -> _NoVolCompute | None:
            inst = self.instances.get(instance_id)
            if inst is None or inst.destroyed:
                return None
            return inst

        def open_workspace_storage(self, instance: _NoVolCompute, **_kw: Any) -> InMemorySandboxFiles:
            return instance.store

        async def aclose(self) -> None:
            return None

    backend = _NoVolBackend()
    mgr = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    try:
        parent = await _create_claimed_run(sessions)
        parent_be = SandboxWorkspaceBackend(manager=mgr, sessions=sessions, run=parent, settings=settings)

        # Part A：无持久卷、无 ACTIVE 沙箱、无 S3 快照的空工作区纯只读操作 -> 零容器冷启动
        assert await parent_be.exists("/workspace/nonexistent.txt") is False
        with pytest.raises(FileNotFoundError):
            await parent_be.stat("/workspace/nonexistent.txt")
        entries = await parent_be.list_dir("/workspace")
        assert [e.name for e in entries] == ["output"]
        with pytest.raises(FileNotFoundError):
            await parent_be.read_bytes("/workspace/nonexistent.txt")
        assert backend.provision_calls == 0

        # Part B1：父无 ACTIVE 沙箱 -> 隔离子任务 READY 交付物合入父 S3 快照并推进 WorkspaceMergeIntent 至 merged
        child1 = await _create_claimed_run(
            sessions,
            thread_id=None,
            parent_run_id=parent.id,
            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
        )
        payload1 = b"# Child 1 Report\n"
        sha1 = hashlib.sha256(payload1).hexdigest()
        child1_key = "b" * 32
        await write_bytes_blob(child1_key, payload1, settings=art_settings)
        async with sessions.begin() as db:
            db.add(
                Artifact(
                    id="art-child-1",
                    owner_id=1,
                    run_id=child1.id,
                    publication_key="auto:ckpt1:r1",
                    filename="report1.md",
                    media_type="text/markdown",
                    byte_size=len(payload1),
                    sha256=sha1,
                    storage_key=child1_key,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    source_path="output/report1.md",
                    state=ArtifactState.READY,
                    status=1,
                    is_deleted=0,
                )
            )
            c1_row = await db.get(AgentRun, child1.id)
            assert c1_row is not None
            c1_row.state = RunState.COMPLETED
            c1_row.checkpoint_id = "ckpt-1"
            await ensure_workspace_merge_intent_in_tx(db, c1_row, declared_output_paths=["output/report1.md"])

        res1 = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child1.id,
            manager=mgr,
            declared_output_paths=["output/report1.md"],
            settings=settings,
        )
        assert res1 is not None
        assert res1.committed is True
        assert res1.merge_status == "merged"
        assert res1.committed_paths == ("output/report1.md",)
        # 仍未冷启动任何容器（直接合入父 S3 快照）
        assert backend.provision_calls == 0

        async with sessions() as db:
            intent1 = await db.scalar(select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child1.id))
            assert intent1 is not None
            assert intent1.state == "merged"

        # 父工作区随后读取已合并的交付物：因已有 S3 快照，自动恢复并读出完整内容
        assert await parent_be.read_bytes("/workspace/output/report1.md") == payload1
        assert backend.provision_calls == 1

        # Part B2：父已有 ACTIVE 沙箱 -> 子任务 2 交付物直接合入活跃父容器，且写写冲突遵循 reject / save_conflict_copy
        child2 = await _create_claimed_run(
            sessions,
            thread_id=None,
            parent_run_id=parent.id,
            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
        )
        payload2 = b"# Child 2 Conflict Report\n"
        sha2 = hashlib.sha256(payload2).hexdigest()
        child2_key = "c" * 32
        await write_bytes_blob(child2_key, payload2, settings=art_settings)
        async with sessions.begin() as db:
            db.add(
                Artifact(
                    id="art-child-2",
                    owner_id=1,
                    run_id=child2.id,
                    publication_key="auto:ckpt2:r1",
                    filename="report1.md",
                    media_type="text/markdown",
                    byte_size=len(payload2),
                    sha256=sha2,
                    storage_key=child2_key,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    source_path="output/report1.md",
                    state=ArtifactState.READY,
                    status=1,
                    is_deleted=0,
                )
            )
            c2_row = await db.get(AgentRun, child2.id)
            assert c2_row is not None
            c2_row.state = RunState.COMPLETED
            c2_row.checkpoint_id = "ckpt-2"
            await ensure_workspace_merge_intent_in_tx(db, c2_row, declared_output_paths=["output/report1.md"])

        with pytest.raises(WorkspaceOutputConflictError):
            await commit_isolated_run_deliverables_to_parent(
                sessions,
                child2.id,
                manager=mgr,
                declared_output_paths=["output/report1.md"],
                conflict_policy="reject",
                settings=settings,
            )
        assert await parent_be.read_bytes("/workspace/output/report1.md") == payload1

        res2 = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child2.id,
            manager=mgr,
            declared_output_paths=["output/report1.md"],
            conflict_policy="save_conflict_copy",
            settings=settings,
        )
        assert res2 is not None
        assert res2.committed is True
        assert res2.merge_status == "merged"
        assert len(res2.conflict_paths) == 1
        assert await parent_be.read_bytes("/workspace/output/report1.md") == payload1
        assert await parent_be.read_bytes(f"/workspace/{res2.conflict_paths[0][1]}") == payload2
    finally:
        await mgr.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 5. [P1-11] shared -> isolated 严格收紧 & move_workspace_file 输出追踪
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p1_11_shared_to_isolated_tightening_and_move_output_tracking(tmp_path: Path) -> None:
    """READONLY > ISOLATED > SHARED 严格收紧序；shared->isolated 使用 run 级隔离 scope_key；move_workspace_file 更新共享 recorded_output_paths。"""
    # 1) resolve_effective_workspace_mode 严格收紧矩阵
    assert resolve_effective_workspace_mode("shared", delegation_workspace_mode="isolated") == "isolated"
    assert resolve_effective_workspace_mode("isolated", delegation_workspace_mode="shared") == "isolated"
    assert resolve_effective_workspace_mode("isolated", delegation_workspace_mode="readonly") == "readonly"
    assert resolve_effective_workspace_mode("readonly", delegation_workspace_mode="isolated") == "readonly"
    assert resolve_effective_workspace_mode("shared", delegation_workspace_mode="readonly") == "readonly"
    assert resolve_effective_workspace_mode("shared", delegation_workspace_mode="shared") == "shared"
    assert resolve_effective_workspace_mode("shared", delegation_workspace_mode="invalid") == "readonly"

    # 2) resolve_sandbox_scope：委托将 shared 收紧为 isolated 时使用 run 级隔离 scope_key
    engine = create_test_sqlite_engine(tmp_path / "p1_11.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await _seed_basic_entities(sessions)
    ws_root = tmp_path / "ws"
    ws_root.mkdir()
    cs = CodeSandboxSettings(
        backend="bwrap",
        storage_dir=str(tmp_path / "bwrap-store"),
        workspace_dir=str(ws_root),
        enable_network_deny_policy=False,
    )
    settings = AppSettings(artifact=ArtifactStorageSettings(), code_sandbox=cs)
    backend = LocalBwrapBackend(cs, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    mgr = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    try:
        run_shared = await _create_claimed_run(sessions, workspace_mode=AgentWorkspaceMode.SHARED.value)
        shared_scope = resolve_sandbox_scope(run_shared)
        tightened_scope = resolve_sandbox_scope(run_shared, delegation_workspace_mode="isolated")
        assert tightened_scope.scope_key != shared_scope.scope_key
        assert run_shared.id in tightened_scope.scope_key or ":iso:" in tightened_scope.scope_key
        assert tightened_scope.parent_scope_key == shared_scope.scope_key
        assert tightened_scope.ephemeral_compute is True
        assert tightened_scope.persistent is False

        # 3) move_workspace_file 正确维护当前运行共享的 recorded_output_paths
        async with sessions() as db:
            model = await db.get(AgentRun, run_shared.id)
            assert model is not None
            from app.models.provider import ModelCatalog

            m_row = await db.get(ModelCatalog, 1)
            source_ctx = ToolSourceContext(
                sessions=sessions,
                model=m_row,
                sandbox_manager=mgr,
                settings=settings,
            )
            ws_source = WorkspaceToolSource()
            specs = await ws_source.specs(db, run_shared, context=source_ctx)
            caps = await ws_source.capabilities(db, run_shared, context=source_ctx)

        ws_cap = next(c for c in caps if isinstance(c, SandboxWorkspaceCapability))
        move_spec = next(s for s in specs if s.definition.name == "move_workspace_file")
        assert move_spec.factory is not None

        await ws_cap.workspace.write_bytes("/workspace/draft.md", b"final-draft")
        assert ws_cap.recorded_output_paths == ()

        tool_ctx = ToolContext(
            sessions=sessions,
            run_id=run_shared.id,
            owner_id=1,
            lease_token=run_shared.lease_token or "",
            settings=settings,
            sandbox_manager=mgr,
        )
        move_tool = move_spec.factory(tool_ctx)
        run_ctx = RunContext(deps=tool_ctx, model=None, usage=RunUsage(), tool_name="move_workspace_file", tool_call_id="c-move-1")  # type: ignore[arg-type]
        await move_tool.function_schema.call(
            {"source_path": "draft.md", "destination_path": "output/final.md", "overwrite": False},
            run_ctx,
        )
        assert "output/final.md" in ws_cap.recorded_output_paths

        # 从 output/ 移出后应从 recorded_output_paths 移除
        await move_tool.function_schema.call(
            {"source_path": "output/final.md", "destination_path": "archive/final.md", "overwrite": False},
            run_ctx,
        )
        assert "output/final.md" not in ws_cap.recorded_output_paths
    finally:
        await mgr.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 6. [P1-12 & P2-8] heavy/standard 防震荡 & SandboxWorkspaceBackend 30s 缓存 is_reusable_for
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p1_12_heavy_standard_no_oscillation_and_30s_cache_reusable_check(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """已运行 heavy 容器在未超最新上限时兼容 Shell standard 请求（零销毁震荡）；实时收紧上限时 30s 缓存失效并重建。"""
    engine = create_test_sqlite_engine(tmp_path / "p1_12.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await _seed_basic_entities(sessions)
    art_settings = ArtifactStorageSettings(s3_bucket="test-p1-12-heavy", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:18090",
        cpus=1.0,
        memory_mib=512,
        heavy_cpus=4.0,
        heavy_memory_mib=2048,
        heavy_input_threshold_bytes=16,
        enable_network_deny_policy=False,
    )
    settings = AppSettings(artifact=art_settings, code_sandbox=cs)

    heavy_blob = b"X" * 64
    heavy_key = "d" * 32
    await write_bytes_blob(heavy_key, heavy_blob, settings=art_settings)
    async with sessions.begin() as db:
        db.add(
            Artifact(
                id="art-heavy-1",
                owner_id=1,
                filename="big.csv",
                media_type="text/csv",
                byte_size=len(heavy_blob),
                sha256=hashlib.sha256(heavy_blob).hexdigest(),
                storage_key=heavy_key,
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                status=1,
                is_deleted=0,
            )
        )

    provisioned_specs: list[tuple[str, float, int]] = []
    destroyed_ids: list[str] = []

    class _TrackedCompute:
        def __init__(self, iid: str, plan: MountPlan) -> None:
            self.instance_id = iid
            self.plan = plan
            self.store = InMemorySandboxFiles()

        async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
            del request
            return ComputeExecResult(0, "ok", "", False, False, 1)

        async def cancel(self, execution_id: str | None = None) -> bool:
            del execution_id
            return False

        async def inspect(self) -> ComputeInstanceStatus:
            return ComputeInstanceStatus(
                self.instance_id,
                "opensandbox",
                "running",
                workspace_readonly=self.plan.workspace_mount.read_only,
                network_deny=self.plan.network_deny,
            )

        async def destroy(self) -> None:
            destroyed_ids.append(self.instance_id)

    class _TrackedBackend:
        backend_name = "opensandbox"
        supports_background_commands = True
        supports_native_skill_mounts = False
        supports_persistent_workspace_volumes = False

        def __init__(self) -> None:
            self.instances: dict[str, _TrackedCompute] = {}

        @property
        def capabilities(self) -> BackendCapabilities:
            return BackendCapabilities(
                backend_name="opensandbox",
                supports_readonly_workspace=True,
                supports_readonly_input=True,
                supports_network_deny=True,
                supports_native_skill_mounts=False,
                supports_persistent_workspace_volumes=False,
                supports_background_commands=True,
                supports_pid_isolation=True,
                supports_resource_limits=True,
            )

        async def provision(self, mount_plan: MountPlan, identity: ProvisioningIdentity | None = None, *, ttl_seconds: int = 1800) -> _TrackedCompute:
            del identity, ttl_seconds
            iid = f"tr-{len(provisioned_specs) + 1}"
            provisioned_specs.append((mount_plan.resource_spec.profile, mount_plan.resource_spec.cpus, mount_plan.resource_spec.memory_mib))
            inst = _TrackedCompute(iid, mount_plan)
            self.instances[iid] = inst
            return inst

        async def connect(self, instance_id: str, **_kw: Any) -> _TrackedCompute | None:
            return self.instances.get(instance_id)

        def open_workspace_storage(self, instance: _TrackedCompute, **_kw: Any) -> InMemorySandboxFiles:
            return instance.store

        async def aclose(self) -> None:
            return None

    backend = _TrackedBackend()
    mgr = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    try:
        run = await _create_claimed_run(sessions)
        async with sessions.begin() as db:
            msg_h = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == "user"))
            assert msg_h is not None
            db.add(
                AgentMessageAttachment(
                    message_id=msg_h.id,
                    artifact_id="art-heavy-1",
                    position=0,
                    filename="big.csv",
                    media_type="text/csv",
                    byte_size=len(heavy_blob),
                )
            )
        # 1) execute_python 先按大输入文件拉起 heavy 容器（4.0 CPU / 2048 MiB）
        h_py1 = await mgr.acquire_for_run(sessions, run, settings, hydrate=True)
        assert provisioned_specs == [("heavy", 4.0, 2048)]

        # 2) 通过 WorkspaceToolSource 构造的 SandboxWorkspaceBackend（Shell）运行命令，不得把 heavy 降级销毁为 standard
        async with sessions() as db:
            from app.models.provider import ModelCatalog

            m_row = await db.get(ModelCatalog, 1)
            source_ctx = ToolSourceContext(sessions=sessions, model=m_row, sandbox_manager=mgr, settings=settings)
            caps = await WorkspaceToolSource().capabilities(db, run, context=source_ctx)
        ws_cap = next(c for c in caps if isinstance(c, SandboxWorkspaceCapability))
        ws_be = ws_cap._backend
        assert ws_be is not None

        res_sh = await ws_be.run("echo hello", shell=True)
        assert res_sh.exit_code == 0
        # 再次执行 execute_python（heavy）与 Shell（standard），全程仅创建 1 次容器，0 次销毁震荡
        h_py2 = await mgr.acquire_for_run(sessions, run, settings, hydrate=True)
        res_sh2 = await ws_be.run("echo again", shell=True)
        assert res_sh2.exit_code == 0
        assert h_py2.compute.instance_id == h_py1.compute.instance_id
        assert len(provisioned_specs) == 1
        assert destroyed_ids == []

        # 3) 当实时执行约束在 30s 缓存期内收紧为 max_cpu_cores=2.0 / max_memory_mb=1024 或 network_enabled=False，
        # SandboxWorkspaceBackend._acquire_handle 必须通过 is_reusable_for 判定缓存失效并重建新容器
        from app.services.sandbox.mounts import SandboxExecutionConstraints

        tightened = SandboxExecutionConstraints(max_cpu_cores=2.0, max_memory_mb=1024, network_enabled=False)
        h_tight = await ws_be._acquire_handle(extra_constraints=tightened)
        assert h_tight.compute.instance_id != h_py1.compute.instance_id
        assert h_py1.compute.instance_id in destroyed_ids
        assert provisioned_specs[-1][1] <= 2.0
        assert provisioned_specs[-1][2] <= 1024
        assert (await h_tight.compute.inspect()).network_deny is True
    finally:
        await mgr.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 7. [P1-13 & P2-7] 产物 S3 上传移出配额锁事务、事务内二次校验发布配额、清理旧死代码
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_p1_13_p2_7_artifact_s3_upload_outside_quota_lock_and_dead_code_removed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """验证 S3 上传严格先于 _lock_owner_quota、超额清理孤儿对象、_stage_generated_artifact_core 事务内二次校验及死代码已清除。"""
    # 1) 验证旧可变磁盘合并死代码已彻底删除
    assert not hasattr(SandboxSessionManager, "commit_isolated_workspace_outputs")
    import app.services.sandbox.storage as storage_mod

    assert not hasattr(storage_mod, "commit_isolated_workspace_outputs_to_parent")

    engine = create_test_sqlite_engine(tmp_path / "p1_13_art.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await _seed_basic_entities(sessions)
    art_settings = ArtifactStorageSettings(
        s3_bucket="test-p1-13-art",
        s3_prefix="y-point/artifacts/",
        owner_max_files=10,
        owner_max_bytes=1024 * 1024,
    )
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)

    events: list[str] = []
    uploaded_keys: list[str] = []
    deleted_keys: list[str] = []

    import app.services.artifacts.store as store_mod

    orig_write = store_mod.write_bytes_blob
    orig_lock = store_mod._lock_owner_quota
    orig_delete = store_mod.delete_blob

    async def _spy_write(key: str, data: bytes, **kw: Any) -> Any:
        events.append("write_bytes_blob")
        uploaded_keys.append(key)
        return await orig_write(key, data, **kw)

    async def _spy_lock(db: Any, owner_id: int) -> None:
        events.append("_lock_owner_quota")
        return await orig_lock(db, owner_id)

    async def _spy_delete(key: str, **kw: Any) -> None:
        deleted_keys.append(key)
        return await orig_delete(key, **kw)

    monkeypatch.setattr(store_mod, "write_bytes_blob", _spy_write)
    monkeypatch.setattr(store_mod, "_lock_owner_quota", _spy_lock)
    monkeypatch.setattr(store_mod, "delete_blob", _spy_delete)

    try:
        # 2a) stage_immutable_package_artifact：write_bytes_blob 必须先于 _lock_owner_quota
        events.clear()
        async with sessions.begin() as db:
            staged = await stage_immutable_package_artifact(db, 1, "pkg.zip", b"PK\x03\x04zip-bytes", settings=art_settings)
            db.add(staged.artifact)
        assert events.index("write_bytes_blob") < events.index("_lock_owner_quota")

        # 2b) stage_immutable_package_artifact 配额超限时必须清理孤儿 S3 对象
        tight_quota = ArtifactStorageSettings(
            s3_bucket=art_settings.s3_bucket,
            s3_prefix=art_settings.s3_prefix,
            owner_max_files=1,
            owner_max_bytes=1024 * 1024,
        )
        before_uploads = len(uploaded_keys)
        deleted_keys.clear()
        with pytest.raises(ArtifactQuotaExceededError):
            async with sessions.begin() as db:
                await stage_immutable_package_artifact(db, 1, "pkg2.zip", b"PK\x03\x04zip-bytes-2", settings=tight_quota)
        if len(uploaded_keys) > before_uploads:
            orphan_key = uploaded_keys[-1]
            assert orphan_key in deleted_keys

        # 2c) save_deliverable_text 与 save_inbox_overflow_artifact：write_bytes_blob 必须先于 _lock_owner_quota
        run = await _create_claimed_run(sessions)
        events.clear()
        async with sessions.begin() as db:
            await save_deliverable_text(
                db,
                run_id=run.id,
                owner_id=1,
                filename="deliv.md",
                text="deliverable content",
                settings=art_settings,
            )
        assert events.index("write_bytes_blob") < events.index("_lock_owner_quota")

        events.clear()
        async with sessions.begin() as db:
            await save_inbox_overflow_artifact(
                db,
                event_id="ev-overflow-1",
                owner_id=1,
                text="overflow content",
                run_id=run.id,
                settings=art_settings,
            )
        assert events.index("write_bytes_blob") < events.index("_lock_owner_quota")

        # 3) _stage_generated_artifact_core（经 stage_generated_artifact）：事务内二次调用 _resolve_live_artifact_publish_limits_in_tx，
        # 即使调用方未传显式上限，租户实时策略收紧 artifact_max_file_bytes=16 也必须在事务内拦截并清理对象
        async with sessions.begin() as db:
            tenant = await db.get(Tenant, 1)
            if tenant is None:
                db.add(
                    Tenant(
                        id=1,
                        slug="t1-art",
                        name="T1",
                        status=1,
                        is_deleted=0,
                        quota_policy={"artifact_max_file_bytes": 16},
                        governance_policy={},
                    )
                )
            else:
                tenant.quota_policy = {"artifact_max_file_bytes": 16}
        with pytest.raises(ArtifactQuotaExceededError):
            await stage_generated_artifact(
                sessions,
                run.id,
                1,
                run.lease_token or "",
                "too_big.txt",
                b"A" * 32,
                publish_ready=True,
                visibility=ArtifactVisibility.DELIVERABLE,
                settings=art_settings,
            )
    finally:
        await engine.dispose()
