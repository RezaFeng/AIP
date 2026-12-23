# -*- coding: utf-8 -*-
"""Stage 3A 契约测试：统一 Workspace / MountPlan、双后端能力拒降级、同源授权、版本提交与跨节点卷不可恢复保护。"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import RunState
from app.core.enums.tool import (
    BuiltinCapability,
    RecoveryPolicy,
    ToolActionDomain,
    ToolAuthOutcome,
    ToolEffect,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, CodeSandboxSettings
from app.models.auth import Admin
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.compute import ComputeBackend
from app.services.sandbox.mounts import (
    WORKSPACE_MODE_MATRIX,
    SandboxConfigurationError,
    resolve_effective_workspace_mode,
    resolve_mount_plan,
)
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability
from app.services.auth.authorization import (
    ToolDefinition,
    ToolPolicyFacts,
    compose_tool_authorization,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.bindings import ToolSourceContext
from tests.support.v2 import create_test_sqlite_engine


@dataclass
class _FakeOpenSandboxExec:
    exit_code: int = 0
    stdout_text: str = ""
    stderr_text: str = ""

    @property
    def logs(self) -> Any:
        return SimpleNamespace(
            stdout=[SimpleNamespace(text=self.stdout_text)] if self.stdout_text else [],
            stderr=[SimpleNamespace(text=self.stderr_text)] if self.stderr_text else [],
        )

    @property
    def result(self) -> list[Any]:
        return []

    @property
    def error(self) -> Any:
        return None


@dataclass
class _FakeOpenSandboxRemote:
    id: str
    create_kwargs: dict[str, Any] = field(default_factory=dict)
    commands_run: list[str] = field(default_factory=list)
    seal_exit_code: int = 0
    killed: bool = False

    def __post_init__(self) -> None:
        self.files = SimpleNamespace(
            create_directories=self._create_directories,
            write_file=self._write_file,
            read_bytes=self._read_bytes,
            delete_files=self._delete_files,
        )
        self.commands = SimpleNamespace(
            run=self._run_command,
            interrupt=self._interrupt,
        )

    async def _create_directories(self, entries: Any) -> None:
        del entries

    async def _write_file(self, path: str, data: Any, mode: int = 600) -> None:
        del path, data, mode

    async def _read_bytes(self, path: str) -> bytes:
        del path
        return b""

    async def _delete_files(self, paths: Any) -> None:
        del paths

    async def _run_command(self, command: str, *, opts: Any = None, handlers: Any = None) -> _FakeOpenSandboxExec:
        del opts, handlers
        self.commands_run.append(command)
        if "chmod -R a-w /workspace" in command:
            return _FakeOpenSandboxExec(exit_code=self.seal_exit_code, stderr_text="chmod denied" if self.seal_exit_code else "")
        return _FakeOpenSandboxExec(exit_code=0)

    async def _interrupt(self, exec_id: str) -> None:
        del exec_id

    async def renew(self, ttl: Any) -> None:
        del ttl

    async def kill(self) -> None:
        self.killed = True

    async def close(self) -> None:
        return None


def _make_run(
    run_id: str,
    *,
    owner_id: int = 1,
    session_id: str | None = "sess-3a",
    thread_id: str | None = None,
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
) -> AgentRun:
    return AgentRun(
        id=run_id,
        tenant_id=1,
        owner_id=owner_id,
        session_id=session_id,
        thread_id=thread_id or f"th-{run_id}",
        parent_run_id=parent_run_id,
        state=RunState.RUNNING,
        workspace_mode=workspace_mode,
        agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        model_id=1,
    )


@pytest.mark.anyio
async def test_mount_plan_dual_backend_contract_readonly_input_and_network_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """bwrap 与 OpenSandbox 对同一 MountPlan 执行契约校验：只读拒写、/input 不可覆盖、网络约束不可满足 fail-closed。"""
    bwrap_settings = CodeSandboxSettings(
        backend="bwrap",
        storage_dir=str(tmp_path / "bwrap-store"),
        enable_network_deny_policy=True,
    )
    osb_settings = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:8080",
        warm_pool_max_idle=0,
        enable_network_deny_policy=True,
    )

    # 1. bwrap 退化模式下拒绝 network_deny=True（不可悄悄省略 --unshare-net）
    bwrap_degraded = LocalBwrapBackend(bwrap_settings, allow_unsafe_fallback=True)
    bwrap_degraded._bwrap_mode = "none"
    plan_net_deny = resolve_mount_plan(
        tenant_id=1,
        scope_key="t1:u1:session:s1",
        workspace_mode="readonly",
        settings=bwrap_settings,
        backend_capabilities=bwrap_degraded.capabilities,
        network_deny_override=True,
    )
    with pytest.raises(SandboxConfigurationError, match="无外网隔离约束"):
        await bwrap_degraded.provision(
            plan_net_deny,
            ttl_seconds=300,
        )

    # 2. OpenSandbox 声明 supports_network_deny=False 时同样 fail-closed 拒绝同一 MountPlan
    osb_no_net = OpenSandboxBackend(osb_settings, supports_network_deny=False)
    with pytest.raises(SandboxConfigurationError, match="无外网隔离约束"):
        await osb_no_net.provision(
            plan_net_deny,
            ttl_seconds=300,
        )

    # 3. 同一只读 MountPlan（network_deny=False 以便离线测试）在两后端均强制只读拒写且 /input 不可覆盖
    plan_ro = resolve_mount_plan(
        tenant_id=1,
        scope_key="t1:ro:run-ro-1",
        workspace_mode="readonly",
        workspace_source_scope_key="t1:u1:session:s1",
        settings=bwrap_settings,
        network_deny_override=False,
    )
    assert plan_ro.workspace_mount.read_only is True
    assert plan_ro.input_mount.read_only is True
    assert plan_ro.skills_mount.read_only is True
    assert plan_ro.tmp_mount.read_only is False
    assert plan_ro.allow_workspace_write_tools is False
    assert plan_ro.allow_shell_tools is False
    assert plan_ro.allow_deliverable_publish is False

    # 3a. bwrap 后端接收同一 MountPlan 并拒绝写/删/移
    bwrap_inst = await bwrap_degraded.provision(plan_ro, ttl_seconds=300)
    bwrap_store = bwrap_degraded.open_workspace_storage(bwrap_inst)
    with pytest.raises(PermissionError, match="只读"):
        await bwrap_store.write_bytes("a.txt", b"denied")
    with pytest.raises(PermissionError, match="只读"):
        await bwrap_store.delete_file("a.txt")
    with pytest.raises(PermissionError, match="只读"):
        await bwrap_store.move_file("a.txt", "b.txt")

    # 3b. OpenSandbox 后端接收同一 MountPlan，无持久卷挂载且拒绝写/删/移
    created_remotes: list[_FakeOpenSandboxRemote] = []

    async def _fake_osb_create(image: str, **kwargs: Any) -> _FakeOpenSandboxRemote:
        remote = _FakeOpenSandboxRemote(id=f"osb-{len(created_remotes) + 1}", create_kwargs={"image": image, **kwargs})
        created_remotes.append(remote)
        return remote

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_osb_create)
    osb_backend = OpenSandboxBackend(osb_settings, supports_network_deny=True)
    osb_inst = await osb_backend.provision(plan_ro, ttl_seconds=300)
    osb_store = osb_backend.open_workspace_storage(osb_inst)
    assert len(created_remotes) == 1
    assert created_remotes[0].create_kwargs["volumes"] is None
    with pytest.raises(PermissionError, match="只读"):
        await osb_store.write_bytes("a.txt", b"denied")
    with pytest.raises(PermissionError, match="只读"):
        await osb_store.delete_file("a.txt")
    with pytest.raises(PermissionError, match="只读"):
        await osb_store.move_file("a.txt", "b.txt")

    # 3c. 无卷模式下 OpenSandbox seal_readonly_workspace 失败时必须 fail-closed（不得吞异常）
    created_remotes[0].seal_exit_code = 1
    with pytest.raises(SandboxConfigurationError, match="只读 /workspace 隔离"):
        await osb_backend.seal_readonly_workspace(osb_inst)


@pytest.mark.anyio
async def test_backend_without_explicit_capabilities_is_rejected_without_signature_probing(tmp_path: Path) -> None:
    """未声明 BackendCapabilities 的后端必须明确拒绝，禁止通过 inspect.signature 探测悄悄省略限制。"""

    class _UndeclaredBackend:
        backend_name = "legacy-undeclared"
        supports_background_commands = False

        async def provision(self, mount_plan: Any, identity: Any = None, *, ttl_seconds: int = 1800) -> Any:
            raise AssertionError("不应该调用未声明能力的后端")

        async def connect(self, instance_id: str, **_kw: Any) -> Any:
            return None

        async def aclose(self) -> None:
            return None

    engine = create_test_sqlite_engine(tmp_path / "undeclared.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="u1", password="x", role="admin"))
        db.add(_make_run("run-undec"))

    manager = SandboxSessionManager(backend=cast(ComputeBackend, _UndeclaredBackend()), owns_backend=False)
    async with sessions() as db:
        run = await db.get(AgentRun, "run-undec")
        assert run is not None
    with pytest.raises(SandboxConfigurationError, match="BackendCapabilities"):
        await manager.acquire_for_run(sessions, run)
    await engine.dispose()


@pytest.mark.anyio
async def test_tool_authorization_and_mount_plan_share_single_decision(tmp_path: Path) -> None:
    """工具授权（WorkspaceToolSource / CodeExecutionToolSource / evaluate_tool_authorization）与 MountPlan 来自同一决策。"""
    assert set(WORKSPACE_MODE_MATRIX) == {"shared", "isolated", "readonly"}
    assert resolve_effective_workspace_mode("shared", delegation_workspace_mode="readonly") == "readonly"
    assert resolve_effective_workspace_mode("unknown-mode") == "readonly"

    engine = create_test_sqlite_engine(tmp_path / "same-decision.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap"),
            enable_network_deny_policy=True,
        )
    )
    bwrap = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "full"
    manager = SandboxSessionManager(backend=bwrap, settings=settings, owns_backend=False)

    run = _make_run("run-del-ro", workspace_mode=AgentWorkspaceMode.SHARED.value)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="u1", password="x", role="admin"))
        db.add(run)

    fake_model = SimpleNamespace(supports_tools=True, verified_capabilities=["tool_calling"])
    principal = build_execution_principal_from_run(run)
    facts = ToolPolicyFacts(
        principal=principal,
        principal_active=True,
        delegation_workspace_mode=AgentWorkspaceMode.READONLY.value,
    )
    ctx = ToolSourceContext(
        sessions=sessions,
        settings=settings,
        model=cast(ModelCatalog, fake_model),
        sandbox_manager=manager,
        policy_facts=facts,
    )

    ws_source = WorkspaceToolSource()
    ce_source = CodeExecutionToolSource()
    async with sessions() as db:
        ws_caps = await ws_source.capabilities(db, run, context=ctx)
        ws_specs = await ws_source.specs(db, run, context=ctx)
        ce_caps = await ce_source.capabilities(db, run, context=ctx)
        ce_specs = await ce_source.specs(db, run, context=ctx)

    ws_cap = next(c for c in ws_caps if isinstance(c, SandboxWorkspaceCapability))
    assert ws_cap.is_writable is False
    assert ws_cap.mount_plan is not None
    assert ws_cap.mount_plan.workspace_mount.read_only is True
    assert ws_cap.mount_plan.allow_workspace_write_tools is False
    # 剥离全部写工具与 Shell 工具
    assert {s.name for s in ws_specs} == {"read_file", "list_directory", "grep", "list_files", "file_info"}
    assert ce_caps == ()
    assert [s.name for s in ce_specs] == ["execute_python"]
    assert ce_specs[0].definition.effect == ToolEffect.READ

    # 工具授权引擎使用同一决策拒绝写操作
    decision = compose_tool_authorization(
        definition=ToolDefinition(
            name="write_file",
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.IDEMPOTENT,
            action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
        ),
        principal=principal,
        facts=facts,
    )
    assert decision.outcome == ToolAuthOutcome.DENY
    assert decision.source == "workspace"
    await engine.dispose()
