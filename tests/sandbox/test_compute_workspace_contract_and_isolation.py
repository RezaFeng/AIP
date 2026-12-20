# -*- coding: utf-8 -*-
"""契约与隔离测试：5 动作纯 ComputeInstance/ComputeBackend、bwrap 与 OpenSandbox 对齐、默认隔离委派与显式防冲突提交。"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import hashlib
import inspect
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.artifacts.blob import write_bytes_blob
from app.services.agents.service import (
    DEFAULT_DELEGATION_CARD,
    normalize_delegation_card,
    resolve_direct_agent_workspace_mode,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.backends.bwrap import LocalBwrapBackend, LocalBwrapComputeInstance
from app.services.sandbox.compute import (
    ComputeBackend,
    ComputeExecRequest,
    ComputeInstance,
    ComputeInstanceStatus,
)
from app.services.sandbox.mounts import (
    ProvisioningIdentity,
    WorkspaceOutputConflictError,
    WorkspaceVersionConflictError,
    resolve_mount_plan,
)
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend, OpenSandboxComputeInstance
from app.core.registry import (
    freeze_plugin_registries as freeze_sandbox_registries,
    is_plugin_registries_frozen as is_sandbox_registries_frozen,
    unfreeze_plugin_registries as unfreeze_sandbox_registries,
)
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    register_referenced_skill_hash_loader,
    register_sandbox_skill_mount_loader,
)
from app.core.registry import (
    freeze_plugin_registries as freeze_workspace_registries,
    is_plugin_registries_frozen as is_workspace_registries_frozen,
    unfreeze_plugin_registries as unfreeze_workspace_registries,
)
from app.services.sandbox.storage import WorkspaceStorage
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    commit_isolated_run_deliverables_to_parent,
    register_skill_authority_loader,
    wrap_run_workspace,
)
from tests.support.v2 import create_test_sqlite_engine


def _public_methods(cls: type) -> set[str]:
    return {
        name
        for name, _fn in inspect.getmembers(cls, predicate=inspect.isfunction)
        if not name.startswith("_")
    }


def test_compute_instance_exposes_strictly_four_pure_methods_across_both_backends() -> None:
    """ComputeInstance 契约及 bwrap/OpenSandbox 实现类均严格仅暴露 execute/cancel/inspect/destroy 四个方法。"""
    expected = {"execute", "cancel", "inspect", "destroy"}
    assert _public_methods(LocalBwrapComputeInstance) == expected
    assert _public_methods(OpenSandboxComputeInstance) == expected
    # 验证 20 方法旧混合接口已彻底移除
    for forbidden in (
        "write_file",
        "read_file",
        "delete_file",
        "move_file",
        "list_files",
        "write_input_file",
        "read_input_file",
        "delete_input_file",
        "list_input_files",
        "write_skill_file",
        "read_skill_file",
        "delete_skill_file",
        "list_skill_files",
        "export_workspace_tar",
        "import_workspace_tar",
        "exec_python",
        "exec_bash",
        "renew",
    ):
        assert not hasattr(LocalBwrapComputeInstance, forbidden)
        assert not hasattr(OpenSandboxComputeInstance, forbidden)


@pytest.mark.anyio
async def test_bwrap_and_opensandbox_five_action_compute_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """bwrap 与 OpenSandbox 双后端对齐验证 provision/execute/cancel/inspect/destroy 五个核心计算动作。"""
    # 1) LocalBwrapBackend
    bwrap_cs = CodeSandboxSettings(
        backend="bwrap",
        storage_dir=str(tmp_path / "bwrap-store"),
        workspace_dir=str(tmp_path / "bwrap-ws"),
        enable_network_deny_policy=False,
    )
    bwrap_backend = LocalBwrapBackend(bwrap_cs, allow_unsafe_fallback=True)
    bwrap_backend._bwrap_mode = "none"
    assert isinstance(bwrap_backend, ComputeBackend)

    ident = ProvisioningIdentity(
        deployment_id="dep-test",
        tenant_id=1,
        lease_id=10,
        generation=2,
        creation_marker="a" * 32,
        scope_key="t1:u1:session:parity",
    )
    bwrap_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key=ident.scope_key,
        workspace_mode="shared",
        settings=bwrap_cs,
        backend_capabilities=bwrap_backend.capabilities,
        network_deny_override=False,
    )
    bwrap_inst = await bwrap_backend.provision(bwrap_plan, ident, ttl_seconds=120)
    assert isinstance(bwrap_inst, ComputeInstance)
    bwrap_storage = bwrap_backend.open_workspace_storage(bwrap_inst)
    assert isinstance(bwrap_storage, WorkspaceStorage)

    st_before = await bwrap_inst.inspect()
    assert isinstance(st_before, ComputeInstanceStatus)
    assert st_before.instance_id == bwrap_inst.instance_id
    assert st_before.backend_name == "bwrap"
    assert st_before.state == "running"
    assert st_before.provisioning_generation == 2
    assert st_before.creation_marker == "a" * 32

    py_res = await bwrap_inst.execute(ComputeExecRequest(language="python", source="print('bwrap-py-ok')", timeout_seconds=10))
    assert py_res.exit_code == 0 and "bwrap-py-ok" in py_res.stdout
    bash_res = await bwrap_inst.execute(ComputeExecRequest(language="bash", source="echo bwrap-sh-ok", timeout_seconds=10))
    assert bash_res.exit_code == 0 and "bwrap-sh-ok" in bash_res.stdout

    # cancel 终止正在运行的子进程
    sleep_task = asyncio.create_task(
        bwrap_inst.execute(
            ComputeExecRequest(language="bash", source="sleep 30", timeout_seconds=30, execution_id="exec-bwrap-cancel")
        )
    )
    for _ in range(50):
        if "exec-bwrap-cancel" in bwrap_inst._active_procs:
            break
        await asyncio.sleep(0.02)
    cancelled = await bwrap_inst.cancel("exec-bwrap-cancel")
    assert cancelled is True
    sleep_res = await sleep_task
    assert sleep_res.exit_code != 0

    await bwrap_inst.destroy()
    st_after = await bwrap_inst.inspect()
    assert st_after.state == "stopped"

    # 2) OpenSandboxBackend (离线模拟 SDK)
    interrupted_ids: list[str] = []
    killed = {"count": 0}
    closed = {"count": 0}

    class _FakeSdkSandbox:
        id = "osb-parity-1"

        def __init__(self) -> None:
            self.files = SimpleNamespace(
                create_directories=self._noop,
                write_file=self._noop,
                delete_files=self._noop,
            )
            self.commands = SimpleNamespace(
                run=self._run,
                interrupt=self._interrupt,
            )

        async def _noop(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs

        async def _run(self, command: str, *, opts: Any = None, handlers: Any = None) -> Any:
            del opts
            if handlers is not None and handlers.on_init is not None:
                await handlers.on_init(SimpleNamespace(id="remote-exec-42"))
            if "sleep" in command:
                await asyncio.sleep(0.5)
            return SimpleNamespace(
                exit_code=0,
                error=None,
                result=[],
                logs=SimpleNamespace(stdout=[SimpleNamespace(text=f"osb:{command}")], stderr=[]),
            )

        async def _interrupt(self, exec_id: str) -> None:
            interrupted_ids.append(exec_id)

        async def kill(self) -> None:
            killed["count"] += 1

        async def close(self) -> None:
            closed["count"] += 1

    async def _fake_osb_create(*args: Any, **kwargs: Any) -> _FakeSdkSandbox:
        del args, kwargs
        return _FakeSdkSandbox()

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_osb_create)
    osb_cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:8080",
        warm_pool_max_idle=0,
        enable_network_deny_policy=True,
    )
    osb_backend = OpenSandboxBackend(osb_cs)
    assert isinstance(osb_backend, ComputeBackend)

    osb_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key=ident.scope_key,
        workspace_mode="shared",
        settings=osb_cs,
        backend_capabilities=osb_backend.capabilities,
    )
    osb_inst = await osb_backend.provision(osb_plan, ident, ttl_seconds=120)
    assert isinstance(osb_inst, ComputeInstance)
    osb_storage = osb_backend.open_workspace_storage(osb_inst)
    assert isinstance(osb_storage, WorkspaceStorage)

    osb_st = await osb_inst.inspect()
    assert osb_st.instance_id == "osb-parity-1"
    assert osb_st.backend_name == "opensandbox"
    assert osb_st.state == "running"
    assert osb_st.network_deny is True
    assert osb_st.provisioning_generation == 2

    osb_res = await osb_inst.execute(ComputeExecRequest(language="bash", source="echo hi", timeout_seconds=10))
    assert osb_res.exit_code == 0 and "osb:echo hi" in osb_res.stdout

    # cancel 按 execution_id 中断远端执行
    osb_task = asyncio.create_task(
        osb_inst.execute(ComputeExecRequest(language="bash", source="sleep 10", timeout_seconds=10, execution_id="my-exec"))
    )
    for _ in range(50):
        if "my-exec" in osb_inst._active_exec_ids:
            break
        await asyncio.sleep(0.01)
    assert await osb_inst.cancel("my-exec") is True
    assert interrupted_ids == ["remote-exec-42"]
    await osb_task

    await osb_inst.destroy()
    assert killed["count"] == 1 and closed["count"] == 1
    assert (await osb_inst.inspect()).state == "stopped"


def test_default_delegation_card_workspace_mode_is_isolated_while_system_default_stays_shared() -> None:
    """专职 Agent 默认委派名片 workspace_mode 切换为 isolated；显式配置与系统主控 Agent 语义保持兼容。"""
    assert DEFAULT_DELEGATION_CARD["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
    assert normalize_delegation_card(None)["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
    assert normalize_delegation_card({})["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
    assert normalize_delegation_card({"workspace_mode": "invalid"})["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
    assert normalize_delegation_card({"workspace_mode": "shared"})["workspace_mode"] == AgentWorkspaceMode.SHARED.value
    assert normalize_delegation_card({"workspace_mode": "readonly"})["workspace_mode"] == AgentWorkspaceMode.READONLY.value

    leader = SimpleNamespace(is_system_default=True, owner_id=1, delegation_card={"delegation_mode": "disabled"})
    assert resolve_direct_agent_workspace_mode(leader, owner_id=1) == AgentWorkspaceMode.SHARED.value  # type: ignore[arg-type]

    specialist_default = SimpleNamespace(is_system_default=False, owner_id=1, delegation_card={})
    assert resolve_direct_agent_workspace_mode(specialist_default, owner_id=1) == AgentWorkspaceMode.ISOLATED.value  # type: ignore[arg-type]

    specialist_shared = SimpleNamespace(
        is_system_default=False,
        owner_id=1,
        delegation_card={"workspace_mode": AgentWorkspaceMode.SHARED.value},
    )
    assert resolve_direct_agent_workspace_mode(specialist_shared, owner_id=1) == AgentWorkspaceMode.SHARED.value  # type: ignore[arg-type]
    # 跨所有者共享专职 Agent 仍隔离
    assert resolve_direct_agent_workspace_mode(specialist_shared, owner_id=2) == AgentWorkspaceMode.ISOLATED.value  # type: ignore[arg-type]


@pytest.mark.slow
@pytest.mark.anyio
async def test_close_run_never_implicitly_syncs_and_explicit_commit_validates_manifest_and_conflicts(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """废除 close_run 隐式回写与全目录合并；WorkspaceMergeIntent 严格校验 COMPLETED 终态、显式输出清单、基础版本与写写冲突。"""
    engine = create_test_sqlite_engine(tmp_path / "explicit-commit.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir()
    art_settings = ArtifactStorageSettings(s3_bucket="test-explicit-commit", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap-store"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
    )
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    async def _seed_deliverable(run_id: str, rel_path: str, payload: bytes) -> None:
        key = uuid4().hex
        await write_bytes_blob(key, payload, settings=art_settings)
        async with sessions.begin() as db:
            db.add(
                Artifact(
                    id=str(uuid4()),
                    owner_id=1,
                    run_id=run_id,
                    publication_key=f"auto:{run_id[:8]}:{rel_path}",
                    filename=Path(rel_path).name,
                    media_type="text/markdown",
                    byte_size=len(payload),
                    sha256=hashlib.sha256(payload).hexdigest(),
                    storage_key=key,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    source_path=rel_path,
                    state=ArtifactState.READY,
                    status=1,
                    is_deleted=0,
                )
            )

    async def _seed_run(
        *,
        session_id: str = "s-explicit",
        thread_id: str | None = None,
        parent_run_id: str | None = None,
        workspace_mode: str = AgentWorkspaceMode.SHARED.value,
    ) -> AgentRun:
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="task",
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
            return await claim_run(db, run.id)

    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role="admin"))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-explicit", owner_id=1, agent_id=1, thread_id="t-parent", title="explicit"))

        parent = await _seed_run(thread_id="t-parent", workspace_mode=AgentWorkspaceMode.SHARED.value)
        parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
        parent_ws = wrap_run_workspace(parent_be)
        await parent_ws.write_bytes("/workspace/shared.md", b"v0")
        await parent_ws.write_bytes("/workspace/output/shared_report.md", b"report-v0")
        base_commit = await parent_be.commit()

        # 1) 子任务 A：写入 output/final.md（声明输出）、改写 shared.md 并写入 scratch.tmp（未声明临时文件）
        child_a = await _seed_run(parent_run_id=parent.id, workspace_mode=AgentWorkspaceMode.ISOLATED.value)
        child_a_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_a, settings=settings)
        child_a_ws = wrap_run_workspace(child_a_be)
        await child_a_ws.write_bytes("/workspace/output/final.md", b"final-report")
        await child_a_ws.write_bytes("/workspace/shared.md", b"child-a-overwrite-attempt")
        await child_a_ws.write_bytes("/workspace/scratch.tmp", b"temp-noise")
        await _seed_deliverable(child_a.id, "output/final.md", b"final-report")

        # RUNNING 状态严禁向父工作区提交任何文件
        res_running = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child_a.id,
            manager=manager,
            declared_output_paths=["output/final.md"],
            settings=settings,
        )
        assert res_running is not None and res_running.committed is False
        assert not await parent_ws.exists("/workspace/output/final.md")

        # 即使标记 COMPLETED，close_run 绝不能隐式同步任何文件至父工作区
        async with sessions.begin() as db:
            row_a = await db.get(AgentRun, child_a.id)
            assert row_a is not None
            row_a.state = RunState.COMPLETED
        await manager.close_run(child_a.id)
        assert not await parent_ws.exists("/workspace/output/final.md")
        assert not await parent_ws.exists("/workspace/scratch.tmp")

        # 显式提交（带 declared_output_paths）：校验版本冲突与仅合入不可变 READY 交付物
        with pytest.raises(WorkspaceVersionConflictError):
            await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_a.id,
                manager=manager,
                declared_output_paths=["output/final.md"],
                expected_parent_base_version=base_commit.version - 1,
                settings=settings,
            )

        res_a = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child_a.id,
            manager=manager,
            declared_output_paths=["/workspace/output/final.md"],
            expected_parent_base_version=base_commit.version,
            settings=settings,
        )
        assert res_a is not None and res_a.committed is True
        assert res_a.committed_paths == ("output/final.md",)
        assert await parent_ws.read_bytes("/workspace/output/final.md") == b"final-report"
        assert await parent_ws.read_bytes("/workspace/shared.md") == b"v0"
        assert not await parent_ws.exists("/workspace/scratch.tmp")

        # 2) 子任务 B：RUNNING / 取消 / 失败状态严禁提交
        child_b = await _seed_run(parent_run_id=parent.id, workspace_mode=AgentWorkspaceMode.ISOLATED.value)
        child_b_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_b, settings=settings)
        await child_b_be.write_bytes("/workspace/output/aborted.md", b"aborted")
        await _seed_deliverable(child_b.id, "output/aborted.md", b"aborted")
        for bad_state in (RunState.RUNNING, RunState.CANCELLED, RunState.FAILED, RunState.CANCEL_REQUESTED):
            async with sessions.begin() as db:
                row_b = await db.get(AgentRun, child_b.id)
                assert row_b is not None
                row_b.state = bad_state
            res_b = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_b.id,
                manager=manager,
                declared_output_paths=["output/aborted.md"],
                settings=settings,
            )
            assert res_b is not None and res_b.committed is False
            assert not await parent_ws.exists("/workspace/output/aborted.md")

        # 3) 子任务 C：受控 output/ 路径写写冲突在 conflict_policy="reject" 下原子拒写、零污染父工作区；同时验证非 output/ 继承文件绝不写回
        child_c = await _seed_run(parent_run_id=parent.id, workspace_mode=AgentWorkspaceMode.ISOLATED.value)
        child_c_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_c, settings=settings)
        assert await child_c_be.read_bytes("/workspace/shared.md") == b"v0"
        assert await child_c_be.read_bytes("/workspace/output/shared_report.md") == b"report-v0"
        await child_c_be.write_bytes("/workspace/shared.md", b"child-c-edit")
        await child_c_be.write_bytes("/workspace/output/shared_report.md", b"child-c-report")
        await child_c_be.write_bytes("/workspace/output/clean_c.md", b"clean-c")
        await _seed_deliverable(child_c.id, "output/shared_report.md", b"child-c-report")
        await _seed_deliverable(child_c.id, "output/clean_c.md", b"clean-c")
        # 父工作区在 fork 后独立修改 output/shared_report.md
        await parent_ws.write_bytes("/workspace/output/shared_report.md", b"parent-report-edit")
        async with sessions.begin() as db:
            row_c = await db.get(AgentRun, child_c.id)
            assert row_c is not None
            row_c.state = RunState.COMPLETED

        with pytest.raises(WorkspaceOutputConflictError) as conflict_exc:
            await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_c.id,
                manager=manager,
                declared_output_paths=["output/shared_report.md", "output/clean_c.md"],
                conflict_policy="reject",
                settings=settings,
            )
        assert "output/shared_report.md" in conflict_exc.value.conflict_paths
        # reject 原子性：不仅 output/shared_report.md 未被覆盖，同批 clean_c.md 也未部分写入父工作区
        assert await parent_ws.read_bytes("/workspace/output/shared_report.md") == b"parent-report-edit"
        assert await parent_ws.read_bytes("/workspace/shared.md") == b"v0"
        assert not await parent_ws.exists("/workspace/output/clean_c.md")

        # 切换 save_conflict_copy：clean_c.md 正常提交，output/shared_report.md 冲突副本落盘 output/conflict-...，shared.md 仍为 v0
        res_c = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child_c.id,
            manager=manager,
            declared_output_paths=["output/shared_report.md", "output/clean_c.md"],
            conflict_policy="save_conflict_copy",
            settings=settings,
        )
        assert res_c is not None and res_c.committed is True
        assert "output/clean_c.md" in res_c.committed_paths
        assert len(res_c.conflict_paths) == 1 and res_c.conflict_paths[0][0] == "output/shared_report.md"
        assert await parent_ws.read_bytes("/workspace/output/shared_report.md") == b"parent-report-edit"
        assert await parent_ws.read_bytes("/workspace/shared.md") == b"v0"
        assert await parent_ws.read_bytes(f"/workspace/{res_c.conflict_paths[0][1]}") == b"child-c-report"
    finally:
        await manager.aclose()
        await engine.dispose()


def test_sandbox_and_workspace_registries_freeze_and_unfreeze() -> None:
    """sandbox 与 workspace 插件注册表冻结后拒绝修改，解冻后恢复可注册。"""
    import app.services.sandbox.lifecycle as sessions_mod
    import app.services.sandbox.workspace as workspace_mod

    prev_mount = sessions_mod._SANDBOX_SKILL_MOUNT_LOADER.capture()
    prev_hash = sessions_mod._REFERENCED_SKILL_HASH_LOADER.capture()
    prev_auth = workspace_mod._SKILL_AUTHORITY_LOADER.capture()
    try:
        freeze_sandbox_registries()
        freeze_workspace_registries()
        assert is_sandbox_registries_frozen() is True
        assert is_workspace_registries_frozen() is True

        with pytest.raises(RuntimeError, match="已冻结"):
            register_sandbox_skill_mount_loader(prev_mount)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_referenced_skill_hash_loader(prev_hash)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_skill_authority_loader(prev_auth)

        unfreeze_sandbox_registries()
        unfreeze_workspace_registries()
        assert is_sandbox_registries_frozen() is False
        assert is_workspace_registries_frozen() is False
        register_sandbox_skill_mount_loader(prev_mount)
        register_referenced_skill_hash_loader(prev_hash)
        register_skill_authority_loader(prev_auth)
    finally:
        unfreeze_sandbox_registries()
        unfreeze_workspace_registries()
        sessions_mod._SANDBOX_SKILL_MOUNT_LOADER.restore(prev_mount)
        sessions_mod._REFERENCED_SKILL_HASH_LOADER.restore(prev_hash)
        workspace_mod._SKILL_AUTHORITY_LOADER.restore(prev_auth)
