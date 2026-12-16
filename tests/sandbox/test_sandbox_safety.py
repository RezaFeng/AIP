# -*- coding: utf-8 -*-
"""验证原生 WorkspaceBackend / AuthorityWorkspace / ReadOnlyWorkspace 安全边界与只读模式能力裁剪。"""

from pathlib import Path

from pydantic_ai.workspaces import AuthorityWorkspace, ReadOnlyWorkspace, WorkspaceReadOnlyError
from pydantic_ai_harness import FileSystem, Shell
import pytest

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, CodeSandboxSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.sandbox.contract import SandboxExecResult
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    parse_sandbox_virtual_path,
    wrap_run_workspace,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.registry import ToolSourceContext
from tests.support.artifacts import StaticCodeSandbox
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def test_parse_sandbox_virtual_path_enforces_root_boundaries() -> None:
    """虚拟路径解析严格限制在 /workspace、/input 与 /skills 三域并拒绝越界与隐藏元数据。"""
    assert parse_sandbox_virtual_path("/") == ("root", "")
    assert parse_sandbox_virtual_path("/workspace") == ("workspace", "")
    assert parse_sandbox_virtual_path("notes/a.md") == ("workspace", "notes/a.md")
    assert parse_sandbox_virtual_path("/workspace/notes/a.md") == ("workspace", "notes/a.md")
    assert parse_sandbox_virtual_path("/input/brief.pdf") == ("input", "brief.pdf")
    assert parse_sandbox_virtual_path("/skills/demo/SKILL.md") == ("skills", "demo/SKILL.md")

    for forbidden in ("/etc/passwd", "/tmp/x", "/workspace/../etc/passwd", "/input/../etc/hosts"):
        with pytest.raises(PermissionError):
            parse_sandbox_virtual_path(forbidden)

    for invalid in ("/workspace/.yp-meta", "/input/sub/a.txt", "/input/.hidden", "/skills/demo/.secret"):
        with pytest.raises(ValueError):
            parse_sandbox_virtual_path(invalid)


@pytest.mark.anyio
async def test_authority_workspace_and_readonly_workspace_isolation(tmp_path: Path) -> None:
    """验证 AuthorityWorkspace 分级权限（/input=user, /skills=operator, /workspace=none）与 ReadOnlyWorkspace 强制只读隔离。"""
    async with v2_test_env(
        tmp_path,
        db_name="ws-safety.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            run = AgentRun(
                id="run-safe-1",
                owner_id=1,
                thread_id="t-safe",
                session_id="s-safe",
                model_id=1,
                state=RunState.RUNNING,
                lease_token="lease-safe",
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            db.add(run)

        settings = AppSettings(code_sandbox=CodeSandboxSettings(storage_dir=str(tmp_path / "sbx")))
        provider = StaticCodeSandbox([SandboxExecResult(0, "ok", "", False, False, 5)])
        manager = provider.manager(settings=settings)
        try:
            async with env.sessions() as db:
                loaded_run = await db.get(AgentRun, "run-safe-1")
                assert loaded_run is not None

            backend = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=loaded_run, settings=settings)
            handle = await manager.acquire_for_run(env.sessions, loaded_run, settings, hydrate=False)
            await handle.instance.write_input_file("brief.txt", b"user-upload")
            await handle.instance.write_skill_file("audit/SKILL.md", b"operator-skill")

            # 1) 读写模式：AuthorityWorkspace 包装 + 默认 /skills 为 user 级权威 + 支持按目录提升 operator + 拒绝写 /input 与 /skills
            rw_ws = wrap_run_workspace(backend, readonly=False)
            assert isinstance(rw_ws, AuthorityWorkspace)
            assert await rw_ws.authority_of("/input/brief.txt") == "user"
            assert await rw_ws.authority_of("/skills/audit/SKILL.md") == "user"
            assert await rw_ws.authority_of("/workspace/draft.md") == "none"

            graded_ws = wrap_run_workspace(backend, readonly=False, skill_path_authority={"/skills/audit": "operator"})
            assert await graded_ws.authority_of("/skills/audit/SKILL.md") == "operator"
            assert await graded_ws.authority_of("/skills/other/SKILL.md") == "user"

            await rw_ws.write_bytes("/workspace/draft.md", b"hello")
            assert await rw_ws.read_bytes("/workspace/draft.md") == b"hello"
            assert await rw_ws.read_bytes("/input/brief.txt") == b"user-upload"
            assert await rw_ws.read_bytes("/skills/audit/SKILL.md") == b"operator-skill"

            for ro_target in ("/input/hack.txt", "/skills/audit/hack.md"):
                with pytest.raises(WorkspaceReadOnlyError):
                    await rw_ws.write_bytes(ro_target, b"bad")
                with pytest.raises(WorkspaceReadOnlyError):
                    await rw_ws.remove(ro_target)

            # 2) 只读模式：ReadOnlyWorkspace 阻断 /workspace 写入、删除与 Shell 执行，保留读取
            ro_ws = wrap_run_workspace(backend, readonly=True)
            assert isinstance(ro_ws, ReadOnlyWorkspace)
            assert await ro_ws.read_bytes("/workspace/draft.md") == b"hello"
            assert await ro_ws.read_bytes("/input/brief.txt") == b"user-upload"

            with pytest.raises(WorkspaceReadOnlyError):
                await ro_ws.write_bytes("/workspace/blocked.txt", b"no")
            with pytest.raises(WorkspaceReadOnlyError):
                await ro_ws.make_dir("/workspace/sub")
            with pytest.raises(WorkspaceReadOnlyError):
                await ro_ws.remove("/workspace/draft.md")
            with pytest.raises(WorkspaceReadOnlyError):
                await ro_ws.run("echo blocked", shell=True)
        finally:
            await manager.aclose()


@pytest.mark.anyio
async def test_readonly_workspace_mode_strips_writes_and_shell_but_keeps_execute_python(tmp_path: Path) -> None:
    """只读工作区模式剥离 FileSystem 写工具与 Shell(run_command)，但保留只读文件工具与 execute_python。"""
    async with v2_test_env(
        tmp_path,
        db_name="ws-readonly-mode.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            ro_run = AgentRun(
                id="run-ro",
                owner_id=1,
                thread_id="t-ro",
                session_id="s-ro",
                model_id=1,
                state=RunState.RUNNING,
                lease_token="lease-ro",
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            rw_run = AgentRun(
                id="run-rw",
                owner_id=1,
                thread_id="t-rw",
                session_id="s-rw",
                model_id=1,
                state=RunState.RUNNING,
                lease_token="lease-rw",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            db.add_all([ro_run, rw_run])

        settings = AppSettings(code_sandbox=CodeSandboxSettings(enabled=True, storage_dir=str(tmp_path / "sbx")))
        provider = StaticCodeSandbox([SandboxExecResult(0, "ok", "", False, False, 5)])
        manager = provider.manager(settings=settings)
        ws_source = WorkspaceToolSource()
        code_source = CodeExecutionToolSource()
        try:
            async with env.sessions() as db:
                model = await db.get(ModelCatalog, 1)
                loaded_ro = await db.get(AgentRun, "run-ro")
                loaded_rw = await db.get(AgentRun, "run-rw")
                assert model is not None and loaded_ro is not None and loaded_rw is not None

                src_ctx = ToolSourceContext(sessions=env.sessions, model=model, sandbox_manager=manager, settings=settings)

                # readonly 模式
                ro_ws_caps = await ws_source.capabilities(db, loaded_ro, context=src_ctx)
                assert len(ro_ws_caps) == 2
                assert isinstance(ro_ws_caps[0], SandboxWorkspaceCapability) and ro_ws_caps[0].is_writable is False
                assert isinstance(ro_ws_caps[1], FileSystem) and ro_ws_caps[1].read_only is True

                ro_ws_specs = {s.name for s in await ws_source.specs(db, loaded_ro, context=src_ctx)}
                assert ro_ws_specs == {"read_file", "list_directory", "grep", "list_files", "file_info"}

                ro_code_caps = await code_source.capabilities(db, loaded_ro, context=src_ctx)
                assert ro_code_caps == ()
                ro_code_specs = {s.name for s in await code_source.specs(db, loaded_ro, context=src_ctx)}
                assert ro_code_specs == {"execute_python"}

                # shared 读写模式
                rw_ws_caps = await ws_source.capabilities(db, loaded_rw, context=src_ctx)
                assert isinstance(rw_ws_caps[0], SandboxWorkspaceCapability) and rw_ws_caps[0].is_writable is True
                assert isinstance(rw_ws_caps[1], FileSystem) and rw_ws_caps[1].read_only is False

                rw_ws_specs = {s.name for s in await ws_source.specs(db, loaded_rw, context=src_ctx)}
                assert {"write_file", "edit_file", "create_directory", "delete_workspace_file", "move_workspace_file"} <= rw_ws_specs

                rw_code_caps = await code_source.capabilities(db, loaded_rw, context=src_ctx)
                assert len(rw_code_caps) == 1 and isinstance(rw_code_caps[0], Shell)
                rw_code_specs = {s.name for s in await code_source.specs(db, loaded_rw, context=src_ctx)}
                assert rw_code_specs == {"execute_python", "run_command", "start_command", "check_command", "stop_command"}
        finally:
            await manager.aclose()
