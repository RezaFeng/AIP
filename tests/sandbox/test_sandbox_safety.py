# -*- coding: utf-8 -*-
"""验证原生 WorkspaceBackend / AuthorityWorkspace / ReadOnlyWorkspace 安全边界与只读模式能力裁剪。"""

from pathlib import Path
import json
import shutil
from types import SimpleNamespace
from typing import cast

from pydantic_ai.models.test import TestModel
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
from pydantic_ai.workspaces import AuthorityWorkspace, ReadOnlyWorkspace, WorkspaceReadOnlyError, WorkspaceTimeoutError
from pydantic_ai_harness import FileSystem, Shell
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import UserRole
from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import BuiltinCapability, ToolEffect
from app.core.settings import AppSettings, CodeSandboxSettings, RunRuntimeSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.services.harness.prompts import build_system_prompt
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.backends.bwrap import LocalBwrapBackend, _probe_bwrap_mode
from app.services.sandbox.compute import ComputeInstance, SandboxExecResult
from app.services.sandbox.mounts import (
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    SandboxCommandTimeoutError,
    SandboxFileEntry,
    normalize_input_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
    resolve_mount_plan,
)
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.lifecycle import (
    ManagedSandboxHandle,
    SandboxSessionManager,
    _is_persistent_scope_key,
    _scope_has_other_runs,
    resolve_sandbox_scope,
)
from app.services.sandbox.storage import WorkspaceStorage
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    parse_sandbox_virtual_path,
    wrap_run_workspace,
)
from app.services.tools.bindings import TOOL_OUTPUT_SPILL_OVER_TOKENS, _build_tool_output_limits
from app.services.tools.builtin.code_execution import CodeExecutionToolSource, code_execution_tool
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.invocation import tool_error_content
from app.services.tools.bindings import (
    ToolContext,
    ToolSourceContext,
    prompt_groups_for_tool_names,
)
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

    for invalid in ("/workspace/.loom-meta", "/input/sub/a.txt", "/input/.hidden", "/skills/demo/.secret"):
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
            await handle.storage.write_input_file("brief.txt", b"user-upload")
            await handle.storage.write_skill_file("audit/SKILL.md", b"operator-skill")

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
                assert {"write_file", "edit_file", "create_directory", "delete_workspace_file", "move_workspace_file", "present_files"} <= rw_ws_specs

                rw_code_caps = await code_source.capabilities(db, loaded_rw, context=src_ctx)
                assert len(rw_code_caps) == 1 and isinstance(rw_code_caps[0], Shell)
                assert tuple(rw_code_caps[0].tools) == ("run_command", "start_command", "check_command", "stop_command")
                rw_code_specs = {s.name for s in await code_source.specs(db, loaded_rw, context=src_ctx)}
                assert rw_code_specs == {"execute_python", "run_command", "start_command", "check_command", "stop_command"}
        finally:
            await manager.aclose()


def test_normalize_workspace_input_and_skill_relpaths() -> None:
    """/workspace、/input、/skills 相对路径规范化与越界/元数据拦截。"""
    assert normalize_workspace_relpath("drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("/workspace/drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("/workspace", allow_root=True) == ""

    assert normalize_input_relpath("/input/brief.pdf") == "brief.pdf"
    assert normalize_input_relpath("/input", allow_root=True) == ""

    assert normalize_skill_relpath("/skills/demo/SKILL.md") == "demo/SKILL.md"
    assert normalize_skill_relpath("/skills", allow_root=True) == ""

    for bad in ("", ".", "/workspace", "../escape", "a/../b", "/etc/passwd", ".loom-meta", "sub/.loom-hidden", "a\\b", "a\x00b"):
        with pytest.raises(ValueError):
            normalize_workspace_relpath(bad)
    for bad_in in ("", "/input", "../x", "sub/a.txt", ".hidden"):
        with pytest.raises(ValueError):
            normalize_input_relpath(bad_in)
    for bad_sk in ("", "/skills", "../escape", "/skills/../a", "/skills/.hidden"):
        with pytest.raises(ValueError):
            normalize_skill_relpath(bad_sk)


def test_sandbox_transport_limits_and_default_request_limit() -> None:
    assert MAX_STDOUT_BYTES == 4 * 1024 * 1024
    assert MAX_STDERR_BYTES == 512 * 1024
    assert RunRuntimeSettings().request_limit is None


@pytest.mark.anyio
async def test_workspace_and_shell_alignment_and_read_file_passthrough(tmp_path: Path) -> None:
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(enabled=True, backend="bwrap", storage_dir=str(tmp_path / "sbx")),
    )
    async with v2_test_env(
        tmp_path,
        db_name="ws-align.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            run = await create_run(
                db,
                1,
                model_id=1,
                input_text="验证工具对齐",
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            run_id = run.id

        manager = SandboxSessionManager(settings=settings)
        try:
            async with env.sessions() as db:
                loaded_run = await db.get(AgentRun, run_id)
                loaded_model = await db.get(ModelCatalog, 1)
                assert loaded_run is not None and loaded_model is not None
                ctx = ToolSourceContext(sessions=env.sessions, model=loaded_model, sandbox_manager=manager, settings=settings)

                ws_caps = await WorkspaceToolSource().capabilities(db, loaded_run, context=ctx)
                assert len(ws_caps) == 2
                assert isinstance(ws_caps[0], SandboxWorkspaceCapability)
                fs = ws_caps[1]
                assert isinstance(fs, FileSystem)
                assert fs.content_hashes is True
                assert fs.max_read_lines == 2000
                assert fs.max_read_chars == 32_000
                assert fs.max_line_chars == 2000
                assert "**/.pydantic-ai-harness/**" in fs.read_only_patterns

                ws_specs = {spec.name for spec in await WorkspaceToolSource().specs(db, loaded_run, context=ctx)}
                assert {"read_file", "grep", "list_files", "list_directory", "file_info"} <= ws_specs
                assert "search_files" not in ws_specs
                assert "find_files" not in ws_specs

                code_caps = await CodeExecutionToolSource().capabilities(db, loaded_run, context=ctx)
                assert len(code_caps) == 1 and isinstance(code_caps[0], Shell)
                assert code_caps[0].max_output_chars == 256_000

                limits = _build_tool_output_limits(ws_caps)
                assert limits.over_tokens is True
                assert limits.per_tool.get("read_file") == ()
                assert limits.bands[0].over == TOOL_OUTPUT_SPILL_OVER_TOKENS
        finally:
            await manager.aclose()


@pytest.mark.anyio
async def test_workspace_backend_caches_handle_and_uses_o1_stat(tmp_path: Path) -> None:
    """验证 SandboxWorkspaceBackend 短 TTL 缓存避免重复 acquire_for_run，且 exists/stat 走 stat_entry 不触发全量 list_files。"""
    settings = AppSettings()
    async with v2_test_env(
        tmp_path,
        db_name="ws-cache.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="验证缓存")

        class _FakeStorage:
            workspace_dir = None

            def __init__(self) -> None:
                self.stat_calls = 0
                self.list_calls = 0

            async def stat_entry(self, root: str, rel: str) -> tuple[bool, int | None] | None:
                self.stat_calls += 1
                if root == "workspace" and rel == "plan.json":
                    return (False, 42)
                return None

            async def list_entries(self, root: str = "workspace") -> list[SandboxFileEntry]:
                del root
                self.list_calls += 1
                return [SandboxFileEntry(path="plan.json", byte_size=42)]

        fake_storage = _FakeStorage()
        handle = ManagedSandboxHandle(
            lease_id=1,
            scope=resolve_sandbox_scope(run),
            compute=cast(ComputeInstance, SimpleNamespace(instance_id="fake-1")),
            storage=cast(WorkspaceStorage, fake_storage),
            synced_inputs={},
        )

        class _FakeManager:
            def __init__(self) -> None:
                self.backend = type("B", (), {"backend_name": "fake"})()
                self.acquire_calls = 0
                self._skill_rev = 0
                self._active = True

            def has_active_run(self, _run_id: str) -> bool:
                return self._active

            def run_skill_revision(self, _run_id: str) -> int:
                return self._skill_rev

            async def acquire_for_run(self, *_args, **_kwargs) -> ManagedSandboxHandle:
                self.acquire_calls += 1
                return handle

        mgr = _FakeManager()
        backend = SandboxWorkspaceBackend(
            manager=cast(SandboxSessionManager, mgr),
            sessions=env.sessions,
            run=run,
            settings=settings,
        )

        assert await backend.exists("/workspace/plan.json") is True
        st = await backend.stat("/workspace/plan.json")
        assert st.is_dir is False and st.size == 42
        assert await backend.exists("/workspace/missing.json") is False
        assert mgr.acquire_calls == 1
        assert fake_storage.stat_calls == 3
        assert fake_storage.list_calls == 0

        mgr._skill_rev += 1
        assert await backend.exists("/workspace/plan.json") is True
        assert mgr.acquire_calls == 2


@pytest.mark.anyio
async def test_workspace_list_files_uses_list_dir_without_shell_ripgrep(tmp_path: Path) -> None:
    """_WorkspaceFileSystemToolset._list_files 必须走 list_dir，避免触发 workspace.run(rg) 的 hydrate=True 重建。"""
    from collections.abc import Mapping
    from pydantic_ai.workspaces import CommandResult, LocalWorkspaceBackend, WorkspaceCommand
    from pydantic_ai_harness.file_system import FileSystem
    from app.services.tools.builtin.workspace import _WorkspaceFileSystemToolset

    out_dir = tmp_path / "workspace" / "output"
    out_dir.mkdir(parents=True)
    (out_dir / "report.xlsx").write_bytes(b"ok")

    class _NoRunLocalWorkspace(LocalWorkspaceBackend):
        def __init__(self, root_dir: Path) -> None:
            super().__init__(root_dir)
            self.run_calls = 0

        async def run(
            self,
            command: WorkspaceCommand,
            *,
            shell: bool = False,
            env: Mapping[str, str] | None = None,
            timeout: float | None = None,
        ) -> CommandResult:
            del command, shell, env, timeout
            self.run_calls += 1
            raise AssertionError("list_files 不应调用 workspace.run(rg)")

    ws = _NoRunLocalWorkspace(tmp_path)
    fs = FileSystem(root_dir=str(tmp_path), tools=("list_files",))
    ts = fs._file_system_toolset()
    ts.__class__ = _WorkspaceFileSystemToolset
    scope = await ts._scope(ws)
    out_all = await ts._list_files(scope, None, str(out_dir), glob=None)
    out_glob = await ts._list_files(scope, None, str(out_dir), glob="*.xlsx")
    assert "report.xlsx" in out_all
    assert "report.xlsx" in out_glob
    assert ws.run_calls == 0


@pytest.mark.anyio
async def test_readonly_scope_resolution_persistence_and_lease_busy(tmp_path: Path) -> None:
    """readonly 运行解析为独立临时 :ro: 作用域，不持久化，且不被父运行活跃状态阻塞清理。"""
    async with v2_test_env(
        tmp_path,
        db_name="ro-scope-lease.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            parent_run = AgentRun(
                id="run-parent-1",
                owner_id=1,
                thread_id="t-parent",
                session_id="sess-1",
                state=RunState.RUNNING,
                workspace_mode=AgentWorkspaceMode.SHARED.value,
            )
            ro_child = AgentRun(
                id="run-ro-child-1",
                owner_id=1,
                parent_run_id="run-parent-1",
                thread_id="t-ro-child",
                session_id="sess-1",
                state=RunState.COMPLETED,
                workspace_mode=AgentWorkspaceMode.READONLY.value,
            )
            db.add_all([parent_run, ro_child])

        parent_scope = resolve_sandbox_scope(parent_run)
        ro_scope = resolve_sandbox_scope(ro_child)
        assert ro_scope.workspace_readonly is True
        assert ro_scope.persistent is False
        assert ro_scope.ephemeral_compute is True
        assert ro_scope.parent_scope_key is None
        assert ro_scope.readonly_source_scope_key == parent_scope.scope_key
        assert ro_scope.scope_key == "t1:ro:run-ro-child-1"
        assert _is_persistent_scope_key(ro_scope.scope_key, ro_scope.session_id) is False
        assert _is_persistent_scope_key(parent_scope.scope_key, parent_scope.session_id) is True

        async with env.sessions() as db:
            ro_lease = SandboxLease(
                scope_key=ro_scope.scope_key,
                owner_id=1,
                session_id="sess-1",
                provider="bwrap",
            )
            assert await _scope_has_other_runs(db, ro_lease.scope_key, ro_lease.session_id) is False


@pytest.mark.anyio
async def test_bwrap_readonly_execute_python_enforces_physical_ro_workspace_and_cleans_up(tmp_path: Path) -> None:
    """真实 bwrap 下 readonly 模式的 execute_python 可读父 /workspace、可写 /tmp，但物理写 /workspace 被内核拒绝且父目录完好。"""
    if _probe_bwrap_mode(shutil.which("bwrap")) != "full":
        pytest.skip("bwrap full namespace isolation unavailable in current environment")

    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            enabled=True,
            backend="bwrap",
            storage_dir=str(tmp_path / "sbx"),
        ),
        run=RunRuntimeSettings(),
    )
    async with v2_test_env(
        tmp_path,
        db_name="bwrap-ro-exec.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            parent_run = AgentRun(
                id="run-parent-bwrap",
                owner_id=1,
                thread_id="t-p-bwrap",
                session_id="s-bwrap",
                model_id=1,
                state=RunState.RUNNING,
                lease_token="lease-p",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            ro_run = AgentRun(
                id="run-ro-bwrap",
                owner_id=1,
                parent_run_id="run-parent-bwrap",
                thread_id="t-ro-bwrap",
                session_id="s-bwrap",
                model_id=1,
                state=RunState.RUNNING,
                lease_token="lease-ro",
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            db.add_all([parent_run, ro_run])

        backend = LocalBwrapBackend(settings.code_sandbox)
        manager = SandboxSessionManager(backend=backend, settings=settings)
        try:
            parent_handle = await manager.acquire_for_run(env.sessions, parent_run, settings, hydrate=False)
            await parent_handle.storage.write_bytes("data.txt", b"hello-readonly")
            parent_ws_dir = parent_handle.storage.workspace_dir
            assert isinstance(parent_ws_dir, Path)

            ctx = ToolContext(
                env.sessions,
                ro_run.id,
                1,
                "lease-ro",
                settings=settings,
                sandbox_manager=manager,
            )
            py_tool = code_execution_tool(ctx, readonly=True)
            assert "只读" in (py_tool.description or "")

            # 1) 可读取父 /workspace 文件，且可写 /tmp 临时文件
            res_read = await py_tool.function(
                RunContext(deps=ctx, model=TestModel(), usage=RunUsage(), tool_call_id="c1"),
                code=(
                    "from pathlib import Path\n"
                    "Path('/tmp/scratch.txt').write_text('ok')\n"
                    "print(Path('/workspace/data.txt').read_text(), Path('/tmp/scratch.txt').read_text())\n"
                ),
                input_artifact_ids=None,
            )
            assert res_read.metadata["exit_code"] == 0
            assert "hello-readonly ok" in res_read.return_value
            assert res_read.metadata["workspace_changed_files"] == []

            # 2) Python open 写 /workspace 被内核 --ro-bind 物理拦截
            res_write = await py_tool.function(
                RunContext(deps=ctx, model=TestModel(), usage=RunUsage(), tool_call_id="c2"),
                code="open('/workspace/hack.txt', 'w').write('bad')",
                input_artifact_ids=None,
            )
            assert res_write.metadata["exit_code"] != 0
            assert "Read-only file system" in res_write.return_value or "PermissionError" in res_write.return_value

            # 3) 通过 subprocess 绕过 Shell 剥离也无法修改 /workspace
            res_subproc = await py_tool.function(
                RunContext(deps=ctx, model=TestModel(), usage=RunUsage(), tool_call_id="c3"),
                code=(
                    "import subprocess, sys\n"
                    "r = subprocess.run(['touch', '/workspace/hack2.txt'], capture_output=True, text=True)\n"
                    "sys.stderr.write(r.stderr)\n"
                    "sys.exit(r.returncode)\n"
                ),
                input_artifact_ids=None,
            )
            assert res_subproc.metadata["exit_code"] != 0
            assert not (parent_ws_dir / "hack.txt").exists()
            assert not (parent_ws_dir / "hack2.txt").exists()
            assert (parent_ws_dir / "data.txt").read_text(encoding="utf-8") == "hello-readonly"

            # 4) 只读模式经父工作区快照隔离克隆，仍可读 data.txt 且父工作区完好
            ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=ro_run, settings=settings)
            assert await ws_backend.read_bytes("/workspace/data.txt") == b"hello-readonly"
        finally:
            await manager.close_run(ro_run.id)
            await manager.close_run(parent_run.id)
            await manager.aclose()


@pytest.mark.anyio
async def test_opensandbox_readonly_workspace_mounts_no_pvc_and_blocks_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OpenSandbox 无卷模式下 workspace_readonly=True 不挂载持久卷、创建 755/555 基础目录且拒绝写操作。"""
    settings = CodeSandboxSettings(
        enabled=True,
        backend="opensandbox",
        service_url="http://127.0.0.1:8080",
        warm_pool_max_idle=0,
    )
    backend = OpenSandboxBackend(settings)
    captured: dict[str, object] = {}
    created_dirs: dict[str, int] = {}

    class _FakeFiles:
        async def create_directories(self, entries: list[object]) -> None:
            for e in entries:
                created_dirs[str(e.path)] = int(e.mode)

    class _FakeSandbox:
        id = "os-ro-1"
        files = _FakeFiles()

        async def kill(self) -> None:
            return None

        async def close(self) -> None:
            return None

    async def _fake_create(*args, **kwargs):
        captured["volumes"] = kwargs.get("volumes")
        return _FakeSandbox()

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_create)

    source_scope = "t1:u1:session:s-parent"
    ro_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key="t1:ro:run-ro-1",
        workspace_mode="readonly",
        workspace_source_scope_key=source_scope,
        settings=settings,
        backend_capabilities=backend.capabilities,
    )
    inst = await backend.provision(ro_plan, ttl_seconds=300)
    storage = backend.open_workspace_storage(inst)
    assert captured["volumes"] is None
    assert created_dirs == {"/workspace": 755, "/input": 555, "/skills": 555}
    assert storage.workspace_dir is None

    with pytest.raises(PermissionError):
        await storage.write_bytes("a.txt", b"x")
    with pytest.raises(PermissionError):
        await storage.delete_file("a.txt")
    with pytest.raises(PermissionError):
        await storage.move_file("a.txt", "b.txt")


@pytest.mark.anyio
async def test_bwrap_vs_opensandbox_shell_background_gating_and_tool_effects(tmp_path: Path) -> None:
    """bwrap 后端自动裁剪后台命令三件套与对应提示词；OpenSandbox 保留全部四件套；执行类工具声明准确 ToolEffect。"""
    async with v2_test_env(
        tmp_path,
        db_name="shell-gating-effects.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            rw_run = AgentRun(
                id="run-rw-gate",
                owner_id=1,
                thread_id="t-rw-g",
                session_id="s-rw-g",
                model_id=1,
                state=RunState.RUNNING,
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            ro_run = AgentRun(
                id="run-ro-gate",
                owner_id=1,
                thread_id="t-ro-g",
                session_id="s-ro-g",
                model_id=1,
                state=RunState.RUNNING,
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
            db.add_all([rw_run, ro_run])

        code_source = CodeExecutionToolSource()
        bwrap_settings = AppSettings(code_sandbox=CodeSandboxSettings(enabled=True, backend="bwrap", storage_dir=str(tmp_path / "sbx")))
        bwrap_mgr = SandboxSessionManager(backend=LocalBwrapBackend(bwrap_settings.code_sandbox, allow_unsafe_fallback=True), settings=bwrap_settings)

        os_settings = AppSettings(
            code_sandbox=CodeSandboxSettings(
                enabled=True,
                backend="opensandbox",
                service_url="http://127.0.0.1:8080",
                enable_network_deny_policy=False,
            )
        )
        os_mgr = SandboxSessionManager(backend=OpenSandboxBackend(os_settings.code_sandbox), settings=os_settings)

        ro_net_deny_settings = AppSettings(
            code_sandbox=CodeSandboxSettings(
                enabled=True,
                backend="bwrap",
                enable_network_deny_policy=True,
                storage_dir=str(tmp_path / "sbx"),
            )
        )

        try:
            async with env.sessions() as db:
                model = await db.get(ModelCatalog, 1)
                loaded_rw = await db.get(AgentRun, "run-rw-gate")
                loaded_ro = await db.get(AgentRun, "run-ro-gate")
                assert model is not None and loaded_rw is not None and loaded_ro is not None

                # 1) bwrap: 仅保留 run_command，裁剪 start/check/stop
                bwrap_ctx = ToolSourceContext(sessions=env.sessions, model=model, sandbox_manager=bwrap_mgr, settings=bwrap_settings)
                bwrap_caps = await code_source.capabilities(db, loaded_rw, context=bwrap_ctx)
                assert len(bwrap_caps) == 1 and isinstance(bwrap_caps[0], Shell)
                assert tuple(bwrap_caps[0].tools) == ("run_command",)
                bwrap_specs = {s.name: s for s in await code_source.specs(db, loaded_rw, context=bwrap_ctx)}
                assert set(bwrap_specs) == {"execute_python", "run_command"}
                assert bwrap_specs["execute_python"].effect == ToolEffect.WRITE
                assert bwrap_specs["run_command"].effect == ToolEffect.WRITE

                # bwrap 提示词不包含 start_command 引导
                bwrap_groups = prompt_groups_for_tool_names(list(bwrap_specs))
                assert "sandbox" in bwrap_groups and "sandbox_background" not in bwrap_groups
                bwrap_prompt = build_system_prompt(tool_names=list(bwrap_specs))
                assert "start_command" not in bwrap_prompt

                # 2) OpenSandbox: 暴露全部 4 个 Shell 工具，且 ToolEffect 准确分级
                os_ctx = ToolSourceContext(sessions=env.sessions, model=model, sandbox_manager=os_mgr, settings=os_settings)
                os_caps = await code_source.capabilities(db, loaded_rw, context=os_ctx)
                assert len(os_caps) == 1 and isinstance(os_caps[0], Shell)
                assert tuple(os_caps[0].tools) == ("run_command", "start_command", "check_command", "stop_command")
                os_specs = {s.name: s for s in await code_source.specs(db, loaded_rw, context=os_ctx)}
                assert os_specs["execute_python"].effect == ToolEffect.WRITE
                assert os_specs["run_command"].effect == ToolEffect.WRITE
                assert os_specs["start_command"].effect == ToolEffect.WRITE
                assert os_specs["stop_command"].effect == ToolEffect.WRITE
                assert os_specs["check_command"].effect == ToolEffect.READ

                os_groups = prompt_groups_for_tool_names(list(os_specs))
                assert "sandbox" in os_groups and "sandbox_background" in os_groups
                os_prompt = build_system_prompt(tool_names=list(os_specs))
                assert "start_command" in os_prompt

                # 3) readonly + 允许出网 -> execute_python 仍为 WRITE；readonly + 无外网 -> READ
                ro_net_ctx = ToolSourceContext(sessions=env.sessions, model=model, sandbox_manager=os_mgr, settings=os_settings)
                ro_net_specs = {s.name: s for s in await code_source.specs(db, loaded_ro, context=ro_net_ctx)}
                assert set(ro_net_specs) == {"execute_python"}
                assert ro_net_specs["execute_python"].effect == ToolEffect.WRITE

                ro_deny_ctx = ToolSourceContext(sessions=env.sessions, model=model, sandbox_manager=bwrap_mgr, settings=ro_net_deny_settings)
                ro_deny_specs = {s.name: s for s in await code_source.specs(db, loaded_ro, context=ro_deny_ctx)}
                assert ro_deny_specs["execute_python"].effect == ToolEffect.READ
        finally:
            await bwrap_mgr.aclose()
            await os_mgr.aclose()


@pytest.mark.anyio
async def test_bwrap_timeout_error_omits_start_command_hint() -> None:
    """bwrap 后端超时报错与 tool_error_content(has_background_commands=False) 不得误导模型调用 start_command。"""

    class _BwrapTimeoutInst:
        instance_id = "bwrap-to"

        async def execute(self, *_args, **_kwargs) -> SandboxExecResult:
            raise SandboxCommandTimeoutError("timeout", stdout="part", stderr="")

    class _BwrapFakeMgr:
        backend = SimpleNamespace(backend_name="bwrap", supports_background_commands=False)

        def has_active_run(self, _run_id: str) -> bool:
            return True

        def run_skill_revision(self, _run_id: str) -> int:
            return 0

        async def acquire_for_run(self, *_args, **_kwargs):
            return SimpleNamespace(compute=_BwrapTimeoutInst(), storage=SimpleNamespace(workspace_dir=None))

    run = SimpleNamespace(
        id="r-bwrap-to",
        owner_id=1,
        session_id="s-1",
        space_id=None,
        parent_run_id=None,
        tenant_id=1,
        workspace_mode=AgentWorkspaceMode.SHARED.value,
        tool_timeout_seconds=30,
    )
    ws_backend = SandboxWorkspaceBackend(
        manager=cast(SandboxSessionManager, _BwrapFakeMgr()),
        sessions=cast(async_sessionmaker[AsyncSession], None),
        run=cast(AgentRun, run),
        settings=AppSettings(code_sandbox=CodeSandboxSettings(timeout_seconds=120)),
    )
    with pytest.raises(WorkspaceTimeoutError) as exc_info:
        await ws_backend.run("sleep 99", shell=True, timeout=30)
    assert "start_command" not in str(exc_info.value)
    assert "不支持后台命令" in str(exc_info.value)

    no_bg_err = json.loads(tool_error_content(TimeoutError("boom"), RunCallFailure.TIMEOUT, timeout_seconds=30, has_background_commands=False))
    assert "start_command" not in no_bg_err["message"]
