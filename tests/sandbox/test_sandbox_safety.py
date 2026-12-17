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
from app.core.settings import AppSettings, CodeSandboxSettings, RunRuntimeSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.runs.lifecycle import create_run
from app.services.sandbox.contract import (
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    SandboxExecResult,
    SandboxFileEntry,
    normalize_input_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
)
from app.services.sandbox.sessions import ManagedSandboxHandle, SandboxSessionManager, resolve_sandbox_scope
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    parse_sandbox_virtual_path,
    wrap_run_workspace,
)
from app.services.tools.assembly import TOOL_OUTPUT_SPILL_OVER_TOKENS, _build_tool_output_limits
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

    for bad in ("", ".", "/workspace", "../escape", "a/../b", "/etc/passwd", ".yp-meta", "sub/.yp-hidden", "a\\b", "a\x00b"):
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
                assert fs.content_hashes is False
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

        class _FakeInstance:
            def __init__(self) -> None:
                self.stat_calls = 0
                self.list_calls = 0

            async def stat_entry(self, root: str, rel: str) -> tuple[bool, int | None] | None:
                self.stat_calls += 1
                if root == "workspace" and rel == "plan.json":
                    return (False, 42)
                return None

            async def list_files(self) -> list[SandboxFileEntry]:
                self.list_calls += 1
                return [SandboxFileEntry(path="plan.json", byte_size=42)]

        fake_instance = _FakeInstance()
        handle = ManagedSandboxHandle(
            lease_id=1,
            scope=resolve_sandbox_scope(run),
            instance=fake_instance,  # type: ignore[arg-type]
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
            manager=mgr,  # type: ignore[arg-type]
            sessions=env.sessions,
            run=run,
            settings=settings,
        )

        assert await backend.exists("/workspace/plan.json") is True
        st = await backend.stat("/workspace/plan.json")
        assert st.is_dir is False and st.size == 42
        assert await backend.exists("/workspace/missing.json") is False
        assert mgr.acquire_calls == 1
        assert fake_instance.stat_calls == 3
        assert fake_instance.list_calls == 0

        mgr._skill_rev += 1
        assert await backend.exists("/workspace/plan.json") is True
        assert mgr.acquire_calls == 2
