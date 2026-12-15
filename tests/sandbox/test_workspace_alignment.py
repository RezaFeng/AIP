# -*- coding: utf-8 -*-
"""工具面与 pydantic-ai-harness 对齐、三层输出阈值与沙箱工作区 N+1 优化单测。"""

from pathlib import Path

import pytest
from pydantic_ai_harness.file_system import FileSystem
from pydantic_ai_harness.shell import Shell

from app.core.enums.common import UserRole
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, CodeSandboxSettings, RunRuntimeSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import create_run
from app.services.sandbox.contract import MAX_STDERR_BYTES, MAX_STDOUT_BYTES, SandboxFileEntry
from app.services.sandbox.sessions import ManagedSandboxHandle, SandboxSessionManager, resolve_sandbox_scope
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability
from app.services.tools.assembly import (
    TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS,
    TOOL_OUTPUT_SPILL_OVER_TOKENS,
    _build_tool_output_limits,
    finalize_resolved_toolset,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.registry import ToolSourceContext
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_tool_returns,
    make_test_tool,
)
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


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
async def test_read_file_exempt_while_cjk_tool_output_spills_or_truncates(tmp_path: Path) -> None:
    """验证 read_file 走 per_tool=() 免被二次截断，而普通工具中文超限输出按 over_tokens 触发截断。"""
    async with v2_test_env(
        tmp_path,
        db_name="read-file-exempt.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="验证免截断与中文截断")

        read_payload = "施工方案正文行\n" * 3500  # > 10k tokens，但属于 read_file 应原样透传
        other_payload = "核查日志明细行\n" * 5000  # 普通工具超过 token 阈值，应触发截断

        async def fake_read_file() -> str:
            return read_payload

        async def fake_dump() -> str:
            return other_payload

        tools = [make_test_tool("read_file", fake_read_file), make_test_tool("dump_cjk", fake_dump)]
        seen: dict[str, str] = {}

        def on_model(messages, _settings, _params):
            returns = extract_tool_returns(messages)
            if not returns:
                return ai_tool_calls(
                    [
                        {"id": "c-1", "name": "read_file", "args": {}},
                        {"id": "c-2", "name": "dump_cjk", "args": {}},
                    ]
                )
            for part in returns:
                seen[part.tool_name] = str(part.content)
            return ai_text("完成")

        async def resolve_tools(_db, _run):
            fin = finalize_resolved_toolset(
                sessions=env.sessions,
                run=_run,
                lease_token=_run.lease_token or "",
                tools=tools,
                interrupt_on={},
                settings=AppSettings(),
            )
            assert not isinstance(fin, str)
            return fin

        done = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolve_tools,
        )
        assert done.state == "completed"
        assert seen["read_file"] == read_payload
        assert len(seen["dump_cjk"]) < len(other_payload)
        assert len(seen["dump_cjk"]) <= TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS + 512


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

        # Skill 激活版本号递增后，自动穿透缓存重新 acquire_for_run
        mgr._skill_rev += 1
        assert await backend.exists("/workspace/plan.json") is True
        assert mgr.acquire_calls == 2
