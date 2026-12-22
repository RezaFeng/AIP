# -*- coding: utf-8 -*-
"""沙箱 Shell 阻塞轮询、纯工作区 hydrate=False 热容器复用与共享会话 present_files 去重单测。"""

from __future__ import annotations

from pathlib import Path
import time
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import json
import pytest
from pydantic_ai.models.test import TestModel as SDKTestModel
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.artifacts.store import list_session_ready_deliverables_by_source
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.lifecycle import ManagedSandboxHandle, SandboxScope, SandboxSessionManager
from app.services.sandbox.mounts import ProvisionedSandboxContract
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.bindings import ToolContext
from app.services.tools.builtin.code_execution import _WaitingShellToolset
from app.services.tools.builtin.workspace import present_files_tool
from tests.support.models import invoke_tool
from tests.support.v2 import create_test_sqlite_engine


class _FakeJob:
    def __init__(self, finish_after_polls: int = 2) -> None:
        self._polls = 0
        self._finish_after = finish_after_polls
        self.output_path = "/tmp/out"
        self.stderr_path = "/tmp/err"

    async def status(self) -> tuple[bool, int | None]:
        self._polls += 1
        if self._polls >= self._finish_after:
            return False, 0
        return True, None


@pytest.mark.anyio
async def test_waiting_shell_check_command_blocks_until_exit_and_caps_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    toolset = _WaitingShellToolset(
        allowed_commands=(),
        denied_commands=(),
        denied_operators=(),
        default_timeout=10.0,
        max_output_chars=4096,
        persist_cwd=False,
        allow_interactive=False,
        tools=("check_command",),
    )
    job = _FakeJob(finish_after_polls=2)
    settled: list[str] = []

    async def _fake_job(_ctx: Any, _cid: str) -> _FakeJob:
        return job

    async def _fake_read(_job: Any) -> tuple[str, str]:
        return "done\n", ""

    monkeypatch.setattr(toolset, "_job", _fake_job)
    monkeypatch.setattr(toolset, "_read_bg_output", _fake_read)
    import pydantic_ai_harness.shell._toolset as shell_tools

    monkeypatch.setattr(shell_tools, "settle_job", lambda _ctx, cid: settled.append(cid))

    t0 = time.monotonic()
    out = await toolset.check_command(RunContext(deps=None, model=SDKTestModel(), usage=RunUsage()), "a" * 32, wait_seconds=120.0)
    elapsed = time.monotonic() - t0
    assert "[status: finished]" in out
    assert "done" in out
    assert settled == ["a" * 32]
    assert elapsed < 2.0


@pytest.mark.anyio
async def test_workspace_pure_ops_skip_hydrate_while_run_command_hydrates(tmp_path: Path) -> None:
    calls: list[bool] = []
    selections: list[tuple[str, ...]] = []
    settings = AppSettings(code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path), enable_network_deny_policy=False))
    cs = settings.code_sandbox
    contract = ProvisionedSandboxContract(1, 1, "t1:u1:session:s-hyd", False, False, float(cs.cpus), int(cs.memory_mib), ())

    class _FakeStorage:
        async def list_entries(self, _root: str) -> list[Any]:
            return []

        async def stat_entry(self, _root: str, _rel: str) -> tuple[bool, int] | None:
            return False, 4

        async def read_bytes(self, _rel: str) -> bytes:
            return b"data"

        async def copy_file_to_local(self, _rel: str, dst: Path, *, root: str = "workspace", max_bytes: int | None = None) -> None:
            del root, max_bytes
            dst.write_bytes(b"data")

    class _FakeCompute:
        async def execute(self, _req: Any) -> Any:
            return SimpleNamespace(exit_code=0, stdout="ok", stderr="")

    class _FakeManager:
        def __init__(self) -> None:
            self.backend = SimpleNamespace(backend_name="bwrap", supports_background_commands=False)
            self.recorded_outputs: dict[str, set[str]] = {}
            self._handle = ManagedSandboxHandle(
                lease_id=1,
                scope=SandboxScope(tenant_id=1, owner_id=1, scope_key="t1:u1:session:s-hyd", session_id="s-hyd", persistent=True),
                compute=Mock(wraps=_FakeCompute()),
                storage=Mock(wraps=_FakeStorage()),
                synced_inputs={},
                provisioned_contract=contract,
            )

        def has_active_run(self, _run_id: str) -> bool:
            return True

        def has_active_scope(self, *_args: Any) -> bool:
            return True

        def run_skill_revision(self, _run_id: str) -> int:
            return 1

        async def acquire_for_run(self, _sessions: Any, _run: Any, _settings: Any, *, hydrate: bool = True, **_kw: Any) -> ManagedSandboxHandle:
            selections.append(tuple(_kw["extra_input_ids"]))
            calls.append(hydrate)
            return self._handle

    settings = AppSettings(code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path), enable_network_deny_policy=False))
    run = AgentRun(
        id="run-hyd-1",
        tenant_id=1,
        owner_id=1,
        session_id="s-hyd",
        parent_run_id=None,
        space_id=None,
        workspace_mode=AgentWorkspaceMode.SHARED.value,
        tool_timeout_seconds=120,
    )
    be = SandboxWorkspaceBackend(manager=Mock(wraps=_FakeManager()), sessions=async_sessionmaker(), run=run, settings=settings)
    await be.list_dir("/workspace")
    await be.stat("/workspace/a.txt")
    await be.read_bytes("/workspace/a.txt")
    assert calls == [False]
    await be.run(["echo", "ok"])
    assert calls == [False, True]

    from app.services.tools.builtin.code_execution import _WaitingShell

    shell = _WaitingShell(tools=("run_command",)).get_toolset()
    assert isinstance(shell, _WaitingShellToolset)
    ctx = RunContext(deps=None, model=SDKTestModel(), usage=RunUsage(), workspace=wrap_run_workspace(be))
    assert "input_artifact_ids" in shell.tools["run_command"].function_schema.json_schema["properties"]
    assert "ok" in await shell.run_command(ctx, "ls /input", input_artifact_ids=["report"])
    await shell.run_command(ctx, "ls /input")
    await shell.run_command(ctx, "ls /input")
    assert selections == [(), (), ("report",), ()]


@pytest.mark.anyio
async def test_present_files_reuses_shared_session_deliverable_on_exact_sha_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_test_sqlite_engine(tmp_path / "present-dedup.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx"), enable_network_deny_policy=False),
    )
    manager = SandboxSessionManager(settings=settings)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="pd-u", password="x", role=UserRole.ADMIN))
            sess = AgentSession(id="sess-pd", owner_id=1, thread_id="th-pd", title="dedup")
            db.add(sess)
            await db.flush()
            parent = await create_run(
                db,
                1,
                session_id=sess.id,
                thread_id=sess.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="parent",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
            )
            child = await create_run(
                db,
                1,
                session_id=sess.id,
                parent_run_id=parent.id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="child",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
            )
            import hashlib

            payload = b"same-excel-bytes"
            sha = hashlib.sha256(payload).hexdigest()
            db.add(
                Artifact(
                    id="art-child-ready",
                    tenant_id=1,
                    owner_id=1,
                    run_id=child.id,
                    filename="report.csv",
                    media_type="text/csv",
                    byte_size=len(payload),
                    sha256=sha,
                    storage_key="k-child-ready",
                    source=ArtifactOrigin.GENERATED,
                    state=ArtifactState.READY,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    source_path="output/report.csv",
                )
            )
            parent_id, parent_token = parent.id, parent.lease_token or "tok-parent"
            parent.state = "running"  # type: ignore[assignment]
            parent.lease_token = parent_token

        async with sessions() as db:
            found = await list_session_ready_deliverables_by_source(db, session_id="sess-pd", owner_id=1, exclude_run_id=parent_id)
            assert ("output/report.csv", sha) in found

        be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
        ws = wrap_run_workspace(be)
        cap = SandboxWorkspaceCapability(ws, backend=be)
        await ws.write_bytes("/workspace/output/report.csv", payload)

        staged_calls: list[str] = []
        import app.services.artifacts.store as art_store
        import app.services.tools.builtin.workspace as ws_tools

        orig_stage = art_store.stage_generated_artifact_from_path

        async def _spy_stage(*args: Any, **kwargs: Any) -> Any:
            staged_calls.append(str(args[4]))
            return await orig_stage(*args, **kwargs)

        monkeypatch.setattr(art_store, "stage_generated_artifact_from_path", _spy_stage)

        async def _fake_ws_ctx(_ctx: Any, _mgr: Any) -> tuple[AgentRun, Any, Any]:
            return parent, ws, cap

        monkeypatch.setattr(ws_tools, "_acquire_workspace_ctx", _fake_ws_ctx)
        ctx = ToolContext(sessions=sessions, run_id=parent_id, owner_id=1, lease_token=parent_token, settings=settings, sandbox_manager=manager)
        tool = present_files_tool(ctx)
        res = json.loads(await invoke_tool(tool, ctx, {"paths": ["output/report.csv"]}))
        assert res["published"][0]["artifact_id"] == "art-child-ready"
        assert staged_calls == []
    finally:
        await manager.aclose()
        await engine.dispose()
