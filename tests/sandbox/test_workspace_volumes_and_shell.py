# -*- coding: utf-8 -*-
"""验证持久化 /workspace 卷、流式大交付物发布、超时契约、原生 Shell 后台原语及 load_capability 错误分类。"""

from collections.abc import Sequence
from decimal import Decimal
import json
import os
from pathlib import Path
import time

import pytest
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.workspaces import WorkspaceTimeoutError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import RunCallFailure
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.artifacts.codecs import generated_max_bytes
from app.services.runs.lifecycle import claim_run, create_run
from app.services.sandbox.contract import (
    SandboxCommandTimeoutError,
    SandboxExecResult,
    SandboxSkillMount,
    scope_workspace_subpath,
)
from app.services.sandbox.opensandbox import OpenSandboxBackend
from app.services.sandbox.sessions import (
    SandboxSessionManager,
    hibernate_expired_sandboxes,
    prune_local_tool_directories,
)
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import publish_workspace_output_deliverables
from app.services.tools.call_runner import tool_error_content
from app.services.tools.execution import tool_exception_failure
from app.services.tools.registry import ToolSourceContext
from tests.support.sandbox import InMemorySandboxFiles


@pytest.mark.anyio
async def test_opensandbox_persistent_workspace_volume_mount_and_skip_workspace_mkdir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """配置 workspace_volume + workspace_dir 后，挂载 RW /workspace 卷且跳过对 /workspace 的 create_directories。"""
    captured_create: dict[str, object] = {}
    created_dirs: list[str] = []

    class _FakeFiles:
        async def create_directories(self, entries: list[object]) -> None:
            created_dirs.extend(str(getattr(e, "path", "")) for e in entries)

    class _FakeSandbox:
        id = "sbx-pws-1"
        files = _FakeFiles()

    async def _fake_create(*args: object, **kwargs: object) -> _FakeSandbox:
        del args
        captured_create.update(kwargs)
        return _FakeSandbox()

    monkeypatch.setattr("app.services.sandbox.opensandbox.Sandbox.create", _fake_create)
    ws_root = tmp_path / "workspaces"
    backend = OpenSandboxBackend(
        CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
        )
    )
    assert backend.supports_persistent_workspace_volumes is True

    scope_key = "t1:u1:session:abc-123"
    inst = await backend.create_session_sandbox(scope_key=scope_key, ttl_seconds=600)
    expected_sub = scope_workspace_subpath(scope_key)
    assert inst.workspace_dir == ws_root / expected_sub
    assert (ws_root / expected_sub / "output").is_dir()

    volumes = captured_create.get("volumes")
    assert isinstance(volumes, list) and len(volumes) == 1
    ws_vol = volumes[0]
    assert ws_vol.mount_path == "/workspace"
    assert ws_vol.read_only is False
    assert ws_vol.sub_path == expected_sub
    assert ws_vol.pvc is not None and ws_vol.pvc.claim_name == "y-point-workspaces"
    assert "/workspace" not in created_dirs
    assert "/input" in created_dirs and "/skills" in created_dirs


class _PersistentVolumeFakeInstance(InMemorySandboxFiles):
    def __init__(self, sandbox_id: str, workspace_dir: Path, registry: dict[str, "_PersistentVolumeFakeInstance"]) -> None:
        super().__init__()
        self.sandbox_id = sandbox_id
        self.workspace_dir = workspace_dir
        self._registry = registry
        self.export_tar_calls = 0
        self.import_tar_calls = 0
        self.destroyed = False

    async def export_workspace_tar(self) -> bytes:
        self.export_tar_calls += 1
        return b"tar"

    async def import_workspace_tar(self, archive: bytes) -> None:
        del archive
        self.import_tar_calls += 1

    async def renew(self, ttl_seconds: int) -> None:
        del ttl_seconds

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.sandbox_id, None)


class _PersistentVolumeFakeBackend:
    backend_name = "opensandbox"
    supports_native_skill_mounts = True
    supports_persistent_workspace_volumes = True

    def __init__(self, ws_root: Path) -> None:
        self.ws_root = ws_root
        self.instances: dict[str, _PersistentVolumeFakeInstance] = {}
        self.created: list[_PersistentVolumeFakeInstance] = []

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        return self.ws_root / scope_workspace_subpath(scope_key)

    async def create_session_sandbox(
        self,
        *,
        scope_key: str,
        ttl_seconds: int,
        skill_mounts: Sequence[SandboxSkillMount] = (),
    ) -> _PersistentVolumeFakeInstance:
        del ttl_seconds, skill_mounts
        ws_dir = self.resolve_workspace_host_dir(scope_key)
        (ws_dir / "output").mkdir(parents=True, exist_ok=True)
        sid = f"sbx-pvol-{len(self.created) + 1}"
        inst = _PersistentVolumeFakeInstance(sid, ws_dir, self.instances)
        self.instances[sid] = inst
        self.created.append(inst)
        return inst

    async def connect_session_sandbox(self, sandbox_id: str) -> _PersistentVolumeFakeInstance | None:
        inst = self.instances.get(sandbox_id)
        return None if (inst is None or inst.destroyed) else inst

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


@pytest.mark.anyio
async def test_persistent_workspace_hibernate_zero_tar_and_orphan_gc(tmp_path: Path) -> None:
    """持久化工作区卷模式下休眠零 tar 导出；GC 保护 ACTIVE/HIBERNATED 会话目录，清理孤儿 ws-* 目录。"""
    db_path = tmp_path / "pws_gc.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-pws", owner_id=1, agent_id=1, thread_id="t-pws", title="pws"))

    ws_root = tmp_path / "workspaces"
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
            idle_ttl_seconds=60,
            resource_grace_seconds=60,
            storage_dir=str(tmp_path / "sandbox-cache"),
        ),
    )
    backend = _PersistentVolumeFakeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run = await create_run(
                db, 1, input_text="hi", agent_id=1, session_id="s-pws", thread_id="t-pws",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            claimed = await claim_run(db, run.id)
        handle = await manager.acquire_for_run(sessions, claimed, settings)
        assert handle.instance.workspace_dir is not None

        # 将租约置为已过期且非忙碌（标记 run 完成）以触发休眠
        async with sessions.begin() as db:
            from datetime import timedelta
            from app.models.base import shanghai_now
            from app.models.run import AgentRun
            from app.core.enums.run import RunState

            run_row = await db.get(AgentRun, claimed.id)
            assert run_row is not None
            run_row.state = RunState.COMPLETED
            lease_row = await db.get(SandboxLease, handle.lease_id)
            assert lease_row is not None
            lease_row.idle_expires_at = shanghai_now(naive=True) - timedelta(seconds=10)

        hib = await hibernate_expired_sandboxes(sessions, backend=backend, settings=settings)
        assert hib["hibernated"] == 1
        assert backend.created[0].destroyed is True
        assert backend.created[0].export_tar_calls == 0

        # 创建超时孤儿工作区目录，验证 GC 保护 HIBERNATED 目录并清理孤儿目录
        orphan_dir = ws_root / ("ws-" + "f" * 32)
        orphan_dir.mkdir(parents=True, exist_ok=True)
        old_ts = time.time() - 3600
        os.utime(orphan_dir, (old_ts, old_ts))
        os.utime(handle.instance.workspace_dir, (old_ts, old_ts))

        gc = await prune_local_tool_directories(sessions, settings=settings.code_sandbox)
        assert gc["directories"] == 1
        assert handle.instance.workspace_dir.exists()
        assert not orphan_dir.exists()
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_streaming_deliverable_over_10mib_and_skipped_out_reporting(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """持久化卷模式下流式发布 >10 MiB 交付物零内存加载，超限文件通过 skipped_out 明确暴露。"""
    uploaded_paths: list[tuple[str, Path]] = []

    async def _fake_store_blob(key: str, path: Path, *, namespace: str = "", settings=None) -> None:
        del namespace, settings
        uploaded_paths.append((key, path))

    monkeypatch.setattr("app.services.artifacts.store.store_blob", _fake_store_blob)
    db_path = tmp_path / "deliver.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-deliv", owner_id=1, agent_id=1, thread_id="t-deliv", title="deliv"))

    ws_root = tmp_path / "workspaces"
    art_settings = ArtifactStorageSettings(upload_max_bytes=12 * 1024 * 1024, generated_max_bytes=12 * 1024 * 1024)
    assert generated_max_bytes(art_settings) == 12 * 1024 * 1024
    settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
        ),
    )
    backend = _PersistentVolumeFakeBackend(ws_root)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run = await create_run(
                db, 1, input_text="export", agent_id=1, session_id="s-deliv", thread_id="t-deliv",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            claimed = await claim_run(db, run.id)
        handle = await manager.acquire_for_run(sessions, claimed, settings)
        ws_dir = handle.instance.workspace_dir
        assert ws_dir is not None

        # 写入一个 11 MiB 合法 CSV（超过旧 10 MiB 硬编码上限，但 <= 12 MiB 配置上限）
        big_csv_bytes = b"col1,col2\n" + (b"a,b\n" * (2_883_584))  # ~11.0 MiB
        (ws_dir / "output" / "big.csv").write_bytes(big_csv_bytes)
        await handle.instance.write_file("output/big.csv", big_csv_bytes)

        # 写入一个 13 MiB CSV（超过 12 MiB 上限，应进入 skipped_out）
        huge_csv_bytes = b"col1,col2\n" + (b"a,b\n" * (3_407_872))  # ~13.0 MiB
        (ws_dir / "output" / "huge.csv").write_bytes(huge_csv_bytes)
        await handle.instance.write_file("output/huge.csv", huge_csv_bytes)

        ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=claimed, settings=settings)
        ws_backend._acquired = True
        ws_backend._cached_handle = handle
        cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)

        skipped: list[dict[str, object]] = []
        published = await publish_workspace_output_deliverables(
            sessions,
            claimed,
            claimed.lease_token or "",
            (cap,),
            settings=settings,
            skipped_out=skipped,
        )
        assert len(published) == 1
        assert published[0]["filename"] == "big.csv"
        assert published[0]["byte_size"] == len(big_csv_bytes)
        assert len(uploaded_paths) == 1
        assert uploaded_paths[0][1] == (ws_dir / "output" / "big.csv").resolve()
        assert (ws_dir / "output" / "big.csv").exists()
        assert len(skipped) == 1
        assert skipped[0]["filename"] == "huge.csv"
        assert "12 MiB" in str(skipped[0]["reason"])
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_workspace_run_command_clamps_timeout_and_preserves_partial_output(tmp_path: Path) -> None:
    """run_command 超时必须被夹紧至有效上限，并在超时时透传已捕获的部分 stdout/stderr 与上限秒数。"""
    recorded_timeouts: list[int] = []

    class _TimeoutInstance(InMemorySandboxFiles):
        sandbox_id = "sbx-to"

        async def exec_bash(self, command: str, *, cwd: str = "/workspace", timeout_seconds: int = 30, env=None) -> SandboxExecResult:
            del command, cwd, env
            recorded_timeouts.append(timeout_seconds)
            raise SandboxCommandTimeoutError("timeout", stdout="line-1\nline-2", stderr="warn-1")

    class _TimeoutManager:
        def __init__(self) -> None:
            self.backend = type("B", (), {"backend_name": "opensandbox"})()
            self._inst = _TimeoutInstance()

        def has_active_run(self, run_id: str) -> bool:
            del run_id
            return True

        def run_skill_revision(self, run_id: str) -> int:
            del run_id
            return 0

        async def acquire_for_run(self, *args, **kwargs):
            del args, kwargs
            return type("H", (), {"instance": self._inst})()

    run = type(
        "R",
        (),
        {
            "id": "r-1",
            "owner_id": 1,
            "session_id": "s-1",
            "space_id": None,
            "parent_run_id": None,
            "tenant_id": 1,
            "tool_timeout_seconds": 60,
        },
    )()
    settings = AppSettings(code_sandbox=CodeSandboxSettings(timeout_seconds=300))
    ws_backend = SandboxWorkspaceBackend(
        manager=_TimeoutManager(),  # type: ignore[arg-type]
        sessions=None,  # type: ignore[arg-type]
        run=run,  # type: ignore[arg-type]
        settings=settings,
    )
    with pytest.raises(WorkspaceTimeoutError) as exc_info:
        await ws_backend.run("sleep 999", shell=True, timeout=600)
    assert recorded_timeouts == [60]
    assert exc_info.value.stdout == "line-1\nline-2"
    assert exc_info.value.stderr == "warn-1"
    assert "60s" in str(exc_info.value)
    assert "start_command" in str(exc_info.value)

    err_payload = json.loads(tool_error_content(TimeoutError("boom"), RunCallFailure.TIMEOUT, timeout_seconds=60))
    assert err_payload["error"] == "tool_timeout"
    assert "60 秒" in err_payload["message"]
    assert "start_command" in err_payload["message"]


@pytest.mark.anyio
async def test_code_execution_source_exposes_native_shell_background_tools() -> None:
    """CodeExecutionToolSource 应暴露 run_command / start_command / check_command / stop_command 四件套。"""
    source = CodeExecutionToolSource()
    catalog_names = {entry.model_name for entry in source.catalog_entries}
    assert {"execute_python", "run_command", "start_command", "check_command", "stop_command"} <= catalog_names

    run = type(
        "R",
        (),
        {
            "id": "r-shell",
            "model_id": 1,
            "tool_timeout_seconds": 180,
            "agent_builtin_capabilities": [BuiltinCapability.CODE_EXECUTION.value],
            "workspace_mode": "shared",
        },
    )()
    from app.models.provider import ModelCatalog

    ctx = ToolSourceContext(
        sessions=None,  # type: ignore[arg-type]
        settings=AppSettings(code_sandbox=CodeSandboxSettings(enabled=True, timeout_seconds=300)),
        model=ModelCatalog(provider_id=1, external_id="m", display_name="M", verified_capabilities=["tools"]),
        sandbox_manager=None,
    )
    caps = await source.capabilities(None, run, context=ctx)  # type: ignore[arg-type]
    assert len(caps) == 1
    assert tuple(caps[0].tools) == ("run_command", "start_command", "check_command", "stop_command")

    specs = await source.specs(None, run, context=ctx)  # type: ignore[arg-type]
    spec_names = {s.name for s in specs}
    assert spec_names == {"execute_python", "run_command", "start_command", "check_command", "stop_command"}


def test_load_capability_unknown_id_classifies_as_invalid_arguments() -> None:
    """load_capability ID 不存在等参数纠偏类 ModelRetry 应归类为 invalid_arguments 而非 execution_error。"""
    exc = ModelRetry("No capability found with id 'equipment-supervision'. Available capability ids: 'equipment-fault-work-supervision'.")
    assert tool_exception_failure(exc) == RunCallFailure.INVALID_ARGUMENTS
    assert tool_exception_failure(ModelRetry("Load the skill 'foo' with `load_capability` before reading its files.")) == RunCallFailure.INVALID_ARGUMENTS
    assert tool_exception_failure(ModelRetry("some generic execution error")) == RunCallFailure.EXECUTION_ERROR
