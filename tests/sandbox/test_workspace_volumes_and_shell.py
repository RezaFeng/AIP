# -*- coding: utf-8 -*-
"""验证持久化 /workspace 卷、流式大交付物发布、超时契约、输入水合与工作区文件原语。"""

from dataclasses import replace
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import time

from PIL import Image
import pytest
from pydantic_ai import ModelRetry
from pydantic_ai.workspaces import WorkspaceTimeoutError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentMessageAttachment, AgentRunMessage
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.artifacts.blob import write_bytes_blob
from app.services.artifacts.codecs import generated_max_bytes
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.compute import (
    ComputeBackend,
    ComputeInstance,
    ComputeInstanceStatus,
    SandboxExecResult,
)
from app.services.sandbox.mounts import (
    SandboxCommandTimeoutError,
    SandboxExecutionError,
    resolve_mount_plan,
    scope_workspace_subpath,
)
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend, _OpenSandboxRemoteWorkspaceStorage
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    hibernate_expired_sandboxes,
    prune_local_tool_directories,
)
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.builtin.workspace import (
    delete_workspace_file_tool,
    move_workspace_file_tool,
    publish_workspace_output_deliverables,
)
from app.services.tools.invocation import tool_error_content
from app.services.tools.bindings import ToolContext
from tests.support.artifacts import StaticCodeSandbox
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns, invoke_tool
from tests.support.sandbox import InMemorySandboxFiles
from tests.support.v2 import TestUserSpec, create_test_sqlite_engine, seed_model, v2_test_env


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

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_create)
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
    cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        workspace_volume="y-point-workspaces",
        workspace_dir=str(ws_root),
    )
    plan = resolve_mount_plan(tenant_id=1, scope_key=scope_key, workspace_mode="shared", settings=cs, backend_capabilities=backend.capabilities)
    inst = await backend.provision(plan, ttl_seconds=600)
    storage = backend.open_workspace_storage(inst)
    expected_sub = scope_workspace_subpath(scope_key)
    assert storage.workspace_dir == ws_root / expected_sub
    assert (ws_root / expected_sub / "output").is_dir()

    volumes = captured_create.get("volumes")
    assert isinstance(volumes, list) and len(volumes) == 1
    ws_vol = volumes[0]
    assert ws_vol.mount_path == "/workspace"
    assert ws_vol.read_only is False
    assert ws_vol.sub_path == expected_sub
    assert ws_vol.pvc is not None and ws_vol.pvc.claim_name == "y-point-workspaces"
    # 主镜像已预固化 /workspace、/input、/skills，挂载持久卷时完全跳过冗余 create_directories HTTP 往返
    assert created_dirs == []


class _PersistentVolumeFakeStorage(InMemorySandboxFiles):
    def __init__(self, workspace_dir: Path) -> None:
        super().__init__(workspace_dir=workspace_dir)
        self.export_tar_calls = 0
        self.import_tar_calls = 0

    async def export_snapshot_tar(self) -> bytes:
        self.export_tar_calls += 1
        return b"tar"

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        self.export_tar_calls += 1
        dest.write_bytes(b"tar")
        return 3

    async def import_snapshot_tar(self, archive: bytes) -> None:
        del archive
        self.import_tar_calls += 1


class _PersistentVolumeFakeInstance:
    def __init__(self, instance_id: str, workspace_dir: Path, registry: dict[str, "_PersistentVolumeFakeInstance"]) -> None:
        self.instance_id = instance_id
        self.workspace_dir = workspace_dir
        self._registry = registry
        self.destroyed = False

    async def execute(self, request) -> SandboxExecResult:
        del request
        return SandboxExecResult(0, "", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(self.instance_id, "opensandbox", "stopped" if self.destroyed else "running")

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.instance_id, None)


class _PersistentVolumeFakeBackend:
    backend_name = "opensandbox"
    supports_native_skill_mounts = True
    supports_persistent_workspace_volumes = True
    supports_background_commands = True

    def __init__(self, ws_root: Path) -> None:
        self.ws_root = ws_root
        self.instances: dict[str, _PersistentVolumeFakeInstance] = {}
        self.storages: dict[str, _PersistentVolumeFakeStorage] = {}
        self.created: list[tuple[_PersistentVolumeFakeInstance, _PersistentVolumeFakeStorage]] = []

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        return self.ws_root / scope_workspace_subpath(scope_key)

    @property
    def capabilities(self):
        from app.services.sandbox.mounts import BackendCapabilities

        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=bool(getattr(self, "supports_native_skill_mounts", False)),
            supports_persistent_workspace_volumes=True,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    async def provision(self, mount_plan, identity=None, *, ttl_seconds: int = 1800) -> _PersistentVolumeFakeInstance:
        del identity, ttl_seconds
        ws_dir = self.resolve_workspace_host_dir(mount_plan.scope_key)
        (ws_dir / "output").mkdir(parents=True, exist_ok=True)
        sid = f"sbx-pvol-{len(self.created) + 1}"
        inst = _PersistentVolumeFakeInstance(sid, ws_dir, self.instances)
        storage = _PersistentVolumeFakeStorage(ws_dir)
        self.instances[sid] = inst
        self.storages[sid] = storage
        self.created.append((inst, storage))
        return inst

    async def connect(self, instance_id: str) -> _PersistentVolumeFakeInstance | None:
        inst = self.instances.get(instance_id)
        return None if (inst is None or inst.destroyed) else inst

    def open_workspace_storage(self, instance: _PersistentVolumeFakeInstance, *, scope_key=None, lock_registry=None) -> _PersistentVolumeFakeStorage:
        del scope_key, lock_registry
        return self.storages[instance.instance_id]

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


@pytest.mark.anyio
async def test_persistent_workspace_hibernate_zero_tar_and_orphan_gc(tmp_path: Path) -> None:
    """持久化工作区卷模式下休眠零 tar 导出；GC 保护 ACTIVE/HIBERNATED 会话目录，清理孤儿 ws-* 目录。"""
    engine = create_test_sqlite_engine(tmp_path / "pws_gc.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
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
        assert handle.storage.workspace_dir is not None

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
        assert backend.created[0][0].destroyed is True
        assert backend.created[0][1].export_tar_calls == 0

        # 创建超时孤儿工作区目录，验证 GC 保护 HIBERNATED 目录并清理孤儿目录
        orphan_dir = ws_root / ("ws-" + "f" * 32)
        orphan_dir.mkdir(parents=True, exist_ok=True)
        old_ts = time.time() - 3600
        os.utime(orphan_dir, (old_ts, old_ts))
        os.utime(handle.storage.workspace_dir, (old_ts, old_ts))

        gc = await prune_local_tool_directories(sessions, settings=settings.code_sandbox)
        assert gc["directories"] == 1
        assert handle.storage.workspace_dir.exists()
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
    engine = create_test_sqlite_engine(tmp_path / "deliver.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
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
        ws_dir = handle.storage.workspace_dir
        assert ws_dir is not None

        # 写入一个 11 MiB 合法 CSV（超过旧 10 MiB 硬编码上限，但 <= 12 MiB 配置上限）
        big_csv_bytes = b"col1,col2\n" + (b"a,b\n" * (2_883_584))  # ~11.0 MiB
        (ws_dir / "output" / "big.csv").write_bytes(big_csv_bytes)
        await handle.storage.write_bytes("output/big.csv", big_csv_bytes)

        # 写入一个 13 MiB CSV（超过 12 MiB 上限，应进入 skipped_out）
        huge_csv_bytes = b"col1,col2\n" + (b"a,b\n" * (3_407_872))  # ~13.0 MiB
        (ws_dir / "output" / "huge.csv").write_bytes(huge_csv_bytes)
        await handle.storage.write_bytes("output/huge.csv", huge_csv_bytes)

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

    class _TimeoutInstance:
        instance_id = "sbx-to"

        async def execute(self, request) -> SandboxExecResult:
            recorded_timeouts.append(request.timeout_seconds)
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
            return type("H", (), {"compute": self._inst, "storage": InMemorySandboxFiles()})()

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
async def test_code_execution_workspace_changed_files_and_input_hydration(tmp_path: Path) -> None:
    """验证 execute_python 挂载只读 /input 附件、上报 workspace_changed_files，并在附件删除后清理 /input。"""
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(parents=True, exist_ok=True)
    engine = create_test_sqlite_engine(tmp_path / "workspace_hydration.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="ws-s-1", owner_id=1, agent_id=1, thread_id="ws-t-1", title="workspace demo"))
        run = await create_run(
            db,
            1,
            input_text="build docx",
            agent_id=1,
            session_id="ws-s-1",
            thread_id="ws-t-1",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        claimed = await claim_run(db, run.id)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_dir)),
    )
    try:
        buf = io.BytesIO()
        Image.new("RGB", (4, 4), color=(30, 80, 140)).save(buf, format="PNG")
        chart_png = buf.getvalue()

        upload_key = "a" * 32
        upload_bytes = b"col1,col2\n1,2\n"
        await write_bytes_blob(upload_key, upload_bytes, settings=settings.artifact)

        async with sessions.begin() as db:
            upload_art = Artifact(
                id="u-upload-1",
                owner_id=1,
                run_id=None,
                source=ArtifactOrigin.UPLOAD,
                state="ready",
                filename="source.csv",
                media_type="text/csv",
                byte_size=len(upload_bytes),
                sha256=hashlib.sha256(upload_bytes).hexdigest(),
                storage_key=upload_key,
                status=1,
                is_deleted=0,
            )
            db.add(upload_art)
            msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == claimed.id))
            db.add(
                AgentMessageAttachment(
                    message_id=msg_id,
                    artifact_id=upload_art.id,
                    position=0,
                    filename=upload_art.filename,
                    media_type=upload_art.media_type,
                    byte_size=upload_art.byte_size,
                    included_in_context=True,
                )
            )

        class FakeProvider(StaticCodeSandbox):
            async def provision(self, mount_plan, identity=None, *, ttl_seconds: int = 1800):
                inst = await super().provision(mount_plan, identity, ttl_seconds=ttl_seconds)
                storage = self.open_workspace_storage(inst)
                orig_exec = inst.execute

                async def _exec(request):
                    if "make_chart" in request.source:
                        await storage.write_bytes("output/chart.png", chart_png)
                    return await orig_exec(request)

                inst.execute = _exec  # type: ignore[method-assign]
                return inst

        provider = FakeProvider([SandboxExecResult(0, "generated chart", "", False, False, 25)])
        manager = provider.manager(settings=settings)
        ctx = ToolContext(
            sessions=sessions,
            run_id=claimed.id,
            owner_id=1,
            lease_token=claimed.lease_token or "",
            settings=settings,
            sandbox_manager=manager,
        )
        provider_ctx = replace(ctx, sandbox_manager=manager)
        tool_fn = code_execution_tool(provider_ctx)

        res = json.loads(await invoke_tool(tool_fn, provider_ctx, {"code": "make_chart()"}))
        assert res["exit_code"] == 0
        assert "output/chart.png" in res["workspace_changed_files"]
        assert [m["filename"] for m in res["mounted_inputs"]] == ["source.csv"]

        storage = next(iter(provider._storages.values()))
        assert [e.path for e in await storage.list_entries("input")] == ["source.csv"]

        async with sessions.begin() as db:
            art = await db.get(Artifact, "u-upload-1")
            assert art is not None
            art.state = "deleted"
        res2 = json.loads(await invoke_tool(tool_fn, provider_ctx, {"code": "pass"}))
        assert res2["exit_code"] == 0
        assert res2["mounted_inputs"] == []
        assert await storage.list_entries("input") == []
        await manager.aclose()
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_bwrap_sandbox_primitives_input_read_delete_move(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    cs = CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "bwrap-prim"))
    backend = LocalBwrapBackend(cs)
    assert isinstance(backend, ComputeBackend)
    inst = await backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key="u1:session:prim", workspace_mode="shared", settings=cs, backend_capabilities=backend.capabilities),
        ttl_seconds=120,
    )
    assert isinstance(inst, ComputeInstance)
    storage = backend.open_workspace_storage(inst)
    try:
        await storage.write_input_file("brief.txt", "第一行\n关键指标: 42\n".encode("utf-8"))
        assert await storage.read_bytes("brief.txt", root="input") == "第一行\n关键指标: 42\n".encode("utf-8")

        with pytest.raises(FileNotFoundError):
            await storage.read_bytes("missing.txt", root="input")
        for bad_input in ("../secret", "sub/a.txt", ".hidden", ""):
            with pytest.raises(ValueError):
                await storage.read_bytes(bad_input, root="input")

        await storage.write_bytes("drafts/a.txt", b"hello-world")
        await storage.write_bytes("drafts/sub/keep.txt", b"stay")
        with pytest.raises(FileNotFoundError):
            await storage.delete_file("drafts/missing.txt")
        with pytest.raises(ValueError):
            await storage.delete_file("../escape.txt")

        await storage.delete_file("drafts/a.txt")
        with pytest.raises(FileNotFoundError):
            await storage.read_bytes("drafts/a.txt")

        await storage.write_bytes("src/report.md", b"report-body")
        moved_size = await storage.move_file("src/report.md", "archive/2026/final.md")
        assert moved_size == len(b"report-body")
        assert await storage.read_bytes("archive/2026/final.md") == b"report-body"

        await storage.write_bytes("src/v2.md", b"new-version-body")
        with pytest.raises(ValueError):
            await storage.move_file("src/v2.md", "archive/2026/final.md", overwrite=False)
        overwritten_size = await storage.move_file("src/v2.md", "archive/2026/final.md", overwrite=True)
        assert overwritten_size == len(b"new-version-body")
        assert await storage.read_bytes("archive/2026/final.md") == b"new-version-body"
    finally:
        await inst.destroy()
        await backend.aclose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_delete_and_move_workspace_file_tools(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    sbx_dir = tmp_path / "sandbox"
    sbx_dir.mkdir(parents=True, exist_ok=True)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
    )
    async with v2_test_env(
        tmp_path,
        db_name="ws-del-move.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.ADMIN),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-ws", owner_id=1, agent_id=1, thread_id="t-ws", title="ws"))
            run = await create_run(
                db,
                1,
                input_text="workspace tools",
                agent_id=1,
                session_id="s-ws",
                thread_id="t-ws",
                model_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
                agent_builtin_capabilities=(BuiltinCapability.CODE_EXECUTION.value,),
            )
            claimed = await claim_run(db, run.id)

        backend = LocalBwrapBackend(settings.code_sandbox)
        manager = SandboxSessionManager(backend=backend, settings=settings)
        ctx = ToolContext(env.sessions, claimed.id, 1, claimed.lease_token or "", settings=settings, sandbox_manager=manager)
        try:
            handle = await manager.acquire_for_run(env.sessions, claimed, settings)
            await handle.storage.write_bytes("drafts/temp.md", b"temp content\n")
            await handle.storage.write_bytes("drafts/keep.md", b"keep content\n")

            deleter = delete_workspace_file_tool(ctx)
            mover = move_workspace_file_tool(ctx)

            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(deleter, ctx, {"path": "/input/a.txt"})
            with pytest.raises(ModelRetry, match="/skills"):
                await invoke_tool(deleter, ctx, {"path": "/skills/demo/SKILL.md"})

            del_res = json.loads(await invoke_tool(deleter, ctx, {"path": "drafts/temp.md"}))
            assert del_res == {"deleted": True, "path": "drafts/temp.md", "workspace_path": "/workspace/drafts/temp.md"}
            with pytest.raises(ModelRetry):
                await invoke_tool(deleter, ctx, {"path": "drafts/temp.md"})

            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(mover, ctx, {"source_path": "/input/a.txt", "destination_path": "out/a.txt"})

            move_res = json.loads(
                await invoke_tool(mover, ctx, {"source_path": "drafts/keep.md", "destination_path": "final/nested/doc.md"})
            )
            assert move_res["moved"] is True and move_res["destination_workspace_path"] == "/workspace/final/nested/doc.md"

            await handle.storage.write_bytes("drafts/v2.md", b"v2 content\n")
            with pytest.raises(ModelRetry):
                await invoke_tool(
                    mover,
                    ctx,
                    {"source_path": "drafts/v2.md", "destination_path": "final/nested/doc.md", "overwrite": False},
                )
            overwrite_res = json.loads(
                await invoke_tool(
                    mover,
                    ctx,
                    {"source_path": "drafts/v2.md", "destination_path": "final/nested/doc.md", "overwrite": True},
                )
            )
            assert overwrite_res["moved"] is True and overwrite_res["byte_size"] == len(b"v2 content\n")
        finally:
            await manager.aclose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_native_filesystem_shell_and_output_auto_publish_end_to_end(tmp_path: Path) -> None:
    """真实 Harness 运行：原生 FileSystem + Shell(run_command) + /workspace/output 自动发布 READY 交付物。"""
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    sbx_dir = tmp_path / "sandbox"
    sbx_dir.mkdir(parents=True, exist_ok=True)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
    )
    backend = LocalBwrapBackend(settings.code_sandbox)
    manager = SandboxSessionManager(backend=backend, settings=settings)

    async with v2_test_env(
        tmp_path,
        db_name="native-fs-e2e.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.ADMIN),),
        login_users=False,
    ) as env:
        try:
            async with env.sessions.begin() as db:
                seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
                db.add(AgentConfig(id=1, owner_id=1, name="writer", default_model_id=1, enabled=True))
                db.add(AgentSession(id="s-native", owner_id=1, agent_id=1, thread_id="t-native", title="native"))
                run = await create_run(
                    db,
                    1,
                    input_text="生成报告并写入 /workspace/output/sla_summary.md",
                    agent_id=1,
                    session_id="s-native",
                    thread_id="t-native",
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="输出简洁结论。",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=1024,
                    agent_builtin_capabilities=(BuiltinCapability.CODE_EXECUTION.value,),
                )
                run_id = run.id

            scripted = ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [{"id": "tc-1", "name": "write_file", "args": {"path": "/workspace/output/sla_summary.md", "content": "# 摘要\n目标：TBD\n"}}]
                    ),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-2",
                                "name": "edit_file",
                                "args": {"path": "/workspace/output/sla_summary.md", "old_text": "目标：TBD", "new_text": "目标：SLA=99.95%"},
                            }
                        ]
                    ),
                    ai_tool_calls([{"id": "tc-3", "name": "read_file", "args": {"path": "/workspace/output/sla_summary.md"}}]),
                    ai_tool_calls([{"id": "tc-4", "name": "grep", "args": {"pattern": "SLA=", "path": "/workspace/output"}}]),
                    ai_tool_calls([{"id": "tc-5", "name": "run_command", "args": {"command": "cat /workspace/output/sla_summary.md"}}]),
                    ai_text("已写入并核验 /workspace/output/sla_summary.md。"),
                ]
            )

            resolver = make_worker_tool_resolver(env.sessions, settings=settings, sandbox_manager=manager)
            finished = await execute_text_run(
                env.sessions,
                run_id,
                scripted,
                resolve_tools=resolver,
                settings=settings,
            )
            assert finished.state == RunState.COMPLETED, finished.failure_code

            all_returns = extract_tool_returns(scripted.seen_messages[-1])
            by_name = {part.tool_name: str(part.content) for part in all_returns}
            assert "SLA=99.95%" in by_name["read_file"]
            assert "SLA=99.95%" in by_name["grep"]
            assert "SLA=99.95%" in by_name["run_command"]

            async with env.sessions() as db:
                published = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run_id,
                                Artifact.source == ArtifactOrigin.GENERATED,
                                Artifact.state == ArtifactState.READY,
                                Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                            )
                        )
                    ).all()
                )
                assert len(published) == 1
                assert published[0].filename == "sla_summary.md"
                assert published[0].source_path == "output/sla_summary.md"
        finally:
            await manager.aclose()


@pytest.mark.anyio
async def test_open_readable_file_falls_back_to_sandbox_stream_on_permission_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """本地工作区文件可读性探测遇 PermissionError 时，无缝回退到 copy_file_to_local 流式取数并确定性清理临时文件。"""
    ws_dir = tmp_path / "ws-perm"
    (ws_dir / "output").mkdir(parents=True, exist_ok=True)
    target_local = (ws_dir / "output" / "report.bin").resolve()
    payload = b"header\n" + b"0123456789abcdef" * 4096
    target_local.write_bytes(payload)

    copy_calls: list[tuple[str, Path, int | None]] = []

    class _StreamFallbackStorage(InMemorySandboxFiles):
        def __init__(self) -> None:
            super().__init__(workspace_dir=ws_dir)

        async def copy_file_to_local(
            self,
            rel_path: str,
            dest: Path,
            *,
            root: str = "workspace",
            max_bytes: int | None = None,
            chunk_size: int = 65536,
        ) -> int:
            del root, chunk_size
            copy_calls.append((rel_path, dest, max_bytes))
            if max_bytes is not None and len(payload) > max_bytes:
                raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{rel_path}")
            dest.write_bytes(payload)
            return len(payload)

    storage = _StreamFallbackStorage()

    class _FakeManager:
        def __init__(self) -> None:
            self.backend = type("B", (), {"backend_name": "opensandbox", "resolve_workspace_host_dir": lambda _self, _k: ws_dir})()

        def has_active_run(self, run_id: str) -> bool:
            del run_id
            return True

        def run_skill_revision(self, run_id: str) -> int:
            del run_id
            return 0

        async def acquire_for_run(self, *args: object, **kwargs: object) -> object:
            del args, kwargs
            return type("H", (), {"compute": type("C", (), {"instance_id": "sbx-stream-fb"})(), "storage": storage})()

    run = type(
        "R",
        (),
        {
            "id": "r-perm-1",
            "owner_id": 1,
            "session_id": "s-perm-1",
            "space_id": None,
            "parent_run_id": None,
            "tenant_id": 1,
        },
    )()
    ws_backend = SandboxWorkspaceBackend(
        manager=_FakeManager(),  # type: ignore[arg-type]
        sessions=None,  # type: ignore[arg-type]
        run=run,  # type: ignore[arg-type]
        settings=AppSettings(),
    )
    cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)

    real_os_open = os.open

    def _deny_target_open(path: object, flags: int, *args: object, **kwargs: object) -> int:
        if path == "report.bin" or (isinstance(path, (str, Path)) and Path(path).name == "report.bin"):
            raise PermissionError(13, "Permission denied", str(path))
        return real_os_open(path, flags, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr("app.services.sandbox.storage.os.open", _deny_target_open)

    yielded_path: Path | None = None
    async with cap.open_readable_file("/workspace/output/report.bin", max_bytes=len(payload) + 1024) as readable:
        yielded_path = readable
        assert readable != target_local
        assert readable.is_file()
        assert readable.read_bytes() == payload

    assert yielded_path is not None
    assert not yielded_path.exists()
    assert len(copy_calls) == 1
    assert copy_calls[0][0] == "output/report.bin"
    assert copy_calls[0][1] == yielded_path
    assert copy_calls[0][2] == len(payload) + 1024


@pytest.mark.anyio
async def test_opensandbox_copy_file_to_local_streams_chunks_and_enforces_max_bytes(tmp_path: Path) -> None:
    """OpenSandboxInstance.copy_file_to_local 支持分块流式写入、max_bytes 事前/流中校验，并在正常与异常路径均清理暂存文件。"""
    from opensandbox.exceptions import SandboxException

    stream_calls: list[tuple[str, int]] = []
    deleted_paths: list[str] = []
    helper_calls: list[tuple[str, tuple[str, ...]]] = []

    chunks_to_yield: list[bytes] = [b"chunk-1-", b"chunk-2-", b"chunk-3"]
    stream_error: Exception | None = None
    reported_byte_size = sum(len(c) for c in chunks_to_yield)

    class _FakeFiles:
        async def read_bytes_stream(self, path: str, *, chunk_size: int = 65536):
            stream_calls.append((path, chunk_size))

            async def _gen():
                for chunk in chunks_to_yield:
                    yield chunk
                if stream_error is not None:
                    raise stream_error

            return _gen()

        async def delete_files(self, paths: list[str]) -> None:
            deleted_paths.extend(paths)

    fake_sandbox = type("FakeSandbox", (), {"id": "sbx-stream-unit", "files": _FakeFiles()})()
    inst = _OpenSandboxRemoteWorkspaceStorage(fake_sandbox)  # type: ignore[arg-type]

    async def _fake_run_fs_helper(
        subcmd: str,
        *args: str,
        envs: dict[str, str] | None = None,
        action_label: str,
        timeout_seconds: int = 30,
    ) -> dict[str, object]:
        del envs, action_label, timeout_seconds
        helper_calls.append((subcmd, args))
        return {"ok": True, "byte_size": reported_byte_size}

    inst._run_fs_helper = _fake_run_fs_helper  # type: ignore[method-assign]

    # 1. 正常分块流式写入并清理 /tmp/.yp-read-*
    dest_ok = tmp_path / "ok.bin"
    written = await inst.copy_file_to_local("output/ok.bin", dest_ok, max_bytes=1024, chunk_size=8)
    assert written == reported_byte_size
    assert dest_ok.read_bytes() == b"chunk-1-chunk-2-chunk-3"
    assert len(helper_calls) == 1
    assert helper_calls[0][0] == "copy_read"
    stage_path_1 = helper_calls[0][1][2]
    assert stage_path_1.startswith("/tmp/.yp-read-")
    assert stream_calls == [(stage_path_1, 8)]
    assert deleted_paths == [stage_path_1]

    # 2. 元信息 byte_size 超过 max_bytes：提前报错，不触发流式传输，仍清理暂存文件
    stream_calls.clear()
    deleted_paths.clear()
    helper_calls.clear()
    dest_over_meta = tmp_path / "over_meta.bin"
    with pytest.raises(ValueError, match="超过大小上限"):
        await inst.copy_file_to_local("output/big.bin", dest_over_meta, max_bytes=10)
    assert stream_calls == []
    assert len(helper_calls) == 1
    stage_path_2 = helper_calls[0][1][2]
    assert deleted_paths == [stage_path_2]

    # 3. 流式过程中实际累计字节超过 max_bytes：立即中断并清理暂存文件
    stream_calls.clear()
    deleted_paths.clear()
    helper_calls.clear()
    reported_byte_size = 5  # 模拟元信息偏小但流式块超限
    dest_over_stream = tmp_path / "over_stream.bin"
    with pytest.raises(ValueError, match="超过大小上限"):
        await inst.copy_file_to_local("output/trick.bin", dest_over_stream, max_bytes=12)
    assert len(stream_calls) == 1
    stage_path_3 = helper_calls[0][1][2]
    assert deleted_paths == [stage_path_3]

    # 4. 流式过程抛 SandboxException：转为 SandboxExecutionError 并清理暂存文件
    stream_calls.clear()
    deleted_paths.clear()
    helper_calls.clear()
    reported_byte_size = sum(len(c) for c in chunks_to_yield)
    stream_error = SandboxException("stream broken")
    dest_err = tmp_path / "err.bin"
    with pytest.raises(SandboxExecutionError, match="沙箱流式读取文件失败"):
        await inst.copy_file_to_local("output/err.bin", dest_err, max_bytes=1024)
    stage_path_4 = helper_calls[0][1][2]
    assert deleted_paths == [stage_path_4]
