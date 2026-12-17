# -*- coding: utf-8 -*-
"""验证独立 OpenSandbox 会话沙箱生命周期、休眠恢复、热池单飞与资源清理。"""

import asyncio
from datetime import timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import time

from opensandbox.exceptions import SandboxApiException
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker
import yaml

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, read_blob
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from app.services.sandbox.contract import (
    SandboxExecResult,
    SandboxResourceSpec,
    build_safe_tar_gz,
    extract_safe_tar_gz,
)
from app.services.sandbox.opensandbox import OpenSandboxBackend
from app.services.sandbox.sessions import (
    SandboxExecutionError,
    SandboxSessionManager,
    destroy_scope_sandbox,
    hibernate_expired_sandboxes,
    prune_local_tool_directories,
)
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.builtin.workspace import (
    delete_workspace_file_tool,
    publish_workspace_output_deliverables,
)
from app.services.tools.registry import ToolContext
from tests.support.models import invoke_tool
from tests.support.paths import REPO_ROOT
from tests.support.sandbox import InMemorySandboxFiles
from tests.support.v2 import create_test_sqlite_engine


class _InMemorySandboxInstance(InMemorySandboxFiles):
    def __init__(self, sandbox_id: str, provider_registry: dict[str, "_InMemorySandboxInstance"]) -> None:
        super().__init__()
        self.sandbox_id = sandbox_id
        self.py_ns: dict[str, object] = {}
        self.destroyed = False
        self.renewed_count = 0
        self._registry = provider_registry

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult:
        del timeout_seconds
        stdout_lines: list[str] = []

        def fake_print(*args: object) -> None:
            stdout_lines.append(" ".join(str(a) for a in args))

        def write_ws(rel: str, text: str) -> None:
            self.files[rel] = text.encode("utf-8")

        def read_ws(rel: str) -> str:
            return self.files[rel].decode("utf-8")

        self.py_ns["print"] = fake_print
        self.py_ns["write_ws"] = write_ws
        self.py_ns["read_ws"] = read_ws
        exec(compile(code, "<test-python>", "exec"), self.py_ns, self.py_ns)
        return SandboxExecResult(
            exit_code=0,
            stdout="\n".join(stdout_lines),
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=5,
        )

    async def exec_bash(
        self,
        command: str,
        *,
        cwd: str = "/workspace",
        timeout_seconds: int,
        env: dict[str, str] | None = None,
    ) -> SandboxExecResult:
        del cwd, timeout_seconds, env
        if command.startswith("WRITE_WS:"):
            _, rel, text = command.split(":", 2)
            self.files[rel] = text.encode("utf-8")
            stdout = f"wrote {rel}"
        elif command.startswith("CAT:"):
            rel = command.split(":", 1)[1].strip()
            stdout = self.files[rel].decode("utf-8")
        else:
            stdout = f"ran:{command}"
        return SandboxExecResult(
            exit_code=0,
            stdout=stdout,
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=4,
        )

    async def delete_file(self, rel_path: str) -> None:
        if rel_path not in self.files:
            raise FileNotFoundError(rel_path)
        del self.files[rel_path]

    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int:
        if src_rel_path not in self.files:
            raise FileNotFoundError(src_rel_path)
        if dst_rel_path in self.files and not overwrite:
            raise ValueError(f"目标文件已存在：{dst_rel_path}")
        self.files[dst_rel_path] = self.files.pop(src_rel_path)
        return len(self.files[dst_rel_path])

    async def export_workspace_tar(self) -> bytes:
        return build_safe_tar_gz(dict(self.files))

    async def import_workspace_tar(self, archive: bytes) -> None:
        self.files.update(extract_safe_tar_gz(archive))

    async def renew(self, ttl_seconds: int) -> None:
        del ttl_seconds
        self.renewed_count += 1

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.sandbox_id, None)


class _InMemorySandboxBackend:
    backend_name = "opensandbox"

    def __init__(self) -> None:
        self.instances: dict[str, _InMemorySandboxInstance] = {}
        self.created_ids: list[str] = []

    async def create_session_sandbox(
        self,
        *,
        scope_key: str,
        ttl_seconds: int,
        skill_mounts=(),
        resource_spec: SandboxResourceSpec | None = None,
    ) -> _InMemorySandboxInstance:
        del scope_key, ttl_seconds, skill_mounts, resource_spec
        sid = f"sbx-{len(self.created_ids) + 1}"
        inst = _InMemorySandboxInstance(sid, self.instances)
        self.instances[sid] = inst
        self.created_ids.append(sid)
        return inst

    async def connect_session_sandbox(self, sandbox_id: str) -> _InMemorySandboxInstance | None:
        inst = self.instances.get(sandbox_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


async def _setup_db(tmp_path: Path):
    sbx_dir = tmp_path / "sandbox"
    sbx_dir.mkdir(parents=True, exist_ok=True)
    engine = create_test_sqlite_engine(tmp_path / "opensandbox.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-conv", owner_id=1, agent_id=1, thread_id="t-conv", title="multi-turn"))
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            idle_ttl_seconds=600,
            storage_dir=str(sbx_dir),
        ),
    )
    return engine, sessions, settings


async def _new_claimed_run(sessions, session_id: str, prompt: str):
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            input_text=prompt,
            agent_id=1,
            session_id=session_id,
            thread_id="t-conv",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id)


@pytest.mark.anyio
async def test_conversation_sandbox_cross_turn_reuse_workspace_and_hibernation_restore(tmp_path: Path) -> None:
    """验证多轮复用到同一会话沙箱、原生 WorkspaceBackend + /workspace/output 自动发布与休眠快照恢复。"""
    engine, sessions, settings = await _setup_db(tmp_path)
    backend = _InMemorySandboxBackend()
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        run1 = await _new_claimed_run(sessions, "s-conv", "turn 1")
        ctx1 = ToolContext(sessions, run1.id, 1, run1.lease_token or "", settings=settings, sandbox_manager=manager)
        ws_backend1 = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run1, settings=settings)
        ws_cap1 = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend1), backend=ws_backend1)
        py_tool = code_execution_tool(ctx1)

        await ws_cap1.workspace.write_bytes("/workspace/drafts/outline.md", "# 大纲\n第一编\n".encode("utf-8"))
        py1 = json.loads(
            await invoke_tool(
                py_tool,
                ctx1,
                {"code": "shared_counter = 99\nwrite_ws('figs/a.txt', 'plot-data')\nprint('PY1_OK')"},
            )
        )
        assert py1["exit_code"] == 0 and "PY1_OK" in py1["stdout"]

        cmd_res = await ws_cap1.workspace.run("WRITE_WS:output/bash_deliverable.txt:from-bash", shell=True)
        assert cmd_res.exit_code == 0

        published1 = await publish_workspace_output_deliverables(
            sessions,
            run1,
            run1.lease_token or "",
            (ws_cap1,),
            settings=settings,
        )
        assert [p["filename"] for p in published1] == ["bash_deliverable.txt"]

        async with sessions.begin() as db:
            await complete_run(
                db,
                run1.id,
                run1.lease_token or "",
                checkpoint_id="ckpt-1",
                final_text="turn 1 done",
                artifact_settings=settings.artifact,
            )

        assert len(backend.created_ids) == 1
        assert not backend.instances["sbx-1"].destroyed

        run2 = await _new_claimed_run(sessions, "s-conv", "turn 2")
        ctx2 = ToolContext(sessions, run2.id, 1, run2.lease_token or "", settings=settings, sandbox_manager=manager)
        py_tool2 = code_execution_tool(ctx2)
        py2 = json.loads(
            await invoke_tool(
                py_tool2,
                ctx2,
                {"code": "print(shared_counter, read_ws('output/bash_deliverable.txt'))\nwrite_ws('notes/turn2.txt', 'turn2-ok')"},
            )
        )
        assert py2["exit_code"] == 0 and "99 from-bash" in py2["stdout"]
        assert "notes/turn2.txt" in py2["workspace_changed_files"]
        assert len(backend.created_ids) == 1

        async with sessions.begin() as db:
            await complete_run(
                db,
                run2.id,
                run2.lease_token or "",
                checkpoint_id="ckpt-2",
                final_text="turn 2 done",
                artifact_settings=settings.artifact,
            )
            lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-conv"))
            assert lease is not None
            lease.idle_expires_at = shanghai_now(naive=True) - timedelta(minutes=5)

        swept = await hibernate_expired_sandboxes(sessions, backend=backend, settings=settings)
        assert swept["hibernated"] == 1
        assert "sbx-1" not in backend.instances

        async with sessions() as db:
            lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-conv"))
            assert lease is not None
            assert lease.state == SandboxLeaseState.HIBERNATED
            assert lease.sandbox_id is None
            assert lease.snapshot_storage_key is not None
            snap_bytes = await read_blob(
                lease.snapshot_storage_key,
                max_bytes=10 * 1024 * 1024,
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=settings.artifact,
            )
            assert len(snap_bytes) > 0

        run3 = await _new_claimed_run(sessions, "s-conv", "turn 3 after hibernation")
        ws_backend3 = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run3, settings=settings)
        ws3 = wrap_run_workspace(ws_backend3)
        assert (await ws3.read_bytes("/workspace/drafts/outline.md")).decode("utf-8") == "# 大纲\n第一编\n"
        cat_res = await ws3.run("CAT:notes/turn2.txt", shell=True)
        assert cat_res.stdout == "turn2-ok"
        assert len(backend.created_ids) == 2

        async with sessions.begin() as db:
            await complete_run(
                db,
                run3.id,
                run3.lease_token or "",
                checkpoint_id="ckpt-3",
                final_text="turn 3 done",
                artifact_settings=settings.artifact,
            )

        await destroy_scope_sandbox(sessions, owner_id=1, session_id="s-conv", backend=backend, settings=settings)
        assert "sbx-2" not in backend.instances
        async with sessions() as db:
            lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-conv"))
            assert lease is not None and lease.state == SandboxLeaseState.DESTROYED
            generated = list(
                (
                    await db.scalars(
                        select(Artifact).where(
                            Artifact.owner_id == 1,
                            Artifact.source == ArtifactOrigin.GENERATED,
                            Artifact.state == ArtifactState.READY,
                            Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                        )
                    )
                ).all()
            )
            assert [a.filename for a in generated] == ["bash_deliverable.txt"]
    finally:
        await engine.dispose()


def test_compose_isolates_docker_sock_to_sandbox_and_declares_host_gateway() -> None:
    """docker/docker-compose.yml 不得向 api/worker 暴露 docker.sock，并声明 host-gateway 与独立 sandbox 服务。"""
    compose = yaml.safe_load((REPO_ROOT / "docker" / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services") or {}
    for svc_name in ("api", "worker"):
        svc = services.get(svc_name) or {}
        for vol in svc.get("volumes") or []:
            assert "docker.sock" not in json.dumps(vol), f"{svc_name} 不得挂载 docker.sock"
        env = svc.get("environment") or {}
        if isinstance(env, dict):
            assert "DOCKER_HOST" not in env, f"{svc_name} 不得暴露 DOCKER_HOST"
        extra_hosts = svc.get("extra_hosts") or []
        assert "host.docker.internal:host-gateway" in extra_hosts, f"{svc_name} 缺少 host-gateway"

    sbx_svc = services.get("sandbox")
    assert sbx_svc is not None and "sandbox" in (sbx_svc.get("profiles") or [])
    assert "healthcheck" in sbx_svc
    assert "host.docker.internal:host-gateway" in (sbx_svc.get("extra_hosts") or [])


@pytest.mark.anyio
async def test_prune_tool_resources_reaps_expired_dir_even_with_active_lease(tmp_path: Path) -> None:
    engine = create_test_sqlite_engine(tmp_path / "prune.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    sandbox_dir = tmp_path / "tool-sandbox"
    sandbox_dir.mkdir(parents=True, mode=0o700)
    settings = CodeSandboxSettings(storage_dir=str(sandbox_dir), resource_grace_seconds=1)

    bwrap_root = sandbox_dir / "bwrap-instances"
    expired_dir = bwrap_root / "bwrap-orphan-1"
    active_dir = bwrap_root / "bwrap-active-1"
    expired_dir.mkdir(parents=True, mode=0o755)
    active_dir.mkdir(parents=True, mode=0o755)
    old_ts = time.time() - 3600
    os.utime(expired_dir, (old_ts, old_ts))
    os.utime(active_dir, (old_ts, old_ts))
    async with sessions.begin() as db:
        db.add(
            SandboxLease(
                scope_key="u1:session:active-bwrap",
                owner_id=1,
                session_id="s-active",
                provider="bwrap",
                sandbox_id="bwrap-active-1",
                state=SandboxLeaseState.ACTIVE,
            )
        )
    try:
        result = await prune_local_tool_directories(sessions, settings=settings)
        assert result["directories"] >= 1
        assert not expired_dir.exists()
        assert active_dir.exists()
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_opensandbox_connect_distinguishes_missing_vs_transient_error(monkeypatch: pytest.MonkeyPatch) -> None:
    provider = OpenSandboxBackend(CodeSandboxSettings(service_url="http://127.0.0.1:18090"))

    async def _raise_404(*args, **kwargs):
        del args, kwargs
        raise SandboxApiException("not found", status_code=404)

    monkeypatch.setattr("app.services.sandbox.opensandbox.Sandbox.connect", _raise_404)
    assert await provider.connect_session_sandbox("sbx-gone") is None

    async def _raise_503(*args, **kwargs):
        del args, kwargs
        raise SandboxApiException("service unavailable", status_code=503)

    monkeypatch.setattr("app.services.sandbox.opensandbox.Sandbox.connect", _raise_503)
    with pytest.raises(SandboxExecutionError):
        await provider.connect_session_sandbox("sbx-blip")


@pytest.mark.anyio
async def test_sandbox_manager_caches_run_handle_and_throttles_renew(tmp_path: Path) -> None:
    engine, sessions, settings = await _setup_db(tmp_path)
    backend = _InMemorySandboxBackend()
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="cache test",
                agent_id=1,
                session_id="s-conv",
                thread_id="t-conv",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            claimed = await claim_run(db, run.id)

        h1 = await manager.acquire_for_run(sessions, claimed, settings)
        h2 = await manager.acquire_for_run(sessions, claimed, settings)
        assert h1 is h2
        assert len(backend.created_ids) == 1
        assert backend.instances[h1.instance.sandbox_id].renewed_count == 0

        await manager.close_run(claimed.id)
        h3 = await manager.acquire_for_run(sessions, claimed, settings)
        assert h3 is not h1
        assert h3.instance.sandbox_id == h1.instance.sandbox_id
        assert backend.instances[h1.instance.sandbox_id].renewed_count == 1
    finally:
        await manager.aclose()
        await engine.dispose()


def test_tool_context_require_sandbox_manager_ssot_and_fail_fast() -> None:
    dummy_sessions = object()
    injected_mgr = SandboxSessionManager(backend=_InMemorySandboxBackend())
    ctx_with_injected = ToolContext(
        sessions=dummy_sessions,  # type: ignore[arg-type]
        run_id="r-1",
        owner_id=1,
        lease_token="tok-1",
        sandbox_manager=injected_mgr,
    )
    assert ctx_with_injected.require_sandbox_manager() is injected_mgr
    assert ctx_with_injected.with_call_id("call-1").require_sandbox_manager() is injected_mgr

    ctx_missing = ToolContext(
        sessions=dummy_sessions,  # type: ignore[arg-type]
        run_id="r-2",
        owner_id=1,
        lease_token="tok-2",
        settings=AppSettings(code_sandbox=CodeSandboxSettings(backend="bwrap")),
    )
    with pytest.raises(RuntimeError):
        ctx_missing.require_sandbox_manager()
    with pytest.raises(RuntimeError):
        delete_workspace_file_tool(ctx_missing)


@pytest.mark.anyio
async def test_hibernate_cas_state_and_scope_lock_refcount_cleanup(tmp_path: Path) -> None:
    """休眠执行原子 ACTIVE->HIBERNATING->HIBERNATED 状态迁移，且进程内租约锁释放后自动清理无泄漏。"""
    engine, sessions, settings = await _setup_db(tmp_path)
    backend = _InMemorySandboxBackend()
    observed_states_during_export: list[str] = []
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="cas hibernate test",
                agent_id=1,
                session_id="s-conv",
                thread_id="t-conv",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            claimed = await claim_run(db, run.id)

        handle = await manager.acquire_for_run(sessions, claimed, settings)
        assert manager._scope_locks == {}
        await handle.instance.write_file("memo.txt", b"persist-me")

        orig_export = handle.instance.export_workspace_tar

        async def _spy_export() -> bytes:
            async with sessions() as db:
                row = await db.get(SandboxLease, handle.lease_id)
                assert row is not None
                observed_states_during_export.append(row.state.value if hasattr(row.state, "value") else str(row.state))
            return await orig_export()

        handle.instance.export_workspace_tar = _spy_export  # type: ignore[method-assign]

        async with sessions.begin() as db:
            db_run = await db.get(AgentRun, claimed.id)
            assert db_run is not None
            db_run.state = RunState.COMPLETED
            lease = await db.get(SandboxLease, handle.lease_id)
            assert lease is not None
            lease.idle_expires_at = shanghai_now(naive=True) - timedelta(minutes=5)

        result = await hibernate_expired_sandboxes(sessions, backend=backend, settings=settings)
        assert result["hibernated"] == 1
        assert observed_states_during_export == [SandboxLeaseState.HIBERNATING.value]

        async with sessions() as db:
            lease = await db.get(SandboxLease, handle.lease_id)
            assert lease is not None
            assert lease.state == SandboxLeaseState.HIBERNATED
            assert lease.snapshot_storage_key is not None
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_opensandbox_ensure_pool_is_single_flight_under_concurrency(monkeypatch: pytest.MonkeyPatch) -> None:
    """并发首次触发 _ensure_pool 时只创建并启动一份 SandboxPoolAsync，防止预热循环泄漏。"""
    created_pools: list[object] = []

    class _FakePool:
        def __init__(self, **kwargs) -> None:
            self.kwargs = kwargs
            self.started = 0
            self.shutdown_calls = 0
            created_pools.append(self)

        async def start(self) -> None:
            await asyncio.sleep(0.05)
            self.started += 1

        async def release_all_idle_parallel(self) -> None:
            return None

        async def shutdown(self, *, graceful: bool = False) -> None:
            del graceful
            self.shutdown_calls += 1

    monkeypatch.setattr("app.services.sandbox.opensandbox.SandboxPoolAsync", _FakePool)

    backend = OpenSandboxBackend(
        CodeSandboxSettings(service_url="http://127.0.0.1:18090", warm_pool_max_idle=1),
        redis_enabled=False,
    )
    try:
        pools = await asyncio.gather(
            *(backend._ensure_pool(image="y-point-code-sandbox:1", cpus=1.0, memory_mib=512) for _ in range(5))
        )
        assert len(created_pools) == 1
        assert all(p is created_pools[0] for p in pools)
        assert created_pools[0].started == 1  # type: ignore[attr-defined]
    finally:
        await backend.aclose()
    assert created_pools[0].shutdown_calls == 1  # type: ignore[attr-defined]


@pytest.mark.anyio
async def test_hibernate_recovers_stale_hibernating_and_protects_active_non_session_run(tmp_path: Path) -> None:
    """超时卡在 HIBERNATING 的租约自动自愈回收，且活跃无会话单次运行不被误休眠。"""
    engine, sessions, settings = await _setup_db(tmp_path)
    backend = _InMemorySandboxBackend()
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="ephemeral active run",
                agent_id=1,
                session_id=None,
                thread_id=None,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            claimed = await claim_run(db, run.id)

        handle = await manager.acquire_for_run(sessions, claimed, settings)
        stale_inst = await backend.create_session_sandbox(scope_key="u1:session:stale-hib", ttl_seconds=60)
        async with sessions.begin() as db:
            lease = await db.get(SandboxLease, handle.lease_id)
            assert lease is not None
            lease.idle_expires_at = shanghai_now(naive=True) - timedelta(minutes=10)

            stale_row = SandboxLease(
                scope_key="u1:session:stale-hib",
                owner_id=1,
                session_id="s-stale",
                provider="opensandbox",
                sandbox_id=stale_inst.sandbox_id,
                state=SandboxLeaseState.HIBERNATING,
                snapshot_storage_key="keep-old-snap",
                update_time=shanghai_now(naive=True) - timedelta(minutes=10),
            )
            db.add(stale_row)
            await db.flush()
            stale_id = stale_row.id

        result = await hibernate_expired_sandboxes(sessions, backend=backend, settings=settings)
        assert result["skipped_busy"] == 1
        assert result["recovered_hibernating"] == 1
        assert stale_inst.destroyed is True

        async with sessions() as db:
            active_lease = await db.get(SandboxLease, handle.lease_id)
            assert active_lease is not None and active_lease.state == SandboxLeaseState.ACTIVE
            recovered = await db.get(SandboxLease, stale_id)
            assert recovered is not None
            assert recovered.state == SandboxLeaseState.HIBERNATED
            assert recovered.sandbox_id is None
            assert recovered.snapshot_storage_key == "keep-old-snap"
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_hibernate_preserves_active_container_when_export_fails(tmp_path: Path) -> None:
    """休眠导出快照失败时不得销毁活跃容器，租约必须退回 ACTIVE 并延期重试。"""
    engine, sessions, settings = await _setup_db(tmp_path)
    backend = _InMemorySandboxBackend()
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="export fail test",
                agent_id=1,
                session_id="s-conv",
                thread_id="t-conv",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            claimed = await claim_run(db, run.id)

        handle = await manager.acquire_for_run(sessions, claimed, settings)

        async def _boom_export() -> bytes:
            raise RuntimeError("S3 unavailable")

        handle.instance.export_workspace_tar = _boom_export  # type: ignore[method-assign]

        async with sessions.begin() as db:
            db_run = await db.get(AgentRun, claimed.id)
            assert db_run is not None
            db_run.state = RunState.COMPLETED
            lease = await db.get(SandboxLease, handle.lease_id)
            assert lease is not None
            lease.idle_expires_at = shanghai_now(naive=True) - timedelta(minutes=5)

        result = await hibernate_expired_sandboxes(sessions, backend=backend, settings=settings)
        assert result["export_failed"] == 1
        assert result["hibernated"] == 0
        assert handle.instance.destroyed is False

        async with sessions() as db:
            lease = await db.get(SandboxLease, handle.lease_id)
            assert lease is not None
            assert lease.state == SandboxLeaseState.ACTIVE
            assert lease.sandbox_id == handle.instance.sandbox_id
            assert lease.idle_expires_at is not None and lease.idle_expires_at > shanghai_now(naive=True)
    finally:
        await manager.aclose()
        await engine.dispose()
