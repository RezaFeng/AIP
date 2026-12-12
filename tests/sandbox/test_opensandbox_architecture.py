# -*- coding: utf-8 -*-
"""验证独立 OpenSandbox 服务、会话沙箱休眠与 Redis 预热架构。"""

import asyncio
import json
import os
import pytest
import shutil
import time
import yaml
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, ScriptSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, storage_path
from app.models.auth import Admin
from app.models.base import CustomBaseModel, shanghai_now
from app.models.session import AgentSession
from app.models.tool import SandboxLease
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.sandbox.contract import SandboxExecResult, SandboxFileEntry, build_safe_tar_gz, extract_safe_tar_gz
from app.services.sandbox.grep_kernel import grep_bytes_map
from app.services.sandbox.resources import prune_local_tool_directories
from app.services.sandbox.sessions import SandboxSessionManager, destroy_scope_sandbox, hibernate_expired_sandboxes
from app.services.tools.builtin.code_execution import bash_execution_tool, code_execution_tool
from app.services.tools.builtin.session_files import publish_workspace_file_tool
from app.services.tools.builtin.workspace import glob_workspace_files_tool, read_workspace_file_tool, write_workspace_file_tool
from app.services.tools.registry import ToolContext
from tests.support.models import invoke_tool
from tests.support.paths import REPO_ROOT


class _InMemorySandboxInstance:
    def __init__(self, sandbox_id: str, provider_registry: dict[str, "_InMemorySandboxInstance"]) -> None:
        self.sandbox_id = sandbox_id
        self.files: dict[str, bytes] = {}
        self.inputs: dict[str, bytes] = {}
        self.skills: dict[str, bytes] = {}
        self.py_ns: dict[str, object] = {}
        self.destroyed = False
        self.renewed_count = 0
        self._registry = provider_registry

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult:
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
        stdout = ""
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

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        if append and rel_path in self.files:
            self.files[rel_path] = self.files[rel_path] + data
        else:
            self.files[rel_path] = data
        return len(self.files[rel_path])

    async def read_file(self, rel_path: str) -> bytes:
        if rel_path not in self.files:
            raise FileNotFoundError(rel_path)
        return self.files[rel_path]

    async def list_files(self) -> list[SandboxFileEntry]:
        return [SandboxFileEntry(path=path, byte_size=len(raw)) for path, raw in sorted(self.files.items())]

    async def grep_files(self, query):
        target = self.inputs if query.root == "input" else self.skills if query.root == "skills" else self.files
        return grep_bytes_map(target, query)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        self.inputs[filename] = data
        return len(data)

    async def read_input_file(self, filename: str) -> bytes:
        if filename not in self.inputs:
            raise FileNotFoundError(filename)
        return self.inputs[filename]

    async def delete_input_file(self, filename: str) -> None:
        self.inputs.pop(filename, None)

    async def list_input_files(self) -> list[SandboxFileEntry]:
        return [SandboxFileEntry(path=name, byte_size=len(raw)) for name, raw in sorted(self.inputs.items())]

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        self.skills[rel_path] = data
        return len(data)

    async def read_skill_file(self, rel_path: str) -> bytes:
        if rel_path not in self.skills:
            raise FileNotFoundError(rel_path)
        return self.skills[rel_path]

    async def delete_skill_file(self, rel_path: str) -> None:
        self.skills.pop(rel_path, None)

    async def list_skill_files(self) -> list[SandboxFileEntry]:
        return [SandboxFileEntry(path=path, byte_size=len(raw)) for path, raw in sorted(self.skills.items())]

    async def export_workspace_tar(self) -> bytes:
        return build_safe_tar_gz(dict(self.files))

    async def import_workspace_tar(self, archive: bytes) -> None:
        extracted = extract_safe_tar_gz(archive)
        self.files.update(extracted)

    async def renew(self, ttl_seconds: int) -> None:
        self.renewed_count += 1

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.sandbox_id, None)


class _InMemorySandboxBackend:
    backend_name = "opensandbox"

    def __init__(self) -> None:
        self.instances: dict[str, _InMemorySandboxInstance] = {}
        self.created_ids: list[str] = []
        self.destroyed_ids: list[str] = []

    async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int) -> _InMemorySandboxInstance:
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

    async def run_ephemeral_command(
        self,
        *,
        image: str,
        command: list[str],
        files: dict[str, bytes],
        stdin_bytes: bytes,
        timeout_seconds: int,
        env: dict[str, str] | None = None,
        allowed_egress_hosts: tuple[str, ...] = (),
        memory_mib: int | None = None,
        cpus: float | None = None,
    ) -> tuple[int, bytes, bytes]:
        return 0, b'{"ok":true}', b""

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


async def _setup_db(tmp_path: Path):
    db_path = tmp_path / "opensandbox.db"
    art_dir = tmp_path / "artifacts"
    sbx_dir = tmp_path / "sandbox"
    for d in (art_dir, sbx_dir):
        d.mkdir(parents=True, exist_ok=True)
    os.chmod(art_dir, 0o700)
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-conv", owner_id=1, agent_id=1, thread_id="t-conv", title="multi-turn"))
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            idle_ttl_seconds=600,
            storage_dir=str(sbx_dir),
        ),
    )
    return engine, sessions, settings, art_dir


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


def test_conversation_sandbox_cross_turn_reuse_bash_and_hibernation_restore(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, settings, art_dir = await _setup_db(tmp_path)
        backend = _InMemorySandboxBackend()
        manager = SandboxSessionManager(backend=backend, settings=settings)
        try:
            run1 = await _new_claimed_run(sessions, "s-conv", "turn 1")
            ctx1 = ToolContext(sessions, run1.id, 1, run1.lease_token, settings=settings, sandbox_manager=manager)
            ws_write = write_workspace_file_tool(ctx1)
            py_tool = code_execution_tool(ctx1)
            bash_tool = bash_execution_tool(ctx1)
            pub_tool1 = publish_workspace_file_tool(ctx1)

            w_res = json.loads(await invoke_tool(ws_write, ctx1, {"path": "drafts/outline.md", "content": "# 大纲\n第一编\n"}))
            assert w_res["path"] == "drafts/outline.md"

            py1 = json.loads(
                await invoke_tool(py_tool, 
                    ctx1,
                    {"code": "shared_counter = 99\nwrite_ws('figs/a.txt', 'plot-data')\nprint('PY1_OK')"},
                )
            )
            assert py1["exit_code"] == 0
            assert "PY1_OK" in py1["stdout"]

            b1 = json.loads(
                await invoke_tool(bash_tool, ctx1, {"command": "WRITE_WS:notes/bash.txt:from-bash"})
            )
            assert b1["exit_code"] == 0
            assert "notes/bash.txt" in b1["workspace_changed_files"]
            pub1 = json.loads(
                await invoke_tool(pub_tool1, ctx1, {"path": "notes/bash.txt", "filename": "bash_deliverable.txt"})
            )
            assert pub1["filename"] == "bash_deliverable.txt"

            async with sessions.begin() as db:
                await complete_run(
                    db,
                    run1.id,
                    run1.lease_token,
                    checkpoint_id="ckpt-1",
                    final_text="turn 1 done",
                    artifact_settings=settings.artifact,
                )

            assert len(backend.created_ids) == 1
            assert not backend.instances["sbx-1"].destroyed

            run2 = await _new_claimed_run(sessions, "s-conv", "turn 2")
            ctx2 = ToolContext(sessions, run2.id, 1, run2.lease_token, settings=settings, sandbox_manager=manager)
            py_tool2 = code_execution_tool(ctx2)
            pub_tool2 = publish_workspace_file_tool(ctx2)
            py2 = json.loads(
                await invoke_tool(py_tool2, 
                    ctx2,
                    {"code": "print(shared_counter, read_ws('notes/bash.txt'))\nwrite_ws('turn2.txt', 'turn2-ok')"},
                )
            )
            assert py2["exit_code"] == 0
            assert "99 from-bash" in py2["stdout"]
            assert "turn2.txt" in py2["workspace_changed_files"]
            pub2 = json.loads(await invoke_tool(pub_tool2, ctx2, {"path": "turn2.txt"}))
            assert pub2["filename"] == "turn2.txt"
            assert len(backend.created_ids) == 1

            async with sessions.begin() as db:
                await complete_run(
                    db,
                    run2.id,
                    run2.lease_token,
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
                assert storage_path(art_dir, lease.snapshot_storage_key, namespace=SANDBOX_BLOB_NAMESPACE).is_file()

            run3 = await _new_claimed_run(sessions, "s-conv", "turn 3 after hibernation")
            ctx3 = ToolContext(sessions, run3.id, 1, run3.lease_token, settings=settings, sandbox_manager=manager)
            ws_read3 = read_workspace_file_tool(ctx3)
            ws_glob3 = glob_workspace_files_tool(ctx3)
            bash_tool3 = bash_execution_tool(ctx3)

            read_back = json.loads(await invoke_tool(ws_read3, ctx3, {"path": "drafts/outline.md"}))
            assert read_back["content"] == "   1\t# 大纲\n   2\t第一编"
            listed = json.loads(await invoke_tool(ws_glob3, ctx3, {}))
            assert {item["path"] for item in listed["files"]} >= {"drafts/outline.md", "figs/a.txt", "notes/bash.txt"}
            b3 = json.loads(await invoke_tool(bash_tool3, ctx3, {"command": "CAT:notes/bash.txt"}))
            assert b3["stdout"] == "from-bash"
            assert len(backend.created_ids) == 2

            async with sessions.begin() as db:
                await complete_run(
                    db,
                    run3.id,
                    run3.lease_token,
                    checkpoint_id="ckpt-3",
                    final_text="turn 3 done",
                    artifact_settings=settings.artifact,
                )

            await destroy_scope_sandbox(sessions, owner_id=1, session_id="s-conv", backend=backend, settings=settings)
            assert "sbx-2" not in backend.instances
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-conv"))
                assert lease is not None and lease.state == SandboxLeaseState.DESTROYED
                generated_count = len(
                    (
                        await db.scalars(
                            select(Artifact).where(Artifact.owner_id == 1, Artifact.source == ArtifactOrigin.GENERATED)
                        )
                    ).all()
                )
                assert generated_count == 2
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_real_bwrap_provider_stateless_python_bash_and_snapshot_roundtrip(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    async def scenario() -> None:
        provider = LocalBwrapBackend(
            CodeSandboxSettings(
                backend="bwrap",
                storage_dir=str(tmp_path / "sandbox"),
            )
        )
        inst1 = await provider.create_session_sandbox(scope_key="u1:session:bwrap-test", ttl_seconds=120)
        try:
            await inst1.write_file("drafts/note.txt", b"hello-bwrap")
            await inst1.write_input_file("brief.txt", b"readonly-data")
            assert [e.path for e in await inst1.list_input_files()] == ["brief.txt"]
            assert all("brief.txt" not in entry.path for entry in await inst1.list_files())

            py1 = await inst1.exec_python(
                "import os\nfrom pathlib import Path\n"
                "assert Path('/input/brief.txt').read_text() == 'readonly-data'\n"
                "try:\n    Path('/input/hack.txt').write_text('x')\n"
                "    raise AssertionError('/input must be read-only')\n"
                "except OSError:\n    pass\n"
                "os.makedirs('figs', exist_ok=True)\nstate_val = 7 * 6\n"
                "open('figs/v.txt', 'w').write(str(state_val))\nprint('VAL', state_val)\n",
                timeout_seconds=15,
            )
            assert py1.exit_code == 0, py1.stderr
            assert "VAL 42" in py1.stdout

            py2 = await inst1.exec_python(
                "from pathlib import Path\n"
                "assert 'state_val' not in globals(), 'stateless python must not leak globals'\n"
                "print('AGAIN', Path('figs/v.txt').read_text().strip())\n",
                timeout_seconds=15,
            )
            assert py2.exit_code == 0, py2.stderr
            assert "AGAIN 42" in py2.stdout

            b1 = await inst1.exec_bash("cat drafts/note.txt && cat /input/brief.txt && cp figs/v.txt /workspace/result.txt", timeout_seconds=15)
            assert b1.exit_code == 0, b1.stderr
            assert "hello-bwrap" in b1.stdout
            assert "readonly-data" in b1.stdout
            assert await inst1.read_file("result.txt") == b"42"

            b_ro = await inst1.exec_bash("echo nope > /input/nope.txt", timeout_seconds=15)
            assert b_ro.exit_code != 0

            b_ctrl_ro = await inst1.exec_bash("touch /ctrl/pwn", timeout_seconds=15)
            assert b_ctrl_ro.exit_code != 0

            archive = await inst1.export_workspace_tar()
            assert len(archive) > 0

            await inst1.delete_input_file("brief.txt")
            assert await inst1.list_input_files() == []
        finally:
            await inst1.destroy()

        inst2 = await provider.create_session_sandbox(scope_key="u1:session:bwrap-test-2", ttl_seconds=120)
        try:
            await inst2.import_workspace_tar(archive)
            assert await inst2.read_file("drafts/note.txt") == b"hello-bwrap"
            assert await inst2.read_file("figs/v.txt") == b"42"
            assert await inst2.read_file("result.txt") == b"42"
            assert await inst2.list_input_files() == []
        finally:
            await inst2.destroy()
            await provider.aclose()

    asyncio.run(scenario())


def test_compose_removes_docker_sock_from_api_and_worker() -> None:
    root = REPO_ROOT
    base = yaml.safe_load((root / "docker-compose.yml").read_text(encoding="utf-8"))
    sandbox_override = yaml.safe_load((root / "docker-compose.sandbox.yml").read_text(encoding="utf-8"))

    for doc in (base, sandbox_override):
        services = doc.get("services") or {}
        for svc_name in ("api", "worker"):
            svc = services.get(svc_name) or {}
            volumes = svc.get("volumes") or []
            env = svc.get("environment") or {}
            for vol in volumes:
                vol_str = json.dumps(vol)
                assert "docker.sock" not in vol_str, f"{svc_name} 不得挂载 docker.sock"
            if isinstance(env, dict):
                assert "DOCKER_HOST" not in env, f"{svc_name} 不得暴露 DOCKER_HOST"

    sbx_svc = (sandbox_override.get("services") or {}).get("sandbox")
    assert sbx_svc is not None, "docker-compose.sandbox.yml 必须声明独立 sandbox 服务"
    assert "healthcheck" in sbx_svc
    assert "host.docker.internal:host-gateway" in (sbx_svc.get("extra_hosts") or [])


def test_base_compose_declares_host_gateway_for_api_and_worker() -> None:
    """基础 Compose 必须为 api 与 worker 声明 host-gateway，防止未带 --sandbox 重建时丢失宿主机映射。"""
    base = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = base.get("services") or {}
    for svc_name in ("api", "worker"):
        extra_hosts = (services.get(svc_name) or {}).get("extra_hosts") or []
        assert "host.docker.internal:host-gateway" in extra_hosts, f"{svc_name} 缺少 host.docker.internal:host-gateway"


def test_prune_tool_resources_reaps_expired_dir_even_with_active_lease(tmp_path: Path) -> None:
    async def scenario() -> None:
        db_path = tmp_path / "prune.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        sandbox_dir = tmp_path / "tool-sandbox"
        sandbox_dir.mkdir(parents=True, mode=0o700)
        settings = ScriptSandboxSettings(
            storage_dir=str(sandbox_dir),
            resource_grace_seconds=1,
        )
        from app.core.enums.tool import SandboxLeaseState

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

    asyncio.run(scenario())


def test_opensandbox_connect_distinguishes_missing_vs_transient_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from opensandbox.exceptions import SandboxApiException
    from app.services.sandbox.opensandbox import OpenSandboxBackend
    from app.services.sandbox.resources import SandboxExecutionError

    async def scenario() -> None:
        provider = OpenSandboxBackend(CodeSandboxSettings(service_url="http://127.0.0.1:18090"))

        async def _raise_404(*args, **kwargs):
            raise SandboxApiException("not found", status_code=404)

        monkeypatch.setattr("app.services.sandbox.opensandbox.Sandbox.connect", _raise_404)
        assert await provider.connect_session_sandbox("sbx-gone") is None

        async def _raise_503(*args, **kwargs):
            raise SandboxApiException("service unavailable", status_code=503)

        monkeypatch.setattr("app.services.sandbox.opensandbox.Sandbox.connect", _raise_503)
        with pytest.raises(SandboxExecutionError):
            await provider.connect_session_sandbox("sbx-blip")

    asyncio.run(scenario())


def test_sandbox_manager_caches_run_handle_and_throttles_renew(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, settings, _art_dir = await _setup_db(tmp_path)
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

    asyncio.run(scenario())


def test_tool_context_require_sandbox_manager_ssot_and_fail_fast() -> None:
    dummy_sessions = object()
    injected_mgr = SandboxSessionManager(backend=_InMemorySandboxBackend())
    ctx_with_injected = ToolContext(
        sessions=dummy_sessions,
        run_id="r-1",
        owner_id=1,
        lease_token="tok-1",
        sandbox_manager=injected_mgr,
    )
    assert ctx_with_injected.require_sandbox_manager() is injected_mgr
    assert ctx_with_injected.with_call_id("call-1").require_sandbox_manager() is injected_mgr

    ctx_missing = ToolContext(
        sessions=dummy_sessions,
        run_id="r-2",
        owner_id=1,
        lease_token="tok-2",
        settings=AppSettings(code_sandbox=CodeSandboxSettings(backend="bwrap")),
    )
    with pytest.raises(RuntimeError):
        ctx_missing.require_sandbox_manager()
    with pytest.raises(RuntimeError):
        write_workspace_file_tool(ctx_missing)


def test_bwrap_backend_fail_closed_when_full_isolation_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """bwrap 完整命名空间不可用时默认 fail-closed 拒绝降级裸宿主机，显式 allow_unsafe_fallback=True 才允许。"""
    from app.services.sandbox.bwrap import LocalBwrapBackend
    from app.services.sandbox.resources import SandboxConfigurationError

    monkeypatch.setattr("app.services.sandbox.bwrap._probe_bwrap_mode", lambda _bin: "none")

    async def scenario() -> None:
        settings = CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx"))
        strict_backend = LocalBwrapBackend(settings)
        with pytest.raises(SandboxConfigurationError):
            await strict_backend.create_session_sandbox(scope_key="u1:session:fail-closed", ttl_seconds=60)
        with pytest.raises(SandboxConfigurationError):
            await strict_backend.run_ephemeral_command(
                image="y-point-sandbox:1",
                command=["python", "-c", "print(1)"],
                files={},
                stdin_bytes=b"",
                timeout_seconds=10,
            )

        unsafe_backend = LocalBwrapBackend(settings, allow_unsafe_fallback=True)
        inst = await unsafe_backend.create_session_sandbox(scope_key="u1:session:opt-in", ttl_seconds=60)
        try:
            res = await inst.exec_python("print('opt-in-ok')", timeout_seconds=10)
            assert res.exit_code == 0 and "opt-in-ok" in res.stdout
        finally:
            await unsafe_backend.aclose()

    asyncio.run(scenario())


def test_bwrap_parallel_exec_python_calls_do_not_race(tmp_path: Path) -> None:
    """无状态单次子进程模型下，同一沙箱内并发多次 exec_python 互不串扰。"""
    from app.services.sandbox.bwrap import LocalBwrapBackend

    async def scenario() -> None:
        backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx")))
        inst = await backend.create_session_sandbox(scope_key="u1:session:parallel-py", ttl_seconds=60)
        try:
            results = await asyncio.gather(
                *(
                    inst.exec_python(
                        f"from pathlib import Path\nPath('out_{idx}.txt').write_text('v{idx}')\nprint('OK-{idx}')",
                        timeout_seconds=15,
                    )
                    for idx in range(4)
                )
            )
            for idx, res in enumerate(results):
                assert res.exit_code == 0, res.stderr
                assert f"OK-{idx}" in res.stdout
                assert await inst.read_file(f"out_{idx}.txt") == f"v{idx}".encode()
        finally:
            await backend.aclose()

    asyncio.run(scenario())


def test_yp_fs_helper_blocks_symlinks_enforces_quota_and_handles_tar(tmp_path: Path) -> None:
    """容器内安全文件助手 sandbox/yp_fs.py 拒绝符号链接读写删移，并校验配额与 tar 往返。"""
    import subprocess
    import sys

    repo_root = Path(__file__).resolve().parents[2]
    helper = repo_root / "sandbox" / "yp_fs.py"
    ws = tmp_path / "workspace"
    inp = tmp_path / "input"
    skills = tmp_path / "skills"
    ws.mkdir()
    inp.mkdir()
    skills.mkdir()
    secret = tmp_path / "host_secret.txt"
    secret.write_text("TOP-SECRET", encoding="utf-8")
    (ws / "escape.txt").symlink_to(secret)
    (ws / "sub").mkdir()
    (ws / "sub" / "linkdir").symlink_to(tmp_path)

    def _run_helper(*args: str) -> dict:
        proc = subprocess.run(
            [sys.executable, "-B", str(helper), *args],
            capture_output=True,
            text=True,
            check=True,
            env={
                **os.environ,
                "PYTHONPATH": str(repo_root / "app" / "services" / "sandbox"),
                "YP_WORKSPACE_ROOT": str(ws),
                "YP_INPUT_ROOT": str(inp),
                "YP_SKILLS_ROOT": str(skills),
            },
        )
        return json.loads(proc.stdout)

    # 1. check_read 拒绝符号链接与缺失文件
    res_sym = _run_helper("check_read", "workspace", "escape.txt")
    assert res_sym["ok"] is False and res_sym["error_type"] == "ValueError"
    res_missing = _run_helper("check_read", "workspace", "no_such_file.txt")
    assert res_missing["ok"] is False and res_missing["error_type"] == "FileNotFoundError"

    # 2. write 正常写入、拒绝写入符号链接父目录、配额拦截
    stage = tmp_path / "stage.bin"
    stage.write_bytes(b"hello-safe")
    res_w = _run_helper("write", "notes/a.txt", str(stage), "0", "10", "1024")
    assert res_w["ok"] is True and res_w["byte_size"] == 10
    assert (ws / "notes" / "a.txt").read_bytes() == b"hello-safe"
    res_sym_w = _run_helper("write", "sub/linkdir/pwn.txt", str(stage), "0", "10", "1024")
    assert res_sym_w["ok"] is False and res_sym_w["error_type"] == "ValueError"
    assert not (tmp_path / "pwn.txt").exists()
    res_quota = _run_helper("write", "notes/b.txt", str(stage), "0", "1", "1024")
    assert res_quota["ok"] is False and res_quota["error_type"] == "ValueError"

    # 3. export_tar / import_tar 忽略符号链接并完整往返常规文件
    tar_path = tmp_path / "export.tar.gz"
    res_exp = _run_helper("export_tar", str(tar_path), "10", "1024")
    assert res_exp["ok"] is True and tar_path.is_file()
    (ws / "notes" / "a.txt").unlink()
    res_imp = _run_helper("import_tar", str(tar_path), "10", "1024")
    assert res_imp["ok"] is True
    assert (ws / "notes" / "a.txt").read_bytes() == b"hello-safe"


def test_hibernate_cas_state_and_scope_lock_refcount_cleanup(tmp_path: Path) -> None:
    """休眠执行原子 ACTIVE->HIBERNATING->HIBERNATED 状态迁移，且进程内租约锁释放后自动清理无泄漏。"""
    from app.core.enums.run import RunState
    from app.core.enums.tool import SandboxLeaseState
    from app.models.run import AgentRun

    async def scenario() -> None:
        engine, sessions, settings, _art_dir = await _setup_db(tmp_path)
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

    asyncio.run(scenario())


def test_opensandbox_ensure_pool_is_single_flight_under_concurrency(monkeypatch: pytest.MonkeyPatch) -> None:
    """并发首次触发 _ensure_pool 时只创建并启动一份 SandboxPoolAsync，防止预热循环泄漏。"""
    from app.services.sandbox.opensandbox import OpenSandboxBackend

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

        async def shutdown(self, *, graceful: bool = False) -> None:
            self.shutdown_calls += 1

    monkeypatch.setattr("app.services.sandbox.opensandbox.SandboxPoolAsync", _FakePool)

    async def scenario() -> None:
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

    asyncio.run(scenario())


def test_hibernate_recovers_stale_hibernating_and_protects_active_non_session_run(tmp_path: Path) -> None:
    """超时卡在 HIBERNATING 的租约自动自愈回收，且活跃无会话单次运行不被误休眠。"""
    from app.core.enums.tool import SandboxLeaseState

    async def scenario() -> None:
        engine, sessions, settings, _art_dir = await _setup_db(tmp_path)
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

    asyncio.run(scenario())


def test_validate_sandbox_relpath_ssot_rejects_nested_internal_and_prefixed_paths() -> None:
    """validate_sandbox_relpath 与 grep_kernel 共享 SSOT：拒绝任意层级 .yp-* 与绝对前缀路径。"""
    from app.services.sandbox.contract import validate_sandbox_relpath

    assert validate_sandbox_relpath("drafts/a.md") == "drafts/a.md"
    for bad in ("sub/.yp-meta", ".yp-hidden", "/workspace/a.md", "../escape"):
        with pytest.raises(ValueError):
            validate_sandbox_relpath(bad)


def test_tar_extract_and_yp_fs_preserve_hidden_files_and_reject_absolute_or_internal(tmp_path: Path) -> None:
    """tar 恢复精确剥离 ./ 前缀：保留 .env，拒绝 /etc/passwd 与 .yp-internal，且支持 copy_read/write_ro/YP_OUT_FILE。"""
    import io
    import subprocess
    import sys
    import tarfile
    from app.services.sandbox.contract import extract_safe_tar_gz

    def _make_tar(entries: list[tuple[str, bytes]]) -> bytes:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:
            for name, data in entries:
                info = tarfile.TarInfo(name=name)
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
        return buf.getvalue()

    ok_tar = _make_tar([("./.env", b"KEY=1\n"), ("./notes/a.txt", b"hi")])
    assert extract_safe_tar_gz(ok_tar) == {".env": b"KEY=1\n", "notes/a.txt": b"hi"}

    for bad_name in ("/etc/passwd", "./.yp-internal", ".yp-meta", "../escape"):
        with pytest.raises(ValueError):
            extract_safe_tar_gz(_make_tar([(bad_name, b"x")]))

    repo_root = Path(__file__).resolve().parents[2]
    helper = repo_root / "sandbox" / "yp_fs.py"
    ws = tmp_path / "ws"
    inp = tmp_path / "inp"
    skills = tmp_path / "skills"
    for d in (ws, inp, skills):
        d.mkdir()

    def _run_out_file(*args: str) -> dict:
        out_file = tmp_path / f"out-{len(list(tmp_path.glob('out-*')))}.json"
        subprocess.run(
            [sys.executable, "-B", str(helper), *args],
            capture_output=True,
            text=True,
            check=True,
            env={
                **os.environ,
                "PYTHONPATH": str(repo_root / "app" / "services" / "sandbox"),
                "YP_WORKSPACE_ROOT": str(ws),
                "YP_INPUT_ROOT": str(inp),
                "YP_SKILLS_ROOT": str(skills),
                "YP_OUT_FILE": str(out_file),
            },
        )
        return json.loads(out_file.read_text(encoding="utf-8"))

    # write_ro + copy_read + O_NOFOLLOW
    stage_in = tmp_path / "in.bin"
    stage_in.write_bytes(b"readonly-payload")
    assert _run_out_file("write_ro", "input", "brief.txt", str(stage_in))["ok"] is True
    stage_out = tmp_path / "read.bin"
    assert _run_out_file("copy_read", "input", "brief.txt", str(stage_out))["ok"] is True
    assert stage_out.read_bytes() == b"readonly-payload"

    # import_tar preserves .env and rejects /etc/passwd
    ok_tar_path = tmp_path / "ok.tar.gz"
    ok_tar_path.write_bytes(ok_tar)
    assert _run_out_file("import_tar", str(ok_tar_path), "10", "4096")["ok"] is True
    assert (ws / ".env").read_bytes() == b"KEY=1\n"

    bad_tar_path = tmp_path / "bad.tar.gz"
    bad_tar_path.write_bytes(_make_tar([("/etc/passwd", b"root:x")]))
    bad_res = _run_out_file("import_tar", str(bad_tar_path), "10", "4096")
    assert bad_res["ok"] is False and bad_res["error_type"] == "ValueError"


def test_bwrap_aclose_preserves_persistent_workspace_and_validates_sandbox_id(tmp_path: Path) -> None:
    """LocalBwrapBackend.aclose() 保留持久化会话工作区目录，仅清理临时目录；connect 拒绝非法 sandbox_id。"""
    from app.services.sandbox.bwrap import LocalBwrapBackend

    async def scenario() -> None:
        backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx")))
        inst = await backend.create_session_sandbox(scope_key="u1:session:keep", ttl_seconds=60)
        await inst.write_file("keep.txt", b"do-not-delete")
        sid = inst.sandbox_id
        root_dir = inst.root_dir
        assert await backend.connect_session_sandbox("../../etc") is None
        assert await backend.connect_session_sandbox("not-a-bwrap-id") is None

        # 停机 aclose 不得删除持久化会话工作区
        await backend.aclose()
        assert root_dir.is_dir()
        assert (root_dir / "workspace" / "keep.txt").read_bytes() == b"do-not-delete"

        # 临时脚本 /app 必须只读
        code, out, err = await backend.run_ephemeral_command(
            image="y-point-script-sandbox:1",
            command=["python", "/app/main.py"],
            files={
                "main.py": (
                    b"import pathlib\n"
                    b"try:\n"
                    b"  pathlib.Path('/app/hack.txt').write_text('x')\n"
                    b"  print('WRITABLE')\n"
                    b"except OSError:\n"
                    b"  print('RO-OK')\n"
                )
            },
            stdin_bytes=b"",
            timeout_seconds=10,
        )
        assert code == 0, err
        assert b"RO-OK" in out

        reconnected = await backend.connect_session_sandbox(sid)
        assert reconnected is not None
        assert await reconnected.read_file("keep.txt") == b"do-not-delete"
        await reconnected.destroy()

    asyncio.run(scenario())


def test_hibernate_preserves_active_container_when_export_fails(tmp_path: Path) -> None:
    """休眠导出快照失败时不得销毁活跃容器，租约必须退回 ACTIVE 并延期重试。"""
    from app.core.enums.tool import SandboxLeaseState
    from app.models.run import AgentRun
    from app.core.enums.run import RunState

    async def scenario() -> None:
        engine, sessions, settings, _art_dir = await _setup_db(tmp_path)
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

    asyncio.run(scenario())


def test_grep_glob_invalid_regex_bool_query_and_toml_escaping() -> None:
    """compile_workspace_glob 转换 re.error 为 ValueError，from_dict 拒绝 bool，TOML 渲染安全转义并拒绝换行。"""
    from app.services.sandbox.grep_kernel import WorkspaceGrepQuery, compile_workspace_glob
    from ypoint_cli.deployment import _render_opensandbox_toml

    with pytest.raises(ValueError):
        compile_workspace_glob("[z-a]")
    with pytest.raises(ValueError):
        WorkspaceGrepQuery.from_dict({"pattern": "x", "context_lines": True})
    with pytest.raises(ValueError):
        WorkspaceGrepQuery.from_dict({"pattern": "x", "max_results": False})

    rendered = _render_opensandbox_toml('key"with"quotes', oci_runtime="runsc")
    assert 'api_key = "key\\"with\\"quotes"' in rendered
    with pytest.raises(SystemExit):
        _render_opensandbox_toml("bad\n[injected]")
