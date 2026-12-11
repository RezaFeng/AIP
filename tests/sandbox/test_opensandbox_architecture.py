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
from app.services.sandbox.resources import RESOURCE_MARKER, prune_local_tool_directories
from app.services.sandbox.sessions import SandboxSessionManager, destroy_scope_sandbox, hibernate_expired_sandboxes
from app.services.tools.builtin.code_execution import bash_execution_tool, code_execution_tool
from app.services.tools.builtin.session_files import publish_workspace_file_tool
from app.services.tools.builtin.workspace import glob_workspace_files_tool, read_workspace_file_tool, write_workspace_file_tool
from app.services.tools.registry import ToolContext
from tests.support.paths import REPO_ROOT


class _InMemorySandboxInstance:
    def __init__(self, sandbox_id: str, provider_registry: dict[str, "_InMemorySandboxInstance"]) -> None:
        self.sandbox_id = sandbox_id
        self.context_id: str | None = f"ctx-{sandbox_id}"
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

    async def connect_session_sandbox(self, sandbox_id: str, *, context_id: str | None) -> _InMemorySandboxInstance | None:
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
    ) -> tuple[int, bytes, bytes]:
        return 0, b'{"ok":true}', b""

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


async def _setup_db(tmp_path: Path):
    db_path = tmp_path / "opensandbox.db"
    art_dir = tmp_path / "artifacts"
    sbx_dir = tmp_path / "sandbox"
    dep_dir = tmp_path / "deps"
    for d in (art_dir, sbx_dir, dep_dir):
        d.mkdir(parents=True, exist_ok=True)
    os.chmod(art_dir, 0o700)
    os.chmod(dep_dir, 0o700)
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
            dependency_storage_dir=str(dep_dir),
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

            w_res = json.loads(await ws_write.ainvoke({"path": "drafts/outline.md", "content": "# 大纲\n第一编\n"}))
            assert w_res["path"] == "drafts/outline.md"

            py1 = json.loads(
                await py_tool.ainvoke(
                    {"code": "shared_counter = 99\nwrite_ws('figs/a.txt', 'plot-data')\nprint('PY1_OK')"}
                )
            )
            assert py1["exit_code"] == 0
            assert "PY1_OK" in py1["stdout"]

            b1 = json.loads(
                await bash_tool.ainvoke({"command": "WRITE_WS:notes/bash.txt:from-bash"})
            )
            assert b1["exit_code"] == 0
            assert "notes/bash.txt" in b1["workspace_changed_files"]
            pub1 = json.loads(
                await pub_tool1.ainvoke({"path": "notes/bash.txt", "filename": "bash_deliverable.txt"})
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
                await py_tool2.ainvoke(
                    {"code": "print(shared_counter, read_ws('notes/bash.txt'))\nwrite_ws('turn2.txt', 'turn2-ok')"}
                )
            )
            assert py2["exit_code"] == 0
            assert "99 from-bash" in py2["stdout"]
            assert "turn2.txt" in py2["workspace_changed_files"]
            pub2 = json.loads(await pub_tool2.ainvoke({"path": "turn2.txt"}))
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

            read_back = json.loads(await ws_read3.ainvoke({"path": "drafts/outline.md"}))
            assert read_back["content"] == "   1\t# 大纲\n   2\t第一编"
            listed = json.loads(await ws_glob3.ainvoke({}))
            assert {item["path"] for item in listed["files"]} >= {"drafts/outline.md", "figs/a.txt", "notes/bash.txt"}
            b3 = json.loads(await bash_tool3.ainvoke({"command": "CAT:notes/bash.txt"}))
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


def test_real_bwrap_provider_stateful_python_bash_and_snapshot_roundtrip(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    async def scenario() -> None:
        provider = LocalBwrapBackend(
            CodeSandboxSettings(
                backend="bwrap",
                storage_dir=str(tmp_path / "sandbox"),
                dependency_storage_dir=str(tmp_path / "deps"),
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

            py2 = await inst1.exec_python("print('AGAIN', state_val)\n", timeout_seconds=15)
            assert py2.exit_code == 0, py2.stderr
            assert "AGAIN 42" in py2.stdout

            b1 = await inst1.exec_bash("cat drafts/note.txt && cat /input/brief.txt && cp figs/v.txt /workspace/result.txt", timeout_seconds=15)
            assert b1.exit_code == 0, b1.stderr
            assert "hello-bwrap" in b1.stdout
            assert "readonly-data" in b1.stdout
            assert await inst1.read_file("result.txt") == b"42"

            b_ro = await inst1.exec_bash("echo nope > /input/nope.txt", timeout_seconds=15)
            assert b_ro.exit_code != 0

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
        dep_dir = tmp_path / "tool-deps"
        sandbox_dir.mkdir(parents=True, mode=0o700)
        dep_dir.mkdir(parents=True, mode=0o700)
        settings = ScriptSandboxSettings(
            storage_dir=str(sandbox_dir),
            dependency_storage_dir=str(dep_dir),
            resource_grace_seconds=1,
        )
        from app.models.tool import ToolExecutionLease
        from app.services.sandbox.resources import resource_scope

        expired_dir = sandbox_dir / "code-expired-1"
        expired_dir.mkdir(mode=0o700)
        (expired_dir / RESOURCE_MARKER).write_text(
            json.dumps(
                {
                    "deadline": int(time.time()) - 100,
                    "reserved_bytes": 0,
                    "scope": resource_scope(settings),
                    "mcp_run_id": None,
                }
            ),
            encoding="utf-8",
        )
        async with sessions.begin() as db:
            db.add(
                ToolExecutionLease(
                    token="active-lease-1",
                    kind="preparation",
                    owner_id=1,
                    run_id=None,
                    expires_at=shanghai_now(naive=True) + timedelta(minutes=10),
                )
            )
        try:
            result = await prune_local_tool_directories(sessions, settings=settings)
            assert result["directories"] >= 1
            assert not expired_dir.exists()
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
        assert await provider.connect_session_sandbox("sbx-gone", context_id=None) is None

        async def _raise_503(*args, **kwargs):
            raise SandboxApiException("service unavailable", status_code=503)

        monkeypatch.setattr("app.services.sandbox.opensandbox.Sandbox.connect", _raise_503)
        with pytest.raises(SandboxExecutionError):
            await provider.connect_session_sandbox("sbx-blip", context_id=None)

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
