# -*- coding: utf-8 -*-
# @Time    : 2026-11-03 09:21:42
# @Author  : yangyuexiong
# @File    : test_m51_governance.py

"""验证 M5.1 凭据、接收预算、跨进程并发、存储预留及故障回收。"""

import asyncio
import json
import os
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from loguru import logger
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind
from app.core.enums.tool import ToolEffect, ToolLeaseKind
from app.core.password import hash_password
from app.core.settings import McpSettings, RunRuntimeSettings, ScriptSandboxSettings
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.mcp import McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.models.tool import ToolExecutionLease, UserToolVersion
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.execution import ToolCapacityError, acquire_tool_slot, release_tool_slot, tool_execution_slot
from app.services.sandbox.resources import (
    BUILD_RESERVATION_BYTES,
    ToolStorageCapacityError,
    managed_workspace,
    mark_resource_directory,
    prune_tool_resources,
    resource_scope,
    storage_status,
)


@asynccontextmanager
async def _database(tmp_path: Path):
    """为每个治理场景建立独立业务库并关闭连接。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'governance.db'}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield sessions
    finally:
        await engine.dispose()


@asynccontextmanager
async def _http_platform(sessions):
    """通过真实认证路由验证两个用户的 Tool 管理权限。"""
    async with sessions.begin() as db:
        for index, username in enumerate(("governance-a", "governance-b"), 1):
            db.add(Admin(id=index, username=username, password=hash_password("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        """向 HTTP 路由提供隔离数据库。"""
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            headers = []
            for username in ("governance-a", "governance-b"):
                response = await client.post(
                    "/api/v1/auth/login",
                    json={
                        "identifier": username,
                        "password": "StrongPassword123",
                    },
                )
                assert response.status_code == 200
                headers.append(
                    {
                        "Authorization": f"Bearer {response.json()['data']['access_token']}",
                    },
                )
            yield client, headers
    finally:
        app.dependency_overrides.clear()


def test_mcp_discovery_rejects_unbounded_pages_and_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    import app.services.mcp.client as mcp_client

    def tool(name="lookup", description="查找", schema=None):
        return SimpleNamespace(
            name=name,
            description=description,
            inputSchema=schema or {"type": "object"},
            outputSchema=None,
            annotations=None,
        )

    class Session:
        def __init__(self, pages):
            self.pages = iter(pages)

        async def list_tools(self, cursor=None):
            return next(self.pages)

    config = {"transport": "streamable_http", "url": "http://127.0.0.1:9000/mcp"}

    async def discover_pages(pages, *, settings: McpSettings):
        @asynccontextmanager
        async def fake_open(*_args, **_kwargs):
            yield Session(pages)

        monkeypatch.setattr(mcp_client, "open_mcp_session", fake_open)
        return await mcp_client.discover_mcp_tools(config, settings=settings)

    async def exercise():
        page = SimpleNamespace(tools=[tool("a"), tool("b")], nextCursor=None)
        with pytest.raises(ValueError, match="数量"):
            await discover_pages([page], settings=McpSettings(discovery_max_tools=1))
        for candidate in (
            tool(description="中" * 1400),
            tool(schema={"type": "object", "description": "x" * 16384}),
        ):
            with pytest.raises(ValueError, match="超限"):
                await discover_pages([SimpleNamespace(tools=[candidate], nextCursor=None)], settings=McpSettings(discovery_max_tools=1))
        with pytest.raises(ValueError, match="总字节"):
            await discover_pages(
                [SimpleNamespace(tools=[tool()], nextCursor=None)],
                settings=McpSettings(discovery_max_tools=1, discovery_max_bytes=32),
            )
        page = SimpleNamespace(tools=[], nextCursor="same")
        with pytest.raises(ValueError, match="游标重复"):
            await discover_pages([page, page], settings=McpSettings(discovery_max_tools=1, discovery_max_bytes=4096))

    asyncio.run(exercise())


def test_tool_slots_enforce_each_scope_and_release_on_cancel(tmp_path) -> None:
    run_settings = RunRuntimeSettings(
        tool_call_global_limit=3,
        tool_call_user_limit=2,
        tool_call_run_limit=1,
        tool_preparation_global_limit=1,
    )

    async def exercise():
        async with _database(tmp_path) as sessions:
            async with sessions.begin() as db:
                first = await acquire_tool_slot(db, 1, "run-a", ToolLeaseKind.CALL, 10, settings=run_settings)
            for owner, run, blocked in (
                (1, "run-a", True),
                (1, "run-b", False),
                (1, "run-c", True),
                (2, "run-c", False),
                (3, "run-d", True),
            ):
                if blocked:
                    with pytest.raises(ToolCapacityError):
                        async with sessions.begin() as db:
                            await acquire_tool_slot(db, owner, run, ToolLeaseKind.CALL, 10, settings=run_settings)
                else:
                    async with sessions.begin() as db:
                        await acquire_tool_slot(db, owner, run, ToolLeaseKind.CALL, 10, settings=run_settings)
            async with sessions.begin() as db:
                preparation = await acquire_tool_slot(db, 1, None, ToolLeaseKind.PREPARATION, 10, settings=run_settings)
            messages = []
            sink = logger.add(messages.append, format="{message}", filter=lambda record: record["function"] == "tool_execution_slot")
            try:
                with pytest.raises(ToolCapacityError):
                    async with tool_execution_slot(sessions, 3, "run-c", ToolLeaseKind.CALL, 10, settings=run_settings):
                        pytest.fail("满额调用不能进入执行体")
            finally:
                logger.remove(sink)
            assert len(messages) == 1 and messages[0].startswith("tool_admission kind=call channel=run outcome=capacity_rejected elapsed_ms=")
            with pytest.raises(ToolCapacityError):
                async with sessions.begin() as db:
                    await acquire_tool_slot(db, 2, None, ToolLeaseKind.PREPARATION, 10, settings=run_settings)
            await release_tool_slot(sessions, first)
            await release_tool_slot(sessions, preparation)
            entered = asyncio.Event()

            async def waiting_call():
                async with tool_execution_slot(sessions, 3, None, ToolLeaseKind.CALL, 10, settings=run_settings):
                    entered.set()
                    await asyncio.Event().wait()

            task = asyncio.create_task(waiting_call())
            await entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            async with sessions() as db:
                assert await db.scalar(select(func.count()).select_from(ToolExecutionLease).where(ToolExecutionLease.owner_id == 3)) == 0
            async with tool_execution_slot(sessions, 3, None, ToolLeaseKind.CALL, 10, settings=run_settings):
                pass

    asyncio.run(exercise())


def test_multiple_processes_do_not_oversell_and_expired_slot_is_reclaimed(tmp_path) -> None:
    script = """
import asyncio, sys
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from app.core.settings import RunRuntimeSettings
from app.services.tools.execution import acquire_tool_slot, ToolCapacityError
from app.core.enums.tool import ToolLeaseKind
async def exercise():
    engine = create_async_engine(sys.argv[1])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = RunRuntimeSettings(tool_call_global_limit=1, tool_call_user_limit=1, tool_call_run_limit=1)
    try:
        async with sessions.begin() as db:
            await acquire_tool_slot(db, 1, 'same-run', ToolLeaseKind.CALL, 10, settings=settings)
        print('CLAIMED', flush=True)
    except ToolCapacityError:
        print('REJECTED', flush=True)
    finally:
        await engine.dispose()
asyncio.run(exercise())
"""

    async def exercise():
        async with _database(tmp_path) as sessions:
            url = f"sqlite+aiosqlite:///{tmp_path / 'governance.db'}"
            processes = [
                subprocess.Popen([sys.executable, "-c", script, url], env=dict(os.environ), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                for _ in range(2)
            ]
            results = [await asyncio.to_thread(process.communicate, timeout=30) for process in processes]
            assert all(process.returncode == 0 for process in processes), results
            assert sorted(output.strip().splitlines()[-1] for output, _ in results) == ["CLAIMED", "REJECTED"]
            async with sessions.begin() as db:
                await db.execute(update(ToolExecutionLease).values(expires_at=shanghai_now(naive=True) - timedelta(seconds=1)))
            process = await asyncio.create_subprocess_exec(sys.executable, "-c", script, url, env=dict(os.environ), stdout=asyncio.subprocess.PIPE)
            output, _ = await asyncio.wait_for(process.communicate(), timeout=30)
            assert process.returncode == 0 and output.strip().endswith(b"CLAIMED")

    asyncio.run(exercise())


def test_storage_reservations_refuse_overcommit(tmp_path) -> None:
    root = tmp_path / "environments"
    sandbox = ScriptSandboxSettings(
        dependency_storage_dir=str(root),
        storage_max_bytes=BUILD_RESERVATION_BYTES + 4096,
        storage_min_free_bytes=0,
    )
    with managed_workspace(root, "build-", 10, reserve_bytes=BUILD_RESERVATION_BYTES, settings=sandbox):
        assert storage_status(sandbox)["accounted_bytes"] >= BUILD_RESERVATION_BYTES
        with pytest.raises(ToolStorageCapacityError):
            with managed_workspace(root, "build-", 10, reserve_bytes=BUILD_RESERVATION_BYTES, settings=sandbox):
                pytest.fail("超额预留不应成功")
    assert storage_status(sandbox)["accounted_bytes"] < 4096
    tight_free = ScriptSandboxSettings(
        dependency_storage_dir=str(root),
        storage_max_bytes=BUILD_RESERVATION_BYTES + 4096,
        storage_min_free_bytes=10**18,
    )
    with pytest.raises(ToolStorageCapacityError):
        with managed_workspace(root, "build-", 10, reserve_bytes=BUILD_RESERVATION_BYTES, settings=tight_free):
            pytest.fail("物理空间不足不应成功")


def test_expired_docker_resources_and_workspaces_are_reconciled(tmp_path) -> None:
    if subprocess.run(["docker", "image", "inspect", get_config().SCRIPT_SANDBOX_IMAGE], capture_output=True).returncode:
        pytest.skip("需要已准备的沙箱镜像")
    config = get_config()
    root = tmp_path / "resources"
    root.mkdir()
    sandbox = ScriptSandboxSettings(dependency_storage_dir=str(root), storage_min_free_bytes=0)
    scope = resource_scope(sandbox)
    suffix = uuid4().hex
    container, network, other = f"yp-m51-expired-{suffix}", f"yp-m51-net-{suffix}", f"yp-m51-other-{suffix}"
    labels = ["--label", "y-point.managed=tool", "--label", f"y-point.scope={scope}", "--label", "y-point.deadline=1"]
    subprocess.run(["docker", "network", "create", *labels, network], check=True, capture_output=True)
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", container, *labels, "--network=none", config.SCRIPT_SANDBOX_IMAGE, "sleep", "300"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "docker",
            "network",
            "create",
            "--label",
            "y-point.managed=tool",
            "--label",
            "y-point.scope=other",
            "--label",
            "y-point.deadline=1",
            other,
        ],
        check=True,
        capture_output=True,
    )
    for name in ("build-crashed", "b" * 64, "a" * 64):
        path = root / name
        path.mkdir()
        mark_resource_directory(path, -int(time.time()), settings=sandbox)

    async def exercise():
        async with _database(tmp_path) as sessions:
            async with sessions.begin() as db:
                db.add(
                    UserToolVersion(
                        tool_id=999,
                        version=1,
                        content_hash="a" * 64,
                        input_schema={"type": "object"},
                        effect=ToolEffect.READ,
                        requires_approval=False,
                        verified=True,
                        environment_key="a" * 64,
                        is_deleted=1,
                        status=1,
                    ),
                )
            result = await prune_tool_resources(sessions, settings=sandbox)
            assert result["containers"] == 1 and result["networks"] == 1 and result["directories"] == 2
            assert (root / ("a" * 64)).exists() and not (root / "build-crashed").exists() and not (root / ("b" * 64)).exists()
            assert subprocess.run(["docker", "network", "inspect", other], capture_output=True).returncode == 0
            repeated = await prune_tool_resources(sessions, settings=sandbox)
            assert repeated["containers"] == repeated["networks"] == repeated["directories"] == 0

    try:
        asyncio.run(exercise())
    finally:
        subprocess.run(["docker", "rm", "-f", container], capture_output=True)
        subprocess.run(["docker", "network", "rm", network, other], capture_output=True)


def test_mcp_connection_disable_closes_approval_and_signals_running_run(tmp_path, monkeypatch) -> None:
    from cryptography.fernet import Fernet

    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())

    async def exercise():
        async with _database(tmp_path) as sessions, _http_platform(sessions) as (client, headers):
            owner = headers[0]
            conn_resp = await client.post(
                "/api/v1/mcp-connections",
                headers=owner,
                json={
                    "name": "disable_conn",
                    "transport": "streamable_http",
                    "url": "https://mcp.example.com/mcp",
                    "bearer_token": "do-not-leak",
                },
            )
            assert conn_resp.status_code == 201, conn_resp.text
            conn_id = conn_resp.json()["data"]["id"]
            async with sessions.begin() as db:
                conn_tool = McpConnectionTool(
                    connection_id=conn_id,
                    remote_name="lookup",
                    description="查询",
                    input_schema={"type": "object"},
                    effect=ToolEffect.READ,
                    enabled=True,
                )
                db.add(conn_tool)
                await db.flush()
                runs = []
                for waiting in (False, True):
                    run = await create_run(db, 1, input_text="test disable")
                    db.add(
                        RunMcpTool(
                            run_id=run.id,
                            connection_id=conn_id,
                            connection_tool_id=conn_tool.id,
                            remote_name="lookup",
                            display_name="查询",
                            description="查询",
                            input_schema={"type": "object"},
                            effect=ToolEffect.READ,
                            requires_approval=True,
                        ),
                    )
                    claimed = await claim_run(db, run.id)
                    if waiting:
                        await persist_interrupt(
                            db,
                            run.id,
                            claimed.lease_token,
                            "checkpoint",
                            InterruptKind.TOOL_APPROVAL,
                            {
                                "actions": [
                                    {
                                        "name": mcp_model_tool_name(conn_id, "lookup"),
                                        "arguments_hash": "a" * 64,
                                    },
                                ],
                            },
                        )
                    runs.append(run.id)
            disabled = await client.put(
                f"/api/v1/mcp-connections/{conn_id}",
                headers=owner,
                json={
                    "name": "disable_conn",
                    "transport": "streamable_http",
                    "url": "https://mcp.example.com/mcp",
                    "enabled": False,
                    "expected_version": 1,
                },
            )
            assert disabled.status_code == 200, disabled.text
            assert "do-not-leak" not in disabled.text
            async with sessions() as db:
                assert (await db.get(AgentRun, runs[0])).state == "cancel_requested"
                assert (await db.get(AgentRun, runs[1])).state == "cancelled"

    asyncio.run(exercise())


def test_mcp_discovery_api_rejects_capacity_without_contacting_upstream(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(get_config(), "TOOL_CALL_USER_LIMIT", 1)
    contacted = []

    async def discover(config, secret=None, **_kwargs):
        contacted.append(True)
        return []

    monkeypatch.setattr("app.services.mcp.connections.discover_mcp_tools", discover)

    async def exercise():
        """占满实际用户名额后通过连接发现接口发起请求，并确认旧接口返回 404。"""
        async with _database(tmp_path) as sessions, _http_platform(sessions) as (client, headers):
            assert (await client.post("/api/v1/tools/mcp/discover", headers=headers[0], json={"url": "https://mcp.example.com/mcp"})).status_code == 404
            conn = await client.post(
                "/api/v1/mcp-connections",
                headers=headers[0],
                json={"name": "cap_conn", "transport": "streamable_http", "url": "https://mcp.example.com/mcp"},
            )
            assert conn.status_code == 201, conn.text
            conn_id = conn.json()["data"]["id"]
            async with tool_execution_slot(sessions, 1, None, ToolLeaseKind.CALL, 10):
                response = await client.post(f"/api/v1/mcp-connections/{conn_id}/discover", headers=headers[0])
                assert response.status_code == 429, response.text
                assert contacted == []

    asyncio.run(exercise())


def test_sigkill_host_reclaims_marked_workspace_directory(tmp_path, monkeypatch) -> None:
    root = tmp_path / "kill-environments"
    sandbox = ScriptSandboxSettings(
        dependency_storage_dir=str(root),
        storage_dir=str(tmp_path / ".run-private" / "tool-sandbox"),
        storage_min_free_bytes=0,
    )
    monkeypatch.setattr("app.services.sandbox.resources.BASE_DIR", tmp_path)
    script = """
import asyncio, os
from pathlib import Path
from app.core.settings import ScriptSandboxSettings
from app.services.tools.resources import managed_workspace, dependency_root
async def exercise():
    sandbox = ScriptSandboxSettings(
        dependency_storage_dir=os.environ["SCRIPT_DEPENDENCY_STORAGE_DIR"],
        storage_dir=str(Path(os.environ["YPOINT_KILL_ROOT"]) / ".run-private" / "tool-sandbox"),
        storage_min_free_bytes=0,
    )
    with managed_workspace(dependency_root(sandbox), "build-", 60, settings=sandbox):
        print("READY", flush=True)
        await asyncio.Event().wait()
asyncio.run(exercise())
"""
    env = {
        **os.environ,
        "SCRIPT_DEPENDENCY_STORAGE_DIR": str(root),
        "YPOINT_KILL_ROOT": str(tmp_path),
    }
    process = subprocess.Popen([sys.executable, "-c", script], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    async def exercise():
        output = await asyncio.wait_for(asyncio.to_thread(process.stdout.readline), timeout=10)
        assert output.strip() == b"READY"
        process.kill()
        await asyncio.to_thread(process.wait, timeout=10)
        now = time.time()
        monkeypatch.setattr("app.services.sandbox.resources.time.time", lambda: now + 1000)
        async with _database(tmp_path) as sessions:
            result = await prune_tool_resources(sessions, settings=sandbox)
            assert result["directories"] == 1

    try:
        asyncio.run(exercise())
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=10)


def test_mcp_sdk_authenticated_discovery_rotation_and_failures(tmp_path: Path, monkeypatch) -> None:
    import socket
    from cryptography.fernet import Fernet
    from mcp.server.fastmcp import FastMCP
    from mcp.server.transport_security import TransportSecuritySettings
    from mcp.types import ToolAnnotations
    from starlette.responses import PlainTextResponse
    import uvicorn

    from app.core.credentials import encrypt_credentials
    from app.services.mcp.client import call_mcp_tool, resolve_auth_material

    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())

    server = FastMCP(
        "governance-auth",
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def double(value: int) -> int:
        return value * 2

    application = server.streamable_http_app()
    accepted_token = "m51-old-test-token"
    limited = False
    received_tokens = []

    async def authenticated(scope, receive, send):
        if scope["type"] == "http":
            token = dict(scope["headers"]).get(b"authorization", b"").decode()
            received_tokens.append(token)
            if token != f"Bearer {accepted_token}":
                response = PlainTextResponse(f"invalid credential: {token}", status_code=401)
                await response(scope, receive, send)
                return
            if limited:
                response = PlainTextResponse(f"limited credential: {token}", status_code=429)
                await response(scope, receive, send)
                return
        await application(scope, receive, send)

    async def exercise():
        nonlocal accepted_token, limited

        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        endpoint = f"http://127.0.0.1:{sock.getsockname()[1]}/mcp"
        http_server = uvicorn.Server(uvicorn.Config(authenticated, log_level="critical", lifespan="on", timeout_graceful_shutdown=0.5))
        task = asyncio.create_task(http_server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(5):
                while not http_server.started:
                    if task.done():
                        await task
                    await asyncio.sleep(0.01)

            async with _database(tmp_path) as sessions, _http_platform(sessions) as (client, headers):
                owner, _ = headers
                created = await client.post(
                    "/api/v1/mcp-connections",
                    headers=owner,
                    json={"name": "auth-conn", "transport": "streamable_http", "url": endpoint, "bearer_token": accepted_token},
                )
                assert created.status_code == 201, created.text
                conn_id = created.json()["data"]["id"]
                version = created.json()["data"]["version"]

                async def discover(token):
                    nonlocal version
                    updated = await client.put(
                        f"/api/v1/mcp-connections/{conn_id}",
                        headers=owner,
                        json={"name": "auth-conn", "transport": "streamable_http", "url": endpoint, "bearer_token": token, "expected_version": version},
                    )
                    assert updated.status_code == 200, updated.text
                    version = updated.json()["data"]["version"]
                    return await client.post(f"/api/v1/mcp-connections/{conn_id}/discover", headers=owner)

                response = await client.post(f"/api/v1/mcp-connections/{conn_id}/discover", headers=owner)
                assert response.status_code == 200, response.text
                remote = response.json()["data"][0]
                assert remote["name"] == "double" and remote["read_only"] is True
                config = {"transport": "streamable_http", "url": endpoint}
                auth = resolve_auth_material(config, encrypt_credentials(accepted_token, {}))
                result = await call_mcp_tool(auth, "double", {"value": 21}, 5, expected_read_only=True)
                assert "42" in result.content[0].text
                accepted_token = "m51-new-test-token"
                failed = await discover("m51-old-test-token")
                assert failed.status_code == 409 and "test-token" not in failed.text
                assert (await discover(accepted_token)).status_code == 200
                limited = True
                failed = await discover(accepted_token)
                assert failed.status_code == 409 and "test-token" not in failed.text
                async with sessions() as db:
                    assert await db.scalar(select(func.count()).select_from(ToolExecutionLease)) == 0
            assert "Bearer m51-old-test-token" in received_tokens and "Bearer m51-new-test-token" in received_tokens
        finally:
            http_server.should_exit = True
            await asyncio.wait_for(task, 5)
            sock.close()

    asyncio.run(exercise())
