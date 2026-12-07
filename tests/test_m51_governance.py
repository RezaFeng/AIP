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
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.mcp.tools import _PinnedMcpTransport, _discover_session
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.manager import claim_run, create_run
from app.services.tools.execution import ToolCapacityError, acquire_tool_slot, release_tool_slot, tool_execution_slot
from app.services.tools.resources import (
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


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_mcp_transport_limits_before_sdk_parsing(scheme) -> None:
    mcp_settings = McpSettings(response_max_bytes=8)

    class Stream(httpx.AsyncByteStream):
        def __init__(self, chunks):
            self.chunks = chunks
            self.closed = False

        async def __aiter__(self):
            for chunk in self.chunks:
                yield chunk

        async def aclose(self):
            self.closed = True

    async def exercise():
        for headers, chunks in (
            ({"Content-Length": "9"}, [b"secret"]),
            ({}, [b"1234", b"56789"]),
        ):
            stream = Stream(chunks)

            async def respond(request):
                return httpx.Response(200, headers=headers, stream=stream)

            transport = _PinnedMcpTransport("mcp.example.com", "1.1.1.1", scheme=scheme, settings=mcp_settings)
            await transport.transport.aclose()
            transport.transport = httpx.MockTransport(respond)
            async with httpx.AsyncClient(transport=transport) as client:
                with pytest.raises(ValueError):
                    await client.get(f"{scheme}://mcp.example.com/mcp")
            assert stream.closed
        transport = _PinnedMcpTransport("mcp.example.com", "1.1.1.1", scheme=scheme, settings=mcp_settings)
        await transport.transport.aclose()
        transport.transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=Stream([b"12345"])))
        async with httpx.AsyncClient(transport=transport) as client:
            assert (await client.get(f"{scheme}://mcp.example.com/mcp")).content == b"12345"
            assert (await client.get(f"{scheme}://mcp.example.com/mcp")).content == b"12345"

    asyncio.run(exercise())


def test_mcp_discovery_rejects_unbounded_pages_and_schema() -> None:
    def tool(name="lookup", description="查找", schema=None):
        return SimpleNamespace(
            name=name,
            description=description,
            inputSchema=schema or {"type": "object"},
            annotations=None,
        )

    class Session:
        def __init__(self, pages):
            self.pages = iter(pages)

        async def list_tools(self, cursor=None):
            return next(self.pages)

    async def exercise():
        page = SimpleNamespace(tools=[tool("a"), tool("b")], nextCursor=None)
        with pytest.raises(ValueError, match="数量"):
            await _discover_session(Session([page]), settings=McpSettings(discovery_max_tools=1))
        for candidate in (
            tool(description="中" * 1400),
            tool(schema={"type": "object", "description": "x" * 16384}),
        ):
            with pytest.raises(ValueError, match="超限"):
                await _discover_session(Session([SimpleNamespace(tools=[candidate], nextCursor=None)]), settings=McpSettings(discovery_max_tools=1))
        with pytest.raises(ValueError, match="总字节"):
            await _discover_session(
                Session([SimpleNamespace(tools=[tool()], nextCursor=None)]),
                settings=McpSettings(discovery_max_tools=1, discovery_max_bytes=32),
            )
        page = SimpleNamespace(tools=[], nextCursor="same")
        with pytest.raises(ValueError, match="游标重复"):
            await _discover_session(Session([page, page]), settings=McpSettings(discovery_max_tools=1, discovery_max_bytes=4096))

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
    monkeypatch.setattr("app.services.mcp.outbound_policy.resolve_mcp_endpoint", lambda url, **_kwargs: "1.1.1.1")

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
    """连接发现与正式调用共享名额，容量满时返回 429 且不请求远端，旧工具发现接口已删除。"""
    monkeypatch.setattr(get_config(), "TOOL_CALL_USER_LIMIT", 1)
    monkeypatch.setattr("app.services.mcp.outbound_policy.resolve_mcp_endpoint", lambda url, **_kwargs: "1.1.1.1")
    contacted = []

    async def discover(config, secret, **_kwargs):
        """记录意外上游请求。"""
        contacted.append(True)
        return []

    monkeypatch.setattr("app.api.v1.mcp_connections.discover_mcp_tools", discover)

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


@pytest.mark.parametrize("preparation", [False, True])
def test_sigkill_host_reclaims_real_container_proxy_network_and_directory(tmp_path, monkeypatch, preparation) -> None:
    if subprocess.run(["docker", "image", "inspect", get_config().SCRIPT_SANDBOX_IMAGE], capture_output=True).returncode:
        pytest.skip("需要已准备的沙箱镜像")
    root = tmp_path / "kill-environments"
    sandbox = ScriptSandboxSettings(
        dependency_storage_dir=str(root),
        storage_dir=str(tmp_path / ".run-private" / "tool-sandbox"),
        storage_min_free_bytes=0,
    )
    monkeypatch.setattr("app.services.tools.resources.BASE_DIR", tmp_path)
    script = """
import asyncio, os
from pathlib import Path
from app.core.config import get_config
from app.core.settings import ScriptSandboxSettings
from app.services.tools import script_sandbox
from app.services.tools.environments import _package_network
from app.services.tools.resources import managed_workspace, dependency_root
async def exercise():
    sandbox = ScriptSandboxSettings(
        dependency_storage_dir=os.environ["SCRIPT_DEPENDENCY_STORAGE_DIR"],
        storage_dir=str(Path(os.environ["YPOINT_KILL_ROOT"]) / ".run-private" / "tool-sandbox"),
        storage_min_free_bytes=0,
    )
    if os.environ["YPOINT_KILL_PREPARATION"] == "1":
        with managed_workspace(dependency_root(sandbox), "build-", 60, settings=sandbox):
            async with _package_network(get_config().SCRIPT_SANDBOX_IMAGE, settings=sandbox):
                print("READY", flush=True)
                await asyncio.Event().wait()
    else:
        await script_sandbox.run_script("python", "import time; time.sleep(60)", {}, 60, settings=sandbox)
asyncio.run(exercise())
"""
    env = {
        **os.environ,
        "SCRIPT_DEPENDENCY_STORAGE_DIR": str(root),
        "YPOINT_KILL_ROOT": str(tmp_path),
        "YPOINT_KILL_PREPARATION": "1" if preparation else "0",
    }
    process = subprocess.Popen([sys.executable, "-c", script], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    scope = resource_scope(sandbox)
    filters = ["--filter", "label=y-point.managed=tool", "--filter", f"label=y-point.scope={scope}"]

    def docker(*arguments):
        return subprocess.check_output(["docker", *arguments, *filters], text=True).split()

    async def exercise():
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            containers = docker("ps", "-q")
            if containers:
                break
            assert process.poll() is None, f"资源宿主提前退出: {process.stderr.read().decode(errors='replace')}"
            await asyncio.sleep(0.1)
        else:
            pytest.fail("未观察到本测试容器启动")
        if preparation:
            output = await asyncio.wait_for(asyncio.to_thread(process.stdout.readline), timeout=10)
            assert output.strip() == b"READY"
        process.kill()
        await asyncio.to_thread(process.wait, timeout=10)
        assert docker("ps", "-q"), "强杀后应存在待核对的容器"
        now = time.time()
        monkeypatch.setattr("app.services.tools.resources.time.time", lambda: now + 1000)
        async with _database(tmp_path) as sessions:
            result = await prune_tool_resources(sessions, settings=sandbox)
            assert result["containers"] == 1
            assert result["networks"] == (1 if preparation else 0)
            assert result["directories"] == 1
            assert docker("ps", "-aq") == [] and docker("network", "ls", "-q") == []

    try:
        asyncio.run(exercise())
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=10)
        for identifier in docker("ps", "-aq"):
            subprocess.run(["docker", "rm", "-f", identifier], capture_output=True)
        for identifier in docker("network", "ls", "-q"):
            subprocess.run(["docker", "network", "rm", identifier], capture_output=True)


@pytest.mark.parametrize("endpoint", ["https://mcp.example.com/mcp", "http://mcp.example.com:8080/mcp"])
def test_mcp_sdk_authenticated_discovery_rotation_and_failures(tmp_path: Path, monkeypatch, endpoint: str) -> None:
    """真实 MCP SDK 经 HTTP 协议验证有效、失效、轮换凭据及限流，并保持 API 错误脱敏。"""
    from mcp.server.fastmcp import FastMCP
    from mcp.server.transport_security import TransportSecuritySettings
    from mcp.types import ToolAnnotations
    from starlette.responses import PlainTextResponse

    import app.services.mcp.tools as mcp_tools

    server = FastMCP(
        "governance-auth",
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def double(value: int) -> int:
        """读取整数并返回两倍，供正式 SDK 完成发现及调用。"""
        return value * 2

    application = server.streamable_http_app()
    accepted_token = "m51-old-test-token"
    limited = False
    received_tokens = []

    async def authenticated(scope, receive, send):
        """在 SDK 服务前模拟真实 Bearer 鉴权及远端 429，拒绝正文包含敏感内容。"""
        token = dict(scope["headers"]).get(b"authorization", b"").decode()
        received_tokens.append(token)
        if token != f"Bearer {accepted_token}":
            response = PlainTextResponse(f"invalid credential: {token}", status_code=401)
            await response(scope, receive, send)
        elif limited:
            response = PlainTextResponse(f"limited credential: {token}", status_code=429)
            await response(scope, receive, send)
        else:
            await application(scope, receive, send)

    def initialize_transport(self, host, address, *, scheme="https", port=None, **_kwargs):
        """只将最底层网络换为进程内 HTTP，上层限额及 SDK 协议保持正式实现。"""
        self.host = host
        self.scheme = scheme
        self.port = port or (80 if scheme == "http" else 443)
        self.address = address
        self.received = 0
        self.max_bytes = get_config().MCP_RESPONSE_MAX_BYTES
        self.transport = httpx.ASGITransport(app=authenticated)

    monkeypatch.setattr("app.services.mcp.outbound_policy.resolve_mcp_endpoint", lambda url, **_kwargs: "1.1.1.1")
    monkeypatch.setattr(_PinnedMcpTransport, "__init__", initialize_transport)

    async def exercise():
        """轮换连接凭据，核对正式连接发现路由及调用结果。"""
        nonlocal accepted_token, limited
        from app.core.credentials import encrypt_credentials

        class InlinePool:
            async def invoke(self, factory, operation, **_):
                async with factory() as session:
                    return await operation(session)

        async def handle_result(payload):
            return json.dumps(payload, ensure_ascii=False)

        async with server.session_manager.run(), _database(tmp_path) as sessions, _http_platform(sessions) as (client, headers):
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
                """通过连接接口轮换凭据并执行正式鉴权发现。"""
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
            result = await mcp_tools.invoke_mcp_tool(
                config,
                "double",
                {
                    "value": 21,
                },
                encrypt_credentials(accepted_token, {}),
                5,
                remote["input_schema"],
                expected_read_only=True,
                session_pool=InlinePool(),
                session_identity={"run_id": "m51-gov-test"},
                result_handler=handle_result,
            )
            assert "42" in result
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

    asyncio.run(exercise())
