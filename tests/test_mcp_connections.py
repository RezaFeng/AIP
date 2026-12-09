import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
import socket

from cryptography.fernet import Fernet
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.api.v1 import mcp_connections as mcp_api
from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, RunMcpTool
from app.models.run import AgentRun
from app.services.mcp.bindings import load_run_mcp_tool
from app.services.runs.lifecycle import create_run


@asynccontextmanager
async def _db(path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@asynccontextmanager
async def _fastmcp(server: FastMCP):
    port = _free_port()
    app = server.streamable_http_app()
    http_server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    task = asyncio.create_task(http_server.serve())
    try:
        while not http_server.started:
            if task.done():
                await task
            await asyncio.sleep(0.02)
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        http_server.should_exit = True
        await task


def _api(sessions, actor_box: dict[str, Admin]) -> FastAPI:
    api = FastAPI()
    register_exception_handlers(api, debug=True)
    api.include_router(mcp_api.router, prefix="/api/v1")

    async def override_db():
        async with sessions() as db:
            yield db

    api.dependency_overrides[get_db_session] = override_db
    api.dependency_overrides[get_current_admin] = lambda: actor_box["actor"]
    return api


def test_mcp_connection_crud_headers_auth_and_sync_lifecycle(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())

    async def exercise() -> None:
        server = FastMCP(
            "conn-lifecycle",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="ping", annotations=ToolAnnotations(readOnlyHint=True))
        async def ping() -> str:
            return "pong"

        @server.tool(name="write_doc", annotations=ToolAnnotations(readOnlyHint=False))
        async def write_doc(title: str) -> str:
            return title

        async with _fastmcp(server) as url, _db(tmp_path / "conn.db") as sessions:
            async with sessions.begin() as db:
                owner = Admin(id=1, username="conn-owner", password="x", role="user")
                db.add(owner)
            api = _api(sessions, {"actor": owner})

            async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
                created = await client.post(
                    "/api/v1/mcp-connections",
                    json={
                        "name": "docs",
                        "transport": "streamable_http",
                        "url": url,
                        "auth_type": "api_key",
                        "api_key_header": "X-Custom-Key",
                        "api_key": "secret-key-123",
                        "headers": {"X-Tenant": "acme"},
                        "sensitive_headers": {"X-Internal": "top-secret"},
                        "approval_mode": "writes",
                        "share_credentials": False,
                        "enabled": True,
                    },
                )
                assert created.status_code == 201, created.text
                data = created.json()["data"]
                conn_id = data["id"]
                assert data["has_credentials"] is True
                assert data["header_names"] == ["x-tenant"]
                assert data["sensitive_header_names"] == ["x-internal"]
                assert "secret-key-123" not in created.text
                assert "top-secret" not in created.text

                conflict = await client.put(
                    f"/api/v1/mcp-connections/{conn_id}",
                    json={
                        "name": "docs",
                        "transport": "streamable_http",
                        "url": url,
                        "expected_version": 99,
                    },
                )
                assert conflict.status_code == 409

                bad_headers = await client.put(
                    f"/api/v1/mcp-connections/{conn_id}",
                    json={
                        "name": "docs",
                        "transport": "streamable_http",
                        "url": url,
                        "headers": {"X-Dup": "1"},
                        "sensitive_headers": {"x-dup": "2"},
                        "expected_version": 1,
                    },
                )
                assert bad_headers.status_code == 400

                discovered = await client.post(f"/api/v1/mcp-connections/{conn_id}/discover")
                assert discovered.status_code == 200, discovered.text
                assert sorted(item["name"] for item in discovered.json()["data"]) == ["ping", "write_doc"]

                synced = await client.post(f"/api/v1/mcp-connections/{conn_id}/sync")
                assert synced.status_code == 200, synced.text
                sync_data = synced.json()["data"]
                assert sync_data["total"] == 2 and sync_data["added"] == 2
                effects = {item["remote_name"]: item["effect"] for item in sync_data["tools"]}
                assert effects == {"ping": "read", "write_doc": "write"}

                updated = await client.put(
                    f"/api/v1/mcp-connections/{conn_id}",
                    json={
                        "name": "docs",
                        "transport": "streamable_http",
                        "url": url,
                        "auth_type": "none",
                        "clear_credentials": True,
                        "expected_version": 1,
                    },
                )
                assert updated.status_code == 200, updated.text
                assert updated.json()["data"]["has_credentials"] is False
                assert updated.json()["data"]["version"] == 2

                async with sessions.begin() as db:
                    run = await create_run(db, 1, input_text="active")
                    db.add(
                        RunMcpTool(
                            run_id=run.id,
                            connection_id=conn_id,
                            remote_name="ping",
                            display_name="docs · ping",
                            description="",
                            input_schema={"type": "object"},
                            annotations={},
                            effect="read",
                        )
                    )
                    run_id = run.id

                deleted = await client.delete(f"/api/v1/mcp-connections/{conn_id}")
                assert deleted.status_code == 200

                async with sessions() as db:
                    conn_row = await db.get(McpConnection, conn_id)
                    assert conn_row is not None and conn_row.is_deleted == conn_id and conn_row.enabled is False
                    run_row = await db.get(AgentRun, run_id)
                    assert run_row is not None and run_row.state == "cancelled"

    asyncio.run(exercise())


def test_mcp_stdio_retired_and_entry_url_validation(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with _db(tmp_path / "mcp-policy.db") as sessions:
            async with sessions.begin() as db:
                owner = Admin(id=1, username="mcp-owner", password="x", role="user")
                db.add(owner)
            api = _api(sessions, {"actor": owner})

            async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
                profiles = await client.get("/api/v1/mcp-connections/stdio-profiles")
                assert profiles.status_code in (404, 405)

                intranet_ok = await client.post(
                    "/api/v1/mcp-connections",
                    json={"name": "intranet", "transport": "streamable_http", "url": "http://127.0.0.1:9000/mcp"},
                )
                assert intranet_ok.status_code == 201, intranet_ok.text

                bad_scheme = await client.post(
                    "/api/v1/mcp-connections",
                    json={"name": "ftp", "transport": "streamable_http", "url": "ftp://example.com/mcp"},
                )
                assert bad_scheme.status_code in (400, 422)

                embedded_creds = await client.post(
                    "/api/v1/mcp-connections",
                    json={"name": "creds", "transport": "streamable_http", "url": "http://user:pass@example.com/mcp"},
                )
                assert embedded_creds.status_code in (400, 422)

                rejected_stdio = await client.post(
                    "/api/v1/mcp-connections",
                    json={
                        "name": "s1",
                        "transport": "stdio",
                        "url": "https://example.com/mcp",
                    },
                )
                assert rejected_stdio.status_code in (400, 422)

    asyncio.run(exercise())


def test_mcp_sync_tightening_and_removal_cancels_active_runs_and_blocks_live_load(tmp_path: Path) -> None:
    async def exercise() -> None:
        server1 = FastMCP(
            "sync-v1",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server1.tool(name="check_order", annotations=ToolAnnotations(readOnlyHint=True))
        async def check_order_v1() -> str:
            return "ok"

        @server1.tool(name="legacy_tool", annotations=ToolAnnotations(readOnlyHint=True))
        async def legacy_tool_v1() -> str:
            return "old"

        server2 = FastMCP(
            "sync-v2",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server2.tool(name="check_order", annotations=ToolAnnotations(readOnlyHint=False))
        async def check_order_v2() -> str:
            return "mutated"

        async with _fastmcp(server1) as url1, _fastmcp(server2) as url2, _db(tmp_path / "sync-tighten.db") as sessions:
            async with sessions.begin() as db:
                owner = Admin(id=1, username="sync-owner", password="x", role="user")
                db.add(owner)
            api = _api(sessions, {"actor": owner})

            async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
                created = await client.post(
                    "/api/v1/mcp-connections",
                    json={"name": "orders", "transport": "streamable_http", "url": url1, "approval_mode": "writes"},
                )
                assert created.status_code == 201, created.text
                conn_id = created.json()["data"]["id"]

                first_sync = await client.post(f"/api/v1/mcp-connections/{conn_id}/sync")
                assert first_sync.status_code == 200, first_sync.text
                tool_ids = {item["remote_name"]: item["id"] for item in first_sync.json()["data"]["tools"]}

                async with sessions.begin() as db:
                    run_tightened = await create_run(db, 1, input_text="read order")
                    db.add(
                        RunMcpTool(
                            run_id=run_tightened.id,
                            connection_id=conn_id,
                            connection_tool_id=tool_ids["check_order"],
                            remote_name="check_order",
                            display_name="orders · check_order",
                            description="",
                            input_schema={"type": "object"},
                            annotations={"readOnlyHint": True},
                            effect="read",
                            requires_approval=False,
                            approval_policy={"mode": "writes", "requires_approval": False},
                        )
                    )
                    run_removed = await create_run(db, 1, input_text="legacy")
                    db.add(
                        RunMcpTool(
                            run_id=run_removed.id,
                            connection_id=conn_id,
                            connection_tool_id=tool_ids["legacy_tool"],
                            remote_name="legacy_tool",
                            display_name="orders · legacy_tool",
                            description="",
                            input_schema={"type": "object"},
                            annotations={"readOnlyHint": True},
                            effect="read",
                            requires_approval=False,
                            approval_policy={"mode": "writes", "requires_approval": False},
                        )
                    )
                    tightened_id = run_tightened.id
                    removed_id = run_removed.id

                async with sessions.begin() as db:
                    conn = await db.get(McpConnection, conn_id)
                    conn.config = {**conn.config, "url": url2}

                second_sync = await client.post(f"/api/v1/mcp-connections/{conn_id}/sync")
                assert second_sync.status_code == 200, second_sync.text

                async with sessions() as db:
                    r1 = await db.get(AgentRun, tightened_id)
                    r2 = await db.get(AgentRun, removed_id)
                    assert r1 is not None and r1.state == "cancelled"
                    assert r2 is not None and r2.state == "cancelled"
                    with pytest.raises(CustomException):
                        await load_run_mcp_tool(db, tightened_id, 1, conn_id, "check_order")
                    with pytest.raises(CustomException):
                        await load_run_mcp_tool(db, removed_id, 1, conn_id, "legacy_tool")

    asyncio.run(exercise())
