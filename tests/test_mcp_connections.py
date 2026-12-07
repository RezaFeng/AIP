import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
import socket

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.api.v1 import mcp_connections as mcp_api
from app.core.config import get_config
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, RunMcpTool
from app.models.run import AgentRun
from app.services.runtime.manager import create_run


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
    async def exercise() -> None:
        cfg = get_config()
        monkeypatch.setattr(cfg, "MCP_ALLOW_PRIVATE_NETWORKS", True)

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


def test_mcp_stdio_profiles_and_private_network_policy(tmp_path: Path, monkeypatch) -> None:
    async def exercise() -> None:
        cfg = get_config()
        monkeypatch.setattr(cfg, "MCP_ALLOW_PRIVATE_NETWORKS", False)
        monkeypatch.setattr(cfg, "MCP_ALLOWED_PRIVATE_CIDRS", [])
        monkeypatch.setattr(
            cfg,
            "MCP_STDIO_PROFILES",
            {"local_docs": {"image": f"mcp-docs@sha256:{'a' * 64}", "command": ["python", "-m", "docs"], "env_keys": ["API_KEY"]}},
        )

        async with _db(tmp_path / "stdio.db") as sessions:
            async with sessions.begin() as db:
                owner = Admin(id=1, username="stdio-owner", password="x", role="user")
                db.add(owner)
            api = _api(sessions, {"actor": owner})

            async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
                profiles = await client.get("/api/v1/mcp-connections/stdio-profiles")
                assert profiles.status_code == 200
                assert profiles.json()["data"] == [{"name": "local_docs", "env_keys": ["API_KEY"]}]

                denied = await client.post(
                    "/api/v1/mcp-connections",
                    json={"name": "priv", "transport": "streamable_http", "url": "http://127.0.0.1:9000/mcp"},
                )
                assert denied.status_code == 400

                bad_env = await client.post(
                    "/api/v1/mcp-connections",
                    json={
                        "name": "s1",
                        "transport": "stdio",
                        "stdio_profile": "local_docs",
                        "env": {"DISALLOWED_KEY": "v"},
                    },
                )
                assert bad_env.status_code == 400

                ok_stdio = await client.post(
                    "/api/v1/mcp-connections",
                    json={
                        "name": "s1",
                        "transport": "stdio",
                        "stdio_profile": "local_docs",
                        "args": ["--readonly"],
                        "env": {"API_KEY": "secret-env-val"},
                    },
                )
                assert ok_stdio.status_code == 201, ok_stdio.text
                assert ok_stdio.json()["data"]["has_credentials"] is True
                assert "secret-env-val" not in ok_stdio.text

    asyncio.run(exercise())
