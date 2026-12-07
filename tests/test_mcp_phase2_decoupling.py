import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.api.v1 import agents as agents_api, mcp_connections as mcp_api, tools as tools_api
from app.core.config import get_config
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.core.settings import McpSettings
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRunMessage
from app.models.tool import ToolInvocation
from app.services.mcp.agent_binding import load_run_mcp_tools, snapshot_run_mcp_tools
from app.services.mcp.provider import McpToolProvider
from app.services.mcp.sessions import RunMcpSessions
from app.services.runtime.calls import load_run_calls
from app.services.runtime.executor import execute_text_run
from app.services.runtime.manager import claim_run, create_run
from app.services.runtime.worker_tools import make_worker_tool_resolver


@asynccontextmanager
async def _database(path: Path):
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
async def _run_fastmcp(server: FastMCP):
    port = _free_port()
    app = server.streamable_http_app()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    http_server = uvicorn.Server(config)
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


def _build_api_app(sessions, current_user: dict[str, Admin]) -> FastAPI:
    api = FastAPI()
    register_exception_handlers(api, debug=True)
    api.include_router(mcp_api.router, prefix="/api/v1")
    api.include_router(agents_api.router, prefix="/api/v1")
    api.include_router(tools_api.router, prefix="/api/v1")

    async def override_db():
        async with sessions() as db:
            yield db

    async def override_admin():
        return current_user["actor"]

    api.dependency_overrides[get_db_session] = override_db
    api.dependency_overrides[get_current_admin] = override_admin
    return api


def test_migration_099_losslessly_migrates_legacy_mcp_data(tmp_path: Path) -> None:
    db_file = tmp_path / "m099.db"
    env = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(db_file),
    }

    def migrate(*args: str) -> None:
        proc = subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr

    migrate("upgrade", "098")

    def insert_row(conn: sqlite3.Connection, table: str, values: dict) -> None:
        cols = conn.execute(f"PRAGMA table_info({table})").fetchall()
        row = dict(values)
        for _cid, name, col_type, notnull, default, _pk in cols:
            if name in row:
                continue
            if name == "is_deleted":
                row[name] = 0
                continue
            if name == "status":
                row[name] = 1
                continue
            if not notnull or default is not None:
                continue
            if name in ("create_time", "update_time"):
                row[name] = "2026-12-07 10:00:00"
            elif name in ("create_timestamp", "update_timestamp", "token_version"):
                row[name] = 0
            elif name == "is_tourist":
                row[name] = 1
            elif "INT" in (col_type or "").upper() or "BOOL" in (col_type or "").upper():
                row[name] = 0
            else:
                row[name] = ""
        keys = ", ".join(row.keys())
        marks = ", ".join("?" for _ in row)
        conn.execute(f"INSERT INTO {table} ({keys}) VALUES ({marks})", tuple(row.values()))

    with sqlite3.connect(db_file) as conn:
        insert_row(conn, "yp_admin", {"id": 1, "username": "owner", "password": "x", "nickname": "Owner", "role": "user"})
        insert_row(conn, "yp_admin", {"id": 2, "username": "teammate", "password": "x", "nickname": "Teammate", "role": "user"})
        insert_row(
            conn,
            "yp_provider_connection",
            {"id": 1, "name": "p1", "name_key": "p1", "kind": "openai_compatible", "base_url": "http://127.0.0.1", "timeout_seconds": 15, "creator_id": 1},
        )
        insert_row(
            conn,
            "yp_model_catalog",
            {
                "id": 1,
                "provider_id": 1,
                "external_id": "m1",
                "display_name": "M1",
                "capabilities": '["text"]',
                "verified_capabilities": '["text"]',
                "capabilities_verified": 1,
                "is_default": 1,
                "creator_id": 1,
            },
        )
        insert_row(conn, "yp_agent_config", {"id": 10, "owner_id": 1, "name": "General", "system_prompt": "hi", "default_model_id": 1, "enabled": 1})
        insert_row(
            conn,
            "yp_mcp_connection",
            {
                "id": 1,
                "owner_id": 1,
                "name": "browser",
                "version": 1,
                "config": '{"transport":"streamable_http","url":"http://127.0.0.1:8000/mcp"}',
                "enabled": 1,
                "approval_mode": "writes",
            },
        )
        insert_row(
            conn,
            "yp_user_tool",
            {
                "id": 101,
                "owner_id": 1,
                "name": "browser_status",
                "display_name": "browser_status",
                "description": "Get status",
                "kind": "mcp",
                "visibility": "private",
                "enabled": 1,
                "current_version": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool",
            {
                "id": 102,
                "owner_id": 1,
                "name": "browser_tabs",
                "display_name": "browser_tabs",
                "description": "List tabs",
                "kind": "mcp",
                "visibility": "private",
                "enabled": 1,
                "current_version": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool",
            {
                "id": 103,
                "owner_id": 1,
                "name": "my_script",
                "display_name": "my_script",
                "description": "Run python",
                "kind": "script",
                "visibility": "private",
                "enabled": 1,
                "current_version": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool_version",
            {
                "id": 1,
                "tool_id": 101,
                "version": 1,
                "content_hash": "h1",
                "input_schema": '{"type":"object","properties":{}}',
                "mcp_connection_id": 1,
                "mcp_tool_name": "browser_status",
                "mcp_annotations": '{"readOnlyHint":true}',
                "effect": "read",
                "effect_source": "remote_read",
                "approval_mode": "inherit",
                "recovery_policy": "safe",
                "verified": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool_version",
            {
                "id": 2,
                "tool_id": 102,
                "version": 1,
                "content_hash": "h2",
                "input_schema": '{"type":"object","properties":{}}',
                "mcp_connection_id": 1,
                "mcp_tool_name": "browser_tabs",
                "mcp_annotations": "{}",
                "effect": "write",
                "effect_source": "unknown",
                "approval_mode": "inherit",
                "recovery_policy": "manual",
                "verified": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool_version",
            {
                "id": 3,
                "tool_id": 103,
                "version": 1,
                "content_hash": "h3",
                "input_schema": '{"type":"object","properties":{}}',
                "effect": "write",
                "effect_source": "unknown",
                "approval_mode": "inherit",
                "recovery_policy": "manual",
                "verified": 1,
            },
        )
        insert_row(conn, "yp_agent_mcp_tool", {"id": 1, "agent_id": 10, "connection_id": 1, "tool_id": 101, "tool_version": 1})
        insert_row(conn, "yp_agent_mcp_tool", {"id": 2, "agent_id": 10, "connection_id": 1, "tool_id": 102, "tool_version": 1})
        insert_row(conn, "yp_mcp_connection_share", {"id": 1, "connection_id": 1, "user_id": 2, "version": 1, "tool_ids": "[101]", "allow_credentials": 1})
        conn.commit()

    migrate("upgrade", "099")

    with sqlite3.connect(db_file) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "yp_mcp_connection_tool" in tables
        assert "yp_agent_mcp_connection" in tables
        assert "yp_run_mcp_tool" in tables
        assert "yp_agent_mcp_tool" not in tables
        assert "yp_mcp_operation" not in tables

        catalog_rows = conn.execute(
            "SELECT connection_id, remote_name, effect, enabled FROM yp_mcp_connection_tool ORDER BY remote_name"
        ).fetchall()
        assert catalog_rows == [(1, "browser_status", "read", 1), (1, "browser_tabs", "write", 1)]

        bindings = conn.execute(
            "SELECT agent_id, connection_id, selection_mode, allowed_tool_names, approval_mode FROM yp_agent_mcp_connection"
        ).fetchall()
        assert len(bindings) == 1
        assert bindings[0][0] == 10
        assert bindings[0][1] == 1
        assert bindings[0][2] == "selected"
        assert sorted(json.loads(bindings[0][3])) == ["browser_status", "browser_tabs"]
        assert bindings[0][4] == "inherit"

        shares = conn.execute(
            "SELECT connection_id, user_id, selection_mode, allowed_tool_names, allow_credentials FROM yp_mcp_connection_share"
        ).fetchall()
        assert shares == [(1, 2, "selected", '["browser_status"]', 1)]

        remaining_tools = conn.execute("SELECT id, kind FROM yp_user_tool").fetchall()
        assert remaining_tools == [(103, "script")]


def test_sync_agent_binding_sharing_and_e2e_execution(tmp_path: Path, monkeypatch) -> None:
    async def exercise() -> None:
        server = FastMCP(
            "phase2-e2e",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="browser_status", annotations=ToolAnnotations(readOnlyHint=True))
        async def browser_status() -> str:
            return json.dumps({"status": "connected", "tabs": 2})

        @server.tool(name="browser_navigate", annotations=ToolAnnotations(readOnlyHint=False))
        async def browser_navigate(url: str) -> str:
            return json.dumps({"navigated": url})

        cfg = get_config()
        monkeypatch.setattr(cfg, "MCP_ALLOW_PRIVATE_NETWORKS", True)

        async with _run_fastmcp(server) as url:
            async with _database(tmp_path / "phase2.db") as sessions:
                async with sessions() as db:
                    owner = Admin(id=1, username="owner", password="x", nickname="Owner")
                    teammate = Admin(id=2, username="teammate", password="x", nickname="Teammate")
                    provider = ProviderConnection(
                        id=1,
                        name="p1",
                        name_key="p1",
                        kind="openai_compatible",
                        base_url="http://127.0.0.1",
                        creator_id=1,
                    )
                    model = ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="m1",
                        display_name="M1",
                        capabilities=["text", "tools"],
                        verified_capabilities=["text", "tools"],
                        capabilities_verified=True,
                        is_default=True,
                        creator_id=1,
                    )
                    db.add_all([owner, teammate, provider, model])
                    await db.commit()

                current_user = {"actor": owner}
                api = _build_api_app(sessions, current_user)
                transport = ASGITransport(app=api)

                async with AsyncClient(transport=transport, base_url="http://test") as client:
                    bad_tool = await client.post(
                        "/api/v1/tools",
                        json={"display_name": "bad", "description": "x", "kind": "mcp"},
                    )
                    assert bad_tool.status_code == 400

                    created = await client.post(
                        "/api/v1/mcp-connections",
                        json={
                            "name": "browser",
                            "transport": "streamable_http",
                            "url": url,
                            "auth_type": "none",
                            "enabled": True,
                            "approval_mode": "never",
                            "share_credentials": False,
                        },
                    )
                    assert created.status_code == 201, created.text
                    conn_id = created.json()["data"]["id"]

                    synced = await client.post(f"/api/v1/mcp-connections/{conn_id}/sync")
                    assert synced.status_code == 200, synced.text
                    sync_data = synced.json()["data"]
                    assert sync_data["total"] == 2
                    assert sync_data["added"] == 2
                    assert sorted(t["remote_name"] for t in sync_data["tools"]) == ["browser_navigate", "browser_status"]

                    listed = await client.get("/api/v1/mcp-connections")
                    assert listed.status_code == 200
                    assert len(listed.json()["data"][0]["tools"]) == 2

                    agent_all = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "All Tools Agent",
                            "system_prompt": "Use tools",
                            "default_model_id": 1,
                            "mcp_connections": [{"connection_id": conn_id}],
                        },
                    )
                    assert agent_all.status_code == 201, agent_all.text
                    agent_all_data = agent_all.json()["data"]
                    assert agent_all_data["mcp_connections"] == [
                        {
                            "connection_id": conn_id,
                            "selection_mode": "all",
                            "allowed_tool_names": [],
                            "approval_mode": "inherit",
                        }
                    ]

                    share_resp = await client.put(
                        f"/api/v1/mcp-connections/{conn_id}/shares/2",
                        json={
                            "expected_version": 0,
                            "selection_mode": "selected",
                            "allowed_tool_names": ["browser_status"],
                            "allow_credentials": False,
                        },
                    )
                    assert share_resp.status_code == 200, share_resp.text
                    assert share_resp.json()["data"]["selection_mode"] == "selected"
                    assert share_resp.json()["data"]["allowed_tool_names"] == ["browser_status"]

                    current_user["actor"] = teammate
                    teammate_catalog = await client.get("/api/v1/mcp-connections/catalog")
                    assert teammate_catalog.status_code == 200
                    assert [t["remote_name"] for t in teammate_catalog.json()["data"][0]["tools"]] == ["browser_status"]

                    teammate_agent = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "Teammate Agent",
                            "system_prompt": "Use shared",
                            "default_model_id": 1,
                            "mcp_connections": [
                                {
                                    "connection_id": conn_id,
                                    "selection_mode": "all",
                                    "allowed_tool_names": [],
                                    "approval_mode": "inherit",
                                }
                            ],
                        },
                    )
                    assert teammate_agent.status_code == 201, teammate_agent.text
                    teammate_agent_id = teammate_agent.json()["data"]["id"]

                async with sessions() as db:
                    teammate_run = await create_run(db, 2, agent_id=teammate_agent_id, input_text="status")
                    await snapshot_run_mcp_tools(db, teammate_run.id, teammate_agent_id, 2, settings=cfg.to_mcp_settings())
                    await db.commit()
                    snapped = await load_run_mcp_tools(db, teammate_run.id, 2)
                    assert [item[0].remote_name for item in snapped] == ["browser_status"]

                agent_all_id = agent_all_data["id"]
                async with sessions() as db:
                    run = await create_run(db, 1, agent_id=agent_all_id, input_text="check browser")
                    await snapshot_run_mcp_tools(db, run.id, agent_all_id, 1, settings=cfg.to_mcp_settings())
                    await db.commit()
                    await claim_run(db, run.id)

                class _FakeToolLlm(FakeMessagesListChatModel):
                    def bind_tools(self, tools, **kwargs):
                        return self

                fake_llm = _FakeToolLlm(
                    responses=[
                        AIMessage(
                            content="",
                            tool_calls=[
                                {
                                    "name": f"mcp_{conn_id}_browser_status",
                                    "args": {},
                                    "id": "call_p2_1",
                                    "type": "tool_call",
                                }
                            ],
                        ),
                        AIMessage(content="Browser is connected with 2 tabs."),
                    ]
                )
                mcp_settings = McpSettings(secret_key="test-secret-key", allow_private_networks=True)
                pool = RunMcpSessions(settings=mcp_settings)
                mcp_provider = McpToolProvider(pool, settings=mcp_settings)
                resolver = make_worker_tool_resolver(sessions, mcp_provider=mcp_provider, settings=cfg.to_app_settings())
                try:
                    finished = await execute_text_run(
                        sessions,
                        run.id,
                        fake_llm,
                        tmp_path / "phase2_ckpt.db",
                        resolve_tools=resolver,
                    )
                    assert finished.state == "completed"
                finally:
                    await pool.aclose()

                async with sessions() as db:
                    messages = (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id))).all()
                    assert any(msg.role == "assistant" and "connected" in (msg.content or "") for msg in messages)
                    invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id))).all()
                    assert len(invocations) == 1
                    assert invocations[0].tool_id is None
                    assert invocations[0].mcp_connection_id == conn_id
                    assert invocations[0].mcp_tool_name == "browser_status"
                    calls = await load_run_calls(db, 1, [run.id])
                    mcp_calls = [item for item in calls.get(run.id, []) if item.kind == "mcp"]
                    assert len(mcp_calls) == 1
                    assert mcp_calls[0].status == "succeeded"

                current_user["actor"] = owner
                async with AsyncClient(transport=transport, base_url="http://test") as client:
                    agent_selected = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "Selected Whitelist Agent",
                            "system_prompt": "Only status",
                            "default_model_id": 1,
                            "mcp_connections": [
                                {
                                    "connection_id": conn_id,
                                    "selection_mode": "selected",
                                    "allowed_tool_names": ["browser_status"],
                                    "approval_mode": "always",
                                }
                            ],
                        },
                    )
                    assert agent_selected.status_code == 201, agent_selected.text
                    selected_agent_id = agent_selected.json()["data"]["id"]

                async with sessions() as db:
                    wl_run = await create_run(db, 1, agent_id=selected_agent_id, input_text="status only")
                    await snapshot_run_mcp_tools(db, wl_run.id, selected_agent_id, 1, settings=cfg.to_mcp_settings())
                    await db.commit()
                    wl_snapped = await load_run_mcp_tools(db, wl_run.id, 1)
                    assert [item[0].remote_name for item in wl_snapped] == ["browser_status"]
                    assert wl_snapped[0][0].requires_approval is True

    asyncio.run(exercise())
