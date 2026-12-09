# -*- coding: utf-8 -*-
"""验证 MCP Streamable HTTP 协议覆盖、官方 SDK 边界与全链路端到端调用。"""

import ast
import asyncio
import base64
import json
import os
import pytest
import sqlite3
import subprocess
import sys
import time
import uvicorn
from cryptography.fernet import Fernet
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ImageContent, TextContent, ToolAnnotations
from pathlib import Path
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.api.v1 import agents as agents_api, mcp_connections as mcp_api
from app.core.config import get_config
from app.core.enums.run import InterruptDecision, RunEventType, RunState
from app.core.enums.tool import ToolEffect
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.core.settings import McpSettings
from app.db.session import get_db_session
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent
from app.models.tool import ToolInvocation
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name, snapshot_run_mcp_tools
from app.services.mcp.client import _McpClientSession, call_mcp_tool, discover_mcp_tools, resolve_auth_material
from app.services.mcp.connections import sync_connection_tools
from app.services.mcp.tool_source import create_worker_mcp_tool_source, deliver_mcp_call_result
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import claim_run, create_run
from app.services.runs.streaming.ag_ui import load_projection
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import RemoteToolError
from app.services.tools.registry import ToolContext
from tests.mcp._helpers import empty_db as _db, free_port as _free_port, serve_fastmcp as _serve_fastmcp
from tests.support.paths import REPO_ROOT


# ── test_mcp_protocol_coverage ──

def test_run_mcp_session_lease_removed_and_output_schema_persisted(tmp_path: Path) -> None:
    import importlib
    from app import models as app_models

    assert not hasattr(app_models, "RunMcpSessionLease")
    assert not hasattr(app_models, "RunMcpResource")
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("app.models.run_mcp_resource")
    assert "output_schema" in McpConnectionTool.__table__.columns
    assert "output_schema" in RunMcpTool.__table__.columns

    database = tmp_path / "087_098.db"
    environment = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(database),
    }

    def migrate(*arguments: str):
        result = subprocess.run(
            [sys.executable, "-m", "alembic", *arguments],
            cwd=REPO_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return result

    migrate("upgrade", "087")
    with sqlite3.connect(database) as db:
        cols = {item[1] for item in db.execute("PRAGMA table_info(yp_user_tool_version)").fetchall()}
        assert "output_schema" in cols
    migrate("upgrade", "head")
    with sqlite3.connect(database) as db:
        tables = {item[0] for item in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "yp_run_mcp_session_lease" not in tables
        run_cols = {item[1] for item in db.execute("PRAGMA table_info(yp_agent_run)").fetchall()}
        assert "mcp_worker_id" not in run_cols
        assert "mcp_owner_expires_at" not in run_cols
    migrate("check")


def test_mcp_client_session_disables_hidden_sdk_list_tools_validation() -> None:
    async def exercise() -> None:
        session = _McpClientSession.__new__(_McpClientSession)

        async def fail_list_tools(*_args, **_kwargs):
            raise AssertionError("SDK must not trigger hidden list_tools during call_tool")

        session.list_tools = fail_list_tools
        result = CallToolResult(content=[TextContent(type="text", text="ok")], structuredContent={"bad": True}, isError=False)
        assert await session._validate_tool_result("any_tool", result) is None

    asyncio.run(exercise())


def test_mcp_output_schema_discovery_persistence_validation_and_delivery(tmp_path: Path) -> None:
    class StructuredReply(BaseModel):
        status: str
        count: int

    server = FastMCP(
        "output-schema-srv",
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def check_order(order_id: str) -> StructuredReply:
        return StructuredReply(status="paid", count=2)

    async def exercise() -> None:
        async with _serve_fastmcp(server) as url:
            config = {"transport": "streamable_http", "url": url}
            auth = resolve_auth_material(config, None)
            tools = await discover_mcp_tools(config)
            assert len(tools) == 1
            remote = tools[0]
            assert isinstance(remote.get("output_schema"), dict)
            assert remote["output_schema"]["type"] == "object"
            assert set(remote["output_schema"]["required"]) == {"status", "count"}

            engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'preview.db'}")
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            try:
                async with engine.begin() as conn:
                    await conn.run_sync(Base.metadata.create_all)
                ctx = ToolContext(sessions, "run-out", 1, "lease-1", settings=get_config().to_app_settings())

                raw = await call_mcp_tool(auth, "check_order", {"order_id": "O-1"}, 10, expected_read_only=True)
                delivered = json.loads(
                    await deliver_mcp_call_result(
                        raw,
                        ctx,
                        tool_name="check_order",
                        secrets=(),
                        expected_read_only=True,
                        expected_output_schema=remote["output_schema"],
                    )
                )
                assert delivered == {"status": "paid", "count": 2}

                bad_result = CallToolResult(
                    content=[TextContent(type="text", text="raw-fallback")],
                    structuredContent={"status": "paid"},
                    isError=False,
                )
                with pytest.raises(RemoteToolError) as read_err:
                    await deliver_mcp_call_result(
                        bad_result,
                        ctx,
                        tool_name="check_order",
                        secrets=(),
                        expected_read_only=True,
                        expected_output_schema=remote["output_schema"],
                    )
                err_payload = json.loads(str(read_err.value))
                assert err_payload["error"] == "invalid_output_schema"
                assert err_payload["retryable"] is True
                assert err_payload["issues"]

                write_payload = json.loads(
                    await deliver_mcp_call_result(
                        bad_result,
                        ctx,
                        tool_name="check_order",
                        secrets=(),
                        expected_read_only=False,
                        expected_output_schema=remote["output_schema"],
                    )
                )
                assert write_payload["data"] == {"status": "paid"}
                assert write_payload["output_schema_valid"] is False
                assert write_payload["output_schema_issues"]
                assert "不要重复写操作" in write_payload["output_schema_notice"]

                async with sessions.begin() as db:
                    db.add(Admin(id=1, username="sync-owner", password="unused", role="user", status=1, is_deleted=0))
                    conn_row = McpConnection(id=1, owner_id=1, name="c1", version=1, config=config, enabled=True, share_credentials=False)
                    db.add(conn_row)
                    await db.flush()
                    first_sync = await sync_connection_tools(db, conn_row, [remote])
                    assert first_sync["added"] == 1
                    changed_remote = [{**remote, "output_schema": {**remote["output_schema"], "required": ["status"]}}]
                    second_sync = await sync_connection_tools(db, conn_row, changed_remote)
                    assert second_sync["updated"] == 1
                    assert second_sync["tools"][0]["output_schema"]["required"] == ["status"]
            finally:
                await engine.dispose()

    asyncio.run(exercise())


def test_mcp_progress_callback_throttles_sanitizes_emits_ag_ui_and_preserves_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    server = FastMCP(
        "progress-srv",
        stateless_http=True,
        json_response=False,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def long_job(mode: str, ctx: Context) -> str:
        if mode == "fast":
            for index in range(1, 6):
                await ctx.report_progress(progress=float(index), total=5.0, message=f"Bearer secret-tok step-{index} " + ("x" * 300))
            return "done"
        for index in range(1, 20):
            await ctx.report_progress(progress=float(index), total=20.0, message=f"tick-{index}")
            await asyncio.sleep(0.05)
        return "unreachable"

    class ProgressModel(FakeMessagesListChatModel):
        def bind_tools(self, tools, *, tool_choice=None, **kwargs):
            return self

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'progress.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with _serve_fastmcp(server) as url:
                config = {"transport": "streamable_http", "url": url}
                auth = resolve_auth_material(config, None)
                remote = (await discover_mcp_tools(config))[0]
                async with sessions.begin() as db:
                    db.add(Admin(id=1, username="prog-owner", password="unused", role="user", status=1, is_deleted=0))
                    db.add(McpConnection(id=1, owner_id=1, name="prog-conn", version=1, config=config, enabled=True, share_credentials=False))
                    db.add(
                        McpConnectionTool(
                            id=1,
                            connection_id=1,
                            remote_name="long_job",
                            description="long job",
                            input_schema=remote["input_schema"],
                            output_schema=remote.get("output_schema"),
                            annotations={"readOnlyHint": True},
                            effect=ToolEffect.READ,
                            enabled=True,
                        )
                    )
                    run_fast = await create_run(db, 1, input_text="fast")
                    db.add(
                        RunMcpTool(
                            run_id=run_fast.id,
                            connection_id=1,
                            connection_tool_id=1,
                            remote_name="long_job",
                            display_name="prog-conn · long_job",
                            description="long job",
                            input_schema=remote["input_schema"],
                            output_schema=remote.get("output_schema"),
                            annotations={"readOnlyHint": True},
                            effect=ToolEffect.READ,
                            requires_approval=False,
                            approval_policy={"requires_approval": False},
                        )
                    )

                long_job_name = mcp_model_tool_name(1, "long_job")
                model_fast = ProgressModel(
                    responses=[
                        AIMessage(content="", tool_calls=[{"id": "call-fast", "name": long_job_name, "args": {"mode": "fast"}}]),
                        AIMessage(content="ok"),
                    ]
                )
                done_run = await execute_text_run(
                    sessions,
                    run_fast.id,
                    model_fast,
                    tmp_path / "ckpt.db",
                    resolve_tools=make_worker_tool_resolver(sessions),
                    lease_seconds=10,
                    poll_seconds=0.05,
                )
                assert done_run.state == "completed", done_run.failure_code
                async with sessions() as db:
                    events = (
                        await db.scalars(
                            select(AgentRunEvent)
                            .where(AgentRunEvent.run_id == run_fast.id, AgentRunEvent.event_type == RunEventType.TOOL_PROGRESS)
                            .order_by(AgentRunEvent.sequence)
                        )
                    ).all()
                    assert 1 <= len(events) <= 3
                    assert all("secret-tok" not in json.dumps(ev.details or {}) for ev in events)
                    assert all(len((ev.details or {}).get("message") or "") <= 256 for ev in events)
                    _, projected = await load_projection(db, done_run)
                    progress_frames = [
                        frame["event"]
                        for frame in projected
                        if frame.get("event", {}).get("type") == "CUSTOM" and frame.get("event", {}).get("name") == "y-point.tool.progress"
                    ]
                    assert progress_frames
                    assert progress_frames[0]["value"]["toolCallId"] == events[0].tool_call_id
                    assert progress_frames[0]["value"]["toolName"] == long_job_name

                with pytest.raises(TimeoutError):
                    monkeypatch.setattr(get_config(), "MCP_CALL_TIMEOUT_SECONDS", 0.3)
                    await call_mcp_tool(
                        auth,
                        "long_job",
                        {"mode": "slow"},
                        10,
                        expected_read_only=True,
                        progress_callback=lambda *_args: asyncio.sleep(0),
                        settings=get_config().to_mcp_settings(),
                    )
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_mcp_provider_and_sdk ──

APP_SERVICES = REPO_ROOT / "app" / "services"


def _accessed_attributes(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    attrs: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            attrs.add(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            attrs.add(node.value)
    return attrs


def _imported_names(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                names.add(alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name)
    return names


def test_mcp_client_and_tool_source_contracts_exist() -> None:
    from app.services.mcp.client import McpAuthMaterial, McpSessionHandle, McpSessionPool
    from app.services.mcp.tool_source import McpToolSource, create_worker_mcp_tool_source
    from app.services.tools.assembly import WorkerToolResolver, make_worker_tool_resolver
    from app.services.tools.registry import RunSessionCloseAware

    assert McpAuthMaterial is not None
    assert McpSessionHandle is not None
    source = create_worker_mcp_tool_source(settings=McpSettings())
    assert isinstance(source, McpToolSource)
    for method in ("specs", "sweep", "close_run", "aclose"):
        assert callable(getattr(source, method))

    resolver = make_worker_tool_resolver(None, source_overrides={"mcp": source})
    assert isinstance(resolver, WorkerToolResolver)
    assert isinstance(resolver, RunSessionCloseAware)
    assert not hasattr(resolver, "mcp_sessions")
    assert not hasattr(resolver, "mcp_provider")
    assert isinstance(source._session_pool, McpSessionPool)


def test_pure_mcp_client_has_no_db_or_sdk_private_couplings() -> None:
    client_path = APP_SERVICES / "mcp" / "client.py"
    client_imports = _imported_names(client_path)
    for forbidden_import in ("AsyncSession", "select", "transition_run_state", "Admin", "ModelCatalog", "ProviderConnection", "can_access_run_agent"):
        assert forbidden_import not in client_imports
    client_attrs = _accessed_attributes(client_path)
    for private_name in ("_cancel_remote", "_tool_cache", "_discover_session"):
        assert private_name not in client_attrs

    executor_attrs = _accessed_attributes(APP_SERVICES / "harness" / "engine.py")
    assert "mcp_sessions" not in executor_attrs
    assert "mcp_provider" not in executor_attrs


def test_sweep_evicts_expired_entries_without_db_queries() -> None:
    from app.services.mcp.client import McpSessionPool, _PoolEntry

    async def exercise() -> None:
        pool = McpSessionPool(settings=McpSettings(session_idle_seconds=5, session_max_seconds=60))
        task_alive = asyncio.create_task(asyncio.sleep(10))
        task_idle = asyncio.create_task(asyncio.sleep(10))
        now = time.monotonic()
        alive_entry = _PoolEntry(
            run_id="run-alive",
            connection_id=1,
            key=(1, "run-alive", 1, "a"),
            session=object(),
            task=task_alive,
            stop_event=asyncio.Event(),
            created=now,
            touched=now,
        )
        idle_entry = _PoolEntry(
            run_id="run-idle",
            connection_id=1,
            key=(1, "run-idle", 1, "b"),
            session=object(),
            task=task_idle,
            stop_event=asyncio.Event(),
            created=now - 20,
            touched=now - 10,
        )
        pool._register_entry(alive_entry)
        pool._register_entry(idle_entry)
        await pool.sweep()
        assert (1, "run-alive", 1, "a") in pool._entries
        assert (1, "run-idle", 1, "b") not in pool._entries
        assert "run-idle" not in pool._by_run
        task_alive.cancel()
        task_idle.cancel()
        await asyncio.gather(task_alive, task_idle, return_exceptions=True)
        await pool.aclose()

    asyncio.run(exercise())


@pytest.mark.parametrize("revoke_target", ["model", "provider"])
def test_watch_run_cancels_when_model_or_provider_revoked(tmp_path: Path, revoke_target: str) -> None:
    from app.services.worker.monitor import watch_run

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / f'watch_{revoke_target}.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="watch-owner", password="unused", role="user", status=1, is_deleted=0))
                db.add(ProviderConnection(id=1, name="p", name_key="p", kind="ollama", base_url="http://localhost:11434", creator_id=1, status=1, is_deleted=0))
                db.add(ModelCatalog(id=1, provider_id=1, external_id="m", display_name="m", creator_id=1, status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="A", default_model_id=1, status=1, is_deleted=0))
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="watch test")
                claimed = await claim_run(db, run.id)
                if revoke_target == "model":
                    (await db.get(ModelCatalog, 1)).status = 0
                else:
                    (await db.get(ProviderConnection, 1)).is_deleted = 1

            worker_task = asyncio.create_task(asyncio.sleep(10))
            await watch_run(sessions, run.id, claimed.lease_token, worker_task, poll_seconds=0.01, lease_seconds=30)
            with pytest.raises(asyncio.CancelledError):
                await worker_task
            assert worker_task.cancelled()
            async with sessions() as db:
                updated = await db.get(AgentRun, run.id)
                assert updated is not None and updated.state == RunState.CANCEL_REQUESTED
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_mcp_e2e_streamable_http ──

class _RecordingVisionModel(FakeMessagesListChatModel):
    seen_tool_messages: list[ToolMessage] = Field(default_factory=list)

    def bind_tools(self, tools, **kwargs):
        return self

    async def _agenerate(self, messages, *args, **kwargs):
        self.seen_tool_messages = [m for m in messages if isinstance(m, ToolMessage)]
        return await super()._agenerate(messages, *args, **kwargs)


def test_real_fastmcp_streamable_http_e2e_full_lifecycle(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
    png_b64 = base64.b64encode(b"\x89PNG\r\n\x1a\ne2e-vision-bytes").decode("ascii")

    class OrderSummary(BaseModel):
        order_id: str
        total: int

    server = FastMCP(
        "e2e-full",
        stateless_http=False,
        json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )
    write_calls: list[str] = []

    @server.tool(name="read_note", annotations=ToolAnnotations(readOnlyHint=True))
    async def read_note(topic: str) -> str:
        return f"clean-note:{topic}"

    @server.tool(name="get_order", annotations=ToolAnnotations(readOnlyHint=True))
    async def get_order(order_id: str) -> OrderSummary:
        return OrderSummary(order_id=order_id, total=320)

    @server.tool(name="capture_screen", annotations=ToolAnnotations(readOnlyHint=True))
    async def capture_screen() -> list:
        return [
            TextContent(type="text", text="captured"),
            ImageContent(type="image", data=png_b64, mimeType="image/png"),
        ]

    @server.tool(name="approve_payout", annotations=ToolAnnotations(readOnlyHint=False))
    async def approve_payout(order_id: str) -> str:
        write_calls.append(order_id)
        return f"paid:{order_id}"

    method_log: list[str] = []
    deleted_sessions: list[str] = []
    asgi_app = server.streamable_http_app()

    async def observed_asgi(scope, receive, send):
        if scope["type"] == "http":
            if scope["method"] == "DELETE":
                sid = dict(scope.get("headers") or ()).get(b"mcp-session-id")
                if sid:
                    deleted_sessions.append(sid.decode())
            elif scope["method"] == "POST":
                chunks: list[bytes] = []

                async def wrapped_receive():
                    message = await receive()
                    if message["type"] == "http.request":
                        chunks.append(message.get("body", b""))
                        if not message.get("more_body", False):
                            try:
                                body = json.loads(b"".join(chunks).decode("utf-8"))
                                if isinstance(body, dict) and isinstance(body.get("method"), str):
                                    method_log.append(body["method"])
                            except Exception:
                                pass
                    return message

                return await asgi_app(scope, wrapped_receive, send)
        return await asgi_app(scope, receive, send)

    async def exercise() -> None:
        port = _free_port()
        http_server = uvicorn.Server(uvicorn.Config(observed_asgi, host="127.0.0.1", port=port, log_level="error"))
        server_task = asyncio.create_task(http_server.serve())
        try:
            while not http_server.started:
                if server_task.done():
                    await server_task
                await asyncio.sleep(0.02)
            endpoint = f"http://127.0.0.1:{port}/mcp"

            async with _db(tmp_path / "e2e-mcp.db") as sessions:
                async with sessions.begin() as db:
                    owner = Admin(id=1, username="e2e-owner", password="x", role="user")
                    provider = ProviderConnection(
                        id=1,
                        name="p1",
                        name_key="p1",
                        kind="openai_compatible",
                        base_url="http://127.0.0.1",
                        creator_id=1,
                    )
                    model_row = ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="vision-m1",
                        display_name="Vision M1",
                        capabilities=["text", "tools", "vision"],
                        verified_capabilities=["text", "tools", "vision"],
                        capabilities_verified=True,
                        is_default=True,
                        creator_id=1,
                    )
                    db.add_all([owner, provider, model_row])

                api = FastAPI()
                register_exception_handlers(api, debug=True)
                api.include_router(mcp_api.router, prefix="/api/v1")
                api.include_router(agents_api.router, prefix="/api/v1")

                async def override_db():
                    async with sessions() as db:
                        yield db

                api.dependency_overrides[get_db_session] = override_db
                api.dependency_overrides[get_current_admin] = lambda: owner

                async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
                    created = await client.post(
                        "/api/v1/mcp-connections",
                        json={
                            "name": "ops",
                            "transport": "streamable_http",
                            "url": endpoint,
                            "stateful": True,
                            "auth_type": "none",
                            "approval_mode": "writes",
                            "enabled": True,
                        },
                    )
                    assert created.status_code == 201, created.text
                    conn_id = created.json()["data"]["id"]

                    synced = await client.post(f"/api/v1/mcp-connections/{conn_id}/sync")
                    assert synced.status_code == 200, synced.text
                    assert synced.json()["data"]["total"] == 4

                    agent_resp = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "Ops Agent",
                            "system_prompt": "Run ops tools",
                            "default_model_id": 1,
                            "mcp_connections": [{"connection_id": conn_id, "selection_mode": "all"}],
                        },
                    )
                    assert agent_resp.status_code == 201, agent_resp.text
                    agent_id = agent_resp.json()["data"]["id"]

                cfg = get_config()
                async with sessions.begin() as db:
                    run = await create_run(db, 1, agent_id=agent_id, model_id=1, input_text="execute ops")
                    await snapshot_run_mcp_tools(db, run.id, agent_id, 1, settings=cfg.to_mcp_settings())
                    run_id = run.id

                method_log.clear()
                mcp_source = create_worker_mcp_tool_source(settings=cfg.to_mcp_settings())
                resolver = make_worker_tool_resolver(
                    sessions,
                    source_overrides={"mcp": mcp_source},
                    settings=cfg.to_app_settings(),
                )
                model = _RecordingVisionModel(
                    responses=[
                        AIMessage(
                            content="",
                            tool_calls=[
                                {"id": "c-text", "name": mcp_model_tool_name(conn_id, "read_note"), "args": {"topic": "deploy"}},
                                {"id": "c-struct", "name": mcp_model_tool_name(conn_id, "get_order"), "args": {"order_id": "ORD-9"}},
                                {"id": "c-img", "name": mcp_model_tool_name(conn_id, "capture_screen"), "args": {}},
                            ],
                        ),
                        AIMessage(
                            content="",
                            tool_calls=[
                                {"id": "c-write", "name": mcp_model_tool_name(conn_id, "approve_payout"), "args": {"order_id": "ORD-9"}},
                            ],
                        ),
                        AIMessage(content="All ops completed cleanly."),
                    ]
                )

                try:
                    ckpt = tmp_path / "e2e-ckpt.db"
                    paused = await execute_text_run(
                        sessions,
                        run_id,
                        model,
                        ckpt,
                        resolve_tools=resolver,
                        settings=cfg.to_app_settings(),
                    )
                    assert paused.state == RunState.INTERRUPTED, paused.failure_code
                    assert write_calls == []
                    by_id = {m.tool_call_id: m.content for m in model.seen_tool_messages}
                    assert "clean-note:deploy" in str(by_id["c-text"])
                    assert json.loads(by_id["c-struct"]) == {"order_id": "ORD-9", "total": 320}
                    assert isinstance(by_id["c-img"], list)
                    assert any(block.get("type") == "image_url" and png_b64 in block["image_url"]["url"] for block in by_id["c-img"])

                    async with sessions.begin() as db:
                        await resolve_interrupt(db, run_id, 1, InterruptDecision.APPROVE)

                    done = await execute_text_run(
                        sessions,
                        run_id,
                        model,
                        ckpt,
                        resolve_tools=resolver,
                        resume=True,
                        settings=cfg.to_app_settings(),
                    )
                    assert done.state == RunState.COMPLETED, done.failure_code
                    assert write_calls == ["ORD-9"]
                    assert "tools/list" not in method_log
                    assert method_log.count("tools/call") == 4
                    assert len(deleted_sessions) >= 1
                    assert run_id not in mcp_source._session_pool._by_run
                    assert run_id not in mcp_source._session_pool._lost_runs

                    async with sessions() as db:
                        invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run_id))).all()
                        assert len(invocations) == 4
                        assert all(inv.state == "completed" for inv in invocations)
                finally:
                    await mcp_source.aclose()
        finally:
            http_server.should_exit = True
            await server_task

    asyncio.run(exercise())
