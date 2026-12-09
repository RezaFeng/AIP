import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import BaseModel
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.core.config import get_config
from app.core.enums.run import RunEventType
from app.core.enums.tool import ToolEffect
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRunEvent
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.mcp.client import _McpClientSession, call_mcp_tool, discover_mcp_tools, resolve_auth_material
from app.services.mcp.connections import sync_connection_tools
from app.services.mcp.tool_source import deliver_mcp_call_result
from app.services.runs.lifecycle import create_run
from app.services.runs.streaming.ag_ui import load_projection
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import RemoteToolError
from app.services.tools.registry import ToolContext


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@asynccontextmanager
async def _serve_fastmcp(server: FastMCP):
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
            cwd=Path(__file__).resolve().parents[1],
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
