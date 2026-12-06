"""验证 #24 核心 MCP 协议能力：list_changed 端到端失效、outputSchema 校验交付、progress 回调与 087 迁移。"""

import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import (
    CallToolResult,
    ListToolsResult,
    ServerNotification,
    TextContent,
    Tool as McpTool,
    ToolAnnotations,
    ToolListChangedNotification,
)
from pydantic import BaseModel
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.run import RunEventType
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.models.auth import Admin
from app.models.run import AgentRunEvent
from app.models.base import Base
from app.models.mcp import McpConnection
from app.models.tool import RunTool, UserTool, UserToolVersion
import app.services.mcp.tools as mcp_tools
from app.services.runtime.ag_ui_projection import load_projection
from app.services.mcp.sdk_adapter import CancellableClientSession, ManagedMcpSession
from app.services.mcp.sync import connection_preview
from app.services.runtime.executor import execute_text_run
from app.services.runtime.manager import create_run
from app.services.tools.arguments import MCPReadToolError
from app.services.tools.delivery import ToolNotSentError
from app.services.tools.worker_tools import make_worker_tool_resolver


def test_run_mcp_session_lease_model_and_087_migration_roundtrip(tmp_path: Path) -> None:
    """验证 RunMcpSessionLease 重命名、UserToolVersion.output_schema 字段与 087 迁移双向回退。"""
    import importlib
    from app import models as app_models
    from app.models.run import RunMcpSessionLease

    assert RunMcpSessionLease.__tablename__ == "yp_run_mcp_session_lease"
    assert hasattr(app_models, "RunMcpSessionLease")
    assert not hasattr(app_models, "RunMcpResource")
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("app.models.run_mcp_resource")
    assert "output_schema" in UserToolVersion.__table__.columns

    database = tmp_path / "087.db"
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

    migrate("upgrade", "086")
    with sqlite3.connect(database) as db:
        db.execute(
            "INSERT INTO yp_run_mcp_resource (id,run_id,encrypted_payload,retired,expires_at,next_attempt_at,"
            "create_time,update_time,create_timestamp,update_timestamp) "
            "VALUES ('lease-1','run-1','enc-payload',0,'2026-12-05','2026-12-05',1,1,1,1)"
        )
    migrate("upgrade", "087")
    with sqlite3.connect(database) as db:
        row = db.execute("SELECT id, run_id, encrypted_payload FROM yp_run_mcp_session_lease").fetchone()
        assert row == ("lease-1", "run-1", "enc-payload")
        cols = {item[1] for item in db.execute("PRAGMA table_info(yp_user_tool_version)").fetchall()}
        assert "output_schema" in cols

    migrate("downgrade", "086")
    with sqlite3.connect(database) as db:
        row = db.execute("SELECT id, run_id, encrypted_payload FROM yp_run_mcp_resource").fetchone()
        assert row == ("lease-1", "run-1", "enc-payload")
    migrate("upgrade", "head")
    migrate("check")


def test_mcp_list_changed_notification_invalidates_cached_tools_end_to_end(monkeypatch: pytest.MonkeyPatch) -> None:
    """收到 ToolListChangedNotification 后清空会话缓存，下次调用重新执行 list_tools 并拦截漂移。"""
    list_calls = []
    call_calls = []
    first_schema = {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}
    drifted_schema = {"type": "object", "properties": {"q": {"type": "integer"}}, "required": ["q"]}

    class NotifyingSession:
        def __init__(self) -> None:
            self._handler = None

        def on_tool_list_changed(self, callback) -> None:
            self._handler = callback

        async def list_tools(self, *, cursor=None):
            list_calls.append(cursor)
            current_schema = first_schema if len(list_calls) == 1 else drifted_schema
            return ListToolsResult(
                tools=[
                    McpTool(
                        name="lookup",
                        inputSchema=current_schema,
                        annotations=ToolAnnotations(readOnlyHint=True),
                    )
                ],
                nextCursor=None,
            )

        async def call_tool(self, name, *, arguments=None, read_timeout_seconds=None, progress_callback=None):
            call_calls.append((name, arguments))
            return CallToolResult(content=[TextContent(type="text", text='{"ok": true}')], isError=False)

    async def exercise() -> None:
        raw_session = CancellableClientSession.__new__(CancellableClientSession)
        raw_session._transport_control = None
        raw_session._on_tool_list_changed = None

        async def noop_parent(_self, _notification):
            return None

        monkeypatch.setattr(CancellableClientSession.__mro__[1], "_received_notification", noop_parent)
        raw_inner = NotifyingSession()
        monkeypatch.setattr(raw_session, "list_tools", raw_inner.list_tools)
        monkeypatch.setattr(raw_session, "call_tool", raw_inner.call_tool)
        linked = ManagedMcpSession(raw_session)

        @asynccontextmanager
        async def open_session(*args, **kwargs):
            yield linked

        class ReusePool:
            async def invoke(self, factory, operation, **_):
                return await operation(linked)

        async def handle_result(payload):
            return json.dumps(payload, ensure_ascii=False)

        monkeypatch.setattr(mcp_tools, "open_mcp_session", open_session)
        config = {"transport": "streamable_http", "url": "https://mcp.example.com/mcp"}
        pool = ReusePool()

        first = json.loads(
            await mcp_tools.invoke_mcp_tool(
                config,
                "lookup",
                {"q": "hello"},
                None,
                10,
                first_schema,
                expected_read_only=True,
                session_pool=pool,
                session_identity={"run_id": "run-lc"},
                result_handler=handle_result,
            )
        )
        assert first["content"][0]["text"] == '{"ok": true}'
        assert len(list_calls) == 1 and linked.tool_cache is not None

        second = json.loads(
            await mcp_tools.invoke_mcp_tool(
                config,
                "lookup",
                {"q": "again"},
                None,
                10,
                first_schema,
                expected_read_only=True,
                session_pool=pool,
                session_identity={"run_id": "run-lc"},
                result_handler=handle_result,
            )
        )
        assert second["content"][0]["text"] == '{"ok": true}'
        assert len(list_calls) == 1

        notification = ServerNotification(ToolListChangedNotification(method="notifications/tools/list_changed"))
        await raw_session._received_notification(notification)
        assert linked.tool_cache is None

        with pytest.raises(ToolNotSentError):
            await mcp_tools.invoke_mcp_tool(
                config,
                "lookup",
                {"q": "after-change"},
                None,
                10,
                first_schema,
                expected_read_only=True,
                session_pool=pool,
                session_identity={"run_id": "run-lc"},
                result_handler=handle_result,
            )
        assert len(list_calls) == 2
        assert len(call_calls) == 2

    asyncio.run(exercise())


def test_mcp_output_schema_discovery_persistence_validation_and_delivery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """发现阶段提取并持久化 outputSchema；调用后按契约校验 structuredContent 并区分读写错误处理。"""
    import httpx
    from app.services.mcp.tools import _PinnedMcpTransport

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
        """返回结构化订单状态。"""
        return StructuredReply(status="paid", count=2)

    application = server.streamable_http_app()
    monkeypatch.setattr("app.services.providers.outbound_policy.resolve_mcp_endpoint", lambda url, **_kwargs: "1.1.1.1")

    def init_transport(self, host, address, *, scheme="https", port=None, **_kwargs):
        self.host = host
        self.scheme = scheme
        self.port = port or (80 if scheme == "http" else 443)
        self.address = address
        self.received = 0
        self.max_bytes = get_config().MCP_RESPONSE_MAX_BYTES
        self.transport = httpx.ASGITransport(app=application)

    monkeypatch.setattr(_PinnedMcpTransport, "__init__", init_transport)

    async def exercise() -> None:
        config = {"transport": "streamable_http", "url": "https://structured.example.com/mcp"}
        async with server.session_manager.run():
            tools = await mcp_tools.discover_mcp_tools(config)
            assert len(tools) == 1
            remote = tools[0]
            assert isinstance(remote.get("output_schema"), dict)
            assert remote["output_schema"]["type"] == "object"
            assert set(remote["output_schema"]["required"]) == {"status", "count"}

            async def handle_result(payload):
                return json.dumps(payload, ensure_ascii=False)

            delivered = json.loads(
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "check_order",
                    {"order_id": "O-1"},
                    None,
                    10,
                    remote["input_schema"],
                    expected_read_only=True,
                    expected_output_schema=remote["output_schema"],
                    result_handler=handle_result,
                )
            )
            assert delivered["output_schema_valid"] is True
            assert delivered["structuredContent"] == {"status": "paid", "count": 2}

            strict_schema = {
                "type": "object",
                "properties": {"different": {"type": "string"}},
                "required": ["different"],
            }
            with pytest.raises(ToolNotSentError):
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "check_order",
                    {"order_id": "O-2"},
                    None,
                    10,
                    remote["input_schema"],
                    expected_read_only=True,
                    expected_output_schema=strict_schema,
                    result_handler=handle_result,
                )

            class InlineSession:
                def __init__(self, bad_result) -> None:
                    self._bad_result = bad_result

                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    return None

                async def list_tools(self, *, cursor=None):
                    return ListToolsResult(
                        tools=[
                            McpTool(
                                name="check_order",
                                inputSchema=remote["input_schema"],
                                outputSchema=remote["output_schema"],
                                annotations=ToolAnnotations(readOnlyHint=True),
                            )
                        ]
                    )

                async def call_tool(self, *_args, **_kwargs):
                    return self._bad_result

            bad_result = CallToolResult(
                content=[TextContent(type="text", text="raw-fallback")],
                structuredContent={"status": "paid"},
                isError=False,
            )

            @asynccontextmanager
            async def fake_open(*_args, **_kwargs):
                yield ManagedMcpSession(InlineSession(bad_result))

            monkeypatch.setattr(mcp_tools, "open_mcp_session", fake_open)
            with pytest.raises(MCPReadToolError) as read_err:
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "check_order",
                    {"order_id": "O-3"},
                    None,
                    10,
                    remote["input_schema"],
                    expected_read_only=True,
                    expected_output_schema=remote["output_schema"],
                    result_handler=handle_result,
                )
            err_payload = json.loads(str(read_err.value))
            assert err_payload["error"] == "invalid_output_schema"
            assert err_payload["retryable"] is True
            assert err_payload["issues"]

            write_payload = json.loads(
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "check_order",
                    {"order_id": "O-4"},
                    None,
                    10,
                    remote["input_schema"],
                    expected_read_only=False,
                    expected_output_schema=remote["output_schema"],
                    result_handler=handle_result,
                )
            )
            assert write_payload["output_schema_valid"] is False
            assert write_payload["output_schema_issues"]
            assert "不要重复写操作" in write_payload["output_schema_notice"]

            engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'preview.db'}")
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            try:
                async with engine.begin() as conn:
                    await conn.run_sync(Base.metadata.create_all)
                async with sessions.begin() as db:
                    db.add(Admin(id=1, username="sync-owner", password="unused", role="user", status=1, is_deleted=0))
                    conn_row = McpConnection(id=1, owner_id=1, name="c1", version=1, config=config, enabled=True, share_credentials=False)
                    tool_row = UserTool(
                        id=1, owner_id=1, name="check_order", description="d", kind=ToolKind.MCP, visibility="private", current_version=1, enabled=True
                    )
                    ver_row = UserToolVersion(
                        tool_id=1,
                        version=1,
                        content_hash="a" * 64,
                        input_schema=remote["input_schema"],
                        output_schema=remote["output_schema"],
                        effect=ToolEffect.READ,
                        recovery_policy=RecoveryPolicy.SAFE,
                        requires_approval=False,
                        verified=True,
                        mcp_connection_id=1,
                        mcp_connection_version=1,
                        mcp_config=config,
                        mcp_tool_name="check_order",
                    )
                    db.add_all([conn_row, tool_row, ver_row])
                    await db.flush()
                    changed_remote = [{**remote, "output_schema": {**remote["output_schema"], "required": ["status"]}}]
                    preview = await connection_preview(db, conn_row, changed_remote)
                    assert "output_schema" in preview["items"][0]["changes"]
            finally:
                await engine.dispose()

    asyncio.run(exercise())


def test_mcp_progress_callback_throttles_sanitizes_emits_ag_ui_and_preserves_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """进度回调触发 TOOL_PROGRESS 事件与 AG-UI 投影，自动脱敏限频且不延长单次超时上限。"""

    server = FastMCP(
        "progress-srv",
        stateless_http=True,
        json_response=False,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def long_job(mode: str, ctx: Context) -> str:
        """发送多条进度通知并测试超时行为。"""
        if mode == "fast":
            for index in range(1, 6):
                await ctx.report_progress(progress=float(index), total=5.0, message=f"Bearer secret-tok step-{index} " + ("x" * 300))
            return "done"
        for index in range(1, 20):
            await ctx.report_progress(progress=float(index), total=20.0, message=f"tick-{index}")
            await asyncio.sleep(0.05)
        return "unreachable"

    import httpx
    from app.services.mcp.tools import _PinnedMcpTransport

    application = server.streamable_http_app()
    monkeypatch.setattr("app.services.providers.outbound_policy.resolve_mcp_endpoint", lambda url, **_kwargs: "1.1.1.1")

    def init_transport(self, host, address, *, scheme="https", port=None, **_kwargs):
        self.host = host
        self.scheme = scheme
        self.port = port or (80 if scheme == "http" else 443)
        self.address = address
        self.received = 0
        self.max_bytes = get_config().MCP_RESPONSE_MAX_BYTES
        self.transport = httpx.ASGITransport(app=application)

    monkeypatch.setattr(_PinnedMcpTransport, "__init__", init_transport)

    class ProgressModel(FakeMessagesListChatModel):
        def bind_tools(self, tools, *, tool_choice=None, **kwargs):
            return self

    async def exercise() -> None:
        config = {"transport": "streamable_http", "url": "https://progress.example.com/mcp"}
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'progress.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with server.session_manager.run():
                remote = (await mcp_tools.discover_mcp_tools(config))[0]
                async with sessions.begin() as db:
                    db.add(Admin(id=1, username="prog-owner", password="unused", role="user", status=1, is_deleted=0))
                    db.add(McpConnection(id=1, owner_id=1, name="prog-conn", version=1, config=config, enabled=True, share_credentials=False))
                    db.add(
                        UserTool(
                            id=1,
                            owner_id=1,
                            name="long_job",
                            description="long job",
                            kind=ToolKind.MCP,
                            visibility="private",
                            current_version=1,
                            enabled=True,
                        )
                    )
                    db.add(
                        UserToolVersion(
                            tool_id=1,
                            version=1,
                            content_hash="b" * 64,
                            input_schema=remote["input_schema"],
                            output_schema=remote.get("output_schema"),
                            effect=ToolEffect.READ,
                            recovery_policy=RecoveryPolicy.SAFE,
                            requires_approval=False,
                            verified=True,
                            mcp_connection_id=1,
                            mcp_connection_version=1,
                            mcp_config=config,
                            mcp_tool_name="long_job",
                        )
                    )
                    run_fast = await create_run(db, 1, input_text="fast")
                    db.add(RunTool(run_id=run_fast.id, tool_id=1, tool_version=1, content_hash="b" * 64, requires_approval=False))

                model_fast = ProgressModel(
                    responses=[
                        AIMessage(content="", tool_calls=[{"id": "call-fast", "name": "user_tool_1_long_job", "args": {"mode": "fast"}}]),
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
                    assert progress_frames[0]["value"]["toolName"] == "user_tool_1_long_job"

                with pytest.raises(TimeoutError):
                    monkeypatch.setattr(get_config(), "MCP_CALL_TIMEOUT_SECONDS", 0.3)

                    async def slow_handler(payload):
                        return json.dumps(payload, ensure_ascii=False)

                    await mcp_tools.invoke_mcp_tool(
                        config,
                        "long_job",
                        {"mode": "slow"},
                        None,
                        10,
                        remote["input_schema"],
                        expected_read_only=True,
                        progress_callback=lambda *_args: asyncio.sleep(0),
                        result_handler=slow_handler,
                        settings=get_config().to_mcp_settings(),
                    )
        finally:
            await engine.dispose()

    asyncio.run(exercise())
