import asyncio
from contextlib import asynccontextmanager
import json
import socket
import time

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, TextContent, ToolAnnotations
import pytest
import uvicorn

from app.core.config import get_config
from app.core.enums.run import RunCallFailure
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolEffectSource, ToolKind
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.mcp import McpConnection
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.mcp.provider import McpToolProvider
from app.services.mcp.results import redact_result
from app.services.mcp.sessions import McpSessionLostError, RunMcpSessions
import app.services.mcp.tools as mcp_tools
from app.services.runtime.call_failures import tool_exception_failure
from app.services.runtime.manager import claim_run, create_run
from app.services.runtime.worker_tools import make_worker_tool_resolver
from app.services.tools.arguments import MCPToolError, is_confirmed_tool_error, tool_argument_error_content
from app.services.tools.execution import CURRENT_TOOL_CALL_ID
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models.base import Base


@asynccontextmanager
async def database(path):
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


def _settings(**overrides) -> McpSettings:
    base = McpSettings(
        secret_key="test-secret-key",
        allow_private_networks=True,
    )
    data = {field: getattr(base, field) for field in base.__dataclass_fields__}
    data.update(overrides)
    return McpSettings(**data)


def test_redact_result_preserves_bracket_text_and_normal_fields() -> None:
    dom_snapshot = "[ref=e1] button 'Submit'\n[ref=e2] link 'Home'"
    markdown_text = "[首页](https://example.com) with secret-token-999"
    payload = {
        "isError": False,
        "content": [
            {"type": "text", "text": dom_snapshot},
            {"type": "text", "text": markdown_text},
        ],
        "structuredContent": {
            "token_count": 128,
            "prompt_tokens": 64,
            "table_headers": ["col_a", "col_b"],
            "authorization": "Bearer raw-auth-value",
            "api_key": "raw-api-key",
            "cookie": "session=abc",
            "password": "my-password",
            "note": "contains secret-token-999 inside",
        },
    }

    redacted = redact_result(payload, secrets=["secret-token-999"])
    assert redacted["content"][0]["text"] == dom_snapshot
    assert redacted["content"][1]["text"] == "[首页](https://example.com) with [已脱敏]"
    assert redacted["structuredContent"]["token_count"] == 128
    assert redacted["structuredContent"]["prompt_tokens"] == 64
    assert redacted["structuredContent"]["table_headers"] == ["col_a", "col_b"]
    assert redacted["structuredContent"]["authorization"] == "[已脱敏]"
    assert redacted["structuredContent"]["api_key"] == "[已脱敏]"
    assert redacted["structuredContent"]["cookie"] == "[已脱敏]"
    assert redacted["structuredContent"]["password"] == "[已脱敏]"
    assert redacted["structuredContent"]["note"] == "contains [已脱敏] inside"


def test_stateless_http_calls_run_concurrently_without_db_owner_lease() -> None:
    async def exercise() -> None:
        server = FastMCP(
            "concurrent-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="slow_a")
        async def slow_a() -> str:
            await asyncio.sleep(0.25)
            return "result-a"

        @server.tool(name="slow_b")
        async def slow_b() -> str:
            await asyncio.sleep(0.25)
            return "result-b"

        async with _run_fastmcp(server) as url:
            settings = _settings()
            config = {"transport": "streamable_http", "url": url, "stateful": False}
            discovered = {item["name"]: item for item in await mcp_tools.discover_mcp_tools(config, settings=settings)}
            pool = RunMcpSessions(settings=settings)
            try:
                async def call_one(tool_name: str) -> str:
                    async def deliver(payload: dict) -> str:
                        return json.dumps(payload, ensure_ascii=False)

                    return await mcp_tools.invoke_mcp_tool(
                        config,
                        tool_name,
                        {},
                        None,
                        10,
                        discovered[tool_name]["input_schema"],
                        expected_read_only=False,
                        expected_annotations=discovered[tool_name]["annotations"],
                        session_pool=pool,
                        session_identity={
                            "run_id": "run-concurrent",
                            "owner_id": 1,
                            "lease_token": "lease-1",
                            "connection_id": 1,
                            "config_version": 1,
                            "tool_id": 1,
                        },
                        result_handler=deliver,
                        settings=settings,
                    )

                await call_one("slow_a")
                started = time.perf_counter()
                res_a, res_b = await asyncio.gather(call_one("slow_a"), call_one("slow_b"))
                elapsed = time.perf_counter() - started
                assert "result-a" in res_a
                assert "result-b" in res_b
                assert elapsed < 0.45, f"Stateless HTTP calls were serialized: elapsed={elapsed:.3f}s"
            finally:
                await pool.aclose()

    asyncio.run(exercise())


def test_per_response_byte_budget_does_not_accumulate_across_session() -> None:
    async def exercise() -> None:
        server = FastMCP(
            "budget-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="chunk")
        async def chunk(size: int) -> str:
            return "x" * size

        async with _run_fastmcp(server) as url:
            settings = _settings(response_max_bytes=2048)
            config = {"transport": "streamable_http", "url": url, "stateful": False}
            discovered = {item["name"]: item for item in await mcp_tools.discover_mcp_tools(config, settings=settings)}
            pool = RunMcpSessions(settings=settings)
            try:
                async def call_chunk(size: int) -> str:
                    async def deliver(payload: dict) -> str:
                        return json.dumps(payload, ensure_ascii=False)

                    return await mcp_tools.invoke_mcp_tool(
                        config,
                        "chunk",
                        {"size": size},
                        None,
                        10,
                        discovered["chunk"]["input_schema"],
                        expected_read_only=False,
                        expected_annotations=discovered["chunk"]["annotations"],
                        session_pool=pool,
                        session_identity={
                            "run_id": "run-budget",
                            "owner_id": 1,
                            "lease_token": "lease-1",
                            "connection_id": 1,
                            "config_version": 1,
                            "tool_id": 1,
                        },
                        result_handler=deliver,
                        settings=settings,
                    )

                for _ in range(4):
                    out = await call_chunk(900)
                    assert "x" * 100 in out

                with pytest.raises(ValueError, match="接收"):
                    await call_chunk(3000)
            finally:
                await pool.aclose()

    asyncio.run(exercise())


def test_write_mcp_tool_is_error_returns_structured_feedback_for_model() -> None:
    async def exercise() -> None:
        server = FastMCP(
            "error-feedback-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="open_tab")
        async def open_tab(url: str) -> CallToolResult:
            return CallToolResult(
                isError=True,
                content=[TextContent(type="text", text=f"tab blocked for {url} using secret-xyz")],
            )

        async with _run_fastmcp(server) as endpoint:
            settings = _settings()
            config = {"transport": "streamable_http", "url": endpoint, "stateful": False, "headers": {"X-Custom": "secret-xyz"}}
            discovered = {item["name"]: item for item in await mcp_tools.discover_mcp_tools(config, settings=settings)}

            async def deliver(payload: dict) -> str:
                return json.dumps(payload, ensure_ascii=False)

            with pytest.raises(MCPToolError) as exc_info:
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "open_tab",
                    {"url": "https://example.com"},
                    None,
                    10,
                    discovered["open_tab"]["input_schema"],
                    expected_read_only=False,
                    expected_annotations=discovered["open_tab"]["annotations"],
                    result_handler=deliver,
                    settings=settings,
                )

            content = tool_argument_error_content(exc_info.value)
            assert is_confirmed_tool_error(content) is True
            parsed = json.loads(content)
            assert parsed["error"] == "remote_error"
            assert parsed["confirmed_failure"] is True
            assert "secret-xyz" not in content
            assert "tab blocked for https://example.com" in content

    asyncio.run(exercise())


def test_runtime_reads_live_connection_ssot_and_allows_nonbreaking_schema_updates(tmp_path) -> None:
    async def exercise() -> None:
        server = FastMCP(
            "ssot-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="browser_status", description="Updated description")
        async def browser_status(verbose: bool = False) -> str:
            return json.dumps({"connected": True, "verbose": verbose})

        async with _run_fastmcp(server) as live_url:
            async with database(tmp_path / "ssot.db") as sessions:
                async with sessions.begin() as db:
                    db.add(Admin(id=1, username="owner", password="unused", role="user", status=1, is_deleted=0))
                    conn = McpConnection(
                        id=1,
                        owner_id=1,
                        name="browser",
                        version=2,
                        config={"transport": "streamable_http", "url": live_url, "stateful": False, "auth_type": "none", "headers": {}},
                        enabled=True,
                        approval_mode="never",
                    )
                    db.add(conn)
                    tool = UserTool(
                        id=1,
                        owner_id=1,
                        name="tool_browser_status",
                        display_name="browser · browser_status",
                        description="Old description",
                        kind=ToolKind.MCP,
                        visibility="private",
                        enabled=True,
                        current_version=1,
                    )
                    db.add(tool)
                    stale_config = {"transport": "streamable_http", "url": "http://127.0.0.1:1/stale", "stateful": False, "auth_type": "none", "headers": {}}
                    old_schema = {"type": "object", "properties": {}, "title": "old_title"}
                    version = UserToolVersion(
                        tool_id=1,
                        version=1,
                        content_hash="hash-1",
                        effect=ToolEffect.WRITE,
                        effect_source=ToolEffectSource.UNKNOWN,
                        recovery_policy=RecoveryPolicy.MANUAL,
                        requires_approval=False,
                        verified=True,
                        mcp_connection_id=1,
                        mcp_connection_version=1,
                        mcp_config=stale_config,
                        mcp_url="http://127.0.0.1:1/stale",
                        mcp_tool_name="browser_status",
                        input_schema=old_schema,
                        mcp_annotations={},
                    )
                    db.add(version)
                    run = await create_run(db, 1, input_text="check browser")
                    await claim_run(db, run.id)
                    db.add(
                        RunTool(
                            run_id=run.id,
                            tool_id=1,
                            tool_version=1,
                            mcp_connection_id=1,
                            content_hash="hash-1",
                            requires_approval=False,
                            approval_policy={"requires_approval": False},
                        )
                    )

                app_settings = get_config().to_app_settings()
                mcp_settings = _settings()
                pool = RunMcpSessions(settings=mcp_settings)
                provider = McpToolProvider(pool, settings=mcp_settings)
                resolver = make_worker_tool_resolver(sessions, mcp_provider=provider, settings=app_settings)
                try:
                    async with sessions() as db:
                        run_row = await db.get(type(run), run.id)
                        tools, _ = await resolver(db, run_row)
                    browser_tool = next(t for t in tools if t.name == "user_tool_1_tool_browser_status")
                    token = CURRENT_TOOL_CALL_ID.set("call-ssot-1")
                    try:
                        output = await browser_tool.ainvoke({})
                    finally:
                        CURRENT_TOOL_CALL_ID.reset(token)
                    assert "connected" in output
                finally:
                    await pool.aclose()

    asyncio.run(exercise())


def test_breaking_schema_and_readonly_downgrade_still_rejected() -> None:
    async def exercise() -> None:
        server = FastMCP(
            "breaking-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="read_item", annotations=ToolAnnotations(readOnlyHint=False))
        async def read_item(item_id: str, new_required: str) -> str:
            return f"{item_id}:{new_required}"

        async with _run_fastmcp(server) as url:
            settings = _settings()
            config = {"transport": "streamable_http", "url": url, "stateful": False}

            async def deliver(payload: dict) -> str:
                return json.dumps(payload, ensure_ascii=False)

            with pytest.raises(ValueError) as exc_info:
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "read_item",
                    {"item_id": "1"},
                    None,
                    10,
                    {"type": "object", "properties": {"item_id": {"type": "string"}}, "required": ["item_id"]},
                    expected_read_only=True,
                    expected_annotations={"readOnlyHint": True},
                    result_handler=deliver,
                    settings=settings,
                )
            assert tool_exception_failure(exc_info.value) == RunCallFailure.TOOL_CHANGED

    asyncio.run(exercise())


def test_mcp_session_lost_error_maps_to_explicit_failure_code() -> None:
    err = McpSessionLostError("MCP 会话已失效")
    assert tool_exception_failure(err) == RunCallFailure.CONNECTION_FAILED
