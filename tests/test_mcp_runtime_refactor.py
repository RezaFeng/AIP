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
from app.core.enums.tool import ToolEffect
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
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
                    catalog_tool = McpConnectionTool(
                        id=1,
                        connection_id=1,
                        remote_name="browser_status",
                        description="Old description",
                        input_schema={"type": "object", "properties": {}, "title": "old_title"},
                        annotations={},
                        effect=ToolEffect.WRITE,
                        enabled=True,
                    )
                    db.add(catalog_tool)
                    run = await create_run(db, 1, input_text="check browser")
                    await claim_run(db, run.id)
                    db.add(
                        RunMcpTool(
                            run_id=run.id,
                            connection_id=1,
                            connection_tool_id=1,
                            remote_name="browser_status",
                            display_name="browser · browser_status",
                            description="Old description",
                            input_schema={"type": "object", "properties": {}, "title": "old_title"},
                            annotations={},
                            effect=ToolEffect.WRITE,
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
                    browser_tool = next(t for t in tools if t.name == "mcp_1_browser_status")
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


def test_stateless_closed_resource_rebuilds_without_killing_concurrent_sibling() -> None:
    import anyio
    import httpx

    async def exercise() -> None:
        pool = RunMcpSessions(settings=_settings())
        starts = 0
        first_fail_gate = asyncio.Event()
        second_started = asyncio.Event()

        class _FakeSession:
            def __init__(self, generation: int) -> None:
                self.generation = generation
                self.session_id = None
                self.tool_cache = None

        @asynccontextmanager
        async def factory():
            nonlocal starts
            starts += 1
            yield _FakeSession(starts)

        async def op_first(session: _FakeSession) -> str:
            if session.generation == 1:
                await second_started.wait()
                first_fail_gate.set()
                raise anyio.ClosedResourceError()
            return f"ok-first-gen-{session.generation}"

        async def op_second(session: _FakeSession) -> str:
            if session.generation == 1:
                second_started.set()
                await first_fail_gate.wait()
                await asyncio.sleep(5)
            return f"ok-second-gen-{session.generation}"

        config = {"transport": "streamable_http", "url": "http://127.0.0.1:9999/mcp", "stateful": False}
        common = dict(
            run_id="run-rebuild-1",
            owner_id=1,
            lease_token="lease-1",
            connection_id=1,
            config=config,
            credentials=None,
            factory=factory,
            config_version=1,
            can_retry=lambda: True,
        )
        try:
            r1, r2 = await asyncio.gather(
                pool.invoke(**common, operation=op_first),
                pool.invoke(**common, operation=op_second),
            )
            assert r1 == "ok-first-gen-2"
            assert r2 == "ok-second-gen-2"
            assert starts == 2

            sent_flag = False
            post_send_attempts = 0

            async def op_post_send_closed(session: _FakeSession) -> str:
                nonlocal sent_flag, post_send_attempts
                post_send_attempts += 1
                sent_flag = True
                raise anyio.ClosedResourceError()

            with pytest.raises(anyio.ClosedResourceError):
                await pool.invoke(
                    run_id="run-rebuild-2",
                    owner_id=1,
                    lease_token="lease-2",
                    connection_id=1,
                    config=config,
                    credentials=None,
                    factory=factory,
                    config_version=1,
                    operation=op_post_send_closed,
                    can_retry=lambda: not sent_flag,
                )
            assert post_send_attempts == 1

            sent_http = False

            async def op_post_send_error(session: _FakeSession) -> str:
                nonlocal sent_http
                sent_http = True
                raise httpx.RemoteProtocolError("server disconnected mid-response")

            with pytest.raises(httpx.RemoteProtocolError):
                await pool.invoke(
                    run_id="run-rebuild-3",
                    owner_id=1,
                    lease_token="lease-3",
                    connection_id=1,
                    config=config,
                    credentials=None,
                    factory=factory,
                    config_version=1,
                    operation=op_post_send_error,
                    can_retry=lambda: not sent_http,
                )
        finally:
            await pool.aclose()

    asyncio.run(exercise())


def test_cold_start_concurrent_calls_coalesce_single_list_tools_rpc() -> None:
    from mcp.types import ListToolsResult, Tool as McpTool
    from app.services.mcp.sdk_adapter import ManagedMcpSession

    async def exercise() -> None:
        list_calls = 0

        class _SlowInnerSession:
            async def list_tools(self, *, cursor=None):
                nonlocal list_calls
                list_calls += 1
                await asyncio.sleep(0.05)
                return ListToolsResult(
                    tools=[
                        McpTool(
                            name="browser_status",
                            description="status",
                            inputSchema={"type": "object", "properties": {}},
                        )
                    ]
                )

            async def call_tool(self, name, **kwargs):
                return CallToolResult(isError=False, content=[TextContent(type="text", text=f"called:{name}")])

        managed = ManagedMcpSession(_SlowInnerSession())
        settings = _settings()

        async def fetch():
            async def _load() -> dict[str, dict]:
                discovered = await mcp_tools._discover_session(managed, settings=settings)
                return {item["name"]: item for item in discovered}

            return await managed.get_tool_cache(_load)

        results = await asyncio.gather(*(fetch() for _ in range(4)))
        assert list_calls == 1
        assert all("browser_status" in item for item in results)

        managed.invalidate_tool_cache()
        refreshed = await fetch()
        assert list_calls == 2
        assert "browser_status" in refreshed

    asyncio.run(exercise())
