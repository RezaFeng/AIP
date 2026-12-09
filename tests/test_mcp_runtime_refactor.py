import asyncio
from contextlib import asynccontextmanager
import json
import socket
import time
from types import SimpleNamespace

from cryptography.fernet import Fernet
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ErrorData, TextContent, ToolAnnotations
from mcp import McpError
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.core.config import get_config
from app.core.credentials import encrypt_credentials
from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ToolEffect
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.services.mcp.client import (
    McpSessionLostError,
    McpSessionPool,
    _McpClientSession,
    _TransportControl,
    call_mcp_tool,
    resolve_auth_material,
)
from app.services.mcp.tool_source import create_worker_mcp_tool_source, deliver_mcp_call_result
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import (
    TOOL_RUNTIME_CONFIG_KEY,
    RemoteToolError,
    ToolInvocationRuntime,
    is_confirmed_tool_error,
    redact_sensitive_value,
    tool_argument_error_content,
)
from app.services.tools.failures import tool_exception_failure
from app.services.tools.registry import ToolContext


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
async def _run_fastmcp(server: FastMCP, *, method_log: list[str] | None = None):
    port = _free_port()
    app = server.streamable_http_app()

    async def observe(scope, receive, send):
        if method_log is not None and scope["type"] == "http" and scope["method"] == "POST":
            chunks: list[bytes] = []

            async def wrapped_receive():
                message = await receive()
                if message["type"] == "http.request":
                    chunks.append(message.get("body", b""))
                    if not message.get("more_body", False):
                        try:
                            parsed = json.loads(b"".join(chunks).decode("utf-8"))
                            if isinstance(parsed, dict) and isinstance(parsed.get("method"), str):
                                method_log.append(parsed["method"])
                        except Exception:
                            pass
                return message

            return await app(scope, wrapped_receive, send)
        return await app(scope, receive, send)

    config = uvicorn.Config(observe, host="127.0.0.1", port=port, log_level="error")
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
    base = McpSettings(secret_key="test-secret-key")
    data = {field: getattr(base, field) for field in base.__dataclass_fields__}
    data.update(overrides)
    return McpSettings(**data)


def test_redact_sensitive_value_preserves_plain_headers_and_redacts_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
    encrypted = encrypt_credentials("secret-token-999", {"X-Internal-Auth": "top-secret-header"})
    auth = resolve_auth_material(
        {
            "transport": "streamable_http",
            "url": "http://127.0.0.1:8000/mcp",
            "auth_type": "bearer",
            "headers": {"X-Version": "1"},
        },
        encrypted,
    )
    assert "1" not in auth.redact_secrets
    assert "secret-token-999" in auth.redact_secrets
    assert "top-secret-header" in auth.redact_secrets

    dom_snapshot = "[ref=e1] button 'Submit' version 1\n[ref=e2] link 'Home'"
    markdown_text = "[首页](https://example.com) with secret-token-999 and top-secret-header"
    payload = {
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
            "note": "contains secret-token-999 inside version 1",
        },
    }

    redacted = redact_sensitive_value(payload, secrets=auth.redact_secrets)
    assert redacted["content"][0]["text"] == dom_snapshot
    assert redacted["content"][1]["text"] == "[首页](https://example.com) with [已脱敏] and [已脱敏]"
    assert redacted["structuredContent"]["token_count"] == 128
    assert redacted["structuredContent"]["prompt_tokens"] == 64
    assert redacted["structuredContent"]["table_headers"] == ["col_a", "col_b"]
    assert redacted["structuredContent"]["authorization"] == "[已脱敏]"
    assert redacted["structuredContent"]["api_key"] == "[已脱敏]"
    assert redacted["structuredContent"]["cookie"] == "[已脱敏]"
    assert redacted["structuredContent"]["password"] == "[已脱敏]"
    assert redacted["structuredContent"]["note"] == "contains [已脱敏] inside version 1"


def test_stateless_http_calls_run_concurrently_without_runtime_list_tools() -> None:
    async def exercise() -> None:
        server = FastMCP(
            "concurrent-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="slow_a", annotations=ToolAnnotations(readOnlyHint=True))
        async def slow_a() -> str:
            await asyncio.sleep(0.25)
            return "result-a"

        @server.tool(name="slow_b", annotations=ToolAnnotations(readOnlyHint=True))
        async def slow_b() -> str:
            await asyncio.sleep(0.25)
            return "result-b"

        methods: list[str] = []
        async with _run_fastmcp(server, method_log=methods) as url:
            settings = _settings()
            auth = resolve_auth_material({"transport": "streamable_http", "url": url, "stateful": False}, None)
            pool = McpSessionPool(settings=settings)
            try:
                async def call_one(tool_name: str) -> str:
                    res = await call_mcp_tool(
                        auth,
                        tool_name,
                        {},
                        10,
                        expected_read_only=True,
                        session_pool=pool,
                        run_id="run-concurrent",
                        owner_id=1,
                        connection_id=1,
                        settings=settings,
                    )
                    return res.content[0].text

                await call_one("slow_a")
                started = time.perf_counter()
                res_a, res_b = await asyncio.gather(call_one("slow_a"), call_one("slow_b"))
                elapsed = time.perf_counter() - started
                assert res_a == "result-a"
                assert res_b == "result-b"
                assert elapsed < 0.45, f"Stateless HTTP calls were serialized: elapsed={elapsed:.3f}s"
                assert "tools/list" not in methods
                assert methods.count("tools/call") == 3
            finally:
                await pool.aclose()

    asyncio.run(exercise())


def test_write_mcp_tool_is_error_returns_structured_feedback_for_model(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())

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

        async with _run_fastmcp(server) as endpoint, database(tmp_path / "err.db") as sessions:
            settings = _settings()
            encrypted = encrypt_credentials(None, {"X-Custom": "secret-xyz"})
            auth = resolve_auth_material(
                {"transport": "streamable_http", "url": endpoint, "stateful": False, "auth_type": "none"},
                encrypted,
            )
            response = await call_mcp_tool(auth, "open_tab", {"url": "https://example.com"}, 10, settings=settings)
            ctx = ToolContext(sessions, "run-err", 1, "lease-1", settings=get_config().to_app_settings())
            with pytest.raises(RemoteToolError) as exc_info:
                await deliver_mcp_call_result(
                    response,
                    ctx,
                    tool_name="open_tab",
                    secrets=auth.redact_secrets,
                    expected_read_only=False,
                )

            content = tool_argument_error_content(exc_info.value)
            assert is_confirmed_tool_error(content) is True
            parsed = json.loads(content)
            assert parsed["error"] == "remote_error"
            assert parsed["confirmed_failure"] is True
            assert "secret-xyz" not in content
            assert "tab blocked for https://example.com" in content

    asyncio.run(exercise())


def test_runtime_reads_live_connection_ssot_and_delivers_clean_unwrapped_result(tmp_path) -> None:
    async def exercise() -> None:
        server = FastMCP(
            "ssot-test",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="browser_status", description="Updated description")
        async def browser_status(verbose: bool = False) -> dict:
            return {"connected": True, "verbose": verbose}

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
                source = create_worker_mcp_tool_source(settings=_settings())
                resolver = make_worker_tool_resolver(sessions, source_overrides={"mcp": source}, settings=app_settings)
                try:
                    async with sessions() as db:
                        run_row = await db.get(type(run), run.id)
                        toolset = await resolver(db, run_row)
                    browser_tool = next(t for t in toolset.tools if t.name == "mcp_1_browser_status")
                    output = await browser_tool.ainvoke(
                        {},
                        config={"configurable": {TOOL_RUNTIME_CONFIG_KEY: ToolInvocationRuntime(tool_call_id="call-ssot-1")}},
                    )
                    assert json.loads(output) == {"connected": True, "verbose": False}
                finally:
                    await source.aclose()

    asyncio.run(exercise())


def test_cancellation_notification_sent_only_on_cancel_or_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    async def exercise() -> None:
        cancelled_ids: list[int] = []

        async def cancel_remote(request_id, _protocol_version) -> None:
            cancelled_ids.append(request_id)

        control = _TransportControl(cancel_remote=cancel_remote, get_session_id=lambda: None, protocol_version="2025-06-18")
        session = _McpClientSession.__new__(_McpClientSession)
        session._transport_control = control
        session._request_id = 10

        async def raise_jsonrpc_error(_self, *_args, **_kwargs):
            raise McpError(ErrorData(code=-32602, message="Invalid params"))

        fake_request = SimpleNamespace(root=SimpleNamespace(method="tools/call"))
        monkeypatch.setattr(_McpClientSession.__mro__[1], "send_request", raise_jsonrpc_error)
        with pytest.raises(McpError):
            await session.send_request(fake_request, object())
        assert cancelled_ids == []

        async def raise_timeout(_self, *_args, **_kwargs):
            raise TimeoutError("timed out")

        monkeypatch.setattr(_McpClientSession.__mro__[1], "send_request", raise_timeout)
        with pytest.raises(TimeoutError):
            await session.send_request(fake_request, object())
        assert cancelled_ids == [10]

    asyncio.run(exercise())


def test_mcp_session_lost_error_maps_to_explicit_failure_code() -> None:
    err = McpSessionLostError("MCP 会话已失效")
    assert tool_exception_failure(err) == RunCallFailure.CONNECTION_FAILED


def test_stateless_closed_resource_rebuilds_without_killing_concurrent_sibling() -> None:
    import anyio
    import httpx

    async def exercise() -> None:
        pool = McpSessionPool(settings=_settings())
        starts = 0
        first_fail_gate = asyncio.Event()
        second_started = asyncio.Event()

        class _FakeSession:
            def __init__(self, generation: int) -> None:
                self.generation = generation
                self.session_id = None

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

        common = dict(
            run_id="run-rebuild-1",
            owner_id=1,
            connection_id=1,
            fingerprint="fp-1",
            stateful=False,
            factory=factory,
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
                    connection_id=1,
                    fingerprint="fp-1",
                    stateful=False,
                    factory=factory,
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
                    connection_id=1,
                    fingerprint="fp-1",
                    stateful=False,
                    factory=factory,
                    operation=op_post_send_error,
                    can_retry=lambda: not sent_http,
                )
        finally:
            await pool.aclose()

    asyncio.run(exercise())


def test_cold_start_concurrent_calls_coalesce_single_session_init() -> None:
    async def exercise() -> None:
        pool = McpSessionPool(settings=_settings())
        starts = 0

        class _FakeSession:
            session_id = None

        @asynccontextmanager
        async def factory():
            nonlocal starts
            starts += 1
            await asyncio.sleep(0.05)
            yield _FakeSession()

        try:
            results = await asyncio.gather(
                *(
                    pool.invoke(
                        run_id="run-coalesce",
                        owner_id=1,
                        connection_id=1,
                        fingerprint="fp-coalesce",
                        stateful=False,
                        factory=factory,
                        operation=lambda _s: asyncio.sleep(0, result="ok"),
                    )
                    for _ in range(4)
                )
            )
            assert starts == 1
            assert results == ["ok", "ok", "ok", "ok"]
        finally:
            await pool.aclose()

    asyncio.run(exercise())
