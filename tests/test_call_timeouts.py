import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace

import httpx
from mcp import McpError
from mcp.types import CallToolResult, ErrorData, TextContent
import pytest

from app.core.config import get_config
from app.core.enums.tool import ToolKind
from app.core.settings import AppSettings, McpSettings, ScriptSandboxSettings
import app.services.mcp.client as mcp_client
from app.services.tools.execution import ToolNotSentTimeoutError, effective_tool_timeout


def test_category_timeouts_use_agent_and_deployment_limits() -> None:
    settings = AppSettings(
        mcp=McpSettings(call_timeout_seconds=300),
        script_sandbox=ScriptSandboxSettings(execution_timeout_seconds=90),
    )
    assert effective_tool_timeout(600, kind=ToolKind.MCP, settings=settings) == 300
    assert effective_tool_timeout(120, kind=ToolKind.MCP, settings=settings) == 120
    assert effective_tool_timeout(600, kind=ToolKind.SCRIPT, settings=settings) == 90
    assert effective_tool_timeout(45, kind=ToolKind.SCRIPT, settings=settings) == 45
    assert effective_tool_timeout(600, settings=settings) == 600


@pytest.mark.parametrize("mode", ["success", "initialize", "invoke", "combined"])
def test_mcp_call_deadline_covers_all_phases(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    config = get_config()
    monkeypatch.setattr(config, "MCP_CALL_TIMEOUT_SECONDS", 0.12)
    phases = []
    session_closed = []
    connection_closed = []

    async def phase(name: str) -> None:
        phases.append(name)
        await asyncio.sleep(0.08 if mode == "combined" else 0.3 if mode == name else 0)

    @asynccontextmanager
    async def fake_stream(url, *, http_client, terminate_on_close=False):
        try:
            yield None, None, lambda: None
        finally:
            connection_closed.append(True)

    class Session:
        def __init__(self, read, write, *, read_timeout_seconds, control):
            assert read_timeout_seconds == timedelta(seconds=0.12)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            session_closed.append(True)

        async def initialize(self):
            await phase("initialize")
            return SimpleNamespace(protocolVersion="2025-06-18")

        async def call_tool(self, name, *, arguments, read_timeout_seconds, progress_callback=None):
            assert read_timeout_seconds == timedelta(seconds=0.12)
            await phase("invoke")
            return CallToolResult(isError=False, content=[TextContent(type="text", text="ok")])

    monkeypatch.setattr(mcp_client, "streamable_http_client", fake_stream)
    monkeypatch.setattr(mcp_client, "_McpClientSession", Session)

    async def exercise() -> None:
        auth = mcp_client.resolve_auth_material({"transport": "streamable_http", "url": "https://mcp.example/mcp"}, None)
        if mode == "success":
            result = await mcp_client.call_mcp_tool(auth, "review", {}, 300, settings=get_config().to_mcp_settings())
            assert result.content[0].text == "ok"
        elif mode == "initialize":
            with pytest.raises(ToolNotSentTimeoutError):
                await mcp_client.call_mcp_tool(auth, "review", {}, 300, settings=get_config().to_mcp_settings())
        else:
            with pytest.raises(TimeoutError):
                await mcp_client.call_mcp_tool(auth, "review", {}, 300, settings=get_config().to_mcp_settings())
        assert connection_closed == [True] and session_closed == [True]
        if mode == "initialize":
            assert phases == ["initialize"]
        if mode == "combined":
            assert phases == ["initialize", "invoke"]

    asyncio.run(exercise())


def test_mcp_discovery_and_sdk_timeout_normalization(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_config(), "MCP_DISCOVERY_TIMEOUT_SECONDS", 0.03)
    closed = []

    @asynccontextmanager
    async def stalled_open(auth, timeout_seconds, **_kwargs):
        assert timeout_seconds == 0.03
        try:
            await asyncio.sleep(1)
            yield None
        finally:
            closed.append(True)

    monkeypatch.setattr(mcp_client, "open_mcp_session", stalled_open)

    async def exercise() -> None:
        with pytest.raises(TimeoutError):
            await mcp_client.discover_mcp_tools(
                {"transport": "streamable_http", "url": "https://mcp.example/mcp"},
                settings=get_config().to_mcp_settings(),
            )
        assert closed == [True]
        for error in (
            httpx.ReadTimeout("private-detail"),
            McpError(ErrorData(code=408, message="private-detail")),
            ExceptionGroup("private-group", [TimeoutError("private-detail")]),
        ):
            assert mcp_client.is_mcp_timeout(error) is True
        assert mcp_client.is_mcp_timeout(ValueError("schema changed")) is False

    asyncio.run(exercise())
