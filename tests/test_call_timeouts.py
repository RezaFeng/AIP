# -*- coding: utf-8 -*-
# @Time    : 2026-11-09 21:59:55
# @Author  : yangyuexiong
# @File    : test_call_timeouts.py

"""验证分类调用时限、MCP 完整生命周期及知识检索请求的取消。"""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
import json
from types import SimpleNamespace

import httpx
import pytest
from mcp import McpError
from mcp.types import ErrorData

from app.core.config import get_config
from app.core.enums.tool import ToolKind
from app.core.settings import AppSettings, McpSettings, ScriptSandboxSettings
import app.services.mcp.tools as mcp_tools
from app.services.tools.call_timeouts import effective_tool_timeout


def test_category_timeouts_use_agent_and_deployment_limits() -> None:
    settings = AppSettings(
        mcp=McpSettings(call_timeout_seconds=300),
        script_sandbox=ScriptSandboxSettings(execution_timeout_seconds=90),
    )
    assert effective_tool_timeout(600, kind=ToolKind.MCP, settings=settings) == 300
    assert effective_tool_timeout(120, kind=ToolKind.MCP, settings=settings) == 120
    assert effective_tool_timeout(600, kind=ToolKind.SCRIPT, settings=settings) == 90
    assert effective_tool_timeout(45, kind=ToolKind.SCRIPT, settings=settings) == 45
    assert effective_tool_timeout(600, tool_name="read_file", settings=settings) == 600


@pytest.mark.parametrize("mode", ["success", "initialize", "discover", "invoke", "combined"])
def test_mcp_call_deadline_covers_all_phases(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """连接、初始化、结构复核和远端调用共享一次预算，任何阶段卡住都会关闭连接。"""
    config = get_config()
    monkeypatch.setattr(config, "MCP_CALL_TIMEOUT_SECONDS", 0.12)
    phases = []
    session_closed = []
    connection_closed = []
    timeouts = []
    schema = {
        "type": "object",
    }

    async def phase(name: str) -> None:
        """模拟异步远端响应，组合场景每阶段未超时但总和超出单次 MCP 预算。"""
        phases.append(name)
        await asyncio.sleep(0.05 if mode == "combined" else 0.3 if mode == name else 0)

    @asynccontextmanager
    async def connection(url, token, read_timeout, **_kwargs):
        """模拟 MCP 传输生命周期，仅验证正式客户端入口的计时和资源清理。"""
        timeouts.append(read_timeout)
        try:
            yield None, None, None
        finally:
            connection_closed.append(True)

    class Session:
        """保留 SDK 接口和请求超时参数的本地替身。"""

        def __init__(self, read, write, *, read_timeout_seconds):
            """确认握手和分页请求也配置了会话默认超时。"""
            assert read_timeout_seconds == timedelta(seconds=0.12)

        async def __aenter__(self):
            """进入会话。"""
            return self

        async def __aexit__(self, *args):
            """超时及正常结束均关闭会话。"""
            session_closed.append(True)

        async def initialize(self):
            """模拟协议初始化。"""
            await phase("initialize")

        async def call_tool(self, name, *, arguments, read_timeout_seconds):
            """模拟真正工具调用，并确认请求时限与会话预算一致。"""
            assert read_timeout_seconds == timedelta(seconds=0.12)
            await phase("invoke")
            return SimpleNamespace(
                isError=False,
                model_dump=lambda **kwargs: {
                    "isError": False,
                    "content": [],
                },
            )

    async def discover(session, **_kwargs):
        """模拟正式调用前的工具结构复核。"""
        await phase("discover")
        return [
            {
                "name": "review",
                "input_schema": schema,
                "read_only": True,
            },
        ]

    monkeypatch.setattr(mcp_tools, "_mcp_connection", connection)
    monkeypatch.setattr(mcp_tools, "ClientSession", Session)
    monkeypatch.setattr(mcp_tools, "_discover_session", discover)

    async def exercise() -> None:
        """从实际 MCP 调用服务入口验证成功及各阶段超时。"""
        config = {"transport": "streamable_http", "url": "https://mcp.example/mcp"}

        async def handle_result(payload):
            return json.dumps(payload, ensure_ascii=False)

        if mode == "success":
            assert '"isError": false' in await mcp_tools.invoke_mcp_tool(
                config,
                "review",
                {},
                None,
                300,
                schema,
                result_handler=handle_result,
                settings=get_config().to_mcp_settings(),
            )
        else:
            with pytest.raises(TimeoutError):
                await mcp_tools.invoke_mcp_tool(
                    config,
                    "review",
                    {},
                    None,
                    300,
                    schema,
                    result_handler=handle_result,
                    settings=get_config().to_mcp_settings(),
                )
        assert timeouts == [0.12] and connection_closed == [True] and session_closed == [True]
        if mode == "initialize":
            assert phases == ["initialize"]
        if mode == "combined":
            assert phases == ["initialize", "discover", "invoke"]

    asyncio.run(exercise())


def test_mcp_discovery_and_sdk_timeout_normalization(monkeypatch: pytest.MonkeyPatch) -> None:
    """发现也受单次时限保护，并将 SDK/任务组包装超时保持为可识别的工具超时。"""
    monkeypatch.setattr(get_config(), "MCP_DISCOVERY_TIMEOUT_SECONDS", 0.03)
    closed = []

    @asynccontextmanager
    async def stalled_connection(config, credentials, read_timeout, **_kwargs):
        """模拟建连阶段停滞，不启动真实网络请求。"""
        assert read_timeout == 0.03
        try:
            await asyncio.sleep(1)
            yield None, None, None
        finally:
            closed.append(True)

    monkeypatch.setattr(mcp_tools, "_mcp_connection", stalled_connection)

    async def exercise() -> None:
        """验证总时限及 SDK 标准超时均进入同一可操作类别。"""
        with pytest.raises(TimeoutError):
            await mcp_tools.discover_mcp_tools({"transport": "streamable_http", "url": "https://mcp.example/mcp"}, settings=get_config().to_mcp_settings())
        assert closed == [True]
        for error in (
            httpx.ReadTimeout("private-detail"),
            McpError(ErrorData(code=408, message="private-detail")),
            ExceptionGroup("private-group", [TimeoutError("private-detail")]),
        ):
            with pytest.raises(TimeoutError, match="MCP 单次操作超时"):
                async with mcp_tools._mcp_deadline(1):
                    raise error
        with pytest.raises(ValueError, match="schema changed"):
            async with mcp_tools._mcp_deadline(1):
                raise ValueError("schema changed")

    asyncio.run(exercise())
