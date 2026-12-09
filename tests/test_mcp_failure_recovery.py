"""验证 MCP 只读错误反馈、参数修正及运行失败分类。"""

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from mcp.types import CallToolResult, TextContent
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRunEvent
from app.models.tool import ToolInvocation
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name
import app.services.mcp.client as mcp_client
from app.services.mcp.tool_source import deliver_mcp_call_result
from app.services.runs.lifecycle import create_run
from app.services.runs.queries import load_run_calls
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import RemoteToolError
from app.services.tools.registry import ToolContext

SCHEMA = {
    "type": "object",
    "properties": {
        "libraryId": {
            "type": "string",
        },
    },
    "required": ["libraryId"],
}
REDIRECT = "Library /old/library has been redirected to this library: /websites/fastapi_tiangolo."


def mock_mcp(monkeypatch: pytest.MonkeyPatch, mode: str, calls: list) -> None:
    class Session:
        async def call_tool(self, name, arguments, **kwargs):
            calls.append(arguments["libraryId"])
            if mode == "http":
                raise httpx.HTTPStatusError("private-upstream", request=httpx.Request("POST", "https://private.invalid"), response=httpx.Response(503))
            error = arguments["libraryId"] == "/old/library"
            text = "private-remote-" * 2500 if mode == "large" else REDIRECT if error else "FastAPI documentation"
            return CallToolResult(isError=error, content=[TextContent(type="text", text=text)])

    @asynccontextmanager
    async def open_session(*args, **kwargs):
        yield Session()

    monkeypatch.setattr(mcp_client, "open_mcp_session", open_session)


@pytest.mark.parametrize("mode", ["redirect", "http"])
def test_mcp_failure_in_real_graph(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """只读库迁移可由模型修正；真正的工具传输失败不再标记为模型失败。"""
    calls = []
    mock_mcp(monkeypatch, mode, calls)
    observed = []

    class Model(FakeMessagesListChatModel):
        def bind_tools(self, tools, **kwargs):
            """绑定正式 worker 注册的工具。"""
            return self

        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            """确认模型看到了错误消息与迁移目标，再允许返回纠正后的调用。"""
            feedback = [m for m in messages if isinstance(m, ToolMessage) and m.status == "error"]
            if feedback:
                payload = json.loads(feedback[-1].content)
                assert payload["error"] == "remote_error"
                if mode == "redirect":
                    assert REDIRECT in feedback[-1].content
                observed.append(payload)
            return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)

    async def exercise():
        """在隔离数据库与检查点中执行真实 MCP 工具链。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'mcp.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all([
                    Admin(id=1, username="mcp-owner", password="unused", status=1, is_deleted=0),
                    McpConnection(
                        id=1,
                        owner_id=1,
                        name="context7",
                        version=1,
                        config={"transport": "streamable_http", "url": "https://mcp.example.com/mcp", "auth_type": "none", "headers": {}},
                        enabled=True,
                        approval_mode="never",
                        share_credentials=False,
                    ),
                    McpConnectionTool(
                        id=3,
                        connection_id=1,
                        remote_name="query-docs",
                        description="查询文档",
                        input_schema=SCHEMA,
                        annotations={"readOnlyHint": True},
                        effect="read",
                        enabled=True,
                    ),
                ])
                run = await create_run(db, 1, input_text="查询文档")
                db.add(
                    RunMcpTool(
                        run_id=run.id,
                        connection_id=1,
                        connection_tool_id=3,
                        remote_name="query-docs",
                        display_name="context7 · query-docs",
                        description="查询文档",
                        input_schema=SCHEMA,
                        annotations={"readOnlyHint": True},
                        effect="read",
                        requires_approval=False,
                        approval_policy={"requires_approval": False},
                    )
                )
            tool_name = mcp_model_tool_name(1, "query-docs")
            model = Model(responses=[
                AIMessage(content="", tool_calls=[{
                    "name": tool_name,
                    "args": {
                        "libraryId": "/old/library",
                    },
                    "id": "old-call",
                }]),
                AIMessage(content="", tool_calls=[{
                    "name": tool_name,
                    "args": {
                        "libraryId": "/websites/fastapi_tiangolo",
                    },
                    "id": "corrected-call",
                }]),
                AIMessage(content="查询成功"),
            ])
            result = await execute_text_run(
                sessions, run.id, model, tmp_path / "checkpoints.db", resolve_tools=make_worker_tool_resolver(sessions), lease_seconds=10, poll_seconds=0.05,
            )
            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id).order_by(ToolInvocation.id))).all()
                events = (await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run.id))).all()
                public_calls = (await load_run_calls(db, 1, [run.id]))[run.id]
                public = json.dumps([c.model_dump(mode="json") for c in public_calls]) + str([e.to_dict() for e in events])
                assert all(secret not in public for secret in (REDIRECT, "/old/library", "private-upstream", "private.invalid"))
                assert invocations[0].state == "failed" and invocations[0].failure_code == "remote_error"
                if mode == "http":
                    assert result.state == "completed" and result.failure_code is None
                    assert invocations[0].state == "failed" and invocations[0].failure_code == "remote_error"
                    assert calls == ["/old/library", "/websites/fastapi_tiangolo"]
                else:
                    assert result.state == "completed" and result.failure_code is None
                    assert calls == ["/old/library", "/websites/fastapi_tiangolo"]
                    assert observed and invocations[1].state == "completed"
                    assert [c.status for c in public_calls] == ["failed", "succeeded"]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize("read_only,mode", [(False, "redirect"), (True, "large")])
def test_mcp_write_errors_still_stop_and_read_feedback_is_bounded(monkeypatch: pytest.MonkeyPatch, read_only: bool, mode: str) -> None:
    calls = []
    mock_mcp(monkeypatch, mode, calls)

    async def exercise():
        auth = mcp_client.resolve_auth_material({"transport": "streamable_http", "url": "https://mcp.example.com/mcp"}, None)
        raw = await mcp_client.call_mcp_tool(auth, "query-docs", {"libraryId": "/old/library"}, 10, expected_read_only=read_only)
        with pytest.raises(RemoteToolError) as failure:
            await deliver_mcp_call_result(
                raw,
                ToolContext(None, "run-err", 1, "lease-1"),
                tool_name="query-docs",
                secrets=(),
                expected_read_only=read_only,
            )
        payload = json.loads(str(failure.value))
        assert payload["error"] == "remote_error" and payload["confirmed_failure"] is True
        if read_only:
            assert payload["truncated"] is True and "remote_result" not in payload
            assert "private-remote" not in str(failure.value)
            assert len(str(failure.value).encode()) < 16 * 1024
        else:
            assert REDIRECT in str(failure.value)
        assert calls == ["/old/library"]

    asyncio.run(exercise())
