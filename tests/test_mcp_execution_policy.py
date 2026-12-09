import asyncio
import hashlib
import json
from pathlib import Path

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from mcp.types import CallToolResult, TextContent
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.tool import ToolInvocation
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import create_run
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import ToolNotSentError


class TicketModel(FakeMessagesListChatModel):
    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self


@pytest.mark.parametrize("outcome", ["success", "response_lost", "not_sent", "prior_unknown"])
def test_approved_write_executes_once_and_keeps_delivery_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str) -> None:
    calls = []

    async def invoke(auth, name, arguments, timeout, **kwargs):
        assert name == "create_ticket"
        assert arguments == {"title": "修复登录问题"}
        if outcome == "not_sent":
            raise ToolNotSentError("业务调用尚未发送")
        calls.append(dict(arguments))
        if outcome == "response_lost":
            raise ConnectionError("private upstream connection closed")
        return CallToolResult(content=[TextContent(type="text", text='{"ticket_id": "T-1"}')], isError=False)

    monkeypatch.setattr("app.services.mcp.tool_source.call_mcp_tool", invoke)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'mcp-write.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        schema = {
            "type": "object",
            "properties": {"title": {"type": "string"}},
            "required": ["title"],
            "additionalProperties": False,
        }
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="ticket-owner", password="unused", role="user", status=1, is_deleted=0),
                        McpConnection(
                            id=1,
                            owner_id=1,
                            name="tickets",
                            version=1,
                            config={"transport": "streamable_http", "url": "https://mcp.example.com/mcp", "auth_type": "none", "headers": {}},
                            enabled=True,
                            approval_mode="always",
                            share_credentials=False,
                        ),
                        McpConnectionTool(
                            id=3,
                            connection_id=1,
                            remote_name="create_ticket",
                            description="创建一张工单",
                            input_schema=schema,
                            annotations={},
                            effect="write",
                            enabled=True,
                        ),
                    ]
                )
                run = await create_run(db, 1, input_text="创建一张登录问题工单")
                db.add(
                    RunMcpTool(
                        run_id=run.id,
                        connection_id=1,
                        connection_tool_id=3,
                        remote_name="create_ticket",
                        display_name="tickets · create_ticket",
                        description="创建一张工单",
                        input_schema=schema,
                        annotations={},
                        effect="write",
                        requires_approval=True,
                        approval_policy={"mode": "always", "requires_approval": True},
                    )
                )
                if outcome == "prior_unknown":
                    arguments = {"title": "修复登录问题"}
                    db.add(
                        ToolInvocation(
                            run_id=run.id,
                            call_id="previous-unknown-operation",
                            mcp_connection_id=1,
                            mcp_tool_name="create_ticket",
                            state="unknown",
                            arguments_hash=hashlib.sha256(
                                json.dumps(arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode()
                            ).hexdigest(),
                            failure_code="external_result_unknown",
                        )
                    )
            model = TicketModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": mcp_model_tool_name(1, "create_ticket"),
                                "args": {"title": "修复登录问题"},
                                "id": "create-one-ticket",
                            }
                        ],
                    ),
                    AIMessage(content="已创建工单 T-1"),
                ]
            )
            options = {
                "resolve_tools": make_worker_tool_resolver(sessions),
                "lease_seconds": 10,
                "poll_seconds": 0.05,
            }
            paused = await execute_text_run(sessions, run.id, model, tmp_path / "checkpoints.db", **options)
            assert paused.state == "interrupted"
            assert calls == []
            async with sessions.begin() as db:
                await resolve_interrupt(db, run.id, 1, "approve")
            result = await execute_text_run(sessions, run.id, model, tmp_path / "checkpoints.db", resume=True, **options)
            assert len(calls) == (0 if outcome in ("not_sent", "prior_unknown") else 1)
            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id))).all()
                assert len(invocations) == 1
                if outcome == "success":
                    assert result.state == "completed", result.failure_code
                    assert invocations[0].state == "completed"
                elif outcome == "not_sent":
                    assert result.state == "completed"
                    assert invocations[0].state == "failed"
                    assert invocations[0].failure_code != "external_result_unknown"
                else:
                    assert result.state == "failed"
                    assert invocations[0].state == "unknown"
                    assert invocations[0].failure_code == "external_result_unknown"
        finally:
            await engine.dispose()

    asyncio.run(exercise())
