import asyncio
import base64
from contextlib import asynccontextmanager
import json
from pathlib import Path
import socket

from cryptography.fernet import Fernet
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ImageContent, TextContent, ToolAnnotations
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.api.v1 import agents as agents_api, mcp_connections as mcp_api
from app.core.config import get_config
from app.core.enums.run import InterruptDecision, RunState
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.tool import ToolInvocation
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name, snapshot_run_mcp_tools
from app.services.mcp.tool_source import create_worker_mcp_tool_source
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import create_run
from app.services.tools.assembly import make_worker_tool_resolver


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@asynccontextmanager
async def _db(path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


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
