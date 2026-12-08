import asyncio
from contextlib import asynccontextmanager
import socket

from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.base import Base
from app.services.mcp.sessions import McpSessionLostError, RunMcpSessions
import app.services.mcp.tools as mcp_tools
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.execution import ToolNotSentError


@asynccontextmanager
async def database(path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add_all([Admin(id=index, username=f"sessions-{index}", password="unused", status=1, is_deleted=0) for index in (1, 2)])
    try:
        yield sessions
    finally:
        await engine.dispose()


async def running(sessions, owner=1):
    async with sessions.begin() as db:
        run = await create_run(db, owner, input_text="检查浏览器状态")
        return await claim_run(db, run.id, lease_seconds=60)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _mcp_settings(**overrides) -> McpSettings:
    base = McpSettings(secret_key="test-secret", allow_private_networks=True)
    data = {field: getattr(base, field) for field in base.__dataclass_fields__}
    data.update(overrides)
    return McpSettings(**data)


@asynccontextmanager
async def _stateful_server():
    remote = FastMCP("stateful", json_response=True, transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    counters: dict[int, int] = {}
    deleted: list[str] = []

    @remote.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def inspect(value: str, ctx: Context) -> str:
        identity = id(ctx.session)
        counters[identity] = counters.get(identity, 0) + 1
        return f"{identity}:{counters[identity]}:{value}"

    application = remote.streamable_http_app()

    async def observe(scope, receive, send):
        if scope["type"] == "http" and scope["method"] == "DELETE":
            headers = dict(scope.get("headers") or ())
            sid = headers.get(b"mcp-session-id")
            if sid:
                deleted.append(sid.decode())
        return await application(scope, receive, send)

    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(observe, host="127.0.0.1", port=port, log_level="error"))
    task = asyncio.create_task(server.serve())
    try:
        while not server.started:
            if task.done():
                await task
            await asyncio.sleep(0.02)
        yield f"http://127.0.0.1:{port}/mcp", deleted
    finally:
        server.should_exit = True
        await task


def test_stateful_http_sessions_isolate_runs_and_send_delete_on_close() -> None:
    async def exercise() -> None:
        async with _stateful_server() as (url, deleted):
            settings = _mcp_settings()
            config = {"transport": "streamable_http", "url": url, "stateful": True}
            discovered = await mcp_tools.discover_mcp_tools(config, settings=settings)
            schema = discovered[0]["input_schema"]
            annotations = discovered[0]["annotations"]
            pool = RunMcpSessions(settings=settings)
            try:
                async def call(run_id: str, owner_id: int, value: str) -> str:
                    async def deliver(payload: dict) -> str:
                        return payload["content"][0]["text"]

                    return await mcp_tools.invoke_mcp_tool(
                        config,
                        "inspect",
                        {"value": value},
                        None,
                        10,
                        schema,
                        expected_read_only=True,
                        expected_annotations=annotations,
                        session_pool=pool,
                        session_identity={
                            "run_id": run_id,
                            "owner_id": owner_id,
                            "lease_token": f"lease-{run_id}",
                            "connection_id": 1,
                            "config_version": 1,
                            "tool_id": 1,
                        },
                        result_handler=deliver,
                        settings=settings,
                    )

                first = await call("run-a", 1, "one")
                second = await call("run-a", 1, "two")
                other = await call("run-b", 2, "other")
                assert first.split(":")[0] == second.split(":")[0]
                assert first.split(":")[1] == "1" and second.split(":")[1] == "2"
                assert other.split(":")[0] != first.split(":")[0]
                await pool.close_run("run-a")
                assert len(deleted) >= 1
            finally:
                await pool.aclose()

    asyncio.run(exercise())


def test_pool_enforces_worker_and_run_session_quotas() -> None:
    async def exercise() -> None:
        settings = _mcp_settings(session_max_per_run=1, session_max_per_worker=2)
        pool = RunMcpSessions(settings=settings)

        class _FakeSession:
            session_id = None
            tool_cache = None

        @asynccontextmanager
        async def _factory():
            yield _FakeSession()

        try:
            async def _op(_session):
                return "ok"

            await pool.invoke(
                run_id="run-1",
                owner_id=1,
                lease_token="l1",
                connection_id=1,
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9999/mcp"},
                credentials=None,
                factory=_factory,
                operation=_op,
            )
            with pytest.raises(ToolNotSentError, match="上限"):
                await pool.invoke(
                    run_id="run-1",
                    owner_id=1,
                    lease_token="l1",
                    connection_id=2,
                    config={"transport": "streamable_http", "url": "http://127.0.0.1:9999/mcp"},
                    credentials=None,
                    factory=_factory,
                    operation=_op,
                )
        finally:
            await pool.aclose()

    asyncio.run(exercise())


def test_closed_pool_rejects_new_invocations_with_session_lost() -> None:
    async def exercise() -> None:
        pool = RunMcpSessions(settings=_mcp_settings())
        await pool.aclose()
        with pytest.raises(McpSessionLostError):
            await pool.invoke(
                run_id="run-closed",
                owner_id=1,
                lease_token="l1",
                connection_id=1,
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9999/mcp"},
                credentials=None,
                factory=lambda: None,
                operation=lambda _s: None,
            )

    asyncio.run(exercise())
