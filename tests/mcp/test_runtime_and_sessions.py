# -*- coding: utf-8 -*-
"""验证 MCP 有状态会话隔离、运行时解耦、迁移 099 与失败分类恢复。"""

import app.services.mcp.client as mcp_client
import asyncio
import httpx
import json
import os
import pytest
import sqlite3
import subprocess
import sys
import time
import uvicorn
from contextlib import asynccontextmanager
from cryptography.fernet import Fernet
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from mcp import McpError
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ErrorData, TextContent, ToolAnnotations
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from types import SimpleNamespace
from app.api.v1 import agents as agents_api, mcp_connections as mcp_api, tools as tools_api
from app.core.config import get_config
from app.core.credentials import encrypt_credentials
from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ToolEffect
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.core.settings import McpSettings
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRunEvent, AgentRunMessage
from app.models.tool import ToolInvocation
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import load_run_mcp_tools, mcp_model_tool_name, snapshot_run_mcp_tools
from app.services.mcp.client import (
    McpSessionLostError,
    McpSessionPool,
    _McpClientSession,
    _TransportControl,
    call_mcp_tool,
    discover_mcp_tools,
    resolve_auth_material,
)
from app.services.mcp.tool_source import create_worker_mcp_tool_source, deliver_mcp_call_result
from app.services.runs.lifecycle import claim_run, create_run
from app.services.runs.queries import load_run_calls
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import (
    RemoteToolError,
    TOOL_RUNTIME_CONFIG_KEY,
    ToolInvocationRuntime,
    ToolNotSentError,
    is_confirmed_tool_error,
    redact_sensitive_value,
    tool_argument_error_content,
    tool_exception_failure,
)
from app.services.tools.registry import ToolContext
from tests.mcp._helpers import empty_db, empty_db as _database, free_port as _free_port, serve_fastmcp as _run_fastmcp
from tests.support.paths import REPO_ROOT


# ── test_mcp_run_sessions ──

def _mcp_settings(**overrides) -> McpSettings:
    base = McpSettings(secret_key="test-secret")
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
            auth = resolve_auth_material(config, None)
            discovered = await discover_mcp_tools(config, settings=settings)
            assert discovered[0]["name"] == "inspect"
            pool = McpSessionPool(settings=settings)
            try:
                async def call(run_id: str, owner_id: int, value: str) -> str:
                    res = await call_mcp_tool(
                        auth,
                        "inspect",
                        {"value": value},
                        10,
                        expected_read_only=True,
                        session_pool=pool,
                        run_id=run_id,
                        owner_id=owner_id,
                        connection_id=1,
                        settings=settings,
                    )
                    return res.content[0].text

                first = await call("run-a", 1, "one")
                second = await call("run-a", 1, "two")
                other = await call("run-b", 2, "other")
                assert first.split(":")[0] == second.split(":")[0]
                assert first.split(":")[1] == "1" and second.split(":")[1] == "2"
                assert other.split(":")[0] != first.split(":")[0]
                await pool.close_run("run-a", lost=True)
                assert "run-a" in pool._lost_runs
                assert "run-a" not in pool._by_run
                await pool.close_run("run-a", lost=False)
                assert "run-a" not in pool._lost_runs
                assert len(deleted) >= 1
            finally:
                await pool.aclose()

    asyncio.run(exercise())


def test_pool_enforces_worker_and_run_session_quotas() -> None:
    async def exercise() -> None:
        settings = _mcp_settings(session_max_per_run=1, session_max_per_worker=2)
        pool = McpSessionPool(settings=settings)

        class _FakeSession:
            session_id = None

        @asynccontextmanager
        async def _factory():
            yield _FakeSession()

        try:
            async def _op(_session):
                return "ok"

            await pool.invoke(
                run_id="run-1",
                owner_id=1,
                connection_id=1,
                fingerprint="fp-1",
                stateful=False,
                factory=_factory,
                operation=_op,
            )
            with pytest.raises(ToolNotSentError, match="上限"):
                await pool.invoke(
                    run_id="run-1",
                    owner_id=1,
                    connection_id=2,
                    fingerprint="fp-2",
                    stateful=False,
                    factory=_factory,
                    operation=_op,
                )
        finally:
            await pool.aclose()

    asyncio.run(exercise())


def test_closed_pool_rejects_new_invocations_with_session_lost() -> None:
    async def exercise() -> None:
        pool = McpSessionPool(settings=_mcp_settings())
        await pool.aclose()
        with pytest.raises(McpSessionLostError):
            await pool.invoke(
                run_id="run-closed",
                owner_id=1,
                connection_id=1,
                fingerprint="fp-1",
                stateful=False,
                factory=lambda: None,
                operation=lambda _s: None,
            )

    asyncio.run(exercise())


# ── test_mcp_runtime_refactor ──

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

        async with _run_fastmcp(server) as endpoint, empty_db(tmp_path / "err.db") as sessions:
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
            async with empty_db(tmp_path / "ssot.db") as sessions:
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


# ── test_mcp_phase2_decoupling ──

def _build_api_app(sessions, current_user: dict[str, Admin]) -> FastAPI:
    api = FastAPI()
    register_exception_handlers(api, debug=True)
    api.include_router(mcp_api.router, prefix="/api/v1")
    api.include_router(agents_api.router, prefix="/api/v1")
    api.include_router(tools_api.router, prefix="/api/v1")

    async def override_db():
        async with sessions() as db:
            yield db

    async def override_admin():
        return current_user["actor"]

    api.dependency_overrides[get_db_session] = override_db
    api.dependency_overrides[get_current_admin] = override_admin
    return api


def test_migration_099_losslessly_migrates_legacy_mcp_data(tmp_path: Path) -> None:
    db_file = tmp_path / "m099.db"
    env = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(db_file),
    }

    def migrate(*args: str) -> None:
        proc = subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr

    migrate("upgrade", "098")

    def insert_row(conn: sqlite3.Connection, table: str, values: dict) -> None:
        cols = conn.execute(f"PRAGMA table_info({table})").fetchall()
        row = dict(values)
        for _cid, name, col_type, notnull, default, _pk in cols:
            if name in row:
                continue
            if name == "is_deleted":
                row[name] = 0
                continue
            if name == "status":
                row[name] = 1
                continue
            if not notnull or default is not None:
                continue
            if name in ("create_time", "update_time"):
                row[name] = "2026-12-07 10:00:00"
            elif name in ("create_timestamp", "update_timestamp", "token_version"):
                row[name] = 0
            elif name == "is_tourist":
                row[name] = 1
            elif "INT" in (col_type or "").upper() or "BOOL" in (col_type or "").upper():
                row[name] = 0
            else:
                row[name] = ""
        keys = ", ".join(row.keys())
        marks = ", ".join("?" for _ in row)
        conn.execute(f"INSERT INTO {table} ({keys}) VALUES ({marks})", tuple(row.values()))

    with sqlite3.connect(db_file) as conn:
        insert_row(conn, "yp_admin", {"id": 1, "username": "owner", "password": "x", "nickname": "Owner", "role": "user"})
        insert_row(conn, "yp_admin", {"id": 2, "username": "teammate", "password": "x", "nickname": "Teammate", "role": "user"})
        insert_row(
            conn,
            "yp_provider_connection",
            {"id": 1, "name": "p1", "name_key": "p1", "kind": "openai_compatible", "base_url": "http://127.0.0.1", "timeout_seconds": 15, "creator_id": 1},
        )
        insert_row(
            conn,
            "yp_model_catalog",
            {
                "id": 1,
                "provider_id": 1,
                "external_id": "m1",
                "display_name": "M1",
                "capabilities": '["text"]',
                "verified_capabilities": '["text"]',
                "capabilities_verified": 1,
                "is_default": 1,
                "creator_id": 1,
            },
        )
        insert_row(conn, "yp_agent_config", {"id": 10, "owner_id": 1, "name": "General", "system_prompt": "hi", "default_model_id": 1, "enabled": 1})
        insert_row(
            conn,
            "yp_mcp_connection",
            {
                "id": 1,
                "owner_id": 1,
                "name": "browser",
                "version": 1,
                "config": '{"transport":"streamable_http","url":"http://127.0.0.1:8000/mcp"}',
                "enabled": 1,
                "approval_mode": "writes",
            },
        )
        insert_row(
            conn,
            "yp_user_tool",
            {
                "id": 101,
                "owner_id": 1,
                "name": "browser_status",
                "display_name": "browser_status",
                "description": "Get status",
                "kind": "mcp",
                "visibility": "private",
                "enabled": 1,
                "current_version": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool",
            {
                "id": 102,
                "owner_id": 1,
                "name": "browser_tabs",
                "display_name": "browser_tabs",
                "description": "List tabs",
                "kind": "mcp",
                "visibility": "private",
                "enabled": 1,
                "current_version": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool",
            {
                "id": 103,
                "owner_id": 1,
                "name": "my_script",
                "display_name": "my_script",
                "description": "Run python",
                "kind": "script",
                "visibility": "private",
                "enabled": 1,
                "current_version": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool_version",
            {
                "id": 1,
                "tool_id": 101,
                "version": 1,
                "content_hash": "h1",
                "input_schema": '{"type":"object","properties":{}}',
                "mcp_connection_id": 1,
                "mcp_tool_name": "browser_status",
                "mcp_annotations": '{"readOnlyHint":true}',
                "effect": "read",
                "effect_source": "remote_read",
                "approval_mode": "inherit",
                "recovery_policy": "safe",
                "verified": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool_version",
            {
                "id": 2,
                "tool_id": 102,
                "version": 1,
                "content_hash": "h2",
                "input_schema": '{"type":"object","properties":{}}',
                "mcp_connection_id": 1,
                "mcp_tool_name": "browser_tabs",
                "mcp_annotations": "{}",
                "effect": "write",
                "effect_source": "unknown",
                "approval_mode": "inherit",
                "recovery_policy": "manual",
                "verified": 1,
            },
        )
        insert_row(
            conn,
            "yp_user_tool_version",
            {
                "id": 3,
                "tool_id": 103,
                "version": 1,
                "content_hash": "h3",
                "input_schema": '{"type":"object","properties":{}}',
                "effect": "write",
                "effect_source": "unknown",
                "approval_mode": "inherit",
                "recovery_policy": "manual",
                "verified": 1,
            },
        )
        insert_row(conn, "yp_agent_mcp_tool", {"id": 1, "agent_id": 10, "connection_id": 1, "tool_id": 101, "tool_version": 1})
        insert_row(conn, "yp_agent_mcp_tool", {"id": 2, "agent_id": 10, "connection_id": 1, "tool_id": 102, "tool_version": 1})
        insert_row(conn, "yp_mcp_connection_share", {"id": 1, "connection_id": 1, "user_id": 2, "version": 1, "tool_ids": "[101]", "allow_credentials": 1})
        conn.commit()

    migrate("upgrade", "099")

    with sqlite3.connect(db_file) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "yp_mcp_connection_tool" in tables
        assert "yp_agent_mcp_connection" in tables
        assert "yp_run_mcp_tool" in tables
        assert "yp_agent_mcp_tool" not in tables
        assert "yp_mcp_operation" not in tables

        catalog_rows = conn.execute(
            "SELECT connection_id, remote_name, effect, enabled FROM yp_mcp_connection_tool ORDER BY remote_name"
        ).fetchall()
        assert catalog_rows == [(1, "browser_status", "read", 1), (1, "browser_tabs", "write", 1)]

        bindings = conn.execute(
            "SELECT agent_id, connection_id, selection_mode, allowed_tool_names, approval_mode FROM yp_agent_mcp_connection"
        ).fetchall()
        assert len(bindings) == 1
        assert bindings[0][0] == 10
        assert bindings[0][1] == 1
        assert bindings[0][2] == "selected"
        assert sorted(json.loads(bindings[0][3])) == ["browser_status", "browser_tabs"]
        assert bindings[0][4] == "inherit"

        shares = conn.execute(
            "SELECT connection_id, user_id, selection_mode, allowed_tool_names, allow_credentials FROM yp_mcp_connection_share"
        ).fetchall()
        assert shares == [(1, 2, "selected", '["browser_status"]', 1)]

        remaining_tools = conn.execute("SELECT id, kind FROM yp_user_tool").fetchall()
        assert remaining_tools == [(103, "script")]


def test_sync_agent_binding_sharing_and_e2e_execution(tmp_path: Path) -> None:
    async def exercise() -> None:
        server = FastMCP(
            "phase2-e2e",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

        @server.tool(name="browser_status", annotations=ToolAnnotations(readOnlyHint=True))
        async def browser_status() -> str:
            return json.dumps({"status": "connected", "tabs": 2})

        @server.tool(name="browser_navigate", annotations=ToolAnnotations(readOnlyHint=False))
        async def browser_navigate(url: str) -> str:
            return json.dumps({"navigated": url})

        cfg = get_config()

        async with _run_fastmcp(server) as url:
            async with _database(tmp_path / "phase2.db") as sessions:
                async with sessions() as db:
                    owner = Admin(id=1, username="owner", password="x", nickname="Owner")
                    teammate = Admin(id=2, username="teammate", password="x", nickname="Teammate")
                    provider = ProviderConnection(
                        id=1,
                        name="p1",
                        name_key="p1",
                        kind="openai_compatible",
                        base_url="http://127.0.0.1",
                        creator_id=1,
                    )
                    model = ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="m1",
                        display_name="M1",
                        capabilities=["text", "tools"],
                        verified_capabilities=["text", "tools"],
                        capabilities_verified=True,
                        is_default=True,
                        creator_id=1,
                    )
                    db.add_all([owner, teammate, provider, model])
                    await db.commit()

                current_user = {"actor": owner}
                api = _build_api_app(sessions, current_user)
                transport = ASGITransport(app=api)

                async with AsyncClient(transport=transport, base_url="http://test") as client:
                    bad_tool = await client.post(
                        "/api/v1/tools",
                        json={"display_name": "bad", "description": "x", "kind": "mcp"},
                    )
                    assert bad_tool.status_code == 400

                    created = await client.post(
                        "/api/v1/mcp-connections",
                        json={
                            "name": "browser",
                            "transport": "streamable_http",
                            "url": url,
                            "auth_type": "none",
                            "enabled": True,
                            "approval_mode": "never",
                            "share_credentials": False,
                        },
                    )
                    assert created.status_code == 201, created.text
                    conn_id = created.json()["data"]["id"]

                    synced = await client.post(f"/api/v1/mcp-connections/{conn_id}/sync")
                    assert synced.status_code == 200, synced.text
                    sync_data = synced.json()["data"]
                    assert sync_data["total"] == 2
                    assert sync_data["added"] == 2
                    assert sorted(t["remote_name"] for t in sync_data["tools"]) == ["browser_navigate", "browser_status"]

                    listed = await client.get("/api/v1/mcp-connections")
                    assert listed.status_code == 200
                    assert len(listed.json()["data"][0]["tools"]) == 2

                    agent_all = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "All Tools Agent",
                            "system_prompt": "Use tools",
                            "default_model_id": 1,
                            "mcp_connections": [{"connection_id": conn_id}],
                        },
                    )
                    assert agent_all.status_code == 201, agent_all.text
                    agent_all_data = agent_all.json()["data"]
                    assert agent_all_data["mcp_connections"] == [
                        {
                            "connection_id": conn_id,
                            "selection_mode": "all",
                            "allowed_tool_names": [],
                            "approval_mode": "inherit",
                        }
                    ]

                    share_resp = await client.put(
                        f"/api/v1/mcp-connections/{conn_id}/shares/2",
                        json={
                            "expected_version": 0,
                            "selection_mode": "selected",
                            "allowed_tool_names": ["browser_status"],
                            "allow_credentials": False,
                        },
                    )
                    assert share_resp.status_code == 200, share_resp.text
                    assert share_resp.json()["data"]["selection_mode"] == "selected"
                    assert share_resp.json()["data"]["allowed_tool_names"] == ["browser_status"]

                    current_user["actor"] = teammate
                    teammate_catalog = await client.get("/api/v1/mcp-connections/catalog")
                    assert teammate_catalog.status_code == 200
                    assert [t["remote_name"] for t in teammate_catalog.json()["data"][0]["tools"]] == ["browser_status"]

                    teammate_agent = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "Teammate Agent",
                            "system_prompt": "Use shared",
                            "default_model_id": 1,
                            "mcp_connections": [
                                {
                                    "connection_id": conn_id,
                                    "selection_mode": "all",
                                    "allowed_tool_names": [],
                                    "approval_mode": "inherit",
                                }
                            ],
                        },
                    )
                    assert teammate_agent.status_code == 201, teammate_agent.text
                    teammate_agent_id = teammate_agent.json()["data"]["id"]

                async with sessions() as db:
                    teammate_run = await create_run(db, 2, agent_id=teammate_agent_id, input_text="status")
                    await snapshot_run_mcp_tools(db, teammate_run.id, teammate_agent_id, 2, settings=cfg.to_mcp_settings())
                    await db.commit()
                    snapped = await load_run_mcp_tools(db, teammate_run.id, 2)
                    assert [item[0].remote_name for item in snapped] == ["browser_status"]

                agent_all_id = agent_all_data["id"]
                async with sessions() as db:
                    run = await create_run(db, 1, agent_id=agent_all_id, input_text="check browser")
                    await snapshot_run_mcp_tools(db, run.id, agent_all_id, 1, settings=cfg.to_mcp_settings())
                    await db.commit()
                    await claim_run(db, run.id)

                class _FakeToolLlm(FakeMessagesListChatModel):
                    def bind_tools(self, tools, **kwargs):
                        return self

                fake_llm = _FakeToolLlm(
                    responses=[
                        AIMessage(
                            content="",
                            tool_calls=[
                                {
                                    "name": f"mcp_{conn_id}_browser_status",
                                    "args": {},
                                    "id": "call_p2_1",
                                    "type": "tool_call",
                                }
                            ],
                        ),
                        AIMessage(content="Browser is connected with 2 tabs."),
                    ]
                )
                mcp_settings = McpSettings(secret_key="test-secret-key")
                mcp_source = create_worker_mcp_tool_source(settings=mcp_settings)
                resolver = make_worker_tool_resolver(sessions, source_overrides={"mcp": mcp_source}, settings=cfg.to_app_settings())
                try:
                    finished = await execute_text_run(
                        sessions,
                        run.id,
                        fake_llm,
                        tmp_path / "phase2_ckpt.db",
                        resolve_tools=resolver,
                    )
                    assert finished.state == "completed"
                finally:
                    await mcp_source.aclose()

                async with sessions() as db:
                    messages = (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id))).all()
                    assert any(msg.role == "assistant" and "connected" in (msg.content or "") for msg in messages)
                    invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id))).all()
                    assert len(invocations) == 1
                    assert invocations[0].tool_id is None
                    assert invocations[0].mcp_connection_id == conn_id
                    assert invocations[0].mcp_tool_name == "browser_status"
                    calls = await load_run_calls(db, 1, [run.id])
                    mcp_calls = [item for item in calls.get(run.id, []) if item.kind == "mcp"]
                    assert len(mcp_calls) == 1
                    assert mcp_calls[0].status == "succeeded"

                current_user["actor"] = owner
                async with AsyncClient(transport=transport, base_url="http://test") as client:
                    agent_selected = await client.post(
                        "/api/v1/agents",
                        json={
                            "name": "Selected Whitelist Agent",
                            "system_prompt": "Only status",
                            "default_model_id": 1,
                            "mcp_connections": [
                                {
                                    "connection_id": conn_id,
                                    "selection_mode": "selected",
                                    "allowed_tool_names": ["browser_status"],
                                    "approval_mode": "always",
                                }
                            ],
                        },
                    )
                    assert agent_selected.status_code == 201, agent_selected.text
                    selected_agent_id = agent_selected.json()["data"]["id"]

                async with sessions() as db:
                    wl_run = await create_run(db, 1, agent_id=selected_agent_id, input_text="status only")
                    await snapshot_run_mcp_tools(db, wl_run.id, selected_agent_id, 1, settings=cfg.to_mcp_settings())
                    await db.commit()
                    wl_snapped = await load_run_mcp_tools(db, wl_run.id, 1)
                    assert [item[0].remote_name for item in wl_snapped] == ["browser_status"]
                    assert wl_snapped[0][0].requires_approval is True

    asyncio.run(exercise())


# ── test_mcp_failure_recovery ──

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
