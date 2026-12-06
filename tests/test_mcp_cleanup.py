# -*- coding: utf-8 -*-

"""验证 #26 清理 MCP 废弃代码、明文凭据分支、旧发现入口及重复截断逻辑。"""

import asyncio
from pathlib import Path

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.schemas import tool as tool_schemas
import app.services.mcp.connections as mcp_connections
import app.services.mcp.tools as mcp_tools


def test_deprecated_mcp_symbols_removed() -> None:
    """确认 require_connection、McpDiscoverIn 及旧 URL/Token Schema 字段已移除。"""
    assert not hasattr(mcp_connections, "require_connection")
    assert not hasattr(tool_schemas, "McpDiscoverIn")
    assert "mcp_url" not in tool_schemas.ToolCreateIn.model_fields
    assert "mcp_bearer_token" not in tool_schemas.ToolCreateIn.model_fields
    assert "mcp_url" not in tool_schemas.ToolUpdateIn.model_fields
    assert "mcp_bearer_token" not in tool_schemas.ToolUpdateIn.model_fields
    assert "clear_mcp_credentials" not in tool_schemas.ToolUpdateIn.model_fields


def test_discover_and_legacy_tool_creation_rejected(tmp_path: Path) -> None:
    """/api/v1/tools/mcp/discover 返回 404，且不传 mcp_connection_id 创建 MCP Tool 返回 400/422。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cleanup.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="cleanup-owner", password="unused", role="user")

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_current_admin] = lambda: actor
        app.dependency_overrides[get_db_session] = session_override
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                disc = await client.post("/api/v1/tools/mcp/discover", json={"url": "https://example.com/mcp"})
                assert disc.status_code == 404

                legacy = await client.post(
                    "/api/v1/tools",
                    json={
                        "name": "legacy_mcp",
                        "description": "legacy",
                        "kind": "mcp",
                        "visibility": "private",
                        "mcp_tool_name": "echo",
                        "mcp_url": "https://example.com/mcp",
                    },
                )
                assert legacy.status_code == 400

                missing_conn = await client.post(
                    "/api/v1/tools",
                    json={
                        "name": "no_conn_mcp",
                        "description": "no conn",
                        "kind": "mcp",
                        "visibility": "private",
                        "mcp_tool_name": "echo",
                    },
                )
                assert missing_conn.status_code == 400
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


def test_mcp_tools_rejects_plaintext_and_missing_handler() -> None:
    """discover_mcp_tools 与 invoke_mcp_tool 不再接受明文 str URL，且 invoke_mcp_tool 必须提供 result_handler。"""

    async def exercise() -> None:
        with pytest.raises(TypeError):
            await mcp_tools.discover_mcp_tools("https://example.com/mcp", "plaintext-token")

        with pytest.raises(TypeError):
            await mcp_tools.invoke_mcp_tool(
                "https://example.com/mcp",
                "echo",
                {},
                "plaintext-token",
                5,
                {"type": "object"},
            )

        with pytest.raises(ValueError):
            await mcp_tools.invoke_mcp_tool(
                {"transport": "streamable_http", "url": "https://example.com/mcp"},
                "echo",
                {},
                None,
                5,
                {"type": "object"},
                result_handler=None,
            )

    asyncio.run(exercise())
