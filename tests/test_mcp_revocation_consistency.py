# -*- coding: utf-8 -*-
"""验证 MCP 连接停用、撤权、软删、状态异常与取消共享在各路径下结论一致。"""

import asyncio
from contextlib import asynccontextmanager

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.custom_exception import CustomException
from app.core.enums import RecoveryPolicy, ToolBlockReason, ToolCallability, ToolEffect, ToolKind, Visibility
from app.models.admin import Admin
from app.models.base import Base
from app.models.mcp_connection import McpConnection, McpConnectionShare
from app.models.tool import UserTool, UserToolVersion
from app.services.mcp_access import (
    can_access_tool,
    can_borrow_credentials,
    connection_valid,
    require_group_access,
    shared_tool_ids,
    tool_share,
)
from app.services.mcp_connections import require_connection
from app.services.mcp_policy import tool_callability
from app.services.mcp_sync import connection_preview


@asynccontextmanager
async def _isolated_db():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add_all(
            [
                Admin(id=1, username="owner", password="unused", role="user", status=1, is_deleted=0),
                Admin(id=2, username="member", password="unused", role="user", status=1, is_deleted=0),
                Admin(id=3, username="public_user", password="unused", role="user", status=1, is_deleted=0),
            ],
        )
    try:
        yield sessions
    finally:
        await engine.dispose()


async def _seed_shared_mcp(sessions, *, visibility: str = Visibility.PRIVATE) -> tuple[int, int, int]:
    async with sessions.begin() as db:
        connection = McpConnection(
            owner_id=1,
            name="corp_mcp",
            version=2,
            config={"transport": "streamable_http", "url": "https://example.invalid/mcp"},
            encrypted_credentials="enc-conn",
            enabled=True,
            share_credentials=visibility == Visibility.PUBLIC,
            credentials_revoked_through=0,
            config_revoked_through=0,
            status=1,
            is_deleted=0,
        )
        db.add(connection)
        await db.flush()
        tool = UserTool(
            owner_id=1,
            name="order_reader",
            display_name="订单查询",
            description="读取订单",
            kind=ToolKind.MCP,
            visibility=visibility,
            enabled=True,
            current_version=1,
            status=1,
            is_deleted=0,
        )
        db.add(tool)
        await db.flush()
        version = UserToolVersion(
            tool_id=tool.id,
            version=1,
            content_hash="a" * 64,
            input_schema={"type": "object", "properties": {}},
            effect=ToolEffect.READ,
            recovery_policy=RecoveryPolicy.SAFE,
            requires_approval=False,
            verified=True,
            mcp_connection_id=connection.id,
            mcp_connection_version=1,
            mcp_config=dict(connection.config),
            mcp_url="https://example.invalid/mcp",
            mcp_tool_name="read_order",
            encrypted_credentials="enc-conn",
            share_credentials=visibility == Visibility.PUBLIC,
            status=1,
            is_deleted=0,
        )
        db.add(version)
        share = McpConnectionShare(
            connection_id=connection.id,
            user_id=2,
            version=1,
            tool_ids=[tool.id],
            allow_credentials=True,
            status=1,
            is_deleted=0,
        )
        db.add(share)
        await db.flush()
        return connection.id, tool.id, share.id


async def _assert_blocked_everywhere(
    db,
    connection,
    tool,
    version,
    expected_reason: ToolBlockReason,
    *,
    actor_id: int = 2,
    check_group: bool = True,
) -> None:
    await db.flush()
    assert connection_valid(version, connection, owner_id=tool.owner_id) == expected_reason
    assert await tool_share(db, tool, version, 2) is None
    assert tool.id not in await shared_tool_ids(db, 2)
    assert await can_borrow_credentials(db, tool, version, 2) is False
    if tool.visibility == Visibility.PRIVATE:
        assert await can_access_tool(db, tool, version, 2) is False
    if check_group:
        with pytest.raises(CustomException):
            await require_group_access(db, connection.id, tool.id, 2)
    with pytest.raises(CustomException):
        await require_connection(db, tool, version, actor_id)
    decision = await tool_callability(db, tool, version, actor_id)
    assert decision["status"] == ToolCallability.BLOCKED
    if actor_id == 1 or tool.visibility == Visibility.PUBLIC:
        assert decision["reason"] == expected_reason
    else:
        assert decision["reason"] in {expected_reason, ToolBlockReason.ACCESS_DENIED}


def test_connection_validity_baseline_and_failure_consistency() -> None:
    """停用、状态失活、软删与两类撤权在所有 MCP 入口得出一致结论。"""

    async def exercise() -> None:
        async with _isolated_db() as sessions:
            conn_id, tool_id, _ = await _seed_shared_mcp(sessions, visibility=Visibility.PRIVATE)
            async with sessions() as db:
                connection = await db.get(McpConnection, conn_id)
                tool = await db.get(UserTool, tool_id)
                version = await db.get(UserToolVersion, 1)

                assert connection_valid(version, connection, owner_id=1) is None
                assert await tool_share(db, tool, version, 2) is not None
                assert tool.id in await shared_tool_ids(db, 2)
                assert await can_access_tool(db, tool, version, 2) is True
                assert await can_borrow_credentials(db, tool, version, 2) is True
                await require_group_access(db, conn_id, tool_id, 2)
                await require_connection(db, tool, version, 2)
                remote_tools = [
                    {
                        "name": "read_order",
                        "input_schema": {"type": "object", "properties": {}},
                        "annotations": {},
                    },
                ]
                for actor in (1, 2):
                    decision = await tool_callability(db, tool, version, actor)
                    assert decision["status"] in {ToolCallability.DIRECT, ToolCallability.APPROVAL_REQUIRED}
                preview = await connection_preview(db, connection, remote_tools)
                assert "revoked_config" not in preview["items"][0]["changes"]

                connection.enabled = False
                await _assert_blocked_everywhere(db, connection, tool, version, ToolBlockReason.CONNECTION_DISABLED, actor_id=1)
                connection.enabled = True

                connection.status = 0
                await _assert_blocked_everywhere(db, connection, tool, version, ToolBlockReason.CONNECTION_UNAVAILABLE, actor_id=1)
                connection.status = 1

                connection.is_deleted = 1
                await _assert_blocked_everywhere(db, connection, tool, version, ToolBlockReason.CONNECTION_UNAVAILABLE, actor_id=1)
                connection.is_deleted = 0

                connection.config_revoked_through = 1
                await _assert_blocked_everywhere(
                    db,
                    connection,
                    tool,
                    version,
                    ToolBlockReason.CREDENTIALS_REVOKED,
                    actor_id=2,
                    check_group=False,
                )
                preview_cfg = await connection_preview(db, connection, remote_tools)
                assert "revoked_config" in preview_cfg["items"][0]["changes"]
                connection.config_revoked_through = 0

                connection.credentials_revoked_through = 1
                await _assert_blocked_everywhere(
                    db,
                    connection,
                    tool,
                    version,
                    ToolBlockReason.CREDENTIALS_REVOKED,
                    actor_id=2,
                    check_group=False,
                )
                preview_cred = await connection_preview(db, connection, remote_tools)
                assert "revoked_config" in preview_cred["items"][0]["changes"]

    asyncio.run(exercise())


def test_share_revocation_and_public_credential_revocation_consistency() -> None:
    """取消连接共享、移除授权工具以及关闭公开凭据共享在各路径同步拒绝。"""

    async def exercise() -> None:
        async with _isolated_db() as sessions:
            conn_id, tool_id, share_id = await _seed_shared_mcp(sessions, visibility=Visibility.PRIVATE)
            async with sessions() as db:
                connection = await db.get(McpConnection, conn_id)
                tool = await db.get(UserTool, tool_id)
                version = await db.get(UserToolVersion, 1)
                share = await db.get(McpConnectionShare, share_id)

                share.is_deleted = 1
                await db.flush()
                assert await tool_share(db, tool, version, 2) is None
                assert tool_id not in await shared_tool_ids(db, 2)
                assert await can_access_tool(db, tool, version, 2) is False
                assert await can_borrow_credentials(db, tool, version, 2) is False
                with pytest.raises(CustomException):
                    await require_group_access(db, conn_id, tool_id, 2)
                with pytest.raises(CustomException):
                    await require_connection(db, tool, version, 2)
                assert (await tool_callability(db, tool, version, 2))["status"] == ToolCallability.BLOCKED

        async with _isolated_db() as sessions:
            conn_id, tool_id, _ = await _seed_shared_mcp(sessions, visibility=Visibility.PUBLIC)
            async with sessions() as db:
                connection = await db.get(McpConnection, conn_id)
                tool = await db.get(UserTool, tool_id)
                version = await db.get(UserToolVersion, 1)

                assert await can_borrow_credentials(db, tool, version, 3) is True
                connection.enabled = False
                assert connection_valid(version, connection, owner_id=1) == ToolBlockReason.CONNECTION_DISABLED
                assert await can_borrow_credentials(db, tool, version, 3) is False
                with pytest.raises(CustomException):
                    await require_connection(db, tool, version, 3)
                assert (await tool_callability(db, tool, version, 3))["reason"] == ToolBlockReason.CONNECTION_DISABLED

                connection.enabled = True
                connection.share_credentials = False
                assert await can_borrow_credentials(db, tool, version, 3) is False
                with pytest.raises(CustomException):
                    await require_connection(db, tool, version, 3)
                assert (await tool_callability(db, tool, version, 3))["reason"] == ToolBlockReason.CREDENTIALS_NOT_SHARED

    asyncio.run(exercise())
