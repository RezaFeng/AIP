# -*- coding: utf-8 -*-

"""单次工具调用复用授权快照、单工具会话放行校验及即时撤权生效回归测试。"""

import asyncio
import contextlib
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from uuid import uuid4

import pytest
from langchain_core.messages import ToolMessage
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import Visibility
from app.core.enums.tool import SessionApprovalMode, ToolEffect, ToolKind
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.mcp.tool_source import mcp_session_grant_token
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.approval import allowed_session_tools, is_session_tool_allowed
from app.services.tools.registry import get_tool_spec


@contextlib.contextmanager
def _capture_sql(engine):
    """捕获同步引擎上执行的全部 SQL，用于核查热路径查询次数。"""
    statements: list[str] = []

    def _before_exec(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(" ".join(statement.split()))

    event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
    try:
        yield statements
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)


async def _seed_script_tools(sessions, count: int) -> tuple[object, list[tuple[UserTool, UserToolVersion]]]:
    """在测试库中写入所属用户与多个已绑定脚本工具的运行记录。"""
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="owner", password="unused", role="user", status=1, is_deleted=0))
        agent = AgentConfig(id=1, owner_id=1, name="测试助手", default_model_id=1, system_prompt="")
        session = AgentSession(id="sess-1", owner_id=1, agent_id=1, thread_id="cp-thread", title="会话")
        db.add_all([agent, session])
        await db.flush()
        run = await create_run(
            db,
            1,
            agent_id=1,
            session_id="sess-1",
            thread_id="cp-thread",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=1024,
            input_text="run",
        )
        created: list[tuple[UserTool, UserToolVersion]] = []
        source = "print('ok')"
        content_hash = hashlib.sha256(source.encode()).hexdigest()
        for idx in range(1, count + 1):
            tool = UserTool(
                owner_id=1,
                name=f"script_{idx}",
                display_name=f"脚本{idx}",
                description=f"desc {idx}",
                kind=ToolKind.SCRIPT,
                visibility=Visibility.PRIVATE,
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
                content_hash=content_hash,
                script_language="python",
                source_code=source,
                environment_image=f"sha256:{'0' * 64}",
                input_schema={"type": "object", "properties": {}, "additionalProperties": False},
                effect=ToolEffect.READ,
                requires_approval=False,
                verified=True,
                is_deleted=0,
                status=1,
            )
            db.add(version)
            db.add(
                RunTool(
                    run_id=run.id,
                    tool_id=tool.id,
                    tool_version=1,
                    content_hash=content_hash,
                    requires_approval=False,
                    is_deleted=0,
                    status=1,
                ),
            )
            created.append((tool, version))
    async with sessions.begin() as db:
        claimed = await claim_run(db, run.id, lease_seconds=30)
    return claimed, created


def test_tool_call_reuses_verified_snapshot_without_full_catalog_or_duplicate_lookup(tmp_path: Path, monkeypatch) -> None:
    """单次脚本工具调用只按 tool_id 查询一次 yp_run_tool，不扫描 Run 全部绑定也不重复查库。"""
    monkeypatch.setattr(
        "app.services.tools.user_tools.run_script",
        lambda *_args, **_kwargs: asyncio.sleep(0, result=json.dumps({"ok": True})),
    )
    monkeypatch.setattr(
        "app.services.tools.user_tools.require_script_environment",
        lambda *_args, **_kwargs: asyncio.sleep(0, result=None),
    )

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'auth-hotpath.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            claimed, items = await _seed_script_tools(sessions, 5)
            resolver = make_worker_tool_resolver(sessions)
            async with sessions() as db:
                toolset = await resolver(db, claimed)
            tools = toolset.tools
            target_tool = next(tool for tool in tools if tool.name == f"user_tool_{items[0][0].id}_script_1")
            tool_specs = {tool.name: get_tool_spec(tool) for tool in tools if get_tool_spec(tool) is not None}
            allowed_names = frozenset(tool.name for tool in tools)
            tools_by_name = {tool.name: tool for tool in tools}
            semaphore = asyncio.Semaphore(2)
            settings = AppSettings()

            async def call_governed():
                return await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed.id,
                    owner_id=claimed.owner_id,
                    lease_token=claimed.lease_token,
                    settings=settings,
                    state={},
                    call={"name": target_tool.name, "id": str(uuid4()), "args": {}},
                    tools_by_name=tools_by_name,
                    tool_specs=tool_specs,
                    allowed_names=allowed_names,
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=semaphore,
                    tool_timeout_seconds=10,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            with _capture_sql(engine) as sqls:
                msg = await call_governed()

            assert isinstance(msg, ToolMessage) and msg.status != "error"
            assert "true" in msg.content
            run_tool_queries = [sql for sql in sqls if "FROM yp_run_tool" in sql]
            assert len(run_tool_queries) == 1
            assert "yp_run_tool.tool_id = ?" in run_tool_queries[0]

            async with sessions.begin() as db:
                disabled = await db.scalar(select(UserTool).where(UserTool.id == items[0][0].id))
                disabled.enabled = False
            with pytest.raises(PermissionError, match="Tool 授权已失效"):
                await call_governed()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_single_tool_session_approval_check_avoids_full_run_tool_scan(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'session-check.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="owner", password="unused", role="user", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="助手", default_model_id=1, system_prompt=""))
                conn_row = McpConnection(
                    owner_id=1,
                    name="mcp",
                    version=1,
                    config={"transport": "streamable_http", "url": "https://example.invalid/mcp"},
                    enabled=True,
                    status=1,
                    is_deleted=0,
                )
                db.add(conn_row)
                await db.flush()
                sess = AgentSession(id="sess-mcp", owner_id=1, agent_id=1, thread_id="cp-mcp", title="MCP 会话")
                db.add(sess)
                await db.flush()
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id="sess-mcp",
                    thread_id="cp-mcp",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                    input_text="run",
                )
                run_rows: list[RunMcpTool] = []
                for idx in range(1, 5):
                    conn_tool = McpConnectionTool(
                        connection_id=conn_row.id,
                        remote_name=f"remote_{idx}",
                        description="d",
                        input_schema={"type": "object", "properties": {}, "additionalProperties": False},
                        effect=ToolEffect.WRITE,
                        enabled=True,
                        is_deleted=0,
                        status=1,
                    )
                    db.add(conn_tool)
                    await db.flush()
                    run_row = RunMcpTool(
                        run_id=run.id,
                        connection_id=conn_row.id,
                        connection_tool_id=conn_tool.id,
                        remote_name=conn_tool.remote_name,
                        display_name=f"MCP工具{idx}",
                        description=conn_tool.description,
                        input_schema=conn_tool.input_schema,
                        effect=ToolEffect.WRITE,
                        requires_approval=True,
                        approval_policy={"source": "connection", "mode": "always"},
                        is_deleted=0,
                        status=1,
                    )
                    db.add(run_row)
                    run_rows.append(run_row)
                sess.approval_policy = {
                    "mode": SessionApprovalMode.ALLOW_TOOLS,
                    "tools": [
                        {
                            "connection_id": conn_row.id,
                            "remote_name": run_rows[0].remote_name,
                            "connection_tool_id": run_rows[0].connection_tool_id,
                            "connection_version": conn_row.version,
                            "name": run_rows[0].display_name,
                        },
                    ],
                }
                sess.approval_policy_version = 2

            async with sessions() as db:
                current_run = await db.get(AgentRun, run.id)
                current_conn = await db.get(McpConnection, conn_row.id)
                r1, r2 = run_rows[0], run_rows[1]
                r1_name = mcp_model_tool_name(conn_row.id, r1.remote_name)
                r2_name = mcp_model_tool_name(conn_row.id, r2.remote_name)
                t1 = mcp_session_grant_token(current_run, r1, current_conn)
                t2 = mcp_session_grant_token(current_run, r2, current_conn)
                with _capture_sql(engine) as sqls:
                    assert await is_session_tool_allowed(db, current_run, r1_name, token=t1) is True
                    assert await is_session_tool_allowed(db, current_run, r2_name, token=t2) is False
                assert all("yp_run_mcp_tool" not in sql for sql in sqls)

                allowed_map = await allowed_session_tools(db, current_run)
                assert list(allowed_map) == [r1_name]

            async with sessions.begin() as db:
                current_sess = await db.get(AgentSession, "sess-mcp")
                current_sess.archived = True
            async with sessions() as db:
                current_run = await db.get(AgentRun, run.id)
                assert await is_session_tool_allowed(db, current_run, r1_name, token=t1) is False
        finally:
            await engine.dispose()

    asyncio.run(exercise())
