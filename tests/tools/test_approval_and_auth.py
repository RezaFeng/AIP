# -*- coding: utf-8 -*-
"""验证工具审批策略、授权快照缓存、即时撤权与 Worker 文件鉴权。"""

import app.services.sandbox.sessions as sandbox_sessions_module
import app.services.tools.builtin.session_files as session_files_module
import asyncio
import contextlib
import hashlib
import httpx
import io
import json
import pytest
from datetime import timedelta
from decimal import Decimal
from fastapi import UploadFile
from langchain_core.messages import ToolMessage
from pathlib import Path
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.enums.common import Visibility
from app.core.enums.tool import SessionApprovalMode, ToolEffect, ToolKind
from app.core.security import get_current_admin
from app.core.settings import AppSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.artifacts.store import save_upload
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.mcp.tool_source import mcp_session_grant_token
from app.services.runs.lifecycle import claim_run, create_run, request_cancel
from app.services.tools.approval import allowed_session_tools, is_session_tool_allowed
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.registry import ToolRegistry, ToolSpec, get_tool_spec
from tests.support.artifacts import StaticCodeSandbox, build_pdf_bytes, build_xlsx_bytes


# ── test_tool_approval_policy ──

def test_script_tool_approval_defaults_and_version_updates(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'approval-policy.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="approval-owner", password="unused", role="user", status=1, is_deleted=0)

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = session_override
        app.dependency_overrides[get_current_admin] = lambda: actor
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                draft = {
                    "name": "approval_tool",
                    "description": "测试审批配置",
                    "kind": "script",
                    "script_language": "python",
                    "source_code": "print('{}')",
                    "input_schema": {"type": "object"},
                }
                response = await client.post("/api/v1/tools", json=draft)
                assert response.status_code == 201, response.text
                original = response.json()["data"]
                assert original["requires_approval"] is False
                tool_id = original["id"]
                for version, changes, expected in [
                    (1, {"requires_approval": True}, True),
                    (2, {"description": "仅修改用途"}, True),
                    (3, {"requires_approval": False}, False),
                    (4, {"description": "保持免审批"}, False),
                ]:
                    response = await client.put(
                        f"/api/v1/tools/{tool_id}",
                        json={"expected_version": version, **changes},
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["data"]["requires_approval"] is expected

                explicit = await client.post(
                    "/api/v1/tools",
                    json={**draft, "name": "explicit_approval", "requires_approval": True},
                )
                assert explicit.status_code == 201, explicit.text
                assert explicit.json()["data"]["requires_approval"] is True

                for invalid in [None, "false", 0]:
                    response = await client.put(
                        f"/api/v1/tools/{tool_id}",
                        json={"expected_version": 5, "requires_approval": invalid},
                    )
                    assert response.status_code in (400, 422), response.text

                stale = await client.put(
                    f"/api/v1/tools/{tool_id}",
                    json={"expected_version": 1, "requires_approval": True},
                )
                assert stale.status_code == 409

                async with sessions() as db:
                    versions = (await db.scalars(select(UserToolVersion).where(UserToolVersion.tool_id == tool_id).order_by(UserToolVersion.version))).all()
                    assert [item.requires_approval for item in versions] == [False, True, True, False, False]
                    assert versions[0].content_hash != versions[1].content_hash
                    assert versions[1].content_hash == versions[2].content_hash
                    assert versions[1].content_hash != versions[3].content_hash
                    assert versions[3].content_hash == versions[4].content_hash
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            app.dependency_overrides.pop(get_current_admin, None)
            await engine.dispose()

    asyncio.run(exercise())


# ── test_tool_auth_cache ──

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


# ── test_worker_tools ──

def test_text_artifact_tool_rechecks_authorization(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """工具只读取当前有效用户的小型文本文件。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：工具只读取当前有效用户的小型文本文件。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'worker-tools.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "private-artifacts"
        root.mkdir(mode=0o700)
        monkeypatch.setattr(sandbox_sessions_module, "artifact_root", lambda _settings=None: root)
        monkeypatch.setattr(session_files_module, "artifact_root", lambda _settings=None: root)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tool-owner", password="not-used", role="user", status=1, is_deleted=0))
                db.add(Admin(id=2, username="other-owner", password="not-used", role="user", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="文件助手", default_model_id=1))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="test",
                        name_key="test",
                        kind="ollama",
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="tool-model",
                        display_name="tool-model",
                        creator_id=1,
                        verified_capabilities=["tools"],
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(AgentSession(id="session-1", owner_id=1, agent_id=1, thread_id="thread-1", title="文件会话"))
                owned, _ = await save_upload(UploadFile(file=io.BytesIO(b"owned text"), filename="owned.txt"), 1, root)
                foreign, _ = await save_upload(UploadFile(file=io.BytesIO(b"foreign text"), filename="foreign.txt"), 2, root)
                unattached, _ = await save_upload(UploadFile(file=io.BytesIO(b"orphan text"), filename="orphan.txt"), 1, root)
                db.add_all([owned, foreign, unattached])
                plain = await create_run(db, 1)
                enabled = await create_run(
                    db,
                    1,
                    model_id=1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=512,
                    session_id="session-1",
                    thread_id="thread-1",
                    input_text="处理会话文件",
                )
                message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == enabled.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=message_id,
                        artifact_id=owned.id,
                        position=0,
                        filename=owned.filename,
                        media_type=owned.media_type,
                        byte_size=owned.byte_size,
                        included_in_context=True,
                    ),
                )
                await claim_run(db, plain.id)
                await claim_run(db, enabled.id)
            pdf_bytes = build_pdf_bytes("# Summary\n\nGenerated summary")
            xlsx_bytes = build_xlsx_bytes([("Summary", [["Item", "Value"], ["Result", "generated"]])])
            sandbox = StaticCodeSandbox(
                [
                    {"summary.txt": b"generated summary"},
                    {"summary.txt": b"revised summary"},
                    {
                        "summary.pdf": pdf_bytes,
                        "summary.xlsx": xlsx_bytes,
                    },
                ],
            )
            resolver = make_worker_tool_resolver(sessions, sandbox_manager=sandbox.manager())
            async with sessions() as db:
                plain_resolved = await resolver(db, plain)
                assert plain_resolved.tools == [] and plain_resolved.interrupt_on == {}
                enabled_resolved = await resolver(db, enabled)
                tools, interrupt_on = enabled_resolved.tools, enabled_resolved.interrupt_on
            assert interrupt_on == {}
            assert {item.name for item in tools} == {
                "ask_user",
                "list_session_files",
                "read_session_file",
                "publish_workspace_file",
                "delete_session_file",
                "write_workspace_file",
                "edit_workspace_file",
                "read_workspace_file",
                "glob_workspace_files",
                "grep_workspace_files",
                "delete_workspace_file",
                "move_workspace_file",
                "update_task_list",
                "execute_python",
                "execute_bash",
            }
            list_tool, read_tool = (next(item for item in tools if item.name == name) for name in ("list_session_files", "read_session_file"))
            assert json.loads(await list_tool.ainvoke({})) == [
                {
                    "artifact_id": owned.id,
                    "filename": "owned.txt",
                    "media_type": "text/plain",
                    "origin": "upload",
                    "byte_size": 10,
                },
            ]
            result = json.loads(
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                ),
            )
            assert result["filename"] == "owned.txt" and result["content"] == "owned text" and result["origin"] == "upload"
            exec_tool = next(item for item in tools if item.name == "execute_python")
            pub_tool = next(item for item in tools if item.name == "publish_workspace_file")
            first_exec = json.loads(await exec_tool.ainvoke({"code": "open('/workspace/summary.txt', 'w').write('generated summary')"}))
            assert "summary.txt" in first_exec["workspace_changed_files"]
            created = json.loads(await pub_tool.ainvoke({"path": "summary.txt"}))
            second_exec = json.loads(await exec_tool.ainvoke({"code": "open('/workspace/summary.txt', 'w').write('revised summary')"}))
            assert all(item["filename"] != "summary.txt" for item in second_exec["mounted_inputs"])
            updated = json.loads(await pub_tool.ainvoke({"path": "summary.txt", "overwrite": True}))
            assert updated["artifact_id"] == created["artifact_id"]
            async with sessions() as db:
                staged = await db.get(Artifact, created["artifact_id"])
                assert staged.state == "pending" and staged.run_id == enabled.id
                assert (root / staged.storage_key).read_text() == "revised summary"
            office_exec = json.loads(await exec_tool.ainvoke({"code": "build office outputs"}))
            assert {"summary.pdf", "summary.xlsx"} <= set(office_exec["workspace_changed_files"])
            office_by_name = {
                name: json.loads(await pub_tool.ainvoke({"path": name}))
                for name in ("summary.pdf", "summary.xlsx")
            }
            async with sessions() as db:
                assert (await db.get(Artifact, office_by_name["summary.pdf"]["artifact_id"])).media_type == "application/pdf"
                assert (await db.get(Artifact, office_by_name["summary.xlsx"]["artifact_id"])).media_type == (
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                )
            for artifact_id in (foreign.id, unattached.id):
                rejected = json.loads(
                    await read_tool.ainvoke(
                        {
                            "artifact_id": artifact_id,
                        },
                    ),
                )
                assert rejected["error"] == "generated_artifact_unavailable"
            async with sessions.begin() as db:
                item = await db.get(type(owned), owned.id)
                item.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            expired_result = json.loads(
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                ),
            )
            assert expired_result["error"] == "generated_artifact_unavailable"
            assert all(item["artifact_id"] != owned.id for item in json.loads(await list_tool.ainvoke({})))
            async with sessions.begin() as db:
                item = await db.get(type(owned), owned.id)
                item.expires_at = shanghai_now(naive=True) + timedelta(days=1)
                owner = await db.get(Admin, 1)
                owner.status = 0
            with pytest.raises(ValueError, match="工具授权已失效"):
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                )
            with pytest.raises(ValueError, match="工具授权已失效"):
                await list_tool.ainvoke({})
            with pytest.raises(ValueError, match="工具授权已失效"):
                await exec_tool.ainvoke({"code": "print('other')"})
            async with sessions.begin() as db:
                provider = await db.get(ProviderConnection, 1)
                provider.status = 0
            with pytest.raises(ValueError, match="工具授权已失效"):
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                )
            with pytest.raises(ValueError, match="工具授权已失效"):
                await list_tool.ainvoke({})
            async with sessions.begin() as db:
                provider = await db.get(ProviderConnection, 1)
                provider.status = 1
            async with sessions.begin() as db:
                owner = await db.get(Admin, 1)
                owner.status = 1
                await request_cancel(db, enabled.id, 1)
            with pytest.raises(ValueError, match="工具授权已失效"):
                await list_tool.ainvoke({})
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_tool_registry_rejects_unsafe_declarations() -> None:
    """写工具必须声明审批与可核对的恢复策略。"""
    registry = ToolRegistry()

    def factory(context):
        """实例化测试工具，并复用统一执行上下文。"""
        return None

    def enabled(run):
        """按测试状态判断当前运行是否允许启用工具。"""
        return True

    registry.register(ToolSpec("owned_read", factory, enabled, False, "read", "safe"))
    with pytest.raises(ValueError, match="重复"):
        registry.register(ToolSpec("owned_read", factory, enabled, False, "read", "safe"))
    with pytest.raises(ValueError, match="冲突"):
        registry.register(ToolSpec("read_file", factory, enabled, False, "read", "safe"))
    with pytest.raises(ValueError, match="写工具"):
        registry.register(ToolSpec("write_external", factory, enabled, False, "write", "idempotent"))
    with pytest.raises(ValueError, match="写工具"):
        registry.register(ToolSpec("write_external", factory, enabled, True, "write", "safe"))
    registry.register(ToolSpec("stage_text", factory, enabled, False, "write", "idempotent", staged=True))
