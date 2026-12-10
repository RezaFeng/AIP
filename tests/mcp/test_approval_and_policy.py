# -*- coding: utf-8 -*-
"""验证 MCP 审批策略、会话级放行、逐项拒绝继续与绕过防护。"""

import asyncio
import hashlib
import json
import pytest
from contextlib import asynccontextmanager
from datetime import timedelta
from fastapi.responses import Response
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
from mcp.types import CallToolResult, TextContent
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.config import get_config
from app.core.enums.mcp import McpSelectionMode, McpTransport
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunEventType, RunState
from app.core.enums.tool import (
    SessionApprovalMode,
    SessionApprovalScope,
    ToolApprovalMode,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    ToolInvocationState,
    ToolKind,
)
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.models.tool import ToolInvocation, UserTool, UserToolVersion
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.mcp.policy import cancel_affected_mcp_runs, mcp_approval_policy, mcp_tool_callability
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import RunConflictError, create_run, get_owned_interrupt
from app.services.tools.approval import allowed_session_tools, approval_preview
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.execution import ToolNotSentError
from app.services.tools.user_tools import script_tool_callability
from app.services.worker.dispatcher import dispatch_next_run
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel as Model


# ── test_mcp_policy ──

@asynccontextmanager
async def _db(path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def _conn(
    *,
    owner_id: int = 1,
    approval_mode: str = ToolApprovalMode.WRITES,
    enabled: bool = True,
    encrypted_credentials: str | None = None,
    is_deleted: int = 0,
    status: int = 1,
) -> McpConnection:
    return McpConnection(
        id=1,
        owner_id=owner_id,
        name="browser",
        version=1,
        config={"transport": "streamable_http", "url": "http://127.0.0.1:8000/mcp", "auth_type": "none", "headers": {}},
        encrypted_credentials=encrypted_credentials,
        enabled=enabled,
        approval_mode=approval_mode,
        share_credentials=False,
        is_deleted=is_deleted,
        status=status,
    )


def _tool(*, effect: str = ToolEffect.WRITE, enabled: bool = True, is_deleted: int = 0, status: int = 1) -> McpConnectionTool:
    return McpConnectionTool(
        id=1,
        connection_id=1,
        remote_name="act",
        description="act",
        input_schema={"type": "object", "properties": {}},
        annotations={"readOnlyHint": effect == ToolEffect.READ},
        effect=effect,
        enabled=enabled,
        is_deleted=is_deleted,
        status=status,
    )


def test_mcp_approval_policy_matrix_and_overrides() -> None:
    settings = McpSettings(secret_key="k", force_approval=False)
    conn = _conn(approval_mode=ToolApprovalMode.WRITES)

    assert mcp_approval_policy(conn, effect=ToolEffect.READ, actor_id=1, settings=settings)["requires_approval"] is False
    assert mcp_approval_policy(conn, effect=ToolEffect.WRITE, actor_id=1, settings=settings)["requires_approval"] is True

    overridden = mcp_approval_policy(
        conn,
        effect=ToolEffect.WRITE,
        actor_id=1,
        binding_approval_mode=ToolApprovalMode.NEVER,
        settings=settings,
    )
    assert overridden["requires_approval"] is False
    assert overridden["source"] == "agent"

    shared_write = mcp_approval_policy(
        conn,
        effect=ToolEffect.WRITE,
        actor_id=2,
        binding_approval_mode=ToolApprovalMode.NEVER,
        settings=settings,
    )
    assert shared_write["requires_approval"] is True
    assert "untrusted_shared_tool" in shared_write["constraints"]

    caller_forced = mcp_approval_policy(conn, effect=ToolEffect.READ, actor_id=1, require_all=True, settings=settings)
    assert caller_forced["requires_approval"] is True
    assert "caller_requires_approval" in caller_forced["constraints"]

    deploy_forced = mcp_approval_policy(conn, effect=ToolEffect.READ, actor_id=1, settings=McpSettings(secret_key="k", force_approval=True))
    assert deploy_forced["requires_approval"] is True
    assert "deployment_requires_approval" in deploy_forced["constraints"]


def test_mcp_and_script_callability_checks() -> None:
    settings = McpSettings(secret_key="k", force_approval=False)
    disabled_conn = _conn(enabled=False)
    blocked = mcp_tool_callability(disabled_conn, _tool(effect=ToolEffect.READ), 1, settings=settings)
    assert blocked["status"] == ToolCallability.BLOCKED
    assert blocked["reason"] == ToolBlockReason.CONNECTION_DISABLED

    deleted_conn = _conn(is_deleted=1)
    unavailable = mcp_tool_callability(deleted_conn, _tool(effect=ToolEffect.READ), 1, settings=settings)
    assert unavailable["status"] == ToolCallability.BLOCKED
    assert unavailable["reason"] == ToolBlockReason.CONNECTION_UNAVAILABLE

    disabled_tool = mcp_tool_callability(_conn(), _tool(effect=ToolEffect.READ, enabled=False), 1, settings=settings)
    assert disabled_tool["status"] == ToolCallability.BLOCKED
    assert disabled_tool["reason"] == ToolBlockReason.DISABLED

    cred_conn = _conn(encrypted_credentials="enc-secret", approval_mode=ToolApprovalMode.WRITES)
    unshared_creds = mcp_tool_callability(cred_conn, _tool(effect=ToolEffect.READ), 2, settings=settings)
    assert unshared_creds["status"] == ToolCallability.BLOCKED
    assert unshared_creds["reason"] == ToolBlockReason.CREDENTIALS_NOT_SHARED

    share_with_creds = McpConnectionShare(
        connection_id=1,
        user_id=2,
        version=1,
        selection_mode=McpSelectionMode.ALL,
        allowed_tool_names=[],
        allow_credentials=True,
        is_deleted=0,
        status=1,
    )
    shared_allowed = mcp_tool_callability(cred_conn, _tool(effect=ToolEffect.READ), 2, share=share_with_creds, settings=settings)
    assert shared_allowed["status"] == ToolCallability.DIRECT
    assert shared_allowed["reason"] is None

    shared_write = mcp_tool_callability(cred_conn, _tool(effect=ToolEffect.WRITE), 2, share=share_with_creds, settings=settings)
    assert shared_write["status"] == ToolCallability.APPROVAL_REQUIRED
    assert shared_write["reason"] is None

    active_conn = _conn(approval_mode=ToolApprovalMode.NEVER)
    direct = mcp_tool_callability(active_conn, _tool(effect=ToolEffect.WRITE), 1, settings=settings)
    assert direct["status"] == ToolCallability.DIRECT

    script = UserTool(
        id=1,
        owner_id=1,
        name="s1",
        display_name="s1",
        description="d",
        kind=ToolKind.SCRIPT,
        visibility="private",
        enabled=False,
        current_version=1,
        is_deleted=0,
        status=1,
    )
    unverified = UserToolVersion(
        tool_id=1,
        version=1,
        content_hash="h",
        input_schema={"type": "object"},
        verified=False,
        requires_approval=False,
        is_deleted=0,
        status=1,
    )
    assert script_tool_callability(script, unverified, 1)["status"] == ToolCallability.BLOCKED

    script.enabled = True
    verified = UserToolVersion(
        tool_id=1,
        version=1,
        content_hash="h",
        input_schema={"type": "object"},
        verified=True,
        requires_approval=True,
        environment_image=f"sha256:{'a' * 64}",
        is_deleted=0,
        status=1,
    )
    assert script_tool_callability(script, verified, 1)["status"] == ToolCallability.APPROVAL_REQUIRED


def test_cancel_tightened_mcp_runs_cancels_previously_unapproved_run(tmp_path: Path) -> None:
    async def exercise() -> None:
        settings = McpSettings(secret_key="k", force_approval=False)
        async with _db(tmp_path / "tighten.db") as sessions:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password="x", role="user"))
                conn = _conn(approval_mode=ToolApprovalMode.ALWAYS)
                db.add(conn)
                run = await create_run(db, 1, input_text="run")
                db.add(
                    RunMcpTool(
                        run_id=run.id,
                        connection_id=1,
                        remote_name="act",
                        display_name="browser · act",
                        description="act",
                        input_schema={"type": "object"},
                        annotations={},
                        effect=ToolEffect.WRITE,
                        requires_approval=False,
                        approval_policy={"mode": ToolApprovalMode.NEVER, "requires_approval": False},
                    )
                )
                await cancel_affected_mcp_runs(db, conn, only_newly_requiring_approval=True, settings=settings)
                run_id = run.id

            async with sessions() as db:
                updated = await db.get(AgentRun, run_id)
                assert updated is not None and updated.state == "cancelled"

    asyncio.run(exercise())


# ── test_mcp_execution_policy ──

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


# ── test_mcp_session_approval ──

URL = "/api/v1/agents/1/ag-ui"
POLICY = "/api/v1/agents/1/sessions/session/approval-policy"


class ConversationModel(FakeMessagesListChatModel):
    """固定模型响应，真实经过工具审批中间件和检查点恢复。"""

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        """保留正式工具绑定调用，避免访问模型供应商。"""
        return self


async def add_tools(sessions, mode=ToolApprovalMode.ALWAYS, owner_id=1):
    async with sessions.begin() as db:
        db.add(
            McpConnection(
                id=1,
                owner_id=owner_id,
                name="browser",
                config={
                    "transport": McpTransport.STREAMABLE_HTTP,
                    "url": "https://mcp.invalid/mcp",
                    "auth_type": "none",
                    "headers": {},
                },
                approval_mode=mode,
                version=1,
                enabled=True,
                share_credentials=False,
            )
        )
        for tool_id in (1, 2):
            db.add(
                McpConnectionTool(
                    id=tool_id,
                    connection_id=1,
                    remote_name=f"click_{tool_id}",
                    description="浏览器点击",
                    input_schema={"type": "object", "properties": {}},
                    annotations={},
                    effect=ToolEffect.WRITE,
                    enabled=True,
                )
            )
        db.add(
            AgentMcpConnection(
                agent_id=1,
                connection_id=1,
                selection_mode=McpSelectionMode.ALL,
                allowed_tool_names=[],
                approval_mode=ToolApprovalMode.INHERIT,
            )
        )


async def submit(client, headers, version=1):
    """从正式 AG-UI 入口创建运行，以返回的业务 ID 驱动本地 Worker。"""
    response = await client.post(
        URL,
        headers=headers,
        json={
            "threadId": "session",
            "runId": str(uuid4()),
            "messages": [
                {
                    "id": str(uuid4()),
                    "role": "user",
                    "content": "请执行浏览器操作",
                }
            ],
            "forwardedProps": {
                "expected_session_version": version,
            },
        },
    )
    assert response.status_code == 200, response.text
    return response.headers["X-Y-Point-Run-ID"]


def call(tool_id, identity):
    return AIMessage(
        content="",
        tool_calls=[
            {
                "name": mcp_model_tool_name(1, f"click_{tool_id}"),
                "args": {},
                "id": identity,
            }
        ],
    )


def local_stream(monkeypatch, calls, lost=False):
    """隔离外部服务与 SSE 等待，实际工具事务及运行图仍由项目实现执行。"""

    async def stream(*args, **kwargs):
        """让 HTTP 提交立即返回，Worker 在测试中显式推进。"""
        return Response(media_type="text/event-stream")

    async def invoke(auth, name, arguments, timeout, **kwargs):
        calls.append(name)
        if lost:
            raise ConnectionError("response lost after external operation")
        return CallToolResult(content=[TextContent(type="text", text="操作完成")], isError=False)

    monkeypatch.setattr("app.services.sessions.protocol.build_run_stream", stream)
    monkeypatch.setattr("app.services.mcp.tool_source.call_mcp_tool", invoke)
    monkeypatch.setattr(get_config(), "MCP_FORCE_APPROVAL", False)
    monkeypatch.setattr(get_config(), "MCP_SESSION_ALLOW_ALL", True)


@pytest.mark.parametrize("lost", [False, True])
def test_never_manual_write_executes_without_approval_and_keeps_unknown(tmp_path, monkeypatch, lost):
    """继承 never 的普通写直接执行；响应丢失仍记录未知且不会补做。"""
    calls = []
    local_stream(monkeypatch, calls, lost)

    async def exercise():
        """通过正式提交和 Worker 执行核对配置、执行状态及副作用次数。"""
        async with environment(tmp_path) as (sessions, client, headers):
            await add_tools(sessions, ToolApprovalMode.NEVER)
            run_id = await submit(client, headers)
            model = ConversationModel(responses=[call(1, "first"), AIMessage(content="操作已处理")])
            result = await execute_text_run(
                sessions,
                run_id,
                model,
                tmp_path / "checkpoints.db",
                resolve_tools=make_worker_tool_resolver(sessions),
                lease_seconds=10,
                poll_seconds=0.05,
            )
            assert calls == ["click_1"]
            assert result.state == (RunState.FAILED if lost else RunState.COMPLETED)
            async with sessions() as db:
                invocation = await db.scalar(select(ToolInvocation).where(ToolInvocation.run_id == run_id))
                assert invocation.state == (ToolInvocationState.UNKNOWN if lost else ToolInvocationState.COMPLETED)
                if lost:
                    assert invocation.failure_code == RunCallFailure.RESULT_UNKNOWN

    asyncio.run(exercise())


@pytest.mark.parametrize("scope", [SessionApprovalScope.TOOL, SessionApprovalScope.ALL])
def test_scope_http_resume_allows_later_calls_and_revoke_is_versioned(tmp_path, monkeypatch, scope):
    """会话授权与审批原子提交，同轮重复调用免审批，工具范围和撤销仍生效。"""
    calls = []
    local_stream(monkeypatch, calls)

    async def exercise():
        """实际恢复原审批，再验证后续调用、幂等、跨用户和撤销版本。"""
        async with environment(tmp_path) as (sessions, client, headers):
            await add_tools(sessions)
            run_id = await submit(client, headers)
            model = ConversationModel(responses=[call(1, "first"), call(1, "second"), call(2, "third"), AIMessage(content="操作已完成")])
            options = {
                "resolve_tools": make_worker_tool_resolver(sessions),
                "lease_seconds": 10,
                "poll_seconds": 0.05,
            }
            paused = await execute_text_run(sessions, run_id, model, tmp_path / "checkpoints.db", **options)
            assert paused.state == RunState.INTERRUPTED and not calls
            approval_response = await client.get(f"/api/v1/runs/{run_id}/interrupt", headers=headers)
            approval = approval_response.json()["data"]
            assert approval["allowed_scopes"] == ["once", "tool", "all"]
            thread = (await client.get(f"{URL}/threads/session", headers=headers)).json()["data"]
            body = {
                "threadId": "session",
                "runId": str(uuid4()),
                "messages": thread["messages"],
                "resume": [
                    {
                        "interruptId": approval["id"],
                        "status": "resolved",
                        "payload": {
                            "decision": "approve",
                            "scope": scope,
                        },
                    }
                ],
            }
            response = await client.post(URL, headers=headers, json=body)
            assert response.status_code == 200, response.text
            assert (await client.post(URL, headers=headers, json=body)).status_code == 200
            before = (await client.get(POLICY, headers=headers)).json()["data"]
            assert before["version"] == 2 and len(before["tools"]) == (1 if scope == SessionApprovalScope.TOOL else 2)
            assert "content_hash" not in str(before) and "mcp.invalid" not in str(before)
            body["resume"][0]["payload"]["scope"] = "once"
            assert (await client.post(URL, headers=headers, json=body)).status_code == 409
            result = await execute_text_run(sessions, run_id, model, tmp_path / "checkpoints.db", resume=True, **options)
            assert calls == (["click_1", "click_1"] if scope == SessionApprovalScope.TOOL else ["click_1", "click_1", "click_2"])
            assert result.state == (RunState.INTERRUPTED if scope == SessionApprovalScope.TOOL else RunState.COMPLETED), result.failure_code
            async with sessions() as db:
                events = (await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id))).all()
                assert sum(event.event_type == RunEventType.APPROVAL_POLICY_CHANGED for event in events) == 1
                assert sum(event.event_type == RunEventType.MCP_APPROVAL_ALLOWED for event in events) >= 1
            if scope == SessionApprovalScope.TOOL:
                async with sessions.begin() as db:
                    await resolve_interrupt(db, run_id, 1, InterruptDecision.APPROVE)
                final = await execute_text_run(sessions, run_id, model, tmp_path / "checkpoints.db", resume=True, **options)
                assert final.state == RunState.COMPLETED
            followup_id = await submit(client, headers, 2)
            followup = ConversationModel(responses=[call(1, "next-turn"), AIMessage(content="后续轮次完成")])
            final = await execute_text_run(sessions, followup_id, followup, tmp_path / "checkpoints.db", **options)
            assert final.state == RunState.COMPLETED and calls[-1] == "click_1"
            login = await client.post(
                "/api/v1/auth/login",
                json={
                    "identifier": "ag-ui-other",
                    "password": "StrongPassword123",
                },
            )
            foreign = {
                "Authorization": f"Bearer {login.json()['data']['access_token']}",
            }
            assert (await client.get(POLICY, headers=foreign)).status_code == 404
            assert (await client.delete(f"{POLICY}?expected_version=2", headers=foreign)).status_code == 404
            assert (await client.delete(f"{POLICY}?expected_version=1", headers=headers)).status_code == 409
            revoke_version = 2
            if scope == SessionApprovalScope.ALL:
                partial = await client.delete(f"{POLICY}?expected_version=2&tool_id=2", headers=headers)
                assert partial.status_code == 200
                assert partial.json()["data"]["version"] == 3
                assert [tool["tool_id"] for tool in partial.json()["data"]["tools"]] == [1]
                async with sessions() as db:
                    remaining = await allowed_session_tools(db, await db.get(AgentRun, run_id))
                    assert set(remaining) == {mcp_model_tool_name(1, "click_1")}
                assert (await client.delete(f"{POLICY}?expected_version=2", headers=headers)).status_code == 409
                revoke_version = 3
            revoked = await client.delete(f"{POLICY}?expected_version={revoke_version}", headers=headers)
            assert revoked.status_code == 200 and revoked.json()["data"]["tools"] == []
            async with sessions() as db:
                assert not await allowed_session_tools(db, await db.get(AgentRun, run_id), run_settings=get_config().to_run_runtime_settings())

    asyncio.run(exercise())


@pytest.mark.parametrize("constraint", ["deployment", "caller", "shared", "allow_all_disabled", "changed_version"])
def test_session_grants_cannot_override_constraints_or_tool_changes(tmp_path, monkeypatch, constraint):
    """已有放行在强制审批、共享写工具、部署禁用和版本变化后不能继续生效。"""
    calls = []
    local_stream(monkeypatch, calls)

    async def exercise():
        """真实生成审批与会话授权，再改变一项约束并从新数据库会话复核。"""
        async with environment(tmp_path) as (sessions, client, headers):
            await add_tools(sessions)
            run_id = await submit(client, headers)
            model = ConversationModel(responses=[call(1, "first"), AIMessage(content="完成")])
            options = {
                "resolve_tools": make_worker_tool_resolver(sessions),
                "lease_seconds": 10,
                "poll_seconds": 0.05,
            }
            await execute_text_run(sessions, run_id, model, tmp_path / "checkpoints.db", **options)
            async with sessions.begin() as db:
                await resolve_interrupt(
                    db,
                    run_id,
                    1,
                    InterruptDecision.APPROVE,
                    scope=SessionApprovalScope.ALL,
                    run_settings=get_config().to_run_runtime_settings(),
                )
            async with sessions() as db:
                assert len(await allowed_session_tools(db, await db.get(AgentRun, run_id), run_settings=get_config().to_run_runtime_settings())) == 2
            if constraint == "deployment":
                monkeypatch.setattr(get_config(), "MCP_FORCE_APPROVAL", True)
            elif constraint == "allow_all_disabled":
                monkeypatch.setattr(get_config(), "MCP_SESSION_ALLOW_ALL", False)
            else:
                async with sessions.begin() as db:
                    if constraint == "caller":
                        (await db.get(AgentRun, run_id)).require_mcp_approval = True
                    elif constraint == "shared":
                        (await db.get(McpConnection, 1)).owner_id = 2
                    else:
                        (await db.get(McpConnection, 1)).version += 1
            async with sessions() as db:
                assert not await allowed_session_tools(db, await db.get(AgentRun, run_id), run_settings=get_config().to_run_runtime_settings())
            assert calls == []

    asyncio.run(exercise())


@pytest.mark.parametrize("constraint", ["deployment", "caller", "shared", "all_disabled", "invalid_scope", "reject_scope"])
def test_http_rejects_unauthorized_session_grants_without_mutating_approval(tmp_path, monkeypatch, constraint):
    """服务端拒绝伪造或受约束的会话放行，失败不改变待审批及会话策略。"""
    calls = []
    local_stream(monkeypatch, calls)

    async def exercise():
        """在生成真实中断后改变约束，再尝试通过 HTTP 扩大审批范围。"""
        async with environment(tmp_path) as (sessions, client, headers):
            await add_tools(sessions)
            run_id = await submit(client, headers)
            model = ConversationModel(responses=[call(1, "first"), AIMessage(content="完成")])
            await execute_text_run(
                sessions,
                run_id,
                model,
                tmp_path / "checkpoints.db",
                resolve_tools=make_worker_tool_resolver(sessions),
                lease_seconds=10,
                poll_seconds=0.05,
            )
            if constraint == "deployment":
                monkeypatch.setattr(get_config(), "MCP_FORCE_APPROVAL", True)
            elif constraint == "all_disabled":
                monkeypatch.setattr(get_config(), "MCP_SESSION_ALLOW_ALL", False)
            elif constraint in ("caller", "shared"):
                async with sessions.begin() as db:
                    if constraint == "caller":
                        (await db.get(AgentRun, run_id)).require_mcp_approval = True
                    else:
                        (await db.get(McpConnection, 1)).owner_id = 2
            approval = (await client.get(f"/api/v1/runs/{run_id}/interrupt", headers=headers)).json()["data"]
            if constraint in ("deployment", "caller", "shared"):
                assert approval["allowed_scopes"] == ["once"]
            if constraint == "all_disabled":
                assert approval["allowed_scopes"] == ["once", "tool"]
            thread = (await client.get(f"{URL}/threads/session", headers=headers)).json()["data"]
            response = await client.post(
                URL,
                headers=headers,
                json={
                    "threadId": "session",
                    "runId": str(uuid4()),
                    "messages": thread["messages"],
                    "resume": [
                        {
                            "interruptId": approval["id"],
                            "status": "resolved",
                            "payload": {
                                "decision": "reject_continue" if constraint == "reject_scope" else "approve",
                                "scope": "invalid" if constraint == "invalid_scope" else "all",
                            },
                        }
                    ],
                },
            )
            assert response.status_code == 409, response.text
            current = (await client.get(f"/api/v1/runs/{run_id}/interrupt", headers=headers)).json()["data"]
            assert current["state"] == InterruptState.PENDING and current["resolution"] is None
            policy = (await client.get(POLICY, headers=headers)).json()["data"]
            assert policy["mode"] == SessionApprovalMode.ASK and policy["version"] == 1 and not policy["tools"]
            assert not calls

    asyncio.run(exercise())


def test_revocation_after_model_response_prevents_unapproved_side_effect(tmp_path, monkeypatch):
    """模型前读到的放行若在工具执行前撤销，不得据旧内存集合执行副作用。"""
    from app.models.session import AgentSession
    from app.services.sessions.service import revoke_agent_session_grants as revoke_session_grants

    calls = []
    local_stream(monkeypatch, calls)

    async def exercise():
        """在模型返回第二次调用时撤销策略，执行中间件必须再次拒绝自动放行。"""
        async with environment(tmp_path) as (sessions, client, headers):
            await add_tools(sessions)
            run_id = await submit(client, headers)
            original = ConversationModel._agenerate

            async def generate(model, *args, **kwargs):
                """在模型响应与工具执行之间插入另一事务的真实授权撤销。"""
                response = await original(model, *args, **kwargs)
                if any(call["id"] == "after-revocation" for call in response.generations[0].message.tool_calls):
                    async with sessions.begin() as db:
                        session = await db.get(AgentSession, "session")
                        await revoke_session_grants(db, session, session.approval_policy_version)
                return response

            monkeypatch.setattr(ConversationModel, "_agenerate", generate)
            model = ConversationModel(responses=[call(1, "first"), call(1, "after-revocation"), AIMessage(content="完成")])
            options = {
                "resolve_tools": make_worker_tool_resolver(sessions),
                "lease_seconds": 10,
                "poll_seconds": 0.05,
            }
            paused = await execute_text_run(sessions, run_id, model, tmp_path / "checkpoints.db", **options)
            assert paused.state == RunState.INTERRUPTED
            async with sessions.begin() as db:
                await resolve_interrupt(db, run_id, 1, InterruptDecision.APPROVE, scope=SessionApprovalScope.TOOL)
            result = await execute_text_run(sessions, run_id, model, tmp_path / "checkpoints.db", resume=True, **options)
            assert result.state in (RunState.INTERRUPTED, RunState.FAILED)
            assert calls == ["click_1"], "撤销后仍执行了未经本次明确批准的调用"

    asyncio.run(exercise())


# ── test_mcp_approval_continue ──

def test_preview_omits_credentials_text_and_url_query():
    """可理解目标和数量，但不披露自由文本、密钥、路径及 URL 用户信息。"""
    preview = approval_preview(
        {
            "order_id": "order-7",
            "order_ids": ["a", "b"],
            "quantity": 2,
            "url": "https://name:private-secret@example.com/private-path?token=private-secret",
            "text": "private-secret",
            "password": "private-secret",
            "path": "/private-secret",
        }
    )
    assert preview == {
        "order_id": "order-7",
        "order_ids_count": 2,
        "quantity": 2,
        "target_host": "example.com",
    }
    assert "private" not in str(preview)


@pytest.mark.parametrize("decision", ["resolve", "reject_continue", "stop", "reject"])
def test_real_graph_approval_continuation_and_legacy_stop(tmp_path: Path, decision):
    """混合批准只执行指定项；拒绝后新 ID 不绕过；旧 reject 仍停止整轮。"""
    executed = []

    @tool
    async def query_orders(order_id: str) -> str:
        """查询订单，不修改订单。"""
        executed.append(("query", order_id))
        return "已查到订单，共 2 条"

    @tool
    async def delete_orders(order_id: str) -> str:
        """删除目标订单。"""
        executed.append(("delete", order_id))
        return "已删除"

    async def tools(db, run):
        """两个动作都必须得到独立的审批决定。"""
        return [query_orders, delete_orders], {
            "query_orders": True,
            "delete_orders": True,
        }

    async def exercise():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'approval.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        checkpoint = tmp_path / "checkpoint.db"
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="approval-user", password="unused", status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="查询订单并删除异常订单", max_model_calls=4)
            paused = await execute_text_run(
                sessions,
                run.id,
                Model(
                    responses=[
                        AIMessage(
                            content="",
                            tool_calls=[
                                {
                                    "name": "query_orders",
                                    "args": {
                                        "order_id": "order-7",
                                    },
                                    "id": "query-1",
                                },
                                {
                                    "name": "delete_orders",
                                    "args": {
                                        "order_id": "order-7",
                                    },
                                    "id": "delete-1",
                                },
                            ],
                        )
                    ]
                ),
                checkpoint,
                resolve_tools=tools,
            )
            assert paused.state == "interrupted" and not executed
            async with sessions.begin() as db:
                interrupt = await get_owned_interrupt(db, run.id, 1)
                actions = interrupt.payload["actions"]
                assert [action["call_id"] for action in actions] == ["query-1", "delete-1"]
                assert len({action["action_id"] for action in actions}) == 2
                assert actions[1]["preview"] == {
                    "order_id": "order-7",
                }
                decisions = (
                    [
                        {
                            "action_id": action["action_id"],
                            "decision": "approve" if index == 0 else "reject",
                        }
                        for index, action in enumerate(actions)
                    ]
                    if decision == "resolve"
                    else None
                )
                await resolve_interrupt(db, run.id, 1, decision, expected_interrupt_id=interrupt.id, decisions=decisions)
                again = await resolve_interrupt(db, run.id, 1, decision, expected_interrupt_id=interrupt.id, decisions=decisions)
                assert again.resolution["decision"] == decision
                with pytest.raises(RunConflictError):
                    await resolve_interrupt(db, run.id, 1, "approve", expected_interrupt_id=interrupt.id)
            if decision in {"stop", "reject"}:
                async with sessions() as db:
                    assert (await db.get(AgentRun, run.id)).state == "cancelled"
                assert not executed
                return
            # 模型用新的调用 ID、改参数再次请求删除，正式执行层必须挡住。
            resumed_model = Model(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "delete_orders",
                                "args": {
                                    "order_id": "another-order",
                                },
                                "id": "delete-2",
                            }
                        ],
                    ),
                    AIMessage(content="订单查询汇总；删除被拒绝。"),
                ]
            )

            async def resolve_model(db, current):
                """重新调度后使用同一审批检查点。"""
                return resumed_model

            completed = await dispatch_next_run(sessions, checkpoint, resolve_model=resolve_model, resolve_tools=tools)
            assert completed.state == "completed", completed.failure_code
            assert executed == ([("query", "order-7")] if decision == "resolve" else [])
            async with sessions() as db:
                final = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == "assistant"))
                assert "已拒绝且未执行" in final.content and "拒绝不会回滚" in final.content
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_batch_stop_and_invalid_binding_execute_nothing(tmp_path):
    """整批出现 stop 优先终止；错序、缺项、过期不能变成隐式批准。"""

    async def exercise():
        from app.services.runs.lifecycle import claim_run, create_interrupt_request

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'batch.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="两个动作")
                run = await claim_run(db, run.id)
                interrupt = await create_interrupt_request(
                    db,
                    run.id,
                    run.lease_token,
                    "checkpoint",
                    kind=InterruptKind.TOOL_APPROVAL,
                    payload={
                        "actions": [
                            {
                                "name": "one",
                                "arguments_hash": "a" * 64,
                                "action_id": "first",
                            },
                            {
                                "name": "two",
                                "arguments_hash": "b" * 64,
                                "action_id": "second",
                            },
                        ],
                    },
                )
                with pytest.raises(ValueError):
                    await resolve_interrupt(
                        db,
                        run.id,
                        1,
                        "resolve",
                        decisions=[
                            {
                                "action_id": "second",
                                "decision": "approve",
                            }
                        ],
                    )
                chosen = [
                    {
                        "action_id": "first",
                        "decision": "approve",
                    },
                    {
                        "action_id": "second",
                        "decision": "stop",
                    },
                ]
                await resolve_interrupt(db, run.id, 1, "resolve", decisions=chosen)
                assert run.state == "cancelled" and interrupt.state == InterruptState.CANCELLED
                other = await create_run(db, 1, input_text="审批过期")
                other = await claim_run(db, other.id)
                expired = await create_interrupt_request(
                    db,
                    other.id,
                    other.lease_token,
                    "expired",
                    kind=InterruptKind.TOOL_APPROVAL,
                    payload={
                        "actions": [
                            {
                                "name": "one",
                                "arguments_hash": "a" * 64,
                            }
                        ],
                    },
                )
                expired.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
                await db.flush()
                with pytest.raises(RunConflictError):
                    await resolve_interrupt(db, other.id, 1, "reject_continue")
        finally:
            await engine.dispose()

    asyncio.run(exercise())
