# -*- coding: utf-8 -*-
"""MCP 公共 per-user 运行时集成测试：身份透传签名、user_secret 个人凭据注入、会话放行与空间隐私判定。"""

import asyncio
from contextlib import asynccontextmanager
import hashlib
import hmac
import json
from pathlib import Path
import urllib.parse

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic_ai.models.test import TestModel
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
import pytest
import uvicorn

from app.core.credentials import encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.governance import ResourceGrant
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, McpUserCredential
from app.services.mcp.bindings import (
    has_non_public_shared_run_mcp_connection,
    mcp_model_tool_name,
    snapshot_run_mcp_tools,
    validate_agent_mcp_connections,
)
from app.services.mcp.tool_source import (
    McpToolSource,
    _mcp_session_grant_candidates,
    mcp_session_grant_token,
)
from app.services.tools.definitions import RemoteToolError
from app.services.tools.bindings import (
    ToolContext,
    ToolSourceContext,
    bind_tool_context,
)
from tests.mcp._helpers import database, free_port, running


@asynccontextmanager
async def _serve_fastmcp_with_headers(server: FastMCP):
    """启动本地 Streamable HTTP FastMCP 服务，记录每个 POST 请求的 HTTP 头与 JSON-RPC method。"""
    port = free_port()
    asgi_app = server.streamable_http_app()
    captured: list[tuple[str | None, dict[str, str]]] = []

    async def observe(scope, receive, send):
        if scope["type"] == "http" and scope["method"] == "POST":
            headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", ())}
            chunks: list[bytes] = []

            async def wrapped_receive():
                message = await receive()
                if message["type"] == "http.request":
                    chunks.append(message.get("body", b""))
                    if not message.get("more_body", False):
                        method: str | None = None
                        try:
                            parsed = json.loads(b"".join(chunks).decode("utf-8"))
                            if isinstance(parsed, dict) and isinstance(parsed.get("method"), str):
                                method = parsed["method"]
                        except Exception:
                            pass
                        captured.append((method, headers))
                return message

            return await asgi_app(scope, wrapped_receive, send)
        return await asgi_app(scope, receive, send)

    http_server = uvicorn.Server(uvicorn.Config(observe, host="127.0.0.1", port=port, log_level="error"))
    task = asyncio.create_task(http_server.serve())
    try:
        while not http_server.started:
            if task.done():
                await task
            await asyncio.sleep(0.02)
        yield f"http://127.0.0.1:{port}/mcp", captured
    finally:
        http_server.should_exit = True
        await task


def _run_ctx() -> RunContext[None]:
    return RunContext(deps=None, model=TestModel(), usage=RunUsage())


def _mark_published(conn: McpConnection) -> McpConnection:
    conn.published_version = conn.version
    conn.published_snapshot = {
        "name": conn.name,
        "config": dict(conn.config or {}),
        "enabled": bool(conn.enabled),
        "share_credentials": bool(conn.share_credentials),
        "approval_mode": conn.approval_mode,
    }
    conn.published_encrypted_credentials = conn.encrypted_credentials
    return conn


@pytest.mark.anyio
async def test_public_pairing_code_identity_propagation_runtime(tmp_path: Path) -> None:
    server = FastMCP("pairing-runtime", stateless_http=True, json_response=True)

    @server.tool(annotations=ToolAnnotations(readOnlyHint=False))
    def create_ticket(title: str) -> dict:
        return {"created": title}

    conn_secret = "conn-master-hmac-secret-01"
    async with _serve_fastmcp_with_headers(server) as (url, captured):
        async with database(tmp_path / "pairing.db") as sessions:
            async with sessions.begin() as db:
                conn = _mark_published(
                    McpConnection(
                        id=101,
                        owner_id=1,
                        name="CorpDesk",
                        version=1,
                        config={
                            "transport": McpTransport.STREAMABLE_HTTP.value,
                            "url": url,
                            "auth_type": McpAuthType.BEARER.value,
                            "headers": {},
                            "user_binding_mode": McpUserBindingMode.PAIRING_CODE.value,
                            "propagate_user_identity": True,
                        },
                        encrypted_credentials=encrypt_credentials(conn_secret, {}),
                        enabled=True,
                        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                        share_credentials=False,
                        is_deleted=0,
                        status=1,
                    )
                )
                tool = McpConnectionTool(
                    id=201,
                    connection_id=101,
                    remote_name="create_ticket",
                    description="创建工单",
                    input_schema={"type": "object", "properties": {"title": {"type": "string"}}, "required": ["title"]},
                    annotations={"readOnlyHint": False},
                    effect=ToolEffect.WRITE.value,
                    enabled=True,
                    is_deleted=0,
                    status=1,
                )
                agent = AgentConfig(id=301, owner_id=2, name="工单助手", is_deleted=0, status=1)
                db.add_all([conn, tool, agent])
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=101,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    )
                )
                await db.flush()

                # Employee 2 无需 McpConnectionShare 即可校验绑定
                validated = await validate_agent_mcp_connections(
                    db,
                    [{"connection_id": 101, "selection_mode": McpSelectionMode.ALL.value}],
                    actor_id=2,
                )
                assert len(validated) == 1
                db.add(
                    AgentMcpConnection(
                        agent_id=301,
                        connection_id=101,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    )
                )

            run = await running(sessions, owner=2)
            async with sessions.begin() as db:
                snapshots = await snapshot_run_mcp_tools(db, run.id, agent_id=301, actor_id=2)
                assert len(snapshots) == 1
                assert snapshots[0].requires_approval is False
                assert snapshots[0].approval_policy is not None
                assert snapshots[0].approval_policy["constraints"] == []

            source = McpToolSource()
            settings = AppSettings()
            async with sessions() as db:
                src_ctx = ToolSourceContext(sessions=sessions, model=None, settings=settings)
                toolsets = await source.extra_toolsets(db, run, context=src_ctx, defer_loading=False)
                assert len(toolsets) == 1
                toolset = toolsets[0]

            model_tool_name = mcp_model_tool_name(101, "create_ticket")
            ctx = ToolContext(sessions, run.id, run.owner_id, run.lease_token or "", settings=settings)
            rctx = _run_ctx()
            run_toolset = await toolset.for_run(rctx)
            async with run_toolset:
                tools = await run_toolset.get_tools(rctx)
                assert model_tool_name in tools
                with bind_tool_context(ctx):
                    result = await run_toolset.call_tool(model_tool_name, {"title": "VPN故障"}, rctx, tools[model_tool_name])
            assert json.loads(result) == {"created": "VPN故障"}

            call_headers = [hdrs for method, hdrs in captured if method == "tools/call"]
            assert len(call_headers) == 1
            hdrs = call_headers[0]
            assert hdrs["authorization"] == f"Bearer {conn_secret}"
            assert hdrs["x-y-point-user-id"] == "2"
            assert hdrs["x-y-point-username"] == urllib.parse.quote("sessions-2", safe="-_.~")
            assert hdrs["x-y-point-connection-id"] == "101"
            assert hdrs["x-y-point-tenant-id"] == "1"
            ts = hdrs["x-y-point-timestamp"]
            canonical = (
                f"v2:{ts}:101:2:{hdrs['x-y-point-username']}:1:"
                f"{hdrs.get('x-y-point-tenant-slug', '')}:"
                f"{hdrs.get('x-y-point-employee-no', '')}:"
                f"{hdrs.get('x-y-point-org-code', '')}"
            )
            expected_sig = "v2=" + hmac.new(conn_secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
            assert hdrs["x-y-point-signature"] == expected_sig


@pytest.mark.anyio
async def test_public_user_secret_runtime_binding_injection_and_redaction(tmp_path: Path) -> None:
    server = FastMCP("user-secret-runtime", stateless_http=True, json_response=True)
    user2_token = "u2-personal-secret-token-xyz987"

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def fetch_profile(mode: str = "ok") -> str:
        if mode == "fail":
            raise RuntimeError(f"upstream rejected token {user2_token}")
        return "profile-ok"

    async with _serve_fastmcp_with_headers(server) as (url, captured):
        async with database(tmp_path / "user_secret.db") as sessions:
            async with sessions.begin() as db:
                conn = _mark_published(
                    McpConnection(
                        id=102,
                        owner_id=1,
                        name="GitLab",
                        version=1,
                        config={
                            "transport": McpTransport.STREAMABLE_HTTP.value,
                            "url": url,
                            "auth_type": McpAuthType.BEARER.value,
                            "headers": {},
                            "user_binding_mode": McpUserBindingMode.USER_SECRET.value,
                            "propagate_user_identity": False,
                        },
                        encrypted_credentials=None,
                        enabled=True,
                        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                        share_credentials=False,
                        is_deleted=0,
                        status=1,
                    )
                )
                private_conn = McpConnection(
                    id=103,
                    owner_id=1,
                    name="PrivateOnly",
                    version=1,
                    config={
                        "transport": McpTransport.STREAMABLE_HTTP.value,
                        "url": url,
                        "auth_type": McpAuthType.NONE.value,
                        "headers": {},
                    },
                    encrypted_credentials=None,
                    enabled=True,
                    approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                    share_credentials=False,
                    is_deleted=0,
                    status=1,
                )
                tool = McpConnectionTool(
                    id=202,
                    connection_id=102,
                    remote_name="fetch_profile",
                    description="读取个人资料",
                    input_schema={"type": "object", "properties": {"mode": {"type": "string"}}},
                    annotations={"readOnlyHint": True},
                    effect=ToolEffect.READ.value,
                    enabled=True,
                    is_deleted=0,
                    status=1,
                )
                agent = AgentConfig(id=302, owner_id=2, name="GitLab助手", is_deleted=0, status=1)
                db.add_all([conn, private_conn, tool, agent])
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=102,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    )
                )
                await db.flush()

                # 私有连接上仅存在个人凭据记录（无 ResourceGrant）时，不能当作共享授权
                db.add(
                    McpUserCredential(
                        connection_id=103,
                        user_id=2,
                        encrypted_user_credentials=encrypt_credentials("dummy", {}),
                        is_deleted=0,
                        status=1,
                    )
                )
                await db.flush()
                with pytest.raises(CustomException) as exc_info:
                    await validate_agent_mcp_connections(
                        db,
                        [{"connection_id": 103, "selection_mode": McpSelectionMode.ALL.value}],
                        actor_id=2,
                    )
                assert exc_info.value.status_code == 404

                db.add(
                    AgentMcpConnection(
                        agent_id=302,
                        connection_id=102,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    )
                )

            run = await running(sessions, owner=2)
            # 未绑定个人密钥时 snapshot_run_mcp_tools 依然放行
            async with sessions.begin() as db:
                snapshots = await snapshot_run_mcp_tools(db, run.id, agent_id=302, actor_id=2)
                assert len(snapshots) == 1

            source = McpToolSource()
            settings = AppSettings()
            async with sessions() as db:
                src_ctx = ToolSourceContext(sessions=sessions, model=None, settings=settings)
                toolsets = await source.extra_toolsets(db, run, context=src_ctx, defer_loading=False)
                toolset = toolsets[0]

            model_tool_name = mcp_model_tool_name(102, "fetch_profile")
            ctx = ToolContext(sessions, run.id, run.owner_id, run.lease_token or "", settings=settings)
            rctx = _run_ctx()

            # 1) 未绑定个人凭据：抛出 RemoteToolError(user_binding_required) 且不向远端发起 tools/call
            unbound_toolset = await toolset.for_run(rctx)
            async with unbound_toolset:
                tools = await unbound_toolset.get_tools(rctx)
                with bind_tool_context(ctx):
                    with pytest.raises(RemoteToolError) as err_info:
                        await unbound_toolset.call_tool(model_tool_name, {"mode": "ok"}, rctx, tools[model_tool_name])
                assert err_info.value.failure_code == RunCallFailure.PERMISSION_DENIED
                payload = json.loads(str(err_info.value))
                assert payload["error"] == "user_binding_required"
                assert payload["retryable"] is True
                assert not any(method == "tools/call" for method, _ in captured)

            # 2) 为 Employee 2 写入个人凭据（McpUserCredential）后，调用成功并携带个人 Bearer Token
            async with sessions.begin() as db:
                db.add(
                    McpUserCredential(
                        connection_id=102,
                        user_id=2,
                        encrypted_user_credentials=encrypt_credentials(user2_token, {}),
                        is_deleted=0,
                        status=1,
                    )
                )

            bound_toolset = await toolset.for_run(rctx)
            async with bound_toolset:
                tools = await bound_toolset.get_tools(rctx)
                with bind_tool_context(ctx):
                    ok_result = await bound_toolset.call_tool(model_tool_name, {"mode": "ok"}, rctx, tools[model_tool_name])
                assert ok_result == "profile-ok"

                call_headers = [hdrs for method, hdrs in captured if method == "tools/call"]
                assert len(call_headers) == 1
                assert call_headers[0]["authorization"] == f"Bearer {user2_token}"

                # 3) 远端报错中若回显个人密钥，必须被脱敏
                with bind_tool_context(ctx):
                    with pytest.raises(RemoteToolError) as remote_err:
                        await bound_toolset.call_tool(model_tool_name, {"mode": "fail"}, rctx, tools[model_tool_name])
                err_text = str(remote_err.value)
                assert user2_token not in err_text
                assert "remote_error" in err_text


@pytest.mark.anyio
async def test_session_grants_and_space_privacy_for_public_per_user_connections(tmp_path: Path) -> None:
    async with database(tmp_path / "grants_privacy.db") as sessions:
        async with sessions.begin() as db:
            per_user_conn = _mark_published(
                McpConnection(
                    id=104,
                    owner_id=1,
                    name="PerUserWrites",
                    version=2,
                    config={
                        "transport": McpTransport.STREAMABLE_HTTP.value,
                        "url": "https://mcp.example.invalid/mcp",
                        "auth_type": McpAuthType.BEARER.value,
                        "headers": {},
                        "user_binding_mode": McpUserBindingMode.PAIRING_CODE.value,
                        "propagate_user_identity": True,
                    },
                    encrypted_credentials=encrypt_credentials("conn-key-104", {}),
                    enabled=True,
                    approval_mode=ToolApprovalMode.CONTROLLED_WRITE.value,
                    share_credentials=True,
                    is_deleted=0,
                    status=1,
                )
            )
            static_shared_conn = _mark_published(
                McpConnection(
                    id=105,
                    owner_id=1,
                    name="PublicStaticDocs",
                    version=1,
                    config={
                        "transport": McpTransport.STREAMABLE_HTTP.value,
                        "url": "https://mcp.example.invalid/static",
                        "auth_type": McpAuthType.BEARER.value,
                        "headers": {},
                    },
                    encrypted_credentials=encrypt_credentials("static-key-105", {}),
                    enabled=True,
                    approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                    share_credentials=True,
                    is_deleted=0,
                    status=1,
                )
            )
            write_tool = McpConnectionTool(
                id=204,
                connection_id=104,
                remote_name="update_record",
                description="更新记录",
                input_schema={"type": "object", "properties": {}},
                annotations={"readOnlyHint": False},
                effect=ToolEffect.WRITE.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            db.add_all(
                [
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=104,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    ),
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=105,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    ),
                ]
            )
            read_tool = McpConnectionTool(
                id=205,
                connection_id=105,
                remote_name="search_kb",
                description="检索知识库",
                input_schema={"type": "object", "properties": {}},
                annotations={"readOnlyHint": True},
                effect=ToolEffect.READ.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            agent_per_user = AgentConfig(id=304, owner_id=2, name="写操作助手", is_deleted=0, status=1)
            agent_static = AgentConfig(id=305, owner_id=2, name="公共检索助手", is_deleted=0, status=1)
            db.add_all([per_user_conn, static_shared_conn, write_tool, read_tool, agent_per_user, agent_static])
            await db.flush()
            db.add_all(
                [
                    AgentMcpConnection(
                        agent_id=304,
                        connection_id=104,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                    AgentMcpConnection(
                        agent_id=305,
                        connection_id=105,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                ]
            )

        run_per_user = await running(sessions, owner=2)
        run_static = await running(sessions, owner=2)

        async with sessions.begin() as db:
            per_user_rows = await snapshot_run_mcp_tools(db, run_per_user.id, agent_id=304, actor_id=2)
            static_rows = await snapshot_run_mcp_tools(db, run_static.id, agent_id=305, actor_id=2)
            assert len(per_user_rows) == 1
            assert per_user_rows[0].requires_approval is True
            assert per_user_rows[0].approval_policy is not None
            assert per_user_rows[0].approval_policy["constraints"] == []
            assert len(static_rows) == 1

            # 会话级放行：Employee 2 对 public per-user 连接可生成会话放行 token 与候选集
            conn_104 = await db.get(McpConnection, 104)
            assert conn_104 is not None
            run_settings = RunRuntimeSettings()
            token = mcp_session_grant_token(run_per_user, per_user_rows[0], conn_104, run_settings)
            assert token is not None
            assert token["connection_id"] == 104
            assert token["remote_name"] == "update_record"

            candidates = await _mcp_session_grant_candidates(db, run_per_user, run_settings)
            expected_name = mcp_model_tool_name(104, "update_record")
            assert expected_name in candidates
            assert candidates[expected_name]["connection_version"] == 2

            # 空间隐私判定：public per-user 连接视为个人连接（True），public static share_credentials=True 视为非个人连接（False）
            assert await has_non_public_shared_run_mcp_connection(db, run_per_user.id) is True
            assert await has_non_public_shared_run_mcp_connection(db, run_static.id) is False
