# -*- coding: utf-8 -*-
"""协作空间 MCP 严格调用人身份透传测试（per-user/静态双主体解析、智能感知写工具挂载与群助手任务派发）。"""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai.models.test import TestModel
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
import pytest
from sqlalchemy import select

from app.core.credentials import encrypt_credentials
from app.core.enums.common import UserRole
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.run import RunState
from app.core.enums.space import SpaceAgentAccessTier
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, McpUserCredential, RunMcpTool
from app.models.run import AgentRun
from app.models.space import CollabMessage, CollabSpace
from app.services.mcp.bindings import (
    inspect_space_assistant_mcp_health,
    load_run_mcp_tools,
    mcp_model_tool_name,
)
from app.services.mcp.policy import cancel_affected_mcp_runs
from app.services.mcp.tool_source import (
    _load_live_call_auth,
    _mcp_session_grant_candidates,
    mcp_session_grant_token,
)
from app.services.runtime.attempts import claim_run
from app.core.enums.run import RunTriggerSource
from app.services.sessions.service import create_space_topic_session
from app.services.spaces.router import prepare_ambient_space_routing_context
from app.services.spaces.timeline import launch_space_task_run, resolve_space_execution_target
from app.services.sessions.delegation import _make_dispatch_workspace_task_tool
from app.services.tools.bindings import ToolContext, bind_tool_context
from tests.spaces._helpers import publish_to_tenant
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="bob_delegator", role=UserRole.ADMIN, nickname="Bob"),
    TestUserSpec(id=2, username="alice_caller", role=UserRole.USER, nickname="Alice"),
    TestUserSpec(id=3, username="carol_member", role=UserRole.USER, nickname="Carol"),
)

_BOB_ID = 1
_ALICE_ID = 2
_CAROL_ID = 3


def _run_ctx() -> RunContext[None]:
    return RunContext(deps=None, model=TestModel(), usage=RunUsage())


def _make_conn(
    *,
    conn_id: int,
    owner_id: int,
    name: str,
    auth_type: McpAuthType = McpAuthType.BEARER,
    secret: str | None = None,
    user_binding_mode: McpUserBindingMode = McpUserBindingMode.NONE,
    propagate_user_identity: bool = False,
    share_credentials: bool = False,
    approval_mode: ToolApprovalMode = ToolApprovalMode.AUTO_APPROVE,
) -> McpConnection:
    return McpConnection(
        id=conn_id,
        owner_id=owner_id,
        name=name,
        version=1,
        config={
            "transport": McpTransport.STREAMABLE_HTTP.value,
            "url": f"https://mcp.example.invalid/{conn_id}",
            "auth_type": auth_type.value,
            "headers": {},
            "user_binding_mode": user_binding_mode.value,
            "propagate_user_identity": propagate_user_identity,
        },
        encrypted_credentials=encrypt_credentials(secret, {}) if secret is not None else None,
        enabled=True,
        approval_mode=approval_mode.value,
        share_credentials=share_credentials,
        is_deleted=0,
        status=1,
    )


def _make_tool(
    *,
    tool_id: int,
    conn_id: int,
    remote_name: str,
    effect: ToolEffect,
    description: str = "",
) -> McpConnectionTool:
    return McpConnectionTool(
        id=tool_id,
        connection_id=conn_id,
        remote_name=remote_name,
        description=description or remote_name,
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}},
        annotations={"readOnlyHint": effect == ToolEffect.READ},
        effect=effect.value,
        enabled=True,
        is_deleted=0,
        status=1,
    )


@pytest.mark.anyio
async def test_space_specialist_pairing_code_and_static_dual_actor_direct_and_ambient(
    tmp_path: Path,
) -> None:
    """场景 1：Public/Shared pairing_code Browser MCP + 静态共享服务 MCP 在直 @ 与智能感知下均按双主体生效。"""

    async with v2_test_env(
        tmp_path,
        db_name="space-mcp-dual-actor.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        bob_h = env.auth("bob_delegator")
        alice_h = env.auth("alice_caller")

        # Bob 创建专职智能体「产品经理」
        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=bob_h,
            json={
                "name": "产品经理",
                "system_prompt": "你是产品经理",
                "default_model_id": 1,
            },
        )
        assert agent_resp.status_code == 201, agent_resp.text
        pm_agent_id = int(agent_resp.json()["id"])

        async with env.sessions.begin() as db:
            # 1) Public Browser MCP (pairing_code + propagate_user_identity=True)
            pub_browser_conn = _make_conn(
                conn_id=501,
                owner_id=_BOB_ID,
                name="PublicBrowser",
                secret="master-browser-hmac-501",
                user_binding_mode=McpUserBindingMode.PAIRING_CODE,
                propagate_user_identity=True,
                share_credentials=False,
            )
            # 2) Private Shared Browser MCP (shared to Alice, pairing_code + propagate_user_identity=True)
            shared_browser_conn = _make_conn(
                conn_id=502,
                owner_id=_BOB_ID,
                name="SharedBrowser",
                secret="master-browser-hmac-502",
                user_binding_mode=McpUserBindingMode.PAIRING_CODE,
                propagate_user_identity=True,
                share_credentials=False,
            )
            # 3) Static shared service MCP (owned by Bob, share_credentials=True)
            static_svc_conn = _make_conn(
                conn_id=503,
                owner_id=_BOB_ID,
                name="StaticService",
                secret="bob-static-service-token",
                user_binding_mode=McpUserBindingMode.NONE,
                propagate_user_identity=False,
                share_credentials=True,
            )
            db.add_all([pub_browser_conn, shared_browser_conn, static_svc_conn])
            await db.flush()

            db.add_all(
                [
                    _make_tool(tool_id=601, conn_id=501, remote_name="browser_tab_open", effect=ToolEffect.WRITE, description="打开浏览器标签页"),
                    _make_tool(tool_id=602, conn_id=502, remote_name="browser_click", effect=ToolEffect.WRITE, description="点击页面元素"),
                    _make_tool(tool_id=603, conn_id=503, remote_name="query_metrics", effect=ToolEffect.READ, description="查询业务指标"),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=501,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=502,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=503,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                ]
            )

        await publish_to_tenant(
            env.client,
            bob_h,
            "mcp_connection",
            501,
            grants=[{"grantee_type": "tenant", "grantee_id": "1", "policy_payload": {"selection_mode": McpSelectionMode.ALL.value}}],
        )
        await publish_to_tenant(
            env.client,
            bob_h,
            "mcp_connection",
            502,
            grants=[
                {
                    "grantee_type": "user",
                    "grantee_id": str(_ALICE_ID),
                    "policy_payload": {"selection_mode": McpSelectionMode.ALL.value, "allow_credentials": False},
                }
            ],
        )
        await publish_to_tenant(env.client, bob_h, "agent", pm_agent_id)

        # Bob 创建协作空间并入驻「产品经理」（standard 权限）
        space_resp = await env.client.post(
            "/api/v2/spaces",
            headers=bob_h,
            json={
                "title": "产品协作群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "member_user_ids": [_ALICE_ID, _CAROL_ID],
                "agents": [{"agent_id": pm_agent_id, "access_tier": SpaceAgentAccessTier.CONTROLLED_WRITE.value}],
            },
        )
        assert space_resp.status_code == 201, space_resp.text
        space_id = space_resp.json()["id"]

        # 验证智能感知路由提示词对 Alice 暴露专职智能体的已装备工具
        async with env.sessions() as db:
            m_probe = await env.client.post(
                f"/api/v2/spaces/{space_id}/messages",
                headers={**alice_h, "Idempotency-Key": str(uuid4())},
                json={"content": "探测名册"},
            )
            probe_ctx = await prepare_ambient_space_routing_context(db, space_id, m_probe.json()["message"]["seq"])
            assert probe_ctx is not None
            pm_line = next(line for line in probe_ctx.prompt.splitlines() if f"agent:{pm_agent_id}" in line)
            assert "PublicBrowser/browser_tab_open" in pm_line
            assert "SharedBrowser/browser_click" in pm_line
            assert "StaticService/query_metrics" in pm_line

        # 1A) Alice 直接 @产品经理
        direct_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@产品经理 帮我打开竞品页面并查指标",
                "mention_agent_ids": [pm_agent_id],
            },
        )
        assert direct_resp.status_code == 201, direct_resp.text
        direct_run_id = direct_resp.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            direct_run = await db.get(AgentRun, direct_run_id)
            assert direct_run is not None
            assert direct_run.triggered_by_user_id == _ALICE_ID
            assert direct_run.credential_actor_id == _BOB_ID

            direct_tools = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == direct_run_id))).all())
            direct_names = {t.remote_name for t in direct_tools}
            assert {"browser_tab_open", "browser_click", "query_metrics"} <= direct_names

            # load_run_mcp_tools 在双主体下校验通过
            resolved_list = await load_run_mcp_tools(db, direct_run_id, _BOB_ID, run=direct_run)
            assert {item.row.remote_name for item in resolved_list} == direct_names

            # _load_live_call_auth：Browser MCP 严格透传 Alice（绝非委托人 Bob），静态 MCP 沿用 Bob 凭据
            _live_501, auth_501, missing_501 = await _load_live_call_auth(db, 501, _BOB_ID, run=direct_run)
            assert missing_501 is None
            assert auth_501.request_headers["x-y-point-user-id"] == str(_ALICE_ID)
            assert auth_501.request_headers["x-y-point-username"] == "alice_caller"
            assert auth_501.request_headers["authorization"] == "Bearer master-browser-hmac-501"

            _live_502, auth_502, missing_502 = await _load_live_call_auth(db, 502, _BOB_ID, run=direct_run)
            assert missing_502 is None
            assert auth_502.request_headers["x-y-point-user-id"] == str(_ALICE_ID)
            assert auth_502.request_headers["x-y-point-username"] == "alice_caller"

            _live_503, auth_503, missing_503 = await _load_live_call_auth(db, 503, _BOB_ID, run=direct_run)
            assert missing_503 is None
            assert auth_503.request_headers["authorization"] == "Bearer bob-static-service-token"
            assert "x-y-point-user-id" not in auth_503.request_headers

            # 会话放行候选集对 Alice 的 public/shared per-user 连接均生效
            candidates = await _mcp_session_grant_candidates(db, direct_run, RunRuntimeSettings())
            assert mcp_model_tool_name(501, "browser_tab_open") in candidates
            assert mcp_model_tool_name(502, "browser_click") in candidates
            row_501 = next(t for t in direct_tools if t.connection_id == 501)
            conn_501 = await db.get(McpConnection, 501)
            assert conn_501 is not None
            assert mcp_session_grant_token(direct_run, row_501, conn_501, RunRuntimeSettings()) is not None

        # 1B) Alice 通过智能感知（AMBIENT）触发「产品经理」（access_tier=standard 时写工具照常挂载）
        ambient_msg_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我打开一下产品原型页"},
        )
        assert ambient_msg_resp.status_code == 201, ambient_msg_resp.text
        ambient_msg_id = ambient_msg_resp.json()["message"]["id"]

        async with env.sessions.begin() as db:
            space = await db.get(CollabSpace, space_id)
            trigger_msg = await db.get(CollabMessage, ambient_msg_id)
            assert space is not None and trigger_msg is not None
            exec_t = await resolve_space_execution_target(db, space, pm_agent_id)
            topic = await create_space_topic_session(
                db, space_id=space_id, creator_id=_ALICE_ID, agent_id=pm_agent_id, model_id=exec_t.model.id, title="打开原型页"
            )
            ambient_run = await launch_space_task_run(
                db,
                space,
                target=exec_t,
                actor_id=_ALICE_ID,
                actor_display_name="Alice",
                input_text=trigger_msg.content,
                request_key=f"amb-mcp-{uuid4().hex}",
                topic_session=topic,
                trigger_message_seq=int(trigger_msg.seq),
                trigger_source=RunTriggerSource.AMBIENT.value,
            )
            ambient_run_id = ambient_run.id

        async with env.sessions() as db:
            ambient_run = await db.get(AgentRun, ambient_run_id)
            assert ambient_run is not None
            assert ambient_run.triggered_by_user_id == _ALICE_ID
            assert ambient_run.credential_actor_id == _BOB_ID
            ambient_tools = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == ambient_run_id))).all())
            ambient_by_name = {t.remote_name: t for t in ambient_tools}
            # 统一三档 + V1 不隐藏策略：默认 ambient_access_tier=inherit 跟随专职 controlled_write，读写工具均可见且写工具需审批
            assert {"query_metrics", "browser_tab_open", "browser_click"} == set(ambient_by_name)
            assert (ambient_by_name["browser_click"].approval_policy or {}).get("access_tier") == "controlled_write"
            assert ambient_by_name["browser_click"].requires_approval is True

            _live, auth_amb, _missing = await _load_live_call_auth(db, 501, _BOB_ID, run=ambient_run)
            assert auth_amb.request_headers["x-y-point-user-id"] == str(_ALICE_ID)
            assert auth_amb.request_headers["x-y-point-username"] == "alice_caller"

        # 额外校验：cancel_affected_mcp_runs 对 per-user 连接按 triggered_by_user_id（Alice）精准取消
        async with env.sessions.begin() as db:
            conn_501 = await db.get(McpConnection, 501)
            assert conn_501 is not None
            # 指定 Bob 不会取消 Alice 触发的 per-user 运行
            await cancel_affected_mcp_runs(db, conn_501, user_id=_BOB_ID)
            refreshed = await db.get(AgentRun, direct_run_id)
            assert refreshed is not None and refreshed.state != RunState.CANCELLED
            # 指定 Alice 会取消 Alice 触发的 per-user 运行
            await cancel_affected_mcp_runs(db, conn_501, user_id=_ALICE_ID)
            refreshed_after = await db.get(AgentRun, direct_run_id)
            assert refreshed_after is not None and refreshed_after.state == RunState.CANCELLED


@pytest.mark.anyio
async def test_space_specialist_carol_gracefully_skips_private_unshared_per_user_mcp(
    tmp_path: Path,
) -> None:
    """场景 2：Carol 未获 Bob 私有 per-user MCP 共享时优雅跳过（不报 409），公共 Browser MCP 与静态 MCP 照常工作。"""

    async with v2_test_env(
        tmp_path,
        db_name="space-mcp-carol-skip.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        bob_h = env.auth("bob_delegator")
        carol_h = env.auth("carol_member")

        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=bob_h,
            json={"name": "产品经理", "system_prompt": "你是产品经理", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201
        pm_agent_id = int(agent_resp.json()["id"])

        async with env.sessions.begin() as db:
            pub_browser = _make_conn(
                conn_id=511,
                owner_id=_BOB_ID,
                name="PublicBrowser",
                secret="master-browser-511",
                user_binding_mode=McpUserBindingMode.PAIRING_CODE,
                propagate_user_identity=True,
            )
            priv_browser = _make_conn(
                conn_id=512,
                owner_id=_BOB_ID,
                name="BobPrivateBrowser",
                secret="bob-private-browser-512",
                user_binding_mode=McpUserBindingMode.PAIRING_CODE,
                propagate_user_identity=True,
            )
            static_svc = _make_conn(
                conn_id=513,
                owner_id=_BOB_ID,
                name="StaticService",
                secret="bob-static-513",
                share_credentials=True,
            )
            db.add_all([pub_browser, priv_browser, static_svc])
            await db.flush()
            db.add_all(
                [
                    _make_tool(tool_id=611, conn_id=511, remote_name="browser_tab_open", effect=ToolEffect.WRITE),
                    _make_tool(tool_id=612, conn_id=512, remote_name="private_browser_exec", effect=ToolEffect.WRITE),
                    _make_tool(tool_id=613, conn_id=513, remote_name="query_metrics", effect=ToolEffect.READ),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=511,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=512,
                        selection_mode=McpSelectionMode.SELECTED.value,
                        allowed_tool_names=["private_browser_exec"],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=513,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                ]
            )

        await publish_to_tenant(
            env.client,
            bob_h,
            "mcp_connection",
            511,
            grants=[{"grantee_type": "tenant", "grantee_id": "1", "policy_payload": {"selection_mode": McpSelectionMode.ALL.value}}],
        )
        await publish_to_tenant(env.client, bob_h, "agent", pm_agent_id)

        space_resp = await env.client.post(
            "/api/v2/spaces",
            headers=bob_h,
            json={
                "title": "跨成员权限隔离群",
                "default_model_id": 1,
                "member_user_ids": [_ALICE_ID, _CAROL_ID],
                "agents": [{"agent_id": pm_agent_id, "access_tier": SpaceAgentAccessTier.CONTROLLED_WRITE.value}],
            },
        )
        assert space_resp.status_code == 201
        space_id = space_resp.json()["id"]

        # 智能感知路由提示词对 Carol 不暴露 Bob 私有未共享的 per-user 工具
        async with env.sessions() as db:
            carol_probe = await env.client.post(
                f"/api/v2/spaces/{space_id}/messages",
                headers={**carol_h, "Idempotency-Key": str(uuid4())},
                json={"content": "探测 Carol 名册"},
            )
            probe_ctx = await prepare_ambient_space_routing_context(db, space_id, carol_probe.json()["message"]["seq"])
            assert probe_ctx is not None
            pm_line = next(line for line in probe_ctx.prompt.splitlines() if f"agent:{pm_agent_id}" in line)
            assert "PublicBrowser/browser_tab_open" in pm_line
            assert "StaticService/query_metrics" in pm_line
            assert "BobPrivateBrowser/private_browser_exec" not in pm_line

        # Carol 触发 @产品经理：不报 409，跳过 512，保留 511 与 513
        resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@产品经理 帮我打开页面",
                "mention_agent_ids": [pm_agent_id],
            },
        )
        assert resp.status_code == 201, resp.text
        run_id = resp.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            run = await db.get(AgentRun, run_id)
            assert run is not None
            tools = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id))).all())
            names = {t.remote_name for t in tools}
            assert names == {"browser_tab_open", "query_metrics"}

            _live, auth_pub, missing = await _load_live_call_auth(db, 511, _BOB_ID, run=run)
            assert missing is None
            assert auth_pub.request_headers["x-y-point-user-id"] == str(_CAROL_ID)
            assert auth_pub.request_headers["x-y-point-username"] == "carol_member"

            # 群助手健康检查：委托人离职后 public per-user 连接仍健康放行
            assistant_ag = AgentConfig(id=901, owner_id=_BOB_ID, name="测试群助手", is_deleted=0, status=1)
            db.add(assistant_ag)
            await db.flush()
            db.add(
                AgentMcpConnection(
                    agent_id=901,
                    connection_id=511,
                    selection_mode=McpSelectionMode.ALL.value,
                    allowed_tool_names=[],
                    approval_mode=ToolApprovalMode.INHERIT.value,
                    is_deleted=0,
                    status=1,
                )
            )
            await db.flush()
            health_msg = await inspect_space_assistant_mcp_health(db, 901, _BOB_ID, delegator_active=False)
            assert health_msg is None


@pytest.mark.anyio
async def test_space_specialist_user_secret_strict_isolation(
    tmp_path: Path,
) -> None:
    """场景 3：协作空间内 user_secret 模式严格隔离——Alice 拿到自己的 secret-alice，Carol 未绑定报 missing_user_secret=True。"""

    async with v2_test_env(
        tmp_path,
        db_name="space-mcp-user-secret.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        bob_h = env.auth("bob_delegator")
        alice_h = env.auth("alice_caller")
        carol_h = env.auth("carol_member")

        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=bob_h,
            json={"name": "代码助手", "system_prompt": "你是代码助手", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201
        agent_id = int(agent_resp.json()["id"])

        async with env.sessions.begin() as db:
            gitlab_conn = _make_conn(
                conn_id=521,
                owner_id=_BOB_ID,
                name="GitLabPersonal",
                secret=None,
                user_binding_mode=McpUserBindingMode.USER_SECRET,
                propagate_user_identity=False,
            )
            db.add(gitlab_conn)
            await db.flush()
            db.add_all(
                [
                    _make_tool(tool_id=621, conn_id=521, remote_name="list_mrs", effect=ToolEffect.READ),
                    # Bob 与 Alice 各自绑定个人密钥；Carol 未绑定
                    McpUserCredential(
                        tenant_id=1,
                        connection_id=521,
                        user_id=_BOB_ID,
                        encrypted_user_credentials=encrypt_credentials("secret-bob", {}),
                        is_deleted=0,
                        status=1,
                    ),
                    McpUserCredential(
                        tenant_id=1,
                        connection_id=521,
                        user_id=_ALICE_ID,
                        encrypted_user_credentials=encrypt_credentials("secret-alice", {}),
                        is_deleted=0,
                        status=1,
                    ),
                    AgentMcpConnection(
                        agent_id=agent_id,
                        connection_id=521,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                ]
            )

        await publish_to_tenant(
            env.client,
            bob_h,
            "mcp_connection",
            521,
            grants=[{"grantee_type": "tenant", "grantee_id": "1", "policy_payload": {"selection_mode": McpSelectionMode.ALL.value}}],
        )
        await publish_to_tenant(env.client, bob_h, "agent", agent_id)

        space_resp = await env.client.post(
            "/api/v2/spaces",
            headers=bob_h,
            json={
                "title": "研发协作群",
                "default_model_id": 1,
                "member_user_ids": [_ALICE_ID, _CAROL_ID],
                "agents": [{"agent_id": agent_id}],
            },
        )
        assert space_resp.status_code == 201
        space_id = space_resp.json()["id"]

        # Alice 触发
        alice_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@代码助手 查一下我的 MR",
                "mention_agent_ids": [agent_id],
            },
        )
        assert alice_resp.status_code == 201, alice_resp.text
        alice_run_id = alice_resp.json()["runs"][0]["run_id"]

        # Carol 触发
        carol_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@代码助手 查一下我的 MR",
                "mention_agent_ids": [agent_id],
            },
        )
        assert carol_resp.status_code == 201, carol_resp.text
        carol_run_id = carol_resp.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            alice_run = await db.get(AgentRun, alice_run_id)
            carol_run = await db.get(AgentRun, carol_run_id)
            assert alice_run is not None and carol_run is not None

            _live_a, auth_a, missing_a = await _load_live_call_auth(db, 521, _BOB_ID, run=alice_run)
            assert missing_a is None
            assert auth_a.request_headers["authorization"] == "Bearer secret-alice"

            _live_c, auth_c, missing_c = await _load_live_call_auth(db, 521, _BOB_ID, run=carol_run)
            assert missing_c == "user_secret"
            assert "secret-bob" not in json.dumps(auth_c.request_headers)
            assert "authorization" not in auth_c.request_headers


@pytest.mark.anyio
async def test_dispatch_space_task_via_assistant_preserves_caller_identity(
    tmp_path: Path,
) -> None:
    """场景 4：Alice -> 群助手 -> dispatch_space_task 派发产品经理，触发人保持为 Alice 且 Browser MCP 透传 Alice。"""

    async with v2_test_env(
        tmp_path,
        db_name="space-mcp-dispatch-task.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        bob_h = env.auth("bob_delegator")
        alice_h = env.auth("alice_caller")

        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=bob_h,
            json={"name": "产品经理", "system_prompt": "你是产品经理", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201
        pm_agent_id = int(agent_resp.json()["id"])

        async with env.sessions.begin() as db:
            browser_conn = _make_conn(
                conn_id=531,
                owner_id=_BOB_ID,
                name="PublicBrowser",
                secret="master-browser-531",
                user_binding_mode=McpUserBindingMode.PAIRING_CODE,
                propagate_user_identity=True,
            )
            db.add(browser_conn)
            await db.flush()
            db.add_all(
                [
                    _make_tool(tool_id=631, conn_id=531, remote_name="browser_tab_open", effect=ToolEffect.WRITE),
                    AgentMcpConnection(
                        agent_id=pm_agent_id,
                        connection_id=531,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    ),
                ]
            )

        await publish_to_tenant(
            env.client,
            bob_h,
            "mcp_connection",
            531,
            grants=[{"grantee_type": "tenant", "grantee_id": "1", "policy_payload": {"selection_mode": McpSelectionMode.ALL.value}}],
        )
        await publish_to_tenant(env.client, bob_h, "agent", pm_agent_id)

        space_resp = await env.client.post(
            "/api/v2/spaces",
            headers=bob_h,
            json={
                "title": "群助手派发测试群",
                "default_model_id": 1,
                "member_user_ids": [_ALICE_ID],
                "agents": [{"agent_id": pm_agent_id, "access_tier": SpaceAgentAccessTier.CONTROLLED_WRITE.value}],
            },
        )
        assert space_resp.status_code == 201
        space_id = space_resp.json()["id"]

        # Alice @群助手
        asst_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@群助手 请派发产品经理帮我打开竞品页面",
                "mention_space_assistant": True,
            },
        )
        assert asst_resp.status_code == 201, asst_resp.text
        assistant_run_id = asst_resp.json()["runs"][0]["run_id"]

        # 群助手调用 dispatch_workspace_task 派发给产品经理
        async with env.sessions.begin() as db:
            claimed_asst = await claim_run(db, assistant_run_id)
        ctx = ToolContext(
            env.sessions,
            assistant_run_id,
            _ALICE_ID,
            claimed_asst.lease_token or "",
            settings=AppSettings(),
        )
        dispatch_tool = _make_dispatch_workspace_task_tool(ctx)
        with bind_tool_context(ctx):
            raw_out = await dispatch_tool.function(
                _run_ctx(),
                prompt="帮我打开竞品页面并记录要点",
                agent_id=pm_agent_id,
                session_id=None,
                topic_title="竞品页面调研",
            )
        dispatched = json.loads(raw_out)
        spawned_run_id = dispatched["run_id"]

        async with env.sessions() as db:
            spawned_run = await db.get(AgentRun, spawned_run_id)
            assert spawned_run is not None
            assert spawned_run.triggered_by_user_id == _ALICE_ID
            assert spawned_run.credential_actor_id == _BOB_ID

            spawned_tools = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == spawned_run_id))).all())
            assert {t.remote_name for t in spawned_tools} == {"browser_tab_open"}

            _live, auth, missing = await _load_live_call_auth(db, 531, _BOB_ID, run=spawned_run)
            assert missing is None
            assert auth.request_headers["x-y-point-user-id"] == str(_ALICE_ID)
            assert auth.request_headers["x-y-point-username"] == "alice_caller"
