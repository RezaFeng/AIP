# -*- coding: utf-8 -*-
"""统一三档权限（L1~L5 单调收紧）、V1 工具不隐藏只读拦截与 MCP 运行期收紧校验单测。"""

from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.core.enums.mcp import McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.space import SpaceAgentAccessTier, SpaceAmbientAccessTier, resolve_space_access_tier
from app.core.enums.tool import (
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    narrow_access_tier,
)
from app.core.settings import AppSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.services.mcp.bindings import _catalog_schema_hash, load_run_mcp_tool, mcp_model_tool_name, snapshot_run_mcp_tools
from app.services.mcp.policy import McpApprovalConstraint, cancel_affected_mcp_runs, mcp_approval_policy, mcp_tool_callability
from app.services.mcp.tool_source import McpToolSource, _mcp_session_grant_candidates, mcp_session_grant_token
from app.services.tools.bindings import ToolSourceContext
from tests.support.v2 import TestUserSpec, v2_test_env


def _conn(
    *,
    owner_id: int = 1,
    approval_mode: str = ToolApprovalMode.CONTROLLED_WRITE.value,
    share_credentials: bool = True,
    version: int = 1,
    config: dict[str, Any] | None = None,
) -> Any:
    return SimpleNamespace(
        id=10,
        owner_id=owner_id,
        name="demo",
        version=version,
        enabled=True,
        is_deleted=0,
        status=1,
        approval_mode=approval_mode,
        share_credentials=share_credentials,
        visibility="private",
        config=config or {"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
        encrypted_credentials=None,
    )


def _tool(*, effect: str = ToolEffect.WRITE.value) -> Any:
    return SimpleNamespace(
        id=1,
        connection_id=10,
        remote_name="create_order" if effect != ToolEffect.READ.value else "list_orders",
        effect=effect,
        enabled=True,
        is_deleted=0,
    )


def test_narrow_and_resolve_space_access_tier() -> None:
    # 纯单调收紧全序：read_only < controlled_write < auto_approve
    assert narrow_access_tier("auto_approve", "controlled_write") == "controlled_write"
    assert narrow_access_tier("auto_approve", "read_only", "controlled_write") == "read_only"
    assert narrow_access_tier("inherit", None) == "controlled_write"
    assert narrow_access_tier("auto_approve", "unknown_legacy") == "read_only"

    # 群默认 + 单员 inherit/显式覆写 + 智能感知档位
    assert (
        resolve_space_access_tier(
            SpaceAgentAccessTier.INHERIT.value,
            space_default_tier=SpaceAgentAccessTier.AUTO_APPROVE.value,
            ambient_tier=SpaceAmbientAccessTier.INHERIT.value,
            is_ambient=False,
        )
        == "auto_approve"
    )
    # 单员显式覆写为 auto_approve，在显式触发下生效 auto_approve；AMBIENT 受 ambient_access_tier=controlled_write 收紧
    assert (
        resolve_space_access_tier(
            SpaceAgentAccessTier.AUTO_APPROVE.value,
            space_default_tier=SpaceAgentAccessTier.CONTROLLED_WRITE.value,
            ambient_tier=SpaceAmbientAccessTier.CONTROLLED_WRITE.value,
            is_ambient=True,
        )
        == "controlled_write"
    )
    # 群默认 read_only + 单员 inherit，AMBIENT 设为 controlled_write 绝不提权
    assert (
        resolve_space_access_tier(
            SpaceAgentAccessTier.INHERIT.value,
            space_default_tier=SpaceAgentAccessTier.READ_ONLY.value,
            ambient_tier=SpaceAmbientAccessTier.CONTROLLED_WRITE.value,
            is_ambient=True,
        )
        == "read_only"
    )


def test_mcp_approval_policy_monotonic_and_security_floor() -> None:
    # L1 连接器 read_only，即使群是 auto_approve 也无法提权
    conn_ro = _conn(approval_mode=ToolApprovalMode.READ_ONLY.value)
    p_ro = mcp_approval_policy(
        conn_ro,
        effect=ToolEffect.WRITE.value,
        actor_id=1,
        binding_approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
        scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value,
    )
    assert p_ro["access_tier"] == "read_only"
    assert "write_blocked" not in p_ro
    assert p_ro["outcome"] == ToolAuthOutcome.DENY.value
    assert p_ro["reason"] == ToolAuthReason.READ_ONLY_PERMISSION.value
    assert p_ro["requires_approval"] is False
    assert p_ro["source"] == "connection"

    # 只读工具在 read_only 档位下可直通调用
    p_ro_read = mcp_approval_policy(
        conn_ro,
        effect=ToolEffect.READ.value,
        actor_id=1,
        scope_access_tier=ToolApprovalMode.READ_ONLY.value,
    )
    assert p_ro_read["outcome"] == ToolAuthOutcome.ALLOW.value
    assert p_ro_read["requires_approval"] is False

    # L1 auto_approve + L2 inherit + 群 controlled_write -> controlled_write（需审批）
    conn_auto = _conn(approval_mode=ToolApprovalMode.AUTO_APPROVE.value)
    p_cw = mcp_approval_policy(
        conn_auto,
        effect=ToolEffect.WRITE.value,
        actor_id=1,
        binding_approval_mode=ToolApprovalMode.INHERIT.value,
        scope_access_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
    )
    assert p_cw["access_tier"] == "controlled_write"
    assert p_cw["outcome"] == ToolAuthOutcome.REQUIRE_APPROVAL.value
    assert p_cw["requires_approval"] is True
    assert p_cw["source"] == "space"

    # 安全底线：跨用户借用静态凭据在 auto_approve 下收紧为需审批，但 read_only 下保持 DENY 且不弹审批
    p_untrusted_auto = mcp_approval_policy(
        conn_auto,
        effect=ToolEffect.WRITE.value,
        actor_id=2,
        scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value,
    )
    assert p_untrusted_auto["outcome"] == ToolAuthOutcome.REQUIRE_APPROVAL.value
    assert p_untrusted_auto["requires_approval"] is True
    assert McpApprovalConstraint.UNTRUSTED_TOOL in p_untrusted_auto["constraints"]

    p_untrusted_ro = mcp_approval_policy(
        conn_ro,
        effect=ToolEffect.WRITE.value,
        actor_id=2,
        require_all=True,
        settings=McpSettings(force_approval=True),
    )
    assert p_untrusted_ro["outcome"] == ToolAuthOutcome.DENY.value
    assert p_untrusted_ro["reason"] == ToolAuthReason.READ_ONLY_PERMISSION.value
    assert p_untrusted_ro["requires_approval"] is False

    # mcp_tool_callability 在 DENY 下返回 BLOCKED / ACCESS_DENIED
    callability = mcp_tool_callability(conn_ro, _tool(effect=ToolEffect.WRITE.value), actor_id=1)
    assert callability["status"] == ToolCallability.BLOCKED
    assert callability["reason"] == ToolBlockReason.ACCESS_DENIED


@pytest.mark.anyio
async def test_v1_readonly_visibility_interception_and_midrun_tightening(tmp_path: Path) -> None:
    """验证 V1 不隐藏写工具、描述附加只读提示、调用直接拦截不请求远端，以及运行中收紧至 read_only 触发校验失败与取消。"""
    async with v2_test_env(
        tmp_path,
        db_name="unified-access-tier-v1.db",
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            agent = await db.get(AgentConfig, 1)
            assert agent is not None
            conn = McpConnection(
                owner_id=1,
                name="elink_demo",
                version=1,
                config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
                enabled=True,
                share_credentials=True,
                approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                is_deleted=0,
                status=1,
            )
            db.add(conn)
            await db.flush()
            read_tool = McpConnectionTool(
                connection_id=conn.id,
                remote_name="list_items",
                description="查询列表",
                input_schema={"type": "object", "properties": {}},
                effect=ToolEffect.READ.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            read_tool.input_schema_hash = _catalog_schema_hash(read_tool)
            write_tool = McpConnectionTool(
                connection_id=conn.id,
                remote_name="update_item",
                description="更新记录",
                input_schema={"type": "object", "properties": {"id": {"type": "string"}}},
                effect=ToolEffect.WRITE.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            write_tool.input_schema_hash = _catalog_schema_hash(write_tool)
            db.add_all([read_tool, write_tool])
            db.add(
                AgentMcpConnection(
                    agent_id=agent.id,
                    connection_id=conn.id,
                    selection_mode=McpSelectionMode.ALL.value,
                    allowed_tool_names=[],
                    approval_mode=ToolApprovalMode.INHERIT.value,
                    is_deleted=0,
                    status=1,
                )
            )
            run_ro = AgentRun(
                id="run-ro-v1",
                owner_id=1,
                agent_id=agent.id,
                model_id=1,
                thread_id="thread-ro-v1",
                lease_token="lease-ro-v1",
                lease_expires_at=shanghai_now(naive=True) + timedelta(minutes=5),
                state="running",
                is_deleted=0,
                status=1,
            )
            run_cw = AgentRun(
                id="run-cw-tighten",
                owner_id=1,
                agent_id=agent.id,
                model_id=1,
                thread_id="thread-cw-tighten",
                state="running",
                is_deleted=0,
                status=1,
            )
            db.add_all([run_ro, run_cw])
            await db.flush()
            conn_id = conn.id

            # 1) read_only 快照：读写工具全部保留（V1），写工具 outcome=deny + reason=read_only_permission 且 requires_approval=False
            ro_rows = await snapshot_run_mcp_tools(
                db,
                run_ro.id,
                agent.id,
                1,
                access_tier=ToolApprovalMode.READ_ONLY.value,
            )
            ro_by_name = {r.remote_name: r for r in ro_rows}
            assert set(ro_by_name) == {"list_items", "update_item"}
            assert (ro_by_name["list_items"].approval_policy or {}).get("outcome") == ToolAuthOutcome.ALLOW.value
            assert (ro_by_name["update_item"].approval_policy or {}).get("outcome") == ToolAuthOutcome.DENY.value
            assert (ro_by_name["update_item"].approval_policy or {}).get("reason") == ToolAuthReason.READ_ONLY_PERMISSION.value
            assert ro_by_name["update_item"].requires_approval is False

            # 2) controlled_write 快照：写工具 requires_approval=True, outcome=require_approval
            cw_rows = await snapshot_run_mcp_tools(
                db,
                run_cw.id,
                agent.id,
                1,
                access_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
            )
            cw_by_name = {r.remote_name: r for r in cw_rows}
            assert cw_by_name["update_item"].requires_approval is True
            assert (cw_by_name["update_item"].approval_policy or {}).get("outcome") == ToolAuthOutcome.REQUIRE_APPROVAL.value

        # 3) 验证 McpToolSource 描述追加只读提示且 process_tool_call 直接拦截写工具而不请求远端
        source = McpToolSource()
        async with env.sessions() as db:
            run_ro_obj = await db.get(AgentRun, "run-ro-v1")
            assert run_ro_obj is not None
            resolved_write = await load_run_mcp_tool(db, run_ro_obj.id, 1, conn_id, "update_item", run=run_ro_obj)
            resolved_read = await load_run_mcp_tool(db, run_ro_obj.id, 1, conn_id, "list_items", run=run_ro_obj)
            live_conn_ro = await db.get(McpConnection, conn_id)
            assert live_conn_ro is not None
            toolset = source._build_connection_toolset(
                run=run_ro_obj,
                connection=live_conn_ro,
                conn_items=[resolved_read, resolved_write],
                context=ToolSourceContext(sessions=env.sessions, settings=AppSettings()),
                supports_vision=False,
                defer_loading=False,
            )
            inner: Any = getattr(toolset, "wrapped", toolset)
            tools_by_name = {t.name: t for t in inner._kept_tools}
            assert "[当前仅只读权限，写操作不可执行]" in (tools_by_name["update_item"].description or "")
            assert "[当前仅只读权限，写操作不可执行]" not in (tools_by_name["list_items"].description or "")

            called_upstream = False

            async def _fake_call_tool(*_args: Any, **_kwargs: Any) -> Any:
                nonlocal called_upstream
                called_upstream = True
                return "should_not_be_called"

            refusal_raw = await inner.process_tool_call(None, _fake_call_tool, "update_item", {"id": "1"})
            assert called_upstream is False
            refusal = json.loads(refusal_raw)
            assert refusal["blocked"] is True
            assert refusal["reason"] == "read_only_permission"

        # 4) 运行中将连接器从 auto_approve 收紧为 read_only：
        #    run_cw 的写工具从 controlled_write 变为 write_blocked -> load_run_mcp_tool 报 409 且 cancel_affected_mcp_runs 取消该运行
        async with env.sessions.begin() as db:
            live_conn = await db.get(McpConnection, conn_id)
            assert live_conn is not None
            live_conn.approval_mode = ToolApprovalMode.READ_ONLY.value
            live_conn.version += 1
            await db.flush()

            run_cw_obj = await db.get(AgentRun, "run-cw-tighten")
            assert run_cw_obj is not None
            with pytest.raises(CustomException) as exc_info:
                await load_run_mcp_tool(db, run_cw_obj.id, 1, conn_id, "update_item", run=run_cw_obj)
            assert exc_info.value.status_code == 409

            await cancel_affected_mcp_runs(db, live_conn, only_newly_requiring_approval=True)
            refreshed_cw = await db.get(AgentRun, "run-cw-tighten")
            refreshed_ro = await db.get(AgentRun, "run-ro-v1")
            assert refreshed_cw is not None and refreshed_cw.state in ("cancelled", "cancel_requested")
            # run_ro 原本就处于 write_blocked，不受收紧取消影响
            assert refreshed_ro is not None and refreshed_ro.state == "running"


@pytest.mark.anyio
async def test_session_grant_token_respects_grant_access_tier_monotonic_narrowing(tmp_path: Path) -> None:
    """非所有者持有 per-user 连接的 read_only 授权时，会话放行候选必须被阻断（既检查快照也检查实时授权收紧）。"""
    async with v2_test_env(
        tmp_path,
        db_name="session-grant-tier-narrow.db",
        users=(
            TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="caller", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            conn_config = {
                "transport": McpTransport.STREAMABLE_HTTP.value,
                "url": "https://mcp.example.invalid/701",
                "auth_type": "none",
                "headers": {},
                "user_binding_mode": McpUserBindingMode.UPSTREAM_4A_TOKEN.value,
                "propagate_user_identity": True,
            }
            conn = McpConnection(
                id=701,
                tenant_id=1,
                owner_id=1,
                name="PerUserAutoConn",
                version=1,
                config=conn_config,
                enabled=True,
                share_credentials=False,
                approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                published_version=1,
                published_snapshot={
                    "name": "PerUserAutoConn",
                    "config": conn_config,
                    "enabled": True,
                    "share_credentials": False,
                    "approval_mode": ToolApprovalMode.AUTO_APPROVE.value,
                },
                is_deleted=0,
                status=1,
            )
            db.add(conn)
            await db.flush()
            tool = McpConnectionTool(
                id=702,
                tenant_id=1,
                connection_id=701,
                remote_name="mutate_ticket",
                description="修改工单",
                input_schema={"type": "object", "properties": {}},
                input_schema_hash="h_mutate",
                effect=ToolEffect.WRITE.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            grant = ResourceGrant(
                tenant_id=1,
                resource_type=ResourceType.MCP_CONNECTION.value,
                resource_id=701,
                grantee_type=GranteeType.USER.value,
                grantee_id="2",
                access_level=GrantAccessLevel.USE.value,
                policy_payload={"selection_mode": "all", "access_tier": ToolApprovalMode.READ_ONLY.value},
                granted_by_user_id=1,
                is_deleted=0,
                status=1,
            )
            run = AgentRun(
                id="run-per-user-grant-ro",
                tenant_id=1,
                owner_id=2,
                triggered_by_user_id=2,
                model_id=1,
                thread_id="thread-per-user-grant-ro",
                state="running",
                is_deleted=0,
                status=1,
            )
            # 1) 快照本身已标记 write_blocked=True（即使 live_grant_tier 未传也必须返回 None）
            row_stored_blocked = RunMcpTool(
                tenant_id=1,
                run_id=run.id,
                connection_id=701,
                connection_tool_id=702,
                remote_name="mutate_ticket",
                display_name="PerUserAutoConn · mutate_ticket",
                description="修改工单",
                input_schema_hash="h_mutate",
                effect=ToolEffect.WRITE.value,
                requires_approval=False,
                approval_policy={
                    "schema_version": 3,
                    "access_tier": ToolApprovalMode.READ_ONLY.value,
                    "grant_access_tier": ToolApprovalMode.READ_ONLY.value,
                    "binding_mode": ToolApprovalMode.INHERIT.value,
                    "scope_access_tier": None,
                    "write_blocked": True,
                    "source": "grant",
                },
                is_deleted=0,
                status=1,
            )
            db.add_all([tool, grant, run, row_stored_blocked])
            await db.flush()

            assert mcp_session_grant_token(run, row_stored_blocked, conn, RunRuntimeSettings()) is None
            assert await _mcp_session_grant_candidates(db, run, RunRuntimeSettings()) == {}

            # 2) 快照期未写阻断（原 grant 为 controlled_write），运行期 grant 被实时收紧为 read_only
            row_stored_blocked.approval_policy = {
                "schema_version": 3,
                "access_tier": ToolApprovalMode.CONTROLLED_WRITE.value,
                "grant_access_tier": ToolApprovalMode.CONTROLLED_WRITE.value,
                "binding_mode": ToolApprovalMode.INHERIT.value,
                "scope_access_tier": None,
                "write_blocked": False,
                "source": "grant",
            }
            await db.flush()

            assert (
                mcp_session_grant_token(
                    run,
                    row_stored_blocked,
                    conn,
                    RunRuntimeSettings(),
                    live_grant_tier=ToolApprovalMode.READ_ONLY.value,
                )
                is None
            )
            assert await _mcp_session_grant_candidates(db, run, RunRuntimeSettings()) == {}

            # 3) 当 grant 放宽为 controlled_write 时，per-user 非所有者可获得受控写会话放行令牌
            grant.policy_payload = {"selection_mode": "all", "access_tier": ToolApprovalMode.CONTROLLED_WRITE.value}
            await db.flush()
            candidates = await _mcp_session_grant_candidates(db, run, RunRuntimeSettings())
            assert mcp_model_tool_name(701, "mutate_ticket") in candidates
