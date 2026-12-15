# -*- coding: utf-8 -*-
"""统一三档权限（L1~L5 单调收紧）、V1 工具不隐藏只读拦截与运行中收紧校验单测。"""

from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpSelectionMode, McpTransport
from app.core.enums.space import SpaceAgentAccessTier, SpaceAmbientAccessTier, resolve_space_access_tier
from app.core.enums.tool import (
    ToolApprovalMode,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    narrow_access_tier,
)
from app.core.settings import AppSettings, McpSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.run import AgentRun
from app.services.mcp.bindings import _catalog_schema_hash, load_run_mcp_tool, snapshot_run_mcp_tools
from app.services.mcp.policy import McpApprovalConstraint, cancel_affected_mcp_runs, mcp_approval_policy, mcp_tool_callability
from app.services.mcp.tool_source import McpToolSource
from app.services.tools.registry import ToolSourceContext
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
    assert p_ro["write_blocked"] is True
    assert p_ro["requires_approval"] is False
    assert p_ro["source"] == "connection"

    # 只读工具在 read_only 档位下可直通调用
    p_ro_read = mcp_approval_policy(
        conn_ro,
        effect=ToolEffect.READ.value,
        actor_id=1,
        scope_access_tier=ToolApprovalMode.READ_ONLY.value,
    )
    assert p_ro_read["write_blocked"] is False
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
    assert p_cw["write_blocked"] is False
    assert p_cw["requires_approval"] is True
    assert p_cw["source"] == "space"

    # 安全底线：跨用户借用静态凭据在 auto_approve 下收紧为需审批，但 read_only 下保持 write_blocked 且不弹审批
    p_untrusted_auto = mcp_approval_policy(
        conn_auto,
        effect=ToolEffect.WRITE.value,
        actor_id=2,
        scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value,
    )
    assert p_untrusted_auto["write_blocked"] is False
    assert p_untrusted_auto["requires_approval"] is True
    assert McpApprovalConstraint.UNTRUSTED_TOOL in p_untrusted_auto["constraints"]

    p_untrusted_ro = mcp_approval_policy(
        conn_ro,
        effect=ToolEffect.WRITE.value,
        actor_id=2,
        require_all=True,
        settings=McpSettings(force_approval=True),
    )
    assert p_untrusted_ro["write_blocked"] is True
    assert p_untrusted_ro["requires_approval"] is False

    # mcp_tool_callability 在 write_blocked 下返回 BLOCKED / ACCESS_DENIED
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

            # 1) read_only 快照：读写工具全部保留（V1），写工具 write_blocked=True 且 requires_approval=False
            ro_rows = await snapshot_run_mcp_tools(
                db,
                run_ro.id,
                agent.id,
                1,
                access_tier=ToolApprovalMode.READ_ONLY.value,
            )
            ro_by_name = {r.remote_name: r for r in ro_rows}
            assert set(ro_by_name) == {"list_items", "update_item"}
            assert (ro_by_name["list_items"].approval_policy or {}).get("write_blocked") is False
            assert (ro_by_name["update_item"].approval_policy or {}).get("write_blocked") is True
            assert ro_by_name["update_item"].requires_approval is False

            # 2) controlled_write 快照：写工具 requires_approval=True, write_blocked=False
            cw_rows = await snapshot_run_mcp_tools(
                db,
                run_cw.id,
                agent.id,
                1,
                access_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
            )
            cw_by_name = {r.remote_name: r for r in cw_rows}
            assert cw_by_name["update_item"].requires_approval is True
            assert (cw_by_name["update_item"].approval_policy or {}).get("write_blocked") is False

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
            inner = getattr(toolset, "wrapped", toolset)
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
async def test_builtin_space_write_tools_follow_unified_three_tiers(tmp_path: Path) -> None:
    """验证协作空间内置写工具（自动化/看板改单取消/转交）统一遵循三档权限与 V1 只读不隐藏拦截。"""
    from app.core.enums.run import RunTriggerSource
    from app.models.provider import ModelCatalog
    from app.models.space import CollabSpace
    from app.services.automations.tool_source import AutomationToolSource
    from app.services.tools.assembly import make_worker_tool_resolver
    from app.services.tools.registry import READ_ONLY_DESCRIPTION_SUFFIX

    async with v2_test_env(
        tmp_path,
        db_name="unified-builtin-tiers.db",
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("admin")
        space_resp = await env.client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "内置写工具统一权限群",
                "default_model_id": 1,
                "default_access_tier": "controlled_write",
                "ambient_access_tier": "inherit",
            },
        )
        assert space_resp.status_code == 201, space_resp.text
        space_id = space_resp.json()["id"]

        async with env.sessions.begin() as db:
            run = AgentRun(
                id="run-space-asst-builtin",
                owner_id=1,
                agent_id=None,
                space_id=space_id,
                triggered_by_user_id=1,
                model_id=1,
                thread_id="thread-space-asst-builtin",
                lease_token="lease-space-asst-builtin",
                lease_expires_at=shanghai_now(naive=True) + timedelta(minutes=5),
                trigger_source=RunTriggerSource.AMBIENT.value,
                state="running",
                is_deleted=0,
                status=1,
            )
            db.add(run)
            await db.flush()

        resolver = make_worker_tool_resolver(
            env.sessions,
            sources=(AutomationToolSource(),),
            settings=AppSettings(),
        )

        # 1) 默认 controlled_write + AMBIENT inherit：5 个自动化工具全可见，4 个写工具需审批
        async with env.sessions() as db:
            run_obj = await db.get(AgentRun, "run-space-asst-builtin")
            assert run_obj is not None
            resolved_cw = await resolver(db, run_obj)
            assert set(resolved_cw.tool_specs) == {
                "list_automations",
                "create_automation",
                "update_automation",
                "toggle_automation",
                "delete_automation",
            }
            assert resolved_cw.interrupt_on.get("create_automation") is True
            assert resolved_cw.tool_specs["create_automation"].write_blocked is False

        # 2) auto_approve：4 个写工具免审批直通（interrupt_on 为空）
        async with env.sessions.begin() as db:
            sp = await db.get(CollabSpace, space_id)
            assert sp is not None
            sp.default_access_tier = "auto_approve"
        async with env.sessions() as db:
            run_obj = await db.get(AgentRun, "run-space-asst-builtin")
            assert run_obj is not None
            resolved_auto = await resolver(db, run_obj)
            assert resolved_auto.interrupt_on == {}
            assert resolved_auto.tool_specs["create_automation"].policy_verified is True
            assert resolved_auto.tool_specs["create_automation"].write_blocked is False

        # 3) ambient_access_tier=read_only：5 个工具全可见（V1），描述带只读提示，不弹审批，调用直接返回拒绝 JSON
        async with env.sessions.begin() as db:
            sp = await db.get(CollabSpace, space_id)
            assert sp is not None
            sp.ambient_access_tier = "read_only"
        async with env.sessions() as db:
            run_obj = await db.get(AgentRun, "run-space-asst-builtin")
            model = await db.get(ModelCatalog, 1)
            assert run_obj is not None and model is not None
            resolved_ro = await resolver(db, run_obj)
            assert resolved_ro.interrupt_on == {}
            assert resolved_ro.tool_specs["create_automation"].write_blocked is True
            tools_by_name = {t.name: t for t in resolved_ro.tools}
            assert READ_ONLY_DESCRIPTION_SUFFIX in (tools_by_name["create_automation"].description or "")
            assert READ_ONLY_DESCRIPTION_SUFFIX not in (tools_by_name["list_automations"].description or "")
            refusal_raw = await tools_by_name["create_automation"].function(
                None,
                name="日报",
                prompt="汇总日报",
                trigger_type="interval",
                trigger_config={"every_minutes": 30},
            )
            refusal = json.loads(refusal_raw)
            assert refusal["blocked"] is True
            assert refusal["reason"] == "read_only_permission"


@pytest.mark.anyio
async def test_p0_midrun_space_tightening_subagent_inheritance_and_automation_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P0+P1 闭环单测：运行中收紧空间权限取消在途运行+拦截 MCP、临时/委派子代理继承 AMBIENT、自动任务 AUTO_APPROVE 门禁与 specs/extra_toolsets 缓存复用。"""
    import asyncio
    from pydantic_ai.messages import ToolCallPart
    from app.core.enums.run import RunTriggerSource
    from app.core.enums.tool import ToolKind
    from app.models.space import CollabSpace
    from app.services.mcp.bindings import load_run_mcp_tools
    from app.services.mcp.tool_source import mcp_session_grant_token
    from app.services.tools.call_runner import run_governed_tool_call
    from app.services.tools.registry import ToolSpec, resolve_run_access_tier
    from app.core.enums.tool import RecoveryPolicy

    async with v2_test_env(
        tmp_path,
        db_name="p0-p1-permission-hardening.db",
        users=(
            TestUserSpec(id=1, username="owner_u", nickname="群主"),
            TestUserSpec(id=2, username="member_u", nickname="普通成员"),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        owner_h = env.auth("owner_u")
        member_h = env.auth("member_u")

        # 创建一个可入群的专职 Agent
        spec_resp = await env.client.post(
            "/api/v2/agents",
            headers=owner_h,
            json={"name": "P0测试专职", "default_model_id": 1},
        )
        assert spec_resp.status_code == 201, spec_resp.text
        spec_id = spec_resp.json()["id"]

        # 建群：默认 controlled_write，拉普通成员与专职 Agent（access_tier=inherit）
        sp_resp = await env.client.post(
            "/api/v2/spaces",
            headers=owner_h,
            json={
                "title": "P0权限加固测试群",
                "default_model_id": 1,
                "default_access_tier": "controlled_write",
                "ambient_access_tier": "read_only",
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id, "access_tier": "inherit"}],
            },
        )
        assert sp_resp.status_code == 201, sp_resp.text
        space_data = sp_resp.json()
        space_id = space_data["id"]
        space_ver = space_data["version"]

        # P0-3a：controlled_write 群下，群主和普通成员都不能创建 approval_policy=auto_approve 自动任务
        for headers in (owner_h, member_h):
            bad_auto = await env.client.post(
                f"/api/v2/spaces/{space_id}/automations",
                headers=headers,
                json={
                    "name": "越权自动审批任务",
                    "prompt": "定时执行",
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 30},
                    "approval_policy": "auto_approve",
                },
            )
            assert bad_auto.status_code == 403, bad_auto.text

        # 将群升级为 auto_approve：群主可创建 auto_approve 自动任务，普通成员仍被 403 拒绝
        up_auto = await env.client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**owner_h, "If-Match": str(space_ver)},
            json={"default_access_tier": "auto_approve"},
        )
        assert up_auto.status_code == 200, up_auto.text
        space_ver = up_auto.json()["version"]

        member_auto = await env.client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=member_h,
            json={
                "name": "成员越权自动任务",
                "prompt": "定时执行",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
                "approval_policy": "auto_approve",
            },
        )
        assert member_auto.status_code == 403, member_auto.text

        owner_auto = await env.client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=owner_h,
            json={
                "name": "群主合法自动任务",
                "prompt": "定时执行",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
                "approval_policy": "auto_approve",
            },
        )
        assert owner_auto.status_code == 201, owner_auto.text

        # P0-2：验证 AMBIENT 父运行派生的临时子代理（agent_id=None）与委派专职子代理（trigger_source=delegation）
        # 均继承父运行的 AMBIENT（ambient_access_tier=read_only），绝不逃逸为 auto_approve
        async with env.sessions.begin() as db:
            parent_ambient = AgentRun(
                id="run-parent-amb",
                owner_id=1,
                agent_id=spec_id,
                space_id=space_id,
                triggered_by_user_id=1,
                model_id=1,
                thread_id="th-parent-amb",
                trigger_source=RunTriggerSource.AMBIENT.value,
                state="running",
                is_deleted=0,
                status=1,
            )
            adhoc_child = AgentRun(
                id="run-adhoc-child",
                owner_id=1,
                agent_id=None,
                parent_run_id="run-parent-amb",
                space_id=space_id,
                triggered_by_user_id=1,
                model_id=1,
                thread_id="th-adhoc-child",
                trigger_source=RunTriggerSource.DELEGATION.value,
                state="running",
                is_deleted=0,
                status=1,
            )
            deleg_child = AgentRun(
                id="run-deleg-child",
                owner_id=1,
                agent_id=spec_id,
                parent_run_id="run-parent-amb",
                space_id=space_id,
                triggered_by_user_id=1,
                model_id=1,
                thread_id="th-deleg-child",
                trigger_source=RunTriggerSource.DELEGATION.value,
                state="running",
                is_deleted=0,
                status=1,
            )
            # 同时准备一个显式触发的活跃运行，用于验证运行中收紧群权限时自动取消 + 实时拦截
            explicit_active = AgentRun(
                id="run-explicit-active",
                owner_id=1,
                agent_id=spec_id,
                space_id=space_id,
                triggered_by_user_id=1,
                model_id=1,
                thread_id="th-explicit-active",
                lease_token="lease-exp",
                lease_expires_at=shanghai_now(naive=True) + timedelta(minutes=5),
                state="running",
                is_deleted=0,
                status=1,
            )
            conn = McpConnection(
                owner_id=1,
                name="space_mcp_p0",
                version=1,
                config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
                enabled=True,
                share_credentials=True,
                approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                is_deleted=0,
                status=1,
            )
            db.add_all([parent_ambient, adhoc_child, deleg_child, explicit_active, conn])
            await db.flush()
            wtool = McpConnectionTool(
                connection_id=conn.id,
                remote_name="mutate_state",
                description="修改远端状态",
                input_schema={"type": "object", "properties": {}},
                effect=ToolEffect.WRITE.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            wtool.input_schema_hash = _catalog_schema_hash(wtool)
            db.add(wtool)
            db.add(
                AgentMcpConnection(
                    agent_id=spec_id,
                    connection_id=conn.id,
                    selection_mode=McpSelectionMode.ALL.value,
                    allowed_tool_names=[],
                    approval_mode=ToolApprovalMode.INHERIT.value,
                    is_deleted=0,
                    status=1,
                )
            )
            await db.flush()
            conn_id = conn.id
            await snapshot_run_mcp_tools(
                db,
                explicit_active.id,
                spec_id,
                1,
                access_tier=ToolApprovalMode.AUTO_APPROVE.value,
            )

        async with env.sessions() as db:
            adhoc_obj = await db.get(AgentRun, "run-adhoc-child")
            deleg_obj = await db.get(AgentRun, "run-deleg-child")
            exp_obj = await db.get(AgentRun, "run-explicit-active")
            assert adhoc_obj is not None and deleg_obj is not None and exp_obj is not None
            assert await resolve_run_access_tier(db, adhoc_obj) == "read_only"
            assert await resolve_run_access_tier(db, deleg_obj) == "read_only"
            assert await resolve_run_access_tier(db, exp_obj) == "auto_approve"

            # P1：验证 McpToolSource.specs() 与 extra_toolsets() 复用 context.cache 只查一次 load_run_mcp_tools
            import app.services.mcp.tool_source as mcp_ts_mod

            load_calls = 0
            orig_load = load_run_mcp_tools

            async def _counted_load(*args: Any, **kwargs: Any):
                nonlocal load_calls
                load_calls += 1
                return await orig_load(*args, **kwargs)

            monkeypatch.setattr(mcp_ts_mod, "load_run_mcp_tools", _counted_load)
            shared_ctx = ToolSourceContext(sessions=env.sessions, settings=AppSettings())
            src = McpToolSource()
            specs = await src.specs(db, exp_obj, context=shared_ctx)
            toolsets = await src.extra_toolsets(db, exp_obj, context=shared_ctx)
            assert len(specs) == 1 and len(toolsets) == 1
            assert load_calls == 1

        # P0-1：运行中把群 default_access_tier 从 auto_approve 收紧为 read_only
        down_ro = await env.client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**owner_h, "If-Match": str(space_ver)},
            json={"default_access_tier": "read_only"},
        )
        assert down_ro.status_code == 200, down_ro.text

        async with env.sessions() as db:
            exp_after = await db.get(AgentRun, "run-explicit-active")
            live_conn = await db.get(McpConnection, conn_id)
            assert exp_after is not None and live_conn is not None
            # 1) 在途活跃运行被自动取消
            assert exp_after.state in ("cancelled", "cancel_requested")
            # 2) _validate_run_mcp_tool 实时感知空间收紧，立即抛 409
            live_tier = await resolve_run_access_tier(db, exp_after)
            assert live_tier == "read_only"
            with pytest.raises(CustomException) as exc_info:
                await load_run_mcp_tool(
                    db,
                    exp_after.id,
                    1,
                    conn_id,
                    "mutate_state",
                    run=exp_after,
                    live_scope_tier=live_tier,
                )
            assert exc_info.value.status_code == 409
            # 3) mcp_session_grant_token 传入实时 live_scope_tier 后返回 None（会话放行立即失效）
            from sqlalchemy import select
            from app.models.mcp import RunMcpTool

            rmt = await db.scalar(select(RunMcpTool).where(RunMcpTool.run_id == exp_after.id))
            assert rmt is not None
            assert mcp_session_grant_token(exp_after, rmt, live_conn, live_scope_tier=live_tier) is None

        # 4) call_runner 统一只读门控：内置写工具在运行中空间收紧为 read_only 时直接返回拒绝 JSON 且不调 handler
        handler_called = False

        async def _write_handler(_args: dict[str, Any]) -> str:
            nonlocal handler_called
            handler_called = True
            return "executed"

        builtin_write_spec = ToolSpec(
            name="create_automation",
            factory=None,
            enabled=lambda _r: True,
            requires_approval=False,
            policy_verified=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
            display_name="创建自动化",
        )
        out_raw = await run_governed_tool_call(
            sessions=env.sessions,
            run_id="run-explicit-active",
            owner_id=1,
            lease_token="lease-exp",
            settings=AppSettings(),
            call=ToolCallPart(tool_name="create_automation", args={}, tool_call_id="tc-ro-1"),
            args={},
            handler=_write_handler,
            spec=builtin_write_spec,
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        assert handler_called is False
        out_data = json.loads(out_raw)
        assert out_data["blocked"] is True and out_data["reason"] == "read_only_permission"
        del CollabSpace, ToolKind


@pytest.mark.anyio
async def test_p2_space_agent_approval_policy_inherit_follows_space_default(tmp_path: Path) -> None:
    """P2-1 单测：单员 approval_policy 支持 inherit，修改群 default_approval_policy 时自动联动生效，显式覆写不受影响。"""
    from app.models.space import CollabSpace, CollabSpaceAgent, CollabSpaceMember
    from app.services.spaces.timeline import compute_space_run_access

    async with v2_test_env(
        tmp_path,
        db_name="p2-approval-policy-inherit.db",
        users=(
            TestUserSpec(id=1, username="owner_p2", nickname="群主"),
            TestUserSpec(id=2, username="member_p2", nickname="成员"),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        owner_h = env.auth("owner_p2")

        # 建群禁止 default_approval_policy="inherit"
        bad_create = await env.client.post(
            "/api/v2/spaces",
            headers=owner_h,
            json={"title": "非法默认审批", "default_approval_policy": "inherit"},
        )
        assert bad_create.status_code == 422

        a1 = (await env.client.post("/api/v2/agents", headers=owner_h, json={"name": "继承专职", "default_model_id": 1})).json()["id"]
        a2 = (await env.client.post("/api/v2/agents", headers=owner_h, json={"name": "覆写专职", "default_model_id": 1})).json()["id"]

        sp = (
            await env.client.post(
                "/api/v2/spaces",
                headers=owner_h,
                json={
                    "title": "审批策略继承群",
                    "default_model_id": 1,
                    "default_approval_policy": "trigger_user",
                    "member_user_ids": [2],
                    "agents": [
                        {"agent_id": a1},
                        {"agent_id": a2, "approval_policy": "agent_owner"},
                    ],
                },
            )
        ).json()
        space_id, version = sp["id"], sp["version"]

        # 初始：a1 默认 inherit -> effective trigger_user；a2 显式 agent_owner
        agents_before = (await env.client.get(f"/api/v2/spaces/{space_id}/agents", headers=owner_h)).json()
        by_id = {item["agent_id"]: item for item in agents_before}
        assert by_id[None]["approval_policy"] == "inherit"
        assert by_id[None]["effective_approval_policy"] == "trigger_user"
        assert by_id[a1]["approval_policy"] == "inherit"
        assert by_id[a1]["effective_approval_policy"] == "trigger_user"
        assert by_id[a2]["approval_policy"] == "agent_owner"
        assert by_id[a2]["effective_approval_policy"] == "agent_owner"

        # 群更新禁止 default_approval_policy="inherit"
        bad_upd = await env.client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**owner_h, "If-Match": str(version)},
            json={"default_approval_policy": "inherit"},
        )
        assert bad_upd.status_code == 422

        # 群默认审批策略改为 space_admin 后：群助手与 a1 自动联动为 space_admin，a2 保持 agent_owner
        ok_upd = await env.client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**owner_h, "If-Match": str(version)},
            json={"default_approval_policy": "space_admin"},
        )
        assert ok_upd.status_code == 200, ok_upd.text

        agents_after = (await env.client.get(f"/api/v2/spaces/{space_id}/agents", headers=owner_h)).json()
        by_id_after = {item["agent_id"]: item for item in agents_after}
        assert by_id_after[None]["approval_policy"] == "inherit"
        assert by_id_after[None]["effective_approval_policy"] == "space_admin"
        assert by_id_after[a1]["approval_policy"] == "inherit"
        assert by_id_after[a1]["effective_approval_policy"] == "space_admin"
        assert by_id_after[a2]["approval_policy"] == "agent_owner"
        assert by_id_after[a2]["effective_approval_policy"] == "agent_owner"

        # 验证 compute_space_run_access 运行期审批判定：普通成员触发 a1 任务时，因联动变为 space_admin，普通成员不可自批，群主可批
        async with env.sessions() as db:
            from sqlalchemy import select

            space_obj = await db.get(CollabSpace, space_id)
            sa_a1 = await db.scalar(
                select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == a1)
            )
            owner_m = await db.scalar(
                select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 1)
            )
            member_m = await db.scalar(
                select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 2)
            )
            assert space_obj is not None and sa_a1 is not None and owner_m is not None and member_m is not None
            fake_run = SimpleNamespace(owner_id=2, triggered_by_user_id=2, automation_id=None)
            assert compute_space_run_access(space_obj, member_m, fake_run, sa_a1).can_approve is False
            assert compute_space_run_access(space_obj, owner_m, fake_run, sa_a1).can_approve is True


@pytest.mark.anyio
async def test_session_grant_token_respects_grant_access_tier_monotonic_narrowing(tmp_path: Path) -> None:
    """非所有者持有 per-user 连接的 read_only 授权时，会话放行候选必须被阻断（既检查快照也检查实时授权收紧）。"""
    from app.core.enums.common import UserRole
    from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
    from app.core.enums.mcp import McpUserBindingMode
    from app.core.settings import RunRuntimeSettings
    from app.models.governance import ResourceGrant
    from app.models.mcp import RunMcpTool
    from app.services.mcp.bindings import mcp_model_tool_name
    from app.services.mcp.tool_source import _mcp_session_grant_candidates, mcp_session_grant_token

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
            conn = McpConnection(
                id=701,
                tenant_id=1,
                owner_id=1,
                name="PerUserAutoConn",
                version=1,
                config={
                    "transport": McpTransport.STREAMABLE_HTTP.value,
                    "url": "https://mcp.example.invalid/701",
                    "auth_type": "none",
                    "headers": {},
                    "user_binding_mode": McpUserBindingMode.UPSTREAM_4A_TOKEN.value,
                    "propagate_user_identity": True,
                },
                enabled=True,
                share_credentials=False,
                approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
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




