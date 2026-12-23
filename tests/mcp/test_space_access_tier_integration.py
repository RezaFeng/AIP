# -*- coding: utf-8 -*-
"""协作空间内置写工具三档权限、运行中权限收紧、子代理 AMBIENT 继承与审批策略联动集成测试。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from pydantic_ai.messages import ToolCallPart
from pydantic_ai.models.test import TestModel
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
import pytest
from sqlalchemy import select

from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpSelectionMode, McpTransport
from app.core.enums.run import RunTriggerSource
from app.core.enums.tool import RecoveryPolicy, ToolApprovalMode, ToolEffect
from app.core.settings import AppSettings
from app.models.base import shanghai_now
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, RunMcpTool
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.space import CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.services.automations.tool_source import AutomationToolSource
from app.services.mcp.bindings import _catalog_schema_hash, load_run_mcp_tool, load_run_mcp_tools, snapshot_run_mcp_tools
import app.services.mcp.tool_source as mcp_ts_mod
from app.services.mcp.tool_source import McpToolSource, mcp_session_grant_token
from app.services.spaces.timeline import compute_space_run_access
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.tools.invocation import run_governed_tool_call
from app.services.tools.bindings import (
    READ_ONLY_DESCRIPTION_SUFFIX,
    ToolSourceContext,
    resolve_run_access_tier,
)
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_builtin_space_write_tools_follow_unified_three_tiers(tmp_path: Path) -> None:
    """验证协作空间内置写工具（自动化/看板改单取消/转交）统一遵循三档权限与 V1 只读不隐藏拦截。"""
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
            assert resolved_cw.tool_specs["create_automation"].decision.is_denied is False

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
            assert resolved_auto.tool_specs["create_automation"].decision.is_allowed is True
            assert resolved_auto.tool_specs["create_automation"].decision.is_denied is False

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
            assert resolved_ro.tool_specs["create_automation"].decision.is_denied is True
            tools_by_name = {t.name: t for t in resolved_ro.tools}
            assert READ_ONLY_DESCRIPTION_SUFFIX in (tools_by_name["create_automation"].description or "")
            assert READ_ONLY_DESCRIPTION_SUFFIX not in (tools_by_name["list_automations"].description or "")
            refusal_raw = await tools_by_name["create_automation"].function(
                RunContext(deps=None, model=TestModel(), usage=RunUsage()),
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
            rmt = await db.scalar(select(RunMcpTool).where(RunMcpTool.run_id == exp_after.id))
            assert rmt is not None
            assert mcp_session_grant_token(exp_after, rmt, live_conn, live_scope_tier=live_tier) is None

        # 4) call_runner 统一只读门控：内置写工具在运行中空间收紧为 read_only 时直接返回拒绝 JSON 且不调 handler
        handler_called = False

        async def _write_handler(_args: dict[str, Any]) -> str:
            nonlocal handler_called
            handler_called = True
            return "executed"

        from app.core.enums.tool import ToolActionDomain
        from app.services.auth.authorization import ToolDefinition
        from app.services.tools.bindings import build_tool_spec

        builtin_write_spec = build_tool_spec(
            ToolDefinition(
                name="create_automation",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                display_name="创建自动化",
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=False,
            ),
            factory=None,
            enabled=lambda _r: True,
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


@pytest.mark.anyio
async def test_p2_space_agent_approval_policy_inherit_follows_space_default(tmp_path: Path) -> None:
    """P2-1 单测：单员 approval_policy 支持 inherit，修改群 default_approval_policy 时自动联动生效，显式覆写不受影响。"""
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
            space_obj = await db.get(CollabSpace, space_id)
            sa_a1 = await db.scalar(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == a1))
            owner_m = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 1))
            member_m = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 2))
            assert space_obj is not None and sa_a1 is not None and owner_m is not None and member_m is not None
            fake_run = cast(AgentRun, SimpleNamespace(owner_id=2, triggered_by_user_id=2, automation_id=None))
            assert compute_space_run_access(space_obj, member_m, fake_run, sa_a1).can_approve is False
            assert compute_space_run_access(space_obj, owner_m, fake_run, sa_a1).can_approve is True
