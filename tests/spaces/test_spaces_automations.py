# -*- coding: utf-8 -*-
"""协作空间自动任务（P1）测试：共享托管 Agent 强约束、个人收件箱隔离、全状态时间线播报、产物归档、常驻授权与连续失败熔断。"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from pydantic_ai.exceptions import ModelRetry
import pytest
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.model import ModelDefaultSlot
from app.core.enums.run import InterruptKind, RunState
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, AutomationSettings
from app.models.auth import Admin
from app.models.automation import Automation
from app.models.base import shanghai_now
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.provider import ModelDefaultSlotBinding
from app.models.run import AgentRun
from app.services.artifacts.store import stage_generated_artifact
from app.services.auth.approvals import build_action_binding_payload
from app.services.automations.dispatcher import (
    dispatch_due_automations,
    register_automation_plugins,
    register_space_automation_launcher,
)
from app.services.runtime.execution import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import fail_run
from app.services.runtime.lifecycle import attempt_from_run
from app.services.sessions.service import create_space_topic_session
from app.services.sessions.delegation import _make_dispatch_workspace_task_tool
from app.services.spaces.automations import launch_space_automation_run
from app.services.spaces.service import require_runnable_space_specialist
from app.services.spaces.streaming import drain_space_events, queue_space_event
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.tools.bindings import ToolContext
from tests.spaces._helpers import publish_to_tenant
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls
from tests.support.v2 import TestUserSpec, v2_test_env

_AUTO_USERS = (
    TestUserSpec(id=1, username="auto-alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="auto-bob", role=UserRole.USER, nickname="Bob"),
    TestUserSpec(id=3, username="auto-carol", role=UserRole.USER, nickname="Carol"),
    TestUserSpec(id=4, username="auto-dave", role=UserRole.USER, nickname="Dave"),
)


@pytest.mark.slow
@pytest.mark.anyio
async def test_space_automation_lifecycle_broadcasts_artifacts_and_personal_isolation(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="spaces-auto-lifecycle.db",
        users=_AUTO_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("auto-alice")
        bob_h = env.auth("auto-bob")
        carol_h = env.auth("auto-carol")

        ag_shared = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "日报共享助手", "system_prompt": "你是日报助手", "default_model_id": 1},
            )
        ).json()["id"]
        ag_trigger = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "个人凭据助手", "system_prompt": "你是个人助手", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", ag_trigger)

        # 为共享助手绑定一个由 Alice 持有的可写 MCP 工具，用于验证 Standing Grants 授权与撤销
        async with env.sessions.begin() as db:
            conn = McpConnection(
                owner_id=1,
                name="Shared Report Publisher",
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9997/mcp"},
                encrypted_credentials=None,
                share_credentials=True,
                approval_mode="controlled_write",
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            conn_id = conn.id
            db.add(
                McpConnectionTool(
                    connection_id=conn_id,
                    remote_name="publish_report",
                    description="发布日报到群公告系统",
                    input_schema={"type": "object", "properties": {}},
                    effect="write",
                    enabled=True,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(
                AgentMcpConnection(
                    agent_id=ag_shared,
                    connection_id=conn_id,
                    status=1,
                    is_deleted=0,
                )
            )
        await publish_to_tenant(client, alice_h, "agent", ag_shared)

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "自动任务测试群", "automation_manage_policy": "admins_only"},
            )
        ).json()["id"]
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [2, 4], "role": "member"})
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [3], "role": "admin"})
        await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={
                "agent_id": ag_shared,
                "access_tier": "controlled_write",
                "approval_policy": "space_admin",
            },
        )
        await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={"agent_id": ag_trigger},
        )

        # 1) 绑定内置 Leader Agent 创建空间自动任务 -> 409 拒绝
        alice_leader_id = (await client.get("/api/v2/platform/default-agent", headers=alice_h)).json()["id"]
        bad_leader_auto = await client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=alice_h,
            json={
                "name": "非法绑定主控",
                "prompt": "汇总数据",
                "agent_id": alice_leader_id,
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
            },
        )
        assert bad_leader_auto.status_code == 409

        # 普通成员在 admins_only 策略下无权创建空间自动任务 -> 403
        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/automations",
                headers=bob_h,
                json={
                    "name": "普通成员尝试创建",
                    "prompt": "汇总数据",
                    "agent_id": ag_shared,
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 60},
                },
            )
        ).status_code == 403

        # 2) 绑定 shared_delegated Agent 创建空间自动任务 -> 201
        create_resp = await client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=alice_h,
            json={
                "name": "每日负荷早报",
                "prompt": "生成今日负荷早报并归档",
                "agent_id": ag_shared,
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
                "approval_policy": "wait_approval",
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        auto = create_resp.json()
        auto_id = auto["id"]
        assert auto["space_id"] == space_id
        assert auto["scope"] == "space"
        assert auto["space_title"] == "自动任务测试群"
        assert auto["owner_name"] == "Alice"
        assert auto["can_manage"] is True

        # 空间自动任务默认不污染个人 /api/v2/automations（scope=personal），但 scope=space 可按群查看
        personal_list = (await client.get("/api/v2/automations", headers=alice_h)).json()
        assert personal_list["total"] == 0
        space_scoped_bob = (await client.get("/api/v2/automations?scope=space", headers=bob_h)).json()
        assert space_scoped_bob["total"] == 1
        assert space_scoped_bob["items"][0]["can_manage"] is False
        assert space_scoped_bob["items"][0]["space_title"] == "自动任务测试群"

        # 3) 管理员 Carol 手动触发试跑 -> 群时间线收到 running 播报卡片
        trig_resp = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/trigger",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
        )
        assert trig_resp.status_code == 202, trig_resp.text
        dispatch = trig_resp.json()
        assert dispatch["broadcast_message_seq"] is not None
        run_id = dispatch["run_id"]
        assert run_id is not None

        # 个人收件箱仍为 0（彻底隔离）
        personal_inbox = (await client.get("/api/v2/automations/inbox", headers=alice_h)).json()
        assert personal_inbox["total"] == 0

        # 4) 模拟中断待审批 -> 群时间线收到 waiting_approval 播报卡片（带 interrupt_id），管理员 Carol 批准并授予常驻授权
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None
            pub_tool_name = mcp_model_tool_name(conn_id, "publish_report")
            interrupt = await persist_interrupt(
                db,
                run_id,
                attempt_from_run(claimed),
                "cp-auto-1",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "call_id": "call-auto-1",
                            "name": pub_tool_name,
                            "arguments": {},
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed),
                                args={},
                                tool_name=pub_tool_name,
                            ),
                        }
                    ]
                },
            )
            int_id = interrupt.id

        msgs_wait = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=bob_h)).json()["items"]
        wait_card = next(m for m in msgs_wait if (m.get("payload") or {}).get("state") == "waiting_approval")
        assert wait_card["payload"]["interrupt_id"] == int_id
        assert wait_card["sender_type"] == "automation"

        # 管理员 Carol 审批（带 allow_tools / session scope）
        res_resp = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{int_id}/resolve",
            headers=carol_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "tool"},
        )
        assert res_resp.status_code == 200, res_resp.text

        # 验证 Standing Grants 已落盘并支持按版本撤销
        auto_after_grant = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=alice_h)).json()
        grants_ver = auto_after_grant["standing_grants"]["version"]
        assert grants_ver >= 2

        revoked = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/standing-grants/revoke",
            headers={**carol_h, "If-Match": f'"{grants_ver}"'},
            json={"tool_id": None},
        )
        assert revoked.status_code == 200, revoked.text
        assert revoked.json()["standing_grants"]["tools"] == []

        # 5) 再发起一次干净试跑，预置 Deliverable 产物并执行完成 -> 群时间线收到 completed 卡片 + 群文件归档为 automation_generated
        trig2 = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/trigger",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
        )
        assert trig2.status_code == 202, trig2.text
        run2_id = trig2.json()["run_id"]
        async with env.sessions.begin() as db:
            claimed2 = await claim_run(db, run2_id)
            assert claimed2.lease_token is not None
            lease2 = claimed2.lease_token
        await stage_generated_artifact(
            env.sessions,
            run2_id,
            1,
            lease2,
            "daily-load-report.md",
            b"# Daily Load Report\nPeak: 42GW",
            publish_ready=True,
            visibility=ArtifactVisibility.DELIVERABLE,
        )
        async with env.sessions.begin() as db:
            run_row = await db.get(AgentRun, run2_id)
            assert run_row is not None
            run_row.state = RunState.QUEUED
            run_row.lease_token = None
            run_row.lease_expires_at = None

        done = await execute_text_run(
            env.sessions,
            run2_id,
            ScriptedChatModel(responses=[ai_text("今日华东区最高负荷 42GW，运行平稳。")]),
        )
        assert done.state == RunState.COMPLETED, done.failure_code

        msgs_done = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=bob_h)).json()["items"]
        done_card = next(m for m in msgs_done if (m.get("payload") or {}).get("state") == "completed")
        assert "42GW" in done_card["content"]
        assert len(done_card["payload"]["files"]) == 1

        space_files = (await client.get(f"/api/v2/spaces/{space_id}/files?source_type=automation_generated", headers=bob_h)).json()
        assert len(space_files) == 1
        assert space_files[0]["filename"] == "daily-load-report.md"


@pytest.mark.slow
@pytest.mark.anyio
async def test_space_automation_schedule_failure_circuit_breaker_and_summary_badge(tmp_path: Path):
    # 配置连续失败 2 次自动熔断暂停
    register_automation_plugins(settings=AutomationSettings(max_consecutive_failures=2))
    try:
        async with v2_test_env(
            tmp_path,
            db_name="spaces-auto-circuit.db",
            users=_AUTO_USERS,
            seed_default_model=True,
            seed_default_agent=True,
        ) as env:
            client = env.client
            alice_h = env.auth("auto-alice")

            ag_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=alice_h,
                    json={"name": "巡检助手", "system_prompt": "你是巡检助手", "default_model_id": 1},
                )
            ).json()["id"]
            await publish_to_tenant(client, alice_h, "agent", ag_id)
            space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "告警熔断测试群"})).json()["id"]
            await client.post(
                f"/api/v2/spaces/{space_id}/agents",
                headers=alice_h,
                json={"agent_id": ag_id},
            )
            create_resp = await client.post(
                f"/api/v2/spaces/{space_id}/automations",
                headers=alice_h,
                json={
                    "name": "定时健康巡检",
                    "prompt": "执行巡检",
                    "agent_id": ag_id,
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 10},
                },
            )
            assert create_resp.status_code == 201, create_resp.text
            auto_id = create_resp.json()["id"]

            # 连续两次到期调度均失败 -> 第 2 次触发连续失败自动熔断暂停
            for idx in range(2):
                async with env.sessions.begin() as db:
                    await db.execute(
                        update(Automation).where(Automation.id == auto_id).values(next_run_at=shanghai_now(naive=True) - timedelta(seconds=5 - idx))
                    )
                dispatched = await dispatch_due_automations(
                    env.sessions,
                    settings=AppSettings(automation=AutomationSettings(max_consecutive_failures=2)),
                )
                assert dispatched == 1
                dispatches = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}/dispatches", headers=alice_h)).json()["items"]
                latest_run_id = dispatches[0]["run_id"]
                async with env.sessions.begin() as db:
                    claimed = await claim_run(db, latest_run_id)
                    assert claimed.lease_token is not None
                    await fail_run(db, latest_run_id, attempt_from_run(claimed), failure_code="model_error")

            # 自动任务已熔断暂停，空间摘要 failed_automation_count == 1，群时间线收到 paused 告警卡片
            auto_now = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=alice_h)).json()
            assert auto_now["state"] == "paused"
            assert auto_now["pause_reason"] == "consecutive_failures"
            etag = f'"{auto_now["version"]}"'

            space_detail = (await client.get(f"/api/v2/spaces/{space_id}", headers=alice_h)).json()
            assert space_detail["failed_automation_count"] == 1

            msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
            assert any((m.get("payload") or {}).get("state") == "paused" and (m.get("payload") or {}).get("paused_auto") is True for m in msgs)

            # 恢复运行后 failed_automation_count 归零
            resumed = await client.post(
                f"/api/v2/spaces/{space_id}/automations/{auto_id}/resume",
                headers={**alice_h, "If-Match": etag},
            )
            assert resumed.status_code == 200, resumed.text
            assert resumed.json()["state"] == "active"

            space_after = (await client.get(f"/api/v2/spaces/{space_id}", headers=alice_h)).json()
            assert space_after["failed_automation_count"] == 0
    finally:
        register_automation_plugins(settings=AutomationSettings())


@pytest.mark.slow
@pytest.mark.anyio
async def test_space_automation_governance_cancel_run_owner_removal_and_chat_tool_source(tmp_path: Path):
    """验证默认 all_members 建群、发起人/群主/管理员治理边界、停止在途运行、退群暂停接管与群聊内 AutomationToolSource 管理。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-auto-governance.db",
        users=_AUTO_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("auto-alice")
        bob_h = env.auth("auto-bob")
        carol_h = env.auth("auto-carol")
        dave_h = env.auth("auto-dave")

        ag_trigger = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "个人凭据巡检员", "system_prompt": "你是巡检员", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", ag_trigger)

        # 新建空间默认 automation_manage_policy == all_members
        space_resp = await client.post("/api/v2/spaces", headers=alice_h, json={"title": "全员协同自动任务群", "default_model_id": 1})
        assert space_resp.status_code == 201, space_resp.text
        space_id = space_resp.json()["id"]
        assert space_resp.json()["automation_manage_policy"] == "all_members"

        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [2, 4], "role": "member"})
        await client.post(f"/api/v2/spaces/{space_id}/members", headers=alice_h, json={"user_ids": [3], "role": "admin"})
        await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=alice_h,
            json={"agent_id": ag_trigger},
        )

        # 普通成员 Bob 绑定 trigger_user 专职 Agent 创建群自动任务 -> 201
        created = await client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=bob_h,
            json={
                "name": "Bob的巡检任务",
                "prompt": "汇总每日数据",
                "agent_id": ag_trigger,
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
            },
        )
        assert created.status_code == 201, created.text
        auto = created.json()
        auto_id = auto["id"]
        etag = created.headers["etag"]

        # 权限边界：Bob(发起人)/Alice(群主)/Carol(管理员) can_manage=True；普通成员 Dave can_manage=False 且操作被 403 拒绝
        assert (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=bob_h)).json()["can_manage"] is True
        assert (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=alice_h)).json()["can_manage"] is True
        assert (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=carol_h)).json()["can_manage"] is True
        assert (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=dave_h)).json()["can_manage"] is False

        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/automations/{auto_id}/update",
                headers={**dave_h, "If-Match": etag},
                json={"name": "越权修改"},
            )
        ).status_code == 403
        assert (
            await client.post(
                f"/api/v2/spaces/{space_id}/automations/{auto_id}/pause",
                headers={**dave_h, "If-Match": etag},
            )
        ).status_code == 403
        assert (await client.post(f"/api/v2/spaces/{space_id}/automations/{auto_id}/cancel-run", headers=dave_h)).status_code == 403

        # 发起人 Bob 可编辑自己的任务
        bob_upd = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/update",
            headers={**bob_h, "If-Match": etag},
            json={"name": "Bob的巡检任务v2"},
        )
        assert bob_upd.status_code == 200, bob_upd.text
        assert bob_upd.json()["name"] == "Bob的巡检任务v2"

        # 管理员 Carol 手动触发后，可一键停止当前在途运行
        trig = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/trigger",
            headers={**carol_h, "Idempotency-Key": str(uuid4())},
        )
        assert trig.status_code == 202, trig.text
        run_id = trig.json()["run_id"]
        assert run_id is not None

        detail_running = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=carol_h)).json()
        assert detail_running["active_run_id"] == run_id

        stopped = await client.post(f"/api/v2/spaces/{space_id}/automations/{auto_id}/cancel-run", headers=carol_h)
        assert stopped.status_code == 200, stopped.text
        assert stopped.json()["active_run_id"] is None

        # 移出 Bob 后，共享委托专职 Agent 的自动任务仍保持 active（不依赖 Bob 个人凭据）；移除该 Agent 才会级联暂停
        rm = await client.post(f"/api/v2/spaces/{space_id}/members/2/remove", headers=alice_h)
        assert rm.status_code == 204, rm.text

        after_rm = await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=carol_h)
        assert after_rm.status_code == 200
        assert after_rm.json()["state"] == "active"

        # 群聊中通过内置群助手调用 AutomationToolSource（经 SpaceAutomationToolBridge）创建与查询空间自动任务
        chat_msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "帮我在本群建一个每小时巡检自动任务并列出当前群自动任务", "mention_space_assistant": True},
        )
        assert chat_msg.status_code == 201, chat_msg.text
        chat_run_id = chat_msg.json()["runs"][0]["run_id"]
        model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "name": "create_automation",
                            "args": {
                                "name": "群聊创建的巡检任务",
                                "prompt": "汇总本群最新文件",
                                "agent_id": ag_trigger,
                                "trigger_type": "interval",
                                "trigger_config": {"every_minutes": 60},
                            },
                            "id": "auto-create-1",
                        }
                    ]
                ),
                ai_tool_calls([{"name": "list_automations", "args": {}, "id": "auto-list-1"}]),
                ai_text("已为您在当前协作空间创建自动任务。"),
            ]
        )
        # create_automation 默认走审批中断 -> 批准后恢复执行完成
        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())
        paused = await execute_text_run(env.sessions, chat_run_id, model, resolve_tools=resolver)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        runs_now = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=alice_h)).json()
        chat_summary = next(r for r in runs_now if r["run_id"] == chat_run_id)
        assert chat_summary["pending_interrupt_id"] is not None
        res_ok = await client.post(
            f"/api/v2/runs/{chat_run_id}/interrupts/{chat_summary['pending_interrupt_id']}/resolve",
            headers=alice_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert res_ok.status_code == 200, res_ok.text
        finished = await execute_text_run(env.sessions, chat_run_id, model, resolve_tools=resolver, resume=True)
        assert finished.state == RunState.COMPLETED, finished.failure_code

        space_autos = (await client.get(f"/api/v2/spaces/{space_id}/automations", headers=alice_h)).json()
        assert any(a["name"] == "群聊创建的巡检任务" for a in space_autos["items"])
        # 确认没有泄漏进个人自动任务列表
        assert (await client.get("/api/v2/automations", headers=alice_h)).json()["total"] == 0


def _bind_chat_default(db) -> None:
    db.add(ModelDefaultSlotBinding(slot=ModelDefaultSlot.CHAT.value, model_id=1))


@pytest.mark.anyio
async def test_space_automation_builtin_assistant_and_default_model_fallback(tmp_path: Path):
    """验证内置群助手（agent_id=None）+ 无空间默认模型回退平台 CHAT 默认模型下的手动触发与定时到期执行全链路。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-auto-builtin-fallback.db",
        users=_AUTO_USERS[:1],
        seed_default_model=True,
        seed_default_agent=True,
        seed=_bind_chat_default,
    ) as env:
        client = env.client
        alice_h = env.auth("auto-alice")

        # 刻意不设 default_model_id，强制走平台 CHAT 默认模型回退
        space_resp = await client.post("/api/v2/spaces", headers=alice_h, json={"title": "内置群助手回退测试群"})
        assert space_resp.status_code == 201, space_resp.text
        space_id = space_resp.json()["id"]
        assert space_resp.json()["default_model_id"] is None

        run_at = (shanghai_now() + timedelta(minutes=2)).isoformat(timespec="seconds")
        create_resp = await client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=alice_h,
            json={
                "name": "内置群助手一次性任务",
                "prompt": "汇总今日 IT 新闻要点",
                "agent_id": None,
                "trigger_type": "once",
                "trigger_config": {"run_at": run_at},
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        auto_id = create_resp.json()["id"]

        # 1) 手动试跑应正常创建 Run 并写入群时间线启动卡片
        manual_resp = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/trigger",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
        )
        assert manual_resp.status_code == 202, manual_resp.text
        manual_run_id = manual_resp.json()["run_id"]
        assert manual_run_id is not None
        assert manual_resp.json()["broadcast_message_seq"] is not None

        manual_done = await execute_text_run(
            env.sessions,
            manual_run_id,
            ScriptedChatModel(responses=[ai_text("试跑完成：今日 IT 要闻已整理。")]),
        )
        assert manual_done.state == RunState.COMPLETED, manual_done.failure_code

        # 2) 到期定时派发应成功创建 Run，执行完成后一次性任务收敛为 completed
        async with env.sessions.begin() as db:
            await db.execute(
                update(Automation)
                .where(Automation.id == auto_id)
                .values(next_run_at=shanghai_now(naive=True) - timedelta(seconds=10))
            )

        dispatched = await dispatch_due_automations(env.sessions, settings=AppSettings())
        assert dispatched == 1

        dispatches = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}/dispatches", headers=alice_h)).json()["items"]
        sched_dispatch = next(item for item in dispatches if item["trigger_source"] == "schedule")
        sched_run_id = sched_dispatch["run_id"]
        assert sched_run_id is not None

        sched_done = await execute_text_run(
            env.sessions,
            sched_run_id,
            ScriptedChatModel(responses=[ai_text("定时完成：今日 IT 新闻摘要已发布。")]),
        )
        assert sched_done.state == RunState.COMPLETED, sched_done.failure_code

        auto_after = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=alice_h)).json()
        assert auto_after["state"] == "completed"
        assert auto_after["next_run_at"] is None

        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        assert any(
            (m.get("payload") or {}).get("state") == "completed" and "今日 IT 新闻摘要已发布" in m["content"]
            for m in msgs
        )


@pytest.mark.anyio
async def test_space_automation_unexpected_dispatch_error_isolates_and_circuit_breaks(tmp_path: Path):
    """验证单条任务派发抛未预期内部异常时不会死循环阻塞同批次其他任务，而是记录失败、触发熔断并播报群告警。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-auto-error-isolation.db",
        users=_AUTO_USERS[:1],
        seed_default_model=True,
        seed_default_agent=True,
        seed=_bind_chat_default,
    ) as env:
        client = env.client
        alice_h = env.auth("auto-alice")

        space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "故障隔离测试群"})).json()["id"]
        run_at = (shanghai_now() + timedelta(minutes=2)).isoformat(timespec="seconds")

        bad_auto_id = (
            await client.post(
                f"/api/v2/spaces/{space_id}/automations",
                headers=alice_h,
                json={
                    "name": "故障隔离任务",
                    "prompt": "触发内部异常",
                    "agent_id": None,
                    "trigger_type": "once",
                    "trigger_config": {"run_at": run_at},
                },
            )
        ).json()["id"]
        good_auto_id = (
            await client.post(
                f"/api/v2/spaces/{space_id}/automations",
                headers=alice_h,
                json={
                    "name": "正常并发任务",
                    "prompt": "正常执行",
                    "agent_id": None,
                    "trigger_type": "once",
                    "trigger_config": {"run_at": run_at},
                },
            )
        ).json()["id"]

        now_naive = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            await db.execute(update(Automation).where(Automation.id == bad_auto_id).values(next_run_at=now_naive - timedelta(seconds=20)))
            await db.execute(update(Automation).where(Automation.id == good_auto_id).values(next_run_at=now_naive - timedelta(seconds=10)))

        async def _faulty_launcher(db, spec, owner, prompt_text, request_key, settings):
            if spec.automation_id == bad_auto_id:
                raise ValueError("simulated internal dispatch bug")
            return await launch_space_automation_run(db, spec, owner, prompt_text, request_key, settings)

        register_space_automation_launcher(_faulty_launcher)
        try:
            dispatched = await dispatch_due_automations(env.sessions, settings=AppSettings())
            assert dispatched == 1

            # 故障任务被熔断暂停并记账，绝不再反复触发
            bad_auto = (await client.get(f"/api/v2/spaces/{space_id}/automations/{bad_auto_id}", headers=alice_h)).json()
            assert bad_auto["state"] == "paused"
            assert bad_auto["pause_reason"] == "consecutive_failures"
            assert bad_auto["next_run_at"] is None

            bad_dispatches = (
                await client.get(f"/api/v2/spaces/{space_id}/automations/{bad_auto_id}/dispatches", headers=alice_h)
            ).json()["items"]
            assert len(bad_dispatches) == 1
            assert bad_dispatches[0]["dispatch_state"] == "failed"
            assert bad_dispatches[0]["reason_code"] == "internal_dispatch_error"

            # 同批次正常任务不受影响，已正常派发
            good_dispatches = (
                await client.get(f"/api/v2/spaces/{space_id}/automations/{good_auto_id}/dispatches", headers=alice_h)
            ).json()["items"]
            assert len(good_dispatches) == 1
            assert good_dispatches[0]["run_id"] is not None

            # 群时间线收到故障任务的熔断告警卡片
            msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
            assert any(
                (m.get("payload") or {}).get("automation_id") == bad_auto_id
                and (m.get("payload") or {}).get("state") == "paused"
                and (m.get("payload") or {}).get("paused_auto") is True
                for m in msgs
            )

            # 再次扫描应无任何可派发任务，不出现无限死循环
            assert await dispatch_due_automations(env.sessions, settings=AppSettings()) == 0
        finally:
            register_space_automation_launcher(launch_space_automation_run)


@pytest.mark.anyio
async def test_space_event_queue_savepoint_acid_semantics(monkeypatch: pytest.MonkeyPatch):
    """验证空间后置 SSE 事件栈严格遵循事务 ACID：Savepoint 回滚不误杀外层、Savepoint 提交不提前推送、根回滚全丢弃。"""
    published: list[tuple[str, str]] = []

    async def _fake_publish(space_id: str, event_type: str, **_kwargs):
        published.append((space_id, event_type))
        return "0-1"

    monkeypatch.setattr("app.services.spaces.streaming.publish_space_event", _fake_publish)

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        # 1) 外层队列事件 + 内层 Savepoint 回滚 -> 仅丢弃内层事件，外层事件在根提交后正常发出
        async with sessions() as db:
            async with db.begin():
                await db.execute(text("SELECT 1"))
                queue_space_event(db, "sp-1", "outer.kept")
                try:
                    async with db.begin_nested():
                        await db.execute(text("SELECT 1"))
                        queue_space_event(db, "sp-1", "inner.rolled_back")
                        raise RuntimeError("savepoint boom")
                except RuntimeError:
                    pass
                # 根事务未提交前绝不提前推送
                assert published == []
            await drain_space_events(db)
        assert published == [("sp-1", "outer.kept")]

        # 2) 内层 Savepoint 成功提交（RELEASE），但根事务最终回滚 -> 全部丢弃，零幽灵 SSE
        published.clear()
        async with sessions() as db:
            try:
                async with db.begin():
                    await db.execute(text("SELECT 1"))
                    async with db.begin_nested():
                        await db.execute(text("SELECT 1"))
                        queue_space_event(db, "sp-1", "inner.released_then_root_aborted")
                    # Savepoint RELEASE 后、根 COMMIT 前绝不提前推送
                    await drain_space_events(db)
                    assert published == []
                    raise RuntimeError("root rollback")
            except RuntimeError:
                pass
            await drain_space_events(db)
        assert published == []
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_space_automation_interval_reuse_internal_error_advances_without_polluting_session(tmp_path: Path):
    """验证 interval + reuse 自动任务派发中途抛未预期异常时：推进下个周期、不残留幽灵 dedicated_session_id 且不死循环。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-auto-interval-reuse-err.db",
        users=_AUTO_USERS[:1],
        seed_default_model=True,
        seed_default_agent=True,
        seed=_bind_chat_default,
    ) as env:
        client = env.client
        alice_h = env.auth("auto-alice")

        space_id = (await client.post("/api/v2/spaces", headers=alice_h, json={"title": "周期防污染测试群"})).json()["id"]
        auto_id = (
            await client.post(
                f"/api/v2/spaces/{space_id}/automations",
                headers=alice_h,
                json={
                    "name": "每小时复用会话巡检",
                    "prompt": "汇总巡检",
                    "agent_id": None,
                    "session_mode": "reuse",
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 60},
                },
            )
        ).json()["id"]

        past_ts = shanghai_now(naive=True) - timedelta(seconds=15)
        async with env.sessions.begin() as db:
            await db.execute(update(Automation).where(Automation.id == auto_id).values(next_run_at=past_ts))

        async def _fail_after_creating_run(db, spec, owner, prompt_text, request_key, settings):
            # 先真实落盘 topic_session 与 run，再抛出未预期异常，模拟半途失败
            await launch_space_automation_run(db, spec, owner, prompt_text, request_key, settings)
            raise RuntimeError("mid-flight boom after session creation")

        register_space_automation_launcher(_fail_after_creating_run)
        try:
            assert await dispatch_due_automations(env.sessions, settings=AppSettings()) == 0

            detail = (await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}", headers=alice_h)).json()
            assert detail["state"] == "active"
            assert detail["dedicated_session_id"] is None
            assert detail["next_run_at"] is not None

            dispatches = (
                await client.get(f"/api/v2/spaces/{space_id}/automations/{auto_id}/dispatches", headers=alice_h)
            ).json()["items"]
            assert len(dispatches) == 1
            assert dispatches[0]["dispatch_state"] == "failed"
            assert dispatches[0]["reason_code"] == "internal_dispatch_error"

            # next_run_at 已推进到未来，立即再次扫表不会重复重试
            assert await dispatch_due_automations(env.sessions, settings=AppSettings()) == 0
        finally:
            register_space_automation_launcher(launch_space_automation_run)


@pytest.mark.anyio
async def test_automation_session_isolation_and_disabled_delegator_validation(tmp_path: Path):
    """验证自动任务专属会话禁止人工 POST /messages（409）与 dispatch_space_task（ModelRetry），以及委托人账号停用校验。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-automation-isolation.db",
        users=_AUTO_USERS[:2],
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("auto-alice")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "巡检专员", "system_prompt": "你是巡检专员", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", spec_id)
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "自动任务会话隔离测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 创建一个自动任务专属会话
        async with env.sessions() as db:
            auto_session = await create_space_topic_session(
                db,
                space_id=space_id,
                creator_id=1,
                agent_id=None,
                model_id=1,
                title="[自动任务] 每日巡检",
                automation_id=str(uuid4()),
            )
            await db.commit()

        # 1) POST /messages 显式指定自动任务专属会话 -> 409
        bad_post = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "试图混入自动任务会话",
                "mention_space_assistant": True,
                "session_id": auto_session.id,
            },
        )
        assert bad_post.status_code == 409, bad_post.text

        # 2) dispatch_space_task 显式指定自动任务专属会话 -> ModelRetry
        m_ok = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "正常消息", "mention_space_assistant": True},
        )
        assert m_ok.status_code == 201
        run_id = m_ok.json()["runs"][0]["run_id"]
        async with env.sessions.begin() as db:
            claimed_space_run = await claim_run(db, run_id)
        tool_ctx = ToolContext(
            run_id=run_id,
            owner_id=1,
            lease_token=claimed_space_run.lease_token or "",
            sessions=env.sessions,
            settings=AppSettings(),
        )
        dispatch_tool = _make_dispatch_workspace_task_tool(tool_ctx)
        with pytest.raises(ModelRetry, match="自动任务专属会话"):
            await dispatch_tool.function(
                None,
                prompt="不要派发到自动任务会话",
                agent_id=None,
                session_id=auto_session.id,
                topic_title=None,
            )

        # 3) _validate_space_automation_agent：委托人账号停用 -> 409 SPACE_CREDENTIAL_DELEGATOR_DISABLED
        async with env.sessions() as db:
            await db.execute(update(Admin).where(Admin.id == 1).values(status=0))
            await db.commit()
            with pytest.raises(CustomException) as exc_info:
                await require_runnable_space_specialist(db, space_id, spec_id, not_found_status=409)
            assert exc_info.value.status_code == 409
            assert exc_info.value.error_code == "SPACE_CREDENTIAL_DELEGATOR_DISABLED"
