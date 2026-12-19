# -*- coding: utf-8 -*-
"""协作空间工具审批三选项（仅发起人/群主与管理员/AI员工所属人）、成员不在群回退、非审批人隐藏审批卡及自动审批直建测试。"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from sqlalchemy import update

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, RunState
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.space import CollabSpaceMember
from app.services.auth.approvals import build_action_binding_payload
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import attempt_from_run
from app.services.tools.bindings import make_worker_tool_resolver
from tests.spaces._helpers import publish_to_tenant
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls
from tests.support.v2 import TestUserSpec, v2_test_env

_APPROVAL_USERS = (
    TestUserSpec(id=1, username="ap-owner", role=UserRole.ADMIN, nickname="群主A"),
    TestUserSpec(id=2, username="ap-agent-owner", role=UserRole.USER, nickname="AI员工所属人B"),
    TestUserSpec(id=3, username="ap-admin", role=UserRole.USER, nickname="管理员C"),
    TestUserSpec(id=4, username="ap-member", role=UserRole.USER, nickname="普通成员D"),
)


async def _persist_tool_approval_interrupt(sessions, run_id: str, cp_id: str, call_id: str) -> str:
    with tenant_scope(1):
        async with sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None
            interrupt = await persist_interrupt(
                db,
                run_id,
                attempt_from_run(claimed),
                cp_id,
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "call_id": call_id,
                            "name": "create_automation",
                            "arguments": {"name": "敏感任务"},
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed),
                                args={"name": "敏感任务"},
                                tool_name="create_automation",
                            ),
                        }
                    ]
                },
            )
            return interrupt.id


@pytest.mark.anyio
async def test_space_agent_owner_policy_uses_true_owner_and_falls_back_when_absent(tmp_path: Path) -> None:
    """AI员工所属人（agent_owner）按 AgentConfig.owner_id 判定；所属人在群内时仅其可批，离群后回退群主与管理员，且非审批人不可见待审批卡。"""
    async with v2_test_env(
        tmp_path,
        db_name="space-agent-owner-policy.db",
        users=_APPROVAL_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        owner_h = env.auth("ap-owner")
        agent_owner_h = env.auth("ap-agent-owner")
        admin_h = env.auth("ap-admin")
        member_h = env.auth("ap-member")

        # 1) 用户 B（user_id=2）创建专职 AI 员工并授权给全租户，由群管理员 C（user_id=3）将其拉入群（delegated_by_user_id=3 != AgentConfig.owner_id=2）
        ag_resp = await client.post(
            "/api/v2/agents",
            headers=agent_owner_h,
            json={"name": "B的共享专职", "default_model_id": 1},
        )
        assert ag_resp.status_code == 201, ag_resp.text
        agent_id = ag_resp.json()["id"]

        await publish_to_tenant(client, owner_h, "agent", agent_id)

        sp_resp = await client.post(
            "/api/v2/spaces",
            headers=owner_h,
            json={
                "title": "AI员工所属人测试群",
                "default_model_id": 1,
                "default_access_tier": "controlled_write",
                "default_approval_policy": "agent_owner",
                "member_user_ids": [2, 3, 4],
                "agents": [],
            },
        )
        assert sp_resp.status_code == 201, sp_resp.text
        space_id = sp_resp.json()["id"]

        # 将 C（user_id=3）设为群管理员，由 C 拉入 B 的 Agent（approval_policy=inherit -> agent_owner）
        promo = await client.post(f"/api/v2/spaces/{space_id}/members/3/update", headers=owner_h, json={"role": "admin"})
        assert promo.status_code == 200, promo.text
        attach = await client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=admin_h,
            json={"agent_id": agent_id, "access_tier": "inherit", "approval_policy": "inherit"},
        )
        assert attach.status_code == 201, attach.text

        # 2) 普通成员 D 触发运行并落库待审批中断
        msg1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**member_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@B的共享专职 请执行操作", "mention_agent_ids": [agent_id]},
        )
        assert msg1.status_code == 201, msg1.text
        run1_id = msg1.json()["runs"][0]["run_id"]
        int1_id = await _persist_tool_approval_interrupt(env.sessions, run1_id, "cp-ao-1", "call-ao-1")

        # 验证非审批人（群主 A、拉入管理员 C、发起人 D）均看不到审批卡与 pending_interrupt_id，且 GET 单条/POST 审批返回 403
        for non_approver_h in (owner_h, admin_h, member_h):
            runs_list = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=non_approver_h)).json()
            summary = next(r for r in runs_list if r["run_id"] == run1_id)
            assert summary["interrupt_kind"] == "tool_approval"
            assert summary["can_current_user_approve"] is False
            assert summary["pending_interrupt_id"] is None

            list_int = await client.get(f"/api/v2/runs/{run1_id}/interrupts?state=pending", headers=non_approver_h)
            assert list_int.status_code == 200
            assert list_int.json() == []

            get_int = await client.get(f"/api/v2/runs/{run1_id}/interrupts/{int1_id}", headers=non_approver_h)
            assert get_int.status_code == 403

            deny_res = await client.post(
                f"/api/v2/runs/{run1_id}/interrupts/{int1_id}/resolve",
                headers=non_approver_h,
                json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
            )
            assert deny_res.status_code == 403

        # 只有 B（AgentConfig.owner_id）能看到审批卡并审批通过
        runs_b = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=agent_owner_h)).json()
        summary_b = next(r for r in runs_b if r["run_id"] == run1_id)
        assert summary_b["can_current_user_approve"] is True
        assert summary_b["pending_interrupt_id"] == int1_id

        list_b = await client.get(f"/api/v2/runs/{run1_id}/interrupts?state=pending", headers=agent_owner_h)
        assert list_b.status_code == 200
        assert len(list_b.json()) == 1
        assert list_b.json()[0]["id"] == int1_id
        assert list_b.json()[0]["can_current_user_approve"] is True

        ok_b = await client.post(
            f"/api/v2/runs/{run1_id}/interrupts/{int1_id}/resolve",
            headers=agent_owner_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert ok_b.status_code == 200, ok_b.text

        # 3) 将所属人 B 移出群后，再次触发待审批中断 -> 自动回退至群主 A 与管理员 C 可审批，普通成员 D 仍不可审批
        rm_b = await client.post(f"/api/v2/spaces/{space_id}/members/2/remove", headers=owner_h)
        assert rm_b.status_code == 204, rm_b.text

        msg2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**member_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@B的共享专职 再执行一次", "mention_agent_ids": [agent_id]},
        )
        assert msg2.status_code == 201, msg2.text
        run2_id = msg2.json()["runs"][0]["run_id"]
        int2_id = await _persist_tool_approval_interrupt(env.sessions, run2_id, "cp-ao-2", "call-ao-2")

        # 普通成员 D 仍不可见、不可批
        assert (await client.get(f"/api/v2/runs/{run2_id}/interrupts?state=pending", headers=member_h)).json() == []
        assert (
            await client.post(
                f"/api/v2/runs/{run2_id}/interrupts/{int2_id}/resolve",
                headers=member_h,
                json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
            )
        ).status_code == 403

        # 群主 A 与管理员 C 均可看到审批卡，由管理员 C 审批通过
        for mgr_h in (owner_h, admin_h):
            runs_mgr = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=mgr_h)).json()
            s_mgr = next(r for r in runs_mgr if r["run_id"] == run2_id)
            assert s_mgr["can_current_user_approve"] is True
            assert s_mgr["pending_interrupt_id"] == int2_id
            assert len((await client.get(f"/api/v2/runs/{run2_id}/interrupts?state=pending", headers=mgr_h)).json()) == 1

        ok_c = await client.post(
            f"/api/v2/runs/{run2_id}/interrupts/{int2_id}/resolve",
            headers=admin_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert ok_c.status_code == 200, ok_c.text


@pytest.mark.anyio
async def test_space_trigger_user_policy_strict_for_automations_and_falls_back_when_absent(tmp_path: Path) -> None:
    """仅发起人（trigger_user）对自动任务也严格限发起人本人；发起人离群后自动回退群主与管理员审批。"""
    async with v2_test_env(
        tmp_path,
        db_name="space-trigger-user-policy.db",
        users=_APPROVAL_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        owner_h = env.auth("ap-owner")
        admin_h = env.auth("ap-admin")
        member_h = env.auth("ap-member")

        ag_resp = await client.post(
            "/api/v2/agents",
            headers=owner_h,
            json={"name": "群共享专职", "default_model_id": 1},
        )
        assert ag_resp.status_code == 201, ag_resp.text
        agent_id = ag_resp.json()["id"]

        sp_resp = await client.post(
            "/api/v2/spaces",
            headers=owner_h,
            json={
                "title": "仅发起人测试群",
                "default_model_id": 1,
                "default_access_tier": "controlled_write",
                "default_approval_policy": "trigger_user",
                "automation_manage_policy": "all_members",
                "member_user_ids": [3, 4],
                "agents": [{"agent_id": agent_id, "access_tier": "inherit", "approval_policy": "inherit"}],
            },
        )
        assert sp_resp.status_code == 201, sp_resp.text
        space_id = sp_resp.json()["id"]
        assert (await client.post(f"/api/v2/spaces/{space_id}/members/3/update", headers=owner_h, json={"role": "admin"})).status_code == 200

        # 普通成员 D 创建自动任务并触发
        auto_resp = await client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=member_h,
            json={
                "name": "D的定时任务",
                "prompt": "执行巡检",
                "agent_id": agent_id,
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
            },
        )
        assert auto_resp.status_code == 201, auto_resp.text
        auto_id = auto_resp.json()["id"]

        trig1 = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/trigger",
            headers={**member_h, "Idempotency-Key": str(uuid4())},
        )
        assert trig1.status_code == 202, trig1.text
        run1_id = trig1.json()["run_id"]
        int1_id = await _persist_tool_approval_interrupt(env.sessions, run1_id, "cp-tu-1", "call-tu-1")

        # 发起人 D 在群内时：群主 A 与管理员 C 均不可批（403）且看不到审批卡
        for mgr_h in (owner_h, admin_h):
            assert (await client.get(f"/api/v2/runs/{run1_id}/interrupts?state=pending", headers=mgr_h)).json() == []
            assert (
                await client.post(
                    f"/api/v2/runs/{run1_id}/interrupts/{int1_id}/resolve",
                    headers=mgr_h,
                    json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
                )
            ).status_code == 403

        # 仅发起人 D 可批
        assert (
            await client.post(
                f"/api/v2/runs/{run1_id}/interrupts/{int1_id}/resolve",
                headers=member_h,
                json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
            )
        ).status_code == 200
        await execute_text_run(env.sessions, run1_id, ScriptedChatModel(responses=[ai_text("第一次完成")]))

        # 再次触发并产生待审批中断后，发起人 D 离群（不再属于在群成员）-> 自动回退群主 A 与管理员 C 可审批
        trig2 = await client.post(
            f"/api/v2/spaces/{space_id}/automations/{auto_id}/trigger",
            headers={**admin_h, "Idempotency-Key": str(uuid4())},
        )
        assert trig2.status_code == 202, trig2.text
        run2_id = trig2.json()["run_id"]
        int2_id = await _persist_tool_approval_interrupt(env.sessions, run2_id, "cp-tu-2", "call-tu-2")
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                await db.execute(
                    update(CollabSpaceMember)
                    .where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 4)
                    .values(removed_at=shanghai_now(naive=True))
                )

        assert len((await client.get(f"/api/v2/runs/{run2_id}/interrupts?state=pending", headers=owner_h)).json()) == 1
        assert len((await client.get(f"/api/v2/runs/{run2_id}/interrupts?state=pending", headers=admin_h)).json()) == 1
        assert (
            await client.post(
                f"/api/v2/runs/{run2_id}/interrupts/{int2_id}/resolve",
                headers=admin_h,
                json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
            )
        ).status_code == 200


@pytest.mark.anyio
async def test_space_auto_approve_assistant_creates_automation_without_interrupt(tmp_path: Path) -> None:
    """自动审批群中内置群助手（默认 inherit）调用 create_automation 不再弹审批卡，且群主创建默认对齐 auto_approve、普通成员保持 wait_approval。"""
    async with v2_test_env(
        tmp_path,
        db_name="space-auto-approve-create-auto.db",
        users=_APPROVAL_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        owner_h = env.auth("ap-owner")
        member_h = env.auth("ap-member")

        ag_resp = await client.post(
            "/api/v2/agents",
            headers=owner_h,
            json={"name": "自动执行专职", "default_model_id": 1},
        )
        assert ag_resp.status_code == 201, ag_resp.text
        agent_id = ag_resp.json()["id"]

        sp_resp = await client.post(
            "/api/v2/spaces",
            headers=owner_h,
            json={
                "title": "自动审批协作群",
                "default_model_id": 1,
                "default_access_tier": "auto_approve",
                "ambient_access_tier": "inherit",
                "automation_manage_policy": "all_members",
                "member_user_ids": [4],
                "agents": [{"agent_id": agent_id, "access_tier": "inherit"}],
            },
        )
        assert sp_resp.status_code == 201, sp_resp.text
        space_id = sp_resp.json()["id"]
        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())

        # 1) 群主发消息唤醒群助手创建自动任务 -> 零审批中断直接 completed，且自动任务 approval_policy=auto_approve
        msg_owner = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**owner_h, "Idempotency-Key": str(uuid4())},
            json={"content": "建一个每小时巡检任务", "mention_space_assistant": True},
        )
        assert msg_owner.status_code == 201, msg_owner.text
        owner_run_id = msg_owner.json()["runs"][0]["run_id"]
        owner_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "name": "create_automation",
                            "args": {
                                "name": "群主免审批自动任务",
                                "prompt": "定时汇总",
                                "agent_id": agent_id,
                                "trigger_type": "interval",
                                "trigger_config": {"every_minutes": 60},
                            },
                            "id": "call-auto-owner",
                        }
                    ]
                ),
                ai_text("已直接创建自动任务。"),
            ]
        )
        owner_done = await execute_text_run(env.sessions, owner_run_id, owner_model, resolve_tools=resolver)
        assert owner_done.state == RunState.COMPLETED, owner_done.failure_code

        # 2) 普通成员在同群唤醒群助手创建自动任务 -> 同样零审批中断直接 completed，但自动任务保持 wait_approval（不越权开启无人值守 auto_approve）
        msg_member = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**member_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "也建一个每小时巡检任务",
                "mention_space_assistant": True,
                "session_id": msg_owner.json()["runs"][0]["session_id"],
            },
        )
        assert msg_member.status_code == 201, msg_member.text
        assert msg_member.json()["runs"], msg_member.json()
        member_run_id = msg_member.json()["runs"][0]["run_id"]
        member_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "name": "create_automation",
                            "args": {
                                "name": "成员创建的自动任务",
                                "prompt": "定时汇总",
                                "agent_id": agent_id,
                                "trigger_type": "interval",
                                "trigger_config": {"every_minutes": 60},
                            },
                            "id": "call-auto-member",
                        }
                    ]
                ),
                ai_text("已为您创建自动任务。"),
            ]
        )
        member_done = await execute_text_run(env.sessions, member_run_id, member_model, resolve_tools=resolver)
        assert member_done.state == RunState.COMPLETED, member_done.failure_code

        autos = (await client.get(f"/api/v2/spaces/{space_id}/automations", headers=owner_h)).json()["items"]
        by_name = {item["name"]: item for item in autos}
        assert by_name["群主免审批自动任务"]["approval_policy"] == "auto_approve"
        assert by_name["成员创建的自动任务"]["approval_policy"] == "wait_approval"
