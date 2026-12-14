# -*- coding: utf-8 -*-
"""协作空间统一工作区编排、群助手幕后子代理（审批冒泡/交付物归档/AMBIENT 只读锁）与专职受控转交回归测试。"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunState, RunTriggerSource
from app.core.enums.space import SpaceAgentAccessTier
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.models.space import CollabSpace
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, complete_run
from app.services.runs.streaming.bus import LiveStreamSubscription, current_stream_tail
from app.services.spaces.hooks import (
    _space_delegation_roster_provider,
    _space_delegation_target_resolver,
    _space_interrupt_persisted_listener,
    _space_run_state_listener,
)
from app.services.spaces.service import ensure_space_assistant_agent
from app.services.spaces.streaming import drain_space_events, space_stream_key
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.queue import DatabaseRunQueue
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.anyio
async def test_space_assistant_subagent_tree_approval_bubbling_and_deliverable_archival(tmp_path: Path) -> None:
    """验证群助手幂等补齐 subagent_delegation、子代理审批冒泡与置顶排序、SSE parent_run_id 及子代理交付物自动归档闭环。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-subagent-tree-approval.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={
                    "name": "数据研究员",
                    "description": "负责深入数据检索与报告产出",
                    "system_prompt": "你是数据研究员",
                    "default_model_id": 1,
                    "visibility": "public",
                },
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "群助手子代理与审批冒泡群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [
                        {
                            "agent_id": spec_id,
                            "access_tier": SpaceAgentAccessTier.CONTROLLED_WRITE.value,
                        }
                    ],
                },
            )
        ).json()["id"]

        # 1) 验证老空间群助手缺少 subagent_delegation 时 ensure_space_assistant_agent 自动幂等补齐
        async with env.sessions.begin() as db:
            space = await db.get(CollabSpace, space_id)
            assert space is not None
            await db.execute(
                update(AgentConfig)
                .where(AgentConfig.space_id == space_id)
                .values(builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value])
            )
            await db.flush()
            healed = await ensure_space_assistant_agent(db, space)
            assert BuiltinCapability.SUBAGENT_DELEGATION.value in (healed.builtin_capabilities or [])

        # 2) 发起群助手任务并委派幕后专职子代理
        m1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请委派数据研究员做一份深度分析并汇总", "mention_space_assistant": True},
        )
        assert m1.status_code == 201, m1.text
        parent_run_id = m1.json()["runs"][0]["run_id"]

        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())
        paused_parent = await execute_text_run(
            env.sessions,
            parent_run_id,
            ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
                            {
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {
                                            "agent_id": spec_id,
                                            "task": "分析华东负荷走势",
                                            "instruction": "统计近 7 天峰谷差并产出正式报告",
                                        }
                                    ],
                                    "background": False,
                                },
                                "id": "del-1",
                            }
                        ]
                    ),
                ]
            ),
            resolve_tools=resolver,
        )
        assert paused_parent.state == RunState.INTERRUPTED, paused_parent.failure_code

        async with env.sessions() as db:
            children = list(
                (
                    await db.scalars(
                        select(AgentRun).where(
                            AgentRun.parent_run_id == parent_run_id,
                            AgentRun.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert len(children) == 1
            child_run_id = children[0].id
            assert children[0].space_id == space_id

        # 3) 再建一个更新的顶层运行（RUNNING）用于验证待审批子代理冒泡把父卡片提至 Rank 0
        m2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "另一个常规并行提问", "mention_agent_ids": [spec_id]},
        )
        assert m2.status_code == 201, m2.text
        newer_run_id = m2.json()["runs"][0]["run_id"]
        async with env.sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.id == newer_run_id).values(state=RunState.RUNNING))

        # 4) 模拟子代理挂起在 TOOL_APPROVAL 中断，验证空间红点、任务树冒泡置顶与 SSE parent_run_id
        stream_key = space_stream_key(space_id)
        tail = await current_stream_tail(stream_key, redis_enabled=False)
        async with LiveStreamSubscription({stream_key: tail}, redis_enabled=False) as sub:
            async with env.sessions.begin() as db:
                child_run = await db.get(AgentRun, child_run_id)
                assert child_run is not None
                child_run.state = RunState.INTERRUPTED
                interrupt = RunInterrupt(
                    id=str(uuid4()),
                    run_id=child_run_id,
                    owner_id=child_run.owner_id,
                    checkpoint_id=str(uuid4()),
                    kind=InterruptKind.TOOL_APPROVAL,
                    state=InterruptState.PENDING,
                    payload={"tool_name": "external_write"},
                    is_deleted=0,
                    status=1,
                )
                db.add(interrupt)
                await db.flush()
                await _space_interrupt_persisted_listener(db, interrupt)
                await _space_run_state_listener(db, child_run, RunState.INTERRUPTED, child_run.update_time)
            async with env.sessions() as db:
                await drain_space_events(db, redis_enabled=False)

            sse_entries = await sub.read(timeout=1.0)
            payloads = [entry.get("payload") or {} for _k, entry in sse_entries]
            assert any(p.get("run_id") == child_run_id and p.get("parent_run_id") == parent_run_id for p in payloads)

        # 空间侧栏红点必须包含子代理待审批中断
        space_detail = (await client.get(f"/api/v2/spaces/{space_id}", headers=alice_h)).json()
        assert space_detail["pending_approval_count"] == 1

        # 空间任务面板必须嵌套 children，且因含待人工处置子代理将父任务卡片提至 Rank 0（排在更新的 RUNNING 任务前）
        runs_panel = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=alice_h)).json()
        assert len(runs_panel) >= 2
        assert runs_panel[0]["run_id"] == parent_run_id
        assert runs_panel[0]["run_kind"] == "main"
        assert len(runs_panel[0]["children"]) == 1
        child_card = runs_panel[0]["children"][0]
        assert child_card["run_id"] == child_run_id
        assert child_card["parent_run_id"] == parent_run_id
        assert child_card["run_kind"] == "subagent"
        assert child_card["interrupt_kind"] == "tool_approval"
        assert child_card["can_current_user_approve"] is True

        # 5) 模拟子代理完成并产出 READY 交付物，随后父群助手完成输出唯一终稿 -> 自动归档子代理交付物至群文件与群消息
        child_artifact_id = str(uuid4())
        async with env.sessions.begin() as db:
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.run_id == child_run_id)
                .values(state=InterruptState.RESOLVED)
            )
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == child_run_id)
                .values(state=RunState.COMPLETED)
            )
            db.add(
                Artifact(
                    id=child_artifact_id,
                    owner_id=1,
                    run_id=child_run_id,
                    filename="华东负荷深度报告.md",
                    media_type="text/markdown",
                    byte_size=1024,
                    sha256="a" * 64,
                    storage_key=f"artifacts/{child_artifact_id}.md",
                    source=ArtifactOrigin.GENERATED.value,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    state=ArtifactState.READY.value,
                    is_deleted=0,
                    status=1,
                )
            )
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == parent_run_id)
                .values(state=RunState.QUEUED, lease_token=None, active_thread_id=None)
            )
            await db.flush()
            claimed_parent = await claim_run(db, parent_run_id)
            assert claimed_parent is not None
            db.add(
                AgentRunMessage(
                    run_id=parent_run_id,
                    owner_id=1,
                    role=MessageRole.ASSISTANT,
                    content="已汇总数据研究员的幕后分析，完整报告见附件。",
                    is_deleted=0,
                    status=1,
                )
            )
            await db.flush()
            await complete_run(db, parent_run_id, claimed_parent.lease_token or "")

        # 验证群消息仅落盘父运行 1 条回复且包含子代理交付物 artifact_id，且已归档入群文件库
        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        parent_replies = [m for m in msgs if m["run_id"] == parent_run_id]
        assert len(parent_replies) == 1
        assert child_artifact_id in parent_replies[0]["artifact_ids"]
        assert not [m for m in msgs if m["run_id"] == child_run_id]

        files = (await client.get(f"/api/v2/spaces/{space_id}/files", headers=alice_h)).json()
        assert any(f["artifact_id"] == child_artifact_id and f["filename"] == "华东负荷深度报告.md" for f in files)


@pytest.mark.anyio
async def test_space_assistant_ambient_delegation_forces_readonly(tmp_path: Path) -> None:
    """验证群助手（agent_id=None）在普通触发与 AMBIENT 触发下的委派名册解析及只读锁强制收紧。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-ambient-delegation-ro.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "运维专员", "system_prompt": "你是运维专员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "AMBIENT委派只读锁测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "agents": [
                        {
                            "agent_id": spec_id,
                            "access_tier": SpaceAgentAccessTier.CONTROLLED_WRITE.value,
                        }
                    ],
                },
            )
        ).json()["id"]

        msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "排查告警", "mention_space_assistant": True},
        )
        assert msg.status_code == 201
        run_id = msg.json()["runs"][0]["run_id"]

        async with env.sessions.begin() as db:
            run = await db.get(AgentRun, run_id)
            assert run is not None
            assert run.agent_id is None

            roster = await _space_delegation_roster_provider(db, run)
            assert roster is not None and [item["id"] for item in roster] == [spec_id]

            explicit_target = await _space_delegation_target_resolver(db, run, spec_id)
            assert explicit_target is not None
            assert explicit_target.read_only_only is False

            run.trigger_source = RunTriggerSource.AMBIENT.value
            ambient_target = await _space_delegation_target_resolver(db, run, spec_id)
            assert ambient_target is not None
            assert ambient_target.read_only_only is True


@pytest.mark.anyio
async def test_space_specialist_handoff_trail_and_unified_update_queued_sse(tmp_path: Path) -> None:
    """验证协作空间专职受控转交（handoff_to_agent）轨迹展示与统一 /api/v2/runs/{id}/update-queued 广播空间 SSE。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-handoff-and-update-queued.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        agent_a_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={
                    "name": "法务顾问",
                    "description": "负责合同条款审查",
                    "system_prompt": "你是法务顾问",
                    "default_model_id": 1,
                    "visibility": "public",
                    "delegation_card": {"non_goals": "电网潮流计算与调度数据查询"},
                },
            )
        ).json()["id"]
        agent_b_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={
                    "name": "电网调度专员",
                    "description": "负责电网潮流计算与负荷查询",
                    "system_prompt": "你是电网调度专员",
                    "default_model_id": 1,
                    "visibility": "public",
                },
            )
        ).json()["id"]

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "受控转交与统一改单测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "agents": [{"agent_id": agent_a_id}, {"agent_id": agent_b_id}],
                },
            )
        ).json()["id"]

        # 1) @法务顾问 提问电网调度问题 -> 法务顾问调用 handoff_to_agent 转交给电网调度专员
        m1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请查询今日华东电网峰谷负荷", "mention_agent_ids": [agent_a_id]},
        )
        assert m1.status_code == 201, m1.text
        run_a_id = m1.json()["runs"][0]["run_id"]

        resolver = make_worker_tool_resolver(env.sessions, settings=AppSettings())
        done_a = await execute_text_run(
            env.sessions,
            run_a_id,
            ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
                            {
                                "name": "handoff_to_agent",
                                "args": {
                                    "target": f"agent:{agent_b_id}",
                                    "reason": "电网负荷查询超出法务职责范围，转交电网调度专员处理",
                                    "context_summary": "用户需要查询今日华东电网峰谷负荷",
                                },
                                "id": "ho-1",
                            }
                        ]
                    ),
                    ai_text("该诉求已转交电网调度专员继续处理。"),
                ]
            ),
            resolve_tools=resolver,
        )
        assert done_a.state == RunState.COMPLETED, done_a.failure_code

        # 查出接棒运行 B 并执行完成
        async with env.sessions() as db:
            run_b = await db.scalar(
                select(AgentRun).where(
                    AgentRun.space_id == space_id,
                    AgentRun.handoff_from_run_id == run_a_id,
                )
            )
            assert run_b is not None
            run_b_id = run_b.id
            assert run_b.agent_id == agent_b_id
            assert run_b.trigger_source == RunTriggerSource.HANDOFF.value

        done_b = await execute_text_run(
            env.sessions,
            run_b_id,
            ScriptedChatModel(responses=[ai_text("今日华东电网最高负荷 2.8 亿千瓦。")]),
            resolve_tools=resolver,
        )
        assert done_b.state == RunState.COMPLETED, done_b.failure_code

        # 验证任务面板与群聊消息气泡均携带完整转交轨迹
        runs_panel = (await client.get(f"/api/v2/spaces/{space_id}/runs", headers=alice_h)).json()
        card_b = next(item for item in runs_panel if item["run_id"] == run_b_id)
        assert card_b["handoff_from_run_id"] == run_a_id
        assert card_b["handoff_from_agent_name"] == "法务顾问"
        assert "超出法务职责" in (card_b["handoff_reason"] or "")

        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        msg_b = next(m for m in msgs if m["run_id"] == run_b_id)
        assert msg_b["payload"] is not None
        assert msg_b["payload"]["handoff_from_run_id"] == run_a_id
        assert msg_b["payload"]["handoff_from_agent_name"] == "法务顾问"
        assert "超出法务职责" in msg_b["payload"]["handoff_reason"]

        # 2) 验证旧空间专属改单路由已移除（404），统一 POST /api/v2/runs/{id}/update-queued 修改空间排队任务自动广播空间 SSE
        q1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第一条占位任务", "mention_agent_ids": [agent_b_id]},
        )
        r1 = q1.json()["runs"][0]
        claimed = await DatabaseRunQueue(env.sessions).claim_batch(4, include_approved=True)
        assert any(c.run.id == r1["run_id"] for c in claimed)

        q2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "原始排队指令", "mention_agent_ids": [agent_b_id], "session_id": r1["session_id"]},
        )
        r2 = q2.json()["runs"][0]
        assert r2["state"] == "queued"

        old_route = await client.post(
            f"/api/v2/spaces/{space_id}/runs/{r2['run_id']}/update-queued",
            headers={**alice_h, "If-Match": f'"{r2["version"]}"'},
            json={"input_text": "不应命中旧路由"},
        )
        assert old_route.status_code == 404

        stream_key = space_stream_key(space_id)
        tail = await current_stream_tail(stream_key, redis_enabled=False)
        async with LiveStreamSubscription({stream_key: tail}, redis_enabled=False) as sub:
            upd = await client.post(
                f"/api/v2/runs/{r2['run_id']}/update-queued",
                headers={**alice_h, "If-Match": f'"{r2["version"]}"'},
                json={"input_text": "统一路由修改后的排队指令"},
            )
            assert upd.status_code == 200, upd.text
            sse_entries = await sub.read(timeout=1.0)
            payloads = [entry.get("payload") or {} for _k, entry in sse_entries]
            assert any(p.get("run_id") == r2["run_id"] and p.get("updated_queued") is True for p in payloads)
