# -*- coding: utf-8 -*-
"""原生 Pydantic AI 2.81 实时引导消息 priority / update / send-now / withdraw / queued send-now 测试。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from pydantic_ai import DeferredToolRequests, DeferredToolResults
from pydantic_ai.messages import ModelRequest
from pydantic_ai.usage import RequestUsage
import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.agent import AgentConfig
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.runtime.attempts import claim_run
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run, enqueue_run_steering, promote_run_steering
from app.services.runtime.steps import load_snapshot_messages, load_step_snapshot
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    extract_all_text,
)
from tests.support.v2 import TestUserSpec, v2_test_env


def _seed_model_and_agent(db) -> None:
    db.add(
        ProviderConnection(
            id=1, name="p", name_key="p", kind="openai_chat", base_url="http://localhost:8000/v1", creator_id=1, status=1, is_deleted=0
        )
    )
    db.add(
        ModelCatalog(
            id=1,
            provider_id=1,
            external_id="m",
            display_name="M",
            capability_overrides={"text": True, "tools": True},
            probe_status="verified",
            creator_id=1,
            published_version=1,
            status=1,
            is_deleted=0,
        )
    )
    db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))


@pytest.mark.anyio
async def test_steering_priority_update_promote_withdraw_and_queued_send_now(tmp_path: Path) -> None:
    """覆盖 steering 四条新 POST 路由及 queued 主运行同事务转 asap 引导（不递增 cancel_epoch）。"""
    async with v2_test_env(
        tmp_path,
        db_name="steer-controls.db",
        users=(TestUserSpec(id=1, username="steer-admin", role=UserRole.ADMIN),),
    ) as env:
        headers = env.auth("steer-admin")
        async with env.sessions.begin() as db:
            _seed_model_and_agent(db)
            db.add(AgentSession(id="s-ctrl", owner_id=1, agent_id=1, thread_id="t-ctrl", title="ctrl", cancel_epoch=0))
            active_run = await create_run(
                db, 1, input_text="main task", agent_id=1, model_id=1, session_id="s-ctrl", thread_id="t-ctrl",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            queued_run = await create_run(
                db, 1, input_text="请优先核查风控指标", agent_id=1, model_id=1, session_id="s-ctrl", thread_id="t-ctrl",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
                allow_thread_queue=True,
            )
            await claim_run(db, active_run.id, worker_id="w-1", lease_seconds=60)

        # 1) 入队 when_idle -> update -> send-now -> withdraw
        r1 = await env.client.post(f"/api/v2/runs/{active_run.id}/steer", json={"content": "稍后补充", "priority": "when_idle"}, headers=headers)
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["priority"] == "when_idle" and d1["pending_count"] == 1
        sid = d1["id"]

        r2 = await env.client.post(
            f"/api/v2/runs/{active_run.id}/steer/{sid}/update",
            json={"content": "更新后的补充", "priority": "when_idle"},
            headers=headers,
        )
        assert r2.status_code == 200 and r2.json()["content"] == "更新后的补充" and r2.json()["priority"] == "when_idle"

        r3 = await env.client.post(f"/api/v2/runs/{active_run.id}/steer/{sid}/send-now", headers=headers)
        assert r3.status_code == 200 and r3.json()["priority"] == "asap"

        r4 = await env.client.post(f"/api/v2/runs/{active_run.id}/steer/{sid}/withdraw", headers=headers)
        assert r4.status_code == 200 and r4.json()["withdrawn"] is True and r4.json()["pending_count"] == 0
        assert (await env.client.post(f"/api/v2/runs/{active_run.id}/steer/{sid}/withdraw", headers=headers)).status_code == 404

        # 2) queued 主运行 /send-now 同事务撤回并转 asap 引导，不触发会话 cancel_epoch 递增
        r5 = await env.client.post(f"/api/v2/runs/{queued_run.id}/send-now", headers=headers)
        assert r5.status_code == 200, r5.text
        d5 = r5.json()
        assert d5["queued_run_id"] == queued_run.id
        assert d5["target_run_id"] == active_run.id
        assert d5["cancelled_queued_run"] is True
        assert d5["steering"]["priority"] == "asap"
        assert d5["steering"]["content"] == "请优先核查风控指标"

        async with env.sessions() as db:
            q_row = await db.get(AgentRun, queued_run.id)
            a_row = await db.get(AgentRun, active_run.id)
            sess_row = await db.get(AgentSession, "s-ctrl")
            assert q_row is not None and q_row.state == RunState.CANCELLED and q_row.failure_code == "promoted_to_steering"
            assert a_row is not None and len(a_row.pending_steering_messages or []) == 1
            assert a_row.pending_steering_messages[0]["priority"] == "asap"
            assert sess_row is not None and int(sess_row.cancel_epoch or 0) == 0


@pytest.mark.anyio
async def test_native_when_idle_and_promote_delivery(tmp_path: Path) -> None:
    """实测 pydantic_ai 2.81 enqueue(when_idle) 收尾重定向及 promote_run_steering 立即注入且无重复。"""
    async with v2_test_env(
        tmp_path,
        db_name="steer-when-idle.db",
        users=(TestUserSpec(id=1, username="steer-admin", role=UserRole.ADMIN),),
    ) as env:
        async with env.sessions.begin() as db:
            _seed_model_and_agent(db)
            db.add(AgentSession(id="s-idle", owner_id=1, agent_id=1, thread_id="t-idle", title="idle"))
            run_row = await create_run(
                db, 1, input_text="start task", agent_id=1, model_id=1, session_id="s-idle", thread_id="t-idle",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            await enqueue_run_steering(db, run_row.id, 1, "空闲后再补充收尾总结", priority="when_idle")

        step_n = {"n": 0}

        async def _handler(_messages, _settings, _params):
            step_n["n"] += 1
            if step_n["n"] == 1:
                return ai_text("主回答完毕", usage=RequestUsage(input_tokens=20, output_tokens=5))
            return ai_text("补充总结完成", usage=RequestUsage(input_tokens=30, output_tokens=10))

        model = ScriptedChatModel(handler=_handler)
        completed = await execute_text_run(env.sessions, run_row.id, model)
        assert completed.state == RunState.COMPLETED
        assert completed.model_call_count == 2
        assert "空闲后再补充收尾总结" not in extract_all_text(model.seen_messages[0])
        assert "空闲后再补充收尾总结" in extract_all_text(model.seen_messages[1])
        async with env.sessions() as db:
            refreshed = await db.get(AgentRun, run_row.id)
            assert refreshed is not None and refreshed.pending_steering_messages == []

        # 验证 promote_run_steering 服务层契约（asap 立即在首轮进入且仅落盘一次）
        async with env.sessions.begin() as db:
            run_2 = await create_run(
                db, 1, input_text="task 2", agent_id=1, model_id=1,
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            _, s_entry = await enqueue_run_steering(db, run_2.id, 1, "升优立即生效", priority="when_idle")
            await promote_run_steering(db, run_2.id, 1, str(s_entry["id"]))

        model2 = ScriptedChatModel(responses=[ai_text("done", usage=RequestUsage(input_tokens=10, output_tokens=5))])
        done2 = await execute_text_run(env.sessions, run_2.id, model2)
        assert done2.state == RunState.COMPLETED
        assert done2.model_call_count == 1
        assert "升优立即生效" in extract_all_text(model2.seen_messages[0])
        async with env.sessions() as db:
            r2 = await db.get(AgentRun, run_2.id)
            assert r2 is not None and r2.pending_steering_messages == []
            assert r2.checkpoint_id is not None
            snap = await load_step_snapshot(db, r2.checkpoint_id, thread_id=r2.thread_id)
            assert snap is not None
            msgs = await load_snapshot_messages(db, snap)
            assert sum(1 for m in msgs if isinstance(m, ModelRequest) and "升优立即生效" in extract_all_text([m])) == 1


@pytest.mark.anyio
async def test_pydantic_ai_when_idle_on_deferred_pause_preserves_once() -> None:
    """直接实测 pydantic_ai 2.81 enqueue(when_idle) 在 DeferredToolRequests 暂停与恢复路径上不丢消息且不重复投递。"""
    from pydantic_ai import Agent
    from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    calls: list[list[ModelMessage]] = []

    def _fn(messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        calls.append(list(messages))
        if len(calls) == 1:
            return ModelResponse(parts=[ToolCallPart(tool_name="gate_tool", args={"x": 1}, tool_call_id="c1")])
        return ModelResponse(parts=[TextPart(content="resumed")])

    agent = Agent(FunctionModel(_fn), output_type=[str, DeferredToolRequests])

    @agent.tool_plain(requires_approval=True)
    def gate_tool(x: int) -> str:
        return f"approved:{x}"

    async with agent.iter("start") as run:
        node = run.next_node
        while not Agent.is_end_node(node):
            if Agent.is_call_tools_node(node):
                run.enqueue("暂停期间补充说明", priority="when_idle")
            node = await run.next(node)
        assert isinstance(run.result.output, DeferredToolRequests)
        paused_msgs = list(run.all_messages())
        assert run.pending_messages == []

    async with agent.iter(message_history=paused_msgs, deferred_tool_results=DeferredToolResults(approvals={"c1": True})) as run2:
        node = run2.next_node
        while not Agent.is_end_node(node):
            node = await run2.next(node)
        assert run2.result.output == "resumed"

    assert extract_all_text(calls[1]).count("暂停期间补充说明") == 1
