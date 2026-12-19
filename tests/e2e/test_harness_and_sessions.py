# -*- coding: utf-8 -*-
"""端到端测试：Harness + Worker 调度 + 多智能体委派 + RunStepSnapshot 步骤分叉 + call_id 工具审批 + 标准 AG-UI 1.0 流。"""

import json
from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.run import RunState
from app.services.runtime.streaming.ag_ui import load_ag_ui_frames
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.worker.executor import dispatch_next_run
from tests.support.ag_ui import VALIDATOR, environment, submit_agent_run, validate_frames
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    make_test_tool,
    resolved_toolset,
)

pytestmark = pytest.mark.e2e


def _lead_dispatch_model() -> ScriptedChatModel:
    return ScriptedChatModel(
        responses=[
            ai_tool_calls(
                [
                    {
                        "id": "call-e2e-del",
                        "name": "delegate_to_agent",
                        "args": {
                            "tasks": [
                                {
                                    "agent_id": 2,
                                    "task": "分析这段测试数据并给出结论",
                                    "instruction": "请核对测试样本并输出一句话结论。",
                                }
                            ]
                        },
                    }
                ]
            ),
            ai_text("委派已完成，已整合专员结论。"),
        ]
    )


def _worker_specialist_model() -> ScriptedChatModel:
    return ScriptedChatModel(responses=[ai_text("专员结论：数据无异常。")])


@pytest.mark.anyio
async def test_e2e_harness_worker_dispatch_delegation_and_step_fork(tmp_path: Path):
    """完整 E2E：Worker 调度主/子委派 -> AG-UI 1.0 帧校验 -> RunStepSnapshot 步骤分叉 -> 分叉会话继续调度。"""
    async with environment(tmp_path) as (sessions, client, headers):
        # 1. 创建可委派专员智能体
        spec = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "数据分析专员",
                "system_prompt": "你是数据分析专员",
                "default_model_id": 1,
                "enabled": True,
                "delegation_card": {
                    "delegation_mode": "auto_routable",
                    "when_to_use": "需要分析数据时",
                    "workspace_mode": "shared",
                },
            },
        )
        assert spec.status_code == 201, spec.text

        # 2. 提交主会话运行并通过 Worker 依次调度主运行 -> 子运行 -> 唤醒主运行完成
        sub = await submit_agent_run(
            client,
            "/api/v2/sessions/session/runs",
            headers=headers,
            json={"input_text": "请委派专员分析数据", "request_key": str(uuid4())},
        )
        assert sub.status_code == 201, sub.text
        parent_run_id = sub.json()["id"]

        lead_model = _lead_dispatch_model()
        spec_model = _worker_specialist_model()

        async def resolve_model(_db, run):
            return spec_model if run.parent_run_id else lead_model

        tool_resolver = make_worker_tool_resolver(sessions)
        for _ in range(5):
            dispatched = await dispatch_next_run(
                sessions,
                resolve_model=resolve_model,
                resolve_tools=tool_resolver,
            )
            if not dispatched:
                break

        detail = await client.get(f"/api/v2/runs/{parent_run_id}", headers=headers)
        assert detail.status_code == 200
        assert detail.json()["state"] == RunState.COMPLETED
        children = await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)
        assert children.status_code == 200
        child_items = children.json()
        assert len(child_items) == 1
        assert child_items[0]["state"] == RunState.COMPLETED

        # 3. 主/子运行持久化的标准 AG-UI 1.0 事件帧均通过官方 JSON Schema 校验
        async with sessions() as db:
            parent_events = validate_frames(await load_ag_ui_frames(db, parent_run_id))
            child_events = validate_frames(await load_ag_ui_frames(db, child_items[0]["id"]))
        assert parent_events[-1]["type"] == "RUN_FINISHED"
        assert parent_events[-1]["outcome"] == {"type": "success"}
        assert child_events[-1]["type"] == "RUN_FINISHED"
        assert child_events[-1]["outcome"] == {"type": "success"}

        # 4. 读取 RunStepSnapshot 步骤快照并从终态步骤分叉新会话，继续在 Worker 上执行新轮次
        steps_resp = await client.get(f"/api/v2/runs/{parent_run_id}/steps", headers=headers)
        assert steps_resp.status_code == 200, steps_resp.text
        steps = steps_resp.json()["steps"]
        assert steps and steps[-1]["forkable"] is True

        fork_resp = await client.post(
            f"/api/v2/runs/{parent_run_id}/steps/{steps[-1]['id']}/fork",
            headers={**headers, "Idempotency-Key": str(uuid4())},
        )
        assert fork_resp.status_code == 201, fork_resp.text
        forked_sid = fork_resp.json()["id"]

        follow_sub = await submit_agent_run(
            client,
            f"/api/v2/sessions/{forked_sid}/runs",
            headers=headers,
            json={"input_text": "请基于专员结论继续追问细节", "request_key": str(uuid4())},
        )
        assert follow_sub.status_code == 201, follow_sub.text
        fork_run_id = follow_sub.json()["id"]

        fork_model = ScriptedChatModel(responses=[ai_text("已在分叉会话中给出补充细节。")])

        async def resolve_fork_model(_db, _run):
            return fork_model

        assert await dispatch_next_run(sessions, resolve_model=resolve_fork_model, resolve_tools=tool_resolver)
        assert (await client.get(f"/api/v2/runs/{fork_run_id}", headers=headers)).json()["state"] == RunState.COMPLETED
        assert "专员结论：数据无异常" in extract_all_text(fork_model.seen_messages[0])


@pytest.mark.anyio
async def test_e2e_tool_approval_call_id_resume_ag_ui_stream_and_eval_sample(tmp_path: Path):
    """完整 E2E：Worker 触发 call_id 工具审批中断 -> API 逐项批准恢复 -> SSE 校验 AG-UI 1.0 -> 提取无脱敏评测样本。"""
    async with environment(tmp_path) as (sessions, client, headers):
        executed: list[str] = []

        async def deploy_release(env_name: str) -> str:
            executed.append(env_name)
            return f"deployed:{env_name}"

        deploy_tool = make_test_tool("deploy_release", deploy_release, requires_approval=True)

        async def resolve_tools(_db, _run):
            return resolved_toolset([deploy_tool])

        question = "请部署至 staging 并通知 ops@example.com"
        final_answer = "已完成 staging 部署并记录通知邮箱 ops@example.com。"
        sub = await submit_agent_run(
            client,
            "/api/v2/sessions/session/runs",
            headers=headers,
            json={"input_text": question, "request_key": str(uuid4())},
        )
        assert sub.status_code == 201, sub.text
        run_id = sub.json()["id"]

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [{"id": "call-e2e-approve", "name": "deploy_release", "args": {"env_name": "staging"}}],
                    thinking="需要人工审批后执行部署。",
                ),
                ai_text(final_answer),
            ]
        )

        async def resolve_approval_model(_db, _run):
            return model

        # 1. Worker 首次调度命中审批中断
        assert await dispatch_next_run(sessions, resolve_model=resolve_approval_model, resolve_tools=resolve_tools)
        assert executed == []
        mid_detail = (await client.get(f"/api/v2/runs/{run_id}", headers=headers)).json()
        assert mid_detail["state"] == RunState.INTERRUPTED
        assert mid_detail["interrupt_kind"] == "tool_approval"
        iid = mid_detail["pending_interrupt_id"]
        assert iid

        # 2. 按 call_id 提交逐项审批批准
        intr_detail = (await client.get(f"/api/v2/runs/{run_id}/interrupts/{iid}", headers=headers)).json()
        assert intr_detail["payload"]["actions"][0]["call_id"] == "call-e2e-approve"
        resolve_resp = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{iid}/resolve",
            headers=headers,
            json={
                "kind": "tool_approval",
                "decision": "resolve",
                "decisions": [{"call_id": "call-e2e-approve", "decision": "approve"}],
                "scope": "once",
            },
        )
        assert resolve_resp.status_code == 200, resolve_resp.text

        # 3. Worker 恢复执行并完成
        assert await dispatch_next_run(sessions, resolve_model=resolve_approval_model, resolve_tools=resolve_tools)
        assert executed == ["staging"]
        assert (await client.get(f"/api/v2/runs/{run_id}", headers=headers)).json()["state"] == RunState.COMPLETED

        # 4. SSE 流完整输出标准 AG-UI 1.0 协议帧（含中断与最终成功终结）并通过官方 JSON Schema 校验
        stream_resp = await client.get(f"/api/v2/runs/{run_id}/stream", headers=headers)
        assert stream_resp.status_code == 200
        ag_ui_events = [
            payload
            for line in stream_resp.text.splitlines()
            if line.startswith("data: ")
            and isinstance((payload := json.loads(line[6:])), dict)
            and "type" in payload
        ]
        assert ag_ui_events
        for ev in ag_ui_events:
            VALIDATOR.validate(ev)
        assert any(ev["type"] == "RUN_FINISHED" and ev.get("outcome", {}).get("type") == "interrupt" for ev in ag_ui_events)
        assert ag_ui_events[-1]["type"] == "RUN_FINISHED"
        assert ag_ui_events[-1]["outcome"] == {"type": "success"}

        # 5. 提取无脱敏评测样本
        sample_resp = await client.post(f"/api/v2/runs/{run_id}/to-evaluation-sample", headers=headers)
        assert sample_resp.status_code == 200, sample_resp.text
        sample = sample_resp.json()
        assert sample["question"] == question
        assert sample["reference_answer"] == final_answer
        assert "ops@example.com" in sample["reference_answer"]
