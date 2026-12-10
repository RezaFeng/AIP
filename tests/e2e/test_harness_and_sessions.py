# -*- coding: utf-8 -*-
"""端到端测试：Harness + Worker 调度 + 统一会话多智能体委派（API v2）。"""

from pathlib import Path
from uuid import uuid4

from langchain_core.messages import AIMessage
import pytest

from app.core.enums.run import RunState
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.dispatcher import dispatch_next_run
from tests.support.ag_ui import environment, submit_agent_run
from tests.support.models import ScriptedChatModel

pytestmark = pytest.mark.e2e


def _lead_dispatch_model() -> ScriptedChatModel:
    return ScriptedChatModel(
        responses=[
            AIMessage(
                content="",
                tool_calls=[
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
                ],
            ),
            AIMessage(content="委派已完成，已整合专员结论。"),
        ]
    )


def _worker_specialist_model() -> ScriptedChatModel:
    return ScriptedChatModel(responses=[AIMessage(content="专员结论：数据无异常。")])


@pytest.mark.anyio
async def test_e2e_harness_worker_dispatch_and_delegation(tmp_path: Path):
    async with environment(tmp_path) as (sessions, client, headers):
        # 创建可委派专员智能体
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

        # 提交主会话运行
        sub = await submit_agent_run(
            client,
            "/api/v2/sessions/session/runs",
            headers=headers,
            json={"input_text": "请委派专员分析数据", "request_key": str(uuid4())},
        )
        assert sub.status_code == 201, sub.text
        parent_run_id = sub.json()["id"]

        # Worker 依次调度主运行 -> 子运行 -> 唤醒主运行完成
        lead_model = _lead_dispatch_model()
        spec_model = _worker_specialist_model()

        async def resolve_model(_db, run):
            return spec_model if run.parent_run_id else lead_model

        tool_resolver = make_worker_tool_resolver(sessions)
        checkpoint_path = tmp_path / "e2e-checkpoint.db"
        for _ in range(5):
            dispatched = await dispatch_next_run(
                sessions,
                checkpoint_path,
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
        assert len(children.json()) == 1
        assert children.json()[0]["state"] == RunState.COMPLETED
