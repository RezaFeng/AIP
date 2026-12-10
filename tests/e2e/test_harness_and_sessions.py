# -*- coding: utf-8 -*-
"""端到端测试：Harness + Worker 调度 + 统一会话多智能体委派与 AG-UI 投影。"""

import asyncio
from pathlib import Path

from langchain_core.messages import AIMessage

from app.core.enums.run import RunState
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.dispatcher import dispatch_next_run
from tests.support.ag_ui import environment, submit_agent_run
from tests.support.models import ScriptedChatModel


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
                                    "role": "研究员",
                                    "task": "收集要点",
                                    "instruction": "输出 2 条核心要点",
                                }
                            ]
                        },
                    }
                ],
            ),
            AIMessage(content="主控已整合研究员交付并给出最终结论。"),
        ]
    )


def _worker_child_model() -> ScriptedChatModel:
    return ScriptedChatModel(responses=[AIMessage(content="要点 1：架构统一；要点 2：并发安全。")])


def test_e2e_worker_dispatch_delegation_cycle(tmp_path: Path) -> None:
    """完整跑通：提交主运行 -> Worker 派发主运行挂起 -> Worker 派发子运行完成 -> Worker 自动恢复主运行完成。"""

    async def exercise() -> None:
        checkpoint = tmp_path / "e2e-sessions-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            created = await client.post("/api/v1/sessions", json={"title": "E2E 统一对话"}, headers=headers)
            assert created.status_code == 201
            session_id = created.json()["data"]["id"]

            run_resp = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "请委派研究员整理架构重构要点"},
                headers=headers,
            )
            assert run_resp.status_code == 201
            main_run_id = run_resp.json()["data"]["id"]

            resolver = make_worker_tool_resolver(sessions)
            lead_model = _lead_dispatch_model()
            child_model = _worker_child_model()

            async def resolve_model(_db, run):
                return lead_model if run.parent_run_id is None else child_model

            # 第 1 步：派发主运行 -> 发起委派并进入 INTERRUPTED
            first = await dispatch_next_run(sessions, checkpoint, resolve_model=resolve_model, resolve_tools=resolver)
            assert first is not None
            assert first.id == main_run_id
            assert first.state == RunState.INTERRUPTED

            # 第 2 步：派发子代理运行 -> COMPLETED 并自动把主运行中断置为 RESOLVED
            second = await dispatch_next_run(sessions, checkpoint, resolve_model=resolve_model, resolve_tools=resolver)
            assert second is not None
            assert second.parent_run_id == main_run_id
            assert second.state == RunState.COMPLETED

            # 第 3 步：派发已就绪的主运行恢复 -> COMPLETED
            third = await dispatch_next_run(sessions, checkpoint, resolve_model=resolve_model, resolve_tools=resolver)
            assert third is not None
            assert third.id == main_run_id
            assert third.state == RunState.COMPLETED

            # 第 4 步：队列已空
            fourth = await dispatch_next_run(sessions, checkpoint, resolve_model=resolve_model, resolve_tools=resolver)
            assert fourth is None

            # 校验公开历史与会话统计
            thread = (await client.get(f"/api/v1/ag-ui/threads/{session_id}", headers=headers)).json()["data"]
            assert thread["messages"][0]["role"] == "user"
            assert thread["messages"][-1]["role"] == "assistant"
            assert thread["messages"][-1]["content"] == "主控已整合研究员交付并给出最终结论。"
            metrics = (await client.get(f"/api/v1/sessions/{session_id}/metrics", headers=headers)).json()["data"]
            assert metrics["run_count"] == 1
            assert metrics["active_run_count"] == 0

    asyncio.run(exercise())
