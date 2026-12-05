# -*- coding: utf-8 -*-

"""验证工作区统一 /dispatch 提交、统一审批以及 /workspace/threads/{id}/ag-ui 下线。"""

import asyncio
from uuid import uuid4

from langchain_core.messages import AIMessage
from sqlalchemy import func, select

from app.core.config import get_config
from app.core.enums.run import RunState
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.models.agent_share import AgentShare
from app.models.workspace_thread import WorkspaceDispatch, WorkspaceTurnBudget
from app.services.run_executor import execute_text_run
from tests.test_ag_ui import environment
from tests.test_knowledge import KnowledgeModel


async def create_thread(client, headers) -> tuple[str, str]:
    """创建测试用工作区主对话并返回路前缀与 ID。"""
    thread_id = str(uuid4())
    url = "/api/v1/workspace/threads"
    response = await client.post(url, headers=headers, json={"id": thread_id})
    assert response.status_code == 201, response.text
    return f"{url}/{thread_id}", thread_id


def test_unified_manual_dispatch_idempotency_validation_and_handoff(tmp_path):
    """验证 manual 模式经 /dispatch 统一派发、幂等、参数校验与前序交付继承。"""

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=2, name="他人禁用成员", default_model_id=1, enabled=True))
                db.add(AgentConfig(id=3, owner_id=1, name="停用成员", default_model_id=1, enabled=False))
                db.add(AgentConfig(id=4, owner_id=1, name="协作成员二", default_model_id=1, enabled=True))

            url, thread_id = await create_thread(client, headers)
            assert (await client.post(url + "/ag-ui", headers=headers, json={})).status_code == 404

            invalid_cases = [
                {"mode": "manual", "request_id": str(uuid4()), "expected_version": 1, "message": "缺少成员"},
                {"mode": "auto", "agent_id": 1, "request_id": str(uuid4()), "expected_version": 1, "message": "多余成员"},
                {
                    "mode": "collaborate",
                    "agent_id": 1,
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "协作带指定成员",
                },
                {
                    "mode": "manual",
                    "agent_id": 1,
                    "member_ids": [1, 4],
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "指定带范围",
                },
                {
                    "mode": "manual",
                    "agent_id": 1,
                    "consult_all": True,
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "指定带征询",
                },
                {
                    "mode": "manual",
                    "agent_id": 1,
                    "resume_turn": 1,
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "指定带续跑",
                },
            ]
            for payload in invalid_cases:
                resp = await client.post(url + "/dispatch", headers=headers, json=payload)
                assert resp.status_code == 409, (payload, resp.text)

            unshared = {
                "mode": "manual",
                "agent_id": 2,
                "request_id": str(uuid4()),
                "expected_version": 1,
                "message": "越权指定",
            }
            assert (await client.post(url + "/dispatch", headers=headers, json=unshared)).status_code == 404

            disabled = {
                "mode": "manual",
                "agent_id": 3,
                "request_id": str(uuid4()),
                "expected_version": 1,
                "message": "指定已停用成员",
            }
            assert (await client.post(url + "/dispatch", headers=headers, json=disabled)).status_code == 409

            first_req = {
                "mode": "manual",
                "agent_id": 1,
                "request_id": str(uuid4()),
                "expected_version": 1,
                "message": "分析本月销售异常",
            }
            created = await client.post(url + "/dispatch", headers=headers, json=first_req)
            assert created.status_code == 201, created.text
            assert created.json()["data"]["turn"] == 1

            replay = await client.post(url + "/dispatch", headers=headers, json=first_req)
            assert replay.status_code == 200, replay.text
            assert replay.json()["data"]["turn"] == 1

            conflict_msg = dict(first_req, message="改了内容")
            assert (await client.post(url + "/dispatch", headers=headers, json=conflict_msg)).status_code == 409

            conflict_agent = dict(first_req, agent_id=4)
            assert (await client.post(url + "/dispatch", headers=headers, json=conflict_agent)).status_code == 409

            stale = dict(first_req, request_id=str(uuid4()), expected_version=1)
            assert (await client.post(url + "/dispatch", headers=headers, json=stale)).status_code == 409

            snapshot = (await client.get(url, headers=headers)).json()["data"]
            assert snapshot["version"] == 2
            (turn1,) = snapshot["turns"]
            assert turn1["mode"] == "manual" and turn1["agent_id"] == 1
            first_run_id = turn1["run_id"]

            first_exec = await execute_text_run(
                sessions,
                first_run_id,
                KnowledgeModel(responses=[AIMessage(content="首轮交付")]),
                tmp_path / "checkpoint.db",
            )
            assert first_exec.state == RunState.COMPLETED, first_exec.failure_code
            async with sessions() as db:
                assert await db.scalar(select(func.count()).select_from(AgentRun)) == 1
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                assert dispatch is not None and dispatch.mode == "manual"
                assert dispatch.routing["reason_type"] == "manual"
                assert dispatch.routing["agent_ids"] == [1]
                budget = await db.get(WorkspaceTurnBudget, (thread_id, 1))
                assert budget is not None

            second_req = {
                "mode": "manual",
                "agent_id": 1,
                "request_id": str(uuid4()),
                "expected_version": 2,
                "message": "基于上次数据补充汇总",
            }
            second_resp = await client.post(url + "/dispatch", headers=headers, json=second_req)
            assert second_resp.status_code == 201, second_resp.text
            assert second_resp.json()["data"]["turn"] == 2

            snapshot2 = (await client.get(url, headers=headers)).json()["data"]
            assert [item["turn"] for item in snapshot2["turns"]] == [1, 2]
            second_run_id = snapshot2["turns"][1]["run_id"]
            async with sessions() as db:
                run2 = await db.get(AgentRun, second_run_id)
                assert run2 is not None and run2.workspace_source_ids == [first_run_id]

            second_exec = await execute_text_run(
                sessions,
                second_run_id,
                KnowledgeModel(responses=[AIMessage(content="补充完成")]),
                tmp_path / "checkpoint.db",
            )
            assert second_exec.state == RunState.COMPLETED, second_exec.failure_code

            async with sessions.begin() as db:
                (await db.get(AgentConfig, 4)).owner_id = 2
                db.add(AgentShare(agent_id=4, user_id=1))
            shared_resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={"mode": "manual", "agent_id": 4, "request_id": str(uuid4()), "expected_version": 3, "message": "让成员四接手"},
            )
            assert shared_resp.status_code == 201, shared_resp.text

    asyncio.run(exercise())


def test_unified_workspace_approval_supports_member_runs(tmp_path, monkeypatch):
    """验证工作区统一审批接口同时覆盖成员 Run 与跨主对话隔离。"""
    monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "files"))

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            upload = await client.post(
                "/api/v1/artifacts/uploads",
                headers=headers,
                files=[("files", ("note.txt", b"member secret", "text/plain"))],
            )
            assert upload.status_code == 201, upload.text
            artifact_id = upload.json()["data"][0]["id"]

            url, _ = await create_thread(client, headers)
            other_url, _ = await create_thread(client, headers)

            dispatched = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "manual",
                    "agent_id": 1,
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "artifact_ids": [artifact_id],
                    "message": "读取成员附件",
                },
            )
            assert dispatched.status_code == 201, dispatched.text
            snapshot = (await client.get(url, headers=headers)).json()["data"]
            (turn,) = snapshot["turns"]
            run_id = turn["run_id"]
            assert turn["session_id"] is not None

            from langchain_core.tools import tool as lc_tool

            @lc_tool
            async def protected_read(artifact_id: str) -> str:
                """受审批保护的成员读取工具。"""
                return f"read:{artifact_id}"

            async def tools(_db, _current_run):
                """提供受审批保护的测试工具。"""
                return [protected_read], {"protected_read": True}

            call = {"name": "protected_read", "args": {"artifact_id": artifact_id}, "id": str(uuid4())}
            model = KnowledgeModel(responses=[AIMessage(content="", tool_calls=[call]), AIMessage(content="读取完成")])
            checkpoint = tmp_path / "checkpoint.db"

            run = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=tools)
            assert run.state == RunState.WAITING_FOR_APPROVAL, run.failure_code

            approval = (await client.get(f"/api/v1/runs/{run_id}/approval", headers=headers)).json()["data"]
            payload = {"approval_id": approval["id"], "decision": "approve", "scope": "once"}
            assert (await client.post(other_url + f"/runs/{run_id}/approval", headers=headers, json=payload)).status_code == 404
            assert (await client.post(url + f"/runs/{run_id}/approval", headers=headers, json=payload)).status_code == 200

            resumed = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=tools, resume=True)
            assert resumed.state == RunState.COMPLETED, resumed.failure_code
            assert resumed.tool_call_count == 1

    asyncio.run(exercise())
