# -*- coding: utf-8 -*-

"""验证工作区领域事件持久化、票据隔离与单条多路复用 SSE 事件流。"""

import asyncio
import json
from uuid import uuid4

from langchain_core.messages import AIMessage
from sqlalchemy import select

from app.core.enums.run import RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.core.security import make_stream_ticket, make_workspace_stream_ticket
from app.models.agent import AgentConfig
from app.models.agent import AgentShare
from app.models.auth import AuthSession
from app.models.workspace import WorkspaceThread, WorkspaceThreadEvent
import app.services.workspace.coordination as workspace_coordination
import app.services.workspace.routing as workspace_routing
from app.services.runtime.executor import execute_text_run
from app.services.runtime.worker_tools import make_worker_tool_resolver
from tests.test_ag_ui import environment
from tests.test_knowledge import KnowledgeModel


def parse_sse_blocks(text: str) -> list[dict]:
    """解析完整 SSE 响应中的所有事件块，忽略注释心跳行。"""
    blocks: list[dict] = []
    current: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.rstrip("\r")
        if not line:
            if current:
                blocks.append(current)
                current = {}
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.lstrip(" ")
        if field == "data":
            current["data"] = (current["data"] + "\n" + value) if "data" in current else value
        else:
            current[field] = value
    if current:
        blocks.append(current)
    return [
        {
            "id": item.get("id"),
            "event": item.get("event", "message"),
            "data": json.loads(item["data"]) if "data" in item else None,
        }
        for item in blocks
    ]


async def create_thread(client, headers) -> tuple[str, str]:
    """创建工作区主对话并返回接口前缀与 ID。"""
    thread_id = str(uuid4())
    url = "/api/v1/workspace/threads"
    response = await client.post(url, headers=headers, json={"id": thread_id})
    assert response.status_code == 201, response.text
    return f"{url}/{thread_id}", thread_id


def test_workspace_stream_ticket_isolation_and_idle_close(tmp_path):
    """验证工作区流票据作用域隔离、非本人拒绝以及空闲对话立即闭合。"""

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            url, thread_id = await create_thread(client, headers)

            other_login = await client.post(
                "/api/v1/auth/login",
                json={"identifier": "ag-ui-other", "password": "StrongPassword123"},
            )
            foreign = {"Authorization": f"Bearer {other_login.json()['data']['access_token']}"}
            assert (await client.post(url + "/stream-ticket", headers=foreign)).status_code == 404
            assert (await client.get(url + "/stream", headers=foreign)).status_code == 404

            ticket_resp = await client.post(url + "/stream-ticket", headers=headers)
            assert ticket_resp.status_code == 200, ticket_resp.text
            assert ticket_resp.json()["data"]["expires_in"] > 0
            cookie = ticket_resp.cookies.get("yp_stream_ticket")
            assert cookie is not None

            async with sessions() as db:
                auth_session = await db.scalar(select(AuthSession).where(AuthSession.admin_id == 1))
                assert auth_session is not None
                from app.models.auth import Admin

                admin = await db.get(Admin, 1)
                wrong_run_ticket = make_stream_ticket(admin, auth_session.id, "some-run-id")
                ws_ticket = make_workspace_stream_ticket(admin, auth_session.id, thread_id)

            rejected_wrong_type = await client.get(
                url + "/stream",
                cookies={"yp_stream_ticket": wrong_run_ticket},
            )
            assert rejected_wrong_type.status_code == 401

            rejected_cross_surface = await client.get(
                "/api/v1/runs/some-run-id/stream",
                cookies={"yp_stream_ticket": ws_ticket},
            )
            assert rejected_cross_surface.status_code == 401

            idle_stream = await client.get(
                url + "/stream",
                cookies={"yp_stream_ticket": cookie},
            )
            assert idle_stream.status_code == 200
            events = parse_sse_blocks(idle_stream.text)
            assert events[-1]["event"] == "workspace.idle"
            assert events[-1]["data"]["event_seq"] == 0

            snap = (await client.get(url, headers=headers)).json()["data"]
            assert snap["event_seq"] == 0

    asyncio.run(exercise())


def test_workspace_stream_multiplexes_runs_and_replays_by_cursor(tmp_path, monkeypatch):
    """验证单条 SSE 多路复用多成员与汇总事件，并支持 Last-Event-ID 与 run_cursors 无重不漏续传。"""

    async def plan(*_args, **_kwargs):
        return workspace_routing.Decision(
            assignments=[
                workspace_routing.Assignment(agent_id=1, task="查销售"),
                workspace_routing.Assignment(agent_id=2, task="查成本"),
            ],
            question="",
        )

    class Summary:
        async def ainvoke(self, _messages):
            return AIMessage(content='{"synthesis":"综合完成。","citations":["S1-1"]}')

    monkeypatch.setattr("app.services.workspace.threads.plan_workspace_tasks", plan)
    monkeypatch.setattr(workspace_coordination, "build_chat_model", lambda *args, **kwargs: Summary())

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=1, name="成本助手", default_model_id=1))

            url, thread_id = await create_thread(client, headers)
            dispatched = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "collaborate",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "分析销售与成本",
                },
            )
            assert dispatched.status_code == 201, dispatched.text

            snap = (await client.get(url, headers=headers)).json()["data"]
            assert snap["event_seq"] >= 1
            run1_id = snap["turns"][0]["run_id"]
            run2_id = snap["turns"][1]["run_id"]

            await asyncio.gather(
                execute_text_run(sessions, run1_id, KnowledgeModel(responses=[AIMessage(content="销售 100")]), tmp_path / "cp.db"),
                execute_text_run(sessions, run2_id, KnowledgeModel(responses=[AIMessage(content="成本 40")]), tmp_path / "cp.db"),
            )
            assert await workspace_coordination.coordinate_workspace_turn(sessions)

            async with sessions() as db:
                thread = await db.get(WorkspaceThread, thread_id)
                assert thread is not None and thread.event_seq >= 4
                stored_events = list(
                    await db.scalars(
                        select(WorkspaceThreadEvent)
                        .where(WorkspaceThreadEvent.thread_id == thread_id)
                        .order_by(WorkspaceThreadEvent.sequence),
                    ),
                )
                assert [ev.sequence for ev in stored_events] == list(range(1, len(stored_events) + 1))
                types = [ev.event_type for ev in stored_events]
                assert "turn_created" in types
                assert "run_state" in types
                assert "coordination_completed" in types

            invalid_id = await client.get(
                url + "/stream",
                headers={**headers, "Last-Event-ID": "bad-format"},
            )
            assert invalid_id.status_code == 400
            too_far = await client.get(url + "/stream", headers=headers, params={"after": 999999})
            assert too_far.status_code == 400

            full_resp = await client.get(url + "/stream", headers=headers)
            assert full_resp.status_code == 200
            events = parse_sse_blocks(full_resp.text)
            ws_events = [ev for ev in events if ev["event"] == "workspace.event"]
            run_frames = [ev for ev in events if ev["event"] == "workspace.run_frame"]
            assert [ev["data"]["sequence"] for ev in ws_events] == list(range(1, len(ws_events) + 1))
            assert {frame["data"]["run_id"] for frame in run_frames} == {run1_id, run2_id}
            assert any(
                frame["data"]["event"].get("type") == "TEXT_MESSAGE_CONTENT" and "销售 100" in frame["data"]["event"].get("delta", "")
                for frame in run_frames
                if frame["data"]["run_id"] == run1_id
            )
            assert any(
                frame["data"]["event"].get("type") == "TEXT_MESSAGE_CONTENT" and "成本 40" in frame["data"]["event"].get("delta", "")
                for frame in run_frames
                if frame["data"]["run_id"] == run2_id
            )
            assert events[-1]["event"] == "workspace.idle"

            cut_ws_seq = ws_events[1]["data"]["sequence"]
            r1_max_seq = max(f["data"]["sequence"] for f in run_frames if f["data"]["run_id"] == run1_id)
            r2_cut_seq = 1
            resumed_resp = await client.get(
                url + "/stream",
                headers={**headers, "Last-Event-ID": f"{thread_id}:{cut_ws_seq}"},
                params={"run_cursors": json.dumps({run1_id: r1_max_seq, run2_id: r2_cut_seq})},
            )
            assert resumed_resp.status_code == 200
            resumed_events = parse_sse_blocks(resumed_resp.text)
            resumed_ws = [ev for ev in resumed_events if ev["event"] == "workspace.event"]
            assert all(ev["data"]["sequence"] > cut_ws_seq for ev in resumed_ws)
            resumed_frames = [ev for ev in resumed_events if ev["event"] == "workspace.run_frame"]
            assert all(f["data"]["run_id"] == run2_id and f["data"]["sequence"] > r2_cut_seq for f in resumed_frames)
            assert resumed_events[-1]["event"] == "workspace.idle"

    asyncio.run(exercise())


def test_workspace_stream_live_followup_and_revocation(tmp_path, monkeypatch):
    """验证流打开期间动态新增补证任务与共享撤权即时感知。"""

    async def plan(*_args, **_kwargs):
        return workspace_routing.Decision(
            assignments=[
                workspace_routing.Assignment(agent_id=1, task="查销售额"),
                workspace_routing.Assignment(agent_id=2, task="核对退款"),
            ],
            question="",
            allow_followup=True,
        )

    monkeypatch.setattr("app.services.workspace.threads.plan_workspace_tasks", plan)

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=2, name="财务共享", default_model_id=1))
                db.add(AgentShare(agent_id=2, user_id=1))

            url, thread_id = await create_thread(client, headers)
            created = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "collaborate",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "核对差额",
                },
            )
            assert created.status_code == 201
            snap = (await client.get(url, headers=headers)).json()["data"]
            tool_call = {
                "name": "request_workspace_evidence",
                "args": {"target_agent_id": 1, "question": "补充凭据"},
                "id": "ev-1",
            }
            for turn in snap["turns"]:
                if turn["agent_id"] == 2:
                    model = KnowledgeModel(responses=[AIMessage(content="", tool_calls=[tool_call]), AIMessage(content="等待凭据")])
                else:
                    model = KnowledgeModel(responses=[AIMessage(content="销售初查 100")])
                done = await execute_text_run(sessions, turn["run_id"], model, tmp_path / "cp.db", resolve_tools=make_worker_tool_resolver(sessions))
                assert done.state == RunState.COMPLETED, done.failure_code

            assert await workspace_coordination.coordinate_workspace_turn(sessions)
            snap_after_followup = (await client.get(url, headers=headers)).json()["data"]
            assert len(snap_after_followup["turns"]) == 4

            cancel_resp = await client.post(url + "/turns/1/cancel", headers=headers)
            assert cancel_resp.status_code == 200
            renamed = await client.put(url, headers=headers, json={"expected_version": 2, "title": "核对完成"})
            assert renamed.status_code == 200

            async with sessions.begin() as db:
                await db.delete(await db.scalar(select(AgentShare).where(AgentShare.agent_id == 2, AgentShare.user_id == 1)))

            stream_resp = await client.get(url + "/stream", headers=headers)
            assert stream_resp.status_code == 200
            events = parse_sse_blocks(stream_resp.text)
            ws_types = [ev["data"]["event_type"] for ev in events if ev["event"] == "workspace.event"]
            assert "followup_dispatched" in ws_types
            assert "turn_cancelled" in ws_types
            assert "thread_updated" in ws_types
            revoked_frames = [
                ev
                for ev in events
                if ev["event"] == "workspace.run_frame" and ev["data"]["run_id"] == next(t["run_id"] for t in snap["turns"] if t["agent_id"] == 2)
            ]
            assert revoked_frames == []
            assert events[-1]["event"] == "workspace.idle"

            async with sessions() as db:
                row = await db.scalar(
                    select(WorkspaceThreadEvent).where(WorkspaceThreadEvent.thread_id == thread_id).order_by(WorkspaceThreadEvent.sequence.desc()),
                )
                assert row is not None and row.sequence == len(ws_types)

    asyncio.run(exercise())
