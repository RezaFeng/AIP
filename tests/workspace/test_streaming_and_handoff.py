# -*- coding: utf-8 -*-
"""验证工作区多成员事件复用流与按模型窗口缩放的交接预算。"""

import asyncio
import json
from datetime import timedelta
from langchain_core.messages import AIMessage
from sqlalchemy import delete, select
from uuid import uuid4
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.security import make_stream_ticket, make_workspace_stream_ticket
from app.models.agent import AgentConfig, AgentShare
from app.models.auth import Admin, AuthSession
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch, WorkspaceThread, WorkspaceThreadEvent
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.dispatcher import dispatch_next_run
from app.services.workspace.handoff import workspace_handoff_documents
from app.services.workspace.orchestrator import DELEGATE_TO_AGENT_TOOL
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel


# ── test_workspace_stream ──

def parse_sse_blocks(text: str) -> list[dict]:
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
    thread_id = str(uuid4())
    url = "/api/v1/workspace/threads"
    response = await client.post(url, headers=headers, json={"id": thread_id})
    assert response.status_code == 201, response.text
    return f"{url}/{thread_id}", thread_id


def test_workspace_stream_ticket_isolation_and_idle_close(tmp_path):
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


def test_workspace_stream_multiplexes_lead_and_delegated_runs_by_cursor(tmp_path):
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

            lead_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "del-stream-1",
                                "name": DELEGATE_TO_AGENT_TOOL,
                                "args": {
                                    "tasks": [
                                        {"agent_id": 1, "task": "查销售", "instruction": "查询销售额"},
                                        {"agent_id": 2, "task": "查成本", "instruction": "查询成本"},
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(content="综合完成：销售 100，成本 40。"),
                ]
            )
            member_models = {
                1: ScriptedChatModel(responses=[AIMessage(content="销售 100")]),
                2: ScriptedChatModel(responses=[AIMessage(content="成本 40")]),
            }

            async def resolve_model(_db, run: AgentRun):
                return lead_model if run.agent_id is None else member_models[run.agent_id]

            cp_path = tmp_path / "cp.db"
            resolver = make_worker_tool_resolver(sessions)
            for _ in range(4):
                res = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
                assert res is not None

            snap = (await client.get(url, headers=headers)).json()["data"]
            assert len(snap["turns"]) == 3
            lead_id = next(t["run_id"] for t in snap["turns"] if t["agent_id"] is None)
            run1_id = next(t["run_id"] for t in snap["turns"] if t["agent_id"] == 1)
            run2_id = next(t["run_id"] for t in snap["turns"] if t["agent_id"] == 2)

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
                assert "turn_dispatched" in types
                assert "delegation_resolved" in types
                assert "coordination_completed" in types

            invalid_id = await client.get(url + "/stream", headers={**headers, "Last-Event-ID": "bad-format"})
            assert invalid_id.status_code == 400
            too_far = await client.get(url + "/stream", headers=headers, params={"after": 999999})
            assert too_far.status_code == 400

            full_resp = await client.get(url + "/stream", headers=headers)
            assert full_resp.status_code == 200
            events = parse_sse_blocks(full_resp.text)
            ws_events = [ev for ev in events if ev["event"] == "workspace.event"]
            run_frames = [ev for ev in events if ev["event"] == "workspace.run_frame"]
            assert [ev["data"]["sequence"] for ev in ws_events] == list(range(1, len(ws_events) + 1))
            assert {frame["data"]["run_id"] for frame in run_frames} == {lead_id, run1_id, run2_id}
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
            lead_max_seq = max(f["data"]["sequence"] for f in run_frames if f["data"]["run_id"] == lead_id)
            r1_max_seq = max(f["data"]["sequence"] for f in run_frames if f["data"]["run_id"] == run1_id)
            r2_cut_seq = 1
            resumed_resp = await client.get(
                url + "/stream",
                headers={**headers, "Last-Event-ID": f"{thread_id}:{cut_ws_seq}"},
                params={"run_cursors": json.dumps({lead_id: lead_max_seq, run1_id: r1_max_seq, run2_id: r2_cut_seq})},
            )
            assert resumed_resp.status_code == 200
            resumed_events = parse_sse_blocks(resumed_resp.text)
            resumed_ws = [ev for ev in resumed_events if ev["event"] == "workspace.event"]
            assert all(ev["data"]["sequence"] > cut_ws_seq for ev in resumed_ws)
            resumed_frames = [ev for ev in resumed_events if ev["event"] == "workspace.run_frame"]
            assert all(f["data"]["run_id"] == run2_id and f["data"]["sequence"] > r2_cut_seq for f in resumed_frames)
            assert resumed_events[-1]["event"] == "workspace.idle"

    asyncio.run(exercise())


def test_workspace_stream_revocation_hides_unshared_member_frames(tmp_path):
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
            lead_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "del-revoke-1",
                                "name": DELEGATE_TO_AGENT_TOOL,
                                "args": {
                                    "tasks": [
                                        {"agent_id": 1, "task": "查销售", "instruction": "查销售"},
                                        {"agent_id": 2, "task": "查财务", "instruction": "查财务"},
                                    ]
                                },
                            }
                        ],
                    )
                ]
            )
            resolver = make_worker_tool_resolver(sessions)
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                lead_id = dispatch.fallback_run_id

            paused = await dispatch_next_run(
                sessions,
                tmp_path / "cp-rev.db",
                resolve_model=lambda _db, _run: asyncio.sleep(0, result=lead_model),
                resolve_tools=resolver,
            )
            assert paused is not None and paused.id == lead_id and paused.state == RunState.INTERRUPTED

            snap = (await client.get(url, headers=headers)).json()["data"]
            shared_run_id = next(t["run_id"] for t in snap["turns"] if t["agent_id"] == 2)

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
            assert "turn_dispatched" in ws_types
            assert "turn_cancelled" in ws_types
            assert "thread_updated" in ws_types
            revoked_frames = [
                ev
                for ev in events
                if ev["event"] == "workspace.run_frame" and ev["data"]["run_id"] == shared_run_id
            ]
            assert revoked_frames == []
            assert events[-1]["event"] == "workspace.idle"

    asyncio.run(exercise())


# ── test_workspace_handoff_budget ──

async def _seed_chain(sessions, *, text_len: int, context_window: int | None) -> tuple[str, str, str, str]:
    """创建包含两步前序与目标运行的顺序协作链，并返回 (target_run_id, step1_id, step2_id, foreign_id)。"""
    thread_id = str(uuid4())
    r1, r2, r3, foreign_run = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    s1, s2, s3, s_foreign = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    async with sessions.begin() as db:
        model = await db.get(ModelCatalog, 1)
        model.context_window = context_window
        db.add(AgentConfig(id=2, owner_id=2, name="外部分析", default_model_id=1, system_prompt=""))
        db.add(AgentShare(agent_id=2, user_id=1))
        for sid, rid, aid, step, pred, srcs, content in (
            (s1, r1, 1, 1, None, None, "A" * 500 + "\n\n第一句结论。" + ("中间详述内容。" * text_len) + "\n\n最终结论段S1。"),
            (s2, r2, 2, 2, r1, None, "B" * 500 + "\n\n第二句结论。" + ("二步详述内容。" * text_len) + "\n\n最终结论段S2。"),
            (s3, r3, 1, 3, r2, [r1], None),
            (s_foreign, foreign_run, 2, None, None, None, "未授权或无关交付"),
        ):
            db.add(
                AgentSession(
                    id=sid,
                    owner_id=1,
                    agent_id=aid,
                    workspace_thread_id=thread_id if rid != foreign_run else str(uuid4()),
                    workspace_turn=1,
                    thread_id=str(uuid4()),
                    title=f"步骤-{step}",
                    model_id=1,
                ),
            )
            db.add(
                AgentRun(
                    id=rid,
                    owner_id=1,
                    agent_id=aid,
                    session_id=sid,
                    thread_id=str(uuid4()),
                    model_id=1,
                    state=RunState.COMPLETED if content is not None else RunState.RUNNING,
                    workspace_step=step,
                    workspace_predecessor_id=pred,
                    workspace_source_ids=srcs,
                ),
            )
            if content is not None:
                db.add(
                    AgentRunMessage(
                        run_id=rid,
                        owner_id=1,
                        role=MessageRole.ASSISTANT,
                        content=content,
                    ),
                )
    return r3, r1, r2, foreign_run


def test_handoff_budget_scales_with_model_window_and_matches_resume_path(tmp_path) -> None:
    """大窗口模型允许完整内联较长交付，小窗口按优先级折叠并保留头尾；首次与续跑路径逻辑一致。"""

    async def exercise() -> None:
        large_dir = tmp_path / "large"
        large_dir.mkdir(parents=True, exist_ok=True)
        async with environment(large_dir) as (sessions, _client, _headers):
            r3, _r1, _r2, _ = await _seed_chain(sessions, text_len=800, context_window=128000)
            async with sessions() as db:
                run = await db.get(AgentRun, r3)
                docs_first = await workspace_handoff_documents(db, run)
            assert len(docs_first) == 2
            assert all(not doc.truncated for doc in docs_first)
            assert "最终结论段S1" in docs_first[0].content
            assert "最终结论段S2" in docs_first[1].content

        small_dir = tmp_path / "small"
        small_dir.mkdir(parents=True, exist_ok=True)
        async with environment(small_dir) as (sessions, _client, _headers):
            r3, r1, r2, _ = await _seed_chain(sessions, text_len=800, context_window=8192)
            async with sessions() as db:
                run = await db.get(AgentRun, r3)
                docs_first = await workspace_handoff_documents(db, run)
            assert len(docs_first) == 2
            assert any(doc.truncated for doc in docs_first)
            assert docs_first[1].content.endswith("最终结论段S2。")
            assert "read_workspace_delivery" in docs_first[0].content or "read_workspace_delivery" in docs_first[1].content

            async with sessions.begin() as db:
                resumed = await db.get(AgentRun, r3)
                resumed.workspace_predecessor_id = None
                resumed.workspace_source_ids = [r1, r2]
                await db.flush()
                docs_resumed = await workspace_handoff_documents(db, resumed)
            assert [doc.content for doc in docs_resumed] == [doc.content for doc in docs_first]
            assert [doc.truncated for doc in docs_resumed] == [doc.truncated for doc in docs_first]

    asyncio.run(exercise())


def test_read_workspace_delivery_tool_paginates_and_enforces_scope_and_acl(tmp_path) -> None:
    """内置 read_workspace_delivery 支持按偏移分页读取完整交付并拒绝未授权或越界 run_id。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _client, _headers):
            r3, r1, _r2, foreign_run = await _seed_chain(sessions, text_len=600, context_window=8192)
            async with sessions.begin() as db:
                run = await db.get(AgentRun, r3)
                run.lease_token = "lease-r3"
                run.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
                expected_full = await db.scalar(
                    select(AgentRunMessage.content).where(AgentRunMessage.run_id == r1, AgentRunMessage.role == MessageRole.ASSISTANT),
                )

            resolver = make_worker_tool_resolver(sessions)
            async with sessions() as db:
                run = await db.get(AgentRun, r3)
                resolved = await resolver(db, run)
            by_name = {tool.name: tool for tool in resolved.tools}
            assert "read_workspace_delivery" in by_name
            reader = by_name["read_workspace_delivery"]

            first_chunk = json.loads(await reader.ainvoke({"run_id": r1, "offset": 0, "limit": 2000}))
            assert first_chunk["run_id"] == r1
            assert first_chunk["has_more"] is True
            assert first_chunk["next_offset"] == 2000
            second_chunk = json.loads(await reader.ainvoke({"run_id": r1, "offset": first_chunk["next_offset"], "limit": 8000}))
            assert second_chunk["has_more"] is False
            assert first_chunk["content"] + second_chunk["content"] == expected_full

            out_of_scope = await reader.ainvoke({"run_id": foreign_run, "offset": 0, "limit": 100})
            assert "不可读取" in out_of_scope or "无权" in out_of_scope or "不可用" in out_of_scope

            async with sessions.begin() as db:
                await db.execute(delete(AgentShare).where(AgentShare.agent_id == 2, AgentShare.user_id == 1))
            revoked = await reader.ainvoke({"run_id": r1, "offset": 0, "limit": 100})
            assert "不可读取" in revoked or "无权" in revoked or "不可用" in revoked

    asyncio.run(exercise())
