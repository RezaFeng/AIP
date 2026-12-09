# -*- coding: utf-8 -*-
"""验证统一中断迁移与 ask_user 策略恢复契约。"""

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
from fastapi import Response
from langchain_core.messages import AIMessage, ToolMessage
from pathlib import Path
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine
from uuid import uuid4
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.db.session import check_mapped_schema
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.models.tool import ToolExecutionLease
from app.services.harness.engine import execute_text_run
from app.services.tools.assembly import make_worker_tool_resolver
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel
from tests.support.paths import REPO_ROOT


"""验证 096 统一中断迁移、ask_user 策略恢复、并发自纠与单一工具事件契约。"""





def _fast_stream(monkeypatch) -> None:
    import app.services.sessions.protocol as session_protocol

    async def stream(*args, **kwargs):
        return Response(media_type="text/event-stream")

    monkeypatch.setattr(session_protocol, "build_run_stream", stream)


class RecordingResumeModel(ScriptedChatModel):
    """记录恢复后收到的工具结果消息，验证用户输入与纠偏提示交回模型。"""

    seen_tool_messages: list[ToolMessage] = []

    def _generate(self, messages, *args, **kwargs):
        self.seen_tool_messages.extend(msg for msg in messages if isinstance(msg, ToolMessage))
        return super()._generate(messages, *args, **kwargs)


def test_migration_096_unifies_run_interrupts_and_roundtrips(tmp_path: Path) -> None:
    """Alembic 096 将 yp_run_approval 与 waiting_for_approval 统一迁移到 yp_run_interrupt，并支持可逆回退。"""
    db_path = tmp_path / "alembic_096.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)})
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "095")
    with sqlite3.connect(db_path) as conn:
        for idx, (run_state, failure, app_state, decision, decisions, scope) in enumerate(
            [
                ("waiting_for_approval", None, "pending", None, None, "once"),
                ("completed", None, "approved", "approve", '["approve"]', "tool"),
                ("cancelled", "approval_rejected", "rejected", "stop", '["stop"]', "once"),
                ("timed_out", "approval_expired", "expired", None, None, "once"),
            ],
            start=1,
        ):
            run_id = f"run-{idx}"
            conn.execute(
                "INSERT INTO yp_agent_run (id, owner_id, thread_id, state, failure_code, checkpoint_id, version, "
                "agent_builtin_capabilities, tool_timeout_seconds, require_mcp_approval, create_time, update_time, "
                "create_timestamp, update_timestamp, is_deleted, status) "
                "VALUES (?, 1, ?, ?, ?, ?, 1, '[]', 60, 0, '2026-12-01', '2026-12-01', 1, 1, 0, 1)",
                (run_id, f"thread-{idx}", run_state, failure, f"ckpt-{idx}"),
            )
            conn.execute(
                "INSERT INTO yp_agent_run_event (run_id, sequence, protocol_version, event_type, state, failure_code, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                "VALUES (?, 1, 1, 'state', ?, ?, '2026-12-01', '2026-12-01', 1, 1, 0, 1)",
                (run_id, run_state, failure),
            )
            conn.execute(
                "INSERT INTO yp_run_approval (id, run_id, owner_id, checkpoint_id, actions, state, decision, decisions, "
                "scope, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                "VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, '2026-12-01', '2026-12-01', 1, 1, 0, 1)",
                (f"int-{idx}", run_id, f"ckpt-{idx}", json.dumps([{"name": "tool_x", "arguments_hash": "a" * 64}]), app_state, decision, decisions, scope),
            )

    migrate("upgrade", "096")

    async def verify_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_run_interrupt" in tables and "yp_run_approval" not in tables
        rows = conn.execute("SELECT id, kind, state, payload, resolution FROM yp_run_interrupt ORDER BY id").fetchall()
        assert [(r[0], r[1], r[2]) for r in rows] == [
            ("int-1", "tool_approval", "pending"),
            ("int-2", "tool_approval", "resolved"),
            ("int-3", "tool_approval", "cancelled"),
            ("int-4", "tool_approval", "expired"),
        ]
        assert json.loads(rows[1][3]) == {"actions": [{"name": "tool_x", "arguments_hash": "a" * 64}]}
        assert json.loads(rows[1][4]) == {"decision": "approve", "decisions": ["approve"], "scope": "tool"}
        run_states = conn.execute("SELECT id, state, failure_code FROM yp_agent_run ORDER BY id").fetchall()
        assert run_states == [
            ("run-1", "interrupted", None),
            ("run-2", "completed", None),
            ("run-3", "cancelled", "interrupt_cancelled"),
            ("run-4", "timed_out", "interrupt_expired"),
        ]
        event_states = conn.execute("SELECT run_id, state, failure_code FROM yp_agent_run_event ORDER BY run_id").fetchall()
        assert event_states == run_states

    migrate("downgrade", "095")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_run_approval" in tables and "yp_run_interrupt" not in tables
        restored = conn.execute("SELECT id, state, decision, scope FROM yp_run_approval ORDER BY id").fetchall()
        assert restored == [
            ("int-1", "pending", None, "once"),
            ("int-2", "approved", "approve", "tool"),
            ("int-3", "rejected", "stop", "once"),
            ("int-4", "expired", None, "once"),
        ]
        assert conn.execute("SELECT id, state, failure_code FROM yp_agent_run ORDER BY id").fetchall() == [
            ("run-1", "waiting_for_approval", None),
            ("run-2", "completed", None),
            ("run-3", "cancelled", "approval_rejected"),
            ("run-4", "timed_out", "approval_expired"),
        ]

    migrate("upgrade", "head")
    migrate("check")
    asyncio.run(verify_schema())


def test_ask_user_interrupt_ag_ui_resume_single_tool_event_and_no_slot(tmp_path: Path, monkeypatch) -> None:
    """ask_user 持久化 graph_interrupt_id、免占执行槽、去重 TOOL_STARTED 并支持多选恢复。"""
    _fast_stream(monkeypatch)

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            sess_resp = await client.post("/api/v1/agents/1/sessions", headers=headers, json={"title": "提问测试"})
            assert sess_resp.status_code == 201, sess_resp.text
            session_id = sess_resp.json()["data"]["id"]
            ag_ui_url = "/api/v1/agents/1/ag-ui"
            submit = await client.post(
                ag_ui_url,
                headers=headers,
                json={
                    "threadId": session_id,
                    "runId": str(uuid4()),
                    "messages": [{"id": "u-1", "role": "user", "content": "帮我导出销售报表"}],
                    "forwardedProps": {"expected_session_version": 1},
                },
            )
            assert submit.status_code == 200, submit.text
            run_id = submit.headers["X-Y-Point-Run-ID"]

            first_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "ask-call-1",
                                "name": "ask_user",
                                "args": {
                                    "question": "包含哪些维度？",
                                    "options": [
                                        {"label": "区域", "description": "按省区拆分"},
                                        {"label": "品类", "description": "按产品线拆分"},
                                    ],
                                    "allow_multiple": True,
                                    "allow_custom": True,
                                },
                            }
                        ],
                    )
                ]
            )
            paused = await execute_text_run(
                sessions,
                run_id,
                first_model,
                tmp_path / "ckpt.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert paused.state == RunState.INTERRUPTED, paused.failure_code
            assert paused.tool_call_count == 0

            async with sessions() as db:
                stored_interrupt = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id))
                assert stored_interrupt is not None
                assert stored_interrupt.graph_interrupt_id
                assert await db.scalar(select(func.count()).select_from(ToolExecutionLease)) == 0

            int_resp = await client.get(f"/api/v1/runs/{run_id}/interrupt", headers=headers)
            assert int_resp.status_code == 200, int_resp.text
            interrupt = int_resp.json()["data"]
            assert interrupt["kind"] == InterruptKind.USER_QUESTION
            assert interrupt["state"] == InterruptState.PENDING
            assert interrupt["allowed_scopes"] == ["once"]
            assert interrupt["payload"]["question"]["question"] == "包含哪些维度？"
            assert [opt["label"] for opt in interrupt["payload"]["question"]["options"]] == ["区域", "品类"]

            snap_resp = await client.get(f"/api/v1/runs/{run_id}/ag-ui/snapshot?after=0", headers=headers)
            assert snap_resp.status_code == 200, snap_resp.text
            events = [frame["event"] for frame in snap_resp.json()["data"]["events"]]
            finished = [evt for evt in events if evt.get("type") == "RUN_FINISHED"]
            assert finished
            ag_interrupt = finished[-1]["outcome"]["interrupts"][0]
            assert ag_interrupt["id"] == interrupt["id"]
            assert ag_interrupt["reason"] == "user_question"
            assert ag_interrupt["metadata"]["question"]["question"] == "包含哪些维度？"

            thread = (await client.get(f"{ag_ui_url}/threads/{session_id}", headers=headers)).json()["data"]

            def make_resume(payload: dict, resume_run_id: str | None = None) -> dict:
                return {
                    "threadId": session_id,
                    "runId": resume_run_id or str(uuid4()),
                    "messages": thread["messages"],
                    "resume": [
                        {
                            "interruptId": interrupt["id"],
                            "status": "resolved",
                            "payload": payload,
                        }
                    ],
                }

            for bad_payload in (
                {"decision": "answer", "answer": {"selected": ["不存在"]}},
                {"decision": "answer", "answer": {"selected": []}},
                {"decision": "answer", "scope": "all", "answer": {"selected": ["区域"]}},
                {"decision": "approve"},
            ):
                bad = await client.post(ag_ui_url, headers=headers, json=make_resume(bad_payload))
                assert bad.status_code == 409, (bad_payload, bad.text)

            valid_run_id = str(uuid4())
            valid_body = make_resume(
                {"decision": "answer", "answer": {"selected": ["区域", "品类"], "custom_text": "只看直营"}},
                resume_run_id=valid_run_id,
            )
            ok1 = await client.post(ag_ui_url, headers=headers, json=valid_body)
            assert ok1.status_code == 200, ok1.text
            ok2 = await client.post(ag_ui_url, headers=headers, json=valid_body)
            assert ok2.status_code == 200, ok2.text
            conflict = await client.post(
                ag_ui_url,
                headers=headers,
                json=make_resume({"decision": "answer", "answer": {"selected": ["区域"]}}),
            )
            assert conflict.status_code == 409

            resume_model = RecordingResumeModel(responses=[AIMessage(content="好的，已按区域和品类且仅限直营口径生成。")])
            resume_model.seen_tool_messages = []
            completed = await execute_text_run(
                sessions,
                run_id,
                resume_model,
                tmp_path / "ckpt.db",
                resume=True,
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert completed.state == RunState.COMPLETED, completed.failure_code
            assert completed.tool_call_count == 0
            assert any("区域" in msg.content and "品类" in msg.content and "只看直营" in msg.content for msg in resume_model.seen_tool_messages)

            async with sessions() as db:
                tool_events = (
                    await db.scalars(
                        select(AgentRunEvent)
                        .where(AgentRunEvent.run_id == run_id, AgentRunEvent.tool_name == "ask_user")
                        .order_by(AgentRunEvent.sequence)
                    )
                ).all()
                assert [evt.event_type for evt in tool_events] == [RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED]
                assert await db.scalar(select(func.count()).select_from(ToolExecutionLease)) == 0

            calls_resp = await client.get(f"/api/v1/runs/{run_id}/calls", headers=headers)
            assert calls_resp.status_code == 200, calls_resp.text
            ask_calls = [item for item in calls_resp.json()["data"] if item["name"] == "向用户确认"]
            assert len(ask_calls) == 1
            assert ask_calls[0]["status"] == "succeeded"

    asyncio.run(exercise())


def test_parallel_or_duplicate_ask_user_intercepted_and_self_corrects(tmp_path: Path, monkeypatch) -> None:
    """同一轮将 ask_user 与其他工具或第二个 ask_user 并行调用时，返回结构化错误促使模型自纠。"""
    _fast_stream(monkeypatch)

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                (await db.get(ModelCatalog, 1)).context_window = 128000
            sess_resp = await client.post("/api/v1/agents/1/sessions", headers=headers, json={"title": "并发拦截测试"})
            assert sess_resp.status_code == 201
            session_id = sess_resp.json()["data"]["id"]
            submit = await client.post(
                "/api/v1/agents/1/ag-ui",
                headers=headers,
                json={
                    "threadId": session_id,
                    "runId": str(uuid4()),
                    "messages": [{"id": "u-par", "role": "user", "content": "整理计划并问我偏好"}],
                    "forwardedProps": {"expected_session_version": 1},
                },
            )
            assert submit.status_code == 200
            run_id = submit.headers["X-Y-Point-Run-ID"]

            model = RecordingResumeModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "plan-1",
                                "name": "update_task_list",
                                "args": {"tasks": [{"id": "t1", "title": "确认口径", "status": "in_progress"}]},
                            },
                            {
                                "id": "ask-bad-1",
                                "name": "ask_user",
                                "args": {"question": "需要哪一版？", "options": [{"label": "A"}, {"label": "B"}]},
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "ask-dup-1",
                                "name": "ask_user",
                                "args": {"question": "问题一？", "options": [{"label": "是"}, {"label": "否"}]},
                            },
                            {
                                "id": "ask-dup-2",
                                "name": "ask_user",
                                "args": {"question": "问题二？", "options": [{"label": "开"}, {"label": "关"}]},
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "ask-solo",
                                "name": "ask_user",
                                "args": {"question": "请确认版本", "options": [{"label": "标准版"}, {"label": "精简版"}]},
                            }
                        ],
                    ),
                ]
            )
            model.seen_tool_messages = []
            paused = await execute_text_run(
                sessions,
                run_id,
                model,
                tmp_path / "par_ckpt.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert paused.state == RunState.INTERRUPTED, paused.failure_code
            intercepted = {m.tool_call_id: m for m in model.seen_tool_messages if m.name == "ask_user" and m.status == "error"}
            assert set(intercepted) == {"ask-bad-1", "ask-dup-1", "ask-dup-2"}
            assert all("禁止在同一轮与其他工具或第二个 ask_user 并行调用" in m.content for m in intercepted.values())

            int_data = (await client.get(f"/api/v1/runs/{run_id}/interrupt", headers=headers)).json()["data"]
            assert int_data["payload"]["question"]["question"] == "请确认版本"
            thread = (await client.get(f"/api/v1/agents/1/ag-ui/threads/{session_id}", headers=headers)).json()["data"]
            resume_resp = await client.post(
                "/api/v1/agents/1/ag-ui",
                headers=headers,
                json={
                    "threadId": session_id,
                    "runId": str(uuid4()),
                    "messages": thread["messages"],
                    "resume": [
                        {
                            "interruptId": int_data["id"],
                            "status": "resolved",
                            "payload": {"decision": "answer", "answer": {"selected": ["标准版"]}},
                        }
                    ],
                },
            )
            assert resume_resp.status_code == 200, resume_resp.text

            final_model = RecordingResumeModel(responses=[AIMessage(content="已按标准版继续处理。")])
            final_model.seen_tool_messages = []
            done = await execute_text_run(
                sessions,
                run_id,
                final_model,
                tmp_path / "par_ckpt.db",
                resume=True,
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert done.state == RunState.COMPLETED, done.failure_code
            assert any("标准版" in m.content for m in final_model.seen_tool_messages if m.name == "ask_user" and m.status != "error")

    asyncio.run(exercise())


def test_ask_user_stop_and_workspace_interrupt_endpoint(tmp_path: Path, monkeypatch) -> None:
    """ask_user 支持 stop 终止任务并写 interrupt_cancelled，工作区 /interrupt 支持提交回答。"""
    _fast_stream(monkeypatch)

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            stop_sess_resp = await client.post("/api/v1/agents/1/sessions", headers=headers, json={"title": "取消测试"})
            assert stop_sess_resp.status_code == 201, stop_sess_resp.text
            stop_session_id = stop_sess_resp.json()["data"]["id"]
            ag_ui_url = "/api/v1/agents/1/ag-ui"
            submit = await client.post(
                ag_ui_url,
                headers=headers,
                json={
                    "threadId": stop_session_id,
                    "runId": str(uuid4()),
                    "messages": [{"id": "u-stop", "role": "user", "content": "生成报表"}],
                    "forwardedProps": {"expected_session_version": 1},
                },
            )
            assert submit.status_code == 200
            stop_run_id = submit.headers["X-Y-Point-Run-ID"]
            paused_stop = await execute_text_run(
                sessions,
                stop_run_id,
                ScriptedChatModel(
                    responses=[
                        AIMessage(
                            content="",
                            tool_calls=[
                                {
                                    "id": "ask-stop-1",
                                    "name": "ask_user",
                                    "args": {
                                        "question": "确认范围？",
                                        "options": [{"label": "全量"}, {"label": "增量"}],
                                    },
                                }
                            ],
                        )
                    ]
                ),
                tmp_path / "ckpt.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert paused_stop.state == RunState.INTERRUPTED
            stop_interrupt = (await client.get(f"/api/v1/runs/{stop_run_id}/interrupt", headers=headers)).json()["data"]
            stop_thread = (await client.get(f"{ag_ui_url}/threads/{stop_session_id}", headers=headers)).json()["data"]
            stopped = await client.post(
                ag_ui_url,
                headers=headers,
                json={
                    "threadId": stop_session_id,
                    "runId": str(uuid4()),
                    "messages": stop_thread["messages"],
                    "resume": [
                        {
                            "interruptId": stop_interrupt["id"],
                            "status": "resolved",
                            "payload": {"decision": "stop"},
                        }
                    ],
                },
            )
            assert stopped.status_code == 200, stopped.text
            async with sessions() as db:
                cancelled_run = await db.get(AgentRun, stop_run_id)
                assert cancelled_run.state == RunState.CANCELLED
                assert cancelled_run.failure_code == "interrupt_cancelled"

            tid = str(uuid4())
            assert (await client.post("/api/v1/orchestration/threads", headers=headers, json={"id": tid})).status_code == 201
            dispatch = await client.post(
                f"/api/v1/orchestration/threads/{tid}/dispatch",
                headers=headers,
                json={
                    "mode": "manual",
                    "agent_id": 1,
                    "expected_version": 1,
                    "request_id": str(uuid4()),
                    "message": "导出数据",
                },
            )
            assert dispatch.status_code == 201, dispatch.text
            ws_run_id = (await client.get(f"/api/v1/orchestration/threads/{tid}", headers=headers)).json()["data"]["turns"][0]["run_id"]
            ws_paused = await execute_text_run(
                sessions,
                ws_run_id,
                ScriptedChatModel(
                    responses=[
                        AIMessage(
                            content="",
                            tool_calls=[
                                {
                                    "id": "ask-ws-1",
                                    "name": "ask_user",
                                    "args": {
                                        "question": "选择文件格式",
                                        "options": [{"label": "Excel"}, {"label": "PDF"}],
                                    },
                                }
                            ],
                        )
                    ]
                ),
                tmp_path / "ckpt.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert ws_paused.state == RunState.INTERRUPTED
            ws_interrupt = (await client.get(f"/api/v1/runs/{ws_run_id}/interrupt", headers=headers)).json()["data"]
            ans_resp = await client.post(
                f"/api/v1/orchestration/threads/{tid}/runs/{ws_run_id}/interrupt",
                headers=headers,
                json={
                    "interrupt_id": ws_interrupt["id"],
                    "decision": "answer",
                    "answer": {"selected": ["PDF"]},
                },
            )
            assert ans_resp.status_code == 200, ans_resp.text
            ws_model = RecordingResumeModel(responses=[AIMessage(content="已按 PDF 格式导出完成。")])
            ws_model.seen_tool_messages = []
            ws_done = await execute_text_run(
                sessions,
                ws_run_id,
                ws_model,
                tmp_path / "ckpt.db",
                resume=True,
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert ws_done.state == RunState.COMPLETED, ws_done.failure_code
            assert any("PDF" in msg.content for msg in ws_model.seen_tool_messages)

    asyncio.run(exercise())
