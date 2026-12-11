# -*- coding: utf-8 -*-
"""对外 AG-UI 1.0 协议适配器 v2 测试：/api/v2/protocols/ag-ui/* 端点与官方 JSON Schema 校验。"""

from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from app.core.enums.run import InterruptKind, RunCallKind, RunEventType, RunState
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.services.runs.events import append_text_delta
from app.services.runs.lifecycle import claim_run, complete_run
from app.services.runs.streaming.ag_ui import RunProjection, load_projection
from app.services.sessions import protocol as ag_ui_protocol
from tests.support.ag_ui import _submission_stream, environment, validate_frames


@pytest.mark.anyio
async def test_ag_ui_protocol_capabilities_submit_thread_and_snapshot(tmp_path: Path):
    async with environment(tmp_path) as (sessions, client, headers):
        # 1. Capabilities
        caps = await client.get("/api/v2/protocols/ag-ui/capabilities", headers=headers)
        assert caps.status_code == 200
        assert caps.json()["protocolVersion"] == "1.0"

        # 2. Thread history
        thread = await client.get("/api/v2/protocols/ag-ui/threads/session", headers=headers)
        assert thread.status_code == 200
        assert thread.json()["threadId"] == "session"

        # 3. AG-UI POST /protocols/ag-ui/runs 提交并校验官方 Schema
        req_run_id = str(uuid4())
        body = {
            "threadId": "session",
            "runId": req_run_id,
            "messages": [{"id": str(uuid4()), "role": "user", "content": "测试 AG-UI v2"}],
            "tools": [],
            "context": [],
            "state": {},
            "forwardedProps": {},
        }
        with patch.object(ag_ui_protocol, "build_run_stream", _submission_stream):
            submitted = await client.post("/api/v2/protocols/ag-ui/runs", headers=headers, json=body)
        assert submitted.status_code == 200, submitted.text
        run_id = submitted.headers["X-Y-Point-Run-ID"]

        # 4. 推进 Run 产生事件并验证 AG-UI 1.0 官方 JSON Schema 与 snapshot 端点
        async with sessions.begin() as db:
            run = await db.get(AgentRun, run_id)
            assert run is not None
            lease = await claim_run(db, run_id)
            assert lease is not None
            await append_text_delta(db, run_id, lease.lease_token, "你好，AG-UI！")
            await complete_run(db, run_id, lease.lease_token, final_text="你好，AG-UI！")

        async with sessions() as db:
            run = await db.get(AgentRun, run_id)
            assert run is not None and run.state == RunState.COMPLETED
            _, frames = await load_projection(db, run)
            validate_frames(frames)

        snap = await client.get(f"/api/v2/protocols/ag-ui/runs/{run_id}/snapshot", headers=headers)
        assert snap.status_code == 200
        payload = snap.json()
        assert payload["run"]["id"] == run_id
        assert payload["run"]["state"] == "completed"
        assert any(
            ev.get("event", {}).get("type") == "TEXT_MESSAGE_CONTENT" and "你好，AG-UI！" in str(ev.get("event", {}).get("delta", ""))
            for ev in payload["events"]
        )


def test_ag_ui_projection_keeps_in_flight_tools_running_across_interrupts_and_settles_on_cancel():
    """验证 delegation 与 user_question 中断期间工具保持 running（不误标 interrupted），恢复后自然成功，中断后取消则收敛为 interrupted。"""
    base = shanghai_now(naive=True)

    # 1. delegation 中断 -> 保持 running -> 恢复后完成为 succeeded
    delegation_run = AgentRun(id=str(uuid4()), owner_id=1, session_id="s-deleg", thread_id="t-deleg", state=RunState.RUNNING)
    proj = RunProjection(delegation_run)
    call_id = str(uuid4())
    frames: list[dict] = []
    for seq, ev in enumerate(
        [
            AgentRunEvent(
                run_id=delegation_run.id,
                sequence=1,
                event_type=RunEventType.STATE,
                state=RunState.RUNNING,
                create_time=base,
            ),
            AgentRunEvent(
                run_id=delegation_run.id,
                sequence=2,
                event_type=RunEventType.TOOL_STARTED,
                state=RunState.RUNNING,
                tool_call_id=call_id,
                tool_name="delegate_to_agent",
                details={"call_kind": RunCallKind.TOOL.value, "display_name": "委派子代理"},
                create_time=base + timedelta(seconds=1),
            ),
            AgentRunEvent(
                run_id=delegation_run.id,
                sequence=3,
                event_type=RunEventType.STATE,
                state=RunState.INTERRUPTED,
                details={
                    "kind": InterruptKind.DELEGATION.value,
                    "interrupt_id": "int-deleg-1",
                    "child_run_ids": ["child-1"],
                },
                create_time=base + timedelta(seconds=2),
            ),
        ],
        start=1,
    ):
        assert ev.sequence == seq
        frames.extend(proj.feed(ev))

    mid_events = validate_frames(frames)
    call_snapshots_mid = [
        e["content"]
        for e in mid_events
        if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"
    ]
    assert len(call_snapshots_mid) == 1
    assert call_snapshots_mid[0]["status"] == "running"
    assert "finishedAt" not in call_snapshots_mid[0]
    started_at = call_snapshots_mid[0]["startedAt"]

    # 恢复运行并完成工具调用 -> 平滑流转至 succeeded 且保留原始 startedAt
    for ev in (
        AgentRunEvent(
            run_id=delegation_run.id,
            sequence=4,
            event_type=RunEventType.STATE,
            state=RunState.RUNNING,
            create_time=base + timedelta(seconds=5),
        ),
        AgentRunEvent(
            run_id=delegation_run.id,
            sequence=5,
            event_type=RunEventType.TOOL_COMPLETED,
            state=RunState.RUNNING,
            tool_call_id=call_id,
            tool_name="delegate_to_agent",
            details={"call_kind": RunCallKind.TOOL.value, "display_name": "委派子代理"},
            create_time=base + timedelta(seconds=6),
        ),
    ):
        frames.extend(proj.feed(ev))

    all_events = validate_frames(frames)
    call_snapshots = [
        e["content"]
        for e in all_events
        if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"
    ]
    assert [snap["status"] for snap in call_snapshots] == ["running", "succeeded"]
    assert call_snapshots[-1]["startedAt"] == started_at
    assert call_snapshots[-1]["finishedAt"] > started_at

    # 2. user_question 中断 -> 保持 running -> 若用户在中断态直接取消则收敛为 interrupted 并输出 cancelled 终态
    q_run = AgentRun(id=str(uuid4()), owner_id=1, session_id="s-q", thread_id="t-q", state=RunState.RUNNING)
    q_proj = RunProjection(q_run)
    q_call_id = str(uuid4())
    q_frames: list[dict] = []
    for ev in (
        AgentRunEvent(
            run_id=q_run.id,
            sequence=1,
            event_type=RunEventType.STATE,
            state=RunState.RUNNING,
            create_time=base,
        ),
        AgentRunEvent(
            run_id=q_run.id,
            sequence=2,
            event_type=RunEventType.TOOL_STARTED,
            state=RunState.RUNNING,
            tool_call_id=q_call_id,
            tool_name="ask_user_question",
            details={"call_kind": RunCallKind.TOOL.value, "display_name": "向用户提问"},
            create_time=base + timedelta(seconds=1),
        ),
        AgentRunEvent(
            run_id=q_run.id,
            sequence=3,
            event_type=RunEventType.STATE,
            state=RunState.INTERRUPTED,
            details={
                "kind": InterruptKind.USER_QUESTION.value,
                "interrupt_id": "int-q-1",
                "question": {"question": "请选择环境"},
            },
            create_time=base + timedelta(seconds=2),
        ),
    ):
        q_frames.extend(q_proj.feed(ev))

    q_mid_calls = [
        e["content"]
        for e in validate_frames(q_frames)
        if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"
    ]
    assert [snap["status"] for snap in q_mid_calls] == ["running"]

    q_frames.extend(
        q_proj.feed(
            AgentRunEvent(
                run_id=q_run.id,
                sequence=4,
                event_type=RunEventType.STATE,
                state=RunState.CANCELLED,
                create_time=base + timedelta(seconds=4),
            )
        )
    )
    q_final_events = validate_frames(q_frames)
    q_final_calls = [
        e["content"]
        for e in q_final_events
        if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"
    ]
    assert [snap["status"] for snap in q_final_calls] == ["running", "interrupted"]
    assert q_final_events[-1]["type"] == "RUN_FINISHED"
    assert q_final_events[-1]["outcome"] == {"type": "cancelled"}
