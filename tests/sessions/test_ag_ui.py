# -*- coding: utf-8 -*-
"""对外 AG-UI 1.0 协议适配器 v2 测试：/api/v2/protocols/ag-ui/* 端点与官方 JSON Schema 校验。"""

from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from app.core.enums.run import RunState
from app.models.run import AgentRun
from app.services.runs.events import append_text_delta
from app.services.runs.lifecycle import claim_run, complete_run
from app.services.runs.streaming.ag_ui import load_projection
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
