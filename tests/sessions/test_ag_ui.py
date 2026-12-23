# -*- coding: utf-8 -*-
"""标准 AG-UI 1.0 协议帧（经 Pydantic AI AGUIEventStream + V2 原生 SSE）与官方 JSON Schema 校验测试。"""

import json
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from app.core.enums.run import InterruptKind, RunState
from app.core.security import build_execution_principal_from_run
from app.models.run import AgentRun
from app.services.auth.approvals import build_action_binding_payload
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import attempt_from_run
from app.services.runtime.attempts import replay_ag_ui_frames
from app.services.sessions import protocol as session_protocol
from tests.support.ag_ui import VALIDATOR, _submission_stream, environment, validate_frames
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, make_test_tool, resolved_toolset


@pytest.mark.anyio
async def test_v2_session_run_emits_schema_valid_ag_ui_1_0_frames(tmp_path: Path):
    """验证原生 V2 提交与执行全链路产出标准 AG-UI 1.0 帧（思考/工具/正文/终态），且旧 /ag-ui 路由与定制投影已清理。"""
    async with environment(tmp_path) as (sessions, client, headers):
        # 已删除的独立 AG-UI 兼容端点不再挂载
        assert (await client.get("/api/v2/protocols/ag-ui/capabilities", headers=headers)).status_code == 404
        assert (await client.get("/api/v2/ag-ui/capabilities", headers=headers)).status_code == 404

        # 1. 原生 SSE 提交（Accept: text/event-stream）返回 X-Agent-Run-ID
        with patch.object(session_protocol, "build_run_stream", _submission_stream):
            submitted = await client.post(
                "/api/v2/sessions/session/runs",
                headers={**headers, "Idempotency-Key": str(uuid4()), "Accept": "text/event-stream"},
                json={"input_text": "请调用工具并回答 AG-UI 测试"},
            )
        assert submitted.status_code == 200, submitted.text
        run_id = submitted.headers["X-Agent-Run-ID"]

        # 2. 真实执行一轮含思考、工具调用与最终回答的 Run
        async def fetch_metric(code: str) -> str:
            return f"metric:{code}=42"

        metric_tool = make_test_tool("fetch_metric", fetch_metric)

        async def resolve_tools(_db, _run):
            return resolved_toolset([metric_tool])

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [{"id": "call-metric-1", "name": "fetch_metric", "args": {"code": "mrr"}}],
                    thinking="先拉取 MRR 指标。",
                ),
                ai_text("你好，AG-UI！当前指标为 42。", thinking="已获得指标，组织最终答复。"),
            ]
        )
        completed = await execute_text_run(sessions, run_id, model, resolve_tools=resolve_tools)
        assert completed.state == RunState.COMPLETED, completed.failure_code

        # 3. 持久化标准 AG-UI 1.0 帧通过官方冻结 JSON Schema 校验，且工具活动通过标准 ACTIVITY_SNAPSHOT(agent.tool_activity) 输出
        async with sessions() as db:
            run = await db.get(AgentRun, run_id)
            assert run is not None and run.state == RunState.COMPLETED
            frames = await replay_ag_ui_frames(db, run_id)
            events = validate_frames(frames)

        types = [ev["type"] for ev in events]
        assert types[0] == "RUN_STARTED"
        assert "REASONING_MESSAGE_CONTENT" in types
        assert "TOOL_CALL_START" in types
        assert "TOOL_CALL_RESULT" in types
        assert "TEXT_MESSAGE_CONTENT" in types
        assert types[-1] == "RUN_FINISHED"
        assert events[-1]["outcome"] == {"type": "success"}
        activity_events = [ev for ev in events if ev["type"] == "ACTIVITY_SNAPSHOT"]
        assert activity_events
        assert any(
            ev["activityType"] == "agent.tool_activity"
            and ev["messageId"] == "tool-activity:call-metric-1"
            and ev["replace"] is True
            and ev["content"]["toolName"] == "fetch_metric"
            for ev in activity_events
        )
        assert any(ev["type"] == "TEXT_MESSAGE_CONTENT" and "你好，AG-UI！" in ev.get("delta", "") for ev in events)

        # 4. GET /api/v2/runs/{run_id}/stream 线输出的标准协议帧同样通过官方 Schema 校验
        stream_resp = await client.get(f"/api/v2/runs/{run_id}/stream", headers=headers)
        assert stream_resp.status_code == 200
        proto_events = [json.loads(line[6:]) for line in stream_resp.text.splitlines() if line.startswith("data: ")]
        ag_ui_only = [ev for ev in proto_events if isinstance(ev, dict) and "type" in ev]
        assert ag_ui_only
        for ev in ag_ui_only:
            VALIDATOR.validate(ev)
        assert ag_ui_only[-1]["type"] == "RUN_FINISHED"


@pytest.mark.anyio
async def test_ag_ui_1_0_interrupt_resume_and_cancel_frames_validate_against_schema(tmp_path: Path):
    """验证 tool_approval 中断->批准恢复与 user_question 中断->停止取消全链路产出合法 AG-UI 1.0 帧。"""
    async with environment(tmp_path) as (sessions, client, headers):
        # 1. tool_approval 中断（基于 call_id）-> 批准恢复 -> 成功终态
        r1 = await client.post(
            "/api/v2/sessions/session/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "执行需要审批的操作"},
        )
        assert r1.status_code == 201, r1.text
        run1_id = r1.json()["id"]

        executed: list[str] = []

        async def dangerous_action(target: str) -> str:
            executed.append(target)
            return f"done:{target}"

        approval_tool = make_test_tool("dangerous_action", dangerous_action, requires_approval=True)

        async def resolve_tools(_db, _run):
            return resolved_toolset([approval_tool])

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "call-approve-1", "name": "dangerous_action", "args": {"target": "prod"}}]),
                ai_text("审批通过并已执行完毕。"),
            ]
        )
        paused = await execute_text_run(sessions, run1_id, model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        assert executed == []

        async with sessions() as db:
            mid_events = validate_frames(await replay_ag_ui_frames(db, run1_id))
        assert mid_events[-1]["type"] == "RUN_FINISHED"
        assert mid_events[-1]["outcome"]["type"] == "interrupt"
        intr = mid_events[-1]["outcome"]["interrupts"][0]
        assert intr["reason"] == InterruptKind.TOOL_APPROVAL.value
        assert intr["toolCallId"] == "call-approve-1"
        assert intr["metadata"]["allowed_scopes"] == ["once"]

        # 通过 /interrupts/{id}/resolve 按 call_id 逐项批准并恢复执行
        interrupts = (await client.get(f"/api/v2/runs/{run1_id}/interrupts?state=pending", headers=headers)).json()
        assert len(interrupts) == 1
        assert intr["metadata"]["allowed_scopes"] == interrupts[0]["allowed_scopes"]
        iid = interrupts[0]["id"]
        assert interrupts[0]["payload"]["actions"][0]["call_id"] == "call-approve-1"
        resolved = await client.post(
            f"/api/v2/runs/{run1_id}/interrupts/{iid}/resolve",
            headers=headers,
            json={
                "kind": "tool_approval",
                "decision": "resolve",
                "decisions": [{"call_id": "call-approve-1", "decision": "approve"}],
                "scope": "once",
            },
        )
        assert resolved.status_code == 200, resolved.text

        resumed = await execute_text_run(sessions, run1_id, model, resolve_tools=resolve_tools, resume=True)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        assert executed == ["prod"]

        async with sessions() as db:
            final_events = validate_frames(await replay_ag_ui_frames(db, run1_id))
        assert final_events[-1]["type"] == "RUN_FINISHED"
        assert final_events[-1]["outcome"] == {"type": "success"}

        # 2. user_question 中断 -> 用户选择 stop -> 发出合法 cancelled 终态帧
        r2 = await client.post(
            "/api/v2/sessions/session/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "询问后取消"},
        )
        assert r2.status_code == 201
        run2_id = r2.json()["id"]
        async with sessions.begin() as db:
            claimed = await claim_run(db, run2_id)
            assert claimed.lease_token is not None
            q_intr = await persist_interrupt(
                db,
                run2_id,
                attempt_from_run(claimed),
                "cp-q-1",
                InterruptKind.USER_QUESTION,
                {"question": "是否继续执行", "options": [{"label": "是"}, {"label": "否"}]},
            )
            q_iid = q_intr.id

        stop_resp = await client.post(
            f"/api/v2/runs/{run2_id}/interrupts/{q_iid}/resolve",
            headers=headers,
            json={"kind": "user_question", "decision": "stop"},
        )
        assert stop_resp.status_code == 200, stop_resp.text

        async with sessions() as db:
            cancel_events = validate_frames(await replay_ag_ui_frames(db, run2_id))
        assert cancel_events[-1]["type"] == "RUN_FINISHED"
        assert cancel_events[-1]["outcome"] == {"type": "cancelled"}


@pytest.mark.anyio
async def test_build_ag_ui_interrupt_and_sse_emit_allowed_scopes(tmp_path: Path):
    """[Audit P1-3] 验证 build_ag_ui_interrupt 与 SSE 审批中断帧元数据完整携带 allowed_scopes（与 GET /interrupts 对齐）。"""
    from app.core.enums.tool import SessionApprovalScope, ToolEffect
    from app.core.settings import RunRuntimeSettings
    from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
    from app.models.run import RunInterrupt
    from app.services.mcp.bindings import compute_mcp_schema_hash, mcp_model_tool_name
    from app.services.runtime.streaming.ag_ui import build_ag_ui_interrupt

    # 1. 纯单元：显式传入、payload 回退与默认 ["once"] 兜底
    sample_intr = RunInterrupt(
        id="intr-1",
        run_id="run-1",
        owner_id=1,
        checkpoint_id="cp-1",
        kind=InterruptKind.TOOL_APPROVAL,
        payload={"actions": [{"name": "mcp_write", "call_id": "c-1"}]},
    )
    explicit = build_ag_ui_interrupt(
        sample_intr,
        allowed_scopes=[SessionApprovalScope.ONCE.value, SessionApprovalScope.TOOL.value, SessionApprovalScope.ALL.value],
    )
    assert explicit.metadata is not None
    assert explicit.metadata["allowed_scopes"] == ["once", "tool", "all"]

    fallback_once = build_ag_ui_interrupt(sample_intr)
    assert fallback_once.metadata is not None
    assert fallback_once.metadata["allowed_scopes"] == ["once"]

    sample_intr_with_payload = RunInterrupt(
        id="intr-2",
        run_id="run-1",
        owner_id=1,
        checkpoint_id="cp-1",
        kind=InterruptKind.TOOL_APPROVAL,
        payload={"actions": [{"name": "mcp_write", "call_id": "c-2"}], "allowed_scopes": ["once", "tool"]},
    )
    from_payload = build_ag_ui_interrupt(sample_intr_with_payload)
    assert from_payload.metadata is not None
    assert from_payload.metadata["allowed_scopes"] == ["once", "tool"]

    # 2. 端到端 SSE 持久化帧：MCP 写工具在允许会话放行与 session_allow_all=True 时，SSE 帧与 /interrupts 均返回全部 3 个 scope
    async with environment(tmp_path) as (sessions, client, headers):
        r = await client.post(
            "/api/v2/sessions/session/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "触发 MCP 写工具审批"},
        )
        assert r.status_code == 201, r.text
        run_id = r.json()["id"]

        async with sessions.begin() as db:
            conn = McpConnection(
                owner_id=1,
                name="agui-mcp",
                config={"url": "https://mcp.example/v1", "transport": "streamable_http", "auth_type": "none"},
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            ct = McpConnectionTool(
                connection_id=conn.id,
                remote_name="create_ticket",
                description="create ticket",
                input_schema={"type": "object", "properties": {}},
                effect=ToolEffect.WRITE,
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(ct)
            await db.flush()
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None
            db.add(
                RunMcpTool(
                    run_id=run_id,
                    connection_id=conn.id,
                    connection_tool_id=ct.id,
                    remote_name="create_ticket",
                    display_name="mcp_create_ticket",
                    description="create ticket",
                    input_schema_hash=compute_mcp_schema_hash(ct.input_schema),
                    effect=ToolEffect.WRITE,
                    requires_approval=True,
                    status=1,
                    is_deleted=0,
                )
            )
            await db.flush()
            mcp_tool_name = mcp_model_tool_name(conn.id, "create_ticket")
            await persist_interrupt(
                db,
                run_id,
                attempt_from_run(claimed),
                "cp-mcp-1",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "name": mcp_tool_name,
                            "call_id": "call-mcp-1",
                            "connection_id": conn.id,
                            "remote_name": "create_ticket",
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed),
                                args={},
                                tool_name=mcp_tool_name,
                            ),
                        }
                    ]
                },
                run_settings=RunRuntimeSettings(session_allow_all=True, force_tool_approval=False),
            )

        # 1) 持久化 AG-UI 帧包含全部 allowed_scopes，并与 /interrupts 返回一致
        async with sessions() as db:
            persisted_events = validate_frames(await replay_ag_ui_frames(db, run_id))
        assert persisted_events[-1]["type"] == "RUN_FINISHED"
        assert persisted_events[-1]["outcome"]["interrupts"][0]["metadata"]["allowed_scopes"] == ["once", "tool", "all"]

        # 2) 中断通过 stop 收束至终态后，经 GET /runs/{id}/stream 全量重放验证 SSE 线输出帧同样携带 allowed_scopes
        pending_list = (await client.get(f"/api/v2/runs/{run_id}/interrupts?state=pending", headers=headers)).json()
        assert len(pending_list) == 1
        iid = pending_list[0]["id"]
        stop_resp = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{iid}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "stop"},
        )
        assert stop_resp.status_code == 200, stop_resp.text

        stream_resp = await client.get(f"/api/v2/runs/{run_id}/stream", headers=headers)
        assert stream_resp.status_code == 200
        ag_ui_events = [json.loads(line[6:]) for line in stream_resp.text.splitlines() if line.startswith("data: ")]
        interrupt_finished = [
            ev
            for ev in ag_ui_events
            if isinstance(ev, dict) and ev.get("type") == "RUN_FINISHED" and isinstance(ev.get("outcome"), dict) and ev["outcome"].get("type") == "interrupt"
        ]
        assert interrupt_finished
        VALIDATOR.validate(interrupt_finished[0])
        assert interrupt_finished[0]["outcome"]["interrupts"][0]["metadata"]["allowed_scopes"] == [
            "once",
            "tool",
            "all",
        ]
