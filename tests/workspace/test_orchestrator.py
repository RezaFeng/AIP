# -*- coding: utf-8 -*-
"""验证工作区多 Agent 编排、统一 /dispatch 派发与统一审批。"""

import asyncio
from hashlib import sha256
from langchain_core.messages import AIMessage
from pathlib import Path
from sqlalchemy import func, select
from uuid import uuid4
from app.core.config import get_config
from app.core.enums.run import InterruptKind, InterruptState, RunRuntimeFailureReason, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.models.agent import AgentConfig, AgentShare
from app.models.auth import AuditEvent
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.dispatcher import DatabaseRunQueue, dispatch_next_run
from app.services.workspace.hooks import register_workspace_run_hooks
from app.services.workspace.orchestrator import DELEGATE_TO_AGENT_TOOL, create_workspace_run
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel


# ── test_workspace_orchestrator ──

async def _create_thread(client, headers) -> tuple[str, str]:
    thread_id = str(uuid4())
    url = "/api/v1/workspace/threads"
    response = await client.post(url, headers=headers, json={"id": thread_id})
    assert response.status_code == 201, response.text
    return f"{url}/{thread_id}", thread_id


def test_manual_mode_dispatches_single_member_without_lead_run(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            url, thread_id = await _create_thread(client, headers)
            resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "manual",
                    "agent_id": 1,
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "生成本月概览",
                },
            )
            assert resp.status_code == 201, resp.text
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                assert dispatch is not None
                assert dispatch.fallback_run_id is None
                assert dispatch.coordination is None
                runs = list(await db.scalars(select(AgentRun)))
                assert len(runs) == 1
                assert runs[0].agent_id == 1

    asyncio.run(exercise())


def test_workflow_sequential_steps_and_dependency_failure_cascade(tmp_path: Path) -> None:
    async def exercise() -> None:
        register_workspace_run_hooks()
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=1, name="复核专员", default_model_id=1))
            created = await client.post(
                "/api/v1/workflows",
                headers=headers,
                json={
                    "name": "两步核对",
                    "steps": [
                        {"agent_id": 1, "task": "步骤一提取"},
                        {"agent_id": 2, "task": "步骤二复核"},
                    ],
                },
            )
            assert created.status_code == 201, created.text
            wf_id = created.json()["data"]["id"]
            pub = await client.post(f"/api/v1/workflows/{wf_id}/publish", headers=headers, json={"expected_version": 1})
            assert pub.status_code == 200, pub.text
            exec_resp = await client.post(
                f"/api/v1/workflows/{wf_id}/execute",
                headers=headers,
                json={"published_version": 1, "request_id": str(uuid4()), "input": "核对数据"},
            )
            assert exec_resp.status_code == 201, exec_resp.text
            thread_id = exec_resp.json()["data"]["thread_id"]
            async with sessions() as db:
                runs = list(
                    await db.scalars(
                        select(AgentRun)
                        .join(AgentSession, AgentSession.id == AgentRun.session_id)
                        .where(AgentSession.workspace_thread_id == thread_id)
                        .order_by(AgentRun.workspace_step),
                    ),
                )
            assert len(runs) == 2
            step1, step2 = runs
            assert step2.workspace_predecessor_id == step1.id
            done1 = await execute_text_run(sessions, step1.id, ScriptedChatModel(responses=[AIMessage(content="")]), tmp_path / "cp-wf.db")
            assert done1.state == RunState.FAILED
            async with sessions() as db:
                refreshed2 = await db.get(AgentRun, step2.id)
                assert refreshed2 is not None
                assert refreshed2.state == RunState.CANCELLED
                assert refreshed2.failure_code == RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED

    asyncio.run(exercise())


def test_catalog_shortcut_and_direct_lead_reply_complete_cleanly(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            url, thread_id = await _create_thread(client, headers)
            cat_resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "auto",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "有哪些可用的 Agent",
                },
            )
            assert cat_resp.status_code == 201, cat_resp.text
            snap1 = (await client.get(url, headers=headers)).json()["data"]
            assert snap1["coordination"]["1"]["catalog"]
            assert snap1["coordination"]["1"]["state"] == WorkspaceCoordination.COMPLETED

            direct_resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "auto",
                    "request_id": str(uuid4()),
                    "expected_version": 2,
                    "message": "你好，简单打个招呼",
                },
            )
            assert direct_resp.status_code == 201, direct_resp.text
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 2))
                assert dispatch is not None and dispatch.fallback_run_id is not None
                lead_id = dispatch.fallback_run_id
            done = await execute_text_run(
                sessions,
                lead_id,
                ScriptedChatModel(responses=[AIMessage(content="你好，请问有什么可以帮您？")]),
                tmp_path / "cp-direct.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert done.state == RunState.COMPLETED, done.failure_code
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 2))
                assert dispatch is not None
                assert dispatch.coordination == WorkspaceCoordination.COMPLETED
                assert dispatch.summary is not None
                assert "你好" in dispatch.summary["answer"]
                assert dispatch.summary["sources"] == []

    asyncio.run(exercise())


def test_lead_orchestrator_delegates_suspends_and_auto_resumes_idempotently(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=1, name="成本专员", description="负责成本与利润核对", default_model_id=1))
            url, thread_id = await _create_thread(client, headers)
            resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "collaborate",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "请汇总本月销售与成本并给出结论",
                },
            )
            assert resp.status_code == 201, resp.text
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                assert dispatch is not None and dispatch.fallback_run_id is not None
                lead_id = dispatch.fallback_run_id

            lead_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-task-1",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "t1", "title": "委派销售与成本专员", "status": "in_progress"},
                                        {"id": "t2", "title": "综合汇总结论", "status": "pending"},
                                    ]
                                },
                            },
                            {
                                "id": "call-del-1",
                                "name": DELEGATE_TO_AGENT_TOOL,
                                "args": {
                                    "tasks": [
                                        {"agent_id": 1, "task": "核查销售额", "instruction": "查询本月销售额", "deliverable": "销售额"},
                                        {"agent_id": 2, "task": "核查成本", "instruction": "查询本月成本", "deliverable": "成本"},
                                    ]
                                },
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-task-2",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "t1", "title": "委派销售与成本专员", "status": "completed"},
                                        {"id": "t2", "title": "综合汇总结论", "status": "in_progress"},
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(content="综合结论：本月销售 100 万，成本 40 万，毛利 60 万。"),
                ]
            )
            member_models = {
                1: ScriptedChatModel(responses=[AIMessage(content="本月销售额 100 万。")]),
                2: ScriptedChatModel(responses=[AIMessage(content="本月成本 40 万。")]),
            }

            async def resolve_model(_db, run: AgentRun):
                if run.agent_id is None:
                    return lead_model
                return member_models[run.agent_id]

            cp_path = tmp_path / "cp-orch.db"
            resolver = make_worker_tool_resolver(sessions)

            step1 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert step1 is not None and step1.id == lead_id
            assert step1.state == RunState.INTERRUPTED
            assert step1.task_list is not None and len(step1.task_list["items"]) == 2

            async with sessions() as db:
                intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == lead_id))
                assert intr is not None
                assert intr.kind == InterruptKind.DELEGATION
                assert intr.state == InterruptState.PENDING
                child_ids = intr.payload["child_run_ids"]
                assert len(child_ids) == 2

            step2 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert step2 is not None and step2.id in child_ids and step2.state == RunState.COMPLETED
            step3 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert step3 is not None and step3.id in child_ids and step3.state == RunState.COMPLETED

            async with sessions() as db:
                intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == lead_id))
                assert intr is not None and intr.state == InterruptState.RESOLVED
                assert len(intr.resolution["results"]) == 2

            queue = DatabaseRunQueue(sessions)
            claimed = await queue.claim_batch(2, include_approved=True)
            assert any(rid == lead_id and st == RunState.INTERRUPTED for rid, st in claimed)

            step4 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert step4 is not None and step4.id == lead_id
            assert step4.state == RunState.COMPLETED, step4.failure_code
            assert all(item["status"] == "completed" for item in step4.task_list["items"])

            async with sessions() as db:
                child_sessions = list(
                    await db.scalars(select(AgentSession).where(AgentSession.workspace_thread_id == thread_id, AgentSession.workspace_turn == 1))
                )
                assert len(child_sessions) == 2
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                assert dispatch is not None
                assert dispatch.coordination == WorkspaceCoordination.COMPLETED
                assert dispatch.summary is not None
                assert "60 万" in dispatch.summary["answer"]
                assert len(dispatch.summary["sources"]) == 2
                assert dispatch.summary["missing"] == []

    asyncio.run(exercise())


def test_fast_child_completion_before_persist_interrupt_resolves_immediately(tmp_path: Path) -> None:
    async def exercise() -> None:
        register_workspace_run_hooks()
        async with environment(tmp_path) as (sessions, client, headers):
            url, thread_id = await _create_thread(client, headers)
            resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "auto",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "快速委派测试",
                },
            )
            assert resp.status_code == 201, resp.text
            async with sessions.begin() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                assert dispatch is not None and dispatch.fallback_run_id is not None
                lead = await claim_run(db, dispatch.fallback_run_id)
                actor = await db.get(AgentConfig, 1)
                from app.models.auth import Admin

                owner = await db.get(Admin, 1)
                child = await create_workspace_run(db, thread_id, 1, owner, actor, "快速子任务", "快速子任务")
                child_id = child.id
                lead_id = lead.id
                lease_token = lead.lease_token

            done_child = await execute_text_run(sessions, child_id, ScriptedChatModel(responses=[AIMessage(content="已完成")]), tmp_path / "cp-fast.db")
            assert done_child.state == RunState.COMPLETED

            async with sessions.begin() as db:
                intr = await persist_interrupt(
                    db,
                    lead_id,
                    lease_token,
                    "ckpt-fast-1",
                    InterruptKind.DELEGATION,
                    {"thread_id": thread_id, "turn": 1, "child_run_ids": [child_id]},
                )
                await db.refresh(intr)
                assert intr.state == InterruptState.RESOLVED
                assert len((intr.resolution or {}).get("results") or []) == 1

    asyncio.run(exercise())


def test_cancel_workspace_turn_cancels_interrupted_lead_and_children_with_audit(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            url, thread_id = await _create_thread(client, headers)
            resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "collaborate",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "长任务委派",
                },
            )
            assert resp.status_code == 201, resp.text
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                lead_id = dispatch.fallback_run_id

            lead_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-del-cancel",
                                "name": DELEGATE_TO_AGENT_TOOL,
                                "args": {"tasks": [{"agent_id": 1, "task": "子任务", "instruction": "执行耗时任务"}]},
                            }
                        ],
                    )
                ]
            )
            paused = await execute_text_run(
                sessions,
                lead_id,
                lead_model,
                tmp_path / "cp-cancel.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert paused.state == RunState.INTERRUPTED

            cancel_resp = await client.post(url + "/turns/1/cancel", headers=headers)
            assert cancel_resp.status_code == 200, cancel_resp.text

            async with sessions() as db:
                lead = await db.get(AgentRun, lead_id)
                assert lead is not None and lead.state == RunState.CANCELLED
                intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == lead_id))
                assert intr is not None and intr.state == InterruptState.CANCELLED
                children = list(
                    await db.scalars(
                        select(AgentRun)
                        .join(AgentSession, AgentSession.id == AgentRun.session_id)
                        .where(AgentSession.workspace_thread_id == thread_id, AgentSession.workspace_turn == 1)
                    )
                )
                assert len(children) == 1 and children[0].state == RunState.CANCELLED
                audit_row = await db.scalar(
                    select(AuditEvent).where(
                        AuditEvent.action == "workspace.turn_cancelled",
                        AuditEvent.subject_hash == sha256(thread_id.encode()).hexdigest(),
                    )
                )
                assert audit_row is not None

    asyncio.run(exercise())


def test_sse_stream_hoists_auth_checks_out_of_inner_frame_loop(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            url, thread_id = await _create_thread(client, headers)
            resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json={
                    "mode": "auto",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "多帧测试",
                },
            )
            assert resp.status_code == 201, resp.text
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                lead_id = dispatch.fallback_run_id

            done = await execute_text_run(
                sessions,
                lead_id,
                ScriptedChatModel(responses=[AIMessage(content="这是一段用于验证单批次多帧推送的回复文本。" * 20)]),
                tmp_path / "cp-sse.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert done.state == RunState.COMPLETED

            rollback_count = 0
            orig_rollback = None
            from sqlalchemy.ext.asyncio import AsyncSession as SAAsyncSession

            orig_rollback = SAAsyncSession.rollback

            async def counted_rollback(self):
                nonlocal rollback_count
                rollback_count += 1
                return await orig_rollback(self)

            SAAsyncSession.rollback = counted_rollback
            try:
                run_stream = await client.get(f"/api/v1/runs/{lead_id}/stream", headers=headers)
                assert run_stream.status_code == 200
                run_rollbacks = rollback_count
                rollback_count = 0
                ws_stream = await client.get(url + "/stream", headers=headers)
                assert ws_stream.status_code == 200
                ws_rollbacks = rollback_count
            finally:
                SAAsyncSession.rollback = orig_rollback

            assert run_rollbacks <= 4
            assert ws_rollbacks <= 4

    asyncio.run(exercise())


def test_workspace_agent_mcp_summaries_enforce_selection_and_share_boundaries(tmp_path: Path) -> None:
    from app.core.enums.mcp import McpSelectionMode
    from app.core.enums.tool import ToolApprovalMode, ToolEffect
    from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionShare, McpConnectionTool
    from app.services.mcp.bindings import list_authorized_agent_mcp_summaries

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _client, _headers):
            async with sessions.begin() as db:
                db.add(
                    McpConnection(
                        id=10,
                        owner_id=1,
                        name="owned-crm",
                        version=1,
                        config={"transport": "streamable_http", "url": "http://127.0.0.1:9000/mcp"},
                        enabled=True,
                        approval_mode=ToolApprovalMode.WRITES,
                    )
                )
                db.add(
                    McpConnection(
                        id=20,
                        owner_id=2,
                        name="shared-erp",
                        version=1,
                        config={"transport": "streamable_http", "url": "http://127.0.0.1:9001/mcp"},
                        enabled=True,
                        approval_mode=ToolApprovalMode.WRITES,
                    )
                )
                db.add_all(
                    [
                        McpConnectionTool(
                            connection_id=10,
                            remote_name="read_customer",
                            description="read",
                            input_schema={"type": "object"},
                            effect=ToolEffect.READ,
                            enabled=True,
                        ),
                        McpConnectionTool(
                            connection_id=10,
                            remote_name="delete_customer",
                            description="delete",
                            input_schema={"type": "object"},
                            effect=ToolEffect.WRITE,
                            enabled=True,
                        ),
                        McpConnectionTool(
                            connection_id=20,
                            remote_name="query_stock",
                            description="stock",
                            input_schema={"type": "object"},
                            effect=ToolEffect.READ,
                            enabled=True,
                        ),
                        McpConnectionTool(
                            connection_id=20,
                            remote_name="adjust_stock",
                            description="adjust",
                            input_schema={"type": "object"},
                            effect=ToolEffect.WRITE,
                            enabled=True,
                        ),
                        McpConnectionShare(
                            connection_id=20,
                            user_id=1,
                            version=1,
                            selection_mode=McpSelectionMode.SELECTED,
                            allowed_tool_names=["query_stock"],
                            allow_credentials=False,
                        ),
                        AgentMcpConnection(
                            agent_id=1,
                            connection_id=10,
                            selection_mode=McpSelectionMode.SELECTED,
                            allowed_tool_names=["read_customer"],
                            approval_mode=ToolApprovalMode.INHERIT,
                        ),
                        AgentMcpConnection(
                            agent_id=1,
                            connection_id=20,
                            selection_mode=McpSelectionMode.ALL,
                            allowed_tool_names=[],
                            approval_mode=ToolApprovalMode.INHERIT,
                        ),
                    ]
                )

            async with sessions() as db:
                summaries = await list_authorized_agent_mcp_summaries(db, [1], actor_id=1)
                assert sorted(summaries[1]) == [
                    "owned-crm/read_customer: read",
                    "shared-erp/query_stock: stock",
                ]

            async with sessions.begin() as db:
                share = await db.scalar(select(McpConnectionShare).where(McpConnectionShare.connection_id == 20))
                share.is_deleted = share.id

            async with sessions() as db:
                summaries = await list_authorized_agent_mcp_summaries(db, [1], actor_id=1)
                assert summaries[1] == ["owned-crm/read_customer: read"]

    asyncio.run(exercise())


# ── test_workspace_unified_dispatch ──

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
                ScriptedChatModel(responses=[AIMessage(content="首轮交付")]),
                tmp_path / "checkpoint.db",
            )
            assert first_exec.state == RunState.COMPLETED, first_exec.failure_code
            async with sessions() as db:
                assert await db.scalar(select(func.count()).select_from(AgentRun)) == 1
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 1))
                assert dispatch is not None and dispatch.mode == "manual"
                assert dispatch.routing["reason_type"] == "manual"
                assert dispatch.routing["agent_ids"] == [1]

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
                ScriptedChatModel(responses=[AIMessage(content="补充完成")]),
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
            model = ScriptedChatModel(responses=[AIMessage(content="", tool_calls=[call]), AIMessage(content="读取完成")])
            checkpoint = tmp_path / "checkpoint.db"

            run = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=tools)
            assert run.state == RunState.INTERRUPTED, run.failure_code

            interrupt = (await client.get(f"/api/v1/runs/{run_id}/interrupt", headers=headers)).json()["data"]
            payload = {"interrupt_id": interrupt["id"], "decision": "approve", "scope": "once"}
            assert (await client.post(other_url + f"/runs/{run_id}/interrupt", headers=headers, json=payload)).status_code == 404
            assert (await client.post(url + f"/runs/{run_id}/interrupt", headers=headers, json=payload)).status_code == 200

            resumed = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=tools, resume=True)
            assert resumed.state == RunState.COMPLETED, resumed.failure_code
            assert resumed.tool_call_count == 1

    asyncio.run(exercise())
