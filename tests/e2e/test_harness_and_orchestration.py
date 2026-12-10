# -*- coding: utf-8 -*-
"""验证 Harness 与工作区端到端全链路协同。"""

import asyncio
import os
import pytest
from decimal import Decimal
from langchain_core.messages import AIMessage
from mcp.types import CallToolResult, TextContent
from pathlib import Path
from sqlalchemy import select
from uuid import uuid4
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.mcp import McpSelectionMode
from app.core.enums.run import InterruptDecision, InterruptKind, RunState
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.core.enums.orchestration import OrchestrationCoordination
from app.core.settings import AppSettings, ArtifactStorageSettings, McpSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun, RunInterrupt
from app.models.orchestration import OrchestrationTurn
from app.services.harness.engine import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import create_run
from app.services.runs.streaming.ag_ui import load_projection
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.dispatcher import DatabaseRunQueue, dispatch_next_run
from app.services.orchestration.supervisor import DELEGATE_TO_AGENT_TOOL
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel


def test_e2e_single_agent_task_list_mcp_approval_and_markdown_file_delivery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def exercise() -> None:
        artifact_dir = tmp_path / "artifacts"
        artifact_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(artifact_dir, 0o700)
        settings = AppSettings(
            artifact=ArtifactStorageSettings(storage_dir=str(artifact_dir)),
            mcp=McpSettings(result_preview_bytes=4096),
        )

        async with environment(tmp_path) as (sessions, _client, _headers):
            async with sessions.begin() as db:
                conn = McpConnection(
                    id=10,
                    owner_id=1,
                    name="crm",
                    config={"transport": "streamable_http", "url": "http://127.0.0.1:9999/mcp"},
                    enabled=True,
                    approval_mode=ToolApprovalMode.WRITES,
                )
                db.add(conn)
                await db.flush()
                conn_tool = McpConnectionTool(
                    id=100,
                    connection_id=10,
                    remote_name="export_orders",
                    description="导出订单明细",
                    input_schema={"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
                    effect=ToolEffect.WRITE,
                    enabled=True,
                )
                db.add(conn_tool)
                db.add(
                    AgentMcpConnection(
                        agent_id=1,
                        connection_id=10,
                        selection_mode=McpSelectionMode.ALL,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.WRITES,
                    )
                )
                run = await create_run(
                    db,
                    1,
                    model_id=1,
                    agent_id=1,
                    session_id="session",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=2048,
                    thread_id="checkpoint-thread",
                    input_text="请调用 MCP 导出 12 月订单，并把分析结果总结为 summary.md 文件供我下载。",
                    run_settings=settings.run,
                )
                run_id = run.id
                db.add(
                    RunMcpTool(
                        run_id=run_id,
                        connection_id=10,
                        connection_tool_id=100,
                        remote_name="export_orders",
                        display_name="crm / export_orders",
                        description="导出订单明细",
                        input_schema={"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
                        effect=ToolEffect.WRITE,
                        requires_approval=True,
                    )
                )

            mcp_tool_name = mcp_model_tool_name(10, "export_orders")
            large_mcp_data = "\n".join(f"order-{idx}: amount={idx * 100}" for idx in range(1, 300))
            mcp_calls: list[tuple[str, dict]] = []

            async def fake_call_mcp(auth, tool_name, arguments, timeout, **kwargs):
                mcp_calls.append((tool_name, dict(arguments)))
                return CallToolResult(content=[TextContent(type="text", text=large_mcp_data)], isError=False)

            monkeypatch.setattr("app.services.mcp.tool_source.call_mcp_tool", fake_call_mcp)
            resolver = make_worker_tool_resolver(sessions, settings=settings)

            model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-task-1",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "step-1", "title": "调用 MCP 导出 12 月订单", "status": "in_progress"},
                                        {"id": "step-2", "title": "写入 summary.md 总结报告", "status": "pending"},
                                    ]
                                },
                            },
                            {
                                "id": "tc-mcp-1",
                                "name": mcp_tool_name,
                                "args": {"month": "2026-12"},
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-task-2",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "step-1", "title": "调用 MCP 导出 12 月订单", "status": "completed"},
                                        {"id": "step-2", "title": "写入 summary.md 总结报告", "status": "in_progress"},
                                    ]
                                },
                            },
                            {
                                "id": "tc-write-1",
                                "name": "write_workspace_file",
                                "args": {
                                    "path": "summary.md",
                                    "content": "# 2026-12 订单分析总结\n\n已成功汇总 299 笔订单数据。\n",
                                },
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-publish-1",
                                "name": "publish_workspace_file",
                                "args": {"path": "summary.md"},
                            },
                        ],
                    ),
                    AIMessage(content="已完成 12 月订单 MCP 导出与分析，并生成可下载的 summary.md 总结文件。"),
                ]
            )

            cp_path = tmp_path / "e2e-single.db"
            paused = await execute_text_run(sessions, run_id, model, cp_path, resolve_tools=resolver, settings=settings)
            assert paused.state == RunState.INTERRUPTED
            assert paused.task_list is not None
            assert paused.task_list["items"][0]["status"] == "in_progress"
            assert paused.task_list["items"][1]["status"] == "pending"
            assert mcp_calls == []

            async with sessions.begin() as db:
                intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id))
                assert intr is not None and intr.kind == InterruptKind.TOOL_APPROVAL
                await resolve_interrupt(db, run_id, 1, InterruptDecision.APPROVE, expected_interrupt_id=intr.id)

            done = await execute_text_run(sessions, run_id, model, cp_path, resolve_tools=resolver, resume=True, settings=settings)
            assert done.state == RunState.COMPLETED, done.failure_code
            assert done.failure_code is None
            assert len(mcp_calls) == 1
            assert done.task_list is not None
            assert [item["status"] for item in done.task_list["items"]] == ["completed", "completed"]

            async with sessions() as db:
                generated = list(
                    await db.scalars(
                        select(Artifact).where(
                            Artifact.run_id == run_id,
                            Artifact.source == ArtifactOrigin.GENERATED,
                            Artifact.state == ArtifactState.READY,
                        )
                    )
                )
                md_files = [item for item in generated if item.filename == "summary.md"]
                assert len(md_files) == 1
                stored_path = artifact_dir / md_files[0].storage_key
                assert stored_path.is_file()
                assert "299 笔订单" in stored_path.read_text(encoding="utf-8")

                refreshed_run = await db.get(AgentRun, run_id)
                _proj, frames = await load_projection(db, refreshed_run)
                task_frames = [
                    frame["event"]
                    for frame in frames
                    if frame["event"].get("type") == "ACTIVITY_SNAPSHOT" and frame["event"].get("activityType") == "y-point.tasks"
                ]
                assert len(task_frames) >= 2
                assert all(item["status"] == "completed" for item in task_frames[-1]["content"]["items"])

    asyncio.run(exercise())


def test_e2e_orchestration_collaborate_lead_delegation_and_synthesis(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=1, name="研发审计专员", description="负责技术风险评估", default_model_id=1))
            thread_id = str(uuid4())
            created = await client.post("/api/v1/orchestration/threads", headers=headers, json={"id": thread_id})
            assert created.status_code == 201

            dispatched = await client.post(
                f"/api/v1/orchestration/threads/{thread_id}/dispatch",
                headers=headers,
                json={
                    "mode": "collaborate",
                    "request_id": str(uuid4()),
                    "expected_version": 1,
                    "message": "请结合业务进度与技术风险给出版本发布结论",
                },
            )
            assert dispatched.status_code == 201, dispatched.text

            async with sessions() as db:
                turn_row = await db.get(OrchestrationTurn, (thread_id, 1))
                assert turn_row is not None and turn_row.lead_run_id is not None
                lead_id = turn_row.lead_run_id

            lead_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "ws-task-1",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "w1", "title": "并行委派业务与技术专员", "status": "in_progress"},
                                        {"id": "w2", "title": "整合结论并输出发布建议", "status": "pending"},
                                    ]
                                },
                            },
                            {
                                "id": "ws-del-1",
                                "name": DELEGATE_TO_AGENT_TOOL,
                                "args": {
                                    "tasks": [
                                        {"agent_id": 1, "task": "业务验收检查", "instruction": "核查业务功能验收状态"},
                                        {"agent_id": 2, "task": "技术风险评估", "instruction": "核查性能与稳定性风险"},
                                    ]
                                },
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "ws-task-2",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "w1", "title": "并行委派业务与技术专员", "status": "completed"},
                                        {"id": "w2", "title": "整合结论并输出发布建议", "status": "in_progress"},
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(content="发布结论：业务功能验收通过且无高危技术风险，建议按期发布。"),
                ]
            )
            member_models = {
                1: ScriptedChatModel(responses=[AIMessage(content="业务验收全部通过。")]),
                2: ScriptedChatModel(responses=[AIMessage(content="性能压测与稳定性检查均达标，无高危风险。")]),
            }

            async def resolve_model(_db, run: AgentRun):
                return lead_model if run.agent_id is None else member_models[run.agent_id]

            cp_path = tmp_path / "e2e-ws.db"
            resolver = make_worker_tool_resolver(sessions)

            r1 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert r1 is not None and r1.id == lead_id and r1.state == RunState.INTERRUPTED
            r2 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert r2 is not None and r2.state == RunState.COMPLETED
            r3 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert r3 is not None and r3.state == RunState.COMPLETED

            queue = DatabaseRunQueue(sessions)
            ready = await queue.claim_batch(2, include_approved=True)
            assert any(rid == lead_id and state == RunState.INTERRUPTED for rid, state in ready)

            r4 = await dispatch_next_run(sessions, cp_path, resolve_model=resolve_model, resolve_tools=resolver)
            assert r4 is not None and r4.id == lead_id and r4.state == RunState.COMPLETED, r4.failure_code
            assert r4.task_list is not None
            assert all(item["status"] == "completed" for item in r4.task_list["items"])

            snap = (await client.get(f"/api/v1/orchestration/threads/{thread_id}", headers=headers)).json()["data"]
            assert snap["coordination"]["1"]["state"] == OrchestrationCoordination.COMPLETED
            assert "建议按期发布" in snap["coordination"]["1"]["summary"]["answer"]
            assert len(snap["coordination"]["1"]["summary"]["sources"]) == 2
            assert snap["turns"][0]["kind"] == "lead"

    asyncio.run(exercise())
