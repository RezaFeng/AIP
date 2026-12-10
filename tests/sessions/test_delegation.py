# -*- coding: utf-8 -*-
"""统一对话（通用对话 + 专职 Agent）、双模子代理委派、唤醒、中断与并发沙箱测试。"""

import asyncio
from decimal import Decimal
from pathlib import Path

from langchain_core.messages import AIMessage
from sqlalchemy import select

from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.tool import BuiltinCapability
from app.models.agent import AgentConfig
from app.models.run import AgentRun, RunInterrupt
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, complete_run, create_run, request_cancel
from app.services.sandbox.sessions import resolve_sandbox_scope
from app.services.sessions.delegation import DelegationToolSource, DeliveryReaderToolSource, load_delegatable_roster
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolSourceContext
from tests.support.ag_ui import environment, submit_agent_run
from tests.support.models import ScriptedChatModel


def _delegation_lead_model(*, specialist_id: int) -> ScriptedChatModel:
    """首轮发起双模委派（专职 Agent + 临时子代理），恢复后汇总交付。"""
    return ScriptedChatModel(
        responses=[
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "id": "call-delegate-1",
                        "name": "delegate_to_agent",
                        "args": {
                            "tasks": [
                                {
                                    "agent_id": specialist_id,
                                    "task": "核对财务报表",
                                    "instruction": "请核对本季度营收汇总",
                                },
                                {
                                    "role": "文案校对员",
                                    "task": "润色摘要",
                                    "instruction": "请输出精炼摘要",
                                },
                            ]
                        },
                    }
                ],
            ),
            AIMessage(content="已汇总专职 Agent 与临时子代理的交付结论。"),
        ]
    )


def test_general_session_crud_and_unified_routes(tmp_path: Path) -> None:
    """通用对话（agent_id=None）可独立创建、查询模型/可用 Agent、自动命名并提交 AG-UI。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            # 旧路由已彻底移除
            assert (await client.get("/api/v1/workflows", headers=headers)).status_code == 404
            assert (await client.get("/api/v1/orchestration/threads", headers=headers)).status_code == 404
            assert (await client.get("/api/v1/agents/1/sessions", headers=headers)).status_code == 404

            # 查询可用 Agent 与通用模型列表
            agents_resp = await client.get("/api/v1/sessions/agents", headers=headers)
            assert agents_resp.status_code == 200
            assert len(agents_resp.json()["data"]) == 1
            assert agents_resp.json()["data"][0]["id"] == 1

            models_resp = await client.get("/api/v1/sessions/models", headers=headers)
            assert models_resp.status_code == 200
            assert models_resp.json()["data"][0]["id"] == 1

            # 创建通用对话（不传 agent_id）
            created = await client.post("/api/v1/sessions", json={}, headers=headers)
            assert created.status_code == 201
            session = created.json()["data"]
            assert session["agent_id"] is None
            assert session["title"] == "新对话"

            # 首条消息自动生成标题
            run_resp = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session['id']}/runs",
                json={"input_text": "请帮我分析 Q4 研发效能指标"},
                headers=headers,
            )
            assert run_resp.status_code == 201
            run = run_resp.json()["data"]
            assert run["agent_id"] is None
            assert run["run_kind"] == "main"
            assert BuiltinCapability.SUBAGENT_DELEGATION.value in run["agent_builtin_capabilities"]

            reloaded = await client.get(f"/api/v1/sessions/{session['id']}", headers=headers)
            assert reloaded.status_code == 200
            assert reloaded.json()["data"]["title"].startswith("请帮我分析 Q4 研发效能指标")

    asyncio.run(exercise())


def test_dual_mode_delegation_wakeup_depth_limit_and_history_projection(tmp_path: Path) -> None:
    """验证双模委派、最大深度 1、子运行完成后自动唤醒主运行及公开历史隔离。"""

    async def exercise() -> None:
        checkpoint = tmp_path / "delegation-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            # 创建通用会话并提交主运行
            created = await client.post("/api/v1/sessions", json={"title": "多 Agent 协作"}, headers=headers)
            assert created.status_code == 201
            session_id = created.json()["data"]["id"]

            run_resp = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "请分工核对营收并润色摘要"},
                headers=headers,
            )
            assert run_resp.status_code == 201
            parent_run_id = run_resp.json()["data"]["id"]

            resolver = make_worker_tool_resolver(sessions)
            lead_model = _delegation_lead_model(specialist_id=1)

            # 1. 主运行执行到 delegate_to_agent -> 创建 2 个子运行并挂起于 DELEGATION 中断
            paused = await execute_text_run(
                sessions,
                parent_run_id,
                lead_model,
                checkpoint,
                resolve_tools=resolver,
            )
            assert paused.state == RunState.INTERRUPTED

            # 校验 GET /runs/{id}/children 返回 2 个子代理（1 个专职 + 1 个临时）
            children_resp = await client.get(f"/api/v1/runs/{parent_run_id}/children", headers=headers)
            assert children_resp.status_code == 200
            children = children_resp.json()["data"]
            assert len(children) == 2
            assert {item["run_kind"] for item in children} == {"subagent"}
            specialist_child = next(item for item in children if item["agent_id"] == 1)
            adhoc_child = next(item for item in children if item["agent_id"] is None)
            assert adhoc_child["display_name"] == "文案校对员"

            # 校验 POST /runs/{parent_id}/interrupt 拒绝手动处理 DELEGATION 中断（409）
            interrupt_resp = await client.get(f"/api/v1/runs/{parent_run_id}/interrupt", headers=headers)
            assert interrupt_resp.status_code == 200
            int_id = interrupt_resp.json()["data"]["id"]
            reject_manual = await client.post(
                f"/api/v1/runs/{parent_run_id}/interrupt",
                json={"interrupt_id": int_id, "decision": "resolve"},
                headers=headers,
            )
            assert reject_manual.status_code == 409

            # 校验最大深度 1：子运行无法获取 delegate_to_agent 或 read_delivery 工具
            async with sessions() as db:
                child_orm = await db.get(AgentRun, specialist_child["id"])
                assert child_orm is not None
                ctx = ToolSourceContext(sessions=sessions, model=None)
                assert await DelegationToolSource().specs(db, child_orm, context=ctx) == ()
                assert await DeliveryReaderToolSource().specs(db, child_orm, context=ctx) == ()

            # 2. 执行两个子运行 -> 最后一个完成时自动把父运行的 DELEGATION 中断置为 RESOLVED
            r1 = await execute_text_run(
                sessions,
                specialist_child["id"],
                ScriptedChatModel(responses=[AIMessage(content="营收核对完成：Q4 同比增长 28%。")]),
                checkpoint,
                resolve_tools=resolver,
            )
            assert r1.state == RunState.COMPLETED

            r2 = await execute_text_run(
                sessions,
                adhoc_child["id"],
                ScriptedChatModel(responses=[AIMessage(content="摘要润色完成：核心指标健康增长。")]),
                checkpoint,
                resolve_tools=resolver,
            )
            assert r2.state == RunState.COMPLETED

            async with sessions() as db:
                parent_interrupt = await db.scalar(
                    select(RunInterrupt).where(RunInterrupt.run_id == parent_run_id)
                )
                assert parent_interrupt is not None
                assert parent_interrupt.kind == InterruptKind.DELEGATION
                assert parent_interrupt.state == InterruptState.RESOLVED
                assert len((parent_interrupt.resolution or {}).get("results", [])) == 2

            # 3. 恢复主运行 -> 汇总输出最终回答
            final = await execute_text_run(
                sessions,
                parent_run_id,
                lead_model,
                checkpoint,
                resolve_tools=resolver,
                resume=True,
            )
            assert final.state == RunState.COMPLETED

            # 4. AG-UI 公开历史仅包含主运行对话，且 messageDetails 附带 subagents 摘要
            history_resp = await client.get(f"/api/v1/ag-ui/threads/{session_id}", headers=headers)
            assert history_resp.status_code == 200
            thread = history_resp.json()["data"]
            assert thread["messages"][0]["role"] == "user"
            assert thread["messages"][-1]["role"] == "assistant"
            assert thread["messages"][-1]["content"] == "已汇总专职 Agent 与临时子代理的交付结论。"
            assistant_id = thread["messages"][-1]["id"]
            subagents_meta = thread["messageDetails"][assistant_id]["subagents"]
            assert len(subagents_meta) == 2
            assert {item["id"] for item in subagents_meta} == {specialist_child["id"], adhoc_child["id"]}

    asyncio.run(exercise())


def test_fast_child_wakeup_and_parent_cancel_cascade(tmp_path: Path) -> None:
    """验证快子代理先于 DELEGATION 中断落库时的立即唤醒，以及父取消级联取消子代理。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _client, _headers):
            # 场景 A：子运行在父 persist_interrupt 之前就已完成 -> on_delegation_interrupt_persisted 立即唤醒
            async with sessions.begin() as db:
                parent = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id="session",
                    thread_id="checkpoint-thread",
                    agent_config_version=1,
                    agent_temperature=Decimal("0.70"),
                    agent_system_prompt="",
                    agent_max_output_tokens=1024,
                    model_id=1,
                    input_text="fast-child-parent",
                    request_key="fast-parent-1",
                )
                parent = await claim_run(db, parent.id)
                child = await create_run(
                    db,
                    1,
                    agent_id=None,
                    session_id="session",
                    parent_run_id=parent.id,
                    display_name="快子代理",
                    thread_id=None,
                    model_id=1,
                    input_text="fast-child-task",
                    request_key="fast-child-1",
                )
                child = await claim_run(db, child.id)
                await complete_run(db, child.id, child.lease_token, final_text="快子代理已完成", checkpoint_id="cp-child")
                created_interrupt = await persist_interrupt(
                    db,
                    parent.id,
                    parent.lease_token,
                    "cp-parent",
                    InterruptKind.DELEGATION,
                    {"child_run_ids": [child.id]},
                )
                assert created_interrupt.state == InterruptState.RESOLVED
                assert (created_interrupt.resolution or {}).get("results")[0]["run_id"] == child.id
                await request_cancel(db, parent.id, 1)

            # 场景 B：父运行取消时级联取消未完成的子代理
            async with sessions.begin() as db:
                parent2 = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id="session",
                    thread_id="checkpoint-thread",
                    agent_config_version=1,
                    agent_temperature=Decimal("0.70"),
                    agent_system_prompt="",
                    agent_max_output_tokens=1024,
                    model_id=1,
                    input_text="cancel-parent",
                    request_key="cancel-parent-1",
                )
                child2 = await create_run(
                    db,
                    1,
                    agent_id=None,
                    session_id="session",
                    parent_run_id=parent2.id,
                    display_name="待取消子代理",
                    thread_id=None,
                    model_id=1,
                    input_text="cancel-child-task",
                    request_key="cancel-child-1",
                )
                await request_cancel(db, parent2.id, 1)
                refreshed_child = await db.get(AgentRun, child2.id)
                assert refreshed_child is not None
                assert refreshed_child.state == RunState.CANCELLED

    asyncio.run(exercise())


def test_roster_uses_single_source_eligibility_and_sandbox_scope(tmp_path: Path) -> None:
    """验证可委派名册复用 check_model_eligibility，且同会话主/子运行共享沙箱作用域。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _client, _headers):
            async with sessions.begin() as db:
                # 正常专职 Agent 出现在名册中
                roster = await load_delegatable_roster(db, 1)
                assert [item["id"] for item in roster] == [1]
                # 排除自身时不出现在名册中
                assert await load_delegatable_roster(db, 1, exclude_agent_id=1) == []

                parent = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id="session",
                    thread_id="checkpoint-thread",
                    agent_config_version=1,
                    agent_temperature=Decimal("0.70"),
                    agent_system_prompt="",
                    agent_max_output_tokens=1024,
                    model_id=1,
                    input_text="p",
                    request_key="scope-p",
                )
                child = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id="session",
                    parent_run_id=parent.id,
                    thread_id=None,
                    model_id=1,
                    input_text="c",
                    request_key="scope-c",
                )
                assert resolve_sandbox_scope(parent).scope_key == resolve_sandbox_scope(child).scope_key
                assert parent.thread_id != child.thread_id

                # 验证新建 Agent 默认启用 subagent_delegation
                new_agent = AgentConfig(owner_id=1, name="默认协作助手", default_model_id=1, system_prompt="")
                db.add(new_agent)
                await db.flush()
                assert BuiltinCapability.SUBAGENT_DELEGATION.value in (new_agent.builtin_capabilities or [])

    asyncio.run(exercise())
