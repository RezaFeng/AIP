# -*- coding: utf-8 -*-
"""统一对话（通用对话 + 专职 Agent）、双模子代理委派、唤醒、中断与并发沙箱测试。"""

import asyncio
from decimal import Decimal
from pathlib import Path
from typing import Any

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

            # 平台默认主控自动初始化并可查询
            default_resp = await client.get("/api/v1/agents/default", headers=headers)
            assert default_resp.status_code == 200
            default_agent = default_resp.json()["data"]
            assert default_agent["is_system_default"] is True
            assert default_agent["enabled"] is True

            # 查询可 @ 指定的专职 Agent 与默认模型列表（不含系统默认主控）
            agents_resp = await client.get("/api/v1/sessions/agents", headers=headers)
            assert agents_resp.status_code == 200
            assert len(agents_resp.json()["data"]) == 1
            assert agents_resp.json()["data"][0]["id"] == 1

            models_resp = await client.get("/api/v1/sessions/models", headers=headers)
            assert models_resp.status_code == 200
            assert models_resp.json()["data"][0]["id"] == 1

            # 创建统一对话（自动绑定系统默认主控）
            created = await client.post("/api/v1/sessions", json={}, headers=headers)
            assert created.status_code == 201
            session = created.json()["data"]
            assert session["agent_id"] == default_agent["id"]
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
            assert run["agent_id"] == default_agent["id"]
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


def test_system_default_agent_permissions_and_invariants(tmp_path: Path) -> None:
    """验证平台默认主控的自动初始化、管理员独占编辑、禁删禁停与禁移除委派不变量。"""

    async def exercise() -> None:
        from app.core.enums.common import UserRole
        from app.models.auth import Admin

        async with environment(tmp_path) as (sessions, client, headers):
            # 普通用户可查看摘要，can_edit 为 False，幂等返回同一主控
            first = await client.get("/api/v1/agents/default", headers=headers)
            second = await client.get("/api/v1/agents/default", headers=headers)
            assert first.status_code == 200 and second.status_code == 200
            default_agent = first.json()["data"]
            assert default_agent["id"] == second.json()["data"]["id"]
            assert default_agent["is_system_default"] is True
            assert default_agent["can_edit"] is False
            default_id = default_agent["id"]

            # 默认主控不出现在“我的智能体”与“可 @ 专家”列表中
            owned_ids = [item["id"] for item in (await client.get("/api/v1/agents", headers=headers)).json()["data"]["items"]]
            assert default_id not in owned_ids
            session_agent_ids = [item["id"] for item in (await client.get("/api/v1/sessions/agents", headers=headers)).json()["data"]]
            assert default_id not in session_agent_ids

            # 普通用户不可读取编辑详情或修改主控
            assert (await client.get(f"/api/v1/agents/{default_id}", headers=headers)).status_code == 403
            assert (
                await client.put(
                    f"/api/v1/agents/{default_id}",
                    headers=headers,
                    json={"expected_version": 1, "name": "越权修改"},
                )
            ).status_code == 403

            # 提升为管理员后可编辑（支持 default_model_id=None），但禁止停用/删除/移除委派/共享
            async with sessions.begin() as db:
                actor = await db.get(Admin, 1)
                actor.role = UserRole.ADMIN

            admin_summary = (await client.get("/api/v1/agents/default", headers=headers)).json()["data"]
            assert admin_summary["can_edit"] is True

            detail = await client.get(f"/api/v1/agents/{default_id}", headers=headers)
            assert detail.status_code == 200
            assert detail.json()["data"]["is_system_default"] is True

            updated = await client.put(
                f"/api/v1/agents/{default_id}",
                headers=headers,
                json={"expected_version": 1, "name": "企业主控", "default_model_id": None, "system_prompt": "主控规则"},
            )
            assert updated.status_code == 200, updated.text
            assert updated.json()["data"]["name"] == "企业主控"
            assert updated.json()["data"]["default_model_id"] is None

            # 禁止停用、移除 subagent_delegation、删除
            assert (
                await client.put(
                    f"/api/v1/agents/{default_id}",
                    headers=headers,
                    json={"expected_version": 2, "enabled": False},
                )
            ).status_code == 400
            assert (
                await client.put(
                    f"/api/v1/agents/{default_id}",
                    headers=headers,
                    json={"expected_version": 2, "builtin_capabilities": []},
                )
            ).status_code == 400
            assert (await client.delete(f"/api/v1/agents/{default_id}", headers=headers)).status_code == 400

    asyncio.run(exercise())


def test_mentioned_agents_validation_persistence_and_history_echo(tmp_path: Path) -> None:
    """验证 @mention 入口校验、AgentRun.mentioned_agent_ids 持久化与公开历史回显。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            default_id = (await client.get("/api/v1/agents/default", headers=headers)).json()["data"]["id"]
            # 创建会话不允许传入 agent_id
            bad_create = await client.post("/api/v1/sessions", json={"agent_id": 1}, headers=headers)
            assert bad_create.status_code == 400

            created = await client.post("/api/v1/sessions", json={"title": "定向委派"}, headers=headers)
            assert created.status_code == 201
            session_id = created.json()["data"]["id"]

            # 禁止 @ 系统默认主控自身（400）
            self_mention = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "hello", "mentioned_agent_ids": [default_id]},
                headers=headers,
            )
            assert self_mention.status_code == 400

            # 禁止 @ 不存在或无权访问的 Agent（404）
            unknown_mention = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "hello", "mentioned_agent_ids": [99999]},
                headers=headers,
            )
            assert unknown_mention.status_code == 404

            # 创建已停用的专职 Agent -> 409
            disabled_resp = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={"name": "已停用专家", "system_prompt": "p", "default_model_id": 1, "enabled": False},
            )
            assert disabled_resp.status_code == 201
            disabled_id = disabled_resp.json()["data"]["id"]
            disabled_mention = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "hello", "mentioned_agent_ids": [disabled_id]},
                headers=headers,
            )
            assert disabled_mention.status_code == 409

            # 合法 @mention -> 落库 mentioned_agent_ids，并在 AG-UI 线程历史中回显
            ok_run = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "@Ag-UI 请核对营收", "mentioned_agent_ids": [1, 1]},
                headers=headers,
            )
            assert ok_run.status_code == 201, ok_run.text
            run_id = ok_run.json()["data"]["id"]

            async with sessions() as db:
                run_row = await db.get(AgentRun, run_id)
                assert run_row is not None
                assert run_row.mentioned_agent_ids == [1]

            history = (await client.get(f"/api/v1/ag-ui/threads/{session_id}", headers=headers)).json()["data"]
            user_msg = next(msg for msg in history["messages"] if msg["role"] == "user")
            mentioned = history["messageDetails"][user_msg["id"]]["mentioned_agents"]
            assert len(mentioned) == 1
            assert mentioned[0]["id"] == 1
            assert mentioned[0]["name"]

    asyncio.run(exercise())


def test_harness_completion_guard_enforces_mentioned_agent_delegation(tmp_path: Path) -> None:
    """当用户显式 @ 专职 Agent 但主控首轮未委派时，Harness guard 节点纠偏一次并触发委派。"""

    async def exercise() -> None:
        checkpoint = tmp_path / "guard-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            created = await client.post("/api/v1/sessions", json={"title": "护栏纠偏"}, headers=headers)
            assert created.status_code == 201
            session_id = created.json()["data"]["id"]

            run_resp = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "@专家 请帮我核对数据", "mentioned_agent_ids": [1]},
                headers=headers,
            )
            assert run_resp.status_code == 201
            parent_run_id = run_resp.json()["data"]["id"]

            # 第 1 次模型响应忘记调用 delegate_to_agent；guard 注入纠偏后第 2 次响应正确发起委派
            model = ScriptedChatModel(
                responses=[
                    AIMessage(content="我自己直接回答一下，不委派了。"),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-guard-delegate-1",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {
                                            "agent_id": 1,
                                            "task": "核对数据",
                                            "instruction": "请核对数据并给出结论",
                                        }
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(content="已委派专职 Agent 并汇总最终结果。"),
                ]
            )
            resolver = make_worker_tool_resolver(sessions)
            paused = await execute_text_run(
                sessions,
                parent_run_id,
                model,
                checkpoint,
                resolve_tools=resolver,
            )
            assert paused.state == RunState.INTERRUPTED
            children = (await client.get(f"/api/v1/runs/{parent_run_id}/children", headers=headers)).json()["data"]
            assert len(children) == 1
            assert children[0]["agent_id"] == 1

            # 验证纠偏上限为 1 次：若模型连续两次都不委派，不再无限循环而是正常结束
            run_resp2 = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "@专家 再次测试", "mentioned_agent_ids": [1]},
                headers=headers,
            )
            # 先取消挂起的父运行，再执行第二次测试
            await client.post(f"/api/v1/runs/{parent_run_id}/cancel", headers=headers)
            assert run_resp2.status_code == 409 or run_resp2.status_code == 201
            if run_resp2.status_code == 409:
                run_resp2 = await submit_agent_run(
                    client,
                    f"/api/v1/sessions/{session_id}/runs",
                    json={"input_text": "@专家 再次测试", "mentioned_agent_ids": [1]},
                    headers=headers,
                )
            assert run_resp2.status_code == 201
            run2_id = run_resp2.json()["data"]["id"]
            stubborn_model = ScriptedChatModel(
                responses=[
                    AIMessage(content="第一次不委派"),
                    AIMessage(content="第二次仍不委派"),
                ]
            )
            done = await execute_text_run(
                sessions,
                run2_id,
                stubborn_model,
                checkpoint,
                resolve_tools=resolver,
            )
            assert done.state == RunState.COMPLETED
            thread_after = (await client.get(f"/api/v1/ag-ui/threads/{session_id}", headers=headers)).json()["data"]
            assert thread_after["messages"][-1]["content"] == "第二次仍不委派"

    asyncio.run(exercise())


def test_delegation_prompt_restraint_and_tiered_rules() -> None:
    """验证子代理委派提示词的克制基线、分层门控、工具描述前置约束与废弃常量清理。"""
    import app.services.sessions.delegation as delegation_mod
    from app.services.agents.service import SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT
    from app.services.harness.prompts import PROMPT_GROUP_POLICIES
    from app.services.tools.registry import ToolContext

    # 废弃的 LEAD_CONVERSATION_PROMPT 常量已清理
    assert not hasattr(delegation_mod, "LEAD_CONVERSATION_PROMPT")

    # 系统默认主控人设与 Harness 工具策略总纲优先直接独立解决并强调克制
    assert "优先直接、独立地解决用户问题" in SYSTEM_DEFAULT_AGENT_PERSONA_PROMPT
    assert "拿不准时不要委派" in PROMPT_GROUP_POLICIES["delegation"]

    # 工具描述前置克制约束，且移除角色扮演诱导举例
    tool = delegation_mod.make_delegation_tool(
        ToolContext(sessions=None, run_id="r", owner_id=1, lease_token="t"),  # type: ignore[arg-type]
        allowed_agent_ids=frozenset(),
        allow_ad_hoc=True,
    )
    assert tool.description.startswith("【默认先自行完成，拿不准时不要调用】")
    assert "角色扮演" in tool.description
    assert "财务合规审查员" not in str(delegation_mod.DelegationTaskIn.model_json_schema())

    # 无预建专职 Agent 时，末尾不再诱导去派生临时动态子代理
    empty_fragment = delegation_mod.build_delegation_prompt_fragment([], allow_ad_hoc=True)
    assert "拿不准时，不要派生" in empty_fragment
    assert "严禁为了“角色扮演”" in empty_fragment
    assert "或在无合适专职 Agent 时派生临时动态子代理" not in empty_fragment
    assert empty_fragment.rstrip().endswith("</delegatable_agents>")

    # 有专职 Agent 且显式 @ 指定时，保留 <delegatable_agents> 与 <user_mentioned_agents> 强约束
    mentioned_fragment = delegation_mod.build_delegation_prompt_fragment(
        [{"id": 3, "name": "产品经理", "description": "负责产品调研、产品设计", "skills": [], "tools": [], "mcp_tools": []}],
        allow_ad_hoc=True,
        mentioned_agent_ids=[3],
    )
    assert "专职 Agent 强匹配" in mentioned_fragment
    assert "<user_mentioned_agents>" in mentioned_fragment
    assert "必须委派 agent_id=3 | 名称=产品经理" in mentioned_fragment
    assert "严禁绕过被 @ 指定的智能体自行作答" in mentioned_fragment


def test_delegation_card_modes_overrides_and_prompt_variables(tmp_path: Path) -> None:
    """验证 DelegationCard 三种模式、覆盖上限、只读工作区隔离及运行时模板变量渲染。"""
    from app.services.sessions.delegation import build_delegation_prompt_fragment

    async def exercise() -> None:
        checkpoint = tmp_path / "card-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            # 1. 创建 disabled / explicit_only / auto_routable 三个专职智能体
            disabled_resp = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={
                    "name": "禁止委派专家",
                    "default_model_id": 1,
                    "system_prompt": "禁止被委派",
                    "delegation_card": {"delegation_mode": "disabled"},
                },
            )
            assert disabled_resp.status_code == 201, disabled_resp.text
            disabled_id = disabled_resp.json()["data"]["id"]

            explicit_resp = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={
                    "name": "显式法务专家",
                    "default_model_id": 1,
                    "system_prompt": "仅显式调用",
                    "delegation_card": {"delegation_mode": "explicit_only", "when_to_use": "合同审查"},
                },
            )
            assert explicit_resp.status_code == 201, explicit_resp.text
            explicit_id = explicit_resp.json()["data"]["id"]

            auto_resp = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={
                    "name": "财务审核员",
                    "description": "负责费用审核",
                    "default_model_id": 1,
                    "system_prompt": "你好 {{user_name}}，我是 {{agent_name}}，日期 {{current_date}}，未知 {{secret}}。",
                    "prompt_variables": ["user_name", "agent_name", "current_date"],
                    "max_model_calls": 20,
                    "max_tool_calls": 25,
                    "builtin_capabilities": ["code_execution", "subagent_delegation"],
                    "delegation_card": {
                        "delegation_mode": "auto_routable",
                        "when_to_use": "涉及报销与发票合规核对",
                        "non_goals": "不处理代码开发",
                        "input_hint": "写明金额与费用类型",
                        "output_contract": "输出结论与条款清单",
                        "max_model_calls_override": 5,
                        "max_tool_calls_override": 7,
                        "workspace_mode": "readonly",
                    },
                },
            )
            assert auto_resp.status_code == 201, auto_resp.text
            auto_id = auto_resp.json()["data"]["id"]

            # 2. 验证 load_delegatable_roster 对三种模式的过滤与名片字段注入
            async with sessions() as db:
                roster_default = await load_delegatable_roster(db, 1)
                default_ids = {item["id"] for item in roster_default}
                assert disabled_id not in default_ids
                assert explicit_id not in default_ids
                assert auto_id in default_ids

                prompt_text = build_delegation_prompt_fragment(roster_default)
                assert "适用=涉及报销与发票合规核对" in prompt_text
                assert "不适用=不处理代码开发" in prompt_text
                assert "输入提示=写明金额与费用类型" in prompt_text
                assert "交付约定=输出结论与条款清单" in prompt_text

                # 显式 @mention explicit_only 时应进入名册，但 disabled 仍被排除
                roster_mentioned = await load_delegatable_roster(db, 1, mentioned_agent_ids=[explicit_id, disabled_id])
                mentioned_ids = {item["id"] for item in roster_mentioned}
                assert explicit_id in mentioned_ids
                assert disabled_id not in mentioned_ids

            # 3. @mention disabled 智能体应返回 409
            sess = (await client.post("/api/v1/sessions", json={"title": "委派契约测试"}, headers=headers)).json()["data"]
            session_id = sess["id"]
            rejected = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "调用禁止委派", "mentioned_agent_ids": [disabled_id]},
                headers=headers,
            )
            assert rejected.status_code == 409

            # 4. 委派给 auto_routable（含 override + readonly + prompt_variables）验证子运行冻结参数
            run_resp = await submit_agent_run(
                client,
                f"/api/v1/sessions/{session_id}/runs",
                json={"input_text": "请审核差旅发票"},
                headers=headers,
            )
            assert run_resp.status_code == 201
            parent_run_id = run_resp.json()["data"]["id"]

            lead_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-card-1",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {
                                            "agent_id": auto_id,
                                            "task": "审核差旅发票",
                                            "instruction": "核对 1200 元住宿费是否合规",
                                        }
                                    ]
                                },
                            }
                        ],
                    )
                ]
            )
            paused = await execute_text_run(
                sessions,
                parent_run_id,
                lead_model,
                checkpoint,
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert paused.state == RunState.INTERRUPTED
            children = (await client.get(f"/api/v1/runs/{parent_run_id}/children", headers=headers)).json()["data"]
            assert len(children) == 1
            async with sessions() as db:
                child_row = await db.get(AgentRun, children[0]["id"])
                assert child_row is not None
                assert child_row.max_model_calls == 5
                assert child_row.max_tool_calls == 7
                assert BuiltinCapability.CODE_EXECUTION.value not in (child_row.agent_builtin_capabilities or [])
                assert BuiltinCapability.SUBAGENT_DELEGATION.value not in (child_row.agent_builtin_capabilities or [])
                assert "ag-ui-user" in (child_row.agent_system_prompt or "")
                assert "财务审核员" in (child_row.agent_system_prompt or "")
                assert "{{secret}}" in (child_row.agent_system_prompt or "")
                assert "workspace_mode=readonly" in (child_row.agent_system_prompt or "")

    asyncio.run(exercise())


def test_progressive_discovery_registers_discover_agents_over_eight(tmp_path: Path) -> None:
    """当 auto_routable 专职智能体超过 8 个时，提示词仅注入前 8 + @mentioned，并注册 discover_agents 工具按关键词检索。"""
    import json
    from app.models.provider import ModelCatalog
    from app.services.tools.registry import ToolContext

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            # 环境已有 1 个专职智能体，再创建 9 个（总计 10 个 > 8）
            created_ids: list[int] = []
            for idx in range(9):
                resp = await client.post(
                    "/api/v1/agents",
                    headers=headers,
                    json={
                        "name": f"领域专家-{idx + 1}",
                        "description": f"处理第 {idx + 1} 类业务",
                        "category": "安全审计" if idx == 8 else "研发",
                        "tags": ["漏洞扫描"] if idx == 8 else ["常规"],
                        "default_model_id": 1,
                        "system_prompt": f"专家 {idx + 1}",
                        "delegation_card": {
                            "delegation_mode": "auto_routable",
                            "when_to_use": "渗透测试与安全合规" if idx == 8 else f"业务场景 {idx + 1}",
                        },
                    },
                )
                assert resp.status_code == 201, resp.text
                created_ids.append(resp.json()["data"]["id"])

            target_last_id = created_ids[-1]
            sess = (await client.post("/api/v1/sessions", json={"title": "渐进式发现"}, headers=headers)).json()["data"]
            run_resp = await submit_agent_run(
                client,
                f"/api/v1/sessions/{sess['id']}/runs",
                json={"input_text": "帮我找安全专家"},
                headers=headers,
            )
            assert run_resp.status_code == 201
            run_id = run_resp.json()["data"]["id"]

            async with sessions() as db:
                run_row = await db.get(AgentRun, run_id)
                model_row = await db.get(ModelCatalog, 1)
                assert run_row is not None and model_row is not None
                specs = await DelegationToolSource().specs(
                    db,
                    run_row,
                    context=ToolSourceContext(sessions=sessions, model=model_row),
                )
            spec_by_name = {s.name: s for s in specs}
            assert "delegate_to_agent" in spec_by_name
            assert "discover_agents" in spec_by_name

            # 提示词仅注入 8 条 agent_id，不包含第 10 位（target_last_id），但提示可调用 discover_agents
            fragment = spec_by_name["delegate_to_agent"].prompt_fragment or ""
            assert fragment.count("- agent_id=") == 8
            assert f"agent_id={target_last_id}" not in fragment
            assert "discover_agents" in fragment

            # 调用 discover_agents 检索第 10 位安全专家（按分类/标签/when_to_use）
            discover_tool = spec_by_name["discover_agents"].factory(
                ToolContext(sessions=sessions, run_id=run_id, owner_id=1, lease_token="lease-1")
            )
            raw_result = await discover_tool.ainvoke({"query": "漏洞扫描"})
            parsed = json.loads(raw_result)
            assert any(item["agent_id"] == target_last_id for item in parsed["matches"])

    asyncio.run(exercise())


def test_advisory_locks_slot_guard_and_reconcile_pending_delegations(tmp_path: Path) -> None:
    """验证 PG 咨询锁调用、无 skip_locked、并发槽位护栏与周期委派补偿唤醒。"""
    import inspect
    from types import SimpleNamespace
    import pytest
    from app.services.runs.lifecycle import RunConflictError, drain_run_notifications
    from app.services.sessions import delegation as delegation_mod
    from app.services.sessions.delegation import (
        get_max_parallel_subagents,
        guard_subagent_claim_slot,
        reconcile_pending_delegations,
        set_max_parallel_subagents,
    )

    src = inspect.getsource(delegation_mod._resolve_ready_delegation)
    body_src = src.split('"""', 2)[-1]
    assert "skip_locked" not in body_src
    assert "with_for_update()" in body_src

    async def exercise() -> None:
        # 1. PG 咨询锁分支验证
        executed_locks: list[tuple[str, dict]] = []

        class PgFakeDb:
            bind = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

            async def execute(self, stmt, params=None):
                executed_locks.append((str(stmt), dict(params or {})))
                return SimpleNamespace()

            async def scalar(self, *_args, **_kwargs):
                return RunState.COMPLETED

        await delegation_mod._resolve_ready_delegation(PgFakeDb(), "parent-x", delegation_mod.shanghai_now(naive=True))  # type: ignore[arg-type]
        assert len(executed_locks) == 1
        assert "pg_advisory_xact_lock" in executed_locks[0][0]
        assert executed_locks[0][1] == {"lock_key": "delegation:parent-x"}

        executed_locks.clear()

        class PgSlotFakeDb(PgFakeDb):
            async def scalar(self, *_args, **_kwargs):
                return 0

        await guard_subagent_claim_slot(PgSlotFakeDb(), AgentRun(id="child-1", owner_id=1, parent_run_id="parent-x", thread_id="t1"))  # type: ignore[arg-type]
        assert executed_locks[0][1] == {"lock_key": "subagent_slot:parent-x"}

        # 2. guard_subagent_claim_slot 严格拦截超额并发
        prev_limit = get_max_parallel_subagents()
        set_max_parallel_subagents(1)
        try:
            async with environment(tmp_path) as (sessions, _client, _headers):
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
                        input_text="slot-parent",
                        request_key="slot-parent-1",
                    )
                    parent = await claim_run(db, parent.id)
                    c1 = await create_run(db, 1, session_id="session", parent_run_id=parent.id, model_id=1, input_text="c1", request_key="slot-c1")
                    c2 = await create_run(db, 1, session_id="session", parent_run_id=parent.id, model_id=1, input_text="c2", request_key="slot-c2")
                    c1 = await claim_run(db, c1.id)
                    with pytest.raises(RunConflictError):
                        await guard_subagent_claim_slot(db, c2)

                # 3. reconcile_pending_delegations 补偿唤醒孤立卡住的 INTERRUPTED 父运行
                async with sessions.begin() as db:
                    await complete_run(db, c1.id, c1.lease_token, final_text="c1 done", checkpoint_id="cp-c1")
                    c2 = await claim_run(db, c2.id)
                    await complete_run(db, c2.id, c2.lease_token, final_text="c2 done", checkpoint_id="cp-c2")
                    parent_row = await db.get(AgentRun, parent.id)
                    assert parent_row is not None
                    parent_row.state = RunState.INTERRUPTED
                    parent_row.checkpoint_id = "cp-parent-stuck"
                    db.add(
                        RunInterrupt(
                            id="int-stuck-1",
                            run_id=parent.id,
                            owner_id=1,
                            checkpoint_id="cp-parent-stuck",
                            kind=InterruptKind.DELEGATION,
                            payload={"child_run_ids": [c1.id, c2.id], "wait_mode": "all"},
                            state=InterruptState.PENDING,
                        )
                    )

                async with sessions.begin() as db:
                    resolved = await reconcile_pending_delegations(db)
                    assert resolved == 1
                    notifications = dict(db.info.pop("_pending_run_notifications", {}))
                assert parent.id in notifications
                async with sessions() as db:
                    db.info["_pending_run_notifications"] = notifications
                    await drain_run_notifications(db, redis_enabled=False)
                    fixed_int = await db.get(RunInterrupt, "int-stuck-1")
                    assert fixed_int is not None
                    assert fixed_int.state == InterruptState.RESOLVED
                    assert len((fixed_int.resolution or {}).get("results", [])) == 2
        finally:
            set_max_parallel_subagents(prev_limit)

    asyncio.run(exercise())


def test_readonly_enforcement_parallel_isolated_scope_and_session_cleanup(tmp_path: Path) -> None:
    """验证 READONLY 工具硬裁剪、禁止提权、并行写自动升级 ISOLATED、/skills 隔离与删除会话清理。"""
    from sqlalchemy import select as sa_select
    from app.core.enums.agent import AgentWorkspaceMode
    from app.core.enums.tool import SandboxLeaseState
    from app.models.skill import Skill, SkillVersion, RunSkill
    from app.models.tool import SandboxLease
    from app.services.sandbox.sessions import SandboxSessionManager, destroy_scope_sandbox
    from app.services.skills.package import pack_package_zip
    from app.services.skills.registry import import_skill_zip
    from app.services.skills.tool_source import register_skill_tool_sources
    from app.services.tools.builtin.session_files import SessionFileToolSource, is_readonly_workspace_run
    from app.services.tools.builtin.workspace import WorkspaceToolSource
    from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings

    register_skill_tool_sources()

    async def exercise() -> None:
        checkpoint = tmp_path / "iso-cp.db"
        sandbox_root = tmp_path / "bwrap-root"
        art_root = tmp_path / "art-root"
        art_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        settings = AppSettings(
            artifact=ArtifactStorageSettings(storage_dir=str(art_root)),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
        )
        async with environment(tmp_path) as (sessions, client, headers):
            # 创建两个 shared 专职与一个 readonly 专职 Agent
            sp1_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "并发写专职一",
                        "default_model_id": 1,
                        "system_prompt": "w1",
                        "builtin_capabilities": ["code_execution"],
                        "delegation_card": {"delegation_mode": "auto_routable", "workspace_mode": "shared"},
                    },
                )
            ).json()["id"]
            sp2_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "并发写专职二",
                        "default_model_id": 1,
                        "system_prompt": "w2",
                        "builtin_capabilities": ["code_execution"],
                        "delegation_card": {"delegation_mode": "auto_routable", "workspace_mode": "shared"},
                    },
                )
            ).json()["id"]
            ro_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "只读专职",
                        "default_model_id": 1,
                        "system_prompt": "ro",
                        "builtin_capabilities": ["code_execution"],
                        "delegation_card": {"delegation_mode": "auto_routable", "workspace_mode": "readonly"},
                    },
                )
            ).json()["id"]

            sess = (await client.post("/api/v2/sessions", json={"title": "沙箱隔离测试"}, headers=headers)).json()
            session_id = sess["id"]

            # 1. 验证 READONLY 禁止提权，且 adhoc 默认 enable_code_execution=False -> readonly
            run1_id = (
                await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "test1"}, headers=headers)
            ).json()["id"]
            resolver = make_worker_tool_resolver(sessions)
            m1 = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-esc",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {"agent_id": ro_id, "task": "t", "instruction": "i", "workspace_mode": "shared"}
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-adhoc-ro",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {"role": "调研员", "task": "r", "instruction": "只读分析"},
                                        {"role": "程序员", "task": "c", "instruction": "写代码", "enable_code_execution": True},
                                    ]
                                },
                            }
                        ],
                    ),
                ]
            )
            paused1 = await execute_text_run(sessions, run1_id, m1, checkpoint, resolve_tools=resolver)
            assert paused1.state == RunState.INTERRUPTED
            children1 = (await client.get(f"/api/v2/runs/{run1_id}/children", headers=headers)).json()
            assert len(children1) == 2
            ro_adhoc = next(c for c in children1 if c["display_name"] == "调研员")
            iso_adhoc = next(c for c in children1 if c["display_name"] == "程序员")
            assert ro_adhoc["workspace_mode"] == AgentWorkspaceMode.READONLY.value
            assert iso_adhoc["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

            # 验证 READONLY 子运行工具装配硬裁剪（Write/Edit/Delete/Move/Publish 全被剔除）
            async with sessions() as db:
                ro_orm = await db.get(AgentRun, ro_adhoc["id"])
                assert ro_orm is not None
                assert is_readonly_workspace_run(ro_orm) is True
                mgr = SandboxSessionManager(settings=settings)
                from app.models.provider import ModelCatalog

                model_row = await db.get(ModelCatalog, 1)
                ctx = ToolSourceContext(sessions=sessions, model=model_row, sandbox_manager=mgr, settings=settings)
                ws_names = {s.name for s in await WorkspaceToolSource().specs(db, ro_orm, context=ctx)}
                sf_names = {s.name for s in await SessionFileToolSource().specs(db, ro_orm, context=ctx)}
                assert ws_names == {"read_workspace_file", "glob_workspace_files", "grep_workspace_files"}
                assert sf_names == {"list_session_files", "read_session_file"}

            await client.post(f"/api/v2/runs/{run1_id}/cancel", headers=headers)

            # 2. 验证并发波次多个 unpinned shared 专职自动升级为 ISOLATED，且真实 bwrap 沙箱 /workspace 与 /skills 隔离
            run2_id = (
                await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "test2"}, headers=headers)
            ).json()["id"]
            m2 = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-par-iso",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {"agent_id": sp1_id, "task": "w1", "instruction": "write 1"},
                                        {"agent_id": sp2_id, "task": "w2", "instruction": "write 2"},
                                    ]
                                },
                            }
                        ],
                    )
                ]
            )
            paused2 = await execute_text_run(sessions, run2_id, m2, checkpoint, resolve_tools=resolver)
            assert paused2.state == RunState.INTERRUPTED
            children2 = (await client.get(f"/api/v2/runs/{run2_id}/children", headers=headers)).json()
            assert len(children2) == 2
            assert all(c["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value for c in children2)

            async with sessions() as db:
                skill_zip = pack_package_zip({"SKILL.md": "---\nname: iso-skill\ndescription: iso\n---\n# body".encode("utf-8")})
                skill_row, _, _ = await import_skill_zip(db, 1, skill_zip, artifact_settings=settings.artifact)
            async with sessions.begin() as db:
                db.add(RunSkill(run_id=children2[0]["id"], skill_id=skill_row.id, skill_version=1, activated=True))

            async with sessions() as db:
                main_run = await db.get(AgentRun, run2_id)
                c_a = await db.get(AgentRun, children2[0]["id"])
                c_b = await db.get(AgentRun, children2[1]["id"])
                assert main_run is not None and c_a is not None and c_b is not None
                scope_main = resolve_sandbox_scope(main_run)
                scope_a = resolve_sandbox_scope(c_a)
                scope_b = resolve_sandbox_scope(c_b)
                assert scope_main.scope_key == f"u1:session:{session_id}"
                assert scope_a.scope_key == f"u1:session:{session_id}:sub:{c_a.thread_id}"
                assert scope_b.scope_key == f"u1:session:{session_id}:sub:{c_b.thread_id}"
                assert len({scope_main.scope_key, scope_a.scope_key, scope_b.scope_key}) == 3

            mgr = SandboxSessionManager(settings=settings)
            try:
                mgr.notify_run_skill_activated(c_a.id)
                h_main = await mgr.acquire_for_run(sessions, main_run, settings=settings)
                h_a = await mgr.acquire_for_run(sessions, c_a, settings=settings)
                h_b = await mgr.acquire_for_run(sessions, c_b, settings=settings)
                await h_a.instance.write_file("only_a.txt", b"secret-a")
                assert (await h_a.instance.read_file("only_a.txt")) == b"secret-a"
                assert "only_a.txt" not in {e.path for e in await h_b.instance.list_files()}
                assert "only_a.txt" not in {e.path for e in await h_main.instance.list_files()}
                assert (h_a.instance.skills_dir / "iso-skill" / "SKILL.md").is_file() is True
                assert (h_b.instance.skills_dir / "iso-skill" / "SKILL.md").is_file() is False

                # 3. destroy_scope_sandbox 对 session_id 进行全量级联清理（包含主租约和所有 :sub:* 租约）
                async with sessions() as db:
                    before_leases = list((await db.scalars(sa_select(SandboxLease).where(SandboxLease.session_id == session_id))).all())
                    assert len(before_leases) == 3
                await destroy_scope_sandbox(sessions, owner_id=1, session_id=session_id, backend=mgr._backend, settings=settings)
                async with sessions() as db:
                    after_leases = list((await db.scalars(sa_select(SandboxLease).where(SandboxLease.session_id == session_id))).all())
                    assert len(after_leases) == 3
                    assert all(item.state == SandboxLeaseState.DESTROYED and item.sandbox_id is None for item in after_leases)
            finally:
                await mgr.aclose()

    asyncio.run(exercise())


def test_long_horizon_reactive_wait_any_none_await_send_message_cancel_and_limits(tmp_path: Path) -> None:
    """验证无默认低步数上限、wait=any/none、await_subagents、send_message_to_subagent 线程复用与记忆、cancel_subagent 及父终态级联清理。"""
    import json
    from app.core.enums.agent import AgentWorkspaceMode
    from app.core.enums.tool import SandboxLeaseState

    async def exercise() -> None:
        checkpoint = tmp_path / "long-horizon-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            from app.services.agents.service import ensure_system_default_agent

            async with sessions() as db:
                await ensure_system_default_agent(db, fallback_owner_id=1)
            # 1. 验证默认主控 max_model_calls=None / max_tool_calls=None 且 adhoc 继承上限不截断到 24/32
            default_id = (await client.get("/api/v2/platform/default-agent", headers=headers)).json()["id"]
            async with sessions() as db:
                default_row = await db.get(AgentConfig, default_id)
                assert default_row is not None
                assert default_row.max_model_calls is None
                assert default_row.max_tool_calls is None

            sess = (await client.post("/api/v2/sessions", json={"title": "长程异步编排"}, headers=headers)).json()
            session_id = sess["id"]

            # 2. 创建高预算 run（>32 且可选无上限），执行 wait='none' -> await_subagents(wait='any') -> cancel_subagent -> send_message_to_subagent(wait=True)
            run_resp = await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "长程编排测试"}, headers=headers)
            parent_run_id = run_resp.json()["id"]
            async with sessions.begin() as db:
                p_row = await db.get(AgentRun, parent_run_id)
                assert p_row is not None
                p_row.max_model_calls = 150
                p_row.max_tool_calls = 200

            resolver = make_worker_tool_resolver(sessions)

            # 第一阶段：父 run 调用 delegate_to_agent(wait='none')，立即收到 dispatched 后进入 await_subagents(wait='any') 并挂起
            parent_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-bg-wave",
                                "name": "delegate_to_agent",
                                "args": {
                                    "wait": "none",
                                    "tasks": [
                                        {"role": "极速探索者", "task": "探索路径 A", "instruction": "执行探索 A", "enable_code_execution": True},
                                        {"role": "深度分析者", "task": "分析路径 B", "instruction": "执行分析 B"},
                                    ],
                                },
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-await-any",
                                "name": "await_subagents",
                                "args": {"wait": "any"},
                            }
                        ],
                    ),
                ]
            )
            paused = await execute_text_run(sessions, parent_run_id, parent_model, checkpoint, resolve_tools=resolver)
            assert paused.state == RunState.INTERRUPTED
            children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
            assert len(children) == 2
            child_a = next(c for c in children if c["display_name"] == "极速探索者")
            child_b = next(c for c in children if c["display_name"] == "深度分析者")
            assert child_a["max_model_calls"] == 150 and child_a["max_tool_calls"] == 200
            assert child_a["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

            # 执行完 child_a -> wait='any' 立即唤醒父运行（保留 child_b 在 pending_run_ids）
            done_a = await execute_text_run(
                sessions,
                child_a["id"],
                ScriptedChatModel(responses=[AIMessage(content="路径 A 发现关键线索 X-99")]),
                checkpoint,
                resolve_tools=resolver,
            )
            assert done_a.state == RunState.COMPLETED

            async with sessions() as db:
                int_any = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == parent_run_id, RunInterrupt.checkpoint_id == paused.checkpoint_id))
                assert int_any is not None
                assert int_any.state == InterruptState.RESOLVED
                assert (int_any.resolution or {}).get("wait_mode") == "any"
                assert [r["run_id"] for r in (int_any.resolution or {}).get("results", [])] == [child_a["id"]]
                assert (int_any.resolution or {}).get("pending_run_ids") == [child_b["id"]]

            # 父运行恢复：先 cancel_subagent(child_b)，再单独 send_message_to_subagent(child_a, wait=False)，然后尝试提前结束触发 completion guard，随后 await_subagents(wait='all')
            resumed_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "call-cancel-b", "name": "cancel_subagent", "args": {"run_id": child_b["id"]}},
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-followup-a",
                                "name": "send_message_to_subagent",
                                "args": {"run_id": child_a["id"], "message": "请基于 X-99 继续核验明细", "wait": False},
                            },
                        ],
                    ),
                    # 模型试图直接结束，completion guard 发现还有未完成的 followup_a，触发一次纠偏！
                    AIMessage(content="过早结束"),
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "call-await-leftover", "name": "await_subagents", "args": {"wait": "all"}}],
                    ),
                ]
            )
            paused2 = await execute_text_run(sessions, parent_run_id, resumed_model, checkpoint, resolve_tools=resolver, resume=True)
            assert paused2.state == RunState.INTERRUPTED

            all_children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
            b_now = next(c for c in all_children if c["id"] == child_b["id"])
            assert b_now["state"] == RunState.CANCELLED
            followup_a = next(c for c in all_children if c["id"] not in {child_a["id"], child_b["id"]})
            assert followup_a["display_name"] == "极速探索者"
            assert followup_a["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

            # 执行 followup_a 并检验其复用同一 thread_id，模型 seen_messages 中能看到上一轮答复 "路径 A 发现关键线索 X-99"！
            async with sessions() as db:
                a_orm = await db.get(AgentRun, child_a["id"])
                f_orm = await db.get(AgentRun, followup_a["id"])
                assert a_orm is not None and f_orm is not None
                assert a_orm.thread_id == f_orm.thread_id

            from tests.support.models import ResilientScriptedChatModel

            followup_model = ResilientScriptedChatModel(
                seen_messages=[],
                responses=[AIMessage(content="已基于 X-99 核验明细并确认。")],
            )
            done_f = await execute_text_run(sessions, followup_a["id"], followup_model, checkpoint, resolve_tools=resolver)
            assert done_f.state == RunState.COMPLETED
            assert any("路径 A 发现关键线索 X-99" in str(m.content) for m in followup_model.seen_messages[0])

            # 恢复父运行：先验证 await_subagents 对已终态子代理直接返回结果（不触发中断），再发起一个 wait='none' 后直接完成 -> 验证 parent COMPLETED 时自动级联取消遗留子代理
            final_model = ResilientScriptedChatModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "call-await-already-done", "name": "await_subagents", "args": {"run_ids": [followup_a["id"]]}}
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-orphan-bg",
                                "name": "delegate_to_agent",
                                "args": {"wait": "none", "tasks": [{"role": "遗留背景任务", "task": "bg", "instruction": "stay queued"}]},
                            }
                        ],
                    ),
                    AIMessage(content="全部核心探索已完成，允许退出。"),
                ],
            )
            completed_parent = await execute_text_run(sessions, parent_run_id, final_model, checkpoint, resolve_tools=resolver, resume=True)
            assert completed_parent.state == RunState.COMPLETED
            assert any(
                followup_a["id"] in str(m.content) and "已基于 X-99 核验明细并确认。" in str(m.content)
                for m in final_model.seen_messages[1]
            )
            final_children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
            orphan = next(c for c in final_children if c["display_name"] == "遗留背景任务")
            assert orphan["state"] == RunState.CANCELLED

    asyncio.run(exercise())


def test_discover_agents_weighted_and_explicit_only_delegation(tmp_path: Path) -> None:
    """验证 discover_agents 多词加权匹配及发现 explicit_only 后可直接调用 delegate_to_agent，不泄露到默认提示词。"""
    import json
    from app.models.provider import ModelCatalog
    from app.services.tools.registry import ToolContext

    async def exercise() -> None:
        checkpoint = tmp_path / "discover-explicit-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            explicit_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "跨境隐私审计师",
                        "description": "评估数据出境合规性",
                        "category": "安全合规",
                        "tags": ["GDPR", "隐私保护"],
                        "default_model_id": 1,
                        "system_prompt": "仅显式触发",
                        "delegation_card": {
                            "delegation_mode": "explicit_only",
                            "when_to_use": "涉及跨境数据传输合规审计时调用",
                            "non_goals": "绝不处理前端样式调试",
                        },
                    },
                )
            ).json()["id"]

            sess = (await client.post("/api/v2/sessions", json={"title": "发现与显式委派"}, headers=headers)).json()
            run_id = (await submit_agent_run(client, f"/api/v2/sessions/{sess['id']}/runs", json={"input_text": "隐私合规评估"}, headers=headers)).json()["id"]

            async with sessions() as db:
                run_row = await db.get(AgentRun, run_id)
                model_row = await db.get(ModelCatalog, 1)
                assert run_row is not None and model_row is not None
                specs = await DelegationToolSource().specs(
                    db,
                    run_row,
                    context=ToolSourceContext(sessions=sessions, model=model_row),
                )
            by_name = {s.name: s for s in specs}
            assert "discover_agents" in by_name
            fragment = by_name["delegate_to_agent"].prompt_fragment or ""
            assert f"agent_id={explicit_id}" not in fragment

            discover_tool = by_name["discover_agents"].factory(ToolContext(sessions=sessions, run_id=run_id, owner_id=1, lease_token="t-1"))
            # 多词非连续查询
            matched = json.loads(await discover_tool.ainvoke({"query": "GDPR 传输"}))
            assert any(m["agent_id"] == explicit_id for m in matched["matches"])
            # 确认 non_goals 不产生正面命中
            non_goal = json.loads(await discover_tool.ainvoke({"query": "前端样式调试"}))
            assert all(m["agent_id"] != explicit_id for m in non_goal["matches"])

            # 使用 delegate_to_agent 真实调用被发现的 explicit_only 智能体 -> allowed_ids 允许，挂起于 DELEGATION
            model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-exp-del",
                                "name": "delegate_to_agent",
                                "args": {"tasks": [{"agent_id": explicit_id, "task": "GDPR 评估", "instruction": "核验欧盟传输条款"}]},
                            }
                        ],
                    )
                ]
            )
            paused = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=make_worker_tool_resolver(sessions))
            assert paused.state == RunState.INTERRUPTED
            children = (await client.get(f"/api/v2/runs/{run_id}/children", headers=headers)).json()
            assert [c["agent_id"] for c in children] == [explicit_id]

    asyncio.run(exercise())
