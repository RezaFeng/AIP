# -*- coding: utf-8 -*-
"""验证 TaskList 单一真相源、事件推送与尾部注意力提醒。"""

import asyncio
import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import ToolException, tool
from pathlib import Path
from sqlalchemy import select
from app.core.enums.run import InterruptKind, RunCallKind, RunEventType, RunState, TaskItemStatus
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent
from app.schemas.run import RunOut
from app.schemas.task_list import (
    MAX_TASK_ITEMS,
    MAX_TASK_LIST_UPDATES_PER_RUN,
    MAX_TASK_TITLE_LENGTH,
    TASK_LIST_TOOL_NAME,
    active_task_id,
    format_task_list_markdown,
    has_unfinished_tasks,
    normalize_task_list,
    prepare_inherited_task_list,
    reconcile_task_list_for_terminal_state,
)
from app.services.harness.context import prepare_step_context
from app.services.harness.engine import execute_text_run
from app.services.harness.graph import RuntimeRunConfig
from app.services.harness.prompts import TASK_LIST_REMINDER_INTERVAL, build_system_prompt
from app.services.runs.events import append_model_boundary, append_text_delta
from app.services.runs.interrupts import persist_interrupt, resolve_interrupt
from app.services.runs.lifecycle import (
    acknowledge_cancel,
    claim_run,
    complete_run,
    create_run,
    fail_run,
    get_event_seq,
    request_cancel,
    resume_interrupted_run,
    timeout_run,
)
from app.services.runs.streaming.ag_ui import RunProjection, load_projection, projection_messages
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.builtin.task_list import TaskListToolSource
from app.services.tools.registry import ToolContext, ToolSpec, attach_tool_spec
from tests.support.ag_ui import environment, validate_frames


class FakeToolBindingChatModel(FakeMessagesListChatModel):
    seen_messages: list[list] = []

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.seen_messages.append(list(messages))
        output = self._next_message(messages)
        return ChatResult(generations=[ChatGeneration(message=output)])

    def _next_message(self, messages):
        response = self.responses[self.i]
        self.i += 1
        return response


def test_task_list_schema_validation_reconciliation_and_inheritance() -> None:
    normalized = normalize_task_list(
        [
            {"title": "  收集上下文资料  ", "status": "completed"},
            {"id": "step-analyze", "title": "分析关键指标", "status": "in_progress"},
            {"id": "step-report", "title": "生成结论摘要", "status": "pending"},
        ],
        revision=1,
        enforce_active_step=True,
    )
    assert normalized == {
        "version": 1,
        "revision": 1,
        "items": [
            {"id": "1", "title": "收集上下文资料", "status": "completed"},
            {"id": "step-analyze", "title": "分析关键指标", "status": "in_progress"},
            {"id": "step-report", "title": "生成结论摘要", "status": "pending"},
        ],
    }
    assert active_task_id(normalized) == "step-analyze"
    assert has_unfinished_tasks(normalized) is True
    rendered = format_task_list_markdown(normalized)
    assert "[✓] 1: 收集上下文资料 (completed)" in rendered
    assert "[→] step-analyze: 分析关键指标 (in_progress)" in rendered
    assert "[ ] step-report: 生成结论摘要 (pending)" in rendered
    assert "1/3" in rendered

    with pytest.raises(ValueError):
        normalize_task_list([], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list([{"title": "   ", "status": "pending"}], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list([{"title": "a" * (MAX_TASK_TITLE_LENGTH + 1), "status": "pending"}], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list(
            [{"id": "dup", "title": "第一步", "status": "in_progress"}, {"id": "dup", "title": "第二步", "status": "pending"}],
            revision=1,
        )

    with pytest.raises(ValueError):
        normalize_task_list([{"title": f"步骤{idx}", "status": "pending"} for idx in range(MAX_TASK_ITEMS + 1)], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list([{"title": "无效状态", "status": "unknown"}], revision=1)

    with pytest.raises(ValueError, match="in_progress"):
        normalize_task_list(
            [
                {"id": "1", "title": "第一步", "status": "in_progress"},
                {"id": "2", "title": "第二步", "status": "in_progress"},
            ],
            revision=1,
        )

    with pytest.raises(ValueError, match="in_progress"):
        normalize_task_list(
            [
                {"id": "1", "title": "第一步", "status": "completed"},
                {"id": "2", "title": "第二步", "status": "pending"},
            ],
            revision=1,
            enforce_active_step=True,
        )

    done_all = normalize_task_list(
        [
            {"id": "1", "title": "第一步", "status": "completed"},
            {"id": "2", "title": "第二步", "status": "skipped"},
        ],
        revision=2,
        enforce_active_step=True,
    )
    assert has_unfinished_tasks(done_all) is False
    assert active_task_id(done_all) is None

    snapshot = {
        "version": 1,
        "revision": 3,
        "items": [
            {"id": "1", "title": "准备数据", "status": "completed"},
            {"id": "2", "title": "执行统计", "status": "in_progress"},
            {"id": "3", "title": "汇总报告", "status": "pending"},
            {"id": "4", "title": "可选校验", "status": "skipped"},
        ],
    }

    reconciled_done, changed_done = reconcile_task_list_for_terminal_state(snapshot, RunState.COMPLETED)
    assert changed_done is True
    assert reconciled_done["revision"] == 4
    assert [item["status"] for item in reconciled_done["items"]] == ["completed", "completed", "pending", "skipped"]
    assert snapshot["items"][1]["status"] == "in_progress"

    reconciled_fail, changed_fail = reconcile_task_list_for_terminal_state(snapshot, RunState.FAILED)
    assert changed_fail is True
    assert reconciled_fail["revision"] == 4
    assert [item["status"] for item in reconciled_fail["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_timeout, changed_timeout = reconcile_task_list_for_terminal_state(snapshot, RunState.TIMED_OUT)
    assert changed_timeout is True
    assert reconciled_timeout["revision"] == 4
    assert [item["status"] for item in reconciled_timeout["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_cancel, changed_cancel = reconcile_task_list_for_terminal_state(snapshot, RunState.CANCELLED)
    assert changed_cancel is True
    assert reconciled_cancel["revision"] == 4
    assert [item["status"] for item in reconciled_cancel["items"]] == ["completed", "skipped", "pending", "skipped"]

    unchanged, changed_running = reconcile_task_list_for_terminal_state(snapshot, RunState.RUNNING)
    assert changed_running is False
    assert unchanged == snapshot

    settled, changed_settled = reconcile_task_list_for_terminal_state(reconciled_done, RunState.COMPLETED)
    assert changed_settled is False
    assert settled["revision"] == 4
    assert settled == reconciled_done

    assert prepare_inherited_task_list(done_all, RunState.COMPLETED) is None

    inherited_from_fail = prepare_inherited_task_list(reconciled_fail, RunState.FAILED)
    assert inherited_from_fail is not None
    assert inherited_from_fail["revision"] == 1
    assert [item["status"] for item in inherited_from_fail["items"]] == ["completed", "in_progress", "pending", "pending"]

    inherited_from_cancel = prepare_inherited_task_list(reconciled_cancel, RunState.CANCELLED)
    assert inherited_from_cancel is not None
    assert inherited_from_cancel["revision"] == 1
    assert [item["status"] for item in inherited_from_cancel["items"]] == ["completed", "in_progress", "pending", "pending"]

    inherited_from_partial_done = prepare_inherited_task_list(reconciled_done, RunState.COMPLETED)
    assert inherited_from_partial_done is not None
    assert inherited_from_partial_done["revision"] == 1
    assert [item["status"] for item in inherited_from_partial_done["items"]] == ["completed", "completed", "in_progress", "skipped"]


@pytest.mark.slow
def test_task_list_tool_returns_markdown_artifact_and_enforces_limits(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="拆解复杂任务并执行",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                    max_tool_calls=1,
                )
                claimed = await claim_run(db, run.id)
                lease_token = claimed.lease_token

                resolver = make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))
                resolved = await resolver(db, claimed)
                tools, interrupt_on = resolved.tools, resolved.interrupt_on
                assert [t.name for t in tools] == [TASK_LIST_TOOL_NAME]
                assert interrupt_on == {}

                text_only_model = ModelCatalog(
                    id=99,
                    provider_id=1,
                    external_id="text-only",
                    display_name="纯文本模型",
                    verified_capabilities=["text"],
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(text_only_model)
                await db.flush()
                no_tool_run = await create_run(
                    db,
                    1,
                    input_text="仅文本",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=99,
                )
                no_tools = (await resolver(db, no_tool_run)).tools
                assert no_tools == []

                cfg = RuntimeRunConfig.from_run(claimed, tools)
                prompt_a = build_system_prompt(
                    agent_instructions=cfg.system_prompt,
                    tool_names=cfg.tool_names,
                    tool_prompt_fragments=cfg.tool_prompt_fragments,
                )
                prompt_b = build_system_prompt(
                    agent_instructions=cfg.system_prompt,
                    tool_names=cfg.tool_names,
                    tool_prompt_fragments=cfg.tool_prompt_fragments,
                )
                assert prompt_a == prompt_b
                assert TASK_LIST_TOOL_NAME in prompt_a

                plan_tool = tools[0]

            msg = await plan_tool.ainvoke(
                {
                    "id": "tc-init",
                    "name": TASK_LIST_TOOL_NAME,
                    "args": {
                        "tasks": [
                            {"id": "s1", "title": "读取数据", "status": "completed"},
                            {"id": "s2", "title": "计算指标", "status": "in_progress"},
                            {"id": "s3", "title": "输出结论", "status": "pending"},
                        ]
                    },
                    "type": "tool_call",
                }
            )
            assert isinstance(msg, ToolMessage)
            assert msg.status != "error"
            assert "[✓] s1: 读取数据 (completed)" in msg.content
            assert "[→] s2: 计算指标 (in_progress)" in msg.content
            assert "[ ] s3: 输出结论 (pending)" in msg.content
            assert "1/3" in msg.content
            assert isinstance(msg.artifact, dict)
            assert msg.artifact["revision"] == 1

            bad_msg = await plan_tool.ainvoke(
                {
                    "id": "tc-bad",
                    "name": TASK_LIST_TOOL_NAME,
                    "args": {
                        "tasks": [
                            {"id": "s1", "title": "读取数据", "status": "completed"},
                            {"id": "s2", "title": "计算指标", "status": "pending"},
                        ]
                    },
                    "type": "tool_call",
                }
            )
            assert isinstance(bad_msg, ToolMessage)
            assert "in_progress" in str(bad_msg.content)

            async with sessions.begin() as db:
                await request_cancel(db, claimed.id, 1)
                await acknowledge_cancel(db, claimed.id, lease_token)
                exec_run = await create_run(
                    db,
                    1,
                    input_text="拆解复杂任务并执行",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                    max_tool_calls=1,
                )

            fake_model = FakeToolBindingChatModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call_plan_1",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"title": "第一步：读取资料", "status": "in_progress"},
                                        {"title": "第二步：交叉核对", "status": "pending"},
                                        {"title": "第三步：生成结论", "status": "pending"},
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call_plan_2",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"title": "第一步：读取资料", "status": "completed"},
                                        {"title": "第二步：交叉核对", "status": "in_progress"},
                                        {"title": "第三步：生成结论", "status": "pending"},
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(content="全部核心步骤已交付。"),
                ],
            )

            finished = await execute_text_run(
                sessions,
                exec_run.id,
                fake_model,
                tmp_path / "checkpoints",
                resolve_tools=make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),)),
            )
            assert finished.state == RunState.COMPLETED
            assert finished.tool_call_count == 0
            assert finished.task_list == {
                "version": 1,
                "revision": 3,
                "items": [
                    {"id": "1", "title": "第一步：读取资料", "status": "completed"},
                    {"id": "2", "title": "第二步：交叉核对", "status": "completed"},
                    {"id": "3", "title": "第三步：生成结论", "status": "pending"},
                ],
            }

            async with sessions() as db:
                seq = await get_event_seq(db, finished.id)
                out = RunOut.from_run(finished, seq)
                assert out.task_list is not None
                assert out.task_list.revision == 3
                assert [item.status for item in out.task_list.items] == [
                    TaskItemStatus.COMPLETED,
                    TaskItemStatus.COMPLETED,
                    TaskItemStatus.PENDING,
                ]
                tool_events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == finished.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_STARTED,
                        )
                    )
                ).all()
                assert tool_events and all((ev.details or {}).get("call_kind") == RunCallKind.PLAN for ev in tool_events)

            async with sessions.begin() as db:
                capped_run = await create_run(
                    db,
                    1,
                    input_text="测试更新上限",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                capped_claimed = await claim_run(db, capped_run.id)
                resolver = make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))
                capped_tools = (await resolver(db, capped_claimed)).tools
                capped_plan_tool = capped_tools[0]

            for step in range(MAX_TASK_LIST_UPDATES_PER_RUN):
                _, snap = await capped_plan_tool.coroutine(
                    tasks=[{"id": "1", "title": f"步骤更新 {step + 1}", "status": "in_progress"}]
                )
                assert snap["revision"] == step + 1

            with pytest.raises(ToolException, match="上限"):
                await capped_plan_tool.coroutine(tasks=[{"id": "1", "title": "超限更新", "status": "completed"}])

            async with sessions.begin() as db:
                await request_cancel(db, capped_claimed.id, 1)
                await acknowledge_cancel(db, capped_claimed.id, capped_claimed.lease_token)
                refreshed = await db.get(AgentRun, capped_claimed.id)
                assert refreshed.state == RunState.CANCELLED
                assert refreshed.task_list["items"][0]["status"] == "skipped"
                assert refreshed.task_list["revision"] == MAX_TASK_LIST_UPDATES_PER_RUN + 1

            with pytest.raises(ValueError, match="工具授权已失效"):
                await ToolContext(sessions, capped_claimed.id, 1, capped_claimed.lease_token).require_active(
                    db, enabled=lambda current: current.id == capped_claimed.id
                )

    asyncio.run(exercise())


@pytest.mark.slow
def test_ephemeral_tail_recitation_preserves_message_history(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="长任务",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed = await claim_run(db, run.id)
                config = RuntimeRunConfig.from_run(claimed, [])

            task_snapshot = normalize_task_list(
                [
                    {"id": "s1", "title": "收集数据", "status": "completed"},
                    {"id": "s2", "title": "执行计算", "status": "in_progress"},
                    {"id": "s3", "title": "汇总报告", "status": "pending"},
                ],
                revision=2,
            )

            recent_messages = [
                HumanMessage(content="请完成三步分析"),
                ToolMessage(content="ok", tool_call_id="c1", name=TASK_LIST_TOOL_NAME),
                ToolMessage(content="calc result", tool_call_id="c2", name="calc_tool"),
            ]
            prepared_fresh, _, _ = await prepare_step_context(
                {
                    "messages": recent_messages,
                    "deferred_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                    "task_list": task_snapshot,
                    "steps_since_task_update": 1,
                },
                system_prompt_text=build_system_prompt(agent_instructions=config.system_prompt, tool_names=config.tool_names),
                context_window=config.context_window,
                max_output_tokens=config.max_output_tokens,
                request_input_budget=config.request_input_budget(),
                compaction_input_budget=config.compaction_input_budget(),
                compaction_trigger_tokens=config.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=[],
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                summarizer=None,
                budget_observer=None,
            )
            assert "<system-reminder>" not in str(prepared_fresh.messages[-1].content)

            prepared_stale, _, _ = await prepare_step_context(
                {
                    "messages": recent_messages,
                    "deferred_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                    "task_list": task_snapshot,
                    "steps_since_task_update": TASK_LIST_REMINDER_INTERVAL,
                },
                system_prompt_text=build_system_prompt(agent_instructions=config.system_prompt, tool_names=config.tool_names),
                context_window=config.context_window,
                max_output_tokens=config.max_output_tokens,
                request_input_budget=config.request_input_budget(),
                compaction_input_budget=config.compaction_input_budget(),
                compaction_trigger_tokens=config.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=[],
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                summarizer=None,
                budget_observer=None,
            )
            assert "<system-reminder>" in str(prepared_stale.messages[-1].content)
            assert "s2: 执行计算 (in_progress)" in str(prepared_stale.messages[-1].content)
            assert recent_messages[-1].content == "calc result"
            assert prepared_stale.messages[:-1] == recent_messages[:-1]

            inherited_messages = [HumanMessage(content="继续完成剩余步骤")]
            prepared_inherited, _, _ = await prepare_step_context(
                {
                    "messages": inherited_messages,
                    "deferred_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                    "task_list": task_snapshot,
                    "steps_since_task_update": 0,
                },
                system_prompt_text=build_system_prompt(agent_instructions=config.system_prompt, tool_names=config.tool_names),
                context_window=config.context_window,
                max_output_tokens=config.max_output_tokens,
                request_input_budget=config.request_input_budget(),
                compaction_input_budget=config.compaction_input_budget(),
                compaction_trigger_tokens=config.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=[],
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                summarizer=None,
                budget_observer=None,
            )
            assert "<system-reminder>" in str(prepared_inherited.messages[-1].content)
            assert inherited_messages[-1].content == "继续完成剩余步骤"

            tight_config = RuntimeRunConfig.from_run(claimed, [], context_window=6144)
            summarized_inputs: list[list] = []

            async def fake_summarizer(seed: list) -> str:
                summarized_inputs.append(list(seed))
                return "已压缩较早历史"

            long_history = [
                HumanMessage(id="h1", content="需求背景：" + ("分析季度财务报表营收成本毛利率与现金流变化趋势；" * 40)),
                AIMessage(id="a1", content="第一阶段记录：" + ("已核对各事业部收入口径并排查异常波动科目；" * 40)),
                HumanMessage(id="h2", content="补充约束：" + ("对比去年同期并拆解区域渠道占比及大客户贡献；" * 40)),
                AIMessage(id="a2", content="第二阶段记录：" + ("已完成华东华南华北核心渠道的同比环比汇总；" * 40)),
                HumanMessage(id="h3", content="继续分析：" + ("补充重点产品线毛利结构与费用率变化说明；" * 4)),
                AIMessage(id="a3", content="第三阶段记录：" + ("已整理研发销售管理三费明细并生成校验表；" * 4)),
                HumanMessage(id="h4", content="请推进剩余步骤"),
            ]
            prepared_compacted, removals, summary_text = await prepare_step_context(
                {
                    "messages": long_history,
                    "deferred_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                    "task_list": task_snapshot,
                    "steps_since_task_update": TASK_LIST_REMINDER_INTERVAL,
                },
                system_prompt_text=build_system_prompt(agent_instructions=tight_config.system_prompt, tool_names=tight_config.tool_names),
                context_window=tight_config.context_window,
                max_output_tokens=tight_config.max_output_tokens,
                request_input_budget=tight_config.request_input_budget(),
                compaction_input_budget=tight_config.compaction_input_budget(),
                compaction_trigger_tokens=tight_config.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=[],
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                summarizer=fake_summarizer,
                budget_observer=None,
            )
            assert summary_text == "已压缩较早历史"
            assert len(removals) >= 2
            assert summarized_inputs
            assert all("<system-reminder>" not in str(m.content) for m in summarized_inputs[0])
            assert "<system-reminder>" in str(prepared_compacted.messages[-1].content)

    asyncio.run(exercise())


@pytest.mark.slow
def test_step_linked_tool_calls_and_ag_ui_projection(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="按步骤执行工具",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )

            async def resolve_tools(db, active_run):
                tl_tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, active_run)).tools

                @tool("demo_echo", description="返回测试回显")
                async def demo_echo(text: str) -> str:
                    return f"echo:{text}"

                attach_tool_spec(
                    demo_echo,
                    ToolSpec(
                        name="demo_echo",
                        factory=lambda _c: demo_echo,
                        enabled=lambda current: current.id == active_run.id,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                    ),
                )
                return [*tl_tools, demo_echo], {}

            model = FakeToolBindingChatModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-plan-1",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"id": "step-1", "title": "准备输入", "status": "in_progress"},
                                        {"id": "step-2", "title": "输出总结", "status": "pending"},
                                    ]
                                },
                            },
                            {
                                "id": "tc-echo-1",
                                "name": "demo_echo",
                                "args": {"text": "one"},
                            },
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-plan-2",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"id": "step-1", "title": "准备输入", "status": "completed"},
                                        {"id": "step-2", "title": "输出总结", "status": "in_progress"},
                                    ]
                                },
                            },
                            {
                                "id": "tc-echo-2",
                                "name": "demo_echo",
                                "args": {"text": "two"},
                            },
                        ],
                    ),
                    AIMessage(content="两个步骤都已完成。"),
                ],
            )

            finished = await execute_text_run(
                sessions,
                run.id,
                model,
                tmp_path / "checkpoints",
                resolve_tools=resolve_tools,
            )
            assert finished.state == RunState.COMPLETED
            assert finished.task_list is not None
            assert finished.task_list["revision"] == 3
            assert [item["status"] for item in finished.task_list["items"]] == ["completed", "completed"]

            async with sessions() as db:
                started_events = (
                    await db.scalars(
                        select(AgentRunEvent)
                        .where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_STARTED,
                            AgentRunEvent.tool_name == "demo_echo",
                        )
                        .order_by(AgentRunEvent.sequence)
                    )
                ).all()
                assert [ev.details.get("task_id") for ev in started_events] == ["step-1", "step-2"]

                _, frames = await load_projection(db, finished)
                events = validate_frames(frames)
                call_snapshots = [
                    e for e in events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"
                ]
                running_task_ids = [
                    e["content"].get("taskId") for e in call_snapshots if e["content"].get("status") == "running"
                ]
                assert running_task_ids == ["step-1", "step-2"]
                succeeded_task_ids = [
                    e["content"].get("taskId") for e in call_snapshots if e["content"].get("status") == "succeeded"
                ]
                assert succeeded_task_ids == ["step-1", "step-2"]

    asyncio.run(exercise())


@pytest.mark.slow
def test_cross_run_task_list_inheritance_and_clean_reset(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            ckpt_dir = tmp_path / "checkpoints"
            resolver = make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))

            async with sessions.begin() as db:
                run1 = await create_run(
                    db,
                    1,
                    input_text="执行三步任务",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )

            class FailAfterPlanModel(FakeToolBindingChatModel):
                def _next_message(self, messages):
                    if self.i == 0:
                        self.i += 1
                        return self.responses[0]
                    raise RuntimeError("boom")

            model1 = FailAfterPlanModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "r1-plan-1",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"id": "t1", "title": "步骤一", "status": "completed"},
                                        {"id": "t2", "title": "步骤二", "status": "in_progress"},
                                        {"id": "t3", "title": "步骤三", "status": "pending"},
                                    ]
                                },
                            }
                        ],
                    )
                ],
            )
            failed_run1 = await execute_text_run(sessions, run1.id, model1, ckpt_dir, resolve_tools=resolver)
            assert failed_run1.state == RunState.FAILED
            assert failed_run1.task_list is not None
            assert [item["status"] for item in failed_run1.task_list["items"]] == ["completed", "failed", "pending"]

            async with sessions.begin() as db:
                run2 = await create_run(
                    db,
                    1,
                    input_text="继续",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )

            model2 = FakeToolBindingChatModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "r2-plan-1",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"id": "t1", "title": "步骤一", "status": "completed"},
                                        {"id": "t2", "title": "步骤二", "status": "completed"},
                                        {"id": "t3", "title": "步骤三", "status": "completed"},
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(content="全部续跑完成。"),
                ],
            )
            finished_run2 = await execute_text_run(sessions, run2.id, model2, ckpt_dir, resolve_tools=resolver)
            assert finished_run2.state == RunState.COMPLETED
            assert finished_run2.task_list is not None
            assert [item["status"] for item in finished_run2.task_list["items"]] == ["completed", "completed", "completed"]
            assert model2.seen_messages
            assert "<system-reminder>" in str(model2.seen_messages[0][-1].content)
            assert "t2: 步骤二 (in_progress)" in str(model2.seen_messages[0][-1].content)

            async with sessions() as db:
                r2_tl_events = (
                    await db.scalars(
                        select(AgentRunEvent)
                        .where(
                            AgentRunEvent.run_id == run2.id,
                            AgentRunEvent.event_type == RunEventType.TASK_LIST_UPDATED,
                        )
                        .order_by(AgentRunEvent.sequence)
                    )
                ).all()
                assert len(r2_tl_events) == 2
                assert r2_tl_events[0].details["revision"] == 1
                assert [item["status"] for item in r2_tl_events[0].details["items"]] == ["completed", "in_progress", "pending"]
                assert r2_tl_events[1].details["revision"] == 2

            async with sessions.begin() as db:
                run3 = await create_run(
                    db,
                    1,
                    input_text="谢谢，再问个简单问题",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )

            model3 = FakeToolBindingChatModel(seen_messages=[], responses=[AIMessage(content="好的，随时为您服务。")])
            finished_run3 = await execute_text_run(sessions, run3.id, model3, ckpt_dir, resolve_tools=resolver)
            assert finished_run3.state == RunState.COMPLETED
            assert finished_run3.task_list is None
            assert "[Harness 任务进度锚点]" not in str(model3.seen_messages[0][-1].content)

    asyncio.run(exercise())


@pytest.mark.slow
def test_task_list_ag_ui_projection_approval_and_terminal_states(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="带审批的多步任务",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed = await claim_run(db, run.id)
                token = claimed.lease_token
                tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, claimed)).tools
                plan_tool = tools[0]

            _, snap1 = await plan_tool.coroutine(
                tasks=[
                    {"id": "t1", "title": "加载参数", "status": "completed"},
                    {"id": "t2", "title": "调用外部写工具", "status": "in_progress"},
                    {"id": "t3", "title": "整理输出", "status": "pending"},
                ]
            )
            assert snap1["revision"] == 1

            async with sessions.begin() as db:
                await persist_interrupt(
                    db,
                    claimed.id,
                    token,
                    "ckpt-1",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": "write_tool", "arguments_hash": "a" * 64}]},
                )
                projection_mid, frames_mid = await load_projection(db, claimed)
                events_mid = validate_frames(frames_mid)
                task_events_mid = [
                    e for e in events_mid if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.tasks"
                ]
                assert len(task_events_mid) == 1
                assert task_events_mid[0]["content"]["items"][1]["status"] == "in_progress"
                assert projection_mid.identity("task-list") == task_events_mid[0]["messageId"]

                await resolve_interrupt(db, claimed.id, 1, "approve")
                resumed = await resume_interrupted_run(db, claimed.id)
                resumed_token = resumed.lease_token

            async with sessions.begin() as db:
                resumed_tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, resumed)).tools
                plan_tool_resumed = resumed_tools[0]

            _, snap2 = await plan_tool_resumed.coroutine(
                tasks=[
                    {"id": "t1", "title": "加载参数", "status": "completed"},
                    {"id": "t2", "title": "调用外部写工具", "status": "completed"},
                    {"id": "t3", "title": "整理输出", "status": "in_progress"},
                ]
            )
            assert snap2["revision"] == 2

            async with sessions.begin() as db:
                await append_model_boundary(db, resumed.id, resumed_token, "model-final")
                await append_text_delta(db, resumed.id, resumed_token, "已全部完成。")
                await complete_run(db, resumed.id, resumed_token, final_text="已全部完成。")
                db_run = await db.get(AgentRun, resumed.id)
                assert db_run.task_list["items"][2]["status"] == "completed"
                assert db_run.task_list["revision"] == 3

                _, frames = await load_projection(db, db_run)
                events = validate_frames(frames)
                task_snapshots = [
                    e for e in events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.tasks"
                ]
                assert len(task_snapshots) == 3
                assert len({e["messageId"] for e in task_snapshots}) == 1
                assert task_snapshots[-1]["content"]["items"][2]["status"] == "completed"
                assert task_snapshots[-1]["content"]["revision"] == 3
                assert not [e for e in events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"]

                public_msgs = projection_messages(frames)
                task_msgs = [m for m in public_msgs if m["role"] == "activity" and m["activityType"] == "y-point.tasks"]
                assert len(task_msgs) == 1
                assert task_msgs[0]["content"]["items"][2]["status"] == "completed"

                source = (
                    await db.scalars(
                        select(AgentRunEvent).where(AgentRunEvent.run_id == db_run.id).order_by(AgentRunEvent.sequence)
                    )
                ).all()
                replayed: list[dict] = []
                proj = RunProjection(db_run)
                for ev in source:
                    replayed.extend(proj.feed(ev))
                assert replayed == frames

            async with sessions.begin() as db:
                failed_run = await create_run(
                    db,
                    1,
                    input_text="失败终态收敛",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                failed_claimed = await claim_run(db, failed_run.id)
                failed_tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, failed_claimed)).tools

            await failed_tools[0].coroutine(
                tasks=[
                    {"id": "1", "title": "步骤一", "status": "completed"},
                    {"id": "2", "title": "步骤二", "status": "in_progress"},
                    {"id": "3", "title": "步骤三", "status": "pending"},
                ]
            )

            async with sessions.begin() as db:
                await fail_run(db, failed_claimed.id, failed_claimed.lease_token, "model_error")
                db_failed = await db.get(AgentRun, failed_claimed.id)
                assert [item["status"] for item in db_failed.task_list["items"]] == ["completed", "failed", "pending"]
                assert db_failed.task_list["revision"] == 2
                _, fail_frames = await load_projection(db, db_failed)
                fail_events = validate_frames(fail_frames)
                last_tasks = [e for e in fail_events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.tasks"][-1]
                assert [item["status"] for item in last_tasks["content"]["items"]] == ["completed", "failed", "pending"]
                assert last_tasks["content"]["revision"] == 2

            async with sessions.begin() as db:
                timeout_target = await create_run(
                    db,
                    1,
                    input_text="超时终态收敛",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                timeout_claimed = await claim_run(db, timeout_target.id)
                timeout_tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, timeout_claimed)).tools

            await timeout_tools[0].coroutine(tasks=[{"id": "1", "title": "耗时步骤", "status": "in_progress"}])

            async with sessions.begin() as db:
                await timeout_run(db, timeout_claimed.id, timeout_claimed.lease_token, "execution_timeout")
                db_timed_out = await db.get(AgentRun, timeout_claimed.id)
                assert db_timed_out.task_list["items"][0]["status"] == "failed"
                assert db_timed_out.task_list["revision"] == 2

    asyncio.run(exercise())


@pytest.mark.slow
def test_uninitialized_multi_step_loop_emits_todowrite_reminder_at_interval(tmp_path: Path) -> None:
    assert TASK_LIST_TOOL_NAME not in build_system_prompt(agent_instructions="纯文本助手。", tool_names=())

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                unit_run = await create_run(
                    db,
                    1,
                    input_text="先查资料，再整理大纲，最后生成报告",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed = await claim_run(db, unit_run.id)
                tl_tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, claimed)).tools
                config = RuntimeRunConfig.from_run(claimed, tl_tools)

            base_prompt = build_system_prompt(agent_instructions=config.system_prompt, tool_names=config.tool_names)
            allowed = frozenset(t.name for t in tl_tools)
            turn_msgs = [
                HumanMessage(content="先查资料，再整理大纲，最后生成报告"),
                ToolMessage(content="probe result", tool_call_id="c1", name="demo_echo"),
            ]

            for steps in range(TASK_LIST_REMINDER_INTERVAL):
                prepared_early, _, _ = await prepare_step_context(
                    {
                        "messages": turn_msgs,
                        "deferred_tool_selection": {},
                        "active_skill_state": {},
                        "summary": "",
                        "task_list": None,
                        "steps_since_task_update": steps,
                    },
                    system_prompt_text=base_prompt,
                    context_window=config.context_window,
                    max_output_tokens=config.max_output_tokens,
                    request_input_budget=config.request_input_budget(),
                    compaction_input_budget=config.compaction_input_budget(),
                    compaction_trigger_tokens=config.compaction_summarization_limits()[0],
                    sessions=sessions,
                    run_id=claimed.id,
                    all_tools=tl_tools,
                    deferred_tools={},
                    tool_specs={},
                    allowed_names=allowed,
                    summarizer=None,
                    budget_observer=None,
                )
                assert "<system-reminder>" not in str(prepared_early.messages[-1].content)

            prepared_nudge, _, _ = await prepare_step_context(
                {
                    "messages": turn_msgs,
                    "deferred_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                    "task_list": None,
                    "steps_since_task_update": TASK_LIST_REMINDER_INTERVAL,
                },
                system_prompt_text=base_prompt,
                context_window=config.context_window,
                max_output_tokens=config.max_output_tokens,
                request_input_budget=config.request_input_budget(),
                compaction_input_budget=config.compaction_input_budget(),
                compaction_trigger_tokens=config.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=tl_tools,
                deferred_tools={},
                tool_specs={},
                allowed_names=allowed,
                summarizer=None,
                budget_observer=None,
            )
            assert "<system-reminder>" in str(prepared_nudge.messages[-1].content)
            assert TASK_LIST_TOOL_NAME in str(prepared_nudge.messages[-1].content)
            assert turn_msgs[-1].content == "probe result"

            prepared_without_tool, _, _ = await prepare_step_context(
                {
                    "messages": turn_msgs,
                    "deferred_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                    "task_list": None,
                    "steps_since_task_update": TASK_LIST_REMINDER_INTERVAL,
                },
                system_prompt_text=base_prompt,
                context_window=config.context_window,
                max_output_tokens=config.max_output_tokens,
                request_input_budget=config.request_input_budget(),
                compaction_input_budget=config.compaction_input_budget(),
                compaction_trigger_tokens=config.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=[],
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                summarizer=None,
                budget_observer=None,
            )
            assert "<system-reminder>" not in str(prepared_without_tool.messages[-1].content)

            async with sessions.begin() as db:
                await request_cancel(db, claimed.id, 1)
                await acknowledge_cancel(db, claimed.id, claimed.lease_token)
                exec_run = await create_run(
                    db,
                    1,
                    input_text="先查资料，再整理大纲，最后生成报告",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="你是执行助手。",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )

            async def resolve_tools(db, active_run):
                plan_tools = (await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, active_run)).tools

                @tool("demo_echo", description="返回测试回显")
                async def demo_echo(text: str) -> str:
                    return f"echo:{text}"

                attach_tool_spec(
                    demo_echo,
                    ToolSpec(
                        name="demo_echo",
                        factory=lambda _c: demo_echo,
                        enabled=lambda current: current.id == active_run.id,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                    ),
                )
                return [*plan_tools, demo_echo], {}

            model = FakeToolBindingChatModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "tc-1", "name": "demo_echo", "args": {"text": "one"}}],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "tc-2", "name": "demo_echo", "args": {"text": "two"}}],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "tc-3", "name": "demo_echo", "args": {"text": "three"}}],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-plan",
                                "name": TASK_LIST_TOOL_NAME,
                                "args": {
                                    "tasks": [
                                        {"id": "step-1", "title": "搜集背景资料", "status": "completed"},
                                        {"id": "step-2", "title": "整理大纲", "status": "in_progress"},
                                        {"id": "step-3", "title": "生成文档", "status": "pending"},
                                    ]
                                },
                            },
                            {"id": "tc-4", "name": "demo_echo", "args": {"text": "four"}},
                        ],
                    ),
                    AIMessage(content="全部步骤已完成。"),
                ],
            )

            finished = await execute_text_run(
                sessions,
                exec_run.id,
                model,
                tmp_path / "checkpoints",
                resolve_tools=resolve_tools,
            )
            assert finished.state == RunState.COMPLETED
            assert len(model.seen_messages) == 5
            assert "<system-reminder>" not in str(model.seen_messages[0][-1].content)
            assert "<system-reminder>" not in str(model.seen_messages[1][-1].content)
            assert "<system-reminder>" not in str(model.seen_messages[2][-1].content)
            assert "<system-reminder>" in str(model.seen_messages[3][-1].content)
            assert TASK_LIST_TOOL_NAME in str(model.seen_messages[3][-1].content)
            assert "<system-reminder>" not in str(model.seen_messages[4][-1].content)
            assert finished.task_list is not None
            assert finished.task_list["revision"] == 2
            assert [item["status"] for item in finished.task_list["items"]] == ["completed", "completed", "pending"]

            async with sessions() as db:
                echo_events = (
                    await db.scalars(
                        select(AgentRunEvent)
                        .where(
                            AgentRunEvent.run_id == exec_run.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_STARTED,
                            AgentRunEvent.tool_name == "demo_echo",
                        )
                        .order_by(AgentRunEvent.sequence)
                    )
                ).all()
                assert [(ev.details or {}).get("task_id") for ev in echo_events] == [None, None, None, "step-2"]

    asyncio.run(exercise())
