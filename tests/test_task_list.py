# -*- coding: utf-8 -*-
"""验证动态 TaskList 校验、运行期持久化、终态收敛、预算豁免与 AG-UI 1.0 投影。"""

import asyncio
import json
from pathlib import Path
from uuid import uuid4

import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import ToolException

from app.core.enums.run import RunCallKind, RunEventType, RunState, TaskItemStatus
from app.models.run import AgentRun
from app.models.run import AgentRunEvent
from app.models.provider import ModelCatalog
from app.schemas.run import RunOut
from app.schemas.task_list import (
    MAX_TASK_ITEMS,
    MAX_TASK_LIST_UPDATES_PER_RUN,
    MAX_TASK_TITLE_LENGTH,
    TASK_LIST_TOOL_NAME,
    normalize_task_list,
    reconcile_task_list_for_terminal_state,
)
from app.services.runtime.ag_ui_projection import RunProjection, load_projection, projection_messages
from app.services.runtime.calls import load_run_calls
from app.services.runtime.executor import execute_text_run
from app.services.runtime.manager import (
    acknowledge_cancel,
    append_model_boundary,
    append_text_delta,
    append_tool_event,
    claim_run,
    complete_run,
    create_run,
    fail_run,
    get_event_seq,
    request_cancel,
    reserve_tool_call,
    resume_interrupted_run,
    timeout_run,
)
from app.core.enums.run import InterruptKind
from app.services.runtime.interrupts import persist_interrupt, resolve_interrupt
from app.services.runtime.recovery import can_rewind_failed_run
from app.services.runtime.adapter import RuntimeRunConfig, build_system_prompt
from app.services.tools.registry import ToolContext
from app.services.runtime.worker_tools import TaskListToolSource, make_worker_tool_resolver
from tests.test_ag_ui import environment, validate_frames


class FakeToolBindingChatModel(FakeMessagesListChatModel):
    """支持 bind_tools 的测试替身模型。"""

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        output = self._next_message(messages)
        return ChatResult(generations=[ChatGeneration(message=output)])

    def _next_message(self, messages):
        response = self.responses[self.i]
        self.i += 1
        return response


def test_normalize_task_list_validation_and_defaults() -> None:
    """规范化函数应分配默认顺序 ID、裁剪空白并拒绝越界或不合法输入。"""
    normalized = normalize_task_list(
        [
            {"title": "  收集上下文资料  ", "status": "completed"},
            {"id": "step-analyze", "title": "分析关键指标", "status": "in_progress"},
            {"id": "step-report", "title": "生成结论摘要", "status": "pending"},
        ],
        revision=1,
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

    with pytest.raises(ValueError):
        normalize_task_list([], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list([{"title": "   ", "status": "pending"}], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list([{"title": "a" * (MAX_TASK_TITLE_LENGTH + 1), "status": "pending"}], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list(
            [{"id": "dup", "title": "第一步", "status": "pending"}, {"id": "dup", "title": "第二步", "status": "pending"}],
            revision=1,
        )

    with pytest.raises(ValueError):
        normalize_task_list([{"title": f"步骤{idx}", "status": "pending"} for idx in range(MAX_TASK_ITEMS + 1)], revision=1)

    with pytest.raises(ValueError):
        normalize_task_list([{"title": "无效状态", "status": "unknown"}], revision=1)


def test_reconcile_task_list_for_terminal_state() -> None:
    """终态收敛仅处理 lingering in_progress，绝不伪造 pending 步骤状态。"""
    snapshot = {
        "version": 1,
        "revision": 2,
        "items": [
            {"id": "1", "title": "准备数据", "status": "completed"},
            {"id": "2", "title": "执行统计", "status": "in_progress"},
            {"id": "3", "title": "汇总报告", "status": "pending"},
            {"id": "4", "title": "可选校验", "status": "skipped"},
        ],
    }

    reconciled_done, changed_done = reconcile_task_list_for_terminal_state(snapshot, RunState.COMPLETED)
    assert changed_done is True
    assert [item["status"] for item in reconciled_done["items"]] == ["completed", "completed", "pending", "skipped"]
    assert snapshot["items"][1]["status"] == "in_progress"

    reconciled_fail, changed_fail = reconcile_task_list_for_terminal_state(snapshot, RunState.FAILED)
    assert changed_fail is True
    assert [item["status"] for item in reconciled_fail["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_timeout, changed_timeout = reconcile_task_list_for_terminal_state(snapshot, RunState.TIMED_OUT)
    assert changed_timeout is True
    assert [item["status"] for item in reconciled_timeout["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_cancel, changed_cancel = reconcile_task_list_for_terminal_state(snapshot, RunState.CANCELLED)
    assert changed_cancel is True
    assert [item["status"] for item in reconciled_cancel["items"]] == ["completed", "skipped", "pending", "skipped"]

    unchanged, changed_running = reconcile_task_list_for_terminal_state(snapshot, RunState.RUNNING)
    assert changed_running is False
    assert unchanged == snapshot

    settled, changed_settled = reconcile_task_list_for_terminal_state(reconciled_done, RunState.COMPLETED)
    assert changed_settled is False
    assert settled == reconciled_done


def test_task_list_tool_execution_budget_exemption_and_limits(tmp_path: Path) -> None:
    """工具仅对支持 tools 的模型开放，不消耗业务工具预算并受更新次数与租约限制。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run = await create_run(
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
                claimed = await claim_run(db, run.id)
                lease_token = claimed.lease_token

                resolver = make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))
                tools, interrupt_on = await resolver(db, claimed)
                assert [tool.name for tool in tools] == [TASK_LIST_TOOL_NAME]
                assert interrupt_on == {}

                text_only_model = ModelCatalog(
                    id=99,
                    provider_id=1,
                    external_id="text-only",
                    display_name="纯文本模型",
                    capabilities=["text"],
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
                no_tools, _ = await resolver(db, no_tool_run)
                assert no_tools == []

                prompt_a = build_system_prompt(RuntimeRunConfig.from_run(claimed, tools))
                prompt_b = build_system_prompt(RuntimeRunConfig.from_run(claimed, tools))
                assert prompt_a == prompt_b
                assert TASK_LIST_TOOL_NAME in prompt_a

            fake_model = FakeToolBindingChatModel(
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
                ]
            )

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
                "revision": 2,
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
                assert out.task_list.revision == 2
                assert [item.status for item in out.task_list.items] == [
                    TaskItemStatus.COMPLETED,
                    TaskItemStatus.COMPLETED,
                    TaskItemStatus.PENDING,
                ]
                calls = await load_run_calls(db, 1, [finished.id])
                assert all(item.kind == RunCallKind.PLAN for item in calls[finished.id])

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
                capped_tools, _ = await resolver(db, capped_claimed)
                plan_tool = capped_tools[0]

            for step in range(MAX_TASK_LIST_UPDATES_PER_RUN):
                ack = json.loads(
                    await plan_tool.coroutine(
                        tasks=[{"id": "1", "title": f"步骤更新 {step + 1}", "status": "in_progress"}]
                    )
                )
                assert ack["revision"] == step + 1

            with pytest.raises(ToolException, match="上限"):
                await plan_tool.coroutine(tasks=[{"id": "1", "title": "超限更新", "status": "completed"}])

            async with sessions.begin() as db:
                await request_cancel(db, capped_claimed.id, 1)
                await acknowledge_cancel(db, capped_claimed.id, capped_claimed.lease_token)
                refreshed = await db.get(AgentRun, capped_claimed.id)
                assert refreshed.state == RunState.CANCELLED
                assert refreshed.task_list["items"][0]["status"] == "skipped"

            with pytest.raises(ValueError, match="工具授权已失效"):
                await ToolContext(sessions, capped_claimed.id, 1, capped_claimed.lease_token).require_active(
                    db, enabled=lambda current: current.id == capped_claimed.id
                )

    asyncio.run(exercise())


def test_task_list_ag_ui_projection_approval_and_terminal_states(tmp_path: Path) -> None:
    """TaskList 事件应投影为 y-point.tasks 快照、跨审批不断裂并随终态一致性收敛。"""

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
                tools, _ = await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, claimed)
                plan_tool = tools[0]

            ack = json.loads(
                await plan_tool.coroutine(
                    tasks=[
                        {"id": "t1", "title": "加载参数", "status": "completed"},
                        {"id": "t2", "title": "调用外部写工具", "status": "in_progress"},
                        {"id": "t3", "title": "整理输出", "status": "pending"},
                    ]
                )
            )
            assert ack["revision"] == 1

            async with sessions.begin() as db:
                interrupt = await persist_interrupt(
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
                resumed_tools, _ = await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, resumed)
                plan_tool_resumed = resumed_tools[0]

            ack2 = json.loads(
                await plan_tool_resumed.coroutine(
                    tasks=[
                        {"id": "t1", "title": "加载参数", "status": "completed"},
                        {"id": "t2", "title": "调用外部写工具", "status": "completed"},
                        {"id": "t3", "title": "整理输出", "status": "in_progress"},
                    ]
                )
            )
            assert ack2["revision"] == 2

            async with sessions.begin() as db:
                await append_model_boundary(db, resumed.id, resumed_token, "model-final")
                await append_text_delta(db, resumed.id, resumed_token, "已全部完成。")
                await complete_run(db, resumed.id, resumed_token, final_text="已全部完成。")
                db_run = await db.get(AgentRun, resumed.id)
                assert db_run.task_list["items"][2]["status"] == "completed"

                _, frames = await load_projection(db, db_run)
                events = validate_frames(frames)
                task_snapshots = [
                    e for e in events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.tasks"
                ]
                assert len(task_snapshots) == 3
                assert len({e["messageId"] for e in task_snapshots}) == 1
                assert task_snapshots[-1]["content"]["items"][2]["status"] == "completed"
                assert not [e for e in events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"]

                public_msgs = projection_messages(frames)
                task_msgs = [m for m in public_msgs if m["role"] == "activity" and m["activityType"] == "y-point.tasks"]
                assert len(task_msgs) == 1
                assert task_msgs[0]["content"]["items"][2]["status"] == "completed"

                source = (
                    await db.scalars(
                        select_events := __import__("sqlalchemy").select(AgentRunEvent).where(AgentRunEvent.run_id == db_run.id).order_by(AgentRunEvent.sequence)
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
                failed_tools, _ = await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, failed_claimed)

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
                _, fail_frames = await load_projection(db, db_failed)
                fail_events = validate_frames(fail_frames)
                last_tasks = [e for e in fail_events if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.tasks"][-1]
                assert [item["status"] for item in last_tasks["content"]["items"]] == ["completed", "failed", "pending"]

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
                timeout_tools, _ = await make_worker_tool_resolver(sessions, sources=(TaskListToolSource(),))(db, timeout_claimed)

            await timeout_tools[0].coroutine(tasks=[{"id": "1", "title": "耗时步骤", "status": "in_progress"}])

            async with sessions.begin() as db:
                await timeout_run(db, timeout_claimed.id, timeout_claimed.lease_token, "execution_timeout")
                db_timed_out = await db.get(AgentRun, timeout_claimed.id)
                assert db_timed_out.task_list["items"][0]["status"] == "failed"

    asyncio.run(exercise())


def test_can_rewind_failed_run_ignores_task_list_events(tmp_path: Path) -> None:
    """免预算的 update_task_list 事件不应阻断只读失败轮次的安全回退边界。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run_only_plan = await create_run(
                    db,
                    1,
                    input_text="仅规划后失败",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed_only = await claim_run(db, run_only_plan.id)
                plan_call_id = str(uuid4())
                await append_tool_event(
                    db,
                    claimed_only.id,
                    claimed_only.lease_token,
                    RunEventType.TOOL_STARTED,
                    plan_call_id,
                    TASK_LIST_TOOL_NAME,
                    call_kind=RunCallKind.PLAN,
                )
                await append_tool_event(
                    db,
                    claimed_only.id,
                    claimed_only.lease_token,
                    RunEventType.TOOL_COMPLETED,
                    plan_call_id,
                    TASK_LIST_TOOL_NAME,
                )
                failed_only = await fail_run(db, claimed_only.id, claimed_only.lease_token, "model_error")
                assert await can_rewind_failed_run(db, failed_only) is True

            async with sessions.begin() as db:
                run_with_read = await create_run(
                    db,
                    1,
                    input_text="规划加只读检索后失败",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed_read = await claim_run(db, run_with_read.id)
                p_id = str(uuid4())
                await append_tool_event(
                    db,
                    claimed_read.id,
                    claimed_read.lease_token,
                    RunEventType.TOOL_STARTED,
                    p_id,
                    TASK_LIST_TOOL_NAME,
                    call_kind=RunCallKind.PLAN,
                )
                await append_tool_event(
                    db,
                    claimed_read.id,
                    claimed_read.lease_token,
                    RunEventType.TOOL_COMPLETED,
                    p_id,
                    TASK_LIST_TOOL_NAME,
                )
                r_id = str(uuid4())
                await reserve_tool_call(db, claimed_read.id, claimed_read.lease_token)
                await append_tool_event(
                    db,
                    claimed_read.id,
                    claimed_read.lease_token,
                    RunEventType.TOOL_STARTED,
                    r_id,
                    "search_knowledge_base",
                )
                await append_tool_event(
                    db,
                    claimed_read.id,
                    claimed_read.lease_token,
                    RunEventType.TOOL_COMPLETED,
                    r_id,
                    "search_knowledge_base",
                )
                failed_read = await fail_run(db, claimed_read.id, claimed_read.lease_token, "model_error")
                assert await can_rewind_failed_run(db, failed_read) is True

            async with sessions.begin() as db:
                run_with_write = await create_run(
                    db,
                    1,
                    input_text="规划加外部工具后失败",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed_write = await claim_run(db, run_with_write.id)
                p2_id = str(uuid4())
                await append_tool_event(
                    db,
                    claimed_write.id,
                    claimed_write.lease_token,
                    RunEventType.TOOL_STARTED,
                    p2_id,
                    TASK_LIST_TOOL_NAME,
                    call_kind=RunCallKind.PLAN,
                )
                await append_tool_event(
                    db,
                    claimed_write.id,
                    claimed_write.lease_token,
                    RunEventType.TOOL_COMPLETED,
                    p2_id,
                    TASK_LIST_TOOL_NAME,
                )
                w_id = str(uuid4())
                await reserve_tool_call(db, claimed_write.id, claimed_write.lease_token)
                await append_tool_event(
                    db,
                    claimed_write.id,
                    claimed_write.lease_token,
                    RunEventType.TOOL_STARTED,
                    w_id,
                    "user_tool_1_write",
                )
                await append_tool_event(
                    db,
                    claimed_write.id,
                    claimed_write.lease_token,
                    RunEventType.TOOL_COMPLETED,
                    w_id,
                    "user_tool_1_write",
                )
                failed_write = await fail_run(db, claimed_write.id, claimed_write.lease_token, "model_error")
                assert await can_rewind_failed_run(db, failed_write) is False

    asyncio.run(exercise())
