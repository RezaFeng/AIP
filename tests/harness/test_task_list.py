# -*- coding: utf-8 -*-
"""验证原生 pydantic_ai_harness.Planning + RunPlanStore 持久化、终态收敛与跨轮任务清单继承。"""

from pathlib import Path

from pydantic_ai_harness import Planning
from pydantic_ai_harness.planning import PlanItem, TaskStatus
import pytest
from sqlalchemy import select

from app.core.enums.run import RunEventType, RunState, TaskItemStatus
from app.models.run import AgentRun, AgentRunEvent
from app.schemas.run import RunOut
from app.schemas.task_list import (
    TaskListSnapshotOut,
    prepare_inherited_task_list,
    reconcile_task_list_for_terminal_state,
)
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, create_run, fail_run, get_event_seq, timeout_run
from app.services.tools.assembly import RunPlanStore, _NativePlanningToolSource, make_worker_tool_resolver
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns


def test_task_list_terminal_reconciliation_and_inheritance() -> None:
    """验证终态收敛（completed/failed/timed_out/cancelled/running）与跨轮未完成清单继承。"""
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
    assert changed_done is True and reconciled_done is not None
    assert reconciled_done["revision"] == 4
    assert [item["status"] for item in reconciled_done["items"]] == ["completed", "completed", "pending", "skipped"]
    assert snapshot["items"][1]["status"] == "in_progress"

    reconciled_fail, changed_fail = reconcile_task_list_for_terminal_state(snapshot, RunState.FAILED)
    assert changed_fail is True and reconciled_fail is not None
    assert [item["status"] for item in reconciled_fail["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_timeout, changed_timeout = reconcile_task_list_for_terminal_state(snapshot, RunState.TIMED_OUT)
    assert changed_timeout is True and reconciled_timeout is not None
    assert [item["status"] for item in reconciled_timeout["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_cancel, changed_cancel = reconcile_task_list_for_terminal_state(snapshot, RunState.CANCELLED)
    assert changed_cancel is True and reconciled_cancel is not None
    assert [item["status"] for item in reconciled_cancel["items"]] == ["completed", "skipped", "pending", "skipped"]

    unchanged, changed_running = reconcile_task_list_for_terminal_state(snapshot, RunState.RUNNING)
    assert changed_running is False and unchanged == snapshot

    settled, changed_settled = reconcile_task_list_for_terminal_state(reconciled_done, RunState.COMPLETED)
    assert changed_settled is False and settled == reconciled_done

    all_done = {
        "version": 1,
        "revision": 2,
        "items": [{"id": "1", "title": "A", "status": "completed"}, {"id": "2", "title": "B", "status": "skipped"}],
    }
    assert prepare_inherited_task_list(all_done, RunState.COMPLETED) is None

    inherited_fail = prepare_inherited_task_list(reconciled_fail, RunState.FAILED)
    assert inherited_fail is not None and inherited_fail["revision"] == 1
    assert [item["status"] for item in inherited_fail["items"]] == ["completed", "in_progress", "pending", "pending"]

    inherited_cancel = prepare_inherited_task_list(reconciled_cancel, RunState.CANCELLED)
    assert inherited_cancel is not None
    assert [item["status"] for item in inherited_cancel["items"]] == ["completed", "in_progress", "pending", "pending"]

    inherited_partial = prepare_inherited_task_list(reconciled_done, RunState.COMPLETED)
    assert inherited_partial is not None
    assert [item["status"] for item in inherited_partial["items"]] == ["completed", "completed", "in_progress", "skipped"]

    dto = TaskListSnapshotOut.model_validate(reconciled_done)
    assert dto.revision == 4 and len(dto.items) == 4


@pytest.mark.anyio
async def test_run_plan_store_crud_and_db_persistence(tmp_path: Path) -> None:
    """验证原生 PlanStore 适配器 RunPlanStore 的增删改查实时落库 AgentRun.task_list 并写事件。"""
    async with environment(tmp_path) as (sessions, _, _):
        async with sessions.begin() as db:
            run = await create_run(
                db, 1, input_text="规划任务", session_id=None, agent_id=1,
                agent_config_version=1, agent_system_prompt="", agent_temperature=0.1, model_id=1,
            )
            claimed = await claim_run(db, run.id)

        store = RunPlanStore(sessions, claimed.id, claimed.lease_token or "")
        await store.set_items(
            [
                PlanItem(id="s1", content="读取数据", status=TaskStatus.completed),
                PlanItem(id="s2", content="计算指标", status=TaskStatus.in_progress),
            ]
        )
        added = await store.add_item(PlanItem(id="s3", content="输出报告", status=TaskStatus.pending))
        assert added.id == "s3"
        with pytest.raises(ValueError, match="already in this plan"):
            await store.add_item(PlanItem(id="s3", content="重复步骤"))

        updated = await store.update_item("s2", status=TaskStatus.completed)
        assert updated is not None and updated.status == TaskStatus.completed
        assert await store.remove_item("s3") is True
        assert await store.remove_item("non-existent") is False

        async with sessions() as db:
            refreshed = await db.get(AgentRun, claimed.id)
            assert refreshed is not None and refreshed.task_list is not None
            assert refreshed.task_list["revision"] == 4
            assert refreshed.task_list["items"] == [
                {
                    "id": "s1",
                    "title": "读取数据",
                    "status": "completed",
                    "parent_id": None,
                    "depends_on": [],
                    "assigned_run_ids": [],
                    "deliverable_artifact_ids": [],
                },
                {
                    "id": "s2",
                    "title": "计算指标",
                    "status": "completed",
                    "parent_id": None,
                    "depends_on": [],
                    "assigned_run_ids": [],
                    "deliverable_artifact_ids": [],
                },
            ]
            tl_events = list(
                (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == claimed.id,
                            AgentRunEvent.event_type == RunEventType.TASK_LIST_UPDATED,
                        )
                    )
                ).all()
            )
            assert len(tl_events) == 4


@pytest.mark.slow
@pytest.mark.anyio
async def test_native_planning_end_to_end_reconciliation_and_cross_run_inheritance(tmp_path: Path) -> None:
    """原生 Planning(store=RunPlanStore) 端到端运行：write_plan/update_task_status/read_plan、终态收敛与跨轮继承水合。"""
    async with environment(tmp_path) as (sessions, _, _):
        resolver = make_worker_tool_resolver(sessions, sources=(_NativePlanningToolSource(),))

        # 1) 正常完成：write_plan -> update_task_status -> 完成时剩余 in_progress 自动收敛为 completed
        async with sessions.begin() as db:
            run_ok = await create_run(
                db, 1, input_text="执行三步计划", session_id=None, agent_id=1,
                agent_config_version=1, agent_system_prompt="你是执行助手。", agent_temperature=0.1, model_id=1,
            )
            resolved = await resolver(db, run_ok)
            assert any(isinstance(cap, Planning) and isinstance(cap.store, RunPlanStore) for cap in resolved.capabilities)

        model_ok = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-wp-1",
                            "name": "write_plan",
                            "args": {
                                "items": [
                                    {"id": "p1", "content": "读取资料", "status": "in_progress"},
                                    {"id": "p2", "content": "交叉核对", "status": "pending"},
                                    {"id": "p3", "content": "生成结论", "status": "pending"},
                                ]
                            },
                        }
                    ]
                ),
                ai_tool_calls(
                    [
                        {"id": "call-upd-1", "name": "update_task_status", "args": {"task_id": "p1", "status": "completed"}},
                        {"id": "call-upd-2", "name": "update_task_status", "args": {"task_id": "p2", "status": "in_progress"}},
                    ]
                ),
                ai_text("核心步骤已全部完成。"),
            ]
        )
        finished = await execute_text_run(sessions, run_ok.id, model_ok, resolve_tools=resolver)
        assert finished.state == RunState.COMPLETED
        assert finished.task_list is not None
        assert [item["status"] for item in finished.task_list["items"]] == ["completed", "completed", "pending"]
        async with sessions() as db:
            seq = await get_event_seq(db, finished.id)
            out = RunOut.from_run(finished, seq)
            assert out.task_list is not None
            assert [i.status for i in out.task_list.items] == [
                TaskItemStatus.COMPLETED,
                TaskItemStatus.COMPLETED,
                TaskItemStatus.PENDING,
            ]

        # 2) 跨轮继承：run1 写入计划后失败 -> 收敛为 [completed, failed, pending] -> run2 自动继承水合至 RunPlanStore
        async with sessions.begin() as db:
            run1 = await create_run(
                db, 1, input_text="执行三步任务", session_id="session", agent_id=1,
                agent_config_version=1, thread_id="checkpoint-thread", agent_system_prompt="你是执行助手。",
                agent_temperature=0.1, agent_max_output_tokens=512, model_id=1,
            )

        model1 = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "r1-wp",
                            "name": "write_plan",
                            "args": {
                                "items": [
                                    {"id": "t1", "content": "步骤一", "status": "completed"},
                                    {"id": "t2", "content": "步骤二", "status": "in_progress"},
                                    {"id": "t3", "content": "步骤三", "status": "pending"},
                                ]
                            },
                        }
                    ]
                ),
                RuntimeError("boom"),
            ]
        )
        failed_run1 = await execute_text_run(sessions, run1.id, model1, resolve_tools=resolver)
        assert failed_run1.state == RunState.FAILED
        assert failed_run1.task_list is not None
        assert [item["status"] for item in failed_run1.task_list["items"]] == ["completed", "failed", "pending"]

        async with sessions.begin() as db:
            run2 = await create_run(
                db, 1, input_text="继续完成剩余步骤", session_id="session", agent_id=1,
                agent_config_version=1, thread_id="checkpoint-thread", agent_system_prompt="你是执行助手。",
                agent_temperature=0.1, agent_max_output_tokens=512, model_id=1,
            )

        model2 = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "r2-read", "name": "read_plan", "args": {}}]),
                ai_tool_calls(
                    [
                        {"id": "r2-u2", "name": "update_task_status", "args": {"task_id": "t2", "status": "completed"}},
                        {"id": "r2-u3", "name": "update_task_status", "args": {"task_id": "t3", "status": "completed"}},
                    ]
                ),
                ai_text("全部续跑完成。"),
            ]
        )
        finished_run2 = await execute_text_run(sessions, run2.id, model2, resolve_tools=resolver)
        assert finished_run2.state == RunState.COMPLETED
        read_returns = [p for p in extract_tool_returns(model2.seen_messages[1]) if p.tool_call_id == "r2-read"]
        assert len(read_returns) == 1 and "步骤二" in str(read_returns[0].content)
        assert finished_run2.task_list is not None
        assert [item["status"] for item in finished_run2.task_list["items"]] == ["completed", "completed", "completed"]

        # 3) fail_run / timeout_run 直接终态收敛校验
        async with sessions.begin() as db:
            r_to = await create_run(
                db, 1, input_text="超时收敛", session_id=None, agent_id=1,
                agent_config_version=1, agent_system_prompt="", agent_temperature=0.1, model_id=1,
            )
            c_to = await claim_run(db, r_to.id)
        store_to = RunPlanStore(sessions, c_to.id, c_to.lease_token or "")
        await store_to.set_items([PlanItem(id="1", content="耗时步骤", status=TaskStatus.in_progress)])
        async with sessions.begin() as db:
            await timeout_run(db, c_to.id, c_to.lease_token or "", "execution_timeout")
            refreshed_to = await db.get(AgentRun, c_to.id)
            assert refreshed_to is not None and refreshed_to.task_list is not None
            assert refreshed_to.task_list["items"][0]["status"] == "failed"

        async with sessions.begin() as db:
            r_fl = await create_run(
                db, 1, input_text="失败收敛", session_id=None, agent_id=1,
                agent_config_version=1, agent_system_prompt="", agent_temperature=0.1, model_id=1,
            )
            c_fl = await claim_run(db, r_fl.id)
        store_fl = RunPlanStore(sessions, c_fl.id, c_fl.lease_token or "")
        await store_fl.set_items([PlanItem(id="1", content="待办步骤", status=TaskStatus.pending)])
        async with sessions.begin() as db:
            await fail_run(db, c_fl.id, c_fl.lease_token or "", "model_error")
            refreshed_fl = await db.get(AgentRun, c_fl.id)
            assert refreshed_fl is not None and refreshed_fl.task_list is not None
            assert refreshed_fl.task_list["items"][0]["status"] == "failed"
