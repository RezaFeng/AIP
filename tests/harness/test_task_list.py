# -*- coding: utf-8 -*-
"""验证原生 pydantic_ai_harness.Planning + RunPlanStore 持久化、终态收敛与跨轮任务清单继承。"""

from decimal import Decimal
from pathlib import Path

from pydantic_ai.exceptions import ModelRetry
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
    prepare_resumed_task_list,
    reconcile_task_list_for_terminal_state,
    validate_task_dag,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import claim_run, requeue_run_for_drain
from app.services.runtime.finalization import complete_run, fail_run, timeout_run
from app.services.runtime.lifecycle import (
    create_run,
    get_event_seq,
    attempt_from_run,
)
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.tools.execution import (
    RunPlanStore,
    _NativePlanningToolSource,
    link_run_task_metadata,
)
from tests.support.ag_ui import environment
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns


@pytest.mark.anyio
@pytest.mark.slow
async def test_delegated_output_contract_retries_invalid_text(tmp_path: Path) -> None:
    async with environment(tmp_path) as (sessions, _, _):
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="返回结果", agent_system_prompt="", agent_max_output_tokens=None, model_id=1)
            run.output_schema = {"type": "object", "required": ["result"]}
        model = ScriptedChatModel([ai_text("{}"), ai_text('{"result":42}')])
        finished = await execute_text_run(sessions, run.id, model)
        assert finished.state == RunState.COMPLETED
        assert len(model.seen_messages) == 2
        assert "missing_fields" in str(model.seen_messages[-1])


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
    assert [item["status"] for item in reconciled_done["items"]] == ["completed", "in_progress", "pending", "skipped"]
    assert snapshot["items"][1]["status"] == "in_progress"

    reconciled_fail, changed_fail = reconcile_task_list_for_terminal_state(snapshot, RunState.FAILED)
    assert changed_fail is True and reconciled_fail is not None
    assert [item["status"] for item in reconciled_fail["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_timeout, changed_timeout = reconcile_task_list_for_terminal_state(snapshot, RunState.TIMED_OUT)
    assert changed_timeout is True and reconciled_timeout is not None
    assert [item["status"] for item in reconciled_timeout["items"]] == ["completed", "failed", "pending", "skipped"]

    reconciled_cancel, changed_cancel = reconcile_task_list_for_terminal_state(snapshot, RunState.CANCELLED)
    assert changed_cancel is True and reconciled_cancel is not None
    assert [item["status"] for item in reconciled_cancel["items"]] == ["completed", "cancelled", "pending", "skipped"]
    assert reconciled_cancel["task_status"] == "cancelled"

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
    assert inherited_fail is not None and inherited_fail["revision"] == 4
    assert [item["status"] for item in inherited_fail["items"]] == ["completed", "failed", "pending", "skipped"]

    # 已取消运行不得默认自动继承复活，仅在显式恢复时按 DAG 依赖重新激活 cancelled/pending 并保持 completed/skipped 不变
    assert prepare_inherited_task_list(reconciled_cancel, RunState.CANCELLED) is None
    resumed_cancel = prepare_resumed_task_list(reconciled_cancel)
    assert resumed_cancel is not None and resumed_cancel["task_status"] == "active"
    assert [item["status"] for item in resumed_cancel["items"]] == ["completed", "in_progress", "pending", "skipped"]

    inherited_partial = prepare_inherited_task_list(reconciled_done, RunState.COMPLETED)
    assert inherited_partial is not None
    assert [item["status"] for item in inherited_partial["items"]] == ["completed", "in_progress", "pending", "skipped"]

    for status in ("paused", "archived", "completed", "cancelled"):
        assert prepare_inherited_task_list({**snapshot, "task_status": status}) is None
    dto = TaskListSnapshotOut.model_validate(reconciled_done)
    assert dto.revision == 4 and len(dto.items) == 4 and dto.task_status == "active"


@pytest.mark.anyio
async def test_run_plan_store_crud_and_db_persistence(tmp_path: Path) -> None:
    """验证原生 PlanStore 适配器 RunPlanStore 的增删改查实时落库 AgentRun.task_list 并写事件。"""
    async with environment(tmp_path) as (sessions, _, _):
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="规划任务",
                session_id=None,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("0.1"),
                model_id=1,
            )
            claimed = await claim_run(db, run.id)

        store = RunPlanStore(sessions, claimed.id, attempt_from_run(claimed))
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

        # 1) 正常完成：write_plan -> update_task_status -> 保留尚未显式完成的步骤
        async with sessions.begin() as db:
            run_ok = await create_run(
                db,
                1,
                input_text="执行三步计划",
                session_id=None,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="你是执行助手。",
                agent_temperature=Decimal("0.1"),
                model_id=1,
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
        assert [item["status"] for item in finished.task_list["items"]] == ["completed", "in_progress", "pending"]
        async with sessions() as db:
            seq = await get_event_seq(db, finished.id)
            out = RunOut.from_run(finished, seq)
            assert out.task_list is not None
            assert [i.status for i in out.task_list.items] == [
                TaskItemStatus.COMPLETED,
                TaskItemStatus.IN_PROGRESS,
                TaskItemStatus.PENDING,
            ]

        # 2) 跨轮继承：run1 写入计划后失败 -> 收敛为 [completed, failed, pending] -> run2 自动继承水合至 RunPlanStore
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
                agent_temperature=Decimal("0.1"),
                agent_max_output_tokens=512,
                model_id=1,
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
                db,
                1,
                input_text="继续完成剩余步骤",
                session_id="session",
                agent_id=1,
                agent_config_version=1,
                thread_id="checkpoint-thread",
                agent_system_prompt="你是执行助手。",
                agent_temperature=Decimal("0.1"),
                agent_max_output_tokens=512,
                model_id=1,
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
                db,
                1,
                input_text="超时收敛",
                session_id=None,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("0.1"),
                model_id=1,
            )
            c_to = await claim_run(db, r_to.id)
        store_to = RunPlanStore(sessions, c_to.id, attempt_from_run(c_to))
        await store_to.set_items([PlanItem(id="1", content="耗时步骤", status=TaskStatus.in_progress)])
        async with sessions.begin() as db:
            await timeout_run(db, c_to.id, attempt_from_run(c_to), "execution_timeout")
            refreshed_to = await db.get(AgentRun, c_to.id)
            assert refreshed_to is not None and refreshed_to.task_list is not None
            assert refreshed_to.task_list["items"][0]["status"] == "failed"

        async with sessions.begin() as db:
            r_fl = await create_run(
                db,
                1,
                input_text="失败收敛",
                session_id=None,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("0.1"),
                model_id=1,
            )
            c_fl = await claim_run(db, r_fl.id)
        store_fl = RunPlanStore(sessions, c_fl.id, attempt_from_run(c_fl))
        await store_fl.set_items([PlanItem(id="1", content="待办步骤", status=TaskStatus.pending)])
        async with sessions.begin() as db:
            await fail_run(db, c_fl.id, attempt_from_run(c_fl), "model_error")
            refreshed_fl = await db.get(AgentRun, c_fl.id)
            assert refreshed_fl is not None and refreshed_fl.task_list is not None
            assert refreshed_fl.task_list["items"][0]["status"] == "pending"


def test_validate_task_dag_and_dependency_aware_inheritance() -> None:
    """验证 validate_task_dag 校验重复 ID、悬空引用、自环、父子环与有向环，且显式恢复仅激活依赖已满足的首项。"""
    # 合法菱形 DAG 与父子层级
    validate_task_dag(
        [
            {"id": "1", "title": "根任务"},
            {"id": "1.1", "title": "分支 A", "parent_id": "1"},
            {"id": "1.2", "title": "分支 B", "parent_id": "1", "depends_on": ["1.1"]},
            {"id": "2", "title": "汇合", "depends_on": ["1.1", "1.2"]},
        ]
    )

    with pytest.raises(ValueError, match="重复"):
        validate_task_dag([{"id": "1", "title": "A"}, {"id": "1", "title": "B"}])
    with pytest.raises(ValueError, match="parent_id"):
        validate_task_dag([{"id": "1", "title": "A", "parent_id": "missing"}])
    with pytest.raises(ValueError, match="parent_id"):
        validate_task_dag([{"id": "1", "title": "A", "parent_id": "1"}])
    with pytest.raises(ValueError, match="循环引用"):
        validate_task_dag([{"id": "1", "title": "A", "parent_id": "2"}, {"id": "2", "title": "B", "parent_id": "1"}])
    with pytest.raises(ValueError, match="依赖自身"):
        validate_task_dag([{"id": "1", "title": "A", "depends_on": ["1"]}])
    with pytest.raises(ValueError, match="不存在的前置依赖"):
        validate_task_dag([{"id": "1", "title": "A", "depends_on": ["ghost"]}])
    with pytest.raises(ValueError, match="有向环路"):
        validate_task_dag(
            [
                {"id": "1", "title": "A", "depends_on": ["3"]},
                {"id": "2", "title": "B", "depends_on": ["1"]},
                {"id": "3", "title": "C", "depends_on": ["2"]},
            ]
        )

    # 显式恢复：step1 依赖尚未完成的 step2，则仅把依赖已满足的 step2 置为 in_progress
    dag_snapshot = {
        "version": 1,
        "revision": 2,
        "items": [
            {"id": "1", "title": "后置汇总", "status": "pending", "depends_on": ["2"]},
            {"id": "2", "title": "前置采样", "status": "failed", "depends_on": ["0"]},
            {"id": "0", "title": "初始化", "status": "completed"},
        ],
    }
    inherited = prepare_resumed_task_list(dag_snapshot)
    assert inherited is not None
    status_by_id = {item["id"]: item["status"] for item in inherited["items"]}
    assert status_by_id == {"1": "pending", "2": "in_progress", "0": "completed"}


@pytest.mark.anyio
async def test_run_plan_store_dag_guards_cleanup_and_concurrent_lost_update_prevention(tmp_path: Path) -> None:
    """验证 RunPlanStore DAG 违规抛 ModelRetry、remove_item 清理悬空引用及行锁并集合并杜绝 Lost Update。"""
    async with environment(tmp_path) as (sessions, _, _):
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                input_text="并发 DAG 测试",
                session_id=None,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("0.1"),
                model_id=1,
            )
            claimed = await claim_run(db, run.id)

        store = RunPlanStore(sessions, claimed.id, attempt_from_run(claimed))
        with pytest.raises(ModelRetry, match="有向环路"):
            await store.set_items(
                [
                    PlanItem(id="a", content="A", depends_on=["b"]),
                    PlanItem(id="b", content="B", depends_on=["a"]),
                ]
            )

        await store.set_items(
            [
                PlanItem(id="s1", content="阶段一", status=TaskStatus.in_progress),
                PlanItem(id="s2", content="阶段二", status=TaskStatus.pending, parent_id="s1", depends_on=["s1"]),
            ]
        )
        with pytest.raises(ModelRetry, match="不存在的前置依赖"):
            await store.add_item(PlanItem(id="s3", content="阶段三", depends_on=["missing"]))
        with pytest.raises(ModelRetry, match="有向环路"):
            await store.update_item("s1", depends_on=["s2"])

        # 模拟同进程子代理委派通过 link_run_task_metadata 写入元数据
        async with sessions.begin() as db:
            changed = await link_run_task_metadata(
                db,
                run_id=claimed.id,
                item_id="s1",
                assigned_run_id="child-run-1",
                deliverable_artifact_ids=("art-1",),
            )
            assert changed is True

        # 模拟外部/跨进程直接向数据库追加新元数据（内存 store 未感知）
        stale_store = RunPlanStore(sessions, claimed.id, attempt_from_run(claimed))
        stale_store._items = await store.get_items()
        stale_store._item_meta = {}  # 故意置空内存元数据模拟陈旧缓存
        stale_store._revision = 1
        async with sessions.begin() as db:
            changed2 = await link_run_task_metadata(
                db,
                run_id=claimed.id,
                item_id="s1",
                assigned_run_id="child-run-2",
                deliverable_artifact_ids=("art-2",),
            )
            assert changed2 is True

        # 陈旧内存 store 写回状态更新，必须并集保留数据库最新的子运行与交付物元数据
        await stale_store.update_item("s2", status=TaskStatus.in_progress)
        async with sessions() as db:
            refreshed = await db.get(AgentRun, claimed.id)
            assert refreshed is not None and refreshed.task_list is not None
            items_by_id = {item["id"]: item for item in refreshed.task_list["items"]}
            assert items_by_id["s1"]["assigned_run_ids"] == ["child-run-1", "child-run-2"]
            assert items_by_id["s1"]["deliverable_artifact_ids"] == ["art-1", "art-2"]
            assert items_by_id["s2"]["status"] == "in_progress"
            assert refreshed.task_list["revision"] >= 4

        # remove_item 必须自动清理下游悬空 depends_on 与 parent_id
        assert await stale_store.remove_item("s1") is True
        remaining = await stale_store.get_items()
        assert len(remaining) == 1
        assert remaining[0].id == "s2"
        assert remaining[0].parent_id is None
        assert remaining[0].depends_on == []


@pytest.mark.slow
@pytest.mark.anyio
async def test_queued_followup_reads_latest_plan_and_reclaim_preserves_changes(tmp_path: Path) -> None:
    async with environment(tmp_path) as (sessions, _, _):
        async with sessions.begin() as db:
            first = await create_run(
                db, 1, input_text="整理资料", agent_system_prompt="", agent_max_output_tokens=None, session_id="session", thread_id="checkpoint-thread"
            )
            await claim_run(db, first.id)
            question = await create_run(
                db,
                1,
                input_text="为什么这样安排？",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                session_id="session",
                thread_id=first.thread_id,
                allow_thread_queue=True,
            )
            assert question.task_list is None
        store = RunPlanStore(sessions, first.id, attempt_from_run(first))
        await store.set_items([PlanItem(id="a", content="核实来源", status=TaskStatus.in_progress)])
        await store.update_context(constraints=["仅用原始资料"])
        async with sessions.begin() as db:
            done = await complete_run(db, first.id, attempt_from_run(first), final_text="还在核实。")
        reply = await execute_text_run(sessions, question.id, ScriptedChatModel([ai_text("需要验证出处。")]))
        assert reply.state == RunState.COMPLETED
        assert reply.task_list and done.task_list
        assert reply.task_list["task_id"] == done.task_list["task_id"]
        assert reply.task_list["revision"] == done.task_list["revision"]
        assert reply.task_list["items"] == done.task_list["items"]
        assert reply.task_list["constraints"] == ["仅用原始资料"]
        async with sessions.begin() as db:
            followup = await create_run(
                db, 1, input_text="补充来源", agent_system_prompt="", agent_max_output_tokens=None, session_id="session", thread_id=first.thread_id
            )
            await claim_run(db, followup.id)
            resume = await create_run(
                db,
                1,
                input_text="恢复该计划",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                session_id="session",
                thread_id=first.thread_id,
                allow_thread_queue=True,
                initial_event_details={"submitted_task_intent": {"mode": "resume", "resume_task_id": reply.task_list["task_id"]}},
            )
            resume.task_list = prepare_resumed_task_list(reply.task_list)
        attempt = attempt_from_run(followup)
        await RunPlanStore(sessions, followup.id, attempt).update_item("a", status=TaskStatus.completed)
        async with sessions.begin() as db:
            await requeue_run_for_drain(db, followup.id, attempt, checkpoint_id=None)
            reclaimed = await claim_run(db, followup.id)
            assert reclaimed.task_list and reclaimed.task_list["items"][0]["status"] == "completed"
            assert reclaimed.task_list["revision"] == reply.task_list["revision"] + 1
            await complete_run(db, reclaimed.id, attempt_from_run(reclaimed), final_text="已核实。")
            resumed = await claim_run(db, resume.id)
            assert resumed.task_list and resumed.task_list["items"][0]["status"] == "completed"
