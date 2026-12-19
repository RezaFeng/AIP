# -*- coding: utf-8 -*-
"""A1 回归与对抗测试：TASK-01（Cancel vs Skip 与多目标任务生命周期）与 TASK-02（显式 plan_item_id 绑定，彻底移除子串模糊匹配）。"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.messages import ModelRequest, UserPromptPart
import pytest
from sqlalchemy import select, update

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState, TaskItemStatus
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.schemas.task_list import (
    TaskListSnapshotOut,
    get_session_task_record,
    merge_session_task_ledger,
    normalize_session_task_ledger,
    prepare_inherited_task_list,
    prepare_resumed_task_list,
    rebuild_session_task_ledger_from_runs,
    reconcile_task_list_for_terminal_state,
    render_task_ledger_l2_anchor,
    summarize_task_list_progress,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import acknowledge_cancel, attempt_from_run, create_run
from app.services.sessions.delegation import (
    _match_parent_task_item_index,
    make_delegation_tool,
    make_map_subagents_tool,
    on_delegation_run_state_changed,
    register_delegation_plugins,
)
from app.services.sessions.service import (
    cancel_session_supervision_tree,
    register_session_plugins,
    rewind_agent_session,
)
from app.services.tools.bindings import ToolContext, make_worker_tool_resolver
from app.services.tools.execution import (
    _NativePlanningToolSource,
    make_update_task_context_tool,
    unregister_plan_store,
)
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls
from tests.support.v2 import v2_test_env


def test_task01_cancel_vs_skip_reconciliation_and_progress_summary() -> None:
    """TASK-01 复现与验证：取消运行将进行中步骤标为 cancelled（绝非 skipped），进度摘要仅统计 completed 并区分取消/跳过/失败。"""
    single_snapshot = {
        "version": 1,
        "revision": 2,
        "task_id": "task-east-audit",
        "objective": "完成华东冷链成本审计",
        "items": [
            {"id": "step-1", "title": "收集华东冷链账单", "status": "in_progress"},
        ],
    }

    reconciled, changed = reconcile_task_list_for_terminal_state(single_snapshot, RunState.CANCELLED)
    assert changed is True and reconciled is not None
    assert reconciled["items"][0]["status"] == TaskItemStatus.CANCELLED.value
    assert reconciled["task_status"] == "cancelled"

    summary = summarize_task_list_progress(reconciled)
    assert summary == "已完成 0/1（已取消 1）"
    assert "已完成 1/1" not in summary

    # 取消后默认自动继承必须返回 None，且 L2 锚点不渲染已取消任务
    assert prepare_inherited_task_list(reconciled, RunState.CANCELLED) is None
    assert render_task_ledger_l2_anchor(reconciled) is None

    # 混合状态计数：仅 COMPLETED 计入已完成 X/N
    mixed = {
        "version": 1,
        "revision": 5,
        "task_id": "task-mixed",
        "task_status": "active",
        "items": [
            {"id": "1", "title": "已完成项", "status": "completed"},
            {"id": "2", "title": "执行中项", "status": "in_progress"},
            {"id": "3", "title": "失败项", "status": "failed"},
            {"id": "4", "title": "已取消项", "status": "cancelled"},
            {"id": "5", "title": "已跳过项", "status": "skipped"},
            {"id": "6", "title": "待办项", "status": "pending"},
        ],
    }
    mixed_summary = summarize_task_list_progress(mixed)
    assert mixed_summary == "已完成 1/6（进行中：执行中项，失败 1，已取消 1，已跳过 1）"

    dto = TaskListSnapshotOut.model_validate(mixed)
    assert dto.task_id == "task-mixed"
    assert dto.task_status == "active"
    assert dto.items[3].status == TaskItemStatus.CANCELLED


def test_task01_v2_ledger_v1_compat_and_rebuild_from_runs() -> None:
    """验证 v2 多目标档案结构、v1 账本平滑读取兼容、全部完成不继承、以及从 AgentRun.task_list 确定性重建。"""
    # 1. v1 兼容读取（含未完成项）
    v1_active = {
        "version": 1,
        "revision": 3,
        "objective": "旧版 v1 调研目标",
        "items": [
            {"id": "1", "title": "采集数据", "status": "completed"},
            {"id": "2", "title": "输出结论", "status": "pending"},
        ],
    }
    normalized = normalize_session_task_ledger(v1_active)
    assert normalized is not None
    assert normalized["version"] == 2
    assert normalized["active_task_id"] == "legacy-task-1"
    assert normalized["tasks"]["legacy-task-1"]["status"] == "active"
    assert normalized["objective"] == "旧版 v1 调研目标"

    # 2. 全部完成的任务（即使含 objective）进入 completed 且清空 active_task_id，不自动继承到新任务
    done_snap = {
        "version": 1,
        "revision": 4,
        "task_id": "task-done",
        "objective": "已完成的历史目标",
        "items": [
            {"id": "1", "title": "步骤1", "status": "completed"},
            {"id": "2", "title": "步骤2", "status": "skipped"},
        ],
    }
    ledger_after_done = merge_session_task_ledger(None, done_snap, run_state=RunState.COMPLETED, run_id="run-1")
    assert ledger_after_done is not None
    assert ledger_after_done["version"] == 2
    assert ledger_after_done["active_task_id"] is None
    assert ledger_after_done["tasks"]["task-done"]["status"] == "completed"
    assert "objective" not in ledger_after_done
    assert prepare_inherited_task_list(ledger_after_done, RunState.COMPLETED) is None
    assert prepare_inherited_task_list(done_snap, RunState.COMPLETED) is None

    # 3. 从按时间正序的 AgentRun.task_list 重建 v2 多目标档案
    run1_snap = {
        "version": 1,
        "revision": 2,
        "task_id": "task-A",
        "task_status": "cancelled",
        "objective": "目标 A",
        "constraints": ["约束 A1"],
        "items": [
            {"id": "a1", "title": "A步骤1", "status": "completed"},
            {"id": "a2", "title": "A步骤2", "status": "cancelled"},
        ],
    }
    run2_snap = {
        "version": 1,
        "revision": 1,
        "task_id": "task-B",
        "task_status": "active",
        "objective": "目标 B",
        "items": [
            {"id": "b1", "title": "B步骤1", "status": "in_progress"},
        ],
    }
    rebuilt = rebuild_session_task_ledger_from_runs(
        [
            ("run-1", run1_snap, RunState.CANCELLED),
            ("run-2", run2_snap, RunState.RUNNING),
        ]
    )
    assert rebuilt is not None
    assert rebuilt["version"] == 2
    assert rebuilt["active_task_id"] == "task-B"
    assert set(rebuilt["tasks"].keys()) == {"task-A", "task-B"}
    assert rebuilt["tasks"]["task-A"]["status"] == "cancelled"
    assert rebuilt["tasks"]["task-B"]["status"] == "active"

    archived_a = get_session_task_record(rebuilt, "task-A")
    assert archived_a is not None
    resumed_a = prepare_resumed_task_list(archived_a)
    assert resumed_a is not None
    assert resumed_a["task_id"] == "task-A"
    assert resumed_a["task_status"] == "active"
    assert resumed_a["objective"] == "目标 A"
    assert resumed_a["constraints"] == ["约束 A1"]
    assert [it["status"] for it in resumed_a["items"]] == ["completed", "in_progress"]


@pytest.mark.anyio
async def test_task01_end_to_end_cancel_isolation_start_new_task_resume_and_rewind(tmp_path: Path) -> None:
    """端到端验证：取消 Task A 清空 active_task_id -> 新轮 Task B 不复活 Task A ->
    start_new_task 暂停 Task B -> resume_task_id 完整恢复 Task A -> rewind 重建账本。
    """
    register_session_plugins()
    async with v2_test_env(tmp_path, db_name="a1_task01_e2e.db", seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("admin")
        sess_out = (await env.client.post("/api/v2/sessions", json={"title": "多目标生命周期验收"}, headers=headers)).json()
        session_id = sess_out["id"]
        resolver = make_worker_tool_resolver(env.sessions, sources=(_NativePlanningToolSource(),))

        # 1. 创建并运行 Task A（先建立计划与长期档案，然后在运行态被取消）
        r1 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-1"},
            json={"input_text": "开始执行华东冷链审计 Task A"},
        )
        assert r1.status_code == 201
        run_a_id = r1.json()["id"]

        model_a = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-a-plan",
                            "name": "write_plan",
                            "args": {
                                "items": [
                                    {"id": "s1", "content": "抓取华东账单", "status": "completed"},
                                    {"id": "s2", "content": "跳过历史归档校验", "status": "cancelled"},
                                    {"id": "s3", "content": "核对华东冷链损耗", "status": "in_progress", "depends_on": ["s1"]},
                                    {"id": "s4", "content": "出具华东审计报告", "status": "pending", "depends_on": ["s3"]},
                                ]
                            },
                        },
                        {
                            "id": "call-a-ctx",
                            "name": "update_task_context",
                            "args": {
                                "objective": "查明华东冷链损耗异常原因",
                                "constraints": ["仅使用2026审计口径"],
                                "acceptance_criteria": ["附带冷链账单证据ID"],
                                "decisions": ["采用含税口径汇总"],
                                "evidence": [{"summary": "Q3返空率29%", "source": "east.xlsx", "artifact_id": "art-east-1"}],
                            },
                        },
                    ]
                ),
                ai_text("阶段一完成，继续推进中。"),
            ]
        )
        fin_a = await execute_text_run(env.sessions, run_a_id, model_a, resolve_tools=resolver)
        assert fin_a.state == RunState.COMPLETED
        assert isinstance(fin_a.task_list, dict)
        task_a_id = fin_a.task_list["task_id"]

        # 模拟下一轮继续 Task A 执行到一半被用户取消
        r1b = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-1b"},
            json={"input_text": "继续推进华东审计第 4 步"},
        )
        assert r1b.status_code == 201
        run_a2_id = r1b.json()["id"]
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                claimed_a2 = await claim_run(db, run_a2_id)
                assert claimed_a2.task_list is not None
                assert claimed_a2.task_list["task_id"] == task_a_id
                sess_row = await db.get(AgentSession, session_id)
                assert sess_row is not None
                await cancel_session_supervision_tree(db, sess_row, actor_id=1)
                await acknowledge_cancel(db, claimed_a2.id, attempt_from_run(claimed_a2))

        async with env.sessions() as db:
            with tenant_scope(1):
                cancelled_a2 = await db.get(AgentRun, run_a2_id)
                sess_after_cancel = await db.get(AgentSession, session_id)
                assert cancelled_a2 is not None and cancelled_a2.state == RunState.CANCELLED
                assert isinstance(cancelled_a2.task_list, dict)
                statuses_a2 = {it["id"]: it["status"] for it in cancelled_a2.task_list["items"]}
                assert statuses_a2 == {
                    "s1": "completed",
                    "s2": "skipped",
                    "s3": "completed",
                    "s4": "cancelled",
                }
                assert cancelled_a2.task_list["task_status"] == "cancelled"
                assert summarize_task_list_progress(cancelled_a2.task_list) == "已完成 2/4（已取消 1，已跳过 1）"

                assert sess_after_cancel is not None and isinstance(sess_after_cancel.task_ledger_json, dict)
                assert sess_after_cancel.task_ledger_json["version"] == 2
                assert sess_after_cancel.task_ledger_json["active_task_id"] is None
                assert sess_after_cancel.task_ledger_json["tasks"][task_a_id]["status"] == "cancelled"
                assert "objective" not in sess_after_cancel.task_ledger_json

        # 2. 开启无关 Task B（未传 resume_task_id）：不得复活已取消的 Task A
        r2 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-2"},
            json={"input_text": "换个新话题：帮我起草新品发布会邀请函（Task B）"},
        )
        assert r2.status_code == 201
        run_b_id = r2.json()["id"]
        assert r2.json()["task_list"] is None

        model_b = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-b-plan",
                            "name": "write_plan",
                            "args": {
                                "items": [
                                    {"id": "b1", "content": "撰写发布会主题文案", "status": "completed"},
                                    {"id": "b2", "content": "校对嘉宾名单", "status": "pending"},
                                ]
                            },
                        },
                        {
                            "id": "call-b-ctx",
                            "name": "update_task_context",
                            "args": {"objective": "完成新品发布会邀请函筹备"},
                        },
                    ]
                ),
                ai_text("已完成发布会主题文案初稿。"),
            ]
        )
        fin_b = await execute_text_run(env.sessions, run_b_id, model_b, resolve_tools=resolver)
        assert fin_b.state == RunState.COMPLETED
        # 确认发送给模型 B 的首轮请求中既无 <task_progress_ledger> 锚点，也无旧计划残留（plan_reminder 为 No plan yet.）
        first_wire_b = "\n".join(
            str(part.content)
            for msg in model_b.seen_messages[0]
            if isinstance(msg, ModelRequest)
            for part in msg.parts
            if isinstance(part, UserPromptPart)
        )
        assert "<task_progress_ledger>" not in first_wire_b
        assert "No plan yet." in first_wire_b
        assert isinstance(fin_b.task_list, dict)
        task_b_id = fin_b.task_list["task_id"]
        assert task_b_id != task_a_id

        # 3. 显式 start_new_task=True：暂停 Task B，不继承 Task B 上下文
        r_conflict = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-invalid"},
            json={"input_text": "冲突校验", "resume_task_id": task_a_id, "start_new_task": True},
        )
        assert r_conflict.status_code == 422

        r_missing = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-missing"},
            json={"input_text": "恢复不存在任务", "resume_task_id": "task-does-not-exist"},
        )
        assert r_missing.status_code == 404

        r3 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-3"},
            json={"input_text": "临时查一下今日天气", "start_new_task": True},
        )
        assert r3.status_code == 201
        run_c_id = r3.json()["id"]
        model_c = ScriptedChatModel(responses=[ai_text("今天晴朗。")])
        fin_c = await execute_text_run(env.sessions, run_c_id, model_c, resolve_tools=resolver)
        assert fin_c.state == RunState.COMPLETED
        wire_c = "\n".join(
            str(part.content)
            for msg in model_c.seen_messages[0]
            if isinstance(msg, ModelRequest)
            for part in msg.parts
            if isinstance(part, UserPromptPart)
        )
        assert "<task_progress_ledger>" not in wire_c
        assert "No plan yet." in wire_c

        async with env.sessions() as db:
            with tenant_scope(1):
                sess_mid = await db.get(AgentSession, session_id)
                assert sess_mid is not None and isinstance(sess_mid.task_ledger_json, dict)
                assert sess_mid.task_ledger_json["active_task_id"] is None
                assert sess_mid.task_ledger_json["tasks"][task_a_id]["status"] == "cancelled"
                assert sess_mid.task_ledger_json["tasks"][task_b_id]["status"] == "paused"

        # 4. 显式 resume_task_id=task_a_id：完整恢复 Task A 的目标、约束、验收条件、决策、证据与 DAG 步骤
        r4 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "a1-turn-4"},
            json={"input_text": "现在恢复之前的华东冷链审计任务", "resume_task_id": task_a_id},
        )
        assert r4.status_code == 201
        run_d_out = r4.json()
        run_d_id = run_d_out["id"]
        assert run_d_out["task_list"]["task_id"] == task_a_id
        assert run_d_out["task_list"]["task_status"] == "active"
        assert run_d_out["task_list"]["objective"] == "查明华东冷链损耗异常原因"
        assert run_d_out["task_list"]["constraints"] == ["仅使用2026审计口径"]
        assert run_d_out["task_list"]["acceptance_criteria"] == ["附带冷链账单证据ID"]
        assert run_d_out["task_list"]["decisions"] == ["采用含税口径汇总"]
        assert run_d_out["task_list"]["evidence"][0]["artifact_id"] == "art-east-1"
        resumed_statuses = {it["id"]: it["status"] for it in run_d_out["task_list"]["items"]}
        assert resumed_statuses == {
            "s1": "completed",
            "s2": "skipped",
            "s3": "completed",
            "s4": "in_progress",
        }

        model_d = ScriptedChatModel(responses=[ai_text("已恢复并完成华东冷链审计报告。")])
        fin_d = await execute_text_run(env.sessions, run_d_id, model_d, resolve_tools=resolver)
        assert fin_d.state == RunState.COMPLETED
        wire_d = "\n".join(
            str(part.content)
            for msg in model_d.seen_messages[0]
            if isinstance(msg, ModelRequest)
            for part in msg.parts
            if isinstance(part, UserPromptPart)
        )
        assert "<task_progress_ledger>" in wire_d
        assert "查明华东冷链损耗异常原因" in wire_d
        assert "art-east-1" in wire_d

        # 5. Rewind 回退至 run_b 之前，验证 task_ledger_json 从保留运行确定性重建
        async with env.sessions() as db:
            with tenant_scope(1):
                sess_before_rewind = await db.get(AgentSession, session_id)
                assert sess_before_rewind is not None
                await rewind_agent_session(
                    db,
                    session_id,
                    run_b_id,
                    owner_id=1,
                    expected_version=sess_before_rewind.version,
                )
        async with env.sessions() as db:
            with tenant_scope(1):
                sess_after_rewind = await db.get(AgentSession, session_id)
                assert sess_after_rewind is not None and isinstance(sess_after_rewind.task_ledger_json, dict)
                assert sess_after_rewind.task_ledger_json["active_task_id"] is None
                assert set(sess_after_rewind.task_ledger_json["tasks"].keys()) == {task_a_id}
                assert sess_after_rewind.task_ledger_json["tasks"][task_a_id]["status"] == "cancelled"


@pytest.mark.anyio
async def test_task01_update_task_context_tool_resume_and_start_new_task(tmp_path: Path) -> None:
    """验证 update_task_context 工具原生支持 resume_task_id 显式恢复历史任务与 start_new_task 切换新任务。"""
    register_session_plugins()
    async with v2_test_env(tmp_path, db_name="a1_update_ctx_tool.db", seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("admin")
        sess = (await env.client.post("/api/v2/sessions", json={"title": "工具恢复任务测试"}, headers=headers)).json()
        session_id = sess["id"]
        thread_id = sess["thread_id"]

        # 预置一个已取消的历史任务 Task A 到会话 v2 档案
        archived_ledger = {
            "version": 2,
            "active_task_id": None,
            "tasks": {
                "task-alpha": {
                    "task_id": "task-alpha",
                    "status": "cancelled",
                    "revision": 3,
                    "objective": "完成华南渠道价格复盘",
                    "constraints": ["剔除促销赠品"],
                    "acceptance_criteria": ["覆盖全部省级代理"],
                    "decisions": ["统一按净结算价口径"],
                    "evidence": [{"summary": "华南毛利下降 3.2%", "source": "south.csv", "artifact_id": "art-south-9"}],
                    "items": [
                        {"id": "1", "title": "汇总华南明细", "status": "completed"},
                        {"id": "2", "title": "忽略历史测试单", "status": "skipped"},
                        {"id": "3", "title": "定位异常折扣", "status": "cancelled", "depends_on": ["1"]},
                        {"id": "4", "title": "生成复盘结论", "status": "pending", "depends_on": ["3"]},
                    ],
                }
            },
        }
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                await db.execute(
                    update(AgentSession)
                    .where(AgentSession.id == session_id)
                    .values(task_ledger_json=archived_ledger)
                )
                run = await create_run(
                    db,
                    1,
                    session_id=session_id,
                    thread_id=thread_id,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.2,
                    agent_max_output_tokens=1024,
                    model_id=1,
                    input_text="帮我恢复华南价格复盘",
                    request_key="tool-resume-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                lease_token = claimed.lease_token or ""

        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=run_id,
            owner_id=1,
            lease_token=lease_token,
            settings=AppSettings(),
        )
        tool = make_update_task_context_tool(tool_ctx)

        try:
            with tenant_scope(1):
                with pytest.raises(ModelRetry, match="不能同时指定"):
                    await tool.function(
                        SimpleNamespace(deps=tool_ctx, tool_call_id="c-conflict"),
                        resume_task_id="task-alpha",
                        start_new_task=True,
                    )
                with pytest.raises(ModelRetry, match="未在当前会话任务档案中找到"):
                    await tool.function(
                        SimpleNamespace(deps=tool_ctx, tool_call_id="c-missing"),
                        resume_task_id="task-ghost",
                    )

                resumed_raw = await tool.function(
                    SimpleNamespace(deps=tool_ctx, tool_call_id="c-resume"),
                    resume_task_id="task-alpha",
                )
                resumed = json.loads(resumed_raw)
                assert resumed["ok"] is True
                assert resumed["resumed"] is True
                assert resumed["task_id"] == "task-alpha"
                assert resumed["task_status"] == "active"
                assert resumed["task_context"]["objective"] == "完成华南渠道价格复盘"
                assert resumed["task_context"]["evidence"][0]["artifact_id"] == "art-south-9"
                assert [it["status"] for it in resumed["items"]] == ["completed", "skipped", "in_progress", "pending"]

                # 再通过 start_new_task=True 开启全新任务 Beta，不得残留 Alpha 上下文或步骤
                started_raw = await tool.function(
                    SimpleNamespace(deps=tool_ctx, tool_call_id="c-new"),
                    start_new_task=True,
                    objective="起草 Q4 市场预算方案",
                )
                started = json.loads(started_raw)
                assert started["ok"] is True
                assert started["started_new_task"] is True
                assert started["task_id"] != "task-alpha"
                assert started["items"] == []
                assert started["task_context"] == {"objective": "起草 Q4 市场预算方案"}
        finally:
            unregister_plan_store(run_id)

        async with env.sessions() as db:
            with tenant_scope(1):
                sess_after = await db.get(AgentSession, session_id)
                assert sess_after is not None and isinstance(sess_after.task_ledger_json, dict)
                assert sess_after.task_ledger_json["tasks"]["task-alpha"]["status"] == "paused"
                active_tid = sess_after.task_ledger_json["active_task_id"]
                assert active_tid is not None and active_tid != "task-alpha"
                assert sess_after.task_ledger_json["tasks"][active_tid]["objective"] == "起草 Q4 市场预算方案"
                assert sess_after.task_ledger_json["tasks"][active_tid]["items"] == []


def test_task02_no_substring_fuzzy_matching_and_duplicate_title_guard() -> None:
    """TASK-02 复现与验证：删除子串模糊匹配与唯一 in_progress 猜测，仅允许精确 plan_item_id 或无歧义唯一完整标题匹配。"""
    items_east_first = [
        {"id": "step-east", "title": "核对华东合同", "status": "in_progress"},
        {"id": "step-south", "title": "核对华南合同", "status": "pending"},
    ]
    items_south_first = [
        {"id": "step-south", "title": "核对华南合同", "status": "pending"},
        {"id": "step-east", "title": "核对华东合同", "status": "in_progress"},
    ]

    # 即使存在唯一 in_progress，子串「核对」也不得误绑定
    assert _match_parent_task_item_index(items_east_first, title_hint="核对") is None
    assert _match_parent_task_item_index(items_south_first, title_hint="核对") is None

    # 显式 plan_item_id 精确命中
    assert _match_parent_task_item_index(items_east_first, plan_item_id="step-south", title_hint="核对") == 1
    assert _match_parent_task_item_index(items_south_first, plan_item_id="step-south", title_hint="核对") == 0

    # 显式传入不存在的 plan_item_id 时，绝不回退到 title_hint
    assert _match_parent_task_item_index(items_east_first, plan_item_id="nonexistent", title_hint="核对华东合同") is None

    # 重复标题无 plan_item_id 时因歧义返回 None；传入 plan_item_id 时精确命中目标项
    dup_items = [
        {"id": "dup-1", "title": "核对合同", "status": "in_progress"},
        {"id": "dup-2", "title": "核对合同", "status": "pending"},
    ]
    assert _match_parent_task_item_index(dup_items, title_hint="核对合同") is None
    assert _match_parent_task_item_index(dup_items, plan_item_id="dup-2", title_hint="核对合同") == 1


@pytest.mark.anyio
async def test_task02_explicit_plan_item_id_survives_duplicates_rename_reorder_oob_delete_and_takeover(
    tmp_path: Path,
) -> None:
    """TASK-02 全链路对抗验收：重复标题、改名、重排、乱序完成、删除计划项与 Worker 故障转移接管下零错绑。"""
    register_delegation_plugins()
    async with v2_test_env(tmp_path, db_name="a1_task02_binding.db", seed_default_model=True, seed_default_agent=True) as env:
        sess = (await env.client.post("/api/v2/sessions", json={"title": "TASK-02 稳定绑定验收"}, headers=env.auth("admin"))).json()
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                parent = await create_run(
                    db,
                    1,
                    session_id=sess["id"],
                    thread_id=sess["thread_id"],
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.2,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="并行核对华东与华南合同",
                    request_key="task02-parent-1",
                )
                parent = await claim_run(db, parent.id, worker_id="worker-old")
                parent_id = parent.id
                parent_lease = parent.lease_token or ""
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == parent_id)
                    .values(
                        task_list={
                            "version": 1,
                            "revision": 1,
                            "task_id": "task-contracts",
                            "task_status": "active",
                            "items": [
                                {"id": "east", "title": "核对合同", "status": "in_progress"},
                                {"id": "south", "title": "核对合同", "status": "in_progress"},
                                {"id": "ephemeral", "title": "核对临时附件", "status": "pending"},
                            ],
                        }
                    )
                )

        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=parent_id,
            owner_id=1,
            lease_token=parent_lease,
            settings=AppSettings(),
        )
        deleg_tool = make_delegation_tool(tool_ctx, allowed_agent_ids=None, allow_ad_hoc=True)
        with tenant_scope(1):
            raw_res = await deleg_tool.function(
                SimpleNamespace(deps=tool_ctx, tool_call_id="call-t02-dup"),
                tasks=[
                    {
                        "agent_id": None,
                        "role": "华东法务",
                        "task": "核对合同",
                        "plan_item_id": "east",
                        "instruction": "核对华东区合同。",
                    },
                    {
                        "agent_id": None,
                        "role": "华南法务",
                        "task": "核对合同",
                        "plan_item_id": "south",
                        "instruction": "核对华南区合同。",
                    },
                    {
                        "agent_id": None,
                        "role": "附件助理",
                        "task": "核对临时附件",
                        "plan_item_id": "ephemeral",
                        "instruction": "核对临时附件。",
                    },
                ],
                background=True,
                wait="all",
            )
        dispatched = json.loads(raw_res)["dispatched"]
        child_east_id, child_south_id, child_ephemeral_id = (item["run_id"] for item in dispatched)

        # 1. 验证派发事务内按 plan_item_id 精确绑定 assigned_run_ids
        async with env.sessions() as db:
            with tenant_scope(1):
                p_row = await db.get(AgentRun, parent_id)
                assert p_row is not None and isinstance(p_row.task_list, dict)
                by_id = {it["id"]: it for it in p_row.task_list["items"]}
                assert by_id["east"]["assigned_run_ids"] == [child_east_id]
                assert by_id["south"]["assigned_run_ids"] == [child_south_id]
                assert by_id["ephemeral"]["assigned_run_ids"] == [child_ephemeral_id]

        # 2. 模拟：改名 + 重排（south 排在 east 前）+ 删除 ephemeral + Worker 故障转移接管（lease_epoch 递增、换新 worker_id 与新 lease_token）
        unregister_plan_store(parent_id)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                p_cur = await db.get(AgentRun, parent_id)
                assert p_cur is not None and isinstance(p_cur.task_list, dict)
                old_by_id = {it["id"]: dict(it) for it in p_cur.task_list["items"]}
                renamed_south = {**old_by_id["south"], "title": "华南2026复核（已改名并置顶）"}
                renamed_east = {**old_by_id["east"], "title": "华东2026复核（已改名并后移）"}
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == parent_id)
                    .values(
                        worker_id="worker-takeover",
                        lease_epoch=int(p_cur.lease_epoch or 0) + 1,
                        lease_token="takeover-token-002",
                        task_list={
                            **p_cur.task_list,
                            "revision": int(p_cur.task_list["revision"]) + 1,
                            "items": [renamed_south, renamed_east],  # ephemeral 已被删除
                        },
                    )
                )

        # 3. 乱序完成：ephemeral 先完成（已删除，不得错绑到 south/east），随后 south 完成，最后 east 完成
        art_ephemeral = str(uuid4())
        art_south = str(uuid4())
        art_east = str(uuid4())
        for child_id, art_id, fname in (
            (child_ephemeral_id, art_ephemeral, "临时附件报告.md"),
            (child_south_id, art_south, "华南合同审查报告.md"),
            (child_east_id, art_east, "华东合同审查报告.md"),
        ):
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    c_run = await claim_run(db, child_id)
                    db.add(
                        Artifact(
                            id=art_id,
                            tenant_id=1,
                            owner_id=1,
                            run_id=c_run.id,
                            publication_key=f"pub-{art_id[:8]}",
                            filename=fname,
                            media_type="text/markdown",
                            byte_size=256,
                            sha256="d" * 64,
                            storage_key=f"gen/{art_id}",
                            source=ArtifactOrigin.GENERATED.value,
                            visibility=ArtifactVisibility.DELIVERABLE.value,
                            state=ArtifactState.READY.value,
                            status=1,
                            is_deleted=0,
                        )
                    )
                    await db.flush()
                    done = await complete_run(db, c_run.id, attempt_from_run(c_run), final_text=f"已完成 {fname}")
                    await on_delegation_run_state_changed(db, done, RunState.COMPLETED, shanghai_now(naive=True))

        async with env.sessions() as db:
            with tenant_scope(1):
                p_final = await db.get(AgentRun, parent_id)
                assert p_final is not None and isinstance(p_final.task_list, dict)
                final_by_id = {it["id"]: it for it in p_final.task_list["items"]}
                assert set(final_by_id.keys()) == {"south", "east"}
                assert final_by_id["south"]["deliverable_artifact_ids"] == [art_south]
                assert final_by_id["east"]["deliverable_artifact_ids"] == [art_east]
                assert art_ephemeral not in final_by_id["south"]["deliverable_artifact_ids"]
                assert art_ephemeral not in final_by_id["east"]["deliverable_artifact_ids"]


@pytest.mark.anyio
async def test_task02_map_subagents_explicit_plan_item_id_binding(tmp_path: Path) -> None:
    """验证 MapSubagentsIn.plan_item_id 将所有批处理子代理稳定绑定至指定计划项而非其他进行中步骤。"""
    register_delegation_plugins()
    async with v2_test_env(tmp_path, db_name="a1_task02_map.db", seed_default_model=True, seed_default_agent=True) as env:
        sess = (await env.client.post("/api/v2/sessions", json={"title": "Map plan_item_id 绑定"}, headers=env.auth("admin"))).json()
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                parent = await create_run(
                    db,
                    1,
                    session_id=sess["id"],
                    thread_id=sess["thread_id"],
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.2,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="批量提取三份合同字段",
                    request_key="task02-map-parent-1",
                )
                parent = await claim_run(db, parent.id)
                parent_id = parent.id
                parent_lease = parent.lease_token or ""
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == parent_id)
                    .values(
                        task_list={
                            "version": 1,
                            "revision": 1,
                            "task_id": "task-map-batch",
                            "task_status": "active",
                            "items": [
                                {"id": "other-step", "title": "前置准备", "status": "in_progress"},
                                {"id": "batch-step", "title": "批量抽取合同字段", "status": "pending"},
                            ],
                        }
                    )
                )

        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=parent_id,
            owner_id=1,
            lease_token=parent_lease,
            settings=AppSettings(),
        )
        map_tool = make_map_subagents_tool(tool_ctx, allowed_agent_ids=None, allow_ad_hoc=True)
        with tenant_scope(1):
            with pytest.raises(CallDeferred) as exc_info:
                await map_tool.function(
                    SimpleNamespace(deps=tool_ctx, tool_call_id="call-map-t02"),
                    items=["合同A", "合同B"],
                    instruction_template="抽取 {item} 的金额",
                    role="batch_worker",
                    plan_item_id="batch-step",
                )
        child_ids = exc_info.value.metadata["payload"]["child_run_ids"]
        assert len(child_ids) == 2

        async with env.sessions() as db:
            with tenant_scope(1):
                p_row = await db.get(AgentRun, parent_id)
                assert p_row is not None and isinstance(p_row.task_list, dict)
                by_id = {it["id"]: it for it in p_row.task_list["items"]}
                assert by_id["other-step"].get("assigned_run_ids", []) == []
                assert by_id["batch-step"]["assigned_run_ids"] == child_ids
                children = list((await db.scalars(select(AgentRun).where(AgentRun.id.in_(child_ids)))).all())
                assert len(children) == 2
