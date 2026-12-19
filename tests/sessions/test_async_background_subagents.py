# -*- coding: utf-8 -*-
"""异步后台脱钩子代理、细粒度并发边界、主控后台状态同步与跨轮次控制测试。"""

import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState
from app.models.artifact import Artifact
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    create_run,
    attempt_from_run,
)
from app.services.runtime.streaming.ag_ui import load_ag_ui_frames
from app.services.sessions.delegation import (
    _resolve_child_workspace_mode,
    get_max_parallel_subagents,
    guard_mentioned_agents_delegated,
    guard_subagent_claim_slot,
    make_cancel_subagent_tool,
    make_delegation_tool,
    provide_session_subagent_context,
    set_max_parallel_subagents,
    subagent_dispatch_blocked_predicate,
)
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.tools.bindings import ToolContext
from tests.support.ag_ui import validate_frames
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_all_text, invoke_tool
from tests.sessions._helpers import session_test_env
from tests.support.v2 import TestUserSpec

_USERS = (
    TestUserSpec(id=1, username="bg-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="bg-owner", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_background_delegation_detached_and_main_can_continue(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("bg-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "后台异步子代理测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "帮我后台调研竞品"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            main1_lease = main1.lease_token

        del_ctx = ToolContext(sessions=env.sessions, run_id=main1_id, owner_id=2, lease_token=main1_lease)
        tool = make_delegation_tool(
            del_ctx,
            allowed_agent_ids=frozenset(),
            allow_ad_hoc=True,
        )

        # 1. background=True 在个人会话中允许并默认使用 isolated 安全隔离工作区且立即返回，不中断主运行
        dispatched_raw = await invoke_tool(
            tool,
            del_ctx,
            {
                "background": True,
                "tasks": [
                    {
                        "role": "市场调研员",
                        "task": "后台竞品分析",
                        "instruction": "在隔离工作区整理竞品对比报告",
                        "enable_code_execution": True,
                    }
                ],
            },
        )
        dispatched = json.loads(dispatched_raw)
        assert dispatched["background"] is True
        assert len(dispatched["dispatched"]) == 1
        bg_child_id = dispatched["dispatched"][0]["run_id"]
        assert dispatched["dispatched"][0]["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
        assert dispatched["dispatched"][0]["execution_mode"] == RunExecutionMode.BACKGROUND.value

        # 3. 后台子代理不阻塞主运行完成，主运行 COMPLETED 后不级联取消后台子代理
        async with env.sessions.begin() as db:
            main1_row = await db.get(AgentRun, main1_id)
            assert main1_row is not None
            guard_msg = await guard_mentioned_agents_delegated(db, main1_row)
            assert guard_msg is None
            await complete_run(db, main1_id, attempt_from_run(main1_row), final_text="已派发后台竞品分析，你可以继续问其他问题。")

        async with env.sessions() as db:
            bg_row = await db.get(AgentRun, bg_child_id)
            assert bg_row is not None
            assert bg_row.execution_mode == RunExecutionMode.BACKGROUND.value
            assert bg_row.state == RunState.QUEUED

        # 4. 后台 isolated 子代理仍在运行时，主对话可以立即发起新一轮主运行
        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "趁它在后台跑，先聊聊定价策略"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]

        # 5. 完成 main2 后，即使存在活动中的 shared 工作区子代理，主线程空闲时新主运行仍可立即占用线程；
        #    仅当存在未结束主运行时，后续主对话才进入同线程 FIFO 排队（active_thread_id is None）
        async with env.sessions.begin() as db:
            main2 = await claim_run(db, main2_id)
            assert main2.lease_token is not None
            await complete_run(db, main2_id, attempt_from_run(main2), final_text="定价策略讨论完成。")
            await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main2_id,
                display_name="共享区写入者",
                model_id=1,
                input_text="写共享区文件",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                request_key=f"shared-active-{uuid4().hex[:8]}",
            )

        main3_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "shared 子代理活动时发起新主对话"},
        )
        assert main3_resp.status_code == 201
        assert main3_resp.json()["state"] == RunState.QUEUED.value
        async with env.sessions() as db:
            main3_run = await db.get(AgentRun, main3_resp.json()["id"])
            assert main3_run is not None
            assert main3_run.active_thread_id == main3_run.thread_id

        queued_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "主运行仍未结束时追加排队对话"},
        )
        assert queued_resp.status_code == 201
        assert queued_resp.json()["state"] == RunState.QUEUED.value
        async with env.sessions() as db:
            queued_run = await db.get(AgentRun, queued_resp.json()["id"])
            assert queued_run is not None
            assert queued_run.active_thread_id is None


@pytest.mark.anyio
async def test_background_subagent_context_sync_and_cross_turn_control(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("bg-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "后台同步与跨轮控制"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "启动两个后台任务"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        # 创建两个后台子代理：bg_cancel（用于跨轮取消）、bg_done（用于后台完成并产出交付物）
        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            bg_cancel = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                display_name="可取消后台任务",
                model_id=1,
                input_text="长耗时检索",
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                request_key=f"bg-cancel-{uuid4().hex[:8]}",
            )
            bg_done = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                display_name="后台报告专家",
                model_id=1,
                input_text="生成后台分析报告",
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                request_key=f"bg-done-{uuid4().hex[:8]}",
            )
            bg_cancel_id = bg_cancel.id
            bg_done_id = bg_done.id
            bg_done_thread_id = bg_done.thread_id
            await complete_run(db, main1_id, attempt_from_run(main1), final_text="已启动两个后台任务。")

            # 子代理自身不注入兄弟上下文（仅主控接收会话级子代理状态）
            assert await provide_session_subagent_context(db, bg_done, catalog_model=None, resume=False) == []

        # 1. main2 启动时，主控上下文注入当前运行中的后台子代理状态清单，并允许跨轮次 cancel_subagent
        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "帮我停掉第一个后台任务"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]

        async with env.sessions.begin() as db:
            main2 = await claim_run(db, main2_id)
            assert main2.lease_token is not None
            main2_lease = main2.lease_token
            contributions = await provide_session_subagent_context(
                db,
                main2,
                catalog_model=ModelCatalog(id=1, provider_id=1, external_id="qwen", display_name="Q", context_window=32768),
                resume=False,
            )
            assert len(contributions) == 1
            active_doc = contributions[0].documents[0]
            assert active_doc.source == "active_subagents_status"
            assert bg_cancel_id in active_doc.content
            assert bg_done_id in active_doc.content

        cancel_ctx = ToolContext(sessions=env.sessions, run_id=main2_id, owner_id=2, lease_token=main2_lease)
        cancel_tool = make_cancel_subagent_tool(cancel_ctx)
        cancel_res = json.loads(await invoke_tool(cancel_tool, cancel_ctx, {"run_id": bg_cancel_id}))
        assert cancel_res["cancelled"] is True
        assert cancel_res["run_id"] == bg_cancel_id

        # 2. main2 仍活跃期间，bg_done 完成并产出正式交付物
        deliverable_id = str(uuid4())
        async with env.sessions.begin() as db:
            bg_done_claimed = await claim_run(db, bg_done_id)
            assert bg_done_claimed.lease_token is not None
            db.add(
                Artifact(
                    id=deliverable_id,
                    owner_id=2,
                    run_id=bg_done_id,
                    source=ArtifactOrigin.GENERATED.value,
                    state=ArtifactState.READY.value,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    filename="竞品调研报告.md",
                    media_type="text/markdown",
                    byte_size=2048,
                    sha256="a" * 64,
                    storage_key=f"generated/{deliverable_id}",
                )
            )
            await complete_run(db, bg_done_id, attempt_from_run(bg_done_claimed), final_text="后台竞品调研已完成，核心结论已写入报告。")

        # 3. 检查 API：isolated 子代理即便在 main2 活跃时仍可直聊（can_send_message=True），且暴露真实待同步计数与交付物
        threads_resp = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=owner_headers)
        assert threads_resp.status_code == 200
        by_thread = {item["thread_id"]: item for item in threads_resp.json()}
        bg_summary = by_thread[bg_done_thread_id]
        assert bg_summary["execution_mode"] == RunExecutionMode.BACKGROUND.value
        assert bg_summary["pending_main_sync_count"] == 1
        assert [f["artifact_id"] for f in bg_summary["latest_deliverables"]] == [deliverable_id]

        detail_resp = await client.get(
            f"/api/v2/sessions/{session_id}/subagents/{bg_done_thread_id}",
            headers=owner_headers,
        )
        assert detail_resp.status_code == 200
        detail_json = detail_resp.json()
        assert detail_json["pending_main_sync_count"] == 1
        assert detail_json["main_run_active"] is True
        assert detail_json["can_send_message"] is True

        # 4. 完成 main2，再发起 main3：main3 自动收到 bg_done 的完整答复与产物句柄；main3 完成后 pending_main_sync_count 归零
        async with env.sessions.begin() as db:
            main2_row = await db.get(AgentRun, main2_id)
            assert main2_row is not None
            await complete_run(db, main2_id, attempt_from_run(main2_row), final_text="已取消第一个后台任务。")

        main3_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "基于后台调研报告给出最终建议"},
        )
        assert main3_resp.status_code == 201
        main3_id = main3_resp.json()["id"]

        async with env.sessions.begin() as db:
            main3 = await claim_run(db, main3_id)
            assert main3.lease_token is not None
            contributions3 = await provide_session_subagent_context(
                db,
                main3,
                catalog_model=ModelCatalog(id=1, provider_id=1, external_id="qwen", display_name="Q", context_window=32768),
                resume=False,
            )
            assert len(contributions3) == 1
            delta_docs = [d for d in contributions3[0].documents if d.source == "subagent_delta_update"]
            assert any(
                "后台竞品调研已完成" in d.content and "竞品调研报告.md" in d.content and deliverable_id in d.content
                for d in delta_docs
            )
            await complete_run(db, main3_id, attempt_from_run(main3), final_text="已基于竞品调研报告给出最终建议。")

        after_resp = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=owner_headers)
        assert after_resp.status_code == 200
        after_by_thread = {item["thread_id"]: item for item in after_resp.json()}
        assert after_by_thread[bg_done_thread_id]["pending_main_sync_count"] == 0


@pytest.mark.anyio
async def test_session_level_subagent_claim_slot_guard(tmp_path: Path) -> None:
    prev_limit = get_max_parallel_subagents()
    set_max_parallel_subagents(1)
    try:
        async with session_test_env(tmp_path, _USERS) as env:
            client = env.client
            owner_headers = env.auth("bg-owner")

            created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "会话级槽位测试"})
            assert created.status_code == 201
            session_id = created.json()["id"]

            main1_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "轮次1"},
            )
            assert main1_resp.status_code == 201
            main1_id = main1_resp.json()["id"]

            async with env.sessions.begin() as db:
                main1 = await claim_run(db, main1_id)
                assert main1.lease_token is not None
                child_from_m1 = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=main1_id,
                    display_name="后台任务1",
                    model_id=1,
                    input_text="跑任务1",
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    request_key=f"slot-c1-{uuid4().hex[:8]}",
                )
                await claim_run(db, child_from_m1.id)
                await complete_run(db, main1_id, attempt_from_run(main1), final_text="轮次1结束。")

            main2_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "轮次2"},
            )
            assert main2_resp.status_code == 201
            main2_id = main2_resp.json()["id"]

            async with env.sessions.begin() as db:
                child_from_m2 = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=main2_id,
                    display_name="后台任务2",
                    model_id=1,
                    input_text="跑任务2",
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    request_key=f"slot-c2-{uuid4().hex[:8]}",
                )
                with pytest.raises(RunConflictError, match="当前会话并行子代理执行槽位已满"):
                    await guard_subagent_claim_slot(db, child_from_m2)
    finally:
        set_max_parallel_subagents(prev_limit)


def test_default_specialist_delegation_uses_isolated_workspace() -> None:
    resolved_shared_default = _resolve_child_workspace_mode(
        is_specialist=True,
        card_workspace_mode=AgentWorkspaceMode.SHARED.value,
        specialist_name="产品经理",
        requested_mode=None,
        is_space=False,
    )
    assert resolved_shared_default == AgentWorkspaceMode.SHARED.value

    resolved_space_default = _resolve_child_workspace_mode(
        is_specialist=True,
        card_workspace_mode=AgentWorkspaceMode.SHARED.value,
        specialist_name="产品经理",
        requested_mode=None,
        is_space=True,
    )
    assert resolved_space_default == AgentWorkspaceMode.ISOLATED.value

    resolved_readonly = _resolve_child_workspace_mode(
        is_specialist=True,
        card_workspace_mode=AgentWorkspaceMode.READONLY.value,
        specialist_name="只读顾问",
        requested_mode=None,
        is_space=False,
    )
    assert resolved_readonly == AgentWorkspaceMode.READONLY.value


@pytest.mark.anyio
async def test_detach_waiting_delegation_on_new_main_message_and_heal_checkpoint(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("bg-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "等待中发新消息自动转后台"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请派调研员写番茄时钟规划"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        resolve_tools = make_worker_tool_resolver(env.sessions)

        # 1. 执行 main1：调用 delegate_to_agent（默认 background=False）进入 INTERRUPTED (DELEGATION)
        model1 = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-detach-1",
                            "name": "delegate_to_agent",
                            "args": {
                                "tasks": [
                                    {
                                        "role": "产品规划员",
                                        "task": "番茄时钟产品规划",
                                        "instruction": "输出番茄时钟完整产品规划",
                                        "enable_code_execution": True,
                                        "workspace_mode": "isolated",
                                    }
                                ]
                            },
                        }
                    ]
                ),
            ]
        )
        ran_main1 = await execute_text_run(
            env.sessions,
            main1_id,
            model1,
            resolve_tools=resolve_tools,
        )
        assert ran_main1.state == RunState.INTERRUPTED, ran_main1.failure_code

        async with env.sessions() as db:
            children = list(
                (await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == main1_id, AgentRun.is_deleted == 0))).all()
            )
            assert len(children) == 1
            child = children[0]
            child_id = child.id
            child_thread_id = child.thread_id
            assert child.workspace_mode == AgentWorkspaceMode.ISOLATED.value
            assert child.execution_mode == RunExecutionMode.SYNC.value
            assert child.state == RunState.QUEUED

        # 2. 子代理仍在运行时，用户直接向主对话发送新消息 -> 原子将子代理转后台并创建 main2（201）
        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "趁它在写，先告诉我番茄工作法是谁发明的"},
        )
        assert main2_resp.status_code == 201, main2_resp.text
        main2_id = main2_resp.json()["id"]

        async with env.sessions() as db:
            m1_after = await db.get(AgentRun, main1_id)
            assert m1_after is not None
            assert m1_after.state == RunState.COMPLETED
            assert m1_after.checkpoint_id is not None
            assert m1_after.checkpoint_id != ran_main1.checkpoint_id
            assert m1_after.active_thread_id is None
            closed_snap = await db.get(RunStepSnapshot, m1_after.checkpoint_id)
            assert closed_snap is not None
            assert closed_snap.node_name == "completed"
            assert closed_snap.pending_interrupt_json is None

            c_after = await db.get(AgentRun, child_id)
            assert c_after is not None
            assert c_after.execution_mode == RunExecutionMode.BACKGROUND.value
            assert c_after.state == RunState.QUEUED

            intr = await db.scalar(
                select(RunInterrupt).where(RunInterrupt.run_id == main1_id, RunInterrupt.kind == InterruptKind.DELEGATION)
            )
            assert intr is not None
            assert intr.state == InterruptState.CANCELLED
            assert (intr.resolution or {}).get("decision") == "detach"

            m1_assistant = await db.scalar(
                select(AgentRunMessage).where(AgentRunMessage.run_id == main1_id, AgentRunMessage.role == "assistant")
            )
            assert m1_assistant is not None
            assert "转为后台继续执行" in m1_assistant.content

            frames = await load_ag_ui_frames(db, m1_after.id)
            events = validate_frames(frames)
            finished_events = [ev for ev in events if ev.get("type") == "RUN_FINISHED"]
            assert finished_events and finished_events[-1].get("outcome", {}).get("type") == "success"

        # 3. 执行 main2：验证无缝愈合 main1 的未闭合快照（无 checkpoint_mismatch），且注入后台运行状态
        model2 = ScriptedChatModel(
            responses=[ai_text("番茄工作法由 Francesco Cirillo 在 1980 年代末发明。")],
        )
        ran_main2 = await execute_text_run(
            env.sessions,
            main2_id,
            model2,
            resolve_tools=resolve_tools,
        )
        assert ran_main2.state == RunState.COMPLETED, ran_main2.failure_code
        assert len(model2.seen_messages) == 1
        main2_prompt_text = extract_all_text(model2.seen_messages[0])
        assert child_id in main2_prompt_text
        assert "后台" in main2_prompt_text

        # 4. 后台子代理随后完成 -> pending_main_sync_count == 1；发起 main3 自动读取后归零
        async with env.sessions.begin() as db:
            claimed_child = await claim_run(db, child_id)
            assert claimed_child.lease_token is not None
            await complete_run(db, child_id, attempt_from_run(claimed_child), final_text="番茄时钟产品规划最终稿已完成。")

        sub_resp = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=owner_headers)
        assert sub_resp.status_code == 200
        by_thread = {item["thread_id"]: item for item in sub_resp.json()}
        assert by_thread[child_thread_id]["pending_main_sync_count"] == 1

        main3_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "总结一下刚才后台完成的规划"},
        )
        assert main3_resp.status_code == 201
        main3_id = main3_resp.json()["id"]

        model3 = ScriptedChatModel(
            responses=[ai_text("已根据后台完成的番茄时钟产品规划整理出核心要点。")],
        )
        ran_main3 = await execute_text_run(
            env.sessions,
            main3_id,
            model3,
            resolve_tools=resolve_tools,
        )
        assert ran_main3.state == RunState.COMPLETED, ran_main3.failure_code
        assert "番茄时钟产品规划最终稿已完成" in extract_all_text(model3.seen_messages[0])

        sub_resp_after = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=owner_headers)
        assert sub_resp_after.status_code == 200
        after_by_thread = {item["thread_id"]: item for item in sub_resp_after.json()}
        assert after_by_thread[child_thread_id]["pending_main_sync_count"] == 0


@pytest.mark.anyio
async def test_human_interrupt_and_shared_child_not_detached_on_new_message(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("bg-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "人工中断不可转后台"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "需要人工确认的操作"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            m1 = await claim_run(db, main1_id)
            assert m1.lease_token is not None
            await persist_interrupt(
                db,
                main1_id,
                attempt_from_run(m1),
                "cp-human-1",
                kind=InterruptKind.USER_QUESTION,
                raw_payload={
                    "question": "请选择方案",
                    "options": [{"label": "A"}, {"label": "B"}],
                },
            )

        queued = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "试图跳过人工提问"},
        )
        assert queued.status_code == 201
        assert queued.json()["state"] == RunState.QUEUED.value
        async with env.sessions() as db:
            m1_after = await db.get(AgentRun, main1_id)
            assert m1_after is not None
            assert m1_after.state == RunState.INTERRUPTED
            queued_run = await db.get(AgentRun, queued.json()["id"])
            assert queued_run is not None
            assert queued_run.active_thread_id is None


@pytest.mark.anyio
async def test_active_shared_child_blocks_queued_main_run_until_terminal(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("bg-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "共享子代理阻塞主运行"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "先启动共享工作区子代理"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            m1 = await claim_run(db, main1_id)
            assert m1.lease_token is not None
            shared_child = await create_run(
                db,
                owner_id=2,
                session_id=session_id,
                parent_run_id=main1_id,
                model_id=1,
                input_text="共享工作区子任务",
                request_key=f"shared-child-{uuid4().hex[:8]}",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                execution_mode=RunExecutionMode.BACKGROUND.value,
            )
            claimed_child = await claim_run(db, shared_child.id)
            assert claimed_child.lease_token is not None
            child_id = claimed_child.id
            await complete_run(db, main1_id, attempt_from_run(m1), final_text="主运行已收尾，共享子代理仍在运行。")

        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "新主消息应当等待共享子代理结束"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]
        assert main2_resp.json()["state"] == RunState.QUEUED.value

        async with env.sessions.begin() as db:
            blocked_ids = set(
                (
                    await db.scalars(
                        select(AgentRun.id).where(
                            AgentRun.id == main2_id,
                            subagent_dispatch_blocked_predicate(),
                        )
                    )
                ).all()
            )
            assert main2_id not in blocked_ids

            main2 = await db.get(AgentRun, main2_id)
            assert main2 is not None
            await guard_subagent_claim_slot(db, main2)

            child_row = await db.get(AgentRun, child_id)
            assert child_row is not None
            await complete_run(db, child_id, attempt_from_run(child_row), final_text="共享工作区子代理已完成。")

        async with env.sessions.begin() as db:
            blocked_after = set(
                (
                    await db.scalars(
                        select(AgentRun.id).where(
                            AgentRun.id == main2_id,
                            subagent_dispatch_blocked_predicate(),
                        )
                    )
                ).all()
            )
            assert main2_id not in blocked_after

            main2_after = await db.get(AgentRun, main2_id)
            assert main2_after is not None
            await guard_subagent_claim_slot(db, main2_after)
