# -*- coding: utf-8 -*-
"""Worker W1 步间闭合边界协作让出、无感续跑、重排上限保护与 Phase 2 worker_restarted 收口单测。"""

import asyncio
from datetime import timedelta
from pathlib import Path

import pytest
from ag_ui.core import EventType
from sqlalchemy import select

from app.core.enums.common import UserRole
from app.core.enums.run import RunRuntimeFailureReason, RunState, describe_run_failure
from app.core.settings import AppSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import (
    MAX_DRAIN_REQUEUE_COUNT,
    claim_run,
    count_drain_requeues,
    create_run,
    requeue_run_for_drain,
)
from app.services.runs.streaming.ag_ui import load_ag_ui_frames
from app.services.tools.assembly import finalize_resolved_toolset
from app.services.worker.monitor import count_active_workers, register_worker, stop_worker, touch_worker
from app.services.worker.queue import claim_next_run
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_tool_returns,
    make_test_tool,
)
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_worker_drain_phase1_cooperative_yield_and_seamless_resume(tmp_path: Path) -> None:
    """验证 Phase 1 步间闭合边界退回 QUEUED、保持线程占位、新 Worker 无感续跑且不重发 RUN_STARTED。"""
    async with v2_test_env(
        tmp_path,
        db_name="w1-yield-resume.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run1 = await create_run(db, 1, input_text="长任务请分步完成", max_queue_wait_seconds=60)
            # 将初始 queue_expires_at 置为已过期，验证重排时会自动刷新 queue_expires_at
            run1.queue_expires_at = shanghai_now(naive=True) + timedelta(seconds=300)
            run1_id = run1.id
            thread_id = run1.thread_id
            # 同线程排队的后续任务，在 run1 退回 QUEUED 期间必须继续被阻塞
            run2 = await create_run(db, 1, thread_id=thread_id, input_text="同线程下一条", allow_thread_queue=True)
            run2_id = run2.id

        drain_event = asyncio.Event()
        tool_invocations = 0

        async def step_tool() -> str:
            nonlocal tool_invocations
            tool_invocations += 1
            # 第 1 步工具执行完毕瞬间模拟 Worker 收到优雅停机信号
            drain_event.set()
            return "step-1-ok"

        async def resolve_tools(_db, _run):
            fin = finalize_resolved_toolset(
                sessions=env.sessions,
                run=_run,
                lease_token=_run.lease_token or "",
                tools=[make_test_tool("step_tool", step_tool)],
                interrupt_on={},
                settings=AppSettings(),
            )
            assert not isinstance(fin, str)
            return fin

        # Worker 1：执行第 1 步模型+工具并提交闭合快照后，在进入第 2 步模型请求前协作让出
        worker1_model_calls = 0

        def worker1_handler(messages, _settings, _params):
            nonlocal worker1_model_calls
            worker1_model_calls += 1
            returns = extract_tool_returns(messages)
            if not returns:
                return ai_tool_calls([{"id": "tc-w1", "name": "step_tool", "args": {}}])
            raise AssertionError("Worker 1 不应在 drain_event 置位后发起第 2 步模型调用")

        yielded = await execute_text_run(
            env.sessions,
            run1_id,
            ScriptedChatModel(handler=worker1_handler),
            resolve_tools=resolve_tools,
            drain_event=drain_event,
        )
        assert yielded.state == RunState.QUEUED
        assert yielded.active_thread_id == thread_id
        assert yielded.checkpoint_id is not None
        assert yielded.lease_token is None
        assert yielded.queue_expires_at is not None and yielded.queue_expires_at > shanghai_now(naive=True)
        assert worker1_model_calls == 1
        assert tool_invocations == 1

        async with env.sessions() as db:
            assert await count_drain_requeues(db, run1_id) == 1

        # 队列认领顺序：必须优先认领被退回的 run1，而不是同线程排队的 run2
        claimed = await claim_next_run(env.sessions, include_approved=True)
        assert claimed is not None and claimed.run.id == run1_id and claimed.resumed is False
        assert claimed.run.id != run2_id

        # Worker 2：从闭合检查点无感续跑，直接看到第 1 步工具结果并完成回答，且不重复追加用户输入
        worker2_seen_user_prompts: list[int] = []

        def worker2_handler(messages, _settings, _params):
            returns = extract_tool_returns(messages)
            assert len(returns) == 1 and "step-1-ok" in str(returns[0].content)
            user_prompt_count = sum(
                1
                for msg in messages
                for part in getattr(msg, "parts", ())
                if getattr(part, "part_kind", None) == "user-prompt"
            )
            worker2_seen_user_prompts.append(user_prompt_count)
            return ai_text("续跑完成全部审核")

        finished = await execute_text_run(
            env.sessions,
            run1_id,
            ScriptedChatModel(handler=worker2_handler),
            resolve_tools=resolve_tools,
            claimed_run=claimed.run,
            drain_event=asyncio.Event(),
        )
        assert finished.state == RunState.COMPLETED
        assert finished.active_thread_id is None
        assert worker2_seen_user_prompts == [1]
        assert finished.model_call_count == 2
        assert finished.tool_call_count == 1

        # AG-UI 事件流无缝衔接：全生命周期仅 1 个 RUN_STARTED 与 1 个 RUN_FINISHED
        async with env.sessions() as db:
            frames = await load_ag_ui_frames(db, run1_id)
        frame_types = [f["event"]["type"] for f in frames]
        assert frame_types.count(EventType.RUN_STARTED.value) == 1
        assert frame_types.count(EventType.RUN_FINISHED.value) == 1


@pytest.mark.anyio
async def test_worker_drain_requeue_cap_prevents_infinite_loop(tmp_path: Path) -> None:
    """验证达到 MAX_DRAIN_REQUEUE_COUNT 上限后拒绝继续重排，避免重启死循环。"""
    async with v2_test_env(
        tmp_path,
        db_name="w1-requeue-cap.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="反复重启测试")
            run_id = run.id

        for idx in range(MAX_DRAIN_REQUEUE_COUNT):
            async with env.sessions.begin() as db:
                claimed = await claim_run(db, run_id)
                requeued = await requeue_run_for_drain(db, run_id, claimed.lease_token or "", checkpoint_id=f"cp-{idx}")
                assert requeued is not None and requeued.state == RunState.QUEUED

        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            refused = await requeue_run_for_drain(db, run_id, claimed.lease_token or "", checkpoint_id="cp-over")
            assert refused is None
            assert await count_drain_requeues(db, run_id) == MAX_DRAIN_REQUEUE_COUNT


@pytest.mark.anyio
async def test_worker_drain_phase2_forced_cancel_settles_worker_restarted(tmp_path: Path) -> None:
    """验证 Phase 2 排空超时被 task.cancel() 强杀时，立即闭合快照并结算为 worker_restarted 而非遗留 RUNNING。"""
    async with v2_test_env(
        tmp_path,
        db_name="w1-phase2-cancel.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="超长单步被排空超时强杀")
            run_id = run.id

        drain_event = asyncio.Event()
        entered_tool = asyncio.Event()

        async def slow_tool() -> str:
            entered_tool.set()
            await asyncio.sleep(60)
            return "never"

        async def resolve_tools(_db, _run):
            fin = finalize_resolved_toolset(
                sessions=env.sessions,
                run=_run,
                lease_token=_run.lease_token or "",
                tools=[make_test_tool("slow_tool", slow_tool)],
                interrupt_on={},
                settings=AppSettings(),
            )
            assert not isinstance(fin, str)
            return fin

        task = asyncio.create_task(
            execute_text_run(
                env.sessions,
                run_id,
                ScriptedChatModel(
                    responses=[
                        ai_tool_calls([{"id": "tc-slow", "name": "slow_tool", "args": {}}]),
                        ai_text("done"),
                    ]
                ),
                resolve_tools=resolve_tools,
                drain_event=drain_event,
            )
        )
        await asyncio.wait_for(entered_tool.wait(), timeout=5.0)
        drain_event.set()
        task.cancel()
        settled = await asyncio.wait_for(task, timeout=10.0)
        assert settled.state == RunState.FAILED
        assert settled.failure_code == RunRuntimeFailureReason.WORKER_RESTARTED.value
        assert settled.active_thread_id is None
        assert "服务升级或重启" in describe_run_failure(settled.failure_code)

        async with env.sessions() as db:
            persisted = await db.scalar(select(AgentRun).where(AgentRun.id == run_id))
            assert persisted is not None
            assert persisted.state == RunState.FAILED
            assert persisted.failure_code == RunRuntimeFailureReason.WORKER_RESTARTED.value


@pytest.mark.anyio
async def test_worker_heartbeat_ready_probe_and_draining(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="worker-v2.db",
        users=(TestUserSpec(id=1, username="wk-admin", role=UserRole.ADMIN),),
    ) as env:
        sessions = env.sessions
        client = env.client

        # 初始无执行器：/health/ready 返回 503
        r0 = await client.get("/health/ready")
        assert r0.status_code == 503
        assert r0.json()["worker_available"] is False

        # 注册两个执行器：1 正常（并发 8、活跃 2），1 排空（并发 4、活跃 1）
        async with sessions.begin() as db:
            await register_worker(db, "worker-node-1", hostname="node-1", max_concurrency=8)
            await touch_worker(db, "worker-node-1", active_runs=2, draining=False)
            await register_worker(db, "worker-node-2", hostname="node-2", max_concurrency=4)
            await touch_worker(db, "worker-node-2", active_runs=1, draining=True)

        async with sessions() as db:
            assert await count_active_workers(db) == 1

        r1 = await client.get("/health/ready")
        assert r1.status_code == 200
        assert r1.json() == {"status": "ok", "database": True, "worker_available": True}

        # 停止可接新执行器后，仅剩排空执行器 -> /health/ready 恢复 503
        async with sessions.begin() as db:
            await stop_worker(db, "worker-node-1")
        r2 = await client.get("/health/ready")
        assert r2.status_code == 503
        assert r2.json()["worker_available"] is False
