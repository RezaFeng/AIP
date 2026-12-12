# -*- coding: utf-8 -*-
"""验证 Harness 主循环、控制面 Planning 优先、并行工具、原生 DetectLoops、单库快照分叉与中途引导。"""

import asyncio
from decimal import Decimal
import json
from pathlib import Path
import time
from uuid import uuid4

import httpx
from pydantic import BaseModel
from pydantic_ai import ModelRetry
from pydantic_ai.messages import (
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    TextPart,
    UserPromptPart,
)
from pydantic_ai.usage import RequestUsage
from pydantic_ai_harness import Planning
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunRuntimeFailureReason, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.password import hash_password
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession
from app.services.harness.engine import execute_text_run
from app.services.harness.loop import fork_checkpoint_state
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import claim_run, complete_run, create_run, enqueue_run_steering
from app.services.tools.assembly import (
    STATIC_DYNAMIC_TOOL_THRESHOLD,
    RunPlanStore,
    _NativePlanningToolSource,
    finalize_resolved_toolset,
)
from app.services.tools.registry import ToolSourceContext
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    extract_tool_returns,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine, seed_model


class _ProjectIdArgs(BaseModel):
    project_id: str


class _SlowQueryArgs(BaseModel):
    label: str
    delay_ms: int


class _ProbeToolArgs(BaseModel):
    query: str
    should_fail: bool = False


class _AwaitArgs(BaseModel):
    run_ids: list[str] | None = None
    wait: str = "any"


class _KeyArgs(BaseModel):
    key: str


@pytest.mark.slow
@pytest.mark.anyio
async def test_control_plane_planning_runs_before_sibling_approval_interrupt(tmp_path: Path) -> None:
    """混合原生 Planning 控制面 + 需审批动作同轮触发：计划先落库，审批恢复零重放计划且执行动作一次。"""
    assert STATIC_DYNAMIC_TOOL_THRESHOLD == 20
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(artifact=ArtifactStorageSettings(storage_dir=str(art_dir)))
    engine = create_test_sqlite_engine(tmp_path / "control-plane.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-1", owner_id=1, agent_id=1, thread_id="t-1", title="demo"))
            run = await create_run(
                db,
                1,
                input_text="run multi step task",
                agent_id=1,
                model_id=1,
                session_id="s-1",
                thread_id="t-1",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )

        executed_writes: list[str] = []
        plan_source = _NativePlanningToolSource()

        async def resolve_tools(db, active_run: AgentRun):
            model_row = await db.get(ModelCatalog, 1)
            src_ctx = ToolSourceContext(sessions=sessions, model=model_row, settings=settings)
            plan_specs = {s.name: s for s in await plan_source.specs(db, active_run, context=src_ctx)}
            plan_store = RunPlanStore(
                sessions,
                active_run.id,
                active_run.lease_token or "",
                initial_snapshot=active_run.task_list if isinstance(active_run.task_list, dict) else None,
            )

            async def mcp_write_record(project_id: str) -> str:
                executed_writes.append(project_id)
                return f"written:{project_id}"

            write_tool = make_test_tool(
                "mcp_write_record",
                mcp_write_record,
                description="写入外部记录",
                args_model=_ProjectIdArgs,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
            )
            fin = finalize_resolved_toolset(
                sessions=sessions,
                run=active_run,
                lease_token=active_run.lease_token or "",
                tools=[write_tool],
                interrupt_on={"mcp_write_record": True},
                settings=settings,
                tool_specs=plan_specs,
                capabilities=(Planning(store=plan_store),),
            )
            assert not isinstance(fin, str)
            return fin

        model_turn1 = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-plan-1",
                            "name": "write_plan",
                            "args": {
                                "items": [
                                    {"id": "step-1", "content": "写入记录", "status": "in_progress"},
                                    {"id": "step-2", "content": "总结结果", "status": "pending"},
                                ]
                            },
                        },
                        {
                            "id": "call-mcp-1",
                            "name": "mcp_write_record",
                            "args": {"project_id": "proj-9"},
                        },
                    ]
                ),
            ]
        )

        paused = await execute_text_run(sessions, run.id, model_turn1, resolve_tools=resolve_tools, settings=settings)
        assert paused.state == RunState.INTERRUPTED
        assert executed_writes == []
        assert paused.task_list is not None
        assert paused.task_list["items"][0]["status"] == "in_progress"

        async with sessions() as db:
            tl_events = list(
                (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.TASK_LIST_UPDATED,
                        )
                    )
                ).all()
            )
            assert len(tl_events) == 1
            interrupt_row = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id))
            assert interrupt_row is not None
            assert interrupt_row.kind == InterruptKind.TOOL_APPROVAL
            assert interrupt_row.state == InterruptState.PENDING
            snap = await db.get(RunStepSnapshot, paused.checkpoint_id)
            assert snap is not None and snap.pending_interrupt_json is not None

        async with sessions.begin() as db:
            await resolve_interrupt(
                db,
                run.id,
                1,
                InterruptDecision.APPROVE,
                expected_interrupt_id=interrupt_row.id,
                run_settings=settings.run,
            )

        model_resume = ScriptedChatModel(responses=[ai_text("所有步骤已完成。")])
        completed = await execute_text_run(
            sessions,
            run.id,
            model_resume,
            resolve_tools=resolve_tools,
            resume=True,
            settings=settings,
        )
        assert completed.state == RunState.COMPLETED
        assert executed_writes == ["proj-9"]
        resumed_tool_ids = [p.tool_call_id for p in extract_tool_returns(model_resume.seen_messages[0])]
        assert "call-plan-1" in resumed_tool_ids and "call-mcp-1" in resumed_tool_ids

        async with sessions() as db:
            session = await db.get(AgentSession, "s-1")
            assert session is not None and session.committed_checkpoint_id == completed.checkpoint_id
            final_snap = await db.get(RunStepSnapshot, completed.checkpoint_id)
            assert final_snap is not None and final_snap.node_name == "completed"
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_tool_error_allows_self_correction_and_clean_branch_after_failure(tmp_path: Path) -> None:
    """只读工具 ModelRetry 可同轮自纠完成；空输出失败轮后自动闭合快照，后续轮正常恢复。"""
    engine = create_test_sqlite_engine(tmp_path / "self-correct.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-2", owner_id=1, agent_id=1, thread_id="t-2", title="demo"))
            run1 = await create_run(
                db,
                1,
                input_text="fetch project",
                agent_id=1,
                session_id="s-2",
                thread_id="t-2",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )

        async def resolve_tools(_db, _active_run: AgentRun):
            async def fetch_project(project_id: str) -> str:
                if project_id == "bad":
                    raise ModelRetry("参数校验失败: project_id 必须以 p- 开头")
                return f"project:{project_id}"

            return resolved_toolset(
                [make_test_tool("fetch_project", fetch_project, args_model=_ProjectIdArgs)]
            )

        model1 = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "c-1", "name": "fetch_project", "args": {"project_id": "bad"}}]),
                ai_tool_calls([{"id": "c-2", "name": "fetch_project", "args": {"project_id": "p-42"}}]),
                ai_text("成功获取 p-42"),
            ],
        )
        r1 = await execute_text_run(sessions, run1.id, model1, resolve_tools=resolve_tools)
        assert r1.state == RunState.COMPLETED
        err_msg = next(p for p in extract_tool_returns(model1.seen_messages[1]) if p.tool_call_id == "c-1")
        assert "project_id" in str(err_msg.content)

        async with sessions.begin() as db:
            run2 = await create_run(
                db,
                1,
                input_text="broken turn",
                agent_id=1,
                session_id="s-2",
                thread_id="t-2",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_fail = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "c-3", "name": "fetch_project", "args": {"project_id": "p-1"}}]),
                ai_text(""),
            ]
        )
        r2 = await execute_text_run(sessions, run2.id, model_fail, resolve_tools=resolve_tools)
        assert r2.state == RunState.FAILED

        async with sessions.begin() as db:
            run3 = await create_run(
                db,
                1,
                input_text="recover cleanly",
                agent_id=1,
                session_id="s-2",
                thread_id="t-2",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        r3 = await execute_text_run(sessions, run3.id, ScriptedChatModel(responses=[ai_text("恢复正常对话")]), resolve_tools=resolve_tools)
        assert r3.state == RunState.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_parallel_action_tool_calls_overlap_and_preserve_order(tmp_path: Path) -> None:
    settings = AppSettings(run=RunRuntimeSettings(tool_call_run_limit=3))
    engine = create_test_sqlite_engine(tmp_path / "parallel-tools.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-par", owner_id=1, agent_id=1, thread_id="t-par", title="demo"))
            run = await create_run(
                db,
                1,
                input_text="run three queries",
                agent_id=1,
                session_id="s-par",
                thread_id="t-par",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )

        active_now = 0
        max_concurrent = 0
        call_starts: list[float] = []
        call_ends: list[float] = []

        async def resolve_tools(_db, _active_run: AgentRun):
            async def slow_query(label: str, delay_ms: int) -> str:
                nonlocal active_now, max_concurrent
                call_starts.append(time.perf_counter())
                active_now += 1
                max_concurrent = max(max_concurrent, active_now)
                try:
                    await asyncio.sleep(delay_ms / 1000.0)
                    return f"done:{label}"
                finally:
                    active_now -= 1
                    call_ends.append(time.perf_counter())

            return resolved_toolset([make_test_tool("slow_query", slow_query, args_model=_SlowQueryArgs)])

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {"id": "p-1", "name": "slow_query", "args": {"label": "first", "delay_ms": 140}},
                        {"id": "p-2", "name": "slow_query", "args": {"label": "second", "delay_ms": 80}},
                        {"id": "p-3", "name": "slow_query", "args": {"label": "third", "delay_ms": 120}},
                    ]
                ),
                ai_text("全部并发完成"),
            ],
        )
        result = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools, settings=settings)
        batch_elapsed_ms = (max(call_ends) - min(call_starts)) * 1000
        assert result.state == RunState.COMPLETED
        assert max_concurrent >= 2 and batch_elapsed_ms < 280
        tool_parts = extract_tool_returns(model.seen_messages[1])
        assert [p.tool_call_id for p in tool_parts] == ["p-1", "p-2", "p-3"]
        assert [str(p.content) for p in tool_parts] == ["done:first", "done:second", "done:third"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_fork_checkpoint_state_clones_full_parent_tape(tmp_path: Path) -> None:
    """验证单库 RunStepSnapshot 完整克隆父线程消息历史与技能激活状态。"""
    engine = create_test_sqlite_engine(tmp_path / "branch-cp.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        source_ckpt = str(uuid4())
        parent_msgs = [
            ModelRequest(parts=[UserPromptPart(content="parent-question")]),
            ModelResponse(parts=[TextPart(content="parent-reply")]),
        ]
        async with sessions.begin() as db:
            db.add(
                RunStepSnapshot(
                    id=source_ckpt,
                    thread_id="parent-thread",
                    run_id="r1",
                    owner_id=1,
                    node_name="completed",
                    step_index=1,
                    messages_json=ModelMessagesTypeAdapter.dump_json(parent_msgs).decode("utf-8"),
                    state_json={"active_skill_state": {"run_id": "r1", "allowed_tools": ["t1"]}, "completion_guard_retries": 0},
                )
            )
        async with sessions.begin() as db:
            branch_ckpt, forked_msgs = await fork_checkpoint_state(db, "parent-thread", source_ckpt, "child-thread")
        assert branch_ckpt and len(forked_msgs) == 2
        async with sessions() as db:
            cloned = await db.get(RunStepSnapshot, branch_ckpt)
            assert cloned is not None and cloned.thread_id == "child-thread"
            restored = ModelMessagesTypeAdapter.validate_json(cloned.messages_json)
            assert extract_all_text(restored).splitlines() == ["parent-question", "parent-reply"]
            assert cloned.state_json["active_skill_state"] == {"run_id": "r1", "allowed_tools": ["t1"]}
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_native_detect_loops_strike_one_nudges_and_strike_two_fails(tmp_path: Path) -> None:
    """原生 pydantic_ai_harness.DetectLoops：首次重复注入防死循环提醒后换路可恢复；二次无视或震荡终止为 doom_loop_detected；有效增量推进不误杀。"""
    engine = create_test_sqlite_engine(tmp_path / "doom-loop.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            for sid, tid in (("s-rec", "t-rec"), ("s-fail", "t-fail"), ("s-ok", "t-ok"), ("s-osc", "t-osc")):
                db.add(AgentSession(id=sid, owner_id=1, agent_id=1, thread_id=tid, title=sid))
            r_recover = await create_run(
                db, 1, input_text="loop then recover", agent_id=1, session_id="s-rec", thread_id="t-rec",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            r_fail = await create_run(
                db, 1, input_text="ignore warning and fail", agent_id=1, session_id="s-fail", thread_id="t-fail",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            r_await = await create_run(
                db, 1, input_text="incremental progress", agent_id=1, session_id="s-ok", thread_id="t-ok",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            r_osc = await create_run(
                db, 1, input_text="oscillate AB", agent_id=1, session_id="s-osc", thread_id="t-osc",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )

        counter = {"await": 0}

        async def resolve_tools(_db, _active_run: AgentRun):
            async def probe_tool(query: str, should_fail: bool = False) -> str:
                if should_fail:
                    raise ModelRetry(f"failed:{query}")
                return f"ok:{query}"

            async def fake_await(run_ids: list[str] | None = None, wait: str = "any") -> str:
                del run_ids
                counter["await"] += 1
                return json.dumps({"wait": wait, "results": [{"run_id": f"child-{counter['await']}"}], "pending": []})

            async def tool_a(key: str) -> str:
                return f"static-a:{key}"

            async def tool_b(key: str) -> str:
                return f"static-b:{key}"

            return resolved_toolset(
                [
                    make_test_tool("probe_tool", probe_tool, args_model=_ProbeToolArgs),
                    make_test_tool("await_subagents", fake_await, args_model=_AwaitArgs),
                    make_test_tool("tool_a", tool_a, args_model=_KeyArgs),
                    make_test_tool("tool_b", tool_b, args_model=_KeyArgs),
                ]
            )

        # 1) 连续 3 次相同返回 -> Strike 1 注入 [系统防死循环提醒] -> 第 4 次换参数恢复完成
        recover_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "d1", "name": "probe_tool", "args": {"query": "same"}}]),
                ai_tool_calls([{"id": "d2", "name": "probe_tool", "args": {"query": "same"}}]),
                ai_tool_calls([{"id": "d3", "name": "probe_tool", "args": {"query": "same"}}]),
                ai_tool_calls([{"id": "d4", "name": "probe_tool", "args": {"query": "new"}}]),
                ai_text("换路成功"),
            ],
        )
        done = await execute_text_run(sessions, r_recover.id, recover_model, resolve_tools=resolve_tools)
        assert done.state == RunState.COMPLETED
        assert any("[系统防死循环提醒]" in extract_all_text(step) for step in recover_model.seen_messages)

        # 2) 无视警告继续重复调用 -> Strike 2 抛出 LoopDetectedError 终止为 doom_loop_detected
        fail_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": f"f{i}", "name": "probe_tool", "args": {"query": "same"}}])
                for i in range(1, 7)
            ],
        )
        failed = await execute_text_run(sessions, r_fail.id, fail_model, resolve_tools=resolve_tools)
        assert failed.state == RunState.FAILED
        assert failed.failure_code == RunRuntimeFailureReason.DOOM_LOOP

        # 3) 增量不同返回（3 次 await_subagents）不会触发误杀
        await_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "w1", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                ai_tool_calls([{"id": "w2", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                ai_tool_calls([{"id": "w3", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                ai_text("全部增量回收。"),
            ],
        )
        ok = await execute_text_run(sessions, r_await.id, await_model, resolve_tools=resolve_tools)
        assert ok.state == RunState.COMPLETED
        assert not any("[系统防死循环提醒]" in extract_all_text(step) for step in await_model.seen_messages)

        # 4) ABABAB 二步交替震荡触发 DetectLoops 并终止为 doom_loop_detected
        osc_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": f"o{i}", "name": "tool_a" if i % 2 else "tool_b", "args": {"key": "k"}}])
                for i in range(1, 10)
            ],
        )
        osc_failed = await execute_text_run(sessions, r_osc.id, osc_model, resolve_tools=resolve_tools)
        assert osc_failed.state == RunState.FAILED
        assert osc_failed.failure_code == RunRuntimeFailureReason.DOOM_LOOP
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_mid_flight_run_steering_api_and_durable_ack(tmp_path: Path) -> None:
    """验证中途 POST /runs/{id}/steer 校验、模型失败不丢引导与并发到达引导精确按 ID 确认。"""
    engine = create_test_sqlite_engine(tmp_path / "steer.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="steer-user", password=hash_password("StrongPassword123"), role=UserRole.ADMIN, status=1, is_deleted=0))
            db.add(
                ProviderConnection(
                    id=1, name="p", name_key="p", kind="openai_chat", base_url="http://localhost:8000/v1", creator_id=1, status=1, is_deleted=0
                )
            )
            db.add(
                ModelCatalog(
                    id=1,
                    provider_id=1,
                    external_id="m",
                    display_name="M",
                    verified_capabilities=["text", "tools"],
                    probe_status="verified",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-steer", owner_id=1, agent_id=1, thread_id="t-steer", title="steer"))
            queued = await create_run(
                db, 1, input_text="step 1", agent_id=1, model_id=1, session_id="s-steer", thread_id="t-steer",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            done_run = await create_run(
                db, 1, input_text="finished", agent_id=1, model_id=1,
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            claimed_done = await claim_run(db, done_run.id)
            await complete_run(db, claimed_done.id, claimed_done.lease_token or "", final_text="done", checkpoint_id="cp-done")
            fail_run_row = await create_run(
                db, 1, input_text="fail with steering", agent_id=1, model_id=1,
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            _, steer_kept = await enqueue_run_steering(db, fail_run_row.id, 1, "首次引导：模型失败不得丢失")

        # 1) API 路由校验与入队
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            token = (await client.post("/api/v2/auth/tokens", json={"identifier": "steer-user", "password": "StrongPassword123"})).json()["access_token"]
            headers = {"Authorization": f"Bearer {token}"}
            assert (await client.post(f"/api/v2/runs/{queued.id}/steer", json={"content": "   "}, headers=headers)).status_code == 400
            assert (await client.post(f"/api/v2/runs/{done_run.id}/steer", json={"content": "补充"}, headers=headers)).status_code == 409
            resp = await client.post(f"/api/v2/runs/{queued.id}/steer", json={"content": "请优先核查安全条款"}, headers=headers)
            assert resp.status_code == 200 and resp.json()["pending_count"] == 1

        # 2) 模型超时失败时引导不提前 ack
        res_fail = await execute_text_run(sessions, fail_run_row.id, ScriptedChatModel(responses=[TimeoutError("timeout")]))
        assert res_fail.state in {RunState.FAILED, RunState.TIMED_OUT}
        async with sessions() as db:
            refreshed_fail = await db.get(AgentRun, fail_run_row.id)
            assert refreshed_fail is not None
            assert [item["id"] for item in (refreshed_fail.pending_steering_messages or [])] == [steer_kept["id"]]

        # 3) 模型步内并发到达的新引导不被误清，下一步注入
        steer2_holder: dict[str, str] = {}
        mid_observed: list[list[str]] = []

        async def resolve_tools(_db, active_run: AgentRun):
            async def step_tool() -> str:
                async with sessions() as db:
                    row = await db.get(AgentRun, active_run.id)
                    assert row is not None
                    mid_observed.append([item["id"] for item in (row.pending_steering_messages or [])])
                return "step-done"

            return resolved_toolset([make_test_tool("step_tool", step_tool)])

        step_counter = {"n": 0}

        async def _handler(_messages, _settings, _params):
            step_counter["n"] += 1
            if step_counter["n"] == 1:
                async with sessions.begin() as db:
                    _, s2 = await enqueue_run_steering(db, queued.id, 1, "第二条实时纠正：补充输出预算建议")
                    steer2_holder["id"] = s2["id"]
                return ai_tool_calls(
                    [{"id": "st-1", "name": "step_tool", "args": {}}],
                    usage=RequestUsage(input_tokens=50, output_tokens=10),
                )
            return ai_text("已按两轮中途引导完成输出。", usage=RequestUsage(input_tokens=70, output_tokens=20))

        model = ScriptedChatModel(handler=_handler)
        completed = await execute_text_run(sessions, queued.id, model, resolve_tools=resolve_tools)
        assert completed.state == RunState.COMPLETED
        assert completed.model_call_count == 2 and completed.tool_call_count == 1 and completed.reported_total_tokens == 150
        assert mid_observed == [[steer2_holder["id"]]]
        assert any(
            isinstance(m, ModelRequest) and "请优先核查安全条款" in extract_all_text([m]) and (m.metadata or {}).get("is_steering")
            for m in model.seen_messages[0]
        )
        assert any(
            isinstance(m, ModelRequest) and "补充输出预算建议" in extract_all_text([m]) and (m.metadata or {}).get("is_steering")
            for m in model.seen_messages[1]
        )
        async with sessions() as db:
            refreshed = await db.get(AgentRun, queued.id)
            assert refreshed is not None and refreshed.pending_steering_messages == []
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()
