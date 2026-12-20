# -*- coding: utf-8 -*-
"""验证语义停滞安全挂起、分项 Token 统计、中断列与摘要模型 QoS 以及出站副本/收件箱/来源提炼钩子。"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import BaseModel
from pydantic_ai.messages import ModelRequest, UserPromptPart
from pydantic_ai.usage import RequestUsage
from pydantic_ai_harness import AskUser
from pydantic_ai_harness.ask_user import TOOL_NAME as ASK_USER_TOOL_NAME
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import QoSLane
from app.core.context_budget import ContextFragment, ContextLayer
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.model import ModelCapability, ModelKind, ProviderAuthType, ProviderKind
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunExecutionPhase, RunState
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.services.runtime.steps import (
    HarnessState,
    RuntimeRunConfig,
    load_latest_thread_snapshot,
    load_snapshot_messages,
    save_step_snapshot,
)
from app.services.runtime.execution import _resolve_default_summary_model, execute_text_run
from app.services.runtime.contracts import (
    register_run_inbox_delivery_provider,
    register_run_source_extraction_listener,
    register_wire_request_enricher,
    unregister_run_inbox_delivery_provider,
    unregister_run_source_extraction_listener,
    unregister_wire_request_enricher,
)
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    create_interrupt_request,
    create_run,
    enqueue_run_steering,
    attempt_from_run,
)
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine


class _StepArgs(BaseModel):
    step: int


class _WriteFileArgs(BaseModel):
    path: str
    content: str


class _FailArgs(BaseModel):
    attempt: int


async def _make_sessions(tmp_path: Path, name: str):
    engine = create_test_sqlite_engine(tmp_path / name)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="liveness-tester", password="unused", role=UserRole.ADMIN))
    return engine, sessions


@pytest.mark.anyio
async def test_semantic_stagnation_strike1_nudges_strike2_pauses_stagnation_alert_and_resumes(tmp_path: Path) -> None:
    """语义停滞：首次注入结构化自省换路提示，二次受控挂起为 STAGNATION_ALERT，用户确认指导后无损恢复完成。"""
    engine, sessions = await _make_sessions(tmp_path, "stagnation.db")
    try:

        async def flaky_checker(attempt: int) -> dict[str, Any]:
            if attempt < 100:
                return {"ok": False, "error": "ConnectionRefusedError: target port 5432 closed"}
            return {"ok": True, "result": "switched-to-backup-endpoint"}

        async def write_file(path: str, content: str) -> str:
            return f"wrote {path} ({len(content)} bytes)"

        async def resolve_tools(_db, _run):
            return resolved_toolset(
                [
                    make_test_tool("flaky_checker", flaky_checker, args_model=_FailArgs),
                    make_test_tool("write_file", write_file, args_model=_WriteFileArgs),
                ]
            )

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="排查数据库连接问题")

        stagnant_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "e1", "name": "flaky_checker", "args": {"attempt": 1}}]),
                ai_tool_calls([{"id": "e2", "name": "flaky_checker", "args": {"attempt": 2}}]),
                ai_tool_calls([{"id": "e3", "name": "flaky_checker", "args": {"attempt": 3}}]),
                ai_tool_calls([{"id": "e4", "name": "flaky_checker", "args": {"attempt": 4}}]),
                ai_tool_calls([{"id": "e5", "name": "flaky_checker", "args": {"attempt": 5}}]),
                ai_text("不该走到这里"),
            ]
        )
        paused = await execute_text_run(sessions, run.id, stagnant_model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        assert paused.active_interrupt_kind == InterruptKind.STAGNATION_ALERT.value
        assert paused.execution_phase == RunExecutionPhase.WAITING_HUMAN.value
        assert any("[系统停滞自省与换路提示]" in extract_all_text(step) for step in stagnant_model.seen_messages)

        async with sessions() as db:
            intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id))
            assert intr is not None
            assert intr.kind == InterruptKind.STAGNATION_ALERT
            assert intr.payload["code"] == "repeated_error_collision"
            assert "碰撞" in intr.payload["reason"]
            assert isinstance(intr.payload["suggested_prompts"], list) and len(intr.payload["suggested_prompts"]) >= 2
            assert not (set(intr.payload["suggested_prompts"]) & {"continue", "redirect", "stop"})
            assert intr.payload["diagnostics"]["strikes"] == 2

        async with sessions.begin() as db:
            resolved = await resolve_interrupt(
                db,
                run.id,
                1,
                InterruptDecision.ANSWER.value,
                answer={"guidance": "请改用 attempt=100 的备用端口"},
            )
            assert resolved.state == InterruptState.RESOLVED
            assert resolved.resolution is not None
            assert resolved.resolution["guidance"] == "请改用 attempt=100 的备用端口"

        resume_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "e-ok", "name": "flaky_checker", "args": {"attempt": 100}}]),
                ai_text("已根据指导切换备用端口并恢复成功。"),
            ]
        )
        done = await execute_text_run(sessions, run.id, resume_model, resolve_tools=resolve_tools, resume=True)
        assert done.state == RunState.COMPLETED, done.failure_code
        assert "请改用 attempt=100 的备用端口" in extract_all_text(resume_model.seen_messages[0])

        async with sessions.begin() as db:
            osc_run = await create_run(db, 1, input_text="修复 app.py 语法")

        osc_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "w1", "name": "write_file", "args": {"path": "app.py", "content": "v1"}}]),
                ai_tool_calls([{"id": "w2", "name": "write_file", "args": {"path": "app.py", "content": "v2"}}]),
                ai_tool_calls([{"id": "w3", "name": "write_file", "args": {"path": "app.py", "content": "v1"}}]),
                ai_tool_calls([{"id": "w4", "name": "write_file", "args": {"path": "app.py", "content": "v2"}}]),
                ai_tool_calls([{"id": "w5", "name": "write_file", "args": {"path": "app.py", "content": "v1"}}]),
                ai_text("unreachable"),
            ]
        )
        osc_paused = await execute_text_run(sessions, osc_run.id, osc_model, resolve_tools=resolve_tools)
        assert osc_paused.state == RunState.INTERRUPTED, osc_paused.failure_code
        assert osc_paused.active_interrupt_kind == InterruptKind.STAGNATION_ALERT.value
        assert any("[系统停滞自省与换路提示]" in extract_all_text(step) for step in osc_model.seen_messages)
        async with sessions() as db:
            osc_intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == osc_run.id))
            assert osc_intr is not None
            assert osc_intr.payload["code"] == "oscillating_edits"
            assert "振荡" in osc_intr.payload["reason"]

        async with sessions.begin() as db:
            cfg_run = await create_run(db, 1, input_text="验证配置化停滞阈值")
        cfg_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "c1", "name": "flaky_checker", "args": {"attempt": 1}}]),
                ai_tool_calls([{"id": "c2", "name": "flaky_checker", "args": {"attempt": 2}}]),
                ai_tool_calls([{"id": "c3", "name": "flaky_checker", "args": {"attempt": 3}}]),
                ai_tool_calls([{"id": "c4", "name": "flaky_checker", "args": {"attempt": 4}}]),
                ai_text("unreachable"),
            ]
        )
        custom_settings = AppSettings(run=RunRuntimeSettings(stagnation_error_collision_threshold=2))
        cfg_paused = await execute_text_run(
            sessions,
            cfg_run.id,
            cfg_model,
            resolve_tools=resolve_tools,
            settings=custom_settings,
        )
        assert cfg_paused.state == RunState.INTERRUPTED
        assert cfg_paused.active_interrupt_kind == InterruptKind.STAGNATION_ALERT.value
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_detailed_token_usage_interrupt_columns_and_summary_qos_lane(tmp_path: Path) -> None:
    """分项 Token（input/cached_input/output/reasoning）同事务落库、中断 resume_at/correlation_key 自动落列与摘要模型 P2_BACKGROUND 接线。"""
    engine, sessions = await _make_sessions(tmp_path, "tokens-qos.db")
    try:

        async def echo_step(step: int) -> str:
            return f"echo-{step}"

        async def resolve_tools(_db, _run):
            return resolved_toolset([make_test_tool("echo_step", echo_step, args_model=_StepArgs)])

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="统计分项 Token")

        usage_1 = RequestUsage(input_tokens=120, output_tokens=45, cache_read_tokens=60, details={"reasoning_tokens": 18})
        usage_2 = RequestUsage(input_tokens=200, output_tokens=80, cache_read_tokens=100, details={"reasoning_tokens": 22})
        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "u1", "name": "echo_step", "args": {"step": 1}}], usage=usage_1),
                ai_text("统计完成。", usage=usage_2),
            ]
        )
        finished = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools)
        assert finished.state == RunState.COMPLETED
        assert finished.reported_input_tokens == 320
        assert finished.reported_cached_input_tokens == 160
        assert finished.reported_output_tokens == 125
        assert finished.reported_reasoning_tokens == 40
        assert finished.reported_total_tokens == 445

        async with sessions.begin() as db:
            sleep_run = await create_run(db, 1, input_text="等待定时或外部事件")
            claimed = await claim_run(db, sleep_run.id, lease_seconds=60)
            snap = await save_step_snapshot(
                db,
                thread_id=claimed.thread_id,
                run_id=claimed.id,
                owner_id=1,
                node_name="action",
                step_index=1,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="sleep")])]),
            )
            intr = await create_interrupt_request(
                db,
                claimed.id,
                attempt_from_run(claimed),
                snap.id,
                kind=InterruptKind.TIMER,
                payload={"resume_at": "2026-12-20T10:30:00+08:00", "correlation_key": "evt:order-42", "reason": "wait"},
            )
            assert intr.resume_at is not None
            assert intr.resume_at.year == 2026 and intr.resume_at.month == 12 and intr.resume_at.hour == 10 and intr.resume_at.minute == 30
            assert intr.correlation_key == "evt:order-42"

        async with sessions.begin() as db:
            provider = ProviderConnection(
                id=99,
                tenant_id=1,
                name="summary-provider",
                name_key="summary-provider",
                kind=ProviderKind.OPENAI_CHAT,
                base_url="https://summary.example.invalid/v1",
                auth_type=ProviderAuthType.NONE,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            summary_cat = ModelCatalog(
                id=99,
                tenant_id=1,
                provider_id=99,
                external_id="summary-mini",
                display_name="Summary Mini",
                model_kind=ModelKind.CHAT,
                capability_overrides={ModelCapability.TEXT.value: True},
                published_version=1,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            summary_agent = AgentConfig(
                id=99,
                owner_id=1,
                name="summary-agent",
                default_model_id=99,
                summary_model_id=99,
            )
            db.add_all([provider, summary_cat, summary_agent])
        finished.agent_id = 99
        async with sessions() as db:
            summary_model = await _resolve_default_summary_model(db, finished, redis_enabled=False)
            assert summary_model is not None
            assert getattr(summary_model, "qos_lane", None) == QoSLane.P2_BACKGROUND
            req_ctx = getattr(summary_model, "_request_context", None)
            assert req_ctx is not None
            assert req_ctx.qos_lane == QoSLane.P2_BACKGROUND
            assert req_ctx.tenant_id == finished.tenant_id

        cfg = RuntimeRunConfig.from_run(finished, (), context_window=32_768)
        assert cfg.recursion_limit is None
        alloc = cfg.context_budget()
        assert alloc.memory_tokens > 0 and alloc.blackboard_tokens > 0 and alloc.timeline_tokens > 0
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_wire_enricher_does_not_pollute_snapshot_and_inbox_plus_source_extraction_hooks(tmp_path: Path) -> None:
    """WireRequestEnricher 仅改出站副本绝不入快照；收件箱直投进入上下文与快照；首轮输入/steer/AskUser 均触发来源提炼监听。"""
    engine, sessions = await _make_sessions(tmp_path, "hooks-wire.db")
    hook_name = f"test_hooks_{uuid4().hex[:8]}"
    extracted_sources: list[dict[str, Any]] = []
    inbox_delivered_once = False
    observed_phases: list[str] = []

    class _TestWireEnricher:
        async def provide_fragments(
            self,
            _run: AgentRun,
            messages: Any,
            *,
            context_window: int | None,
        ) -> list[ContextFragment]:
            del messages, context_window
            return [
                ContextFragment(
                    fragment_id="ephemeral-mem-1",
                    layer=ContextLayer.L5,
                    source_type="memory",
                    content="[EPHEMERAL_MEMORY_WIRE_ONLY] 用户偏好中文简洁输出",
                    visibility_scope=f"tenant:{int(_run.tenant_id)}",
                    source_version="r1",
                    source_id="ephemeral-1",
                )
            ]

    _wire_enricher: Any = _TestWireEnricher()

    async def _inbox_provider(
        _db,
        _run: AgentRun,
        *,
        max_tokens: int | None = None,
        artifact_settings: Any | None = None,
    ) -> list[dict[str, Any]]:
        del max_tokens, artifact_settings
        nonlocal inbox_delivered_once
        if not inbox_delivered_once:
            inbox_delivered_once = True
            return [{"id": "ev-live-1", "source_kind": "subagent_terminal", "summary": "后台子代理已完成数据拉取"}]
        return []

    async def _source_listener(_db, _run: AgentRun | None, sources) -> None:
        extracted_sources.extend(dict(item) for item in sources)

    register_wire_request_enricher(hook_name, _wire_enricher)
    register_run_inbox_delivery_provider(hook_name, _inbox_provider)
    register_run_source_extraction_listener(hook_name, _source_listener)
    try:

        async def inspect_phase(step: int) -> str:
            async with sessions() as db:
                current = await db.get(AgentRun, run.id)
                if current is not None:
                    observed_phases.append(current.execution_phase)
            if step == 1:
                async with sessions.begin() as db:
                    await enqueue_run_steering(db, run.id, 1, "请重点关注吞吐量指标")
            return f"phase-checked-{step}"

        async def resolve_tools(_db, _run):
            base = resolved_toolset([make_test_tool("inspect_phase", inspect_phase, args_model=_StepArgs)])
            return replace(base, capabilities=(AskUser(answerer=None),))

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="分析系统吞吐量")

        model_phase1 = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "p1", "name": "inspect_phase", "args": {"step": 1}}]),
                ai_tool_calls(
                    [
                        {
                            "id": "ask-1",
                            "name": ASK_USER_TOOL_NAME,
                            "args": {
                                "questions": [
                                    {
                                        "header": "环境",
                                        "question": "确认目标环境？",
                                        "options": [
                                            {"label": "staging", "description": "预发"},
                                            {"label": "prod", "description": "生产"},
                                        ],
                                    }
                                ]
                            },
                        }
                    ]
                ),
            ]
        )
        paused = await execute_text_run(sessions, run.id, model_phase1, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code
        assert RunExecutionPhase.TOOL_EXECUTING.value in observed_phases

        step0_wire = extract_all_text(model_phase1.seen_messages[0])
        step1_wire = extract_all_text(model_phase1.seen_messages[1])
        assert "[EPHEMERAL_MEMORY_WIRE_ONLY]" in step0_wire
        assert "后台子代理已完成数据拉取" in step0_wire
        assert "请重点关注吞吐量指标" in step1_wire

        async with sessions() as db:
            snap = await load_latest_thread_snapshot(db, run.thread_id)
            assert snap is not None
            saved_text = extract_all_text(await load_snapshot_messages(db, snap))
            assert "[EPHEMERAL_MEMORY_WIRE_ONLY]" not in saved_text
            assert "后台子代理已完成数据拉取" in saved_text
            assert "请重点关注吞吐量指标" in saved_text

        async with sessions.begin() as db:
            await resolve_interrupt(
                db,
                run.id,
                1,
                InterruptDecision.ANSWER.value,
                answer={"selected": ["prod"], "custom_text": "只读排查"},
            )
        model_phase2 = ScriptedChatModel(responses=[ai_text("已完成 prod 环境吞吐量分析。")])
        finished = await execute_text_run(sessions, run.id, model_phase2, resolve_tools=resolve_tools, resume=True)
        assert finished.state == RunState.COMPLETED, finished.failure_code

        kinds = [item["source_kind"] for item in extracted_sources]
        assert "user_prompt" in kinds
        assert "user_steering" in kinds
        assert "ask_user_answer" in kinds
        async with sessions() as db:
            user_msg_id = await db.scalar(
                select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER)
            )
            assert user_msg_id is not None
        prompt_sources = [item for item in extracted_sources if item["source_kind"] == "user_prompt"]
        assert prompt_sources and prompt_sources[0]["source_id"] == str(user_msg_id)
        assert prompt_sources[0]["source_id"] != run.id
        assert any("分析系统吞吐量" in item["content"] for item in prompt_sources)
        assert any("请重点关注吞吐量指标" in item["content"] for item in extracted_sources if item["source_kind"] == "user_steering")
        assert any("prod" in item["content"] for item in extracted_sources if item["source_kind"] == "ask_user_answer")
    finally:
        unregister_wire_request_enricher(hook_name)
        unregister_run_inbox_delivery_provider(hook_name)
        unregister_run_source_extraction_listener(hook_name)
        await engine.dispose()
