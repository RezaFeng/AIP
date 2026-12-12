# -*- coding: utf-8 -*-
"""Wave 1 可观测性核心单元测试：spec、DbRunTraceObserver、OTLP Noop、trace_id 继承与步骤级分叉。"""

import asyncio
import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import (
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import RunState
from app.core.enums.tool import ToolInvocationState
from app.core.settings import ObservabilitySettings
import app.models  # noqa: F401
from app.models.auth import AuditEvent
from app.models.base import Base
from app.models.observability import AgentRunSpan
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import RunStepSnapshot
from app.models.session import AgentSession
from app.models.tool import ToolInvocation
from app.services.harness.loop import fork_checkpoint_state
from app.services.observability.otel import OtelRunTraceObserver
from app.services.observability.recorder import (
    OBSERVABILITY_DB_OBSERVER_NAME,
    OBSERVABILITY_OTEL_OBSERVER_NAME,
    DbRunTraceObserver,
    prune_observability_spans,
    register_observability_plugins,
)
from app.services.observability.spec import (
    REDACTED_PLACEHOLDER,
    anonymize_global_tool_name,
    build_otel_span_attributes,
    format_sanitized_jsonl_line,
    percentile_ms,
    redact_observability_value,
    safe_rate,
)
from app.services.runs.hooks import (
    TraceSpanBatchCheckpoint,
    TraceSpanEnd,
    TraceSpanStart,
    emit_span_end,
    emit_span_start,
    flush_trace_observers,
    new_span_id,
    new_trace_id,
    now_ms,
    register_run_trace_observer,
    run_root_span_id,
    run_span_record_id,
    unregister_run_trace_observer,
)
from app.services.runs.lifecycle import create_run
from app.services.sessions.service import fork_run_step_to_session
from tests.support.v2 import create_test_sqlite_engine


async def _make_session_factory(tmp_path: Path) -> tuple[async_sessionmaker, object]:
    db_file = tmp_path / "obs_test.sqlite"
    engine = create_test_sqlite_engine(db_file)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return async_sessionmaker(engine, expire_on_commit=False), engine


def test_spec_redaction_and_metrics() -> None:
    long_text = "A" * 3000
    payload = {
        "authorization": "Bearer super-secret-jwt-token",
        "api_key": "sk-1234567890abcdef1234",
        "apiKey": "camel-secret-value",
        "private-key": "kebab-secret-value",
        "input_tokens": 120,
        "total_tokens": 250,
        "tokens_before": 98000,
        "tokens_after": 24000,
        "trigger_tokens": 90000,
        "note": "use Bearer abcdefgh12345678 and sk-abcdefghijklmnop",
        "json_blob": json.dumps({"nestedSecret": "top-secret-val", "ok": 1}),
        "nested": {"password": "p@ss", "ok": "hello"},
        "long_body": long_text,
    }
    redacted = redact_observability_value(payload)
    assert redacted["authorization"] == REDACTED_PLACEHOLDER
    assert redacted["api_key"] == REDACTED_PLACEHOLDER
    assert redacted["apiKey"] == REDACTED_PLACEHOLDER
    assert redacted["private-key"] == REDACTED_PLACEHOLDER
    assert redacted["input_tokens"] == 120
    assert redacted["total_tokens"] == 250
    assert redacted["tokens_before"] == 98000
    assert redacted["tokens_after"] == 24000
    assert redacted["trigger_tokens"] == 90000
    assert "abcdefgh12345678" not in redacted["note"]
    assert "sk-abcdefghijklmnop" not in redacted["note"]
    assert "top-secret-val" not in redacted["json_blob"]
    assert redacted["nested"]["password"] == REDACTED_PLACEHOLDER
    assert redacted["nested"]["ok"] == "hello"

    # JSONL 导出必须无截断保留完整正文，同时彻底脱敏凭据
    line = format_sanitized_jsonl_line(payload)
    parsed = json.loads(line)
    assert parsed["api_key"] == REDACTED_PLACEHOLDER
    assert parsed["total_tokens"] == 250
    assert parsed["tokens_before"] == 98000
    assert parsed["long_body"] == long_text

    assert percentile_ms([], 95) is None
    assert percentile_ms([100], 95) == 100.0
    assert percentile_ms([10, 20, 30, 40, 50], 50) == 30.0
    assert percentile_ms([10, 20, 30, 40, 50], 95) == 48.0
    assert safe_rate(3, 0) == 0.0
    assert safe_rate(1, 4) == 0.25


def test_spec_otel_attributes_and_global_tool_anonymization() -> None:
    span_data = {
        "trace_id": "0af7651916cd43dd8448eb211c80319c",
        "span_kind": SpanKind.MODEL.value,
        "name": "model.step.1",
        "run_id": "run-1",
        "session_id": "sess-1",
        "owner_id": 7,
        "model_name": "gpt-4o",
        "input_tokens": 100,
        "output_tokens": 50,
        "cached_input_tokens": 20,
        "reasoning_tokens": 10,
        "total_tokens": 150,
        "ttft_ms": 180,
        "attributes": {
            "action_summary": "sensitive preview skipped in OTel",
            "api_key": "sk-secret1234567890",
            "finish_reason": "stop",
        },
    }
    attrs = build_otel_span_attributes(span_data)
    assert attrs["gen_ai.system"] == "y-point"
    assert attrs["ypoint.trace_id"] == "0af7651916cd43dd8448eb211c80319c"
    assert attrs["gen_ai.operation.name"] == "chat"
    assert attrs["openinference.span.kind"] == "LLM"
    assert attrs["gen_ai.usage.input_tokens"] == 100
    assert attrs["gen_ai.usage.cache_read.input_tokens"] == 20
    assert attrs["gen_ai.usage.reasoning_tokens"] == 10
    assert attrs["ypoint.attr.finish_reason"] == "stop"
    assert "ypoint.attr.action_summary" not in attrs
    assert "ypoint.attr.api_key" not in attrs

    guard_attrs = build_otel_span_attributes({"span_kind": SpanKind.GUARD.value, "name": "guard.doom_loop"})
    assert "gen_ai.system" not in guard_attrs

    assert anonymize_global_tool_name("execute_python", "tool") == "execute_python"
    assert anonymize_global_tool_name("mcp__corp_crm__query", "mcp") == "mcp_tool"
    assert anonymize_global_tool_name("skill__finance_audit", "skill") == "skill_tool"
    assert anonymize_global_tool_name("my_private_script", "tool") == "custom_script"


def test_db_observer_persistence_fail_open_and_prune(tmp_path: Path) -> None:
    async def scenario() -> None:
        sessions, engine = await _make_session_factory(tmp_path)
        try:
            observer = DbRunTraceObserver(sessions)
            rec_id = str(uuid4())
            trace_id = new_trace_id()
            span_id = new_span_id()
            started = now_ms() - 500
            await observer.on_span_start(
                TraceSpanStart(
                    id=rec_id,
                    trace_id=trace_id,
                    span_id=span_id,
                    run_id="run-obs-1",
                    owner_id=1,
                    span_kind=SpanKind.MODEL.value,
                    name="model.step.1",
                    step_index=1,
                    started_at_ms=started,
                    attributes={"authorization": "Bearer topsecret12345", "context_tokens": 512},
                )
            )
            await observer.on_span_end(
                TraceSpanEnd(
                    id=rec_id,
                    run_id="run-obs-1",
                    status=SpanStatus.ERROR.value,
                    ended_at_ms=started + 250,
                    duration_ms=250,
                    failure_code="model_error",
                    ttft_ms=80,
                    input_tokens=100,
                    output_tokens=20,
                    total_tokens=120,
                    attributes={"finish_reason": "error"},
                )
            )
            # Batch checkpoint backfill must NOT overwrite status=error
            await observer.on_spans_checkpointed(
                TraceSpanBatchCheckpoint(
                    run_id="run-obs-1",
                    span_record_ids=(rec_id,),
                    checkpoint_id="cp-step-1",
                    forkable_ids=frozenset({rec_id}),
                )
            )

            # Resumable RUN span upsert preserves original started_at_ms
            root_rec_id = run_span_record_id("run-obs-1")
            root_sid = run_root_span_id("run-obs-1")
            await observer.on_span_start(
                TraceSpanStart(
                    id=root_rec_id,
                    trace_id=trace_id,
                    span_id=root_sid,
                    run_id="run-obs-1",
                    owner_id=1,
                    span_kind=SpanKind.RUN.value,
                    name="agent.run",
                    started_at_ms=started - 100,
                )
            )
            await observer.on_span_start(
                TraceSpanStart(
                    id=root_rec_id,
                    trace_id=trace_id,
                    span_id=root_sid,
                    run_id="run-obs-1",
                    owner_id=1,
                    span_kind=SpanKind.RUN.value,
                    name="agent.run",
                    started_at_ms=started + 1000,
                    attributes={"resume": True},
                )
            )
            async with sessions() as db:
                root_row = await db.get(AgentRunSpan, root_rec_id)
                assert root_row is not None
                assert root_row.started_at_ms == started - 100
                assert (root_row.attributes or {}).get("resume") is True

            async with sessions() as db:
                row = await db.get(AgentRunSpan, rec_id)
                assert row is not None
                assert row.status == SpanStatus.ERROR.value
                assert row.duration_ms == 250
                assert row.ttft_ms == 80
                assert row.total_tokens == 120
                assert row.checkpoint_id == "cp-step-1"
                assert row.forkable is True
                assert row.attributes["authorization"] == REDACTED_PLACEHOLDER
                assert row.attributes["context_tokens"] == 512
                assert row.attributes["finish_reason"] == "error"

            # Add an expired span (120 days old) and verify pruning
            old_id = str(uuid4())
            await observer.on_span_start(
                TraceSpanStart(
                    id=old_id,
                    trace_id=trace_id,
                    span_id=new_span_id(),
                    run_id="run-old",
                    owner_id=1,
                    span_kind=SpanKind.RUN.value,
                    name="agent.run",
                    started_at_ms=now_ms() - 120 * 86400 * 1000,
                )
            )
            pruned = await prune_observability_spans(sessions, retention_days=90)
            assert pruned == 1
            async with sessions() as db:
                assert await db.get(AgentRunSpan, old_id) is None
                assert await db.get(AgentRunSpan, rec_id) is not None

            # Verify fail-open hook dispatch even when an observer raises
            class _BrokenObserver:
                async def on_span_start(self, span: TraceSpanStart) -> None:
                    raise RuntimeError("boom start")

                async def on_span_end(self, span: TraceSpanEnd) -> None:
                    raise RuntimeError("boom end")

                async def on_instant_span(self, span: TraceSpanStart, *, status: str, failure_code: str | None = None) -> None:
                    raise RuntimeError("boom instant")

                async def on_spans_checkpointed(self, batch: TraceSpanBatchCheckpoint) -> None:
                    raise RuntimeError("boom checkpointed")

                async def flush(self) -> None:
                    raise RuntimeError("boom flush")

            register_run_trace_observer("broken_test_observer", _BrokenObserver())
            try:
                await emit_span_start(
                    TraceSpanStart(
                        id=str(uuid4()),
                        trace_id=trace_id,
                        span_id=new_span_id(),
                        run_id="run-fail-open",
                        owner_id=1,
                        span_kind=SpanKind.TOOL.value,
                        name="demo",
                        started_at_ms=now_ms(),
                    )
                )
                await emit_span_end(
                    TraceSpanEnd(
                        id=str(uuid4()),
                        run_id="run-fail-open",
                        status=SpanStatus.OK.value,
                        ended_at_ms=now_ms(),
                    )
                )
                await flush_trace_observers()
            finally:
                unregister_run_trace_observer("broken_test_observer")
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_otel_observer_noop_and_plugin_registration(tmp_path: Path) -> None:
    async def scenario() -> None:
        sessions, engine = await _make_session_factory(tmp_path)
        try:
            obs = OtelRunTraceObserver(ObservabilitySettings(enabled=True, otlp_endpoint=""))
            await obs.on_span_start(
                TraceSpanStart(
                    id=str(uuid4()),
                    trace_id=new_trace_id(),
                    span_id=new_span_id(),
                    run_id="r1",
                    owner_id=1,
                    span_kind=SpanKind.RUN.value,
                    name="agent.run",
                    started_at_ms=now_ms(),
                )
            )
            await obs.on_span_end(
                TraceSpanEnd(id=str(uuid4()), run_id="r1", status=SpanStatus.OK.value, ended_at_ms=now_ms())
            )
            await obs.flush()

            # Verify explicit W3C SpanContext + cross-process TraceSpanEnd reconstruction
            exported: list[dict] = []

            class _FakeProcessor:
                def on_end(self, span) -> None:
                    exported.append(span)

                def force_flush(self) -> bool:
                    return True

                def shutdown(self) -> None:
                    return None

            class _FakeTraceFlags(int):
                SAMPLED = 1

            obs._processor = _FakeProcessor()
            obs._readable_span_cls = lambda **kwargs: kwargs
            obs._span_context_cls = lambda **kwargs: kwargs
            obs._trace_flags_cls = _FakeTraceFlags
            obs._span_kind_internal = "INTERNAL"
            obs._status_cls = lambda code, desc=None: {"code": code, "desc": desc}
            obs._status_code_cls = type("_SC", (), {"OK": "OK", "ERROR": "ERROR", "UNSET": "UNSET"})

            tid = "0af7651916cd43dd8448eb211c80319c"
            sid = "b7ad6b7169203331"
            psid = "1111111111111111"
            await obs.on_span_end(
                TraceSpanEnd(
                    id="cross-proc-interrupt",
                    run_id="run-1",
                    status=SpanStatus.OK.value,
                    started_at_ms=1000,
                    ended_at_ms=1500,
                    trace_id=tid,
                    span_id=sid,
                    parent_span_id=psid,
                    span_kind=SpanKind.INTERRUPT.value,
                    name="interrupt.tool_approval",
                )
            )
            assert len(exported) == 1
            assert exported[0]["context"]["trace_id"] == int(tid, 16)
            assert exported[0]["context"]["span_id"] == int(sid, 16)
            assert exported[0]["parent"]["span_id"] == int(psid, 16)
            assert exported[0]["parent"]["is_remote"] is True

            register_observability_plugins(sessions, settings=ObservabilitySettings(enabled=True))
            register_observability_plugins(sessions, settings=ObservabilitySettings(enabled=False))
            unregister_run_trace_observer(OBSERVABILITY_DB_OBSERVER_NAME)
            unregister_run_trace_observer(OBSERVABILITY_OTEL_OBSERVER_NAME)
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_otel_observer_preserves_w3c_parent_span_linkage_with_real_sdk() -> None:
    """使用真实 opentelemetry-sdk 校验父子 Span 的 W3C trace_id/span_id/parent.span_id 完整链路与非法 ID 防护。"""
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope
    from opentelemetry.trace import SpanContext, SpanKind as OtelSpanKind, Status, StatusCode, TraceFlags

    async def scenario() -> None:
        obs = OtelRunTraceObserver(ObservabilitySettings(enabled=True, otlp_endpoint=""))
        assert obs.is_enabled is False

        exported: list[ReadableSpan] = []

        class _CapturingProcessor:
            def on_end(self, span: ReadableSpan) -> None:
                exported.append(span)

            def force_flush(self) -> bool:
                return True

            def shutdown(self) -> None:
                return None

        obs._processor = _CapturingProcessor()
        obs._resource = Resource.create({"service.name": "y-point-test"})
        obs._scope = InstrumentationScope("y-point.observability")
        obs._readable_span_cls = ReadableSpan
        obs._span_context_cls = SpanContext
        obs._trace_flags_cls = TraceFlags
        obs._span_kind_internal = OtelSpanKind.INTERNAL
        obs._status_cls = Status
        obs._status_code_cls = StatusCode
        assert obs.is_enabled is True

        tid = "0af7651916cd43dd8448eb211c80319c"
        root_sid = "1111111111111111"
        child_sid = "2222222222222222"
        instant_sid = "3333333333333333"

        # 1. Root span (no parent)
        await obs.on_span_start(
            TraceSpanStart(
                id="rec-root",
                trace_id=tid,
                span_id=root_sid,
                parent_span_id=None,
                run_id="run-w3c",
                owner_id=1,
                span_kind=SpanKind.RUN.value,
                name="agent.run",
                started_at_ms=1000,
            )
        )
        # 2. Child model span linked to root_sid
        await obs.on_span_start(
            TraceSpanStart(
                id="rec-child",
                trace_id=tid,
                span_id=child_sid,
                parent_span_id=root_sid,
                run_id="run-w3c",
                owner_id=1,
                span_kind=SpanKind.MODEL.value,
                name="model.step.1",
                step_index=1,
                started_at_ms=1100,
            )
        )
        await obs.on_span_end(
            TraceSpanEnd(
                id="rec-child",
                run_id="run-w3c",
                status=SpanStatus.OK.value,
                ended_at_ms=1350,
                input_tokens=40,
                output_tokens=10,
                total_tokens=50,
            )
        )
        # 3. Instant span linked to child_sid
        await obs.on_instant_span(
            TraceSpanStart(
                id="rec-instant",
                trace_id=tid,
                span_id=instant_sid,
                parent_span_id=child_sid,
                run_id="run-w3c",
                owner_id=1,
                span_kind=SpanKind.GUARD.value,
                name="guard.doom_loop",
                started_at_ms=1360,
            ),
            status=SpanStatus.ERROR.value,
            failure_code="doom_loop_detected",
        )
        await obs.on_span_end(
            TraceSpanEnd(
                id="rec-root",
                run_id="run-w3c",
                status=SpanStatus.OK.value,
                ended_at_ms=1500,
            )
        )
        # 4. Invalid/zero IDs must be safely ignored (not crash or emit bogus span)
        await obs.on_instant_span(
            TraceSpanStart(
                id="rec-invalid",
                trace_id="0" * 32,
                span_id="not-hex",
                parent_span_id=root_sid,
                run_id="run-w3c",
                owner_id=1,
                span_kind=SpanKind.GUARD.value,
                name="guard.invalid",
                started_at_ms=1501,
            ),
            status=SpanStatus.OK.value,
        )

        assert len(exported) == 3
        by_name = {span.name: span for span in exported}
        root_span = by_name["agent.run"]
        child_span = by_name["model.step.1"]
        instant_span = by_name["guard.doom_loop"]

        assert root_span.context.trace_id == int(tid, 16)
        assert root_span.context.span_id == int(root_sid, 16)
        assert root_span.parent is None

        assert child_span.context.trace_id == int(tid, 16)
        assert child_span.context.span_id == int(child_sid, 16)
        assert child_span.parent is not None
        assert child_span.parent.trace_id == int(tid, 16)
        assert child_span.parent.span_id == int(root_sid, 16)
        assert child_span.parent.is_remote is True

        assert instant_span.parent is not None
        assert instant_span.parent.span_id == int(child_sid, 16)
        assert instant_span.status.status_code == StatusCode.ERROR

        await obs.shutdown()
        assert obs.is_enabled is False

    asyncio.run(scenario())


def test_trace_id_inheritance_on_child_runs(tmp_path: Path) -> None:
    async def scenario() -> None:
        sessions, engine = await _make_session_factory(tmp_path)
        try:
            async with sessions.begin() as db:
                parent = await create_run(db, owner_id=1, input_text="parent task")
                assert parent.trace_id is not None and len(parent.trace_id) == 32
                child = await create_run(db, owner_id=1, parent_run_id=parent.id, input_text="child task")
                assert child.trace_id == parent.trace_id
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_fork_checkpoint_state_intermediate_and_step_fork(tmp_path: Path) -> None:
    async def scenario() -> None:
        sessions, engine = await _make_session_factory(tmp_path)
        try:
            source_thread_id = str(uuid4())
            source_run_id = str(uuid4())
            step_cp_id = str(uuid4())
            # Seed a non-terminal RunStepSnapshot where model emitted mixed control+action calls with only control answered
            intermediate_messages = [
                ModelRequest(parts=[UserPromptPart(content="analyze sales")]),
                ModelResponse(parts=[TextPart(content="First step summary")]),
                ModelResponse(
                    parts=[
                        ToolCallPart(tool_name="update_task_list", args={}, tool_call_id="call_ctrl"),
                        ToolCallPart(tool_name="calc", args={"x": 1}, tool_call_id="call_act"),
                    ]
                ),
                ModelRequest(
                    parts=[ToolReturnPart(tool_name="update_task_list", content="tasks updated", tool_call_id="call_ctrl")]
                ),
            ]
            async with sessions.begin() as db:
                db.add(
                    RunStepSnapshot(
                        id=step_cp_id,
                        thread_id=source_thread_id,
                        run_id=source_run_id,
                        owner_id=1,
                        node_name="control",
                        step_index=1,
                        messages_json=ModelMessagesTypeAdapter.dump_json(intermediate_messages).decode("utf-8"),
                        state_json={
                            "summary": "prior summary",
                            "active_skill_state": {"run_id": source_run_id, "allowed_tools": None},
                            "deferred_tool_selection": {"run_id": source_run_id, "names": []},
                        },
                    )
                )

            # Default allow_intermediate=False rejects non-terminal snapshot (node_name != "completed")
            async with sessions.begin() as db:
                with pytest.raises(ValueError):
                    await fork_checkpoint_state(
                        db,
                        source_thread_id,
                        step_cp_id,
                        str(uuid4()),
                        expected_run_id=source_run_id,
                    )

            # allow_intermediate=True clones cleanly and drops trailing incomplete tool-calling ModelResponse
            new_thread_id = str(uuid4())
            async with sessions.begin() as db:
                seeded_cp, forked_msgs = await fork_checkpoint_state(
                    db,
                    source_thread_id,
                    step_cp_id,
                    new_thread_id,
                    expected_run_id=source_run_id,
                    allow_intermediate=True,
                )
            assert seeded_cp is not None
            assert len(forked_msgs) == 2
            assert isinstance(forked_msgs[-1], ModelResponse)
            assert forked_msgs[-1].text == "First step summary"
            assert not forked_msgs[-1].tool_calls

            # Verify cloned snapshot row exists in RunStepSnapshot under new_thread_id
            async with sessions() as db:
                cloned = await db.get(RunStepSnapshot, seeded_cp)
                assert cloned is not None
                assert cloned.thread_id == new_thread_id
                assert cloned.state_json.get("summary") == "prior summary"

            # Now test fork_run_step_to_session end-to-end
            async with sessions.begin() as db:
                provider = ProviderConnection(
                    name="TestProvider",
                    name_key="testprovider",
                    kind="openai_chat",
                    base_url="https://example.invalid/v1",
                    creator_id=1,
                    status=1,
                )
                db.add(provider)
                await db.flush()
                model = ModelCatalog(
                    provider_id=provider.id,
                    external_id="gpt-test",
                    display_name="GPT Test",
                    verified_capabilities=["text"],
                    context_window=32000,
                    max_output_tokens=4096,
                    creator_id=1,
                    status=1,
                )
                db.add(model)
                await db.flush()

                source_session = AgentSession(
                    id=str(uuid4()),
                    owner_id=1,
                    agent_id=None,
                    thread_id=source_thread_id,
                    model_id=model.id,
                    title="Sales Analysis",
                    archived=False,
                    version=1,
                )
                db.add(source_session)
                await db.flush()

                run = await create_run(
                    db,
                    owner_id=1,
                    model_id=model.id,
                    session_id=source_session.id,
                    thread_id=source_thread_id,
                    agent_system_prompt="You are helpful",
                    agent_max_output_tokens=1024,
                    input_text="analyze sales",
                )
                source_run_id = run.id
                run.state = RunState.COMPLETED

                step_cp_id_2 = str(uuid4())
                step2_messages = [
                    ModelRequest(parts=[UserPromptPart(content="analyze sales")]),
                    ModelResponse(
                        parts=[
                            TextPart(content="Step 1 partial answer"),
                            ToolCallPart(tool_name="calc", args={"x": 1}, tool_call_id="call_1"),
                        ]
                    ),
                    ModelRequest(parts=[ToolReturnPart(tool_name="calc", content="tool ok", tool_call_id="call_1")]),
                    ModelResponse(parts=[TextPart(content="Step 2 clean answer")]),
                ]
                db.add(
                    RunStepSnapshot(
                        id=step_cp_id_2,
                        thread_id=source_thread_id,
                        run_id=source_run_id,
                        owner_id=1,
                        node_name="action",
                        step_index=2,
                        messages_json=ModelMessagesTypeAdapter.dump_json(step2_messages).decode("utf-8"),
                        state_json={"summary": "", "active_skill_state": {}, "deferred_tool_selection": {}},
                    )
                )

            # Non-owner is rejected with 404
            async with sessions() as db:
                with pytest.raises(CustomException) as exc_info:
                    await fork_run_step_to_session(
                        db,
                        source_run_id,
                        step_cp_id_2,
                        "idem-1",
                        owner_id=999,
                    )
                assert exc_info.value.status_code == 404

            # Owner succeeds and idempotency works
            async with sessions() as db:
                branch_out, created = await fork_run_step_to_session(
                    db,
                    source_run_id,
                    step_cp_id_2,
                    "idem-step-1",
                    owner_id=1,
                    step_label="Step 2",
                )
                assert created is True
                assert branch_out.source_run_id == source_run_id
                assert "Step 2" in branch_out.title

                branch_again, created_again = await fork_run_step_to_session(
                    db,
                    source_run_id,
                    step_cp_id_2,
                    "idem-step-1",
                    owner_id=1,
                    step_label="Step 2",
                )
                assert created_again is False
                assert branch_again.id == branch_out.id

                audit_row = await db.scalar(
                    select(AuditEvent).where(AuditEvent.action == "session.step_branched", AuditEvent.actor_id == 1)
                )
                assert audit_row is not None
                assert audit_row.subject_hash is not None

            # Unverified write invocation blocks step fork with 409
            async with sessions.begin() as db:
                db.add(
                    ToolInvocation(
                        run_id=source_run_id,
                        call_id=str(uuid4()),
                        state=ToolInvocationState.UNKNOWN,
                        arguments_hash="abc",
                        is_deleted=0,
                        status=1,
                    )
                )
            async with sessions() as db:
                with pytest.raises(CustomException) as exc_info:
                    await fork_run_step_to_session(
                        db,
                        source_run_id,
                        step_cp_id_2,
                        "idem-step-2",
                        owner_id=1,
                    )
                assert exc_info.value.status_code == 409
        finally:
            await engine.dispose()

    asyncio.run(scenario())
