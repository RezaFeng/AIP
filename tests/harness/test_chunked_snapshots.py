# -*- coding: utf-8 -*-
"""验证消息增量分片去重、单轨分块快照、终态冷热 GC 及 O(Δ) 增量序列化缓存。"""

from __future__ import annotations

from contextlib import nullcontext
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock

from pydantic import BaseModel
from pydantic_ai.messages import ModelMessage, ModelRequest, ModelResponse, TextPart, UserPromptPart
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import RunInterrupt, RunStepSnapshot, RunToolAction, ThreadMessageChunk
from app.models.session import AgentSession
from app.services.runtime import steps as harness_context
from app.services.harness.state import HarnessState, resolve_snapshot_messages, serialize_messages
from app.services.runtime.steps import (
    fork_checkpoint_state,
    load_snapshot_messages,
    save_step_snapshot,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.contracts import RunSourceRecord
from app.services.runtime.interrupts import format_ask_user_resolution_text
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.worker.maintenance import prune_terminal_step_snapshots, reconcile_and_recover_expired_runs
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


async def _make_sessions(tmp_path: Path, name: str):
    engine = create_test_sqlite_engine(tmp_path / name)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="chunk-tester", password="unused", role=UserRole.ADMIN))
    return engine, sessions


@pytest.mark.anyio
async def test_ten_step_run_incremental_chunks_no_linear_write_amplification_and_lossless_fork(tmp_path: Path) -> None:
    """10 步运行仅增量追加 ThreadMessageChunk（单步写入字节不随历史线性膨胀），分叉与续跑 100% 无损还原。"""
    engine, sessions = await _make_sessions(tmp_path, "chunk-10step.db")
    try:

        async def work_step(step: int) -> str:
            return f"STEP_RESULT_{step}_" + ("x" * 180)

        tool = make_test_tool("work_step", work_step, args_model=_StepArgs)

        async def resolve_tools(_db, _run):
            return resolved_toolset([tool])

        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="执行 10 步增量工作流")

        responses = [ai_tool_calls([{"id": f"call-{i}", "name": "work_step", "args": {"step": i}}]) for i in range(1, 11)]
        responses.append(ai_text("全部 10 步均已增量完成。"))
        model = ScriptedChatModel(responses=responses)

        finished = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools)
        assert finished.state == RunState.COMPLETED, finished.failure_code
        assert finished.checkpoint_id is not None

        async with sessions() as db:
            snaps = list(
                (
                    await db.scalars(
                        select(RunStepSnapshot)
                        .where(RunStepSnapshot.thread_id == run.thread_id)
                        .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.id.asc())
                    )
                ).all()
            )
            chunks = list(
                (
                    await db.scalars(
                        select(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == run.thread_id).order_by(ThreadMessageChunk.chunk_seq.asc())
                    )
                ).all()
            )
            assert len(snaps) >= 20
            for snap in snaps:
                assert not hasattr(snap, "messages_json")
                assert isinstance(snap.message_refs_json, list) and len(snap.message_refs_json) > 0

            final_snap = snaps[-1]
            assert final_snap.message_refs_json is not None
            total_snapshot_slots = sum(len(s.message_refs_json or ()) for s in snaps)
            assert len(chunks) < total_snapshot_slots / 4
            assert len({c.content_sha256 for c in chunks}) == len(chunks)

            max_chunk_bytes = max(c.byte_size for c in chunks)
            total_history_bytes = sum(c.byte_size for c in chunks)
            assert max_chunk_bytes < total_history_bytes / 5

            restored = await load_snapshot_messages(db, final_snap)
            assert len(restored) == len(final_snap.message_refs_json)
            restored_text = extract_all_text(restored)
            assert "STEP_RESULT_1_" in restored_text
            assert "STEP_RESULT_10_" in restored_text
            assert "全部 10 步均已增量完成。" in restored_text

            chunks_by_seq = {c.chunk_seq: c.message_json for c in chunks}
            sync_restored = resolve_snapshot_messages(final_snap, chunks_by_seq)
            assert serialize_messages(sync_restored) == serialize_messages(restored)

        async with sessions.begin() as db:
            fork_cp_id, forked_msgs = await fork_checkpoint_state(
                db,
                run.thread_id,
                finished.checkpoint_id,
                "forked-10step-thread",
                owner_id=1,
            )
        assert len(forked_msgs) == len(restored)
        async with sessions() as db:
            fork_snap = await db.get(RunStepSnapshot, fork_cp_id)
            assert fork_snap is not None
            assert isinstance(fork_snap.message_refs_json, list) and len(fork_snap.message_refs_json) == len(restored)
            fork_restored = await load_snapshot_messages(db, fork_snap)
            assert extract_all_text(fork_restored) == restored_text

        async with sessions.begin() as db:
            db.add(
                AgentSession(
                    id="s-fork-10",
                    owner_id=1,
                    thread_id="forked-10step-thread",
                    title="forked-10step",
                    committed_checkpoint_id=fork_cp_id,
                )
            )
            followup = await create_run(
                db,
                1,
                session_id="s-fork-10",
                thread_id="forked-10step-thread",
                agent_system_prompt="",
                agent_max_output_tokens=1024,
                input_text="总结前 10 步",
            )
        followup_model = ScriptedChatModel(responses=[ai_text("已基于分叉历史汇总完毕。")])
        resumed = await execute_text_run(sessions, followup.id, followup_model)
        assert resumed.state == RunState.COMPLETED
        assert "STEP_RESULT_10_" in extract_all_text(followup_model.seen_messages[0])
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_chunk_snapshot_single_track_fork_and_crash_recovery(tmp_path: Path) -> None:
    """分块快照单轨化后（移除 messages_json），缺失分块映射应显式报错，正常分块在读取、分叉与崩溃补偿中无损还原。"""
    engine, sessions = await _make_sessions(tmp_path, "chunk-single-track.db")
    try:
        msgs = [
            ModelRequest(parts=[UserPromptPart(content="分块快照提问")]),
            ModelResponse(parts=[TextPart(content="分块快照完整回复")]),
        ]
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="分块快照提问")
            claimed = await claim_run(db, run.id, lease_seconds=1)
            claimed.lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=10)
            snap = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=msgs),
                tenant_id=1,
            )
            cp_id = snap.id
            claimed.checkpoint_id = snap.id

        async with sessions() as db:
            loaded = await db.get(RunStepSnapshot, cp_id)
            assert loaded is not None and loaded.message_refs_json
            assert extract_all_text(await load_snapshot_messages(db, loaded)) == extract_all_text(msgs)
            with pytest.raises(ValueError, match="缺少消息分块"):
                resolve_snapshot_messages(loaded)

        completed, recovered = await reconcile_and_recover_expired_runs(sessions)
        assert completed == 0 and recovered == 1

        no_call_model = ScriptedChatModel([])
        done = await execute_text_run(sessions, run.id, no_call_model, settings=AppSettings())
        assert done.state == RunState.COMPLETED
        assert len(no_call_model.seen_messages) == 0

        async with sessions.begin() as db:
            new_cp_id, forked = await fork_checkpoint_state(db, run.thread_id, cp_id, "fork-from-chunk", owner_id=1)
        assert "分块快照完整回复" in extract_all_text(forked)
        async with sessions() as db:
            new_snap = await db.get(RunStepSnapshot, new_cp_id)
            assert new_snap is not None and new_snap.message_refs_json
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_prune_terminal_step_snapshots_gc_protects_committed_and_forked(
    tmp_path: Path,
) -> None:
    """终态 GC 清理超期中间快照与孤儿分块，同时严格保活终态快照、committed_checkpoint_id 与被分叉快照。"""
    engine, sessions = await _make_sessions(tmp_path, "snapshot-gc.db")
    try:
        old_time = shanghai_now(naive=True) - timedelta(days=10)
        fresh_time = shanghai_now(naive=True) - timedelta(days=1)

        async with sessions.begin() as db:
            run_a = await create_run(db, 1, input_text="old run A")
            run_a.state = RunState.COMPLETED
            run_a.active_thread_id = None
            run_a.finished_at = old_time

            m_u1 = ModelRequest(parts=[UserPromptPart(content="A-user-1")])
            m_mid_orphan = ModelResponse(parts=[TextPart(content="A-intermediate-only-orphan")])
            m_forked_msg = ModelResponse(parts=[TextPart(content="A-forked-branch-point")])
            m_final = ModelResponse(parts=[TextPart(content="A-final-compacted-answer")])

            s_a1 = await save_step_snapshot(
                db,
                thread_id=run_a.thread_id,
                run_id=run_a.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=[m_u1, m_mid_orphan]),
            )
            s_a2 = await save_step_snapshot(
                db,
                thread_id=run_a.thread_id,
                run_id=run_a.id,
                owner_id=1,
                node_name="action",
                step_index=2,
                state=HarnessState(messages=[m_u1, m_forked_msg]),
                parent_checkpoint_id=s_a1.id,
            )
            s_a3 = await save_step_snapshot(
                db,
                thread_id=run_a.thread_id,
                run_id=run_a.id,
                owner_id=1,
                node_name="completed",
                step_index=3,
                state=HarnessState(messages=[m_u1, m_final]),
                parent_checkpoint_id=s_a2.id,
            )
            run_a.checkpoint_id = s_a3.id
            protected = []
            for name in ("approval", "uncertain"):
                protected.append(
                    await save_step_snapshot(
                        db,
                        thread_id=run_a.thread_id,
                        run_id=run_a.id,
                        owner_id=1,
                        node_name=name,
                        step_index=0,
                        state=HarnessState(messages=[m_u1]),
                    )
                )
            db.add(RunInterrupt(id="approval", run_id=run_a.id, owner_id=1, checkpoint_id=protected[0].id, payload={}))
            db.add(
                RunToolAction(
                    id="uncertain",
                    run_id=run_a.id,
                    committed_step_id=protected[1].id,
                    step_seq=0,
                    tool_call_id="write",
                    tool_name="write_file",
                    args_digest="abc",
                    effect="write",
                    recovery="manual",
                    state="unknown",
                )
            )

            db.add(AgentSession(id="sess-a-main", owner_id=1, thread_id=run_a.thread_id, title="main", committed_checkpoint_id=s_a3.id))
            db.add(AgentSession(id="sess-a-fork", owner_id=1, thread_id="fork-thread-a", title="fork", source_checkpoint_id=s_a2.id))

            run_b = await create_run(db, 1, input_text="old run B")
            run_b.state = RunState.COMPLETED
            run_b.active_thread_id = None
            run_b.finished_at = old_time
            s_b1 = await save_step_snapshot(
                db,
                thread_id=run_b.thread_id,
                run_id=run_b.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="B-pinned")])]),
            )
            s_b2 = await save_step_snapshot(
                db,
                thread_id=run_b.thread_id,
                run_id=run_b.id,
                owner_id=1,
                node_name="action",
                step_index=2,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="B-prunable-mid")])]),
                parent_checkpoint_id=s_b1.id,
            )
            s_b3 = await save_step_snapshot(
                db,
                thread_id=run_b.thread_id,
                run_id=run_b.id,
                owner_id=1,
                node_name="completed",
                step_index=3,
                state=HarnessState(messages=[ModelResponse(parts=[TextPart(content="B-final")])]),
                parent_checkpoint_id=s_b2.id,
            )
            run_b.checkpoint_id = s_b3.id
            db.add(AgentSession(id="sess-b-pinned", owner_id=1, thread_id=run_b.thread_id, title="pinned", committed_checkpoint_id=s_b1.id))

            run_c = await create_run(db, 1, input_text="fresh run C")
            run_c.state = RunState.COMPLETED
            run_c.active_thread_id = None
            run_c.finished_at = fresh_time
            s_c1 = await save_step_snapshot(
                db,
                thread_id=run_c.thread_id,
                run_id=run_c.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="C-1")])]),
            )
            s_c2 = await save_step_snapshot(
                db,
                thread_id=run_c.thread_id,
                run_id=run_c.id,
                owner_id=1,
                node_name="completed",
                step_index=2,
                state=HarnessState(messages=[ModelResponse(parts=[TextPart(content="C-2")])]),
                parent_checkpoint_id=s_c1.id,
            )
            run_c.checkpoint_id = s_c2.id

        stats = await prune_terminal_step_snapshots(
            sessions,
            retention_days=7,
            limit=100,
        )
        assert stats["runs_processed"] == 2
        assert stats["snapshots_deleted"] == 2
        assert stats["chunks_deleted"] == 2

        async with sessions() as db:
            for item in protected:
                assert await db.get(RunStepSnapshot, item.id) is not None
            assert await db.get(RunStepSnapshot, s_a1.id) is None
            kept_a2 = await db.get(RunStepSnapshot, s_a2.id)
            kept_a3 = await db.get(RunStepSnapshot, s_a3.id)
            assert kept_a2 is not None and kept_a3 is not None
            assert "A-forked-branch-point" in extract_all_text(await load_snapshot_messages(db, kept_a2))
            assert "A-final-compacted-answer" in extract_all_text(await load_snapshot_messages(db, kept_a3))
            remaining_a_chunks = list((await db.scalars(select(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == run_a.thread_id))).all())
            assert all("A-intermediate-only-orphan" not in c.message_json for c in remaining_a_chunks)

            assert await db.get(RunStepSnapshot, s_b1.id) is not None
            assert await db.get(RunStepSnapshot, s_b2.id) is None
            assert await db.get(RunStepSnapshot, s_b3.id) is not None

            assert await db.get(RunStepSnapshot, s_c1.id) is not None
            assert await db.get(RunStepSnapshot, s_c2.id) is not None
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_chunk_snapshot_delta_cache_strict_tenant_and_ask_user_formatter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 HarnessState O(Δ) 增量序列化缓存、缺失租户上下文显式抛 RuntimeError 及 AskUser 单一真相源解析。"""
    assert format_ask_user_resolution_text({"decision": "answer", "answer": {"selected": ["prod"], "custom_text": "只读"}}) == "prod, 只读"
    assert (
        format_ask_user_resolution_text({"answers": [{"header": "环境", "selected": ["staging"]}, {"header": "备注", "custom_answer": "优先灰度"}]})
        == "环境: staging\n备注: 优先灰度"
    )
    assert format_ask_user_resolution_text({"decision": "stop", "scope": "once"}) == ""
    rec = RunSourceRecord(source_type="user_prompt", source_id="42", text="hello")
    assert rec.source_type == "user_prompt" and rec["source_id"] == "42" and rec["content"] == "hello"

    engine, sessions = await _make_sessions(tmp_path, "delta-cache.db")
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="delta-cache-test")

        calls: list[ModelMessage] = []
        orig_serialize = harness_context.serialize_single_message
        metrics = {}
        span = Mock(set_attributes=metrics.update)
        monkeypatch.setattr(harness_context, "harness_span", lambda *args, **kwargs: nullcontext(span))

        def _counting_serialize(msg: ModelMessage) -> str:
            calls.append(msg)
            return orig_serialize(msg)

        monkeypatch.setattr(harness_context, "serialize_single_message", _counting_serialize)

        m1 = ModelRequest(parts=[UserPromptPart(content="u1")])
        m2 = ModelResponse(parts=[TextPart(content="a1")])
        m3 = ModelRequest(parts=[UserPromptPart(content="u2")])
        state = HarnessState(messages=[m1, m2])

        async with sessions.begin() as db:
            s1 = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=state,
                tenant_id=1,
            )
            assert len(calls) == 2

            state.messages.append(m3)
            s2 = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="action",
                step_index=2,
                state=state,
                parent_checkpoint_id=s1.id,
                tenant_id=1,
            )
            assert len(calls) == 3
            assert metrics["loom.snapshot.cache_hits"] == 2
            assert metrics["loom.snapshot.cache_misses"] == metrics["loom.snapshot.new_chunks"] == 1
            assert metrics["loom.snapshot.new_chunk_bytes"] == len(orig_serialize(m3).encode())
            assert metrics["loom.snapshot.lookup_ms"] >= 0

            compacted = ModelRequest(parts=[UserPromptPart(content="u1-compacted")])
            state.messages = [compacted, m2, m3]
            s3 = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=3,
                state=state,
                parent_checkpoint_id=s2.id,
                tenant_id=1,
            )
            assert len(calls) == 4
            m2.parts = [TextPart(content="edited")]
            changed = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=4,
                state=state,
                parent_checkpoint_id=s3.id,
                tenant_id=1,
            )
            assert len(calls) == 5
            assert "edited" in extract_all_text(await load_snapshot_messages(db, changed))
            assert "edited" not in extract_all_text(await load_snapshot_messages(db, s2))

        async with sessions() as db:
            state.messages.append(ModelRequest(parts=[UserPromptPart(content="rolled-back")]))
            rolled = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="action",
                step_index=5,
                state=state,
                parent_checkpoint_id=changed.id,
                tenant_id=1,
            )
            rolled_id = rolled.id
            await db.rollback()
        async with sessions.begin() as db:
            retried = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="action",
                step_index=5,
                state=state,
                parent_checkpoint_id=rolled_id,
                tenant_id=1,
            )
            assert "rolled-back" in extract_all_text(await load_snapshot_messages(db, retried))

        with system_cross_tenant_scope("test_missing_tenant"):
            async with sessions.begin() as db:
                with pytest.raises(RuntimeError, match="租户上下文"):
                    await save_step_snapshot(
                        db,
                        thread_id="orphan-thread",
                        run_id="non-existent-run-id",
                        owner_id=1,
                        node_name="model",
                        step_index=1,
                        state=HarnessState(messages=[m1]),
                    )
    finally:
        await engine.dispose()
