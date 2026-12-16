# -*- coding: utf-8 -*-
"""方案 1.4（消息增量分片去重、快照双读与终态冷热 GC）+ 方案 2.2（语义停滞安全挂起、分项 Token、QoS 与出站副本/收件箱/提炼钩子）测试。"""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
import gzip
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import BaseModel
from pydantic_ai.messages import ModelMessage, ModelRequest, ModelResponse, TextPart, UserPromptPart
from pydantic_ai.usage import RequestUsage
from pydantic_ai_harness import AskUser
from pydantic_ai_harness.ask_user import TOOL_NAME as ASK_USER_TOOL_NAME
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import QoSLane
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.model import ModelCapability, ModelKind, ProviderAuthType, ProviderKind
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunExecutionPhase, RunState
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot, ThreadMessageChunk
from app.models.session import AgentSession
from app.services.harness import context as harness_context
from app.services.harness.context import (
    HarnessState,
    RuntimeRunConfig,
    fork_checkpoint_state,
    load_latest_thread_snapshot,
    load_snapshot_messages,
    resolve_snapshot_messages,
    save_step_snapshot,
    serialize_messages,
)
from app.services.harness.engine import _resolve_default_summary_model, execute_text_run
from app.services.runs.hooks import (
    RunSourceRecord,
    register_run_inbox_delivery_provider,
    register_run_source_extraction_listener,
    register_wire_request_enricher,
    unregister_run_inbox_delivery_provider,
    unregister_run_source_extraction_listener,
    unregister_wire_request_enricher,
)
from app.services.runs.interrupts import format_ask_user_resolution_text, resolve_interrupt
from app.services.runs.lifecycle import claim_run, create_interrupt_request, create_run, enqueue_run_steering
from app.services.worker import maintenance as worker_maintenance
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


class _WriteFileArgs(BaseModel):
    path: str
    content: str


class _FailArgs(BaseModel):
    attempt: int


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

        responses = [
            ai_tool_calls([{"id": f"call-{i}", "name": "work_step", "args": {"step": i}}])
            for i in range(1, 11)
        ]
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
                        select(ThreadMessageChunk)
                        .where(ThreadMessageChunk.thread_id == run.thread_id)
                        .order_by(ThreadMessageChunk.chunk_seq.asc())
                    )
                ).all()
            )
            assert len(snaps) >= 20
            # 新快照全部使用增量分片引用且 messages_json 为空串
            for snap in snaps:
                assert snap.messages_json == ""
                assert isinstance(snap.message_refs_json, list) and len(snap.message_refs_json) > 0

            # 增量分块严格按内容 SHA-256 去重：总分块数保持 O(N) 常量倍而非 O(N^2) 线性膨胀
            final_snap = snaps[-1]
            assert final_snap.message_refs_json is not None
            total_snapshot_slots = sum(len(s.message_refs_json or ()) for s in snaps)
            assert len(chunks) < total_snapshot_slots / 4
            assert len({c.content_sha256 for c in chunks}) == len(chunks)

            # 单步增量写入字节保持常量级，绝不随历史长度线性放大
            max_chunk_bytes = max(c.byte_size for c in chunks)
            total_history_bytes = sum(c.byte_size for c in chunks)
            assert max_chunk_bytes < total_history_bytes / 5

            restored = await load_snapshot_messages(db, final_snap)
            assert len(restored) == len(final_snap.message_refs_json)
            restored_text = extract_all_text(restored)
            assert "STEP_RESULT_1_" in restored_text
            assert "STEP_RESULT_10_" in restored_text
            assert "全部 10 步均已增量完成。" in restored_text

            # 同步双读 resolve_snapshot_messages 校验
            chunks_by_seq = {c.chunk_seq: c.message_json for c in chunks}
            sync_restored = resolve_snapshot_messages(final_snap, chunks_by_seq)
            assert serialize_messages(sync_restored) == serialize_messages(restored)

        # 从终态快照分叉到新线程并续跑，验证完全无损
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
            assert fork_snap.messages_json == ""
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
async def test_legacy_messages_json_snapshot_dual_read_fork_and_crash_recovery(tmp_path: Path) -> None:
    """旧全量快照（message_refs_json is None）在异步/同步读取、分叉与崩溃补偿中无缝兼容。"""
    engine, sessions = await _make_sessions(tmp_path, "legacy-compat.db")
    try:
        legacy_msgs = [
            ModelRequest(parts=[UserPromptPart(content="旧快照提问")]),
            ModelResponse(parts=[TextPart(content="旧快照完整回复")]),
        ]
        legacy_cp = str(uuid4())
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="旧快照提问")
            claimed = await claim_run(db, run.id, lease_seconds=1)
            claimed.lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=10)
            db.add(
                RunStepSnapshot(
                    id=legacy_cp,
                    tenant_id=1,
                    thread_id=run.thread_id,
                    run_id=run.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    messages_json=serialize_messages(legacy_msgs),
                    message_refs_json=None,
                    state_json={"active_skill_state": {}, "completion_guard_retries": 0},
                )
            )

        async with sessions() as db:
            snap = await db.get(RunStepSnapshot, legacy_cp)
            assert snap is not None and snap.message_refs_json is None
            assert extract_all_text(await load_snapshot_messages(db, snap)) == extract_all_text(legacy_msgs)
            assert extract_all_text(resolve_snapshot_messages(snap)) == extract_all_text(legacy_msgs)

        # 崩溃补偿流水线无缝还原旧 messages_json 快照并完成运行
        completed, recovered = await reconcile_and_recover_expired_runs(sessions)
        assert completed == 1 and recovered == 0

        # 旧快照分叉升级为新线程分块存储
        async with sessions.begin() as db:
            new_cp_id, forked = await fork_checkpoint_state(db, run.thread_id, legacy_cp, "fork-from-legacy", owner_id=1)
        assert "旧快照完整回复" in extract_all_text(forked)
        async with sessions() as db:
            new_snap = await db.get(RunStepSnapshot, new_cp_id)
            assert new_snap is not None and new_snap.messages_json == "" and new_snap.message_refs_json
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_prune_terminal_step_snapshots_gc_protects_committed_and_forked_and_archives_s3(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """终态 GC 清理超期中间快照与孤儿分块、可选 gzip 归档至 S3，同时严格保活终态快照、committed_checkpoint_id 与被分叉快照。"""
    engine, sessions = await _make_sessions(tmp_path, "snapshot-gc.db")
    uploaded_archives: list[tuple[str, bytes]] = []

    def _fake_s3_put(_settings: ArtifactStorageSettings, *, object_key: str, body: bytes) -> None:
        uploaded_archives.append((object_key, body))

    monkeypatch.setattr(worker_maintenance, "_put_run_archive_object_sync", _fake_s3_put)
    try:
        old_time = shanghai_now(naive=True) - timedelta(days=10)
        fresh_time = shanghai_now(naive=True) - timedelta(days=1)

        async with sessions.begin() as db:
            # Run A：超期终态，包含 3 步（step 1 有中间独享分块，step 2 被分叉引用，step 3 压缩后仅保留终态消息）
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

            # 会话 1：committed 指向 s_a3；会话 2：从 s_a2 分叉（source_checkpoint_id == s_a2.id）
            db.add(AgentSession(id="sess-a-main", owner_id=1, thread_id=run_a.thread_id, title="main", committed_checkpoint_id=s_a3.id))
            db.add(AgentSession(id="sess-a-fork", owner_id=1, thread_id="fork-thread-a", title="fork", source_checkpoint_id=s_a2.id))

            # Run B：超期终态，step 1 被另一个会话 committed_checkpoint_id 指向，step 2 普通中间快照，step 3 终态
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

            # Run C：未过保留期（1 天前），绝对不能被清理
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
            archive_to_s3=True,
            artifact_settings=ArtifactStorageSettings(),
        )
        assert stats["runs_processed"] == 2
        assert stats["snapshots_deleted"] == 2  # s_a1 和 s_b2 被清理
        assert stats["chunks_deleted"] == 2  # A-intermediate-only-orphan 和 B-prunable-mid 成为孤儿被清理
        assert stats["archived_runs"] == 2

        # 验证 S3 归档键与 gzip 内容
        archive_by_key = dict(uploaded_archives)
        assert f"run-archives/1/{run_a.id}.json.gz" in archive_by_key
        assert f"run-archives/1/{run_b.id}.json.gz" in archive_by_key
        decoded_a = json.loads(gzip.decompress(archive_by_key[f"run-archives/1/{run_a.id}.json.gz"]).decode("utf-8"))
        assert [item["id"] for item in decoded_a["snapshots"]] == [s_a1.id]

        async with sessions() as db:
            # Run A：s_a1 删除，s_a2（被分叉引用）与 s_a3（终态）保留且可读
            assert await db.get(RunStepSnapshot, s_a1.id) is None
            kept_a2 = await db.get(RunStepSnapshot, s_a2.id)
            kept_a3 = await db.get(RunStepSnapshot, s_a3.id)
            assert kept_a2 is not None and kept_a3 is not None
            assert "A-forked-branch-point" in extract_all_text(await load_snapshot_messages(db, kept_a2))
            assert "A-final-compacted-answer" in extract_all_text(await load_snapshot_messages(db, kept_a3))
            remaining_a_chunks = list(
                (await db.scalars(select(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == run_a.thread_id))).all()
            )
            assert all("A-intermediate-only-orphan" not in c.message_json for c in remaining_a_chunks)

            # Run B：s_b1（committed_checkpoint_id）与 s_b3（终态）保留，s_b2 删除
            assert await db.get(RunStepSnapshot, s_b1.id) is not None
            assert await db.get(RunStepSnapshot, s_b2.id) is None
            assert await db.get(RunStepSnapshot, s_b3.id) is not None

            # Run C（保留期内）：全部保留
            assert await db.get(RunStepSnapshot, s_c1.id) is not None
            assert await db.get(RunStepSnapshot, s_c2.id) is not None
    finally:
        await engine.dispose()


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

        # 1) 同类错误连续碰撞 3 次 -> Strike 1 注入自省提示 -> 后续再撞 2 次 -> Strike 2 挂起为 STAGNATION_ALERT（而非直接 FAILED）
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="排查数据库连接问题")

        stagnant_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "e1", "name": "flaky_checker", "args": {"attempt": 1}}]),
                ai_tool_calls([{"id": "e2", "name": "flaky_checker", "args": {"attempt": 2}}]),
                ai_tool_calls([{"id": "e3", "name": "flaky_checker", "args": {"attempt": 3}}]),
                # 收到 Strike 1 提示但仍执迷不悟再碰撞 2 次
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

        # 用户/父控确认并注入调整方向后恢复运行，顺利切换备选方案完成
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

        # 2) 振荡编辑检测：对同一文件 A -> B -> A -> B -> A 触发 Strike 1 纠偏 + Strike 2 STAGNATION_ALERT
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

        # 3) 验证 RunRuntimeSettings 配置化阈值注入 SemanticLivenessCapability（collision=2 提前触发）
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
        # 1) 分项 Token 跨多步累加落库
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

        # 2) create_interrupt_request 自动从 payload 解析 resume_at 与 correlation_key 落列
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
                claimed.lease_token or "",
                snap.id,
                kind=InterruptKind.TIMER,
                payload={"resume_at": "2026-12-20T10:30:00+08:00", "correlation_key": "evt:order-42", "reason": "wait"},
            )
            assert intr.resume_at is not None
            assert intr.resume_at.year == 2026 and intr.resume_at.month == 12 and intr.resume_at.hour == 10 and intr.resume_at.minute == 30
            assert intr.correlation_key == "evt:order-42"

        # 3) _resolve_default_summary_model 传入 QoSLane.P2_BACKGROUND 与 tenant_id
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
                verified_capabilities=[ModelCapability.TEXT],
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

        # 4) RuntimeRunConfig 默认无 recursion_limit 硬截断且接入 ProportionalContextBudgeter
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

    async def _wire_enricher(_run: AgentRun, messages, *, context_window: int | None) -> list[ModelMessage]:
        del context_window
        return [
            ModelRequest(
                parts=[UserPromptPart(content="[EPHEMERAL_MEMORY_WIRE_ONLY] 用户偏好中文简洁输出")],
                metadata={"memory_reference": True},
            ),
            *messages,
        ]

    async def _inbox_provider(_db, _run: AgentRun) -> list[dict[str, Any]]:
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
                # 在工具执行期间写入 /steer，供下一步推理消费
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

        # 模型在线路上看到了临时记忆参考 + 收件箱直投 + /steer
        step0_wire = extract_all_text(model_phase1.seen_messages[0])
        step1_wire = extract_all_text(model_phase1.seen_messages[1])
        assert "[EPHEMERAL_MEMORY_WIRE_ONLY]" in step0_wire
        assert "后台子代理已完成数据拉取" in step0_wire
        assert "请重点关注吞吐量指标" in step1_wire

        # 持久化快照与分块绝不含临时出站记忆副本，但包含收件箱直投与 /steer
        async with sessions() as db:
            snap = await load_latest_thread_snapshot(db, run.thread_id)
            assert snap is not None
            saved_text = extract_all_text(await load_snapshot_messages(db, snap))
            assert "[EPHEMERAL_MEMORY_WIRE_ONLY]" not in saved_text
            assert "后台子代理已完成数据拉取" in saved_text
            assert "请重点关注吞吐量指标" in saved_text

        # 回答 AskUser 并恢复，触发 AskUser 来源提炼监听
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

        # 验证三类人类指令来源均触发了 RunSourceExtractionListener，且 user_prompt 传递真实 AgentRunMessage.id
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


@pytest.mark.anyio
async def test_chunk_snapshot_delta_cache_strict_tenant_and_ask_user_formatter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 HarnessState O(Δ) 增量序列化缓存、缺失租户上下文显式抛 RuntimeError 及 AskUser 单一真相源解析。"""
    # 1) AskUser 解析单一真相源
    assert format_ask_user_resolution_text({"decision": "answer", "answer": {"selected": ["prod"], "custom_text": "只读"}}) == "prod, 只读"
    assert (
        format_ask_user_resolution_text(
            {"answers": [{"header": "环境", "selected": ["staging"]}, {"header": "备注", "custom_answer": "优先灰度"}]}
        )
        == "环境: staging\n备注: 优先灰度"
    )
    assert format_ask_user_resolution_text({"decision": "stop", "scope": "once"}) == ""
    rec = RunSourceRecord(source_type="user_prompt", source_id="42", text="hello")
    assert rec.source_type == "user_prompt" and rec["source_id"] == "42" and rec["content"] == "hello"

    # 2) O(Δ) 增量序列化缓存与缺失租户上下文严格报错
    engine, sessions = await _make_sessions(tmp_path, "delta-cache.db")
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="delta-cache-test")

        calls: list[ModelMessage] = []
        orig_serialize = harness_context.serialize_single_message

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

            # 追加 1 条新消息：仅序列化新增的 m3（1 次）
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

            # 模拟 Compaction 替换首条消息对象：仅对被替换的新对象重算（1 次），m2/m3 继续命中缓存
            compacted = ModelRequest(parts=[UserPromptPart(content="u1-compacted")])
            state.messages = [compacted, m2, m3]
            await save_step_snapshot(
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

        # 缺失 tenant_id、无 TENANT 作用域且查不到 run 时，严禁静默 return 1，必须显式抛 RuntimeError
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
