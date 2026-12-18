# -*- coding: utf-8 -*-
"""阶段 1C 验收测试：pending_interrupt_json SQL NULL 归一化、带版本 StepCursor、沿 run.checkpoint_id 确定性恢复与写工具禁重放。"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, ToolReturnPart, UserPromptPart
import pytest
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.run import AgentRun, RunWorkerHeartbeat
from app.services.harness.context import (
    STEP_CURSOR_VERSION,
    CursorPhase,
    HarnessState,
    StepCursor,
    UnsupportedCursorVersionError,
    decode_step_cursor,
    save_step_snapshot,
)
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import (
    attempt_from_run,
    claim_run,
    commit_run_step,
    create_run,
    db_shanghai_now,
    decide_orphan_recovery,
    recover_orphaned_run,
)
from app.services.worker.monitor import register_worker
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine


async def _seed_user(sessions: async_sessionmaker, user_id: int = 1) -> None:
    async with sessions.begin() as db:
        if await db.get(Admin, user_id) is None:
            db.add(Admin(id=user_id, username=f"u-{user_id}", password="x", role=UserRole.ADMIN, status=1))


@pytest.mark.anyio
async def test_real_save_step_snapshot_writes_sql_null_and_recovers_with_tool_calls(tmp_path: Path) -> None:
    """复现 0B->1C：真实 save_step_snapshot(pending_interrupt=None) 写入 SQL NULL，即使 tool_call_count>=1 崩溃后仍可沿 run.checkpoint_id 恢复。"""
    engine = create_test_sqlite_engine(tmp_path / "stage1c-sql-null.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        await _seed_user(sessions, 1)
        async with sessions.begin() as db:
            await register_worker(db, "w-dead", max_concurrency=2)
            run = await create_run(db, 1, input_text="帮我查资料并总结")
            claimed = await claim_run(db, run.id, worker_id="w-dead")
            attempt = attempt_from_run(claimed)
            state = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="帮我查资料并总结")]),
                    ModelResponse(parts=[ToolCallPart(tool_name="read_doc", args={}, tool_call_id="call-1")]),
                    ModelRequest(parts=[ToolReturnPart(tool_name="read_doc", content="doc-ok", tool_call_id="call-1")]),
                ],
                cursor=StepCursor(phase=CursorPhase.BEFORE_MODEL, model_steps_used=1).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="action",
                step_index=1,
                state=state,
                pending_interrupt=None,
                tenant_id=attempt.tenant_id,
            )
            await commit_run_step(
                db,
                attempt,
                snapshot_id=snap.id,
                expected_prev_checkpoint_id=None,
                model_calls_delta=1,
                tool_calls_delta=1,
            )
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-dead").values(last_seen_at=now - timedelta(seconds=120)))

        # 验证数据库里确实是 SQL NULL，而非 JSON 字面量 'null'
        async with sessions() as db:
            raw_row = (
                await db.execute(
                    text("SELECT pending_interrupt_json IS NULL, pending_interrupt_json FROM yp_run_step_snapshot WHERE id = :id"),
                    {"id": snap.id},
                )
            ).one()
            assert raw_row[0] in (1, True) and raw_row[1] is None

        # 失联接管：应沿 run.checkpoint_id 回队 QUEUED，而非因 JSON 'null' 失败
        async with sessions.begin() as db:
            assert await recover_orphaned_run(db, run.id, stale_seconds=30) is True
        async with sessions() as db:
            requeued = await db.get(AgentRun, run.id)
            assert requeued is not None
            assert requeued.state == RunState.QUEUED
            assert requeued.checkpoint_id == snap.id

        # 新 Worker 接管后从 snap.id 续跑并正常完成
        model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已完成资料总结。")])])
        done = await execute_text_run(sessions, run.id, model, settings=AppSettings())
        assert done.state == RunState.COMPLETED
        assert done.tool_call_count == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_recovery_strictly_follows_run_checkpoint_id_and_rejects_unknown_cursor_version(tmp_path: Path) -> None:
    """恢复只沿 run.checkpoint_id 推进（忽略未引用尾快照）；缺失快照或未知游标版本必须失败关闭并给出可诊断原因。"""
    engine = create_test_sqlite_engine(tmp_path / "stage1c-cursor.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        await _seed_user(sessions, 1)
        # 1) 忽略未被引用的尾快照
        async with sessions.begin() as db:
            await register_worker(db, "w-tail", max_concurrency=2)
            run = await create_run(db, 1, input_text="strict-pointer")
            claimed = await claim_run(db, run.id, worker_id="w-tail")
            attempt = attempt_from_run(claimed)
            snap1 = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="action",
                step_index=1,
                state=HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="strict-pointer")])],
                    cursor=StepCursor(phase=CursorPhase.BEFORE_MODEL).to_dict(),
                ),
                tenant_id=attempt.tenant_id,
            )
            await commit_run_step(db, attempt, snapshot_id=snap1.id, expected_prev_checkpoint_id=None)
            # 写入一个未提交到 AgentRun.checkpoint_id 的孤立尾快照
            _orphan_tail = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="action",
                step_index=2,
                state=HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="orphan-tail")])],
                    cursor=StepCursor(phase=CursorPhase.BEFORE_MODEL).to_dict(),
                ),
                tenant_id=attempt.tenant_id,
            )
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-tail").values(last_seen_at=now - timedelta(seconds=120)))

        async with sessions.begin() as db:
            assert await recover_orphaned_run(db, run.id, stale_seconds=30) is True
        async with sessions() as db:
            requeued = await db.get(AgentRun, run.id)
            assert requeued is not None
            assert requeued.state == RunState.QUEUED
            assert requeued.checkpoint_id == snap1.id

        # 2) 未知游标版本（version=99）必须停止推进，decode_step_cursor 抛出 UnsupportedCursorVersionError，恢复失败关闭为 checkpoint_error
        async with sessions.begin() as db:
            await register_worker(db, "w-future", max_concurrency=2)
            run_v99 = await create_run(db, 1, input_text="future-cursor")
            claimed_v99 = await claim_run(db, run_v99.id, worker_id="w-future")
            attempt_v99 = attempt_from_run(claimed_v99)
            snap_v99 = await save_step_snapshot(
                db,
                thread_id=run_v99.thread_id,
                run_id=run_v99.id,
                owner_id=1,
                node_name="action",
                step_index=1,
                state=HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="future-cursor")])],
                    cursor={"version": 99, "phase": "before_model"},
                ),
                tenant_id=attempt_v99.tenant_id,
            )
            await commit_run_step(db, attempt_v99, snapshot_id=snap_v99.id, expected_prev_checkpoint_id=None)
            await db.refresh(claimed_v99)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-future").values(last_seen_at=now - timedelta(seconds=120)))

            with pytest.raises(UnsupportedCursorVersionError) as exc_info:
                decode_step_cursor(snap_v99)
            assert exc_info.value.version == 99

            assert decide_orphan_recovery(claimed_v99, snap_v99, max_recovery_attempts=3) == ("fail", "checkpoint_error")
            assert decide_orphan_recovery(claimed_v99, None, max_recovery_attempts=3) == ("fail", "checkpoint_mismatch")

        async with sessions.begin() as db:
            assert await recover_orphaned_run(db, run_v99.id, stale_seconds=30) is True
        async with sessions() as db:
            failed = await db.get(AgentRun, run_v99.id)
            assert failed is not None
            assert failed.state == RunState.FAILED
            assert failed.failure_code == "checkpoint_error"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_tool_planned_unsafe_write_never_auto_retries_on_failover(tmp_path: Path) -> None:
    """TOOL_PLANNED 且 unsafe_write=True 的快照故障转移时绝不自动重放写工具，而是注入失败说明交由模型核实后再决定。"""
    engine = create_test_sqlite_engine(tmp_path / "stage1c-write-no-retry.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    write_exec_count = 0

    async def _write_tool(payload: str) -> str:
        nonlocal write_exec_count
        write_exec_count += 1
        return f"wrote:{payload}"

    async def _resolve_tools(*_args, **_kwargs):
        tool = make_test_tool(
            "send_webhook",
            _write_tool,
            description="发送外部写入",
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )
        return resolved_toolset([tool])

    try:
        await _seed_user(sessions, 1)
        async with sessions.begin() as db:
            await register_worker(db, "w-crash", max_concurrency=2)
            run = await create_run(db, 1, input_text="发送 webhook")
            claimed = await claim_run(db, run.id, worker_id="w-crash")
            attempt = attempt_from_run(claimed)
            planned_state = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="发送 webhook")]),
                    ModelResponse(parts=[ToolCallPart(tool_name="send_webhook", args={"payload": "p1"}, tool_call_id="call-w1")]),
                ],
                cursor=StepCursor(
                    version=STEP_CURSOR_VERSION,
                    phase=CursorPhase.TOOL_PLANNED,
                    pending_tool_calls=[{"call_id": "call-w1", "name": "send_webhook", "unsafe_write": True}],
                ).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=planned_state,
                tenant_id=attempt.tenant_id,
            )
            await commit_run_step(db, attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None, model_calls_delta=1)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-crash").values(last_seen_at=now - timedelta(seconds=120)))

        async with sessions.begin() as db:
            assert await recover_orphaned_run(db, run.id, stale_seconds=30) is True

        model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已收到故障转移说明，未重复执行写操作。")])])
        done = await execute_text_run(
            sessions,
            run.id,
            model,
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert done.state == RunState.COMPLETED
        assert write_exec_count == 0
        assert len(model.seen_messages) == 1
        # 注入的 ToolReturnPart 应包含 failover_recovery 标记
        tool_returns = [part for msg in model.seen_messages[0] if isinstance(msg, ModelRequest) for part in msg.parts if isinstance(part, ToolReturnPart)]
        assert len(tool_returns) == 1
        assert tool_returns[0].tool_call_id == "call-w1"
        assert (tool_returns[0].metadata or {}).get("failover_recovery") is True
    finally:
        await engine.dispose()
