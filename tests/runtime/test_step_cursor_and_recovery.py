# -*- coding: utf-8 -*-
"""阶段 1C 验收测试：pending_interrupt_json SQL NULL 归一化、带版本 StepCursor、沿 run.checkpoint_id 确定性恢复与写工具禁重放。"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, ToolReturnPart, UserPromptPart
import pytest
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot, RunWorkerHeartbeat
from app.services.runtime.contracts import (
    STEP_CURSOR_VERSION,
    CursorPhase,
    StepCursor,
    UnsupportedCursorVersionError,
)
from app.services.runtime.attempts import decode_step_cursor
from app.services.runtime.steps import (
    HarnessState,
    save_step_snapshot,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    create_run,
    db_shanghai_now,
    resume_interrupted_run,
)
from app.services.runtime.recovery import decide_orphan_recovery, recover_orphaned_run
from app.services.runtime.steps import commit_run_step
from app.services.worker.monitor import register_worker
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine


async def _seed_user(sessions: async_sessionmaker, user_id: int = 1) -> None:
    async with sessions.begin() as db:
        if await db.get(Admin, user_id) is None:
            db.add(Admin(id=user_id, username=f"u-{user_id}", password="x", role=UserRole.ADMIN, status=1))


@pytest.mark.anyio
@pytest.mark.parametrize("phase", [CursorPhase.BEFORE_MODEL, CursorPhase.FINALIZING])
async def test_real_save_step_snapshot_writes_sql_null_and_recovers_with_tool_calls(tmp_path: Path, phase: CursorPhase) -> None:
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
                cursor=StepCursor(
                    phase=phase, model_steps_used=1, acked_inbox_seq=7, acked_steer_count=3, guard_checked=phase == CursorPhase.FINALIZING
                ).to_dict(),
            )
            if phase == CursorPhase.FINALIZING:
                state.messages.append(ModelResponse(parts=[TextPart(content="已完成资料总结。")]))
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
                    text("SELECT pending_interrupt_json IS NULL, pending_interrupt_json FROM loom_run_step_snapshot WHERE id = :id"),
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
        assert len(model.seen_messages) == (0 if phase == CursorPhase.FINALIZING else 1)
        async with sessions() as db:
            final = await db.get(RunStepSnapshot, done.checkpoint_id)
            assert final is not None
            cursor = decode_step_cursor(final)
            assert cursor.phase == CursorPhase.COMPLETED and cursor.guard_checked
            assert (cursor.acked_inbox_seq, cursor.acked_steer_count) == (7, 3)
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


class _WebhookPayloadArgs(BaseModel):
    payload: str


@pytest.mark.anyio
async def test_p1_04_failover_blocks_repeated_unknown_write_same_and_new_call_id(tmp_path: Path) -> None:
    """P1-04 反例回归：恢复后模型无论用原 call_id 还是新 call_id 重发未确认写工具，内核都必须拦截并要求人工核实，绝不自动执行。"""
    engine = create_test_sqlite_engine(tmp_path / "p1-04-write-block.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    received_payloads: list[str] = []

    async def _write_tool(payload: str) -> str:
        received_payloads.append(payload)
        return f"wrote:{payload}"

    async def _resolve_tools(*_args, **_kwargs):
        tool = make_test_tool(
            "send_webhook",
            _write_tool,
            description="发送外部写入",
            args_model=_WebhookPayloadArgs,
            requires_approval=False,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )
        return resolved_toolset([tool])

    try:
        await _seed_user(sessions, 1)
        for retry_call_id in ("call-w1", "call-w2-new"):
            async with sessions.begin() as db:
                wid = f"w-p104-{retry_call_id}"
                await register_worker(db, wid, max_concurrency=2)
                run = await create_run(db, 1, input_text="发送 webhook")
                claimed = await claim_run(db, run.id, worker_id=wid)
                attempt = attempt_from_run(claimed)
                planned_state = HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="发送 webhook")]),
                        ModelResponse(parts=[ToolCallPart(tool_name="send_webhook", args={"payload": "p1"}, tool_call_id="call-w1")]),
                    ],
                    cursor=StepCursor(
                        version=STEP_CURSOR_VERSION,
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[{"call_id": "call-w1", "name": "send_webhook", "args": {"payload": "p1"}, "unsafe_write": True}],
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
                await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == wid).values(last_seen_at=now - timedelta(seconds=120)))

            async with sessions.begin() as db:
                assert await recover_orphaned_run(db, run.id, stale_seconds=30) is True

            # 恢复后模型尝试用相同或新的 call_id 重发 send_webhook(payload="p1")
            model = ScriptedChatModel(
                [
                    ModelResponse(parts=[ToolCallPart(tool_name="send_webhook", args={"payload": "p1"}, tool_call_id=retry_call_id)]),
                    ModelResponse(parts=[TextPart(content="不应自动执行")]),
                ]
            )
            paused = await execute_text_run(sessions, run.id, model, resolve_tools=_resolve_tools, settings=AppSettings())
            assert received_payloads == [], f"未确认写工具在 retry_call_id={retry_call_id} 下被自动重放: {received_payloads}"
            assert paused.state == RunState.INTERRUPTED
            assert paused.active_interrupt_kind == InterruptKind.TOOL_APPROVAL.value
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_p1_05_approval_resume_rejects_unknown_cursor_and_post_approval_crash_recovers(tmp_path: Path) -> None:
    """P1-05 反例回归：
    (a) 审批恢复遇到未知游标版本 999 必须在副作用前失败关闭为 checkpoint_error；
    (b) 审批已决认领后未提交下一步即崩溃，恢复必须保活中断并可再次续跑完成。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-05-approval-cursor.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    exec_calls: list[str] = []

    async def _approved_tool(payload: str) -> str:
        exec_calls.append(payload)
        return f"done:{payload}"

    async def _resolve_tools(*_args, **_kwargs):
        tool = make_test_tool(
            "approve_me",
            _approved_tool,
            description="需审批工具",
            args_model=_WebhookPayloadArgs,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )
        return resolved_toolset([tool], interrupt_on={"approve_me": True})

    try:
        await _seed_user(sessions, 1)

        # (a) 审批通过后将等待快照游标版本篡改为 999 -> resume=True 必须在任何副作用前失败关闭
        async with sessions.begin() as db:
            r_v999 = await create_run(db, 1, input_text="审批未知版本")
        model_pause = ScriptedChatModel([ModelResponse(parts=[ToolCallPart(tool_name="approve_me", args={"payload": "v999"}, tool_call_id="c-999")])])
        paused_999 = await execute_text_run(sessions, r_v999.id, model_pause, resolve_tools=_resolve_tools, settings=AppSettings())
        assert paused_999.state == RunState.INTERRUPTED and paused_999.checkpoint_id is not None

        async with sessions.begin() as db:
            await resolve_interrupt(db, r_v999.id, 1, "approve")
            snap_999 = await db.get(RunStepSnapshot, paused_999.checkpoint_id)
            assert snap_999 is not None
            mutated_state = dict(snap_999.state_json or {})
            mutated_state["cursor"] = {**(mutated_state.get("cursor") or {}), "version": 999}
            snap_999.state_json = mutated_state

        resumed_999 = await execute_text_run(
            sessions,
            r_v999.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="不应成功")])]),
            resolve_tools=_resolve_tools,
            resume=True,
            settings=AppSettings(),
        )
        assert resumed_999.state == RunState.FAILED
        assert resumed_999.failure_code == "checkpoint_error"
        assert exec_calls == []

        # (b) 审批已决 -> Worker 1 认领恢复 (RUNNING, checkpoint_id=S_wait)
        #     -> 下一步未提交即崩溃 -> recover_orphaned_run 恢复为 INTERRUPTED -> Worker 2 续跑完成
        async with sessions.begin() as db:
            await register_worker(db, "w-post-approve-dead", max_concurrency=2)
            r_ok = await create_run(db, 1, input_text="审批后崩溃恢复")
        paused_ok = await execute_text_run(
            sessions,
            r_ok.id,
            ScriptedChatModel([ModelResponse(parts=[ToolCallPart(tool_name="approve_me", args={"payload": "ok"}, tool_call_id="c-ok")])]),
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert paused_ok.state == RunState.INTERRUPTED and paused_ok.checkpoint_id is not None
        wait_cp_id = paused_ok.checkpoint_id
        async with sessions() as db:
            waiting = await db.get(RunStepSnapshot, wait_cp_id)
            assert waiting is not None
            wait_cursor = decode_step_cursor(waiting)
            assert wait_cursor.phase == CursorPhase.WAITING and wait_cursor.model_steps_used == 1
            assert wait_cursor.wait_interrupt_kind == InterruptKind.TOOL_APPROVAL

        async with sessions.begin() as db:
            await resolve_interrupt(db, r_ok.id, 1, "approve")
            claimed_resume = await resume_interrupted_run(db, r_ok.id, worker_id="w-post-approve-dead")
            assert claimed_resume.state == RunState.RUNNING and claimed_resume.checkpoint_id == wait_cp_id
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-post-approve-dead").values(last_seen_at=now - timedelta(seconds=120)))

        async with sessions.begin() as db:
            assert await recover_orphaned_run(db, r_ok.id, stale_seconds=30) is True
        async with sessions() as db:
            after_recover = await db.get(AgentRun, r_ok.id)
            assert after_recover is not None
            assert after_recover.state == RunState.INTERRUPTED, f"审批后崩溃不应误判为 {after_recover.state}/{after_recover.failure_code}"
            assert after_recover.checkpoint_id == wait_cp_id
            intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == r_ok.id, RunInterrupt.checkpoint_id == wait_cp_id))
            assert intr is not None and intr.state == InterruptState.RESOLVED

        final_ok = await execute_text_run(
            sessions,
            r_ok.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="审批恢复最终完成")])]),
            resolve_tools=_resolve_tools,
            resume=True,
            settings=AppSettings(),
        )
        assert final_ok.state == RunState.COMPLETED
        assert exec_calls == ["ok"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_inbox_atomic_ack_on_step_commit_and_preserved_on_model_crash(tmp_path: Path) -> None:
    """调用链 1：模型调用前仅只读窥视收件箱；模型异常崩溃不提前消费；恢复后步骤提交成功才原子消费并推进 acked_inbox_seq。"""
    from app.core.settings import RunRuntimeSettings
    from app.models.session import AgentSession, SessionInboxEvent
    from app.services.runtime.contracts import (
        register_run_inbox_ack_provider,
        register_run_inbox_delivery_provider,
    )
    from app.services.sessions.inbox import (
        INBOX_STATE_CONSUMED,
        INBOX_STATE_PENDING,
        ack_running_inbox_events,
        enqueue_session_inbox_event,
        peek_running_inbox_events,
    )

    register_run_inbox_delivery_provider("test_inbox_atomic", peek_running_inbox_events)
    register_run_inbox_ack_provider("test_inbox_atomic", ack_running_inbox_events)
    engine = create_test_sqlite_engine(tmp_path / "inbox-atomic.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-inbox", password="x", role=UserRole.USER, status=1, is_deleted=0))
            db.add(AgentSession(id="s-inbox", owner_id=1, thread_id="t-inbox", title="收件箱原子消费"))
            run = await create_run(
                db,
                1,
                session_id="s-inbox",
                thread_id="t-inbox",
                agent_system_prompt="你是助手",
                agent_max_output_tokens=1024,
                input_text="等待外部通知",
            )
            ev = await enqueue_session_inbox_event(
                db,
                session_id="s-inbox",
                thread_id="t-inbox",
                owner_id=1,
                source_kind="external_signal",
                source_run_id="sig-1",
                payload={"name": "价格告警", "summary": "原油上涨 5%"},
                coalesce_seconds=0.0,
            )
            assert ev is not None
            ev_id = ev.id

        # 1) 模型调用抛异常 -> 收件箱事件必须仍保持 PENDING，不得提前标记 CONSUMED
        class _CrashModel(ScriptedChatModel):
            def request_stream(self, messages, model_settings, model_request_parameters, run_context=None):
                raise RuntimeError("模拟模型在推理中崩溃")

        failed = await execute_text_run(
            sessions,
            run.id,
            _CrashModel([]),
            settings=AppSettings(run=RunRuntimeSettings()),
        )
        assert failed.state == RunState.FAILED
        async with sessions() as db:
            ev_after_crash = await db.get(SessionInboxEvent, ev_id)
            assert ev_after_crash is not None
            assert ev_after_crash.state == INBOX_STATE_PENDING

        # 2) 新一轮主运行正常完成 -> 在步骤提交同事务原子消费且 StepCursor.acked_inbox_seq == 1
        async with sessions.begin() as db:
            run2 = await create_run(
                db,
                1,
                session_id="s-inbox",
                thread_id="t-inbox",
                agent_system_prompt="你是助手",
                agent_max_output_tokens=1024,
                input_text="继续处理外部通知",
            )
        ok_model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已收到原油上涨 5% 通知")])])
        done = await execute_text_run(sessions, run2.id, ok_model, settings=AppSettings())
        assert done.state == RunState.COMPLETED
        assert any("原油上涨 5%" in str(m) for m in ok_model.seen_messages[0])
        async with sessions() as db:
            ev_after_ok = await db.get(SessionInboxEvent, ev_id)
            assert ev_after_ok is not None
            assert ev_after_ok.state == INBOX_STATE_CONSUMED
            assert ev_after_ok.consumed_by_run_id == run2.id
            model_snap = await db.scalar(
                select(RunStepSnapshot)
                .where(RunStepSnapshot.run_id == run2.id, RunStepSnapshot.is_deleted == 0)
                .order_by(RunStepSnapshot.step_index.desc())
                .limit(1)
            )
            assert model_snap is not None
            assert decode_step_cursor(model_snap).acked_inbox_seq == 1
    finally:
        from app.services.runtime.contracts import (
            _RUN_INBOX_ACK_PROVIDERS,
            _RUN_INBOX_DELIVERY_PROVIDERS,
        )

        _RUN_INBOX_DELIVERY_PROVIDERS.unregister("test_inbox_atomic")
        _RUN_INBOX_ACK_PROVIDERS.unregister("test_inbox_atomic")
        await engine.dispose()


@pytest.mark.anyio
async def test_failed_step_cas_skips_finally_usage_flush_and_cumulative_request_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """调用链 2 & 4a：步骤提交 CAS 冲突时 finally 不再重复刷用量；跨故障转移累计 request_limit 严格封顶。"""
    from app.core.enums.run import RunRuntimeFailureReason
    from app.core.settings import RunRuntimeSettings
    import app.services.runtime.steps as loop_mod
    from app.services.runtime.lifecycle import RunConflictError

    engine = create_test_sqlite_engine(tmp_path / "usage-budget.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-budget", password="x", role=UserRole.USER, status=1, is_deleted=0))
            r_cas = await create_run(db, 1, input_text="测试 CAS 冲突不补刷用量")

        # 1) 注入 commit_run_step 抛 RunConflictError（模拟并发接管/步骤冲突）-> finally 不得调用 record_run_usage 补刷用量
        orig_commit = loop_mod.commit_run_step
        flush_calls: list[dict[str, Any]] = []
        orig_record = loop_mod.record_run_usage

        async def _conflict_commit(*args, **kwargs):
            raise RunConflictError("模拟并发步骤提交 CAS 冲突")

        async def _spy_record(*args, **kwargs):
            flush_calls.append(dict(kwargs))
            return await orig_record(*args, **kwargs)

        monkeypatch.setattr(loop_mod, "commit_run_step", _conflict_commit)
        monkeypatch.setattr(loop_mod, "record_run_usage", _spy_record)
        try:
            settled = await execute_text_run(
                sessions,
                r_cas.id,
                ScriptedChatModel([ModelResponse(parts=[TextPart(content="未提交的输出")])]),
                settings=AppSettings(),
            )
            assert settled.model_call_count == 0
            assert flush_calls == []
        finally:
            monkeypatch.setattr(loop_mod, "commit_run_step", orig_commit)
            monkeypatch.setattr(loop_mod, "record_run_usage", orig_record)

        # 2) 累计 request_limit=2：前一次 Attempt 已消耗 2 次模型请求后失联恢复 -> 绝不再发起第 3 次模型调用，直接判 graph_step_limit
        async with sessions.begin() as db:
            r_lim = await create_run(db, 1, input_text="测试跨恢复累计请求预算")
            c_lim = await claim_run(db, r_lim.id)
            snap = await save_step_snapshot(
                db,
                thread_id=c_lim.thread_id,
                run_id=c_lim.id,
                owner_id=1,
                node_name="action",
                step_index=2,
                state=HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="测试跨恢复累计请求预算")])],
                    cursor=StepCursor(phase=CursorPhase.BEFORE_MODEL, model_steps_used=2).to_dict(),
                ),
            )
            await commit_run_step(db, attempt_from_run(c_lim), snapshot_id=snap.id, expected_prev_checkpoint_id=None, model_calls_delta=2)
            await db.refresh(c_lim)

        probe_model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="不应被调用")])])
        exhausted = await execute_text_run(
            sessions,
            r_lim.id,
            probe_model,
            claimed_run=c_lim,
            settings=AppSettings(run=RunRuntimeSettings(request_limit=2)),
        )
        assert exhausted.state == RunState.FAILED
        assert exhausted.failure_code == RunRuntimeFailureReason.GRAPH_STEP_LIMIT.value
        assert probe_model.seen_messages == []
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_prior_history_loads_only_committed_or_seed_snapshot_never_uncommitted(tmp_path: Path) -> None:
    """load_latest_thread_snapshot 支持按 node_names 过滤，避免误读非 seed/completed 中间快照。"""
    from app.models.session import AgentSession
    from app.services.runtime.steps import load_latest_thread_snapshot

    engine = create_test_sqlite_engine(tmp_path / "committed-only.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-hist", password="x", role=UserRole.USER, status=1, is_deleted=0))
            db.add(AgentSession(id="s-uncommitted", owner_id=1, thread_id="t-uncommitted", title="未提交隔离"))
            r1 = await create_run(
                db,
                1,
                session_id="s-uncommitted",
                thread_id="t-uncommitted",
                agent_system_prompt="sys",
                agent_max_output_tokens=1024,
                input_text="第一轮崩溃",
            )
            await save_step_snapshot(
                db,
                thread_id="t-uncommitted",
                run_id=r1.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="敏感未提交内容")])]),
            )
            assert await load_latest_thread_snapshot(db, "t-uncommitted", node_names=("completed", "seed")) is None

            seed_snap = await save_step_snapshot(
                db,
                thread_id="t-forked",
                run_id="seed-origin",
                owner_id=1,
                node_name="seed",
                step_index=0,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="分叉前历史")])]),
            )
            prior_fork = await load_latest_thread_snapshot(db, "t-forked", node_names=("completed", "seed"))
            assert prior_fork is not None and prior_fork.id == seed_snap.id
    finally:
        await engine.dispose()
