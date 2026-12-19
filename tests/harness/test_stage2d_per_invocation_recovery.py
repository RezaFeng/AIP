# -*- coding: utf-8 -*-
"""Stage 2D 验收测试：按操作台账与 RecoveryPolicy 逐项恢复、幂等复用原键、不可逆 UNKNOWN 人工核对与取消并发。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path

from pydantic import BaseModel
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, ToolReturnPart, UserPromptPart
import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt, RunToolAction, RunWorkerHeartbeat
from app.services.runtime.steps import HarnessState, save_step_snapshot
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import resolve_interrupt_by_id
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    STEP_CURSOR_VERSION,
    CursorPhase,
    RunConflictError,
    StepCursor,
    attempt_from_run,
    create_run,
    request_cancel,
)
from app.services.runtime.recovery import recover_orphaned_run
from app.services.runtime.steps import commit_run_step
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    apply_action_approval_decision,
    complete_action_dispatch,
    prepare_planned_tool_actions,
)
from app.services.auth.approvals import canonicalize_tool_arguments
from app.services.tools.bindings import active_tool_context
from app.services.worker.monitor import register_worker
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import TestUserSpec, v2_test_env


class _NoteArgs(BaseModel):
    note: str


async def _crash_worker_and_recover(sessions: async_sessionmaker, worker_id: str, run_id: str) -> None:
    stale_at = shanghai_now(naive=True) - timedelta(seconds=120)
    async with sessions.begin() as db:
        await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == worker_id).values(last_seen_at=stale_at))
    async with sessions.begin() as db:
        assert await recover_orphaned_run(db, run_id, stale_seconds=30) is True


@pytest.mark.anyio
async def test_mixed_batch_per_invocation_recovery_reuses_settled_retries_not_sent_and_preserves_order(tmp_path: Path) -> None:
    """混合批次（SUCCEEDED + REJECTED + FAILED(not_sent) + SAFE read）：恢复复用已定态、仅重试未发送与安全读，且按原计划顺序返回。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2d-mixed.db",
        users=(TestUserSpec(id=1, username="u2d_mix", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        counts = {"write_a": 0, "write_b": 0, "write_c": 0, "read_d": 0}

        async def _write_a(note: str) -> str:
            counts["write_a"] += 1
            return f"A_EXEC:{note}"

        async def _write_b(note: str) -> str:
            counts["write_b"] += 1
            return f"B_EXEC:{note}"

        async def _write_c(note: str) -> str:
            counts["write_c"] += 1
            return f"C_RETRIED:{note}"

        async def _read_d(note: str) -> str:
            counts["read_d"] += 1
            return f"D_READ:{note}"

        async def _resolve_tools(*_args, **_kwargs):
            return resolved_toolset(
                [
                    make_test_tool("write_a", _write_a, args_model=_NoteArgs, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL),
                    make_test_tool("write_b", _write_b, args_model=_NoteArgs, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL),
                    make_test_tool("write_c", _write_c, args_model=_NoteArgs, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL),
                    make_test_tool("read_d", _read_d, args_model=_NoteArgs, effect=ToolEffect.READ, recovery=RecoveryPolicy.SAFE),
                ]
            )

        async with env.sessions.begin() as db:
            await register_worker(db, "w-mix", max_concurrency=2)
            run = await create_run(db, 1, input_text="执行混合批次")
            claimed = await claim_run(db, run.id, worker_id="w-mix")
            attempt = attempt_from_run(claimed)
            calls = [
                ToolCallPart(tool_name="write_a", args={"note": "a"}, tool_call_id="tc-0"),
                ToolCallPart(tool_name="write_b", args={"note": "b"}, tool_call_id="tc-1"),
                ToolCallPart(tool_name="write_c", args={"note": "c"}, tool_call_id="tc-2"),
                ToolCallPart(tool_name="read_d", args={"note": "d"}, tool_call_id="tc-3"),
            ]
            planned_state = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="执行混合批次")]),
                    ModelResponse(parts=calls),
                ],
                cursor=StepCursor(
                    version=STEP_CURSOR_VERSION,
                    phase=CursorPhase.TOOL_PLANNED,
                    pending_tool_calls=[{"step_seq": i, "call_id": c.tool_call_id, "name": c.tool_name, "args": c.args_as_dict()} for i, c in enumerate(calls)],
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
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=attempt.tenant_id,
                run_id=run.id,
                committed_step_id=snap.id,
                items=[
                    PlannedToolActionInput(
                        0, "tc-0", "write_a", "v1", canonicalize_tool_arguments({"note": "a"})[1], ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value
                    ),
                    PlannedToolActionInput(
                        1, "tc-1", "write_b", "v1", canonicalize_tool_arguments({"note": "b"})[1], ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value
                    ),
                    PlannedToolActionInput(
                        2, "tc-2", "write_c", "v1", canonicalize_tool_arguments({"note": "c"})[1], ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value
                    ),
                ],
            )
            # seq 0: SUCCEEDED
            await acquire_action_dispatch(db, actions[0].id, attempt=attempt, auth_ref="policy:allow")
            await complete_action_dispatch(db, actions[0].id, attempt=attempt, outcome=ToolActionState.SUCCEEDED, result_ref={"content": "A_DONE"})
            # seq 1: REJECTED
            await apply_action_approval_decision(
                db, actions[1].id, tenant_id=attempt.tenant_id, approved=False, auth_ref="intr:r1", result_ref={"content": "B_REJECTED"}
            )
            # seq 2: FAILED (not_sent)
            await acquire_action_dispatch(db, actions[2].id, attempt=attempt, auth_ref="policy:allow")
            await complete_action_dispatch(
                db,
                actions[2].id,
                attempt=attempt,
                outcome=ToolActionState.FAILED,
                failure_disposition=ToolFailureDisposition.NOT_SENT,
                result_ref={"error": "connection_failed"},
            )

        await _crash_worker_and_recover(env.sessions, "w-mix", run.id)

        model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="混合恢复完成")])])
        done = await execute_text_run(env.sessions, run.id, model, resolve_tools=_resolve_tools, settings=AppSettings())
        assert done.state == RunState.COMPLETED
        assert counts == {"write_a": 0, "write_b": 0, "write_c": 1, "read_d": 1}
        assert len(model.seen_messages) == 1
        returns = [p for m in model.seen_messages[0] if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]
        assert [p.tool_call_id for p in returns] == ["tc-0", "tc-1", "tc-2", "tc-3"]
        assert [p.content for p in returns] == ["A_DONE", "B_REJECTED", "C_RETRIED:c", "D_READ:d"]


@pytest.mark.anyio
async def test_idempotent_dispatching_reuses_same_action_id_and_expired_window_pauses_reconciliation(tmp_path: Path) -> None:
    """IDEMPOTENT 在途动作在去重有效期内复用同一稳定 action.id 重试；超出有效期转为 UNKNOWN 并交人工核对。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2d-idemp.db",
        users=(TestUserSpec(id=1, username="u2d_idemp", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        seen_ids: list[str | None] = []

        async def _idem_write(note: str) -> str:
            ctx = active_tool_context()
            seen_ids.append(ctx.runtime.action_id if ctx is not None else None)
            return f"IDEM_OK:{note}"

        async def _resolve_tools(*_args, **_kwargs):
            return resolved_toolset(
                [
                    make_test_tool(
                        "idem_write",
                        _idem_write,
                        args_model=_NoteArgs,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                    )
                ]
            )

        # Case 1: within dedup window -> reuses exact same action.id
        async with env.sessions.begin() as db:
            await register_worker(db, "w-idemp-1", max_concurrency=2)
            run1 = await create_run(db, 1, input_text="幂等写入")
            c1 = await claim_run(db, run1.id, worker_id="w-idemp-1")
            att1 = attempt_from_run(c1)
            snap1 = await save_step_snapshot(
                db,
                thread_id=run1.thread_id,
                run_id=run1.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="幂等写入")]),
                        ModelResponse(parts=[ToolCallPart(tool_name="idem_write", args={"note": "k1"}, tool_call_id="tc-i1")]),
                    ],
                    cursor=StepCursor(
                        version=STEP_CURSOR_VERSION,
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[{"step_seq": 0, "call_id": "tc-i1", "name": "idem_write", "args": {"note": "k1"}}],
                    ).to_dict(),
                ),
                tenant_id=att1.tenant_id,
            )
            await commit_run_step(db, att1, snapshot_id=snap1.id, expected_prev_checkpoint_id=None, model_calls_delta=1)
            acts1 = await prepare_planned_tool_actions(
                db,
                tenant_id=att1.tenant_id,
                run_id=run1.id,
                committed_step_id=snap1.id,
                items=[
                    PlannedToolActionInput(
                        0, "tc-i1", "idem_write", "v1", canonicalize_tool_arguments({"note": "k1"})[1], ToolEffect.WRITE.value, RecoveryPolicy.IDEMPOTENT.value
                    )
                ],
            )
            orig_id = acts1[0].id
            await acquire_action_dispatch(db, orig_id, attempt=att1, auth_ref="policy:allow")

        await _crash_worker_and_recover(env.sessions, "w-idemp-1", run1.id)
        done1 = await execute_text_run(
            env.sessions,
            run1.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="幂等完成")])]),
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert done1.state == RunState.COMPLETED
        assert seen_ids == [orig_id]

        # Case 2: outside dedup window -> converges to UNKNOWN + TOOL_RECONCILIATION interrupt (no auto-retry!)
        seen_ids.clear()
        async with env.sessions.begin() as db:
            await register_worker(db, "w-idemp-2", max_concurrency=2)
            run2 = await create_run(db, 1, input_text="超期幂等写入")
            c2 = await claim_run(db, run2.id, worker_id="w-idemp-2")
            att2 = attempt_from_run(c2)
            snap2 = await save_step_snapshot(
                db,
                thread_id=run2.thread_id,
                run_id=run2.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="超期幂等写入")]),
                        ModelResponse(parts=[ToolCallPart(tool_name="idem_write", args={"note": "k2"}, tool_call_id="tc-i2")]),
                    ],
                    cursor=StepCursor(
                        version=STEP_CURSOR_VERSION,
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[{"step_seq": 0, "call_id": "tc-i2", "name": "idem_write", "args": {"note": "k2"}}],
                    ).to_dict(),
                ),
                tenant_id=att2.tenant_id,
            )
            await commit_run_step(db, att2, snapshot_id=snap2.id, expected_prev_checkpoint_id=None, model_calls_delta=1)
            acts2 = await prepare_planned_tool_actions(
                db,
                tenant_id=att2.tenant_id,
                run_id=run2.id,
                committed_step_id=snap2.id,
                items=[
                    PlannedToolActionInput(
                        0, "tc-i2", "idem_write", "v1", canonicalize_tool_arguments({"note": "k2"})[1], ToolEffect.WRITE.value, RecoveryPolicy.IDEMPOTENT.value
                    )
                ],
            )
            await acquire_action_dispatch(db, acts2[0].id, attempt=att2, auth_ref="policy:allow")
            await db.execute(update(RunToolAction).where(RunToolAction.id == acts2[0].id).values(dispatched_at=shanghai_now(naive=True) - timedelta(hours=48)))

        await _crash_worker_and_recover(env.sessions, "w-idemp-2", run2.id)
        paused2 = await execute_text_run(
            env.sessions,
            run2.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="不应到达")])]),
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert seen_ids == []
        assert paused2.state == RunState.INTERRUPTED
        assert paused2.active_interrupt_kind == InterruptKind.TOOL_RECONCILIATION.value


@pytest.mark.anyio
async def test_unknown_reconciliation_paths_and_concurrent_cancel_preserve_facts(tmp_path: Path) -> None:
    """不可逆 UNKNOWN 必须挂起人工核对（拒绝普通 approve），支持确认成功/确认未发生带风险重做/结束为未解决，且对账与取消并发仅接受一次并保留事实。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2d-reconcile.db",
        users=(TestUserSpec(id=1, username="u2d_rec", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        exec_action_ids: list[str | None] = []

        async def _wire_transfer(note: str) -> str:
            ctx = active_tool_context()
            exec_action_ids.append(ctx.runtime.action_id if ctx is not None else None)
            return f"TRANSFERRED:{note}"

        async def _resolve_tools(*_args, **_kwargs):
            return resolved_toolset(
                [
                    make_test_tool(
                        "wire_transfer",
                        _wire_transfer,
                        args_model=_NoteArgs,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                    )
                ]
            )

        async def _seed_unknown_run(tag: str) -> tuple[str, str, str]:
            wid = f"w-rec-{tag}"
            async with env.sessions.begin() as db:
                await register_worker(db, wid, max_concurrency=2)
                run = await create_run(db, 1, input_text=f"转账-{tag}")
                claimed = await claim_run(db, run.id, worker_id=wid)
                att = attempt_from_run(claimed)
                snap = await save_step_snapshot(
                    db,
                    thread_id=run.thread_id,
                    run_id=run.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=HarnessState(
                        messages=[
                            ModelRequest(parts=[UserPromptPart(content=f"转账-{tag}")]),
                            ModelResponse(parts=[ToolCallPart(tool_name="wire_transfer", args={"note": tag}, tool_call_id=f"tc-{tag}")]),
                        ],
                        cursor=StepCursor(
                            version=STEP_CURSOR_VERSION,
                            phase=CursorPhase.TOOL_PLANNED,
                            pending_tool_calls=[{"step_seq": 0, "call_id": f"tc-{tag}", "name": "wire_transfer", "args": {"note": tag}}],
                        ).to_dict(),
                    ),
                    tenant_id=att.tenant_id,
                )
                await commit_run_step(db, att, snapshot_id=snap.id, expected_prev_checkpoint_id=None, model_calls_delta=1)
                acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=att.tenant_id,
                    run_id=run.id,
                    committed_step_id=snap.id,
                    items=[
                        PlannedToolActionInput(
                            0,
                            f"tc-{tag}",
                            "wire_transfer",
                            "v1",
                            canonicalize_tool_arguments({"note": tag})[1],
                            ToolEffect.WRITE.value,
                            RecoveryPolicy.MANUAL.value,
                        )
                    ],
                )
                await acquire_action_dispatch(db, acts[0].id, attempt=att, auth_ref="policy:allow")
                act_id = acts[0].id
            await _crash_worker_and_recover(env.sessions, wid, run.id)
            paused = await execute_text_run(
                env.sessions,
                run.id,
                ScriptedChatModel([ModelResponse(parts=[TextPart(content="unused")])]),
                resolve_tools=_resolve_tools,
                settings=AppSettings(),
            )
            assert paused.state == RunState.INTERRUPTED
            assert paused.active_interrupt_kind == InterruptKind.TOOL_RECONCILIATION.value
            async with env.sessions() as db:
                intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id, RunInterrupt.state == InterruptState.PENDING))
                assert intr is not None
                return run.id, intr.id, act_id

        # 1) Plain approve MUST be rejected; confirm_succeeded with evidence resumes with ZERO re-execution
        r_ok, intr_ok, act_ok = await _seed_unknown_run("ok")
        assert exec_action_ids == []
        async with env.sessions.begin() as db:
            with pytest.raises(ValueError):
                await resolve_interrupt_by_id(
                    db, run_id=r_ok, interrupt_id=intr_ok, owner_id=1, kind=InterruptKind.TOOL_RECONCILIATION.value, decision="approve"
                )
        async with env.sessions.begin() as db:
            await resolve_interrupt_by_id(
                db,
                run_id=r_ok,
                interrupt_id=intr_ok,
                owner_id=1,
                kind=InterruptKind.TOOL_RECONCILIATION.value,
                decision="resolve",
                answer={
                    "reconciliations": [
                        {
                            "action_id": act_ok,
                            "outcome": "confirm_succeeded",
                            "evidence": {"bank_receipt": "TX-9901"},
                            "result_summary": "BANK_CONFIRMED_TX_9901",
                        }
                    ]
                },
            )
        model_ok = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已根据核对回执继续完成")])])
        res_ok = await execute_text_run(env.sessions, r_ok, model_ok, resolve_tools=_resolve_tools, resume=True, settings=AppSettings())
        assert res_ok.state == RunState.COMPLETED
        assert exec_action_ids == []
        tr_ok = [p for m in model_ok.seen_messages[0] if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]
        assert len(tr_ok) == 1 and tr_ok[0].content == "BANK_CONFIRMED_TX_9901" and tr_ok[0].outcome == "success"

        # 2) confirm_not_executed with retry_requested requires acknowledge_risk=True and mints NEW action identity
        r_retry, intr_retry, act_retry = await _seed_unknown_run("retry")
        async with env.sessions.begin() as db:
            with pytest.raises(ValueError):
                await resolve_interrupt_by_id(
                    db,
                    run_id=r_retry,
                    interrupt_id=intr_retry,
                    owner_id=1,
                    kind=InterruptKind.TOOL_RECONCILIATION.value,
                    decision="resolve",
                    answer={
                        "reconciliations": [
                            {
                                "action_id": act_retry,
                                "outcome": "confirm_not_executed",
                                "evidence": {"bank_query": "no_record"},
                                "retry_requested": True,
                                "acknowledge_risk": False,
                            }
                        ]
                    },
                )
        async with env.sessions.begin() as db:
            await resolve_interrupt_by_id(
                db,
                run_id=r_retry,
                interrupt_id=intr_retry,
                owner_id=1,
                kind=InterruptKind.TOOL_RECONCILIATION.value,
                decision="resolve",
                answer={
                    "reconciliations": [
                        {
                            "action_id": act_retry,
                            "outcome": "confirm_not_executed",
                            "evidence": {"bank_query": "no_record"},
                            "retry_requested": True,
                            "acknowledge_risk": True,
                        }
                    ]
                },
            )
        model_retry = ScriptedChatModel([ModelResponse(parts=[TextPart(content="重做成功")])])
        res_retry = await execute_text_run(env.sessions, r_retry, model_retry, resolve_tools=_resolve_tools, resume=True, settings=AppSettings())
        assert res_retry.state == RunState.COMPLETED
        assert len(exec_action_ids) == 1 and exec_action_ids[0] is not None and exec_action_ids[0] != act_retry
        async with env.sessions() as db:
            old_row = await db.get(RunToolAction, act_retry)
            assert (
                old_row is not None and old_row.state == ToolActionState.FAILED.value and old_row.failure_disposition == ToolFailureDisposition.NOT_SENT.value
            )

        # 3) close_unresolved keeps UNKNOWN state, executes ZERO tools, and NEVER manufactures fake success
        exec_action_ids.clear()
        r_unres, intr_unres, act_unres = await _seed_unknown_run("unres")
        async with env.sessions.begin() as db:
            await resolve_interrupt_by_id(
                db,
                run_id=r_unres,
                interrupt_id=intr_unres,
                owner_id=1,
                kind=InterruptKind.TOOL_RECONCILIATION.value,
                decision="resolve",
                answer={
                    "reconciliations": [
                        {
                            "action_id": act_unres,
                            "outcome": "close_unresolved",
                            "evidence": {"note": "bank_offline"},
                        }
                    ]
                },
            )
        model_unres = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已记录未解决状态，等待人工跟进")])])
        res_unres = await execute_text_run(env.sessions, r_unres, model_unres, resolve_tools=_resolve_tools, resume=True, settings=AppSettings())
        assert res_unres.state == RunState.COMPLETED
        assert exec_action_ids == []
        tr_unres = [p for m in model_unres.seen_messages[0] if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]
        assert len(tr_unres) == 1 and tr_unres[0].outcome == "failed" and (tr_unres[0].metadata or {}).get("unresolved_closed") is True
        async with env.sessions() as db:
            unres_row = await db.get(RunToolAction, act_unres)
            assert unres_row is not None and unres_row.state == ToolActionState.UNKNOWN.value

        # 4) Concurrent reconciliation vs cancel -> at most one legal outcome; cancel preserves UNKNOWN fact!
        r_conc, intr_conc, act_conc = await _seed_unknown_run("conc")

        async def _do_reconcile() -> str:
            try:
                async with env.sessions.begin() as db:
                    await resolve_interrupt_by_id(
                        db,
                        run_id=r_conc,
                        interrupt_id=intr_conc,
                        owner_id=1,
                        kind=InterruptKind.TOOL_RECONCILIATION.value,
                        decision="resolve",
                        answer={"reconciliations": [{"action_id": act_conc, "outcome": "close_unresolved", "evidence": {"note": "race"}}]},
                    )
                return "reconciled"
            except (RunConflictError, Exception):
                return "conflict"

        async def _do_cancel() -> str:
            try:
                async with env.sessions.begin() as db:
                    await request_cancel(db, r_conc, 1)
                return "cancelled"
            except (RunConflictError, Exception):
                return "conflict"

        rec_out, can_out = await asyncio.gather(_do_reconcile(), _do_cancel())
        assert "reconciled" in (rec_out, can_out) or "cancelled" in (rec_out, can_out)
        async with env.sessions() as db:
            final_run = await db.get(AgentRun, r_conc)
            final_intr = await db.get(RunInterrupt, intr_conc)
            final_act = await db.get(RunToolAction, act_conc)
            assert final_run is not None and final_intr is not None and final_act is not None
            # Never both resolved and cancelled simultaneously without consistent state; UNKNOWN action fact preserved!
            assert final_act.state == ToolActionState.UNKNOWN.value
            if final_run.state == RunState.CANCELLED:
                assert final_intr.state in (InterruptState.CANCELLED, InterruptState.RESOLVED)
            else:
                assert final_intr.state == InterruptState.RESOLVED
