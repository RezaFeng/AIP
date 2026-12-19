# -*- coding: utf-8 -*-
"""纯领域恢复决策矩阵 decide_recovery、不可变 FinalResult 与 AgentRun 唯一写入口单测。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunExecutionMode,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    bind_terminal_closed_checkpoint,
    create_run,
    RunConflictError,
)
from app.services.runtime.supervision import (
    bind_run_delivery_target,
    cancel_session_runs_batch,
    set_run_execution_mode,
    soft_delete_runs_batch,
    transfer_supervised_runs_on_handoff,
    update_run_wait_dependencies,
)
from app.services.runtime.recovery import (
    CancellationState,
    CursorPhase,
    ExecutionOwnershipState,
    FinalResult,
    InvocationRecoveryState,
    RecoveryAction,
    RetryBudget,
    StepCursor,
    decide_recovery,
)
from tests.support.v2 import create_test_sqlite_engine


def test_decide_recovery_full_matrix() -> None:
    """零 DB / 零模型验证 decide_recovery 7 类恢复动作全矩阵。"""
    base_own = ExecutionOwnershipState(
        has_checkpoint=True,
        checkpoint_id="cp-1",
        snapshot_matches_run=True,
        cursor_valid=True,
        worker_alive=False,
        lease_expired=True,
    )
    ok_budget = RetryBudget(recovery_attempt=0, max_recovery_attempts=3)
    no_cancel = CancellationState()

    # 1. CANCEL: 已取消 / 取消中 / 取消宽限超期
    dec = decide_recovery(RunState.CANCELLED, None, (), base_own, no_cancel, ok_budget)
    assert dec.action == RecoveryAction.CANCEL

    dec = decide_recovery(
        RunState.CANCEL_REQUESTED,
        StepCursor(phase=CursorPhase.BEFORE_MODEL),
        (),
        base_own,
        CancellationState(cancel_requested=True, cancel_deadline_expired=True),
        ok_budget,
    )
    assert dec.action == RecoveryAction.CANCEL
    assert dec.failure_code == "cancel_timeout"

    # 2. FAIL: 终态 / 原执行器仍存活 / 重试耗尽 / 检查点失配 / 游标损坏 / TERMINAL 游标 / 悬空中断失配
    assert decide_recovery(RunState.COMPLETED, None, (), base_own, no_cancel, ok_budget).action == RecoveryAction.FAIL

    alive_own = ExecutionOwnershipState(has_checkpoint=True, checkpoint_id="cp-1", worker_alive=True, lease_expired=False)
    dec = decide_recovery(RunState.RUNNING, StepCursor(phase=CursorPhase.BEFORE_MODEL), (), alive_own, no_cancel, ok_budget)
    assert dec.action == RecoveryAction.FAIL and dec.reason == "ownership_active"

    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.BEFORE_MODEL),
        (),
        base_own,
        no_cancel,
        RetryBudget(recovery_attempt=3, max_recovery_attempts=3),
    )
    assert dec.action == RecoveryAction.FAIL and dec.failure_code == "lease_expired"

    dec = decide_recovery(
        RunState.RUNNING,
        None,
        (),
        ExecutionOwnershipState(has_checkpoint=True, checkpoint_id="cp-bad", snapshot_matches_run=False),
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.FAIL and dec.failure_code == "checkpoint_mismatch"

    dec = decide_recovery(
        RunState.RUNNING,
        None,
        (),
        ExecutionOwnershipState(has_checkpoint=True, checkpoint_id="cp-v99", cursor_valid=False, cursor_error_code="checkpoint_error"),
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.FAIL and dec.failure_code == "checkpoint_error"

    dec = decide_recovery(RunState.RUNNING, StepCursor(phase=CursorPhase.TERMINAL), (), base_own, no_cancel, ok_budget)
    assert dec.action == RecoveryAction.FAIL and dec.failure_code == "lease_expired"

    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.WAITING),
        (),
        ExecutionOwnershipState(has_checkpoint=True, checkpoint_id="cp-1", has_pending_interrupt=True, interrupt_matches_checkpoint=False),
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.FAIL and dec.failure_code == "checkpoint_mismatch"

    # 3. WAIT_FOR_APPROVAL: 待审批中断 / WAITING_APPROVAL 工具台账
    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.WAITING, wait_interrupt_kind=InterruptKind.TOOL_APPROVAL.value),
        (),
        ExecutionOwnershipState(
            has_checkpoint=True,
            checkpoint_id="cp-1",
            has_pending_interrupt=True,
            interrupt_matches_checkpoint=True,
            interrupt_state=InterruptState.PENDING,
            interrupt_kind=InterruptKind.TOOL_APPROVAL,
        ),
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.WAIT_FOR_APPROVAL and dec.checkpoint_id == "cp-1"

    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.TOOL_PLANNED),
        [InvocationRecoveryState(action_id="a-wait", state=ToolActionState.WAITING_APPROVAL, effect=ToolEffect.WRITE)],
        base_own,
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.WAIT_FOR_APPROVAL

    # 4. RESUME: 已决议中断 / 全部计划工具已定态
    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.WAITING),
        (),
        ExecutionOwnershipState(
            has_checkpoint=True,
            checkpoint_id="cp-1",
            has_pending_interrupt=True,
            interrupt_matches_checkpoint=True,
            interrupt_state=InterruptState.RESOLVED,
        ),
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.RESUME and dec.reason == "interrupt_resolved_restore"

    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.TOOL_PLANNED),
        [
            InvocationRecoveryState(action_id="a1", state=ToolActionState.SUCCEEDED),
            InvocationRecoveryState(action_id="a2", state=ToolActionState.REJECTED),
            InvocationRecoveryState(
                action_id="a3",
                state=ToolActionState.FAILED,
                failure_disposition=ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE,
            ),
            InvocationRecoveryState(action_id="a4", state=ToolActionState.UNKNOWN, reconciled_closed=True),
        ],
        base_own,
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.RESUME
    assert dec.settled_action_ids == ("a1", "a2", "a3", "a4")

    # 5. RETRY_STEP: 无检查点 / BEFORE_MODEL / PREPARED & AUTHORIZED & 窗口内幂等 DISPATCHING
    dec = decide_recovery(
        RunState.RUNNING,
        None,
        (),
        ExecutionOwnershipState(has_checkpoint=False, checkpoint_id=None),
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.RETRY_STEP and dec.checkpoint_id is None

    dec = decide_recovery(RunState.RUNNING, StepCursor(phase=CursorPhase.BEFORE_MODEL), (), base_own, no_cancel, ok_budget)
    assert dec.action == RecoveryAction.RETRY_STEP

    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.TOOL_PLANNED),
        [
            InvocationRecoveryState(action_id="a-prep", state=ToolActionState.PREPARED, effect=ToolEffect.WRITE),
            InvocationRecoveryState(action_id="a-auth", state=ToolActionState.AUTHORIZED, effect=ToolEffect.WRITE),
            InvocationRecoveryState(
                action_id="a-idem",
                state=ToolActionState.DISPATCHING,
                recovery=RecoveryPolicy.IDEMPOTENT,
                within_idempotent_window=True,
            ),
        ],
        base_own,
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.RETRY_STEP
    assert dec.retry_action_ids == ("a-prep", "a-auth", "a-idem")

    # 6. RECONCILE_EFFECT: 不可逆 DISPATCHING / 幂等超窗 / 未闭合 UNKNOWN
    dec = decide_recovery(
        RunState.RUNNING,
        StepCursor(phase=CursorPhase.TOOL_PLANNED),
        [
            InvocationRecoveryState(action_id="a-ok", state=ToolActionState.SUCCEEDED),
            InvocationRecoveryState(
                action_id="a-manual",
                state=ToolActionState.DISPATCHING,
                recovery=RecoveryPolicy.MANUAL,
                effect=ToolEffect.WRITE,
            ),
            InvocationRecoveryState(
                action_id="a-expired-idem",
                state=ToolActionState.DISPATCHING,
                recovery=RecoveryPolicy.IDEMPOTENT,
                within_idempotent_window=False,
            ),
            InvocationRecoveryState(action_id="a-unk", state=ToolActionState.UNKNOWN),
        ],
        base_own,
        no_cancel,
        ok_budget,
    )
    assert dec.action == RecoveryAction.RECONCILE_EFFECT
    assert dec.reconcile_action_ids == ("a-manual", "a-expired-idem", "a-unk")
    assert dec.settled_action_ids == ("a-ok",)

    # 7. CONTINUE_FINALIZATION: CANDIDATE_OUTPUT / COMPLETED
    dec = decide_recovery(RunState.RUNNING, StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT), (), base_own, no_cancel, ok_budget)
    assert dec.action == RecoveryAction.CONTINUE_FINALIZATION and dec.checkpoint_id == "cp-1"

    dec = decide_recovery(RunState.RUNNING, StepCursor(phase=CursorPhase.COMPLETED, guard_checked=True), (), base_own, no_cancel, ok_budget)
    assert dec.action == RecoveryAction.CONTINUE_FINALIZATION and dec.checkpoint_id == "cp-1"


@pytest.mark.anyio
async def test_final_result_immutability_and_complete_run_enforcement(tmp_path: Path) -> None:
    """验证 FinalResult 不可变契约与 complete_run 拒绝未决副作用终态提交。"""
    fr = FinalResult(
        answer="最终结论",
        final_checkpoint_id=None,
        resolved_actions=({"action_id": "a1", "state": "succeeded"},),
        deliverables=({"artifact_id": "art-1", "filename": "report.md"},),
        unresolved_effects=(),
        completion_evidence={"guard_checked": True},
        usage={"total_tokens": 120},
    )
    with pytest.raises(FrozenInstanceError):
        setattr(fr, "answer", "mutated")

    engine = create_test_sqlite_engine(tmp_path / "final-result.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-fr", password="x", role=UserRole.USER, status=1))
            run = await create_run(db, 1, input_text="提交最终结果")
            claimed = await claim_run(db, run.id)
            attempt = attempt_from_run(claimed)

            # 含未决副作用的 FinalResult 必须被 complete_run 拒绝
            unsafe = FinalResult(
                answer="强行完成",
                unresolved_effects=({"action_id": "a-unk", "state": "unknown"},),
            )
            with pytest.raises(RunConflictError, match="未确认的外部副作用"):
                await complete_run(db, claimed.id, attempt, final_result=unsafe)

            # 合法 FinalResult 原子提交成功
            completed = await complete_run(db, claimed.id, attempt, final_result=fr)
            assert completed.state == RunState.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_controlled_agent_run_write_entrypoints(tmp_path: Path) -> None:
    """验证新增的 AgentRun 唯一写入口（终态闭合绑定、批量取消、转交迁移、模式切换、等待依赖、投递目标与软删）。"""
    engine = create_test_sqlite_engine(tmp_path / "run-commands.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-cmd", password="x", role=UserRole.USER, status=1))
            main_run = await create_run(db, 1, input_text="主任务")
            child_run = await create_run(db, 1, parent_run_id=main_run.id, input_text="子任务")
            claimed_main = await claim_run(db, main_run.id)

            # 1) 非终态运行禁止调用 bind_terminal_closed_checkpoint
            assert await bind_terminal_closed_checkpoint(db, claimed_main, "cp-blocked") is False
            assert claimed_main.checkpoint_id is None

            # 2) update_run_wait_dependencies 合并与替换
            merged = await update_run_wait_dependencies(db, run_id=claimed_main.id, dependency_ids=[child_run.id, child_run.id])
            assert merged == [child_run.id]
            replaced = await update_run_wait_dependencies(db, run_id=claimed_main.id, dependency_ids=["dep-2"], merge=False)
            assert replaced == ["dep-2"]

            # 3) set_run_execution_mode 按 parent_run_id 切换子任务为 BACKGROUND
            updated_cnt = await set_run_execution_mode(db, parent_run_id=main_run.id, execution_mode=RunExecutionMode.BACKGROUND)
            assert updated_cnt == 1

            # 4) transfer_supervised_runs_on_handoff 迁移归属与 cancel_epoch
            moved = await transfer_supervised_runs_on_handoff(
                db,
                descendant_ids=[child_run.id],
                direct_child_ids=[child_run.id],
                target_session_id="sess-target",
                target_cancel_epoch=4,
                target_parent_run_id=None,
            )
            assert moved == 1
            await db.refresh(child_run)
            assert child_run.session_id == "sess-target"
            assert child_run.delivery_target_session_id == "sess-target"
            assert child_run.cancel_epoch == 4
            assert child_run.parent_run_id is None

            # 5) bind_run_delivery_target
            assert await bind_run_delivery_target(
                db,
                run_id=child_run.id,
                delivery_target_session_id="sess-origin",
                request_key="ws_task:deterministic:1",
            )
            await db.refresh(child_run)
            assert child_run.delivery_target_session_id == "sess-origin"
            assert child_run.request_key == "ws_task:deterministic:1"

            # 6) cancel_session_runs_batch：QUEUED 子任务直接 CANCELLED，RUNNING 主任务转 CANCEL_REQUESTED
            cancel_res = await cancel_session_runs_batch(
                db,
                main_runs=[claimed_main],
                subagent_runs=[child_run],
                actor_id=1,
                now=shanghai_now(naive=True),
                cancel_grace_seconds=10,
            )
            assert cancel_res.cancelled_subagent_run_ids == (child_run.id,)
            assert cancel_res.cancelled_main_run_ids == (main_run.id,)
            assert cancel_res.active_cancelling_count == 1

            # 终态子任务允许绑定闭合快照
            await db.refresh(child_run)
            assert child_run.state == RunState.CANCELLED
            assert await bind_terminal_closed_checkpoint(db, child_run, "cp-closed-1") is True
            assert child_run.checkpoint_id == "cp-closed-1"

            # 7) soft_delete_runs_batch
            deleted_cnt = await soft_delete_runs_batch(db, run_ids=[main_run.id, child_run.id])
            assert deleted_cnt == 2
    finally:
        await engine.dispose()
