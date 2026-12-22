# -*- coding: utf-8 -*-
"""纯领域恢复决策矩阵 decide_recovery、不可变 FinalResult 与 AgentRun 唯一写入口单测。"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import (
    CursorPhase,
    InterruptKind,
    InterruptState,
    RunExecutionMode,
    RunState,
)
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot
from app.services.runtime.attempts import claim_run
from app.services.runtime.contracts import StepCursor
from app.services.runtime.finalization import FinalResult, complete_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    bind_terminal_closed_checkpoint,
    create_run,
)
from app.services.runtime.recovery import decide_orphan_recovery
from app.services.runtime.supervision import (
    bind_run_delivery_target,
    cancel_session_runs_batch,
    set_run_execution_mode,
    soft_delete_runs_batch,
    transfer_supervised_runs_on_handoff,
    update_run_wait_dependencies,
)
from tests.support.v2 import create_test_sqlite_engine


def test_decide_recovery_full_matrix() -> None:
    """零 DB / 零模型验证 decide_orphan_recovery 恢复决策矩阵。"""

    def _snap(cp_id: str = "cp-1", *, cursor: dict | None = None, pending: dict | None = None) -> RunStepSnapshot:
        return RunStepSnapshot(
            id=cp_id,
            run_id="r-1",
            thread_id="t-1",
            owner_id=1,
            node_name="model",
            step_index=1,
            state_json={"cursor": cursor if cursor is not None else StepCursor(phase=CursorPhase.BEFORE_MODEL).to_dict()},
            pending_interrupt_json=pending,
        )

    def _run(*, state: RunState = RunState.RUNNING, cp_id: str | None = "cp-1", recovery_attempt: int = 0) -> AgentRun:
        return AgentRun(id="r-1", owner_id=1, thread_id="t-1", state=state, checkpoint_id=cp_id, recovery_attempt=recovery_attempt)

    intr = RunInterrupt(id="i-1", run_id="r-1", owner_id=1, checkpoint_id="cp-1", kind=InterruptKind.TOOL_APPROVAL, state=InterruptState.RESOLVED, payload={})

    # 1. CANCEL_REQUESTED -> cancel_timeout
    assert decide_orphan_recovery(_run(state=RunState.CANCEL_REQUESTED), _snap(), max_recovery_attempts=3) == ("cancel", "cancel_timeout")

    # 2. Missing snapshot -> checkpoint_mismatch; unsupported cursor -> checkpoint_error
    assert decide_orphan_recovery(_run(cp_id="cp-missing"), None, max_recovery_attempts=3) == ("fail", "checkpoint_mismatch")
    assert decide_orphan_recovery(_run(), _snap(cursor={"version": 99, "phase": "before_model"}), max_recovery_attempts=3) == ("fail", "checkpoint_error")

    # 3. Pending interrupt + interrupt record -> restore_interrupt
    waiting = _snap(cursor=StepCursor(phase=CursorPhase.WAITING, wait_interrupt_kind=intr.kind).to_dict(), pending={"kind": intr.kind})
    assert decide_orphan_recovery(_run(), waiting, max_recovery_attempts=3, interrupt=intr) == ("restore_interrupt", "cp-1")
    assert decide_orphan_recovery(_run(), waiting, max_recovery_attempts=3) == ("fail", "checkpoint_mismatch")
    assert decide_orphan_recovery(_run(), _snap(pending={"kind": intr.kind}), max_recovery_attempts=3, interrupt=intr) == ("fail", "checkpoint_mismatch")
    for phase in (CursorPhase.COMPLETED, CursorPhase.TERMINAL):
        assert decide_orphan_recovery(_run(), _snap(cursor=StepCursor(phase=phase).to_dict()), max_recovery_attempts=3) == ("fail", "checkpoint_mismatch")

    # 4. Retry budget exhausted -> fail(lease_expired)
    assert decide_orphan_recovery(_run(recovery_attempt=3), _snap(), max_recovery_attempts=3) == ("fail", "lease_expired")

    # 5. Normal orphan with remaining attempts -> requeue
    assert decide_orphan_recovery(_run(cp_id=None), None, max_recovery_attempts=3) == ("requeue", None)
    assert decide_orphan_recovery(_run(), _snap(), max_recovery_attempts=3) == ("requeue", "cp-1")
    # A detached pending payload must not restart the model.
    assert decide_orphan_recovery(_run(), _snap(pending={"kind": "tool_approval"}), max_recovery_attempts=3, interrupt=None) == ("fail", "checkpoint_mismatch")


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
