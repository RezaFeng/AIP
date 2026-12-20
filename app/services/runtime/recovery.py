# -*- coding: utf-8 -*-
"""纯 7 动作恢复决策矩阵、检查点对账、未决工具调用逐项恢复与失联运行故障转移。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
import json
from typing import Any

from loguru import logger
from pydantic_ai import RunContext as AgentRunContext, ToolDenied
from pydantic_ai.exceptions import CallDeferred, ModelRetry, ToolFailed
from pydantic_ai.messages import (
    ModelRequest,
    ModelResponse,
    ToolCallPart,
    ToolReturn,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.toolsets import AbstractToolset
from pydantic_ai.usage import RunUsage
from pydantic_ai_harness import Planning
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.run import (
    CursorPhase as CursorPhase,
    InterruptKind,
    InterruptState,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import ArtifactStorageSettings, WorkerSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot, RunToolAction
from app.schemas.task_list import prepare_inherited_task_list
from app.services.auth.approvals import (
    ApprovedActionEvidence,
    allowed_session_tools,
    approval_preview,
    build_action_binding_payload,
    canonicalize_tool_arguments,
    verify_action_approval_evidence,
)
from app.services.auth.authorization import (
    build_auth_denial_json,
    compose_tool_authorization,
    resolve_run_policy_facts,
    tighten_authorization_decisions,
)
from app.services.harness.state import (
    HarnessState,
    strip_unclosed_trailing_tool_calls,
)
from app.services.runtime.attempts import (
    FAILOVER_REQUEUE_REASON,
    TERMINAL_STATES,
    PostCommitSignals,
    build_orphaned_run_candidates_query,
    db_shanghai_now,
    decode_step_cursor,
    flush_post_commit_signals,
    notify_run_event,
    persist_run_task_list,
    pop_post_commit_signals,
    queue_run_notification,
    queue_worker_wakeup,
    requeue_orphaned_run_for_failover,
    transition_run_state,
    verify_orphan_takeover_authority,
)
from app.services.runtime.contracts import (
    STEP_CURSOR_VERSION as STEP_CURSOR_VERSION,
    FinalResult as FinalResult,
    RunConflictError,
    RunSourceRecord,
    StepCursor as StepCursor,
    UnsupportedCursorVersionError as UnsupportedCursorVersionError,
    decode_step_cursor_payload as decode_step_cursor_payload,
    get_delegation_deliveries_builder,
    iter_interrupt_persisted_listeners,
    iter_run_source_extraction_listeners,
)
from app.services.runtime.finalization import emit_run_sources, extract_plain_text_input, finish_interrupted
from app.services.runtime.interrupts import (
    compute_approval_interrupt_expiry,
    format_ask_user_resolution_text,
    get_interrupt_handler,
    persist_interrupt,
)
from app.services.runtime.steps import (
    PreparedExecution,
    RunExecutionContext,
    commit_run_step,
    load_harness_state,
    load_prior_committed_snapshot,
    load_step_snapshot,
    save_step_snapshot,
)
from app.services.tools.bindings import ResolvedToolset, ToolSpec, format_deferred_resume_result
from app.services.tools.execution import RunPlanStore
from app.services.tools.invocation import (
    IDEMPOTENT_DEDUP_WINDOW_SECONDS,
    UNSTARTED_ACTION_STATES,
    build_reconciliation_action_item,
    list_step_tool_actions,
    mark_action_waiting_approval,
    mark_dispatching_action_unknown,
    reopen_idempotent_action_for_retry,
    run_governed_tool_call,
    settle_unstarted_action,
)


class RecoveryAction(StrEnum):
    """纯领域故障恢复决策矩阵的有限合法动作集合（建议 9.3）。"""

    RESUME = "resume"
    RETRY_STEP = "retry_step"
    RECONCILE_EFFECT = "reconcile_effect"
    WAIT_FOR_APPROVAL = "wait_for_approval"
    CONTINUE_FINALIZATION = "continue_finalization"
    CANCEL = "cancel"
    FAIL = "fail"


@dataclass(frozen=True, slots=True)
class InvocationRecoveryState:
    """单次有副作用工具调用在恢复决策矩阵中的不可变投影事实。"""

    action_id: str
    state: ToolActionState | str
    recovery: RecoveryPolicy | str = RecoveryPolicy.MANUAL
    effect: ToolEffect | str = ToolEffect.READ
    failure_disposition: ToolFailureDisposition | str | None = None
    within_idempotent_window: bool = False
    reconciled_closed: bool = False
    reconciled_retry_requested: bool = False


@dataclass(frozen=True, slots=True)
class ExecutionOwnershipState:
    """运行当前检查点、执行租约与中断记录的归属事实。"""

    has_checkpoint: bool = False
    checkpoint_id: str | None = None
    snapshot_matches_run: bool = True
    cursor_valid: bool = True
    cursor_error_code: str | None = None
    worker_alive: bool = False
    lease_expired: bool = True
    has_pending_interrupt: bool = False
    interrupt_matches_checkpoint: bool = False
    interrupt_state: InterruptState | str | None = None
    interrupt_kind: InterruptKind | str | None = None


@dataclass(frozen=True, slots=True)
class CancellationState:
    """运行取消状态事实。"""

    cancel_requested: bool = False
    cancel_deadline_expired: bool = False
    already_cancelled: bool = False


@dataclass(frozen=True, slots=True)
class RetryBudget:
    """恢复与完成守卫重试预算。"""

    recovery_attempt: int = 0
    max_recovery_attempts: int = 3
    completion_guard_retries: int = 0
    max_completion_guard_retries: int = 1

    @property
    def exhausted(self) -> bool:
        return int(self.recovery_attempt) >= int(self.max_recovery_attempts)


@dataclass(frozen=True, slots=True)
class RecoveryDecision:
    """纯领域恢复决策输出。"""

    action: RecoveryAction
    reason: str
    checkpoint_id: str | None = None
    failure_code: str | None = None
    reconcile_action_ids: tuple[str, ...] = ()
    retry_action_ids: tuple[str, ...] = ()
    settled_action_ids: tuple[str, ...] = ()


def _normalize_enum_value(value: Any) -> str:
    if value is None:
        return ""
    return value.value if isinstance(value, StrEnum) else str(value)


def decide_recovery(
    run_state: RunState | str,
    cursor: StepCursor | None,
    invocation_states: Sequence[InvocationRecoveryState],
    execution_ownership: ExecutionOwnershipState,
    cancellation_state: CancellationState,
    retry_budget: RetryBudget,
) -> RecoveryDecision:
    """纯领域恢复决策函数（零 DB / 零模型依赖）：覆盖 7 类恢复动作全矩阵。"""
    state_val = _normalize_enum_value(run_state)

    # 1. 取消语义优先于一切继续执行/恢复动作
    if state_val == RunState.CANCELLED.value or cancellation_state.already_cancelled:
        return RecoveryDecision(
            action=RecoveryAction.CANCEL,
            reason="already_cancelled",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code="user_cancelled",
        )
    if state_val == RunState.CANCEL_REQUESTED.value or cancellation_state.cancel_requested:
        return RecoveryDecision(
            action=RecoveryAction.CANCEL,
            reason="cancel_deadline_expired" if cancellation_state.cancel_deadline_expired else "cancel_requested",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code="cancel_timeout" if cancellation_state.cancel_deadline_expired else "user_cancelled",
        )

    # 2. 已进入其他终态的运行禁止被错误恢复
    if state_val in (RunState.COMPLETED.value, RunState.FAILED.value, RunState.TIMED_OUT.value):
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="already_terminal",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code=None,
        )

    # 3. 原执行器仍存活且租约未过期的运行禁止接管
    if execution_ownership.worker_alive and not execution_ownership.lease_expired:
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="ownership_active",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code=None,
        )

    # 4. 恢复重试预算耗尽 -> 失败关闭
    if retry_budget.exhausted:
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="retry_budget_exhausted",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code="lease_expired",
        )

    # 5. 尚未产生检查点 -> 直接重试起始步骤
    if not execution_ownership.has_checkpoint and cursor is None:
        return RecoveryDecision(
            action=RecoveryAction.RETRY_STEP,
            reason="no_checkpoint_requeue",
            checkpoint_id=None,
        )

    # 6. 检查点归属/游标损坏校验
    if not execution_ownership.snapshot_matches_run:
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="checkpoint_mismatch",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code="checkpoint_mismatch",
        )
    if not execution_ownership.cursor_valid or cursor is None:
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="invalid_cursor",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code=execution_ownership.cursor_error_code or "checkpoint_error",
        )

    # 7. 已闭合终态游标绝不可回队续跑
    if cursor.phase == CursorPhase.TERMINAL:
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="terminal_cursor_not_recoverable",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code="lease_expired",
        )

    # 8. 检查点携带未决中断载荷：核对中断记录一致性
    intr_state = _normalize_enum_value(execution_ownership.interrupt_state)
    if execution_ownership.has_pending_interrupt:
        if not execution_ownership.interrupt_matches_checkpoint:
            return RecoveryDecision(
                action=RecoveryAction.FAIL,
                reason="pending_interrupt_mismatch",
                checkpoint_id=execution_ownership.checkpoint_id,
                failure_code="checkpoint_mismatch",
            )
        if intr_state == InterruptState.PENDING.value:
            return RecoveryDecision(
                action=RecoveryAction.WAIT_FOR_APPROVAL,
                reason="interrupt_pending",
                checkpoint_id=execution_ownership.checkpoint_id,
            )
        if intr_state == InterruptState.RESOLVED.value:
            return RecoveryDecision(
                action=RecoveryAction.RESUME,
                reason="interrupt_resolved_restore",
                checkpoint_id=execution_ownership.checkpoint_id,
            )
        return RecoveryDecision(
            action=RecoveryAction.FAIL,
            reason="pending_interrupt_invalid_state",
            checkpoint_id=execution_ownership.checkpoint_id,
            failure_code="checkpoint_mismatch",
        )

    # 9. WAITING 游标阶段
    if cursor.phase == CursorPhase.WAITING:
        if execution_ownership.interrupt_matches_checkpoint and intr_state == InterruptState.PENDING.value:
            return RecoveryDecision(
                action=RecoveryAction.WAIT_FOR_APPROVAL,
                reason="waiting_interrupt_pending",
                checkpoint_id=execution_ownership.checkpoint_id,
            )
        if execution_ownership.interrupt_matches_checkpoint and intr_state == InterruptState.RESOLVED.value:
            return RecoveryDecision(
                action=RecoveryAction.RESUME,
                reason="waiting_interrupt_resolved",
                checkpoint_id=execution_ownership.checkpoint_id,
            )
        return RecoveryDecision(
            action=RecoveryAction.RETRY_STEP,
            reason="waiting_requeue",
            checkpoint_id=execution_ownership.checkpoint_id,
        )

    # 10. 候选终态 / 已完成阶段 -> 统一进入唯一终态收尾/完成守卫校验流程
    if cursor.phase in (CursorPhase.CANDIDATE_OUTPUT, CursorPhase.COMPLETED):
        return RecoveryDecision(
            action=RecoveryAction.CONTINUE_FINALIZATION,
            reason="continue_finalization",
            checkpoint_id=execution_ownership.checkpoint_id,
        )

    # 11. 工具计划已提交阶段（TOOL_PLANNED）或携带工具调用台账时，按台账逐项归类
    if cursor.phase == CursorPhase.TOOL_PLANNED or invocation_states:
        reconcile_ids: list[str] = []
        waiting_approval_ids: list[str] = []
        retry_ids: list[str] = []
        settled_ids: list[str] = []

        for inv in invocation_states:
            inv_state = _normalize_enum_value(inv.state)
            inv_recovery = _normalize_enum_value(inv.recovery)
            inv_disposition = _normalize_enum_value(inv.failure_disposition)

            if inv_state in (ToolActionState.SUCCEEDED.value, ToolActionState.REJECTED.value):
                settled_ids.append(inv.action_id)
            elif inv_state == ToolActionState.FAILED.value:
                if inv_disposition == ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE.value:
                    settled_ids.append(inv.action_id)
                elif inv_disposition == ToolFailureDisposition.NOT_SENT.value:
                    if inv.reconciled_closed and not inv.reconciled_retry_requested:
                        settled_ids.append(inv.action_id)
                    else:
                        retry_ids.append(inv.action_id)
                else:
                    reconcile_ids.append(inv.action_id)
            elif inv_state == ToolActionState.WAITING_APPROVAL.value:
                waiting_approval_ids.append(inv.action_id)
            elif inv_state in (ToolActionState.PREPARED.value, ToolActionState.AUTHORIZED.value):
                retry_ids.append(inv.action_id)
            elif inv_state == ToolActionState.DISPATCHING.value:
                if inv_recovery == RecoveryPolicy.IDEMPOTENT.value and inv.within_idempotent_window:
                    retry_ids.append(inv.action_id)
                else:
                    reconcile_ids.append(inv.action_id)
            elif inv_state == ToolActionState.UNKNOWN.value:
                if inv.reconciled_closed:
                    settled_ids.append(inv.action_id)
                else:
                    reconcile_ids.append(inv.action_id)
            else:
                reconcile_ids.append(inv.action_id)

        if reconcile_ids:
            return RecoveryDecision(
                action=RecoveryAction.RECONCILE_EFFECT,
                reason="uncertain_side_effect_requires_reconciliation",
                checkpoint_id=execution_ownership.checkpoint_id,
                reconcile_action_ids=tuple(reconcile_ids),
                retry_action_ids=tuple(retry_ids),
                settled_action_ids=tuple(settled_ids),
            )
        if waiting_approval_ids:
            return RecoveryDecision(
                action=RecoveryAction.WAIT_FOR_APPROVAL,
                reason="tool_actions_waiting_approval",
                checkpoint_id=execution_ownership.checkpoint_id,
                retry_action_ids=tuple(retry_ids),
                settled_action_ids=tuple(settled_ids),
            )
        if retry_ids:
            return RecoveryDecision(
                action=RecoveryAction.RETRY_STEP,
                reason="retry_planned_tool_step",
                checkpoint_id=execution_ownership.checkpoint_id,
                retry_action_ids=tuple(retry_ids),
                settled_action_ids=tuple(settled_ids),
            )
        if settled_ids:
            return RecoveryDecision(
                action=RecoveryAction.RESUME,
                reason="all_planned_tool_actions_settled",
                checkpoint_id=execution_ownership.checkpoint_id,
                settled_action_ids=tuple(settled_ids),
            )
        return RecoveryDecision(
            action=RecoveryAction.RETRY_STEP,
            reason="tool_planned_without_ledger",
            checkpoint_id=execution_ownership.checkpoint_id,
        )

    # 12. BEFORE_MODEL：重跑模型推理步骤
    return RecoveryDecision(
        action=RecoveryAction.RETRY_STEP,
        reason="retry_before_model",
        checkpoint_id=execution_ownership.checkpoint_id,
    )


def decide_orphan_recovery(
    run: AgentRun,
    snapshot: RunStepSnapshot | None,
    *,
    max_recovery_attempts: int,
    interrupt: RunInterrupt | None = None,
) -> tuple[str, str | None]:
    """纯函数适配层：将 ORM 快照/中断投影为领域事实并委托给 `decide_recovery` 单一恢复决策矩阵。"""
    has_cp = run.checkpoint_id is not None
    snap_matches = (not has_cp) or (snapshot is not None and snapshot.run_id == run.id)
    cursor: StepCursor | None = None
    cursor_valid = True
    cursor_err: str | None = None
    if has_cp and snapshot is not None and snap_matches:
        try:
            cursor = decode_step_cursor(snapshot)
        except UnsupportedCursorVersionError:
            cursor_valid = False
            cursor_err = "checkpoint_error"
    has_pending = bool(snapshot is not None and snapshot.pending_interrupt_json is not None)
    intr_matches = bool(
        has_pending
        and snapshot is not None
        and interrupt is not None
        and interrupt.run_id == run.id
        and interrupt.checkpoint_id == snapshot.id
    )
    ownership = ExecutionOwnershipState(
        has_checkpoint=has_cp,
        checkpoint_id=snapshot.id if (snapshot is not None and snap_matches) else run.checkpoint_id,
        snapshot_matches_run=snap_matches,
        cursor_valid=cursor_valid,
        cursor_error_code=cursor_err,
        worker_alive=False,
        lease_expired=True,
        has_pending_interrupt=has_pending,
        interrupt_matches_checkpoint=intr_matches,
        interrupt_state=interrupt.state if intr_matches and interrupt is not None else None,
        interrupt_kind=interrupt.kind if intr_matches and interrupt is not None else None,
    )
    cancellation = CancellationState(
        cancel_requested=(run.state == RunState.CANCEL_REQUESTED),
        already_cancelled=(run.state == RunState.CANCELLED),
    )
    budget = RetryBudget(
        recovery_attempt=int(run.recovery_attempt or 0),
        max_recovery_attempts=max_recovery_attempts,
    )
    decision = decide_recovery(
        run.state,
        cursor,
        (),
        ownership,
        cancellation,
        budget,
    )
    if decision.action == RecoveryAction.FAIL:
        return "fail", decision.failure_code or "lease_expired"
    if has_pending and decision.action in (RecoveryAction.WAIT_FOR_APPROVAL, RecoveryAction.RESUME):
        return "restore_interrupt", decision.checkpoint_id
    return "requeue", decision.checkpoint_id


async def recover_orphaned_run(
    db: AsyncSession,
    run_id: str,
    *,
    stale_seconds: int | None = None,
    max_recovery_attempts: int | None = None,
) -> bool:
    """在短事务内按固定锁序 RunWorkerHeartbeat -> AgentRun 核验失联后沿最新已提交 checkpoint_id 实施接管。"""
    effective_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    effective_max_attempts = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    initial_run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.is_deleted == 0).execution_options(populate_existing=True))
    if initial_run is None or initial_run.state not in (RunState.RUNNING, RunState.CANCEL_REQUESTED):
        return False
    now = await db_shanghai_now(db)
    try:
        run, require_expired_lease, require_cancel_deadline_expired = await verify_orphan_takeover_authority(
            db,
            initial_run,
            now=now,
            stale_seconds=effective_stale,
            allow_cancel_deadline_override=True,
        )
        expected_worker = run.worker_id
        expected_epoch = int(run.lease_epoch or 0)
        if run.state == RunState.CANCEL_REQUESTED:
            await transition_run_state(
                db,
                run,
                RunState.CANCELLED,
                now=now,
                failure_code="cancel_timeout",
                require_cancel_deadline_expired=require_cancel_deadline_expired,
                expected_worker_id=expected_worker,
                expected_lease_epoch=expected_epoch,
                bump_lease_epoch=True,
            )
            queue_run_notification(db, run.id, terminal=True)
            return True
        current_snap: RunStepSnapshot | None = None
        current_interrupt: RunInterrupt | None = None
        if run.checkpoint_id is not None:
            current_snap = await db.scalar(
                select(RunStepSnapshot)
                .where(
                    RunStepSnapshot.id == run.checkpoint_id,
                    RunStepSnapshot.run_id == run.id,
                    RunStepSnapshot.is_deleted == 0,
                )
                .limit(1)
            )
            if current_snap is not None and current_snap.pending_interrupt_json is not None:
                current_interrupt = await db.scalar(
                    select(RunInterrupt)
                    .where(
                        RunInterrupt.run_id == run.id,
                        RunInterrupt.checkpoint_id == current_snap.id,
                    )
                    .limit(1)
                )
        action, detail = decide_orphan_recovery(
            run,
            current_snap,
            max_recovery_attempts=effective_max_attempts,
            interrupt=current_interrupt,
        )
        if action == "restore_interrupt" and current_interrupt is not None and detail is not None:
            next_epoch = expected_epoch + 1
            next_attempt = int(run.recovery_attempt or 0) + 1
            await transition_run_state(
                db,
                run,
                RunState.INTERRUPTED,
                now=now,
                checkpoint_id=detail,
                expected_checkpoint_id=run.checkpoint_id,
                failure_code=None,
                require_expired_lease=require_expired_lease,
                expected_worker_id=expected_worker,
                expected_lease_epoch=expected_epoch,
                bump_lease_epoch=True,
                increment_recovery_attempt=True,
                active_interrupt_kind=current_interrupt.kind,
                event_details={
                    "requeue_reason": FAILOVER_REQUEUE_REASON,
                    "recovery_attempt": next_attempt,
                    "lease_epoch": next_epoch,
                    "restored_interrupt_id": current_interrupt.id,
                },
            )
            queue_worker_wakeup(db, "worker_failover_restore_interrupt")
            queue_run_notification(db, run.id)
            return True
        if action == "requeue":
            requeued = await requeue_orphaned_run_for_failover(
                db,
                run,
                checkpoint_id=detail,
                max_recovery_attempts=effective_max_attempts,
                stale_seconds=effective_stale,
                now=now,
            )
            if requeued is not None:
                return True
        await transition_run_state(
            db,
            run,
            RunState.FAILED,
            now=now,
            failure_code=detail or "lease_expired",
            require_expired_lease=require_expired_lease,
            expected_worker_id=expected_worker,
            expected_lease_epoch=expected_epoch,
            bump_lease_epoch=True,
        )
        queue_run_notification(db, run.id, terminal=True)
        return True
    except RunConflictError:
        return False


async def recover_expired_runs(
    db: AsyncSession,
    *,
    limit: int = 100,
    stale_seconds: int | None = None,
    max_recovery_attempts: int | None = None,
) -> int:
    """基于 Worker 失联核验与取消宽限超期处置孤儿运行：候选扫描与逐条复核接管解耦。"""
    if not 1 <= limit <= 1000:
        raise ValueError("无效的回收数量")
    effective_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    effective_max_attempts = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    now = await db_shanghai_now(db)
    statement = build_orphaned_run_candidates_query(
        now=now,
        stale_seconds=effective_stale,
        limit=limit,
    )
    candidate_ids = [run.id for run in (await db.scalars(statement)).all()]
    count = 0
    for candidate_id in candidate_ids:
        async with db.begin_nested():
            recovered = await recover_orphaned_run(
                db,
                candidate_id,
                stale_seconds=effective_stale,
                max_recovery_attempts=effective_max_attempts,
            )
        if recovered:
            count += 1
    return count


_FAILOVER_WRITE_TOOL_NOTE = (
    "[系统故障转移恢复回执] 前一执行节点在执行该工具期间异常失联，平台已从步骤检查点自动接管续跑。"
    "由于该操作可能已产生部分副作用，请先使用只读工具（如 list_directory / read_file）核实当前状态后再决定后续操作。"
)


def _extract_toolset_name_map(ts: Any) -> Mapping[str, str] | None:
    """递归检查包装工具集（如 DeferredLoadingToolset -> RenamedToolset）是否声明了显式 name_map。"""
    cur: Any = ts
    visited: set[int] = set()
    while cur is not None and id(cur) not in visited:
        visited.add(id(cur))
        name_map = getattr(cur, "name_map", None)
        if isinstance(name_map, Mapping):
            return name_map
        cur = getattr(cur, "wrapped", None)
    return None


def _find_tool_object_in_toolset(ts: Any, name: str) -> Any | None:
    cur: Any = ts
    visited: set[int] = set()
    while cur is not None and id(cur) not in visited:
        visited.add(id(cur))
        tools_map = getattr(cur, "tools", None)
        if isinstance(tools_map, Mapping) and name in tools_map:
            return tools_map[name]
        name_map = getattr(cur, "name_map", None)
        if isinstance(name_map, Mapping) and name in name_map:
            name = str(name_map[name])
        cur = getattr(cur, "wrapped", None)
    return None


def _find_tool_object(toolset: ResolvedToolset, name: str) -> Any | None:
    """在已装配工具集中定位目标工具对象（覆盖主 FunctionToolset、capabilities 与 extra_toolsets）。"""
    if (primary := _find_tool_object_in_toolset(toolset.toolset, name)) is not None:
        return primary
    for cap in toolset.capabilities:
        get_ts = getattr(cap, "get_toolset", None)
        if callable(get_ts):
            cap_ts = get_ts()
            if (found := _find_tool_object_in_toolset(cap_ts, name)) is not None:
                return found
    for extra in toolset.extra_toolsets:
        if (found := _find_tool_object_in_toolset(extra, name)) is not None:
            return found
    return None


def _build_recovery_run_context(ctx: RunExecutionContext) -> AgentRunContext[Any]:
    """为恢复期工具重试构造完整 RunContext，注入 Sandbox Workspace、能力表与事件缓冲区（供 FileSystem / Shell 正常执行）。"""
    cap_map: dict[str, Any] = {
        str(getattr(cap, "id", None) or f"cap-{idx}"): cap
        for idx, cap in enumerate(ctx.resolved_toolset.capabilities)
    }
    base_ctx: AgentRunContext[Any] = AgentRunContext(
        deps=None,
        model=ctx.model,
        usage=RunUsage(),
        run_id=ctx.run_id,
        capabilities=cap_map,
        _event_stream_buffer=[],
    )
    workspace: Any = None
    for cap in ctx.resolved_toolset.capabilities:
        get_ws = getattr(cap, "get_workspace", None)
        if callable(get_ws):
            ws = get_ws(base_ctx, ref=None)
            if ws is not None:
                workspace = ws
                break
        ws_attr = getattr(cap, "workspace", None)
        if ws_attr is not None:
            workspace = ws_attr
            break
    if workspace is not None:
        base_ctx = replace(base_ctx, workspace=workspace)
    return base_ctx


class _RecoveryToolInvoker:
    """恢复阶段统一工具调用适配器：惰性进入 FunctionToolset / FileSystem / Shell / RenamedToolset(MCPToolset) 并通过标准 AbstractToolset.call_tool 调用。"""

    def __init__(self, toolset: ResolvedToolset, *, base_ctx: AgentRunContext[Any]) -> None:
        self._toolset = toolset
        self._base_ctx = base_ctx
        self._stack = AsyncExitStack()
        self._local_toolsets: list[tuple[AbstractToolset[Any], Any | None]] = []
        self._extra_toolsets: list[AbstractToolset[Any]] = []
        self._entered_cache: dict[int, tuple[AbstractToolset[Any], dict[str, Any]]] = {}

    async def __aenter__(self) -> "_RecoveryToolInvoker":
        if isinstance(self._toolset.toolset, AbstractToolset):
            self._local_toolsets.append((self._toolset.toolset, None))
        for cap in self._toolset.capabilities:
            get_ts = getattr(cap, "get_toolset", None)
            if callable(get_ts):
                cap_ts = get_ts()
                if isinstance(cap_ts, AbstractToolset):
                    self._local_toolsets.append((cap_ts, cap))
        for extra in self._toolset.extra_toolsets:
            if isinstance(extra, AbstractToolset):
                self._extra_toolsets.append(extra)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self._stack.aclose()
        self._entered_cache.clear()

    async def _enter_and_list(self, ts: AbstractToolset[Any]) -> tuple[AbstractToolset[Any], dict[str, Any]]:
        key = id(ts)
        if key in self._entered_cache:
            return self._entered_cache[key]
        for_run_fn = getattr(ts, "for_run", None)
        run_ts = await for_run_fn(self._base_ctx) if callable(for_run_fn) else ts
        entered_ts = await self._stack.enter_async_context(run_ts)
        raw_tools = await entered_ts.get_tools(self._base_ctx)
        tools_map = dict(raw_tools) if isinstance(raw_tools, Mapping) else {}
        entry = (entered_ts, tools_map)
        self._entered_cache[key] = entry
        return entry

    def _make_toolset_handler(
        self,
        ts: AbstractToolset[Any],
        matched_name: str,
        toolset_tool: Any,
        *,
        tool_call_id: str,
        owner_capability: Any | None = None,
    ) -> Callable[[dict[str, Any]], Awaitable[Any]]:
        call_ctx = replace(
            self._base_ctx,
            tool_name=matched_name,
            tool_call_id=tool_call_id,
            _capability=owner_capability,
            _event_stream_buffer=[],
        )

        async def _invoke(norm_args: dict[str, Any]) -> Any:
            return await ts.call_tool(matched_name, norm_args, call_ctx, toolset_tool)

        return _invoke

    async def resolve(
        self,
        *candidate_names: str,
        tool_call_id: str,
    ) -> Callable[[dict[str, Any]], Awaitable[Any]] | None:
        names = tuple(dict.fromkeys(n for n in candidate_names if n))
        if not names:
            return None

        # 1) 优先定位本地工具集（FunctionToolset / FileSystem / Shell / Planning），零远端网络 I/O
        for ts, owner_cap in self._local_toolsets:
            entered_ts, tools_map = await self._enter_and_list(ts)
            for name in names:
                if name in tools_map:
                    return self._make_toolset_handler(
                        entered_ts,
                        name,
                        tools_map[name],
                        tool_call_id=tool_call_id,
                        owner_capability=owner_cap,
                    )

        # 2) 按需惰性进入匹配目标工具名的 extra_toolsets（如 RenamedToolset(MCPToolset) / DeferredLoadingToolset）
        for ts in self._extra_toolsets:
            name_map = _extract_toolset_name_map(ts)
            if name_map is not None and not any(name in name_map for name in names):
                continue
            try:
                entered_ts, tools_map = await self._enter_and_list(ts)
            except Exception as exc:
                logger.warning("恢复阶段连接外部工具集失败 tools={} error_type={}", names, type(exc).__name__)
                continue
            for name in names:
                if name in tools_map:
                    return self._make_toolset_handler(entered_ts, name, tools_map[name], tool_call_id=tool_call_id)

        # 3) 兼容仅暴露 .tools 字典的测试轻量工具集
        for name in names:
            tool_obj = _find_tool_object(self._toolset, name)
            if tool_obj is not None and hasattr(tool_obj, "function_schema"):
                call_ctx = replace(self._base_ctx, tool_name=name, tool_call_id=tool_call_id)

                async def _invoke_legacy(
                    norm_args: dict[str, Any],
                    _tobj: Any = tool_obj,
                    _ctx: AgentRunContext[Any] = call_ctx,
                ) -> Any:
                    return await _tobj.function_schema.call(norm_args, _ctx)

                return _invoke_legacy
        return None


async def _pause_recovery_interrupt(
    ctx: RunExecutionContext,
    *,
    base_snap: RunStepSnapshot,
    state: HarnessState,
    kind: InterruptKind,
    raw_payload: dict[str, Any],
    extra_pending: Mapping[str, Any] | None = None,
    ttl_seconds: int | None = None,
    expires_at: datetime | str | None = None,
) -> AgentRun:
    pending: dict[str, Any] = {"kind": kind.value, "raw_payload": dict(raw_payload), **(dict(extra_pending) if extra_pending else {})}
    if ttl_seconds is not None:
        pending["ttl_seconds"] = ttl_seconds
    if expires_at is not None:
        pending["expires_at"] = expires_at.isoformat() if isinstance(expires_at, datetime) else str(expires_at)
    state.cursor = StepCursor(
        phase=CursorPhase.WAITING,
        wait_interrupt_kind=kind.value,
        completion_guard_retries=state.completion_guard_retries,
    ).to_dict()
    signals = PostCommitSignals()
    async with ctx.sessions.begin() as db:
        snap = await save_step_snapshot(
            db,
            thread_id=ctx.thread_id,
            run_id=ctx.run_id,
            owner_id=ctx.run.owner_id,
            node_name="reconciliation" if kind == InterruptKind.TOOL_RECONCILIATION else "action",
            step_index=base_snap.step_index + 1,
            state=state,
            lease_token=ctx.lease_token,
            parent_checkpoint_id=base_snap.id,
            pending_interrupt=pending,
            metadata=ctx.runtime_config.snapshot_metadata(),
            tenant_id=ctx.attempt.tenant_id,
        )
        created_intr = await persist_interrupt(
            db,
            ctx.run_id,
            ctx.attempt,
            snap.id,
            kind,
            raw_payload,
            ttl_seconds=ttl_seconds,
            expires_at=expires_at,
            run_settings=ctx.settings.run,
        )
        if kind == InterruptKind.TOOL_APPROVAL:
            for act in raw_payload.get("actions") or ():
                if isinstance(act, Mapping) and isinstance(act.get("action_id"), str) and act["action_id"]:
                    await mark_action_waiting_approval(
                        db,
                        act["action_id"],
                        tenant_id=ctx.attempt.tenant_id,
                        interrupt_id=created_intr.id,
                    )
        paused_run = await db.get(AgentRun, ctx.run_id)
        signals = pop_post_commit_signals(db)
    await notify_run_event(ctx.run_id, redis_enabled=ctx.settings.run.redis_enabled)
    if signals:
        await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=ctx.settings.run.redis_enabled)
    assert paused_run is not None
    return paused_run


def _safe_tool_call_args_dict(tc: ToolCallPart) -> tuple[dict[str, Any] | None, str | None]:
    """安全反序列化工具调用参数为字典；若 JSON 损坏或非对象则返回错误描述而不崩溃。"""
    try:
        parsed = tc.args_as_dict()
    except Exception as exc:
        return None, f"工具参数反序列化失败，未执行：{exc}"
    if not isinstance(parsed, Mapping):
        return None, "工具参数不是合法的 JSON 对象，未执行。"
    return dict(parsed), None


def _extract_deferred_delegation_info(
    act: RunToolAction,
    *,
    fallback_tool_name: str,
) -> tuple[list[str], str, str, dict[str, Any] | None]:
    """从 CallDeferred 台账的 external_receipt / result_ref 中提取子任务列表与委派等待配置。"""
    result_ref: Mapping[str, Any] = act.result_ref if isinstance(act.result_ref, Mapping) else {}
    ext_receipt: Mapping[str, Any] = act.external_receipt if isinstance(act.external_receipt, Mapping) else {}
    raw_wp = result_ref.get("wait_payload")
    wait_payload: Mapping[str, Any] = raw_wp if isinstance(raw_wp, Mapping) else {}
    raw_rr = result_ref.get("receipt")
    ref_receipt: Mapping[str, Any] = raw_rr if isinstance(raw_rr, Mapping) else {}
    raw_child_ids = (
        ext_receipt.get("child_run_ids")
        or ref_receipt.get("child_run_ids")
        or wait_payload.get("child_run_ids")
        or ()
    )
    child_ids = (
        list(dict.fromkeys(str(cid).strip() for cid in raw_child_ids if isinstance(cid, str) and cid.strip()))
        if isinstance(raw_child_ids, (list, tuple))
        else []
    )
    raw_wait_mode = str(wait_payload.get("wait_mode") or "all").strip()
    wait_mode = raw_wait_mode if raw_wait_mode in {"all", "any"} else "all"
    tool_name = str(
        wait_payload.get("tool_name")
        or ext_receipt.get("tool_name")
        or ref_receipt.get("tool_name")
        or fallback_tool_name
    ).strip()
    raw_map_config = wait_payload.get("map_config")
    map_config = dict(raw_map_config) if isinstance(raw_map_config, Mapping) else None
    return child_ids, wait_mode, tool_name, map_config


async def _load_terminal_child_delegation_result(
    db: AsyncSession,
    *,
    child_runs: Mapping[str, AgentRun],
    deliver_ids: Sequence[str],
    pending_ids: Sequence[str],
    delegation_payload: Mapping[str, Any],
    artifact_settings: ArtifactStorageSettings | None = None,
) -> str:
    """加载已全部终态的子任务真实回复并按标准委派返回格式构造工具回执（优先复用单一真相源构建器）。"""
    ordered_children = [child_runs[cid] for cid in deliver_ids if cid in child_runs]
    if (builder := get_delegation_deliveries_builder()) is not None:
        results = await builder(db, ordered_children, artifact_settings=artifact_settings)
    else:
        answer_by_run: dict[str, str] = {}
        if deliver_ids:
            msg_rows = (
                await db.execute(
                    select(AgentRunMessage.run_id, AgentRunMessage.content)
                    .where(
                        AgentRunMessage.run_id.in_(list(deliver_ids)),
                        AgentRunMessage.role == MessageRole.ASSISTANT,
                        AgentRunMessage.is_deleted == 0,
                    )
                    .order_by(AgentRunMessage.id.asc())
                )
            ).all()
            for rid, content in msg_rows:
                if isinstance(content, str):
                    answer_by_run[str(rid)] = content

        results = []
        for child in ordered_children:
            item: dict[str, Any] = {
                "run_id": child.id,
                "thread_id": child.thread_id,
                "agent_id": child.agent_id,
                "name": child.display_name or f"子代理 #{child.id[:8]}",
                "task": child.display_name or "",
                "state": str(child.state),
                "answer": answer_by_run.get(child.id, ""),
            }
            if child.failure_code:
                item["failure_code"] = child.failure_code
            results.append(item)

    wait_mode = str(delegation_payload.get("wait_mode") or "all")
    resolution: dict[str, Any] = {
        "decision": "resolve",
        "wait_mode": wait_mode,
        "results": results,
        "pending_run_ids": list(pending_ids),
    }
    with suppress(ValueError, KeyError):
        return format_deferred_resume_result(InterruptKind.DELEGATION, delegation_payload, resolution)
    if wait_mode == "any" or pending_ids:
        return json.dumps({"wait": wait_mode, "results": results, "pending_run_ids": list(pending_ids)}, ensure_ascii=False)
    return json.dumps(results, ensure_ascii=False)


async def _recover_planned_tool_step(
    ctx: RunExecutionContext,
    base_snap: RunStepSnapshot,
    state: HarnessState,
    decoded_cursor: StepCursor,
    *,
    source_step_id: str,
) -> PreparedExecution | AgentRun:
    """Stage 2D 逐项恢复：基于 yp_run_tool_action 台账与 RecoveryPolicy 复用已定态、重试未发送/幂等/安全读，并对不可逆 UNKNOWN 挂起人工核对。"""
    assert state.messages and isinstance(state.messages[-1], ModelResponse) and state.messages[-1].tool_calls
    last_resp = state.messages[-1]
    tool_aliases = ctx.resolved_toolset.aliases
    tool_specs = ctx.resolved_toolset.tool_specs
    interrupt_on = ctx.resolved_toolset.interrupt_on

    # 1) 读取计划步骤对应的全部操作台账（含人工重做派生的替代动作）
    step_actions: list[RunToolAction] = []
    replacement_actions: dict[str, RunToolAction] = {}
    async with ctx.sessions() as db:
        step_actions = await list_step_tool_actions(
            db,
            tenant_id=ctx.attempt.tenant_id,
            run_id=ctx.run_id,
            committed_step_id=source_step_id,
        )
        for act in step_actions:
            rec = (act.external_receipt or {}).get("reconciliation") if isinstance(act.external_receipt, Mapping) else None
            superseded_id = rec.get("superseded_by_action_id") if isinstance(rec, Mapping) else None
            if isinstance(superseded_id, str) and superseded_id:
                rep = await db.get(RunToolAction, superseded_id)
                if rep is not None and rep.run_id == ctx.run_id and int(rep.tenant_id) == ctx.attempt.tenant_id:
                    replacement_actions[act.id] = rep

    # 2) 无操作台账（升级前历史快照或纯只读无追踪批次）沿用保守兜底，确保向前向后兼容
    if not step_actions:
        if decoded_cursor.pending_tool_calls:
            has_unsafe_write = any(bool(item.get("unsafe_write", True)) for item in decoded_cursor.pending_tool_calls)
        else:
            has_unsafe_write = False
            for tc in last_resp.tool_calls:
                resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
                spec = tool_specs.get(resolved_name) or tool_specs.get(tc.tool_name)
                if spec is None or spec.effect == ToolEffect.WRITE or spec.recovery == RecoveryPolicy.MANUAL:
                    has_unsafe_write = True
                    break
        if has_unsafe_write:
            existing_unconfirmed = {
                (str(e.get("call_id") or ""), str(e.get("name") or ""))
                for e in state.unconfirmed_writes
                if isinstance(e, Mapping)
            }
            cursor_pending_by_id = {
                str(item.get("call_id") or ""): item
                for item in decoded_cursor.pending_tool_calls
                if isinstance(item, Mapping)
            }
            for tc in last_resp.tool_calls:
                resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
                spec = tool_specs.get(resolved_name) or tool_specs.get(tc.tool_name)
                planned_item = cursor_pending_by_id.get(tc.tool_call_id)
                is_unsafe = (
                    bool(planned_item.get("unsafe_write", True))
                    if planned_item is not None
                    else (spec is None or spec.effect == ToolEffect.WRITE or spec.recovery == RecoveryPolicy.MANUAL)
                )
                if is_unsafe:
                    key = (tc.tool_call_id, resolved_name)
                    if key not in existing_unconfirmed:
                        existing_unconfirmed.add(key)
                        state.unconfirmed_writes.append(
                            {
                                "call_id": tc.tool_call_id,
                                "name": resolved_name,
                                "args": tc.args_as_dict(),
                            }
                        )
            state.messages.append(
                ModelRequest(
                    parts=[
                        ToolReturnPart(
                            tool_name=tc.tool_name or "unknown",
                            content=_FAILOVER_WRITE_TOOL_NOTE,
                            tool_call_id=tc.tool_call_id,
                            outcome="failed",
                            metadata={"is_error": True, "failover_recovery": True},
                        )
                        for tc in last_resp.tool_calls
                    ]
                )
            )
        else:
            state.messages = strip_unclosed_trailing_tool_calls(state.messages)
        if isinstance(ctx.run.task_list, dict):
            for cap in ctx.resolved_toolset.capabilities:
                if isinstance(cap, Planning) and isinstance(cap.store, RunPlanStore):
                    cap.store.hydrate_snapshot(ctx.run.task_list)
        ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = state, base_snap.id, base_snap.step_index
        return PreparedExecution(
            state=state,
            parent_checkpoint_id=base_snap.id,
            step_index=base_snap.step_index,
            resume_interrupt=None,
            resumed_from_drain=True,
            resumed_cursor=decoded_cursor,
        )

    # 3) 逐项按台账事实与 RecoveryPolicy 分类决策
    by_seq: dict[int, RunToolAction] = {int(a.step_seq): a for a in step_actions}
    by_call_id: dict[str, RunToolAction] = {a.tool_call_id: a for a in step_actions}
    resolved_parts: dict[str, ToolReturnPart] = {}
    retry_items: list[tuple[ToolCallPart, ToolSpec | None, str | None, bool]] = []
    deferred_delegations: list[tuple[ToolCallPart, RunToolAction, list[str], str, str, dict[str, Any] | None]] = []
    unknown_actions: list[RunToolAction] = []
    idempotent_to_reopen: list[str] = []
    dispatching_to_unknown: list[tuple[str, str]] = []
    unstarted_to_settle: list[
        tuple[str, ToolActionState, ToolFailureDisposition | None, str | None, dict[str, Any], Sequence[str], int | None]
    ] = []
    action_snapshots: dict[str, tuple[str, int]] = {}
    action_auth_refs: dict[str, str] = {}
    now = shanghai_now(naive=True)

    for idx, tc in enumerate(last_resp.tool_calls):
        resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
        spec = tool_specs.get(resolved_name) or tool_specs.get(tc.tool_name)
        act = by_seq.get(idx) or by_call_id.get(tc.tool_call_id)
        if act is not None and act.id in replacement_actions:
            act = replacement_actions[act.id]
        if act is not None:
            action_snapshots[act.id] = (act.state, int(act.version))
            if isinstance(act.auth_ref, str) and act.auth_ref.startswith("interrupt:"):
                action_auth_refs[act.id] = act.auth_ref

        if act is None:
            # 未入台账的安全读或控制工具：允许在复核授权后重试
            is_safe_read = spec is not None and spec.effect == ToolEffect.READ and spec.recovery == RecoveryPolicy.SAFE
            if is_safe_read:
                retry_items.append((tc, spec, None, False))
            else:
                resolved_parts[tc.tool_call_id] = ToolReturnPart(
                    tool_name=tc.tool_name or "unknown",
                    content=_FAILOVER_WRITE_TOOL_NOTE,
                    tool_call_id=tc.tool_call_id,
                    outcome="failed",
                    metadata={"is_error": True, "failover_recovery": True},
                )
            continue

        result_ref = act.result_ref if isinstance(act.result_ref, Mapping) else {}
        ext_receipt = act.external_receipt if isinstance(act.external_receipt, Mapping) else {}
        reconciliation = ext_receipt.get("reconciliation") if isinstance(ext_receipt.get("reconciliation"), Mapping) else None

        if act.state == ToolActionState.SUCCEEDED.value:
            is_deferred_wait = (
                result_ref.get("deferred") == "CallDeferred"
                or bool(result_ref.get("requires_wait_interrupt"))
            )
            if is_deferred_wait:
                child_ids, wait_mode, del_tool_name, map_config = _extract_deferred_delegation_info(
                    act,
                    fallback_tool_name=resolved_name,
                )
                deferred_delegations.append((tc, act, child_ids, wait_mode, del_tool_name, map_config))
            else:
                resolved_parts[tc.tool_call_id] = ToolReturnPart(
                    tool_name=tc.tool_name,
                    content=result_ref.get("content", ""),
                    tool_call_id=tc.tool_call_id,
                    outcome="success",
                    metadata={
                        **(dict(result_ref["metadata"]) if isinstance(result_ref.get("metadata"), Mapping) else {}),
                        "reused_from_ledger": True,
                        "action_id": act.id,
                    },
                )
        elif act.state == ToolActionState.REJECTED.value:
            resolved_parts[tc.tool_call_id] = ToolReturnPart(
                tool_name=tc.tool_name,
                content=str(result_ref.get("content") or "该操作已被拒绝，未执行。"),
                tool_call_id=tc.tool_call_id,
                outcome="denied",
                metadata={"reused_from_ledger": True, "action_id": act.id},
            )
        elif act.state == ToolActionState.FAILED.value and act.failure_disposition == ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE.value:
            resolved_parts[tc.tool_call_id] = ToolReturnPart(
                tool_name=tc.tool_name,
                content=str(result_ref.get("content") or "远端已确认该操作失败，未重复派发。"),
                tool_call_id=tc.tool_call_id,
                outcome="failed",
                metadata={"is_error": True, "reused_from_ledger": True, "action_id": act.id},
            )
        elif act.state == ToolActionState.FAILED.value and act.failure_disposition == ToolFailureDisposition.NOT_SENT.value:
            if result_ref.get("reconciled") is True and not result_ref.get("retry_requested"):
                resolved_parts[tc.tool_call_id] = ToolReturnPart(
                    tool_name=tc.tool_name,
                    content=str(result_ref.get("content") or "人工核对确认未执行（未重试）。"),
                    tool_call_id=tc.tool_call_id,
                    outcome="failed",
                    metadata={"is_error": True, "reconciled": True, "action_id": act.id},
                )
            else:
                retry_items.append((tc, spec, act.id, False))
        elif act.state in (ToolActionState.PREPARED.value, ToolActionState.AUTHORIZED.value, ToolActionState.WAITING_APPROVAL.value):
            already_authorized = act.state == ToolActionState.AUTHORIZED.value
            retry_items.append((tc, spec, act.id, already_authorized))
        elif act.state == ToolActionState.DISPATCHING.value:
            recovery_mode = act.recovery or (spec.recovery.value if spec is not None else RecoveryPolicy.MANUAL.value)
            live_allows_idempotent = spec is not None and spec.definition.recovery == RecoveryPolicy.IDEMPOTENT
            within_dedup_window = (
                act.dispatched_at is not None and (now - act.dispatched_at).total_seconds() <= IDEMPOTENT_DEDUP_WINDOW_SECONDS
            )
            if recovery_mode == RecoveryPolicy.IDEMPOTENT.value and live_allows_idempotent and within_dedup_window:
                idempotent_to_reopen.append(act.id)
                retry_items.append((tc, spec, act.id, True))
            else:
                reason = (
                    "idempotent_dedup_window_expired"
                    if (recovery_mode == RecoveryPolicy.IDEMPOTENT.value and live_allows_idempotent)
                    else "worker_failover_uncertain"
                )
                dispatching_to_unknown.append((act.id, reason))
                unknown_actions.append(act)
        elif act.state == ToolActionState.UNKNOWN.value:
            if isinstance(reconciliation, Mapping) and reconciliation.get("outcome") == "close_unresolved":
                resolved_parts[tc.tool_call_id] = ToolReturnPart(
                    tool_name=tc.tool_name,
                    content=str(result_ref.get("content") or "人工已确认将该不确定操作结束为未解决状态，禁止自动重试。"),
                    tool_call_id=tc.tool_call_id,
                    outcome="failed",
                    metadata={"is_error": True, "unresolved_closed": True, "action_id": act.id},
                )
            else:
                unknown_actions.append(act)

    # 4) 落盘 DISPATCHING -> UNKNOWN / IDEMPOTENT reopen 状态迁移，并经纯领域恢复矩阵裁决是否进入人工核对
    if dispatching_to_unknown or idempotent_to_reopen:
        async with ctx.sessions.begin() as db:
            for act_id, reason in dispatching_to_unknown:
                await mark_dispatching_action_unknown(db, act_id, tenant_id=ctx.attempt.tenant_id, reason=reason)
            for act_id in idempotent_to_reopen:
                await reopen_idempotent_action_for_retry(db, act_id, attempt=ctx.attempt)
                reopened = await db.get(RunToolAction, act_id, populate_existing=True)
                if reopened is not None:
                    action_snapshots[act_id] = (reopened.state, int(reopened.version))

    inv_projections = [
        InvocationRecoveryState(
            action_id=act.id,
            state=act.state,
            recovery=act.recovery or RecoveryPolicy.MANUAL.value,
            effect=act.effect or ToolEffect.WRITE.value,
            failure_disposition=act.failure_disposition,
            within_idempotent_window=(
                act.dispatched_at is not None and (now - act.dispatched_at).total_seconds() <= IDEMPOTENT_DEDUP_WINDOW_SECONDS
            ),
            reconciled_closed=bool(
                (isinstance(act.result_ref, Mapping) and act.result_ref.get("reconciled") is True)
                or (
                    isinstance(act.external_receipt, Mapping)
                    and isinstance(act.external_receipt.get("reconciliation"), Mapping)
                    and act.external_receipt["reconciliation"].get("outcome") == "close_unresolved"
                )
            ),
            reconciled_retry_requested=bool(isinstance(act.result_ref, Mapping) and act.result_ref.get("retry_requested")),
        )
        for raw_act in step_actions
        for act in (replacement_actions.get(raw_act.id, raw_act),)
    ]
    step_recovery_decision = decide_recovery(
        ctx.run.state,
        decoded_cursor,
        inv_projections,
        ExecutionOwnershipState(
            has_checkpoint=True,
            checkpoint_id=base_snap.id,
            snapshot_matches_run=(base_snap.run_id == ctx.run_id),
            cursor_valid=True,
            worker_alive=False,
            lease_expired=True,
        ),
        CancellationState(
            cancel_requested=(ctx.run.state == RunState.CANCEL_REQUESTED),
            already_cancelled=(ctx.run.state == RunState.CANCELLED),
        ),
        RetryBudget(
            recovery_attempt=0,
            max_recovery_attempts=max(1, ctx.settings.worker.max_recovery_attempts),
            completion_guard_retries=decoded_cursor.completion_guard_retries,
        ),
    )

    # 5) 存在不可逆或超期 UNKNOWN 操作 -> 绝不自动重试、绝不伪造成功，挂起人工核对中断
    if unknown_actions or step_recovery_decision.action == RecoveryAction.RECONCILE_EFFECT:
        async with ctx.sessions() as db:
            refreshed_unknowns = [
                refreshed
                for act in unknown_actions
                if (refreshed := await db.get(RunToolAction, act.id)) is not None
            ]
        raw_payload = {
            "committed_step_id": source_step_id,
            "actions": [build_reconciliation_action_item(act) for act in refreshed_unknowns],
        }
        return await _pause_recovery_interrupt(
            ctx,
            base_snap=base_snap,
            state=state,
            kind=InterruptKind.TOOL_RECONCILIATION,
            raw_payload=raw_payload,
            extra_pending={"committed_step_id": source_step_id},
        )

    # 5b) 同步委派（CallDeferred）台账已落 SUCCEEDED 但在等待快照落盘前崩溃 -> 绝不补空字符串提前唤醒模型！
    if deferred_delegations:
        for tc, act, child_ids, wait_mode, del_tool_name, map_config in deferred_delegations:
            effective_child_ids = list(child_ids)
            async with ctx.sessions() as db:
                if not effective_child_ids:
                    fallback_rows = (
                        await db.scalars(
                            select(AgentRun.id)
                            .where(
                                AgentRun.parent_run_id == ctx.run_id,
                                AgentRun.is_deleted == 0,
                            )
                            .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                        )
                    ).all()
                    effective_child_ids = [str(cid) for cid in fallback_rows if cid]
                if not effective_child_ids:
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content="同步委派缺少已落库的子任务回执，拒绝伪造空成功响应。",
                        tool_call_id=tc.tool_call_id,
                        outcome="failed",
                        metadata={"is_error": True, "reused_from_ledger": True, "action_id": act.id},
                    )
                    continue
                child_runs = {
                    item.id: item
                    for item in (
                        await db.scalars(
                            select(AgentRun).where(AgentRun.id.in_(effective_child_ids))
                        )
                    ).all()
                }
                terminal_ids = [cid for cid in effective_child_ids if cid in child_runs and child_runs[cid].state in TERMINAL_STATES]
                pending_ids = [cid for cid in effective_child_ids if cid not in child_runs or child_runs[cid].state not in TERMINAL_STATES]
                all_ready = bool(terminal_ids) if wait_mode == "any" else (len(terminal_ids) == len(effective_child_ids) and not pending_ids)
                delegation_payload: dict[str, Any] = {
                    "child_run_ids": effective_child_ids,
                    "wait_mode": wait_mode,
                    "tool_call_id": tc.tool_call_id,
                    "tool_name": del_tool_name,
                }
                if map_config is not None:
                    delegation_payload["map_config"] = map_config
                if all_ready and not (del_tool_name == "map_subagents" and iter_interrupt_persisted_listeners()):
                    deliver_ids = terminal_ids if wait_mode == "any" else effective_child_ids
                    real_content = await _load_terminal_child_delegation_result(
                        db,
                        child_runs=child_runs,
                        deliver_ids=deliver_ids,
                        pending_ids=pending_ids,
                        delegation_payload=delegation_payload,
                        artifact_settings=ctx.settings.artifact,
                    )
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=real_content,
                        tool_call_id=tc.tool_call_id,
                        outcome="success",
                        metadata={"reused_from_ledger": True, "recovered_delegation": True, "action_id": act.id},
                    )
                    continue
            # 尚有未终态子任务（或需由已注册委派监听器完成 map 聚合）：重建并挂起 DELEGATION 等待中断，绝不重复派生子任务
            return await _pause_recovery_interrupt(
                ctx,
                base_snap=base_snap,
                state=state,
                kind=InterruptKind.DELEGATION,
                raw_payload=delegation_payload,
                extra_pending={"deferred_call": {"tool_call_id": tc.tool_call_id, "tool_name": tc.tool_name}},
            )

    # 6) 逐项复核授权并仅执行可重试项（已定态项绝不重复执行）
    if retry_items:
        approval_needed: list[tuple[ToolCallPart, ToolSpec | None, str | None, dict[str, Any]]] = []
        executable_items: list[tuple[ToolCallPart, ToolSpec | None, str | None, bool, dict[str, Any]]] = []
        recovered_approved_evidence: dict[str, ApprovedActionEvidence] = {}
        needed_interrupt_ids = {
            action_auth_refs[act_id][len("interrupt:") :].strip()
            for _tc, _spec, act_id, already_auth in retry_items
            if already_auth and act_id is not None and act_id in action_auth_refs
        }
        needed_interrupt_ids.discard("")
        loaded_interrupts: dict[str, RunInterrupt] = {}
        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None:
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "runtime_error", redis_enabled=ctx.settings.run.redis_enabled)
            live_facts = await resolve_run_policy_facts(db, current_run, settings=ctx.settings)
            live_session_allowed = frozenset(await allowed_session_tools(db, current_run, run_settings=ctx.settings.run))
            if needed_interrupt_ids:
                intr_rows = (
                    await db.scalars(
                        select(RunInterrupt).where(
                            RunInterrupt.id.in_(needed_interrupt_ids),
                            RunInterrupt.run_id == ctx.run_id,
                            RunInterrupt.tenant_id == ctx.attempt.tenant_id,
                            RunInterrupt.is_deleted == 0,
                        )
                    )
                ).all()
                loaded_interrupts = {row.id: row for row in intr_rows}
        principal = live_facts.principal

        for tc, spec, act_id, already_authorized in retry_items:
            effective_already_authorized = False
            if already_authorized and act_id is not None and act_id in action_auth_refs:
                intr_id = action_auth_refs[act_id][len("interrupt:") :].strip()
                intr_row = loaded_interrupts.get(intr_id)
                restored_ev: ApprovedActionEvidence | None = None
                if intr_row is not None and intr_row.state == InterruptState.RESOLVED:
                    for raw_act in (intr_row.payload or {}).get("actions") or ():
                        if not isinstance(raw_act, Mapping):
                            continue
                        if raw_act.get("call_id") == tc.tool_call_id or (
                            isinstance(raw_act.get("action_id"), str) and raw_act.get("action_id") == act_id
                        ):
                            restored_ev = ApprovedActionEvidence.from_binding_dict(
                                intr_row.id,
                                tc.tool_call_id,
                                raw_act.get("binding"),
                            )
                            break
                if restored_ev is not None:
                    recovered_approved_evidence[tc.tool_call_id] = restored_ev
                    effective_already_authorized = True
            resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
            if not live_facts.principal_active:
                return await finish_interrupted(
                    ctx.sessions, ctx.run_id, ctx.attempt, "agent_access_revoked", redis_enabled=ctx.settings.run.redis_enabled
                )
            parsed_args, args_err_msg = _safe_tool_call_args_dict(tc)
            if parsed_args is None:
                err_text = args_err_msg or "工具参数反序列化失败，未执行。"
                if act_id is not None:
                    snap_state_ver = action_snapshots.get(act_id)
                    unstarted_to_settle.append(
                        (
                            act_id,
                            ToolActionState.FAILED,
                            ToolFailureDisposition.NOT_SENT,
                            None,
                            {"error": "invalid_arguments", "content": err_text, "tool_name": resolved_name},
                            (snap_state_ver[0],) if snap_state_ver is not None else UNSTARTED_ACTION_STATES,
                            snap_state_ver[1] if snap_state_ver is not None else None,
                        )
                    )
                resolved_parts[tc.tool_call_id] = ToolReturnPart(
                    tool_name=tc.tool_name,
                    content=err_text,
                    tool_call_id=tc.tool_call_id,
                    outcome="failed",
                    metadata={"is_error": True},
                )
                continue
            if spec is not None:
                live_dec = compose_tool_authorization(spec.definition, principal=principal, facts=live_facts)
                eff_dec = tighten_authorization_decisions(spec.decision, live_dec)
                if eff_dec.is_denied:
                    denial_content = build_auth_denial_json(eff_dec, spec.display_name or resolved_name)
                    if act_id is not None:
                        snap_state_ver = action_snapshots.get(act_id)
                        unstarted_to_settle.append(
                            (
                                act_id,
                                ToolActionState.REJECTED,
                                None,
                                f"policy:{eff_dec.reason.value}",
                                {"error": eff_dec.reason.value, "content": denial_content, "tool_name": resolved_name},
                                (snap_state_ver[0],) if snap_state_ver is not None else UNSTARTED_ACTION_STATES,
                                snap_state_ver[1] if snap_state_ver is not None else None,
                            )
                        )
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=denial_content,
                        tool_call_id=tc.tool_call_id,
                        outcome="denied",
                        metadata={"is_error": True},
                    )
                    continue
                needs_approval = (eff_dec.requires_approval or bool(interrupt_on.get(resolved_name))) and (
                    not effective_already_authorized and resolved_name not in live_session_allowed
                )
                if needs_approval:
                    approval_needed.append((tc, spec, act_id, parsed_args))
                    continue
            executable_items.append((tc, spec, act_id, effective_already_authorized, parsed_args))

        if unstarted_to_settle:
            async with ctx.sessions.begin() as db:
                for settle_act_id, outcome_state, disp, auth_ref_val, res_ref_val, exp_states, exp_ver in unstarted_to_settle:
                    await settle_unstarted_action(
                        db,
                        settle_act_id,
                        tenant_id=ctx.attempt.tenant_id,
                        attempt=ctx.attempt,
                        outcome=outcome_state,
                        failure_disposition=disp,
                        auth_ref=auth_ref_val,
                        result_ref=res_ref_val,
                        expected_states=exp_states,
                        expected_version=exp_ver,
                    )
            unstarted_to_settle.clear()

        if approval_needed:
            ttl_seconds, interrupt_expires_at = compute_approval_interrupt_expiry(ctx.settings.run)
            approval_actions: list[dict[str, Any]] = []
            for tc, spec, act_id, parsed_args in approval_needed:
                resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
                norm_args, _, _ = canonicalize_tool_arguments(parsed_args)
                entry: dict[str, Any] = {
                    "name": resolved_name,
                    "call_id": tc.tool_call_id,
                    "binding": build_action_binding_payload(
                        spec,
                        principal=principal,
                        args=norm_args,
                        tool_name=resolved_name,
                        expires_at=interrupt_expires_at,
                    ),
                }
                if act_id:
                    entry["action_id"] = act_id
                if spec is not None and spec.display_name:
                    entry["display_name"] = spec.display_name
                if prev := approval_preview(norm_args, tool_name=resolved_name):
                    entry["preview"] = prev
                approval_actions.append(entry)
            return await _pause_recovery_interrupt(
                ctx,
                base_snap=base_snap,
                state=state,
                kind=InterruptKind.TOOL_APPROVAL,
                raw_payload={"actions": approval_actions},
                ttl_seconds=ttl_seconds,
                expires_at=interrupt_expires_at,
            )

        sem = asyncio.Semaphore(ctx.settings.run.tool_call_concurrency)
        managed_names = frozenset(n for n, s in tool_specs.items() if s.tool_id is not None)
        retry_unknowns: list[RunToolAction] = []
        base_recovery_ctx = _build_recovery_run_context(ctx)
        async with _RecoveryToolInvoker(ctx.resolved_toolset, base_ctx=base_recovery_ctx) as invoker:
            for tc, spec, act_id, already_authorized, parsed_args in executable_items:
                resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
                invoke_handler = await invoker.resolve(resolved_name, tc.tool_name, tool_call_id=tc.tool_call_id)
                if invoke_handler is None:
                    unavailable_msg = f"工具 {resolved_name} 当前不可用，未执行。"
                    if act_id is not None:
                        snap_state_ver = action_snapshots.get(act_id)
                        unstarted_to_settle.append(
                            (
                                act_id,
                                ToolActionState.FAILED,
                                ToolFailureDisposition.NOT_SENT,
                                None,
                                {"error": "tool_unavailable", "content": unavailable_msg, "tool_name": resolved_name},
                                (snap_state_ver[0],) if snap_state_ver is not None else UNSTARTED_ACTION_STATES,
                                snap_state_ver[1] if snap_state_ver is not None else None,
                            )
                        )
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=unavailable_msg,
                        tool_call_id=tc.tool_call_id,
                        outcome="failed",
                        metadata={"is_error": True},
                    )
                    continue

                approved_ids = {tc.tool_call_id} if already_authorized else set()
                try:
                    raw_out = await run_governed_tool_call(
                        sessions=ctx.sessions,
                        run_id=ctx.run_id,
                        owner_id=ctx.run.owner_id,
                        lease_token=ctx.lease_token,
                        settings=ctx.settings,
                        call=tc,
                        args=parsed_args,
                        handler=invoke_handler,
                        spec=spec,
                        active_skill_allowed=None,
                        managed_tool_names=managed_names,
                        session_allowed_names=live_session_allowed,
                        approved_call_ids=approved_ids,
                        approved_evidence=recovered_approved_evidence,
                        action_id=act_id,
                        tool_call_semaphore=sem,
                        tool_timeout_seconds=ctx.run.tool_timeout_seconds,
                        batch_size=len(last_resp.tool_calls),
                        action_batch_size=len(last_resp.tool_calls),
                        control_plane=False,
                    )
                except CallDeferred as deferred_exc:
                    meta = deferred_exc.metadata if isinstance(deferred_exc.metadata, Mapping) else {}
                    raw_kind = str(meta.get("interrupt_kind") or "")
                    if raw_kind:
                        defer_kind = InterruptKind(raw_kind)
                        defer_payload = {k: v for k, v in (meta.get("payload") or {}).items() if k != "kind"}
                        return await _pause_recovery_interrupt(
                            ctx,
                            base_snap=base_snap,
                            state=state,
                            kind=defer_kind,
                            raw_payload=defer_payload,
                            extra_pending={"deferred_call": {"tool_call_id": tc.tool_call_id, "tool_name": tc.tool_name}},
                        )
                    raise
                except ToolFailed as tf_exc:
                    if act_id is not None:
                        async with ctx.sessions() as db:
                            checked = await db.get(RunToolAction, act_id)
                        if checked is not None and checked.state == ToolActionState.UNKNOWN.value:
                            retry_unknowns.append(checked)
                            continue
                        if checked is not None and checked.state in UNSTARTED_ACTION_STATES:
                            unstarted_to_settle.append(
                                (
                                    act_id,
                                    ToolActionState.FAILED,
                                    ToolFailureDisposition.NOT_SENT,
                                    None,
                                    {"error": "tool_failed_before_dispatch", "content": str(tf_exc), "tool_name": resolved_name},
                                    (checked.state,),
                                    int(checked.version),
                                )
                            )
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=str(tf_exc),
                        tool_call_id=tc.tool_call_id,
                        outcome="failed",
                        metadata={"is_error": True},
                    )
                    continue
                except ModelRetry as mr_exc:
                    if act_id is not None:
                        async with ctx.sessions() as db:
                            checked = await db.get(RunToolAction, act_id)
                        if checked is not None and checked.state in UNSTARTED_ACTION_STATES:
                            unstarted_to_settle.append(
                                (
                                    act_id,
                                    ToolActionState.FAILED,
                                    ToolFailureDisposition.NOT_SENT,
                                    None,
                                    {"error": "model_retry_before_dispatch", "content": mr_exc.message, "tool_name": resolved_name},
                                    (checked.state,),
                                    int(checked.version),
                                )
                            )
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=mr_exc.message,
                        tool_call_id=tc.tool_call_id,
                        outcome="failed",
                        metadata={"is_error": True},
                    )
                    continue

                if isinstance(raw_out, ToolDenied):
                    if act_id is not None:
                        async with ctx.sessions() as db:
                            checked = await db.get(RunToolAction, act_id)
                        if checked is not None and checked.state in UNSTARTED_ACTION_STATES:
                            unstarted_to_settle.append(
                                (
                                    act_id,
                                    ToolActionState.REJECTED,
                                    None,
                                    None,
                                    {"error": "tool_denied", "content": raw_out.message, "tool_name": resolved_name},
                                    (checked.state,),
                                    int(checked.version),
                                )
                            )
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=raw_out.message,
                        tool_call_id=tc.tool_call_id,
                        outcome="denied",
                    )
                elif isinstance(raw_out, ToolReturn):
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=raw_out.return_value,
                        tool_call_id=tc.tool_call_id,
                        metadata=raw_out.metadata if isinstance(raw_out.metadata, dict) else None,
                        outcome="success",
                    )
                elif isinstance(raw_out, ToolReturnPart):
                    resolved_parts[tc.tool_call_id] = raw_out
                else:
                    resolved_parts[tc.tool_call_id] = ToolReturnPart(
                        tool_name=tc.tool_name,
                        content=raw_out,
                        tool_call_id=tc.tool_call_id,
                        outcome="success",
                    )

        if unstarted_to_settle:
            async with ctx.sessions.begin() as db:
                for settle_act_id, outcome_state, disp, auth_ref_val, res_ref_val, exp_states, exp_ver in unstarted_to_settle:
                    await settle_unstarted_action(
                        db,
                        settle_act_id,
                        tenant_id=ctx.attempt.tenant_id,
                        attempt=ctx.attempt,
                        outcome=outcome_state,
                        failure_disposition=disp,
                        auth_ref=auth_ref_val,
                        result_ref=res_ref_val,
                        expected_states=exp_states,
                        expected_version=exp_ver,
                    )
            unstarted_to_settle.clear()

        if retry_unknowns:
            raw_payload = {
                "committed_step_id": source_step_id,
                "actions": [build_reconciliation_action_item(act) for act in retry_unknowns],
            }
            return await _pause_recovery_interrupt(
                ctx,
                base_snap=base_snap,
                state=state,
                kind=InterruptKind.TOOL_RECONCILIATION,
                raw_payload=raw_payload,
                extra_pending={"committed_step_id": source_step_id},
            )

    # 7) 按原计划顺序补齐全部 ToolReturnPart 并原子提交恢复后的 action 步骤快照
    ordered_parts = [resolved_parts[tc.tool_call_id] for tc in last_resp.tool_calls if tc.tool_call_id in resolved_parts]
    state.messages.append(ModelRequest(parts=ordered_parts))
    next_cursor = StepCursor(
        phase=CursorPhase.BEFORE_MODEL,
        acked_steer_count=decoded_cursor.acked_steer_count,
        acked_inbox_seq=decoded_cursor.acked_inbox_seq,
        model_steps_used=decoded_cursor.model_steps_used,
        completion_guard_retries=state.completion_guard_retries,
        guard_checked=False,
    )
    state.cursor = next_cursor.to_dict()
    async with ctx.sessions.begin() as db:
        action_snap = await save_step_snapshot(
            db,
            thread_id=ctx.thread_id,
            run_id=ctx.run_id,
            owner_id=ctx.run.owner_id,
            node_name="action",
            step_index=base_snap.step_index + 1,
            state=state,
            parent_checkpoint_id=base_snap.id,
            metadata=ctx.runtime_config.snapshot_metadata(),
            tenant_id=ctx.attempt.tenant_id,
        )
        await commit_run_step(
            db,
            ctx.attempt,
            snapshot_id=action_snap.id,
            expected_prev_checkpoint_id=ctx.run.checkpoint_id,
        )
    ctx.run.checkpoint_id = action_snap.id
    if isinstance(ctx.run.task_list, dict):
        for cap in ctx.resolved_toolset.capabilities:
            if isinstance(cap, Planning) and isinstance(cap.store, RunPlanStore):
                cap.store.hydrate_snapshot(ctx.run.task_list)
    ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = state, action_snap.id, action_snap.step_index
    return PreparedExecution(
        state=state,
        parent_checkpoint_id=action_snap.id,
        step_index=action_snap.step_index,
        resume_interrupt=None,
        resumed_from_drain=True,
        resumed_cursor=next_cursor,
    )


async def reconcile_checkpoint(ctx: RunExecutionContext) -> PreparedExecution | AgentRun:
    """从单库 RunStepSnapshot 直接装载恢复态或上一闭合步骤快照（零事件磁带拼接）。"""
    if ctx.resume:
        if ctx.interrupt is None or not ctx.run.checkpoint_id:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
        handler = get_interrupt_handler(ctx.interrupt.kind)
        interrupt_allowed_names = {name for name, gated in ctx.resolved_toolset.interrupt_on.items() if gated}
        state: HarnessState | None = None
        async with ctx.sessions() as db:
            snapshot = await load_step_snapshot(db, ctx.run.checkpoint_id, thread_id=ctx.thread_id)
            if snapshot is None or snapshot.run_id != ctx.run_id or not isinstance(snapshot.pending_interrupt_json, dict):
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
            try:
                resumed_cursor = decode_step_cursor(snapshot)
            except UnsupportedCursorVersionError:
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_error", redis_enabled=ctx.settings.run.redis_enabled)
            pending_json = dict(snapshot.pending_interrupt_json)
            raw_kind, raw_payload = pending_json.get("kind"), pending_json.get("raw_payload")
            if not isinstance(raw_kind, str) or not isinstance(raw_payload, Mapping):
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
            try:
                pending_kind = InterruptKind(raw_kind)
            except ValueError:
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
            checkpoint_valid = bool(
                snapshot.id == ctx.run.checkpoint_id
                and await handler.verify_checkpoint(
                    db,
                    ctx.run,
                    ctx.interrupt,
                    snapshot.id,
                    pending_kind,
                    dict(raw_payload),
                    interrupt_allowed_names=interrupt_allowed_names,
                )
            )
            if checkpoint_valid and pending_kind == InterruptKind.TOOL_APPROVAL:
                live_facts = await resolve_run_policy_facts(db, ctx.run, settings=ctx.settings)
                if not live_facts.principal_active:
                    checkpoint_valid = False
                else:
                    saved_actions = list((ctx.interrupt.payload or {}).get("actions") or [])
                    for act in saved_actions:
                        if not isinstance(act, Mapping):
                            checkpoint_valid = False
                            break
                        call_id = str(act.get("call_id") or "")
                        tool_name = str(act.get("name") or "")
                        ev = ApprovedActionEvidence.from_binding_dict(ctx.interrupt.id, call_id, act.get("binding"))
                        live_spec = ctx.resolved_toolset.tool_specs.get(tool_name)
                        if ev is None or live_spec is None or not verify_action_approval_evidence(
                            ev,
                            spec=live_spec,
                            principal=live_facts.principal,
                            args_digest=ev.args_digest,
                        ):
                            checkpoint_valid = False
                            break
            if checkpoint_valid:
                state = await load_harness_state(db, snapshot)
        if not checkpoint_valid or state is None:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
        async with ctx.sessions.begin() as db:
            await handler.before_resume(db, ctx.run, ctx.interrupt, lease_token=ctx.lease_token)
            if ctx.interrupt.kind == InterruptKind.USER_QUESTION and isinstance(ctx.interrupt.resolution, Mapping):
                raw_answer = ctx.interrupt.resolution.get("answer")
                answer_text = format_ask_user_resolution_text(ctx.interrupt.resolution)
                if answer_text:
                    await emit_run_sources(
                        db,
                        ctx.run,
                        [
                            RunSourceRecord(
                                source_type="ask_user_answer",
                                source_id=ctx.interrupt.id,
                                text=answer_text,
                                run_id=ctx.run_id,
                                thread_id=ctx.thread_id,
                                source_version=ctx.run_id,
                                extra={
                                    "question": (ctx.interrupt.payload or {}).get("question"),
                                    "answer": dict(raw_answer) if isinstance(raw_answer, Mapping) else {},
                                },
                            )
                        ],
                    )
        if ctx.interrupt.kind == InterruptKind.TOOL_RECONCILIATION:
            source_step_id = str((ctx.interrupt.payload or {}).get("committed_step_id") or snapshot.parent_checkpoint_id or snapshot.id)
            if state.messages and isinstance(state.messages[-1], ModelResponse) and state.messages[-1].tool_calls:
                return await _recover_planned_tool_step(
                    ctx,
                    snapshot,
                    state,
                    resumed_cursor,
                    source_step_id=source_step_id,
                )
            ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = state, snapshot.id, snapshot.step_index
            return PreparedExecution(
                state=state,
                parent_checkpoint_id=snapshot.id,
                step_index=snapshot.step_index,
                resume_interrupt=None,
                resumed_from_drain=True,
            )
        if ctx.interrupt.kind == InterruptKind.STAGNATION_ALERT:
            live = state.liveness_state
            live["stagnation_strikes"] = 0
            live["no_progress_steps"] = 0
            live["consecutive_error_count"] = 0
            live["oscillation_hits"] = 0
            live["window_tokens"] = 0
            resolution = ctx.interrupt.resolution if isinstance(ctx.interrupt.resolution, Mapping) else {}
            raw_guidance = resolution.get("guidance")
            guidance = raw_guidance.strip() if isinstance(raw_guidance, str) else ""
            resume_prompt = (
                f"[停滞告警已由用户确认恢复，新的方向指导如下]\n{guidance}"
                if guidance
                else "[停滞告警已由用户确认恢复] 请更换新思路推进任务，避免重复此前的停滞路径。"
            )
            state.messages.append(
                ModelRequest(
                    parts=[UserPromptPart(content=resume_prompt)],
                    metadata={"is_stagnation_resume": True, "interrupt_id": ctx.interrupt.id},
                )
            )
        ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = state, snapshot.id, snapshot.step_index
        return PreparedExecution(state=state, parent_checkpoint_id=snapshot.id, step_index=snapshot.step_index, resume_interrupt=(ctx.interrupt, pending_json))

    if not ctx.resume and ctx.run.checkpoint_id:
        drain_snap = ctx.drain_snapshot
        drain_state: HarnessState | None = None
        async with ctx.sessions() as db:
            if drain_snap is None:
                cand = await load_step_snapshot(db, ctx.run.checkpoint_id, thread_id=ctx.thread_id)
                if cand is not None and cand.run_id == ctx.run_id and cand.pending_interrupt_json is None:
                    drain_snap = cand
            if drain_snap is None:
                return await finish_interrupted(
                    ctx.sessions,
                    ctx.run_id,
                    ctx.attempt,
                    "checkpoint_mismatch",
                    redis_enabled=ctx.settings.run.redis_enabled,
                )
            try:
                decode_step_cursor(drain_snap)
            except UnsupportedCursorVersionError:
                return await finish_interrupted(
                    ctx.sessions,
                    ctx.run_id,
                    ctx.attempt,
                    "checkpoint_error",
                    redis_enabled=ctx.settings.run.redis_enabled,
                )
            drain_state = await load_harness_state(db, drain_snap)
            decoded_cursor = decode_step_cursor(
                drain_snap,
                legacy_has_trailing_tool_calls=bool(
                    drain_state.messages
                    and isinstance(drain_state.messages[-1], ModelResponse)
                    and drain_state.messages[-1].tool_calls
                ),
            )
        if drain_snap is not None and drain_state is not None:
            recovery_decision = decide_recovery(
                ctx.run.state,
                decoded_cursor,
                (),
                ExecutionOwnershipState(
                    has_checkpoint=True,
                    checkpoint_id=drain_snap.id,
                    snapshot_matches_run=(drain_snap.run_id == ctx.run_id),
                    cursor_valid=True,
                    worker_alive=False,
                    lease_expired=True,
                    has_pending_interrupt=False,
                ),
                CancellationState(
                    cancel_requested=(ctx.run.state == RunState.CANCEL_REQUESTED),
                    already_cancelled=(ctx.run.state == RunState.CANCELLED),
                ),
                RetryBudget(
                    recovery_attempt=0,
                    max_recovery_attempts=max(1, ctx.settings.worker.max_recovery_attempts),
                    completion_guard_retries=decoded_cursor.completion_guard_retries,
                ),
            )
            if recovery_decision.action == RecoveryAction.FAIL:
                return await finish_interrupted(
                    ctx.sessions,
                    ctx.run_id,
                    ctx.attempt,
                    "checkpoint_mismatch",
                    redis_enabled=ctx.settings.run.redis_enabled,
                )
            if decoded_cursor.phase == CursorPhase.TOOL_PLANNED:
                if not (drain_state.messages and isinstance(drain_state.messages[-1], ModelResponse) and drain_state.messages[-1].tool_calls):
                    return await finish_interrupted(
                        ctx.sessions,
                        ctx.run_id,
                        ctx.attempt,
                        "checkpoint_mismatch",
                        redis_enabled=ctx.settings.run.redis_enabled,
                    )
                return await _recover_planned_tool_step(
                    ctx,
                    drain_snap,
                    drain_state,
                    decoded_cursor,
                    source_step_id=drain_snap.id,
                )
            if isinstance(ctx.run.task_list, dict):
                for cap in ctx.resolved_toolset.capabilities:
                    if isinstance(cap, Planning) and isinstance(cap.store, RunPlanStore):
                        cap.store.hydrate_snapshot(ctx.run.task_list)
            ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = drain_state, drain_snap.id, drain_snap.step_index
            return PreparedExecution(
                state=drain_state,
                parent_checkpoint_id=drain_snap.id,
                step_index=drain_snap.step_index,
                resume_interrupt=None,
                resumed_from_drain=True,
                resumed_cursor=decoded_cursor,
            )

    base_state: HarnessState | None = None
    async with ctx.sessions() as db:
        expected_checkpoint_id, snapshot = await load_prior_committed_snapshot(db, ctx.run)
        if snapshot is not None:
            base_state = await load_harness_state(db, snapshot)
        prior_filters = [
            AgentRun.thread_id == ctx.thread_id,
            AgentRun.id != ctx.run_id,
            AgentRun.is_deleted == 0,
            AgentRun.state.in_(TERMINAL_STATES),
        ]
        if ctx.run.space_id is None:
            prior_filters.append(AgentRun.owner_id == ctx.run.owner_id)
        else:
            prior_filters.append(AgentRun.space_id == ctx.run.space_id)
        prior_run = await db.scalar(select(AgentRun).where(*prior_filters).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))

    if expected_checkpoint_id is not None and snapshot is None:
        return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)

    if base_state is None:
        base_state = HarnessState()
    parent_checkpoint_id = snapshot.id if snapshot is not None else None
    if iter_run_source_extraction_listeners():
        plain_input = extract_plain_text_input(ctx.input_content)
        if plain_input:
            async with ctx.sessions.begin() as db:
                msg_id = ctx.input_message_id
                if msg_id is None:
                    fetched_id = await db.scalar(
                        select(AgentRunMessage.id)
                        .where(
                            AgentRunMessage.run_id == ctx.run_id,
                            AgentRunMessage.role == MessageRole.USER,
                            AgentRunMessage.is_deleted == 0,
                        )
                        .order_by(AgentRunMessage.id.asc())
                        .limit(1)
                    )
                    msg_id = int(fetched_id) if fetched_id is not None else None
                if msg_id is not None:
                    await emit_run_sources(
                        db,
                        ctx.run,
                        [
                            RunSourceRecord(
                                source_type="user_prompt",
                                source_id=str(msg_id),
                                text=plain_input,
                                run_id=ctx.run_id,
                                thread_id=ctx.thread_id,
                                source_version=ctx.run_id,
                            )
                        ],
                    )
    if isinstance(ctx.run.task_list, dict):
        inherited_task_list: dict[str, Any] | None = ctx.run.task_list
    else:
        prior_task_list = prior_run.task_list if prior_run is not None else None
        prior_state = prior_run.state if prior_run is not None else RunState.COMPLETED
        inherited_task_list = prepare_inherited_task_list(prior_task_list, prior_state)
        if inherited_task_list is not None:
            async with ctx.sessions.begin() as db:
                await persist_run_task_list(db, ctx.run_id, ctx.attempt, inherited_task_list)
            await notify_run_event(ctx.run_id, redis_enabled=ctx.settings.run.redis_enabled)
    if inherited_task_list is not None:
        for cap in ctx.resolved_toolset.capabilities:
            if isinstance(cap, Planning) and isinstance(cap.store, RunPlanStore):
                cap.store.hydrate_snapshot(inherited_task_list)

    base_state.messages.extend(ctx.context_messages)
    base_state.messages.append(ModelRequest(parts=[UserPromptPart(content=ctx.input_content)]))
    base_state.active_skill_state = {"run_id": ctx.run_id, "allowed_tools": None}
    base_state.completion_guard_retries = 0
    ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = base_state, parent_checkpoint_id, 0
    return PreparedExecution(state=base_state, parent_checkpoint_id=parent_checkpoint_id, step_index=0, resume_interrupt=None)
