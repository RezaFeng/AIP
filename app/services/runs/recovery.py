# -*- coding: utf-8 -*-
"""纯领域恢复决策矩阵、步骤游标模型与不可变终态结果契约（零 DB / 零模型依赖）。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import RecoveryPolicy, ToolEffect

STEP_CURSOR_VERSION = 1


class CursorPhase(StrEnum):
    """步骤恢复游标阶段，持久化在 RunStepSnapshot.state_json["cursor"] 中。"""

    BEFORE_MODEL = "before_model"
    TOOL_PLANNED = "tool_planned"
    WAITING = "waiting"
    CANDIDATE_OUTPUT = "candidate_output"
    COMPLETED = "completed"
    TERMINAL = "terminal"


class UnsupportedCursorVersionError(RuntimeError):
    """步骤快照中的游标版本不受当前运行时支持，必须停止推进并给出可诊断原因。"""

    def __init__(self, version: Any) -> None:
        self.version = version
        super().__init__(f"不支持的步骤游标版本: {version!r}")


@dataclass(slots=True)
class StepCursor:
    """带版本的轻量恢复游标：仅记录下一动作、待处理动作身份、等待引用、已确认输入水位与预算，不重复序列化消息历史。"""

    version: int = STEP_CURSOR_VERSION
    phase: CursorPhase = CursorPhase.BEFORE_MODEL
    pending_tool_calls: list[dict[str, Any]] = field(default_factory=list)
    wait_interrupt_kind: str | None = None
    acked_steer_count: int = 0
    acked_inbox_seq: int = 0
    model_steps_used: int = 0
    completion_guard_retries: int = 0
    guard_checked: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": int(self.version),
            "phase": self.phase.value,
            "pending_tool_calls": [dict(item) for item in self.pending_tool_calls],
            "wait_interrupt_kind": self.wait_interrupt_kind,
            "acked_steer_count": int(self.acked_steer_count),
            "acked_inbox_seq": int(self.acked_inbox_seq),
            "model_steps_used": int(self.model_steps_used),
            "completion_guard_retries": int(self.completion_guard_retries),
            "guard_checked": bool(self.guard_checked),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "StepCursor":
        ver = raw.get("version")
        if type(ver) is not int or ver != STEP_CURSOR_VERSION:
            raise UnsupportedCursorVersionError(ver)
        raw_phase = raw.get("phase")
        try:
            phase = CursorPhase(str(raw_phase))
        except ValueError as exc:
            raise UnsupportedCursorVersionError(f"phase={raw_phase!r}") from exc
        raw_calls = raw.get("pending_tool_calls")
        pending_calls = [dict(item) for item in raw_calls if isinstance(item, Mapping)] if isinstance(raw_calls, list) else []
        wait_kind = raw.get("wait_interrupt_kind")
        return cls(
            version=ver,
            phase=phase,
            pending_tool_calls=pending_calls,
            wait_interrupt_kind=str(wait_kind) if isinstance(wait_kind, str) and wait_kind else None,
            acked_steer_count=max(0, int(raw.get("acked_steer_count") or 0)),
            acked_inbox_seq=max(0, int(raw.get("acked_inbox_seq") or 0)),
            model_steps_used=max(0, int(raw.get("model_steps_used") or 0)),
            completion_guard_retries=max(0, int(raw.get("completion_guard_retries") or 0)),
            guard_checked=bool(raw.get("guard_checked", False)),
        )


def decode_step_cursor_payload(
    raw_state: Mapping[str, Any] | None,
    *,
    node_name: str | None = None,
    pending_interrupt_json: Mapping[str, Any] | None = None,
    legacy_has_trailing_tool_calls: bool = False,
) -> StepCursor:
    """单一游标解码器（纯函数）：存在 cursor 时严格校验版本（未知版本失败关闭）；
    缺失 cursor 时仅保留单向历史读取兼容。
    """
    state_map = raw_state if isinstance(raw_state, Mapping) else {}
    if "cursor" in state_map and state_map["cursor"] is not None:
        raw_cursor = state_map["cursor"]
        if not isinstance(raw_cursor, Mapping):
            raise UnsupportedCursorVersionError(type(raw_cursor).__name__)
        return StepCursor.from_dict(raw_cursor)
    guard_retries = max(0, int(state_map.get("completion_guard_retries") or 0))
    if pending_interrupt_json is not None:
        raw_kind = pending_interrupt_json.get("kind") if isinstance(pending_interrupt_json, Mapping) else None
        return StepCursor(
            phase=CursorPhase.WAITING,
            wait_interrupt_kind=str(raw_kind) if isinstance(raw_kind, str) and raw_kind else None,
            completion_guard_retries=guard_retries,
        )
    if node_name in ("completed", "seed"):
        return StepCursor(phase=CursorPhase.COMPLETED, completion_guard_retries=guard_retries, guard_checked=True)
    if node_name == "interrupted":
        return StepCursor(phase=CursorPhase.TERMINAL, completion_guard_retries=guard_retries)
    if node_name == "model":
        if legacy_has_trailing_tool_calls:
            return StepCursor(phase=CursorPhase.TOOL_PLANNED, completion_guard_retries=guard_retries)
        return StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT, completion_guard_retries=guard_retries, guard_checked=False)
    return StepCursor(phase=CursorPhase.BEFORE_MODEL, completion_guard_retries=guard_retries)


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


@dataclass(frozen=True, slots=True)
class FinalResult:
    """不可变强类型终态交付结果：正常完成与故障接管恢复共享唯一提交契约（建议 4.4）。"""

    answer: str | None
    final_checkpoint_id: str | None = None
    resolved_actions: tuple[dict[str, Any], ...] = ()
    deliverables: tuple[dict[str, Any], ...] = ()
    unresolved_effects: tuple[dict[str, Any], ...] = ()
    completion_evidence: Mapping[str, Any] = field(default_factory=dict)
    usage: Mapping[str, Any] = field(default_factory=dict)

    @property
    def has_unresolved_effects(self) -> bool:
        return bool(self.unresolved_effects)
