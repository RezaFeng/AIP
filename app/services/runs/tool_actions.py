# -*- coding: utf-8 -*-
"""有副作用工具操作台账服务（Stage 2C 五边界原子状态机 + Stage 2D 对账与重试支持）。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunState, ToolActionState, ToolFailureDisposition
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunToolAction
from app.services.runs.lifecycle import (
    AttemptRef,
    RootBudgetExceededError,
    RunConflictError,
    release_root_budget_action,
    reserve_root_budget_action,
    resolve_root_run_id,
    settle_root_budget_action,
)

SETTLED_ACTION_STATES: frozenset[str] = frozenset(
    {
        ToolActionState.SUCCEEDED.value,
        ToolActionState.REJECTED.value,
        ToolActionState.FAILED.value,
    }
)
IDEMPOTENT_DEDUP_WINDOW_SECONDS = 24 * 3600


@dataclass(frozen=True, slots=True)
class PlannedToolActionInput:
    """计划提交边界传入的单条待记录工具操作输入。"""

    step_seq: int
    tool_call_id: str
    tool_name: str
    tool_version: str | None
    args_digest: str
    effect: str
    recovery: str
    auth_ref: str | None = None
    event_id: str | None = None


async def prepare_planned_tool_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
    committed_step_id: str,
    items: Sequence[PlannedToolActionInput],
) -> list[RunToolAction]:
    """边界 1（计划提交）：按 (tenant_id, run_id, committed_step_id, step_seq) 幂等写入 PREPARED 记录，重复准入沿用同一稳定 ID。"""
    if not items:
        return []
    existing_rows = list(
        (
            await db.scalars(
                select(RunToolAction)
                .where(
                    RunToolAction.tenant_id == int(tenant_id),
                    RunToolAction.run_id == run_id,
                    RunToolAction.committed_step_id == committed_step_id,
                    RunToolAction.is_deleted == 0,
                )
                .order_by(RunToolAction.step_seq.asc())
            )
        ).all()
    )
    by_seq: dict[int, RunToolAction] = {int(r.step_seq): r for r in existing_rows}
    ordered: list[RunToolAction] = []
    for item in items:
        found = by_seq.get(int(item.step_seq))
        if found is not None:
            ordered.append(found)
            continue
        row = RunToolAction(
            id=str(uuid4()),
            tenant_id=int(tenant_id),
            run_id=run_id,
            committed_step_id=committed_step_id,
            step_seq=int(item.step_seq),
            tool_call_id=item.tool_call_id,
            event_id=item.event_id,
            tool_name=item.tool_name,
            tool_version=item.tool_version,
            args_digest=item.args_digest,
            auth_ref=item.auth_ref,
            effect=item.effect,
            recovery=item.recovery,
            state=ToolActionState.PREPARED.value,
            dispatch_epoch=0,
            version=1,
            is_deleted=0,
            status=1,
        )
        db.add(row)
        by_seq[int(item.step_seq)] = row
        ordered.append(row)
    await db.flush()
    return ordered


async def list_step_tool_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
    committed_step_id: str,
) -> list[RunToolAction]:
    """按计划内顺序读取指定步骤快照下的全部工具操作记录。"""
    return list(
        (
            await db.scalars(
                select(RunToolAction)
                .where(
                    RunToolAction.tenant_id == int(tenant_id),
                    RunToolAction.run_id == run_id,
                    RunToolAction.committed_step_id == committed_step_id,
                    RunToolAction.is_deleted == 0,
                )
                .order_by(RunToolAction.step_seq.asc())
                .execution_options(populate_existing=True)
            )
        ).all()
    )


def is_action_reconciled(action: RunToolAction) -> bool:
    """判断 UNKNOWN 操作是否已由人工完成核对终结（含 close_unresolved）。"""
    receipt = action.external_receipt
    return isinstance(receipt, Mapping) and isinstance(receipt.get("reconciliation"), Mapping) and bool(receipt["reconciliation"].get("outcome"))


def build_reconciliation_action_item(act: RunToolAction) -> dict[str, Any]:
    """将待核对 RunToolAction 投影为标准 TOOL_RECONCILIATION 中断条目（正常执行/接管/恢复共用 SSOT）。"""
    return {
        "action_id": act.id,
        "call_id": act.tool_call_id,
        "tool_name": act.tool_name,
        "step_seq": int(act.step_seq),
        "tool_version": act.tool_version,
        "args_digest": act.args_digest,
        "recovery": act.recovery,
        "dispatch_epoch": int(act.dispatch_epoch or 0),
        "dispatched_at": act.dispatched_at.isoformat() if act.dispatched_at is not None else None,
        "external_receipt": dict(act.external_receipt) if isinstance(act.external_receipt, Mapping) else None,
    }


async def list_run_blocking_unknown_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
) -> list[RunToolAction]:
    """列出运行内所有处于 UNKNOWN 状态的写操作记录（含未核对与人工 close_unresolved），均禁止自动重复派发。"""
    return list(
        (
            await db.scalars(
                select(RunToolAction)
                .where(
                    RunToolAction.tenant_id == int(tenant_id),
                    RunToolAction.run_id == run_id,
                    RunToolAction.state == ToolActionState.UNKNOWN.value,
                    RunToolAction.is_deleted == 0,
                )
                .order_by(RunToolAction.create_time.asc(), RunToolAction.step_seq.asc())
            )
        ).all()
    )


async def list_run_unresolved_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
) -> list[RunToolAction]:
    """列出运行内尚未完成人工核对确认终态的 DISPATCHING / UNKNOWN 操作记录。"""
    rows = list(
        (
            await db.scalars(
                select(RunToolAction)
                .where(
                    RunToolAction.tenant_id == int(tenant_id),
                    RunToolAction.run_id == run_id,
                    RunToolAction.state.in_((ToolActionState.DISPATCHING.value, ToolActionState.UNKNOWN.value)),
                    RunToolAction.is_deleted == 0,
                )
                .order_by(RunToolAction.create_time.asc(), RunToolAction.step_seq.asc())
                .execution_options(populate_existing=True)
            )
        ).all()
    )
    return [row for row in rows if not is_action_reconciled(row)]


async def mark_action_waiting_approval(
    db: AsyncSession,
    action_id: str,
    *,
    tenant_id: int,
    interrupt_id: str,
) -> bool:
    """边界 2a：CAS 将 PREPARED 推进为 WAITING_APPROVAL，绑定中断 ID。"""
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.state == ToolActionState.PREPARED.value,
            RunToolAction.is_deleted == 0,
        )
        .values(
            state=ToolActionState.WAITING_APPROVAL.value,
            auth_ref=f"interrupt:{interrupt_id}",
            version=RunToolAction.version + 1,
            update_time=shanghai_now(naive=True),
        )
        .execution_options(synchronize_session=False)
    )
    return res.rowcount == 1


async def apply_action_approval_decision(
    db: AsyncSession,
    action_id: str,
    *,
    tenant_id: int,
    approved: bool,
    auth_ref: str,
    result_ref: Mapping[str, Any] | None = None,
) -> bool:
    """边界 2b：CAS 将 PREPARED/WAITING_APPROVAL 推进为 AUTHORIZED 或 REJECTED。"""
    now = shanghai_now(naive=True)
    target_state = ToolActionState.AUTHORIZED.value if approved else ToolActionState.REJECTED.value
    values: dict[str, Any] = {
        "state": target_state,
        "auth_ref": auth_ref,
        "version": RunToolAction.version + 1,
        "update_time": now,
    }
    if not approved:
        values["finished_at"] = now
        if result_ref is not None:
            values["result_ref"] = dict(result_ref)
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.state.in_((ToolActionState.PREPARED.value, ToolActionState.WAITING_APPROVAL.value)),
            RunToolAction.is_deleted == 0,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    return res.rowcount == 1


def _run_matches_attempt(run: AgentRun | None, attempt: AttemptRef) -> bool:
    return bool(
        run is not None
        and run.is_deleted == 0
        and run.state == RunState.RUNNING
        and int(run.tenant_id) == attempt.tenant_id
        and run.id == attempt.run_id
        and run.worker_id == attempt.worker_id
        and run.lease_token == attempt.token
        and int(run.lease_epoch or 0) == attempt.epoch
    )


async def acquire_action_dispatch(
    db: AsyncSession,
    action_id: str,
    *,
    attempt: AttemptRef,
    auth_ref: str | None = None,
) -> RunToolAction:
    """边界 3（发送前 CAS）：按确定锁序锁定根 Run、当前 Run 与 Action，复核仍在 RUNNING 且 Attempt 有效，再原子预留预算并转入 DISPATCHING。"""
    root_id = await resolve_root_run_id(db, attempt.run_id)
    lock_ids = sorted({root_id, attempt.run_id})
    locked_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(AgentRun.id.in_(lock_ids))
                .order_by(AgentRun.id.asc())
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).all()
    )
    runs_by_id = {r.id: r for r in locked_runs}
    run = runs_by_id.get(attempt.run_id)
    root_run = runs_by_id.get(root_id)
    if not _run_matches_attempt(run, attempt) or root_run is None:
        raise RunConflictError("运行已取消或执行世代已变更，拒绝取得本地派发权")
    action = await db.scalar(
        select(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == attempt.tenant_id,
            RunToolAction.run_id == attempt.run_id,
            RunToolAction.is_deleted == 0,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if action is None:
        raise RunConflictError("目标工具操作记录不存在")
    if action.state not in (ToolActionState.PREPARED.value, ToolActionState.AUTHORIZED.value):
        raise RunConflictError(f"工具操作记录当前状态为 {action.state}，禁止重复派发")
    budget_ok, budget_tracker = await reserve_root_budget_action(
        db,
        run_id=attempt.run_id,
        action_id=f"tool_action:{action.id}",
        units=1,
        locked_root=root_run,
    )
    if not budget_ok:
        raise RootBudgetExceededError(
            f"根任务累计操作配额已耗尽（已用/预留/待核对 {budget_tracker.committed_and_reserved}/{budget_tracker.max_total_actions}），拒绝继续派发工具操作"
        )
    now = shanghai_now(naive=True)
    values: dict[str, Any] = {
        "state": ToolActionState.DISPATCHING.value,
        "dispatch_epoch": attempt.epoch,
        "dispatch_worker_id": attempt.worker_id,
        "dispatch_attempt_token": attempt.token,
        "dispatched_at": now,
        "version": action.version + 1,
        "update_time": now,
    }
    if auth_ref is not None:
        values["auth_ref"] = auth_ref
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action.id,
            RunToolAction.tenant_id == attempt.tenant_id,
            RunToolAction.state.in_((ToolActionState.PREPARED.value, ToolActionState.AUTHORIZED.value)),
            RunToolAction.version == action.version,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise RunConflictError("工具操作派发权竞争失败，已被其他尝试占用")
    await db.refresh(action)
    return action


async def reset_not_sent_action_for_retry(
    db: AsyncSession,
    action_id: str,
    *,
    attempt: AttemptRef,
) -> bool:
    """仅允许对确认未发送（FAILED + not_sent）或 SAFE 读操作重置回 PREPARED 以重新准入重试。"""
    run = await db.get(AgentRun, attempt.run_id)
    if not _run_matches_attempt(run, attempt):
        return False
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == attempt.tenant_id,
            RunToolAction.run_id == attempt.run_id,
            RunToolAction.state == ToolActionState.FAILED.value,
            RunToolAction.failure_disposition == ToolFailureDisposition.NOT_SENT.value,
            RunToolAction.is_deleted == 0,
        )
        .values(
            state=ToolActionState.PREPARED.value,
            failure_disposition=None,
            finished_at=None,
            version=RunToolAction.version + 1,
            update_time=shanghai_now(naive=True),
        )
        .execution_options(synchronize_session=False)
    )
    return res.rowcount == 1


async def complete_action_dispatch(
    db: AsyncSession,
    action_id: str,
    *,
    attempt: AttemptRef,
    outcome: ToolActionState,
    failure_disposition: ToolFailureDisposition | None = None,
    external_receipt: Mapping[str, Any] | None = None,
    result_ref: Mapping[str, Any] | None = None,
) -> tuple[RunToolAction, bool]:
    """边界 5（结果提交）：条件写入 SUCCEEDED / FAILED / UNKNOWN；迟到旧 Attempt 绝不改写当前 Run，仅追加待核实收据。"""
    if outcome not in (ToolActionState.SUCCEEDED, ToolActionState.FAILED, ToolActionState.UNKNOWN):
        raise ValueError(f"非法工具操作完成态：{outcome}")
    action = await db.scalar(
        select(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == attempt.tenant_id,
            RunToolAction.run_id == attempt.run_id,
            RunToolAction.is_deleted == 0,
        )
        .execution_options(populate_existing=True)
    )
    if action is None:
        raise RunConflictError("目标工具操作记录不存在")

    run = await db.get(AgentRun, attempt.run_id)
    current_attempt_valid = _run_matches_attempt(run, attempt)
    owns_dispatch = (
        int(action.dispatch_epoch or 0) == attempt.epoch
        and action.dispatch_attempt_token == attempt.token
        and action.state == ToolActionState.DISPATCHING.value
    )

    now = shanghai_now(naive=True)
    if current_attempt_valid and owns_dispatch:
        values: dict[str, Any] = {
            "state": outcome.value,
            "failure_disposition": failure_disposition.value if failure_disposition is not None else None,
            "finished_at": now if outcome in (ToolActionState.SUCCEEDED, ToolActionState.FAILED) else None,
            "version": action.version + 1,
            "update_time": now,
        }
        if external_receipt is not None:
            merged_receipt = dict(action.external_receipt or {})
            merged_receipt.update(dict(external_receipt))
            values["external_receipt"] = merged_receipt
        if result_ref is not None:
            values["result_ref"] = dict(result_ref)
        res = await db.execute(
            update(RunToolAction)
            .where(
                RunToolAction.id == action.id,
                RunToolAction.tenant_id == attempt.tenant_id,
                RunToolAction.state == ToolActionState.DISPATCHING.value,
                RunToolAction.dispatch_epoch == attempt.epoch,
                RunToolAction.dispatch_attempt_token == attempt.token,
                RunToolAction.version == action.version,
            )
            .values(**values)
            .execution_options(synchronize_session=False)
        )
        if res.rowcount == 1:
            await db.refresh(action)
            budget_key = f"tool_action:{action.id}"
            if outcome == ToolActionState.UNKNOWN:
                await settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=1, unknown=True)
            elif outcome == ToolActionState.FAILED and failure_disposition == ToolFailureDisposition.NOT_SENT:
                await release_root_budget_action(db, run_id=action.run_id, action_id=budget_key)
            else:
                await settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=1, unknown=False)
            return action, True

    # 迟到旧 Attempt：绝不改写已定态或当前 Run，仅在 DISPATCHING/UNKNOWN 下安全追加待核实收据供人工核对
    if external_receipt is not None and action.state in (ToolActionState.DISPATCHING.value, ToolActionState.UNKNOWN.value):
        merged = dict(action.external_receipt or {})
        raw_late = merged.get("late_receipts")
        late_list: list[Any] = list(raw_late) if isinstance(raw_late, list) else []
        late_list.append(
            {
                "from_epoch": attempt.epoch,
                "from_worker_id": attempt.worker_id,
                "outcome_hint": outcome.value,
                "recorded_at": now.isoformat(),
                "receipt": dict(external_receipt),
            }
        )
        merged["late_receipts"] = late_list[-10:]
        await db.execute(
            update(RunToolAction)
            .where(
                RunToolAction.id == action.id,
                RunToolAction.tenant_id == attempt.tenant_id,
                RunToolAction.state.in_((ToolActionState.DISPATCHING.value, ToolActionState.UNKNOWN.value)),
                RunToolAction.version == action.version,
            )
            .values(
                external_receipt=merged,
                version=action.version + 1,
                update_time=now,
            )
            .execution_options(synchronize_session=False)
        )
        await db.refresh(action)
    return action, False


async def reopen_idempotent_action_for_retry(
    db: AsyncSession,
    action_id: str,
    *,
    attempt: AttemptRef,
) -> bool:
    """在远端去重有效期内将失联遗留的 IDEMPOTENT DISPATCHING 操作重置回 AUTHORIZED，沿用同一稳定 action.id 重发。"""
    run = await db.get(AgentRun, attempt.run_id)
    if not _run_matches_attempt(run, attempt):
        return False
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == attempt.tenant_id,
            RunToolAction.run_id == attempt.run_id,
            RunToolAction.state == ToolActionState.DISPATCHING.value,
            RunToolAction.recovery == "idempotent",
            RunToolAction.is_deleted == 0,
        )
        .values(
            state=ToolActionState.AUTHORIZED.value,
            version=RunToolAction.version + 1,
            update_time=shanghai_now(naive=True),
        )
        .execution_options(synchronize_session=False)
    )
    return res.rowcount == 1


async def mark_dispatching_action_unknown(
    db: AsyncSession,
    action_id: str,
    *,
    tenant_id: int,
    reason: str = "worker_failover_uncertain",
) -> bool:
    """故障转移恢复阶段将失联前遗留的 DISPATCHING 不可逆动作收敛为 UNKNOWN，保留已有收据并阻止盲目自动重发。"""
    now = shanghai_now(naive=True)
    action = await db.scalar(
        select(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.is_deleted == 0,
        )
        .execution_options(populate_existing=True)
    )
    if action is None or action.state != ToolActionState.DISPATCHING.value:
        return False
    merged_receipt = dict(action.external_receipt or {})
    merged_receipt["recovery_note"] = reason
    merged_receipt["marked_unknown_at"] = now.isoformat()
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action.id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.state == ToolActionState.DISPATCHING.value,
            RunToolAction.version == action.version,
        )
        .values(
            state=ToolActionState.UNKNOWN.value,
            failure_disposition=ToolFailureDisposition.UNCERTAIN.value,
            external_receipt=merged_receipt,
            version=action.version + 1,
            update_time=now,
        )
        .execution_options(synchronize_session=False)
    )
    if res.rowcount == 1:
        await settle_root_budget_action(
            db,
            run_id=action.run_id,
            action_id=f"tool_action:{action.id}",
            actual_units=1,
            unknown=True,
        )
        return True
    return False


async def reconcile_unknown_action(
    db: AsyncSession,
    action_id: str,
    *,
    tenant_id: int,
    outcome: str,
    reconciled_by: int,
    evidence: Mapping[str, Any] | None = None,
    result_content: str | None = None,
    retry_requested: bool = False,
    acknowledge_risk: bool = False,
    new_step_id: str | None = None,
    interrupt_id: str | None = None,
) -> tuple[RunToolAction, RunToolAction | None]:
    """Stage 2D 人工核对退出路径：将 UNKNOWN/DISPATCHING 动作收敛为 confirm_succeeded / confirm_not_executed / close_unresolved。"""
    normalized_outcome = {
        "confirm_succeeded": "confirm_succeeded",
        "confirmed_succeeded": "confirm_succeeded",
        "confirm_not_executed": "confirm_not_executed",
        "confirmed_not_executed": "confirm_not_executed",
        "close_unresolved": "close_unresolved",
        "closed_unresolved": "close_unresolved",
    }.get(outcome)
    if normalized_outcome is None:
        raise ValueError(f"不支持的 UNKNOWN 对账结论：{outcome}")

    now = shanghai_now(naive=True)
    action = await db.scalar(
        select(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.is_deleted == 0,
        )
        .execution_options(populate_existing=True)
    )
    if action is None:
        raise RunConflictError("待核对的工具操作记录不存在")
    if action.state not in (ToolActionState.UNKNOWN.value, ToolActionState.DISPATCHING.value):
        raise RunConflictError(f"工具操作记录当前状态为 {action.state}，已完成对账或不可再核对")
    existing_rec = (action.external_receipt or {}).get("reconciliation") if isinstance(action.external_receipt, Mapping) else None
    if isinstance(existing_rec, Mapping) and existing_rec.get("outcome"):
        raise RunConflictError("该工具操作记录已完成人工核对")

    receipt = dict(action.external_receipt or {})
    reconciliation_record: dict[str, Any] = {
        "outcome": normalized_outcome,
        "reconciled_by": int(reconciled_by),
        "reconciled_at": now.isoformat(),
        "evidence": dict(evidence or {}),
    }
    if interrupt_id:
        reconciliation_record["interrupt_id"] = interrupt_id

    superseded_row: RunToolAction | None = None
    if normalized_outcome == "confirm_succeeded":
        next_state = ToolActionState.SUCCEEDED.value
        disposition: str | None = None
        finished_at = now
        result_ref: dict[str, Any] = {
            "content": result_content or "人工核对已确认该外部操作执行成功。",
            "reconciled": True,
            "outcome": "confirm_succeeded",
        }
    elif normalized_outcome == "confirm_not_executed":
        if retry_requested and not acknowledge_risk:
            raise ValueError("人工决定重做必须显式确认重复副作用风险（acknowledge_risk=true）")
        next_state = ToolActionState.FAILED.value
        disposition = ToolFailureDisposition.NOT_SENT.value
        finished_at = now
        reconciliation_record["retry_requested"] = bool(retry_requested)
        reconciliation_record["acknowledge_risk"] = bool(acknowledge_risk)
        if retry_requested and new_step_id:
            superseded_row = RunToolAction(
                id=str(uuid4()),
                tenant_id=int(action.tenant_id),
                run_id=action.run_id,
                committed_step_id=new_step_id,
                step_seq=int(action.step_seq),
                tool_call_id=action.tool_call_id,
                event_id=action.event_id,
                tool_name=action.tool_name,
                tool_version=action.tool_version,
                args_digest=action.args_digest,
                auth_ref=f"reconciliation:{interrupt_id or action.id}",
                effect=action.effect,
                recovery=action.recovery,
                state=ToolActionState.AUTHORIZED.value,
                dispatch_epoch=0,
                external_receipt={"retry_of_action_id": action.id, "acknowledge_risk": True},
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(superseded_row)
            reconciliation_record["superseded_by_action_id"] = superseded_row.id
        result_ref = {
            "content": result_content or "人工核对已确认该外部操作未实际发生。",
            "reconciled": True,
            "outcome": "confirm_not_executed",
            "retry_requested": bool(retry_requested),
            **({"superseded_by_action_id": superseded_row.id} if superseded_row is not None else {}),
        }
    else:
        # close_unresolved: 保留 UNKNOWN 状态事实，禁止自动重发，也不伪造成功结果
        next_state = ToolActionState.UNKNOWN.value
        disposition = ToolFailureDisposition.UNCERTAIN.value
        finished_at = now
        result_ref = {
            "content": result_content or "人工已确认将该不确定操作结束为未解决状态，禁止自动重试。",
            "reconciled": True,
            "unresolved_closed": True,
            "outcome": "close_unresolved",
        }

    receipt["reconciliation"] = reconciliation_record
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action.id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.state.in_((ToolActionState.UNKNOWN.value, ToolActionState.DISPATCHING.value)),
            RunToolAction.version == action.version,
        )
        .values(
            state=next_state,
            failure_disposition=disposition,
            external_receipt=receipt,
            result_ref=result_ref,
            finished_at=finished_at,
            version=action.version + 1,
            update_time=now,
        )
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise RunConflictError("工具操作对账并发冲突，状态已被更新")
    budget_key = f"tool_action:{action.id}"
    if normalized_outcome == "confirm_not_executed":
        await settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=0, unknown=False)
    else:
        await settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=1, unknown=False)
    await db.flush()
    await db.refresh(action)
    return action, superseded_row
