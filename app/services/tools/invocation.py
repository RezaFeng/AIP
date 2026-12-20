# -*- coding: utf-8 -*-
"""工具外部副作用台账状态机（RunToolAction 五边界真相源）与受控工具调用派发门卫（Invocation）。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
import json
import time
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from loguru import logger
from pydantic_ai.exceptions import ApprovalRequired, CallDeferred, ModelRetry, ToolFailed
from pydantic_ai.messages import ToolCallPart, ToolReturn, ToolReturnPart
from pydantic_ai.tool_manager import ToolRetryError
from pydantic_ai.tools import ToolDenied
from sqlalchemy import and_, exists, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import (
    RunCallFailure,
    RunCallKind,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
    call_failure_message,
)
from app.core.enums.tool import (
    CapabilityOperation,
    CapabilityResource,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolFeedbackFailure,
)
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunToolAction
from app.services.auth.approvals import (
    ApprovedActionEvidence,
    canonicalize_tool_arguments,
    is_session_tool_allowed,
    revoke_session_tool_grant,
    verify_action_approval_evidence,
)
from app.services.auth.authorization import (
    Capability,
    ResourceAuthorizationFact,
    ToolAuthorizationDecision,
    ToolBinding,
    build_auth_denial_json,
    compose_tool_authorization,
    get_resource_fact_resolver,
    infer_tool_capability,
    resolve_run_policy_facts,
    tighten_authorization_decisions,
)
from app.core.execution import (
    AttemptRef,
    RootBudgetExceededError,
    RunConflictError,
    attempt_fencing_predicates,
    get_action_budget_authority,
)
from app.services.tools.bindings import ToolContext, ToolSpec, bind_tool_context
from app.services.tools.definitions import (
    AuthorizedInvocation as AuthorizedInvocation,
    ExecutionBudget as ExecutionBudget,
    RemoteCallTimeoutError,
    RemoteToolError,
    ScriptInputToolError,
    ToolArgumentsError,
    ToolCapacityError,
    ToolExecutionRuntime,
    ToolLeaseKind,
    effective_tool_timeout,
    is_confirmed_tool_error,
    record_tool_execution_metric,
    redact_sensitive_value,
    request_not_sent,
    tool_exception_failure,
    tool_execution_slot,
)

SETTLED_ACTION_STATES: frozenset[str] = frozenset(
    {
        ToolActionState.SUCCEEDED.value,
        ToolActionState.REJECTED.value,
        ToolActionState.FAILED.value,
    }
)
UNSTARTED_ACTION_STATES: tuple[str, ...] = (
    ToolActionState.PREPARED.value,
    ToolActionState.WAITING_APPROVAL.value,
    ToolActionState.AUTHORIZED.value,
)
NON_SETTLED_ACTION_STATES: tuple[str, ...] = (
    ToolActionState.PREPARED.value,
    ToolActionState.WAITING_APPROVAL.value,
    ToolActionState.AUTHORIZED.value,
    ToolActionState.DISPATCHING.value,
    ToolActionState.UNKNOWN.value,
)
RECONCILIATION_ALLOWED_OUTCOMES: tuple[str, ...] = (
    "confirm_succeeded",
    "confirm_not_executed",
    "close_unresolved",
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
    digest = str(act.args_digest or "")
    args_summary = f"args_sha256:{digest[:12]}" if digest else ""
    return {
        "action_id": act.id,
        "call_id": act.tool_call_id,
        "name": act.tool_name,
        "tool_name": act.tool_name,
        "step_seq": int(act.step_seq),
        "tool_version": act.tool_version,
        "args_digest": act.args_digest,
        "args_summary": args_summary,
        "allowed_outcomes": list(RECONCILIATION_ALLOWED_OUTCOMES),
        "recovery": act.recovery,
        "dispatch_epoch": int(act.dispatch_epoch or 0),
        "dispatched_at": act.dispatched_at.isoformat() if act.dispatched_at is not None else None,
        "external_receipt": dict(act.external_receipt) if isinstance(act.external_receipt, Mapping) else None,
    }


_TERMINAL_RUN_STATES_FOR_ACTION_GUARD: tuple[RunState, ...] = (
    RunState.COMPLETED,
    RunState.FAILED,
    RunState.CANCELLED,
    RunState.TIMED_OUT,
)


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


async def list_thread_blocking_unknown_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
    thread_id: str | None = None,
) -> list[RunToolAction]:
    """列出当前运行内所有 UNKNOWN 操作，以及同一 thread_id 下历史运行遗留的未核对 UNKNOWN / 终态 DISPATCHING 操作。"""
    same_run_rows = await list_run_blocking_unknown_actions(
        db,
        tenant_id=tenant_id,
        run_id=run_id,
    )
    cleaned_thread = (thread_id or "").strip()
    if not cleaned_thread:
        return same_run_rows
    prior_rows = list(
        (
            await db.scalars(
                select(RunToolAction)
                .join(AgentRun, AgentRun.id == RunToolAction.run_id)
                .where(
                    RunToolAction.tenant_id == int(tenant_id),
                    RunToolAction.run_id != run_id,
                    RunToolAction.is_deleted == 0,
                    AgentRun.tenant_id == int(tenant_id),
                    AgentRun.thread_id == cleaned_thread,
                    AgentRun.is_deleted == 0,
                    or_(
                        RunToolAction.state == ToolActionState.UNKNOWN.value,
                        and_(
                            RunToolAction.state == ToolActionState.DISPATCHING.value,
                            AgentRun.state.in_(_TERMINAL_RUN_STATES_FOR_ACTION_GUARD),
                        ),
                    ),
                )
                .order_by(RunToolAction.create_time.asc(), RunToolAction.step_seq.asc())
                .execution_options(populate_existing=True)
            )
        ).all()
    )
    seen_ids = {row.id for row in same_run_rows}
    combined = list(same_run_rows)
    for row in prior_rows:
        if row.id in seen_ids:
            continue
        # 跨运行仅阻断尚未完成人工对账确认的 UNKNOWN 或终态遗留 DISPATCHING
        if row.state == ToolActionState.UNKNOWN.value and is_action_reconciled(row):
            continue
        seen_ids.add(row.id)
        combined.append(row)
    return combined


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


async def list_run_non_settled_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
) -> list[RunToolAction]:
    """终态硬门禁查询：列出运行内任何尚未进入已解决终态的操作记录（PREPARED / WAITING_APPROVAL / AUTHORIZED / DISPATCHING 及未对账关闭的 UNKNOWN）。"""
    rows = list(
        (
            await db.scalars(
                select(RunToolAction)
                .where(
                    RunToolAction.tenant_id == int(tenant_id),
                    RunToolAction.run_id == run_id,
                    RunToolAction.state.in_(NON_SETTLED_ACTION_STATES),
                    RunToolAction.is_deleted == 0,
                )
                .order_by(RunToolAction.create_time.asc(), RunToolAction.step_seq.asc())
                .execution_options(populate_existing=True)
            )
        ).all()
    )
    return [
        row
        for row in rows
        if not (row.state == ToolActionState.UNKNOWN.value and is_action_reconciled(row))
    ]


async def settle_unstarted_action(
    db: AsyncSession,
    action_id: str,
    *,
    tenant_id: int,
    attempt: AttemptRef,
    outcome: ToolActionState,
    failure_disposition: ToolFailureDisposition | None = None,
    auth_ref: str | None = None,
    result_ref: Mapping[str, Any] | None = None,
    expected_states: Sequence[str] = UNSTARTED_ACTION_STATES,
    expected_version: int | None = None,
) -> bool:
    """在 Attempt 租约围栏与状态/版本 CAS 保护下，将尚未进入派发阶段（PREPARED / WAITING_APPROVAL / AUTHORIZED）的
    已入账动作显式结算为终态（FAILED + NOT_SENT 或 REJECTED）并仅在原子更新成功时释放已占预留额度。
    若当前 Attempt 已失权（运行已被其他 Worker 接管或进入非运行态），必须抛出 RunConflictError 且严禁释放根预算。
    """
    if outcome not in (ToolActionState.FAILED, ToolActionState.REJECTED):
        raise ValueError(f"未发出动作仅允许结算为 FAILED 或 REJECTED：{outcome}")
    if int(tenant_id) != attempt.tenant_id:
        raise RunConflictError("执行权租户与工具动作台账租户不一致，拒绝结算")
    allowed_states = tuple(state for state in expected_states if state in UNSTARTED_ACTION_STATES)
    if not allowed_states:
        return False

    run_fence_predicates = (
        *attempt_fencing_predicates(AgentRun, attempt),
        AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
        AgentRun.is_deleted == 0,
    )
    _fenced_run, root_run = await _lock_fenced_run_and_verified_root(
        db,
        attempt=attempt,
        allowed_states=(RunState.RUNNING, RunState.CANCEL_REQUESTED),
        fence_error_message="执行器租约已失效或运行已被接管，拒绝结算未发出工具动作",
        handoff_conflict_message="监督根并发转交持续冲突，拒绝结算未发出工具动作",
    )

    resolved_disposition = (
        (failure_disposition or ToolFailureDisposition.NOT_SENT).value
        if outcome == ToolActionState.FAILED
        else None
    )
    action = await db.scalar(
        select(RunToolAction)
        .where(
            RunToolAction.id == action_id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.run_id == attempt.run_id,
            RunToolAction.is_deleted == 0,
        )
        .execution_options(populate_existing=True)
    )
    if action is None or action.state not in allowed_states:
        return False
    target_version = expected_version if expected_version is not None else action.version
    if action.version != target_version:
        return False

    now = shanghai_now(naive=True)
    values: dict[str, Any] = {
        "state": outcome.value,
        "failure_disposition": resolved_disposition,
        "finished_at": now,
        "version": target_version + 1,
        "update_time": now,
    }
    if auth_ref is not None:
        values["auth_ref"] = auth_ref
    if result_ref is not None:
        values["result_ref"] = dict(result_ref)
    res = await db.execute(
        update(RunToolAction)
        .where(
            RunToolAction.id == action.id,
            RunToolAction.tenant_id == int(tenant_id),
            RunToolAction.run_id == attempt.run_id,
            RunToolAction.is_deleted == 0,
            RunToolAction.state.in_(allowed_states),
            RunToolAction.version == target_version,
            exists(select(1).where(*run_fence_predicates)),
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        still_owned = await db.scalar(
            select(AgentRun.id)
            .where(*run_fence_predicates)
            .execution_options(populate_existing=True)
        )
        if still_owned is None:
            raise RunConflictError("执行器租约已失效或运行已被接管，拒绝结算未发出工具动作")
        return False
    await get_action_budget_authority().release_root_budget_action(
        db,
        run_id=action.run_id,
        action_id=f"tool_action:{action.id}",
        locked_root=root_run,
    )
    return True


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


def _run_matches_attempt(
    run: AgentRun | None,
    attempt: AttemptRef,
    *,
    allowed_states: tuple[RunState, ...] = (RunState.RUNNING,),
) -> bool:
    return bool(
        run is not None
        and run.is_deleted == 0
        and run.state in allowed_states
        and int(run.tenant_id) == attempt.tenant_id
        and run.id == attempt.run_id
        and run.worker_id == attempt.worker_id
        and run.lease_token == attempt.token
        and int(run.lease_epoch or 0) == attempt.epoch
    )


async def _resolve_lineage_ids(db: AsyncSession, run_id: str) -> list[str]:
    """沿 parent_run_id 链收集从当前运行到根运行的有序节点 ID（防环上限 16 跳）。"""
    chain: list[str] = []
    current_id = run_id
    visited: set[str] = set()
    for _ in range(16):
        if current_id in visited:
            break
        visited.add(current_id)
        chain.append(current_id)
        parent_id = await db.scalar(select(AgentRun.parent_run_id).where(AgentRun.id == current_id))
        if not parent_id:
            break
        current_id = str(parent_id)
    return chain


async def _lock_fenced_run_and_verified_root(
    db: AsyncSession,
    *,
    attempt: AttemptRef,
    allowed_states: tuple[RunState, ...],
    fence_error_message: str,
    handoff_conflict_message: str,
) -> tuple[AgentRun, AgentRun]:
    """按升序 AgentRun.id 锁定完整监督链并在 SAVEPOINT 内复核五元组 Attempt 围栏与监督根一致，杜绝 AB-BA 死锁与并发转交 TOCTOU。"""
    for _ in range(8):
        lineage_ids = await _resolve_lineage_ids(db, attempt.run_id)
        candidate_root_id = lineage_ids[-1]
        lock_ids = sorted(set(lineage_ids))
        sp = await db.begin_nested()
        try:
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
            current_run = runs_by_id.get(attempt.run_id)
            if not _run_matches_attempt(current_run, attempt, allowed_states=allowed_states):
                await sp.rollback()
                raise RunConflictError(fence_error_message)
            fenced_id = await db.scalar(
                select(AgentRun.id).where(
                    *attempt_fencing_predicates(AgentRun, attempt),
                    AgentRun.state.in_(allowed_states),
                    AgentRun.is_deleted == 0,
                )
            )
            if fenced_id is None:
                await sp.rollback()
                raise RunConflictError(fence_error_message)
            # 锁内复核当前真实监督根及完整父链是否均处于本次锁集内且根未发生变化（防 PG16 并发转交跨连接 TOCTOU）
            budget_authority = get_action_budget_authority()
            actual_root_id = await budget_authority.resolve_root_run_id(db, attempt.run_id)
            chain_consistent = actual_root_id == candidate_root_id and actual_root_id in runs_by_id
            if chain_consistent:
                cursor_id: str | None = attempt.run_id
                seen_nodes: set[str] = set()
                while cursor_id is not None and cursor_id not in seen_nodes:
                    seen_nodes.add(cursor_id)
                    node = runs_by_id.get(cursor_id)
                    if node is None:
                        chain_consistent = False
                        break
                    if cursor_id == actual_root_id:
                        if node.parent_run_id is not None:
                            chain_consistent = False
                        break
                    cursor_id = node.parent_run_id
                else:
                    chain_consistent = False
            if not chain_consistent:
                # 监督根已因并发转交变更：回滚子事务释放旧锁序，下一轮按最新监督根升序加锁，杜绝反向加锁死锁
                await sp.rollback()
                continue
            assert current_run is not None
            root_run = runs_by_id[actual_root_id]
            await sp.commit()
            return current_run, root_run
        except BaseException:
            if sp.is_active:
                await sp.rollback()
            raise
    raise RunConflictError(handoff_conflict_message)


async def acquire_action_dispatch(
    db: AsyncSession,
    action_id: str,
    *,
    attempt: AttemptRef,
    auth_ref: str | None = None,
) -> RunToolAction:
    """边界 3（发送前 CAS）：按升序锁序锁定完整监督链与当前 Run，锁内复核监督根一致（防并发转交 TOCTOU）、
    仍在 RUNNING 且 Attempt 有效，再原子预留新根预算并转入 DISPATCHING。
    """
    _run, root_run = await _lock_fenced_run_and_verified_root(
        db,
        attempt=attempt,
        allowed_states=(RunState.RUNNING,),
        fence_error_message="运行已取消或执行世代已变更，拒绝取得本地派发权",
        handoff_conflict_message="监督根并发转交持续冲突，拒绝取得本地派发权",
    )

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
    if action.effect == ToolEffect.WRITE.value:
        blocking_unknowns = await list_thread_blocking_unknown_actions(
            db,
            tenant_id=attempt.tenant_id,
            run_id=attempt.run_id,
            thread_id=_run.thread_id,
        )
        for pending_act in blocking_unknowns:
            if (
                pending_act.id != action.id
                and pending_act.tool_name == action.tool_name
                and pending_act.args_digest == action.args_digest
            ):
                raise RunConflictError(
                    f"存在未核对或未决的外部副作用操作（action_id={pending_act.id}），核对确认前禁止重复派发"
                )
    budget_ok, budget_tracker = await get_action_budget_authority().reserve_root_budget_action(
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
    completion_states = (RunState.RUNNING, RunState.CANCEL_REQUESTED)
    current_attempt_valid = _run_matches_attempt(run, attempt, allowed_states=completion_states)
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
        run_fence_predicates = (
            *attempt_fencing_predicates(AgentRun, attempt),
            AgentRun.state.in_(completion_states),
            AgentRun.is_deleted == 0,
        )
        res = await db.execute(
            update(RunToolAction)
            .where(
                RunToolAction.id == action.id,
                RunToolAction.tenant_id == attempt.tenant_id,
                RunToolAction.state == ToolActionState.DISPATCHING.value,
                RunToolAction.dispatch_epoch == attempt.epoch,
                RunToolAction.dispatch_attempt_token == attempt.token,
                RunToolAction.version == action.version,
                exists(select(1).where(*run_fence_predicates)),
            )
            .values(**values)
            .execution_options(synchronize_session=False)
        )
        if res.rowcount == 1:
            await db.refresh(action)
            budget_key = f"tool_action:{action.id}"
            budget_authority = get_action_budget_authority()
            if outcome == ToolActionState.UNKNOWN:
                await budget_authority.settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=1, unknown=True)
            elif outcome == ToolActionState.FAILED and failure_disposition == ToolFailureDisposition.NOT_SENT:
                await budget_authority.release_root_budget_action(db, run_id=action.run_id, action_id=budget_key)
            else:
                await budget_authority.settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=1, unknown=False)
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
        await get_action_budget_authority().settle_root_budget_action(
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
    budget_authority = get_action_budget_authority()
    if normalized_outcome == "confirm_not_executed":
        await budget_authority.settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=0, unknown=False)
    else:
        await budget_authority.settle_root_budget_action(db, run_id=action.run_id, action_id=budget_key, actual_units=1, unknown=False)
    await db.flush()
    await db.refresh(action)
    return action, superseded_row


# ---------------------------------------------------------------------------
# 受控工具调用派发门卫（run_governed_tool_call）
# ---------------------------------------------------------------------------

_RETRYABLE_TOOL_FAILURES = frozenset(
    {
        RunCallFailure.TIMEOUT,
        RunCallFailure.INVALID_ARGUMENTS,
        RunCallFailure.INPUT_REJECTED,
        RunCallFailure.RATE_LIMITED,
        RunCallFailure.CONNECTION_FAILED,
        RunCallFailure.REMOTE_ERROR,
        RunCallFailure.RESPONSE_LIMIT,
    }
)
_NON_RETRYABLE_MODEL_RETRY_FAILURES = frozenset(
    {
        RunCallFailure.PERMISSION_DENIED,
        RunCallFailure.AUTHENTICATION_FAILED,
        RunCallFailure.CONFIGURATION_ERROR,
    }
)


class ToolExecutionTimeoutError(Exception):
    failure_code = RunCallFailure.TIMEOUT


def tool_error_content(
    exc: Exception,
    failure_code: RunCallFailure,
    *,
    timeout_seconds: int | None = None,
    has_background_commands: bool = True,
) -> str:
    if isinstance(exc, (ToolArgumentsError, ScriptInputToolError, RemoteToolError, RemoteCallTimeoutError)):
        return exc.message or str(exc)
    raw_detail = (exc.message if isinstance(exc, ModelRetry) else str(exc)).strip()
    if isinstance(exc, ModelRetry) and raw_detail:
        redacted_detail = redact_sensitive_value(raw_detail)
        detail_str = redacted_detail if isinstance(redacted_detail, str) else str(redacted_detail)
        parsed_feedback = None
        if detail_str.startswith("{") and len(detail_str) <= 16 * 1024:
            with suppress(ValueError, TypeError):
                candidate = json.loads(detail_str)
                if isinstance(candidate, dict) and isinstance(candidate.get("error"), str):
                    parsed_feedback = candidate
        if parsed_feedback is not None:
            return detail_str
        return json.dumps(
            {
                "error": failure_code.value,
                "message": detail_str[:2000],
                "retryable": failure_code not in _NON_RETRYABLE_MODEL_RETRY_FAILURES,
            },
            ensure_ascii=False,
        )
    if raw_detail and failure_code in {RunCallFailure.INVALID_ARGUMENTS, RunCallFailure.INPUT_REJECTED}:
        detail = str(redact_sensitive_value(raw_detail))[:2000]
        return json.dumps(
            {
                "error": failure_code.value,
                "message": detail,
                "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
            },
            ensure_ascii=False,
        )
    if failure_code == RunCallFailure.TIMEOUT and timeout_seconds is not None and timeout_seconds > 0:
        timeout_tip = (
            "如为长耗时沙箱命令，请改用 start_command 后台启动并用 check_command 查询进度。"
            if has_background_commands
            else "请拆分任务、缩小处理规模或优化耗时后重试。"
        )
        return json.dumps(
            {
                "error": failure_code.value,
                "message": f"调用超过单次执行时限（当前上限 {timeout_seconds} 秒）。{timeout_tip}",
                "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
            },
            ensure_ascii=False,
        )
    return json.dumps(
        {
            "error": failure_code.value,
            "message": call_failure_message(failure_code),
            "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
        },
        ensure_ascii=False,
    )


async def run_governed_tool_call(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int | None,
    lease_token: str,
    settings: AppSettings,
    call: ToolCallPart,
    args: Mapping[str, Any],
    handler: Callable[[dict[str, Any]], Awaitable[Any]],
    spec: ToolSpec | None,
    active_skill_allowed: set[str] | None,
    managed_tool_names: frozenset[str],
    session_allowed_names: frozenset[str],
    approved_call_ids: set[str],
    tool_call_semaphore: asyncio.Semaphore,
    tool_timeout_seconds: int,
    batch_size: int,
    action_batch_size: int,
    control_plane: bool,
    approved_evidence: Mapping[str, ApprovedActionEvidence] | None = None,
    action_id: str | None = None,
    task_id: str | None = None,
    step_index: int | None = None,
) -> Any:
    del task_id, step_index

    async def run_inner() -> Any:
        return await _execute_governed_call(
            sessions=sessions,
            run_id=run_id,
            lease_token=lease_token,
            settings=settings,
            call=call,
            args=args,
            handler=handler,
            spec=spec,
            active_skill_allowed=active_skill_allowed,
            managed_tool_names=managed_tool_names,
            session_allowed_names=session_allowed_names,
            approved_call_ids=approved_call_ids,
            approved_evidence=approved_evidence,
            action_id=action_id,
            tool_timeout_seconds=tool_timeout_seconds,
            batch_size=batch_size,
            action_batch_size=action_batch_size,
            control_plane=control_plane,
        )

    if control_plane or (spec is not None and not spec.uses_execution_slot):
        return await run_inner()

    async with tool_call_semaphore:
        resolved_owner = owner_id
        if resolved_owner is None:
            async with sessions() as db:
                run = await db.get(AgentRun, run_id)
                if run is None:
                    raise PermissionError("运行不存在")
                resolved_owner = run.owner_id
        try:
            async with tool_execution_slot(
                resolved_owner,
                run_id,
                ToolLeaseKind.CALL,
                tool_timeout_seconds,
                settings=settings.run,
            ):
                return await run_inner()
        except ToolCapacityError as exc:
            raise ModelRetry(
                json.dumps(
                    {
                        "error": RunCallFailure.RATE_LIMITED.value,
                        "message": "工具并发资源繁忙（排队等待超时），本次调用未发送；请减少单轮并行工具调用数量改为串行执行，或稍后重试。",
                        "retryable": True,
                    },
                    ensure_ascii=False,
                )
            ) from exc


async def _execute_governed_call(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    settings: AppSettings,
    call: ToolCallPart,
    args: Mapping[str, Any],
    handler: Callable[[dict[str, Any]], Awaitable[Any]],
    spec: ToolSpec | None,
    active_skill_allowed: set[str] | None,
    managed_tool_names: frozenset[str],
    session_allowed_names: frozenset[str],
    approved_call_ids: set[str],
    tool_timeout_seconds: int,
    batch_size: int,
    action_batch_size: int,
    control_plane: bool,
    approved_evidence: Mapping[str, ApprovedActionEvidence] | None = None,
    action_id: str | None = None,
) -> Any:
    tool_name = call.tool_name
    call_id = call.tool_call_id
    args_error: ToolArgumentsError | None = None
    if isinstance(args, Mapping):
        args_dict, args_digest, _ = canonicalize_tool_arguments(args)
    else:
        args_dict, args_digest, _ = canonicalize_tool_arguments({})
        args_error = ToolArgumentsError(
            json.dumps(
                {
                    "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                    "message": "工具参数不是合法的 JSON 对象，工具未执行。请检查参数格式并使用新的调用 ID 重试。",
                    "retryable": True,
                    "issues": [{"path": "/", "rule": "type"}],
                    "truncated": False,
                },
                ensure_ascii=False,
            )
        )

    async def _settle_precheck_unstarted(
        outcome: ToolActionState,
        *,
        auth_ref: str | None = None,
        result_ref: Mapping[str, Any] | None = None,
    ) -> None:
        if action_id is None or not lease_token:
            return
        with suppress(Exception):
            async with sessions.begin() as pre_db:
                pre_run = await pre_db.get(AgentRun, run_id)
                if pre_run is not None:
                    pre_attempt = AttemptRef(
                        run_id=pre_run.id,
                        tenant_id=int(pre_run.tenant_id),
                        worker_id=pre_run.worker_id,
                        epoch=int(pre_run.lease_epoch or 0),
                        token=lease_token,
                    )
                    await settle_unstarted_action(
                        pre_db,
                        action_id,
                        tenant_id=int(pre_run.tenant_id),
                        attempt=pre_attempt,
                        outcome=outcome,
                        failure_disposition=ToolFailureDisposition.NOT_SENT if outcome == ToolActionState.FAILED else None,
                        auth_ref=auth_ref,
                        result_ref=result_ref,
                    )

    if active_skill_allowed is not None and tool_name in managed_tool_names and tool_name not in active_skill_allowed:
        denied_msg = f"当前激活 Skill 的 allowed-tools 未授权调用工具 {tool_name}，本次未执行。"
        await _settle_precheck_unstarted(
            ToolActionState.REJECTED,
            auth_ref="policy:skill_allowed_tools",
            result_ref={"content": denied_msg},
        )
        return ToolDenied(denied_msg)
    if spec is not None and spec.exclusive_scope == "turn" and batch_size > 1:
        excl_msg = f"{tool_name} 禁止在同一轮与其他工具或重复调用并行执行。请先完成自动工具或在下一轮单独调用 {tool_name}。"
        await _settle_precheck_unstarted(
            ToolActionState.FAILED,
            result_ref={"error": "exclusive_scope_violation", "content": excl_msg},
        )
        raise ToolFailed(excl_msg)
    if spec is not None and spec.exclusive_scope == "action" and action_batch_size > 1:
        excl_msg = f"{tool_name} 禁止在同一轮与其他执行类工具并行调用（允许与控制面工具同轮调用）。请单独调用 {tool_name}。"
        await _settle_precheck_unstarted(
            ToolActionState.FAILED,
            result_ref={"error": "exclusive_scope_violation", "content": excl_msg},
        )
        raise ToolFailed(excl_msg)

    tool_call_id = str(uuid5(NAMESPACE_URL, f"{run_id}:{call_id}"))
    auth_effect = spec.effect if spec is not None else ToolEffect.READ
    verified_snapshot = None
    active_run_verified = False
    call_timeout = effective_tool_timeout(
        tool_timeout_seconds,
        kind=spec.tool_kind if spec is not None else None,
        timeout_cap=spec.timeout_cap if spec is not None else None,
        settings=settings,
    )
    call_kind = spec.call_kind if spec is not None else RunCallKind.TOOL
    display_name = (spec.display_name or tool_name) if spec is not None else tool_name
    exec_started = time.perf_counter()
    owner_id = 0

    denied_decision: ToolAuthorizationDecision | None = None
    effective_decision: ToolAuthorizationDecision | None = None
    verified_binding: ToolBinding | None = None
    authorized_capability: Capability | None = None
    execution_principal: ExecutionPrincipal | None = None
    dispatched_attempt: AttemptRef | None = None
    direct_budget_action_key: str | None = None
    consumes_budget = (not control_plane) and (spec.consumes_tool_budget if spec is not None else True)
    short_circuit_found = False
    short_circuit_value: Any = None
    cached_unknown_block = False
    blocking_unknown_action_id: str | None = action_id
    cached_failed_message: str | None = None
    root_budget_error_payload: str | None = None
    async with sessions.begin() as db:
        run = await db.get(AgentRun, run_id)
        if run is None:
            raise PermissionError("运行授权已失效")
        facts = await resolve_run_policy_facts(db, run, settings=settings)
        execution_principal = facts.principal
        if not facts.principal_active:
            raise PermissionError(facts.principal_denial_message or "运行授权已失效")
        owner_id = run.owner_id
        candidate_attempt: AttemptRef | None = (
            AttemptRef(
                run_id=run.id,
                tenant_id=int(run.tenant_id),
                worker_id=run.worker_id,
                epoch=int(run.lease_epoch or 0),
                token=lease_token,
            )
            if action_id is not None and lease_token
            else None
        )
        cached_unknown_closed_by_id: str | None = None
        existing_action: RunToolAction | None = None
        if action_id is not None:
            existing_action = await db.get(RunToolAction, action_id)
            if existing_action is not None and (existing_action.run_id != run_id or int(existing_action.tenant_id) != int(run.tenant_id)):
                existing_action = None
            if existing_action is not None:
                if existing_action.state == ToolActionState.SUCCEEDED.value:
                    short_circuit_found = True
                    short_circuit_value = (existing_action.result_ref or {}).get("content", "")
                elif existing_action.state == ToolActionState.REJECTED.value:
                    short_circuit_found = True
                    short_circuit_value = ToolDenied(str((existing_action.result_ref or {}).get("content") or "该操作已被拒绝，未执行。"))
                elif existing_action.state == ToolActionState.UNKNOWN.value:
                    if is_action_reconciled(existing_action):
                        cached_unknown_closed_by_id = existing_action.id
                    else:
                        cached_unknown_block = True
                        blocking_unknown_action_id = existing_action.id
                elif existing_action.state == ToolActionState.DISPATCHING.value:
                    cached_unknown_block = True
                    blocking_unknown_action_id = existing_action.id
                elif (
                    existing_action.state == ToolActionState.FAILED.value
                    and existing_action.failure_disposition == ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE.value
                ):
                    cached_failed_message = str(
                        (existing_action.result_ref or {}).get("content")
                        or json.dumps(
                            {
                                "error": RunCallFailure.REMOTE_ERROR.value,
                                "message": "远端已确认该操作失败，未重复派发。",
                                "retryable": False,
                            },
                            ensure_ascii=False,
                        )
                    )
                elif (
                    existing_action.state == ToolActionState.FAILED.value
                    and existing_action.failure_disposition == ToolFailureDisposition.NOT_SENT.value
                    and candidate_attempt is not None
                ):
                    await reset_not_sent_action_for_retry(db, action_id, attempt=candidate_attempt)

        async def _apply_blocking_unknown_guard() -> None:
            nonlocal cached_unknown_block, cached_unknown_closed_by_id, blocking_unknown_action_id
            if (
                short_circuit_found
                or cached_unknown_block
                or cached_unknown_closed_by_id is not None
                or cached_failed_message is not None
            ):
                return
            is_write_action = auth_effect == ToolEffect.WRITE or (
                existing_action is not None and existing_action.effect == ToolEffect.WRITE.value
            )
            if not is_write_action:
                return
            blocking_unknowns = await list_thread_blocking_unknown_actions(
                db,
                tenant_id=int(run.tenant_id),
                run_id=run_id,
                thread_id=run.thread_id,
            )
            for pending_act in blocking_unknowns:
                if (
                    pending_act.id != action_id
                    and pending_act.tool_name == tool_name
                    and pending_act.args_digest == args_digest
                ):
                    if is_action_reconciled(pending_act):
                        # 人工已选择 close_unresolved：保留禁止自动重发事实，将本次重复尝试收口为 DENIED，允许模型正常向用户说明结果而不新增第二个 UNKNOWN
                        cached_unknown_closed_by_id = pending_act.id
                        if existing_action is not None:
                            await apply_action_approval_decision(
                                db,
                                existing_action.id,
                                tenant_id=int(run.tenant_id),
                                approved=False,
                                auth_ref=f"policy:closed_unresolved:{pending_act.id}",
                                result_ref={
                                    "content": json.dumps(
                                        {
                                            "error": "closed_unresolved_retry_blocked",
                                            "delivery_uncertain": True,
                                            "prior_action_id": pending_act.id,
                                            "message": (
                                                f"写操作 {display_name} 先前调用已按未解决（close_unresolved）结束，"
                                                "未经人工显式确认风险重做前禁止自动重发，请直接向用户说明未决结果。"
                                            ),
                                            "retryable": False,
                                        },
                                        ensure_ascii=False,
                                    )
                                },
                            )
                    else:
                        cached_unknown_block = True
                        blocking_unknown_action_id = pending_act.id
                        if existing_action is not None and existing_action.id != pending_act.id:
                            await apply_action_approval_decision(
                                db,
                                existing_action.id,
                                tenant_id=int(run.tenant_id),
                                approved=False,
                                auth_ref=f"policy:blocked_by_unknown:{pending_act.id}",
                                result_ref={
                                    "content": json.dumps(
                                        {
                                            "error": RunCallFailure.EXECUTION_ERROR.value,
                                            "delivery_uncertain": True,
                                            "action_id": pending_act.id,
                                            "message": (
                                                f"写操作 {display_name} 存在尚未完成人工核对的 UNKNOWN 记录"
                                                f"（action_id={pending_act.id}），已阻断重复执行。"
                                            ),
                                            "retryable": False,
                                        },
                                        ensure_ascii=False,
                                    )
                                },
                            )
                    break

        await _apply_blocking_unknown_guard()
        resource_fact: ResourceAuthorizationFact | None = None
        if not short_circuit_found and not cached_unknown_block and cached_unknown_closed_by_id is None and cached_failed_message is None:
            if spec is not None and spec.binding.resource_type:
                fact_resolver = get_resource_fact_resolver(spec.binding.resource_type)
                if fact_resolver is not None:
                    resource_fact = await fact_resolver(
                        db,
                        run,
                        spec,
                        facts=facts,
                        settings=settings,
                        tool_call_id=tool_call_id,
                        request_call_id=call_id,
                        lease_token=lease_token,
                        session_allowed_names=session_allowed_names,
                        approved_call_ids=approved_call_ids,
                    )
                    if resource_fact.call_kind is not None:
                        call_kind = resource_fact.call_kind
                    if resource_fact.effective_effect is not None:
                        auth_effect = resource_fact.effective_effect
                    if resource_fact.display_name is not None:
                        display_name = resource_fact.display_name
                    if resource_fact.call_timeout is not None:
                        call_timeout = resource_fact.call_timeout
                    verified_snapshot = resource_fact.verified_snapshot
            # 若动态资源解析将操作升级为 WRITE，再次执行 UNKNOWN 阻断守卫
            await _apply_blocking_unknown_guard()

        if not short_circuit_found and not cached_unknown_block and cached_unknown_closed_by_id is None and cached_failed_message is None:

            if spec is not None:
                effective_defn = (
                    replace(spec.definition, effect=resource_fact.effective_effect)
                    if resource_fact is not None and resource_fact.effective_effect is not None
                    else spec.definition
                )
                if resource_fact is not None:
                    live_decision = compose_tool_authorization(
                        effective_defn,
                        principal=facts.principal,
                        facts=facts,
                        resource_valid=resource_fact.resource_valid,
                        resource_denial_reason=resource_fact.resource_denial_reason,
                        resource_denial_message=resource_fact.resource_denial_message,
                        resource_published=resource_fact.resource_published,
                        credentials_available=resource_fact.credentials_available,
                        resource_ceiling_tier=resource_fact.resource_ceiling_tier,
                        grant_access_tier=resource_fact.grant_access_tier,
                        binding_access_tier=resource_fact.binding_access_tier,
                        extra_constraints=resource_fact.extra_constraints,
                        require_all=resource_fact.require_all,
                        policy_version=resource_fact.policy_version,
                        credential_ref=resource_fact.credential_ref or spec.binding.credential_ref,
                        resource_capability=resource_fact.resource_capability,
                    )
                else:
                    live_decision = compose_tool_authorization(
                        effective_defn,
                        principal=facts.principal,
                        facts=facts,
                        credential_ref=spec.binding.credential_ref,
                    )
                effective_decision = tighten_authorization_decisions(spec.decision, live_decision)
                verified_binding = replace(
                    spec.binding,
                    decision=effective_decision,
                    binding_version=(
                        resource_fact.binding_version
                        if resource_fact is not None and resource_fact.binding_version is not None
                        else spec.binding.binding_version
                    ),
                    published_version=(
                        resource_fact.published_version
                        if resource_fact is not None and resource_fact.published_version is not None
                        else spec.binding.published_version
                    ),
                    credential_ref=(
                        resource_fact.credential_ref
                        if resource_fact is not None and resource_fact.credential_ref is not None
                        else (effective_decision.credential_ref or spec.binding.credential_ref)
                    ),
                    constraints=effective_decision.constraints,
                )
                authorized_capability = (
                    effective_decision.effective_capabilities[0]
                    if effective_decision.effective_capabilities
                    else infer_tool_capability(
                        effective_defn,
                        principal=facts.principal,
                        facts=facts,
                        resource_capability=resource_fact.resource_capability if resource_fact is not None else None,
                    )
                )
                if effective_decision.is_denied:
                    denied_decision = effective_decision
                elif spec.decision.is_allowed and effective_decision.requires_approval:
                    has_explicit_approval = (
                        (approved_evidence is not None and call_id in approved_evidence)
                        or call_id in approved_call_ids
                    )
                    session_ok = False
                    if not has_explicit_approval and tool_name in session_allowed_names:
                        if resource_fact is not None:
                            session_ok = bool(
                                resource_fact.session_grant_token is not None
                                and await is_session_tool_allowed(
                                    db,
                                    run,
                                    tool_name,
                                    token=dict(resource_fact.session_grant_token),
                                    run_settings=settings.run,
                                )
                            )
                        else:
                            session_ok = await is_session_tool_allowed(db, run, tool_name, run_settings=settings.run)
                    if not has_explicit_approval and not session_ok:
                        denied_decision = ToolAuthorizationDecision(
                            outcome=ToolAuthOutcome.DENY,
                            reason=ToolAuthReason.APPROVAL_REQUIRED,
                            constraints=effective_decision.constraints,
                            policy_version=effective_decision.policy_version,
                            effective_tier=effective_decision.effective_tier,
                            source=effective_decision.source,
                            message="工具审批策略已在运行期间收紧，需人工确认后方可执行",
                            effective_capabilities=effective_decision.effective_capabilities,
                            effective_constraints=effective_decision.effective_constraints,
                            credential_ref=effective_decision.credential_ref,
                            audit_context=effective_decision.audit_context,
                        )

            if denied_decision is None and approved_evidence is not None and call_id in approved_evidence:
                evidence = approved_evidence[call_id]
                verify_spec = replace(spec, binding=verified_binding) if (spec is not None and verified_binding is not None) else spec
                if not verify_action_approval_evidence(
                    evidence,
                    spec=verify_spec,
                    principal=facts.principal,
                    args_digest=args_digest,
                ):
                    raise PermissionError("审批绑定校验失败：工具版本、凭据、主体、有效期或规范化参数已变化，请重新确认")

            if (
                denied_decision is None
                and resource_fact is not None
                and tool_name in session_allowed_names
                and call_id not in approved_call_ids
            ):
                if resource_fact.session_grant_token is None or not await is_session_tool_allowed(
                    db,
                    run,
                    tool_name,
                    token=dict(resource_fact.session_grant_token),
                    run_settings=settings.run,
                ):
                    raise PermissionError("会话放行已撤销或策略已变化，请重新确认工具调用")
                if not lease_token or run.lease_token != lease_token:
                    raise RunConflictError("执行器租约已失效")
                if resource_fact.on_session_grant_allowed is not None:
                    await resource_fact.on_session_grant_allowed(db, run, tool_call_id)

            if denied_decision is None:
                active_run_verified = (
                    await ToolContext(
                        sessions,
                        run.id,
                        run.owner_id,
                        lease_token,
                        settings=settings,
                        principal=execution_principal,
                    ).check_active(
                        db,
                        enabled=lambda _current: True,
                        run=run,
                        skip_agent_access=True,
                    )
                    is not None
                )
                if existing_action is not None and candidate_attempt is not None and args_error is not None:
                    await settle_unstarted_action(
                        db,
                        existing_action.id,
                        tenant_id=int(run.tenant_id),
                        attempt=candidate_attempt,
                        outcome=ToolActionState.FAILED,
                        failure_disposition=ToolFailureDisposition.NOT_SENT,
                        result_ref={"error": ToolFeedbackFailure.INVALID_ARGUMENTS, "content": args_error.message},
                    )
                elif existing_action is not None and candidate_attempt is not None and args_error is None:
                    if approved_evidence is not None and call_id in approved_evidence:
                        dispatch_auth_ref = f"interrupt:{approved_evidence[call_id].interrupt_id}"
                    elif effective_decision is not None:
                        dispatch_auth_ref = f"policy:{effective_decision.reason.value}"
                    elif spec is not None:
                        dispatch_auth_ref = f"policy:{spec.decision.reason.value}"
                    else:
                        dispatch_auth_ref = "policy:allow"
                    try:
                        await acquire_action_dispatch(
                            db,
                            existing_action.id,
                            attempt=candidate_attempt,
                            auth_ref=dispatch_auth_ref,
                        )
                    except RootBudgetExceededError as exc:
                        root_budget_error_payload = json.dumps(
                            {
                                "error": "root_budget_exceeded",
                                "message": str(exc),
                                "retryable": False,
                            },
                            ensure_ascii=False,
                        )
                        await settle_unstarted_action(
                            db,
                            existing_action.id,
                            tenant_id=int(run.tenant_id),
                            attempt=candidate_attempt,
                            outcome=ToolActionState.FAILED,
                            failure_disposition=ToolFailureDisposition.NOT_SENT,
                            result_ref={"error": "root_budget_exceeded", "content": root_budget_error_payload},
                        )
                    else:
                        dispatched_attempt = candidate_attempt
                elif existing_action is None and args_error is None and consumes_budget:
                    candidate_budget_key = f"safe_tool:{run.id}:{tool_call_id}"
                    budget_ok, budget_tracker = await get_action_budget_authority().reserve_root_budget_action(
                        db,
                        run_id=run.id,
                        action_id=candidate_budget_key,
                        units=1,
                    )
                    if not budget_ok:
                        root_budget_error_payload = json.dumps(
                            {
                                "error": "root_budget_exceeded",
                                "message": (
                                    f"根任务累计操作配额已耗尽（已用/预留/待核对 "
                                    f"{budget_tracker.committed_and_reserved}/{budget_tracker.max_total_actions}），拒绝继续派发工具操作"
                                ),
                                "retryable": False,
                            },
                            ensure_ascii=False,
                        )
                    else:
                        direct_budget_action_key = candidate_budget_key
            elif existing_action is not None and candidate_attempt is not None:
                await settle_unstarted_action(
                    db,
                    existing_action.id,
                    tenant_id=int(run.tenant_id),
                    attempt=candidate_attempt,
                    outcome=ToolActionState.REJECTED,
                    auth_ref=f"policy:{denied_decision.reason.value}",
                    result_ref={"content": build_auth_denial_json(denied_decision, display_name)},
                )

    if root_budget_error_payload is not None:
        raise ToolFailed(root_budget_error_payload)
    if short_circuit_found:
        return short_circuit_value
    if cached_unknown_closed_by_id is not None:
        raise ToolFailed(
            json.dumps(
                {
                    "error": "closed_unresolved_retry_blocked",
                    "delivery_uncertain": True,
                    "prior_action_id": cached_unknown_closed_by_id,
                    "message": (
                        f"写操作 {display_name} 先前调用已按未解决（close_unresolved）结束，"
                        "未经人工显式确认风险重做前禁止自动重发，请直接向用户说明未决结果。"
                    ),
                    "retryable": False,
                },
                ensure_ascii=False,
            )
        )
    if cached_unknown_block:
        raise ToolFailed(
            json.dumps(
                {
                    "error": RunCallFailure.EXECUTION_ERROR.value,
                    "delivery_uncertain": True,
                    "action_id": blocking_unknown_action_id,
                    "message": f"写操作 {display_name} 结果尚不确定（UNKNOWN），已阻断自动重试，请人工核对后再处理。",
                    "retryable": False,
                },
                ensure_ascii=False,
            )
        )
    if cached_failed_message is not None:
        raise ToolFailed(cached_failed_message)

    if denied_decision is not None:
        blocked_duration_ms = round((time.perf_counter() - exec_started) * 1000)
        if spec is not None:
            record_tool_execution_metric(
                tool_name=tool_name,
                tool_kind=spec.tool_kind,
                call_kind=call_kind,
                effect=spec.effect,
                succeeded=False,
                duration_ms=blocked_duration_ms,
                owner_id=owner_id,
            )
        return build_auth_denial_json(denied_decision, display_name)

    tool_runtime: ToolExecutionRuntime | None = None
    try:
        if args_error is not None:
            raise args_error
        authorized_invocation: AuthorizedInvocation | None = None
        if execution_principal is not None:
            final_decision = effective_decision or (
                spec.decision
                if spec is not None
                else ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED)
            )
            final_binding = verified_binding or (
                spec.binding
                if spec is not None
                else ToolBinding(
                    tool_name=tool_name,
                    decision=final_decision,
                    credential_ref=f"principal:{execution_principal.effective_principal_id}",
                )
            )
            final_capability = authorized_capability or Capability.of(
                CapabilityResource.WORKSPACE,
                CapabilityOperation.WRITE if auth_effect == ToolEffect.WRITE else CapabilityOperation.READ,
            )
            authorized_invocation = AuthorizedInvocation(
                invocation_id=action_id or tool_call_id,
                principal=execution_principal,
                capability=final_capability,
                verified_binding=final_binding,
                execution_budget=ExecutionBudget(
                    timeout_seconds=call_timeout,
                    consumes_tool_budget=spec.consumes_tool_budget if spec is not None else True,
                    uses_execution_slot=spec.uses_execution_slot if spec is not None else True,
                    max_output_bytes=settings.mcp.result_max_bytes if spec is not None and spec.call_kind == RunCallKind.MCP else None,
                ),
                decision=final_decision,
                action_id=action_id,
                tool_call_id=tool_call_id,
                args_digest=args_digest,
            )
        tool_runtime = ToolExecutionRuntime(
            tool_call_id=tool_call_id,
            verified_snapshot=verified_snapshot,
            active_run_verified=active_run_verified,
            action_id=action_id,
            authorized_invocation=authorized_invocation,
        )
        invoke_ctx = ToolContext(
            sessions,
            run_id,
            owner_id,
            lease_token,
            settings=settings,
            active_call_id=tool_call_id,
            runtime=tool_runtime,
            principal=execution_principal,
        )
        outer_timeout = call_timeout + 10 if (spec is not None and spec.timeout_cap is not None) else call_timeout
        with bind_tool_context(invoke_ctx):
            raw_output = await asyncio.wait_for(
                handler(args_dict),
                timeout=outer_timeout,
            )
    except (CallDeferred, ApprovalRequired) as deferred_exc:
        # 延迟中断分类结算：
        # 1) 若工具已落库外部副作用并登记回执（如同步委派已创建子 AgentRun 后抛 CallDeferred），必须结算为 SUCCEEDED 并记录 external_receipt；
        # 2) 若确无外部写副作用（如 ask_user / sleep_execution / approval），结算为 FAILED + NOT_SENT 并释放根预算预留。
        if action_id is not None and dispatched_attempt is not None:
            deferred_receipt: dict[str, Any] | None = None
            deferred_kind: str | None = None
            deferred_payload: dict[str, Any] | None = None
            if isinstance(deferred_exc, CallDeferred):
                if tool_runtime is not None:
                    deferred_receipt = tool_runtime.deferred_side_effect_receipt()
                if isinstance(deferred_exc.metadata, Mapping):
                    if deferred_receipt is None:
                        meta_receipt = deferred_exc.metadata.get("side_effect_receipt")
                        if isinstance(meta_receipt, Mapping) and meta_receipt:
                            deferred_receipt = dict(meta_receipt)
                    raw_kind = deferred_exc.metadata.get("interrupt_kind")
                    if isinstance(raw_kind, str) and raw_kind.strip():
                        deferred_kind = raw_kind.strip()
                    raw_payload = deferred_exc.metadata.get("payload")
                    if isinstance(raw_payload, Mapping) and raw_payload:
                        deferred_payload = dict(raw_payload)
            with suppress(Exception):
                async with sessions.begin() as db:
                    if deferred_receipt is not None:
                        deferred_result_ref: dict[str, Any] = {
                            "deferred": type(deferred_exc).__name__,
                            "requires_wait_interrupt": True,
                            "receipt": deferred_receipt,
                        }
                        if deferred_kind:
                            deferred_result_ref["interrupt_kind"] = deferred_kind
                        if deferred_payload is not None:
                            deferred_result_ref["wait_payload"] = deferred_payload
                        await complete_action_dispatch(
                            db,
                            action_id,
                            attempt=dispatched_attempt,
                            outcome=ToolActionState.SUCCEEDED,
                            external_receipt=deferred_receipt,
                            result_ref=deferred_result_ref,
                        )
                    else:
                        await complete_action_dispatch(
                            db,
                            action_id,
                            attempt=dispatched_attempt,
                            outcome=ToolActionState.FAILED,
                            failure_disposition=ToolFailureDisposition.NOT_SENT,
                            result_ref={"deferred": type(deferred_exc).__name__},
                        )
        elif direct_budget_action_key is not None:
            with suppress(Exception):
                async with sessions.begin() as db:
                    await get_action_budget_authority().release_root_budget_action(
                        db,
                        run_id=run_id,
                        action_id=direct_budget_action_key,
                    )
        raise
    except BaseException as exc:
        unwrapped: BaseException = (
            exc.__cause__
            if isinstance(exc, ToolRetryError) and isinstance(exc.__cause__, BaseException)
            else exc
        )
        failure_code = tool_exception_failure(unwrapped)
        is_write_effect = auth_effect == ToolEffect.WRITE or (spec is not None and spec.effect == ToolEffect.WRITE)
        is_confirmed_not_sent = request_not_sent(unwrapped) or isinstance(unwrapped, (ToolArgumentsError, ScriptInputToolError))
        is_confirmed_remote_failure = (
            isinstance(unwrapped, RemoteToolError)
            and (is_confirmed_tool_error(unwrapped.message) or unwrapped.failure_code == RunCallFailure.INVALID_OUTPUT)
        ) or (isinstance(unwrapped, ModelRetry) and not isinstance(unwrapped, RemoteCallTimeoutError))
        is_confirmed_no_side_effect = is_confirmed_not_sent or is_confirmed_remote_failure
        uncertain_write = is_write_effect and not is_confirmed_no_side_effect
        err_duration_ms = round((time.perf_counter() - exec_started) * 1000)
        logger.warning(
            "工具执行失败 run_id={} tool={} call_id={} failure_code={} uncertain_write={} exc_type={} duration_ms={:.1f}",
            run_id,
            tool_name,
            tool_call_id,
            failure_code,
            uncertain_write,
            type(unwrapped).__name__,
            err_duration_ms,
        )
        if action_id is not None and dispatched_attempt is not None:
            if is_confirmed_not_sent:
                ledger_outcome = ToolActionState.FAILED
                ledger_disposition = ToolFailureDisposition.NOT_SENT
            elif is_confirmed_remote_failure:
                ledger_outcome = ToolActionState.FAILED
                ledger_disposition = ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE
            else:
                ledger_outcome = ToolActionState.UNKNOWN
                ledger_disposition = ToolFailureDisposition.UNCERTAIN
            err_preview = (
                tool_error_content(
                    unwrapped,
                    failure_code,
                    timeout_seconds=call_timeout,
                    has_background_commands="start_command" in managed_tool_names,
                )
                if isinstance(unwrapped, Exception)
                else call_failure_message(failure_code)
            )

            async def _record_ledger_failure() -> None:
                with suppress(RunConflictError):
                    async with sessions.begin() as db:
                        await complete_action_dispatch(
                            db,
                            action_id,
                            attempt=dispatched_attempt,
                            outcome=ledger_outcome,
                            failure_disposition=ledger_disposition,
                            result_ref={"error": failure_code.value, "content": err_preview},
                        )

            if isinstance(unwrapped, asyncio.CancelledError):
                with suppress(Exception):
                    await asyncio.shield(_record_ledger_failure())
            else:
                await _record_ledger_failure()
        elif direct_budget_action_key is not None:

            async def _record_direct_budget_failure() -> None:
                with suppress(RunConflictError):
                    async with sessions.begin() as db:
                        budget_authority = get_action_budget_authority()
                        if is_confirmed_not_sent:
                            await budget_authority.release_root_budget_action(
                                db,
                                run_id=run_id,
                                action_id=direct_budget_action_key,
                            )
                        else:
                            await budget_authority.settle_root_budget_action(
                                db,
                                run_id=run_id,
                                action_id=direct_budget_action_key,
                                actual_units=1,
                                unknown=False,
                            )

            if isinstance(unwrapped, asyncio.CancelledError):
                with suppress(Exception):
                    await asyncio.shield(_record_direct_budget_failure())
            else:
                await _record_direct_budget_failure()
        approval_revoked = False
        if uncertain_write:
            with suppress(RunConflictError):
                async with sessions.begin() as db:
                    current_run = await db.get(AgentRun, run_id)
                    if current_run is not None:
                        approval_revoked = await revoke_session_tool_grant(
                            db,
                            current_run,
                            tool_name,
                            run_settings=settings.run,
                        )
        if spec is not None:
            record_tool_execution_metric(
                tool_name=tool_name,
                tool_kind=spec.tool_kind,
                call_kind=call_kind,
                effect=spec.effect,
                succeeded=False,
                duration_ms=err_duration_ms,
                owner_id=owner_id,
            )
        if not isinstance(unwrapped, Exception):
            raise
        if isinstance(unwrapped, RunConflictError):
            raise unwrapped
        if isinstance(unwrapped.__cause__, RunConflictError):
            raise unwrapped.__cause__
        if uncertain_write:
            needs_reapproval = approval_revoked or (spec is not None and spec.requires_approval)
            uncertain_tail = (
                "后续如重试须经人工重新审批；请先核实业务状态，切勿盲目重复写入。"
                if needs_reapproval
                else "请先核查工作区或外部状态，确认是否已产生部分副作用后再决定是否重试。"
            )
            raise ToolFailed(
                json.dumps(
                    {
                        "error": failure_code.value,
                        "delivery_uncertain": True,
                        "approval_revoked": approval_revoked,
                        "message": f"写操作 {display_name} 在执行期间发生超时或连接异常，结果不确定。{uncertain_tail}",
                        "retryable": False,
                    },
                    ensure_ascii=False,
                )
            ) from None
        raise ToolFailed(
            tool_error_content(
                unwrapped,
                failure_code,
                timeout_seconds=call_timeout,
                has_background_commands="start_command" in managed_tool_names,
            )
        ) from None

    if isinstance(raw_output, ToolDenied):
        result_content: Any = raw_output.message
        result_artifact: dict[str, Any] | None = None
        is_error_result = True
        result_outcome = "denied"
    elif isinstance(raw_output, ToolReturn):
        result_content = raw_output.return_value
        result_artifact = raw_output.metadata if isinstance(raw_output.metadata, dict) else None
        is_error_result = bool(result_artifact and result_artifact.get("is_error"))
        result_outcome = "failed" if is_error_result else "success"
    elif isinstance(raw_output, ToolReturnPart):
        result_content = raw_output.content
        result_artifact = raw_output.metadata if isinstance(raw_output.metadata, dict) else None
        is_error_result = raw_output.outcome != "success" or bool(result_artifact and result_artifact.get("is_error"))
        result_outcome = raw_output.outcome
    else:
        result_content = raw_output
        result_artifact = None
        is_error_result = False
        result_outcome = "success"

    done_duration_ms = round((time.perf_counter() - exec_started) * 1000)
    if action_id is not None and dispatched_attempt is not None:
        safe_content = (
            result_content
            if isinstance(result_content, (str, int, float, bool, list, dict)) or result_content is None
            else str(result_content)
        )
        ledger_result_ref = {
            "content": safe_content,
            "outcome": result_outcome,
            "metadata": result_artifact,
        }
        async with sessions.begin() as db:
            _, committed = await complete_action_dispatch(
                db,
                action_id,
                attempt=dispatched_attempt,
                outcome=ToolActionState.FAILED if isinstance(raw_output, ToolDenied) else ToolActionState.SUCCEEDED,
                failure_disposition=ToolFailureDisposition.NOT_SENT if isinstance(raw_output, ToolDenied) else None,
                result_ref=ledger_result_ref,
            )
        if not committed:
            raise RunConflictError("工具操作结果提交时执行租约已失效")
    elif direct_budget_action_key is not None:
        async with sessions.begin() as db:
            budget_authority = get_action_budget_authority()
            if isinstance(raw_output, ToolDenied):
                await budget_authority.release_root_budget_action(
                    db,
                    run_id=run_id,
                    action_id=direct_budget_action_key,
                )
            else:
                await budget_authority.settle_root_budget_action(
                    db,
                    run_id=run_id,
                    action_id=direct_budget_action_key,
                    actual_units=1,
                    unknown=False,
                )
    if spec is not None:
        record_tool_execution_metric(
            tool_name=tool_name,
            tool_kind=spec.tool_kind,
            call_kind=call_kind,
            effect=spec.effect,
            succeeded=not is_error_result,
            duration_ms=done_duration_ms,
            owner_id=owner_id,
        )
    return raw_output
