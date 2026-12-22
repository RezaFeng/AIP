from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext, suppress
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
import app.core.enums.run as _er
import app.core.enums.tool as _et
from app.core.execution import AttemptRef, RootBudgetExceededError, RunConflictError, attempt_fencing_predicates, get_action_budget_authority
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings
from app.core.telemetry import harness_span, record_span
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunToolAction
import app.services.auth.approvals as _ap
import app.services.auth.authorization as _az
from app.services.auth.approvals import canonicalize_tool_arguments as canonicalize_tool_arguments
import app.services.tools.definitions as _td
from app.services.tools.bindings import ToolContext, ToolSpec, bind_tool_context
from app.services.tools.definitions import AuthorizedInvocation as AuthorizedInvocation, ExecutionBudget as ExecutionBudget

_A, _S, _D, _F, _RS = RunToolAction, _er.ToolActionState, _er.ToolFailureDisposition, _er.RunCallFailure, _er.RunState
UNSTARTED_ACTION_STATES = (_S.PREPARED.value, _S.WAITING_APPROVAL.value, _S.AUTHORIZED.value)
NON_SETTLED_ACTION_STATES = (*UNSTARTED_ACTION_STATES, _S.DISPATCHING.value, _S.UNKNOWN.value)
RECONCILIATION_ALLOWED_OUTCOMES = ("confirm_succeeded", "confirm_not_executed", "close_unresolved")
_TERMINAL_RUN_STATES = (_RS.COMPLETED, _RS.FAILED, _RS.CANCELLED, _RS.TIMED_OUT)
_RETRYABLE_FAILURES = frozenset(
    {_F.TIMEOUT, _F.INVALID_ARGUMENTS, _F.INPUT_REJECTED, _F.RATE_LIMITED, _F.CONNECTION_FAILED, _F.REMOTE_ERROR, _F.RESPONSE_LIMIT}
)
_NON_RETRYABLE_MODEL_RETRY = frozenset({_F.PERMISSION_DENIED, _F.AUTHENTICATION_FAILED, _F.CONFIGURATION_ERROR})
_REC_META = {
    "confirm_succeeded": (_S.SUCCEEDED.value, None, "人工核对已确认该外部操作执行成功。"),
    "confirm_not_executed": (_S.FAILED.value, _D.NOT_SENT.value, "人工核对已确认该外部操作未实际发生。"),
    "close_unresolved": (_S.UNKNOWN.value, _D.UNCERTAIN.value, "人工已确认将该不确定操作结束为未解决状态，禁止自动重试。"),
}


@dataclass(frozen=True, slots=True)
class PlannedToolActionInput:
    step_seq: int
    tool_call_id: str
    tool_name: str
    tool_version: str | None
    args_digest: str
    effect: str
    recovery: str
    auth_ref: str | None = None
    event_id: str | None = None


class ToolExecutionTimeoutError(Exception):
    failure_code = _F.TIMEOUT


def _jerr(code: str, msg: str, *, retryable: bool = False, **extra: Any) -> str:
    return json.dumps({"error": code, **extra, "message": msg, "retryable": retryable}, ensure_ascii=False)


def is_action_reconciled(action: RunToolAction) -> bool:
    rec = action.external_receipt.get("reconciliation") if isinstance(action.external_receipt, Mapping) else None
    return isinstance(rec, Mapping) and bool(rec.get("outcome"))


def _att(run: AgentRun, token: str) -> AttemptRef:
    return AttemptRef(run_id=run.id, tenant_id=int(run.tenant_id), worker_id=run.worker_id, epoch=int(run.lease_epoch or 0), token=token)


def build_reconciliation_action_item(act: RunToolAction) -> dict[str, Any]:
    d, r = str(act.args_digest or ""), act.external_receipt
    return {
        "action_id": act.id,
        "call_id": act.tool_call_id,
        "name": act.tool_name,
        "tool_name": act.tool_name,
        "step_seq": int(act.step_seq),
        "tool_version": act.tool_version,
        "args_digest": act.args_digest,
        "args_summary": f"args_sha256:{d[:12]}" if d else "",
        "allowed_outcomes": list(RECONCILIATION_ALLOWED_OUTCOMES),
        "recovery": act.recovery,
        "dispatch_epoch": int(act.dispatch_epoch or 0),
        "dispatched_at": act.dispatched_at.isoformat() if act.dispatched_at is not None else None,
        "external_receipt": dict(r) if isinstance(r, Mapping) else None,
    }


async def _get_action(db: AsyncSession, action_id: str, tenant_id: int, *, run_id: str | None = None, for_update: bool = False) -> RunToolAction | None:
    stmt = (
        select(_A)
        .where(_A.id == action_id, _A.tenant_id == int(tenant_id), _A.is_deleted == 0, *([_A.run_id == run_id] if run_id is not None else []))
        .execution_options(populate_existing=True)
    )
    return await db.scalar(stmt.with_for_update() if for_update else stmt)


def _new_action(tenant_id: int, run_id: str, step_id: str, state: str, **vals: Any) -> RunToolAction:
    base: dict[str, Any] = {"id": str(uuid4()), "tenant_id": int(tenant_id), "run_id": run_id, "committed_step_id": step_id, "state": state}
    return _A(**(base | {"dispatch_epoch": 0, "version": 1, "is_deleted": 0, "status": 1} | vals))


async def _cas(db: AsyncSession, where: Sequence[Any], **vals: Any) -> bool:
    vals.setdefault("update_time", shanghai_now(naive=True))
    return (await db.execute(update(_A).where(*where, _A.is_deleted == 0).values(**vals).execution_options(synchronize_session=False))).rowcount == 1


async def _cas_act(db: AsyncSession, act: RunToolAction, tenant_id: int, *extra: Any, now: Any = None, **vals: Any) -> bool:
    ts = now if now is not None else shanghai_now(naive=True)
    return await _cas(db, (_A.id == act.id, _A.tenant_id == int(tenant_id), _A.version == act.version, *extra), version=act.version + 1, update_time=ts, **vals)


def _err_res(code: str, msg: str, *, disp: _er.ToolFailureDisposition | None = None, **extra: Any) -> dict[str, Any]:
    return {"error": code, **extra, "content": msg, **({"disposition": disp.value} if disp else {})}


def _dref_for(approved_evidence: Mapping[str, _ap.ApprovedActionEvidence] | None, call_id: str, dec: _az.ToolAuthorizationDecision | None) -> str:
    if approved_evidence and call_id in approved_evidence:
        return f"interrupt:{approved_evidence[call_id].interrupt_id}"
    return f"policy:{dec.reason.value}" if dec is not None else "policy:allow"


async def prepare_planned_tool_actions(
    db: AsyncSession, *, tenant_id: int, run_id: str, committed_step_id: str, items: Sequence[PlannedToolActionInput]
) -> list[RunToolAction]:
    if not items:
        return []
    by_seq = {int(r.step_seq): r for r in await list_run_tool_actions(db, tenant_id=tenant_id, run_id=run_id, committed_step_id=committed_step_id)}
    ordered: list[RunToolAction] = []
    for it in items:
        if (row := by_seq.get(int(it.step_seq))) is None:
            kw: dict[str, Any] = {
                "step_seq": int(it.step_seq),
                "tool_call_id": it.tool_call_id,
                "event_id": it.event_id,
                "tool_name": it.tool_name,
                "tool_version": it.tool_version,
                "args_digest": it.args_digest,
                "auth_ref": it.auth_ref,
                "effect": it.effect,
                "recovery": it.recovery,
            }
            db.add(row := _new_action(tenant_id, run_id, committed_step_id, _S.PREPARED.value, **kw))
            by_seq[int(it.step_seq)] = row
        ordered.append(row)
    await db.flush()
    return ordered


async def list_run_tool_actions(
    db: AsyncSession,
    *,
    tenant_id: int,
    run_id: str,
    states: Sequence[str] | None = None,
    committed_step_id: str | None = None,
    exclude_reconciled: bool = False,
) -> list[RunToolAction]:
    order = (_A.step_seq.asc(),) if committed_step_id is not None else (_A.create_time.asc(), _A.step_seq.asc())
    stmt = (
        select(_A)
        .where(
            _A.tenant_id == int(tenant_id),
            _A.run_id == run_id,
            _A.is_deleted == 0,
            *([_A.committed_step_id == committed_step_id] if committed_step_id is not None else []),
            *([_A.state.in_(tuple(states))] if states is not None else []),
        )
        .order_by(*order)
        .execution_options(populate_existing=True)
    )
    rows = list((await db.scalars(stmt)).all())
    return [r for r in rows if not (r.state == _S.UNKNOWN.value and is_action_reconciled(r))] if exclude_reconciled else rows


async def list_step_tool_actions(db: AsyncSession, *, tenant_id: int, run_id: str, committed_step_id: str) -> list[RunToolAction]:
    return await list_run_tool_actions(db, tenant_id=tenant_id, run_id=run_id, committed_step_id=committed_step_id)


async def list_run_unresolved_actions(db: AsyncSession, *, tenant_id: int, run_id: str) -> list[RunToolAction]:
    return await list_run_tool_actions(db, tenant_id=tenant_id, run_id=run_id, states=(_S.DISPATCHING.value, _S.UNKNOWN.value), exclude_reconciled=True)


async def list_run_non_settled_actions(db: AsyncSession, *, tenant_id: int, run_id: str) -> list[RunToolAction]:
    return await list_run_tool_actions(db, tenant_id=tenant_id, run_id=run_id, states=NON_SETTLED_ACTION_STATES, exclude_reconciled=True)


async def _find_blocking_unknown(
    db: AsyncSession, *, tenant_id: int, run_id: str, thread_id: str | None, tool_name: str, args_digest: str, exclude_id: str | None
) -> RunToolAction | None:
    tid, cleaned, sc = int(tenant_id), (thread_id or "").strip(), and_(_A.run_id == run_id, _A.state == _S.UNKNOWN.value)
    if cleaned:
        sc = or_(
            sc,
            and_(
                _A.run_id != run_id,
                AgentRun.thread_id == cleaned,
                or_(_A.state == _S.UNKNOWN.value, and_(_A.state == _S.DISPATCHING.value, AgentRun.state.in_(_TERMINAL_RUN_STATES))),
            ),
        )
    stmt = (
        select(_A)
        .join(AgentRun, AgentRun.id == _A.run_id)
        .where(
            _A.tenant_id == tid,
            _A.is_deleted == 0,
            _A.tool_name == tool_name,
            _A.args_digest == args_digest,
            AgentRun.tenant_id == tid,
            AgentRun.is_deleted == 0,
            sc,
        )
        .order_by(_A.create_time.asc(), _A.step_seq.asc())
        .execution_options(populate_existing=True)
    )
    rows = (await db.scalars(stmt)).all()
    rows_f = [r for r in rows if r.id != exclude_id]
    return next((r for r in rows_f if r.run_id == run_id), next((r for r in rows_f if not (r.state == _S.UNKNOWN.value and is_action_reconciled(r))), None))


def _run_matches_attempt(run: AgentRun | None, attempt: AttemptRef, *, allowed: tuple[_er.RunState, ...] = (_RS.RUNNING,)) -> bool:
    return bool(
        run is not None
        and run.is_deleted == 0
        and run.state in allowed
        and int(run.tenant_id) == attempt.tenant_id
        and run.id == attempt.run_id
        and run.worker_id == attempt.worker_id
        and run.lease_token == attempt.token
        and int(run.lease_epoch or 0) == attempt.epoch
    )


async def _lock_fenced_run_and_root(db: AsyncSession, *, attempt: AttemptRef, allowed: tuple[_er.RunState, ...], fence_err: str) -> tuple[AgentRun, AgentRun]:
    auth = get_action_budget_authority()
    for _ in range(4):
        root_id = await auth.resolve_root_run_id(db, attempt.run_id)
        async with db.begin_nested() as sp:
            q = select(AgentRun).where(AgentRun.id.in_(sorted({attempt.run_id, root_id}))).order_by(AgentRun.id.asc()).with_for_update()
            by_id = {r.id: r for r in (await db.scalars(q.execution_options(populate_existing=True))).all()}
            if not _run_matches_attempt(cur := by_id.get(attempt.run_id), attempt, allowed=allowed):
                raise RunConflictError(fence_err)
            if (root := by_id.get(root_id)) and root.parent_run_id is None and cur and await auth.resolve_root_run_id(db, attempt.run_id) == root_id:
                return cur, root
            await sp.rollback()
    raise RunConflictError("监督根并发转交持续冲突，拒绝操作")


async def settle_unstarted_action(
    db: AsyncSession,
    action_id: str,
    *,
    tenant_id: int,
    attempt: AttemptRef,
    outcome: _er.ToolActionState,
    failure_disposition: _er.ToolFailureDisposition | None = None,
    auth_ref: str | None = None,
    result_ref: Mapping[str, Any] | None = None,
    expected_states: Sequence[str] = UNSTARTED_ACTION_STATES,
    expected_version: int | None = None,
    release_budget: bool = True,
) -> bool:
    if outcome not in (_S.FAILED, _S.REJECTED) or int(tenant_id) != attempt.tenant_id:
        raise (
            ValueError(f"未发出动作仅允许结算为 FAILED 或 REJECTED：{outcome}")
            if outcome not in (_S.FAILED, _S.REJECTED)
            else RunConflictError("执行权租户与工具动作台账租户不一致，拒绝结算")
        )
    if not (allowed := tuple(s for s in expected_states if s in UNSTARTED_ACTION_STATES)):
        return False
    _, root = await _lock_fenced_run_and_root(
        db, attempt=attempt, allowed=(_RS.RUNNING, _RS.CANCEL_REQUESTED), fence_err="执行器租约已失效或运行已被接管，拒绝结算未发出工具动作"
    )
    act = await _get_action(db, action_id, tenant_id, run_id=attempt.run_id)
    now, ver = shanghai_now(naive=True), expected_version if (expected_version is not None or act is None) else act.version
    if (
        act is None
        or act.state not in allowed
        or act.version != ver
        or not await _cas_act(
            db,
            act,
            tenant_id,
            _A.run_id == attempt.run_id,
            _A.state.in_(allowed),
            now=now,
            state=outcome.value,
            finished_at=now,
            failure_disposition=(failure_disposition or _D.NOT_SENT).value if outcome == _S.FAILED else None,
            **({"auth_ref": auth_ref} if auth_ref is not None else {}),
            **({"result_ref": dict(result_ref)} if result_ref is not None else {}),
        )
    ):
        return False
    if release_budget:
        await get_action_budget_authority().release_root_budget_action(db, run_id=act.run_id, action_id=f"tool_action:{act.id}", locked_root=root)
    return True


async def mark_action_waiting_approval(db: AsyncSession, action_id: str, *, tenant_id: int, interrupt_id: str) -> bool:
    return await _cas(
        db,
        (_A.id == action_id, _A.tenant_id == int(tenant_id), _A.state == _S.PREPARED.value),
        state=_S.WAITING_APPROVAL.value,
        auth_ref=f"interrupt:{interrupt_id}",
        version=_A.version + 1,
    )


async def apply_action_approval_decision(
    db: AsyncSession, action_id: str, *, tenant_id: int, approved: bool, auth_ref: str, result_ref: Mapping[str, Any] | None = None
) -> bool:
    now = shanghai_now(naive=True)
    extra: dict[str, Any] = {} if approved else {"finished_at": now, **({"result_ref": dict(result_ref)} if result_ref is not None else {})}
    return await _cas(
        db,
        (_A.id == action_id, _A.tenant_id == int(tenant_id), _A.state.in_((_S.PREPARED.value, _S.WAITING_APPROVAL.value))),
        state=_S.AUTHORIZED.value if approved else _S.REJECTED.value,
        auth_ref=auth_ref,
        version=_A.version + 1,
        update_time=now,
        **extra,
    )


async def acquire_action_dispatch(db: AsyncSession, action_id: str, *, attempt: AttemptRef, auth_ref: str | None = None) -> RunToolAction:
    run, root = await _lock_fenced_run_and_root(db, attempt=attempt, allowed=(_RS.RUNNING,), fence_err="运行已取消或执行世代已变更，拒绝取得本地派发权")
    if (act := await _get_action(db, action_id, attempt.tenant_id, run_id=attempt.run_id, for_update=True)) is None:
        raise RunConflictError("目标工具操作记录不存在")
    if act.state not in (_S.PREPARED.value, _S.AUTHORIZED.value):
        raise RunConflictError(f"工具操作记录当前状态为 {act.state}，禁止重复派发")
    if (
        act.effect == _et.ToolEffect.WRITE.value
        and (
            hit := await _find_blocking_unknown(
                db,
                tenant_id=attempt.tenant_id,
                run_id=attempt.run_id,
                thread_id=run.thread_id,
                tool_name=act.tool_name,
                args_digest=act.args_digest,
                exclude_id=act.id,
            )
        )
        is not None
    ):
        raise RunConflictError(f"存在未核对或未决的外部副作用操作（action_id={hit.id}），核对确认前禁止重复派发")
    ok, tracker = await get_action_budget_authority().reserve_root_budget_action(
        db, run_id=attempt.run_id, action_id=f"tool_action:{act.id}", units=1, locked_root=root
    )
    if not ok:
        rej = tracker.format_action_budget_rejection("工具操作")
        raise RootBudgetExceededError(str(rej["message"]), budget_status=str(rej["budget_status"]))
    now = shanghai_now(naive=True)
    dkw: dict[str, Any] = {
        "state": _S.DISPATCHING.value,
        "dispatch_epoch": attempt.epoch,
        "dispatch_worker_id": attempt.worker_id,
        "dispatch_attempt_token": attempt.token,
        "dispatched_at": now,
        **({"auth_ref": auth_ref} if auth_ref is not None else {}),
    }
    if not await _cas_act(db, act, attempt.tenant_id, _A.state.in_((_S.PREPARED.value, _S.AUTHORIZED.value)), now=now, **dkw):
        raise RunConflictError("工具操作派发权竞争失败，已被其他尝试占用")
    await db.refresh(act)
    return act


async def complete_action_dispatch(
    db: AsyncSession,
    action_id: str,
    *,
    attempt: AttemptRef,
    outcome: _er.ToolActionState,
    failure_disposition: _er.ToolFailureDisposition | None = None,
    external_receipt: Mapping[str, Any] | None = None,
    result_ref: Mapping[str, Any] | None = None,
) -> tuple[RunToolAction, bool]:
    if outcome not in (_S.SUCCEEDED, _S.FAILED, _S.UNKNOWN):
        raise ValueError(f"非法工具操作完成态：{outcome}")
    if (act := await _get_action(db, action_id, attempt.tenant_id, run_id=attempt.run_id)) is None:
        raise RunConflictError("目标工具操作记录不存在")
    now, cs = shanghai_now(naive=True), (_RS.RUNNING, _RS.CANCEL_REQUESTED)
    fence = (*attempt_fencing_predicates(AgentRun, attempt), AgentRun.state.in_(cs), AgentRun.is_deleted == 0)
    ckw: dict[str, Any] = {
        "state": outcome.value,
        "failure_disposition": failure_disposition.value if failure_disposition else None,
        "finished_at": now if outcome in (_S.SUCCEEDED, _S.FAILED) else None,
        **({"external_receipt": {**(act.external_receipt or {}), **dict(external_receipt)}} if external_receipt is not None else {}),
        **({"result_ref": dict(result_ref)} if result_ref is not None else {}),
    }
    if (
        _run_matches_attempt(await db.get(AgentRun, attempt.run_id), attempt, allowed=cs)
        and int(act.dispatch_epoch or 0) == attempt.epoch
        and act.dispatch_attempt_token == attempt.token
        and act.state == _S.DISPATCHING.value
        and await _cas_act(
            db,
            act,
            attempt.tenant_id,
            _A.state == _S.DISPATCHING.value,
            _A.dispatch_epoch == attempt.epoch,
            _A.dispatch_attempt_token == attempt.token,
            exists(select(1).where(*fence)),
            now=now,
            **ckw,
        )
    ):
        await db.refresh(act)
        auth, bkey = get_action_budget_authority(), f"tool_action:{act.id}"
        await (
            auth.release_root_budget_action(db, run_id=act.run_id, action_id=bkey)
            if (outcome == _S.FAILED and failure_disposition == _D.NOT_SENT)
            else auth.settle_root_budget_action(db, run_id=act.run_id, action_id=bkey, actual_units=1, unknown=(outcome == _S.UNKNOWN))
        )
        return act, True
    if external_receipt is not None and act.state in (_S.DISPATCHING.value, _S.UNKNOWN.value):
        prev = act.external_receipt if isinstance(act.external_receipt, Mapping) else {}
        late_row = {
            "from_epoch": attempt.epoch,
            "from_worker_id": attempt.worker_id,
            "outcome_hint": outcome.value,
            "recorded_at": now.isoformat(),
            "receipt": dict(external_receipt),
        }
        late = [*(prev["late_receipts"] if isinstance(prev.get("late_receipts"), list) else ()), late_row][-10:]
        await _cas_act(
            db, act, attempt.tenant_id, _A.state.in_((_S.DISPATCHING.value, _S.UNKNOWN.value)), now=now, external_receipt={**prev, "late_receipts": late}
        )
        await db.refresh(act)
    return act, False


async def mark_dispatching_action_unknown(db: AsyncSession, action_id: str, *, tenant_id: int, reason: str = "worker_failover_uncertain") -> bool:
    now, act = shanghai_now(naive=True), await _get_action(db, action_id, tenant_id)
    if act is None or act.state != _S.DISPATCHING.value:
        return False
    rec = {**(act.external_receipt or {}), "recovery_note": reason, "marked_unknown_at": now.isoformat()}
    if not await _cas_act(
        db, act, tenant_id, _A.state == _S.DISPATCHING.value, now=now, state=_S.UNKNOWN.value, failure_disposition=_D.UNCERTAIN.value, external_receipt=rec
    ):
        return False
    await get_action_budget_authority().settle_root_budget_action(db, run_id=act.run_id, action_id=f"tool_action:{act.id}", actual_units=1, unknown=True)
    return True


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
    if (cfg := _REC_META.get(norm := outcome.replace("confirmed_", "confirm_").replace("closed_", "close_"))) is None:
        raise ValueError(f"不支持的 UNKNOWN 对账结论：{outcome}")
    now, act = shanghai_now(naive=True), await _get_action(db, action_id, tenant_id)
    if act is None or act.state not in (_S.UNKNOWN.value, _S.DISPATCHING.value) or is_action_reconciled(act):
        raise RunConflictError("待核对的工具操作记录不存在或已完成对账")
    next_st, disp, def_msg = cfg
    rec: dict[str, Any] = {
        "outcome": norm,
        "reconciled_by": int(reconciled_by),
        "reconciled_at": now.isoformat(),
        "evidence": dict(evidence or {}),
        **({"interrupt_id": interrupt_id} if interrupt_id else {}),
    }
    rref: dict[str, Any] = {
        "content": result_content or def_msg,
        "reconciled": True,
        "outcome": norm,
        **({"unresolved_closed": True} if norm == "close_unresolved" else {}),
    }
    superseded: RunToolAction | None = None
    if norm == "confirm_not_executed":
        if retry_requested and not acknowledge_risk:
            raise ValueError("人工决定重做必须显式确认重复副作用风险（acknowledge_risk=true）")
        rec |= {"retry_requested": bool(retry_requested), "acknowledge_risk": bool(acknowledge_risk)}
        rref["retry_requested"] = bool(retry_requested)
        if retry_requested and new_step_id:
            skw: dict[str, Any] = {
                "step_seq": int(act.step_seq),
                "tool_call_id": act.tool_call_id,
                "event_id": act.event_id,
                "tool_name": act.tool_name,
                "tool_version": act.tool_version,
                "args_digest": act.args_digest,
                "auth_ref": f"reconciliation:{interrupt_id or act.id}",
                "effect": act.effect,
                "recovery": act.recovery,
                "external_receipt": {"retry_of_action_id": act.id, "acknowledge_risk": True},
            }
            db.add(superseded := _new_action(act.tenant_id, act.run_id, new_step_id, _S.AUTHORIZED.value, **skw))
            rec["superseded_by_action_id"] = rref["superseded_by_action_id"] = superseded.id
    if not await _cas_act(
        db,
        act,
        tenant_id,
        _A.state.in_((_S.UNKNOWN.value, _S.DISPATCHING.value)),
        now=now,
        state=next_st,
        failure_disposition=disp,
        external_receipt={**(act.external_receipt or {}), "reconciliation": rec},
        result_ref=rref,
        finished_at=now,
    ):
        raise RunConflictError("工具操作对账并发冲突，状态已被更新")
    if norm == "confirm_not_executed":
        await get_action_budget_authority().release_root_budget_action(db, run_id=act.run_id, action_id=f"tool_action:{act.id}")
    else:
        await get_action_budget_authority().settle_root_budget_action(db, run_id=act.run_id, action_id=f"tool_action:{act.id}", actual_units=1, unknown=False)
    await db.flush()
    await db.refresh(act)
    return act, superseded


def _blocked_unknown_json(display_name: str, action_id: str | None) -> str:
    return _jerr(
        _F.EXECUTION_ERROR.value,
        f"写操作 {display_name} 结果尚不确定（UNKNOWN），已阻断自动重试，请人工核对后再处理。",
        delivery_uncertain=True,
        action_id=action_id,
    )


def _budget_err_json(msg: Any, status: Any) -> str:
    s = str(status)
    return _jerr("root_budget_exceeded", str(msg), retryable=s == "temporarily_reserved", budget_status=s)


_RF_KEYS = (
    "resource_valid resource_denial_reason resource_denial_message resource_published credentials_available "
    "resource_ceiling_tier grant_access_tier binding_access_tier extra_constraints require_all policy_version resource_capability"
).split()


def evaluate_live_tool_authorization(
    spec: ToolSpec, *, principal: ExecutionPrincipal, facts: _az.ToolPolicyFacts, resource_fact: _az.ResourceAuthorizationFact | None = None
) -> tuple[_az.ToolAuthorizationDecision, _az.ToolBinding, _az.Capability]:
    rf = resource_fact or _az.ResourceAuthorizationFact()
    defn = replace(spec.definition, effect=rf.effective_effect) if rf.effective_effect is not None else spec.definition
    rf_kw = {k: getattr(rf, k) for k in _RF_KEYS}
    live = _az.compose_tool_authorization(defn, principal=principal, facts=facts, credential_ref=rf.credential_ref or spec.binding.credential_ref, **rf_kw)
    dec = _az.tighten_authorization_decisions(spec.decision, live)
    binding = replace(
        spec.binding,
        decision=dec,
        constraints=dec.constraints,
        binding_version=rf.binding_version or spec.binding.binding_version,
        published_version=rf.published_version if rf.published_version is not None else spec.binding.published_version,
        credential_ref=rf.credential_ref or dec.credential_ref or spec.binding.credential_ref,
    )
    cap = (
        dec.effective_capabilities[0]
        if dec.effective_capabilities
        else _az.infer_tool_capability(defn, principal=principal, facts=facts, resource_capability=rf.resource_capability)
    )
    return dec, binding, cap


def extract_deferred_call_metadata(
    exc: CallDeferred | ApprovalRequired, *, runtime: _td.ToolExecutionRuntime | None = None
) -> tuple[dict[str, Any] | None, str | None, dict[str, Any] | None]:
    receipt = runtime.deferred_side_effect_receipt() if (isinstance(exc, CallDeferred) and runtime is not None) else None
    if not (isinstance(exc, CallDeferred) and isinstance(exc.metadata, Mapping)):
        return receipt, None, None
    if receipt is None and isinstance(mr := exc.metadata.get("side_effect_receipt"), Mapping) and mr:
        receipt = dict(mr)
    return (
        receipt,
        rk.strip() if isinstance(rk := exc.metadata.get("interrupt_kind"), str) and rk.strip() else None,
        dict(rp) if isinstance(rp := exc.metadata.get("payload"), Mapping) and rp else None,
    )


def normalize_tool_output(raw_output: Any) -> tuple[Any, dict[str, Any] | None, str, bool]:
    if isinstance(raw_output, ToolDenied):
        return raw_output.message, None, "denied", True
    if isinstance(raw_output, (ToolReturn, ToolReturnPart)):
        meta = raw_output.metadata if isinstance(raw_output.metadata, dict) else None
        is_ret = isinstance(raw_output, ToolReturn)
        out = ("failed" if (meta and meta.get("is_error")) else "success") if is_ret else raw_output.outcome
        return (raw_output.return_value if is_ret else raw_output.content), meta, out, (out != "success" or bool(meta and meta.get("is_error")))
    return raw_output, None, "success", False


def tool_error_content(exc: Exception, failure_code: _er.RunCallFailure, *, timeout_seconds: int | None = None, has_background_commands: bool = True) -> str:
    if isinstance(exc, (_td.ToolArgumentsError, _td.RemoteToolError, _td.RemoteCallTimeoutError)):
        return exc.message or str(exc)
    raw = (exc.message if isinstance(exc, ModelRetry) else str(exc)).strip()
    if isinstance(exc, ModelRetry) and raw:
        detail = str(_td.redact_sensitive_value(raw))
        if detail.startswith("{") and len(detail) <= 16 * 1024:
            with suppress(ValueError, TypeError):
                if isinstance(cand := json.loads(detail), dict) and isinstance(cand.get("error"), str):
                    return detail
        return _jerr(failure_code.value, detail[:2000], retryable=failure_code not in _NON_RETRYABLE_MODEL_RETRY)
    tip = (
        "如为长耗时沙箱命令，请改用 start_command 后台启动并用 check_command 查询进度。"
        if has_background_commands
        else "请拆分任务、缩小处理规模或优化耗时后重试。"
    )
    msg = (
        str(_td.redact_sensitive_value(raw))[:2000]
        if raw and failure_code in {_F.INVALID_ARGUMENTS, _F.INPUT_REJECTED}
        else (
            f"调用超过单次执行时限（当前上限 {timeout_seconds} 秒）。{tip}"
            if failure_code == _F.TIMEOUT and timeout_seconds is not None and timeout_seconds > 0
            else _er.call_failure_message(failure_code)
        )
    )
    return _jerr(failure_code.value, msg, retryable=failure_code in _RETRYABLE_FAILURES)


@asynccontextmanager
async def _call_slots(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int | None,
    settings: AppSettings,
    sem: asyncio.Semaphore,
    timeout_seconds: int,
    needed: bool,
) -> AsyncGenerator[None, None]:
    if not needed:
        yield
        return
    t_wait_0 = time.time_ns()
    async with sem:
        if (r_owner := owner_id) is None:
            async with sessions() as db:
                if (run := await db.get(AgentRun, run_id)) is None:
                    raise PermissionError("运行不存在")
                r_owner = run.owner_id
        try:
            async with _td.tool_execution_slot(r_owner, run_id, _td.ToolLeaseKind.CALL, timeout_seconds, settings=settings.run):
                record_span("yp.tool.slot_wait", t_wait_0, time.time_ns(), attributes={"yp.run_id": run_id})
                yield
        except _td.ToolCapacityError as exc:
            record_span("yp.tool.slot_wait", t_wait_0, time.time_ns(), attributes={"yp.run_id": run_id, "yp.outcome": "capacity_error"})
            msg = "工具并发资源繁忙（排队等待超时），本次调用未发送；请减少单轮并行工具调用数量改为串行执行，或稍后重试。"
            raise ModelRetry(_jerr(_F.RATE_LIMITED.value, msg, retryable=True)) from exc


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
    approved_evidence: Mapping[str, _ap.ApprovedActionEvidence] | None = None,
    action_id: str | None = None,
    task_id: str | None = None,
    step_index: int | None = None,
) -> Any:
    del task_id, step_index
    need_slot = not control_plane and (spec is None or spec.definition.uses_execution_slot)
    async with _call_slots(sessions, run_id, owner_id, settings, tool_call_semaphore, tool_timeout_seconds, need_slot):
        tool_name, call_id = call.tool_name, call.tool_call_id
        args_dict, args_digest = canonicalize_tool_arguments(args if isinstance(args, Mapping) else {})[:2]
        args_error = (
            None
            if isinstance(args, Mapping)
            else _td.ToolArgumentsError(
                _jerr(
                    _et.ToolFeedbackFailure.INVALID_ARGUMENTS,
                    "工具参数不是合法的 JSON 对象，工具未执行。请检查参数格式并使用新的调用 ID 重试。",
                    retryable=True,
                    issues=[{"path": "/", "rule": "type"}],
                    truncated=False,
                )
            )
        )

        async def _settle_pre(out: _er.ToolActionState, *, aref: str | None = None, rref: Mapping[str, Any] | None = None) -> None:
            if action_id and lease_token:
                with suppress(Exception):
                    async with sessions.begin() as pre_db:
                        if (pr := await pre_db.get(AgentRun, run_id)) is not None:
                            disp = _D.NOT_SENT if out == _S.FAILED else None
                            await settle_unstarted_action(
                                pre_db,
                                action_id,
                                tenant_id=int(pr.tenant_id),
                                attempt=_att(pr, lease_token),
                                outcome=out,
                                failure_disposition=disp,
                                auth_ref=aref,
                                result_ref=rref,
                            )

        if active_skill_allowed is not None and tool_name in managed_tool_names and tool_name not in active_skill_allowed:
            msg = f"当前激活 Skill 的 allowed-tools 未授权调用工具 {tool_name}，本次未执行。"
            await _settle_pre(_S.REJECTED, aref="policy:skill_allowed_tools", rref={"content": msg})
            return ToolDenied(msg)
        excl = spec.definition.exclusive_scope if spec is not None else None
        if (excl == "turn" and batch_size > 1) or (excl == "action" and action_batch_size > 1):
            msg = f"{tool_name} 禁止在同一轮与其他工具或重复调用并行执行。请单独调用 {tool_name}。"
            await _settle_pre(_S.FAILED, rref={"error": "exclusive_scope_violation", "content": msg})
            raise ToolFailed(msg)
        tool_call_id, exec_started = str(uuid5(NAMESPACE_URL, f"{run_id}:{call_id}")), time.perf_counter()
        auth_effect, call_kind = (spec.effect, spec.call_kind) if spec is not None else (_et.ToolEffect.READ, _er.RunCallKind.TOOL)
        display_name = (spec.display_name or tool_name) if spec is not None else tool_name
        call_timeout = _td.effective_tool_timeout(
            tool_timeout_seconds, kind=spec.definition.tool_kind if spec else None, timeout_cap=spec.definition.timeout_cap if spec else None, settings=settings
        )
        verified_snapshot, active_run_verified, resolved_owner_id, fail_msg = None, False, 0, None
        eff_dec = v_bind = auth_cap = principal = dispatched_att = budget_key = None

        def _metric(ok: bool) -> None:
            if spec is not None:
                with suppress(Exception):
                    logger.info(
                        "tool_execution_metric tool_name={} tool_kind={} call_kind={} effect={} succeeded={} duration_ms={:.3f} owner_id={}",
                        tool_name,
                        spec.definition.tool_kind.value if spec.definition.tool_kind else "builtin",
                        call_kind.value,
                        spec.effect.value,
                        ok,
                        round((time.perf_counter() - exec_started) * 1000),
                        resolved_owner_id,
                    )

        async with sessions.begin() as db:
            if (run := await db.get(AgentRun, run_id)) is None:
                raise PermissionError("运行授权已失效")
            if not (facts := await _az.resolve_run_policy_facts(db, run, settings=settings)).principal_active:
                raise PermissionError(facts.principal_denial_message or "运行授权已失效")
            principal, resolved_owner_id = facts.principal, run.owner_id
            cand_att = _att(run, lease_token) if (action_id and lease_token) else None
            ex = await db.get(_A, action_id) if action_id else None
            existing = ex if (ex is not None and ex.run_id == run_id and int(ex.tenant_id) == int(run.tenant_id)) else None
            if existing is not None:
                st, ref = existing.state, existing.result_ref or {}
                if st == _S.SUCCEEDED.value:
                    if ref.get("metadata") is not None:
                        return ToolReturn(return_value=ref.get("content", ""), metadata=ref["metadata"])
                    return ref.get("content", "")
                if st == _S.REJECTED.value:
                    return ToolDenied(str(ref.get("content") or "该操作已被拒绝，未执行。"))
                if st in (_S.UNKNOWN.value, _S.DISPATCHING.value):
                    fail_msg = _blocked_unknown_json(display_name, existing.id)
                elif st == _S.FAILED.value and existing.failure_disposition == _D.REMOTE_PERSISTENT_FAILURE.value:
                    fail_msg = str(ref.get("content") or _jerr(_F.REMOTE_ERROR.value, "远端已确认该操作失败，未重复派发。"))
                elif st == _S.FAILED.value and existing.failure_disposition == _D.NOT_SENT.value and cand_att and _run_matches_attempt(run, cand_att):
                    await _cas(
                        db,
                        (
                            _A.id == existing.id,
                            _A.tenant_id == cand_att.tenant_id,
                            _A.run_id == run_id,
                            _A.state == _S.FAILED.value,
                            _A.failure_disposition == _D.NOT_SENT.value,
                        ),
                        state=_S.PREPARED.value,
                        failure_disposition=None,
                        finished_at=None,
                        version=_A.version + 1,
                    )
            rf: _az.ResourceAuthorizationFact | None = None
            if fail_msg is None and spec is not None and spec.binding.resource_type and (res_fn := _az.get_resource_fact_resolver(spec.binding.resource_type)):
                rf_kw: dict[str, Any] = dict(
                    facts=facts,
                    settings=settings,
                    tool_call_id=tool_call_id,
                    request_call_id=call_id,
                    lease_token=lease_token,
                    session_allowed_names=session_allowed_names,
                    approved_call_ids=approved_call_ids,
                )
                rf = await res_fn(db, run, spec, **rf_kw)
                call_kind, auth_effect, display_name = rf.call_kind or call_kind, rf.effective_effect or auth_effect, rf.display_name or display_name
                call_timeout, verified_snapshot = rf.call_timeout or call_timeout, rf.verified_snapshot
            if fail_msg is None and (auth_effect == _et.ToolEffect.WRITE or (existing is not None and existing.effect == _et.ToolEffect.WRITE.value)):
                p = await _find_blocking_unknown(
                    db, tenant_id=int(run.tenant_id), run_id=run.id, thread_id=run.thread_id, tool_name=tool_name, args_digest=args_digest, exclude_id=action_id
                )
                if p is not None:
                    fail_msg = _blocked_unknown_json(display_name, p.id)
                    if existing is not None and existing.id != p.id:
                        await apply_action_approval_decision(
                            db,
                            existing.id,
                            tenant_id=int(run.tenant_id),
                            approved=False,
                            auth_ref=f"policy:blocked_by_unknown:{p.id}",
                            result_ref={"content": fail_msg},
                        )
            if fail_msg is None:
                grant_ok: bool | None = None

                async def _check_grant() -> bool:
                    nonlocal grant_ok
                    if grant_ok is None:
                        tok = dict(rf.session_grant_token) if (rf is not None and rf.session_grant_token is not None) else None
                        grant_ok = (
                            bool(tok is not None and await _ap.is_session_tool_allowed(db, run, tool_name, token=tok, run_settings=settings.run))
                            if rf is not None
                            else await _ap.is_session_tool_allowed(db, run, tool_name, run_settings=settings.run)
                        )
                    return grant_ok

                denied_dec: _az.ToolAuthorizationDecision | None = None
                if spec is not None:
                    eff_dec, v_bind, auth_cap = evaluate_live_tool_authorization(spec, principal=facts.principal, facts=facts, resource_fact=rf)
                    if eff_dec.is_denied:
                        denied_dec = eff_dec
                    elif (
                        spec.decision.is_allowed
                        and eff_dec.requires_approval
                        and not ((approved_evidence and call_id in approved_evidence) or call_id in approved_call_ids)
                        and not (tool_name in session_allowed_names and await _check_grant())
                    ):
                        denied_dec = replace(
                            eff_dec,
                            outcome=_et.ToolAuthOutcome.DENY,
                            reason=_et.ToolAuthReason.APPROVAL_REQUIRED,
                            message="工具审批策略已在运行期间收紧，需人工确认后方可执行",
                        )
                if denied_dec is not None:
                    denial = _az.build_auth_denial_json(denied_dec, display_name)
                    if existing is not None and cand_att is not None:
                        await settle_unstarted_action(
                            db,
                            existing.id,
                            tenant_id=int(run.tenant_id),
                            attempt=cand_att,
                            outcome=_S.REJECTED,
                            auth_ref=f"policy:{denied_dec.reason.value}",
                            result_ref={"content": denial},
                        )
                    _metric(False)
                    return denial
                if approved_evidence and call_id in approved_evidence:
                    vspec = replace(spec, binding=v_bind) if (spec is not None and v_bind is not None) else spec
                    if not _ap.verify_action_approval_evidence(approved_evidence[call_id], spec=vspec, principal=facts.principal, args_digest=args_digest):
                        raise PermissionError("审批绑定校验失败：工具版本、凭据、主体、有效期或规范化参数已变化，请重新确认")
                if rf is not None and tool_name in session_allowed_names and call_id not in approved_call_ids:
                    if not await _check_grant():
                        raise PermissionError("会话放行已撤销或策略已变化，请重新确认工具调用")
                    if not lease_token or run.lease_token != lease_token:
                        raise RunConflictError("执行器租约已失效")
                    if rf.on_session_grant_allowed is not None:
                        await rf.on_session_grant_allowed(db, run, tool_call_id)
                chk = ToolContext(sessions, run.id, run.owner_id, lease_token, settings=settings, principal=principal)
                active_run_verified = await chk.check_active(db, enabled=lambda _c: True, run=run, skip_agent_access=True) is not None
                if existing is not None and cand_att is not None:
                    settle_kw: dict[str, Any] = dict(tenant_id=int(run.tenant_id), attempt=cand_att, outcome=_S.FAILED, failure_disposition=_D.NOT_SENT)
                    if args_error is not None:
                        rref = _err_res(_et.ToolFeedbackFailure.INVALID_ARGUMENTS, args_error.message)
                        await settle_unstarted_action(db, existing.id, **settle_kw, result_ref=rref)
                    else:
                        dref = _dref_for(approved_evidence, call_id, eff_dec or (spec.decision if spec is not None else None))
                        try:
                            with harness_span(
                                "yp.tool.dispatch",
                                attributes={"yp.tool.name": tool_name, "yp.tool.call_id": call_id, "yp.tool.action_id": existing.id},
                            ):
                                await acquire_action_dispatch(db, existing.id, attempt=cand_att, auth_ref=dref)
                            dispatched_att = cand_att
                        except RootBudgetExceededError as exc:
                            fail_msg = _budget_err_json(exc, exc.budget_status)
                            rref = _err_res("root_budget_exceeded", fail_msg, budget_status=exc.budget_status)
                            await settle_unstarted_action(db, existing.id, **settle_kw, result_ref=rref)
                elif action_id is None and args_error is None and not control_plane and (spec is None or spec.definition.consumes_tool_budget):
                    bkey = f"tool_call:{tool_call_id}"
                    ok, tracker = await get_action_budget_authority().reserve_root_budget_action(db, run_id=run_id, action_id=bkey, units=1)
                    if ok:
                        budget_key = bkey
                    else:
                        rej = tracker.format_action_budget_rejection("工具操作")
                        fail_msg = _budget_err_json(rej["message"], rej["budget_status"])
        if fail_msg is not None:
            raise ToolFailed(fail_msg)

        async def _finish(
            out: _er.ToolActionState,
            *,
            disp: _er.ToolFailureDisposition | None = None,
            receipt: Mapping[str, Any] | None = None,
            ref: Mapping[str, Any] | None = None,
            ignore_conflict: bool = False,
        ) -> bool:
            nonlocal budget_key
            if action_id is None or dispatched_att is None:
                if budget_key is not None:
                    bkey, budget_key = budget_key, None
                    with suppress(RunConflictError) if ignore_conflict else nullcontext():
                        async with sessions.begin() as db:
                            auth = get_action_budget_authority()
                            if out == _S.FAILED and disp == _D.NOT_SENT:
                                await auth.release_root_budget_action(db, run_id=run_id, action_id=bkey)
                            else:
                                await auth.settle_root_budget_action(db, run_id=run_id, action_id=bkey, actual_units=1, unknown=(out == _S.UNKNOWN))
                return True
            try:
                async with sessions.begin() as db:
                    with harness_span(
                        "yp.tool.settle",
                        attributes={
                            "yp.tool.name": call.tool_name,
                            "yp.tool.call_id": call.tool_call_id,
                            "yp.tool.action_id": action_id,
                            "yp.tool.outcome": str(out),
                        },
                    ):
                        return (
                            await complete_action_dispatch(
                                db, action_id, attempt=dispatched_att, outcome=out, failure_disposition=disp, external_receipt=receipt, result_ref=ref
                            )
                        )[1]
            except RunConflictError:
                if not ignore_conflict:
                    raise
                return False

        tool_runtime: _td.ToolExecutionRuntime | None = None
        try:
            if args_error is not None:
                raise args_error
            auth_inv: AuthorizedInvocation | None = None
            if principal is not None:
                fdec = eff_dec or (spec.decision if spec else _az.ToolAuthorizationDecision(_et.ToolAuthOutcome.ALLOW, _et.ToolAuthReason.ALLOWED))
                fbind = v_bind or (
                    spec.binding
                    if spec
                    else _az.ToolBinding(tool_name=tool_name, decision=fdec, credential_ref=f"principal:{principal.effective_principal_id}")
                )
                op = _et.CapabilityOperation.WRITE if auth_effect == _et.ToolEffect.WRITE else _et.CapabilityOperation.READ
                budget = ExecutionBudget(
                    timeout_seconds=call_timeout,
                    consumes_tool_budget=spec.definition.consumes_tool_budget if spec else True,
                    uses_execution_slot=spec.definition.uses_execution_slot if spec else True,
                    max_output_bytes=settings.mcp.result_max_bytes if (spec and spec.call_kind == _er.RunCallKind.MCP) else None,
                )
                auth_inv = AuthorizedInvocation(
                    action_id or tool_call_id,
                    principal,
                    auth_cap or _az.Capability.of(_et.CapabilityResource.WORKSPACE, op),
                    fbind,
                    budget,
                    fdec,
                    action_id,
                    tool_call_id,
                    args_digest,
                )
            tool_runtime = _td.ToolExecutionRuntime(tool_call_id, verified_snapshot, active_run_verified, action_id, auth_inv)
            ctx = ToolContext(
                sessions, run_id, resolved_owner_id, lease_token, settings, active_call_id=tool_call_id, runtime=tool_runtime, principal=principal
            )
            with bind_tool_context(ctx):
                outer_to = call_timeout + 10 if (spec is not None and spec.definition.timeout_cap is not None) else call_timeout
                with harness_span(
                    "yp.tool.run",
                    attributes={"yp.tool.name": tool_name, "yp.tool.call_id": call_id, "yp.tool.action_id": action_id},
                ):
                    raw_output = await asyncio.wait_for(handler(args_dict), timeout=outer_to)
        except (CallDeferred, ApprovalRequired) as deferred_exc:
            if budget_key is not None or (action_id is not None and dispatched_att is not None):
                receipt, kind, payload = extract_deferred_call_metadata(deferred_exc, runtime=tool_runtime)
                with suppress(Exception):
                    base_d = {"deferred": type(deferred_exc).__name__}
                    if receipt is not None:
                        dref = {
                            **base_d,
                            "requires_wait_interrupt": True,
                            "receipt": receipt,
                            **({"interrupt_kind": kind} if kind else {}),
                            **({"wait_payload": payload} if payload is not None else {}),
                        }
                        await _finish(_S.SUCCEEDED, receipt=receipt, ref=dref)
                    else:
                        await _finish(_S.FAILED, disp=_D.NOT_SENT, ref=base_d)
            raise
        except BaseException as exc:
            u = exc.__cause__ if isinstance(exc, ToolRetryError) and isinstance(exc.__cause__, BaseException) else exc
            fcode, not_sent = _td.tool_exception_failure(u), _td.request_not_sent(u) or isinstance(u, _td.ToolArgumentsError)
            conf_rem = (isinstance(u, _td.RemoteToolError) and (_td.is_confirmed_tool_error(u.message) or u.failure_code == _F.INVALID_OUTPUT)) or (
                isinstance(u, ModelRetry) and not isinstance(u, _td.RemoteCallTimeoutError)
            )
            unc_write = (auth_effect == _et.ToolEffect.WRITE or (spec is not None and spec.effect == _et.ToolEffect.WRITE)) and not (not_sent or conf_rem)
            logger.warning("工具执行失败 run_id={} tool={} call={} code={} unc={} exc={}", run_id, tool_name, tool_call_id, fcode, unc_write, type(u).__name__)
            has_bg = "start_command" in managed_tool_names
            if budget_key is not None or (action_id is not None and dispatched_att is not None):
                out_st, disp = (_S.FAILED, _D.NOT_SENT) if not_sent else ((_S.FAILED, _D.REMOTE_PERSISTENT_FAILURE) if conf_rem else (_S.UNKNOWN, _D.UNCERTAIN))
                err_prev = (
                    tool_error_content(u, fcode, timeout_seconds=call_timeout, has_background_commands=has_bg)
                    if isinstance(u, Exception)
                    else _er.call_failure_message(fcode)
                )
                coro = _finish(out_st, disp=disp, ref={"error": fcode.value, "content": err_prev}, ignore_conflict=True)
                with suppress(Exception) if isinstance(u, asyncio.CancelledError) else nullcontext():
                    await (asyncio.shield(coro) if isinstance(u, asyncio.CancelledError) else coro)
            revoked = False
            if unc_write:
                with suppress(RunConflictError):
                    async with sessions.begin() as db:
                        if (cur_run := await db.get(AgentRun, run_id)) is not None:
                            revoked = await _ap.revoke_session_tool_grant(db, cur_run, tool_name, run_settings=settings.run)
            _metric(False)
            if not isinstance(u, Exception):
                raise exc
            if isinstance(rc := (u if isinstance(u, RunConflictError) else u.__cause__), RunConflictError):
                raise rc
            if unc_write:
                tail = (
                    "后续如重试须经人工重新审批；请先核实业务状态，切勿盲目重复写入。"
                    if (revoked or (spec and spec.decision.requires_approval))
                    else "请先核查工作区或外部状态，确认是否已产生部分副作用后再决定是否重试。"
                )
                raise ToolFailed(
                    _jerr(
                        fcode.value,
                        f"写操作 {display_name} 在执行期间发生超时或连接异常，结果不确定。{tail}",
                        delivery_uncertain=True,
                        approval_revoked=revoked,
                    )
                ) from None
            raise ToolFailed(tool_error_content(u, fcode, timeout_seconds=call_timeout, has_background_commands=has_bg)) from None
        res_c, res_art, res_out, is_err = normalize_tool_output(raw_output)
        safe_c = res_c if isinstance(res_c, (str, int, float, bool, list, dict)) or res_c is None else str(res_c)
        if not await _finish(
            _S.FAILED if isinstance(raw_output, ToolDenied) else _S.SUCCEEDED,
            disp=_D.NOT_SENT if isinstance(raw_output, ToolDenied) else None,
            ref={"content": safe_c, "outcome": res_out, "metadata": res_art},
        ):
            raise RunConflictError("工具操作结果提交时执行租约已失效")
        _metric(not is_err)
        return raw_output
