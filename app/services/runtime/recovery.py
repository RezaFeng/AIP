# -*- coding: utf-8 -*-
"""统一故障恢复与检查点对账。"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from dataclasses import replace
from typing import Any

from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart, UserPromptPart
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import InterruptKind, InterruptState, RunState, ToolActionState, ToolFailureDisposition
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import WorkerSettings
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot, RunToolAction
from app.services.auth.approvals import canonicalize_tool_arguments
from app.services.harness.context import sanitize_messages_for_model
from app.services.harness.state import HarnessState, strip_unclosed_trailing_tool_calls
from app.services.runtime.attempts import (
    FAILOVER_REQUEUE_REASON,
    TERMINAL_STATES,
    attempt_where_clauses,
    build_orphaned_run_candidates_query,
    db_shanghai_now,
    decode_step_cursor,
    queue_run_notification,
    queue_worker_wakeup,
    requeue_orphaned_run_for_failover,
    transition_run_state,
    verify_orphan_takeover_authority,
)
from app.services.runtime.contracts import (
    CursorPhase,
    RunConflictError,
    RunSourceRecord,
    StepCursor,
    UnsupportedCursorVersionError,
    iter_run_source_extraction_listeners,
    get_delegation_deliveries_builder,
)
from app.services.runtime.finalization import finish_interrupted
from app.services.runtime.interrupts import format_ask_user_resolution_text, get_interrupt_handler
from app.services.runtime.steps import (
    PreparedExecution,
    RunExecutionContext,
    commit_run_step,
    delegation_wait,
    load_harness_state,
    load_latest_thread_snapshot,
    load_snapshot_messages,
    load_step_snapshot,
    save_step_snapshot,
)
from app.services.tools.bindings import format_deferred_resume_result
from app.services.tools.invocation import list_step_tool_actions, mark_dispatching_action_unknown, settle_unstarted_action

_DISCONNECTED_WRITE_NOTE = (
    "[工具执行中断] 前一执行节点在调用该非幂等写操作时断开连接，系统无法确认该操作是否已在外部生效。"
    "为防止重复副作用，系统未自动重试。请先核实当前状态，或向用户确认后再决定是否重新调用。"
)


def _recovery_cursor(run: AgentRun, snap: RunStepSnapshot, interrupt: RunInterrupt | None) -> StepCursor | None:
    """只允许从本轮已提交的活动检查点推进。等待载荷与中断记录仅用于校验。"""
    if snap.id != run.checkpoint_id or snap.run_id != run.id or snap.thread_id != run.thread_id or snap.tenant_id != run.tenant_id:
        return None
    cursor = decode_step_cursor(snap)
    pending = snap.pending_interrupt_json
    if cursor.phase in (CursorPhase.COMPLETED, CursorPhase.TERMINAL):
        return None
    if cursor.phase == CursorPhase.WAITING:
        if (
            interrupt is None
            or interrupt.run_id != run.id
            or interrupt.checkpoint_id != snap.id
            or interrupt.state not in (InterruptState.PENDING, InterruptState.RESOLVED)
            or not isinstance(pending, Mapping)
            or pending.get("kind") != interrupt.kind
            or cursor.wait_interrupt_kind != interrupt.kind
        ):
            return None
    elif pending is not None or interrupt is not None or cursor.wait_interrupt_kind is not None:
        return None
    return cursor


def decide_orphan_recovery(
    run: AgentRun, snapshot: RunStepSnapshot | None, *, max_recovery_attempts: int, interrupt: RunInterrupt | None = None
) -> tuple[str, str | None]:
    if run.state == RunState.CANCEL_REQUESTED:
        return "cancel", "cancel_timeout"
    if run.checkpoint_id and snapshot is None:
        return "fail", "checkpoint_mismatch"
    if snapshot is not None:
        try:
            cursor = _recovery_cursor(run, snapshot, interrupt)
        except UnsupportedCursorVersionError:
            return "fail", "checkpoint_error"
        if cursor is None:
            return "fail", "checkpoint_mismatch"
        if cursor.phase == CursorPhase.WAITING:
            return "restore_interrupt", snapshot.id
    if int(run.recovery_attempt or 0) >= max(0, int(max_recovery_attempts)):
        return "fail", "lease_expired"
    return "requeue", snapshot.id if snapshot is not None else run.checkpoint_id


async def recover_orphaned_run(db: AsyncSession, run_id: str, *, stale_seconds: int | None = None, max_recovery_attempts: int | None = None) -> bool:
    eff_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    eff_max = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    initial = await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.is_deleted == 0).execution_options(populate_existing=True))
    if initial is None or initial.state not in (RunState.RUNNING, RunState.CANCEL_REQUESTED):
        return False
    now = await db_shanghai_now(db)
    try:
        run, req_exp, req_cancel_dl = await verify_orphan_takeover_authority(db, initial, now=now, stale_seconds=eff_stale, allow_cancel_deadline_override=True)
        exp_w, exp_ep = run.worker_id, int(run.lease_epoch or 0)
        if run.state == RunState.CANCEL_REQUESTED:
            await transition_run_state(
                db,
                run,
                RunState.CANCELLED,
                now=now,
                failure_code="cancel_timeout",
                require_cancel_deadline_expired=req_cancel_dl,
                expected_worker_id=exp_w,
                expected_lease_epoch=exp_ep,
                bump_lease_epoch=True,
            )
            queue_run_notification(db, run.id, terminal=True)
            return True
        snap = (
            await db.scalar(
                select(RunStepSnapshot)
                .where(RunStepSnapshot.id == run.checkpoint_id, RunStepSnapshot.run_id == run.id, RunStepSnapshot.is_deleted == 0)
                .limit(1)
            )
            if run.checkpoint_id
            else None
        )
        intr = (
            await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id, RunInterrupt.checkpoint_id == snap.id).limit(1))
            if snap is not None
            else None
        )
        action, detail = decide_orphan_recovery(run, snap, max_recovery_attempts=eff_max, interrupt=intr)
        if action == "restore_interrupt" and intr is not None and detail is not None:
            await transition_run_state(
                db,
                run,
                RunState.INTERRUPTED,
                now=now,
                checkpoint_id=detail,
                expected_checkpoint_id=run.checkpoint_id,
                failure_code=None,
                require_expired_lease=req_exp,
                expected_worker_id=exp_w,
                expected_lease_epoch=exp_ep,
                bump_lease_epoch=True,
                increment_recovery_attempt=True,
                active_interrupt_kind=intr.kind,
                event_details={
                    "requeue_reason": FAILOVER_REQUEUE_REASON,
                    "recovery_attempt": int(run.recovery_attempt or 0) + 1,
                    "lease_epoch": exp_ep + 1,
                    "restored_interrupt_id": intr.id,
                },
            )
            queue_worker_wakeup(db, "worker_failover_restore_interrupt")
            queue_run_notification(db, run.id)
            return True
        if (
            action == "requeue"
            and await requeue_orphaned_run_for_failover(db, run, checkpoint_id=detail, max_recovery_attempts=eff_max, stale_seconds=eff_stale, now=now)
            is not None
        ):
            return True
        await transition_run_state(
            db,
            run,
            RunState.FAILED,
            now=now,
            failure_code=detail or "lease_expired",
            require_expired_lease=req_exp,
            expected_worker_id=exp_w,
            expected_lease_epoch=exp_ep,
            bump_lease_epoch=True,
        )
        queue_run_notification(db, run.id, terminal=True)
        return True
    except RunConflictError:
        return False


async def recover_expired_runs(db: AsyncSession, *, limit: int = 100, stale_seconds: int | None = None, max_recovery_attempts: int | None = None) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的回收数量")
    eff_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    eff_max = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    cands = [r.id for r in (await db.scalars(build_orphaned_run_candidates_query(now=await db_shanghai_now(db), stale_seconds=eff_stale, limit=limit))).all()]
    count = 0
    for cid in cands:
        async with db.begin_nested():
            count += int(await recover_orphaned_run(db, cid, stale_seconds=eff_stale, max_recovery_attempts=eff_max))
    return count


async def _recover_delegation(ctx: RunExecutionContext, action: RunToolAction, call: ToolCallPart) -> str | dict[str, Any]:
    ref = action.result_ref or {}
    receipt = action.external_receipt or ref.get("receipt") or {}
    payload = dict(ref.get("wait_payload") or receipt)
    kind = InterruptKind.DELEGATION
    if (ref.get("interrupt_kind") or receipt.get("kind")) != kind:
        raise ValueError("未知的延迟调用回执")
    async with ctx.sessions.begin() as db:
        payload = await get_interrupt_handler(kind).prepare_payload(db, ctx.run_id, action.committed_step_id, payload)
        ids = payload["child_run_ids"]
        rows = await db.scalars(
            select(AgentRun).where(
                AgentRun.id.in_(ids), AgentRun.tenant_id == ctx.attempt.tenant_id, AgentRun.parent_run_id == ctx.run_id, AgentRun.is_deleted == 0
            )
        )
        children = {child.id: child for child in rows}
        if len(children) != len(ids):
            raise ValueError("委派回执中的子任务不存在或归属不匹配")
        done = [children[cid] for cid in ids if children[cid].state in TERMINAL_STATES]
        pending = [cid for cid in ids if children[cid].state not in TERMINAL_STATES]
        if not done or (pending and payload["wait_mode"] == "all"):
            return {"kind": kind.value, "raw_payload": payload, "deferred_call": {"tool_call_id": call.tool_call_id, "tool_name": call.tool_name}}
        builder = get_delegation_deliveries_builder()
        if builder is None:
            raise ValueError("缺少委派交付构造器")
        results = await builder(db, done, artifact_settings=ctx.settings.artifact)
        return format_deferred_resume_result(kind, payload, {"results": results, "pending_run_ids": pending})


async def _recover_planned_tool_step(ctx: RunExecutionContext, prepared: PreparedExecution, snap: RunStepSnapshot, cursor: StepCursor) -> None:
    state = prepared.state
    last_resp = state.messages[-1]
    assert isinstance(last_resp, ModelResponse)
    async with ctx.sessions() as db:
        actions = await list_step_tool_actions(db, tenant_id=ctx.attempt.tenant_id, run_id=ctx.run_id, committed_step_id=snap.id)
    by_call_id = {a.tool_call_id: a for a in actions}
    planned_by_id = {str(c["call_id"]): c for c in cursor.pending_tool_calls if isinstance(c, Mapping) and c.get("call_id")}
    return_parts: list[ToolReturnPart] = []
    pending: list[ToolCallPart] = []
    waits = {}
    uncertain_writes = []
    tools = ctx.resolved_toolset
    known_unconfirmed = {str(e.get("call_id") or "") for e in state.unconfirmed_writes if isinstance(e, Mapping) and e.get("call_id")}
    for tc in last_resp.tool_calls:
        act, planned = by_call_id.get(tc.tool_call_id), planned_by_id.get(tc.tool_call_id) or {}
        name = tools.aliases.get(tc.tool_name, tc.tool_name)
        spec = tools.tool_specs.get(name)
        if act and act.state == ToolActionState.SUCCEEDED and (act.result_ref or {}).get("requires_wait_interrupt"):
            delivery = await _recover_delegation(ctx, act, tc)
            if isinstance(delivery, dict):
                waits[tc.tool_call_id] = delivery
                continue
            return_parts.append(ToolReturnPart(tool_name=tc.tool_name, tool_call_id=tc.tool_call_id, content=delivery))
            continue
        if act is not None and act.state in (ToolActionState.SUCCEEDED.value, ToolActionState.FAILED.value, ToolActionState.REJECTED.value):
            ref = act.result_ref or {}
            content = ref.get("content", ref.get("error") or "该调用缺少可恢复的结果，请核对执行记录。")
            return_parts.append(
                ToolReturnPart(
                    tool_name=tc.tool_name,
                    content=content,
                    metadata=act.result_ref.get("metadata") if isinstance(act.result_ref, Mapping) else None,
                    tool_call_id=tc.tool_call_id,
                    outcome="failed" if act.state != ToolActionState.SUCCEEDED.value else "success",
                )
            )
        elif (act is not None and act.state in (ToolActionState.DISPATCHING.value, ToolActionState.UNKNOWN.value) and act.effect == ToolEffect.WRITE.value) or (
            act is None and bool(planned.get("unsafe_write"))
        ):
            if act is not None:
                uncertain_writes.append(act.id)
            raw_digest = planned.get("args_digest")
            if isinstance(raw_digest, str) and raw_digest:
                args_digest = raw_digest
            else:
                raw_args = planned.get("args") if isinstance(planned.get("args"), Mapping) else tc.args_as_dict()
                _, args_digest, _ = canonicalize_tool_arguments(raw_args)
            if tc.tool_call_id not in known_unconfirmed:
                state.unconfirmed_writes.append(
                    {
                        "call_id": tc.tool_call_id,
                        "tool_name": str(planned.get("name") or tc.tool_name),
                        "args_digest": args_digest,
                        **({"action_id": act.id} if act is not None else {}),
                    }
                )
                known_unconfirmed.add(tc.tool_call_id)
            return_parts.append(
                ToolReturnPart(
                    tool_name=tc.tool_name,
                    content=_DISCONNECTED_WRITE_NOTE,
                    tool_call_id=tc.tool_call_id,
                    outcome="failed",
                    metadata={"is_error": True, "disconnected_mid_write": True, "failover_recovery": True},
                )
            )
        else:
            safe_read = spec is not None and spec.effect == ToolEffect.READ and spec.recovery == RecoveryPolicy.SAFE
            if act is None and safe_read:
                pending.append(tc)
                continue
            if act is not None and act.state in (ToolActionState.PREPARED, ToolActionState.AUTHORIZED):
                digest = planned.get("args_digest")
                if digest and (digest != act.args_digest or digest != canonicalize_tool_arguments(tc.args_as_dict())[1]):
                    raise RunConflictError("工具参数与原调用账本不一致")
                if spec is not None and not spec.decision.is_denied and act.tool_name == name:
                    prepared.pending_action_ids[tc.tool_call_id] = act.id
                    pending.append(tc)
                    continue
                denied = spec is not None and spec.decision.is_denied
                message = "工具已被拒绝" if denied else "工具不可用，调用未发送"
                async with ctx.sessions.begin() as db:
                    await settle_unstarted_action(
                        db,
                        act.id,
                        tenant_id=ctx.attempt.tenant_id,
                        attempt=ctx.attempt,
                        outcome=ToolActionState.REJECTED if denied else ToolActionState.FAILED,
                        failure_disposition=None if denied else ToolFailureDisposition.NOT_SENT,
                        result_ref={"content": message, "error": "denied" if denied else "tool_unavailable"},
                    )
            else:
                message = "无法确认工具执行资格，未重新派发"
            return_parts.append(ToolReturnPart(tool_name=tc.tool_name, tool_call_id=tc.tool_call_id, content=message, outcome="failed"))
    if uncertain_writes:
        async with ctx.sessions.begin() as db:
            if (
                await db.scalar(
                    select(AgentRun.id)
                    .where(*attempt_where_clauses(ctx.attempt), AgentRun.state == RunState.RUNNING, AgentRun.checkpoint_id == snap.id)
                    .with_for_update()
                )
                is None
            ):
                raise RunConflictError("恢复工具步骤时执行权已失效")
            for aid in uncertain_writes:
                await mark_dispatching_action_unknown(db, aid, tenant_id=ctx.attempt.tenant_id)
    if waits:
        # 只恢复已经派发的调用；未发送的动作显式结算，避免重放已经落地的写入。
        for tc in pending:
            message = "Worker 交接时此调用尚未发送，请核对后重新调用。"
            if aid := prepared.pending_action_ids.pop(tc.tool_call_id, None):
                async with ctx.sessions.begin() as db:
                    await settle_unstarted_action(
                        db,
                        aid,
                        tenant_id=ctx.attempt.tenant_id,
                        attempt=ctx.attempt,
                        outcome=ToolActionState.FAILED,
                        failure_disposition=ToolFailureDisposition.NOT_SENT,
                        result_ref={"content": message},
                    )
            return_parts.append(ToolReturnPart(tool_name=tc.tool_name, tool_call_id=tc.tool_call_id, content=message, outcome="failed"))
        if return_parts:
            state.messages.append(ModelRequest(parts=return_parts))
        prepared.recovered_wait = next(iter(waits.values())) if len(waits) == 1 else delegation_wait({k: v["raw_payload"] for k, v in waits.items()})
        state.cursor = cursor.advance(
            CursorPhase.WAITING, wait_interrupt_kind=InterruptKind.DELEGATION.value, completion_guard_retries=state.completion_guard_retries
        ).to_dict()
        return
    if pending:
        # PydanticAI 原生续跑末尾的 ModelResponse。已结算调用只写入历史，不再次进入派发。
        if return_parts:
            state.messages[-1] = replace(last_resp, parts=[p for p in last_resp.parts if p not in pending])
            state.messages.extend([ModelRequest(parts=return_parts), ModelResponse(parts=pending)])
        return
    state.messages.append(ModelRequest(parts=return_parts))
    state.cursor = cursor.advance(CursorPhase.BEFORE_MODEL, completion_guard_retries=state.completion_guard_retries).to_dict()
    async with ctx.sessions.begin() as db:
        new_snap = await save_step_snapshot(
            db,
            thread_id=ctx.thread_id,
            run_id=ctx.run_id,
            owner_id=ctx.run.owner_id,
            node_name="action",
            step_index=snap.step_index + 1,
            state=state,
            lease_token=ctx.lease_token,
            parent_checkpoint_id=snap.id,
            metadata=ctx.runtime_config.snapshot_metadata(),
            tenant_id=ctx.attempt.tenant_id,
        )
        await commit_run_step(db, ctx.attempt, snapshot_id=new_snap.id, expected_prev_checkpoint_id=ctx.run.checkpoint_id)
    ctx.run.checkpoint_id = new_snap.id
    ctx.drain_snapshot = new_snap
    prepared.parent_checkpoint_id, prepared.step_index = new_snap.id, new_snap.step_index
    prepared.resumed_cursor = decode_step_cursor(new_snap)


async def _emit_source_records(db: AsyncSession, run: AgentRun, records: list[RunSourceRecord]) -> None:
    if not records:
        return
    for listener in iter_run_source_extraction_listeners():
        with suppress(Exception):
            await listener(db, run, records)


def _extract_plain_input(input_content: str | list[Any]) -> str:
    if isinstance(input_content, str):
        return input_content
    return "\n".join(part for part in input_content if isinstance(part, str) and part.strip())


async def reconcile_checkpoint(ctx: RunExecutionContext) -> PreparedExecution | AgentRun:
    state, parent_cp_id, step_index = HarnessState(), None, 0
    resume_intr, resumed_from_drain, resumed_cursor = None, False, None
    snap = ctx.drain_snapshot
    if ctx.resume:
        async with ctx.sessions() as db:
            snap = await load_step_snapshot(db, ctx.run.checkpoint_id or "", thread_id=ctx.thread_id)
    if snap is not None:
        try:
            resumed_cursor = _recovery_cursor(ctx.run, snap, ctx.interrupt)
        except UnsupportedCursorVersionError:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_error")
        if resumed_cursor is None or (resumed_cursor.phase == CursorPhase.WAITING) != ctx.resume:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch")
        async with ctx.sessions() as db:
            state = await load_harness_state(db, snap)
        state.cursor = resumed_cursor.to_dict()
        ctx.step_counter = max(ctx.step_counter, resumed_cursor.model_steps_used)
        parent_cp_id, step_index = snap.id, int(snap.step_index)
    elif ctx.resume or ctx.run.checkpoint_id:
        return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch")
    if resumed_cursor is not None and resumed_cursor.phase == CursorPhase.WAITING:
        assert snap is not None and ctx.interrupt is not None and isinstance(snap.pending_interrupt_json, Mapping)
        if ctx.interrupt.state != InterruptState.RESOLVED:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch")
        async with ctx.sessions() as db:
            pending = dict(snap.pending_interrupt_json)
            try:
                handler = get_interrupt_handler(str(pending.get("kind") or ""))
                verified = await handler.verify_checkpoint(
                    db,
                    ctx.run,
                    ctx.interrupt,
                    snap.id,
                    handler.kind,
                    dict(pending.get("raw_payload") or {}),
                    interrupt_allowed_names=set(ctx.resolved_toolset.tool_specs) | set(ctx.resolved_toolset.interrupt_on),
                )
            except Exception:
                verified = False
            if not verified:
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch")
            if pending.get("reconcile_action_id") and ctx.interrupt.kind == InterruptKind.USER_QUESTION:
                resumed_cursor = resumed_cursor.advance(CursorPhase.FINALIZING, completion_guard_retries=state.completion_guard_retries)
                state.cursor = resumed_cursor.to_dict()
            else:
                resume_intr = (ctx.interrupt, pending)
        if ctx.interrupt.kind == InterruptKind.USER_QUESTION and isinstance(ctx.interrupt.resolution, Mapping):
            answer_text = format_ask_user_resolution_text(ctx.interrupt.resolution)
            if answer_text:
                raw_answer = ctx.interrupt.resolution.get("answer")
                async with ctx.sessions.begin() as db:
                    await _emit_source_records(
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
    elif resumed_cursor is not None and snap is not None:
        resumed_from_drain = True
        phase = resumed_cursor.phase
        last = state.messages[-1] if state.messages else None
        if phase == CursorPhase.TOOL_PLANNED:
            if not isinstance(last, ModelResponse) or not last.tool_calls:
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch")
            prepared = PreparedExecution(state, parent_cp_id, step_index, resumed_from_drain=True, resumed_cursor=resumed_cursor)
            await _recover_planned_tool_step(ctx, prepared, snap, resumed_cursor)
            ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = state, prepared.parent_checkpoint_id, prepared.step_index
            return prepared
        elif phase in (CursorPhase.CANDIDATE_OUTPUT, CursorPhase.FINALIZING):
            if not isinstance(last, ModelResponse) or last.tool_calls:
                return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "checkpoint_mismatch")
    else:
        async with ctx.sessions() as db:
            if (latest := await load_latest_thread_snapshot(db, ctx.thread_id)) is not None:
                prior_msgs = strip_unclosed_trailing_tool_calls(await load_snapshot_messages(db, latest))
                state = HarnessState(
                    messages=sanitize_messages_for_model(prior_msgs), active_skill_state=dict((latest.state_json or {}).get("active_skill_state") or {})
                )
                parent_cp_id = latest.id
        state.messages.extend(ctx.context_messages)
        state.messages.append(
            ModelRequest.user_text_prompt(ctx.input_content)
            if isinstance(ctx.input_content, str)
            else ModelRequest(parts=[UserPromptPart(content=ctx.input_content)])
        )
        state.cursor = StepCursor(phase=CursorPhase.BEFORE_MODEL).to_dict()
        async with ctx.sessions.begin() as db:
            init_snap = await save_step_snapshot(
                db,
                thread_id=ctx.thread_id,
                run_id=ctx.run_id,
                owner_id=ctx.run.owner_id,
                node_name="input",
                step_index=step_index,
                state=state,
                lease_token=ctx.lease_token,
                parent_checkpoint_id=parent_cp_id,
                metadata={**ctx.runtime_config.snapshot_metadata(), "tool_bindings": ctx.resolved_toolset.snapshot_bindings()},
                tenant_id=ctx.attempt.tenant_id,
            )
            await commit_run_step(db, ctx.attempt, snapshot_id=init_snap.id, expected_prev_checkpoint_id=ctx.run.checkpoint_id)
            if ctx.input_message_id is not None and (plain_input := _extract_plain_input(ctx.input_content)):
                await _emit_source_records(
                    db,
                    ctx.run,
                    [
                        RunSourceRecord(
                            source_type="user_prompt",
                            source_id=str(ctx.input_message_id),
                            text=plain_input,
                            run_id=ctx.run_id,
                            thread_id=ctx.thread_id,
                            source_version=ctx.run_id,
                        )
                    ],
                )
        ctx.run.checkpoint_id = parent_cp_id = init_snap.id
    ctx.active_state, ctx.last_checkpoint_id, ctx.last_step_index = state, parent_cp_id, step_index
    return PreparedExecution(state, parent_cp_id, step_index, resume_intr, resumed_from_drain, resumed_cursor)
