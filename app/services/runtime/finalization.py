# -*- coding: utf-8 -*-
"""终态提交内核、交付物两阶段晋升与异常终态收口。"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from types import EllipsisType
from typing import Any

from httpx import TimeoutException as HttpTimeoutError
from loguru import logger
from openai import APITimeoutError as OpenAITimeoutError
from pydantic_ai.exceptions import ModelContextWindowExceededError, ModelRequestTimeout, ModelTimeoutError, OutputTokenLimitExceeded, UsageLimitExceeded
from pydantic_ai.messages import ModelResponse
from pydantic_ai_harness.detect_loops import LoopDetectedError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context_budget import ContextBudgetExceededError
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunEventType,
    RunExecutionPhase,
    RunModelFailureReason,
    RunRuntimeFailureReason,
    RunState,
    RunTimeoutReason,
    ToolActionState,
)
from app.core.enums.tool import ToolEffect
from app.core.execution import RootBudgetExceededError
from app.core.settings import ArtifactStorageSettings
from app.core.telemetry import harness_span
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt, RunStepSnapshot, RunToolAction
import app.services.artifacts.store as artifact_store
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.harness.decisions import LoopOutcome, ModelOutputLimitExceeded, ensure_liveness_state
from app.services.harness.state import HarnessState, ModelExecutionTimeout, ModelProviderTimeout
from app.services.providers.availability import record_model_availability
from app.services.providers.dialects import ProviderContextOverflowError, ProviderTimeoutError, classify_model_failure
from app.services.runtime.attempts import (
    AttemptRef,
    PostCommitSignals,
    allocate_event_sequences,
    attempt_where_clauses,
    flush_post_commit_signals,
    notify_run_event,
    pop_post_commit_signals,
    transition_run_state,
)
from app.services.runtime.contracts import (
    CursorPhase,
    FinalResult,
    LeaseMonitorError,
    RunConflictError,
    RunNotFoundError,
    decode_step_cursor_payload,
    iter_run_completion_hooks,
    iter_run_state_listeners,
    write_committed_checkpoint,
)
from app.services.runtime.lifecycle import acknowledge_cancel, request_cancel
from app.services.runtime.steps import RunExecutionContext, persist_closed_interrupted_snapshot, set_run_execution_phase
import app.services.tools.builtin.workspace as workspace_tools
from app.schemas.task_list import unfinished_steps
from app.services.tools.builtin.workspace import UnrecoverableWorkspaceDeliverableError, pending_delivery_checks, publish_workspace_output_deliverables
from app.services.tools.definitions import ToolCapacityError, ToolExecutionError, output_schema_error
from app.services.tools.invocation import ToolExecutionTimeoutError, build_reconciliation_action_item, list_run_non_settled_actions

_ALLOWED_FAILURE_CODES = frozenset(
    {
        *RunModelFailureReason,
        *RunRuntimeFailureReason,
        "invalid_output",
        "checkpoint_error",
        "checkpoint_mismatch",
        "runtime_error",
        "attachment_unavailable",
        "context_window_exceeded",
        "lease_monitor_error",
        "agent_access_revoked",
        "token_usage_unavailable",
    }
)


async def complete_run(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    *,
    checkpoint_id: str | None = None,
    final_text: str | None = None,
    final_result: FinalResult | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    result_obj = final_result if final_result is not None else FinalResult(answer=final_text, final_checkpoint_id=checkpoint_id)
    eff_cp = result_obj.final_checkpoint_id if result_obj.final_checkpoint_id is not None else checkpoint_id
    eff_text = result_obj.answer if result_obj.answer is not None else final_text
    if eff_text is not None and (not eff_text.strip() or len(eff_text) > 262144):
        raise ValueError("最终回答为空或超过长度限制")
    if result_obj.unresolved_effects:
        raise RunConflictError("存在未确认的外部副作用，拒绝直接完成运行")
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    if any(a.state != ToolActionState.UNKNOWN for a in await list_run_non_settled_actions(db, tenant_id=attempt.tenant_id, run_id=run_id)):
        raise RunConflictError("运行存在未结算工具操作，拒绝完成")
    expected_cp: str | None | EllipsisType = ...
    if eff_cp is not None:
        if (
            await db.scalar(
                select(RunStepSnapshot.id).where(RunStepSnapshot.id == eff_cp, RunStepSnapshot.run_id == run_id, RunStepSnapshot.is_deleted == 0).limit(1)
            )
            is None
        ):
            raise RunConflictError("候选步骤快照不存在，拒绝完成运行")
        expected_cp = eff_cp
    if eff_text is not None:
        resolved = (await db.scalars(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.RESOLVED))).all()
        if rejected := [
            action["name"]
            for intr in resolved
            if intr.kind == InterruptKind.TOOL_APPROVAL
            for action, dec in zip(intr.payload.get("actions", []), (intr.resolution or {}).get("decisions", []), strict=True)
            if dec == "reject"
        ]:
            note = (
                f"\n\n本轮执行记录：{int(run.tool_call_count or 0)} 次工具调用已完成；"
                f"{len(rejected)} 项操作已拒绝且未执行。拒绝不会回滚此前已发生的操作；若需执行已拒绝操作，请明确发起新任务。"
            )
            eff_text = eff_text[: 262144 - len(note)] + note
    completed_at = shanghai_now(naive=True)
    completed = await transition_run_state(
        db, run, RunState.COMPLETED, now=completed_at, attempt=attempt, checkpoint_id=eff_cp, expected_checkpoint_id=expected_cp, notify_listeners=False
    )
    if eff_text is not None:
        db.add(AgentRunMessage(run_id=run_id, owner_id=run.owner_id, role=MessageRole.ASSISTANT, content=eff_text))
        await db.flush()
    for hook in iter_run_completion_hooks():
        await hook(db, completed, completed_at, artifact_settings=artifact_settings)
    if eff_cp:
        await write_committed_checkpoint(db, completed, eff_cp)
    merge_meta = (
        await workspace_tools.ensure_workspace_merge_intent_in_tx(db, completed, now=completed_at)
        if (completed.parent_run_id and completed.workspace_mode == AgentWorkspaceMode.ISOLATED.value and completed.space_id is None)
        else None
    )
    details: dict[str, Any] = {"version": 1, "final_text": eff_text}
    if merge_meta is not None:
        details["isolated_workspace_merge"] = merge_meta
    seq = await allocate_event_sequences(db, completed.id, 1)
    db.add(
        AgentRunEvent(
            tenant_id=int(completed.tenant_id),
            run_id=completed.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.DELIVERY_COMPLETED,
            state=RunState.COMPLETED,
            details=details,
        )
    )
    await db.flush()
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    return completed


async def _discard_pending_run_artifacts(db: AsyncSession, run_id: str, *, tenant_id: int | None = None) -> int:
    art = artifact_store.Artifact
    conds = [art.run_id == run_id, art.source == ArtifactOrigin.GENERATED, art.state == ArtifactState.PENDING, art.is_deleted == 0]
    if tenant_id is not None:
        conds.append(art.tenant_id == int(tenant_id))
    return int(
        (await db.execute(update(art).where(*conds).values(state=ArtifactState.DELETED, is_deleted=1).execution_options(synchronize_session=False))).rowcount
        or 0
    )


async def _terminate_with_code(
    db: AsyncSession, run_id: str, attempt: AttemptRef, target_state: RunState, failure_code: str, *, checkpoint_id: str | None = None
) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    ended = await transition_run_state(
        db, run, target_state, now=shanghai_now(naive=True), attempt=attempt, failure_code=failure_code, checkpoint_id=checkpoint_id
    )
    await _discard_pending_run_artifacts(db, run_id, tenant_id=attempt.tenant_id)
    return ended


async def fail_run(db: AsyncSession, run_id: str, attempt: AttemptRef, failure_code: str, *, checkpoint_id: str | None = None) -> AgentRun:
    if failure_code not in _ALLOWED_FAILURE_CODES:
        raise ValueError("不允许的运行故障类别")
    return await _terminate_with_code(db, run_id, attempt, RunState.FAILED, failure_code, checkpoint_id=checkpoint_id)


async def timeout_run(db: AsyncSession, run_id: str, attempt: AttemptRef, failure_code: str = RunTimeoutReason.EXECUTION) -> AgentRun:
    if failure_code not in set(RunTimeoutReason):
        raise ValueError("不允许的超时故障类别")
    return await _terminate_with_code(db, run_id, attempt, RunState.TIMED_OUT, failure_code)


@dataclass(frozen=True, slots=True)
class _ExceptionPolicy:
    exc_type: type[BaseException] | tuple[type[BaseException], ...]
    failure_code: str


EXECUTION_EXCEPTION_POLICIES: tuple[_ExceptionPolicy, ...] = (
    _ExceptionPolicy((ProviderContextOverflowError, ModelContextWindowExceededError, ContextBudgetExceededError), RunModelFailureReason.CONTEXT),
    _ExceptionPolicy((ModelOutputLimitExceeded, OutputTokenLimitExceeded), RunModelFailureReason.OUTPUT_LIMIT),
    _ExceptionPolicy(UsageLimitExceeded, RunRuntimeFailureReason.GRAPH_STEP_LIMIT),
    _ExceptionPolicy(RootBudgetExceededError, RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED),
    _ExceptionPolicy(LoopDetectedError, RunRuntimeFailureReason.DOOM_LOOP),
    _ExceptionPolicy(ToolCapacityError, RunRuntimeFailureReason.TOOL_CAPACITY),
    _ExceptionPolicy(ToolExecutionError, RunRuntimeFailureReason.TOOL),
    _ExceptionPolicy(ToolExecutionTimeoutError, RunTimeoutReason.TOOL),
    _ExceptionPolicy(LeaseMonitorError, "lease_monitor_error"),
    _ExceptionPolicy(
        (ModelProviderTimeout, ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, OpenAITimeoutError, HttpTimeoutError), RunTimeoutReason.PROVIDER
    ),
    _ExceptionPolicy(ModelExecutionTimeout, RunTimeoutReason.MODEL),
    _ExceptionPolicy(TimeoutError, RunTimeoutReason.EXECUTION),
)


async def finish_interrupted(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    attempt: AttemptRef,
    failure_code: str,
    *,
    catalog_model: ModelCatalog | None = None,
    state: HarnessState | None = None,
    parent_checkpoint_id: str | None = None,
    step_index: int = 0,
    partial_text: str = "",
    metadata: dict[str, Any] | None = None,
) -> AgentRun:
    settled, transitioned, signals = None, False, PostCommitSignals()
    for _ in range(3):
        res_run: AgentRun | None = None
        async with sessions.begin() as db:
            if (run := await db.get(AgentRun, run_id)) is None:
                raise RunConflictError("运行已不存在")
            same = (
                int(run.tenant_id) == attempt.tenant_id
                and run.worker_id == attempt.worker_id
                and run.lease_token == attempt.token
                and int(run.lease_epoch or 0) == attempt.epoch
            )
            try:
                persist_closed = state is not None and failure_code != "checkpoint_mismatch"
                if persist_closed:
                    db.info["_harness_snapshot_closed_run_id"] = run_id
                if run.state == RunState.CANCEL_REQUESTED and same:
                    res_run = await acknowledge_cancel(db, run_id, attempt)
                    await _discard_pending_run_artifacts(db, run_id, tenant_id=attempt.tenant_id)
                elif run.state == RunState.RUNNING and same:
                    res_run = await (timeout_run if failure_code in set(RunTimeoutReason) else fail_run)(db, run_id, attempt, failure_code)
                    await record_model_availability(db, catalog_model, failure=failure_code)
                else:
                    settled = run
                    break
                if persist_closed and res_run is not None:
                    await persist_closed_interrupted_snapshot(
                        db, res_run, state=state, parent_checkpoint_id=parent_checkpoint_id, step_index=step_index, partial_text=partial_text, metadata=metadata
                    )
                signals = pop_post_commit_signals(db)
            except RunConflictError:
                continue
        if res_run is not None:
            settled, transitioned = res_run, True
            break
    if settled is None:
        async with sessions() as db:
            if (settled := await db.get(AgentRun, run_id)) is None:
                raise RunConflictError("运行已不存在")
    if transitioned:
        await notify_run_event(run_id, terminal=True)
        if signals:
            await flush_post_commit_signals(sessions, signals)
    return settled


async def handle_execution_exception(ctx: RunExecutionContext, exc: BaseException) -> AgentRun:
    with harness_span("loom.run.finalize", attributes={"loom.run_id": ctx.run_id, "loom.outcome": "error", "loom.error.type": type(exc).__name__}):
        return await _handle_execution_exception_inner(ctx, exc)


async def _handle_execution_exception_inner(ctx: RunExecutionContext, exc: BaseException) -> AgentRun:
    snap_kw: dict[str, Any] = {
        "state": ctx.active_state,
        "parent_checkpoint_id": ctx.last_checkpoint_id,
        "step_index": ctx.last_step_index,
        "partial_text": ctx.current_partial_text(),
        "metadata": ctx.runtime_config.snapshot_metadata(),
    }
    if isinstance(exc, asyncio.CancelledError):

        async def _load() -> AgentRun | None:
            async with ctx.sessions() as db:
                return await db.get(AgentRun, ctx.run_id)

        run = await asyncio.wait_for(asyncio.shield(_load()), timeout=5.0)
        if run is not None and run.state == RunState.CANCEL_REQUESTED:
            return await asyncio.wait_for(
                asyncio.shield(finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "runtime_error", catalog_model=ctx.catalog_model, **snap_kw)),
                timeout=15.0,
            )
        if run is not None and (run.state != RunState.RUNNING or run.lease_token != ctx.attempt.token or int(run.lease_epoch or 0) != ctx.attempt.epoch):
            return run
        if ctx.drain_event is not None and ctx.drain_event.is_set() and run is not None:
            return await asyncio.wait_for(
                asyncio.shield(
                    finish_interrupted(
                        ctx.sessions, ctx.run_id, ctx.attempt, RunRuntimeFailureReason.WORKER_RESTARTED.value, catalog_model=ctx.catalog_model, **snap_kw
                    )
                ),
                timeout=10.0,
            )
        raise exc
    if isinstance(exc, RunConflictError):
        still_owned = False
        async with ctx.sessions.begin() as db:
            run = await db.get(AgentRun, ctx.run_id)
            if (
                run is not None
                and run.state == RunState.CANCEL_REQUESTED
                and run.lease_token == ctx.attempt.token
                and int(run.lease_epoch or 0) == ctx.attempt.epoch
            ):
                if ctx.active_state is not None:
                    db.info["_harness_snapshot_closed_run_id"] = ctx.run_id
                cancelled = await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
                if ctx.active_state is not None:
                    await persist_closed_interrupted_snapshot(db, cancelled, **snap_kw)
            elif run is not None and (run.state != RunState.RUNNING or run.lease_token != ctx.attempt.token or int(run.lease_epoch or 0) != ctx.attempt.epoch):
                return run
            elif run is not None:
                still_owned = True
            else:
                raise exc
        if still_owned:
            logger.opt(exception=exc).error("运行冲突且仍持有执行权 run_id={} err={}", ctx.run_id, exc)
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, "runtime_error", catalog_model=ctx.catalog_model, **snap_kw)
        await notify_run_event(ctx.run_id, terminal=True)
        return cancelled
    for policy in EXECUTION_EXCEPTION_POLICIES:
        if isinstance(exc, policy.exc_type):
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, policy.failure_code, catalog_model=ctx.catalog_model, **snap_kw)
    reason, _ = classify_model_failure(exc)
    if reason == "runtime_error":
        logger.opt(exception=exc).error("运行执行内部异常 run_id={} err={}", ctx.run_id, type(exc).__name__)
    return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.attempt, reason, catalog_model=ctx.catalog_model, **snap_kw)


async def finalize_run(ctx: RunExecutionContext, outcome: LoopOutcome) -> AgentRun:
    with harness_span("loom.run.finalize", attributes={"loom.run_id": ctx.run_id, "loom.outcome": "complete"}):
        return await _finalize_run_inner(ctx, outcome)


async def _finalize_run_inner(ctx: RunExecutionContext, outcome: LoopOutcome) -> AgentRun:
    final_text = (outcome.messages[-1].text or "") if outcome.messages and isinstance(outcome.messages[-1], ModelResponse) else ""
    if not final_text.strip():
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.attempt,
            RunModelFailureReason.EMPTY,
            catalog_model=ctx.catalog_model,
            state=outcome.state,
            parent_checkpoint_id=outcome.checkpoint_id,
            step_index=outcome.step_index,
            metadata=ctx.runtime_config.snapshot_metadata(),
        )
    cursor = decode_step_cursor_payload(outcome.state.to_state_json())
    async with ctx.sessions.begin() as db:
        # 锁只覆盖交付资格检查和游标提交，外部文件发布在事务结束后执行。
        active = await db.scalar(
            select(AgentRun)
            .where(
                *attempt_where_clauses(ctx.attempt),
                AgentRun.state == RunState.RUNNING,
                AgentRun.checkpoint_id == outcome.checkpoint_id,
                AgentRun.is_deleted == 0,
            )
            .with_for_update()
        )
        if active is None:
            current = await db.get(AgentRun, ctx.run_id)
            if current is not None and current.state == RunState.CANCEL_REQUESTED:
                return await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
            raise RunConflictError("最终交付前执行租约或检查点已失效")
        if outcome.checkpoint_id and cursor.phase == CursorPhase.CANDIDATE_OUTPUT:
            cursor = cursor.advance(CursorPhase.FINALIZING, completion_guard_retries=outcome.state.completion_guard_retries)
            outcome.state.cursor = cursor.to_dict()
            advanced = await db.execute(
                update(RunStepSnapshot)
                .where(
                    RunStepSnapshot.id == outcome.checkpoint_id,
                    RunStepSnapshot.run_id == ctx.run_id,
                    RunStepSnapshot.is_deleted == 0,
                )
                .values(state_json=outcome.state.to_state_json())
            )
            if advanced.rowcount != 1:
                raise RunConflictError("候选步骤快照不存在或已失效")
        phase_ok, phase_sigs = await set_run_execution_phase(db, ctx.run_id, ctx.attempt, RunExecutionPhase.FINISHING), pop_post_commit_signals(db)
    if phase_ok and phase_sigs:
        await flush_post_commit_signals(ctx.sessions, phase_sigs)
    skipped: list[dict[str, Any]] = []
    expected_out = any(isinstance(m, ModelResponse) and any("output/" in str(tc.args_as_dict()) for tc in m.tool_calls) for m in outcome.messages) or any(
        bool(getattr(c, "recorded_output_paths", ())) for c in ctx.resolved_toolset.capabilities
    )
    try:
        with harness_span("loom.run.finalize.publish", attributes={"loom.run_id": ctx.run_id}):
            staged = await publish_workspace_output_deliverables(
                ctx.sessions,
                active,
                ctx.lease_token,
                ctx.resolved_toolset.capabilities,
                settings=ctx.settings,
                skipped_out=skipped,
                publish_ready=False,
                replace_pending=True,
                checkpoint_id=outcome.checkpoint_id,
                fail_on_unrecoverable=True,
                expected_output_written=expected_out,
            )
    except UnrecoverableWorkspaceDeliverableError as exc:
        logger.warning("工作区交付物不可恢复 run_id={} err={}", ctx.run_id, exc)
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.attempt,
            "runtime_error",
            catalog_model=ctx.catalog_model,
            state=outcome.state,
            parent_checkpoint_id=outcome.checkpoint_id,
            step_index=outcome.step_index,
            metadata=ctx.runtime_config.snapshot_metadata(),
        )
    if outstanding := pending_delivery_checks(ctx.resolved_toolset.capabilities, active.task_list):
        final_text = "交付验收未通过。\n\n" + "\n".join(f"- {reason}" for reason in outstanding)
    elif active.session_id and not active.parent_run_id and (remaining := unfinished_steps(active.task_list)):
        final_text = "计划尚未完成，剩余步骤：" + "、".join(remaining) + "。\n\n" + final_text
    if skipped:
        final_text = f"{final_text.rstrip()}\n\n> ⚠️ 以下 `/workspace/output/` 文件未能自动发布：\n" + "\n".join(
            f"> - `{i.get('filename', '')}`：{i.get('reason', '校验未通过')}" for i in skipped
        )
    live, blocked_all, final_run, signals = ensure_liveness_state(outcome.state), False, None, PostCommitSignals()
    async with ctx.sessions.begin() as db:
        cur = await db.scalar(select(AgentRun).where(AgentRun.id == ctx.run_id).execution_options(populate_existing=True))
        facts = await resolve_run_policy_facts(db, cur, settings=ctx.settings, skip_agent_access=True) if cur is not None else None
        if cur is not None and cur.state == RunState.CANCEL_REQUESTED:
            final_run = await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
            await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
        elif cur is None or facts is None or not facts.principal_active:
            await request_cancel(db, ctx.run_id, ctx.run.owner_id)
            final_run = await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
            await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
        else:
            all_actions = list(
                (
                    await db.scalars(
                        select(RunToolAction).where(
                            RunToolAction.tenant_id == ctx.attempt.tenant_id, RunToolAction.run_id == ctx.run_id, RunToolAction.is_deleted == 0
                        )
                    )
                ).all()
            )
            db_rej = sum(
                1
                for a in all_actions
                if a.state == ToolActionState.FAILED.value
                and isinstance(a.result_ref, Mapping)
                and a.result_ref.get("error") == RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED.value
            )
            total_rej = max(int(live.get("budget_exhausted_rejections") or 0), db_rej)
            total_ok = max(int(live.get("succeeded_tool_returns") or 0), sum(1 for a in all_actions if a.state == ToolActionState.SUCCEEDED.value))
            if total_rej > 0 and total_ok == 0 and not staged:
                await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
                blocked_all = True
            else:
                uncertain = [a.tool_name for a in all_actions if a.state == ToolActionState.UNKNOWN and a.effect == ToolEffect.WRITE]
                not_sent = [a.tool_name for a in all_actions if (a.result_ref or {}).get("outcome") == "confirm_not_executed"]
                if uncertain or not_sent:
                    notes = []
                    if uncertain:
                        notes.append(f"以下操作结果未确认，请先核对目标系统：{'、'.join(uncertain)}。")
                    if not_sent:
                        notes.append(f"已核实以下操作未发生：{'、'.join(not_sent)}。")
                    final_text = "\n".join(notes) + "\n\n以下为核对前生成的内容，操作结果以上述记录为准。\n\n" + final_text
                if total_rej > 0 and "根任务累计操作配额已耗尽" not in final_text:
                    final_text = f"{final_text.rstrip()}\n\n> ⚠️ 根任务累计操作配额已耗尽：本运行共 {total_rej} 次受限工具调用被拒。"
                if outcome.checkpoint_id:
                    done_state = {
                        **outcome.state.to_state_json(),
                        "cursor": cursor.advance(CursorPhase.COMPLETED, completion_guard_retries=outcome.state.completion_guard_retries).to_dict(),
                    }
                    if (
                        await db.execute(
                            update(RunStepSnapshot)
                            .where(RunStepSnapshot.id == outcome.checkpoint_id, RunStepSnapshot.run_id == ctx.run_id, RunStepSnapshot.is_deleted == 0)
                            .values(node_name="completed", state_json=done_state, pending_interrupt_json=None)
                            .execution_options(synchronize_session=False)
                        )
                    ).rowcount != 1:
                        raise RunConflictError("候选步骤快照不存在或已失效")
                settled_states = {ToolActionState.SUCCEEDED.value, ToolActionState.FAILED.value, ToolActionState.REJECTED.value}
                converged_states = settled_states | {ToolActionState.UNKNOWN.value}
                missing_files = set(cur.output_files or ()) - {item.get("source_path") for item in staged}
                if missing_files or (cur.output_schema is not None and output_schema_error(cur.output_schema, final_text)):
                    await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
                    return await fail_run(db, ctx.run_id, ctx.attempt, "invalid_output", checkpoint_id=outcome.checkpoint_id)
                final_payload = FinalResult(
                    answer=final_text,
                    final_checkpoint_id=outcome.checkpoint_id,
                    resolved_actions=tuple(
                        {"action_id": a.id, "tool_name": a.tool_name, "state": a.state, "step_seq": int(a.step_seq)}
                        for a in all_actions
                        if a.state in settled_states
                    ),
                    deliverables=tuple(dict(i) for i in staged),
                    unresolved_effects=tuple(build_reconciliation_action_item(a) for a in all_actions if a.state not in converged_states),
                    completion_evidence={
                        "guard_checked": True,
                        "completion_guard_retries": int(outcome.state.completion_guard_retries),
                        "step_index": int(outcome.step_index),
                    },
                    usage={
                        "model_call_count": int(cur.model_call_count or 0),
                        "tool_call_count": int(cur.tool_call_count or 0),
                        "total_tokens": int(cur.reported_total_tokens or 0),
                        "input_tokens": int(cur.reported_input_tokens or 0),
                        "output_tokens": int(cur.reported_output_tokens or 0),
                    },
                )
                with harness_span("loom.run.finalize.commit", attributes={"loom.run_id": ctx.run_id}):
                    final_run = await complete_run(db, ctx.run_id, ctx.attempt, final_result=final_payload, artifact_settings=ctx.settings.artifact)
                await record_model_availability(db, ctx.catalog_model, failure=None, available=True)
        signals = pop_post_commit_signals(db)
    if blocked_all:
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.attempt,
            RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED,
            catalog_model=ctx.catalog_model,
            state=outcome.state,
            parent_checkpoint_id=outcome.checkpoint_id,
            step_index=outcome.step_index,
            partial_text=final_text,
            metadata=ctx.runtime_config.snapshot_metadata(),
        )
    if (
        final_run is not None
        and final_run.state == RunState.COMPLETED
        and callable(commit_fn := getattr(workspace_tools, "commit_completed_isolated_workspace_outputs", None))
    ):
        try:
            await commit_fn(
                ctx.sessions,
                ctx.run_id,
                expected_checkpoint_id=outcome.checkpoint_id,
                declared_output_paths=[
                    str(i["source_path"]) for i in staged if isinstance(i, Mapping) and isinstance(i.get("source_path"), str) and i["source_path"].strip()
                ],
                workspace_or_caps=ctx.resolved_toolset.capabilities,
                attempt=ctx.attempt,
                settings=ctx.settings,
            )
        except Exception as exc:
            logger.warning("隔离子代理终态输出提交失败 run_id={} err={}", ctx.run_id, type(exc).__name__)
    await notify_run_event(ctx.run_id, terminal=True)
    if signals:
        await flush_post_commit_signals(ctx.sessions, signals)
    assert final_run is not None
    return final_run
