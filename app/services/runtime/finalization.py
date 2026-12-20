# -*- coding: utf-8 -*-
"""唯一终态提交内核、完成守卫评估、两阶段交付物晋升与异常终态收口。"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import EllipsisType
from typing import Any

from httpx import TimeoutException as HttpTimeoutError
from loguru import logger
from openai import APITimeoutError as OpenAITimeoutError
from pydantic_ai.exceptions import (
    ModelContextWindowExceededError,
    ModelRequestTimeout,
    ModelTimeoutError,
    OutputTokenLimitExceeded,
    UsageLimitExceeded,
)
from pydantic_ai.messages import BinaryContent, ImageUrl, ModelResponse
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
from app.core.execution import RootBudgetExceededError
from app.core.settings import ArtifactStorageSettings
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt, RunStepSnapshot, RunToolAction
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.harness.decisions import (
    LoopOutcome,
    ModelOutputLimitExceeded,
    ensure_liveness_state,
    evaluate_completion_guard_step as evaluate_completion_guard_step,
)
from app.services.harness.state import HarnessState, ModelExecutionTimeout, ModelProviderTimeout
from app.services.providers.availability import record_model_availability
from app.services.providers.dialects import (
    ProviderContextOverflowError,
    ProviderTimeoutError,
    classify_model_failure,
)
from app.services.runtime.attempts import (
    AttemptRef,
    PostCommitSignals,
    allocate_event_sequences,
    flush_post_commit_signals,
    notify_run_event,
    pop_post_commit_signals,
    queue_run_notification,
    transition_run_state,
)
from app.services.runtime.contracts import (
    CursorPhase,
    FinalResult as FinalResult,
    LeaseMonitorError,
    RunConflictError,
    RunNotFoundError,
    RunSourceRecord,
    StepCursor,
    iter_run_completion_hooks,
    iter_run_source_extraction_listeners,
    iter_run_state_listeners,
    write_committed_checkpoint,
)
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.lifecycle import acknowledge_cancel, request_cancel
from app.services.runtime.steps import (
    RunExecutionContext,
    persist_closed_interrupted_snapshot,
    save_step_snapshot,
    set_run_execution_phase,
)
from app.services.sandbox.mounts import build_isolated_merge_metadata
from app.services.sandbox.workspace import ensure_workspace_merge_intent_in_tx
import app.services.artifacts.store as artifact_store
import app.services.tools.builtin.workspace as workspace_tools
from app.services.tools.builtin.workspace import (
    UnrecoverableWorkspaceDeliverableError,
    publish_workspace_output_deliverables,
)
from app.services.tools.definitions import ToolCapacityError, ToolExecutionError
from app.services.tools.invocation import (
    ToolExecutionTimeoutError,
    build_reconciliation_action_item,
    list_run_non_settled_actions,
    list_run_unresolved_actions,
)


async def _append_delivery(
    db: AsyncSession,
    run: AgentRun,
    final_text: str | None,
    *,
    isolated_workspace_merge: dict[str, Any] | None = None,
) -> None:
    seq = await allocate_event_sequences(db, run.id, 1)
    details: dict[str, Any] = {
        "version": 1,
        "final_text": final_text,
    }
    if isolated_workspace_merge is not None:
        details["isolated_workspace_merge"] = isolated_workspace_merge
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.DELIVERY_COMPLETED,
            state=RunState.COMPLETED,
            details=details,
        ),
    )
    await db.flush()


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
    result_obj = (
        final_result
        if final_result is not None
        else FinalResult(answer=final_text, final_checkpoint_id=checkpoint_id)
    )
    if result_obj.has_unresolved_effects:
        raise RunConflictError("存在未确认的外部副作用操作，拒绝提交任务成功终态")
    effective_checkpoint_id = result_obj.final_checkpoint_id if result_obj.final_checkpoint_id is not None else checkpoint_id
    effective_final_text = result_obj.answer if result_obj.answer is not None else final_text
    if effective_final_text is not None and (not effective_final_text.strip() or len(effective_final_text) > 262144):
        raise ValueError("最终回答为空或超过长度限制")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    non_settled_actions = await list_run_non_settled_actions(
        db,
        tenant_id=int(run.tenant_id),
        run_id=run_id,
    )
    if non_settled_actions:
        raise RunConflictError("存在未结算或未确认的工具操作记录，拒绝提交任务成功终态")
    expected_cp: str | None | EllipsisType = ...
    if effective_checkpoint_id is not None:
        snap_exists = await db.scalar(
            select(RunStepSnapshot.id)
            .where(
                RunStepSnapshot.id == effective_checkpoint_id,
                RunStepSnapshot.run_id == run_id,
                RunStepSnapshot.is_deleted == 0,
            )
            .limit(1)
        )
        if snap_exists is None:
            raise RunConflictError("候选步骤快照不存在，拒绝完成运行")
        expected_cp = effective_checkpoint_id
    if effective_final_text is not None:
        resolved = (await db.scalars(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.RESOLVED))).all()
        rejected = [
            action["name"]
            for interrupt in resolved
            if interrupt.kind == InterruptKind.TOOL_APPROVAL
            for action, decision in zip(interrupt.payload.get("actions", []), (interrupt.resolution or {}).get("decisions", []), strict=True)
            if decision == "reject"
        ]
        if rejected:
            done = int(run.tool_call_count or 0)
            note = f"\n\n本轮执行记录：{done} 次工具调用已完成；{len(rejected)} 项操作已拒绝且未执行。"
            note += "拒绝不会回滚此前已发生的操作；若需执行已拒绝操作，请明确发起新任务。"
            effective_final_text = effective_final_text[: 262144 - len(note)] + note
    completed_at = shanghai_now(naive=True)
    completed = await transition_run_state(
        db,
        run,
        RunState.COMPLETED,
        now=completed_at,
        attempt=attempt,
        checkpoint_id=effective_checkpoint_id,
        expected_checkpoint_id=expected_cp,
        notify_listeners=False,
    )
    if effective_final_text is not None:
        db.add(AgentRunMessage(run_id=run_id, owner_id=run.owner_id, role=MessageRole.ASSISTANT, content=effective_final_text))
        await db.flush()
    for hook in iter_run_completion_hooks():
        await hook(db, completed, completed_at, artifact_settings=artifact_settings)
    if effective_checkpoint_id:
        await write_committed_checkpoint(db, completed, effective_checkpoint_id)
    initial_merge_state: dict[str, Any] | None = None
    if (
        completed.parent_run_id is not None
        and completed.workspace_mode == AgentWorkspaceMode.ISOLATED.value
        and completed.space_id is None
    ):
        initial_merge_state = await ensure_workspace_merge_intent_in_tx(
            db,
            completed,
            now=completed_at,
        )
        if initial_merge_state is None:
            initial_merge_state = build_isolated_merge_metadata(
                status="pending",
                parent_run_id=completed.parent_run_id,
                checkpoint_id=completed.checkpoint_id,
                lease_epoch=int(completed.lease_epoch or 0),
                updated_at=completed_at.isoformat(),
            )
    await _append_delivery(db, completed, effective_final_text, isolated_workspace_merge=initial_merge_state)
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    if (
        completed.parent_run_id is not None
        and completed.workspace_mode == AgentWorkspaceMode.ISOLATED.value
        and completed.space_id is None
        and completed.checkpoint_id
    ):
        await ensure_workspace_merge_intent_in_tx(db, completed, now=completed_at)
    return completed


async def _discard_pending_run_artifacts(
    db: AsyncSession,
    run_id: str,
    *,
    tenant_id: int | None = None,
) -> int:
    """运行转入取消/失败/超时终态时，即时将该 Run 未晋升的 PENDING 生成产物置为 DELETED。"""
    artifact_cls = artifact_store.Artifact
    conds = [
        artifact_cls.run_id == run_id,
        artifact_cls.source == ArtifactOrigin.GENERATED,
        artifact_cls.state == ArtifactState.PENDING,
        artifact_cls.is_deleted == 0,
    ]
    if tenant_id is not None:
        conds.append(artifact_cls.tenant_id == int(tenant_id))
    res = await db.execute(
        update(artifact_cls)
        .where(*conds)
        .values(state=ArtifactState.DELETED, is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def detach_interrupted_run(
    db: AsyncSession,
    run_id: str,
    *,
    final_text: str,
    now: datetime | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> AgentRun:
    """将处于 INTERRUPTED（等待子代理）的主运行平滑收尾为 COMPLETED 并释放 active_thread_id，不提交未闭合检查点。"""
    if not final_text.strip() or len(final_text) > 262144:
        raise ValueError("交接回复为空或超过长度限制")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if run.state != RunState.INTERRUPTED:
        raise RunConflictError("仅允许对等待中断中的运行执行转后台收尾")
    non_settled_actions = await list_run_non_settled_actions(
        db,
        tenant_id=int(run.tenant_id),
        run_id=run_id,
    )
    if non_settled_actions:
        raise RunConflictError("存在未结算或未确认的工具操作记录，拒绝转后台完成运行")
    completed_at = now or shanghai_now(naive=True)
    completed = await transition_run_state(
        db,
        run,
        RunState.COMPLETED,
        now=completed_at,
        notify_listeners=False,
    )
    promoted_via_hook = False
    for hook in iter_run_completion_hooks():
        await hook(db, completed, completed_at, artifact_settings=artifact_settings)
        if hook is artifact_store.promote_pending_run_artifacts:
            promoted_via_hook = True
    if not promoted_via_hook:
        await artifact_store.promote_pending_run_artifacts(
            db,
            completed,
            completed_at,
            artifact_settings=artifact_settings,
        )
    # 显式清空 checkpoint_id 且递增 version（不写入 committed_checkpoint_id，由下一轮主运行 reconcile_checkpoint 愈合未闭合工具磁带）
    current_version = 0 if completed.version is None else int(completed.version)
    clear_res = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == completed.id,
            AgentRun.tenant_id == int(completed.tenant_id),
            AgentRun.version == current_version,
        )
        .values(checkpoint_id=None, version=current_version + 1)
        .execution_options(synchronize_session=False)
    )
    if clear_res.rowcount != 1:
        raise RunConflictError("运行版本已变更，拒绝清空转后台检查点指针")
    completed.checkpoint_id = None
    completed.version = current_version + 1
    db.add(AgentRunMessage(run_id=run_id, owner_id=completed.owner_id, role=MessageRole.ASSISTANT, content=final_text))
    await db.flush()
    await _append_delivery(db, completed, final_text)
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    queue_run_notification(db, completed.id, terminal=True)
    return completed


async def fail_run(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    failure_code: str,
    *,
    checkpoint_id: str | None = None,
) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if failure_code not in {
        *RunModelFailureReason,
        "checkpoint_error",
        "checkpoint_mismatch",
        "runtime_error",
        "attachment_unavailable",
        "context_window_exceeded",
        *RunRuntimeFailureReason,
        "lease_monitor_error",
        "agent_access_revoked",
        "token_usage_unavailable",
    }:
        raise ValueError("不允许的运行故障类别")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    failed = await transition_run_state(
        db,
        run,
        RunState.FAILED,
        now=shanghai_now(naive=True),
        attempt=attempt,
        failure_code=failure_code,
        checkpoint_id=checkpoint_id,
    )
    await _discard_pending_run_artifacts(db, run_id, tenant_id=attempt.tenant_id)
    return failed


async def timeout_run(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    failure_code: str = RunTimeoutReason.EXECUTION,
) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if failure_code not in set(RunTimeoutReason):
        raise ValueError("不允许的超时故障类别")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    timed_out = await transition_run_state(
        db,
        run,
        RunState.TIMED_OUT,
        now=shanghai_now(naive=True),
        attempt=attempt,
        failure_code=failure_code,
    )
    await _discard_pending_run_artifacts(db, run_id, tenant_id=attempt.tenant_id)
    return timed_out


def extract_plain_text_input(content: str | list[str | BinaryContent | ImageUrl]) -> str:
    if isinstance(content, str):
        return content.strip()
    return "\n".join(part.strip() for part in content if isinstance(part, str) and part.strip()).strip()


async def emit_run_sources(db: AsyncSession, run: AgentRun, sources: Sequence[RunSourceRecord | Mapping[str, Any]]) -> None:
    listeners = iter_run_source_extraction_listeners()
    if not listeners or not sources:
        return
    for listener in listeners:
        try:
            await listener(db, run, sources)
        except Exception as exc:
            logger.warning("运行来源提炼监听回调失败 run_id={} error_type={}", run.id, type(exc).__name__)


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
        (ModelProviderTimeout, ProviderTimeoutError, ModelTimeoutError, ModelRequestTimeout, OpenAITimeoutError, HttpTimeoutError),
        RunTimeoutReason.PROVIDER,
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
    redis_enabled: bool = False,
    state: HarnessState | None = None,
    parent_checkpoint_id: str | None = None,
    step_index: int = 0,
    partial_text: str = "",
    metadata: dict[str, Any] | None = None,
) -> AgentRun:
    settled: AgentRun | None = None
    transitioned = False
    signals = PostCommitSignals()
    for _ in range(3):
        interrupted_result: AgentRun | None = None
        async with sessions.begin() as db:
            run = await db.get(AgentRun, run_id)
            if run is None:
                raise RunConflictError("运行已不存在")
            same_attempt = (
                int(run.tenant_id) == attempt.tenant_id
                and run.id == attempt.run_id
                and run.worker_id == attempt.worker_id
                and run.lease_token == attempt.token
                and int(run.lease_epoch or 0) == attempt.epoch
            )
            try:
                will_persist_closed = state is not None and failure_code != "checkpoint_mismatch"
                if will_persist_closed:
                    db.info["_harness_snapshot_closed_run_id"] = run_id
                if run.state == RunState.CANCEL_REQUESTED and same_attempt:
                    interrupted_result = await acknowledge_cancel(db, run_id, attempt)
                    await _discard_pending_run_artifacts(db, run_id, tenant_id=attempt.tenant_id)
                elif run.state == RunState.RUNNING and same_attempt:
                    if failure_code in set(RunTimeoutReason):
                        interrupted_result = await timeout_run(db, run_id, attempt, failure_code)
                    else:
                        interrupted_result = await fail_run(db, run_id, attempt, failure_code)
                    await record_model_availability(db, catalog_model, failure=failure_code)
                else:
                    settled = run
                    break
                if will_persist_closed and interrupted_result is not None:
                    await persist_closed_interrupted_snapshot(
                        db,
                        interrupted_result,
                        state=state,
                        parent_checkpoint_id=parent_checkpoint_id,
                        step_index=step_index,
                        partial_text=partial_text,
                        metadata=metadata,
                    )
                signals = pop_post_commit_signals(db)
            except RunConflictError:
                continue
        if interrupted_result is not None:
            settled = interrupted_result
            transitioned = True
            break
    if settled is None:
        async with sessions() as db:
            settled = await db.get(AgentRun, run_id)
            if settled is None:
                raise RunConflictError("运行已不存在")
    if transitioned:
        await notify_run_event(run_id, terminal=True, redis_enabled=redis_enabled)
        if signals:
            await flush_post_commit_signals(sessions, signals, redis_enabled=redis_enabled)
    return settled


async def handle_execution_exception(ctx: RunExecutionContext, exc: BaseException) -> AgentRun:
    snapshot_kwargs: dict[str, Any] = {
        "state": ctx.active_state,
        "parent_checkpoint_id": ctx.last_checkpoint_id,
        "step_index": ctx.last_step_index,
        "partial_text": ctx.current_partial_text(),
        "metadata": ctx.runtime_config.snapshot_metadata(),
    }
    if isinstance(exc, asyncio.CancelledError):

        async def _load_current_run() -> AgentRun | None:
            async with ctx.sessions() as db:
                return await db.get(AgentRun, ctx.run_id)

        run = await asyncio.wait_for(asyncio.shield(_load_current_run()), timeout=5.0)
        cancel_requested = run is not None and run.state == RunState.CANCEL_REQUESTED
        if cancel_requested:
            return await asyncio.wait_for(
                asyncio.shield(
                    finish_interrupted(
                        ctx.sessions,
                        ctx.run_id,
                        ctx.attempt,
                        "runtime_error",
                        catalog_model=ctx.catalog_model,
                        redis_enabled=ctx.settings.run.redis_enabled,
                        **snapshot_kwargs,
                    )
                ),
                timeout=15.0,
            )
        if run is not None and (run.state != RunState.RUNNING or run.lease_token != ctx.attempt.token or int(run.lease_epoch or 0) != ctx.attempt.epoch):
            return run
        if (
            ctx.drain_event is not None
            and ctx.drain_event.is_set()
            and run is not None
            and run.state == RunState.RUNNING
            and run.lease_token == ctx.attempt.token
            and int(run.lease_epoch or 0) == ctx.attempt.epoch
        ):
            return await asyncio.wait_for(
                asyncio.shield(
                    finish_interrupted(
                        ctx.sessions,
                        ctx.run_id,
                        ctx.attempt,
                        RunRuntimeFailureReason.WORKER_RESTARTED.value,
                        catalog_model=ctx.catalog_model,
                        redis_enabled=ctx.settings.run.redis_enabled,
                        **snapshot_kwargs,
                    )
                ),
                timeout=10.0,
            )
        raise exc
    if isinstance(exc, RunConflictError):
        cancelled_result: AgentRun | None = None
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
                cancelled_result = await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
                if ctx.active_state is not None:
                    await persist_closed_interrupted_snapshot(db, cancelled_result, **snapshot_kwargs)
            else:
                if run is not None:
                    return run
                raise exc
        await notify_run_event(ctx.run_id, terminal=True, redis_enabled=ctx.settings.run.redis_enabled)
        return cancelled_result
    for policy in EXECUTION_EXCEPTION_POLICIES:
        if isinstance(exc, policy.exc_type):
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.attempt,
                policy.failure_code,
                catalog_model=ctx.catalog_model,
                redis_enabled=ctx.settings.run.redis_enabled,
                **snapshot_kwargs,
            )
    reason, _status = classify_model_failure(exc)
    if reason == "runtime_error":
        logger.opt(exception=exc).error(
            "运行执行发生未预期内部异常 run_id={} phase={} err={}",
            ctx.run_id,
            ctx.run.execution_phase,
            type(exc).__name__,
        )
    return await finish_interrupted(
        ctx.sessions,
        ctx.run_id,
        ctx.attempt,
        reason,
        catalog_model=ctx.catalog_model,
        redis_enabled=ctx.settings.run.redis_enabled,
        **snapshot_kwargs,
    )


async def finalize_run(ctx: RunExecutionContext, outcome: LoopOutcome) -> AgentRun:
    # 0. 终态收尾硬门禁：若仍存在未核对的 DISPATCHING / UNKNOWN 操作，禁止宣告 COMPLETED，转人工核对中断
    async with ctx.sessions() as db:
        unresolved_actions = await list_run_unresolved_actions(
            db,
            tenant_id=ctx.attempt.tenant_id,
            run_id=ctx.run_id,
        )
    if unresolved_actions:
        source_step_id = str(unresolved_actions[0].committed_step_id or outcome.checkpoint_id or "")
        raw_payload = {
            "committed_step_id": source_step_id,
            "actions": [build_reconciliation_action_item(act) for act in unresolved_actions],
        }
        pending = {"kind": InterruptKind.TOOL_RECONCILIATION.value, "committed_step_id": source_step_id, "raw_payload": raw_payload}
        outcome.state.cursor = StepCursor(
            phase=CursorPhase.WAITING,
            wait_interrupt_kind=InterruptKind.TOOL_RECONCILIATION.value,
            completion_guard_retries=outcome.state.completion_guard_retries,
        ).to_dict()
        signals = PostCommitSignals()
        async with ctx.sessions.begin() as db:
            snap = await save_step_snapshot(
                db,
                thread_id=ctx.thread_id,
                run_id=ctx.run_id,
                owner_id=ctx.run.owner_id,
                node_name="action",
                step_index=outcome.step_index + 1,
                state=outcome.state,
                lease_token=ctx.lease_token,
                parent_checkpoint_id=outcome.checkpoint_id,
                pending_interrupt=pending,
                metadata=ctx.runtime_config.snapshot_metadata(),
                tenant_id=ctx.attempt.tenant_id,
            )
            await persist_interrupt(
                db,
                ctx.run_id,
                ctx.attempt,
                snap.id,
                InterruptKind.TOOL_RECONCILIATION,
                raw_payload,
                run_settings=ctx.settings.run,
            )
            paused_run = await db.get(AgentRun, ctx.run_id)
            signals = pop_post_commit_signals(db)
        await notify_run_event(ctx.run_id, redis_enabled=ctx.settings.run.redis_enabled)
        if signals:
            await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=ctx.settings.run.redis_enabled)
        assert paused_run is not None
        return paused_run

    final_text = (outcome.messages[-1].text or "") if outcome.messages and isinstance(outcome.messages[-1], ModelResponse) else ""
    if not final_text.strip():
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.attempt,
            RunModelFailureReason.EMPTY,
            catalog_model=ctx.catalog_model,
            redis_enabled=ctx.settings.run.redis_enabled,
            state=outcome.state,
            parent_checkpoint_id=outcome.checkpoint_id,
            step_index=outcome.step_index,
            metadata=ctx.runtime_config.snapshot_metadata(),
        )
    # 1. 进入内部收尾阶段（对外仍投影为 running / cancel_requested，不扩大 HTTP 状态枚举）
    finishing_signals = PostCommitSignals()
    async with ctx.sessions.begin() as db:
        phase_updated = await set_run_execution_phase(db, ctx.run_id, ctx.attempt, RunExecutionPhase.FINISHING)
        finishing_signals = pop_post_commit_signals(db)
    if phase_updated and finishing_signals:
        await flush_post_commit_signals(ctx.sessions, finishing_signals, redis_enabled=ctx.settings.run.redis_enabled)

    # 2. 在数据库事务外以两阶段暂存（PENDING）方式准备 /workspace/output/ 交付物，待终态判决提交时原子晋升 READY
    skipped_deliverables: list[dict[str, Any]] = []
    expected_output_written = any(
        isinstance(msg, ModelResponse)
        and any("/workspace/output" in str(tc.args_as_dict()) or "output/" in str(tc.args_as_dict()) for tc in msg.tool_calls)
        for msg in outcome.messages
    ) or any(
        bool(getattr(cap, "recorded_output_paths", ()))
        for cap in ctx.resolved_toolset.capabilities
    )
    staged_deliverables: list[dict[str, Any]] = []
    try:
        staged_deliverables = await publish_workspace_output_deliverables(
            ctx.sessions,
            ctx.run,
            ctx.lease_token,
            ctx.resolved_toolset.capabilities,
            settings=ctx.settings,
            skipped_out=skipped_deliverables,
            publish_ready=False,
            replace_pending=True,
            checkpoint_id=outcome.checkpoint_id,
            fail_on_unrecoverable=True,
            expected_output_written=expected_output_written,
        )
    except UnrecoverableWorkspaceDeliverableError as exc:
        logger.warning("收尾阶段工作区交付物不可恢复，失败关闭 run_id={} err={}", ctx.run_id, exc)
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.attempt,
            "runtime_error",
            catalog_model=ctx.catalog_model,
            redis_enabled=ctx.settings.run.redis_enabled,
            state=outcome.state,
            parent_checkpoint_id=outcome.checkpoint_id,
            step_index=outcome.step_index,
            metadata=ctx.runtime_config.snapshot_metadata(),
        )
    if skipped_deliverables:
        notice_lines = ["\n\n> ⚠️ 以下 `/workspace/output/` 文件未能自动发布为下载交付物："]
        for item in skipped_deliverables:
            size_bytes = int(item.get("byte_size") or 0)
            size_label = f"{size_bytes / (1024 * 1024):.2f} MiB" if size_bytes >= 1024 * 1024 else f"{size_bytes} B"
            notice_lines.append(f"> - `{item.get('filename', '')}`（{size_label}）：{item.get('reason', '校验未通过')}")
        final_text = f"{final_text.rstrip()}{'\n'.join(notice_lines)}"

    # 3. 短事务内经授权域核验主体有效性并构建不可变 FinalResult，交由 complete_run 原子落盘
    live_state = ensure_liveness_state(outcome.state)
    live_budget_rejected = int(live_state.get("budget_exhausted_rejections") or 0)
    live_succeeded_tools = int(live_state.get("succeeded_tool_returns") or 0)
    blocked_all_by_budget = False
    final_result: AgentRun | None = None
    signals = PostCommitSignals()
    async with ctx.sessions.begin() as db:
        current_run = await db.scalar(select(AgentRun).where(AgentRun.id == ctx.run_id).execution_options(populate_existing=True))
        live_facts = (
            await resolve_run_policy_facts(db, current_run, settings=ctx.settings, skip_agent_access=True)
            if current_run is not None
            else None
        )
        if current_run is not None and current_run.state == RunState.CANCEL_REQUESTED:
            final_result = await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
            await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
        elif current_run is None or live_facts is None or not live_facts.principal_active:
            await request_cancel(db, ctx.run_id, ctx.run.owner_id)
            final_result = await acknowledge_cancel(db, ctx.run_id, ctx.attempt)
            await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
        else:
            all_run_actions = list(
                (
                    await db.scalars(
                        select(RunToolAction).where(
                            RunToolAction.tenant_id == ctx.attempt.tenant_id,
                            RunToolAction.run_id == ctx.run_id,
                            RunToolAction.is_deleted == 0,
                        )
                    )
                ).all()
            )
            db_budget_rejected = sum(
                1
                for act in all_run_actions
                if act.state == ToolActionState.FAILED.value
                and isinstance(act.result_ref, Mapping)
                and act.result_ref.get("error") == RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED.value
            )
            db_succeeded_actions = sum(1 for act in all_run_actions if act.state == ToolActionState.SUCCEEDED.value)
            total_budget_rejected = max(live_budget_rejected, db_budget_rejected)
            total_succeeded_tools = max(live_succeeded_tools, db_succeeded_actions)
            if total_budget_rejected > 0 and total_succeeded_tools == 0 and not staged_deliverables:
                await _discard_pending_run_artifacts(db, ctx.run_id, tenant_id=ctx.attempt.tenant_id)
                blocked_all_by_budget = True
            else:
                if total_budget_rejected > 0:
                    partial_notice = (
                        f"\n\n> ⚠️ 根任务累计操作配额已耗尽：本运行共 {total_budget_rejected} 次受限工具调用被拒，"
                        "仅保留已完成成果与部分结论，未完成项需待调整配额或人工确认后继续。"
                    )
                    if "根任务累计操作配额已耗尽" not in final_text:
                        final_text = f"{final_text.rstrip()}{partial_notice}"
                if outcome.checkpoint_id:
                    prev_cursor = outcome.state.cursor if isinstance(outcome.state.cursor, Mapping) else {}
                    completed_state_json = {
                        **outcome.state.to_state_json(),
                        "cursor": StepCursor(
                            phase=CursorPhase.COMPLETED,
                            acked_steer_count=max(0, int(prev_cursor.get("acked_steer_count") or 0)),
                            acked_inbox_seq=max(0, int(prev_cursor.get("acked_inbox_seq") or 0)),
                            model_steps_used=max(0, int(prev_cursor.get("model_steps_used") or 0)),
                            completion_guard_retries=outcome.state.completion_guard_retries,
                            guard_checked=True,
                        ).to_dict(),
                    }
                    snap_update = await db.execute(
                        update(RunStepSnapshot)
                        .where(
                            RunStepSnapshot.id == outcome.checkpoint_id,
                            RunStepSnapshot.run_id == ctx.run_id,
                            RunStepSnapshot.is_deleted == 0,
                        )
                        .values(node_name="completed", state_json=completed_state_json)
                        .execution_options(synchronize_session=False)
                    )
                    if snap_update.rowcount != 1:
                        raise RunConflictError("候选步骤快照不存在或已失效，拒绝完成运行")

                non_settled = await list_run_non_settled_actions(
                    db,
                    tenant_id=ctx.attempt.tenant_id,
                    run_id=ctx.run_id,
                )
                non_settled_ids = {act.id for act in non_settled}
                resolved_actions_tuple = tuple(
                    {
                        "action_id": act.id,
                        "tool_name": act.tool_name,
                        "state": act.state,
                        "step_seq": int(act.step_seq),
                    }
                    for act in all_run_actions
                    if act.id not in non_settled_ids
                )
                unresolved_effects_tuple = tuple(
                    build_reconciliation_action_item(act)
                    for act in non_settled
                )
                completion_evidence: dict[str, Any] = {
                    "guard_checked": True,
                    "completion_guard_retries": int(outcome.state.completion_guard_retries),
                    "step_index": int(outcome.step_index),
                }
                if total_budget_rejected > 0:
                    completion_evidence.update(
                        {
                            "root_action_budget_exhausted": True,
                            "budget_rejected_count": total_budget_rejected,
                            "succeeded_tool_count": total_succeeded_tools,
                            "partial_delivery": True,
                        }
                    )
                final_payload = FinalResult(
                    answer=final_text,
                    final_checkpoint_id=outcome.checkpoint_id,
                    resolved_actions=resolved_actions_tuple,
                    deliverables=tuple(dict(item) for item in staged_deliverables),
                    unresolved_effects=unresolved_effects_tuple,
                    completion_evidence=completion_evidence,
                    usage={
                        "model_call_count": int(current_run.model_call_count or 0),
                        "tool_call_count": int(current_run.tool_call_count or 0),
                        "total_tokens": int(current_run.reported_total_tokens or 0),
                        "input_tokens": int(current_run.reported_input_tokens or 0),
                        "output_tokens": int(current_run.reported_output_tokens or 0),
                    },
                )
                final_result = await complete_run(
                    db,
                    ctx.run_id,
                    ctx.attempt,
                    final_result=final_payload,
                    artifact_settings=ctx.settings.artifact,
                )
                await record_model_availability(db, ctx.catalog_model, failure=None, available=True)
        signals = pop_post_commit_signals(db)
    if blocked_all_by_budget:
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.attempt,
            RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED,
            catalog_model=ctx.catalog_model,
            redis_enabled=ctx.settings.run.redis_enabled,
            state=outcome.state,
            parent_checkpoint_id=outcome.checkpoint_id,
            step_index=outcome.step_index,
            partial_text=final_text,
            metadata=ctx.runtime_config.snapshot_metadata(),
        )
    if final_result is not None and final_result.state == RunState.COMPLETED:
        commit_isolated_fn = getattr(workspace_tools, "commit_completed_isolated_workspace_outputs", None)
        if callable(commit_isolated_fn):
            declared_output_paths = [
                str(item["source_path"])
                for item in staged_deliverables
                if isinstance(item, Mapping) and isinstance(item.get("source_path"), str) and item["source_path"].strip()
            ]
            try:
                await commit_isolated_fn(
                    ctx.sessions,
                    ctx.run_id,
                    expected_checkpoint_id=outcome.checkpoint_id,
                    declared_output_paths=declared_output_paths,
                    workspace_or_caps=ctx.resolved_toolset.capabilities,
                    attempt=ctx.attempt,
                    settings=ctx.settings,
                )
            except Exception as exc:
                # commit_isolated_run_deliverables_to_parent 已在内部持 expected_attempt_token 推进 retryable，
                # 且 complete_run 已持久化 WorkspaceMergeIntent(pending)，此处严禁无令牌二次调用以免重记尝试次数或覆盖在途合并
                logger.opt(exception=exc).warning(
                    "隔离子代理终态输出提交至父工作区失败，由 WorkspaceMergeIntent 重试对账接管 run_id={} checkpoint_id={} err={}",
                    ctx.run_id,
                    outcome.checkpoint_id,
                    type(exc).__name__,
                )
    await notify_run_event(ctx.run_id, terminal=True, redis_enabled=ctx.settings.run.redis_enabled)
    if signals:
        await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=ctx.settings.run.redis_enabled)
    assert final_result is not None
    return final_result
