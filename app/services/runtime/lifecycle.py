# -*- coding: utf-8 -*-
"""Run 提交幂等、状态流转、取消命令、中断挂起/恢复与 Steering 引导队列。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from types import EllipsisType
from typing import Any, Literal
from uuid import uuid4

from sqlalchemy import and_, exists, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunExecutionMode, RunExecutionPhase, RunState, RunTriggerSource
from app.core.enums.tool import BuiltinCapability
from app.core.settings import MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND, RunRuntimeSettings, WorkerSettings
from app.core.telemetry import current_traceparent
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.schemas.artifact import normalize_annotation_inputs
from app.services.runtime.attempts import (
    TERMINAL_STATES,
    AttemptRef,
    PostCommitSignals as PostCommitSignals,
    allocate_event_sequences,
    attempt_from_run as attempt_from_run,
    attempt_where_clauses,
    db_shanghai_now,
    drain_run_notifications as drain_run_notifications,
    flush_post_commit_signals as flush_post_commit_signals,
    get_event_seq,
    get_event_seqs as get_event_seqs,
    pop_post_commit_signals as pop_post_commit_signals,
    queue_blackboard_revision as queue_blackboard_revision,
    queue_run_cancel_signal as queue_run_cancel_signal,
    queue_run_notification,
    queue_worker_wakeup as queue_worker_wakeup,
    transition_run_state,
)
from app.services.runtime.contracts import (
    RootBudgetExceededError as RootBudgetExceededError,
    RunAccessDecision,
    RunConflictError,
    RunNotFoundError,
    evaluate_run_access,
    invoke_session_supervision_cancel_hooks,
    iter_queued_run_updated_listeners,
    iter_run_claim_guards,
    iter_run_state_listeners,
    new_trace_id,
    validate_checkpoint_thread_owner,
)
from app.services.runtime.supervision import cancel_single_run_cas, collect_descendant_runs as collect_descendant_runs


class SubmissionLookupStatus(StrEnum):
    NEW = "new"
    REPLAY = "replay"
    WITHDRAWN = "withdrawn"
    CONFLICT = "conflict"


@dataclass(frozen=True, slots=True)
class SubmissionLookupResult:
    status: SubmissionLookupStatus
    run: AgentRun | None = None


async def lookup_run_by_request_key(
    db: AsyncSession, *, owner_id: int, request_key: str, is_equivalent: Callable[[AgentRun], Awaitable[bool]] | None = None
) -> SubmissionLookupResult:
    if (run := await db.scalar(select(AgentRun).where(AgentRun.owner_id == owner_id, AgentRun.request_key == request_key))) is None:
        return SubmissionLookupResult(SubmissionLookupStatus.NEW)
    if run.is_deleted != 0:
        return SubmissionLookupResult(SubmissionLookupStatus.WITHDRAWN, run)
    return SubmissionLookupResult(
        SubmissionLookupStatus.CONFLICT if (is_equivalent is not None and not await is_equivalent(run)) else SubmissionLookupStatus.REPLAY, run
    )


def thread_queue_dispatch_filter() -> ColumnElement[bool]:
    sib = AgentRun.__table__.alias("thread_queue_sibling")
    same_prio = and_(
        or_(
            and_(sib.c.handoff_from_run_id.is_not(None), AgentRun.handoff_from_run_id.is_not(None)),
            and_(sib.c.handoff_from_run_id.is_(None), AgentRun.handoff_from_run_id.is_(None)),
        ),
        or_(sib.c.create_time < AgentRun.create_time, and_(sib.c.create_time == AgentRun.create_time, sib.c.id < AgentRun.id)),
    )
    handoff_beats = and_(sib.c.handoff_from_run_id.is_not(None), AgentRun.handoff_from_run_id.is_(None))
    blocking = exists(
        select(sib.c.id).where(
            sib.c.thread_id == AgentRun.thread_id,
            sib.c.id != AgentRun.id,
            sib.c.is_deleted == 0,
            sib.c.state.not_in(TERMINAL_STATES),
            or_(sib.c.active_thread_id == AgentRun.thread_id, and_(sib.c.state == RunState.QUEUED, or_(handoff_beats, same_prio))),
        )
    )
    return and_(AgentRun.state == RunState.QUEUED, AgentRun.active_thread_id.is_(None), blocking)


async def create_run(
    db: AsyncSession,
    owner_id: int,
    *,
    agent_id: int | None = None,
    model_id: int | None = None,
    session_id: str | None = None,
    parent_run_id: str | None = None,
    trigger_source: str | None = None,
    execution_mode: str = RunExecutionMode.SYNC.value,
    display_name: str | None = None,
    agent_config_version: int | None = None,
    agent_system_prompt: str | None = None,
    agent_temperature: Decimal | None = None,
    agent_max_output_tokens: int | None | EllipsisType = ...,
    agent_thinking_mode: str = ModelThinkingMode.AUTO,
    agent_builtin_capabilities: list[str] | None = None,
    mentioned_agent_ids: list[int] | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
    thread_id: str | None = None,
    request_key: str | None = None,
    input_text: str | None = None,
    annotations: Sequence[dict[str, Any]] | None = None,
    model_timeout_seconds: int | None | EllipsisType = ...,
    tool_timeout_seconds: int | None = None,
    max_queue_wait_seconds: int | None = None,
    require_mcp_approval: bool = False,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    space_id: str | None = None,
    project_id: str | None = None,
    project_instructions: str | None = None,
    triggered_by_user_id: int | None = None,
    credential_actor_id: int | None = None,
    trigger_message_seq: int | None = None,
    handoff_from_run_id: str | None = None,
    handoff_reason: str | None = None,
    trace_id: str | None = None,
    cancel_epoch: int = 0,
    delivery_target_session_id: str | None = None,
    wait_dependency_ids: Sequence[str] | None = None,
    allow_thread_queue: bool = False,
    root_max_total_actions: int | None = None,
    root_max_model_calls: int | None = None,
    root_max_total_tokens: int | None = None,
    root_max_pending_unknown_model_ops: int | None = None,
    initial_event_details: dict[str, Any] | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentRun:
    del root_max_pending_unknown_model_ops
    if owner_id <= 0 or (request_key is not None and (not request_key or len(request_key) > 128)):
        raise ValueError("无效的运行所有者或提交键")
    if (handoff_from_run_id is not None and (not handoff_from_run_id or len(handoff_from_run_id) > 36)) or (
        thread_id is not None and (not thread_id or len(thread_id) > 36)
    ):
        raise ValueError("无效的转交来源运行或检查点线程 ID")
    if space_id is not None and project_id is not None:
        raise ValueError("运行不能同时归属协作空间与个人项目工作区")
    if (
        session_id is not None
        and parent_run_id is None
        and (
            thread_id is None
            or agent_system_prompt is None
            or agent_max_output_tokens is ...
            or (agent_id is not None and (agent_config_version is None or agent_temperature is None))
        )
    ):
        raise ValueError("会话运行缺少配置快照")
    norm_annotations = [dict(item) for item in (annotations or ())]
    if input_text is not None and (len(input_text) > MAX_RUN_INPUT_CHARS or (not input_text.strip() and not norm_annotations)):
        raise ValueError("用户输入为空或超过长度限制")
    agent_thinking_mode, norm_wm = ModelThinkingMode(agent_thinking_mode), AgentWorkspaceMode(workspace_mode).value
    norm_ts = RunTriggerSource(trigger_source or (RunTriggerSource.DELEGATION.value if parent_run_id else RunTriggerSource.USER.value)).value
    norm_em = RunExecutionMode(execution_mode).value
    norm_caps = list(
        dict.fromkeys(
            BuiltinCapability(i).value for i in ([BuiltinCapability.CODE_EXECUTION.value] if agent_builtin_capabilities is None else agent_builtin_capabilities)
        )
    )
    norm_mentions = list(dict.fromkeys(int(i) for i in (mentioned_agent_ids or ()) if int(i) > 0))
    norm_hr, eff = handoff_reason[:512] if handoff_reason else None, run_settings or RunRuntimeSettings()
    model_timeout_seconds = eff.agent_default_model_timeout_seconds if model_timeout_seconds is ... else model_timeout_seconds
    tool_timeout_seconds = eff.agent_default_tool_timeout_seconds if tool_timeout_seconds is None else tool_timeout_seconds
    agent_max_output_tokens = eff.agent_default_max_output_tokens if agent_max_output_tokens is ... else agent_max_output_tokens
    if model_timeout_seconds is not None and not 1 <= model_timeout_seconds <= eff.agent_max_model_timeout_seconds:
        raise ValueError(f"模型生成超时秒数必须在 1 到 {eff.agent_max_model_timeout_seconds} 之间")
    if not 1 <= tool_timeout_seconds <= eff.agent_max_tool_timeout_seconds:
        raise ValueError(f"单次工具执行超时秒数必须在 1 到 {eff.agent_max_tool_timeout_seconds} 之间")
    if max_queue_wait_seconds is not None and not 1 <= max_queue_wait_seconds <= 86400:
        raise ValueError("排队等待秒数必须在 1 到 86400 之间")
    inherited_trace = trace_id
    for src_id, is_ho in ((handoff_from_run_id, True), (parent_run_id, False)):
        if src_id and (
            src := (await db.execute(select(AgentRun.trace_id, AgentRun.project_id, AgentRun.project_instructions).where(AgentRun.id == src_id))).first()
        ):
            inherited_trace = inherited_trace or src[0]
            if space_id is None and project_id is None:
                project_id, project_instructions = src[1], project_instructions if project_instructions is not None else src[2]
            elif is_ho and space_id is None and project_instructions is None and project_id == src[1]:
                project_instructions = src[2]
    if request_key is not None:
        expected_fields = {
            "agent_id": agent_id,
            "model_id": model_id,
            "session_id": session_id,
            "agent_config_version": agent_config_version,
            "agent_system_prompt": agent_system_prompt,
            "project_id": project_id,
            "project_instructions": project_instructions,
            "agent_temperature": agent_temperature,
            "agent_max_output_tokens": agent_max_output_tokens,
            "agent_thinking_mode": agent_thinking_mode,
            "workspace_mode": norm_wm,
            "trigger_source": norm_ts,
            "execution_mode": norm_em,
            "model_timeout_seconds": model_timeout_seconds,
            "tool_timeout_seconds": tool_timeout_seconds,
            "max_queue_wait_seconds": max_queue_wait_seconds,
            "require_mcp_approval": require_mcp_approval,
            "handoff_from_run_id": handoff_from_run_id,
            "handoff_reason": norm_hr,
        }

        async def _eq(ex: AgentRun) -> bool:
            if (
                any(getattr(ex, k) != v for k, v in expected_fields.items())
                or (ex.agent_builtin_capabilities or []) != norm_caps
                or [int(i) for i in (ex.mentioned_agent_ids or ())] != norm_mentions
                or (thread_id is not None and ex.thread_id != thread_id)
            ):
                return False
            if input_text is not None:
                saved_msg = (
                    await db.execute(
                        select(AgentRunMessage.content, AgentRunMessage.annotations).where(
                            AgentRunMessage.run_id == ex.id, AgentRunMessage.role == MessageRole.USER, AgentRunMessage.is_deleted == 0
                        )
                    )
                ).first()
                if (
                    saved_msg is None
                    or saved_msg[0] != input_text
                    or normalize_annotation_inputs(saved_msg[1]) != normalize_annotation_inputs(norm_annotations)
                ):
                    return False
            if initial_event_details is not None:
                saved = await db.scalar(
                    select(AgentRunEvent.details).where(AgentRunEvent.run_id == ex.id, AgentRunEvent.sequence == 1, AgentRunEvent.is_deleted == 0)
                )
                if not isinstance(saved, dict) or any(k not in saved or saved.get(k) != v for k, v in initial_event_details.items()):
                    return False
            return True

        lookup = await lookup_run_by_request_key(db, owner_id=owner_id, request_key=request_key, is_equivalent=_eq)
        if lookup.status in (SubmissionLookupStatus.WITHDRAWN, SubmissionLookupStatus.CONFLICT):
            raise RunConflictError(
                "该提交键对应的运行已撤销，请使用新的幂等键提交" if lookup.status == SubmissionLookupStatus.WITHDRAWN else "同一提交键的运行配置或输入不一致"
            )
        if lookup.status == SubmissionLookupStatus.REPLAY and lookup.run is not None:
            return lookup.run
    if thread_id is not None:
        if session_id is None and await db.scalar(
            select(AgentRun.session_id).where(AgentRun.thread_id == thread_id, AgentRun.session_id.is_not(None)).limit(1)
        ):
            raise RunConflictError("会话线程只能通过会话接口提交")
        if (verdict := await validate_checkpoint_thread_owner(db, owner_id, thread_id, session_id=session_id, agent_id=agent_id, space_id=space_id)) is False:
            raise RunConflictError("会话或检查点线程不可用")
        t_owner = await db.scalar(select(AgentRun.owner_id).where(AgentRun.thread_id == thread_id).limit(1))
        if (t_owner is not None and t_owner != owner_id and verdict is not True) or (t_owner is None and session_id is None and verdict is not True):
            raise RunConflictError("检查点线程不属于当前用户")
        if session_id is not None and await db.scalar(
            select(AgentRun.id).where(AgentRun.thread_id == thread_id, or_(AgentRun.session_id.is_(None), AgentRun.session_id != session_id)).limit(1)
        ):
            raise RunConflictError("检查点线程不属于当前会话")
        if not allow_thread_queue and await db.scalar(
            select(AgentRun.id).where(AgentRun.thread_id == thread_id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1)
        ):
            raise RunConflictError("同一检查点线程已有未结束的运行")
    if root_max_total_actions is not None and (
        isinstance(root_max_total_actions, bool)
        or not isinstance(root_max_total_actions, int)
        or not 1 <= root_max_total_actions <= MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND
    ):
        raise ValueError(f"root_max_total_actions 必须为 None 或位于 [1, {MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND}]")
    is_root, cfg_actions = parent_run_id is None, eff.root_max_total_actions
    eff_actions = root_max_total_actions if root_max_total_actions is not None else cfg_actions
    eff_calls = root_max_model_calls if root_max_model_calls is not None else eff.root_max_model_calls
    eff_tokens = root_max_total_tokens if root_max_total_tokens is not None else eff.root_max_total_tokens
    now = shanghai_now(naive=True)
    run = AgentRun(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=agent_id,
        model_id=model_id,
        thread_id=thread_id or str(uuid4()),
        session_id=session_id,
        parent_run_id=parent_run_id,
        trace_id=inherited_trace or new_trace_id(),
        trigger_source=norm_ts,
        execution_mode=norm_em,
        display_name=display_name[:128] if display_name else None,
        agent_config_version=agent_config_version,
        agent_system_prompt=agent_system_prompt,
        agent_temperature=agent_temperature,
        agent_max_output_tokens=agent_max_output_tokens,
        agent_thinking_mode=agent_thinking_mode,
        agent_builtin_capabilities=norm_caps,
        mentioned_agent_ids=norm_mentions,
        workspace_mode=norm_wm,
        pending_steering_messages=[],
        request_key=request_key,
        model_timeout_seconds=model_timeout_seconds,
        tool_timeout_seconds=tool_timeout_seconds,
        max_queue_wait_seconds=max_queue_wait_seconds,
        queue_expires_at=now + timedelta(seconds=max_queue_wait_seconds) if max_queue_wait_seconds is not None else None,
        create_time=now,
        state=RunState.QUEUED,
        execution_phase=RunExecutionPhase.QUEUED.value,
        version=0,
        model_call_count=0,
        reported_total_tokens=0,
        require_mcp_approval=require_mcp_approval,
        tool_call_count=0,
        automation_id=automation_id,
        automation_approval_policy=automation_approval_policy,
        space_id=space_id,
        project_id=project_id,
        project_instructions=project_instructions,
        triggered_by_user_id=triggered_by_user_id,
        credential_actor_id=credential_actor_id,
        trigger_message_seq=trigger_message_seq,
        handoff_from_run_id=handoff_from_run_id,
        handoff_reason=norm_hr,
        cancel_epoch=max(0, int(cancel_epoch)),
        delivery_target_session_id=delivery_target_session_id or None,
        wait_dependency_ids=[str(d).strip() for d in (wait_dependency_ids or ()) if str(d).strip()],
        root_max_total_actions=int(eff_actions) if (is_root and eff_actions is not None) else None,
        root_max_model_calls=max(1, int(eff_calls)) if (is_root and eff_calls is not None) else None,
        root_max_total_tokens=max(1, int(eff_tokens)) if (is_root and eff_tokens is not None) else None,
    )
    run.active_thread_id = None if allow_thread_queue else run.thread_id
    details = dict(initial_event_details or {})
    if (parent_run_id or handoff_from_run_id) and (parent := current_traceparent()):
        details["traceparent"] = parent
    db.add_all(
        [
            run,
            AgentRunEvent(
                **({"tenant_id": int(run.tenant_id)} if run.tenant_id is not None else {}),
                run_id=run.id,
                sequence=1,
                protocol_version=1,
                event_type=RunEventType.STATE,
                state=RunState.QUEUED,
                details=details or None,
            ),
        ]
    )
    if input_text is not None:
        db.add(AgentRunMessage(run_id=run.id, owner_id=owner_id, role=MessageRole.USER, content=input_text, annotations=norm_annotations))
    await db.flush()
    return run


def is_unstarted_queued_run(run: AgentRun) -> bool:
    return (
        run.state == RunState.QUEUED
        and run.started_at is None
        and run.checkpoint_id is None
        and int(run.lease_epoch or 0) == 0
        and int(run.recovery_attempt or 0) == 0
        and run.handoff_from_run_id is None
    )


async def update_queued_run_input(db: AsyncSession, run_id: str, *, input_text: str, expected_version: int | None = None) -> AgentRun:
    if not input_text or not input_text.strip() or len(input_text) > MAX_RUN_INPUT_CHARS:
        raise ValueError("用户输入为空或超过长度限制")
    conds = [
        AgentRun.id == run_id,
        AgentRun.state == RunState.QUEUED,
        AgentRun.started_at.is_(None),
        AgentRun.checkpoint_id.is_(None),
        AgentRun.lease_epoch == 0,
        AgentRun.recovery_attempt == 0,
        AgentRun.handoff_from_run_id.is_(None),
    ]
    if expected_version is not None:
        conds.append(AgentRun.version == expected_version)
    if (await db.execute(update(AgentRun).where(*conds).values(version=AgentRun.version + 1).execution_options(synchronize_session=False))).rowcount != 1:
        raise (RunNotFoundError("运行不存在") if await db.get(AgentRun, run_id) is None else RunConflictError("运行已被认领或版本已变化，无法修改排队输入"))
    assert (run := await db.get(AgentRun, run_id)) is not None
    await db.refresh(run)
    if (
        user_msg := await db.scalar(
            select(AgentRunMessage)
            .where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.USER, AgentRunMessage.is_deleted == 0)
            .order_by(AgentRunMessage.id.asc())
            .limit(1)
        )
    ) is not None:
        user_msg.content = input_text
    else:
        db.add(AgentRunMessage(run_id=run.id, owner_id=run.owner_id, role=MessageRole.USER, content=input_text))
    await db.flush()
    return run


async def update_queued_run_by_actor(db: AsyncSession, run_id: str, actor_id: int, *, input_text: str, expected_version: int | None = None) -> AgentRun:
    run, decision = await get_accessible_run(db, run_id, actor_id)
    if not decision.can_cancel:
        raise PermissionError(decision.denial_reason or "当前用户无权修改该排队运行")
    updated = await update_queued_run_input(db, run.id, input_text=input_text, expected_version=expected_version)
    for listener in iter_queued_run_updated_listeners():
        await listener(db, updated)
    queue_run_notification(db, updated.id)
    return updated


async def get_owned_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    if (run := await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.owner_id == owner_id))) is None:
        raise RunNotFoundError("运行不存在")
    return run


async def get_accessible_run(db: AsyncSession, run_id: str, actor_id: int) -> tuple[AgentRun, RunAccessDecision]:
    if (run := await db.get(AgentRun, run_id)) is None or run.is_deleted != 0:
        raise RunNotFoundError("运行不存在")
    if run.space_id is not None:
        if (decision := await evaluate_run_access(db, run, actor_id)) is None or not decision.can_read:
            raise RunNotFoundError("运行不存在")
        return run, decision
    if run.owner_id != actor_id:
        raise RunNotFoundError("运行不存在")
    return run, RunAccessDecision(True, True, True, True)


async def expire_queued_runs(db: AsyncSession, *, limit: int = 100) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的排队回收数量")
    now, count = shanghai_now(naive=True), 0
    for run in (
        await db.scalars(
            select(AgentRun)
            .where(AgentRun.state == RunState.QUEUED, AgentRun.queue_expires_at <= now)
            .order_by(AgentRun.queue_expires_at, AgentRun.id)
            .limit(limit)
        )
    ).all():
        try:
            await transition_run_state(db, run, RunState.TIMED_OUT, now=now, failure_code="queue_timeout")
            count += 1
        except RunConflictError:
            continue
    return count


async def pause_for_interrupt(
    db: AsyncSession, run_id: str, attempt: AttemptRef, checkpoint_id: str, *, interrupt_kind: InterruptKind | str | None = None, notify_listeners: bool = True
) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if not checkpoint_id:
        raise ValueError("中断前必须保存检查点")
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    if run.state != RunState.RUNNING:
        raise RunConflictError("当前运行状态不允许发起新中断")
    nk = str(interrupt_kind) if interrupt_kind is not None else None
    return await transition_run_state(
        db,
        run,
        RunState.INTERRUPTED,
        now=shanghai_now(naive=True),
        attempt=attempt,
        checkpoint_id=checkpoint_id,
        notify_listeners=notify_listeners,
        active_interrupt_kind=nk,
    )


async def create_interrupt_request(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    checkpoint_id: str,
    *,
    kind: InterruptKind,
    payload: dict,
    event_details_builder: Callable[[str, dict, str | None], dict] | None = None,
    ttl_seconds: int | None = None,
    resume_at: datetime | str | None = None,
    correlation_key: str | None = None,
) -> RunInterrupt:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器未持有运行租约")
    if (ttl_seconds is not None and ttl_seconds <= 0) or not isinstance(payload, dict):
        raise ValueError("无效的中断到期时长或载荷")
    raw_res = resume_at if resume_at is not None else payload.get("resume_at")
    if raw_res is None or (isinstance(raw_res, str) and not raw_res.strip()):
        res_at = None
    elif isinstance(raw_res, datetime):
        res_at = shanghai_datetime(raw_res, naive=True)
    elif isinstance(raw_res, str):
        try:
            res_at = shanghai_datetime(datetime.fromisoformat(raw_res.strip().replace("Z", "+00:00")), naive=True)
        except ValueError as exc:
            raise ValueError("无效的中断计划恢复时间") from exc
    else:
        raise ValueError("无效的中断计划恢复时间")
    raw_corr = correlation_key if correlation_key is not None else payload.get("correlation_key")
    if raw_corr is not None and (not isinstance(raw_corr, str) or len(raw_corr.strip()) > 128):
        raise ValueError("无效的外部事件关联键")
    corr = raw_corr.strip() or None if isinstance(raw_corr, str) else None
    run = await db.get(AgentRun, run_id)
    if (
        run is None
        or run.state != RunState.RUNNING
        or int(run.tenant_id) != attempt.tenant_id
        or run.worker_id != attempt.worker_id
        or int(run.lease_epoch or 0) != attempt.epoch
        or not attempt.token
        or run.lease_token != attempt.token
    ):
        raise RunConflictError("执行器未持有运行租约")
    now = shanghai_now(naive=True)
    paused = await pause_for_interrupt(db, run_id, attempt, checkpoint_id, interrupt_kind=kind, notify_listeners=False)
    interrupt = RunInterrupt(
        id=str(uuid4()),
        run_id=run_id,
        owner_id=run.owner_id,
        checkpoint_id=checkpoint_id,
        kind=kind,
        payload=payload,
        state=InterruptState.PENDING,
        expires_at=now + timedelta(seconds=ttl_seconds) if ttl_seconds is not None else None,
        resume_at=res_at,
        correlation_key=corr,
    )
    db.add(interrupt)
    await db.flush()
    if (
        ev := await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence == await get_event_seq(db, run_id)))
    ) is not None:
        exp_iso = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
        details = (
            event_details_builder(interrupt.id, payload, exp_iso)
            if event_details_builder
            else {"version": 1, "kind": str(kind), "interrupt_id": interrupt.id, "expires_at": exp_iso}
        )
        if parent := current_traceparent():
            details["traceparent"] = parent
        ev.details = details
    await db.flush()
    for listener in iter_run_state_listeners():
        await listener(db, paused, RunState.INTERRUPTED, now)
    return interrupt


async def expire_interrupts(db: AsyncSession, *, limit: int = 100) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的中断回收数量")
    now, count = shanghai_now(naive=True), 0
    for intr in (
        await db.scalars(
            select(RunInterrupt)
            .where(RunInterrupt.state == InterruptState.PENDING, RunInterrupt.expires_at <= now)
            .order_by(RunInterrupt.expires_at, RunInterrupt.id)
            .limit(limit)
        )
    ).all():
        if (
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.id == intr.id, RunInterrupt.state == InterruptState.PENDING)
                .values(state=InterruptState.EXPIRED)
                .execution_options(synchronize_session=False)
            )
        ).rowcount != 1:
            continue
        if (run := await db.get(AgentRun, intr.run_id)) is not None and run.state == RunState.INTERRUPTED and run.checkpoint_id == intr.checkpoint_id:
            await transition_run_state(db, run, RunState.TIMED_OUT, now=now, failure_code="interrupt_expired")
        count += 1
    return count


async def resume_interrupted_run(db: AsyncSession, run_id: str, *, worker_id: str | None = None, lease_seconds: int | None = None) -> AgentRun:
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.checkpoint_id == run.checkpoint_id))
    if run.state != RunState.INTERRUPTED or intr is None or intr.state != InterruptState.RESOLVED:
        raise RunConflictError("中断尚未处置")
    if run.active_interrupt_kind and run.active_interrupt_kind != intr.kind:
        raise RunConflictError("运行等待原因与中断记录不一致")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    resumed = await transition_run_state(db, run, RunState.RUNNING, now=await db_shanghai_now(db), worker_id=worker_id, lease_seconds=lease_seconds)
    if (
        intr.ag_ui_run_id
        and (ev := await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence == await get_event_seq(db, run_id))))
        is not None
    ):
        ev.details = {"protocol_run_id": intr.ag_ui_run_id}
        await db.flush()
    return resumed


async def cancel_deleted_agent_runs(db: AsyncSession, agent_id: int) -> None:
    for rid, roid in (
        await db.execute(select(AgentRun.id, AgentRun.owner_id).where(AgentRun.agent_id == agent_id, AgentRun.state.not_in(TERMINAL_STATES)))
    ).all():
        await request_cancel(db, rid, roid)


async def request_cancel_by_system(db: AsyncSession, run_id: str, *, cancel_grace_seconds: int | None = None) -> AgentRun:
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    return (
        await cancel_single_run_cas(
            db,
            run,
            now=await db_shanghai_now(db),
            cancel_grace_seconds=cancel_grace_seconds if cancel_grace_seconds is not None else WorkerSettings().cancel_grace_seconds,
        )
    )[0]


async def request_cancel(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    run, decision = await get_accessible_run(db, run_id, owner_id)
    if not decision.can_cancel:
        raise PermissionError(decision.denial_reason or "当前用户无权取消该运行")
    if is_unstarted_queued_run(run):
        return (
            await cancel_single_run_cas(db, run, now=await db_shanghai_now(db), cancel_grace_seconds=WorkerSettings().cancel_grace_seconds, actor_id=owner_id)
        )[0]
    if (
        run.parent_run_id is None
        and run.session_id is not None
        and await invoke_session_supervision_cancel_hooks(db, run.session_id, actor_id=owner_id, trigger_run_id=run.id) > 0
    ):
        await db.refresh(run)
        if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
            return run
    return await request_cancel_by_system(db, run.id)


async def acknowledge_cancel(db: AsyncSession, run_id: str, attempt: AttemptRef) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if (run := await db.get(AgentRun, run_id)) is None:
        raise RunNotFoundError("运行不存在")
    return await transition_run_state(db, run, RunState.CANCELLED, now=await db_shanghai_now(db), attempt=attempt)


async def enqueue_run_steering(
    db: AsyncSession, run_id: str, owner_id: int, content: str, *, sender_name: str | None = None, priority: Literal["asap", "when_idle"] = "asap"
) -> tuple[AgentRun, dict[str, object]]:
    cleaned = content.strip() if isinstance(content, str) else ""
    if not cleaned or len(cleaned) > MAX_RUN_INPUT_CHARS or priority not in ("asap", "when_idle"):
        raise ValueError(f"引导消息无效（长度 1~{MAX_RUN_INPUT_CHARS}，优先级 asap/when_idle）")
    run, decision = await get_accessible_run(db, run_id, owner_id)
    if not decision.can_steer:
        raise PermissionError(decision.denial_reason or "当前用户无权向该运行追加引导指令")
    entry: dict[str, object] = {
        "id": str(uuid4()),
        "content": cleaned,
        "priority": priority,
        "created_at": shanghai_now().isoformat(),
        "sender_user_id": owner_id,
        **({"sender_name": sender_name[:128]} if sender_name else {}),
    }
    for _ in range(5):
        if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
            raise RunConflictError("运行已结束或正在取消，无法追加引导指令")
        if (
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == run.id, AgentRun.version == run.version, AgentRun.state == run.state)
                .values(pending_steering_messages=[*list(run.pending_steering_messages or ()), entry], version=run.version + 1)
                .execution_options(synchronize_session=False)
            )
        ).rowcount == 1:
            await db.refresh(run)
            seq = await allocate_event_sequences(db, run.id, 1)
            details: dict[str, object] = {
                "version": 1,
                "action": "enqueue",
                "steering_id": entry["id"],
                "priority": priority,
                "char_count": len(cleaned),
                "created_at": entry["created_at"],
                "sender_user_id": owner_id,
                **({"sender_name": sender_name[:128]} if sender_name else {}),
            }
            db.add(
                AgentRunEvent(
                    tenant_id=int(run.tenant_id),
                    run_id=run.id,
                    sequence=seq,
                    protocol_version=1,
                    event_type=RunEventType.USER_STEERING,
                    state=run.state,
                    content=cleaned,
                    details=details,
                )
            )
            await db.flush()
            queue_run_notification(db, run.id)
            return run, entry
        await db.refresh(run)
    raise RunConflictError("运行状态持续变化，追加引导指令失败")


async def peek_run_steering(db: AsyncSession, run_id: str, attempt: AttemptRef) -> list[dict]:
    raw = (
        await db.scalar(select(AgentRun.pending_steering_messages).where(*attempt_where_clauses(attempt), AgentRun.state == RunState.RUNNING))
        if attempt.run_id == run_id
        else None
    )
    return [
        {**i, "priority": "when_idle" if i.get("priority") == "when_idle" else "asap"}
        for i in (raw or ())
        if isinstance(i, dict) and isinstance(i.get("id"), str) and isinstance(i.get("content"), str)
    ]


async def bind_terminal_closed_checkpoint(db: AsyncSession, run: AgentRun, checkpoint_id: str) -> bool:
    if not checkpoint_id:
        raise ValueError("闭合检查点 ID 不能为空")
    if (
        int(
            (
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == run.id, AgentRun.tenant_id == int(run.tenant_id), AgentRun.state.in_(TERMINAL_STATES), AgentRun.is_deleted == 0)
                    .values(checkpoint_id=checkpoint_id)
                    .execution_options(synchronize_session=False)
                )
            ).rowcount
            or 0
        )
        != 1
    ):
        return False
    run.checkpoint_id = checkpoint_id
    return True
