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

from app.core.concurrency import (
    ACTION_LIMIT_SOURCE_EXPLICIT,
    ACTION_LIMIT_SOURCE_UNLIMITED,
    RootUsageBudgetTracker,
)
from app.core.settings import MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND
from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunEventType,
    RunExecutionMode,
    RunExecutionPhase,
    RunState,
    RunTriggerSource,
)
from app.core.enums.tool import BuiltinCapability
from app.core.settings import RunRuntimeSettings, WorkerSettings
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, RunInterrupt
from app.services.runtime.attempts import (
    ALLOWED_TRANSITIONS as ALLOWED_TRANSITIONS,
    DRAIN_REQUEUE_REASON as DRAIN_REQUEUE_REASON,
    FAILOVER_REQUEUE_REASON as FAILOVER_REQUEUE_REASON,
    MAX_DRAIN_REQUEUE_COUNT as MAX_DRAIN_REQUEUE_COUNT,
    TERMINAL_STATES as TERMINAL_STATES,
    AttemptRef as AttemptRef,
    PostCommitSignals as PostCommitSignals,
    interrupt_kind_to_execution_phase,
    allocate_event_sequences as allocate_event_sequences,
    attempt_from_run as attempt_from_run,
    attempt_where_clauses as attempt_where_clauses,
    clear_post_commit_signals as clear_post_commit_signals,
    db_shanghai_now as db_shanghai_now,
    decode_step_cursor as decode_step_cursor,
    drain_run_notifications as drain_run_notifications,
    flush_post_commit_signals as flush_post_commit_signals,
    get_event_seq as get_event_seq,
    get_event_seqs as get_event_seqs,
    mint_lease_token as mint_lease_token,
    pop_post_commit_signals as pop_post_commit_signals,
    queue_blackboard_revision as queue_blackboard_revision,
    queue_run_cancel_signal as queue_run_cancel_signal,
    queue_run_notification as queue_run_notification,
    queue_worker_wakeup as queue_worker_wakeup,
    transition_run_state as transition_run_state,
)
from app.services.runtime.contracts import (
    STEP_CURSOR_VERSION as STEP_CURSOR_VERSION,
    CursorPhase as CursorPhase,
    LeaseMonitorError as LeaseMonitorError,
    RootBudgetExceededError as RootBudgetExceededError,
    RunAccessDecision,
    RunConflictError as RunConflictError,
    RunNotFoundError as RunNotFoundError,
    StepCursor as StepCursor,
    UnsupportedCursorVersionError as UnsupportedCursorVersionError,
    evaluate_run_access,
    invoke_session_supervision_cancel_hooks,
    iter_queued_run_updated_listeners,
    iter_run_claim_guards,
    iter_run_state_listeners,
    new_trace_id,
    validate_checkpoint_thread_owner,
)


class SubmissionLookupStatus(StrEnum):
    """按请求幂等键查找既有运行时的统一判定结果。"""

    NEW = "new"
    REPLAY = "replay"
    WITHDRAWN = "withdrawn"
    CONFLICT = "conflict"


@dataclass(frozen=True, slots=True)
class SubmissionLookupResult:
    status: SubmissionLookupStatus
    run: AgentRun | None = None


async def lookup_run_by_request_key(
    db: AsyncSession,
    *,
    owner_id: int,
    request_key: str,
    is_equivalent: Callable[[AgentRun], Awaitable[bool]] | None = None,
) -> SubmissionLookupResult:
    """在当前租户与所有者范围内按请求幂等键查询运行，统一区分新请求、活跃重放、已撤销与参数冲突。"""
    run = await db.scalar(select(AgentRun).where(AgentRun.owner_id == owner_id, AgentRun.request_key == request_key))
    if run is None:
        return SubmissionLookupResult(SubmissionLookupStatus.NEW)
    if run.is_deleted != 0:
        return SubmissionLookupResult(SubmissionLookupStatus.WITHDRAWN, run)
    if is_equivalent is not None and not await is_equivalent(run):
        return SubmissionLookupResult(SubmissionLookupStatus.CONFLICT, run)
    return SubmissionLookupResult(SubmissionLookupStatus.REPLAY, run)


def thread_queue_dispatch_filter() -> ColumnElement[bool]:
    """全局同线程串行门控：在途运行始终阻塞后续排队；同线程内受控转交（handoff）续接优先于普通排队，同优先级按 FIFO。"""
    sib = AgentRun.__table__.alias("thread_queue_sibling")
    same_priority_earlier = and_(
        or_(
            and_(sib.c.handoff_from_run_id.is_not(None), AgentRun.handoff_from_run_id.is_not(None)),
            and_(sib.c.handoff_from_run_id.is_(None), AgentRun.handoff_from_run_id.is_(None)),
        ),
        or_(
            sib.c.create_time < AgentRun.create_time,
            and_(sib.c.create_time == AgentRun.create_time, sib.c.id < AgentRun.id),
        ),
    )
    handoff_beats_normal = and_(
        sib.c.handoff_from_run_id.is_not(None),
        AgentRun.handoff_from_run_id.is_(None),
    )
    blocking = exists(
        select(sib.c.id).where(
            sib.c.thread_id == AgentRun.thread_id,
            sib.c.id != AgentRun.id,
            sib.c.is_deleted == 0,
            sib.c.state.not_in(TERMINAL_STATES),
            or_(
                sib.c.active_thread_id == AgentRun.thread_id,
                and_(
                    sib.c.state == RunState.QUEUED,
                    or_(handoff_beats_normal, same_priority_earlier),
                ),
            ),
        )
    )
    return and_(
        AgentRun.state == RunState.QUEUED,
        AgentRun.active_thread_id.is_(None),
        blocking,
    )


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
    if owner_id <= 0 or request_key is not None and (not request_key or len(request_key) > 128):
        raise ValueError("无效的运行所有者或提交键")
    if handoff_from_run_id is not None and (not handoff_from_run_id or len(handoff_from_run_id) > 36):
        raise ValueError("无效的转交来源运行 ID")
    if space_id is not None and project_id is not None:
        raise ValueError("运行不能同时归属协作空间与个人项目工作区")
    if thread_id is not None and (not thread_id or len(thread_id) > 36):
        raise ValueError("无效的检查点线程 ID")
    if session_id is not None and parent_run_id is None:
        if thread_id is None or agent_system_prompt is None or agent_max_output_tokens is ...:
            raise ValueError("会话运行缺少配置快照")
        if agent_id is not None and (agent_config_version is None or agent_temperature is None):
            raise ValueError("会话运行缺少智能体配置快照")
    if input_text is not None and (not input_text.strip() or len(input_text) > MAX_RUN_INPUT_CHARS):
        raise ValueError("用户输入为空或超过长度限制")
    agent_thinking_mode = ModelThinkingMode(agent_thinking_mode)
    normalized_workspace_mode = AgentWorkspaceMode(workspace_mode).value
    normalized_trigger_source = RunTriggerSource(
        trigger_source if trigger_source is not None else (RunTriggerSource.DELEGATION.value if parent_run_id is not None else RunTriggerSource.USER.value)
    ).value
    normalized_execution_mode = RunExecutionMode(execution_mode).value
    raw_capabilities = [BuiltinCapability.CODE_EXECUTION.value] if agent_builtin_capabilities is None else agent_builtin_capabilities
    normalized_capabilities = list(dict.fromkeys(BuiltinCapability(item).value for item in raw_capabilities))
    normalized_mentions = list(dict.fromkeys(int(item) for item in (mentioned_agent_ids or ()) if int(item) > 0))
    normalized_handoff_reason = handoff_reason[:512] if handoff_reason else None
    inherited_trace_id: str | None = trace_id
    if handoff_from_run_id is not None:
        source_row = (
            await db.execute(select(AgentRun.trace_id, AgentRun.project_id, AgentRun.project_instructions).where(AgentRun.id == handoff_from_run_id))
        ).first()
        if source_row is not None:
            if not inherited_trace_id:
                inherited_trace_id = source_row[0]
            if space_id is None:
                if project_id is None:
                    project_id = source_row[1]
                    if project_instructions is None:
                        project_instructions = source_row[2]
                elif project_instructions is None and project_id == source_row[1]:
                    project_instructions = source_row[2]
    effective_run_settings = run_settings or RunRuntimeSettings()
    if model_timeout_seconds is ...:
        model_timeout_seconds = effective_run_settings.agent_default_model_timeout_seconds
    tool_timeout_seconds = effective_run_settings.agent_default_tool_timeout_seconds if tool_timeout_seconds is None else tool_timeout_seconds
    if model_timeout_seconds is not None and not 1 <= model_timeout_seconds <= effective_run_settings.agent_max_model_timeout_seconds:
        raise ValueError(f"模型生成超时秒数必须在 1 到 {effective_run_settings.agent_max_model_timeout_seconds} 之间")
    if not 1 <= tool_timeout_seconds <= effective_run_settings.agent_max_tool_timeout_seconds:
        raise ValueError(f"单次工具执行超时秒数必须在 1 到 {effective_run_settings.agent_max_tool_timeout_seconds} 之间")
    if agent_max_output_tokens is ...:
        agent_max_output_tokens = effective_run_settings.agent_default_max_output_tokens
    if max_queue_wait_seconds is not None and not 1 <= max_queue_wait_seconds <= 86400:
        raise ValueError("排队等待秒数必须在 1 到 86400 之间")
    if request_key is not None:

        async def _matches_create_run(existing: AgentRun) -> bool:
            if (
                existing.agent_id != agent_id
                or existing.model_id != model_id
                or existing.session_id != session_id
                or existing.agent_config_version != agent_config_version
                or existing.agent_system_prompt != agent_system_prompt
                or existing.project_id != project_id
                or existing.project_instructions != project_instructions
                or existing.agent_temperature != agent_temperature
                or existing.agent_max_output_tokens != agent_max_output_tokens
                or existing.agent_thinking_mode != agent_thinking_mode
                or (existing.agent_builtin_capabilities or []) != normalized_capabilities
                or [int(item) for item in (existing.mentioned_agent_ids or ())] != normalized_mentions
                or existing.workspace_mode != normalized_workspace_mode
                or existing.trigger_source != normalized_trigger_source
                or existing.execution_mode != normalized_execution_mode
                or existing.model_timeout_seconds != model_timeout_seconds
                or existing.tool_timeout_seconds != tool_timeout_seconds
                or existing.max_queue_wait_seconds != max_queue_wait_seconds
                or existing.require_mcp_approval != require_mcp_approval
                or existing.handoff_from_run_id != handoff_from_run_id
                or existing.handoff_reason != normalized_handoff_reason
                or thread_id is not None
                and existing.thread_id != thread_id
            ):
                return False
            if input_text is not None:
                saved_input = await db.scalar(
                    select(AgentRunMessage.content).where(
                        AgentRunMessage.run_id == existing.id,
                        AgentRunMessage.role == MessageRole.USER,
                        AgentRunMessage.is_deleted == 0,
                    ),
                )
                if saved_input != input_text:
                    return False
            if initial_event_details is not None:
                saved_details = await db.scalar(
                    select(AgentRunEvent.details).where(
                        AgentRunEvent.run_id == existing.id,
                        AgentRunEvent.sequence == 1,
                        AgentRunEvent.is_deleted == 0,
                    ),
                )
                if not isinstance(saved_details, dict):
                    return False
                for detail_key, expected_val in initial_event_details.items():
                    if detail_key not in saved_details or saved_details.get(detail_key) != expected_val:
                        return False
            return True

        lookup = await lookup_run_by_request_key(db, owner_id=owner_id, request_key=request_key, is_equivalent=_matches_create_run)
        if lookup.status == SubmissionLookupStatus.WITHDRAWN:
            raise RunConflictError("该提交键对应的运行已撤销，请使用新的幂等键提交")
        if lookup.status == SubmissionLookupStatus.CONFLICT:
            raise RunConflictError("同一提交键的运行配置或输入不一致")
        if lookup.status == SubmissionLookupStatus.REPLAY and lookup.run is not None:
            return lookup.run
    if thread_id is not None:
        historical_session = await db.scalar(select(AgentRun.session_id).where(AgentRun.thread_id == thread_id, AgentRun.session_id.is_not(None)).limit(1))
        if session_id is None and historical_session is not None:
            raise RunConflictError("会话线程只能通过会话接口提交")
        owner_verdict = await validate_checkpoint_thread_owner(
            db,
            owner_id,
            thread_id,
            session_id=session_id,
            agent_id=agent_id,
            space_id=space_id,
        )
        if owner_verdict is False:
            raise RunConflictError("会话或检查点线程不可用")
        thread_owner = await db.scalar(select(AgentRun.owner_id).where(AgentRun.thread_id == thread_id).limit(1))
        if thread_owner is not None and thread_owner != owner_id and owner_verdict is not True:
            raise RunConflictError("检查点线程不属于当前用户")
        if thread_owner is None and session_id is None and owner_verdict is not True:
            raise RunConflictError("检查点线程不属于当前用户")
        if session_id is not None:
            other_run = await db.scalar(
                select(AgentRun.id).where(AgentRun.thread_id == thread_id, or_(AgentRun.session_id.is_(None), AgentRun.session_id != session_id)).limit(1),
            )
            if other_run is not None:
                raise RunConflictError("检查点线程不属于当前会话")
        if not allow_thread_queue:
            existing_active_run = await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == thread_id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
            if existing_active_run is not None:
                raise RunConflictError("同一检查点线程已有未结束的运行")
    now = shanghai_now(naive=True)
    resolved_trace_id: str | None = inherited_trace_id
    if parent_run_id is not None:
        parent_row = (
            await db.execute(select(AgentRun.trace_id, AgentRun.project_id, AgentRun.project_instructions).where(AgentRun.id == parent_run_id))
        ).first()
        if parent_row is not None:
            if not resolved_trace_id:
                resolved_trace_id = parent_row[0]
            if project_id is None and space_id is None:
                project_id = parent_row[1]
                if project_instructions is None:
                    project_instructions = parent_row[2]
    if not resolved_trace_id:
        resolved_trace_id = new_trace_id()
    if root_max_total_actions is not None and (
        isinstance(root_max_total_actions, bool)
        or not isinstance(root_max_total_actions, int)
        or not (1 <= root_max_total_actions <= MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND)
    ):
        raise ValueError(
            f"root_max_total_actions 必须为 None 或位于 [1, {MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND}] 范围内的正整数"
        )
    if root_max_total_actions is not None:
        eff_root_actions: int | None = int(root_max_total_actions)
    elif effective_run_settings.root_max_total_actions is not None:
        eff_root_actions = int(effective_run_settings.root_max_total_actions)
    elif effective_run_settings.default_root_max_total_actions is not None:
        eff_root_actions = int(effective_run_settings.default_root_max_total_actions)
    else:
        eff_root_actions = None
    eff_root_model_calls = (
        root_max_model_calls if root_max_model_calls is not None else effective_run_settings.root_max_model_calls
    )
    eff_root_tokens = (
        root_max_total_tokens if root_max_total_tokens is not None else effective_run_settings.root_max_total_tokens
    )
    eff_root_max_pending_unknown = (
        max(1, int(root_max_pending_unknown_model_ops))
        if root_max_pending_unknown_model_ops is not None
        else max(1, int(effective_run_settings.max_pending_unknown_model_ops))
    )
    initial_root_budget_state: dict[str, Any] | None = None
    if parent_run_id is None:
        initial_root_budget_state = RootUsageBudgetTracker(
            max_total_actions=eff_root_actions,
            max_total_actions_source=(
                ACTION_LIMIT_SOURCE_EXPLICIT
                if eff_root_actions is not None
                else ACTION_LIMIT_SOURCE_UNLIMITED
            ),
            max_model_calls=max(1, int(eff_root_model_calls)) if eff_root_model_calls is not None else None,
            max_total_tokens=max(1, int(eff_root_tokens)) if eff_root_tokens is not None else None,
            max_pending_unknown_model_ops=eff_root_max_pending_unknown,
        ).to_dict()
    run = AgentRun(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=agent_id,
        model_id=model_id,
        thread_id=thread_id or str(uuid4()),
        session_id=session_id,
        parent_run_id=parent_run_id,
        trace_id=resolved_trace_id,
        trigger_source=normalized_trigger_source,
        execution_mode=normalized_execution_mode,
        display_name=display_name[:128] if display_name else None,
        agent_config_version=agent_config_version,
        agent_system_prompt=agent_system_prompt,
        agent_temperature=agent_temperature,
        agent_max_output_tokens=agent_max_output_tokens,
        agent_thinking_mode=agent_thinking_mode,
        agent_builtin_capabilities=normalized_capabilities,
        mentioned_agent_ids=normalized_mentions,
        workspace_mode=normalized_workspace_mode,
        pending_steering_messages=[],
        request_key=request_key,
        model_timeout_seconds=model_timeout_seconds,
        tool_timeout_seconds=tool_timeout_seconds,
        max_queue_wait_seconds=max_queue_wait_seconds,
        queue_expires_at=now + timedelta(seconds=max_queue_wait_seconds) if max_queue_wait_seconds is not None else None,
        create_time=now,
        state=RunState.QUEUED,
        execution_phase=RunExecutionPhase.QUEUED.value,
        active_interrupt_kind=None,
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
        handoff_reason=normalized_handoff_reason,
        cancel_epoch=max(0, int(cancel_epoch)),
        delivery_target_session_id=(delivery_target_session_id or None),
        wait_dependency_ids=[str(dep).strip() for dep in (wait_dependency_ids or ()) if str(dep).strip()],
        root_budget_state=initial_root_budget_state,
    )
    run.active_thread_id = None if allow_thread_queue else run.thread_id
    db.add(run)
    db.add(AgentRunEventSequence(run_id=run.id, latest_seq=1))
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=1,
            protocol_version=1,
            event_type=RunEventType.STATE,
            state=RunState.QUEUED,
            details=(dict(initial_event_details) if initial_event_details is not None else None),
        )
    )
    if input_text is not None:
        db.add(AgentRunMessage(run_id=run.id, owner_id=owner_id, role=MessageRole.USER, content=input_text))
    await db.flush()
    return run


def is_unstarted_queued_run(run: AgentRun) -> bool:
    """判定运行是否仍为从未启动执行的纯排队请求（区别于优雅排空或失联接管后暂回 QUEUED 的已启动运行）。"""
    return (
        run.state == RunState.QUEUED
        and run.started_at is None
        and run.checkpoint_id is None
        and int(run.lease_epoch or 0) == 0
        and int(run.recovery_attempt or 0) == 0
        and run.handoff_from_run_id is None
    )


async def update_queued_run_input(
    db: AsyncSession,
    run_id: str,
    *,
    input_text: str,
    expected_version: int | None = None,
) -> AgentRun:
    """原子更新未启动排队中（QUEUED）运行的用户输入（CAS 版本号递增）；若已启动、已被认领或版本变化则抛出 RunConflictError。"""
    if not input_text or not input_text.strip() or len(input_text) > MAX_RUN_INPUT_CHARS:
        raise ValueError("用户输入为空或超过长度限制")
    conditions = [
        AgentRun.id == run_id,
        AgentRun.state == RunState.QUEUED,
        AgentRun.started_at.is_(None),
        AgentRun.checkpoint_id.is_(None),
        AgentRun.lease_epoch == 0,
        AgentRun.recovery_attempt == 0,
        AgentRun.handoff_from_run_id.is_(None),
    ]
    if expected_version is not None:
        conditions.append(AgentRun.version == expected_version)
    result = await db.execute(update(AgentRun).where(*conditions).values(version=AgentRun.version + 1).execution_options(synchronize_session=False))
    if result.rowcount != 1:
        existing = await db.get(AgentRun, run_id)
        if existing is None:
            raise RunNotFoundError("运行不存在")
        raise RunConflictError("运行已被认领或版本已变化，无法修改排队输入")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    await db.refresh(run)
    user_msg = await db.scalar(
        select(AgentRunMessage)
        .where(
            AgentRunMessage.run_id == run_id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.is_deleted == 0,
        )
        .order_by(AgentRunMessage.id.asc())
        .limit(1)
    )
    if user_msg is not None:
        user_msg.content = input_text
    else:
        db.add(AgentRunMessage(run_id=run.id, owner_id=run.owner_id, role=MessageRole.USER, content=input_text))
    await db.flush()
    return run


async def update_queued_run_by_actor(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    input_text: str,
    expected_version: int | None = None,
) -> AgentRun:
    """统一排队改单入口：校验操作人权限，原子更新排队用户输入并通知监听器与事件流。"""
    run, decision = await get_accessible_run(db, run_id, actor_id)
    if not decision.can_cancel:
        raise PermissionError(decision.denial_reason or "当前用户无权修改该排队运行")
    updated = await update_queued_run_input(
        db,
        run.id,
        input_text=input_text,
        expected_version=expected_version,
    )
    for listener in iter_queued_run_updated_listeners():
        await listener(db, updated)
    queue_run_notification(db, updated.id)
    return updated


async def get_owned_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.owner_id == owner_id))
    if run is None:
        raise RunNotFoundError("运行不存在")
    return run


async def get_accessible_run(db: AsyncSession, run_id: str, actor_id: int) -> tuple[AgentRun, RunAccessDecision]:
    """统一读取运行与当前操作人权限：个人运行校验 owner_id，协作空间运行交由注册策略校验。"""
    run = await db.get(AgentRun, run_id)
    if run is None or run.is_deleted != 0:
        raise RunNotFoundError("运行不存在")
    if run.space_id is not None:
        decision = await evaluate_run_access(db, run, actor_id)
        if decision is None or not decision.can_read:
            raise RunNotFoundError("运行不存在")
        return run, decision
    if run.owner_id != actor_id:
        raise RunNotFoundError("运行不存在")
    return run, RunAccessDecision(can_read=True, can_steer=True, can_cancel=True, can_approve=True)


async def get_owned_messages(db: AsyncSession, run_id: str, owner_id: int) -> list[AgentRunMessage]:
    await get_owned_run(db, run_id, owner_id)
    statement = select(AgentRunMessage).where(AgentRunMessage.run_id == run_id).order_by(AgentRunMessage.id)
    return list((await db.scalars(statement)).all())


async def cancel_queued_run(db: AsyncSession, run: AgentRun, *, now: datetime, failure_code: str) -> AgentRun:
    return await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code=failure_code)


async def expire_queued_runs(db: AsyncSession, *, limit: int = 100) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的排队回收数量")
    now = shanghai_now(naive=True)
    statement = (
        select(AgentRun)
        .where(AgentRun.state == RunState.QUEUED, AgentRun.queue_expires_at <= now)
        .order_by(AgentRun.queue_expires_at, AgentRun.id)
        .limit(limit)
    )
    count = 0
    for run in (await db.scalars(statement)).all():
        try:
            await transition_run_state(db, run, RunState.TIMED_OUT, now=now, failure_code="queue_timeout")
        except RunConflictError:
            continue
        count += 1
    return count


async def pause_for_interrupt(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    checkpoint_id: str,
    *,
    interrupt_kind: InterruptKind | str | None = None,
    notify_listeners: bool = True,
) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if not checkpoint_id:
        raise ValueError("中断前必须保存检查点")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if run.state != RunState.RUNNING:
        raise RunConflictError("当前运行状态不允许发起新中断")
    normalized_kind = str(interrupt_kind) if interrupt_kind is not None else None
    return await transition_run_state(
        db,
        run,
        RunState.INTERRUPTED,
        now=shanghai_now(naive=True),
        attempt=attempt,
        checkpoint_id=checkpoint_id,
        notify_listeners=notify_listeners,
        execution_phase=interrupt_kind_to_execution_phase(normalized_kind),
        active_interrupt_kind=normalized_kind,
    )


def _normalize_interrupt_resume_at(raw: Any) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return shanghai_datetime(raw, naive=True)
    if isinstance(raw, str):
        cleaned = raw.strip()
        if not cleaned:
            return None
        try:
            parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("无效的中断计划恢复时间") from exc
        return shanghai_datetime(parsed, naive=True)
    raise ValueError("无效的中断计划恢复时间")


def _normalize_interrupt_correlation_key(raw: Any) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError("无效的外部事件关联键")
    cleaned = raw.strip()
    if not cleaned:
        return None
    if len(cleaned) > 128:
        raise ValueError("外部事件关联键长度不能超过 128 字符")
    return cleaned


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
    if ttl_seconds is not None and ttl_seconds <= 0:
        raise ValueError("无效的中断到期时长")
    if not isinstance(payload, dict):
        raise ValueError("无效的中断载荷")
    resolved_resume_at = _normalize_interrupt_resume_at(resume_at if resume_at is not None else payload.get("resume_at"))
    resolved_correlation_key = _normalize_interrupt_correlation_key(correlation_key if correlation_key is not None else payload.get("correlation_key"))
    run = await db.get(AgentRun, run_id)
    if run is None or run.state != RunState.RUNNING:
        raise RunConflictError("执行器未持有运行租约")
    if (
        int(run.tenant_id) != attempt.tenant_id
        or run.id != attempt.run_id
        or run.worker_id != attempt.worker_id
        or int(run.lease_epoch or 0) != attempt.epoch
        or not attempt.token
        or run.lease_token != attempt.token
    ):
        raise RunConflictError("执行器未持有运行租约")
    now = shanghai_now(naive=True)
    paused = await pause_for_interrupt(
        db,
        run_id,
        attempt,
        checkpoint_id,
        interrupt_kind=kind,
        notify_listeners=False,
    )
    interrupt = RunInterrupt(
        id=str(uuid4()),
        run_id=run_id,
        owner_id=run.owner_id,
        checkpoint_id=checkpoint_id,
        kind=kind,
        payload=payload,
        state=InterruptState.PENDING,
        expires_at=now + timedelta(seconds=ttl_seconds) if ttl_seconds is not None else None,
        resume_at=resolved_resume_at,
        correlation_key=resolved_correlation_key,
    )
    db.add(interrupt)
    await db.flush()
    latest_seq = await get_event_seq(db, run_id)
    state_event = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence == latest_seq))
    expires_iso = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
    if state_event is not None:
        state_event.details = (
            event_details_builder(interrupt.id, payload, expires_iso)
            if event_details_builder is not None
            else {
                "version": 1,
                "kind": str(kind),
                "interrupt_id": interrupt.id,
                "expires_at": expires_iso,
            }
        )
    await db.flush()
    for listener in iter_run_state_listeners():
        await listener(db, paused, RunState.INTERRUPTED, now)
    return interrupt


async def get_owned_interrupt(db: AsyncSession, run_id: str, owner_id: int) -> RunInterrupt:
    await get_owned_run(db, run_id, owner_id)
    statement = select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.owner_id == owner_id)
    interrupt = await db.scalar(statement.order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc()).limit(1))
    if interrupt is None:
        raise RunNotFoundError("中断请求不存在")
    return interrupt


async def expire_interrupts(db: AsyncSession, *, limit: int = 100) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的中断回收数量")
    now = shanghai_now(naive=True)
    statement = (
        select(RunInterrupt)
        .where(RunInterrupt.state == InterruptState.PENDING, RunInterrupt.expires_at <= now)
        .order_by(RunInterrupt.expires_at, RunInterrupt.id)
        .limit(limit)
    )
    count = 0
    for interrupt in (await db.scalars(statement)).all():
        result = await db.execute(
            update(RunInterrupt)
            .where(RunInterrupt.id == interrupt.id, RunInterrupt.state == InterruptState.PENDING)
            .values(state=InterruptState.EXPIRED)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            continue
        run = await db.get(AgentRun, interrupt.run_id)
        if run is not None and run.state == RunState.INTERRUPTED and run.checkpoint_id == interrupt.checkpoint_id:
            await transition_run_state(db, run, RunState.TIMED_OUT, now=now, failure_code="interrupt_expired")
        count += 1
    return count


async def resume_interrupted_run(
    db: AsyncSession,
    run_id: str,
    *,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
) -> AgentRun:
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    interrupt = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.checkpoint_id == run.checkpoint_id))
    if interrupt is None or interrupt.state != InterruptState.RESOLVED:
        raise RunConflictError("中断尚未处置")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    now = await db_shanghai_now(db)
    resumed = await transition_run_state(
        db,
        run,
        RunState.RUNNING,
        now=now,
        worker_id=worker_id,
        lease_seconds=lease_seconds,
    )
    if interrupt.ag_ui_run_id:
        latest_seq = await get_event_seq(db, run_id)
        state_event = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence == latest_seq))
        if state_event is not None:
            state_event.details = {
                "protocol_run_id": interrupt.ag_ui_run_id,
            }
        await db.flush()
    return resumed


async def request_cancel_by_system(
    db: AsyncSession,
    run_id: str,
    *,
    cancel_grace_seconds: int | None = None,
) -> AgentRun:
    """系统级强制取消入口（用于撤权/退群/解散空间等后台级联取消，不受交互角色门禁限制）。"""
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    for _ in range(5):
        if run.state in TERMINAL_STATES:
            return run
        if run.state == RunState.CANCEL_REQUESTED:
            if run.cancel_deadline_at is None:
                effective_grace = cancel_grace_seconds if cancel_grace_seconds is not None else WorkerSettings().cancel_grace_seconds
                now = await db_shanghai_now(db)
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == run.id, AgentRun.state == RunState.CANCEL_REQUESTED)
                    .values(cancel_deadline_at=now + timedelta(seconds=effective_grace))
                    .execution_options(synchronize_session=False)
                )
                await db.refresh(run)
            queue_run_cancel_signal(db, run.id)
            return run
        if run.state == RunState.INTERRUPTED:
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.PENDING)
                .values(state=InterruptState.CANCELLED)
                .execution_options(synchronize_session=False),
            )
        state = RunState.CANCEL_REQUESTED if run.state == RunState.RUNNING else RunState.CANCELLED
        now = await db_shanghai_now(db)
        try:
            updated = await transition_run_state(
                db,
                run,
                state,
                now=now,
                cancel_grace_seconds=cancel_grace_seconds,
            )
            if updated.state == RunState.CANCEL_REQUESTED:
                queue_run_cancel_signal(db, updated.id)
            return updated
        except RunConflictError:
            await db.refresh(run)
    raise RunConflictError("取消运行时状态持续变化")


async def request_cancel(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    run, decision = await get_accessible_run(db, run_id, owner_id)
    if not decision.can_cancel:
        raise PermissionError(decision.denial_reason or "当前用户无权取消该运行")
    if is_unstarted_queued_run(run):
        # 未启动的排队追问运行只需原子单条取消，绝不触发整会话监督树级联取消、不递增 cancel_epoch、不作废收件箱
        for _ in range(5):
            if run.state in TERMINAL_STATES:
                return run
            if not is_unstarted_queued_run(run):
                break
            try:
                return await transition_run_state(
                    db,
                    run,
                    RunState.CANCELLED,
                    now=await db_shanghai_now(db),
                    failure_code="user_cancelled",
                )
            except RunConflictError:
                await db.refresh(run)
        if run.state in TERMINAL_STATES:
            return run
        if is_unstarted_queued_run(run):
            raise RunConflictError("取消排队运行时状态持续变化")
    if run.parent_run_id is None and run.session_id is not None:
        invoked = await invoke_session_supervision_cancel_hooks(
            db,
            run.session_id,
            actor_id=owner_id,
            trigger_run_id=run.id,
        )
        if invoked > 0:
            await db.refresh(run)
            if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
                return run
    return await request_cancel_by_system(db, run.id)


async def acknowledge_cancel(db: AsyncSession, run_id: str, attempt: AttemptRef) -> AgentRun:
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    return await transition_run_state(db, run, RunState.CANCELLED, now=await db_shanghai_now(db), attempt=attempt)


def _normalize_steering_priority(raw: Any) -> Literal["asap", "when_idle"]:
    if raw is None:
        return "asap"
    if raw == "when_idle":
        return "when_idle"
    if raw == "asap":
        return "asap"
    raise ValueError("引导优先级仅支持 asap 或 when_idle")


def _normalize_steering_entry(item: dict[str, Any]) -> dict[str, Any]:
    """统一读取引导队列条目并兼容缺省 priority 的历史记录（缺省按 asap）。"""
    normalized = dict(item)
    normalized["priority"] = "when_idle" if normalized.get("priority") == "when_idle" else "asap"
    return normalized


async def _append_steering_event(
    db: AsyncSession,
    run: AgentRun,
    *,
    action: str,
    entry: dict[str, object],
    actor_id: int,
    sender_name: str | None = None,
) -> None:
    seq = await allocate_event_sequences(db, run.id, 1)
    content = str(entry.get("content") or "")
    event_details: dict[str, object] = {
        "version": 1,
        "action": action,
        "steering_id": entry["id"],
        "priority": entry.get("priority", "asap"),
        "char_count": len(content),
        "created_at": entry.get("created_at"),
        "sender_user_id": actor_id,
    }
    if sender_name:
        event_details["sender_name"] = sender_name[:128]
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.USER_STEERING,
            state=run.state,
            content=content,
            details=event_details,
        )
    )
    await db.flush()
    queue_run_notification(db, run.id)


async def _enqueue_run_steering_on_run(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    content: str,
    *,
    sender_name: str | None = None,
    priority: Literal["asap", "when_idle"] = "asap",
) -> tuple[AgentRun, dict[str, object]]:
    cleaned = content.strip() if isinstance(content, str) else ""
    if not cleaned or len(cleaned) > MAX_RUN_INPUT_CHARS:
        raise ValueError(f"引导消息不能为空且不能超过 {MAX_RUN_INPUT_CHARS} 字符")
    effective_priority = _normalize_steering_priority(priority)
    entry: dict[str, object] = {
        "id": str(uuid4()),
        "content": cleaned,
        "priority": effective_priority,
        "created_at": shanghai_now().isoformat(),
        "sender_user_id": owner_id,
    }
    if sender_name:
        entry["sender_name"] = sender_name[:128]
    for _ in range(5):
        if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
            raise RunConflictError("运行已结束或正在取消，无法追加引导指令")
        updated_queue = [*list(run.pending_steering_messages or ()), entry]
        result = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.version == run.version,
                AgentRun.state == run.state,
            )
            .values(pending_steering_messages=updated_queue, version=run.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount == 1:
            await db.refresh(run)
            await _append_steering_event(
                db,
                run,
                action="enqueue",
                entry=entry,
                actor_id=owner_id,
                sender_name=sender_name,
            )
            return run, entry
        await db.refresh(run)
    raise RunConflictError("运行状态持续变化，追加引导指令失败")


async def enqueue_run_steering(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    content: str,
    *,
    sender_name: str | None = None,
    priority: Literal["asap", "when_idle"] = "asap",
) -> tuple[AgentRun, dict[str, object]]:
    """向未结束的运行任务追加用户中途引导指令（通过 version 乐观锁防并发丢消息，支持空间多人署名与优先级）。"""
    run, decision = await get_accessible_run(db, run_id, owner_id)
    if not decision.can_steer:
        raise PermissionError(decision.denial_reason or "当前用户无权向该运行追加引导指令")
    return await _enqueue_run_steering_on_run(
        db,
        run,
        owner_id,
        content,
        sender_name=sender_name,
        priority=priority,
    )


async def promote_run_steering(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    steering_id: str,
    *,
    sender_name: str | None = None,
) -> tuple[AgentRun, dict[str, object]]:
    """将待注入队列中的引导消息优先级提升为 asap，便于运行在下一节点尽早投递。"""
    return await update_or_withdraw_run_steering(
        db,
        run_id,
        owner_id,
        steering_id,
        priority="asap",
        sender_name=sender_name,
        action_label="promote",
    )


async def update_or_withdraw_run_steering(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    steering_id: str,
    *,
    content: str | None = None,
    priority: Literal["asap", "when_idle"] | None = None,
    withdraw: bool = False,
    sender_name: str | None = None,
    action_label: str | None = None,
) -> tuple[AgentRun, dict[str, object]]:
    """按 CAS 乐观锁原子编辑、升优或撤回尚未消费的待注入引导消息。"""
    if not withdraw and content is None and priority is None:
        raise ValueError("必须提供要更新的正文或优先级")
    cleaned: str | None = None
    if not withdraw and content is not None:
        cleaned = content.strip() if isinstance(content, str) else ""
        if not cleaned or len(cleaned) > MAX_RUN_INPUT_CHARS:
            raise ValueError(f"引导消息不能为空且不能超过 {MAX_RUN_INPUT_CHARS} 字符")
    normalized_priority = _normalize_steering_priority(priority) if (not withdraw and priority is not None) else None
    run, decision = await get_accessible_run(db, run_id, owner_id)
    if not decision.can_steer:
        raise PermissionError(decision.denial_reason or "当前用户无权操作该运行的引导指令")
    effective_action = action_label or ("withdraw" if withdraw else "update")
    for _ in range(5):
        if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
            raise RunConflictError("运行已结束或正在取消，无法修改引导指令")
        existing_queue = list(run.pending_steering_messages or ())
        target_idx: int | None = None
        for idx, raw in enumerate(existing_queue):
            if isinstance(raw, dict) and raw.get("id") == steering_id:
                target_idx = idx
                break
        if target_idx is None:
            raise RunNotFoundError("引导消息不存在或已被投递消费")
        current_entry = _normalize_steering_entry(existing_queue[target_idx])
        if withdraw:
            updated_queue = [*existing_queue[:target_idx], *existing_queue[target_idx + 1 :]]
            result_entry: dict[str, object] = dict(current_entry)
        else:
            result_entry = dict(current_entry)
            if cleaned is not None:
                result_entry["content"] = cleaned
            if normalized_priority is not None:
                result_entry["priority"] = normalized_priority
            updated_queue = [*existing_queue[:target_idx], result_entry, *existing_queue[target_idx + 1 :]]
        result = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.version == run.version,
                AgentRun.state == run.state,
            )
            .values(pending_steering_messages=updated_queue, version=run.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount == 1:
            await db.refresh(run)
            await _append_steering_event(
                db,
                run,
                action=effective_action,
                entry=result_entry,
                actor_id=owner_id,
                sender_name=sender_name,
            )
            return run, result_entry
        await db.refresh(run)
    raise RunConflictError("运行状态持续变化，更新引导指令失败")


async def promote_queued_run_to_steering(
    db: AsyncSession,
    queued_run_id: str,
    actor_id: int,
    *,
    sender_name: str | None = None,
) -> tuple[AgentRun, AgentRun, dict[str, object]]:
    """同事务撤回未开始的 QUEUED 主运行（不触发会话级联取消），并将其文本以 asap 注入当前活跃主运行。"""
    queued_run, q_decision = await get_accessible_run(db, queued_run_id, actor_id)
    if not q_decision.can_cancel:
        raise PermissionError(q_decision.denial_reason or "当前用户无权操作该排队运行")
    if queued_run.parent_run_id is not None or not is_unstarted_queued_run(queued_run):
        raise RunConflictError("仅支持将未开始的排队主运行转为立即引导")
    target_filters = [
        AgentRun.thread_id == queued_run.thread_id,
        AgentRun.id != queued_run.id,
        AgentRun.parent_run_id.is_(None),
        AgentRun.is_deleted == 0,
        AgentRun.state.not_in((*TERMINAL_STATES, RunState.CANCEL_REQUESTED)),
    ]
    if queued_run.session_id is not None:
        target_filters.append(AgentRun.session_id == queued_run.session_id)
    candidates = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(*target_filters)
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
    )
    target_run = next((item for item in candidates if item.active_thread_id == queued_run.thread_id), None)
    if target_run is None and candidates:
        target_run = candidates[0]
    if target_run is None:
        raise RunConflictError("当前没有正在执行的活跃主运行可供引导注入")
    _, target_decision = await get_accessible_run(db, target_run.id, actor_id)
    if not target_decision.can_steer:
        raise PermissionError(target_decision.denial_reason or "当前用户无权向活跃主运行追加引导指令")
    user_text = await db.scalar(
        select(AgentRunMessage.content)
        .where(
            AgentRunMessage.run_id == queued_run.id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.is_deleted == 0,
        )
        .order_by(AgentRunMessage.id.asc())
        .limit(1)
    )
    cleaned = user_text.strip() if isinstance(user_text, str) else ""
    if not cleaned:
        raise RunConflictError("排队运行缺少可供转交的用户输入正文")
    now = await db_shanghai_now(db)
    cancelled = await transition_run_state(
        db,
        queued_run,
        RunState.CANCELLED,
        now=now,
        failure_code="promoted_to_steering",
    )
    updated_target, entry = await _enqueue_run_steering_on_run(
        db,
        target_run,
        actor_id,
        cleaned,
        sender_name=sender_name,
        priority="asap",
    )
    queue_run_notification(db, cancelled.id, terminal=True)
    return cancelled, updated_target, entry


async def peek_run_steering(db: AsyncSession, run_id: str, attempt: AttemptRef) -> list[dict]:
    """只读查询当前持租约运行上的待注入引导消息（兼容缺省 priority 的历史条目）。"""
    if attempt.run_id != run_id:
        return []
    raw = await db.scalar(
        select(AgentRun.pending_steering_messages).where(
            *attempt_where_clauses(attempt),
            AgentRun.state == RunState.RUNNING,
        )
    )
    if not raw:
        return []
    return [
        _normalize_steering_entry(item)
        for item in raw
        if isinstance(item, dict) and isinstance(item.get("id"), str) and isinstance(item.get("content"), str)
    ]


async def bind_terminal_closed_checkpoint(
    db: AsyncSession,
    run: AgentRun,
    checkpoint_id: str,
) -> bool:
    """为已进入终态的运行绑定唯一闭合检查点指针的受控写入口（严格限制仅允许终态运行且租户一致）。"""
    if not checkpoint_id:
        raise ValueError("闭合检查点 ID 不能为空")
    res = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == run.id,
            AgentRun.tenant_id == int(run.tenant_id),
            AgentRun.state.in_(TERMINAL_STATES),
            AgentRun.is_deleted == 0,
        )
        .values(checkpoint_id=checkpoint_id)
        .execution_options(synchronize_session=False)
    )
    if int(res.rowcount or 0) != 1:
        return False
    run.checkpoint_id = checkpoint_id
    return True


async def collect_descendant_runs(
    db: AsyncSession,
    root_run_ids: Sequence[str],
    *,
    active_only: bool = False,
    exclude_ids: Sequence[str] = (),
) -> list[AgentRun]:
    """穿透终态中间节点，按 BFS 完整收集给定运行集合的全部未删除后代（单一真相源）。

    取消监督树或诊断聚合均必须先遍历完整后代关系，再按 `active_only` 过滤终态节点，
    防止 `FAILED/COMPLETED` 中间节点阻断对其下仍处于 `RUNNING/QUEUED` 孙节点的遍历。
    """
    frontier = [rid for rid in dict.fromkeys(root_run_ids) if rid]
    if not frontier:
        return []
    seen_ids: set[str] = set(frontier) | {rid for rid in exclude_ids if rid}
    collected: list[AgentRun] = []
    while frontier:
        children = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.parent_run_id.in_(frontier),
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
        )
        next_frontier: list[str] = []
        for child in children:
            if child.id in seen_ids:
                continue
            seen_ids.add(child.id)
            next_frontier.append(child.id)
            if not active_only or child.state not in TERMINAL_STATES:
                collected.append(child)
        frontier = next_frontier
    return collected
