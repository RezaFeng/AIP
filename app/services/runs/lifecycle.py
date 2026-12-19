from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from types import EllipsisType
from typing import Any
from uuid import uuid4

from sqlalchemy import and_, event, exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement, Select

from app.core.concurrency import DEFAULT_ROOT_MAX_TOTAL_ACTIONS, RootUsageBudgetTracker
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunEventType,
    RunExecutionMode,
    RunExecutionPhase,
    RunModelFailureReason,
    RunRuntimeFailureReason,
    RunState,
    RunTimeoutReason,
    RunTriggerSource,
)
from app.core.enums.tool import BuiltinCapability
from app.core.settings import ArtifactStorageSettings, RunRuntimeSettings, WorkerSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
from app.models.base import shanghai_datetime, shanghai_now
from app.models.run import (
    AgentRun,
    AgentRunEvent,
    AgentRunEventSequence,
    AgentRunMessage,
    RunInterrupt,
    RunStepSnapshot,
    RunWorkerHeartbeat,
)
from app.schemas.task_list import reconcile_task_list_for_terminal_state
from app.services.runs.hooks import (
    RunAccessDecision,
    evaluate_run_access,
    invoke_session_supervision_cancel_hooks,
    iter_queued_run_updated_listeners,
    iter_run_claim_guards,
    iter_run_completion_hooks,
    iter_run_state_listeners,
    new_trace_id,
    validate_checkpoint_thread_owner,
    write_committed_checkpoint,
)
from app.services.runs.recovery import (
    STEP_CURSOR_VERSION as STEP_CURSOR_VERSION,
    CancellationState as CancellationState,
    CursorPhase as CursorPhase,
    ExecutionOwnershipState as ExecutionOwnershipState,
    FinalResult as FinalResult,
    InvocationRecoveryState as InvocationRecoveryState,
    RecoveryAction as RecoveryAction,
    RecoveryDecision as RecoveryDecision,
    RetryBudget as RetryBudget,
    StepCursor as StepCursor,
    UnsupportedCursorVersionError as UnsupportedCursorVersionError,
    decide_recovery as decide_recovery,
    decode_step_cursor_payload as decode_step_cursor_payload,
)
from app.services.runs.streaming.bus import (
    bump_blackboard_scopes,
    notify_run_cancel,
    notify_run_event,
    notify_worker_wakeup,
)


class RunConflictError(Exception):
    pass


class RunNotFoundError(Exception):
    pass


class LeaseMonitorError(Exception):
    pass


async def get_event_seq(db: AsyncSession, run_id: str) -> int:
    latest = await db.scalar(select(AgentRunEventSequence.latest_seq).where(AgentRunEventSequence.run_id == run_id))
    return int(latest) if latest is not None else 0


async def get_event_seqs(db: AsyncSession, run_ids: Sequence[str]) -> dict[str, int]:
    unique_ids = list(dict.fromkeys(run_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEventSequence.run_id, AgentRunEventSequence.latest_seq).where(AgentRunEventSequence.run_id.in_(unique_ids)),
        )
    ).all()
    return {run_id: int(latest_seq) for run_id, latest_seq in rows}


async def allocate_event_sequences(db: AsyncSession, run_id: str, count: int = 1) -> int:
    if count < 1:
        raise ValueError("事件序号分配数量必须大于零")
    end_seq = await db.scalar(
        update(AgentRunEventSequence)
        .where(AgentRunEventSequence.run_id == run_id)
        .values(latest_seq=AgentRunEventSequence.latest_seq + count)
        .returning(AgentRunEventSequence.latest_seq)
        .execution_options(synchronize_session=False),
    )
    if end_seq is None:
        raise RunConflictError("运行事件序列不存在")
    return int(end_seq) - count + 1


TERMINAL_STATES = frozenset({RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT})
MAX_DRAIN_REQUEUE_COUNT = 3
DRAIN_REQUEUE_REASON = "worker_drain"
FAILOVER_REQUEUE_REASON = "worker_failover"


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


def mint_lease_token(lease_epoch: int) -> str:
    """生成内嵌单调 lease_epoch 前缀的 36 字符以内执行令牌，作为统一 CAS 写围栏。"""
    prefix = f"{max(0, int(lease_epoch))}:"
    hex_len = min(28, max(1, 36 - len(prefix)))
    return f"{prefix}{uuid4().hex[:hex_len]}"


@dataclass(frozen=True, slots=True)
class AttemptRef:
    """单次认领/恢复生成的不可变执行权句柄，贯穿步骤提交、工具准入、控制写入、暂停与结束。"""

    tenant_id: int
    run_id: str
    worker_id: str | None
    epoch: int
    token: str


def attempt_from_run(run: AgentRun) -> AttemptRef:
    """从已认领/恢复的 AgentRun 构造不可变 AttemptRef；无有效租约令牌时直接拒绝。"""
    if not run.lease_token:
        raise RunConflictError("执行器租约已失效")
    return AttemptRef(
        tenant_id=int(run.tenant_id),
        run_id=run.id,
        worker_id=run.worker_id,
        epoch=int(run.lease_epoch or 0),
        token=run.lease_token,
    )


def decode_step_cursor(
    snapshot: RunStepSnapshot,
    *,
    legacy_has_trailing_tool_calls: bool = False,
) -> StepCursor:
    """单一游标解码器：存在 cursor 时严格校验版本（未知版本失败关闭）；
    缺失 cursor 时仅保留单向历史读取（退出判据：`SELECT count(*) FROM yp_run_step_snapshot WHERE state_json->>'cursor' IS NULL` 归零后移除）。
    """
    return decode_step_cursor_payload(
        snapshot.state_json if isinstance(snapshot.state_json, Mapping) else None,
        node_name=snapshot.node_name,
        pending_interrupt_json=snapshot.pending_interrupt_json if isinstance(snapshot.pending_interrupt_json, Mapping) else None,
        legacy_has_trailing_tool_calls=legacy_has_trailing_tool_calls,
    )


def attempt_where_clauses(attempt: AttemptRef) -> tuple[ColumnElement[bool], ...]:
    worker_cond = AgentRun.worker_id.is_(None) if attempt.worker_id is None else AgentRun.worker_id == attempt.worker_id
    return (
        AgentRun.tenant_id == attempt.tenant_id,
        AgentRun.id == attempt.run_id,
        worker_cond,
        AgentRun.lease_epoch == attempt.epoch,
        AgentRun.lease_token == attempt.token,
    )


async def db_shanghai_now(db: AsyncSession) -> datetime:
    """PostgreSQL 方言下读取服务端事务时钟并按 ShanghaiDateTime 归一化，消除多容器宿主机 NTP 墙钟漂移。"""
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        server_ts = await db.scalar(select(func.now()))
        if isinstance(server_ts, datetime):
            normalized = shanghai_datetime(server_ts, naive=True)
            if normalized is not None:
                return normalized
    return shanghai_now(naive=True)


def build_orphaned_run_candidates_query(
    *,
    now: datetime,
    stale_seconds: int,
    limit: int,
    states: Sequence[str] = (RunState.RUNNING, RunState.CANCEL_REQUESTED),
) -> Select[Any]:
    """构造失联/超限运行候选查询（条件 A Worker 失联或退出 / 条件 B 取消宽限超期 / 条件 C 无 worker_id 兜底租约超期）。"""
    stale_cutoff = now - timedelta(seconds=max(1, int(stale_seconds)))
    cond_worker_lost = and_(
        AgentRun.worker_id.is_not(None),
        or_(
            RunWorkerHeartbeat.id.is_(None),
            RunWorkerHeartbeat.stopped_at.is_not(None),
            RunWorkerHeartbeat.last_seen_at <= stale_cutoff,
        ),
    )
    cond_cancel_grace_expired = and_(
        AgentRun.state == RunState.CANCEL_REQUESTED,
        AgentRun.cancel_deadline_at.is_not(None),
        AgentRun.cancel_deadline_at <= now,
    )
    cond_fallback_lease_expired = and_(
        AgentRun.worker_id.is_(None),
        AgentRun.lease_expires_at.is_not(None),
        AgentRun.lease_expires_at <= now,
    )
    return (
        select(AgentRun)
        .outerjoin(RunWorkerHeartbeat, RunWorkerHeartbeat.id == AgentRun.worker_id)
        .where(
            AgentRun.is_deleted == 0,
            AgentRun.state.in_(tuple(states)),
            or_(cond_worker_lost, cond_cancel_grace_expired, cond_fallback_lease_expired),
        )
        .order_by(AgentRun.heartbeat_at.asc(), AgentRun.id.asc())
        .limit(limit)
    )


ALLOWED_TRANSITIONS = {
    RunState.QUEUED: frozenset({RunState.RUNNING, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.RUNNING: frozenset({RunState.QUEUED, RunState.INTERRUPTED, RunState.COMPLETED, RunState.FAILED, RunState.CANCEL_REQUESTED, RunState.TIMED_OUT}),
    RunState.INTERRUPTED: frozenset({RunState.RUNNING, RunState.COMPLETED, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.CANCEL_REQUESTED: frozenset({RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT}),
}


def _interrupt_kind_to_execution_phase(interrupt_kind: InterruptKind | str | None) -> str:
    kind_str = str(interrupt_kind) if interrupt_kind is not None else ""
    if kind_str == InterruptKind.DELEGATION.value:
        return RunExecutionPhase.WAITING_SUBAGENTS.value
    if kind_str in ("timer", "external_event"):
        return RunExecutionPhase.SLEEPING.value
    return RunExecutionPhase.WAITING_HUMAN.value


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
    if input_text is not None and (not input_text.strip() or len(input_text) > 32768):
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
    active_run = run_settings or RunRuntimeSettings()
    if model_timeout_seconds is ...:
        model_timeout_seconds = active_run.agent_default_model_timeout_seconds
    tool_timeout_seconds = active_run.agent_default_tool_timeout_seconds if tool_timeout_seconds is None else tool_timeout_seconds
    if model_timeout_seconds is not None and not 1 <= model_timeout_seconds <= active_run.agent_max_model_timeout_seconds:
        raise ValueError(f"模型生成超时秒数必须在 1 到 {active_run.agent_max_model_timeout_seconds} 之间")
    if not 1 <= tool_timeout_seconds <= active_run.agent_max_tool_timeout_seconds:
        raise ValueError(f"单次工具执行超时秒数必须在 1 到 {active_run.agent_max_tool_timeout_seconds} 之间")
    if agent_max_output_tokens is ...:
        agent_max_output_tokens = active_run.agent_default_max_output_tokens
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
            active_run = await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == thread_id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
            if active_run is not None:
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
    )
    run.active_thread_id = None if allow_thread_queue else run.thread_id
    db.add(run)
    db.add(AgentRunEventSequence(run_id=run.id, latest_seq=1))
    db.add(AgentRunEvent(run_id=run.id, sequence=1, protocol_version=1, event_type=RunEventType.STATE, state=RunState.QUEUED))
    if input_text is not None:
        db.add(AgentRunMessage(run_id=run.id, owner_id=owner_id, role=MessageRole.USER, content=input_text))
    await db.flush()
    return run


async def update_queued_run_input(
    db: AsyncSession,
    run_id: str,
    *,
    input_text: str,
    expected_version: int | None = None,
) -> AgentRun:
    """原子更新排队中（QUEUED）运行的用户输入（CAS 版本号递增）；若已被认领或版本变化则抛出 RunConflictError。"""
    if not input_text or not input_text.strip() or len(input_text) > 32768:
        raise ValueError("用户输入为空或超过长度限制")
    conditions = [AgentRun.id == run_id, AgentRun.state == RunState.QUEUED]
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


async def commit_run_step(
    db: AsyncSession,
    attempt: AttemptRef,
    *,
    snapshot_id: str,
    expected_prev_checkpoint_id: str | None,
    now: datetime | None = None,
    ack_steer_ids: Sequence[str] = (),
    model_calls_delta: int = 0,
    tool_calls_delta: int = 0,
    total_tokens_delta: int = 0,
    input_tokens_delta: int = 0,
    cached_input_tokens_delta: int = 0,
    output_tokens_delta: int = 0,
    reasoning_tokens_delta: int = 0,
    rollup_root_usage: bool = True,
) -> int:
    """按 AttemptRef + 前驱 checkpoint_id 原子推进步骤指针、用量计数与引导消息确认；CAS 失败抛出 RunConflictError 回滚全事务。"""
    if not snapshot_id or not attempt.token:
        raise RunConflictError("运行执行世代围栏或检查点无效")
    ts = now or shanghai_now(naive=True)
    ack_set = {item for item in ack_steer_ids if item}
    should_rollup_root = rollup_root_usage and (model_calls_delta > 0 or total_tokens_delta > 0)
    prelocked_root: AgentRun | None = None
    if should_rollup_root:
        root_id = await resolve_root_run_id(db, attempt.run_id)
        if root_id != attempt.run_id and root_id < attempt.run_id:
            prelocked_root = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == root_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
    usage_values: dict[str, Any] = {}
    if model_calls_delta > 0:
        usage_values["model_call_count"] = AgentRun.model_call_count + model_calls_delta
    if tool_calls_delta > 0:
        usage_values["tool_call_count"] = AgentRun.tool_call_count + tool_calls_delta
    if total_tokens_delta > 0:
        usage_values["reported_total_tokens"] = AgentRun.reported_total_tokens + total_tokens_delta
    if input_tokens_delta > 0:
        usage_values["reported_input_tokens"] = AgentRun.reported_input_tokens + input_tokens_delta
    if cached_input_tokens_delta > 0:
        usage_values["reported_cached_input_tokens"] = AgentRun.reported_cached_input_tokens + cached_input_tokens_delta
    if output_tokens_delta > 0:
        usage_values["reported_output_tokens"] = AgentRun.reported_output_tokens + output_tokens_delta
    if reasoning_tokens_delta > 0:
        usage_values["reported_reasoning_tokens"] = AgentRun.reported_reasoning_tokens + reasoning_tokens_delta

    prev_cp_cond = AgentRun.checkpoint_id.is_(None) if expected_prev_checkpoint_id is None else AgentRun.checkpoint_id == expected_prev_checkpoint_id
    base_where = (
        *attempt_where_clauses(attempt),
        AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
        prev_cp_cond,
    )
    standalone_lease_values: dict[str, Any] = {}
    if attempt.worker_id is None:
        standalone_lease_values["lease_expires_at"] = ts + timedelta(seconds=WorkerSettings().fallback_lease_seconds)

    if not ack_set:
        values: dict[str, Any] = {
            "checkpoint_id": snapshot_id,
            "heartbeat_at": ts,
            **standalone_lease_values,
            **usage_values,
        }
        result = await db.execute(update(AgentRun).where(*base_where).values(**values).execution_options(synchronize_session=False))
        if result.rowcount != 1:
            raise RunConflictError("运行执行世代围栏或前驱检查点已失效，拒绝提交步骤")
        if should_rollup_root:
            await settle_root_model_usage(
                db,
                run_id=attempt.run_id,
                op_id=f"step:{attempt.run_id}:{snapshot_id}",
                model_calls=model_calls_delta,
                total_tokens=total_tokens_delta,
                steps=1,
                locked_root=prelocked_root,
            )
        return 0

    for _ in range(5):
        row = (await db.execute(select(AgentRun.version, AgentRun.pending_steering_messages).where(*base_where))).first()
        if row is None:
            raise RunConflictError("运行执行世代围栏或前驱检查点已失效，拒绝提交步骤")
        current_version = int(row[0])
        pending = list(row[1] or ())
        remaining = [item for item in pending if not (isinstance(item, dict) and item.get("id") in ack_set)]
        removed = len(pending) - len(remaining)
        values = {
            "checkpoint_id": snapshot_id,
            "heartbeat_at": ts,
            **standalone_lease_values,
            **usage_values,
        }
        where_clauses = list(base_where)
        if removed > 0:
            values["pending_steering_messages"] = remaining
            values["version"] = current_version + 1
            where_clauses.append(AgentRun.version == current_version)
        result = await db.execute(update(AgentRun).where(*where_clauses).values(**values).execution_options(synchronize_session=False))
        if result.rowcount == 1:
            if should_rollup_root:
                await settle_root_model_usage(
                    db,
                    run_id=attempt.run_id,
                    op_id=f"step:{attempt.run_id}:{snapshot_id}",
                    model_calls=model_calls_delta,
                    total_tokens=total_tokens_delta,
                    steps=1,
                    locked_root=prelocked_root,
                )
            return removed
        if removed == 0:
            raise RunConflictError("运行执行世代围栏或前驱检查点已失效，拒绝提交步骤")
    raise RunConflictError("运行状态持续变化，步骤提交冲突")


async def record_run_usage(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    *,
    expected_checkpoint_id: str | None | EllipsisType = ...,
    model_calls_delta: int = 0,
    tool_calls_delta: int = 0,
    total_tokens_delta: int = 0,
    input_tokens_delta: int = 0,
    cached_input_tokens_delta: int = 0,
    output_tokens_delta: int = 0,
    reasoning_tokens_delta: int = 0,
    rollup_root_usage: bool = True,
    usage_op_id: str | None = None,
) -> None:
    """在步骤快照或终态落盘同一事务内轻量累加只读统计计数与分项 Token，并按操作身份汇总至根任务预算。"""
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if (
        model_calls_delta <= 0
        and tool_calls_delta <= 0
        and total_tokens_delta <= 0
        and input_tokens_delta <= 0
        and cached_input_tokens_delta <= 0
        and output_tokens_delta <= 0
        and reasoning_tokens_delta <= 0
    ):
        return
    should_rollup_root = rollup_root_usage and (model_calls_delta > 0 or total_tokens_delta > 0)
    prelocked_root: AgentRun | None = None
    if should_rollup_root:
        root_id = await resolve_root_run_id(db, run_id)
        if root_id != run_id and root_id < run_id:
            prelocked_root = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == root_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
    values: dict[str, Any] = {}
    if model_calls_delta > 0:
        values["model_call_count"] = AgentRun.model_call_count + model_calls_delta
    if tool_calls_delta > 0:
        values["tool_call_count"] = AgentRun.tool_call_count + tool_calls_delta
    if total_tokens_delta > 0:
        values["reported_total_tokens"] = AgentRun.reported_total_tokens + total_tokens_delta
    if input_tokens_delta > 0:
        values["reported_input_tokens"] = AgentRun.reported_input_tokens + input_tokens_delta
    if cached_input_tokens_delta > 0:
        values["reported_cached_input_tokens"] = AgentRun.reported_cached_input_tokens + cached_input_tokens_delta
    if output_tokens_delta > 0:
        values["reported_output_tokens"] = AgentRun.reported_output_tokens + output_tokens_delta
    if reasoning_tokens_delta > 0:
        values["reported_reasoning_tokens"] = AgentRun.reported_reasoning_tokens + reasoning_tokens_delta
    where_clauses: list[ColumnElement[bool]] = [
        *attempt_where_clauses(attempt),
        AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
    ]
    if not isinstance(expected_checkpoint_id, EllipsisType):
        where_clauses.append(AgentRun.checkpoint_id.is_(None) if expected_checkpoint_id is None else AgentRun.checkpoint_id == expected_checkpoint_id)
    res = await db.execute(
        update(AgentRun)
        .where(*where_clauses)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if should_rollup_root and int(res.rowcount or 0) == 1:
        await settle_root_model_usage(
            db,
            run_id=run_id,
            op_id=usage_op_id or f"usage:{run_id}:{attempt.token}:{uuid4().hex}",
            model_calls=model_calls_delta,
            total_tokens=total_tokens_delta,
            locked_root=prelocked_root,
        )


async def set_run_execution_phase(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    phase: RunExecutionPhase | str,
) -> bool:
    """在持有有效执行租约时原子更新运行细粒度执行阶段（不递增业务 version，避免与 /steer、/cancel 冲突）。"""
    if attempt.run_id != run_id:
        return False
    normalized_phase = RunExecutionPhase(phase).value
    allowed_states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if normalized_phase == RunExecutionPhase.FINISHING.value else (RunState.RUNNING,)
    result = await db.execute(
        update(AgentRun)
        .where(
            *attempt_where_clauses(attempt),
            AgentRun.state.in_(allowed_states),
        )
        .values(execution_phase=normalized_phase)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount == 1:
        queue_run_notification(db, attempt.run_id)
        return True
    return False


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


async def transition_run_state(
    db: AsyncSession,
    run: AgentRun,
    state: str,
    *,
    now: datetime,
    worker_id: str | None = None,
    lease_token: str | None = None,
    attempt: AttemptRef | None = None,
    lease_seconds: int | None = None,
    cancel_grace_seconds: int | None = None,
    checkpoint_id: str | None = None,
    failure_code: str | None = None,
    require_lease: bool = False,
    require_expired_lease: bool = False,
    require_cancel_deadline_expired: bool = False,
    expected_worker_id: str | None | EllipsisType = ...,
    expected_lease_epoch: int | None = None,
    expected_checkpoint_id: str | None | EllipsisType = ...,
    bump_lease_epoch: bool = False,
    increment_recovery_attempt: bool = False,
    notify_listeners: bool = True,
    queue_expires_at: datetime | None | EllipsisType = ...,
    event_details: dict[str, Any] | None = None,
    execution_phase: RunExecutionPhase | str | None = None,
    active_interrupt_kind: InterruptKind | str | None | EllipsisType = ...,
) -> AgentRun:
    if state not in ALLOWED_TRANSITIONS.get(run.state, ()):
        raise RunConflictError("不允许的运行状态转换")
    if attempt is not None:
        if (
            int(run.tenant_id) != attempt.tenant_id
            or run.id != attempt.run_id
            or run.worker_id != attempt.worker_id
            or int(run.lease_epoch or 0) != attempt.epoch
            or not attempt.token
            or run.lease_token != attempt.token
        ):
            raise RunConflictError("执行器租约已失效")
    elif require_lease and (not lease_token or run.lease_token != lease_token):
        raise RunConflictError("执行器租约已失效")
    if not isinstance(expected_checkpoint_id, EllipsisType) and run.checkpoint_id != expected_checkpoint_id:
        raise RunConflictError("运行检查点指针已推进，拒绝过期覆盖")
    if require_expired_lease and (run.state != RunState.RUNNING or run.lease_expires_at is None or run.lease_expires_at > now):
        raise RunConflictError("运行租约尚未过期")
    if require_cancel_deadline_expired and (run.state != RunState.CANCEL_REQUESTED or run.cancel_deadline_at is None or run.cancel_deadline_at > now):
        raise RunConflictError("取消宽限尚未到期")
    if lease_seconds is not None and lease_seconds <= 0:
        raise ValueError("租约时长必须大于零")
    if cancel_grace_seconds is not None and cancel_grace_seconds <= 0:
        raise ValueError("取消清理宽限时长必须大于零")
    if state == RunState.INTERRUPTED:
        resolved_interrupt_kind: str | None = (
            (str(active_interrupt_kind) if active_interrupt_kind is not None else None) if not isinstance(active_interrupt_kind, EllipsisType) else None
        )
        resolved_phase = (
            RunExecutionPhase(execution_phase).value if execution_phase is not None else _interrupt_kind_to_execution_phase(resolved_interrupt_kind)
        )
    elif state == RunState.RUNNING:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.PREPARING.value
    elif state == RunState.QUEUED:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.QUEUED.value
    elif state == RunState.CANCEL_REQUESTED:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.FINISHING.value
    else:
        resolved_interrupt_kind = None
        resolved_phase = RunExecutionPhase(execution_phase).value if execution_phase is not None else RunExecutionPhase.TERMINAL.value

    current_epoch = int(run.lease_epoch or 0)
    if state == RunState.RUNNING:
        next_epoch = current_epoch + 1
        next_worker_id = worker_id
        next_lease_token: str | None = lease_token or mint_lease_token(next_epoch)
        effective_fallback = lease_seconds if lease_seconds is not None else WorkerSettings().fallback_lease_seconds
        next_lease_expires_at: datetime | None = (now + timedelta(seconds=effective_fallback)) if worker_id is None else None
        next_cancel_deadline_at: datetime | None = None
    elif state == RunState.CANCEL_REQUESTED:
        next_epoch = current_epoch
        next_worker_id = run.worker_id
        next_lease_token = run.lease_token
        next_lease_expires_at = run.lease_expires_at
        effective_grace = cancel_grace_seconds if cancel_grace_seconds is not None else WorkerSettings().cancel_grace_seconds
        next_cancel_deadline_at = now + timedelta(seconds=effective_grace)
    else:
        next_epoch = current_epoch + 1 if bump_lease_epoch else current_epoch
        next_worker_id = None
        next_lease_token = None
        next_lease_expires_at = None
        next_cancel_deadline_at = None

    values: dict[str, Any] = {
        "state": state,
        "execution_phase": resolved_phase,
        "active_interrupt_kind": resolved_interrupt_kind,
        "version": run.version + 1,
        "worker_id": next_worker_id,
        "lease_epoch": next_epoch,
        "lease_token": next_lease_token,
        "lease_expires_at": next_lease_expires_at,
        "cancel_deadline_at": next_cancel_deadline_at,
        "heartbeat_at": now if state == RunState.RUNNING else run.heartbeat_at,
        "checkpoint_id": checkpoint_id if checkpoint_id is not None else run.checkpoint_id,
        "failure_code": failure_code,
        "active_thread_id": None if state in TERMINAL_STATES else (run.active_thread_id or run.thread_id),
        "started_at": (run.started_at or now) if state == RunState.RUNNING else run.started_at,
        "finished_at": (run.finished_at or now) if state in TERMINAL_STATES else run.finished_at,
    }
    if increment_recovery_attempt:
        values["recovery_attempt"] = int(run.recovery_attempt or 0) + 1
    if not isinstance(queue_expires_at, EllipsisType):
        values["queue_expires_at"] = queue_expires_at
    if state in TERMINAL_STATES and run.task_list is not None:
        reconciled, changed = reconcile_task_list_for_terminal_state(run.task_list, state)
        if changed:
            values["task_list"] = reconciled
    statement = update(AgentRun).where(
        AgentRun.tenant_id == int(run.tenant_id),
        AgentRun.id == run.id,
        AgentRun.version == run.version,
        AgentRun.state == run.state,
    )
    if attempt is not None:
        statement = statement.where(*attempt_where_clauses(attempt))
    elif require_lease:
        statement = statement.where(
            AgentRun.lease_epoch == current_epoch,
            AgentRun.lease_token == lease_token,
        )
    if not isinstance(expected_worker_id, EllipsisType):
        statement = statement.where(AgentRun.worker_id.is_(None) if expected_worker_id is None else AgentRun.worker_id == expected_worker_id)
    if expected_lease_epoch is not None:
        statement = statement.where(AgentRun.lease_epoch == expected_lease_epoch)
    if not isinstance(expected_checkpoint_id, EllipsisType):
        statement = statement.where(AgentRun.checkpoint_id.is_(None) if expected_checkpoint_id is None else AgentRun.checkpoint_id == expected_checkpoint_id)
    if require_expired_lease:
        statement = statement.where(AgentRun.lease_expires_at <= now)
    if require_cancel_deadline_expired:
        statement = statement.where(AgentRun.cancel_deadline_at <= now)
    if run.state == RunState.QUEUED and state == RunState.RUNNING:
        statement = statement.where(or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now))
    if run.state == RunState.QUEUED and state == RunState.TIMED_OUT:
        statement = statement.where(AgentRun.queue_expires_at <= now)
    result = await db.execute(statement.values(**values).execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("运行状态已被其他执行器更新")
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.STATE,
            state=state,
            failure_code=failure_code,
            details=event_details,
        ),
    )
    await db.flush()
    await db.refresh(run)
    if state in TERMINAL_STATES:
        has_queued_sibling = await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.thread_id == run.thread_id,
                AgentRun.id != run.id,
                AgentRun.state == RunState.QUEUED,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        if has_queued_sibling is None and run.parent_run_id is not None and run.session_id is not None:
            has_queued_sibling = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.session_id == run.session_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != run.id,
                    AgentRun.state == RunState.QUEUED,
                    AgentRun.is_deleted == 0,
                )
                .limit(1)
            )
        if has_queued_sibling is not None:
            queue_worker_wakeup(db, "thread_next_ready")
    if notify_listeners:
        for listener in iter_run_state_listeners():
            await listener(db, run, state, now)
    return run


async def cancel_queued_run(db: AsyncSession, run: AgentRun, *, now: datetime, failure_code: str) -> AgentRun:
    return await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code=failure_code)


async def claim_run(
    db: AsyncSession,
    run_id: str,
    *,
    worker_id: str | None = None,
    lease_seconds: int | None = None,
) -> AgentRun:
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if run.active_thread_id is None:
        busy = await db.scalar(select(AgentRun.id).where(AgentRun.active_thread_id == run.thread_id, AgentRun.id != run.id).limit(1))
        if busy is not None:
            raise RunConflictError("同一检查点线程已有运行中的任务")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    now = await db_shanghai_now(db)
    return await transition_run_state(
        db,
        run,
        RunState.RUNNING,
        now=now,
        worker_id=worker_id,
        lease_seconds=lease_seconds,
    )


async def count_drain_requeues(db: AsyncSession, run_id: str) -> int:
    """统计该运行因 Worker 优雅排空协作让出而被重新入队的次数（基于 STATE 事件明细，零额外表结构）。"""
    rows = (
        await db.scalars(
            select(AgentRunEvent.details).where(
                AgentRunEvent.run_id == run_id,
                AgentRunEvent.event_type == RunEventType.STATE,
                AgentRunEvent.state == RunState.QUEUED,
            )
        )
    ).all()
    return sum(1 for item in rows if isinstance(item, dict) and item.get("requeue_reason") == DRAIN_REQUEUE_REASON)


async def requeue_run_for_drain(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    *,
    checkpoint_id: str | None,
) -> AgentRun | None:
    """Worker 优雅排空时在闭合步边界将运行原子退回 QUEUED，保留 active_thread_id 与检查点供新 Worker 无感续跑。

    并发边界：通过 transition_run_state 的 tenant_id + version + worker_id + lease_epoch + lease_token + state='running' CAS 与用户取消/租约回收互斥；
    达到最大重排次数上限时返回 None，交由上层按 worker_restarted 清晰收口，避免重启死循环。
    """
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if await count_drain_requeues(db, run_id) >= MAX_DRAIN_REQUEUE_COUNT:
        return None
    now = shanghai_now(naive=True)
    refreshed_queue_expires_at = now + timedelta(seconds=max(300, int(run.max_queue_wait_seconds))) if run.max_queue_wait_seconds else None
    updated = await transition_run_state(
        db,
        run,
        RunState.QUEUED,
        now=now,
        attempt=attempt,
        checkpoint_id=checkpoint_id,
        failure_code=None,
        queue_expires_at=refreshed_queue_expires_at,
        event_details={"requeue_reason": DRAIN_REQUEUE_REASON},
    )
    queue_worker_wakeup(db, "drain_requeue")
    return updated


async def _verify_orphan_takeover_authority(
    db: AsyncSession,
    run: AgentRun,
    *,
    now: datetime,
    stale_seconds: int,
    allow_cancel_deadline_override: bool = False,
) -> tuple[AgentRun, bool, bool]:
    """接管前在短事务内按固定锁序 RunWorkerHeartbeat -> AgentRun (FOR UPDATE) 核验失联与最新行状态，
    杜绝交错场景下接管把并发新提交的 checkpoint_id 回退覆盖。
    返回 (locked_run, require_expired_lease, require_cancel_deadline_expired)。
    """
    observed_worker_id = run.worker_id
    if observed_worker_id is not None:
        hb = await db.scalar(
            select(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == observed_worker_id).with_for_update().execution_options(populate_existing=True)
        )
    else:
        hb = None
    locked_run = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == run.id, AgentRun.is_deleted == 0)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if locked_run is None or locked_run.state not in (RunState.RUNNING, RunState.CANCEL_REQUESTED):
        raise RunConflictError("运行状态已变更，无需失联接管")
    if locked_run.worker_id != observed_worker_id:
        raise RunConflictError("运行执行者已变更，拒绝过期接管")
    if (
        allow_cancel_deadline_override
        and locked_run.state == RunState.CANCEL_REQUESTED
        and locked_run.cancel_deadline_at is not None
        and locked_run.cancel_deadline_at <= now
    ):
        return locked_run, False, True
    if locked_run.worker_id is not None:
        stale_cutoff = now - timedelta(seconds=max(1, int(stale_seconds)))
        if hb is not None and hb.stopped_at is None and hb.last_seen_at > stale_cutoff:
            raise RunConflictError("持有执行权的 Worker 仍处于存活状态")
        return locked_run, False, False
    if locked_run.lease_expires_at is None or locked_run.lease_expires_at > now:
        raise RunConflictError("运行租约尚未过期")
    return locked_run, True, False


async def requeue_orphaned_run_for_failover(
    db: AsyncSession,
    run: AgentRun,
    *,
    checkpoint_id: str | None = None,
    max_recovery_attempts: int | None = None,
    stale_seconds: int | None = None,
    now: datetime | None = None,
) -> AgentRun | None:
    """持有者 Worker 失联时经短事务锁核验后原子递增 lease_epoch 与 recovery_attempt 并将运行回退 QUEUED，且严格校验 expected_checkpoint_id 防回退。"""
    limit_attempts = WorkerSettings().max_recovery_attempts if max_recovery_attempts is None else int(max_recovery_attempts)
    if int(run.recovery_attempt or 0) >= limit_attempts:
        return None
    caller_expected_checkpoint = checkpoint_id if checkpoint_id is not None else run.checkpoint_id
    caller_expected_worker = run.worker_id
    caller_expected_epoch = int(run.lease_epoch or 0)
    ts = now or await db_shanghai_now(db)
    effective_stale = WorkerSettings().stale_seconds if stale_seconds is None else int(stale_seconds)
    locked_run, require_expired_lease, _ = await _verify_orphan_takeover_authority(
        db,
        run,
        now=ts,
        stale_seconds=effective_stale,
    )
    if int(locked_run.recovery_attempt or 0) >= limit_attempts:
        return None
    if locked_run.checkpoint_id != caller_expected_checkpoint:
        raise RunConflictError("运行检查点指针已在接管前推进，拒绝旧指针回退覆盖")
    next_epoch = caller_expected_epoch + 1
    next_attempt = int(locked_run.recovery_attempt or 0) + 1
    refreshed_queue_expires_at = ts + timedelta(seconds=max(300, int(locked_run.max_queue_wait_seconds))) if locked_run.max_queue_wait_seconds else None
    updated = await transition_run_state(
        db,
        locked_run,
        RunState.QUEUED,
        now=ts,
        checkpoint_id=caller_expected_checkpoint,
        expected_checkpoint_id=caller_expected_checkpoint,
        failure_code=None,
        require_expired_lease=require_expired_lease,
        expected_worker_id=caller_expected_worker,
        expected_lease_epoch=caller_expected_epoch,
        bump_lease_epoch=True,
        increment_recovery_attempt=True,
        queue_expires_at=refreshed_queue_expires_at,
        execution_phase=RunExecutionPhase.QUEUED,
        event_details={
            "requeue_reason": FAILOVER_REQUEUE_REASON,
            "recovery_attempt": next_attempt,
            "lease_epoch": next_epoch,
        },
    )
    queue_worker_wakeup(db, "worker_failover_requeue")
    queue_run_notification(db, updated.id)
    return updated


async def list_child_runs(db: AsyncSession, parent_run_id: str) -> list[AgentRun]:
    return list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.parent_run_id == parent_run_id,
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )


@dataclass(frozen=True, slots=True)
class PostCommitSignals:
    """事务提交后需异步推送的强类型信号集合（流事件通知、Worker 唤醒、实时取消、黑板修订号）。"""

    notifications: dict[str, bool] = field(default_factory=dict)
    wakeups: tuple[str, ...] = ()
    cancels: tuple[str, ...] = ()
    blackboard_scopes: tuple[tuple[str | None, str | None], ...] = ()

    def __bool__(self) -> bool:
        return bool(self.notifications or self.wakeups or self.cancels or self.blackboard_scopes)


@dataclass(slots=True)
class _PendingSignalFrame:
    notifications: dict[str, bool] = field(default_factory=dict)
    wakeups: list[str] = field(default_factory=list)
    cancels: list[str] = field(default_factory=list)
    blackboard_scopes: list[tuple[str | None, str | None]] = field(default_factory=list)

    def merge_from(self, other: "_PendingSignalFrame") -> None:
        for rid, is_terminal in other.notifications.items():
            self.notifications[rid] = self.notifications.get(rid, False) or is_terminal
        for reason in other.wakeups:
            if reason and reason not in self.wakeups:
                self.wakeups.append(reason)
        for rid in other.cancels:
            if rid and rid not in self.cancels:
                self.cancels.append(rid)
        for scope in other.blackboard_scopes:
            if scope not in self.blackboard_scopes:
                self.blackboard_scopes.append(scope)


def _ensure_post_commit_signal_hooks(db: AsyncSession) -> None:
    if db.info.get("_run_signals_hooked"):
        return
    sync_session = getattr(db, "sync_session", None)
    if sync_session is None:
        return
    db.info["_run_signals_hooked"] = True

    def _on_after_commit(session: Any) -> None:
        session.info["_run_signals_last_tx_committed"] = True

    def _on_after_rollback(session: Any) -> None:
        session.info["_run_signals_last_tx_committed"] = False

    def _on_after_transaction_end(session: Any, transaction: Any) -> None:
        frames: dict[int, _PendingSignalFrame] = session.info.setdefault("_post_commit_signal_frames", {})
        committed = bool(session.info.pop("_run_signals_last_tx_committed", False))
        tx_id = id(transaction)
        if not committed:
            frames.pop(tx_id, None)
            if not getattr(transaction, "nested", False) and getattr(transaction, "parent", None) is None:
                frames.clear()
            return
        frame = frames.pop(tx_id, None)
        if frame is None:
            return
        if getattr(transaction, "nested", False):
            parent = getattr(transaction, "parent", None)
            target_key = id(parent) if parent is not None else 0
        else:
            target_key = 0
        target = frames.setdefault(target_key, _PendingSignalFrame())
        target.merge_from(frame)

    event.listen(sync_session, "after_commit", _on_after_commit)
    event.listen(sync_session, "after_rollback", _on_after_rollback)
    event.listen(sync_session, "after_transaction_end", _on_after_transaction_end)


def _current_signal_frame(db: AsyncSession) -> _PendingSignalFrame:
    _ensure_post_commit_signal_hooks(db)
    sync_session = getattr(db, "sync_session", None)
    tx = (
        (sync_session.get_nested_transaction() or sync_session.get_transaction())
        if sync_session is not None
        else None
    )
    frame_key = id(tx) if tx is not None else 0
    frames: dict[int, _PendingSignalFrame] = db.info.setdefault("_post_commit_signal_frames", {})
    return frames.setdefault(frame_key, _PendingSignalFrame())


def queue_run_notification(db: AsyncSession, run_id: str, *, terminal: bool = False) -> None:
    if not run_id:
        return
    frame = _current_signal_frame(db)
    frame.notifications[run_id] = frame.notifications.get(run_id, False) or bool(terminal)


def queue_worker_wakeup(db: AsyncSession, reason: str = "run_ready") -> None:
    """记录事务提交后需唤醒空闲 Worker 的可认领事件原因（回滚自动丢弃）。"""
    if not reason:
        return
    frame = _current_signal_frame(db)
    if reason not in frame.wakeups:
        frame.wakeups.append(reason)


def queue_run_cancel_signal(db: AsyncSession, run_id: str) -> None:
    """记录事务提交后需向持有租约的 Worker 广播的实时取消信号（回滚自动丢弃）。"""
    if not run_id:
        return
    frame = _current_signal_frame(db)
    if run_id not in frame.cancels:
        frame.cancels.append(run_id)


def queue_blackboard_revision(
    db: AsyncSession,
    *,
    session_id: str | None = None,
    project_id: str | None = None,
) -> None:
    """记录事务提交后需递增的黑板修订号作用域（回滚自动丢弃，避免未提交态提前推进修订号）。"""
    cleaned_sid = (session_id or "").strip() or None
    cleaned_pid = (project_id or "").strip() or None
    if cleaned_sid is None and cleaned_pid is None:
        return
    scope = (cleaned_sid, cleaned_pid)
    frame = _current_signal_frame(db)
    if scope not in frame.blackboard_scopes:
        frame.blackboard_scopes.append(scope)


def clear_post_commit_signals(db: AsyncSession) -> None:
    """显式清空当前会话上所有未提交或未刷出的后置信号。"""
    db.info.pop("_post_commit_signal_frames", None)


def pop_post_commit_signals(db: AsyncSession) -> PostCommitSignals:
    """提取并清空当前会话已登记的后置信号（提交前回滚的事务帧已被钩子自动清除）。"""
    frames: dict[int, _PendingSignalFrame] = db.info.pop("_post_commit_signal_frames", {})
    if not frames:
        return PostCommitSignals()
    merged = _PendingSignalFrame()
    for frame in frames.values():
        merged.merge_from(frame)
    return PostCommitSignals(
        notifications=dict(merged.notifications),
        wakeups=tuple(merged.wakeups),
        cancels=tuple(merged.cancels),
        blackboard_scopes=tuple(merged.blackboard_scopes),
    )


async def _dispatch_control_signals(signals: PostCommitSignals, *, redis_enabled: bool = False) -> None:
    for session_id, project_id in signals.blackboard_scopes:
        await bump_blackboard_scopes(
            session_id=session_id,
            project_id=project_id,
            redis_enabled=redis_enabled,
        )
    for rid in signals.cancels:
        await notify_run_cancel(rid, redis_enabled=redis_enabled)
    for reason in signals.wakeups:
        await notify_worker_wakeup(reason, redis_enabled=redis_enabled)


async def flush_post_commit_signals(
    sessions: async_sessionmaker[AsyncSession],
    signals: PostCommitSignals,
    *,
    redis_enabled: bool = False,
) -> None:
    """在事务提交后推送运行通知、黑板修订号、实时取消信号与按需 Worker 唤醒。"""
    if not signals:
        return
    if signals.notifications:
        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with system_cross_tenant_scope("flush_post_commit_signals"):
                async with sessions() as db:
                    seqs = await get_event_seqs(db, list(signals.notifications))
        else:
            async with sessions() as db:
                seqs = await get_event_seqs(db, list(signals.notifications))
        for rid, is_terminal in signals.notifications.items():
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_terminal, redis_enabled=redis_enabled)
    await _dispatch_control_signals(signals, redis_enabled=redis_enabled)


async def drain_run_notifications(db: AsyncSession, *, redis_enabled: bool = False) -> None:
    signals = pop_post_commit_signals(db)
    if not signals:
        return
    if signals.notifications:
        seqs = await get_event_seqs(db, list(signals.notifications))
        for rid, is_terminal in signals.notifications.items():
            await notify_run_event(rid, seqs.get(rid, 0), terminal=is_terminal, redis_enabled=redis_enabled)
    await _dispatch_control_signals(signals, redis_enabled=redis_enabled)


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


async def _append_delivery(db: AsyncSession, run: AgentRun, final_text: str | None) -> None:
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.DELIVERY_COMPLETED,
            state=RunState.COMPLETED,
            details={
                "version": 1,
                "final_text": final_text,
            },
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
    await _append_delivery(db, completed, effective_final_text)
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    return completed


async def detach_interrupted_run(
    db: AsyncSession,
    run_id: str,
    *,
    final_text: str,
    now: datetime | None = None,
) -> AgentRun:
    """将处于 INTERRUPTED（等待子代理）的主运行平滑收尾为 COMPLETED 并释放 active_thread_id，不提交未闭合检查点。"""
    if not final_text.strip() or len(final_text) > 262144:
        raise ValueError("交接回复为空或超过长度限制")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if run.state != RunState.INTERRUPTED:
        raise RunConflictError("仅允许对等待中断中的运行执行转后台收尾")
    completed_at = now or shanghai_now(naive=True)
    completed = await transition_run_state(
        db,
        run,
        RunState.COMPLETED,
        now=completed_at,
        notify_listeners=False,
    )
    # 显式清空 checkpoint_id 且不写入 committed_checkpoint_id，由下一轮主运行的 reconcile_checkpoint 自动愈合未闭合工具磁带
    await db.execute(update(AgentRun).where(AgentRun.id == completed.id).values(checkpoint_id=None).execution_options(synchronize_session=False))
    completed.checkpoint_id = None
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
    return await transition_run_state(
        db,
        run,
        RunState.FAILED,
        now=shanghai_now(naive=True),
        attempt=attempt,
        failure_code=failure_code,
        checkpoint_id=checkpoint_id,
    )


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
    return await transition_run_state(
        db,
        run,
        RunState.TIMED_OUT,
        now=shanghai_now(naive=True),
        attempt=attempt,
        failure_code=failure_code,
    )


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
        execution_phase=_interrupt_kind_to_execution_phase(normalized_kind),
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
        run, require_expired_lease, require_cancel_deadline_expired = await _verify_orphan_takeover_authority(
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


async def enqueue_run_steering(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    content: str,
    *,
    sender_name: str | None = None,
) -> tuple[AgentRun, dict[str, object]]:
    """向未结束的运行任务追加用户中途引导指令（通过 version 乐观锁防并发丢消息，支持空间多人署名引导）。"""
    cleaned = content.strip() if isinstance(content, str) else ""
    if not cleaned or len(cleaned) > 32768:
        raise ValueError("引导消息不能为空且不能超过 32768 字符")
    run, decision = await get_accessible_run(db, run_id, owner_id)
    if not decision.can_steer:
        raise PermissionError(decision.denial_reason or "当前用户无权向该运行追加引导指令")
    entry: dict[str, object] = {
        "id": str(uuid4()),
        "content": cleaned,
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
            seq = await allocate_event_sequences(db, run.id, 1)
            event_details: dict[str, object] = {
                "version": 1,
                "steering_id": entry["id"],
                "char_count": len(cleaned),
                "created_at": entry["created_at"],
                "sender_user_id": owner_id,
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
                    content=cleaned,
                    details=event_details,
                )
            )
            await db.flush()
            queue_run_notification(db, run.id)
            return run, entry
        await db.refresh(run)
    raise RunConflictError("运行状态持续变化，追加引导指令失败")


async def peek_run_steering(db: AsyncSession, run_id: str, attempt: AttemptRef) -> list[dict]:
    """只读查询当前持租约运行上的待注入引导消息（无待办时不触发写事务）。"""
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
    return [item for item in raw if isinstance(item, dict) and isinstance(item.get("id"), str) and isinstance(item.get("content"), str)]


class RootBudgetExceededError(ValueError):
    """根任务累计动作配额已耗尽（含已结算、预留中与 UNKNOWN 待核对占用）。"""


async def resolve_root_run_id(db: AsyncSession, run_id: str) -> str:
    """沿 parent_run_id 链向上定位根运行 ID（防环上限 16 跳）。"""
    current_id = run_id
    visited: set[str] = set()
    for _ in range(16):
        if current_id in visited:
            break
        visited.add(current_id)
        parent_id = await db.scalar(select(AgentRun.parent_run_id).where(AgentRun.id == current_id))
        if not parent_id:
            return current_id
        current_id = str(parent_id)
    return current_id


async def initialize_root_budget(
    db: AsyncSession,
    root_run_id: str,
    *,
    max_total_actions: int | None = None,
    max_model_calls: int | None = None,
    max_total_tokens: int | None = None,
) -> RootUsageBudgetTracker:
    """显式初始化或调整根任务的持久化配额上限（保留已有累计结算、预留与 UNKNOWN 待核对占用）。"""
    root = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if root is None:
        raise RunNotFoundError("根运行不存在")
    default_actions = int(max_total_actions) if max_total_actions is not None else DEFAULT_ROOT_MAX_TOTAL_ACTIONS
    tracker = RootUsageBudgetTracker.from_dict(
        root.root_budget_state,
        default_max_total_actions=default_actions,
    )
    if max_total_actions is not None:
        tracker.max_total_actions = max(1, int(max_total_actions))
    if max_model_calls is not None:
        tracker.max_model_calls = max(1, int(max_model_calls))
    if max_total_tokens is not None:
        tracker.max_total_tokens = max(1, int(max_total_tokens))
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def load_root_budget_tracker(db: AsyncSession, *, run_id: str) -> RootUsageBudgetTracker | None:
    """只读加载所属根任务的累计预算核算器快照。"""
    root_id = await resolve_root_run_id(db, run_id)
    raw = await db.scalar(select(AgentRun.root_budget_state).where(AgentRun.id == root_id))
    if raw is None:
        exists = await db.scalar(select(AgentRun.id).where(AgentRun.id == root_id))
        if exists is None:
            return None
    return RootUsageBudgetTracker.from_dict(raw, default_max_total_actions=DEFAULT_ROOT_MAX_TOTAL_ACTIONS)


async def reserve_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    units: int = 1,
    max_total_actions: int | None = None,
    locked_root: AgentRun | None = None,
) -> tuple[bool, RootUsageBudgetTracker]:
    """在根运行行锁（FOR UPDATE）下原子校验并预留根任务操作配额，阻止多 Worker 并发超发。"""
    if locked_root is not None:
        root = locked_root
    else:
        root_id = await resolve_root_run_id(db, run_id)
        root = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == root_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    if root is None:
        raise RunNotFoundError("根运行不存在")
    default_max = int(max_total_actions) if max_total_actions is not None else DEFAULT_ROOT_MAX_TOTAL_ACTIONS
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=default_max)
    ok = tracker.reserve(action_id, units=units)
    if ok:
        root.root_budget_state = tracker.to_dict()
        await db.flush()
    return ok, tracker


async def settle_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
    actual_units: int = 1,
    unknown: bool = False,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁下按 action_id 幂等结算实际用量，或在 UNKNOWN 时持续保留待核对额度。"""
    root_id = await resolve_root_run_id(db, run_id)
    root = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=DEFAULT_ROOT_MAX_TOTAL_ACTIONS)
    tracker.settle(action_id, actual_units=actual_units, unknown=unknown)
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def release_root_budget_action(
    db: AsyncSession,
    *,
    run_id: str,
    action_id: str,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁下释放未实际发出的预留配额（如 NOT_SENT 失败或取消前回收）。"""
    root_id = await resolve_root_run_id(db, run_id)
    root = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=DEFAULT_ROOT_MAX_TOTAL_ACTIONS)
    tracker.release(action_id)
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def reserve_root_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    calls: int = 1,
    locked_root: AgentRun | None = None,
) -> tuple[bool, str | None, RootUsageBudgetTracker | None]:
    """在根运行行锁（FOR UPDATE）下原子检查根任务累计模型调用与 Token 预算并按 op_id 预留本次调用额度。"""
    if locked_root is not None:
        root = locked_root
    else:
        root_id = await resolve_root_run_id(db, run_id)
        root = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == root_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    if root is None:
        return True, None, None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=DEFAULT_ROOT_MAX_TOTAL_ACTIONS)
    ok, reason = tracker.reserve_model_call(op_id, calls=calls)
    if ok:
        root.root_budget_state = tracker.to_dict()
        await db.flush()
    return ok, reason, tracker


async def settle_root_model_usage(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
    model_calls: int = 0,
    total_tokens: int = 0,
    steps: int = 0,
    locked_root: AgentRun | None = None,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁下按 op_id 幂等汇总父/子运行模型调用次数、Token 消耗与步骤数到根任务预算。"""
    if locked_root is not None:
        root = locked_root
    else:
        root_id = await resolve_root_run_id(db, run_id)
        root = await db.scalar(
            select(AgentRun)
            .where(AgentRun.id == root_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=DEFAULT_ROOT_MAX_TOTAL_ACTIONS)
    tracker.settle_model_usage(
        op_id,
        model_calls=model_calls,
        total_tokens=total_tokens,
        steps=steps,
    )
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


async def release_root_model_call(
    db: AsyncSession,
    *,
    run_id: str,
    op_id: str,
) -> RootUsageBudgetTracker | None:
    """在根运行行锁下释放未完成的模型调用预留额度。"""
    root_id = await resolve_root_run_id(db, run_id)
    root = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == root_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if root is None:
        return None
    tracker = RootUsageBudgetTracker.from_dict(root.root_budget_state, default_max_total_actions=DEFAULT_ROOT_MAX_TOTAL_ACTIONS)
    tracker.release_model_call(op_id)
    root.root_budget_state = tracker.to_dict()
    await db.flush()
    return tracker


@dataclass(frozen=True, slots=True)
class SessionRunsCancelResult:
    """会话级批量取消领域命令返回摘要。"""

    cancelled_main_run_ids: tuple[str, ...]
    cancelled_subagent_run_ids: tuple[str, ...]
    active_cancelling_count: int


async def cancel_session_runs_batch(
    db: AsyncSession,
    *,
    main_runs: Sequence[AgentRun],
    subagent_runs: Sequence[AgentRun] = (),
    actor_id: int,
    now: datetime,
    cancel_grace_seconds: int,
    failure_code: str = "user_cancelled",
) -> SessionRunsCancelResult:
    """会话级批量取消唯一写入口：先取消子任务再取消主任务，统一处理 RUNNING 宽限期与 QUEUED/INTERRUPTED 直接终结。"""
    cancelled_main: list[str] = []
    cancelled_sub: list[str] = []
    active_cancelling = 0
    cancel_deadline = now + timedelta(seconds=max(1, int(cancel_grace_seconds)))

    ordered_targets: list[tuple[AgentRun, bool]] = [
        *((r, False) for r in subagent_runs),
        *((r, True) for r in main_runs),
    ]
    for target_run, is_main in ordered_targets:
        bucket = cancelled_main if is_main else cancelled_sub
        for _ in range(5):
            if target_run.state == RunState.CANCELLED:
                if target_run.id not in bucket:
                    bucket.append(target_run.id)
                break
            if target_run.state in TERMINAL_STATES:
                break
            if target_run.state == RunState.CANCEL_REQUESTED:
                if target_run.cancel_deadline_at is None:
                    await db.execute(
                        update(AgentRun)
                        .where(
                            AgentRun.id == target_run.id,
                            AgentRun.tenant_id == int(target_run.tenant_id),
                            AgentRun.state == RunState.CANCEL_REQUESTED,
                            AgentRun.cancel_deadline_at.is_(None),
                        )
                        .values(cancel_deadline_at=cancel_deadline)
                        .execution_options(synchronize_session=False)
                    )
                    target_run.cancel_deadline_at = cancel_deadline
                queue_run_cancel_signal(db, target_run.id)
                queue_run_notification(db, target_run.id, terminal=False)
                if target_run.id not in bucket:
                    bucket.append(target_run.id)
                active_cancelling += 1
                break
            if target_run.state == RunState.RUNNING:
                try:
                    updated = await transition_run_state(
                        db,
                        target_run,
                        RunState.CANCEL_REQUESTED,
                        now=now,
                        cancel_grace_seconds=cancel_grace_seconds,
                    )
                except RunConflictError:
                    await db.refresh(target_run)
                    continue
                queue_run_cancel_signal(db, updated.id)
                queue_run_notification(db, updated.id, terminal=False)
                if updated.id not in bucket:
                    bucket.append(updated.id)
                active_cancelling += 1
                break
            await db.execute(
                update(RunInterrupt)
                .where(
                    RunInterrupt.run_id == target_run.id,
                    RunInterrupt.state == InterruptState.PENDING,
                    RunInterrupt.is_deleted == 0,
                )
                .values(state=InterruptState.CANCELLED, resolved_by=actor_id, resolved_at=now)
                .execution_options(synchronize_session=False)
            )
            try:
                updated = await transition_run_state(
                    db,
                    target_run,
                    RunState.CANCELLED,
                    now=now,
                    failure_code=failure_code,
                )
            except RunConflictError:
                await db.refresh(target_run)
                continue
            queue_run_notification(db, updated.id, terminal=True)
            if updated.id not in bucket:
                bucket.append(updated.id)
            break

    return SessionRunsCancelResult(
        cancelled_main_run_ids=tuple(cancelled_main),
        cancelled_subagent_run_ids=tuple(cancelled_sub),
        active_cancelling_count=active_cancelling,
    )


async def soft_delete_runs_batch(
    db: AsyncSession,
    *,
    run_ids: Sequence[str],
) -> int:
    """回退会话时受控软删运行记录的唯一写入口。"""
    unique_ids = list(dict.fromkeys(str(rid).strip() for rid in run_ids if str(rid).strip()))
    if not unique_ids:
        return 0
    res = await db.execute(
        update(AgentRun)
        .where(AgentRun.id.in_(unique_ids), AgentRun.is_deleted == 0)
        .values(is_deleted=1)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def transfer_supervised_runs_on_handoff(
    db: AsyncSession,
    *,
    descendant_ids: Sequence[str],
    direct_child_ids: Sequence[str],
    target_session_id: str,
    target_cancel_epoch: int,
    target_parent_run_id: str | None,
) -> int:
    """受控转交时原子迁移在途后代运行与直接子任务监督归属的唯一写入口。"""
    unique_descendants = list(dict.fromkeys(str(rid).strip() for rid in descendant_ids if str(rid).strip()))
    unique_direct = list(dict.fromkeys(str(rid).strip() for rid in direct_child_ids if str(rid).strip()))
    if not unique_descendants:
        return 0
    child_res = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id.in_(unique_descendants),
            AgentRun.is_deleted == 0,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
        .values(
            session_id=target_session_id,
            delivery_target_session_id=target_session_id,
            execution_mode=RunExecutionMode.BACKGROUND.value,
            cancel_epoch=int(target_cancel_epoch),
        )
        .execution_options(synchronize_session=False)
    )
    moved = int(child_res.rowcount or 0)
    if unique_direct:
        await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id.in_(unique_direct),
                AgentRun.is_deleted == 0,
                AgentRun.state.not_in(TERMINAL_STATES),
            )
            .values(parent_run_id=target_parent_run_id)
            .execution_options(synchronize_session=False)
        )
    return moved


async def set_run_execution_mode(
    db: AsyncSession,
    *,
    execution_mode: RunExecutionMode | str,
    run_ids: Sequence[str] | None = None,
    parent_run_id: str | None = None,
) -> int:
    """受控切换运行执行模式（SYNC / BACKGROUND）的唯一写入口。"""
    normalized_mode = RunExecutionMode(execution_mode).value
    conditions: list[ColumnElement[bool]] = [AgentRun.is_deleted == 0]
    if run_ids is not None:
        unique_ids = list(dict.fromkeys(str(rid).strip() for rid in run_ids if str(rid).strip()))
        if not unique_ids:
            return 0
        conditions.append(AgentRun.id.in_(unique_ids))
    elif parent_run_id is not None:
        conditions.append(AgentRun.parent_run_id == parent_run_id)
    else:
        raise ValueError("必须指定 run_ids 或 parent_run_id")
    res = await db.execute(
        update(AgentRun)
        .where(*conditions)
        .values(execution_mode=normalized_mode)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def update_run_wait_dependencies(
    db: AsyncSession,
    *,
    run_id: str,
    dependency_ids: Sequence[str],
    merge: bool = True,
) -> list[str]:
    """受控写入运行多等待 DAG 依赖列表的唯一写入口。"""
    waiter = await db.get(AgentRun, run_id)
    if waiter is None or waiter.is_deleted != 0:
        raise RunNotFoundError("等待方运行不存在")
    normalized = list(dict.fromkeys(str(dep).strip() for dep in dependency_ids if str(dep).strip()))
    if merge:
        updated_deps = list(dict.fromkeys([*(waiter.wait_dependency_ids or ()), *normalized]))
    else:
        updated_deps = normalized
    await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == waiter.id,
            AgentRun.tenant_id == int(waiter.tenant_id),
            AgentRun.is_deleted == 0,
        )
        .values(wait_dependency_ids=updated_deps)
        .execution_options(synchronize_session=False)
    )
    waiter.wait_dependency_ids = updated_deps
    return updated_deps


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


async def bind_run_delivery_target(
    db: AsyncSession,
    *,
    run_id: str,
    delivery_target_session_id: str | None,
    request_key: str | None = None,
) -> bool:
    """受控绑定运行的投递目标会话（及可选确定性请求幂等键），消除外部模块直改 AgentRun。"""
    values: dict[str, Any] = {"delivery_target_session_id": delivery_target_session_id}
    if request_key is not None:
        if not request_key or len(request_key) > 128:
            raise ValueError("无效的运行提交幂等键")
        values["request_key"] = request_key
    res = await db.execute(
        update(AgentRun)
        .where(AgentRun.id == run_id, AgentRun.is_deleted == 0)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0) == 1
