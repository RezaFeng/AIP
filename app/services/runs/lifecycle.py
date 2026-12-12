from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from types import EllipsisType
from uuid import uuid4

from sqlalchemy import and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunCallFailure,
    RunEventType,
    RunExecutionMode,
    RunModelFailureReason,
    RunRuntimeFailureReason,
    RunState,
    RunTimeoutReason,
    RunTriggerSource,
)
from app.core.enums.tool import BuiltinCapability, ToolInvocationState
from app.core.settings import ArtifactStorageSettings, RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, RunInterrupt
from app.models.tool import ToolInvocation
from app.schemas.task_list import reconcile_task_list_for_terminal_state
from app.services.runs.hooks import (
    TraceSpanEnd,
    TraceSpanStart,
    emit_instant_span,
    emit_span_end,
    emit_span_start,
    interrupt_span_id,
    iter_run_claim_guards,
    iter_run_completion_hooks,
    iter_run_state_listeners,
    new_trace_id,
    now_ms,
    run_root_span_id,
    validate_checkpoint_thread_owner,
    write_committed_checkpoint,
)
from app.services.runs.streaming.bus import notify_run_cancel, notify_run_event, notify_worker_wakeup


class RunConflictError(Exception):
    pass


class RunNotFoundError(Exception):
    pass


class LeaseMonitorError(Exception):
    pass


class ModelCallBudgetExceeded(Exception):
    pass


class TokenBudgetExceeded(Exception):
    pass


class ToolCallBudgetExceeded(Exception):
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
    dialect = db.get_bind().dialect.name
    if dialect == "mysql":
        current = await db.scalar(
            select(AgentRunEventSequence.latest_seq).where(AgentRunEventSequence.run_id == run_id).with_for_update(),
        )
        if current is None:
            raise RunConflictError("运行事件序列不存在")
        await db.execute(
            update(AgentRunEventSequence)
            .where(AgentRunEventSequence.run_id == run_id)
            .values(latest_seq=current + count)
            .execution_options(synchronize_session=False),
        )
        return int(current) + 1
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
ALLOWED_TRANSITIONS = {
    RunState.QUEUED: frozenset({RunState.RUNNING, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.RUNNING: frozenset({RunState.INTERRUPTED, RunState.COMPLETED, RunState.FAILED, RunState.CANCEL_REQUESTED, RunState.TIMED_OUT}),
    RunState.INTERRUPTED: frozenset({RunState.RUNNING, RunState.COMPLETED, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.CANCEL_REQUESTED: frozenset({RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT}),
}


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
    prompt_version: int | None = None,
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
    max_model_calls: int | None = None,
    max_total_tokens: int | None = None,
    max_tool_calls: int | None = None,
    require_mcp_approval: bool = False,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentRun:
    if owner_id <= 0 or request_key is not None and (not request_key or len(request_key) > 128):
        raise ValueError("无效的运行所有者或提交键")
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
        trigger_source
        if trigger_source is not None
        else (RunTriggerSource.DELEGATION.value if parent_run_id is not None else RunTriggerSource.USER.value)
    ).value
    normalized_execution_mode = RunExecutionMode(execution_mode).value
    raw_capabilities = (
        [BuiltinCapability.CODE_EXECUTION.value]
        if agent_builtin_capabilities is None
        else agent_builtin_capabilities
    )
    normalized_capabilities = list(dict.fromkeys(BuiltinCapability(item).value for item in raw_capabilities))
    normalized_mentions = list(dict.fromkeys(int(item) for item in (mentioned_agent_ids or ()) if int(item) > 0))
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
    if max_model_calls is not None and not 1 <= max_model_calls <= 2000:
        raise ValueError("模型调用次数上限必须在 1 到 2000 之间")
    if max_total_tokens is not None and not 1 <= max_total_tokens <= 10_000_000:
        raise ValueError("总 Token 上限必须在 1 到 10000000 之间")
    if max_tool_calls is not None and not 1 <= max_tool_calls <= 2000:
        raise ValueError("工具调用次数上限必须在 1 到 2000 之间")
    if request_key is not None:
        existing = await db.scalar(select(AgentRun).where(AgentRun.owner_id == owner_id, AgentRun.request_key == request_key))
        if existing is not None:
            if (
                existing.agent_id != agent_id
                or existing.model_id != model_id
                or existing.session_id != session_id
                or existing.agent_config_version != agent_config_version
                or existing.agent_system_prompt != agent_system_prompt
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
                or existing.max_model_calls != max_model_calls
                or existing.max_total_tokens != max_total_tokens
                or existing.max_tool_calls != max_tool_calls
                or existing.require_mcp_approval != require_mcp_approval
                or thread_id is not None
                and existing.thread_id != thread_id
            ):
                raise RunConflictError("同一提交键的运行配置不一致")
            if input_text is not None:
                saved_input = await db.scalar(
                    select(AgentRunMessage.content).where(AgentRunMessage.run_id == existing.id, AgentRunMessage.role == MessageRole.USER),
                )
                if saved_input != input_text:
                    raise RunConflictError("同一提交键的用户输入不一致")
            return existing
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
        )
        if owner_verdict is False:
            raise RunConflictError("会话或检查点线程不可用")
        thread_owner = await db.scalar(select(AgentRun.owner_id).where(AgentRun.thread_id == thread_id).limit(1))
        if thread_owner is not None and thread_owner != owner_id:
            raise RunConflictError("检查点线程不属于当前用户")
        if thread_owner is None and session_id is None and owner_verdict is not True:
            raise RunConflictError("检查点线程不属于当前用户")
        if session_id is not None:
            other_run = await db.scalar(
                select(AgentRun.id).where(AgentRun.thread_id == thread_id, or_(AgentRun.session_id.is_(None), AgentRun.session_id != session_id)).limit(1),
            )
            if other_run is not None:
                raise RunConflictError("检查点线程不属于当前会话")
        active_run = await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == thread_id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
        if active_run is not None:
            raise RunConflictError("同一检查点线程已有未结束的运行")
    now = shanghai_now(naive=True)
    trace_id: str | None = None
    if parent_run_id is not None:
        trace_id = await db.scalar(select(AgentRun.trace_id).where(AgentRun.id == parent_run_id))
    if not trace_id:
        trace_id = new_trace_id()
    run = AgentRun(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=agent_id,
        model_id=model_id,
        thread_id=thread_id or str(uuid4()),
        session_id=session_id,
        parent_run_id=parent_run_id,
        trace_id=trace_id,
        trigger_source=normalized_trigger_source,
        execution_mode=normalized_execution_mode,
        display_name=display_name[:128] if display_name else None,
        agent_config_version=agent_config_version,
        agent_system_prompt=agent_system_prompt,
        prompt_version=prompt_version,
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
        version=0,
        max_model_calls=max_model_calls,
        model_call_count=0,
        max_total_tokens=max_total_tokens,
        reported_total_tokens=0,
        max_tool_calls=max_tool_calls,
        require_mcp_approval=require_mcp_approval,
        tool_call_count=0,
        automation_id=automation_id,
        automation_approval_policy=automation_approval_policy,
    )
    run.active_thread_id = run.thread_id
    db.add(run)
    db.add(AgentRunEventSequence(run_id=run.id, latest_seq=1))
    db.add(AgentRunEvent(run_id=run.id, sequence=1, protocol_version=1, event_type=RunEventType.STATE, state=RunState.QUEUED))
    if input_text is not None:
        db.add(AgentRunMessage(run_id=run.id, owner_id=owner_id, role=MessageRole.USER, content=input_text))
    await db.flush()
    return run


async def reserve_model_call(db: AsyncSession, run_id: str, lease_token: str) -> None:
    now = shanghai_now(naive=True)
    statement = (
        update(AgentRun)
        .where(
            AgentRun.id == run_id,
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
            or_(AgentRun.max_model_calls.is_(None), AgentRun.model_call_count < AgentRun.max_model_calls),
            or_(AgentRun.max_total_tokens.is_(None), AgentRun.reported_total_tokens < AgentRun.max_total_tokens),
        )
        .values(model_call_count=AgentRun.model_call_count + 1)
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount == 1:
        return
    run = await db.get(AgentRun, run_id)
    if (
        run is not None
        and run.state == RunState.RUNNING
        and run.lease_token == lease_token
        and run.lease_expires_at is not None
        and run.lease_expires_at > now
        and run.max_total_tokens is not None
        and run.reported_total_tokens >= run.max_total_tokens
    ):
        raise TokenBudgetExceeded("总 Token 用量已达上限")
    if (
        run is not None
        and run.state == RunState.RUNNING
        and run.lease_token == lease_token
        and run.lease_expires_at is not None
        and run.lease_expires_at > now
        and run.max_model_calls is not None
        and run.model_call_count >= run.max_model_calls
    ):
        raise ModelCallBudgetExceeded("模型调用次数已达上限")
    raise RunConflictError("执行器租约已失效")


async def record_model_tokens(db: AsyncSession, run_id: str, lease_token: str, tokens: int) -> bool:
    if type(tokens) is not int or tokens < 0:
        raise ValueError("无效的上游 Token 用量")
    now = shanghai_now(naive=True)
    statement = (
        update(AgentRun)
        .where(AgentRun.id == run_id, AgentRun.state == RunState.RUNNING, AgentRun.lease_token == lease_token, AgentRun.lease_expires_at > now)
        .values(reported_total_tokens=AgentRun.reported_total_tokens + tokens)
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    run = await db.get(AgentRun, run_id)
    await db.refresh(run)
    return run.max_total_tokens is not None and run.reported_total_tokens > run.max_total_tokens


async def reserve_tool_call(db: AsyncSession, run_id: str, lease_token: str) -> None:
    now = shanghai_now(naive=True)
    statement = (
        update(AgentRun)
        .where(
            AgentRun.id == run_id,
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
            or_(AgentRun.max_tool_calls.is_(None), AgentRun.tool_call_count < AgentRun.max_tool_calls),
        )
        .values(tool_call_count=AgentRun.tool_call_count + 1)
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount == 1:
        return
    run = await db.get(AgentRun, run_id)
    if (
        run is not None
        and run.state == RunState.RUNNING
        and run.lease_token == lease_token
        and run.lease_expires_at is not None
        and run.lease_expires_at > now
        and run.max_tool_calls is not None
        and run.tool_call_count >= run.max_tool_calls
    ):
        raise ToolCallBudgetExceeded("工具调用次数已达上限")
    raise RunConflictError("执行器租约已失效")


async def get_owned_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.owner_id == owner_id))
    if run is None:
        raise RunNotFoundError("运行不存在")
    return run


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
    lease_token: str | None = None,
    lease_seconds: int | None = None,
    checkpoint_id: str | None = None,
    failure_code: str | None = None,
    require_lease: bool = False,
    require_expired_lease: bool = False,
    notify_listeners: bool = True,
) -> AgentRun:
    if state not in ALLOWED_TRANSITIONS.get(run.state, ()):
        raise RunConflictError("不允许的运行状态转换")
    if require_lease and (not lease_token or run.lease_token != lease_token or run.lease_expires_at is None or run.lease_expires_at <= now):
        raise RunConflictError("执行器租约已失效")
    if require_expired_lease and (run.state != RunState.RUNNING or run.lease_expires_at is None or run.lease_expires_at > now):
        raise RunConflictError("运行租约尚未过期")
    if lease_seconds is not None and lease_seconds <= 0:
        raise ValueError("租约时长必须大于零")
    values = {
        "state": state,
        "version": run.version + 1,
        "lease_token": lease_token if state == RunState.RUNNING else run.lease_token if state == RunState.CANCEL_REQUESTED else None,
        "lease_expires_at": (
            now + timedelta(seconds=lease_seconds)
            if state == RunState.RUNNING and lease_seconds
            else run.lease_expires_at
            if state == RunState.CANCEL_REQUESTED
            else None
        ),
        "heartbeat_at": now if state == RunState.RUNNING else run.heartbeat_at,
        "checkpoint_id": checkpoint_id if checkpoint_id is not None else run.checkpoint_id,
        "failure_code": failure_code,
        "active_thread_id": None if state in TERMINAL_STATES else run.active_thread_id,
        "finished_at": (run.finished_at or now) if state in TERMINAL_STATES else run.finished_at,
    }
    if state in TERMINAL_STATES and run.task_list is not None:
        reconciled, changed = reconcile_task_list_for_terminal_state(run.task_list, state)
        if changed:
            values["task_list"] = reconciled
    statement = update(AgentRun).where(AgentRun.id == run.id, AgentRun.version == run.version, AgentRun.state == run.state)
    if require_lease:
        statement = statement.where(AgentRun.lease_token == lease_token, AgentRun.lease_expires_at > now)
    if require_expired_lease:
        statement = statement.where(AgentRun.lease_expires_at <= now)
    if run.state == RunState.QUEUED and state == RunState.RUNNING:
        statement = statement.where(or_(AgentRun.queue_expires_at.is_(None), AgentRun.queue_expires_at > now))
    if run.state == RunState.QUEUED and state == RunState.TIMED_OUT:
        statement = statement.where(AgentRun.queue_expires_at <= now)
    result = await db.execute(statement.values(**values).execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("运行状态已被其他执行器更新")
    if state in TERMINAL_STATES:
        await db.execute(
            update(ToolInvocation)
            .where(ToolInvocation.run_id == run.id, ToolInvocation.state == ToolInvocationState.RUNNING)
            .values(state=ToolInvocationState.UNKNOWN, failure_code="run_terminated"),
        )
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.STATE,
            state=state,
            failure_code=failure_code,
        ),
    )
    await db.flush()
    await db.refresh(run)
    if notify_listeners:
        for listener in iter_run_state_listeners():
            await listener(db, run, state, now)
    return run


async def cancel_queued_run(db: AsyncSession, run: AgentRun, *, now: datetime, failure_code: str) -> AgentRun:
    return await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code=failure_code)


async def claim_run(db: AsyncSession, run_id: str, *, lease_seconds: int = 30) -> AgentRun:
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    return await transition_run_state(db, run, RunState.RUNNING, now=shanghai_now(naive=True), lease_token=str(uuid4()), lease_seconds=lease_seconds)


async def list_child_runs(db: AsyncSession, parent_run_id: str, owner_id: int) -> list[AgentRun]:
    return list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.parent_run_id == parent_run_id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time, AgentRun.id)
            )
        ).all()
    )


@dataclass(frozen=True, slots=True)
class PostCommitSignals:
    """事务提交后需异步推送的强类型信号集合（流事件通知、Worker 唤醒、实时取消、追踪 Span）。"""

    notifications: dict[str, bool] = field(default_factory=dict)
    wakeups: tuple[str, ...] = ()
    cancels: tuple[str, ...] = ()
    trace_span_starts: tuple[TraceSpanStart, ...] = ()
    trace_instant_spans: tuple[tuple[TraceSpanStart, str, str | None], ...] = ()
    trace_span_ends: tuple[TraceSpanEnd, ...] = ()

    def __bool__(self) -> bool:
        return bool(
            self.notifications
            or self.wakeups
            or self.cancels
            or self.trace_span_starts
            or self.trace_instant_spans
            or self.trace_span_ends
        )


def queue_run_notification(db: AsyncSession, run_id: str, *, terminal: bool = False) -> None:
    pending: dict[str, bool] = db.info.setdefault("_pending_run_notifications", {})
    pending[run_id] = pending.get(run_id, False) or terminal


def queue_worker_wakeup(db: AsyncSession, reason: str = "run_ready") -> None:
    """记录事务提交后需唤醒空闲 Worker 的可认领事件原因。"""
    reasons: list[str] = db.info.setdefault("_pending_worker_wakeups", [])
    if reason not in reasons:
        reasons.append(reason)


def queue_run_cancel_signal(db: AsyncSession, run_id: str) -> None:
    """记录事务提交后需向持有租约的 Worker 广播的实时取消信号。"""
    cancels: list[str] = db.info.setdefault("_pending_run_cancels", [])
    if run_id and run_id not in cancels:
        cancels.append(run_id)


def queue_trace_span_start(db: AsyncSession, span: TraceSpanStart) -> None:
    """记录事务提交后需发射的追踪 Span 开始事件（避免在事务内开第二条连接引发锁争用或回滚脏写）。"""
    pending: list[TraceSpanStart] = db.info.setdefault("_pending_trace_span_starts", [])
    pending.append(span)


def queue_trace_instant_span(
    db: AsyncSession,
    span: TraceSpanStart,
    *,
    status: str = SpanStatus.OK.value,
    failure_code: str | None = None,
) -> None:
    """记录事务提交后需发射的瞬时追踪 Span 事件。"""
    pending: list[tuple[TraceSpanStart, str, str | None]] = db.info.setdefault("_pending_trace_instant_spans", [])
    pending.append((span, status, failure_code))


def queue_trace_span_end(db: AsyncSession, span: TraceSpanEnd) -> None:
    """记录事务提交后需发射的追踪 Span 结束事件。"""
    pending: list[TraceSpanEnd] = db.info.setdefault("_pending_trace_span_ends", [])
    pending.append(span)


def build_interrupt_span_end(
    run: AgentRun | None,
    interrupt: RunInterrupt,
    *,
    status: str,
    failure_code: str | None = None,
    attributes: dict | None = None,
    now: datetime | None = None,
) -> TraceSpanEnd:
    """构造带完整信封字段的中断结束 Span 事件，确保跨进程 OTLP 导出可独立重建 Span。"""
    ended_ms = now_ms()
    ref_now = now or shanghai_now(naive=True)
    duration_ms: int | None = None
    started_at_ms: int | None = None
    if interrupt.create_time is not None:
        delta_s = (ref_now - interrupt.create_time).total_seconds()
        duration_ms = max(0, round(delta_s * 1000))
        started_at_ms = max(0, ended_ms - duration_ms)
    return TraceSpanEnd(
        id=interrupt.id,
        run_id=interrupt.run_id,
        status=status,
        ended_at_ms=ended_ms,
        duration_ms=duration_ms,
        failure_code=failure_code,
        checkpoint_id=interrupt.checkpoint_id,
        attributes=attributes,
        trace_id=(run.trace_id if run is not None and run.trace_id else None),
        span_id=interrupt_span_id(interrupt.id),
        parent_span_id=run_root_span_id(interrupt.run_id),
        span_kind=SpanKind.INTERRUPT.value,
        name=f"interrupt.{interrupt.kind}",
        started_at_ms=started_at_ms,
        parent_run_id=run.parent_run_id if run is not None else None,
        session_id=run.session_id if run is not None else None,
        owner_id=interrupt.owner_id,
        agent_id=run.agent_id if run is not None else None,
        automation_id=run.automation_id if run is not None else None,
    )


def pop_post_commit_signals(db: AsyncSession) -> PostCommitSignals:
    """在退出事务前提取待推送的运行通知、按需 Worker 唤醒信号、实时取消信号与追踪 Span。"""
    return PostCommitSignals(
        notifications=dict(db.info.pop("_pending_run_notifications", {})),
        wakeups=tuple(dict.fromkeys(item for item in db.info.pop("_pending_worker_wakeups", []) if item)),
        cancels=tuple(dict.fromkeys(item for item in db.info.pop("_pending_run_cancels", []) if item)),
        trace_span_starts=tuple(db.info.pop("_pending_trace_span_starts", [])),
        trace_instant_spans=tuple(db.info.pop("_pending_trace_instant_spans", [])),
        trace_span_ends=tuple(db.info.pop("_pending_trace_span_ends", [])),
    )


async def _dispatch_control_signals(signals: PostCommitSignals, *, redis_enabled: bool = False) -> None:
    for rid in signals.cancels:
        await notify_run_cancel(rid, redis_enabled=redis_enabled)
    for reason in signals.wakeups:
        await notify_worker_wakeup(reason, redis_enabled=redis_enabled)
    for span_start in signals.trace_span_starts:
        await emit_span_start(span_start)
    for span_start, status, failure_code in signals.trace_instant_spans:
        await emit_instant_span(span_start, status=status, failure_code=failure_code)
    for span_end in signals.trace_span_ends:
        await emit_span_end(span_end)


async def flush_post_commit_signals(
    sessions: async_sessionmaker[AsyncSession],
    signals: PostCommitSignals,
    *,
    redis_enabled: bool = False,
) -> None:
    """在事务提交后推送运行通知、实时取消信号与按需 Worker 唤醒。"""
    if not signals:
        return
    if signals.notifications:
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


async def heartbeat_run(db: AsyncSession, run_id: str, lease_token: str, *, lease_seconds: int = 30) -> AgentRun:
    renewed = await heartbeat_runs_batch(db, {run_id: lease_token}, lease_seconds=lease_seconds)
    if run_id not in renewed:
        raise RunConflictError("执行器租约已失效")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunConflictError("执行器租约已失效")
    await db.refresh(run)
    return run


async def heartbeat_runs_batch(
    db: AsyncSession,
    leases: Mapping[str, str],
    *,
    lease_seconds: int = 30,
) -> set[str]:
    """单条 SQL 批量续租当前 Worker 持有的全部活跃 Run（不递增业务 version，避免与 /steer、/cancel 冲突）。"""
    if lease_seconds <= 0:
        raise ValueError("租约时长必须大于零")
    if not leases:
        return set()
    now = shanghai_now(naive=True)
    new_expires = now + timedelta(seconds=lease_seconds)
    lease_pairs = [and_(AgentRun.id == rid, AgentRun.lease_token == tok) for rid, tok in leases.items() if rid and tok]
    if not lease_pairs:
        return set()
    statement = (
        update(AgentRun)
        .where(
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_expires_at > now,
            or_(*lease_pairs),
        )
        .values(heartbeat_at=now, lease_expires_at=new_expires)
        .returning(AgentRun.id)
        .execution_options(synchronize_session=False)
    )
    renewed_ids = (await db.scalars(statement)).all()
    return set(renewed_ids)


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
    lease_token: str,
    *,
    checkpoint_id: str | None = None,
    final_text: str | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> AgentRun:
    if final_text is not None and (not final_text.strip() or len(final_text) > 262144):
        raise ValueError("最终回答为空或超过长度限制")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    if final_text is not None:
        resolved = (await db.scalars(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.RESOLVED))).all()
        rejected = [
            action["name"]
            for interrupt in resolved
            if interrupt.kind == InterruptKind.TOOL_APPROVAL
            for action, decision in zip(interrupt.payload.get("actions", []), (interrupt.resolution or {}).get("decisions", []), strict=True)
            if decision == "reject"
        ]
        if rejected:
            events = (await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id))).all()
            done = sum(event.event_type == RunEventType.TOOL_COMPLETED for event in events)
            unknown = sum(event.failure_code == RunCallFailure.RESULT_UNKNOWN for event in events)
            note = f"\n\n本轮执行记录：{done} 次工具调用已完成；{len(rejected)} 项操作已拒绝且未执行；{unknown} 项外部操作结果未知。"
            note += "拒绝不会回滚此前已发生的操作；若需执行已拒绝操作，请明确发起新任务。"
            final_text = final_text[: 262144 - len(note)] + note
    completed_at = shanghai_now(naive=True)
    completed = await transition_run_state(
        db,
        run,
        RunState.COMPLETED,
        now=completed_at,
        lease_token=lease_token,
        checkpoint_id=checkpoint_id,
        require_lease=True,
        notify_listeners=False,
    )
    if final_text is not None:
        db.add(AgentRunMessage(run_id=run_id, owner_id=run.owner_id, role=MessageRole.ASSISTANT, content=final_text))
        await db.flush()
    for hook in iter_run_completion_hooks():
        await hook(db, completed, completed_at, artifact_settings=artifact_settings)
    if checkpoint_id:
        await write_committed_checkpoint(db, completed, checkpoint_id)
    await _append_delivery(db, completed, final_text)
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
    await db.execute(
        update(AgentRun)
        .where(AgentRun.id == completed.id)
        .values(checkpoint_id=None)
        .execution_options(synchronize_session=False)
    )
    completed.checkpoint_id = None
    db.add(AgentRunMessage(run_id=run_id, owner_id=completed.owner_id, role=MessageRole.ASSISTANT, content=final_text))
    await db.flush()
    await _append_delivery(db, completed, final_text)
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    queue_run_notification(db, completed.id, terminal=True)
    return completed


async def complete_expired_run(
    db: AsyncSession,
    run_id: str,
    *,
    checkpoint_id: str,
    final_text: str,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> AgentRun:
    if not checkpoint_id or not final_text.strip() or len(final_text) > 262144:
        raise ValueError("无效的补偿检查点或最终回答")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    completed_at = shanghai_now(naive=True)
    completed = await transition_run_state(
        db,
        run,
        RunState.COMPLETED,
        now=completed_at,
        checkpoint_id=checkpoint_id,
        require_expired_lease=True,
        notify_listeners=False,
    )
    db.add(AgentRunMessage(run_id=run_id, owner_id=run.owner_id, role=MessageRole.ASSISTANT, content=final_text))
    await db.flush()
    for hook in iter_run_completion_hooks():
        await hook(db, completed, completed_at, artifact_settings=artifact_settings)
    await write_committed_checkpoint(db, completed, checkpoint_id)
    await db.flush()
    await _append_delivery(db, completed, final_text)
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    return completed


async def fail_run(db: AsyncSession, run_id: str, lease_token: str, failure_code: str, *, checkpoint_id: str | None = None) -> AgentRun:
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
        "model_call_budget_exceeded",
        "tool_call_budget_exceeded",
        "token_budget_exceeded",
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
        lease_token=lease_token,
        failure_code=failure_code,
        checkpoint_id=checkpoint_id,
        require_lease=True,
    )


async def timeout_run(db: AsyncSession, run_id: str, lease_token: str, failure_code: str = RunTimeoutReason.EXECUTION) -> AgentRun:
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
        lease_token=lease_token,
        failure_code=failure_code,
        require_lease=True,
    )


async def pause_for_interrupt(db: AsyncSession, run_id: str, lease_token: str, checkpoint_id: str) -> AgentRun:
    if not checkpoint_id:
        raise ValueError("中断前必须保存检查点")
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    return await transition_run_state(
        db,
        run,
        RunState.INTERRUPTED,
        now=shanghai_now(naive=True),
        lease_token=lease_token,
        checkpoint_id=checkpoint_id,
        require_lease=True,
    )


async def create_interrupt_request(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    checkpoint_id: str,
    *,
    kind: InterruptKind,
    payload: dict,
    graph_interrupt_id: str | None = None,
    event_details_builder: Callable[[str, dict, str | None], dict] | None = None,
    ttl_seconds: int | None = None,
) -> RunInterrupt:
    if ttl_seconds is not None and ttl_seconds <= 0:
        raise ValueError("无效的中断到期时长")
    if not isinstance(payload, dict):
        raise ValueError("无效的中断载荷")
    run = await db.get(AgentRun, run_id)
    if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
        raise RunConflictError("执行器未持有运行租约")
    await pause_for_interrupt(db, run_id, lease_token, checkpoint_id)
    interrupt = RunInterrupt(
        id=str(uuid4()),
        run_id=run_id,
        owner_id=run.owner_id,
        checkpoint_id=checkpoint_id,
        graph_interrupt_id=graph_interrupt_id,
        kind=kind,
        payload=payload,
        state=InterruptState.PENDING,
        expires_at=shanghai_now(naive=True) + timedelta(seconds=ttl_seconds) if ttl_seconds is not None else None,
    )
    db.add(interrupt)
    await db.flush()
    latest_seq = await get_event_seq(db, run_id)
    state_event = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence == latest_seq))
    expires_iso = interrupt.expires_at.isoformat() if interrupt.expires_at is not None else None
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
        queue_trace_span_end(
            db,
            build_interrupt_span_end(
                run,
                interrupt,
                status=SpanStatus.CANCELLED.value,
                failure_code="interrupt_expired",
                attributes={
                    "interrupt_id": interrupt.id,
                    "kind": str(interrupt.kind),
                    "state": InterruptState.EXPIRED.value,
                },
                now=now,
            ),
        )
        count += 1
    return count


async def resume_interrupted_run(db: AsyncSession, run_id: str, *, lease_seconds: int = 30) -> AgentRun:
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    interrupt = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.checkpoint_id == run.checkpoint_id))
    if interrupt is None or interrupt.state != InterruptState.RESOLVED:
        raise RunConflictError("中断尚未处置")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    resumed = await transition_run_state(db, run, RunState.RUNNING, now=shanghai_now(naive=True), lease_token=str(uuid4()), lease_seconds=lease_seconds)
    if interrupt.ag_ui_run_id:
        latest_seq = await get_event_seq(db, run_id)
        state_event = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence == latest_seq))
        state_event.details = {
            "protocol_run_id": interrupt.ag_ui_run_id,
        }
        await db.flush()
    return resumed


async def request_cancel(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    run = await get_owned_run(db, run_id, owner_id)
    for _ in range(5):
        if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
            return run
        pending_interrupts: list[RunInterrupt] = []
        if run.state == RunState.INTERRUPTED:
            pending_interrupts = list(
                (
                    await db.scalars(
                        select(RunInterrupt).where(
                            RunInterrupt.run_id == run_id,
                            RunInterrupt.state == InterruptState.PENDING,
                        )
                    )
                ).all()
            )
            if pending_interrupts:
                await db.execute(
                    update(RunInterrupt)
                    .where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.PENDING)
                    .values(state=InterruptState.CANCELLED)
                    .execution_options(synchronize_session=False),
                )
        state = RunState.CANCEL_REQUESTED if run.state == RunState.RUNNING else RunState.CANCELLED
        now = shanghai_now(naive=True)
        try:
            updated = await transition_run_state(db, run, state, now=now)
            if updated.state == RunState.CANCEL_REQUESTED:
                queue_run_cancel_signal(db, updated.id)
            for pending_item in pending_interrupts:
                queue_trace_span_end(
                    db,
                    build_interrupt_span_end(
                        updated,
                        pending_item,
                        status=SpanStatus.CANCELLED.value,
                        failure_code="interrupt_cancelled",
                        attributes={
                            "interrupt_id": pending_item.id,
                            "kind": str(pending_item.kind),
                            "state": InterruptState.CANCELLED.value,
                        },
                        now=now,
                    ),
                )
            return updated
        except RunConflictError:
            await db.refresh(run)
    raise RunConflictError("取消运行时状态持续变化")


async def acknowledge_cancel(db: AsyncSession, run_id: str, lease_token: str) -> AgentRun:
    run = await db.get(AgentRun, run_id)
    if run is None:
        raise RunNotFoundError("运行不存在")
    return await transition_run_state(db, run, RunState.CANCELLED, now=shanghai_now(naive=True), lease_token=lease_token, require_lease=True)


async def recover_expired_runs(db: AsyncSession, *, limit: int = 100) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的回收数量")
    now = shanghai_now(naive=True)
    statement = (
        select(AgentRun)
        .where(AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)), AgentRun.lease_expires_at <= now)
        .order_by(AgentRun.lease_expires_at, AgentRun.id)
        .limit(limit)
    )
    count = 0
    for run in (await db.scalars(statement)).all():
        try:
            state = RunState.CANCELLED if run.state == RunState.CANCEL_REQUESTED else RunState.FAILED
            await transition_run_state(db, run, state, now=now, failure_code="lease_expired")
            count += 1
        except RunConflictError:
            continue
    return count


async def enqueue_run_steering(db: AsyncSession, run_id: str, owner_id: int, content: str) -> tuple[AgentRun, dict[str, str]]:
    """向未结束的运行任务追加用户中途引导指令（通过 version 乐观锁防并发丢消息）。"""
    cleaned = content.strip() if isinstance(content, str) else ""
    if not cleaned or len(cleaned) > 32768:
        raise ValueError("引导消息不能为空且不能超过 32768 字符")
    run = await get_owned_run(db, run_id, owner_id)
    entry = {
        "id": str(uuid4()),
        "content": cleaned,
        "created_at": shanghai_now().isoformat(),
    }
    for _ in range(5):
        if run.state in TERMINAL_STATES or run.state == RunState.CANCEL_REQUESTED:
            raise RunConflictError("运行已结束或正在取消，无法追加引导指令")
        updated_queue = [*list(run.pending_steering_messages or ()), entry]
        result = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.owner_id == owner_id,
                AgentRun.version == run.version,
                AgentRun.state == run.state,
            )
            .values(pending_steering_messages=updated_queue, version=run.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount == 1:
            await db.refresh(run)
            seq = await allocate_event_sequences(db, run.id, 1)
            db.add(
                AgentRunEvent(
                    run_id=run.id,
                    sequence=seq,
                    protocol_version=1,
                    event_type=RunEventType.USER_STEERING,
                    state=run.state,
                    content=cleaned,
                    details={
                        "version": 1,
                        "steering_id": entry["id"],
                        "char_count": len(cleaned),
                        "created_at": entry["created_at"],
                    },
                )
            )
            await db.flush()
            queue_run_notification(db, run.id)
            return run, entry
        await db.refresh(run)
    raise RunConflictError("运行状态持续变化，追加引导指令失败")


async def peek_run_steering(db: AsyncSession, run_id: str, lease_token: str) -> list[dict]:
    """只读查询当前持租约运行上的待注入引导消息（无待办时不触发写事务）。"""
    now = shanghai_now(naive=True)
    raw = await db.scalar(
        select(AgentRun.pending_steering_messages).where(
            AgentRun.id == run_id,
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
        )
    )
    if not raw:
        return []
    return [
        item
        for item in raw
        if isinstance(item, dict) and isinstance(item.get("id"), str) and isinstance(item.get("content"), str)
    ]


async def ack_run_steering(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    steering_ids: Sequence[str],
) -> int:
    """在模型调用成功返回后 CAS 仅确认已消费的引导消息 ID，完整保留期间新入队指令。"""
    ack_set = {item for item in steering_ids if item}
    if not ack_set:
        return 0
    for _ in range(5):
        run = await db.scalar(
            select(AgentRun).where(
                AgentRun.id == run_id,
                AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
                AgentRun.lease_token == lease_token,
            )
        )
        if run is None:
            return 0
        pending = list(run.pending_steering_messages or ())
        if not pending:
            return 0
        remaining = [item for item in pending if not (isinstance(item, dict) and item.get("id") in ack_set)]
        removed = len(pending) - len(remaining)
        if removed <= 0:
            return 0
        result = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.version == run.version,
                AgentRun.lease_token == lease_token,
            )
            .values(pending_steering_messages=remaining, version=run.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount == 1:
            return removed
    return 0
