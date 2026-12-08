import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from langchain_core.messages import AIMessage
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from types import EllipsisType
from uuid import uuid4

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunCallFailure,
    RunCallKind,
    RunEventType,
    RunModelFailureReason,
    RunRuntimeFailureReason,
    RunState,
    RunTimeoutReason,
)
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import BuiltinCapability, ToolInvocationState
from app.core.settings import ArtifactStorageSettings, RunRuntimeSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, ModelCallRecord, RunInterrupt
from app.models.session import AgentSession
from app.models.tool import ToolInvocation
from app.schemas.task_list import TASK_LIST_TOOL_NAME, reconcile_task_list_for_terminal_state
from app.services.providers.model_availability import record_model_availability
from app.services.runs.hooks import get_delivery_message_id_resolver, iter_run_claim_guards, iter_run_state_listeners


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


@dataclass(frozen=True, slots=True)
class RunningEventDraft:

    event_type: str
    content: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    failure_code: str | None = None
    details: dict | None = None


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
    RunState.INTERRUPTED: frozenset({RunState.RUNNING, RunState.CANCELLED, RunState.TIMED_OUT, RunState.FAILED}),
    RunState.CANCEL_REQUESTED: frozenset({RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT}),
}


async def create_run(
    db: AsyncSession,
    owner_id: int,
    *,
    agent_id: int | None = None,
    model_id: int | None = None,
    session_id: str | None = None,
    agent_config_version: int | None = None,
    agent_system_prompt: str | None = None,
    prompt_version: int | None = None,
    agent_temperature: Decimal | None = None,
    agent_max_output_tokens: int | None | EllipsisType = ...,
    agent_thinking_mode: str = ModelThinkingMode.AUTO,
    agent_builtin_capabilities: list[str] | None = None,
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
    run_settings: RunRuntimeSettings | None = None,
) -> AgentRun:
    if owner_id <= 0 or request_key is not None and (not request_key or len(request_key) > 128):
        raise ValueError("无效的运行所有者或提交键")
    if thread_id is not None and (not thread_id or len(thread_id) > 36):
        raise ValueError("无效的检查点线程 ID")
    if session_id is not None and (
        agent_id is None
        or thread_id is None
        or agent_config_version is None
        or agent_system_prompt is None
        or agent_temperature is None
        or agent_max_output_tokens is ...
    ):
        raise ValueError("会话运行缺少智能体配置快照")
    if input_text is not None and (not input_text.strip() or len(input_text) > 32768):
        raise ValueError("用户输入为空或超过长度限制")
    agent_thinking_mode = ModelThinkingMode(agent_thinking_mode)
    raw_capabilities = (
        [BuiltinCapability.CODE_EXECUTION.value]
        if agent_builtin_capabilities is None
        else agent_builtin_capabilities
    )
    normalized_capabilities = list(dict.fromkeys(BuiltinCapability(item).value for item in raw_capabilities))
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
    if max_model_calls is not None and not 1 <= max_model_calls <= 100:
        raise ValueError("模型调用次数上限必须在 1 到 100 之间")
    if max_total_tokens is not None and not 1 <= max_total_tokens <= 10_000_000:
        raise ValueError("总 Token 上限必须在 1 到 10000000 之间")
    if max_tool_calls is not None and not 1 <= max_tool_calls <= 100:
        raise ValueError("工具调用次数上限必须在 1 到 100 之间")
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
        session = await db.scalar(select(AgentSession).where(AgentSession.thread_id == thread_id))
        historical_session = await db.scalar(select(AgentRun.session_id).where(AgentRun.thread_id == thread_id, AgentRun.session_id.is_not(None)).limit(1))
        if session_id is None and (session is not None or historical_session is not None):
            raise RunConflictError("会话线程只能通过会话接口提交")
        if session_id is not None and (
            session is None
            or session.id != session_id
            or session.owner_id != owner_id
            or session.agent_id != agent_id
            or session.is_deleted != 0
            or session.archived
        ):
            raise RunConflictError("会话不可用")
        thread_owner = await db.scalar(select(AgentRun.owner_id).where(AgentRun.thread_id == thread_id).limit(1))
        if (thread_owner is not None and thread_owner != owner_id) or (thread_owner is None and session_id is None):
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
    run = AgentRun(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=agent_id,
        model_id=model_id,
        thread_id=thread_id or str(uuid4()),
        session_id=session_id,
        agent_config_version=agent_config_version,
        agent_system_prompt=agent_system_prompt,
        prompt_version=prompt_version,
        agent_temperature=agent_temperature,
        agent_max_output_tokens=agent_max_output_tokens,
        agent_thinking_mode=agent_thinking_mode,
        agent_builtin_capabilities=normalized_capabilities,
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


async def replay_events(db: AsyncSession, run_id: str, owner_id: int, *, after: int = 0, limit: int = 100, through: int | None = None) -> list[AgentRunEvent]:
    if after < 0 or not 1 <= limit <= 200 or through is not None and through < 0:
        raise ValueError("无效的事件游标或数量")
    await get_owned_run(db, run_id, owner_id)
    statement = select(AgentRunEvent).where(AgentRunEvent.run_id == run_id, AgentRunEvent.sequence > after)
    if through is not None:
        statement = statement.where(AgentRunEvent.sequence <= through)
    return list((await db.scalars(statement.order_by(AgentRunEvent.sequence).limit(limit))).all())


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
    if run.workspace_predecessor_id:
        predecessor = await db.get(AgentRun, run.workspace_predecessor_id)
        if predecessor is None or predecessor.owner_id != run.owner_id or predecessor.state != RunState.COMPLETED:
            raise RunConflictError("前置任务尚未完成")
    for guard in iter_run_claim_guards():
        await guard(db, run)
    return await transition_run_state(db, run, RunState.RUNNING, now=shanghai_now(naive=True), lease_token=str(uuid4()), lease_seconds=lease_seconds)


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
    if lease_seconds <= 0:
        raise ValueError("租约时长必须大于零")
    now = shanghai_now(naive=True)
    statement = (
        update(AgentRun)
        .where(AgentRun.id == run_id, AgentRun.state == RunState.RUNNING, AgentRun.lease_token == lease_token, AgentRun.lease_expires_at > now)
        .values(version=AgentRun.version + 1, heartbeat_at=now, lease_expires_at=now + timedelta(seconds=lease_seconds))
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    run = await db.get(AgentRun, run_id)
    await db.refresh(run)
    return run


async def append_text_delta(db: AsyncSession, run_id: str, lease_token: str, content: str) -> AgentRunEvent:
    if not content or len(content) > 2048:
        raise ValueError("文本片段为空或超过长度限制")
    return await append_running_event(db, run_id, lease_token, RunEventType.TEXT_DELTA, content=content)


async def append_reasoning_delta(db: AsyncSession, run_id: str, lease_token: str, content: str) -> AgentRunEvent:
    if not content or len(content) > 2048:
        raise ValueError("思考片段为空或超过长度限制")
    return await append_running_event(db, run_id, lease_token, RunEventType.REASONING_DELTA, content=content)


async def append_tool_event(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    event_type: str,
    tool_call_id: str,
    tool_name: str,
    *,
    failure_code: RunCallFailure | None = None,
    skill_phase: SkillActivityPhase | None = None,
    call_kind: RunCallKind | None = None,
    display_name: str | None = None,
    task_id: str | None = None,
) -> AgentRunEvent:
    if event_type not in {RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED}:
        raise ValueError("不允许的工具事件类型")
    if len(tool_call_id) != 36 or not tool_name or len(tool_name) > 128:
        raise ValueError("无效的工具调用关联 ID 或工具名称")
    if failure_code is not None and (event_type != RunEventType.TOOL_FAILED or failure_code not in set(RunCallFailure)):
        raise ValueError("不允许的工具失败原因")
    if skill_phase is not None and skill_phase not in set(SkillActivityPhase):
        raise ValueError("无效的技能公开阶段")
    if call_kind is not None and call_kind not in set(RunCallKind) or display_name is not None and not 1 <= len(display_name) <= 512:
        raise ValueError("无效的工具公开类型或名称")
    if task_id is not None and not 1 <= len(task_id) <= 32:
        raise ValueError("无效的工具步骤标识")
    details: dict | None = None
    if skill_phase or call_kind or display_name or task_id:
        details = {
            "version": 1,
            "skill_phase": skill_phase,
            "call_kind": call_kind,
            "display_name": display_name,
        }
        if task_id is not None:
            details["task_id"] = task_id
    return await append_running_event(
        db,
        run_id,
        lease_token,
        event_type,
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        failure_code=failure_code,
        details=details,
    )


async def persist_run_task_list(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    snapshot: dict,
    *,
    tool_call_id: str | None = None,
) -> AgentRunEvent:
    now = shanghai_now(naive=True)
    result = await db.execute(
        update(AgentRun)
        .where(
            AgentRun.id == run_id,
            AgentRun.state == RunState.RUNNING,
            AgentRun.lease_token == lease_token,
            AgentRun.lease_expires_at > now,
        )
        .values(task_list=snapshot)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        raise RunConflictError("执行器租约已失效")
    return await append_running_event(
        db,
        run_id,
        lease_token,
        RunEventType.TASK_LIST_UPDATED,
        tool_call_id=tool_call_id,
        tool_name=TASK_LIST_TOOL_NAME,
        details=snapshot,
    )


async def append_model_boundary(db: AsyncSession, run_id: str, lease_token: str, segment_id: str, *, finished: bool = False) -> AgentRunEvent:
    return await append_running_event(
        db,
        run_id,
        lease_token,
        RunEventType.MODEL_FINISHED if finished else RunEventType.MODEL_STARTED,
        details={
            "version": 1,
            "segment_id": segment_id,
        },
    )


async def append_model_attempt(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    event_type: RunEventType,
    attempt_sequence: int | None = None,
    *,
    trace: dict[str, int | str | None] | None = None,
) -> int:
    details = {
        "attempt_sequence": attempt_sequence,
    }
    if trace is not None:
        details["trace"] = trace
    event = await append_running_event(
        db,
        run_id,
        lease_token,
        event_type,
        details=details,
        allow_cancel_requested=event_type == RunEventType.MODEL_ATTEMPT_FINISHED,
    )
    return event.sequence


async def append_running_events(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    items: Sequence[RunningEventDraft],
    *,
    allow_cancel_requested: bool = False,
) -> list[AgentRunEvent]:
    if not items:
        return []
    now = shanghai_now(naive=True)
    states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if allow_cancel_requested else (RunState.RUNNING,)
    row = (
        await db.execute(
            select(AgentRun.reported_total_tokens, AgentRun.model_call_count, AgentRun.tool_call_count).where(
                AgentRun.id == run_id,
                AgentRun.state.in_(states),
                AgentRun.lease_token == lease_token,
                AgentRun.lease_expires_at > now,
            ),
        )
    ).first()
    if row is None:
        raise RunConflictError("执行器租约已失效")
    metrics = {
        "reportedTotalTokens": row.reported_total_tokens,
        "modelCalls": row.model_call_count,
        "toolCalls": row.tool_call_count,
    }
    start_seq = await allocate_event_sequences(db, run_id, len(items))
    events: list[AgentRunEvent] = []
    for offset, item in enumerate(items):
        details = item.details
        if item.event_type in {RunEventType.MODEL_FINISHED, RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED}:
            details = {
                **(details or {}),
                "metrics": metrics,
            }
        events.append(
            AgentRunEvent(
                run_id=run_id,
                sequence=start_seq + offset,
                protocol_version=1,
                event_type=item.event_type,
                state=RunState.RUNNING,
                content=item.content,
                details=details,
                tool_call_id=item.tool_call_id,
                tool_name=item.tool_name,
                failure_code=item.failure_code,
            ),
        )
    db.add_all(events)
    await db.flush()
    return events


async def append_running_event(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    event_type: str,
    *,
    content: str | None = None,
    tool_call_id: str | None = None,
    tool_name: str | None = None,
    failure_code: str | None = None,
    details: dict | None = None,
    allow_cancel_requested: bool = False,
) -> AgentRunEvent:
    events = await append_running_events(
        db,
        run_id,
        lease_token,
        [
            RunningEventDraft(
                event_type=event_type,
                content=content,
                tool_call_id=tool_call_id,
                tool_name=tool_name,
                failure_code=failure_code,
                details=details,
            ),
        ],
        allow_cancel_requested=allow_cancel_requested,
    )
    return events[0]


async def _append_delivery(db: AsyncSession, run: AgentRun, final_text: str | None) -> None:
    resolver = get_delivery_message_id_resolver()
    if resolver is not None:
        final_message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))
        if final_message is not None:
            final_message.ag_ui_message_id = await resolver(db, run, final_text)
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
    pending = (
        await db.scalars(
            select(Artifact)
            .where(Artifact.run_id == run_id, Artifact.source == ArtifactOrigin.GENERATED, Artifact.state == ArtifactState.PENDING)
            .order_by(Artifact.create_time, Artifact.id),
        )
    ).all()
    if pending:
        retention_days = (artifact_settings or ArtifactStorageSettings()).retention_days
        if retention_days < 1:
            raise ValueError("文件保留天数必须大于零")
        expires_at = shanghai_now(naive=True) + timedelta(days=retention_days)
        start_seq = await allocate_event_sequences(db, run_id, len(pending))
        for offset, artifact in enumerate(pending):
            artifact.state = ArtifactState.READY
            artifact.expires_at = expires_at
            db.add(
                AgentRunEvent(
                    run_id=run_id,
                    sequence=start_seq + offset,
                    protocol_version=1,
                    event_type=RunEventType.ARTIFACT_PUBLISHED,
                    state=RunState.COMPLETED,
                    artifact_id=artifact.id,
                ),
            )
        await db.flush()
    if completed.session_id and checkpoint_id:
        session = await db.get(AgentSession, completed.session_id)
        if session is not None and session.thread_id == completed.thread_id:
            session.committed_checkpoint_id = checkpoint_id
    await _append_delivery(db, completed, final_text)
    for listener in iter_run_state_listeners():
        await listener(db, completed, RunState.COMPLETED, completed_at)
    return completed


async def complete_expired_run(db: AsyncSession, run_id: str, *, checkpoint_id: str, final_text: str) -> AgentRun:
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
    if completed.session_id:
        session = await db.get(AgentSession, completed.session_id)
        if session is not None and session.thread_id == completed.thread_id:
            session.committed_checkpoint_id = checkpoint_id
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
        if run.state == RunState.INTERRUPTED:
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.PENDING)
                .values(state=InterruptState.CANCELLED)
                .execution_options(synchronize_session=False),
            )
        state = RunState.CANCEL_REQUESTED if run.state == RunState.RUNNING else RunState.CANCELLED
        try:
            return await transition_run_state(db, run, state, now=shanghai_now(naive=True))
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


def record_runtime_call(
    db: AsyncSession,
    run: AgentRun,
    catalog_model: ModelCatalog | None,
    started: float | None,
    *,
    failure: str | None,
    upstream_status_code: int | None = None,
    messages: Sequence | None = None,
) -> None:
    if catalog_model is None or started is None:
        return
    input_tokens = None
    output_tokens = None
    for message in messages or ():
        if not isinstance(message, AIMessage) or not isinstance(message.usage_metadata, dict):
            continue
        reported_input = message.usage_metadata.get("input_tokens")
        reported_output = message.usage_metadata.get("output_tokens")
        if type(reported_input) is int and reported_input >= 0:
            input_tokens = (input_tokens or 0) + reported_input
        if type(reported_output) is int and reported_output >= 0:
            output_tokens = (output_tokens or 0) + reported_output
    db.add(
        ModelCallRecord(
            actor_id=run.owner_id,
            provider_id=catalog_model.provider_id,
            model_id=catalog_model.id,
            run_id=run.id,
            external_id=catalog_model.external_id,
            call_type="runtime_run",
            available=failure is None,
            latency_ms=round((time.perf_counter() - started) * 1000),
            upstream_status_code=upstream_status_code,
            failure=failure,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )
    )


async def settle_interrupted_run(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    failure_code: str,
    *,
    catalog_model: ModelCatalog | None = None,
    started: float | None = None,
    model_usage: Sequence | None = None,
    upstream_status_code: int | None = None,
) -> tuple[AgentRun, bool]:
    for _ in range(3):
        interrupted_result: AgentRun | None = None
        async with sessions.begin() as db:
            run = await db.get(AgentRun, run_id)
            if run is None:
                raise RunConflictError("运行已不存在")
            try:
                if run.state == RunState.CANCEL_REQUESTED and run.lease_token == lease_token:
                    interrupted_result = await acknowledge_cancel(db, run_id, lease_token)
                    record_runtime_call(db, run, catalog_model, started, failure="cancelled", messages=model_usage)
                elif run.state == RunState.RUNNING and run.lease_token == lease_token:
                    if failure_code in set(RunTimeoutReason):
                        interrupted_result = await timeout_run(db, run_id, lease_token, failure_code)
                    else:
                        interrupted_result = await fail_run(db, run_id, lease_token, failure_code)
                    await record_model_availability(db, catalog_model, failure=failure_code)
                    record_runtime_call(
                        db,
                        run,
                        catalog_model,
                        started,
                        failure=failure_code,
                        messages=model_usage,
                        upstream_status_code=upstream_status_code,
                    )
                else:
                    return run, False
            except RunConflictError:
                continue
        if interrupted_result is not None:
            return interrupted_result, True
    async with sessions() as db:
        latest = await db.get(AgentRun, run_id)
        if latest is None:
            raise RunConflictError("运行已不存在")
        return latest, False
