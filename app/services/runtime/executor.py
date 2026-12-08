import asyncio
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from pathlib import Path
import time

from anthropic import APITimeoutError as AnthropicTimeoutError
from httpx import TimeoutException as HttpTimeoutError
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage
from langgraph.errors import GraphRecursionError
from langgraph.types import Command
from openai import APITimeoutError as OpenAITimeoutError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import RunEventType, RunModelFailureReason, RunRuntimeFailureReason, RunState, RunTimeoutReason
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.agents.access import can_access_run_agent
from app.services.providers.model_adapter import classify_model_failure
from app.services.runtime.adapter import HarnessRuntimeAdapter
from app.services.runtime.ag_ui_projection import register_ag_ui_delivery_hook
from app.services.runtime.call_failures import ToolExecutionError
from app.services.runtime.checkpoint import open_async_checkpointer
from app.services.runtime.event_stream import notify_run_event
from app.services.runtime.execution_context import (
    LoopOutcome,
    ModelResolver,
    PostTurnProcessor,
    PreparedInvocation,
    RunExecutionContext,
    ToolResolver,
    default_post_turn_processors,
)
from app.services.runtime.interrupts import extract_graph_interrupt, persist_interrupt
from app.services.runtime.manager import (
    ModelCallBudgetExceeded,
    RunConflictError,
    RunningEventDraft,
    TokenBudgetExceeded,
    ToolCallBudgetExceeded,
    acknowledge_cancel,
    append_running_events,
    complete_run,
    fail_run,
    heartbeat_run,
    request_cancel,
)
from app.services.runtime.model_execution import (
    LeaseMonitorError,
    ModelExecutionTimeout,
    ModelOutputLimitExceeded,
    ModelProviderTimeout,
    SummaryModelError,
    TokenUsageUnavailableError,
    finish_interrupted,
    invoke_step_model,
    observe_context_budget,
    record_runtime_call,
    stream_model_text,
    summarize_history,
)
from app.services.runtime.run_preparation import prepare_run_context, reconcile_checkpoint, resolve_prepared_tools
from app.services.runtime.tool_pipeline import HarnessToolPipeline, ToolExecutionTimeoutError
from app.services.tools.execution import ToolCapacityError
from app.services.tools.registry import RunSessionCloseAware
from app.services.workspace.handoff import can_read_workspace_sources

register_ag_ui_delivery_hook()

__all__ = [
    "EXECUTION_EXCEPTION_POLICIES",
    "LeaseMonitorError",
    "ModelExecutionTimeout",
    "ModelOutputLimitExceeded",
    "ModelProviderTimeout",
    "ModelResolver",
    "SummaryModelError",
    "TokenUsageUnavailableError",
    "ToolExecutionTimeoutError",
    "ToolResolver",
    "execute_text_run",
    "finalize_run",
    "finish_interrupted",
    "handle_execution_exception",
    "prepare_run_context",
    "reconcile_checkpoint",
    "resolve_prepared_tools",
    "run_loop",
    "stream_model_text",
    "watch_run",
]


async def watch_run(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    task: asyncio.Task,
    *,
    poll_seconds: float,
    lease_seconds: int,
    stop_event: asyncio.Event | None = None,
) -> None:
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        if stop_event is None:
            await asyncio.sleep(poll_seconds)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=poll_seconds)
        if task.done() or (stop_event is not None and stop_event.is_set()):
            return
        try:
            should_cancel = False
            async with sessions.begin() as db:
                row = (
                    await db.execute(
                        select(
                            AgentRun,
                            Admin.status.label("user_status"),
                            Admin.is_deleted.label("user_deleted"),
                            ModelCatalog.status.label("model_status"),
                            ModelCatalog.is_deleted.label("model_deleted"),
                            ProviderConnection.status.label("provider_status"),
                            ProviderConnection.is_deleted.label("provider_deleted"),
                        )
                        .outerjoin(Admin, Admin.id == AgentRun.owner_id)
                        .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
                        .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                        .where(AgentRun.id == run_id)
                    )
                ).first()
                run = row[0] if row is not None else None
                if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
                    should_cancel = True
                else:
                    invalid_model = False
                    if run.model_id is not None:
                        invalid_model = (
                            row.model_status != 1
                            or row.model_deleted != 0
                            or row.provider_status != 1
                            or row.provider_deleted != 0
                        )
                    if (
                        row.user_status != 1
                        or row.user_deleted != 0
                        or invalid_model
                        or not await can_access_run_agent(db, run.agent_id, run.owner_id)
                        or not await can_read_workspace_sources(db, run)
                    ):
                        await request_cancel(db, run_id, run.owner_id)
                        should_cancel = True
                    else:
                        await heartbeat_run(db, run_id, lease_token, lease_seconds=lease_seconds)
            if should_cancel:
                task.cancel()
                return
        except RunConflictError as exc:
            task.cancel()
            raise LeaseMonitorError("运行租约状态已变化") from exc
        except Exception as exc:
            task.cancel()
            raise LeaseMonitorError("运行租约监视失败") from exc


@dataclass(frozen=True, slots=True)
class _ExceptionPolicy:
    exc_type: type[BaseException] | tuple[type[BaseException], ...]
    failure_code: str
    include_model_usage: bool = False


EXECUTION_EXCEPTION_POLICIES: tuple[_ExceptionPolicy, ...] = (
    _ExceptionPolicy(ModelCallBudgetExceeded, "model_call_budget_exceeded"),
    _ExceptionPolicy(ModelOutputLimitExceeded, RunModelFailureReason.OUTPUT_LIMIT, include_model_usage=True),
    _ExceptionPolicy(GraphRecursionError, RunRuntimeFailureReason.GRAPH_STEP_LIMIT),
    _ExceptionPolicy(SummaryModelError, RunModelFailureReason.SUMMARY),
    _ExceptionPolicy(TokenBudgetExceeded, "token_budget_exceeded"),
    _ExceptionPolicy(TokenUsageUnavailableError, "token_usage_unavailable"),
    _ExceptionPolicy(ToolCallBudgetExceeded, "tool_call_budget_exceeded"),
    _ExceptionPolicy(ToolCapacityError, RunRuntimeFailureReason.TOOL_CAPACITY),
    _ExceptionPolicy(ToolExecutionError, RunRuntimeFailureReason.TOOL),
    _ExceptionPolicy(ToolExecutionTimeoutError, RunTimeoutReason.TOOL),
    _ExceptionPolicy(LeaseMonitorError, "lease_monitor_error"),
    _ExceptionPolicy((ModelProviderTimeout, OpenAITimeoutError, AnthropicTimeoutError, HttpTimeoutError), RunTimeoutReason.PROVIDER),
    _ExceptionPolicy(ModelExecutionTimeout, RunTimeoutReason.MODEL),
    _ExceptionPolicy(TimeoutError, RunTimeoutReason.EXECUTION),
)


async def handle_execution_exception(ctx: RunExecutionContext, exc: BaseException) -> AgentRun:
    if isinstance(exc, asyncio.CancelledError):
        async with ctx.sessions() as db:
            run = await db.get(AgentRun, ctx.run_id)
            cancel_requested = run is not None and run.state == RunState.CANCEL_REQUESTED
        if cancel_requested:
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                "runtime_error",
                catalog_model=ctx.catalog_model,
                started=ctx.started,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
        if run is not None and (run.state != RunState.RUNNING or run.lease_token != ctx.lease_token):
            return run
        raise exc
    if isinstance(exc, RunConflictError):
        cancelled_result: AgentRun | None = None
        async with ctx.sessions.begin() as db:
            run = await db.get(AgentRun, ctx.run_id)
            if run is not None and run.state == RunState.CANCEL_REQUESTED and run.lease_token == ctx.lease_token:
                cancelled_result = await acknowledge_cancel(db, ctx.run_id, ctx.lease_token)
                record_runtime_call(db, run, ctx.catalog_model, ctx.started, failure="cancelled")
            else:
                return run
        await notify_run_event(ctx.run_id, terminal=True, redis_enabled=ctx.settings.run.redis_enabled)
        return cancelled_result
    for policy in EXECUTION_EXCEPTION_POLICIES:
        if isinstance(exc, policy.exc_type):
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                policy.failure_code,
                catalog_model=ctx.catalog_model,
                started=ctx.started,
                model_usage=ctx.model_usage if policy.include_model_usage else None,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
    reason, status = classify_model_failure(exc)
    return await finish_interrupted(
        ctx.sessions,
        ctx.run_id,
        ctx.lease_token,
        reason,
        catalog_model=ctx.catalog_model,
        started=ctx.started,
        upstream_status_code=status,
        redis_enabled=ctx.settings.run.redis_enabled,
    )


async def _await_stream_with_watcher(ctx: RunExecutionContext, runtime: HarnessRuntimeAdapter, invocation: dict | Command) -> None:
    task = asyncio.create_task(
        stream_model_text(
            runtime,
            invocation,
            ctx.sessions,
            ctx.run_id,
            ctx.lease_token,
            publish_text=ctx.publish_text_live(),
            check_skill_reports=any(spec.checks_skill_reports for spec in ctx.tool_specs.values()),
            publish_reasoning=not ctx.strict_knowledge and ctx.run.agent_thinking_mode != ModelThinkingMode.DISABLED,
            flush_interval_ms=ctx.settings.run.stream_flush_interval_ms,
            flush_max_chars=ctx.settings.run.stream_flush_max_chars,
            redis_enabled=ctx.settings.run.redis_enabled,
        )
    )
    stop_watcher = asyncio.Event()
    watcher = asyncio.create_task(
        watch_run(
            ctx.sessions,
            ctx.run_id,
            ctx.lease_token,
            task,
            poll_seconds=ctx.poll_seconds,
            lease_seconds=ctx.lease_seconds,
            stop_event=stop_watcher,
        )
    )
    try:
        await asyncio.wait_for(task, timeout=max(0, ctx.deadline - time.monotonic()) if ctx.deadline is not None else None)
    finally:
        stop_watcher.set()
        try:
            await asyncio.wait_for(watcher, timeout=5.0)
        except TimeoutError:
            watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher
        except asyncio.CancelledError:
            watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher
            raise


async def run_loop(
    ctx: RunExecutionContext,
    runtime: HarnessRuntimeAdapter,
    build_runtime: Callable[[], HarnessRuntimeAdapter],
    prepared: PreparedInvocation,
    processors: Sequence[PostTurnProcessor],
) -> LoopOutcome | AgentRun:
    ctx.started = time.perf_counter()
    ctx.deadline = time.monotonic() + ctx.timeout_seconds if ctx.timeout_seconds is not None else None
    invocation: dict | Command = prepared.invocation
    for attempt in range(2):
        await _await_stream_with_watcher(ctx, runtime, invocation)
        runtime.config["configurable"].pop("checkpoint_id", None)
        snapshot = await runtime.state()
        checkpoint_id = snapshot.config.get("configurable", {}).get("checkpoint_id")
        if not checkpoint_id:
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                "checkpoint_error",
                catalog_model=ctx.catalog_model,
                started=ctx.started,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
        messages = snapshot.values.get("messages", [])
        new_messages = messages[prepared.previous_message_count :]
        if snapshot.next:
            kind, graph_interrupt_id, raw_payload = extract_graph_interrupt(snapshot, secret_key=ctx.settings.run.secret_key)
            async with ctx.sessions.begin() as db:
                await persist_interrupt(
                    db,
                    ctx.run_id,
                    ctx.lease_token,
                    checkpoint_id,
                    kind,
                    raw_payload,
                    graph_interrupt_id=graph_interrupt_id,
                    secret_key=ctx.settings.run.secret_key,
                )
                record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure=None, messages=new_messages)
                paused_run = await db.get(AgentRun, ctx.run_id)
            await notify_run_event(ctx.run_id, redis_enabled=ctx.settings.run.redis_enabled)
            return paused_run
        retry_invocation = None
        for processor in processors:
            decision = await processor.before_finalize(ctx, attempt=attempt)
            if decision is not None and decision.retry_invocation is not None:
                retry_invocation = decision.retry_invocation
                break
        if retry_invocation is not None:
            invocation = retry_invocation
            runtime = build_runtime()
            runtime.config["metadata"]["run_id"] = f"{ctx.run_id}:retry"
            continue
        return LoopOutcome(checkpoint_id=checkpoint_id, messages=messages, new_messages=new_messages)
    raise AssertionError("执行循环未产生终止结果")


async def finalize_run(
    ctx: RunExecutionContext,
    outcome: LoopOutcome,
    processors: Sequence[PostTurnProcessor],
) -> AgentRun:
    final_text = str(outcome.messages[-1].text) if outcome.messages and isinstance(outcome.messages[-1], AIMessage) else ""
    allow_empty = any(processor.allow_empty_final_text(ctx) for processor in processors)
    if not final_text.strip() and not allow_empty:
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.lease_token,
            RunModelFailureReason.EMPTY,
            catalog_model=ctx.catalog_model,
            started=ctx.started,
            redis_enabled=ctx.settings.run.redis_enabled,
        )
    final_result: AgentRun | None = None
    async with ctx.sessions.begin() as db:
        user = await db.get(Admin, ctx.run.owner_id)
        if user is None or user.status != 1 or user.is_deleted != 0:
            await request_cancel(db, ctx.run_id, ctx.run.owner_id)
            final_result = await acknowledge_cancel(db, ctx.run_id, ctx.lease_token)
            record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure="cancelled", messages=outcome.new_messages)
        else:
            failure_code = None
            for processor in processors:
                check = await processor.on_finalize(db, ctx, final_text)
                final_text = check.final_text
                if check.failure_code is not None:
                    failure_code = check.failure_code
                    break
            if failure_code is not None:
                final_result = await fail_run(db, ctx.run_id, ctx.lease_token, failure_code, checkpoint_id=outcome.checkpoint_id)
                record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure=failure_code, messages=outcome.new_messages)
            else:
                if ctx.should_emit_buffered_text():
                    await append_running_events(
                        db,
                        ctx.run_id,
                        ctx.lease_token,
                        [
                            RunningEventDraft(event_type=RunEventType.TEXT_DELTA, content=final_text[offset : offset + 2048])
                            for offset in range(0, len(final_text), 2048)
                        ],
                    )
                final_result = await complete_run(
                    db,
                    ctx.run_id,
                    ctx.lease_token,
                    checkpoint_id=outcome.checkpoint_id,
                    final_text=final_text,
                    artifact_settings=ctx.settings.artifact,
                )
                record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure=None, messages=outcome.new_messages)
    await notify_run_event(ctx.run_id, terminal=True, redis_enabled=ctx.settings.run.redis_enabled)
    assert final_result is not None
    return final_result


async def execute_text_run(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    model: BaseChatModel | None,
    checkpoint_path: Path,
    *,
    resolve_model: ModelResolver | None = None,
    resolve_tools: ToolResolver | None = None,
    resume: bool = False,
    timeout_seconds: float | None = None,
    lease_seconds: int = 30,
    poll_seconds: float = 5,
    processors: Sequence[PostTurnProcessor] | None = None,
    settings: AppSettings | None = None,
) -> AgentRun:
    ctx = await prepare_run_context(
        sessions,
        run_id,
        model,
        resolve_model=resolve_model,
        resolve_tools=resolve_tools,
        resume=resume,
        timeout_seconds=timeout_seconds,
        lease_seconds=lease_seconds,
        poll_seconds=poll_seconds,
        settings=settings,
    )
    if isinstance(ctx, AgentRun):
        return ctx
    active_processors = default_post_turn_processors() if processors is None else processors
    try:
        async with open_async_checkpointer(checkpoint_path, settings=ctx.context.settings.run) as checkpointer:
            def build_runtime() -> HarnessRuntimeAdapter:
                memory_ctx = ctx.context.tool_context(ctx.sessions) if ctx.run.session_id is not None else None
                pipeline = HarnessToolPipeline(
                    ctx.context,
                    sessions=ctx.sessions,
                    tools=ctx.tools,
                    interrupt_on=ctx.interrupt_on,
                    skill_files=ctx.skill_files,
                    session_allowed_names=ctx.session_allowed_names,
                    resuming_call_ids=ctx.original_calls,
                    memory_context=memory_ctx,
                )
                return HarnessRuntimeAdapter(
                    ctx.runtime_config,
                    model=ctx.model,
                    tools=ctx.tools,
                    checkpointer=checkpointer,
                    sessions=ctx.sessions,
                    tool_pipeline=pipeline,
                    model_caller=partial(invoke_step_model, ctx),
                    deferred_tools=ctx.context.authorization.deferred_tools,
                    tool_specs=ctx.context.authorization.tool_specs,
                    allowed_names=ctx.context.authorization.allowed_names,
                    skill_files=ctx.skill_files,
                    memory_context=memory_ctx,
                    summarizer=partial(summarize_history, ctx),
                    budget_observer=partial(observe_context_budget, ctx.sessions, ctx.run_id, ctx.lease_token),
                )

            runtime = build_runtime()
            prepared = await reconcile_checkpoint(ctx, runtime)
            if isinstance(prepared, AgentRun):
                return prepared
            outcome = await run_loop(ctx, runtime, build_runtime, prepared, active_processors)
            if isinstance(outcome, AgentRun):
                return outcome
            return await finalize_run(ctx, outcome, active_processors)
    except (Exception, asyncio.CancelledError) as exc:
        return await handle_execution_exception(ctx, exc)
    finally:
        if isinstance(ctx.resolve_tools, RunSessionCloseAware):
            with suppress(Exception):
                await ctx.resolve_tools.close_run(ctx.run_id)
