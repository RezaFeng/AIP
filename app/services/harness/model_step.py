import asyncio
import time
from anthropic import (
    APIConnectionError as AnthropicConnectionError,
    APIStatusError as AnthropicStatusError,
    APITimeoutError as AnthropicTimeoutError,
)
from collections.abc import Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from httpx import TimeoutException as HttpTimeoutError
from langchain_core.callbacks import AsyncCallbackHandler
from langchain_core.messages import AIMessage, AIMessageChunk, BaseMessage, HumanMessage, get_buffer_string
from langchain_core.runnables import RunnableConfig
from langchain_core.runnables.config import (
    ensure_config,
    get_async_callback_manager_for_config,
    patch_config,
    set_config_context,
)
from langgraph.types import Command
from loguru import logger
from openai import (
    APIConnectionError as OpenAIConnectionError,
    APIStatusError as OpenAIStatusError,
    APITimeoutError as OpenAITimeoutError,
)
from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typing import Any, TypeVar

from app.core.enums.model import ModelOutputLimitReason, UpstreamRetryOperation
from app.core.enums.run import RunEventType, RunModelAttemptStatus, RunModelFailureReason, RunState, RunTimeoutReason
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, ModelCallRecord
from app.services.harness.budget import PreparedModelInput
from app.services.harness.context import (
    CONVERSATION_SUMMARY_PROMPT,
    RunExecutionContext,
    summary_messages_without_images,
)
from app.services.harness.graph import RuntimeAdapter
from app.services.providers.model_adapter import classify_model_failure, is_model_context_overflow
from app.services.providers.model_availability import record_model_availability
from app.services.providers.model_stream import public_reasoning_text
from app.services.providers.retry_cooldown import claim_recovery_probe, finish_recovery_probe, open_cooldown
from app.services.providers.retry_policy import (
    RETRYABLE_HTTP_STATUSES,
    retry_after_seconds,
    retry_delay_seconds as calculate_retry_delay_seconds,
)
from app.services.runs.lifecycle import (
    ModelCallBudgetExceeded,
    RunConflictError,
    TokenBudgetExceeded,
    acknowledge_cancel,
    append_model_attempt,
    append_model_boundary,
    fail_run,
    record_model_tokens,
    reserve_model_call,
    timeout_run,
)
from app.services.runs.streaming.bus import RunEventBuffer, notify_run_event
from app.services.skills.reports import required_report_skill_ids


ResultT = TypeVar("ResultT")
MODEL_RETRY_WINDOW_SECONDS = 30


class ModelRetryWindowExpired(TimeoutError):
    pass


@asynccontextmanager
async def _retry_deadline(deadline: float | None):
    timeout = asyncio.timeout_at(deadline)
    try:
        async with timeout:
            yield
    except TimeoutError as exc:
        if timeout.expired():
            raise ModelRetryWindowExpired("模型重试窗口已到期") from exc
        raise


def model_retry_hint(exc: Exception) -> tuple[float, int | None] | None:
    current = exc
    for _ in range(8):
        if isinstance(current, (OpenAITimeoutError, AnthropicTimeoutError)):
            return None
        if isinstance(current, (OpenAIConnectionError, AnthropicConnectionError)):
            return 0, None
        if isinstance(current, (OpenAIStatusError, AnthropicStatusError)):
            headers = current.response.headers
            body = current.body
            if isinstance(body, dict):
                body = body.get("error", body)
            if (
                current.status_code not in RETRYABLE_HTTP_STATUSES
                or headers.get("x-should-retry", "").lower() == "false"
                or isinstance(body, dict)
                and body.get("code") in ("insufficient_quota", "billing_hard_limit_reached")
            ):
                return None
            return retry_after_seconds(headers), current.status_code
        if current.__cause__ is None:
            break
        current = current.__cause__
    return None


class ModelDataObserver(AsyncCallbackHandler):

    run_inline = True

    def __init__(self, record_response: Callable[[], Awaitable[None]]) -> None:
        self.received_data = False
        self.record_response = record_response

    async def _received(self) -> None:
        if self.received_data:
            return
        self.received_data = True
        await self.record_response()

    async def on_llm_new_token(self, token: str, **kwargs: Any) -> None:
        await self._received()

    async def on_stream_event(self, event: Any, **kwargs: Any) -> None:
        await self._received()

    async def on_llm_end(self, response: Any, **kwargs: Any) -> None:
        await self._received()


async def invoke_model_with_connection_retry(
    invoke: Callable[[], Awaitable[ResultT]],
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    *,
    deadline: float | None = None,
    provider_id: int | None = None,
    operation: UpstreamRetryOperation = UpstreamRetryOperation.CHAT,
    reported_usage: Callable[[ResultT], tuple[int | None, int | None, int | None]] | None = None,
    max_retries: int = 1,
    retry_delay_seconds: float = 1.0,
) -> ResultT:
    attempt = 1
    loop = asyncio.get_running_loop()
    retry_until = loop.time() + MODEL_RETRY_WINDOW_SECONDS

    async def record(event_type: RunEventType, attempt_sequence: int, trace: dict[str, int | str | None] | None = None) -> None:
        try:
            async with sessions.begin() as db:
                await append_model_attempt(db, run_id, lease_token, event_type, attempt_sequence, trace=trace)
        except RunConflictError:
            return
        except SQLAlchemyError as exc:
            logger.warning("模型尝试诊断写入失败 run_id={} event_type={} error_type={}", run_id, event_type, type(exc).__name__)

    while True:
        async with _retry_deadline(retry_until if attempt > 1 else None):
            async with sessions.begin() as db:
                probe = await claim_recovery_probe(db, provider_id, operation) if provider_id is not None else None
                await reserve_model_call(db, run_id, lease_token)
                trace = {
                    "operation": operation,
                }
                attempt_sequence = await append_model_attempt(db, run_id, lease_token, RunEventType.MODEL_ATTEMPT_STARTED, trace=trace)

            async def record_response(sequence: int = attempt_sequence) -> None:
                await record(RunEventType.MODEL_ATTEMPT_RESPONDING, sequence)

            observer = ModelDataObserver(record_response)
            inherited = ensure_config()
            callbacks = get_async_callback_manager_for_config(inherited).copy()
            callbacks.add_handler(observer, inherit=True)
            cooldown = None
            outcome: dict[str, int | str | None] = {
                "status": RunModelAttemptStatus.UNKNOWN,
            }
            started = loop.time()
            try:
                with set_config_context(patch_config(inherited, callbacks=callbacks)) as context:
                    result = await asyncio.create_task(invoke(), context=context)
                total, input_tokens, output_tokens = reported_usage(result) if reported_usage else (None, None, None)
                outcome = {
                    "status": RunModelAttemptStatus.SUCCEEDED,
                    "total_tokens": total,
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                }
                return result
            except asyncio.CancelledError:
                now = loop.time()
                timed_out = (deadline is not None and now >= deadline) or (attempt > 1 and now >= retry_until)
                outcome = {
                    "status": RunModelAttemptStatus.TIMED_OUT if timed_out else RunModelAttemptStatus.CANCELLED,
                }
                raise
            except Exception as exc:
                failure, status_code = classify_model_failure(exc)
                if isinstance(exc, (TimeoutError, HttpTimeoutError, OpenAITimeoutError, AnthropicTimeoutError)):
                    outcome = {
                        "status": RunModelAttemptStatus.TIMED_OUT,
                        "upstream_status_code": status_code,
                    }
                else:
                    outcome = {
                        "status": RunModelAttemptStatus.FAILED,
                        "failure_code": failure,
                        "upstream_status_code": status_code,
                    }
                fault = None if observer.received_data else model_retry_hint(exc)
                if fault is None:
                    raise
                hint, status = fault
                delay = max(hint, calculate_retry_delay_seconds(attempt, retry_delay_seconds))
                now = loop.time()
                retry_allowed = (
                    attempt <= max_retries
                    and now + delay < retry_until
                    and (deadline is None or hint == 0 or now + delay < deadline)
                    and (probe is None or status is None)
                )
                if status is not None and (not retry_allowed or hint > 0):
                    cooldown = status, (max(4.0, delay) if not retry_allowed else hint)
                if not retry_allowed:
                    raise
                last_failure = exc
                logger.warning(
                    "模型响应前发生短暂故障 run_id={} retry={} delay_seconds={:.3f} error_type={}",
                    run_id,
                    attempt,
                    delay,
                    type(exc).__name__,
                )
            finally:
                outcome["elapsed_ms"] = round((loop.time() - started) * 1000)
                await record(RunEventType.MODEL_ATTEMPT_FINISHED, attempt_sequence, outcome)
                if provider_id is not None and (probe is not None or cooldown is not None):
                    async with sessions.begin() as db:
                        if probe is not None:
                            await finish_recovery_probe(db, provider_id, operation, probe)
                        if cooldown is not None:
                            await open_cooldown(db, provider_id, operation, *cooldown)
        if loop.time() + delay >= retry_until:
            raise last_failure
        await asyncio.sleep(delay)
        if loop.time() >= retry_until:
            raise last_failure
        attempt += 1


class LeaseMonitorError(Exception):
    pass


class TokenUsageUnavailableError(Exception):
    pass


class SummaryModelError(Exception):
    pass


class ModelExecutionTimeout(TimeoutError):
    pass


class ModelProviderTimeout(TimeoutError):
    pass


class ModelOutputLimitExceeded(Exception):
    pass


def reported_model_usage(message: AIMessage) -> tuple[int | None, int | None, int | None]:
    usage = message.usage_metadata
    if not isinstance(usage, dict):
        return None, None, None
    reported = usage.get("total_tokens")
    input_tokens = usage.get("input_tokens")
    output_tokens = usage.get("output_tokens")
    combined = (
        input_tokens + output_tokens
        if type(input_tokens) is int and input_tokens >= 0 and type(output_tokens) is int and output_tokens >= 0
        else None
    )
    total = None
    if type(reported) is int and reported >= 0:
        total = max(reported, combined) if combined is not None and combined >= 0 else reported
    elif combined is not None and combined >= 0:
        total = combined
    return total, input_tokens if combined is not None else None, output_tokens if combined is not None else None


async def account_model_response(
    message: AIMessage,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    max_total_tokens: int | None,
) -> None:
    tokens, _, _ = reported_model_usage(message)
    token_exceeded = False
    if tokens is not None:
        async with sessions.begin() as db:
            token_exceeded = await record_model_tokens(db, run_id, lease_token, tokens)
    if tokens is None and max_total_tokens is not None:
        raise TokenUsageUnavailableError("上游未报告完整 Token 用量")
    if token_exceeded:
        raise TokenBudgetExceeded("总 Token 用量已超过上限")


def check_model_output(message: AIMessage, model_usage: list[AIMessage]) -> None:
    model_usage.append(AIMessage(content="", usage_metadata=message.usage_metadata))
    metadata = message.response_metadata
    reason = metadata.get("finish_reason") or metadata.get("stop_reason") or metadata.get("stopReason")
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")


def _exception_cause_types(error: BaseException) -> list[str]:
    names = []
    seen = {id(error)}
    current = error.__cause__ or error.__context__
    while current is not None and id(current) not in seen and len(names) < 5:
        seen.add(id(current))
        names.append(type(current).__name__[:80])
        current = current.__cause__ or current.__context__
    return names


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


async def observe_context_budget(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    budget: dict,
) -> None:
    async with sessions.begin() as db:
        await db.execute(
            update(AgentRun)
            .where(AgentRun.id == run_id, AgentRun.lease_token == lease_token, AgentRun.state == RunState.RUNNING)
            .values(context_budget=budget)
        )


async def finish_interrupted(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    failure_code: str,
    *,
    catalog_model: ModelCatalog | None = None,
    started: float | None = None,
    model_usage: Sequence | None = None,
    upstream_status_code: int | None = None,
    redis_enabled: bool = False,
) -> AgentRun:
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
                    return run
            except RunConflictError:
                continue
        if interrupted_result is not None:
            await notify_run_event(run_id, terminal=True, redis_enabled=redis_enabled)
            return interrupted_result
    async with sessions() as db:
        latest = await db.get(AgentRun, run_id)
        if latest is None:
            raise RunConflictError("运行已不存在")
        return latest


async def stream_model_text(
    runtime: RuntimeAdapter,
    invocation: dict | Command,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    *,
    publish_text: bool = True,
    check_skill_reports: bool = False,
    publish_reasoning: bool = True,
    flush_interval_ms: int = 50,
    flush_max_chars: int = 1024,
    redis_enabled: bool = False,
) -> None:
    async def _suppress_skill_report_text(db: AsyncSession) -> bool:
        return bool(await required_report_skill_ids(db, run_id))

    buffer = RunEventBuffer(
        sessions,
        run_id,
        lease_token,
        flush_interval_ms=flush_interval_ms,
        flush_max_chars=flush_max_chars,
        redis_enabled=redis_enabled,
        should_suppress_text=_suppress_skill_report_text if check_skill_reports else None,
    )
    segment_id = None
    stream = aiter(runtime.events(invocation))
    next_task: asyncio.Task | None = None
    try:
        while True:
            if next_task is None:
                next_task = asyncio.ensure_future(anext(stream))
            timeout = buffer.time_until_flush()
            done, _ = await asyncio.wait({next_task}, timeout=timeout)
            if not done:
                await buffer.flush_live()
                continue
            try:
                mode, payload = next_task.result()
            except StopAsyncIteration:
                next_task = None
                break
            next_task = None
            if mode == "updates" and isinstance(payload, dict) and "model" in payload and segment_id is not None:
                await buffer.commit_segment(finish_segment_id=segment_id)
                segment_id = None
            if mode != "messages":
                continue
            message, metadata = payload
            if metadata.get("langgraph_node") != "model" or not isinstance(message, (AIMessage, AIMessageChunk)):
                continue
            reasoning = public_reasoning_text(message) if publish_reasoning else ""
            content = str(message.text) if publish_text else ""
            identity = str(message.id or f"step:{metadata.get('langgraph_step', 0)}")
            if segment_id != identity:
                await buffer.commit_segment()
                async with sessions.begin() as db:
                    event = await append_model_boundary(db, run_id, lease_token, identity)
                await notify_run_event(run_id, event.sequence, redis_enabled=redis_enabled)
                buffer.start_segment(identity, anchor_seq=event.sequence)
                segment_id = identity
            if reasoning:
                await buffer.add_reasoning(reasoning)
            if content:
                await buffer.add_text(content)
    finally:
        if next_task is not None and not next_task.done():
            next_task.cancel()
            with suppress(asyncio.CancelledError, StopAsyncIteration):
                await next_task
        elif next_task is not None and next_task.done() and not next_task.cancelled():
            with suppress(StopAsyncIteration):
                next_task.exception()
        aclose = getattr(stream, "aclose", None)
        if aclose is not None:
            with suppress(Exception):
                await aclose()
        with suppress(RunConflictError):
            await buffer.commit_segment(allow_cancel_requested=True)


async def summarize_history(ctx: RunExecutionContext, messages: list[BaseMessage]) -> str:
    prompt = CONVERSATION_SUMMARY_PROMPT.format(messages=get_buffer_string(summary_messages_without_images(messages)))

    async def invoke() -> AIMessage:
        return await ctx.model.ainvoke([HumanMessage(content=prompt)])

    model_deadline = asyncio.timeout(ctx.run.model_timeout_seconds)
    try:
        async with model_deadline:
            response = await invoke_model_with_connection_retry(
                invoke,
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                deadline=model_deadline.when(),
                provider_id=ctx.catalog_model.provider_id if ctx.catalog_model is not None else None,
                operation=UpstreamRetryOperation.SUMMARY,
                reported_usage=reported_model_usage,
                max_retries=ctx.settings.run.model_retry_max_attempts,
                retry_delay_seconds=ctx.settings.run.model_retry_delay_seconds,
            )
    except TimeoutError as exc:
        if model_deadline.expired() or isinstance(exc, ModelRetryWindowExpired):
            raise ModelExecutionTimeout("摘要模型调用超过时限") from exc
        raise ModelProviderTimeout("摘要模型上游读取超时") from exc
    except (
        OpenAITimeoutError,
        AnthropicTimeoutError,
        HttpTimeoutError,
        ModelCallBudgetExceeded,
        TokenBudgetExceeded,
        RunConflictError,
    ):
        raise
    except Exception as exc:
        if is_model_context_overflow(exc) or classify_model_failure(exc)[0] != RunModelFailureReason.UPSTREAM:
            raise
        raise SummaryModelError("摘要模型调用失败") from exc
    await account_model_response(response, ctx.sessions, ctx.run_id, ctx.lease_token, ctx.run.max_total_tokens)
    check_model_output(response, ctx.model_usage)
    summary = str(response.text).strip()
    if not summary:
        raise SummaryModelError("对话摘要为空")
    return summary


async def invoke_step_model(
    ctx: RunExecutionContext,
    prepared: PreparedModelInput,
    runnable_config: RunnableConfig,
) -> AIMessage:
    input_messages: list[BaseMessage] = ([prepared.system_message] if prepared.system_message is not None else []) + list(prepared.messages)
    bound_model = ctx.model.bind_tools(prepared.tools) if prepared.tools else ctx.model

    async def invoke() -> AIMessage:
        return await bound_model.ainvoke(input_messages, config=runnable_config)

    started = time.perf_counter()
    model_deadline = asyncio.timeout(ctx.context.budgets.model_timeout_seconds)
    try:
        async with model_deadline:
            response = await invoke_model_with_connection_retry(
                invoke,
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                deadline=model_deadline.when(),
                provider_id=ctx.context.provider_id,
                reported_usage=reported_model_usage,
                max_retries=ctx.settings.run.model_retry_max_attempts,
                retry_delay_seconds=ctx.settings.run.model_retry_delay_seconds,
            )
    except TimeoutError as exc:
        if not model_deadline.expired() and not isinstance(exc, ModelRetryWindowExpired):
            logger.warning(
                "模型上游读取超时 run_id={} elapsed_ms={} cause_types={}",
                ctx.run_id,
                round((time.perf_counter() - started) * 1000),
                _exception_cause_types(exc),
            )
            raise ModelProviderTimeout("模型上游读取超时") from exc
        raise ModelExecutionTimeout("单次模型调用超过时限") from exc
    except Exception as exc:
        logger.warning(
            "模型调用失败 run_id={} elapsed_ms={} error_type={} cause_types={}",
            ctx.run_id,
            round((time.perf_counter() - started) * 1000),
            type(exc).__name__,
            _exception_cause_types(exc),
        )
        raise

    aliases = {
        name: target
        for name, target in ctx.context.authorization.tool_aliases.items()
        if target in ctx.context.authorization.allowed_names and name not in ctx.context.authorization.allowed_names
    }
    if isinstance(response, AIMessage) and response.tool_calls and aliases:
        normalized = [{**call, "name": aliases.get(call["name"], call["name"])} for call in response.tool_calls]
        response = response.model_copy(update={"tool_calls": normalized})
    await account_model_response(response, ctx.sessions, ctx.run_id, ctx.lease_token, ctx.context.budgets.max_total_tokens)
    check_model_output(response, ctx.model_usage)
    return response
