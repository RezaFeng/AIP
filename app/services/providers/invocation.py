import asyncio
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from anthropic import (
    APIConnectionError as AnthropicConnectionError,
    APIStatusError as AnthropicStatusError,
    APITimeoutError as AnthropicTimeoutError,
)
from httpx import TimeoutException as HttpTimeoutError
from langchain_core.callbacks import AsyncCallbackHandler
from langchain_core.runnables import RunnableConfig
from langchain_core.runnables.config import (
    ensure_config,
    get_async_callback_manager_for_config,
    patch_config,
    set_config_context,
)
from loguru import logger
from openai import (
    APIConnectionError as OpenAIConnectionError,
    APIStatusError as OpenAIStatusError,
    APITimeoutError as OpenAITimeoutError,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.model import UpstreamRetryOperation
from app.core.enums.run import RunModelAttemptStatus
from app.services.providers.model_adapter import classify_model_failure
from app.services.providers.retry_cooldown import claim_recovery_probe, finish_recovery_probe, open_cooldown
from app.services.providers.retry_policy import (
    RETRYABLE_HTTP_STATUSES,
    retry_after_seconds,
    retry_delay_seconds as calculate_retry_delay_seconds,
)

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
    current: BaseException | None = exc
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
        if current is None or current.__cause__ is None:
            break
        current = current.__cause__
    return None


def reported_model_usage(message: Any) -> tuple[int | None, int | None, int | None]:
    usage = getattr(message, "usage_metadata", None)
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


async def invoke_with_provider_retry(
    invoke: Callable[[], Awaitable[ResultT]],
    sessions: async_sessionmaker[AsyncSession],
    *,
    deadline: float | None = None,
    provider_id: int | None = None,
    operation: UpstreamRetryOperation = UpstreamRetryOperation.CHAT,
    reported_usage: Callable[[ResultT], tuple[int | None, int | None, int | None]] | None = None,
    max_retries: int = 1,
    retry_delay_seconds: float = 1.0,
    log_context: str = "",
    on_attempt_start: Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[int]] | None = None,
    on_first_data: Callable[[int], Awaitable[None]] | None = None,
    on_attempt_finish: Callable[[int, dict[str, int | str | None]], Awaitable[None]] | None = None,
    config: RunnableConfig | None = None,
) -> ResultT:
    attempt = 1
    loop = asyncio.get_running_loop()
    retry_until = loop.time() + MODEL_RETRY_WINDOW_SECONDS

    while True:
        async with _retry_deadline(retry_until if attempt > 1 else None):
            async with sessions.begin() as db:
                probe = await claim_recovery_probe(db, provider_id, operation) if provider_id is not None else None
                attempt_sequence = await on_attempt_start(db, operation) if on_attempt_start is not None else attempt

            async def record_response(sequence: int = attempt_sequence) -> None:
                if on_first_data is not None:
                    await on_first_data(sequence)

            observer = ModelDataObserver(record_response)
            inherited = ensure_config(config)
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
                    "模型响应前发生短暂故障 {} retry={} delay_seconds={:.3f} error_type={}",
                    log_context,
                    attempt,
                    delay,
                    type(exc).__name__,
                )
            finally:
                outcome["elapsed_ms"] = round((loop.time() - started) * 1000)
                if on_attempt_finish is not None:
                    await on_attempt_finish(attempt_sequence, outcome)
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
