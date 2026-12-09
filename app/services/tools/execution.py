import asyncio
import json
import weakref
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from itertools import islice
from jsonschema import Draft202012Validator
from langchain_core.tools import ToolException
from loguru import logger
from sqlalchemy import delete, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from time import perf_counter
from typing import Any
from uuid import uuid4

from app.core.enums.run import RunCallKind
from app.core.enums.tool import ToolEffect, ToolFeedbackFailure, ToolKind, ToolLeaseKind, ToolResultCacheOutcome
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.tool import ToolExecutionGate, ToolExecutionLease
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.registry import ToolContext


_FALLBACK_MANAGERS: weakref.WeakKeyDictionary[ToolContext, SandboxSessionManager] = weakref.WeakKeyDictionary()


def resolve_tool_sandbox_manager(
    context: ToolContext,
    explicit: SandboxSessionManager | None = None,
) -> SandboxSessionManager:
    if explicit is not None:
        return explicit
    injected = getattr(context, "sandbox_manager", None)
    if injected is not None:
        return injected
    cached = _FALLBACK_MANAGERS.get(context)
    if cached is not None:
        return cached
    settings = getattr(context, "settings", None) or AppSettings()
    created = SandboxSessionManager(settings=settings)
    _FALLBACK_MANAGERS[context] = created
    return created


def effective_tool_timeout(
    agent_timeout: int,
    *,
    kind: ToolKind | None = None,
    timeout_cap: Callable[[AppSettings], int] | None = None,
    settings: AppSettings | None = None,
) -> int:
    active = settings if settings is not None else AppSettings()
    if timeout_cap is not None:
        return min(agent_timeout, timeout_cap(active))
    if kind == ToolKind.MCP:
        return min(agent_timeout, active.mcp.call_timeout_seconds)
    if kind == ToolKind.SCRIPT:
        return min(agent_timeout, active.script_sandbox.execution_timeout_seconds)
    return agent_timeout


MAX_ARGUMENT_ISSUES = 8


class MCPToolError(ToolException):
    pass


MCPReadToolError = MCPToolError


class MCPCallTimeoutError(ToolException):
    pass


class ScriptInputToolError(ToolException):
    pass


class ToolArgumentsError(ToolException):
    pass


def validate_tool_arguments(schema: dict, arguments: dict) -> None:
    errors = list(islice(Draft202012Validator(schema).iter_errors(arguments), MAX_ARGUMENT_ISSUES + 1))
    if not errors:
        return
    issues = []
    for error in errors[:MAX_ARGUMENT_ISSUES]:
        issue = {
            "path": "/" + "/".join(str(part)[:80].replace("~", "~0").replace("/", "~1") for part in error.absolute_path)[:256],
            "rule": str(error.validator)[:64],
        }
        if error.validator == "required" and isinstance(error.instance, dict):
            issue["missing_fields"] = [str(field)[:80] for field in error.validator_value if field not in error.instance][:MAX_ARGUMENT_ISSUES]
        issues.append(issue)
    raise ToolArgumentsError(
        json.dumps(
            {
                "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                "message": "工具尚未执行。请根据工具输入 Schema 补齐或修正参数，使用新的调用 ID 再调用；不要编造缺失的业务数据。",
                "retryable": True,
                "issues": issues,
                "truncated": len(errors) > MAX_ARGUMENT_ISSUES,
            },
            ensure_ascii=False,
        ),
    )


def tool_argument_error_content(error: ToolException) -> str:
    if not isinstance(error, (ToolArgumentsError, ScriptInputToolError, MCPToolError, MCPCallTimeoutError)):
        raise error
    return str(error)


def is_tool_argument_error(content: object) -> bool:
    if not isinstance(content, str) or len(content) > 16 * 1024:
        return False
    try:
        payload = json.loads(content)
    except (ValueError, TypeError):
        return False
    return isinstance(payload, dict) and payload.get("error") == ToolFeedbackFailure.INVALID_ARGUMENTS and payload.get("retryable") is True


def is_confirmed_tool_error(content: object) -> bool:
    if not isinstance(content, str) or len(content) > 16 * 1024:
        return False
    try:
        payload = json.loads(content)
    except (ValueError, TypeError):
        return False
    return isinstance(payload, dict) and payload.get("error") == ToolFeedbackFailure.REMOTE_ERROR and payload.get("confirmed_failure") is True


class ToolNotSentError(ValueError):
    pass


class ToolNotSentTimeoutError(ToolNotSentError, TimeoutError):
    pass


def mark_request_not_sent(error: BaseException) -> None:
    error._ypoint_request_not_sent = True


def request_not_sent(error: BaseException) -> bool:
    if isinstance(error, TimeoutError) and error.__cause__ is not None:
        return request_not_sent(error.__cause__)
    if getattr(error, "_ypoint_request_not_sent", False) is True:
        return True
    if isinstance(error, BaseExceptionGroup):
        return bool(error.exceptions) and all(request_not_sent(item) for item in error.exceptions)
    return isinstance(error, ToolNotSentError)


def record_tool_execution_metric(
    *,
    tool_name: str,
    tool_kind: ToolKind | None,
    call_kind: RunCallKind,
    effect: ToolEffect,
    cache_outcome: ToolResultCacheOutcome,
    succeeded: bool,
    duration_ms: float,
    owner_id: int,
) -> None:
    with suppress(Exception):
        logger.info(
            "tool_execution_metric tool_name={} tool_kind={} call_kind={} effect={} cache_outcome={} succeeded={} duration_ms={:.3f} owner_id={}",
            tool_name,
            tool_kind.value if tool_kind is not None else "builtin",
            call_kind.value,
            effect.value,
            cache_outcome.value,
            succeeded,
            duration_ms,
            owner_id,
        )


TOOL_RUNTIME_CONFIG_KEY = "yp_tool_runtime"


@dataclass(frozen=True, slots=True)
class ToolInvocationRuntime:
    tool_call_id: str | None = None
    verified_snapshot: Any = None
    active_run_verified: bool = False


def extract_tool_runtime(config: Mapping[str, Any] | None) -> ToolInvocationRuntime:
    if not isinstance(config, Mapping):
        return ToolInvocationRuntime()
    configurable = config.get("configurable")
    if not isinstance(configurable, Mapping):
        return ToolInvocationRuntime()
    runtime = configurable.get(TOOL_RUNTIME_CONFIG_KEY)
    return runtime if isinstance(runtime, ToolInvocationRuntime) else ToolInvocationRuntime()


class ToolCapacityError(ValueError):
    pass


async def lock_tool_capacity(db: AsyncSession) -> None:
    table = ToolExecutionGate.__table__
    values = {
        "id": 1,
        "revision": 0,
    }
    dialect = db.bind.dialect.name
    if dialect == "postgresql":
        statement = postgres_insert(table).values(**values).on_conflict_do_nothing(index_elements=[table.c.id])
    elif dialect == "mysql":
        statement = mysql_insert(table).values(**values).on_duplicate_key_update(revision=table.c.revision)
    else:
        statement = sqlite_insert(table).values(**values).on_conflict_do_nothing(index_elements=[table.c.id])
    await db.execute(statement)
    await db.execute(update(ToolExecutionGate).where(ToolExecutionGate.id == 1).values(revision=ToolExecutionGate.revision + 1))


async def acquire_tool_slot(
    db: AsyncSession,
    owner_id: int,
    run_id: str | None,
    kind: ToolLeaseKind,
    timeout_seconds: int,
    *,
    settings: RunRuntimeSettings | None = None,
) -> str:
    await lock_tool_capacity(db)
    now = shanghai_now(naive=True)
    await db.execute(delete(ToolExecutionLease).where(ToolExecutionLease.expires_at <= now))
    active = settings or RunRuntimeSettings()
    if kind == ToolLeaseKind.CALL:
        limits = [(None, active.tool_call_global_limit), (ToolExecutionLease.owner_id == owner_id, active.tool_call_user_limit)]
        if run_id is not None:
            limits.append((ToolExecutionLease.run_id == run_id, active.tool_call_run_limit))
    else:
        limits = [
            (None, active.tool_preparation_global_limit),
            (ToolExecutionLease.owner_id == owner_id, active.tool_preparation_user_limit),
        ]
    for condition, limit in limits:
        query = select(ToolExecutionLease.id).where(ToolExecutionLease.kind == kind)
        if condition is not None:
            query = query.where(condition)
        if len((await db.scalars(query.limit(limit).with_for_update())).all()) >= limit:
            raise ToolCapacityError("工具资源并发已满，请稍后重试")
    token = str(uuid4())
    db.add(
        ToolExecutionLease(
            token=token,
            kind=kind,
            owner_id=owner_id,
            run_id=run_id,
            expires_at=now + timedelta(seconds=timeout_seconds + 30),
            is_deleted=0,
            status=1,
        ),
    )
    await db.flush()
    return token


async def release_tool_slot(sessions: async_sessionmaker[AsyncSession], token: str) -> None:
    async with sessions.begin() as db:
        await db.execute(delete(ToolExecutionLease).where(ToolExecutionLease.token == token))


@asynccontextmanager
async def tool_execution_slot(
    sessions: async_sessionmaker[AsyncSession],
    owner_id: int,
    run_id: str | None,
    kind: ToolLeaseKind,
    timeout_seconds: int,
    *,
    settings: RunRuntimeSettings | None = None,
):
    started = perf_counter()
    channel = "run" if run_id is not None else "api"
    try:
        async with sessions.begin() as db:
            token = await acquire_tool_slot(db, owner_id, run_id, kind, timeout_seconds, settings=settings)
    except ToolCapacityError:
        logger.info("tool_admission kind={} channel={} outcome=capacity_rejected elapsed_ms={}", kind, channel, round((perf_counter() - started) * 1000))
        raise
    try:
        logger.info("tool_admission kind={} channel={} outcome=accepted elapsed_ms={}", kind, channel, round((perf_counter() - started) * 1000))
        yield token
    finally:
        task = asyncio.create_task(release_tool_slot(sessions, token))
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise
        except Exception as exc:
            logger.error("工具资源租约释放失败：{}", type(exc).__name__)
