import asyncio
import json
import re
from collections.abc import Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from itertools import islice
import httpx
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

from app.core.enums.run import RunCallFailure, RunCallKind
from app.core.enums.tool import ToolEffect, ToolFeedbackFailure, ToolKind, ToolLeaseKind
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.tool import ToolExecutionGate, ToolExecutionLease
from app.services.sandbox.resources import SandboxConfigurationError, SandboxExecutionError

_SENSITIVE_KEY_EXACT = frozenset(
    {
        "authorization",
        "proxyauthorization",
        "cookie",
        "setcookie",
        "password",
        "passwd",
        "secret",
        "clientsecret",
        "apikey",
        "xapikey",
        "token",
        "accesstoken",
        "refreshtoken",
        "idtoken",
        "bearertoken",
        "authtoken",
        "sessiontoken",
        "privatekey",
        "headers",
        "requestheaders",
        "responseheaders",
    }
)
_SAFE_TOKEN_KEYS = frozenset(
    {
        "nextpagetoken",
        "pagetoken",
        "paginationtoken",
        "tokencount",
        "tokens",
        "inputtokens",
        "outputtokens",
        "totaltokens",
        "prompttokens",
        "completiontokens",
    }
)
_KEY_STRIP_RE = re.compile(r"[^a-z0-9]")
_SENSITIVE_KEY_SUFFIX_RE = re.compile(r"(authorization|cookie|password|passwd|secret|apikey|privatekey)$")
_SENSITIVE_TOKEN_SUFFIX_RE = re.compile(r"(access|refresh|auth|bearer|session|api|csrf)token$")
_HEADER_LINE_SECRET_RE = re.compile(r"(?im)^(authorization|proxy-authorization|cookie|set-cookie)\s*[:=].*$")
_BEARER_SECRET_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+")
_KV_SECRET_RE = re.compile(r"(?i)(authorization|cookie|password|api[_-]?key|access[_-]?token|secret)\s*[:=]\s*[^\s,;]+")


def _is_sensitive_key(key: str) -> bool:
    normalized = _KEY_STRIP_RE.sub("", key.lower())
    if normalized in _SAFE_TOKEN_KEYS:
        return False
    if normalized in _SENSITIVE_KEY_EXACT:
        return True
    return bool(_SENSITIVE_KEY_SUFFIX_RE.search(normalized) or _SENSITIVE_TOKEN_SUFFIX_RE.search(normalized))


def _scrub_plain_text(value: str, secrets: tuple[str, ...]) -> str:
    for secret in secrets:
        value = value.replace(secret, "[已脱敏]")
    value = _HEADER_LINE_SECRET_RE.sub(r"\1=[已脱敏]", value)
    value = _BEARER_SECRET_RE.sub("Bearer [已脱敏]", value)
    value = _KV_SECRET_RE.sub(r"\1=[已脱敏]", value)
    return value


def _redact_node(value: Any, normalized_secrets: tuple[str, ...], depth: int) -> Any:
    if depth > 48:
        raise ValueError("工具结果结构过深")
    if isinstance(value, dict):
        return {
            _redact_node(str(key), normalized_secrets, depth + 1): "[已脱敏]"
            if _is_sensitive_key(str(key))
            else _redact_node(item, normalized_secrets, depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact_node(item, normalized_secrets, depth + 1) for item in value]
    if isinstance(value, str):
        scrubbed = value
        for secret in normalized_secrets:
            scrubbed = scrubbed.replace(secret, "[已脱敏]")
        stripped = scrubbed.lstrip()
        if stripped.startswith(("{", "[")):
            try:
                parsed = json.loads(scrubbed)
            except ValueError:
                return _scrub_plain_text(scrubbed, ())
            except RecursionError:
                return "[结构过深或无法安全解析的 JSON 文本已隐藏]"
            try:
                redacted_json = _redact_node(parsed, normalized_secrets, depth + 1)
                return json.dumps(redacted_json, ensure_ascii=False, separators=(",", ":")).encode(errors="backslashreplace").decode()
            except (ValueError, RecursionError):
                return "[结构过深或无法安全解析的 JSON 文本已隐藏]"
        return _scrub_plain_text(scrubbed, ())
    return value


def redact_sensitive_value(value: Any, *, secrets: Sequence[str | None] = ()) -> Any:
    normalized = tuple(sorted({s for s in secrets if isinstance(s, str) and s}, key=len, reverse=True))
    return _redact_node(value, normalized, 0)


MAX_PUBLIC_TOOL_PREVIEW_CHARS = 4096


def build_tool_event_preview(
    value: Any,
    *,
    max_chars: int = MAX_PUBLIC_TOOL_PREVIEW_CHARS,
    secrets: Sequence[str | None] = (),
) -> tuple[str | None, bool]:
    """将工具入参或输出递归脱敏并截断为有界公开预览文本。"""
    if value is None:
        return None, False
    if isinstance(value, str):
        if not value.strip():
            return None, False
        redacted = redact_sensitive_value(value, secrets=secrets)
        text = redacted if isinstance(redacted, str) else str(redacted)
    elif isinstance(value, (dict, list)):
        if not value:
            return None, False
        redacted = redact_sensitive_value(value, secrets=secrets)
        try:
            text = json.dumps(redacted, ensure_ascii=False, indent=2, default=str)
        except (TypeError, ValueError):
            text = str(redacted)
    else:
        redacted = redact_sensitive_value(value, secrets=secrets)
        text = str(redacted).strip()
    if not text or not text.strip():
        return None, False
    if len(text) > max_chars:
        return text[:max_chars], True
    return text, False


def extract_stored_result_artifact_id(raw_content: Any) -> str | None:
    """从工具返回内容中提取 delivery=stored 的产物 ID。"""
    payload: Any = None
    if isinstance(raw_content, dict):
        payload = raw_content
    elif isinstance(raw_content, str):
        stripped = raw_content.lstrip()
        if stripped.startswith("{") and len(raw_content) <= 64 * 1024:
            try:
                payload = json.loads(raw_content)
            except (ValueError, TypeError):
                return None
    if not isinstance(payload, dict) or payload.get("delivery") != "stored":
        return None
    artifact_id = payload.get("artifact_id")
    if isinstance(artifact_id, str) and 1 <= len(artifact_id) <= 36:
        return artifact_id
    return None


def _short_label(value: Any, limit: int = 48) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = " ".join(value.strip().split())
    if not cleaned:
        return ""
    return cleaned if len(cleaned) <= limit else cleaned[: limit - 1] + "…"


def _basename_label(value: Any, limit: int = 48) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = value.strip().rstrip("/")
    if not cleaned:
        return ""
    name = cleaned.rsplit("/", 1)[-1]
    return _short_label(name or cleaned, limit)


def summarize_tool_call_activity(
    tool_name: str,
    display_name: str | None,
    redacted_args: Mapping[str, Any] | None,
    *,
    call_kind: RunCallKind | None = None,
) -> str:
    """基于已脱敏参数生成面向普通用户的简洁中文动作摘要。"""
    args = redacted_args if isinstance(redacted_args, Mapping) else {}
    summary = ""
    if tool_name == "read_workspace_file":
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"读取文件 {target}" if target else "读取工作区文件"
    elif tool_name == "write_workspace_file":
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"写入文件 {target}" if target else "写入工作区文件"
    elif tool_name == "edit_workspace_file":
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"编辑文件 {target}" if target else "编辑工作区文件"
    elif tool_name == "delete_workspace_file":
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"删除文件 {target}" if target else "删除工作区文件"
    elif tool_name == "move_workspace_file":
        src = _basename_label(args.get("source_path") or args.get("src"), 24)
        dst = _basename_label(args.get("target_path") or args.get("dst"), 24)
        summary = f"移动文件 {src} → {dst}" if src and dst else "移动工作区文件"
    elif tool_name == "glob_workspace_files":
        pat = _short_label(args.get("pattern"), 40)
        summary = f"查找文件 {pat}" if pat else "查找工作区文件"
    elif tool_name == "grep_workspace_files":
        pat = _short_label(args.get("pattern") or args.get("query"), 36)
        summary = f"搜索内容「{pat}」" if pat else "搜索文件内容"
    elif tool_name == "publish_workspace_file":
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"发布交付文件 {target}" if target else "发布交付文件"
    elif tool_name == "list_session_files":
        summary = "查看会话文件清单"
    elif tool_name == "read_session_file":
        target = _short_label(args.get("filename") or args.get("artifact_id"), 36)
        summary = f"读取会话文件 {target}" if target else "读取会话文件"
    elif tool_name == "read_tool_result":
        summary = "读取完整工具结果"
    elif tool_name == "execute_python":
        summary = "运行 Python 代码"
    elif tool_name == "execute_bash":
        cmd = args.get("command") or args.get("cmd")
        first_line = _short_label(cmd.splitlines()[0] if isinstance(cmd, str) and cmd.splitlines() else cmd, 40)
        summary = f"执行命令「{first_line}」" if first_line else "执行终端命令"
    elif tool_name == "load_skill":
        skill = _short_label(args.get("skill_name") or args.get("name"), 36)
        summary = f"加载技能「{skill}」" if skill else "加载技能说明"
    elif tool_name == "search_skills":
        query = _short_label(args.get("query"), 36)
        summary = f"检索技能「{query}」" if query else "检索可用技能"
    elif tool_name == "run_skill_script":
        script = _basename_label(args.get("script") or args.get("script_name") or args.get("path"), 36)
        summary = f"运行技能脚本 {script}" if script else "运行技能脚本"
    elif tool_name == "tool_search":
        query = _short_label(args.get("query"), 36)
        summary = f"检索可用工具「{query}」" if query else "检索可用工具"
    elif tool_name == "delegate_to_agent":
        tasks = args.get("tasks")
        if isinstance(tasks, list) and tasks:
            titles = [_short_label(item.get("task") or item.get("role"), 18) for item in tasks if isinstance(item, Mapping)]
            titles = [t for t in titles if t]
            if titles:
                joined = "、".join(titles[:3]) + ("等" if len(titles) > 3 else "")
                summary = f"委派 {len(tasks)} 个子代理：{joined}"
            else:
                summary = f"委派 {len(tasks)} 个子代理执行任务"
        else:
            summary = "委派子代理执行任务"
    elif tool_name == "await_subagents":
        summary = "等待子代理返回结果"
    elif tool_name == "send_message_to_subagent":
        msg = _short_label(args.get("message"), 32)
        summary = f"向子代理补充：{msg}" if msg else "向子代理补充指令"
    elif tool_name == "cancel_subagent":
        summary = "停止子代理任务"
    elif tool_name == "read_delivery":
        summary = "读取子代理完整交付"
    elif tool_name == "discover_agents":
        query = _short_label(args.get("query"), 36)
        summary = f"检索专职智能体「{query}」" if query else "检索专职智能体"
    elif tool_name in ("ask_user", "ask_user_question"):
        summary = "向用户发起确认提问"
    else:
        base = (display_name or tool_name or "调用工具").strip()
        hint = ""
        for k, v in args.items():
            if not _is_sensitive_key(str(k)) and isinstance(v, str) and v.strip() and v != "[已脱敏]":
                hint = _short_label(v, 32)
                break
        if call_kind == RunCallKind.MCP:
            summary = f"调用 {base}（{hint}）" if hint else f"调用 {base}"
        else:
            summary = f"{base}（{hint}）" if hint else base
    return summary[:120]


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


class RemoteToolError(ToolException):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class RemoteCallTimeoutError(ToolException):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure = RunCallFailure.TIMEOUT) -> None:
        super().__init__(message)
        self.failure_code = failure_code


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
    if not isinstance(error, (ToolArgumentsError, ScriptInputToolError, RemoteToolError, RemoteCallTimeoutError)):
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
    def __init__(self, message: str = "", *, failure_code: RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class ToolNotSentTimeoutError(ToolNotSentError, TimeoutError):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure = RunCallFailure.TIMEOUT) -> None:
        super().__init__(message, failure_code=failure_code)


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


class ToolExecutionError(Exception):
    pass


def tool_result_failure(content: object) -> RunCallFailure:
    if isinstance(content, str) and len(content) <= 16 * 1024:
        try:
            payload = json.loads(content)
        except (ValueError, TypeError):
            payload = None
        if isinstance(payload, dict):
            code = payload.get("error")
            if isinstance(code, str) and code in set(ToolFeedbackFailure):
                return RunCallFailure(code)
    return RunCallFailure.EXECUTION_ERROR


def tool_exception_failure(error: BaseException) -> RunCallFailure:
    explicit = getattr(error, "failure_code", None)
    if isinstance(explicit, RunCallFailure):
        return explicit
    if request_not_sent(error) and isinstance(error.__cause__, Exception):
        return tool_exception_failure(error.__cause__)
    if isinstance(error, BaseExceptionGroup):
        reasons = {tool_exception_failure(item) for item in error.exceptions}
        return next(iter(reasons)) if len(reasons) == 1 else RunCallFailure.EXECUTION_ERROR
    if isinstance(error, (TimeoutError, httpx.TimeoutException)):
        return RunCallFailure.TIMEOUT
    if isinstance(error, asyncio.CancelledError):
        return RunCallFailure.INTERRUPTED
    if isinstance(error, PermissionError):
        return RunCallFailure.PERMISSION_DENIED
    if isinstance(error, ToolArgumentsError):
        return RunCallFailure.INVALID_ARGUMENTS
    if isinstance(error, ScriptInputToolError):
        return RunCallFailure.INPUT_REJECTED
    if isinstance(error, ToolException):
        return tool_result_failure(str(error))
    if isinstance(error, SandboxExecutionError):
        return error.failure_code
    if isinstance(error, SandboxConfigurationError):
        return RunCallFailure.CONFIGURATION_ERROR
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        if status in (401, 403):
            return RunCallFailure.AUTHENTICATION_FAILED
        return RunCallFailure.RATE_LIMITED if status == 429 else RunCallFailure.REMOTE_ERROR
    if isinstance(error, (httpx.TransportError, ConnectionError)):
        return RunCallFailure.CONNECTION_FAILED
    if isinstance(error, ValueError):
        known = {
            "脚本执行失败": RunCallFailure.SCRIPT_FAILED,
            "脚本必须输出一个 JSON 值": RunCallFailure.INVALID_OUTPUT,
            "脚本输出超过 64 KiB": RunCallFailure.RESPONSE_LIMIT,
            "Tool 授权已失效": RunCallFailure.PERMISSION_DENIED,
        }
        return known.get(str(error), RunCallFailure.EXECUTION_ERROR)
    return RunCallFailure.EXECUTION_ERROR


def record_tool_execution_metric(
    *,
    tool_name: str,
    tool_kind: ToolKind | None,
    call_kind: RunCallKind,
    effect: ToolEffect,
    succeeded: bool,
    duration_ms: float,
    owner_id: int,
) -> None:
    with suppress(Exception):
        logger.info(
            "tool_execution_metric tool_name={} tool_kind={} call_kind={} effect={} succeeded={} duration_ms={:.3f} owner_id={}",
            tool_name,
            tool_kind.value if tool_kind is not None else "builtin",
            call_kind.value,
            effect.value,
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
