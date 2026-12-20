import asyncio
from collections.abc import Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from itertools import islice
import json
import re
from time import perf_counter
from typing import Any, Literal

import httpx
from jsonschema import Draft202012Validator
from loguru import logger
from pydantic import ValidationError as PydanticValidationError
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import BinaryContent

from app.core.concurrency import ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunCallFailure, RunCallKind
from app.core.enums.tool import ToolAuthOutcome, ToolAuthReason, ToolEffect, ToolFeedbackFailure, ToolKind, ToolLeaseKind
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.provider import ModelCatalog
from app.services.auth.delegation import (
    Capability,
    ToolAuthorizationDecision,
    ToolBinding,
    build_auth_denial_json,
)
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.compute import SandboxConfigurationError, SandboxExecutionError

RESERVED_TOOL_NAMES = frozenset({"search_tools"})
READ_ONLY_DESCRIPTION_SUFFIX = "[当前仅只读权限，写操作不可执行]"


def build_read_only_refusal_json(tool_label: str) -> str:
    return build_auth_denial_json(
        ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.READ_ONLY_PERMISSION,
        ),
        tool_label,
    )


def supports_tools(model: ModelCatalog | None) -> bool:
    return model is not None and ModelCapability.TOOLS in effective_capabilities(model)


@dataclass(frozen=True, slots=True)
class ToolCatalogEntry:
    model_name: str
    display_name: str
    description: str
    tier: Literal["system", "capability"]
    capability_key: str | None = None
    prompt_group: str | None = None


TOOL_SEARCH_CATALOG_ENTRY = ToolCatalogEntry(
    model_name="search_tools",
    display_name="按需加载工具",
    description="在本轮授权集合内按需检索并加载 MCP 工具参数结构",
    tier="system",
    prompt_group="progressive_loading",
)

DEFAULT_REDACT_PLACEHOLDER = "[已脱敏]"
_KEY_NORM_RE = re.compile(r"[^a-z0-9]")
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
        "credential",
        "credentials",
        "signature",
        "headers",
        "requestheaders",
        "responseheaders",
    }
)
_SENSITIVE_SUFFIX_RE = re.compile(
    r"(authorization|cookie|password|passwd|secret|apikey|privatekey|credential|signature|(?:access|refresh|auth|bearer|session|api|csrf|id)token)$"
)
_TOOL_CONCURRENCY_LIMITER = DistributedConcurrencyLimiter()


def is_sensitive_key(key: str) -> bool:
    norm = _KEY_NORM_RE.sub("", key.lower())
    if norm in {"nextpagetoken", "pagetoken", "paginationtoken"} or norm.endswith(("tokens", "tokencount")) or norm.startswith("tokens"):
        return False
    return norm in _SENSITIVE_KEY_EXACT or bool(_SENSITIVE_SUFFIX_RE.search(norm))


def reset_tool_concurrency_limiter() -> None:
    """清空进程内工具并发限流器缓存（供测试隔离调用）。"""
    _TOOL_CONCURRENCY_LIMITER.reset()


def redact_sensitive_value(value: Any, *, secrets: Sequence[str | None] = (), _depth: int = 0) -> Any:
    if _depth > 48:
        raise ValueError("脱敏嵌套深度超限")
    clean_secrets = tuple(sorted({s for s in secrets if isinstance(s, str) and len(s) >= 4}, key=len, reverse=True)) if _depth == 0 else secrets
    if isinstance(value, str):
        out = value
        for secret in clean_secrets:
            if secret and secret in out:
                out = out.replace(secret, DEFAULT_REDACT_PLACEHOLDER)
        return out
    if isinstance(value, Mapping):
        return {
            str(k): DEFAULT_REDACT_PLACEHOLDER if is_sensitive_key(str(k)) else redact_sensitive_value(v, secrets=clean_secrets, _depth=_depth + 1)
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_sensitive_value(item, secrets=clean_secrets, _depth=_depth + 1) for item in value]
    return value


MAX_PUBLIC_TOOL_PREVIEW_CHARS = 4096


def _preview_normalize(value: Any) -> Any:
    if isinstance(value, BinaryContent):
        return {
            "type": "binary",
            "media_type": value.media_type,
            "byte_size": len(value.data),
        }
    if isinstance(value, (list, tuple)):
        return [_preview_normalize(item) for item in value]
    if isinstance(value, dict):
        return {k: _preview_normalize(v) for k, v in value.items()}
    return value


def build_tool_event_preview(
    value: Any,
    *,
    max_chars: int = MAX_PUBLIC_TOOL_PREVIEW_CHARS,
    secrets: Sequence[str | None] = (),
) -> tuple[str | None, bool]:
    """将工具入参或输出递归脱敏并截断为有界公开预览文本。"""
    if value is None:
        return None, False
    normalized = _preview_normalize(value)
    if isinstance(normalized, str):
        if not normalized.strip():
            return None, False
        redacted = redact_sensitive_value(normalized, secrets=secrets)
        text = redacted if isinstance(redacted, str) else str(redacted)
    elif isinstance(normalized, (dict, list)):
        if not normalized:
            return None, False
        redacted = redact_sensitive_value(normalized, secrets=secrets)
        try:
            text = json.dumps(redacted, ensure_ascii=False, indent=2, default=str)
        except (TypeError, ValueError):
            text = str(redacted)
    else:
        redacted = redact_sensitive_value(normalized, secrets=secrets)
        text = str(redacted).strip()
    if not text or not text.strip():
        return None, False
    if len(text) > max_chars:
        return text[:max_chars], True
    return text, False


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
    if tool_name in ("read_file", "read_workspace_file"):
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"读取文件 {target}" if target else "读取工作区文件"
    elif tool_name in ("write_file", "write_workspace_file"):
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"写入文件 {target}" if target else "写入工作区文件"
    elif tool_name in ("edit_file", "edit_workspace_file"):
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"编辑文件 {target}" if target else "编辑工作区文件"
    elif tool_name == "list_directory":
        target = _basename_label(args.get("path"))
        summary = f"查看目录 {target}" if target else "查看工作区目录"
    elif tool_name == "create_directory":
        target = _basename_label(args.get("path"))
        summary = f"创建目录 {target}" if target else "创建工作区目录"
    elif tool_name == "file_info":
        target = _basename_label(args.get("path"))
        summary = f"查看文件信息 {target}" if target else "查看文件信息"
    elif tool_name == "delete_workspace_file":
        target = _basename_label(args.get("path") or args.get("file_path"))
        summary = f"删除文件 {target}" if target else "删除工作区文件"
    elif tool_name == "move_workspace_file":
        src = _basename_label(args.get("source_path") or args.get("src"), 24)
        dst = _basename_label(args.get("destination_path") or args.get("target_path") or args.get("dst"), 24)
        summary = f"移动文件 {src} → {dst}" if src and dst else "移动工作区文件"
    elif tool_name == "present_files":
        raw_paths = args.get("paths")
        valid_paths = [p for p in raw_paths if isinstance(p, str) and p.strip()] if isinstance(raw_paths, list) else []
        first = _basename_label(valid_paths[0]) if valid_paths else ""
        if first and len(valid_paths) > 1:
            summary = f"发布交付文件 {first} 等 {len(valid_paths)} 个文件"
        elif first:
            summary = f"发布交付文件 {first}"
        else:
            summary = "发布交付文件"
    elif tool_name in ("list_files", "find_files", "glob_workspace_files"):
        pat = _short_label(args.get("glob") or args.get("pattern"), 40)
        summary = f"查找文件 {pat}" if pat else "查找工作区文件"
    elif tool_name in ("grep", "search_files", "grep_workspace_files"):
        pat = _short_label(args.get("pattern") or args.get("query"), 36)
        summary = f"搜索内容「{pat}」" if pat else "搜索文件内容"
    elif tool_name == "execute_python":
        summary = "运行 Python 代码"
    elif tool_name in ("run_command", "execute_bash"):
        cmd = args.get("command") or args.get("cmd")
        first_line = _short_label(cmd.splitlines()[0] if isinstance(cmd, str) and cmd.splitlines() else cmd, 40)
        summary = f"执行命令「{first_line}」" if first_line else "执行终端命令"
    elif tool_name == "start_command":
        cmd = args.get("command") or args.get("cmd")
        first_line = _short_label(cmd.splitlines()[0] if isinstance(cmd, str) and cmd.splitlines() else cmd, 40)
        summary = f"后台启动命令「{first_line}」" if first_line else "后台启动终端命令"
    elif tool_name == "check_command":
        cid = _short_label(args.get("command_id"), 24)
        summary = f"查询后台命令 {cid}" if cid else "查询后台命令状态"
    elif tool_name == "stop_command":
        cid = _short_label(args.get("command_id"), 24)
        summary = f"停止后台命令 {cid}" if cid else "停止后台命令"
    elif tool_name == "load_capability":
        skill = _short_label(args.get("id") or args.get("capability_id") or args.get("name"), 36)
        summary = f"加载技能「{skill}」" if skill else "加载扩展能力"
    elif tool_name == "read_skill_file":
        skill = _short_label(args.get("skill"), 24)
        path = _basename_label(args.get("path"), 24)
        summary = f"读取技能文件 {skill}/{path}" if skill and path else "读取技能参考文件"
    elif tool_name == "search_tools":
        raw_query = args.get("query")
        if not raw_query and isinstance(args.get("queries"), list):
            raw_query = " ".join(str(q) for q in args["queries"] if isinstance(q, str) and q.strip())
        query = _short_label(raw_query, 36)
        summary = f"检索可用工具「{query}」" if query else "检索可用工具"
    elif tool_name == "compact_context":
        focus = _short_label(args.get("focus"), 36)
        summary = f"整理压缩上下文（{focus}）" if focus else "整理压缩上下文"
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
    elif tool_name == "ask_user_question":
        summary = "向用户发起确认提问"
    else:
        base = (display_name or tool_name or "调用工具").strip()
        hint = ""
        for k, v in args.items():
            if not is_sensitive_key(str(k)) and isinstance(v, str) and v.strip() and v not in ("[已脱敏]", DEFAULT_REDACT_PLACEHOLDER):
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
    return agent_timeout


MAX_ARGUMENT_ISSUES = 8


class RemoteToolError(ModelRetry):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class RemoteCallTimeoutError(ModelRetry):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure = RunCallFailure.TIMEOUT) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class ScriptInputToolError(ModelRetry):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class ToolArgumentsError(ModelRetry):
    def __init__(self, message: str = "", *, failure_code: RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


def format_pydantic_validation_error(exc: PydanticValidationError) -> ToolArgumentsError:
    raw_errors = exc.errors()
    issues = []
    for err in raw_errors[:MAX_ARGUMENT_ISSUES]:
        loc = err.get("loc") or ()
        path = "/" + "/".join(str(part)[:80].replace("~", "~0").replace("/", "~1") for part in loc)[:256]
        issues.append(
            {
                "path": path,
                "rule": str(err.get("type") or "value_error")[:64],
                "message": str(err.get("msg") or "")[:256],
            }
        )
    return ToolArgumentsError(
        json.dumps(
            {
                "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                "message": "工具尚未执行。请根据工具输入 Schema 补齐或修正参数，使用新的调用 ID 再调用；不要编造缺失的业务数据。",
                "retryable": True,
                "issues": issues,
                "truncated": len(raw_errors) > MAX_ARGUMENT_ISSUES,
            },
            ensure_ascii=False,
        )
    )


def collect_json_schema_issues(
    schema: dict[str, Any],
    instance: Any,
    *,
    max_issues: int = MAX_ARGUMENT_ISSUES,
    include_missing_fields: bool = False,
) -> tuple[list[dict[str, Any]], bool]:
    """基于 Draft202012Validator 收集有界、不含敏感业务值的 Schema 校验问题列表。"""
    errors = list(islice(Draft202012Validator(schema).iter_errors(instance), max_issues + 1))
    issues: list[dict[str, Any]] = []
    for error in errors[:max_issues]:
        issue: dict[str, Any] = {
            "path": "/" + "/".join(str(part)[:80].replace("~", "~0").replace("/", "~1") for part in error.absolute_path)[:256],
            "rule": str(error.validator)[:64],
        }
        if include_missing_fields and error.validator == "required" and isinstance(error.instance, dict):
            issue["missing_fields"] = [
                str(field)[:80] for field in error.validator_value if field not in error.instance
            ][:max_issues]
        issues.append(issue)
    return issues, len(errors) > max_issues


def validate_tool_arguments(schema: dict, arguments: dict) -> None:
    issues, truncated = collect_json_schema_issues(schema, arguments, include_missing_fields=True)
    if not issues:
        return
    raise ToolArgumentsError(
        json.dumps(
            {
                "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                "message": "工具尚未执行。请根据工具输入 Schema 补齐或修正参数，使用新的调用 ID 再调用；不要编造缺失的业务数据。",
                "retryable": True,
                "issues": issues,
                "truncated": truncated,
            },
            ensure_ascii=False,
        ),
    )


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


def mark_request_not_sent(error: BaseException) -> None:
    error._ypoint_request_not_sent = True  # type: ignore[attr-defined]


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
    if isinstance(error, ModelRetry):
        if isinstance(error.__cause__, PermissionError):
            return RunCallFailure.PERMISSION_DENIED
        if isinstance(error.__cause__, (ValueError, FileNotFoundError, NotADirectoryError, IsADirectoryError)):
            return RunCallFailure.INVALID_ARGUMENTS
        msg = (error.message or "").strip()
        if (
            msg.startswith(("No capability found with id ", "Load the skill "))
            or "cannot be read with this tool" in msg
            or "is past the end of " in msg
        ):
            return RunCallFailure.INVALID_ARGUMENTS
        return tool_result_failure(error.message)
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
        return RunCallFailure.PERMISSION_DENIED if str(error) == "工具授权已失效" else RunCallFailure.EXECUTION_ERROR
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


@dataclass(frozen=True, slots=True)
class ExecutionBudget:
    """单次已授权工具调用的执行资源预算约束。"""

    timeout_seconds: int
    max_retries: int = 0
    consumes_tool_budget: bool = True
    uses_execution_slot: bool = True
    max_output_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class AuthorizedInvocation:
    """已通过统一授权入口核验的不可变工具调用上下文（工具执行层只消费已核验结果，不推导上层策略）。"""

    invocation_id: str
    principal: ExecutionPrincipal
    capability: Capability
    verified_binding: ToolBinding
    execution_budget: ExecutionBudget
    decision: ToolAuthorizationDecision
    action_id: str | None = None
    tool_call_id: str | None = None
    args_digest: str | None = None


@dataclass(frozen=True, slots=True)
class ToolExecutionRuntime:
    tool_call_id: str | None = None
    verified_snapshot: Any = None
    active_run_verified: bool = False
    action_id: str | None = None
    authorized_invocation: AuthorizedInvocation | None = None
    _deferred_receipt_slot: list[dict[str, Any]] = field(
        default_factory=list,
        repr=False,
        compare=False,
        hash=False,
    )

    def record_deferred_side_effect_receipt(self, receipt: Mapping[str, Any]) -> None:
        """在提交持久外部副作用后、抛出 CallDeferred 前登记回执，确保 RunToolAction 结算为 SUCCEEDED 而非 FAILED + NOT_SENT。"""
        if not isinstance(receipt, Mapping) or not receipt:
            raise ValueError("deferred side-effect receipt 必须为非空映射")
        merged = dict(self._deferred_receipt_slot[0]) if self._deferred_receipt_slot else {}
        merged.update(dict(receipt))
        if self._deferred_receipt_slot:
            self._deferred_receipt_slot[0] = merged
        else:
            self._deferred_receipt_slot.append(merged)

    def deferred_side_effect_receipt(self) -> dict[str, Any] | None:
        """返回本轮工具执行已登记的延迟副作用回执副本（无则返回 None）。"""
        return dict(self._deferred_receipt_slot[0]) if self._deferred_receipt_slot else None


class ToolCapacityError(ValueError):
    pass


@asynccontextmanager
async def tool_execution_slot(
    owner_id: int,
    run_id: str | None,
    kind: ToolLeaseKind,
    timeout_seconds: int,
    *,
    settings: RunRuntimeSettings | None = None,
    wait_timeout_seconds: float | None = None,
):
    """基于共享 DistributedConcurrencyLimiter（Redis Lua ZSET + 本地 Semaphore）的三级工具并发准入。"""
    active = settings or RunRuntimeSettings()
    started = perf_counter()
    channel = "run" if run_id is not None else "api"
    if wait_timeout_seconds is not None:
        wait_budget = max(0.0, float(wait_timeout_seconds))
    elif run_id is None:
        wait_budget = 0.0
    else:
        wait_budget = min(float(max(1, timeout_seconds)), max(0.0, float(active.tool_call_wait_timeout_seconds)))
    buckets: list[tuple[str, int]] = [
        (f"yp:tool_slot:{kind}:global", active.tool_call_global_limit),
        (f"yp:tool_slot:{kind}:user:{owner_id}", active.tool_call_user_limit),
    ]
    if run_id is not None:
        buckets.append((f"yp:tool_slot:{kind}:run:{run_id}", active.tool_call_run_limit))
    try:
        async with _TOOL_CONCURRENCY_LIMITER.slots(
            buckets,
            wait_timeout_seconds=wait_budget,
            lease_ttl_seconds=float(timeout_seconds) + 30.0,
            redis_enabled=active.redis_enabled,
        ) as lease:
            logger.info(
                "tool_admission kind={} channel={} outcome=accepted elapsed_ms={}",
                kind,
                channel,
                round((perf_counter() - started) * 1000),
            )
            yield lease.token if lease is not None else ""
    except ConcurrencyLimitExceeded:
        logger.info(
            "tool_admission kind={} channel={} outcome=capacity_rejected elapsed_ms={}",
            kind,
            channel,
            round((perf_counter() - started) * 1000),
        )
        raise ToolCapacityError("工具资源并发已满，请稍后重试") from None
