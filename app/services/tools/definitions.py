from __future__ import annotations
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
from jsonschema import Draft202012Validator, SchemaError
from pydantic_core import from_json
from loguru import logger
from pydantic import ValidationError as PydanticValidationError
from opentelemetry import trace
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import BinaryContent
from app.core.concurrency import ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
import app.core.enums.model as _em
import app.core.enums.run as _er
import app.core.enums.tool as _et
from app.core.enums.tool import ToolLeaseKind as ToolLeaseKind
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.provider import ModelCatalog
from app.services.auth.delegation import Capability, ToolAuthorizationDecision, ToolBinding, build_auth_denial_json
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.compute import SandboxConfigurationError, SandboxExecutionError

_F = _er.RunCallFailure
RESERVED_TOOL_NAMES, READ_ONLY_DESCRIPTION_SUFFIX = frozenset({"search_tools"}), "[当前仅只读权限，写操作不可执行]"
DEFAULT_REDACT_PLACEHOLDER, MAX_PUBLIC_TOOL_PREVIEW_CHARS, MAX_ARGUMENT_ISSUES = "[已脱敏]", 4096, 8
_INVALID_ARGS_MSG = "工具尚未执行。请根据工具输入 Schema 补齐或修正参数，使用新的调用 ID 再调用；不要编造缺失的业务数据。"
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


@dataclass(frozen=True, slots=True)
class ToolCatalogEntry:
    model_name: str
    display_name: str
    description: str
    tier: Literal["system", "capability"]
    capability_key: str | None = None
    prompt_group: str | None = None


TOOL_SEARCH_CATALOG_ENTRY = ToolCatalogEntry(
    "search_tools", "按需加载工具", "在本轮授权集合内按需检索并加载 MCP 工具参数结构", "system", prompt_group="progressive_loading"
)


def build_read_only_refusal_json(tool_label: str) -> str:
    return build_auth_denial_json(ToolAuthorizationDecision(outcome=_et.ToolAuthOutcome.DENY, reason=_et.ToolAuthReason.READ_ONLY_PERMISSION), tool_label)


def supports_tools(model: ModelCatalog | None) -> bool:
    return model is not None and _em.ModelCapability.TOOLS in effective_capabilities(model)


def reset_tool_concurrency_limiter() -> None:
    _TOOL_CONCURRENCY_LIMITER.reset()


def is_sensitive_key(key: str) -> bool:
    n = _KEY_NORM_RE.sub("", key.lower())
    return not (n in {"nextpagetoken", "pagetoken", "paginationtoken"} or n.endswith(("tokens", "tokencount")) or n.startswith("tokens")) and (
        n in _SENSITIVE_KEY_EXACT or bool(_SENSITIVE_SUFFIX_RE.search(n))
    )


def redact_sensitive_value(value: Any, *, secrets: Sequence[str | None] = (), _depth: int = 0) -> Any:
    if _depth > 48:
        raise ValueError("脱敏嵌套深度超限")
    clean = tuple(sorted({s for s in secrets if isinstance(s, str) and len(s) >= 4}, key=len, reverse=True)) if _depth == 0 else secrets
    if isinstance(value, str):
        for s in clean:
            value = value.replace(s, DEFAULT_REDACT_PLACEHOLDER) if s and s in value else value
        return value
    if isinstance(value, Mapping):
        return {
            str(k): DEFAULT_REDACT_PLACEHOLDER if is_sensitive_key(str(k)) else redact_sensitive_value(v, secrets=clean, _depth=_depth + 1)
            for k, v in value.items()
        }
    return [redact_sensitive_value(x, secrets=clean, _depth=_depth + 1) for x in value] if isinstance(value, (list, tuple)) else value


def _preview_norm(v: Any) -> Any:
    if isinstance(v, BinaryContent):
        return {"type": "binary", "media_type": v.media_type, "byte_size": len(v.data)}
    return [_preview_norm(x) for x in v] if isinstance(v, (list, tuple)) else ({k: _preview_norm(val) for k, val in v.items()} if isinstance(v, dict) else v)


def build_tool_event_preview(value: Any, *, max_chars: int = MAX_PUBLIC_TOOL_PREVIEW_CHARS, secrets: Sequence[str | None] = ()) -> tuple[str | None, bool]:
    if value is None or (isinstance(norm := _preview_norm(value), (dict, list)) and not norm):
        return None, False
    redacted = redact_sensitive_value(norm, secrets=secrets)
    text = str(redacted) if isinstance(norm, str) else str(redacted).strip()
    if isinstance(norm, (dict, list)):
        with suppress(TypeError, ValueError):
            text = json.dumps(redacted, ensure_ascii=False, indent=2, default=str)
    return (None, False) if not text.strip() else ((text[:max_chars], True) if len(text) > max_chars else (text, False))


def _short(v: Any, limit: int = 48) -> str:
    return s if len(s := (" ".join(v.strip().split()) if isinstance(v, str) else "")) <= limit else s[: limit - 1] + "…"


def _base(v: Any, limit: int = 48) -> str:
    return _short(s.rsplit("/", 1)[-1] or s, limit) if (s := (v.strip().rstrip("/") if isinstance(v, str) else "")) else ""


def _arg(args: Mapping[str, Any], keys: tuple[str, ...]) -> Any:
    return next((args[k] for k in keys if args.get(k)), None)


_SUMMARY_STATIC = {
    "execute_python": "运行 Python 代码",
    "await_subagents": "等待子代理返回结果",
    "cancel_subagent": "停止子代理任务",
    "ask_user_question": "向用户发起确认提问",
}
_SUMMARY_ALIAS = {
    "read_workspace_file": "read_file",
    "write_workspace_file": "write_file",
    "edit_workspace_file": "edit_file",
    "find_files": "list_files",
    "glob_workspace_files": "list_files",
    "search_files": "grep",
    "grep_workspace_files": "grep",
    "execute_bash": "run_command",
}
_SUMMARY_RULES: dict[str, tuple[str, tuple[str, ...], int, str, str]] = {
    **{
        k: ("base", ("path", "file_path"), 48, f"{v} {{}}", f"{v}工作区{u}")
        for k, v, u in (
            ("read_file", "读取文件", "文件"),
            ("write_file", "写入文件", "文件"),
            ("edit_file", "编辑文件", "文件"),
            ("delete_workspace_file", "删除文件", "文件"),
            ("list_directory", "查看目录", "目录"),
            ("create_directory", "创建目录", "目录"),
        )
    },
    "file_info": ("base", ("path",), 48, "查看文件信息 {}", "查看文件信息"),
    "list_files": ("label", ("glob", "pattern"), 40, "查找文件 {}", "查找工作区文件"),
    "grep": ("label", ("pattern", "query"), 36, "搜索内容「{}」", "搜索文件内容"),
    "run_command": ("cmd", ("command", "cmd"), 40, "执行命令「{}」", "执行终端命令"),
    "start_command": ("cmd", ("command", "cmd"), 40, "后台启动命令「{}」", "后台启动终端命令"),
    "check_command": ("label", ("command_id",), 24, "查询后台命令 {}", "查询后台命令状态"),
    "stop_command": ("label", ("command_id",), 24, "停止后台命令 {}", "停止后台命令"),
    "load_capability": ("label", ("id", "capability_id", "name"), 36, "加载技能「{}」", "加载扩展能力"),
    "compact_context": ("label", ("focus",), 36, "整理压缩上下文（{}）", "整理压缩上下文"),
    "send_message_to_subagent": ("label", ("message",), 32, "向子代理补充：{}", "向子代理补充指令"),
}


def canonical_tool_name(tool_name: str) -> str:
    return _SUMMARY_ALIAS.get(tool_name, tool_name)


def summarize_tool_call_activity(
    tool_name: str, display_name: str | None, redacted_args: Mapping[str, Any] | None, *, call_kind: _er.RunCallKind | None = None
) -> str:
    if tool_name in _SUMMARY_STATIC:
        return _SUMMARY_STATIC[tool_name]
    args, canon = redacted_args if isinstance(redacted_args, Mapping) else {}, canonical_tool_name(tool_name)
    if (rule := _SUMMARY_RULES.get(canon)) is not None:
        mode, keys, limit, tmpl, fallback = rule
        raw = _arg(args, keys)
        raw = raw.splitlines()[0] if mode == "cmd" and isinstance(raw, str) and raw.splitlines() else raw
        return (tmpl.format(val) if (val := _base(raw, limit) if mode == "base" else _short(raw, limit)) else fallback)[:120]
    if tool_name == "move_workspace_file":
        src, dst = _base(_arg(args, ("source_path", "src")), 24), _base(_arg(args, ("destination_path", "target_path", "dst")), 24)
        summary = f"移动文件 {src} → {dst}" if src and dst else "移动工作区文件"
    elif tool_name == "present_files":
        valid = [p for p in raw_p if isinstance(p, str) and p.strip()] if isinstance(raw_p := args.get("paths"), list) else []
        f = _base(valid[0]) if valid else ""
        summary = (f"发布交付文件 {f} 等 {len(valid)} 个文件" if len(valid) > 1 else f"发布交付文件 {f}") if f else "发布交付文件"
    elif tool_name == "read_skill_file":
        summary = f"读取技能文件 {sk}/{pt}" if (sk := _short(args.get("skill"), 24)) and (pt := _base(args.get("path"), 24)) else "读取技能参考文件"
    elif tool_name == "search_tools":
        raw_q = args.get("query") or (" ".join(str(q) for q in qs if isinstance(q, str) and q.strip()) if isinstance(qs := args.get("queries"), list) else "")
        summary = f"检索可用工具「{q}」" if (q := _short(raw_q, 36)) else "检索可用工具"
    elif tool_name == "delegate_to_agent":
        tasks = raw_t if isinstance(raw_t := args.get("tasks"), list) else []
        titles = [t for it in tasks if isinstance(it, Mapping) and (t := _short(it.get("task") or it.get("role"), 18))]
        summary = (
            f"委派 {len(tasks)} 个子代理：{'、'.join(titles[:3])}{'等' if len(titles) > 3 else ''}"
            if tasks and titles
            else (f"委派 {len(tasks)} 个子代理执行任务" if tasks else "委派子代理执行任务")
        )
    else:
        base = (display_name or tool_name or "调用工具").strip()
        hint = next(
            (_short(v, 32) for k, v in args.items() if not is_sensitive_key(str(k)) and isinstance(v, str) and v.strip() and v != DEFAULT_REDACT_PLACEHOLDER),
            "",
        )
        summary = f"{f'调用 {base}' if call_kind == _er.RunCallKind.MCP else base}{f'（{hint}）' if hint else ''}"
    return summary[:120]


def effective_tool_timeout(
    agent_timeout: int, *, kind: _et.ToolKind | None = None, timeout_cap: Callable[[AppSettings], int] | None = None, settings: AppSettings | None = None
) -> int:
    active = settings or AppSettings()
    return min(agent_timeout, timeout_cap(active) if timeout_cap else (active.mcp.call_timeout_seconds if kind == _et.ToolKind.MCP else agent_timeout))


class _CodedModelRetry(ModelRetry):
    def __init__(self, message: str = "", *, failure_code: _er.RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class RemoteToolError(_CodedModelRetry):
    pass


class RemoteCallTimeoutError(_CodedModelRetry):
    def __init__(self, message: str = "", *, failure_code: _er.RunCallFailure = _F.TIMEOUT) -> None:
        super().__init__(message, failure_code=failure_code)


class ToolArgumentsError(_CodedModelRetry):
    pass


class ToolNotSentError(ValueError):
    def __init__(self, message: str = "", *, failure_code: _er.RunCallFailure | None = None) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class ToolExecutionError(Exception):
    pass


class ToolCapacityError(ValueError):
    pass


def _invalid_args_error(issues: list[dict[str, Any]], truncated: bool) -> ToolArgumentsError:
    return ToolArgumentsError(
        json.dumps(
            {"error": _et.ToolFeedbackFailure.INVALID_ARGUMENTS, "message": _INVALID_ARGS_MSG, "retryable": True, "issues": issues, "truncated": truncated},
            ensure_ascii=False,
        )
    )


def _json_ptr(parts: Sequence[Any]) -> str:
    return "/" + "/".join(str(p)[:80].replace("~", "~0").replace("/", "~1") for p in parts)[:256]


def format_pydantic_validation_error(exc: PydanticValidationError) -> ToolArgumentsError:
    raw = exc.errors()
    return _invalid_args_error(
        [
            {"path": _json_ptr(e.get("loc") or ()), "rule": str(e.get("type") or "value_error")[:64], "message": str(e.get("msg") or "")[:256]}
            for e in raw[:MAX_ARGUMENT_ISSUES]
        ],
        len(raw) > MAX_ARGUMENT_ISSUES,
    )


def collect_json_schema_issues(
    schema: dict[str, Any], instance: Any, *, max_issues: int = MAX_ARGUMENT_ISSUES, include_missing_fields: bool = False
) -> tuple[list[dict[str, Any]], bool]:
    errors = list(islice(Draft202012Validator(schema).iter_errors(instance), max_issues + 1))
    issues = [
        {
            "path": _json_ptr(tuple(e.absolute_path)),
            "rule": str(e.validator)[:64],
            **(
                {"missing_fields": [str(f)[:80] for f in e.validator_value if f not in e.instance][:max_issues]}
                if include_missing_fields and e.validator == "required" and isinstance(e.instance, dict)
                else {}
            ),
        }
        for e in errors[:max_issues]
    ]
    return issues, len(errors) > max_issues


def check_output_schema(schema: dict[str, Any]) -> None:
    # 子任务提供的契约必须自包含，避免解析外部引用。
    stack: list[Any] = [schema]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if node.keys() & {"$ref", "$dynamicRef", "$recursiveRef", "$schema"}:
                raise ValueError("请使用内联 JSON Schema（Draft 2020-12），省略方言声明和引用。")
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError(f"无效的 output_schema，检查 {list(exc.path)}") from None


def output_schema_error(schema: dict[str, Any], answer: str) -> str | None:
    try:
        value = from_json(answer, allow_inf_nan=False)
    except ValueError:
        return "请仅返回符合 output_schema 的 JSON 值，去掉 Markdown 围栏和解释。"
    issues, _ = collect_json_schema_issues(schema, value, include_missing_fields=True)
    return f"请按 output_schema 修正 JSON：{issues}" if issues else None


def validate_tool_arguments(schema: dict, arguments: dict) -> None:
    if (res := collect_json_schema_issues(schema, arguments, include_missing_fields=True))[0]:
        raise _invalid_args_error(*res)


def _small_json_dict(content: object) -> dict[str, Any] | None:
    if isinstance(content, str) and len(content) <= 16 * 1024:
        with suppress(ValueError, TypeError):
            if isinstance(payload := json.loads(content), dict):
                return payload
    return None


def is_tool_argument_error(content: object) -> bool:
    return bool((p := _small_json_dict(content)) and p.get("error") == _et.ToolFeedbackFailure.INVALID_ARGUMENTS and p.get("retryable") is True)


def is_confirmed_tool_error(content: object) -> bool:
    return bool((p := _small_json_dict(content)) and p.get("error") == _et.ToolFeedbackFailure.REMOTE_ERROR and p.get("confirmed_failure") is True)


def mark_request_not_sent(error: BaseException) -> None:
    error._loom_request_not_sent = True  # type: ignore[attr-defined]


def request_not_sent(error: BaseException) -> bool:
    if isinstance(error, TimeoutError) and error.__cause__ is not None:
        return request_not_sent(error.__cause__)
    return (
        True
        if getattr(error, "_loom_request_not_sent", False) is True
        else (
            bool(error.exceptions) and all(request_not_sent(i) for i in error.exceptions)
            if isinstance(error, BaseExceptionGroup)
            else isinstance(error, ToolNotSentError)
        )
    )


_EXC_MAP: tuple[tuple[type[BaseException] | tuple[type[BaseException], ...], _er.RunCallFailure], ...] = (
    ((TimeoutError, httpx.TimeoutException), _F.TIMEOUT),
    (asyncio.CancelledError, _F.INTERRUPTED),
    (PermissionError, _F.PERMISSION_DENIED),
    (ToolArgumentsError, _F.INVALID_ARGUMENTS),
    (SandboxConfigurationError, _F.CONFIGURATION_ERROR),
    ((httpx.TransportError, ConnectionError), _F.CONNECTION_FAILED),
)


def tool_exception_failure(error: BaseException) -> _er.RunCallFailure:
    if isinstance(explicit := getattr(error, "failure_code", None), _F):
        return explicit
    if request_not_sent(error) and isinstance(error.__cause__, Exception):
        return tool_exception_failure(error.__cause__)
    if isinstance(error, BaseExceptionGroup):
        reasons = {tool_exception_failure(i) for i in error.exceptions}
        return next(iter(reasons)) if len(reasons) == 1 else _F.EXECUTION_ERROR
    if (mapped := next((c for t, c in _EXC_MAP if isinstance(error, t)), None)) is not None:
        return mapped
    if isinstance(error, ModelRetry):
        if isinstance(error.__cause__, PermissionError):
            return _F.PERMISSION_DENIED
        msg = (error.message or "").strip()
        if (
            isinstance(error.__cause__, (ValueError, FileNotFoundError, NotADirectoryError, IsADirectoryError))
            or msg.startswith(("No capability found with id ", "Load the skill "))
            or "cannot be read with this tool" in msg
            or "is past the end of " in msg
        ):
            return _F.INVALID_ARGUMENTS
        err_val = p.get("error") if (p := _small_json_dict(error.message)) else None
        return _F(err_val) if (isinstance(err_val, str) and err_val in set(_et.ToolFeedbackFailure)) else _F.EXECUTION_ERROR
    if isinstance(error, (SandboxExecutionError, httpx.HTTPStatusError)):
        return (
            error.failure_code
            if isinstance(error, SandboxExecutionError)
            else (
                _F.AUTHENTICATION_FAILED
                if error.response.status_code in (401, 403)
                else (_F.RATE_LIMITED if error.response.status_code == 429 else _F.REMOTE_ERROR)
            )
        )
    return _F.PERMISSION_DENIED if isinstance(error, ValueError) and str(error) == "工具授权已失效" else _F.EXECUTION_ERROR


@dataclass(frozen=True, slots=True)
class ExecutionBudget:
    timeout_seconds: int
    max_retries: int = 0
    consumes_tool_budget: bool = True
    uses_execution_slot: bool = True
    max_output_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class AuthorizedInvocation:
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
    _deferred_receipt_slot: list[dict[str, Any]] = field(default_factory=list, repr=False, compare=False, hash=False)

    def record_deferred_side_effect_receipt(self, receipt: Mapping[str, Any]) -> None:
        if not isinstance(receipt, Mapping) or not receipt:
            raise ValueError("deferred side-effect receipt 必须为非空映射")
        self._deferred_receipt_slot[:] = [{**(self._deferred_receipt_slot[0] if self._deferred_receipt_slot else {}), **dict(receipt)}]

    def deferred_side_effect_receipt(self) -> dict[str, Any] | None:
        return dict(self._deferred_receipt_slot[0]) if self._deferred_receipt_slot else None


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
    active, started, channel = settings or RunRuntimeSettings(), perf_counter(), ("run" if run_id is not None else "api")
    wait_budget = (
        max(0.0, float(wait_timeout_seconds))
        if wait_timeout_seconds is not None
        else (0.0 if run_id is None else min(float(max(1, timeout_seconds)), max(0.0, float(active.tool_call_wait_timeout_seconds))))
    )
    buckets = [
        (f"loom:tool_slot:{kind}:global", active.tool_call_global_limit),
        (f"loom:tool_slot:{kind}:user:{owner_id}", active.tool_call_user_limit),
        *((f"loom:tool_slot:{kind}:run:{run_id}", active.tool_call_run_limit) for _ in ([1] if run_id is not None else [])),
    ]
    try:
        async with _TOOL_CONCURRENCY_LIMITER.slots(buckets, wait_timeout_seconds=wait_budget, lease_ttl_seconds=float(timeout_seconds) + 30.0) as lease:
            wait_ms = round((perf_counter() - started) * 1000)
            trace.get_current_span().set_attribute("loom.tool.capacity_wait_ms", wait_ms)
            logger.info("tool_admission kind={} channel={} outcome=accepted elapsed_ms={}", kind, channel, wait_ms)
            yield lease.token if lease is not None else ""
    except ConcurrencyLimitExceeded:
        wait_ms = round((perf_counter() - started) * 1000)
        trace.get_current_span().set_attribute("loom.tool.capacity_wait_ms", wait_ms)
        logger.info("tool_admission kind={} channel={} outcome=capacity_rejected elapsed_ms={}", kind, channel, wait_ms)
        raise ToolCapacityError("工具资源并发已满，请稍后重试") from None
