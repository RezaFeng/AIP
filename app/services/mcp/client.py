import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import hashlib
import json
import re
import ssl
from typing import Any

import anyio
import httpx
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from mcp import McpError, types as mcp_types
from pydantic_ai.mcp import MCPHeadersFunc, MCPToolset, ProcessToolCallback

from app.core.credentials import decrypt_credentials
from app.core.enums.mcp import McpAuthType, McpTransport
from app.core.enums.run import RunCallFailure
from app.core.settings import McpSettings
from app.services.tools.execution import ToolNotSentError

_SHARED_SSL_CONTEXT = ssl.create_default_context()
_HEADER_NAME_RE = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]{1,64}")
_RESERVED_HEADERS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "host",
        "connection",
        "content-length",
        "content-type",
        "accept",
        "accept-encoding",
        "transfer-encoding",
        "upgrade",
        "te",
        "trailer",
        "keep-alive",
        "cookie",
        "set-cookie",
        "origin",
        "referer",
        "user-agent",
    }
)


class McpSessionLostError(ToolNotSentError):
    def __init__(self, message: str = "MCP 会话已失效", *, failure_code: RunCallFailure = RunCallFailure.CONNECTION_FAILED) -> None:
        super().__init__(message, failure_code=failure_code)


def validate_header_name(value: str) -> str:
    if not _HEADER_NAME_RE.fullmatch(value):
        raise ValueError("MCP Header 名称无效")
    name = value.lower()
    if name in _RESERVED_HEADERS or name.startswith(("mcp-", "sec-", "proxy-", "x-forwarded-", "forwarded")):
        raise ValueError("MCP Header 名称属于保留字段")
    return name


def normalize_headers(values: Mapping[str, Any], *, removal: bool = False) -> dict[str, str | None]:
    normalized: dict[str, str | None] = {}
    if len(values) > 16:
        raise ValueError("MCP 自定义 Header 最多 16 项")
    for key, value in values.items():
        name = validate_header_name(key)
        if name in normalized:
            raise ValueError("MCP Header 名称不允许大小写重复")
        if value is None and removal:
            normalized[name] = None
        elif not isinstance(value, str) or not value or any(ord(c) < 32 or ord(c) > 126 for c in value) or len(value.encode()) > 4096:
            raise ValueError("MCP Header 值须为非空可打印 ASCII，且不超过 4096 字节")
        else:
            normalized[name] = value
    return normalized


@dataclass(frozen=True, slots=True)
class McpAuthMaterial:
    url: str
    stateful: bool
    request_headers: dict[str, str]
    redact_secrets: tuple[str, ...]
    fingerprint: str


def resolve_auth_material(
    config: Mapping[str, Any],
    encrypted_credentials: str | None,
    *,
    config_version: int | None = None,
    require_key: bool = True,
) -> McpAuthMaterial:
    if not isinstance(config, Mapping):
        raise TypeError("MCP 配置必须为结构化映射")
    if config.get("transport") != McpTransport.STREAMABLE_HTTP:
        raise ValueError("仅支持 Streamable HTTP MCP 连接")
    url = config.get("url")
    if not isinstance(url, str) or not url:
        raise ValueError("HTTP 连接必须提供有效的 MCP URL")
    key, raw_secrets = decrypt_credentials(encrypted_credentials)
    mode = config.get("auth_type", McpAuthType.BEARER if key else McpAuthType.NONE)
    plain_headers = {k: v for k, v in normalize_headers(config.get("headers") or {}).items() if v is not None}
    secret_headers = {k: v for k, v in normalize_headers(raw_secrets).items() if v is not None}
    if set(plain_headers) & set(secret_headers):
        raise ValueError("普通和敏感 MCP Header 名称冲突")
    merged_headers: dict[str, str] = {**plain_headers, **secret_headers}
    if len(merged_headers) > 16:
        raise ValueError("MCP 自定义 Header 合计最多 16 项")
    if require_key and mode != McpAuthType.NONE and not key:
        raise ValueError("MCP 鉴权密钥尚未配置，请补充后重新发现和同步工具")
    if mode == McpAuthType.BEARER:
        if key:
            merged_headers["authorization"] = f"Bearer {key}"
    elif mode == McpAuthType.API_KEY:
        api_key_header = validate_header_name(config.get("api_key_header") or "X-API-Key")
        if api_key_header in merged_headers:
            raise ValueError("MCP API Key Header 与自定义 Header 冲突")
        if key:
            merged_headers[api_key_header] = key
    elif mode != McpAuthType.NONE:
        raise ValueError("MCP 鉴权方式无效")
    if len(merged_headers) > 17 or sum(len(k.encode()) + len(v.encode()) + 4 for k, v in merged_headers.items()) > 16384:
        raise ValueError("MCP 请求头总量超过 16 KiB 或数量上限")
    stateful = bool(config.get("stateful", False))
    redact_secrets = tuple(sorted({s for s in (key, *secret_headers.values()) if isinstance(s, str) and s}, key=len, reverse=True))
    digest_payload = json.dumps([url, stateful, sorted(merged_headers.items()), config_version], ensure_ascii=False, separators=(",", ":"))
    fingerprint = hashlib.sha256(digest_payload.encode()).hexdigest()
    return McpAuthMaterial(
        url=url,
        stateful=stateful,
        request_headers=merged_headers,
        redact_secrets=redact_secrets,
        fingerprint=fingerprint,
    )


def is_mcp_timeout(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(is_mcp_timeout(item) for item in exc.exceptions)
    return isinstance(exc, (TimeoutError, httpx.TimeoutException)) or (isinstance(exc, McpError) and exc.error.code == 408)


def is_session_terminated(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(is_session_terminated(item) for item in exc.exceptions)
    return isinstance(exc, McpError) and exc.error.code == 32600 and exc.error.message == "Session terminated"


def is_transport_closed(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and any(is_transport_closed(item) for item in exc.exceptions)
    if isinstance(exc, (anyio.ClosedResourceError, anyio.BrokenResourceError, anyio.EndOfStream)):
        return True
    cause = exc.__cause__
    if cause is not None and cause is not exc:
        return is_transport_closed(cause)
    return False


def build_mcp_toolset(
    url: str,
    *,
    id: str | None = None,
    headers: dict[str, str] | MCPHeadersFunc[Any] | None = None,
    tools: Sequence[mcp_types.Tool] | None = None,
    init_timeout: float | None = None,
    read_timeout: float | None = None,
    process_tool_call: ProcessToolCallback | None = None,
    progress_handler: Any = None,
    tool_error_behavior: str = "error",
    http_client: httpx.AsyncClient | None = None,
) -> MCPToolset[Any]:
    """基于原生 pydantic_ai.mcp.MCPToolset 构造 Streamable HTTP MCP 客户端。"""
    kwargs: dict[str, Any] = {
        "id": id,
        "tools": tools,
        "cache_tools": tools is None,
        "process_tool_call": process_tool_call,
        "progress_handler": progress_handler,
        "tool_error_behavior": tool_error_behavior,
    }
    if init_timeout is not None:
        kwargs["init_timeout"] = init_timeout
    if read_timeout is not None:
        kwargs["read_timeout"] = read_timeout
    if http_client is not None:
        kwargs["http_client"] = http_client
    else:
        kwargs["headers"] = headers
        kwargs["verify"] = _SHARED_SSL_CONTEXT
    return MCPToolset(url, **kwargs)


async def discover_mcp_tools(
    config: Mapping[str, Any],
    encrypted_credentials: str | None = None,
    *,
    settings: McpSettings | None = None,
) -> list[dict[str, Any]]:
    """通过原生 MCPToolset 连接 Streamable HTTP MCP 服务端并发现、校验工具目录。"""
    active = settings or McpSettings()
    auth = resolve_auth_material(config, encrypted_credentials)
    timeout = active.discovery_timeout_seconds
    try:
        async with asyncio.timeout(timeout):
            async with httpx.AsyncClient(
                headers=auth.request_headers,
                timeout=httpx.Timeout(active.connect_timeout_seconds, read=timeout),
                verify=_SHARED_SSL_CONTEXT,
                trust_env=False,
            ) as http_client:
                toolset = build_mcp_toolset(
                    auth.url,
                    http_client=http_client,
                    init_timeout=float(active.connect_timeout_seconds),
                    read_timeout=float(timeout),
                )
                async with toolset:
                    raw_tools = await toolset.list_tools()
    except Exception as exc:
        if is_mcp_timeout(exc):
            raise TimeoutError("MCP 单次操作超时") from None
        raise

    tools: list[dict[str, Any]] = []
    names: set[str] = set()
    total_bytes = 2
    for item in raw_tools:
        description = item.description or ""
        schema_size = len(json.dumps(item.inputSchema, ensure_ascii=False).encode())
        if len(item.name.encode()) > 128 or len(description.encode()) > 4096 or schema_size > 16 * 1024:
            raise ValueError("MCP 工具名称、描述或参数结构超限")
        if item.name in names:
            raise ValueError("MCP 发现包含重复工具名")
        names.add(item.name)
        annotations = {
            key: getattr(item.annotations, key)
            for key in ("readOnlyHint", "idempotentHint", "destructiveHint", "openWorldHint")
            if item.annotations is not None
            and key in item.annotations.model_fields_set
            and getattr(item.annotations, key) is not None
        }
        tool: dict[str, Any] = {
            "name": item.name,
            "description": description,
            "input_schema": item.inputSchema,
            "read_only": item.annotations.readOnlyHint
            if item.annotations is not None and "readOnlyHint" in item.annotations.model_fields_set
            else None,
            "annotations": annotations,
        }
        output_schema = getattr(item, "outputSchema", None)
        if output_schema is not None:
            if (
                not isinstance(output_schema, dict)
                or output_schema.get("type") != "object"
                or len(json.dumps(output_schema, ensure_ascii=False).encode()) > 16 * 1024
            ):
                raise ValueError("MCP 工具输出结构无效或超限")
            try:
                Draft202012Validator.check_schema(output_schema)
            except SchemaError as exc:
                raise ValueError("MCP 工具输出 JSON Schema 无效") from exc
            tool["output_schema"] = output_schema
        total_bytes += len(json.dumps(tool, ensure_ascii=False).encode()) + 2
        if len(tools) >= active.discovery_max_tools or total_bytes > active.discovery_max_bytes:
            raise ValueError("MCP 发现工具数量或总字节超限")
        tools.append(tool)
    return tools


async def call_mcp_tool(
    auth: McpAuthMaterial,
    tool_name: str,
    arguments: dict[str, Any],
    timeout_seconds: int,
    *,
    progress_callback: Any = None,
    settings: McpSettings | None = None,
) -> Any:
    """基于原生 MCPToolset 执行单次 Streamable HTTP MCP 工具调用。"""
    active = settings or McpSettings()
    timeout = min(timeout_seconds, active.call_timeout_seconds)
    try:
        async with asyncio.timeout(timeout):
            async with httpx.AsyncClient(
                headers=auth.request_headers,
                timeout=httpx.Timeout(active.connect_timeout_seconds, read=timeout),
                verify=_SHARED_SSL_CONTEXT,
                trust_env=False,
            ) as http_client:
                toolset = build_mcp_toolset(
                    auth.url,
                    http_client=http_client,
                    init_timeout=float(active.connect_timeout_seconds),
                    read_timeout=float(timeout),
                    progress_handler=progress_callback,
                    tool_error_behavior="error",
                )
                async with toolset:
                    return await toolset.direct_call_tool(tool_name, arguments)
    except Exception as exc:
        if is_mcp_timeout(exc):
            raise TimeoutError("MCP 单次操作超时") from None
        raise
