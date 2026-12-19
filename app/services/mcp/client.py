import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import hashlib
import hmac
import json
import re
import ssl
import time
from typing import Any
import urllib.parse

import anyio
import httpx
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from mcp import McpError, types as mcp_types
from pydantic_ai.mcp import MCPHeadersFunc, MCPToolset, ProcessToolCallback

from app.core.credentials import decrypt_credentials
from app.core.enums.mcp import McpAuthType, McpTransport, McpUserBindingMode
from app.core.enums.run import RunCallFailure
from app.core.settings import McpSettings
from app.services.tools.definitions import ToolNotSentError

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


def compute_mcp_schema_hash(schema: dict[str, Any] | None) -> str:
    """计算工具入参 JSON Schema 的规范化 SHA-256 哈希，用于运行快照去重引用与变更校验。"""
    canonical = json.dumps(
        schema if isinstance(schema, dict) else {},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_header_name(value: str) -> str:
    if not _HEADER_NAME_RE.fullmatch(value):
        raise ValueError("MCP Header 名称无效")
    name = value.lower()
    if name in _RESERVED_HEADERS or name.startswith(("mcp-", "sec-", "proxy-", "x-forwarded-", "forwarded", "x-y-point-")):
        raise ValueError("MCP Header 名称属于保留字段")
    return name


def validate_http_endpoint_url(value: str, *, label: str = "MCP 地址") -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label}不能为空")
    if any(ord(c) < 32 or ord(c) == 127 or c.isspace() for c in value):
        raise ValueError(f"{label}不能包含空白或控制字符")
    if "#" in value:
        raise ValueError(f"{label}不能包含 fragment")
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"{label}仅支持 http 或 https 协议")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"{label}不能包含用户名或密码")
    if parsed.fragment:
        raise ValueError(f"{label}不能包含 fragment")
    if not parsed.hostname:
        raise ValueError(f"{label}必须包含有效主机名")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"{label}端口无效") from exc
    if port is not None and not (1 <= port <= 65535):
        raise ValueError(f"{label}端口必须在 1-65535 之间")
    return value


def normalize_mcp_endpoint_url(
    value: str,
    *,
    user_binding_mode: McpUserBindingMode | str = McpUserBindingMode.NONE,
) -> str:
    raw = validate_http_endpoint_url(value.strip() if isinstance(value, str) else value, label="MCP 地址")
    parts = urllib.parse.urlsplit(raw)
    mode_val = str(user_binding_mode or McpUserBindingMode.NONE.value)
    if mode_val in (McpUserBindingMode.PAIRING_CODE.value, McpUserBindingMode.OAUTH_REDIRECT.value):
        trimmed = parts.path.rstrip("/")
        if not trimmed:
            final_path = "/mcp"
        elif trimmed.endswith("/mcp"):
            final_path = trimmed
        else:
            final_path = f"{trimmed}/mcp"
    else:
        if parts.path in ("", "/"):
            final_path = "/mcp"
        elif parts.path.endswith("/mcp/"):
            final_path = parts.path[:-1]
        else:
            final_path = parts.path
    normalized = urllib.parse.urlunsplit((parts.scheme, parts.netloc, final_path, parts.query, ""))
    if len(normalized) > 512:
        raise ValueError("MCP 地址长度不能超过 512 字符")
    return normalized


def is_host_in_allowlist(url: str, allowlist: Sequence[str]) -> bool:
    """校验目标 URL 主机名是否命中可信主机白名单（支持不区分大小写的精确匹配或 *.suffix 通配符；空白名单默认全部拒绝）。"""
    if not allowlist:
        return False
    hostname = (urllib.parse.urlsplit(url).hostname or "").strip().lower().rstrip(".")
    if not hostname:
        return False
    for raw_pattern in allowlist:
        pattern = str(raw_pattern or "").strip().lower().rstrip(".")
        if not pattern:
            continue
        if pattern.startswith("*."):
            suffix = pattern[1:]  # e.g. ".corp.internal"
            if len(suffix) > 1 and hostname.endswith(suffix) and len(hostname) > len(suffix):
                return True
        elif hostname == pattern:
            return True
    return False


def derive_remote_binding_base_url(mcp_url: str) -> str:
    validated = validate_http_endpoint_url(mcp_url, label="MCP 地址")
    parts = urllib.parse.urlsplit(validated)
    trimmed = parts.path.rstrip("/")
    base_path = trimmed[:-4] if trimmed.endswith("/mcp") else trimmed
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, f"{base_path}/bindings", "", ""))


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
class McpCallerIdentity:
    user_id: int
    username: str = ""
    connection_id: int | None = None
    tenant_id: int | None = None
    tenant_slug: str = ""
    employee_no: str = ""
    org_code: str = ""


def build_caller_identity_headers(
    identity: McpCallerIdentity,
    signing_key: str,
    *,
    timestamp: int | None = None,
) -> dict[str, str]:
    if not signing_key:
        raise ValueError("启用调用者身份透传时必须配置连接主密钥")
    ts = int(time.time()) if timestamp is None else int(timestamp)
    encoded_username = urllib.parse.quote(identity.username or "", safe="-_.~")
    conn_part = str(identity.connection_id) if identity.connection_id is not None else ""
    has_enterprise_context = (
        identity.tenant_id is not None
        or bool(identity.tenant_slug)
        or bool(identity.employee_no)
        or bool(identity.org_code)
    )
    headers: dict[str, str] = {
        "x-y-point-user-id": str(identity.user_id),
        "x-y-point-username": encoded_username,
        "x-y-point-timestamp": str(ts),
    }
    if conn_part:
        headers["x-y-point-connection-id"] = conn_part
    if has_enterprise_context:
        tenant_id_part = str(identity.tenant_id) if identity.tenant_id is not None else ""
        encoded_tenant_slug = urllib.parse.quote(identity.tenant_slug or "", safe="-_.~")
        encoded_employee_no = urllib.parse.quote(identity.employee_no or "", safe="-_.~")
        encoded_org_code = urllib.parse.quote(identity.org_code or "", safe="-_.~")
        canonical = (
            f"v2:{ts}:{conn_part}:{identity.user_id}:{encoded_username}:"
            f"{tenant_id_part}:{encoded_tenant_slug}:{encoded_employee_no}:{encoded_org_code}"
        )
        sig = "v2=" + hmac.new(signing_key.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
        if tenant_id_part:
            headers["x-y-point-tenant-id"] = tenant_id_part
        if encoded_tenant_slug:
            headers["x-y-point-tenant-slug"] = encoded_tenant_slug
        if encoded_employee_no:
            headers["x-y-point-employee-no"] = encoded_employee_no
        if encoded_org_code:
            headers["x-y-point-org-code"] = encoded_org_code
    else:
        canonical = f"v1:{ts}:{conn_part}:{identity.user_id}:{encoded_username}"
        sig = "v1=" + hmac.new(signing_key.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
    headers["x-y-point-signature"] = sig
    return headers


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
    user_encrypted_credentials: str | None = None,
    upstream_4a_token: str | None = None,
    actor_id: int | None = None,
    caller_identity: McpCallerIdentity | None = None,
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
    binding_mode = str(config.get("user_binding_mode") or McpUserBindingMode.NONE.value)
    propagate = bool(config.get("propagate_user_identity", False))
    conn_key, conn_raw_secrets = decrypt_credentials(encrypted_credentials)
    conn_secret_headers = {k: v for k, v in normalize_headers(conn_raw_secrets).items() if v is not None}
    user_key: str | None = None
    user_secret_headers: dict[str, str] = {}
    if binding_mode == McpUserBindingMode.USER_SECRET.value and user_encrypted_credentials is not None:
        user_key, user_raw_secrets = decrypt_credentials(user_encrypted_credentials)
        user_secret_headers = {k: v for k, v in normalize_headers(user_raw_secrets).items() if v is not None}
        key = user_key
        secret_headers = {**conn_secret_headers, **user_secret_headers}
    else:
        key = conn_key
        secret_headers = dict(conn_secret_headers)
    mode = config.get("auth_type", McpAuthType.BEARER if key else McpAuthType.NONE)
    plain_headers = {k: v for k, v in normalize_headers(config.get("headers") or {}).items() if v is not None}
    if set(plain_headers) & set(secret_headers):
        raise ValueError("普通和敏感 MCP Header 名称冲突")
    merged_headers: dict[str, str] = {**plain_headers, **secret_headers}
    if len(merged_headers) > 16:
        raise ValueError("MCP 自定义 Header 合计最多 16 项")
    if binding_mode == McpUserBindingMode.UPSTREAM_4A_TOKEN.value:
        if require_key and not upstream_4a_token:
            raise ValueError("上游 4A 访问令牌缺失或已过期，请重新登录")
        if upstream_4a_token:
            if mode == McpAuthType.API_KEY:
                api_key_header = validate_header_name(config.get("api_key_header") or "X-API-Key")
                if api_key_header in merged_headers:
                    raise ValueError("MCP API Key Header 与自定义 Header 冲突")
                merged_headers[api_key_header] = upstream_4a_token
            else:
                merged_headers["authorization"] = f"Bearer {upstream_4a_token}"
    else:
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
    if propagate:
        if require_key and not conn_key:
            raise ValueError("启用调用者身份透传时必须配置连接主密钥")
        if caller_identity is not None:
            merged_headers.update(build_caller_identity_headers(caller_identity, conn_key or ""))
        else:
            merged_headers["x-y-point-purpose"] = "discovery"
    if len(merged_headers) > 24 or sum(len(k.encode()) + len(v.encode()) + 4 for k, v in merged_headers.items()) > 16384:
        raise ValueError("MCP 请求头总量超过 16 KiB 或数量上限")
    stateful = bool(config.get("stateful", False))
    redact_candidates = (
        conn_key,
        user_key,
        upstream_4a_token,
        *conn_secret_headers.values(),
        *user_secret_headers.values(),
    )
    redact_secrets = tuple(sorted({s for s in redact_candidates if isinstance(s, str) and s}, key=len, reverse=True))
    effective_actor_id = actor_id if actor_id is not None else (caller_identity.user_id if caller_identity is not None else None)
    upstream_token_hash = hashlib.sha256(upstream_4a_token.encode("utf-8")).hexdigest() if upstream_4a_token else None
    digest_components: list[Any] = [url, stateful, sorted(merged_headers.items()), config_version]
    if binding_mode == McpUserBindingMode.UPSTREAM_4A_TOKEN.value:
        digest_components.extend(["upstream_4a_token", effective_actor_id, upstream_token_hash])
    digest_payload = json.dumps(digest_components, ensure_ascii=False, separators=(",", ":"))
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
    binding_mode = str(config.get("user_binding_mode") or McpUserBindingMode.NONE.value)
    auth = resolve_auth_material(
        config,
        encrypted_credentials,
        require_key=(binding_mode not in (McpUserBindingMode.USER_SECRET.value, McpUserBindingMode.UPSTREAM_4A_TOKEN.value)),
    )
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


async def fetch_remote_user_binding_status(
    binding_url: str,
    request_headers: Mapping[str, str],
    *,
    timeout_seconds: float = 10.0,
) -> dict[str, Any]:
    validated = validate_http_endpoint_url(binding_url, label="用户绑定地址")
    endpoint = f"{validated.rstrip('/')}/status"
    async with httpx.AsyncClient(
        verify=_SHARED_SSL_CONTEXT,
        trust_env=False,
        timeout=timeout_seconds,
    ) as client:
        response = await client.get(endpoint, headers=dict(request_headers))
        response.raise_for_status()
        data = response.json()
    if not isinstance(data, dict):
        raise ValueError("远端用户绑定状态响应格式无效")
    online_raw = data.get("online")
    account_label = data.get("account_label")
    expires_at = data.get("expires_at")
    return {
        "bound": bool(data.get("bound", False)),
        "online": bool(online_raw) if online_raw is not None else None,
        "account_label": str(account_label) if account_label is not None else None,
        "expires_at": str(expires_at) if expires_at is not None else None,
    }


async def initiate_remote_user_binding(
    binding_url: str,
    mode: McpUserBindingMode | str,
    request_headers: Mapping[str, str],
    *,
    redirect_uri: str | None = None,
    timeout_seconds: float = 10.0,
) -> dict[str, Any]:
    validated = validate_http_endpoint_url(binding_url, label="用户绑定地址")
    mode_value = str(mode)
    if mode_value == McpUserBindingMode.PAIRING_CODE.value:
        endpoint = f"{validated.rstrip('/')}/pair"
        payload: dict[str, Any] = {}
    elif mode_value == McpUserBindingMode.OAUTH_REDIRECT.value:
        endpoint = f"{validated.rstrip('/')}/authorize"
        payload = {"redirect_uri": redirect_uri} if redirect_uri else {}
    else:
        raise ValueError("不支持的远端用户绑定模式")
    async with httpx.AsyncClient(
        verify=_SHARED_SSL_CONTEXT,
        trust_env=False,
        timeout=timeout_seconds,
    ) as client:
        response = await client.post(endpoint, headers=dict(request_headers), json=payload)
        response.raise_for_status()
        data = response.json()
    if not isinstance(data, dict):
        raise ValueError("远端用户绑定发起响应格式无效")
    return data


async def revoke_remote_user_binding(
    binding_url: str,
    request_headers: Mapping[str, str],
    *,
    timeout_seconds: float = 10.0,
) -> bool:
    validated = validate_http_endpoint_url(binding_url, label="用户绑定地址")
    endpoint = f"{validated.rstrip('/')}/unbind"
    async with httpx.AsyncClient(
        verify=_SHARED_SSL_CONTEXT,
        trust_env=False,
        timeout=timeout_seconds,
    ) as client:
        response = await client.post(endpoint, headers=dict(request_headers))
        response.raise_for_status()
        if response.status_code == 204 or not response.content:
            return True
        data = response.json()
    if isinstance(data, dict):
        if "unbound" in data:
            return bool(data["unbound"])
        if "revoked" in data:
            return bool(data["revoked"])
        if "ok" in data:
            return bool(data["ok"])
    return True
