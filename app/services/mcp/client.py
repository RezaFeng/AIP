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

import httpx
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from mcp import McpError, types as mcp_types
from pydantic_ai.mcp import MCPHeadersFunc, MCPToolset, ProcessToolCallback

from app.core.credentials import decrypt_credentials
from app.core.enums.mcp import McpAuthType as _AT, McpTransport, McpUserBindingMode as _BM
from app.core.settings import McpSettings

_SSL, _HDR_RE = ssl.create_default_context(), re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]{1,64}")
_RESERVED = frozenset({
    "authorization", "proxy-authorization", "host", "connection", "content-length", "content-type", "accept", "accept-encoding",
    "transfer-encoding", "upgrade", "te", "trailer", "keep-alive", "cookie", "set-cookie", "origin", "referer", "user-agent"})
_RESERVED_PFX = ("mcp-", "sec-", "proxy-", "x-forwarded-", "forwarded", "x-y-point-")

def compute_mcp_schema_hash(schema: dict[str, Any] | None) -> str:
    raw = json.dumps(schema if isinstance(schema, dict) else {}, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode()).hexdigest()
def validate_header_name(value: str) -> str:
    if not _HDR_RE.fullmatch(value):
        raise ValueError("MCP Header 名称无效")
    if (name := value.lower()) in _RESERVED or name.startswith(_RESERVED_PFX):
        raise ValueError("MCP Header 名称属于保留字段")
    return name
def validate_http_endpoint_url(value: str, *, label: str = "MCP 地址") -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label}不能为空")
    p = urllib.parse.urlsplit(value)
    for bad, msg in (
        (any(ord(c) < 32 or ord(c) == 127 or c.isspace() for c in value), f"{label}不能包含空白或控制字符"),
        ("#" in value or bool(p.fragment), f"{label}不能包含 fragment"),
        (p.scheme not in ("http", "https"), f"{label}仅支持 http 或 https 协议"),
        (p.username is not None or p.password is not None, f"{label}不能包含用户名或密码"),
        (not p.hostname, f"{label}必须包含有效主机名")):
        if bad:
            raise ValueError(msg)
    try:
        port = p.port
    except ValueError as exc:
        raise ValueError(f"{label}端口无效") from exc
    if port is not None and not (1 <= port <= 65535):
        raise ValueError(f"{label}端口必须在 1-65535 之间")
    return value
def normalize_mcp_endpoint_url(value: str, *, user_binding_mode: _BM | str = _BM.NONE) -> str:
    p = urllib.parse.urlsplit(validate_http_endpoint_url(value.strip() if isinstance(value, str) else value))
    if str(user_binding_mode or _BM.NONE.value) in (_BM.PAIRING_CODE.value, _BM.OAUTH_REDIRECT.value):
        path = "/mcp" if not (tr := p.path.rstrip("/")) else (tr if tr.endswith("/mcp") else f"{tr}/mcp")
    else:
        path = "/mcp" if p.path in ("", "/") else (p.path[:-1] if p.path.endswith("/mcp/") else p.path)
    if len(out := urllib.parse.urlunsplit((p.scheme, p.netloc, path, p.query, ""))) > 512:
        raise ValueError("MCP 地址长度不能超过 512 字符")
    return out
def is_host_in_allowlist(url: str, allowlist: Sequence[str]) -> bool:
    host = (urllib.parse.urlsplit(url).hostname or "").strip().lower().rstrip(".") if allowlist else ""
    for raw in allowlist if host else ():
        pat = str(raw or "").strip().lower().rstrip(".")
        if (pat.startswith("*.") and len(pat) > 2 and host.endswith(pat[1:]) and len(host) > len(pat[1:])) or (pat and host == pat):
            return True
    return False
def derive_remote_binding_base_url(mcp_url: str) -> str:
    p = urllib.parse.urlsplit(validate_http_endpoint_url(mcp_url))
    tr = p.path.rstrip("/")
    return urllib.parse.urlunsplit((p.scheme, p.netloc, f"{tr[:-4] if tr.endswith('/mcp') else tr}/bindings", "", ""))
def normalize_headers(values: Mapping[str, Any], *, removal: bool = False) -> dict[str, str | None]:
    if len(values) > 16:
        raise ValueError("MCP 自定义 Header 最多 16 项")
    out: dict[str, str | None] = {}
    for key, val in values.items():
        if (name := validate_header_name(key)) in out:
            raise ValueError("MCP Header 名称不允许大小写重复")
        if val is None and removal:
            out[name] = None
        elif not isinstance(val, str) or not val or any(ord(c) < 32 or ord(c) > 126 for c in val) or len(val.encode()) > 4096:
            raise ValueError("MCP Header 值须为非空可打印 ASCII，且不超过 4096 字节")
        else:
            out[name] = val
    return out

@dataclass(frozen=True, slots=True)
class McpCallerIdentity:
    user_id: int
    username: str = ""
    connection_id: int | None = None
    tenant_id: int | None = None
    tenant_slug: str = ""
    employee_no: str = ""
    org_code: str = ""
def build_caller_identity_headers(identity: McpCallerIdentity, signing_key: str, *, timestamp: int | None = None) -> dict[str, str]:
    if not signing_key:
        raise ValueError("启用调用者身份透传时必须配置连接主密钥")
    ts, q = (int(time.time()) if timestamp is None else int(timestamp)), urllib.parse.quote
    enc_u, cp = q(identity.username or "", safe="-_.~"), (str(identity.connection_id) if identity.connection_id is not None else "")
    hdrs = {"x-y-point-user-id": str(identity.user_id), "x-y-point-username": enc_u, "x-y-point-timestamp": str(ts)}
    if cp:
        hdrs["x-y-point-connection-id"] = cp
    if identity.tenant_id is not None or bool(identity.tenant_slug or identity.employee_no or identity.org_code):
        ent = (
            ("x-y-point-tenant-id", str(identity.tenant_id) if identity.tenant_id is not None else ""),
            ("x-y-point-tenant-slug", q(identity.tenant_slug or "", safe="-_.~")),
            ("x-y-point-employee-no", q(identity.employee_no or "", safe="-_.~")),
            ("x-y-point-org-code", q(identity.org_code or "", safe="-_.~")))
        hdrs.update({h: v for h, v in ent if v})
        ver, canonical = "v2", f"v2:{ts}:{cp}:{identity.user_id}:{enc_u}:" + ":".join(v for _, v in ent)
    else:
        ver, canonical = "v1", f"v1:{ts}:{cp}:{identity.user_id}:{enc_u}"
    hdrs["x-y-point-signature"] = f"{ver}=" + hmac.new(signing_key.encode(), canonical.encode(), hashlib.sha256).hexdigest()
    return hdrs

@dataclass(frozen=True, slots=True)
class McpAuthMaterial:
    url: str
    stateful: bool
    request_headers: dict[str, str]
    redact_secrets: tuple[str, ...]
    fingerprint: str
def _clean_hdrs(raw: Mapping[str, Any]) -> dict[str, str]:
    return {k: v for k, v in normalize_headers(raw).items() if v is not None}
def resolve_auth_material(
    config: Mapping[str, Any], encrypted_credentials: str | None, *, user_encrypted_credentials: str | None = None,
    upstream_4a_token: str | None = None, actor_id: int | None = None, caller_identity: McpCallerIdentity | None = None,
    config_version: int | None = None, require_key: bool = True,
) -> McpAuthMaterial:
    if not isinstance(config, Mapping):
        raise TypeError("MCP 配置必须为结构化映射")
    if config.get("transport") != McpTransport.STREAMABLE_HTTP:
        raise ValueError("仅支持 Streamable HTTP MCP 连接")
    if not isinstance(url := config.get("url"), str) or not url:
        raise ValueError("HTTP 连接必须提供有效的 MCP URL")
    bm, (conn_key, conn_raw) = str(config.get("user_binding_mode") or _BM.NONE.value), decrypt_credentials(encrypted_credentials)
    conn_sec = _clean_hdrs(conn_raw)
    use_user = bm == _BM.USER_SECRET.value and user_encrypted_credentials is not None
    user_key, user_raw = decrypt_credentials(user_encrypted_credentials) if use_user else (None, {})
    user_sec = _clean_hdrs(user_raw) if user_raw else {}
    key, sec_hdrs = (user_key, {**conn_sec, **user_sec}) if use_user else (conn_key, dict(conn_sec))
    mode, plain = config.get("auth_type", _AT.BEARER if key else _AT.NONE), _clean_hdrs(config.get("headers") or {})
    if set(plain) & set(sec_hdrs):
        raise ValueError("普通和敏感 MCP Header 名称冲突")
    if len(merged := {**plain, **sec_hdrs}) > 16:
        raise ValueError("MCP 自定义 Header 合计最多 16 项")
    is_4a, tok = (bm == _BM.UPSTREAM_4A_TOKEN.value), (upstream_4a_token if bm == _BM.UPSTREAM_4A_TOKEN.value else key)
    if require_key and (not tok if is_4a else (mode != _AT.NONE and not tok)):
        raise ValueError("上游 4A 访问令牌缺失或已过期，请重新登录" if is_4a else "MCP 鉴权密钥尚未配置，请补充后重新发现和同步工具")
    if mode == _AT.API_KEY:
        if (hdr := validate_header_name(config.get("api_key_header") or "X-API-Key")) in merged:
            raise ValueError("MCP API Key Header 与自定义 Header 冲突")
        if tok:
            merged[hdr] = tok
    elif is_4a or mode == _AT.BEARER:
        if tok:
            merged["authorization"] = f"Bearer {tok}"
    elif mode != _AT.NONE:
        raise ValueError("MCP 鉴权方式无效")
    if bool(config.get("propagate_user_identity", False)):
        if require_key and not conn_key:
            raise ValueError("启用调用者身份透传时必须配置连接主密钥")
        merged.update(build_caller_identity_headers(caller_identity, conn_key or "") if caller_identity is not None else {"x-y-point-purpose": "discovery"})
    if len(merged) > 24 or sum(len(k.encode()) + len(v.encode()) + 4 for k, v in merged.items()) > 16384:
        raise ValueError("MCP 请求头总量超过 16 KiB 或数量上限")
    stateful = bool(config.get("stateful", False))
    raw_sec = (conn_key, user_key, upstream_4a_token, *conn_sec.values(), *user_sec.values())
    redact = tuple(sorted({s for s in raw_sec if isinstance(s, str) and s}, key=len, reverse=True))
    eff_a = actor_id if actor_id is not None else (caller_identity.user_id if caller_identity is not None else None)
    parts: list[Any] = [url, stateful, sorted(merged.items()), config_version]
    if is_4a:
        parts.extend(["upstream_4a_token", eff_a, hashlib.sha256(upstream_4a_token.encode()).hexdigest() if upstream_4a_token else None])
    fp = hashlib.sha256(json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
    return McpAuthMaterial(url=url, stateful=stateful, request_headers=merged, redact_secrets=redact, fingerprint=fp)

def is_mcp_timeout(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(is_mcp_timeout(i) for i in exc.exceptions)
    return isinstance(exc, (TimeoutError, httpx.TimeoutException)) or (isinstance(exc, McpError) and exc.error.code == 408)
def build_mcp_toolset(
    url: str, *, id: str | None = None, headers: dict[str, str] | MCPHeadersFunc[Any] | None = None,
    tools: Sequence[mcp_types.Tool] | None = None, init_timeout: float | None = None, read_timeout: float | None = None,
    process_tool_call: ProcessToolCallback | None = None, progress_handler: Any = None,
    tool_error_behavior: str = "error", http_client: httpx.AsyncClient | None = None,
) -> MCPToolset[Any]:
    kw: dict[str, Any] = {
        "id": id, "tools": tools, "cache_tools": tools is None, "process_tool_call": process_tool_call,
        "progress_handler": progress_handler, "tool_error_behavior": tool_error_behavior,
        **({"init_timeout": init_timeout} if init_timeout is not None else {}),
        **({"read_timeout": read_timeout} if read_timeout is not None else {}),
        **({"http_client": http_client} if http_client is not None else {"headers": headers, "verify": _SSL})}
    return MCPToolset(url, **kw)
async def discover_mcp_tools(
    config: Mapping[str, Any], encrypted_credentials: str | None = None, *, settings: McpSettings | None = None
) -> list[dict[str, Any]]:
    active, bm = settings or McpSettings(), str(config.get("user_binding_mode") or _BM.NONE.value)
    auth = resolve_auth_material(config, encrypted_credentials, require_key=(bm not in (_BM.USER_SECRET.value, _BM.UPSTREAM_4A_TOKEN.value)))
    timeout, conn_t = active.discovery_timeout_seconds, active.connect_timeout_seconds
    try:
        async with asyncio.timeout(timeout):
            async with httpx.AsyncClient(headers=auth.request_headers, timeout=httpx.Timeout(conn_t, read=timeout), verify=_SSL, trust_env=False) as hc:
                async with build_mcp_toolset(auth.url, http_client=hc, init_timeout=float(conn_t), read_timeout=float(timeout)) as ts:
                    raw_tools = await ts.list_tools()
    except Exception as exc:
        if is_mcp_timeout(exc):
            raise TimeoutError("MCP 单次操作超时") from None
        raise
    tools, names, total_bytes = [], set(), 2
    for item in raw_tools:
        desc = item.description or ""
        if len(item.name.encode()) > 128 or len(desc.encode()) > 4096 or len(json.dumps(item.inputSchema, ensure_ascii=False).encode()) > 16384:
            raise ValueError("MCP 工具名称、描述或参数结构超限")
        if item.name in names:
            raise ValueError("MCP 发现包含重复工具名")
        names.add(item.name)
        ann, fset = item.annotations, (item.annotations.model_fields_set if item.annotations is not None else set())
        anns = {k: getattr(ann, k) for k in ("readOnlyHint", "idempotentHint", "destructiveHint", "openWorldHint") if k in fset and getattr(ann, k) is not None}
        tool: dict[str, Any] = {
            "name": item.name, "description": desc, "input_schema": item.inputSchema, "annotations": anns,
            "read_only": ann.readOnlyHint if (ann is not None and "readOnlyHint" in fset) else None}
        if (out_s := getattr(item, "outputSchema", None)) is not None:
            if not isinstance(out_s, dict) or out_s.get("type") != "object" or len(json.dumps(out_s, ensure_ascii=False).encode()) > 16384:
                raise ValueError("MCP 工具输出结构无效或超限")
            try:
                Draft202012Validator.check_schema(out_s)
            except SchemaError as exc:
                raise ValueError("MCP 工具输出 JSON Schema 无效") from exc
            tool["output_schema"] = out_s
        total_bytes += len(json.dumps(tool, ensure_ascii=False).encode()) + 2
        if len(tools) >= active.discovery_max_tools or total_bytes > active.discovery_max_bytes:
            raise ValueError("MCP 发现工具数量或总字节超限")
        tools.append(tool)
    return tools
async def _request_binding_endpoint(
    binding_url: str, path: str, request_headers: Mapping[str, str], *, method: str = "POST", payload: dict[str, Any] | None = None,
    allow_empty: bool = False, invalid_msg: str = "远端用户绑定响应格式无效", timeout_seconds: float = 10.0,
) -> Any:
    endpoint = f"{validate_http_endpoint_url(binding_url, label='用户绑定地址').rstrip('/')}/{path.lstrip('/')}"
    kw: dict[str, Any] = {"headers": dict(request_headers), **({"json": payload} if payload is not None else {})}
    async with httpx.AsyncClient(verify=_SSL, trust_env=False, timeout=timeout_seconds) as client:
        resp = await (client.get(endpoint, **kw) if method == "GET" else client.post(endpoint, **kw))
        resp.raise_for_status()
        if allow_empty and (resp.status_code == 204 or not resp.content):
            return None
        data = resp.json()
    if not allow_empty and not isinstance(data, dict):
        raise ValueError(invalid_msg)
    return data
async def fetch_remote_user_binding_status(binding_url: str, request_headers: Mapping[str, str], *, timeout_seconds: float = 10.0) -> dict[str, Any]:
    d = await _request_binding_endpoint(
        binding_url, "status", request_headers, method="GET", invalid_msg="远端用户绑定状态响应格式无效", timeout_seconds=timeout_seconds)
    return {
        "bound": bool(d.get("bound", False)), "online": bool(d["online"]) if d.get("online") is not None else None,
        "account_label": str(d["account_label"]) if d.get("account_label") is not None else None,
        "expires_at": str(d["expires_at"]) if d.get("expires_at") is not None else None}
async def initiate_remote_user_binding(
    binding_url: str, mode: _BM | str, request_headers: Mapping[str, str], *, redirect_uri: str | None = None, timeout_seconds: float = 10.0
) -> dict[str, Any]:
    if (mv := str(mode)) not in (_BM.PAIRING_CODE.value, _BM.OAUTH_REDIRECT.value):
        raise ValueError("不支持的远端用户绑定模式")
    path, payload = ("pair", {}) if mv == _BM.PAIRING_CODE.value else ("authorize", {"redirect_uri": redirect_uri} if redirect_uri else {})
    return await _request_binding_endpoint(
        binding_url, path, request_headers, payload=payload, invalid_msg="远端用户绑定发起响应格式无效", timeout_seconds=timeout_seconds)
async def revoke_remote_user_binding(binding_url: str, request_headers: Mapping[str, str], *, timeout_seconds: float = 10.0) -> bool:
    data = await _request_binding_endpoint(binding_url, "unbind", request_headers, allow_empty=True, timeout_seconds=timeout_seconds)
    return next((bool(data[k]) for k in ("unbound", "revoked", "ok") if isinstance(data, dict) and k in data), True)
