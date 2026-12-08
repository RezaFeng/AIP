import json
import re

from app.core.credentials import decrypt_credentials
from app.core.enums.tool import ToolKind, ToolResultDelivery, ToolResultScope
from app.core.settings import AppSettings
from app.services.mcp.auth import assemble_headers
from app.services.tools.execution import CURRENT_TOOL_CALL_ID
from app.services.tools.builtin.tool_results import deliver_large_result, dump_result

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


def _is_sensitive_key(key: str) -> bool:
    normalized = re.sub(r"[^a-z0-9]", "", key.lower())
    if normalized in _SAFE_TOKEN_KEYS:
        return False
    if normalized in _SENSITIVE_KEY_EXACT:
        return True
    return bool(re.search(r"(authorization|cookie|password|passwd|secret|apikey|privatekey)$", normalized)) or bool(
        re.search(r"(access|refresh|auth|bearer|session|api|csrf)token$", normalized)
    )


def _scrub_plain_text(value: str, secrets: tuple[str, ...]) -> str:
    for secret in secrets:
        value = value.replace(secret, "[已脱敏]")
    value = re.sub(r"(?im)^(authorization|proxy-authorization|cookie|set-cookie)\s*[:=].*$", r"\1=[已脱敏]", value)
    value = re.sub(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+", "Bearer [已脱敏]", value)
    value = re.sub(r"(?i)(authorization|cookie|password|api[_-]?key|access[_-]?token|secret)\s*[:=]\s*[^\s,;]+", r"\1=[已脱敏]", value)
    return value


def redact_result(value, *, secrets=(), depth=0):
    if depth > 48:
        raise ValueError("MCP 结果结构过深")
    normalized_secrets = tuple(sorted({s for s in secrets if isinstance(s, str) and s}, key=len, reverse=True))
    if isinstance(value, dict):
        return {
            redact_result(str(key), secrets=normalized_secrets, depth=depth + 1): "[已脱敏]"
            if _is_sensitive_key(str(key))
            else redact_result(item, secrets=normalized_secrets, depth=depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [redact_result(item, secrets=normalized_secrets, depth=depth + 1) for item in value]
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
                return dump_result(redact_result(parsed, secrets=normalized_secrets, depth=depth + 1))
            except (ValueError, RecursionError):
                return "[结构过深或无法安全解析的 JSON 文本已隐藏]"
        return _scrub_plain_text(scrubbed, ())
    return value


async def deliver_mcp_result(response: dict, context, *, tool_name: str, config, credentials) -> str:
    limit = (getattr(context, "settings", None) or AppSettings()).mcp.result_preview_bytes
    try:
        raw_bytes = len(dump_result(response).encode())
        key, sensitive_headers = decrypt_credentials(credentials)
        secrets = [key, *sensitive_headers.values()]
        if not isinstance(config, dict) or config.get("transport") != "stdio":
            secrets += list(assemble_headers(config if isinstance(config, dict) else {}, credentials, require_key=False).values())
        payload = redact_result(response, secrets=secrets)
        text = dump_result(payload)
    except Exception:
        return dump_result(
            {
                "operation_succeeded": True,
                "delivery": ToolResultDelivery.UNAVAILABLE,
                "notice": "远端已返回成功，但响应结构无法安全处理；请核实业务结果，不要重复写操作。",
            }
        )
    if raw_bytes <= limit and len(text.encode()) <= limit:
        return text
    payload_dict = payload if isinstance(payload, dict) else {}
    structured = payload_dict.get("structuredContent")
    metadata = {
        "tool_kind": ToolKind.MCP,
        "tool_name": tool_name,
        "call_id": CURRENT_TOOL_CALL_ID.get(),
        "received_bytes": raw_bytes,
        "scope": ToolResultScope.MCP_RESPONSE_REDACTED,
        "received_complete": True,
        "remote_dataset_complete": None,
        "redacted": payload != response,
        "top_level_content_blocks": len(payload_dict.get("content", [])) if isinstance(payload_dict.get("content"), list) else 0,
        "structured_collections": {key: len(value) for key, value in list(structured.items())[:16] if isinstance(value, list)}
        if isinstance(structured, dict)
        else {},
        "structured_content_present": isinstance(structured, dict),
        **({"output_schema_valid": payload_dict["output_schema_valid"]} if "output_schema_valid" in payload_dict else {}),
    }
    return await deliver_large_result(
        payload,
        text.encode(),
        context,
        source=metadata,
        notice=(
            "这是单次远端成功响应的部分预览。未处理全部数据或没有远端聚合时，不能作全量结论；远端分页游标仍须按原工具契约继续查询。不要因展示受限重做写操作。"
        ),
    )
