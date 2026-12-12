# -*- coding: utf-8 -*-
"""统一敏感信息脱敏原语（工具调用预览与可观测性轨迹共享单一真相源）。"""

from collections.abc import Mapping, Sequence
import json
import re
from typing import Any

DEFAULT_REDACT_PLACEHOLDER = "[已脱敏]"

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

_SAFE_TOKEN_KEYS = frozenset(
    {
        "nextpagetoken",
        "pagetoken",
        "paginationtoken",
        "tokencount",
        "tokens",
        "inputtokens",
        "outputtokens",
        "cachedinputtokens",
        "reasoningtokens",
        "totaltokens",
        "prompttokens",
        "completiontokens",
        "contexttokens",
        "maxtokens",
        "maxoutputtokens",
        "tokensbefore",
        "tokensafter",
        "triggertokens",
    }
)

_KEY_STRIP_RE = re.compile(r"[^a-z0-9]")
_SENSITIVE_KEY_SUFFIX_RE = re.compile(
    r"(authorization|cookie|password|passwd|secret|apikey|privatekey|credential|signature)$"
)
_SENSITIVE_TOKEN_SUFFIX_RE = re.compile(
    r"(access|refresh|auth|bearer|session|api|csrf|id)token$"
)
_HEADER_LINE_SECRET_RE = re.compile(
    r"(?im)^(authorization|proxy-authorization|cookie|set-cookie)\s*[:=].*$"
)
_BEARER_SECRET_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}")
_OPENAI_KEY_RE = re.compile(r"\bsk-[A-Za-z0-9_\-]{12,}\b")
_GITHUB_TOKEN_RE = re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{16,}\b")
_AWS_KEY_RE = re.compile(r"\bAKIA[0-9A-Z]{16}\b")
_KV_SECRET_RE = re.compile(
    r"(?i)(authorization|cookie|password|passwd|api[_-]?key|access[_-]?token|refresh[_-]?token|secret|token)['\"]?\s*[:=]\s*['\"]?[^\s'\",;}{]{6,}"
)


def is_sensitive_key(key: str) -> bool:
    """判断键名是否属于敏感凭据字段，同时放行 Token 计量与分页令牌键。"""
    normalized = _KEY_STRIP_RE.sub("", key.lower())
    if (
        normalized in _SAFE_TOKEN_KEYS
        or normalized.endswith("tokens")
        or normalized.startswith("tokens")
        or normalized.endswith("tokencount")
    ):
        return False
    if normalized in _SENSITIVE_KEY_EXACT:
        return True
    return bool(
        _SENSITIVE_KEY_SUFFIX_RE.search(normalized)
        or _SENSITIVE_TOKEN_SUFFIX_RE.search(normalized)
    )


def _scrub_plain_text(
    value: str,
    secrets: tuple[str, ...],
    *,
    placeholder: str,
    max_str_len: int | None,
) -> str:
    cleaned = value
    for secret in secrets:
        cleaned = cleaned.replace(secret, placeholder)
    cleaned = _HEADER_LINE_SECRET_RE.sub(rf"\1={placeholder}", cleaned)
    cleaned = _BEARER_SECRET_RE.sub(f"Bearer {placeholder}", cleaned)
    cleaned = _OPENAI_KEY_RE.sub(placeholder, cleaned)
    cleaned = _GITHUB_TOKEN_RE.sub(placeholder, cleaned)
    cleaned = _AWS_KEY_RE.sub(placeholder, cleaned)
    cleaned = _KV_SECRET_RE.sub(rf"\1={placeholder}", cleaned)
    if max_str_len is not None and len(cleaned) > max_str_len:
        return cleaned[:max_str_len] + "...[TRUNCATED]"
    return cleaned


def _redact_node(
    value: Any,
    secrets: tuple[str, ...],
    *,
    depth: int,
    max_depth: int,
    placeholder: str,
    max_str_len: int | None,
    max_list_items: int | None,
    raise_on_max_depth: bool,
) -> Any:
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if depth > max_depth:
        if raise_on_max_depth:
            raise ValueError("工具结果结构过深")
        return "[TRUNCATED]"
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for raw_key, item in value.items():
            key_str = str(raw_key)
            redacted_key = _scrub_plain_text(key_str, secrets, placeholder=placeholder, max_str_len=max_str_len)
            if is_sensitive_key(key_str):
                result[redacted_key] = placeholder
            else:
                result[redacted_key] = _redact_node(
                    item,
                    secrets,
                    depth=depth + 1,
                    max_depth=max_depth,
                    placeholder=placeholder,
                    max_str_len=max_str_len,
                    max_list_items=max_list_items,
                    raise_on_max_depth=raise_on_max_depth,
                )
        return result
    if isinstance(value, (list, tuple)):
        items = value[:max_list_items] if max_list_items is not None else value
        return [
            _redact_node(
                item,
                secrets,
                depth=depth + 1,
                max_depth=max_depth,
                placeholder=placeholder,
                max_str_len=max_str_len,
                max_list_items=max_list_items,
                raise_on_max_depth=raise_on_max_depth,
            )
            for item in items
        ]
    if isinstance(value, str):
        scrubbed = value
        for secret in secrets:
            scrubbed = scrubbed.replace(secret, placeholder)
        stripped = scrubbed.lstrip()
        if stripped.startswith(("{", "[")):
            try:
                parsed = json.loads(scrubbed)
            except ValueError:
                return _scrub_plain_text(scrubbed, (), placeholder=placeholder, max_str_len=max_str_len)
            except RecursionError:
                return "[结构过深或无法安全解析的 JSON 文本已隐藏]"
            try:
                redacted_json = _redact_node(
                    parsed,
                    secrets,
                    depth=depth + 1,
                    max_depth=max_depth,
                    placeholder=placeholder,
                    max_str_len=max_str_len,
                    max_list_items=max_list_items,
                    raise_on_max_depth=raise_on_max_depth,
                )
                dumped = (
                    json.dumps(redacted_json, ensure_ascii=False, separators=(",", ":"))
                    .encode(errors="backslashreplace")
                    .decode()
                )
                if max_str_len is not None and len(dumped) > max_str_len:
                    return dumped[:max_str_len] + "...[TRUNCATED]"
                return dumped
            except (ValueError, RecursionError):
                return "[结构过深或无法安全解析的 JSON 文本已隐藏]"
        return _scrub_plain_text(scrubbed, (), placeholder=placeholder, max_str_len=max_str_len)
    return _scrub_plain_text(str(value), secrets, placeholder=placeholder, max_str_len=max_str_len)


def redact_value(
    value: Any,
    *,
    secrets: Sequence[str | None] = (),
    placeholder: str = DEFAULT_REDACT_PLACEHOLDER,
    max_depth: int = 48,
    max_str_len: int | None = None,
    max_list_items: int | None = None,
    raise_on_max_depth: bool = False,
) -> Any:
    """递归脱敏任意对象，屏蔽敏感键、JSON 内嵌密钥与常见明文凭据模式。"""
    normalized = tuple(sorted({s for s in secrets if isinstance(s, str) and s}, key=len, reverse=True))
    return _redact_node(
        value,
        normalized,
        depth=0,
        max_depth=max_depth,
        placeholder=placeholder,
        max_str_len=max_str_len,
        max_list_items=max_list_items,
        raise_on_max_depth=raise_on_max_depth,
    )
