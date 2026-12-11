# -*- coding: utf-8 -*-
"""可观测性纯领域规范：脱敏、OpenTelemetry GenAI / OpenInference 属性映射、JSONL 导出与指标分位计算。"""

from collections.abc import Mapping, Sequence
import json
import math
import re
from typing import Any

from app.core.enums.observability import SpanKind

REDACTED_PLACEHOLDER = "[REDACTED]"

_SENSITIVE_KEY_TOKENS = (
    "authorization",
    "cookie",
    "set-cookie",
    "api_key",
    "apikey",
    "api-key",
    "secret",
    "password",
    "passwd",
    "token",
    "private_key",
    "credential",
    "signature",
)

_SECRET_STRING_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._\-+/=]{8,}"),
    re.compile(r"\bsk-[A-Za-z0-9_\-]{12,}\b"),
    re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{16,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"(?i)(?:api[_-]?key|secret|password|token)\s*[:=]\s*['\"]?[^\s'\",;]{6,}"),
)

_CONTENT_ATTRIBUTE_KEYS = frozenset(
    {
        "prompt",
        "completion",
        "input_preview",
        "output_preview",
        "messages",
        "gen_ai.prompt",
        "gen_ai.completion",
        "input.value",
        "output.value",
    }
)

_OTEL_OPERATION_BY_KIND: dict[str, str] = {
    SpanKind.MODEL.value: "chat",
    SpanKind.TOOL.value: "execute_tool",
    SpanKind.RUN.value: "invoke_agent",
    SpanKind.SUBAGENT.value: "invoke_agent",
    SpanKind.COMPACTION.value: "compact_context",
    SpanKind.GUARD.value: "guard_check",
    SpanKind.INTERRUPT.value: "human_interrupt",
}

_OPENINFERENCE_KIND_BY_SPAN: dict[str, str] = {
    SpanKind.MODEL.value: "LLM",
    SpanKind.TOOL.value: "TOOL",
    SpanKind.RUN.value: "AGENT",
    SpanKind.SUBAGENT.value: "AGENT",
    SpanKind.GUARD.value: "GUARDRAIL",
    SpanKind.COMPACTION.value: "CHAIN",
    SpanKind.INTERRUPT.value: "CHAIN",
}


def _is_sensitive_key(key: str) -> bool:
    lowered = key.strip().lower()
    if lowered in {"input_tokens", "output_tokens", "cached_input_tokens", "reasoning_tokens", "total_tokens", "context_tokens", "max_tokens", "max_output_tokens"}:
        return False
    if lowered.endswith("_tokens") or lowered.endswith("_token_count"):
        return False
    return any(token in lowered for token in _SENSITIVE_KEY_TOKENS)


def _redact_string(text: str, *, max_str_len: int) -> str:
    cleaned = text
    for pattern in _SECRET_STRING_PATTERNS:
        cleaned = pattern.sub(REDACTED_PLACEHOLDER, cleaned)
    if len(cleaned) > max_str_len:
        return cleaned[:max_str_len] + "...[TRUNCATED]"
    return cleaned


def redact_observability_value(
    value: Any,
    *,
    max_depth: int = 6,
    max_str_len: int = 2048,
) -> Any:
    """递归脱敏任意结构，屏蔽凭据键与敏感 Token 模式并限制深度与字符串长度。"""
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return _redact_string(value, max_str_len=max_str_len)
    if max_depth <= 0:
        return "[TRUNCATED]"
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for raw_key, item in value.items():
            key = str(raw_key)
            if _is_sensitive_key(key):
                result[key] = REDACTED_PLACEHOLDER
            else:
                result[key] = redact_observability_value(item, max_depth=max_depth - 1, max_str_len=max_str_len)
        return result
    if isinstance(value, (list, tuple)):
        return [
            redact_observability_value(item, max_depth=max_depth - 1, max_str_len=max_str_len)
            for item in value[:64]
        ]
    return _redact_string(str(value), max_str_len=max_str_len)


def build_otel_span_attributes(
    span: Mapping[str, Any],
    *,
    capture_content: bool = False,
) -> dict[str, Any]:
    """构建符合 OpenTelemetry GenAI (gen_ai.*) 与 OpenInference 语义约定的脱敏 Span 属性字典。"""
    span_kind = str(span.get("span_kind") or "")
    attrs: dict[str, Any] = {
        "gen_ai.system": "y-point",
        "gen_ai.operation.name": _OTEL_OPERATION_BY_KIND.get(span_kind, span_kind or "unknown"),
        "openinference.span.kind": _OPENINFERENCE_KIND_BY_SPAN.get(span_kind, "UNKNOWN"),
        "ypoint.span.kind": span_kind,
    }

    if span.get("run_id") is not None:
        attrs["ypoint.run_id"] = str(span["run_id"])
    if span.get("parent_run_id") is not None:
        attrs["ypoint.parent_run_id"] = str(span["parent_run_id"])
    if span.get("session_id") is not None:
        attrs["ypoint.session_id"] = str(span["session_id"])
        attrs["session.id"] = str(span["session_id"])
    if span.get("owner_id") is not None:
        attrs["ypoint.owner_id"] = int(span["owner_id"])
    if span.get("agent_id") is not None:
        attrs["ypoint.agent_id"] = int(span["agent_id"])
    if span.get("automation_id") is not None:
        attrs["ypoint.automation_id"] = str(span["automation_id"])
    if span.get("step_index") is not None:
        attrs["ypoint.step_index"] = int(span["step_index"])
    if span.get("checkpoint_id") is not None:
        attrs["ypoint.checkpoint_id"] = str(span["checkpoint_id"])
    if span.get("forkable") is not None:
        attrs["ypoint.forkable"] = bool(span["forkable"])
    if span.get("failure_code"):
        attrs["error.type"] = str(span["failure_code"])
    if span.get("ttft_ms") is not None:
        attrs["ypoint.model.ttft_ms"] = int(span["ttft_ms"])

    model_name = span.get("model_name")
    if isinstance(model_name, str) and model_name:
        attrs["gen_ai.request.model"] = model_name
        attrs["gen_ai.response.model"] = model_name
        attrs["llm.model_name"] = model_name
    if span.get("model_id") is not None:
        attrs["ypoint.model_id"] = int(span["model_id"])
    if span.get("provider_id") is not None:
        attrs["ypoint.provider_id"] = int(span["provider_id"])

    if span.get("input_tokens") is not None:
        val = int(span["input_tokens"])
        attrs["gen_ai.usage.input_tokens"] = val
        attrs["llm.token_count.prompt"] = val
    if span.get("output_tokens") is not None:
        val = int(span["output_tokens"])
        attrs["gen_ai.usage.output_tokens"] = val
        attrs["llm.token_count.completion"] = val
    if span.get("cached_input_tokens") is not None:
        attrs["gen_ai.usage.cache_read.input_tokens"] = int(span["cached_input_tokens"])
    if span.get("reasoning_tokens") is not None:
        attrs["gen_ai.usage.reasoning_tokens"] = int(span["reasoning_tokens"])
    if span.get("total_tokens") is not None:
        val = int(span["total_tokens"])
        attrs["gen_ai.usage.total_tokens"] = val
        attrs["llm.token_count.total"] = val

    if span_kind == SpanKind.TOOL.value:
        if span.get("name"):
            attrs["gen_ai.tool.name"] = str(span["name"])
            attrs["tool.name"] = str(span["name"])
        if span.get("tool_call_id"):
            attrs["gen_ai.tool.call.id"] = str(span["tool_call_id"])
        if span.get("call_kind"):
            attrs["ypoint.tool.call_kind"] = str(span["call_kind"])

    extra = span.get("attributes")
    if isinstance(extra, Mapping):
        for raw_key, raw_val in extra.items():
            key = str(raw_key)
            if not capture_content and key.lower() in _CONTENT_ATTRIBUTE_KEYS:
                continue
            if _is_sensitive_key(key):
                continue
            sanitized = redact_observability_value(raw_val)
            if isinstance(sanitized, (str, bool, int, float)):
                attrs[f"ypoint.attr.{key}"] = sanitized
            elif sanitized is not None:
                attrs[f"ypoint.attr.{key}"] = json.dumps(sanitized, ensure_ascii=False, separators=(",", ":"), default=str)[:1024]

    return attrs


def format_sanitized_jsonl_line(record: Mapping[str, Any]) -> str:
    """将单条可观测性记录脱敏并序列化为单行 JSONL。"""
    sanitized = redact_observability_value(dict(record))
    return json.dumps(sanitized, ensure_ascii=False, separators=(",", ":"), default=str)


def percentile_ms(values: Sequence[int | float], percentile: float) -> float | None:
    """计算毫秒延迟序列的指定分位值（0-100），空序列返回 None。"""
    cleaned = sorted(float(v) for v in values if v is not None and not math.isnan(float(v)))
    if not cleaned:
        return None
    p = max(0.0, min(100.0, float(percentile)))
    if len(cleaned) == 1:
        return round(cleaned[0], 2)
    rank = (p / 100.0) * (len(cleaned) - 1)
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return round(cleaned[lower], 2)
    weight = rank - lower
    return round(cleaned[lower] + (cleaned[upper] - cleaned[lower]) * weight, 2)


def safe_rate(numerator: int | float, denominator: int | float) -> float:
    """安全比率计算，分母小于等于 0 时返回 0.0。"""
    if denominator <= 0:
        return 0.0
    return round(float(numerator) / float(denominator), 6)
