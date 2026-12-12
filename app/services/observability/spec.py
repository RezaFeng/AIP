# -*- coding: utf-8 -*-
"""可观测性纯领域规范：脱敏、OpenTelemetry GenAI / OpenInference 属性映射、JSONL 导出与指标分位计算。"""

from collections.abc import Mapping, Sequence
import json
import math
from typing import Any

from app.core.enums.observability import SpanKind
from app.core.redaction import DEFAULT_REDACT_PLACEHOLDER, is_sensitive_key, redact_value

REDACTED_PLACEHOLDER = DEFAULT_REDACT_PLACEHOLDER

_OTEL_SKIP_ATTR_KEYS = frozenset({"action_summary"})

_OTEL_GEN_AI_SYSTEM_KINDS = frozenset(
    {
        SpanKind.MODEL.value,
        SpanKind.RUN.value,
        SpanKind.SUBAGENT.value,
        SpanKind.TOOL.value,
    }
)

BUILTIN_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "read_tool_result",
        "write_workspace_file",
        "edit_workspace_file",
        "read_workspace_file",
        "glob_workspace_files",
        "grep_workspace_files",
        "delete_workspace_file",
        "move_workspace_file",
        "list_session_files",
        "read_session_file",
        "publish_workspace_file",
        "delete_session_file",
        "execute_python",
        "execute_bash",
        "read_file",
        "write_file",
        "edit_file",
        "list_directory",
        "search_files",
        "find_files",
        "create_directory",
        "file_info",
        "run_command",
        "search_tools",
        "ask_user",
        "update_task_list",
        "search_skills",
        "load_skill",
        "run_skill_script",
        "list_automations",
        "create_automation",
        "update_automation",
        "toggle_automation",
        "delete_automation",
        "delegate_to_agent",
        "await_subagents",
        "send_message_to_subagent",
        "cancel_subagent",
        "discover_agents",
        "read_delivery",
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


def anonymize_global_tool_name(tool_name: str, call_kind: str | None = None) -> str:
    """管理员全局视角下对非内置私域工具名进行匿名分类，防止泄露私域 MCP/技能/脚本名称。"""
    cleaned = (tool_name or "").strip()
    if cleaned in BUILTIN_TOOL_NAMES:
        return cleaned
    kind = (call_kind or "").strip().lower()
    if kind == "mcp" or cleaned.startswith("mcp__"):
        return "mcp_tool"
    if kind == "skill" or cleaned.startswith("skill__"):
        return "skill_tool"
    return "custom_script"


def redact_observability_value(
    value: Any,
    *,
    max_depth: int = 6,
    max_str_len: int = 2048,
) -> Any:
    """递归脱敏任意结构，委托全局统一脱敏模块并限制深度、列表与字符串长度。"""
    return redact_value(
        value,
        placeholder=REDACTED_PLACEHOLDER,
        max_depth=max_depth,
        max_str_len=max_str_len,
        max_list_items=64,
    )


def build_otel_span_attributes(span: Mapping[str, Any]) -> dict[str, Any]:
    """构建符合 OpenTelemetry GenAI (gen_ai.*) 与 OpenInference 语义约定的脱敏 Span 属性字典。"""
    span_kind = str(span.get("span_kind") or "")
    attrs: dict[str, Any] = {
        "gen_ai.operation.name": _OTEL_OPERATION_BY_KIND.get(span_kind, span_kind or "unknown"),
        "openinference.span.kind": _OPENINFERENCE_KIND_BY_SPAN.get(span_kind, "UNKNOWN"),
        "ypoint.span.kind": span_kind,
    }
    if span_kind in _OTEL_GEN_AI_SYSTEM_KINDS:
        attrs["gen_ai.system"] = "y-point"

    if span.get("trace_id") is not None:
        attrs["ypoint.trace_id"] = str(span["trace_id"])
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
            if key.lower() in _OTEL_SKIP_ATTR_KEYS or is_sensitive_key(key):
                continue
            sanitized = redact_observability_value(raw_val)
            if isinstance(sanitized, (str, bool, int, float)):
                attrs[f"ypoint.attr.{key}"] = sanitized
            elif sanitized is not None:
                attrs[f"ypoint.attr.{key}"] = json.dumps(sanitized, ensure_ascii=False, separators=(",", ":"), default=str)[:1024]

    return attrs


def format_sanitized_jsonl_line(record: Mapping[str, Any]) -> str:
    """将单条可观测性记录完整脱敏并序列化为单行 JSONL（不做静默截断）。"""
    sanitized = redact_value(
        dict(record),
        placeholder=REDACTED_PLACEHOLDER,
        max_depth=12,
        max_str_len=None,
        max_list_items=None,
    )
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
