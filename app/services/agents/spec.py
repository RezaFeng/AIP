# -*- coding: utf-8 -*-
"""Agent 不可变规格（Spec）构建、哈希、差异比对、委派名片规范化与提示词变量安全渲染。

本模块为纯函数领域核心：不依赖数据库会话、ORM 模型或其他业务域服务。
"""

from collections.abc import Mapping, Sequence
from datetime import date
from difflib import unified_diff
from hashlib import sha256
import json
import re
from typing import Any

from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode

ALLOWED_PROMPT_VARIABLES: frozenset[str] = frozenset({"current_date", "user_name", "agent_name"})

DEFAULT_DELEGATION_CARD: dict[str, Any] = {
    "delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value,
    "when_to_use": None,
    "non_goals": None,
    "input_hint": None,
    "output_contract": None,
    "max_model_calls_override": None,
    "max_tool_calls_override": None,
    "workspace_mode": AgentWorkspaceMode.SHARED.value,
}

_VAR_PATTERN = re.compile(r"\{\{\s*([a-zA-Z_][a-zA-Z0-9_]{0,63})\s*\}\}")
_VALID_MODES = {item.value for item in AgentDelegationMode}
_VALID_WORKSPACE_MODES = {item.value for item in AgentWorkspaceMode}


def _optional_text(value: Any, limit: int = 512) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text[:limit] if text else None


def normalize_delegation_card(raw: Mapping[str, Any] | None) -> dict[str, Any]:
    """将任意输入规范化为结构稳定的委派名片字典。"""
    source = dict(raw) if isinstance(raw, Mapping) else {}
    mode_raw = str(source.get("delegation_mode") or AgentDelegationMode.AUTO_ROUTABLE.value).strip()
    delegation_mode = mode_raw if mode_raw in _VALID_MODES else AgentDelegationMode.AUTO_ROUTABLE.value

    ws_raw = str(source.get("workspace_mode") or AgentWorkspaceMode.SHARED.value).strip()
    workspace_mode = ws_raw if ws_raw in _VALID_WORKSPACE_MODES else AgentWorkspaceMode.SHARED.value

    max_model_override = source.get("max_model_calls_override")
    if max_model_override is not None:
        max_model_override = max(1, min(int(max_model_override), 100))

    max_tool_override = source.get("max_tool_calls_override")
    if max_tool_override is not None:
        max_tool_override = max(1, min(int(max_tool_override), 100))

    return {
        "delegation_mode": delegation_mode,
        "when_to_use": _optional_text(source.get("when_to_use")),
        "non_goals": _optional_text(source.get("non_goals")),
        "input_hint": _optional_text(source.get("input_hint")),
        "output_contract": _optional_text(source.get("output_contract")),
        "max_model_calls_override": max_model_override,
        "max_tool_calls_override": max_tool_override,
        "workspace_mode": workspace_mode,
    }


def compute_prompt_digest(content: str) -> str:
    """计算系统提示词原文的 SHA-256 字节指纹（保留换行与空白）。"""
    return sha256(content.encode("utf-8")).hexdigest()


def compute_spec_hash(spec: Mapping[str, Any]) -> str:
    """对规范化后的 Agent 全量配置字典计算确定性 SHA-256 摘要。"""
    canonical = json.dumps(spec, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return sha256(canonical.encode("utf-8")).hexdigest()


def build_agent_spec(
    *,
    name: str,
    description: str | None,
    icon: str | None,
    category: str | None,
    tags: Sequence[str] | None,
    visibility: str,
    system_prompt: str,
    prompt_variables: Sequence[str] | None,
    welcome_message: str | None,
    default_model_id: int | None,
    summary_model_id: int | None,
    fallback_model_ids: Sequence[int] | None,
    temperature: Any,
    max_output_tokens: int | None,
    thinking_mode: str,
    model_timeout_seconds: int | None,
    tool_timeout_seconds: int,
    max_model_calls: int | None,
    max_tool_calls: int | None,
    max_total_tokens: int | None,
    enabled: bool,
    builtin_capabilities: Sequence[str] | None,
    delegation_card: Mapping[str, Any] | None,
    skill_bindings: Sequence[tuple[int, int]] | None,
    tool_bindings: Sequence[tuple[int, int]] | None,
    mcp_connections: Sequence[Mapping[str, Any]] | None,
) -> dict[str, Any]:
    """构造可序列化、确定性可回滚的完整 Agent 规格快照。"""
    normalized_mcp = [
        {
            "connection_id": int(item["connection_id"]),
            "selection_mode": str(item.get("selection_mode") or "all"),
            "allowed_tool_names": sorted(str(n) for n in (item.get("allowed_tool_names") or ())),
            "approval_mode": str(item.get("approval_mode") or "inherit"),
        }
        for item in (mcp_connections or ())
    ]
    return {
        "name": name,
        "description": description,
        "icon": icon,
        "category": category,
        "tags": [str(t) for t in (tags or ())],
        "visibility": str(visibility),
        "system_prompt": system_prompt,
        "prompt_variables": [str(v) for v in (prompt_variables or ())],
        "welcome_message": welcome_message,
        "default_model_id": int(default_model_id) if default_model_id is not None else None,
        "summary_model_id": int(summary_model_id) if summary_model_id is not None else None,
        "fallback_model_ids": [int(mid) for mid in (fallback_model_ids or ())],
        "temperature": str(temperature),
        "max_output_tokens": int(max_output_tokens) if max_output_tokens is not None else None,
        "thinking_mode": str(thinking_mode),
        "model_timeout_seconds": int(model_timeout_seconds) if model_timeout_seconds is not None else None,
        "tool_timeout_seconds": int(tool_timeout_seconds),
        "max_model_calls": int(max_model_calls) if max_model_calls is not None else None,
        "max_tool_calls": int(max_tool_calls) if max_tool_calls is not None else None,
        "max_total_tokens": int(max_total_tokens) if max_total_tokens is not None else None,
        "enabled": bool(enabled),
        "builtin_capabilities": [str(c) for c in (builtin_capabilities or ())],
        "delegation_card": normalize_delegation_card(delegation_card),
        "skill_bindings": [{"skill_id": int(sid), "skill_version": int(ver)} for sid, ver in (skill_bindings or ())],
        "tool_bindings": [{"tool_id": int(tid), "tool_version": int(ver)} for tid, ver in (tool_bindings or ())],
        "mcp_connections": normalized_mcp,
    }


def diff_agent_specs(
    base_spec: Mapping[str, Any],
    target_spec: Mapping[str, Any],
    *,
    base_label: str = "base",
    target_label: str = "target",
) -> tuple[str, list[dict[str, Any]]]:
    """比较两个版本快照，返回 (提示词 unified diff, 结构化字段变更列表)。"""
    base_prompt = str(base_spec.get("system_prompt") or "")
    target_prompt = str(target_spec.get("system_prompt") or "")
    prompt_diff = "\n".join(
        unified_diff(
            base_prompt.split("\n"),
            target_prompt.split("\n"),
            fromfile=base_label,
            tofile=target_label,
            lineterm="",
        )
    )
    all_keys = sorted((set(base_spec.keys()) | set(target_spec.keys())) - {"system_prompt"})
    field_changes: list[dict[str, Any]] = []
    for key in all_keys:
        before = base_spec.get(key)
        after = target_spec.get(key)
        if before != after:
            field_changes.append({"field": key, "before": before, "after": after})
    return prompt_diff, field_changes


def render_agent_prompt(
    template: str,
    *,
    agent_name: str,
    user_name: str | None = None,
    current_date: str | None = None,
    enabled_variables: Sequence[str] | None = None,
) -> str:
    """安全渲染系统提示词中的受控模板变量（仅白名单上下文变量，杜绝格式字符串注入）。"""
    if "{{" not in template:
        return template
    allowed = (
        ALLOWED_PROMPT_VARIABLES & {str(v) for v in enabled_variables}
        if enabled_variables is not None
        else ALLOWED_PROMPT_VARIABLES
    )
    if not allowed:
        return template
    context: dict[str, str] = {
        "current_date": current_date or date.today().isoformat(),
        "agent_name": agent_name,
        "user_name": user_name or "用户",
    }

    def _replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name in allowed:
            return context[name]
        return match.group(0)

    return _VAR_PATTERN.sub(_replace, template)
