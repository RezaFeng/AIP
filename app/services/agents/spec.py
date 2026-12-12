# -*- coding: utf-8 -*-
"""Agent 委派名片规范化与提示词变量安全渲染（纯函数领域核心，零数据库与跨服务依赖）。"""

from collections.abc import Mapping, Sequence
from datetime import date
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

    return {
        "delegation_mode": delegation_mode,
        "when_to_use": _optional_text(source.get("when_to_use")),
        "non_goals": _optional_text(source.get("non_goals")),
        "input_hint": _optional_text(source.get("input_hint")),
        "output_contract": _optional_text(source.get("output_contract")),
        "workspace_mode": workspace_mode,
    }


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
