# -*- coding: utf-8 -*-
# @Time    : 2026-11-09 21:56:41
# @Author  : yangyuexiong
# @File    : call_timeouts.py

"""统一 Agent 单次工具预算与部署分类时限的合成规则。"""

from app.core.enums.tool import ToolKind
from app.core.settings import AppSettings


def effective_tool_timeout(
    agent_timeout: int,
    *,
    kind: ToolKind | None = None,
    tool_name: str | None = None,
    settings: AppSettings | None = None,
) -> int:
    """单次调用采用 Agent 已保存时限与对应业务分类时限的较小值。"""
    active = settings if settings is not None else AppSettings()
    if kind == ToolKind.MCP:
        return min(agent_timeout, active.mcp.call_timeout_seconds)
    if kind == ToolKind.SCRIPT:
        return min(agent_timeout, active.script_sandbox.execution_timeout_seconds)
    if tool_name in {"search_knowledge_base", "read_knowledge_context"}:
        return min(agent_timeout, active.knowledge.search_timeout_seconds)
    if tool_name == "execute_python":
        return min(agent_timeout, active.code_sandbox.timeout_seconds)
    return agent_timeout
