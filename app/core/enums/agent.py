# -*- coding: utf-8 -*-
"""智能体多智能体委派契约与工作区模式枚举。"""

from enum import StrEnum
from typing import Literal


class AgentDelegationMode(StrEnum):
    """智能体在主控多智能体编排中的委派模式。"""

    AUTO_ROUTABLE = "auto_routable"
    EXPLICIT_ONLY = "explicit_only"
    DISABLED = "disabled"


class AgentWorkspaceMode(StrEnum):
    """子代理被委派执行时的沙箱工作区权限模式。"""

    SHARED = "shared"
    READONLY = "readonly"
    ISOLATED = "isolated"


WorkspaceModeLiteral = Literal["shared", "isolated", "readonly"]


def resolve_effective_workspace_mode(
    run_workspace_mode: str | None,
    *,
    delegation_workspace_mode: str | None = None,
) -> WorkspaceModeLiteral:
    """统一求值有效工作区模式：按严格收紧序 READONLY > ISOLATED > SHARED 求值，未知值 fail-closed 收紧为 readonly。"""
    raw_run = str(run_workspace_mode or AgentWorkspaceMode.SHARED.value).strip().lower()
    raw_del = str(delegation_workspace_mode).strip().lower() if delegation_workspace_mode is not None else None
    valid = {AgentWorkspaceMode.SHARED.value, AgentWorkspaceMode.ISOLATED.value, AgentWorkspaceMode.READONLY.value}
    if raw_run not in valid:
        return "readonly"
    if raw_del is not None and raw_del not in valid:
        return "readonly"
    if raw_run == AgentWorkspaceMode.READONLY.value or raw_del == AgentWorkspaceMode.READONLY.value:
        return "readonly"
    if raw_run == AgentWorkspaceMode.ISOLATED.value or raw_del == AgentWorkspaceMode.ISOLATED.value:
        return "isolated"
    return "shared"
