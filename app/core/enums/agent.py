from enum import StrEnum
from typing import Literal


class AgentDelegationMode(StrEnum):
    AUTO_ROUTABLE, EXPLICIT_ONLY, DISABLED = "auto_routable", "explicit_only", "disabled"


class AgentWorkspaceMode(StrEnum):
    SHARED, READONLY, ISOLATED = "shared", "readonly", "isolated"


WorkspaceModeLiteral = Literal["shared", "isolated", "readonly"]
_VALID_MODES = frozenset({AgentWorkspaceMode.SHARED.value, AgentWorkspaceMode.ISOLATED.value, AgentWorkspaceMode.READONLY.value})


def resolve_effective_workspace_mode(run_workspace_mode: str | None, *, delegation_workspace_mode: str | None = None) -> WorkspaceModeLiteral:
    raw_run = str(run_workspace_mode or AgentWorkspaceMode.SHARED.value).strip().lower()
    raw_del = str(delegation_workspace_mode).strip().lower() if delegation_workspace_mode is not None else None
    if raw_run not in _VALID_MODES or (raw_del is not None and raw_del not in _VALID_MODES):
        return "readonly"
    if raw_run == AgentWorkspaceMode.READONLY.value or raw_del == AgentWorkspaceMode.READONLY.value:
        return "readonly"
    return "isolated" if (raw_run == AgentWorkspaceMode.ISOLATED.value or raw_del == AgentWorkspaceMode.ISOLATED.value) else "shared"
