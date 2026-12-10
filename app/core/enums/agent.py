# -*- coding: utf-8 -*-
"""智能体多智能体委派契约与工作区模式枚举。"""

from enum import StrEnum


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


class EvaluationState(StrEnum):
    """智能体异步对比评测任务状态。"""

    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
