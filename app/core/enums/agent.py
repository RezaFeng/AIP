# -*- coding: utf-8 -*-
"""智能体权限授权、多智能体委派契约与工作区模式枚举。"""

from enum import StrEnum


class AgentGrantSubjectType(StrEnum):
    """智能体授权主体类型。"""

    USER = "user"
    ROLE = "role"


class AgentGrantPermission(StrEnum):
    """智能体授权权限级别。"""

    USE = "use"
    FORK = "fork"
    EDIT = "edit"


class AgentDelegationMode(StrEnum):
    """智能体在主控多智能体编排中的委派模式。"""

    AUTO_ROUTABLE = "auto_routable"
    EXPLICIT_ONLY = "explicit_only"
    DISABLED = "disabled"


class AgentWorkspaceMode(StrEnum):
    """子代理被委派执行时的沙箱工作区权限模式。"""

    SHARED = "shared"
    READONLY = "readonly"
