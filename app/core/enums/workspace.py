# -*- coding: utf-8 -*-
"""工作区多 Agent 协作与补证枚举。"""

from enum import StrEnum


class WorkspaceMode(StrEnum):
    """主对话按消息语义安排执行者的模式。"""

    AUTO = "auto"
    COLLABORATE = "collaborate"
    MANUAL = "manual"


class WorkspaceExecution(StrEnum):
    """同一轮分工的执行关系。"""

    PARALLEL = "parallel"
    SEQUENTIAL = "sequential"


class WorkspaceCoordination(StrEnum):
    """工作区协作轮次由 Worker 推进的状态。"""

    PENDING = "pending"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class WorkspaceFollowup(StrEnum):
    """成员补证请求的派发结果。"""

    REQUESTED = "requested"
    DISPATCHED = "dispatched"
    UNRESOLVED = "unresolved"
