from enum import StrEnum


class WorkspaceMode(StrEnum):
    AUTO = "auto"
    COLLABORATE = "collaborate"
    MANUAL = "manual"


class WorkspaceExecution(StrEnum):
    PARALLEL = "parallel"
    SEQUENTIAL = "sequential"


class WorkspaceCoordination(StrEnum):
    PENDING = "pending"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
