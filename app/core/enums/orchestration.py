from enum import StrEnum


class OrchestrationMode(StrEnum):
    AUTO = "auto"
    COLLABORATE = "collaborate"
    MANUAL = "manual"


class OrchestrationExecution(StrEnum):
    PARALLEL = "parallel"
    SEQUENTIAL = "sequential"


class OrchestrationCoordination(StrEnum):
    PENDING = "pending"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
