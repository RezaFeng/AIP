from enum import StrEnum


class MemoryScopeKind(StrEnum):
    PERSONAL, AGENT, PROJECT, PROJECT_AGENT, SPACE = "personal", "agent", "project", "project_agent", "space"


class MemoryKind(StrEnum):
    PREFERENCE, FACT, DECISION, EXPERIENCE = "preference", "fact", "decision", "experience"


class MemoryItemState(StrEnum):
    PENDING_REVIEW, ACTIVE, APPLIED, REJECTED, INVALIDATED, FORGOTTEN = (
        "pending_review", "active", "applied", "rejected", "invalidated", "forgotten",
    )


class MemoryItemOrigin(StrEnum):
    MANUAL, TOOL, EXTRACTOR = "manual", "tool", "extractor"


class MemoryLearningMode(StrEnum):
    SEMI_AUTO, AUTO, REVIEW, OFF = "semi_auto", "auto", "review", "off"


class ProjectMemoryMode(StrEnum):
    DEFAULT, PROJECT_ISOLATED = "default", "project_isolated"


class MemorySourceType(StrEnum):
    MANUAL, RUN_MESSAGE, RUN_STEERING, ASK_USER_ANSWER, SPACE_MESSAGE = (
        "manual", "run_message", "run_steering", "ask_user_answer", "space_message",
    )


class MemorySourceState(StrEnum):
    VALID, WITHDRAWN = "valid", "withdrawn"


class MemorySuppressionReason(StrEnum):
    REJECTED, FORGOTTEN = "rejected", "forgotten"


class MemoryJobKind(StrEnum):
    EXTRACT, INDEX = "extract", "index"


class MemoryJobState(StrEnum):
    PENDING, CLAIMED, DONE, FAILED, SKIPPED = "pending", "claimed", "done", "failed", "skipped"


class MemoryIndexOperation(StrEnum):
    UPSERT, DELETE = "upsert", "delete"


class MemoryReviewDecision(StrEnum):
    APPROVE, REJECT = "approve", "reject"
