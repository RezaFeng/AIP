from enum import StrEnum


class AutomationTriggerType(StrEnum):
    ONCE, CRON, INTERVAL, WEBHOOK = "once", "cron", "interval", "webhook"


class AutomationState(StrEnum):
    ACTIVE, PAUSED, COMPLETED = "active", "paused", "completed"


class AutomationSessionMode(StrEnum):
    FRESH, REUSE = "fresh", "reuse"


class AutomationApprovalPolicy(StrEnum):
    WAIT_APPROVAL, DENY_UNAPPROVED, AUTO_APPROVE = "wait_approval", "deny_unapproved", "auto_approve"


class AutomationPauseReason(StrEnum):
    MANUAL, CONSECUTIVE_FAILURES, AGENT_DELETED = "manual", "consecutive_failures", "agent_deleted"
    OWNER_INACTIVE, PROJECT_ARCHIVED, PROJECT_DELETED = "owner_inactive", "project_archived", "project_deleted"


class AutomationDispatchSource(StrEnum):
    SCHEDULE, MANUAL, WEBHOOK = "schedule", "manual", "webhook"


class AutomationDispatchState(StrEnum):
    DISPATCHED, RUNNING, WAITING_APPROVAL, COMPLETED = "dispatched", "running", "waiting_approval", "completed"
    FAILED, SKIPPED, MISSED, CANCELLED = "failed", "skipped", "missed", "cancelled"


class WebhookAuthMode(StrEnum):
    BEARER_TOKEN, HMAC_SHA256 = "bearer_token", "hmac_sha256"
