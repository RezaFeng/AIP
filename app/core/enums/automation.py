# -*- coding: utf-8 -*-
"""Agent 自动化触发、生命周期、无头治理与派发状态枚举。"""

from enum import StrEnum


class AutomationTriggerType(StrEnum):
    """自动化触发器类型。"""

    ONCE = "once"
    CRON = "cron"
    INTERVAL = "interval"
    WEBHOOK = "webhook"


class AutomationState(StrEnum):
    """自动化规则生命周期状态。"""

    ACTIVE = "active"
    PAUSED = "paused"
    COMPLETED = "completed"


class AutomationSessionMode(StrEnum):
    """自动化执行会话隔离模式。"""

    FRESH = "fresh"
    REUSE = "reuse"


class AutomationApprovalPolicy(StrEnum):
    """自动化无人值守工具审批策略。"""

    WAIT_APPROVAL = "wait_approval"
    DENY_UNAPPROVED = "deny_unapproved"
    AUTO_APPROVE = "auto_approve"


class AutomationPauseReason(StrEnum):
    """自动化暂停原因。"""

    MANUAL = "manual"
    CONSECUTIVE_FAILURES = "consecutive_failures"
    AGENT_DELETED = "agent_deleted"
    OWNER_INACTIVE = "owner_inactive"
    PROJECT_ARCHIVED = "project_archived"
    PROJECT_DELETED = "project_deleted"


class AutomationDispatchSource(StrEnum):
    """单次触发记录的来源类型。"""

    SCHEDULE = "schedule"
    MANUAL = "manual"
    WEBHOOK = "webhook"


class AutomationDispatchState(StrEnum):
    """单次触发记录的生命周期状态。"""

    DISPATCHED = "dispatched"
    RUNNING = "running"
    WAITING_APPROVAL = "waiting_approval"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"
    MISSED = "missed"
    CANCELLED = "cancelled"


class WebhookAuthMode(StrEnum):
    """Inbound Webhook 回调鉴权模式。"""

    BEARER_TOKEN = "bearer_token"
    HMAC_SHA256 = "hmac_sha256"
