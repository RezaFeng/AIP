# -*- coding: utf-8 -*-
"""多租户五维记忆域枚举：范围维度、条目类别与状态、学习策略、任务与来源类型。"""

from enum import StrEnum


class MemoryScopeKind(StrEnum):
    """记忆归属范围维度（根为租户）。"""

    PERSONAL = "personal"
    AGENT = "agent"
    PROJECT = "project"
    PROJECT_AGENT = "project_agent"
    SPACE = "space"


class MemoryKind(StrEnum):
    """首版支持的记忆类别。"""

    PREFERENCE = "preference"
    FACT = "fact"
    DECISION = "decision"
    EXPERIENCE = "experience"


class MemoryItemState(StrEnum):
    """记忆条目生命周期状态；仅 active 参与召回与检索。"""

    PENDING_REVIEW = "pending_review"
    ACTIVE = "active"
    APPLIED = "applied"
    REJECTED = "rejected"
    INVALIDATED = "invalidated"
    FORGOTTEN = "forgotten"


class MemoryItemOrigin(StrEnum):
    """记忆条目写入来源。"""

    MANUAL = "manual"
    TOOL = "tool"
    EXTRACTOR = "extractor"


class MemoryLearningMode(StrEnum):
    """个人、Agent 与项目范围的学习策略。"""

    SEMI_AUTO = "semi_auto"
    AUTO = "auto"
    REVIEW = "review"
    OFF = "off"


class ProjectMemoryMode(StrEnum):
    """单人项目读取模式：默认继承个人与当前 Agent 记忆，或仅限项目。"""

    DEFAULT = "default"
    PROJECT_ISOLATED = "project_isolated"


class MemorySourceType(StrEnum):
    """证据来源类型。"""

    MANUAL = "manual"
    RUN_MESSAGE = "run_message"
    RUN_STEERING = "run_steering"
    ASK_USER_ANSWER = "ask_user_answer"
    SPACE_MESSAGE = "space_message"


class MemorySourceState(StrEnum):
    """证据来源当前有效性。"""

    VALID = "valid"
    WITHDRAWN = "withdrawn"


class MemorySuppressionReason(StrEnum):
    """来源抑制墓碑原因：防止驳回或遗忘内容被后续提炼重新提出。"""

    REJECTED = "rejected"
    FORGOTTEN = "forgotten"


class MemoryJobKind(StrEnum):
    """记忆后台任务类型。"""

    EXTRACT = "extract"
    INDEX = "index"


class MemoryJobState(StrEnum):
    """记忆后台任务状态。"""

    PENDING = "pending"
    CLAIMED = "claimed"
    DONE = "done"
    FAILED = "failed"
    SKIPPED = "skipped"


class MemoryIndexOperation(StrEnum):
    """索引任务操作。"""

    UPSERT = "upsert"
    DELETE = "delete"


class MemoryReviewDecision(StrEnum):
    """待审建议处理决定。"""

    APPROVE = "approve"
    REJECT = "reject"
