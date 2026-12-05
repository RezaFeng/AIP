# -*- coding: utf-8 -*-
"""个人记忆范围、提炼任务与检索状态枚举。"""

from enum import StrEnum


class MemoryScope(StrEnum):
    """个人记忆的 Agent 使用范围。"""

    ACCOUNT = "account"
    AGENT = "agent"


class MemorySource(StrEnum):
    """个人记忆的创建来源。"""

    MANUAL = "manual"
    EXTRACTED = "extracted"


class MemoryExtractionState(StrEnum):
    """后台提炼任务的持久化状态。"""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    INVALIDATED = "invalidated"


class MemoryState(StrEnum):
    """个人记忆当前范围的可用状态。"""

    ACTIVE = "active"
    SCOPE_UNAVAILABLE = "scope_unavailable"


class MemoryRetrievalStatus(StrEnum):
    """一次显式记忆检索的可见结果。"""

    HIT = "hit"
    NO_MATCH = "no_match"
    UNAVAILABLE = "unavailable"
    NOT_USED = "not_used"


class MemoryUseMode(StrEnum):
    """记忆通过显式工具或自动匹配进入模型请求。"""

    SEARCH = "search"
    AUTOMATIC = "automatic"
