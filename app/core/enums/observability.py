# -*- coding: utf-8 -*-
"""智能体运行可观测性与分布式追踪 Span 枚举。"""

from enum import StrEnum


class SpanKind(StrEnum):
    """追踪 Span 的语义类别。"""

    RUN = "run"
    MODEL = "model"
    TOOL = "tool"
    COMPACTION = "compaction"
    GUARD = "guard"
    INTERRUPT = "interrupt"
    SUBAGENT = "subagent"


class SpanStatus(StrEnum):
    """追踪 Span 的执行状态。"""

    RUNNING = "running"
    OK = "ok"
    ERROR = "error"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"
