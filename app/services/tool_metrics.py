# -*- coding: utf-8 -*-

"""统一记录所有工具调用的结构化脱敏执行指标。"""

from contextlib import suppress

from loguru import logger

from app.core.enums.run import RunCallKind
from app.core.enums.tool import ToolEffect, ToolKind, ToolResultCacheOutcome


def record_tool_execution_metric(
    *,
    tool_name: str,
    tool_kind: ToolKind | None,
    call_kind: RunCallKind,
    effect: ToolEffect,
    cache_outcome: ToolResultCacheOutcome,
    succeeded: bool,
    duration_ms: float,
    owner_id: int,
) -> None:
    """输出不含参数与结果正文的结构化工具执行指标事件。"""
    with suppress(Exception):
        logger.info(
            "tool_execution_metric tool_name={} tool_kind={} call_kind={} effect={} cache_outcome={} succeeded={} duration_ms={:.3f} owner_id={}",
            tool_name,
            tool_kind.value if tool_kind is not None else "builtin",
            call_kind.value,
            effect.value,
            cache_outcome.value,
            succeeded,
            duration_ms,
            owner_id,
        )
