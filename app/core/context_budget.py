# -*- coding: utf-8 -*-
"""纯叶子比例上下文预算分配器：供 harness / spaces / sessions / projects / memory 共享。

严禁导入 sqlalchemy、app.models 或任何 app.services 模块，确保跨业务域零循环与零越界依赖。
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
import re
from typing import TypeVar

DEFAULT_CONTEXT_WINDOW = 8192
MIN_SECTION_TOKENS = 64

_CJK_CHAR_RE = re.compile(r"[\u3000-\u303f\u3400-\u4dbf\u4e00-\u9fff\uff00-\uffef]")

_T = TypeVar("_T")


def estimate_tokens(text: str) -> int:
    """保守估算文本 Token 数：空串为 0；中日韩字符按 1 Token 计，其余按 4 字符 1 Token 计。"""
    if not text:
        return 0
    cjk = len(_CJK_CHAR_RE.findall(text))
    return max(1, cjk + (len(text) - cjk + 3) // 4)


@dataclass(frozen=True, slots=True)
class ContextBudgetAllocation:
    """单次模型请求各注入区域的动态 Token 预算分配结果。"""

    effective_window: int
    memory_tokens: int
    blackboard_tokens: int
    timeline_tokens: int


@dataclass(frozen=True, slots=True)
class ProportionalContextBudgeter:
    """按模型上下文窗口动态比例切分各注入区域 Token 预算，未知窗口回退保守默认基线并保底最小值。"""

    memory_ratio: float = 0.05
    blackboard_ratio: float = 0.08
    timeline_ratio: float = 0.12
    default_window: int = DEFAULT_CONTEXT_WINDOW
    min_section_tokens: int = MIN_SECTION_TOKENS

    def __post_init__(self) -> None:
        for name, ratio in (
            ("memory_ratio", self.memory_ratio),
            ("blackboard_ratio", self.blackboard_ratio),
            ("timeline_ratio", self.timeline_ratio),
        ):
            if not 0.0 <= ratio <= 1.0:
                raise ValueError(f"{name} 必须在 [0, 1] 区间")
        if self.default_window <= 0:
            raise ValueError("default_window 必须为正整数")
        if self.min_section_tokens < 0:
            raise ValueError("min_section_tokens 不能为负数")

    def resolve_effective_window(self, input_budget: int | None = None, *, context_window: int | None = None) -> int:
        if input_budget is not None and input_budget > 0:
            return int(input_budget)
        if context_window is not None and context_window > 0:
            return int(context_window)
        return self.default_window

    def _section_budget(self, effective_window: int, ratio: float) -> int:
        if ratio <= 0.0:
            return 0
        raw = int(effective_window * ratio)
        floor = min(self.min_section_tokens, effective_window)
        return max(floor, raw)

    def allocate(
        self,
        input_budget: int | None = None,
        *,
        context_window: int | None = None,
    ) -> ContextBudgetAllocation:
        effective = self.resolve_effective_window(input_budget, context_window=context_window)
        return ContextBudgetAllocation(
            effective_window=effective,
            memory_tokens=self._section_budget(effective, self.memory_ratio),
            blackboard_tokens=self._section_budget(effective, self.blackboard_ratio),
            timeline_tokens=self._section_budget(effective, self.timeline_ratio),
        )


def pack_items_within_budget(
    items: Sequence[_T],
    budget_tokens: int,
    *,
    render_fn: Callable[[_T], str],
    overhead_per_item: int = 0,
) -> tuple[list[_T], int]:
    """按给定 Token 预算顺序装填条目（无固定条数硬截断），返回 `(selected_items, overflow_count)`。"""
    if not items:
        return [], 0
    if budget_tokens <= 0:
        return [], len(items)
    selected: list[_T] = []
    used = 0
    extra = max(0, overhead_per_item)
    for item in items:
        cost = estimate_tokens(render_fn(item)) + extra
        if used + cost > budget_tokens:
            break
        selected.append(item)
        used += cost
    return selected, len(items) - len(selected)
