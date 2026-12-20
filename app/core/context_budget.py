# -*- coding: utf-8 -*-
"""纯叶子比例上下文预算分配器：供 harness / spaces / sessions / projects / memory 共享。

严禁导入 sqlalchemy、app.models 或任何 app.services 模块，确保跨业务域零循环与零越界依赖。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
import json
from typing import Any, TypeVar

from pydantic_ai.messages import ModelRequest, UserPromptPart
from pydantic_ai_harness.compaction import estimate_token_count

DEFAULT_CONTEXT_WINDOW = 32_768
MAX_PROTOCOL_INPUT_CHARS = 256_000
MAX_RUN_INPUT_CHARS = MAX_PROTOCOL_INPUT_CHARS
MIN_SECTION_TOKENS = 64
MIN_COMPACTION_INPUT_FLOOR = 512


class ContextWindowSource(StrEnum):
    """模型有效上下文窗口事实来源等级（单一真相源）。"""

    DECLARED = "declared"  # 管理员在模型目录显式确认的 context_window
    PROBED = "probed"  # 上游 /models 探测返回的 max_model_len / context_length
    STANDARD_CATALOG = "standard_catalog"  # standard_model 或 external_id 标准模型目录映射
    UNKNOWN_FALLBACK = "unknown_fallback"  # 完全未知时统一回退至平台可配置的保守窗口基线


@dataclass(frozen=True, slots=True)
class ResolvedModelCapabilities:
    """跨模块共享的模型上下文与输出能力单一解析结果（禁止下游自行猜测未知窗口或跳过严格窗口保护）。"""

    effective_context_window: int
    source: ContextWindowSource
    declared_context_window: int | None = None
    probed_context_window: int | None = None
    catalog_context_window: int | None = None
    max_output_tokens: int | None = None
    strict_window: bool = True

    def __post_init__(self) -> None:
        if int(self.effective_context_window) <= 0:
            raise ValueError("effective_context_window 必须为正整数")

    def resolve_output_reserve(self, requested_max_output_tokens: int | None = None) -> int:
        """统一计算单次请求的输出预留空间（Harnesses / Inbox / Compaction 完全同源）。"""
        win = int(self.effective_context_window)
        eff_max = (
            int(requested_max_output_tokens)
            if requested_max_output_tokens is not None and int(requested_max_output_tokens) > 0
            else (int(self.max_output_tokens) if self.max_output_tokens is not None and int(self.max_output_tokens) > 0 else None)
        )
        if eff_max is not None and eff_max > 0:
            return min(eff_max, max(1, win // 2))
        return min(4096, max(1, win // 4))


@dataclass(frozen=True, slots=True)
class CompactionPolicy:
    """上下文压缩与分片清理统一策略对象（消除多模块散落比例常量与小窗口失灵的固定绝对阈值）。"""

    trigger_ratio: float = 0.80
    target_ratio: float = 0.55
    keep_ratio: float = 0.20
    clear_tool_keep_turns: int = 4
    clamp_part_ratio: float = 0.45
    clamp_part_max_cap: int = 50_000
    compact_on_request_ratio: float = 0.30
    compact_on_request_max_cap: int = 16_000
    clear_tool_ratio: float = 0.15
    clear_tool_max_cap: int = 2_000

    def thresholds(self, input_budget: int, *, min_input_tokens: int = MIN_COMPACTION_INPUT_FLOOR) -> tuple[int, int]:
        base = max(min_input_tokens, int(input_budget))
        trigger = max(min_input_tokens, int(base * self.trigger_ratio))
        target = max(min_input_tokens // 2, min(int(base * self.target_ratio), max(min_input_tokens // 2, trigger - 128)))
        return trigger, target

    def keep_tokens(self, input_budget: int) -> int:
        base = max(MIN_COMPACTION_INPUT_FLOOR, int(input_budget))
        floor = min(8_000, max(256, base // 4))
        return min(32_000, max(floor, int(base * self.keep_ratio)))

    def clamp_max_part_tokens(self, input_budget: int) -> int:
        base = max(MIN_COMPACTION_INPUT_FLOOR, int(input_budget))
        return min(self.clamp_part_max_cap, max(256, int(base * self.clamp_part_ratio)))

    def compact_on_request_min_tokens(self, input_budget: int) -> int:
        base = max(MIN_COMPACTION_INPUT_FLOOR, int(input_budget))
        return min(self.compact_on_request_max_cap, max(256, int(base * self.compact_on_request_ratio)))

    def clear_tool_min_tokens(self, input_budget: int) -> int:
        base = max(MIN_COMPACTION_INPUT_FLOOR, int(input_budget))
        return min(self.clear_tool_max_cap, max(256, int(base * self.clear_tool_ratio)))


DEFAULT_COMPACTION_POLICY = CompactionPolicy()

_T = TypeVar("_T")


def estimate_tokens(text: str) -> int:
    """统一复用 pydantic_ai_harness.compaction.estimate_token_count，确保全仓预算切分与出站门禁同源零漂移。"""
    if not text:
        return 0
    return max(1, estimate_token_count([ModelRequest(parts=[UserPromptPart(content=text)])]))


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


class ContextLayer(StrEnum):
    """请求边界 L0-L5 上下文优先级层级（与协议消息时间顺序分离）。"""

    L0 = "L0"  # 系统约束、有效工具定义与协议开销（必须保留）
    L1 = "L1"  # 当前用户目标与已接受修正/引导（保持来源与先后次序）
    L2 = "L2"  # 未闭合工具调用、恢复所需结果与活动任务（禁止截断半个调用）
    L3 = "L3"  # 近期历史与已提交摘要（按完整轮次裁剪，复用前复核可见性）
    L4 = "L4"  # 授权可见的项目、空间、工作区资料（带来源版本）
    L5 = "L5"  # 检索记忆、可选附件片段与补充建议（优先裁剪，视为外部资料）


@dataclass(frozen=True, slots=True)
class ContextVisibilityScope:
    """当前请求主体的可见性边界，用于过滤片段与复核已提交摘要的可见权限。"""

    tenant_id: int | None = None
    user_id: int | None = None
    space_id: str | None = None
    project_id: str | None = None
    allowed_scopes: frozenset[str] = field(default_factory=frozenset)
    revoked_source_ids: frozenset[str] = field(default_factory=frozenset)
    revoked_scopes: frozenset[str] = field(default_factory=frozenset)

    def allows(self, *, visibility_scope: str | None, source_id: str | None = None) -> bool:
        if source_id and source_id in self.revoked_source_ids:
            return False
        if not visibility_scope or visibility_scope == "global":
            return True
        if visibility_scope in self.revoked_scopes:
            return False
        if self.allowed_scopes and visibility_scope not in self.allowed_scopes:
            if visibility_scope.startswith("tenant:") and self.tenant_id is not None:
                return visibility_scope == f"tenant:{self.tenant_id}"
            if visibility_scope.startswith("user:") and self.user_id is not None:
                return visibility_scope == f"user:{self.user_id}"
            if visibility_scope.startswith("project:") and self.project_id is not None:
                return visibility_scope == f"project:{self.project_id}"
            if visibility_scope.startswith("space:") and self.space_id is not None:
                return visibility_scope == f"space:{self.space_id}"
            return False
        if visibility_scope.startswith("tenant:") and self.tenant_id is not None:
            return visibility_scope == f"tenant:{self.tenant_id}"
        if visibility_scope.startswith("user:") and self.user_id is not None:
            return visibility_scope == f"user:{self.user_id}"
        if visibility_scope.startswith("project:") and self.project_id is not None:
            return visibility_scope == f"project:{self.project_id}"
        if visibility_scope.startswith("space:") and self.space_id is not None:
            return visibility_scope == f"space:{self.space_id}"
        return True


@dataclass(frozen=True, slots=True)
class ContextDocumentItem:
    """运行上下文贡献的单条文档片段（纯值对象，供 harness 与 runtime 零耦合共享）。"""

    source: str
    content: str
    title: str | None = None
    metadata: dict[str, object] | None = None
    fragment_id: str | None = None
    source_version: str | None = None
    visibility_scope: str | None = None
    layer: str | None = None
    estimated_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class RunContextContribution:
    """领域上下文提供方返回的分组不可信参考文档贡献。"""

    header: str
    documents: tuple[ContextDocumentItem, ...]
    guidance: str | None = None
    layer: str = "L4"
    visibility_scope: str | None = None
    source_version: str | None = None


@dataclass(frozen=True, slots=True)
class ContextFragment:
    """统一上下文来源片段契约：携带稳定 ID、可见范围、来源版本与估算成本。"""

    fragment_id: str
    layer: ContextLayer
    source_type: str
    content: str
    visibility_scope: str = "global"
    source_version: str = "v1"
    estimated_tokens: int | None = None
    source_id: str | None = None
    label: str | None = None
    header: str | None = None
    guidance: str | None = None
    required: bool = False
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def token_cost(self) -> int:
        if self.estimated_tokens is not None:
            return max(0, int(self.estimated_tokens))
        return estimate_tokens(self.content)


@dataclass(frozen=True, slots=True)
class DroppedFragmentRecord:
    """单条裁剪或拒绝记录（严禁记录原文或密钥，仅保留脱敏元数据）。"""

    fragment_id: str
    layer: str
    reason: str
    estimated_tokens: int
    source_version: str = "v1"


@dataclass(frozen=True, slots=True)
class LayerBudgetUsage:
    """单层预算分配与实际用量统计。"""

    layer: str
    budget_tokens: int
    used_tokens: int
    kept_count: int
    dropped_count: int


@dataclass(frozen=True, slots=True)
class ContextAssemblyReport:
    """单遍请求边界上下文装配的结构化审计报告（不含任何原文或敏感字段）。"""

    effective_window: int
    output_reserve_tokens: int
    protocol_overhead_tokens: int
    tool_schema_tokens: int
    image_tokens: int
    serialization_overhead_tokens: int
    final_estimated_tokens: int
    duplicate_count: int
    layers: Mapping[str, LayerBudgetUsage]
    kept_fragment_ids: tuple[str, ...]
    dropped: tuple[DroppedFragmentRecord, ...]

    def to_log_dict(self) -> dict[str, Any]:
        return {
            "effective_window": self.effective_window,
            "output_reserve_tokens": self.output_reserve_tokens,
            "protocol_overhead_tokens": self.protocol_overhead_tokens,
            "tool_schema_tokens": self.tool_schema_tokens,
            "image_tokens": self.image_tokens,
            "serialization_overhead_tokens": self.serialization_overhead_tokens,
            "final_estimated_tokens": self.final_estimated_tokens,
            "duplicate_count": self.duplicate_count,
            "layers": {
                k: {
                    "budget": v.budget_tokens,
                    "used": v.used_tokens,
                    "kept": v.kept_count,
                    "dropped": v.dropped_count,
                }
                for k, v in self.layers.items()
            },
            "kept_ids": list(self.kept_fragment_ids),
            "dropped": [
                {
                    "id": d.fragment_id,
                    "layer": d.layer,
                    "reason": d.reason,
                    "tokens": d.estimated_tokens,
                    "version": d.source_version,
                }
                for d in self.dropped
            ],
        }


class ContextBudgetExceededError(ValueError):
    """必需上下文（L0/L1/L2）在裁剪全部可选项后仍超出模型输入窗口时抛出的可解释异常。"""

    def __init__(self, message: str, *, report: ContextAssemblyReport) -> None:
        super().__init__(message)
        self.report = report


def estimate_tool_schemas_tokens(tool_definitions: Sequence[Any]) -> int:
    """估算当前有效工具定义（名称、描述与 JSON Schema 参数）占用的输入 Token 数。"""
    total = 0
    for td in tool_definitions:
        if isinstance(td, Mapping):
            payload = {
                "name": td.get("name", ""),
                "description": td.get("description", ""),
                "parameters_json_schema": td.get("parameters_json_schema") or td.get("parameters") or {},
            }
        else:
            payload = {
                "name": getattr(td, "name", ""),
                "description": getattr(td, "description", "") or "",
                "parameters_json_schema": getattr(td, "parameters_json_schema", None) or {},
            }
        total += estimate_tokens(json.dumps(payload, ensure_ascii=False, separators=(",", ":"))) + 12
    return total
