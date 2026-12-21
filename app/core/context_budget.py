"""纯叶子比例上下文预算分配器（零 sqlalchemy / app.models / app.services 依赖）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
import json
from typing import Any, TypeVar

from pydantic_ai.messages import ModelRequest, UserPromptPart
from pydantic_ai_harness.compaction import estimate_token_count

DEFAULT_CONTEXT_WINDOW, MAX_PROTOCOL_INPUT_CHARS = 32_768, 256_000
MAX_RUN_INPUT_CHARS = MAX_PROTOCOL_INPUT_CHARS
MIN_SECTION_TOKENS, MIN_COMPACTION_INPUT_FLOOR = 64, 512
_T = TypeVar("_T")


class ContextWindowSource(StrEnum):
    DECLARED, PROBED, STANDARD_CATALOG, UNKNOWN_FALLBACK = "declared", "probed", "standard_catalog", "unknown_fallback"


class ContextLayer(StrEnum):
    L0, L1, L2, L3, L4, L5 = "L0", "L1", "L2", "L3", "L4", "L5"


@dataclass(frozen=True, slots=True)
class ResolvedModelCapabilities:
    effective_context_window: int
    source: ContextWindowSource
    declared_context_window: int | None = None  # noqa: E702
    probed_context_window: int | None = None
    catalog_context_window: int | None = None  # noqa: E702
    max_output_tokens: int | None = None
    strict_window: bool = True  # noqa: E702

    def __post_init__(self) -> None:
        if int(self.effective_context_window) <= 0:
            raise ValueError("effective_context_window 必须为正整数")

    def resolve_output_reserve(self, requested_max_output_tokens: int | None = None) -> int:
        win = int(self.effective_context_window)
        eff = next((int(v) for v in (requested_max_output_tokens, self.max_output_tokens) if v is not None and int(v) > 0), None)
        return min(eff, max(1, win // 2)) if eff else min(4096, max(1, win // 4))


@dataclass(frozen=True, slots=True)
class CompactionPolicy:
    trigger_ratio: float = 0.80
    target_ratio: float = 0.55
    keep_ratio: float = 0.20
    clear_tool_keep_turns: int = 4  # noqa: E702
    clamp_part_ratio: float = 0.45
    clamp_part_max_cap: int = 50_000  # noqa: E702
    compact_on_request_ratio: float = 0.30
    compact_on_request_max_cap: int = 16_000  # noqa: E702
    clear_tool_ratio: float = 0.15
    clear_tool_max_cap: int = 2_000  # noqa: E702

    def thresholds(self, input_budget: int, *, min_input_tokens: int = MIN_COMPACTION_INPUT_FLOOR) -> tuple[int, int]:
        base = max(min_input_tokens, int(input_budget))
        trigger = max(min_input_tokens, int(base * self.trigger_ratio))
        return trigger, max(min_input_tokens // 2, min(int(base * self.target_ratio), max(min_input_tokens // 2, trigger - 128)))

    def _s(self, b: int, ratio: float, cap: int, floor: int = 256) -> int:
        return min(cap, max(floor, int(max(MIN_COMPACTION_INPUT_FLOOR, int(b)) * ratio)))

    def keep_tokens(self, input_budget: int) -> int:
        base = max(MIN_COMPACTION_INPUT_FLOOR, int(input_budget))
        return self._s(base, self.keep_ratio, 32_000, floor=min(8_000, max(256, base // 4)))

    clamp_max_part_tokens = lambda self, b: self._s(b, self.clamp_part_ratio, self.clamp_part_max_cap)  # noqa: E731
    compact_on_request_min_tokens = lambda self, b: self._s(b, self.compact_on_request_ratio, self.compact_on_request_max_cap)  # noqa: E731
    clear_tool_min_tokens = lambda self, b: self._s(b, self.clear_tool_ratio, self.clear_tool_max_cap)  # noqa: E731


DEFAULT_COMPACTION_POLICY = CompactionPolicy()


def estimate_tokens(text: str) -> int:
    return 0 if not text else max(1, estimate_token_count([ModelRequest(parts=[UserPromptPart(content=text)])]))


@dataclass(frozen=True, slots=True)
class ContextBudgetAllocation:
    effective_window: int
    memory_tokens: int
    blackboard_tokens: int
    timeline_tokens: int  # noqa: E702


@dataclass(frozen=True, slots=True)
class ProportionalContextBudgeter:
    memory_ratio: float = 0.05
    blackboard_ratio: float = 0.08
    timeline_ratio: float = 0.12  # noqa: E702
    default_window: int = DEFAULT_CONTEXT_WINDOW
    min_section_tokens: int = MIN_SECTION_TOKENS  # noqa: E702

    def __post_init__(self) -> None:
        if (
            any(not 0.0 <= r <= 1.0 for r in (self.memory_ratio, self.blackboard_ratio, self.timeline_ratio))
            or self.default_window <= 0
            or self.min_section_tokens < 0
        ):  # noqa: E501
            raise ValueError("比例必须在 [0, 1] 区间且 default_window > 0, min_section_tokens >= 0")

    def resolve_effective_window(self, input_budget=None, *, context_window=None):
        return next((int(v) for v in (input_budget, context_window) if v is not None and v > 0), self.default_window)

    _sec = lambda self, eff, ratio: 0 if ratio <= 0.0 else max(min(self.min_section_tokens, eff), int(eff * ratio))  # noqa: E731

    def allocate(self, input_budget: int | None = None, *, context_window: int | None = None) -> ContextBudgetAllocation:
        e = self.resolve_effective_window(input_budget, context_window=context_window)
        return ContextBudgetAllocation(e, self._sec(e, self.memory_ratio), self._sec(e, self.blackboard_ratio), self._sec(e, self.timeline_ratio))


def pack_items_within_budget(items: Sequence[_T], budget_tokens: int, *, render_fn: Callable[[_T], str], overhead_per_item: int = 0) -> tuple[list[_T], int]:
    if not items or budget_tokens <= 0:
        return [], len(items)
    selected, used, extra = [], 0, max(0, overhead_per_item)
    for item in items:
        if used + (cost := estimate_tokens(render_fn(item)) + extra) > budget_tokens:
            break
        selected.append(item)
        used += cost  # noqa: E702
    return selected, len(items) - len(selected)


@dataclass(frozen=True, slots=True)
class ContextVisibilityScope:
    tenant_id: int | None = None
    user_id: int | None = None
    space_id: str | None = None
    project_id: str | None = None  # noqa: E702
    allowed_scopes: frozenset[str] = field(default_factory=frozenset)
    revoked_source_ids: frozenset[str] = field(default_factory=frozenset)  # noqa: E702
    revoked_scopes: frozenset[str] = field(default_factory=frozenset)

    def allows(self, *, visibility_scope: str | None, source_id: str | None = None) -> bool:
        if (source_id and source_id in self.revoked_source_ids) or (visibility_scope in self.revoked_scopes):
            return False
        if not visibility_scope or visibility_scope == "global":
            return True
        for pfx, exp in (("tenant:", self.tenant_id), ("user:", self.user_id), ("project:", self.project_id), ("space:", self.space_id)):
            if visibility_scope.startswith(pfx) and exp is not None:
                return visibility_scope == f"{pfx}{exp}"
        return not self.allowed_scopes or visibility_scope in self.allowed_scopes


@dataclass(frozen=True, slots=True)
class ContextDocumentItem:
    source: str
    content: str
    title: str | None = None
    metadata: dict[str, object] | None = None  # noqa: E702
    fragment_id: str | None = None
    source_version: str | None = None
    visibility_scope: str | None = None  # noqa: E702
    layer: str | None = None
    estimated_tokens: int | None = None  # noqa: E702


@dataclass(frozen=True, slots=True)
class RunContextContribution:
    header: str
    documents: tuple[ContextDocumentItem, ...]
    guidance: str | None = None  # noqa: E702
    layer: str = "L4"
    visibility_scope: str | None = None
    source_version: str | None = None  # noqa: E702


@dataclass(frozen=True, slots=True)
class ContextFragment:
    fragment_id: str
    layer: ContextLayer
    source_type: str
    content: str  # noqa: E702
    visibility_scope: str = "global"
    source_version: str = "v1"
    estimated_tokens: int | None = None  # noqa: E702
    source_id: str | None = None
    label: str | None = None
    header: str | None = None  # noqa: E702
    guidance: str | None = None
    required: bool = False
    metadata: Mapping[str, Any] = field(default_factory=dict)  # noqa: E702
    token_cost = lambda self: max(0, int(self.estimated_tokens)) if self.estimated_tokens is not None else estimate_tokens(self.content)  # noqa: E731


@dataclass(frozen=True, slots=True)
class DroppedFragmentRecord:
    fragment_id: str
    layer: str
    reason: str
    estimated_tokens: int
    source_version: str = "v1"  # noqa: E702


@dataclass(frozen=True, slots=True)
class LayerBudgetUsage:
    layer: str
    budget_tokens: int
    used_tokens: int
    kept_count: int
    dropped_count: int  # noqa: E702


@dataclass(frozen=True, slots=True)
class ContextAssemblyReport:
    effective_window: int
    output_reserve_tokens: int
    protocol_overhead_tokens: int  # noqa: E702
    tool_schema_tokens: int
    image_tokens: int
    serialization_overhead_tokens: int  # noqa: E702
    final_estimated_tokens: int
    duplicate_count: int
    layers: Mapping[str, LayerBudgetUsage]  # noqa: E702
    kept_fragment_ids: tuple[str, ...]
    dropped: tuple[DroppedFragmentRecord, ...]  # noqa: E702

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
            "layers": {k: {"budget": v.budget_tokens, "used": v.used_tokens, "kept": v.kept_count, "dropped": v.dropped_count} for k, v in self.layers.items()},
            "kept_ids": list(self.kept_fragment_ids),
            "dropped": [
                {"id": d.fragment_id, "layer": d.layer, "reason": d.reason, "tokens": d.estimated_tokens, "version": d.source_version} for d in self.dropped
            ],  # noqa: E501
        }


class ContextBudgetExceededError(ValueError):
    def __init__(self, message: str, *, report: ContextAssemblyReport) -> None:
        super().__init__(message)
        self.report = report  # noqa: E702


def estimate_tool_schemas_tokens(tool_definitions: Sequence[Any]) -> int:
    total = 0
    for td in tool_definitions:
        m = isinstance(td, Mapping)
        schema = (td.get("parameters_json_schema") or td.get("parameters") or {}) if m else (getattr(td, "parameters_json_schema", None) or {})
        blob = json.dumps(
            {
                "name": td.get("name", "") if m else getattr(td, "name", ""),
                "description": (td.get("description", "") if m else getattr(td, "description", "")) or "",
                "parameters_json_schema": schema,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )  # noqa: E501
        total += estimate_tokens(blob) + 12
    return total
