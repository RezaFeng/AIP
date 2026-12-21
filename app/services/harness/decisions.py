# -*- coding: utf-8 -*-
"""Harness 纯决策契约（StepDecision / 副作用分类 / 输出与完成守卫，零 DB / 零外部副作用）。"""
from __future__ import annotations
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
import json
from typing import Any
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from app.core.enums.model import ModelOutputLimitReason
from app.core.enums.run import CursorPhase
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.services.harness.state import HarnessState
PLAN_TOOL_NAMES = frozenset({"write_plan", "update_plan", "manage_plan"})
TRACKED_ACTION_TOOL_NAMES = frozenset({
    "present_files", "delegate_to_agent", "send_message_to_subagent",
    "cancel_subagent", "handoff_to_agent", "dispatch_workspace_task",
})
class ModelOutputLimitExceeded(Exception):
    pass
class SDKAdapterContractError(RuntimeError):
    """pydantic_ai SDK 节点推进契约不兼容。"""
class StepDecisionKind(StrEnum):
    MODEL_REQUEST = "model_request"
    TOOL_REQUEST = "tool_request"
    WAIT = "wait"
    PROPOSE_COMPLETE = "propose_complete"
    TERMINAL = "terminal"
@dataclass(frozen=True, slots=True)
class StepBudget:
    remaining_requests: int | None = None
    remaining_timeout_seconds: float | None = None
    model_timeout_seconds: int | None = None
    def effective_model_timeout(self) -> float | None:
        cands = [float(v) for v in (self.model_timeout_seconds, self.remaining_timeout_seconds) if v is not None and float(v) > 0]
        return min(cands) if cands else None
@dataclass(frozen=True, slots=True)
class DriverStepInput:
    cursor: Mapping[str, Any]
    messages: tuple[ModelMessage, ...]
    allowed_tool_names: frozenset[str]
    budget: StepBudget
    resume_interrupt: tuple[Any, Mapping[str, Any]] | None = None
@dataclass(slots=True)
class StepDecision:
    kind: StepDecisionKind
    messages: list[ModelMessage] = field(default_factory=list)
    cursor_phase: CursorPhase | None = None
    commit_node_name: str | None = None
    model_response: ModelResponse | None = None
    final_text: str | None = None
    guard_checked: bool = False
    tool_call_ids: tuple[str, ...] = ()
    planned_calls: list[dict[str, Any]] = field(default_factory=list)
    planned_actions: list[Any] = field(default_factory=list)
    acked_steer_ids: list[str] = field(default_factory=list)
    acked_steer_items: list[dict[str, Any]] = field(default_factory=list)
    acked_inbox_ids: list[str] = field(default_factory=list)
    paused_interrupt: dict[str, Any] | None = None
    yielded_for_drain: bool = False
    usage: Any = None
    reset_stream_preview: bool = False
@dataclass(slots=True)
class LoopOutcome:
    checkpoint_id: str | None
    messages: list[ModelMessage]
    state: HarnessState
    step_index: int
    paused_interrupt: dict[str, Any] | None = None
    yielded_for_drain: bool = False
def is_tracked_side_effect_tool(name: str, spec: Any, *, is_control: bool) -> bool:
    if is_control:
        return False
    return name in TRACKED_ACTION_TOOL_NAMES or spec is None or spec.effect == ToolEffect.WRITE or spec.recovery != RecoveryPolicy.SAFE
def consumes_root_action_budget(spec: Any, *, control_plane: bool) -> bool:
    return False if control_plane else (True if spec is None else bool(getattr(spec, "consumes_tool_budget", True)))
def check_model_output(response: ModelResponse) -> None:
    d = response.provider_details or {}
    reason = d.get("finish_reason") or d.get("stop_reason") or d.get("stopReason") or response.finish_reason
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")
def cause_types(error: BaseException) -> list[str]:
    names, seen, cur = [], {id(error)}, error.__cause__ or error.__context__
    while cur is not None and id(cur) not in seen and len(names) < 5:
        seen.add(id(cur))
        names.append(type(cur).__name__[:80])
        cur = cur.__cause__ or cur.__context__
    return names
def ensure_liveness_state(state: HarnessState) -> dict[str, Any]:
    state.liveness_state.setdefault("budget_exhausted_rejections", 0)
    state.liveness_state.setdefault("succeeded_tool_returns", 0)
    return state.liveness_state
def format_inbox_event_content(item: Mapping[str, Any]) -> str:
    kind = str(item.get("source_kind") or "inbox_event")
    for k in ("content", "summary"):
        if isinstance(v := item.get(k), str) and v.strip():
            return f"[运行期收件箱直投（{kind}）]\n{v.strip()}"
    body = json.dumps(item.get("payload") if item.get("payload") is not None else dict(item), ensure_ascii=False, default=str)
    return f"[运行期收件箱直投（{kind}）]\n{body}"
def workspace_file_key(call: ToolCallPart) -> str | None:
    args = call.args_as_dict()
    if call.tool_name == "read_file" and isinstance(p := args.get("path"), str) and p.strip():
        return f"read_file:{p.strip()}:{args.get('offset')}:{args.get('limit')}"
    if call.tool_name == "read_skill_file":
        s, p = args.get("skill"), args.get("path")
        if isinstance(s, str) and isinstance(p, str) and s.strip() and p.strip():
            return f"read_skill_file:{s.strip()}:{p.strip()}:{args.get('offset') or 0}"
    return None
async def evaluate_completion_guard_step(
    state: HarnessState, completion_guard: Callable[[], Awaitable[str | None]] | None, *, max_retries: int = 1,
) -> str | None:
    if completion_guard is None or int(state.completion_guard_retries) >= max_retries:
        return None
    state.completion_guard_retries += 1
    return await completion_guard()
