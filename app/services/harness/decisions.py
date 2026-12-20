# -*- coding: utf-8 -*-
"""Harness 纯决策契约与策略组件（StepDecision / DecisionPolicy / 预算、停滞与完成守卫策略）。

严格零数据库、零 ORM、零 Redis、零外部副作用依赖。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from enum import StrEnum
import hashlib
import json
import re
from typing import Any

from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart, ToolReturnPart

from app.core.enums.model import ModelOutputLimitReason
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.services.harness.state import HarnessState
from app.core.enums.run import CursorPhase

PLAN_TOOL_NAMES = frozenset({"write_plan", "update_plan", "manage_plan"})
EDIT_TOOL_NAMES = frozenset({"write_file", "edit_file", "replace_file", "patch_file", "str_replace", "apply_patch"})
TRACKED_ACTION_TOOL_NAMES = frozenset(
    {
        "present_files",
        "delegate_to_agent",
        "map_subagents",
        "send_message_to_subagent",
        "cancel_subagent",
        "handoff_to_agent",
        "dispatch_workspace_task",
    }
)
_VOLATILE_ID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
    r"|\b(?:sub|map|inbox):[0-9a-fA-F:-]{12,}\b"
)


class ModelOutputLimitExceeded(Exception):
    pass


class SDKAdapterContractError(RuntimeError):
    """pydantic_ai SDK 节点推进契约不兼容或缺少预期公开接口时抛出的可诊断错误。"""


class PreviewToolExecutionBlockedError(RuntimeError):
    """预览/回放/影子比对模式下严禁触发真实工具执行的硬拦截错误。"""


class StagnationAlertPause(Exception):
    """语义停滞二次触发时的受控挂起信号（保存检查点并转为 STAGNATION_ALERT 中断而非粗暴终止）。"""

    def __init__(self, payload: dict[str, Any]) -> None:
        super().__init__(str(payload.get("summary") or "检测到连续停滞，已安全挂起等待确认"))
        self.payload = payload


class StepDecisionKind(StrEnum):
    MODEL_REQUEST = "model_request"
    TOOL_REQUEST = "tool_request"
    WAIT = "wait"
    PROPOSE_COMPLETE = "propose_complete"
    TERMINAL = "terminal"


@dataclass(frozen=True, slots=True)
class StepBudget:
    """单步推进的剩余预算视图（控制模型请求数、单步时限与整体剩余超时）。"""

    remaining_requests: int | None = None
    remaining_timeout_seconds: float | None = None
    model_timeout_seconds: int | None = None
    step_deadline_monotonic: float | None = None

    def effective_model_timeout(self) -> float | None:
        candidates = [
            float(val)
            for val in (self.model_timeout_seconds, self.remaining_timeout_seconds)
            if val is not None and float(val) > 0
        ]
        return min(candidates) if candidates else None


@dataclass(frozen=True, slots=True)
class DriverStepInput:
    """传递给 AgentDriver 单步推进的显式输入契约。"""

    cursor: Mapping[str, Any]
    messages: tuple[ModelMessage, ...]
    allowed_tool_names: frozenset[str]
    budget: StepBudget
    resume_interrupt: tuple[Any, Mapping[str, Any]] | None = None
    preview_only: bool = False


@dataclass(slots=True)
class StepDecision:
    """AgentDriver 单步推进产出的强类型决策。"""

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
    error_type: str | None = None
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
    """判断工具是否需写入 yp_run_tool_action 副作用台账（写操作、手动/幂等恢复、或显式核心派发工具）。"""
    if is_control:
        return False
    if name in TRACKED_ACTION_TOOL_NAMES:
        return True
    if spec is None:
        return True
    return spec.effect == ToolEffect.WRITE or spec.recovery != RecoveryPolicy.SAFE


def consumes_root_action_budget(spec: Any, *, control_plane: bool) -> bool:
    """判断工具调用是否计入根任务总动作消耗预算（非控制面且 consumes_tool_budget=True，包含 READ+SAFE）。"""
    if control_plane:
        return False
    if spec is None:
        return True
    return bool(getattr(spec, "consumes_tool_budget", True))


def check_model_output(response: ModelResponse) -> None:
    details = response.provider_details or {}
    reason = details.get("finish_reason") or details.get("stop_reason") or details.get("stopReason") or response.finish_reason
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")


def cause_types(error: BaseException) -> list[str]:
    names, seen, cur = [], {id(error)}, error.__cause__ or error.__context__
    while cur is not None and id(cur) not in seen and len(names) < 5:
        seen.add(id(cur))
        names.append(type(cur).__name__[:80])
        cur = cur.__cause__ or cur.__context__
    return names


def strip_volatile_ids(text: str) -> str:
    return _VOLATILE_ID_RE.sub("<id>", text)


def stable_digest(value: Any) -> str:
    if isinstance(value, str):
        raw = value
    else:
        try:
            raw = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
        except Exception:
            raw = str(value)
    normalized = strip_volatile_ids(raw)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:24]


def normalize_error_signature(tool_name: str | None, content: Any) -> str:
    text = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False, sort_keys=True, default=str)
    compact = " ".join(strip_volatile_ids(text).strip().split())[:240]
    return f"{tool_name or 'tool'}:{stable_digest(compact)}"


def _is_failed_delegation_results(items: list[Any]) -> bool:
    """判定委派结果列表是否非空且没有任何一条进入 completed（全员 failed/cancelled/timed_out 等）。"""
    if not items:
        return False
    state_items = [item for item in items if isinstance(item, Mapping) and isinstance(item.get("state"), str)]
    if not state_items or len(state_items) != len(items):
        return False
    return not any(str(item.get("state")).strip().lower() == "completed" for item in state_items)


def _is_error_payload(parsed: Any) -> bool:
    if isinstance(parsed, Mapping):
        if parsed.get("ok") is False or parsed.get("is_error") is True or parsed.get("circuit_open") is True:
            return True
        if isinstance(parsed.get("error"), str) and parsed["error"].strip():
            return True
        results = parsed.get("results")
        if isinstance(results, list) and _is_failed_delegation_results(results):
            return True
    elif isinstance(parsed, list):
        if _is_failed_delegation_results(parsed):
            return True
    return False


def is_error_tool_return(part: ToolReturnPart) -> bool:
    if part.outcome in ("failed", "retried"):
        return True
    if isinstance(part.metadata, Mapping) and part.metadata.get("is_error"):
        return True
    content = part.content
    if isinstance(content, (Mapping, list)):
        if _is_error_payload(content):
            return True
    elif isinstance(content, str):
        stripped = content.strip()
        if stripped.startswith(("Error:", "ERROR:", "工具执行失败", "[工具执行失败")):
            return True
        if len(stripped) <= 65536 and stripped[:1] in ("{", "["):
            with suppress(ValueError, TypeError):
                parsed = json.loads(stripped)
                if _is_error_payload(parsed):
                    return True
    return False


def is_edit_tool(tool_name: str) -> bool:
    return tool_name in EDIT_TOOL_NAMES or tool_name.endswith(("_write", "_edit", "_patch"))


def extract_edit_target(args: Mapping[str, Any]) -> str | None:
    for key in ("path", "file_path", "target_path", "filename", "file"):
        val = args.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def extract_root_budget_rejection_status(part: ToolReturnPart) -> str | None:
    """识别工具返回中的 root_budget_exceeded 拒绝载荷，返回 'exhausted' / 'temporarily_reserved' 或 None。"""
    payload: Any = part.content
    if isinstance(payload, str):
        stripped = payload.strip()
        if "root_budget_exceeded" not in stripped:
            return None
        if len(stripped) <= 65536 and stripped[:1] == "{":
            with suppress(ValueError, TypeError):
                payload = json.loads(stripped)
        else:
            return "exhausted"
    if isinstance(payload, Mapping) and payload.get("error") == "root_budget_exceeded":
        status = str(payload.get("budget_status") or "").strip()
        if status in ("exhausted", "temporarily_reserved"):
            return status
        return "temporarily_reserved" if payload.get("retryable") is True else "exhausted"
    return None


def ensure_liveness_state(state: HarnessState) -> dict[str, Any]:
    live = state.liveness_state
    live.setdefault("seen_result_hashes", [])
    live.setdefault("last_plan_digest", None)
    live.setdefault("consecutive_error_sig", None)
    live.setdefault("consecutive_error_count", 0)
    live.setdefault("recent_edits", {})
    live.setdefault("oscillation_hits", 0)
    live.setdefault("no_progress_steps", 0)
    live.setdefault("window_tokens", 0)
    live.setdefault("last_recorded_tokens", 0)
    live.setdefault("last_progress_step", 0)
    live.setdefault("stagnation_strikes", 0)
    live.setdefault("recent_tools", [])
    live.setdefault("budget_exhausted_rejections", 0)
    live.setdefault("root_action_budget_halted", False)
    live.setdefault("succeeded_tool_returns", 0)
    return live


def format_inbox_event_content(item: Mapping[str, Any]) -> str:
    source_kind = str(item.get("source_kind") or "inbox_event")
    if isinstance(item.get("content"), str) and item["content"].strip():
        return f"[运行期收件箱直投（{source_kind}）]\n{item['content'].strip()}"
    if isinstance(item.get("summary"), str) and item["summary"].strip():
        return f"[运行期收件箱直投（{source_kind}）]\n{item['summary'].strip()}"
    payload = item.get("payload")
    body = json.dumps(payload if payload is not None else dict(item), ensure_ascii=False, default=str)
    return f"[运行期收件箱直投（{source_kind}）]\n{body}"


def workspace_file_key(call: ToolCallPart) -> str | None:
    """为原生 DeduplicateFileReads 生成稳定文件读取键（区分不同行号切片，避免误清有效片段）。"""
    if call.tool_name == "read_file":
        args = call.args_as_dict()
        path = args.get("path")
        if isinstance(path, str) and path.strip():
            return f"read_file:{path.strip()}:{args.get('offset')}:{args.get('limit')}"
    elif call.tool_name == "read_skill_file":
        args = call.args_as_dict()
        skill, path = args.get("skill"), args.get("path")
        if isinstance(skill, str) and isinstance(path, str) and skill.strip() and path.strip():
            offset = args.get("offset") or 0
            return f"read_skill_file:{skill.strip()}:{path.strip()}:{offset}"
    return None


@dataclass(frozen=True, slots=True)
class DecisionPolicy:
    """纯推理策略封装：统一管理完成守卫重试上限、剩余步数预算与停滞判据（零 DB / 零模型依赖）。"""

    max_completion_guard_retries: int = 1
    window_steps: int = 4
    strike2_window_steps: int = 3
    error_collision_threshold: int = 3
    strike2_error_threshold: int = 2
    oscillation_threshold: int = 2
    strike2_oscillation_threshold: int = 1
    min_window_tokens: int = 200

    def can_retry_completion_guard(self, state: HarnessState) -> bool:
        return int(state.completion_guard_retries) < int(self.max_completion_guard_retries)

    def remaining_request_budget(self, *, request_limit: int | None, model_calls_used: int) -> int | None:
        if request_limit is None:
            return None
        return max(1, int(request_limit) - max(0, int(model_calls_used)))

    def evaluate_stagnation_trigger(
        self,
        *,
        strikes: int,
        consecutive_error_count: int,
        consecutive_error_sig: str | None,
        oscillating_target: str | None,
        oscillation_hits: int,
        no_progress_steps: int,
        window_tokens: int,
    ) -> tuple[str | None, str]:
        err_limit = self.strike2_error_threshold if strikes >= 1 else self.error_collision_threshold
        osc_limit = self.strike2_oscillation_threshold if strikes >= 1 else self.oscillation_threshold
        win_limit = self.strike2_window_steps if strikes >= 1 else self.window_steps
        if consecutive_error_count >= err_limit:
            return (
                "repeated_error_collision",
                f"同类错误连续碰撞 {consecutive_error_count} 次（signature={consecutive_error_sig}）",
            )
        if oscillating_target is not None and oscillation_hits >= osc_limit:
            return (
                "oscillating_edits",
                f"检测到对目标 {oscillating_target} 的反复振荡回改（hits={oscillation_hits}）",
            )
        if no_progress_steps >= win_limit:
            if window_tokens == 0 or window_tokens >= self.min_window_tokens or no_progress_steps >= win_limit + 2:
                return (
                    "zero_progress_window",
                    f"连续 {no_progress_steps} 步未产生新增有效进展（滑窗消耗 {window_tokens} tokens）",
                )
        return None, ""


DEFAULT_DECISION_POLICY = DecisionPolicy()


async def evaluate_completion_guard_step(
    state: HarnessState,
    completion_guard: Callable[[], Awaitable[str | None]] | None,
    *,
    policy: DecisionPolicy = DEFAULT_DECISION_POLICY,
) -> str | None:
    """完成守卫唯一判定入口：供主循环 wrap_output_process 与故障转移后候选输出核验共享，杜绝双实现漂移。"""
    if completion_guard is None or not policy.can_retry_completion_guard(state):
        return None
    state.completion_guard_retries += 1
    return await completion_guard()
