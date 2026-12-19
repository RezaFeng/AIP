import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from enum import StrEnum
import hashlib
import json
import random
import re
import time
from typing import Any

from loguru import logger
from pydantic_ai import (
    Agent,
    AgentRetries,
    CallToolsNode,
    DeferredToolRequests,
    DeferredToolResults,
    ModelRequestNode,
    ModelRetry,
    RunContext as AgentRunContext,
    ToolApproved,
    ToolDenied,
    UsageLimits,
)
from pydantic_ai.run import AgentRun as PydanticAIAgentRun
from pydantic_ai.capabilities import (
    AbstractCapability,
    CompactionRequest,
    CompactionResult,
    CompactionThreshold,
    OutputContext,
    ToolSearch,
    WrapOutputProcessHandler,
    WrapToolExecuteHandler,
)
from pydantic_ai.exceptions import ApprovalRequired, RetryModelRequest, UsageLimitExceeded
from pydantic_ai.messages import (
    CompactionPart,
    ModelMessage,
    ModelRequest,
    ModelResponse,
    RetryFeedbackPart,
    SystemPromptPart,
    ToolCallPart,
    ToolReturn,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestContext, ModelRequestParameters, StreamedResponse
from pydantic_ai.models.wrapper import WrapperModel
from pydantic_ai.settings import ModelSettings
from pydantic_ai.tools import ToolDefinition
from pydantic_ai_harness import (
    ClampOversizedMessages,
    DeduplicateFileReads,
    DetectLoops,
    SummarizingCompaction,
)
from pydantic_ai_harness.compaction import (
    ClearToolResults,
    CompactOnRequest,
    FallbackCompaction,
    InContextCompaction,
    SlidingWindowCompaction,
    TieredCompaction,
    estimate_context_tokens,
)
from pydantic_ai_harness.detect_loops import DetectedLoop, LoopDetectedError
from pydantic_ai_harness.wrap_up_at_limits import WrapUpAtLimits
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context_budget import (
    ContextAssemblyReport,
    ContextFragment,
    ContextLayer,
    ContextVisibilityScope,
)
from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.model import ModelOutputLimitReason
from app.core.enums.run import InterruptKind, RunExecutionPhase, ToolActionState
from app.core.enums.tool import RecoveryPolicy, ToolApprovalMode, ToolEffect, ToolKind
from app.core.security import ExecutionPrincipal, build_execution_principal_from_run
from app.core.settings import AppSettings
from app.core.telemetry import run_trace_context
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.harness.context import (
    CursorPhase,
    HarnessState as HarnessState,
    ModelExecutionTimeout,
    ModelProviderTimeout,
    RuntimeRunConfig as RuntimeRunConfig,
    StepCursor,
    assemble_model_request_context,
    fork_checkpoint_state as fork_checkpoint_state,
    load_latest_thread_snapshot as load_latest_thread_snapshot,
    load_snapshot_messages as load_snapshot_messages,
    prepare_serialized_messages,
    sanitize_messages_for_model,
    save_step_snapshot as save_step_snapshot,
    serialize_messages as serialize_messages,
)
from app.services.harness.prompts import build_system_prompt
from app.services.providers.dialects import ModelRetryWindowExpired, classify_model_failure
from app.services.providers.gateway import MODEL_RETRY_WINDOW_SECONDS, model_retry_hint
from app.services.runs.hooks import (
    RunSourceRecord,
    iter_run_inbox_ack_providers,
    iter_run_inbox_delivery_providers,
    iter_run_source_extraction_listeners,
    iter_wire_request_enrichers,
)
from app.services.runs.interrupts import build_native_ask_user_result
from app.services.runs.lifecycle import (
    AttemptRef,
    RunConflictError,
    commit_run_step,
    flush_post_commit_signals,
    peek_run_steering,
    pop_post_commit_signals,
    record_run_usage,
    release_root_model_call,
    reserve_root_model_call,
    set_run_execution_phase,
    settle_root_model_usage,
)
from app.services.runs.streaming.ag_ui import AGUIEventBridge
from app.services.runs.tool_actions import (
    PlannedToolActionInput,
    apply_action_approval_decision,
    build_reconciliation_action_item,
    list_run_unresolved_actions,
    prepare_planned_tool_actions,
)
from app.services.tools.approval import (
    ApprovedActionEvidence,
    allowed_session_tools,
    approval_preview,
    build_action_binding_payload,
    canonicalize_tool_arguments,
    is_automation_auto_approved,
)
from app.services.tools.assembly import make_cjk_tool_search
from app.services.tools.call_runner import run_governed_tool_call
from app.services.tools.registry import ControlStateContext, ResolvedToolset, format_deferred_resume_result, resolve_run_access_tier

_REJECTED_TOOL_MESSAGE = "用户已拒绝该操作；该工具未执行，请根据已完成的结果继续或向用户说明。"
_DENY_UNAPPROVED_MESSAGE = (
    "当前自动化配置为严格无人工审批模式（deny_unapproved），未预先授予常驻放行权限的写操作已自动拦截；请勿重试该写操作，直接基于已有只读信息汇总结果。"
)
_IN_RESPONSE_LOOP_PATTERNS = frozenset({"repeated_thinking", "repeated_stream_text", "repeated_tool_args", "repeated_parallel_call"})
_CLAMP_MAX_PART_TOKENS = 50_000


_COMPACT_CONTEXT_TOOL_NAME = "compact_context"
_PLAN_TOOL_NAMES = frozenset({"write_plan", "update_plan", "manage_plan"})
_EDIT_TOOL_NAMES = frozenset({"write_file", "edit_file", "replace_file", "patch_file", "str_replace", "apply_patch"})
_TRACKED_ACTION_TOOL_NAMES = frozenset(
    {
        "present_files",
        "delegate_to_agent",
        "map_subagents",
        "handoff_to_agent",
        "dispatch_workspace_task",
    }
)


def _is_tracked_side_effect_tool(name: str, spec: Any, *, is_control: bool) -> bool:
    """判定工具调用是否属于须写入操作台账（yp_run_tool_action）的有副作用/外部派发操作。"""
    if is_control:
        return False
    if name in _TRACKED_ACTION_TOOL_NAMES:
        return True
    if spec is None:
        return True
    return spec.effect == ToolEffect.WRITE or spec.recovery != RecoveryPolicy.SAFE
_MAX_SEEN_RESULT_HASHES = 512
_MAX_RECENT_EDITS_PER_TARGET = 8
_MAX_RECENT_TOOLS = 12


async def _sync_execution_phase(deps: "HarnessDeps", phase: RunExecutionPhase) -> None:
    """持有有效租约时轻量同步运行细粒度执行阶段，重复阶段短路且异常不阻断主循环。"""
    normalized = phase.value
    if not deps.attempt.token or deps.current_execution_phase == normalized:
        return
    with suppress(Exception):
        async with deps.sessions.begin() as db:
            updated = await set_run_execution_phase(db, deps.attempt.run_id, deps.attempt, phase)
            signals = pop_post_commit_signals(db)
        if updated:
            deps.current_execution_phase = normalized
            if signals:
                await flush_post_commit_signals(deps.sessions, signals, redis_enabled=deps.settings.run.redis_enabled)


_COLLAPSED_ATTACHMENT_MARKER = "[历史附件正文已折叠]"
_ATTACHMENT_COMPACTION_NOTE = "Earlier uploaded attachment contents were collapsed to file references to save context."


def _collapse_attachment_part_content(content: str) -> str:
    entries: list[str] = []
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line.startswith('{"artifact_id"'):
            continue
        with suppress(Exception):
            obj = json.loads(line)
            if isinstance(obj, dict):
                filename = str(obj.get("filename") or "附件")
                sandbox_path = str(obj.get("sandbox_path") or f"/input/{filename}")
                entries.append(f"- {filename} (sandbox_path: {sandbox_path})")
    if entries:
        return "\n".join(
            [
                "<environment_context>",
                f"{_COLLAPSED_ATTACHMENT_MARKER} 原文件保留在沙箱只读目录，如需复查请按路径读取：",
                *entries,
                "</environment_context>",
            ]
        )
    return "\n".join(
        [
            "<environment_context>",
            f"{_COLLAPSED_ATTACHMENT_MARKER} 历史轮次上传的附件正文已折叠，如需复查请通过工作区 /input 目录读取。",
            "</environment_context>",
        ]
    )


@dataclass
class _CollapseStaleAttachments(AbstractCapability[Any]):
    """零成本折叠历史轮次上传附件正文为 /input 路径存根，保留用户原始提问且不触碰当前轮附件。"""

    strategy_id = "collapse_stale_attachments"
    min_reclaim_chars: int = 2_000

    async def compact_history(self, ctx: AgentRunContext[Any], request: CompactionRequest) -> CompactionResult | None:
        del ctx
        messages = list(request.messages)
        latest: tuple[int, CompactionPart] | None = None
        for idx in range(len(messages) - 1, -1, -1):
            msg = messages[idx]
            for part in reversed(msg.parts):
                if isinstance(part, CompactionPart):
                    if isinstance(msg, ModelResponse):
                        return None
                    latest = (idx, part)
                    break
            if latest is not None:
                break

        last_user_turn_idx: int | None = None
        for idx in range(len(messages) - 1, -1, -1):
            msg = messages[idx]
            if not isinstance(msg, ModelRequest):
                continue
            meta = msg.metadata if isinstance(msg.metadata, Mapping) else {}
            if meta.get("is_steering") or meta.get("is_inbox_event"):
                continue
            if any(isinstance(p, UserPromptPart) for p in msg.parts):
                last_user_turn_idx = idx
                break
        if last_user_turn_idx is None:
            return None

        current_turn_start = last_user_turn_idx
        while current_turn_start > 0 and isinstance(messages[current_turn_start - 1], ModelRequest):
            current_turn_start -= 1

        start = 0 if latest is None else latest[0]
        rebuilt = list(messages)
        reclaimed_chars = 0
        for idx in range(start, current_turn_start):
            msg = rebuilt[idx]
            if not isinstance(msg, ModelRequest):
                continue
            new_parts = list(msg.parts)
            changed = False
            for part_idx, part in enumerate(new_parts):
                if (
                    isinstance(part, UserPromptPart)
                    and isinstance(part.content, str)
                    and part.content.startswith("<environment_context>")
                    and '"source_type": "uploaded_attachment"' in part.content
                    and _COLLAPSED_ATTACHMENT_MARKER not in part.content
                ):
                    stub = _collapse_attachment_part_content(part.content)
                    if len(stub) < len(part.content):
                        reclaimed_chars += len(part.content) - len(stub)
                        new_parts[part_idx] = replace(part, content=stub)
                        changed = True
            if changed:
                rebuilt[idx] = replace(msg, parts=new_parts)

        if reclaimed_chars < self.min_reclaim_chars:
            return None

        if latest is not None:
            idx, prev_part = latest
            holder = rebuilt[idx]
            assert isinstance(holder, ModelRequest)
            prev_text = prev_part.content or ""
            note = (
                prev_text
                if _ATTACHMENT_COMPACTION_NOTE in prev_text
                else (f"{prev_text}\n\n{_ATTACHMENT_COMPACTION_NOTE}" if prev_text else _ATTACHMENT_COMPACTION_NOTE)
            )
            compaction_part = replace(prev_part, content=note)
            rebuilt[idx] = replace(holder, parts=[compaction_part if p is prev_part else p for p in holder.parts])
            compacted = rebuilt
        else:
            compaction_part = CompactionPart(content=_ATTACHMENT_COMPACTION_NOTE, kind="truncation")
            if rebuilt and isinstance(rebuilt[0], ModelRequest):
                first = rebuilt[0]
                standing = [p for p in first.parts if isinstance(p, SystemPromptPart)]
                non_standing = [p for p in first.parts if not isinstance(p, SystemPromptPart)]
                if standing and non_standing:
                    compacted = [
                        ModelRequest(parts=[*standing, compaction_part]),
                        replace(first, parts=non_standing),
                        *rebuilt[1:],
                    ]
                elif standing:
                    compacted = [replace(first, parts=[*standing, compaction_part]), *rebuilt[1:]]
                else:
                    compacted = [ModelRequest(parts=[compaction_part]), *rebuilt]
            else:
                compacted = [ModelRequest(parts=[compaction_part]), *rebuilt]

        return CompactionResult(messages=compacted, part=compaction_part, handler=self.strategy_id)


@dataclass
class _AdaptiveTieredCompaction(TieredCompaction[Any]):
    """自适应分级压缩：常规阈值沿用目标水位；真实 context_overflow 时按溢出请求实测 token 的 55% 作为安全压缩目标。"""

    _last_noop_message_count: int | None = field(default=None, init=False, repr=False)

    def _target(self, request: CompactionRequest) -> int:
        base_target = super()._target(request)
        if request.reason == "context_overflow":
            baseline = estimate_context_tokens(
                request.messages,
                self.tokenizer,
                model_request_parameters=request.conversation_request.parameters,
            )
            return max(4_000, min(base_target, int(baseline * 0.55)))
        return base_target

    async def compact_history(self, ctx: AgentRunContext[Any], request: CompactionRequest) -> CompactionResult | None:
        if request.reason == "threshold" and self._last_noop_message_count is not None and len(request.messages) <= self._last_noop_message_count + 1:
            return None
        if isinstance(ctx.deps, HarnessDeps):
            await _sync_execution_phase(ctx.deps, RunExecutionPhase.COMPACTING)
        result = await super().compact_history(ctx, request)
        if result is None and request.reason == "threshold":
            self._last_noop_message_count = len(request.messages)
        elif result is not None:
            self._last_noop_message_count = None
        return result


class StagnationAlertPause(Exception):
    """语义停滞二次触发时的受控挂起信号（保存检查点并转为 STAGNATION_ALERT 中断而非粗暴终止）。"""

    def __init__(self, payload: dict[str, Any]) -> None:
        super().__init__(str(payload.get("summary") or "检测到连续停滞，已安全挂起等待确认"))
        self.payload = payload


_VOLATILE_ID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
    r"|\b(?:sub|map|inbox):[0-9a-fA-F:-]{12,}\b"
)


def _strip_volatile_ids(text: str) -> str:
    return _VOLATILE_ID_RE.sub("<id>", text)


def _stable_digest(value: Any) -> str:
    if isinstance(value, str):
        raw = value
    else:
        try:
            raw = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
        except Exception:
            raw = str(value)
    normalized = _strip_volatile_ids(raw)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:24]


def _normalize_error_signature(tool_name: str | None, content: Any) -> str:
    text = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False, sort_keys=True, default=str)
    compact = " ".join(_strip_volatile_ids(text).strip().split())[:240]
    return f"{tool_name or 'tool'}:{_stable_digest(compact)}"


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


def _is_error_tool_return(part: ToolReturnPart) -> bool:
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


def _is_edit_tool(tool_name: str) -> bool:
    return tool_name in _EDIT_TOOL_NAMES or tool_name.endswith(("_write", "_edit", "_patch"))


def _extract_edit_target(args: Mapping[str, Any]) -> str | None:
    for key in ("path", "file_path", "target_path", "filename", "file"):
        val = args.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def _ensure_liveness_state(state: HarnessState) -> dict[str, Any]:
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
    return live


def _format_inbox_event_content(item: Mapping[str, Any]) -> str:
    source_kind = str(item.get("source_kind") or "inbox_event")
    if isinstance(item.get("content"), str) and item["content"].strip():
        return f"[运行期收件箱直投（{source_kind}）]\n{item['content'].strip()}"
    if isinstance(item.get("summary"), str) and item["summary"].strip():
        return f"[运行期收件箱直投（{source_kind}）]\n{item['summary'].strip()}"
    payload = item.get("payload")
    body = json.dumps(payload if payload is not None else dict(item), ensure_ascii=False, default=str)
    return f"[运行期收件箱直投（{source_kind}）]\n{body}"


class SemanticLivenessCapability(AbstractCapability["HarnessDeps"]):
    """语义停滞与活性检测：维护滑动进展指纹，首犯结构化自省换路，再犯受控挂起为 STAGNATION_ALERT。"""

    def __init__(
        self,
        *,
        window_steps: int = 4,
        strike2_window_steps: int = 3,
        error_collision_threshold: int = 3,
        strike2_error_threshold: int = 2,
        oscillation_threshold: int = 2,
        strike2_oscillation_threshold: int = 1,
        min_window_tokens: int = 200,
    ) -> None:
        self._window_steps = max(2, window_steps)
        self._strike2_window_steps = max(2, strike2_window_steps)
        self._error_threshold = max(2, error_collision_threshold)
        self._strike2_error_threshold = max(1, strike2_error_threshold)
        self._oscillation_threshold = max(1, oscillation_threshold)
        self._strike2_oscillation_threshold = max(1, strike2_oscillation_threshold)
        self._min_window_tokens = max(0, min_window_tokens)

    async def before_model_request(
        self,
        ctx: AgentRunContext["HarnessDeps"],
        request_context: ModelRequestContext,
    ) -> ModelRequestContext:
        messages = request_context.messages
        if not messages:
            return request_context
        last_resp_idx = next((i for i in range(len(messages) - 1, -1, -1) if isinstance(messages[i], ModelResponse)), -1)
        if last_resp_idx < 0:
            return request_context
        trailing_reqs = [m for m in messages[last_resp_idx + 1 :] if isinstance(m, ModelRequest)]
        if not trailing_reqs:
            return request_context
        tool_returns = [p for req in trailing_reqs for p in req.parts if isinstance(p, ToolReturnPart)]
        retry_parts = [p for req in trailing_reqs for p in req.parts if isinstance(p, RetryFeedbackPart)]
        if not tool_returns and not retry_parts:
            return request_context

        deps = ctx.deps
        live = _ensure_liveness_state(deps.state)
        prev_resp = messages[last_resp_idx]
        assert isinstance(prev_resp, ModelResponse)
        calls_by_id: dict[str, ToolCallPart] = {tc.tool_call_id: tc for tc in prev_resp.tool_calls if tc.tool_call_id}

        seen_hashes: list[str] = list(live.get("seen_result_hashes") or ())
        seen_set = set(seen_hashes)
        recent_edits: dict[str, list[str]] = {str(k): list(v) for k, v in (live.get("recent_edits") or {}).items() if isinstance(v, list)}
        recent_tools: list[str] = list(live.get("recent_tools") or ())

        step_progress = False
        oscillating_target: str | None = None
        step_error_sigs: list[str] = []

        for rp in retry_parts:
            recent_tools.append("model_retry")
            step_error_sigs.append(_normalize_error_signature("model_retry", rp.content))

        for part in tool_returns:
            recent_tools.append(part.tool_name)
            call = calls_by_id.get(part.tool_call_id)
            call_args = call.args_as_dict() if call is not None else {}

            if _is_error_tool_return(part):
                step_error_sigs.append(_normalize_error_signature(part.tool_name, part.content))
                continue

            if part.tool_name in _PLAN_TOOL_NAMES:
                plan_digest = _stable_digest({"args": call_args, "content": part.content})
                if plan_digest != live.get("last_plan_digest"):
                    live["last_plan_digest"] = plan_digest
                    step_progress = True

            is_oscillating_call = False
            if _is_edit_tool(part.tool_name):
                target = _extract_edit_target(call_args)
                if target is not None:
                    edit_digest = _stable_digest(call_args)
                    history = recent_edits.setdefault(target, [])
                    if edit_digest in history:
                        is_oscillating_call = True
                        oscillating_target = target
                    else:
                        history.append(edit_digest)
                        if len(history) > _MAX_RECENT_EDITS_PER_TARGET:
                            del history[: len(history) - _MAX_RECENT_EDITS_PER_TARGET]
                        step_progress = True

            ret_digest = _stable_digest({"tool": part.tool_name, "content": part.content})
            if not is_oscillating_call and ret_digest not in seen_set:
                seen_set.add(ret_digest)
                seen_hashes.append(ret_digest)
                if len(seen_hashes) > _MAX_SEEN_RESULT_HASHES:
                    removed = seen_hashes[: len(seen_hashes) - _MAX_SEEN_RESULT_HASHES]
                    del seen_hashes[: len(seen_hashes) - _MAX_SEEN_RESULT_HASHES]
                    seen_set.difference_update(removed)
                step_progress = True

        if len(recent_tools) > _MAX_RECENT_TOOLS:
            recent_tools = recent_tools[-_MAX_RECENT_TOOLS:]
        live["seen_result_hashes"] = seen_hashes
        live["recent_edits"] = recent_edits
        live["recent_tools"] = recent_tools

        cur_tokens = int(getattr(ctx.usage, "total_tokens", 0) or 0)
        prev_tokens = int(live.get("last_recorded_tokens") or 0)
        token_delta = max(0, cur_tokens - prev_tokens)
        live["last_recorded_tokens"] = cur_tokens

        if step_error_sigs:
            dominant_sig = step_error_sigs[0]
            if dominant_sig == live.get("consecutive_error_sig"):
                live["consecutive_error_count"] = int(live.get("consecutive_error_count") or 0) + 1
            else:
                live["consecutive_error_sig"] = dominant_sig
                live["consecutive_error_count"] = 1
        elif step_progress and oscillating_target is None:
            live["consecutive_error_sig"] = None
            live["consecutive_error_count"] = 0

        if oscillating_target is not None:
            live["oscillation_hits"] = int(live.get("oscillation_hits") or 0) + 1

        if step_progress and oscillating_target is None and not step_error_sigs:
            live["no_progress_steps"] = 0
            live["window_tokens"] = 0
            live["oscillation_hits"] = 0
            live["last_progress_step"] = deps.current_model_step
            live["stagnation_strikes"] = 0
            return request_context

        live["no_progress_steps"] = int(live.get("no_progress_steps") or 0) + 1
        live["window_tokens"] = int(live.get("window_tokens") or 0) + token_delta

        strikes = int(live.get("stagnation_strikes") or 0)
        err_limit = self._strike2_error_threshold if strikes >= 1 else self._error_threshold
        osc_limit = self._strike2_oscillation_threshold if strikes >= 1 else self._oscillation_threshold
        win_limit = self._strike2_window_steps if strikes >= 1 else self._window_steps

        reason: str | None = None
        summary = ""
        if int(live["consecutive_error_count"]) >= err_limit:
            reason = "repeated_error_collision"
            summary = f"同类错误连续碰撞 {live['consecutive_error_count']} 次（signature={live['consecutive_error_sig']}）"
        elif oscillating_target is not None and int(live["oscillation_hits"]) >= osc_limit:
            reason = "oscillating_edits"
            summary = f"检测到对目标 {oscillating_target} 的反复振荡回改（hits={live['oscillation_hits']}）"
        elif int(live["no_progress_steps"]) >= win_limit:
            win_tokens = int(live["window_tokens"])
            if win_tokens == 0 or win_tokens >= self._min_window_tokens or int(live["no_progress_steps"]) >= win_limit + 2:
                reason = "zero_progress_window"
                summary = f"连续 {live['no_progress_steps']} 步未产生新增有效进展（滑窗消耗 {win_tokens} tokens）"

        if reason is None:
            return request_context

        strikes += 1
        live["stagnation_strikes"] = strikes
        diagnostics = {
            "reason": reason,
            "strikes": strikes,
            "no_progress_steps": int(live["no_progress_steps"]),
            "window_tokens": int(live["window_tokens"]),
            "last_progress_step": int(live["last_progress_step"]),
            "consecutive_error_sig": live.get("consecutive_error_sig"),
            "consecutive_error_count": int(live["consecutive_error_count"]),
            "oscillating_target": oscillating_target,
            "recent_tools": list(recent_tools[-6:]),
        }

        if strikes == 1:
            live["no_progress_steps"] = 0
            live["consecutive_error_count"] = 0
            live["oscillation_hits"] = 0
            live["window_tokens"] = 0
            ctx.enqueue(
                UserPromptPart(
                    content=(
                        f"[系统停滞自省与换路提示] 检测到当前任务陷入停滞：{summary}。\n"
                        "请立即停止重复当前路径，并按以下结构自省后调整策略：\n"
                        "1. 列出已确认的客观事实与当前受阻根因；\n"
                        "2. 提出与前几步明显不同的新排查/实现路径，或拆解更小的可验证子步骤；\n"
                        "3. 若缺少外部权限、输入信息或人工决策，请直接向用户说明受阻点并请求确认。"
                    )
                )
            )
            return request_context

        raise StagnationAlertPause(
            {
                "code": reason,
                "reason": reason,
                "summary": summary,
                "diagnostics": diagnostics,
                "suggested_prompts": [
                    "换一种实现路径，避免重复调用失败命令",
                    "先总结当前卡点并向我确认下一步",
                    "缩小修改范围，分步验证",
                ],
            }
        )


class ModelOutputLimitExceeded(Exception):
    pass


class SDKAdapterContractError(RuntimeError):
    """pydantic_ai SDK 节点推进契约不兼容或缺少预期公开接口时抛出的可诊断错误。"""


class PreviewToolExecutionBlockedError(RuntimeError):
    """预览/回放/影子比对模式下严禁触发真实工具执行的硬拦截错误。"""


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
    resume_interrupt: tuple[RunInterrupt, Mapping[str, Any]] | None = None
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
    planned_actions: list[PlannedToolActionInput] = field(default_factory=list)
    acked_steer_ids: list[str] = field(default_factory=list)
    acked_steer_items: list[dict[str, Any]] = field(default_factory=list)
    acked_inbox_ids: list[str] = field(default_factory=list)
    paused_interrupt: dict[str, Any] | None = None
    yielded_for_drain: bool = False
    usage: Any = None
    error_type: str | None = None
    reset_stream_preview: bool = False


def verify_pydantic_ai_driver_contract() -> None:
    """校验当前固定版本 pydantic_ai 的公开图节点驱动契约，缺失即返回可诊断错误。"""
    missing: list[str] = []
    for owner, attr in (
        (Agent, "iter"),
        (Agent, "is_model_request_node"),
        (Agent, "is_call_tools_node"),
        (Agent, "is_end_node"),
        (PydanticAIAgentRun, "next"),
        (PydanticAIAgentRun, "next_node"),
        (ModelRequestNode, "stream"),
        (CallToolsNode, "stream"),
    ):
        if not hasattr(owner, attr):
            missing.append(f"{owner.__name__}.{attr}")
    if missing:
        raise SDKAdapterContractError(f"pydantic_ai SDK 驱动契约缺失必要公开成员: {', '.join(missing)}")


async def resolve_sdk_next_node(agent_run: Any, node: Any) -> Any:
    """SDK 节点推进唯一适配入口：使用公开 AgentRun.next(node)，缺失即返回可诊断错误，禁止从拼接文本猜测下一步。"""
    next_fn = getattr(agent_run, "next", None)
    if callable(next_fn):
        return await next_fn(node)
    raise SDKAdapterContractError(
        f"pydantic_ai SDK 适配器缺少公开推进接口 AgentRun.next (agent_run={type(agent_run).__name__}, node={type(node).__name__})"
    )


def _order_tool_return_parts(request: ModelRequest, planned_calls: Sequence[ToolCallPart]) -> ModelRequest:
    """确保混合工具批次的 ToolReturnPart 严格保持原模型计划次序，保留非 ToolReturnPart 相对顺序。"""
    if len(planned_calls) <= 1:
        return request
    order_index = {tc.tool_call_id: idx for idx, tc in enumerate(planned_calls)}
    tool_return_slots: list[tuple[int, ToolReturnPart]] = []
    other_parts: list[Any] = []
    for part in request.parts:
        if isinstance(part, ToolReturnPart) and part.tool_call_id in order_index:
            tool_return_slots.append((order_index[part.tool_call_id], part))
        else:
            other_parts.append(part)
    if len(tool_return_slots) <= 1:
        return request
    sorted_returns = [part for _, part in sorted(tool_return_slots, key=lambda item: item[0])]
    if [p for p in request.parts if isinstance(p, ToolReturnPart) and p.tool_call_id in order_index] == sorted_returns:
        return request
    return replace(request, parts=[*sorted_returns, *other_parts])


@dataclass(slots=True)
class LoopOutcome:
    checkpoint_id: str | None
    messages: list[ModelMessage]
    state: HarnessState
    step_index: int
    paused_interrupt: dict[str, Any] | None = None
    yielded_for_drain: bool = False


def check_model_output(response: ModelResponse) -> None:
    details = response.provider_details or {}
    reason = details.get("finish_reason") or details.get("stop_reason") or details.get("stopReason") or response.finish_reason
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")


def _cause_types(error: BaseException) -> list[str]:
    names, seen, cur = [], {id(error)}, error.__cause__ or error.__context__
    while cur is not None and id(cur) not in seen and len(names) < 5:
        seen.add(id(cur))
        names.append(type(cur).__name__[:80])
        cur = cur.__cause__ or cur.__context__
    return names


def _coalesce_request_metadata(messages: Sequence[ModelMessage]) -> list[ModelMessage]:
    merged: list[ModelMessage] = []
    for msg in messages:
        if isinstance(msg, ModelRequest) and merged and isinstance(merged[-1], ModelRequest):
            prev = merged[-1]
            combined = {**(prev.metadata if isinstance(prev.metadata, dict) else {}), **(msg.metadata if isinstance(msg.metadata, dict) else {})}
            merged[-1] = replace(prev, parts=[*prev.parts, *msg.parts], metadata=combined or None)
        else:
            merged.append(msg)
    return merged


def _build_approval_actions(calls: Sequence[ToolCallPart], *, deps: "HarnessDeps") -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []
    tool_specs = deps.resolved_toolset.tool_specs
    tool_aliases = deps.resolved_toolset.aliases
    assert deps.principal is not None
    principal = deps.principal
    for call in calls:
        raw_args = call.args_as_dict()
        normalized_args, _, _ = canonicalize_tool_arguments(raw_args)
        canonical_name = tool_aliases.get(call.tool_name, call.tool_name)
        spec = tool_specs.get(canonical_name) or tool_specs.get(call.tool_name)
        action: dict[str, Any] = {
            "name": canonical_name,
            "call_id": call.tool_call_id,
            "binding": build_action_binding_payload(
                spec,
                principal=principal,
                args=normalized_args,
                tool_name=canonical_name,
            ),
        }
        if tracked_action_id := deps.current_step_action_ids.get(call.tool_call_id):
            action["action_id"] = tracked_action_id
        if spec is not None:
            if spec.display_name:
                action["display_name"] = spec.display_name
            action["call_kind"] = spec.call_kind.value
            if spec.binding.resource_id is not None:
                action["resource_id"] = spec.binding.resource_id
            if spec.search_metadata is not None:
                if spec.search_metadata.connection_id is not None:
                    action["connection_id"] = spec.search_metadata.connection_id
                if spec.search_metadata.remote_name:
                    action["remote_name"] = spec.search_metadata.remote_name
        if preview := approval_preview(normalized_args, tool_name=canonical_name):
            action["preview"] = preview
        actions.append(action)
    if not actions:
        raise ValueError("审批中断没有待审核动作")
    return actions


def _workspace_file_key(call: ToolCallPart) -> str | None:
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


def _make_loop_capability() -> DetectLoops[Any]:
    """原生 DetectLoops：首次检测到死循环时温和纠偏，二次持续停滞抛出 LoopDetectedError 终止运行。"""
    strikes = 0

    def _on_loop(ctx: AgentRunContext[Any], loop: DetectedLoop) -> None:
        nonlocal strikes
        strikes += 1
        if strikes >= 2:
            raise LoopDetectedError(loop)
        if loop.pattern in _IN_RESPONSE_LOOP_PATTERNS:
            raise ModelRetry(f"[系统防死循环提醒] {loop.message}")
        ctx.enqueue(UserPromptPart(content=(f"[系统防死循环提醒] {loop.message} 请立即停止重复相同调用，更换思路、排查路径或直接汇总已确认事实与受阻原因。")))

    return DetectLoops(
        window=10,
        repeated_call_threshold=4,
        repeated_result_threshold=3,
        alternating_calls_threshold=3,
        repeated_text_threshold=3,
        action=_on_loop,
    )


@dataclass(slots=True)
class HarnessDeps:
    run_config: RuntimeRunConfig
    sessions: async_sessionmaker[AsyncSession]
    attempt: AttemptRef
    resolved_toolset: ResolvedToolset
    session_allowed_names: frozenset[str]
    state: HarnessState
    settings: AppSettings
    tool_timeout_seconds: int
    model_timeout_seconds: int | None = None
    summary_model: Model | None = None
    principal: ExecutionPrincipal | None = None
    ag_ui_thread_id: str = ""
    protocol_run_id: str = ""
    completion_guard: Callable[[], Awaitable[str | None]] | None = None
    on_checkpoint: Callable[[str, int], None] | None = None
    active_bridge: AGUIEventBridge | None = None
    allowed_names: frozenset[str] = field(init=False)
    managed_tool_names: frozenset[str] = field(init=False)
    static_system_prompt: str = field(init=False)
    tool_call_semaphore: asyncio.Semaphore = field(init=False)
    control_state_context: ControlStateContext = field(init=False)
    approved_call_ids: set[str] = field(default_factory=set)
    approved_evidence: dict[str, ApprovedActionEvidence] = field(default_factory=dict)
    current_step_action_ids: dict[str, str] = field(default_factory=dict)
    current_model_step: int = 0
    current_step_retry_until: float = 0.0
    current_step_deadline: float | None = None
    pending_steering_messages: list[ModelRequest] = field(default_factory=list)
    pending_steer_ids: list[str] = field(default_factory=list)
    pending_steer_items: list[dict[str, Any]] = field(default_factory=list)
    pending_inbox_messages: list[ModelRequest] = field(default_factory=list)
    pending_inbox_ids: list[str] = field(default_factory=list)
    pending_resume_context_messages: list[ModelRequest] = field(default_factory=list)
    current_execution_phase: str | None = None
    unavailable_tools: set[str] = field(default_factory=set)
    current_tool_definitions: list[ToolDefinition] = field(default_factory=list)
    frozen_step_number: int = -1
    frozen_step_steers: list[dict[str, Any]] = field(default_factory=list)
    frozen_step_inbox: list[dict[str, Any]] = field(default_factory=list)
    last_context_report: ContextAssemblyReport | None = None
    preview_only: bool = False
    fenced: bool = False
    model_call_seq: int = 0
    root_model_usage_settled: bool = False
    _approval_batch: tuple[int, frozenset[str], frozenset[str]] | None = None
    _approval_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def __post_init__(self) -> None:
        cfg, tb = self.run_config, self.resolved_toolset
        if self.principal is None:
            fallback_run = AgentRun(
                id=cfg.run_id,
                tenant_id=int(self.attempt.tenant_id),
                owner_id=cfg.owner_id,
                agent_id=cfg.agent_id,
                session_id=cfg.session_id,
                parent_run_id=cfg.parent_run_id,
                automation_id=cfg.automation_id,
                thread_id=cfg.thread_id,
                state="running",
            )
            self.principal = build_execution_principal_from_run(fallback_run)
        if not self.ag_ui_thread_id:
            self.ag_ui_thread_id = cfg.thread_id
        if not self.protocol_run_id:
            self.protocol_run_id = cfg.run_id
        self.allowed_names = frozenset(tb.tool_specs) | frozenset(t.name for t in tb.tools)
        self.managed_tool_names = frozenset(n for n, s in tb.tool_specs.items() if s.tool_id is not None)
        self.tool_call_semaphore = asyncio.Semaphore(self.settings.run.tool_call_concurrency)
        self.static_system_prompt = build_system_prompt(
            agent_instructions=cfg.system_prompt,
            project_instructions=cfg.project_instructions,
            tool_names=cfg.tool_names,
            tool_prompt_groups=cfg.tool_prompt_groups,
            tool_prompt_fragments=cfg.tool_prompt_fragments,
            deferred_tool_names=sorted(tb.deferred_tool_names),
            model_id=cfg.model_id,
            model_name=cfg.model_name,
            model_external_id=cfg.model_external_id,
            current_date=shanghai_now().strftime("%Y-%m-%d"),
        )
        self.control_state_context = ControlStateContext(
            run_id=cfg.run_id,
            allowed_names=self.allowed_names,
            tool_aliases=dict(tb.aliases),
            tool_specs=dict(tb.tool_specs),
        )

    @property
    def lease_token(self) -> str:
        return self.attempt.token

    def is_control_tool(self, name: str) -> bool:
        return name in (ToolSearch.function_tool_name, _COMPACT_CONTEXT_TOOL_NAME) or bool(
            (s := self.resolved_toolset.tool_specs.get(name)) is not None and s.control_plane
        )

    def active_skill_allowed(self) -> set[str] | None:
        raw = self.state.active_skill_state
        if isinstance(raw, dict) and raw.get("run_id") == self.run_config.run_id and isinstance(raw.get("allowed_tools"), list):
            return {n for n in raw["allowed_tools"] if isinstance(n, str)}
        return None


def _extract_response_total_tokens(usage_obj: Any) -> int:
    if usage_obj is None:
        return 0
    total = int(getattr(usage_obj, "total_tokens", 0) or 0)
    if total > 0:
        return total
    return int(getattr(usage_obj, "input_tokens", 0) or 0) + int(getattr(usage_obj, "output_tokens", 0) or 0)


class _WireBudgetEnforcingModel(WrapperModel):
    """位于压缩（CompactionThreshold / TieredCompaction）之后、真实底层模型发包之前的出站预算装配、硬窗口与根预算守门包装器。"""

    def __init__(self, wrapped: Model, *, capability: "ContextAndSteeringCapability") -> None:
        super().__init__(wrapped)
        self._capability = capability

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        wire = await self._capability.assemble_wire_messages(messages)
        op_id = await self._capability.reserve_root_model_budget()
        completed = False
        try:
            response = await self.wrapped.request(wire, model_settings, model_request_parameters)
            completed = True
            tokens = _extract_response_total_tokens(getattr(response, "usage", None))
            await self._capability.settle_root_model_budget(op_id, model_calls=1, total_tokens=tokens)
            return response
        finally:
            if not completed and op_id is not None:
                await self._capability.release_root_model_budget(op_id)

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: AgentRunContext[Any] | None = None,
    ) -> AsyncGenerator[StreamedResponse, None]:
        wire = await self._capability.assemble_wire_messages(messages)
        op_id = await self._capability.reserve_root_model_budget()
        completed = False
        try:
            async with self.wrapped.request_stream(wire, model_settings, model_request_parameters, run_context) as response_stream:
                yield response_stream
                completed = True
                usage_obj: Any = None
                get_fn = getattr(response_stream, "get", None)
                if callable(get_fn):
                    with suppress(Exception):
                        final_resp = get_fn()
                        usage_obj = getattr(final_resp, "usage", None)
                if usage_obj is None:
                    raw_usage = getattr(response_stream, "usage", None)
                    usage_obj = raw_usage() if callable(raw_usage) else raw_usage
                tokens = _extract_response_total_tokens(usage_obj)
                await self._capability.settle_root_model_budget(op_id, model_calls=1, total_tokens=tokens)
        finally:
            if not completed and op_id is not None:
                await self._capability.release_root_model_budget(op_id)


class ContextAndSteeringCapability(AbstractCapability[HarnessDeps]):
    """工具可见性过滤、/steer 注入、跨轮思考清理、首包前重试与出站硬窗口校验能力。"""

    def __init__(self) -> None:
        self._active_deps: HarnessDeps | None = None

    def get_wrapper_model(self, model: Model) -> Model:
        return _WireBudgetEnforcingModel(model, capability=self)

    async def prepare_tools(self, ctx: AgentRunContext[HarnessDeps], tool_defs: list[ToolDefinition]) -> list[ToolDefinition]:
        deps, specs = ctx.deps, ctx.deps.resolved_toolset.tool_specs
        checks = [(n, s.is_available) for n, s in specs.items() if n in deps.allowed_names and s.is_available is not None]
        unavailable: set[str] = set()
        if checks:
            async with deps.sessions() as db:
                if (current_run := await db.get(AgentRun, deps.run_config.run_id)) is not None:
                    for name, check_available in checks:
                        if not await check_available(db, current_run):
                            unavailable.add(name)
        deps.unavailable_tools = unavailable
        # 保持 Tier-0 工具定义集合在运行期内稳定有序且只读不变，避免盘中删工具炸穿全前缀 KV Cache；
        # 工具不可用与技能白名单限制统一在 ToolGovernanceCapability.wrap_tool_execute 执行期拦截。
        ordered_defs = sorted(tool_defs, key=lambda td: td.name)
        deps.current_tool_definitions = ordered_defs
        return ordered_defs

    async def before_model_request(self, ctx: AgentRunContext[HarnessDeps], request_context: ModelRequestContext) -> ModelRequestContext:
        deps, cfg = ctx.deps, ctx.deps.run_config
        self._active_deps = deps
        inbox_providers = iter_run_inbox_delivery_providers()

        # 1) 在步骤起点冻结本步可见的 steering 与 inbox 输入集合；步内重试复用冻结集，新到输入留给下一步。
        # 此处保留完整历史消息交给 CompactionThreshold / TieredCompaction 完成语义摘要与文件去重，
        # 最终出站预算装配与硬窗口守门在 _WireBudgetEnforcingModel（压缩完成后的真实发包边界）执行。
        if deps.frozen_step_number != deps.current_model_step:
            frozen_steers: list[dict[str, Any]] = []
            if deps.attempt.token:
                async with deps.sessions() as db:
                    frozen_steers = [dict(item) for item in await peek_run_steering(db, deps.attempt.run_id, deps.attempt)]
            frozen_inbox: list[dict[str, Any]] = []
            if inbox_providers:
                try:
                    async with deps.sessions() as db:
                        current_run = await db.get(AgentRun, cfg.run_id)
                        if current_run is not None:
                            for provider in inbox_providers:
                                delivered = await provider(db, current_run)
                                if delivered:
                                    frozen_inbox.extend(dict(item) for item in delivered if isinstance(item, Mapping))
                except Exception as exc:
                    logger.warning("运行期收件箱只读窥视失败 run_id={} error_type={}", cfg.run_id, type(exc).__name__)
            deps.frozen_step_number = deps.current_model_step
            deps.frozen_step_steers = frozen_steers
            deps.frozen_step_inbox = frozen_inbox

        await _sync_execution_phase(deps, RunExecutionPhase.THINKING)
        now_mono = asyncio.get_running_loop().time()
        retry_until = now_mono + MODEL_RETRY_WINDOW_SECONDS
        if deps.current_step_deadline is not None:
            retry_until = min(retry_until, deps.current_step_deadline)
        deps.current_step_retry_until = retry_until
        return request_context

    async def prepare_model_request(self, ctx: AgentRunContext[HarnessDeps], request_context: ModelRequestContext) -> ModelRequestContext:
        deps = ctx.deps
        self._active_deps = deps
        if deps.fenced:
            raise RunConflictError("运行已失去执行权，停止发起新的模型请求")
        now_mono = asyncio.get_running_loop().time()
        if request_context.attempt > 1 and (
            now_mono >= deps.current_step_retry_until
            or (deps.current_step_deadline is not None and now_mono >= deps.current_step_deadline)
        ):
            raise ModelRetryWindowExpired("模型重试窗口已过期")
        return request_context

    async def reserve_root_model_budget(self) -> str | None:
        """发包前向所属根任务预留 1 次模型调用配额并校验 Token 上限；超限时拒绝调用模型。"""
        deps = self._active_deps
        if deps is None or deps.preview_only or not deps.attempt.token:
            return None
        deps.model_call_seq += 1
        op_id = f"model:{deps.run_config.run_id}:{deps.attempt.token}:{deps.model_call_seq}"
        async with deps.sessions.begin() as db:
            ok, reason, _tracker = await reserve_root_model_call(
                db,
                run_id=deps.run_config.run_id,
                op_id=op_id,
                calls=1,
            )
        if not ok:
            detail = (
                "根任务累计 Token 预算已达上限"
                if reason == "root_tokens_budget_exceeded"
                else "根任务累计模型调用次数已达上限"
            )
            raise UsageLimitExceeded(detail)
        return op_id

    async def settle_root_model_budget(self, op_id: str | None, *, model_calls: int, total_tokens: int) -> None:
        """单次模型调用结束后按 op_id 立即幂等结算至根任务预算（跨父子运行与跨 Attempt 生效）。"""
        deps = self._active_deps
        if deps is None or op_id is None:
            return
        async with deps.sessions.begin() as db:
            await settle_root_model_usage(
                db,
                run_id=deps.run_config.run_id,
                op_id=op_id,
                model_calls=model_calls,
                total_tokens=total_tokens,
            )
        deps.root_model_usage_settled = True

    async def release_root_model_budget(self, op_id: str) -> None:
        """模型调用异常中止未产出响应时归还预留的模型调用额度。"""
        deps = self._active_deps
        if deps is None:
            return
        with suppress(Exception):
            async with deps.sessions.begin() as db:
                await release_root_model_call(
                    db,
                    run_id=deps.run_config.run_id,
                    op_id=op_id,
                )

    async def assemble_wire_messages(self, messages: list[ModelMessage]) -> list[ModelMessage]:
        """在压缩完成后的最终发包边界执行 L0-L5 单遍预算装配、冻结输入渲染、legacy_enrichers 与硬窗口守门。"""
        deps = self._active_deps
        if deps is None:
            return messages
        cfg = deps.run_config
        wire_enrichers = iter_wire_request_enrichers()
        current_run: AgentRun | None = None
        existing_ids = frozenset(
            str(m.metadata["msg_id"])
            for m in (*deps.state.messages, *messages)
            if isinstance(m, ModelRequest) and isinstance(m.metadata, dict) and isinstance(m.metadata.get("msg_id"), str)
        )
        tenant_scope = f"tenant:{deps.attempt.tenant_id}"
        steering_fragments = [
            ContextFragment(
                fragment_id=f"steer:{item['id']}",
                layer=ContextLayer.L1,
                source_type="user_steering",
                content=str(item.get("content") or ""),
                visibility_scope=tenant_scope,
                source_version=f"step:{deps.current_model_step}",
                source_id=str(item["id"]),
                metadata={
                    "sender_user_id": item.get("sender_user_id"),
                    "sender_name": item.get("sender_name"),
                },
            )
            for item in deps.frozen_step_steers
            if isinstance(item.get("id"), str) and item["id"]
        ]
        inbox_fragments: list[ContextFragment] = []
        for idx, item in enumerate(deps.frozen_step_inbox):
            raw_ev_id = item.get("id")
            ev_id = str(raw_ev_id) if isinstance(raw_ev_id, str) and raw_ev_id else f"step-{deps.current_model_step}-{idx}"
            inbox_fragments.append(
                ContextFragment(
                    fragment_id=f"inbox:{ev_id}",
                    layer=ContextLayer.L1,
                    source_type="inbox_event",
                    content=_format_inbox_event_content(item),
                    visibility_scope=tenant_scope,
                    source_version=str(item.get("created_at") or f"step:{deps.current_model_step}"),
                    source_id=str(raw_ev_id) if isinstance(raw_ev_id, str) and raw_ev_id else None,
                    metadata={"source_kind": str(item.get("source_kind") or "")},
                )
            )

        base_for_assembly = sanitize_messages_for_model([*messages, *deps.pending_resume_context_messages])
        extra_fragments: list[ContextFragment] = []
        legacy_enrichers: list[Any] = []
        if wire_enrichers:
            with suppress(Exception):
                async with deps.sessions() as db:
                    current_run = await db.get(AgentRun, cfg.run_id)
            if current_run is not None:
                for enricher in wire_enrichers:
                    provide_fn = getattr(enricher, "provide_fragments", None)
                    if callable(provide_fn):
                        try:
                            frags = await provide_fn(current_run, tuple(base_for_assembly), context_window=cfg.context_window)
                            if frags:
                                extra_fragments.extend(frags)
                        except Exception as exc:
                            logger.warning("出站片段来源收集失败 run_id={} error_type={}", cfg.run_id, type(exc).__name__)
                    else:
                        legacy_enrichers.append(enricher)

        visibility_scope = ContextVisibilityScope(
            tenant_id=int(deps.attempt.tenant_id),
            user_id=cfg.owner_id,
            space_id=current_run.space_id if current_run is not None else None,
            project_id=current_run.project_id if current_run is not None else None,
        )
        assembled = assemble_model_request_context(
            base_messages=base_for_assembly,
            system_prompt=deps.static_system_prompt,
            tool_definitions=deps.current_tool_definitions,
            steering_fragments=steering_fragments,
            inbox_fragments=inbox_fragments,
            extra_fragments=extra_fragments,
            context_window=cfg.context_window,
            max_output_tokens=cfg.max_output_tokens,
            visibility_scope=visibility_scope,
            existing_msg_ids=existing_ids,
            run_id=cfg.run_id,
            enforce_window=(True if cfg.context_window is not None and int(cfg.context_window) > 0 else None),
        )
        deps.last_context_report = assembled.report

        delivered_steer_set = set(assembled.delivered_steer_ids)
        deps.pending_steer_ids = list(assembled.delivered_steer_ids)
        deps.pending_steer_items = [dict(item) for item in deps.frozen_step_steers if item.get("id") in delivered_steer_set]
        deps.pending_steering_messages = list(assembled.delivered_steer_messages)
        deps.pending_inbox_ids = list(assembled.delivered_inbox_ids)
        deps.pending_inbox_messages = list(assembled.delivered_inbox_messages)

        wire: list[ModelMessage] = list(assembled.messages)
        if legacy_enrichers and current_run is not None:
            for enricher in legacy_enrichers:
                try:
                    enriched = await enricher(current_run, tuple(wire), context_window=cfg.context_window)
                    if enriched is not None:
                        wire = list(enriched)
                except Exception as exc:
                    logger.warning("出站请求增强回调失败 run_id={} error_type={}", cfg.run_id, type(exc).__name__)
            if cfg.context_window is not None and int(cfg.context_window) > 0:
                rechecked = assemble_model_request_context(
                    base_messages=wire,
                    system_prompt=deps.static_system_prompt,
                    tool_definitions=deps.current_tool_definitions,
                    context_window=cfg.context_window,
                    max_output_tokens=cfg.max_output_tokens,
                    visibility_scope=visibility_scope,
                    run_id=cfg.run_id,
                    enforce_window=True,
                )
                deps.last_context_report = rechecked.report
                wire = list(rechecked.messages)

        return _coalesce_request_metadata(wire)

    async def on_model_request_error(self, ctx: AgentRunContext[HarnessDeps], *, request_context: ModelRequestContext, error: Exception) -> ModelResponse:
        deps = ctx.deps
        if deps.fenced:
            raise error
        if (fault := model_retry_hint(error)) is None:
            raise error
        hint, run_cfg = fault[0], deps.settings.run
        ceiling = min(30.0, run_cfg.model_retry_delay_seconds * (2 ** max(0, request_context.attempt - 1)))
        delay, loop = max(hint, random.uniform(ceiling / 2, ceiling)), asyncio.get_running_loop()
        allowed = (
            request_context.attempt <= run_cfg.model_retry_max_attempts
            and loop.time() + delay < deps.current_step_retry_until
            and (deps.current_step_deadline is None or loop.time() + delay < deps.current_step_deadline)
        )
        if not allowed:
            raise error
        logger.warning(
            "模型响应前发生短暂故障 run_id={} retry={} delay_seconds={:.3f} error_type={}",
            deps.run_config.run_id,
            request_context.attempt,
            delay,
            type(error).__name__,
        )
        await asyncio.sleep(delay)
        if deps.fenced or loop.time() >= deps.current_step_retry_until or (
            deps.current_step_deadline is not None and loop.time() >= deps.current_step_deadline
        ):
            raise error
        raise RetryModelRequest()

    async def after_model_request(self, ctx: AgentRunContext[HarnessDeps], *, request_context: ModelRequestContext, response: ModelResponse) -> ModelResponse:
        deps = ctx.deps
        aliases = {k: v for k, v in deps.resolved_toolset.aliases.items() if v in deps.allowed_names and k not in deps.allowed_names}
        if response.tool_calls and aliases:
            response = replace(
                response,
                parts=[replace(p, tool_name=aliases.get(p.tool_name, p.tool_name)) if isinstance(p, ToolCallPart) else p for p in response.parts],
            )
        check_model_output(response)
        return response


async def _evaluate_action_batch_approval(
    deps: HarnessDeps, response: ModelResponse | None, action_calls: Sequence[ToolCallPart]
) -> tuple[frozenset[str], frozenset[str]]:
    batch_key = id(response) if response is not None else 0
    async with deps._approval_lock:
        if deps._approval_batch is not None and deps._approval_batch[0] == batch_key:
            return deps._approval_batch[1], deps._approval_batch[2]
        async with deps.sessions() as db:
            current_run = await db.get(AgentRun, deps.run_config.run_id)
            deps.session_allowed_names = frozenset(
                await allowed_session_tools(db, current_run, run_settings=deps.settings.run) if current_run is not None else {}
            )
            live_space_tier = await resolve_run_access_tier(db, current_run) if (current_run is not None and current_run.space_id is not None) else None
        auto_approve = is_automation_auto_approved(current_run, run_settings=deps.settings.run)
        if auto_approve and current_run is not None and current_run.space_id is not None:
            auto_approve = live_space_tier == ToolApprovalMode.AUTO_APPROVE.value
        deny_unapproved = (
            current_run is not None
            and current_run.automation_id is not None
            and current_run.automation_approval_policy == AutomationApprovalPolicy.DENY_UNAPPROVED.value
        )
        interrupt_on = deps.resolved_toolset.interrupt_on
        tool_specs = deps.resolved_toolset.tool_specs
        tool_aliases = deps.resolved_toolset.aliases
        unconfirmed_writes = deps.state.unconfirmed_writes
        approval_ids: set[str] = set()
        for tc in action_calls:
            if tc.tool_call_id in deps.approved_call_ids:
                continue
            resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
            matches_unconfirmed_write = any(
                isinstance(entry, Mapping)
                and (
                    (entry.get("call_id") and entry.get("call_id") == tc.tool_call_id)
                    or (entry.get("name") and entry.get("name") in (tc.tool_name, resolved_name))
                )
                for entry in unconfirmed_writes
            )
            if matches_unconfirmed_write:
                # 故障转移后未确认写操作的内核硬门控：绝不允许 session_allowed_names 或 auto_approve 旁路自动重放
                approval_ids.add(tc.tool_call_id)
                continue
            if interrupt_on.get(tc.tool_name) and tc.tool_name not in deps.session_allowed_names:
                spec = tool_specs.get(tc.tool_name)
                # MCP 工具已在 allowed_session_tools() 中过滤掉含 UNTRUSTED_TOOL/CALLER/DEPLOYMENT 等硬约束项，
                # 不在 session_allowed_names 中的 MCP 工具绝不允许由 auto_approve 旁路放行。
                can_bypass = auto_approve and (spec is None or spec.tool_kind != ToolKind.MCP)
                (deps.approved_call_ids if can_bypass else approval_ids).add(tc.tool_call_id)
        frozen = frozenset(approval_ids)
        result = (frozenset(), frozen) if approval_ids and deny_unapproved else (frozen, frozenset())
        deps._approval_batch = (batch_key, result[0], result[1])
        return result


async def evaluate_completion_guard_step(
    state: HarnessState,
    completion_guard: Callable[[], Awaitable[str | None]] | None,
) -> str | None:
    """完成守卫唯一判定入口：供主循环 wrap_output_process 与故障转移后候选输出核验共享，杜绝双实现漂移。"""
    if completion_guard is None or state.completion_guard_retries >= 1:
        return None
    state.completion_guard_retries += 1
    correction = await completion_guard()
    return correction.strip() if correction and correction.strip() else None


class ToolGovernanceCapability(AbstractCapability[HarnessDeps]):
    """工具审批门控、受控执行治理、控制面状态抽取与完成守卫能力。"""

    async def wrap_tool_execute(
        self, ctx: AgentRunContext[HarnessDeps], *, call: ToolCallPart, tool_def: ToolDefinition, args: dict[str, Any], handler: WrapToolExecuteHandler
    ) -> Any:
        deps = ctx.deps
        if deps.preview_only:
            raise PreviewToolExecutionBlockedError(f"预览或回放模式禁止调用真实工具: {call.tool_name}")
        if deps.fenced:
            raise RunConflictError("运行已失去执行权，停止执行工具调用")
        spec, is_control = deps.resolved_toolset.tool_specs.get(call.tool_name), deps.is_control_tool(call.tool_name)
        last_resp = next((m for m in reversed(ctx.messages) if isinstance(m, ModelResponse)), None)
        all_calls = last_resp.tool_calls if last_resp is not None else [call]
        action_calls = [tc for tc in all_calls if not deps.is_control_tool(tc.tool_name)]
        if ctx.tool_call_approved:
            deps.approved_call_ids.add(call.tool_call_id)
            if deps.state.unconfirmed_writes:
                resolved_name = deps.resolved_toolset.aliases.get(call.tool_name, call.tool_name)
                deps.state.unconfirmed_writes = [
                    entry
                    for entry in deps.state.unconfirmed_writes
                    if not (
                        isinstance(entry, Mapping)
                        and (
                            entry.get("call_id") == call.tool_call_id
                            or entry.get("name") in (call.tool_name, resolved_name)
                        )
                    )
                ]
        if not is_control:
            if call.tool_name in deps.unavailable_tools:
                return ToolDenied("当前工具暂不可用，请改用其他可用工具或直接说明受阻原因。")
            approval_ids, policy_denied = await _evaluate_action_batch_approval(deps, last_resp, action_calls)
            if not ctx.tool_call_approved:
                if call.tool_call_id in policy_denied:
                    return ToolDenied(_DENY_UNAPPROVED_MESSAGE)
                if approval_ids:
                    raise ApprovalRequired(metadata={"needs_user_approval": call.tool_call_id in approval_ids})

        await _sync_execution_phase(deps, RunExecutionPhase.TOOL_EXECUTING)
        result = await run_governed_tool_call(
            sessions=deps.sessions,
            run_id=deps.run_config.run_id,
            owner_id=deps.run_config.owner_id,
            lease_token=deps.lease_token,
            settings=deps.settings,
            call=call,
            args=args,
            handler=handler,
            spec=spec,
            active_skill_allowed=deps.active_skill_allowed(),
            managed_tool_names=deps.managed_tool_names,
            session_allowed_names=deps.session_allowed_names,
            approved_call_ids=deps.approved_call_ids,
            approved_evidence=deps.approved_evidence,
            action_id=deps.current_step_action_ids.get(call.tool_call_id),
            tool_call_semaphore=deps.tool_call_semaphore,
            tool_timeout_seconds=deps.tool_timeout_seconds,
            batch_size=len(all_calls),
            action_batch_size=0 if is_control else len(action_calls),
            control_plane=is_control,
            step_index=deps.current_model_step,
        )
        if is_control and spec is not None and spec.extract_control_state is not None and not isinstance(result, ToolDenied):
            part = (
                result
                if isinstance(result, (ToolReturn, ToolReturnPart))
                else ToolReturnPart(tool_name=call.tool_name, content=result, tool_call_id=call.tool_call_id)
            )
            if extracted := spec.extract_control_state(deps.control_state_context, part, deps.state.as_mapping()):
                deps.state.apply_control_updates(extracted)
        return result

    async def wrap_output_process(
        self, ctx: AgentRunContext[HarnessDeps], *, output_context: OutputContext, output: Any, handler: WrapOutputProcessHandler
    ) -> Any:
        deps = ctx.deps
        if isinstance(output, str) and output.strip():
            correction = await evaluate_completion_guard_step(deps.state, deps.completion_guard)
            if correction:
                raise ModelRetry(correction)
        return await handler(output)


async def _build_deferred_tool_results(interrupt: RunInterrupt, pending_json: Mapping[str, Any], deps: HarnessDeps) -> DeferredToolResults | None:
    kind = InterruptKind(str(pending_json.get("kind") or ""))
    if kind == InterruptKind.STAGNATION_ALERT:
        dc = pending_json.get("deferred_call")
        if isinstance(dc, Mapping) and dc.get("tool_call_id"):
            call_id = str(dc["tool_call_id"])
            result = format_deferred_resume_result(kind, interrupt.payload or {}, interrupt.resolution or {})
            return DeferredToolResults(calls={call_id: result})
        return None
    if kind == InterruptKind.TOOL_APPROVAL:
        saved_actions = list((interrupt.payload or {}).get("actions") or [])
        resolution = interrupt.resolution or {}
        resolution_decision = str(resolution.get("decision") or "")
        raw_decisions = resolution.get("decisions")
        if not isinstance(raw_decisions, Sequence) or isinstance(raw_decisions, str):
            raw_decisions = ["approve" if resolution_decision == "approve" else "reject"] * len(saved_actions)
        approvals: dict[str, ToolApproved | ToolDenied] = {}
        any_rejected = resolution_decision in ("reject", "reject_continue", "stop")
        ledger_updates: list[tuple[str, bool, str, dict[str, Any] | None]] = []
        for idx, action in enumerate(saved_actions):
            call_id = action.get("call_id") if isinstance(action, Mapping) else None
            if not isinstance(call_id, str) or not call_id:
                continue
            action_id = action.get("action_id") if isinstance(action, Mapping) else None
            if isinstance(action_id, str) and action_id:
                deps.current_step_action_ids[call_id] = action_id
            decision = str(raw_decisions[idx]) if idx < len(raw_decisions) else "reject"
            if decision == "approve":
                evidence = ApprovedActionEvidence.from_binding_dict(interrupt.id, call_id, action.get("binding"))
                if evidence is None:
                    any_rejected = True
                    approvals[call_id] = ToolDenied("审批证据缺少必要动作绑定，请重新确认。")
                    if isinstance(action_id, str) and action_id:
                        ledger_updates.append((action_id, False, f"interrupt:{interrupt.id}", {"content": "审批证据缺少必要动作绑定，请重新确认。"}))
                else:
                    deps.approved_call_ids.add(call_id)
                    deps.approved_evidence[call_id] = evidence
                    approvals[call_id] = ToolApproved()
                    if isinstance(action_id, str) and action_id:
                        ledger_updates.append((action_id, True, f"interrupt:{interrupt.id}", None))
            else:
                any_rejected = True
                approvals[call_id] = ToolDenied(_REJECTED_TOOL_MESSAGE)
                if isinstance(action_id, str) and action_id:
                    ledger_updates.append((action_id, False, f"interrupt:{interrupt.id}", {"content": _REJECTED_TOOL_MESSAGE}))
        if ledger_updates:
            async with deps.sessions.begin() as db:
                for act_id, approved_flag, auth_ref, res_ref in ledger_updates:
                    await apply_action_approval_decision(
                        db,
                        act_id,
                        tenant_id=deps.attempt.tenant_id,
                        approved=approved_flag,
                        auth_ref=auth_ref,
                        result_ref=res_ref,
                    )
        for held_id in pending_json.get("held_call_ids") or ():
            if isinstance(held_id, str) and held_id and held_id not in approvals:
                approvals[held_id] = ToolDenied(_REJECTED_TOOL_MESSAGE) if any_rejected else ToolApproved()
        return DeferredToolResults(approvals=dict(approvals))
    if kind in (InterruptKind.USER_QUESTION, InterruptKind.DELEGATION, InterruptKind.TIMER, InterruptKind.EXTERNAL_EVENT):
        dc = pending_json.get("deferred_call")
        if not isinstance(dc, Mapping) or not dc.get("tool_call_id"):
            raise ValueError("延迟恢复中断缺少工具调用标识")
        call_id = str(dc["tool_call_id"])
        if kind == InterruptKind.USER_QUESTION:
            result = build_native_ask_user_result(interrupt.payload or {}, interrupt.resolution or {})
        else:
            result = format_deferred_resume_result(kind, interrupt.payload or {}, interrupt.resolution or {})
        return DeferredToolResults(calls={call_id: result})
    raise ValueError(f"不支持的中断恢复类型：{kind}")


def _build_paused_interrupt(requests: DeferredToolRequests, *, deps: HarnessDeps) -> dict[str, Any]:
    if requests.approvals:
        approval_calls = [tc for tc in requests.approvals if (requests.metadata.get(tc.tool_call_id) or {}).get("needs_user_approval")]
        held_ids = [tc.tool_call_id for tc in requests.approvals if not (requests.metadata.get(tc.tool_call_id) or {}).get("needs_user_approval")]
        return {
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "raw_payload": {"actions": _build_approval_actions(approval_calls or requests.approvals, deps=deps)},
            "held_call_ids": held_ids,
        }
    if requests.calls:
        tc = requests.calls[0]
        meta = requests.metadata.get(tc.tool_call_id) or {}
        if requests.kind(tc.tool_call_id) == "question":
            raw_payload: dict[str, Any] = {
                "questions": list(meta.get("questions") or ()),
                "request_id": meta.get("request_id") or tc.tool_call_id,
            }
            return {
                "kind": InterruptKind.USER_QUESTION.value,
                "raw_payload": raw_payload,
                "deferred_call": {"tool_call_id": tc.tool_call_id, "tool_name": tc.tool_name},
            }
        kind = InterruptKind(str(meta.get("interrupt_kind") or ""))
        raw_payload = {k: v for k, v in (meta.get("payload") or {}).items() if k != "kind"}
        return {"kind": kind.value, "raw_payload": raw_payload, "deferred_call": {"tool_call_id": tc.tool_call_id, "tool_name": tc.tool_name}}
    raise ValueError("延迟工具请求不包含待审批或待外部响应的调用")


class AgentDriver:
    """将 pydantic_ai 图节点迭代收口于单一适配器内，对外仅产出强类型 StepDecision。"""

    def __init__(
        self,
        *,
        agent: Agent[HarnessDeps, Any],
        deps: HarnessDeps,
        bridge: AGUIEventBridge,
        step_input: DriverStepInput,
        deferred_results: DeferredToolResults | None,
        run_timeout_seconds: float | None,
        trace_metadata: dict[str, Any],
        on_model_step: Callable[[], int] | None,
        drain_event: asyncio.Event | None,
        can_yield_for_drain: Callable[[], bool] | None,
        has_committed_checkpoint: Callable[[], bool],
        current_step_index: Callable[[], int],
    ) -> None:
        verify_pydantic_ai_driver_contract()
        self._agent = agent
        self._deps = deps
        self._bridge = bridge
        self._step_input = step_input
        self._deferred_results = deferred_results
        self._run_timeout_seconds = run_timeout_seconds
        self._trace_metadata = trace_metadata
        self._on_model_step = on_model_step
        self._drain_event = drain_event
        self._can_yield_for_drain = can_yield_for_drain
        self._has_committed_checkpoint = has_committed_checkpoint
        self._current_step_index = current_step_index
        self._stack = AsyncExitStack()
        self._agent_run: Any = None
        self._node: Any = None
        self._done = False
        self._run_deadline_mono: float | None = (
            (time.monotonic() + float(run_timeout_seconds))
            if run_timeout_seconds is not None and float(run_timeout_seconds) > 0
            else None
        )
        self.active_usage: Any = None

    async def __aenter__(self) -> "AgentDriver":
        cfg = self._deps.run_config
        self._stack.enter_context(run_trace_context(cfg.trace_id, cfg.parent_run_id))
        self._agent_run = await self._stack.enter_async_context(
            self._agent.iter(
                None,
                deps=self._deps,
                message_history=list(self._step_input.messages),
                deferred_tool_results=self._deferred_results,
                usage_limits=UsageLimits(request_limit=self._step_input.budget.remaining_requests),
                timeout=self._run_timeout_seconds,
                metadata=self._trace_metadata,
            )
        )
        self._node = self._agent_run.next_node
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._done = True
        await self._stack.aclose()

    def _remaining_timeout_seconds(self) -> float | None:
        if self._run_deadline_mono is None:
            return None
        return max(0.001, self._run_deadline_mono - time.monotonic())

    def _build_model_decision(self, history: list[ModelMessage]) -> StepDecision:
        deps = self._deps
        injected = [
            *deps.pending_resume_context_messages,
            *deps.pending_steering_messages,
            *deps.pending_inbox_messages,
        ]
        deps.pending_resume_context_messages = []
        deps.pending_steering_messages = []
        deps.pending_inbox_messages = []
        if injected and history:
            history[-1:-1] = injected
        messages = list(history)
        seen_steer_ids, deps.pending_steer_ids = list(deps.pending_steer_ids), []
        seen_steer_items, deps.pending_steer_items = list(deps.pending_steer_items), []
        seen_inbox_ids, deps.pending_inbox_ids = list(deps.pending_inbox_ids), []
        last_resp = messages[-1] if messages and isinstance(messages[-1], ModelResponse) else None
        invalid_calls = (last_resp.provider_details or {}).get("invalid_tool_calls") if last_resp is not None else None
        if last_resp is not None and (last_resp.tool_calls or invalid_calls):
            tool_aliases = deps.resolved_toolset.aliases
            tool_specs = deps.resolved_toolset.tool_specs
            planned_calls: list[dict[str, Any]] = []
            planned_action_inputs: list[PlannedToolActionInput] = []
            for idx, tc in enumerate(last_resp.tool_calls):
                resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
                spec = tool_specs.get(resolved_name) or tool_specs.get(tc.tool_name)
                is_ctrl = deps.is_control_tool(resolved_name)
                norm_args, args_digest, _ = canonicalize_tool_arguments(tc.args_as_dict())
                unsafe_write = not is_ctrl and (
                    spec is None or spec.effect == ToolEffect.WRITE or spec.recovery == RecoveryPolicy.MANUAL
                )
                effect_val = spec.effect.value if spec is not None else ToolEffect.WRITE.value
                recovery_val = spec.recovery.value if spec is not None else RecoveryPolicy.MANUAL.value
                tool_version = spec.binding.binding_version if spec is not None else None
                planned_calls.append(
                    {
                        "step_seq": idx,
                        "call_id": tc.tool_call_id,
                        "name": resolved_name,
                        "args": norm_args,
                        "args_digest": args_digest,
                        "effect": effect_val,
                        "recovery": recovery_val,
                        "unsafe_write": unsafe_write,
                    }
                )
                if _is_tracked_side_effect_tool(resolved_name, spec, is_control=is_ctrl):
                    planned_action_inputs.append(
                        PlannedToolActionInput(
                            step_seq=idx,
                            tool_call_id=tc.tool_call_id,
                            tool_name=resolved_name,
                            tool_version=tool_version,
                            args_digest=args_digest,
                            effect=effect_val,
                            recovery=recovery_val,
                        )
                    )
            return StepDecision(
                kind=StepDecisionKind.TOOL_REQUEST,
                messages=messages,
                cursor_phase=CursorPhase.TOOL_PLANNED,
                commit_node_name="model",
                model_response=last_resp,
                tool_call_ids=tuple(tc.tool_call_id for tc in last_resp.tool_calls),
                planned_calls=planned_calls,
                planned_actions=planned_action_inputs,
                acked_steer_ids=seen_steer_ids,
                acked_steer_items=seen_steer_items,
                acked_inbox_ids=seen_inbox_ids,
                usage=self.active_usage,
                reset_stream_preview=True,
            )
        return StepDecision(
            kind=StepDecisionKind.PROPOSE_COMPLETE,
            messages=messages,
            cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
            commit_node_name="model",
            model_response=last_resp,
            final_text=(last_resp.text if last_resp is not None else "") or "",
            guard_checked=False,
            acked_steer_ids=seen_steer_ids,
            acked_steer_items=seen_steer_items,
            acked_inbox_ids=seen_inbox_ids,
            usage=self.active_usage,
            reset_stream_preview=True,
        )

    def _build_end_decision(self, end_node: Any) -> StepDecision:
        self._done = True
        self.active_usage = self._agent_run.usage
        all_messages = list(self._agent_run.all_messages())
        output = end_node.data.output
        if isinstance(output, DeferredToolRequests):
            return StepDecision(
                kind=StepDecisionKind.WAIT,
                messages=all_messages,
                cursor_phase=CursorPhase.WAITING,
                paused_interrupt=_build_paused_interrupt(output, deps=self._deps),
                usage=self.active_usage,
            )
        return StepDecision(
            kind=StepDecisionKind.PROPOSE_COMPLETE,
            messages=all_messages,
            cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
            guard_checked=True,
            final_text=(output if isinstance(output, str) else ""),
            usage=self.active_usage,
        )

    async def step(self) -> StepDecision | None:
        if self._done or self._agent_run is None or self._node is None:
            return None
        deps, cfg, agent_run = self._deps, self._deps.run_config, self._agent_run
        try:
            while not self._done:
                if deps.fenced:
                    raise RunConflictError("运行已失去执行权，停止推进后续步骤")
                node = self._node
                self.active_usage = agent_run.usage

                if Agent.is_end_node(node):
                    return self._build_end_decision(node)

                if Agent.is_model_request_node(node):
                    if (
                        self._drain_event is not None
                        and self._drain_event.is_set()
                        and self._has_committed_checkpoint()
                        and (self._can_yield_for_drain is None or self._can_yield_for_drain())
                    ):
                        self._done = True
                        return StepDecision(
                            kind=StepDecisionKind.TERMINAL,
                            messages=list(deps.state.messages),
                            yielded_for_drain=True,
                            usage=self.active_usage,
                        )
                    deps.current_model_step = (
                        self._on_model_step() if self._on_model_step is not None else (self._current_step_index() + 1)
                    )
                    step_budget = StepBudget(
                        remaining_requests=self._step_input.budget.remaining_requests,
                        remaining_timeout_seconds=self._remaining_timeout_seconds(),
                        model_timeout_seconds=deps.model_timeout_seconds,
                    )
                    started, timeout_s = time.perf_counter(), step_budget.effective_model_timeout()
                    logger.info("模型调用开始 run_id={} timeout_seconds={}", cfg.run_id, timeout_s)
                    model_deadline = asyncio.timeout(timeout_s)
                    try:
                        async with model_deadline:
                            deps.current_step_deadline = model_deadline.when()
                            async with node.stream(agent_run.ctx) as request_stream:
                                async for ev in request_stream:
                                    await self._bridge.push(ev)
                        logger.info(
                            "模型调用完成 run_id={} timeout={} elapsed_ms={}",
                            cfg.run_id,
                            timeout_s,
                            round((time.perf_counter() - started) * 1000),
                        )
                    except TimeoutError as exc:
                        elapsed = round((time.perf_counter() - started) * 1000)
                        if not model_deadline.expired() and not isinstance(exc, ModelRetryWindowExpired):
                            logger.warning(
                                "模型上游读取超时 run_id={} timeout={} elapsed_ms={} causes={}",
                                cfg.run_id,
                                timeout_s,
                                elapsed,
                                _cause_types(exc),
                            )
                            raise ModelProviderTimeout("模型上游读取超时") from exc
                        logger.warning("模型调用超时 run_id={} timeout={} elapsed_ms={}", cfg.run_id, timeout_s, elapsed)
                        raise ModelExecutionTimeout("单次模型调用超过时限") from exc
                    except StagnationAlertPause:
                        raise
                    except Exception as exc:
                        elapsed = round((time.perf_counter() - started) * 1000)
                        reason, _ = classify_model_failure(exc)
                        if reason == "runtime_error":
                            logger.opt(exception=exc).error(
                                "模型调用阶段发生内部异常 run_id={} elapsed_ms={} err={} causes={}",
                                cfg.run_id,
                                elapsed,
                                type(exc).__name__,
                                _cause_types(exc),
                            )
                        else:
                            logger.warning(
                                "模型调用失败 run_id={} elapsed_ms={} err={} causes={}",
                                cfg.run_id,
                                elapsed,
                                type(exc).__name__,
                                _cause_types(exc),
                            )
                        raise
                    finally:
                        deps.current_step_deadline = None

                    history = agent_run.ctx.state.message_history
                    self.active_usage = agent_run.usage
                    decision = self._build_model_decision(history)
                    self._node = await resolve_sdk_next_node(agent_run, node)
                    self.active_usage = agent_run.usage
                    decision.usage = self.active_usage
                    return decision

                if Agent.is_call_tools_node(node):
                    if deps.preview_only and node.model_response.tool_calls:
                        raise PreviewToolExecutionBlockedError("预览或回放模式禁止进入工具执行节点")
                    if node.model_response.tool_calls:
                        await _sync_execution_phase(deps, RunExecutionPhase.TOOL_EXECUTING)
                    async with node.stream(agent_run.ctx) as tool_stream:
                        async for ev in tool_stream:
                            await self._bridge.push(ev)
                    next_node = await resolve_sdk_next_node(agent_run, node)
                    self._node = next_node
                    self.active_usage = agent_run.usage
                    if Agent.is_end_node(next_node):
                        return self._build_end_decision(next_node)
                    if not Agent.is_model_request_node(next_node):
                        continue
                    next_req = getattr(next_node, "request", None)
                    if next_req is None:
                        raise SDKAdapterContractError("pydantic_ai ModelRequestNode 缺少公开 request 属性")
                    if not node.model_response.tool_calls:
                        return StepDecision(
                            kind=StepDecisionKind.MODEL_REQUEST,
                            messages=[*agent_run.ctx.state.message_history, next_req],
                            cursor_phase=CursorPhase.BEFORE_MODEL,
                            commit_node_name="guard",
                            usage=self.active_usage,
                        )
                    ordered_req = _order_tool_return_parts(next_req, node.model_response.tool_calls)
                    if ordered_req is not next_req:
                        with suppress(AttributeError, TypeError):
                            next_node.request = ordered_req
                    action_returns = [p for p in ordered_req.parts if isinstance(p, ToolReturnPart) and not deps.is_control_tool(p.tool_name)]
                    return StepDecision(
                        kind=StepDecisionKind.MODEL_REQUEST,
                        messages=[*agent_run.ctx.state.message_history, ordered_req],
                        cursor_phase=CursorPhase.BEFORE_MODEL,
                        commit_node_name="action" if action_returns else "control",
                        tool_call_ids=tuple(tc.tool_call_id for tc in node.model_response.tool_calls),
                        usage=self.active_usage,
                    )

                # UserPromptNode 等起始过渡节点统一通过公开推进接口进入下一节点
                self._node = await resolve_sdk_next_node(agent_run, node)
        except StagnationAlertPause as pause_exc:
            self._done = True
            return StepDecision(
                kind=StepDecisionKind.WAIT,
                messages=list(deps.state.messages),
                cursor_phase=CursorPhase.WAITING,
                paused_interrupt={
                    "kind": InterruptKind.STAGNATION_ALERT.value,
                    "raw_payload": dict(pause_exc.payload),
                },
                usage=self.active_usage,
            )
        return None


class RecordedAgentDriver:
    """脱敏录制序列回放驱动：复用同一外层提交循环且严禁触发任何真实工具执行。"""

    def __init__(self, decisions: Sequence[StepDecision]) -> None:
        self._decisions = list(decisions)
        self._index = 0
        self.active_usage: Any = None

    async def __aenter__(self) -> "RecordedAgentDriver":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    async def step(self) -> StepDecision | None:
        if self._index >= len(self._decisions):
            return None
        decision = self._decisions[self._index]
        self._index += 1
        self.active_usage = decision.usage
        return decision


async def run_harness_loop(
    *,
    deps: HarnessDeps,
    model: Model,
    parent_checkpoint_id: str | None,
    initial_step_index: int = 0,
    resume_interrupt: tuple[RunInterrupt, Mapping[str, Any]] | None = None,
    publish_text: bool = True,
    publish_reasoning: bool = True,
    on_model_step: Callable[[], int] | None = None,
    run_timeout_seconds: float | None = None,
    drain_event: asyncio.Event | None = None,
    can_yield_for_drain: Callable[[], bool] | None = None,
    suppress_run_started: bool = False,
    initial_run_checkpoint_id: str | None = None,
    prior_model_calls: int = 0,
    driver_override: RecordedAgentDriver | None = None,
) -> LoopOutcome:
    """基于单一 AgentDriver 适配器与统一外层 1C 提交循环的 Harness 执行引擎。"""
    cfg, state, tb = deps.run_config, deps.state, deps.resolved_toolset
    trigger_tokens, target_tokens = cfg.compaction_thresholds()
    keep_tokens = cfg.compaction_keep_tokens()
    extra_caps = tuple(getattr(tb, "capabilities", ()) or ())
    extra_toolsets = tuple(getattr(tb, "extra_toolsets", ()) or ())
    summarizer = SummarizingCompaction(
        model=deps.summary_model,
        keep_tokens=keep_tokens,
        keep_user_messages=True,
        incremental=True,
        receipts=True,
    )
    sliding_fallback = SlidingWindowCompaction(
        keep_tokens=keep_tokens,
        preserve_first_user_message=True,
        receipts=True,
    )
    semantic_chain: list[AbstractCapability[Any]] = (
        [InContextCompaction(), summarizer, sliding_fallback] if deps.summary_model is None else [summarizer, sliding_fallback]
    )
    semantic_compactor = FallbackCompaction(fallback_chain=semantic_chain)
    compaction_tiers: list[AbstractCapability[Any]] = [
        _CollapseStaleAttachments(),
        DeduplicateFileReads(file_key=_workspace_file_key),
        ClearToolResults(keep_turns=0, min_clear_tokens=2_000),
        semantic_compactor,
    ]
    tiered_compaction = (
        _AdaptiveTieredCompaction(tiers=compaction_tiers, target_tokens=target_tokens)
        if target_tokens is not None
        else _AdaptiveTieredCompaction(tiers=compaction_tiers, target_fraction=0.55)
    )
    threshold_cap = CompactionThreshold(tokens=trigger_tokens) if trigger_tokens is not None else CompactionThreshold(fraction=0.80)
    capabilities: list[AbstractCapability[Any]] = [
        *extra_caps,
        ClampOversizedMessages(max_part_tokens=_CLAMP_MAX_PART_TOKENS),
        threshold_cap,
        CompactOnRequest(min_tokens=16_000, max_per_run=6),
        tiered_compaction,
        SemanticLivenessCapability(
            window_steps=deps.settings.run.stagnation_window_steps,
            strike2_window_steps=deps.settings.run.stagnation_strike2_window_steps,
            error_collision_threshold=deps.settings.run.stagnation_error_collision_threshold,
            min_window_tokens=deps.settings.run.stagnation_min_window_tokens,
        ),
        _make_loop_capability(),
        WrapUpAtLimits(),
        ContextAndSteeringCapability(),
        ToolGovernanceCapability(),
    ]
    if tb.deferred_tool_names:
        capabilities.append(ToolSearch(strategy=make_cjk_tool_search(tb.tool_specs), max_results=10))
    agent = Agent(
        model,
        deps_type=HarnessDeps,
        instructions=deps.static_system_prompt,
        output_type=[str, DeferredToolRequests, None],
        toolsets=[tb.toolset, *extra_toolsets],
        capabilities=capabilities,
        retries=AgentRetries(tools=50, output=1),
        end_strategy="graceful",
    )
    bridge = AGUIEventBridge(
        sessions=deps.sessions,
        run_id=cfg.run_id,
        thread_id=deps.ag_ui_thread_id,
        protocol_run_id=deps.protocol_run_id,
        attempt=deps.attempt,
        publish_text=publish_text,
        publish_reasoning=publish_reasoning,
        flush_interval_ms=deps.settings.run.stream_flush_interval_ms,
        flush_max_chars=deps.settings.run.stream_flush_max_chars,
        redis_enabled=deps.settings.run.redis_enabled,
        suppress_run_started=suppress_run_started,
    )
    deps.active_bridge = bridge
    last_cp_id, step_index, snapshot_meta = parent_checkpoint_id, initial_step_index, cfg.snapshot_metadata()
    run_checkpoint_id: str | None = initial_run_checkpoint_id
    recorded_usage = [0, 0, 0, 0, 0, 0, 0]  # [requests, tool_calls, total, input, cached_input, output, reasoning]
    prior_cursor = state.cursor if isinstance(state.cursor, dict) else {}
    acked_steer_total = max(0, int(prior_cursor.get("acked_steer_count") or 0))
    acked_inbox_seq = max(0, int(prior_cursor.get("acked_inbox_seq") or 0))

    def _build_cursor(
        phase: CursorPhase,
        *,
        pending_tool_calls: list[dict[str, Any]] | None = None,
        guard_checked: bool = False,
    ) -> dict[str, Any]:
        return StepCursor(
            phase=phase,
            pending_tool_calls=pending_tool_calls or [],
            acked_steer_count=acked_steer_total,
            acked_inbox_seq=acked_inbox_seq,
            model_steps_used=deps.current_model_step,
            completion_guard_retries=state.completion_guard_retries,
            guard_checked=guard_checked,
        ).to_dict()

    def _usage_detail_count(usage: Any, attr_name: str, detail_keys: tuple[str, ...]) -> int:
        primary = int(getattr(usage, attr_name, 0) or 0)
        details = getattr(usage, "details", None)
        detail_val = 0
        if isinstance(details, Mapping):
            for key in detail_keys:
                raw = details.get(key)
                if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0:
                    detail_val = raw
                    break
        return max(primary, detail_val)

    def _compute_usage_deltas(usage: Any) -> tuple[int, int, int, int, int, int, int]:
        if usage is None or not deps.lease_token:
            return (0, 0, 0, 0, 0, 0, 0)
        req_total = int(getattr(usage, "requests", 0) or 0)
        tool_total = int(getattr(usage, "tool_calls", 0) or 0)
        tok_total = int(getattr(usage, "total_tokens", 0) or 0)
        in_total = int(getattr(usage, "input_tokens", 0) or 0)
        cached_total = _usage_detail_count(
            usage,
            "cache_read_tokens",
            ("cached_tokens", "cache_read_tokens", "prompt_cache_hit_tokens", "cache_read_input_tokens"),
        )
        out_total = int(getattr(usage, "output_tokens", 0) or 0)
        reason_total = _usage_detail_count(
            usage,
            "output_reasoning_tokens",
            ("reasoning_tokens", "output_reasoning_tokens"),
        )
        return (
            max(0, req_total - recorded_usage[0]),
            max(0, tool_total - recorded_usage[1]),
            max(0, tok_total - recorded_usage[2]),
            max(0, in_total - recorded_usage[3]),
            max(0, cached_total - recorded_usage[4]),
            max(0, out_total - recorded_usage[5]),
            max(0, reason_total - recorded_usage[6]),
        )

    async def _flush_usage(db: AsyncSession, usage: Any) -> None:
        d_req, d_tool, d_tok, d_in, d_cached, d_out, d_reason = _compute_usage_deltas(usage)
        if d_req or d_tool or d_tok or d_in or d_cached or d_out or d_reason:
            await record_run_usage(
                db,
                deps.attempt.run_id,
                deps.attempt,
                expected_checkpoint_id=run_checkpoint_id,
                model_calls_delta=d_req,
                tool_calls_delta=d_tool,
                total_tokens_delta=d_tok,
                input_tokens_delta=d_in,
                cached_input_tokens_delta=d_cached,
                output_tokens_delta=d_out,
                reasoning_tokens_delta=d_reason,
                rollup_root_usage=not deps.root_model_usage_settled,
            )
            if d_req or d_tok:
                deps.root_model_usage_settled = False
            recorded_usage[0] += d_req
            recorded_usage[1] += d_tool
            recorded_usage[2] += d_tok
            recorded_usage[3] += d_in
            recorded_usage[4] += d_cached
            recorded_usage[5] += d_out
            recorded_usage[6] += d_reason

    step_commit_failed = False

    async def _commit_snapshot(
        node_name: str,
        *,
        usage: Any = None,
        ack_steer_ids: Sequence[str] = (),
        acked_steer_items: Sequence[Mapping[str, Any]] = (),
        ack_inbox_ids: Sequence[str] = (),
        planned_actions: Sequence[PlannedToolActionInput] = (),
    ) -> str:
        nonlocal last_cp_id, run_checkpoint_id, step_index, step_commit_failed
        next_step = step_index + 1
        # 1. 事务外通过工作线程完成未缓存消息序列化与 SHA-256 哈希，不阻塞主事件循环与数据库行锁
        pre_items = await prepare_serialized_messages(state)
        d_req, d_tool, d_tok, d_in, d_cached, d_out, d_reason = _compute_usage_deltas(usage)
        committed_action_ids: dict[str, str] = {}

        try:
            async with deps.sessions.begin() as db:
                # 2. 事务前半段先落盘分块与步骤快照（不触碰 yp_agent_run 行锁）
                snap = await save_step_snapshot(
                    db,
                    thread_id=cfg.thread_id,
                    run_id=cfg.run_id,
                    owner_id=cfg.owner_id,
                    node_name=node_name,
                    step_index=next_step,
                    state=state,
                    lease_token=None,
                    pre_serialized_items=pre_items,
                    parent_checkpoint_id=last_cp_id,
                    metadata=snapshot_meta,
                    tenant_id=deps.attempt.tenant_id,
                )
                # 2a. 边界 1（计划提交）：同事务写入本步骤待追踪的有副作用工具操作记录（PREPARED）
                if planned_actions:
                    prepared_rows = await prepare_planned_tool_actions(
                        db,
                        tenant_id=deps.attempt.tenant_id,
                        run_id=cfg.run_id,
                        committed_step_id=snap.id,
                        items=planned_actions,
                    )
                    committed_action_ids = {row.tool_call_id: row.id for row in prepared_rows}
                # 2b. 同事务原子确认已注入模型的收件箱事件（并清理取消墓碑前残余 pending 事件）；若后续 commit_run_step CAS 失败则随整事务回滚
                if (ack_inbox_ids or node_name == "model") and (inbox_ack_providers := iter_run_inbox_ack_providers()):
                    current_run_for_inbox = await db.get(AgentRun, cfg.run_id)
                    if current_run_for_inbox is not None:
                        for ack_provider in inbox_ack_providers:
                            await ack_provider(db, current_run_for_inbox, ack_inbox_ids)
                # 3. 事务最末尾紧贴 COMMIT 通过运行领域 commit_run_step 原子推进检查点/用量/引导确认与 AttemptRef 围栏
                if deps.attempt.token:
                    acked_count = await commit_run_step(
                        db,
                        deps.attempt,
                        snapshot_id=snap.id,
                        expected_prev_checkpoint_id=run_checkpoint_id,
                        now=shanghai_now(naive=True),
                        ack_steer_ids=ack_steer_ids,
                        model_calls_delta=d_req,
                        tool_calls_delta=d_tool,
                        total_tokens_delta=d_tok,
                        input_tokens_delta=d_in,
                        cached_input_tokens_delta=d_cached,
                        output_tokens_delta=d_out,
                        reasoning_tokens_delta=d_reason,
                        rollup_root_usage=not deps.root_model_usage_settled,
                    )
                    if d_req or d_tok:
                        deps.root_model_usage_settled = False
                    if acked_count > 0 and acked_steer_items and (source_listeners := iter_run_source_extraction_listeners()):
                        current_run = await db.get(AgentRun, cfg.run_id)
                        sources = [
                            RunSourceRecord(
                                source_type="user_steering",
                                source_id=str(item.get("id") or ""),
                                text=str(item.get("content") or ""),
                                run_id=cfg.run_id,
                                thread_id=cfg.thread_id,
                                source_version=cfg.run_id,
                                extra={
                                    "sender_user_id": item.get("sender_user_id"),
                                    "sender_name": item.get("sender_name"),
                                },
                            )
                            for item in acked_steer_items
                            if isinstance(item.get("content"), str) and item["content"].strip()
                        ]
                        if sources:
                            for listener in source_listeners:
                                try:
                                    await listener(db, current_run, sources)
                                except Exception as exc:
                                    logger.warning("引导来源提炼监听回调失败 run_id={} error_type={}", cfg.run_id, type(exc).__name__)
        except RunConflictError:
            step_commit_failed = True
            deps.fenced = True
            raise
        step_index = next_step
        recorded_usage[0] += d_req
        recorded_usage[1] += d_tool
        recorded_usage[2] += d_tok
        recorded_usage[3] += d_in
        recorded_usage[4] += d_cached
        recorded_usage[5] += d_out
        recorded_usage[6] += d_reason
        last_cp_id = snap.id
        run_checkpoint_id = snap.id
        if node_name == "model":
            deps.current_step_action_ids = committed_action_ids
        elif node_name in ("action", "control"):
            deps.current_step_action_ids = {}
        if deps.on_checkpoint is not None:
            deps.on_checkpoint(last_cp_id, step_index)
        return last_cp_id

    async def _commit_step_decision(decision: StepDecision) -> None:
        nonlocal acked_steer_total, acked_inbox_seq
        state.messages = list(decision.messages)
        if decision.acked_steer_ids:
            acked_steer_total += len(decision.acked_steer_ids)
        if decision.acked_inbox_ids:
            acked_inbox_seq += len(decision.acked_inbox_ids)
        if decision.cursor_phase is not None:
            state.cursor = _build_cursor(
                decision.cursor_phase,
                pending_tool_calls=decision.planned_calls if decision.cursor_phase == CursorPhase.TOOL_PLANNED else None,
                guard_checked=decision.guard_checked,
            )
        if decision.commit_node_name is not None:
            await _commit_snapshot(
                decision.commit_node_name,
                usage=decision.usage,
                ack_steer_ids=decision.acked_steer_ids,
                acked_steer_items=decision.acked_steer_items,
                ack_inbox_ids=decision.acked_inbox_ids,
                planned_actions=decision.planned_actions,
            )
        if decision.reset_stream_preview:
            bridge.reset_step_text()

    deferred_results = await _build_deferred_tool_results(*resume_interrupt, deps=deps) if resume_interrupt is not None else None
    if drain_event is not None and drain_event.is_set() and deferred_results is None and (can_yield_for_drain is None or can_yield_for_drain()):
        return LoopOutcome(
            checkpoint_id=run_checkpoint_id,
            messages=list(state.messages),
            state=state,
            step_index=step_index,
            yielded_for_drain=True,
        )
    await bridge.start()
    close_err: Exception | None = None
    close_cancelled = False
    active_usage: Any = None
    trace_metadata = {
        "run_id": cfg.run_id,
        "session_id": cfg.session_id,
        "owner_id": cfg.owner_id,
        "agent_id": cfg.agent_id,
        "parent_run_id": cfg.parent_run_id,
        "automation_id": cfg.automation_id,
    }
    effective_request_limit: int | None = None
    if cfg.request_limit is not None:
        effective_request_limit = int(cfg.request_limit) - max(0, int(prior_model_calls))
        if effective_request_limit <= 0:
            raise UsageLimitExceeded("运行累计模型请求次数已达上限")
    if driver_override is not None:
        deps.preview_only = True
    step_input = DriverStepInput(
        cursor=dict(state.cursor) if isinstance(state.cursor, Mapping) else {},
        messages=tuple(state.messages),
        allowed_tool_names=deps.allowed_names,
        budget=StepBudget(
            remaining_requests=effective_request_limit,
            remaining_timeout_seconds=run_timeout_seconds,
            model_timeout_seconds=deps.model_timeout_seconds,
        ),
        resume_interrupt=resume_interrupt,
        preview_only=deps.preview_only,
    )
    driver: AgentDriver | RecordedAgentDriver = (
        driver_override
        if driver_override is not None
        else AgentDriver(
            agent=agent,
            deps=deps,
            bridge=bridge,
            step_input=step_input,
            deferred_results=deferred_results,
            run_timeout_seconds=run_timeout_seconds,
            trace_metadata=trace_metadata,
            on_model_step=on_model_step,
            drain_event=drain_event,
            can_yield_for_drain=can_yield_for_drain,
            has_committed_checkpoint=lambda: run_checkpoint_id is not None,
            current_step_index=lambda: step_index,
        )
    )
    try:
        async with driver:
            while True:
                decision = await driver.step()
                active_usage = driver.active_usage
                if decision is None:
                    break
                if decision.usage is not None:
                    active_usage = decision.usage
                if decision.kind == StepDecisionKind.TERMINAL:
                    return LoopOutcome(
                        checkpoint_id=run_checkpoint_id,
                        messages=list(decision.messages or state.messages),
                        state=state,
                        step_index=step_index,
                        yielded_for_drain=decision.yielded_for_drain,
                    )
                if decision.kind == StepDecisionKind.WAIT:
                    state.messages = list(decision.messages or state.messages)
                    return LoopOutcome(
                        checkpoint_id=last_cp_id,
                        messages=list(state.messages),
                        state=state,
                        step_index=step_index + 1,
                        paused_interrupt=decision.paused_interrupt,
                    )
                if decision.commit_node_name == "action":
                    async with deps.sessions() as db:
                        unresolved_actions = await list_run_unresolved_actions(
                            db,
                            tenant_id=deps.attempt.tenant_id,
                            run_id=cfg.run_id,
                        )
                    unknown_actions = [act for act in unresolved_actions if act.state == ToolActionState.UNKNOWN.value]
                    if unknown_actions:
                        source_step_id = str(unknown_actions[0].committed_step_id or last_cp_id or "")
                        return LoopOutcome(
                            checkpoint_id=last_cp_id,
                            messages=list(state.messages),
                            state=state,
                            step_index=step_index + 1,
                            paused_interrupt={
                                "kind": InterruptKind.TOOL_RECONCILIATION.value,
                                "committed_step_id": source_step_id,
                                "raw_payload": {
                                    "committed_step_id": source_step_id,
                                    "actions": [build_reconciliation_action_item(act) for act in unknown_actions],
                                },
                            },
                        )
                await _commit_step_decision(decision)
                if decision.kind == StepDecisionKind.PROPOSE_COMPLETE and decision.guard_checked:
                    return LoopOutcome(
                        checkpoint_id=last_cp_id,
                        messages=list(state.messages),
                        state=state,
                        step_index=step_index,
                    )
    except asyncio.CancelledError:
        close_cancelled = True
        deps.fenced = True
        raise
    except Exception as exc:
        close_err = exc
        if isinstance(exc, RunConflictError):
            deps.fenced = True
        raise
    finally:
        with suppress(asyncio.CancelledError, Exception):
            if active_usage is not None and not step_commit_failed and not isinstance(close_err, RunConflictError):
                async with deps.sessions.begin() as db:
                    await _flush_usage(db, active_usage)
        with suppress(asyncio.CancelledError, Exception):
            await asyncio.shield(bridge.close(error=close_err, cancelled=close_cancelled))

    return LoopOutcome(checkpoint_id=last_cp_id, messages=list(state.messages), state=state, step_index=step_index)
