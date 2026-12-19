# -*- coding: utf-8 -*-
"""Harness 纯推理状态编解码（StateCodec）与 L0-L5 上下文预算装配器（ContextBuilder）。

严格零数据库、零 ORM、零 Redis、零外部副作用依赖。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import hashlib
from typing import Any

from pydantic_ai.messages import (
    ModelMessage,
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    TextPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.tools import Tool

from app.core.context_budget import (
    CompactionPolicy,
    ContextBudgetAllocation,
    DEFAULT_COMPACTION_POLICY,
    DEFAULT_CONTEXT_WINDOW,
    ProportionalContextBudgeter,
)
from app.core.enums.run import RunState
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS

DEFAULT_COMPACTION_INPUT_BUDGET = 64_000
CANCELLED_CONTEXT_NOTE = (
    "[本轮由用户主动取消，以上仅为已向用户公开的未完成正文，不代表最终回答或任务已完成。"
    "尚未闭合的中间工具调用已从上下文移除，不得自动续跑旧调用。"
    "取消不撤销已发生的操作；涉及外部写入时先核实结果，结果未确认时不得重做。"
    "用户随后要求继续或追问时，结合原提问与上述正文衔接；没有生成文件不等于没有对话上下文。]"
)
_DETACHED_TOOL_NOTE = "[本轮委派的子代理已转为后台异步继续执行；其最新运行状态与已完成结果会通过会话共享黑板自动同步。]"
_INTERRUPTED_TOOL_NOTE = "[该工具调用因上一轮运行中止未完成执行；请先核实沙箱或外部状态后再决定后续操作。]"
_STATE_KEYS = ("active_skill_state", "completion_guard_retries", "liveness_state", "unconfirmed_writes")
_IMAGE_URL_TOKENS = 1024
_MESSAGE_FRAMING_TOKENS = 8
_SERIALIZATION_PER_MSG_TOKENS = 6


class ModelExecutionTimeout(TimeoutError):
    pass


class ModelProviderTimeout(TimeoutError):
    pass


def serialize_messages(messages: Sequence[ModelMessage]) -> str:
    return ModelMessagesTypeAdapter.dump_json(list(messages)).decode("utf-8")


def deserialize_messages(raw: str | None) -> list[ModelMessage]:
    return list(ModelMessagesTypeAdapter.validate_json(raw)) if raw else []


def serialize_single_message(message: ModelMessage) -> str:
    return ModelMessagesTypeAdapter.dump_json([message]).decode("utf-8")


def chunk_sha256(serialized: str) -> str:
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def resolve_snapshot_messages(
    snapshot: Any,
    chunks_by_seq: Mapping[int, str] | None = None,
) -> list[ModelMessage]:
    """同步双读还原快照消息：message_refs_json 非空时按 chunk_seq 还原，旧快照（None）无缝回退解析 messages_json。"""
    refs = snapshot.message_refs_json
    if refs is None:
        return deserialize_messages(snapshot.messages_json)
    if not refs:
        return []
    if chunks_by_seq is None:
        return deserialize_messages(snapshot.messages_json)
    restored: list[ModelMessage] = []
    for raw_seq in refs:
        seq = int(raw_seq)
        chunk_raw = chunks_by_seq.get(seq)
        if chunk_raw is None:
            raise ValueError(f"步骤快照 {snapshot.id} 缺少消息分块 seq={seq}")
        restored.extend(deserialize_messages(chunk_raw))
    return restored


@dataclass(slots=True)
class HarnessState:
    messages: list[ModelMessage] = field(default_factory=list)
    active_skill_state: dict[str, Any] = field(default_factory=dict)
    completion_guard_retries: int = 0
    liveness_state: dict[str, Any] = field(default_factory=dict)
    unconfirmed_writes: list[dict[str, Any]] = field(default_factory=list)
    cursor: dict[str, Any] | None = None
    _serialization_cache: dict[int, tuple[ModelMessage, str, str]] = field(default_factory=dict, repr=False, compare=False)

    def to_state_json(self) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        for k in _STATE_KEYS:
            v = getattr(self, k)
            if isinstance(v, dict):
                payload[k] = dict(v)
            elif isinstance(v, list):
                payload[k] = [dict(item) if isinstance(item, dict) else item for item in v]
            else:
                payload[k] = v
        if self.cursor is not None:
            payload["cursor"] = dict(self.cursor)
        return payload

    def as_mapping(self) -> dict[str, Any]:
        return {"messages": self.messages, **self.to_state_json()}

    def apply_control_updates(self, updates: Mapping[str, Any]) -> None:
        if isinstance(updates.get("active_skill_state"), dict):
            self.active_skill_state = dict(updates["active_skill_state"])

    @classmethod
    def from_snapshot(
        cls,
        snapshot: Any,
        *,
        messages: Sequence[ModelMessage] | None = None,
        chunks_by_seq: Mapping[int, str] | None = None,
    ) -> "HarnessState":
        raw = snapshot.state_json if isinstance(snapshot.state_json, dict) else {}
        resolved_messages = list(messages) if messages is not None else resolve_snapshot_messages(snapshot, chunks_by_seq)
        raw_cursor = raw.get("cursor")
        raw_unconfirmed = raw.get("unconfirmed_writes")
        unconfirmed = [dict(item) for item in raw_unconfirmed if isinstance(item, Mapping)] if isinstance(raw_unconfirmed, list) else []
        return cls(
            messages=resolved_messages,
            active_skill_state=dict(raw.get("active_skill_state") or {}),
            completion_guard_retries=int(raw.get("completion_guard_retries") or 0),
            liveness_state=dict(raw.get("liveness_state") or {}),
            unconfirmed_writes=unconfirmed,
            cursor=dict(raw_cursor) if isinstance(raw_cursor, dict) else None,
        )


@dataclass(frozen=True)
class RuntimeRunConfig:
    run_id: str
    owner_id: int
    thread_id: str
    model_id: int | None
    tool_names: tuple[str, ...]
    lease_token: str | None = None
    system_prompt: str | None = None
    context_window: int | None = None
    context_window_source: str | None = None
    max_output_tokens: int | None = None
    model_name: str | None = None
    model_external_id: str | None = None
    tool_prompt_groups: tuple[str, ...] = ()
    tool_prompt_fragments: tuple[str, ...] = ()
    recursion_limit: int | None = None
    request_limit: int | None = None
    trace_id: str | None = None
    parent_run_id: str | None = None
    session_id: str | None = None
    agent_id: int | None = None
    automation_id: str | None = None
    project_instructions: str | None = None

    @classmethod
    def from_run(
        cls,
        run: Any,
        tools: Sequence[Tool[Any]],
        *,
        tool_specs: Mapping[str, Any] | None = None,
        extra_tool_names: Sequence[str] = (),
        context_window: int | None = None,
        context_window_source: str | None = None,
        model_name: str | None = None,
        model_external_id: str | None = None,
        recursion_limit: int | None = None,
        request_limit: int | None = None,
    ) -> "RuntimeRunConfig":
        names = tuple(dict.fromkeys([*(tool.name for tool in tools), *extra_tool_names]))
        specs = [spec for name in names if tool_specs is not None and (spec := tool_specs.get(name)) is not None]
        return cls(
            run_id=run.id,
            owner_id=run.owner_id,
            thread_id=run.thread_id,
            model_id=run.model_id,
            tool_names=names,
            lease_token=run.lease_token,
            system_prompt=run.agent_system_prompt,
            context_window=context_window,
            context_window_source=context_window_source,
            max_output_tokens=run.agent_max_output_tokens,
            model_name=model_name,
            model_external_id=model_external_id,
            tool_prompt_groups=tuple(dict.fromkeys(s.prompt_group for s in specs if s.prompt_group)),
            tool_prompt_fragments=tuple(dict.fromkeys(s.prompt_fragment for s in specs if s.prompt_fragment)),
            recursion_limit=recursion_limit,
            request_limit=request_limit,
            trace_id=run.trace_id,
            parent_run_id=run.parent_run_id,
            session_id=run.session_id,
            agent_id=run.agent_id,
            automation_id=run.automation_id,
            project_instructions=run.project_instructions,
        )

    def input_budget(self) -> int | None:
        if self.context_window is None:
            return None
        reserve = self.max_output_tokens if self.max_output_tokens is not None else self.context_window // 4
        budget = self.context_window - reserve - CONTEXT_OVERHEAD_TOKENS
        if budget < MIN_CONTEXT_INPUT_TOKENS:
            raise ValueError("模型上下文窗口无法容纳输出上限和最低输入空间")
        return budget

    def max_inline_attachment_tokens(self) -> int | None:
        """单轮无工具回退时的附件内联 Token 上限；未知窗口返回 None。"""
        base = self.input_budget()
        if base is None:
            return None
        return max(MIN_CONTEXT_INPUT_TOKENS // 2, int(base * 0.50))

    def effective_context_window(self, default_window: int = DEFAULT_CONTEXT_WINDOW) -> int:
        if self.context_window is not None and int(self.context_window) > 0:
            return int(self.context_window)
        return max(2048, int(default_window or DEFAULT_CONTEXT_WINDOW))

    def effective_input_budget(self, default_window: int = DEFAULT_CONTEXT_WINDOW) -> int:
        if self.context_window is not None and int(self.context_window) > 0:
            resolved = self.input_budget()
            assert resolved is not None
            return resolved
        win = self.effective_context_window(default_window)
        reserve = min(int(self.max_output_tokens), win // 2) if (self.max_output_tokens is not None and self.max_output_tokens > 0) else min(4096, win // 4)
        return max(MIN_CONTEXT_INPUT_TOKENS, win - reserve - CONTEXT_OVERHEAD_TOKENS)

    def compaction_thresholds(self, policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY) -> tuple[int | None, int | None]:
        """返回原生 CompactionThreshold 与 TieredCompaction 的阈值；显式 None 时返回 (None, None)。"""
        base = self.input_budget()
        if base is None:
            return None, None
        return policy.thresholds(base, min_input_tokens=MIN_CONTEXT_INPUT_TOKENS)

    def effective_compaction_thresholds(
        self,
        *,
        default_window: int = DEFAULT_CONTEXT_WINDOW,
        policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY,
    ) -> tuple[int, int]:
        """基于统一窗口能力与 CompactionPolicy 计算必定生效的压缩触发/目标阈值（无散落比例常量）。"""
        return policy.thresholds(
            self.effective_input_budget(default_window),
            min_input_tokens=MIN_CONTEXT_INPUT_TOKENS,
        )

    def compaction_keep_tokens(self, policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY) -> int:
        """摘要/滑窗压缩时按 token 预算保留的近期工作记忆尾部，避免按固定消息条数失真或小窗口下 keep_tokens 超过窗口。"""
        base = self.input_budget()
        if base is None:
            return 16_000
        return policy.keep_tokens(base)

    def effective_compaction_keep_tokens(
        self,
        *,
        default_window: int = DEFAULT_CONTEXT_WINDOW,
        policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY,
    ) -> int:
        return policy.keep_tokens(self.effective_input_budget(default_window))

    def compaction_clamp_part_tokens(
        self,
        *,
        default_window: int = DEFAULT_CONTEXT_WINDOW,
        policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY,
    ) -> int:
        return policy.clamp_max_part_tokens(self.effective_input_budget(default_window))

    def compaction_on_request_min_tokens(
        self,
        *,
        default_window: int = DEFAULT_CONTEXT_WINDOW,
        policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY,
    ) -> int:
        return policy.compact_on_request_min_tokens(self.effective_input_budget(default_window))

    def compaction_clear_tool_min_tokens(
        self,
        *,
        default_window: int = DEFAULT_CONTEXT_WINDOW,
        policy: CompactionPolicy = DEFAULT_COMPACTION_POLICY,
    ) -> int:
        return policy.clear_tool_min_tokens(self.effective_input_budget(default_window))

    def context_budget(self, budgeter: ProportionalContextBudgeter | None = None) -> ContextBudgetAllocation:
        """按模型上下文窗口动态比例分配记忆/黑板/时间线预算（零硬编码条数上限）。"""
        active = budgeter or ProportionalContextBudgeter()
        return active.allocate(self.input_budget(), context_window=self.context_window)

    def snapshot_metadata(self) -> dict[str, Any]:
        return {"run_id": self.run_id, "owner_id": self.owner_id, "model_id": self.model_id, "tool_count": len(self.tool_names)}


def _is_user_request(message: ModelMessage) -> bool:
    return isinstance(message, ModelRequest) and any(isinstance(p, UserPromptPart) for p in message.parts)


def _has_tool_returns(message: ModelMessage) -> bool:
    return isinstance(message, ModelRequest) and any(isinstance(p, ToolReturnPart) for p in message.parts)


def strip_unclosed_trailing_tool_calls(messages: list[ModelMessage]) -> list[ModelMessage]:
    items = list(messages)
    while items:
        last = items[-1]
        if isinstance(last, ModelResponse) and last.tool_calls:
            items.pop()
            continue
        if _has_tool_returns(last):
            idx, answered = len(items) - 1, set()
            while idx >= 0 and _has_tool_returns(items[idx]):
                answered.update(p.tool_call_id for p in items[idx].parts if isinstance(p, ToolReturnPart) and p.tool_call_id)
                idx -= 1
            if idx >= 0 and isinstance((prev_msg := items[idx]), ModelResponse) and prev_msg.tool_calls:
                expected = {tc.tool_call_id for tc in prev_msg.tool_calls if tc.tool_call_id}
                if expected and not expected.issubset(answered):
                    del items[idx:]
                    continue
        break
    return items


def close_interrupted_messages(
    messages: Sequence[ModelMessage],
    *,
    state: RunState,
    failure_code: str | None = None,
    partial_text: str = "",
    detached_text: str | None = None,
) -> list[ModelMessage]:
    """闭合异常/取消/转后台终态快照尾部的未完成工具调用并追加简洁收尾说明，保证消息序列严格合法。"""
    items = list(messages)
    last_human = next((i for i in range(len(items) - 1, -1, -1) if _is_user_request(items[i])), 0)
    last_tc = next((i for i in range(len(items) - 1, last_human - 1, -1) if isinstance((m := items[i]), ModelResponse) and m.tool_calls), None)
    closing_parts: list[ToolReturnPart] = []
    if last_tc is not None:
        ai_msg = items[last_tc]
        assert isinstance(ai_msg, ModelResponse)
        closed_ids = {p.tool_call_id for m in items[last_tc + 1 :] if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)}
        for tc in ai_msg.tool_calls:
            if tc.tool_call_id in closed_ids:
                continue
            name = tc.tool_name or "unknown"
            part = (
                ToolReturnPart(tool_name=name, content=_DETACHED_TOOL_NOTE, tool_call_id=tc.tool_call_id, outcome="success")
                if detached_text is not None
                else ToolReturnPart(
                    tool_name=name,
                    content=_INTERRUPTED_TOOL_NOTE,
                    tool_call_id=tc.tool_call_id,
                    outcome="failed",
                    metadata={"is_error": True},
                )
            )
            closing_parts.append(part)
    if closing_parts:
        items.append(ModelRequest(parts=closing_parts))

    if detached_text is not None:
        items.append(ModelResponse(parts=[TextPart(content=detached_text.strip() or "[上一轮委派的子代理已转为后台继续执行，最新进展见会话共享黑板。]")]))
        return items

    state_label = state.value if isinstance(state, RunState) else str(state)
    note = (
        CANCELLED_CONTEXT_NOTE
        if state == RunState.CANCELLED
        else (
            f"[上一轮运行未正常结束（状态={state_label}，原因={failure_code or 'interrupted'}）。"
            "此前已执行的工具结果与工作区现场已保留；请先核实当前状态并直接衔接继续，勿盲目重复已完成的写入。]"
        )
    )
    streamed = partial_text.strip()
    if not closing_parts and items and isinstance(items[-1], ModelResponse) and not items[-1].tool_calls:
        lead = (items[-1].text or "").strip() or streamed
        items[-1] = ModelResponse(parts=[TextPart(content=f"{lead}\n\n{note}" if lead else note)])
    else:
        items.append(ModelResponse(parts=[TextPart(content=f"{streamed}\n\n{note}" if streamed else note)]))
    return items
