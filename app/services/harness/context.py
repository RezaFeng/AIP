import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
import hashlib
from typing import Any
from uuid import uuid4

from pydantic_ai.messages import (
    BinaryContent,
    ImageUrl,
    ModelMessage,
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    TextPart,
    ThinkingPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.tools import Tool
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import ContextBudgetAllocation, ProportionalContextBudgeter
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.run import AgentRun, AgentRunMessage, RunStepSnapshot, ThreadMessageChunk
from app.services.runs.hooks import read_committed_checkpoint, register_run_state_listener, write_committed_checkpoint
from app.services.runs.lifecycle import RunConflictError
from app.services.tools.registry import ToolSpec

DEFAULT_COMPACTION_INPUT_BUDGET = 64_000
CANCELLED_CONTEXT_NOTE = (
    "[本轮由用户主动取消，以上仅为已向用户公开的未完成正文，不代表最终回答或任务已完成。"
    "尚未闭合的中间工具调用已从上下文移除，不得自动续跑旧调用。"
    "取消不撤销已发生的操作；涉及外部写入时先核实结果，结果未确认时不得重做。"
    "用户随后要求继续或追问时，结合原提问与上述正文衔接；没有生成文件不等于没有对话上下文。]"
)
_DETACHED_TOOL_NOTE = "[本轮委派的子代理已转为后台异步继续执行；其最新运行状态与已完成结果会通过会话共享黑板自动同步。]"
_INTERRUPTED_TOOL_NOTE = "[该工具调用因上一轮运行中止未完成执行；请先核实沙箱或外部状态后再决定后续操作。]"
_STATE_KEYS = ("active_skill_state", "completion_guard_retries", "liveness_state")
_CHUNK_QUERY_BATCH_SIZE = 400
STEP_CURSOR_VERSION = 1


class CursorPhase(StrEnum):
    """步骤恢复游标阶段，持久化在 RunStepSnapshot.state_json["cursor"] 中。"""

    BEFORE_MODEL = "before_model"
    TOOL_PLANNED = "tool_planned"
    WAITING = "waiting"
    CANDIDATE_OUTPUT = "candidate_output"
    COMPLETED = "completed"
    TERMINAL = "terminal"


class UnsupportedCursorVersionError(RuntimeError):
    """步骤快照中的游标版本不受当前运行时支持，必须停止推进并给出可诊断原因。"""

    def __init__(self, version: Any) -> None:
        self.version = version
        super().__init__(f"不支持的步骤游标版本: {version!r}")


@dataclass(slots=True)
class StepCursor:
    """带版本的轻量恢复游标：仅记录下一动作、待处理动作身份、等待引用、已确认输入水位与预算，不重复序列化消息历史。"""

    version: int = STEP_CURSOR_VERSION
    phase: CursorPhase = CursorPhase.BEFORE_MODEL
    pending_tool_calls: list[dict[str, Any]] = field(default_factory=list)
    wait_interrupt_kind: str | None = None
    acked_steer_count: int = 0
    acked_inbox_seq: int = 0
    model_steps_used: int = 0
    completion_guard_retries: int = 0
    guard_checked: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": int(self.version),
            "phase": self.phase.value,
            "pending_tool_calls": [dict(item) for item in self.pending_tool_calls],
            "wait_interrupt_kind": self.wait_interrupt_kind,
            "acked_steer_count": int(self.acked_steer_count),
            "acked_inbox_seq": int(self.acked_inbox_seq),
            "model_steps_used": int(self.model_steps_used),
            "completion_guard_retries": int(self.completion_guard_retries),
            "guard_checked": bool(self.guard_checked),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "StepCursor":
        ver = raw.get("version")
        if type(ver) is not int or ver != STEP_CURSOR_VERSION:
            raise UnsupportedCursorVersionError(ver)
        raw_phase = raw.get("phase")
        try:
            phase = CursorPhase(str(raw_phase))
        except ValueError as exc:
            raise UnsupportedCursorVersionError(f"phase={raw_phase!r}") from exc
        raw_calls = raw.get("pending_tool_calls")
        pending_calls = [dict(item) for item in raw_calls if isinstance(item, Mapping)] if isinstance(raw_calls, list) else []
        wait_kind = raw.get("wait_interrupt_kind")
        return cls(
            version=ver,
            phase=phase,
            pending_tool_calls=pending_calls,
            wait_interrupt_kind=str(wait_kind) if isinstance(wait_kind, str) and wait_kind else None,
            acked_steer_count=max(0, int(raw.get("acked_steer_count") or 0)),
            acked_inbox_seq=max(0, int(raw.get("acked_inbox_seq") or 0)),
            model_steps_used=max(0, int(raw.get("model_steps_used") or 0)),
            completion_guard_retries=max(0, int(raw.get("completion_guard_retries") or 0)),
            guard_checked=bool(raw.get("guard_checked", False)),
        )


def decode_step_cursor(snapshot: RunStepSnapshot) -> StepCursor:
    """单一游标解码器：存在 cursor 时严格校验版本（未知版本失败关闭）；缺失时单一路口兼容旧快照。"""
    raw_state = snapshot.state_json if isinstance(snapshot.state_json, Mapping) else {}
    if "cursor" in raw_state and raw_state["cursor"] is not None:
        raw_cursor = raw_state["cursor"]
        if not isinstance(raw_cursor, Mapping):
            raise UnsupportedCursorVersionError(type(raw_cursor).__name__)
        return StepCursor.from_dict(raw_cursor)
    guard_retries = max(0, int(raw_state.get("completion_guard_retries") or 0))
    if snapshot.pending_interrupt_json is not None:
        raw_kind = snapshot.pending_interrupt_json.get("kind") if isinstance(snapshot.pending_interrupt_json, Mapping) else None
        return StepCursor(
            phase=CursorPhase.WAITING,
            wait_interrupt_kind=str(raw_kind) if isinstance(raw_kind, str) and raw_kind else None,
            completion_guard_retries=guard_retries,
        )
    if snapshot.node_name == "completed":
        return StepCursor(phase=CursorPhase.COMPLETED, completion_guard_retries=guard_retries, guard_checked=True)
    if snapshot.node_name == "interrupted":
        return StepCursor(phase=CursorPhase.TERMINAL, completion_guard_retries=guard_retries)
    if snapshot.node_name == "model":
        return StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT, completion_guard_retries=guard_retries, guard_checked=False)
    return StepCursor(phase=CursorPhase.BEFORE_MODEL, completion_guard_retries=guard_retries)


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


def _chunk_sha256(serialized: str) -> str:
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def resolve_snapshot_messages(
    snapshot: RunStepSnapshot,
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


async def load_snapshot_messages(db: AsyncSession, snapshot: RunStepSnapshot) -> list[ModelMessage]:
    """异步双读还原步骤快照消息：分块快照批量回表 yp_thread_message_chunk，旧全量快照直接解析 messages_json。"""
    refs = snapshot.message_refs_json
    if refs is None:
        return deserialize_messages(snapshot.messages_json)
    unique_seqs = list(dict.fromkeys(int(seq) for seq in refs))
    if not unique_seqs:
        return []
    chunks_by_seq: dict[int, str] = {}
    for offset in range(0, len(unique_seqs), _CHUNK_QUERY_BATCH_SIZE):
        batch = unique_seqs[offset : offset + _CHUNK_QUERY_BATCH_SIZE]
        rows = (
            await db.execute(
                select(ThreadMessageChunk.chunk_seq, ThreadMessageChunk.message_json).where(
                    ThreadMessageChunk.tenant_id == snapshot.tenant_id,
                    ThreadMessageChunk.thread_id == snapshot.thread_id,
                    ThreadMessageChunk.is_deleted == 0,
                    ThreadMessageChunk.chunk_seq.in_(batch),
                )
            )
        ).all()
        for seq, raw_json in rows:
            chunks_by_seq[int(seq)] = raw_json
    return resolve_snapshot_messages(snapshot, chunks_by_seq)


@dataclass(slots=True)
class HarnessState:
    messages: list[ModelMessage] = field(default_factory=list)
    active_skill_state: dict[str, Any] = field(default_factory=dict)
    completion_guard_retries: int = 0
    liveness_state: dict[str, Any] = field(default_factory=dict)
    cursor: dict[str, Any] | None = None
    _serialization_cache: dict[int, tuple[ModelMessage, str, str]] = field(default_factory=dict, repr=False, compare=False)

    def to_state_json(self) -> dict[str, Any]:
        payload = {k: (dict(v) if isinstance(v, dict) else v) for k in _STATE_KEYS for v in (getattr(self, k),)}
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
        snapshot: RunStepSnapshot,
        *,
        messages: Sequence[ModelMessage] | None = None,
        chunks_by_seq: Mapping[int, str] | None = None,
    ) -> "HarnessState":
        raw = snapshot.state_json if isinstance(snapshot.state_json, dict) else {}
        resolved_messages = list(messages) if messages is not None else resolve_snapshot_messages(snapshot, chunks_by_seq)
        raw_cursor = raw.get("cursor")
        return cls(
            messages=resolved_messages,
            active_skill_state=dict(raw.get("active_skill_state") or {}),
            completion_guard_retries=int(raw.get("completion_guard_retries") or 0),
            liveness_state=dict(raw.get("liveness_state") or {}),
            cursor=dict(raw_cursor) if isinstance(raw_cursor, dict) else None,
        )


async def load_harness_state(db: AsyncSession, snapshot: RunStepSnapshot) -> HarnessState:
    """异步从步骤快照完整还原 HarnessState（兼容增量分块与历史 messages_json，并预热增量序列化缓存）。"""
    refs = snapshot.message_refs_json
    if refs is None:
        messages = deserialize_messages(snapshot.messages_json)
        return HarnessState.from_snapshot(snapshot, messages=messages)
    unique_seqs = list(dict.fromkeys(int(seq) for seq in refs))
    if not unique_seqs:
        return HarnessState.from_snapshot(snapshot, messages=[])
    chunks_by_seq: dict[int, tuple[str, str]] = {}
    for offset in range(0, len(unique_seqs), _CHUNK_QUERY_BATCH_SIZE):
        batch = unique_seqs[offset : offset + _CHUNK_QUERY_BATCH_SIZE]
        rows = (
            await db.execute(
                select(
                    ThreadMessageChunk.chunk_seq,
                    ThreadMessageChunk.message_json,
                    ThreadMessageChunk.content_sha256,
                ).where(
                    ThreadMessageChunk.tenant_id == snapshot.tenant_id,
                    ThreadMessageChunk.thread_id == snapshot.thread_id,
                    ThreadMessageChunk.is_deleted == 0,
                    ThreadMessageChunk.chunk_seq.in_(batch),
                )
            )
        ).all()
        for seq, raw_json, sha in rows:
            chunks_by_seq[int(seq)] = (raw_json, sha or _chunk_sha256(raw_json))
    restored: list[ModelMessage] = []
    cache: dict[int, tuple[ModelMessage, str, str]] = {}
    for raw_seq in refs:
        seq = int(raw_seq)
        chunk = chunks_by_seq.get(seq)
        if chunk is None:
            raise ValueError(f"步骤快照 {snapshot.id} 缺少消息分块 seq={seq}")
        raw_json, sha = chunk
        parsed = deserialize_messages(raw_json)
        restored.extend(parsed)
        if len(parsed) == 1:
            msg = parsed[0]
            cache[id(msg)] = (msg, raw_json, sha)
    state = HarnessState.from_snapshot(snapshot, messages=restored)
    state._serialization_cache = cache
    return state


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
        run: AgentRun,
        tools: Sequence[Tool[Any]],
        *,
        tool_specs: Mapping[str, ToolSpec] | None = None,
        extra_tool_names: Sequence[str] = (),
        context_window: int | None = None,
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

    def compaction_thresholds(self) -> tuple[int | None, int | None]:
        """返回原生 CompactionThreshold 与 TieredCompaction 的阈值；未知窗口返回 (None, None) 交由原生溢出自愈接管。"""
        base = self.input_budget()
        if base is None:
            return None, None
        trigger = max(MIN_CONTEXT_INPUT_TOKENS, int(base * 0.80))
        target = max(MIN_CONTEXT_INPUT_TOKENS // 2, min(int(base * 0.55), trigger - 128))
        return trigger, target

    def compaction_keep_tokens(self) -> int:
        """摘要/滑窗压缩时按 token 预算保留的近期工作记忆尾部，避免按固定消息条数失真。"""
        base = self.input_budget()
        if base is None:
            return 16_000
        return min(32_000, max(8_000, int(base * 0.20)))

    def context_budget(self, budgeter: ProportionalContextBudgeter | None = None) -> ContextBudgetAllocation:
        """按模型上下文窗口动态比例分配记忆/黑板/时间线预算（零硬编码条数上限）。"""
        active = budgeter or ProportionalContextBudgeter()
        return active.allocate(self.input_budget(), context_window=self.context_window)

    def snapshot_metadata(self) -> dict[str, Any]:
        return {"run_id": self.run_id, "owner_id": self.owner_id, "model_id": self.model_id, "tool_count": len(self.tool_names)}


async def _resolve_snapshot_tenant_id(db: AsyncSession, *, run_id: str, tenant_id: int | None) -> int:
    if tenant_id is not None:
        return int(tenant_id)
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None:
        return int(scope.tenant_id)
    if run_id:
        run_tid = await db.scalar(select(AgentRun.tenant_id).where(AgentRun.id == run_id).limit(1))
        if run_tid is not None:
            return int(run_tid)
    raise RuntimeError(f"无法解析步骤快照租户上下文：未提供 tenant_id、当前无租户作用域且运行 {run_id!r} 不存在")


def _serialize_uncached_batch_sync(
    uncached: list[tuple[int, ModelMessage]],
) -> list[tuple[int, str, str]]:
    """纯 CPU 同步消息归一化、Pydantic JSON 序列化与 SHA-256 计算（供 asyncio.to_thread 卸载出主事件循环）。"""
    results: list[tuple[int, str, str]] = []
    for idx, msg in uncached:
        normalized_msg = replace(msg, instructions=None) if isinstance(msg, ModelRequest) and msg.instructions is not None else msg
        raw_msg = serialize_single_message(normalized_msg)
        sha = _chunk_sha256(raw_msg)
        results.append((idx, raw_msg, sha))
    return results


async def prepare_serialized_messages(state: HarnessState) -> list[tuple[str, str]]:
    """在事务外预先完成未命中缓存的消息序列化与哈希计算，避免在主事件循环与数据库事务内阻塞 CPU。"""
    prev_cache = state._serialization_cache
    total = len(state.messages)
    serialized_slots: list[tuple[str, str] | None] = [None] * total
    uncached: list[tuple[int, ModelMessage]] = []
    next_cache: dict[int, tuple[ModelMessage, str, str]] = {}

    for idx, msg in enumerate(state.messages):
        msg_id = id(msg)
        cached = prev_cache.get(msg_id)
        if cached is not None and cached[0] is msg:
            raw_msg, sha = cached[1], cached[2]
            serialized_slots[idx] = (raw_msg, sha)
            next_cache[msg_id] = (msg, raw_msg, sha)
        else:
            uncached.append((idx, msg))

    if uncached:
        computed = await asyncio.to_thread(_serialize_uncached_batch_sync, uncached)
        for idx, raw_msg, sha in computed:
            msg = state.messages[idx]
            serialized_slots[idx] = (raw_msg, sha)
            next_cache[id(msg)] = (msg, raw_msg, sha)

    state._serialization_cache = next_cache
    return [slot for slot in serialized_slots if slot is not None]


async def save_step_snapshot(
    db: AsyncSession,
    *,
    thread_id: str,
    run_id: str,
    owner_id: int,
    node_name: str,
    step_index: int,
    state: HarnessState,
    lease_token: str | None = None,
    pre_serialized_items: list[tuple[str, str]] | None = None,
    parent_checkpoint_id: str | None = None,
    pending_interrupt: dict[str, Any] | None = None,
    metadata: dict[str, Any] | None = None,
    snapshot_id: str | None = None,
    tenant_id: int | None = None,
) -> RunStepSnapshot:
    resolved_tenant_id = await _resolve_snapshot_tenant_id(db, run_id=run_id, tenant_id=tenant_id)
    serialized_items = list(pre_serialized_items) if pre_serialized_items is not None else await prepare_serialized_messages(state)

    message_refs: list[int] = []
    if serialized_items:
        sha_to_seq: dict[str, int] = {}
        # 优先复用同线程前驱快照已有分块引用，减少无谓扫描并保持前驱引用稳定
        if parent_checkpoint_id:
            parent_row = (
                await db.execute(
                    select(RunStepSnapshot.thread_id, RunStepSnapshot.message_refs_json).where(
                        RunStepSnapshot.id == parent_checkpoint_id,
                        RunStepSnapshot.tenant_id == resolved_tenant_id,
                        RunStepSnapshot.is_deleted == 0,
                    )
                )
            ).first()
            if parent_row is not None and parent_row[0] == thread_id and isinstance(parent_row[1], list) and parent_row[1]:
                parent_seqs = list(dict.fromkeys(int(seq) for seq in parent_row[1]))
                for offset in range(0, len(parent_seqs), _CHUNK_QUERY_BATCH_SIZE):
                    batch = parent_seqs[offset : offset + _CHUNK_QUERY_BATCH_SIZE]
                    existing_parent = (
                        await db.execute(
                            select(ThreadMessageChunk.chunk_seq, ThreadMessageChunk.content_sha256).where(
                                ThreadMessageChunk.tenant_id == resolved_tenant_id,
                                ThreadMessageChunk.thread_id == thread_id,
                                ThreadMessageChunk.is_deleted == 0,
                                ThreadMessageChunk.chunk_seq.in_(batch),
                            )
                        )
                    ).all()
                    for seq, sha in existing_parent:
                        if isinstance(sha, str) and sha and sha not in sha_to_seq:
                            sha_to_seq[sha] = int(seq)

        missing_shas = list(dict.fromkeys(sha for _, sha in serialized_items if sha not in sha_to_seq))
        if missing_shas:
            for offset in range(0, len(missing_shas), _CHUNK_QUERY_BATCH_SIZE):
                batch_shas = missing_shas[offset : offset + _CHUNK_QUERY_BATCH_SIZE]
                existing_rows = (
                    await db.execute(
                        select(ThreadMessageChunk.chunk_seq, ThreadMessageChunk.content_sha256)
                        .where(
                            ThreadMessageChunk.tenant_id == resolved_tenant_id,
                            ThreadMessageChunk.thread_id == thread_id,
                            ThreadMessageChunk.is_deleted == 0,
                            ThreadMessageChunk.content_sha256.in_(batch_shas),
                        )
                        .order_by(ThreadMessageChunk.chunk_seq.asc())
                    )
                ).all()
                for seq, sha in existing_rows:
                    if isinstance(sha, str) and sha and sha not in sha_to_seq:
                        sha_to_seq[sha] = int(seq)

        to_insert_indices = [idx for idx, (_, sha) in enumerate(serialized_items) if sha not in sha_to_seq]
        if to_insert_indices:
            bind = db.get_bind()
            if bind is not None and bind.dialect.name == "postgresql":
                await db.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                    {"lock_key": f"thread_chunk:{resolved_tenant_id}:{thread_id}"},
                )
                recheck_shas = list(dict.fromkeys(serialized_items[idx][1] for idx in to_insert_indices if serialized_items[idx][1] not in sha_to_seq))
                for offset in range(0, len(recheck_shas), _CHUNK_QUERY_BATCH_SIZE):
                    batch_shas = recheck_shas[offset : offset + _CHUNK_QUERY_BATCH_SIZE]
                    locked_rows = (
                        await db.execute(
                            select(ThreadMessageChunk.chunk_seq, ThreadMessageChunk.content_sha256)
                            .where(
                                ThreadMessageChunk.tenant_id == resolved_tenant_id,
                                ThreadMessageChunk.thread_id == thread_id,
                                ThreadMessageChunk.is_deleted == 0,
                                ThreadMessageChunk.content_sha256.in_(batch_shas),
                            )
                            .order_by(ThreadMessageChunk.chunk_seq.asc())
                        )
                    ).all()
                    for seq, sha in locked_rows:
                        if isinstance(sha, str) and sha and sha not in sha_to_seq:
                            sha_to_seq[sha] = int(seq)
                to_insert_indices = [idx for idx in to_insert_indices if serialized_items[idx][1] not in sha_to_seq]
            if to_insert_indices:
                max_seq = await db.scalar(
                    select(func.coalesce(func.max(ThreadMessageChunk.chunk_seq), 0)).where(
                        ThreadMessageChunk.tenant_id == resolved_tenant_id,
                        ThreadMessageChunk.thread_id == thread_id,
                    )
                )
                next_seq = int(max_seq or 0)
                for idx in to_insert_indices:
                    raw_msg, sha = serialized_items[idx]
                    if sha in sha_to_seq:
                        continue
                    next_seq += 1
                    db.add(
                        ThreadMessageChunk(
                            tenant_id=resolved_tenant_id,
                            thread_id=thread_id,
                            chunk_seq=next_seq,
                            run_id=run_id,
                            message_json=raw_msg,
                            byte_size=len(raw_msg.encode("utf-8")),
                            content_sha256=sha,
                        )
                    )
                    sha_to_seq[sha] = next_seq

        message_refs = [sha_to_seq[sha] for _, sha in serialized_items]

    snap = RunStepSnapshot(
        id=snapshot_id or str(uuid4()),
        tenant_id=resolved_tenant_id,
        thread_id=thread_id,
        run_id=run_id,
        owner_id=owner_id,
        parent_checkpoint_id=parent_checkpoint_id,
        node_name=node_name,
        step_index=step_index,
        messages_json="",
        message_refs_json=message_refs,
        state_json=state.to_state_json(),
        pending_interrupt_json=pending_interrupt,
        metadata_json=metadata,
    )
    db.add(snap)
    await db.flush()
    if lease_token is not None:
        fenced_run_id = await db.scalar(
            select(AgentRun.id).where(
                AgentRun.id == run_id,
                AgentRun.lease_token == lease_token,
                AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
            )
        )
        if fenced_run_id is None:
            raise RunConflictError("运行执行世代围栏已失效，拒绝写入过期快照")
    return snap


async def load_step_snapshot(db: AsyncSession, checkpoint_id: str, *, thread_id: str | None = None) -> RunStepSnapshot | None:
    snap = await db.get(RunStepSnapshot, checkpoint_id)
    return None if (snap is None or snap.is_deleted != 0 or (thread_id is not None and snap.thread_id != thread_id)) else snap


async def load_latest_thread_snapshot(db: AsyncSession, thread_id: str, *, run_ids: Sequence[str] | None = None) -> RunStepSnapshot | None:
    stmt = select(RunStepSnapshot).where(RunStepSnapshot.thread_id == thread_id, RunStepSnapshot.is_deleted == 0)
    if run_ids is not None:
        if not run_ids:
            return None
        stmt = stmt.where(RunStepSnapshot.run_id.in_(list(run_ids)))
    return await db.scalar(stmt.order_by(RunStepSnapshot.create_time.desc(), RunStepSnapshot.step_index.desc(), RunStepSnapshot.id.desc()).limit(1))


def _is_user_request(message: ModelMessage) -> bool:
    return isinstance(message, ModelRequest) and any(isinstance(p, UserPromptPart) for p in message.parts)


def _has_tool_returns(message: ModelMessage) -> bool:
    return isinstance(message, ModelRequest) and any(isinstance(p, ToolReturnPart) for p in message.parts)


def strip_unclosed_trailing_tool_calls(messages: list[ModelMessage]) -> list[ModelMessage]:
    return _strip_unclosed_trailing_tool_calls(messages)


def _strip_unclosed_trailing_tool_calls(messages: list[ModelMessage]) -> list[ModelMessage]:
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


async def persist_closed_interrupted_snapshot(
    db: AsyncSession,
    run: AgentRun,
    *,
    state: HarnessState | None = None,
    parent_checkpoint_id: str | None = None,
    step_index: int = 0,
    partial_text: str = "",
    detached_text: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> RunStepSnapshot | None:
    """在单库 ACID 事务中为失败/超时/取消/转后台终态持久化唯一闭合 RunStepSnapshot 并推进会话检查点指针。"""
    if run.failure_code == "checkpoint_mismatch":
        return None
    if run.checkpoint_id and (cp := await load_step_snapshot(db, run.checkpoint_id, thread_id=run.thread_id)) is not None:
        if cp.run_id == run.id and cp.pending_interrupt_json is None and cp.node_name in ("interrupted", "completed"):
            return cp

    if state is None:
        run_snap = (
            await load_step_snapshot(db, run.checkpoint_id, thread_id=run.thread_id)
            if run.checkpoint_id
            else await load_latest_thread_snapshot(db, run.thread_id, run_ids=(run.id,))
        )
        if run_snap is not None and run_snap.run_id == run.id:
            base_state, parent_checkpoint_id, step_index = await load_harness_state(db, run_snap), run_snap.id, run_snap.step_index
        else:
            cp_id = await read_committed_checkpoint(db, run)
            prior = await load_step_snapshot(db, cp_id, thread_id=run.thread_id) if cp_id else await load_latest_thread_snapshot(db, run.thread_id)
            if cp_id is not None and prior is None:
                return None
            base_state = await load_harness_state(db, prior) if prior is not None else HarnessState()
            parent_checkpoint_id = prior.id if prior is not None else None
            if user_text := await db.scalar(select(AgentRunMessage.content).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER)):
                base_state.messages.append(ModelRequest(parts=[UserPromptPart(content=user_text)]))
    else:
        base_state = state

    base_state.messages = close_interrupted_messages(
        base_state.messages,
        state=RunState(run.state),
        failure_code=run.failure_code,
        partial_text=partial_text,
        detached_text=detached_text,
    )
    base_state.cursor = StepCursor(
        phase=CursorPhase.COMPLETED if detached_text is not None else CursorPhase.TERMINAL,
        completion_guard_retries=base_state.completion_guard_retries,
        guard_checked=detached_text is not None,
    ).to_dict()
    snap = await save_step_snapshot(
        db,
        thread_id=run.thread_id,
        run_id=run.id,
        owner_id=run.owner_id,
        node_name="completed" if detached_text is not None else "interrupted",
        step_index=step_index + 1,
        state=base_state,
        parent_checkpoint_id=parent_checkpoint_id,
        metadata=metadata or {"run_id": run.id, "owner_id": run.owner_id, "model_id": run.model_id},
        tenant_id=run.tenant_id,
    )
    await db.execute(update(AgentRun).where(AgentRun.id == run.id).values(checkpoint_id=snap.id).execution_options(synchronize_session=False))
    run.checkpoint_id = snap.id
    await write_committed_checkpoint(db, run, snap.id)
    return snap


async def fork_checkpoint_state(
    db: AsyncSession,
    source_thread_id: str,
    source_checkpoint_id: str,
    new_thread_id: str,
    *,
    owner_id: int | None = None,
    expected_run_id: str | None = None,
    allow_intermediate: bool = False,
) -> tuple[str, list[ModelMessage]]:
    """在同一数据库事务内从源步骤快照克隆完整消息与技能激活状态到新线程。"""
    snap = await load_step_snapshot(db, source_checkpoint_id, thread_id=source_thread_id)
    if snap is None or snap.pending_interrupt_json is not None or (expected_run_id is not None and snap.run_id != expected_run_id):
        raise ValueError("来源终态检查点不可用或状态不完整")
    messages = await load_snapshot_messages(db, snap)
    is_terminal = snap.node_name in ("completed", "seed") or (
        snap.node_name in ("model", "guard") and bool(messages) and isinstance(messages[-1], ModelResponse) and not messages[-1].tool_calls
    )
    if not allow_intermediate and not is_terminal:
        raise ValueError("来源终态检查点不可用或状态不完整")
    if allow_intermediate:
        messages = _strip_unclosed_trailing_tool_calls(messages)
    # 剥离源会话的 WorkspaceRef，避免分支新会话首次运行时被 pydantic_ai 误判为跨工作区不匹配。
    messages = [replace(msg, workspace_ref=None) if isinstance(msg, ModelResponse) and msg.workspace_ref is not None else msg for msg in messages]
    raw = snap.state_json if isinstance(snap.state_json, dict) else {}
    cloned = HarnessState(messages=messages, active_skill_state=dict(raw.get("active_skill_state") or {}))
    seeded = await save_step_snapshot(
        db,
        thread_id=new_thread_id,
        run_id=snap.run_id,
        owner_id=owner_id if owner_id is not None else snap.owner_id,
        node_name="seed",
        step_index=0,
        state=cloned,
        parent_checkpoint_id=source_checkpoint_id,
        metadata={"forked_from_thread_id": source_thread_id, "forked_from_checkpoint_id": source_checkpoint_id, "source_run_id": snap.run_id},
        tenant_id=snap.tenant_id,
    )
    return seeded.id, messages


def build_user_prompt_content(text: str, image_blocks: Sequence[str | BinaryContent | ImageUrl] = ()) -> str | list[str | BinaryContent | ImageUrl]:
    """将文本输入与原生多模态块组合为 Pydantic AI UserPromptPart 内容。"""
    if not image_blocks:
        return text
    return [text, *image_blocks]


def sanitize_messages_for_model(messages: Sequence[ModelMessage]) -> list[ModelMessage]:
    """清理跨轮 ThinkingPart 与私密签名字段，保留当前轮内工具轨迹所需的思考上下文。"""
    last_human = next((i for i in range(len(messages) - 1, -1, -1) if _is_user_request(messages[i])), -1)
    result: list[ModelMessage] = []
    for idx, msg in enumerate(messages):
        if isinstance(msg, ModelResponse):
            in_turn = last_human >= 0 and idx > last_human
            if in_turn:
                new_parts = [replace(p, signature=None) if isinstance(p, ThinkingPart) and p.signature is not None else p for p in msg.parts]
            else:
                new_parts = [p for p in msg.parts if not isinstance(p, ThinkingPart)]
            stripped = {"signature"} if in_turn else {"reasoning_content", "thought_signature", "signature"}
            raw_d = msg.provider_details
            details = ({k: v for k, v in raw_d.items() if k not in stripped} or None) if isinstance(raw_d, dict) and raw_d else raw_d
            if new_parts != list(msg.parts) or details != raw_d:
                msg = replace(msg, parts=new_parts, provider_details=details)
        result.append(msg)
    return result


async def _on_terminal_run_close_snapshot(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    del now
    if db.info.get("_harness_snapshot_closed_run_id") == run.id:
        return
    if state in (RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT):
        await persist_closed_interrupted_snapshot(db, run)
    elif state == RunState.COMPLETED and run.checkpoint_id is None:
        detached_text = await db.scalar(select(AgentRunMessage.content).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))
        await persist_closed_interrupted_snapshot(db, run, detached_text=detached_text or "")


register_run_state_listener("harness_closed_snapshot", _on_terminal_run_close_snapshot)
