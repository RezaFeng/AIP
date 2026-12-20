# -*- coding: utf-8 -*-
"""Runtime 步骤提交、RunStepSnapshot/ThreadMessageChunk 持久化与驱动 Harness AgentDriver 的单步执行循环。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
import json
import random
from types import EllipsisType
from typing import Any, cast
from uuid import uuid4

from loguru import logger
from pydantic_ai import (
    Agent,
    AgentRetries,
    DeferredToolRequests,
    DeferredToolResults,
    RunContext as AgentRunContext,
    ToolApproved,
    ToolDenied,
)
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
from pydantic_ai.exceptions import ApprovalRequired, ModelRetry, RetryModelRequest, UsageLimitExceeded
from pydantic_ai.messages import (
    BinaryContent,
    CompactionPart,
    ImageUrl,
    ModelMessage,
    ModelRequest,
    ModelResponse,
    RetryFeedbackPart,
    SystemPromptPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestContext, ModelRequestParameters, StreamedResponse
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
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import ColumnElement

from app.core.context_budget import (
    DEFAULT_COMPACTION_POLICY,
    ContextAssemblyReport,
    ContextFragment,
    ContextLayer,
    ContextVisibilityScope,
    estimate_tokens,
)
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCallRole
from app.core.enums.run import (
    InterruptKind,
    RunExecutionPhase,
    RunState,
    RunTriggerSource,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import ToolAuthReason
from app.core.security import ExecutionPrincipal, build_execution_principal_from_run
from app.core.settings import AppSettings, WorkerSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot, RunToolAction, ThreadMessageChunk
from app.services.auth.approvals import (
    ApprovedActionEvidence,
    allowed_session_tools,
    approval_preview,
    build_action_binding_payload,
    canonicalize_tool_arguments,
)
from app.services.auth.authorization import (
    compose_tool_authorization,
    resolve_run_policy_facts,
    tighten_authorization_decisions,
)
from app.services.harness.context import (
    AssembledModelRequest as AssembledModelRequest,
    assemble_model_request_context as assemble_model_request_context,
    build_user_prompt_content as build_user_prompt_content,
    estimate_remaining_inbox_budget,
    estimate_wire_request_input_tokens,
    sanitize_messages_for_model as sanitize_messages_for_model,
)
from app.services.harness.decisions import (
    PLAN_TOOL_NAMES,
    DecisionPolicy,
    DriverStepInput,
    LoopOutcome,
    PreviewToolExecutionBlockedError,
    StagnationAlertPause,
    StepBudget,
    StepDecision,
    StepDecisionKind,
    check_model_output,
    ensure_liveness_state,
    evaluate_completion_guard_step,
    extract_edit_target,
    extract_root_budget_rejection_status,
    format_inbox_event_content,
    is_edit_tool,
    is_error_tool_return,
    normalize_error_signature,
    stable_digest,
    workspace_file_key,
)
from app.services.harness.driver import (
    AgentDriver,
    RecordedAgentDriver,
    WireBudgetEnforcingModel,
    coalesce_request_metadata,
    extract_response_total_tokens,
)
from app.services.harness.prompts import build_system_prompt
from app.services.harness.state import (
    HarnessState,
    RuntimeRunConfig,
    chunk_sha256,
    close_interrupted_messages,
    deserialize_messages,
    resolve_snapshot_messages,
    serialize_single_message,
    strip_unclosed_trailing_tool_calls,
)
from app.services.providers.dialects import ModelRetryWindowExpired, classify_model_failure
from app.services.providers.gateway import (
    MODEL_RETRY_WINDOW_SECONDS,
    model_retry_hint,
)
from app.core.execution import RootBudgetExceededError
from app.services.runtime.attempts import (
    AttemptRef,
    RunningEventDraft as RunningEventDraft,
    STANDARD_AG_UI_EVENT_TYPES as STANDARD_AG_UI_EVENT_TYPES,
    append_ag_ui_events as append_ag_ui_events,
    append_running_event as append_running_event,
    append_running_events as append_running_events,
    append_system_ag_ui_events as append_system_ag_ui_events,
    attempt_where_clauses,
    build_ag_ui_draft as build_ag_ui_draft,
    count_ag_ui_events as count_ag_ui_events,
    count_ag_ui_events_batch as count_ag_ui_events_batch,
    flush_post_commit_signals,
    load_ag_ui_frames_by_runs as load_ag_ui_frames_by_runs,
    mark_root_model_call_unknown,
    max_ag_ui_seq as max_ag_ui_seq,
    max_ag_ui_seqs_batch as max_ag_ui_seqs_batch,
    persist_run_task_list as persist_run_task_list,
    pop_post_commit_signals,
    queue_run_notification,
    release_root_model_call,
    replay_ag_ui_events as replay_ag_ui_events,
    replay_ag_ui_frames as replay_ag_ui_frames,
    replay_published_artifact_events as replay_published_artifact_events,
    reserve_root_model_call,
    resolve_root_run_id,
    settle_root_model_usage,
    settle_root_step,
)
from app.services.runtime.contracts import (
    STEP_CURSOR_VERSION as STEP_CURSOR_VERSION,
    CursorPhase as CursorPhase,
    RunConflictError,
    RunSourceRecord,
    StepCursor as StepCursor,
    UnsupportedCursorVersionError as UnsupportedCursorVersionError,
    iter_run_inbox_ack_providers,
    iter_run_inbox_delivery_providers,
    iter_run_source_extraction_listeners,
    iter_wire_request_enrichers,
    read_committed_checkpoint,
    register_run_state_listener,
    unregister_run_state_listener,
    write_committed_checkpoint,
)
from app.services.runtime.interrupts import build_native_ask_user_result, compute_approval_interrupt_expiry
from app.services.runtime.lifecycle import (
    bind_terminal_closed_checkpoint,
    decode_step_cursor,
    peek_run_steering,
)
from app.services.runtime.streaming.ag_ui import AGUIEventBridge
from app.services.tools.bindings import (
    ResolvedToolset,
    ToolResolver,
    ToolSpec,
    format_deferred_resume_result,
    prompt_groups_for_tool_names,
)
from app.services.tools.execution import make_cjk_tool_search
from app.services.tools.invocation import (
    PlannedToolActionInput,
    apply_action_approval_decision,
    build_reconciliation_action_item,
    list_run_unresolved_actions,
    prepare_planned_tool_actions,
    run_governed_tool_call,
    settle_unstarted_action,
)


@dataclass(slots=True)
class RunExecutionContext:
    sessions: async_sessionmaker[AsyncSession]
    run: AgentRun
    attempt: AttemptRef
    model: Model
    catalog_model: ModelCatalog | None
    resolved_toolset: ResolvedToolset
    interrupt: RunInterrupt | None
    session_allowed_names: frozenset[str]
    input_content: str | list[str | BinaryContent | ImageUrl]
    runtime_config: RuntimeRunConfig
    resume: bool
    resolve_tools: ToolResolver | None
    settings: AppSettings
    cancel_poll_seconds: float | None = None
    timeout_seconds: float | None = None
    summary_model: Model | None = None
    context_messages: list[ModelRequest] = field(default_factory=list)
    deadline: float | None = None
    step_counter: int = 0
    active_state: HarnessState | None = None
    last_checkpoint_id: str | None = None
    last_step_index: int = 0
    active_deps: HarnessDeps | None = None
    drain_event: asyncio.Event | None = None
    input_message_id: int | None = None
    drain_snapshot: RunStepSnapshot | None = None

    @property
    def run_id(self) -> str:
        return self.run.id

    @property
    def lease_token(self) -> str:
        return self.attempt.token

    @property
    def thread_id(self) -> str:
        return self.run.thread_id

    @property
    def tool_specs(self) -> Mapping[str, ToolSpec]:
        return self.resolved_toolset.tool_specs

    def current_partial_text(self) -> str:
        bridge: AGUIEventBridge | None = self.active_deps.active_bridge if self.active_deps is not None else None
        return bridge.current_step_text if bridge is not None else ""


@dataclass(slots=True)
class PreparedExecution:
    state: HarnessState
    parent_checkpoint_id: str | None
    step_index: int
    resume_interrupt: tuple[RunInterrupt, dict[str, Any]] | None = None
    resumed_from_drain: bool = False
    resumed_cursor: StepCursor | None = None


async def commit_run_step(
    db: AsyncSession,
    attempt: AttemptRef,
    *,
    snapshot_id: str,
    expected_prev_checkpoint_id: str | None,
    now: datetime | None = None,
    ack_steer_ids: Sequence[str] = (),
    model_calls_delta: int = 0,
    tool_calls_delta: int = 0,
    total_tokens_delta: int = 0,
    input_tokens_delta: int = 0,
    cached_input_tokens_delta: int = 0,
    output_tokens_delta: int = 0,
    reasoning_tokens_delta: int = 0,
    rollup_root_usage: bool = True,
    root_model_calls_delta: int | None = None,
    root_total_tokens_delta: int | None = None,
    reasoning_steps_delta: int | None = None,
    step_seq: int | None = None,
) -> int:
    """按 AttemptRef + 前驱 checkpoint_id 原子推进步骤指针、用量计数与引导消息确认；CAS 失败抛出 RunConflictError 回滚全事务。"""
    if not snapshot_id or not attempt.token:
        raise RunConflictError("运行执行世代围栏或检查点无效")
    ts = now or shanghai_now(naive=True)
    ack_set = {item for item in ack_steer_ids if item}
    eff_root_calls = (
        max(0, model_calls_delta if root_model_calls_delta is None else int(root_model_calls_delta))
        if rollup_root_usage
        else 0
    )
    eff_root_tokens = (
        max(0, total_tokens_delta if root_total_tokens_delta is None else int(root_total_tokens_delta))
        if rollup_root_usage
        else 0
    )
    eff_root_steps = (
        max(0, int(reasoning_steps_delta))
        if reasoning_steps_delta is not None
        else (1 if (model_calls_delta > 0 or total_tokens_delta > 0) else 0)
    )
    seq_step_id = (
        f"step:{attempt.run_id}:{attempt.token}:{int(step_seq)}"
        if step_seq is not None and int(step_seq) > 0
        else f"step:{attempt.run_id}:{snapshot_id}"
    )
    seq_usage_id = (
        f"step_usage:{attempt.run_id}:{attempt.token}:{int(step_seq)}"
        if step_seq is not None and int(step_seq) > 0
        else f"step_usage:{attempt.run_id}:{snapshot_id}"
    )
    should_rollup_usage = eff_root_calls > 0 or eff_root_tokens > 0
    should_rollup_steps = eff_root_steps > 0
    prelocked_root: AgentRun | None = None
    if should_rollup_usage or should_rollup_steps:
        root_id = await resolve_root_run_id(db, attempt.run_id)
        if root_id != attempt.run_id and root_id < attempt.run_id:
            prelocked_root = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == root_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
    usage_values: dict[str, Any] = {}
    if model_calls_delta > 0:
        usage_values["model_call_count"] = AgentRun.model_call_count + model_calls_delta
    if tool_calls_delta > 0:
        usage_values["tool_call_count"] = AgentRun.tool_call_count + tool_calls_delta
    if total_tokens_delta > 0:
        usage_values["reported_total_tokens"] = AgentRun.reported_total_tokens + total_tokens_delta
    if input_tokens_delta > 0:
        usage_values["reported_input_tokens"] = AgentRun.reported_input_tokens + input_tokens_delta
    if cached_input_tokens_delta > 0:
        usage_values["reported_cached_input_tokens"] = AgentRun.reported_cached_input_tokens + cached_input_tokens_delta
    if output_tokens_delta > 0:
        usage_values["reported_output_tokens"] = AgentRun.reported_output_tokens + output_tokens_delta
    if reasoning_tokens_delta > 0:
        usage_values["reported_reasoning_tokens"] = AgentRun.reported_reasoning_tokens + reasoning_tokens_delta

    prev_cp_cond = AgentRun.checkpoint_id.is_(None) if expected_prev_checkpoint_id is None else AgentRun.checkpoint_id == expected_prev_checkpoint_id
    base_where = (
        *attempt_where_clauses(attempt),
        AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
        prev_cp_cond,
    )
    standalone_lease_values: dict[str, Any] = {}
    if attempt.worker_id is None:
        standalone_lease_values["lease_expires_at"] = ts + timedelta(seconds=WorkerSettings().fallback_lease_seconds)

    if not ack_set:
        values: dict[str, Any] = {
            "checkpoint_id": snapshot_id,
            "heartbeat_at": ts,
            **standalone_lease_values,
            **usage_values,
        }
        result = await db.execute(update(AgentRun).where(*base_where).values(**values).execution_options(synchronize_session=False))
        if result.rowcount != 1:
            raise RunConflictError("运行执行世代围栏或前驱检查点已失效，拒绝提交步骤")
        if should_rollup_usage:
            await settle_root_model_usage(
                db,
                run_id=attempt.run_id,
                op_id=seq_usage_id,
                model_calls=eff_root_calls,
                total_tokens=eff_root_tokens,
                role=ModelCallRole.SUBAGENT.value if prelocked_root is not None else ModelCallRole.PRIMARY.value,
                locked_root=prelocked_root,
                attempt=attempt,
            )
        if should_rollup_steps:
            await settle_root_step(
                db,
                run_id=attempt.run_id,
                step_op_id=seq_step_id,
                steps=eff_root_steps,
                locked_root=prelocked_root,
            )
        return 0

    for _ in range(5):
        row = (await db.execute(select(AgentRun.version, AgentRun.pending_steering_messages).where(*base_where))).first()
        if row is None:
            raise RunConflictError("运行执行世代围栏或前驱检查点已失效，拒绝提交步骤")
        current_version = int(row[0])
        pending = list(row[1] or ())
        remaining = [item for item in pending if not (isinstance(item, dict) and item.get("id") in ack_set)]
        removed = len(pending) - len(remaining)
        values = {
            "checkpoint_id": snapshot_id,
            "heartbeat_at": ts,
            **standalone_lease_values,
            **usage_values,
        }
        where_clauses = list(base_where)
        if removed > 0:
            values["pending_steering_messages"] = remaining
            values["version"] = current_version + 1
            where_clauses.append(AgentRun.version == current_version)
        result = await db.execute(update(AgentRun).where(*where_clauses).values(**values).execution_options(synchronize_session=False))
        if result.rowcount == 1:
            if should_rollup_usage:
                await settle_root_model_usage(
                    db,
                    run_id=attempt.run_id,
                    op_id=seq_usage_id,
                    model_calls=eff_root_calls,
                    total_tokens=eff_root_tokens,
                    role=ModelCallRole.SUBAGENT.value if prelocked_root is not None else ModelCallRole.PRIMARY.value,
                    locked_root=prelocked_root,
                    attempt=attempt,
                )
            if should_rollup_steps:
                await settle_root_step(
                    db,
                    run_id=attempt.run_id,
                    step_op_id=seq_step_id,
                    steps=eff_root_steps,
                    locked_root=prelocked_root,
                )
            return removed
        if removed == 0:
            raise RunConflictError("运行执行世代围栏或前驱检查点已失效，拒绝提交步骤")
    raise RunConflictError("运行状态持续变化，步骤提交冲突")


async def record_run_usage(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    *,
    expected_checkpoint_id: str | None | EllipsisType = ...,
    model_calls_delta: int = 0,
    tool_calls_delta: int = 0,
    total_tokens_delta: int = 0,
    input_tokens_delta: int = 0,
    cached_input_tokens_delta: int = 0,
    output_tokens_delta: int = 0,
    reasoning_tokens_delta: int = 0,
    rollup_root_usage: bool = True,
    usage_op_id: str | None = None,
) -> None:
    """在步骤快照或终态落盘同一事务内轻量累加只读统计计数与分项 Token，并按操作身份汇总至根任务预算。"""
    if attempt.run_id != run_id:
        raise RunConflictError("执行器租约已失效")
    if (
        model_calls_delta <= 0
        and tool_calls_delta <= 0
        and total_tokens_delta <= 0
        and input_tokens_delta <= 0
        and cached_input_tokens_delta <= 0
        and output_tokens_delta <= 0
        and reasoning_tokens_delta <= 0
    ):
        return
    should_rollup_root = rollup_root_usage and (model_calls_delta > 0 or total_tokens_delta > 0)
    prelocked_root: AgentRun | None = None
    if should_rollup_root:
        root_id = await resolve_root_run_id(db, run_id)
        if root_id != run_id and root_id < run_id:
            prelocked_root = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == root_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
    values: dict[str, Any] = {}
    if model_calls_delta > 0:
        values["model_call_count"] = AgentRun.model_call_count + model_calls_delta
    if tool_calls_delta > 0:
        values["tool_call_count"] = AgentRun.tool_call_count + tool_calls_delta
    if total_tokens_delta > 0:
        values["reported_total_tokens"] = AgentRun.reported_total_tokens + total_tokens_delta
    if input_tokens_delta > 0:
        values["reported_input_tokens"] = AgentRun.reported_input_tokens + input_tokens_delta
    if cached_input_tokens_delta > 0:
        values["reported_cached_input_tokens"] = AgentRun.reported_cached_input_tokens + cached_input_tokens_delta
    if output_tokens_delta > 0:
        values["reported_output_tokens"] = AgentRun.reported_output_tokens + output_tokens_delta
    if reasoning_tokens_delta > 0:
        values["reported_reasoning_tokens"] = AgentRun.reported_reasoning_tokens + reasoning_tokens_delta
    where_clauses: list[ColumnElement[bool]] = [
        *attempt_where_clauses(attempt),
        AgentRun.state.in_((RunState.RUNNING, RunState.CANCEL_REQUESTED)),
    ]
    if not isinstance(expected_checkpoint_id, EllipsisType):
        where_clauses.append(AgentRun.checkpoint_id.is_(None) if expected_checkpoint_id is None else AgentRun.checkpoint_id == expected_checkpoint_id)
    res = await db.execute(
        update(AgentRun)
        .where(*where_clauses)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if should_rollup_root and int(res.rowcount or 0) == 1:
        await settle_root_model_usage(
            db,
            run_id=run_id,
            op_id=usage_op_id or f"usage:{run_id}:{attempt.token}:{uuid4().hex}",
            model_calls=model_calls_delta,
            total_tokens=total_tokens_delta,
            locked_root=prelocked_root,
            attempt=attempt,
        )


async def set_run_execution_phase(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    phase: RunExecutionPhase | str,
) -> bool:
    """在持有有效执行租约时原子更新运行细粒度执行阶段（不递增业务 version，避免与 /steer、/cancel 冲突）。"""
    if attempt.run_id != run_id:
        return False
    normalized_phase = RunExecutionPhase(phase).value
    allowed_states = (RunState.RUNNING, RunState.CANCEL_REQUESTED) if normalized_phase == RunExecutionPhase.FINISHING.value else (RunState.RUNNING,)
    result = await db.execute(
        update(AgentRun)
        .where(
            *attempt_where_clauses(attempt),
            AgentRun.state.in_(allowed_states),
        )
        .values(execution_phase=normalized_phase)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount == 1:
        queue_run_notification(db, attempt.run_id)
        return True
    return False


# ---------------------------------------------------------------------------
# RunStepSnapshot & ThreadMessageChunk 持久化与分叉（原 harness/context.py DB 层）
# ---------------------------------------------------------------------------

HARNESS_CLOSED_SNAPSHOT_LISTENER_NAME = "harness_closed_snapshot"
_CHUNK_QUERY_BATCH_SIZE = 400
_CLOSED_SNAPSHOT_SCAN_LIMIT = 32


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
            chunks_by_seq[int(seq)] = (raw_json, sha or chunk_sha256(raw_json))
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
        sha = chunk_sha256(raw_msg)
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


async def load_latest_thread_snapshot(
    db: AsyncSession,
    thread_id: str,
    *,
    run_ids: Sequence[str] | None = None,
    node_names: Sequence[str] | None = None,
) -> RunStepSnapshot | None:
    stmt = select(RunStepSnapshot).where(RunStepSnapshot.thread_id == thread_id, RunStepSnapshot.is_deleted == 0)
    if run_ids is not None:
        if not run_ids:
            return None
        stmt = stmt.where(RunStepSnapshot.run_id.in_(list(run_ids)))
    if node_names is not None:
        if not node_names:
            return None
        stmt = stmt.where(RunStepSnapshot.node_name.in_(list(node_names)))
    return await db.scalar(stmt.order_by(RunStepSnapshot.create_time.desc(), RunStepSnapshot.step_index.desc(), RunStepSnapshot.id.desc()).limit(1))


def _is_closed_cursor_snapshot(snapshot: RunStepSnapshot) -> bool:
    """统一依据 StepCursor 判定快照是否为已闭合终态/种子快照（历史无 cursor 快照由 decode_step_cursor 单点兼容）。"""
    if snapshot.pending_interrupt_json is not None:
        return False
    try:
        cursor = decode_step_cursor(snapshot)
    except UnsupportedCursorVersionError:
        return False
    return cursor.phase in (CursorPhase.COMPLETED, CursorPhase.TERMINAL)


async def _load_latest_closed_thread_snapshot(
    db: AsyncSession,
    thread_id: str,
    *,
    seed_only: bool = False,
) -> RunStepSnapshot | None:
    stmt = select(RunStepSnapshot).where(
        RunStepSnapshot.thread_id == thread_id,
        RunStepSnapshot.is_deleted == 0,
        RunStepSnapshot.pending_interrupt_json.is_(None),
    )
    if seed_only:
        stmt = stmt.where(RunStepSnapshot.node_name == "seed")
    candidates = (
        await db.scalars(
            stmt.order_by(
                RunStepSnapshot.create_time.desc(),
                RunStepSnapshot.step_index.desc(),
                RunStepSnapshot.id.desc(),
            ).limit(_CLOSED_SNAPSHOT_SCAN_LIMIT)
        )
    ).all()
    for cand in candidates:
        if _is_closed_cursor_snapshot(cand):
            return cand
    return None


async def load_prior_committed_snapshot(db: AsyncSession, run: AgentRun) -> tuple[str | None, RunStepSnapshot | None]:
    """跨轮历史加载唯一真相源：只读取已提交检查点指针、或按 StepCursor 判定的已闭合终态/seed 快照，绝不回退读取半途未提交快照。"""
    expected_cp = await read_committed_checkpoint(db, run)
    if expected_cp is not None:
        return expected_cp, await load_step_snapshot(db, expected_cp, thread_id=run.thread_id)
    if run.parent_run_id is not None:
        closed_snap = await _load_latest_closed_thread_snapshot(db, run.thread_id)
        return None, closed_snap
    if run.space_id is not None:
        return None, None
    if run.session_id is not None:
        prior_root = await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.session_id == run.session_id,
                AgentRun.parent_run_id.is_(None),
                AgentRun.id != run.id,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        if prior_root is not None:
            return None, None
        seed_snap = await _load_latest_closed_thread_snapshot(db, run.thread_id, seed_only=True)
        return None, seed_snap
    closed_snap = await _load_latest_closed_thread_snapshot(db, run.thread_id)
    return None, closed_snap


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
    """在单库 ACID 事务中为失败/超时/取消/转后台终态持久化唯一闭合 RunStepSnapshot 并通过受控写入口推进检查点指针。"""
    if run.failure_code == "checkpoint_mismatch":
        return None
    if run.checkpoint_id and (cp := await load_step_snapshot(db, run.checkpoint_id, thread_id=run.thread_id)) is not None:
        if cp.run_id == run.id and _is_closed_cursor_snapshot(cp):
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
            cp_id, prior = await load_prior_committed_snapshot(db, run)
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
    await bind_terminal_closed_checkpoint(db, run, snap.id)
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
    """在同一数据库事务内按统一锁序（AgentSession -> AgentRun -> RunStepSnapshot）克隆源步骤快照到新线程。"""
    lock_run_id = expected_run_id
    if lock_run_id is None:
        lock_run_id = await db.scalar(
            select(RunStepSnapshot.run_id).where(
                RunStepSnapshot.id == source_checkpoint_id,
                RunStepSnapshot.is_deleted == 0,
            )
        )
    if lock_run_id is not None:
        await db.scalar(select(AgentRun.id).where(AgentRun.id == lock_run_id).with_for_update())
    snap = await load_step_snapshot(db, source_checkpoint_id, thread_id=source_thread_id)
    if snap is None or snap.pending_interrupt_json is not None or (expected_run_id is not None and snap.run_id != expected_run_id):
        raise ValueError("来源终态检查点不可用或状态不完整")
    try:
        cursor = decode_step_cursor(snap)
    except UnsupportedCursorVersionError as exc:
        raise ValueError("来源终态检查点不可用或状态不完整") from exc
    is_terminal = cursor.phase in (CursorPhase.COMPLETED, CursorPhase.CANDIDATE_OUTPUT)
    if not allow_intermediate and not is_terminal:
        raise ValueError("来源终态检查点不可用或状态不完整")
    messages = await load_snapshot_messages(db, snap)
    if allow_intermediate:
        messages = strip_unclosed_trailing_tool_calls(messages)
    messages = [replace(msg, workspace_ref=None) if isinstance(msg, ModelResponse) and msg.workspace_ref is not None else msg for msg in messages]
    raw = snap.state_json if isinstance(snap.state_json, dict) else {}
    cloned = HarnessState(
        messages=messages,
        active_skill_state=dict(raw.get("active_skill_state") or {}),
        cursor=StepCursor(phase=CursorPhase.COMPLETED, guard_checked=True).to_dict(),
    )
    seeded = await save_step_snapshot(
        db,
        thread_id=new_thread_id,
        run_id=snap.run_id,
        owner_id=snap.owner_id if owner_id is None else owner_id,
        node_name="seed",
        step_index=0,
        state=cloned,
        parent_checkpoint_id=source_checkpoint_id,
        metadata={"forked_from_thread_id": source_thread_id, "forked_from_checkpoint_id": source_checkpoint_id},
        tenant_id=snap.tenant_id,
    )
    return seeded.id, messages


async def _on_terminal_run_close_snapshot(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    del now
    if db.info.get("_harness_snapshot_closed_run_id") == run.id:
        return
    if state in (RunState.CANCELLED, RunState.FAILED, RunState.TIMED_OUT):
        await persist_closed_interrupted_snapshot(db, run)
    elif state == RunState.COMPLETED and run.checkpoint_id is None:
        detached_text = await db.scalar(select(AgentRunMessage.content).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))
        await persist_closed_interrupted_snapshot(db, run, detached_text=detached_text or "")


def register_harness_run_state_listeners() -> None:
    """显式注册 Harness 终态闭合快照监听器（由 app/assembly.py 统一装配，禁止模块导入期隐式注册）。"""
    register_run_state_listener(HARNESS_CLOSED_SNAPSHOT_LISTENER_NAME, _on_terminal_run_close_snapshot)


def unregister_harness_run_state_listeners() -> None:
    """注销 Harness 终态闭合快照监听器（用于测试隔离）。"""
    unregister_run_state_listener(HARNESS_CLOSED_SNAPSHOT_LISTENER_NAME)


# ---------------------------------------------------------------------------
# 运行期步骤推进循环与治理回调（原 harness/loop.py）
# ---------------------------------------------------------------------------


_REJECTED_TOOL_MESSAGE = "用户已拒绝该操作；该工具未执行，请根据已完成的结果继续或向用户说明。"
_DENY_UNAPPROVED_MESSAGE = (
    "当前自动化配置为严格无人工审批模式（deny_unapproved），未预先授予常驻放行权限的写操作已自动拦截；请勿重试该写操作，直接基于已有只读信息汇总结果。"
)
_IN_RESPONSE_LOOP_PATTERNS = frozenset({"repeated_thinking", "repeated_stream_text", "repeated_tool_args", "repeated_parallel_call"})
_COMPACT_CONTEXT_TOOL_NAME = "compact_context"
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
            min_floor = min(base_target, 512)
            return max(min_floor, min(base_target, int(baseline * DEFAULT_COMPACTION_POLICY.target_ratio)))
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


class SemanticLivenessCapability(AbstractCapability["HarnessDeps"]):
    """语义停滞与活性检测：委托 DecisionPolicy 判定停滞，首犯结构化自省换路，再犯受控挂起为 STAGNATION_ALERT。"""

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
        self._policy = DecisionPolicy(
            window_steps=max(2, window_steps),
            strike2_window_steps=max(2, strike2_window_steps),
            error_collision_threshold=max(2, error_collision_threshold),
            strike2_error_threshold=max(1, strike2_error_threshold),
            oscillation_threshold=max(1, oscillation_threshold),
            strike2_oscillation_threshold=max(1, strike2_oscillation_threshold),
            min_window_tokens=max(0, min_window_tokens),
        )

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
        live = ensure_liveness_state(deps.state)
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
        exhausted_this_step = False

        for rp in retry_parts:
            recent_tools.append("model_retry")
            step_error_sigs.append(normalize_error_signature("model_retry", rp.content))

        for part in tool_returns:
            recent_tools.append(part.tool_name)
            call = calls_by_id.get(part.tool_call_id)
            call_args = call.args_as_dict() if call is not None else {}

            budget_rej_status = extract_root_budget_rejection_status(part)
            if budget_rej_status == "exhausted":
                live["budget_exhausted_rejections"] = int(live.get("budget_exhausted_rejections") or 0) + 1
                exhausted_this_step = True

            if is_error_tool_return(part):
                step_error_sigs.append(normalize_error_signature(part.tool_name, part.content))
                continue

            live["succeeded_tool_returns"] = int(live.get("succeeded_tool_returns") or 0) + 1

            if part.tool_name in PLAN_TOOL_NAMES:
                plan_digest = stable_digest({"args": call_args, "content": part.content})
                if plan_digest != live.get("last_plan_digest"):
                    live["last_plan_digest"] = plan_digest
                    step_progress = True

            is_oscillating_call = False
            if is_edit_tool(part.tool_name):
                target = extract_edit_target(call_args)
                if target is not None:
                    edit_digest = stable_digest(call_args)
                    history = recent_edits.setdefault(target, [])
                    if edit_digest in history:
                        is_oscillating_call = True
                        oscillating_target = target
                    else:
                        history.append(edit_digest)
                        if len(history) > _MAX_RECENT_EDITS_PER_TARGET:
                            del history[: len(history) - _MAX_RECENT_EDITS_PER_TARGET]
                        step_progress = True

            ret_digest = stable_digest({"tool": part.tool_name, "content": part.content})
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

        if exhausted_this_step:
            if live.get("root_action_budget_halted"):
                raise RootBudgetExceededError(
                    "根任务累计操作配额已耗尽，停止重复尝试必然被拒的工具操作",
                    budget_status="exhausted",
                )
            live["root_action_budget_halted"] = True
            ctx.enqueue(
                UserPromptPart(
                    content=(
                        "[系统预算耗尽停机提示] 根任务累计操作配额已永久耗尽（非临时预留），后续受配额限制的工具调用均会被拒绝。"
                        "请立即停止调用任何新工具，仅基于已取得的真实结果说明已完成项与未完成受阻项；"
                        "若本任务必需的工具工作尚未完成，请如实说明受阻原因，切勿宣称已完成交付。"
                    )
                )
            )
            return request_context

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
        reason, summary = self._policy.evaluate_stagnation_trigger(
            strikes=strikes,
            consecutive_error_count=int(live["consecutive_error_count"]),
            consecutive_error_sig=live.get("consecutive_error_sig"),
            oscillating_target=oscillating_target,
            oscillation_hits=int(live["oscillation_hits"]),
            no_progress_steps=int(live["no_progress_steps"]),
            window_tokens=int(live["window_tokens"]),
        )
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


def _build_approval_actions(
    calls: Sequence[ToolCallPart],
    *,
    deps: "HarnessDeps",
    expires_at: datetime | None = None,
) -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []
    tool_specs = deps.resolved_toolset.tool_specs
    tool_aliases = deps.resolved_toolset.aliases
    assert deps.principal is not None
    principal = deps.principal
    resolved_expires_at = expires_at
    if resolved_expires_at is None:
        _, resolved_expires_at = compute_approval_interrupt_expiry(deps.settings.run)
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
                expires_at=resolved_expires_at,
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
    current_tool_definitions: list[ToolDefinition] = field(default_factory=list)
    frozen_step_number: int = -1
    frozen_inbox_step_number: int = -1
    frozen_step_steers: list[dict[str, Any]] = field(default_factory=list)
    frozen_step_inbox: list[dict[str, Any]] = field(default_factory=list)
    last_context_report: ContextAssemblyReport | None = None
    preview_only: bool = False
    fenced: bool = False
    model_call_seq: int = 0
    wire_settled_model_calls: int = 0
    wire_settled_total_tokens: int = 0
    wire_unknown_model_calls: int = 0
    wire_unknown_total_tokens: int = 0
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
            tool_prompt_group_resolver=prompt_groups_for_tool_names,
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
            context_window=cfg.context_window,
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


_IN_CONTEXT_COMPACTION_SIGNATURE = InContextCompaction().instruction[:48]


def _is_in_context_compaction_request(messages: Sequence[ModelMessage]) -> bool:
    """识别 InContextCompaction 借用主对话模型发起的摘要记录生成请求，避免注入 steering/inbox 并按压缩角色记账。"""
    if not messages or not _IN_CONTEXT_COMPACTION_SIGNATURE:
        return False
    last = messages[-1]
    if not isinstance(last, ModelRequest):
        return False
    for part in last.parts:
        if isinstance(part, UserPromptPart) and isinstance(part.content, str) and _IN_CONTEXT_COMPACTION_SIGNATURE in part.content:
            return True
    return False


async def _run_cancellation_safe(coro: Coroutine[Any, Any, Any]) -> None:
    """在 CancelledError/超时清理路径上使用独立受保护任务提交预算留痕，防止二次取消导致预留泄漏或未落盘。"""
    task = asyncio.create_task(coro)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        with suppress(Exception):
            await task


def _estimate_stream_partial_output_tokens(stream_ref: StreamedResponse | None) -> int:
    """保守估算流式响应中断前已收到的部分输出 Token（含正文、思维链与半截工具参数）。"""
    if stream_ref is None:
        return 0
    get_fn = getattr(stream_ref, "get", None)
    if not callable(get_fn):
        return 0
    try:
        partial_resp = get_fn()
    except Exception:
        return 0
    parts = getattr(partial_resp, "parts", None) or ()
    total = 0
    for part in parts:
        content = getattr(part, "content", None)
        if isinstance(content, str) and content:
            total += estimate_tokens(content)
        args = getattr(part, "args", None)
        if isinstance(args, str) and args:
            total += estimate_tokens(args)
        elif isinstance(args, Mapping) and args:
            with suppress(Exception):
                total += estimate_tokens(json.dumps(args, ensure_ascii=False))
    return total


class AccountingWireBudgetEnforcingModel(WireBudgetEnforcingModel):
    """在 WireBudgetEnforcingModel 基础上精确区分 not_sent / billed / stream_interrupted_unknown 三态计费。"""

    def __init__(
        self,
        wrapped: Model,
        *,
        assemble_wire: Callable[[list[ModelMessage]], Awaitable[list[ModelMessage]]],
        estimate_input_tokens: Callable[[list[ModelMessage], ModelRequestParameters], int] | None = None,
        on_before_request: Callable[[int, int | None], Awaitable[tuple[str | None, int | None]]] | None = None,
        on_after_request: Callable[[str, int], Awaitable[None]] | None = None,
        on_request_failed: Callable[[str], Awaitable[None]] | None = None,
        on_stream_interrupted_unknown: Callable[[str, int, int], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(
            wrapped,
            assemble_wire=assemble_wire,
            estimate_input_tokens=estimate_input_tokens,
            on_before_request=on_before_request,
            on_after_request=on_after_request,
            on_request_failed=on_request_failed,
        )
        self._on_stream_interrupted_unknown = on_stream_interrupted_unknown

    async def _enforce_with_estimate(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> tuple[list[ModelMessage], ModelSettings | None, str | None, int]:
        wire_messages = await self._assemble_wire(messages)
        estimated_input = (
            max(0, int(self._estimate_input_tokens(wire_messages, model_request_parameters)))
            if self._estimate_input_tokens is not None
            else 0
        )
        raw_req_max = model_settings.get("max_tokens") if isinstance(model_settings, Mapping) else None
        requested_max_output = (
            int(raw_req_max) if isinstance(raw_req_max, int) and not isinstance(raw_req_max, bool) and raw_req_max > 0 else None
        )
        op_id: str | None = None
        clamped_max_output: int | None = None
        if self._on_before_request is not None:
            op_id, clamped_max_output = await self._on_before_request(estimated_input, requested_max_output)
        effective_settings: ModelSettings | None = model_settings
        if clamped_max_output is not None and clamped_max_output > 0:
            merged: dict[str, Any] = dict(model_settings) if isinstance(model_settings, Mapping) else {}
            merged["max_tokens"] = (
                min(requested_max_output, clamped_max_output) if requested_max_output is not None else clamped_max_output
            )
            effective_settings = cast(ModelSettings, merged)
        return wire_messages, effective_settings, op_id, estimated_input

    @staticmethod
    def _extract_stream_usage_tokens(stream_ref: StreamedResponse | None) -> int:
        if stream_ref is None:
            return 0
        usage_obj: Any = None
        get_fn = getattr(stream_ref, "get", None)
        if callable(get_fn):
            with suppress(Exception):
                final_resp = get_fn()
                usage_obj = getattr(final_resp, "usage", None)
        if usage_obj is None:
            usage_fn = getattr(stream_ref, "usage", None)
            with suppress(Exception):
                usage_obj = usage_fn() if callable(usage_fn) else usage_fn
        return extract_response_total_tokens(usage_obj)

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        wire_messages, effective_settings, op_id, estimated_input = await self._enforce_with_estimate(
            messages, model_settings, model_request_parameters
        )
        try:
            response = await self.wrapped.request(wire_messages, effective_settings, model_request_parameters)
        except (TimeoutError, asyncio.CancelledError):
            if op_id is not None:
                if self._on_stream_interrupted_unknown is not None:
                    await _run_cancellation_safe(
                        self._invoke_stream_unknown(op_id, estimated_input, estimated_input)
                    )
                elif self._on_request_failed is not None:
                    await _run_cancellation_safe(self._invoke_request_failed(op_id))
            raise
        except BaseException:
            if op_id is not None and self._on_request_failed is not None:
                await _run_cancellation_safe(self._invoke_request_failed(op_id))
            raise
        if op_id is not None and self._on_after_request is not None:
            await self._on_after_request(op_id, extract_response_total_tokens(getattr(response, "usage", None)))
        return response

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: Any = None,
    ) -> AsyncGenerator[StreamedResponse, None]:
        wire_messages, effective_settings, op_id, estimated_input = await self._enforce_with_estimate(
            messages, model_settings, model_request_parameters
        )
        stream_ref: StreamedResponse | None = None
        stream_opened = False
        failed = False
        try:
            async with self.wrapped.request_stream(
                wire_messages, effective_settings, model_request_parameters, run_context
            ) as stream:
                stream_ref = stream
                stream_opened = True
                yield stream
        except BaseException:
            failed = True
            if op_id is not None:
                if stream_opened and self._on_stream_interrupted_unknown is not None:
                    reported_tokens = self._extract_stream_usage_tokens(stream_ref)
                    partial_out = _estimate_stream_partial_output_tokens(stream_ref)
                    conservative_tokens = max(reported_tokens, estimated_input + partial_out)
                    await _run_cancellation_safe(
                        self._invoke_stream_unknown(op_id, estimated_input, conservative_tokens)
                    )
                elif self._on_request_failed is not None:
                    await _run_cancellation_safe(self._invoke_request_failed(op_id))
            raise
        finally:
            if not failed and op_id is not None and self._on_after_request is not None:
                await self._on_after_request(op_id, self._extract_stream_usage_tokens(stream_ref))

    async def _invoke_stream_unknown(self, op_id: str, estimated_input: int, conservative_tokens: int) -> None:
        if self._on_stream_interrupted_unknown is not None:
            await self._on_stream_interrupted_unknown(op_id, estimated_input, conservative_tokens)

    async def _invoke_request_failed(self, op_id: str) -> None:
        if self._on_request_failed is not None:
            await self._on_request_failed(op_id)


class ContextAndSteeringCapability(AbstractCapability[HarnessDeps]):
    """工具定义稳定排序、/steer 与 inbox 冻结、L0-L5 单遍预算装配、主模型与压缩模型统一预算准入及结算能力。"""

    def __init__(self, deps: HarnessDeps | None = None) -> None:
        self._active_deps: HarnessDeps | None = deps
        self._next_wire_call_role: str | None = None

    def _primary_role_for_deps(self) -> str:
        deps = self._active_deps
        if deps is not None and deps.run_config.parent_run_id:
            return ModelCallRole.SUBAGENT.value
        return ModelCallRole.PRIMARY.value

    async def _assemble_primary_or_compaction_wire(self, messages: list[ModelMessage]) -> list[ModelMessage]:
        if _is_in_context_compaction_request(messages):
            self._next_wire_call_role = ModelCallRole.COMPACTION_SUMMARY.value
            return messages
        self._next_wire_call_role = self._primary_role_for_deps()
        return await self.assemble_wire_messages(messages)

    async def _reserve_primary_or_in_context_budget(
        self,
        estimated_input_tokens: int = 0,
        requested_max_output_tokens: int | None = None,
    ) -> tuple[str | None, int | None]:
        role = self._next_wire_call_role or self._primary_role_for_deps()
        self._next_wire_call_role = None
        return await self.reserve_root_model_budget(
            estimated_input_tokens,
            requested_max_output_tokens,
            role=role,
        )

    def get_wrapper_model(self, model: Model) -> Model:
        return AccountingWireBudgetEnforcingModel(
            model,
            assemble_wire=self._assemble_primary_or_compaction_wire,
            estimate_input_tokens=self.estimate_wire_input_tokens,
            on_before_request=self._reserve_primary_or_in_context_budget,
            on_after_request=lambda op_id, tokens: self.settle_root_model_budget(
                op_id,
                model_calls=1,
                total_tokens=tokens,
            ),
            on_request_failed=self.release_root_model_budget,
            on_stream_interrupted_unknown=self.mark_root_model_unknown,
        )

    def wrap_compaction_model(self, summary_model: Model) -> Model:
        """将显式配置的摘要模型或继承主模型的压缩器接入同一根任务预算准入、输出钳制与分角色结算治理。"""

        async def _passthrough_summary_wire(messages: list[ModelMessage]) -> list[ModelMessage]:
            return messages

        def _estimate_summary_tokens(
            wire_messages: list[ModelMessage],
            model_request_parameters: ModelRequestParameters,
        ) -> int:
            return estimate_wire_request_input_tokens(
                wire_messages,
                system_prompt="",
                model_request_parameters=model_request_parameters,
            )

        return AccountingWireBudgetEnforcingModel(
            summary_model,
            assemble_wire=_passthrough_summary_wire,
            estimate_input_tokens=_estimate_summary_tokens,
            on_before_request=lambda est_in, req_out: self.reserve_root_model_budget(
                est_in,
                req_out,
                role=ModelCallRole.COMPACTION_SUMMARY.value,
            ),
            on_after_request=lambda op_id, tokens: self.settle_root_model_budget(
                op_id,
                model_calls=1,
                total_tokens=tokens,
                role=ModelCallRole.COMPACTION_SUMMARY.value,
            ),
            on_request_failed=self.release_root_model_budget,
            on_stream_interrupted_unknown=lambda op_id, est_in, cons_tok: self.mark_root_model_unknown(
                op_id,
                est_in,
                cons_tok,
                role=ModelCallRole.COMPACTION_SUMMARY.value,
            ),
        )

    def estimate_wire_input_tokens(
        self,
        wire_messages: list[ModelMessage],
        model_request_parameters: ModelRequestParameters,
    ) -> int:
        deps = self._active_deps
        system_prompt = deps.static_system_prompt if deps is not None else ""
        return estimate_wire_request_input_tokens(
            wire_messages,
            system_prompt=system_prompt,
            model_request_parameters=model_request_parameters,
        )

    @staticmethod
    def _strip_schema_docstrings(node: Any) -> Any:
        if isinstance(node, Mapping):
            return {
                str(k): ContextAndSteeringCapability._strip_schema_docstrings(v)
                for k, v in node.items()
                if str(k) not in ("description", "title", "examples")
            }
        if isinstance(node, list):
            return [ContextAndSteeringCapability._strip_schema_docstrings(item) for item in node]
        return node

    @classmethod
    def _compact_tool_def_for_small_window(cls, td: ToolDefinition) -> ToolDefinition:
        raw_desc = (td.description or "").strip()
        short_desc = raw_desc.split("。")[0].split("\n")[0][:36] if raw_desc else ""
        compact_schema = cls._strip_schema_docstrings(td.parameters_json_schema)
        return replace(
            td,
            description=short_desc,
            parameters_json_schema=compact_schema if isinstance(compact_schema, dict) else td.parameters_json_schema,
        )

    async def prepare_tools(self, ctx: AgentRunContext[HarnessDeps], tool_defs: list[ToolDefinition]) -> list[ToolDefinition]:
        deps = ctx.deps
        # 保持 Tier-0 工具定义集合在运行期内稳定有序且只读不变，避免盘中删工具破坏前缀 KV Cache；
        # 当模型上下文窗口 <= 4096 时自动瘦身工具 Schema 描述元数据，防止 20+ 工具 Schema 挤爆极小窗口 L0 预算。
        ordered_defs = sorted(tool_defs, key=lambda td: td.name)
        win = deps.run_config.context_window
        if win is not None and 0 < int(win) <= 4096:
            ordered_defs = [self._compact_tool_def_for_small_window(td) for td in ordered_defs]
        deps.current_tool_definitions = ordered_defs
        return ordered_defs

    async def before_model_request(self, ctx: AgentRunContext[HarnessDeps], request_context: ModelRequestContext) -> ModelRequestContext:
        deps = ctx.deps
        self._active_deps = deps

        if deps.frozen_step_number != deps.current_model_step:
            frozen_steers: list[dict[str, Any]] = []
            if deps.attempt.token:
                async with deps.sessions() as db:
                    frozen_steers = [dict(item) for item in await peek_run_steering(db, deps.attempt.run_id, deps.attempt)]
            deps.frozen_step_number = deps.current_model_step
            deps.frozen_step_steers = frozen_steers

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

    async def reserve_root_model_budget(
        self,
        estimated_input_tokens: int = 0,
        requested_max_output_tokens: int | None = None,
        *,
        role: str | None = None,
    ) -> tuple[str | None, int | None]:
        """发包前向所属根任务预留 1 次模型调用配额并校验 input+output Token 上限；返回 `(op_id, clamped_max_output)`。"""
        deps = self._active_deps
        if deps is None or deps.preview_only or not deps.attempt.token:
            return None, None
        eff_role = str(role or self._primary_role_for_deps()).strip() or ModelCallRole.PRIMARY.value
        deps.model_call_seq += 1
        op_id = f"model:{eff_role}:{deps.run_config.run_id}:{deps.attempt.token}:{deps.model_call_seq}"
        est_in = max(0, int(estimated_input_tokens))
        req_out = (
            int(requested_max_output_tokens)
            if requested_max_output_tokens is not None and int(requested_max_output_tokens) > 0
            else deps.run_config.max_output_tokens
        )
        async with deps.sessions.begin() as db:
            ok, reason, tracker = await reserve_root_model_call(
                db,
                run_id=deps.run_config.run_id,
                op_id=op_id,
                calls=1,
                estimated_input_tokens=est_in,
                requested_max_output_tokens=req_out,
                role=eff_role,
                attempt=deps.attempt,
                run_settings=deps.settings.run,
            )
        if not ok:
            if reason == "root_tokens_budget_exceeded":
                detail = "根任务累计 Token 预算已达上限"
            elif reason == "root_unknown_model_ops_backpressure_exceeded":
                detail = "根任务待核对 UNKNOWN 模型调用数量已达背压上限"
            else:
                detail = "根任务累计模型调用次数已达上限"
            raise UsageLimitExceeded(detail)
        clamped_max_output: int | None = None
        if tracker is not None and tracker.max_total_tokens is not None:
            reserved_total = int(tracker.reserved_tokens_by_op.get(op_id, 0) or 0)
            if reserved_total > 0:
                clamped_max_output = max(1, reserved_total - est_in)
        return op_id, clamped_max_output

    async def settle_root_model_budget(
        self,
        op_id: str | None,
        *,
        model_calls: int,
        total_tokens: int,
        role: str | None = None,
    ) -> None:
        """单次模型调用结束后按 op_id 立即幂等结算至根任务预算（跨父子运行、摘要压缩与跨 Attempt 生效）。"""
        deps = self._active_deps
        if deps is None or op_id is None:
            return
        calls_val = max(0, int(model_calls))
        tok_val = max(0, int(total_tokens))
        async with deps.sessions.begin() as db:
            await settle_root_model_usage(
                db,
                run_id=deps.run_config.run_id,
                op_id=op_id,
                model_calls=calls_val,
                total_tokens=tok_val,
                role=role,
                attempt=deps.attempt,
            )
        deps.wire_settled_model_calls += calls_val
        deps.wire_settled_total_tokens += tok_val

    async def mark_root_model_unknown(
        self,
        op_id: str,
        estimated_input_tokens: int,
        conservative_tokens: int,
        *,
        role: str | None = None,
    ) -> None:
        """流式模型调用在流已打开后异常中断/取消且无最终回执时，将预留转为保守 UNKNOWN 占用。"""
        deps = self._active_deps
        if deps is None:
            return
        eff_tokens = max(0, int(conservative_tokens), int(estimated_input_tokens))
        with suppress(Exception):
            async with deps.sessions.begin() as db:
                await mark_root_model_call_unknown(
                    db,
                    run_id=deps.run_config.run_id,
                    op_id=op_id,
                    calls=1,
                    estimated_tokens=eff_tokens if eff_tokens > 0 else None,
                    role=role,
                    disposition="stream_interrupted_unknown",
                    attempt=deps.attempt,
                )
        deps.wire_unknown_model_calls += 1
        deps.wire_unknown_total_tokens += eff_tokens

    async def release_root_model_budget(self, op_id: str) -> None:
        """发包前中止（not_sent）时归还预留的模型调用与 Token 额度。"""
        deps = self._active_deps
        if deps is None:
            return
        with suppress(Exception):
            async with deps.sessions.begin() as db:
                await release_root_model_call(
                    db,
                    run_id=deps.run_config.run_id,
                    op_id=op_id,
                    attempt=deps.attempt,
                )

    async def assemble_wire_messages(self, messages: list[ModelMessage]) -> list[ModelMessage]:
        """在压缩完成后的最终发包边界执行 L0-L5 单遍预算装配、冻结输入渲染与硬窗口守门。"""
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
        base_for_assembly = sanitize_messages_for_model([*messages, *deps.pending_resume_context_messages])
        extra_fragments: list[ContextFragment] = []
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

        principal = deps.principal
        visibility_scope = ContextVisibilityScope(
            tenant_id=int(deps.attempt.tenant_id),
            user_id=cfg.owner_id,
            space_id=principal.resource_scope.space_id if principal is not None else None,
            project_id=principal.resource_scope.project_id if principal is not None else None,
        )
        enforce_window = True if cfg.context_window is not None and int(cfg.context_window) > 0 else None

        if deps.frozen_inbox_step_number != deps.current_model_step:
            inbox_providers = iter_run_inbox_delivery_providers()
            frozen_inbox: list[dict[str, Any]] = []
            if inbox_providers:
                remaining_inbox_budget = estimate_remaining_inbox_budget(
                    base_messages=base_for_assembly,
                    system_prompt=deps.static_system_prompt,
                    tool_definitions=deps.current_tool_definitions,
                    steering_fragments=steering_fragments,
                    extra_fragments=extra_fragments,
                    context_window=cfg.context_window,
                    max_output_tokens=cfg.max_output_tokens,
                    visibility_scope=visibility_scope,
                    existing_msg_ids=existing_ids,
                    enforce_window=enforce_window,
                )
                try:
                    async with deps.sessions.begin() as db:
                        inbox_run = await db.get(AgentRun, cfg.run_id)
                        # REACTIVE_WAKEUP 的首步本身即在投递已按预算打包的唤醒信封，不重复拉取被推迟到下一波的 pending 事件；第 2 步起正常步间直投
                        if inbox_run is not None and not (
                            inbox_run.trigger_source == RunTriggerSource.REACTIVE_WAKEUP.value and deps.current_model_step <= 1
                        ):
                            for provider in inbox_providers:
                                delivered = await provider(
                                    db,
                                    inbox_run,
                                    max_tokens=remaining_inbox_budget,
                                    artifact_settings=deps.settings.artifact,
                                )
                                if delivered:
                                    frozen_inbox.extend(dict(item) for item in delivered if isinstance(item, Mapping))
                except Exception as exc:
                    logger.warning("运行期收件箱投递准备失败 run_id={} error_type={}", cfg.run_id, type(exc).__name__)
            deps.frozen_inbox_step_number = deps.current_model_step
            deps.frozen_step_inbox = frozen_inbox

        inbox_fragments: list[ContextFragment] = []
        for idx, item in enumerate(deps.frozen_step_inbox):
            raw_ev_id = item.get("id")
            ev_id = str(raw_ev_id) if isinstance(raw_ev_id, str) and raw_ev_id else f"step-{deps.current_model_step}-{idx}"
            stream_key = str(item.get("stream_key") or "session_default")
            inbox_fragments.append(
                ContextFragment(
                    fragment_id=f"inbox:{ev_id}",
                    layer=ContextLayer.L1,
                    source_type="inbox_event",
                    content=format_inbox_event_content(item),
                    visibility_scope=tenant_scope,
                    source_version=str(item.get("created_at") or f"step:{deps.current_model_step}"),
                    source_id=str(raw_ev_id) if isinstance(raw_ev_id, str) and raw_ev_id else None,
                    metadata={
                        "source_kind": str(item.get("source_kind") or ""),
                        "stream_key": stream_key,
                    },
                )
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
            enforce_window=enforce_window,
        )
        deps.last_context_report = assembled.report

        delivered_steer_set = set(assembled.delivered_steer_ids)
        deps.pending_steer_ids = list(assembled.delivered_steer_ids)
        deps.pending_steer_items = [dict(item) for item in deps.frozen_step_steers if item.get("id") in delivered_steer_set]
        deps.pending_steering_messages = list(assembled.delivered_steer_messages)
        deps.pending_inbox_ids = list(assembled.delivered_inbox_ids)
        deps.pending_inbox_messages = list(assembled.delivered_inbox_messages)

        return coalesce_request_metadata(assembled.messages)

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
    """统一消费授权域 compose_tool_authorization 决策结果判定审批与自动拒绝，零 space/automation 硬编码特判。"""
    batch_key = id(response) if response is not None else 0
    async with deps._approval_lock:
        if deps._approval_batch is not None and deps._approval_batch[0] == batch_key:
            return deps._approval_batch[1], deps._approval_batch[2]
        async with deps.sessions() as db:
            current_run = await db.get(AgentRun, deps.run_config.run_id)
            deps.session_allowed_names = frozenset(
                await allowed_session_tools(db, current_run, run_settings=deps.settings.run) if current_run is not None else {}
            )
            live_facts = (
                await resolve_run_policy_facts(db, current_run, settings=deps.settings, skip_agent_access=True)
                if current_run is not None
                else None
            )
        interrupt_on = deps.resolved_toolset.interrupt_on
        tool_specs = deps.resolved_toolset.tool_specs
        tool_aliases = deps.resolved_toolset.aliases
        unconfirmed_writes = deps.state.unconfirmed_writes
        approval_ids: set[str] = set()
        denied_ids: set[str] = set()

        for tc in action_calls:
            if tc.tool_call_id in deps.approved_call_ids:
                continue
            resolved_name = tool_aliases.get(tc.tool_name, tc.tool_name)
            spec = tool_specs.get(resolved_name) or tool_specs.get(tc.tool_name)
            matches_unconfirmed_write = any(
                isinstance(entry, Mapping)
                and (
                    (entry.get("call_id") and entry.get("call_id") == tc.tool_call_id)
                    or (entry.get("name") and entry.get("name") in (tc.tool_name, resolved_name))
                )
                for entry in unconfirmed_writes
            )
            if matches_unconfirmed_write:
                # 故障转移后未确认写操作的硬门控：经统一授权层携带 UNCONFIRMED_WRITE 硬约束裁决
                if spec is not None and live_facts is not None:
                    unc_dec = compose_tool_authorization(
                        spec.definition,
                        principal=live_facts.principal,
                        facts=live_facts,
                        extra_constraints=(*spec.binding.constraints, ToolAuthReason.UNCONFIRMED_WRITE.value),
                    )
                    if unc_dec.is_denied and unc_dec.reason in (
                        ToolAuthReason.DENY_UNAPPROVED,
                        ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT,
                    ):
                        denied_ids.add(tc.tool_call_id)
                        continue
                approval_ids.add(tc.tool_call_id)
                continue

            already_session_allowed = tc.tool_name in deps.session_allowed_names or resolved_name in deps.session_allowed_names
            if spec is not None and live_facts is not None:
                live_dec = compose_tool_authorization(
                    spec.definition,
                    principal=live_facts.principal,
                    facts=live_facts,
                    extra_constraints=spec.binding.constraints,
                )
                eff_dec = tighten_authorization_decisions(spec.decision, live_dec)
                if eff_dec.is_denied:
                    if eff_dec.reason in (ToolAuthReason.DENY_UNAPPROVED, ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT):
                        if not already_session_allowed:
                            denied_ids.add(tc.tool_call_id)
                    continue
                if eff_dec.requires_approval or interrupt_on.get(tc.tool_name) or interrupt_on.get(resolved_name):
                    if not already_session_allowed:
                        approval_ids.add(tc.tool_call_id)
                continue

            if (interrupt_on.get(tc.tool_name) or interrupt_on.get(resolved_name)) and not already_session_allowed:
                approval_ids.add(tc.tool_call_id)

        result = (frozenset(approval_ids), frozenset(denied_ids))
        deps._approval_batch = (batch_key, result[0], result[1])
        return result


class ToolGovernanceCapability(AbstractCapability[HarnessDeps]):
    """工具审批门控、受控执行治理与完成守卫能力。"""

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
        has_verified_approval = bool(ctx.tool_call_approved and call.tool_call_id in deps.approved_evidence)
        if has_verified_approval:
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
        elif ctx.tool_call_approved:
            # 随行挂起的 held_call_ids 虽由 pydantic_ai 以 ToolApproved 唤醒，但并无真实用户审批证据，绝不豁免策略与会话放行重验
            deps.approved_call_ids.discard(call.tool_call_id)
        if not is_control:
            approval_ids, policy_denied = await _evaluate_action_batch_approval(deps, last_resp, action_calls)
            if not has_verified_approval:
                if call.tool_call_id in policy_denied:
                    denied_action_id = deps.current_step_action_ids.get(call.tool_call_id)
                    if denied_action_id is not None:
                        async with deps.sessions.begin() as db:
                            await settle_unstarted_action(
                                db,
                                denied_action_id,
                                tenant_id=deps.attempt.tenant_id,
                                attempt=deps.attempt,
                                outcome=ToolActionState.REJECTED,
                                auth_ref=f"policy:{ToolAuthReason.DENY_UNAPPROVED.value}",
                                result_ref={"content": _DENY_UNAPPROVED_MESSAGE},
                            )
                    return ToolDenied(_DENY_UNAPPROVED_MESSAGE)
                if approval_ids and (not ctx.tool_call_approved or call.tool_call_id in approval_ids):
                    raise ApprovalRequired(metadata={"needs_user_approval": call.tool_call_id in approval_ids})

        await _sync_execution_phase(deps, RunExecutionPhase.TOOL_EXECUTING)
        return await run_governed_tool_call(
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
        held_ids_clean = [str(h) for h in (pending_json.get("held_call_ids") or ()) if isinstance(h, str) and h]
        held_action_map: dict[str, str] = {}
        raw_held_actions = pending_json.get("held_action_ids")
        if isinstance(raw_held_actions, Mapping):
            for hk, hv in raw_held_actions.items():
                if isinstance(hk, str) and isinstance(hv, str) and hk and hv:
                    held_action_map[hk] = hv
        missing_held_ids = [hid for hid in held_ids_clean if hid not in held_action_map]
        if missing_held_ids:
            async with deps.sessions() as db:
                held_rows = (
                    await db.scalars(
                        select(RunToolAction).where(
                            RunToolAction.tenant_id == deps.attempt.tenant_id,
                            RunToolAction.run_id == deps.run_config.run_id,
                            RunToolAction.tool_call_id.in_(missing_held_ids),
                            RunToolAction.is_deleted == 0,
                        )
                    )
                ).all()
                for row in held_rows:
                    held_action_map.setdefault(row.tool_call_id, row.id)
        for held_id in held_ids_clean:
            if held_id in approvals:
                continue
            held_act_id = held_action_map.get(held_id)
            if held_act_id:
                deps.current_step_action_ids[held_id] = held_act_id
            if any_rejected:
                approvals[held_id] = ToolDenied(_REJECTED_TOOL_MESSAGE)
                if held_act_id:
                    ledger_updates.append((held_act_id, False, f"interrupt:{interrupt.id}", {"content": _REJECTED_TOOL_MESSAGE}))
            else:
                approvals[held_id] = ToolApproved()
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
        held_action_ids = {
            cid: deps.current_step_action_ids[cid]
            for cid in held_ids
            if cid in deps.current_step_action_ids
        }
        ttl_seconds, interrupt_expires_at = compute_approval_interrupt_expiry(deps.settings.run)
        return {
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "raw_payload": {
                "actions": _build_approval_actions(
                    approval_calls or requests.approvals,
                    deps=deps,
                    expires_at=interrupt_expires_at,
                )
            },
            "held_call_ids": held_ids,
            "held_action_ids": held_action_ids,
            "ttl_seconds": ttl_seconds,
            "expires_at": interrupt_expires_at.isoformat(),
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
    """基于纯 AgentDriver 适配器与统一外层 1C 提交循环的薄层 Harness 步骤推进引擎。"""
    cfg, state, tb = deps.run_config, deps.state, deps.resolved_toolset
    default_unknown_win = deps.settings.run.unknown_model_context_window
    compaction_policy = DEFAULT_COMPACTION_POLICY
    trigger_tokens, target_tokens = cfg.effective_compaction_thresholds(
        default_window=default_unknown_win,
        policy=compaction_policy,
    )
    keep_tokens = cfg.effective_compaction_keep_tokens(
        default_window=default_unknown_win,
        policy=compaction_policy,
    )
    clamp_part_tokens = cfg.compaction_clamp_part_tokens(
        default_window=default_unknown_win,
        policy=compaction_policy,
    )
    compact_on_request_min = cfg.compaction_on_request_min_tokens(
        default_window=default_unknown_win,
        policy=compaction_policy,
    )
    clear_tool_min = cfg.compaction_clear_tool_min_tokens(
        default_window=default_unknown_win,
        policy=compaction_policy,
    )
    extra_caps = tuple(getattr(tb, "capabilities", ()) or ())
    extra_toolsets = tuple(getattr(tb, "extra_toolsets", ()) or ())
    context_cap = ContextAndSteeringCapability(deps)
    governed_summary_model = context_cap.wrap_compaction_model(
        deps.summary_model if deps.summary_model is not None else model
    )
    summarizer = SummarizingCompaction(
        model=governed_summary_model,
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
        DeduplicateFileReads(file_key=workspace_file_key),
        ClearToolResults(keep_turns=compaction_policy.clear_tool_keep_turns, min_clear_tokens=clear_tool_min),
        semantic_compactor,
    ]
    tiered_compaction = _AdaptiveTieredCompaction(tiers=compaction_tiers, target_tokens=target_tokens)
    threshold_cap = CompactionThreshold(tokens=trigger_tokens)
    capabilities: list[AbstractCapability[Any]] = [
        *extra_caps,
        ClampOversizedMessages(max_part_tokens=clamp_part_tokens),
        threshold_cap,
        CompactOnRequest(min_tokens=compact_on_request_min, max_per_run=None),
        tiered_compaction,
        SemanticLivenessCapability(
            window_steps=deps.settings.run.stagnation_window_steps,
            strike2_window_steps=deps.settings.run.stagnation_strike2_window_steps,
            error_collision_threshold=deps.settings.run.stagnation_error_collision_threshold,
            min_window_tokens=deps.settings.run.stagnation_min_window_tokens,
        ),
        _make_loop_capability(),
        WrapUpAtLimits(),
        context_cap,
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
    committed_model_step_seq = 0
    recorded_usage = [0, 0, 0, 0, 0, 0, 0]
    accounted_wire_calls = 0
    accounted_wire_tokens = 0
    accounted_wire_unknown_calls = 0
    accounted_wire_unknown_tokens = 0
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
        nonlocal accounted_wire_calls, accounted_wire_tokens, accounted_wire_unknown_calls, accounted_wire_unknown_tokens
        d_req, d_tool, d_tok, d_in, d_cached, d_out, d_reason = _compute_usage_deltas(usage)
        wire_calls_delta = max(0, deps.wire_settled_model_calls - accounted_wire_calls)
        wire_tokens_delta = max(0, deps.wire_settled_total_tokens - accounted_wire_tokens)
        wire_unknown_calls_delta = max(0, deps.wire_unknown_model_calls - accounted_wire_unknown_calls)
        wire_unknown_tokens_delta = max(0, deps.wire_unknown_total_tokens - accounted_wire_unknown_tokens)
        if deps.lease_token:
            d_req = max(d_req, wire_calls_delta)
            d_tok = max(d_tok, wire_tokens_delta)
        residual_root_calls = max(0, d_req - wire_calls_delta - wire_unknown_calls_delta)
        residual_root_tokens = max(0, d_tok - wire_tokens_delta - wire_unknown_tokens_delta)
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
                rollup_root_usage=(residual_root_calls > 0 or residual_root_tokens > 0),
            )
            accounted_wire_calls += min(wire_calls_delta, d_req)
            accounted_wire_tokens += min(wire_tokens_delta, d_tok)
            accounted_wire_unknown_calls += wire_unknown_calls_delta
            accounted_wire_unknown_tokens += wire_unknown_tokens_delta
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
        nonlocal last_cp_id, run_checkpoint_id, step_index, committed_model_step_seq, step_commit_failed
        nonlocal accounted_wire_calls, accounted_wire_tokens, accounted_wire_unknown_calls, accounted_wire_unknown_tokens
        next_step = step_index + 1
        pre_items = await prepare_serialized_messages(state)
        d_req, d_tool, d_tok, d_in, d_cached, d_out, d_reason = _compute_usage_deltas(usage)
        wire_calls_delta = max(0, deps.wire_settled_model_calls - accounted_wire_calls)
        wire_tokens_delta = max(0, deps.wire_settled_total_tokens - accounted_wire_tokens)
        wire_unknown_calls_delta = max(0, deps.wire_unknown_model_calls - accounted_wire_unknown_calls)
        wire_unknown_tokens_delta = max(0, deps.wire_unknown_total_tokens - accounted_wire_unknown_tokens)
        if deps.lease_token and node_name == "model":
            d_req = max(d_req, wire_calls_delta)
            d_tok = max(d_tok, wire_tokens_delta)
        residual_root_calls = max(0, d_req - wire_calls_delta - wire_unknown_calls_delta)
        residual_root_tokens = max(0, d_tok - wire_tokens_delta - wire_unknown_tokens_delta)
        step_inc = 1 if node_name == "model" else 0
        next_model_step_seq = (committed_model_step_seq + 1) if step_inc > 0 else None
        committed_action_ids: dict[str, str] = {}

        try:
            async with deps.sessions.begin() as db:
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
                if planned_actions:
                    prepared_rows = await prepare_planned_tool_actions(
                        db,
                        tenant_id=deps.attempt.tenant_id,
                        run_id=cfg.run_id,
                        committed_step_id=snap.id,
                        items=planned_actions,
                    )
                    committed_action_ids = {row.tool_call_id: row.id for row in prepared_rows}
                elif node_name in ("action", "control") and deps.current_step_action_ids:
                    for pending_action_id in deps.current_step_action_ids.values():
                        await settle_unstarted_action(
                            db,
                            pending_action_id,
                            tenant_id=deps.attempt.tenant_id,
                            attempt=deps.attempt,
                            outcome=ToolActionState.FAILED,
                            failure_disposition=ToolFailureDisposition.NOT_SENT,
                            result_ref={
                                "error": "not_dispatched_in_step",
                                "content": "工具调用在参数校验或工具路由阶段被拦截，未发出。",
                            },
                        )
                if (ack_inbox_ids or node_name == "model") and (inbox_ack_providers := iter_run_inbox_ack_providers()):
                    current_run_for_inbox = await db.get(AgentRun, cfg.run_id)
                    if current_run_for_inbox is not None:
                        for ack_provider in inbox_ack_providers:
                            await ack_provider(db, current_run_for_inbox, ack_inbox_ids)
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
                        rollup_root_usage=(residual_root_calls > 0 or residual_root_tokens > 0),
                        root_model_calls_delta=residual_root_calls,
                        root_total_tokens_delta=residual_root_tokens,
                        reasoning_steps_delta=step_inc,
                        step_seq=next_model_step_seq,
                    )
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
        if next_model_step_seq is not None:
            committed_model_step_seq = next_model_step_seq
        if deps.attempt.token and (wire_calls_delta or wire_tokens_delta or wire_unknown_calls_delta or wire_unknown_tokens_delta):
            accounted_wire_calls += min(wire_calls_delta, d_req)
            accounted_wire_tokens += min(wire_tokens_delta, d_tok)
            accounted_wire_unknown_calls += wire_unknown_calls_delta
            accounted_wire_unknown_tokens += wire_unknown_tokens_delta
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
    authoritative_workspace_ref: Any = None
    for cap in deps.resolved_toolset.capabilities:
        cap_ws = getattr(cap, "workspace", None)
        ws_ref = getattr(cap_ws, "ref", None) if cap_ws is not None else None
        if ws_ref is not None:
            authoritative_workspace_ref = ws_ref
            break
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
            canonicalize_args=canonicalize_tool_arguments,
            build_paused_interrupt=lambda reqs: _build_paused_interrupt(reqs, deps=deps),
            make_planned_action=PlannedToolActionInput,
            on_tool_executing=lambda: _sync_execution_phase(deps, RunExecutionPhase.TOOL_EXECUTING),
            make_fenced_error=RunConflictError,
            retry_window_expired_types=(ModelRetryWindowExpired,),
            classify_failure=classify_model_failure,
            workspace=authoritative_workspace_ref,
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
            has_unflushed_wire = (
                deps.wire_settled_model_calls > accounted_wire_calls
                or deps.wire_settled_total_tokens > accounted_wire_tokens
            )
            if (active_usage is not None or has_unflushed_wire) and not step_commit_failed and not isinstance(close_err, RunConflictError):
                async with deps.sessions.begin() as db:
                    await _flush_usage(db, active_usage)
        with suppress(asyncio.CancelledError, Exception):
            await asyncio.shield(bridge.close(error=close_err, cancelled=close_cancelled))

    return LoopOutcome(checkpoint_id=last_cp_id, messages=list(state.messages), state=state, step_index=step_index)
