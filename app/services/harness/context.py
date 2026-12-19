# -*- coding: utf-8 -*-
"""Harness 步骤快照持久化与分叉/闭合管理（DB 存储适配层；纯编解码与 L0-L5 装配器见 state.py）。"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from typing import Any
from uuid import uuid4

from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    UserPromptPart,
)
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.run import AgentRun, AgentRunMessage, RunStepSnapshot, ThreadMessageChunk
from app.services.harness.state import (
    CANCELLED_CONTEXT_NOTE as CANCELLED_CONTEXT_NOTE,
    DEFAULT_COMPACTION_INPUT_BUDGET as DEFAULT_COMPACTION_INPUT_BUDGET,
    AssembledModelRequest as AssembledModelRequest,
    HarnessState as HarnessState,
    ModelExecutionTimeout as ModelExecutionTimeout,
    ModelProviderTimeout as ModelProviderTimeout,
    RuntimeRunConfig as RuntimeRunConfig,
    assemble_model_request_context as assemble_model_request_context,
    build_user_prompt_content as build_user_prompt_content,
    chunk_sha256,
    close_interrupted_messages as close_interrupted_messages,
    deserialize_messages as deserialize_messages,
    resolve_snapshot_messages as resolve_snapshot_messages,
    sanitize_messages_for_model as sanitize_messages_for_model,
    serialize_messages as serialize_messages,
    serialize_single_message as serialize_single_message,
    strip_unclosed_trailing_tool_calls as strip_unclosed_trailing_tool_calls,
)
from app.services.runs.hooks import (
    read_committed_checkpoint,
    register_run_state_listener,
    unregister_run_state_listener,
    write_committed_checkpoint,
)
from app.services.runs.lifecycle import (
    STEP_CURSOR_VERSION as STEP_CURSOR_VERSION,
    CursorPhase as CursorPhase,
    RunConflictError,
    StepCursor as StepCursor,
    UnsupportedCursorVersionError as UnsupportedCursorVersionError,
    bind_terminal_closed_checkpoint,
    decode_step_cursor as decode_step_cursor,
)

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
