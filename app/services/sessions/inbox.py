# -*- coding: utf-8 -*-
"""会话反应式收件箱：事件幂等入队、同线程防抖合并唤醒、运行态直投消费与空闲自动续接。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
from typing import Any
from uuid import uuid4

from loguru import logger
from sqlalchemy import and_, exists, not_, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context_budget import DEFAULT_CONTEXT_WINDOW, MAX_RUN_INPUT_CHARS, estimate_tokens
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import RunExecutionMode, RunState, RunTriggerSource
from app.core.enums.tool import BuiltinCapability
from app.core.settings import McpSettings, RunRuntimeSettings, WorkerSettings
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import AsyncSessionLocal
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.session import AgentSession, SessionInboxEvent
from app.services.agents.service import (
    can_invoke_agent,
    ensure_user_default_agent,
    extract_published_agent_mcp_connections,
    extract_published_agent_skill_ids,
    project_agent_for_consumer,
    render_agent_prompt,
    resolve_direct_agent_workspace_mode,
)
from app.services.projects.service import get_owned_project_summary
from app.services.runtime.contracts import (
    register_run_inbox_ack_provider,
    register_run_inbox_delivery_provider,
)
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    PostCommitSignals,
    RunConflictError,
    create_run,
    flush_post_commit_signals,
    pop_post_commit_signals,
    queue_blackboard_revision,
    queue_run_notification,
    queue_worker_wakeup,
)
from app.services.runtime.streaming.sse import bump_blackboard_revision
from app.services.sessions.service import effective_session_model, is_delegated_subagent_run, validate_session_model
from app.services.skills.bindings import snapshot_run_skills
from app.services.tools.bindings import snapshot_run_tools

SESSION_INBOX_WAKEUP_REASON = "session_inbox_due"
INBOX_PLUGIN_NAME = "sessions_inbox"

INBOX_STATE_PENDING = "pending"
INBOX_STATE_CLAIMED = "claimed"
INBOX_STATE_CONSUMED = "consumed"
INBOX_STATE_EXPIRED = "expired"

INBOX_SOURCE_SUBAGENT_TERMINAL = "subagent_terminal"
INBOX_SOURCE_SUBAGENT_BLOCKED = "subagent_blocked"
INBOX_SOURCE_WORKSPACE_TASK_TERMINAL = "workspace_task_terminal"
INBOX_SOURCE_EXTERNAL_SIGNAL = "external_signal"

INBOX_DEFAULT_COALESCE_SECONDS = 2.5
INBOX_CLAIM_LEASE_SECONDS = WorkerSettings().job_lease_seconds
INBOX_MAX_BATCH_SIZE = 50


def _build_inbox_lease_token(worker_id: str) -> str:
    """生成携带 Worker 归属前缀的 36 字符内收件箱认领租约令牌。"""
    cleaned = (worker_id or "").strip()
    if cleaned:
        return f"{cleaned[:18]}:{uuid4().hex[:16]}"
    return str(uuid4())


@dataclass(frozen=True, slots=True)
class SessionInboxBatchClaim:
    """Worker 从数据库原子认领的同线程合并唤醒收件箱事件批次。"""

    tenant_id: int
    session_id: str
    thread_id: str
    owner_id: int
    space_id: str | None
    event_ids: tuple[str, ...]
    lease_token: str


async def enqueue_session_inbox_event(
    db: AsyncSession,
    *,
    session_id: str,
    thread_id: str,
    owner_id: int,
    source_kind: str,
    source_run_id: str | None,
    payload: Mapping[str, Any],
    space_id: str | None = None,
    coalesce_seconds: float = INBOX_DEFAULT_COALESCE_SECONDS,
    source_cancel_epoch: int | None = None,
    now: datetime | None = None,
) -> SessionInboxEvent | None:
    """幂等写入会话收件箱事件，继承来源作用域 cancel_epoch 并严格按世代拦截旧取消墓碑前迟到投递。"""
    cleaned_sid = (session_id or "").strip()
    cleaned_tid = (thread_id or "").strip()
    cleaned_kind = (source_kind or "").strip()[:32]
    cleaned_src_run = (source_run_id or "").strip() or None
    if not cleaned_sid or not cleaned_tid or not cleaned_kind or owner_id <= 0:
        return None
    if cleaned_kind == INBOX_SOURCE_SUBAGENT_TERMINAL and str(payload.get("state") or "").strip().lower() == RunState.CANCELLED.value:
        return None

    current_time = now or shanghai_now(naive=True)
    current_session_epoch = int(
        (
            await db.scalar(
                select(AgentSession.cancel_epoch).where(
                    AgentSession.id == cleaned_sid,
                    AgentSession.is_deleted == 0,
                )
            )
        )
        or 0
    )
    if source_cancel_epoch is not None:
        effective_epoch = max(0, int(source_cancel_epoch))
    elif cleaned_src_run is not None:
        raw_src_epoch = await db.scalar(select(AgentRun.cancel_epoch).where(AgentRun.id == cleaned_src_run))
        effective_epoch = int(raw_src_epoch) if raw_src_epoch is not None else current_session_epoch
    else:
        effective_epoch = current_session_epoch

    if effective_epoch < current_session_epoch:
        return None

    if cleaned_src_run is not None:
        existing = await db.scalar(
            select(SessionInboxEvent).where(
                SessionInboxEvent.session_id == cleaned_sid,
                SessionInboxEvent.source_kind == cleaned_kind,
                SessionInboxEvent.source_run_id == cleaned_src_run,
                SessionInboxEvent.is_deleted == 0,
            )
        )
        if existing is not None:
            return existing

    target_due = current_time + timedelta(seconds=max(0.0, float(coalesce_seconds)))
    event = SessionInboxEvent(
        id=str(uuid4()),
        session_id=cleaned_sid,
        thread_id=cleaned_tid,
        owner_id=int(owner_id),
        space_id=space_id,
        source_kind=cleaned_kind,
        source_run_id=cleaned_src_run,
        payload=dict(payload),
        state=INBOX_STATE_PENDING,
        due_at=target_due,
        cancel_epoch=effective_epoch,
        is_deleted=0,
        status=1,
    )
    try:
        async with db.begin_nested():
            db.add(event)
            await db.flush()
    except IntegrityError:
        if cleaned_src_run is not None:
            return await db.scalar(
                select(SessionInboxEvent).where(
                    SessionInboxEvent.session_id == cleaned_sid,
                    SessionInboxEvent.source_kind == cleaned_kind,
                    SessionInboxEvent.source_run_id == cleaned_src_run,
                    SessionInboxEvent.is_deleted == 0,
                )
            )
        return None

    # 将同 thread_id 尚未消费的 pending 事件的 due_at 统一后移至最新防抖窗末尾，实现同波次多子任务合并唤醒
    await db.execute(
        update(SessionInboxEvent)
        .where(
            SessionInboxEvent.thread_id == cleaned_tid,
            SessionInboxEvent.state == INBOX_STATE_PENDING,
            SessionInboxEvent.is_deleted == 0,
            SessionInboxEvent.due_at < target_due,
        )
        .values(due_at=target_due, update_time=current_time)
        .execution_options(synchronize_session=False)
    )
    queue_worker_wakeup(db, SESSION_INBOX_WAKEUP_REASON)
    queue_blackboard_revision(db, session_id=cleaned_sid)
    return event


def format_inbox_event_summary(event: SessionInboxEvent) -> str:
    """将单条收件箱事件无损格式化为人类与模型均易读的结构化摘要文本（保留全文/交付物指针与 100% 交付物清单）。"""
    payload = event.payload if isinstance(event.payload, dict) else {}
    kind = event.source_kind
    src_id = event.source_run_id or str(payload.get("run_id") or "")
    label = str(payload.get("name") or payload.get("task") or payload.get("topic_title") or "后台任务").strip()
    state = str(payload.get("state") or "").strip()
    answer = str(
        payload.get("answer")
        or payload.get("answer_preview")
        or payload.get("summary")
        or payload.get("reason")
        or ""
    ).strip()
    full_art_id = str(payload.get("full_output_artifact_id") or "").strip()
    full_art_name = str(payload.get("full_output_filename") or "").strip()
    artifacts = payload.get("artifacts") if isinstance(payload.get("artifacts"), list) else []

    if kind == INBOX_SOURCE_SUBAGENT_TERMINAL:
        header = f"[后台子代理终态] {label} (run_id={src_id}, state={state or 'completed'})"
    elif kind == INBOX_SOURCE_SUBAGENT_BLOCKED:
        ikind = str(payload.get("interrupt_kind") or "waiting_human")
        iid = str(payload.get("interrupt_id") or "")
        header = f"[后台子代理等待人工确认] {label} (run_id={src_id}, interrupt_kind={ikind}, interrupt_id={iid})"
    elif kind == INBOX_SOURCE_WORKSPACE_TASK_TERMINAL:
        header = f"[工作区任务完成通知] {label} (run_id={src_id}, state={state or 'completed'})"
    else:
        header = f"[外部事件信号:{kind}] {label}" + (f" (run_id={src_id})" if src_id else "")

    lines = [header]
    if answer:
        lines.append(f"答复内容：\n{answer}")
    if full_art_id:
        lines.append(
            f"完整输出交付物：{full_art_name or full_art_id}（artifact_id={full_art_id}，可通过 /input/{full_art_name or full_art_id} 或产物读取接口查阅全文）"
        )
    if artifacts:
        art_parts = [
            f"{a.get('filename', 'file')}(artifact_id={a.get('artifact_id', '')})"
            for a in artifacts
            if isinstance(a, Mapping)
        ]
        if art_parts:
            lines.append("产出交付物：" + "、".join(art_parts))
    return "\n".join(lines)


def _inbox_wakeup_header_lines(count: int) -> list[str]:
    return [
        f"[系统反应式收件箱合并唤醒] 共收到 {count} 条已到达的异步事件，请综合以下最新进展向用户汇报或推进后续计划：",
        "",
    ]


def _format_inbox_event_block(index: int, ev: SessionInboxEvent, *, include_raw_json: bool = True) -> str:
    block_lines = [f"{index}. {format_inbox_event_summary(ev)}"]
    if include_raw_json and ev.payload:
        raw_json = json.dumps(ev.payload, ensure_ascii=False)
        block_lines.append(f"   结构化载荷：{raw_json}")
    return "\n".join(block_lines)


def _format_compact_oversized_event_block(index: int, ev: SessionInboxEvent, *, max_block_chars: int) -> str:
    """当首条事件自身超出单次运行输入上限时，优先省去重复结构化 JSON 载荷并保留完整交付物指针，避免卡死收件箱队列。"""
    without_raw = _format_inbox_event_block(index, ev, include_raw_json=False)
    if len(without_raw) <= max_block_chars:
        return without_raw

    payload = ev.payload if isinstance(ev.payload, dict) else {}
    summary_lines = format_inbox_event_summary(ev).splitlines()
    header = summary_lines[0] if summary_lines else f"[外部事件信号:{ev.source_kind}]"
    pointer_lines = [
        line
        for line in summary_lines[1:]
        if line.startswith(("完整输出交付物：", "产出交付物："))
    ]
    base_parts = [f"{index}. {header}", *pointer_lines]
    base_text = "\n".join(base_parts)
    if len(base_text) >= max_block_chars:
        return base_text[:max_block_chars]

    answer = str(
        payload.get("answer")
        or payload.get("answer_preview")
        or payload.get("summary")
        or payload.get("reason")
        or ""
    ).strip()
    if not answer:
        return base_text

    notice = "\n...[单条事件正文超出运行输入上限，已保留首尾摘要，请通过上述交付物指针查阅全文]...\n"
    prefix = "答复内容：\n"
    extra_sep = 1  # newline before answer section
    avail_for_answer = max_block_chars - len(base_text) - extra_sep - len(prefix) - len(notice)
    if avail_for_answer <= 32:
        return base_text
    head_len = avail_for_answer // 2
    tail_len = avail_for_answer - head_len
    compacted_answer = f"{answer[:head_len]}{notice}{answer[-tail_len:]}" if tail_len > 0 else answer[:head_len]
    assembled = "\n".join([f"{index}. {header}", f"{prefix}{compacted_answer}", *pointer_lines])
    return assembled[:max_block_chars]


def format_inbox_wakeup_envelope(events: Sequence[SessionInboxEvent]) -> str:
    """将同波次合并认领的多条收件箱事件无损封装为结构化续接信封，严禁半截破坏 JSON 或硬截断。"""
    lines = _inbox_wakeup_header_lines(len(events))
    for idx, ev in enumerate(events, start=1):
        lines.append(_format_inbox_event_block(idx, ev))
    return "\n".join(lines)


def pack_inbox_wakeup_events(
    events: Sequence[SessionInboxEvent],
    *,
    max_tokens: int | None = None,
    max_chars: int = MAX_RUN_INPUT_CHARS,
) -> tuple[list[SessionInboxEvent], list[SessionInboxEvent], str]:
    """按上下文 Token 与单次运行最大字符上限（MAX_RUN_INPUT_CHARS）严格按 FIFO 整条装填收件箱事件；
    超出任一上限时立即停止并将当前及后续全部未确认事件留待下一轮投递，绝不乱序越过或截断破坏 JSON。
    """
    if not events:
        return [], [], ""

    token_limit = int(max_tokens) if (max_tokens is not None and max_tokens > 0) else None
    char_limit = max(1, int(max_chars)) if max_chars > 0 else MAX_RUN_INPUT_CHARS

    selected: list[SessionInboxEvent] = []
    selected_blocks: list[str] = []
    deferred: list[SessionInboxEvent] = []
    header_overhead = 64
    used_tokens = header_overhead
    blocks_char_sum = 0

    for idx, ev in enumerate(events):
        new_count = len(selected) + 1
        header_base_len = len(_inbox_wakeup_header_lines(new_count)[0]) + 1 + new_count
        block = _format_inbox_event_block(new_count, ev)
        block_tokens = estimate_tokens(block) + 8
        candidate_chars = header_base_len + blocks_char_sum + len(block)

        exceeds_tokens = token_limit is not None and (used_tokens + block_tokens > token_limit)
        exceeds_chars = candidate_chars > char_limit

        if selected and (exceeds_tokens or exceeds_chars):
            # 严格 FIFO：一旦出现放不下的事件，当前事件及全部后续事件整批延后至下一波次
            deferred.extend(events[idx:])
            break

        if not selected and exceeds_chars:
            max_first_block_chars = max(1, char_limit - header_base_len)
            block = _format_compact_oversized_event_block(1, ev, max_block_chars=max_first_block_chars)
            block_tokens = estimate_tokens(block) + 8

        selected.append(ev)
        selected_blocks.append(block)
        used_tokens += block_tokens
        blocks_char_sum += len(block)

    envelope = "\n".join([*_inbox_wakeup_header_lines(len(selected)), *selected_blocks])
    return selected, deferred, envelope


async def peek_running_inbox_events(db: AsyncSession, run: AgentRun) -> list[dict[str, Any]]:
    """RunInboxDeliveryProvider（只读）：主运行处于 RUNNING 时，在模型调用前只读窥视到期 pending 事件，绝不在模型调用前落库消费。"""
    if is_delegated_subagent_run(run) or run.session_id is None or run.state != RunState.RUNNING:
        return []
    now = shanghai_now(naive=True)
    pending_rows = list(
        (
            await db.scalars(
                select(SessionInboxEvent)
                .where(
                    SessionInboxEvent.thread_id == run.thread_id,
                    SessionInboxEvent.session_id == run.session_id,
                    SessionInboxEvent.state == INBOX_STATE_PENDING,
                    SessionInboxEvent.is_deleted == 0,
                    SessionInboxEvent.due_at <= now,
                )
                .order_by(SessionInboxEvent.create_time.asc(), SessionInboxEvent.id.asc())
                .limit(INBOX_MAX_BATCH_SIZE)
            )
        ).all()
    )
    if not pending_rows:
        return []
    current_session_epoch = int(
        (
            await db.scalar(
                select(AgentSession.cancel_epoch).where(
                    AgentSession.id == run.session_id,
                    AgentSession.is_deleted == 0,
                )
            )
        )
        or 0
    )
    effective_floor = max(current_session_epoch, int(run.cancel_epoch or 0))
    if effective_floor > 0:
        pending_rows = [ev for ev in pending_rows if int(ev.cancel_epoch or 0) >= effective_floor]
        if not pending_rows:
            return []
    return [
        {
            "id": ev.id,
            "source_kind": ev.source_kind,
            "source_run_id": ev.source_run_id,
            "session_id": ev.session_id,
            "thread_id": ev.thread_id,
            "payload": dict(ev.payload or {}),
            "summary": format_inbox_event_summary(ev),
            "created_at": (ev.create_time or now).isoformat(),
        }
        for ev in pending_rows
    ]


async def _expire_pre_tombstone_pending_inbox_events(
    db: AsyncSession,
    run: AgentRun,
    *,
    now: datetime,
) -> int:
    """在写事务内将低于会话当前 cancel_epoch 世代的到期 pending 收件箱事件原子过期。"""
    if is_delegated_subagent_run(run) or run.session_id is None:
        return 0
    current_session_epoch = int(
        (
            await db.scalar(
                select(AgentSession.cancel_epoch).where(
                    AgentSession.id == run.session_id,
                    AgentSession.is_deleted == 0,
                )
            )
        )
        or 0
    )
    effective_floor = max(current_session_epoch, int(run.cancel_epoch or 0))
    if effective_floor <= 0:
        return 0
    expired_ids = list(
        (
            await db.scalars(
                update(SessionInboxEvent)
                .where(
                    SessionInboxEvent.thread_id == run.thread_id,
                    SessionInboxEvent.session_id == run.session_id,
                    SessionInboxEvent.state == INBOX_STATE_PENDING,
                    SessionInboxEvent.is_deleted == 0,
                    SessionInboxEvent.due_at <= now,
                    SessionInboxEvent.cancel_epoch < effective_floor,
                )
                .values(
                    state=INBOX_STATE_EXPIRED,
                    lease_token=None,
                    lease_expires_at=None,
                    update_time=now,
                )
                .returning(SessionInboxEvent.id)
                .execution_options(synchronize_session=False)
            )
        ).all()
    )
    return len(expired_ids)


async def ack_running_inbox_events(db: AsyncSession, run: AgentRun, event_ids: Sequence[str]) -> int:
    """RunInboxAckProvider：与步骤提交同事务原子确认已注入模型的收件箱事件并清理取消墓碑前残余 pending 事件，CAS 失败随事务整体回滚。"""
    if is_delegated_subagent_run(run) or run.session_id is None:
        return 0
    now = shanghai_now(naive=True)
    expired_count = await _expire_pre_tombstone_pending_inbox_events(db, run, now=now)
    target_ids = [eid for eid in dict.fromkeys(event_ids) if eid]
    consumed_ids: list[str] = []
    if target_ids:
        consumed_ids = list(
            (
                await db.scalars(
                    update(SessionInboxEvent)
                    .where(
                        SessionInboxEvent.id.in_(target_ids),
                        SessionInboxEvent.thread_id == run.thread_id,
                        SessionInboxEvent.session_id == run.session_id,
                        SessionInboxEvent.state == INBOX_STATE_PENDING,
                        SessionInboxEvent.is_deleted == 0,
                    )
                    .values(
                        state=INBOX_STATE_CONSUMED,
                        consumed_by_run_id=run.id,
                        lease_token=None,
                        lease_expires_at=None,
                        update_time=now,
                    )
                    .returning(SessionInboxEvent.id)
                    .execution_options(synchronize_session=False)
                )
            ).all()
        )
    if consumed_ids or expired_count > 0:
        queue_blackboard_revision(db, session_id=run.session_id, project_id=run.project_id)
    return len(consumed_ids)


async def consume_running_inbox_events(db: AsyncSession, run: AgentRun) -> list[dict[str, Any]]:
    """组合只读窥视与原子确认（供独立调用方/测试使用；主循环使用 peek + step-commit 同事务 ack）。"""
    items = await peek_running_inbox_events(db, run)
    acked = await ack_running_inbox_events(db, run, [str(item["id"]) for item in items])
    return items if (items and acked > 0) else []


async def claim_due_session_inbox_batch(
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    now: datetime | None = None,
    lease_seconds: int = INBOX_CLAIM_LEASE_SECONDS,
    include_not_due: bool = False,
) -> SessionInboxBatchClaim | None:
    """在 system_cross_tenant_scope 短事务内认领目标 thread_id 空闲且满足 Barrier Drain 条件的整批收件箱事件。"""
    current_time = now or shanghai_now(naive=True)

    active_thread_run = exists(
        select(AgentRun.id).where(
            AgentRun.thread_id == SessionInboxEvent.thread_id,
            AgentRun.is_deleted == 0,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
    )
    future_sib = SessionInboxEvent.__table__.alias("future_pending_inbox")
    has_future_pending = exists(
        select(future_sib.c.id).where(
            future_sib.c.thread_id == SessionInboxEvent.thread_id,
            future_sib.c.state == INBOX_STATE_PENDING,
            future_sib.c.is_deleted == 0,
            future_sib.c.due_at > current_time,
        )
    )
    has_inflight_bg_subagents = exists(
        select(AgentRun.id).where(
            AgentRun.session_id == SessionInboxEvent.session_id,
            AgentRun.parent_run_id.is_not(None),
            AgentRun.execution_mode == RunExecutionMode.BACKGROUND.value,
            AgentRun.is_deleted == 0,
            AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING, RunState.CANCEL_REQUESTED)),
        )
    )
    urgent_sib = SessionInboxEvent.__table__.alias("urgent_pending_inbox")
    has_immediate_wakeup_event = exists(
        select(urgent_sib.c.id).where(
            urgent_sib.c.thread_id == SessionInboxEvent.thread_id,
            urgent_sib.c.state == INBOX_STATE_PENDING,
            urgent_sib.c.is_deleted == 0,
            urgent_sib.c.source_kind != INBOX_SOURCE_SUBAGENT_TERMINAL,
        )
    )

    pending_cond = (
        SessionInboxEvent.state == INBOX_STATE_PENDING
        if include_not_due
        else and_(
            SessionInboxEvent.state == INBOX_STATE_PENDING,
            SessionInboxEvent.due_at <= current_time,
            not_(has_future_pending),
        )
    )
    expired_claimed_cond = and_(
        SessionInboxEvent.state == INBOX_STATE_CLAIMED,
        or_(
            SessionInboxEvent.lease_expires_at.is_(None),
            SessionInboxEvent.lease_expires_at <= current_time,
        ),
    )
    due_predicate = and_(
        SessionInboxEvent.is_deleted == 0,
        not_(active_thread_run),
        or_(
            not_(has_inflight_bg_subagents),
            has_immediate_wakeup_event,
            SessionInboxEvent.source_kind != INBOX_SOURCE_SUBAGENT_TERMINAL,
        ),
        or_(pending_cond, expired_claimed_cond),
    )

    with system_cross_tenant_scope("claim_session_inbox"):
        async with sessions.begin() as db:
            bind = db.get_bind()
            is_pg = bind is not None and bind.dialect.name == "postgresql"
            for _ in range(16):
                seed_stmt = (
                    select(SessionInboxEvent)
                    .where(due_predicate)
                    .order_by(SessionInboxEvent.due_at.asc(), SessionInboxEvent.create_time.asc(), SessionInboxEvent.id.asc())
                )
                if is_pg:
                    seed = await db.scalar(seed_stmt.limit(1).with_for_update(skip_locked=True))
                else:
                    seed = await db.scalar(seed_stmt.limit(1))
                if seed is None:
                    return None

                batch_pending = (
                    SessionInboxEvent.state == INBOX_STATE_PENDING
                    if include_not_due
                    else and_(
                        SessionInboxEvent.state == INBOX_STATE_PENDING,
                        SessionInboxEvent.due_at <= current_time,
                    )
                )
                batch_stmt = (
                    select(SessionInboxEvent.id)
                    .where(
                        SessionInboxEvent.tenant_id == seed.tenant_id,
                        SessionInboxEvent.session_id == seed.session_id,
                        SessionInboxEvent.thread_id == seed.thread_id,
                        SessionInboxEvent.is_deleted == 0,
                        or_(batch_pending, expired_claimed_cond),
                    )
                    .order_by(SessionInboxEvent.create_time.asc(), SessionInboxEvent.id.asc())
                    .limit(INBOX_MAX_BATCH_SIZE)
                )
                if is_pg:
                    batch_stmt = batch_stmt.with_for_update(skip_locked=True)
                target_ids = list((await db.scalars(batch_stmt)).all())
                if not target_ids:
                    return None

                lease_token = _build_inbox_lease_token(worker_id)
                lease_expires_at = current_time + timedelta(seconds=max(1, int(lease_seconds)))
                claimed_ids = list(
                    (
                        await db.scalars(
                            update(SessionInboxEvent)
                            .where(
                                SessionInboxEvent.id.in_(target_ids),
                                SessionInboxEvent.is_deleted == 0,
                                or_(batch_pending, expired_claimed_cond),
                            )
                            .values(
                                state=INBOX_STATE_CLAIMED,
                                lease_token=lease_token,
                                lease_expires_at=lease_expires_at,
                                update_time=current_time,
                            )
                            .returning(SessionInboxEvent.id)
                            .execution_options(synchronize_session=False)
                        )
                    ).all()
                )
                if claimed_ids:
                    ordered = tuple(eid for eid in target_ids if eid in set(claimed_ids))
                    return SessionInboxBatchClaim(
                        tenant_id=int(seed.tenant_id),
                        session_id=seed.session_id,
                        thread_id=seed.thread_id,
                        owner_id=int(seed.owner_id),
                        space_id=seed.space_id,
                        event_ids=ordered,
                        lease_token=lease_token,
                    )
    return None


async def _mark_claimed_batch(
    db: AsyncSession,
    batch: SessionInboxBatchClaim,
    *,
    state: str,
    consumed_by_run_id: str | None = None,
    retry_delay_seconds: float | None = None,
    event_ids: Sequence[str] | None = None,
    now: datetime,
) -> None:
    target_ids = tuple(event_ids) if event_ids is not None else batch.event_ids
    if not target_ids:
        return
    values: dict[str, Any] = {
        "state": state,
        "lease_token": None,
        "lease_expires_at": None,
        "update_time": now,
    }
    if consumed_by_run_id is not None:
        values["consumed_by_run_id"] = consumed_by_run_id
    if retry_delay_seconds is not None:
        values["due_at"] = now + timedelta(seconds=max(0.0, float(retry_delay_seconds)))
    await db.execute(
        update(SessionInboxEvent)
        .where(
            SessionInboxEvent.id.in_(target_ids),
            SessionInboxEvent.state == INBOX_STATE_CLAIMED,
            SessionInboxEvent.lease_token == batch.lease_token,
            SessionInboxEvent.is_deleted == 0,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )


async def execute_session_inbox_wakeup(
    batch: SessionInboxBatchClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> AgentRun | None:
    """在 tenant_scope 下将同批收件箱事件打包成信封并派生 trigger_source='reactive_wakeup' 续接主运行。"""
    active_run_settings = run_settings or RunRuntimeSettings()
    signals = PostCommitSignals()
    created_run: AgentRun | None = None
    project_id: str | None = None

    with tenant_scope(batch.tenant_id):
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            events = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent)
                        .where(
                            SessionInboxEvent.id.in_(batch.event_ids),
                            SessionInboxEvent.state == INBOX_STATE_CLAIMED,
                            SessionInboxEvent.lease_token == batch.lease_token,
                            SessionInboxEvent.is_deleted == 0,
                        )
                        .order_by(SessionInboxEvent.create_time.asc(), SessionInboxEvent.id.asc())
                    )
                ).all()
            )
            if not events:
                return None

            session = await db.scalar(
                select(AgentSession).where(
                    AgentSession.id == batch.session_id,
                    AgentSession.is_deleted == 0,
                )
            )
            if session is None or session.archived:
                await _mark_claimed_batch(db, batch, state=INBOX_STATE_EXPIRED, now=now)
                return None

            stale_ids: list[str] = []
            valid_events: list[SessionInboxEvent] = []
            current_session_epoch = int(session.cancel_epoch or 0)
            for ev in events:
                is_cancelled_subagent = (
                    ev.source_kind == INBOX_SOURCE_SUBAGENT_TERMINAL
                    and str((ev.payload or {}).get("state") or "").strip().lower() == RunState.CANCELLED.value
                )
                is_stale_epoch = int(ev.cancel_epoch or 0) < current_session_epoch
                if is_cancelled_subagent or is_stale_epoch:
                    stale_ids.append(ev.id)
                else:
                    valid_events.append(ev)
            if stale_ids:
                await db.execute(
                    update(SessionInboxEvent)
                    .where(
                        SessionInboxEvent.id.in_(stale_ids),
                        SessionInboxEvent.state == INBOX_STATE_CLAIMED,
                        SessionInboxEvent.lease_token == batch.lease_token,
                        SessionInboxEvent.is_deleted == 0,
                    )
                    .values(
                        state=INBOX_STATE_EXPIRED,
                        lease_token=None,
                        lease_expires_at=None,
                        update_time=now,
                    )
                    .execution_options(synchronize_session=False)
                )
            events = valid_events
            if not events:
                logger.info(
                    "收件箱批次事件均被取消墓碑或 CANCELLED 终态静默 worker_id={} session_id={} cancelled_at={}",
                    worker_id,
                    session.id,
                    session.cancelled_at,
                )
                return None

            busy_run = await db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.thread_id == session.thread_id,
                    AgentRun.is_deleted == 0,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
                .limit(1)
            )
            if busy_run is not None:
                await _mark_claimed_batch(db, batch, state=INBOX_STATE_PENDING, retry_delay_seconds=1.0, now=now)
                return None

            actor = await db.get(Admin, session.owner_id)
            if actor is None or actor.status != 1 or actor.is_deleted != 0:
                await _mark_claimed_batch(db, batch, state=INBOX_STATE_EXPIRED, now=now)
                return None

            agent: AgentConfig | None = None
            if session.space_id is not None and session.agent_id is None:
                agent = None
            else:
                if session.agent_id is not None:
                    candidate = await db.get(AgentConfig, session.agent_id)
                    if candidate is not None and candidate.is_deleted == 0 and candidate.enabled and await can_invoke_agent(db, candidate.id, actor.id):
                        agent = project_agent_for_consumer(candidate, is_owner=(candidate.owner_id == actor.id))
                if agent is None:
                    agent = await ensure_user_default_agent(db, actor.id)

            try:
                model_id = await effective_session_model(db, session, agent, run_settings=active_run_settings)
                model = await validate_session_model(db, agent, model_id, run_settings=active_run_settings)
            except CustomException as exc:
                logger.warning("收件箱唤醒模型不可用 worker_id={} session_id={} detail={}", worker_id, session.id, exc.detail)
                await _mark_claimed_batch(db, batch, state=INBOX_STATE_EXPIRED, now=now)
                return None

            project_instructions: str | None = None
            if session.project_id is not None and session.space_id is None:
                try:
                    proj = await get_owned_project_summary(db, session.project_id, actor.id, require_unarchived=True)
                    project_id = proj.id
                    project_instructions = proj.instructions
                except CustomException:
                    project_id = None
                    project_instructions = None

            if agent is not None:
                prompt_text = (
                    render_agent_prompt(
                        agent.system_prompt or "",
                        agent_name=agent.name,
                        user_name=actor.username,
                        enabled_variables=agent.prompt_variables,
                    )
                    if agent.prompt_variables
                    else (agent.system_prompt or "")
                )
                ws_mode = (
                    AgentWorkspaceMode.ISOLATED.value
                    if session.space_id is not None
                    else (
                        AgentWorkspaceMode.SHARED.value
                        if agent.is_system_default
                        else resolve_direct_agent_workspace_mode(agent, owner_id=actor.id)
                    )
                )
                run_agent_id: int | None = agent.id
                run_agent_version: int | None = agent.version
                run_system_prompt = prompt_text
                run_temperature = agent.temperature
                run_max_output_tokens = agent.max_output_tokens
                run_thinking_mode = agent.thinking_mode
                run_capabilities = list(agent.builtin_capabilities or ())
                run_model_timeout = agent.model_timeout_seconds
                run_tool_timeout = agent.tool_timeout_seconds
            else:
                ws_mode = AgentWorkspaceMode.ISOLATED.value
                run_agent_id = None
                run_agent_version = None
                run_system_prompt = ""
                run_temperature = None
                run_max_output_tokens = active_run_settings.agent_default_max_output_tokens
                run_thinking_mode = ModelThinkingMode.AUTO.value
                run_capabilities = [
                    BuiltinCapability.CODE_EXECUTION.value,
                    BuiltinCapability.SUBAGENT_DELEGATION.value,
                ]
                run_model_timeout = active_run_settings.agent_default_model_timeout_seconds
                run_tool_timeout = active_run_settings.agent_default_tool_timeout_seconds

            effective_window = (
                int(model.context_window)
                if model.context_window is not None and int(model.context_window) > 0
                else DEFAULT_CONTEXT_WINDOW
            )
            output_reserve = min(int(run_max_output_tokens or 4096), max(1, effective_window // 2))
            envelope_token_budget = max(
                2048,
                effective_window - output_reserve - estimate_tokens(run_system_prompt) - 1024,
            )
            delivered_events, deferred_events, envelope = pack_inbox_wakeup_events(
                events,
                max_tokens=envelope_token_budget,
                max_chars=MAX_RUN_INPUT_CHARS,
            )
            batch_hash = sha256(",".join(sorted(ev.id for ev in delivered_events)).encode("utf-8")).hexdigest()[:24]
            request_key = f"inbox:{session.thread_id[:24]}:{batch_hash}"

            try:
                created_run = await create_run(
                    db,
                    actor.id,
                    agent_id=run_agent_id,
                    session_id=session.id,
                    thread_id=session.thread_id,
                    model_id=model.id,
                    input_text=envelope,
                    request_key=request_key,
                    trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                    execution_mode=RunExecutionMode.SYNC.value,
                    agent_config_version=run_agent_version,
                    agent_system_prompt=run_system_prompt,
                    agent_temperature=run_temperature,
                    agent_max_output_tokens=run_max_output_tokens,
                    agent_thinking_mode=run_thinking_mode,
                    agent_builtin_capabilities=run_capabilities,
                    workspace_mode=ws_mode,
                    model_timeout_seconds=run_model_timeout,
                    tool_timeout_seconds=run_tool_timeout,
                    space_id=session.space_id,
                    project_id=project_id,
                    project_instructions=project_instructions,
                    cancel_epoch=current_session_epoch,
                    run_settings=active_run_settings,
                )
            except RunConflictError:
                await _mark_claimed_batch(db, batch, state=INBOX_STATE_PENDING, retry_delay_seconds=1.0, now=now)
                return None

            if agent is not None:
                is_shared_agent = agent.owner_id != actor.id
                pub_skill_ids = extract_published_agent_skill_ids(agent) if is_shared_agent else None
                pub_mcp_conns = extract_published_agent_mcp_connections(agent) if is_shared_agent else None
                await snapshot_run_skills(
                    db,
                    created_run.id,
                    agent.id,
                    actor.id,
                    agent_owner_id=agent.owner_id,
                    override_skill_ids=pub_skill_ids,
                )
                await snapshot_run_tools(
                    db,
                    created_run.id,
                    agent.id,
                    actor.id,
                    settings=mcp_settings,
                    override_bindings=pub_mcp_conns,
                )

            await _mark_claimed_batch(
                db,
                batch,
                event_ids=[ev.id for ev in delivered_events],
                state=INBOX_STATE_CONSUMED,
                consumed_by_run_id=created_run.id,
                now=now,
            )
            if deferred_events:
                await _mark_claimed_batch(
                    db,
                    batch,
                    event_ids=[ev.id for ev in deferred_events],
                    state=INBOX_STATE_PENDING,
                    retry_delay_seconds=0.0,
                    now=now,
                )
            queue_run_notification(db, created_run.id)
            queue_worker_wakeup(db, "reactive_wakeup_created")
            signals = pop_post_commit_signals(db)

        await bump_blackboard_revision(session_id=batch.session_id, project_id=project_id, redis_enabled=redis_enabled)
        if signals:
            await flush_post_commit_signals(sessions, signals, redis_enabled=redis_enabled)
    return created_run


def register_inbox_plugins() -> None:
    """幂等注册会话反应式收件箱运行态直投消费提供方。"""
    register_run_inbox_delivery_provider(INBOX_PLUGIN_NAME, peek_running_inbox_events)
    register_run_inbox_ack_provider(INBOX_PLUGIN_NAME, ack_running_inbox_events)
