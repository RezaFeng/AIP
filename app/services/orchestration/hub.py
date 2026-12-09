# -*- coding: utf-8 -*-
"""多 Agent 编排对话中枢（线程 CRUD、轮次派发、manual 持久通道、续跑、清理与顺序 Workflow 执行）。"""

import base64
import binascii
from datetime import datetime, timedelta
from hashlib import sha256
import json
import re
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import and_, delete, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.orchestration import OrchestrationCoordination, OrchestrationExecution, OrchestrationMode
from app.core.enums.run import AgUiConflictReason, RunCallFailure, RunState
from app.core.enums.tool import BuiltinCapability, SessionApprovalScope, ToolEffect, ToolInvocationState
from app.core.settings import (
    AppSettings,
    ArtifactStorageSettings,
    McpSettings,
    OrchestrationSettings,
    RunRuntimeSettings,
)
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.orchestration import (
    OrchestrationAgentLane,
    OrchestrationEvent,
    OrchestrationThread,
    OrchestrationTurn,
)
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage
from app.models.tool import ToolInvocation, UserToolVersion
from app.models.workflow import Workflow
from app.schemas.orchestration import OrchestrationDispatchIn
from app.schemas.workflow import WorkflowDraftIn, WorkflowEditIn, WorkflowExecuteIn, WorkflowVersionIn
from app.services.agents.access import can_use_agent
from app.services.artifacts.message_attachments import check_context_files, save_run_attachments, uploaded_artifacts
from app.services.auth.identity import audit
from app.services.orchestration.lineage import (
    is_run_visible,
    load_recent_deliveries,
    resolve_visible_run_ids,
)
from app.services.orchestration.projection import (
    continuation_state,
    orchestration_agent_catalog,
    thread_header,
    thread_snapshot_page,
)
from app.services.orchestration.runtime import (
    load_turn_runs,
    notify_orchestration_event,
    record_orchestration_event,
)
from app.services.orchestration.supervisor import (
    build_lead_orchestrator_prompt,
    create_specialist_child_run,
    is_catalog_request,
    load_member_roster,
)
from app.services.providers.model_availability import check_model_eligibility, list_eligible_text_models
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import TERMINAL_STATES, RunConflictError, create_run, get_event_seq, request_cancel
from app.services.runs.streaming.bus import notify_run_event
from app.services.sandbox.sessions import destroy_scope_sandbox
from app.services.skills.bindings import snapshot_run_skills


def _conflict(detail: str) -> CustomException:
    return CustomException(
        status_code=409,
        custom_code=10005,
        detail=detail,
        data={"reason": AgUiConflictReason.PROTOCOL_INPUT},
    )


def _is_continue_command(message: str) -> bool:
    pattern = r"\s*(?:(?:请\s*)?继续(?:执行)?|(?:please\s+)?(?:continue|go\s+on|resume|keep\s+going|proceed))[。.!！?\s]*"
    return re.fullmatch(pattern, message, flags=re.IGNORECASE) is not None


async def _retry_input(db: AsyncSession, run: AgentRun) -> tuple[str, list[str], list[str]]:
    message = await db.scalar(
        select(AgentRunMessage).where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.owner_id == run.owner_id,
            AgentRunMessage.role == MessageRole.USER,
        ),
    )
    if message is None:
        raise CustomException(status_code=409, custom_code=10006, detail="原任务的输入已不可用，请重新提交")
    attachments = list(
        await db.scalars(
            select(AgentMessageAttachment)
            .where(AgentMessageAttachment.message_id == message.id)
            .order_by(AgentMessageAttachment.position),
        )
    )
    return message.content, [item.artifact_id for item in attachments], [item.artifact_id for item in attachments if item.included_in_context]


async def _ensure_retry_safe(db: AsyncSession, runs: list[AgentRun]) -> None:
    retry_ids = [run.id for run in runs if run.state != RunState.COMPLETED]
    if not retry_ids:
        return
    unknown = await db.scalar(
        select(AgentRunEvent.id)
        .where(AgentRunEvent.run_id.in_(retry_ids), AgentRunEvent.failure_code == RunCallFailure.RESULT_UNKNOWN)
        .limit(1),
    )
    recorded_write = await db.scalar(
        select(ToolInvocation.id)
        .outerjoin(
            UserToolVersion,
            (UserToolVersion.tool_id == ToolInvocation.tool_id) & (UserToolVersion.version == ToolInvocation.tool_version),
        )
        .where(
            ToolInvocation.run_id.in_(retry_ids),
            ToolInvocation.state.in_((ToolInvocationState.COMPLETED, ToolInvocationState.UNKNOWN, ToolInvocationState.RUNNING)),
            (UserToolVersion.effect == ToolEffect.WRITE) | UserToolVersion.id.is_(None),
        )
        .limit(1),
    )
    if unknown or recorded_write:
        raise CustomException(status_code=409, custom_code=10006, detail="未完成的阶段已有外部操作记录，请先核对实际结果，再提交具体的剩余任务")


async def owned_thread(db: AsyncSession, thread_id: str, owner_id: int) -> OrchestrationThread:
    thread = await db.get(OrchestrationThread, thread_id)
    if thread is None or thread.owner_id != owner_id or thread.is_deleted:
        raise CustomException(status_code=404, custom_code=10002, detail="主对话不存在")
    return thread


async def _claim_thread(
    db: AsyncSession,
    thread: OrchestrationThread,
    version: int,
    *,
    require_active: bool = True,
    advance_turn: bool = False,
    **changes,
) -> int | None:
    conditions = [
        OrchestrationThread.id == thread.id,
        OrchestrationThread.owner_id == thread.owner_id,
        OrchestrationThread.version == version,
        OrchestrationThread.is_deleted == 0,
    ]
    if require_active:
        conditions.append(OrchestrationThread.archived.is_(False))
    next_turn = (thread.turn_seq + 1) if advance_turn else thread.turn_seq
    values: dict[str, Any] = {**changes, "version": version + 1}
    if advance_turn:
        values["turn_seq"] = next_turn
    result = await db.execute(
        update(OrchestrationThread).where(*conditions).values(**values).execution_options(synchronize_session=False)
    )
    if not result.rowcount:
        return None
    thread.version = version + 1
    if advance_turn:
        thread.turn_seq = next_turn
    return next_turn


async def _ensure_idle(db: AsyncSession, thread: OrchestrationThread) -> None:
    busy = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.orchestration_thread_id == thread.id,
            AgentRun.owner_id == thread.owner_id,
            AgentRun.is_deleted == 0,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
        .limit(1),
    )
    coordinating = await db.scalar(
        select(OrchestrationTurn.turn)
        .where(
            OrchestrationTurn.thread_id == thread.id,
            OrchestrationTurn.coordination == OrchestrationCoordination.PENDING,
        )
        .limit(1)
    )
    if busy or coordinating is not None:
        raise _conflict("请先完成或取消当前轮次")


def require_dispatch_enabled(settings: OrchestrationSettings | None = None) -> None:
    if not (settings or OrchestrationSettings()).dispatch_enabled:
        raise CustomException(status_code=503, custom_code=10005, detail="编排对话暂时停止派发新任务")


def _require_active_thread(thread: OrchestrationThread) -> None:
    if thread.archived:
        raise _conflict("请先恢复已归档的主对话")


def _title_from_first_message(thread: OrchestrationThread, content: str) -> None:
    if thread.title_pending:
        thread.title = content[:64]
        thread.title_pending = False


def _encode_thread_cursor(thread: OrchestrationThread) -> str:
    payload = json.dumps({"u": thread.updated_at.isoformat(), "i": thread.id}, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_thread_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        padding = "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(cursor + padding)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict) or set(data) != {"u", "i"}:
            raise ValueError("游标字段无效")
        updated_at = datetime.fromisoformat(data["u"])
        thread_id = data["i"]
        if not isinstance(thread_id, str) or not thread_id or len(thread_id) > 36:
            raise ValueError("游标标识无效")
    except (binascii.Error, UnicodeDecodeError, ValueError, TypeError) as exc:
        raise CustomException(status_code=400, custom_code=10006, detail="无效的分页游标") from exc
    return updated_at.replace(tzinfo=None) if updated_at.tzinfo else updated_at, thread_id


async def list_members(db: AsyncSession, actor_id: int) -> list[dict]:
    return await orchestration_agent_catalog(db, actor_id, enabled_only=True)


async def create_thread(db: AsyncSession, owner_id: int, thread_id: str) -> tuple[int, dict]:
    thread = OrchestrationThread(
        id=thread_id,
        owner_id=owner_id,
        title="新对话",
        checkpoint_thread_id=str(uuid4()),
    )
    db.add(thread)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        thread = await owned_thread(db, thread_id, owner_id)
        return 200, thread_header(thread)
    return 201, thread_header(thread)


async def list_threads(
    db: AsyncSession,
    owner_id: int,
    *,
    cursor: str | None,
    limit: int,
    archived: bool,
) -> dict:
    conditions = [
        OrchestrationThread.owner_id == owner_id,
        OrchestrationThread.is_deleted == 0,
        OrchestrationThread.archived == archived,
    ]
    if cursor is not None:
        cursor_dt, cursor_id = _decode_thread_cursor(cursor)
        conditions.append(
            or_(
                OrchestrationThread.updated_at < cursor_dt,
                and_(OrchestrationThread.updated_at == cursor_dt, OrchestrationThread.id < cursor_id),
            ),
        )
    rows = list(
        await db.scalars(
            select(OrchestrationThread)
            .where(*conditions)
            .order_by(OrchestrationThread.updated_at.desc(), OrchestrationThread.id.desc())
            .limit(limit + 1),
        ),
    )
    has_more = len(rows) > limit
    items = rows[:limit]
    next_cursor = _encode_thread_cursor(items[-1]) if has_more and items else None
    return {
        "items": [thread_header(row) for row in items],
        "next_cursor": next_cursor,
    }


async def list_available_models(db: AsyncSession, *, settings: OrchestrationSettings | None = None) -> list[dict]:
    default_out = (settings or OrchestrationSettings()).default_max_output_tokens
    models = await list_eligible_text_models(db, default_max_output_tokens=default_out)
    return [
        {
            "id": model.id,
            "display_name": model.display_name,
            "provider_name": provider.name,
            "verified_capabilities": model.verified_capabilities,
        }
        for model, provider in models
    ]


async def update_thread(
    db: AsyncSession,
    thread_id: str,
    owner_id: int,
    *,
    expected_version: int,
    changes: dict[str, Any],
    title: str | None,
    archived: bool | None,
    model_id: int | None,
    settings: OrchestrationSettings | None = None,
    redis_enabled: bool = False,
) -> dict:
    active = settings or OrchestrationSettings()
    thread = await owned_thread(db, thread_id, owner_id)
    if any(item is None for item in changes.values()):
        raise _conflict("标题、归档状态和模型不能为空")
    if "model_id" in changes:
        _require_active_thread(thread)
    if "title" in changes:
        changes["title_pending"] = False
    if model_id is not None and not await list_eligible_text_models(
        db,
        model_id=model_id,
        default_max_output_tokens=active.default_max_output_tokens,
    ):
        raise _conflict("所选模型暂不可用，请选择其他模型")
    if await _claim_thread(db, thread, expected_version, require_active=False, **changes) is None:
        raise _conflict("主对话已更新，请刷新后操作")
    if archived is True or model_id is not None:
        await _ensure_idle(db, thread)
    audit(db, "orchestration.thread_updated", actor_id=owner_id, subject=thread_id)
    ev_id = await record_orchestration_event(
        db,
        thread_id,
        "thread_updated",
        payload={
            "title": title if "title" in changes else None,
            "archived": changes.get("archived"),
            "model_id": changes.get("model_id"),
        },
    )
    await db.commit()
    await notify_orchestration_event(thread_id, ev_id, redis_enabled=redis_enabled)
    await db.refresh(thread)
    return thread_header(thread)


async def delete_thread(db: AsyncSession, thread_id: str, owner_id: int, expected_version: int) -> None:
    thread = await owned_thread(db, thread_id, owner_id)
    if (
        await _claim_thread(
            db,
            thread,
            expected_version,
            require_active=False,
            archived=True,
            is_deleted=1,
            deleted_at=shanghai_now(naive=True),
        )
        is None
    ):
        raise _conflict("主对话已更新，请刷新后操作")
    await _ensure_idle(db, thread)
    audit(db, "orchestration.thread_deleted", actor_id=owner_id, subject=thread_id)
    await db.commit()


async def get_thread_snapshot(
    db: AsyncSession,
    thread_id: str,
    owner_id: int,
    *,
    limit: int | None,
    before_turn: int | None,
    cursor: str | None,
) -> dict:
    thread = await owned_thread(db, thread_id, owner_id)
    return await thread_snapshot_page(db, thread, owner_id, limit=limit, before_turn=before_turn, cursor=cursor)


async def cancel_turn(
    db: AsyncSession,
    thread_id: str,
    turn: int,
    owner_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    await owned_thread(db, thread_id, owner_id)
    cancelled = await db.execute(
        update(OrchestrationTurn)
        .where(
            OrchestrationTurn.thread_id == thread_id,
            OrchestrationTurn.turn == turn,
            OrchestrationTurn.coordination == OrchestrationCoordination.PENDING,
        )
        .values(coordination=OrchestrationCoordination.CANCELLED),
    )
    runs = await load_turn_runs(db, thread_id, owner_id, turn, lock=True)
    if not runs and not cancelled.rowcount:
        raise CustomException(status_code=404, custom_code=10002, detail="编排轮次不存在")
    for run in runs:
        if run.state not in TERMINAL_STATES:
            await request_cancel(db, run.id, owner_id)
    audit(db, "orchestration.turn_cancelled", actor_id=owner_id, subject=thread_id)
    ev_id = await record_orchestration_event(db, thread_id, "turn_cancelled", turn=turn)
    await db.commit()
    await notify_orchestration_event(thread_id, ev_id, redis_enabled=redis_enabled)
    for run in runs:
        await notify_run_event(run.id, await get_event_seq(db, run.id), redis_enabled=redis_enabled)


async def resolve_turn_interrupt(
    db: AsyncSession,
    thread_id: str,
    run_id: str,
    owner_id: int,
    *,
    interrupt_id: Any,
    decision: str,
    decisions: list[dict] | None,
    scope: SessionApprovalScope,
    answer: dict | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> None:
    thread = await owned_thread(db, thread_id, owner_id)
    _require_active_thread(thread)
    run = await db.scalar(
        select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.orchestration_thread_id == thread_id,
            AgentRun.owner_id == owner_id,
            AgentRun.is_deleted == 0,
        ),
    )
    if run is None or not await is_run_visible(db, run):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    try:
        await resolve_interrupt(
            db,
            run.id,
            owner_id,
            decision,
            expected_interrupt_id=str(interrupt_id),
            decisions=decisions,
            answer=answer,
            scope=scope,
            run_settings=run_settings,
        )
    except (RunConflictError, ValueError):
        raise _conflict("中断已变化或提交参数无效，请刷新后重试") from None
    ev_id = await record_orchestration_event(
        db,
        thread_id,
        "run_interrupt_resolved",
        turn=run.turn_seq,
        payload={"run_id": run.id, "decision": decision},
    )
    await db.commit()
    await notify_run_event(run.id, await get_event_seq(db, run.id), redis_enabled=redis_enabled)
    await notify_orchestration_event(thread_id, ev_id, redis_enabled=redis_enabled)


async def _dispatch_replay(db: AsyncSession, thread_id: str, request_id: Any, fingerprint: str) -> tuple[int, dict] | None:
    previous = await db.scalar(
        select(OrchestrationTurn).where(OrchestrationTurn.thread_id == thread_id, OrchestrationTurn.request_id == str(request_id))
    )
    if previous is None:
        return None
    if previous.fingerprint != fingerprint:
        raise _conflict("同一请求已用于另一条消息或模式")
    return 200, {"turn": previous.turn}


async def _get_or_create_agent_lane(db: AsyncSession, thread_id: str, agent_id: int) -> OrchestrationAgentLane:
    lane = await db.scalar(
        select(OrchestrationAgentLane).where(
            OrchestrationAgentLane.orchestration_thread_id == thread_id,
            OrchestrationAgentLane.agent_id == agent_id,
        )
    )
    if lane is not None:
        return lane
    lane = OrchestrationAgentLane(
        orchestration_thread_id=thread_id,
        agent_id=agent_id,
        checkpoint_thread_id=str(uuid4()),
    )
    db.add(lane)
    await db.flush()
    return lane


async def _create_lead_run(
    db: AsyncSession,
    thread: OrchestrationThread,
    turn_seq: int,
    *,
    message: str,
    request_id: Any,
    model: ModelCatalog,
    artifacts: list,
    context_ids: set[str],
    skill_ids: list[int],
    system_prompt: str,
    source_run_ids: list[str] | None = None,
    settings: OrchestrationSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentRun:
    active = settings or OrchestrationSettings()
    has_tools = ModelCapability.TOOLS in (model.verified_capabilities or [])
    max_out = (
        min(active.default_max_output_tokens, max(1024, model.context_window // 4))
        if model.context_window
        else active.default_max_output_tokens
    )
    run = await create_run(
        db,
        thread.owner_id,
        model_id=model.id,
        orchestration_thread_id=thread.id,
        turn_seq=turn_seq,
        source_run_ids=source_run_ids or None,
        thread_id=thread.checkpoint_thread_id,
        input_text=message,
        agent_system_prompt=system_prompt,
        agent_max_output_tokens=max_out,
        agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value] if (active.code_sandbox_enabled and has_tools) else [],
        run_settings=run_settings,
    )
    run.ag_ui_run_id = str(request_id)
    if skill_ids:
        await snapshot_run_skills(db, run.id, None, thread.owner_id, extra_skill_ids=skill_ids)
    if artifacts:
        await save_run_attachments(db, run.id, artifacts, context_ids)
    return run


async def _record_catalog_turn(
    db: AsyncSession,
    thread: OrchestrationThread,
    body: OrchestrationDispatchIn,
    fingerprint: str,
    *,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    turn_seq = await _claim_thread(db, thread, body.expected_version, advance_turn=True)
    if turn_seq is None:
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise _conflict("主对话已更新，请刷新后发送")
    _title_from_first_message(thread, body.message)
    db.add(
        OrchestrationTurn(
            thread_id=thread.id,
            turn=turn_seq,
            request_id=str(body.request_id),
            fingerprint=fingerprint,
            mode=body.mode,
            message=body.message,
            coordination=OrchestrationCoordination.COMPLETED,
            routing={"agent_catalog": True},
        )
    )
    ev_id = await record_orchestration_event(
        db,
        thread.id,
        "turn_created",
        turn=turn_seq,
        payload={"mode": body.mode, "run_ids": [], "catalog": True},
    )
    await db.commit()
    await notify_orchestration_event(thread.id, ev_id, redis_enabled=redis_enabled)
    return 201, {"turn": turn_seq}


async def _continue_turn(
    db: AsyncSession,
    thread: OrchestrationThread,
    actor: Admin,
    body: OrchestrationDispatchIn,
    fingerprint: str,
    target_turn: int,
    *,
    settings: OrchestrationSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    active = settings or OrchestrationSettings()
    original = await db.get(OrchestrationTurn, (thread.id, target_turn))
    plan = (original.routing or {}) if original else {}
    runs = await load_turn_runs(db, thread.id, actor.id, target_turn)
    retries = [run for run in runs if run.state != RunState.COMPLETED]
    reuse_ids = list(dict.fromkeys([*plan.get("reused_run_ids", []), *(run.id for run in runs if run.state == RunState.COMPLETED)]))
    source_ids = list(plan.get("source_run_ids", []))
    lookup_ids = list(dict.fromkeys([*reuse_ids, *source_ids]))
    loaded_runs: dict[str, AgentRun] = {run.id: run for run in runs}
    missing_ids = [rid for rid in lookup_ids if rid not in loaded_runs]
    if missing_ids:
        for fetched in await db.scalars(select(AgentRun).where(AgentRun.id.in_(missing_ids))):
            loaded_runs[fetched.id] = fetched
    reused = [loaded_runs.get(rid) for rid in reuse_ids]
    check_runs = [*runs, *reused]
    visible_ids = await resolve_visible_run_ids(db, actor.id, [r.id for r in check_runs if r is not None] + source_ids)
    for run in check_runs:
        if run is None or run.owner_id != actor.id or run.id not in visible_ids:
            raise _conflict("原任务或前序交付的访问权限已变化，请重新提交")
    await _ensure_retry_safe(db, retries)
    if original is None and not retries:
        raise _conflict("原轮次已经结束")
    for source_id in source_ids:
        if source_id not in visible_ids:
            raise _conflict("原轮次引用的交付权限已变化，请重新提交")

    ordinary = bool(original and original.lead_run_id)
    lead_model: ModelCatalog | None = None
    lead_artifacts: list = []
    lead_context_ids: set[str] = set()
    lead_text = ""
    if ordinary:
        if not retries:
            raise _conflict("原轮次已经结束")
        lead_prev = next((r for r in retries if original and r.id == original.lead_run_id), retries[0])
        lead_text, att_ids, ctx_ids = await _retry_input(db, lead_prev)
        models = await list_eligible_text_models(db, model_id=thread.model_id, default_max_output_tokens=active.default_max_output_tokens)
        if not models:
            raise _conflict("所选模型暂不可用，请选择其他模型" if thread.model_id else "缺少可用的已验证文本模型，请检查模型目录")
        lead_model = models[0][0]
        lead_context_ids = set(ctx_ids)
        lead_artifacts = await uploaded_artifacts(db, actor.id, att_ids)
        if lead_artifacts:
            await check_context_files(lead_artifacts, lead_context_ids, lead_model, settings=artifact_settings)

    turn_seq = await _claim_thread(db, thread, body.expected_version, advance_turn=True)
    if turn_seq is None:
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise _conflict("主对话已更新，请刷新后继续")
    await _ensure_idle(db, thread)

    original_message = original.message if original else (await _retry_input(db, retries[0]))[0]
    coordinating = not ordinary and ((original is not None and original.coordination is not None) or len(retries) > 1 or bool(reuse_ids))
    turn_row = OrchestrationTurn(
        thread_id=thread.id,
        turn=turn_seq,
        request_id=str(body.request_id),
        fingerprint=fingerprint,
        mode=original.mode if original else OrchestrationMode.MANUAL,
        message=original_message,
        coordination=OrchestrationCoordination.PENDING if coordinating else None,
        routing=dict(plan, resumed_from=target_turn, reused_run_ids=reuse_ids),
    )
    db.add(turn_row)
    created_run_ids: list[str] = []
    if ordinary:
        assert lead_model is not None
        lead_prev = next((r for r in retries if original and r.id == original.lead_run_id), retries[0])
        merged_sources = list(dict.fromkeys([*(lead_prev.source_run_ids or ()), *reuse_ids]))
        lead = await _create_lead_run(
            db,
            thread,
            turn_seq,
            message=lead_text,
            request_id=body.request_id,
            model=lead_model,
            artifacts=lead_artifacts,
            context_ids=lead_context_ids,
            skill_ids=list(plan.get("skill_ids") or ()),
            system_prompt=lead_prev.agent_system_prompt or "",
            source_run_ids=merged_sources or None,
            settings=active,
            run_settings=run_settings,
        )
        turn_row.lead_run_id = lead.id
        turn_row.coordination = OrchestrationCoordination.PENDING
        created_run_ids = [lead.id]
    else:
        agents: dict[int, AgentConfig] = {}
        for aid in sorted({run.agent_id for run in retries if run.agent_id is not None}):
            agent = await db.get(AgentConfig, aid)
            if agent is None or not agent.enabled or agent.is_deleted or not await can_use_agent(db, agent.id, actor.id):
                raise _conflict("原成员当前不可用，请重新提交")
            agents[agent.id] = agent
        replacements: dict[str, AgentRun] = {}
        serial = plan.get("execution") == OrchestrationExecution.SEQUENTIAL
        for idx, previous in enumerate(sorted(retries, key=lambda run: run.step_index or 0)):
            if previous.agent_id is None:
                continue
            text, attachments, context = await _retry_input(db, previous)
            prior = replacements.get(previous.predecessor_run_id) if previous.predecessor_run_id else None
            inputs = list(previous.source_run_ids or [])
            if serial and previous.step_index is not None:
                inputs.extend(r.id for r in reused if r is not None and r.step_index is not None and r.step_index < previous.step_index)
            if prior is None and previous.predecessor_run_id is not None:
                if previous.predecessor_run_id not in reuse_ids:
                    raise _conflict("原计划的前序阶段已不可用，请重新提交")
                inputs.append(previous.predecessor_run_id)
            lane = (
                await _get_or_create_agent_lane(db, thread.id, previous.agent_id)
                if original and original.mode == OrchestrationMode.MANUAL
                else None
            )
            new_run = await create_specialist_child_run(
                db,
                thread_id=thread.id,
                turn=turn_seq,
                actor=actor,
                agent=agents[previous.agent_id],
                text=text,
                request_key=f"orch-retry:{thread.id}:{turn_seq}:{idx}",
                step_index=previous.step_index,
                predecessor_run_id=prior.id if prior else None,
                source_run_ids=list(dict.fromkeys(inputs)) or None,
                checkpoint_thread_id=lane.checkpoint_thread_id if lane else None,
                artifact_ids=attachments,
                context_artifact_ids=context,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                artifact_settings=artifact_settings,
            )
            replacements[previous.id] = new_run
            created_run_ids.append(new_run.id)

    ev_id = await record_orchestration_event(
        db,
        thread.id,
        "turn_created",
        turn=turn_seq,
        payload={"mode": turn_row.mode, "run_ids": created_run_ids, "resumed_from": target_turn},
    )
    await db.commit()
    await notify_orchestration_event(thread.id, ev_id, redis_enabled=redis_enabled)
    return 201, {"turn": turn_seq}


async def _dispatch_manual_turn(
    db: AsyncSession,
    thread: OrchestrationThread,
    actor: Admin,
    body: OrchestrationDispatchIn,
    fingerprint: str,
    *,
    settings: OrchestrationSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    """指定 Agent 模式：按 (thread, agent_id) 复用真实持久检查点通道，告别每轮冷启。"""
    assert body.agent_id is not None
    agent = await db.get(AgentConfig, body.agent_id)
    if agent is None or agent.is_deleted or not await can_use_agent(db, agent.id, actor.id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if not agent.enabled:
        raise _conflict("指定成员当前不可用，请重新选择")
    require_dispatch_enabled(settings)

    # 无锁预检附件与模型
    context_ids = set(body.context_artifact_ids)
    if len(context_ids) != len(body.context_artifact_ids) or not context_ids <= set(body.artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="模型上下文附件必须是未重复的消息附件")
    model = await db.get(ModelCatalog, agent.default_model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=agent.max_output_tokens,
        thinking_mode=agent.thinking_mode,
        requires_tools=False,
    )
    if issue is not None:
        raise _conflict(issue[1])
    assert model is not None
    artifacts = await uploaded_artifacts(db, actor.id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, model, settings=artifact_settings)

    turn_seq = await _claim_thread(db, thread, body.expected_version, advance_turn=True)
    if turn_seq is None:
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise _conflict("主对话已更新，请刷新后发送")
    await _ensure_idle(db, thread)
    _title_from_first_message(thread, body.message)
    lane = await _get_or_create_agent_lane(db, thread.id, agent.id)
    task_label = body.message[:128]
    db.add(
        OrchestrationTurn(
            thread_id=thread.id,
            turn=turn_seq,
            mode=OrchestrationMode.MANUAL,
            message=body.message,
            request_id=str(body.request_id),
            fingerprint=fingerprint,
            coordination=None,
            routing={
                "policy_version": 6,
                "reason_type": "manual",
                "reason": f"指定成员：{agent.name}"[:200],
                "agent_ids": [agent.id],
                "candidate_versions": {agent.id: agent.version},
                "assignments": [{"agent_id": agent.id, "task": task_label}],
                "source_run_ids": [],
            },
        ),
    )
    created_run = await create_specialist_child_run(
        db,
        thread_id=thread.id,
        turn=turn_seq,
        actor=actor,
        agent=agent,
        text=body.message,
        request_key=f"orch-manual:{thread.id}:{turn_seq}",
        checkpoint_thread_id=lane.checkpoint_thread_id,
        artifact_ids=body.artifact_ids,
        context_artifact_ids=body.context_artifact_ids,
        skill_ids=body.skill_ids,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
        artifact_settings=artifact_settings,
    )
    ev_id = await record_orchestration_event(
        db,
        thread.id,
        "turn_created",
        turn=turn_seq,
        payload={"mode": OrchestrationMode.MANUAL, "run_ids": [created_run.id]},
    )
    await db.commit()
    await notify_orchestration_event(thread.id, ev_id, redis_enabled=redis_enabled)
    return 201, {"turn": turn_seq}


async def dispatch_turn(
    db: AsyncSession,
    thread_id: str,
    actor: Admin,
    body: OrchestrationDispatchIn,
    *,
    settings: OrchestrationSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    """先在无锁阶段完成模型/附件预检与成员名册加载，再原子递增版本与独立 turn_seq 派发轮次。"""
    active = settings or OrchestrationSettings()
    thread = await owned_thread(db, thread_id, actor.id)
    legacy_fields = {"member_ids", "consult_all"} if not body.member_ids and not body.consult_all else set()
    if body.resume_turn is None:
        legacy_fields.add("resume_turn")
    if not body.skill_ids:
        legacy_fields.add("skill_ids")
    if body.agent_id is None:
        legacy_fields.add("agent_id")
    fingerprint = sha256(body.model_dump_json(exclude=legacy_fields).encode()).hexdigest()
    existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
    if existing:
        return existing
    _require_active_thread(thread)
    if thread.version != body.expected_version:
        raise _conflict("主对话已更新，请刷新后发送")
    is_catalog = not body.artifact_ids and not body.context_artifact_ids and body.resume_turn is None and is_catalog_request(body.message)
    continuing = not body.artifact_ids and not body.context_artifact_ids and _is_continue_command(body.message)
    if body.mode == OrchestrationMode.MANUAL:
        if body.member_ids or body.consult_all or body.resume_turn is not None:
            raise _conflict("指定成员模式参数无效")
        if body.agent_id is None and not is_catalog and not continuing:
            raise _conflict("指定成员模式参数无效")
    elif body.agent_id is not None:
        raise _conflict("仅指定成员模式允许传入 agent_id")
    if is_catalog:
        return await _record_catalog_turn(db, thread, body, fingerprint, redis_enabled=redis_enabled)
    require_dispatch_enabled(active)
    if body.mode == OrchestrationMode.MANUAL and not continuing:
        return await _dispatch_manual_turn(
            db,
            thread,
            actor,
            body,
            fingerprint,
            settings=active,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
            artifact_settings=artifact_settings,
            redis_enabled=redis_enabled,
        )
    source_ids_for_continue: list[str] | None = None
    if body.resume_turn is not None and not continuing:
        raise _conflict("继续原轮次时请使用「继续执行」")
    recent: list[dict] | None = None
    if continuing:
        state = await continuation_state(db, thread, actor.id)
        if state["active_turn"] is not None:
            focus = state["active_turn"]
            notice = "本轮有待审批事项，请在任务卡片处理。" if state["active_has_approval"] else "已定位当前轮次，可查看最新进度。"
            return 200, {"focus_turn": focus, "notice": notice}
        targets = state["continuable_turns"]
        if body.resume_turn is not None:
            if body.resume_turn not in targets:
                raise _conflict("该轮次已继续或当前无法继续，请刷新后查看")
            return await _continue_turn(
                db,
                thread,
                actor,
                body,
                fingerprint,
                body.resume_turn,
                settings=active,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                artifact_settings=artifact_settings,
                redis_enabled=redis_enabled,
            )
        if len(targets) > 1:
            return 200, {"question": "有多个未完成的轮次，请展开对应轮次并选择「继续执行」。", "continuation_options": targets}
        if targets:
            return await _continue_turn(
                db,
                thread,
                actor,
                body,
                fingerprint,
                targets[0],
                settings=active,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                artifact_settings=artifact_settings,
                redis_enabled=redis_enabled,
            )
        recent = await load_recent_deliveries(db, thread_id, actor.id, thread.turn_seq + 1)
        history = recent[:3]
        latest_lead_turn = state["latest_completed_lead_turn"]
        if not history and not latest_lead_turn:
            return 200, {"question": "当前主对话没有可继续的任务或对话，请补充想继续的内容。"}
        latest_agent_turn = max((item["turn"] for item in history), default=0)
        source_ids_for_continue = [item["run_id"] for item in history if item["turn"] == latest_agent_turn and latest_agent_turn > latest_lead_turn]

    await _ensure_idle(db, thread)
    scope = set(body.member_ids)
    if (
        len(scope) != len(body.member_ids)
        or (scope and body.mode != OrchestrationMode.COLLABORATE)
        or (body.consult_all and len(scope) < 2)
    ):
        raise _conflict("协作范围或同题征询选项无效")
    candidates, versions = await load_member_roster(db, actor.id, scope=scope or None)
    if scope and scope != versions.keys():
        raise _conflict("协作范围内有成员当前不可用，请重新选择")
    allow_ad_hoc = not bool(scope) and not body.consult_all

    # 无锁预检模型与附件（禁止在持锁事务内做 S3/PDF 解析）
    models = await list_eligible_text_models(db, model_id=thread.model_id, default_max_output_tokens=active.default_max_output_tokens)
    if not models:
        raise _conflict("所选模型暂不可用，请选择其他模型" if thread.model_id else "缺少可用的已验证文本模型，请检查模型目录")
    lead_model = models[0][0]
    context_ids = set(body.context_artifact_ids)
    if len(context_ids) != len(body.context_artifact_ids) or not context_ids <= set(body.artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="模型上下文附件必须是未重复的消息附件")
    artifacts = await uploaded_artifacts(db, thread.owner_id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, lead_model, settings=artifact_settings)

    if recent is None:
        recent = await load_recent_deliveries(db, thread_id, actor.id, thread.turn_seq + 1)
    source_ids = list(source_ids_for_continue or ())
    if source_ids:
        visible_sources = await resolve_visible_run_ids(db, actor.id, source_ids)
        if any(sid not in visible_sources for sid in source_ids):
            raise _conflict("引用的历史交付权限已变化，请重新发送")

    turn_seq = await _claim_thread(db, thread, body.expected_version, advance_turn=True)
    if turn_seq is None:
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise _conflict("主对话已更新，请刷新后发送")
    await _ensure_idle(db, thread)
    _title_from_first_message(thread, body.message)
    effective_mode = OrchestrationMode.AUTO if continuing else body.mode
    lead_prompt = build_lead_orchestrator_prompt(
        candidates,
        mode=effective_mode,
        consult_all=body.consult_all,
        allow_ad_hoc=allow_ad_hoc,
        recent=recent,
    )
    lead_run = await _create_lead_run(
        db,
        thread,
        turn_seq,
        message=body.message,
        request_id=body.request_id,
        model=lead_model,
        artifacts=artifacts,
        context_ids=context_ids,
        skill_ids=body.skill_ids,
        system_prompt=lead_prompt,
        source_run_ids=source_ids or None,
        settings=active,
        run_settings=run_settings,
    )
    turn_row = OrchestrationTurn(
        thread_id=thread_id,
        turn=turn_seq,
        mode=effective_mode,
        message=body.message,
        request_id=str(body.request_id),
        fingerprint=fingerprint,
        coordination=OrchestrationCoordination.PENDING,
        lead_run_id=lead_run.id,
        routing={
            "policy_version": 6,
            "reason_type": "consult_all" if body.consult_all else ("fallback" if continuing else "semantic"),
            "reason": "同题征询指定成员" if body.consult_all else ("延续对话上下文" if continuing else "主控编排与按需委派"),
            "candidate_count": len(candidates),
            "allowed_agent_ids": [item["id"] for item in candidates],
            "allow_ad_hoc": allow_ad_hoc,
            "agent_ids": [],
            "candidate_versions": versions,
            "assignments": [],
            "missing": [],
            "source_run_ids": source_ids,
            "member_ids": body.member_ids,
            "consult_all": body.consult_all,
            "skill_ids": body.skill_ids,
            "execution": OrchestrationExecution.PARALLEL,
        },
    )
    db.add(turn_row)
    ev_id = await record_orchestration_event(
        db,
        thread.id,
        "turn_created",
        turn=turn_seq,
        payload={"mode": turn_row.mode, "run_ids": [lead_run.id]},
    )
    await db.commit()
    await notify_orchestration_event(thread.id, ev_id, redis_enabled=redis_enabled)
    return 201, {"turn": turn_seq}


async def prune_deleted_threads(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: OrchestrationSettings | None = None,
    app_settings: AppSettings | None = None,
    retention_days: int | None = None,
    batch_size: int = 100,
) -> dict[str, int]:
    days = retention_days if retention_days is not None else (settings or OrchestrationSettings()).deleted_retention_days
    if days < 0 or not 1 <= batch_size <= 1000:
        raise ValueError("无效的编排对话清理参数")
    now = shanghai_now(naive=True)
    cutoff = now - timedelta(days=days)
    expired_rows: list[tuple[str, int]] = []
    async with sessions.begin() as db:
        rows = (
            await db.execute(
                select(OrchestrationThread.id, OrchestrationThread.owner_id)
                .where(
                    OrchestrationThread.is_deleted == 1,
                    OrchestrationThread.purged_at.is_(None),
                    OrchestrationThread.deleted_at.is_not(None),
                    OrchestrationThread.deleted_at <= cutoff,
                )
                .order_by(OrchestrationThread.deleted_at, OrchestrationThread.id)
                .limit(batch_size),
            )
        ).all()
        if not rows:
            return {"threads": 0, "turns": 0, "events": 0, "lanes": 0}
        expired_rows = [(str(tid), int(oid)) for tid, oid in rows]
        expired_ids = [tid for tid, _ in expired_rows]
        event_del = await db.execute(delete(OrchestrationEvent).where(OrchestrationEvent.thread_id.in_(expired_ids)))
        turn_del = await db.execute(delete(OrchestrationTurn).where(OrchestrationTurn.thread_id.in_(expired_ids)))
        lane_del = await db.execute(
            delete(OrchestrationAgentLane).where(OrchestrationAgentLane.orchestration_thread_id.in_(expired_ids))
        )
        await db.execute(
            update(OrchestrationThread)
            .where(OrchestrationThread.id.in_(expired_ids), OrchestrationThread.purged_at.is_(None))
            .values(purged_at=now)
            .execution_options(synchronize_session=False),
        )
        result = {
            "threads": len(expired_ids),
            "turns": turn_del.rowcount or 0,
            "events": event_del.rowcount or 0,
            "lanes": lane_del.rowcount or 0,
        }
    for tid, oid in expired_rows:
        await destroy_scope_sandbox(sessions, owner_id=oid, orchestration_thread_id=tid, settings=app_settings)
    return result


# ── Deterministic Workflow Domain Service ──


def _workflow_summary(workflow: Workflow) -> dict[str, object]:
    return {
        "id": workflow.id,
        "name": workflow.name,
        "version": workflow.version,
        "published_version": workflow.published["version"] if workflow.published else None,
        "step_count": len(workflow.steps),
        "updated_at": workflow.updated_at.isoformat(),
    }


def _workflow_detail(workflow: Workflow) -> dict[str, object]:
    return {
        **_workflow_summary(workflow),
        "steps": workflow.steps,
        "published": workflow.published,
    }


async def _owned_workflow(db: AsyncSession, workflow_id: int, owner_id: int) -> Workflow:
    workflow = await db.get(Workflow, workflow_id, populate_existing=True)
    if workflow is None or workflow.owner_id != owner_id:
        raise CustomException(status_code=404, custom_code=10002, detail="Workflow 不存在")
    return workflow


async def _validate_workflow_agents(db: AsyncSession, owner_id: int, steps: list[dict], *, runnable: bool = False) -> dict[int, AgentConfig]:
    agents: dict[int, AgentConfig] = {}
    for aid in sorted({step["agent_id"] for step in steps}):
        agent = await db.get(AgentConfig, aid)
        if agent is None or agent.is_deleted or not agent.enabled or not await can_use_agent(db, aid, owner_id):
            raise _conflict("流程含有已停用或失去权限的 Agent，请重新选择")
        if runnable:
            model = await db.get(ModelCatalog, agent.default_model_id)
            provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
            issue = check_model_eligibility(
                model,
                provider,
                max_output_tokens=agent.max_output_tokens,
                thinking_mode=agent.thinking_mode,
                requires_tools=False,
            )
            if issue is not None:
                raise _conflict(issue[1])
        agents[aid] = agent
    return agents


async def _update_workflow_row(db: AsyncSession, workflow: Workflow, expected_version: int, **changes: object) -> None:
    scope = (Workflow.id == workflow.id, Workflow.owner_id == workflow.owner_id, Workflow.version == expected_version)
    claimed = await db.execute(update(Workflow).where(*scope).values(**changes).execution_options(synchronize_session=False))
    if claimed.rowcount != 1:
        raise _conflict("Workflow 草稿已更新，请重新打开后操作")
    await db.commit()
    await db.refresh(workflow)


async def list_workflows(db: AsyncSession, owner_id: int, *, before: int | None = None) -> dict[str, object]:
    query = select(Workflow).where(Workflow.owner_id == owner_id)
    if before is not None:
        query = query.where(Workflow.id < before)
    rows = (await db.scalars(query.order_by(Workflow.id.desc()).limit(21))).all()
    return {
        "items": [_workflow_summary(row) for row in rows[:20]],
        "next_before": rows[19].id if len(rows) > 20 else None,
    }


async def get_workflow(db: AsyncSession, workflow_id: int, owner_id: int) -> dict[str, object]:
    return _workflow_detail(await _owned_workflow(db, workflow_id, owner_id))


async def create_workflow(db: AsyncSession, owner_id: int, body: WorkflowDraftIn) -> dict[str, object]:
    data = body.model_dump()
    await _validate_workflow_agents(db, owner_id, data["steps"])
    workflow = Workflow(owner_id=owner_id, **data)
    db.add(workflow)
    await db.commit()
    await db.refresh(workflow)
    return _workflow_detail(workflow)


async def update_workflow(db: AsyncSession, workflow_id: int, owner_id: int, body: WorkflowEditIn) -> dict[str, object]:
    workflow = await _owned_workflow(db, workflow_id, owner_id)
    data = body.model_dump(exclude={"expected_version"})
    await _validate_workflow_agents(db, owner_id, data["steps"])
    await _update_workflow_row(db, workflow, body.expected_version, version=body.expected_version + 1, **data)
    return _workflow_detail(workflow)


async def publish_workflow(db: AsyncSession, workflow_id: int, owner_id: int, body: WorkflowVersionIn) -> dict[str, object]:
    workflow = await _owned_workflow(db, workflow_id, owner_id)
    if workflow.version != body.expected_version:
        raise _conflict("Workflow 草稿已更新，请重新打开后发布")
    await _validate_workflow_agents(db, owner_id, workflow.steps, runnable=True)
    snapshot = {"version": workflow.version, "name": workflow.name, "steps": workflow.steps}
    await _update_workflow_row(db, workflow, body.expected_version, published=snapshot)
    return _workflow_detail(workflow)


async def _existing_workflow_execution(db: AsyncSession, owner_id: int, thread_id: str, fingerprint: str) -> bool:
    thread = await db.get(OrchestrationThread, thread_id)
    if thread is None:
        return False
    turn_row = await db.get(OrchestrationTurn, (thread_id, 1))
    if thread.owner_id != owner_id or thread.is_deleted or turn_row is None or turn_row.fingerprint != fingerprint:
        raise _conflict("运行请求已使用，请重新发起")
    return True


async def execute_workflow(
    db: AsyncSession,
    workflow_id: int,
    actor: Admin,
    body: WorkflowExecuteIn,
    *,
    orchestration_settings: OrchestrationSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[dict[str, object], bool]:
    owner_id = actor.id
    workflow = await _owned_workflow(db, workflow_id, owner_id)
    thread_id = str(uuid5(NAMESPACE_URL, f"y-point/workflows/{owner_id}/{workflow_id}/{body.request_id}"))
    fingerprint = sha256(body.model_dump_json().encode()).hexdigest()
    result: dict[str, object] = {
        "thread_id": thread_id,
        "turn": 1,
        "published_version": body.published_version,
    }
    if await _existing_workflow_execution(db, owner_id, thread_id, fingerprint):
        return result, False
    require_dispatch_enabled(orchestration_settings)
    snapshot = workflow.published
    if snapshot is None or snapshot["version"] != body.published_version:
        raise _conflict("Workflow 发布版本已更新，请刷新后运行")
    steps = snapshot["steps"]
    agents = await _validate_workflow_agents(db, owner_id, steps, runnable=True)
    created_run_ids: list[str] = []
    try:
        db.add(
            OrchestrationThread(
                id=thread_id,
                owner_id=owner_id,
                title=snapshot["name"],
                title_pending=False,
                version=2,
                turn_seq=1,
                checkpoint_thread_id=str(uuid4()),
            )
        )
        turn_row = OrchestrationTurn(
            thread_id=thread_id,
            turn=1,
            request_id=str(body.request_id),
            fingerprint=fingerprint,
            mode=OrchestrationMode.COLLABORATE,
            message=body.input,
            routing={
                "policy_version": 6,
                "execution": OrchestrationExecution.SEQUENTIAL,
                "workflow_id": workflow_id,
                "workflow": snapshot,
            },
        )
        db.add(turn_row)
        await db.flush()
        predecessor_id: str | None = None
        for position, step in enumerate(steps, 1):
            task = step["task"]
            instruction = "请完成本阶段任务，如有前序交付可作为资料。" if position < len(steps) else "请完成本阶段任务并交付最终结果。"
            run = await create_specialist_child_run(
                db,
                thread_id=thread_id,
                turn=1,
                actor=actor,
                agent=agents[step["agent_id"]],
                text=f"第 {position} 步任务：\n{task}\n{instruction}\n\n用户原始需求：\n{body.input}",
                request_key=f"workflow:{thread_id}:step:{position}",
                step_index=position,
                predecessor_run_id=predecessor_id,
                display_name=task,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                artifact_settings=artifact_settings,
            )
            predecessor_id = run.id
            created_run_ids.append(run.id)
        ev_id = await record_orchestration_event(
            db,
            thread_id,
            "turn_created",
            turn=1,
            payload={"mode": OrchestrationMode.COLLABORATE, "run_ids": created_run_ids},
        )
        await db.commit()
    except (IntegrityError, RunConflictError):
        await db.rollback()
        if await _existing_workflow_execution(db, owner_id, thread_id, fingerprint):
            return result, False
        raise _conflict("Workflow 派发冲突，请刷新后重试") from None
    await notify_orchestration_event(thread_id, ev_id, redis_enabled=redis_enabled)
    return result, True
