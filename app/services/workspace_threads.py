# -*- coding: utf-8 -*-
"""工作区主对话生命周期、审批、轮次派发与回退编排服务。"""

import base64
import binascii
from datetime import datetime
from hashlib import sha256
import json
from typing import Any

from sqlalchemy import and_, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability
from app.core.enums.mcp import SessionApprovalScope
from app.core.enums.workspace import WorkspaceCoordination, WorkspaceExecution, WorkspaceMode
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings, WorkspaceSettings
from app.models.admin import Admin
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.models.agent_session import AgentSession
from app.models.base import shanghai_now
from app.models.model_catalog import ModelCatalog
from app.models.provider_connection import ProviderConnection
from app.models.skill import AgentSkill, Skill
from app.models.tool import AgentTool, UserTool
from app.models.workspace_thread import WorkspaceDispatch, WorkspaceThread
from app.services.ag_ui_history import protocol_conflict
from app.services.agent_access import can_use_agent
from app.services.identity import audit
from app.services.personal_memory import purge_session_memories
from app.services.run_event_stream import notify_run_event, notify_workspace_event
from app.services.run_manager import TERMINAL_STATES, RunConflictError, create_run, get_event_seq, request_cancel
from app.services.session_approval import decide_approval
from app.services.session_runs import check_context_files, save_run_attachments, uploaded_artifacts
from app.services.skill_package_runtime import snapshot_run_skills
from app.services.workspace_budget import initialize_workspace_budget
from app.services.workspace_continuation import ensure_workspace_retry_safe, is_workspace_continue, workspace_retry_input
from app.services.workspace_coordination import create_workspace_run, workspace_runs
from app.services.workspace_handoff import workspace_history, workspace_origin, workspace_run_visible
from app.services.workspace_hooks import register_workspace_run_hooks
from app.services.workspace_projection import (
    accessible_agent_ids,
    resolve_visible_run_ids,
    thread_header,
    workspace_agent_catalog,
    workspace_continuation_state,
    workspace_thread_snapshot_page,
)
from app.services.workspace_routing import (
    Assignment,
    Decision,
    is_workspace_catalog_request,
    plan_workspace_tasks,
    workspace_text_models,
)
from app.services.workspace_stream import record_workspace_event

register_workspace_run_hooks()


async def owned_thread(db: AsyncSession, thread_id: str, owner_id: int) -> WorkspaceThread:
    """仅允许本人读取主对话，隐藏其他用户的资源存在性。"""
    thread = await db.get(WorkspaceThread, thread_id)
    if thread is None or thread.owner_id != owner_id or thread.is_deleted:
        raise CustomException(status_code=404, custom_code=10002, detail="主对话不存在")
    return thread


async def claim_thread(db: AsyncSession, thread: WorkspaceThread, version: int, *, require_active: bool = True, **changes) -> bool:
    """用同一版本更新串行化发言、模型切换和会话管理。"""
    conditions = [
        WorkspaceThread.id == thread.id,
        WorkspaceThread.owner_id == thread.owner_id,
        WorkspaceThread.version == version,
        WorkspaceThread.is_deleted == 0,
    ]
    if require_active:
        conditions.append(WorkspaceThread.archived.is_(False))
    result = await db.execute(
        update(WorkspaceThread).where(*conditions).values(**changes, version=version + 1).execution_options(synchronize_session=False),
    )
    return bool(result.rowcount)


async def ensure_idle(db: AsyncSession, thread: WorkspaceThread) -> None:
    """检查主对话及其授权范围内的全部普通对话和 Agent Run。"""
    children = select(AgentSession.id).where(AgentSession.workspace_thread_id == thread.id, AgentSession.owner_id == thread.owner_id)
    fallback = select(WorkspaceDispatch.fallback_run_id).where(WorkspaceDispatch.thread_id == thread.id, WorkspaceDispatch.fallback_run_id.is_not(None))
    busy = await db.scalar(
        select(AgentRun.id)
        .where(AgentRun.owner_id == thread.owner_id, AgentRun.state.not_in(TERMINAL_STATES), or_(AgentRun.session_id.in_(children), AgentRun.id.in_(fallback)))
        .limit(1),
    )
    coordinating = await db.scalar(
        select(WorkspaceDispatch.turn).where(
            WorkspaceDispatch.thread_id == thread.id,
            WorkspaceDispatch.coordination == WorkspaceCoordination.PENDING,
        ).limit(1)
    )
    if busy or coordinating is not None:
        raise protocol_conflict("请先完成或取消当前轮次")


def require_workspace_dispatch(settings: WorkspaceSettings | None = None) -> None:
    """允许暂停新任务派发，历史及在途任务仍按现有权限处理。"""
    if not (settings or WorkspaceSettings()).dispatch_enabled:
        raise CustomException(status_code=503, custom_code=10005, detail="工作区暂时停止派发新任务")


def require_active_thread(thread: WorkspaceThread) -> None:
    """已归档的主对话可读取，发送前须恢复。"""
    if thread.archived:
        raise protocol_conflict("请先恢复已归档的主对话")


def title_from_first_message(thread: WorkspaceThread, content: str) -> None:
    """仅在仍等待自动命名时使用首轮消息。"""
    if thread.title_pending:
        thread.title = content[:64]
        thread.title_pending = False


def _encode_thread_cursor(thread: WorkspaceThread) -> str:
    """编码工作区目录键集分页游标。"""
    payload = json.dumps(
        {
            "u": thread.updated_at.isoformat(),
            "i": thread.id,
        },
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_thread_cursor(cursor: str) -> tuple[datetime, str]:
    """解析并校验工作区目录键集游标。"""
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


async def list_workspace_members(db: AsyncSession, actor_id: int) -> list[dict]:
    """返回可用成员的公开名称和职责。"""
    return await workspace_agent_catalog(db, actor_id, enabled_only=True)


async def create_workspace_thread(db: AsyncSession, owner_id: int, thread_id: str) -> tuple[int, dict]:
    """按用户生成的稳定身份幂等创建工作区主对话。"""
    thread = WorkspaceThread(id=thread_id, owner_id=owner_id, title="新对话")
    db.add(thread)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        thread = await owned_thread(db, thread_id, owner_id)
        return 200, thread_header(thread)
    return 201, thread_header(thread)


async def list_workspace_threads(
    db: AsyncSession,
    owner_id: int,
    *,
    cursor: str | None,
    limit: int,
    archived: bool,
) -> dict:
    """按最近更新倒序基于键集游标分页返回本人主对话。"""
    conditions = [
        WorkspaceThread.owner_id == owner_id,
        WorkspaceThread.is_deleted == 0,
        WorkspaceThread.archived == archived,
    ]
    if cursor is not None:
        cursor_dt, cursor_id = _decode_thread_cursor(cursor)
        conditions.append(
            or_(
                WorkspaceThread.updated_at < cursor_dt,
                and_(WorkspaceThread.updated_at == cursor_dt, WorkspaceThread.id < cursor_id),
            ),
        )
    rows = list(
        await db.scalars(
            select(WorkspaceThread)
            .where(*conditions)
            .order_by(WorkspaceThread.updated_at.desc(), WorkspaceThread.id.desc())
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


async def list_available_workspace_models(db: AsyncSession, *, settings: WorkspaceSettings | None = None) -> list[dict]:
    """返回工作区普通对话可用的已验证文本模型。"""
    default_out = (settings or WorkspaceSettings()).default_max_output_tokens
    models = await workspace_text_models(db, default_max_output_tokens=default_out)
    return [
        {
            "id": model.id,
            "display_name": model.display_name,
            "provider_name": provider.name,
            "verified_capabilities": model.verified_capabilities,
        }
        for model, provider in models
    ]


async def update_workspace_thread(
    db: AsyncSession,
    thread_id: str,
    owner_id: int,
    *,
    expected_version: int,
    changes: dict[str, Any],
    title: str | None,
    archived: bool | None,
    model_id: int | None,
    settings: WorkspaceSettings | None = None,
    redis_enabled: bool = False,
) -> dict:
    """按版本保存会话属性并同步工作区更新事件。"""
    active = settings or WorkspaceSettings()
    thread = await owned_thread(db, thread_id, owner_id)
    if any(item is None for item in changes.values()):
        raise protocol_conflict("标题、归档状态和模型不能为空")
    if "model_id" in changes:
        require_active_thread(thread)
    if "title" in changes:
        changes["title_pending"] = False
    if not await claim_thread(db, thread, expected_version, require_active=False, **changes):
        raise protocol_conflict("主对话已更新，请刷新后操作")
    if archived is True or model_id is not None:
        await ensure_idle(db, thread)
    if model_id is not None and not await workspace_text_models(db, model_id, lock=True, default_max_output_tokens=active.default_max_output_tokens):
        raise protocol_conflict("所选模型暂不可用，请选择其他模型")
    audit(db, "workspace.thread_updated", actor_id=owner_id, subject=thread_id)
    seq = await record_workspace_event(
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
    await notify_workspace_event(thread_id, seq, redis_enabled=redis_enabled)
    await db.refresh(thread)
    return thread_header(thread)


async def delete_workspace_thread(db: AsyncSession, thread_id: str, owner_id: int, expected_version: int) -> None:
    """逻辑删除主对话及其子会话并清理记忆，保留运行与文件。"""
    thread = await owned_thread(db, thread_id, owner_id)
    if not await claim_thread(db, thread, expected_version, require_active=False, archived=True, is_deleted=1, deleted_at=shanghai_now(naive=True)):
        raise protocol_conflict("主对话已更新，请刷新后操作")
    await ensure_idle(db, thread)
    conditions = (AgentSession.workspace_thread_id == thread_id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0)
    for session_id in await db.scalars(select(AgentSession.id).where(*conditions)):
        await purge_session_memories(db, owner_id, session_id)
    await db.execute(
        update(AgentSession).where(*conditions).values(archived=True, is_deleted=1, version=AgentSession.version + 1),
    )
    audit(db, "workspace.thread_deleted", actor_id=owner_id, subject=thread_id)
    await db.commit()


async def get_workspace_thread_snapshot(
    db: AsyncSession,
    thread_id: str,
    owner_id: int,
    *,
    limit: int | None,
    before_turn: int | None,
    cursor: str | None,
) -> dict:
    """按版本上界读取主对话与分页轮次快照。"""
    thread = await owned_thread(db, thread_id, owner_id)
    return await workspace_thread_snapshot_page(
        db,
        thread,
        owner_id,
        limit=limit,
        before_turn=before_turn,
        cursor=cursor,
    )


async def cancel_workspace_thread_turn(
    db: AsyncSession,
    thread_id: str,
    turn: int,
    owner_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    """原子停止后续派发、汇总和本轮尚未结束的任务。"""
    await owned_thread(db, thread_id, owner_id)
    cancelled = await db.execute(
        update(WorkspaceDispatch)
        .where(WorkspaceDispatch.thread_id == thread_id, WorkspaceDispatch.turn == turn, WorkspaceDispatch.coordination == WorkspaceCoordination.PENDING)
        .values(coordination=WorkspaceCoordination.CANCELLED, lease_token=None, lease_until=None),
    )
    runs = await workspace_runs(db, thread_id, owner_id, turn, lock=True)
    if not runs and not cancelled.rowcount:
        raise CustomException(status_code=404, custom_code=10002, detail="工作区轮次不存在")
    for run in runs:
        if run.state not in TERMINAL_STATES:
            await request_cancel(db, run.id, owner_id)
    audit(db, "workspace.turn_cancelled", actor_id=owner_id, subject=thread_id)
    seq = await record_workspace_event(db, thread_id, "turn_cancelled", turn=turn)
    await db.commit()
    await notify_workspace_event(thread_id, seq, redis_enabled=redis_enabled)
    for run in runs:
        await notify_run_event(run.id, await get_event_seq(db, run.id), redis_enabled=redis_enabled)


async def approve_workspace_thread_run(
    db: AsyncSession,
    thread_id: str,
    run_id: str,
    owner_id: int,
    *,
    approval_id: Any,
    decision: str,
    decisions: list[dict] | None,
    scope: SessionApprovalScope,
    mcp_settings: McpSettings | None = None,
    redis_enabled: bool = False,
) -> None:
    """在主对话内校验归属后提交成员或普通对话运行审批决定。"""
    thread = await owned_thread(db, thread_id, owner_id)
    require_active_thread(thread)
    children = select(AgentSession.id).where(
        AgentSession.workspace_thread_id == thread_id,
        AgentSession.owner_id == owner_id,
        AgentSession.is_deleted == 0,
    )
    fallback = select(WorkspaceDispatch.fallback_run_id).where(
        WorkspaceDispatch.thread_id == thread_id,
        WorkspaceDispatch.fallback_run_id.is_not(None),
    )
    run = await db.scalar(
        select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.owner_id == owner_id,
            or_(AgentRun.session_id.in_(children), AgentRun.id.in_(fallback)),
        ),
    )
    if run is None or not await workspace_run_visible(db, run):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    if scope != SessionApprovalScope.ONCE and run.session_id is None:
        raise protocol_conflict("普通对话仅支持单次审批")
    try:
        await decide_approval(
            db,
            run.id,
            owner_id,
            decision,
            expected_approval_id=str(approval_id),
            decisions=decisions,
            scope=scope,
            settings=mcp_settings,
        )
    except (RunConflictError, ValueError):
        raise protocol_conflict("审批已变化或逐项决定无效，请刷新后重试") from None
    origin = await workspace_origin(db, run)
    seq = await record_workspace_event(
        db,
        thread_id,
        "run_approved",
        turn=origin[1] if origin is not None else None,
        payload={"run_id": run.id, "decision": decision},
    )
    await db.commit()
    await notify_run_event(run.id, await get_event_seq(db, run.id), redis_enabled=redis_enabled)
    await notify_workspace_event(thread_id, seq, redis_enabled=redis_enabled)


async def _dispatch_replay(db: AsyncSession, thread_id: str, request_id: Any, fingerprint: str) -> tuple[int, dict] | None:
    """重试时仅确认同一主轮次，子任务与内容通过当前授权快照读取。"""
    previous = await db.scalar(select(WorkspaceDispatch).where(WorkspaceDispatch.thread_id == thread_id, WorkspaceDispatch.request_id == str(request_id)))
    if previous is None:
        return None
    if previous.fingerprint != fingerprint:
        raise protocol_conflict("同一请求已用于另一条消息或模式")
    return 200, {
        "turn": previous.turn,
    }


async def _create_fallback_run(
    db: AsyncSession,
    thread: WorkspaceThread,
    body: Any,
    *,
    settings: WorkspaceSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> AgentRun:
    """创建普通模型 Run，沿用会话的附件校验和内置工具审批。"""
    active = settings or WorkspaceSettings()
    models = await workspace_text_models(db, thread.model_id, lock=True, default_max_output_tokens=active.default_max_output_tokens)
    if not models:
        detail = "所选模型暂不可用，请选择其他模型" if thread.model_id else "缺少可用的已验证文本模型，请检查模型目录"
        raise protocol_conflict(detail)
    model, _ = models[0]
    context_ids = set(body.context_artifact_ids)
    if len(context_ids) != len(body.context_artifact_ids) or not context_ids <= set(body.artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="模型上下文附件必须是未重复的消息附件")
    artifacts = await uploaded_artifacts(db, thread.owner_id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, model, settings=artifact_settings)
    has_tools = ModelCapability.TOOLS in (model.verified_capabilities or [])
    run = await create_run(
        db,
        thread.owner_id,
        model_id=model.id,
        input_text=body.message,
        agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value] if (active.code_sandbox_enabled and has_tools) else [],
        run_settings=run_settings,
    )
    run.ag_ui_run_id = str(body.request_id)
    if body.skill_ids:
        await snapshot_run_skills(db, run.id, None, thread.owner_id, extra_skill_ids=body.skill_ids, settings=mcp_settings)
    if artifacts:
        await save_run_attachments(db, run.id, artifacts, context_ids)
    return run


async def _record_workspace_catalog(
    db: AsyncSession,
    thread: WorkspaceThread,
    body: Any,
    fingerprint: str,
    *,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    """在主对话记录目录查询，无需 Worker 执行。"""
    if not await claim_thread(db, thread, body.expected_version):
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise protocol_conflict("主对话已更新，请刷新后发送")
    title_from_first_message(thread, body.message)
    db.add(
        WorkspaceDispatch(
            thread_id=thread.id,
            turn=body.expected_version,
            request_id=str(body.request_id),
            fingerprint=fingerprint,
            mode=body.mode,
            message=body.message,
            coordination=WorkspaceCoordination.COMPLETED,
            routing=dict(agent_catalog=True),
        )
    )
    seq = await record_workspace_event(
        db,
        thread.id,
        "turn_created",
        turn=body.expected_version,
        payload={"mode": body.mode, "run_ids": [], "catalog": True},
    )
    await db.commit()
    await notify_workspace_event(thread.id, seq, redis_enabled=redis_enabled)
    return 201, dict(turn=body.expected_version)


async def _continue_workspace_turn(
    db: AsyncSession,
    thread: WorkspaceThread,
    actor: Admin,
    body: Any,
    fingerprint: str,
    turn: int,
    *,
    settings: WorkspaceSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    """创建关联续跑轮次，保留已完成的阶段和匹配计划。"""
    if not await claim_thread(db, thread, body.expected_version):
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise protocol_conflict("主对话已更新，请刷新后继续")
    await ensure_idle(db, thread)
    original = await db.get(WorkspaceDispatch, (thread.id, turn))
    plan = (original.routing or {}) if original else {}
    runs = await workspace_runs(db, thread.id, actor.id, turn, lock=True)
    retries = [run for run in runs if run.state != RunState.COMPLETED]
    reuse_ids = list(dict.fromkeys([*plan.get("reused_run_ids", []), *(run.id for run in runs if run.state == RunState.COMPLETED)]))
    source_ids = list(plan.get("source_run_ids", []))
    lookup_ids = list(dict.fromkeys([*reuse_ids, *source_ids]))
    loaded_runs: dict[str, AgentRun] = {run.id: run for run in runs}
    missing_ids = [run_id for run_id in lookup_ids if run_id not in loaded_runs]
    if missing_ids:
        for fetched in await db.scalars(select(AgentRun).where(AgentRun.id.in_(missing_ids))):
            loaded_runs[fetched.id] = fetched
    reused = [loaded_runs.get(run_id) for run_id in reuse_ids]
    check_runs = [*runs, *reused]
    visible_ids = await resolve_visible_run_ids(db, actor.id, [run.id for run in check_runs if run is not None] + source_ids)
    for run in check_runs:
        if run is None or run.owner_id != actor.id or run.id not in visible_ids:
            raise protocol_conflict("原任务或前序交付的访问权限已变化，请重新提交")
    await ensure_workspace_retry_safe(db, retries)
    if original is None and not retries:
        raise protocol_conflict("原轮次已经结束")
    original_message = original.message if original else (await workspace_retry_input(db, retries[0]))[0]
    ordinary = bool(original and original.fallback_run_id)
    for source_id in source_ids:
        if source_id not in visible_ids:
            raise protocol_conflict("原轮次引用的交付权限已变化，请重新提交")
    coordinating = not ordinary and ((original is not None and original.coordination is not None) or len(retries) > 1 or bool(reuse_ids))
    dispatch = WorkspaceDispatch(
        thread_id=thread.id,
        turn=body.expected_version,
        request_id=str(body.request_id),
        fingerprint=fingerprint,
        mode=original.mode if original else WorkspaceMode.MANUAL,
        message=original_message,
        coordination=WorkspaceCoordination.PENDING if coordinating else None,
        routing=dict(plan, resumed_from=turn, reused_run_ids=reuse_ids),
    )
    db.add(dispatch)
    await initialize_workspace_budget(db, thread.id, dispatch.turn, settings=settings)
    if ordinary:
        if not retries:
            raise protocol_conflict("原轮次已经结束")
        text, attachments, context = await workspace_retry_input(db, retries[0])
        fallback = await _create_fallback_run(
            db,
            thread,
            body.model_copy(update=dict(message=text, artifact_ids=attachments, context_artifact_ids=context)),
            settings=settings,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
            artifact_settings=artifact_settings,
        )
        fallback.workspace_source_ids = retries[0].workspace_source_ids
        dispatch.fallback_run_id = fallback.id
    else:
        agents = {}
        for agent_id in sorted({run.agent_id for run in retries}):
            agent = await db.get(AgentConfig, agent_id, with_for_update=True, populate_existing=True)
            if agent is None or not agent.enabled or agent.is_deleted or not await can_use_agent(db, agent.id, actor.id):
                raise protocol_conflict("原成员当前不可用，请重新提交")
            agents[agent.id] = agent
        replacements = {}
        serial = plan.get("execution") == WorkspaceExecution.SEQUENTIAL
        retry_session_ids = {previous.session_id for previous in retries if previous.session_id is not None}
        retry_sessions = (
            {
                session.id: session
                for session in await db.scalars(select(AgentSession).where(AgentSession.id.in_(retry_session_ids)))
            }
            if retry_session_ids
            else {}
        )
        for previous in sorted(retries, key=lambda run: run.workspace_step or 0):
            session = retry_sessions.get(previous.session_id) if previous.session_id is not None else None
            if session is None or session.is_deleted:
                raise protocol_conflict("原任务的会话已不可用")
            text, attachments, context = await workspace_retry_input(db, previous)
            prior = replacements.get(previous.workspace_predecessor_id)
            inputs = list(previous.workspace_source_ids or [])
            if serial and previous.workspace_step is not None:
                inputs.extend(run.id for run in reused if run.workspace_step is not None and run.workspace_step < previous.workspace_step)
            if prior is None and previous.workspace_predecessor_id is not None:
                if previous.workspace_predecessor_id not in reuse_ids:
                    raise protocol_conflict("原计划的前序阶段已不可用，请重新提交")
                inputs.append(previous.workspace_predecessor_id)
            new_run = await create_workspace_run(
                db,
                thread.id,
                dispatch.turn,
                actor,
                agents[previous.agent_id],
                session.title,
                text,
                source_ids=list(dict.fromkeys(inputs)),
                artifact_ids=attachments,
                context_artifact_ids=context,
                bounded=coordinating,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                artifact_settings=artifact_settings,
            )
            new_run.workspace_step = previous.workspace_step
            new_run.workspace_predecessor_id = prior.id if prior else None
            replacements[previous.id] = new_run
    created_run_ids = [dispatch.fallback_run_id] if dispatch.fallback_run_id else [item.id for item in replacements.values()]
    seq = await record_workspace_event(
        db,
        thread.id,
        "turn_created",
        turn=dispatch.turn,
        payload={"mode": dispatch.mode, "run_ids": created_run_ids, "resumed_from": turn},
    )
    await db.commit()
    await notify_workspace_event(thread.id, seq, redis_enabled=redis_enabled)
    return 201, dict(turn=dispatch.turn)


async def _dispatch_manual_turn(
    db: AsyncSession,
    thread: WorkspaceThread,
    actor: Admin,
    body: Any,
    fingerprint: str,
    *,
    settings: WorkspaceSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    """在指定成员模式下沿用同一派发契约写入轮次并创建成员运行。"""
    agent = await db.get(AgentConfig, body.agent_id)
    if agent is None or agent.is_deleted or not await can_use_agent(db, agent.id, actor.id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    require_workspace_dispatch(settings)
    if not await claim_thread(db, thread, body.expected_version):
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise protocol_conflict("主对话已更新，请刷新后发送")
    await ensure_idle(db, thread)
    agent = await db.get(AgentConfig, body.agent_id, with_for_update=True, populate_existing=True)
    if agent is None or agent.is_deleted or not agent.enabled or not await can_use_agent(db, agent.id, actor.id):
        raise protocol_conflict("指定成员当前不可用，请重新选择")
    title_from_first_message(thread, body.message)
    recent = await workspace_history(db, thread.id, actor.id, body.expected_version)
    source_ids = [item["run_id"] for item in recent if item["agent_id"] == agent.id][:1]
    task_label = body.message[:128]
    db.add(
        WorkspaceDispatch(
            thread_id=thread.id,
            turn=body.expected_version,
            mode=WorkspaceMode.MANUAL,
            message=body.message,
            request_id=str(body.request_id),
            fingerprint=fingerprint,
            coordination=None,
            allow_followup=False,
            routing=dict(
                policy_version=4,
                reason_type="manual",
                reason=f"指定成员：{agent.name}"[:200],
                agent_ids=[agent.id],
                candidate_versions={agent.id: agent.version},
                assignments=[dict(agent_id=agent.id, task=task_label)],
                source_run_ids=source_ids,
            ),
        ),
    )
    await initialize_workspace_budget(db, thread.id, body.expected_version, settings=settings)
    created_run = await create_workspace_run(
        db,
        thread.id,
        body.expected_version,
        actor,
        agent,
        task_label,
        body.message,
        source_ids=source_ids,
        artifact_ids=body.artifact_ids,
        context_artifact_ids=body.context_artifact_ids,
        bounded=False,
        skill_ids=body.skill_ids,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
        artifact_settings=artifact_settings,
    )
    seq = await record_workspace_event(
        db,
        thread.id,
        "turn_created",
        turn=body.expected_version,
        payload={"mode": WorkspaceMode.MANUAL, "run_ids": [created_run.id]},
    )
    await db.commit()
    await notify_workspace_event(thread.id, seq, redis_enabled=redis_enabled)
    return 201, {
        "turn": body.expected_version,
    }


async def dispatch_workspace_turn(
    db: AsyncSession,
    thread_id: str,
    actor: Admin,
    body: Any,
    *,
    settings: WorkspaceSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> tuple[int, dict]:
    """先完成只读语义决策，再原子保存全部子任务和执行快照。"""
    active = settings or WorkspaceSettings()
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
    require_active_thread(thread)
    if thread.version != body.expected_version:
        raise protocol_conflict("主对话已更新，请刷新后发送")
    is_catalog = not body.artifact_ids and not body.context_artifact_ids and body.resume_turn is None and is_workspace_catalog_request(body.message)
    continuing = not body.artifact_ids and not body.context_artifact_ids and is_workspace_continue(body.message)
    if body.mode == WorkspaceMode.MANUAL:
        if body.member_ids or body.consult_all or body.resume_turn is not None:
            raise protocol_conflict("指定成员模式参数无效")
        if body.agent_id is None and not is_catalog and not continuing:
            raise protocol_conflict("指定成员模式参数无效")
    elif body.agent_id is not None:
        raise protocol_conflict("仅指定成员模式允许传入 agent_id")
    if is_catalog:
        return await _record_workspace_catalog(db, thread, body, fingerprint, redis_enabled=redis_enabled)
    require_workspace_dispatch(active)
    if body.mode == WorkspaceMode.MANUAL and not continuing:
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
    source_ids_for_continue = None
    if body.resume_turn is not None and not continuing:
        raise protocol_conflict("继续原轮次时请使用「继续执行」")
    recent: list[dict] | None = None
    if continuing:
        state = await workspace_continuation_state(db, thread, actor.id)
        if state["active_turn"] is not None:
            focus = state["active_turn"]
            notice = "本轮有待审批事项，请在任务卡片处理。" if state["active_has_approval"] else "已定位当前轮次，可查看最新进度。"
            return 200, dict(focus_turn=focus, notice=notice)
        targets = state["continuable_turns"]
        if body.resume_turn is not None:
            if body.resume_turn not in targets:
                raise protocol_conflict("该轮次已继续或当前无法继续，请刷新后查看")
            return await _continue_workspace_turn(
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
            return 200, dict(question="有多个未完成的轮次，请展开对应轮次并选择「继续执行」。", continuation_options=targets)
        if targets:
            return await _continue_workspace_turn(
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
        recent = await workspace_history(db, thread_id, actor.id, body.expected_version)
        history = recent[:3]
        latest_model_turn = state["latest_completed_model_turn"]
        if not history and not latest_model_turn:
            return 200, dict(question="当前主对话没有可继续的任务或对话，请补充想继续的内容。")
        latest_agent_turn = max((item["turn"] for item in history), default=0)
        source_ids_for_continue = [item["run_id"] for item in history if item["turn"] == latest_agent_turn and latest_agent_turn > latest_model_turn]
    await ensure_idle(db, thread)
    scope = set(body.member_ids)
    if (
        len(scope) != len(body.member_ids)
        or (scope and body.mode != WorkspaceMode.COLLABORATE)
        or (body.consult_all and len(scope) < 2)
    ):
        raise protocol_conflict("协作范围或同题征询选项无效")
    rows = await db.execute(
        select(
            AgentConfig.id,
            AgentConfig.name,
            AgentConfig.owner_id,
            AgentConfig.description,
            AgentConfig.workspace_aliases,
            AgentConfig.version,
            ModelCatalog.verified_capabilities,
        )
        .join(ModelCatalog, ModelCatalog.id == AgentConfig.default_model_id)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(
            AgentConfig.id.in_(accessible_agent_ids(actor.id)),
            AgentConfig.enabled.is_(True),
            ModelCatalog.status == 1,
            ModelCatalog.is_deleted == 0,
            ModelCatalog.availability_failure.is_(None),
            ProviderConnection.is_deleted == 0,
            ProviderConnection.status == 1,
        )
        .order_by(AgentConfig.id),
    )
    candidates = []
    versions = {}
    for agent_id, name, agent_owner_id, description, aliases, version, capabilities in rows:
        if ModelCapability.TEXT in (capabilities or []) and (not scope or agent_id in scope):
            candidates.append(
                dict(
                    id=agent_id,
                    name=name,
                    aliases=aliases or [],
                    description=(description or "")[:500],
                    tool_summaries=[],
                    skill_summaries=[],
                    model_capabilities=capabilities,
                    owned_by_actor=agent_owner_id == actor.id,
                ),
            )
            versions[agent_id] = version
    if scope and scope != versions.keys():
        raise protocol_conflict("协作范围内有成员当前不可用，请重新选择")
    if versions:
        tool_rows = (
            await db.execute(
                select(AgentTool.agent_id, UserTool.display_name, UserTool.name, UserTool.description)
                .join(UserTool, UserTool.id == AgentTool.tool_id)
                .where(AgentTool.agent_id.in_(versions), UserTool.enabled.is_(True), UserTool.is_deleted == 0)
                .order_by(AgentTool.agent_id, UserTool.id),
            )
        ).all()
        skill_rows = (
            await db.execute(
                select(AgentSkill.agent_id, Skill.name, Skill.description)
                .join(Skill, Skill.id == AgentSkill.skill_id)
                .where(AgentSkill.agent_id.in_(versions), Skill.enabled.is_(True), Skill.is_deleted == 0)
                .order_by(AgentSkill.agent_id, Skill.id),
            )
        ).all()
        tools_by_agent: dict[int, list[str]] = {}
        for aid, display_name, tool_name, tool_desc in tool_rows:
            tools_by_agent.setdefault(aid, []).append(f"{display_name or tool_name}: {(tool_desc or '')[:120]}")
        skills_by_agent: dict[int, list[str]] = {}
        for aid, skill_name, skill_desc in skill_rows:
            skills_by_agent.setdefault(aid, []).append(f"{skill_name}: {(skill_desc or '')[:120]}")
        for candidate in candidates:
            cid = candidate["id"]
            candidate["tool_summaries"] = tools_by_agent.get(cid, [])[:16]
            candidate["skill_summaries"] = skills_by_agent.get(cid, [])[:16]
    if recent is None:
        recent = await workspace_history(db, thread_id, actor.id, body.expected_version)
    if source_ids_for_continue is not None:
        decision = Decision(assignments=[], question="", source_run_ids=source_ids_for_continue, reason_type="fallback", reason="延续对话上下文")
    elif body.consult_all:
        decision = Decision(
            assignments=[Assignment(agent_id=agent_id, task="独立回答本轮问题") for agent_id in body.member_ids],
            question="",
            reason_type="consult_all",
            reason="同题征询指定成员",
        )
    else:
        if not await initialize_workspace_budget(db, thread.id, body.expected_version, before_claim=True, settings=active):
            existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
            if existing:
                return existing
            raise protocol_conflict("匹配期间主对话已更新，请刷新后发送")
        await db.commit()
        decision = await plan_workspace_tasks(
            db,
            body.mode,
            body.message,
            candidates,
            recent,
            budget_identity=(thread.id, body.expected_version),
            preferred_model_id=thread.model_id,
            settings=active,
        )
    if decision.agent_catalog and not decision.assignments and not body.artifact_ids and not body.context_artifact_ids:
        return await _record_workspace_catalog(db, thread, body, fingerprint, redis_enabled=redis_enabled)
    if decision.question or (not continuing and not decision.assignments and (body.mode == WorkspaceMode.COLLABORATE or decision.missing)):
        return 200, {
            "question": decision.question
            or (
                "未找到能处理以下阶段的 Agent：" + "、".join(decision.missing)
                if decision.missing
                else "没有找到可参与协作的 Agent，可切换为自动匹配继续对话。"
            ),
        }
    if not await claim_thread(db, thread, body.expected_version):
        existing = await _dispatch_replay(db, thread.id, body.request_id, fingerprint)
        if existing:
            return existing
        raise protocol_conflict("匹配期间主对话已更新，请刷新后发送")
    await ensure_idle(db, thread)
    source_ids = decision.source_run_ids
    if source_ids:
        visible_sources = await resolve_visible_run_ids(db, actor.id, source_ids)
        if any(source_id not in visible_sources for source_id in source_ids):
            raise protocol_conflict("引用的历史交付权限已变化，请重新发送")
    title_from_first_message(thread, body.message)
    multiple = len(decision.assignments) > 1
    sequential = multiple and decision.execution == WorkspaceExecution.SEQUENTIAL
    coordinating = multiple or bool(source_ids and decision.assignments)
    recall = getattr(decision, "_recall_meta", {}) or {}
    dispatch = WorkspaceDispatch(
        thread_id=thread_id,
        turn=body.expected_version,
        mode=WorkspaceMode.AUTO if continuing else body.mode,
        message=body.message,
        request_id=str(body.request_id),
        fingerprint=fingerprint,
        coordination=WorkspaceCoordination.PENDING if coordinating else None,
        allow_followup=len(decision.assignments) == 2 and decision.allow_followup and active.followup_enabled,
        routing=dict(
            policy_version=4,
            reason_type=decision.reason_type if decision.assignments else "fallback",
            reason=decision.reason,
            candidate_count=len(candidates),
            recall_applied=bool(recall.get("recall_applied", False)),
            recalled_agent_ids=recall.get("recalled_agent_ids", [item["id"] for item in candidates]),
            recall_candidates=recall.get("recall_candidates", []),
            agent_ids=[item.agent_id for item in decision.assignments],
            candidate_versions={item.agent_id: versions[item.agent_id] for item in decision.assignments},
            assignments=[item.model_dump() for item in decision.assignments],
            missing=decision.missing,
            source_run_ids=source_ids,
            member_ids=body.member_ids,
            consult_all=body.consult_all,
            execution=decision.execution,
        ),
    )
    db.add(dispatch)
    await initialize_workspace_budget(db, thread.id, dispatch.turn, settings=active)
    created_run_ids: list[str] = []
    if not decision.assignments:
        run = await _create_fallback_run(
            db,
            thread,
            body,
            settings=active,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
            artifact_settings=artifact_settings,
        )
        run.workspace_source_ids = source_ids or None
        dispatch.fallback_run_id = run.id
        created_run_ids.append(run.id)
    agents = {}
    for assignment in sorted(decision.assignments, key=lambda item: item.agent_id):
        agent = await db.get(AgentConfig, assignment.agent_id, with_for_update=True, populate_existing=True)
        if (
            agent is None
            or agent.is_deleted
            or not agent.enabled
            or agent.version != versions.get(assignment.agent_id)
            or not await can_use_agent(db, assignment.agent_id, actor.id)
        ):
            raise protocol_conflict("匹配的成员配置或共享权限已变化，请重新发送")
        agents[agent.id] = agent
    predecessor_id = None
    for position, assignment in enumerate(decision.assignments, start=1):
        agent = agents[assignment.agent_id]
        run = await create_workspace_run(
            db,
            thread.id,
            body.expected_version,
            actor,
            agent,
            assignment.task,
            body.message,
            source_ids=source_ids,
            artifact_ids=body.artifact_ids,
            context_artifact_ids=body.context_artifact_ids,
            bounded=coordinating,
            skill_ids=body.skill_ids,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
            artifact_settings=artifact_settings,
        )
        created_run_ids.append(run.id)
        if sequential:
            run.workspace_step = position
            run.workspace_predecessor_id = predecessor_id
            predecessor_id = run.id
    seq = await record_workspace_event(
        db,
        thread.id,
        "turn_created",
        turn=body.expected_version,
        payload={"mode": dispatch.mode, "run_ids": created_run_ids},
    )
    await db.commit()
    await notify_workspace_event(thread.id, seq, redis_enabled=redis_enabled)
    return 201, {
        "turn": body.expected_version,
    }
