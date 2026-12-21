# -*- coding: utf-8 -*-
"""会话轮次提交与执行入口：幂等校验、@ 专职校验、附件预检与乐观 CAS 建 Run。"""

from collections.abc import Mapping
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import SessionModelReason, SessionSubmissionReason
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import CanonicalTaskIntent, SessionRunCreateIn
from app.schemas.task_list import prepare_resumed_task_list
from app.services.agents.service import (
    agent_requires_tools,
    can_invoke_agent,
    ensure_user_default_agent,
    normalize_delegation_card,
    project_agent_for_consumer,
    resolve_direct_agent_workspace_mode,
)
from app.services.artifacts.codecs import ArtifactConflictError, ArtifactError, ArtifactNotFoundError, ArtifactTooLargeError
from app.services.artifacts.context import IMAGE_CONTEXT_MEDIA_TYPES, check_context_files, uploaded_artifacts
from app.services.projects.service import get_owned_project_summary, touch_project_activity
from app.services.providers.availability import check_model_eligibility, effective_capabilities
from app.services.runtime.lifecycle import TERMINAL_STATES, RunConflictError, SubmissionLookupStatus, lookup_run_by_request_key
from app.services.runtime.queries import load_run_user_message_and_attachments
from app.services.runtime.streaming.bus import notify_worker_wakeup
from app.services.sessions.inbox import INBOX_STATE_CLAIMED, INBOX_STATE_DISPATCHED, INBOX_STATE_EXPIRED, INBOX_STATE_PENDING
from app.services.sessions.service import (
    effective_session_model,
    format_agent_frozen_prompt,
    get_visible_session,
    load_session_task_archive_record,
    session_model_conflict,
    spawn_supervised_run,
    validate_session_model,
)

_ARTIFACT_EXC_STATUS = (
    (ArtifactNotFoundError, 404, 10002),
    (ArtifactConflictError, 409, 10005),
    (ArtifactTooLargeError, 413, 10005),
    (ArtifactError, 400, 10006),
)


async def matching_retry(db: AsyncSession, owner_id: int, session_id: str, body: SessionRunCreateIn) -> AgentRun | None:
    incoming_intent = body.canonical_task_intent()

    async def _is_equivalent(run: AgentRun) -> bool:
        msg, refs = await load_run_user_message_and_attachments(db, run.id)
        is_direct = len(body.mentioned_agent_ids) == 1 and run.agent_id == body.mentioned_agent_ids[0] and not run.mentioned_agent_ids
        seq1 = await db.scalar(select(AgentRunEvent.details).where(AgentRunEvent.run_id == run.id, AgentRunEvent.sequence == 1, AgentRunEvent.is_deleted == 0))
        saved_intent = (
            CanonicalTaskIntent.from_event_dict(seq1["submitted_task_intent"]) if isinstance(seq1, Mapping) and "submitted_task_intent" in seq1 else None
        )
        intent_ok = (
            saved_intent == incoming_intent
            if isinstance(seq1, Mapping) and "submitted_task_intent" in seq1
            else (seq1 is None or isinstance(seq1, Mapping))
        )
        return not (
            run.session_id != session_id
            or not (is_direct or body.model_id is None or run.model_id == body.model_id)
            or msg is None
            or msg.content != body.input_text
            or run.require_mcp_approval != body.require_mcp_approval
            or (body.thinking_mode is not None and run.agent_thinking_mode != body.thinking_mode.value)
            or not (is_direct or [int(x) for x in (run.mentioned_agent_ids or ())] == body.mentioned_agent_ids)
            or not intent_ok
            or [r.artifact_id for r in refs] != body.artifact_ids
            or {r.artifact_id for r in refs if r.included_in_context} != set(body.context_artifact_ids)
        )

    lookup = await lookup_run_by_request_key(db, owner_id=owner_id, request_key=body.request_key, is_equivalent=_is_equivalent)
    if lookup.status == SubmissionLookupStatus.NEW:
        return None
    if lookup.status == SubmissionLookupStatus.WITHDRAWN:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="该提交键对应的运行已撤销，请使用新的幂等键提交",
            data={"reason": SessionSubmissionReason.REQUEST_WITHDRAWN},
        )
    if lookup.status == SubmissionLookupStatus.CONFLICT:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="同一提交键的会话、模型、输入、附件或任务意图不一致",
            data={"reason": SessionSubmissionReason.REQUEST_CONFLICT},
        )
    return lookup.run


async def _load_invokable_specialist(db: AsyncSession, target_id: int, raw: AgentConfig | None, *, owner_id: int, lead_agent_id: int, verb: str) -> AgentConfig:
    if raw is None or raw.is_deleted != 0 or not await can_invoke_agent(db, target_id, owner_id):
        if raw is not None and raw.is_deleted == 0 and not raw.enabled and raw.owner_id == owner_id:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{raw.name}」已停用，无法{verb}")
        raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
    agent = project_agent_for_consumer(raw, is_owner=(raw.owner_id == owner_id))
    if agent.is_system_default or agent.id == lead_agent_id:
        raise CustomException(status_code=400, custom_code=10006, detail="不能 @ 平台默认主控智能体本身")
    if not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{agent.name}」已停用，无法{verb}")
    return agent


async def _resolve_direct_mentioned_specialist(
    db: AsyncSession,
    target_id: int,
    *,
    owner_id: int,
    lead_agent_id: int,
    fallback_model: ModelCatalog,
    thinking_mode_override: str | None = None,
) -> tuple[AgentConfig, ModelCatalog, str]:
    agent = await _load_invokable_specialist(
        db, target_id, await db.get(AgentConfig, target_id), owner_id=owner_id, lead_agent_id=lead_agent_id, verb="直达调用"
    )
    target_model = await db.get(ModelCatalog, agent.default_model_id) if agent.default_model_id is not None else fallback_model
    target_provider = await db.get(ProviderConnection, target_model.provider_id) if target_model is not None else None
    issue = check_model_eligibility(
        target_model,
        target_provider,
        max_output_tokens=agent.max_output_tokens,
        thinking_mode=thinking_mode_override or agent.thinking_mode,
        requires_tools=await agent_requires_tools(db, agent.id, agent=agent, actor_id=owner_id),
    )
    if issue is not None or target_model is None:
        raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{agent.name}」默认模型当前不可用：{issue[1] if issue else '模型不存在'}")
    return agent, target_model, resolve_direct_agent_workspace_mode(agent, owner_id=owner_id)


async def _validate_mentioned_agents(
    db: AsyncSession, mentioned_agent_ids: list[int], *, owner_id: int, lead_agent_id: int, session_model: ModelCatalog
) -> None:
    if not mentioned_agent_ids:
        return
    if ModelCapability.TOOLS not in effective_capabilities(session_model):
        raise CustomException(status_code=409, custom_code=10005, detail="当前对话模型未验证工具调用能力，无法调度 @ 指定的智能体")
    by_id = {a.id: a for a in (await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(mentioned_agent_ids)))).all()}
    projected: list[AgentConfig] = []
    for tid in mentioned_agent_ids:
        ag = await _load_invokable_specialist(db, tid, by_id.get(tid), owner_id=owner_id, lead_agent_id=lead_agent_id, verb="委派")
        if normalize_delegation_card(ag.delegation_card)["delegation_mode"] == AgentDelegationMode.DISABLED.value:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag.name}」已禁止作为子代理委派")
        projected.append(ag)
    mids = sorted({a.default_model_id for a in projected if a.default_model_id is not None})
    models_map = {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(mids)))).all()} if mids else {}
    pids = sorted({m.provider_id for m in models_map.values() if m.provider_id})
    provs_map = {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(pids)))).all()} if pids else {}
    session_prov = await db.get(ProviderConnection, session_model.provider_id)
    for ag in projected:
        m = session_model if ag.default_model_id is None else models_map.get(ag.default_model_id)
        p = session_prov if ag.default_model_id is None else (provs_map.get(m.provider_id) if m is not None else None)
        if (issue := check_model_eligibility(m, p, max_output_tokens=ag.max_output_tokens, thinking_mode=ag.thinking_mode, requires_tools=False)) is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag.name}」默认模型当前不可用：{issue[1]}")


async def create_session_run(
    session_id: str,
    body: SessionRunCreateIn,
    actor: Admin,
    db: AsyncSession,
    *,
    commit: bool = True,
    protocol_run_id: str | None = None,
    protocol_user_message_id: str | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    require_explicit_agent: bool = False,
) -> AgentRun:
    owner_id, context_ids = actor.id, set(body.context_artifact_ids)
    session = await get_visible_session(db, session_id, owner_id)
    if (existing := await matching_retry(db, owner_id, session_id, body)) is not None:
        return existing
    agent: AgentConfig | None = await db.get(AgentConfig, session.agent_id) if session.agent_id is not None else None
    if agent is None or agent.is_deleted != 0:
        if require_explicit_agent and session.agent_id is not None:
            raise CustomException(status_code=404, custom_code=10002, detail="绑定的智能体已删除")
        agent = await ensure_user_default_agent(db, owner_id)
    elif not await can_invoke_agent(db, agent.id, owner_id):
        if agent.owner_id == owner_id and not agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    else:
        agent = project_agent_for_consumer(agent, is_owner=(agent.owner_id == owner_id))
    if not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
    if session.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="会话已归档，请先取消归档")
    project = await get_owned_project_summary(db, session.project_id, owner_id, require_unarchived=True) if session.project_id is not None else None
    if body.expected_session_version is not None and session.version != body.expected_session_version:
        raise session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)

    active_run = run_settings or RunRuntimeSettings()
    model_id = await effective_session_model(db, session, agent, run_settings=active_run)
    if body.model_id is not None and body.model_id != model_id:
        raise session_model_conflict(SessionModelReason.SELECTION, "会话模型已变化，请刷新后重试", version=session.version)
    model = await validate_session_model(db, agent, model_id, run_settings=active_run)

    is_direct = bool(agent.is_system_default) and len(body.mentioned_agent_ids) == 1
    run_agent, run_model, run_ws, run_mentions = agent, model, AgentWorkspaceMode.SHARED.value, list(body.mentioned_agent_ids)
    if is_direct:
        run_agent, run_model, run_ws = await _resolve_direct_mentioned_specialist(
            db,
            body.mentioned_agent_ids[0],
            owner_id=owner_id,
            lead_agent_id=agent.id,
            fallback_model=model,
            thinking_mode_override=(body.thinking_mode.value if body.thinking_mode is not None else None),
        )
        run_mentions = []
    else:
        await _validate_mentioned_agents(db, body.mentioned_agent_ids, owner_id=owner_id, lead_agent_id=agent.id, session_model=model)

    supports_vision = ModelCapability.VISION in effective_capabilities(run_model)
    try:
        artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
        if artifacts:
            if is_direct and not supports_vision and any(i.id in context_ids and i.media_type in IMAGE_CONTEXT_MEDIA_TYPES for i in artifacts):
                raise CustomException(status_code=409, custom_code=10005, detail=f"专职智能体「{run_agent.name}」有效模型不支持识图，无法直接处理图片附件")
            check_context_files(artifacts, context_ids, supports_vision=supports_vision, settings=artifact_settings)
    except ArtifactError as exc:
        status, code = next(((s, c) for cls, s, c in _ARTIFACT_EXC_STATUS if isinstance(exc, cls)), (400, 10006))
        raise CustomException(status_code=status, custom_code=code, detail=str(exc)) from None

    resumed_snap: dict[str, Any] | None = None
    if body.resume_task_id is not None:
        archived = await load_session_task_archive_record(db, session_id, body.resume_task_id)
        if archived is None:
            raise CustomException(status_code=404, custom_code=10002, detail=f"未找到可恢复的历史任务：{body.resume_task_id}")
        resumed_snap = prepare_resumed_task_list(archived)
        if resumed_snap is None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"历史任务 {body.resume_task_id} 无可恢复内容")

    updates: dict[str, Any] = {"version": AgentSession.version + 1, "thread_id": session.thread_id, "model_id": model.id, "agent_id": agent.id}
    if automation_id is None and session.hidden_in_chat:
        updates["hidden_in_chat"] = False
    if (
        session.title == "新对话"
        and session.source_session_id is None
        and await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session_id).limit(1)) is None
    ):
        updates["title"] = " ".join(body.input_text.strip().split())[:40] or "新对话"

    try:
        claim = await db.execute(
            update(AgentSession)
            .where(
                AgentSession.id == session_id,
                AgentSession.owner_id == owner_id,
                AgentSession.is_deleted == 0,
                AgentSession.archived.is_(False),
                AgentSession.version == session.version,
            )
            .values(**updates)
            .execution_options(synchronize_session=False)
        )
        if claim.rowcount != 1:
            raise RunConflictError("会话已变化")
        if (epoch := int(session.cancel_epoch or 0)) > 0:
            await db.execute(
                update(SessionInboxEvent)
                .where(
                    SessionInboxEvent.session_id == session_id,
                    SessionInboxEvent.state.in_((INBOX_STATE_PENDING, INBOX_STATE_CLAIMED, INBOX_STATE_DISPATCHED)),
                    SessionInboxEvent.is_deleted == 0,
                    SessionInboxEvent.cancel_epoch < epoch,
                )
                .values(state=INBOX_STATE_EXPIRED, lease_token=None, lease_expires_at=None, update_time=shanghai_now(naive=True))
                .execution_options(synchronize_session=False)
            )
        has_active = (
            await db.scalar(
                select(AgentRun.id)
                .where(AgentRun.session_id == session_id, AgentRun.is_deleted == 0, AgentRun.parent_run_id.is_(None), AgentRun.state.not_in(TERMINAL_STATES))
                .limit(1)
            )
            is not None
        )

        async def _after(created: AgentRun) -> None:
            if resumed_snap is not None:
                created.task_list = resumed_snap
            elif body.start_new_task:
                created.task_list = {"version": 1, "revision": 1, "task_id": f"task-{created.id}", "task_status": "active", "items": []}
            created.ag_ui_run_id = protocol_run_id
            if (
                protocol_user_message_id is not None
                and (um := await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == created.id, AgentRunMessage.role == MessageRole.USER)))
                is not None
            ):
                um.ag_ui_message_id = protocol_user_message_id

        run = await spawn_supervised_run(
            db,
            actor_id=owner_id,
            agent=run_agent,
            model=run_model,
            session_id=session_id,
            thread_id=session.thread_id,
            input_text=body.input_text,
            request_key=body.request_key,
            require_mcp_approval=body.require_mcp_approval,
            agent_system_prompt=format_agent_frozen_prompt(run_agent, user_name=actor.username),
            agent_thinking_mode=body.thinking_mode.value if body.thinking_mode is not None else run_agent.thinking_mode,
            workspace_mode=run_ws,
            mentioned_agent_ids=run_mentions,
            automation_id=automation_id,
            automation_approval_policy=automation_approval_policy,
            project_id=project.id if project else None,
            project_instructions=project.instructions if project else None,
            cancel_epoch=epoch,
            allow_thread_queue=has_active,
            initial_event_details={"submitted_task_intent": body.canonical_task_intent().to_event_dict()},
            run_settings=active_run,
            mcp_settings=mcp_settings,
            extra_skill_ids=body.skill_ids,
            artifacts=artifacts,
            context_artifact_ids=context_ids,
            filter_vision=False,
            after_create=_after,
        )
        if project is not None:
            await touch_project_activity(db, project.id, owner_id)
        if commit:
            await db.commit()
            await notify_worker_wakeup("session_run_created")
        else:
            await db.flush()
    except (IntegrityError, RunConflictError, ValueError):
        if not commit:
            raise
        await db.rollback()
        if (existing := await matching_retry(db, owner_id, session_id, body)) is not None:
            await db.refresh(actor)
            return existing
        cur_ver = await db.scalar(select(AgentSession.version).where(AgentSession.id == session_id, AgentSession.owner_id == owner_id))
        reason = (
            SessionModelReason.VERSION
            if body.expected_session_version is not None and cur_ver != body.expected_session_version
            else SessionSubmissionReason.SUBMISSION_CONFLICT
        )
        raise CustomException(
            status_code=409, custom_code=10005, detail="会话运行提交冲突，请刷新后重试", data={"reason": reason, "version": cur_ver}
        ) from None
    return run
