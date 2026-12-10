from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import SessionModelReason, SessionSubmissionReason
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.schemas.agent_session import SessionAttachmentCheckIn, SessionRunCreateIn, SessionRunPageOut
from app.schemas.run import RunOut
from app.services.agents.access import can_invoke_agent
from app.services.agents.service import ensure_system_default_agent
from app.services.agents.spec import normalize_delegation_card, render_agent_prompt
from app.services.artifacts.codecs import (
    ArtifactConflictError,
    ArtifactError,
    ArtifactNotFoundError,
    ArtifactTooLargeError,
    context_max_bytes,
)
from app.services.artifacts.context import (
    check_context_files,
    save_run_attachments,
    uploaded_artifacts,
)
from app.services.providers.availability import check_model_eligibility, load_primary_endpoints_batch
from app.services.runs.lifecycle import RunConflictError, create_run, get_event_seqs
from app.services.runs.streaming.bus import notify_worker_wakeup
from app.services.sessions.service import (
    effective_session_model,
    ensure_session_idle,
    get_visible_session,
    session_model_conflict,
    validate_session_model,
)
from app.services.skills.bindings import snapshot_run_skills
from app.services.tools.user_tools import snapshot_run_tools


def _auto_title(message: str) -> str:
    cleaned = " ".join(message.strip().split())
    return cleaned[:40] if cleaned else "新对话"


async def matching_retry(db: AsyncSession, owner_id: int, session_id: str, body: SessionRunCreateIn) -> AgentRun | None:
    run = await db.scalar(select(AgentRun).where(AgentRun.owner_id == owner_id, AgentRun.request_key == body.request_key))
    if run is None:
        return None
    message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
    saved_references = (
        (
            await db.scalars(
                select(AgentMessageAttachment)
                .where(AgentMessageAttachment.message_id == message.id)
                .order_by(AgentMessageAttachment.position)
            )
        ).all()
        if message is not None
        else []
    )
    saved_artifacts = [item.artifact_id for item in saved_references]
    saved_context = {item.artifact_id for item in saved_references if item.included_in_context}
    if (
        run.session_id != session_id
        or (body.model_id is not None and run.model_id != body.model_id)
        or message is None
        or message.content != body.input_text
        or run.require_mcp_approval != body.require_mcp_approval
        or [int(item) for item in (run.mentioned_agent_ids or ())] != body.mentioned_agent_ids
        or saved_artifacts != body.artifact_ids
        or saved_context != set(body.context_artifact_ids)
    ):
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="同一提交键的会话、模型、输入、附件或产物设置不一致",
            data={"reason": SessionSubmissionReason.REQUEST_CONFLICT},
        )
    return run


async def check_session_attachments(
    db: AsyncSession,
    session_id: str,
    body: SessionAttachmentCheckIn,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    session = await get_visible_session(db, session_id, owner_id)
    agent = await db.get(AgentConfig, session.agent_id) if session.agent_id is not None else None
    context_ids = set(body.context_artifact_ids)
    model_id = await effective_session_model(db, session, agent, run_settings=run_settings)
    model = await validate_session_model(db, agent, model_id, run_settings=run_settings)
    try:
        items = await uploaded_artifacts(db, owner_id, body.artifact_ids)
        size = await check_context_files(
            items,
            context_ids,
            supports_vision=ModelCapability.VISION in (model.verified_capabilities or []),
            settings=artifact_settings,
        )
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    except ArtifactConflictError as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    except ArtifactTooLargeError as exc:
        raise CustomException(status_code=413, custom_code=10005, detail=str(exc)) from None
    except ArtifactError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    return {
        "valid": True,
        "context_bytes": size,
        "max_context_bytes": context_max_bytes(artifact_settings),
    }


async def _validate_mentioned_agents(
    db: AsyncSession,
    mentioned_agent_ids: list[int],
    *,
    owner_id: int,
    lead_agent_id: int,
    session_model: ModelCatalog,
) -> None:
    if not mentioned_agent_ids:
        return
    if ModelCapability.TOOLS not in (session_model.verified_capabilities or []):
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="当前对话模型未验证工具调用能力，无法调度 @ 指定的智能体，请切换支持工具调用的模型",
        )
    rows = (
        await db.execute(
            select(AgentConfig, ModelCatalog)
            .outerjoin(ModelCatalog, ModelCatalog.id == AgentConfig.default_model_id)
            .where(AgentConfig.id.in_(mentioned_agent_ids))
        )
    ).all()
    primaries = await load_primary_endpoints_batch(
        db,
        [model.id for _agent, model in rows if model is not None],
        require_enabled=True,
    )
    by_id = {
        agent.id: (agent, model, primaries[model.id][1] if (model is not None and model.id in primaries) else None)
        for agent, model in rows
    }
    for target_id in mentioned_agent_ids:
        entry = by_id.get(target_id)
        if entry is None:
            raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
        target_agent, target_model, target_provider = entry
        if target_agent.is_deleted != 0 or not await can_invoke_agent(db, target_id, owner_id):
            if target_agent.is_deleted == 0 and not target_agent.enabled and target_agent.owner_id == owner_id:
                raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{target_agent.name}」已停用，无法委派")
            raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
        if target_agent.is_system_default or target_agent.id == lead_agent_id:
            raise CustomException(status_code=400, custom_code=10006, detail="不能 @ 平台默认主控智能体本身")
        if not target_agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{target_agent.name}」已停用，无法委派")
        if normalize_delegation_card(target_agent.delegation_card)["delegation_mode"] == AgentDelegationMode.DISABLED.value:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{target_agent.name}」已禁止作为子代理委派")
        issue = check_model_eligibility(
            target_model,
            target_provider,
            max_output_tokens=target_agent.max_output_tokens,
            thinking_mode=target_agent.thinking_mode,
            requires_tools=False,
        )
        if issue is not None:
            raise CustomException(
                status_code=409,
                custom_code=10005,
                detail=f"智能体「{target_agent.name}」默认模型当前不可用：{issue[1]}",
            )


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
    redis_enabled: bool = False,
) -> AgentRun:
    """无全局排他锁地完成附件 I/O 预检、@ 专职智能体校验与乐观 CAS 提交建 Run（全量统一走系统默认主控管道）。"""
    owner_id = actor.id
    session = await get_visible_session(db, session_id, owner_id)
    context_ids = set(body.context_artifact_ids)
    existing = await matching_retry(db, owner_id, session_id, body)
    if existing is not None:
        return existing

    agent: AgentConfig | None = await db.get(AgentConfig, session.agent_id) if session.agent_id is not None else None
    if agent is None or agent.is_deleted != 0:
        agent = await ensure_system_default_agent(db, fallback_owner_id=owner_id)
    elif not await can_invoke_agent(db, agent.id, owner_id):
        if agent.owner_id == owner_id and not agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
    if session.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="会话已归档，请先取消归档")
    await ensure_session_idle(db, session)
    if body.expected_session_version is not None and session.version != body.expected_session_version:
        raise session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)

    active_run = run_settings or RunRuntimeSettings()
    model_id = await effective_session_model(db, session, agent, run_settings=active_run)
    if body.model_id is not None and body.model_id != model_id:
        raise session_model_conflict(SessionModelReason.SELECTION, "会话模型已变化，请刷新后重试", version=session.version)
    model = await validate_session_model(db, agent, model_id, run_settings=active_run)

    await _validate_mentioned_agents(
        db,
        body.mentioned_agent_ids,
        owner_id=owner_id,
        lead_agent_id=agent.id,
        session_model=model,
    )

    # 先在无写锁阶段完成附件读取与提取预检，严禁在持有数据库行锁期间做外部 I/O
    try:
        artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
        if artifacts:
            await check_context_files(
                artifacts,
                context_ids,
                supports_vision=ModelCapability.VISION in (model.verified_capabilities or []),
                settings=artifact_settings,
            )
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    except ArtifactConflictError as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    except ArtifactTooLargeError as exc:
        raise CustomException(status_code=413, custom_code=10005, detail=str(exc)) from None
    except ArtifactError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None

    thread_id = session.thread_id
    frozen_prompt = (
        render_agent_prompt(
            agent.system_prompt or "",
            agent_name=agent.name,
            user_name=actor.username,
            enabled_variables=agent.prompt_variables,
        )
        if agent.prompt_variables
        else agent.system_prompt
    )
    options = dict(
        agent_id=agent.id,
        session_id=session_id,
        thread_id=thread_id,
        model_id=model.id,
        input_text=body.input_text,
        request_key=body.request_key,
        require_mcp_approval=body.require_mcp_approval,
        agent_config_version=agent.version,
        agent_system_prompt=frozen_prompt,
        prompt_version=agent.prompt_version,
        agent_temperature=agent.temperature,
        agent_max_output_tokens=agent.max_output_tokens,
        agent_thinking_mode=agent.thinking_mode,
        agent_builtin_capabilities=list(agent.builtin_capabilities or []),
        mentioned_agent_ids=list(body.mentioned_agent_ids),
        model_timeout_seconds=agent.model_timeout_seconds,
        tool_timeout_seconds=agent.tool_timeout_seconds,
        max_model_calls=agent.max_model_calls,
        max_tool_calls=agent.max_tool_calls,
        max_total_tokens=agent.max_total_tokens,
    )

    session_updates: dict = {
        "version": AgentSession.version + 1,
        "thread_id": thread_id,
        "model_id": model.id,
        "agent_id": agent.id,
    }
    if session.title == "新对话" and session.source_session_id is None:
        has_prior = await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session_id).limit(1))
        if has_prior is None:
            session_updates["title"] = _auto_title(body.input_text)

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
            .values(**session_updates)
            .execution_options(synchronize_session=False),
        )
        if claim.rowcount != 1:
            raise RunConflictError("会话已变化")
        run = await create_run(db, owner_id, **options, run_settings=active_run)
        run.ag_ui_run_id = protocol_run_id
        if protocol_user_message_id is not None:
            user_message = await db.scalar(
                select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER)
            )
            if user_message is not None:
                user_message.ag_ui_message_id = protocol_user_message_id
        await snapshot_run_skills(db, run.id, agent.id, owner_id, extra_skill_ids=body.skill_ids)
        await snapshot_run_tools(db, run.id, agent.id, owner_id, settings=mcp_settings)
        if artifacts:
            await save_run_attachments(db, run.id, artifacts, context_ids)
        if commit:
            await db.commit()
            await notify_worker_wakeup("session_run_created", redis_enabled=redis_enabled)
        else:
            await db.flush()
    except (IntegrityError, RunConflictError, ValueError):
        if not commit:
            raise
        await db.rollback()
        existing = await matching_retry(db, owner_id, session_id, body)
        if existing is not None:
            await db.refresh(actor)
            return existing
        current_version = await db.scalar(
            select(AgentSession.version).where(AgentSession.id == session_id, AgentSession.owner_id == owner_id)
        )
        reason = (
            SessionModelReason.VERSION
            if body.expected_session_version is not None and current_version != body.expected_session_version
            else SessionSubmissionReason.SUBMISSION_CONFLICT
        )
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="会话运行提交冲突，请刷新后重试",
            data={
                "reason": reason,
                "version": current_version,
            },
        ) from None
    return run


async def list_agent_session_runs(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
    include_subagents: bool = False,
) -> SessionRunPageOut:
    await get_visible_session(db, session_id, owner_id)
    conditions = [AgentRun.owner_id == owner_id, AgentRun.session_id == session_id, AgentRun.is_deleted == 0]
    if not include_subagents:
        conditions.append(AgentRun.parent_run_id.is_(None))
    total = await db.scalar(select(func.count()).select_from(AgentRun).where(*conditions))
    runs = (
        await db.scalars(
            select(AgentRun)
            .where(*conditions)
            .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size),
        )
    ).all()
    seqs = await get_event_seqs(db, [run.id for run in runs])
    return SessionRunPageOut(
        items=[RunOut.from_run(run, seqs.get(run.id, 0)) for run in runs],
        total=total or 0,
        page=page,
        page_size=page_size,
    )
