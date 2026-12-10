from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.run import SessionModelReason, SessionSubmissionReason
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.schemas.agent_session import SessionAttachmentCheckIn, SessionRunCreateIn, SessionRunPageOut
from app.schemas.run import RunOut
from app.services.agents.access import can_use_agent
from app.services.artifacts.message_attachments import (
    check_context_files,
    context_max_bytes,
    save_run_attachments,
    uploaded_artifacts,
)
from app.services.runs.lifecycle import RunConflictError, create_run, get_event_seqs
from app.services.sessions.service import (
    effective_session_model,
    ensure_session_idle,
    get_usable_agent,
    get_visible_session,
    session_model_conflict,
    validate_session_model,
)
from app.services.skills.bindings import snapshot_run_skills
from app.services.tools.user_tools import snapshot_run_tools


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
    agent_id: int,
    session_id: str,
    body: SessionAttachmentCheckIn,
    owner_id: int,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> dict:
    session = await get_visible_session(db, agent_id, session_id, owner_id)
    agent = await get_usable_agent(db, agent_id, owner_id)
    context_ids = set(body.context_artifact_ids)
    if len(context_ids) != len(body.context_artifact_ids) or not context_ids <= set(body.artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="上下文文件须属于消息附件且不可重复")
    model = await validate_session_model(db, agent, await effective_session_model(db, session, agent))
    items = await uploaded_artifacts(db, owner_id, body.artifact_ids)
    size = await check_context_files(items, context_ids, model, settings=artifact_settings)
    return {
        "valid": True,
        "context_bytes": size,
        "max_context_bytes": context_max_bytes(artifact_settings),
    }


async def create_session_run(
    agent_id: int,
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
) -> AgentRun:
    """无全局排他锁地完成附件 I/O 预检与乐观 CAS 提交建 Run。"""
    owner_id = actor.id
    session = await get_visible_session(db, agent_id, session_id, owner_id)
    context_ids = set(body.context_artifact_ids)
    if len(context_ids) != len(body.context_artifact_ids) or not context_ids <= set(body.artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="模型上下文附件必须是未重复的消息附件")
    existing = await matching_retry(db, owner_id, session_id, body)
    if existing is not None:
        return existing
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or not await can_use_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if session.archived or agent.is_deleted != 0 or not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="会话或智能体不可用")
    await ensure_session_idle(db, session)
    if body.expected_session_version is not None and session.version != body.expected_session_version:
        raise session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)
    model_id = await effective_session_model(db, session, agent)
    if body.model_id is not None and body.model_id != model_id:
        raise session_model_conflict(SessionModelReason.SELECTION, "会话模型已变化，请刷新后重试", version=session.version)
    model = await validate_session_model(db, agent, model_id)
    # 先在无写锁阶段完成附件读取与提取预检，严禁在持有数据库行锁期间做外部 I/O
    artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, model, settings=artifact_settings)

    thread_id = session.thread_id
    options = dict(
        agent_id=agent_id,
        session_id=session_id,
        thread_id=thread_id,
        model_id=model.id,
        input_text=body.input_text,
        request_key=body.request_key,
        require_mcp_approval=body.require_mcp_approval,
        agent_config_version=agent.version,
        agent_system_prompt=agent.system_prompt,
        prompt_version=agent.prompt_version,
        agent_temperature=agent.temperature,
        agent_max_output_tokens=agent.max_output_tokens,
        agent_thinking_mode=agent.thinking_mode,
        agent_builtin_capabilities=list(agent.builtin_capabilities or []),
        model_timeout_seconds=agent.model_timeout_seconds,
        tool_timeout_seconds=agent.tool_timeout_seconds,
        max_model_calls=agent.max_model_calls,
        max_tool_calls=agent.max_tool_calls,
        max_total_tokens=agent.max_total_tokens,
    )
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
            .values(version=AgentSession.version + 1, thread_id=thread_id, model_id=model.id)
            .execution_options(synchronize_session=False),
        )
        if claim.rowcount != 1:
            raise RunConflictError("会话已变化")
        run = await create_run(db, owner_id, **options, run_settings=run_settings)
        run.ag_ui_run_id = protocol_run_id
        if protocol_user_message_id is not None:
            user_message = await db.scalar(
                select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER)
            )
            if user_message is not None:
                user_message.ag_ui_message_id = protocol_user_message_id
        await snapshot_run_skills(db, run.id, agent_id, owner_id, extra_skill_ids=body.skill_ids)
        await snapshot_run_tools(db, run.id, agent_id, owner_id, settings=mcp_settings)
        if artifacts:
            await save_run_attachments(db, run.id, artifacts, context_ids)
        if commit:
            await db.commit()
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
    agent_id: int,
    session_id: str,
    owner_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
) -> SessionRunPageOut:
    await get_visible_session(db, agent_id, session_id, owner_id)
    conditions = (AgentRun.owner_id == owner_id, AgentRun.agent_id == agent_id, AgentRun.session_id == session_id)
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
