from decimal import Decimal

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import SessionModelReason, SessionSubmissionReason
from app.core.enums.tool import BuiltinCapability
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
from app.services.sessions.delegation import LEAD_CONVERSATION_PROMPT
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
    items = await uploaded_artifacts(db, owner_id, body.artifact_ids)
    size = await check_context_files(items, context_ids, model, settings=artifact_settings)
    return {
        "valid": True,
        "context_bytes": size,
        "max_context_bytes": context_max_bytes(artifact_settings),
    }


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
) -> AgentRun:
    """无全局排他锁地完成附件 I/O 预检与乐观 CAS 提交建 Run（统一支持通用对话与指定 Agent 对话）。"""
    owner_id = actor.id
    session = await get_visible_session(db, session_id, owner_id)
    context_ids = set(body.context_artifact_ids)
    existing = await matching_retry(db, owner_id, session_id, body)
    if existing is not None:
        return existing

    agent: AgentConfig | None = None
    if session.agent_id is not None:
        agent = await db.get(AgentConfig, session.agent_id)
        if agent is None or not await can_use_agent(db, session.agent_id, owner_id):
            raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
        if agent.is_deleted != 0 or not agent.enabled:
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

    # 先在无写锁阶段完成附件读取与提取预检，严禁在持有数据库行锁期间做外部 I/O
    artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, model, settings=artifact_settings)

    thread_id = session.thread_id
    if agent is not None:
        options = dict(
            agent_id=agent.id,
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
    else:
        options = dict(
            agent_id=None,
            session_id=session_id,
            thread_id=thread_id,
            model_id=model.id,
            input_text=body.input_text,
            request_key=body.request_key,
            require_mcp_approval=body.require_mcp_approval,
            agent_config_version=None,
            agent_system_prompt=LEAD_CONVERSATION_PROMPT,
            prompt_version=None,
            agent_temperature=Decimal("0.70"),
            agent_max_output_tokens=active_run.agent_default_max_output_tokens,
            agent_thinking_mode=ModelThinkingMode.AUTO,
            agent_builtin_capabilities=[
                BuiltinCapability.CODE_EXECUTION.value,
                BuiltinCapability.SUBAGENT_DELEGATION.value,
            ],
            model_timeout_seconds=active_run.agent_default_model_timeout_seconds,
            tool_timeout_seconds=active_run.agent_default_tool_timeout_seconds,
            max_model_calls=48,
            max_tool_calls=64,
            max_total_tokens=None,
        )

    session_updates: dict = {"version": AgentSession.version + 1, "thread_id": thread_id, "model_id": model.id}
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
        if agent is not None:
            await snapshot_run_skills(db, run.id, agent.id, owner_id, extra_skill_ids=body.skill_ids)
            await snapshot_run_tools(db, run.id, agent.id, owner_id, settings=mcp_settings)
        elif body.skill_ids:
            await snapshot_run_skills(db, run.id, None, owner_id, extra_skill_ids=body.skill_ids)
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
