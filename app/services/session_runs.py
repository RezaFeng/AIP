# -*- coding: utf-8 -*-
"""会话 Run 创建、附件检查与幂等重试事务服务。"""

import asyncio
from decimal import Decimal
from uuid import uuid4

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import (
    ArtifactOrigin,
    ArtifactState,
    MessageRole,
    ModelCapability,
    RunState,
    SessionModelReason,
    SessionSubmissionReason,
)
from app.models.admin import Admin
from app.models.agent_config import AgentConfig
from app.models.agent_message_attachment import AgentMessageAttachment
from app.models.agent_run import AgentRun
from app.models.agent_run_message import AgentRunMessage
from app.models.agent_session import AgentSession
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.model_catalog import ModelCatalog
from app.schemas.agent_session import SessionRunCreateIn
from app.services.agent_access import can_use_agent
from app.services.attachment_text import CONTEXT_MEDIA_TYPES
from app.services.knowledge import snapshot_run_knowledge
from app.services.message_attachments import (
    IMAGE_CONTEXT_MEDIA_TYPES,
    build_attachment_context,
    context_max_bytes,
)
from app.services.run_manager import RunConflictError, TERMINAL_STATES, create_run
from app.services.session_models import effective_session_model, session_model_conflict, validate_session_model
from app.services.skill_package_runtime import snapshot_run_skills
from app.services.user_tools import snapshot_run_tools
from app.services.workspace_handoff import workspace_run_visible


def check_cost_pricing(model: ModelCatalog, max_estimated_cost: Decimal | None) -> None:
    """启用估算成本预算时要求当前模型有完整价格。"""
    if max_estimated_cost is not None and (model.input_price is None or model.output_price is None):
        raise CustomException(status_code=409, custom_code=10005, detail="估算成本预算要求模型配置输入和输出价格")


async def get_usable_agent(db: AsyncSession, agent_id: int, owner_id: int) -> AgentConfig:
    """所有者可读历史；指定用户仅在授权有效时使用共享 Agent。"""
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or not await can_use_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def get_visible_session(db: AsyncSession, agent_id: int, session_id: str, owner_id: int) -> AgentSession:
    """校验会话属于当前用户、路径中的 Agent 且未因工作区来源失效而隐藏。"""
    await get_usable_agent(db, agent_id, owner_id)
    session = await db.scalar(
        select(AgentSession).where(
            AgentSession.id == session_id,
            AgentSession.agent_id == agent_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
        ),
    )
    if session is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    if session.workspace_thread_id:
        runs = await db.scalars(select(AgentRun).where(AgentRun.session_id == session.id, AgentRun.owner_id == owner_id))
        for run in runs:
            if not await workspace_run_visible(db, run):
                raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    return session


async def matching_retry(db: AsyncSession, owner_id: int, session_id: str, body: SessionRunCreateIn) -> AgentRun | None:
    """按用户提交键核对既有 Run，避免配置编辑影响相同请求的幂等重试。"""
    run = await db.scalar(select(AgentRun).where(AgentRun.owner_id == owner_id, AgentRun.request_key == body.request_key))
    if run is None:
        return None
    message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
    saved_references = (
        (
            await db.scalars(select(AgentMessageAttachment).where(AgentMessageAttachment.message_id == message.id).order_by(AgentMessageAttachment.position))
        ).all()
        if message is not None
        else []
    )
    saved_artifacts = [item.artifact_id for item in saved_references]
    saved_context = {item.artifact_id for item in saved_references if item.included_in_context}
    if (
        run.session_id != session_id
        or body.model_id is not None
        and run.model_id != body.model_id
        or message is None
        or message.content != body.input_text
        or run.publish_answer_artifact != body.publish_answer_artifact
        or run.require_mcp_approval != body.require_mcp_approval
        or saved_artifacts != body.artifact_ids
        or saved_context != set(body.context_artifact_ids)
    ):
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="同一提交键的会话、模型、输入、附件或产物设置不一致",
            data={
                "reason": SessionSubmissionReason.REQUEST_CONFLICT,
            },
        )
    return run


async def uploaded_artifacts(db: AsyncSession, owner_id: int, artifact_ids: list[str]) -> list[Artifact]:
    """提交前检查全部上传附件，避免混入其他用户或已失效文件。"""
    if len(set(artifact_ids)) != len(artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="附件 ID 不能重复")
    if not artifact_ids:
        return []
    items = (
        await db.scalars(
            select(Artifact)
            .where(
                Artifact.id.in_(artifact_ids),
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.run_id.is_(None),
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                (Artifact.expires_at.is_(None) | (Artifact.expires_at > shanghai_now(naive=True))),
            )
            .with_for_update(),
        )
    ).all()
    by_id = {item.id: item for item in items}
    if len(by_id) != len(artifact_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="附件不存在或已失效")
    return [by_id[item_id] for item_id in artifact_ids]


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    """切换、归档或删除前拒绝仍有未结束 Run 的会话。"""
    active = await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session.id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
    if active is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


async def save_run_attachments(db: AsyncSession, run_id: str, artifacts: list[Artifact], context_ids: set[str]) -> None:
    """按提交顺序保存用户消息的已授权附件。"""
    message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.USER))
    db.add_all(
        [
            AgentMessageAttachment(
                message_id=message_id,
                artifact_id=item.id,
                position=position,
                filename=item.filename,
                media_type=item.media_type,
                byte_size=item.byte_size,
                included_in_context=item.id in context_ids,
            )
            for position, item in enumerate(artifacts)
        ],
    )


async def check_context_files(artifacts: list[Artifact], context_ids: set[str], model: ModelCatalog) -> int:
    """在提交前复用完整文本提取预算；图片能力与格式分别核对。"""
    context = [item for item in artifacts if item.id in context_ids]
    images = [item for item in context if item.media_type in IMAGE_CONTEXT_MEDIA_TYPES]
    if any(item.media_type not in CONTEXT_MEDIA_TYPES | IMAGE_CONTEXT_MEDIA_TYPES for item in context):
        raise CustomException(status_code=400, custom_code=10006, detail="附件格式不能进入模型上下文")
    if images and ModelCapability.VISION not in (model.verified_capabilities or []):
        raise CustomException(status_code=409, custom_code=10005, detail="当前模型未验证视觉能力，请切换模型或取消图片上下文")
    if len(images) > 2:
        raise CustomException(status_code=400, custom_code=10006, detail="单轮最多读取两张图片")
    if sum(item.byte_size for item in context if item.media_type in {"text/plain", "text/markdown"}) > context_max_bytes():
        raise CustomException(status_code=413, custom_code=10005, detail=f"文本上下文附件超过 {context_max_bytes() / (1024 * 1024):g} MiB 限制")
    try:
        text = await asyncio.wait_for(build_attachment_context([item for item in context if item.media_type in CONTEXT_MEDIA_TYPES]), timeout=10)
    except (ValueError, TimeoutError) as exc:
        raise CustomException(
            status_code=400,
            custom_code=10006,
            detail=f"附件正文无法读取或超过 {context_max_bytes() / (1024 * 1024):g} MiB，请拆分文档或改用知识库",
        ) from exc
    return len((text or "").encode())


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
) -> AgentRun:
    """同事务保存 AG-UI 提交的配置快照、用户消息、Run 和调度意图。"""
    owner_id = actor.id
    session = await get_visible_session(db, agent_id, session_id, owner_id)
    context_ids = set(body.context_artifact_ids)
    if len(context_ids) != len(body.context_artifact_ids) or not context_ids <= set(body.artifact_ids):
        raise CustomException(status_code=400, custom_code=10006, detail="模型上下文附件必须是未重复的消息附件")
    existing = await matching_retry(db, owner_id, session_id, body)
    if existing is not None:
        return existing
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id).with_for_update().execution_options(populate_existing=True))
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
    check_cost_pricing(model, agent.max_estimated_cost)
    previous_model_id = await db.scalar(
        select(AgentRun.model_id)
        .where(
            AgentRun.session_id == session_id,
            AgentRun.owner_id == owner_id,
            AgentRun.thread_id == session.thread_id,
            AgentRun.state == RunState.COMPLETED,
        )
        .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(1),
    )
    prior_runs = (
        (
            await db.scalars(select(AgentRun).where(AgentRun.session_id == session_id, AgentRun.owner_id == owner_id, AgentRun.thread_id == session.thread_id))
        ).all()
        if previous_model_id is None
        else []
    )
    reset_thread = bool(prior_runs) and all(item.state in TERMINAL_STATES and item.tool_call_count == 0 for item in prior_runs)
    thread_id = str(uuid4()) if reset_thread else session.thread_id
    artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, model)
    options = dict(
        agent_id=agent_id,
        session_id=session_id,
        thread_id=thread_id,
        model_id=model.id,
        input_text=body.input_text,
        request_key=body.request_key,
        publish_answer_artifact=body.publish_answer_artifact,
        require_mcp_approval=body.require_mcp_approval,
        agent_config_version=agent.version,
        agent_system_prompt=agent.system_prompt,
        prompt_version=agent.prompt_version,
        agent_temperature=agent.temperature,
        agent_max_output_tokens=agent.max_output_tokens,
        agent_thinking_mode=agent.thinking_mode,
        agent_knowledge_mode=agent.knowledge_mode,
        agent_builtin_capabilities=list(agent.builtin_capabilities or []),
        model_timeout_seconds=agent.model_timeout_seconds,
        tool_timeout_seconds=agent.tool_timeout_seconds,
        max_model_calls=agent.max_model_calls,
        max_tool_calls=agent.max_tool_calls,
        max_total_tokens=agent.max_total_tokens,
        max_estimated_cost=agent.max_estimated_cost,
        cost_pricing=(model.input_price, model.output_price, model.price_currency) if agent.max_estimated_cost is not None else None,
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
        run = await create_run(db, owner_id, **options)
        run.ag_ui_run_id = protocol_run_id
        if protocol_user_message_id is not None:
            user_message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
            user_message.ag_ui_message_id = protocol_user_message_id
        await snapshot_run_skills(db, run.id, agent_id, owner_id, extra_skill_ids=body.skill_ids)
        await snapshot_run_tools(db, run.id, agent_id, owner_id)
        await snapshot_run_knowledge(db, run.id, agent_id, owner_id)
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
        current_version = await db.scalar(select(AgentSession.version).where(AgentSession.id == session_id, AgentSession.owner_id == owner_id))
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
