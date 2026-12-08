import asyncio

from ag_ui.core import AgentCapabilities, RunAgentInput
from fastapi import Request
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.mcp import SessionApprovalScope
from app.core.enums.model import ModelCapability
from app.core.enums.run import AgUiConflictReason, InterruptState, RunState, SessionModelReason, SessionSubmissionReason
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession
from app.schemas.agent_session import SessionAttachmentCheckIn, SessionRunCreateIn
from app.services.agents.access import can_use_agent
from app.services.artifacts.attachment_text import CONTEXT_MEDIA_TYPES
from app.services.artifacts.message_attachments import IMAGE_CONTEXT_MEDIA_TYPES, build_attachment_context, context_max_bytes
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import RunConflictError, create_run, get_event_seq
from app.services.runs.streaming.ag_ui import load_projection
from app.services.runs.streaming.bus import notify_run_event
from app.services.runs.streaming.sse import build_run_stream, get_authorized_run
from app.services.sessions.history import protocol_conflict, public_history, public_message_id_exists
from app.services.sessions.lifecycle import ensure_session_idle, get_usable_agent, get_visible_session
from app.services.sessions.model_policy import effective_session_model, session_model_conflict, validate_session_model
from app.services.skills.package_runtime import snapshot_run_skills
from app.services.tools.user_tools import snapshot_run_tools


async def matching_retry(db: AsyncSession, owner_id: int, session_id: str, body: SessionRunCreateIn) -> AgentRun | None:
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


async def save_run_attachments(db: AsyncSession, run_id: str, artifacts: list[Artifact], context_ids: set[str]) -> None:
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


async def check_context_files(
    artifacts: list[Artifact],
    context_ids: set[str],
    model: ModelCatalog,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> int:
    context = [item for item in artifacts if item.id in context_ids]
    images = [item for item in context if item.media_type in IMAGE_CONTEXT_MEDIA_TYPES]
    if any(item.media_type not in CONTEXT_MEDIA_TYPES | IMAGE_CONTEXT_MEDIA_TYPES for item in context):
        raise CustomException(status_code=400, custom_code=10006, detail="附件格式不能进入模型上下文")
    if images and ModelCapability.VISION not in (model.verified_capabilities or []):
        raise CustomException(status_code=409, custom_code=10005, detail="当前模型未验证视觉能力，请切换模型或取消图片上下文")
    if len(images) > 2:
        raise CustomException(status_code=400, custom_code=10006, detail="单轮最多读取两张图片")
    limit_bytes = context_max_bytes(settings)
    if sum(item.byte_size for item in context if item.media_type in {"text/plain", "text/markdown"}) > limit_bytes:
        raise CustomException(status_code=413, custom_code=10005, detail=f"文本上下文附件超过 {limit_bytes / (1024 * 1024):g} MiB 限制")
    try:
        text = await asyncio.wait_for(
            build_attachment_context([item for item in context if item.media_type in CONTEXT_MEDIA_TYPES], settings=settings),
            timeout=10,
        )
    except (ValueError, TimeoutError) as exc:
        raise CustomException(
            status_code=400,
            custom_code=10006,
            detail=f"附件正文无法读取或超过 {limit_bytes / (1024 * 1024):g} MiB，请拆分文档后重试",
        ) from exc
    return len((text or "").encode())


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
    thread_id = session.thread_id
    artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
    if artifacts:
        await check_context_files(artifacts, context_ids, model, settings=artifact_settings)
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
            user_message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
            user_message.ag_ui_message_id = protocol_user_message_id
        await snapshot_run_skills(db, run.id, agent_id, owner_id, extra_skill_ids=body.skill_ids, settings=mcp_settings)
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


async def ag_ui_capabilities(db: AsyncSession, agent_id: int, owner_id: int) -> dict:
    if not await can_use_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    data = AgentCapabilities.model_validate(
        {
            "protocolVersion": "1.0",
            "humanInTheLoop": {
                "supported": True,
                "approvals": True,
                "interrupts": True,
                "approveWithEdits": False,
            },
            "transport": {
                "streaming": True,
                "websocket": False,
                "resumable": False,
            },
            "reasoning": {
                "supported": True,
                "streaming": True,
                "encrypted": False,
            },
            "tools": {
                "supported": True,
                "parallelCalls": True,
                "clientProvided": False,
            },
            "custom": {
                "yPoint": {
                    "version": 1,
                    "history": "server-public-history-exact-match",
                    "historyModes": ["server-public-history-exact-match", "server-authoritative-version-check"],
                    "versionCheck": {
                        "field": "forwardedProps.expected_session_version",
                        "messages": "last-user-message",
                        "nullUsesLegacy": True,
                        "resume": False,
                    },
                    "tools": "server-authorized-display-only",
                    "recovery": "durable-snapshot-and-wire-cursor",
                    "approvalScopes": list(SessionApprovalScope),
                    "clientTools": False,
                    "clientState": False,
                    "clientContext": False,
                },
            },
        },
    )
    return data.model_dump(mode="json", by_alias=True, exclude_none=True)


async def submit_ag_ui_input(
    agent_id: int,
    body: RunAgentInput,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> StreamingResponse:
    if body.protocol_version not in (None, "1.0"):
        raise protocol_conflict("当前只支持 AG-UI 1.0")
    if not 1 <= len(body.run_id) <= 96 or body.parent_run_id or body.tools or body.context or body.state not in (None, {}):
        raise protocol_conflict("当前入口不接受子运行、客户端工具、上下文或非空状态")
    session = await get_visible_session(db, agent_id, body.thread_id, actor.id)
    if session.workspace_thread_id and not body.resume:
        raise protocol_conflict("请从所属工作区主对话提交新轮次")
    if body.resume:
        return await resume_ag_ui_interrupt(
            agent_id,
            body,
            request,
            actor,
            db,
            mcp_settings=mcp_settings,
            redis_enabled=redis_enabled,
        )
    if not body.messages or body.messages[-1].role != MessageRole.USER or not isinstance(body.messages[-1].content, str):
        raise protocol_conflict("消息必须以一条纯文本用户消息结尾")
    request_key = f"ag-ui:{body.run_id}"
    existing = await db.scalar(select(AgentRun).where(AgentRun.owner_id == actor.id, AgentRun.request_key == request_key))
    if existing is not None and (existing.session_id != body.thread_id or existing.agent_id != agent_id):
        raise protocol_conflict("runId 已用于另一会话", reason=SessionSubmissionReason.REQUEST_CONFLICT)
    props = body.forwarded_props or {}
    if not isinstance(props, dict) or set(props) - {
        "model_id",
        "expected_session_version",
        "artifact_ids",
        "context_artifact_ids",
        "require_mcp_approval",
        "skill_ids",
    }:
        raise protocol_conflict("forwardedProps 仅接受预期模型、会话版本、附件、临时技能和 MCP 审批收紧选项")
    try:
        draft = SessionRunCreateIn(input_text=body.messages[-1].content, request_key=request_key, **props)
    except ValidationError:
        raise protocol_conflict("会话输入或附件选项无效") from None
    message_id = body.messages[-1].id
    if not 1 <= len(message_id) <= 128:
        raise protocol_conflict("用户消息 ID 为空或过长", reason=AgUiConflictReason.MESSAGE_ID_CONFLICT)
    if draft.expected_session_version is None:
        retry_user = None
        if existing is not None:
            retry_user = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == existing.id, AgentRunMessage.role == MessageRole.USER))
        expected = await public_history(db, body.thread_id, actor.id, through_message_id=retry_user.id - 1 if retry_user else None)
        supplied = [message.model_dump(mode="json", by_alias=True, exclude_none=True) for message in body.messages[:-1]]
        if supplied != expected:
            raise protocol_conflict("消息历史与服务器公开历史不一致，请读取 threads 快照后重试", reason=AgUiConflictReason.HISTORY_MISMATCH)
        duplicate_id = message_id in {message["id"] for message in expected}
    else:
        duplicate_id = False if existing is not None else await public_message_id_exists(db, body.thread_id, actor.id, message_id)
    if duplicate_id:
        raise protocol_conflict("用户消息 ID 与历史重复", reason=AgUiConflictReason.MESSAGE_ID_CONFLICT)
    if existing is not None:
        user_message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == existing.id, AgentRunMessage.role == MessageRole.USER))
        if user_message.ag_ui_message_id != body.messages[-1].id:
            raise protocol_conflict("幂等重试的用户消息 ID 已变化", reason=SessionSubmissionReason.REQUEST_CONFLICT)
    run = await create_session_run(
        agent_id,
        body.thread_id,
        draft,
        actor,
        db,
        commit=True,
        protocol_run_id=body.run_id,
        protocol_user_message_id=body.messages[-1].id,
        artifact_settings=artifact_settings,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
    )
    business_run_id = run.id
    response = await build_run_stream(
        business_run_id,
        request,
        actor,
        db,
        stop_at_interrupt=True,
        redis_enabled=redis_enabled,
    )
    response.headers["X-Y-Point-Run-ID"] = business_run_id
    response.headers["X-Y-Point-After"] = "0"
    return response


async def resume_ag_ui_interrupt(
    agent_id: int,
    body: RunAgentInput,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    mcp_settings: McpSettings | None = None,
    redis_enabled: bool = False,
) -> StreamingResponse:
    if len(body.resume) != 1 or body.forwarded_props:
        raise protocol_conflict("审批恢复仅接受一条 resume，且不接受 forwardedProps")
    entry = body.resume[0]
    interrupt = await db.get(RunInterrupt, entry.interrupt_id)
    if interrupt is None or interrupt.owner_id != actor.id:
        raise CustomException(status_code=404, custom_code=10002, detail="中断不存在")
    run = await get_authorized_run(db, interrupt.run_id, actor.id)
    if run.agent_id != agent_id or run.session_id != body.thread_id:
        raise protocol_conflict("中断不属于当前会话")
    supplied = [message.model_dump(mode="json", by_alias=True, exclude_none=True) for message in body.messages]
    resume_user = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
    pause_events = (
        await db.scalars(
            select(AgentRunEvent).where(AgentRunEvent.run_id == run.id, AgentRunEvent.state == RunState.INTERRUPTED).order_by(AgentRunEvent.sequence),
        )
    ).all()
    pause_event = next((event for event in pause_events if (event.details or {}).get("interrupt_id") == interrupt.id), None)
    if pause_event is None:
        raise protocol_conflict("中断缺少对应的公开事件")
    if supplied != await public_history(
        db,
        body.thread_id,
        actor.id,
        through_message_id=resume_user.id,
        event_through=(run.id, pause_event.sequence),
    ):
        raise protocol_conflict("恢复历史与服务器公开历史不一致", reason=AgUiConflictReason.HISTORY_MISMATCH)
    payload = entry.payload or {}
    if not isinstance(payload, dict) or set(payload) - {"decision", "decisions", "scope", "answer"}:
        raise protocol_conflict("中断 payload 只接受 decision、逐项 decisions、answer 与会话 scope")
    decision = "reject" if entry.status == "cancelled" else payload.get("decision")
    if decision not in ("approve", "reject", "reject_continue", "stop", "resolve", "answer"):
        raise protocol_conflict("恢复时必须明确中断决定")
    try:
        scope = SessionApprovalScope(payload.get("scope", SessionApprovalScope.ONCE))
    except (ValueError, TypeError):
        raise protocol_conflict("无效的会话放行范围") from None
    _, frames = await load_projection(db, run)
    if (
        body.run_id == run.ag_ui_run_id
        or any(frame["event"]["type"] == "RUN_STARTED" and frame["event"]["runId"] == body.run_id for frame in frames)
        and interrupt.ag_ui_run_id != body.run_id
    ):
        raise protocol_conflict("恢复必须使用新的 runId")
    cursor = next(
        (
            frame["sequence"]
            for frame in frames
            if frame["event"]["type"] == "RUN_FINISHED"
            and frame["event"].get("outcome", {}).get("type") == "interrupt"
            and frame["event"]["outcome"]["interrupts"][0]["id"] == interrupt.id
        ),
        None,
    )
    if cursor is None:
        raise protocol_conflict("运行中断尚未持久化")
    pending = interrupt.state == InterruptState.PENDING
    if pending or interrupt.ag_ui_run_id == body.run_id:
        try:
            await resolve_interrupt(
                db,
                run.id,
                actor.id,
                decision,
                expected_interrupt_id=interrupt.id,
                decisions=payload.get("decisions"),
                answer=payload.get("answer"),
                scope=scope,
                settings=mcp_settings,
            )
        except (RunConflictError, ValueError):
            raise protocol_conflict("中断已变化或提交参数无效，请刷新后重试") from None
        interrupt.ag_ui_run_id = body.run_id
        latest_seq = await get_event_seq(db, run.id)
        if pending and run.state == "cancelled":
            state_event = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == run.id, AgentRunEvent.sequence == latest_seq))
            state_event.details = {
                "protocol_run_id": body.run_id,
            }
        await db.commit()
        await notify_run_event(run.id, latest_seq, redis_enabled=redis_enabled)
    else:
        raise protocol_conflict("审批已由另一请求决定")
    business_run_id = run.id
    response = await build_run_stream(
        business_run_id,
        request,
        actor,
        db,
        after=cursor,
        stop_at_interrupt=True,
        redis_enabled=redis_enabled,
    )
    response.headers["X-Y-Point-Run-ID"] = business_run_id
    response.headers["X-Y-Point-After"] = str(cursor)
    return response
