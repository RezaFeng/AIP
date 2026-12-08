import asyncio
import json
import time
from uuid import uuid4

from ag_ui.encoder import EventEncoder
from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunEventType, RunState, SessionModelReason, SessionSubmissionReason
from app.core.security import utc_now
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin, AuthSession
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.schemas.agent_session import SessionMessageOut, SessionRunCreateIn
from app.schemas.run import RunOut
from app.services.agents.access import can_access_run_agent, can_use_agent
from app.services.artifacts.attachment_text import CONTEXT_MEDIA_TYPES
from app.services.artifacts.message_attachments import (
    IMAGE_CONTEXT_MEDIA_TYPES,
    build_attachment_context,
    context_max_bytes,
    load_message_artifacts,
    load_message_attachments,
)
from app.services.knowledge.service import snapshot_run_knowledge
from app.services.runtime.ag_ui_projection import EVENT_ADAPTER, load_projection, replay_live_deltas_into_projection
from app.services.runtime.calls import load_run_calls
from app.services.runtime.event_stream import LiveStreamSubscription, run_stream_key
from app.services.runtime.manager import (
    TERMINAL_STATES,
    RunConflictError,
    RunNotFoundError,
    create_run,
    get_event_seq,
    get_owned_run,
    replay_events,
)
from app.services.runtime.presentation import load_run_presentation
from app.services.sessions.models import effective_session_model, session_model_conflict, validate_session_model
from app.services.skills.package_runtime import snapshot_run_skills
from app.services.tools.user_tools import snapshot_run_tools
from app.services.workspace.handoff import can_read_workspace_sources, workspace_run_visible


async def get_usable_agent(db: AsyncSession, agent_id: int, owner_id: int) -> AgentConfig:
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or not await can_use_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def get_visible_session(db: AsyncSession, agent_id: int, session_id: str, owner_id: int) -> AgentSession:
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
    active = await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session.id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
    if active is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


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
            detail=f"附件正文无法读取或超过 {limit_bytes / (1024 * 1024):g} MiB，请拆分文档或改用知识库",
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
        await check_context_files(artifacts, context_ids, model, settings=artifact_settings)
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


async def get_authorized_run(db: AsyncSession, run_id: str, owner_id: int) -> AgentRun:
    try:
        run = await get_owned_run(db, run_id, owner_id)
    except RunNotFoundError:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在") from None
    if not await can_access_run_agent(db, run.agent_id, owner_id) or not await can_read_workspace_sources(db, run):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    return run


async def build_run_stream(
    run_id: str,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    after: int = 0,
    last_event_id: str | None = None,
    stop_at_interrupt: bool = False,
    redis_enabled: bool = False,
) -> StreamingResponse:
    run = await get_authorized_run(db, run_id, actor.id)
    if last_event_id is not None:
        prefix, separator, value = last_event_id.rpartition(":")
        if separator != ":" or prefix != run_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        after = max(after, int(value))
    projection, initial_frames = await load_projection(db, run)
    live_seen: dict[tuple[int, str], int] = {}
    live_tail_id = "0-0"
    if run.state == RunState.RUNNING:
        live_frames, live_seen, live_tail_id = await replay_live_deltas_into_projection(
            projection,
            run.id,
            redis_enabled=redis_enabled,
        )
        initial_frames.extend(live_frames)
    if after > projection.sequence:
        raise CustomException(status_code=400, custom_code=10006, detail="AG-UI 游标超过当前运行事件数")
    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    owner_id = actor.id

    async def authorized_run():
        await db.rollback()
        user = await db.get(Admin, owner_id)
        session = await db.get(AuthSession, session_id)
        if (
            user is None
            or user.status != 1
            or user.is_deleted != 0
            or user.token_version != token_version
            or time.time() >= token_expires_at
            or session is None
            or session.admin_id != owner_id
            or session.revoked_at is not None
            or session.expires_at <= utc_now()
        ):
            return None
        current = await get_owned_run(db, run_id, owner_id)
        if await can_access_run_agent(db, current.agent_id, owner_id) and await can_read_workspace_sources(db, current):
            return current
        return None

    async def event_stream():
        encoder = EventEncoder()
        cursor = projection.source_sequence
        pending_frames = initial_frames
        seen_live = dict(live_seen)
        live_deltas: list[dict] = []
        last_activity = last_heartbeat = last_pg_poll_at = time.monotonic()
        last_auth_at = 0.0
        need_pg_sync = True
        current_run = run
        current_run_state = run.state
        current_publish_answer_artifact = bool(run.publish_answer_artifact)
        async with LiveStreamSubscription({run_stream_key(run_id): live_tail_id}, redis_enabled=redis_enabled) as subscription:
            while not await request.is_disconnected():
                outgoing: list[tuple[str, dict]] = []
                had_activity = False
                if pending_frames:
                    outgoing.extend(("protocol", frame) for frame in pending_frames if frame["sequence"] > after)
                    pending_frames = []

                if live_deltas:
                    deferred: list[dict] = []
                    for entry in live_deltas:
                        anchor = int(entry.get("anchor_seq", -1))
                        if anchor > cursor:
                            need_pg_sync = True
                            deferred.append(entry)
                            continue
                        if anchor < cursor:
                            continue
                        msg_key = entry.get("message_key")
                        chunk_index = int(entry.get("chunk_index", -1))
                        if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
                            continue
                        seen_key = (anchor, msg_key)
                        expected = seen_live.get(seen_key, 0)
                        if chunk_index < expected:
                            continue
                        frames = projection.feed_live_delta(entry)
                        seen_live[seen_key] = chunk_index + 1
                        if frames:
                            had_activity = True
                            outgoing.extend(("protocol", frame) for frame in frames if frame["sequence"] > after)
                    live_deltas = deferred

                if need_pg_sync or time.monotonic() - last_auth_at >= 2.0:
                    checked = await authorized_run()
                    if checked is None:
                        break
                    current_run = checked
                    current_run_state = checked.state
                    current_publish_answer_artifact = bool(checked.publish_answer_artifact)
                    last_auth_at = time.monotonic()
                    if not need_pg_sync:
                        await db.rollback()

                if need_pg_sync:
                    latest_seq = await get_event_seq(db, run_id)
                    while True:
                        events = await replay_events(db, run_id, owner_id, after=cursor)
                        if events:
                            had_activity = True
                        for event in events:
                            cursor = event.sequence
                            if (
                                not projection.open
                                and not stop_at_interrupt
                                and event.event_type == "state"
                                and event.state == RunState.CANCELLED
                                and not (event.details or {}).get("protocol_run_id")
                            ):
                                outgoing.append(("y-point.run-state", RunOut.from_run(current_run, latest_seq).model_dump(mode="json")))
                            if not projection.open and event.event_type == "artifact_published":
                                outgoing.append(
                                    (
                                        "y-point.resource",
                                        {
                                            "version": 1,
                                            "artifactId": event.artifact_id,
                                        },
                                    )
                                )
                            details = event.details or {}
                            skip_chunks = 0
                            if event.event_type in (RunEventType.TEXT_DELTA, RunEventType.REASONING_DELTA):
                                anchor = details.get("anchor_seq")
                                msg_key = details.get("message_key")
                                if isinstance(anchor, int) and isinstance(msg_key, str) and msg_key:
                                    seen_total = seen_live.get((anchor, msg_key), 0)
                                    chunk_start = int(details.get("chunk_start", 0))
                                    skip_chunks = max(0, seen_total - chunk_start)
                            elif event.event_type in (RunEventType.MODEL_STARTED, RunEventType.MODEL_FINISHED):
                                seen_live = {key: val for key, val in seen_live.items() if key[0] >= cursor}
                            outgoing.extend(("protocol", frame) for frame in projection.feed(event, skip_chunks=skip_chunks) if frame["sequence"] > after)
                        if len(events) < 100:
                            break
                    if live_deltas:
                        remaining: list[dict] = []
                        for entry in live_deltas:
                            anchor = int(entry.get("anchor_seq", -1))
                            if anchor > cursor:
                                remaining.append(entry)
                                continue
                            if anchor < cursor:
                                continue
                            msg_key = entry.get("message_key")
                            chunk_index = int(entry.get("chunk_index", -1))
                            if not isinstance(msg_key, str) or not msg_key or chunk_index < 0:
                                continue
                            seen_key = (anchor, msg_key)
                            expected = live_seen.get(seen_key, 0)
                            if chunk_index < expected:
                                continue
                            frames = projection.feed_live_delta(entry)
                            live_seen[seen_key] = chunk_index + 1
                            if frames:
                                had_activity = True
                                outgoing.extend(("protocol", frame) for frame in frames if frame["sequence"] > after)
                        live_deltas = remaining
                    need_pg_sync = False
                    last_pg_poll_at = time.monotonic()

                for name, data in outgoing:
                    if await request.is_disconnected():
                        return
                    if time.monotonic() - last_auth_at >= 2.0:
                        checked = await authorized_run()
                        if checked is None:
                            return
                        current_run = checked
                        current_run_state = checked.state
                        current_publish_answer_artifact = bool(checked.publish_answer_artifact)
                        last_auth_at = time.monotonic()
                        await db.rollback()
                    if name == "protocol":
                        yield f"id: {run_id}:{data['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(data["event"]))
                        if stop_at_interrupt and data["event"]["type"] in ("RUN_FINISHED", "RUN_ERROR"):
                            return
                    else:
                        yield f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

                if current_run_state in TERMINAL_STATES:
                    latest_seq = await get_event_seq(db, run_id)
                    if cursor >= latest_seq:
                        if current_run_state != RunState.COMPLETED or not current_publish_answer_artifact:
                            break
                        published = await db.scalar(
                            select(Artifact.id).where(Artifact.run_id == run_id, Artifact.publication_key == "final-answer-v1").limit(1)
                        )
                        if published is not None:
                            break
                    else:
                        need_pg_sync = True

                now = time.monotonic()
                if had_activity:
                    last_activity = now
                elif now - last_heartbeat >= 10:
                    last_heartbeat = now
                    yield ": heartbeat\n\n"
                if now - last_activity >= 60:
                    break
                await db.rollback()
                if need_pg_sync:
                    continue
                remaining_heartbeat = max(0.05, 10.0 - (now - last_heartbeat))
                remaining_idle = max(0.05, 60.0 - (now - last_activity))
                stream_items = await subscription.read(timeout=min(1.0, remaining_heartbeat, remaining_idle))
                if not stream_items:
                    if time.monotonic() - last_pg_poll_at >= 2.0:
                        need_pg_sync = True
                    continue
                for _, payload in stream_items:
                    if payload.get("kind") == "delta":
                        live_deltas.append(payload)
                    else:
                        need_pg_sync = True
        await db.rollback()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


async def load_session_message_details(db: AsyncSession, agent_id: int, session_id: str, owner_id: int) -> dict:
    statement = (
        select(AgentRunMessage)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.agent_id == agent_id,
            AgentRun.session_id == session_id,
            AgentRunMessage.owner_id == owner_id,
        )
        .order_by(AgentRunMessage.id)
    )
    messages = (await db.scalars(statement)).all()
    by_message = await load_message_attachments(db, owner_id, [item.id for item in messages])
    by_artifact = await load_message_artifacts(db, owner_id, messages)
    calls = await load_run_calls(db, owner_id, list({item.run_id for item in messages}))
    presentation = await load_run_presentation(db, owner_id, list({item.run_id for item in messages}))
    model_rows = await db.execute(
        select(AgentRun.id, AgentRun.model_id, AgentRun.task_list, ModelCatalog.display_name, ProviderConnection.name)
        .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
        .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(AgentRun.id.in_({item.run_id for item in messages})),
    )
    model_labels = {row.id: row for row in model_rows}
    result = {}
    for item in messages:
        data = SessionMessageOut.model_validate(item).model_dump(mode="json")
        label = model_labels.get(item.run_id)
        data["model_id"] = label.model_id if label else None
        data["model_name"] = label.display_name if label else None
        data["provider_name"] = label.name if label else None
        data["task_list"] = label.task_list if label else None
        data["attachments"] = by_message.get(item.id, [])
        data["artifacts"] = by_artifact.get(item.id, [])
        data["calls"] = [call.model_dump(mode="json") for call in calls.get(item.run_id, [])]
        data.update(presentation.get(item.run_id, {}))
        data.pop("content")
        data.pop("role")
        result[item.ag_ui_message_id or str(item.id)] = data
    return result
