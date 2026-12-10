from uuid import UUID

from ag_ui.core import AgentCapabilities, RunAgentInput
from fastapi import Request
from typing import Any

from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sqlalchemy import String, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.run import AgUiConflictReason, InterruptKind, InterruptState, RunState, SessionSubmissionReason
from app.core.enums.tool import SessionApprovalScope
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog
from app.models.run import (
    AgentRun,
    AgentRunEvent,
    AgentRunEventSequence,
    AgentRunMessage,
    AgentRunPublicHistory,
    RunInterrupt,
)
from app.models.session import AgentSession
from app.schemas.agent_session import (
    SessionApprovalPolicyOut,
    SessionMessageOut,
    SessionMessagesPageOut,
    SessionRunCreateIn,
    SessionRunSubmitIn,
    SubagentRunSummaryOut,
)
from app.schemas.run import RunOut
from app.services.artifacts.context import load_message_artifacts, load_message_attachments
from app.services.providers.availability import load_primary_endpoints_batch
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunConflictError,
    drain_run_notifications,
    get_event_seq,
)
from app.services.runs.queries import load_run_calls, load_run_presentation
from app.services.runs.streaming.ag_ui import (
    PUBLIC_HISTORY_PROJECTION_VERSION,
    cache_public_history_messages,
    load_projection,
    projection_messages,
)
from app.services.runs.streaming.bus import notify_run_event
from app.services.runs.streaming.sse import build_run_stream, get_authorized_run
from app.services.sessions.execution import create_session_run
from app.services.sessions.service import get_visible_session
from app.services.tools.approval import session_policy_output


def protocol_conflict(detail: str, *, reason: str = AgUiConflictReason.PROTOCOL_INPUT) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail, data={"reason": reason})


async def inherited_messages(db: AsyncSession, session_id: str, owner_id: int) -> list[dict]:
    messages = await db.scalar(
        select(AgentSession.branch_messages).where(
            AgentSession.id == session_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
        )
    )
    return list(messages or [])


async def public_history(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    through_message_id: int | None = None,
    event_through: tuple[str, int] | None = None,
    prefix: list[dict] | None = None,
) -> list[dict]:
    """仅投影会话的顶层主运行公开历史，确保子代理内部提示不污染主对话消息流。"""
    history = list(prefix) if prefix is not None else await inherited_messages(db, session_id, owner_id)
    query = (
        select(AgentRunMessage, AgentRun, AgentRunEventSequence.latest_seq, AgentRunPublicHistory)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .outerjoin(AgentRunEventSequence, AgentRunEventSequence.run_id == AgentRun.id)
        .outerjoin(AgentRunPublicHistory, AgentRunPublicHistory.run_id == AgentRun.id)
        .where(
            AgentRun.session_id == session_id,
            AgentRun.owner_id == owner_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
            AgentRunMessage.owner_id == owner_id,
            AgentRunMessage.role == MessageRole.USER,
        )
        .order_by(AgentRunMessage.id)
    )
    if through_message_id is not None:
        query = query.where(AgentRunMessage.id <= through_message_id)
    for user_message, run, latest_seq, cached in (await db.execute(query)).all():
        history.append(
            {
                "id": user_message.ag_ui_message_id or str(user_message.id),
                "role": "user",
                "content": user_message.content,
            }
        )
        run_seq = int(latest_seq) if latest_seq is not None else 0
        through = event_through[1] if event_through and event_through[0] == run.id else run_seq
        if (
            run.state in TERMINAL_STATES
            and cached is not None
            and cached.event_seq == through
            and cached.projection_version == PUBLIC_HISTORY_PROJECTION_VERSION
        ):
            history.extend(cached.messages)
            continue
        _, frames = await load_projection(db, run, through=through)
        messages = projection_messages(frames)
        history.extend(messages)
        if run.state in TERMINAL_STATES and through == run_seq:
            await cache_public_history_messages(db, run, run_seq, messages)
    return history


async def public_message_id_exists(db: AsyncSession, session_id: str, owner_id: int, message_id: str) -> bool:
    query = (
        select(AgentRunMessage.id)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .where(
            AgentRun.session_id == session_id,
            AgentRun.owner_id == owner_id,
            AgentRun.parent_run_id.is_(None),
            func.coalesce(AgentRunMessage.ag_ui_message_id, cast(AgentRunMessage.id, String)) == message_id,
        )
    )
    if await db.scalar(query.limit(1)) is not None:
        return True
    if any(item["id"] == message_id for item in await inherited_messages(db, session_id, owner_id)):
        return True
    try:
        identifier = UUID(message_id)
    except ValueError:
        return False
    if identifier.version != 5 or str(identifier) != message_id:
        return False
    messages = await public_history(db, session_id, owner_id)
    return any(message["id"] == message_id for message in messages)


async def _load_subagents_by_parent(
    db: AsyncSession,
    owner_id: int,
    parent_run_ids: list[str],
) -> dict[str, list[dict]]:
    if not parent_run_ids:
        return {}
    children = list(
        await db.scalars(
            select(AgentRun)
            .where(
                AgentRun.parent_run_id.in_(parent_run_ids),
                AgentRun.owner_id == owner_id,
                AgentRun.is_deleted == 0,
            )
            .order_by(AgentRun.create_time, AgentRun.id)
        )
    )
    if not children:
        return {}
    child_ids = [c.id for c in children]
    agent_ids = sorted({c.agent_id for c in children if c.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        agent_names = {
            row.id: row.name
            for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()
        }
    assistant_msgs = list(
        await db.scalars(
            select(AgentRunMessage).where(
                AgentRunMessage.run_id.in_(child_ids),
                AgentRunMessage.owner_id == owner_id,
                AgentRunMessage.role == MessageRole.ASSISTANT,
                AgentRunMessage.is_deleted == 0,
            )
        )
    )
    answer_by_run = {msg.run_id: msg.content for msg in assistant_msgs}
    artifacts_by_msg = await load_message_artifacts(db, owner_id, assistant_msgs)
    artifacts_by_run = {msg.run_id: artifacts_by_msg.get(msg.id, []) for msg in assistant_msgs}
    calls_by_run = await load_run_calls(db, owner_id, child_ids)
    pres_by_run = await load_run_presentation(db, owner_id, child_ids)
    pending_interrupts: dict[str, str] = {}
    interrupted_ids = [c.id for c in children if c.state == RunState.INTERRUPTED]
    if interrupted_ids:
        for rid, kind in (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(interrupted_ids), RunInterrupt.state == InterruptState.PENDING)
                .order_by(RunInterrupt.id.desc())
            )
        ).all():
            pending_interrupts.setdefault(rid, kind)

    grouped: dict[str, list[dict]] = {}
    for child in children:
        pres = pres_by_run.get(child.id, {})
        summary = SubagentRunSummaryOut(
            id=child.id,
            agent_id=child.agent_id,
            agent_name=agent_names.get(child.agent_id) if child.agent_id is not None else (child.display_name or "临时子代理"),
            display_name=child.display_name,
            state=RunState(child.state),
            failure_code=child.failure_code,
            interrupt_kind=InterruptKind(pending_interrupts[child.id]) if child.id in pending_interrupts else None,
            answer=answer_by_run.get(child.id, ""),
            partial_content=pres.get("partial_content", ""),
            reasoning_content=pres.get("reasoning_content", ""),
            metrics=pres.get("metrics"),
            calls=calls_by_run.get(child.id, []),
            artifacts=artifacts_by_run.get(child.id, []),
            create_time=child.create_time,
            finished_at=child.finished_at,
        )
        assert child.parent_run_id is not None
        grouped.setdefault(child.parent_run_id, []).append(summary.model_dump(mode="json"))
    return grouped


async def load_session_message_details(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    before_message_id: int | None = None,
    limit: int | None = None,
) -> dict:
    statement = (
        select(AgentRunMessage)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.session_id == session_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
            AgentRunMessage.owner_id == owner_id,
        )
    )
    if before_message_id is not None:
        statement = statement.where(AgentRunMessage.id < before_message_id)
    if limit is not None:
        statement = statement.order_by(AgentRunMessage.id.desc()).limit(limit)
        messages = list(reversed((await db.scalars(statement)).all()))
    else:
        messages = list((await db.scalars(statement.order_by(AgentRunMessage.id))).all())
    if not messages:
        return {}
    run_ids = list({item.run_id for item in messages})
    by_message = await load_message_attachments(db, owner_id, [item.id for item in messages])
    by_artifact = await load_message_artifacts(db, owner_id, messages)
    calls = await load_run_calls(db, owner_id, run_ids)
    presentation = await load_run_presentation(db, owner_id, run_ids)
    subagents_by_run = await _load_subagents_by_parent(db, owner_id, run_ids)
    model_rows = (
        await db.execute(
            select(
                AgentRun.id,
                AgentRun.model_id,
                AgentRun.task_list,
                AgentRun.mentioned_agent_ids,
                ModelCatalog.display_name,
            )
            .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
            .where(AgentRun.id.in_(run_ids)),
        )
    ).all()
    model_labels = {row.id: row for row in model_rows}
    primaries = await load_primary_endpoints_batch(
        db,
        [row.model_id for row in model_rows if row.model_id is not None],
        require_enabled=False,
    )
    all_mentioned_ids = sorted(
        {
            int(mid)
            for row in model_labels.values()
            for mid in (row.mentioned_agent_ids or ())
            if isinstance(mid, int) and mid > 0
        }
    )
    mentioned_names: dict[int, str] = {}
    if all_mentioned_ids:
        mentioned_names = {
            row.id: row.name
            for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(all_mentioned_ids)))).all()
        }
    result = {}
    for item in messages:
        data = SessionMessageOut(
            id=str(item.id),
            run_id=item.run_id,
            role=MessageRole(item.role),
            content=item.content,
            created_at=item.create_time,
        ).model_dump(mode="json")
        label = model_labels.get(item.run_id)
        data["model_id"] = label.model_id if label else None
        data["model_name"] = label.display_name if label else None
        data["provider_name"] = (
            primaries[label.model_id][1].name
            if (label and label.model_id is not None and label.model_id in primaries)
            else None
        )
        data["task_list"] = label.task_list if label else None
        data["attachments"] = by_message.get(item.id, [])
        data["artifacts"] = by_artifact.get(item.id, [])
        data["calls"] = [call.model_dump(mode="json") for call in calls.get(item.run_id, [])]
        data["subagents"] = subagents_by_run.get(item.run_id, [])
        if item.role == MessageRole.USER and label and label.mentioned_agent_ids:
            data["mentioned_agents"] = [
                {"id": int(mid), "name": mentioned_names.get(int(mid), f"Agent #{mid}")}
                for mid in label.mentioned_agent_ids
                if isinstance(mid, int) and mid > 0
            ]
        else:
            data["mentioned_agents"] = []
        data.update(presentation.get(item.run_id, {}))
        data.pop("content")
        data.pop("role")
        result[item.ag_ui_message_id or str(item.id)] = data
    return result


async def load_session_messages_page(
    db: AsyncSession,
    session: AgentSession,
    owner_id: int,
    *,
    before: str | None = None,
    limit: int = 50,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionMessagesPageOut:
    """领域原生游标分页消息查询：返回自包含 snake_case 消息列表，支持向前翻页。"""
    before_id: int | None = None
    if before is not None:
        if not before.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_CURSOR", detail="消息游标无效")
        before_id = int(before)

    prefix = await inherited_messages(db, session.id, owner_id) if session.source_run_id else []
    statement = (
        select(AgentRunMessage)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.session_id == session.id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
            AgentRunMessage.owner_id == owner_id,
        )
    )
    if before_id is not None:
        statement = statement.where(AgentRunMessage.id < before_id)
    fetched = list((await db.scalars(statement.order_by(AgentRunMessage.id.desc()).limit(limit + 1))).all())
    has_more_db = len(fetched) > limit
    page_rows = list(reversed(fetched[:limit]))

    details = await load_session_message_details(
        db,
        session.id,
        owner_id,
        before_message_id=before_id,
        limit=limit,
    )
    items: list[SessionMessageOut] = []
    if not has_more_db and before_id is None and prefix:
        for inherited in prefix:
            role_val = inherited.get("role")
            if role_val not in (MessageRole.USER, MessageRole.ASSISTANT):
                continue
            items.append(
                SessionMessageOut(
                    id=str(inherited.get("id") or ""),
                    run_id=None,
                    inherited=True,
                    role=MessageRole(role_val),
                    content=str(inherited.get("content") or ""),
                )
            )
    for row in page_rows:
        key = row.ag_ui_message_id or str(row.id)
        extra = dict(details.get(key) or {})
        extra["id"] = str(row.id)
        extra["run_id"] = row.run_id
        extra["role"] = MessageRole(row.role)
        extra["content"] = row.content
        extra["created_at"] = row.create_time
        items.append(SessionMessageOut.model_validate(extra))

    next_cursor = str(page_rows[0].id) if has_more_db and page_rows else None
    policy = SessionApprovalPolicyOut.model_validate(session_policy_output(session, run_settings=run_settings))
    return SessionMessagesPageOut(
        items=items,
        next_cursor=next_cursor,
        has_more=has_more_db,
        inherited_message_count=len(prefix),
        session_version=session.version,
        approval_policy=policy,
    )


async def load_run_messages(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
) -> list[SessionMessageOut]:
    """加载单次运行产生的消息及其附件、产物与子代理摘要。"""
    rows = list(
        (
            await db.scalars(
                select(AgentRunMessage)
                .where(AgentRunMessage.run_id == run.id, AgentRunMessage.owner_id == owner_id)
                .order_by(AgentRunMessage.id)
            )
        ).all()
    )
    if not rows:
        return []
    attachments_by_msg = await load_message_attachments(db, owner_id, [r.id for r in rows])
    assistant_rows = [r for r in rows if r.role == MessageRole.ASSISTANT]
    artifacts_by_msg = await load_message_artifacts(db, owner_id, assistant_rows)
    subagents_by_parent = await _load_subagents_by_parent(db, owner_id, [run.id])
    items: list[SessionMessageOut] = []
    for row in rows:
        payload: dict[str, Any] = {
            "id": str(row.id),
            "run_id": row.run_id,
            "role": MessageRole(row.role),
            "content": row.content,
            "created_at": row.create_time,
            "attachments": attachments_by_msg.get(row.id, []),
            "artifacts": artifacts_by_msg.get(row.id, []) if row.role == MessageRole.ASSISTANT else [],
            "subagents": subagents_by_parent.get(row.run_id, []) if row.role == MessageRole.ASSISTANT else [],
        }
        items.append(SessionMessageOut.model_validate(payload))
    return items


async def submit_session_run(
    session_id: str,
    body: SessionRunSubmitIn,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    idempotency_key: str,
    expected_session_version: int | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> StreamingResponse | RunOut:
    """领域原生对话提交：Accept: text/event-stream 直接开 SSE 流，否则返回 RunOut。"""
    draft = SessionRunCreateIn(
        **body.model_dump(),
        request_key=idempotency_key,
        expected_session_version=expected_session_version,
    )
    run = await create_session_run(
        session_id,
        draft,
        actor,
        db,
        artifact_settings=artifact_settings,
        mcp_settings=mcp_settings,
        run_settings=run_settings,
    )
    event_seq = await get_event_seq(db, run.id)
    await notify_run_event(run.id, event_seq, redis_enabled=redis_enabled)
    await drain_run_notifications(db, redis_enabled=redis_enabled)

    accept = (request.headers.get("accept") or "").lower()
    if "text/event-stream" in accept:
        response = await build_run_stream(
            run.id,
            request,
            actor,
            db,
            after=0,
            include_children=True,
            redis_enabled=redis_enabled,
        )
        response.headers["X-Y-Point-Run-ID"] = run.id
        response.headers["X-Y-Point-After"] = "0"
        return response
    return RunOut.from_run(run, event_seq)


async def load_ag_ui_thread_history(
    db: AsyncSession,
    session: AgentSession,
    owner_id: int,
    *,
    before_message_id: int | None = None,
    limit: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    prefix = await inherited_messages(db, session.id, owner_id) if session.source_run_id else []
    messages = await public_history(db, session.id, owner_id, prefix=prefix)
    details = await load_session_message_details(
        db,
        session.id,
        owner_id,
        before_message_id=before_message_id,
        limit=limit,
    )
    if db.in_transaction():
        await db.commit()
    return {
        "inheritedMessageCount": len(prefix),
        "threadId": session.id,
        "version": session.version,
        "approvalPolicy": session_policy_output(session, run_settings=run_settings),
        "messages": messages,
        "messageDetails": details,
    }


def ag_ui_capabilities() -> dict:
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
                    "subagentMultiplex": True,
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
    await get_visible_session(db, body.thread_id, actor.id)
    if body.resume:
        return await resume_ag_ui_interrupt(
            body,
            request,
            actor,
            db,
            run_settings=run_settings,
            redis_enabled=redis_enabled,
        )
    if not body.messages or body.messages[-1].role != MessageRole.USER or not isinstance(body.messages[-1].content, str):
        raise protocol_conflict("消息必须以一条纯文本用户消息结尾")
    request_key = f"ag-ui:{body.run_id}"
    existing = await db.scalar(select(AgentRun).where(AgentRun.owner_id == actor.id, AgentRun.request_key == request_key))
    if existing is not None and existing.session_id != body.thread_id:
        raise protocol_conflict("runId 已用于另一会话", reason=SessionSubmissionReason.REQUEST_CONFLICT)
    props = body.forwarded_props or {}
    if not isinstance(props, dict) or set(props) - {
        "model_id",
        "expected_session_version",
        "artifact_ids",
        "context_artifact_ids",
        "require_mcp_approval",
        "skill_ids",
        "mentioned_agent_ids",
    }:
        raise protocol_conflict("forwardedProps 仅接受预期模型、会话版本、附件、临时技能、指定智能体和 MCP 审批收紧选项")
    try:
        draft = SessionRunCreateIn(input_text=body.messages[-1].content, request_key=request_key, **props)
    except ValidationError:
        raise CustomException(status_code=400, custom_code=10006, detail="会话输入或附件选项无效") from None
    message_id = body.messages[-1].id
    if not 1 <= len(message_id) <= 128:
        raise protocol_conflict("用户消息 ID 为空或过长", reason=AgUiConflictReason.MESSAGE_ID_CONFLICT)
    if draft.expected_session_version is None:
        retry_user = None
        if existing is not None:
            retry_user = await db.scalar(
                select(AgentRunMessage).where(AgentRunMessage.run_id == existing.id, AgentRunMessage.role == MessageRole.USER)
            )
        expected = await public_history(
            db,
            body.thread_id,
            actor.id,
            through_message_id=retry_user.id - 1 if retry_user else None,
        )
        supplied = [message.model_dump(mode="json", by_alias=True, exclude_none=True) for message in body.messages[:-1]]
        if supplied != expected:
            raise protocol_conflict(
                "消息历史与服务器公开历史不一致，请读取 threads 快照后重试",
                reason=AgUiConflictReason.HISTORY_MISMATCH,
            )
        duplicate_id = message_id in {message["id"] for message in expected}
    else:
        duplicate_id = False if existing is not None else await public_message_id_exists(db, body.thread_id, actor.id, message_id)
    if duplicate_id:
        raise protocol_conflict("用户消息 ID 与历史重复", reason=AgUiConflictReason.MESSAGE_ID_CONFLICT)
    if existing is not None:
        user_message = await db.scalar(
            select(AgentRunMessage).where(AgentRunMessage.run_id == existing.id, AgentRunMessage.role == MessageRole.USER)
        )
        if user_message is None or user_message.ag_ui_message_id != body.messages[-1].id:
            raise protocol_conflict("幂等重试的用户消息 ID 已变化", reason=SessionSubmissionReason.REQUEST_CONFLICT)
    run = await create_session_run(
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
        redis_enabled=redis_enabled,
    )
    business_run_id = run.id
    response = await build_run_stream(
        business_run_id,
        request,
        actor,
        db,
        stop_at_interrupt=True,
        include_children=True,
        redis_enabled=redis_enabled,
    )
    response.headers["X-Y-Point-Run-ID"] = business_run_id
    response.headers["X-Y-Point-After"] = "0"
    return response


async def resume_ag_ui_interrupt(
    body: RunAgentInput,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> StreamingResponse:
    if len(body.resume) != 1 or body.forwarded_props:
        raise protocol_conflict("审批恢复仅接受一条 resume，且不接受 forwardedProps")
    entry = body.resume[0]
    interrupt = await db.get(RunInterrupt, entry.interrupt_id)
    if interrupt is None or interrupt.owner_id != actor.id:
        raise CustomException(status_code=404, custom_code=10002, detail="中断不存在")
    if interrupt.kind == InterruptKind.DELEGATION:
        raise protocol_conflict("子代理委派中断由系统自动唤醒，不支持手动恢复")
    run = await get_authorized_run(db, interrupt.run_id, actor.id)
    if run.session_id != body.thread_id or run.parent_run_id is not None:
        raise protocol_conflict("中断不属于当前会话主运行")
    supplied = [message.model_dump(mode="json", by_alias=True, exclude_none=True) for message in body.messages]
    resume_user = await db.scalar(
        select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER)
    )
    pause_events = (
        await db.scalars(
            select(AgentRunEvent)
            .where(AgentRunEvent.run_id == run.id, AgentRunEvent.state == RunState.INTERRUPTED)
            .order_by(AgentRunEvent.sequence),
        )
    ).all()
    pause_event = next((event for event in pause_events if (event.details or {}).get("interrupt_id") == interrupt.id), None)
    if pause_event is None:
        raise protocol_conflict("中断缺少对应的公开事件")
    expected_history = await public_history(
        db,
        body.thread_id,
        actor.id,
        through_message_id=resume_user.id,
        event_through=(run.id, pause_event.sequence),
    )
    if supplied != expected_history:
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
                run_settings=run_settings,
            )
        except (RunConflictError, ValueError):
            raise protocol_conflict("中断已变化或提交参数无效，请刷新后重试") from None
        interrupt.ag_ui_run_id = body.run_id
        latest_seq = await get_event_seq(db, run.id)
        if pending and run.state == "cancelled":
            state_event = await db.scalar(
                select(AgentRunEvent).where(AgentRunEvent.run_id == run.id, AgentRunEvent.sequence == latest_seq)
            )
            if state_event is not None:
                state_event.details = {"protocol_run_id": body.run_id}
        await db.commit()
        await notify_run_event(run.id, latest_seq, redis_enabled=redis_enabled)
        await drain_run_notifications(db, redis_enabled=redis_enabled)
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
        include_children=True,
        redis_enabled=redis_enabled,
    )
    response.headers["X-Y-Point-Run-ID"] = business_run_id
    response.headers["X-Y-Point-After"] = str(cursor)
    return response
