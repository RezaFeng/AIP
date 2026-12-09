from uuid import UUID

from sqlalchemy import String, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.run import AgUiConflictReason, SessionSubmissionReason
from app.core.settings import RunRuntimeSettings
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEventSequence, AgentRunMessage, AgentRunPublicHistory
from app.models.session import AgentSession
from app.schemas.agent_session import SessionMessageOut
from app.services.artifacts.message_attachments import load_message_artifacts, load_message_attachments
from app.services.tools.approval import session_policy_output
from app.services.runs.lifecycle import TERMINAL_STATES
from app.services.runs.queries import load_run_calls, load_run_presentation
from app.services.runs.streaming.ag_ui import (
    PUBLIC_HISTORY_PROJECTION_VERSION,
    cache_public_history_messages,
    load_projection,
    projection_messages,
)


async def inherited_messages(db: AsyncSession, session_id: str, owner_id: int) -> list[dict]:
    return await db.scalar(select(AgentSession.branch_messages).where(AgentSession.id == session_id, AgentSession.owner_id == owner_id)) or []


async def public_history(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    prefix: list[dict] | None = None,
    through_message_id: int | None = None,
    event_through: tuple[str, int] | None = None,
) -> list[dict]:
    query = (
        select(AgentRunMessage, AgentRun, AgentRunEventSequence.latest_seq, AgentRunPublicHistory)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .outerjoin(AgentRunEventSequence, AgentRunEventSequence.run_id == AgentRun.id)
        .outerjoin(AgentRunPublicHistory, AgentRunPublicHistory.run_id == AgentRun.id)
        .where(AgentRun.session_id == session_id, AgentRun.owner_id == owner_id, AgentRunMessage.role == MessageRole.USER)
        .order_by(AgentRunMessage.id)
    )
    if through_message_id is not None:
        query = query.where(AgentRunMessage.id <= through_message_id)
    history = list(prefix if prefix is not None else await inherited_messages(db, session_id, owner_id))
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
    return any(message["id"] == message_id for message in await public_history(db, session_id, owner_id))


def protocol_conflict(message: str, *, reason: AgUiConflictReason | SessionSubmissionReason = AgUiConflictReason.PROTOCOL_INPUT) -> CustomException:
    return CustomException(
        status_code=409,
        custom_code=10005,
        detail=message,
        data={
            "reason": reason,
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


async def load_ag_ui_thread_history(
    db: AsyncSession,
    agent_id: int,
    session: AgentSession,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    prefix = await inherited_messages(db, session.id, owner_id) if session.source_run_id else []
    data = {
        "inheritedMessageCount": len(prefix),
        "threadId": session.id,
        "version": session.version,
        "approvalPolicy": session_policy_output(session, run_settings=run_settings),
        "messages": await public_history(db, session.id, owner_id, prefix=prefix),
        "messageDetails": await load_session_message_details(db, agent_id, session.id, owner_id),
    }
    await db.commit()
    return data
