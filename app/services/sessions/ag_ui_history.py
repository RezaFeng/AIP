from uuid import UUID

from sqlalchemy import String, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.run import AgUiConflictReason, SessionSubmissionReason
from app.models.run import AgentRun, AgentRunEventSequence, AgentRunMessage, AgentRunPublicHistory
from app.services.runtime.ag_ui_projection import (
    PUBLIC_HISTORY_PROJECTION_VERSION,
    cache_public_history_messages,
    load_projection,
    projection_messages,
)
from app.services.runtime.manager import TERMINAL_STATES
from app.services.sessions.models import inherited_messages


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
