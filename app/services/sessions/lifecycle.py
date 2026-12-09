from contextlib import suppress
from uuid import uuid4

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.run import RunEventType, SessionModelReason
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.schemas.agent_session import SessionCreateIn, SessionMetricsOut, SessionOut, SessionPageOut, SessionRunPageOut, SessionUpdateIn
from app.schemas.run import RunOut
from app.services.agents.access import can_use_agent
from app.services.auth.identity import audit
from app.services.runs.lifecycle import TERMINAL_STATES, get_event_seqs
from app.services.sessions.model_policy import effective_session_model, session_model_conflict, validate_session_model
from app.services.sandbox.sessions import destroy_scope_sandbox
from app.services.tools.approval import session_policy_output
from app.services.workspace.access import workspace_run_visible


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


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    active = await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session.id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
    if active is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


async def lock_branch_source(db: AsyncSession, session: AgentSession) -> None:
    held = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session.id, AgentSession.is_deleted == 0)
        .values(version=AgentSession.version, update_time=AgentSession.update_time, update_timestamp=AgentSession.update_timestamp)
        .execution_options(synchronize_session=False),
    )
    if held.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="来源会话已删除")


async def serialize_session_out(db: AsyncSession, session: AgentSession, *, run_settings: RunRuntimeSettings | None = None) -> SessionOut:
    data = {name: getattr(session, name) for name in SessionOut.model_fields if name != "approval_policy"}
    data["approval_policy"] = session_policy_output(session, run_settings=run_settings)
    result = SessionOut.model_validate(data)
    if result.model_id is None:
        agent = await db.get(AgentConfig, session.agent_id)
        result.model_id = await effective_session_model(db, session, agent)
    return result


async def create_agent_session(
    db: AsyncSession,
    agent_id: int,
    body: SessionCreateIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id).with_for_update().execution_options(populate_existing=True))
    if agent is None or not await can_use_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    if agent.is_deleted != 0 or not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
    session = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=agent_id,
        thread_id=str(uuid4()),
        model_id=agent.default_model_id,
        title=body.title,
        archived=False,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(session)
    audit(db, "session.created", actor_id=owner_id, target_id=agent_id, subject=session.id)
    await db.commit()
    await db.refresh(session)
    return await serialize_session_out(db, session, run_settings=run_settings)


async def list_agent_sessions(
    db: AsyncSession,
    agent_id: int,
    owner_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
    archived: bool | None = None,
    search: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionPageOut:
    await get_usable_agent(db, agent_id, owner_id)
    conditions = [
        AgentSession.owner_id == owner_id,
        AgentSession.agent_id == agent_id,
        AgentSession.is_deleted == 0,
        AgentSession.workspace_thread_id.is_(None),
    ]
    if archived is not None:
        conditions.append(AgentSession.archived == archived)
    if search:
        conditions.append(AgentSession.title.contains(search))
    total = await db.scalar(select(func.count()).select_from(AgentSession).where(*conditions))
    items = (
        await db.scalars(
            select(AgentSession)
            .where(*conditions)
            .order_by(AgentSession.create_time.desc(), AgentSession.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size),
        )
    ).all()
    return SessionPageOut(
        items=[await serialize_session_out(db, item, run_settings=run_settings) for item in items],
        total=total or 0,
        page=page,
        page_size=page_size,
    )


async def update_agent_session(
    db: AsyncSession,
    agent_id: int,
    session_id: str,
    body: SessionUpdateIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    session = await get_visible_session(db, agent_id, session_id, owner_id)
    if session.workspace_thread_id:
        raise CustomException(status_code=409, custom_code=10005, detail="工作区轮次由所属主对话管理")
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id).with_for_update().execution_options(populate_existing=True))
    if agent is None or not await can_use_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    if any(value is None for value in changes.values()):
        raise CustomException(status_code=400, custom_code=10006, detail="会话标题、归档状态和模型不能为空")
    if session.version != body.expected_version:
        raise session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)
    if "model_id" in changes:
        await ensure_session_idle(db, session)
        if session.archived or changes.get("archived") is True or agent.is_deleted != 0 or not agent.enabled:
            raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档或智能体不可用，不能切换模型")
        current_model_id = await effective_session_model(db, session, agent)
        await validate_session_model(db, agent, body.model_id)
        if current_model_id != body.model_id:
            audit(db, "session.model_changed", actor_id=owner_id, target_id=agent_id, subject=session_id)
    if changes.get("archived") is True:
        await ensure_session_idle(db, session)
    if changes:
        result = await db.execute(
            update(AgentSession)
            .where(
                AgentSession.id == session_id,
                AgentSession.owner_id == owner_id,
                AgentSession.is_deleted == 0,
                AgentSession.version == body.expected_version,
            )
            .values(**changes, version=AgentSession.version + 1)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            await db.rollback()
            raise session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)
        audit(db, "session.updated", actor_id=owner_id, target_id=agent_id, subject=session_id)
        await db.commit()
        await db.refresh(session)
    return await serialize_session_out(db, session, run_settings=run_settings)


async def delete_agent_session(
    db: AsyncSession,
    agent_id: int,
    session_id: str,
    owner_id: int,
    *,
    sandbox_sessions: async_sessionmaker[AsyncSession] | None = None,
    app_settings: AppSettings | None = None,
) -> None:
    session = await get_visible_session(db, agent_id, session_id, owner_id)
    if session.workspace_thread_id:
        raise CustomException(status_code=409, custom_code=10005, detail="工作区轮次由所属主对话管理")
    await lock_branch_source(db, session)
    if await db.scalar(select(AgentSession.id).where(AgentSession.source_session_id == session_id, AgentSession.is_deleted == 0).limit(1)) is not None:
        raise CustomException(status_code=409, custom_code=10005, detail="此会话仍有分支引用，请先删除其分支或归档此会话")
    await ensure_session_idle(db, session)
    result = await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
            AgentSession.version == session.version,
        )
        .values(is_deleted=1, archived=True, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="会话版本已变化")
    audit(db, "session.deleted", actor_id=owner_id, target_id=agent_id, subject=session_id)
    await db.commit()
    if sandbox_sessions is not None:
        with suppress(Exception):
            await destroy_scope_sandbox(
                sandbox_sessions,
                owner_id=owner_id,
                session_id=session_id,
                settings=app_settings,
            )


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
            select(AgentRun).where(*conditions).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).offset((page - 1) * page_size).limit(page_size),
        )
    ).all()
    seqs = await get_event_seqs(db, [run.id for run in runs])
    return SessionRunPageOut(items=[RunOut.from_run(run, seqs.get(run.id, 0)) for run in runs], total=total or 0, page=page, page_size=page_size)


async def load_session_metrics(db: AsyncSession, owner_id: int, agent_id: int, session_id: str) -> SessionMetricsOut:
    finished = (
        select(AgentRunEvent.run_id, func.min(AgentRunEvent.create_time).label("finished_at"))
        .join(AgentRun, AgentRun.id == AgentRunEvent.run_id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.agent_id == agent_id,
            AgentRun.session_id == session_id,
            AgentRunEvent.event_type == RunEventType.STATE,
            AgentRunEvent.state.in_(TERMINAL_STATES),
        )
        .group_by(AgentRunEvent.run_id)
        .subquery()
    )
    rows = (
        await db.execute(
            select(AgentRun.state, AgentRun.create_time, AgentRun.reported_total_tokens, finished.c.finished_at)
            .outerjoin(finished, finished.c.run_id == AgentRun.id)
            .where(AgentRun.owner_id == owner_id, AgentRun.agent_id == agent_id, AgentRun.session_id == session_id),
        )
    ).all()
    now = shanghai_now()
    elapsed = tokens = active = missing = 0
    for row in rows:
        tokens += row.reported_total_tokens or 0
        if row.state not in TERMINAL_STATES:
            active += 1
            end = now.replace(tzinfo=None)
        elif row.finished_at is not None:
            end = row.finished_at
        else:
            missing += 1
            continue
        elapsed += max(0, int((end - row.create_time).total_seconds() * 1000))
    return SessionMetricsOut(
        run_count=len(rows),
        active_run_count=active,
        elapsed_ms=elapsed,
        total_tokens=tokens if tokens or not rows else None,
        missing_duration_runs=missing,
        calculated_at=now,
    )
