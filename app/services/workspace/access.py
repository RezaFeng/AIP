from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunState
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch
from app.services.agents.access import can_use_agent


class WorkspaceHandoffUnavailable(ValueError):
    pass


async def workspace_origin(db: AsyncSession, run: AgentRun) -> tuple[str, int] | None:
    if run.session_id is not None:
        session = await db.get(AgentSession, run.session_id)
        if session and session.owner_id == run.owner_id and session.workspace_thread_id and session.workspace_turn is not None:
            return session.workspace_thread_id, session.workspace_turn
        return None
    row = (await db.execute(select(WorkspaceDispatch.thread_id, WorkspaceDispatch.turn).where(WorkspaceDispatch.fallback_run_id == run.id))).first()
    return (row.thread_id, row.turn) if row else None


async def can_read_workspace_sources(db: AsyncSession, run: AgentRun) -> bool:
    pending = [run]
    checked = {run.id}
    while pending:
        current = pending.pop()
        source_ids = set(current.workspace_source_ids or ())
        if current.workspace_predecessor_id:
            source_ids.add(current.workspace_predecessor_id)
        source_ids -= checked
        if not source_ids:
            continue
        origin = await workspace_origin(db, current)
        if origin is None:
            return False
        for source_id in source_ids:
            source = await db.get(AgentRun, source_id)
            if source is None or source.owner_id != run.owner_id or source.is_deleted:
                return False
            source_origin = await workspace_origin(db, source)
            if source_origin is None or source_origin[0] != origin[0] or source_origin[1] > origin[1]:
                return False
            if source.session_id is not None:
                session = await db.get(AgentSession, source.session_id)
                agent = await db.get(AgentConfig, source.agent_id) if source.agent_id is not None else None
                if session is None or session.is_deleted or agent is None or agent.is_deleted or not await can_use_agent(db, agent.id, run.owner_id):
                    return False
            checked.add(source_id)
            pending.append(source)
    return True


async def workspace_run_visible(db: AsyncSession, run: AgentRun | None) -> bool:
    if run is None or run.is_deleted:
        return False
    if run.agent_id is not None:
        agent = await db.get(AgentConfig, run.agent_id)
        if agent is None or agent.is_deleted or not await can_use_agent(db, run.agent_id, run.owner_id):
            return False
    return await can_read_workspace_sources(db, run)


async def workspace_predecessors(db: AsyncSession, run: AgentRun) -> list[AgentRun]:
    if run.workspace_predecessor_id is None:
        return []
    session = await db.get(AgentSession, run.session_id)
    if session is None or not session.workspace_thread_id or session.workspace_turn is None or session.owner_id != run.owner_id or session.is_deleted:
        raise WorkspaceHandoffUnavailable("当前工作区轮次不可用")
    results = []
    current = run
    while current.workspace_predecessor_id is not None:
        previous = await db.get(AgentRun, current.workspace_predecessor_id)
        if (
            previous is None
            or previous.owner_id != run.owner_id
            or previous.agent_id is None
            or previous.session_id is None
            or previous.state != RunState.COMPLETED
            or current.workspace_step is None
            or current.workspace_step < 2
            or previous.workspace_step != current.workspace_step - 1
        ):
            raise WorkspaceHandoffUnavailable("前序阶段不可用")
        source = await db.get(AgentSession, previous.session_id)
        agent = await db.get(AgentConfig, previous.agent_id)
        if (
            source is None
            or source.owner_id != run.owner_id
            or source.is_deleted
            or source.workspace_thread_id != session.workspace_thread_id
            or source.workspace_turn != session.workspace_turn
            or agent is None
            or agent.is_deleted
            or not await can_use_agent(db, previous.agent_id, run.owner_id)
        ):
            raise WorkspaceHandoffUnavailable("前序阶段的访问权限已变化")
        results.append(previous)
        current = previous
    return list(reversed(results))
