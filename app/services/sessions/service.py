from contextlib import suppress
from uuid import uuid4

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunCallFailure, RunState, SessionModelReason
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.models.session import AgentSession
from app.models.tool import AgentTool
from app.schemas.agent_session import (
    SessionBranchIn,
    SessionCreateIn,
    SessionMetricsOut,
    SessionModelOptionOut,
    SessionOut,
    SessionPageOut,
    SessionUpdateIn,
)
from app.services.agents.access import can_use_agent
from app.services.auth.identity import audit
from app.services.harness.graph import fork_checkpoint_state
from app.services.mcp.bindings import has_active_agent_mcp_bindings
from app.services.providers.model_availability import check_model_eligibility
from app.services.runs.hooks import register_checkpoint_pointer_store
from app.services.runs.lifecycle import TERMINAL_STATES
from app.services.sandbox.sessions import destroy_scope_sandbox
from app.services.skills.bindings import has_active_agent_skills
from app.services.tools.approval import (
    build_revoked_policy,
    register_approval_policy_store,
    session_policy_output,
)

MAX_HANDOFF_TURNS = 100
SESSION_PLUGIN_NAME = "sessions"


class _SessionCheckpointPointerStore:
    async def read(self, db: AsyncSession, run: AgentRun) -> str | None:
        if run.session_id is None:
            return None
        session = await db.get(AgentSession, run.session_id)
        if session is not None and session.thread_id == run.thread_id:
            return session.committed_checkpoint_id
        return None

    async def write(self, db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
        if run.session_id is None or not checkpoint_id:
            return
        session = await db.get(AgentSession, run.session_id)
        if session is not None and session.thread_id == run.thread_id and session.committed_checkpoint_id != checkpoint_id:
            session.committed_checkpoint_id = checkpoint_id

    async def validate_thread_owner(
        self,
        db: AsyncSession,
        owner_id: int,
        thread_id: str,
        *,
        session_id: str | None,
        agent_id: int | None,
        orchestration_thread_id: str | None,
    ) -> bool | None:
        session = await db.scalar(select(AgentSession).where(AgentSession.thread_id == thread_id))
        if session is None:
            return False if session_id is not None else None
        if session_id is None:
            return False
        return (
            session.id == session_id
            and session.owner_id == owner_id
            and session.agent_id == agent_id
            and session.is_deleted == 0
            and not session.archived
        )


class _SessionApprovalPolicyStore:
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None:
        if run.session_id is None:
            return None
        session = await db.get(AgentSession, run.session_id, populate_existing=True)
        if (
            session is None
            or session.owner_id != run.owner_id
            or session.agent_id != run.agent_id
            or session.is_deleted != 0
            or session.archived
        ):
            return None
        return session.id, session.approval_policy, session.approval_policy_version

    async def write(
        self,
        db: AsyncSession,
        run: AgentRun,
        scope_id: str,
        expected_version: int,
        policy: dict,
    ) -> bool:
        if run.session_id is None or run.session_id != scope_id:
            return False
        result = await db.execute(
            update(AgentSession)
            .where(
                AgentSession.id == scope_id,
                AgentSession.owner_id == run.owner_id,
                AgentSession.approval_policy_version == expected_version,
            )
            .values(approval_policy=policy, approval_policy_version=AgentSession.approval_policy_version + 1)
            .execution_options(synchronize_session=False),
        )
        return result.rowcount == 1


def register_session_plugins() -> None:
    register_checkpoint_pointer_store(SESSION_PLUGIN_NAME, _SessionCheckpointPointerStore())
    register_approval_policy_store(SESSION_PLUGIN_NAME, _SessionApprovalPolicyStore())


register_session_plugins()


def session_model_conflict(reason: SessionModelReason, detail: str, *, version: int | None = None) -> CustomException:
    data: dict = {"reason": reason}
    if version is not None:
        data["version"] = version
    return CustomException(status_code=409, custom_code=10005, detail=detail, data=data)


def branch_conflict(detail: str) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail)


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
    return session


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    active = await db.scalar(
        select(AgentRun.id)
        .where(AgentRun.session_id == session.id, AgentRun.state.not_in(TERMINAL_STATES))
        .limit(1)
    )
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


async def effective_session_model(db: AsyncSession, session: AgentSession, agent: AgentConfig) -> int:
    if session.model_id is not None:
        return session.model_id
    for completed_only in (True, False):
        statement = select(AgentRun.model_id).where(
            AgentRun.session_id == session.id,
            AgentRun.owner_id == session.owner_id,
            AgentRun.model_id.is_not(None),
        )
        if completed_only:
            statement = statement.where(AgentRun.state == RunState.COMPLETED)
        model_id = await db.scalar(statement.order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
        if model_id is not None:
            return model_id
    return agent.default_model_id


async def requires_tools(db: AsyncSession, agent_id: int) -> bool:
    if await db.scalar(select(AgentTool.id).where(AgentTool.agent_id == agent_id).limit(1)) is not None:
        return True
    if await has_active_agent_skills(db, agent_id):
        return True
    return await has_active_agent_mcp_bindings(db, agent_id)


async def validate_session_model(db: AsyncSession, agent: AgentConfig, model_id: int) -> ModelCatalog:
    """无排他锁校验模型与当前 Agent 配置的兼容性。"""
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=agent.max_output_tokens,
        thinking_mode=agent.thinking_mode,
        requires_tools=await requires_tools(db, agent.id),
    )
    if issue is not None:
        raise session_model_conflict(*issue)
    assert model is not None
    return model


async def session_model_options(db: AsyncSession, agent: AgentConfig) -> list[SessionModelOptionOut]:
    rows = await db.execute(
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(ModelCatalog.is_deleted == 0)
        .order_by(ProviderConnection.name, ModelCatalog.id),
    )
    needs_tools = await requires_tools(db, agent.id)
    result = []
    for model, provider in rows:
        if ModelCapability.TEXT not in (model.verified_capabilities or []) and not (
            model.availability_failure and ModelCapability.TEXT in (model.capabilities or [])
        ):
            continue
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=agent.max_output_tokens,
            thinking_mode=agent.thinking_mode,
            requires_tools=needs_tools,
        )
        result.append(
            SessionModelOptionOut(
                id=model.id,
                display_name=model.display_name,
                provider_name=provider.name,
                verified_capabilities=model.verified_capabilities or [],
                context_window=model.context_window,
                selectable=issue is None,
                reason=issue[0] if issue else None,
                notice=issue[1] if issue else None,
            ),
        )
    return result


async def serialize_session_out(
    db: AsyncSession,
    session: AgentSession,
    *,
    agent: AgentConfig | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    data = {name: getattr(session, name) for name in SessionOut.model_fields if name != "approval_policy"}
    data["approval_policy"] = session_policy_output(session, run_settings=run_settings)
    result = SessionOut.model_validate(data)
    if result.model_id is None:
        resolved_agent = agent if agent is not None else await db.get(AgentConfig, session.agent_id)
        if resolved_agent is not None:
            result.model_id = await effective_session_model(db, session, resolved_agent)
    return result


async def create_agent_session(
    db: AsyncSession,
    agent_id: int,
    body: SessionCreateIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    agent = await db.get(AgentConfig, agent_id)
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
    return await serialize_session_out(db, session, agent=agent, run_settings=run_settings)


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
    agent = await get_usable_agent(db, agent_id, owner_id)
    conditions = [
        AgentSession.owner_id == owner_id,
        AgentSession.agent_id == agent_id,
        AgentSession.is_deleted == 0,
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
        items=[await serialize_session_out(db, item, agent=agent, run_settings=run_settings) for item in items],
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
    agent = await db.get(AgentConfig, agent_id)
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
    return await serialize_session_out(db, session, agent=agent, run_settings=run_settings)


async def revoke_agent_session_grants(
    db: AsyncSession,
    session: AgentSession,
    expected_version: int,
    tool_id: int | None = None,
) -> None:
    policy = build_revoked_policy(session.approval_policy, tool_id)
    result = await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session.id,
            AgentSession.owner_id == session.owner_id,
            AgentSession.approval_policy_version == expected_version,
        )
        .values(approval_policy=policy, approval_policy_version=AgentSession.approval_policy_version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="会话放行策略已变化，请刷新后重试")
    audit(db, "session.approval_revoked", actor_id=session.owner_id, target_id=session.agent_id, subject=session.id)
    await db.refresh(session)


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
    await lock_branch_source(db, session)
    if (
        await db.scalar(
            select(AgentSession.id)
            .where(AgentSession.source_session_id == session_id, AgentSession.is_deleted == 0)
            .limit(1)
        )
        is not None
    ):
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


async def load_session_metrics(db: AsyncSession, owner_id: int, agent_id: int, session_id: str) -> SessionMetricsOut:
    """直接基于 AgentRun.finished_at O(1) 聚合会话累计耗时与 Token，零事件表扫描。"""
    rows = (
        await db.execute(
            select(AgentRun.state, AgentRun.create_time, AgentRun.finished_at, AgentRun.reported_total_tokens).where(
                AgentRun.owner_id == owner_id,
                AgentRun.agent_id == agent_id,
                AgentRun.session_id == session_id,
            ),
        )
    ).all()
    now = shanghai_now()
    now_naive = now.replace(tzinfo=None)
    elapsed = tokens = active = missing = 0
    for row in rows:
        tokens += row.reported_total_tokens or 0
        if row.state not in TERMINAL_STATES:
            active += 1
            end = now_naive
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


async def _collect_visible_branch_history(
    db: AsyncSession,
    source: AgentSession,
    run: AgentRun,
) -> list[dict]:
    cutoff = await db.scalar(
        select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER)
    )
    if cutoff is None or not run.checkpoint_id or run.state != RunState.COMPLETED:
        raise branch_conflict("只能从有终态检查点的已完成回复创建分支")
    inherited = list(
        await db.scalar(
            select(AgentSession.branch_messages).where(AgentSession.id == source.id, AgentSession.owner_id == source.owner_id)
        )
        or []
    )
    run_rows = (
        await db.execute(
            select(AgentRun.id, AgentRun.state)
            .join(AgentRunMessage, AgentRunMessage.run_id == AgentRun.id)
            .where(
                AgentRun.session_id == source.id,
                AgentRun.owner_id == source.owner_id,
                AgentRunMessage.role == MessageRole.USER,
                AgentRunMessage.id <= cutoff,
            )
            .order_by(AgentRunMessage.id)
            .limit(MAX_HANDOFF_TURNS + 1),
        )
    ).all()
    if len(inherited) // 2 + len(run_rows) > MAX_HANDOFF_TURNS:
        raise branch_conflict("来源历史超过可完整继承的轮数")
    if any(row.state != RunState.COMPLETED for row in run_rows):
        raise branch_conflict("来源历史包含未完成运行，无法创建分支")
    ids = [row.id for row in run_rows]
    unknown_event = await db.scalar(
        select(AgentRunEvent.id)
        .where(AgentRunEvent.run_id.in_(ids), AgentRunEvent.failure_code == RunCallFailure.RESULT_UNKNOWN)
        .limit(1)
    )
    if unknown_event is not None:
        raise branch_conflict("来源历史包含结果未知的外部操作，无法安全创建分支")
    msg_rows = list(
        await db.scalars(
            select(AgentRunMessage)
            .where(
                AgentRunMessage.run_id.in_(ids),
                AgentRunMessage.owner_id == source.owner_id,
                AgentRunMessage.is_deleted == 0,
            )
            .order_by(AgentRunMessage.id)
        )
    )
    history = list(inherited)
    for row in msg_rows:
        history.append(
            {
                "id": str(uuid4()),
                "role": row.role,
                "content": row.content,
            }
        )
    return history


async def create_session_branch(
    db: AsyncSession,
    agent_id: int,
    session_id: str,
    run_id: str,
    body: SessionBranchIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """从任意已完成检查点克隆完整状态（含工具调用、摘要与技能激活态）创建独立分支会话。"""
    source = await get_visible_session(db, agent_id, session_id, owner_id)
    run = await db.get(AgentRun, run_id)
    if run is None or (run.owner_id, run.agent_id, run.session_id) != (owner_id, agent_id, session_id):
        raise CustomException(status_code=404, custom_code=10002, detail="来源运行不存在")
    await lock_branch_source(db, source)
    branch_id = str(body.branch_id)
    existing = await db.get(AgentSession, branch_id, with_for_update=True)
    if existing is not None:
        if (existing.owner_id, existing.source_session_id, existing.source_run_id, existing.is_deleted) != (owner_id, session_id, run_id, 0):
            raise branch_conflict("分支创建标识已被使用")
        return await serialize_session_out(db, existing, run_settings=run_settings), False
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or not agent.enabled or not await can_use_agent(db, agent_id, owner_id):
        raise branch_conflict("来源智能体已不可用")
    if run.agent_config_version != agent.version or run.model_id is None:
        raise branch_conflict("来源运行的智能体配置版本已失效")
    target_model_id = run.model_id
    await validate_session_model(db, agent, target_model_id)
    history = await _collect_visible_branch_history(db, source, run)
    new_thread_id = str(uuid4())
    try:
        seeded_checkpoint_id, _ = await fork_checkpoint_state(
            run.thread_id,
            run.checkpoint_id,
            new_thread_id,
            expected_run_id=run.id,
            settings=run_settings,
        )
    except Exception as exc:
        raise branch_conflict("无法读取或克隆来源检查点，请核对检查点存储") from exc
    branch = AgentSession(
        id=branch_id,
        thread_id=new_thread_id,
        agent_id=agent_id,
        owner_id=owner_id,
        model_id=target_model_id,
        title=f"{source.title[:123]} · 分支",
        source_session_id=session_id,
        source_checkpoint_id=run.checkpoint_id,
        source_run_id=run.id,
        committed_checkpoint_id=seeded_checkpoint_id,
        branch_messages=history,
    )
    db.add(branch)
    audit(db, "session.branched", actor_id=owner_id, target_id=agent_id, subject=branch_id)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise branch_conflict("分支创建标识已被使用") from None
    await db.refresh(branch)
    return await serialize_session_out(db, branch, agent=agent, run_settings=run_settings), True
