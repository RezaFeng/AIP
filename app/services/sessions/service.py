from collections.abc import Sequence
from contextlib import suppress
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic_ai.messages import ModelResponse
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, InterruptState, RunState, SessionModelReason
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession
from app.models.tool import AgentTool
from app.schemas.agent_session import (
    SessionAgentOptionOut,
    SessionAttachmentValidateOut,
    SessionBranchIn,
    SessionCreateIn,
    SessionModelOptionOut,
    SessionOut,
    SessionPageOut,
    SessionUpdateIn,
)
from app.services.agents.access import accessible_agent_filter, can_invoke_agent, can_read_agent_history
from app.services.agents.service import ensure_system_default_agent
from app.services.artifacts.codecs import ArtifactConflictError, ArtifactError, ArtifactNotFoundError, ArtifactTooLargeError
from app.services.artifacts.context import check_context_files, register_cleanup_scope_resolver, uploaded_artifacts
from app.services.auth.identity import audit
from app.services.harness.loop import fork_checkpoint_state
from app.services.mcp.bindings import has_active_agent_mcp_bindings
from app.services.providers.availability import (
    check_model_eligibility,
    effective_capabilities,
    list_eligible_text_models,
)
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
        if run.session_id is None or run.parent_run_id is not None:
            return None
        session = await db.get(AgentSession, run.session_id)
        if session is not None and session.thread_id == run.thread_id:
            return session.committed_checkpoint_id
        return None

    async def write(self, db: AsyncSession, run: AgentRun, checkpoint_id: str) -> None:
        if run.session_id is None or run.parent_run_id is not None or not checkpoint_id:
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
    ) -> bool | None:
        session = await db.scalar(select(AgentSession).where(AgentSession.thread_id == thread_id))
        if session is None:
            if session_id is None:
                return None
            parent_session = await db.scalar(
                select(AgentSession).where(
                    AgentSession.id == session_id,
                    AgentSession.owner_id == owner_id,
                    AgentSession.is_deleted == 0,
                    AgentSession.archived.is_(False),
                )
            )
            if parent_session is None:
                return False
            prior_child = await db.scalar(
                select(AgentRun)
                .where(
                    AgentRun.thread_id == thread_id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.session_id == session_id,
                    AgentRun.parent_run_id.is_not(None),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
                .limit(1)
            )
            if prior_child is None or prior_child.agent_id != agent_id:
                return False
            return True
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
        if run.session_id is None or run.automation_id is not None:
            return None
        session = await db.get(AgentSession, run.session_id, populate_existing=True)
        if session is None or session.owner_id != run.owner_id or session.is_deleted != 0 or session.archived:
            return None
        if run.parent_run_id is None and session.agent_id != run.agent_id:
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


class _SessionCleanupScopeResolver:
    async def exists(self, db: AsyncSession, owner_id: int, scope_value: object) -> bool:
        if not isinstance(scope_value, str):
            return False
        found = await db.scalar(select(AgentSession.id).where(AgentSession.id == scope_value, AgentSession.owner_id == owner_id))
        return found is not None

    async def lock_sessions(self, db: AsyncSession, owner_id: int, session_ids: Sequence[str]) -> list[str]:
        if not session_ids:
            return []
        return list(
            await db.scalars(
                select(AgentSession.id)
                .where(AgentSession.id.in_(session_ids), AgentSession.owner_id == owner_id)
                .order_by(AgentSession.id)
                .with_for_update()
            )
        )


def register_session_plugins() -> None:
    register_checkpoint_pointer_store(SESSION_PLUGIN_NAME, _SessionCheckpointPointerStore())
    register_approval_policy_store(SESSION_PLUGIN_NAME, _SessionApprovalPolicyStore())
    register_cleanup_scope_resolver("session", _SessionCleanupScopeResolver())


def session_model_conflict(reason: SessionModelReason, detail: str, *, version: int | None = None) -> CustomException:
    data: dict = {"reason": reason}
    if version is not None:
        data["version"] = version
    return CustomException(status_code=409, custom_code=10005, detail=detail, data=data)


def branch_conflict(detail: str) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail)


async def get_usable_agent(db: AsyncSession, agent_id: int, owner_id: int) -> AgentConfig:
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or not await can_invoke_agent(db, agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    return agent


async def get_visible_session(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    agent_id: int | None = None,
) -> AgentSession:
    conditions = [
        AgentSession.id == session_id,
        AgentSession.owner_id == owner_id,
        AgentSession.is_deleted == 0,
    ]
    if agent_id is not None:
        conditions.append(AgentSession.agent_id == agent_id)
    session = await db.scalar(select(AgentSession).where(*conditions))
    if session is None:
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    if session.agent_id is not None and not await can_read_agent_history(db, session.agent_id, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="会话不存在")
    return session


async def get_visible_session_titles(
    db: AsyncSession,
    session_ids: Sequence[str],
    owner_id: int,
) -> dict[str, str | None]:
    """批量查询当前用户可见会话的标题映射（零 N+1）。"""
    unique_ids = list(dict.fromkeys(sid for sid in session_ids if sid))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentSession.id, AgentSession.title, AgentSession.agent_id).where(
                AgentSession.id.in_(unique_ids),
                AgentSession.owner_id == owner_id,
                AgentSession.is_deleted == 0,
            )
        )
    ).all()
    agent_ids = sorted({int(r.agent_id) for r in rows if r.agent_id is not None})
    readable_agents: set[int] = set()
    for aid in agent_ids:
        if await can_read_agent_history(db, aid, owner_id):
            readable_agents.add(aid)
    titles: dict[str, str | None] = {}
    for row in rows:
        if row.agent_id is None or int(row.agent_id) in readable_agents:
            titles[str(row.id)] = row.title
    return titles


def session_title_matches_clause(session_id_column, owner_id: int, query: str):
    """返回匹配当前用户可见会话标题的 SQLAlchemy EXISTS 条件，保持 AgentSession 模型封装在 sessions 域内。"""
    return select(1).where(
        AgentSession.id == session_id_column,
        AgentSession.owner_id == owner_id,
        AgentSession.is_deleted == 0,
        AgentSession.title.contains(query, autoescape=True),
    ).exists()


async def ensure_session_idle(db: AsyncSession, session: AgentSession) -> None:
    """整会话级空闲校验：用于归档、删除会话与切换模型，要求主运行与全部子代理均已终态。"""
    active = await db.scalar(
        select(AgentRun.id)
        .where(AgentRun.session_id == session.id, AgentRun.state.not_in(TERMINAL_STATES))
        .limit(1)
    )
    if active is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "会话仍有未结束的运行，请等待本轮结束后操作")


async def ensure_main_thread_idle(
    db: AsyncSession,
    session: AgentSession,
    *,
    allow_detachable_delegation: bool = False,
) -> None:
    """主对话提交并发边界校验：拦截主运行并发及 shared 共享可写子代理并发；放行 isolated/readonly 后台子代理及可自动转后台的 DELEGATION 等待态。

    并发边界说明：
    1. 若会话存在正在运行的 shared 共享可写工作区子代理，拒绝主运行启动以避免共享 /workspace 写竞争；
    2. 当 allow_detachable_delegation=True 且唯一活动主运行处于 INTERRUPTED（等待 DELEGATION 中断）时放行，
       由写事务内的 detach_delegation_for_new_main_run 在 advisory lock 下原子将其子代理升级为 background 并收尾旧主运行；
    3. 其余活动主运行（RUNNING/QUEUED/等待人工审批或提问）一律返回 409 BUSY。
    """
    active_shared_child = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.session_id == session.id,
            AgentRun.is_deleted == 0,
            AgentRun.parent_run_id.is_not(None),
            AgentRun.state.not_in(TERMINAL_STATES),
            AgentRun.workspace_mode == AgentWorkspaceMode.SHARED.value,
        )
        .limit(1)
    )
    if active_shared_child is not None:
        raise session_model_conflict(SessionModelReason.BUSY, "当前共享工作区子代理仍在执行中，请等待本轮结束后发送")

    active_main = await db.scalar(
        select(AgentRun)
        .where(
            AgentRun.session_id == session.id,
            AgentRun.is_deleted == 0,
            AgentRun.parent_run_id.is_(None),
            AgentRun.state.not_in(TERMINAL_STATES),
        )
        .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(1)
    )
    if active_main is None:
        return
    if allow_detachable_delegation and active_main.state == RunState.INTERRUPTED:
        has_delegation_interrupt = await db.scalar(
            select(RunInterrupt.id)
            .where(
                RunInterrupt.run_id == active_main.id,
                RunInterrupt.kind == InterruptKind.DELEGATION,
                RunInterrupt.state == InterruptState.PENDING,
                RunInterrupt.is_deleted == 0,
            )
            .limit(1)
        )
        if has_delegation_interrupt is not None:
            return
    raise session_model_conflict(SessionModelReason.BUSY, "当前主对话仍在执行中，请等待本轮结束后发送")


async def lock_branch_source(db: AsyncSession, session: AgentSession) -> None:
    held = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session.id, AgentSession.is_deleted == 0)
        .values(version=AgentSession.version, update_time=AgentSession.update_time, update_timestamp=AgentSession.update_timestamp)
        .execution_options(synchronize_session=False),
    )
    if held.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="来源会话已删除")


async def effective_session_model(
    db: AsyncSession,
    session: AgentSession,
    agent: AgentConfig | None,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> int | None:
    if session.model_id is not None:
        return session.model_id
    for completed_only in (True, False):
        statement = select(AgentRun.model_id).where(
            AgentRun.session_id == session.id,
            AgentRun.owner_id == session.owner_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.model_id.is_not(None),
        )
        if completed_only:
            statement = statement.where(AgentRun.state == RunState.COMPLETED)
        model_id = await db.scalar(statement.order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
        if model_id is not None:
            return model_id
    if agent is not None and agent.default_model_id is not None:
        return agent.default_model_id
    active_run = run_settings or RunRuntimeSettings()
    eligible = await list_eligible_text_models(db, default_max_output_tokens=active_run.agent_default_max_output_tokens)
    return eligible[0][0].id if eligible else None


async def requires_tools(db: AsyncSession, agent_id: int) -> bool:
    if await db.scalar(select(AgentTool.id).where(AgentTool.agent_id == agent_id).limit(1)) is not None:
        return True
    if await has_active_agent_skills(db, agent_id):
        return True
    return await has_active_agent_mcp_bindings(db, agent_id)


async def validate_session_model(
    db: AsyncSession,
    agent: AgentConfig | None,
    model_id: int | None,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> ModelCatalog:
    """无排他锁校验模型与当前对话/Agent 配置的兼容性。"""
    if model_id is None:
        raise session_model_conflict(SessionModelReason.MODEL_UNAVAILABLE, "缺少可用的已验证文本模型，请检查模型目录")
    model = await db.get(ModelCatalog, model_id)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    active_run = run_settings or RunRuntimeSettings()
    issue = check_model_eligibility(
        model,
        provider,
        max_output_tokens=agent.max_output_tokens if agent is not None else active_run.agent_default_max_output_tokens,
        thinking_mode=agent.thinking_mode if agent is not None else None,
        requires_tools=(await requires_tools(db, agent.id)) if agent is not None else False,
    )
    if issue is not None:
        raise session_model_conflict(*issue)
    assert model is not None
    return model


async def list_general_model_options(
    db: AsyncSession,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> list[SessionModelOptionOut]:
    active_run = run_settings or RunRuntimeSettings()
    rows = (
        await db.execute(
            select(ModelCatalog, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(ModelCatalog.is_deleted == 0, ProviderConnection.is_deleted == 0)
            .order_by(ModelCatalog.id)
        )
    ).all()
    result: list[SessionModelOptionOut] = []
    for model, provider in rows:
        eff_caps = effective_capabilities(model)
        if ModelCapability.TEXT not in eff_caps and not model.availability_failure:
            continue
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=active_run.agent_default_max_output_tokens,
            thinking_mode=None,
            requires_tools=False,
        )
        result.append(
            SessionModelOptionOut(
                id=model.id,
                display_name=model.display_name,
                provider_name=provider.name,
                verified_capabilities=eff_caps,
                context_window=model.context_window,
                selectable=issue is None,
                reason=issue[0] if issue else None,
                notice=issue[1] if issue else None,
            ),
        )
    result.sort(key=lambda item: (item.provider_name, item.id))
    return result


async def session_model_options(
    db: AsyncSession,
    agent: AgentConfig | None,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> list[SessionModelOptionOut]:
    if agent is None:
        return await list_general_model_options(db, run_settings=run_settings)
    rows = (
        await db.execute(
            select(ModelCatalog, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(ModelCatalog.is_deleted == 0, ProviderConnection.is_deleted == 0)
            .order_by(ModelCatalog.id)
        )
    ).all()
    needs_tools = await requires_tools(db, agent.id)
    result = []
    for model, provider in rows:
        eff_caps = effective_capabilities(model)
        if ModelCapability.TEXT not in eff_caps and not model.availability_failure:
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
                verified_capabilities=eff_caps,
                context_window=model.context_window,
                selectable=issue is None,
                reason=issue[0] if issue else None,
                notice=issue[1] if issue else None,
            ),
        )
    result.sort(key=lambda item: (item.provider_name, item.id))
    return result


async def list_available_chat_agents(
    db: AsyncSession,
    owner_id: int,
    *,
    user_role: str | None = None,
) -> list[SessionAgentOptionOut]:
    resolved_role = user_role
    if resolved_role is None:
        resolved_role = await db.scalar(select(Admin.role).where(Admin.id == owner_id, Admin.is_deleted == 0).limit(1))
    rows = (
        await db.execute(
            select(AgentConfig, ModelCatalog, ProviderConnection)
            .outerjoin(ModelCatalog, ModelCatalog.id == AgentConfig.default_model_id)
            .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(
                accessible_agent_filter(owner_id),
                AgentConfig.is_system_default.is_(False),
            )
            .order_by(AgentConfig.name, AgentConfig.id)
        )
    ).all()
    items: list[SessionAgentOptionOut] = []
    for agent, model, provider in rows:
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=agent.max_output_tokens,
            thinking_mode=agent.thinking_mode,
            requires_tools=False,
        )
        items.append(
            SessionAgentOptionOut(
                id=agent.id,
                name=agent.name,
                description=agent.description,
                enabled=agent.enabled,
                selectable=issue is None,
                reason=issue[0] if issue else None,
                notice=issue[1] if issue else None,
            )
        )
    return items


async def serialize_session_out(
    db: AsyncSession,
    session: AgentSession,
    *,
    agent: AgentConfig | None = None,
    agent_names: dict[int, str] | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    data = {
        name: getattr(session, "create_time" if name == "created_at" else "update_time" if name == "updated_at" else name)
        for name in SessionOut.model_fields
        if name not in ("approval_policy", "agent_name")
    }
    data["approval_policy"] = session_policy_output(session, run_settings=run_settings)
    resolved_agent = agent
    if session.agent_id is not None:
        if agent_names is not None and session.agent_id in agent_names:
            data["agent_name"] = agent_names[session.agent_id]
        else:
            if resolved_agent is None:
                resolved_agent = await db.get(AgentConfig, session.agent_id)
            data["agent_name"] = resolved_agent.name if resolved_agent is not None else None
    else:
        data["agent_name"] = None
    result = SessionOut.model_validate(data)
    if result.model_id is None:
        if session.agent_id is not None and resolved_agent is None:
            resolved_agent = await db.get(AgentConfig, session.agent_id)
        result.model_id = await effective_session_model(db, session, resolved_agent, run_settings=run_settings)
    return result


async def create_agent_session(
    db: AsyncSession,
    body: SessionCreateIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    default_agent = await ensure_system_default_agent(db, fallback_owner_id=owner_id)
    target_model_id: int | None = body.model_id
    if target_model_id is not None:
        await validate_session_model(db, default_agent, target_model_id, run_settings=run_settings)
    elif default_agent.default_model_id is not None:
        target_model_id = default_agent.default_model_id
    else:
        active_run = run_settings or RunRuntimeSettings()
        eligible = await list_eligible_text_models(db, default_max_output_tokens=active_run.agent_default_max_output_tokens)
        target_model_id = eligible[0][0].id if eligible else None

    session = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=default_agent.id,
        thread_id=str(uuid4()),
        model_id=target_model_id,
        title=body.title,
        archived=False,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(session)
    audit(db, "session.created", actor_id=owner_id, target_id=default_agent.id, subject=session.id)
    await db.commit()
    await db.refresh(session)
    return await serialize_session_out(db, session, agent=default_agent, run_settings=run_settings)


async def create_automation_session(
    db: AsyncSession,
    *,
    owner_id: int,
    agent_id: int | None,
    model_id: int | None,
    title: str,
    automation_id: str,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentSession:
    """为自动化创建隐藏于普通 /chat 侧栏的专属会话（不自动提交事务，由派发事务统一落库）。"""
    if agent_id is None:
        resolved_agent = await ensure_system_default_agent(db, fallback_owner_id=owner_id)
    else:
        resolved_agent = await db.get(AgentConfig, agent_id)
        if resolved_agent is None or resolved_agent.is_deleted != 0:
            raise CustomException(status_code=404, custom_code=10002, detail="目标智能体不存在或已删除")
        if not resolved_agent.enabled or not await can_invoke_agent(db, resolved_agent.id, owner_id):
            raise CustomException(status_code=409, custom_code=10005, detail="目标智能体当前不可用")
    target_model_id = model_id
    if target_model_id is None and resolved_agent.default_model_id is not None:
        target_model_id = resolved_agent.default_model_id
    if target_model_id is None:
        active_run = run_settings or RunRuntimeSettings()
        eligible = await list_eligible_text_models(db, default_max_output_tokens=active_run.agent_default_max_output_tokens)
        target_model_id = eligible[0][0].id if eligible else None
    session = AgentSession(
        id=str(uuid4()),
        owner_id=owner_id,
        agent_id=resolved_agent.id,
        thread_id=str(uuid4()),
        model_id=target_model_id,
        title=(title or "自动化运行")[:128],
        archived=False,
        automation_id=automation_id,
        hidden_in_chat=True,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(session)
    await db.flush()
    return session


async def list_agent_sessions(
    db: AsyncSession,
    owner_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
    archived: bool | None = None,
    search: str | None = None,
    include_automated: bool = False,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionPageOut:
    conditions = [
        AgentSession.owner_id == owner_id,
        AgentSession.is_deleted == 0,
    ]
    if not include_automated:
        conditions.append(AgentSession.hidden_in_chat.is_(False))
    if archived is not None:
        conditions.append(AgentSession.archived == archived)
    if search:
        conditions.append(AgentSession.title.contains(search))
    total = await db.scalar(select(func.count()).select_from(AgentSession).where(*conditions))
    items = (
        await db.scalars(
            select(AgentSession)
            .where(*conditions)
            .order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size),
        )
    ).all()
    needed_agent_ids = sorted({item.agent_id for item in items if item.agent_id is not None})
    agent_names: dict[int, str] = {}
    if needed_agent_ids:
        rows = (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(needed_agent_ids)))).all()
        agent_names = {row.id: row.name for row in rows}
    return SessionPageOut(
        items=[
            await serialize_session_out(db, item, agent_names=agent_names, run_settings=run_settings)
            for item in items
        ],
        total=total or 0,
        page=page,
        page_size=page_size,
    )


async def update_agent_session(
    db: AsyncSession,
    session_id: str,
    body: SessionUpdateIn,
    owner_id: int,
    *,
    expected_version: int,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    session = await get_visible_session(db, session_id, owner_id)
    agent: AgentConfig | None = None
    if session.agent_id is not None:
        agent = await db.get(AgentConfig, session.agent_id)
        if agent is None or not await can_read_agent_history(db, session.agent_id, owner_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="智能体不存在")
    changes = body.model_dump(exclude_unset=True)
    if any(value is None for value in changes.values()):
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="会话标题、归档状态和模型不能为空")
    if session.version != expected_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="会话版本已变化，请刷新后重试",
            data={"reason": SessionModelReason.VERSION, "version": session.version},
        )
    if "model_id" in changes:
        await ensure_session_idle(db, session)
        if session.archived or changes.get("archived") is True or (agent is not None and (agent.is_deleted != 0 or not agent.enabled)):
            raise session_model_conflict(SessionModelReason.ARCHIVED, "会话已归档或智能体不可用，不能切换模型")
        current_model_id = await effective_session_model(db, session, agent, run_settings=run_settings)
        await validate_session_model(db, agent, body.model_id, run_settings=run_settings)
        if current_model_id != body.model_id:
            audit(db, "session.model_changed", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
    if changes.get("archived") is True:
        await ensure_session_idle(db, session)
    if changes:
        result = await db.execute(
            update(AgentSession)
            .where(
                AgentSession.id == session_id,
                AgentSession.owner_id == owner_id,
                AgentSession.is_deleted == 0,
                AgentSession.version == expected_version,
            )
            .values(**changes, version=AgentSession.version + 1)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(
                status_code=412,
                error_code="ETAG_MISMATCH",
                detail="会话版本已变化，请刷新后重试",
                data={"reason": SessionModelReason.VERSION, "version": session.version},
            )
        audit(db, "session.updated", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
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
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="会话放行策略版本已变化，请刷新后重试")
    audit(db, "session.approval_revoked", actor_id=session.owner_id, target_id=session.agent_id, subject=session.id)
    await db.refresh(session)


async def delete_agent_session(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
    sandbox_sessions: async_sessionmaker[AsyncSession] | None = None,
    app_settings: AppSettings | None = None,
) -> None:
    session = await get_visible_session(db, session_id, owner_id)
    target_version = expected_version if expected_version is not None else session.version
    if session.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="会话版本已变化，请刷新后重试")
    await lock_branch_source(db, session)
    if (
        await db.scalar(
            select(AgentSession.id)
            .where(AgentSession.source_session_id == session_id, AgentSession.is_deleted == 0)
            .limit(1)
        )
        is not None
    ):
        raise CustomException(status_code=409, error_code="SESSION_HAS_BRANCHES", detail="此会话仍有分支引用，请先删除其分支或归档此会话")
    await ensure_session_idle(db, session)
    result = await db.execute(
        update(AgentSession)
        .where(
            AgentSession.id == session_id,
            AgentSession.owner_id == owner_id,
            AgentSession.is_deleted == 0,
            AgentSession.version == target_version,
        )
        .values(is_deleted=1, archived=True, version=AgentSession.version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="会话版本已变化，请刷新后重试")
    audit(db, "session.deleted", actor_id=owner_id, target_id=session.agent_id, subject=session_id)
    await db.commit()
    if sandbox_sessions is not None:
        with suppress(Exception):
            await destroy_scope_sandbox(
                sandbox_sessions,
                owner_id=owner_id,
                session_id=session_id,
                settings=app_settings,
            )


async def fork_run_to_session(
    db: AsyncSession,
    run_id: str,
    idempotency_key: str,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """直接由 run_id 分叉出新会话（使用 Idempotency-Key 派生稳定 branch UUID 实现重试幂等）。"""
    from uuid import NAMESPACE_URL, UUID, uuid5

    run = await db.get(AgentRun, run_id)
    if run is None or run.owner_id != owner_id or run.is_deleted != 0 or not run.session_id:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="运行不存在")
    try:
        branch_uuid = UUID(idempotency_key)
    except ValueError:
        branch_uuid = uuid5(NAMESPACE_URL, f"yp-fork:{owner_id}:{run_id}:{idempotency_key}")
    return await create_session_branch(
        db,
        run.session_id,
        run_id,
        SessionBranchIn(branch_id=branch_uuid),
        owner_id,
        run_settings=run_settings,
    )


async def _validate_branch_target(
    db: AsyncSession,
    source: AgentSession,
    run: AgentRun,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentConfig | None:
    agent: AgentConfig | None = None
    if source.agent_id is not None:
        agent = await db.get(AgentConfig, source.agent_id)
        if agent is None or agent.is_deleted != 0 or not agent.enabled or not await can_invoke_agent(db, source.agent_id, owner_id):
            raise branch_conflict("来源智能体已不可用")
        if run.agent_config_version != agent.version or run.model_id is None:
            raise branch_conflict("来源运行的智能体配置版本已失效")
    await validate_session_model(db, agent, run.model_id, run_settings=run_settings)
    return agent


async def _load_prior_branch_history(
    db: AsyncSession,
    source: AgentSession,
    *,
    cutoff_message_id: int,
    include_cutoff: bool,
    require_completed: bool,
) -> list[dict]:
    inherited = list(
        await db.scalar(
            select(AgentSession.branch_messages).where(AgentSession.id == source.id, AgentSession.owner_id == source.owner_id)
        )
        or []
    )
    cutoff_cond = AgentRunMessage.id <= cutoff_message_id if include_cutoff else AgentRunMessage.id < cutoff_message_id
    run_rows = (
        await db.execute(
            select(AgentRun.id, AgentRun.state)
            .join(AgentRunMessage, AgentRunMessage.run_id == AgentRun.id)
            .where(
                AgentRun.session_id == source.id,
                AgentRun.owner_id == source.owner_id,
                AgentRun.parent_run_id.is_(None),
                AgentRunMessage.role == MessageRole.USER,
                AgentRunMessage.is_deleted == 0,
                cutoff_cond,
            )
            .order_by(AgentRunMessage.id)
            .limit(MAX_HANDOFF_TURNS + 1),
        )
    ).all()
    extra_turns = 0 if include_cutoff else 1
    if len(inherited) // 2 + len(run_rows) + extra_turns > MAX_HANDOFF_TURNS:
        raise branch_conflict("来源历史超过可完整继承的轮数")
    if require_completed and any(row.state != RunState.COMPLETED for row in run_rows):
        raise branch_conflict("来源历史包含未完成运行，无法创建分支")
    ids = [row.id for row in run_rows]
    history = list(inherited)
    if ids:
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
        for row in msg_rows:
            history.append(
                {
                    "id": str(uuid4()),
                    "role": row.role,
                    "content": row.content,
                }
            )
    return history


async def _persist_branch_session(
    db: AsyncSession,
    *,
    branch_id: str,
    new_thread_id: str,
    source: AgentSession,
    run: AgentRun,
    owner_id: int,
    title: str,
    source_checkpoint_id: str,
    seeded_checkpoint_id: str | None,
    history: list[dict],
    audit_action: str,
    agent: AgentConfig | None,
    run_settings: RunRuntimeSettings | None = None,
) -> SessionOut:
    branch = AgentSession(
        id=branch_id,
        thread_id=new_thread_id,
        agent_id=source.agent_id,
        owner_id=owner_id,
        model_id=run.model_id,
        title=title[:128],
        source_session_id=source.id,
        source_checkpoint_id=source_checkpoint_id,
        source_run_id=run.id,
        committed_checkpoint_id=seeded_checkpoint_id,
        branch_messages=history,
    )
    db.add(branch)
    audit(db, audit_action, actor_id=owner_id, target_id=source.agent_id, subject=branch_id)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise branch_conflict("分支创建标识已被使用") from None
    await db.refresh(branch)
    return await serialize_session_out(db, branch, agent=agent, run_settings=run_settings)


async def _collect_visible_branch_history(
    db: AsyncSession,
    source: AgentSession,
    run: AgentRun,
) -> list[dict]:
    cutoff = await db.scalar(
        select(AgentRunMessage.id).where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.is_deleted == 0,
        )
    )
    if cutoff is None or not run.checkpoint_id or run.state != RunState.COMPLETED:
        raise branch_conflict("只能从有终态检查点的已完成回复创建分支")
    return await _load_prior_branch_history(
        db,
        source,
        cutoff_message_id=int(cutoff),
        include_cutoff=True,
        require_completed=True,
    )


async def create_session_branch(
    db: AsyncSession,
    session_id: str,
    run_id: str,
    body: SessionBranchIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """从任意已完成主运行检查点克隆完整状态创建独立分支会话（支持通用与指定 Agent 对话）。"""
    source = await get_visible_session(db, session_id, owner_id)
    run = await db.get(AgentRun, run_id)
    if run is None or run.parent_run_id is not None or (run.owner_id, run.session_id) != (owner_id, session_id):
        raise CustomException(status_code=404, custom_code=10002, detail="来源运行不存在")
    await lock_branch_source(db, source)
    branch_id = str(body.branch_id)
    existing = await db.get(AgentSession, branch_id, with_for_update=True)
    if existing is not None:
        if (existing.owner_id, existing.source_session_id, existing.source_run_id, existing.is_deleted) != (owner_id, session_id, run_id, 0):
            raise branch_conflict("分支创建标识已被使用")
        return await serialize_session_out(db, existing, run_settings=run_settings), False
    agent = await _validate_branch_target(db, source, run, owner_id, run_settings=run_settings)
    history = await _collect_visible_branch_history(db, source, run)
    new_thread_id = str(uuid4())
    try:
        seeded_checkpoint_id, _ = await fork_checkpoint_state(
            db,
            run.thread_id,
            run.checkpoint_id,
            new_thread_id,
            owner_id=owner_id,
            expected_run_id=run.id,
        )
    except Exception as exc:
        raise branch_conflict("无法读取或克隆来源检查点，请核对检查点存储") from exc
    out = await _persist_branch_session(
        db,
        branch_id=branch_id,
        new_thread_id=new_thread_id,
        source=source,
        run=run,
        owner_id=owner_id,
        title=f"{source.title[:123]} · 分支",
        source_checkpoint_id=run.checkpoint_id,
        seeded_checkpoint_id=seeded_checkpoint_id,
        history=history,
        audit_action="session.branched",
        agent=agent,
        run_settings=run_settings,
    )
    return out, True


async def fork_run_step_to_session(
    db: AsyncSession,
    run_id: str,
    checkpoint_id: str,
    idempotency_key: str,
    owner_id: int,
    *,
    step_label: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """从单次已到达终态的主运行的任意中间或终态步骤检查点分叉出独立新会话（严格仅限所有者）。"""
    clean_cp = (checkpoint_id or "").strip()
    if not clean_cp or len(clean_cp) > 128:
        raise branch_conflict("无效的步骤检查点标识")
    run = await db.get(AgentRun, run_id)
    if run is None or run.owner_id != owner_id or run.is_deleted != 0 or not run.session_id or run.parent_run_id is not None:
        raise CustomException(status_code=404, custom_code=10002, detail="来源运行不存在")
    if run.state not in TERMINAL_STATES:
        raise branch_conflict("运行尚未结束，请等待到达终态后再从步骤分叉")
    source = await get_visible_session(db, run.session_id, owner_id)
    await lock_branch_source(db, source)
    try:
        branch_uuid = UUID(idempotency_key)
    except ValueError:
        branch_uuid = uuid5(NAMESPACE_URL, f"yp-step-fork:{owner_id}:{run_id}:{clean_cp}:{idempotency_key}")
    branch_id = str(branch_uuid)
    existing = await db.get(AgentSession, branch_id, with_for_update=True)
    if existing is not None:
        if (
            existing.owner_id,
            existing.source_session_id,
            existing.source_run_id,
            existing.source_checkpoint_id,
            existing.is_deleted,
        ) != (owner_id, source.id, run.id, clean_cp, 0):
            raise branch_conflict("分支创建标识已被使用")
        return await serialize_session_out(db, existing, run_settings=run_settings), False

    agent = await _validate_branch_target(db, source, run, owner_id, run_settings=run_settings)
    current_user_msg = await db.scalar(
        select(AgentRunMessage).where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.owner_id == source.owner_id,
            AgentRunMessage.role == MessageRole.USER,
            AgentRunMessage.is_deleted == 0,
        )
    )
    if current_user_msg is None:
        raise branch_conflict("来源运行缺少用户输入记录，无法分叉")
    history = await _load_prior_branch_history(
        db,
        source,
        cutoff_message_id=int(current_user_msg.id),
        include_cutoff=False,
        require_completed=False,
    )

    new_thread_id = str(uuid4())
    try:
        seeded_checkpoint_id, forked_messages = await fork_checkpoint_state(
            db,
            run.thread_id,
            clean_cp,
            new_thread_id,
            owner_id=owner_id,
            expected_run_id=run.id,
            allow_intermediate=True,
        )
    except Exception as exc:
        raise branch_conflict("无法读取或克隆来源步骤检查点，请确认检查点可用且无未决中断") from exc

    history.append({"id": str(uuid4()), "role": MessageRole.USER.value, "content": current_user_msg.content})
    if forked_messages:
        last_msg = forked_messages[-1]
        if isinstance(last_msg, ModelResponse) and not last_msg.tool_calls:
            raw_text = last_msg.text or ""
            if raw_text.strip():
                history.append({"id": str(uuid4()), "role": MessageRole.ASSISTANT.value, "content": raw_text})

    clean_label = (step_label or "").strip()
    title = f"{source.title[:100]} · {clean_label[:22]}" if clean_label else f"{source.title[:120]} · 步骤分支"
    out = await _persist_branch_session(
        db,
        branch_id=branch_id,
        new_thread_id=new_thread_id,
        source=source,
        run=run,
        owner_id=owner_id,
        title=title,
        source_checkpoint_id=clean_cp,
        seeded_checkpoint_id=seeded_checkpoint_id,
        history=history,
        audit_action="session.step_branched",
        agent=agent,
        run_settings=run_settings,
    )
    return out, True


async def fork_run_step_from_snapshot(
    db: AsyncSession,
    run_id: str,
    step_id: str,
    idempotency_key: str,
    actor_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """校验步骤快照归属并从对应 RunStepSnapshot 检查点分叉出独立新会话（严格仅限所有者）。"""
    snapshot = await db.scalar(
        select(RunStepSnapshot).where(
            RunStepSnapshot.id == step_id,
            RunStepSnapshot.run_id == run_id,
            RunStepSnapshot.owner_id == actor_id,
            RunStepSnapshot.is_deleted == 0,
        )
    )
    if snapshot is None:
        raise CustomException(status_code=404, custom_code=10002, detail="步骤快照不存在")
    if snapshot.pending_interrupt_json is not None:
        raise branch_conflict("该步骤存在未决中断，暂不支持直接分叉")
    return await fork_run_step_to_session(
        db,
        run_id,
        snapshot.id,
        idempotency_key,
        actor_id,
        step_label=f"{snapshot.node_name} #{snapshot.step_index}",
        run_settings=run_settings,
    )


async def validate_session_attachments(
    db: AsyncSession,
    session_id: str,
    owner_id: int,
    *,
    artifact_ids: list[str],
    context_artifact_ids: list[str],
    artifact_settings: ArtifactStorageSettings | None = None,
) -> SessionAttachmentValidateOut:
    """按当前会话生效模型校验本轮附件及模型上下文配额。"""
    session = await get_visible_session(db, session_id, owner_id)
    agent = await get_usable_agent(db, session.agent_id, owner_id)
    model_id = await effective_session_model(db, session, agent)
    model = await db.get(ModelCatalog, model_id) if model_id is not None else None
    if model is None:
        raise CustomException(status_code=409, custom_code=10005, detail="当前会话尚未配置可用模型")
    try:
        artifacts = await uploaded_artifacts(db, owner_id, artifact_ids)
        context_bytes = await check_context_files(
            artifacts,
            set(context_artifact_ids),
            supports_vision=ModelCapability.VISION in (model.verified_capabilities or []),
            settings=artifact_settings,
        )
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    except ArtifactConflictError as exc:
        raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
    except ArtifactTooLargeError as exc:
        raise CustomException(status_code=413, custom_code=10005, detail=str(exc)) from None
    except ArtifactError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    return SessionAttachmentValidateOut(
        valid=True,
        artifact_count=len(artifacts),
        context_bytes=context_bytes,
    )
