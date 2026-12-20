from collections.abc import Mapping
from enum import StrEnum
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, InterruptState, RunState, SessionModelReason, SessionSubmissionReason, TaskIntentKind
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import CanonicalTaskIntent, SessionRunCreateIn
from app.schemas.task_list import (
    activate_session_task,
    build_fresh_task_snapshot,
    mark_session_active_task_cancelled,
    pause_session_active_task,
    prepare_inherited_task_list,
    prepare_resumed_task_list,
)
from app.services.agents.service import (
    agent_requires_tools,
    can_invoke_agent,
    ensure_user_default_agent,
    extract_published_agent_mcp_connections,
    extract_published_agent_skill_ids,
    normalize_delegation_card,
    project_agent_for_consumer,
    render_agent_prompt,
    resolve_direct_agent_workspace_mode,
)
from app.services.artifacts.codecs import (
    ArtifactConflictError,
    ArtifactError,
    ArtifactNotFoundError,
    ArtifactTooLargeError,
)
from app.services.artifacts.context import (
    IMAGE_CONTEXT_MEDIA_TYPES,
    check_context_files,
    save_run_attachments,
    uploaded_artifacts,
)
from app.services.projects.service import ProjectSummary, get_owned_project_summary, touch_project_activity
from app.services.providers.availability import check_model_eligibility, effective_capabilities
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    RunConflictError,
    SubmissionLookupStatus,
    create_run,
    get_event_seq,
    lookup_run_by_request_key,
)
from app.services.runtime.queries import load_run_user_message_and_attachments
from app.services.runtime.streaming.bus import notify_run_event, notify_worker_wakeup
from app.services.sessions.delegation import detach_delegation_for_new_main_run
from app.services.sessions.inbox import (
    INBOX_STATE_CLAIMED,
    INBOX_STATE_DISPATCHED,
    INBOX_STATE_EXPIRED,
    INBOX_STATE_PENDING,
)
from app.services.sessions.service import (
    effective_session_model,
    get_visible_session,
    load_session_task_archive_record,
    session_model_conflict,
    validate_session_model,
)
from app.services.skills.bindings import snapshot_run_skills
from app.services.tools.bindings import snapshot_run_tools


def _auto_title(message: str) -> str:
    cleaned = " ".join(message.strip().split())
    return cleaned[:40] if cleaned else "新对话"


class _SavedTaskIntentState(StrEnum):
    """sequence=1 事件中 submitted_task_intent 的三态解析结果。"""

    MISSING = "missing"
    VALID = "valid"
    CORRUPTED = "corrupted"


def _parse_saved_task_intent(seq1_details: Any) -> tuple[_SavedTaskIntentState, CanonicalTaskIntent | None]:
    """显式区分历史缺失、新记录合法与新记录损坏三态，损坏记录一律 fail-closed 禁止降级到旧记录推断。"""
    if seq1_details is None:
        return _SavedTaskIntentState.MISSING, None
    if not isinstance(seq1_details, Mapping):
        return _SavedTaskIntentState.CORRUPTED, None
    if "submitted_task_intent" not in seq1_details:
        return _SavedTaskIntentState.MISSING, None
    parsed = CanonicalTaskIntent.from_event_dict(seq1_details["submitted_task_intent"])
    if parsed is None:
        return _SavedTaskIntentState.CORRUPTED, None
    return _SavedTaskIntentState.VALID, parsed


def _matches_legacy_task_intent(run: AgentRun, incoming_intent: CanonicalTaskIntent) -> bool:
    """历史无 sequence=1 `submitted_task_intent` 旧记录的保守单向兼容判据。

    - RESUME(T): 仅当 run.task_list.task_id == T 时放行；
    - START_NEW: 仅当 run.task_list.task_id == f"task-{run.id}"（旧版 start_new_task 确定性标记）时放行；
    - CONTINUE: 若存在旧版 start_new_task 确定性标记则拒绝，否则保守放行。
    退出判据：当所有早于 Issue #46 落库、缺少 `sequence=1` `details.submitted_task_intent` 的历史运行
    离开幂等重放保留窗口后，可直接删除本回退函数并要求强制严格匹配 `submitted_task_intent`。
    """
    saved_task_id = run.task_list.get("task_id") if isinstance(run.task_list, Mapping) else None
    legacy_fresh_marker = f"task-{run.id}"
    if incoming_intent.mode == TaskIntentKind.RESUME:
        return isinstance(saved_task_id, str) and saved_task_id == incoming_intent.resume_task_id
    if incoming_intent.mode == TaskIntentKind.START_NEW:
        return isinstance(saved_task_id, str) and saved_task_id == legacy_fresh_marker
    return saved_task_id != legacy_fresh_marker


async def matching_retry(db: AsyncSession, owner_id: int, session_id: str, body: SessionRunCreateIn) -> AgentRun | None:
    incoming_intent = body.canonical_task_intent()

    async def _is_equivalent(run: AgentRun) -> bool:
        message, saved_references = await load_run_user_message_and_attachments(db, run.id)
        saved_artifacts = [item.artifact_id for item in saved_references]
        saved_context = {item.artifact_id for item in saved_references if item.included_in_context}
        is_direct_single_match = len(body.mentioned_agent_ids) == 1 and run.agent_id == body.mentioned_agent_ids[0] and not run.mentioned_agent_ids
        mentions_match = is_direct_single_match or ([int(item) for item in (run.mentioned_agent_ids or ())] == body.mentioned_agent_ids)
        model_match = is_direct_single_match or body.model_id is None or run.model_id == body.model_id

        seq1_details = await db.scalar(
            select(AgentRunEvent.details).where(
                AgentRunEvent.run_id == run.id,
                AgentRunEvent.sequence == 1,
                AgentRunEvent.is_deleted == 0,
            )
        )
        intent_state, saved_intent = _parse_saved_task_intent(seq1_details)
        if intent_state == _SavedTaskIntentState.VALID:
            intent_match = saved_intent == incoming_intent
        elif intent_state == _SavedTaskIntentState.MISSING:
            intent_match = _matches_legacy_task_intent(run, incoming_intent)
        else:
            intent_match = False
        return not (
            run.session_id != session_id
            or not model_match
            or message is None
            or message.content != body.input_text
            or run.require_mcp_approval != body.require_mcp_approval
            or (body.thinking_mode is not None and run.agent_thinking_mode != body.thinking_mode.value)
            or not mentions_match
            or not intent_match
            or saved_artifacts != body.artifact_ids
            or saved_context != set(body.context_artifact_ids)
        )

    lookup = await lookup_run_by_request_key(db, owner_id=owner_id, request_key=body.request_key, is_equivalent=_is_equivalent)
    if lookup.status == SubmissionLookupStatus.NEW:
        return None
    if lookup.status == SubmissionLookupStatus.WITHDRAWN:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="该提交键对应的运行已撤销，请使用新的幂等键提交",
            data={"reason": SessionSubmissionReason.REQUEST_WITHDRAWN},
        )
    if lookup.status == SubmissionLookupStatus.CONFLICT:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="同一提交键的会话、模型、输入、附件、产物或任务操作意图设置不一致",
            data={"reason": SessionSubmissionReason.REQUEST_CONFLICT},
        )
    return lookup.run


async def _resolve_direct_mentioned_specialist(
    db: AsyncSession,
    target_id: int,
    *,
    owner_id: int,
    lead_agent_id: int,
    fallback_model: ModelCatalog,
    thinking_mode_override: str | None = None,
) -> tuple[AgentConfig, ModelCatalog, str]:
    """校验个人通用会话中 @单一专职直答的目标智能体、有效模型与工作区隔离模式。"""
    raw_agent = await db.get(AgentConfig, target_id)
    if raw_agent is None or raw_agent.is_deleted != 0 or not await can_invoke_agent(db, target_id, owner_id):
        if raw_agent is not None and raw_agent.is_deleted == 0 and not raw_agent.enabled and raw_agent.owner_id == owner_id:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{raw_agent.name}」已停用，无法直达调用")
        raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
    target_agent = project_agent_for_consumer(raw_agent, is_owner=(raw_agent.owner_id == owner_id))
    if target_agent.is_system_default or target_agent.id == lead_agent_id:
        raise CustomException(status_code=400, custom_code=10006, detail="不能 @ 平台默认主控智能体本身")
    if not target_agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{target_agent.name}」已停用，无法直达调用")

    effective_thinking = thinking_mode_override or target_agent.thinking_mode
    needs_tools = await agent_requires_tools(db, target_agent.id, agent=target_agent, actor_id=owner_id)
    if target_agent.default_model_id is not None:
        target_model = await db.get(ModelCatalog, target_agent.default_model_id)
        target_provider = await db.get(ProviderConnection, target_model.provider_id) if target_model is not None else None
    else:
        target_model = fallback_model
        target_provider = await db.get(ProviderConnection, target_model.provider_id)
    issue = check_model_eligibility(
        target_model,
        target_provider,
        max_output_tokens=target_agent.max_output_tokens,
        thinking_mode=effective_thinking,
        requires_tools=needs_tools,
    )
    if issue is not None or target_model is None:
        detail = issue[1] if issue is not None else "模型不存在"
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail=f"智能体「{target_agent.name}」默认模型当前不可用：{detail}",
        )

    ws_mode = resolve_direct_agent_workspace_mode(target_agent, owner_id=owner_id)
    return target_agent, target_model, ws_mode


async def _validate_mentioned_agents(
    db: AsyncSession,
    mentioned_agent_ids: list[int],
    *,
    owner_id: int,
    lead_agent_id: int,
    session_model: ModelCatalog,
) -> None:
    if not mentioned_agent_ids:
        return
    if ModelCapability.TOOLS not in effective_capabilities(session_model):
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="当前对话模型未验证工具调用能力，无法调度 @ 指定的智能体，请切换支持工具调用的模型",
        )
    raw_agents = list((await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(mentioned_agent_ids)))).all())
    by_id = {agent.id: agent for agent in raw_agents}
    session_provider = await db.get(ProviderConnection, session_model.provider_id)

    projected_agents: list[AgentConfig] = []
    for target_id in mentioned_agent_ids:
        raw_agent = by_id.get(target_id)
        if raw_agent is None:
            raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
        if raw_agent.is_deleted != 0 or not await can_invoke_agent(db, target_id, owner_id):
            if raw_agent.is_deleted == 0 and not raw_agent.enabled and raw_agent.owner_id == owner_id:
                raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{raw_agent.name}」已停用，无法委派")
            raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
        target_agent = project_agent_for_consumer(raw_agent, is_owner=(raw_agent.owner_id == owner_id))
        if target_agent.is_system_default or target_agent.id == lead_agent_id:
            raise CustomException(status_code=400, custom_code=10006, detail="不能 @ 平台默认主控智能体本身")
        if not target_agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{target_agent.name}」已停用，无法委派")
        if normalize_delegation_card(target_agent.delegation_card)["delegation_mode"] == AgentDelegationMode.DISABLED.value:
            raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{target_agent.name}」已禁止作为子代理委派")
        projected_agents.append(target_agent)

    explicit_model_ids = sorted({a.default_model_id for a in projected_agents if a.default_model_id is not None})
    models_map = {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(explicit_model_ids)))).all()} if explicit_model_ids else {}
    provider_ids = sorted({m.provider_id for m in models_map.values() if m.provider_id})
    providers_map = (
        {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(provider_ids)))).all()} if provider_ids else {}
    )

    for target_agent in projected_agents:
        if target_agent.default_model_id is None:
            target_model: ModelCatalog | None = session_model
            target_provider: ProviderConnection | None = session_provider
        else:
            target_model = models_map.get(target_agent.default_model_id)
            target_provider = providers_map.get(target_model.provider_id) if target_model is not None else None
        issue = check_model_eligibility(
            target_model,
            target_provider,
            max_output_tokens=target_agent.max_output_tokens,
            thinking_mode=target_agent.thinking_mode,
            requires_tools=False,
        )
        if issue is not None:
            raise CustomException(
                status_code=409,
                custom_code=10005,
                detail=f"智能体「{target_agent.name}」默认模型当前不可用：{issue[1]}",
            )


async def create_session_run(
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
    redis_enabled: bool = False,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    require_explicit_agent: bool = False,
) -> AgentRun:
    """无全局排他锁地完成附件 I/O 预检、@ 专职智能体校验与乐观 CAS 提交建 Run（全量统一走系统默认主控管道）。"""
    owner_id = actor.id
    session = await get_visible_session(db, session_id, owner_id)
    context_ids = set(body.context_artifact_ids)
    existing = await matching_retry(db, owner_id, session_id, body)
    if existing is not None:
        return existing

    agent: AgentConfig | None = await db.get(AgentConfig, session.agent_id) if session.agent_id is not None else None
    if agent is None or agent.is_deleted != 0:
        if require_explicit_agent and session.agent_id is not None:
            raise CustomException(status_code=404, custom_code=10002, detail="绑定的智能体已删除")
        agent = await ensure_user_default_agent(db, owner_id)
    elif not await can_invoke_agent(db, agent.id, owner_id):
        if agent.owner_id == owner_id and not agent.enabled:
            raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    else:
        agent = project_agent_for_consumer(agent, is_owner=(agent.owner_id == owner_id))
    if not agent.enabled:
        raise CustomException(status_code=409, custom_code=10005, detail="智能体不可用")
    if session.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="会话已归档，请先取消归档")
    project: ProjectSummary | None = None
    if session.project_id is not None:
        project = await get_owned_project_summary(db, session.project_id, owner_id, require_unarchived=True)
    if body.expected_session_version is not None and session.version != body.expected_session_version:
        raise session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)

    active_run = run_settings or RunRuntimeSettings()
    model_id = await effective_session_model(db, session, agent, run_settings=active_run)
    if body.model_id is not None and body.model_id != model_id:
        raise session_model_conflict(SessionModelReason.SELECTION, "会话模型已变化，请刷新后重试", version=session.version)
    model = await validate_session_model(db, agent, model_id, run_settings=active_run)

    is_direct_single_mention = bool(agent.is_system_default) and len(body.mentioned_agent_ids) == 1
    run_agent = agent
    run_model = model
    run_workspace_mode = AgentWorkspaceMode.SHARED.value
    run_mentioned_ids = list(body.mentioned_agent_ids)

    if is_direct_single_mention:
        run_agent, run_model, run_workspace_mode = await _resolve_direct_mentioned_specialist(
            db,
            body.mentioned_agent_ids[0],
            owner_id=owner_id,
            lead_agent_id=agent.id,
            fallback_model=model,
            thinking_mode_override=(body.thinking_mode.value if body.thinking_mode is not None else None),
        )
        run_mentioned_ids = []
    else:
        await _validate_mentioned_agents(
            db,
            body.mentioned_agent_ids,
            owner_id=owner_id,
            lead_agent_id=agent.id,
            session_model=model,
        )

    # 先在无写锁阶段完成附件读取与提取预检，严禁在持有数据库行锁期间做外部 I/O
    run_model_supports_vision = ModelCapability.VISION in effective_capabilities(run_model)
    try:
        artifacts = await uploaded_artifacts(db, owner_id, body.artifact_ids)
        if artifacts:
            if (
                is_direct_single_mention
                and not run_model_supports_vision
                and any(item.id in context_ids and item.media_type in IMAGE_CONTEXT_MEDIA_TYPES for item in artifacts)
            ):
                raise CustomException(
                    status_code=409,
                    custom_code=10005,
                    detail=f"专职智能体「{run_agent.name}」有效模型不支持识图，无法直接处理图片附件",
                )
            check_context_files(
                artifacts,
                context_ids,
                supports_vision=run_model_supports_vision,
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

    resumed_task_snapshot: dict[str, Any] | None = None
    if body.resume_task_id is not None:
        archived_task = await load_session_task_archive_record(db, session_id, body.resume_task_id)
        if archived_task is None:
            raise CustomException(
                status_code=404,
                custom_code=10002,
                detail=f"未找到可恢复的历史任务：{body.resume_task_id}",
            )
        resumed_task_snapshot = prepare_resumed_task_list(archived_task)
        if resumed_task_snapshot is None:
            raise CustomException(
                status_code=409,
                custom_code=10005,
                detail=f"历史任务 {body.resume_task_id} 无可恢复内容",
            )

    thread_id = session.thread_id
    frozen_prompt = (
        render_agent_prompt(
            run_agent.system_prompt or "",
            agent_name=run_agent.name,
            user_name=actor.username,
            enabled_variables=run_agent.prompt_variables,
        )
        if run_agent.prompt_variables
        else run_agent.system_prompt
    )
    options: dict[str, Any] = dict(
        agent_id=run_agent.id,
        session_id=session_id,
        thread_id=thread_id,
        model_id=run_model.id,
        input_text=body.input_text,
        request_key=body.request_key,
        require_mcp_approval=body.require_mcp_approval,
        agent_config_version=run_agent.version,
        agent_system_prompt=frozen_prompt,
        agent_temperature=run_agent.temperature,
        agent_max_output_tokens=run_agent.max_output_tokens,
        agent_thinking_mode=(body.thinking_mode.value if body.thinking_mode is not None else run_agent.thinking_mode),
        agent_builtin_capabilities=list(run_agent.builtin_capabilities or []),
        workspace_mode=run_workspace_mode,
        mentioned_agent_ids=run_mentioned_ids,
        model_timeout_seconds=run_agent.model_timeout_seconds,
        tool_timeout_seconds=run_agent.tool_timeout_seconds,
        automation_id=automation_id,
        automation_approval_policy=automation_approval_policy,
        project_id=project.id if project is not None else None,
        project_instructions=project.instructions if project is not None else None,
    )

    session_updates: dict = {
        "version": AgentSession.version + 1,
        "thread_id": thread_id,
        "model_id": model.id,
        "agent_id": agent.id,
    }
    if automation_id is None and session.hidden_in_chat:
        session_updates["hidden_in_chat"] = False
    if session.title == "新对话" and session.source_session_id is None:
        has_prior = await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session_id).limit(1))
        if has_prior is None:
            session_updates["title"] = _auto_title(body.input_text)

    detached_run_id: str | None = None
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
            .values(**session_updates)
            .execution_options(synchronize_session=False),
        )
        if claim.rowcount != 1:
            raise RunConflictError("会话已变化")

        current_cancel_epoch = int(session.cancel_epoch or 0)
        if current_cancel_epoch > 0:
            # 用户开启新对话轮次时严格按作用域 cancel_epoch 清理旧世代残余收件箱事件（不再依赖时间戳比较）
            await db.execute(
                update(SessionInboxEvent)
                .where(
                    SessionInboxEvent.session_id == session_id,
                    SessionInboxEvent.state.in_((INBOX_STATE_PENDING, INBOX_STATE_CLAIMED, INBOX_STATE_DISPATCHED)),
                    SessionInboxEvent.is_deleted == 0,
                    SessionInboxEvent.cancel_epoch < current_cancel_epoch,
                )
                .values(
                    state=INBOX_STATE_EXPIRED,
                    lease_token=None,
                    lease_expires_at=None,
                    update_time=shanghai_now(naive=True),
                )
                .execution_options(synchronize_session=False)
            )

        active_mains = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.session_id == session_id,
                        AgentRun.is_deleted == 0,
                        AgentRun.parent_run_id.is_(None),
                        AgentRun.state.not_in(TERMINAL_STATES),
                    )
                    .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
                )
            ).all()
        )
        allow_thread_queue = False
        if len(active_mains) == 1 and active_mains[0].state == RunState.INTERRUPTED:
            has_deleg_intr = (
                await db.scalar(
                    select(RunInterrupt.id)
                    .where(
                        RunInterrupt.run_id == active_mains[0].id,
                        RunInterrupt.kind == InterruptKind.DELEGATION,
                        RunInterrupt.state == InterruptState.PENDING,
                        RunInterrupt.is_deleted == 0,
                    )
                    .limit(1)
                )
            ) is not None
            if has_deleg_intr:
                try:
                    detached = await detach_delegation_for_new_main_run(db, session)
                    if detached is not None:
                        detached_run_id = detached.id
                except RunConflictError:
                    allow_thread_queue = True
            else:
                allow_thread_queue = True
        elif active_mains:
            allow_thread_queue = True

        canonical_intent = body.canonical_task_intent()
        run = await create_run(
            db,
            owner_id,
            **options,
            cancel_epoch=current_cancel_epoch,
            allow_thread_queue=allow_thread_queue,
            initial_event_details={"submitted_task_intent": canonical_intent.to_event_dict()},
            run_settings=active_run,
        )
        updated_session_ledger: dict[str, Any] | None = None
        should_update_ledger = False
        if resumed_task_snapshot is not None and body.resume_task_id is not None:
            run.task_list = resumed_task_snapshot
            updated_session_ledger = activate_session_task(
                session.task_ledger_json if isinstance(session.task_ledger_json, dict) else None,
                body.resume_task_id,
                resumed_task_snapshot,
                run_id=run.id,
            )
            should_update_ledger = True
        elif body.start_new_task:
            run.task_list = build_fresh_task_snapshot(f"task-{run.id}")
            if isinstance(session.task_ledger_json, dict):
                updated_session_ledger = pause_session_active_task(session.task_ledger_json)
                should_update_ledger = True
        elif run.task_list is None:
            prior_main_state = await db.scalar(
                select(AgentRun.state)
                .where(
                    AgentRun.session_id == session_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != run.id,
                    AgentRun.is_deleted == 0,
                    AgentRun.state.in_(TERMINAL_STATES),
                )
                .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
                .limit(1)
            )
            if prior_main_state == RunState.CANCELLED:
                if isinstance(session.task_ledger_json, dict):
                    cleared = mark_session_active_task_cancelled(session.task_ledger_json)
                    if cleared != session.task_ledger_json:
                        updated_session_ledger = cleared
                        should_update_ledger = True
            elif isinstance(session.task_ledger_json, dict):
                seeded_ledger = prepare_inherited_task_list(
                    session.task_ledger_json,
                    prior_main_state or RunState.COMPLETED,
                )
                if seeded_ledger is not None:
                    run.task_list = seeded_ledger
        if should_update_ledger:
            await db.execute(
                update(AgentSession)
                .where(AgentSession.id == session_id, AgentSession.is_deleted == 0)
                .values(task_ledger_json=updated_session_ledger)
                .execution_options(synchronize_session=False)
            )
            session.task_ledger_json = updated_session_ledger
        run.ag_ui_run_id = protocol_run_id
        if protocol_user_message_id is not None:
            user_message = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
            if user_message is not None:
                user_message.ag_ui_message_id = protocol_user_message_id
        is_shared_consumer = run_agent.owner_id != owner_id
        pub_skill_ids = extract_published_agent_skill_ids(run_agent) if is_shared_consumer else None
        pub_mcp_conns = extract_published_agent_mcp_connections(run_agent) if is_shared_consumer else None
        await snapshot_run_skills(
            db,
            run.id,
            run_agent.id,
            owner_id,
            extra_skill_ids=body.skill_ids,
            agent_owner_id=run_agent.owner_id,
            override_skill_ids=pub_skill_ids,
        )
        await snapshot_run_tools(
            db,
            run.id,
            run_agent.id,
            owner_id,
            settings=mcp_settings,
            override_bindings=pub_mcp_conns,
        )
        if artifacts:
            await save_run_attachments(db, run.id, artifacts, context_ids)
        if project is not None:
            await touch_project_activity(db, project.id, owner_id)
        if commit:
            await db.commit()
            if detached_run_id is not None:
                detached_seq = await get_event_seq(db, detached_run_id)
                await notify_run_event(detached_run_id, detached_seq, terminal=True, redis_enabled=redis_enabled)
            await notify_worker_wakeup("session_run_created", redis_enabled=redis_enabled)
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
