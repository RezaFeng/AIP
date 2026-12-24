# -*- coding: utf-8 -*-
"""会话轮次提交与执行入口：幂等校验、@ 专职校验、附件预检与乐观 CAS 建 Run。"""

from collections.abc import Mapping
import re
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import SessionModelReason, SessionSubmissionReason
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.models.session import AgentSession, SessionInboxEvent
from app.schemas.agent_session import CanonicalTaskIntent, SessionRunCreateIn
from app.schemas.artifact import normalize_annotation_inputs, normalize_annotations_for_storage, summarize_artifact_annotations
from app.schemas.task_list import prepare_resumed_task_list
import app.services.agents.service as _ag
from app.services.artifacts.access import load_annotatable_artifacts
from app.services.artifacts.codecs import ArtifactConflictError, ArtifactError, ArtifactNotFoundError, ArtifactTooLargeError
from app.services.artifacts.context import IMAGE_CONTEXT_MEDIA_TYPES, check_context_files, merge_annotated_artifacts, uploaded_artifacts
from app.services.projects.service import get_owned_project_summary, touch_project_activity
from app.services.providers.availability import check_model_eligibility, effective_capabilities
from app.services.runtime.lifecycle import TERMINAL_STATES, RunConflictError, SubmissionLookupStatus, lookup_run_by_request_key
from app.services.runtime.queries import load_run_user_message_and_attachments
from app.services.runtime.streaming.bus import notify_worker_wakeup
from app.services.sessions.inbox import INBOX_STATE_CLAIMED, INBOX_STATE_DISPATCHED, INBOX_STATE_EXPIRED, INBOX_STATE_PENDING
import app.services.sessions.service as _svc

_ARTIFACT_EXC_STATUS = (
    (ArtifactNotFoundError, 404, 10002),
    (ArtifactConflictError, 409, 10005),
    (ArtifactTooLargeError, 413, 10005),
    (ArtifactError, 400, 10006),
)
_RETRY_CONFLICTS = {
    SubmissionLookupStatus.WITHDRAWN: ("该提交键对应的运行已撤销，请使用新的幂等键提交", SessionSubmissionReason.REQUEST_WITHDRAWN),
    SubmissionLookupStatus.CONFLICT: ("同一提交键的会话、模型、输入、附件或任务意图不一致", SessionSubmissionReason.REQUEST_CONFLICT),
}


def _conflict(detail: str, data: dict[str, Any] | None = None) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail, data=data)


async def _resolve_text_mentioned_agent_ids(
    db: AsyncSession,
    input_text: str,
    *,
    owner_id: int,
    lead_agent_id: int | None,
) -> list[int]:
    if not input_text or "@" not in input_text:
        return []
    page = await _ag.list_owned_agents(db, owner_id, 1, 200, enabled=True, scope="usable")
    candidates = [
        item for item in page.items if item.enabled and not item.is_system_default and (lead_agent_id is None or item.id != lead_agent_id) and item.name.strip()
    ]
    if not candidates:
        return []
    # 最长名称优先，避免短前缀智能体名抢占长名匹配
    candidates.sort(key=lambda a: (-len(a.name), a.id))
    by_name: dict[str, int] = {}
    for item in candidates:
        by_name.setdefault(item.name, int(item.id))
    pattern = re.compile(r"(?:^|(?<![a-zA-Z0-9._-]))@(" + "|".join(re.escape(name) for name in by_name) + r")")
    resolved: list[int] = []
    for match in pattern.finditer(input_text):
        aid = by_name[match.group(1)]
        if aid not in resolved:
            resolved.append(aid)
            if len(resolved) >= 8:
                break
    return resolved


async def matching_retry(db: AsyncSession, owner_id: int, session_id: str, body: SessionRunCreateIn) -> AgentRun | None:
    incoming_intent = body.canonical_task_intent()

    async def _is_equivalent(run: AgentRun) -> bool:
        msg, refs = await load_run_user_message_and_attachments(db, run.id)
        expected_mentions = list(body.mentioned_agent_ids)
        if not expected_mentions and "@" in body.input_text:
            expected_mentions = await _resolve_text_mentioned_agent_ids(db, body.input_text, owner_id=owner_id, lead_agent_id=None)
        is_direct = len(expected_mentions) == 1 and run.agent_id == expected_mentions[0] and not run.mentioned_agent_ids
        seq1 = await db.scalar(select(AgentRunEvent.details).where(AgentRunEvent.run_id == run.id, AgentRunEvent.sequence == 1, AgentRunEvent.is_deleted == 0))
        has_intent = isinstance(seq1, Mapping) and "submitted_task_intent" in seq1
        intent_ok = (
            CanonicalTaskIntent.from_event_dict(seq1["submitted_task_intent"]) == incoming_intent if has_intent else (seq1 is None or isinstance(seq1, Mapping))
        )
        expected_artifact_ids = list(dict.fromkeys([*body.artifact_ids, *(a.artifact_id for a in body.annotations)]))
        actual_ctx = {r.artifact_id for r in refs if r.included_in_context}
        explicit_ctx = set(body.context_artifact_ids)
        ann_ids = {a.artifact_id for a in body.annotations}
        return (
            run.session_id == session_id
            and (is_direct or body.model_id is None or run.model_id == body.model_id)
            and msg is not None
            and msg.content == body.input_text
            and normalize_annotation_inputs(msg.annotations) == normalize_annotation_inputs(body.annotations)
            and run.require_mcp_approval == body.require_mcp_approval
            and (body.thinking_mode is None or run.agent_thinking_mode == body.thinking_mode.value)
            and (is_direct or [int(x) for x in (run.mentioned_agent_ids or ())] == expected_mentions)
            and intent_ok
            and [r.artifact_id for r in refs] == expected_artifact_ids
            and explicit_ctx <= actual_ctx
            and (actual_ctx - explicit_ctx) <= ann_ids
        )

    lookup = await lookup_run_by_request_key(db, owner_id=owner_id, request_key=body.request_key, is_equivalent=_is_equivalent)
    if lookup.status == SubmissionLookupStatus.NEW:
        return None
    if err := _RETRY_CONFLICTS.get(lookup.status):
        raise _conflict(err[0], {"reason": err[1]})
    return lookup.run


async def _load_invokable_specialist(db: AsyncSession, target_id: int, raw: AgentConfig | None, *, owner_id: int, lead_agent_id: int, verb: str) -> AgentConfig:
    if raw is None or raw.is_deleted != 0 or not await _ag.can_invoke_agent(db, target_id, owner_id):
        if raw is not None and raw.is_deleted == 0 and not raw.enabled and raw.owner_id == owner_id:
            raise _conflict(f"智能体「{raw.name}」已停用，无法{verb}")
        raise CustomException(status_code=404, custom_code=10002, detail="指定的智能体不存在或无权访问")
    agent = _ag.project_agent_for_consumer(raw, is_owner=(raw.owner_id == owner_id))
    if agent.is_system_default or agent.id == lead_agent_id:
        raise CustomException(status_code=400, custom_code=10006, detail="不能 @ 平台默认主控智能体本身")
    if not agent.enabled:
        raise _conflict(f"智能体「{agent.name}」已停用，无法{verb}")
    return agent


def _assert_specialist_model_ok(
    agent: AgentConfig, model: ModelCatalog | None, provider: ProviderConnection | None, *, thinking_mode: str, requires_tools: bool
) -> ModelCatalog:
    issue = check_model_eligibility(model, provider, max_output_tokens=agent.max_output_tokens, thinking_mode=thinking_mode, requires_tools=requires_tools)
    if issue is not None or model is None:
        raise _conflict(f"智能体「{agent.name}」默认模型当前不可用：{issue[1] if issue else '模型不存在'}")
    return model


async def _resolve_direct_mentioned_specialist(
    db: AsyncSession, target_id: int, *, owner_id: int, lead_agent_id: int, fallback_model: ModelCatalog, thinking_mode_override: str | None = None
) -> tuple[AgentConfig, ModelCatalog, str]:
    agent = await _load_invokable_specialist(
        db, target_id, await db.get(AgentConfig, target_id), owner_id=owner_id, lead_agent_id=lead_agent_id, verb="直达调用"
    )
    model = await db.get(ModelCatalog, agent.default_model_id) if agent.default_model_id is not None else fallback_model
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    req_tools = await _ag.agent_requires_tools(db, agent.id, agent=agent, actor_id=owner_id)
    ok_model = _assert_specialist_model_ok(agent, model, provider, thinking_mode=thinking_mode_override or agent.thinking_mode, requires_tools=req_tools)
    return agent, ok_model, _ag.resolve_direct_agent_workspace_mode(agent, owner_id=owner_id)


async def _validate_mentioned_agents(
    db: AsyncSession, mentioned_agent_ids: list[int], *, owner_id: int, lead_agent_id: int, session_model: ModelCatalog
) -> None:
    if not mentioned_agent_ids:
        return
    if ModelCapability.TOOLS not in effective_capabilities(session_model):
        raise _conflict("当前对话模型未验证工具调用能力，无法调度 @ 指定的智能体")
    by_id = {a.id: a for a in (await db.scalars(select(AgentConfig).where(AgentConfig.id.in_(mentioned_agent_ids)))).all()}
    projected: list[AgentConfig] = []
    for tid in mentioned_agent_ids:
        ag = await _load_invokable_specialist(db, tid, by_id.get(tid), owner_id=owner_id, lead_agent_id=lead_agent_id, verb="委派")
        if _ag.normalize_delegation_card(ag.delegation_card)["delegation_mode"] == AgentDelegationMode.DISABLED.value:
            raise _conflict(f"智能体「{ag.name}」已禁止作为子代理委派")
        projected.append(ag)
    mids = sorted({a.default_model_id for a in projected if a.default_model_id is not None})
    models = {m.id: m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(mids)))).all()} if mids else {}
    pids = sorted({m.provider_id for m in models.values() if m.provider_id})
    provs = {p.id: p for p in (await db.scalars(select(ProviderConnection).where(ProviderConnection.id.in_(pids)))).all()} if pids else {}
    session_prov = await db.get(ProviderConnection, session_model.provider_id)
    for ag in projected:
        m = session_model if ag.default_model_id is None else models.get(ag.default_model_id)
        p = session_prov if ag.default_model_id is None else (provs.get(m.provider_id) if m is not None else None)
        _assert_specialist_model_ok(ag, m, p, thinking_mode=ag.thinking_mode, requires_tools=False)


async def _resolve_session_agent(db: AsyncSession, session: AgentSession, owner_id: int, require_explicit_agent: bool) -> AgentConfig:
    agent = await db.get(AgentConfig, session.agent_id) if session.agent_id is not None else None
    if agent is None or agent.is_deleted != 0:
        if require_explicit_agent and session.agent_id is not None:
            raise CustomException(status_code=404, custom_code=10002, detail="绑定的智能体已删除")
        agent = await _ag.ensure_user_default_agent(db, owner_id)
    elif not await _ag.can_invoke_agent(db, agent.id, owner_id):
        if agent.owner_id == owner_id and not agent.enabled:
            raise _conflict("智能体不可用")
        raise CustomException(status_code=404, custom_code=10002, detail="智能体不存在")
    else:
        agent = _ag.project_agent_for_consumer(agent, is_owner=(agent.owner_id == owner_id))
    if not agent.enabled:
        raise _conflict("智能体不可用")
    return agent


async def _claim_session_and_expire_inbox(db: AsyncSession, session: AgentSession, owner_id: int, updates: dict[str, Any]) -> tuple[int, bool]:
    scond = (AgentSession.id == session.id, AgentSession.owner_id == owner_id, AgentSession.is_deleted == 0)
    scond += (AgentSession.archived.is_(False), AgentSession.version == session.version)
    if (await db.execute(update(AgentSession).where(*scond).values(**updates).execution_options(synchronize_session=False))).rowcount != 1:
        raise RunConflictError("会话已变化")
    if (epoch := int(session.cancel_epoch or 0)) > 0:
        icond = (SessionInboxEvent.session_id == session.id, SessionInboxEvent.is_deleted == 0, SessionInboxEvent.cancel_epoch < epoch)
        icond += (SessionInboxEvent.state.in_((INBOX_STATE_PENDING, INBOX_STATE_CLAIMED, INBOX_STATE_DISPATCHED)),)
        iv: dict[str, Any] = {"state": INBOX_STATE_EXPIRED, "lease_token": None, "lease_expires_at": None, "update_time": shanghai_now(naive=True)}
        await db.execute(update(SessionInboxEvent).where(*icond).values(**iv).execution_options(synchronize_session=False))
    acond = (AgentRun.session_id == session.id, AgentRun.is_deleted == 0, AgentRun.parent_run_id.is_(None), AgentRun.state.not_in(TERMINAL_STATES))
    return epoch, (await db.scalar(select(AgentRun.id).where(*acond).limit(1))) is not None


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
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    require_explicit_agent: bool = False,
) -> AgentRun:
    owner_id, context_ids = actor.id, set(body.context_artifact_ids)
    session = await _svc.get_visible_session(db, session_id, owner_id)
    if (existing := await matching_retry(db, owner_id, session_id, body)) is not None:
        return existing
    agent = await _resolve_session_agent(db, session, owner_id, require_explicit_agent)
    if session.archived:
        raise _conflict("会话已归档，请先取消归档")
    project = await get_owned_project_summary(db, session.project_id, owner_id, require_unarchived=True) if session.project_id is not None else None
    if body.expected_session_version is not None and session.version != body.expected_session_version:
        raise _svc.session_model_conflict(SessionModelReason.VERSION, "会话版本已变化，请刷新后重试", version=session.version)

    active_run = run_settings or RunRuntimeSettings()
    model_id = await _svc.effective_session_model(db, session, agent, run_settings=active_run)
    if body.model_id is not None and body.model_id != model_id:
        raise _svc.session_model_conflict(SessionModelReason.SELECTION, "会话模型已变化，请刷新后重试", version=session.version)
    model = await _svc.validate_session_model(db, agent, model_id, run_settings=active_run)

    effective_mentions = (
        list(body.mentioned_agent_ids)
        if body.mentioned_agent_ids
        else (await _resolve_text_mentioned_agent_ids(db, body.input_text, owner_id=owner_id, lead_agent_id=agent.id) if agent.is_system_default else [])
    )
    is_direct = bool(agent.is_system_default) and len(effective_mentions) == 1
    run_agent, run_model, run_ws, run_mentions = agent, model, AgentWorkspaceMode.SHARED.value, list(effective_mentions)
    if is_direct:
        tm_ovr = body.thinking_mode.value if body.thinking_mode is not None else None
        run_agent, run_model, run_ws = await _resolve_direct_mentioned_specialist(
            db, effective_mentions[0], owner_id=owner_id, lead_agent_id=agent.id, fallback_model=model, thinking_mode_override=tm_ovr
        )
        run_mentions = []
    else:
        await _validate_mentioned_agents(db, effective_mentions, owner_id=owner_id, lead_agent_id=agent.id, session_model=model)

    supports_vision = ModelCapability.VISION in effective_capabilities(run_model)
    try:
        uploaded = await uploaded_artifacts(db, owner_id, body.artifact_ids)
        if uploaded:
            if is_direct and not supports_vision and any(i.id in context_ids and i.media_type in IMAGE_CONTEXT_MEDIA_TYPES for i in uploaded):
                raise _conflict(f"专职智能体「{run_agent.name}」有效模型不支持识图，无法直接处理图片附件")
            check_context_files(uploaded, context_ids, supports_vision=supports_vision, settings=artifact_settings)
        annotated_arts = (
            await load_annotatable_artifacts(
                db,
                owner_id,
                [a.artifact_id for a in body.annotations],
                session_id=session_id,
                project_id=session.project_id,
            )
            if body.annotations
            else []
        )
        normalized_annotations = normalize_annotations_for_storage(body.annotations, {a.id: a for a in annotated_arts})
        artifacts, context_ids = merge_annotated_artifacts(uploaded, context_ids, annotated_arts, settings=artifact_settings)
    except ArtifactError as exc:
        status, code = next(((s, c) for cls, s, c in _ARTIFACT_EXC_STATUS if isinstance(exc, cls)), (400, 10006))
        raise CustomException(status_code=status, custom_code=code, detail=str(exc)) from None

    resumed_snap: dict[str, Any] | None = None
    if body.resume_task_id is not None:
        if (archived := await _svc.load_session_task_archive_record(db, session_id, body.resume_task_id)) is None:
            raise CustomException(status_code=404, custom_code=10002, detail=f"未找到可恢复的历史任务：{body.resume_task_id}")
        if (resumed_snap := prepare_resumed_task_list(archived)) is None:
            raise _conflict(f"历史任务 {body.resume_task_id} 无可恢复内容")

    updates: dict[str, Any] = {"version": AgentSession.version + 1, "thread_id": session.thread_id, "model_id": model.id, "agent_id": agent.id}
    if automation_id is None and session.hidden_in_chat:
        updates["hidden_in_chat"] = False
    if (
        session.title == "新对话"
        and session.source_session_id is None
        and await db.scalar(select(AgentRun.id).where(AgentRun.session_id == session_id).limit(1)) is None
    ):
        updates["title"] = " ".join(body.input_text.strip().split())[:40] or summarize_artifact_annotations(normalized_annotations)[:40] or "新对话"

    try:
        epoch, has_active = await _claim_session_and_expire_inbox(db, session, owner_id, updates)

        async def _after(created: AgentRun) -> None:
            if resumed_snap is not None:
                created.task_list = resumed_snap
            elif body.start_new_task:
                created.task_list = {"version": 1, "revision": 1, "task_id": f"task-{created.id}", "task_status": "active", "items": []}
            created.ag_ui_run_id = protocol_run_id
            if (
                protocol_user_message_id is not None
                and (um := await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == created.id, AgentRunMessage.role == MessageRole.USER)))
                is not None
            ):
                um.ag_ui_message_id = protocol_user_message_id

        kw: dict[str, Any] = {"actor_id": owner_id, "agent": run_agent, "model": run_model, "session_id": session_id, "thread_id": session.thread_id}
        kw.update(input_text=body.input_text, request_key=body.request_key, require_mcp_approval=body.require_mcp_approval, annotations=normalized_annotations)
        kw.update(agent_system_prompt=_svc.format_agent_frozen_prompt(run_agent, user_name=actor.username))
        kw.update(agent_thinking_mode=body.thinking_mode.value if body.thinking_mode is not None else run_agent.thinking_mode)
        kw.update(workspace_mode=run_ws, mentioned_agent_ids=run_mentions, automation_id=automation_id, automation_approval_policy=automation_approval_policy)
        kw.update(project_id=project.id if project else None, project_instructions=project.instructions if project else None, cancel_epoch=epoch)
        kw.update(allow_thread_queue=has_active, initial_event_details={"submitted_task_intent": body.canonical_task_intent().to_event_dict()})
        kw.update(run_settings=active_run, mcp_settings=mcp_settings, extra_skill_ids=body.skill_ids, artifacts=artifacts)
        kw.update(context_artifact_ids=context_ids, filter_vision=False, after_create=_after)
        run = await _svc.spawn_supervised_run(db, **kw)
        if project is not None:
            await touch_project_activity(db, project.id, owner_id)
        if commit:
            await db.commit()
            await notify_worker_wakeup("session_run_created")
        else:
            await db.flush()
    except (IntegrityError, RunConflictError, ValueError):
        if not commit:
            raise
        await db.rollback()
        if (existing := await matching_retry(db, owner_id, session_id, body)) is not None:
            await db.refresh(actor)
            return existing
        cur_ver = await db.scalar(select(AgentSession.version).where(AgentSession.id == session_id, AgentSession.owner_id == owner_id))
        reason = (
            SessionModelReason.VERSION
            if body.expected_session_version is not None and cur_ver != body.expected_session_version
            else SessionSubmissionReason.SUBMISSION_CONFLICT
        )
        raise _conflict("会话运行提交冲突，请刷新后重试", {"reason": reason, "version": cur_ver}) from None
    return run
