# -*- coding: utf-8 -*-
"""自动化规则生命周期 CRUD、配额校验、Webhook 密钥管理、常驻授权与收件箱查询服务。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Literal
from uuid import uuid4

from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_credentials, encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchSource,
    AutomationDispatchState,
    AutomationPauseReason,
    AutomationSessionMode,
    AutomationState,
    AutomationTriggerType,
    WebhookAuthMode,
)
from app.core.enums.run import InterruptKind, InterruptState
from app.core.enums.tool import SessionApprovalMode
from app.core.registry import PluginSlot, assert_plugin_registries_mutable
from app.core.settings import AutomationSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunInterrupt
from app.schemas.automation import (
    AutomationCreateIn,
    AutomationCreateOut,
    AutomationDispatchOut,
    AutomationDispatchPageOut,
    AutomationInboxPageOut,
    AutomationInboxSummaryOut,
    AutomationOut,
    AutomationPageOut,
    AutomationSchedulePreviewIn,
    AutomationSchedulePreviewOut,
    AutomationStandingGrantsOut,
    AutomationStandingGrantToolOut,
    AutomationUpdateIn,
    AutomationWebhookConfigOut,
    WebhookSecretRotateOut,
)
from app.services.agents.service import SYSTEM_DEFAULT_AGENT_NAME, can_invoke_agent
from app.services.auth.approvals import build_revoked_policy, serialize_policy_tools
from app.services.auth.identity import audit
from app.services.automations.spec import (
    AutomationSpecError,
    compute_next_run_at,
    describe_trigger_zh,
    generate_webhook_key,
    generate_webhook_secret,
    hash_webhook_secret,
    normalize_trigger_spec,
    preview_next_fires,
    webhook_secret_hint,
)
from app.services.mcp.bindings import agent_has_upstream_4a_mcp_connections
from app.services.projects.service import ProjectSummary, get_owned_project_summary, get_project_names_map, touch_project_activity
from app.services.providers.availability import check_model_eligibility
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    RunConflictError,
    RunNotFoundError,
    drain_run_notifications,
    queue_run_notification,
    request_cancel_by_system,
)

WEBHOOK_CALLBACK_PREFIX = "/api/v2/automations/webhooks"
SpaceAutomationContextLookup = Callable[[AsyncSession, Sequence[str], int | None], Awaitable[dict[str, tuple[str, bool]]]]
SpaceMemberIdsLookup = Callable[[AsyncSession, int], Awaitable[list[str]]]

_SPACE_AUTOMATION_CONTEXT_LOOKUP: PluginSlot[SpaceAutomationContextLookup] = PluginSlot("automations.service.space_automation_context_lookup")
_SPACE_MEMBER_IDS_LOOKUP: PluginSlot[SpaceMemberIdsLookup] = PluginSlot("automations.service.space_member_ids_lookup")


def register_space_automation_context_provider(
    *, context_lookup: SpaceAutomationContextLookup | None, member_ids_lookup: SpaceMemberIdsLookup | None
) -> None:
    assert_plugin_registries_mutable()
    _SPACE_AUTOMATION_CONTEXT_LOOKUP.set(context_lookup)
    _SPACE_MEMBER_IDS_LOOKUP.set(member_ids_lookup)


def _owner_conds(actor_id: int, space_id: str | None) -> tuple[Any, ...]:
    return (Automation.space_id == space_id,) if space_id is not None else (Automation.owner_id == actor_id, Automation.space_id.is_(None))


def _scope_meta(space_id: str | None) -> tuple[str, str, str]:
    if space_id is not None:
        return "space_automation", "空间自动任务不存在", "空间自动任务版本已变化，请刷新后重试"
    return "automation", "自动化规则不存在", "自动化配置版本已变化，请刷新后重试"


def _serialize_standing_grants(automation: Automation) -> AutomationStandingGrantsOut:
    policy = automation.standing_grants or {}
    tools = [
        AutomationStandingGrantToolOut(
            tool_id=i["tool_id"], connection_id=i["connection_id"], remote_name=i["remote_name"], name=i["name"] or f"工具 #{i['tool_id'] or ''}"
        )
        for i in serialize_policy_tools(policy)
    ]
    return AutomationStandingGrantsOut(mode=str(policy.get("mode") or SessionApprovalMode.ASK.value), version=int(automation.standing_grants_version or 1),
        tools=tools)


def webhook_auth_settings(automation: Automation) -> tuple[WebhookAuthMode, str]:
    cfg = automation.trigger_config or {}
    return WebhookAuthMode(cfg.get("auth_mode") or WebhookAuthMode.BEARER_TOKEN.value), str(cfg.get("header_name") or "Authorization")


def _serialize_webhook_config(automation: Automation) -> AutomationWebhookConfigOut | None:
    if automation.trigger_type != AutomationTriggerType.WEBHOOK.value or not automation.webhook_key:
        return None
    auth_mode, header_name = webhook_auth_settings(automation)
    return AutomationWebhookConfigOut(
        webhook_key=automation.webhook_key,
        callback_path=f"{WEBHOOK_CALLBACK_PREFIX}/{automation.webhook_key}",
        auth_mode=auth_mode,
        header_name=header_name,
        secret_hint=automation.webhook_secret_hint,
        has_secret=bool(automation.webhook_secret_hash or automation.webhook_secret_encrypted),
    )


def _build_webhook_secret_values(auth_mode: WebhookAuthMode, *, secret: str | None = None) -> tuple[str, dict[str, Any]]:
    raw = secret or generate_webhook_secret()
    if auth_mode == WebhookAuthMode.HMAC_SHA256:
        return raw, {"webhook_secret_hint": webhook_secret_hint(raw), "webhook_secret_encrypted": encrypt_credentials(raw, {}), "webhook_secret_hash": None}
    return raw, {"webhook_secret_hint": webhook_secret_hint(raw), "webhook_secret_hash": hash_webhook_secret(raw), "webhook_secret_encrypted": None}


def decrypt_automation_hmac_secret(automation: Automation) -> str | None:
    if not automation.webhook_secret_encrypted:
        return None
    return decrypt_credentials(automation.webhook_secret_encrypted)[0]


async def _get_scoped(db: AsyncSession, automation_id: str, actor_id: int, space_id: str | None = None) -> Automation:
    item = await db.scalar(select(Automation).where(Automation.id == automation_id, *_owner_conds(actor_id, space_id), Automation.is_deleted == 0))
    if item is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail=_scope_meta(space_id)[1])
    return item


async def _cas_update(
    db: AsyncSession, automation_id: str, actor_id: int, space_id: str | None, *, expected_version: int, values: dict[str, Any]
) -> None:
    res = await db.execute(
        update(Automation)
        .where(Automation.id == automation_id, *_owner_conds(actor_id, space_id), Automation.is_deleted == 0, Automation.version == expected_version)
        .values(**values, version=Automation.version + 1)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_scope_meta(space_id)[2])


async def _cancel_active_runs(db: AsyncSession, automation_id: str, *, owner_id: int | None = None, space_id: str | None = None) -> None:
    conds: list[Any] = [AgentRun.automation_id == automation_id, AgentRun.state.not_in(TERMINAL_STATES), AgentRun.is_deleted == 0]
    if space_id is not None:
        conds.append(AgentRun.space_id == space_id)
    elif owner_id is not None:
        conds.append(AgentRun.owner_id == owner_id)
    for rid in (await db.scalars(select(AgentRun.id).where(*conds))).all():
        try:
            updated = await request_cancel_by_system(db, rid)
            queue_run_notification(db, updated.id, terminal=(updated.state in TERMINAL_STATES))
        except (RunNotFoundError, RunConflictError):
            continue


async def _validate_target_agent_and_model(
    db: AsyncSession, owner_id: int, *, agent_id: int | None, model_id: int | None, check_invoke: bool = True
) -> AgentConfig | None:
    agent: AgentConfig | None = None
    if agent_id is not None:
        agent = await db.get(AgentConfig, agent_id)
        if check_invoke:
            if agent is None or agent.is_deleted != 0 or not await can_invoke_agent(db, agent_id, owner_id):
                if agent is not None and agent.is_deleted == 0 and agent.owner_id == owner_id and not agent.enabled:
                    raise CustomException(status_code=409, error_code="AGENT_DISABLED", detail=f"智能体「{agent.name}」已停用，请先启用或更换智能体")
                raise CustomException(status_code=404, error_code="NOT_FOUND", detail="指定的智能体不存在或无权访问")
            if not agent.enabled:
                raise CustomException(status_code=409, error_code="AGENT_DISABLED", detail=f"智能体「{agent.name}」已停用，请先启用或更换智能体")
        elif agent is not None and agent.is_deleted != 0:
            agent = None
        if agent is not None and await agent_has_upstream_4a_mcp_connections(db, agent.id):
            raise CustomException(
                status_code=409,
                error_code="UPSTREAM_TOKEN_UNSUPPORTED_IN_AUTOMATION",
                detail=f"智能体「{agent.name}」绑定了上游 4A 令牌透传（upstream_4a_token）MCP 连接，不支持无人值守自动化执行",
            )
    if model_id is not None:
        model = await db.get(ModelCatalog, model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        issue = check_model_eligibility(
            model, provider, max_output_tokens=agent.max_output_tokens if agent else None,
            thinking_mode=agent.thinking_mode if agent else None, requires_tools=False,
        )
        if issue is not None:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=f"指定模型不可用：{issue[1]}")
    return agent


async def serialize_automations_batch(db: AsyncSession, items: Sequence[Automation], *, actor_id: int | None = None) -> list[AutomationOut]:
    rows = list(items)
    if not rows:
        return []
    auto_ids = [i.id for i in rows]
    agent_ids = sorted({i.agent_id for i in rows if i.agent_id is not None})
    agent_names = {r.id: r.name
        for r in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()} if agent_ids else {}
    owner_ids = sorted({int(i.owner_id) for i in rows if i.owner_id is not None})
    owner_names = (
        {int(u): (n or un or f"用户#{u}").strip() for u, n,
            un in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(owner_ids)))).all()}
        if owner_ids else {}
    )
    space_ids = sorted({str(i.space_id) for i in rows if i.space_id is not None})
    ctx_lookup = _SPACE_AUTOMATION_CONTEXT_LOOKUP.get()
    space_ctx = await ctx_lookup(db, space_ids, actor_id) if (space_ids and ctx_lookup is not None) else {}
    proj_by_owner: dict[int, list[str]] = {}
    for i in rows:
        if i.project_id is not None:
            proj_by_owner.setdefault(int(i.owner_id), []).append(str(i.project_id))
    proj_names: dict[str, str] = {}
    for po, pids in proj_by_owner.items():
        proj_names.update(await get_project_names_map(db, po, pids))
    active_runs: dict[str, str] = {}
    for aid, rid in (
        await db.execute(
            select(AgentRun.automation_id, AgentRun.id)
            .where(AgentRun.automation_id.in_(auto_ids), AgentRun.parent_run_id.is_(None), AgentRun.state.not_in(TERMINAL_STATES), AgentRun.is_deleted == 0)
            .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
        )
    ).all():
        if aid is not None:
            active_runs.setdefault(str(aid), str(rid))
    count_rows = (
        await db.execute(
            select(
                AutomationDispatch.automation_id,
                func.coalesce(func.sum(case((AutomationDispatch.is_read.is_(False), 1), else_=0)), 0),
                func.coalesce(func.sum(case((AutomationDispatch.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value, 1), else_=0)), 0),
            )
            .where(AutomationDispatch.automation_id.in_(auto_ids), AutomationDispatch.is_deleted == 0)
            .group_by(AutomationDispatch.automation_id)
        )
    ).all()
    unread_map = {str(a): int(u or 0) for a, u, _w in count_rows}
    wait_map = {str(a): int(w or 0) for a, _u, w in count_rows}

    out: list[AutomationOut] = []
    for item in rows:
        is_space = item.space_id is not None
        space_title, is_admin = space_ctx.get(item.space_id, (None, False)) if item.space_id is not None else (None, False)
        can_manage = bool(actor_id is not None and (actor_id == item.owner_id or is_admin)) if is_space else (actor_id is None or actor_id == item.owner_id)
        out.append(
            AutomationOut(
                id=item.id, owner_id=item.owner_id, owner_name=owner_names.get(item.owner_id),
                scope="space" if is_space else "personal", space_id=item.space_id, space_title=space_title,
                project_id=item.project_id, project_name=proj_names.get(item.project_id) if item.project_id else None,
                can_manage=can_manage, active_run_id=active_runs.get(item.id), name=item.name, description=item.description, prompt=item.prompt,
                agent_id=item.agent_id,
                agent_name=agent_names.get(item.agent_id) if item.agent_id is not None else ("群助手" if is_space else SYSTEM_DEFAULT_AGENT_NAME),
                model_id=item.model_id, trigger_type=AutomationTriggerType(item.trigger_type), trigger_config=dict(item.trigger_config or {}),
                schedule_summary=describe_trigger_zh(item.trigger_type, item.trigger_config or {}, item.timezone),
                timezone=item.timezone, session_mode=AutomationSessionMode(item.session_mode),
                dedicated_session_id=item.dedicated_session_id, source_session_id=item.source_session_id,
                approval_policy=AutomationApprovalPolicy(item.approval_policy), standing_grants=_serialize_standing_grants(item),
                state=AutomationState(item.state), pause_reason=AutomationPauseReason(item.pause_reason) if item.pause_reason else None,
                consecutive_failures=int(item.consecutive_failures or 0), next_run_at=item.next_run_at, last_triggered_at=item.last_triggered_at,
                last_dispatch_status=AutomationDispatchState(item.last_dispatch_status) if item.last_dispatch_status else None,
                webhook=_serialize_webhook_config(item), unread_count=unread_map.get(item.id, 0), waiting_approval_count=wait_map.get(item.id, 0),
                version=int(item.version or 1), created_at=item.create_time, updated_at=item.update_time,
            )
        )
    return out


async def serialize_automation(db: AsyncSession, item: Automation, *, actor_id: int | None = None) -> AutomationOut:
    return (await serialize_automations_batch(db, [item], actor_id=actor_id))[0]


async def get_owned_automation(db: AsyncSession, automation_id: str, owner_id: int) -> Automation:
    return await _get_scoped(db, automation_id, owner_id, None)


async def get_space_automation_record(db: AsyncSession, space_id: str, automation_id: str, *, actor_id: int | None = None) -> AutomationOut:
    """供跨模块（sessions/inbox.py 及 spaces/automations.py）按空间读取序列化自动任务。"""
    return await serialize_automation(db, await _get_scoped(db, automation_id, actor_id or 0, space_id), actor_id=actor_id)


def preview_automation_schedule(body: AutomationSchedulePreviewIn, *, settings: AutomationSettings | None = None) -> AutomationSchedulePreviewOut:
    try:
        summary, next_runs = preview_next_fires(
            body.trigger_type, body.trigger_config, body.timezone, count=body.count,
            min_interval_seconds=(settings or AutomationSettings()).min_interval_seconds,
        )
        return AutomationSchedulePreviewOut(valid=True, schedule_summary=summary, next_runs=next_runs, error=None)
    except AutomationSpecError as exc:
        return AutomationSchedulePreviewOut(valid=False, schedule_summary="", next_runs=[], error=str(exc))


async def create_automation(
    db: AsyncSession,
    body: AutomationCreateIn,
    owner_id: int,
    *,
    space_id: str | None = None,
    settings: AutomationSettings | None = None,
    generate_secret_now: bool = True,
) -> AutomationCreateOut:
    is_space = space_id is not None
    if is_space and body.project_id is not None:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化不能同时归属协作空间与个人项目工作区")
    cfg = settings or AutomationSettings()
    count = await db.scalar(select(func.count(Automation.id)).where(*_owner_conds(owner_id, space_id), Automation.is_deleted == 0))
    if int(count or 0) >= cfg.max_per_user:
        scope_label = "每个协作空间" if is_space else "每位用户"
        raise CustomException(status_code=409, error_code="AUTOMATION_QUOTA_EXCEEDED",
            detail=f"{scope_label}最多创建 {cfg.max_per_user} 条自动化规则，请先删除不再使用的规则")
    cleaned_name, cleaned_prompt = body.name.strip(), body.prompt.strip()
    if not cleaned_name or not cleaned_prompt:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化名称不能为空" if not cleaned_name else "执行指令不能为空")
    project: ProjectSummary | None = await get_owned_project_summary(db, body.project_id, owner_id,
        require_unarchived=True) if (not is_space and body.project_id) else None
    resolved_aid = body.agent_id if body.agent_id is not None else (project.default_agent_id if project else None)
    resolved_mid = body.model_id if body.model_id is not None else (project.default_model_id if project else None)
    await _validate_target_agent_and_model(db, owner_id, agent_id=resolved_aid, model_id=resolved_mid, check_invoke=not is_space)
    try:
        trigger_type, normalized_cfg, tz = normalize_trigger_spec(body.trigger_type, body.trigger_config, body.timezone,
            min_interval_seconds=cfg.min_interval_seconds)
    except AutomationSpecError as exc:
        raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail=str(exc)) from None
    next_run_at = compute_next_run_at(trigger_type, normalized_cfg, tz, after_dt=shanghai_now(naive=True))
    if trigger_type == AutomationTriggerType.ONCE and next_run_at is None:
        raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail="一次性触发时间必须晚于当前时间")
    automation = Automation(
        id=str(uuid4()), owner_id=owner_id, space_id=space_id, project_id=project.id if project else None,
        name=cleaned_name, description=body.description.strip() if body.description and body.description.strip() else None,
        prompt=cleaned_prompt, agent_id=resolved_aid, model_id=resolved_mid, trigger_type=trigger_type.value,
        trigger_config=normalized_cfg, timezone=tz, session_mode=body.session_mode.value,
        source_session_id=None if is_space else body.source_session_id, approval_policy=body.approval_policy.value,
        standing_grants=None, standing_grants_version=1, state=AutomationState.ACTIVE.value, pause_reason=None,
        consecutive_failures=0, next_run_at=next_run_at, version=1, is_deleted=0, status=1,
    )
    plain_secret: str | None = None
    if trigger_type == AutomationTriggerType.WEBHOOK:
        automation.webhook_key = generate_webhook_key()
        if generate_secret_now:
            plain_secret, vals = _build_webhook_secret_values(WebhookAuthMode(normalized_cfg["auth_mode"]))
            for k, v in vals.items():
                setattr(automation, k, v)
    db.add(automation)
    if project is not None:
        await touch_project_activity(db, project.id, owner_id)
    audit(db, f"{_scope_meta(space_id)[0]}.created", actor_id=owner_id, target_id=resolved_aid, subject=automation.id)
    await db.commit()
    await db.refresh(automation)
    return AutomationCreateOut(**(await serialize_automation(db, automation, actor_id=owner_id)).model_dump(), webhook_secret=plain_secret)


async def list_automations(
    db: AsyncSession,
    owner_id: int,
    *,
    scope: Literal["personal", "space", "all"] = "personal",
    space_id: str | None = None,
    project_id: str | None = None,
    unassigned: bool = False,
    state: AutomationState | None = None,
    trigger_type: AutomationTriggerType | None = None,
    search: str | None = None,
    page: int = 1,
    page_size: int = 20,
    trusted_space_id: str | None = None,
) -> AutomationPageOut:
    if project_id is not None and unassigned:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="不能同时指定 project_id 与 unassigned")
    if (space_id is not None or trusted_space_id is not None) and project_id is not None:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化不能同时归属协作空间与个人项目工作区")
    conds: list[Any] = [Automation.is_deleted == 0]
    if trusted_space_id is not None:
        conds.append(Automation.space_id == trusted_space_id)
    elif scope == "personal":
        conds.extend(_owner_conds(owner_id, None))
    else:
        member_lookup = _SPACE_MEMBER_IDS_LOOKUP.get()
        member_sids = await member_lookup(db, owner_id) if member_lookup is not None else []
        if space_id is not None:
            member_sids = [s for s in member_sids if s == space_id]
        if scope == "space":
            if not member_sids:
                return AutomationPageOut(items=[], total=0, page=page, page_size=page_size)
            conds.append(Automation.space_id.in_(member_sids))
        else:
            p_cond = and_(*_owner_conds(owner_id, None))
            conds.append(or_(p_cond, Automation.space_id.in_(member_sids)) if member_sids else p_cond)
    if project_id is not None:
        conds.append(Automation.project_id == project_id)
    elif unassigned:
        conds.append(Automation.project_id.is_(None) if scope == "personal" else and_(Automation.project_id.is_(None), Automation.space_id.is_(None)))
    if state is not None:
        conds.append(Automation.state == state.value)
    if trigger_type is not None:
        conds.append(Automation.trigger_type == trigger_type.value)
    if search and search.strip():
        pat = f"%{search.strip()}%"
        conds.append(or_(Automation.name.ilike(pat), Automation.prompt.ilike(pat)))
    total = await db.scalar(select(func.count(Automation.id)).where(*conds))
    rows = (await db.scalars(select(Automation).where(*conds).order_by(Automation.update_time.desc(),
        Automation.id.desc()).offset((page - 1) * page_size).limit(page_size))).all()
    return AutomationPageOut(items=await serialize_automations_batch(db, rows, actor_id=owner_id), total=int(total or 0), page=page, page_size=page_size)


async def update_automation(
    db: AsyncSession,
    automation_id: str,
    body: AutomationUpdateIn,
    owner_id: int,
    *,
    space_id: str | None = None,
    expected_version: int | None = None,
    new_owner_id: int | None = None,
    settings: AutomationSettings | None = None,
) -> AutomationOut:
    is_space = space_id is not None
    cfg = settings or AutomationSettings()
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    target_ver = item.version if expected_version is None else expected_version
    if item.version != target_ver:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_scope_meta(space_id)[2])
    changes = body.model_dump(exclude_unset=True)
    if is_space and changes.get("project_id") is not None:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化不能同时归属协作空间与个人项目工作区")
    if not changes and new_owner_id is None:
        return await serialize_automation(db, item, actor_id=owner_id)
    target_aid = changes.get("agent_id", item.agent_id) if "agent_id" in changes else item.agent_id
    target_mid = changes.get("model_id", item.model_id) if "model_id" in changes else item.model_id
    if "agent_id" in changes or "model_id" in changes:
        await _validate_target_agent_and_model(db, owner_id, agent_id=target_aid, model_id=target_mid, check_invoke=not is_space)
    updates: dict[str, Any] = {}
    if new_owner_id is not None and new_owner_id != item.owner_id:
        updates["owner_id"] = int(new_owner_id)
    moved_project: ProjectSummary | None = None
    if not is_space and "project_id" in body.model_fields_set:
        if body.project_id is not None:
            if item.space_id is not None:
                raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化不能同时归属协作空间与个人项目工作区")
            moved_project = await get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True)
            updates["project_id"] = moved_project.id
        else:
            updates["project_id"] = None
    for key, label in (("name", "自动化名称不能为空"), ("prompt", "执行指令不能为空")):
        if key in changes:
            val = str(changes[key] or "").strip()
            if not val:
                raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail=label)
            updates[key] = val
    if "description" in changes:
        updates["description"] = str(changes["description"]).strip() if changes["description"] and str(changes["description"]).strip() else None
    if "agent_id" in changes:
        updates["agent_id"] = target_aid
        if target_aid != item.agent_id and item.dedicated_session_id is not None:
            updates["dedicated_session_id"] = None
    if "model_id" in changes:
        updates["model_id"] = target_mid
    if changes.get("session_mode") is not None:
        updates["session_mode"] = AutomationSessionMode(changes["session_mode"]).value
    if changes.get("approval_policy") is not None:
        updates["approval_policy"] = AutomationApprovalPolicy(changes["approval_policy"]).value
    if any(k in changes for k in ("trigger_type", "trigger_config", "timezone")):
        raw_cfg = changes["trigger_config"] if changes.get("trigger_config") is not None else item.trigger_config
        try:
            r_type, n_cfg, r_tz = normalize_trigger_spec(
                changes.get("trigger_type") or item.trigger_type, raw_cfg, changes.get("timezone") or item.timezone,
                min_interval_seconds=cfg.min_interval_seconds,
            )
        except AutomationSpecError as exc:
            raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail=str(exc)) from None
        if r_type.value != item.trigger_type or n_cfg != (item.trigger_config or {}) or r_tz != item.timezone:
            updates.update(trigger_type=r_type.value, trigger_config=n_cfg, timezone=r_tz)
            if r_type == AutomationTriggerType.WEBHOOK:
                updates["next_run_at"] = None
                if not item.webhook_key:
                    updates["webhook_key"] = generate_webhook_key()
                if item.trigger_type != AutomationTriggerType.WEBHOOK.value or (item.trigger_config or {}).get("auth_mode") != n_cfg["auth_mode"]:
                    updates.update(webhook_secret_hash=None, webhook_secret_encrypted=None, webhook_secret_hint=None)
                if item.state == AutomationState.COMPLETED.value:
                    updates.update(state=AutomationState.ACTIVE.value, pause_reason=None, consecutive_failures=0)
            else:
                if item.trigger_type == AutomationTriggerType.WEBHOOK.value:
                    updates.update(webhook_secret_hash=None, webhook_secret_encrypted=None, webhook_secret_hint=None)
                next_at = compute_next_run_at(r_type, n_cfg, r_tz, after_dt=shanghai_now(naive=True))
                if r_type == AutomationTriggerType.ONCE and item.state != AutomationState.PAUSED.value and next_at is None:
                    raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail="一次性触发时间必须晚于当前时间")
                if item.state == AutomationState.COMPLETED.value and next_at is not None:
                    updates.update(state=AutomationState.ACTIVE.value, pause_reason=None, consecutive_failures=0, next_run_at=next_at)
                else:
                    updates["next_run_at"] = next_at if item.state == AutomationState.ACTIVE.value else None
    if not updates:
        return await serialize_automation(db, item, actor_id=owner_id)
    await _cas_update(db, automation_id, owner_id, space_id, expected_version=target_ver, values=updates)
    if moved_project is not None:
        await touch_project_activity(db, moved_project.id, owner_id)
    audit(db, f"{_scope_meta(space_id)[0]}.updated", actor_id=owner_id, target_id=target_aid, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=owner_id)


async def pause_automation(
    db: AsyncSession, automation_id: str, owner_id: int, *, space_id: str | None = None, expected_version: int | None = None
) -> AutomationOut:
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    target_ver = item.version if expected_version is None else expected_version
    if item.version != target_ver:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_scope_meta(space_id)[2])
    if item.state == AutomationState.COMPLETED.value:
        raise CustomException(status_code=409, error_code="AUTOMATION_COMPLETED", detail="已完成的一次性自动化无需暂停")
    await _cas_update(
        db, automation_id, owner_id, space_id, expected_version=target_ver,
        values={"state": AutomationState.PAUSED.value, "pause_reason": AutomationPauseReason.MANUAL.value, "next_run_at": None},
    )
    audit(db, f"{_scope_meta(space_id)[0]}.paused", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=owner_id)


async def resume_automation(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    space_id: str | None = None,
    expected_version: int | None = None,
    new_owner_id: int | None = None,
) -> AutomationOut:
    is_space = space_id is not None
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    target_ver = item.version if expected_version is None else expected_version
    if item.version != target_ver:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_scope_meta(space_id)[2])
    if not is_space:
        await _validate_target_agent_and_model(db, owner_id, agent_id=item.agent_id, model_id=item.model_id)
        if item.project_id is not None:
            await get_owned_project_summary(db, item.project_id, owner_id, require_unarchived=True)
    elif item.model_id is not None:
        await _validate_target_agent_and_model(db, owner_id, agent_id=item.agent_id, model_id=item.model_id, check_invoke=False)
    next_at = compute_next_run_at(item.trigger_type, item.trigger_config or {}, item.timezone, after_dt=shanghai_now(naive=True))
    if item.trigger_type == AutomationTriggerType.ONCE.value and next_at is None:
        raise CustomException(status_code=409, error_code="SCHEDULE_EXPIRED", detail="一次性触发时间已过，请先更新时间后再启用")
    vals: dict[str, Any] = {"state": AutomationState.ACTIVE.value, "pause_reason": None, "consecutive_failures": 0, "next_run_at": next_at}
    if is_space:
        vals["last_dispatch_status"] = None if item.last_dispatch_status == AutomationDispatchState.FAILED.value else item.last_dispatch_status
        if new_owner_id is not None and new_owner_id != item.owner_id:
            vals["owner_id"] = int(new_owner_id)
    await _cas_update(db, automation_id, owner_id, space_id, expected_version=target_ver, values=vals)
    audit(db, f"{_scope_meta(space_id)[0]}.resumed", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=owner_id)


async def delete_automation(
    db: AsyncSession, automation_id: str, owner_id: int, *, space_id: str | None = None, expected_version: int | None = None
) -> None:
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    target_ver = item.version if expected_version is None else expected_version
    if item.version != target_ver:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_scope_meta(space_id)[2])
    await _cas_update(
        db, automation_id, owner_id, space_id, expected_version=target_ver,
        values={"is_deleted": 1, "state": AutomationState.PAUSED.value, "next_run_at": None, "webhook_secret_hash": None, "webhook_secret_encrypted": None},
    )
    await _cancel_active_runs(db, automation_id, owner_id=None if space_id is not None else owner_id, space_id=space_id)
    audit(db, f"{_scope_meta(space_id)[0]}.deleted", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await drain_run_notifications(db)


async def rotate_webhook_secret(
    db: AsyncSession, automation_id: str, owner_id: int, *, space_id: str | None = None, expected_version: int
) -> WebhookSecretRotateOut:
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    if item.trigger_type != AutomationTriggerType.WEBHOOK.value:
        raise CustomException(status_code=409, error_code="NOT_WEBHOOK_AUTOMATION", detail="仅 Webhook 类型自动化支持生成或轮换回调密钥")
    if item.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_scope_meta(space_id)[2])
    plain_secret, vals = _build_webhook_secret_values(webhook_auth_settings(item)[0])
    if not item.webhook_key:
        vals["webhook_key"] = generate_webhook_key()
    await _cas_update(db, automation_id, owner_id, space_id, expected_version=expected_version, values=vals)
    audit(db, f"{_scope_meta(space_id)[0]}.webhook_secret_rotated", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    webhook_out = _serialize_webhook_config(item)
    if webhook_out is None:
        raise CustomException(status_code=409, error_code="NOT_WEBHOOK_AUTOMATION", detail="Webhook 接入配置不可用")
    return WebhookSecretRotateOut(webhook=webhook_out, webhook_secret=plain_secret, version=item.version)


async def revoke_standing_grants(
    db: AsyncSession, automation_id: str, owner_id: int, *, space_id: str | None = None, expected_grants_version: int, tool_id: int | None = None
) -> AutomationOut:
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    if item.standing_grants_version != expected_grants_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="常驻授权版本已变化，请刷新后重试")
    res = await db.execute(
        update(Automation)
        .where(
            Automation.id == automation_id, *_owner_conds(owner_id, space_id),
            Automation.is_deleted == 0, Automation.standing_grants_version == expected_grants_version,
        )
        .values(standing_grants=build_revoked_policy(item.standing_grants, tool_id), standing_grants_version=Automation.standing_grants_version + 1)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="常驻授权版本已变化，请刷新后重试")
    audit(db, f"{_scope_meta(space_id)[0]}.standing_grants_revoked", actor_id=owner_id, target_id=tool_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=owner_id)


async def find_pending_human_interrupts_by_roots(db: AsyncSession, root_run_ids: Sequence[str]) -> dict[str, tuple[str, str]]:
    ids = sorted({rid for rid in root_run_ids if rid})
    if not ids:
        return {}
    rows = (
        await db.execute(
            select(func.coalesce(AgentRun.parent_run_id, AgentRun.id), RunInterrupt.run_id, RunInterrupt.kind)
            .join(AgentRun, AgentRun.id == RunInterrupt.run_id)
            .where(
                RunInterrupt.state == InterruptState.PENDING, RunInterrupt.kind != InterruptKind.DELEGATION,
                or_(AgentRun.id.in_(ids), AgentRun.parent_run_id.in_(ids)),
            )
            .order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc())
        )
    ).all()
    result: dict[str, tuple[str, str]] = {}
    for root_id, int_run_id, int_kind in rows:
        k, ks = str(root_id), str(int_kind)
        if k not in result or (result[k][1] != InterruptKind.TOOL_APPROVAL.value and ks == InterruptKind.TOOL_APPROVAL.value):
            result[k] = (str(int_run_id), ks)
    return result


def serialize_dispatch(
    row: AutomationDispatch, *, automation_name: str, project_id: str | None = None, project_name: str | None = None,
    pending_interrupt_run_id: str | None = None, pending_interrupt_kind: str | None = None,
) -> AutomationDispatchOut:
    return AutomationDispatchOut(
        id=row.id, automation_id=row.automation_id, automation_name=automation_name, project_id=project_id, project_name=project_name,
        trigger_source=AutomationDispatchSource(row.trigger_source), scheduled_at=row.scheduled_at, triggered_at=row.triggered_at,
        finished_at=row.finished_at, dispatch_state=AutomationDispatchState(row.dispatch_state), reason_code=row.reason_code,
        error_message=row.error_message, session_id=row.session_id, run_id=row.run_id, pending_interrupt_run_id=pending_interrupt_run_id,
        pending_interrupt_kind=pending_interrupt_kind, result_summary=row.result_summary, broadcast_message_seq=row.broadcast_message_seq,
        is_read=bool(row.is_read),
    )


async def _serialize_dispatches(
    db: AsyncSession, dispatches: Sequence[AutomationDispatch], *, name_override: str | None = None,
    project_id_override: str | None = None, project_owner_id: int | None = None,
) -> list[AutomationDispatchOut]:
    rows = list(dispatches)
    if not rows:
        return []
    auto_names: dict[str, str] = {}
    auto_projects: dict[str, str | None] = {}
    proj_by_owner: dict[int, list[str]] = {}
    if name_override is None:
        aids = sorted({r.automation_id for r in rows})
        for aid, name, pid, ao in (await db.execute(select(Automation.id, Automation.name, Automation.project_id,
            Automation.owner_id).where(Automation.id.in_(aids)))).all():
            auto_names[str(aid)], auto_projects[str(aid)] = str(name), str(pid) if pid is not None else None
            if pid is not None:
                proj_by_owner.setdefault(int(ao), []).append(str(pid))
    elif project_id_override is not None and project_owner_id is not None:
        proj_by_owner[int(project_owner_id)] = [str(project_id_override)]
    proj_names: dict[str, str] = {}
    for po, pids in proj_by_owner.items():
        proj_names.update(await get_project_names_map(db, po, pids))
    waiting = [r.run_id for r in rows if r.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value and r.run_id]
    pend = await find_pending_human_interrupts_by_roots(db, waiting) if waiting else {}
    out: list[AutomationDispatchOut] = []
    for r in rows:
        pid = project_id_override if name_override is not None else auto_projects.get(r.automation_id)
        pi = pend.get(r.run_id) if r.run_id else None
        out.append(serialize_dispatch(
            r, automation_name=name_override if name_override is not None else auto_names.get(r.automation_id, "已删除自动化"),
            project_id=pid, project_name=proj_names.get(pid) if pid is not None else None,
            pending_interrupt_run_id=pi[0] if pi else None, pending_interrupt_kind=pi[1] if pi else None,
        ))
    return out


async def get_inbox_summary(db: AsyncSession, owner_id: int) -> AutomationInboxSummaryOut:
    is_unread = AutomationDispatch.is_read.is_(False)
    is_waiting = AutomationDispatch.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value
    row = (
        await db.execute(
            select(
                func.coalesce(func.sum(case((is_unread, 1), else_=0)), 0),
                func.coalesce(func.sum(case((is_waiting, 1), else_=0)), 0),
                func.coalesce(func.sum(case((or_(is_unread, is_waiting), 1), else_=0)), 0),
            )
            .join(Automation, Automation.id == AutomationDispatch.automation_id)
            .where(AutomationDispatch.owner_id == owner_id, AutomationDispatch.is_deleted == 0, Automation.space_id.is_(None))
        )
    ).one()
    return AutomationInboxSummaryOut(unread_count=int(row[0] or 0), waiting_approval_count=int(row[1] or 0), attention_count=int(row[2] or 0))


async def list_automation_dispatches(
    db: AsyncSession, automation_id: str, owner_id: int, *, space_id: str | None = None, page: int = 1, page_size: int = 20
) -> AutomationDispatchPageOut:
    item = await _get_scoped(db, automation_id, owner_id, space_id)
    conds: list[Any] = [AutomationDispatch.automation_id == automation_id, AutomationDispatch.is_deleted == 0]
    if space_id is None:
        conds.append(AutomationDispatch.owner_id == owner_id)
    total = await db.scalar(select(func.count(AutomationDispatch.id)).where(*conds))
    rows = (await db.scalars(select(AutomationDispatch).where(*conds).order_by(AutomationDispatch.triggered_at.desc(),
        AutomationDispatch.id.desc()).offset((page - 1) * page_size).limit(page_size))).all()
    items = await _serialize_dispatches(
        db, rows, name_override=item.name, project_id_override=None if space_id else item.project_id, project_owner_id=None if space_id else item.owner_id
    )
    return AutomationDispatchPageOut(items=items, total=int(total or 0), page=page, page_size=page_size)


async def list_inbox(
    db: AsyncSession, owner_id: int, *, filter_kind: str = "all", project_id: str | None = None, unassigned: bool = False, page: int = 1, page_size: int = 20
) -> AutomationInboxPageOut:
    if project_id is not None and unassigned:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="不能同时指定 project_id 与 unassigned")
    conds: list[Any] = [AutomationDispatch.owner_id == owner_id, AutomationDispatch.is_deleted == 0, Automation.space_id.is_(None)]
    if project_id is not None:
        conds.append(Automation.project_id == project_id)
    elif unassigned:
        conds.append(Automation.project_id.is_(None))
    if filter_kind == "unread":
        conds.append(AutomationDispatch.is_read.is_(False))
    elif filter_kind == "waiting_approval":
        conds.append(AutomationDispatch.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value)
    elif filter_kind == "failed":
        conds.append(AutomationDispatch.dispatch_state.in_((AutomationDispatchState.FAILED.value, AutomationDispatchState.MISSED.value)))
    total = await db.scalar(select(func.count(AutomationDispatch.id)).join(Automation, Automation.id == AutomationDispatch.automation_id).where(*conds))
    rows = (
        await db.scalars(
            select(AutomationDispatch).join(Automation, Automation.id == AutomationDispatch.automation_id)
            .where(*conds).order_by(AutomationDispatch.triggered_at.desc(), AutomationDispatch.id.desc())
            .offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    summary = await get_inbox_summary(db, owner_id)
    return AutomationInboxPageOut(
        items=await _serialize_dispatches(db, rows), total=int(total or 0), page=page, page_size=page_size,
        unread_count=summary.unread_count, waiting_approval_count=summary.waiting_approval_count, attention_count=summary.attention_count,
    )


async def mark_dispatch_read(db: AsyncSession, dispatch_id: str, owner_id: int) -> None:
    row = await db.scalar(select(AutomationDispatch).where(AutomationDispatch.id == dispatch_id, AutomationDispatch.owner_id == owner_id,
        AutomationDispatch.is_deleted == 0))
    if row is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="触发记录不存在")
    if not row.is_read:
        row.is_read = True
        await db.commit()


async def mark_all_inbox_read(db: AsyncSession, owner_id: int) -> int:
    res = await db.execute(
        update(AutomationDispatch)
        .where(
            AutomationDispatch.owner_id == owner_id, AutomationDispatch.is_deleted == 0, AutomationDispatch.is_read.is_(False),
            AutomationDispatch.automation_id.in_(select(Automation.id).where(Automation.space_id.is_(None))),
        )
        .values(is_read=True)
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    return int(res.rowcount or 0)


class AutomationApprovalPolicyStore:
    """为自动化 Run 持久化 Standing Grants。"""

    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None:
        if run.automation_id is None:
            return None
        auto = await db.get(Automation, run.automation_id, populate_existing=True)
        if auto is None or auto.is_deleted != 0 or (auto.space_id is None and auto.owner_id != run.owner_id):
            return None
        return auto.id, auto.standing_grants, int(auto.standing_grants_version or 1)

    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool:
        if run.automation_id is None or run.automation_id != scope_id:
            return False
        conds = [Automation.id == scope_id, Automation.is_deleted == 0, Automation.standing_grants_version == expected_version]
        if run.space_id is None:
            conds.append(Automation.owner_id == run.owner_id)
        res = await db.execute(
            update(Automation).where(*conds)
            .values(standing_grants=policy, standing_grants_version=Automation.standing_grants_version + 1)
            .execution_options(synchronize_session=False)
        )
        return res.rowcount == 1


async def get_space_automation_owner_and_agent(db: AsyncSession, space_id: str, automation_id: str) -> tuple[int, int | None, int]:
    row = (
        await db.execute(
            select(Automation.owner_id, Automation.agent_id, Automation.version).where(
                Automation.id == automation_id, Automation.space_id == space_id, Automation.is_deleted == 0
            )
        )
    ).first()
    if row is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="空间自动任务不存在")
    return int(row[0]), (int(row[1]) if row[1] is not None else None), int(row[2])


async def count_failed_space_automations(db: AsyncSession, space_ids: Sequence[str]) -> dict[str, int]:
    ids = sorted({sid for sid in space_ids if sid})
    if not ids:
        return {}
    rows = (
        await db.execute(
            select(Automation.space_id, func.count(Automation.id))
            .where(
                Automation.space_id.in_(ids), Automation.is_deleted == 0,
                or_(
                    Automation.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value,
                    Automation.last_dispatch_status == AutomationDispatchState.FAILED.value,
                ),
            )
            .group_by(Automation.space_id)
        )
    ).all()
    return {str(sid): int(cnt or 0) for sid, cnt in rows if sid is not None}


async def pause_space_automations_by_agents(
    db: AsyncSession, space_id: str, agent_ids: Sequence[int], *, pause_reason: str = AutomationPauseReason.AGENT_DELETED.value
) -> int:
    ids = sorted({int(aid) for aid in agent_ids if aid})
    if not ids:
        return 0
    res = await db.execute(
        update(Automation)
        .where(Automation.space_id == space_id, Automation.agent_id.in_(ids), Automation.is_deleted == 0, Automation.state == AutomationState.ACTIVE.value)
        .values(state=AutomationState.PAUSED.value, pause_reason=pause_reason, next_run_at=None, version=Automation.version + 1)
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def cancel_space_automation_run_record(db: AsyncSession, space_id: str, automation_id: str, actor_id: int) -> AutomationOut:
    item = await _get_scoped(db, automation_id, actor_id, space_id)
    await _cancel_active_runs(db, automation_id, space_id=space_id)
    audit(db, "space_automation.run_cancelled", actor_id=actor_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await drain_run_notifications(db)
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=actor_id)
