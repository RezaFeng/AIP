# -*- coding: utf-8 -*-
"""自动化规则生命周期 CRUD、配额校验、Webhook 密钥管理、常驻授权（Standing Grants）与站内收件箱查询服务。"""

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
from app.core.settings import AutomationSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunInterrupt
from app.services.agents.service import SYSTEM_DEFAULT_AGENT_NAME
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
from app.services.agents.service import can_invoke_agent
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
from app.services.projects.service import (
    ProjectSummary,
    get_owned_project_summary,
    get_project_names_map,
    touch_project_activity,
)
from app.services.providers.availability import check_model_eligibility
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    drain_run_notifications,
    queue_run_notification,
    request_cancel,
    request_cancel_by_system,
)
from app.services.tools.approval import build_revoked_policy, serialize_policy_tools

WEBHOOK_CALLBACK_PREFIX = "/api/v2/automations/webhooks"

SpaceAutomationContextLookup = Callable[[AsyncSession, Sequence[str], int | None], Awaitable[dict[str, tuple[str, bool]]]]
SpaceMemberIdsLookup = Callable[[AsyncSession, int], Awaitable[list[str]]]

_SPACE_AUTOMATION_CONTEXT_LOOKUP: SpaceAutomationContextLookup | None = None
_SPACE_MEMBER_IDS_LOOKUP: SpaceMemberIdsLookup | None = None


def register_space_automation_context_provider(
    *,
    context_lookup: SpaceAutomationContextLookup | None,
    member_ids_lookup: SpaceMemberIdsLookup | None,
) -> None:
    """由 spaces 域注册只读空间元信息与成员空间列表查询回调，保持 automations 域零反向依赖。"""
    global _SPACE_AUTOMATION_CONTEXT_LOOKUP, _SPACE_MEMBER_IDS_LOOKUP
    _SPACE_AUTOMATION_CONTEXT_LOOKUP = context_lookup
    _SPACE_MEMBER_IDS_LOOKUP = member_ids_lookup


def _serialize_standing_grants(automation: Automation) -> AutomationStandingGrantsOut:
    policy = automation.standing_grants or {}
    tools = [
        AutomationStandingGrantToolOut(
            tool_id=item["tool_id"],
            connection_id=item["connection_id"],
            remote_name=item["remote_name"],
            name=item["name"] or f"工具 #{item['tool_id'] or ''}",
        )
        for item in serialize_policy_tools(policy)
    ]
    return AutomationStandingGrantsOut(
        mode=str(policy.get("mode") or SessionApprovalMode.ASK.value),
        version=int(automation.standing_grants_version or 1),
        tools=tools,
    )


def webhook_auth_settings(automation: Automation) -> tuple[WebhookAuthMode, str]:
    """从 trigger_config 单一真相源读取 Webhook 鉴权模式与请求头名称。"""
    cfg = automation.trigger_config or {}
    auth_mode = WebhookAuthMode(cfg.get("auth_mode") or WebhookAuthMode.BEARER_TOKEN.value)
    header_name = str(cfg.get("header_name") or "Authorization")
    return auth_mode, header_name


def _serialize_webhook_config(automation: Automation) -> AutomationWebhookConfigOut | None:
    if automation.trigger_type != AutomationTriggerType.WEBHOOK.value or not automation.webhook_key:
        return None
    auth_mode, header_name = webhook_auth_settings(automation)
    has_secret = bool(automation.webhook_secret_hash or automation.webhook_secret_encrypted)
    return AutomationWebhookConfigOut(
        webhook_key=automation.webhook_key,
        callback_path=f"{WEBHOOK_CALLBACK_PREFIX}/{automation.webhook_key}",
        auth_mode=auth_mode,
        header_name=header_name,
        secret_hint=automation.webhook_secret_hint,
        has_secret=has_secret,
    )


def _build_webhook_secret_values(auth_mode: WebhookAuthMode, *, secret: str | None = None) -> tuple[str, dict[str, Any]]:
    raw_secret = secret or generate_webhook_secret()
    values: dict[str, Any] = {
        "webhook_secret_hint": webhook_secret_hint(raw_secret),
    }
    if auth_mode == WebhookAuthMode.HMAC_SHA256:
        values["webhook_secret_encrypted"] = encrypt_credentials(raw_secret, {})
        values["webhook_secret_hash"] = None
    else:
        values["webhook_secret_hash"] = hash_webhook_secret(raw_secret)
        values["webhook_secret_encrypted"] = None
    return raw_secret, values


async def _cas_update_automation(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    expected_version: int,
    values: dict[str, Any],
) -> None:
    result = await db.execute(
        update(Automation)
        .where(
            Automation.id == automation_id,
            Automation.owner_id == owner_id,
            Automation.is_deleted == 0,
            Automation.version == expected_version,
        )
        .values(**values, version=Automation.version + 1)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="自动化配置版本已变化，请刷新后重试")


async def _validate_target_agent_and_model(
    db: AsyncSession,
    owner_id: int,
    *,
    agent_id: int | None,
    model_id: int | None,
) -> AgentConfig | None:
    agent: AgentConfig | None = None
    if agent_id is not None:
        agent = await db.get(AgentConfig, agent_id)
        if agent is None or agent.is_deleted != 0 or not await can_invoke_agent(db, agent_id, owner_id):
            if agent is not None and agent.is_deleted == 0 and agent.owner_id == owner_id and not agent.enabled:
                raise CustomException(status_code=409, error_code="AGENT_DISABLED", detail=f"智能体「{agent.name}」已停用，请先启用或更换智能体")
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="指定的智能体不存在或无权访问")
        if not agent.enabled:
            raise CustomException(status_code=409, error_code="AGENT_DISABLED", detail=f"智能体「{agent.name}」已停用，请先启用或更换智能体")
    if model_id is not None:
        model = await db.get(ModelCatalog, model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=agent.max_output_tokens if agent is not None else None,
            thinking_mode=agent.thinking_mode if agent is not None else None,
            requires_tools=False,
        )
        if issue is not None:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=f"指定模型不可用：{issue[1]}")
    return agent


def decrypt_automation_hmac_secret(automation: Automation) -> str | None:
    if not automation.webhook_secret_encrypted:
        return None
    secret, _ = decrypt_credentials(automation.webhook_secret_encrypted)
    return secret


async def serialize_automations_batch(
    db: AsyncSession,
    items: Sequence[Automation],
    *,
    actor_id: int | None = None,
) -> list[AutomationOut]:
    rows = list(items)
    if not rows:
        return []
    auto_ids = [item.id for item in rows]
    agent_ids = sorted({item.agent_id for item in rows if item.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        agent_rows = (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()
        agent_names = {row.id: row.name for row in agent_rows}

    owner_ids = sorted({int(item.owner_id) for item in rows if item.owner_id is not None})
    owner_names: dict[int, str] = {}
    if owner_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(owner_ids)))).all():
            owner_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()

    space_ids = sorted({str(item.space_id) for item in rows if item.space_id is not None})
    space_ctx: dict[str, tuple[str, bool]] = {}
    if space_ids and _SPACE_AUTOMATION_CONTEXT_LOOKUP is not None:
        space_ctx = await _SPACE_AUTOMATION_CONTEXT_LOOKUP(db, space_ids, actor_id)

    project_ids_by_owner: dict[int, list[str]] = {}
    for item in rows:
        if item.project_id is not None:
            project_ids_by_owner.setdefault(int(item.owner_id), []).append(str(item.project_id))
    project_names: dict[str, str] = {}
    for proj_owner_id, pids in project_ids_by_owner.items():
        project_names.update(await get_project_names_map(db, proj_owner_id, pids))

    active_runs_map: dict[str, str] = {}
    for aid, rid in (
        await db.execute(
            select(AgentRun.automation_id, AgentRun.id)
            .where(
                AgentRun.automation_id.in_(auto_ids),
                AgentRun.parent_run_id.is_(None),
                AgentRun.state.not_in(TERMINAL_STATES),
                AgentRun.is_deleted == 0,
            )
            .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
        )
    ).all():
        if aid is not None and str(aid) not in active_runs_map:
            active_runs_map[str(aid)] = str(rid)

    count_rows = (
        await db.execute(
            select(
                AutomationDispatch.automation_id,
                func.coalesce(func.sum(case((AutomationDispatch.is_read.is_(False), 1), else_=0)), 0),
                func.coalesce(
                    func.sum(
                        case(
                            (AutomationDispatch.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value, 1),
                            else_=0,
                        )
                    ),
                    0,
                ),
            )
            .where(
                AutomationDispatch.automation_id.in_(auto_ids),
                AutomationDispatch.is_deleted == 0,
            )
            .group_by(AutomationDispatch.automation_id)
        )
    ).all()
    unread_map = {str(aid): int(unread_cnt or 0) for aid, unread_cnt, _ in count_rows}
    wait_map = {str(aid): int(wait_cnt or 0) for aid, _, wait_cnt in count_rows}

    result: list[AutomationOut] = []
    for item in rows:
        summary = describe_trigger_zh(item.trigger_type, item.trigger_config or {}, item.timezone)
        if item.space_id is not None:
            space_title, is_space_admin = space_ctx.get(item.space_id, (None, False))
            can_manage = bool(actor_id is not None and (actor_id == item.owner_id or is_space_admin))
            scope_val: Literal["personal", "space"] = "space"
        else:
            space_title = None
            can_manage = actor_id is None or actor_id == item.owner_id
            scope_val = "personal"
        result.append(
            AutomationOut(
                id=item.id,
                owner_id=item.owner_id,
                owner_name=owner_names.get(item.owner_id),
                scope=scope_val,
                space_id=item.space_id,
                space_title=space_title,
                project_id=item.project_id,
                project_name=project_names.get(item.project_id) if item.project_id is not None else None,
                can_manage=can_manage,
                active_run_id=active_runs_map.get(item.id),
                name=item.name,
                description=item.description,
                prompt=item.prompt,
                agent_id=item.agent_id,
                agent_name=agent_names.get(item.agent_id) if item.agent_id is not None else SYSTEM_DEFAULT_AGENT_NAME,
                model_id=item.model_id,
                trigger_type=AutomationTriggerType(item.trigger_type),
                trigger_config=dict(item.trigger_config or {}),
                schedule_summary=summary,
                timezone=item.timezone,
                session_mode=AutomationSessionMode(item.session_mode),
                dedicated_session_id=item.dedicated_session_id,
                source_session_id=item.source_session_id,
                approval_policy=AutomationApprovalPolicy(item.approval_policy),
                standing_grants=_serialize_standing_grants(item),
                state=AutomationState(item.state),
                pause_reason=AutomationPauseReason(item.pause_reason) if item.pause_reason else None,
                consecutive_failures=int(item.consecutive_failures or 0),
                next_run_at=item.next_run_at,
                last_triggered_at=item.last_triggered_at,
                last_dispatch_status=AutomationDispatchState(item.last_dispatch_status) if item.last_dispatch_status else None,
                webhook=_serialize_webhook_config(item),
                unread_count=unread_map.get(item.id, 0),
                waiting_approval_count=wait_map.get(item.id, 0),
                version=int(item.version or 1),
                created_at=item.create_time,
                updated_at=item.update_time,
            )
        )
    return result


async def serialize_automation(
    db: AsyncSession,
    item: Automation,
    *,
    actor_id: int | None = None,
) -> AutomationOut:
    return (await serialize_automations_batch(db, [item], actor_id=actor_id))[0]


async def get_owned_automation(db: AsyncSession, automation_id: str, owner_id: int) -> Automation:
    item = await db.scalar(
        select(Automation).where(
            Automation.id == automation_id,
            Automation.owner_id == owner_id,
            Automation.space_id.is_(None),
            Automation.is_deleted == 0,
        )
    )
    if item is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="自动化规则不存在")
    return item


def preview_automation_schedule(
    body: AutomationSchedulePreviewIn,
    *,
    settings: AutomationSettings | None = None,
) -> AutomationSchedulePreviewOut:
    cfg = settings or AutomationSettings()
    try:
        summary, next_runs = preview_next_fires(
            body.trigger_type,
            body.trigger_config,
            body.timezone,
            count=body.count,
            min_interval_seconds=cfg.min_interval_seconds,
        )
        return AutomationSchedulePreviewOut(valid=True, schedule_summary=summary, next_runs=next_runs, error=None)
    except AutomationSpecError as exc:
        return AutomationSchedulePreviewOut(valid=False, schedule_summary="", next_runs=[], error=str(exc))


async def create_automation(
    db: AsyncSession,
    body: AutomationCreateIn,
    owner_id: int,
    *,
    settings: AutomationSettings | None = None,
    generate_secret_now: bool = True,
) -> AutomationCreateOut:
    cfg = settings or AutomationSettings()
    existing_count = await db.scalar(
        select(func.count(Automation.id)).where(
            Automation.owner_id == owner_id,
            Automation.space_id.is_(None),
            Automation.is_deleted == 0,
        )
    )
    if int(existing_count or 0) >= cfg.max_per_user:
        raise CustomException(
            status_code=409,
            error_code="AUTOMATION_QUOTA_EXCEEDED",
            detail=f"每位用户最多创建 {cfg.max_per_user} 条自动化规则，请先删除不再使用的规则",
        )

    cleaned_name = body.name.strip()
    cleaned_prompt = body.prompt.strip()
    if not cleaned_name:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化名称不能为空")
    if not cleaned_prompt:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="执行指令不能为空")

    project: ProjectSummary | None = None
    if body.project_id is not None:
        project = await get_owned_project_summary(db, body.project_id, owner_id, require_unarchived=True)

    resolved_agent_id = body.agent_id if body.agent_id is not None else (project.default_agent_id if project is not None else None)
    resolved_model_id = body.model_id if body.model_id is not None else (project.default_model_id if project is not None else None)
    await _validate_target_agent_and_model(db, owner_id, agent_id=resolved_agent_id, model_id=resolved_model_id)

    try:
        trigger_type, normalized_config, tz = normalize_trigger_spec(
            body.trigger_type,
            body.trigger_config,
            body.timezone,
            min_interval_seconds=cfg.min_interval_seconds,
        )
    except AutomationSpecError as exc:
        raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail=str(exc)) from None

    now = shanghai_now(naive=True)
    next_run_at = compute_next_run_at(trigger_type, normalized_config, tz, after_dt=now)
    if trigger_type == AutomationTriggerType.ONCE and next_run_at is None:
        raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail="一次性触发时间必须晚于当前时间")

    automation = Automation(
        id=str(uuid4()),
        owner_id=owner_id,
        project_id=project.id if project is not None else None,
        name=cleaned_name,
        description=body.description.strip() if body.description and body.description.strip() else None,
        prompt=cleaned_prompt,
        agent_id=resolved_agent_id,
        model_id=resolved_model_id,
        trigger_type=trigger_type.value,
        trigger_config=normalized_config,
        timezone=tz,
        session_mode=body.session_mode.value,
        source_session_id=body.source_session_id,
        approval_policy=body.approval_policy.value,
        standing_grants=None,
        standing_grants_version=1,
        state=AutomationState.ACTIVE.value,
        pause_reason=None,
        consecutive_failures=0,
        next_run_at=next_run_at,
        version=1,
        is_deleted=0,
        status=1,
    )

    plain_secret: str | None = None
    if trigger_type == AutomationTriggerType.WEBHOOK:
        automation.webhook_key = generate_webhook_key()
        if generate_secret_now:
            auth_mode = WebhookAuthMode(normalized_config["auth_mode"])
            plain_secret, secret_values = _build_webhook_secret_values(auth_mode)
            automation.webhook_secret_hint = secret_values["webhook_secret_hint"]
            automation.webhook_secret_hash = secret_values["webhook_secret_hash"]
            automation.webhook_secret_encrypted = secret_values["webhook_secret_encrypted"]

    db.add(automation)
    if project is not None:
        await touch_project_activity(db, project.id, owner_id)
    audit(db, "automation.created", actor_id=owner_id, target_id=resolved_agent_id, subject=automation.id)
    await db.commit()
    await db.refresh(automation)
    out = await serialize_automation(db, automation)
    return AutomationCreateOut(**out.model_dump(), webhook_secret=plain_secret)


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
) -> AutomationPageOut:
    if project_id is not None and unassigned:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="不能同时指定 project_id 与 unassigned")
    if space_id is not None and project_id is not None:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化不能同时归属协作空间与个人项目工作区")
    conditions: list[Any] = [Automation.is_deleted == 0]
    if scope == "personal":
        conditions.extend([Automation.owner_id == owner_id, Automation.space_id.is_(None)])
    else:
        member_space_ids = await _SPACE_MEMBER_IDS_LOOKUP(db, owner_id) if _SPACE_MEMBER_IDS_LOOKUP is not None else []
        if space_id is not None:
            member_space_ids = [sid for sid in member_space_ids if sid == space_id]
        if scope == "space":
            if not member_space_ids:
                return AutomationPageOut(items=[], total=0, page=page, page_size=page_size)
            conditions.append(Automation.space_id.in_(member_space_ids))
        else:
            personal_cond = and_(Automation.owner_id == owner_id, Automation.space_id.is_(None))
            if member_space_ids:
                conditions.append(or_(personal_cond, Automation.space_id.in_(member_space_ids)))
            else:
                conditions.append(personal_cond)
    if project_id is not None:
        conditions.append(Automation.project_id == project_id)
    elif unassigned:
        conditions.append(and_(Automation.project_id.is_(None), Automation.space_id.is_(None)))
    if state is not None:
        conditions.append(Automation.state == state.value)
    if trigger_type is not None:
        conditions.append(Automation.trigger_type == trigger_type.value)
    if search and search.strip():
        pattern = f"%{search.strip()}%"
        conditions.append(or_(Automation.name.ilike(pattern), Automation.prompt.ilike(pattern)))

    total = await db.scalar(select(func.count(Automation.id)).where(*conditions))
    rows = (
        await db.scalars(
            select(Automation)
            .where(*conditions)
            .order_by(Automation.update_time.desc(), Automation.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    items = await serialize_automations_batch(db, rows, actor_id=owner_id)
    return AutomationPageOut(items=items, total=int(total or 0), page=page, page_size=page_size)


async def update_automation(
    db: AsyncSession,
    automation_id: str,
    body: AutomationUpdateIn,
    owner_id: int,
    *,
    expected_version: int | None = None,
    settings: AutomationSettings | None = None,
) -> AutomationOut:
    cfg = settings or AutomationSettings()
    item = await get_owned_automation(db, automation_id, owner_id)
    target_version = item.version if expected_version is None else expected_version
    if item.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="自动化配置版本已变化，请刷新后重试")

    changes = body.model_dump(exclude_unset=True)
    if not changes:
        return await serialize_automation(db, item)

    target_agent_id = changes["agent_id"] if "agent_id" in changes else item.agent_id
    target_model_id = changes["model_id"] if "model_id" in changes else item.model_id
    if "agent_id" in changes or "model_id" in changes:
        await _validate_target_agent_and_model(db, owner_id, agent_id=target_agent_id, model_id=target_model_id)

    updates: dict[str, Any] = {}
    moved_to_project: ProjectSummary | None = None
    if "project_id" in body.model_fields_set:
        target_project_id = body.project_id
        if target_project_id is not None:
            if item.space_id is not None:
                raise CustomException(
                    status_code=422,
                    error_code="VALIDATION_ERROR",
                    detail="自动化不能同时归属协作空间与个人项目工作区",
                )
            moved_to_project = await get_owned_project_summary(
                db, target_project_id, owner_id, require_unarchived=True
            )
            updates["project_id"] = moved_to_project.id
        else:
            updates["project_id"] = None
    if "name" in changes:
        if not changes["name"] or not str(changes["name"]).strip():
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化名称不能为空")
        updates["name"] = str(changes["name"]).strip()
    if "description" in changes:
        updates["description"] = str(changes["description"]).strip() if changes["description"] and str(changes["description"]).strip() else None
    if "prompt" in changes:
        if not changes["prompt"] or not str(changes["prompt"]).strip():
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="执行指令不能为空")
        updates["prompt"] = str(changes["prompt"]).strip()
    if "agent_id" in changes:
        updates["agent_id"] = target_agent_id
        if target_agent_id != item.agent_id and item.dedicated_session_id is not None:
            updates["dedicated_session_id"] = None
    if "model_id" in changes:
        updates["model_id"] = target_model_id
    if "session_mode" in changes and changes["session_mode"] is not None:
        updates["session_mode"] = AutomationSessionMode(changes["session_mode"]).value
    if "approval_policy" in changes and changes["approval_policy"] is not None:
        updates["approval_policy"] = AutomationApprovalPolicy(changes["approval_policy"]).value

    schedule_fields_present = any(key in changes for key in ("trigger_type", "trigger_config", "timezone"))
    if schedule_fields_present:
        raw_type = changes.get("trigger_type") or item.trigger_type
        raw_cfg = changes["trigger_config"] if "trigger_config" in changes and changes["trigger_config"] is not None else item.trigger_config
        raw_tz = changes.get("timezone") or item.timezone
        try:
            resolved_type, normalized_cfg, resolved_tz = normalize_trigger_spec(
                raw_type,
                raw_cfg,
                raw_tz,
                min_interval_seconds=cfg.min_interval_seconds,
            )
        except AutomationSpecError as exc:
            raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail=str(exc)) from None
        schedule_actually_changed = (
            resolved_type.value != item.trigger_type
            or normalized_cfg != (item.trigger_config or {})
            or resolved_tz != item.timezone
        )
        if schedule_actually_changed:
            updates["trigger_type"] = resolved_type.value
            updates["trigger_config"] = normalized_cfg
            updates["timezone"] = resolved_tz
            if resolved_type == AutomationTriggerType.WEBHOOK:
                updates["next_run_at"] = None
                if not item.webhook_key:
                    updates["webhook_key"] = generate_webhook_key()
                prev_auth_mode = (item.trigger_config or {}).get("auth_mode")
                if item.trigger_type != AutomationTriggerType.WEBHOOK.value or prev_auth_mode != normalized_cfg["auth_mode"]:
                    updates["webhook_secret_hash"] = None
                    updates["webhook_secret_encrypted"] = None
                    updates["webhook_secret_hint"] = None
                if item.state == AutomationState.COMPLETED.value:
                    updates["state"] = AutomationState.ACTIVE.value
                    updates["pause_reason"] = None
                    updates["consecutive_failures"] = 0
            else:
                if item.trigger_type == AutomationTriggerType.WEBHOOK.value:
                    updates["webhook_secret_hash"] = None
                    updates["webhook_secret_encrypted"] = None
                    updates["webhook_secret_hint"] = None
                now = shanghai_now(naive=True)
                next_at = compute_next_run_at(resolved_type, normalized_cfg, resolved_tz, after_dt=now)
                if resolved_type == AutomationTriggerType.ONCE and item.state != AutomationState.PAUSED.value and next_at is None:
                    raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail="一次性触发时间必须晚于当前时间")
                if item.state == AutomationState.COMPLETED.value and next_at is not None:
                    updates["state"] = AutomationState.ACTIVE.value
                    updates["pause_reason"] = None
                    updates["consecutive_failures"] = 0
                    updates["next_run_at"] = next_at
                else:
                    updates["next_run_at"] = next_at if item.state == AutomationState.ACTIVE.value else None

    if not updates:
        return await serialize_automation(db, item)

    await _cas_update_automation(db, automation_id, owner_id, expected_version=target_version, values=updates)
    if moved_to_project is not None:
        await touch_project_activity(db, moved_to_project.id, owner_id)
    audit(db, "automation.updated", actor_id=owner_id, target_id=target_agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item)


async def pause_automation(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
) -> AutomationOut:
    item = await get_owned_automation(db, automation_id, owner_id)
    target_version = item.version if expected_version is None else expected_version
    if item.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="自动化配置版本已变化，请刷新后重试")
    if item.state == AutomationState.COMPLETED.value:
        raise CustomException(status_code=409, error_code="AUTOMATION_COMPLETED", detail="已完成的一次性自动化无需暂停")
    await _cas_update_automation(
        db,
        automation_id,
        owner_id,
        expected_version=target_version,
        values={
            "state": AutomationState.PAUSED.value,
            "pause_reason": AutomationPauseReason.MANUAL.value,
            "next_run_at": None,
        },
    )
    audit(db, "automation.paused", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item)


async def resume_automation(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
) -> AutomationOut:
    item = await get_owned_automation(db, automation_id, owner_id)
    target_version = item.version if expected_version is None else expected_version
    if item.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="自动化配置版本已变化，请刷新后重试")
    await _validate_target_agent_and_model(db, owner_id, agent_id=item.agent_id, model_id=item.model_id)
    if item.project_id is not None:
        await get_owned_project_summary(db, item.project_id, owner_id, require_unarchived=True)
    now = shanghai_now(naive=True)
    next_at = compute_next_run_at(item.trigger_type, item.trigger_config or {}, item.timezone, after_dt=now)
    if item.trigger_type == AutomationTriggerType.ONCE.value and next_at is None:
        raise CustomException(status_code=409, error_code="SCHEDULE_EXPIRED", detail="一次性触发时间已过，请先更新时间后再启用")
    await _cas_update_automation(
        db,
        automation_id,
        owner_id,
        expected_version=target_version,
        values={
            "state": AutomationState.ACTIVE.value,
            "pause_reason": None,
            "consecutive_failures": 0,
            "next_run_at": next_at,
        },
    )
    audit(db, "automation.resumed", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item)


async def delete_automation(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    expected_version: int | None = None,
    redis_enabled: bool = False,
) -> None:
    item = await get_owned_automation(db, automation_id, owner_id)
    target_version = item.version if expected_version is None else expected_version
    if item.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="自动化配置版本已变化，请刷新后重试")
    await _cas_update_automation(
        db,
        automation_id,
        owner_id,
        expected_version=target_version,
        values={
            "is_deleted": 1,
            "state": AutomationState.PAUSED.value,
            "next_run_at": None,
            "webhook_secret_hash": None,
            "webhook_secret_encrypted": None,
        },
    )
    active_runs = (
        await db.execute(
            select(AgentRun.id, AgentRun.owner_id).where(
                AgentRun.automation_id == automation_id,
                AgentRun.owner_id == owner_id,
                AgentRun.state.not_in(TERMINAL_STATES),
            )
        )
    ).all()
    for run_id, run_owner_id in active_runs:
        updated = await request_cancel(db, run_id, run_owner_id)
        queue_run_notification(db, updated.id, terminal=(updated.state in TERMINAL_STATES))
    audit(db, "automation.deleted", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)


async def rotate_webhook_secret(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    expected_version: int,
) -> WebhookSecretRotateOut:
    item = await get_owned_automation(db, automation_id, owner_id)
    if item.trigger_type != AutomationTriggerType.WEBHOOK.value:
        raise CustomException(status_code=409, error_code="NOT_WEBHOOK_AUTOMATION", detail="仅 Webhook 类型自动化支持生成或轮换回调密钥")
    if item.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="自动化配置版本已变化，请刷新后重试")
    auth_mode, _ = webhook_auth_settings(item)
    plain_secret, secret_values = _build_webhook_secret_values(auth_mode)
    if not item.webhook_key:
        secret_values["webhook_key"] = generate_webhook_key()
    await _cas_update_automation(db, automation_id, owner_id, expected_version=expected_version, values=secret_values)
    audit(db, "automation.webhook_secret_rotated", actor_id=owner_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    webhook_out = _serialize_webhook_config(item)
    if webhook_out is None:
        raise CustomException(status_code=409, error_code="NOT_WEBHOOK_AUTOMATION", detail="Webhook 接入配置不可用")
    return WebhookSecretRotateOut(webhook=webhook_out, webhook_secret=plain_secret, version=item.version)


async def revoke_standing_grants(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    expected_grants_version: int,
    tool_id: int | None = None,
) -> AutomationOut:
    item = await get_owned_automation(db, automation_id, owner_id)
    if item.standing_grants_version != expected_grants_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="常驻授权版本已变化，请刷新后重试")
    policy = build_revoked_policy(item.standing_grants, tool_id)
    result = await db.execute(
        update(Automation)
        .where(
            Automation.id == automation_id,
            Automation.owner_id == owner_id,
            Automation.is_deleted == 0,
            Automation.standing_grants_version == expected_grants_version,
        )
        .values(
            standing_grants=policy,
            standing_grants_version=Automation.standing_grants_version + 1,
        )
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="常驻授权版本已变化，请刷新后重试")
    audit(db, "automation.standing_grants_revoked", actor_id=owner_id, target_id=tool_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item)


async def find_pending_human_interrupts_by_roots(
    db: AsyncSession,
    root_run_ids: Sequence[str],
) -> dict[str, tuple[str, str]]:
    """批量查找每个根运行及其委派子运行下待处理的人工中断，优先返回 tool_approval。"""
    ids = sorted({rid for rid in root_run_ids if rid})
    if not ids:
        return {}
    root_expr = func.coalesce(AgentRun.parent_run_id, AgentRun.id)
    rows = (
        await db.execute(
            select(root_expr, RunInterrupt.run_id, RunInterrupt.kind)
            .join(AgentRun, AgentRun.id == RunInterrupt.run_id)
            .where(
                RunInterrupt.state == InterruptState.PENDING,
                RunInterrupt.kind != InterruptKind.DELEGATION,
                or_(
                    AgentRun.id.in_(ids),
                    AgentRun.parent_run_id.in_(ids),
                ),
            )
            .order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc())
        )
    ).all()
    result: dict[str, tuple[str, str]] = {}
    for root_id, int_run_id, int_kind in rows:
        key = str(root_id)
        kind_str = str(int_kind)
        existing = result.get(key)
        if existing is None or (existing[1] != InterruptKind.TOOL_APPROVAL.value and kind_str == InterruptKind.TOOL_APPROVAL.value):
            result[key] = (str(int_run_id), kind_str)
    return result


def serialize_dispatch(
    row: AutomationDispatch,
    *,
    automation_name: str,
    project_id: str | None = None,
    project_name: str | None = None,
    pending_interrupt_run_id: str | None = None,
    pending_interrupt_kind: str | None = None,
) -> AutomationDispatchOut:
    return AutomationDispatchOut(
        id=row.id,
        automation_id=row.automation_id,
        automation_name=automation_name,
        project_id=project_id,
        project_name=project_name,
        trigger_source=AutomationDispatchSource(row.trigger_source),
        scheduled_at=row.scheduled_at,
        triggered_at=row.triggered_at,
        finished_at=row.finished_at,
        dispatch_state=AutomationDispatchState(row.dispatch_state),
        reason_code=row.reason_code,
        error_message=row.error_message,
        session_id=row.session_id,
        run_id=row.run_id,
        pending_interrupt_run_id=pending_interrupt_run_id,
        pending_interrupt_kind=pending_interrupt_kind,
        result_summary=row.result_summary,
        broadcast_message_seq=row.broadcast_message_seq,
        is_read=bool(row.is_read),
    )


async def _serialize_dispatches(
    db: AsyncSession,
    dispatches: Sequence[AutomationDispatch],
    *,
    automation_name_override: str | None = None,
    project_id_override: str | None = None,
    project_owner_id: int | None = None,
) -> list[AutomationDispatchOut]:
    rows = list(dispatches)
    if not rows:
        return []
    auto_names: dict[str, str] = {}
    auto_projects: dict[str, str | None] = {}
    project_ids_by_owner: dict[int, list[str]] = {}
    if automation_name_override is None:
        auto_ids = sorted({row.automation_id for row in rows})
        auto_rows = (
            await db.execute(
                select(Automation.id, Automation.name, Automation.project_id, Automation.owner_id).where(
                    Automation.id.in_(auto_ids)
                )
            )
        ).all()
        for aid, name, pid, a_owner_id in auto_rows:
            auto_names[str(aid)] = str(name)
            auto_projects[str(aid)] = str(pid) if pid is not None else None
            if pid is not None:
                project_ids_by_owner.setdefault(int(a_owner_id), []).append(str(pid))
    elif project_id_override is not None and project_owner_id is not None:
        project_ids_by_owner[int(project_owner_id)] = [str(project_id_override)]

    project_names: dict[str, str] = {}
    for proj_owner_id, pids in project_ids_by_owner.items():
        project_names.update(await get_project_names_map(db, proj_owner_id, pids))

    waiting_root_ids = [
        row.run_id
        for row in rows
        if row.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value and row.run_id
    ]
    pending_map = await find_pending_human_interrupts_by_roots(db, waiting_root_ids) if waiting_root_ids else {}
    return [
        serialize_dispatch(
            row,
            automation_name=(
                automation_name_override
                if automation_name_override is not None
                else auto_names.get(row.automation_id, "已删除自动化")
            ),
            project_id=(
                project_id_override
                if automation_name_override is not None
                else auto_projects.get(row.automation_id)
            ),
            project_name=(
                project_names.get(project_id_override)
                if automation_name_override is not None and project_id_override is not None
                else (
                    project_names.get(auto_projects[row.automation_id])
                    if row.automation_id in auto_projects and auto_projects[row.automation_id] is not None
                    else None
                )
            ),
            pending_interrupt_run_id=pending_map[row.run_id][0] if row.run_id and row.run_id in pending_map else None,
            pending_interrupt_kind=pending_map[row.run_id][1] if row.run_id and row.run_id in pending_map else None,
        )
        for row in rows
    ]


async def _query_inbox_counts(db: AsyncSession, owner_id: int) -> AutomationInboxSummaryOut:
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
            .where(
                AutomationDispatch.owner_id == owner_id,
                AutomationDispatch.is_deleted == 0,
                Automation.space_id.is_(None),
            )
        )
    ).one()
    return AutomationInboxSummaryOut(
        unread_count=int(row[0] or 0),
        waiting_approval_count=int(row[1] or 0),
        attention_count=int(row[2] or 0),
    )


async def get_inbox_summary(db: AsyncSession, owner_id: int) -> AutomationInboxSummaryOut:
    return await _query_inbox_counts(db, owner_id)


async def list_automation_dispatches(
    db: AsyncSession,
    automation_id: str,
    owner_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
) -> AutomationDispatchPageOut:
    automation = await get_owned_automation(db, automation_id, owner_id)
    conditions = [
        AutomationDispatch.automation_id == automation_id,
        AutomationDispatch.owner_id == owner_id,
        AutomationDispatch.is_deleted == 0,
    ]
    total = await db.scalar(select(func.count(AutomationDispatch.id)).where(*conditions))
    rows = (
        await db.scalars(
            select(AutomationDispatch)
            .where(*conditions)
            .order_by(AutomationDispatch.triggered_at.desc(), AutomationDispatch.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return AutomationDispatchPageOut(
        items=await _serialize_dispatches(
            db,
            rows,
            automation_name_override=automation.name,
            project_id_override=automation.project_id,
            project_owner_id=automation.owner_id,
        ),
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def list_inbox(
    db: AsyncSession,
    owner_id: int,
    *,
    filter_kind: str = "all",
    project_id: str | None = None,
    unassigned: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> AutomationInboxPageOut:
    if project_id is not None and unassigned:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="不能同时指定 project_id 与 unassigned")
    conditions = [
        AutomationDispatch.owner_id == owner_id,
        AutomationDispatch.is_deleted == 0,
        Automation.space_id.is_(None),
    ]
    if project_id is not None:
        conditions.append(Automation.project_id == project_id)
    elif unassigned:
        conditions.append(and_(Automation.project_id.is_(None), Automation.space_id.is_(None)))
    if filter_kind == "unread":
        conditions.append(AutomationDispatch.is_read.is_(False))
    elif filter_kind == "waiting_approval":
        conditions.append(AutomationDispatch.dispatch_state == AutomationDispatchState.WAITING_APPROVAL.value)
    elif filter_kind == "failed":
        conditions.append(
            AutomationDispatch.dispatch_state.in_(
                (AutomationDispatchState.FAILED.value, AutomationDispatchState.MISSED.value)
            )
        )

    total = await db.scalar(
        select(func.count(AutomationDispatch.id))
        .join(Automation, Automation.id == AutomationDispatch.automation_id)
        .where(*conditions)
    )
    rows = (
        await db.scalars(
            select(AutomationDispatch)
            .join(Automation, Automation.id == AutomationDispatch.automation_id)
            .where(*conditions)
            .order_by(AutomationDispatch.triggered_at.desc(), AutomationDispatch.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    summary = await _query_inbox_counts(db, owner_id)
    return AutomationInboxPageOut(
        items=await _serialize_dispatches(db, rows),
        total=int(total or 0),
        page=page,
        page_size=page_size,
        unread_count=summary.unread_count,
        waiting_approval_count=summary.waiting_approval_count,
        attention_count=summary.attention_count,
    )


async def mark_dispatch_read(db: AsyncSession, dispatch_id: str, owner_id: int) -> None:
    row = await db.scalar(
        select(AutomationDispatch).where(
            AutomationDispatch.id == dispatch_id,
            AutomationDispatch.owner_id == owner_id,
            AutomationDispatch.is_deleted == 0,
        )
    )
    if row is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="触发记录不存在")
    if not row.is_read:
        row.is_read = True
        await db.commit()


async def mark_all_inbox_read(db: AsyncSession, owner_id: int) -> int:
    personal_auto_ids = select(Automation.id).where(Automation.space_id.is_(None))
    result = await db.execute(
        update(AutomationDispatch)
        .where(
            AutomationDispatch.owner_id == owner_id,
            AutomationDispatch.is_deleted == 0,
            AutomationDispatch.is_read.is_(False),
            AutomationDispatch.automation_id.in_(personal_auto_ids),
        )
        .values(is_read=True)
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    return int(result.rowcount or 0)


class AutomationApprovalPolicyStore:
    """实现 tools/approval.py 的 ApprovalPolicyStore 协议，为自动化 Run 持久化 Standing Grants。"""

    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None:
        if run.automation_id is None:
            return None
        automation = await db.get(Automation, run.automation_id, populate_existing=True)
        if automation is None or automation.is_deleted != 0:
            return None
        if automation.space_id is None and automation.owner_id != run.owner_id:
            return None
        return automation.id, automation.standing_grants, int(automation.standing_grants_version or 1)

    async def write(
        self,
        db: AsyncSession,
        run: AgentRun,
        scope_id: str,
        expected_version: int,
        policy: dict,
    ) -> bool:
        if run.automation_id is None or run.automation_id != scope_id:
            return False
        conds = [
            Automation.id == scope_id,
            Automation.is_deleted == 0,
            Automation.standing_grants_version == expected_version,
        ]
        if run.space_id is None:
            conds.append(Automation.owner_id == run.owner_id)
        result = await db.execute(
            update(Automation)
            .where(*conds)
            .values(
                standing_grants=policy,
                standing_grants_version=Automation.standing_grants_version + 1,
            )
            .execution_options(synchronize_session=False)
        )
        return result.rowcount == 1


# ── 协作空间自动任务领域接口（封装 Automation ORM，供 spaces 域单向复用） ──


async def _get_space_automation(db: AsyncSession, space_id: str, automation_id: str) -> Automation:
    item = await db.scalar(
        select(Automation).where(
            Automation.id == automation_id,
            Automation.space_id == space_id,
            Automation.is_deleted == 0,
        )
    )
    if item is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="空间自动任务不存在")
    return item


async def _cas_update_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    *,
    expected_version: int,
    values: dict[str, Any],
) -> None:
    result = await db.execute(
        update(Automation)
        .where(
            Automation.id == automation_id,
            Automation.space_id == space_id,
            Automation.is_deleted == 0,
            Automation.version == expected_version,
        )
        .values(**values, version=Automation.version + 1)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="空间自动任务版本已变化，请刷新后重试")


async def count_failed_space_automations(db: AsyncSession, space_ids: Sequence[str]) -> dict[str, int]:
    """批量统计每个协作空间中处于失败或连续失败熔断暂停状态的自动任务数。"""
    ids = sorted({sid for sid in space_ids if sid})
    if not ids:
        return {}
    rows = (
        await db.execute(
            select(Automation.space_id, func.count(Automation.id))
            .where(
                Automation.space_id.in_(ids),
                Automation.is_deleted == 0,
                or_(
                    Automation.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value,
                    Automation.last_dispatch_status == AutomationDispatchState.FAILED.value,
                ),
            )
            .group_by(Automation.space_id)
        )
    ).all()
    return {str(sid): int(cnt or 0) for sid, cnt in rows if sid is not None}


async def create_space_automation_record(
    db: AsyncSession,
    space_id: str,
    body: AutomationCreateIn,
    creator_id: int,
    *,
    settings: AutomationSettings | None = None,
) -> AutomationCreateOut:
    if body.project_id is not None:
        raise CustomException(
            status_code=422,
            error_code="VALIDATION_ERROR",
            detail="自动化不能同时归属协作空间与个人项目工作区",
        )
    cfg = settings or AutomationSettings()
    existing_count = await db.scalar(
        select(func.count(Automation.id)).where(Automation.space_id == space_id, Automation.is_deleted == 0)
    )
    if int(existing_count or 0) >= cfg.max_per_user:
        raise CustomException(
            status_code=409,
            error_code="AUTOMATION_QUOTA_EXCEEDED",
            detail=f"每个协作空间最多创建 {cfg.max_per_user} 条自动任务，请先删除不再使用的规则",
        )
    cleaned_name = body.name.strip()
    cleaned_prompt = body.prompt.strip()
    if not cleaned_name:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化名称不能为空")
    if not cleaned_prompt:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="执行指令不能为空")
    if body.model_id is not None:
        await _validate_target_agent_and_model(db, creator_id, agent_id=None, model_id=body.model_id)

    try:
        trigger_type, normalized_config, tz = normalize_trigger_spec(
            body.trigger_type,
            body.trigger_config,
            body.timezone,
            min_interval_seconds=cfg.min_interval_seconds,
        )
    except AutomationSpecError as exc:
        raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail=str(exc)) from None

    now = shanghai_now(naive=True)
    next_run_at = compute_next_run_at(trigger_type, normalized_config, tz, after_dt=now)
    if trigger_type == AutomationTriggerType.ONCE and next_run_at is None:
        raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail="一次性触发时间必须晚于当前时间")

    automation = Automation(
        id=str(uuid4()),
        owner_id=creator_id,
        space_id=space_id,
        name=cleaned_name,
        description=body.description.strip() if body.description and body.description.strip() else None,
        prompt=cleaned_prompt,
        agent_id=body.agent_id,
        model_id=body.model_id,
        trigger_type=trigger_type.value,
        trigger_config=normalized_config,
        timezone=tz,
        session_mode=body.session_mode.value,
        source_session_id=None,
        approval_policy=body.approval_policy.value,
        standing_grants=None,
        standing_grants_version=1,
        state=AutomationState.ACTIVE.value,
        pause_reason=None,
        consecutive_failures=0,
        next_run_at=next_run_at,
        version=1,
        is_deleted=0,
        status=1,
    )
    plain_secret: str | None = None
    if trigger_type == AutomationTriggerType.WEBHOOK:
        automation.webhook_key = generate_webhook_key()
        auth_mode = WebhookAuthMode(normalized_config["auth_mode"])
        plain_secret, secret_values = _build_webhook_secret_values(auth_mode)
        automation.webhook_secret_hint = secret_values["webhook_secret_hint"]
        automation.webhook_secret_hash = secret_values["webhook_secret_hash"]
        automation.webhook_secret_encrypted = secret_values["webhook_secret_encrypted"]

    db.add(automation)
    audit(db, "space_automation.created", actor_id=creator_id, target_id=body.agent_id, subject=automation.id)
    await db.commit()
    await db.refresh(automation)
    out = await serialize_automation(db, automation, actor_id=creator_id)
    return AutomationCreateOut(**out.model_dump(), webhook_secret=plain_secret)


async def list_space_automation_records(
    db: AsyncSession,
    space_id: str,
    *,
    actor_id: int | None = None,
    state: AutomationState | None = None,
    trigger_type: AutomationTriggerType | None = None,
    search: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> AutomationPageOut:
    conditions = [Automation.space_id == space_id, Automation.is_deleted == 0]
    if state is not None:
        conditions.append(Automation.state == state.value)
    if trigger_type is not None:
        conditions.append(Automation.trigger_type == trigger_type.value)
    if search and search.strip():
        pattern = f"%{search.strip()}%"
        conditions.append(or_(Automation.name.ilike(pattern), Automation.prompt.ilike(pattern)))
    total = await db.scalar(select(func.count(Automation.id)).where(*conditions))
    rows = (
        await db.scalars(
            select(Automation)
            .where(*conditions)
            .order_by(Automation.update_time.desc(), Automation.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return AutomationPageOut(
        items=await serialize_automations_batch(db, rows, actor_id=actor_id),
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def get_space_automation_record(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    *,
    actor_id: int | None = None,
) -> AutomationOut:
    item = await _get_space_automation(db, space_id, automation_id)
    return await serialize_automation(db, item, actor_id=actor_id)


async def update_space_automation_record(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    body: AutomationUpdateIn,
    actor_id: int,
    *,
    expected_version: int | None = None,
    new_owner_id: int | None = None,
    settings: AutomationSettings | None = None,
) -> AutomationOut:
    cfg = settings or AutomationSettings()
    item = await _get_space_automation(db, space_id, automation_id)
    target_version = item.version if expected_version is None else expected_version
    if item.version != target_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="空间自动任务版本已变化，请刷新后重试")
    changes = body.model_dump(exclude_unset=True)
    if "project_id" in changes and changes["project_id"] is not None:
        raise CustomException(
            status_code=422,
            error_code="VALIDATION_ERROR",
            detail="自动化不能同时归属协作空间与个人项目工作区",
        )
    if not changes and new_owner_id is None:
        return await serialize_automation(db, item, actor_id=actor_id)
    target_agent_id = changes["agent_id"] if "agent_id" in changes else item.agent_id
    target_model_id = changes["model_id"] if "model_id" in changes else item.model_id
    if "model_id" in changes and target_model_id is not None:
        await _validate_target_agent_and_model(db, actor_id, agent_id=None, model_id=target_model_id)

    updates: dict[str, Any] = {}
    if new_owner_id is not None and new_owner_id != item.owner_id:
        updates["owner_id"] = int(new_owner_id)
    if "name" in changes:
        if not changes["name"] or not str(changes["name"]).strip():
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="自动化名称不能为空")
        updates["name"] = str(changes["name"]).strip()
    if "description" in changes:
        updates["description"] = str(changes["description"]).strip() if changes["description"] and str(changes["description"]).strip() else None
    if "prompt" in changes:
        if not changes["prompt"] or not str(changes["prompt"]).strip():
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="执行指令不能为空")
        updates["prompt"] = str(changes["prompt"]).strip()
    if "agent_id" in changes:
        updates["agent_id"] = target_agent_id
        if target_agent_id != item.agent_id and item.dedicated_session_id is not None:
            updates["dedicated_session_id"] = None
    if "model_id" in changes:
        updates["model_id"] = target_model_id
    if "session_mode" in changes and changes["session_mode"] is not None:
        updates["session_mode"] = AutomationSessionMode(changes["session_mode"]).value
    if "approval_policy" in changes and changes["approval_policy"] is not None:
        updates["approval_policy"] = AutomationApprovalPolicy(changes["approval_policy"]).value

    schedule_fields_present = any(key in changes for key in ("trigger_type", "trigger_config", "timezone"))
    if schedule_fields_present:
        raw_type = changes.get("trigger_type") or item.trigger_type
        raw_cfg = changes["trigger_config"] if "trigger_config" in changes and changes["trigger_config"] is not None else item.trigger_config
        raw_tz = changes.get("timezone") or item.timezone
        try:
            resolved_type, normalized_cfg, resolved_tz = normalize_trigger_spec(
                raw_type,
                raw_cfg,
                raw_tz,
                min_interval_seconds=cfg.min_interval_seconds,
            )
        except AutomationSpecError as exc:
            raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail=str(exc)) from None
        if (
            resolved_type.value != item.trigger_type
            or normalized_cfg != (item.trigger_config or {})
            or resolved_tz != item.timezone
        ):
            updates["trigger_type"] = resolved_type.value
            updates["trigger_config"] = normalized_cfg
            updates["timezone"] = resolved_tz
            if resolved_type == AutomationTriggerType.WEBHOOK:
                updates["next_run_at"] = None
                if not item.webhook_key:
                    updates["webhook_key"] = generate_webhook_key()
            else:
                now = shanghai_now(naive=True)
                next_at = compute_next_run_at(resolved_type, normalized_cfg, resolved_tz, after_dt=now)
                if resolved_type == AutomationTriggerType.ONCE and item.state != AutomationState.PAUSED.value and next_at is None:
                    raise CustomException(status_code=422, error_code="INVALID_SCHEDULE", detail="一次性触发时间必须晚于当前时间")
                updates["next_run_at"] = next_at if item.state == AutomationState.ACTIVE.value else None

    if not updates:
        return await serialize_automation(db, item, actor_id=actor_id)
    await _cas_update_space_automation(db, space_id, automation_id, expected_version=target_version, values=updates)
    audit(db, "space_automation.updated", actor_id=actor_id, target_id=target_agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=actor_id)


async def set_space_automation_state(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    paused: bool,
    expected_version: int,
    new_owner_id: int | None = None,
) -> AutomationOut:
    item = await _get_space_automation(db, space_id, automation_id)
    if item.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="空间自动任务版本已变化，请刷新后重试")
    if paused:
        if item.state == AutomationState.COMPLETED.value:
            raise CustomException(status_code=409, error_code="AUTOMATION_COMPLETED", detail="已完成的一次性自动化无需暂停")
        values: dict[str, Any] = {
            "state": AutomationState.PAUSED.value,
            "pause_reason": AutomationPauseReason.MANUAL.value,
            "next_run_at": None,
        }
        action = "space_automation.paused"
    else:
        now = shanghai_now(naive=True)
        next_at = compute_next_run_at(item.trigger_type, item.trigger_config or {}, item.timezone, after_dt=now)
        if item.trigger_type == AutomationTriggerType.ONCE.value and next_at is None:
            raise CustomException(status_code=409, error_code="SCHEDULE_EXPIRED", detail="一次性触发时间已过，请先更新时间后再启用")
        values = {
            "state": AutomationState.ACTIVE.value,
            "pause_reason": None,
            "consecutive_failures": 0,
            "last_dispatch_status": (
                None if item.last_dispatch_status == AutomationDispatchState.FAILED.value else item.last_dispatch_status
            ),
            "next_run_at": next_at,
        }
        if new_owner_id is not None and new_owner_id != item.owner_id:
            values["owner_id"] = int(new_owner_id)
        action = "space_automation.resumed"
    await _cas_update_space_automation(db, space_id, automation_id, expected_version=expected_version, values=values)
    audit(db, action, actor_id=actor_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=actor_id)


async def pause_space_automations_by_agents(
    db: AsyncSession,
    space_id: str,
    agent_ids: Sequence[int],
    *,
    pause_reason: str = AutomationPauseReason.AGENT_DELETED.value,
) -> int:
    ids = sorted({int(aid) for aid in agent_ids if aid})
    if not ids:
        return 0
    res = await db.execute(
        update(Automation)
        .where(
            Automation.space_id == space_id,
            Automation.agent_id.in_(ids),
            Automation.is_deleted == 0,
            Automation.state == AutomationState.ACTIVE.value,
        )
        .values(
            state=AutomationState.PAUSED.value,
            pause_reason=pause_reason,
            next_run_at=None,
            version=Automation.version + 1,
        )
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def pause_space_automations_by_owner_and_agents(
    db: AsyncSession,
    space_id: str,
    owner_id: int,
    agent_ids: Sequence[int],
    *,
    pause_reason: str = AutomationPauseReason.OWNER_INACTIVE.value,
) -> int:
    ids = sorted({int(aid) for aid in agent_ids if aid})
    if not ids:
        return 0
    res = await db.execute(
        update(Automation)
        .where(
            Automation.space_id == space_id,
            Automation.owner_id == owner_id,
            Automation.agent_id.in_(ids),
            Automation.is_deleted == 0,
            Automation.state == AutomationState.ACTIVE.value,
        )
        .values(
            state=AutomationState.PAUSED.value,
            pause_reason=pause_reason,
            next_run_at=None,
            version=Automation.version + 1,
        )
        .execution_options(synchronize_session=False)
    )
    return int(res.rowcount or 0)


async def cancel_space_automation_run_record(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> AutomationOut:
    item = await _get_space_automation(db, space_id, automation_id)
    active_run_ids = list(
        (
            await db.scalars(
                select(AgentRun.id).where(
                    AgentRun.automation_id == automation_id,
                    AgentRun.space_id == space_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                )
            )
        ).all()
    )
    for run_id in active_run_ids:
        updated = await request_cancel_by_system(db, run_id)
        if updated is not None:
            queue_run_notification(db, updated.id, terminal=(updated.state in TERMINAL_STATES))
    audit(db, "space_automation.run_cancelled", actor_id=actor_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=actor_id)


async def delete_space_automation_record(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_version: int,
    redis_enabled: bool = False,
) -> None:
    item = await _get_space_automation(db, space_id, automation_id)
    if item.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="空间自动任务版本已变化，请刷新后重试")
    await _cas_update_space_automation(
        db,
        space_id,
        automation_id,
        expected_version=expected_version,
        values={
            "is_deleted": 1,
            "state": AutomationState.PAUSED.value,
            "next_run_at": None,
            "webhook_secret_hash": None,
            "webhook_secret_encrypted": None,
        },
    )
    active_run_ids = list(
        (
            await db.scalars(
                select(AgentRun.id).where(
                    AgentRun.automation_id == automation_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
            )
        ).all()
    )
    for run_id in active_run_ids:
        updated = await request_cancel_by_system(db, run_id)
        if updated is not None:
            queue_run_notification(db, updated.id, terminal=(updated.state in TERMINAL_STATES))
    audit(db, "space_automation.deleted", actor_id=actor_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)


async def list_space_automation_dispatch_records(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    *,
    page: int = 1,
    page_size: int = 20,
) -> AutomationDispatchPageOut:
    item = await _get_space_automation(db, space_id, automation_id)
    conditions = [AutomationDispatch.automation_id == automation_id, AutomationDispatch.is_deleted == 0]
    total = await db.scalar(select(func.count(AutomationDispatch.id)).where(*conditions))
    rows = (
        await db.scalars(
            select(AutomationDispatch)
            .where(*conditions)
            .order_by(AutomationDispatch.triggered_at.desc(), AutomationDispatch.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return AutomationDispatchPageOut(
        items=await _serialize_dispatches(db, rows, automation_name_override=item.name),
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def revoke_space_automation_standing_grants(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_grants_version: int,
    tool_id: int | None = None,
) -> AutomationOut:
    item = await _get_space_automation(db, space_id, automation_id)
    if item.standing_grants_version != expected_grants_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="常驻授权版本已变化，请刷新后重试")
    policy = build_revoked_policy(item.standing_grants, tool_id)
    result = await db.execute(
        update(Automation)
        .where(
            Automation.id == automation_id,
            Automation.space_id == space_id,
            Automation.is_deleted == 0,
            Automation.standing_grants_version == expected_grants_version,
        )
        .values(
            standing_grants=policy,
            standing_grants_version=Automation.standing_grants_version + 1,
        )
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="常驻授权版本已变化，请刷新后重试")
    audit(db, "space_automation.standing_grants_revoked", actor_id=actor_id, target_id=tool_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    return await serialize_automation(db, item, actor_id=actor_id)


async def rotate_space_automation_webhook_secret(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_version: int,
) -> WebhookSecretRotateOut:
    item = await _get_space_automation(db, space_id, automation_id)
    if item.trigger_type != AutomationTriggerType.WEBHOOK.value:
        raise CustomException(status_code=409, error_code="NOT_WEBHOOK_AUTOMATION", detail="仅 Webhook 类型自动化支持生成或轮换回调密钥")
    if item.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="空间自动任务版本已变化，请刷新后重试")
    auth_mode, _ = webhook_auth_settings(item)
    plain_secret, secret_values = _build_webhook_secret_values(auth_mode)
    if not item.webhook_key:
        secret_values["webhook_key"] = generate_webhook_key()
    await _cas_update_space_automation(db, space_id, automation_id, expected_version=expected_version, values=secret_values)
    audit(db, "space_automation.webhook_secret_rotated", actor_id=actor_id, target_id=item.agent_id, subject=automation_id)
    await db.commit()
    await db.refresh(item)
    webhook_out = _serialize_webhook_config(item)
    if webhook_out is None:
        raise CustomException(status_code=409, error_code="NOT_WEBHOOK_AUTOMATION", detail="Webhook 接入配置不可用")
    return WebhookSecretRotateOut(webhook=webhook_out, webhook_secret=plain_secret, version=item.version)
