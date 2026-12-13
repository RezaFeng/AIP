# -*- coding: utf-8 -*-
"""协作空间自动任务治理、无头运行派发与全状态时间线播报服务。"""

from __future__ import annotations

from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationState, AutomationTriggerType
from app.core.enums.model import ModelCapability, ModelDefaultSlot
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceAutomationManagePolicy,
    SpaceCredentialMode,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
    SpaceVisibility,
)
from app.core.settings import AppSettings, AutomationSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.space import CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.schemas.automation import (
    AutomationCreateIn,
    AutomationCreateOut,
    AutomationDispatchOut,
    AutomationDispatchPageOut,
    AutomationOut,
    AutomationPageOut,
    AutomationUpdateIn,
    WebhookSecretRotateOut,
)
from app.services.agents.service import render_agent_prompt, require_available_text_model
from app.services.artifacts.store import list_ready_deliverables_by_runs
from app.services.automations.dispatcher import (
    SpaceAutomationLaunchSpec,
    SpaceAutomationLifecycleEvent,
    trigger_space_automation_manual,
)
from app.services.automations.service import (
    cancel_space_automation_run_record,
    create_space_automation_record,
    delete_space_automation_record,
    get_space_automation_record,
    list_space_automation_dispatch_records,
    list_space_automation_records,
    revoke_space_automation_standing_grants,
    rotate_space_automation_webhook_secret,
    set_space_automation_state,
    update_space_automation_record,
)
from app.services.providers.availability import resolve_default_model
from app.services.runs.lifecycle import create_run
from app.services.skills.bindings import snapshot_run_skills
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.service import allocate_space_seq, get_active_space_and_member
from app.services.spaces.streaming import publish_space_event
from app.services.tools.registry import snapshot_run_tools


def _require_automation_creator(space: CollabSpace, member: CollabSpaceMember) -> None:
    if space.automation_manage_policy == SpaceAutomationManagePolicy.ALL_MEMBERS.value:
        return
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="当前空间仅允许群主或管理员创建自动任务")


def _require_space_automation_item_manager(
    automation_owner_id: int,
    actor_id: int,
    member: CollabSpaceMember,
) -> None:
    """群自动任务细粒度治理：仅任务发起人、空间群主或空间管理员可编辑、启停、试跑、停止或删除。"""
    if actor_id == automation_owner_id:
        return
    if member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        return
    raise CustomException(
        status_code=403,
        error_code="FORBIDDEN",
        detail="仅任务发起人、空间群主或管理员可修改或操作该群自动任务",
    )


async def _is_active_space_member(db: AsyncSession, space_id: str, user_id: int) -> bool:
    hit = await db.scalar(
        select(CollabSpaceMember.id).where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
    )
    return hit is not None


async def _validate_space_automation_agent(
    db: AsyncSession,
    space_id: str,
    agent_id: int | None,
    *,
    credential_owner_id: int,
) -> tuple[CollabSpaceAgent, AgentConfig]:
    """校验空间自动任务绑定的专职智能体：允许本群所有已启用的专职智能体（shared_delegated 或 trigger_user），禁止绑定内置 Leader Agent。"""
    if agent_id is None:
        raise CustomException(status_code=422, error_code="AGENT_REQUIRED", detail="空间自动任务必须显式指定已入驻的专职智能体")
    ag = await db.get(AgentConfig, agent_id)
    if ag is None or ag.is_deleted != 0 or not ag.enabled:
        raise CustomException(status_code=409, error_code="AGENT_DISABLED", detail="目标智能体已被停用或删除")
    if ag.is_system_default:
        raise CustomException(
            status_code=409,
            error_code="SPACE_AUTOMATION_LEADER_FORBIDDEN",
            detail="群自动任务仅支持绑定本群已入驻的专职智能体，不支持绑定内置 Leader Agent",
        )
    sa = await db.scalar(
        select(CollabSpaceAgent).where(
            CollabSpaceAgent.space_id == space_id,
            CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None),
            CollabSpaceAgent.is_deleted == 0,
        )
    )
    if sa is None or not sa.enabled:
        raise CustomException(status_code=409, error_code="SPACE_AGENT_UNAVAILABLE", detail="指定的智能体未入驻或已在当前空间停用")
    if sa.credential_mode == SpaceCredentialMode.SHARED_DELEGATED.value:
        if sa.delegated_by_user_id is None or not await _is_active_space_member(db, space_id, sa.delegated_by_user_id):
            raise CustomException(
                status_code=409,
                error_code="SPACE_CREDENTIAL_DELEGATOR_MISSING",
                detail="该智能体的共享凭据托管人已离开空间，请重新授权后再启用自动任务",
            )
    else:
        if not await _is_active_space_member(db, space_id, credential_owner_id):
            raise CustomException(
                status_code=409,
                error_code="SPACE_AUTOMATION_OWNER_LEFT",
                detail="该自动任务原发起人已离开协作空间，请由群主或管理员编辑接管后再启用",
            )
    return sa, ag


async def create_space_automation(
    db: AsyncSession,
    space_id: str,
    body: AutomationCreateIn,
    actor: Admin,
    *,
    settings: AutomationSettings | None = None,
) -> AutomationCreateOut:
    space, member = await get_active_space_and_member(db, space_id, actor.id)
    if space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法创建自动任务")
    _require_automation_creator(space, member)
    await _validate_space_automation_agent(db, space_id, body.agent_id, credential_owner_id=actor.id)
    return await create_space_automation_record(db, space_id, body, actor.id, settings=settings)


async def list_space_automations(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    state: AutomationState | None = None,
    trigger_type: AutomationTriggerType | None = None,
    search: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> AutomationPageOut:
    await get_active_space_and_member(db, space_id, actor_id)
    return await list_space_automation_records(
        db,
        space_id,
        actor_id=actor_id,
        state=state,
        trigger_type=trigger_type,
        search=search,
        page=page,
        page_size=page_size,
    )


async def get_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
) -> AutomationOut:
    await get_active_space_and_member(db, space_id, actor_id)
    return await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)


async def update_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    body: AutomationUpdateIn,
    actor_id: int,
    *,
    expected_version: int,
    settings: AutomationSettings | None = None,
) -> AutomationOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    if space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法修改自动任务")
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    owner_still_active = await _is_active_space_member(db, space_id, current.owner_id)
    new_owner_id = actor_id if not owner_still_active else None
    effective_owner = new_owner_id or current.owner_id
    changes = body.model_dump(exclude_unset=True)
    if "agent_id" in changes or new_owner_id is not None:
        target_aid = changes["agent_id"] if "agent_id" in changes else current.agent_id
        await _validate_space_automation_agent(db, space_id, target_aid, credential_owner_id=effective_owner)
    return await update_space_automation_record(
        db,
        space_id,
        automation_id,
        body,
        actor_id,
        expected_version=expected_version,
        new_owner_id=new_owner_id,
        settings=settings,
    )


async def pause_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_version: int,
) -> AutomationOut:
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    return await set_space_automation_state(
        db,
        space_id,
        automation_id,
        actor_id,
        paused=True,
        expected_version=expected_version,
    )


async def resume_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_version: int,
) -> AutomationOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    if space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法启用自动任务")
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    owner_still_active = await _is_active_space_member(db, space_id, current.owner_id)
    new_owner_id = actor_id if not owner_still_active else None
    effective_owner = new_owner_id or current.owner_id
    await _validate_space_automation_agent(db, space_id, current.agent_id, credential_owner_id=effective_owner)
    return await set_space_automation_state(
        db,
        space_id,
        automation_id,
        actor_id,
        paused=False,
        expected_version=expected_version,
        new_owner_id=new_owner_id,
    )


async def delete_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_version: int,
    redis_enabled: bool = False,
) -> None:
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    await delete_space_automation_record(
        db,
        space_id,
        automation_id,
        actor_id,
        expected_version=expected_version,
        redis_enabled=redis_enabled,
    )


async def cancel_space_automation_run(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> AutomationOut:
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    return await cancel_space_automation_run_record(
        db,
        space_id,
        automation_id,
        actor_id,
        redis_enabled=redis_enabled,
    )


async def trigger_space_automation(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor: Admin,
    *,
    idempotency_key: str,
    settings: AppSettings | None = None,
) -> AutomationDispatchOut:
    space, member = await get_active_space_and_member(db, space_id, actor.id)
    if space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法试跑自动任务")
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor.id)
    _require_space_automation_item_manager(current.owner_id, actor.id, member)
    return await trigger_space_automation_manual(
        db,
        space_id,
        automation_id,
        actor,
        idempotency_key=idempotency_key,
        settings=settings,
    )


async def list_space_automation_dispatches(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
) -> AutomationDispatchPageOut:
    await get_active_space_and_member(db, space_id, actor_id)
    return await list_space_automation_dispatch_records(db, space_id, automation_id, page=page, page_size=page_size)


async def revoke_space_standing_grants(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_grants_version: int,
    tool_id: int | None = None,
) -> AutomationOut:
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    return await revoke_space_automation_standing_grants(
        db,
        space_id,
        automation_id,
        actor_id,
        expected_grants_version=expected_grants_version,
        tool_id=tool_id,
    )


async def rotate_space_webhook_secret(
    db: AsyncSession,
    space_id: str,
    automation_id: str,
    actor_id: int,
    *,
    expected_version: int,
) -> WebhookSecretRotateOut:
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    current = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
    _require_space_automation_item_manager(current.owner_id, actor_id, member)
    return await rotate_space_automation_webhook_secret(
        db,
        space_id,
        automation_id,
        actor_id,
        expected_version=expected_version,
    )


# ── 解耦回调：供 automations/dispatcher.py 派发与全状态时间线播报 ──


async def launch_space_automation_run(
    db: AsyncSession,
    spec: SpaceAutomationLaunchSpec,
    owner: Admin,
    prompt_text: str,
    request_key: str,
    settings: AppSettings,
) -> AgentRun:
    """在协作空间上下文内创建无头自动任务标准 AgentRun（shared_delegated 走委托人凭据，trigger_user 走任务发起人凭据）。"""
    space = await db.get(CollabSpace, spec.space_id)
    if space is None or space.is_deleted != 0 or space.archived:
        raise CustomException(status_code=409, error_code="SPACE_UNAVAILABLE", detail="协作空间不可用或已归档")

    sa, ag = await _validate_space_automation_agent(
        db,
        spec.space_id,
        spec.agent_id,
        credential_owner_id=spec.owner_id,
    )
    model_id = spec.model_id or ag.default_model_id or space.default_model_id
    if model_id is not None:
        model = await require_available_text_model(
            db,
            model_id,
            ag.max_output_tokens,
            thinking_mode=ag.thinking_mode,
        )
    else:
        resolved = await resolve_default_model(db, ModelDefaultSlot.CHAT, required_capability=ModelCapability.TEXT)
        if resolved is None:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="未配置可用默认模型")
        model = resolved[0]

    cred_actor_id = (
        int(sa.delegated_by_user_id)
        if sa.credential_mode == SpaceCredentialMode.SHARED_DELEGATED.value and sa.delegated_by_user_id is not None
        else int(spec.owner_id)
    )
    frozen_prompt = (
        render_agent_prompt(
            ag.system_prompt or "",
            agent_name=ag.name,
            user_name=(owner.nickname or owner.username),
            enabled_variables=ag.prompt_variables,
        )
        if ag.prompt_variables
        else (ag.system_prompt or "")
    )
    run = await create_run(
        db,
        spec.owner_id,
        agent_id=ag.id,
        model_id=model.id,
        thread_id=spec.dedicated_thread_id,
        display_name=f"[自动任务] {spec.name}"[:128],
        agent_config_version=ag.version,
        agent_system_prompt=frozen_prompt,
        agent_temperature=ag.temperature,
        agent_max_output_tokens=ag.max_output_tokens,
        agent_thinking_mode=ag.thinking_mode,
        agent_builtin_capabilities=list(ag.builtin_capabilities or ()),
        workspace_mode=("readonly" if sa.workspace_mode == "readonly" else "isolated"),
        request_key=request_key,
        input_text=prompt_text,
        model_timeout_seconds=ag.model_timeout_seconds,
        tool_timeout_seconds=ag.tool_timeout_seconds,
        automation_id=spec.automation_id,
        automation_approval_policy=spec.approval_policy,
        space_id=spec.space_id,
        triggered_by_user_id=spec.owner_id,
        credential_actor_id=cred_actor_id,
        space_visibility=SpaceVisibility.SPACE_PUBLIC.value,
        run_settings=settings.run,
    )
    await snapshot_run_skills(db, run.id, ag.id, cred_actor_id, agent_owner_id=ag.owner_id)
    await snapshot_run_tools(
        db,
        run.id,
        ag.id,
        cred_actor_id,
        settings=settings.mcp,
        read_only_only=(sa.access_tier == SpaceAgentAccessTier.READ_ONLY.value),
    )
    return run


def make_space_automation_observer(*, redis_enabled: bool = False):
    async def _observe(db: AsyncSession, event: SpaceAutomationLifecycleEvent) -> int | None:
        state = event.dispatch_state
        archived_file_ids: list[str] = []
        archived_files_meta: list[dict] = []

        if state == "completed" and event.run_id:
            child_run_ids = list((await db.scalars(select(AgentRun.id).where(AgentRun.parent_run_id == event.run_id, AgentRun.is_deleted == 0))).all())
            all_run_ids = [event.run_id, *child_run_ids]
            deliverables_map = await list_ready_deliverables_by_runs(db, all_run_ids)
            deliverables = [item for rid in all_run_ids for item in deliverables_map.get(rid, ())]
            for item in deliverables:
                archived = await archive_artifact_to_space(
                    db,
                    space_id=event.space_id,
                    artifact_id=str(item["artifact_id"]),
                    filename=str(item["filename"]),
                    media_type=str(item.get("media_type") or "application/octet-stream"),
                    byte_size=int(item.get("byte_size") or 0),
                    source_type=SpaceFileSource.AUTOMATION_GENERATED,
                    visibility=SpaceVisibility.SPACE_PUBLIC,
                    visible_to_user_id=None,
                    producer_user_id=None,
                    producer_agent_id=event.agent_id,
                    run_id=event.run_id,
                    message_seq=None,
                )
                archived_file_ids.append(str(item["artifact_id"]))
                archived_files_meta.append({"file_id": archived.id, "artifact_id": archived.artifact_id, "filename": archived.filename})

        if state == "running":
            content = f"[自动任务启动] 「{event.automation_name}」已开始执行。"
        elif state == "waiting_approval":
            content = f"[自动任务待审批] 「{event.automation_name}」触发了受控写操作，正在等待空间管理员审批。"
        elif state == "completed":
            summary = (event.result_summary or "执行已完成").strip()
            content = f"[自动任务完成] 「{event.automation_name}」执行完毕：{summary}"
        elif state == "paused":
            content = f"[自动任务熔断暂停] 「{event.automation_name}」因连续执行失败已自动暂停（原因：{event.reason_code or 'unknown'}），请检查后恢复。"
        elif state == "failed":
            detail = event.error_message or event.reason_code or "执行异常"
            content = f"[自动任务失败] 「{event.automation_name}」本次执行失败：{detail}"
        elif state == "skipped":
            detail = event.error_message or "上一轮尚未结束，已跳过本次时间槽"
            content = f"[自动任务跳过] 「{event.automation_name}」：{detail}"
        elif state == "missed":
            detail = event.error_message or "已超过补跑宽限期"
            content = f"[自动任务未命中] 「{event.automation_name}」：{detail}"
        else:
            content = f"[自动任务状态] 「{event.automation_name}」当前状态：{state}"

        seq = await allocate_space_seq(db, event.space_id, 1)
        card_payload = {
            "kind": "automation_dispatch",
            "automation_id": event.automation_id,
            "automation_name": event.automation_name,
            "dispatch_id": event.dispatch_id,
            "state": state,
            "trigger_source": event.trigger_source,
            "run_id": event.run_id,
            "interrupt_id": event.interrupt_id,
            "reason_code": event.reason_code,
            "paused_auto": event.paused_auto,
            "pause_reason": event.pause_reason,
            "files": archived_files_meta,
        }
        msg = CollabMessage(
            id=str(uuid4()),
            space_id=event.space_id,
            seq=seq,
            sender_type=SpaceSenderType.AUTOMATION.value,
            sender_agent_id=event.agent_id,
            visibility=SpaceVisibility.SPACE_PUBLIC.value,
            content=content,
            mentions=[],
            artifact_ids=archived_file_ids,
            run_id=event.run_id,
            automation_id=event.automation_id,
            automation_dispatch_id=event.dispatch_id,
            payload=card_payload,
            status=1,
            is_deleted=0,
        )
        db.add(msg)
        await db.flush()
        await publish_space_event(
            event.space_id,
            "automation.dispatch",
            seq=seq,
            payload=card_payload,
            redis_enabled=redis_enabled,
        )
        await publish_space_event(
            event.space_id,
            "message.created",
            seq=seq,
            redis_enabled=redis_enabled,
        )
        return seq

    return _observe
