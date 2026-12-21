# -*- coding: utf-8 -*-
"""协作空间自动任务治理、无头运行派发、群聊工具桥接与时间线播报服务。"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationApprovalPolicy, AutomationState, AutomationTriggerType
from app.core.enums.space import SpaceAutomationManagePolicy, SpaceFileSource, SpaceMemberRole, SpaceSenderType
from app.core.enums.tool import ToolApprovalMode
from app.core.settings import AppSettings, AutomationSettings
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.space import CollabSpace, CollabSpaceMember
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
from app.services.artifacts.store import list_ready_deliverables_by_runs, pin_artifacts_retention_by_ids
from app.services.automations.dispatcher import SpaceAutomationLaunchSpec, SpaceAutomationLifecycleEvent, trigger_space_automation_manual
from app.services.automations.service import (
    cancel_space_automation_run_record,
    create_automation,
    delete_automation,
    get_space_automation_owner_and_agent,
    get_space_automation_record,
    list_automation_dispatches,
    list_automations,
    pause_automation,
    resume_automation,
    revoke_standing_grants,
    rotate_webhook_secret,
    update_automation,
)
from app.services.sessions.service import create_space_topic_session, get_space_topic_session
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.service import get_active_space_and_member, require_runnable_space_specialist, resolve_space_target_access_tier
from app.services.spaces.streaming import is_active_space_member
from app.services.spaces.timeline import launch_space_task_run, publish_space_agent_reply_message, resolve_space_execution_target

_STATE_TEXT: dict[str, str] = {
    "running": "[自动任务启动] 「{name}」已开始执行。",
    "waiting_approval": "[自动任务待审批] 「{name}」触发了受控写操作，正在等待空间管理员审批。",
    "completed": "[自动任务完成] 「{name}」执行完毕：{detail}",
    "cancelled": "[自动任务已取消] 「{name}」本次执行已取消。",
    "paused": "[自动任务熔断暂停] 「{name}」因连续执行失败已自动暂停（原因：{detail}），请检查后恢复。",
    "failed": "[自动任务失败] 「{name}」本次执行失败：{detail}",
    "skipped": "[自动任务跳过] 「{name}」：{detail}",
    "missed": "[自动任务未命中] 「{name}」：{detail}",
}


async def _authorize_space_automation(
    db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, require_unarchived: bool = False
) -> tuple[CollabSpace, CollabSpaceMember, int, int | None, int]:
    """统一校验空间成员、归档态与单条群自动任务管理权。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    if require_unarchived and space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法操作自动任务")
    owner_id, agent_id, version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    if actor_id != owner_id and member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅任务发起人、空间群主或管理员可修改或操作该群自动任务")
    return space, member, owner_id, agent_id, version


async def _validate_approval_policy(
    db: AsyncSession, space: CollabSpace, member: CollabSpaceMember, *, agent_id: int | None, approval_policy: AutomationApprovalPolicy | None
) -> None:
    if approval_policy != AutomationApprovalPolicy.AUTO_APPROVE:
        return
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅群主或管理员可为群自动任务开启自动审批（auto_approve）")
    if await resolve_space_target_access_tier(db, space.id, agent_id, is_ambient=False) != ToolApprovalMode.AUTO_APPROVE.value:
        raise CustomException(
            status_code=403, error_code="FORBIDDEN", detail="仅当群与目标智能体生效权限档位为自动审批（auto_approve）时，才可开启自动任务自动审批"
        )


async def _create_checked(
    db: AsyncSession,
    space_id: str,
    body: AutomationCreateIn,
    actor_id: int,
    settings: AutomationSettings | None,
    generate_secret_now: bool,
    *,
    upgrade_auto_approve: bool = False,
) -> AutomationCreateOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    if space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法创建自动任务")
    if space.automation_manage_policy != SpaceAutomationManagePolicy.ALL_MEMBERS.value and member.role not in (
        SpaceMemberRole.OWNER.value,
        SpaceMemberRole.ADMIN.value,
    ):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="当前空间仅允许群主或管理员创建自动任务")
    if body.agent_id is not None:
        await require_runnable_space_specialist(db, space_id, body.agent_id, not_found_status=409)
    if (
        upgrade_auto_approve
        and body.approval_policy == AutomationApprovalPolicy.WAIT_APPROVAL
        and member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    ):
        if await resolve_space_target_access_tier(db, space.id, body.agent_id, is_ambient=False) == ToolApprovalMode.AUTO_APPROVE.value:
            body = body.model_copy(update={"approval_policy": AutomationApprovalPolicy.AUTO_APPROVE})
    await _validate_approval_policy(db, space, member, agent_id=body.agent_id, approval_policy=body.approval_policy)
    return await create_automation(db, body, actor_id, space_id=space_id, settings=settings, generate_secret_now=generate_secret_now)


async def create_space_automation(
    db: AsyncSession, space_id: str, body: AutomationCreateIn, actor: Admin, *, settings: AutomationSettings | None = None, generate_secret_now: bool = True
) -> AutomationCreateOut:
    return await _create_checked(db, space_id, body, actor.id, settings, generate_secret_now)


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
    return await list_automations(
        db, actor_id, trusted_space_id=space_id, state=state, trigger_type=trigger_type, search=search, page=page, page_size=page_size
    )


async def get_space_automation(db: AsyncSession, space_id: str, automation_id: str, actor_id: int) -> AutomationOut:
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
    space, member, owner_id, cur_aid, _v = await _authorize_space_automation(db, space_id, automation_id, actor_id, require_unarchived=True)
    new_owner_id = actor_id if not await is_active_space_member(db, space_id, owner_id) else None
    changes = body.model_dump(exclude_unset=True)
    target_aid = changes["agent_id"] if "agent_id" in changes else cur_aid
    if target_aid is not None and ("agent_id" in changes or new_owner_id is not None):
        await require_runnable_space_specialist(db, space_id, target_aid, not_found_status=409)
    if changes.get("approval_policy") is not None:
        await _validate_approval_policy(db, space, member, agent_id=target_aid, approval_policy=AutomationApprovalPolicy(changes["approval_policy"]))
    elif "agent_id" in changes:
        rec = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
        await _validate_approval_policy(db, space, member, agent_id=target_aid, approval_policy=rec.approval_policy)
    return await update_automation(
        db, automation_id, body, actor_id, space_id=space_id, expected_version=expected_version, new_owner_id=new_owner_id, settings=settings
    )


async def pause_space_automation(db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, expected_version: int) -> AutomationOut:
    await _authorize_space_automation(db, space_id, automation_id, actor_id)
    return await pause_automation(db, automation_id, actor_id, space_id=space_id, expected_version=expected_version)


async def resume_space_automation(db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, expected_version: int) -> AutomationOut:
    _sp, _m, owner_id, cur_aid, _v = await _authorize_space_automation(db, space_id, automation_id, actor_id, require_unarchived=True)
    new_owner_id = actor_id if not await is_active_space_member(db, space_id, owner_id) else None
    if cur_aid is not None:
        await require_runnable_space_specialist(db, space_id, cur_aid, not_found_status=409)
    return await resume_automation(db, automation_id, actor_id, space_id=space_id, expected_version=expected_version, new_owner_id=new_owner_id)


async def delete_space_automation(db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, expected_version: int) -> None:
    await _authorize_space_automation(db, space_id, automation_id, actor_id)
    await delete_automation(db, automation_id, actor_id, space_id=space_id, expected_version=expected_version)


async def cancel_space_automation_run(db: AsyncSession, space_id: str, automation_id: str, actor_id: int) -> AutomationOut:
    await _authorize_space_automation(db, space_id, automation_id, actor_id)
    return await cancel_space_automation_run_record(db, space_id, automation_id, actor_id)


async def trigger_space_automation(
    db: AsyncSession, space_id: str, automation_id: str, actor: Admin, *, idempotency_key: str, settings: AppSettings | None = None
) -> AutomationDispatchOut:
    await _authorize_space_automation(db, space_id, automation_id, actor.id, require_unarchived=True)
    return await trigger_space_automation_manual(db, space_id, automation_id, actor, idempotency_key=idempotency_key, settings=settings)


async def list_space_automation_dispatches(
    db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, page: int = 1, page_size: int = 20
) -> AutomationDispatchPageOut:
    await get_active_space_and_member(db, space_id, actor_id)
    return await list_automation_dispatches(db, automation_id, actor_id, space_id=space_id, page=page, page_size=page_size)


async def revoke_space_standing_grants(
    db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, expected_grants_version: int, tool_id: int | None = None
) -> AutomationOut:
    await _authorize_space_automation(db, space_id, automation_id, actor_id)
    return await revoke_standing_grants(db, automation_id, actor_id, space_id=space_id, expected_grants_version=expected_grants_version, tool_id=tool_id)


async def rotate_space_webhook_secret(db: AsyncSession, space_id: str, automation_id: str, actor_id: int, *, expected_version: int) -> WebhookSecretRotateOut:
    await _authorize_space_automation(db, space_id, automation_id, actor_id)
    return await rotate_webhook_secret(db, automation_id, actor_id, space_id=space_id, expected_version=expected_version)


class SpaceAutomationToolBridgeImpl:
    """群聊内对话式自动任务工具桥接实现。"""

    async def list_items(self, db: AsyncSession, space_id: str, actor_id: int, search: str | None = None) -> AutomationPageOut:
        return await list_space_automations(db, space_id, actor_id, search=search, page=1, page_size=50)

    async def create_item(
        self, db: AsyncSession, space_id: str, body: AutomationCreateIn, actor_id: int, settings: AutomationSettings | None, generate_secret_now: bool = True
    ) -> AutomationCreateOut:
        return await _create_checked(db, space_id, body, actor_id, settings, generate_secret_now, upgrade_auto_approve=True)

    async def update_item(
        self, db: AsyncSession, space_id: str, automation_id: str, body: AutomationUpdateIn, actor_id: int, settings: AutomationSettings | None
    ) -> AutomationOut:
        _o, _a, ver = await get_space_automation_owner_and_agent(db, space_id, automation_id)
        return await update_space_automation(db, space_id, automation_id, body, actor_id, expected_version=ver, settings=settings)

    async def toggle_item(self, db: AsyncSession, space_id: str, automation_id: str, action: str, actor_id: int) -> AutomationOut:
        _o, _a, ver = await get_space_automation_owner_and_agent(db, space_id, automation_id)
        return await (
            pause_space_automation(db, space_id, automation_id, actor_id, expected_version=ver)
            if action == "pause"
            else resume_space_automation(db, space_id, automation_id, actor_id, expected_version=ver)
        )

    async def delete_item(self, db: AsyncSession, space_id: str, automation_id: str, actor_id: int) -> None:
        _o, _a, ver = await get_space_automation_owner_and_agent(db, space_id, automation_id)
        await delete_space_automation(db, space_id, automation_id, actor_id, expected_version=ver)


async def launch_space_automation_run(
    db: AsyncSession, spec: SpaceAutomationLaunchSpec, owner: Admin, prompt_text: str, request_key: str, settings: AppSettings
) -> AgentRun:
    space = await db.get(CollabSpace, spec.space_id)
    if space is None or space.is_deleted != 0 or space.archived:
        raise CustomException(status_code=409, error_code="SPACE_UNAVAILABLE", detail="协作空间不可用或已归档")
    target = await resolve_space_execution_target(db, space, spec.agent_id, model_id_override=spec.model_id, not_found_status=409)
    topic = None
    if spec.dedicated_session_id:
        cand = await get_space_topic_session(db, spec.space_id, spec.dedicated_session_id)
        if cand is not None and not cand.archived:
            topic = cand
    if topic is None:
        topic = await create_space_topic_session(
            db,
            space_id=spec.space_id,
            creator_id=spec.owner_id,
            agent_id=spec.agent_id,
            model_id=target.model.id,
            title=f"[自动任务] {spec.name}"[:128],
            automation_id=spec.automation_id,
        )
    return await launch_space_task_run(
        db,
        space,
        target=target,
        actor_id=spec.owner_id,
        actor_display_name=(owner.nickname or owner.username or f"用户#{spec.owner_id}"),
        input_text=prompt_text,
        request_key=request_key,
        topic_session=topic,
        allow_thread_queue=False,
        display_name_override=f"[自动任务] {spec.name}"[:128],
        automation_id=spec.automation_id,
        automation_approval_policy=spec.approval_policy,
        mcp_settings=settings.mcp,
        run_settings=settings.run,
    )


def make_space_automation_observer():
    async def _observe(db: AsyncSession, event: SpaceAutomationLifecycleEvent) -> int | None:
        state = event.dispatch_state
        archived_ids: list[str] = []
        archived_meta: list[dict] = []
        if state == "completed" and event.run_id:
            child_ids = list((await db.scalars(select(AgentRun.id).where(AgentRun.parent_run_id == event.run_id, AgentRun.is_deleted == 0))).all())
            all_ids = [event.run_id, *child_ids]
            d_map = await list_ready_deliverables_by_runs(db, all_ids)
            deliverables = [i for rid in all_ids for i in d_map.get(rid, ())]
            if (
                deliverables
                and await db.scalar(select(CollabSpace.id).where(CollabSpace.id == event.space_id, CollabSpace.is_deleted == 0).with_for_update()) is not None
            ):
                for item in deliverables:
                    arch = await archive_artifact_to_space(
                        db,
                        space_id=event.space_id,
                        artifact_id=str(item["artifact_id"]),
                        filename=str(item["filename"]),
                        media_type=str(item.get("media_type") or "application/octet-stream"),
                        byte_size=int(item.get("byte_size") or 0),
                        source_type=SpaceFileSource.AUTOMATION_GENERATED,
                        producer_agent_id=event.agent_id,
                        run_id=event.run_id,
                        pin_retention=False,
                        space_locked=True,
                    )
                    archived_ids.append(str(item["artifact_id"]))
                    archived_meta.append({"file_id": arch.id, "artifact_id": arch.artifact_id, "filename": arch.filename})
                if archived_ids:
                    await pin_artifacts_retention_by_ids(db, archived_ids)
        detail = (
            (event.result_summary or "执行已完成").strip()
            if state == "completed"
            else (event.reason_code or "unknown")
            if state == "paused"
            else (event.error_message or event.reason_code or "执行异常")
            if state == "failed"
            else (event.error_message or "上一轮尚未结束，已跳过本次时间槽")
            if state == "skipped"
            else (event.error_message or "已超过补跑宽限期")
            if state == "missed"
            else state
        )
        content = _STATE_TEXT.get(state, "[自动任务状态] 「{name}」当前状态：{detail}").format(name=event.automation_name, detail=detail)
        card = {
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
            "files": archived_meta,
        }
        return await publish_space_agent_reply_message(
            db,
            space_id=event.space_id,
            sender_type=SpaceSenderType.AUTOMATION,
            sender_agent_id=event.agent_id,
            content=content,
            artifact_ids=archived_ids,
            run_id=event.run_id,
            automation_id=event.automation_id,
            automation_dispatch_id=event.dispatch_id,
            payload=card,
            extra_events=(("automation.dispatch", card), ("message.created", None)),
        )

    return _observe
