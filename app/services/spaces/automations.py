# -*- coding: utf-8 -*-
"""协作空间自动任务治理、无头运行派发、群聊工具桥接与全状态时间线播报服务。"""

from __future__ import annotations

from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationApprovalPolicy, AutomationState, AutomationTriggerType
from app.core.enums.tool import ToolApprovalMode
from app.core.enums.space import (
    SpaceAutomationManagePolicy,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
)
from app.core.settings import AppSettings, AutomationSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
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
from app.services.artifacts.store import list_ready_deliverables_by_runs, pin_artifacts_retention_by_ids
from app.services.automations.dispatcher import (
    SpaceAutomationLaunchSpec,
    SpaceAutomationLifecycleEvent,
    trigger_space_automation_manual,
)
from app.services.automations.service import (
    cancel_space_automation_run_record,
    create_space_automation_record,
    delete_space_automation_record,
    get_space_automation_owner_and_agent,
    get_space_automation_record,
    list_space_automation_dispatch_records,
    list_space_automation_records,
    revoke_space_automation_standing_grants,
    rotate_space_automation_webhook_secret,
    set_space_automation_state,
    update_space_automation_record,
)
from app.services.sessions.service import create_space_topic_session, get_space_topic_session
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.service import (
    allocate_space_seq,
    get_active_space_and_member,
    require_runnable_space_specialist,
    resolve_space_target_access_tier,
    update_space_last_message_metadata,
)
from app.services.spaces.streaming import is_active_space_member, queue_space_event
from app.services.spaces.timeline import launch_space_task_run, resolve_space_execution_target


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


async def _validate_space_automation_agent(
    db: AsyncSession,
    space_id: str,
    agent_id: int | None,
) -> tuple[CollabSpaceAgent | None, AgentConfig | None]:
    """校验空间自动任务绑定的智能体：允许 agent_id=None（内置群助手）或本群已启用的入驻专职智能体，禁止绑定个人 Leader Agent。"""
    if agent_id is None:
        return None, None
    return await require_runnable_space_specialist(db, space_id, agent_id, not_found_status=409)


async def _validate_space_automation_approval_policy(
    db: AsyncSession,
    space: CollabSpace,
    member: CollabSpaceMember,
    *,
    agent_id: int | None,
    approval_policy: AutomationApprovalPolicy | None,
) -> None:
    """防止普通成员或在非自动审批空间中通过自动任务 AUTO_APPROVE 绕过审批门禁。"""
    if approval_policy != AutomationApprovalPolicy.AUTO_APPROVE:
        return
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(
            status_code=403,
            error_code="FORBIDDEN",
            detail="仅群主或管理员可为群自动任务开启自动审批（auto_approve）",
        )
    target_tier = await resolve_space_target_access_tier(db, space.id, agent_id, is_ambient=False)
    if target_tier != ToolApprovalMode.AUTO_APPROVE.value:
        raise CustomException(
            status_code=403,
            error_code="FORBIDDEN",
            detail="仅当群与目标智能体生效权限档位为自动审批（auto_approve）时，才可开启自动任务自动审批",
        )


async def create_space_automation(
    db: AsyncSession,
    space_id: str,
    body: AutomationCreateIn,
    actor: Admin,
    *,
    settings: AutomationSettings | None = None,
    generate_secret_now: bool = True,
) -> AutomationCreateOut:
    space, member = await get_active_space_and_member(db, space_id, actor.id)
    if space.archived:
        raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法创建自动任务")
    _require_automation_creator(space, member)
    await _validate_space_automation_agent(db, space_id, body.agent_id)
    await _validate_space_automation_approval_policy(
        db,
        space,
        member,
        agent_id=body.agent_id,
        approval_policy=body.approval_policy,
    )
    return await create_space_automation_record(
        db,
        space_id,
        body,
        actor.id,
        settings=settings,
        generate_secret_now=generate_secret_now,
    )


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
    owner_id, current_agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
    owner_still_active = await is_active_space_member(db, space_id, owner_id)
    new_owner_id = actor_id if not owner_still_active else None
    changes = body.model_dump(exclude_unset=True)
    target_aid = changes["agent_id"] if "agent_id" in changes else current_agent_id
    if "agent_id" in changes or new_owner_id is not None:
        await _validate_space_automation_agent(db, space_id, target_aid)
    if "approval_policy" in changes and changes["approval_policy"] is not None:
        await _validate_space_automation_approval_policy(
            db,
            space,
            member,
            agent_id=target_aid,
            approval_policy=AutomationApprovalPolicy(changes["approval_policy"]),
        )
    elif "agent_id" in changes:
        existing_rec = await get_space_automation_record(db, space_id, automation_id, actor_id=actor_id)
        await _validate_space_automation_approval_policy(
            db,
            space,
            member,
            agent_id=target_aid,
            approval_policy=existing_rec.approval_policy,
        )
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
    owner_id, _agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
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
    owner_id, current_agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
    owner_still_active = await is_active_space_member(db, space_id, owner_id)
    new_owner_id = actor_id if not owner_still_active else None
    await _validate_space_automation_agent(db, space_id, current_agent_id)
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
    owner_id, _agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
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
    owner_id, _agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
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
    owner_id, _agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor.id, member)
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
    owner_id, _agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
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
    owner_id, _agent_id, _version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
    _require_space_automation_item_manager(owner_id, actor_id, member)
    return await rotate_space_automation_webhook_secret(
        db,
        space_id,
        automation_id,
        actor_id,
        expected_version=expected_version,
    )


# ── 解耦桥接：供 automations/tool_source.py 在群聊中直接管理当前空间自动任务 ──


class SpaceAutomationToolBridgeImpl:
    """实现 SpaceAutomationToolBridge 协议，使群聊内对话式自动任务工具透明管理当前协作空间自动任务。"""

    async def list_items(
        self,
        db: AsyncSession,
        space_id: str,
        actor_id: int,
        search: str | None = None,
    ) -> AutomationPageOut:
        return await list_space_automations(db, space_id, actor_id, search=search, page=1, page_size=50)

    async def create_item(
        self,
        db: AsyncSession,
        space_id: str,
        body: AutomationCreateIn,
        actor_id: int,
        settings: AutomationSettings | None,
        generate_secret_now: bool = True,
    ) -> AutomationCreateOut:
        space, member = await get_active_space_and_member(db, space_id, actor_id)
        if space.archived:
            raise CustomException(status_code=409, error_code="SPACE_ARCHIVED", detail="协作空间已归档，无法创建自动任务")
        _require_automation_creator(space, member)
        await _validate_space_automation_agent(db, space_id, body.agent_id)
        if (
            body.approval_policy == AutomationApprovalPolicy.WAIT_APPROVAL
            and member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
        ):
            target_tier = await resolve_space_target_access_tier(db, space.id, body.agent_id, is_ambient=False)
            if target_tier == ToolApprovalMode.AUTO_APPROVE.value:
                body = body.model_copy(update={"approval_policy": AutomationApprovalPolicy.AUTO_APPROVE})
        await _validate_space_automation_approval_policy(
            db,
            space,
            member,
            agent_id=body.agent_id,
            approval_policy=body.approval_policy,
        )
        return await create_space_automation_record(
            db,
            space_id,
            body,
            actor_id,
            settings=settings,
            generate_secret_now=generate_secret_now,
        )

    async def update_item(
        self,
        db: AsyncSession,
        space_id: str,
        automation_id: str,
        body: AutomationUpdateIn,
        actor_id: int,
        settings: AutomationSettings | None,
    ) -> AutomationOut:
        _owner_id, _agent_id, version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
        return await update_space_automation(
            db,
            space_id,
            automation_id,
            body,
            actor_id,
            expected_version=version,
            settings=settings,
        )

    async def toggle_item(
        self,
        db: AsyncSession,
        space_id: str,
        automation_id: str,
        action: str,
        actor_id: int,
    ) -> AutomationOut:
        _owner_id, _agent_id, version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
        if action == "pause":
            return await pause_space_automation(db, space_id, automation_id, actor_id, expected_version=version)
        return await resume_space_automation(db, space_id, automation_id, actor_id, expected_version=version)

    async def delete_item(
        self,
        db: AsyncSession,
        space_id: str,
        automation_id: str,
        actor_id: int,
        redis_enabled: bool = False,
    ) -> None:
        _owner_id, _agent_id, version = await get_space_automation_owner_and_agent(db, space_id, automation_id)
        await delete_space_automation(
            db,
            space_id,
            automation_id,
            actor_id,
            expected_version=version,
            redis_enabled=redis_enabled,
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
    """在协作空间上下文内创建无头自动任务标准 AgentRun（薄适配，统一委托 launch_space_task_run）。"""
    space = await db.get(CollabSpace, spec.space_id)
    if space is None or space.is_deleted != 0 or space.archived:
        raise CustomException(status_code=409, error_code="SPACE_UNAVAILABLE", detail="协作空间不可用或已归档")

    target = await resolve_space_execution_target(
        db,
        space,
        spec.agent_id,
        model_id_override=spec.model_id,
        not_found_status=409,
    )

    topic_session = None
    if spec.dedicated_session_id:
        cand = await get_space_topic_session(db, spec.space_id, spec.dedicated_session_id)
        if cand is not None and not cand.archived:
            topic_session = cand
    if topic_session is None:
        topic_session = await create_space_topic_session(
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
        topic_session=topic_session,
        allow_thread_queue=False,
        display_name_override=f"[自动任务] {spec.name}"[:128],
        automation_id=spec.automation_id,
        automation_approval_policy=spec.approval_policy,
        mcp_settings=settings.mcp,
        run_settings=settings.run,
    )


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
            if deliverables:
                space_locked_id = await db.scalar(
                    select(CollabSpace.id)
                    .where(CollabSpace.id == event.space_id, CollabSpace.is_deleted == 0)
                    .with_for_update()
                )
                if space_locked_id is not None:
                    for item in deliverables:
                        archived = await archive_artifact_to_space(
                            db,
                            space_id=event.space_id,
                            artifact_id=str(item["artifact_id"]),
                            filename=str(item["filename"]),
                            media_type=str(item.get("media_type") or "application/octet-stream"),
                            byte_size=int(item.get("byte_size") or 0),
                            source_type=SpaceFileSource.AUTOMATION_GENERATED,
                            producer_user_id=None,
                            producer_agent_id=event.agent_id,
                            run_id=event.run_id,
                            message_seq=None,
                            pin_retention=False,
                            space_locked=True,
                        )
                        archived_file_ids.append(str(item["artifact_id"]))
                        archived_files_meta.append({"file_id": archived.id, "artifact_id": archived.artifact_id, "filename": archived.filename})
                    if archived_file_ids:
                        await pin_artifacts_retention_by_ids(db, archived_file_ids)

        if state == "running":
            content = f"[自动任务启动] 「{event.automation_name}」已开始执行。"
        elif state == "waiting_approval":
            content = f"[自动任务待审批] 「{event.automation_name}」触发了受控写操作，正在等待空间管理员审批。"
        elif state == "completed":
            summary = (event.result_summary or "执行已完成").strip()
            content = f"[自动任务完成] 「{event.automation_name}」执行完毕：{summary}"
        elif state == "cancelled":
            content = f"[自动任务已取消] 「{event.automation_name}」本次执行已取消。"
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
        now = shanghai_now(naive=True)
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
        await update_space_last_message_metadata(db, event.space_id, seq=seq, preview=content, message_at=now)
        queue_space_event(
            db,
            event.space_id,
            "automation.dispatch",
            seq=seq,
            payload=card_payload,
            redis_enabled=redis_enabled,
        )
        queue_space_event(
            db,
            event.space_id,
            "message.created",
            seq=seq,
            redis_enabled=redis_enabled,
        )
        return seq

    return _observe
