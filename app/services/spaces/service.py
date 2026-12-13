# -*- coding: utf-8 -*-
"""协作空间生命周期、成员角色治理、单 Agent 细粒度权限与退群级联撤权服务。"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceApprovalPolicy,
    SpaceAutomationManagePolicy,
    SpaceCredentialMode,
    SpaceMemberRole,
    SpaceSenderType,
    SpaceVisibility,
)
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.space import CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.schemas.space import (
    SpaceAgentAttachIn,
    SpaceAgentOut,
    SpaceAgentThreadResetOut,
    SpaceAgentUpdateIn,
    SpaceCreateIn,
    SpaceMemberAddIn,
    SpaceMemberOut,
    SpaceMemberUpdateIn,
    SpaceOut,
    SpacePageOut,
    SpaceReadOut,
    SpaceUpdateIn,
)
from app.services.agents.service import ensure_user_default_agent, require_available_text_model
from app.services.auth.identity import audit
from app.services.automations.service import (
    count_failed_space_automations,
    pause_space_automations_by_agents,
    pause_space_automations_by_owner_and_agents,
)
from app.services.mcp.bindings import agent_mcp_connection_output, validate_agent_mcp_connections
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    drain_run_notifications,
    queue_run_notification,
    request_cancel_by_system,
)
from app.services.spaces.streaming import publish_space_event


async def get_active_space_and_member(
    db: AsyncSession,
    space_id: str,
    user_id: int,
) -> tuple[CollabSpace, CollabSpaceMember]:
    """校验空间存在且当前用户为有效成员，否则统一返回 404。"""
    row = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(
                CollabSpace.id == space_id,
                CollabSpace.is_deleted == 0,
                CollabSpaceMember.user_id == user_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .limit(1)
        )
    ).first()
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return row[0], row[1]


def require_space_admin(member: CollabSpaceMember) -> None:
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value):
        raise CustomException(status_code=403, custom_code=10003, detail="仅空间群主或管理员可执行该操作")


def require_space_owner(member: CollabSpaceMember) -> None:
    if member.role != SpaceMemberRole.OWNER.value:
        raise CustomException(status_code=403, custom_code=10003, detail="仅空间群主可执行该操作")


async def allocate_space_seq(db: AsyncSession, space_id: str, count: int = 1) -> int:
    """在当前事务内原子递增并返回起始消息序号（兼容 PostgreSQL 与 SQLite）。"""
    if count < 1:
        raise ValueError("消息序号增量必须大于零")
    end_seq = await db.scalar(
        update(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0)
        .values(last_seq=CollabSpace.last_seq + count, update_time=shanghai_now(naive=True))
        .returning(CollabSpace.last_seq)
        .execution_options(synchronize_session=False)
    )
    if end_seq is None:
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    return int(end_seq) - count + 1


async def _validate_agent_for_space(
    db: AsyncSession,
    actor_id: int,
    spec: SpaceAgentAttachIn | None,
    *,
    agent_id: int,
    credential_mode: SpaceCredentialMode,
) -> AgentConfig:
    agent = await db.get(AgentConfig, agent_id)
    if agent is None or agent.is_deleted != 0 or not agent.enabled:
        raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{agent_id} 不存在或已停用")
    if agent.is_system_default:
        raise CustomException(status_code=409, custom_code=10005, detail="Leader Agent 已由协作空间内置并自动跟随发起人权限，无需手动拉入")
    can_pick = agent.owner_id == actor_id or agent.visibility == Visibility.PUBLIC.value
    if not can_pick:
        raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{agent_id} 未公开且不属于当前用户")
    if credential_mode == SpaceCredentialMode.SHARED_DELEGATED:
        bindings = await agent_mcp_connection_output(db, agent.id)
        if bindings:
            await validate_agent_mcp_connections(db, bindings, actor_id)
    del spec
    return agent


async def _inspect_space_agent_credential_health(
    db: AsyncSession,
    item: CollabSpaceAgent,
    active_member_ids: set[int],
) -> tuple[bool, str | None]:
    if not item.enabled:
        return False, "该智能体在当前空间已停用"
    if item.credential_mode != SpaceCredentialMode.SHARED_DELEGATED.value:
        return True, None
    delegator_id = item.delegated_by_user_id
    if delegator_id is None or delegator_id not in active_member_ids:
        return False, "凭据授权委托人已离开空间，请重新授权或切换为按发起人权限"
    delegator = await db.get(Admin, delegator_id)
    if delegator is None or delegator.is_deleted != 0 or delegator.status != 1:
        return False, "凭据授权委托人账号已停用，请重新授权"
    bindings = await agent_mcp_connection_output(db, item.agent_id)
    if not bindings:
        return True, None
    try:
        await validate_agent_mcp_connections(db, bindings, delegator_id)
    except CustomException as exc:
        return False, str(exc.detail)
    return True, None


async def _serialize_spaces_batch(
    db: AsyncSession,
    pairs: Sequence[tuple[CollabSpace, CollabSpaceMember]],
    actor_id: int,
) -> list[SpaceOut]:
    if not pairs:
        return []
    space_ids = [space.id for space, _m in pairs]

    member_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(CollabSpaceMember.space_id, func.count(CollabSpaceMember.id))
                .where(
                    CollabSpaceMember.space_id.in_(space_ids),
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
                .group_by(CollabSpaceMember.space_id)
            )
        ).all()
    }
    agent_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(CollabSpaceAgent.space_id, func.count(CollabSpaceAgent.id))
                .where(
                    CollabSpaceAgent.space_id.in_(space_ids),
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                )
                .group_by(CollabSpaceAgent.space_id)
            )
        ).all()
    }
    active_run_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(AgentRun.space_id, func.count(AgentRun.id))
                .where(
                    AgentRun.space_id.in_(space_ids),
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                    AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING)),
                )
                .group_by(AgentRun.space_id)
            )
        ).all()
    }
    pending_approval_counts = {
        str(sid): int(cnt)
        for sid, cnt in (
            await db.execute(
                select(AgentRun.space_id, func.count(RunInterrupt.id))
                .join(RunInterrupt, RunInterrupt.run_id == AgentRun.id)
                .where(
                    AgentRun.space_id.in_(space_ids),
                    AgentRun.is_deleted == 0,
                    RunInterrupt.state == InterruptState.PENDING,
                    RunInterrupt.kind != InterruptKind.DELEGATION,
                )
                .group_by(AgentRun.space_id)
            )
        ).all()
    }

    # 批量读取每个空间最新可见消息与未读统计
    visible_msgs = list(
        (
            await db.scalars(
                select(CollabMessage)
                .where(
                    CollabMessage.space_id.in_(space_ids),
                    CollabMessage.is_deleted == 0,
                    or_(
                        CollabMessage.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                        CollabMessage.visible_to_user_id == actor_id,
                    ),
                )
                .order_by(CollabMessage.space_id, CollabMessage.seq.desc())
            )
        ).all()
    )
    latest_by_space: dict[str, CollabMessage] = {}
    read_cursor_by_space = {space.id: int(member.last_read_seq or 0) for space, member in pairs}
    unread_by_space: dict[str, int] = {sid: 0 for sid in space_ids}
    mention_me_by_space: dict[str, bool] = {sid: False for sid in space_ids}
    for msg in visible_msgs:
        if msg.space_id not in latest_by_space and msg.withdrawn_at is None:
            latest_by_space[msg.space_id] = msg
        if msg.seq > read_cursor_by_space.get(msg.space_id, 0):
            unread_by_space[msg.space_id] = unread_by_space.get(msg.space_id, 0) + 1
            if not mention_me_by_space[msg.space_id]:
                for mention in msg.mentions or ():
                    if isinstance(mention, dict) and mention.get("type") == "user" and mention.get("id") == actor_id:
                        mention_me_by_space[msg.space_id] = True
                        break

    failed_automation_counts = await count_failed_space_automations(db, space_ids)
    out: list[SpaceOut] = []
    for space, member in pairs:
        latest = latest_by_space.get(space.id)
        preview = (latest.content[:120] if latest and latest.content else None) if latest is not None else None
        out.append(
            SpaceOut(
                id=space.id,
                owner_id=space.owner_id,
                title=space.title,
                context_prompt=space.context_prompt,
                default_model_id=space.default_model_id,
                default_approval_policy=SpaceApprovalPolicy(space.default_approval_policy),
                automation_manage_policy=SpaceAutomationManagePolicy(space.automation_manage_policy),
                last_seq=int(space.last_seq or 0),
                archived=bool(space.archived),
                version=int(space.version),
                current_user_role=SpaceMemberRole(member.role),
                unread_count=unread_by_space.get(space.id, 0),
                has_mention_me=mention_me_by_space.get(space.id, False),
                pending_approval_count=pending_approval_counts.get(space.id, 0),
                active_run_count=active_run_counts.get(space.id, 0),
                failed_automation_count=failed_automation_counts.get(space.id, 0),
                member_count=member_counts.get(space.id, 1),
                agent_count=agent_counts.get(space.id, 0) + 1,
                last_message_preview=preview,
                last_message_at=latest.create_time if latest is not None else None,
                created_at=space.create_time,
                updated_at=space.update_time,
            )
        )
    return out


async def create_space(
    db: AsyncSession,
    actor: Admin,
    body: SpaceCreateIn,
    *,
    redis_enabled: bool = False,
) -> SpaceOut:
    """一步创建协作空间、初始成员与入驻智能体（含单员凭据授权预检）。"""
    if body.default_model_id is not None:
        await require_available_text_model(db, body.default_model_id, None)

    member_ids = [uid for uid in body.member_user_ids if uid != actor.id]
    if member_ids:
        existing_users = set((await db.scalars(select(Admin.id).where(Admin.id.in_(member_ids), Admin.is_deleted == 0, Admin.status == 1))).all())
        missing = [uid for uid in member_ids if uid not in existing_users]
        if missing:
            raise CustomException(status_code=404, custom_code=10002, detail=f"邀请的用户不存在或已停用：{missing}")

    seen_agents: set[int] = set()
    for spec in body.agents:
        if spec.agent_id in seen_agents:
            raise CustomException(status_code=400, custom_code=10005, detail="不能重复拉入相同的智能体")
        seen_agents.add(spec.agent_id)
        await _validate_agent_for_space(db, actor.id, spec, agent_id=spec.agent_id, credential_mode=spec.credential_mode)

    now = shanghai_now(naive=True)
    space = CollabSpace(
        id=str(uuid4()),
        owner_id=actor.id,
        title=body.title,
        context_prompt=body.context_prompt,
        default_model_id=body.default_model_id,
        default_approval_policy=body.default_approval_policy.value,
        automation_manage_policy=body.automation_manage_policy.value,
        last_seq=0,
        archived=False,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(space)
    owner_member = CollabSpaceMember(
        space_id=space.id,
        user_id=actor.id,
        role=SpaceMemberRole.OWNER.value,
        invited_by_user_id=actor.id,
        last_read_seq=0,
        joined_at=now,
        is_deleted=0,
        status=1,
    )
    db.add(owner_member)
    for uid in member_ids:
        db.add(
            CollabSpaceMember(
                space_id=space.id,
                user_id=uid,
                role=SpaceMemberRole.MEMBER.value,
                invited_by_user_id=actor.id,
                last_read_seq=0,
                joined_at=now,
                is_deleted=0,
                status=1,
            )
        )
    for spec in body.agents:
        db.add(
            CollabSpaceAgent(
                space_id=space.id,
                agent_id=spec.agent_id,
                added_by_user_id=actor.id,
                credential_mode=spec.credential_mode.value,
                delegated_by_user_id=(actor.id if spec.credential_mode == SpaceCredentialMode.SHARED_DELEGATED else None),
                access_tier=spec.access_tier.value,
                approval_policy=(spec.approval_policy or body.default_approval_policy).value,
                workspace_mode=spec.workspace_mode,
                enabled=True,
                is_deleted=0,
                status=1,
            )
        )
    audit(db, "space.created", actor_id=actor.id, target_id=None, subject=space.id)
    await db.commit()
    await db.refresh(space)
    await publish_space_event(space.id, "member.updated", payload={"action": "space_created"}, redis_enabled=redis_enabled)
    return (await _serialize_spaces_batch(db, [(space, owner_member)], actor.id))[0]


async def list_spaces(
    db: AsyncSession,
    actor_id: int,
    *,
    archived: bool | None = False,
    page: int = 1,
    page_size: int = 20,
) -> SpacePageOut:
    """分页列出当前用户所在的全部协作空间及其聚合红点指标。"""
    conds = [
        CollabSpace.is_deleted == 0,
        CollabSpaceMember.user_id == actor_id,
        CollabSpaceMember.removed_at.is_(None),
        CollabSpaceMember.is_deleted == 0,
    ]
    if archived is not None:
        conds.append(CollabSpace.archived.is_(archived))
    total = await db.scalar(select(func.count(CollabSpace.id)).join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id).where(*conds))
    rows = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(*conds)
            .order_by(CollabSpace.update_time.desc(), CollabSpace.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    items = await _serialize_spaces_batch(db, [(row[0], row[1]) for row in rows], actor_id)
    return SpacePageOut(items=items, total=int(total or 0), page=page, page_size=page_size)


async def get_space(db: AsyncSession, space_id: str, actor_id: int) -> SpaceOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    return (await _serialize_spaces_batch(db, [(space, member)], actor_id))[0]


async def update_space(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceUpdateIn,
    *,
    expected_version: int,
    redis_enabled: bool = False,
) -> SpaceOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(member)
    changes = body.model_dump(exclude_unset=True)
    if "default_model_id" in changes and changes["default_model_id"] is not None:
        await require_available_text_model(db, changes["default_model_id"], None)
    updates: dict[str, Any] = {"version": CollabSpace.version + 1, "update_time": shanghai_now(naive=True)}
    for key in ("title", "context_prompt", "default_model_id", "archived"):
        if key in changes:
            updates[key] = changes[key]
    if "default_approval_policy" in changes and changes["default_approval_policy"] is not None:
        updates["default_approval_policy"] = SpaceApprovalPolicy(changes["default_approval_policy"]).value
    if "automation_manage_policy" in changes and changes["automation_manage_policy"] is not None:
        updates["automation_manage_policy"] = SpaceAutomationManagePolicy(changes["automation_manage_policy"]).value

    res = await db.execute(
        update(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0, CollabSpace.version == expected_version)
        .values(**updates)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    await db.commit()
    await db.refresh(space)
    await publish_space_event(space_id, "member.updated", payload={"action": "space_updated"}, redis_enabled=redis_enabled)
    return (await _serialize_spaces_batch(db, [(space, member)], actor_id))[0]


async def delete_space(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    expected_version: int,
    redis_enabled: bool = False,
) -> None:
    """群主软删除/解散协作空间，并级联取消空间内在途运行。"""
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_owner(member)
    res = await db.execute(
        update(CollabSpace)
        .where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0, CollabSpace.version == expected_version)
        .values(is_deleted=1, version=CollabSpace.version + 1, update_time=shanghai_now(naive=True))
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="协作空间版本已变化，请刷新后重试")
    active_runs = list(
        (
            await db.scalars(
                select(AgentRun).where(
                    AgentRun.space_id == space_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                )
            )
        ).all()
    )
    for run in active_runs:
        cancelled = await request_cancel_by_system(db, run.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
    audit(db, "space.deleted", actor_id=actor_id, target_id=None, subject=space.id)
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)


async def mark_space_read(db: AsyncSession, space_id: str, actor_id: int, last_read_seq: int) -> SpaceReadOut:
    space, member = await get_active_space_and_member(db, space_id, actor_id)
    bounded = min(max(int(member.last_read_seq or 0), int(last_read_seq)), int(space.last_seq or 0))
    if bounded > int(member.last_read_seq or 0):
        member.last_read_seq = bounded
        await db.commit()
    return SpaceReadOut(space_id=space.id, last_read_seq=bounded)


async def list_space_members(db: AsyncSession, space_id: str, actor_id: int) -> list[SpaceMemberOut]:
    await get_active_space_and_member(db, space_id, actor_id)
    rows = (
        await db.execute(
            select(CollabSpaceMember, Admin)
            .join(Admin, Admin.id == CollabSpaceMember.user_id)
            .where(
                CollabSpaceMember.space_id == space_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .order_by(CollabSpaceMember.joined_at.asc(), CollabSpaceMember.id.asc())
        )
    ).all()
    return [
        SpaceMemberOut(
            user_id=user.id,
            username=user.username or f"user_{user.id}",
            nickname=user.nickname,
            role=SpaceMemberRole(member.role),
            last_read_seq=int(member.last_read_seq or 0),
            joined_at=member.joined_at,
        )
        for member, user in rows
    ]


async def add_space_members(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceMemberAddIn,
    *,
    redis_enabled: bool = False,
) -> list[SpaceMemberOut]:
    space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法邀请新成员")
    users = list((await db.scalars(select(Admin).where(Admin.id.in_(body.user_ids), Admin.is_deleted == 0, Admin.status == 1))).all())
    found_ids = {u.id for u in users}
    missing = [uid for uid in body.user_ids if uid not in found_ids]
    if missing:
        raise CustomException(status_code=404, custom_code=10002, detail=f"用户不存在或已停用：{missing}")
    existing = {
        m.user_id: m
        for m in (await db.scalars(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id.in_(body.user_ids)))).all()
    }
    now = shanghai_now(naive=True)
    for uid in body.user_ids:
        row = existing.get(uid)
        if row is not None:
            if row.removed_at is not None or row.is_deleted != 0:
                row.removed_at = None
                row.is_deleted = 0
                row.role = body.role
                row.invited_by_user_id = actor_id
                row.joined_at = now
        else:
            db.add(
                CollabSpaceMember(
                    space_id=space_id,
                    user_id=uid,
                    role=body.role,
                    invited_by_user_id=actor_id,
                    last_read_seq=0,
                    joined_at=now,
                    is_deleted=0,
                    status=1,
                )
            )
    await db.commit()
    await publish_space_event(space_id, "member.updated", payload={"action": "members_added", "user_ids": body.user_ids}, redis_enabled=redis_enabled)
    return await list_space_members(db, space_id, actor_id)


async def update_space_member_role(
    db: AsyncSession,
    space_id: str,
    target_user_id: int,
    actor_id: int,
    body: SpaceMemberUpdateIn,
    *,
    redis_enabled: bool = False,
) -> SpaceMemberOut:
    space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_owner(actor_member)
    target = await db.scalar(
        select(CollabSpaceMember).where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == target_user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标成员不在协作空间内")
    if body.role == SpaceMemberRole.OWNER:
        actor_member.role = SpaceMemberRole.ADMIN.value
        target.role = SpaceMemberRole.OWNER.value
        space.owner_id = target_user_id
    else:
        if target.user_id == actor_id:
            raise CustomException(status_code=409, custom_code=10005, detail="群主不能直接降级自己，请先转让群主")
        target.role = body.role.value
    await db.commit()
    await publish_space_event(
        space_id,
        "member.updated",
        payload={"action": "role_updated", "user_id": target_user_id, "role": body.role.value},
        redis_enabled=redis_enabled,
    )
    user = await db.get(Admin, target_user_id)
    assert user is not None
    return SpaceMemberOut(
        user_id=user.id,
        username=user.username or f"user_{user.id}",
        nickname=user.nickname,
        role=SpaceMemberRole(target.role),
        last_read_seq=int(target.last_read_seq or 0),
        joined_at=target.joined_at,
    )


async def remove_space_member(
    db: AsyncSession,
    space_id: str,
    target_user_id: int,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    """移出成员：即时撤销访问权，并级联停用其作为 delegated_by_user_id 授权的共用 Agent 及取消在途 Run。"""
    _space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    target = await db.scalar(
        select(CollabSpaceMember).where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == target_user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
        )
    )
    if target is None:
        raise CustomException(status_code=404, custom_code=10002, detail="目标成员不在协作空间内")
    if target.role == SpaceMemberRole.OWNER.value:
        raise CustomException(status_code=409, custom_code=10005, detail="不能移出空间群主，请先转让群主或解散空间")
    if target_user_id != actor_id:
        require_space_admin(actor_member)
        if target.role == SpaceMemberRole.ADMIN.value and actor_member.role != SpaceMemberRole.OWNER.value:
            raise CustomException(status_code=403, custom_code=10003, detail="仅群主可移出空间管理员")

    now = shanghai_now(naive=True)
    target.removed_at = now

    # 级联停用该成员委托凭据的 shared_delegated Agent 并取消在途 Run
    delegated_agents = list(
        (
            await db.scalars(
                select(CollabSpaceAgent).where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.credential_mode == SpaceCredentialMode.SHARED_DELEGATED.value,
                    CollabSpaceAgent.delegated_by_user_id == target_user_id,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                )
            )
        ).all()
    )
    affected_agent_ids = [item.agent_id for item in delegated_agents]
    for item in delegated_agents:
        item.enabled = False
    if affected_agent_ids:
        await pause_space_automations_by_agents(db, space_id, affected_agent_ids)

    trigger_user_agent_ids = list(
        (
            await db.scalars(
                select(CollabSpaceAgent.agent_id).where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.credential_mode == SpaceCredentialMode.TRIGGER_USER.value,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                )
            )
        ).all()
    )
    if trigger_user_agent_ids:
        await pause_space_automations_by_owner_and_agents(
            db,
            space_id,
            target_user_id,
            trigger_user_agent_ids,
        )

    runs_to_cancel = list(
        (
            await db.scalars(
                select(AgentRun).where(
                    AgentRun.space_id == space_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    or_(
                        AgentRun.credential_actor_id == target_user_id,
                        AgentRun.triggered_by_user_id == target_user_id,
                    ),
                )
            )
        ).all()
    )
    for run in runs_to_cancel:
        cancelled = await request_cancel_by_system(db, run.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))

    notice_seq: int | None = None
    if affected_agent_ids:
        notice_seq = await allocate_space_seq(db, space_id, 1)
        db.add(
            CollabMessage(
                id=str(uuid4()),
                space_id=space_id,
                seq=notice_seq,
                sender_type=SpaceSenderType.SYSTEM.value,
                visibility=SpaceVisibility.SPACE_PUBLIC.value,
                content=f"凭据授权人已离开空间，已自动停用 {len(affected_agent_ids)} 个群共用凭据智能体，请管理员重新授权后启用。",
                mentions=[],
                artifact_ids=[],
                payload={"kind": "delegation_revoked", "affected_agent_ids": affected_agent_ids},
                is_deleted=0,
                status=1,
            )
        )
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    await publish_space_event(
        space_id,
        "member.updated",
        payload={"action": "member_removed", "user_id": target_user_id, "affected_agent_ids": affected_agent_ids},
        redis_enabled=redis_enabled,
    )
    if notice_seq is not None:
        await publish_space_event(space_id, "message.created", seq=notice_seq, redis_enabled=redis_enabled)


async def list_space_agents(db: AsyncSession, space_id: str, actor_id: int) -> list[SpaceAgentOut]:
    space, _member = await get_active_space_and_member(db, space_id, actor_id)
    leader_agent = await ensure_user_default_agent(db, actor_id)
    rows = (
        await db.execute(
            select(CollabSpaceAgent, AgentConfig)
            .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
            .where(
                CollabSpaceAgent.space_id == space_id,
                CollabSpaceAgent.removed_at.is_(None),
                CollabSpaceAgent.is_deleted == 0,
                AgentConfig.is_deleted == 0,
                AgentConfig.is_system_default.is_(False),
            )
            .order_by(CollabSpaceAgent.id.asc())
        )
    ).all()
    active_member_ids = set(
        (
            await db.scalars(
                select(CollabSpaceMember.user_id).where(
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
    )
    delegator_ids = sorted({item.delegated_by_user_id for item, _a in rows if item.delegated_by_user_id is not None})
    delegator_names: dict[int, str] = {}
    if delegator_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(delegator_ids)))).all():
            delegator_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    primary_threads = await resolve_primary_space_agent_threads_map(db, space_id, [leader_agent.id, *[agent.id for _item, agent in rows]])

    out: list[SpaceAgentOut] = [
        SpaceAgentOut(
            agent_id=leader_agent.id,
            name=leader_agent.name,
            description=leader_agent.description,
            icon=leader_agent.icon,
            is_space_leader=True,
            added_by_user_id=space.owner_id,
            credential_mode=SpaceCredentialMode.TRIGGER_USER,
            delegated_by_user_id=None,
            delegated_by_name=None,
            access_tier=SpaceAgentAccessTier.CONTROLLED_WRITE,
            approval_policy=SpaceApprovalPolicy.TRIGGER_USER,
            workspace_mode="isolated",
            enabled=True,
            credential_healthy=True,
            credential_notice=None,
            primary_thread_id=primary_threads.get(leader_agent.id),
        )
    ]
    for item, agent in rows:
        healthy, notice = await _inspect_space_agent_credential_health(db, item, active_member_ids)
        out.append(
            SpaceAgentOut(
                agent_id=agent.id,
                name=agent.name,
                description=agent.description,
                icon=agent.icon,
                is_space_leader=False,
                added_by_user_id=item.added_by_user_id,
                credential_mode=SpaceCredentialMode(item.credential_mode),
                delegated_by_user_id=item.delegated_by_user_id,
                delegated_by_name=delegator_names.get(item.delegated_by_user_id) if item.delegated_by_user_id is not None else None,
                access_tier=SpaceAgentAccessTier(item.access_tier),
                approval_policy=SpaceApprovalPolicy(item.approval_policy),
                workspace_mode="readonly" if item.workspace_mode == "readonly" else "isolated",
                enabled=bool(item.enabled and agent.enabled),
                credential_healthy=healthy,
                credential_notice=notice,
                primary_thread_id=primary_threads.get(agent.id),
            )
        )
    return out


async def add_space_agent(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    body: SpaceAgentAttachIn,
    *,
    redis_enabled: bool = False,
) -> SpaceAgentOut:
    space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法拉入智能体")
    await _validate_agent_for_space(db, actor_id, body, agent_id=body.agent_id, credential_mode=body.credential_mode)

    existing = await db.scalar(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == body.agent_id))
    policy_val = (body.approval_policy or SpaceApprovalPolicy(space.default_approval_policy)).value
    delegated_by = actor_id if body.credential_mode == SpaceCredentialMode.SHARED_DELEGATED else None
    if existing is not None:
        if existing.removed_at is None and existing.is_deleted == 0:
            raise CustomException(status_code=409, custom_code=10005, detail="该智能体已在协作空间中")
        existing.removed_at = None
        existing.is_deleted = 0
        existing.added_by_user_id = actor_id
        existing.credential_mode = body.credential_mode.value
        existing.delegated_by_user_id = delegated_by
        existing.access_tier = body.access_tier.value
        existing.approval_policy = policy_val
        existing.workspace_mode = body.workspace_mode
        existing.enabled = True
    else:
        db.add(
            CollabSpaceAgent(
                space_id=space_id,
                agent_id=body.agent_id,
                added_by_user_id=actor_id,
                credential_mode=body.credential_mode.value,
                delegated_by_user_id=delegated_by,
                access_tier=body.access_tier.value,
                approval_policy=policy_val,
                workspace_mode=body.workspace_mode,
                enabled=True,
                is_deleted=0,
                status=1,
            )
        )
    await db.commit()
    await publish_space_event(space_id, "member.updated", payload={"action": "agent_added", "agent_id": body.agent_id}, redis_enabled=redis_enabled)
    items = await list_space_agents(db, space_id, actor_id)
    return next(item for item in items if item.agent_id == body.agent_id)


async def update_space_agent(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    actor_id: int,
    body: SpaceAgentUpdateIn,
    *,
    redis_enabled: bool = False,
) -> SpaceAgentOut:
    _space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    row = await db.scalar(
        select(CollabSpaceAgent).where(
            CollabSpaceAgent.space_id == space_id,
            CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None),
            CollabSpaceAgent.is_deleted == 0,
        )
    )
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")

    next_mode = body.credential_mode or SpaceCredentialMode(row.credential_mode)
    if next_mode == SpaceCredentialMode.SHARED_DELEGATED and (
        body.credential_mode == SpaceCredentialMode.SHARED_DELEGATED or (body.enabled is True and not row.enabled)
    ):
        await _validate_agent_for_space(db, actor_id, None, agent_id=agent_id, credential_mode=next_mode)
        row.delegated_by_user_id = actor_id
    elif next_mode == SpaceCredentialMode.TRIGGER_USER:
        row.delegated_by_user_id = None

    row.credential_mode = next_mode.value
    if body.access_tier is not None:
        row.access_tier = body.access_tier.value
    if body.approval_policy is not None:
        row.approval_policy = body.approval_policy.value
    if body.workspace_mode is not None:
        row.workspace_mode = body.workspace_mode
    if body.enabled is not None:
        row.enabled = body.enabled

    await db.commit()
    await publish_space_event(space_id, "member.updated", payload={"action": "agent_updated", "agent_id": agent_id}, redis_enabled=redis_enabled)
    items = await list_space_agents(db, space_id, actor_id)
    return next(item for item in items if item.agent_id == agent_id)


async def remove_space_agent(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> None:
    """移出群内 Agent 并终止其在本空间的未结束运行。"""
    _space, actor_member = await get_active_space_and_member(db, space_id, actor_id)
    require_space_admin(actor_member)
    row = await db.scalar(
        select(CollabSpaceAgent).where(
            CollabSpaceAgent.space_id == space_id,
            CollabSpaceAgent.agent_id == agent_id,
            CollabSpaceAgent.removed_at.is_(None),
            CollabSpaceAgent.is_deleted == 0,
        )
    )
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")
    row.removed_at = shanghai_now(naive=True)
    row.enabled = False
    await pause_space_automations_by_agents(db, space_id, [agent_id])
    active_runs = list(
        (
            await db.scalars(
                select(AgentRun).where(
                    and_(
                        AgentRun.space_id == space_id,
                        AgentRun.agent_id == agent_id,
                        AgentRun.state.not_in(TERMINAL_STATES),
                    )
                )
            )
        ).all()
    )
    for run in active_runs:
        cancelled = await request_cancel_by_system(db, run.id)
        queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
    await db.commit()
    await drain_run_notifications(db, redis_enabled=redis_enabled)
    await publish_space_event(space_id, "member.updated", payload={"action": "agent_removed", "agent_id": agent_id}, redis_enabled=redis_enabled)


def _format_primary_space_agent_thread_id(space_id: str, agent_id: int, reset_seq: int) -> str:
    return str(uuid5(NAMESPACE_URL, f"y-point:space:{space_id}:agent:{agent_id}:reset:{reset_seq}"))


async def resolve_primary_space_agent_threads_map(
    db: AsyncSession,
    space_id: str,
    agent_ids: Sequence[int],
) -> dict[int, str]:
    """批量解析空间内各入驻 Agent 当前的常驻公开主线程 ID（基于最近一次 agent_thread_reset 序号派生，零表结构迁移）。"""
    unique_ids = sorted({int(aid) for aid in agent_ids if aid is not None})
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(CollabMessage.sender_agent_id, CollabMessage.seq, CollabMessage.payload)
            .where(
                CollabMessage.space_id == space_id,
                CollabMessage.sender_type == SpaceSenderType.SYSTEM.value,
                CollabMessage.sender_agent_id.in_(unique_ids),
                CollabMessage.is_deleted == 0,
            )
            .order_by(CollabMessage.seq.desc())
        )
    ).all()
    reset_seqs: dict[int, int] = {}
    for aid, seq, payload in rows:
        if aid is None or int(aid) in reset_seqs:
            continue
        if isinstance(payload, dict) and payload.get("kind") == "agent_thread_reset":
            reset_seqs[int(aid)] = int(seq)
    return {aid: _format_primary_space_agent_thread_id(space_id, aid, reset_seqs.get(aid, 0)) for aid in unique_ids}


async def resolve_primary_space_agent_thread_id(db: AsyncSession, space_id: str, agent_id: int) -> str:
    mapping = await resolve_primary_space_agent_threads_map(db, space_id, [agent_id])
    return mapping[int(agent_id)]


async def reset_space_agent_thread(
    db: AsyncSession,
    space_id: str,
    agent_id: int,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> SpaceAgentThreadResetOut:
    """为空间内指定空闲 Agent（或当前用户专属内置 Leader Agent）开启全新常驻主线程与沙箱作用域。"""
    space, _member = await get_active_space_and_member(db, space_id, actor_id)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法重置智能体上下文")
    target_cfg = await db.get(AgentConfig, agent_id) if agent_id > 0 else None
    is_leader_reset = agent_id == 0 or (target_cfg is not None and target_cfg.is_deleted == 0 and target_cfg.is_system_default)
    if is_leader_reset:
        agent = await ensure_user_default_agent(db, actor_id)
        effective_aid = agent.id
    else:
        pair = (
            await db.execute(
                select(CollabSpaceAgent, AgentConfig)
                .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
                .where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.agent_id == agent_id,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                    AgentConfig.is_deleted == 0,
                )
            )
        ).first()
        if pair is None:
            raise CustomException(status_code=404, custom_code=10002, detail="该智能体不在协作空间中")
        agent = pair[1]
        effective_aid = agent.id

    busy = await db.scalar(
        select(AgentRun.id).where(
            AgentRun.space_id == space_id,
            AgentRun.agent_id == effective_aid,
            AgentRun.parent_run_id.is_(None),
            AgentRun.space_visibility == SpaceVisibility.SPACE_PUBLIC.value,
            AgentRun.state.not_in(TERMINAL_STATES),
            AgentRun.is_deleted == 0,
        ).limit(1)
    )
    if busy is not None:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="该智能体当前有正在执行或排队中的任务，请等待完成或停止后再开启新话题",
        )
    seq = await allocate_space_seq(db, space_id, 1)
    new_tid = _format_primary_space_agent_thread_id(space_id, effective_aid, seq)
    msg_visibility = SpaceVisibility.PRIVATE_TO_TRIGGER.value if is_leader_reset else SpaceVisibility.SPACE_PUBLIC.value
    msg_visible_to = actor_id if is_leader_reset else None
    db.add(
        CollabMessage(
            id=str(uuid4()),
            space_id=space_id,
            seq=seq,
            sender_type=SpaceSenderType.SYSTEM.value,
            sender_agent_id=effective_aid,
            visibility=msg_visibility,
            visible_to_user_id=msg_visible_to,
            content=(
                f"已为你专属的 @{agent.name} 开启全新群内话题并重置工作台上下文。"
                if is_leader_reset
                else f"已为 @{agent.name} 开启全新群内话题并重置工作台上下文。"
            ),
            mentions=[],
            artifact_ids=[],
            thread_id=new_tid,
            payload={"kind": "agent_thread_reset", "agent_id": effective_aid, "new_thread_id": new_tid, "reset_by_user_id": actor_id},
            is_deleted=0,
            status=1,
        )
    )
    await db.commit()
    await publish_space_event(
        space_id,
        "message.created",
        seq=seq,
        visibility=msg_visibility,
        visible_to_user_id=msg_visible_to,
        redis_enabled=redis_enabled,
    )
    await publish_space_event(
        space_id,
        "member.updated",
        payload={"action": "agent_thread_reset", "agent_id": effective_aid, "new_thread_id": new_tid},
        visibility=msg_visibility,
        visible_to_user_id=msg_visible_to,
        redis_enabled=redis_enabled,
    )
    return SpaceAgentThreadResetOut(agent_id=effective_aid, new_thread_id=new_tid, reset_seq=seq)
