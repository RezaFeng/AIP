# -*- coding: utf-8 -*-
"""协作空间消息时间线、并发 @Agent 唤醒、按任务独立线程续聊、私密结果一键公开与任务总览。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from uuid import uuid4

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelDefaultSlot
from app.core.enums.run import InterruptKind, InterruptState, RunState, describe_run_failure
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceApprovalPolicy,
    SpaceCredentialMode,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
    SpaceVisibility,
)
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunInterrupt
from app.models.space import CollabFile, CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.schemas.space import (
    SpaceMentionItemOut,
    SpaceMessageCreateIn,
    SpaceMessageCreateOut,
    SpaceMessageOut,
    SpaceMessagePublishIn,
    SpaceMessagesPageOut,
    SpaceRunSummaryOut,
)
from app.services.agents.service import SYSTEM_DEFAULT_AGENT_NAME, ensure_user_default_agent, render_agent_prompt
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import (
    CONTEXT_MEDIA_TYPES,
    IMAGE_CONTEXT_MEDIA_TYPES,
    ArtifactConflictError,
    ArtifactError,
    ArtifactNotFoundError,
    ArtifactTooLargeError,
)
from app.services.artifacts.context import check_context_files, save_run_attachments
from app.services.mcp.bindings import has_non_public_shared_run_mcp_connection
from app.services.providers.availability import check_model_eligibility, effective_capabilities, resolve_default_model
from app.services.runs.hooks import RunAccessDecision
from app.services.runs.lifecycle import TERMINAL_STATES, create_run
from app.services.runs.streaming.bus import notify_worker_wakeup
from app.services.skills.bindings import snapshot_run_skills
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.service import allocate_space_seq, get_active_space_and_member, resolve_primary_space_agent_threads_map
from app.services.spaces.streaming import publish_space_event
from app.services.tools.registry import snapshot_run_tools


async def evaluate_space_run_access(db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision:
    """协作空间运行的单一真相源权限判定：读、多人引导、取消与写操作双门禁审批。"""
    if not run.space_id:
        return RunAccessDecision(can_read=False)
    row = (
        await db.execute(
            select(CollabSpace, CollabSpaceMember)
            .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
            .where(
                CollabSpace.id == run.space_id,
                CollabSpace.is_deleted == 0,
                CollabSpaceMember.user_id == actor_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
            .limit(1)
        )
    ).first()
    if row is None:
        return RunAccessDecision(can_read=False)
    space, member = row[0], row[1]

    trigger_uid = run.triggered_by_user_id or run.owner_id
    if run.space_visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value and actor_id != trigger_uid:
        return RunAccessDecision(can_read=False)

    space_agent = (
        await db.scalar(
            select(CollabSpaceAgent).where(
                CollabSpaceAgent.space_id == run.space_id,
                CollabSpaceAgent.agent_id == run.agent_id,
                CollabSpaceAgent.is_deleted == 0,
            )
        )
        if run.agent_id is not None
        else None
    )
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    delegator_id = space_agent.delegated_by_user_id if space_agent is not None else None
    can_cancel = actor_id == trigger_uid or is_admin or (delegator_id is not None and actor_id == delegator_id)

    cred_mode = space_agent.credential_mode if space_agent is not None else SpaceCredentialMode.TRIGGER_USER.value
    policy = space_agent.approval_policy if space_agent is not None else space.default_approval_policy

    if run.automation_id is None and cred_mode == SpaceCredentialMode.TRIGGER_USER.value:
        can_approve = actor_id == trigger_uid
        denial = None if can_approve else "按发起人权限执行的任务仅允许发起人本人审批"
    elif policy == SpaceApprovalPolicy.SPACE_ADMIN.value:
        can_approve = is_admin
        denial = None if can_approve else "该任务需要空间群主或管理员审批"
    elif policy == SpaceApprovalPolicy.AGENT_OWNER.value:
        approver_uid = delegator_id or (space_agent.added_by_user_id if space_agent is not None else space.owner_id)
        can_approve = actor_id == approver_uid
        denial = None if can_approve else "该任务需要该智能体的凭据授权人审批"
    else:
        can_approve = actor_id == trigger_uid or (run.automation_id is not None and is_admin)
        denial = None if can_approve else "该任务仅允许发起人本人审批"

    return RunAccessDecision(
        can_read=True,
        can_steer=True,
        can_cancel=can_cancel,
        can_approve=can_approve,
        denial_reason=denial,
    )


async def serialize_space_messages(db: AsyncSession, rows: Sequence[CollabMessage]) -> list[SpaceMessageOut]:
    if not rows:
        return []
    user_ids = sorted({m.sender_user_id for m in rows if m.sender_user_id is not None})
    agent_ids = sorted({m.sender_agent_id for m in rows if m.sender_agent_id is not None})
    user_names: dict[int, str] = {}
    if user_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all():
            user_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    agent_names: dict[int, str] = {}
    if agent_ids:
        for aid, name in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all():
            agent_names[int(aid)] = name

    out: list[SpaceMessageOut] = []
    for msg in rows:
        if msg.sender_type == SpaceSenderType.USER.value and msg.sender_user_id is not None:
            sender_name = user_names.get(msg.sender_user_id, f"用户#{msg.sender_user_id}")
        elif msg.sender_type == SpaceSenderType.AGENT.value and msg.sender_agent_id is not None:
            sender_name = agent_names.get(msg.sender_agent_id, f"智能体#{msg.sender_agent_id}")
        elif msg.sender_type == SpaceSenderType.AUTOMATION.value:
            sender_name = str((msg.payload or {}).get("automation_name") or "群自动任务")
        else:
            sender_name = "系统通知"
        withdrawn = msg.withdrawn_at is not None
        raw_mentions = [
            SpaceMentionItemOut.model_validate(item)
            for item in (msg.mentions or ())
            if isinstance(item, dict) and item.get("type") in ("user", "agent") and isinstance(item.get("id"), int)
        ]
        out.append(
            SpaceMessageOut(
                id=msg.id,
                space_id=msg.space_id,
                seq=int(msg.seq),
                sender_type=SpaceSenderType(msg.sender_type),
                sender_user_id=msg.sender_user_id,
                sender_agent_id=msg.sender_agent_id,
                sender_name=sender_name,
                visibility=SpaceVisibility(msg.visibility),
                visible_to_user_id=msg.visible_to_user_id,
                content="" if withdrawn else msg.content,
                mentions=[] if withdrawn else raw_mentions,
                artifact_ids=[] if withdrawn else list(msg.artifact_ids or ()),
                reply_to_seq=msg.reply_to_seq,
                thread_id=msg.thread_id,
                run_id=msg.run_id,
                automation_id=msg.automation_id,
                automation_dispatch_id=msg.automation_dispatch_id,
                payload=None if withdrawn else msg.payload,
                withdrawn=withdrawn,
                created_at=msg.create_time,
            )
        )
    return out


async def list_space_messages(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    before_seq: int | None = None,
    after_seq: int | None = None,
    limit: int = 50,
) -> SpaceMessagesPageOut:
    """按 seq 游标分页读取空间消息（自动过滤不属于当前用户的 private_to_trigger 消息）。"""
    await get_active_space_and_member(db, space_id, actor_id)
    conds = [
        CollabMessage.space_id == space_id,
        CollabMessage.is_deleted == 0,
        or_(
            CollabMessage.visibility == SpaceVisibility.SPACE_PUBLIC.value,
            CollabMessage.visible_to_user_id == actor_id,
        ),
    ]
    if after_seq is not None:
        conds.append(CollabMessage.seq > after_seq)
        rows = list((await db.scalars(select(CollabMessage).where(*conds).order_by(CollabMessage.seq.asc()).limit(limit + 1))).all())
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_cursor = int(page_rows[-1].seq) if has_more and page_rows else None
    else:
        if before_seq is not None:
            conds.append(CollabMessage.seq < before_seq)
        rows = list((await db.scalars(select(CollabMessage).where(*conds).order_by(CollabMessage.seq.desc()).limit(limit + 1))).all())
        has_more = len(rows) > limit
        page_rows = list(reversed(rows[:limit]))
        next_cursor = int(page_rows[0].seq) if has_more and page_rows else None
    return SpaceMessagesPageOut(
        items=await serialize_space_messages(db, page_rows),
        has_more=has_more,
        next_cursor=next_cursor,
    )


async def _resolve_space_agent_model(
    db: AsyncSession,
    space: CollabSpace,
    agent: AgentConfig,
) -> ModelCatalog:
    for cand_id in (agent.default_model_id, space.default_model_id):
        if cand_id is not None:
            model = await db.get(ModelCatalog, cand_id)
            provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
            issue = check_model_eligibility(
                model,
                provider,
                max_output_tokens=agent.max_output_tokens,
                thinking_mode=agent.thinking_mode,
                requires_tools=False,
            )
            if issue is None and model is not None:
                return model
    resolved = await resolve_default_model(db, ModelDefaultSlot.CHAT)
    if resolved is not None:
        return resolved[0]
    raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=f"智能体「{agent.name}」暂无可用推理模型")


async def _serialize_space_runs(
    db: AsyncSession,
    space_id: str,
    runs: Sequence[AgentRun],
    actor_id: int,
) -> list[SpaceRunSummaryOut]:
    if not runs:
        return []
    run_ids = [r.id for r in runs]
    agent_ids = sorted({r.agent_id for r in runs if r.agent_id is not None})
    user_ids = sorted({uid for r in runs for uid in (r.triggered_by_user_id or r.owner_id, r.credential_actor_id) if uid is not None})
    agent_names: dict[int, str] = {}
    agent_is_leader: dict[int, bool] = {}
    if agent_ids:
        for aid, name, is_def in (
            await db.execute(select(AgentConfig.id, AgentConfig.name, AgentConfig.is_system_default).where(AgentConfig.id.in_(agent_ids)))
        ).all():
            agent_names[int(aid)] = name
            agent_is_leader[int(aid)] = bool(is_def)
    user_names: dict[int, str] = {}
    if user_ids:
        for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all():
            user_names[int(uid)] = (nick or uname or f"用户#{uid}").strip()
    space_agents = {
        sa.agent_id: sa
        for sa in (await db.scalars(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.is_deleted == 0))).all()
    }
    pending_interrupts: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
        )
    ).all():
        pending_interrupts.setdefault(str(rid), (str(iid), str(kind)))
    file_counts = {
        str(rid): int(cnt)
        for rid, cnt in (
            await db.execute(
                select(CollabFile.run_id, func.count(CollabFile.id))
                .where(
                    CollabFile.space_id == space_id,
                    CollabFile.run_id.in_(run_ids),
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                    or_(CollabFile.visibility == SpaceVisibility.SPACE_PUBLIC.value, CollabFile.visible_to_user_id == actor_id),
                )
                .group_by(CollabFile.run_id)
            )
        ).all()
        if rid is not None
    }

    items: list[SpaceRunSummaryOut] = []
    for run in runs:
        sa = space_agents.get(run.agent_id) if run.agent_id is not None else None
        cred_mode = SpaceCredentialMode(sa.credential_mode) if sa is not None else SpaceCredentialMode.TRIGGER_USER
        trigger_uid = run.triggered_by_user_id or run.owner_id
        trigger_name = user_names.get(trigger_uid, f"用户#{trigger_uid}")
        cred_uid = run.credential_actor_id or trigger_uid
        cred_name = user_names.get(cred_uid, f"用户#{cred_uid}")
        exec_identity = f"借用 {cred_name} 委托凭据执行" if cred_mode == SpaceCredentialMode.SHARED_DELEGATED else f"按发起人 {trigger_name} 权限执行"
        pend = pending_interrupts.get(run.id)
        access = await evaluate_space_run_access(db, run, actor_id)
        can_approve = bool(pend is not None and pend[1] != InterruptKind.DELEGATION.value and access.can_approve)
        is_leader = bool(agent_is_leader.get(run.agent_id, False)) if run.agent_id is not None else False
        items.append(
            SpaceRunSummaryOut(
                run_id=run.id,
                thread_id=run.thread_id,
                agent_id=run.agent_id,
                agent_name=(
                    SYSTEM_DEFAULT_AGENT_NAME
                    if is_leader
                    else (agent_names.get(run.agent_id, run.display_name or "智能体") if run.agent_id is not None else (run.display_name or "智能体"))
                ),
                is_space_leader=is_leader,
                triggered_by_user_id=trigger_uid,
                triggered_by_name=trigger_name,
                credential_mode=cred_mode,
                execution_identity=exec_identity,
                trigger_message_seq=run.trigger_message_seq,
                state=RunState(run.state),
                failure_code=run.failure_code,
                failure_message=(
                    describe_run_failure(run.failure_code)
                    if (run.failure_code or run.state in (RunState.FAILED, RunState.TIMED_OUT))
                    else None
                ),
                interrupt_kind=InterruptKind(pend[1]) if pend is not None else None,
                pending_interrupt_id=pend[0] if pend is not None else None,
                can_current_user_approve=can_approve,
                visibility=SpaceVisibility(run.space_visibility or SpaceVisibility.SPACE_PUBLIC.value),
                artifact_count=file_counts.get(run.id, 0),
                created_at=run.create_time,
                updated_at=run.update_time,
            )
        )
    return items


def _run_priority_key(item: SpaceRunSummaryOut) -> tuple[int, float]:
    if item.state == RunState.INTERRUPTED and item.interrupt_kind != InterruptKind.DELEGATION:
        rank = 0
    elif item.state in (RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED):
        rank = 1
    elif item.state in (RunState.FAILED, RunState.TIMED_OUT):
        rank = 2
    else:
        rank = 3
    return (rank, -item.created_at.timestamp())


async def list_space_runs(
    db: AsyncSession,
    space_id: str,
    actor_id: int,
    *,
    active_only: bool = False,
    agent_id: int | None = None,
    limit: int = 80,
) -> list[SpaceRunSummaryOut]:
    """空间任务总览：按「待确认 > 运行中 > 异常 > 已完成」排序，支持按 Agent 筛选并自动隔离他人 private_to_trigger 运行。"""
    await get_active_space_and_member(db, space_id, actor_id)
    conds = [
        AgentRun.space_id == space_id,
        AgentRun.parent_run_id.is_(None),
        AgentRun.is_deleted == 0,
        or_(
            AgentRun.space_visibility == SpaceVisibility.SPACE_PUBLIC.value,
            AgentRun.triggered_by_user_id == actor_id,
        ),
    ]
    if active_only:
        conds.append(AgentRun.state.not_in(TERMINAL_STATES))
    if agent_id is not None:
        is_leader_query = agent_id == 0 or bool(
            await db.scalar(select(AgentConfig.is_system_default).where(AgentConfig.id == agent_id))
        )
        if is_leader_query:
            conds.append(AgentRun.agent_id.in_(select(AgentConfig.id).where(AgentConfig.is_system_default.is_(True))))
        else:
            conds.append(AgentRun.agent_id == agent_id)
    rows = list((await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(limit))).all())
    items = await _serialize_space_runs(db, space_id, rows, actor_id)
    items.sort(key=_run_priority_key)
    return items


async def post_space_message(
    db: AsyncSession,
    space_id: str,
    actor: Admin,
    body: SpaceMessageCreateIn,
    *,
    idempotency_key: str,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
) -> SpaceMessageCreateOut:
    """发送群消息并按结构化 @ 列表并发唤醒多个 Agent（无 @ 时仅同步真人群聊，主群输入永不阻塞）。"""
    space, _member = await get_active_space_and_member(db, space_id, actor.id)
    if space.archived:
        raise CustomException(status_code=409, custom_code=10005, detail="协作空间已归档，无法发送消息")

    # 幂等重放检查
    existing_msgs = list(
        (
            await db.scalars(
                select(CollabMessage)
                .where(
                    CollabMessage.space_id == space_id,
                    CollabMessage.sender_type == SpaceSenderType.USER.value,
                    CollabMessage.sender_user_id == actor.id,
                    CollabMessage.is_deleted == 0,
                )
                .order_by(CollabMessage.seq.desc())
                .limit(20)
            )
        ).all()
    )
    for prev in existing_msgs:
        if isinstance(prev.payload, dict) and prev.payload.get("idempotency_key") == idempotency_key:
            prior_runs = list(
                (
                    await db.scalars(
                        select(AgentRun)
                        .where(AgentRun.space_id == space_id, AgentRun.trigger_message_seq == prev.seq, AgentRun.parent_run_id.is_(None))
                        .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                    )
                ).all()
            )
            return SpaceMessageCreateOut(
                message=(await serialize_space_messages(db, [prev]))[0],
                runs=await _serialize_space_runs(db, space_id, prior_runs, actor.id),
            )

    # 校验引用前置消息（若存在）
    replied_msg: CollabMessage | None = None
    if body.reply_to_seq is not None:
        replied_msg = await db.scalar(
            select(CollabMessage).where(
                CollabMessage.space_id == space_id,
                CollabMessage.seq == body.reply_to_seq,
                CollabMessage.is_deleted == 0,
                or_(
                    CollabMessage.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                    CollabMessage.visible_to_user_id == actor.id,
                ),
            )
        )
        if replied_msg is None:
            raise CustomException(status_code=404, custom_code=10002, detail="引用的群消息不存在")

    # 校验并读取引用的文件（支持本人新上传与本空间群文件）
    try:
        artifacts = await load_accessible_artifacts_by_ids(db, actor.id, body.artifact_ids)
    except ArtifactNotFoundError as exc:
        raise CustomException(status_code=404, custom_code=10002, detail=str(exc)) from None
    context_ids = set(body.context_artifact_ids)
    if context_ids - {a.id for a in artifacts}:
        raise CustomException(status_code=400, custom_code=10006, detail="context_artifact_ids 必须是 artifact_ids 的子集")

    has_private_input_file = False
    if artifacts:
        priv_hit = await db.scalar(
            select(CollabFile.id)
            .where(
                CollabFile.space_id == space_id,
                CollabFile.artifact_id.in_([a.id for a in artifacts]),
                CollabFile.visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value,
                CollabFile.removed_at.is_(None),
                CollabFile.is_deleted == 0,
            )
            .limit(1)
        )
        has_private_input_file = priv_hit is not None

    # 构造结构化 mentions（人 + 群内 Agent + 内置跟随发起人权限的 Leader Agent）
    effective_user_ids: list[int] = list(body.mention_user_ids)
    effective_agent_ids: list[int] = list(body.mention_agent_ids)
    actor_leader: AgentConfig | None = None

    async def _get_actor_leader() -> AgentConfig:
        nonlocal actor_leader
        if actor_leader is None:
            actor_leader = await ensure_user_default_agent(db, actor.id)
        return actor_leader

    if "@" in body.content:
        space_agent_rows = (
            await db.execute(
                select(CollabSpaceAgent.agent_id, AgentConfig.name)
                .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
                .where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.enabled.is_(True),
                    CollabSpaceAgent.is_deleted == 0,
                    AgentConfig.is_deleted == 0,
                    AgentConfig.enabled.is_(True),
                    AgentConfig.is_system_default.is_(False),
                )
            )
        ).all()
        for aid, aname in sorted(space_agent_rows, key=lambda item: len(str(item[1] or "")), reverse=True):
            token = f"@{str(aname or '').strip()}"
            if len(token) > 1 and token in body.content and int(aid) not in effective_agent_ids and len(effective_agent_ids) < 8:
                effective_agent_ids.append(int(aid))

        leader_candidate = await _get_actor_leader()
        leader_tokens = {f"@{SYSTEM_DEFAULT_AGENT_NAME}", f"@{leader_candidate.name.strip()}"}
        if any(tok and len(tok) > 1 and tok in body.content for tok in leader_tokens):
            if leader_candidate.id not in effective_agent_ids and len(effective_agent_ids) < 8:
                effective_agent_ids.append(leader_candidate.id)

        space_member_rows = (
            await db.execute(
                select(Admin.id, Admin.nickname, Admin.username)
                .join(CollabSpaceMember, CollabSpaceMember.user_id == Admin.id)
                .where(
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
        for uid, nick, uname in sorted(space_member_rows, key=lambda item: len(str(item[1] or item[2] or "")), reverse=True):
            display = (nick or uname or "").strip()
            if display and f"@{display}" in body.content and int(uid) not in effective_user_ids and len(effective_user_ids) < 50:
                effective_user_ids.append(int(uid))

    mentions: list[dict] = []
    if effective_user_ids:
        valid_members = (
            await db.execute(
                select(Admin.id, Admin.nickname, Admin.username)
                .join(CollabSpaceMember, CollabSpaceMember.user_id == Admin.id)
                .where(
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.user_id.in_(effective_user_ids),
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
        user_map = {int(uid): (nick or uname or f"用户#{uid}").strip() for uid, nick, uname in valid_members}
        for uid in effective_user_ids:
            if uid in user_map:
                mentions.append({"type": "user", "id": uid, "name": user_map[uid]})

    @dataclass(frozen=True)
    class _SpaceTargetSpec:
        credential_mode: str
        delegated_by_user_id: int | None
        access_tier: str
        workspace_mode: str
        is_space_leader: bool

    # 校验 @ 的群内 Agent 及凭据委托人有效态（任意 Leader Agent 引用均动态映射为发起人本人的 Leader Agent）
    targets: list[tuple[_SpaceTargetSpec, AgentConfig, ModelCatalog, set[str]]] = []
    if effective_agent_ids:
        mentioned_configs = {
            ag.id: ag
            for ag in (
                await db.scalars(
                    select(AgentConfig).where(AgentConfig.id.in_(effective_agent_ids), AgentConfig.is_deleted == 0)
                )
            ).all()
        }
        normalized_ids: list[int] = []
        leader_added = False
        for aid in effective_agent_ids:
            cfg = mentioned_configs.get(aid)
            if cfg is not None and cfg.is_system_default:
                if not leader_added:
                    mine = await _get_actor_leader()
                    normalized_ids.append(mine.id)
                    mentioned_configs[mine.id] = mine
                    leader_added = True
            elif aid not in normalized_ids:
                normalized_ids.append(aid)

        rows = (
            await db.execute(
                select(CollabSpaceAgent, AgentConfig)
                .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
                .where(
                    CollabSpaceAgent.space_id == space_id,
                    CollabSpaceAgent.agent_id.in_(normalized_ids),
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                    AgentConfig.is_deleted == 0,
                    AgentConfig.is_system_default.is_(False),
                )
            )
        ).all()
        by_aid = {sa.agent_id: (sa, ag) for sa, ag in rows}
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
        for aid in normalized_ids:
            cfg = mentioned_configs.get(aid)
            if cfg is not None and cfg.is_system_default and cfg.owner_id == actor.id:
                ag = cfg
                spec = _SpaceTargetSpec(
                    credential_mode=SpaceCredentialMode.TRIGGER_USER.value,
                    delegated_by_user_id=None,
                    access_tier=SpaceAgentAccessTier.CONTROLLED_WRITE.value,
                    workspace_mode="isolated",
                    is_space_leader=True,
                )
            else:
                pair = by_aid.get(aid)
                if pair is None:
                    raise CustomException(status_code=404, custom_code=10002, detail=f"智能体 #{aid} 未加入当前协作空间")
                sa, ag = pair
                if not sa.enabled or not ag.enabled:
                    raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag.name}」在当前空间已停用")
                if sa.credential_mode == SpaceCredentialMode.SHARED_DELEGATED.value:
                    if sa.delegated_by_user_id is None or sa.delegated_by_user_id not in active_member_ids:
                        raise CustomException(status_code=409, custom_code=10005, detail=f"智能体「{ag.name}」的凭据委托人已离开空间，请重新授权")
                spec = _SpaceTargetSpec(
                    credential_mode=sa.credential_mode,
                    delegated_by_user_id=sa.delegated_by_user_id,
                    access_tier=sa.access_tier,
                    workspace_mode=sa.workspace_mode,
                    is_space_leader=False,
                )
            model = await _resolve_space_agent_model(db, space, ag)
            supports_vis = ModelCapability.VISION in effective_capabilities(model)
            agent_context_ids: set[str] = set()
            if artifacts and context_ids:
                image_count = 0
                for art in artifacts:
                    if art.id not in context_ids:
                        continue
                    if art.media_type in CONTEXT_MEDIA_TYPES:
                        agent_context_ids.add(art.id)
                    elif supports_vis and art.media_type in IMAGE_CONTEXT_MEDIA_TYPES and image_count < 2:
                        agent_context_ids.add(art.id)
                        image_count += 1
            if artifacts and agent_context_ids:
                try:
                    await check_context_files(
                        artifacts,
                        agent_context_ids,
                        supports_vision=supports_vis,
                        settings=artifact_settings,
                    )
                except ArtifactConflictError as exc:
                    raise CustomException(status_code=409, custom_code=10005, detail=str(exc)) from None
                except ArtifactTooLargeError as exc:
                    raise CustomException(status_code=413, custom_code=10005, detail=str(exc)) from None
                except ArtifactError as exc:
                    raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
            mentions.append({"type": "agent", "id": ag.id, "name": SYSTEM_DEFAULT_AGENT_NAME if spec.is_space_leader else ag.name})
            targets.append((spec, ag, model, agent_context_ids))

    msg_seq = await allocate_space_seq(db, space_id, 1)
    user_msg = CollabMessage(
        id=str(uuid4()),
        space_id=space_id,
        seq=msg_seq,
        sender_type=SpaceSenderType.USER.value,
        sender_user_id=actor.id,
        visibility=SpaceVisibility.SPACE_PUBLIC.value,
        content=body.content,
        mentions=mentions,
        artifact_ids=[a.id for a in artifacts],
        reply_to_seq=body.reply_to_seq,
        payload={"idempotency_key": idempotency_key},
        is_deleted=0,
        status=1,
    )
    db.add(user_msg)
    await db.flush()

    for art in artifacts:
        await archive_artifact_to_space(
            db,
            space_id=space_id,
            artifact_id=art.id,
            filename=art.filename,
            media_type=art.media_type,
            byte_size=int(art.byte_size),
            source_type=SpaceFileSource.USER_UPLOAD,
            visibility=SpaceVisibility.SPACE_PUBLIC,
            producer_user_id=actor.id,
            message_seq=msg_seq,
        )

    replied_agent_is_leader = False
    if replied_msg is not None and replied_msg.sender_type == SpaceSenderType.AGENT.value and replied_msg.sender_agent_id is not None:
        replied_agent_is_leader = bool(
            await db.scalar(select(AgentConfig.is_system_default).where(AgentConfig.id == replied_msg.sender_agent_id))
        )

    spawned_runs: list[AgentRun] = []
    active_run_settings = run_settings or RunRuntimeSettings()
    primary_threads = await resolve_primary_space_agent_threads_map(db, space_id, [ag.id for _sa, ag, _m, _cids in targets])
    for sa, ag, model, agent_context_ids in targets:
        # 公开协作默认归入 (space_id, agent_id) 常驻主线程并支持忙时 FIFO 排队串行执行；私密执行则严格隔离为独立私密线程
        replied_same_agent = bool(
            replied_msg is not None
            and replied_msg.sender_type == SpaceSenderType.AGENT.value
            and (
                replied_msg.sender_agent_id == ag.id
                or (sa.is_space_leader and replied_agent_is_leader)
            )
        )
        inherited_private = bool(
            replied_same_agent
            and replied_msg is not None
            and replied_msg.visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value
        )
        initial_vis = (
            SpaceVisibility.PRIVATE_TO_TRIGGER.value
            if (inherited_private or (sa.credential_mode == SpaceCredentialMode.TRIGGER_USER.value and has_private_input_file))
            else SpaceVisibility.SPACE_PUBLIC.value
        )
        if initial_vis == SpaceVisibility.SPACE_PUBLIC.value:
            task_thread_id: str | None = primary_threads[ag.id]
            use_thread_queue = True
        else:
            task_thread_id = None
            use_thread_queue = False
            if (
                replied_msg is not None
                and replied_same_agent
                and replied_msg.thread_id
                and replied_msg.visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value
                and replied_msg.visible_to_user_id == actor.id
            ):
                busy = await db.scalar(select(AgentRun.id).where(AgentRun.thread_id == replied_msg.thread_id, AgentRun.state.not_in(TERMINAL_STATES)).limit(1))
                if busy is None:
                    task_thread_id = replied_msg.thread_id

        cred_actor_id = sa.delegated_by_user_id if sa.credential_mode == SpaceCredentialMode.SHARED_DELEGATED.value else actor.id
        assert cred_actor_id is not None
        frozen_prompt = (
            render_agent_prompt(
                ag.system_prompt or "",
                agent_name=ag.name,
                user_name=(actor.nickname or actor.username),
                enabled_variables=ag.prompt_variables,
            )
            if ag.prompt_variables
            else (ag.system_prompt or "")
        )
        run = await create_run(
            db,
            actor.id,
            agent_id=ag.id,
            model_id=model.id,
            thread_id=task_thread_id,
            display_name=ag.name[:128],
            agent_config_version=ag.version,
            agent_system_prompt=frozen_prompt,
            agent_temperature=ag.temperature,
            agent_max_output_tokens=ag.max_output_tokens,
            agent_thinking_mode=ag.thinking_mode,
            agent_builtin_capabilities=list(ag.builtin_capabilities or ()),
            workspace_mode=("readonly" if sa.workspace_mode == "readonly" else "isolated"),
            request_key=f"space:{space_id}:{idempotency_key}:{ag.id}"[:128],
            input_text=body.content,
            model_timeout_seconds=ag.model_timeout_seconds,
            tool_timeout_seconds=ag.tool_timeout_seconds,
            require_mcp_approval=body.require_mcp_approval,
            space_id=space_id,
            triggered_by_user_id=actor.id,
            credential_actor_id=cred_actor_id,
            trigger_message_seq=msg_seq,
            space_visibility=initial_vis,
            allow_thread_queue=use_thread_queue,
            run_settings=active_run_settings,
        )
        await snapshot_run_skills(db, run.id, ag.id, actor.id, extra_skill_ids=body.skill_ids, agent_owner_id=ag.owner_id)
        await snapshot_run_tools(
            db,
            run.id,
            ag.id,
            cred_actor_id,
            settings=mcp_settings,
            read_only_only=(sa.access_tier == SpaceAgentAccessTier.READ_ONLY.value),
        )
        if (
            not sa.is_space_leader
            and sa.credential_mode == SpaceCredentialMode.TRIGGER_USER.value
            and run.space_visibility != SpaceVisibility.PRIVATE_TO_TRIGGER.value
            and await has_non_public_shared_run_mcp_connection(db, run.id)
        ):
            run.space_visibility = SpaceVisibility.PRIVATE_TO_TRIGGER.value
            # 涉及个人非公开凭据时剥离出全群共享主线程，避免私密工具返回写入公共检查点
            isolated_tid = str(uuid4())
            run.thread_id = isolated_tid
            run.active_thread_id = isolated_tid
        if artifacts:
            await save_run_attachments(db, run.id, artifacts, agent_context_ids)
        spawned_runs.append(run)

    await db.commit()
    await publish_space_event(space_id, "message.created", seq=msg_seq, redis_enabled=redis_enabled)
    if spawned_runs:
        await notify_worker_wakeup("space_run_created", redis_enabled=redis_enabled)
        for run in spawned_runs:
            await publish_space_event(
                space_id,
                "run.state",
                payload={"run_id": run.id, "state": run.state, "agent_id": run.agent_id, "trigger_message_seq": msg_seq},
                visibility=run.space_visibility,
                visible_to_user_id=(actor.id if run.space_visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value else None),
                redis_enabled=redis_enabled,
            )

    return SpaceMessageCreateOut(
        message=(await serialize_space_messages(db, [user_msg]))[0],
        runs=await _serialize_space_runs(db, space_id, spawned_runs, actor.id),
    )


async def withdraw_space_message(
    db: AsyncSession,
    space_id: str,
    message_id: str,
    actor_id: int,
    *,
    redis_enabled: bool = False,
) -> SpaceMessageOut:
    """撤回群消息（仅发送人本人或空间 owner/admin 可操作）。"""
    _space, member = await get_active_space_and_member(db, space_id, actor_id)
    msg = await db.scalar(
        select(CollabMessage).where(
            CollabMessage.id == message_id,
            CollabMessage.space_id == space_id,
            CollabMessage.is_deleted == 0,
            or_(
                CollabMessage.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                CollabMessage.visible_to_user_id == actor_id,
            ),
        )
    )
    if msg is None:
        raise CustomException(status_code=404, custom_code=10002, detail="群消息不存在")
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    if not is_admin and msg.sender_user_id != actor_id:
        raise CustomException(status_code=403, custom_code=10003, detail="仅发送人或空间管理员可撤回该消息")
    if msg.withdrawn_at is None:
        msg.withdrawn_at = shanghai_now(naive=True)
        msg.withdrawn_by_user_id = actor_id
        await db.commit()
        await publish_space_event(
            space_id,
            "message.withdrawn",
            seq=int(msg.seq),
            payload={"message_id": msg.id},
            visibility=msg.visibility,
            visible_to_user_id=msg.visible_to_user_id,
            redis_enabled=redis_enabled,
        )
    return (await serialize_space_messages(db, [msg]))[0]


async def publish_space_message(
    db: AsyncSession,
    space_id: str,
    message_id: str,
    actor_id: int,
    body: SpaceMessagePublishIn,
    *,
    redis_enabled: bool = False,
) -> SpaceMessageOut:
    """发起人审阅 private_to_trigger 回复后一键公开至全群（可选同步公开同运行交付文件）。"""
    await get_active_space_and_member(db, space_id, actor_id)
    msg = await db.scalar(
        select(CollabMessage).where(
            CollabMessage.id == message_id,
            CollabMessage.space_id == space_id,
            CollabMessage.is_deleted == 0,
        )
    )
    if msg is None or (msg.visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value and msg.visible_to_user_id != actor_id):
        raise CustomException(status_code=404, custom_code=10002, detail="群消息不存在")

    changed = False
    if msg.visibility != SpaceVisibility.SPACE_PUBLIC.value:
        msg.visibility = SpaceVisibility.SPACE_PUBLIC.value
        msg.visible_to_user_id = None
        changed = True
    if body.include_files and msg.run_id:
        private_files = list(
            (
                await db.scalars(
                    select(CollabFile).where(
                        CollabFile.space_id == space_id,
                        CollabFile.run_id == msg.run_id,
                        CollabFile.visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value,
                        CollabFile.visible_to_user_id == actor_id,
                        CollabFile.removed_at.is_(None),
                        CollabFile.is_deleted == 0,
                    )
                )
            ).all()
        )
        for f in private_files:
            f.visibility = SpaceVisibility.SPACE_PUBLIC.value
            f.visible_to_user_id = None
            changed = True
    if changed:
        await db.commit()
        await publish_space_event(
            space_id,
            "message.published",
            seq=int(msg.seq),
            payload={"message_id": msg.id, "run_id": msg.run_id},
            redis_enabled=redis_enabled,
        )
        if body.include_files and msg.run_id:
            await publish_space_event(space_id, "file.updated", payload={"run_id": msg.run_id, "published": True}, redis_enabled=redis_enabled)
    return (await serialize_space_messages(db, [msg]))[0]
