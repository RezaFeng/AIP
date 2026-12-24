# -*- coding: utf-8 -*-
"""协作空间消息时间线、@ 唤醒、统一消息发布与受监督 Run 派发服务。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
from typing import Any, Protocol
from uuid import uuid4

from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import exists, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource, describe_run_failure
from app.core.enums.space import (
    SpaceApprovalPolicy,
    SpaceAutoRespondMode,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
    resolve_space_access_tier,
    resolve_space_approval_policy,
)
from app.core.registry import PluginRegistry
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunInterrupt
from app.models.space import CollabFile, CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.schemas.artifact import normalize_annotation_inputs, normalize_annotations_for_storage, summarize_artifact_annotations
from app.schemas.run import compute_run_elapsed_ms
import app.schemas.space as sc
from app.schemas.task_list import TaskListSnapshotOut
import app.services.agents.service as ag_svc
import app.services.artifacts.access as art_a
import app.services.artifacts.codecs as art_cd
import app.services.artifacts.context as art_ctx
import app.services.artifacts.store as art_s
from app.services.providers.availability import check_model_eligibility, effective_capabilities, resolve_default_model
from app.services.runtime.contracts import RunAccessDecision
from app.services.runtime.lifecycle import TERMINAL_STATES, pop_post_commit_signals
from app.services.runtime.streaming.bus import notify_worker_wakeup
import app.services.sessions.service as s_svc
import app.services.spaces.files as sp_f
import app.services.spaces.router as sp_r
import app.services.spaces.service as sp_s
import app.services.spaces.streaming as sp_st
from app.services.spaces.service import (
    SpaceLifecycleListener as SpaceLifecycleListener,
    notify_space_lifecycle as notify_space_lifecycle,
    register_space_lifecycle_listener as register_space_lifecycle_listener,
    unregister_space_lifecycle_listener as unregister_space_lifecycle_listener,
)


@dataclass(frozen=True, slots=True)
class SpaceMessageSourceRecord:
    id: str
    space_id: str
    seq: int
    sender_type: str
    sender_user_id: int | None
    content: str
    created_at: datetime | None


class SpaceMessageCreatedListener(Protocol):
    async def __call__(self, db: AsyncSession, *, tenant_id: int, space_id: str, message_id: str, seq: int, agent_id: int | None = None) -> None: ...


class SpaceMessageWithdrawnListener(Protocol):
    async def __call__(self, db: AsyncSession, *, tenant_id: int, space_id: str, message_id: str) -> None: ...


_CREATED_LISTENERS: PluginRegistry[str, SpaceMessageCreatedListener] = PluginRegistry("spaces.timeline.message_created_listeners")
_WITHDRAWN_LISTENERS: PluginRegistry[str, SpaceMessageWithdrawnListener] = PluginRegistry("spaces.timeline.message_withdrawn_listeners")


def register_space_message_created_listener(name: str, listener: SpaceMessageCreatedListener) -> None:
    _CREATED_LISTENERS.register(name, listener)


def unregister_space_message_created_listener(name: str) -> None:
    _CREATED_LISTENERS.unregister(name)


def register_space_message_withdrawn_listener(name: str, listener: SpaceMessageWithdrawnListener) -> None:
    _WITHDRAWN_LISTENERS.register(name, listener)


def unregister_space_message_withdrawn_listener(name: str) -> None:
    _WITHDRAWN_LISTENERS.unregister(name)


def _err(status: int, detail: str, *, code: int = 10005, error_code: str | None = None) -> CustomException:
    return CustomException(status_code=status, custom_code=code, error_code=error_code, detail=detail)


async def publish_space_agent_reply_message(
    db: AsyncSession,
    *,
    space_id: str,
    sender_type: SpaceSenderType,
    sender_agent_id: int | None,
    content: str,
    artifact_ids: Sequence[str] = (),
    reply_to_seq: int | None = None,
    session_id: str | None = None,
    thread_id: str | None = None,
    run_id: str | None = None,
    automation_id: str | None = None,
    automation_dispatch_id: str | None = None,
    payload: dict[str, Any] | None = None,
    message_at: datetime | None = None,
    extra_events: Sequence[tuple[str, dict[str, Any] | None]] = (),
) -> int:
    seq = await sp_s.allocate_space_seq(db, space_id, 1)
    db.add(
        CollabMessage(
            id=str(uuid4()),
            space_id=space_id,
            seq=seq,
            sender_type=sender_type.value,
            sender_agent_id=sender_agent_id,
            content=content,
            mentions=[],
            artifact_ids=list(artifact_ids),
            reply_to_seq=reply_to_seq,
            session_id=session_id,
            thread_id=thread_id,
            run_id=run_id,
            automation_id=automation_id,
            automation_dispatch_id=automation_dispatch_id,
            payload=payload,
            is_deleted=0,
            status=1,
        )
    )
    await db.flush()
    await sp_s.update_space_last_message_metadata(db, space_id, seq=seq, preview=content, message_at=message_at or shanghai_now(naive=True))
    for ev_type, ev_payload in extra_events:
        sp_st.queue_space_event(db, space_id, ev_type, seq=seq, payload=ev_payload)
    return seq


async def load_space_messages_by_ids(db: AsyncSession, message_ids: Sequence[str]) -> list[SpaceMessageSourceRecord]:
    if not (ids := list(dict.fromkeys(str(mid).strip() for mid in message_ids if str(mid).strip()))):
        return []
    rows = (
        await db.scalars(
            select(CollabMessage)
            .join(CollabSpace, CollabSpace.id == CollabMessage.space_id)
            .where(
                CollabMessage.id.in_(ids),
                CollabMessage.sender_type == SpaceSenderType.USER.value,
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
                CollabSpace.is_deleted == 0,
                CollabSpace.archived.is_(False),
            )
            .order_by(CollabMessage.seq.asc())
        )
    ).all()
    return [
        SpaceMessageSourceRecord(r.id, r.space_id, int(r.seq), r.sender_type, r.sender_user_id, r.content, r.create_time)
        for r in rows
        if r.content and r.content.strip()
    ]


def build_space_run_request_key(space_id: str, idempotency_key: str, target_key: str) -> str:
    return f"space:{hashlib.sha256(f'{space_id}:{idempotency_key}:{target_key}'.encode()).hexdigest()[:48]}:{target_key}"[:128]


def compute_space_run_access(
    space: CollabSpace,
    member: CollabSpaceMember,
    run: AgentRun,
    space_agent: CollabSpaceAgent | None,
    *,
    assistant_delegator_active: bool = True,
    agent_owner_id: int | None = None,
    active_member_ids: set[int] | frozenset[int] | None = None,
) -> RunAccessDecision:
    actor_id, trigger_uid = member.user_id, run.triggered_by_user_id or run.owner_id
    is_admin = member.role in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)
    if space_agent is not None:
        delegator_id, policy = (
            space_agent.delegated_by_user_id,
            resolve_space_approval_policy(space_agent.approval_policy, space_default_policy=space.default_approval_policy),
        )
    else:
        delegator_id = space.assistant_delegated_by_user_id if assistant_delegator_active else None
        policy = resolve_space_approval_policy(space.assistant_approval_policy, space_default_policy=space.default_approval_policy)
    can_cancel = actor_id == trigger_uid or is_admin or (delegator_id is not None and actor_id == delegator_id)
    if policy == SpaceApprovalPolicy.SPACE_ADMIN.value:
        can_approve, denial = is_admin, (None if is_admin else "该任务需要群主或管理员审批")
    elif policy == SpaceApprovalPolicy.AGENT_OWNER.value:
        owner_uid = (
            (agent_owner_id if agent_owner_id is not None else (space_agent.delegated_by_user_id if space_agent is not None else space.owner_id))
            if (getattr(run, "agent_id", None) is not None or space_agent is not None)
            else space.owner_id
        )
        if owner_uid is not None and (active_member_ids is None or owner_uid in active_member_ids):
            can_approve, denial = (actor_id == owner_uid), (None if actor_id == owner_uid else "该任务需要该 AI 员工所属人审批")
        else:
            can_approve, denial = is_admin, (None if is_admin else "该 AI 员工所属人不在当前群内，需由群主或管理员审批")
    elif active_member_ids is None or trigger_uid in active_member_ids:
        can_approve, denial = (actor_id == trigger_uid), (None if actor_id == trigger_uid else "该任务仅允许发起人本人审批")
    else:
        can_approve, denial = is_admin, (None if is_admin else "任务发起人不在当前群内，需由群主或管理员审批")
    return RunAccessDecision(can_read=True, can_steer=True, can_cancel=can_cancel, can_approve=can_approve, denial_reason=denial)


async def _active_member_ids(db: AsyncSession, space_id: str) -> set[int]:
    return {
        int(u)
        for u in (
            await db.scalars(
                select(CollabSpaceMember.user_id)
                .join(Admin, Admin.id == CollabSpaceMember.user_id)
                .where(
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                    Admin.is_deleted == 0,
                    Admin.status == 1,
                )
            )
        ).all()
    }


async def evaluate_space_run_access(db: AsyncSession, run: AgentRun, actor_id: int) -> RunAccessDecision:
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
    sa = (
        await db.scalar(
            select(CollabSpaceAgent).where(
                CollabSpaceAgent.space_id == run.space_id, CollabSpaceAgent.agent_id == run.agent_id, CollabSpaceAgent.is_deleted == 0
            )
        )
        if run.agent_id is not None
        else None
    )
    active_mids = await _active_member_ids(db, space.id)
    asst_ok = space.assistant_delegated_by_user_id in active_mids if space.assistant_delegated_by_user_id is not None else True
    owner_id = (
        (await db.scalar(select(AgentConfig.owner_id).where(AgentConfig.id == run.agent_id, AgentConfig.is_deleted == 0)))
        if run.agent_id is not None
        else space.owner_id
    )
    return compute_space_run_access(
        space,
        member,
        run,
        sa,
        assistant_delegator_active=asst_ok,
        agent_owner_id=int(owner_id) if owner_id is not None else None,
        active_member_ids=active_mids,
    )


async def serialize_space_messages(db: AsyncSession, rows: Sequence[CollabMessage]) -> list[sc.SpaceMessageOut]:
    if not rows:
        return []
    uids = sorted({m.sender_user_id for m in rows if m.sender_user_id is not None})
    aids = sorted({m.sender_agent_id for m in rows if m.sender_agent_id is not None})
    unames = (
        {
            int(u): (n or un or f"用户#{u}").strip()
            for u, n, un in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(uids)))).all()
        }
        if uids
        else {}
    )
    anames = {int(a): n for a, n in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(aids)))).all()} if aids else {}
    out: list[sc.SpaceMessageOut] = []
    for m in rows:
        sname = (
            unames.get(m.sender_user_id, f"用户#{m.sender_user_id}")
            if m.sender_type == SpaceSenderType.USER.value and m.sender_user_id is not None
            else (sp_s.SPACE_ASSISTANT_NAME if m.sender_agent_id is None else anames.get(m.sender_agent_id, f"智能体#{m.sender_agent_id}"))
            if m.sender_type == SpaceSenderType.AGENT.value
            else str((m.payload or {}).get("automation_name") or "群自动任务")
            if m.sender_type == SpaceSenderType.AUTOMATION.value
            else "系统通知"
        )
        wd = m.withdrawn_at is not None
        mentions = (
            []
            if wd
            else [
                sc.SpaceMentionItemOut(type="space_assistant", id=None, name=str(it.get("name") or sp_s.SPACE_ASSISTANT_NAME))
                if it.get("type") == "space_assistant"
                else sc.SpaceMentionItemOut.model_validate(it)
                for it in (m.mentions or ())
                if isinstance(it, dict) and (it.get("type") == "space_assistant" or (it.get("type") in ("user", "agent") and isinstance(it.get("id"), int)))
            ]
        )
        out.append(
            sc.SpaceMessageOut(
                id=m.id,
                space_id=m.space_id,
                seq=int(m.seq),
                sender_type=SpaceSenderType(m.sender_type),
                sender_user_id=m.sender_user_id,
                sender_agent_id=m.sender_agent_id,
                sender_name=sname,
                content="" if wd else m.content,
                annotations=[] if wd else list(m.annotations or ()),
                mentions=mentions,
                artifact_ids=[] if wd else list(m.artifact_ids or ()),
                reply_to_seq=m.reply_to_seq,
                session_id=m.session_id,
                thread_id=m.thread_id,
                run_id=m.run_id,
                automation_id=m.automation_id,
                automation_dispatch_id=m.automation_dispatch_id,
                payload=None if wd else m.payload,
                withdrawn=wd,
                created_at=m.create_time,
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
    around_seq: int | None = None,
    limit: int = 50,
) -> sc.SpaceMessagesPageOut:
    await sp_s.get_active_space_and_member(db, space_id, actor_id)
    base = [CollabMessage.space_id == space_id, CollabMessage.is_deleted == 0]
    if around_seq is not None:
        half, upper = max(1, limit // 2), max(1, limit - max(1, limit // 2))
        b_rows = list(
            reversed(
                (await db.scalars(select(CollabMessage).where(*base, CollabMessage.seq <= around_seq).order_by(CollabMessage.seq.desc()).limit(half + 1))).all()
            )
        )
        a_rows = list(
            (await db.scalars(select(CollabMessage).where(*base, CollabMessage.seq > around_seq).order_by(CollabMessage.seq.asc()).limit(upper + 1))).all()
        )
        page_rows = [*(b_rows[-half:] if len(b_rows) > half else b_rows), *a_rows[:upper]]
        has_more = len(b_rows) > half or len(a_rows) > upper
        next_cursor = int(page_rows[-1].seq) if (len(a_rows) > upper and page_rows) else (int(page_rows[0].seq) if (len(b_rows) > half and page_rows) else None)
    elif after_seq is not None:
        rows = list(
            (await db.scalars(select(CollabMessage).where(*base, CollabMessage.seq > after_seq).order_by(CollabMessage.seq.asc()).limit(limit + 1))).all()
        )
        has_more, page_rows = len(rows) > limit, rows[:limit]
        next_cursor = int(page_rows[-1].seq) if (has_more and page_rows) else None
    else:
        conds = [*base, *([CollabMessage.seq < before_seq] if before_seq is not None else [])]
        rows = list((await db.scalars(select(CollabMessage).where(*conds).order_by(CollabMessage.seq.desc()).limit(limit + 1))).all())
        has_more, page_rows = len(rows) > limit, list(reversed(rows[:limit]))
        next_cursor = int(page_rows[0].seq) if (has_more and page_rows) else None
    return sc.SpaceMessagesPageOut(items=await serialize_space_messages(db, page_rows), has_more=has_more, next_cursor=next_cursor)


async def resolve_space_model(db: AsyncSession, space: CollabSpace, *, agent: AgentConfig | None = None, model_id_override: int | None = None) -> ModelCatalog:
    if model_id_override is not None:
        return await ag_svc.require_available_text_model(
            db, model_id_override, agent.max_output_tokens if agent else None, thinking_mode=agent.thinking_mode if agent else ModelThinkingMode.AUTO
        )
    for cid in (agent.default_model_id, space.default_model_id) if agent is not None else (space.default_model_id,):
        if cid is not None:
            m = await db.get(ModelCatalog, cid)
            p = await db.get(ProviderConnection, m.provider_id) if m else None
            if (
                m is not None
                and check_model_eligibility(
                    m,
                    p,
                    max_output_tokens=agent.max_output_tokens if agent else None,
                    thinking_mode=agent.thinking_mode if agent else None,
                    requires_tools=False,
                )
                is None
            ):
                return m
    if (res := await resolve_default_model(db, ModelDefaultSlot.CHAT)) is not None:
        return res[0]
    raise _err(409, f"{f'智能体「{agent.name}」' if agent is not None else f'「{sp_s.SPACE_ASSISTANT_NAME}」'}暂无可用推理模型", error_code="MODEL_UNAVAILABLE")


@dataclass(frozen=True, slots=True)
class SpaceExecutionTarget:
    agent_id: int | None
    agent: AgentConfig | None
    space_agent: CollabSpaceAgent | None
    display_name: str
    model: ModelCatalog


async def resolve_space_execution_target(
    db: AsyncSession, space: CollabSpace, target_agent_id: int | None, *, model_id_override: int | None = None, not_found_status: int = 404
) -> SpaceExecutionTarget:
    if target_agent_id is None:
        ag = await sp_s.ensure_space_assistant_agent(db, space)
        return SpaceExecutionTarget(
            None, ag, None, sp_s.SPACE_ASSISTANT_NAME, await resolve_space_model(db, space, agent=ag, model_id_override=model_id_override)
        )
    sa, ag = await sp_s.require_runnable_space_specialist(db, space.id, target_agent_id, not_found_status=not_found_status)
    return SpaceExecutionTarget(ag.id, ag, sa, ag.name, await resolve_space_model(db, space, agent=ag, model_id_override=model_id_override))


async def _serialize_space_runs(
    db: AsyncSession, space: CollabSpace, member: CollabSpaceMember, runs: Sequence[AgentRun], *, include_children: bool = False
) -> list[sc.SpaceRunSummaryOut]:
    if not runs:
        return []
    sid = space.id
    children = (
        list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(AgentRun.space_id == sid, AgentRun.parent_run_id.in_([r.id for r in runs if r.parent_run_id is None]), AgentRun.is_deleted == 0)
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
        )
        if include_children and any(r.parent_run_id is None for r in runs)
        else []
    )
    all_runs, all_ids = [*runs, *children], [r.id for r in (*runs, *children)]
    hf_ids = sorted({r.handoff_from_run_id for r in all_runs if r.handoff_from_run_id})
    hf_map = (
        {
            str(i): (int(a) if a is not None else None, d)
            for i, a, d in (await db.execute(select(AgentRun.id, AgentRun.agent_id, AgentRun.display_name).where(AgentRun.id.in_(hf_ids)))).all()
        }
        if hf_ids
        else {}
    )
    aids = sorted({*(r.agent_id for r in all_runs if r.agent_id is not None), *(a for a, _d in hf_map.values() if a is not None)})
    uids = sorted({u for r in all_runs for u in (r.triggered_by_user_id or r.owner_id, r.credential_actor_id) if u is not None})
    ag_rows = (await db.execute(select(AgentConfig.id, AgentConfig.name, AgentConfig.owner_id).where(AgentConfig.id.in_(aids)))).all() if aids else []
    anames, aowners = {int(a): n for a, n, _o in ag_rows}, {int(a): int(o) for a, _n, o in ag_rows}
    unames = (
        {
            int(u): (n or un or f"用户#{u}").strip()
            for u, n, un in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(uids)))).all()
        }
        if uids
        else {}
    )
    sa_map = {
        sa.agent_id: sa for sa in (await db.scalars(select(CollabSpaceAgent).where(CollabSpaceAgent.space_id == sid, CollabSpaceAgent.is_deleted == 0))).all()
    }
    pend: dict[str, tuple[str, str]] = {}
    for rid, iid, kind in (
        await db.execute(
            select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
            .where(RunInterrupt.run_id.in_(all_ids), RunInterrupt.state == InterruptState.PENDING)
            .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
        )
    ).all():
        pend.setdefault(str(rid), (str(iid), str(kind)))
    raw_files = (
        await db.execute(
            select(CollabFile.run_id, CollabFile.artifact_id).where(
                CollabFile.space_id == sid, CollabFile.run_id.in_(all_ids), CollabFile.removed_at.is_(None), CollabFile.is_deleted == 0
            )
        )
    ).all()
    ready_f = await art_a.load_ready_artifact_ids_set(db, [str(a) for _r, a in raw_files if a])
    f_counts: dict[str, int] = {}
    for rid, aid in raw_files:
        if rid is not None and str(aid) in ready_f:
            f_counts[str(rid)] = f_counts.get(str(rid), 0) + 1
    active_mids = await _active_member_ids(db, sid)
    asst_ok = space.assistant_delegated_by_user_id in active_mids if space.assistant_delegated_by_user_id is not None else True

    def _item(run: AgentRun, kids: list[sc.SpaceRunSummaryOut]) -> sc.SpaceRunSummaryOut:
        is_sub, is_asst = run.parent_run_id is not None, (run.agent_id is None and run.parent_run_id is None)
        sa, t_uid = (sa_map.get(run.agent_id) if run.agent_id is not None else None), (run.triggered_by_user_id or run.owner_id)
        if is_asst:
            aname = sp_s.SPACE_ASSISTANT_NAME
            ident = (
                f"内置群助手（借用 {unames.get(run.credential_actor_id, f'用户#{run.credential_actor_id}')} 委托凭据）"
                if run.credential_actor_id is not None
                else "内置群助手（无个人凭据）"
            )
        elif run.agent_id is None:
            aname, ident = run.display_name or "临时子代理", "临时子代理（继承主控身份）"
        else:
            c_uid = run.credential_actor_id or (sa.delegated_by_user_id if sa else t_uid)
            aname, ident = anames.get(run.agent_id, run.display_name or "智能体"), f"借用 {unames.get(c_uid, f'用户#{c_uid}')} 委托凭据执行"
        p = pend.get(run.id)
        access = compute_space_run_access(
            space,
            member,
            run,
            sa,
            assistant_delegator_active=asst_ok,
            agent_owner_id=aowners.get(run.agent_id) if run.agent_id is not None else space.owner_id,
            active_member_ids=active_mids,
        )
        can_appr = bool(p is not None and p[1] != InterruptKind.DELEGATION.value and access.can_approve)
        src_pair = hf_map.get(run.handoff_from_run_id) if run.handoff_from_run_id else None
        hf_name = (sp_s.SPACE_ASSISTANT_NAME if src_pair[0] is None else anames.get(src_pair[0], src_pair[1] or f"智能体#{src_pair[0]}")) if src_pair else None
        return sc.SpaceRunSummaryOut(
            run_id=run.id,
            parent_run_id=run.parent_run_id,
            run_kind="subagent" if is_sub else "main",
            execution_mode=RunExecutionMode(run.execution_mode or RunExecutionMode.SYNC.value),
            handoff_from_run_id=run.handoff_from_run_id,
            handoff_from_agent_name=hf_name,
            handoff_reason=run.handoff_reason,
            session_id=run.session_id,
            thread_id=run.thread_id,
            agent_id=run.agent_id,
            agent_name=aname,
            is_space_assistant=is_asst,
            triggered_by_user_id=t_uid,
            triggered_by_name=unames.get(t_uid, f"用户#{t_uid}"),
            execution_identity=ident,
            trigger_message_seq=run.trigger_message_seq,
            state=RunState(run.state),
            version=int(run.version or 0),
            failure_code=run.failure_code,
            failure_message=describe_run_failure(run.failure_code) if (run.failure_code or run.state in (RunState.FAILED, RunState.TIMED_OUT)) else None,
            interrupt_kind=InterruptKind(p[1]) if p else None,
            pending_interrupt_id=p[0] if (p and (p[1] == InterruptKind.DELEGATION.value or can_appr)) else None,
            can_current_user_approve=can_appr,
            artifact_count=f_counts.get(run.id, 0),
            task_list=TaskListSnapshotOut.model_validate(run.task_list) if isinstance(run.task_list, dict) else None,
            children=kids,
            created_at=run.create_time,
            updated_at=run.update_time,
            started_at=run.started_at,
            finished_at=run.finished_at,
            elapsed_ms=compute_run_elapsed_ms(create_time=run.create_time, started_at=run.started_at, finished_at=run.finished_at),
        )

    by_parent: dict[str, list[sc.SpaceRunSummaryOut]] = {}
    for c in children:
        if c.parent_run_id is not None:
            by_parent.setdefault(c.parent_run_id, []).append(_item(c, []))
    return [_item(r, by_parent.get(r.id, [])) for r in runs]


def _run_priority_key(item: sc.SpaceRunSummaryOut) -> tuple[int, float]:
    def _attn(x: sc.SpaceRunSummaryOut) -> bool:
        return x.state == RunState.INTERRUPTED and x.interrupt_kind != InterruptKind.DELEGATION

    rank = (
        0
        if (_attn(item) or any(_attn(c) for c in item.children))
        else 1
        if item.state in (RunState.RUNNING, RunState.QUEUED, RunState.INTERRUPTED)
        else 2
        if item.state in (RunState.FAILED, RunState.TIMED_OUT)
        else 3
    )
    return (rank, -item.created_at.timestamp())


async def list_space_runs(
    db: AsyncSession, space_id: str, actor_id: int, *, active_only: bool = False, agent_id: int | None = None, limit: int = 80
) -> list[sc.SpaceRunSummaryOut]:
    space, member = await sp_s.get_active_space_and_member(db, space_id, actor_id)
    conds: list[Any] = [AgentRun.space_id == space_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0]
    if active_only:
        child = AgentRun.__table__.alias("active_space_child")
        conds.append(
            or_(
                AgentRun.state.not_in(TERMINAL_STATES),
                exists(select(child.c.id).where(child.c.parent_run_id == AgentRun.id, child.c.is_deleted == 0, child.c.state.not_in(TERMINAL_STATES))),
            )
        )
    if agent_id is not None:
        conds.append(AgentRun.agent_id.is_(None) if agent_id == 0 else AgentRun.agent_id == agent_id)
    rows = list((await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(limit))).all())
    items = await _serialize_space_runs(db, space, member, rows, include_children=True)
    items.sort(key=_run_priority_key)
    return items


async def stream_space_events(
    space_id: str, request: Request, actor: Admin, db: AsyncSession, *, after_seq: int = 0, last_event_id: str | None = None
) -> StreamingResponse:
    return await sp_st.build_space_event_stream(
        space_id,
        request,
        actor,
        db,
        after_seq=after_seq,
        last_event_id=last_event_id,
        serialize_messages_fn=serialize_space_messages,
        list_active_runs_fn=lambda s, sid, uid: list_space_runs(s, sid, uid, active_only=True),
    )


@dataclass(frozen=True, slots=True)
class _ResolvedTarget:
    target: SpaceExecutionTarget
    context_artifact_ids: set[str]
    agent_id = property(lambda s: s.target.agent_id)
    display_name = property(lambda s: s.target.display_name)
    model = property(lambda s: s.target.model)


async def launch_space_task_run(
    db: AsyncSession,
    space: CollabSpace,
    *,
    target: SpaceExecutionTarget,
    actor_id: int,
    actor_display_name: str,
    input_text: str,
    request_key: str,
    topic_session: s_svc.SpaceTopicSessionSummary,
    allow_thread_queue: bool = True,
    trigger_message_seq: int | None = None,
    trigger_source: str | None = None,
    handoff_from_run_id: str | None = None,
    handoff_reason: str | None = None,
    artifacts: Sequence[Any] = (),
    context_artifact_ids: set[str] | None = None,
    annotations: Sequence[dict[str, Any]] = (),
    extra_skill_ids: Sequence[int] = (),
    require_mcp_approval: bool = False,
    thinking_mode_override: ModelThinkingMode | str | None = None,
    display_name_override: str | None = None,
    automation_id: str | None = None,
    automation_approval_policy: str | None = None,
    delivery_target_session_id: str | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> AgentRun:
    is_ambient, is_asst = (trigger_source == RunTriggerSource.AMBIENT.value), (target.agent_id is None or target.space_agent is None)
    if is_asst:
        ag = target.agent or await sp_s.ensure_space_assistant_agent(db, space)
        asst_h = (
            await sp_s.evaluate_space_agent_health(db, space.id, None, space=space, assistant_agent=ag)
            if space.assistant_delegated_by_user_id is not None
            else None
        )
        cred_actor: int | None = (
            int(space.assistant_delegated_by_user_id)
            if (asst_h is not None and asst_h.delegator_active and space.assistant_delegated_by_user_id is not None)
            else None
        )
        raw_prompt, p_name, bind_agent = ((ag.system_prompt or "").strip() or sp_s.SPACE_ASSISTANT_SYSTEM_PROMPT), sp_s.SPACE_ASSISTANT_NAME, None
        builtins, ws_mode, tier_src, def_think = (
            list(sp_s.SPACE_ASSISTANT_BUILTIN_CAPABILITIES),
            "isolated",
            space.assistant_access_tier,
            (ag.thinking_mode or ModelThinkingMode.AUTO),
        )
    else:
        assert target.agent is not None and target.space_agent is not None
        sa, ag = target.space_agent, target.agent
        cred_actor, raw_prompt, p_name, bind_agent = int(sa.delegated_by_user_id), (ag.system_prompt or ""), ag.name, ag
        builtins, ws_mode, tier_src, def_think = (
            list(ag.builtin_capabilities or ()),
            ("readonly" if sa.workspace_mode == "readonly" else "isolated"),
            sa.access_tier,
            ag.thinking_mode,
        )
    prompt = (
        ag_svc.render_agent_prompt(raw_prompt, agent_name=p_name, user_name=actor_display_name, enabled_variables=ag.prompt_variables)
        if ag.prompt_variables
        else raw_prompt
    )
    thinking = ModelThinkingMode(thinking_mode_override).value if thinking_mode_override is not None else def_think
    access_tier = resolve_space_access_tier(
        tier_src, space_default_tier=space.default_access_tier, ambient_tier=space.ambient_access_tier, is_ambient=is_ambient
    )
    skill_actor = (cred_actor if cred_actor is not None else actor_id) if is_asst else cred_actor
    assert skill_actor is not None
    return await s_svc.spawn_supervised_run(
        db,
        actor_id=actor_id,
        model=target.model,
        input_text=input_text,
        request_key=request_key,
        agent=bind_agent,
        binding_agent=ag,
        binding_actor_id=skill_actor,
        binding_agent_owner_id=cred_actor if is_asst else ag.owner_id,
        session_id=topic_session.id,
        thread_id=topic_session.thread_id,
        display_name=display_name_override or target.display_name,
        trigger_source=trigger_source,
        allow_thread_queue=allow_thread_queue,
        require_mcp_approval=require_mcp_approval,
        agent_config_version=ag.version,
        agent_system_prompt=prompt,
        agent_temperature=ag.temperature,
        agent_max_output_tokens=ag.max_output_tokens,
        agent_thinking_mode=thinking,
        agent_builtin_capabilities=builtins,
        workspace_mode=ws_mode,
        model_timeout_seconds=ag.model_timeout_seconds,
        tool_timeout_seconds=ag.tool_timeout_seconds,
        handoff_from_run_id=handoff_from_run_id,
        handoff_reason=handoff_reason,
        automation_id=automation_id,
        automation_approval_policy=automation_approval_policy,
        space_id=space.id,
        triggered_by_user_id=actor_id,
        credential_actor_id=cred_actor,
        trigger_message_seq=trigger_message_seq,
        cancel_epoch=int(getattr(topic_session, "cancel_epoch", 0) or 0),
        delivery_target_session_id=delivery_target_session_id,
        run_settings=run_settings or RunRuntimeSettings(),
        mcp_settings=mcp_settings,
        access_tier=access_tier,
        extra_skill_ids=extra_skill_ids,
        extra_actor_id=actor_id,
        graceful_degrade=is_asst,
        public_shared_only=(is_asst and cred_actor is None),
        artifacts=artifacts,
        context_artifact_ids=context_artifact_ids,
        annotations=annotations,
        filter_vision=False,
    )


async def _select_participants(
    db: AsyncSession,
    space: CollabSpace,
    body: sc.SpaceMessageCreateIn,
    *,
    artifacts: Sequence[Any],
    context_ids: set[str],
    replied_msg: CollabMessage | None,
    artifact_settings: ArtifactStorageSettings | None,
) -> tuple[list[dict[str, Any]], list[int], list[_ResolvedTarget], bool]:
    sid, mentions, valid_uids, targets = space.id, [], [], []

    async def _ctx_for(model: ModelCatalog) -> set[str]:
        return await filter_and_check_context_files(artifacts, context_ids, ModelCapability.VISION in effective_capabilities(model), artifact_settings)

    if body.mention_user_ids:
        umap = {
            int(u): (n or un or f"用户#{u}").strip()
            for u, n, un in (
                await db.execute(
                    select(Admin.id, Admin.nickname, Admin.username)
                    .join(CollabSpaceMember, CollabSpaceMember.user_id == Admin.id)
                    .where(
                        CollabSpaceMember.space_id == sid,
                        CollabSpaceMember.user_id.in_(body.mention_user_ids),
                        CollabSpaceMember.removed_at.is_(None),
                        CollabSpaceMember.is_deleted == 0,
                    )
                )
            ).all()
        }
        for uid in body.mention_user_ids:
            if uid in umap:
                valid_uids.append(uid)
                mentions.append({"type": "user", "id": uid, "name": umap[uid]})
    if body.mention_space_assistant:
        t = await resolve_space_execution_target(db, space, None)
        mentions.append({"type": "space_assistant", "id": None, "name": sp_s.SPACE_ASSISTANT_NAME})
        targets.append(_ResolvedTarget(t, await _ctx_for(t.model)))
    if body.mention_agent_ids:
        by_aid = {sa.agent_id: (sa, ag) for sa, ag in await sp_s.load_runnable_space_specialists(db, sid, agent_ids=body.mention_agent_ids)}
        for aid in body.mention_agent_ids:
            if aid not in by_aid:
                h = await sp_s.evaluate_space_agent_health(db, sid, aid, space=space)
                st = 404 if (h.agent is None or h.space_agent is None) else 409
                raise _err(st, h.notice or f"智能体 #{aid} 不可用", code=10002 if st == 404 else 10005)
            sa, ag = by_aid[aid]
            model = await resolve_space_model(db, space, agent=ag)
            mentions.append({"type": "agent", "id": ag.id, "name": ag.name})
            targets.append(_ResolvedTarget(SpaceExecutionTarget(ag.id, ag, sa, ag.name, model), await _ctx_for(model)))
    suppress_ambient = False
    if (
        space.auto_respond_mode == SpaceAutoRespondMode.SMART_ASSIST.value
        and not targets
        and not valid_uids
        and replied_msg is not None
        and replied_msg.withdrawn_at is None
        and replied_msg.sender_type == SpaceSenderType.AGENT.value
    ):
        if replied_msg.sender_agent_id is None:
            t = await resolve_space_execution_target(db, space, None)
            targets.append(_ResolvedTarget(t, await _ctx_for(t.model)))
        elif (quoted := await sp_s.get_runnable_space_specialist(db, sid, int(replied_msg.sender_agent_id))) is None:
            suppress_ambient = True
        else:
            sa, ag = quoted
            model = await resolve_space_model(db, space, agent=ag)
            targets.append(_ResolvedTarget(SpaceExecutionTarget(ag.id, ag, sa, ag.name, model), await _ctx_for(model)))
    if body.session_id and len(targets) > 1:
        raise _err(400, "显式指定 session_id 时仅支持单目标唤醒", code=10006)
    return mentions, valid_uids, targets, suppress_ambient


async def post_space_message(
    db: AsyncSession,
    space_id: str,
    actor: Admin,
    body: sc.SpaceMessageCreateIn,
    *,
    idempotency_key: str,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> sc.SpaceMessageCreateOut:
    space, member = await sp_s.get_active_space_and_member(db, space_id, actor.id)
    if space.archived:
        raise _err(409, "协作空间已归档，无法发送消息")

    async def _replay() -> sc.SpaceMessageCreateOut | None:
        existing = await db.scalar(
            select(CollabMessage).where(
                CollabMessage.space_id == space_id,
                CollabMessage.sender_user_id == actor.id,
                CollabMessage.idempotency_key == idempotency_key,
                CollabMessage.is_deleted == 0,
            )
        )
        if existing is None:
            return None
        if existing.content != body.content or normalize_annotation_inputs(existing.annotations) != normalize_annotation_inputs(body.annotations):
            raise _err(409, "相同幂等键提交了不同的消息内容", error_code="IDEMPOTENCY_CONFLICT")
        runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.space_id == space_id, AgentRun.trigger_message_seq == existing.seq, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0
                    )
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
        )
        return sc.SpaceMessageCreateOut(message=(await serialize_space_messages(db, [existing]))[0], runs=await _serialize_space_runs(db, space, member, runs))

    if (replayed := await _replay()) is not None:
        return replayed
    replied = (
        await db.scalar(select(CollabMessage).where(CollabMessage.space_id == space_id, CollabMessage.seq == body.reply_to_seq, CollabMessage.is_deleted == 0))
        if body.reply_to_seq is not None
        else None
    )
    if body.reply_to_seq is not None and replied is None:
        raise _err(404, "引用的群消息不存在", code=10002)
    try:
        uploaded_artifacts = await art_a.load_accessible_artifacts_by_ids(db, actor.id, body.artifact_ids)
        annotated_artifacts = (
            await art_a.load_annotatable_artifacts(db, actor.id, [a.artifact_id for a in body.annotations], space_id=space_id) if body.annotations else []
        )
    except art_cd.ArtifactNotFoundError as exc:
        raise _err(404, str(exc), code=10002) from None
    norm_annotations = normalize_annotations_for_storage(body.annotations, {a.id: a for a in annotated_artifacts})
    summary_text = body.content.strip() or summarize_artifact_annotations(norm_annotations)
    artifacts, context_ids = art_ctx.merge_annotated_artifacts(
        uploaded_artifacts, set(body.context_artifact_ids), annotated_artifacts, settings=artifact_settings
    )
    mentions, valid_uids, targets, suppress_ambient = await _select_participants(
        db, space, body, artifacts=artifacts, context_ids=context_ids, replied_msg=replied, artifact_settings=artifact_settings
    )
    immediate, deferred = [], []
    for t in targets:
        if (
            det := await sp_r.try_plan_deterministic_space_target_session(
                db,
                space,
                target_agent_id=t.agent_id,
                target_name=t.display_name,
                message_content=summary_text,
                explicit_session_id=body.session_id,
                replied_msg=replied,
            )
        ) is not None:
            immediate.append((t, det))
        else:
            deferred.append(t)
    msg_seq, now = await sp_s.allocate_space_seq(db, space_id, 1), shanghai_now(naive=True)
    payload: dict[str, Any] = {
        **({"context_artifact_ids": sorted(context_ids)} if context_ids else {}),
        **({"suppress_ambient": True} if suppress_ambient else {}),
    }
    user_msg = CollabMessage(
        id=str(uuid4()),
        space_id=space_id,
        seq=msg_seq,
        sender_type=SpaceSenderType.USER.value,
        sender_user_id=actor.id,
        content=body.content,
        annotations=norm_annotations,
        mentions=mentions,
        artifact_ids=[a.id for a in uploaded_artifacts],
        reply_to_seq=body.reply_to_seq,
        idempotency_key=idempotency_key,
        payload=payload,
        is_deleted=0,
        status=1,
    )
    db.add(user_msg)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        if (replayed := await _replay()) is not None:
            return replayed
        raise
    await sp_s.update_space_last_message_metadata(db, space_id, seq=msg_seq, preview=summary_text, message_at=now)
    if valid_uids:
        await sp_s.update_member_last_mention_seq(db, space_id, valid_uids, msg_seq)
    for art in artifacts:
        await sp_f.archive_artifact_to_space(
            db,
            space_id=space_id,
            artifact_id=art.id,
            filename=art.filename,
            media_type=art.media_type,
            byte_size=int(art.byte_size),
            source_type=SpaceFileSource.USER_UPLOAD,
            producer_user_id=actor.id,
            message_seq=msg_seq,
            pin_retention=False,
            space_locked=True,
        )
    if artifacts:
        await art_s.pin_artifacts_retention_by_ids(db, [a.id for a in artifacts])
    actor_display, spawned = (actor.nickname or actor.username or f"用户#{actor.id}").strip(), []
    for t, plan in immediate:
        sess = plan.existing_session or await s_svc.create_space_topic_session(
            db, space_id=space_id, creator_id=actor.id, agent_id=t.agent_id, model_id=t.model.id, title=plan.topic_title
        )
        run = await launch_space_task_run(
            db,
            space,
            target=t.target,
            actor_id=actor.id,
            actor_display_name=actor_display,
            input_text=body.content,
            request_key=build_space_run_request_key(space_id, idempotency_key, "assistant" if t.agent_id is None else str(t.agent_id)),
            topic_session=sess,
            allow_thread_queue=plan.allow_thread_queue,
            trigger_message_seq=msg_seq,
            artifacts=artifacts,
            context_artifact_ids=t.context_artifact_ids,
            annotations=norm_annotations,
            extra_skill_ids=body.skill_ids,
            require_mcp_approval=body.require_mcp_approval,
            thinking_mode_override=body.thinking_mode,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
        )
        spawned.append(run)
        if len(targets) == 1:
            user_msg.session_id, user_msg.thread_id = sess.id, sess.thread_id
            user_msg.payload = {**(user_msg.payload or {}), "session_id": sess.id, "topic_title": sess.title}
        sp_st.queue_space_event(
            db,
            space_id,
            "run.state",
            payload={
                "run_id": run.id,
                "state": run.state,
                "agent_id": run.agent_id,
                "session_id": sess.id,
                "topic_title": sess.title,
                "trigger_message_seq": msg_seq,
            },
        )
    routing_enqueued = False
    if deferred:
        user_msg.routing_state, user_msg.routing_mode, user_msg.routing_due_at, user_msg.routing_attempts = (
            sp_r.SPACE_ROUTING_STATE_PENDING,
            sp_r.SPACE_ROUTING_MODE_EXPLICIT,
            now,
            0,
        )
        user_msg.routing_payload = {
            "actor_id": int(actor.id),
            "actor_display": actor_display,
            "idempotency_key": idempotency_key,
            "total_target_count": len(targets),
            "replied_seq": body.reply_to_seq,
            "extra_skill_ids": list(body.skill_ids or ()),
            "require_mcp_approval": bool(body.require_mcp_approval),
            "thinking_mode_override": body.thinking_mode.value if isinstance(body.thinking_mode, ModelThinkingMode) else body.thinking_mode,
            "targets": [{"agent_id": t.agent_id, "display_name": t.display_name, "context_artifact_ids": sorted(t.context_artifact_ids)} for t in deferred],
        }
        routing_enqueued = True
    elif not targets and not suppress_ambient and space.auto_respond_mode == SpaceAutoRespondMode.SMART_ASSIST.value:
        prev_type = await db.scalar(
            select(CollabMessage.sender_type)
            .where(CollabMessage.space_id == space_id, CollabMessage.seq < msg_seq, CollabMessage.withdrawn_at.is_(None), CollabMessage.is_deleted == 0)
            .order_by(CollabMessage.seq.desc())
            .limit(1)
        )
        if not sp_r.should_skip_ambient_prefilter(
            summary_text, valid_uids, has_artifacts=bool(artifacts), replied_sender_type=replied.sender_type if replied else None, prev_sender_type=prev_type
        ):
            await db.execute(
                update(CollabMessage)
                .where(
                    CollabMessage.space_id == space_id,
                    CollabMessage.routing_mode == sp_r.SPACE_ROUTING_MODE_AMBIENT,
                    CollabMessage.routing_state == sp_r.SPACE_ROUTING_STATE_PENDING,
                    CollabMessage.seq < msg_seq,
                    CollabMessage.is_deleted == 0,
                )
                .values(routing_state=sp_r.SPACE_ROUTING_STATE_SKIPPED, routing_lease_token=None, routing_lease_expires_at=None, update_time=now)
                .execution_options(synchronize_session=False)
            )
            user_msg.routing_state, user_msg.routing_mode, user_msg.routing_due_at = (
                sp_r.SPACE_ROUTING_STATE_PENDING,
                sp_r.SPACE_ROUTING_MODE_AMBIENT,
                now + timedelta(seconds=sp_r.AMBIENT_DEFAULT_DEBOUNCE_SECONDS),
            )
            user_msg.routing_attempts, user_msg.routing_payload = 0, {"actor_id": int(actor.id)}
            routing_enqueued = True
    for listener in _CREATED_LISTENERS.values():
        await listener(db, tenant_id=int(space.tenant_id), space_id=space_id, message_id=user_msg.id, seq=msg_seq, agent_id=None)
    signals = pop_post_commit_signals(db)
    sp_st.queue_space_event(db, space_id, "message.created", seq=msg_seq)
    await db.commit()
    for reason in {*(["space_run_created"] if spawned else []), *([sp_r.SPACE_ROUTING_WAKEUP_REASON] if routing_enqueued else []), *signals.wakeup_reasons}:
        await notify_worker_wakeup(reason)
    await sp_st.drain_space_events(db)
    return sc.SpaceMessageCreateOut(message=(await serialize_space_messages(db, [user_msg]))[0], runs=await _serialize_space_runs(db, space, member, spawned))


async def filter_and_check_context_files(
    artifacts: Sequence[Any], context_ids: set[str], supports_vision: bool, artifact_settings: ArtifactStorageSettings | None
) -> set[str]:
    agent_ctx: set[str] = set()
    if artifacts and context_ids:
        img_count = 0
        for art in artifacts:
            if art.id in context_ids:
                if art.media_type in art_cd.CONTEXT_MEDIA_TYPES:
                    agent_ctx.add(art.id)
                elif supports_vision and art.media_type in art_cd.IMAGE_CONTEXT_MEDIA_TYPES and img_count < 2:
                    agent_ctx.add(art.id)
                    img_count += 1
    if artifacts and agent_ctx:
        try:
            art_ctx.check_context_files(list(artifacts), agent_ctx, supports_vision=supports_vision, settings=artifact_settings)
        except art_cd.ArtifactConflictError as exc:
            raise _err(409, str(exc)) from None
        except art_cd.ArtifactTooLargeError as exc:
            raise _err(413, str(exc)) from None
        except art_cd.ArtifactError as exc:
            raise _err(400, str(exc), code=10006) from None
    return agent_ctx


async def withdraw_space_message(db: AsyncSession, space_id: str, message_id: str, actor_id: int) -> sc.SpaceMessageOut:
    _sp, member = await sp_s.get_active_space_and_member(db, space_id, actor_id)
    if (
        msg := await db.scalar(select(CollabMessage).where(CollabMessage.id == message_id, CollabMessage.space_id == space_id, CollabMessage.is_deleted == 0))
    ) is None:
        raise _err(404, "群消息不存在", code=10002)
    if member.role not in (SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value) and msg.sender_user_id != actor_id:
        raise _err(403, "仅发送人或空间管理员可撤回该消息", code=10003)
    if msg.withdrawn_at is None:
        msg.withdrawn_at, msg.withdrawn_by_user_id = shanghai_now(naive=True), actor_id
        if msg.routing_state in (sp_r.SPACE_ROUTING_STATE_PENDING, sp_r.SPACE_ROUTING_STATE_CLAIMED):
            msg.routing_state, msg.routing_lease_token, msg.routing_lease_expires_at = sp_r.SPACE_ROUTING_STATE_SKIPPED, None, None
        for listener in _WITHDRAWN_LISTENERS.values():
            await listener(db, tenant_id=int(msg.tenant_id), space_id=space_id, message_id=msg.id)
        signals = pop_post_commit_signals(db)
        sp_st.queue_space_event(db, space_id, "message.withdrawn", seq=int(msg.seq), payload={"message_id": msg.id})
        await db.commit()
        for reason in signals.wakeup_reasons:
            await notify_worker_wakeup(reason)
        await sp_st.drain_space_events(db)
    return (await serialize_space_messages(db, [msg]))[0]
