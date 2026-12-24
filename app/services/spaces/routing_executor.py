# -*- coding: utf-8 -*-
"""协作空间持久化路由作业执行器（统一 Phase-3 目标派发与租约原子收敛）。"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import timedelta
from typing import Any, Literal

from loguru import logger
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.run import RunState, RunTriggerSource
from app.core.enums.space import SpaceAutoRespondMode, SpaceSenderType
from app.core.settings import ArtifactStorageSettings, McpSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.db.session import AsyncSessionLocal
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.space import CollabMessage, CollabSpace
from app.schemas.artifact import summarize_artifact_annotations
from app.schemas.blackboard import HUMAN_WAIT_INTERRUPT_KINDS
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.providers.availability import effective_capabilities
from app.services.runtime.lifecycle import RunConflictError
from app.services.runtime.streaming.bus import notify_worker_wakeup
from app.services.sessions.service import SpaceTopicSessionSummary, create_space_topic_session, get_space_topic_session
from app.services.spaces.router import (
    SPACE_ROUTING_MAX_ATTEMPTS,
    SPACE_ROUTING_MODE_AMBIENT,
    SPACE_ROUTING_MODE_EXPLICIT,
    SPACE_ROUTING_RETRY_DELAY_SECONDS,
    SPACE_ROUTING_STATE_CLAIMED,
    SPACE_ROUTING_STATE_DONE,
    SPACE_ROUTING_STATE_PENDING,
    SPACE_ROUTING_STATE_SKIPPED,
    PlannedTopicRoute,
    SpaceRoutingClaim,
    SpaceRoutingTransientError,
    TopicRoutingPromptContext,
    derive_space_topic_title,
    invoke_ambient_routing_model,
    invoke_topic_routing_model,
    prepare_ambient_space_routing_context,
    prepare_space_target_session_routing,
    register_space_routing_executor,
    resolve_ambient_routing_decision,
)
from app.services.spaces.service import SPACE_ASSISTANT_NAME
from app.services.spaces.streaming import drain_space_events, queue_space_event
from app.services.spaces.timeline import filter_and_check_context_files, launch_space_task_run, resolve_space_execution_target


def _req_key(space_id: str, seq: int, target_aid: int | None) -> str:
    return f"space_route:{space_id}:{seq}:{'assistant' if target_aid is None else target_aid}"


async def _cas_settle(db: AsyncSession, claim: SpaceRoutingClaim, state: Literal["done", "skipped"]) -> bool:
    return (
        await db.execute(
            update(CollabMessage)
            .where(
                CollabMessage.id == claim.message_id,
                CollabMessage.routing_state == SPACE_ROUTING_STATE_CLAIMED,
                CollabMessage.routing_lease_token == claim.lease_token,
                CollabMessage.is_deleted == 0,
            )
            .values(routing_state=state, routing_lease_token=None, routing_lease_expires_at=None, update_time=shanghai_now(naive=True))
            .execution_options(synchronize_session=False)
        )
    ).rowcount == 1


async def _settle_tx(sessions: async_sessionmaker[AsyncSession], claim: SpaceRoutingClaim, state: Literal["done", "skipped"]) -> None:
    async with sessions.begin() as db:
        await _cas_settle(db, claim, state)


async def _requeue_tx(sessions: async_sessionmaker[AsyncSession], claim: SpaceRoutingClaim, delay: float, max_attempts: int) -> None:
    async with sessions.begin() as db:
        if claim.attempts >= max_attempts:
            await _cas_settle(db, claim, SPACE_ROUTING_STATE_SKIPPED)
            return
        now = shanghai_now(naive=True)
        await db.execute(
            update(CollabMessage)
            .where(
                CollabMessage.id == claim.message_id,
                CollabMessage.routing_state == SPACE_ROUTING_STATE_CLAIMED,
                CollabMessage.routing_lease_token == claim.lease_token,
                CollabMessage.is_deleted == 0,
            )
            .values(
                routing_state=SPACE_ROUTING_STATE_PENDING,
                routing_due_at=now + timedelta(seconds=delay),
                routing_lease_token=None,
                routing_lease_expires_at=None,
                update_time=now,
            )
            .execution_options(synchronize_session=False)
        )


async def _load_actor_display(db: AsyncSession, actor_id: int, cached: str = "") -> str:
    if cached.strip():
        return cached.strip()
    row = (await db.execute(select(Admin.nickname, Admin.username).where(Admin.id == actor_id))).first()
    return str(((row[0] or row[1]) if row is not None else None) or f"用户#{actor_id}").strip()


async def _load_msg_artifacts(db: AsyncSession, actor_id: int, msg: CollabMessage, worker_id: str) -> list[Any]:
    ann_ids = [str(a["artifact_id"]) for a in (msg.annotations or ()) if isinstance(a, dict) and a.get("artifact_id")]
    merged_ids = list(dict.fromkeys([*(msg.artifact_ids or ()), *ann_ids]))
    if not merged_ids:
        return []
    try:
        return list(await load_accessible_artifacts_by_ids(db, actor_id, merged_ids))
    except ArtifactNotFoundError as exc:
        logger.warning("协作空间路由忽略不可访问附件 worker_id={} space_id={} seq={}: {}", worker_id, msg.space_id, msg.seq, exc)
        return []


async def _commit_routed_target_dispatch(
    db: AsyncSession,
    *,
    worker_id: str,
    space: CollabSpace,
    msg: CollabMessage,
    actor_id: int,
    actor_display: str,
    target_aid: int | None,
    candidate_session_id: str | None,
    allow_queue_when_reusing: bool,
    topic_title: str,
    artifacts: Sequence[Any],
    context_artifact_ids: set[str],
    trigger_source: str | None = None,
    extra_skill_ids: Sequence[int] = (),
    require_mcp_approval: bool = False,
    thinking_mode_override: ModelThinkingMode | None = None,
    auto_sensed: bool = False,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[AgentRun | None, SpaceTopicSessionSummary | None, bool]:
    """统一显式与智能感知 Phase-3 目标派发：幂等去重 -> 会话复用/中断保护 -> launch_space_task_run -> SSE 事件。"""
    rk = _req_key(space.id, int(msg.seq), target_aid)
    if await db.scalar(select(AgentRun.id).where(AgentRun.owner_id == actor_id, AgentRun.request_key == rk, AgentRun.is_deleted == 0).limit(1)) is not None:
        return None, None, True
    try:
        async with db.begin_nested():
            exec_target = await resolve_space_execution_target(db, space, target_aid)
            sess: SpaceTopicSessionSummary | None = None
            allow_q = False
            if candidate_session_id:
                cand = await get_space_topic_session(db, space.id, candidate_session_id)
                if cand is not None and not cand.archived and cand.automation_id is None and cand.agent_id == target_aid:
                    hi = await db.scalar(
                        select(AgentRun.id)
                        .where(
                            AgentRun.space_id == space.id,
                            AgentRun.session_id == cand.id,
                            AgentRun.parent_run_id.is_(None),
                            AgentRun.state == RunState.INTERRUPTED,
                            or_(AgentRun.active_interrupt_kind.is_(None), AgentRun.active_interrupt_kind.in_(tuple(HUMAN_WAIT_INTERRUPT_KINDS))),
                            AgentRun.is_deleted == 0,
                        )
                        .limit(1)
                    )
                    if hi is None:
                        sess, allow_q = cand, allow_queue_when_reusing
            if sess is None:
                sess = await create_space_topic_session(
                    db, space_id=space.id, creator_id=actor_id, agent_id=target_aid, model_id=exec_target.model.id, title=topic_title
                )
                allow_q = False
            run = await launch_space_task_run(
                db,
                space,
                target=exec_target,
                actor_id=actor_id,
                actor_display_name=actor_display,
                input_text=msg.content,
                request_key=rk,
                topic_session=sess,
                allow_thread_queue=allow_q,
                trigger_message_seq=int(msg.seq),
                trigger_source=trigger_source,
                artifacts=artifacts,
                context_artifact_ids=context_artifact_ids,
                annotations=list(msg.annotations or ()),
                extra_skill_ids=extra_skill_ids,
                require_mcp_approval=require_mcp_approval,
                thinking_mode_override=thinking_mode_override,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
            )
    except (CustomException, RunConflictError, IntegrityError) as exc:
        logger.warning(
            "协作空间路由派发跳过 worker_id={} space_id={} seq={} agent_id={}: {}", worker_id, space.id, msg.seq, target_aid, getattr(exc, "detail", str(exc))
        )
        return None, None, False
    ev_payload: dict[str, Any] = {
        "run_id": run.id,
        "state": run.state,
        "agent_id": run.agent_id,
        "session_id": sess.id,
        "topic_title": sess.title,
        "trigger_message_seq": int(msg.seq),
    }
    if auto_sensed:
        ev_payload["auto_sensed"] = True
    queue_space_event(db, space.id, "run.state", payload=ev_payload)
    return run, sess, False


async def _load_claimed_msg_and_space(db: AsyncSession, claim: SpaceRoutingClaim) -> tuple[CollabMessage | None, CollabSpace | None]:
    msg = await db.scalar(
        select(CollabMessage).where(CollabMessage.id == claim.message_id, CollabMessage.is_deleted == 0).execution_options(populate_existing=True)
    )
    if msg is None or msg.routing_state != SPACE_ROUTING_STATE_CLAIMED or msg.routing_lease_token != claim.lease_token:
        return None, None
    space = await db.scalar(select(CollabSpace).where(CollabSpace.id == claim.space_id, CollabSpace.is_deleted == 0).execution_options(populate_existing=True))
    return msg, space


async def _execute_explicit(
    claim: SpaceRoutingClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession],
    mcp_settings: McpSettings | None,
    run_settings: RunRuntimeSettings | None,
) -> list[AgentRun]:
    payload = claim.routing_payload
    raw_targets = payload.get("targets")
    target_specs = [
        (
            int(i["agent_id"]) if isinstance(i.get("agent_id"), int) and not isinstance(i.get("agent_id"), bool) else None,
            str(i.get("display_name") or (SPACE_ASSISTANT_NAME if i.get("agent_id") is None else f"智能体#{i.get('agent_id')}")),
            {str(c) for c in (i.get("context_artifact_ids") or ()) if c},
        )
        for i in (raw_targets if isinstance(raw_targets, list) else ())
        if isinstance(i, dict)
    ]
    if not target_specs:
        await _settle_tx(sessions, claim, SPACE_ROUTING_STATE_SKIPPED)
        return []
    replied_seq = payload["replied_seq"] if isinstance(payload.get("replied_seq"), int) and not isinstance(payload.get("replied_seq"), bool) else None
    extra_skills = [int(s) for s in (payload.get("extra_skill_ids") or ()) if isinstance(s, int)]
    require_appr = bool(payload.get("require_mcp_approval", False))
    think_ov = ModelThinkingMode(payload["thinking_mode_override"]) if payload.get("thinking_mode_override") else None
    total_targets = int(payload.get("total_target_count") or len(target_specs))

    prepared: list[tuple[PlannedTopicRoute | None, TopicRoutingPromptContext | None]] = []
    async with sessions() as ro_db:
        msg, space = await _load_claimed_msg_and_space(ro_db, claim)
        if msg is None:
            return []
        if msg.withdrawn_at is not None or space is None or space.archived:
            await _settle_tx(sessions, claim, SPACE_ROUTING_STATE_SKIPPED)
            return []
        replied = (
            await ro_db.scalar(
                select(CollabMessage).where(CollabMessage.space_id == claim.space_id, CollabMessage.seq == replied_seq, CollabMessage.is_deleted == 0)
            )
            if replied_seq is not None
            else None
        )
        for aid, name, _cids in target_specs:
            prepared.append(
                await prepare_space_target_session_routing(
                    ro_db,
                    space,
                    target_agent_id=aid,
                    target_name=name,
                    message_content=msg.content.strip() or summarize_artifact_annotations(msg.annotations or ()),
                    replied_msg=replied,
                    before_seq=claim.seq,
                )
            )

    async def _plan(det: PlannedTopicRoute | None, ctx: TopicRoutingPromptContext | None, name: str) -> PlannedTopicRoute:
        if det is not None:
            return det
        return (
            PlannedTopicRoute(None, False, derive_space_topic_title("", name))
            if ctx is None
            else await invoke_topic_routing_model(ctx, raise_on_model_error=False)
        )

    plans = list(await asyncio.gather(*(_plan(d, c, n) for (d, c), (_a, n, _x) in zip(prepared, target_specs, strict=True))))
    spawned: list[AgentRun] = []
    async with sessions() as bg_db:
        msg, space = await _load_claimed_msg_and_space(bg_db, claim)
        if msg is None:
            await bg_db.rollback()
            return []
        if space is None or space.archived or msg.withdrawn_at is not None:
            await _cas_settle(bg_db, claim, SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []
        actor_id = (
            int(payload["actor_id"])
            if isinstance(payload.get("actor_id"), int) and not isinstance(payload.get("actor_id"), bool)
            else int(msg.sender_user_id or space.owner_id)
        )
        actor_display = await _load_actor_display(bg_db, actor_id, str(payload.get("actor_display") or ""))
        artifacts = await _load_msg_artifacts(bg_db, actor_id, msg, worker_id)
        first_sess: SpaceTopicSessionSummary | None = None
        already = False
        for (aid, _n, cids), plan in zip(target_specs, plans, strict=True):
            run, sess, dup = await _commit_routed_target_dispatch(
                bg_db,
                worker_id=worker_id,
                space=space,
                msg=msg,
                actor_id=actor_id,
                actor_display=actor_display,
                target_aid=aid,
                candidate_session_id=plan.existing_session.id if plan.existing_session else None,
                allow_queue_when_reusing=plan.allow_thread_queue,
                topic_title=plan.topic_title,
                artifacts=artifacts,
                context_artifact_ids=cids,
                extra_skill_ids=extra_skills,
                require_mcp_approval=require_appr,
                thinking_mode_override=think_ov,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
            )
            already = already or dup
            if run is not None:
                spawned.append(run)
                first_sess = first_sess or sess
        if spawned and total_targets == 1 and first_sess is not None:
            msg.session_id, msg.thread_id = first_sess.id, first_sess.thread_id
            msg.payload = {**(msg.payload or {}), "session_id": first_sess.id, "topic_title": first_sess.title}
        if not await _cas_settle(bg_db, claim, SPACE_ROUTING_STATE_DONE if (spawned or already) else SPACE_ROUTING_STATE_SKIPPED):
            await bg_db.rollback()
            return []
        await bg_db.commit()
        if spawned:
            await notify_worker_wakeup("space_run_created")
            await drain_space_events(bg_db)
    return spawned


async def _execute_ambient(
    claim: SpaceRoutingClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession],
    artifact_settings: ArtifactStorageSettings | None,
    mcp_settings: McpSettings | None,
    run_settings: RunRuntimeSettings | None,
    max_attempts: int,
    retry_delay_seconds: float,
) -> list[AgentRun]:
    async with sessions() as ro_db:
        msg, _sp = await _load_claimed_msg_and_space(ro_db, claim)
        if msg is None:
            return []
        if (
            await ro_db.scalar(
                select(AgentRun.id).where(AgentRun.space_id == claim.space_id, AgentRun.trigger_message_seq == claim.seq, AgentRun.is_deleted == 0).limit(1)
            )
            is not None
        ):
            await _settle_tx(sessions, claim, SPACE_ROUTING_STATE_DONE)
            return []
        prompt_ctx = await prepare_ambient_space_routing_context(ro_db, claim.space_id, claim.seq)
    if prompt_ctx is None:
        await _settle_tx(sessions, claim, SPACE_ROUTING_STATE_SKIPPED)
        return []
    try:
        decision = await invoke_ambient_routing_model(prompt_ctx, raise_on_model_error=True)
    except SpaceRoutingTransientError:
        await _requeue_tx(sessions, claim, retry_delay_seconds, max_attempts)
        return []
    if decision is None:
        await _settle_tx(sessions, claim, SPACE_ROUTING_STATE_SKIPPED)
        return []

    spawned: list[AgentRun] = []
    async with sessions() as bg_db:
        msg, space = await _load_claimed_msg_and_space(bg_db, claim)
        if msg is None:
            await bg_db.rollback()
            return []
        newer = await bg_db.scalar(
            select(CollabMessage.seq)
            .where(
                CollabMessage.space_id == claim.space_id,
                CollabMessage.sender_type == SpaceSenderType.USER.value,
                CollabMessage.seq > msg.seq,
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
            )
            .limit(1)
        )
        if (
            space is None
            or space.archived
            or space.auto_respond_mode != SpaceAutoRespondMode.SMART_ASSIST.value
            or msg.withdrawn_at is not None
            or (isinstance(msg.payload, dict) and msg.payload.get("suppress_ambient") is True)
            or newer is not None
        ):
            await _cas_settle(bg_db, claim, SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []
        if (
            await bg_db.scalar(
                select(AgentRun.id).where(AgentRun.space_id == space.id, AgentRun.trigger_message_seq == msg.seq, AgentRun.is_deleted == 0).limit(1)
            )
            is not None
        ):
            await _cas_settle(bg_db, claim, SPACE_ROUTING_STATE_DONE)
            await bg_db.commit()
            return []
        target = await resolve_ambient_routing_decision(bg_db, claim.space_id, msg, decision, runnable_agent_ids=prompt_ctx.runnable_agent_ids)
        target_aid = None if (target and target.kind == "space_assistant") else (target.agent_id if target else None)
        if target is None or (target.kind == "specialist" and (target_aid is None or target_aid <= 0)):
            await _cas_settle(bg_db, claim, SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []
        actor_id = int(msg.sender_user_id or space.owner_id)
        actor_display = await _load_actor_display(bg_db, actor_id)
        artifacts = await _load_msg_artifacts(bg_db, actor_id, msg, worker_id)
        raw_ctx = {
            str(a)
            for a in (
                (
                    msg.payload.get("context_artifact_ids")
                    if isinstance(msg.payload, dict) and msg.payload.get("context_artifact_ids")
                    else [a.id for a in artifacts]
                )
                or ()
            )
        }
        exec_target = await resolve_space_execution_target(bg_db, space, target_aid)
        ctx_ids = await filter_and_check_context_files(
            artifacts, raw_ctx, ModelCapability.VISION in effective_capabilities(exec_target.model), artifact_settings
        )
        run, sess, dup = await _commit_routed_target_dispatch(
            bg_db,
            worker_id=worker_id,
            space=space,
            msg=msg,
            actor_id=actor_id,
            actor_display=actor_display,
            target_aid=target_aid,
            candidate_session_id=target.session_id if target.session_action == "continue" else None,
            allow_queue_when_reusing=True,
            topic_title=derive_space_topic_title(
                target.topic_title or msg.content or summarize_artifact_annotations(msg.annotations or ()),
                SPACE_ASSISTANT_NAME,
            ),
            artifacts=artifacts,
            context_artifact_ids=ctx_ids,
            trigger_source=RunTriggerSource.AMBIENT.value,
            auto_sensed=True,
            mcp_settings=mcp_settings,
            run_settings=run_settings,
        )
        if run is not None and sess is not None:
            spawned.append(run)
            msg.payload = {**(msg.payload if isinstance(msg.payload, dict) else {}), "auto_sensed": True, "session_id": sess.id, "topic_title": sess.title}
            msg.session_id = msg.session_id or sess.id
        if not await _cas_settle(bg_db, claim, SPACE_ROUTING_STATE_DONE if (spawned or dup) else SPACE_ROUTING_STATE_SKIPPED):
            await bg_db.rollback()
            return []
        await bg_db.commit()
        if spawned:
            await notify_worker_wakeup("space_run_created")
            await drain_space_events(bg_db)
    return spawned


async def execute_space_routing_job(
    claim: SpaceRoutingClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    max_attempts: int = SPACE_ROUTING_MAX_ATTEMPTS,
    retry_delay_seconds: float = SPACE_ROUTING_RETRY_DELAY_SECONDS,
) -> list[AgentRun]:
    with tenant_scope(claim.tenant_id):
        if claim.routing_mode == SPACE_ROUTING_MODE_EXPLICIT:
            return await _execute_explicit(claim, worker_id, sessions=sessions, mcp_settings=mcp_settings, run_settings=run_settings)
        if claim.routing_mode == SPACE_ROUTING_MODE_AMBIENT:
            return await _execute_ambient(
                claim,
                worker_id,
                sessions=sessions,
                artifact_settings=artifact_settings,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                max_attempts=max_attempts,
                retry_delay_seconds=retry_delay_seconds,
            )
        await _settle_tx(sessions, claim, SPACE_ROUTING_STATE_SKIPPED)
        return []


def register_space_routing_plugins() -> None:
    register_space_routing_executor(execute_space_routing_job)
