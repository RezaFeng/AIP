# -*- coding: utf-8 -*-
"""协作空间持久化路由作业执行器（显式 @ 话题路由 + 智能感知环境路由；严格经由 timeline.launch_space_task_run 建 Run）。"""

from __future__ import annotations

import asyncio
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
from app.schemas.blackboard import HUMAN_WAIT_INTERRUPT_KINDS
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.providers.availability import effective_capabilities
from app.services.runtime.lifecycle import RunConflictError
from app.services.runtime.streaming.bus import notify_worker_wakeup
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    create_space_topic_session,
    get_space_topic_session,
)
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
from app.services.spaces.timeline import (
    filter_and_check_context_files,
    launch_space_task_run,
    resolve_space_execution_target,
)


def _build_durable_space_route_request_key(space_id: str, seq: int, target_key: str) -> str:
    """持久化空间路由任务的确定性幂等提交键，保证租约重领不重复建 Run。"""
    return f"space_route:{space_id}:{seq}:{target_key}"


async def _cas_settle_space_routing(
    db: AsyncSession,
    claim: SpaceRoutingClaim,
    *,
    final_state: Literal["done", "skipped"],
) -> bool:
    """按 lease_token 原子 CAS 终结已认领路由任务为 done 或 skipped，杜绝悬挂租约。"""
    res = await db.execute(
        update(CollabMessage)
        .where(
            CollabMessage.id == claim.message_id,
            CollabMessage.routing_state == SPACE_ROUTING_STATE_CLAIMED,
            CollabMessage.routing_lease_token == claim.lease_token,
            CollabMessage.is_deleted == 0,
        )
        .values(
            routing_state=final_state,
            routing_lease_token=None,
            routing_lease_expires_at=None,
            update_time=shanghai_now(naive=True),
        )
        .execution_options(synchronize_session=False)
    )
    return res.rowcount == 1


async def _cas_requeue_space_routing(
    db: AsyncSession,
    claim: SpaceRoutingClaim,
    *,
    retry_delay_seconds: float,
    max_attempts: int,
) -> bool:
    """仅对瞬时模型异常执行原子 CAS 回退 pending 延后重试；达最大重试次数直接跳过。"""
    if claim.attempts >= max_attempts:
        return await _cas_settle_space_routing(db, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
    now = shanghai_now(naive=True)
    res = await db.execute(
        update(CollabMessage)
        .where(
            CollabMessage.id == claim.message_id,
            CollabMessage.routing_state == SPACE_ROUTING_STATE_CLAIMED,
            CollabMessage.routing_lease_token == claim.lease_token,
            CollabMessage.is_deleted == 0,
        )
        .values(
            routing_state=SPACE_ROUTING_STATE_PENDING,
            routing_due_at=now + timedelta(seconds=retry_delay_seconds),
            routing_lease_token=None,
            routing_lease_expires_at=None,
            update_time=now,
        )
        .execution_options(synchronize_session=False)
    )
    return res.rowcount == 1


async def _settle_claim_in_new_tx(
    sessions: async_sessionmaker[AsyncSession],
    claim: SpaceRoutingClaim,
    *,
    final_state: Literal["done", "skipped"],
) -> bool:
    async with sessions.begin() as db:
        return await _cas_settle_space_routing(db, claim, final_state=final_state)


async def _requeue_claim_in_new_tx(
    sessions: async_sessionmaker[AsyncSession],
    claim: SpaceRoutingClaim,
    *,
    retry_delay_seconds: float,
    max_attempts: int,
) -> bool:
    async with sessions.begin() as db:
        return await _cas_requeue_space_routing(
            db,
            claim,
            retry_delay_seconds=retry_delay_seconds,
            max_attempts=max_attempts,
        )


async def _execute_explicit_space_routing_job(
    claim: SpaceRoutingClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession],
    artifact_settings: ArtifactStorageSettings | None,
    mcp_settings: McpSettings | None,
    run_settings: RunRuntimeSettings | None,
    redis_enabled: bool,
) -> list[AgentRun]:
    del artifact_settings
    payload = claim.routing_payload
    raw_targets = payload.get("targets")
    if not isinstance(raw_targets, list) or not raw_targets:
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
        return []

    target_specs: list[tuple[int | None, str, set[str]]] = []
    for item in raw_targets:
        if not isinstance(item, dict):
            continue
        raw_aid = item.get("agent_id")
        aid = int(raw_aid) if isinstance(raw_aid, int) and not isinstance(raw_aid, bool) else None
        display_name = str(item.get("display_name") or (SPACE_ASSISTANT_NAME if aid is None else f"智能体#{aid}"))
        ctx_ids = {str(cid) for cid in (item.get("context_artifact_ids") or ()) if cid}
        target_specs.append((aid, display_name, ctx_ids))
    if not target_specs:
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
        return []

    replied_seq_raw = payload.get("replied_seq")
    replied_seq = int(replied_seq_raw) if isinstance(replied_seq_raw, int) and not isinstance(replied_seq_raw, bool) else None
    extra_skill_ids = [int(sid) for sid in (payload.get("extra_skill_ids") or ()) if isinstance(sid, int)]
    require_mcp_approval = bool(payload.get("require_mcp_approval", False))
    raw_thinking = payload.get("thinking_mode_override")
    thinking_mode_override = ModelThinkingMode(raw_thinking) if raw_thinking else None
    total_target_count = int(payload.get("total_target_count") or len(target_specs))

    # Phase 1：短只读会话采集模型输入，锁外关闭连接后再调路由器
    prepared_items: list[tuple[PlannedTopicRoute | None, TopicRoutingPromptContext | None]] = []
    should_skip_before_llm = False
    async with sessions() as ro_db:
        ro_msg = await ro_db.scalar(
            select(CollabMessage).where(
                CollabMessage.id == claim.message_id,
                CollabMessage.is_deleted == 0,
            )
        )
        if ro_msg is None or ro_msg.routing_state != SPACE_ROUTING_STATE_CLAIMED or ro_msg.routing_lease_token != claim.lease_token:
            return []
        ro_space = await ro_db.scalar(
            select(CollabSpace).where(CollabSpace.id == claim.space_id, CollabSpace.is_deleted == 0)
        )
        if ro_msg.withdrawn_at is not None or ro_space is None or ro_space.archived:
            should_skip_before_llm = True
        else:
            ro_replied: CollabMessage | None = None
            if replied_seq is not None:
                ro_replied = await ro_db.scalar(
                    select(CollabMessage).where(
                        CollabMessage.space_id == claim.space_id,
                        CollabMessage.seq == replied_seq,
                        CollabMessage.is_deleted == 0,
                    )
                )
            for target_aid, target_name, _ctx_ids in target_specs:
                prepared_items.append(
                    await prepare_space_target_session_routing(
                        ro_db,
                        ro_space,
                        target_agent_id=target_aid,
                        target_name=target_name,
                        message_content=ro_msg.content,
                        explicit_session_id=None,
                        replied_msg=ro_replied,
                        before_seq=claim.seq,
                        redis_enabled=redis_enabled,
                    )
                )

    if should_skip_before_llm:
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
        return []

    # Phase 2：纯锁外并发调用话题路由模型（显式 @ 在模型不可用时降级为新话题，绝不静默丢弃用户显式点名）
    async def _resolve_plan(
        det: PlannedTopicRoute | None,
        ctx: TopicRoutingPromptContext | None,
        target_name: str,
    ) -> PlannedTopicRoute:
        if det is not None:
            return det
        if ctx is None:
            return PlannedTopicRoute(
                existing_session=None,
                allow_thread_queue=False,
                topic_title=derive_space_topic_title("", target_name),
            )
        return await invoke_topic_routing_model(ctx, raise_on_model_error=False)

    planned_routes = list(
        await asyncio.gather(
            *(
                _resolve_plan(det, ctx, target_name)
                for (det, ctx), (_aid, target_name, _cids) in zip(prepared_items, target_specs, strict=True)
            )
        )
    )

    # Phase 3：短事务 CAS 复核租约、消息未撤回、空间未归档，幂等建 Run 并原子 settle 租约
    spawned_runs: list[AgentRun] = []
    async with sessions() as bg_db:
        fresh_msg = await bg_db.scalar(
            select(CollabMessage)
            .where(CollabMessage.id == claim.message_id, CollabMessage.is_deleted == 0)
            .execution_options(populate_existing=True)
        )
        if fresh_msg is None or fresh_msg.routing_state != SPACE_ROUTING_STATE_CLAIMED or fresh_msg.routing_lease_token != claim.lease_token:
            await bg_db.rollback()
            return []

        fresh_space = await bg_db.scalar(
            select(CollabSpace)
            .where(CollabSpace.id == claim.space_id, CollabSpace.is_deleted == 0)
            .execution_options(populate_existing=True)
        )
        if fresh_space is None or fresh_space.archived or fresh_msg.withdrawn_at is not None:
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []

        actor_id_raw = payload.get("actor_id")
        actor_id = (
            int(actor_id_raw)
            if isinstance(actor_id_raw, int) and not isinstance(actor_id_raw, bool)
            else int(fresh_msg.sender_user_id or fresh_space.owner_id)
        )
        actor_display = str(payload.get("actor_display") or "").strip()
        if not actor_display:
            actor_row = (await bg_db.execute(select(Admin.nickname, Admin.username).where(Admin.id == actor_id))).first()
            actor_display = str(((actor_row[0] or actor_row[1]) if actor_row is not None else None) or f"用户#{actor_id}").strip()

        artifacts: list[Any] = []
        if fresh_msg.artifact_ids:
            try:
                artifacts = list(await load_accessible_artifacts_by_ids(bg_db, actor_id, list(fresh_msg.artifact_ids)))
            except ArtifactNotFoundError as exc:
                logger.warning(
                    "协作空间持久化显式路由忽略不可访问附件 worker_id={} space_id={} seq={}: {}",
                    worker_id,
                    claim.space_id,
                    claim.seq,
                    exc,
                )
                artifacts = []

        first_session: SpaceTopicSessionSummary | None = None
        already_dispatched = False
        for (target_aid, _target_name, target_ctx_ids), plan in zip(target_specs, planned_routes, strict=True):
            target_key = "assistant" if target_aid is None else str(target_aid)
            req_key = _build_durable_space_route_request_key(claim.space_id, claim.seq, target_key)
            existing_run_id = await bg_db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.owner_id == actor_id,
                    AgentRun.request_key == req_key,
                    AgentRun.is_deleted == 0,
                )
                .limit(1)
            )
            if existing_run_id is not None:
                already_dispatched = True
                continue
            try:
                async with bg_db.begin_nested():
                    exec_target = await resolve_space_execution_target(bg_db, fresh_space, target_aid)
                    topic_session: SpaceTopicSessionSummary | None = None
                    allow_queue = False
                    if plan.existing_session is not None:
                        cand = await get_space_topic_session(bg_db, claim.space_id, plan.existing_session.id)
                        if (
                            cand is not None
                            and not cand.archived
                            and cand.automation_id is None
                            and cand.agent_id == target_aid
                        ):
                            has_interrupted = await bg_db.scalar(
                                select(AgentRun.id)
                                .where(
                                    AgentRun.space_id == claim.space_id,
                                    AgentRun.session_id == cand.id,
                                    AgentRun.parent_run_id.is_(None),
                                    AgentRun.state == RunState.INTERRUPTED,
                                    or_(
                                        AgentRun.active_interrupt_kind.is_(None),
                                        AgentRun.active_interrupt_kind.in_(tuple(HUMAN_WAIT_INTERRUPT_KINDS)),
                                    ),
                                    AgentRun.is_deleted == 0,
                                )
                                .limit(1)
                            )
                            if has_interrupted is None:
                                topic_session = cand
                                allow_queue = plan.allow_thread_queue
                    if topic_session is None:
                        topic_session = await create_space_topic_session(
                            bg_db,
                            space_id=claim.space_id,
                            creator_id=actor_id,
                            agent_id=target_aid,
                            model_id=exec_target.model.id,
                            title=plan.topic_title,
                        )
                        allow_queue = False

                    run = await launch_space_task_run(
                        bg_db,
                        fresh_space,
                        target=exec_target,
                        actor_id=actor_id,
                        actor_display_name=actor_display,
                        input_text=fresh_msg.content,
                        request_key=req_key,
                        topic_session=topic_session,
                        allow_thread_queue=allow_queue,
                        trigger_message_seq=claim.seq,
                        artifacts=artifacts,
                        context_artifact_ids=target_ctx_ids,
                        extra_skill_ids=extra_skill_ids,
                        require_mcp_approval=require_mcp_approval,
                        thinking_mode_override=thinking_mode_override,
                        mcp_settings=mcp_settings,
                        run_settings=run_settings,
                    )
            except (CustomException, RunConflictError, IntegrityError) as exc:
                logger.warning(
                    "协作空间持久化显式派发跳过 worker_id={} space_id={} seq={} agent_id={}: {}",
                    worker_id,
                    claim.space_id,
                    claim.seq,
                    target_aid,
                    getattr(exc, "detail", str(exc)),
                )
                continue
            spawned_runs.append(run)
            if first_session is None:
                first_session = topic_session
            queue_space_event(
                bg_db,
                claim.space_id,
                "run.state",
                payload={
                    "run_id": run.id,
                    "state": run.state,
                    "agent_id": run.agent_id,
                    "session_id": topic_session.id,
                    "topic_title": topic_session.title,
                    "trigger_message_seq": claim.seq,
                },
                redis_enabled=redis_enabled,
            )

        if spawned_runs and total_target_count == 1 and first_session is not None:
            fresh_msg.session_id = first_session.id
            fresh_msg.thread_id = first_session.thread_id
            fresh_msg.payload = {
                **(fresh_msg.payload or {}),
                "session_id": first_session.id,
                "topic_title": first_session.title,
            }

        final_state: Literal["done", "skipped"] = (
            SPACE_ROUTING_STATE_DONE if (spawned_runs or already_dispatched) else SPACE_ROUTING_STATE_SKIPPED
        )
        settled = await _cas_settle_space_routing(bg_db, claim, final_state=final_state)
        if not settled:
            await bg_db.rollback()
            return []
        await bg_db.commit()
        if spawned_runs:
            await notify_worker_wakeup("space_run_created", redis_enabled=redis_enabled)
            await drain_space_events(bg_db, redis_enabled=redis_enabled)
    return spawned_runs


async def _execute_ambient_space_routing_job(
    claim: SpaceRoutingClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession],
    artifact_settings: ArtifactStorageSettings | None,
    mcp_settings: McpSettings | None,
    run_settings: RunRuntimeSettings | None,
    redis_enabled: bool,
    max_attempts: int,
    retry_delay_seconds: float,
) -> list[AgentRun]:
    # Phase 1：短只读会话采集黑板与上下文，不持锁调用模型
    prompt_ctx = None
    lease_lost = False
    already_dispatched = False
    async with sessions() as ro_db:
        ro_msg = await ro_db.scalar(
            select(CollabMessage).where(
                CollabMessage.id == claim.message_id,
                CollabMessage.is_deleted == 0,
            )
        )
        if ro_msg is None or ro_msg.routing_state != SPACE_ROUTING_STATE_CLAIMED or ro_msg.routing_lease_token != claim.lease_token:
            lease_lost = True
        else:
            existing_run_id = await ro_db.scalar(
                select(AgentRun.id)
                .where(
                    AgentRun.space_id == claim.space_id,
                    AgentRun.trigger_message_seq == claim.seq,
                    AgentRun.is_deleted == 0,
                )
                .limit(1)
            )
            if existing_run_id is not None:
                already_dispatched = True
            else:
                prompt_ctx = await prepare_ambient_space_routing_context(
                    ro_db,
                    claim.space_id,
                    claim.seq,
                    redis_enabled=redis_enabled,
                )

    if lease_lost:
        return []
    if already_dispatched:
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_DONE)
        return []
    if prompt_ctx is None:
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
        return []

    # Phase 2：锁外调用智能感知路由模型；仅瞬时模型异常回退 pending 延后 2s 重试
    try:
        decision = await invoke_ambient_routing_model(prompt_ctx, raise_on_model_error=True)
    except SpaceRoutingTransientError:
        await _requeue_claim_in_new_tx(
            sessions,
            claim,
            retry_delay_seconds=retry_delay_seconds,
            max_attempts=max_attempts,
        )
        return []

    if decision is None:
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
        return []

    # Phase 3：短事务 CAS 复核租约、Post-LLM TOCTOU 状态、幂等建 Run 并原子 settle 租约
    spawned: list[AgentRun] = []
    async with sessions() as bg_db:
        fresh_msg = await bg_db.scalar(
            select(CollabMessage)
            .where(CollabMessage.id == claim.message_id, CollabMessage.is_deleted == 0)
            .execution_options(populate_existing=True)
        )
        if fresh_msg is None or fresh_msg.routing_state != SPACE_ROUTING_STATE_CLAIMED or fresh_msg.routing_lease_token != claim.lease_token:
            await bg_db.rollback()
            return []

        fresh_space = await bg_db.scalar(
            select(CollabSpace)
            .where(CollabSpace.id == claim.space_id, CollabSpace.is_deleted == 0)
            .execution_options(populate_existing=True)
        )
        if (
            fresh_space is None
            or fresh_space.archived
            or fresh_space.auto_respond_mode != SpaceAutoRespondMode.SMART_ASSIST.value
            or fresh_msg.withdrawn_at is not None
            or (isinstance(fresh_msg.payload, dict) and fresh_msg.payload.get("suppress_ambient") is True)
        ):
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []

        newer_human_seq = await bg_db.scalar(
            select(CollabMessage.seq)
            .where(
                CollabMessage.space_id == fresh_space.id,
                CollabMessage.sender_type == SpaceSenderType.USER.value,
                CollabMessage.seq > fresh_msg.seq,
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
            )
            .limit(1)
        )
        if newer_human_seq is not None:
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []

        already_run = await bg_db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.space_id == fresh_space.id,
                AgentRun.trigger_message_seq == fresh_msg.seq,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        if already_run is not None:
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_DONE)
            await bg_db.commit()
            return []

        target_decision = await resolve_ambient_routing_decision(
            bg_db,
            claim.space_id,
            fresh_msg,
            decision,
            runnable_agent_ids=prompt_ctx.runnable_agent_ids,
        )
        if target_decision is None:
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []

        target_aid: int | None = None if target_decision.kind == "space_assistant" else target_decision.agent_id
        if target_decision.kind == "specialist" and (target_aid is None or target_aid <= 0):
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
            await bg_db.commit()
            return []

        actor_id = int(fresh_msg.sender_user_id or fresh_space.owner_id)
        target_key = "assistant" if target_aid is None else str(target_aid)
        req_key = _build_durable_space_route_request_key(fresh_space.id, int(fresh_msg.seq), target_key)
        existing_req_run = await bg_db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.owner_id == actor_id,
                AgentRun.request_key == req_key,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        if existing_req_run is not None:
            await _cas_settle_space_routing(bg_db, claim, final_state=SPACE_ROUTING_STATE_DONE)
            await bg_db.commit()
            return []

        actor_row = (await bg_db.execute(select(Admin.nickname, Admin.username).where(Admin.id == actor_id))).first()
        actor_name = ((actor_row[0] or actor_row[1]) if actor_row is not None else None) or f"用户#{actor_id}"

        artifacts: list[Any] = []
        if fresh_msg.artifact_ids:
            try:
                artifacts = list(await load_accessible_artifacts_by_ids(bg_db, actor_id, list(fresh_msg.artifact_ids)))
            except ArtifactNotFoundError as exc:
                logger.warning(
                    "协作空间持久化智能感知忽略不可访问附件 worker_id={} space_id={} seq={}: {}",
                    worker_id,
                    fresh_space.id,
                    fresh_msg.seq,
                    exc,
                )
                artifacts = []
        raw_ctx_source = (
            fresh_msg.payload.get("context_artifact_ids")
            if isinstance(fresh_msg.payload, dict) and fresh_msg.payload.get("context_artifact_ids")
            else fresh_msg.artifact_ids
        )
        raw_ctx_ids = {str(aid) for aid in (raw_ctx_source or ())}

        topic_sess: SpaceTopicSessionSummary | None = None
        try:
            async with bg_db.begin_nested():
                exec_target = await resolve_space_execution_target(bg_db, fresh_space, target_aid)
                target_ctx_ids = await filter_and_check_context_files(
                    artifacts,
                    raw_ctx_ids,
                    ModelCapability.VISION in effective_capabilities(exec_target.model),
                    artifact_settings,
                )
                allow_queue = False
                if target_decision.session_action == "continue" and target_decision.session_id:
                    cand = await get_space_topic_session(bg_db, fresh_space.id, target_decision.session_id)
                    if (
                        cand is not None
                        and not cand.archived
                        and cand.automation_id is None
                        and cand.agent_id == target_aid
                    ):
                        has_interrupted = await bg_db.scalar(
                            select(AgentRun.id)
                            .where(
                                AgentRun.space_id == fresh_space.id,
                                AgentRun.session_id == cand.id,
                                AgentRun.parent_run_id.is_(None),
                                AgentRun.state == RunState.INTERRUPTED,
                                or_(
                                    AgentRun.active_interrupt_kind.is_(None),
                                    AgentRun.active_interrupt_kind.in_(tuple(HUMAN_WAIT_INTERRUPT_KINDS)),
                                ),
                                AgentRun.is_deleted == 0,
                            )
                            .limit(1)
                        )
                        if has_interrupted is None:
                            topic_sess = cand
                            allow_queue = True
                if topic_sess is None:
                    title = derive_space_topic_title(target_decision.topic_title or fresh_msg.content, SPACE_ASSISTANT_NAME)
                    topic_sess = await create_space_topic_session(
                        bg_db,
                        space_id=fresh_space.id,
                        creator_id=actor_id,
                        agent_id=target_aid,
                        model_id=exec_target.model.id,
                        title=title,
                    )
                    allow_queue = False

                run = await launch_space_task_run(
                    bg_db,
                    fresh_space,
                    target=exec_target,
                    actor_id=actor_id,
                    actor_display_name=str(actor_name).strip(),
                    input_text=fresh_msg.content,
                    request_key=req_key,
                    topic_session=topic_sess,
                    allow_thread_queue=allow_queue,
                    trigger_message_seq=int(fresh_msg.seq),
                    trigger_source=RunTriggerSource.AMBIENT.value,
                    artifacts=artifacts,
                    context_artifact_ids=target_ctx_ids,
                    mcp_settings=mcp_settings,
                    run_settings=run_settings,
                )
                spawned.append(run)
                queue_space_event(
                    bg_db,
                    fresh_space.id,
                    "run.state",
                    payload={
                        "run_id": run.id,
                        "state": run.state,
                        "agent_id": run.agent_id,
                        "session_id": topic_sess.id,
                        "topic_title": topic_sess.title,
                        "trigger_message_seq": int(fresh_msg.seq),
                        "auto_sensed": True,
                    },
                    redis_enabled=redis_enabled,
                )
        except (CustomException, RunConflictError, IntegrityError) as exc:
            logger.warning(
                "协作空间持久化智能感知派发跳过 worker_id={} space_id={} seq={} agent_id={}: {}",
                worker_id,
                fresh_space.id,
                fresh_msg.seq,
                target_aid,
                getattr(exc, "detail", str(exc)),
            )
            spawned.clear()

        if spawned and topic_sess is not None:
            existing_payload = dict(fresh_msg.payload) if isinstance(fresh_msg.payload, dict) else {}
            existing_payload["auto_sensed"] = True
            existing_payload["session_id"] = topic_sess.id
            existing_payload["topic_title"] = topic_sess.title
            fresh_msg.payload = existing_payload
            if fresh_msg.session_id is None:
                fresh_msg.session_id = topic_sess.id

        final_state: Literal["done", "skipped"] = (
            SPACE_ROUTING_STATE_DONE if spawned else SPACE_ROUTING_STATE_SKIPPED
        )
        settled = await _cas_settle_space_routing(bg_db, claim, final_state=final_state)
        if not settled:
            await bg_db.rollback()
            return []
        await bg_db.commit()
        if spawned:
            await notify_worker_wakeup("space_run_created", redis_enabled=redis_enabled)
            await drain_space_events(bg_db, redis_enabled=redis_enabled)
    return spawned


async def execute_space_routing_job(
    claim: SpaceRoutingClaim,
    worker_id: str,
    *,
    sessions: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    artifact_settings: ArtifactStorageSettings | None = None,
    mcp_settings: McpSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    redis_enabled: bool = False,
    max_attempts: int = SPACE_ROUTING_MAX_ATTEMPTS,
    retry_delay_seconds: float = SPACE_ROUTING_RETRY_DELAY_SECONDS,
) -> list[AgentRun]:
    """Worker BackgroundJobPool 执行器：按 claim.tenant_id 锁外调模型、短事务 CAS 校验并幂等派发 Run。"""
    with tenant_scope(claim.tenant_id):
        if claim.routing_mode == SPACE_ROUTING_MODE_EXPLICIT:
            return await _execute_explicit_space_routing_job(
                claim,
                worker_id,
                sessions=sessions,
                artifact_settings=artifact_settings,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                redis_enabled=redis_enabled,
            )
        if claim.routing_mode == SPACE_ROUTING_MODE_AMBIENT:
            return await _execute_ambient_space_routing_job(
                claim,
                worker_id,
                sessions=sessions,
                artifact_settings=artifact_settings,
                mcp_settings=mcp_settings,
                run_settings=run_settings,
                redis_enabled=redis_enabled,
                max_attempts=max_attempts,
                retry_delay_seconds=retry_delay_seconds,
            )
        await _settle_claim_in_new_tx(sessions, claim, final_state=SPACE_ROUTING_STATE_SKIPPED)
        return []


def register_space_routing_plugins() -> None:
    """显式幂等注册协作空间持久化路由执行器（由 app/assembly.py 统一装配调用）。"""
    register_space_routing_executor(execute_space_routing_job)
