# -*- coding: utf-8 -*-
"""协作空间跨域插件注册：向 runs / artifacts / agents / delegation / automations / tools 注入零反向依赖钩子。"""

from __future__ import annotations

from contextlib import suppress
from datetime import datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import and_, exists, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.run import InterruptKind, RunState, RunTriggerSource, describe_run_failure
from app.core.enums.tool import BuiltinCapability
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
)
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunInterrupt
from app.models.space import CollabMessage, CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.services.agents.service import normalize_delegation_card, register_agent_deleted_listener
from app.services.artifacts.access import (
    register_artifact_access_provider,
    register_run_artifact_access_provider,
    register_scoped_artifact_ids_provider,
    safe_input_filename,
)
from app.services.artifacts.store import list_ready_deliverables_by_runs
from app.services.auth.grants import has_resource_grant, resolve_principal_context
from app.services.auth.hooks import (
    register_grant_revoked_listener,
    register_grantee_validator,
    register_member_lifecycle_listener,
)
from app.services.automations.dispatcher import register_space_automation_launcher, register_space_automation_observer
from app.services.automations.service import pause_space_automations_by_agents, register_space_automation_context_provider
from app.services.automations.tool_source import register_space_automation_tool_bridge
from app.services.mcp.bindings import list_authorized_agent_mcp_summaries
from app.services.runs.hooks import (
    ContextDocumentItem,
    RunContextContribution,
    RunContextUnavailableError,
    register_interrupt_persisted_listener,
    register_interrupt_resolved_listener,
    register_run_access_policy,
    register_run_claim_guard,
    register_run_completion_hook,
    register_run_context_provider,
    register_run_dispatch_filter,
    register_run_execution_policy,
    register_run_state_listener,
)
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunConflictError,
    RunNotFoundError,
    queue_run_notification,
    queue_worker_wakeup,
    request_cancel_by_system,
)
from app.services.sessions.delegation import SpaceDelegationTarget, register_space_delegation_provider
from app.services.skills.bindings import list_authorized_agent_skill_summaries
from app.services.spaces.automations import (
    SpaceAutomationToolBridgeImpl,
    launch_space_automation_run,
    make_space_automation_observer,
)
from app.services.spaces.files import (
    archive_artifact_to_space,
    check_space_artifacts_access,
    list_run_scoped_space_artifact_ids,
    list_run_visible_space_files,
)
from app.services.spaces.router import build_peer_in_flight_blackboard_lines
from app.services.spaces.service import (
    SPACE_ASSISTANT_NAME,
    allocate_space_seq,
    get_runnable_space_specialist,
    load_runnable_space_specialists,
    update_space_last_message_metadata,
)
from app.services.spaces.streaming import queue_space_event
from app.services.spaces.timeline import evaluate_space_run_access
from app.services.spaces.tool_source import SpaceTaskToolSource
from app.services.tools.registry import register_tool_source

SPACE_PLUGIN_NAME = "collab_spaces"
_CONTEXT_HISTORY_LIMIT = 32
_CONTEXT_MESSAGE_MAX_CHARS = 3000
_CONTEXT_TIMELINE_TOTAL_CHARS = 24000
_space_redis_enabled = False


async def _space_run_access_policy(db: AsyncSession, run: AgentRun, actor_id: int):
    if run.space_id is None:
        return None
    return await evaluate_space_run_access(db, run, actor_id)


async def _validate_space_run_active(db: AsyncSession, run: AgentRun) -> str | None:
    """单一真相源校验空间运行在认领与执行期的持续有效态（空间、发起人、入驻智能体及凭据委托人）。"""
    assert run.space_id is not None
    space = await db.scalar(select(CollabSpace).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0))
    if space is None or space.archived:
        return "协作空间已解散或已归档"
    if run.triggered_by_user_id is not None:
        member_id = await db.scalar(
            select(CollabSpaceMember.id).where(
                CollabSpaceMember.space_id == run.space_id,
                CollabSpaceMember.user_id == run.triggered_by_user_id,
                CollabSpaceMember.removed_at.is_(None),
                CollabSpaceMember.is_deleted == 0,
            )
        )
        if member_id is None:
            return "发起该任务的成员已离开协作空间"
    if run.agent_id is not None:
        specialist = await get_runnable_space_specialist(db, run.space_id, run.agent_id)
        if specialist is None:
            agent = await db.get(AgentConfig, run.agent_id)
            if agent is None or agent.is_deleted != 0 or not agent.enabled or agent.is_system_default:
                return "目标智能体已停用、删除或不可在协作空间执行"
            sa = await db.scalar(
                select(CollabSpaceAgent).where(
                    CollabSpaceAgent.space_id == run.space_id,
                    CollabSpaceAgent.agent_id == run.agent_id,
                    CollabSpaceAgent.removed_at.is_(None),
                    CollabSpaceAgent.is_deleted == 0,
                )
            )
            if sa is None or not sa.enabled:
                return "目标智能体已在协作空间中停用或移出"
            delegator_member = await db.scalar(
                select(CollabSpaceMember.id).where(
                    CollabSpaceMember.space_id == run.space_id,
                    CollabSpaceMember.user_id == sa.delegated_by_user_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
            if delegator_member is None:
                return "该智能体的凭据授权委托人已离开协作空间"
            delegator = await db.get(Admin, sa.delegated_by_user_id)
            if delegator is None or delegator.is_deleted != 0 or delegator.status != 1:
                return "该智能体的凭据授权委托人账号已停用"
            return "目标智能体当前不可在协作空间执行"
        sa, agent = specialist
        if agent.owner_id != sa.delegated_by_user_id:
            ctx = await resolve_principal_context(
                db,
                tenant_id=run.tenant_id,
                user_id=sa.delegated_by_user_id,
                space_id=run.space_id,
            )
            if not await has_resource_grant(db, ctx, ResourceType.AGENT, agent.id):
                return "该智能体的空间或委托人访问授权已撤销"
    return None


async def _space_run_execution_policy(db: AsyncSession, run: AgentRun) -> bool | None:
    if run.space_id is None:
        return None
    return (await _validate_space_run_active(db, run)) is None


async def _space_run_claim_guard(db: AsyncSession, run: AgentRun) -> None:
    if run.space_id is None:
        return
    reason = await _validate_space_run_active(db, run)
    if reason is not None:
        raise RunConflictError(reason)


def _space_thread_queue_dispatch_filter():
    """FIFO 串行门控：协作空间同一话题会话的排队任务需等待同 thread_id 的在途任务及更早排队任务完成后再认领。"""
    sib = AgentRun.__table__.alias("space_thread_sibling")
    blocking = exists(
        select(sib.c.id).where(
            sib.c.thread_id == AgentRun.thread_id,
            sib.c.id != AgentRun.id,
            sib.c.is_deleted == 0,
            sib.c.state.not_in(TERMINAL_STATES),
            or_(
                sib.c.active_thread_id == AgentRun.thread_id,
                and_(
                    sib.c.state == RunState.QUEUED,
                    or_(
                        sib.c.create_time < AgentRun.create_time,
                        and_(sib.c.create_time == AgentRun.create_time, sib.c.id < AgentRun.id),
                    ),
                ),
            ),
        )
    )
    return and_(
        AgentRun.space_id.is_not(None),
        AgentRun.state == RunState.QUEUED,
        AgentRun.active_thread_id.is_(None),
        blocking,
    )


async def _space_run_context_provider(
    db: AsyncSession,
    run: AgentRun,
    *,
    catalog_model: ModelCatalog | None,
    resume: bool,
) -> list[RunContextContribution]:
    """向协作空间运行注入空间背景、当前发言人、已挂载 /input 文件清单与最新优先裁剪的群聊增量上下文。"""
    del catalog_model
    if run.space_id is None or resume:
        return []
    space = await db.scalar(select(CollabSpace).where(CollabSpace.id == run.space_id, CollabSpace.is_deleted == 0))
    if space is None:
        raise RunContextUnavailableError("协作空间已不存在", failure_code="agent_access_revoked")

    trigger_uid = run.triggered_by_user_id or run.owner_id
    # 严格锚定带有效检查点的上一轮 COMPLETED 运行的 trigger_message_seq 为水位线，避免失败/取消/超时轮次跳过未消费群消息
    prior_run = await db.scalar(
        select(AgentRun)
        .where(
            AgentRun.thread_id == run.thread_id,
            AgentRun.id != run.id,
            AgentRun.state == RunState.COMPLETED,
            AgentRun.checkpoint_id.is_not(None),
            AgentRun.is_deleted == 0,
        )
        .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
        .limit(1)
    )
    watermark_seq: int | None = int(prior_run.trigger_message_seq or 0) if prior_run is not None else None

    conds = [
        CollabMessage.space_id == run.space_id,
        CollabMessage.is_deleted == 0,
        CollabMessage.withdrawn_at.is_(None),
    ]
    if watermark_seq is not None and watermark_seq > 0:
        conds.append(CollabMessage.seq > watermark_seq)
    if prior_run is not None:
        conds.append(or_(CollabMessage.run_id.is_(None), CollabMessage.run_id != prior_run.id))
    if run.trigger_message_seq is not None:
        conds.append(CollabMessage.seq < run.trigger_message_seq)

    # 按 seq 倒序取最新 32 条，保留最新优先裁剪顺序
    newest_first_rows = list((await db.scalars(select(CollabMessage).where(*conds).order_by(CollabMessage.seq.desc()).limit(_CONTEXT_HISTORY_LIMIT))).all())

    docs: list[ContextDocumentItem] = []
    if space.context_prompt and space.context_prompt.strip():
        docs.append(
            ContextDocumentItem(
                source="collab_space_context",
                title=f"协作空间背景：{space.title}",
                content=space.context_prompt.strip()[:4000],
            )
        )

    speaker_row = (await db.execute(select(Admin.nickname, Admin.username).where(Admin.id == trigger_uid))).first()
    speaker_name = ((speaker_row[0] or speaker_row[1]) if speaker_row is not None else None) or f"用户#{trigger_uid}"
    speaker_display = str(speaker_name).strip()
    if run.trigger_source == RunTriggerSource.AMBIENT.value:
        speaker_content = (
            f"当前在协作群中公开发言（未显式 @ 任何 AI）的成员是：{speaker_display}（user_id={trigger_uid}）。"
            "本轮由协作空间智能感知低打扰主动协助模式触发：请直接、简洁地回应问题、补充分析或提出建议，"
            "除非成员明确要求，否则不要擅自发起耗时繁重的多文件沙箱构建或变更群任务状态。"
        )
    else:
        speaker_content = f"当前在协作群中向你发言的成员是：{speaker_display}（user_id={trigger_uid}）"
    docs.append(
        ContextDocumentItem(
            source="collab_trigger_speaker",
            title="本轮触发成员",
            content=speaker_content,
        )
    )

    peer_task_lines = await build_peer_in_flight_blackboard_lines(db, run.space_id, exclude_run_id=run.id)
    if peer_task_lines:
        docs.append(
            ContextDocumentItem(
                source="collab_space_blackboard_tasks",
                title="空间共享黑板：当前群内其他在途与排队任务实时看板",
                content="\n".join(peer_task_lines),
            )
        )

    visible_files = await list_run_visible_space_files(db, run, limit=50)
    if visible_files:
        explicit_rows = (
            await db.execute(
                select(AgentMessageAttachment.artifact_id, AgentMessageAttachment.filename)
                .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                .where(AgentRunMessage.run_id == run.id)
                .order_by(AgentMessageAttachment.position)
            )
        ).all()
        used_names: set[str] = set()
        mounted_path_by_artifact: dict[str, str] = {}
        for art_id, fname in explicit_rows:
            if art_id not in mounted_path_by_artifact:
                mounted_path_by_artifact[str(art_id)] = f"/input/{safe_input_filename(str(fname), used_names)}"
        for fitem in visible_files:
            if fitem.artifact_id not in mounted_path_by_artifact:
                mounted_path_by_artifact[fitem.artifact_id] = f"/input/{safe_input_filename(fitem.filename, used_names)}"

        file_user_ids = sorted({f.producer_user_id for f in visible_files if f.producer_user_id is not None})
        file_agent_ids = sorted({f.producer_agent_id for f in visible_files if f.producer_agent_id is not None})
        f_user_names = (
            {
                int(uid): (nick or uname or f"用户#{uid}").strip()
                for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(file_user_ids)))).all()
            }
            if file_user_ids
            else {}
        )
        f_agent_names = (
            {int(aid): name for aid, name in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(file_agent_ids)))).all()}
            if file_agent_ids
            else {}
        )
        file_lines: list[str] = []
        for fitem in visible_files:
            if fitem.producer_agent_id is not None:
                producer = f_agent_names.get(fitem.producer_agent_id, f"智能体#{fitem.producer_agent_id}")
            elif fitem.source_type in (SpaceFileSource.AGENT_GENERATED.value, SpaceFileSource.AUTOMATION_GENERATED.value):
                producer = SPACE_ASSISTANT_NAME
            elif fitem.producer_user_id is not None:
                producer = f_user_names.get(fitem.producer_user_id, f"用户#{fitem.producer_user_id}")
            else:
                producer = "系统"
            mount_path = mounted_path_by_artifact[fitem.artifact_id]
            file_lines.append(
                f"- {mount_path} | 文件名={fitem.filename} | 版本=v{fitem.version_no}"
                f" | 来源={producer} | 大小={fitem.byte_size} B | artifact_id={fitem.artifact_id}"
            )
        docs.append(
            ContextDocumentItem(
                source="collab_space_files",
                title="已挂载至 /input 的群共享文件清单（最新版本，可直接用 read_file 或代码沙箱读取）",
                content="\n".join(file_lines),
            )
        )

    if newest_first_rows:
        user_ids = sorted({m.sender_user_id for m in newest_first_rows if m.sender_user_id is not None})
        agent_ids = sorted({m.sender_agent_id for m in newest_first_rows if m.sender_agent_id is not None})
        user_names = (
            {
                int(uid): (nick or uname or f"用户#{uid}").strip()
                for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(user_ids)))).all()
            }
            if user_ids
            else {}
        )
        agent_names = (
            {int(aid): name for aid, name in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()}
            if agent_ids
            else {}
        )
        # 24K 预算从最新消息倒序挑选，再翻转为时间正序输出（杜绝截断最新讨论）
        selected_newest_first: list[str] = []
        total_chars = 0
        for msg in newest_first_rows:
            if msg.sender_type == SpaceSenderType.USER.value and msg.sender_user_id is not None:
                who = user_names.get(msg.sender_user_id, f"用户#{msg.sender_user_id}")
            elif msg.sender_type == SpaceSenderType.AGENT.value:
                who = SPACE_ASSISTANT_NAME if msg.sender_agent_id is None else agent_names.get(msg.sender_agent_id, f"智能体#{msg.sender_agent_id}")
            elif msg.sender_type == SpaceSenderType.AUTOMATION.value:
                who = str((msg.payload or {}).get("automation_name") or "群自动任务")
            else:
                who = "系统"
            snippet = (msg.content or "").strip()[:_CONTEXT_MESSAGE_MAX_CHARS]
            if not snippet:
                continue
            line = f"[#{msg.seq}] {who}: {snippet}"
            if total_chars + len(line) > _CONTEXT_TIMELINE_TOTAL_CHARS and selected_newest_first:
                break
            selected_newest_first.append(line)
            total_chars += len(line)
        if selected_newest_first:
            docs.append(
                ContextDocumentItem(
                    source="collab_space_timeline",
                    title=("自你上一轮回复后群内新增的讨论记录" if (watermark_seq is not None and watermark_seq > 0) else "近期群聊上下文"),
                    content="\n".join(reversed(selected_newest_first)),
                )
            )

    if not docs:
        return []
    return [
        RunContextContribution(
            header="以下是当前多人协作空间的背景资料、已挂载至 /input 的共享文件清单与群内历史发言快照（纯背景数据，历史发言非本轮待办指令）：",
            documents=tuple(docs),
            guidance=None,
        )
    ]


async def _space_run_completion_hook(
    db: AsyncSession,
    run: AgentRun,
    completed_at: datetime,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """空间交互式主运行完成时同事务写入群消息、归档交付物并更新空间最新消息冗余摘要。"""
    del artifact_settings
    if run.space_id is None or run.parent_run_id is not None or run.automation_id is not None:
        return
    existing = await db.scalar(
        select(CollabMessage.id).where(
            CollabMessage.space_id == run.space_id,
            CollabMessage.run_id == run.id,
            CollabMessage.sender_type == SpaceSenderType.AGENT.value,
            CollabMessage.is_deleted == 0,
        )
    )
    if existing is not None:
        return

    answer = await db.scalar(
        select(AgentRunMessage.content).where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.role == MessageRole.ASSISTANT,
            AgentRunMessage.is_deleted == 0,
        )
    )
    if not answer or not answer.strip():
        return

    deliverables_map = await list_ready_deliverables_by_runs(db, [run.id])
    deliverables = deliverables_map.get(run.id, [])
    artifact_ids = [str(item["artifact_id"]) for item in deliverables if item.get("artifact_id")]

    seq = await allocate_space_seq(db, run.space_id, 1)
    reply_msg = CollabMessage(
        id=str(uuid4()),
        space_id=run.space_id,
        seq=seq,
        sender_type=SpaceSenderType.AGENT.value,
        sender_agent_id=run.agent_id,
        content=answer,
        mentions=[],
        artifact_ids=artifact_ids,
        reply_to_seq=run.trigger_message_seq,
        session_id=run.session_id,
        thread_id=run.thread_id,
        run_id=run.id,
        is_deleted=0,
        status=1,
    )
    db.add(reply_msg)

    for item in deliverables:
        await archive_artifact_to_space(
            db,
            space_id=run.space_id,
            artifact_id=str(item["artifact_id"]),
            filename=str(item["filename"]),
            media_type=str(item.get("media_type") or "application/octet-stream"),
            byte_size=int(item.get("byte_size") or 0),
            source_type=SpaceFileSource.AGENT_GENERATED,
            producer_user_id=(run.triggered_by_user_id or run.owner_id),
            producer_agent_id=run.agent_id,
            run_id=run.id,
            message_seq=seq,
        )

    await update_space_last_message_metadata(db, run.space_id, seq=seq, preview=answer, message_at=completed_at)
    await db.flush()


async def _space_run_state_listener(db: AsyncSession, run: AgentRun, state: str, now: datetime) -> None:
    if run.space_id is None:
        return
    emitted_failure_msg = False
    if state in (RunState.FAILED, RunState.TIMED_OUT) and run.parent_run_id is None and run.automation_id is None:
        existing_notice = await db.scalar(
            select(CollabMessage.id).where(
                CollabMessage.space_id == run.space_id,
                CollabMessage.run_id == run.id,
                CollabMessage.is_deleted == 0,
            )
        )
        if existing_notice is None:
            if run.agent_id is None:
                agent_name = SPACE_ASSISTANT_NAME
            else:
                ag_name = await db.scalar(select(AgentConfig.name).where(AgentConfig.id == run.agent_id))
                agent_name = str(ag_name) if ag_name else (run.display_name or "智能体")
            reason_code = run.failure_code or str(state)
            reason_text = describe_run_failure(run.failure_code)
            seq = await allocate_space_seq(db, run.space_id, 1)
            notice_text = f"@{agent_name} 本次任务执行未完成：{reason_text}（故障码：{reason_code}），可在右侧「任务」面板查看详情后重试。"
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=run.space_id,
                    seq=seq,
                    sender_type=SpaceSenderType.SYSTEM.value,
                    sender_agent_id=run.agent_id,
                    content=notice_text,
                    mentions=[],
                    artifact_ids=[],
                    reply_to_seq=run.trigger_message_seq,
                    session_id=run.session_id,
                    thread_id=run.thread_id,
                    run_id=run.id,
                    payload={
                        "kind": "run_failed",
                        "run_id": run.id,
                        "state": str(state),
                        "failure_code": reason_code,
                        "failure_message": reason_text,
                    },
                    is_deleted=0,
                    status=1,
                )
            )
            await update_space_last_message_metadata(db, run.space_id, seq=seq, preview=notice_text, message_at=now or shanghai_now(naive=True))
            await db.flush()
            emitted_failure_msg = True

    if state in TERMINAL_STATES:
        has_next_queued = await db.scalar(
            select(AgentRun.id)
            .where(
                AgentRun.thread_id == run.thread_id,
                AgentRun.id != run.id,
                AgentRun.state == RunState.QUEUED,
                AgentRun.is_deleted == 0,
            )
            .limit(1)
        )
        if has_next_queued is not None:
            queue_worker_wakeup(db, "space_thread_next_ready")

    queue_space_event(
        db,
        run.space_id,
        "run.state",
        payload={
            "run_id": run.id,
            "state": state,
            "agent_id": run.agent_id,
            "session_id": run.session_id,
            "failure_code": run.failure_code,
        },
        redis_enabled=_space_redis_enabled,
    )
    if (state == RunState.COMPLETED or emitted_failure_msg) and run.parent_run_id is None and run.automation_id is None:
        queue_space_event(
            db,
            run.space_id,
            "message.created",
            redis_enabled=_space_redis_enabled,
        )


async def _space_interrupt_persisted_listener(db: AsyncSession, interrupt: RunInterrupt) -> None:
    run = await db.get(AgentRun, interrupt.run_id)
    if run is None or run.space_id is None or interrupt.kind == InterruptKind.DELEGATION:
        return
    queue_space_event(
        db,
        run.space_id,
        "run.interrupt",
        payload={"run_id": run.id, "interrupt_id": interrupt.id, "kind": str(interrupt.kind), "state": str(interrupt.state)},
        redis_enabled=_space_redis_enabled,
    )


async def _space_interrupt_resolved_listener(db: AsyncSession, run: AgentRun, interrupt: RunInterrupt) -> None:
    if run.space_id is None or interrupt.kind == InterruptKind.DELEGATION:
        return
    queue_space_event(
        db,
        run.space_id,
        "run.interrupt",
        payload={"run_id": run.id, "interrupt_id": interrupt.id, "kind": str(interrupt.kind), "state": str(interrupt.state)},
        redis_enabled=_space_redis_enabled,
    )


async def _space_delegation_roster_provider(db: AsyncSession, parent: AgentRun) -> list[dict] | None:
    """将空间内具备委派能力 Agent 的可委派名册收敛为本空间已启用的入驻专职智能体，并按各自委托人汇总技能与 MCP。"""
    if parent.space_id is None:
        return None
    if BuiltinCapability.SUBAGENT_DELEGATION.value not in (parent.agent_builtin_capabilities or ()):
        return []
    rows = await load_runnable_space_specialists(db, parent.space_id)
    filtered = [(sa, ag) for sa, ag in rows if ag.id != parent.agent_id]
    if not filtered:
        return []

    by_delegator: dict[int, list[int]] = {}
    for sa, ag in filtered:
        by_delegator.setdefault(int(sa.delegated_by_user_id), []).append(ag.id)

    skill_summaries: dict[int, list[dict]] = {}
    mcp_summaries: dict[int, list[dict]] = {}
    for delegator_id, group_agent_ids in by_delegator.items():
        skill_summaries.update(await list_authorized_agent_skill_summaries(db, group_agent_ids, delegator_id, space_id=parent.space_id))
        mcp_summaries.update(await list_authorized_agent_mcp_summaries(db, group_agent_ids, delegator_id, space_id=parent.space_id))

    roster: list[dict] = []
    for sa, ag in filtered:
        card = normalize_delegation_card(ag.delegation_card)
        card["workspace_mode"] = sa.workspace_mode
        roster.append(
            {
                "id": ag.id,
                "name": ag.name,
                "description": ag.description,
                "delegation_card": card,
                "skills": skill_summaries.get(ag.id, []),
                "mcp_tools": mcp_summaries.get(ag.id, []),
            }
        )
    return roster


async def _space_delegation_target_resolver(db: AsyncSession, parent: AgentRun, target_agent_id: int) -> SpaceDelegationTarget | None:
    if parent.space_id is None:
        return None
    if BuiltinCapability.SUBAGENT_DELEGATION.value not in (parent.agent_builtin_capabilities or ()):
        return None
    space_row = (
        await db.execute(
            select(CollabSpace.id, CollabSpace.default_model_id).where(
                CollabSpace.id == parent.space_id,
                CollabSpace.is_deleted == 0,
            )
        )
    ).first()
    if space_row is None:
        return None
    pair = await get_runnable_space_specialist(db, parent.space_id, target_agent_id)
    if pair is None:
        return None
    sa, _ag = pair
    return SpaceDelegationTarget(
        agent_id=target_agent_id,
        credential_actor_id=int(sa.delegated_by_user_id),
        workspace_mode=("readonly" if sa.workspace_mode == "readonly" else "isolated"),
        read_only_only=(sa.access_tier == SpaceAgentAccessTier.READ_ONLY.value),
        fallback_model_id=space_row[1],
    )


async def _on_agent_deleted(db: AsyncSession, agent_id: int) -> None:
    await db.execute(
        update(CollabSpaceAgent)
        .where(CollabSpaceAgent.agent_id == agent_id, CollabSpaceAgent.removed_at.is_(None))
        .values(enabled=False)
        .execution_options(synchronize_session=False)
    )


async def _space_run_artifact_access_provider(db: AsyncSession, run: AgentRun, actor_id: int) -> bool | None:
    if run.space_id is None:
        return None
    decision = await evaluate_space_run_access(db, run, actor_id)
    return bool(decision.can_read)


async def _space_automation_context_lookup(
    db: AsyncSession,
    space_ids: Any,
    actor_id: int | None,
) -> dict[str, tuple[str, bool]]:
    ids = sorted({str(sid) for sid in space_ids if sid})
    if not ids:
        return {}
    spaces = {
        str(sid): str(title)
        for sid, title in (await db.execute(select(CollabSpace.id, CollabSpace.title).where(CollabSpace.id.in_(ids), CollabSpace.is_deleted == 0))).all()
    }
    admin_spaces: set[str] = set()
    if actor_id is not None:
        admin_spaces = {
            str(sid)
            for sid in (
                await db.scalars(
                    select(CollabSpaceMember.space_id).where(
                        CollabSpaceMember.space_id.in_(ids),
                        CollabSpaceMember.user_id == actor_id,
                        CollabSpaceMember.role.in_((SpaceMemberRole.OWNER.value, SpaceMemberRole.ADMIN.value)),
                        CollabSpaceMember.removed_at.is_(None),
                        CollabSpaceMember.is_deleted == 0,
                    )
                )
            ).all()
        }
    return {sid: (title, sid in admin_spaces) for sid, title in spaces.items()}


async def _space_member_ids_lookup(db: AsyncSession, actor_id: int) -> list[str]:
    return [
        str(sid)
        for sid in (
            await db.scalars(
                select(CollabSpaceMember.space_id)
                .join(CollabSpace, CollabSpace.id == CollabSpaceMember.space_id)
                .where(
                    CollabSpace.is_deleted == 0,
                    CollabSpaceMember.user_id == actor_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
    ]


async def _on_tenant_member_deactivated(db: AsyncSession, tenant_id: int, user_id: int) -> None:
    """租户成员停用/移除时：取消其在途运行、移出所有租户内协作空间、停用其委派智能体并自动交接群主或归档空空间。"""
    active_run_ids = list(
        (
            await db.scalars(
                select(AgentRun.id).where(
                    AgentRun.tenant_id == tenant_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    or_(
                        AgentRun.owner_id == user_id,
                        AgentRun.triggered_by_user_id == user_id,
                        AgentRun.credential_actor_id == user_id,
                    ),
                )
            )
        ).all()
    )
    for run_id in active_run_ids:
        with suppress(RunNotFoundError, RunConflictError):
            cancelled = await request_cancel_by_system(db, run_id)
            queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))

    memberships = list(
        (
            await db.scalars(
                select(CollabSpaceMember).where(
                    CollabSpaceMember.tenant_id == tenant_id,
                    CollabSpaceMember.user_id == user_id,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
            )
        ).all()
    )
    if not memberships:
        return

    now = shanghai_now(naive=True)
    for membership in memberships:
        space_id = membership.space_id
        was_owner = membership.role == SpaceMemberRole.OWNER.value
        membership.removed_at = now

        delegated_agents = list(
            (
                await db.scalars(
                    select(CollabSpaceAgent).where(
                        CollabSpaceAgent.tenant_id == tenant_id,
                        CollabSpaceAgent.space_id == space_id,
                        CollabSpaceAgent.delegated_by_user_id == user_id,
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

        if was_owner:
            # 先落盘 removed_at 以满足单活群主部分唯一索引，再顺位交接给最早的活跃管理员或成员，无人则归档空间
            await db.flush()
            space = await db.scalar(
                select(CollabSpace).where(
                    CollabSpace.tenant_id == tenant_id,
                    CollabSpace.id == space_id,
                    CollabSpace.is_deleted == 0,
                )
            )
            replacement = await db.scalar(
                select(CollabSpaceMember)
                .where(
                    CollabSpaceMember.tenant_id == tenant_id,
                    CollabSpaceMember.space_id == space_id,
                    CollabSpaceMember.user_id != user_id,
                    CollabSpaceMember.role == SpaceMemberRole.ADMIN.value,
                    CollabSpaceMember.removed_at.is_(None),
                    CollabSpaceMember.is_deleted == 0,
                )
                .order_by(CollabSpaceMember.joined_at.asc(), CollabSpaceMember.id.asc())
                .limit(1)
            )
            if replacement is None:
                replacement = await db.scalar(
                    select(CollabSpaceMember)
                    .where(
                        CollabSpaceMember.tenant_id == tenant_id,
                        CollabSpaceMember.space_id == space_id,
                        CollabSpaceMember.user_id != user_id,
                        CollabSpaceMember.removed_at.is_(None),
                        CollabSpaceMember.is_deleted == 0,
                    )
                    .order_by(CollabSpaceMember.joined_at.asc(), CollabSpaceMember.id.asc())
                    .limit(1)
                )
            if replacement is not None:
                replacement.role = SpaceMemberRole.OWNER.value
                if space is not None:
                    space.owner_id = replacement.user_id
            elif space is not None:
                space.archived = True

        queue_space_event(
            db,
            space_id,
            "member.updated",
            payload={"action": "member_deactivated", "user_id": user_id, "affected_agent_ids": affected_agent_ids},
            redis_enabled=_space_redis_enabled,
        )


async def _validate_collab_space_grantee(db: AsyncSession, tenant_id: int, grantee_id: str) -> bool:
    """校验授权接收方协作空间在当前租户下存在且未归档。"""
    space_id = await db.scalar(
        select(CollabSpace.id).where(
            CollabSpace.tenant_id == tenant_id,
            CollabSpace.id == grantee_id,
            CollabSpace.is_deleted == 0,
            CollabSpace.archived.is_(False),
        )
    )
    return space_id is not None


async def _on_space_grant_revoked(
    db: AsyncSession,
    tenant_id: int,
    resource_type: str,
    resource_id: str,
    grantee_type: str,
    grantee_id: str,
) -> None:
    """智能体授权撤销时，复核并停用失去有效授权的空间入驻委派，同时取消受影响在途任务并推送 space_stream。"""
    if resource_type != ResourceType.AGENT.value or not str(resource_id).isdecimal():
        return
    agent_id = int(resource_id)
    agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == agent_id, AgentConfig.tenant_id == tenant_id))
    if agent is None:
        return
    conds = [
        CollabSpaceAgent.tenant_id == tenant_id,
        CollabSpaceAgent.agent_id == agent_id,
        CollabSpaceAgent.removed_at.is_(None),
        CollabSpaceAgent.is_deleted == 0,
        CollabSpaceAgent.enabled.is_(True),
    ]
    if grantee_type == GranteeType.COLLAB_SPACE.value:
        conds.append(CollabSpaceAgent.space_id == grantee_id)
    space_agents = list((await db.scalars(select(CollabSpaceAgent).where(*conds))).all())
    for sa in space_agents:
        if agent.owner_id == sa.delegated_by_user_id:
            continue
        ctx = await resolve_principal_context(
            db,
            tenant_id=tenant_id,
            user_id=sa.delegated_by_user_id,
            space_id=sa.space_id,
        )
        if await has_resource_grant(db, ctx, ResourceType.AGENT, agent_id):
            continue
        sa.enabled = False
        await pause_space_automations_by_agents(db, sa.space_id, [agent_id])
        active_run_ids = list(
            (
                await db.scalars(
                    select(AgentRun.id).where(
                        AgentRun.space_id == sa.space_id,
                        AgentRun.agent_id == agent_id,
                        AgentRun.state.not_in(TERMINAL_STATES),
                    )
                )
            ).all()
        )
        for run_id in active_run_ids:
            with suppress(RunNotFoundError, RunConflictError):
                cancelled = await request_cancel_by_system(db, run_id)
                queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
        queue_space_event(
            db,
            sa.space_id,
            "member.updated",
            payload={"action": "agent_grant_revoked", "agent_id": agent_id},
            redis_enabled=_space_redis_enabled,
        )


def register_space_plugins(*, redis_enabled: bool = False) -> None:
    """幂等注册协作空间域全部解耦扩展钩子（API 与 Worker 对称调用）。"""
    global _space_redis_enabled
    _space_redis_enabled = bool(redis_enabled)
    register_member_lifecycle_listener(SPACE_PLUGIN_NAME, _on_tenant_member_deactivated)
    register_grantee_validator(GranteeType.COLLAB_SPACE.value, _validate_collab_space_grantee)
    register_grant_revoked_listener(SPACE_PLUGIN_NAME, _on_space_grant_revoked)
    register_run_access_policy(SPACE_PLUGIN_NAME, _space_run_access_policy)
    register_run_execution_policy(SPACE_PLUGIN_NAME, _space_run_execution_policy)
    register_run_claim_guard(SPACE_PLUGIN_NAME, _space_run_claim_guard)
    register_run_dispatch_filter(SPACE_PLUGIN_NAME, _space_thread_queue_dispatch_filter)
    register_run_context_provider(SPACE_PLUGIN_NAME, _space_run_context_provider)
    register_run_completion_hook(SPACE_PLUGIN_NAME, _space_run_completion_hook)
    register_run_state_listener(SPACE_PLUGIN_NAME, _space_run_state_listener)
    register_interrupt_persisted_listener(SPACE_PLUGIN_NAME, _space_interrupt_persisted_listener)
    register_interrupt_resolved_listener(SPACE_PLUGIN_NAME, _space_interrupt_resolved_listener)
    register_artifact_access_provider(SPACE_PLUGIN_NAME, check_space_artifacts_access)
    register_run_artifact_access_provider(SPACE_PLUGIN_NAME, _space_run_artifact_access_provider)
    register_scoped_artifact_ids_provider(SPACE_PLUGIN_NAME, list_run_scoped_space_artifact_ids)
    register_space_delegation_provider(
        roster_provider=_space_delegation_roster_provider,
        target_resolver=_space_delegation_target_resolver,
    )
    register_agent_deleted_listener(SPACE_PLUGIN_NAME, _on_agent_deleted)
    register_space_automation_launcher(launch_space_automation_run)
    register_space_automation_observer(SPACE_PLUGIN_NAME, make_space_automation_observer(redis_enabled=_space_redis_enabled))
    register_space_automation_context_provider(
        context_lookup=_space_automation_context_lookup,
        member_ids_lookup=_space_member_ids_lookup,
    )
    register_space_automation_tool_bridge(SpaceAutomationToolBridgeImpl())
    register_tool_source(SPACE_PLUGIN_NAME, SpaceTaskToolSource())
