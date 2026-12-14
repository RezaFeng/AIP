# -*- coding: utf-8 -*-
"""协作空间内置「群助手」任务编排工具插件（SpaceTaskToolSource）。"""

from __future__ import annotations

from collections.abc import Sequence
import json
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy import select

from app.core.custom_exception import CustomException
from app.core.enums.run import RunCallKind, RunTriggerSource
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.space import CollabSpace
from app.services.runs.lifecycle import (
    TERMINAL_STATES,
    RunConflictError,
    RunNotFoundError,
    drain_run_notifications,
    queue_run_notification,
    request_cancel_by_system,
    update_queued_run_input,
)
from app.services.runs.streaming.bus import notify_worker_wakeup
from app.services.sessions.service import (
    create_space_topic_session,
    get_space_topic_session,
    list_space_topic_sessions,
)
from app.services.spaces.service import SPACE_ASSISTANT_NAME
from app.services.spaces.streaming import drain_space_events, queue_space_event
from app.services.spaces.timeline import (
    build_space_run_request_key,
    evaluate_space_run_access,
    launch_space_task_run,
    resolve_space_execution_target,
)
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_native_tool,
    supports_tools,
)

SPACE_TASK_PROMPT_FRAGMENT = (
    "## 协作空间任务编排工具使用指南\n"
    "- `list_space_tasks`：查看当前协作空间的活跃、排队、待审批及近期任务与开放话题会话。\n"
    "- `dispatch_space_task`：在当前空间异步派发并行后台任务给「群助手」（`agent_id=None`）或已入驻专职智能体（`agent_id>0`）。"
    "派发时务必提供自包含任务简报（含目标、背景/群文件与交付要求）；续接同一话题传 `session_id`，独立新方向留空新建话题。\n"
    "- `update_queued_space_task`：修改处于 `queued` 排队状态任务的指令内容（已开始运行的任务无法修改）。\n"
    "- `cancel_space_task`：取消当前空间内正在排队、运行或挂起等待审批的任务（不可取消当前自身运行）。"
)

LIST_SPACE_TASKS_ENTRY = ToolCatalogEntry(
    model_name="list_space_tasks",
    display_name="查看空间任务与话题队列",
    description="查看当前协作空间的活跃、排队、挂起与近期任务列表及开放话题会话",
    tier="system",
)
DISPATCH_SPACE_TASK_ENTRY = ToolCatalogEntry(
    model_name="dispatch_space_task",
    display_name="派发空间异步任务",
    description="在当前协作空间中为群助手或已入驻专职智能体异步派发一个新的后台任务",
    tier="system",
)
UPDATE_QUEUED_SPACE_TASK_ENTRY = ToolCatalogEntry(
    model_name="update_queued_space_task",
    display_name="修改排队中的空间任务",
    description="修改当前协作空间中尚未开始执行（queued 状态）的任务指令内容",
    tier="system",
)
CANCEL_SPACE_TASK_ENTRY = ToolCatalogEntry(
    model_name="cancel_space_task",
    display_name="取消空间任务",
    description="取消当前协作空间中正在排队、运行或等待审批的任务",
    tier="system",
)


class _ListSpaceTasksArgs(BaseModel):
    active_only: bool = Field(default=False, description="为 true 时仅列出未结束的活跃与排队任务")
    limit: int = Field(default=20, ge=1, le=50, description="最多返回的任务条数")


class _DispatchSpaceTaskArgs(BaseModel):
    prompt: str = Field(min_length=1, max_length=16384, description="下发给目标智能体的自包含任务指令")
    agent_id: int | None = Field(default=None, gt=0, description="目标专职智能体 ID；留空表示派发给内置群助手")
    session_id: str | None = Field(default=None, max_length=36, description="可选：续接指定开放话题会话 ID；留空则新建并行话题")
    topic_title: str | None = Field(default=None, max_length=64, description="新建话题会话时的简短中文标题")


class _UpdateQueuedSpaceTaskArgs(BaseModel):
    run_id: str = Field(min_length=1, max_length=36, description="处于 queued 状态的任务运行 ID")
    input_text: str = Field(min_length=1, max_length=16384, description="修改后的任务指令正文")


class _CancelSpaceTaskArgs(BaseModel):
    run_id: str = Field(min_length=1, max_length=36, description="要取消的空间任务运行 ID")


def _dump(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _make_list_space_tasks_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_only = bool(args["active_only"])
        limit = int(args["limit"])
        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None or not current_run.space_id:
                raise ModelRetry("当前运行不在协作空间内，无法查询空间任务")
            space_id = current_run.space_id
            conds = [
                AgentRun.space_id == space_id,
                AgentRun.parent_run_id.is_(None),
                AgentRun.is_deleted == 0,
            ]
            if active_only:
                conds.append(AgentRun.state.not_in(TERMINAL_STATES))
            runs = list((await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(limit))).all())
            sessions = await list_space_topic_sessions(db, space_id, include_archived=False, limit=20)
            agent_ids = sorted({aid for aid in [*(r.agent_id for r in runs), *(s.agent_id for s in sessions)] if aid is not None})
            agent_names: dict[int, str] = {}
            if agent_ids:
                for aid, name in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all():
                    agent_names[int(aid)] = name

        return _dump(
            {
                "tasks": [
                    {
                        "run_id": r.id,
                        "session_id": r.session_id,
                        "agent_id": r.agent_id,
                        "agent_name": SPACE_ASSISTANT_NAME if r.agent_id is None else agent_names.get(r.agent_id, f"智能体#{r.agent_id}"),
                        "state": r.state,
                        "is_current_run": r.id == ctx.run_id,
                        "created_at": r.create_time.isoformat(),
                    }
                    for r in runs
                ],
                "open_sessions": [
                    {
                        "session_id": s.id,
                        "agent_id": s.agent_id,
                        "agent_name": SPACE_ASSISTANT_NAME if s.agent_id is None else agent_names.get(s.agent_id, f"智能体#{s.agent_id}"),
                        "title": s.title,
                        "updated_at": s.updated_at.isoformat(),
                    }
                    for s in sessions
                ],
            }
        )

    return make_native_tool(
        name=LIST_SPACE_TASKS_ENTRY.model_name,
        description=LIST_SPACE_TASKS_ENTRY.description,
        handler=_run,
        args_model=_ListSpaceTasksArgs,
        base_context=context,
    )


def _make_dispatch_space_task_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        prompt: str = str(args["prompt"]).strip()
        target_agent_id: int | None = args["agent_id"]
        explicit_session_id: str | None = args["session_id"]
        topic_title: str | None = args["topic_title"]
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False

        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None or not current_run.space_id:
                raise ModelRetry("当前运行不在协作空间内，无法派发空间任务")
            space = await db.scalar(select(CollabSpace).where(CollabSpace.id == current_run.space_id, CollabSpace.is_deleted == 0))
            if space is None or space.archived:
                raise ModelRetry("协作空间不存在或已归档")

            trigger_uid = current_run.triggered_by_user_id or current_run.owner_id
            actor = await db.get(Admin, trigger_uid)
            actor_name = ((actor.nickname or actor.username) if actor is not None else None) or f"用户#{trigger_uid}"

            try:
                exec_target = await resolve_space_execution_target(
                    db,
                    space,
                    target_agent_id,
                    not_found_status=409,
                )
            except CustomException as exc:
                raise ModelRetry(str(exc.detail)) from None

            topic_session = None
            allow_queue = False
            if explicit_session_id:
                cand = await get_space_topic_session(db, space.id, explicit_session_id)
                if cand is None or cand.archived:
                    raise ModelRetry("指定的空间话题会话不存在或已归档")
                if cand.automation_id is not None:
                    raise ModelRetry("不能向群自动任务专属会话派发交互式任务")
                if cand.agent_id != target_agent_id:
                    raise ModelRetry("指定的话题会话与目标智能体不匹配")
                topic_session = cand
                allow_queue = True
            else:
                title = (topic_title or "").strip()[:64] or prompt[:48] or f"{SPACE_ASSISTANT_NAME} 后台任务"
                topic_session = await create_space_topic_session(
                    db,
                    space_id=space.id,
                    creator_id=trigger_uid,
                    agent_id=target_agent_id,
                    model_id=exec_target.model.id,
                    title=title,
                )

            req_key = build_space_run_request_key(space.id, f"tool:{ctx.run_id}:{uuid4().hex[:12]}", str(target_agent_id or "assistant"))
            try:
                spawned = await launch_space_task_run(
                    db,
                    space,
                    target=exec_target,
                    actor_id=trigger_uid,
                    actor_display_name=actor_name,
                    input_text=prompt,
                    request_key=req_key,
                    topic_session=topic_session,
                    allow_thread_queue=allow_queue,
                    trigger_message_seq=current_run.trigger_message_seq,
                    mcp_settings=ctx.settings.mcp if ctx.settings is not None else None,
                    run_settings=ctx.settings.run if ctx.settings is not None else None,
                )
            except CustomException as exc:
                raise ModelRetry(str(exc.detail)) from None

            queue_space_event(
                db,
                space.id,
                "run.state",
                payload={
                    "run_id": spawned.id,
                    "state": spawned.state,
                    "agent_id": spawned.agent_id,
                    "session_id": topic_session.id,
                    "topic_title": topic_session.title,
                    "dispatched_by_run_id": ctx.run_id,
                },
                redis_enabled=redis_enabled,
            )
            await db.commit()
            await notify_worker_wakeup("space_run_created", redis_enabled=redis_enabled)
            await drain_space_events(db, redis_enabled=redis_enabled)

        return _dump(
            {
                "run_id": spawned.id,
                "session_id": topic_session.id,
                "thread_id": topic_session.thread_id,
                "topic_title": topic_session.title,
                "agent_id": spawned.agent_id,
                "state": spawned.state,
            }
        )

    return make_native_tool(
        name=DISPATCH_SPACE_TASK_ENTRY.model_name,
        description=DISPATCH_SPACE_TASK_ENTRY.description,
        handler=_run,
        args_model=_DispatchSpaceTaskArgs,
        base_context=context,
    )


def _make_update_queued_space_task_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        run_id: str = str(args["run_id"]).strip()
        input_text: str = str(args["input_text"]).strip()
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False

        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None or not current_run.space_id:
                raise ModelRetry("当前运行不在协作空间内")
            if current_run.trigger_source == RunTriggerSource.AMBIENT.value:
                raise ModelRetry("当前为未显式 @ 的智能感知主动协助模式，禁止修改或取消群任务；请提醒成员显式 @群助手 确认后再执行")
            target = await db.scalar(
                select(AgentRun).where(
                    AgentRun.id == run_id,
                    AgentRun.space_id == current_run.space_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                )
            )
            if target is None:
                raise ModelRetry(f"未在当前协作空间找到任务 {run_id}")
            access = await evaluate_space_run_access(db, target, int(current_run.triggered_by_user_id or current_run.owner_id))
            if not access.can_cancel:
                raise ModelRetry("当前发言成员无权修改或取消他人发起的空间任务（仅任务发起人、空间群主/管理员或对应智能体授权人可操作）")
            try:
                updated = await update_queued_run_input(db, run_id, input_text=input_text)
            except (RunNotFoundError, RunConflictError) as exc:
                raise ModelRetry(str(exc)) from None
            queue_space_event(
                db,
                current_run.space_id,
                "run.state",
                payload={"run_id": updated.id, "state": updated.state, "agent_id": updated.agent_id, "updated_queued": True},
                redis_enabled=redis_enabled,
            )
            await db.commit()
            await drain_space_events(db, redis_enabled=redis_enabled)

        return _dump({"run_id": updated.id, "state": updated.state, "version": updated.version, "updated": True})

    return make_native_tool(
        name=UPDATE_QUEUED_SPACE_TASK_ENTRY.model_name,
        description=UPDATE_QUEUED_SPACE_TASK_ENTRY.description,
        handler=_run,
        args_model=_UpdateQueuedSpaceTaskArgs,
        base_context=context,
    )


def _make_cancel_space_task_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        run_id: str = str(args["run_id"]).strip()
        if run_id == ctx.run_id:
            raise ModelRetry("不能取消当前正在执行的自身任务")
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False

        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None or not current_run.space_id:
                raise ModelRetry("当前运行不在协作空间内")
            if current_run.trigger_source == RunTriggerSource.AMBIENT.value:
                raise ModelRetry("当前为未显式 @ 的智能感知主动协助模式，禁止修改或取消群任务；请提醒成员显式 @群助手 确认后再执行")
            target = await db.scalar(
                select(AgentRun).where(
                    AgentRun.id == run_id,
                    AgentRun.space_id == current_run.space_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                )
            )
            if target is None:
                raise ModelRetry(f"未在当前协作空间找到任务 {run_id}")
            access = await evaluate_space_run_access(db, target, int(current_run.triggered_by_user_id or current_run.owner_id))
            if not access.can_cancel:
                raise ModelRetry("当前发言成员无权修改或取消他人发起的空间任务（仅任务发起人、空间群主/管理员或对应智能体授权人可操作）")
            try:
                cancelled = await request_cancel_by_system(db, target.id)
            except (RunNotFoundError, RunConflictError) as exc:
                raise ModelRetry(str(exc)) from None
            queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
            await db.commit()
            await drain_run_notifications(db, redis_enabled=redis_enabled)
            await drain_space_events(db, redis_enabled=redis_enabled)

        return _dump({"run_id": cancelled.id, "state": cancelled.state, "cancelled": True})

    return make_native_tool(
        name=CANCEL_SPACE_TASK_ENTRY.model_name,
        description=CANCEL_SPACE_TASK_ENTRY.description,
        handler=_run,
        args_model=_CancelSpaceTaskArgs,
        base_context=context,
    )


class SpaceTaskToolSource:
    """仅向协作空间内置「群助手」交互式主运行开放的空间任务编排工具源。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        LIST_SPACE_TASKS_ENTRY,
        DISPATCH_SPACE_TASK_ENTRY,
        UPDATE_QUEUED_SPACE_TASK_ENTRY,
        CANCEL_SPACE_TASK_ENTRY,
    )

    async def specs(self, _db: Any, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if (
            not supports_tools(context.model)
            or run.space_id is None
            or run.agent_id is not None
            or run.parent_run_id is not None
            or run.automation_id is not None
        ):
            return ()
        list_spec = ToolSpec(
            name=LIST_SPACE_TASKS_ENTRY.model_name,
            factory=_make_list_space_tasks_tool,
            enabled=lambda current: current.id == run.id,
            requires_approval=False,
            effect=ToolEffect.READ,
            recovery=RecoveryPolicy.SAFE,
            call_kind=RunCallKind.TOOL,
            display_name=LIST_SPACE_TASKS_ENTRY.display_name,
            prompt_fragment=SPACE_TASK_PROMPT_FRAGMENT,
            prompt_group="spaces",
        )
        dispatch_spec = ToolSpec(
            name=DISPATCH_SPACE_TASK_ENTRY.model_name,
            factory=_make_dispatch_space_task_tool,
            enabled=lambda current: current.id == run.id,
            requires_approval=False,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
            policy_verified=True,
            call_kind=RunCallKind.TOOL,
            display_name=DISPATCH_SPACE_TASK_ENTRY.display_name,
        )
        if run.trigger_source == RunTriggerSource.AMBIENT.value:
            return (list_spec, dispatch_spec)
        return (
            list_spec,
            dispatch_spec,
            ToolSpec(
                name=UPDATE_QUEUED_SPACE_TASK_ENTRY.model_name,
                factory=_make_update_queued_space_task_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                policy_verified=True,
                call_kind=RunCallKind.TOOL,
                display_name=UPDATE_QUEUED_SPACE_TASK_ENTRY.display_name,
            ),
            ToolSpec(
                name=CANCEL_SPACE_TASK_ENTRY.model_name,
                factory=_make_cancel_space_task_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                policy_verified=True,
                call_kind=RunCallKind.TOOL,
                display_name=CANCEL_SPACE_TASK_ENTRY.display_name,
            ),
        )
