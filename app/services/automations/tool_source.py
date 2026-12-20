# -*- coding: utf-8 -*-
"""会话内自动化管理工具插件（AutomationToolSource）：仅向交互式主运行开放防套娃，写操作默认审批确认且严防越权与泄密。"""

from __future__ import annotations

from collections.abc import Sequence
import json
from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationSessionMode,
    AutomationTriggerType,
)
from app.core.registry import PluginSlot
from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect
from app.core.settings import AutomationSettings
from app.models.run import AgentRun
from app.schemas.automation import (
    AutomationCreateIn,
    AutomationCreateOut,
    AutomationOut,
    AutomationPageOut,
    AutomationUpdateIn,
)
from app.services.automations.service import (
    create_automation,
    delete_automation,
    list_automations,
    pause_automation,
    resume_automation,
    update_automation,
)
from app.services.automations.spec import DEFAULT_TIMEZONE, build_automation_tool_preview
from app.services.auth.authorization import ToolDefinition
from app.services.tools.bindings import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    build_tool_spec,
    make_native_tool,
    resolve_run_access_tier,
    supports_tools,
)

AUTOMATION_PROMPT_FRAGMENT = (
    "## 自动化任务工具使用指南\n"
    "- 当用户希望定时、周期、一次性提醒或通过 Webhook 自动运行任务时，优先使用 "
    "`list_automations` / `create_automation` / `update_automation` / `toggle_automation` / `delete_automation`。\n"
    "- 创建前请补齐清晰的名称、触发规则（`once` 需完整 ISO 时间，`cron` 需 5 段表达式，"
    "`interval` 需 `every_minutes >= 5`，`webhook` 需 `auth_mode`）以及自包含的执行指令（`prompt`）。\n"
    "- 受控写模式下写操作会向审批人展示确认卡片，自动审批模式下将直接落库生效；"
    "切勿在对话中索要或编造 Webhook 密钥，创建后引导用户前往自动化详情页查看或轮换一次性密钥。"
)


class SpaceAutomationToolBridge(Protocol):
    """协作空间对话内自动化工具桥接协议（由 spaces 域单向注册，保持 automations 域零反向依赖）。"""

    async def list_items(
        self,
        db: AsyncSession,
        space_id: str,
        actor_id: int,
        search: str | None = None,
    ) -> AutomationPageOut: ...

    async def create_item(
        self,
        db: AsyncSession,
        space_id: str,
        body: AutomationCreateIn,
        actor_id: int,
        settings: AutomationSettings,
        generate_secret_now: bool = True,
    ) -> AutomationCreateOut: ...

    async def update_item(
        self,
        db: AsyncSession,
        space_id: str,
        automation_id: str,
        body: AutomationUpdateIn,
        actor_id: int,
        settings: AutomationSettings,
    ) -> AutomationOut: ...

    async def toggle_item(
        self,
        db: AsyncSession,
        space_id: str,
        automation_id: str,
        action: Literal["pause", "resume"],
        actor_id: int,
    ) -> AutomationOut: ...

    async def delete_item(
        self,
        db: AsyncSession,
        space_id: str,
        automation_id: str,
        actor_id: int,
        redis_enabled: bool = False,
    ) -> None: ...


_SPACE_AUTOMATION_TOOL_BRIDGE: PluginSlot[SpaceAutomationToolBridge] = PluginSlot(
    "automations.tool_source.space_automation_tool_bridge"
)


def register_space_automation_tool_bridge(bridge: SpaceAutomationToolBridge | None) -> None:
    """由 spaces 域注册协作空间自动化工具桥接器。"""
    _SPACE_AUTOMATION_TOOL_BRIDGE.set(bridge)


def _require_space_bridge() -> SpaceAutomationToolBridge:
    bridge = _SPACE_AUTOMATION_TOOL_BRIDGE.get()
    if bridge is None:
        raise ModelRetry("协作空间自动化服务尚未初始化，暂不可用")
    return bridge


def _space_detail_path(space_id: str) -> str:
    return f"/spaces/{space_id}?panel=automations"


LIST_AUTOMATIONS_ENTRY = ToolCatalogEntry(
    model_name="list_automations",
    display_name="查看自动化列表",
    description="查询当前用户已创建的自动化规则列表与状态",
    tier="system",
)
CREATE_AUTOMATION_ENTRY = ToolCatalogEntry(
    model_name="create_automation",
    display_name="创建自动化规则",
    description="在用户确认后创建一条新的定时、间隔、一次性或 Webhook 自动化规则",
    tier="system",
)
UPDATE_AUTOMATION_ENTRY = ToolCatalogEntry(
    model_name="update_automation",
    display_name="更新自动化规则",
    description="在用户确认后修改已有自动化规则的名称、触发计划或执行指令",
    tier="system",
)
TOGGLE_AUTOMATION_ENTRY = ToolCatalogEntry(
    model_name="toggle_automation",
    display_name="暂停或恢复自动化",
    description="在用户确认后暂停或恢复指定自动化规则",
    tier="system",
)
DELETE_AUTOMATION_ENTRY = ToolCatalogEntry(
    model_name="delete_automation",
    display_name="删除自动化规则",
    description="在用户确认后删除指定自动化规则",
    tier="system",
)


class _ListAutomationsArgs(BaseModel):
    search: str | None = Field(default=None, description="按名称或指令关键词筛选")
    current_project_only: bool = Field(default=False, description="为 true 时仅列出当前对话所属项目工作区内的自动化规则")


class _CreateAutomationArgs(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="自动化名称")
    prompt: str = Field(min_length=1, max_length=16384, description="触发时下发给智能体的自包含执行指令")
    trigger_type: Literal["once", "cron", "interval", "webhook"] = Field(description="触发类型：once / cron / interval / webhook")
    trigger_config: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "触发配置：once 传 {'run_at':'2026-12-12T09:00:00'}，cron 传 {'expression':'0 9 * * 1-5'}，"
            "interval 传 {'every_minutes':30}，webhook 传 {'auth_mode':'bearer_token'}"
        ),
    )
    timezone: str = Field(default=DEFAULT_TIMEZONE, description="IANA 时区，默认 Asia/Shanghai")
    agent_id: int | None = Field(default=None, description="可选目标专职智能体 ID；留空使用项目默认智能体或平台默认主控")
    session_mode: Literal["fresh", "reuse"] = Field(default="fresh", description="会话模式：fresh 每次新会话，reuse 复用专属会话")
    description: str | None = Field(default=None, max_length=512, description="可选补充说明")
    project_id: str | None = Field(default=None, max_length=36, description="可选归属项目工作区 ID；留空且未指定默认工作区时继承当前对话所属项目")
    use_default_workspace: bool = Field(default=False, description="为 true 时强制创建在默认工作区，不继承当前对话所属项目工作区")


class _UpdateAutomationArgs(BaseModel):
    automation_id: str = Field(min_length=1, max_length=36, description="要修改的自动化规则 ID")
    name: str | None = Field(default=None, min_length=1, max_length=128, description="新名称")
    prompt: str | None = Field(default=None, min_length=1, max_length=16384, description="新执行指令")
    trigger_type: Literal["once", "cron", "interval", "webhook"] | None = Field(default=None, description="新触发类型")
    trigger_config: dict[str, Any] | None = Field(default=None, description="新触发配置")
    timezone: str | None = Field(default=None, description="新时区")
    session_mode: Literal["fresh", "reuse"] | None = Field(default=None, description="新会话模式")


class _ToggleAutomationArgs(BaseModel):
    automation_id: str = Field(min_length=1, max_length=36, description="目标自动化规则 ID")
    action: Literal["pause", "resume"] = Field(description="操作类型：pause 暂停，resume 恢复")


class _DeleteAutomationArgs(BaseModel):
    automation_id: str = Field(min_length=1, max_length=36, description="要删除的自动化规则 ID")


def _dump(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _make_list_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        search: str | None = args["search"]
        current_project_only: bool = bool(args["current_project_only"])
        try:
            async with ctx.sessions() as db:
                current_run = await db.get(AgentRun, ctx.run_id)
                if current_run is not None and current_run.space_id is not None:
                    space_id = current_run.space_id
                    actor_id = int(current_run.triggered_by_user_id or ctx.owner_id)
                    page = await _require_space_bridge().list_items(db, space_id, actor_id, search)
                    detail_path = _space_detail_path(space_id)
                    return _dump(
                        {
                            "total": page.total,
                            "items": [
                                {
                                    "id": item.id,
                                    "name": item.name,
                                    "space_id": space_id,
                                    "state": item.state.value,
                                    "trigger_type": item.trigger_type.value,
                                    "schedule_summary": item.schedule_summary,
                                    "next_run_at": item.next_run_at.isoformat() if item.next_run_at else None,
                                    "agent_name": item.agent_name,
                                    "detail_path": detail_path,
                                }
                                for item in page.items
                            ],
                        }
                    )
                project_id: str | None = None
                if current_project_only:
                    if current_run is None or current_run.project_id is None:
                        return _dump({"total": 0, "items": []})
                    project_id = current_run.project_id
                page = await list_automations(
                    db,
                    ctx.owner_id,
                    project_id=project_id,
                    search=search,
                    page=1,
                    page_size=50,
                )
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        return _dump(
            {
                "total": page.total,
                "items": [
                    {
                        "id": item.id,
                        "name": item.name,
                        "project_id": item.project_id,
                        "project_name": item.project_name,
                        "state": item.state.value,
                        "trigger_type": item.trigger_type.value,
                        "schedule_summary": item.schedule_summary,
                        "next_run_at": item.next_run_at.isoformat() if item.next_run_at else None,
                        "agent_name": item.agent_name,
                        "detail_path": f"/automations/{item.id}",
                    }
                    for item in page.items
                ],
            }
        )

    return make_native_tool(
        name=LIST_AUTOMATIONS_ENTRY.model_name,
        description=LIST_AUTOMATIONS_ENTRY.description,
        handler=_run,
        args_model=_ListAutomationsArgs,
        base_context=context,
    )


def _make_create_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        if denial := ctx.authorized_denial_json(CREATE_AUTOMATION_ENTRY.display_name):
            return denial
        name: str = args["name"]
        prompt: str = args["prompt"]
        trigger_type: Literal["once", "cron", "interval", "webhook"] = args["trigger_type"]
        trigger_config: dict[str, Any] = args["trigger_config"] or {}
        timezone: str = args["timezone"]
        agent_id: int | None = args["agent_id"]
        session_mode: Literal["fresh", "reuse"] = args["session_mode"]
        description: str | None = args["description"]
        project_id: str | None = args["project_id"]
        use_default_workspace: bool = bool(args["use_default_workspace"])
        space_id: str | None = None
        principal = ctx.authoritative_principal()
        effective_owner_id = int(principal.run_owner_id) if principal is not None else int(ctx.owner_id)
        try:
            async with ctx.sessions() as db:
                current_run, expected_attempt = await ctx.require_active_attempt(
                    db,
                    enabled=lambda cur: cur.id == ctx.run_id and cur.parent_run_id is None and cur.automation_id is None,
                )
                orig_commit = db.commit

                async def _fenced_commit() -> None:
                    await ctx.verify_attempt_before_commit(db, expected_attempt)
                    await orig_commit()

                setattr(db, "commit", _fenced_commit)
                try:
                    if current_run.space_id is not None:
                        space_id = current_run.space_id
                        actor_id = (
                            int(principal.initiator_user_id)
                            if principal is not None
                            else int(current_run.triggered_by_user_id or effective_owner_id)
                        )
                        resolved_agent_id = agent_id if agent_id is not None else current_run.agent_id
                        body = AutomationCreateIn(
                            name=name,
                            description=description,
                            prompt=prompt,
                            agent_id=resolved_agent_id,
                            trigger_type=AutomationTriggerType(trigger_type),
                            trigger_config=trigger_config,
                            timezone=timezone,
                            session_mode=AutomationSessionMode(session_mode),
                            approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL,
                            source_session_id=None,
                            project_id=None,
                        )
                        created = await _require_space_bridge().create_item(
                            db,
                            space_id,
                            body,
                            actor_id,
                            ctx.settings.automation,
                            trigger_type != "webhook",
                        )
                    else:
                        source_session_id = current_run.session_id
                        resolved_project_id: str | None = None
                        if not use_default_workspace:
                            resolved_project_id = project_id if project_id is not None else current_run.project_id
                        body = AutomationCreateIn(
                            name=name,
                            description=description,
                            prompt=prompt,
                            agent_id=agent_id,
                            trigger_type=AutomationTriggerType(trigger_type),
                            trigger_config=trigger_config,
                            timezone=timezone,
                            session_mode=AutomationSessionMode(session_mode),
                            approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL,
                            source_session_id=source_session_id,
                            project_id=resolved_project_id,
                        )
                        # 安全红线：对话内创建的 Webhook 自动化不在 LLM 上下文中生成或回传明文密钥
                        created = await create_automation(
                            db,
                            body,
                            effective_owner_id,
                            settings=ctx.settings.automation,
                            generate_secret_now=(trigger_type != "webhook"),
                        )
                finally:
                    delattr(db, "commit")
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        detail_path = _space_detail_path(space_id) if space_id is not None else f"/automations/{created.id}"
        payload: dict[str, Any] = {
            "id": created.id,
            "name": created.name,
            "state": created.state.value,
            "trigger_type": created.trigger_type.value,
            "schedule_summary": created.schedule_summary,
            "next_run_at": created.next_run_at.isoformat() if created.next_run_at else None,
            "detail_path": detail_path,
        }
        if created.trigger_type == AutomationTriggerType.WEBHOOK:
            payload["webhook_notice"] = f"Webhook 自动化已创建。出于安全原因，回调密钥不会出现在对话中，请前往 {detail_path} 生成并复制一次性密钥。"
        return _dump(payload)

    return make_native_tool(
        name=CREATE_AUTOMATION_ENTRY.model_name,
        description=CREATE_AUTOMATION_ENTRY.description,
        handler=_run,
        args_model=_CreateAutomationArgs,
        base_context=context,
    )


def _make_update_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        if denial := ctx.authorized_denial_json(UPDATE_AUTOMATION_ENTRY.display_name):
            return denial
        automation_id: str = args["automation_id"]
        name: str | None = args["name"]
        prompt: str | None = args["prompt"]
        trigger_type: Literal["once", "cron", "interval", "webhook"] | None = args["trigger_type"]
        trigger_config: dict[str, Any] | None = args["trigger_config"]
        timezone: str | None = args["timezone"]
        session_mode: Literal["fresh", "reuse"] | None = args["session_mode"]
        space_id: str | None = None
        principal = ctx.authoritative_principal()
        effective_owner_id = int(principal.run_owner_id) if principal is not None else int(ctx.owner_id)
        try:
            async with ctx.sessions() as db:
                current_run, expected_attempt = await ctx.require_active_attempt(
                    db,
                    enabled=lambda cur: cur.id == ctx.run_id and cur.parent_run_id is None and cur.automation_id is None,
                )
                orig_commit = db.commit

                async def _fenced_commit() -> None:
                    await ctx.verify_attempt_before_commit(db, expected_attempt)
                    await orig_commit()

                setattr(db, "commit", _fenced_commit)
                try:
                    raw_updates: dict[str, Any] = {}
                    if name is not None:
                        raw_updates["name"] = name
                    if prompt is not None:
                        raw_updates["prompt"] = prompt
                    if trigger_type is not None:
                        raw_updates["trigger_type"] = AutomationTriggerType(trigger_type)
                    if trigger_config is not None:
                        raw_updates["trigger_config"] = trigger_config
                    if timezone is not None:
                        raw_updates["timezone"] = timezone
                    if session_mode is not None:
                        raw_updates["session_mode"] = AutomationSessionMode(session_mode)
                    body = AutomationUpdateIn(**raw_updates)
                    if current_run.space_id is not None:
                        space_id = current_run.space_id
                        actor_id = (
                            int(principal.initiator_user_id)
                            if principal is not None
                            else int(current_run.triggered_by_user_id or effective_owner_id)
                        )
                        updated = await _require_space_bridge().update_item(
                            db,
                            space_id,
                            automation_id,
                            body,
                            actor_id,
                            ctx.settings.automation,
                        )
                    else:
                        updated = await update_automation(
                            db,
                            automation_id,
                            body,
                            effective_owner_id,
                            settings=ctx.settings.automation,
                        )
                finally:
                    delattr(db, "commit")
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        detail_path = _space_detail_path(space_id) if space_id is not None else f"/automations/{updated.id}"
        return _dump(
            {
                "id": updated.id,
                "name": updated.name,
                "state": updated.state.value,
                "schedule_summary": updated.schedule_summary,
                "next_run_at": updated.next_run_at.isoformat() if updated.next_run_at else None,
                "detail_path": detail_path,
            }
        )

    return make_native_tool(
        name=UPDATE_AUTOMATION_ENTRY.model_name,
        description=UPDATE_AUTOMATION_ENTRY.description,
        handler=_run,
        args_model=_UpdateAutomationArgs,
        base_context=context,
    )


def _make_toggle_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        if denial := ctx.authorized_denial_json(TOGGLE_AUTOMATION_ENTRY.display_name):
            return denial
        automation_id: str = args["automation_id"]
        action: Literal["pause", "resume"] = args["action"]
        space_id: str | None = None
        principal = ctx.authoritative_principal()
        effective_owner_id = int(principal.run_owner_id) if principal is not None else int(ctx.owner_id)
        try:
            async with ctx.sessions() as db:
                current_run, expected_attempt = await ctx.require_active_attempt(
                    db,
                    enabled=lambda cur: cur.id == ctx.run_id and cur.parent_run_id is None and cur.automation_id is None,
                )
                orig_commit = db.commit

                async def _fenced_commit() -> None:
                    await ctx.verify_attempt_before_commit(db, expected_attempt)
                    await orig_commit()

                setattr(db, "commit", _fenced_commit)
                try:
                    if current_run.space_id is not None:
                        space_id = current_run.space_id
                        actor_id = (
                            int(principal.initiator_user_id)
                            if principal is not None
                            else int(current_run.triggered_by_user_id or effective_owner_id)
                        )
                        updated = await _require_space_bridge().toggle_item(
                            db,
                            space_id,
                            automation_id,
                            action,
                            actor_id,
                        )
                    elif action == "pause":
                        updated = await pause_automation(db, automation_id, effective_owner_id)
                    else:
                        updated = await resume_automation(db, automation_id, effective_owner_id)
                finally:
                    delattr(db, "commit")
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        detail_path = _space_detail_path(space_id) if space_id is not None else f"/automations/{updated.id}"
        return _dump(
            {
                "id": updated.id,
                "name": updated.name,
                "state": updated.state.value,
                "next_run_at": updated.next_run_at.isoformat() if updated.next_run_at else None,
                "detail_path": detail_path,
            }
        )

    return make_native_tool(
        name=TOGGLE_AUTOMATION_ENTRY.model_name,
        description=TOGGLE_AUTOMATION_ENTRY.description,
        handler=_run,
        args_model=_ToggleAutomationArgs,
        base_context=context,
    )


def _make_delete_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        if denial := ctx.authorized_denial_json(DELETE_AUTOMATION_ENTRY.display_name):
            return denial
        automation_id: str = args["automation_id"]
        space_id: str | None = None
        principal = ctx.authoritative_principal()
        effective_owner_id = int(principal.run_owner_id) if principal is not None else int(ctx.owner_id)
        try:
            async with ctx.sessions() as db:
                current_run, expected_attempt = await ctx.require_active_attempt(
                    db,
                    enabled=lambda cur: cur.id == ctx.run_id and cur.parent_run_id is None and cur.automation_id is None,
                )
                orig_commit = db.commit

                async def _fenced_commit() -> None:
                    await ctx.verify_attempt_before_commit(db, expected_attempt)
                    await orig_commit()

                setattr(db, "commit", _fenced_commit)
                try:
                    if current_run.space_id is not None:
                        space_id = current_run.space_id
                        actor_id = (
                            int(principal.initiator_user_id)
                            if principal is not None
                            else int(current_run.triggered_by_user_id or effective_owner_id)
                        )
                        await _require_space_bridge().delete_item(
                            db,
                            space_id,
                            automation_id,
                            actor_id,
                            ctx.settings.run.redis_enabled,
                        )
                    else:
                        await delete_automation(
                            db,
                            automation_id,
                            effective_owner_id,
                            redis_enabled=ctx.settings.run.redis_enabled,
                        )
                finally:
                    delattr(db, "commit")
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        payload: dict[str, Any] = {"deleted": True, "automation_id": automation_id}
        if space_id is not None:
            payload["detail_path"] = _space_detail_path(space_id)
        return _dump(payload)

    return make_native_tool(
        name=DELETE_AUTOMATION_ENTRY.model_name,
        description=DELETE_AUTOMATION_ENTRY.description,
        handler=_run,
        args_model=_DeleteAutomationArgs,
        base_context=context,
    )


def make_automation_preview_provider(tool_name: str):
    return lambda args: build_automation_tool_preview(tool_name, args)


class AutomationToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        LIST_AUTOMATIONS_ENTRY,
        CREATE_AUTOMATION_ENTRY,
        UPDATE_AUTOMATION_ENTRY,
        TOGGLE_AUTOMATION_ENTRY,
        DELETE_AUTOMATION_ENTRY,
    )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        # 防套娃硬红线：仅向人类发起的交互式主运行开放；子代理与自动化运行自身一律不装配
        if not supports_tools(context.model) or run.parent_run_id is not None or run.automation_id is not None:
            return ()
        effective_tier = (
            context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run)
        )
        resource_id = run.space_id or run.project_id or str(run.owner_id)
        list_spec = build_tool_spec(
            ToolDefinition(
                name=LIST_AUTOMATIONS_ENTRY.model_name,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.TOOL,
                display_name=LIST_AUTOMATIONS_ENTRY.display_name,
                prompt_fragment=AUTOMATION_PROMPT_FRAGMENT,
                prompt_group="automations",
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
            ),
            factory=_make_list_tool,
            enabled=lambda current: current.id == run.id,
            run=run,
            facts=context.policy_facts,
            access_tier=effective_tier,
            resource_type="automation",
            resource_id=resource_id,
        )
        return (
            list_spec,
            build_tool_spec(
                ToolDefinition(
                    name=CREATE_AUTOMATION_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=CREATE_AUTOMATION_ENTRY.display_name,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=True,
                ),
                factory=_make_create_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="automation",
                resource_id=resource_id,
            ),
            build_tool_spec(
                ToolDefinition(
                    name=UPDATE_AUTOMATION_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=UPDATE_AUTOMATION_ENTRY.display_name,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=True,
                ),
                factory=_make_update_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="automation",
                resource_id=resource_id,
            ),
            build_tool_spec(
                ToolDefinition(
                    name=TOGGLE_AUTOMATION_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=TOGGLE_AUTOMATION_ENTRY.display_name,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=True,
                ),
                factory=_make_toggle_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="automation",
                resource_id=resource_id,
            ),
            build_tool_spec(
                ToolDefinition(
                    name=DELETE_AUTOMATION_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=DELETE_AUTOMATION_ENTRY.display_name,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=True,
                ),
                factory=_make_delete_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="automation",
                resource_id=resource_id,
            ),
        )
