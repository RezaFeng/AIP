# -*- coding: utf-8 -*-
"""会话内自动化管理工具插件（AutomationToolSource）：仅向交互式主运行开放防套娃，写操作默认审批确认且严防越权与泄密。"""

from __future__ import annotations

from collections.abc import Sequence
import json
from typing import Any, Literal

from langchain_core.tools import BaseTool, StructuredTool, ToolException
from pydantic import BaseModel, Field

from app.core.custom_exception import CustomException

from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationSessionMode,
    AutomationTriggerType,
)
from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.run import AgentRun
from app.schemas.automation import AutomationCreateIn, AutomationUpdateIn
from app.services.automations.service import (
    create_automation,
    delete_automation,
    get_owned_automation,
    list_automations,
    pause_automation,
    resume_automation,
    update_automation,
)
from app.services.automations.spec import DEFAULT_TIMEZONE, build_automation_tool_preview
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    supports_tools,
)

AUTOMATION_PROMPT_FRAGMENT = (
    "## 自动化任务工具使用指南\n"
    "- 当用户希望定时、周期、一次性提醒或通过 Webhook 自动运行任务时，优先使用 "
    "`list_automations` / `create_automation` / `update_automation` / `toggle_automation` / `delete_automation`。\n"
    "- 创建前请补齐清晰的名称、触发规则（`once` 需完整 ISO 时间，`cron` 需 5 段表达式，"
    "`interval` 需 `every_minutes >= 5`，`webhook` 需 `auth_mode`）以及自包含的执行指令（`prompt`）。\n"
    "- 所有写操作均会向用户展示确认卡片，经用户确认后才会落库生效；"
    "切勿在对话中索要或编造 Webhook 密钥，创建后引导用户前往自动化详情页查看或轮换一次性密钥。"
)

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
    agent_id: int | None = Field(default=None, description="可选目标专职智能体 ID；留空使用平台默认主控")
    session_mode: Literal["fresh", "reuse"] = Field(default="fresh", description="会话模式：fresh 每次新会话，reuse 复用专属会话")
    description: str | None = Field(default=None, max_length=512, description="可选补充说明")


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


def _make_list_tool(context: ToolContext) -> BaseTool:
    async def _run(search: str | None = None) -> str:
        async with context.sessions() as db:
            page = await list_automations(db, context.owner_id, search=search, page=1, page_size=50)
        return _dump(
            {
                "total": page.total,
                "items": [
                    {
                        "id": item.id,
                        "name": item.name,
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

    tool = StructuredTool.from_function(
        coroutine=_run,
        name=LIST_AUTOMATIONS_ENTRY.model_name,
        description=LIST_AUTOMATIONS_ENTRY.description,
        args_schema=_ListAutomationsArgs,
    )
    tool.handle_tool_error = True
    return tool


def _make_create_tool(context: ToolContext) -> BaseTool:
    async def _run(
        name: str,
        prompt: str,
        trigger_type: Literal["once", "cron", "interval", "webhook"],
        trigger_config: dict[str, Any] | None = None,
        timezone: str = DEFAULT_TIMEZONE,
        agent_id: int | None = None,
        session_mode: Literal["fresh", "reuse"] = "fresh",
        description: str | None = None,
    ) -> str:
        try:
            async with context.sessions() as db:
                current_run = await db.get(AgentRun, context.run_id)
                source_session_id = current_run.session_id if current_run is not None else None
                body = AutomationCreateIn(
                    name=name,
                    description=description,
                    prompt=prompt,
                    agent_id=agent_id,
                    trigger_type=AutomationTriggerType(trigger_type),
                    trigger_config=trigger_config or {},
                    timezone=timezone,
                    session_mode=AutomationSessionMode(session_mode),
                    approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL,
                    source_session_id=source_session_id,
                )
                # 安全红线：对话内创建的 Webhook 自动化不在 LLM 上下文中生成或回传明文密钥
                created = await create_automation(
                    db,
                    body,
                    context.owner_id,
                    settings=context.settings.automation,
                    generate_secret_now=(trigger_type != "webhook"),
                )
        except CustomException as exc:
            raise ToolException(str(exc.detail)) from None
        payload: dict[str, Any] = {
            "id": created.id,
            "name": created.name,
            "state": created.state.value,
            "trigger_type": created.trigger_type.value,
            "schedule_summary": created.schedule_summary,
            "next_run_at": created.next_run_at.isoformat() if created.next_run_at else None,
            "detail_path": f"/automations/{created.id}",
        }
        if created.trigger_type == AutomationTriggerType.WEBHOOK:
            payload["webhook_notice"] = (
                f"Webhook 自动化已创建。出于安全原因，回调密钥不会出现在对话中，请前往 /automations/{created.id} 生成并复制一次性密钥。"
            )
        return _dump(payload)

    tool = StructuredTool.from_function(
        coroutine=_run,
        name=CREATE_AUTOMATION_ENTRY.model_name,
        description=CREATE_AUTOMATION_ENTRY.description,
        args_schema=_CreateAutomationArgs,
    )
    tool.handle_tool_error = True
    return tool


def _make_update_tool(context: ToolContext) -> BaseTool:
    async def _run(
        automation_id: str,
        name: str | None = None,
        prompt: str | None = None,
        trigger_type: Literal["once", "cron", "interval", "webhook"] | None = None,
        trigger_config: dict[str, Any] | None = None,
        timezone: str | None = None,
        session_mode: Literal["fresh", "reuse"] | None = None,
    ) -> str:
        try:
            async with context.sessions() as db:
                current = await get_owned_automation(db, automation_id, context.owner_id)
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
                updated = await update_automation(
                    db,
                    automation_id,
                    AutomationUpdateIn(**raw_updates),
                    context.owner_id,
                    expected_version=current.version,
                    settings=context.settings.automation,
                )
        except CustomException as exc:
            raise ToolException(str(exc.detail)) from None
        return _dump(
            {
                "id": updated.id,
                "name": updated.name,
                "state": updated.state.value,
                "schedule_summary": updated.schedule_summary,
                "next_run_at": updated.next_run_at.isoformat() if updated.next_run_at else None,
                "detail_path": f"/automations/{updated.id}",
            }
        )

    tool = StructuredTool.from_function(
        coroutine=_run,
        name=UPDATE_AUTOMATION_ENTRY.model_name,
        description=UPDATE_AUTOMATION_ENTRY.description,
        args_schema=_UpdateAutomationArgs,
    )
    tool.handle_tool_error = True
    return tool


def _make_toggle_tool(context: ToolContext) -> BaseTool:
    async def _run(automation_id: str, action: Literal["pause", "resume"]) -> str:
        try:
            async with context.sessions() as db:
                current = await get_owned_automation(db, automation_id, context.owner_id)
                if action == "pause":
                    updated = await pause_automation(db, automation_id, context.owner_id, expected_version=current.version)
                else:
                    updated = await resume_automation(db, automation_id, context.owner_id, expected_version=current.version)
        except CustomException as exc:
            raise ToolException(str(exc.detail)) from None
        return _dump(
            {
                "id": updated.id,
                "name": updated.name,
                "state": updated.state.value,
                "next_run_at": updated.next_run_at.isoformat() if updated.next_run_at else None,
                "detail_path": f"/automations/{updated.id}",
            }
        )

    tool = StructuredTool.from_function(
        coroutine=_run,
        name=TOGGLE_AUTOMATION_ENTRY.model_name,
        description=TOGGLE_AUTOMATION_ENTRY.description,
        args_schema=_ToggleAutomationArgs,
    )
    tool.handle_tool_error = True
    return tool


def _make_delete_tool(context: ToolContext) -> BaseTool:
    async def _run(automation_id: str) -> str:
        try:
            async with context.sessions() as db:
                current = await get_owned_automation(db, automation_id, context.owner_id)
                await delete_automation(db, automation_id, context.owner_id, expected_version=current.version)
        except CustomException as exc:
            raise ToolException(str(exc.detail)) from None
        return _dump({"deleted": True, "automation_id": automation_id})

    tool = StructuredTool.from_function(
        coroutine=_run,
        name=DELETE_AUTOMATION_ENTRY.model_name,
        description=DELETE_AUTOMATION_ENTRY.description,
        args_schema=_DeleteAutomationArgs,
    )
    tool.handle_tool_error = True
    return tool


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

    async def specs(self, _db: Any, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        # 防套娃硬红线：仅向人类发起的交互式主运行开放；子代理与自动化运行自身一律不装配
        if not supports_tools(context.model) or run.parent_run_id is not None or run.automation_id is not None:
            return ()
        return (
            ToolSpec(
                name=LIST_AUTOMATIONS_ENTRY.model_name,
                factory=_make_list_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.TOOL,
                display_name=LIST_AUTOMATIONS_ENTRY.display_name,
                prompt_fragment=AUTOMATION_PROMPT_FRAGMENT,
                prompt_group="automations",
            ),
            ToolSpec(
                name=CREATE_AUTOMATION_ENTRY.model_name,
                factory=_make_create_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name=CREATE_AUTOMATION_ENTRY.display_name,
            ),
            ToolSpec(
                name=UPDATE_AUTOMATION_ENTRY.model_name,
                factory=_make_update_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name=UPDATE_AUTOMATION_ENTRY.display_name,
            ),
            ToolSpec(
                name=TOGGLE_AUTOMATION_ENTRY.model_name,
                factory=_make_toggle_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name=TOGGLE_AUTOMATION_ENTRY.display_name,
            ),
            ToolSpec(
                name=DELETE_AUTOMATION_ENTRY.model_name,
                factory=_make_delete_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name=DELETE_AUTOMATION_ENTRY.display_name,
            ),
        )
