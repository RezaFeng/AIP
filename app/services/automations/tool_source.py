# -*- coding: utf-8 -*-
"""会话内自动化管理工具插件（AutomationToolSource）：仅向交互式主运行开放防套娃。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
import json
from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationApprovalPolicy, AutomationSessionMode, AutomationTriggerType
from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect
from app.core.registry import PluginSlot
from app.core.settings import AutomationSettings
from app.models.run import AgentRun
from app.schemas.automation import AutomationCreateIn, AutomationCreateOut, AutomationOut, AutomationPageOut, AutomationUpdateIn
from app.services.auth.authorization import ToolDefinition
from app.services.automations.service import (
    create_automation,
    delete_automation,
    list_automations,
    pause_automation,
    resume_automation,
    update_automation,
)
from app.services.automations.spec import DEFAULT_TIMEZONE, build_automation_tool_preview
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
    "- 定时/周期/一次性/Webhook 自动任务优先使用 `list_automations` / `create_automation` / `update_automation` / `toggle_automation` / `delete_automation`。\n"
    "- 创建前补齐名称、触发规则（`once` 完整 ISO 时间，`cron` 5 段表达式，`interval` `every_minutes >= 5`，`webhook` `auth_mode`）与自包含 `prompt`。\n"
    "- 切勿在对话中索要或编造 Webhook 密钥；创建后引导用户前往详情页生成或轮换一次性密钥。"
)


class SpaceAutomationToolBridge(Protocol):
    """协作空间对话内自动化工具桥接协议（由 spaces 域单向注册）。"""

    async def list_items(self, db: AsyncSession, space_id: str, actor_id: int, search: str | None = None) -> AutomationPageOut: ...
    async def create_item(
        self, db: AsyncSession, space_id: str, body: AutomationCreateIn, actor_id: int, settings: AutomationSettings, generate_secret_now: bool = True
    ) -> AutomationCreateOut: ...
    async def update_item(
        self, db: AsyncSession, space_id: str, automation_id: str, body: AutomationUpdateIn, actor_id: int, settings: AutomationSettings
    ) -> AutomationOut: ...
    async def toggle_item(
        self, db: AsyncSession, space_id: str, automation_id: str, action: Literal["pause", "resume"], actor_id: int
    ) -> AutomationOut: ...
    async def delete_item(self, db: AsyncSession, space_id: str, automation_id: str, actor_id: int) -> None: ...


_SPACE_AUTOMATION_TOOL_BRIDGE: PluginSlot[SpaceAutomationToolBridge] = PluginSlot("automations.tool_source.space_automation_tool_bridge")


def register_space_automation_tool_bridge(bridge: SpaceAutomationToolBridge | None) -> None:
    _SPACE_AUTOMATION_TOOL_BRIDGE.set(bridge)


def _require_space_bridge() -> SpaceAutomationToolBridge:
    bridge = _SPACE_AUTOMATION_TOOL_BRIDGE.get()
    if bridge is None:
        raise ModelRetry("协作空间自动化服务尚未初始化，暂不可用")
    return bridge


def _space_detail_path(space_id: str) -> str:
    return f"/spaces/{space_id}?panel=automations"


def _dump(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


LIST_AUTOMATIONS_ENTRY = ToolCatalogEntry("list_automations", "查看自动化列表", "查询当前用户已创建的自动化规则列表与状态", tier="system")
CREATE_AUTOMATION_ENTRY = ToolCatalogEntry("create_automation", "创建自动化规则", "在用户确认后创建新的定时、间隔、一次性或 Webhook 自动化规则", tier="system")
UPDATE_AUTOMATION_ENTRY = ToolCatalogEntry("update_automation", "更新自动化规则", "在用户确认后修改已有自动化规则的名称、触发计划或执行指令", tier="system")
TOGGLE_AUTOMATION_ENTRY = ToolCatalogEntry("toggle_automation", "暂停或恢复自动化", "在用户确认后暂停或恢复指定自动化规则", tier="system")
DELETE_AUTOMATION_ENTRY = ToolCatalogEntry("delete_automation", "删除自动化规则", "在用户确认后删除指定自动化规则", tier="system")


class _ListAutomationsArgs(BaseModel):
    search: str | None = Field(default=None, description="按名称或指令关键词筛选")
    current_project_only: bool = Field(default=False, description="为 true 时仅列出当前对话所属项目工作区内的自动化规则")


class _CreateAutomationArgs(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="自动化名称")
    prompt: str = Field(min_length=1, max_length=16384, description="触发时下发给智能体的自包含执行指令")
    trigger_type: Literal["once", "cron", "interval", "webhook"] = Field(description="触发类型：once / cron / interval / webhook")
    trigger_config: dict[str, Any] = Field(default_factory=dict, description="触发配置对象")
    timezone: str = Field(default=DEFAULT_TIMEZONE, description="IANA 时区，默认 Asia/Shanghai")
    agent_id: int | None = Field(default=None, description="可选目标专职智能体 ID")
    session_mode: Literal["fresh", "reuse"] = Field(default="fresh", description="会话模式：fresh 或 reuse")
    description: str | None = Field(default=None, max_length=512, description="可选补充说明")
    project_id: str | None = Field(default=None, max_length=36, description="可选归属项目工作区 ID")
    use_default_workspace: bool = Field(default=False, description="为 true 时强制创建在默认工作区")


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


async def run_fenced_tool_db_mutation(
    ctx: ToolContext,
    display_name: str,
    fn: Callable[[AsyncSession, AgentRun, int, int], Awaitable[dict[str, Any]]],
) -> str:
    """统一执行带尝试围栏（CAS commit）与权限拒绝检查的自动化写工具事务。"""
    if denial := ctx.authorized_denial_json(display_name):
        return denial
    principal = ctx.authoritative_principal()
    owner_id = int(principal.run_owner_id) if principal is not None else int(ctx.owner_id)
    try:
        async with ctx.sessions() as db:
            current_run, expected_attempt = await ctx.require_active_attempt(
                db,
                enabled=lambda cur: cur.id == ctx.run_id and cur.parent_run_id is None and cur.automation_id is None,
            )
            actor_id = int(principal.initiator_user_id) if principal is not None else int(current_run.triggered_by_user_id or owner_id)
            orig_commit = db.commit

            async def _fenced_commit() -> None:
                await ctx.verify_attempt_before_commit(db, expected_attempt)
                await orig_commit()

            setattr(db, "commit", _fenced_commit)
            try:
                result = await fn(db, current_run, owner_id, actor_id)
            finally:
                delattr(db, "commit")
    except CustomException as exc:
        raise ModelRetry(str(exc.detail)) from None
    return _dump(result)


def _detail_path(item_id: str, space_id: str | None) -> str:
    return _space_detail_path(space_id) if space_id is not None else f"/automations/{item_id}"


def _make_list_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        try:
            async with ctx.sessions() as db:
                current_run = await db.get(AgentRun, ctx.run_id)
                if current_run is not None and current_run.space_id is not None:
                    sid = current_run.space_id
                    page = await _require_space_bridge().list_items(db, sid, int(current_run.triggered_by_user_id or ctx.owner_id), args["search"])
                    dpath = _space_detail_path(sid)
                    return _dump(
                        {
                            "total": page.total,
                            "items": [
                                {
                                    "id": i.id, "name": i.name, "space_id": sid, "state": i.state.value,
                                    "trigger_type": i.trigger_type.value, "schedule_summary": i.schedule_summary,
                                    "next_run_at": i.next_run_at.isoformat() if i.next_run_at else None,
                                    "agent_name": i.agent_name, "detail_path": dpath,
                                }
                                for i in page.items
                            ],
                        }
                    )
                project_id: str | None = None
                if args["current_project_only"]:
                    if current_run is None or current_run.project_id is None:
                        return _dump({"total": 0, "items": []})
                    project_id = current_run.project_id
                page = await list_automations(db, ctx.owner_id, project_id=project_id, search=args["search"], page=1, page_size=50)
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        return _dump(
            {
                "total": page.total,
                "items": [
                    {
                        "id": i.id, "name": i.name, "project_id": i.project_id, "project_name": i.project_name,
                        "state": i.state.value, "trigger_type": i.trigger_type.value, "schedule_summary": i.schedule_summary,
                        "next_run_at": i.next_run_at.isoformat() if i.next_run_at else None,
                        "agent_name": i.agent_name, "detail_path": f"/automations/{i.id}",
                    }
                    for i in page.items
                ],
            }
        )

    return make_native_tool(
        name=LIST_AUTOMATIONS_ENTRY.model_name, description=LIST_AUTOMATIONS_ENTRY.description,
        handler=_run, args_model=_ListAutomationsArgs, base_context=context,
    )


def _make_create_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        async def _op(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int) -> dict[str, Any]:
            t_type = str(args["trigger_type"])
            is_space = run.space_id is not None
            proj_id = None if (is_space or args["use_default_workspace"]) else (args["project_id"] if args["project_id"] is not None else run.project_id)
            body = AutomationCreateIn(
                name=args["name"],
                description=args["description"],
                prompt=args["prompt"],
                agent_id=(args["agent_id"] if args["agent_id"] is not None else (run.agent_id if is_space else None)),
                trigger_type=AutomationTriggerType(t_type),
                trigger_config=args["trigger_config"] or {},
                timezone=args["timezone"],
                session_mode=AutomationSessionMode(args["session_mode"]),
                approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL,
                source_session_id=None if is_space else run.session_id,
                project_id=proj_id,
            )
            if is_space:
                assert run.space_id is not None
                created = await _require_space_bridge().create_item(db, run.space_id, body, actor_id, ctx.settings.automation, t_type != "webhook")
            else:
                created = await create_automation(db, body, owner_id, settings=ctx.settings.automation, generate_secret_now=(t_type != "webhook"))
            dpath = _detail_path(created.id, run.space_id)
            payload: dict[str, Any] = {
                "id": created.id, "name": created.name, "state": created.state.value,
                "trigger_type": created.trigger_type.value, "schedule_summary": created.schedule_summary,
                "next_run_at": created.next_run_at.isoformat() if created.next_run_at else None, "detail_path": dpath,
            }
            if created.trigger_type == AutomationTriggerType.WEBHOOK:
                payload["webhook_notice"] = f"Webhook 自动化已创建。出于安全原因，回调密钥不会出现在对话中，请前往 {dpath} 生成并复制一次性密钥。"
            return payload

        return await run_fenced_tool_db_mutation(ctx, CREATE_AUTOMATION_ENTRY.display_name, _op)

    return make_native_tool(
        name=CREATE_AUTOMATION_ENTRY.model_name, description=CREATE_AUTOMATION_ENTRY.description,
        handler=_run, args_model=_CreateAutomationArgs, base_context=context,
    )


def _make_update_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        async def _op(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int) -> dict[str, Any]:
            raw = {k: args[k] for k in ("name", "prompt", "trigger_config", "timezone") if args[k] is not None}
            if args["trigger_type"] is not None:
                raw["trigger_type"] = AutomationTriggerType(args["trigger_type"])
            if args["session_mode"] is not None:
                raw["session_mode"] = AutomationSessionMode(args["session_mode"])
            body = AutomationUpdateIn(**raw)
            if run.space_id is not None:
                updated = await _require_space_bridge().update_item(db, run.space_id, args["automation_id"], body, actor_id, ctx.settings.automation)
            else:
                updated = await update_automation(db, args["automation_id"], body, owner_id, settings=ctx.settings.automation)
            return {
                "id": updated.id, "name": updated.name, "state": updated.state.value,
                "schedule_summary": updated.schedule_summary,
                "next_run_at": updated.next_run_at.isoformat() if updated.next_run_at else None,
                "detail_path": _detail_path(updated.id, run.space_id),
            }

        return await run_fenced_tool_db_mutation(ctx, UPDATE_AUTOMATION_ENTRY.display_name, _op)

    return make_native_tool(
        name=UPDATE_AUTOMATION_ENTRY.model_name, description=UPDATE_AUTOMATION_ENTRY.description,
        handler=_run, args_model=_UpdateAutomationArgs, base_context=context,
    )


def _make_toggle_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        async def _op(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int) -> dict[str, Any]:
            aid, action = args["automation_id"], args["action"]
            if run.space_id is not None:
                updated = await _require_space_bridge().toggle_item(db, run.space_id, aid, action, actor_id)
            else:
                updated = await (pause_automation(db, aid, owner_id) if action == "pause" else resume_automation(db, aid, owner_id))
            return {
                "id": updated.id, "name": updated.name, "state": updated.state.value,
                "next_run_at": updated.next_run_at.isoformat() if updated.next_run_at else None,
                "detail_path": _detail_path(updated.id, run.space_id),
            }

        return await run_fenced_tool_db_mutation(ctx, TOGGLE_AUTOMATION_ENTRY.display_name, _op)

    return make_native_tool(
        name=TOGGLE_AUTOMATION_ENTRY.model_name, description=TOGGLE_AUTOMATION_ENTRY.description,
        handler=_run, args_model=_ToggleAutomationArgs, base_context=context,
    )


def _make_delete_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        async def _op(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int) -> dict[str, Any]:
            aid = args["automation_id"]
            if run.space_id is not None:
                await _require_space_bridge().delete_item(db, run.space_id, aid, actor_id)
                return {"deleted": True, "automation_id": aid, "detail_path": _space_detail_path(run.space_id)}
            await delete_automation(db, aid, owner_id)
            return {"deleted": True, "automation_id": aid}

        return await run_fenced_tool_db_mutation(ctx, DELETE_AUTOMATION_ENTRY.display_name, _op)

    return make_native_tool(
        name=DELETE_AUTOMATION_ENTRY.model_name, description=DELETE_AUTOMATION_ENTRY.description,
        handler=_run, args_model=_DeleteAutomationArgs, base_context=context,
    )


def make_automation_preview_provider(tool_name: str):
    return lambda args: build_automation_tool_preview(tool_name, args)


_TOOL_TABLE: tuple[tuple[ToolCatalogEntry, Callable[[ToolContext], Tool[Any]], bool], ...] = (
    (LIST_AUTOMATIONS_ENTRY, _make_list_tool, False),
    (CREATE_AUTOMATION_ENTRY, _make_create_tool, True),
    (UPDATE_AUTOMATION_ENTRY, _make_update_tool, True),
    (TOGGLE_AUTOMATION_ENTRY, _make_toggle_tool, True),
    (DELETE_AUTOMATION_ENTRY, _make_delete_tool, True),
)


class AutomationToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = tuple(entry for entry, _fn, _is_w in _TOOL_TABLE)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or run.parent_run_id is not None or run.automation_id is not None:
            return ()
        tier = context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run)
        resource_id = run.space_id or run.project_id or str(run.owner_id)
        return tuple(
            build_tool_spec(
                ToolDefinition(
                    name=entry.model_name,
                    effect=ToolEffect.WRITE if is_write else ToolEffect.READ,
                    recovery=RecoveryPolicy.MANUAL if is_write else RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.TOOL,
                    display_name=entry.display_name,
                    prompt_fragment=None if is_write else AUTOMATION_PROMPT_FRAGMENT,
                    prompt_group=None if is_write else "automations",
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=is_write,
                ),
                factory=factory,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=tier,
                resource_type="automation",
                resource_id=resource_id,
            )
            for entry, factory, is_write in _TOOL_TABLE
        )
