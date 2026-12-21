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
import app.services.automations.service as asvc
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
    async def list_items(self, db: AsyncSession, space_id: str, actor_id: int, search: str | None = None) -> AutomationPageOut: ...
    async def create_item(
        self, db: AsyncSession, space_id: str, body: AutomationCreateIn, actor_id: int, settings: AutomationSettings, generate_secret_now: bool = True
    ) -> AutomationCreateOut: ...
    async def update_item(
        self, db: AsyncSession, space_id: str, automation_id: str, body: AutomationUpdateIn, actor_id: int, settings: AutomationSettings
    ) -> AutomationOut: ...
    async def toggle_item(self, db: AsyncSession, space_id: str, automation_id: str, action: Literal["pause", "resume"], actor_id: int) -> AutomationOut: ...
    async def delete_item(self, db: AsyncSession, space_id: str, automation_id: str, actor_id: int) -> None: ...


_BRIDGE: PluginSlot[SpaceAutomationToolBridge] = PluginSlot("automations.tool_source.space_automation_tool_bridge")


def register_space_automation_tool_bridge(bridge: SpaceAutomationToolBridge | None) -> None:
    _BRIDGE.set(bridge)


def _require_bridge() -> SpaceAutomationToolBridge:
    if (bridge := _BRIDGE.get()) is None:
        raise ModelRetry("协作空间自动化服务尚未初始化，暂不可用")
    return bridge


def _dpath(item_id: str, space_id: str | None) -> str:
    return f"/spaces/{space_id}?panel=automations" if space_id is not None else f"/automations/{item_id}"


def _dump(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


LIST_AUTOMATIONS_ENTRY = ToolCatalogEntry("list_automations", "查看自动化列表", "查询当前用户已创建的自动化规则列表与状态", tier="system")
CREATE_AUTOMATION_ENTRY = ToolCatalogEntry("create_automation", "创建自动化规则", "在用户确认后创建新的定时、间隔、一次性或 Webhook 自动化规则", tier="system")
UPDATE_AUTOMATION_ENTRY = ToolCatalogEntry("update_automation", "更新自动化规则", "在用户确认后修改已有自动化规则的名称、触发计划或执行指令", tier="system")
TOGGLE_AUTOMATION_ENTRY = ToolCatalogEntry("toggle_automation", "暂停或恢复自动化", "在用户确认后暂停或恢复指定自动化规则", tier="system")
DELETE_AUTOMATION_ENTRY = ToolCatalogEntry("delete_automation", "删除自动化规则", "在用户确认后删除指定自动化规则", tier="system")


class _ListArgs(BaseModel):
    search: str | None = Field(default=None, description="按名称或指令关键词筛选", examples=["日报"])
    current_project_only: bool = Field(default=False, description="为 true 时仅列出当前对话所属项目工作区内的自动化规则", examples=[False])


class _CreateArgs(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="自动化名称", examples=["每日早报"])
    prompt: str = Field(min_length=1, max_length=16384, description="触发时下发给智能体的自包含执行指令", examples=["汇总昨日动态"])
    trigger_type: Literal["once", "cron", "interval", "webhook"] = Field(description="触发类型：once / cron / interval / webhook", examples=["cron"])
    trigger_config: dict[str, Any] = Field(default_factory=dict, description="触发配置对象", examples=[{"expression": "0 9 * * 1-5"}])
    timezone: str = Field(default=DEFAULT_TIMEZONE, description="IANA 时区，默认 Asia/Shanghai", examples=[DEFAULT_TIMEZONE])
    agent_id: int | None = Field(default=None, description="可选目标专职智能体 ID", examples=[None])
    session_mode: Literal["fresh", "reuse"] = Field(default="fresh", description="会话模式：fresh 或 reuse", examples=["fresh"])
    description: str | None = Field(default=None, max_length=512, description="可选补充说明", examples=[None])
    project_id: str | None = Field(default=None, max_length=36, description="可选归属项目工作区 ID", examples=[None])
    use_default_workspace: bool = Field(default=False, description="为 true 时强制创建在默认工作区", examples=[False])


class _UpdateArgs(BaseModel):
    automation_id: str = Field(min_length=1, max_length=36, description="要修改的自动化规则 ID", examples=["auto-1"])
    name: str | None = Field(default=None, min_length=1, max_length=128, description="新名称", examples=["工作日早报"])
    prompt: str | None = Field(default=None, min_length=1, max_length=16384, description="新执行指令", examples=["整理昨日数据"])
    trigger_type: Literal["once", "cron", "interval", "webhook"] | None = Field(default=None, description="新触发类型", examples=["cron"])
    trigger_config: dict[str, Any] | None = Field(default=None, description="新触发配置", examples=[{"expression": "0 9 * * *"}])
    timezone: str | None = Field(default=None, description="新时区", examples=[DEFAULT_TIMEZONE])
    session_mode: Literal["fresh", "reuse"] | None = Field(default=None, description="新会话模式", examples=["fresh"])


class _ToggleArgs(BaseModel):
    automation_id: str = Field(min_length=1, max_length=36, description="目标自动化规则 ID", examples=["auto-1"])
    action: Literal["pause", "resume"] = Field(description="操作类型：pause 暂停，resume 恢复", examples=["pause"])


class _DeleteArgs(BaseModel):
    automation_id: str = Field(min_length=1, max_length=36, description="要删除的自动化规则 ID", examples=["auto-1"])


async def run_fenced_tool_db_mutation(ctx: ToolContext, display_name: str, fn: Callable[[AsyncSession, AgentRun, int, int], Awaitable[dict[str, Any]]]) -> str:
    if denial := ctx.authorized_denial_json(display_name):
        return denial
    principal = ctx.authoritative_principal()
    owner_id = int(principal.run_owner_id) if principal is not None else int(ctx.owner_id)
    try:
        async with ctx.sessions() as db:
            run, attempt = await ctx.require_active_attempt(
                db, enabled=lambda cur: cur.id == ctx.run_id and cur.parent_run_id is None and cur.automation_id is None
            )
            actor_id = int(principal.initiator_user_id) if principal is not None else int(run.triggered_by_user_id or owner_id)
            orig_commit = db.commit

            async def _fenced_commit() -> None:
                await ctx.verify_attempt_before_commit(db, attempt)
                await orig_commit()

            setattr(db, "commit", _fenced_commit)
            try:
                result = await fn(db, run, owner_id, actor_id)
            finally:
                delattr(db, "commit")
    except CustomException as exc:
        raise ModelRetry(str(exc.detail)) from None
    return _dump(result)


def _item_summary(i: AutomationOut, *, space_id: str | None) -> dict[str, Any]:
    loc = {"space_id": space_id} if space_id is not None else {"project_id": i.project_id, "project_name": i.project_name}
    return {
        "id": i.id,
        "name": i.name,
        **loc,
        "state": i.state.value,
        "trigger_type": i.trigger_type.value,
        "schedule_summary": i.schedule_summary,
        "next_run_at": i.next_run_at.isoformat() if i.next_run_at else None,
        "agent_name": i.agent_name,
        "detail_path": _dpath(i.id, space_id),
    }


def _mutation_summary(item: AutomationOut, space_id: str | None, *, include_trigger: bool = False) -> dict[str, Any]:
    out = {
        "id": item.id,
        "name": item.name,
        "state": item.state.value,
        "next_run_at": item.next_run_at.isoformat() if item.next_run_at else None,
        "detail_path": _dpath(item.id, space_id),
    }
    if include_trigger:
        out["trigger_type"] = item.trigger_type.value
    if item.schedule_summary:
        out["schedule_summary"] = item.schedule_summary
    return out


def _make_list_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        try:
            async with ctx.sessions() as db:
                run = await db.get(AgentRun, ctx.run_id)
                if run is not None and (sid := run.space_id) is not None:
                    page = await _require_bridge().list_items(db, sid, int(run.triggered_by_user_id or ctx.owner_id), args["search"])
                else:
                    sid = None
                    if args["current_project_only"] and (run is None or run.project_id is None):
                        return _dump({"total": 0, "items": []})
                    pid = run.project_id if (args["current_project_only"] and run is not None) else None
                    page = await asvc.list_automations(db, ctx.owner_id, project_id=pid, search=args["search"], page=1, page_size=50)
        except CustomException as exc:
            raise ModelRetry(str(exc.detail)) from None
        return _dump({"total": page.total, "items": [_item_summary(i, space_id=sid) for i in page.items]})

    return make_native_tool(
        name=LIST_AUTOMATIONS_ENTRY.model_name, description=LIST_AUTOMATIONS_ENTRY.description, handler=_run, args_model=_ListArgs, base_context=context
    )


def _make_write_tool(
    entry: ToolCatalogEntry,
    args_model: type[BaseModel],
    context: ToolContext,
    op: Callable[[AsyncSession, AgentRun, int, int, dict[str, Any], ToolContext], Awaitable[dict[str, Any]]],
) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        return await run_fenced_tool_db_mutation(ctx, entry.display_name, lambda db, run, oid, aid: op(db, run, oid, aid, args, ctx))

    return make_native_tool(name=entry.model_name, description=entry.description, handler=_run, args_model=args_model, base_context=context)


async def _op_create(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int, args: dict[str, Any], ctx: ToolContext) -> dict[str, Any]:
    t_type, is_space = str(args["trigger_type"]), (run.space_id is not None)
    proj_id = None if (is_space or args["use_default_workspace"]) else (args["project_id"] if args["project_id"] is not None else run.project_id)
    body = AutomationCreateIn(
        name=args["name"],
        description=args["description"],
        prompt=args["prompt"],
        agent_id=args["agent_id"] if args["agent_id"] is not None else (run.agent_id if is_space else None),
        trigger_type=AutomationTriggerType(t_type),
        trigger_config=args["trigger_config"] or {},
        timezone=args["timezone"],
        session_mode=AutomationSessionMode(args["session_mode"]),
        approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL,
        source_session_id=None if is_space else run.session_id,
        project_id=proj_id,
    )
    created = (
        await _require_bridge().create_item(db, run.space_id, body, actor_id, ctx.settings.automation, t_type != "webhook")
        if is_space and run.space_id is not None
        else await asvc.create_automation(db, body, owner_id, settings=ctx.settings.automation, generate_secret_now=(t_type != "webhook"))
    )
    payload = _mutation_summary(created, run.space_id, include_trigger=True)
    if created.trigger_type == AutomationTriggerType.WEBHOOK:
        payload["webhook_notice"] = f"Webhook 自动化已创建。出于安全原因，回调密钥不会出现在对话中，请前往 {payload['detail_path']} 生成并复制一次性密钥。"
    return payload


async def _op_update(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int, args: dict[str, Any], ctx: ToolContext) -> dict[str, Any]:
    raw = {k: args[k] for k in ("name", "prompt", "trigger_config", "timezone") if args[k] is not None}
    if args["trigger_type"] is not None:
        raw["trigger_type"] = AutomationTriggerType(args["trigger_type"])
    if args["session_mode"] is not None:
        raw["session_mode"] = AutomationSessionMode(args["session_mode"])
    body = AutomationUpdateIn(**raw)
    updated = (
        await _require_bridge().update_item(db, run.space_id, args["automation_id"], body, actor_id, ctx.settings.automation)
        if run.space_id is not None
        else await asvc.update_automation(db, args["automation_id"], body, owner_id, settings=ctx.settings.automation)
    )
    return _mutation_summary(updated, run.space_id)


async def _op_toggle(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int, args: dict[str, Any], _ctx: ToolContext) -> dict[str, Any]:
    aid, action = args["automation_id"], args["action"]
    updated = (
        await _require_bridge().toggle_item(db, run.space_id, aid, action, actor_id)
        if run.space_id is not None
        else await (asvc.pause_automation(db, aid, owner_id) if action == "pause" else asvc.resume_automation(db, aid, owner_id))
    )
    return _mutation_summary(updated, run.space_id)


async def _op_delete(db: AsyncSession, run: AgentRun, owner_id: int, actor_id: int, args: dict[str, Any], _ctx: ToolContext) -> dict[str, Any]:
    aid = args["automation_id"]
    if run.space_id is not None:
        await _require_bridge().delete_item(db, run.space_id, aid, actor_id)
        return {"deleted": True, "automation_id": aid, "detail_path": _dpath(aid, run.space_id)}
    await asvc.delete_automation(db, aid, owner_id)
    return {"deleted": True, "automation_id": aid}


def make_automation_preview_provider(tool_name: str):
    return lambda args: build_automation_tool_preview(tool_name, args)


_TOOL_TABLE: tuple[tuple[ToolCatalogEntry, Callable[[ToolContext], Tool[Any]], bool], ...] = (
    (LIST_AUTOMATIONS_ENTRY, _make_list_tool, False),
    (CREATE_AUTOMATION_ENTRY, lambda c: _make_write_tool(CREATE_AUTOMATION_ENTRY, _CreateArgs, c, _op_create), True),
    (UPDATE_AUTOMATION_ENTRY, lambda c: _make_write_tool(UPDATE_AUTOMATION_ENTRY, _UpdateArgs, c, _op_update), True),
    (TOGGLE_AUTOMATION_ENTRY, lambda c: _make_write_tool(TOGGLE_AUTOMATION_ENTRY, _ToggleArgs, c, _op_toggle), True),
    (DELETE_AUTOMATION_ENTRY, lambda c: _make_write_tool(DELETE_AUTOMATION_ENTRY, _DeleteArgs, c, _op_delete), True),
)


class AutomationToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = tuple(e for e, _f, _w in _TOOL_TABLE)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or run.parent_run_id is not None or run.automation_id is not None:
            return ()
        tier = context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run)
        resource_id = run.space_id or run.project_id or str(run.owner_id)
        return tuple(
            build_tool_spec(
                ToolDefinition(
                    name=e.model_name,
                    effect=ToolEffect.WRITE if w else ToolEffect.READ,
                    recovery=RecoveryPolicy.MANUAL if w else RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.TOOL,
                    display_name=e.display_name,
                    prompt_fragment=None if w else AUTOMATION_PROMPT_FRAGMENT,
                    prompt_group=None if w else "automations",
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=w,
                ),
                factory=f,
                enabled=lambda cur: cur.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=tier,
                resource_type="automation",
                resource_id=resource_id,
            )
            for e, f, w in _TOOL_TABLE
        )
