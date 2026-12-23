# -*- coding: utf-8 -*-
"""子代理编排、工作区任务与受控转交工具的契约：常量、入参模型、目录条目、配额与延迟恢复格式化（零反向依赖 delegation.py）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from functools import lru_cache
import json
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, create_model, model_validator
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import InterruptKind, RunCallFailure, RunRuntimeFailureReason, RunState, RunTriggerSource
from app.core.enums.tool import BuiltinCapability
from app.core.settings import McpSettings, RunRuntimeSettings
from app.models.run import AgentRun
from app.services.auth.authorization import DelegationLimits, ToolPolicyFacts, resolve_delegation_limits
from app.services.runtime.lifecycle import TERMINAL_STATES
from app.services.sandbox.mounts import normalize_workspace_relpath
from app.services.tools.definitions import check_output_schema
from app.services.tools.bindings import ToolCatalogEntry, ToolContext

DELEGATE_TO_AGENT_TOOL = "delegate_to_agent"
AWAIT_SUBAGENTS_TOOL = "await_subagents"
SEND_MESSAGE_TO_SUBAGENT_TOOL = "send_message_to_subagent"
CANCEL_SUBAGENT_TOOL = "cancel_subagent"
WORKSPACE_TASKS_PLUGIN_NAME = "workspace_tasks"
SPECIALIST_HANDOFF_PLUGIN_NAME = "specialist_handoff"
LIST_WORKSPACE_TASKS_TOOL = "list_workspace_tasks"
DISPATCH_WORKSPACE_TASK_TOOL = "dispatch_workspace_task"
UPDATE_QUEUED_WORKSPACE_TASK_TOOL = "update_queued_workspace_task"
CANCEL_WORKSPACE_TASK_TOOL = "cancel_workspace_task"
HANDOFF_TO_AGENT_TOOL = "handoff_to_agent"

ROSTER_PROMPT_LIMIT = 20
MAX_CHILD_INPUT_CHARS = MAX_RUN_INPUT_CHARS
DEFAULT_MAX_SUBAGENTS_PER_WAVE = RunRuntimeSettings().max_subagents_per_wave
ModelTier = Literal["inherit", "fast", "balanced", "reasoning"]

INFRASTRUCTURE_FAILURE_CODES: frozenset[str] = frozenset(
    {
        "lease_expired",
        "lease_monitor_error",
        RunRuntimeFailureReason.WORKER_RESTARTED.value,
        RunRuntimeFailureReason.TOOL_CAPACITY.value,
        "queue_timeout",
        RunCallFailure.CONFIGURATION_ERROR.value,
        RunCallFailure.CONNECTION_FAILED.value,
        RunCallFailure.RATE_LIMITED.value,
    }
)
DELEGATION_CIRCUIT_BREAKER_DIRECTIVE = "会话级子代理委派熔断已触发，严禁继续调用委派工具重试；请立即基于已有信息向用户汇报进展与故障原因并结束本轮运行。"
AD_HOC_SUBAGENT_DEFAULT_PROMPT = (
    "你是由主控助手派生的独立子代理，按受控权限继承所需工具、技能与工作区能力。"
    "请围绕委派简报完整交付可核验的结论与依据，首句直给状态、核心发现或阻塞项；"
    "若产出报告、数据表或源码文件，写入 /workspace/output/ 以自动发布为交付物，并在回报中列明精确路径。"
)
WORKSPACE_TASK_PROMPT_FRAGMENT = (
    "## 工作区任务编排工具\n"
    f"- `{LIST_WORKSPACE_TASKS_TOOL}`：查看当前工作区的活跃、排队与近期主任务及开放会话。\n"
    f"- `{DISPATCH_WORKSPACE_TASK_TOOL}`：异步派发后台任务（续接传 session_id，新开填 topic_title）。\n"
    f"- `{UPDATE_QUEUED_WORKSPACE_TASK_TOOL}`：修改 queued 状态任务的指令正文。\n"
    f"- `{CANCEL_WORKSPACE_TASK_TOOL}`：取消排队、运行或挂起待审批任务。"
)


class FileDeliveryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    output_files: list[str] = Field(default_factory=list, description="文件任务请列出应交付的工作区文件路径，完成时自动校验并回传。")

    @model_validator(mode="after")
    def normalize_files(self) -> FileDeliveryIn:
        self.output_files = list(dict.fromkeys(normalize_workspace_relpath(path) for path in self.output_files))
        return self


class DelegationTaskIn(FileDeliveryIn):
    model_config = ConfigDict(extra="forbid")
    agent_id: int | None = Field(default=None, gt=0, description="专职 Agent ID；留空派生临时子代理时必须提供 role。")
    role: str | None = Field(default=None, min_length=1, max_length=64, description="临时子代理角色短标签。", examples=["researcher"])
    system_prompt: str | None = Field(default=None, max_length=MAX_CHILD_INPUT_CHARS, description="临时子代理专属指导。", examples=["你是一名严谨的分析师。"])
    task: str = Field(min_length=1, max_length=300, description="子任务简短目标标题。", examples=["整理季度财报关键指标"])
    instruction: str = Field(
        min_length=1, max_length=MAX_CHILD_INPUT_CHARS, description="自包含执行简报。", examples=["读取 /input/report.pdf 并提取关键指标。"]
    )
    deliverable: str | None = Field(default=None, max_length=500, description="期望交付格式或检查项。")
    enable_code_execution: bool = Field(default=True, description="临时子代理是否继承代码沙箱。")
    enable_subagent_delegation: bool = Field(default=False, description="是否允许临时子代理继续向下委派。")
    workspace_mode: AgentWorkspaceMode | None = Field(default=None, description="工作区隔离模式（isolated/readonly/shared）。")
    input_artifact_ids: list[str] | None = Field(default=None, description="显式挂载到 /input/ 的产物 ID 列表。")
    output_schema: dict[str, Any] | None = Field(default=None, description="最终答复须为符合此内联 JSON Schema 的纯 JSON，省略 $schema 与引用。")
    model_tier: ModelTier = Field(default="inherit", description="模型分档路由（inherit/fast/balanced/reasoning）。")
    plan_item_id: str | None = Field(default=None, min_length=1, max_length=64, description="绑定的父任务清单步骤 ID。", examples=["step-1", None])

    @model_validator(mode="after")
    def _validate_target(self) -> DelegationTaskIn:
        if self.agent_id is None and not (self.role and self.role.strip()):
            raise ValueError("临时动态子代理（agent_id 为空）必须提供 role 角色名")
        if self.agent_id is not None and (self.role or self.system_prompt):
            raise ValueError("委派系统已建专职 Agent 时不需要提供 role 或 system_prompt")
        if self.output_schema is not None:
            check_output_schema(self.output_schema)
        if self.plan_item_id is not None:
            self.plan_item_id = self.plan_item_id.strip() or None
        return self


class DelegateToAgentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tasks: list[DelegationTaskIn] = Field(min_length=1, max_length=16, description="本波次并行委派的子任务列表。")
    background: bool = Field(default=False, description="true 立即返回句柄并在完成后唤醒主控。")
    wait: Literal["all", "any"] = Field(default="all", description="同步等待条件：all 或 any。")


class AwaitSubagentsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_ids: list[str] | None = Field(default=None, description="待等待子代理 run_id 列表。")
    wait: Literal["all", "any"] = Field(default="all", description="等待条件：all 或 any。")


class FollowupIn(FileDeliveryIn):
    model_config = ConfigDict(extra="forbid")
    run_id: str | None = Field(default=None, min_length=1, max_length=64, description="已结束子代理运行 ID。")
    thread_id: str | None = Field(default=None, min_length=1, max_length=64, description="同会话子代理线程 ID。")
    message: str = Field(min_length=1, max_length=MAX_CHILD_INPUT_CHARS, description="追问或下一阶段指令。")
    input_artifact_ids: list[str] | None = Field(default=None, description="随追问挂载的产物 ID 列表。")

    @model_validator(mode="after")
    def _validate_selector(self) -> FollowupIn:
        if not (self.run_id and self.run_id.strip()) and not (self.thread_id and self.thread_id.strip()):
            raise ValueError("必须提供 run_id 或 thread_id 以定位目标子代理")
        return self


class SendMessageToSubagentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tasks: list[FollowupIn] | None = Field(default=None, min_length=1, max_length=16, description="批量续接不同子代理线程。")
    background: bool = Field(default=False, description="true 后台异步执行。")
    wait: Literal["all", "any"] = "all"
    run_id: str | None = None
    thread_id: str | None = None
    message: str | None = None
    input_artifact_ids: list[str] | None = None
    output_files: list[str] | None = None

    @model_validator(mode="after")
    def normalize_tasks(self) -> SendMessageToSubagentIn:
        single = self.model_dump(exclude={"tasks", "background", "wait"}, exclude_none=True)
        if self.tasks and single:
            raise ValueError("批量 tasks 与单条追问参数不能混用")
        if not self.tasks:
            self.tasks = [FollowupIn.model_validate(single)]
        return self


class CancelSubagentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=64, description="要取消的活动子代理运行 ID。")


class ListWorkspaceTasksIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    active_only: bool = Field(default=False, description="仅列出未结束任务")
    limit: int = Field(default=20, ge=1, le=50, description="最多返回条数")


class DispatchWorkspaceTaskIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    prompt: str = Field(min_length=1, max_length=16384, description="自包含任务指令")
    agent_id: int | None = Field(default=None, gt=0, description="目标专职智能体 ID")
    session_id: str | None = Field(default=None, max_length=36, description="续接指定开放会话 ID")
    topic_title: str | None = Field(default=None, max_length=64, description="新建会话标题")
    notify_on_complete: bool = Field(default=False, description="终态后是否投递收件箱通知发起会话")


class UpdateQueuedWorkspaceTaskIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=36, description="queued 状态任务运行 ID")
    input_text: str = Field(min_length=1, max_length=16384, description="修改后的任务指令正文")


class CancelWorkspaceTaskIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=36, description="要取消的工作区任务运行 ID")


class HandoffToAgentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target: str = Field(min_length=1, max_length=64, description='目标标识："coordinator"、"agent:<id>" 或 "<id>"')
    reason: str = Field(min_length=1, max_length=512, description="转交原因")
    context_summary: str = Field(default="", max_length=4000, description="已核实上下文摘要")


@lru_cache(maxsize=32)
def delegate_args_model(max_wave: int) -> type[DelegateToAgentIn]:
    lim = max(1, int(max_wave))
    return create_model(
        f"DelegateToAgentInMax{lim}",
        __base__=DelegateToAgentIn,
        tasks=(list[DelegationTaskIn], Field(min_length=1, max_length=lim, description=f"本波次并行子任务列表（最多 {lim} 个）。")),
    )


@lru_cache(maxsize=16)
def followup_args_model(max_wave: int) -> type[SendMessageToSubagentIn]:
    return create_model(
        f"SendMessageToSubagentInMax{max_wave}",
        __base__=SendMessageToSubagentIn,
        tasks=(list[FollowupIn] | None, Field(default=None, min_length=1, max_length=max_wave, description="批量续接不同子代理线程。")),
    )


class SpaceWorkspaceAdapter(Protocol):
    async def plan_handoff_target(
        self, db: AsyncSession, *, space_id: str, actor_id: int, target_agent_id: int | None, target_name: str, prompt: str
    ) -> dict[str, Any]: ...
    async def dispatch_task(
        self,
        db: AsyncSession,
        *,
        space_id: str,
        actor_id: int,
        actor_name: str,
        prompt: str,
        agent_id: int | None,
        session_id: str | None,
        topic_title: str | None,
        trigger_message_seq: int | None,
        dispatched_by_run_id: str | None,
        trigger_source: str | None = None,
        handoff_from_run_id: str | None = None,
        handoff_reason: str | None = None,
        handoff_plan: dict[str, Any] | None = None,
        attachments: Sequence[Any] = (),
        context_artifact_ids: set[str] | None = None,
        mcp_settings: McpSettings | None = None,
        run_settings: RunRuntimeSettings | None = None,
        request_key: str | None = None,
        delivery_target_session_id: str | None = None,
    ) -> dict[str, Any]: ...
    async def list_handoff_targets(self, db: AsyncSession, *, space_id: str, exclude_agent_id: int | None, caller_actor_id: int) -> list[dict[str, Any]]: ...


def _cap_entry(n: str, d: str, desc: str) -> ToolCatalogEntry:
    return ToolCatalogEntry(n, d, desc, "capability", BuiltinCapability.SUBAGENT_DELEGATION.value, "delegation")


DELEGATE_ENTRY = _cap_entry(DELEGATE_TO_AGENT_TOOL, "委派子代理", "委派专职 Agent 或临时子代理并行执行独立子任务。")
AWAIT_ENTRY = _cap_entry(AWAIT_SUBAGENTS_TOOL, "等待子代理结果", "等待或立即回收后台/并发子代理结果。")
SEND_ENTRY = _cap_entry(SEND_MESSAGE_TO_SUBAGENT_TOOL, "续接子代理对话", "向已结束的子代理发送追问或下一阶段指令。")
CANCEL_ENTRY = _cap_entry(CANCEL_SUBAGENT_TOOL, "取消子代理任务", "取消同会话中指定 run_id 的活动子代理。")
LIST_WS_ENTRY = ToolCatalogEntry(LIST_WORKSPACE_TASKS_TOOL, "查看工作区任务与会话队列", "查看当前工作区的活跃、排队与近期主任务及开放会话", "system")
DISPATCH_WS_ENTRY = ToolCatalogEntry(DISPATCH_WORKSPACE_TASK_TOOL, "派发工作区后台任务", "在当前工作区续接或新建会话异步派发后台任务", "system")
UPDATE_WS_ENTRY = ToolCatalogEntry(UPDATE_QUEUED_WORKSPACE_TASK_TOOL, "修改排队中的工作区任务", "修改处于 queued 状态的任务指令内容", "system")
CANCEL_WS_ENTRY = ToolCatalogEntry(CANCEL_WORKSPACE_TASK_TOOL, "取消工作区任务", "取消当前工作区中排队、运行或等待审批的任务", "system")
HANDOFF_ENTRY = ToolCatalogEntry(HANDOFF_TO_AGENT_TOOL, "受控转交其他智能体", "限深 1 跳受控转交给主控助手或其他专职智能体", "system")


def dump_json(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False)


def circuit_signals(results: Sequence[Mapping[str, Any]]) -> tuple[bool, bool]:
    """返回 (存在基础设施失败/取消, 全部未完成)。"""
    has_bad = any(
        str(e.get("state") or "") == RunState.CANCELLED
        or (str(e.get("state") or "") in (RunState.FAILED, RunState.TIMED_OUT) and str(e.get("failure_code") or "") in INFRASTRUCTURE_FAILURE_CODES)
        for e in results
    )
    return has_bad, bool(results) and all(str(e.get("state") or "") != RunState.COMPLETED for e in results)


def build_circuit_open_response(reason: str) -> str:
    return dump_json({"ok": False, "is_error": True, "circuit_open": True, "error": reason, "directive": DELEGATION_CIRCUIT_BREAKER_DIRECTIVE})


def settings_delegation_limits(cfg: RunRuntimeSettings | None, **kwargs: Any) -> DelegationLimits:
    c = cfg or RunRuntimeSettings()
    return resolve_delegation_limits(
        max_delegation_depth=c.max_delegation_depth,
        max_subagents_per_turn=c.max_subagents_per_turn,
        max_subagents_per_session_window=c.max_subagents_per_session_window,
        **kwargs,
    )


def resolve_tool_context_delegation_limits(
    ctx: ToolContext, *, policy_facts: ToolPolicyFacts | None = None, explicit_max_depth: int | None = None
) -> DelegationLimits:
    cfg = ctx.settings.run if getattr(ctx, "settings", None) is not None else None
    auth_inv = getattr(ctx.runtime, "authorized_invocation", None) if getattr(ctx, "runtime", None) is not None else None
    return settings_delegation_limits(
        cfg, policy_facts=policy_facts, authorized_capability=auth_inv.capability if auth_inv else None, explicit_max_depth=explicit_max_depth
    )


async def user_turn_window_since(db: AsyncSession, scope: Any, parent: AgentRun) -> Any:
    """当前容器最近一次用户主轮次起点（无则回退父运行创建时间）。"""
    stmt = select(func.max(AgentRun.create_time)).where(
        scope, AgentRun.parent_run_id.is_(None), AgentRun.trigger_source == RunTriggerSource.USER.value, AgentRun.is_deleted == 0
    )
    return await db.scalar(stmt) or parent.create_time


async def enforce_subagent_quotas(
    db: AsyncSession,
    parent: AgentRun,
    *,
    requested_count: int,
    run_settings: RunRuntimeSettings | None,
    same_container_clause: Callable[[AgentRun], Any],
    delegation_limits: DelegationLimits | None = None,
) -> None:
    limits = delegation_limits or settings_delegation_limits(run_settings)
    if limits.explicit_zero_budget or limits.max_children_per_window <= 0 or limits.max_children_per_run <= 0:
        raise ModelRetry("当前授权能力约束限制子代理预算为 0，禁止派生新子代理。")

    async def _count(*conds: Any) -> int:
        return int(await db.scalar(select(func.count()).select_from(AgentRun).where(*conds, AgentRun.is_deleted == 0)) or 0)

    turn_spawned = await _count(AgentRun.parent_run_id == parent.id)
    if turn_spawned + requested_count > limits.max_children_per_run:
        raise ModelRetry(f"本轮派生子代理已达上限（已派生 {turn_spawned}，本次 {requested_count}，上限 {limits.max_children_per_run}）。")
    scope = same_container_clause(parent)
    win_since = await user_turn_window_since(db, scope, parent)
    win_spawned = await _count(scope, AgentRun.parent_run_id.is_not(None), *([AgentRun.create_time >= win_since] if win_since else []))
    if win_spawned + requested_count > limits.max_children_per_window:
        raise ModelRetry(f"当前用户轮次窗口累计子代理已达上限（已派生 {win_spawned}，本次 {requested_count}，上限 {limits.max_children_per_window}）。")
    inf_scope = (
        or_(AgentRun.session_id == parent.session_id, AgentRun.delivery_target_session_id == parent.session_id)
        if parent.session_id is not None
        else (AgentRun.space_id == parent.space_id if parent.space_id is not None else AgentRun.parent_run_id == parent.id)
    )
    inf_cnt = await _count(inf_scope, AgentRun.parent_run_id.is_not(None), AgentRun.state.not_in(TERMINAL_STATES))
    inf_lim = max(1, min(limits.max_children_per_run, limits.max_children_per_window))
    if inf_cnt + requested_count > inf_lim:
        raise ModelRetry(f"当前容器在途子代理数量已达上限（在途 {inf_cnt}，本次 {requested_count}，上限 {inf_lim}）。")


def defer_delegation(
    child_run_ids: list[str],
    wait_mode: str,
    tool_call_id: str | None,
    *,
    tool_name: str | None = None,
    map_config: Mapping[str, Any] | None = None,
    side_effect_receipt: Mapping[str, Any] | None = None,
) -> CallDeferred:
    payload: dict[str, Any] = {"child_run_ids": child_run_ids, "wait_mode": wait_mode, "tool_call_id": tool_call_id}
    if tool_name:
        payload["tool_name"] = tool_name
    if map_config is not None:
        payload["map_config"] = dict(map_config)
    meta: dict[str, Any] = {"interrupt_kind": InterruptKind.DELEGATION.value, "payload": payload}
    if side_effect_receipt is not None:
        meta["side_effect_receipt"] = dict(side_effect_receipt)
    return CallDeferred(metadata=meta, kind="external")


def format_delegation_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    if not isinstance(results := resolution.get("results"), list):
        return dump_json(resolution)
    has_bad, all_bad = circuit_signals(results)
    tripped = bool(resolution.get("circuit_breaker_tripped")) or has_bad
    wait_mode, pending = str(resolution.get("wait_mode") or payload.get("wait_mode") or "all"), list(resolution.get("pending_run_ids") or ())
    waiting_human = resolution.get("waiting_human_subagents")
    body: dict[str, Any] = {"wait": wait_mode, "results": results, "pending_run_ids": pending}
    if isinstance(waiting_human, list) and waiting_human:
        body.update(
            escalated_for_human_approval=True,
            waiting_human_subagents=waiting_human,
            notice="部分未完成子代理正等待人工确认，请先交付已完成成果并列出待确认清单。",
        )
    if tripped:
        body.update(is_error=bool(resolution.get("is_error", all_bad)), circuit_breaker_tripped=True, directive=DELEGATION_CIRCUIT_BREAKER_DIRECTIVE)
    verbose = waiting_human or tripped or wait_mode == "any" or pending or payload.get("tool_name") == AWAIT_SUBAGENTS_TOOL
    return dump_json(body) if verbose else dump_json(results)


_enforce_subagent_quotas = enforce_subagent_quotas
