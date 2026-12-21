# -*- coding: utf-8 -*-
"""子代理编排、工作区任务与受控转交工具定义及校验（零反向依赖 delegation.py）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
import json
from typing import Any, Literal, Protocol
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, create_model, model_validator
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.run import InterruptKind, RunCallFailure, RunCallKind, RunEventType, RunExecutionMode, RunRuntimeFailureReason, RunState, RunTriggerSource
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolActionDomain, ToolEffect
from app.core.settings import McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.schemas.task_list import summarize_task_list_progress
from app.services.agents.service import format_specialist_roster_line, normalize_delegation_card
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import ArtifactError
from app.services.artifacts.context import uploaded_artifacts
from app.services.auth.authorization import DelegationLimits, ToolDefinition, ToolPolicyFacts, resolve_delegation_limits
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    PostCommitSignals,
    RootBudgetExceededError,
    RunConflictError,
    RunNotFoundError,
    attempt_from_run,
    flush_post_commit_signals,
    pop_post_commit_signals,
    queue_run_notification,
    queue_worker_wakeup,
    request_cancel,
    update_queued_run_by_actor,
)
from app.services.runtime.queries import load_run_user_message_and_attachments
from app.services.runtime.streaming.sse import bump_blackboard_revision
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
DEFAULT_MAX_PARALLEL_SUBAGENTS = RunRuntimeSettings().max_parallel_subagents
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
    "请完整、详尽地交付子任务成果；若产出报告、数据表或源码文件，写入 /workspace/output/ 以自动发布为交付物。"
)
WORKSPACE_TASK_PROMPT_FRAGMENT = (
    "## 工作区任务编排工具\n"
    f"- `{LIST_WORKSPACE_TASKS_TOOL}`：查看当前工作区的活跃、排队与近期主任务及开放会话。\n"
    f"- `{DISPATCH_WORKSPACE_TASK_TOOL}`：异步派发后台任务（续接传 session_id，新开填 topic_title）。\n"
    f"- `{UPDATE_QUEUED_WORKSPACE_TASK_TOOL}`：修改 queued 状态任务的指令正文。\n"
    f"- `{CANCEL_WORKSPACE_TASK_TOOL}`：取消排队、运行或挂起待审批任务。"
)


class DelegationTaskIn(BaseModel):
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
    output_schema: dict[str, Any] | None = Field(default=None, description="可选 JSON Schema 输出约束。")
    model_tier: ModelTier = Field(default="inherit", description="模型分档路由（inherit/fast/balanced/reasoning）。")
    plan_item_id: str | None = Field(default=None, min_length=1, max_length=64, description="绑定的父任务清单步骤 ID。", examples=["step-1", None])

    @model_validator(mode="after")
    def _validate_target(self) -> DelegationTaskIn:
        if self.agent_id is None and not (self.role and self.role.strip()):
            raise ValueError("临时动态子代理（agent_id 为空）必须提供 role 角色名")
        if self.agent_id is not None and (self.role or self.system_prompt):
            raise ValueError("委派系统已建专职 Agent 时不需要提供 role 或 system_prompt")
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


class SendMessageToSubagentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str | None = Field(default=None, min_length=1, max_length=64, description="已结束子代理运行 ID。")
    thread_id: str | None = Field(default=None, min_length=1, max_length=64, description="同会话子代理线程 ID。")
    message: str = Field(min_length=1, max_length=MAX_CHILD_INPUT_CHARS, description="追问或下一阶段指令。")
    background: bool = Field(default=False, description="true 后台异步执行。")
    input_artifact_ids: list[str] | None = Field(default=None, description="随追问挂载的产物 ID 列表。")

    @model_validator(mode="after")
    def _validate_selector(self) -> SendMessageToSubagentIn:
        if not (self.run_id and self.run_id.strip()) and not (self.thread_id and self.thread_id.strip()):
            raise ValueError("必须提供 run_id 或 thread_id 以定位目标子代理")
        return self


class CancelSubagentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=64, description="要取消的活动子代理运行 ID。")


class _ListWorkspaceTasksArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    active_only: bool = Field(default=False, description="仅列出未结束任务")
    limit: int = Field(default=20, ge=1, le=50, description="最多返回条数")


class _DispatchWorkspaceTaskArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    prompt: str = Field(min_length=1, max_length=16384, description="自包含任务指令")
    agent_id: int | None = Field(default=None, gt=0, description="目标专职智能体 ID")
    session_id: str | None = Field(default=None, max_length=36, description="续接指定开放会话 ID")
    topic_title: str | None = Field(default=None, max_length=64, description="新建会话标题")
    notify_on_complete: bool = Field(default=False, description="终态后是否投递收件箱通知发起会话")


class _UpdateQueuedWorkspaceTaskArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=36, description="queued 状态任务运行 ID")
    input_text: str = Field(min_length=1, max_length=16384, description="修改后的任务指令正文")


class _CancelWorkspaceTaskArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=36, description="要取消的工作区任务运行 ID")


class _HandoffToAgentArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target: str = Field(min_length=1, max_length=64, description='目标标识："coordinator"、"agent:<id>" 或 "<id>"')
    reason: str = Field(min_length=1, max_length=512, description="转交原因")
    context_summary: str = Field(default="", max_length=4000, description="已核实上下文摘要")


@lru_cache(maxsize=32)
def _delegate_args_model(max_wave: int) -> type[DelegateToAgentIn]:
    lim = max(1, int(max_wave))
    return create_model(
        f"DelegateToAgentInMax{lim}",
        __base__=DelegateToAgentIn,
        tasks=(list[DelegationTaskIn], Field(min_length=1, max_length=lim, description=f"本波次并行子任务列表（最多 {lim} 个）。")),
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


@dataclass(frozen=True, slots=True)
class SubagentToolDeps:
    require_active_parent_run: Callable[..., Awaitable[tuple[AgentRun, Admin | None]]]
    load_valid_specialist: Callable[..., Awaitable[tuple[AgentConfig, dict[str, Any]]]]
    resolve_child_input_artifacts: Callable[..., Awaitable[tuple[list[Any], list[Any]]]]
    resolve_child_workspace_mode: Callable[..., str]
    append_readonly_workspace_note: Callable[[str], str]
    format_child_input: Callable[..., str]
    spawn_child_run: Callable[..., Awaitable[AgentRun]]
    link_subagent_runs_to_parent_task_list: Callable[[AsyncSession, AgentRun, Sequence[tuple[str, str | None, str] | tuple[str, str]]], Awaitable[None]]
    same_run_container_clause: Callable[[AgentRun], Any]
    build_child_deliveries: Callable[..., Awaitable[list[dict[str, Any]]]]
    can_access_subagent: Callable[..., Awaitable[tuple[bool, str | None]]]
    latest_thread_subagent: Callable[..., Awaitable[AgentRun | None]]
    active_thread_run_id: Callable[[AsyncSession, str], Awaitable[str | None]]
    resolve_delegation_scope: Callable[..., Awaitable[tuple[list[dict[str, Any]], frozenset[int], tuple[int, ...], bool] | None]]
    build_delegation_prompt_fragment: Callable[..., str]
    evaluate_delegation_circuit_breaker: Callable[[AsyncSession, AgentRun], Awaitable[str | None]]
    register_wait_dependencies: Callable[[AsyncSession, str, Sequence[str]], Awaitable[list[str]]] | None = None


@dataclass(frozen=True, slots=True)
class WorkspaceTaskToolDeps:
    get_space_adapter: Callable[[], SpaceWorkspaceAdapter | None]
    list_space_topic_sessions: Callable[..., Awaitable[Sequence[Any]]]
    list_personal_handoff_targets: Callable[..., Awaitable[list[dict[str, Any]]]]
    enforce_dispatch_depth_and_budget: Callable[..., Awaitable[None]]
    bind_delivery_credential: Callable[..., Awaitable[None]]
    record_dispatch_meta: Callable[..., Awaitable[None]]
    settle_budget_action: Callable[..., Awaitable[Any]]
    dispatch_project_task: Callable[..., Awaitable[dict[str, Any]]]
    dispatch_personal_handoff: Callable[..., Awaitable[dict[str, Any]]]
    transfer_pending_delivery_targets: Callable[..., Awaitable[int]]


def _dump(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False)


def build_circuit_open_response(reason: str) -> str:
    return _dump({"ok": False, "is_error": True, "circuit_open": True, "error": reason, "directive": DELEGATION_CIRCUIT_BREAKER_DIRECTIVE})


def _circuit_signals(results: Sequence[Mapping[str, Any]]) -> tuple[bool, bool]:
    has_bad = any(
        str(e.get("state") or "") == RunState.CANCELLED
        or (str(e.get("state") or "") in (RunState.FAILED, RunState.TIMED_OUT) and str(e.get("failure_code") or "") in INFRASTRUCTURE_FAILURE_CODES)
        for e in results
    )
    return has_bad, bool(results) and all(str(e.get("state") or "") != RunState.COMPLETED for e in results)


def resolve_tool_context_delegation_limits(
    ctx: ToolContext, *, policy_facts: ToolPolicyFacts | None = None, explicit_max_depth: int | None = None
) -> DelegationLimits:
    cfg = ctx.settings.run if getattr(ctx, "settings", None) is not None and ctx.settings.run is not None else RunRuntimeSettings()
    auth_inv = getattr(ctx.runtime, "authorized_invocation", None) if getattr(ctx, "runtime", None) is not None else None
    return resolve_delegation_limits(
        max_delegation_depth=cfg.max_delegation_depth,
        max_subagents_per_turn=cfg.max_subagents_per_turn,
        max_subagents_per_session_window=cfg.max_subagents_per_session_window,
        policy_facts=policy_facts,
        authorized_capability=auth_inv.capability if auth_inv else None,
        explicit_max_depth=explicit_max_depth,
    )


async def _enforce_subagent_quotas(
    db: AsyncSession,
    parent: AgentRun,
    *,
    requested_count: int,
    run_settings: RunRuntimeSettings | None,
    same_container_clause: Callable[[AgentRun], Any],
    delegation_limits: DelegationLimits | None = None,
) -> None:
    cfg = run_settings or RunRuntimeSettings()
    limits = delegation_limits or resolve_delegation_limits(
        max_delegation_depth=cfg.max_delegation_depth,
        max_subagents_per_turn=cfg.max_subagents_per_turn,
        max_subagents_per_session_window=cfg.max_subagents_per_session_window,
    )
    if limits.explicit_zero_budget or limits.max_children_per_window <= 0 or limits.max_children_per_run <= 0:
        raise ModelRetry("当前授权能力约束限制子代理预算为 0，禁止派生新子代理。")
    turn_spawned = int(await db.scalar(select(func.count()).select_from(AgentRun).where(AgentRun.parent_run_id == parent.id, AgentRun.is_deleted == 0)) or 0)
    if turn_spawned + requested_count > limits.max_children_per_run:
        raise ModelRetry(f"本轮派生子代理已达上限（已派生 {turn_spawned}，本次 {requested_count}，上限 {limits.max_children_per_run}）。")
    scope = same_container_clause(parent)
    win_since = (
        await db.scalar(
            select(func.max(AgentRun.create_time)).where(
                scope, AgentRun.parent_run_id.is_(None), AgentRun.trigger_source == RunTriggerSource.USER.value, AgentRun.is_deleted == 0
            )
        )
        or parent.create_time
    )
    win_conds = [scope, AgentRun.parent_run_id.is_not(None), AgentRun.is_deleted == 0, *([AgentRun.create_time >= win_since] if win_since else [])]
    win_spawned = int(await db.scalar(select(func.count()).select_from(AgentRun).where(*win_conds)) or 0)
    if win_spawned + requested_count > limits.max_children_per_window:
        raise ModelRetry(f"当前用户轮次窗口累计子代理已达上限（已派生 {win_spawned}，本次 {requested_count}，上限 {limits.max_children_per_window}）。")
    inf_scope = (
        or_(AgentRun.session_id == parent.session_id, AgentRun.delivery_target_session_id == parent.session_id)
        if parent.session_id is not None
        else (AgentRun.space_id == parent.space_id if parent.space_id is not None else AgentRun.parent_run_id == parent.id)
    )
    inf_cnt = int(
        await db.scalar(
            select(func.count())
            .select_from(AgentRun)
            .where(inf_scope, AgentRun.parent_run_id.is_not(None), AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES))
        )
        or 0
    )
    inf_lim = max(1, min(limits.max_children_per_run, limits.max_children_per_window))
    if inf_cnt + requested_count > inf_lim:
        raise ModelRetry(f"当前容器在途子代理数量已达上限（在途 {inf_cnt}，本次 {requested_count}，上限 {inf_lim}）。")


def _record_receipt(ctx: ToolContext, child_run_ids: Sequence[str], tool_name: str) -> dict[str, Any]:
    receipt: dict[str, Any] = {"kind": "delegation", "child_run_ids": list(child_run_ids), "tool_name": tool_name}
    if callable(rec := getattr(ctx.runtime, "record_deferred_side_effect_receipt", None)):
        rec(receipt)
    return receipt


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
        return _dump(resolution)
    has_bad, all_bad = _circuit_signals(results)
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
    return _dump(body) if (waiting_human or tripped or wait_mode == "any" or pending or payload.get("tool_name") == AWAIT_SUBAGENTS_TOOL) else _dump(results)


async def _run_tool_tx(ctx: ToolContext, fn: Callable[[AsyncSession], Awaitable[Any]], *, bump_target: tuple[str | None, str | None] | None = None) -> Any:
    """统一委派/工作区/转交工具短写事务执行器与提交后信号刷新。"""
    signals = PostCommitSignals()
    async with ctx.sessions.begin() as db:
        result = await fn(db)
        signals = pop_post_commit_signals(db)
    if bump_target is not None:
        await bump_blackboard_revision(session_id=bump_target[0], project_id=bump_target[1])
    if signals:
        await flush_post_commit_signals(ctx.sessions, signals)
    return result


def build_delegation_tool(context: ToolContext, *, deps: SubagentToolDeps, allowed_agent_ids: frozenset[int] | None, allow_ad_hoc: bool) -> Tool[Any]:
    async def delegate_to_agent(ctx: ToolContext, args: dict[str, Any]) -> str:
        tasks: list[DelegationTaskIn] = args["tasks"]
        background, wait_mode = args["background"], str(args.get("wait") or "all")
        seed = ctx.runtime.tool_call_id or json.dumps(
            {"background": background, "wait": wait_mode, "tasks": [t.model_dump(mode="json") for t in tasks]}, sort_keys=True
        )
        req_keys = [f"sub:{ctx.run_id}:{sha256(seed.encode()).hexdigest()[:24]}:{i}" for i in range(len(tasks))]
        bump: list[tuple[str | None, str | None]] = []

        async def _tx(db: AsyncSession):
            if existing := list(await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == ctx.run_id, AgentRun.request_key.in_(req_keys)))):
                by_key = {i.request_key: i for i in existing}
                return None, [by_key[k] for k in req_keys if k in by_key], False
            limits = resolve_tool_context_delegation_limits(ctx)
            parent, actor = await deps.require_active_parent_run(
                db, ctx, lock=True, check_actor=True, effective_max_depth=limits.max_depth, error_detail="当前主运行已失效或不允许继续委派"
            )
            assert actor is not None
            if (cb := await deps.evaluate_delegation_circuit_breaker(db, parent)) is not None:
                return cb, [], False
            max_wave = max(1, int(ctx.settings.run.max_subagents_per_wave))
            if len(tasks) > max_wave:
                raise ModelRetry(f"单次 delegate_to_agent 最多派发 {max_wave} 个子任务（本次 {len(tasks)} 个）。")
            await _enforce_subagent_quotas(
                db,
                parent,
                requested_count=len(tasks),
                run_settings=ctx.settings.run,
                same_container_clause=deps.same_run_container_clause,
                delegation_limits=limits,
            )
            req_ids = {t.agent_id for t in tasks if t.agent_id is not None}
            if any(t.agent_id is None for t in tasks) and not allow_ad_hoc:
                raise ModelRetry("当前轮次禁止派生临时动态子代理")
            if allowed_agent_ids is not None and (inv := req_ids - allowed_agent_ids):
                raise ModelRetry(f"存在未授权专职 Agent ID：{sorted(inv)}")
            if parent.agent_id is not None and parent.agent_id in req_ids:
                raise ModelRetry("不能将任务委派给当前正在执行的 Agent 自身")
            if parent.space_id is not None and any(t.workspace_mode == AgentWorkspaceMode.SHARED for t in tasks):
                raise ModelRetry("协作空间内禁止使用 shared 共享工作区")
            agents, cards = {}, {}
            for aid in sorted(req_ids):
                agents[aid], cards[aid] = await deps.load_valid_specialist(db, aid, actor.id, skip_invoke_check=(parent.space_id is not None))
            pmsg, atts = await load_run_user_message_and_attachments(db, parent.id)
            user_msg, art_ids, ctx_ids = (pmsg.content if pmsg else ""), [a.artifact_id for a in atts], {a.artifact_id for a in atts if a.included_in_context}
            try:
                base_arts = (
                    await load_accessible_artifacts_by_ids(db, actor.id, art_ids)
                    if (art_ids and parent.space_id is not None)
                    else (await uploaded_artifacts(db, actor.id, art_ids) if art_ids else [])
                )
            except (CustomException, ArtifactError) as exc:
                raise ModelRetry(str(exc.detail if isinstance(exc, CustomException) else exc)) from None
            exec_mode, is_space, tier_cache, out = (
                (RunExecutionMode.BACKGROUND.value if background else RunExecutionMode.SYNC.value),
                parent.space_id is not None,
                {},
                [],
            )
            for idx, item in enumerate(tasks):
                try:
                    c_arts, extra = await deps.resolve_child_input_artifacts(
                        db, parent=parent, actor_id=actor.id, explicit_ids=item.input_artifact_ids, base_artifacts=base_arts
                    )
                    if item.agent_id is not None:
                        sp = agents[item.agent_id]
                        mode = deps.resolve_child_workspace_mode(
                            is_specialist=True,
                            card_workspace_mode=cards[item.agent_id]["workspace_mode"],
                            specialist_name=sp.name,
                            requested_mode=item.workspace_mode,
                            is_space=is_space,
                        )
                        sp_kw: dict[str, Any] = dict(specialist=sp, display_name=item.task)
                    else:
                        assert item.role is not None
                        mode = deps.resolve_child_workspace_mode(
                            is_specialist=False, requested_mode=item.workspace_mode, enable_code_execution=item.enable_code_execution, is_space=is_space
                        )
                        caps = [
                            c
                            for c in (parent.agent_builtin_capabilities or ())
                            if (item.enable_subagent_delegation or c != BuiltinCapability.SUBAGENT_DELEGATION.value)
                            and (item.enable_code_execution or c != BuiltinCapability.CODE_EXECUTION.value)
                        ]
                        prompt = f"你的角色：{item.role.strip()}\n\n{(item.system_prompt or '').strip() or AD_HOC_SUBAGENT_DEFAULT_PROMPT}"
                        sp_kw = dict(
                            source_run=parent,
                            adhoc_prompt=deps.append_readonly_workspace_note(prompt) if mode == AgentWorkspaceMode.READONLY.value else prompt,
                            adhoc_caps=caps,
                            display_name=item.role.strip(),
                        )
                    child = await deps.spawn_child_run(
                        db,
                        parent=parent,
                        actor_id=actor.id,
                        actor_name=actor.username,
                        text_input=deps.format_child_input(item, user_msg, passed_artifacts=extra),
                        request_key=req_keys[idx],
                        workspace_mode=mode,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        execution_mode=exec_mode,
                        thread_id=None,
                        artifacts=c_arts,
                        context_ids=ctx_ids,
                        require_mcp_approval=None,
                        mcp_settings=ctx.settings.mcp,
                        run_settings=ctx.settings.run,
                        model_tier=item.model_tier,
                        tier_model_cache=tier_cache,
                        max_delegation_depth_override=limits.max_depth,
                        **sp_kw,
                    )
                except (ValueError, RunConflictError, CustomException) as exc:
                    raise ModelRetry(f"创建子代理任务失败：{exc.detail if isinstance(exc, CustomException) else exc}") from None
                queue_run_notification(db, child.id)
                out.append(child)
            await deps.link_subagent_runs_to_parent_task_list(
                db, parent, [(c.id, item.plan_item_id, item.task or c.display_name or "") for c, item in zip(out, tasks, strict=False)]
            )
            if not background and deps.register_wait_dependencies is not None:
                try:
                    await deps.register_wait_dependencies(db, parent.id, [c.id for c in out])
                except ValueError as exc:
                    raise ModelRetry(str(exc)) from None
            queue_worker_wakeup(db, "subagent_queued")
            bump.append((parent.session_id, parent.project_id))
            return None, out, True

        cb, dispatched, created = await _run_tool_tx(ctx, _tx)
        if cb is not None:
            return build_circuit_open_response(cb)
        if created and bump:
            await bump_blackboard_revision(session_id=bump[0][0], project_id=bump[0][1])
        if background:
            return _dump(
                {
                    "background": True,
                    "dispatched": [
                        {
                            "run_id": c.id,
                            "thread_id": c.thread_id,
                            "task": c.display_name,
                            "state": c.state,
                            "workspace_mode": c.workspace_mode,
                            "execution_mode": c.execution_mode,
                        }
                        for c in dispatched
                    ],
                }
            )
        cids = [c.id for c in dispatched]
        raise defer_delegation(cids, wait_mode, ctx.runtime.tool_call_id, side_effect_receipt=_record_receipt(ctx, cids, DELEGATE_TO_AGENT_TOOL))

    mw = max(1, int(context.settings.run.max_subagents_per_wave))
    desc = f"委派一个或多个子代理并行执行独立子任务（单次最多 {mw} 个；字段放在 tasks[i] 内；支持 wait='all'|'any' 与 background=True）。"
    return make_native_tool(name=DELEGATE_TO_AGENT_TOOL, description=desc, handler=delegate_to_agent, args_model=_delegate_args_model(mw), base_context=context)


def build_await_subagents_tool(context: ToolContext, *, deps: SubagentToolDeps) -> Tool[Any]:
    async def await_subagents(ctx: ToolContext, args: dict[str, Any]) -> str:
        run_ids, wait = args["run_ids"], args["wait"]
        async with ctx.sessions.begin() as db:
            current = await db.get(AgentRun, ctx.run_id)
            if current is None:
                raise ModelRetry("当前主运行不存在")
            scope = deps.same_run_container_clause(current)
            c_filter = AgentRun.parent_run_id == current.id if current.parent_run_id is not None else AgentRun.parent_run_id.is_not(None)
            if run_ids is not None:
                cleaned = list(dict.fromkeys(s.strip() for s in run_ids if isinstance(s, str) and s.strip()))
                if not cleaned:
                    raise ModelRetry("run_ids 不能为空列表")
                by_id = {i.id: i for i in (await db.scalars(select(AgentRun).where(AgentRun.id.in_(cleaned), scope, c_filter, AgentRun.is_deleted == 0))).all()}
                if missing := [cid for cid in cleaned if cid not in by_id]:
                    raise ModelRetry(f"未找到可等待的子代理运行：{', '.join(missing)}")
                target_ids = cleaned
            else:
                chosen = list(
                    (
                        await db.scalars(
                            select(AgentRun)
                            .where(scope, c_filter, AgentRun.state.not_in(TERMINAL_STATES), AgentRun.is_deleted == 0)
                            .order_by(AgentRun.create_time, AgentRun.id)
                        )
                    ).all()
                ) or list(
                    (
                        await db.scalars(
                            select(AgentRun).where(AgentRun.parent_run_id == current.id, AgentRun.is_deleted == 0).order_by(AgentRun.create_time, AgentRun.id)
                        )
                    ).all()
                )
                if not chosen:
                    return _dump({"wait": wait, "results": [], "pending_run_ids": [], "message": "当前会话暂无子代理任务"})
                by_id, target_ids = {i.id: i for i in chosen}, [i.id for i in chosen]
            term_ids = [cid for cid in target_ids if by_id[cid].state in TERMINAL_STATES]
            pend_ids = [cid for cid in target_ids if by_id[cid].state not in TERMINAL_STATES]
            if bool(term_ids) if wait == "any" else not pend_ids:
                results = await deps.build_child_deliveries(db, term_ids, by_id, artifact_settings=ctx.settings.artifact)
                body: dict[str, Any] = {"wait": wait, "results": results, "pending_run_ids": pend_ids}
                has_bad, all_bad = _circuit_signals(results)
                if has_bad:
                    body.update(is_error=all_bad, circuit_breaker_tripped=True, directive=DELEGATION_CIRCUIT_BREAKER_DIRECTIVE)
                return _dump(body)
            if deps.register_wait_dependencies is not None:
                try:
                    await deps.register_wait_dependencies(db, current.id, target_ids)
                except ValueError as exc:
                    raise ModelRetry(str(exc)) from None
        raise defer_delegation(target_ids, wait, ctx.runtime.tool_call_id, tool_name=AWAIT_SUBAGENTS_TOOL)

    return make_native_tool(
        name=AWAIT_SUBAGENTS_TOOL,
        description="等待一个或多个后台/并发子代理完成并返回交付结果。",
        handler=await_subagents,
        args_model=AwaitSubagentsIn,
        base_context=context,
    )


def build_send_message_to_subagent_tool(context: ToolContext, *, deps: SubagentToolDeps) -> Tool[Any]:
    async def send_message_to_subagent(ctx: ToolContext, args: dict[str, Any]) -> str:
        t_rid, t_tid = (args["run_id"] or "").strip(), (args["thread_id"] or "").strip()
        msg, background, exp_arts = str(args["message"] or "").strip(), bool(args["background"]), args.get("input_artifact_ids")
        if (not t_rid and not t_tid) or not msg:
            raise ModelRetry("必须提供 run_id 或 thread_id，且 message 不能为空")
        seed = ctx.runtime.tool_call_id or f"{t_tid or t_rid}:{background}:{msg}:{exp_arts or []}"
        req_key = f"submsg:{ctx.run_id}:{sha256(seed.encode()).hexdigest()[:24]}"
        bump: list[tuple[str | None, str | None]] = []

        async def _tx(db: AsyncSession):
            if (existing := await db.scalar(select(AgentRun).where(AgentRun.parent_run_id == ctx.run_id, AgentRun.request_key == req_key))) is not None:
                return None, existing, t_rid, False
            limits = resolve_tool_context_delegation_limits(ctx)
            parent, actor = await deps.require_active_parent_run(
                db, ctx, lock=True, check_actor=True, effective_max_depth=limits.max_depth, error_detail="当前主运行已失效或不允许续接子代理"
            )
            assert actor is not None
            if (cb := await deps.evaluate_delegation_circuit_breaker(db, parent)) is not None:
                return cb, None, t_rid, False
            if getattr(ctx.runtime, "authorized_invocation", None) is not None:
                await _enforce_subagent_quotas(
                    db, parent, requested_count=1, run_settings=ctx.settings.run, same_container_clause=deps.same_run_container_clause, delegation_limits=limits
                )
            tid = t_tid
            if not tid:
                s = await db.get(AgentRun, t_rid)
                if s is None or s.is_deleted != 0 or s.session_id != parent.session_id or s.space_id != parent.space_id or s.parent_run_id is None:
                    raise ModelRetry("未找到可续接对话的子代理运行")
                ok, reason = await deps.can_access_subagent(db, s, actor.id)
                if not ok:
                    raise ModelRetry(reason or "无权访问该子代理运行")
                tid = s.thread_id
            target = await deps.latest_thread_subagent(db, parent.session_id, tid, space_id=parent.space_id)
            if target is None:
                raise ModelRetry("未找到可续接对话的子代理线程")
            ok, reason = await deps.can_access_subagent(db, target, actor.id)
            if not ok:
                raise ModelRetry(reason or "无权续接该子代理线程")
            if target.state not in TERMINAL_STATES:
                raise ModelRetry("目标子代理尚未结束，请先使用 await_subagents 等待完成后再发送追问")
            if active_id := await deps.active_thread_run_id(db, target.thread_id):
                raise ModelRetry(f"该子代理线程仍有未结束的运行 #{active_id[:8]}")
            f_arts, extra = await deps.resolve_child_input_artifacts(db, parent=parent, actor_id=actor.id, explicit_ids=exp_arts)
            eff_msg = (
                f"附加直通输入产物：{'、'.join(f'/input/{getattr(a, "filename", "file")} (artifact_id={getattr(a, "id", "")})' for a in extra)}\n\n{msg}"
                if extra
                else msg
            )
            if len(eff_msg) > MAX_CHILD_INPUT_CHARS:
                raise ModelRetry(f"追问指令长度超过上限（{MAX_CHILD_INPUT_CHARS} 字符）")
            try:
                sp = (
                    (await deps.load_valid_specialist(db, target.agent_id, actor.id, skip_invoke_check=(parent.space_id is not None)))[0]
                    if target.agent_id is not None
                    else None
                )
                fu = await deps.spawn_child_run(
                    db,
                    parent=parent,
                    actor_id=actor.id,
                    actor_name=actor.username,
                    specialist=sp,
                    source_run=target,
                    text_input=eff_msg,
                    request_key=req_key,
                    display_name=target.display_name or (sp.name if sp else "临时子代理"),
                    workspace_mode=target.workspace_mode,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=(RunExecutionMode.BACKGROUND.value if background else RunExecutionMode.SYNC.value),
                    thread_id=target.thread_id,
                    artifacts=f_arts,
                    context_ids=set(),
                    require_mcp_approval=None,
                    mcp_settings=ctx.settings.mcp,
                    run_settings=ctx.settings.run,
                    max_delegation_depth_override=limits.max_depth,
                )
            except (ValueError, RunConflictError, CustomException) as exc:
                raise ModelRetry(f"续接子代理对话失败：{exc.detail if isinstance(exc, CustomException) else exc}") from None
            queue_run_notification(db, fu.id)
            queue_worker_wakeup(db, "subagent_followup_queued")
            bump.append((parent.session_id, parent.project_id))
            return None, fu, target.id, True

        cb, followup, prev_id, created = await _run_tool_tx(ctx, _tx)
        if cb is not None:
            return build_circuit_open_response(cb)
        assert followup is not None
        if created and bump:
            await bump_blackboard_revision(session_id=bump[0][0], project_id=bump[0][1])
        if background:
            return _dump(
                {
                    "background": True,
                    "run_id": followup.id,
                    "thread_id": followup.thread_id,
                    "previous_run_id": prev_id,
                    "state": followup.state,
                    "workspace_mode": followup.workspace_mode,
                    "execution_mode": followup.execution_mode,
                }
            )
        raise defer_delegation(
            [followup.id], "all", ctx.runtime.tool_call_id, side_effect_receipt=_record_receipt(ctx, [followup.id], SEND_MESSAGE_TO_SUBAGENT_TOOL)
        )

    return make_native_tool(
        name=SEND_MESSAGE_TO_SUBAGENT_TOOL,
        description="向同会话已结束子代理发送追问或下一阶段指令。",
        handler=send_message_to_subagent,
        args_model=SendMessageToSubagentIn,
        base_context=context,
    )


def build_cancel_subagent_tool(context: ToolContext, *, deps: SubagentToolDeps) -> Tool[Any]:
    async def cancel_subagent(ctx: ToolContext, args: dict[str, Any]) -> str:
        if not (target_id := str(args["run_id"] or "").strip()):
            raise ModelRetry("run_id 不能为空")
        bump: list[tuple[str | None, str | None]] = []

        async def _tx(db: AsyncSession):
            cur, _ = await deps.require_active_parent_run(db, ctx, require_delegation_depth=False, error_detail="当前主运行已失效")
            t = await db.get(AgentRun, target_id)
            if (
                t is None
                or t.is_deleted != 0
                or t.session_id != cur.session_id
                or t.space_id != cur.space_id
                or t.parent_run_id is None
                or (cur.parent_run_id is not None and t.parent_run_id != cur.id)
            ):
                raise ModelRetry("未找到可取消的子代理运行")
            actor_id = int(cur.triggered_by_user_id or cur.owner_id)
            ok, reason = await deps.can_access_subagent(db, t, actor_id, require_cancel=True)
            if not ok:
                raise ModelRetry(reason or "当前用户无权取消该子代理任务")
            if t.state in TERMINAL_STATES:
                return {"run_id": t.id, "state": t.state, "cancelled": t.state == RunState.CANCELLED, "already_terminal": True}
            try:
                updated = await request_cancel(db, t.id, actor_id)
            except (PermissionError, RunNotFoundError, RunConflictError) as exc:
                raise ModelRetry(str(exc)) from None
            if (
                ev := await db.scalar(
                    select(AgentRunEvent)
                    .where(AgentRunEvent.run_id == updated.id, AgentRunEvent.event_type == RunEventType.STATE)
                    .order_by(AgentRunEvent.sequence.desc())
                    .limit(1)
                )
            ) is not None:
                ev.details = {**(ev.details or {}), "cancelled_by": "parent_tool", "cancelled_by_run_id": cur.id}
                await db.flush()
            queue_run_notification(db, updated.id, terminal=(updated.state in TERMINAL_STATES))
            bump.append((cur.session_id, cur.project_id))
            return {"run_id": updated.id, "state": updated.state, "cancelled": True, "already_terminal": False}

        payload = await _run_tool_tx(ctx, _tx)
        if bump:
            await bump_blackboard_revision(session_id=bump[0][0], project_id=bump[0][1])
        return _dump(payload)

    return make_native_tool(
        name=CANCEL_SUBAGENT_TOOL,
        description="取消同会话中指定 run_id 的活动子代理任务。",
        handler=cancel_subagent,
        args_model=CancelSubagentIn,
        base_context=context,
    )


def _cat(n: str, d: str, desc: str) -> ToolCatalogEntry:
    return ToolCatalogEntry(n, d, desc, "capability", BuiltinCapability.SUBAGENT_DELEGATION.value, "delegation")


DELEGATE_ENTRY = _cat(DELEGATE_TO_AGENT_TOOL, "委派子代理", "委派专职 Agent 或临时子代理并行执行独立子任务。")
AWAIT_ENTRY = _cat(AWAIT_SUBAGENTS_TOOL, "等待子代理结果", "等待或立即回收后台/并发子代理结果。")
SEND_ENTRY = _cat(SEND_MESSAGE_TO_SUBAGENT_TOOL, "续接子代理对话", "向已结束的子代理发送追问或下一阶段指令。")
CANCEL_ENTRY = _cat(CANCEL_SUBAGENT_TOOL, "取消子代理任务", "取消同会话中指定 run_id 的活动子代理。")
LIST_WS_ENTRY = ToolCatalogEntry(LIST_WORKSPACE_TASKS_TOOL, "查看工作区任务与会话队列", "查看当前工作区的活跃、排队与近期主任务及开放会话", "system")
DISPATCH_WS_ENTRY = ToolCatalogEntry(DISPATCH_WORKSPACE_TASK_TOOL, "派发工作区后台任务", "在当前工作区续接或新建会话异步派发后台任务", "system")
UPDATE_WS_ENTRY = ToolCatalogEntry(UPDATE_QUEUED_WORKSPACE_TASK_TOOL, "修改排队中的工作区任务", "修改处于 queued 状态的任务指令内容", "system")
CANCEL_WS_ENTRY = ToolCatalogEntry(CANCEL_WORKSPACE_TASK_TOOL, "取消工作区任务", "取消当前工作区中排队、运行或等待审批的任务", "system")
HANDOFF_ENTRY = ToolCatalogEntry(HANDOFF_TO_AGENT_TOOL, "受控转交其他智能体", "限深 1 跳受控转交给主控助手或其他专职智能体", "system")


def make_delegation_spec(
    run_id: str,
    entry: ToolCatalogEntry,
    fn: Callable[[ToolContext], Tool[Any]],
    *,
    run: AgentRun | None = None,
    facts: Any = None,
    access_tier: Any = None,
    effect: ToolEffect = ToolEffect.READ,
    prompt_fragment: str | None = None,
    exclusive_scope: Literal["turn", "action"] | None = "action",
    action_domain: ToolActionDomain = ToolActionDomain.CONTROL_PLANE,
) -> ToolSpec:
    return build_tool_spec(
        ToolDefinition(
            name=entry.model_name,
            effect=effect,
            recovery=RecoveryPolicy.IDEMPOTENT,
            call_kind=RunCallKind.TOOL,
            display_name=entry.display_name,
            prompt_group=entry.prompt_group,
            prompt_fragment=prompt_fragment,
            consumes_tool_budget=False,
            uses_execution_slot=False,
            exclusive_scope=exclusive_scope,
            action_domain=action_domain,
        ),
        factory=fn,
        enabled=lambda cur: cur.id == run_id,
        run=run,
        facts=facts,
        access_tier=access_tier,
        resource_type="delegation",
        resource_id=run_id,
    )


class SubagentDelegationToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (DELEGATE_ENTRY, AWAIT_ENTRY, SEND_ENTRY, CANCEL_ENTRY)

    def __init__(self, deps: SubagentToolDeps) -> None:
        self._deps = deps

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: Any) -> Sequence[ToolSpec]:
        resolved = await self._deps.resolve_delegation_scope(db, run, context=context)
        if resolved is None:
            return ()
        roster, allowed_ids, mentioned, allow_ad_hoc = resolved
        mset = set(mentioned)
        cands = [
            i
            for i in roster
            if i["id"] in mset
            or (i.get("delegation_card") or {}).get("delegation_mode", AgentDelegationMode.AUTO_ROUTABLE.value) != AgentDelegationMode.EXPLICIT_ONLY.value
        ]
        p_roster = list(cands[:ROSTER_PROMPT_LIMIT])
        p_roster.extend(i for i in cands if i["id"] in mset and i["id"] not in {x["id"] for x in p_roster})
        run_cfg = getattr(getattr(context, "settings", None), "run", None) or RunRuntimeSettings()
        frag = self._deps.build_delegation_prompt_fragment(
            p_roster, allow_ad_hoc=allow_ad_hoc, mentioned_agent_ids=mentioned, max_wave_size=max(1, int(run_cfg.max_subagents_per_wave))
        )
        deps, facts, tier = self._deps, getattr(context, "policy_facts", None), getattr(context, "access_tier", None)
        return (
            make_delegation_spec(
                run.id,
                DELEGATE_ENTRY,
                lambda tc: build_delegation_tool(tc, deps=deps, allowed_agent_ids=allowed_ids, allow_ad_hoc=allow_ad_hoc),
                run=run,
                facts=facts,
                access_tier=tier,
                effect=ToolEffect.WRITE,
                prompt_fragment=frag,
                action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
            ),
            make_delegation_spec(
                run.id, AWAIT_ENTRY, lambda tc: build_await_subagents_tool(tc, deps=deps), run=run, facts=facts, access_tier=tier, effect=ToolEffect.READ
            ),
            make_delegation_spec(
                run.id,
                SEND_ENTRY,
                lambda tc: build_send_message_to_subagent_tool(tc, deps=deps),
                run=run,
                facts=facts,
                access_tier=tier,
                effect=ToolEffect.WRITE,
                action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
            ),
            make_delegation_spec(
                run.id,
                CANCEL_ENTRY,
                lambda tc: build_cancel_subagent_tool(tc, deps=deps),
                run=run,
                facts=facts,
                access_tier=tier,
                effect=ToolEffect.WRITE,
                exclusive_scope=None,
            ),
        )


def _ws_target_stmt(cur: AgentRun, run_id: str):
    if cur.space_id is not None:
        return select(AgentRun).where(AgentRun.id == run_id, AgentRun.space_id == cur.space_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0)
    if cur.project_id is not None:
        return select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.project_id == cur.project_id,
            AgentRun.owner_id == cur.owner_id,
            AgentRun.space_id.is_(None),
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
        )
    return None


def _validate_dispatch_lease(ctx: ToolContext, cur: AgentRun, origin_sess: AgentSession | None) -> int:
    if cur.state != RunState.RUNNING:
        raise ModelRetry("当前运行不再处于执行状态，已中止派发")
    try:
        attempt = attempt_from_run(cur)
    except RunConflictError:
        raise ModelRetry("当前运行租约已失效，已中止派发") from None
    if not ctx.lease_token or attempt.token != ctx.lease_token or int(cur.owner_id) != int(ctx.owner_id):
        raise ModelRetry("当前运行执行权不匹配，已中止派发")
    inv = ctx.runtime.authorized_invocation
    if inv is not None and (
        inv.decision.is_denied
        or int(inv.principal.tenant_id) != attempt.tenant_id
        or int(inv.principal.run_owner_id) != int(cur.owner_id)
        or (inv.action_id and ctx.runtime.action_id and inv.action_id != ctx.runtime.action_id)
        or (inv.tool_call_id and ctx.runtime.tool_call_id and inv.tool_call_id != ctx.runtime.tool_call_id)
    ):
        raise ModelRetry("当前工具调用授权凭据不匹配，已中止派发")
    epoch = max(0, int(cur.cancel_epoch or 0))
    if cur.session_id is not None and (origin_sess is None or origin_sess.is_deleted != 0 or max(0, int(origin_sess.cancel_epoch or 0)) != epoch):
        raise ModelRetry("发起会话已删除或已触发取消，已中止派发")
    return epoch


def _existing_run_payload(r: AgentRun, s: AgentSession | None) -> dict[str, Any]:
    return {
        "run_id": r.id,
        "session_id": r.session_id,
        "thread_id": r.thread_id,
        "topic_title": s.title if s else (r.display_name or ""),
        "agent_id": r.agent_id,
        "state": r.state,
        "notify_on_complete": bool(r.delivery_target_session_id),
    }


def build_list_workspace_tasks_tool(context: ToolContext, *, deps: WorkspaceTaskToolDeps) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        async with ctx.sessions() as db:
            cur = await db.get(AgentRun, ctx.run_id)
            if cur is None:
                raise ModelRetry("当前运行不存在")
            is_space, is_proj = (cur.space_id is not None and cur.agent_id is None), (cur.project_id is not None and cur.space_id is None)
            if not (is_space or is_proj):
                raise ModelRetry("当前运行不在项目工作区或协作空间内")
            if is_space:
                assert cur.space_id is not None
                conds = [AgentRun.space_id == cur.space_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0]
                sessions = await deps.list_space_topic_sessions(db, cur.space_id, include_archived=False, limit=20)
                open_s = [{"session_id": s.id, "agent_id": s.agent_id, "title": s.title, "updated_at": s.updated_at.isoformat()} for s in sessions]
                label, kind = "群助手", "space"
            else:
                conds = [
                    AgentRun.project_id == cur.project_id,
                    AgentRun.owner_id == cur.owner_id,
                    AgentRun.space_id.is_(None),
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                ]
                sessions = list(
                    (
                        await db.scalars(
                            select(AgentSession)
                            .where(
                                AgentSession.project_id == cur.project_id,
                                AgentSession.owner_id == cur.owner_id,
                                AgentSession.space_id.is_(None),
                                AgentSession.is_deleted == 0,
                                AgentSession.archived.is_(False),
                                AgentSession.automation_id.is_(None),
                            )
                            .order_by(AgentSession.update_time.desc(), AgentSession.id.desc())
                            .limit(20)
                        )
                    ).all()
                )
                open_s = [
                    {"session_id": s.id, "agent_id": s.agent_id, "title": s.title, "updated_at": (s.update_time or s.create_time).isoformat()} for s in sessions
                ]
                label, kind = "默认主控", "project"
            if args["active_only"]:
                conds.append(AgentRun.state.not_in(TERMINAL_STATES))
            runs = list(
                (await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(int(args["limit"])))).all()
            )
            aids = sorted({int(aid) for aid in (*(r.agent_id for r in runs), *(i["agent_id"] for i in open_s)) if aid is not None})
            names = (
                {int(r.id): r.name for r in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(aids)))).all()} if aids else {}
            )
            return _dump(
                {
                    "workspace_kind": kind,
                    "tasks": [
                        {
                            "run_id": r.id,
                            "session_id": r.session_id,
                            "agent_id": r.agent_id,
                            "agent_name": label if r.agent_id is None else names.get(r.agent_id, f"智能体#{r.agent_id}"),
                            "state": r.state,
                            "is_current_run": r.id == ctx.run_id,
                            "task_progress": summarize_task_list_progress(r.task_list) or None,
                            "created_at": r.create_time.isoformat(),
                        }
                        for r in runs
                    ],
                    "open_sessions": [
                        {**i, "agent_name": label if i["agent_id"] is None else names.get(i["agent_id"], f"智能体#{i['agent_id']}")} for i in open_s
                    ],
                }
            )

    return make_native_tool(
        name=LIST_WS_ENTRY.model_name, description=LIST_WS_ENTRY.description, handler=_run, args_model=_ListWorkspaceTasksArgs, base_context=context
    )


def build_dispatch_workspace_task_tool(context: ToolContext, *, deps: WorkspaceTaskToolDeps) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        prompt, target_aid = str(args["prompt"]).strip(), args["agent_id"]
        exp_sid, title, notify = (
            (args["session_id"] or "").strip() or None,
            (args["topic_title"] or "").strip() or None,
            bool(args.get("notify_on_complete", False)),
        )
        sid_key = (ctx.runtime.action_id or "").strip() or (ctx.runtime.tool_call_id or "").strip() or (ctx.active_call_id or "").strip()
        req_key = (
            f"ws_task:{ctx.run_id}:{sha256(f'{ctx.run_id}:{sid_key}'.encode()).hexdigest()[:24]}" if sid_key else f"ws_task:{ctx.run_id}:{uuid4().hex[:12]}"
        )

        async def _tx(db: AsyncSession):
            peek_sid = await db.scalar(select(AgentRun.session_id).where(AgentRun.id == ctx.run_id, AgentRun.is_deleted == 0))
            orig_sess = (
                await db.scalar(
                    select(AgentSession)
                    .where(AgentSession.id == peek_sid, AgentSession.is_deleted == 0)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                if peek_sid
                else None
            )
            cur = await db.scalar(
                select(AgentRun).where(AgentRun.id == ctx.run_id, AgentRun.is_deleted == 0).with_for_update().execution_options(populate_existing=True)
            )
            if cur is None:
                raise ModelRetry("当前运行不存在")
            if cur.session_id and (orig_sess is None or orig_sess.id != cur.session_id):
                orig_sess = await db.scalar(
                    select(AgentSession)
                    .where(AgentSession.id == cur.session_id, AgentSession.is_deleted == 0)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            epoch = _validate_dispatch_lease(ctx, cur, orig_sess)
            orig_sid = cur.session_id if (notify and cur.session_id) else None
            budget_id = f"workspace_task:{req_key}"
            if cur.space_id is not None and cur.agent_id is None:
                adapter = deps.get_space_adapter()
                if adapter is None:
                    raise ModelRetry("协作空间工作区适配器未就绪")
                actor_id = int(cur.triggered_by_user_id or cur.owner_id)
                if (
                    sid_key
                    and (
                        ex := await db.scalar(
                            select(AgentRun).where(
                                AgentRun.owner_id == actor_id, AgentRun.request_key == req_key, AgentRun.space_id == cur.space_id, AgentRun.is_deleted == 0
                            )
                        )
                    )
                    is not None
                ):
                    return _existing_run_payload(ex, await db.get(AgentSession, ex.session_id) if ex.session_id else None)
                await deps.enforce_dispatch_depth_and_budget(db, ctx=ctx, current_run=cur, budget_action_id=budget_id)
                actor = await db.get(Admin, actor_id)
                try:
                    res = await adapter.dispatch_task(
                        db,
                        space_id=cur.space_id,
                        actor_id=actor_id,
                        actor_name=((actor.nickname or actor.username) if actor else None) or f"用户#{actor_id}",
                        prompt=prompt,
                        agent_id=target_aid,
                        session_id=exp_sid,
                        topic_title=title,
                        trigger_message_seq=cur.trigger_message_seq,
                        dispatched_by_run_id=ctx.run_id,
                        trigger_source=(RunTriggerSource.AMBIENT.value if cur.trigger_source == RunTriggerSource.AMBIENT.value else None),
                        mcp_settings=ctx.settings.mcp if ctx.settings else None,
                        run_settings=ctx.settings.run if ctx.settings else None,
                        request_key=req_key,
                        delivery_target_session_id=orig_sid,
                    )
                except CustomException as exc:
                    raise ModelRetry(str(exc.detail)) from None
                if spawned_id := str(res.get("run_id") or "").strip():
                    if orig_sid:
                        await deps.bind_delivery_credential(
                            db, spawned_run_id=spawned_id, origin_session_id=orig_sid, origin_cancel_epoch=epoch, dispatched_by_run_id=ctx.run_id
                        )
                    else:
                        await deps.record_dispatch_meta(db, spawned_run_id=spawned_id, dispatched_by_run_id=ctx.run_id)
                await deps.settle_budget_action(db, run_id=cur.id, action_id=budget_id, actual_units=1, unknown=False)
                return {**res, "notify_on_complete": notify}
            if cur.project_id is not None and cur.space_id is None:
                if (
                    sid_key
                    and (
                        ex := await db.scalar(
                            select(AgentRun).where(
                                AgentRun.owner_id == cur.owner_id,
                                AgentRun.request_key == req_key,
                                AgentRun.project_id == cur.project_id,
                                AgentRun.space_id.is_(None),
                                AgentRun.is_deleted == 0,
                            )
                        )
                    )
                    is not None
                ):
                    return _existing_run_payload(ex, await db.get(AgentSession, ex.session_id) if ex.session_id else None)
                await deps.enforce_dispatch_depth_and_budget(db, ctx=ctx, current_run=cur, budget_action_id=budget_id)
                return await deps.dispatch_project_task(
                    db,
                    ctx=ctx,
                    current_run=cur,
                    prompt=prompt,
                    target_agent_id=target_aid,
                    explicit_session_id=exp_sid,
                    topic_title=title,
                    task_request_key=req_key,
                    budget_action_id=budget_id,
                    origin_session_id=orig_sid,
                    origin_cancel_epoch=epoch,
                    notify_on_complete=notify,
                )
            raise ModelRetry("当前运行不在项目工作区或协作空间内")

        return _dump(await _run_tool_tx(ctx, _tx))

    return make_native_tool(
        name=DISPATCH_WS_ENTRY.model_name, description=DISPATCH_WS_ENTRY.description, handler=_run, args_model=_DispatchWorkspaceTaskArgs, base_context=context
    )


def build_workspace_mutation_tool(context: ToolContext, entry: ToolCatalogEntry, args_model: type[BaseModel], *, is_cancel: bool) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        rid = str(args["run_id"]).strip()
        if is_cancel and rid == ctx.run_id:
            raise ModelRetry("不能取消当前正在执行的自身任务")

        async def _tx(db: AsyncSession):
            cur = await db.get(AgentRun, ctx.run_id)
            stmt = _ws_target_stmt(cur, rid) if cur else None
            if cur is None or stmt is None:
                raise ModelRetry("当前运行不在项目工作区或协作空间内")
            if (target := await db.scalar(stmt)) is None:
                raise ModelRetry(f"未在当前工作区找到任务 {rid}")
            actor_id = int(cur.triggered_by_user_id or cur.owner_id)
            try:
                if is_cancel:
                    out = await request_cancel(db, target.id, actor_id)
                    queue_run_notification(db, out.id, terminal=(out.state in TERMINAL_STATES))
                    return {"run_id": out.id, "state": out.state, "cancelled": True}
                out = await update_queued_run_by_actor(db, target.id, actor_id, input_text=str(args["input_text"]).strip())
                return {"run_id": out.id, "state": out.state, "version": out.version, "updated": True}
            except (PermissionError, RunNotFoundError, RunConflictError) as exc:
                raise ModelRetry(str(exc)) from None

        return _dump(await _run_tool_tx(ctx, _tx))

    return make_native_tool(name=entry.model_name, description=entry.description, handler=_run, args_model=args_model, base_context=context)


def _parse_handoff_target(raw: str) -> tuple[str, int | None]:
    c = raw.strip()
    if c.lower() == "coordinator":
        return "coordinator", None
    num = c[6:].strip() if c.lower().startswith("agent:") else c
    if num.isdecimal() and int(num) > 0:
        return f"agent:{int(num)}", int(num)
    raise ModelRetry('无效的 target 格式，请传 "coordinator"、"agent:<id>" 或正整数 "<id>"')


def build_handoff_to_agent_tool(context: ToolContext, *, deps: WorkspaceTaskToolDeps) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        raw_t, reason, summary = str(args["target"]).strip(), str(args["reason"]).strip()[:512], str(args.get("context_summary") or "").strip()
        norm_t, parsed_aid = _parse_handoff_target(raw_t)
        matched, plan, art_ids, ctx_ids, prompt = None, None, [], set(), ""

        def _guard(r: AgentRun | None) -> AgentRun:
            if r is None or r.state != RunState.RUNNING or r.lease_token != ctx.lease_token or r.parent_run_id is not None or r.agent_id is None:
                raise ModelRetry("当前运行状态已失效，无法发起受控转交")
            if r.handoff_from_run_id is not None:
                raise ModelRetry("受控转交严格限制为 1 跳，接棒运行不允许再次转交")
            if parsed_aid is not None and parsed_aid == r.agent_id:
                raise ModelRetry("不能将任务转交给当前正在执行的智能体自身")
            return r

        async with ctx.sessions() as ro:
            cur = _guard(await ro.get(AgentRun, ctx.run_id))
            if (ex := await ro.scalar(select(AgentRun).where(AgentRun.handoff_from_run_id == cur.id, AgentRun.is_deleted == 0))) is not None:
                return _dump(
                    {
                        "handed_off": True,
                        "already_created": True,
                        "run_id": ex.id,
                        "session_id": ex.session_id,
                        "thread_id": ex.thread_id,
                        "target_agent_id": ex.agent_id,
                        "state": ex.state,
                    }
                )
            src_ag = await ro.get(AgentConfig, cur.agent_id)
            if src_ag is None or src_ag.is_system_default:
                raise ModelRetry("仅直达专职智能体允许发起受控转交")
            orig_msg, orig_atts = await load_run_user_message_and_attachments(ro, cur.id)
            art_ids, ctx_ids = [a.artifact_id for a in orig_atts], {a.artifact_id for a in orig_atts if a.included_in_context}
            hdr = f"[受控转交接棒说明] 由专职智能体「{src_ag.name}」转交。\n\n转交原因：{reason}" + (f"\n\n上游上下文摘要：\n{summary}" if summary else "")
            prompt = f"{hdr}\n\n用户原始请求：\n{orig_msg.content}" if (orig_msg and orig_msg.content) else hdr
            if len(prompt) > MAX_CHILD_INPUT_CHARS:
                raise ValueError(f"受控转交提示词超过上限（{MAX_CHILD_INPUT_CHARS} 字符）")
            if cur.space_id is not None:
                if (adapter := deps.get_space_adapter()) is None:
                    raise ModelRetry("协作空间工作区适配器未就绪")
                aid = int(cur.triggered_by_user_id or cur.owner_id)
                targets = await adapter.list_handoff_targets(ro, space_id=cur.space_id, exclude_agent_id=cur.agent_id, caller_actor_id=aid)
                matched = next((i for i in targets if i.get("target") == norm_t or (parsed_aid is not None and i.get("agent_id") == parsed_aid)), None)
                if matched is None:
                    raise ModelRetry(f"目标 {raw_t} 不在当前协作空间的可转交清单中")
                try:
                    plan = await adapter.plan_handoff_target(
                        ro,
                        space_id=cur.space_id,
                        actor_id=aid,
                        target_agent_id=matched.get("agent_id"),
                        target_name=str(matched.get("name") or ""),
                        prompt=prompt,
                    )
                except CustomException as exc:
                    raise ModelRetry(str(exc.detail)) from None

        async def _tx(db: AsyncSession):
            cur = _guard(await db.scalar(select(AgentRun).where(AgentRun.id == ctx.run_id).with_for_update()))
            if (ex := await db.scalar(select(AgentRun).where(AgentRun.handoff_from_run_id == cur.id, AgentRun.is_deleted == 0))) is not None:
                return {
                    "handed_off": True,
                    "already_created": True,
                    "run_id": ex.id,
                    "session_id": ex.session_id,
                    "thread_id": ex.thread_id,
                    "target_agent_id": ex.agent_id,
                    "state": ex.state,
                }
            if cur.space_id is None:
                return await deps.dispatch_personal_handoff(
                    db,
                    ctx=ctx,
                    current_run=cur,
                    normalized_target=norm_t,
                    parsed_agent_id=parsed_aid,
                    reason=reason,
                    handoff_prompt=prompt,
                    art_ids=art_ids,
                    ctx_ids=ctx_ids,
                )
            if (adapter := deps.get_space_adapter()) is None or matched is None:
                raise ModelRetry("协作空间工作区适配器未就绪")
            actor_id = int(cur.triggered_by_user_id or cur.owner_id)
            actor = await db.get(Admin, actor_id)
            try:
                loaded_arts = await load_accessible_artifacts_by_ids(db, actor_id, art_ids) if art_ids else []
                disp = await adapter.dispatch_task(
                    db,
                    space_id=cur.space_id,
                    actor_id=actor_id,
                    actor_name=((actor.nickname or actor.username) if actor else None) or f"用户#{actor_id}",
                    prompt=prompt,
                    agent_id=matched.get("agent_id"),
                    session_id=None,
                    topic_title=None,
                    trigger_message_seq=cur.trigger_message_seq,
                    dispatched_by_run_id=cur.id,
                    trigger_source=(RunTriggerSource.AMBIENT.value if cur.trigger_source == RunTriggerSource.AMBIENT.value else None),
                    handoff_from_run_id=cur.id,
                    handoff_reason=reason,
                    handoff_plan=plan,
                    attachments=loaded_arts,
                    context_artifact_ids=ctx_ids,
                    mcp_settings=ctx.settings.mcp if ctx.settings else None,
                    run_settings=ctx.settings.run if ctx.settings else None,
                )
            except (CustomException, ArtifactError) as exc:
                raise ModelRetry(str(exc.detail if isinstance(exc, CustomException) else exc)) from None
            if sid := str(disp.get("session_id") or ""):
                try:
                    await deps.transfer_pending_delivery_targets(
                        db,
                        source_run_id=cur.id,
                        target_session_id=sid,
                        target_thread_id=disp.get("thread_id") if isinstance(disp.get("thread_id"), str) else None,
                        target_run_id=disp.get("run_id") if isinstance(disp.get("run_id"), str) else None,
                    )
                except RootBudgetExceededError as exc:
                    raise ModelRetry(f"目标根任务配额不足，已拒绝受控转交：{exc}") from None
            return {
                "handed_off": True,
                "target": matched.get("target"),
                "target_agent_id": disp.get("agent_id"),
                "target_agent_name": matched.get("name"),
                "run_id": disp.get("run_id"),
                "session_id": disp.get("session_id"),
                "thread_id": disp.get("thread_id"),
                "state": disp.get("state"),
            }

        return _dump(await _run_tool_tx(ctx, _tx))

    return make_native_tool(
        name=HANDOFF_ENTRY.model_name, description=HANDOFF_ENTRY.description, handler=_run, args_model=_HandoffToAgentArgs, base_context=context
    )


class SubagentWorkspaceTaskToolSource:
    catalog_entries = (LIST_WS_ENTRY, DISPATCH_WS_ENTRY, UPDATE_WS_ENTRY, CANCEL_WS_ENTRY)

    def __init__(self, deps: WorkspaceTaskToolDeps) -> None:
        self._deps = deps

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if (
            not supports_tools(context.model)
            or run.parent_run_id is not None
            or run.automation_id is not None
            or not ((run.project_id is not None and run.space_id is None) or (run.space_id is not None and run.agent_id is None))
        ):
            return ()
        tier = context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run)
        res_id, deps = run.space_id or run.project_id or run.id, self._deps
        return tuple(
            build_tool_spec(
                ToolDefinition(
                    name=entry.model_name,
                    effect=eff,
                    recovery=rec,
                    call_kind=RunCallKind.TOOL,
                    display_name=entry.display_name,
                    prompt_fragment=frag,
                    prompt_group=grp,
                    action_domain=dom,
                    default_requires_approval=False if eff == ToolEffect.WRITE else False,
                ),
                factory=fac,
                enabled=lambda c: c.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=tier,
                resource_type="workspace_task",
                resource_id=res_id,
            )
            for entry, eff, rec, frag, grp, dom, fac in (
                (
                    LIST_WS_ENTRY,
                    ToolEffect.READ,
                    RecoveryPolicy.SAFE,
                    WORKSPACE_TASK_PROMPT_FRAGMENT,
                    "workspace_tasks",
                    ToolActionDomain.PERSISTENT_ACTION,
                    lambda tc: build_list_workspace_tasks_tool(tc, deps=deps),
                ),
                (
                    DISPATCH_WS_ENTRY,
                    ToolEffect.WRITE,
                    RecoveryPolicy.MANUAL,
                    None,
                    None,
                    ToolActionDomain.ORCHESTRATION_DISPATCH,
                    lambda tc: build_dispatch_workspace_task_tool(tc, deps=deps),
                ),
                (
                    UPDATE_WS_ENTRY,
                    ToolEffect.WRITE,
                    RecoveryPolicy.MANUAL,
                    None,
                    None,
                    ToolActionDomain.PERSISTENT_ACTION,
                    lambda tc: build_workspace_mutation_tool(tc, UPDATE_WS_ENTRY, _UpdateQueuedWorkspaceTaskArgs, is_cancel=False),
                ),
                (
                    CANCEL_WS_ENTRY,
                    ToolEffect.WRITE,
                    RecoveryPolicy.MANUAL,
                    None,
                    None,
                    ToolActionDomain.PERSISTENT_ACTION,
                    lambda tc: build_workspace_mutation_tool(tc, CANCEL_WS_ENTRY, _CancelWorkspaceTaskArgs, is_cancel=True),
                ),
            )
        )


class SubagentHandoffToolSource:
    catalog_entries = (HANDOFF_ENTRY,)

    def __init__(self, deps: WorkspaceTaskToolDeps) -> None:
        self._deps = deps

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if (
            not supports_tools(context.model)
            or run.agent_id is None
            or run.parent_run_id is not None
            or run.automation_id is not None
            or run.handoff_from_run_id is not None
        ):
            return ()
        ag = await db.get(AgentConfig, run.agent_id)
        if ag is None or ag.is_deleted != 0 or ag.is_system_default:
            return ()
        if run.space_id is not None:
            adapter = self._deps.get_space_adapter()
            targets = (
                await adapter.list_handoff_targets(
                    db, space_id=run.space_id, exclude_agent_id=run.agent_id, caller_actor_id=int(run.triggered_by_user_id or run.owner_id)
                )
                if adapter
                else []
            )
        else:
            targets = await self._deps.list_personal_handoff_targets(db, owner_id=run.owner_id, exclude_agent_id=run.agent_id)
        if not targets:
            return ()
        card = normalize_delegation_card(ag.delegation_card)
        lines = [
            f"# 专职边界与受控转交协议\n你当前以「{ag.name}」身份应答。",
            *([f"- 适用场景：{card['when_to_use']}"] if card.get("when_to_use") else []),
            *([f"- 非职责：{card['non_goals']}"] if card.get("non_goals") else []),
            "超出职责或缺少能力时调用 handoff_to_agent 转交：",
            "<handoff_targets>",
            *(
                format_specialist_roster_line(
                    str(i.get("name") or i.get("target")),
                    target_ref=f"target={i['target']}",
                    description=i.get("description"),
                    delegation_card=i.get("delegation_card"),
                    skills=i.get("skills") or (),
                    mcp_tools=i.get("mcp_tools") or (),
                    tools=i.get("tools") or (),
                )
                for i in targets
            ),
            "</handoff_targets>",
        ]
        tier, deps = context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run), self._deps
        return (
            build_tool_spec(
                ToolDefinition(
                    name=HANDOFF_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    call_kind=RunCallKind.TOOL,
                    display_name=HANDOFF_ENTRY.display_name,
                    prompt_fragment="\n".join(lines),
                    prompt_group="handoff",
                    consumes_tool_budget=False,
                    uses_execution_slot=False,
                    exclusive_scope="turn",
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=False,
                ),
                factory=lambda tc: build_handoff_to_agent_tool(tc, deps=deps),
                enabled=lambda c: c.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=tier,
                resource_type="agent",
                resource_id=str(run.agent_id or ""),
            ),
        )
